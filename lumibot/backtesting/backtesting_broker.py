import copy
import hashlib
import json
import logging
import math
import os
import time
import traceback
import threading
from collections import OrderedDict, defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, Optional, Union

import numpy as np
import pandas as pd
import pytz

from lumibot.brokers import Broker
from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.data_sources import DataSourceBacktesting
from lumibot.entities import Asset, Order, Position, SmartLimitConfig, TradingFee
from lumibot.tools.smart_limit_utils import build_price_ladder, compute_final_price, compute_mid, expected_fill_price, infer_tick_size, round_to_tick
from lumibot.tools.lumibot_logger import get_logger
from lumibot.tools.helpers import (
    get_multileg_quantity_units,
    parse_timestep_qty_and_unit,
    safe_tz_floor,
    safe_tz_localize,
)
from lumibot.trading_builtins import CustomStream

try:
    from lumibot.backtesting.thetadata_backtesting_pandas import ThetaDataBacktestingPandas
except Exception:  # pragma: no cover - optional dependency
    ThetaDataBacktestingPandas = None

logger = get_logger(__name__)


# Typical initial margin requirements for common futures contracts
# Used for backtesting to simulate margin deduction/release
TYPICAL_FUTURES_MARGINS = {
    # CME Micro E-mini Futures
    "MES": 1300,      # Micro E-mini S&P 500 (~$1,300)
    "MNQ": 1700,      # Micro E-mini Nasdaq-100 (~$1,700)
    "MYM": 1100,      # Micro E-mini Dow (~$1,100)
    "M2K": 800,       # Micro E-mini Russell 2000 (~$800)
    "MCL": 1500,      # Micro Crude Oil (~$1,500)
    "MGC": 1200,      # Micro Gold (~$1,200)

    # CME Standard E-mini Futures
    "ES": 13000,      # E-mini S&P 500 (~$13,000)
    "NQ": 17000,      # E-mini Nasdaq-100 (~$17,000)
    "YM": 11000,      # E-mini Dow (~$11,000)
    "RTY": 8000,      # E-mini Russell 2000 (~$8,000)

    # CME Full-Size Futures
    "CL": 8000,       # Crude Oil (~$8,000)
    "GC": 10000,      # Gold (~$10,000)
    "SI": 14000,      # Silver (~$14,000)
    "NG": 3000,       # Natural Gas (~$3,000)
    "HG": 4000,       # Copper (~$4,000)

    # CME Currency Futures
    "6E": 2500,       # Euro FX (~$2,500)
    "6J": 3000,       # Japanese Yen (~$3,000)
    "6B": 2800,       # British Pound (~$2,800)
    "6C": 2000,       # Canadian Dollar (~$2,000)

    # CME Interest Rate Futures
    "ZB": 4000,       # 30-Year T-Bond (~$4,000)
    "ZN": 2000,       # 10-Year T-Note (~$2,000)
    "ZF": 1500,       # 5-Year T-Note (~$1,500)
    "ZT": 800,        # 2-Year T-Note (~$800)

    # CME Agricultural Futures
    "ZC": 2000,       # Corn (~$2,000)
    "ZS": 3000,       # Soybeans (~$3,000)
    "ZW": 2500,       # Wheat (~$2,500)
    "ZL": 1500,       # Soybean Oil (~$1,500)

    # Default for unknown futures
    "DEFAULT": 5000,  # Conservative default
}

from lumibot.tools.index_option_roots import INDEX_WEEKLY_ROOTS as INDEX_ROOT_ALIASES  # noqa: E402

INDEX_LIKE_SYMBOLS = {
    "SPX", "SPXW",
    "NDX", "NDXP",
    "VIX", "VIXW",
    "RUT", "RUTW",
    "XSP", "DJX", "OEX", "XEO",
}


def get_futures_margin_requirement(asset: Asset) -> float:
    """
    Get the initial margin requirement for a futures contract.

    This is used in backtesting to simulate the margin deduction when opening
    a futures position and margin release when closing.

    Args:
        asset: The futures Asset object

    Returns:
        float: Initial margin requirement in dollars

    Note:
        These are TYPICAL values and may not match current broker requirements.
        For live trading, brokers handle margin internally.
    """
    symbol = asset.symbol.upper()

    # Try exact match first
    if symbol in TYPICAL_FUTURES_MARGINS:
        return TYPICAL_FUTURES_MARGINS[symbol]

    # Try base symbol (remove month/year codes like "ESH4" or "MESZ25" -> "ES" / "MES")
    import re
    contract_root = re.sub(r"[FGHJKMNQUVXZ]\d{1,2}$", "", symbol)
    if contract_root and contract_root in TYPICAL_FUTURES_MARGINS:
        return TYPICAL_FUTURES_MARGINS[contract_root]

    base_symbol = ''.join(c for c in symbol if c.isalpha())
    if base_symbol in TYPICAL_FUTURES_MARGINS:
        return TYPICAL_FUTURES_MARGINS[base_symbol]

    # Unknown contract - use conservative default
    logger.warning(
        f"Unknown futures contract '{symbol}'. Using default margin of "
        f"${TYPICAL_FUTURES_MARGINS['DEFAULT']:.2f}. "
        f"Consider adding this contract to TYPICAL_FUTURES_MARGINS."
    )
    return TYPICAL_FUTURES_MARGINS["DEFAULT"]


# Marks a remembered "no recent bars" answer in BacktestingBroker._recent_real_bars.
_NO_RECENT_BARS = object()


class BacktestingBroker(Broker):
    # Metainfo
    IS_BACKTESTING_BROKER = True

    def __init__(
        self,
        data_source,
        option_source=None,
        connect_stream=True,
        max_workers=20,
        config=None,
        option_early_assignment_enabled=False,
        option_early_assignment_max_dte_days=1,
        option_early_assignment_max_extrinsic=0.05,
        **kwargs,
    ):
        super().__init__(name="backtesting", data_source=data_source,
                         option_source=option_source, connect_stream=connect_stream, **kwargs)
        # Calling init methods
        self.max_workers = max_workers
        self.option_source = option_source

        # Legacy strategy.backtest code will always pass in a config even for Brokers that don't need it, so
        # catch it here and ignore it in this class. Child classes that need it should error check it themselves.
        # self._config = config

        # Check if data source is a backtesting data source
        if not (isinstance(self.data_source, DataSourceBacktesting) or
                (hasattr(self.data_source, 'IS_BACKTESTING_DATA_SOURCE') and
                 self.data_source.IS_BACKTESTING_DATA_SOURCE)):
            raise ValueError("Must provide a backtesting data_source to run with a BacktestingBroker")

        # Market session caching for performance optimization
        self._market_session_cache = OrderedDict()  # LRU-style cache
        self._cache_max_size = 500

        # Simple day-based session dict for O(1) lookup
        self._daily_sessions = {}  # {date: [(start, end), ...]}
        self._sessions_built = False

        # Prefetchers (optional). Some builds/tests won't configure these.
        # Initialize to None so attribute checks are safe in processing code.
        self.prefetcher = None
        self.hybrid_prefetcher = None
        self._last_cache_clear = None
        # Market open lookup cache (populated when calendars are initialized)
        self._market_open_cache = {}
        self._trading_day_date_set = set()
        self._trading_close_values = None
        self._trading_close_datetimes = None
        self._trading_market_open_values = None
        self._time_to_open_cache_datetime = None
        self._time_to_open_cache_value = None
        self._time_to_close_cache_datetime = None
        self._time_to_close_cache_value = None
        self._time_to_close_session_bounds = None
        self._next_trading_day_cache_datetime = None
        self._next_trading_day_cache_value = None
        # Track per-strategy futures lots for accurate margin/P&L when flipping
        self._futures_lot_ledgers = defaultdict(list)
        from lumibot.backtesting.perpetuals import PerpetualAccount
        self._perpetuals = PerpetualAccount(self)

        # Backtest-only trade audit telemetry (NVDA/SPX investigations).
        #
        # WHY: Investigations sometimes require a per-fill record of the inputs used to decide fills
        # (OHLC bars, quote bid/ask, spread gating, SMART_LIMIT model inputs, underlying quotes, etc.).
        # This can add overhead and widen CSV outputs, so keep it disabled by default and gate behind
        # `LUMIBOT_BACKTEST_AUDIT=1`.
        self._backtest_audit_enabled = self._truthy_env(os.environ.get("LUMIBOT_BACKTEST_AUDIT"))

        # Early-assignment model (short physical-settled options only).
        # Opt-in by default; can be enabled per strategy via parameters.
        self._option_early_assignment_default_enabled = self._coerce_to_bool(
            option_early_assignment_enabled,
            False,
        )
        self._option_early_assignment_default_max_dte_days = self._coerce_to_int(
            option_early_assignment_max_dte_days,
            1,
            minimum=1,
        )
        self._option_early_assignment_default_max_extrinsic = self._coerce_to_float(
            option_early_assignment_max_extrinsic,
            0.05,
            minimum=0.0,
        )
        self._option_early_assignment_config_cache = {}
        self._option_early_assignment_last_eval = {}
        # Track end-of-data to prevent infinite loops when end date is in the future
        self._end_of_trading_days_reached = False

    @staticmethod
    def _normalize_asset_type(value: Any) -> str:
        raw = str(value or "").strip().lower()
        if "." in raw:
            raw = raw.split(".")[-1]
        return raw

    def _mark_end_of_trading_days(self, now):
        if self._end_of_trading_days_reached:
            return

        self._end_of_trading_days_reached = True
        logger.warning(
            "Backtesting reached end of available trading days data; stopping at %s",
            now,
        )
        if self.data_source.datetime_end > now:
            self.data_source.datetime_end = now
        if self.option_source and hasattr(self.option_source, "datetime_end"):
            if self.option_source.datetime_end > now:
                self.option_source.datetime_end = now
    def initialize_market_calendars(self, trading_days_df):
        """Initialize trading calendar and eagerly build caches for backtesting."""
        super().initialize_market_calendars(trading_days_df)
        # Prepare caches when calendar is set
        self._market_open_cache = {}
        self._trading_day_date_set = set()
        self._trading_close_values = None
        self._trading_close_datetimes = None
        self._trading_market_open_values = None
        self._time_to_open_cache_datetime = None
        self._time_to_open_cache_value = None
        self._time_to_close_cache_datetime = None
        self._time_to_close_cache_value = None
        self._time_to_close_session_bounds = None
        self._next_trading_day_cache_datetime = None
        self._next_trading_day_cache_value = None
        self._daily_sessions = {}
        self._sessions_built = False
        if self._trading_days is None or len(self._trading_days) == 0:
            return
        self._market_open_cache = self._trading_days['market_open'].to_dict()
        self._trading_day_date_set = set(self._trading_days.index.date)
        self._trading_close_values = self._trading_days.index.values
        self._trading_close_datetimes = self._trading_days.index.tolist()
        self._trading_market_open_values = self._trading_days["market_open"].tolist()
        for close_time in self._trading_days.index:
            open_time = self._market_open_cache[close_time]
            for dt in (open_time, close_time):
                day = dt.date()
                sess = (open_time, close_time)
                self._daily_sessions.setdefault(day, [])
                if sess not in self._daily_sessions[day]:
                    self._daily_sessions[day].append(sess)
        self._sessions_built = True

    def _build_daily_sessions(self):
        """Build day-based session dict for fast O(1) day lookup."""
        if (
            self._trading_days is None or
            len(self._trading_days) == 0 or
            self._sessions_built
        ):
            return

        # Optimize: Convert market_open column to dict once to avoid many .at calls
        if not self._market_open_cache:
            self._market_open_cache = self._trading_days['market_open'].to_dict()

        # Group sessions by day for fast lookup
        for close_time in self._trading_days.index:
            open_time = self._market_open_cache[close_time]

            # Add to both days the session might span
            for dt in [open_time, close_time]:
                day = dt.date()
                if day not in self._daily_sessions:
                    self._daily_sessions[day] = []
                if (open_time, close_time) not in self._daily_sessions[day]:
                    self._daily_sessions[day].append((open_time, close_time))

        self._sessions_built = True

    def _ensure_market_open_cache(self):
        """Populate the market-open cache if it has not been initialized."""
        if self._market_open_cache or self._trading_days is None:
            return
        self._market_open_cache = self._trading_days['market_open'].to_dict()

    def _get_market_open_for_close(self, close_time):
        self._ensure_market_open_cache()
        return self._market_open_cache.get(close_time)

    def _contiguous_session_time(self, now, idx):
        """Return remaining time when sessions share a boundary (e.g., futures, crypto)."""
        next_idx = idx + 1
        if next_idx >= len(self._trading_days):
            return None

        trading_close_datetimes = getattr(self, "_trading_close_datetimes", None)
        if trading_close_datetimes is None:
            trading_close_datetimes = self._trading_days.index.tolist()
            self._trading_close_datetimes = trading_close_datetimes
        market_open_values = getattr(self, "_trading_market_open_values", None)
        if market_open_values is None:
            market_open_values = self._trading_days["market_open"].tolist()
            self._trading_market_open_values = market_open_values

        next_close = trading_close_datetimes[next_idx]
        next_open = market_open_values[next_idx]
        if next_open <= now < next_close:
            return (next_close - now).total_seconds()

        return None

    def _is_market_open_dict(self, now):
        """Fast O(1) day lookup then check few sessions."""
        if not self._sessions_built:
            self._build_daily_sessions()

        # O(1) lookup by day, then check just a few sessions
        day = now.date()
        sessions = self._daily_sessions.get(day, [])

        for start, end in sessions:
            # Daily backtests (PandasData w/ timestep="day") often produce calendars where
            # ``market_open == market_close`` (single timestamp per day). Treat that instant
            # as "open" so StrategyExecutor doesn't skip all iterations.
            if start == end:
                if now == start:
                    return True
                continue
            if start <= now < end:
                return True
        return False

    @property
    def datetime(self):
        return self.data_source.get_datetime()

    def _get_balances_at_broker(self, quote_asset, strategy):
        """
        Get the balances of the broker
        """
        # return self._data_source.get_balances()
        pass

    def _get_tick(self, order: Order):
        """TODO: Review this function with Rob"""
        pass

    def get_historical_account_value(self):
        pass

    def get_active_tracked_orders(self, strategy: str, asset=None) -> list[Order]:
        """Return active (open/submitted/new) orders for the given strategy.

        Backtests can accumulate tens of thousands of filled orders over long windows.
        Scanning all tracked orders and calling ``Order.is_active()`` each bar is a major
        performance bottleneck, so this method sources active orders directly from the
        broker's active-order buckets.
        """
        active_orders: list[Order] = []
        try:
            buckets = (
                self._unprocessed_orders.get_list(),
                self._new_orders.get_list(),
                self._partially_filled_orders.get_list(),
            )
        except Exception:
            # Fallback to the slower path if internal buckets are unavailable.
            orders = self.get_tracked_orders(strategy=strategy)
            if not orders:
                return []
            return [
                o for o in orders
                if o.is_active() and (asset is None or getattr(o, "asset", None) == asset)
            ]

        for bucket in buckets:
            for order in bucket:
                if getattr(order, "strategy", None) != strategy:
                    continue
                if asset is not None and getattr(order, "asset", None) != asset:
                    continue
                # Buckets should already contain only active orders, but keep a defensive check.
                if order.is_active():
                    active_orders.append(order)
        return active_orders

    # =========Internal functions==================

    def _update_datetime(self, update_dt, cash=None, portfolio_value=None, positions=None, initial_budget=None, orders=None):
        """Works with either timedelta or datetime input
        and updates the datetime of the broker.

        Parameters
        ----------
        update_dt : timedelta, int, float, or datetime
            The time to advance by (if timedelta/int/float) or the new datetime
        cash : float, optional
            Current cash balance
        portfolio_value : float, optional
            Current portfolio value
        positions : list, optional
            List of minimal position dicts from Position.to_minimal_dict()
        initial_budget : float, optional
            Initial budget for calculating return percentage
        orders : list, optional
            List of minimal order dicts from Order.to_minimal_dict()
        """
        tz = self.datetime.tzinfo
        is_pytz = isinstance(tz, (pytz.tzinfo.StaticTzInfo, pytz.tzinfo.DstTzInfo))

        previous_datetime = self.datetime

        if isinstance(update_dt, timedelta):
            new_datetime = self.datetime + update_dt
        elif isinstance(update_dt, int) or isinstance(update_dt, float):
            new_datetime = self.datetime + timedelta(seconds=update_dt)
        else:
            new_datetime = update_dt

        # pytz.normalize reads pytz-specific tzinfo fields. Convert other aware
        # timezone implementations first, preserving the instant and broker zone.
        if is_pytz:
            if new_datetime.tzinfo is not None:
                new_datetime = new_datetime.astimezone(tz)
            new_datetime = tz.normalize(new_datetime)

        # Guard against non-advancing timestamps (e.g., DST ambiguity)
        if new_datetime <= previous_datetime:
            new_datetime = previous_datetime + timedelta(minutes=1)
            if is_pytz:
                new_datetime = tz.normalize(new_datetime)

        # The simulation's configured end also bounds final lifecycle marks.
        # Oversleeping must not make valuation request data outside that window.
        # Once at the bound, retain the terminal clock instead of the ordinary
        # non-advancing/DST fallback moving it one more minute into the future.
        new_datetime = min(new_datetime, self.data_source.datetime_end)
        if new_datetime <= previous_datetime:
            return

        self.data_source._update_datetime(
            new_datetime,
            cash=cash,
            portfolio_value=portfolio_value,
            positions=positions,
            initial_budget=initial_budget,
            orders=orders
        )
        if self.option_source:
            self.option_source._update_datetime(new_datetime, cash=cash, portfolio_value=portfolio_value)

    # =========Clock functions=====================

    def should_continue(self):
        """In production mode always returns True.
        Needs to be overloaded for backtesting to
        check if the limit datetime was reached"""

        if self._end_of_trading_days_reached:
            return False

        # If we are at the end of the data source, we should stop
        if self.datetime >= self.data_source.datetime_end:
            return False

        # All other cases we should continue
        return True

    def is_market_open(self):
        """Return True if market is open else false"""
        now = self.datetime

        # Handle 24/7 markets immediately
        if self.market == "24/7":
            return True

        # Simple, fast cache with timestamp key
        cache_key = int(now.timestamp() * 1000)

        # Check cache first
        if cache_key in self._market_session_cache:
            self._market_session_cache.move_to_end(cache_key)
            return self._market_session_cache[cache_key]

        # Use fast day-based dict lookup
        result = self._is_market_open_dict(now)

        # Cache result with LRU eviction
        self._market_session_cache[cache_key] = result
        if len(self._market_session_cache) > self._cache_max_size:
            self._market_session_cache.popitem(last=False)

        return result

    def _get_next_trading_day(self):
        now = self.datetime
        if now == getattr(self, "_next_trading_day_cache_datetime", None):
            return getattr(self, "_next_trading_day_cache_value", None)

        market_open_values = self._trading_days["market_open"].values
        now_value = pd.Timestamp(now).asm8
        idx = market_open_values.searchsorted(now_value, side="right")
        if idx >= len(self._trading_days):
            self._mark_end_of_trading_days(now)
            self._next_trading_day_cache_datetime = now
            self._next_trading_day_cache_value = None
            return None

        result = self._trading_days["market_open"].iat[idx].to_pydatetime()
        self._next_trading_day_cache_datetime = now
        self._next_trading_day_cache_value = result
        return result

    def get_time_to_open(self):
        """Return the remaining time for the market to open in seconds"""
        now = self.datetime
        if now == getattr(self, "_time_to_open_cache_datetime", None):
            return getattr(self, "_time_to_open_cache_value", None)

        trading_close_values = getattr(self, "_trading_close_values", None)
        if trading_close_values is None:
            trading_close_values = self._trading_days.index.values
            self._trading_close_values = trading_close_values
        market_open_values = getattr(self, "_trading_market_open_values", None)
        if market_open_values is None:
            market_open_values = self._trading_days["market_open"].tolist()
            self._trading_market_open_values = market_open_values

        now_value = pd.Timestamp(now).asm8
        idx = trading_close_values.searchsorted(now_value, side="right")
        if idx >= len(self._trading_days):
            self._mark_end_of_trading_days(now)
            self._time_to_open_cache_datetime = now
            self._time_to_open_cache_value = None
            return None

        open_time = market_open_values[idx]
        if logger.isEnabledFor(logging.DEBUG):
            next_close = self._trading_days.index[idx]
            logger.debug(
                "[BROKER DEBUG] get_time_to_open: now=%s, next_trading_day=%s, open_time=%s",
                now,
                next_close,
                open_time,
            )

        # For Backtesting, sometimes the user can just pass in dates (i.e. 2023-08-01) and not datetimes
        # In this case the "now" variable is starting at midnight, so we need to adjust the open_time to be actual
        # market open time.  In the case where the user passes in a valid trading day, use that time
        # as the start of trading instead of market open.
        # BUT: Only do this if the current day (now.date()) is actually a trading day
        if self.IS_BACKTESTING_BROKER and now > open_time:
            # Check if now.date() is in trading days before overriding
            now_date = now.date() if hasattr(now, 'date') else now
            trading_day_dates = getattr(self, "_trading_day_date_set", None) or set(self._trading_days.index.date)
            if now_date in trading_day_dates:
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(
                        "[BROKER DEBUG] Overriding open_time to datetime_start because now (%s) is on a trading day but after market open",
                        now,
                    )
                open_time = self.data_source.datetime_start
            else:
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(
                        "[BROKER DEBUG] NOT overriding open_time because now (%s) is NOT a trading day",
                        now,
                    )

        if now >= open_time:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "[BROKER DEBUG] Market already open: now=%s >= open_time=%s, returning 0",
                    now,
                    open_time,
                )
            self._time_to_open_cache_datetime = now
            self._time_to_open_cache_value = 0
            return 0

        delta = open_time - now
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("[BROKER DEBUG] Market opens in %s seconds", delta.total_seconds())
        result = delta.total_seconds()
        self._time_to_open_cache_datetime = now
        self._time_to_open_cache_value = result
        return result

    def get_time_to_close(self):
        """Return the remaining time for the market to close in seconds"""
        now = self.datetime
        if now == getattr(self, "_time_to_close_cache_datetime", None):
            return getattr(self, "_time_to_close_cache_value", None)

        # PERF: during an active session, now advances monotonically inside the same
        # [market_open, market_close) interval for up to 390 consecutive minute bars.
        # Avoid per-minute pd.Timestamp(now).asm8 + searchsorted when still inside it.
        session_bounds = self.__dict__.get("_time_to_close_session_bounds")
        if session_bounds is not None:
            cached_open, cached_close = session_bounds
            if cached_open <= now < cached_close:
                result = (cached_close - now).total_seconds()
                self._time_to_close_cache_datetime = now
                self._time_to_close_cache_value = result
                return result

        trading_close_values = getattr(self, "_trading_close_values", None)
        if trading_close_values is None:
            trading_close_values = self._trading_days.index.values
            self._trading_close_values = trading_close_values
        trading_close_datetimes = getattr(self, "_trading_close_datetimes", None)
        if trading_close_datetimes is None:
            trading_close_datetimes = self._trading_days.index.tolist()
            self._trading_close_datetimes = trading_close_datetimes
        market_open_values = getattr(self, "_trading_market_open_values", None)
        if market_open_values is None:
            market_open_values = self._trading_days["market_open"].tolist()
            self._trading_market_open_values = market_open_values

        now_value = pd.Timestamp(now).asm8
        idx = trading_close_values.searchsorted(now_value, side="left")

        if idx >= len(self._trading_days):
            self._mark_end_of_trading_days(now)
            # Return None to signal that backtesting should stop
            self._time_to_close_cache_datetime = now
            self._time_to_close_cache_value = None
            return None

        market_close = trading_close_datetimes[idx]
        market_open = market_open_values[idx]

        # If we're before the market opens for the found trading day,
        # count the whole time until that day's market close so the clock
        # can advance instead of stalling.
        if now < market_open:
            delta = market_close - now
            result = delta.total_seconds()
            self._time_to_close_cache_datetime = now
            self._time_to_close_cache_value = result
            return result

        delta_seconds = (market_close - now).total_seconds()
        if delta_seconds > 0:
            self.__dict__["_time_to_close_session_bounds"] = (market_open, market_close)
        if delta_seconds <= 0:
            contiguous_seconds = self._contiguous_session_time(now, idx)
            if contiguous_seconds is not None:
                self._time_to_close_cache_datetime = now
                self._time_to_close_cache_value = contiguous_seconds
                return contiguous_seconds

            logger.debug(
                "Backtesting clock reached or passed market close (%s >= %s); returning 0 seconds.",
                now,
                market_close,
            )
            self._time_to_close_cache_datetime = now
            self._time_to_close_cache_value = 0.0
            return 0.0

        self._time_to_close_cache_datetime = now
        self._time_to_close_cache_value = delta_seconds
        return delta_seconds

    def _await_market_to_open(self, timedelta=None, strategy=None):
        # Process outstanding orders first before waiting for market to open
        # or else they don't get processed until the next day
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "[BROKER DEBUG] _await_market_to_open called, current datetime=%s, timedelta=%s",
                self.datetime,
                timedelta,
            )
        self.process_pending_orders(strategy=strategy)

        time_to_open = self.get_time_to_open()
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("[BROKER DEBUG] get_time_to_open returned: %s", time_to_open)

        # If None is returned, it means we've reached the end of available trading days
        if time_to_open is None:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug("[BROKER DEBUG] time_to_open is None, returning early")
            return

        # Allow the caller to specify a buffer (in minutes) before the actual open
        if timedelta:
            time_to_open -= 60 * timedelta
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "[BROKER DEBUG] Adjusted time_to_open for timedelta buffer: %s",
                    time_to_open,
                )

        # Only advance time if there is something positive to advance;
        # prevents zero or negative time updates.
        if time_to_open <= 0:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "[BROKER DEBUG] time_to_open <= 0 (%s), returning without advancing time",
                    time_to_open,
                )
            return

        # A next session outside the exclusive backtest window is not an
        # event to simulate. Keep the last real simulation clock for final
        # valuation rather than jumping to a closed weekend/holiday boundary.
        if self.datetime.timestamp() + float(time_to_open) >= self.data_source.datetime_end.timestamp():
            self._end_of_trading_days_reached = True
            return

        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("[BROKER DEBUG] Advancing time by %s seconds", time_to_open)
        self._update_datetime(time_to_open)

    def _await_market_to_close(self, timedelta=None, strategy=None):
        """Wait until market closes or specified time before close"""
        # Process outstanding orders first before waiting for market to close
        # or else they don't get processed until the next day
        self.process_pending_orders(strategy=strategy)

        result = self.get_time_to_close()

        # If get_time_to_close returned None (e.g., market already closed or error), do nothing.
        if result is None:
            return

        time_to_close = result

        if timedelta is not None:
            time_to_close -= 60 * timedelta

        # Only advance time if there is positive time remaining.
        if time_to_close > 0:
            self._advance_checking_resting_orders(time_to_close, strategy)
        # Execute any pending Market-On-Close (tif="cls") orders at the closing auction bar.
        if timedelta == 0 and strategy is not None:
            strategy_name = getattr(strategy, "_name", strategy)
            if any(
                self._normalize_time_in_force(o) == "cls"
                for o in self._between_run_pending_orders(strategy_name)
            ):
                self.process_pending_orders(strategy=strategy)
        # If the calculated time is non-positive (e.g., exactly `minutes_before_closing` before
        # the close), do nothing. Nudging by 1 second can shift the simulated timestamp off
        # bar boundaries (e.g., 17:59:01), which breaks parity and can cause subtle lookups.
        # Otherwise (result <= 0 initially), the market is already closed.

    # =========Resting orders between strategy runs==================
    #
    # A stop or limit rests at the broker and can fill at any moment, not only when the
    # strategy runs. When the clock is about to jump over loaded bars (a strategy that runs
    # every 15 minutes or once a day on minute bars), the jump stops at each bar on which a
    # resting order can fill and lets `process_pending_orders` fill it with its ordinary
    # rules. Finding those bars is array work on the bars already in memory: no data is
    # requested, and a jump with nothing to fill costs a few array comparisons per order.

    _check_resting_orders_between_runs = True
    _BETWEEN_RUN_STOP_TYPES = (Order.OrderType.STOP, Order.OrderType.STOP_LIMIT, Order.OrderType.TRAIL)
    _BETWEEN_RUN_RESTING_TYPES = (Order.OrderType.LIMIT,) + _BETWEEN_RUN_STOP_TYPES

    @staticmethod
    def _between_run_ns(dt) -> int:
        """UTC nanoseconds of a clock value, in integer math (float ns loses whole bars)."""
        return int(dt.timestamp()) * 1_000_000_000 + int(getattr(dt, "microsecond", 0)) * 1_000

    def _between_run_pending_orders(self, strategy_name) -> list:
        u = getattr(self, "_unprocessed_orders", None)
        n = getattr(self, "_new_orders", None)
        p = getattr(self, "_partially_filled_orders", None)
        # PERF: Fast-exit when all three SafeLists are empty without allocating list/set.
        if (
            (u is None or (hasattr(u, "_list") and not u._list))
            and (n is None or (hasattr(n, "_list") and not n._list))
            and (p is None or (hasattr(p, "_list") and not p._list))
        ):
            return []
        pending = []
        seen = set()
        for bucket in (u, n, p):
            if not bucket:
                continue
            get_list = getattr(bucket, "get_list", None)
            for order in get_list() if callable(get_list) else bucket:
                if getattr(order, "strategy", None) == strategy_name and id(order) not in seen:
                    seen.add(id(order))
                    pending.append(order)
        return pending

    def _between_run_order_is_checked(self, order) -> bool:
        """Mirror of the orders `process_pending_orders` evaluates on a bar's range."""
        if not order.is_active() or order.dependent_order_filled:
            return False
        if order.order_class in (Order.OrderClass.OCO, Order.OrderClass.MULTILEG):
            return False
        if getattr(order, "_smart_limit_managed_by_parent", False) or getattr(
            order, "_package_limit_managed_by_parent", False
        ):
            return False
        return order.is_buy_order() or order.is_sell_order()

    @staticmethod
    def _datalines_match_live_df(data_obj) -> bool:
        """True iff `data_obj.datalines` and `_index_values_ns` still match live `data_obj.df`
        (same DataFrame object, same index identity, same length, and identical BlockManager blocks)."""
        df = getattr(data_obj, "df", None)
        if not isinstance(df, pd.DataFrame) or len(df) == 0:
            return False
        index_ns = getattr(data_obj, "_index_values_ns", None)
        if index_ns is None or len(index_ns) != len(df):
            return False
        expected_idx_ref = getattr(data_obj, "_index_values_ns_index_ref", None)
        if expected_idx_ref is not None and df.index is not expected_idx_ref:
            return False
        dl_df_ref = getattr(data_obj, "_datalines_df_ref", None)
        if dl_df_ref is not None and df is not dl_df_ref:
            return False
        dl_cols_ref = getattr(data_obj, "_datalines_cols_ref", None)
        if dl_cols_ref is not None and df.columns is not dl_cols_ref:
            return False
        dl_block_vals = getattr(data_obj, "_datalines_block_vals", None)
        if dl_block_vals is not None:
            df_mgr = getattr(df, "_mgr", None)
            blocks = getattr(df_mgr, "blocks", None) if df_mgr is not None else None
            if blocks is None or len(blocks) != len(dl_block_vals):
                return False
            for i in range(len(blocks)):
                if blocks[i].values is not dl_block_vals[i]:
                    return False
        return True

    def _between_run_bar_arrays(self, order):
        """Loaded intraday bars the engine fills ``order`` from, as arrays; None when there are none."""
        data_source = self.data_source
        finder = getattr(data_source, "find_asset_in_data_store", None)
        store = getattr(data_source, "_data_store", None)
        if not callable(finder) or not isinstance(store, dict):
            return None
        # Remember the resolved store key per order, invalidating whenever the store size,
        # revision, or key presence changes, and always reading the live Data / datalines /
        # index arrays from `store` so same-size reloads or in-place df refreshes are never stale.
        cache = self.__dict__.setdefault("_between_run_series_keys", {})
        store_size = len(store)
        store_rev = getattr(data_source, "_data_store_revision", 0)
        cached = cache.get(order.identifier)
        key = None
        if (
            cached is not None
            and cached[0] == store_size
            and cached[1] == store_rev
            and cached[2] is data_source
            and cached[3] is store
            and (cached[4] is None or cached[4] in store)
        ):
            key = cached[4]
        else:
            timestep = self._resolve_order_fill_timestep(order, getattr(data_source, "_timestep", "minute"))
            try:
                unit = parse_timestep_qty_and_unit(str(timestep))[1]
            except Exception:
                unit = str(timestep)
            if str(unit or "").strip().lower() in {"minute", "hour"}:
                asset = order.asset if order.asset.asset_type != "crypto" else (order.asset, order.quote)
                try:
                    key = finder(asset, order.quote, timestep)
                except Exception:
                    key = None
            if len(cache) > 4096:
                cache.clear()
            cache[order.identifier] = (store_size, store_rev, data_source, store, key)
        data = store.get(key) if key is not None else None
        if data is None or str(getattr(data, "timestep", "") or "") == "day":
            return None
        df = getattr(data, "df", None)
        lines = getattr(data, "datalines", None)
        index_ns = getattr(data, "_index_values_ns", None)
        stale_against_df = isinstance(df, pd.DataFrame) and len(df) > 0 and not self._datalines_match_live_df(data)
        if stale_against_df:
            if not isinstance(df.index, pd.DatetimeIndex) or any(c not in df.columns for c in ("open", "high", "low")):
                return None
            try:
                dti = df.index
                try:
                    dti = dti.as_unit("ns")
                except (AttributeError, TypeError):
                    pass
                live_index_ns = dti.asi8
                live_lines = {}
                for col_name in ("open", "high", "low", "bar_is_observed", "bid", "ask"):
                    if col_name in df.columns:
                        col_arr = df[col_name].to_numpy()
                        live_lines[col_name] = type("_LiveLine", (), {"dataline": col_arr})()
                return data, live_index_ns, live_lines
            except Exception:
                return None
        if index_ns is None or not lines or any(name not in lines for name in ("open", "high", "low")):
            return None
        return data, index_ns, lines

    @staticmethod
    def _between_run_column(lines, name, start, stop):
        line = lines.get(name)
        if line is None:
            return None
        try:
            return np.asarray(line.dataline[start:stop], dtype=float)
        except (TypeError, ValueError):
            return None

    def _between_run_first_fill_bar(self, order, lines, start, stop, forced, trail_work):
        """Offset from ``start`` of the first bar in ``[start, stop)`` on which ``order`` can fill.

        The conditions are the vector form of `stop_order` / `limit_order`: a sell stop can
        fill when the bar's low is at or under it (the gap case opens under it, so its low is
        too), a buy limit when the low is at or under it, and the mirror for the other side.
        They may flag a bar the full rules then decline (for example a target that yields to
        its stop on a both-touched bar); the engine decides, this only finds where to look.
        """
        open_ = self._between_run_column(lines, "open", start, stop)
        high = self._between_run_column(lines, "high", start, stop)
        low = self._between_run_column(lines, "low", start, stop)
        if open_ is None or high is None or low is None:
            return None
        with np.errstate(invalid="ignore"):
            valid = (open_ > 0) & (high > 0) & (low > 0)
            observed = lines.get("bar_is_observed")
            if observed is not None:
                valid &= np.asarray(observed.dataline[start:stop]).astype(bool)

            is_sell = order.is_sell_order()
            order_type = order.order_type
            if order_type is Order.OrderType.TRAIL:
                trail_work.append((order, high if is_sell else low, valid))
            if forced:
                hit = valid
            elif order_type not in self._BETWEEN_RUN_RESTING_TYPES:
                return None
            elif order_type is Order.OrderType.TRAIL:
                hit = self._between_run_trail_hits(order, high, low, valid)
            elif order_type is Order.OrderType.LIMIT or (
                order_type is Order.OrderType.STOP_LIMIT and order.price_triggered
            ):
                limit = self._coerce_price(order.limit_price)
                if limit is None or math.isnan(limit):
                    return None
                hit = valid & ((high >= limit) if is_sell else (low <= limit))
                if is_sell and limit <= 0:
                    hit = valid
                if order_type is Order.OrderType.LIMIT:
                    # With bid/ask on the bar the engine fills limits from the quote.
                    bid = self._between_run_column(lines, "bid", start, stop)
                    ask = self._between_run_column(lines, "ask", start, stop)
                    if bid is not None and ask is not None:
                        quoted = (bid > 0) & (ask > 0)
                        if observed is not None:
                            quoted &= np.asarray(observed.dataline[start:stop]).astype(bool)
                        hit = hit | (quoted & ((limit <= ask) if is_sell else (limit >= bid)))
            else:
                stop_price = self._coerce_price(order.stop_price)
                if stop_price is None or self._is_invalid_price(stop_price):
                    return None
                hit = valid & ((low <= stop_price) if is_sell else (high >= stop_price))
        if hit is None or not hit.any():
            return None
        return int(np.argmax(hit))

    def _between_run_trail_hits(self, order, high, low, valid):
        """Bars on which a trailing stop is reached, following the stop bar by bar.

        Same order of events as the engine on each bar: the bar is checked against the stop
        as it stood after the previous bar, then the stop follows this bar's high (sell) or
        low (buy).
        """
        is_sell = order.is_sell_order()
        percent = order.trail_percent
        amount = order.trail_price
        favorable = high if is_sell else low
        worst = -np.inf if is_sell else np.inf
        if percent is not None:
            potential = favorable * ((1 - float(percent)) if is_sell else (1 + float(percent)))
        elif amount is not None:
            potential = favorable - float(amount) if is_sell else favorable + float(amount)
        else:
            return None
        potential = np.where(valid, potential, worst)
        current = self._coerce_price(order.get_current_trail_stop_price())
        if current is None or math.isnan(current):
            current = worst
        if is_sell:
            after = np.maximum(np.maximum.accumulate(potential), current)
        else:
            after = np.minimum(np.minimum.accumulate(potential), current)
        before = np.empty_like(after)
        before[0] = current
        before[1:] = after[:-1]
        if is_sell:
            return valid & (before > 0) & (low <= before)
        return valid & np.isfinite(before) & (high >= before)

    def _next_between_run_event(self, strategy, target, forced_orders=(), pending=None):
        """Time of the next loaded bar before ``target`` on which a pending order can fill.

        Also moves trailing stops along the bars that are skipped, so a stop that is not
        reached still follows every high (or low) the market made.
        """
        if callable(getattr(self.data_source, "get_backtest_fill_price", None)):
            return None
        if pending is None:
            pending = self._between_run_pending_orders(strategy.name)
        if not pending:
            return None
        now_ns = self._between_run_ns(self.datetime)
        end_ns = self._between_run_ns(target)
        forced_ids = {id(order) for order in forced_orders} if forced_orders else ()
        event_ns = None
        trail_work = []
        bounds_by_idx = {}
        for order in pending:
            forced = (
                (id(order) in forced_ids if forced_ids else False)
                or (
                    order.order_type is Order.OrderType.MARKET
                    and self._normalize_time_in_force(order) not in {"cls", "opg"}
                )
            )
            if not forced and order.order_type not in self._BETWEEN_RUN_RESTING_TYPES:
                continue
            if not self._between_run_order_is_checked(order):
                continue
            found = self._between_run_bar_arrays(order)
            if found is None:
                continue
            data_obj, index_ns, lines = found
            idx_id = id(index_ns)
            cached_bounds = bounds_by_idx.get(idx_id)
            if cached_bounds is None:
                # Bars strictly between now and the target: the bar at `now` was checked by the
                # run that just finished, the bar at `target` is checked by the next run.
                # Fast-path using Data's monotonic cursor (avoids 2x np.searchsorted when no
                # intermediate bar exists, e.g., 5m strategy running on native 5m bars!).
                cur_i = getattr(data_obj, "_iter_count_cursor_i", None)
                n_idx = len(index_ns)
                if (
                    cur_i is not None
                    and 0 <= cur_i < n_idx
                    and int(index_ns[cur_i]) == now_ns
                    and (cur_i + 1 >= n_idx or int(index_ns[cur_i + 1]) > now_ns)
                ):
                    start = cur_i + 1
                    if start >= n_idx or int(index_ns[start]) >= end_ns:
                        stop = start
                    else:
                        stop = int(np.searchsorted(index_ns, end_ns, side="left"))
                else:
                    start = int(np.searchsorted(index_ns, now_ns, side="right"))
                    if start >= n_idx or int(index_ns[start]) >= end_ns:
                        stop = start
                    else:
                        stop = int(np.searchsorted(index_ns, end_ns, side="left"))
                cached_bounds = (start, stop)
                bounds_by_idx[idx_id] = cached_bounds
            start, stop = cached_bounds
            if stop <= start:
                continue
            trail_count = len(trail_work)
            offset = self._between_run_first_fill_bar(order, lines, start, stop, forced, trail_work)
            if len(trail_work) > trail_count:
                trail_work[-1] = trail_work[-1] + (index_ns[start:stop],)
            if offset is None:
                continue
            bar_ns = int(index_ns[start + offset])
            if event_ns is None or bar_ns < event_ns:
                event_ns = bar_ns

        for order, favorable, valid, bar_times in trail_work:
            # Bars before the event bar (all of them when there is no event) only move the stop.
            count = len(bar_times) if event_ns is None else int(np.searchsorted(bar_times, event_ns, side="left"))
            seen = favorable[:count][valid[:count]]
            if len(seen):
                order.update_trail_stop_price(float(seen.max() if order.is_sell_order() else seen.min()))

        if event_ns is None:
            return None
        tz = self.datetime.tzinfo
        seconds, nanos = divmod(event_ns, 1_000_000_000)
        return datetime.fromtimestamp(seconds, tz) + timedelta(microseconds=nanos // 1_000)

    def _advance_checking_resting_orders(self, update_dt, strategy, after_event=None, **progress):
        """Advance the clock like `_update_datetime`, filling resting orders on the way.

        ``after_event`` runs after each bar on which orders were processed, so the strategy's
        fill callbacks see the fill at the time it happened. An order submitted from such a
        callback is processed on the following bar, as it would be for a strategy that runs
        on every bar.
        """
        if strategy is None or not self._check_resting_orders_between_runs:
            return self._update_datetime(update_dt, **progress)
        initial_pending = self._between_run_pending_orders(strategy.name)
        if not initial_pending:
            return self._update_datetime(update_dt, **progress)

        now = self.datetime
        if isinstance(update_dt, timedelta):
            target = now + update_dt
        elif isinstance(update_dt, (int, float)):
            target = now + timedelta(seconds=update_dt)
        else:
            target = update_dt
        tz = now.tzinfo
        if isinstance(tz, (pytz.tzinfo.StaticTzInfo, pytz.tzinfo.DstTzInfo)):
            if target.tzinfo is not None:
                target = target.astimezone(tz)
            target = tz.normalize(target)
        target = min(target, self.data_source.datetime_end)
        if target <= now:
            return self._update_datetime(update_dt, **progress)

        forced_orders = ()
        moved = False
        cur_pending = initial_pending
        while True:
            event_dt = self._next_between_run_event(strategy, target, forced_orders, pending=cur_pending)
            cur_pending = None
            if event_dt is None or not (self.datetime < event_dt < target):
                break
            moved = True
            known = {id(order) for order in self._between_run_pending_orders(strategy.name)}
            self._update_datetime(event_dt)
            if not self.is_market_open():
                # Loaded bars outside the session (pre-market, overnight) do not fill resting orders.
                forced_orders = ()
                continue
            self.process_pending_orders(strategy=strategy)
            if after_event is not None:
                after_event()
            forced_orders = [
                order for order in self._between_run_pending_orders(strategy.name) if id(order) not in known
            ]
        # Untouched clock: advance exactly as before. Otherwise land on the same target.
        return self._update_datetime(target if moved else update_dt, **progress)

    # =========Positions functions==================
    def _pull_broker_position(self, asset):
        """Given an asset, get the broker representation
        of the corresponding asset"""
        orders = []
        quantity = 0
        for position in self._filled_positions:
            if position.asset == asset:
                orders.extend(position.orders)
                quantity += position.quantity

        response = Position("", asset, quantity, orders=orders)
        return response

    def _pull_broker_positions(self, strategy=None):
        """Get the broker representation of all positions"""
        response = self._filled_positions.get_list()
        return response

    def _parse_broker_position(self, broker_position, strategy, orders=None):
        """parse a broker position representation
        into a position object"""
        broker_position.strategy = strategy
        return broker_position

    # =======Orders and assets functions=========

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        """parse a broker order representation
        to an order object"""
        order = response
        return order

    def _pull_broker_order(self, identifier):
        """Get a broker order representation by its id"""
        for order in self._tracked_orders:
            if order.identifier == identifier:
                return order
        return None

    def _pull_broker_all_orders(self):
        """Get the broker open orders"""
        orders = self.get_all_orders()
        return orders

    def _flatten_order(self, order):
        """Some submitted orders may triggers other orders.
        _flatten_order returns a list containing the derived orders"""
        # OCO order does not include the main parent (entry) order becuase that has been placed earlier. Only the
        # child (exit) orders are included in the list
        orders = []
        if order.order_class is not Order.OrderClass.OCO:
            orders.append(order)

        if order.is_parent():
            for child_order in order.child_orders:
                orders.extend(self._flatten_order(child_order))

        # This entire else block should be depricated as child orders should be built in the Order.__init__()
        # to ensure that the proper orders are created up front.
        else:
            # David M - Note sure what case this "empty" block is supposed to support.  Why is it adding itself and
            # a stop loss order?  But not a potential limit order?
            if order.order_class == "" or order.order_class is None:
                orders.append(order)
                if order.stop_price:
                    stop_limit_price = getattr(order, "stop_limit_price", None)
                    trail_price = getattr(order, "trail_price", None)
                    trail_percent = getattr(order, "trail_percent", None)

                    if stop_limit_price is not None:
                        child_order_type = Order.OrderType.STOP_LIMIT
                    elif trail_price is not None or trail_percent is not None:
                        child_order_type = Order.OrderType.TRAIL
                    else:
                        child_order_type = Order.OrderType.STOP

                    stop_loss_order = Order(
                        order.strategy,
                        order.asset,
                        order.quantity,
                        order.side,
                        stop_price=order.stop_price,
                        stop_limit_price=stop_limit_price,
                        trail_price=trail_price,
                        trail_percent=trail_percent,
                        quote=order.quote,
                        order_type=child_order_type,
                    )
                    stop_loss_order = self._parse_broker_order(stop_loss_order, order.strategy)
                    orders.append(stop_loss_order)

            elif order.order_class is Order.OrderClass.OCO:
                stop_limit_price = getattr(order, "stop_limit_price", None)
                stop_child_type = Order.OrderType.STOP_LIMIT if stop_limit_price else Order.OrderType.STOP
                child_pos = {
                    "position_side": getattr(order, "position_side", None),
                    "position_id": getattr(order, "position_id", None),
                    "reduce_only": getattr(order, "reduce_only", False),
                }
                stop_loss_order = Order(
                    order.strategy,
                    order.asset,
                    order.quantity,
                    order.side,
                    stop_price=order.stop_price,
                    stop_limit_price=stop_limit_price,
                    quote=order.quote,
                    order_type=stop_child_type,
                    **child_pos,
                )
                orders.append(stop_loss_order)

                limit_order = Order(
                    order.strategy,
                    order.asset,
                    order.quantity,
                    order.side,
                    limit_price=order.limit_price,
                    quote=order.quote,
                    order_type=Order.OrderType.LIMIT,
                    **child_pos,
                )
                orders.append(limit_order)

                stop_loss_order.dependent_order = limit_order
                limit_order.dependent_order = stop_loss_order

            elif order.order_class in [Order.OrderClass.BRACKET, Order.OrderClass.OTO]:
                side = Order.OrderSide.SELL if order.is_buy_order() else Order.OrderSide.BUY
                is_perpetual = getattr(order.asset, "asset_type", None) == Asset.AssetType.CRYPTO_FUTURE
                child_pos = {
                    "position_side": getattr(order, "position_side", None),
                    "position_id": getattr(order, "position_id", None),
                    "reduce_only": True if is_perpetual else getattr(order, "reduce_only", False),
                }
                if (order.order_class is Order.OrderClass.BRACKET or
                        (order.order_class is Order.OrderClass.OTO and order.secondary_stop_price)):
                    secondary_stop_limit_price = getattr(order, "secondary_stop_limit_price", None)
                    secondary_trail_price = getattr(order, "secondary_trail_price", None)
                    secondary_trail_percent = getattr(order, "secondary_trail_percent", None)

                    if secondary_stop_limit_price is not None:
                        child_order_type = Order.OrderType.STOP_LIMIT
                    elif secondary_trail_price is not None or secondary_trail_percent is not None:
                        child_order_type = Order.OrderType.TRAIL
                    else:
                        child_order_type = Order.OrderType.STOP

                    stop_loss_order = Order(
                        order.strategy,
                        order.asset,
                        order.quantity,
                        side,
                        stop_price=order.secondary_stop_price,
                        stop_limit_price=secondary_stop_limit_price,
                        trail_price=secondary_trail_price,
                        trail_percent=secondary_trail_percent,
                        quote=order.quote,
                        order_type=child_order_type,
                        **child_pos,
                    )
                    orders.append(stop_loss_order)

                if (order.order_class is Order.OrderClass.BRACKET or
                        (order.order_class is Order.OrderClass.OTO and order.secondary_limit_price)):
                    limit_order = Order(
                        order.strategy,
                        order.asset,
                        order.quantity,
                        side,
                        limit_price=order.secondary_limit_price,
                        quote=order.quote,
                        order_type=Order.OrderType.LIMIT,
                        **child_pos,
                    )
                    orders.append(limit_order)

                if order.order_class is Order.OrderClass.BRACKET:
                    stop_loss_order.dependent_order = limit_order
                    limit_order.dependent_order = stop_loss_order

        return orders

    _CANCEL_SCOPE_UNSET = object()

    def _cancel_open_orders_for_asset(
        self,
        strategy_name: str,
        asset: Asset,
        exclude_identifiers: set | None = None,
        *,
        cancel_sides: set | None = None,
        cancel_reduce_only_direction: str | None = None,
        quote=_CANCEL_SCOPE_UNSET,
        exchange=_CANCEL_SCOPE_UNSET,
        position_side=_CANCEL_SCOPE_UNSET,
        position_id=_CANCEL_SCOPE_UNSET,
    ):
        """Cancel any still-active orders for the given asset in backtesting.

        When a position is force-closed (manual exit or cash settlement) we need to ensure any
        remaining bracket/OTO child orders do not continue to execute against a zero position.
        """

        if exclude_identifiers is None:
            exclude_identifiers = set()

        if strategy_name is None or asset is None:
            return

        in_stream_thread = threading.current_thread().name.startswith(f"broker_{self.name}")

        # Track which orders have been canceled to avoid duplicate processing
        canceled_identifiers = set()

        def _cancel_inline(order: Order):
            if order.identifier in canceled_identifiers:
                return

            # BUGFIX: Only process CANCELED event if the order is actually active
            # Don't try to cancel orders that are already filled or canceled
            if order.is_active():
                canceled_identifiers.add(order.identifier)
                self._process_trade_event(order, self.CANCELED_ORDER)
            else:
                logger.debug(f"Order {order.identifier} not active (status={order.status}), skipping cancel event")
                canceled_identifiers.add(order.identifier)

            for child in order.child_orders:
                _cancel_inline(child)

        # PERF: Only active orders can be canceled; scanning full order history is
        # extremely expensive in long intraday option strategies.
        open_orders = self.get_active_tracked_orders(strategy=strategy_name)

        # Build a set of all child order identifiers to skip them in the main loop
        # (they will be handled by their parent orders)
        child_order_identifiers = set()
        for tracked_order in open_orders:
            for child in getattr(tracked_order, "child_orders", []) or []:
                child_order_identifiers.add(child.identifier)

        def _matches_cancel_sides(order: Order) -> bool:
            if cancel_sides is None and cancel_reduce_only_direction is None:
                return True
            if cancel_sides is not None and getattr(order, "side", None) in cancel_sides:
                return True
            if cancel_reduce_only_direction is not None and getattr(order, "reduce_only", False):
                if cancel_reduce_only_direction == "buy" and order.is_buy_order():
                    return True
                if cancel_reduce_only_direction == "sell" and order.is_sell_order():
                    return True
            for child in getattr(order, "child_orders", []) or []:
                if _matches_cancel_sides(child):
                    return True
            return False

        quote_scoped = quote is not self._CANCEL_SCOPE_UNSET
        exchange_scoped = exchange is not self._CANCEL_SCOPE_UNSET
        position_side_scoped = position_side is not self._CANCEL_SCOPE_UNSET and position_side is not None
        position_id_scoped = position_id is not self._CANCEL_SCOPE_UNSET and position_id is not None
        scope_futures = (
            getattr(asset, "asset_type", None) in {Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE}
            and (quote_scoped or exchange_scoped)
        )
        default_ds_exch = getattr(getattr(self, "data_source", None), "exchange", None)
        if quote_scoped:
            if isinstance(quote, str):
                want_q = quote.strip().upper() or "USD"
            else:
                want_q = str(getattr(quote, "symbol", "") or "").strip().upper() or "USD"
        else:
            want_q = None
        if exchange_scoped:
            want_e = str(exchange if exchange is not None else (default_ds_exch or "")).strip().upper() or "AUTO"
        else:
            want_e = None

        for tracked_order in open_orders:
            if tracked_order.identifier in exclude_identifiers:
                continue
            if tracked_order.identifier in canceled_identifiers:
                continue
            # Skip child orders - they will be handled by their parent
            if tracked_order.identifier in child_order_identifiers:
                continue
            if scope_futures:
                oq = getattr(tracked_order, "quote", None)
                if isinstance(oq, str):
                    oq_key = oq.strip().upper() or "USD"
                else:
                    oq_key = str(getattr(oq, "symbol", "") or "").strip().upper() or "USD"
                oe = getattr(tracked_order, "exchange", None)
                oe_key = str(oe if oe is not None else (default_ds_exch or "")).strip().upper() or "AUTO"
                if quote_scoped and oq_key != want_q:
                    continue
                if exchange_scoped and oe_key != want_e:
                    continue
            if position_id_scoped:
                if getattr(tracked_order, "position_id", None) != position_id:
                    continue
            if position_side_scoped:
                o_pside = getattr(tracked_order, "position_side", None)
                if o_pside is not None and o_pside != position_side:
                    continue
            if tracked_order.asset != asset:
                continue
            if not _matches_cancel_sides(tracked_order):
                continue
            if in_stream_thread:
                _cancel_inline(tracked_order)
            else:
                self.cancel_order(tracked_order)

    def _process_filled_order(self, order, price, quantity):
        """
        BackTesting needs to create/update positions when orders are filled becuase there is no broker to do it
        """
        # This is a parent order, typically for a Multileg strategy. The parent order itself is expected to be
        # filled after all child orders are filled.
        if order.is_parent() and order.order_class in [Order.OrderClass.MULTILEG, Order.OrderClass.OCO]:
            order.avg_fill_price = price
            order.quantity = quantity
            order.add_transaction(price, quantity)
            order.status = Order.OrderStatus.FILLED
            order.set_filled()

            self._new_orders.remove(order.identifier, key="identifier")
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            self._partially_filled_orders.remove(order.identifier, key="identifier")

            self._track_filled_order(order)

            return None

        existing_position = self._position_for_order(order)
        previous_quantity = existing_position._quantity if existing_position is not None else Decimal(0)
        previous_average = existing_position.avg_fill_price if existing_position is not None else None

        # The terminal event carries this execution's price, not a cumulative
        # average. Preserve the value of earlier partial executions.
        prior_quantity = sum((Decimal(str(fill.quantity)) for fill in order.transactions), Decimal(0))
        prior_value = sum((Decimal(str(fill.price)) * Decimal(str(fill.quantity))
                           for fill in order.transactions), Decimal(0))
        order.avg_fill_price = float(
            (prior_value + Decimal(str(price)) * Decimal(str(quantity)))
            / (prior_quantity + Decimal(str(quantity)))
        )

        position = super()._process_filled_order(order, price, quantity)
        if existing_position:
            position.add_order(order, quantity)  # Add will update quantity, but not double count the order
            self._update_position_fill_basis(position, previous_quantity, previous_average, price)
            if position.quantity == 0:
                logger.info(f"Position {position} liquidated")
                self._filled_positions.remove(position)
                # If the position is flat after this fill, ensure any remaining close-only orders
                # (stops/trailing stops/limits) do not continue to trade against a zero position.
                #
                # WHY: Some strategies (including example strategies) submit multiple exit orders
                # without explicitly wrapping them in a BRACKET/OCO. In broker reality, "SELL"
                # is treated as closing a long position unless the user explicitly requests a short
                # side (SELL_SHORT / SELL_TO_OPEN). When a long position is liquidated, remaining
                # close-only SELL orders should be canceled rather than opening an unintended short.
                cancel_sides = None
                cancel_ro_dir = None
                if previous_quantity > 0 and order.is_sell_order():
                    cancel_sides = {Order.OrderSide.SELL, Order.OrderSide.SELL_TO_CLOSE}
                    cancel_ro_dir = "sell"
                elif previous_quantity < 0 and order.is_buy_order():
                    cancel_sides = {Order.OrderSide.BUY_TO_COVER, Order.OrderSide.BUY_TO_CLOSE}
                    cancel_ro_dir = "buy"
                elif getattr(order, "side", None) in {Order.OrderSide.SELL, Order.OrderSide.SELL_TO_CLOSE}:
                    cancel_sides = {Order.OrderSide.SELL, Order.OrderSide.SELL_TO_CLOSE}
                    cancel_ro_dir = "sell"
                elif getattr(order, "side", None) in {Order.OrderSide.BUY_TO_COVER, Order.OrderSide.BUY_TO_CLOSE}:
                    cancel_sides = {Order.OrderSide.BUY_TO_COVER, Order.OrderSide.BUY_TO_CLOSE}
                    cancel_ro_dir = "buy"

                if cancel_sides is not None and order.asset.asset_type != Asset.AssetType.CRYPTO_FUTURE:
                    pos_side = getattr(position, "position_side", None)
                    if pos_side is None:
                        pos_side = getattr(order, "position_side", None)
                    pos_id = getattr(position, "position_id", None)
                    if pos_id is None:
                        pos_id = getattr(order, "position_id", None)
                    self._cancel_open_orders_for_asset(
                        order.strategy,
                        order.asset,
                        {order.identifier},
                        cancel_sides=cancel_sides,
                        cancel_reduce_only_direction=cancel_ro_dir,
                        quote=getattr(position, "quote", None) if getattr(position, "quote", None) is not None else getattr(order, "quote", None),
                        exchange=getattr(position, "exchange", None) if getattr(position, "exchange", None) is not None else getattr(order, "exchange", None),
                        position_side=pos_side,
                        position_id=pos_id,
                    )
        else:
            self._update_position_fill_basis(position, previous_quantity, previous_average, price)
            self._filled_positions.append(position)  # New position, add it to the tracker

        position = self._normalize_prediction_net_position(order, price, position)
        if order.asset.asset_type == Asset.AssetType.CRYPTO_FUTURE:
            self._perpetuals.sync_position(position)

        # If this is a child order, update the parent order status if all children are filled or cancelled.
        if order.parent_identifier:
            parent_order = self.get_tracked_order(order.parent_identifier, use_placeholders=True)
            self._update_parent_order_status(parent_order)
        return position

    def _track_filled_order(self, order: Order) -> None:
        """Record a filled order without incurring O(n) SafeList membership scans."""
        if order is None:
            return
        identifier = getattr(order, "identifier", None)
        if identifier is None:
            self._filled_orders.append(order)
            return

        filled_ids = getattr(self, "_filled_order_identifiers", None)
        if filled_ids is None:
            filled_ids = set()
            setattr(self, "_filled_order_identifiers", filled_ids)

        if identifier in filled_ids:
            return
        filled_ids.add(identifier)
        self._filled_orders.append(order)

    @staticmethod
    def _update_position_fill_basis(position, previous_quantity, previous_average, price):
        """Maintain average entry price from executed deltas, not order quantity.

        Reductions realize P&L without changing the remaining entry basis. A
        crossing fill opens the opposite side at this fill's price. Live brokers
        continue to own their reported position basis; this is backtesting only.
        """
        current_quantity = position._quantity
        if current_quantity == 0:
            position.avg_fill_price = None
        elif previous_quantity == 0 or previous_quantity * current_quantity < 0:
            position.avg_fill_price = float(price)
        elif abs(current_quantity) > abs(previous_quantity):
            if previous_average is None:
                position.avg_fill_price = None
            else:
                added_quantity = abs(current_quantity) - abs(previous_quantity)
                position.avg_fill_price = float(
                    (abs(previous_quantity) * Decimal(str(previous_average))
                     + added_quantity * Decimal(str(price))) / abs(current_quantity)
                )
        else:
            position.avg_fill_price = previous_average

    def _process_partially_filled_order(self, order, price, quantity):
        """
        BackTesting needs to create/update positions when orders are partially filled becuase there is no broker
        to do it
        """
        existing_position = self._position_for_order(order)
        previous_quantity = existing_position._quantity if existing_position is not None else Decimal(0)
        previous_average = existing_position.avg_fill_price if existing_position is not None else None
        stored_order, position = super()._process_partially_filled_order(order, price, quantity)
        if existing_position:
            position.add_order(stored_order, quantity)  # Add will update quantity, but not double count the order
        self._update_position_fill_basis(position, previous_quantity, previous_average, price)
        if existing_position is None:
            self._filled_positions.append(position)
        elif position.quantity == 0:
            self._filled_positions.remove(position)
            cancel_sides = None
            cancel_ro_dir = None
            if previous_quantity > 0 and order.is_sell_order():
                cancel_sides = {Order.OrderSide.SELL, Order.OrderSide.SELL_TO_CLOSE}
                cancel_ro_dir = "sell"
            elif previous_quantity < 0 and order.is_buy_order():
                cancel_sides = {Order.OrderSide.BUY_TO_COVER, Order.OrderSide.BUY_TO_CLOSE}
                cancel_ro_dir = "buy"
            if cancel_sides is not None and order.asset.asset_type != Asset.AssetType.CRYPTO_FUTURE:
                pos_side = getattr(position, "position_side", None)
                if pos_side is None:
                    pos_side = getattr(order, "position_side", None)
                pos_id = getattr(position, "position_id", None)
                if pos_id is None:
                    pos_id = getattr(order, "position_id", None)
                self._cancel_open_orders_for_asset(
                    order.strategy,
                    order.asset,
                    {order.identifier},
                    cancel_sides=cancel_sides,
                    cancel_reduce_only_direction=cancel_ro_dir,
                    quote=getattr(position, "quote", None) if getattr(position, "quote", None) is not None else getattr(order, "quote", None),
                    exchange=getattr(position, "exchange", None) if getattr(position, "exchange", None) is not None else getattr(order, "exchange", None),
                    position_side=pos_side,
                    position_id=pos_id,
                )
        if self._prediction_opposite(order.asset) is not None or getattr(order, "reduce_only", False):
            order.avg_fill_price = order.get_fill_price()
        position = self._normalize_prediction_net_position(order, price, position)
        if order.asset.asset_type == Asset.AssetType.CRYPTO_FUTURE:
            self._perpetuals.sync_position(position)
        return stored_order, position

    def _prediction_opposite(self, asset):
        if asset.asset_type != "prediction_contract":
            return None
        resolver = getattr(self.data_source, "get_prediction_contract_opposite", None)
        return resolver(asset) if callable(resolver) else None

    def _normalize_prediction_net_position(self, order, price, position):
        opposite = self._prediction_opposite(order.asset)
        if opposite is None:
            return position
        selected = self.get_tracked_position(order.strategy, order.asset)
        other = self.get_tracked_position(order.strategy, opposite)
        selected_quantity = Decimal(str(selected.quantity)) if selected is not None else Decimal(0)
        other_quantity = Decimal(str(other.quantity)) if other is not None else Decimal(0)
        net = selected_quantity - other_quantity
        target = selected if net > 0 else other if net < 0 else None
        target_asset = order.asset if net > 0 else opposite
        old_quantity = Decimal(str(target.quantity)) if target is not None else Decimal(0)
        for candidate in (selected, other):
            if candidate is not None and candidate is not target:
                self._filled_positions.remove(candidate)
        if not net:
            return Position(order.strategy, order.asset, 0, orders=[order])
        if target is None:
            basis = float(price) if target_asset == order.asset else 1 - float(price)
            target = Position(order.strategy, target_asset, abs(net), orders=[order], avg_fill_price=basis)
            self._filled_positions.append(target)
        else:
            if abs(net) > old_quantity and target.avg_fill_price is not None:
                basis = Decimal(str(price)) if target_asset == order.asset else Decimal(1) - Decimal(str(price))
                target.avg_fill_price = float((old_quantity * Decimal(str(target.avg_fill_price)) +
                                              (abs(net) - old_quantity) * basis) / abs(net))
            target.quantity = abs(net)
            target.add_order(order)
        return target if target.asset == order.asset else Position(order.strategy, order.asset, 0, orders=[order])

    def _process_cash_settlement(self, order, price, quantity):
        """
        Delegate to Broker-level lifecycle handling.
        """
        super()._process_cash_settlement(order, price, quantity)

    @staticmethod
    def _multileg_fill_summary(children):
        """Summarize actual leg fills in the same units as package limits."""
        quantity, ratios = get_multileg_quantity_units(child.quantity for child in children)
        price = sum(
            Decimal(str(child.get_fill_price())) * ratio * (1 if child.is_buy_order() else -1)
            for child, ratio in zip(children, ratios) if child.get_fill_price() is not None
        )
        return quantity, price

    def _update_parent_order_status(self, order: Order):
        """Update the status of a parent order based on the status of its child orders."""
        if order is None or not order.is_parent():
            return

        child_states = [
            (child.is_active(), child.is_filled(), child.is_canceled())
            for child in order.child_orders
        ]

        if any(active for active, _, _ in child_states):
            return

        if all(cancelled for _, _, cancelled in child_states):
            self.cancel_order(order)
            return

        if (order.order_class is Order.OrderClass.MULTILEG
                and not all(filled for _, filled, _ in child_states)):
            # Terminal incomplete legs leave residual exposure, not a complete
            # package fill. Cancellation preserves already-filled children.
            self.cancel_order(order)
            return

        if any(filled for _, filled, _ in child_states):
            filled_children = [child for child in order.child_orders if child.is_filled()]

            if filled_children:
                # Aggregate quantity across all legs using absolute values to ensure totals remain positive.
                aggregated_qty = sum(
                    Decimal(str(abs(float(child.quantity)))) for child in filled_children
                )

                # Compute a net price similar to the legacy logic used when synthesising parent fills.
                net_price = Decimal("0")
                for child in filled_children:
                    fill_price = child.get_fill_price()
                    if fill_price is None:
                        continue

                    signed = Decimal(str(fill_price))
                    if child.is_sell_order():
                        signed *= Decimal("-1")
                    net_price += signed

                if order.order_class is Order.OrderClass.MULTILEG:
                    aggregated_qty, net_price = self._multileg_fill_summary(filled_children)
                order.quantity = aggregated_qty
                order.avg_fill_price = net_price
                order.trade_cost = 0.0

            was_filled = order.is_filled()
            order.status = Order.OrderStatus.FILLED
            order.set_filled()
            self._new_orders.remove(order.identifier, key="identifier")
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            self._partially_filled_orders.remove(order.identifier, key="identifier")
            if not was_filled:
                # The legs carry the fills. Give the parent a final row so readers of the
                # trade-event log do not show the combo as pending forever. "legs_filled" with no
                # filled quantity is not a fill to downstream trade counters, which count fill
                # statuses or a nonzero filled quantity, so trade counts do not change.
                self._record_trade_event_row(order, order.avg_fill_price, None, 1, status=self.MULTILEG_LEGS_FILLED)

            self._track_filled_order(order)

    def _sync_futures_order_asset_metadata(self, order) -> None:
        """Preserve resolved futures multiplier/min_tick on recreated order assets."""
        if order is None:
            return
        sync_fn = getattr(getattr(self, "data_source", None), "_sync_futures_contract_metadata", None)
        if not callable(sync_fn):
            return
        ds_exch = getattr(self.data_source, "exchange", None)
        order_quote = getattr(order, "quote", None)
        order_exch = getattr(order, "exchange", None) or ds_exch

        def _invoke_sync(target_asset, quote_val, exch_val) -> None:
            try:
                sync_fn(target_asset, quote=quote_val, exchange=exch_val)
            except TypeError:
                sync_fn(target_asset)

        asset = getattr(order, "asset", None)
        if asset is not None:
            _invoke_sync(asset, order_quote, order_exch)
        for child in getattr(order, "child_orders", None) or []:
            child_asset = getattr(child, "asset", None)
            if child_asset is not None:
                child_quote = getattr(child, "quote", None) or order_quote
                child_exch = getattr(child, "exchange", None) or order_exch
                _invoke_sync(child_asset, child_quote, child_exch)

    def _detach_shared_futures_order_assets(self, order) -> None:
        """Bind each futures order and child to its own Asset copy so shared Asset objects
        reused across currencies, venues, or expiries never overwrite another order/position's
        resolved multiplier or min_tick."""
        if order is None:
            return
        import copy as _copy

        def _maybe_clone(asset_obj):
            if asset_obj is None:
                return asset_obj
            raw_type = str(getattr(asset_obj, "asset_type", "") or "").strip().lower()
            if "." in raw_type:
                raw_type = raw_type.split(".")[-1]
            if raw_type in {"future", "cont_future"}:
                try:
                    return _copy.copy(asset_obj)
                except Exception:
                    return asset_obj
            return asset_obj

        orig_asset = getattr(order, "asset", None)
        cloned_asset = _maybe_clone(orig_asset)
        if cloned_asset is not orig_asset:
            order.asset = cloned_asset
        for child in getattr(order, "child_orders", None) or []:
            child_asset = getattr(child, "asset", None)
            if child_asset is not None:
                if child_asset is orig_asset:
                    child.asset = cloned_asset
                else:
                    child.asset = _maybe_clone(child_asset)

    def _submit_order(self, order):
        """Submit an order for an asset"""

        if order is None:
            raise ValueError("BacktestingBroker cannot submit a null order")

        self._detach_shared_futures_order_assets(order)
        self._sync_futures_order_asset_metadata(order)

        resolver = getattr(self.data_source, "resolve_order_asset", None)
        if callable(resolver):
            original_asset = order.asset
            resolved_asset = resolver(order, self.get_tracked_positions(order.strategy))
            if resolved_asset is not original_asset:
                order.asset = resolved_asset
                # Protective children must keep the parent's physical contract,
                # even if they become active after the continuous chart rolls.
                for child in order.child_orders or []:
                    if child.asset == original_asset:
                        child.asset = resolved_asset
        self._sync_futures_order_asset_metadata(order)

        self._validate_data_source_order(order)

        # Optional audit trail (submission-time context).
        #
        # Invariant: audit collection must never break backtests; any errors must be swallowed.
        audit_enabled = self._audit_enabled()
        if audit_enabled:
            try:
                self._audit_merge(order, self._audit_submit_fields(order), overwrite=False)
            except Exception:
                pass

        # Submit regular and Bracket/OTO orders now.
        # OCO orders have no parent orders, so do not submit this "main" order. The children of an OCO will be
        # submitted below. Bracket/OTO orders will be submitted here, but their child orders will not be submitted
        # until the parent order is filled
        if order.order_class is not Order.OrderClass.OCO:
            if getattr(order, "_perpetual_submitted_at", None) is None:
                order._perpetual_submitted_at = self.datetime
            order.update_raw(order)
            self.stream.dispatch(
                self.NEW_ORDER,
                wait_until_complete=True,
                order=order,
            )

        # Only an OCO order submits the child orders immediately. Bracket/OTO child orders are not submitted until
        # the parent order is filled
        else:
            # Keep the OCO parent as a placeholder order so it can still be looked up by ID.
            self.stream.dispatch(
                self.PLACEHOLDER_ORDER,
                wait_until_complete=True,
                order=order,
            )
            for child in order.child_orders:
                if getattr(child, "_perpetual_submitted_at", None) is None:
                    child._perpetual_submitted_at = self.datetime
                # Ensure OCO child orders get the same submission-time audit context (and do not
                # rely solely on the parent placeholder).
                if audit_enabled:
                    try:
                        self._audit_merge(child, self._audit_submit_fields(child), overwrite=False)
                    except Exception:
                        pass

                child.parent_identifier = order.identifier
                child.update_raw(child)
                self.stream.dispatch(
                    self.NEW_ORDER,
                    wait_until_complete=True,
                    order=child,
                )

        return order

    def _submit_orders(self, orders, is_multileg=False, **kwargs):
        """Submit multiple orders for an asset"""

        # Check that orders is a list and not zero
        if not orders or not isinstance(orders, list) or len(orders) == 0:
            # Log an error and return an empty list
            logger.error("No orders to submit to broker when calling submit_orders")
            return []

        results = []
        for order in orders:
            results.append(self.submit_order(order))

        if is_multileg:
            # Each leg uses a different option asset, just use the base symbol.
            symbol = orders[0].asset.symbol
            # Multileg parents are scheduling containers (they do not represent a real tradable).
            #
            # Using a concrete asset_type like STOCK here causes subtle issues for index option
            # combos (e.g. SPX): the parent would be a "stock" symbol with no OHLC/quotes, which
            # can trigger SMART_LIMIT timeouts/cancellations and block strategies that wait for
            # orders to fully complete. Use the dedicated MULTILEG asset_type instead.
            parent_asset = Asset(symbol=symbol, asset_type=Asset.AssetType.MULTILEG)
            parent_order_type = kwargs.get("order_type", orders[0].order_type)
            parent_smart_limit = None

            if str(parent_order_type) == str(Order.OrderType.SMART_LIMIT):
                # Package SMART_LIMIT: treat the multileg parent as the smart order and fill the
                # child legs atomically when the parent becomes executable.
                parent_order_type = Order.OrderType.SMART_LIMIT
                parent_smart_limit = (
                    kwargs.get("smart_limit")
                    or getattr(orders[0], "smart_limit", None)
                    or SmartLimitConfig()
                )
                for child in orders:
                    setattr(child, "_smart_limit_managed_by_parent", True)

            # Tradier multileg orders pass broker-specific order types like "credit"/"debit"/"even"
            # which are not executable order types in LumiBot. The multileg parent is a placeholder,
            # so normalize to a standard type to avoid raising.
            if parent_smart_limit is None:
                if isinstance(parent_order_type, str) and parent_order_type.lower() in {"credit", "debit", "even"}:
                    parent_order_type = Order.OrderType.LIMIT
                else:
                    try:
                        parent_order_type = (
                            parent_order_type
                            if isinstance(parent_order_type, Order.OrderType) or parent_order_type is None
                            else Order.OrderType(parent_order_type)
                        )
                    except ValueError:
                        parent_order_type = Order.OrderType.MARKET
            # Credit/debit/even multileg submits pass `price` as the absolute net
            # limit. Persist it on the parent so wait/status tools and audit logs
            # see the package limit the agent calculated.
            parent_limit_price = kwargs.get("price", None)
            if parent_limit_price is None:
                parent_limit_price = kwargs.get("limit_price", None)
            if parent_limit_price is not None:
                try:
                    parent_limit_price = float(parent_limit_price)
                    if not math.isfinite(parent_limit_price):
                        parent_limit_price = None
                except Exception:
                    parent_limit_price = None

            parent_order = Order(
                asset=parent_asset,
                strategy=orders[0].strategy,
                order_class=Order.OrderClass.MULTILEG,
                side=orders[0].side,
                quantity=get_multileg_quantity_units(child.quantity for child in orders)[0],
                order_type=parent_order_type,
                limit_price=parent_limit_price if parent_order_type == Order.OrderType.LIMIT else None,
                tag=orders[0].tag,
                status=Order.OrderStatus.SUBMITTED
            )
            if parent_smart_limit is not None:
                parent_order.smart_limit = parent_smart_limit

            for o in orders:
                o.parent_identifier = parent_order.identifier

            # A credit/debit/even package fills as one package: every leg on the
            # same bar, only when the net of the executable leg prices meets the
            # limit. Quoted legs must not bypass that limit by filling individually.
            if parent_smart_limit is None:
                package_limit = self._signed_package_limit(kwargs.get("order_type"), parent_limit_price)
                if package_limit is not None:
                    parent_order._package_net_limit = package_limit
                    for child in orders:
                        setattr(child, "_package_limit_managed_by_parent", True)
                elif self._is_atomic_market_package(parent_order_type, orders):
                    # A market multi-leg order (a spread, condor, straddle...) is one
                    # package at the broker: every leg fills together or none does.
                    # Filling each leg whenever its own contract next prints would hold
                    # naked legs for minutes or days on illiquid options.
                    parent_order._package_atomic_market = True
                    for child in orders:
                        setattr(child, "_package_limit_managed_by_parent", True)

            parent_order.child_orders = orders
            self._unprocessed_orders.append(parent_order)
            # Backtesting must be deterministic: process the NEW_ORDER event inline so the parent
            # multileg order is tracked consistently before the simulation clock advances.
            self.stream.dispatch(self.NEW_ORDER, wait_until_complete=True, order=parent_order)
            return [parent_order]

        return results

    def _validate_data_source_order(self, order):
        validator = getattr(getattr(self, "data_source", None), "validate_order", None)
        if callable(validator):
            validator(order)

    # Waiting cannot advance simulated time. A market or resting order fills when pending
    # orders are processed after the iteration, so a wait inside the iteration would block
    # forever. Return the order as it is now; it fills on the usual next processing step.
    _WAIT_NOTE = (
        "wait_for_order_execution in a backtest returns at once: the order fills when the "
        "backtest processes orders after this iteration, not during the wait. Check its "
        "status on the next iteration or in on_filled_order."
    )

    def _note_backtest_wait(self, orders):
        if any(not order.is_filled() and not order.is_canceled() for order in orders) and not getattr(
                self, "_wait_noted", False):
            self._wait_noted = True
            self.logger.warning(self._WAIT_NOTE)

    def wait_for_order_execution(self, order):
        """Return immediately in a backtest (see ``_WAIT_NOTE``)."""
        self._note_backtest_wait([order])
        return order

    def wait_for_orders_execution(self, orders):
        """Return immediately in a backtest (see ``_WAIT_NOTE``)."""
        self._note_backtest_wait(list(orders))
        return orders

    def cancel_order(self, order):
        """Cancel an order"""
        self.stream.dispatch(
            self.CANCELED_ORDER,
            wait_until_complete=True,
            order=order,
        )
        # Cancel all child orders as well
        for child in order.child_orders or []:
            if child is None:
                continue
            # Never overwrite already-closed child orders (e.g., OCO winners).
            if not child.is_active():
                continue
            self.cancel_order(child)

        # Child cancellations (including DAY expiry) must reconcile their
        # package just as fills do. Keep working siblings and filled exposure;
        # the existing parent-status owner decides when the package is closed.
        if order.parent_identifier:
            parent = self.get_tracked_order(order.parent_identifier, use_placeholders=True)
            if (parent is not None
                    and parent.order_class is Order.OrderClass.MULTILEG
                    and not parent.is_canceled()
                    and not parent.is_filled()):
                self._update_parent_order_status(parent)

    def _modify_order(self, order: Order, limit_price: Union[float, None] = None,
                      stop_price: Union[float, None] = None):
        """Modify an order. Only limit/stop price is allowed to be modified by most brokers."""
        price = None
        if order.order_type == order.OrderType.LIMIT:
            price = limit_price
        elif order.order_type == order.OrderType.STOP:
            price = stop_price

        self.stream.dispatch(
            self.MODIFIED_ORDER,
            order=order,
            price=price,
            wait_until_complete=True,
        )
        if limit_price is not None and hasattr(order, "_package_net_limit"):
            # The package execution boundary must follow the same modification
            # as its displayed limit. Preserve the existing debit/credit side.
            direction = -1 if order._package_net_limit < 0 else 1
            order._package_net_limit = direction * abs(float(limit_price))

    def _infer_underlying_asset_from_strategy(self, strategy, symbol: str) -> Asset | None:
        """Best-effort: reuse the strategy's explicit non-option underlying asset when available."""
        try:
            symbol_norm = (symbol or "").upper()
        except Exception:
            symbol_norm = symbol

        vars_obj = getattr(strategy, "vars", None)
        if vars_obj is None:
            return None

        candidates: list[Asset] = []
        try:
            if hasattr(vars_obj, "all"):
                values = list(vars_obj.all().values())
            else:
                values = list(getattr(vars_obj, "_vars_dict", {}).values())
        except Exception:
            values = []

        def _maybe_add(value: object) -> None:
            if not isinstance(value, Asset):
                return
            if getattr(value, "symbol", None) != symbol_norm:
                return
            if getattr(value, "asset_type", None) == Asset.AssetType.OPTION:
                return
            candidates.append(value)

        for value in values:
            if isinstance(value, (list, tuple, set)):
                for item in value:
                    _maybe_add(item)
            else:
                _maybe_add(value)

        if not candidates:
            return None
        if len(candidates) == 1:
            return candidates[0]

        for candidate in candidates:
            if getattr(candidate, "asset_type", None) == Asset.AssetType.INDEX:
                return candidate
        return candidates[0]

    def _resolve_underlying_asset_for_option(self, option_asset: Asset, strategy) -> Asset:
        underlying_asset = option_asset.underlying_asset
        if underlying_asset is None:
            underlying_asset = self._infer_underlying_asset_from_strategy(strategy, getattr(option_asset, "symbol", None))
        if underlying_asset is None:
            underlying_asset = Asset(symbol=option_asset.symbol, asset_type="stock")
        return underlying_asset

    def _get_underlying_price_for_settlement(self, underlying_asset: Asset, strategy) -> tuple[float, Asset]:
        underlying_price = None
        last_price_error = None
        resolved_asset = underlying_asset

        def _valid_price(value) -> bool:
            try:
                return math.isfinite(float(value)) and float(value) > 0
            except (TypeError, ValueError):
                return False

        def _try_last_price(asset: Asset) -> None:
            nonlocal underlying_price, last_price_error, resolved_asset
            try:
                underlying_price = self.get_last_price(asset)
                resolved_asset = asset
                last_price_error = None
            except Exception as exc:
                underlying_price = None
                last_price_error = exc

        _try_last_price(underlying_asset)

        if not _valid_price(underlying_price) and getattr(resolved_asset, "asset_type", None) == Asset.AssetType.STOCK:
            symbol_upper = str(getattr(resolved_asset, "symbol", "") or "").upper()
            index_root = INDEX_ROOT_ALIASES.get(symbol_upper, symbol_upper)
            if symbol_upper in INDEX_LIKE_SYMBOLS:
                _try_last_price(Asset(symbol=index_root, asset_type="index"))

        if not _valid_price(underlying_price):
            try:
                bars = strategy.get_historical_prices(resolved_asset, length=1, timestep="day")
                df = getattr(bars, "df", None)
                if df is not None and not df.empty and "close" in df.columns:
                    historical_close = df["close"].iloc[-1]
                    if _valid_price(historical_close):
                        underlying_price = float(historical_close)
                        reason = str(last_price_error).splitlines()[0] if last_price_error else "no current price"
                        logger.warning(
                            "[OPTION_SETTLEMENT][FALLBACK] get_last_price(%s) failed (%s); "
                            "settling using daily close=%s",
                            resolved_asset,
                            reason,
                            underlying_price,
                        )
            except Exception:
                pass

        if not _valid_price(underlying_price):
            if last_price_error is not None:
                raise last_price_error
            raise ValueError(f"Unable to price underlying {resolved_asset} for settlement")

        return float(underlying_price), resolved_asset

    def _intrinsic_value_per_contract(self, option_asset: Asset, underlying_price: float) -> float:
        if option_asset.right == Asset.OptionRight.CALL:
            return max(0.0, float(underlying_price) - float(option_asset.strike))
        return max(0.0, float(option_asset.strike) - float(underlying_price))

    @staticmethod
    def _coerce_to_bool(value, default: bool) -> bool:
        if value is None:
            return bool(default)
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            value_norm = value.strip().lower()
            if value_norm in {"1", "true", "t", "yes", "y", "on"}:
                return True
            if value_norm in {"0", "false", "f", "no", "n", "off"}:
                return False
        return bool(value)

    @staticmethod
    def _coerce_to_int(value, default: int, minimum: int | None = None) -> int:
        try:
            result = int(value)
        except Exception:
            result = int(default)
        if minimum is not None:
            result = max(minimum, result)
        return result

    @staticmethod
    def _coerce_to_float(value, default: float, minimum: float | None = None) -> float:
        try:
            result = float(value)
        except Exception:
            result = float(default)
        if minimum is not None:
            result = max(minimum, result)
        return result

    def _resolve_early_assignment_config(self, strategy) -> tuple[bool, int, float]:
        parameters = getattr(strategy, "parameters", None)
        if not isinstance(parameters, dict):
            parameters = {}

        default_enabled = getattr(self, "_option_early_assignment_default_enabled", False)
        default_max_dte_days = getattr(self, "_option_early_assignment_default_max_dte_days", 1)
        default_max_extrinsic = getattr(self, "_option_early_assignment_default_max_extrinsic", 0.05)
        raw_enabled = parameters.get("option_early_assignment_enabled")
        raw_max_dte_days = parameters.get("option_early_assignment_max_dte_days")
        raw_max_extrinsic = parameters.get("option_early_assignment_max_extrinsic")
        cache_input = (
            raw_enabled,
            raw_max_dte_days,
            raw_max_extrinsic,
            default_enabled,
            default_max_dte_days,
            default_max_extrinsic,
        )
        cache = getattr(self, "_option_early_assignment_config_cache", None)
        if cache is None:
            cache = {}
            self._option_early_assignment_config_cache = cache
        strategy_key = id(strategy)
        cached = cache.get(strategy_key)
        if cached is not None and cached[0] == cache_input:
            return cached[1]

        enabled = self._coerce_to_bool(
            raw_enabled,
            default_enabled,
        )
        max_dte_days = self._coerce_to_int(
            raw_max_dte_days,
            default_max_dte_days,
            minimum=1,
        )
        max_extrinsic = self._coerce_to_float(
            raw_max_extrinsic,
            default_max_extrinsic,
            minimum=0.0,
        )
        result = (enabled, max_dte_days, max_extrinsic)
        cache[strategy_key] = (cache_input, result)
        return result

    def _is_cash_settled_index_option(self, option_asset: Asset, underlying_asset: Asset) -> bool:
        if getattr(underlying_asset, "asset_type", None) == Asset.AssetType.INDEX:
            return True
        symbol_upper = str(getattr(option_asset, "symbol", "") or "").upper()
        return symbol_upper in INDEX_LIKE_SYMBOLS

    def _dispatch_option_expiration_event(self, position, strategy, event_type: str, price: float) -> None:
        side = Order.OrderSide.SELL if position.quantity > 0 else Order.OrderSide.BUY
        order = strategy.create_order(position.asset, abs(position.quantity), side)
        self.stream.dispatch(
            event_type,
            wait_until_complete=True,
            order=order,
            price=float(price),
            filled_quantity=abs(float(position.quantity)),
        )

    def _dispatch_underlying_delivery_fill(
        self,
        strategy,
        underlying_asset: Asset,
        side: str,
        quantity: float,
        strike_price: float,
        settlement_kind: str,
    ) -> None:
        if quantity <= 0:
            return

        order = strategy.create_order(underlying_asset, quantity, side)
        # Tag delivery rows so downstream tooling can distinguish assignment/exercise fills.
        order.order_type = settlement_kind
        self._execute_filled_order(
            order=order,
            price=float(strike_price),
            filled_quantity=Decimal(str(quantity)),
            strategy=strategy,
        )

    def _get_underlying_delivery_side(self, option_asset: Asset, option_quantity: float) -> str:
        if option_asset.right == Asset.OptionRight.CALL:
            return Order.OrderSide.BUY if option_quantity > 0 else Order.OrderSide.SELL
        return Order.OrderSide.SELL if option_quantity > 0 else Order.OrderSide.BUY

    def _get_option_market_price_for_assignment(self, option_asset: Asset) -> float | None:
        try:
            option_price = self.get_last_price(option_asset)
        except Exception:
            return None
        if option_price is None:
            return None
        try:
            option_price = float(option_price)
        except Exception:
            return None
        if math.isnan(option_price) or option_price <= 0:
            return None
        return option_price

    def _run_backtest_lifecycle_tasks(self, strategy):
        lifecycle = getattr(self.data_source, "process_backtest_lifecycle", None)
        if callable(lifecycle):
            lifecycle(self, strategy)
        self._run_backtest_option_lifecycle_tasks(strategy)

    def _run_backtest_option_lifecycle_tasks(self, strategy) -> None:
        # Run conservative early-assignment checks near close.
        self.process_early_assignment_contracts(strategy)

        # Daily-cadence backtests rely on this path for expiration settlement.
        timestep = getattr(getattr(self, "data_source", None), "_timestep", None)
        if timestep == "day":
            self.process_expired_option_contracts(strategy)
            return

        # Intraday / continuous-market backtests can step past a dated future's expiration
        # date without passing through a non-continuous end-of-day hook. Check cheaply
        # whether any open dated future position or active order is strictly past expiry.
        now = getattr(self, "datetime", None)
        if now is None:
            return
        now_tz = getattr(now, "tzinfo", None)
        if now_tz is LUMIBOT_DEFAULT_PYTZ or getattr(now_tz, "zone", None) == LUMIBOT_DEFAULT_PYTZ.zone:
            today = now.date()
        else:
            try:
                today = now.astimezone(LUMIBOT_DEFAULT_PYTZ).date()
            except Exception:
                today = now.date()
        strategy_name = getattr(strategy, "name", None)
        has_past_expiry_future = False
        fut_at = Asset.AssetType.FUTURE
        at_cls = Asset.AssetType
        filled_positions = getattr(self, "_filled_positions", None)
        if filled_positions is not None:
            for position in filled_positions:
                if strategy_name is not None and getattr(position, "strategy", None) != strategy_name:
                    continue
                asset = getattr(position, "asset", None)
                at = getattr(asset, "asset_type", None)
                if (
                    (at is fut_at or (type(at) is not at_cls and at == fut_at))
                    and getattr(asset, "expiration", None) is not None
                    and float(getattr(position, "quantity", 0) or 0) != 0.0
                ):
                    exp = asset.expiration.date() if isinstance(asset.expiration, datetime) else asset.expiration
                    if exp < today:
                        has_past_expiry_future = True
                        break
        if not has_past_expiry_future:
            try:
                for order in self.get_active_tracked_orders(strategy=strategy_name):
                    asset = getattr(order, "asset", None)
                    at = getattr(asset, "asset_type", None)
                    if (
                        (at is fut_at or (type(at) is not at_cls and at == fut_at))
                        and getattr(asset, "expiration", None) is not None
                    ):
                        exp = asset.expiration.date() if isinstance(asset.expiration, datetime) else asset.expiration
                        if exp < today:
                            has_past_expiry_future = True
                            break
            except Exception:
                pass
        if has_past_expiry_future:
            self.process_expired_option_contracts(strategy)

    def process_early_assignment_contracts(self, strategy, force: bool = False) -> None:
        enabled, max_dte_days, max_extrinsic = self._resolve_early_assignment_config(strategy)
        if not enabled:
            return

        if not hasattr(self, "_option_early_assignment_last_eval"):
            self._option_early_assignment_last_eval = {}

        now = getattr(self, "datetime", None)
        if now is None:
            source = getattr(self, "data_source", None)
            get_datetime = getattr(source, "get_datetime", None)
            if callable(get_datetime):
                now = get_datetime()
        if now is None:
            return

        current_date = now.date()
        strategy_name = getattr(strategy, "name", None)

        if not force:
            time_to_close = self.get_time_to_close()
            if time_to_close is None:
                return

            seconds_before_closing = int(max(0, getattr(strategy, "minutes_before_closing", 0)) * 60)
            if time_to_close > seconds_before_closing:
                return

            if self._option_early_assignment_last_eval.get(strategy_name) == current_date:
                return

        self._option_early_assignment_last_eval[strategy_name] = current_date

        positions = list(self.get_tracked_positions(strategy_name))
        for position in positions:
            asset = getattr(position, "asset", None)
            if asset is None or getattr(asset, "asset_type", None) != Asset.AssetType.OPTION:
                continue
            if float(position.quantity) >= 0:
                continue
            if asset.expiration is None:
                continue

            days_to_expiry = (asset.expiration - current_date).days
            if days_to_expiry <= 0 or days_to_expiry > max_dte_days:
                continue

            contracts = abs(float(position.quantity))
            if contracts <= 0:
                continue

            underlying_asset = self._resolve_underlying_asset_for_option(asset, strategy)
            underlying_price, underlying_asset = self._get_underlying_price_for_settlement(underlying_asset, strategy)

            if self._is_cash_settled_index_option(asset, underlying_asset):
                continue

            intrinsic_per_contract = self._intrinsic_value_per_contract(asset, underlying_price)
            if intrinsic_per_contract <= 0:
                continue

            option_price = self._get_option_market_price_for_assignment(asset)
            if option_price is None:
                continue

            extrinsic_per_contract = max(0.0, option_price - intrinsic_per_contract)
            if extrinsic_per_contract > max_extrinsic:
                continue

            logger.info(
                "[OPTION_EARLY_ASSIGNMENT] Assigning short %s dte=%s intrinsic=%.4f extrinsic=%.4f",
                asset,
                days_to_expiry,
                intrinsic_per_contract,
                extrinsic_per_contract,
            )

            option_quantity = float(position.quantity)
            self._cancel_open_orders_for_asset(strategy_name, asset, set())
            self._dispatch_option_expiration_event(
                position,
                strategy,
                self.ASSIGNED,
                price=intrinsic_per_contract,
            )
            self._dispatch_underlying_delivery_fill(
                strategy=strategy,
                underlying_asset=underlying_asset,
                side=self._get_underlying_delivery_side(asset, option_quantity),
                quantity=contracts * float(asset.multiplier),
                strike_price=float(asset.strike),
                settlement_kind=self.ASSIGNED,
            )

    def _can_support_long_exercise(self, strategy, underlying_asset: Asset, option_asset: Asset, contracts: float) -> bool:
        shares = float(contracts) * float(option_asset.multiplier)
        if option_asset.right == Asset.OptionRight.CALL:
            required_cash = Decimal(str(option_asset.strike)) * Decimal(str(shares))
            current_cash = strategy.get_cash()
            if current_cash is None:
                return False
            return Decimal(str(current_cash)) >= required_cash

        if option_asset.right == Asset.OptionRight.PUT:
            underlying_position = self.get_tracked_position(strategy.name, underlying_asset)
            if underlying_position is None:
                return False
            return float(underlying_position.quantity) >= shares

        return False

    def settle_expired_option_contract(self, position, strategy):
        if position.asset.asset_type != Asset.AssetType.OPTION:
            logger.error(f"Cannot settle non-option contract {position.asset}")
            return

        contracts = abs(float(position.quantity))
        if contracts <= 0:
            return

        underlying_asset = self._resolve_underlying_asset_for_option(position.asset, strategy)
        underlying_price, underlying_asset = self._get_underlying_price_for_settlement(underlying_asset, strategy)
        intrinsic_per_contract = self._intrinsic_value_per_contract(position.asset, underlying_price)

        if intrinsic_per_contract <= 0:
            self._dispatch_option_expiration_event(position, strategy, self.EXPIRED_OPTION, price=0.0)
            return

        if self._is_cash_settled_index_option(position.asset, underlying_asset):
            self.cash_settle_options_contract(position, strategy)
            return

        if position.quantity > 0:
            if not self._can_support_long_exercise(strategy, underlying_asset, position.asset, contracts):
                logger.warning(
                    "[OPTION_EXPIRY][AUTO_LIQUIDATE] Long ITM option %s could not be exercised due to account constraints; cash-settling intrinsic value instead of expiring worthless.",
                    position.asset,
                )
                self.cash_settle_options_contract(position, strategy)
                return
            option_event_type = self.EXERCISED
        else:
            option_event_type = self.ASSIGNED

        option_quantity = float(position.quantity)
        self._dispatch_option_expiration_event(
            position,
            strategy,
            option_event_type,
            price=intrinsic_per_contract,
        )

        self._dispatch_underlying_delivery_fill(
            strategy=strategy,
            underlying_asset=underlying_asset,
            side=self._get_underlying_delivery_side(position.asset, option_quantity),
            quantity=contracts * float(position.asset.multiplier),
            strike_price=float(position.asset.strike),
            settlement_kind=option_event_type,
        )

    def cash_settle_options_contract(self, position, strategy):
        """Cash settle an options contract (used by cash-settled index options)."""
        if not self.IS_BACKTESTING_BROKER:
            logger.error("Cannot cash settle options contract in live trading")
            return
        if position.asset.asset_type != Asset.AssetType.OPTION:
            logger.error(f"Cannot cash settle non-option contract {position.asset}")
            return

        underlying_asset = self._resolve_underlying_asset_for_option(position.asset, strategy)
        underlying_price, _ = self._get_underlying_price_for_settlement(underlying_asset, strategy)
        intrinsic_per_contract = self._intrinsic_value_per_contract(position.asset, underlying_price)
        profit_loss = intrinsic_per_contract * float(position.quantity) * float(position.asset.multiplier)

        current_cash = strategy.get_cash()
        if current_cash is None:
            current_cash = Decimal(0)
        else:
            current_cash = Decimal(str(current_cash))

        strategy._set_cash_position(float(current_cash + Decimal(str(profit_loss))))

        side = Order.OrderSide.SELL if position.quantity > 0 else Order.OrderSide.BUY
        order = strategy.create_order(position.asset, abs(position.quantity), side)
        self.stream.dispatch(
            self.CASH_SETTLED,
            wait_until_complete=True,
            order=order,
            price=float(intrinsic_per_contract),
            filled_quantity=abs(float(position.quantity)),
        )

    def _get_futures_settlement_price(self, asset: Asset, position, strategy) -> Optional[float]:
        """Resolve the final real causal settlement price on or before a dated future's expiry.

        Never reads bars after ``min(self.datetime, end_of_expiration_day)`` so settlement has
        zero look-ahead bias.
        """
        expiration = getattr(asset, "expiration", None)
        if expiration is None:
            return None
        exp_date = expiration.date() if isinstance(expiration, datetime) else expiration

        now = self.datetime
        try:
            now_local = now.astimezone(LUMIBOT_DEFAULT_PYTZ)
        except Exception:
            now_local = now
        exp_end = datetime(exp_date.year, exp_date.month, exp_date.day, 23, 59, 59, 999999)
        if getattr(now_local, "tzinfo", None) is not None:
            try:
                exp_end = LUMIBOT_DEFAULT_PYTZ.localize(exp_end)
            except Exception:
                exp_end = exp_end.replace(tzinfo=now_local.tzinfo)
        cutoff = now_local if now_local <= exp_end else exp_end

        def _valid_price(val) -> Optional[float]:
            if val is None:
                return None
            try:
                num = float(val)
            except (TypeError, ValueError):
                return None
            return num if math.isfinite(num) and num > 0 else None

        pos_quote = getattr(position, "quote", None)
        if isinstance(pos_quote, str):
            pos_quote_key = pos_quote.strip().upper() or "USD"
        else:
            pos_quote_key = str(getattr(pos_quote, "symbol", "") or "").strip().upper() or "USD" if pos_quote is not None else "USD"
        pos_exchange = getattr(position, "exchange", None)
        default_ds_exch = getattr(getattr(self, "data_source", None), "exchange", None)
        pos_exch_key = str(pos_exchange if pos_exchange is not None else (default_ds_exch or "")).strip().upper() or "AUTO"

        # 1. If we are still on or before expiration date, try the broker's current last price
        # scoped to the holding's exact (quote, exchange).
        if now_local.date() <= exp_date:
            try:
                lp_kwargs = {}
                if pos_quote is not None:
                    lp_kwargs["quote"] = pos_quote
                if pos_exchange is not None:
                    lp_kwargs["exchange"] = pos_exchange
                if lp_kwargs:
                    try:
                        raw_current = self.get_last_price(asset, **lp_kwargs)
                    except TypeError:
                        raw_current = self.get_last_price(asset)
                else:
                    raw_current = self.get_last_price(asset)
                current = _valid_price(raw_current)
                if current is not None:
                    return current
            except Exception:
                pass

        _UNKNOWN_BAR_DELTA = object()

        def _bar_completion_delta(data_obj_or_ts, df: pd.DataFrame | None = None):
            if isinstance(data_obj_or_ts, str):
                qty = 1
                unit = data_obj_or_ts.strip().lower()
            else:
                qty = int(getattr(data_obj_or_ts, "_native_timestep_quantity", 1) or 1)
                unit = str(
                    getattr(data_obj_or_ts, "_native_timestep_unit", None)
                    or getattr(data_obj_or_ts, "timestep", "")
                    or ""
                ).strip().lower()
            if "day" in unit:
                return None
            if "second" in unit:
                nominal = pd.Timedelta(seconds=max(1, qty))
            elif "hour" in unit:
                nominal = pd.Timedelta(hours=max(1, qty))
            else:
                nominal = pd.Timedelta(minutes=max(1, qty))
            if not isinstance(data_obj_or_ts, str):
                causal_fn = getattr(data_obj_or_ts, "_causal_bar_length_ns_at", None)
                if callable(causal_fn):
                    try:
                        causal_ns = int(causal_fn(cutoff) or 0)
                        if causal_ns < 0:
                            return _UNKNOWN_BAR_DELTA
                        if causal_ns > 0:
                            causal_td = pd.Timedelta(causal_ns, unit="ns")
                            if causal_td > nominal:
                                return causal_td
                            return nominal
                    except Exception:
                        pass
            # Match Data._intraday_bar_state causally using only observed bars at or before `cutoff`.
            if df is not None and len(df.index) >= 1:
                try:
                    obs_df = df
                    if "bar_is_observed" in df.columns:
                        obs_mask = df["bar_is_observed"].where(df["bar_is_observed"].notna(), True).astype(bool)
                        obs_df = df.loc[obs_mask]
                    idx = pd.DatetimeIndex(obs_df.index)
                    bound_cmp = pd.Timestamp(cutoff)
                    if idx.tz is not None and bound_cmp.tzinfo is None:
                        bound_cmp = safe_tz_localize(bound_cmp, idx.tz)
                    elif idx.tz is not None and bound_cmp.tzinfo is not None:
                        bound_cmp = bound_cmp.tz_convert(idx.tz)
                    elif idx.tz is None and bound_cmp.tzinfo is not None:
                        bound_cmp = bound_cmp.tz_localize(None)
                    idx = idx[idx <= bound_cmp]
                    if len(idx) < 2:
                        # Fewer than two observed bars at or before `cutoff` without a declared
                        # native bar length: closure is not causally knowable, so withhold close.
                        return _UNKNOWN_BAR_DELTA
                    idx_ns = (
                        idx.as_unit("ns").asi8
                        if hasattr(idx, "as_unit")
                        else idx.astype("datetime64[ns, UTC]" if idx.tz is not None else "datetime64[ns]").asi8
                    )
                    diffs = np.diff(np.asarray(idx_ns, dtype="int64"))
                    if idx.tz is not None:
                        dates = pd.DatetimeIndex(idx_ns, tz="UTC").tz_convert(idx.tz)
                    else:
                        dates = pd.DatetimeIndex(idx_ns)
                    session_dates = dates.normalize().asi8
                    intraday = (session_dates[1:] == session_dates[:-1]) | (diffs <= 3_600_000_000_000)
                    positive = diffs[(diffs > 0) & intraday]
                    if positive.size:
                        values, counts = np.unique(positive, return_counts=True)
                        modal = pd.Timedelta(int(values[int(np.argmax(counts))]), unit="ns")
                        if modal > nominal:
                            return modal
                except Exception:
                    pass
            return nominal

        def _causal_eligible(df: pd.DataFrame, bound: pd.Timestamp, bar_delta) -> pd.DataFrame:
            if bar_delta is _UNKNOWN_BAR_DELTA:
                return df.iloc[0:0]
            idx = df.index
            if bar_delta is None:
                # Daily bars close at end of session: only include bars whose date is strictly
                # before today when settling intraday on expiration day, or <= exp_date once
                # past expiration day (or at/after market close).
                if now_local.date() > exp_date or now_local.hour >= 16:
                    return df.loc[idx <= bound]
                return df.loc[idx.normalize() < bound.normalize()]
            if "bar_timestamp" in df.columns:
                try:
                    bt_series = pd.to_datetime(df["bar_timestamp"], errors="coerce")
                    if getattr(idx, "tz", None) is not None and getattr(bt_series.dt, "tz", None) is None:
                        bt_series = bt_series.dt.tz_localize(idx.tz)
                    elif getattr(idx, "tz", None) is not None and getattr(bt_series.dt, "tz", None) is not None:
                        bt_series = bt_series.dt.tz_convert(idx.tz)
                    eff_start = bt_series.fillna(pd.Series(idx, index=idx))
                    return df.loc[(eff_start + bar_delta) <= bound]
                except Exception:
                    pass
            return df.loc[(idx + bar_delta) <= bound]

        # 2. Scan loaded data-store series for this exact contract up to `cutoff` (preferring finest intraday).
        # Skip any series whose prefetch window was roll-bounded prior to `cutoff` so settlement
        # falls through to step 3's expiration-anchored history lookup instead of using a stale roll close.
        from lumibot.data_sources.pandas_data import PandasData as _PandasDataCls

        store = getattr(self.data_source, "_data_store", None)
        is_past_prefetch = getattr(self.data_source, "_is_past_prefetch_end", None)
        prefetch_ends = getattr(self.data_source, "_prefetch_end_by_series", None)
        asset_roll_bounded_before_cutoff = False
        if callable(is_past_prefetch) and isinstance(prefetch_ends, dict):
            for pk in list(prefetch_ends.keys()):
                pk_asset = pk[0] if isinstance(pk, tuple) and pk else pk
                if pk_asset != asset:
                    continue
                pk_data = store.get(pk) if isinstance(store, dict) else None
                pk_quote_key, pk_exch_key = _PandasDataCls._store_entry_futures_scope(
                    pk, pk_data, fallback_exchange=default_ds_exch
                )
                if pk_quote_key != pos_quote_key or pk_exch_key != pos_exch_key:
                    continue
                if is_past_prefetch(pk, cutoff):
                    asset_roll_bounded_before_cutoff = True
                    break
        scoped_store_objs: dict[str, Any] = {}
        if isinstance(store, dict) and not asset_roll_bounded_before_cutoff:
            candidates = []
            seen_data_ids: set[int] = set()
            for key, data_obj in list(store.items()):
                key_asset = key[0] if isinstance(key, tuple) and key else key
                if key_asset != asset:
                    continue
                if callable(is_past_prefetch) and is_past_prefetch(key, cutoff):
                    continue
                k_quote_key, k_exch_key = _PandasDataCls._store_entry_futures_scope(
                    key, data_obj, fallback_exchange=default_ds_exch
                )
                if k_quote_key != pos_quote_key or k_exch_key != pos_exch_key:
                    continue
                if data_obj is None or id(data_obj) in seen_data_ids:
                    continue
                seen_data_ids.add(id(data_obj))
                df = getattr(data_obj, "df", None)
                if df is None or df.empty or "close" not in df.columns:
                    continue
                ts_label = str(getattr(data_obj, "timestep", "") or "").lower()
                if ts_label and ts_label not in scoped_store_objs:
                    scoped_store_objs[ts_label] = data_obj
                priority = 0 if "minute" in ts_label or "second" in ts_label else (1 if "hour" in ts_label else 2)
                candidates.append((priority, df, _bar_completion_delta(data_obj, df)))
            candidates.sort(key=lambda item: item[0])
            cutoff_ts = pd.Timestamp(cutoff)
            for _priority, df, bar_delta in candidates:
                try:
                    idx = df.index
                    if getattr(idx, "tz", None) is not None:
                        bound = cutoff_ts.tz_convert(idx.tz) if cutoff_ts.tzinfo is not None else cutoff_ts.tz_localize(idx.tz)
                    else:
                        bound = cutoff_ts.tz_localize(None) if cutoff_ts.tzinfo is not None else cutoff_ts
                    eligible = _causal_eligible(df, bound, bar_delta)
                    if eligible.empty:
                        continue
                    if "missing" in eligible.columns:
                        eligible = eligible.loc[~eligible["missing"].fillna(False).astype(bool)]
                    if eligible.empty:
                        continue
                    closes = pd.to_numeric(eligible["close"], errors="coerce").dropna()
                    if not closes.empty:
                        val = _valid_price(closes.iloc[-1])
                        if val is not None:
                            return val
                except Exception:
                    continue

        # 3. Try a strictly causal historical lookup anchored at `cutoff`.
        get_hist = getattr(self.data_source, "get_historical_prices", None)
        if callable(get_hist):
            shift = max(timedelta(0), now_local - cutoff)
            hist_extra = {}
            if pos_quote is not None:
                hist_extra["quote"] = pos_quote
            if pos_exchange is not None:
                hist_extra["exchange"] = pos_exchange
            for ts in ("minute", "day"):
                try:
                    try:
                        bars = get_hist(
                            asset,
                            5,
                            timestep=ts,
                            timeshift=shift if shift > timedelta(0) else None,
                            **hist_extra,
                        )
                    except TypeError:
                        bars = get_hist(asset, 5, timestep=ts, timeshift=shift if shift > timedelta(0) else None)
                    df = getattr(bars, "df", None) if bars is not None else None
                    if df is None or df.empty or "close" not in df.columns:
                        continue
                    idx = df.index
                    cutoff_ts = pd.Timestamp(cutoff)
                    if getattr(idx, "tz", None) is not None:
                        bound = cutoff_ts.tz_convert(idx.tz) if cutoff_ts.tzinfo is not None else cutoff_ts.tz_localize(idx.tz)
                    else:
                        bound = cutoff_ts.tz_localize(None) if cutoff_ts.tzinfo is not None else cutoff_ts
                    backing_for_ts = scoped_store_objs.get(ts)
                    delta_target = backing_for_ts if backing_for_ts is not None else ts
                    eligible = _causal_eligible(df, bound, _bar_completion_delta(delta_target, df))
                    if "missing" in eligible.columns:
                        eligible = eligible.loc[~eligible["missing"].fillna(False).astype(bool)]
                    closes = pd.to_numeric(eligible["close"], errors="coerce").dropna() if not eligible.empty else pd.Series(dtype=float)
                    if not closes.empty:
                        val = _valid_price(closes.iloc[-1])
                        if val is not None:
                            return val
                except Exception:
                    continue

        # 4. Last real valuation mark recorded by the strategy earlier in the run,
        # strictly scoped by (quote, exchange) so a USD/CME mark never settles EUR/EUREX.
        last_known = getattr(strategy, "_last_known_prices", None)
        if isinstance(last_known, dict):
            scoped_val = _valid_price(last_known.get((asset, pos_quote_key, pos_exch_key)))
            if scoped_val is not None:
                return scoped_val
            if pos_quote_key == "USD" and pos_exchange is None:
                val = _valid_price(last_known.get(asset))
                if val is not None:
                    return val

        # 5. Final fallback to entry basis so an expired dated contract never stays stuck open.
        avg_fill = _valid_price(getattr(position, "avg_fill_price", None))
        if avg_fill is not None:
            logger.warning(
                "[FUTURES_EXPIRY] No final mark available for expired contract %s; settling at entry price %.4f.",
                asset,
                avg_fill,
            )
            return avg_fill

        return None

    def settle_expired_futures_contract(self, position, strategy) -> bool:
        """Cash-settle an expired dated futures contract cleanly at its final causal price.

        Cancels remaining active orders on the contract, realizes FIFO futures P&L with
        contract multiplier, releases locked margin back to strategy cash, and dispatches a
        ``CASH_SETTLED`` lifecycle event so the expired position is closed and removed.
        """
        if not self.IS_BACKTESTING_BROKER:
            logger.error("Cannot cash settle futures contract in live trading")
            return False
        asset = getattr(position, "asset", None)
        if asset is None or getattr(asset, "asset_type", None) != Asset.AssetType.FUTURE:
            logger.error("Cannot settle non-future contract %s", asset)
            return False
        if getattr(asset, "expiration", None) is None:
            return False

        signed_qty = float(position.quantity)
        qty = abs(signed_qty)
        if qty <= 0:
            return False

        settlement_price = self._get_futures_settlement_price(asset, position, strategy)
        if settlement_price is None:
            logger.error("Cannot settle expired futures contract %s: unable to resolve settlement price.", asset)
            return False

        try:
            self._cancel_open_orders_for_asset(
                strategy.name,
                asset,
                set(),
                quote=getattr(position, "quote", None),
                exchange=getattr(position, "exchange", None),
                position_side=getattr(position, "position_side", None),
                position_id=getattr(position, "position_id", None),
            )
        except TypeError:
            self._cancel_open_orders_for_asset(strategy.name, asset, set())

        side = Order.OrderSide.SELL if signed_qty > 0 else Order.OrderSide.BUY
        settle_quote = getattr(position, "quote", None)
        settle_exch = getattr(position, "exchange", None)
        create_kwargs = {}
        if settle_quote is not None:
            create_kwargs["quote"] = settle_quote
        if settle_exch is not None:
            create_kwargs["exchange"] = settle_exch
        if getattr(position, "position_side", None) is not None:
            create_kwargs["position_side"] = position.position_side
        if getattr(position, "position_id", None) is not None:
            create_kwargs["position_id"] = position.position_id
        try:
            order = strategy.create_order(asset, qty, side, **create_kwargs)
        except TypeError:
            order = strategy.create_order(asset, qty, side)
        # Never let strategy.quote_asset overwrite the holding's own quote or drop its venue.
        if settle_quote is not None:
            order.quote = settle_quote
        else:
            settle_quote = getattr(order, "quote", None)
        if settle_exch is not None:
            order.exchange = settle_exch
        else:
            settle_exch = getattr(order, "exchange", None)
        if getattr(position, "position_side", None) is not None and getattr(order, "position_side", None) is None:
            order.position_side = position.position_side
        if getattr(position, "position_id", None) is not None and getattr(order, "position_id", None) is None:
            order.position_id = position.position_id

        sync_fn = getattr(getattr(self, "data_source", None), "_sync_futures_contract_metadata", None)
        if callable(sync_fn):
            sync_exch = settle_exch or getattr(self.data_source, "exchange", None)
            try:
                sync_fn(asset, quote=settle_quote, exchange=sync_exch)
            except TypeError:
                sync_fn(asset)
        multiplier = float(getattr(asset, "multiplier", 1) or 1)
        margin_per_contract = get_futures_margin_requirement(asset)
        key = self._get_futures_ledger_key(strategy, asset, quote=settle_quote, exchange=settle_exch)
        ledger = self._futures_lot_ledgers.get(key)
        prev_ledger = [dict(lot) for lot in ledger] if ledger is not None else None

        current_cash = float(strategy.get_cash() or 0.0)
        new_cash = current_cash
        closing_qty = 0.0

        if ledger:
            net_before = sum(lot["qty"] for lot in ledger)
            signed_close_qty = qty if order.is_buy_order() else -qty
            if net_before and signed_close_qty and net_before * signed_close_qty < 0:
                closing_qty = min(abs(net_before), qty)
                realized_pnl = self._realize_futures_pnl(ledger, closing_qty, settlement_price, multiplier)
                new_cash += margin_per_contract * closing_qty + realized_pnl
            if not ledger:
                self._futures_lot_ledgers.pop(key, None)

        untracked_qty = qty - closing_qty
        if untracked_qty > 1e-9:
            avg_fill = getattr(position, "avg_fill_price", None)
            if avg_fill is not None:
                try:
                    avg_fill_float = float(avg_fill)
                    if math.isfinite(avg_fill_float):
                        pos_sign = 1.0 if signed_qty > 0 else -1.0
                        new_cash += (settlement_price - avg_fill_float) * pos_sign * untracked_qty * multiplier
                except (TypeError, ValueError):
                    pass

        strategy._set_cash_position(new_cash)
        if hasattr(strategy, "_portfolio_value_cache_key"):
            strategy._portfolio_value_cache_key = None

        logger.info(
            "[FUTURES_EXPIRY][CASH_SETTLED] Settling expired future %s (%s %.4f @ %.4f)",
            asset,
            side,
            qty,
            settlement_price,
        )
        try:
            strategy.log_message(
                f"[FUTURES_EXPIRY] Settled expired contract {asset}: {side} {qty:g} @ {settlement_price:.4f}",
                color="yellow",
            )
        except Exception:
            pass

        self.stream.dispatch(
            self.CASH_SETTLED,
            wait_until_complete=True,
            order=order,
            price=float(settlement_price),
            filled_quantity=qty,
        )
        rem = self._position_for_order(order)
        orig_still_open = (
            position in getattr(self, "_filled_positions", ())
            and abs(float(getattr(position, "quantity", 0) or 0)) > 1e-9
        )
        if orig_still_open or (rem is not None and abs(float(getattr(rem, "quantity", 0) or 0)) > 1e-9):
            # Stream was stopping or event handler failed before closing the position: roll back
            # cash and FIFO lots so a subsequent lifecycle pass never double-books P&L or margin.
            strategy._set_cash_position(current_cash)
            if prev_ledger is not None:
                self._futures_lot_ledgers[key] = prev_ledger
            else:
                self._futures_lot_ledgers.pop(key, None)
            if hasattr(strategy, "_portfolio_value_cache_key"):
                strategy._portfolio_value_cache_key = None
            logger.error(
                "[FUTURES_EXPIRY] CASH_SETTLED dispatch left expired future %s open; rolled back cash and ledger.",
                asset,
            )
            return False
        return True

    def process_expired_option_contracts(self, strategy):
        """Process expiration lifecycle events for expiring option and dated futures contracts.

        Parameters
        ----------
        strategy : Strategy object.
            Strategy object.

        Returns
        --------
            List of orders
        """
        # Options and dated futures settle on every backtesting source: options price off
        # the underlying's real close and dated futures settle at their final real price
        # on/before expiration.
        time_to_close = self.get_time_to_close()
        seconds_before_closing = strategy.minutes_before_closing * 60

        try:
            today = self.datetime.astimezone(LUMIBOT_DEFAULT_PYTZ).date()
        except Exception:
            today = self.datetime.date()

        self._cancel_working_orders_on_expired_options(strategy, time_to_close, seconds_before_closing)

        positions = self.get_tracked_positions(strategy.name)
        expiring_options = []
        expiring_futures = []
        for position in positions:
            asset_type = getattr(position.asset, "asset_type", None)
            if asset_type not in (Asset.AssetType.OPTION, Asset.AssetType.FUTURE):
                continue
            expiration = getattr(position.asset, "expiration", None)
            if expiration is None:
                continue
            exp_date = expiration.date() if isinstance(expiration, datetime) else expiration
            if exp_date > today:
                continue
            if exp_date == today and (time_to_close is None or time_to_close > seconds_before_closing):
                continue

            logger.info(f"Automatically selling expired contract for asset {position.asset}")

            # If there are still active orders working this asset (e.g., a market/limit/stop order
            # that never filled), cancel them and proceed to settlement so expired positions
            # cannot stay stuck open after expiration.
            self._cancel_open_orders_for_asset(strategy.name, position.asset, set())

            if asset_type == Asset.AssetType.OPTION:
                expiring_options.append(position)
            elif asset_type == Asset.AssetType.FUTURE:
                expiring_futures.append(position)

        for position in self._cash_settle_offsetting_expiring_options(expiring_options, strategy):
            self.settle_expired_option_contract(position, strategy)

        for position in expiring_futures:
            self.settle_expired_futures_contract(position, strategy)

    def _cancel_working_orders_on_expired_options(self, strategy, time_to_close, seconds_before_closing) -> None:
        """Cancel working orders on option or dated futures contracts that have expired.

        Expiry handling above works from positions, so an order that never filled (no prints
        for the contract, or a limit never reached) had nothing behind it and stayed active
        forever: no fill, no rejection, no cancel. A broker cancels it when the contract
        expires. Multi-leg packages are canceled as a whole when any leg has expired.
        """
        try:
            today = self.datetime.astimezone(LUMIBOT_DEFAULT_PYTZ).date()
        except Exception:
            today = self.datetime.date()

        def _expired(asset) -> bool:
            if getattr(asset, "asset_type", None) not in (Asset.AssetType.OPTION, Asset.AssetType.FUTURE):
                return False
            expiration = getattr(asset, "expiration", None)
            if expiration is None:
                return False
            exp_date = expiration.date() if isinstance(expiration, datetime) else expiration
            if exp_date > today:
                return False
            if exp_date == today:
                return time_to_close is not None and time_to_close <= seconds_before_closing
            return True

        try:
            open_orders = self.get_active_tracked_orders(strategy=strategy.name)
        except Exception:
            return
        child_ids = {
            child.identifier
            for order in open_orders
            for child in (getattr(order, "child_orders", None) or [])
        }
        in_stream_thread = threading.current_thread().name.startswith(f"broker_{self.name}")
        for order in open_orders:
            if order.identifier in child_ids or not order.is_active():
                continue
            legs = [order, *(getattr(order, "child_orders", None) or [])]
            expired_leg = next((leg for leg in legs if _expired(getattr(leg, "asset", None))), None)
            if expired_leg is None:
                continue
            asset_kind = "futures" if getattr(expired_leg.asset, "asset_type", None) == Asset.AssetType.FUTURE else "option"
            tag = "FUTURES_EXPIRY" if asset_kind == "futures" else "OPTION_EXPIRY"
            reason = f"{asset_kind} contract {expired_leg.asset} expired before the order filled"
            logger.warning("[%s][CANCEL] Canceling order %s: %s", tag, order.identifier, reason)
            try:
                strategy.log_message(f"[{tag}] Order {order.identifier} canceled: {reason}", color="yellow")
            except Exception:
                pass
            for target in legs:
                try:
                    target.error_message = reason
                except Exception:
                    pass
            if in_stream_thread:
                for target in legs:
                    if target.is_active():
                        self._process_trade_event(target, self.CANCELED_ORDER)
            else:
                self.cancel_order(order)

    def _cash_settle_offsetting_expiring_options(self, positions, strategy) -> list:
        """Cash-settle in-the-money options whose deliveries offset; return the rest.

        A spread held to expiry with both legs in the money (for example a call debit
        spread) delivers shares in both directions: the long leg is exercised, the short
        leg assigned. Settling each leg on its own delivered 100-share stock trades, and
        when the account could not pay for the long leg's shares the long leg was
        cash-settled while the short leg still delivered a short stock position. When an
        underlying has expiring in-the-money options delivering in both directions, every
        one of them is cash-settled at intrinsic value instead: the account receives or
        pays the spread's net value and holds no stock. Options with a single delivery
        direction keep normal exercise and assignment.
        """
        groups = {}
        for position in positions:
            try:
                underlying = self._resolve_underlying_asset_for_option(position.asset, strategy)
                price, underlying = self._get_underlying_price_for_settlement(underlying, strategy)
                intrinsic = self._intrinsic_value_per_contract(position.asset, price)
            except Exception:
                intrinsic = 0.0
                underlying = None
            if underlying is None or intrinsic <= 0 or not position.quantity:
                groups.setdefault(("unpaired", id(position)), []).append((position, None))
                continue
            side = self._get_underlying_delivery_side(position.asset, float(position.quantity))
            groups.setdefault((getattr(underlying, "symbol", None), "itm"), []).append((position, side))

        remaining = []
        for key, members in groups.items():
            sides = {side for _, side in members if side is not None}
            if key[1] == "itm" and len(sides) > 1:
                for position, _ in members:
                    logger.info(
                        "[OPTION_EXPIRY][NET] %s settles in cash with its offsetting legs (no stock delivered)",
                        position.asset,
                    )
                    self.cash_settle_options_contract(position, strategy)
                continue
            remaining.extend(position for position, _ in members)
        return remaining

    def _apply_trade_cost(self, strategy, trade_cost: Decimal) -> None:
        if not trade_cost:
            return

        current_cash = strategy.cash
        strategy._set_cash_position(current_cash - float(trade_cost))

    def _execute_filled_order(
        self,
        order: Order,
        price: float,
        filled_quantity: Decimal,
        strategy,
    ) -> None:
        is_perpetual = getattr(order.asset, "asset_type", None) == Asset.AssetType.CRYPTO_FUTURE
        capped_perpetual = False
        capped_reduce_only = False
        if is_perpetual:
            self._perpetuals.process_events(
                strategy,
                liquidate=not getattr(self, "_defer_perpetual_liquidation", False),
            )
            try:
                actual, settled_fee = self._perpetuals.fill(strategy, order, price, filled_quantity)
            except ValueError as exc:
                self._process_trade_event(order, self.ERROR_ORDER, error=exc)
                return
            capped_perpetual = actual < Decimal(str(filled_quantity))
            filled_quantity = actual
        elif getattr(order, "reduce_only", False) and not (
            order.is_parent() and order.order_class is Order.OrderClass.MULTILEG
        ):
            cur_pos = self._position_for_order(order)
            cur_qty = Decimal(str(cur_pos._quantity)) if cur_pos is not None else Decimal("0")
            req_qty = Decimal(str(filled_quantity))
            opposite = self._prediction_opposite(order.asset)
            if opposite is not None:
                opp_pos = self.get_tracked_position(order.strategy, opposite)
                opp_qty = Decimal(str(opp_pos._quantity)) if opp_pos is not None else Decimal("0")
                if order.is_buy_order():
                    max_reduce = (abs(cur_qty) if cur_qty < 0 else Decimal("0")) + (
                        opp_qty if opp_qty > 0 else Decimal("0")
                    )
                else:
                    max_reduce = cur_qty if cur_qty > 0 else Decimal("0")
                reduces_position = max_reduce > 0
            else:
                reduces_position = (
                    (cur_qty > 0 and order.is_sell_order())
                    or (cur_qty < 0 and order.is_buy_order())
                )
                max_reduce = abs(cur_qty) if reduces_position else Decimal("0")
            if not reduces_position or max_reduce <= 0:
                logger.info(
                    "[FILL][REDUCE_ONLY] Canceling reduce_only order %s for %s: no opposite open position (qty=%s).",
                    getattr(order, "identifier", "<unknown>"),
                    getattr(order.asset, "symbol", order.asset),
                    cur_qty,
                )
                self.cancel_order(order)
                return
            if req_qty > max_reduce:
                filled_quantity = max_reduce
                capped_reduce_only = True
        parent_identifier = getattr(order, "parent_identifier", None)

        if order.dependent_order:
            order.dependent_order.dependent_order_filled = True
            strategy.broker.cancel_order(order.dependent_order)

        if order.order_class in [Order.OrderClass.BRACKET, Order.OrderClass.OTO]:
            for child_order in order.child_orders:
                logger.info(
                    f"{child_order} was sent to broker {self.name} now that the parent Bracket/OTO order has been filled"
                )
                if getattr(child_order, "_perpetual_submitted_at", None) is None:
                    child_order._perpetual_submitted_at = self.datetime
                self._new_orders.append(child_order)
                # The child now rests at the broker; log it like any other new order so the
                # trade event log shows the protection from the moment the entry fills.
                self._record_trade_event_row(child_order, None, None, status=self.NEW_ORDER)

        is_multileg_parent = order.is_parent() and order.order_class is Order.OrderClass.MULTILEG

        prior_filled = sum(Decimal(str(fill.quantity)) for fill in order.transactions)
        remaining_before = Decimal(str(order.quantity)) - prior_filled
        partial_model_fill = (
            callable(getattr(self.data_source, "get_backtest_fill_quantity", None))
            and Decimal(str(filled_quantity)) < remaining_before
        ) or capped_perpetual or capped_reduce_only
        if is_perpetual:
            # Perpetual fees were applied in the actual settlement wallet.
            trade_cost = settled_fee
            order.trade_cost_currency = self.get_contract_spec(order.asset).settle
        elif partial_model_fill or prior_filled:
            trade_cost = self.calculate_trade_cost(order, strategy, price, quantity=filled_quantity)
        else:
            trade_cost = Decimal("0") if is_multileg_parent else self.calculate_trade_cost(order, strategy, price)
        order.trade_cost = float(trade_cost)

        # Handle cash updates based on asset types
        asset_type = getattr(order.asset, "asset_type", None)
        quote_asset_type = getattr(order.quote, "asset_type", None) if hasattr(order, "quote") and order.quote else None

        # For futures, use margin-based cash management (not full notional value)
        # Futures don't tie up full contract value - only margin requirement
        if (
            not is_multileg_parent
            and asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE)
        ):
            self._process_futures_fill(strategy, order, float(price), float(filled_quantity))

        # For crypto base with forex quote (like BTC/USD where USD is forex), use cash.
        # Prediction contracts are also cash-collateral instruments: price is
        # between 0 and 1 and quantity is contract shares.
        # For crypto base with crypto quote (like BTC/USDT where both are crypto), use positions.
        elif (
            not is_multileg_parent
            and (
                (asset_type == Asset.AssetType.CRYPTO and quote_asset_type == Asset.AssetType.FOREX)
                or asset_type == Asset.AssetType.PREDICTION_CONTRACT
            )
        ):
            if asset_type == Asset.AssetType.PREDICTION_CONTRACT and not 0 <= float(price) <= 1:
                raise ValueError(f"Prediction-contract fill price must be between 0 and 1, got {price}")
            trade_amount = float(filled_quantity) * price
            if hasattr(order.asset, 'multiplier') and order.asset.multiplier:
                trade_amount *= order.asset.multiplier

            current_cash = strategy.cash

            if order.is_buy_order():
                # Deduct cash for buy orders (trade amount + fees)
                new_cash = current_cash - trade_amount - float(trade_cost)
            else:
                # Add cash for sell orders (trade amount - fees)
                new_cash = current_cash + trade_amount - float(trade_cost)

            opposite = self._prediction_opposite(order.asset)
            if opposite is not None:
                held = self.get_tracked_position(order.strategy, order.asset)
                other = self.get_tracked_position(order.strategy, opposite)
                held_quantity = max(0, held.quantity) if held is not None else 0
                other_quantity = max(0, other.quantity) if other is not None else 0
                count = float(filled_quantity)
                collateral = min(count, other_quantity) if order.is_buy_order() else -max(0, count - held_quantity)
                new_cash += collateral * float(getattr(order.asset, "multiplier", 1) or 1)
                if new_cash < -1e-9:
                    raise ValueError("Insufficient cash collateral for the prediction-contract fill")
            strategy._set_cash_position(new_cash)

        multiplier = 1
        if hasattr(order, "asset") and getattr(order.asset, "multiplier", None):
            multiplier = order.asset.multiplier

        # PERF: BacktestingBroker commonly uses `Decimal` quantities. Convert once at the dispatch
        # boundary so the trade-event hot path doesn't re-cast on every fill event.
        filled_quantity_f = filled_quantity
        if filled_quantity_f is not None and not isinstance(filled_quantity_f, float):
            filled_quantity_f = float(filled_quantity_f)

        self.stream.dispatch(
            self.PARTIALLY_FILLED_ORDER if partial_model_fill else self.FILLED_ORDER,
            wait_until_complete=True,
            order=order,
            price=price,
            filled_quantity=filled_quantity_f,
            quantity=filled_quantity_f,
            multiplier=multiplier,
        )

        # Only apply trade cost if it's not crypto with forex quote (already handled above)
        if (
            not is_multileg_parent
            and not (
                (asset_type == Asset.AssetType.CRYPTO and quote_asset_type == Asset.AssetType.FOREX)
                or asset_type == Asset.AssetType.PREDICTION_CONTRACT
                or is_perpetual
            )
        ):
            self._apply_trade_cost(strategy, trade_cost)

        if capped_perpetual or capped_reduce_only:
            # Record the actual reduction, then cancel the unfillable remainder.
            self._process_trade_event(order, self.CANCELED_ORDER)

        # If this was an OCO child fill, mark the OCO parent filled after the child
        # fill is recorded so legacy ordering expectations remain stable.
        if parent_identifier:
            parent_order = self.get_tracked_order(parent_identifier, use_placeholders=True)
            if parent_order is not None and parent_order.order_class is Order.OrderClass.OCO and not parent_order.is_filled():
                try:
                    self._placeholder_orders.remove(parent_order.identifier, key="identifier")
                except Exception:
                    pass
                parent_order.status = self.FILLED_ORDER
                parent_order.set_filled()
                if parent_order not in self._filled_orders:
                    self._filled_orders.append(parent_order)

    def _process_crypto_quote(self, order, quantity, price):
        """Override to skip quote processing for assets that use direct cash updates or margin-based trading."""
        # Check asset types
        asset_type = getattr(order.asset, "asset_type", None)
        quote_asset_type = getattr(order.quote, "asset_type", None) if hasattr(order, "quote") and order.quote else None

        # Skip position-based quote processing for:
        # 1. Crypto+forex trades (handled with direct cash updates)
        # 2. Prediction contracts (cash-collateral instruments)
        # 3. Futures contracts (use margin, only realize P&L on close, not full notional)
        if asset_type == Asset.AssetType.CRYPTO and quote_asset_type == Asset.AssetType.FOREX:
            return

        if asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            return

        if asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE, Asset.AssetType.CRYPTO_FUTURE):
            return

        # For other asset types (crypto+crypto, stocks, etc.), use the original position-based processing
        super()._process_crypto_quote(order, quantity, price)

    def _get_futures_ledger_key(self, strategy, asset, *, quote=None, exchange=None):
        strategy_name = getattr(strategy, "_name", None) or getattr(strategy, "name", "unknown_strategy")
        asset_symbol = getattr(asset, "symbol", "unknown_asset")
        asset_type = getattr(asset, "asset_type", "unknown_type")
        # Futures contract identity must include expiration, quote currency, and venue.
        #
        # Strategies commonly construct futures as Asset(symbol="CL", expiration=YYYYMM or date)
        # and may trade distinct currencies (e.g. USD vs EUR) or venues (e.g. CME vs EUREX)
        # sharing a root symbol and expiry. Calendar spreads and cross-currency/cross-venue
        # contracts must remain distinct in the ledger so unrelated positions never net or
        # corrupt margin and realized PnL.
        asset_expiration = getattr(asset, "expiration", None)
        if isinstance(quote, str):
            quote_key = quote.strip().upper() or "USD"
        else:
            quote_key = str(getattr(quote, "symbol", "") or "").strip().upper() or "USD"
        raw_exch = exchange if exchange is not None else getattr(getattr(self, "data_source", None), "exchange", None)
        exchange_key = str(raw_exch or "").strip().upper() or "AUTO"
        return (strategy_name, asset_symbol, asset_type, asset_expiration, quote_key, exchange_key)

    def _realize_futures_pnl(self, ledger, closing_qty, exit_price, multiplier):
        remaining = closing_qty
        realized_pnl = 0.0

        while remaining > 1e-9 and ledger:
            lot = ledger[0]
            lot_qty = abs(lot["qty"])
            take_qty = min(lot_qty, remaining)
            entry_price = lot["price"]

            if lot["qty"] > 0:
                realized_pnl += (exit_price - entry_price) * take_qty * multiplier
                lot["qty"] -= take_qty
            else:
                realized_pnl += (entry_price - exit_price) * take_qty * multiplier
                lot["qty"] += take_qty  # Negative qty for shorts

            if abs(lot["qty"]) < 1e-9:
                ledger.pop(0)

            remaining -= take_qty

        if remaining > 1e-6:
            logger.warning("Attempted to close more futures contracts than currently open. Remaining qty: %.6f", remaining)

        return realized_pnl

    def _process_futures_fill(self, strategy, order, price, filled_quantity):
        self._sync_futures_order_asset_metadata(order)
        multiplier = getattr(order.asset, "multiplier", 1)
        margin_per_contract = get_futures_margin_requirement(order.asset)

        key = self._get_futures_ledger_key(
            strategy,
            order.asset,
            quote=getattr(order, "quote", None),
            exchange=getattr(order, "exchange", None),
        )
        ledger = self._futures_lot_ledgers[key]

        net_before = sum(lot["qty"] for lot in ledger)
        signed_fill_qty = filled_quantity if order.is_buy_order() else -filled_quantity

        closing_qty = 0.0
        if net_before and signed_fill_qty and net_before * signed_fill_qty < 0:
            closing_qty = min(abs(net_before), filled_quantity)

        opening_qty = filled_quantity - closing_qty

        current_cash = strategy.cash or 0.0
        new_cash = current_cash

        if closing_qty > 0:
            realized_pnl = self._realize_futures_pnl(ledger, closing_qty, price, multiplier)
            new_cash += margin_per_contract * closing_qty
            new_cash += realized_pnl

        if opening_qty > 0:
            opening_sign = 1 if signed_fill_qty > 0 else -1
            ledger.append({
                "qty": opening_sign * opening_qty,
                "price": price,
            })
            new_cash -= margin_per_contract * opening_qty

        if not ledger:
            self._futures_lot_ledgers.pop(key, None)

        strategy._set_cash_position(new_cash)

    def calculate_trade_cost(self, order: Order, strategy, price: float, quantity=None):
        """Calculate the trade cost of an order for a given strategy"""
        # PERF: Trade fees are frequently empty in backtests/benchmarks. Avoid per-fill string
        # normalization and Decimal math when there are no configured fees.
        buy_fees = getattr(strategy, "buy_trading_fees", None) or []
        sell_fees = getattr(strategy, "sell_trading_fees", None) or []
        if not buy_fees and not sell_fees:
            calculator = getattr(self.data_source, "calculate_backtest_trade_cost", None)
            if callable(calculator):
                return Decimal(str(calculator(order, price, quantity=quantity)))
            return Decimal("0")

        quantity = order.quantity if quantity is None else quantity
        notional = Decimal(str(price)) * Decimal(str(quantity))
        # Apply contract multiplier for options and futures (not crypto futures, which are handled separately)
        if order.asset.asset_type in (Asset.AssetType.OPTION, Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE):
            multiplier = getattr(order.asset, "multiplier", 1) or 1
            notional *= Decimal(str(multiplier))
        if order.asset.asset_type == Asset.AssetType.CRYPTO_FUTURE:
            notional = abs(self.get_contract_exposure(order.asset, quantity, price)["quote"])
        trade_cost = Decimal("0")
        trading_fees = []
        side_value = str(order.side).lower() if order.side is not None else ""
        order_type_attr = getattr(order, "order_type", None)
        if hasattr(order_type_attr, "value"):
            order_type_value = str(order_type_attr.value).lower()
        else:
            order_type_value = str(order_type_attr).lower() if order_type_attr is not None else ""
        if side_value in ("buy", "buy_to_open", "buy_to_close", "buy_to_cover"):
            trading_fees = buy_fees
        elif side_value in ("sell", "sell_to_close", "sell_short", "sell_to_open"):
            trading_fees = sell_fees

        for trading_fee in trading_fees:
            # A trailing stop becomes a market execution when its trigger fires.
            # It pays the same configured taker fees as an ordinary stop.
            if trading_fee.taker is True and order_type_value in {"market", "stop", "trailing_stop"}:
                trade_cost += trading_fee.flat_fee
                trade_cost += notional * trading_fee.percent_fee
                trade_cost += Decimal(str(quantity)) * trading_fee.per_contract_fee
            elif trading_fee.maker is True and order_type_value in {"limit", "stop_limit", "smart_limit"}:
                trade_cost += trading_fee.flat_fee
                trade_cost += notional * trading_fee.percent_fee
                trade_cost += Decimal(str(quantity)) * trading_fee.per_contract_fee

        return trade_cost
        

    def _allow_deferred_perpetual_fill(
        self,
        strategy,
        order,
        *,
        fill_price,
        bar_open=None,
        filled_at_open: bool = False,
    ) -> bool:
        """Gate a closing perpetual fill against pending liquidation when liquidation is deferred."""
        if not getattr(self, "_defer_perpetual_liquidation", False):
            return True
        if getattr(getattr(order, "asset", None), "asset_type", None) != Asset.AssetType.CRYPTO_FUTURE:
            return True
        perpetuals = getattr(self, "_perpetuals", None)
        if perpetuals is None:
            return True
        allowed = perpetuals.should_fill_before_liquidation(
            strategy,
            order,
            fill_price=fill_price,
            bar_open=bar_open,
            filled_at_open=filled_at_open,
        )
        if not allowed:
            yielded = getattr(self, "_yielded_to_liquidation", None)
            if yielded is not None:
                yielded.append(order)
        return allowed

    def process_pending_orders(self, strategy):
        """Used to evaluate and execute open orders in backtesting.

        This method will evaluate the open orders at the beginning of every new bar to
        determine if any of the open orders should have been filled. This method will
        execute order events as needed, mostly fill events.

        Parameters
        ----------
        strategy : Strategy object

        """

        # This function is called once per bar (minute-level: ~100k/year). Avoid allocating lists
        # or copying buckets when there are no pending orders.
        strategy_name = strategy.name
        perpetuals = getattr(self, "_perpetuals", None)
        pending_orders = self._between_run_pending_orders(strategy_name)

        if perpetuals is not None and pending_orders and perpetuals.has_positions(strategy):
            closing_priority = []
            closing_limit = []
            other_orders = []
            for order in pending_orders:
                if perpetuals.is_reducing_order(strategy, order):
                    if order.order_type == Order.OrderType.LIMIT:
                        closing_limit.append(order)
                    else:
                        closing_priority.append(order)
                else:
                    other_orders.append(order)
            closing_orders = closing_priority + closing_limit
            if closing_orders:
                # Apply funding due up to now first, then give resting protective/closing
                # orders a chance to execute if they trigger strictly before liquidation,
                # then run liquidation checks on any remaining open exposure before non-closing orders.
                perpetuals.process_events(strategy, liquidate=False)
                yielded: list = []
                self._defer_perpetual_liquidation = True
                self._yielded_to_liquidation = yielded
                try:
                    self._process_pending_orders_list(strategy, closing_orders)
                finally:
                    self._defer_perpetual_liquidation = False
                    self._yielded_to_liquidation = None
                    perpetuals.process_liquidations(strategy, canceled_on_liquidation=yielded)
                if other_orders:
                    self._process_pending_orders_list(strategy, other_orders)
                self._run_backtest_lifecycle_tasks(strategy)
                return

        if perpetuals is not None:
            perpetuals.process_events(strategy)

        if not pending_orders:
            self._run_backtest_lifecycle_tasks(strategy)
            return

        self._process_pending_orders_list(strategy, pending_orders)
        self._run_backtest_lifecycle_tasks(strategy)

    def _process_pending_orders_list(self, strategy, pending_orders):
        # Prefetching: Track assets and schedule prefetch
        current_dt = self.datetime
        audit_enabled = self._audit_enabled()
        _logger = getattr(self, "logger", None)
        _debug_enabled = _logger.isEnabledFor(logging.DEBUG) if _logger is not None else False
        # PERF: Used in multiple branches below; avoid recomputing per order.
        data_source_name = str(getattr(self.data_source, "SOURCE", "") or "").upper()
        # PERF: Reuse OHLCV / direct execution bar / store lookups across multiple resting orders
        # for the same asset on the same bar (e.g. bracket TP + SL legs).
        per_bar_ohlc_cache = {}
        per_bar_direct_bar_cache = {}
        per_bar_store_cache = {}
        PandasData = getattr(type(self), "_cached_pandas_data_cls", None)
        _DataCls = getattr(type(self), "_cached_data_cls", None)
        if PandasData is None or _DataCls is None:
            from lumibot.data_sources.pandas_data import PandasData as _PD
            from lumibot.entities import Data as _DC

            type(self)._cached_pandas_data_cls = _PD
            type(self)._cached_data_cls = _DC
            PandasData = _PD
            _DataCls = _DC

        ds_cls = type(self.data_source)
        ds_dict = getattr(self.data_source, "__dict__", ())
        self_dict = self.__dict__
        can_skip_no_bid_ask_quote = (
            not audit_enabled
            and isinstance(self.data_source, PandasData)
            and ds_cls.get_quote is PandasData.get_quote
            and "get_quote" not in ds_dict
            and type(self).get_quote is BacktestingBroker.get_quote
            and "get_quote" not in self_dict
            and type(self)._try_fill_with_quote is BacktestingBroker._try_fill_with_quote
            and "_try_fill_with_quote" not in self_dict
        )
        can_direct_pandas_exec_bar = (
            isinstance(self.data_source, PandasData)
            and ds_cls.get_historical_prices is PandasData.get_historical_prices
            and "get_historical_prices" not in ds_dict
            and ds_cls._pull_source_symbol_bars is PandasData._pull_source_symbol_bars
            and "_pull_source_symbol_bars" not in ds_dict
            and ds_cls._parse_source_symbol_bars is PandasData._parse_source_symbol_bars
            and "_parse_source_symbol_bars" not in ds_dict
        )
        _loop_ds = self.data_source
        _loop_store = getattr(_loop_ds, "_data_store", None)
        _loop_store_len = len(_loop_store) if isinstance(_loop_store, dict) else -1
        _loop_store_rev = getattr(_loop_ds, "_data_store_revision", 0)
        _loop_dt = self.datetime
        _loop_bucket_revs = (
            getattr(getattr(self, "_filled_orders", None), "revision", 0),
            getattr(getattr(self, "_canceled_orders", None), "revision", 0),
            getattr(getattr(self, "_new_orders", None), "revision", 0),
            getattr(getattr(self, "_partially_filled_orders", None), "revision", 0),
            getattr(getattr(self, "_error_orders", None), "revision", 0),
        )
        _current_dt_ns = None
        if can_direct_pandas_exec_bar and getattr(current_dt, "tzinfo", None) is not None:
            try:
                _current_dt_ns = self._between_run_ns(current_dt)
            except Exception:
                _current_dt_ns = None

        if self.hybrid_prefetcher:
            # Use advanced hybrid prefetcher
            try:
                import asyncio

                # Record access patterns for all pending orders
                for order in pending_orders:
                    asset = order.asset if order.asset.asset_type != "crypto" else order.asset
                    timestep = getattr(strategy, 'timestep', 'minute')
                    lookback = getattr(strategy, 'bars_lookback', 100)

                    # Record this access for pattern learning
                    self.hybrid_prefetcher.record_access(asset, current_dt, timestep, lookback)

                # Get predictions and prefetch
                predictions = self.hybrid_prefetcher.get_predictions(current_dt, horizon=30)

                # Execute prefetch asynchronously if possible
                try:
                    loop = asyncio.get_event_loop()
                    if loop.is_running():
                        asyncio.create_task(self.hybrid_prefetcher.prefetch_parallel(predictions))
                    else:
                        loop.run_until_complete(self.hybrid_prefetcher.prefetch_parallel(predictions))
                except:
                    # Fall back to sync if async not available
                    pass

                # Periodic cleanup
                if hasattr(self, '_last_cache_clear'):
                    if (current_dt - self._last_cache_clear).days > 1:
                        self.hybrid_prefetcher.cleanup(max_age_hours=48)
                        self._last_cache_clear = current_dt
                        # Log stats
                        stats = self.hybrid_prefetcher.get_stats()
                        logger.debug(f"Hybrid prefetch stats: {stats}")
                else:
                    self._last_cache_clear = current_dt

            except Exception as e:
                logger.debug(f"Hybrid prefetching error (non-critical): {e}")

        elif self.prefetcher:
            # Use standard aggressive prefetcher
            try:
                # Track all assets from pending orders
                for order in pending_orders:
                    asset = order.asset if order.asset.asset_type != "crypto" else order.asset
                    timestep = getattr(strategy, 'timestep', 'minute')
                    lookback = getattr(strategy, 'bars_lookback', 100)
                    self.prefetcher.track_asset(asset, timestep=timestep, lookback=lookback)

                # Schedule aggressive prefetch for future iterations
                self.prefetcher.schedule_prefetch(current_dt)

                # Clear old cache periodically to prevent memory bloat
                if hasattr(self, '_last_cache_clear'):
                    if (current_dt - self._last_cache_clear).days > 1:
                        self.prefetcher.clear_old_cache(current_dt, max_age_days=3)
                        self._last_cache_clear = current_dt
                else:
                    self._last_cache_clear = current_dt

            except Exception as e:
                logger.debug(f"Standard prefetching error (non-critical): {e}")

        for order in pending_orders:
            cur_ds = self.data_source
            cur_store = getattr(cur_ds, "_data_store", None)
            cur_store_len = len(cur_store) if isinstance(cur_store, dict) else -1
            cur_store_rev = getattr(cur_ds, "_data_store_revision", 0)
            cur_dt = self.datetime
            cur_bucket_revs = (
                getattr(getattr(self, "_filled_orders", None), "revision", 0),
                getattr(getattr(self, "_canceled_orders", None), "revision", 0),
                getattr(getattr(self, "_new_orders", None), "revision", 0),
                getattr(getattr(self, "_partially_filled_orders", None), "revision", 0),
                getattr(getattr(self, "_error_orders", None), "revision", 0),
            )
            if (
                cur_ds is not _loop_ds
                or cur_store is not _loop_store
                or cur_store_len != _loop_store_len
                or cur_store_rev != _loop_store_rev
                or cur_dt != _loop_dt
                or cur_bucket_revs != _loop_bucket_revs
            ):
                _loop_ds = cur_ds
                _loop_store = cur_store
                _loop_store_len = cur_store_len
                _loop_store_rev = cur_store_rev
                _loop_dt = cur_dt
                _loop_bucket_revs = cur_bucket_revs
                current_dt = cur_dt
                per_bar_ohlc_cache.clear()
                per_bar_direct_bar_cache.clear()
                per_bar_store_cache.clear()
                ds_cls = type(cur_ds)
                ds_dict = getattr(cur_ds, "__dict__", ())
                can_skip_no_bid_ask_quote = (
                    not audit_enabled
                    and isinstance(cur_ds, PandasData)
                    and ds_cls.get_quote is PandasData.get_quote
                    and "get_quote" not in ds_dict
                    and type(self).get_quote is BacktestingBroker.get_quote
                    and "get_quote" not in self_dict
                    and type(self)._try_fill_with_quote is BacktestingBroker._try_fill_with_quote
                    and "_try_fill_with_quote" not in self_dict
                )
                can_direct_pandas_exec_bar = (
                    isinstance(cur_ds, PandasData)
                    and ds_cls.get_historical_prices is PandasData.get_historical_prices
                    and "get_historical_prices" not in ds_dict
                    and ds_cls._pull_source_symbol_bars is PandasData._pull_source_symbol_bars
                    and "_pull_source_symbol_bars" not in ds_dict
                    and ds_cls._parse_source_symbol_bars is PandasData._parse_source_symbol_bars
                    and "_parse_source_symbol_bars" not in ds_dict
                )
                _current_dt_ns = None
                if can_direct_pandas_exec_bar and getattr(current_dt, "tzinfo", None) is not None:
                    try:
                        _current_dt_ns = self._between_run_ns(current_dt)
                    except Exception:
                        _current_dt_ns = None
            if not order.is_active():
                continue
            if order.dependent_order_filled:
                continue
            # No need to check status since we already filtered for pending orders only
            if self._cancel_package_if_leg_time_in_force_elapsed(order, strategy=strategy):
                continue
            if self._cancel_order_if_hard_time_in_force_elapsed(order, strategy=strategy):
                continue

            # OCO parent orders do not get filled.
            # PERF: `OrderClass` is a StrEnum; use identity comparisons in backtesting hot loops.
            if order.order_class is Order.OrderClass.OCO:
                continue

            # SMART_LIMIT multileg children should be filled atomically by their parent order.
            if getattr(order, "_smart_limit_managed_by_parent", False):
                continue
            if getattr(order, "_package_limit_managed_by_parent", False):
                continue

            # Multileg parent orders are placeholders unless they are explicitly
            # configured as a package SMART_LIMIT (i.e. have a SmartLimitConfig).
            if order.order_class is Order.OrderClass.MULTILEG and getattr(order, "smart_limit", None) is None:
                is_package = (
                    getattr(order, "_package_net_limit", None) is not None
                    or getattr(order, "_package_atomic_market", False)
                )
                if is_package and order.child_orders:
                    if not any(o.is_filled() for o in order.child_orders):
                        self._fill_package_at_net_limit(order, strategy)
                # If this is the final fill for a multileg order, mark the parent order as filled
                if all([o.is_filled() for o in order.child_orders]):
                    parent_qty, parent_price = self._multileg_fill_summary(order.child_orders)
                    parent_multiplier = 1
                    if hasattr(order, "asset") and getattr(order.asset, "multiplier", None):
                        parent_multiplier = order.asset.multiplier

                    if audit_enabled:
                        legs = []
                        for leg in order.child_orders:
                            legs.append(
                                {
                                    "identifier": getattr(leg, "identifier", None),
                                    "symbol": getattr(getattr(leg, "asset", None), "symbol", None),
                                    "asset_type": getattr(getattr(leg, "asset", None), "asset_type", None),
                                    "right": getattr(getattr(leg, "asset", None), "right", None),
                                    "strike": getattr(getattr(leg, "asset", None), "strike", None),
                                    "expiration": getattr(getattr(leg, "asset", None), "expiration", None),
                                    "side": getattr(leg, "side", None),
                                    "quantity": float(getattr(leg, "quantity", 0) or 0),
                                    "fill_price": leg.get_fill_price(),
                                }
                            )
                        self._audit_merge(
                            order,
                            {
                                "fill.model": "multileg_parent_placeholder",
                                "fill.price": float(parent_price),
                                "multileg.legs": legs,
                            },
                            overwrite=True,
                        )

                    self.stream.dispatch(
                        self.FILLED_ORDER,
                        wait_until_complete=True,
                        order=order,
                        price=parent_price,
                        filled_quantity=parent_qty,
                        multiplier=parent_multiplier,
                    )

                continue

            fill_model = getattr(self.data_source, "get_backtest_fill_price", None)
            if callable(fill_model):
                price = fill_model(order)
                quantity_model = getattr(self.data_source, "get_backtest_fill_quantity", None)
                count = quantity_model(order, self) if callable(quantity_model) else order.quantity
                remaining = Decimal(str(order.quantity)) - sum(
                    Decimal(str(fill.quantity)) for fill in order.transactions
                )
                count = min(Decimal(str(count)), remaining)
                if price is not None and count > 0:
                    if not self._allow_deferred_perpetual_fill(
                        strategy, order, fill_price=price, bar_open=None, filled_at_open=False
                    ):
                        continue
                    self._execute_filled_order(order, price, count, strategy)
                if order.is_active():
                    self._cancel_unfilled_immediate_time_in_force(
                        order, "historical fill model left an unfilled remainder", strategy=strategy
                    )
                continue

            # Single-leg option market orders: the fill price always belongs to this bar
            # (quote, trade, or a marked estimate). See _option_fill_price_at_bar.
            if (
                order.order_type == Order.OrderType.MARKET
                and self._is_option_asset(getattr(order, "asset", None))
                and getattr(order, "smart_limit", None) is None
            ):
                if not self._try_fill_option_market_order(order, strategy):
                    self._handle_unavailable_execution_data(
                        order, f"no option price for the bar at {self.datetime}", strategy=strategy
                    )
                continue

            # Check validity if current date > valid date, cancel order. todo valid date
            # TODO: One day... I will purge all this crypto tuple stuff.
            asset = order.asset if order.asset.asset_type != "crypto" else (order.asset, order.quote)

            price = None
            filled_quantity = order.quantity
            timeshift = None
            dt = None
            open = high = low = close = volume = None
            fast_bid = None
            fast_ask = None
            default_fill_timestep = getattr(self.data_source, "_timestep", "minute")
            order_fill_timestep = self._resolve_order_fill_timestep(order, default_fill_timestep)
            uses_native_day_fill_timestep = self._uses_native_day_stock_index_fill(order, order_fill_timestep)

            # If this resting order was previously evaluated on a forming intraday bar whose
            # intrabar high/low range was withheld until closure, evaluate that completed bar
            # first as soon as it closes (even if the current clock lands on a gap).
            _deferred_info = getattr(order, "_deferred_forming_bar", None)
            if (
                _deferred_info is not None
                and str(order_fill_timestep) != "day"
                and order.order_type in (
                    Order.OrderType.LIMIT,
                    Order.OrderType.STOP,
                    Order.OrderType.STOP_LIMIT,
                    Order.OrderType.TRAIL,
                )
            ):
                _def_dobj, _def_bar_ns = _deferred_info
                _def_state = self._resolve_deferred_closed_bar(_def_dobj, _def_bar_ns)
                if _def_state is not None:
                    order._deferred_forming_bar = None
                    _def_dt, _def_o, _def_h, _def_l, _def_c, _def_v = _def_state
                    _def_simple = "buy" if order.is_buy_order() else "sell"
                    _def_price = self._evaluate_resting_order_on_bar(
                        order, _def_simple, _def_o, _def_h, _def_l
                    )
                    if _def_price is not None and not self._is_invalid_price(_def_price):
                        _def_filled_at_open = (
                            order.order_type == Order.OrderType.LIMIT
                            and self._limit_fills_at_open(order, _def_o)
                        )
                        if self._allow_deferred_perpetual_fill(
                            strategy,
                            order,
                            fill_price=_def_price,
                            bar_open=_def_o,
                            filled_at_open=_def_filled_at_open,
                        ):
                            if audit_enabled:
                                try:
                                    _def_bar_dt = _def_dt.isoformat()
                                except Exception:
                                    _def_bar_dt = _def_dt
                                self._audit_merge(
                                    order,
                                    {
                                        "fill.model": "ohlc",
                                        "fill.order_type": str(getattr(order, "order_type", None)),
                                        "fill.price": float(_def_price),
                                        "bar.datetime": _def_bar_dt,
                                        "bar.open": self._coerce_price(_def_o),
                                        "bar.high": self._coerce_price(_def_h),
                                        "bar.low": self._coerce_price(_def_l),
                                        "bar.close": self._coerce_price(_def_c),
                                        "bar.volume": self._coerce_price(_def_v),
                                        "order.limit_price": self._coerce_price(getattr(order, "limit_price", None)),
                                        "order.stop_price": self._coerce_price(getattr(order, "stop_price", None)),
                                        "data_source": getattr(getattr(self, "data_source", None), "SOURCE", None),
                                        "timestep": getattr(getattr(self, "data_source", None), "_timestep", None),
                                    },
                                    overwrite=False,
                                )
                                self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)
                            self._execute_filled_order(
                                order=order,
                                price=_def_price,
                                filled_quantity=filled_quantity,
                                strategy=strategy,
                            )
                        continue

            # PERF: MARKET orders dominate many warm-cache backtests (minute strategies, speed-burner).
            # When bid/ask are already present in the cached Data series, we can fill immediately
            # without constructing a `Quote` object or running the full quote normalization stack.
            order_tif = self._normalize_time_in_force(order)
            if (
                not audit_enabled
                and order.order_type == Order.OrderType.MARKET
                and order_tif not in {"cls", "opg"}
                and (order.is_buy_order() or order.is_sell_order())
                and not self._is_option_asset(getattr(order, "asset", None))
            ):
                fast_bid, fast_ask = self._fast_get_bid_ask_for_fill(
                    order.asset,
                    order.quote,
                    getattr(order, "exchange", None),
                    timestep=order_fill_timestep,
                )
                fast_bid = self._coerce_price(fast_bid)
                fast_ask = self._coerce_price(fast_ask)
                if fast_bid is not None and self._is_invalid_price(fast_bid):
                    fast_bid = None
                if fast_ask is not None and self._is_invalid_price(fast_ask):
                    fast_ask = None

                required_price = fast_ask if order.is_buy_order() else fast_bid
                if required_price is not None and not self._is_invalid_price(required_price):
                    if not self._allow_deferred_perpetual_fill(
                        strategy, order, fill_price=required_price, bar_open=None, filled_at_open=True
                    ):
                        continue
                    setattr(order, "_price_source", "quote")
                    self._execute_filled_order(
                        order=order,
                        price=required_price,
                        filled_quantity=filled_quantity,
                        strategy=strategy,
                    )
                    continue

            # PERF (IBKR futures/crypto, Trades history): When bid/ask are not available, calling
            # `get_quote()` is pure overhead and eventually falls back to the OHLC model anyway.
            # Detect that scenario and skip the quote path entirely.
            skip_quote_fills = (
                (not audit_enabled)
                and data_source_name in {"INTERACTIVEBROKERSREST"}
                and order.order_type == Order.OrderType.MARKET
                and (order.is_buy_order() or order.is_sell_order())
                and not self._is_option_asset(getattr(order, "asset", None))
                and fast_bid is None
                and fast_ask is None
            )
            if (
                not skip_quote_fills
                and not audit_enabled
                and uses_native_day_fill_timestep
                and order.order_type == Order.OrderType.MARKET
                and (order.is_buy_order() or order.is_sell_order())
            ):
                skip_quote_fills = True

            # PERFORMANCE: Prefer quote-based fills when bid/ask are present so we avoid
            # fetching trade-only OHLC bars (which can be sparse/missing, especially for
            # options). When bid/ask are unavailable we fall back to the OHLC-based model.
            should_try_quote_first = not (
                (uses_native_day_fill_timestep and order.order_type == Order.OrderType.MARKET)
                or order_tif in {"cls", "opg"}
            )
            order_exchange = getattr(order, "exchange", None)
            exec_exch_key = (
                str(order_exchange if order_exchange is not None else (getattr(self.data_source, "exchange", None) or ""))
                .strip()
                .upper()
                or "AUTO"
            )
            order_is_option = self._is_option_asset(getattr(order, "asset", None))
            ohlcv_only_no_quote = False
            if can_skip_no_bid_ask_quote and not order_is_option:
                _qk = (order.asset, order.quote, None, exec_exch_key)
                _qcached = per_bar_store_cache.get(_qk)
                if (
                    _qcached is not None
                    and isinstance(_loop_store, dict)
                    and _qcached[0] is not None
                    and _loop_store.get(_qcached[0]) is _qcached[1]
                ):
                    _qdata = _qcached[1]
                else:
                    _qkey = None
                    _qdata = None
                    _qbuild = getattr(self.data_source, "_build_dataset_keys", None)
                    if order_exchange is not None and callable(_qbuild) and isinstance(_loop_store, dict):
                        try:
                            _q_for = order.quote if order.quote is not None else Asset("USD", asset_type=Asset.AssetType.FOREX)
                            _qts = str(getattr(self.data_source, "_timestep", "minute") or "minute")
                            for _ck in _qbuild(order.asset, _q_for, _qts, order_exchange):
                                if _ck in _loop_store:
                                    _qkey = _ck
                                    _qdata = _loop_store[_ck]
                                    break
                        except Exception:
                            _qkey = None
                            _qdata = None
                    if _qdata is None:
                        _qkey = self.data_source.find_asset_in_data_store(order.asset, order.quote)
                        _qdata = self.data_source._data_store.get(_qkey) if _qkey is not None else None
                    per_bar_store_cache[_qk] = (_qkey, _qdata)
                if (
                    _qdata is not None
                    and isinstance(_qdata, _DataCls)
                    and type(_qdata).get_quote is _DataCls.get_quote
                    and "get_quote" not in getattr(_qdata, "__dict__", ())
                    and self._datalines_match_live_df(_qdata)
                ):
                    _qdl = getattr(_qdata, "datalines", None)
                    if _qdl is not None and "bid" not in _qdl and "ask" not in _qdl:
                        ohlcv_only_no_quote = True

            tried_limit_quote = False
            if (
                should_try_quote_first
                and not ohlcv_only_no_quote
                and order.order_type in (Order.OrderType.MARKET, Order.OrderType.LIMIT)
                and (order.is_buy_order() or order.is_sell_order())
            ):
                if order.order_type == Order.OrderType.LIMIT and can_skip_no_bid_ask_quote:
                    tried_limit_quote = True
                quote = None
                if not skip_quote_fills:
                    try:
                        quote = self.get_quote(order.asset, quote=order.quote, exchange=order_exchange)
                    except Exception:
                        quote = None
                    if quote is not None and not self._quote_matches_current_execution_bar(quote, order):
                        quote = None

                bid = self._coerce_price(getattr(quote, "bid", None)) if quote is not None else None
                ask = self._coerce_price(getattr(quote, "ask", None)) if quote is not None else None
                if bid is not None and self._is_invalid_price(bid):
                    bid = None
                if ask is not None and self._is_invalid_price(ask):
                    ask = None

                snap = None
                # ThetaData daily-cadence backtests frequently return day-aligned option quotes without
                # NBBO (bid/ask). For execution (especially MARKET exits), prefer a point-in-time
                # quote snapshot so we can fill against realistic bid/ask instead of falling through
                # to sparse trade-only OHLC (which can leave orders unfilled and canceled at EOD).
                if (
                    (bid is None or ask is None)
                    and getattr(order.asset, "asset_type", None) == Asset.AssetType.OPTION
                    and self.data_source is not None
                    and self.data_source.__class__.__name__ == "ThetaDataBacktestingPandas"
                ):
                    try:
                        snap = self.data_source.get_quote(order.asset, quote=order.quote, snapshot_only=True)
                    except TypeError:
                        snap = None
                    except Exception:
                        snap = None
                    if snap is not None:
                        snap_bid = self._coerce_price(getattr(snap, "bid", None))
                        snap_ask = self._coerce_price(getattr(snap, "ask", None))
                        if bid is None and snap_bid is not None and not self._is_invalid_price(snap_bid):
                            bid = snap_bid
                        if ask is None and snap_ask is not None and not self._is_invalid_price(snap_ask):
                            ask = snap_ask

                is_buy = order.is_buy_order()

                if order.order_type == Order.OrderType.MARKET:
                    required_price = ask if is_buy else bid
                    if required_price is not None and not self._is_invalid_price(required_price):
                        if not self._allow_deferred_perpetual_fill(
                            strategy, order, fill_price=required_price, bar_open=None, filled_at_open=True
                        ):
                            continue
                        if audit_enabled:
                            payload: dict[str, Any] = {
                                "fill.model": "quote_market",
                                "fill.price": float(required_price),
                                "asset_quote.final_bid": bid,
                                "asset_quote.final_ask": ask,
                                "asset_quote.snapshot_only_used": bool(snap is not None),
                            }
                            payload.update(self._audit_quote_fields("asset_quote", quote))
                            if snap is not None:
                                payload.update(self._audit_quote_fields("asset_quote.snapshot", snap))
                            self._audit_merge(order, payload, overwrite=False)
                            self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)
                        setattr(order, "_price_source", "quote")
                        self._execute_filled_order(
                            order=order,
                            price=required_price,
                            filled_quantity=filled_quantity,
                            strategy=strategy,
                        )
                        continue

                elif bid is not None and ask is not None:
                    fill_price: Optional[float] = None
                    limit_price = self._coerce_price(order.limit_price)
                    crossed = False
                    if limit_price is not None:
                        if is_buy:
                            if limit_price >= ask:
                                fill_price = ask
                                crossed = True
                            elif limit_price >= bid:
                                fill_price = limit_price
                        else:
                            if limit_price <= bid:
                                fill_price = bid
                                crossed = True
                            elif limit_price <= ask:
                                fill_price = limit_price

                    if fill_price is not None and not self._is_invalid_price(fill_price):
                        spread_key = "max_spread_buy_pct" if is_buy else "max_spread_sell_pct"
                        spread_limit = self._get_spread_limit(strategy, spread_key)
                        if spread_limit is None:
                            spread_limit = self._get_spread_limit(strategy, "max_spread_pct")
                        spread_pct = None
                        # Only apply spread gating to *inside-spread* limit fills.
                        # Marketable limits (>=ask for buys, <=bid for sells) should fill regardless
                        # of spread width, otherwise strategies can get stuck with uncloseable legs.
                        if spread_limit is not None and not crossed and fill_price == limit_price:
                            mid = (ask + bid) / 2
                            if mid > 0:
                                spread_pct = (ask - bid) / mid
                                if spread_pct > spread_limit:
                                    fill_price = None

                    if fill_price is not None and not self._is_invalid_price(fill_price):
                        if not self._allow_deferred_perpetual_fill(
                            strategy, order, fill_price=fill_price, bar_open=None, filled_at_open=bool(crossed)
                        ):
                            continue
                        if audit_enabled:
                            payload = {
                                "fill.model": "quote_limit",
                                "fill.price": float(fill_price),
                                "fill.crossed": bool(crossed),
                                "order.limit_price": limit_price,
                                "asset_quote.final_bid": bid,
                                "asset_quote.final_ask": ask,
                                "asset_quote.snapshot_only_used": bool(snap is not None),
                                "spread.limit": spread_limit,
                                "spread.pct": spread_pct,
                            }
                            payload.update(self._audit_quote_fields("asset_quote", quote))
                            if snap is not None:
                                payload.update(self._audit_quote_fields("asset_quote.snapshot", snap))
                            self._audit_merge(order, payload, overwrite=False)
                            self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)
                        setattr(order, "_price_source", "quote")
                        self._execute_filled_order(
                            order=order,
                            price=fill_price,
                            filled_quantity=filled_quantity,
                            strategy=strategy,
                        )
                        continue

                    # Quote was available but did not satisfy fill conditions.
                    if bid is not None and ask is not None:
                        if self._cancel_unfilled_immediate_time_in_force(
                            order,
                            f"quote bid/ask did not satisfy {order.order_type} at {self.datetime}",
                            strategy=strategy,
                        ):
                            continue
                        # A resting LIMIT rests through the whole execution bar, not only at the
                        # quote snapshot. Check the bar's traded range below (the same rule the
                        # between-run checker uses), so a limit the price trades through during
                        # the bar fills even if the strategy cancels it at its next run.
                        if order.order_type != Order.OrderType.LIMIT:
                            continue

            #############################
            # Get OHLCV data for the asset
            #############################
            _dobj = None

            # Get the OHLCV data for the asset if we're using the YAHOO, CCXT data source
            if data_source_name in ["CCXT", "YAHOO", "ALPACA", "DATABENTO", "DATABENTO_POLARS"]:
                timeshift, execution_bar_kwargs = self._execution_bar_request(data_source_name)
                try:
                    ohlc = self.data_source.get_historical_prices(
                        asset=asset,
                        length=1,
                        quote=order.quote,
                        timeshift=timeshift,
                        **({"exchange": order_exchange} if order_exchange is not None else {}),
                        **execution_bar_kwargs,
                    )
                except TypeError:
                    ohlc = self.data_source.get_historical_prices(
                        asset=asset,
                        length=1,
                        quote=order.quote,
                        timeshift=timeshift,
                        **execution_bar_kwargs,
                    )

                if (
                    ohlc is None
                    or getattr(ohlc, "df", None) is None
                    or (hasattr(ohlc.df, "empty") and ohlc.df.empty)
                ):
                    if strategy is not None:
                        display_symbol = getattr(order.asset, "symbol", order.asset)
                        order_identifier = getattr(order, "identifier", None)
                        if order_identifier is None:
                            order_identifier = getattr(order, "id", "<unknown>")
                        strategy.log_message(
                            f"[DIAG] No historical bars returned for {display_symbol} at {self.datetime}; "
                            f"pending {order.order_type} id={order_identifier}",
                            color="yellow",
                        )
                    continue

                # Handle both pandas and polars DataFrames
                if hasattr(ohlc.df, 'index'):  # pandas
                    dt = ohlc.df.index[-1]
                    open = ohlc.df['open'].iloc[-1]
                    high = ohlc.df['high'].iloc[-1]
                    low = ohlc.df['low'].iloc[-1]
                    close = ohlc.df['close'].iloc[-1]
                    volume = ohlc.df['volume'].iloc[-1]
                else:  # polars
                    # Find datetime column
                    dt_cols = [col for col in ohlc.df.columns if 'date' in col.lower() or 'time' in col.lower()]
                    if dt_cols:
                        dt = ohlc.df[dt_cols[0]][-1]
                    else:
                        dt = None
                    open = ohlc.df['open'][-1]
                    high = ohlc.df['high'][-1]
                    low = ohlc.df['low'][-1]
                    close = ohlc.df['close'][-1]
                    volume = ohlc.df['volume'][-1]

                if self._requires_current_execution_bar(order, str(order_fill_timestep), data_source_name):
                    if not self._execution_bar_matches_datetime(dt, self.datetime, str(order_fill_timestep)):
                        self._handle_unavailable_execution_data(
                            order,
                            f"selected {order_fill_timestep} bar {dt} does not match current sim dt {self.datetime}",
                            strategy=strategy,
                        )
                        continue

            # Get the OHLCV data for the asset if we're using a Pandas-backed data source.
            #
            # IMPORTANT: IBKR REST backtesting is implemented as a PandasData subclass but its
            # `SOURCE` is not literally "PANDAS". It must still use the Pandas order-fill path,
            # otherwise `open/high/low/close` remain unset and orders never fill.
            elif self.data_source.SOURCE == "PANDAS" or data_source_name in {"INTERACTIVEBROKERSREST"}:
                # Market orders: prefer quote-based fills when bid/ask are available to avoid
                # expensive OHLC downloads and reflect real-world execution more closely.
                if (
                    order.order_type == Order.OrderType.MARKET
                    and order_tif not in {"cls", "opg"}
                    and not skip_quote_fills
                    and not ohlcv_only_no_quote
                    and not uses_native_day_fill_timestep
                ):
                    quote_fill_price = self._try_fill_with_quote(order, strategy, None, None, None)
                    if quote_fill_price is not None:
                        if not self._allow_deferred_perpetual_fill(
                            strategy, order, fill_price=quote_fill_price, bar_open=None, filled_at_open=True
                        ):
                            continue
                        self._execute_filled_order(
                            order=order,
                            price=quote_fill_price,
                            filled_quantity=filled_quantity,
                            strategy=strategy,
                        )
                        continue

                # LIMIT orders: if the limit is immediately marketable against the current NBBO,
                # fill from quotes and skip the OHLC fetch. Skip if quote_first already checked
                # quotes for this LIMIT order or the backing Data has no bid/ask columns.
                if order.order_type == Order.OrderType.LIMIT and not tried_limit_quote and not ohlcv_only_no_quote:
                    try:
                        quote = self.get_quote(order.asset, quote=order.quote, exchange=order_exchange)
                    except Exception:
                        quote = None
                    if quote is not None and not self._quote_matches_current_execution_bar(quote, order):
                        quote = None

                    bid = self._coerce_price(getattr(quote, "bid", None)) if quote is not None else None
                    ask = self._coerce_price(getattr(quote, "ask", None)) if quote is not None else None
                    limit_price = self._coerce_price(getattr(order, "limit_price", None))

                    if limit_price is not None:
                        if order.is_buy_order():
                            if ask is not None and not self._is_invalid_price(ask) and limit_price >= ask:
                                if not self._allow_deferred_perpetual_fill(
                                    strategy, order, fill_price=ask, bar_open=None, filled_at_open=True
                                ):
                                    continue
                                if audit_enabled:
                                    self._audit_merge(
                                        order,
                                        {
                                            "fill.model": "quote_limit_marketable",
                                            "fill.price": float(ask),
                                            "order.limit_price": limit_price,
                                            "asset_quote.final_bid": bid,
                                            "asset_quote.final_ask": ask,
                                        },
                                        overwrite=False,
                                    )
                                    self._audit_merge(order, self._audit_quote_fields("asset_quote", quote), overwrite=False)
                                    self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)
                                setattr(order, "_price_source", "quote")
                                self._execute_filled_order(
                                    order=order,
                                    price=ask,
                                    filled_quantity=filled_quantity,
                                    strategy=strategy,
                                )
                                if self._requires_current_execution_bar(order, str(order_fill_timestep), data_source_name):
                                    if self._defer_market_order_with_unavailable_execution_data(
                                        order,
                                        f"no {order_fill_timestep} execution bar near {self.datetime}",
                                        strategy=strategy,
                                    ):
                                        continue
                                continue
                        elif order.is_sell_order():
                            if bid is not None and not self._is_invalid_price(bid) and limit_price <= bid:
                                if not self._allow_deferred_perpetual_fill(
                                    strategy, order, fill_price=bid, bar_open=None, filled_at_open=True
                                ):
                                    continue
                                if audit_enabled:
                                    self._audit_merge(
                                        order,
                                        {
                                            "fill.model": "quote_limit_marketable",
                                            "fill.price": float(bid),
                                            "order.limit_price": limit_price,
                                            "asset_quote.final_bid": bid,
                                            "asset_quote.final_ask": ask,
                                        },
                                        overwrite=False,
                                    )
                                    self._audit_merge(order, self._audit_quote_fields("asset_quote", quote), overwrite=False)
                                    self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)
                                setattr(order, "_price_source", "quote")
                                self._execute_filled_order(
                                    order=order,
                                    price=bid,
                                    filled_quantity=filled_quantity,
                                    strategy=strategy,
                                )
                                continue

                # This is a hack to get around the fact that we need to get the previous day's data to prevent lookahead bias.
                # Multileg parent orders are placeholders and often have no backing OHLC stream
                # (especially for ThetaData where multileg assets are unsupported). For package
                # SMART_LIMIT orders, we fill from the child legs' quotes instead of attempting
                # to fetch OHLC for the parent.
                direct_bar_hit = None
                if (
                    order.order_class is Order.OrderClass.MULTILEG
                    and order.child_orders
                    and getattr(order, "smart_limit", None) is not None
                ):
                    ohlc = None
                else:
                    timestep = order_fill_timestep
                    timeshift = 0 if str(timestep) == "day" else -1
                    ts_str = str(timestep)
                    should_use_next_bar_fast = (
                        data_source_name in {"INTERACTIVEBROKERSREST"}
                        and self._normalize_asset_type(getattr(order.asset, "asset_type", "")) in {"future", "cont_future"}
                        and str(getattr(self.data_source, "_timestep", "minute")) != "day"
                    )
                    bar_cache_key = (asset, order.quote, ts_str, timeshift, exec_exch_key)
                    _dobj_uses_default_get_bars = False
                    _dkey = None
                    if can_direct_pandas_exec_bar:
                        _dk = (asset, order.quote, timestep, exec_exch_key)
                        _dcached = per_bar_store_cache.get(_dk)
                        if (
                            _dcached is not None
                            and isinstance(_loop_store, dict)
                            and _dcached[0] is not None
                            and _loop_store.get(_dcached[0]) is _dcached[1]
                        ):
                            _dkey, _dobj = _dcached
                        else:
                            _dkey = None
                            _dobj = None
                            _dbuild = getattr(self.data_source, "_build_dataset_keys", None)
                            if order_exchange is not None and callable(_dbuild) and isinstance(_loop_store, dict):
                                try:
                                    _dq = order.quote if order.quote is not None else Asset("USD", asset_type=Asset.AssetType.FOREX)
                                    for _ck in _dbuild(asset, _dq, ts_str, order_exchange):
                                        if _ck in _loop_store:
                                            _dkey = _ck
                                            _dobj = _loop_store[_ck]
                                            break
                                except Exception:
                                    _dkey = None
                                    _dobj = None
                            if _dobj is None:
                                _dkey = self.data_source.find_asset_in_data_store(asset, order.quote, timestep)
                                _dobj = self.data_source._data_store.get(_dkey) if _dkey is not None else None
                            per_bar_store_cache[_dk] = (_dkey, _dobj)
                        _dobj_uses_default_get_bars = (
                            _dobj is not None
                            and isinstance(_dobj, _DataCls)
                            and type(_dobj).get_bars is _DataCls.get_bars
                            and "get_bars" not in getattr(_dobj, "__dict__", ())
                        )
                    else:
                        _dobj = None
                    _can_cache_bar = can_direct_pandas_exec_bar and _dobj_uses_default_get_bars
                    if (
                        _can_cache_bar
                        and _current_dt_ns is not None
                        and ts_str != "day"
                        and not should_use_next_bar_fast
                    ):
                        _live_dl_ok = (
                            isinstance(_loop_store, dict)
                            and _dkey is not None
                            and _loop_store.get(_dkey) is _dobj
                            and getattr(_dobj, "_index_is_unique", False)
                            and self._datalines_match_live_df(_dobj)
                            and getattr(_dobj.df.index, "tz", None) is not None
                            and not getattr(_dobj, "_ohlc_has_nan", True)
                        )
                        _cached_pos_entry = per_bar_direct_bar_cache.get(bar_cache_key)
                        if (
                            _live_dl_ok
                            and _cached_pos_entry is not None
                            and _cached_pos_entry[0] == _dkey
                            and _cached_pos_entry[1] is _dobj
                            and _cached_pos_entry[2] is getattr(_dobj, "_index_values_ns", None)
                        ):
                            _abs_pos, _used_past, _bar_ns, _sim_ns = _cached_pos_entry[3:]
                            if 0 <= _abs_pos < len(_dobj.df):
                                _dobj._sync_tz_timestamp_row(_abs_pos)
                                _dl = _dobj.datalines
                                _row_dt = (
                                    current_dt
                                    if (_bar_ns == _sim_ns and not audit_enabled)
                                    else _dobj.df.index[_abs_pos]
                                )
                                _row_obs = (
                                    bool(_dl["bar_is_observed"].dataline[_abs_pos])
                                    if "bar_is_observed" in _dl
                                    else True
                                )
                                direct_bar_hit = (
                                    _row_dt,
                                    _dl["open"].dataline[_abs_pos],
                                    _dl["high"].dataline[_abs_pos],
                                    _dl["low"].dataline[_abs_pos],
                                    _dl["close"].dataline[_abs_pos],
                                    _dl["volume"].dataline[_abs_pos] if "volume" in _dl else 0,
                                    _row_obs,
                                    _used_past,
                                    _bar_ns,
                                    _sim_ns,
                                )
                        elif _live_dl_ok:
                            _qty, _unit = parse_timestep_qty_and_unit(timestep)
                            _native_qty = getattr(_dobj, "_native_timestep_quantity", 1)
                            _native_unit = str(getattr(_dobj, "_native_timestep_unit", "") or "").strip().lower()
                            _direct_native = (
                                (_qty == 1 and _unit == _dobj.timestep and _unit in {"minute", "hour"})
                                or (
                                    _unit == "minute"
                                    and _dobj.timestep == "minute"
                                    and int(_qty) > 1
                                    and int(_native_qty) == int(_qty)
                                    and _native_unit == "minute"
                                    and not getattr(_dobj, "_has_calendar_padding", False)
                                )
                            )
                            if _direct_native:
                                try:
                                    _sr, _er, _ = _dobj._get_bars_row_bounds(
                                        current_dt, length=2, timeshift=timeshift
                                    )
                                    if _er > _sr:
                                        _idx_ns_full = _dobj._index_values_ns
                                        _idx_ns = _idx_ns_full[_sr:_er]
                                        _sim_ns = _current_dt_ns
                                        _fw_ns = (
                                            7_200_000_000_000
                                            if ts_str == "hour"
                                            else 300_000_000_000
                                        )
                                        _sp = int(np.searchsorted(_idx_ns, _sim_ns, side="left"))
                                        _used_past = False
                                        if _sp < len(_idx_ns) and int(_idx_ns[_sp]) <= _sim_ns + _fw_ns:
                                            _abs_pos = _sr + _sp
                                        else:
                                            _pp = int(np.searchsorted(_idx_ns, _sim_ns, side="right")) - 1
                                            if _pp >= 0:
                                                _abs_pos = _sr + _pp
                                                _used_past = True
                                            else:
                                                _abs_pos = -1
                                        if _abs_pos >= 0:
                                            _dobj._sync_tz_timestamp_row(_abs_pos)
                                            _dl = _dobj.datalines
                                            _bar_ns = int(_idx_ns_full[_abs_pos])
                                            _row_dt = (
                                                current_dt
                                                if (_bar_ns == _sim_ns and not audit_enabled)
                                                else _dobj.df.index[_abs_pos]
                                            )
                                            _row_obs = (
                                                bool(_dl["bar_is_observed"].dataline[_abs_pos])
                                                if "bar_is_observed" in _dl
                                                else True
                                            )
                                            per_bar_direct_bar_cache[bar_cache_key] = (
                                                _dkey,
                                                _dobj,
                                                _idx_ns_full,
                                                _abs_pos,
                                                _used_past,
                                                _bar_ns,
                                                _sim_ns,
                                            )
                                            direct_bar_hit = (
                                                _row_dt,
                                                _dl["open"].dataline[_abs_pos],
                                                _dl["high"].dataline[_abs_pos],
                                                _dl["low"].dataline[_abs_pos],
                                                _dl["close"].dataline[_abs_pos],
                                                _dl["volume"].dataline[_abs_pos] if "volume" in _dl else 0,
                                                _row_obs,
                                                _used_past,
                                                _bar_ns,
                                                _sim_ns,
                                            )
                                except Exception:
                                    direct_bar_hit = None

                    if direct_bar_hit is not None:
                        ohlc = None
                    else:
                        _cached_ohlc = per_bar_ohlc_cache.get(bar_cache_key) if _can_cache_bar else None
                        if (
                            _cached_ohlc is not None
                            and _dobj is not None
                            and isinstance(_loop_store, dict)
                            and _dkey is not None
                            and _cached_ohlc[0] == _dkey
                            and _cached_ohlc[1] is _dobj
                            and _loop_store.get(_dkey) is _dobj
                            and self._datalines_match_live_df(_dobj)
                        ):
                            ohlc = _cached_ohlc[2]
                        else:
                            try:
                                ohlc = self.data_source.get_historical_prices(
                                    asset=asset,
                                    length=2,
                                    quote=order.quote,
                                    timeshift=timeshift,
                                    timestep=timestep,
                                    **({"exchange": order_exchange} if order_exchange is not None else {}),
                                )
                            except TypeError:
                                ohlc = self.data_source.get_historical_prices(
                                    asset=asset,
                                    length=2,
                                    quote=order.quote,
                                    timeshift=timeshift,
                                    timestep=timestep,
                                )
                            if _can_cache_bar and _dobj is not None and self._datalines_match_live_df(_dobj):
                                per_bar_ohlc_cache[bar_cache_key] = (_dkey, _dobj, ohlc)
                    if direct_bar_hit is None and str(timestep) == "day" and ohlc is not None and not ohlc.empty:
                        try:
                            df_check = getattr(ohlc, "df", None)
                            last_dt = None
                            if df_check is not None and hasattr(df_check, "index"):
                                last_dt = df_check.index.max()
                            elif df_check is not None and hasattr(df_check, "columns"):
                                import polars as pl

                                dt_col = None
                                for col in df_check.columns:
                                    try:
                                        if df_check[col].dtype in [pl.Datetime, pl.Date]:
                                            dt_col = col
                                            break
                                    except Exception:
                                        continue
                                if dt_col is None and "datetime" in df_check.columns:
                                    dt_col = "datetime"
                                if dt_col is not None:
                                    try:
                                        last_dt = df_check[dt_col].max()
                                    except Exception:
                                        last_dt = None

                            def _ny_date(value):
                                ts = safe_tz_localize(pd.Timestamp(value), "America/New_York")
                                return ts.date()

                            if last_dt is not None and _ny_date(last_dt) < _ny_date(self.datetime):
                                try:
                                    ohlc_next = self.data_source.get_historical_prices(
                                        asset=asset,
                                        length=2,
                                        quote=order.quote,
                                        timeshift=-1,
                                        timestep=timestep,
                                        **({"exchange": order_exchange} if order_exchange is not None else {}),
                                    )
                                except TypeError:
                                    ohlc_next = self.data_source.get_historical_prices(
                                        asset=asset,
                                        length=2,
                                        quote=order.quote,
                                        timeshift=-1,
                                        timestep=timestep,
                                    )
                                if ohlc_next is not None and not ohlc_next.empty:
                                    ohlc = ohlc_next
                        except Exception:
                            pass
                if direct_bar_hit is not None:
                    dt, open, high, low, close, volume, _row_obs, _used_past, _bar_ns, _sim_ns = direct_bar_hit
                    if not _row_obs:
                        self._handle_unavailable_execution_data(
                            order, "selected execution row is calendar padding, not an observed bar", strategy=strategy
                        )
                        continue
                    if _bar_ns != _sim_ns and self._requires_exact_intraday_bar_match(
                        order, _dobj, bar_ns=_bar_ns, timestep=str(timestep)
                    ):
                        self._handle_unavailable_execution_data(
                            order,
                            f"selected intraday bar {dt} does not match current sim dt {self.datetime}",
                            strategy=strategy,
                        )
                        continue
                    if _bar_ns < _sim_ns and self._bar_is_forming_at_now(
                        order.asset, order.quote, dt, dobj=_dobj, timestep=str(timestep)
                    ):
                        self._handle_unavailable_execution_data(
                            order,
                            f"selected forming intraday bar {dt} opened before current sim dt {self.datetime}",
                            strategy=strategy,
                        )
                        continue
                    if _used_past:
                        count = int(getattr(self, "_past_bar_fallback_count", 0)) + 1
                        self._past_bar_fallback_count = count
                        if count == 1 and strategy is not None:
                            try:
                                strategy.log_message(
                                    f"[FILL_DIAG] Past-bar execution fallback triggered "
                                    f"(symbol={getattr(order.asset, 'symbol', order.asset)}, "
                                    f"clock={self.datetime}, fallback_bar={dt}); "
                                    f"recorded for diagnostics without changing fill rules.",
                                    color="yellow",
                                )
                            except Exception:
                                pass
                    if self._requires_current_execution_bar(order, str(timestep), data_source_name):
                        if not self._execution_bar_matches_datetime(dt, self.datetime, str(timestep)):
                            if self._defer_market_order_with_unavailable_execution_data(
                                order,
                                f"selected {timestep} bar {dt} does not match current sim dt {self.datetime}",
                                strategy=strategy,
                            ):
                                continue
                            logger.warning(
                                "[FILL][REJECT] Selected %s bar %s does not match current sim dt %s for %s; "
                                "leaving non-market order open instead of using stale/as-of data (order=%s).",
                                timestep,
                                dt,
                                self.datetime,
                                getattr(order.asset, "symbol", order.asset),
                                getattr(order, "identifier", getattr(order, "id", "<unknown>")),
                            )
                            continue
                    # 1-day max_fill_distance fabrication guard (86,400 seconds in ns)
                    if abs(_bar_ns - _sim_ns) > 86_400_000_000_000:
                        selected_ts = pd.Timestamp(dt)
                        sim_ts_for_check = pd.Timestamp(self.datetime)
                        if getattr(selected_ts, "tz", None) is not None:
                            sim_ts_for_check = safe_tz_localize(sim_ts_for_check, selected_ts.tz)
                        elif sim_ts_for_check.tz is not None:
                            sim_ts_for_check = sim_ts_for_check.tz_localize(None)
                        reason = (
                            f"selected bar {selected_ts} is "
                            f"{abs(selected_ts - sim_ts_for_check)} away from sim dt {sim_ts_for_check}"
                        )
                        if self._defer_market_order_with_unavailable_execution_data(
                            order,
                            reason,
                            strategy=strategy,
                        ):
                            continue
                        log_fn = logger.error if self.is_market_open() else logger.debug
                        log_fn(
                            "[FILL][REJECT] Selected bar %s is %s away from sim dt %s for %s; "
                            "refusing to fabricate fill (order=%s).",
                            selected_ts,
                            abs(selected_ts - sim_ts_for_check),
                            sim_ts_for_check,
                            getattr(order.asset, "symbol", order.asset),
                            getattr(order, "identifier", getattr(order, "id", "<unknown>")),
                        )
                        continue
                # Check if we got any ohlc data
                elif ohlc is None or ohlc.empty:
                    # SmartLimit should attempt quote-based fills regardless of asset type or data source.
                    if str(order.order_type) == str(Order.OrderType.SMART_LIMIT):
                        smart_price, smart_timed_out = self._smart_limit_backtest_price(
                            order, strategy, None, None, None
                        )
                        if smart_timed_out:
                            self.cancel_order(order)
                            continue

                        # Package SMART_LIMIT orders (multileg parents) must never fill on their own.
                        # When OHLC is missing (common for placeholder multileg assets), use quotes to
                        # fill the child legs atomically and then mark the parent filled for logging.
                        if (
                            order.order_class is Order.OrderClass.MULTILEG
                            and order.child_orders
                            and getattr(order, "smart_limit", None) is not None
                        ):
                            if smart_price is None or self._is_invalid_price(smart_price):
                                # If we can't compute a net quote (and the parent asset has no OHLC),
                                # downgrade to a market-style fill for each leg instead of silently
                                # timing out and canceling the entire combo.
                                filled = self._fill_multileg_children_at_market_open(order, strategy)
                                if filled:
                                    parent_qty, parent_price = self._multileg_fill_summary(order.child_orders)
                                    parent_multiplier = getattr(getattr(order, "asset", None), "multiplier", 1) or 1

                                    if audit_enabled:
                                        legs = []
                                        for leg in order.child_orders:
                                            legs.append(
                                                {
                                                    "identifier": getattr(leg, "identifier", None),
                                                    "symbol": getattr(getattr(leg, "asset", None), "symbol", None),
                                                    "asset_type": getattr(getattr(leg, "asset", None), "asset_type", None),
                                                    "right": getattr(getattr(leg, "asset", None), "right", None),
                                                    "strike": getattr(getattr(leg, "asset", None), "strike", None),
                                                    "expiration": getattr(getattr(leg, "asset", None), "expiration", None),
                                                    "side": getattr(leg, "side", None),
                                                    "quantity": float(getattr(leg, "quantity", 0) or 0),
                                                    "fill_price": leg.get_fill_price(),
                                                }
                                            )
                                        self._audit_merge(
                                            order,
                                            {
                                                "fill.model": "smart_limit_parent",
                                                "fill.price": float(parent_price),
                                                "multileg.legs": legs,
                                                "multileg.note": "OHLC missing; legs filled at market open fallback",
                                            },
                                            overwrite=True,
                                        )

                                    self.stream.dispatch(
                                        self.FILLED_ORDER,
                                        wait_until_complete=True,
                                        order=order,
                                        price=parent_price,
                                        filled_quantity=parent_qty,
                                        multiplier=parent_multiplier,
                                    )
                                continue

                            filled = self._fill_multileg_smart_limit_children(order, strategy, float(smart_price))
                            if not filled:
                                filled = self._fill_multileg_children_at_market_open(order, strategy)

                            if filled:
                                parent_qty, parent_price = self._multileg_fill_summary(order.child_orders)
                                parent_multiplier = getattr(getattr(order, "asset", None), "multiplier", 1) or 1

                                if audit_enabled:
                                    legs = []
                                    for leg in order.child_orders:
                                        legs.append(
                                            {
                                                "identifier": getattr(leg, "identifier", None),
                                                "symbol": getattr(getattr(leg, "asset", None), "symbol", None),
                                                "asset_type": getattr(getattr(leg, "asset", None), "asset_type", None),
                                                "right": getattr(getattr(leg, "asset", None), "right", None),
                                                "strike": getattr(getattr(leg, "asset", None), "strike", None),
                                                "expiration": getattr(getattr(leg, "asset", None), "expiration", None),
                                                "side": getattr(leg, "side", None),
                                                "quantity": float(getattr(leg, "quantity", 0) or 0),
                                                "fill_price": leg.get_fill_price(),
                                            }
                                        )
                                    self._audit_merge(
                                        order,
                                        {
                                            "fill.model": "smart_limit_parent",
                                            "fill.price": float(parent_price),
                                            "multileg.legs": legs,
                                        },
                                        overwrite=True,
                                    )

                                self.stream.dispatch(
                                    self.FILLED_ORDER,
                                    wait_until_complete=True,
                                    order=order,
                                    price=parent_price,
                                    filled_quantity=parent_qty,
                                    multiplier=parent_multiplier,
                                )
                            continue

                        if smart_price is not None and not self._is_invalid_price(smart_price):
                            if not self._allow_deferred_perpetual_fill(
                                strategy, order, fill_price=smart_price, bar_open=None, filled_at_open=False
                            ):
                                continue
                            self._execute_filled_order(
                                order=order,
                                price=smart_price,
                                filled_quantity=filled_quantity,
                                strategy=strategy,
                            )
                        # Keep the order open and retry on the next bar if no fill.
                        continue

                    # OHLC can be sparse/empty even when quotes exist. Attempt a quote-based fill
                    # before canceling so orders can still execute when bid/ask is actionable.
                    quote_fill_price = None
                    if not uses_native_day_fill_timestep and order_tif not in {"cls", "opg"}:
                        quote_fill_price = self._try_fill_with_quote(order, strategy, None, None, None)
                    if quote_fill_price is not None:
                        if not self._allow_deferred_perpetual_fill(
                            strategy, order, fill_price=quote_fill_price, bar_open=None, filled_at_open=False
                        ):
                            continue
                        self._execute_filled_order(
                            order=order,
                            price=quote_fill_price,
                            filled_quantity=filled_quantity,
                            strategy=strategy,
                        )
                        continue

                    self._handle_unavailable_execution_data(
                        order,
                        f"no pandas bars for {getattr(order.asset, 'symbol', order.asset)} at {self.datetime}",
                        strategy=strategy,
                    )
                    continue

                else:
                    df_original = ohlc.df

                    # Handle both pandas and polars DataFrames
                    if hasattr(df_original, 'with_columns'):  # Polars DataFrame
                        import polars as pl
                        # Find datetime column
                        dt_col = None
                        for col in df_original.columns:
                            if df_original[col].dtype in [pl.Datetime, pl.Date]:
                                dt_col = col
                                break
                        if dt_col is None:
                            dt_col = 'datetime'  # fallback

                        df = df_original.filter(pl.col(dt_col) >= self.datetime)

                        # If the dataframe is empty, get the last row
                        if len(df) == 0:
                            df = df_original.tail(1)

                        # Get values
                        dt = df[dt_col][0]
                        open = df["open"][0]
                        high = df["high"][0]
                        low = df["low"][0]
                        close = df["close"][0]
                        volume = df["volume"][0]
                    else:  # Pandas DataFrame
                        # Avoid same-bar lookahead for IBKR futures: bars are commonly timestamped at
                        # the bar start. When an order is submitted at `self.datetime` (end of bar),
                        # it should execute no earlier than the *next* bar. However, orders that were
                        # already working before `self.datetime` must still be evaluated on the
                        # current bar, even when the next bar is a large session gap (daily
                        # maintenance break / weekend reopen).
                        should_use_next_bar = (
                            data_source_name in {"INTERACTIVEBROKERSREST"}
                            and self._normalize_asset_type(getattr(order.asset, "asset_type", "")) in {"future", "cont_future"}
                            and str(getattr(self.data_source, "_timestep", "minute")) != "day"
                        )
                        selected_row_frame = None
                        selected_row_pos = None
                        used_past_fallback = False
                        if should_use_next_bar:
                            # IMPORTANT (no synthetic bars / no fills in gaps):
                            # IBKR historical bars can include real gaps (maintenance windows,
                            # holiday early closes, weekend). If the backtest clock lands on a
                            # timestamp with no bar, no fill is possible.
                            #
                            # We intentionally avoid the legacy "jump to next bar while keeping the
                            # older timestamp" behavior. Orders remain working and become eligible to
                            # fill once the clock reaches a bar timestamp.
                            #
                            # See: docs/BACKTESTING_SESSION_GAPS_AND_DATA_GAPS.md
                            now_ts = pd.Timestamp(self.datetime)
                            try:
                                if getattr(df_original.index, "tz", None) is not None:
                                    now_ts = safe_tz_localize(now_ts, df_original.index.tz)
                            except Exception:
                                pass

                            if now_ts not in df_original.index:
                                continue
                            df = df_original[df_original.index >= now_ts]
                        else:
                            # FABRICATION GUARD (2026-04-15 incident fix):
                            # The previous logic (`df_original[>= self.datetime]` then
                            # `iloc[-1:]` fallback) can silently fabricate fills by picking
                            # a bar that is far in the future when `df_original` contains
                            # rows well beyond `self.datetime`. Observed symptom: Alpha Picks
                            # stock fills frozen at the *open of 2026-04-10* for every fill
                            # across 2022-2024 because that row was the penultimate bar in
                            # `df_original` and the forward filter caught it.
                            #
                            # Correct semantics for a daily-cadence market fill:
                            # 1) Prefer a bar within a narrow future window (same session or
                            #    the next session) so we still price forward when the current
                            #    bar is available.
                            # 2) Otherwise fall back to the most recent bar AT OR BEFORE
                            #    `self.datetime` — never to an arbitrary future bar.
                            # 3) If nothing is within a reasonable window of `self.datetime`,
                            #    refuse to fill (skip the order) rather than inventing a price.
                            sim_ts = pd.Timestamp(self.datetime)
                            # Normalize timezone safely across DST fall-back/spring-forward transitions.
                            try:
                                if getattr(df_original.index, "tz", None) is not None:
                                    sim_ts = safe_tz_localize(sim_ts, df_original.index.tz)
                            except Exception:
                                pass

                            if str(timestep) == "day":
                                future_window = timedelta(days=2)
                            elif str(timestep) == "hour":
                                future_window = timedelta(hours=2)
                            else:
                                future_window = timedelta(minutes=5)

                            df_idx = df_original.index
                            ns_idx = None
                            if (
                                isinstance(df_idx, pd.DatetimeIndex)
                                and len(df_idx) > 0
                                and df_idx.is_monotonic_increasing
                                and (df_idx.tz is not None) == (sim_ts.tzinfo is not None)
                            ):
                                try:
                                    ns_idx = df_idx.as_unit("ns")
                                except (AttributeError, TypeError):
                                    ns_idx = df_idx
                                except Exception:
                                    ns_idx = None
                            if ns_idx is not None:
                                idx_ns = ns_idx.asi8
                                sim_ns = int(sim_ts.value)
                                max_ns = sim_ns + int(future_window.total_seconds() * 1_000_000_000)
                                start_pos = int(np.searchsorted(idx_ns, sim_ns, side="left"))
                                if start_pos < len(idx_ns) and int(idx_ns[start_pos]) <= max_ns:
                                    selected_row_frame = df_original
                                    selected_row_pos = start_pos
                                    used_past_fallback = False
                                else:
                                    past_pos = int(np.searchsorted(idx_ns, sim_ns, side="right")) - 1
                                    if past_pos < 0:
                                        if strategy is not None:
                                            display_symbol = getattr(order.asset, "symbol", order.asset)
                                            order_identifier = getattr(order, "identifier", None)
                                            if order_identifier is None:
                                                order_identifier = getattr(order, "id", "<unknown>")
                                            strategy.log_message(
                                                f"[DIAG] No bar near {self.datetime} for {display_symbol}; "
                                                f"refusing to fabricate fill for {order.order_type} id={order_identifier}",
                                                color="yellow",
                                            )
                                        continue
                                    selected_row_frame = df_original
                                    selected_row_pos = past_pos
                                    used_past_fallback = True
                            else:
                                future_bars = df_original[
                                    (df_idx >= sim_ts)
                                    & (df_idx <= sim_ts + future_window)
                                ]
                                if len(future_bars) > 0:
                                    df = future_bars.iloc[:1]
                                    used_past_fallback = False
                                else:
                                    past_bars = df_original[df_idx <= sim_ts]
                                    if len(past_bars) == 0:
                                        # No bar at or before sim time AND no bar in the future
                                        # window. Refuse to fabricate a fill. Skip this order this
                                        # iteration; it will retry next bar.
                                        if strategy is not None:
                                            display_symbol = getattr(order.asset, "symbol", order.asset)
                                            order_identifier = getattr(order, "identifier", None)
                                            if order_identifier is None:
                                                order_identifier = getattr(order, "id", "<unknown>")
                                            strategy.log_message(
                                                f"[DIAG] No bar near {self.datetime} for {display_symbol}; "
                                                f"refusing to fabricate fill for {order.order_type} id={order_identifier}",
                                                color="yellow",
                                            )
                                        continue
                                    df = past_bars.iloc[-1:]
                                    used_past_fallback = True

                        if selected_row_frame is not None:
                            row_frame = selected_row_frame
                            row_pos = selected_row_pos
                        else:
                            if len(df) == 0:
                                self._handle_unavailable_execution_data(
                                    order,
                                    f"selected {timestep} execution frame is empty at {self.datetime}",
                                    strategy=strategy,
                                )
                                continue
                            row_frame = df
                            row_pos = 0

                        dt = row_frame.index[row_pos]
                        if "bar_is_observed" in row_frame.columns and not bool(row_frame["bar_is_observed"].iat[row_pos]):
                            self._handle_unavailable_execution_data(
                                order, "selected execution row is calendar padding, not an observed bar", strategy=strategy
                            )
                            continue
                        if str(timestep) != "day":
                            try:
                                bar_cmp_ts = pd.Timestamp(dt)
                                sim_cmp_ts = pd.Timestamp(self.datetime)
                                if bar_cmp_ts.tzinfo is not None and sim_cmp_ts.tzinfo is None:
                                    sim_cmp_ts = safe_tz_localize(sim_cmp_ts, bar_cmp_ts.tzinfo)
                                elif bar_cmp_ts.tzinfo is None and sim_cmp_ts.tzinfo is not None:
                                    bar_cmp_ts = safe_tz_localize(bar_cmp_ts, sim_cmp_ts.tzinfo)
                                if bar_cmp_ts != sim_cmp_ts and self._requires_exact_intraday_bar_match(
                                    order,
                                    _dobj,
                                    bar_ns=int(bar_cmp_ts.value),
                                    timestep=str(timestep),
                                ):
                                    self._handle_unavailable_execution_data(
                                        order,
                                        f"selected intraday bar {dt} does not match current sim dt {self.datetime}",
                                        strategy=strategy,
                                    )
                                    continue
                                if bar_cmp_ts < sim_cmp_ts and self._bar_is_forming_at_now(
                                    order.asset, order.quote, dt, dobj=_dobj, timestep=str(timestep)
                                ):
                                    self._handle_unavailable_execution_data(
                                        order,
                                        f"selected forming intraday bar {dt} opened before current sim dt {self.datetime}",
                                        strategy=strategy,
                                    )
                                    continue
                            except Exception:
                                pass
                        if used_past_fallback:
                            # Telemetry-only counter for past-bar execution fallbacks (no behavior change):
                            # tracks how often orders rely on the pre-4.6.107 past-bar fallback path.
                            count = int(getattr(self, "_past_bar_fallback_count", 0)) + 1
                            self._past_bar_fallback_count = count
                            if count == 1 and strategy is not None:
                                try:
                                    strategy.log_message(
                                        f"[FILL_DIAG] Past-bar execution fallback triggered "
                                        f"(symbol={getattr(order.asset, 'symbol', order.asset)}, "
                                        f"clock={self.datetime}, fallback_bar={dt}); "
                                        f"recorded for diagnostics without changing fill rules.",
                                        color="yellow",
                                    )
                                except Exception:
                                    pass
                        if self._requires_current_execution_bar(order, str(timestep), data_source_name):
                            if not self._execution_bar_matches_datetime(dt, self.datetime, str(timestep)):
                                if self._defer_market_order_with_unavailable_execution_data(
                                    order,
                                    f"selected {timestep} bar {dt} does not match current sim dt {self.datetime}",
                                    strategy=strategy,
                                ):
                                    continue
                                logger.warning(
                                    "[FILL][REJECT] Selected %s bar %s does not match current sim dt %s for %s; "
                                    "leaving non-market order open instead of using stale/as-of data (order=%s).",
                                    timestep,
                                    dt,
                                    self.datetime,
                                    getattr(order.asset, "symbol", order.asset),
                                    getattr(order, "identifier", getattr(order, "id", "<unknown>")),
                                )
                                continue
                        # FABRICATION GUARD (2026-04-15 incident fix): never price a fill
                        # from a bar that is more than `max_fill_distance_days` away from the
                        # simulated clock. This catches the flat-price class of bugs where
                        # upstream returns a frame whose rows are far in the future relative
                        # to `self.datetime`.
                        try:
                            selected_ts = pd.Timestamp(dt)
                            sim_ts_for_check = pd.Timestamp(self.datetime)
                            if getattr(selected_ts, "tz", None) is not None:
                                sim_ts_for_check = safe_tz_localize(sim_ts_for_check, selected_ts.tz)
                            elif sim_ts_for_check.tz is not None:
                                sim_ts_for_check = sim_ts_for_check.tz_localize(None)
                            max_fill_distance = timedelta(days=7) if str(timestep) == "day" else timedelta(days=1)
                            if abs(selected_ts - sim_ts_for_check) > max_fill_distance:
                                reason = (
                                    f"selected bar {selected_ts} is "
                                    f"{abs(selected_ts - sim_ts_for_check)} away from sim dt {sim_ts_for_check}"
                                )
                                if self._defer_market_order_with_unavailable_execution_data(
                                    order,
                                    reason,
                                    strategy=strategy,
                                ):
                                    continue
                                log_fn = logger.error if self.is_market_open() else logger.debug
                                log_fn(
                                    "[FILL][REJECT] Selected bar %s is %s away from sim dt %s for %s; "
                                    "refusing to fabricate fill (order=%s).",
                                    selected_ts,
                                    abs(selected_ts - sim_ts_for_check),
                                    sim_ts_for_check,
                                    getattr(order.asset, "symbol", order.asset),
                                    getattr(order, "identifier", getattr(order, "id", "<unknown>")),
                                )
                                continue
                        except Exception as _distance_err:  # noqa: F841
                            pass
                        # PERF: read OHLCV scalars via cached column numpy arrays for multi-row
                        # shared frames, or direct single-row manager extraction for 1-row frames
                        # (avoiding 5 DataFrame.__getitem__ + Series.iloc[0] calls per order).
                        n_rows = len(row_frame)
                        if n_rows > 4:
                            ohlc_cache = getattr(self, "_exec_ohlcv_cache", None)
                            if ohlc_cache is None:
                                ohlc_cache = {}
                                self._exec_ohlcv_cache = ohlc_cache
                            frame_id = id(row_frame)
                            cached_cols = ohlc_cache.get(frame_id)
                            if cached_cols is not None and cached_cols[0] is row_frame and cached_cols[1] == n_rows:
                                open_arr, high_arr, low_arr, close_arr, vol_arr = cached_cols[2]
                                open = open_arr[row_pos]
                                high = high_arr[row_pos]
                                low = low_arr[row_pos]
                                close = close_arr[row_pos]
                                volume = vol_arr[row_pos]
                            else:
                                try:
                                    arrays_tuple = (
                                        row_frame["open"].to_numpy(),
                                        row_frame["high"].to_numpy(),
                                        row_frame["low"].to_numpy(),
                                        row_frame["close"].to_numpy(),
                                        row_frame["volume"].to_numpy(),
                                    )
                                    if len(ohlc_cache) > 512:
                                        ohlc_cache.clear()
                                    ohlc_cache[frame_id] = (row_frame, n_rows, arrays_tuple)
                                    open = arrays_tuple[0][row_pos]
                                    high = arrays_tuple[1][row_pos]
                                    low = arrays_tuple[2][row_pos]
                                    close = arrays_tuple[3][row_pos]
                                    volume = arrays_tuple[4][row_pos]
                                except Exception:
                                    open = row_frame["open"].iat[row_pos]
                                    high = row_frame["high"].iat[row_pos]
                                    low = row_frame["low"].iat[row_pos]
                                    close = row_frame["close"].iat[row_pos]
                                    volume = row_frame["volume"].iat[row_pos]
                        else:
                            cols_idx = row_frame.columns
                            try:
                                o_loc = cols_idx.get_loc("open")
                                h_loc = cols_idx.get_loc("high")
                                l_loc = cols_idx.get_loc("low")
                                c_loc = cols_idx.get_loc("close")
                                v_loc = cols_idx.get_loc("volume")
                                open = row_frame.iat[row_pos, o_loc]
                                high = row_frame.iat[row_pos, h_loc]
                                low = row_frame.iat[row_pos, l_loc]
                                close = row_frame.iat[row_pos, c_loc]
                                volume = row_frame.iat[row_pos, v_loc]
                            except Exception:
                                open = row_frame["open"].iat[row_pos]
                                high = row_frame["high"].iat[row_pos]
                                low = row_frame["low"].iat[row_pos]
                                close = row_frame["close"].iat[row_pos]
                                volume = row_frame["volume"].iat[row_pos]

            #############################
            # Determine transaction price.
            #############################
            # Never execute on a forming intraday bar whose `open` was fabricated from its future
            # `close` during repair.
            if str(order_fill_timestep) != "day" and self._is_forming_open_fabricated(
                asset,
                order.quote,
                dt,
                dobj=_dobj,
                timestep=order_fill_timestep,
            ):
                open = None

            _intraday_forming_range = False
            _intraday_forming_is_known = False
            _forming_dobj = None
            _forming_bar_ns = None
            if str(order_fill_timestep) != "day" and order.order_type in (
                Order.OrderType.LIMIT,
                Order.OrderType.STOP,
                Order.OrderType.STOP_LIMIT,
                Order.OrderType.TRAIL,
            ):
                _intraday_forming_range, _intraday_forming_is_known, _forming_dobj, _forming_bar_ns = (
                    self._intraday_range_is_forming(
                        order,
                        strategy,
                        dt,
                        dobj=_dobj,
                        timestep=order_fill_timestep,
                    )
                )
                if _intraday_forming_range:
                    if order.order_type != Order.OrderType.TRAIL or _intraday_forming_is_known:
                        high = low = open

            simple_side = "buy" if order.is_buy_order() else "sell"
            if order.order_type == Order.OrderType.MARKET:
                price, defer_auction = self._resolve_market_order_auction_fill(
                    order,
                    open_price=open,
                    close_price=close,
                    bar_dt=dt,
                    fill_timestep=str(order_fill_timestep),
                )
                if defer_auction:
                    continue
                if price is not None and self._is_invalid_price(price):
                    price = None

            elif order.order_type == Order.OrderType.LIMIT:
                if str(order_fill_timestep) == "day" and self._normalize_asset_type(
                    getattr(order.asset, "asset_type", "")
                ) in {"stock", "equity"}:
                    state = self._daily_stock_execution_state(order, dt)
                    if state == "unavailable":
                        continue
                    # A daily bar supplies its open during the session, not a
                    # future high/low touch. Full-range execution is a close-time
                    # OHLC convention when no finer observations are loaded.
                    if state != "closed":
                        high = low = open
                price = self.limit_order(order.limit_price, simple_side, open, high, low)
                # A target touched inside the bar yields to a stop sibling the same bar
                # also reaches: high/low do not say which came first, so assume the stop.
                if (
                    price is not None
                    and not self._limit_fills_at_open(order, open)
                    and self._linked_exit_fill_price(order, open, high, low, want_limit=False) is not None
                ):
                    price = None

            elif order.order_type == Order.OrderType.STOP:
                price = self.stop_order(order.stop_price, simple_side, open, high, low)
                if price is not None and self._linked_exit_fill_price(order, open, high, low, want_limit=True, at_open_only=True) is not None:
                    # The bar opened beyond the target sibling: the open trades first.
                    price = None

            elif order.order_type == Order.OrderType.STOP_LIMIT:
                if not order.price_triggered:
                    price = self.stop_order(order.stop_price, simple_side, open, high, low)
                    if price is not None and self._linked_exit_fill_price(
                        order, open, high, low, want_limit=True, at_open_only=True
                    ) is not None:
                        price = None
                    elif price is not None:
                        price = self.limit_order(order.limit_price, simple_side, price, high, low)
                        order.price_triggered = True
                elif order.price_triggered:
                    price = self.limit_order(order.limit_price, simple_side, open, high, low)

            elif str(order.order_type) == str(Order.OrderType.SMART_LIMIT):
                price, cancel_order = self._smart_limit_backtest_price(order, strategy, open, high, low)
                if cancel_order:
                    self.cancel_order(order)
                    continue

                # Package SMART_LIMIT orders (multileg parent) are *scheduling containers*.
                #
                # They must never fill on their own because that produces misleading trade logs
                # (parent filled, legs not filled) and prevents the strategy from seeing the
                # actual leg fills in `on_filled_order()`.
                if (
                    order.order_class is Order.OrderClass.MULTILEG
                    and order.child_orders
                    and getattr(order, "smart_limit", None) is not None
                ):
                    if price is None or self._is_invalid_price(price):
                        # Not executable yet; keep waiting.
                        continue

                    fill_method = "smart_limit_quotes"
                    filled = self._fill_multileg_smart_limit_children(order, strategy, float(price))
                    if not filled:
                        # Quotes missing (or invalid). SMART_LIMIT should downgrade to a market-style
                        # fill. For multileg orders that means filling each leg from its own OHLC open.
                        fill_method = "market_open_fallback"
                        filled = self._fill_multileg_children_at_market_open(order, strategy)

                    if filled:
                        parent_qty, parent_price = self._multileg_fill_summary(order.child_orders)
                        parent_multiplier = getattr(getattr(order, "asset", None), "multiplier", 1) or 1

                        if audit_enabled:
                            legs = []
                            for leg in order.child_orders:
                                legs.append(
                                    {
                                        "identifier": getattr(leg, "identifier", None),
                                        "symbol": getattr(getattr(leg, "asset", None), "symbol", None),
                                        "asset_type": getattr(getattr(leg, "asset", None), "asset_type", None),
                                        "right": getattr(getattr(leg, "asset", None), "right", None),
                                        "strike": getattr(getattr(leg, "asset", None), "strike", None),
                                        "expiration": getattr(getattr(leg, "asset", None), "expiration", None),
                                        "side": getattr(leg, "side", None),
                                        "quantity": float(getattr(leg, "quantity", 0) or 0),
                                        "fill_price": leg.get_fill_price(),
                                    }
                                )
                            self._audit_merge(
                                order,
                                {
                                    "fill.model": "smart_limit_parent",
                                    "fill.price": float(parent_price),
                                    "multileg.fill_method": fill_method,
                                    "multileg.legs": legs,
                                },
                                overwrite=True,
                            )

                        self.stream.dispatch(
                            self.FILLED_ORDER,
                            wait_until_complete=True,
                            order=order,
                            price=parent_price,
                            filled_quantity=parent_qty,
                            multiplier=parent_multiplier,
                        )

                    # Always continue: either legs were filled (and we dispatched a parent fill for logging),
                    # or we could not fill and need to retry later. Never fill the parent directly.
                    continue

            elif order.order_type == Order.OrderType.TRAIL:
                current_trail_stop_price = order.get_current_trail_stop_price()
                if current_trail_stop_price:
                    # Check if we have hit the trail stop price for both sell/buy orders
                    price = self.stop_order(current_trail_stop_price, simple_side, open, high, low)
                    if price is not None and self._linked_exit_fill_price(
                        order, open, high, low, want_limit=True, at_open_only=True
                    ) is not None:
                        price = None

                # Update the stop price if the price has moved
                if order.is_sell_order():
                    if high is not None and not self._is_invalid_price(high):
                        order.update_trail_stop_price(high)
                elif order.is_buy_order():
                    if low is not None and not self._is_invalid_price(low):
                        order.update_trail_stop_price(low)

            else:
                raise ValueError(f"Order type {order.order_type} is not implemented for backtesting.")

            if (
                price is None
                and _intraday_forming_range
                and _forming_dobj is not None
                and _forming_bar_ns is not None
                and (order.order_type != Order.OrderType.TRAIL or _intraday_forming_is_known)
            ):
                order._deferred_forming_bar = (_forming_dobj, _forming_bar_ns)

            #############################
            # Fill the order.
            #############################

            if (price is None or self._is_invalid_price(price)) and self._should_attempt_quote_fallback(order, open, high, low):
                price = self._try_fill_with_quote(order, strategy, open, high, low)

            # If the price is set, then the order has been filled
            if price is not None:
                filled_at_open = (
                    order.order_type == Order.OrderType.LIMIT
                    and self._limit_fills_at_open(order, open)
                )
                if not self._allow_deferred_perpetual_fill(
                    strategy,
                    order,
                    fill_price=price,
                    bar_open=open,
                    filled_at_open=filled_at_open,
                ):
                    continue
                if audit_enabled:
                    bar_dt = None
                    try:
                        bar_dt = dt.isoformat()  # type: ignore[union-attr]
                    except Exception:
                        bar_dt = dt

                    self._audit_merge(
                        order,
                        {
                            "fill.model": "ohlc",
                            "fill.order_type": str(getattr(order, "order_type", None)),
                            "fill.price": float(price),
                            "bar.datetime": bar_dt,
                            "bar.open": self._coerce_price(open),
                            "bar.high": self._coerce_price(high),
                            "bar.low": self._coerce_price(low),
                            "bar.close": self._coerce_price(close),
                            "bar.volume": self._coerce_price(volume),
                            "order.limit_price": self._coerce_price(getattr(order, "limit_price", None)),
                            "order.stop_price": self._coerce_price(getattr(order, "stop_price", None)),
                            "data_source": getattr(getattr(self, "data_source", None), "SOURCE", None),
                            "timestep": getattr(getattr(self, "data_source", None), "_timestep", None),
                        },
                        overwrite=False,
                    )
                    self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)

                self._execute_filled_order(
                    order=order,
                    price=price,
                    filled_quantity=filled_quantity,
                    strategy=strategy,
                )
            else:
                if self._cancel_unfilled_immediate_time_in_force(
                    order,
                    f"{order.order_type} did not execute on current bar at {self.datetime}",
                    strategy=strategy,
                ):
                    continue
                if strategy is not None and _debug_enabled:
                    display_symbol = getattr(order.asset, "symbol", order.asset)
                    order_identifier = getattr(order, "identifier", None)
                    if order_identifier is None:
                        order_identifier = getattr(order, "id", "<unknown>")
                    detail = (
                        f"limit={order.limit_price}, high={high}, low={low}"
                        if order.order_type == Order.OrderType.LIMIT
                        else f"type={order.order_type}, high={high}, low={low}, stop={getattr(order, 'stop_price', None)}"
                    )
                    self.logger.debug(
                        f"[DIAG] Order remained open for {display_symbol} ({detail}) "
                        f"id={order_identifier} at {self.datetime}"
                    )
                continue

    def _coerce_price(self, value):
        """Convert numeric inputs to float when possible for safe comparisons."""
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return value

    def _is_invalid_price(self, value):
        """Determine whether a price is unusable (None, NaN, or non-positive)."""
        if value is None:
            return True

        # PERF: Fast paths for common numeric primitives. This function is called extremely
        # frequently during order fill evaluation; avoid `pd.isna()` and `float()` conversions
        # in the hot path.
        if isinstance(value, float):
            return math.isnan(value) or value <= 0
        if isinstance(value, int):
            return value <= 0
        if isinstance(value, np.floating):
            return bool(np.isnan(value)) or value <= 0
        if isinstance(value, np.integer):
            return int(value) <= 0

        if isinstance(value, Decimal):
            try:
                numeric_value = float(value)
            except (ValueError, TypeError):
                return True
            return math.isnan(numeric_value) or numeric_value <= 0

        try:
            if pd.isna(value):
                return True
        except Exception:
            pass

        try:
            numeric_value = float(value)
        except (TypeError, ValueError):
            return False
        return numeric_value <= 0

    def _bar_has_missing_prices(self, *values) -> bool:
        return any(self._is_invalid_price(val) for val in values)

    def _coerce_timestamps_for_execution_check(self, bar_dt, sim_dt) -> tuple[Optional[pd.Timestamp], Optional[pd.Timestamp]]:
        if type(bar_dt) is pd.Timestamp and type(sim_dt) is pd.Timestamp:
            if bar_dt is pd.NaT or sim_dt is pd.NaT:
                return None, None
            if bar_dt.tzinfo == sim_dt.tzinfo:
                return bar_dt, sim_dt
            bar_ts, sim_ts = bar_dt, sim_dt
        else:
            try:
                bar_ts = bar_dt if type(bar_dt) is pd.Timestamp else pd.Timestamp(bar_dt)
                sim_ts = sim_dt if type(sim_dt) is pd.Timestamp else pd.Timestamp(sim_dt)
            except Exception:
                return None, None

            if bar_ts is pd.NaT or sim_ts is pd.NaT or pd.isna(bar_ts) or pd.isna(sim_ts):
                return None, None

        try:
            if bar_ts.tzinfo is not None and sim_ts.tzinfo is not None:
                bar_ts = bar_ts.tz_convert(sim_ts.tzinfo)
            elif bar_ts.tzinfo is not None and sim_ts.tzinfo is None:
                bar_ts = bar_ts.tz_localize(None)
            elif bar_ts.tzinfo is None and sim_ts.tzinfo is not None:
                bar_ts = safe_tz_localize(bar_ts, sim_ts.tzinfo)
        except Exception:
            try:
                bar_ts = bar_ts.tz_localize(None) if bar_ts.tzinfo is not None else bar_ts
                sim_ts = sim_ts.tz_localize(None) if sim_ts.tzinfo is not None else sim_ts
            except Exception:
                return None, None

        return bar_ts, sim_ts

    def _execution_bar_matches_datetime(self, bar_dt, sim_dt, timestep) -> bool:
        """Return True only when an execution bar belongs to the current sim bucket."""
        bar_ts, sim_ts = self._coerce_timestamps_for_execution_check(bar_dt, sim_dt)
        if bar_ts is None or sim_ts is None:
            return False

        try:
            quantity, unit = parse_timestep_qty_and_unit(timestep)
            quantity = max(1, int(quantity or 1))
        except Exception:
            quantity = 1
            unit = str(timestep or "").strip().lower()

        unit = str(unit or "").strip().lower()
        if unit == "day":
            return bar_ts.date() == sim_ts.date()
        if unit == "hour":
            freq = f"{quantity}h"
            return safe_tz_floor(bar_ts, freq) == safe_tz_floor(sim_ts, freq)
        if unit == "minute":
            if quantity == 1 and bar_ts.tzinfo is not None and sim_ts.tzinfo is not None:
                return (bar_ts.value // 60_000_000_000) == (sim_ts.value // 60_000_000_000)
            freq = f"{quantity}min"
            return safe_tz_floor(bar_ts, freq) == safe_tz_floor(sim_ts, freq)

        return bar_ts == sim_ts

    def _execution_timestep_for_data_obj(self, data_obj, fallback: Optional[str] = None) -> str:
        try:
            quantity = getattr(data_obj, "_native_timestep_quantity", None)
            unit = getattr(data_obj, "_native_timestep_unit", None)
            if quantity and unit:
                return f"{int(quantity)} {unit}"
        except Exception:
            pass
        return str(getattr(data_obj, "timestep", None) or fallback or "minute")

    def _requires_current_execution_bar(
        self,
        order: Optional[Order],
        timestep: Optional[str],
        data_source_name: Optional[str] = None,
    ) -> bool:
        # Alpaca option history is trade prints with no forward fill, for minute and day
        # bars alike. Fill only on a bar that printed in the current bucket; an older print
        # is a stale price, so the order keeps working until a real trade prints.
        source = getattr(self, "data_source", None)
        if self._is_option_asset(getattr(order, "asset", None) if order is not None else None) and (
            str(data_source_name or getattr(source, "SOURCE", "") or "").upper() == "ALPACA"
            or (source is not None and source.__class__.__name__ == "AlpacaBacktesting")
        ):
            return True
        try:
            _, unit = parse_timestep_qty_and_unit(timestep or getattr(getattr(self, "data_source", None), "_timestep", None))
        except Exception:
            unit = str(timestep or "").strip().lower()
        # Daily strategy cadence can use already loaded intraday stock bars for
        # market and limit execution. A missing current bar must not become a stale fill.
        if order is not None and order.order_type in (Order.OrderType.MARKET, Order.OrderType.LIMIT) and self._normalize_asset_type(
            getattr(order.asset, "asset_type", "")
        ) in {"stock", "equity"}:
            try:
                _, source_unit = parse_timestep_qty_and_unit(getattr(source, "_timestep", "minute"))
                if source_unit == "day":
                    return True
            except (TypeError, ValueError):
                pass

        if str(unit or "").strip().lower() == "day":
            return False

        source = getattr(self, "data_source", None)
        source_name = data_source_name or str(getattr(source, "SOURCE", "") or "").upper()
        source_class_name = source.__class__.__name__ if source is not None else ""
        if source_name in {"INTERACTIVEBROKERSREST", "CCXT"} or source_class_name in {
            "InteractiveBrokersRESTBacktesting",
            "CcxtBacktestingData",
        }:
            return True

        asset = getattr(order, "asset", None) if order is not None else None
        return self._resolve_provider_key_for_asset(asset) in {"ibkr", "ccxt"}

    def _defer_market_order_with_unavailable_execution_data(
        self,
        order: Optional[Order],
        reason: str,
        strategy=None,
    ) -> bool:
        """Leave market orders working when current execution data is unavailable."""
        if order is None:
            return False
        if order.order_type != Order.OrderType.MARKET:
            return False
        return self._handle_unavailable_execution_data(order, reason, strategy=strategy)

    def _resolve_market_order_auction_fill(
        self,
        order: Order,
        *,
        open_price: Any,
        close_price: Any,
        bar_dt: Any,
        fill_timestep: str,
    ) -> tuple[Any, bool]:
        """Resolve fill price for market orders, honoring live-parity ``cls`` (MOC) and ``opg`` (MOO).

        Returns ``(fill_price, should_defer)``. Standard TIFs (``day``, ``gtc``, ``ioc``, ``fok``)
        preserve the default ``open_price`` fill immediately.
        """
        tif = self._normalize_time_in_force(order)
        if tif not in {"cls", "opg"}:
            return open_price, False

        now = self._coerce_order_datetime(getattr(self, "datetime", None))
        bar_ts = self._coerce_order_datetime(bar_dt)
        created_at = self._coerce_order_datetime(getattr(order, "_date_created", None)) or now

        def _session_bounds_for_date(target_date):
            try:
                if not self._sessions_built:
                    self._build_daily_sessions()
                sessions = [s for s in self._daily_sessions.get(target_date, []) if s[1].date() == target_date]
                if sessions:
                    return min(s[0] for s in sessions), max(s[1] for s in sessions)
            except Exception:
                pass
            return None, None

        def _to_same_tz(ts, ref):
            if ts is None or ref is None:
                return ts
            try:
                if ref.tzinfo is not None:
                    return safe_tz_localize(ts, ref.tzinfo)
                if ref.tzinfo is None and ts.tzinfo is not None:
                    return ts.tz_localize(None)
            except Exception:
                pass
            return ts

        if tif == "cls":
            # Market-On-Close: fill at session close, never at an already-closed past bar.
            if now is not None and bar_ts is not None:
                bar_cmp = _to_same_tz(bar_ts, now)
                if bar_cmp is not None and bar_cmp.date() < now.date():
                    return None, True
            if fill_timestep == "day":
                return close_price, False
            bar_seconds = 3600.0 if "hour" in fill_timestep else 60.0
            try:
                time_to_close = self.get_time_to_close()
            except Exception:
                time_to_close = None
            if isinstance(time_to_close, (int, float)) and time_to_close > bar_seconds:
                return None, True
            return close_price, False

        # tif == "opg" (Market-On-Open): fill at the next session opening auction, never retroactively.
        if now is None:
            return open_price, False

        session_open, _ = _session_bounds_for_date(now.date())
        if created_at is not None:
            created_cmp = _to_same_tz(created_at, now)
        else:
            created_cmp = now

        if fill_timestep == "day":
            if bar_ts is not None:
                bar_cmp = _to_same_tz(bar_ts, now)
                if bar_cmp is not None and bar_cmp.date() < now.date():
                    return None, True
                if (
                    bar_cmp is not None
                    and created_cmp is not None
                    and bar_cmp.date() == created_cmp.date()
                    and session_open is not None
                ):
                    open_cmp = _to_same_tz(session_open, created_cmp)
                    if open_cmp is not None and created_cmp > open_cmp:
                        return None, True
            return open_price, False

        bar_seconds = 3600.0 if "hour" in fill_timestep else 60.0
        if session_open is not None:
            open_cmp = _to_same_tz(session_open, now)
            if open_cmp is not None:
                # If submitted strictly after today's open, wait until a later trading session's open.
                if (
                    created_cmp is not None
                    and created_cmp.date() == now.date()
                    and created_cmp > open_cmp
                ):
                    return None, True
                seconds_from_open = (now - open_cmp).total_seconds()
                if seconds_from_open < 0 or seconds_from_open >= bar_seconds:
                    return None, True
        return open_price, False

    def _normalize_time_in_force(self, order: Optional[Order]) -> str:
        value = getattr(order, "time_in_force", None) if order is not None else None
        return str(value or "day").strip().lower().replace("-", "_")

    def _coerce_order_datetime(self, value: Any) -> Optional[pd.Timestamp]:
        if value is None:
            return None
        try:
            ts = pd.Timestamp(value)
        except Exception:
            return None
        if pd.isna(ts):
            return None
        return ts

    def _timestamps_same_date(self, left: pd.Timestamp, right: pd.Timestamp) -> bool:
        try:
            if right.tzinfo is not None:
                left = safe_tz_localize(left, right.tzinfo)
            elif left.tzinfo is not None and right.tzinfo is None:
                left = left.tz_localize(None)
        except Exception:
            try:
                left = left.tz_localize(None) if left.tzinfo is not None else left
                right = right.tz_localize(None) if right.tzinfo is not None else right
            except Exception:
                pass
        return left.date() == right.date()

    def _order_uses_crypto_utc_day(self, order: Optional[Order]) -> bool:
        if order is None:
            return False
        for candidate in (getattr(order, "asset", None), getattr(order, "quote", None)):
            asset_type = self._normalize_asset_type(getattr(candidate, "asset_type", ""))
            if asset_type in {"crypto", "crypto_future"}:
                return True
        return False

    def _timestamps_same_order_date(self, left: pd.Timestamp, right: pd.Timestamp, order: Optional[Order]) -> bool:
        if not self._order_uses_crypto_utc_day(order):
            return self._timestamps_same_date(left, right)
        try:
            if left.tzinfo is None:
                left = left.tz_localize("UTC")
            else:
                left = left.tz_convert("UTC")
            if right.tzinfo is None:
                right = right.tz_localize("UTC")
            else:
                right = right.tz_convert("UTC")
        except Exception:
            pass
        return left.date() == right.date()

    def _order_time_in_force_elapsed(
        self,
        order: Optional[Order],
        *,
        include_session_close: bool = True,
    ) -> bool:
        """Return True when an active backtest order should no longer remain working."""
        if order is None:
            return False

        tif = self._normalize_time_in_force(order)
        try:
            now = self._coerce_order_datetime(self.datetime)
        except AttributeError:
            return False
        if now is None:
            return False

        if tif in {"gtd", "good_till_date", "good_til_date"}:
            good_till = self._coerce_order_datetime(getattr(order, "good_till_date", None))
            if good_till is None:
                return False
            if good_till.tzinfo is None and now.tzinfo is not None:
                good_till = safe_tz_localize(good_till, now.tzinfo)
            elif good_till.tzinfo is not None and now.tzinfo is None:
                good_till = good_till.tz_localize(None)
            return bool(now >= good_till)

        if tif in {"day", "good_for_day", "gfd"}:
            created_at = self._coerce_order_datetime(getattr(order, "_date_created", None)) or now
            if not self._timestamps_same_order_date(created_at, now, order):
                return True
            if not include_session_close:
                return False
            try:
                time_to_close = self.get_time_to_close()
            except Exception:
                time_to_close = None
            return bool(time_to_close == 0 or (isinstance(time_to_close, (int, float)) and time_to_close <= 0))

        if tif == "cls":
            created_at = self._coerce_order_datetime(getattr(order, "_date_created", None)) or now
            return not self._timestamps_same_order_date(created_at, now, order)

        return False

    def _cancel_order_if_time_in_force_elapsed(
        self,
        order: Optional[Order],
        strategy=None,
        *,
        include_session_close: bool = True,
    ) -> bool:
        if order is None or not self._order_time_in_force_elapsed(
            order,
            include_session_close=include_session_close,
        ):
            return False

        symbol = getattr(getattr(order, "asset", None), "symbol", getattr(order, "asset", "<unknown>"))
        identifier = getattr(order, "identifier", getattr(order, "id", "<unknown>"))
        reason = f"time_in_force={getattr(order, 'time_in_force', None)} elapsed"
        logger.warning(
            "[FILL][EXPIRE] Canceling unfilled order %s %s because %s at %s",
            symbol,
            identifier,
            reason,
            self.datetime,
        )
        if strategy is not None:
            try:
                strategy.log_message(
                    f"[FILL][EXPIRE] Order {identifier} for {symbol} expired: {reason}",
                    color="yellow",
                )
            except Exception:
                pass
        self.cancel_order(order)
        return True

    def _cancel_package_if_leg_time_in_force_elapsed(self, order: Optional[Order], strategy=None) -> bool:
        """An unfilled package leg that expires takes the whole package with it.

        Package legs (credit/debit/even or market multi-leg orders) fill together or not
        at all, so one leg reaching its time in force cancels the parent and every leg
        instead of leaving the other legs working on their own.
        """
        if order is None or not getattr(order, "_package_limit_managed_by_parent", False):
            return False
        if not order.parent_identifier:
            return False
        parent = self.get_tracked_order(order.parent_identifier, use_placeholders=True)
        if parent is None or not parent.is_active():
            return False
        if any(child.is_filled() for child in parent.child_orders or []):
            return False
        if not self._order_time_in_force_elapsed(order, include_session_close=False):
            return False
        symbol = getattr(getattr(parent, "asset", None), "symbol", "<unknown>")
        reason = (
            f"multi-leg package canceled as a whole: time_in_force={getattr(order, 'time_in_force', None)} "
            "elapsed before any bar had a usable price for every leg"
        )
        logger.warning("[FILL][EXPIRE] %s %s: %s at %s", symbol, parent.identifier, reason, self.datetime)
        if strategy is not None:
            try:
                strategy.log_message(f"[FILL][EXPIRE] Order {parent.identifier} for {symbol}: {reason}", color="yellow")
            except Exception:
                pass
        for target in [parent, *(parent.child_orders or [])]:
            try:
                target.error_message = reason
            except Exception:
                pass
        self.cancel_order(parent)
        return True

    def _cancel_order_if_hard_time_in_force_elapsed(self, order: Optional[Order], strategy=None) -> bool:
        """Cancel orders that must expire before any price lookup or fill attempt.

        Same-date DAY/GFD orders are allowed to evaluate the current bar, including a
        final session bar. Missing-data paths still cancel them at session close.
        """
        if order is None:
            return False
        raw_tif = getattr(order, "time_in_force", None)
        if raw_tif == "gtc" or raw_tif == "GTC":
            return False
        return self._cancel_order_if_time_in_force_elapsed(
            order,
            strategy=strategy,
            include_session_close=False,
        )

    def _handle_unavailable_execution_data(
        self,
        order: Optional[Order],
        reason: str,
        strategy=None,
    ) -> bool:
        """Handle no-current-price cases without fabricating fills from stale rows."""
        if order is None:
            return False
        try:
            if not order.is_active():
                return True
        except Exception:
            pass

        tif = self._normalize_time_in_force(order)
        if tif in {"ioc", "immediate_or_cancel", "fok", "fill_or_kill"}:
            symbol = getattr(getattr(order, "asset", None), "symbol", getattr(order, "asset", "<unknown>"))
            identifier = getattr(order, "identifier", getattr(order, "id", "<unknown>"))
            logger.warning(
                "[FILL][CANCEL] Current execution data unavailable for %s order %s %s; "
                "canceling immediate-time-in-force order. reason=%s",
                tif,
                symbol,
                identifier,
                reason,
            )
            if strategy is not None:
                try:
                    strategy.log_message(
                        f"[FILL][CANCEL] Order {identifier} for {symbol} canceled ({tif}): {reason}",
                        color="yellow",
                    )
                except Exception:
                    pass
            self.cancel_order(order)
            return True

        if self._cancel_order_if_time_in_force_elapsed(order, strategy=strategy):
            return True

        if self._cancel_order_on_expired_contract(order, reason, strategy=strategy):
            return True

        symbol = getattr(getattr(order, "asset", None), "symbol", getattr(order, "asset", "<unknown>"))
        identifier = getattr(order, "identifier", getattr(order, "id", "<unknown>"))
        logger.warning(
            "[FILL][PENDING] Current execution data unavailable for order %s %s; "
            "leaving order working until actionable data or order expiry. reason=%s",
            symbol,
            identifier,
            reason,
        )
        if strategy is not None:
            try:
                strategy.log_message(
                    f"[FILL][PENDING] Order {identifier} for {symbol} pending: {reason}",
                    color="yellow",
                )
            except Exception:
                pass
        return True

    def _cancel_order_on_expired_contract(self, order: Order, reason: str, strategy=None) -> bool:
        """Cancel a working order whose dated futures contract has expired.

        No bar can arrive for a contract after its last trading day, so the order could never
        fill; leaving it working kept it pending for the rest of the run.
        """
        asset = getattr(order, "asset", None)
        if self._normalize_asset_type(getattr(asset, "asset_type", "")) != "future":
            return False
        expiration = getattr(asset, "expiration", None)
        if expiration is None:
            return False
        if isinstance(expiration, datetime):
            expiration = expiration.date()
        now = self.datetime
        try:
            now = now.astimezone(LUMIBOT_DEFAULT_PYTZ)
        except Exception:
            pass
        if now.date() <= expiration:
            return False

        symbol = getattr(asset, "symbol", asset)
        identifier = getattr(order, "identifier", getattr(order, "id", "<unknown>"))
        message = (
            f"Order {identifier} for {symbol} canceled: contract {symbol} {expiration.isoformat()} "
            f"expired on {expiration.isoformat()} and has no bars after that ({reason})"
        )
        logger.warning("[FILL][CANCEL] %s", message)
        if strategy is not None:
            try:
                strategy.log_message(f"[FILL][CANCEL] {message}", color="yellow")
            except Exception:
                pass
        self.cancel_order(order)
        return True

    def _cancel_unfilled_immediate_time_in_force(
        self,
        order: Optional[Order],
        reason: str,
        strategy=None,
    ) -> bool:
        """Cancel IOC/FOK orders that reached a current quote/bar but did not execute."""
        if order is None:
            return False
        tif = self._normalize_time_in_force(order)
        if tif not in {"ioc", "immediate_or_cancel", "fok", "fill_or_kill"}:
            return False

        symbol = getattr(getattr(order, "asset", None), "symbol", getattr(order, "asset", "<unknown>"))
        identifier = getattr(order, "identifier", getattr(order, "id", "<unknown>"))
        logger.warning(
            "[FILL][CANCEL] Canceling unfilled %s order %s %s at %s. reason=%s",
            tif,
            symbol,
            identifier,
            self.datetime,
            reason,
        )
        if strategy is not None:
            try:
                strategy.log_message(
                    f"[FILL][CANCEL] Order {identifier} for {symbol} canceled ({tif}): {reason}",
                    color="yellow",
                )
            except Exception:
                pass
        self.cancel_order(order)
        return True

    def _quote_source_timestamp(self, quote) -> Optional[Any]:
        raw = getattr(quote, "raw_data", None)
        if isinstance(raw, dict):
            for key in ("bar_timestamp", "datetime", "last_trade_time", "last_bid_time", "last_ask_time"):
                value = raw.get(key)
                if value is not None:
                    return value

        for attr in ("quote_time", "bid_time", "ask_time"):
            value = getattr(quote, attr, None)
            if value is not None:
                return value

        return None

    def _quote_matches_current_execution_bar(self, quote, order: Order, timestep: Optional[str] = None) -> bool:
        raw = getattr(quote, "raw_data", None)
        source_timestep = getattr(getattr(self, "data_source", None), "_timestep", None)
        execution_timestep = self._resolve_order_fill_timestep(order, source_timestep)
        # A daily quote must not bypass the current intraday execution contract
        # merely by labeling its own stale observation as a daily bar.
        if source_timestep == "day" and self._requires_current_execution_bar(order, execution_timestep):
            timestep = execution_timestep
        if timestep is None and isinstance(raw, dict):
            timestep = raw.get("bar_timestep")
        timestep = timestep or getattr(getattr(self, "data_source", None), "_timestep", None) or "minute"
        if not self._requires_current_execution_bar(order, timestep):
            return True
        if isinstance(raw, dict) and raw.get("bar_is_observed") is False:
            return False

        source_timestamp = self._quote_source_timestamp(quote)
        if source_timestamp is None:
            return False

        if (
            source_timestep == "day"
            and isinstance(raw, dict)
            and raw.get("bar_timestep") == "day"
            and self._normalize_asset_type(getattr(order.asset, "asset_type", "")) in {"stock", "equity"}
            and order.order_type in (Order.OrderType.MARKET, Order.OrderType.LIMIT)
            and self._daily_stock_execution_state(order, source_timestamp) != "closed"
        ):
            return False

        return self._execution_bar_matches_datetime(source_timestamp, self.datetime, timestep)

    def _daily_stock_execution_state(self, order: Order, bar_dt) -> str:
        """Daily OHLC is open-only until its actual calendar session closes."""
        bar_ts, now = self._coerce_timestamps_for_execution_check(bar_dt, self.datetime)
        if bar_ts is None or now is None or bar_ts.date() != now.date():
            return "unavailable"
        days = getattr(self, "_trading_days", None)
        if days is not None and "market_open" in days:
            for close_time, open_time in zip(days.index, days["market_open"]):
                opening, clock = self._coerce_timestamps_for_execution_check(open_time, now)
                closing, _ = self._coerce_timestamps_for_execution_check(close_time, now)
                if opening is None or closing is None or opening.date() != bar_ts.date():
                    continue
                if clock < opening:
                    return "unavailable"
                return "closed" if clock >= closing else "forming"
        # Without a known close, do not infer that the completed range is available.
        return "forming"

    def _fast_get_bid_ask_for_fill(
        self,
        asset: Asset,
        quote: Optional[Asset],
        exchange: Optional[str] = None,
        timestep: Optional[str] = None,
    ) -> tuple[Optional[float], Optional[float]]:
        """Fast-path for bid/ask retrieval in backtesting order fills.

        Why this exists:
        - `process_pending_orders()` can execute tens/hundreds of thousands of MARKET orders in a
          minute-cadence backtest.
        - The default `Broker.get_quote()` path constructs a `Quote` object and performs several
          layers of validation/normalization. That is correct, but expensive.
        - For warm-cache speed, order fills should be able to read bid/ask directly from the
          already-loaded `Data` object when available.

        Safety:
        - This is best-effort. On any failure, it returns (None, None) and callers must fall back
          to the canonical `get_quote()` path to preserve broker-specific semantics.
        - Currently scoped to IBKR REST backtesting only (explicit perf target).
        """
        data_source = getattr(self, "data_source", None)
        if data_source is None or data_source.__class__.__name__ != "InteractiveBrokersRESTBacktesting":
            return None, None

        now = getattr(self, "datetime", None)
        if now is None:
            return None, None

        # Match IBKR's `get_quote()` special-case for crypto at midnight: use the daily series.
        timestep = timestep or getattr(data_source, "_timestep", None) or "minute"
        if (
            self._normalize_asset_type(getattr(asset, "asset_type", "")) == "crypto"
            and now.hour == 0
            and now.minute == 0
            and now.second == 0
            and now.microsecond == 0
        ):
            timestep = "day"

        cache = getattr(self, "_fast_quote_data_cache", None)
        if cache is None:
            cache = {}
            setattr(self, "_fast_quote_data_cache", cache)

        # PERF: `Asset.__hash__`/`Asset.__eq__` are hot in high-churn backtests. Use `id()`-based
        # keys for this internal cache to avoid repeated rich-comparison and hashing work.
        effective_exchange = exchange if exchange is not None else getattr(data_source, "exchange", None)
        try:
            exchange_key = data_source._normalize_exchange_key(effective_exchange)  # type: ignore[attr-defined]
        except Exception:
            exchange_key = (str(effective_exchange or "").strip().upper() or "AUTO")

        store = getattr(data_source, "_data_store", None)
        cache_key = (id(data_source), id(store) if store is not None else 0, id(asset), id(quote), str(timestep), exchange_key)
        canonical_key = None
        legacy_key = None
        data_obj = None
        bid_line = None
        ask_line = None
        cached_entry = cache.get(cache_key)
        if cached_entry is not None:
            canonical_key, legacy_key, data_obj, bid_line, ask_line = cached_entry
            if isinstance(store, dict):
                live_obj = store.get(canonical_key)
                if live_obj is None and str(timestep) == "minute" and legacy_key is not None:
                    live_obj = store.get(legacy_key)
                if live_obj is not None:
                    if not self._datalines_match_live_df(live_obj):
                        ensure_synced = getattr(live_obj, "_ensure_datalines_synced", None)
                        if callable(ensure_synced):
                            try:
                                ensure_synced()
                            except Exception:
                                pass
                    try:
                        dl_map = getattr(live_obj, "datalines", None) or {}
                        live_bid = dl_map.get("bid")
                        live_ask = dl_map.get("ask")
                    except Exception:
                        live_bid = None
                        live_ask = None
                    if live_obj is not data_obj or live_bid is not bid_line or live_ask is not ask_line:
                        data_obj = live_obj
                        bid_line = live_bid
                        ask_line = live_ask
                        cache[cache_key] = (canonical_key, legacy_key, data_obj, bid_line, ask_line)
                elif data_obj is not None or bid_line is not None or ask_line is not None:
                    data_obj = None
                    bid_line = None
                    ask_line = None
                    cache[cache_key] = (canonical_key, legacy_key, data_obj, bid_line, ask_line)
        else:
            quote_asset = quote if quote is not None else Asset("USD", asset_type=Asset.AssetType.FOREX)
            if isinstance(store, dict):
                try:
                    canonical_key, legacy_key = data_source._build_dataset_keys(  # type: ignore[attr-defined]
                        asset,
                        quote_asset,
                        str(timestep),
                        effective_exchange,
                    )
                except Exception:
                    canonical_key = (asset, quote_asset, str(timestep), exchange_key)
                    legacy_key = (asset, quote_asset, exchange_key)

                data_obj = store.get(canonical_key)
                if data_obj is None and str(timestep) == "minute":
                    data_obj = store.get(legacy_key)

            if data_obj is not None:
                if not self._datalines_match_live_df(data_obj):
                    ensure_synced = getattr(data_obj, "_ensure_datalines_synced", None)
                    if callable(ensure_synced):
                        try:
                            ensure_synced()
                        except Exception:
                            pass
                try:
                    dl_map = getattr(data_obj, "datalines", None) or {}
                    bid_line = dl_map.get("bid")
                    ask_line = dl_map.get("ask")
                except Exception:
                    bid_line = None
                    ask_line = None

            cache[cache_key] = (canonical_key, legacy_key, data_obj, bid_line, ask_line)

        if data_obj is None or bid_line is None or ask_line is None:
            return None, None

        try:
            now_ts = pd.Timestamp(now)
            start_ts = pd.Timestamp(getattr(data_obj, "datetime_start", None))
            end_ts = pd.Timestamp(getattr(data_obj, "datetime_end", None))

            if pd.isna(now_ts) or pd.isna(start_ts) or pd.isna(end_ts):
                return None, None

            if now_ts.tzinfo is not None and start_ts.tzinfo is not None:
                now_for_start = now_ts.tz_convert(start_ts.tzinfo)
                start_cmp = start_ts
            else:
                now_for_start = now_ts.tz_localize(None) if now_ts.tzinfo is not None else now_ts
                start_cmp = start_ts.tz_localize(None) if start_ts.tzinfo is not None else start_ts

            if now_ts.tzinfo is not None and end_ts.tzinfo is not None:
                now_for_end = now_ts.tz_convert(end_ts.tzinfo)
                end_cmp = end_ts
            else:
                now_for_end = now_ts.tz_localize(None) if now_ts.tzinfo is not None else now_ts
                end_cmp = end_ts.tz_localize(None) if end_ts.tzinfo is not None else end_ts

            if now_for_start < start_cmp or now_for_end > end_cmp:
                return None, None
        except Exception:
            return None, None

        try:
            i = data_obj.get_iter_count(now)
            if i < 0:
                return None, None
            sync_row = getattr(data_obj, "_sync_tz_timestamp_row", None)
            if callable(sync_row):
                sync_row(i)
            dl_map = getattr(data_obj, "datalines", None) or {}
            cur_bid = dl_map.get("bid")
            cur_ask = dl_map.get("ask")
            if cur_bid is not bid_line or cur_ask is not ask_line:
                bid_line = cur_bid
                ask_line = cur_ask
                cache[cache_key] = (canonical_key, legacy_key, data_obj, bid_line, ask_line)
                if bid_line is None or ask_line is None:
                    return None, None
            try:
                bar_ts = data_obj._timestamp_for_iter_count(i)
            except Exception:
                bar_ts = None
            data_timestep = self._execution_timestep_for_data_obj(data_obj, fallback=str(timestep))
            if bar_ts is None or not self._execution_bar_matches_datetime(bar_ts, now, data_timestep):
                return None, None
            bid = bid_line.dataline[i]
            ask = ask_line.dataline[i]
            if bid is not None and pd.isna(bid):
                bid = None
            if ask is not None and pd.isna(ask):
                ask = None
            # Trades history may synthesize both quote sides from the bar close.
            # Match Data.get_quote: that close is unknown while the bar forms.
            # Keep genuine bid/ask values, but price derived quotes at its open.
            if data_obj._intraday_state_at(i, now) == "forming":
                close_line = dl_map.get("close")
                open_line = dl_map.get("open")
                if close_line is not None and open_line is not None:
                    close = close_line.dataline[i]
                    if (
                        bid is not None
                        and ask is not None
                        and close is not None
                        and not pd.isna(close)
                        and bid == close
                        and ask == close
                    ):
                        open_val = open_line.dataline[i]
                        if (
                            open_val is None
                            or pd.isna(open_val)
                            or (
                                callable(getattr(data_obj, "_open_is_fabricated_at", None))
                                and data_obj._open_is_fabricated_at(i)
                            )
                        ):
                            bid = ask = None
                        else:
                            bid = ask = open_val
        except Exception:
            return None, None

        # Mirror `Data.get_quote()` precision (no cent rounding; sub-cent futures/crypto keep full precision).
        return bid, ask

    def _resolve_provider_key_for_asset(self, asset: Asset) -> Optional[str]:
        """Resolve a routing provider key for an asset when exposed by the data source."""
        if asset is None:
            return None

        data_source = getattr(self, "data_source", None)
        if data_source is None:
            return None

        class_name = data_source.__class__.__name__
        if class_name == "InteractiveBrokersRESTBacktesting":
            return "ibkr"

        provider_spec_for_asset = getattr(data_source, "_provider_spec_for_asset", None)
        if not callable(provider_spec_for_asset):
            return None

        try:
            spec = provider_spec_for_asset(asset)
        except Exception:
            return None

        provider = str(getattr(spec, "provider", "") or "").strip().lower()
        return provider or None

    def _resolve_order_fill_timestep(self, order: Optional[Order], default_timestep: Optional[str]) -> str:
        """Resolve the OHLC timestep for pending-order fills.

        Stock market/limit orders under daily cadence use matching intraday data when
        already loaded; this selection never requests a new data resolution.
        Daily-only data and other order types retain their existing behavior.
        The other exception is the
        IBKR stock/index daily-data contract: routed/direct IBKR stock and index
        backtests explicitly prefer native daily bars so a warmed minute frame
        cannot satisfy daily lookups. If an intraday series is already loaded for
        the same asset, preserve the data source's intraday timestep.
        """
        fallback = str(default_timestep or "minute")
        if order is not None and order.order_type in (Order.OrderType.MARKET, Order.OrderType.LIMIT) and self._normalize_asset_type(
            getattr(order.asset, "asset_type", "")
        ) in {"stock", "equity"}:
            try:
                _, default_unit = parse_timestep_qty_and_unit(fallback)
                if default_unit == "day":
                    intraday = []
                    for timestep in self._loaded_order_fill_timesteps(order):
                        quantity, unit = parse_timestep_qty_and_unit(timestep)
                        if unit in {"minute", "hour"}:
                            intraday.append((quantity * (60 if unit == "hour" else 1), timestep))
                    if intraday:
                        return min(intraday)[1]
            except (TypeError, ValueError):
                pass
        if not self._should_use_native_day_stock_index_fill(order):
            return fallback

        if self._has_loaded_order_fill_series(order, {"minute", "hour"}):
            return fallback

        try:
            _, unit = parse_timestep_qty_and_unit(fallback)
            if str(unit or "").strip().lower() == "day":
                return "day"
        except Exception:
            if fallback.strip().lower() == "day":
                return "day"

        data_source = getattr(self, "data_source", None)
        if bool(getattr(data_source, "_effective_day_mode", False)):
            return "day"

        if self._has_loaded_order_fill_series(order, {"day"}):
            return "day"

        return fallback

    def _uses_native_day_stock_index_fill(self, order: Optional[Order], timestep: Optional[str]) -> bool:
        if str(timestep or "").strip().lower() != "day":
            return False
        return self._should_use_native_day_stock_index_fill(order)

    def _should_use_native_day_stock_index_fill(self, order: Optional[Order]) -> bool:
        if order is None:
            return False

        asset = getattr(order, "asset", None)
        if asset is None or self._is_option_asset(asset):
            return False

        asset_type = self._normalize_asset_type(getattr(asset, "asset_type", ""))
        if asset_type not in {"stock", "equity", "index"}:
            return False

        if self._resolve_provider_key_for_asset(asset) != "ibkr":
            return False

        data_source = getattr(self, "data_source", None)
        if data_source is None:
            return False

        return bool(getattr(data_source, "PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX", False))

    def _has_loaded_order_fill_series(self, order: Optional[Order], units: set[str]) -> bool:
        normalized_units = {str(unit).strip().lower() for unit in units}
        for timestep in self._loaded_order_fill_timesteps(order):
            try:
                _, unit = parse_timestep_qty_and_unit(timestep)
            except Exception:
                unit = timestep
            if str(unit or "").strip().lower() in normalized_units:
                return True
        return False

    def _loaded_order_fill_timesteps(self, order: Optional[Order]) -> list[str]:
        data_source = getattr(self, "data_source", None)
        store = getattr(data_source, "_data_store", None)
        if order is None or not isinstance(store, dict):
            return []

        order_asset = getattr(order, "asset", None)
        if order_asset is None:
            return []

        order_quote = getattr(order, "quote", None)
        timesteps = []

        for key, data_obj in store.items():
            key_asset = None
            key_quote = None
            key_timestep = None
            if isinstance(key, tuple):
                if len(key) >= 1:
                    key_asset = key[0]
                if len(key) >= 2:
                    key_quote = key[1]
                if len(key) >= 3 and isinstance(key[2], str):
                    key_timestep = key[2]
            else:
                key_asset = key

            if key_asset is not order_asset and key_asset != order_asset:
                continue
            if order_quote is not None and key_quote is not None and key_quote != order_quote:
                continue

            timestep = key_timestep or self._execution_timestep_for_data_obj(data_obj)
            if key_timestep in {"minute", "hour"}:
                native = self._execution_timestep_for_data_obj(data_obj, key_timestep)
                try:
                    if parse_timestep_qty_and_unit(native)[1] == key_timestep:
                        timestep = native
                except (TypeError, ValueError):
                    pass
            timesteps.append(timestep)
        return timesteps

    def _is_option_asset(self, asset) -> bool:
        if asset is None:
            return False
        return self._normalize_asset_type(getattr(asset, "asset_type", "")) == "option"

    def _should_attempt_quote_fallback(self, order, open_, high_, low_) -> bool:
        """Determine whether to attempt quote-based fills.

        Quotes can provide actionable fills even when OHLC bars are missing or trade prints
        are sparse. We rely on bid/ask availability rather than asset type or data source.
        """
        if self._bar_has_missing_prices(open_, high_, low_):
            return True

        timestep = getattr(self.data_source, "_timestep", None)
        return timestep == "day"

    def _is_thetadata_source(self) -> bool:
        if ThetaDataBacktestingPandas is None:
            return False
        return isinstance(self.data_source, ThetaDataBacktestingPandas)

    def _get_spread_limit(self, strategy, key: str) -> Optional[float]:
        if strategy is None or not key:
            return None
        if hasattr(strategy, key):
            try:
                return float(getattr(strategy, key))
            except (TypeError, ValueError):
                return None
        params = getattr(strategy, "parameters", None)
        if isinstance(params, dict) and key in params:
            try:
                return float(params[key])
            except (TypeError, ValueError):
                return None
        return None

    def _get_strategy_slippage_amount(self, strategy, order: Order) -> float:
        if strategy is None or order is None:
            return 0.0

        slippages = []
        if order.is_buy_order():
            slippages = getattr(strategy, "buy_trading_slippages", [])
        else:
            slippages = getattr(strategy, "sell_trading_slippages", [])

        total = 0.0
        for slippage in slippages or []:
            if hasattr(slippage, "amount"):
                total += float(slippage.amount)
            else:
                try:
                    total += float(slippage)
                except (TypeError, ValueError):
                    continue
        return total

    def _audit_enabled(self) -> bool:
        # Prefer a cached value (set in __init__) to avoid env lookups in hot loops.
        enabled = getattr(self, "_backtest_audit_enabled", None)
        if enabled is None:
            return self._truthy_env(os.environ.get("LUMIBOT_BACKTEST_AUDIT"))
        return bool(enabled)

    def _audit_merge(self, order: Order, payload: dict[str, Any], *, overwrite: bool = False) -> None:
        """Best-effort merge of audit fields onto an Order.

        Invariant: audit collection must never break backtests. This function must be safe to call
        in hot paths, and must swallow/ignore unexpected value types rather than raising.
        """
        if not self._audit_enabled() or not payload:
            return

        audit = getattr(order, "_audit", None)
        if not isinstance(audit, dict):
            audit = {}
            setattr(order, "_audit", audit)

        # Stamp a schema version once so downstream analysis can evolve safely.
        audit.setdefault("schema_version", 1)

        for key, value in payload.items():
            if key is None:
                continue
            key_str = str(key)
            if not overwrite and key_str in audit:
                continue

            try:
                if isinstance(value, datetime):
                    audit[key_str] = value.isoformat()
                elif isinstance(value, (dict, list, tuple)):
                    audit[key_str] = json.dumps(value, default=str, sort_keys=True)
                else:
                    audit[key_str] = value
            except Exception:
                audit[key_str] = str(value)

    def _audit_quote_fields(self, prefix: str, quote: object) -> dict[str, Any]:
        if quote is None:
            return {}

        def iso(value: Any) -> Any:
            try:
                return value.isoformat()  # type: ignore[no-any-return]
            except Exception:
                return value

        out: dict[str, Any] = {}
        for attr in (
            "price",
            "bid",
            "ask",
            "mid_price",
            "bid_size",
            "ask_size",
            "volume",
            "change",
            "percent_change",
        ):
            value = getattr(quote, attr, None)
            if value is None:
                continue
            coerced = self._coerce_price(value)
            if isinstance(coerced, float) and self._is_invalid_price(coerced):
                continue
            out[f"{prefix}.{attr}"] = coerced

        for attr in ("timestamp", "quote_time", "bid_time", "ask_time"):
            value = getattr(quote, attr, None)
            if value is None:
                continue
            out[f"{prefix}.{attr}"] = iso(value)

        raw = getattr(quote, "raw_data", None)
        if isinstance(raw, dict) and raw:
            try:
                raw_json = json.dumps(raw, default=str, sort_keys=True)
                out[f"{prefix}.raw_json"] = raw_json if len(raw_json) <= 2000 else f"<omitted len={len(raw_json)}>"
            except Exception:
                out[f"{prefix}.raw_json"] = "<unserializable>"

        return out

    def _audit_underlying_quote_fields(self, order: Order) -> dict[str, Any]:
        asset = getattr(order, "asset", None)
        if asset is None or self._normalize_asset_type(getattr(asset, "asset_type", "")) != "option":
            return {}

        underlying = getattr(asset, "underlying_asset", None)
        if underlying is None:
            return {"underlying.symbol": getattr(asset, "symbol", None), "underlying.missing": True}

        try:
            quote = self.get_quote(underlying, quote=getattr(order, "quote", None))
        except Exception as exc:
            return {"underlying.symbol": getattr(underlying, "symbol", None), "underlying.quote_error": str(exc)}

        fields = {"underlying.symbol": getattr(underlying, "symbol", None), "underlying.asset_type": getattr(underlying, "asset_type", None)}
        fields.update(self._audit_quote_fields("underlying_quote", quote))
        return fields

    def _audit_submit_fields(self, order: Order) -> dict[str, Any]:
        """Collect best-effort *order submission time* audit fields.

        WHY: Fill-time telemetry alone can hide issues where the strategy chose to submit an order
        when quotes were stale/wide/invalid. For accuracy investigations we record both submission-
        time and fill-time context so a human can validate every decision.
        """
        fields: dict[str, Any] = {}

        try:
            fields["submit.time"] = self.data_source.get_datetime()
        except Exception:
            pass

        try:
            fields["submit.order_class"] = str(getattr(order, "order_class", None))
            fields["submit.order_type"] = str(getattr(order, "order_type", None))
            fields["submit.side"] = str(getattr(order, "side", None))
            fields["submit.time_in_force"] = str(getattr(order, "time_in_force", None))
            fields["submit.quantity"] = str(getattr(order, "quantity", None))
            fields["submit.limit_price"] = self._coerce_price(getattr(order, "limit_price", None))
            fields["submit.stop_price"] = self._coerce_price(getattr(order, "stop_price", None))
        except Exception:
            pass

        asset = getattr(order, "asset", None)
        if asset is not None:
            try:
                fields["submit.asset.symbol"] = getattr(asset, "symbol", None)
                fields["submit.asset.asset_type"] = getattr(asset, "asset_type", None)
                fields["submit.asset.right"] = getattr(asset, "right", None)
                fields["submit.asset.strike"] = getattr(asset, "strike", None)
                fields["submit.asset.expiration"] = getattr(asset, "expiration", None)
                fields["submit.asset.multiplier"] = getattr(asset, "multiplier", None)
            except Exception:
                pass

        # Asset quote at submission time.
        try:
            quote = self.get_quote(asset, quote=getattr(order, "quote", None)) if asset is not None else None
            fields.update(self._audit_quote_fields("submit.asset_quote", quote))
            snap = getattr(quote, "snapshot", None)
            if snap is not None:
                fields.update(self._audit_quote_fields("submit.asset_quote.snapshot", snap))

            # For ThetaData backtests, the most useful execution-time NBBO is often only available
            # via the data source's `snapshot_only` fast-path. The generic Broker.get_quote() call
            # can return trade-derived prices without bid/ask, which isn't sufficient for audits.
            #
            # Best-effort: if the underlying data source supports `snapshot_only=True`, capture it.
            source = getattr(self, "data_source", None)
            if source is not None and asset is not None and hasattr(source, "get_quote"):
                try:
                    snap_quote = source.get_quote(asset, quote=getattr(order, "quote", None), exchange=None, snapshot_only=True)
                except TypeError:
                    snap_quote = None
                if snap_quote is not None:
                    fields.update(self._audit_quote_fields("submit.asset_quote.snapshot_only", snap_quote))
        except Exception as exc:
            fields["submit.asset_quote_error"] = str(exc)

        # Underlying quote at submission time (options only), kept distinct from fill-time fields.
        try:
            if asset is not None and self._normalize_asset_type(getattr(asset, "asset_type", "")) == "option":
                underlying = getattr(asset, "underlying_asset", None)
                fields["submit.underlying.symbol"] = getattr(underlying, "symbol", None) if underlying else None
                if underlying is not None:
                    uquote = self.get_quote(underlying, quote=getattr(order, "quote", None))
                    fields.update(self._audit_quote_fields("submit.underlying_quote", uquote))
                    usnap = getattr(uquote, "snapshot", None)
                    if usnap is not None:
                        fields.update(self._audit_quote_fields("submit.underlying_quote.snapshot", usnap))

                    source = getattr(self, "data_source", None)
                    if source is not None and hasattr(source, "get_quote"):
                        try:
                            usnap_quote = source.get_quote(underlying, quote=getattr(order, "quote", None), exchange=None, snapshot_only=True)
                        except TypeError:
                            usnap_quote = None
                        if usnap_quote is not None:
                            fields.update(self._audit_quote_fields("submit.underlying_quote.snapshot_only", usnap_quote))
        except Exception as exc:
            fields["submit.underlying_quote_error"] = str(exc)

        return fields

    def _try_fill_with_quote(self, order, strategy, open_=None, high_=None, low_=None) -> Optional[float]:
        """Attempt to fill an order using quotes when OHLC bars are missing."""
        timestep = getattr(self.data_source, "_timestep", None)
        if not (self._bar_has_missing_prices(open_, high_, low_) or timestep == "day"):
            return None
        if order.order_type not in (
            Order.OrderType.LIMIT,
            Order.OrderType.STOP,
            Order.OrderType.STOP_LIMIT,
            Order.OrderType.TRAIL,
            Order.OrderType.MARKET,
        ):
            return None
        if not (order.is_buy_order() or order.is_sell_order()):
            return None

        try:
            quote_kwargs = {}
            # ThetaData option NBBO is stored as intraday snapshot data. In daily-cadence backtests,
            # requesting full-day minute quotes per option can explode runtime. Use snapshot mode
            # (minimal window around `self.datetime`) so market/limit orders can still fill on
            # actionable quotes without downloading an entire session.
            if self._is_thetadata_source() and self._is_option_asset(order.asset) and getattr(self.data_source, "_timestep", None) == "day":
                # NOTE: `Broker.get_quote()` does not accept extra kwargs; call the data source
                # directly so we can pass `snapshot_only` and other backtesting-specific controls.
                quote_kwargs["snapshot_only"] = True
                quote = self.data_source.get_quote(order.asset, quote=order.quote, exchange=None, **quote_kwargs)
            else:
                # Default: preserve legacy broker behavior (and acceptance baselines) by using the
                # broker-level `get_quote()` path without backtesting-only kwargs.
                quote = self.get_quote(order.asset, quote=order.quote, exchange=getattr(order, "exchange", None))
        except Exception as exc:  # pragma: no cover - defensive log for unexpected broker states
            self.logger.debug("Quote lookup failed for %s: %s", getattr(order.asset, "symbol", order.asset), exc)
            return None

        if quote is None:
            return None
        if not self._quote_matches_current_execution_bar(quote, order):
            return None

        bid = self._coerce_price(getattr(quote, "bid", None))
        ask = self._coerce_price(getattr(quote, "ask", None))

        is_buy = order.is_buy_order()

        fill_price: Optional[float] = None
        crossed = False

        if order.order_type == Order.OrderType.MARKET:
            fill_price = ask if is_buy else bid
            crossed = True

        elif order.order_type == Order.OrderType.LIMIT:
            limit_price = self._coerce_price(order.limit_price)
            if is_buy:
                if ask is not None and limit_price is not None and limit_price >= ask:
                    fill_price = ask
                    crossed = True
                elif bid is not None and limit_price is not None and limit_price >= bid:
                    fill_price = limit_price
            else:
                if bid is not None and limit_price is not None and limit_price <= bid:
                    fill_price = bid
                    crossed = True
                elif ask is not None and limit_price is not None and limit_price <= ask:
                    fill_price = limit_price

        elif order.order_type == Order.OrderType.STOP:
            stop_price = self._coerce_price(getattr(order, "stop_price", None))
            if stop_price is None or self._is_invalid_price(stop_price):
                return None
            # Quote-based stop trigger:
            # - Buy stop triggers when the market trades/quotes at or above the stop. Use ask as the
            #   executable reference.
            # - Sell stop triggers when the market trades/quotes at or below the stop. Use bid as the
            #   executable reference.
            if is_buy:
                if ask is not None and not self._is_invalid_price(ask) and ask >= stop_price:
                    fill_price = ask
                    crossed = True
            else:
                if bid is not None and not self._is_invalid_price(bid) and bid <= stop_price:
                    fill_price = bid
                    crossed = True

        elif order.order_type == Order.OrderType.STOP_LIMIT:
            stop_price = self._coerce_price(getattr(order, "stop_price", None))
            limit_price = self._coerce_price(getattr(order, "limit_price", None))
            if stop_price is None or limit_price is None:
                return None
            # Stop prices must be strictly positive. Limit prices are allowed to be <=0 in
            # backtests as a shorthand for "marketable" (common pattern: sell limit @ 0).
            if self._is_invalid_price(stop_price):
                return None
            try:
                if isinstance(limit_price, float) and math.isnan(limit_price):
                    return None
                if pd.isna(limit_price):
                    return None
            except Exception:
                pass

            if not getattr(order, "price_triggered", False):
                triggered = False
                if is_buy:
                    if ask is not None and not self._is_invalid_price(ask) and ask >= stop_price:
                        triggered = True
                else:
                    if bid is not None and not self._is_invalid_price(bid) and bid <= stop_price:
                        triggered = True
                if not triggered:
                    return None
                order.price_triggered = True

            # Once triggered, behave like a normal limit order against the quote.
            if is_buy:
                if ask is not None and limit_price >= ask:
                    fill_price = ask
                    crossed = True
                elif bid is not None and limit_price >= bid:
                    fill_price = limit_price
            else:
                if bid is not None and limit_price <= bid:
                    fill_price = bid
                    crossed = True
                elif ask is not None and limit_price <= ask:
                    fill_price = limit_price

        elif order.order_type == Order.OrderType.TRAIL:
            # Quote-based trailing stop support for feeds that do not provide OHLC bars.
            #
            # WHY: IBKR crypto/futures history sources can be effectively quote-like (open/high/low
            # missing). Trailing stops still need to advance their stop level and be able to trigger
            # against bid/ask without relying on OHLC highs/lows.
            update_price = None
            if is_buy:
                update_price = bid
            else:
                update_price = ask
            if update_price is None or self._is_invalid_price(update_price):
                if bid is not None and ask is not None and not (self._is_invalid_price(bid) or self._is_invalid_price(ask)):
                    update_price = (bid + ask) / 2

            if update_price is None or self._is_invalid_price(update_price):
                return None

            try:
                order.update_trail_stop_price(float(update_price))
            except Exception:
                return None

            trail_stop = self._coerce_price(getattr(order, "_trail_stop_price", None))
            if trail_stop is None or self._is_invalid_price(trail_stop):
                return None

            if is_buy:
                if ask is not None and not self._is_invalid_price(ask) and ask >= trail_stop:
                    fill_price = ask
                    crossed = True
            else:
                if bid is not None and not self._is_invalid_price(bid) and bid <= trail_stop:
                    fill_price = bid
                    crossed = True

        if fill_price is None or self._is_invalid_price(fill_price):
            return None

        spread_key = "max_spread_buy_pct" if is_buy else "max_spread_sell_pct"
        spread_limit = self._get_spread_limit(strategy, spread_key)
        if spread_limit is None:
            spread_limit = self._get_spread_limit(strategy, "max_spread_pct")
        if spread_limit is not None and bid is not None and ask is not None and order.order_type != Order.OrderType.MARKET:
            # Only gate inside-spread fills. Marketable limits should fill regardless.
            limit_price = self._coerce_price(order.limit_price)
            if crossed or (limit_price is None) or (fill_price != limit_price):
                spread_limit = None

        if spread_limit is not None and bid is not None and ask is not None:
            mid = (ask + bid) / 2
            if mid > 0:
                spread_pct = (ask - bid) / mid
                if spread_pct > spread_limit:
                    if strategy is not None:
                        strategy.log_message(
                            f"Skipped quote fill for {order.identifier} "
                            f"(spread {spread_pct:.2%} exceeds {spread_limit:.2%}).",
                            color="yellow",
                        )
                    return None

        if strategy is not None:
            strategy.log_message(
                f"Filled {order.identifier} via quote @ {fill_price:.2f}.",
                color="yellow",
            )

        spread_pct = None
        if bid is not None and ask is not None:
            mid = (ask + bid) / 2
            if mid:
                try:
                    spread_pct = (ask - bid) / mid
                except Exception:
                    spread_pct = None

        self._audit_merge(
            order,
            {
                "fill.model": "quote_fallback",
                "fill.order_type": str(getattr(order, "order_type", None)),
                "fill.price": float(fill_price),
                "fill.crossed": bool(crossed),
                "order.limit_price": self._coerce_price(getattr(order, "limit_price", None)),
                "order.stop_price": self._coerce_price(getattr(order, "stop_price", None)),
                "spread.limit": spread_limit,
                "spread.pct": spread_pct,
            },
            overwrite=False,
        )
        self._audit_merge(order, self._audit_quote_fields("asset_quote", quote), overwrite=False)
        self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)

        setattr(order, "_price_source", "quote")
        return fill_price

    def _smart_limit_backtest_price(self, order, strategy, open_, high_, low_) -> tuple[Optional[float], bool]:
        smart_limit = getattr(order, "smart_limit", None)
        if smart_limit is None:
            return None, False
        audit_enabled = self._audit_enabled()
        legs_audit: Optional[list[dict[str, Any]]] = None

        state = getattr(order, "_smart_limit_state", None)
        if state is None:
            created_at = getattr(order, "_date_created", None) or self.datetime
            state = {"created_at": created_at, "missing_quote_warned": False}
            order._smart_limit_state = state

        created_at = state.get("created_at")
        elapsed_seconds = None
        if isinstance(created_at, datetime):
            elapsed_seconds = (self.datetime - created_at).total_seconds()
        elif isinstance(created_at, (int, float)):
            # Primarily used for live SMART_LIMIT orders (monotonic clock). Backtests should
            # typically use timezone-aware datetimes, but handle floats defensively.
            elapsed_seconds = time.monotonic() - float(created_at)

        if elapsed_seconds is not None:
            # Mirror the live SMART_LIMIT timeout model (Option Alpha style):
            # - steps-1 reprices at step_seconds cadence
            # - final step holds for final_hold_seconds, then cancels
            max_total_seconds = smart_limit.get_step_seconds() * (smart_limit.get_step_count() - 1)
            max_total_seconds += smart_limit.get_final_hold_seconds()
            if elapsed_seconds >= max_total_seconds:
                if strategy is not None and not state.get("timed_out_warned", False):
                    strategy.log_message(
                        f"[SMART_LIMIT] Timed out after {elapsed_seconds:.0f}s; canceling order {order.identifier}.",
                        color="yellow",
                    )
                    state["timed_out_warned"] = True
                return None, True

        bid = ask = None
        if order.order_class is Order.OrderClass.MULTILEG and order.child_orders:
            net_bid = 0.0
            net_ask = 0.0
            order_side = "buy" if order.is_buy_order() else "sell"
            _, ratios = get_multileg_quantity_units(leg.quantity for leg in order.child_orders)
            if audit_enabled:
                legs_audit = []
            for leg, ratio in zip(order.child_orders, ratios):
                try:
                    quote = self.get_quote(leg.asset, quote=leg.quote)
                except Exception:
                    quote = None
                leg_bid = self._coerce_price(getattr(quote, "bid", None)) if quote is not None else None
                leg_ask = self._coerce_price(getattr(quote, "ask", None)) if quote is not None else None
                if legs_audit is not None:
                    legs_audit.append(
                        {
                            "symbol": getattr(getattr(leg, "asset", None), "symbol", None),
                            "asset_type": getattr(getattr(leg, "asset", None), "asset_type", None),
                            "right": getattr(getattr(leg, "asset", None), "right", None),
                            "strike": getattr(getattr(leg, "asset", None), "strike", None),
                            "expiration": getattr(getattr(leg, "asset", None), "expiration", None),
                            "side": getattr(leg, "side", None),
                            "quantity": float(getattr(leg, "quantity", 0) or 0),
                            "bid": leg_bid,
                            "ask": leg_ask,
                        }
                    )
                if leg_bid is None or leg_ask is None:
                    net_bid = net_ask = None
                    break
                leg_bid *= ratio
                leg_ask *= ratio
                if order_side == "buy":
                    if leg.is_buy_order():
                        net_bid += leg_bid
                        net_ask += leg_ask
                    else:
                        net_bid -= leg_ask
                        net_ask -= leg_bid
                else:
                    if leg.is_buy_order():
                        net_bid -= leg_ask
                        net_ask -= leg_bid
                    else:
                        net_bid += leg_bid
                        net_ask += leg_ask
            bid = net_bid
            ask = net_ask
            if bid is not None and ask is not None:
                # Avoid float accumulation artifacts (e.g. 0.799999999999) which can break
                # tick-size inference for net multileg prices.
                bid = round(float(bid), 6)
                ask = round(float(ask), 6)
        else:
            try:
                quote = self.get_quote(order.asset, quote=order.quote)
            except Exception:
                quote = None

            bid = self._coerce_price(getattr(quote, "bid", None)) if quote is not None else None
            ask = self._coerce_price(getattr(quote, "ask", None)) if quote is not None else None
            q_raw = getattr(quote, "raw_data", None) if quote is not None else None
            used_synthetic_quote = bool(isinstance(q_raw, dict) and q_raw.get("synthetic_quote") is True)

        if bid is None or ask is None or self._is_invalid_price(bid) or self._is_invalid_price(ask):
            if not state.get("missing_quote_warned", False):
                if strategy is not None:
                    missing_target = order.asset
                    if order.order_class is Order.OrderClass.MULTILEG and order.child_orders:
                        missing_target = "one or more multileg legs"
                    strategy.log_message(
                        f"[SMART_LIMIT] Missing bid/ask for {missing_target}; downgrading to market.",
                        color="yellow",
                    )
                state["missing_quote_warned"] = True
            order.trade_slippage = 0.0
            if audit_enabled:
                self._audit_merge(
                    order,
                    {
                        "fill.model": "smart_limit_missing_quote",
                        "fill.price": self._coerce_price(open_),
                        "smart_limit.bid": bid,
                        "smart_limit.ask": ask,
                        "smart_limit.legs": legs_audit,
                    },
                    overwrite=False,
                )
            return open_, False

        side = "buy" if order.is_buy_order() else "sell"
        tick = None
        if order.order_class is not Order.OrderClass.MULTILEG:
            try:
                asset_tick = getattr(order.asset, "min_tick", None)
                if asset_tick is not None and float(asset_tick) > 0:
                    tick = float(asset_tick)
            except Exception:
                tick = None
        if tick is None:
            tick = infer_tick_size(bid, ask)
        mid = compute_mid(bid, ask)
        final_price = compute_final_price(bid, ask, side, smart_limit.final_price_pct)
        slippage_amount = smart_limit.get_slippage_amount()
        if smart_limit.slippage is None:
            slippage_amount = self._get_strategy_slippage_amount(strategy, order)

        # Backtesting model: fill at mid +/- slippage (inside the spread) whenever bid/ask are available.
        #
        # We intentionally do not simulate the live cancel/replace timing ladder here because most
        # backtests run on minute bars (no sub-minute quote path). This keeps backtests fast, stable,
        # and aligned with the common "mid fill" assumption used by competitors.
        fill_price = expected_fill_price(mid, slippage_amount, side)
        if side == "buy":
            fill_price = min(fill_price, ask)
        else:
            fill_price = max(fill_price, bid)
        fill_price = round_to_tick(fill_price, tick, side=side)

        if side == "buy" and fill_price > final_price:
            return None, False
        if side == "sell" and fill_price < final_price:
            return None, False

        multiplier = (
            getattr(order.child_orders[0].asset, "multiplier", 1)
            if order.order_class is Order.OrderClass.MULTILEG and order.child_orders
            else getattr(order.asset, "multiplier", 1)
        ) or 1
        order.trade_slippage = abs(fill_price - mid) * float(order.quantity) * multiplier
        is_synthetic_fill = bool(locals().get("used_synthetic_quote", False))
        price_source_label = "estimated_smart_limit" if is_synthetic_fill else "smart_limit"
        setattr(order, "_price_source", price_source_label)
        if is_synthetic_fill:
            self._record_fill_price_source("estimated")
        if audit_enabled:
            payload: dict[str, Any] = {
                "fill.model": "smart_limit_net" if order.order_class is Order.OrderClass.MULTILEG else "smart_limit",
                "fill.price": float(fill_price),
                "smart_limit.bid": bid,
                "smart_limit.ask": ask,
                "smart_limit.mid": mid,
                "smart_limit.tick": tick,
                "smart_limit.final_price": final_price,
                "smart_limit.final_price_pct": getattr(smart_limit, "final_price_pct", None),
                "smart_limit.slippage_amount": slippage_amount,
            }
            if order.order_class is Order.OrderClass.MULTILEG and order.child_orders:
                payload["smart_limit.legs"] = legs_audit
            self._audit_merge(order, payload, overwrite=False)
            self._audit_merge(order, self._audit_underlying_quote_fields(order), overwrite=False)
        return fill_price, False

    def _fill_multileg_smart_limit_children(self, order: Order, strategy, net_fill_price: float) -> bool:
        """Fill SMART_LIMIT multileg child orders atomically using mid+slippage semantics.

        The parent order is a scheduling container. Once it becomes executable, we fill each
        leg at a price inside its own NBBO such that the net package price matches the parent
        SMART_LIMIT fill model (mid +/- slippage).
        """
        if not order.child_orders:
            return False
        audit_enabled = self._audit_enabled()
        shared_underlying_fields: dict[str, Any] = {}
        if audit_enabled:
            try:
                shared_underlying_fields = self._audit_underlying_quote_fields(order.child_orders[0])
            except Exception:
                shared_underlying_fields = {}

        side = "buy" if order.is_buy_order() else "sell"

        legs = []
        total_slack = 0.0
        net_mid = 0.0
        _, leg_ratios = get_multileg_quantity_units(leg.quantity for leg in order.child_orders)

        for leg, leg_ratio in zip(order.child_orders, leg_ratios):
            try:
                quote = self.get_quote(leg.asset, quote=leg.quote)
            except Exception:
                quote = None
            bid = self._coerce_price(getattr(quote, "bid", None)) if quote is not None else None
            ask = self._coerce_price(getattr(quote, "ask", None)) if quote is not None else None
            if bid is None or ask is None or self._is_invalid_price(bid) or self._is_invalid_price(ask):
                return False

            leg_mid = round(compute_mid(bid, ask), 6)
            slack = max(0.0, (ask - bid) / 2.0)
            total_slack += leg_ratio * slack

            sign = 1.0 if (leg.is_buy_order() if side == "buy" else leg.is_sell_order()) else -1.0
            net_mid += leg_ratio * sign * leg_mid

            legs.append({"order": leg, "bid": bid, "ask": ask, "mid": leg_mid, "slack": slack})

        # Use configured slippage directly to avoid float cancellation issues when deriving
        # slippage from net_fill_price - net_mid.
        smart_limit = getattr(order, "smart_limit", None)
        slippage_amount = smart_limit.get_slippage_amount() if smart_limit is not None else 0.0
        if smart_limit is not None and smart_limit.slippage is None:
            slippage_amount = self._get_strategy_slippage_amount(strategy, order)

        delta = abs(float(slippage_amount))
        ratio = (delta / total_slack) if total_slack > 0 else 0.0

        for leg_info in legs:
            leg = leg_info["order"]
            leg_mid = leg_info["mid"]
            adj = leg_info["slack"] * ratio

            raw_fill = leg_mid + adj if leg.is_buy_order() else leg_mid - adj
            raw_fill = round(raw_fill, 6)
            tick = None
            try:
                asset_tick = getattr(leg.asset, "min_tick", None)
                if asset_tick is not None and float(asset_tick) > 0:
                    tick = float(asset_tick)
            except Exception:
                tick = None
            if tick is None:
                tick = infer_tick_size(leg_info["bid"], leg_info["ask"])
            fill_price = round_to_tick(raw_fill, tick, side="buy" if leg.is_buy_order() else "sell")

            multiplier = getattr(leg.asset, "multiplier", 1) or 1
            try:
                qty = float(abs(float(leg.quantity)))
            except Exception:
                qty = float(abs(leg.quantity))

            leg.trade_slippage = abs(fill_price - leg_mid) * qty * multiplier
            setattr(leg, "_price_source", "smart_limit")
            if audit_enabled:
                self._audit_merge(
                    leg,
                    {
                        "fill.model": "smart_limit_leg",
                        "fill.price": float(fill_price),
                        "parent.identifier": getattr(order, "identifier", None),
                        "parent.net_fill_price": float(net_fill_price),
                        "asset_quote.final_bid": leg_info.get("bid"),
                        "asset_quote.final_ask": leg_info.get("ask"),
                        "smart_limit.leg_mid": leg_mid,
                        "smart_limit.leg_slack": leg_info.get("slack"),
                        "smart_limit.leg_raw_fill": raw_fill,
                        "smart_limit.tick": tick,
                    },
                    overwrite=False,
                )
                self._audit_merge(leg, shared_underlying_fields, overwrite=False)

            self._execute_filled_order(
                order=leg,
                price=float(fill_price),
                filled_quantity=leg.quantity,
                strategy=strategy,
            )

        return True

    def _execution_bar_request(self, data_source_name):
        """Timeshift and history kwargs that fetch the bar an order executes on."""
        # Negative deltas here are intentional: _pull_source_symbol_bars subtracts the offset, so
        # passing -1 minute yields an effective +1 minute guard that keeps us on the previously
        # completed bar. See tests/*_lookahead for regression coverage.
        timeshift = timedelta(minutes=-1)
        execution_bar_kwargs = {}
        if data_source_name == "CCXT":
            # Research history excludes the unclosed CCXT candle. Execution
            # alone requests the current interval to simulate its open/range.
            # The timestamp check below still rejects future/sparse-gap bars.
            bar_duration, _ = DataSourceBacktesting.convert_timestep_str_to_timedelta(
                getattr(self.data_source, "_timestep", None) or "minute"
            )
            timeshift = -bar_duration
        elif data_source_name in {"DATABENTO", "DATABENTO_POLARS"}:
            # DataBento feeds can skip minutes around maintenance windows. Giving it a two-minute
            # cushion mirrors the legacy Polygon behaviour and avoids falling through gaps.
            timeshift = timedelta(minutes=-2)
        elif data_source_name == "YAHOO":
            # Yahoo daily bars are stamped at the close (16:00). A one-day backstep keeps fills on
            # the previous session so we never peek at the in-progress bar.
            timeshift = timedelta(days=-1)
        elif data_source_name == "ALPACA":
            # Alpaca minute bars line up with our clock already; no offset needed.
            timeshift = None
            # Execution is simulated on the bar that starts now (market orders at its
            # open, limit and stop orders against its range), the same bar the Pandas
            # path reads with timeshift=-1. AlpacaBacktesting history returns finished
            # bars only in environment mode (the BotSpot path), so ask for the current
            # bar explicitly. The timestamp check below still rejects a bar that is not
            # current where the fill policy requires one (options). The fill never needs
            # bars from before the backtest window, so it does not reach back for them.
            execution_bar_kwargs["remove_incomplete_current_bar"] = False
            execution_bar_kwargs["_extend_history"] = False

        return timeshift, execution_bar_kwargs

    @staticmethod
    def _signed_package_limit(order_type, limit_price) -> Optional[float]:
        """Signed net limit per package unit: a debit is positive, a credit is negative."""
        kind = str(getattr(order_type, "value", order_type) or "").lower()
        if kind not in {"credit", "debit", "even"}:
            return None
        if kind == "even":
            return 0.0
        if limit_price is None:
            return None
        return -abs(float(limit_price)) if kind == "credit" else abs(float(limit_price))

    # ------------------------------------------------------------------
    # Fill prices for options: quote, trade, or a marked model estimate
    # ------------------------------------------------------------------
    # Option contracts trade thinly, so a contract often has no trade in the minute an order
    # should fill. Reusing an older trade as the fill price makes fills depend on whenever each
    # contract happened to print next, which for multi-leg orders meant legs filled minutes or
    # days apart. The rule is: a fill price always belongs to the fill bar.
    #   1. a real bid/ask stamped on that bar (ask for buys, bid for sells), else
    #   2. a real trade in that bar (the bar's open), else
    #   3. a Black-Scholes estimate: underlying price in that bar, volatility from a smile
    #      fitted across the expiration's recent trades when those contracts are in memory
    #      (see _chain_option_estimate_now), otherwise implied volatility backed out
    #      from the contract's most recent real trade (any age; if it never traded, the nearest
    #      strike with the same expiry and right). The estimate is used as computed and is
    #      marked price_source="estimated" in the trade log. An optional spread penalty
    #      (off by default) can be set with the environment variable below.
    OPTION_ESTIMATE_PENALTY_ENV = "LUMIBOT_BACKTEST_OPTION_ESTIMATE_PENALTY_PCT"
    OPTION_ESTIMATE_PENALTY_DEFAULT_PCT = 0.0
    OPTION_ESTIMATE_MIN_PENALTY = 0.01
    OPTION_IV_LOOKBACK_MINUTE_BARS = 1950  # about five regular sessions
    OPTION_IV_LOOKBACK_DAY_BARS = 30
    OPTION_IV_NEIGHBOR_STRIKES = 6

    def _option_estimate_penalty_pct(self) -> float:
        raw = os.environ.get(self.OPTION_ESTIMATE_PENALTY_ENV)
        if raw is None or str(raw).strip() == "":
            return self.OPTION_ESTIMATE_PENALTY_DEFAULT_PCT
        try:
            return max(0.0, float(raw))
        except (TypeError, ValueError):
            logger.warning(
                "Ignoring invalid %s=%r; using %s",
                self.OPTION_ESTIMATE_PENALTY_ENV,
                raw,
                self.OPTION_ESTIMATE_PENALTY_DEFAULT_PCT,
            )
            return self.OPTION_ESTIMATE_PENALTY_DEFAULT_PCT

    def _penalized_estimate(self, estimate: float, is_buy: bool) -> float:
        """The model value as computed, or with the optional penalty (buys pay more, sells receive less)."""
        pct = self._option_estimate_penalty_pct()
        if pct <= 0:
            return float(estimate)
        penalty = max(abs(estimate) * pct / 100.0, self.OPTION_ESTIMATE_MIN_PENALTY)
        return float(estimate + penalty) if is_buy else max(0.0, float(estimate - penalty))

    def _record_fill_price_source(self, source: Optional[str]) -> None:
        if not source:
            return
        counts = getattr(self, "_option_fill_price_counts", None)
        if counts is None:
            counts = {}
            self._option_fill_price_counts = counts
        counts[source] = counts.get(source, 0) + 1

    def _resolve_backing_data_obj(self, asset, quote=None, timestep=None):
        """Resolve the live backing `Data` object in `self.data_source._data_store` if present."""
        ds = getattr(self, "data_source", None)
        store = getattr(ds, "_data_store", None) if ds is not None else None
        if not isinstance(store, dict):
            return None
        lookup_asset = asset
        lookup_quote = quote
        if isinstance(asset, tuple) and len(asset) == 2:
            lookup_asset, lookup_quote = asset
        finder = getattr(ds, "find_asset_in_data_store", None)
        if callable(finder):
            for args in (
                (lookup_asset, lookup_quote, timestep),
                (lookup_asset, lookup_quote),
            ):
                try:
                    key = finder(*args)
                    if key is not None and key in store:
                        return store[key]
                except TypeError:
                    continue
                except Exception:
                    break
        build_keys = getattr(ds, "_build_dataset_keys", None)
        if callable(build_keys):
            try:
                q_for = lookup_quote if lookup_quote is not None else Asset("USD", asset_type=Asset.AssetType.FOREX)
                ts = str(timestep or getattr(ds, "_timestep", "minute") or "minute")
                for ck in build_keys(lookup_asset, q_for, ts, getattr(ds, "exchange", None)):
                    if ck in store:
                        return store[ck]
            except Exception:
                pass
        return None

    def _is_forming_open_fabricated(self, asset, quote, bar_dt, *, dobj=None, timestep=None) -> bool:
        """Return True when *bar_dt* is a forming intraday bar whose `open` was fabricated from `close`."""
        from lumibot.entities import data as _data_mod

        if dobj is None and not getattr(_data_mod, "_ANY_DATA_HAS_FABRICATED_OPEN", False):
            return False
        target = dobj if dobj is not None else self._resolve_backing_data_obj(asset, quote, timestep=timestep)
        if (
            target is None
            or not getattr(target, "_open_fabricated_by_ns", None)
            or getattr(target, "timestep", None) == "day"
        ):
            return False
        try:
            pos = target.get_iter_count(bar_dt)
            if (
                pos is not None
                and pos >= 0
                and target._open_is_fabricated_at(pos)
                and target._intraday_state_at(pos, self.datetime) == "forming"
            ):
                return True
        except Exception:
            pass
        return False

    def _requires_exact_intraday_bar_match(
        self,
        order: Optional[Order],
        dobj,
        *,
        bar_ns: Optional[int] = None,
        timestep: Optional[str] = None,
    ) -> bool:
        """Return True when a mismatched intraday execution bar (`bar_ts != sim_ts`) must defer
        the order instead of falling back to an earlier candle.

        This decision is strictly causal (never inspects future bars):
        1. Any native multi-minute/multi-hour bar series (`5min`, `15min`, etc.).
        2. Any futures/cont_future or 24/7 crypto intraday series.
        3. Any stock/index/forex/option intraday series (deferring premarket, mid-session, and
           after-close orders to the next eligible observation instead of filling on past bars)."""
        asset = getattr(order, "asset", None) if order is not None else None
        quote = getattr(order, "quote", None) if order is not None else None
        if self._is_native_multiminute_data(dobj, asset=asset, quote=quote, timestep=timestep):
            return True
        asset_type = (
            self._normalize_asset_type(getattr(asset, "asset_type", ""))
            if asset is not None
            else ""
        )
        if asset_type in {"future", "cont_future", "crypto"}:
            return True
        target = dobj if dobj is not None else (
            self._resolve_backing_data_obj(asset, quote, timestep=timestep) if asset is not None else None
        )
        if target is None or getattr(target, "timestep", None) == "day":
            return False
        if bar_ns is not None and getattr(self, "datetime", None) is not None:
            ds_end = getattr(getattr(self, "data_source", None), "datetime_end", None)
            if ds_end is not None and not getattr(target, "_has_calendar_padding", False):
                end_cmp, sim_cmp = self._coerce_timestamps_for_execution_check(ds_end, self.datetime)
                if sim_cmp is not None and end_cmp is not None and sim_cmp >= end_cmp:
                    return False
            return True
        return False

    def _is_native_multiminute_data(
        self,
        dobj,
        *,
        asset=None,
        quote=None,
        timestep=None,
    ) -> bool:
        """Return True when the backing intraday series has a multi-minute (or multi-hour)
        native cadence where missing candles must defer fills to the next observed bar
        instead of falling back to an earlier candle."""
        target = dobj if dobj is not None else (
            self._resolve_backing_data_obj(asset, quote, timestep=timestep) if asset is not None else None
        )
        if target is not None:
            if getattr(target, "timestep", None) == "day":
                return False
            try:
                native_qty = int(getattr(target, "_native_timestep_quantity", 1) or 1)
            except Exception:
                native_qty = 1
            native_unit = str(getattr(target, "_native_timestep_unit", "") or "").strip().lower()
            if native_qty > 1 and native_unit in {"minute", "hour"}:
                return True
            causal_fn = getattr(target, "_causal_bar_length_ns_at", None)
            if callable(causal_fn) and getattr(target, "timestep", None) == "minute":
                try:
                    if int(causal_fn(self.datetime) or 0) > 60_000_000_000:
                        return True
                except Exception:
                    pass
        if timestep is not None:
            try:
                qty, unit = parse_timestep_qty_and_unit(timestep)
                if unit in {"minute", "hour"} and int(qty) > 1:
                    return True
            except Exception:
                pass
        return False

    def _bar_is_forming_at_now(self, asset, quote, bar_dt, *, dobj=None, timestep=None) -> bool:
        """Return True if the intraday bar stamped *bar_dt* is still forming at `self.datetime`."""
        target = dobj if dobj is not None else self._resolve_backing_data_obj(asset, quote, timestep=timestep)
        if target is None or getattr(target, "timestep", None) == "day":
            return False
        try:
            pos = target.get_iter_count(bar_dt)
            if pos is not None and pos >= 0:
                if target._intraday_state_at(pos, self.datetime) != "forming":
                    return False
                ds_end = getattr(getattr(self, "data_source", None), "datetime_end", None)
                asset_type = self._normalize_asset_type(getattr(asset, "asset_type", ""))
                if (
                    ds_end is not None
                    and asset_type not in {"future", "cont_future", "crypto"}
                    and not getattr(target, "_has_calendar_padding", False)
                ):
                    end_cmp, sim_cmp = self._coerce_timestamps_for_execution_check(ds_end, self.datetime)
                    causal_fn = getattr(target, "_causal_bar_length_ns_at", None)
                    if (
                        sim_cmp is not None
                        and end_cmp is not None
                        and sim_cmp >= end_cmp
                        and callable(causal_fn)
                        and int(causal_fn(self.datetime) or 0) < 0
                    ):
                        return False
                return True
        except Exception:
            pass
        return False

    def _strategy_step_ns(self, strategy) -> int:
        """Return the strategy's iteration cadence in nanoseconds (default 60s)."""
        raw = getattr(strategy, "sleeptime", None) if strategy is not None else None
        if raw is None:
            return 60_000_000_000
        try:
            from lumibot.strategies.strategy_executor import StrategyExecutor

            secs = float(StrategyExecutor._sleeptime_to_seconds(raw))
            if math.isfinite(secs) and secs > 0:
                return int(round(secs * 1_000_000_000))
        except Exception:
            pass
        return 60_000_000_000

    def _intraday_range_is_forming(
        self,
        order: Order,
        strategy,
        bar_dt,
        *,
        dobj=None,
        timestep=None,
    ) -> tuple[bool, bool, Any, Optional[int]]:
        """Return ``(is_forming_range, is_known_duration, target_data, bar_start_ns)``.

        When a strategy runs on a finer cadence than the bar duration (or on an undeclared first
        candle whose duration is not yet causally knowable before the backtest ends), exposing
        the candle's eventual high/low immediately at bar open leaks future intrabar prices to
        mid-bar strategy iterations. Keep opening-price fills at open and withhold range-only
        touches until the candle completes.
        """
        # Perpetual liquidation checks evaluate the current bar's mark price at the end of
        # `process_pending_orders`; do not withhold the bar's range from a reducing perpetual
        # protective order while `_defer_perpetual_liquidation` is gating stop-before-liquidation.
        if (
            getattr(self, "_defer_perpetual_liquidation", False)
            and getattr(getattr(order, "asset", None), "asset_type", None) == Asset.AssetType.CRYPTO_FUTURE
        ):
            return False, False, None, None
        target = dobj if dobj is not None else self._resolve_backing_data_obj(
            order.asset, order.quote, timestep=timestep
        )
        if target is None or getattr(target, "timestep", None) == "day":
            return False, False, None, None
        causal_fn = getattr(target, "_causal_bar_length_ns_at", None)
        if not callable(causal_fn):
            return False, False, None, None
        bar_ts, sim_ts = self._coerce_timestamps_for_execution_check(bar_dt, self.datetime)
        if bar_ts is None or sim_ts is None:
            return False, False, None, None
        try:
            bar_start_ns = int(bar_ts.as_unit("ns").value) if hasattr(bar_ts, "as_unit") else int(bar_ts.value)
            sim_ns = int(sim_ts.as_unit("ns").value) if hasattr(sim_ts, "as_unit") else int(sim_ts.value)
            bar_len_ns = int(causal_fn(self.datetime) or 0)
        except Exception:
            return False, False, None, None
        step_ns = self._strategy_step_ns(strategy)
        if bar_len_ns > 0:
            bar_end_ns = bar_start_ns + bar_len_ns
            if bar_start_ns <= sim_ns < bar_end_ns and (sim_ns + step_ns) < bar_end_ns:
                return True, True, target, bar_start_ns
            return False, True, target, bar_start_ns
        if bar_len_ns < 0 and bar_start_ns <= sim_ns:
            ds_end = getattr(getattr(self, "data_source", None), "datetime_end", None)
            if ds_end is not None:
                _, end_ts = self._coerce_timestamps_for_execution_check(bar_dt, ds_end)
                if end_ts is not None:
                    end_ns = int(end_ts.as_unit("ns").value) if hasattr(end_ts, "as_unit") else int(end_ts.value)
                    if (sim_ns + step_ns) >= end_ns:
                        return False, False, target, bar_start_ns
            return True, False, target, bar_start_ns
        return False, False, target, bar_start_ns

    def _resolve_deferred_closed_bar(self, data_obj, bar_start_ns: int):
        """Return ``(dt, open, high, low, close, volume)`` once a deferred forming bar has closed."""
        if data_obj is None or bar_start_ns is None:
            return None
        try:
            idx_ns = getattr(data_obj, "_index_values_ns", None)
            if idx_ns is None or len(idx_ns) == 0:
                return None
            pos = int(np.searchsorted(idx_ns, bar_start_ns, side="left"))
            if pos >= len(idx_ns) or int(idx_ns[pos]) != int(bar_start_ns):
                return None
            if data_obj._intraday_state_at(pos, self.datetime) != "closed":
                return None
            df = getattr(data_obj, "df", None)
            if df is None or pos >= len(df):
                return None
            row_dt = df.index[pos]
            open_v = df["open"].iat[pos]
            high_v = df["high"].iat[pos]
            low_v = df["low"].iat[pos]
            close_v = df["close"].iat[pos]
            vol_v = df["volume"].iat[pos] if "volume" in df.columns else 0
            return (row_dt, open_v, high_v, low_v, close_v, vol_v)
        except Exception:
            return None

    def _evaluate_resting_order_on_bar(self, order: Order, simple_side: str, open_, high, low):
        """Evaluate a resting LIMIT/STOP/STOP_LIMIT/TRAIL order against a completed bar's OHLC."""
        if order.order_type == Order.OrderType.LIMIT:
            price = self.limit_order(order.limit_price, simple_side, open_, high, low)
            if (
                price is not None
                and not self._limit_fills_at_open(order, open_)
                and self._linked_exit_fill_price(order, open_, high, low, want_limit=False) is not None
            ):
                return None
            return price
        if order.order_type == Order.OrderType.STOP:
            price = self.stop_order(order.stop_price, simple_side, open_, high, low)
            if price is not None and self._linked_exit_fill_price(
                order, open_, high, low, want_limit=True, at_open_only=True
            ) is not None:
                return None
            return price
        if order.order_type == Order.OrderType.STOP_LIMIT:
            if not order.price_triggered:
                price = self.stop_order(order.stop_price, simple_side, open_, high, low)
                if price is not None and self._linked_exit_fill_price(
                    order, open_, high, low, want_limit=True, at_open_only=True
                ) is not None:
                    return None
                if price is not None:
                    price = self.limit_order(order.limit_price, simple_side, price, high, low)
                    order.price_triggered = True
                return price
            return self.limit_order(order.limit_price, simple_side, open_, high, low)
        if order.order_type == Order.OrderType.TRAIL:
            price = None
            current_trail_stop_price = order.get_current_trail_stop_price()
            if current_trail_stop_price:
                price = self.stop_order(current_trail_stop_price, simple_side, open_, high, low)
                if price is not None and self._linked_exit_fill_price(
                    order, open_, high, low, want_limit=True, at_open_only=True
                ) is not None:
                    price = None
            if order.is_sell_order():
                if high is not None and not self._is_invalid_price(high):
                    order.update_trail_stop_price(high)
            elif order.is_buy_order():
                if low is not None and not self._is_invalid_price(low):
                    order.update_trail_stop_price(low)
            return price
        return None

    def _recent_bars_live_sig(self, asset, quote, timestep: str, length: int = 2, *, target_ts=None):
        """Return `(sig, strong_refs)` for the live backing `Data` object & full window of OHLC
        cells scanned by `_recent_real_bars(..., length)` (plus any anchored `target_ts` window)
        so per-bar memos invalidate immediately on same-bar store/frame/cell edits at ANY row
        in the window (both CoW False and True)."""
        ds = getattr(self, "data_source", None)
        store = getattr(ds, "_data_store", None) if ds is not None else None
        dobj = self._resolve_backing_data_obj(asset, quote, timestep=timestep)
        if dobj is None:
            rev = getattr(ds, "_data_store_revision", 0) if ds is not None else 0
            return (None, len(store) if isinstance(store, dict) else -1, rev), None
        df_obj = getattr(dobj, "df", None)
        if not isinstance(df_obj, pd.DataFrame):
            return (id(dobj), None), (dobj,)
        if not self._datalines_match_live_df(dobj):
            return None, None
        mgr = getattr(df_obj, "_mgr", None)
        blocks = getattr(mgr, "blocks", None) if mgr is not None else None
        bvals = tuple(b.values for b in blocks) if blocks is not None else None
        block_ids = tuple(id(v) for v in bvals) if bvals is not None else None
        pos = None
        window_digest = None
        now_dt = getattr(self, "datetime", None)
        if now_dt is not None:
            try:
                pos = dobj.get_iter_count(now_dt)
                if pos is not None and 0 <= pos < len(df_obj):
                    hi = min(len(df_obj), pos + 1)
                    dobj_ts = getattr(dobj, "timestep", "minute")
                    ts_mult = 1440 if (timestep == "day" and dobj_ts == "minute") else (60 if (timestep == "hour" and dobj_ts == "minute") else 1)
                    win_len = max(4, (int(length) + 2) * ts_mult)
                    lo = max(0, hi - win_len)
                    ranges = [(lo, hi)]
                    if target_ts is not None:
                        t_pos = dobj.get_iter_count(target_ts)
                        if t_pos is not None and 0 <= t_pos < len(df_obj):
                            t_lo = max(0, t_pos - 5)
                            t_hi = min(len(df_obj), t_pos + 2)
                            if t_lo < lo:
                                ranges.append((t_lo, min(t_hi, lo)))
                    sync_row = getattr(dobj, "_sync_tz_timestamp_row", None)
                    has_ext = bool(getattr(dobj, "_ext_dl_baseline", None))
                    if callable(sync_row) and has_ext:
                        for r_lo, r_hi in ranges:
                            for p_sync in range(r_lo, r_hi):
                                sync_row(p_sync)
                    elif callable(sync_row):
                        sync_row(pos)
                    dl_map = dobj.datalines
                    h = hashlib.blake2b(digest_size=16)
                    for cname in ("open", "high", "low", "close", "volume", "bar_is_observed", "missing", "bar_timestamp"):
                        de = dl_map.get(cname)
                        if de is None:
                            h.update(b"\x00")
                            continue
                        arr = de.dataline
                        for r_lo, r_hi in ranges:
                            end_i = min(r_hi, len(arr))
                            if r_lo >= end_i:
                                h.update(b"\x01")
                                continue
                            sub = arr[r_lo:end_i]
                            if isinstance(sub, np.ndarray) and sub.dtype.kind in ("f", "i", "u", "b"):
                                h.update(np.ascontiguousarray(sub).tobytes())
                            elif isinstance(sub, np.ndarray) and sub.dtype.kind == "M":
                                h.update(np.ascontiguousarray(sub.view("int64")).tobytes())
                            else:
                                for v in sub:
                                    if v is None:
                                        h.update(b"N;")
                                    else:
                                        try:
                                            if pd.isna(v):
                                                h.update(b"N;")
                                                continue
                                        except Exception:
                                            pass
                                        h.update(repr(v).encode("utf-8", errors="ignore"))
                                        h.update(b";")
                    window_digest = (tuple(ranges), h.digest())
            except Exception:
                return None, None
        sig = (
            id(dobj),
            id(df_obj),
            len(df_obj),
            id(df_obj.index),
            tuple(df_obj.columns),
            block_ids,
            pos,
            window_digest,
        )
        strong_refs = (dobj, df_obj, df_obj.index, df_obj.columns, bvals)
        return sig, strong_refs

    def _recent_real_bars(self, asset, quote, length: int, *, allow_extend_history: bool = False):
        """Recent bars up to and including the current bar, padding rows dropped.

        Returns a frame indexed by tz-aware bar start, or None. Nothing after the current
        backtest time is returned.

        The answer for one (asset, quote, length) is cached per bar while the live backing
        Data object and its full window of OHLC cells remain unchanged, and invalidates
        immediately on same-bar store/frame/cell edits.
        """
        timestep = str(getattr(self.data_source, "_timestep", "minute"))
        now_key = self.datetime
        memo = getattr(self, "_recent_real_bars_memo", None)
        if memo is None or memo[0] != now_key:
            memo = (now_key, {})
            self._recent_real_bars_memo = memo
        try:
            key = (
                (asset, quote, int(length), timestep, "ext")
                if allow_extend_history
                else (asset, quote, int(length), timestep)
            )
            hit = memo[1].get(key)
        except TypeError:  # an unhashable asset: no reuse
            key, hit = None, None
        hit_anchor = hit[3] if (hit is not None and len(hit) > 3) else None
        live_sig, live_refs = self._recent_bars_live_sig(asset, quote, timestep, length=length, target_ts=hit_anchor)
        if hit is not None and live_sig is not None and hit[1] == live_sig:
            val = hit[0]
            return None if val is _NO_RECENT_BARS else val
        frame, cacheable = self._read_recent_real_bars(
            asset, quote, length, timestep, allow_extend_history=allow_extend_history
        )
        if key is not None and cacheable:
            anchor_ts = frame.index[0] if (frame is not None and len(frame) > 0) else None
            if anchor_ts is not None and anchor_ts != hit_anchor:
                post_sig, post_refs = self._recent_bars_live_sig(
                    asset, quote, timestep, length=length, target_ts=anchor_ts
                )
            else:
                post_sig, post_refs = (
                    (live_sig, live_refs)
                    if live_sig is not None
                    else self._recent_bars_live_sig(asset, quote, timestep, length=length, target_ts=anchor_ts)
                )
            if post_sig is not None:
                memo[1][key] = (_NO_RECENT_BARS if frame is None else frame, post_sig, post_refs, anchor_ts)
        return frame

    def _read_recent_real_bars(
        self, asset, quote, length: int, timestep: str, *, allow_extend_history: bool = False
    ):
        lookup_asset = asset if getattr(asset, "asset_type", None) != "crypto" else (asset, quote)
        source_name = str(getattr(self.data_source, "SOURCE", "") or "").upper()
        try:
            if source_name in {"CCXT", "YAHOO", "ALPACA", "DATABENTO", "DATABENTO_POLARS"}:
                timeshift, kwargs = self._execution_bar_request(source_name)
                if allow_extend_history and bool(getattr(self.data_source, "_history_before_start", False)):
                    kwargs.pop("_extend_history", None)
                bars = self.data_source.get_historical_prices(
                    asset=lookup_asset, length=max(1, int(length)), quote=quote, timeshift=timeshift, **kwargs
                )
            else:
                bars = self.data_source.get_historical_prices(
                    asset=lookup_asset, length=max(3, int(length) + 1), quote=quote, timeshift=-1, timestep=timestep
                )
        except Exception:
            return None, False
        df = getattr(bars, "df", None)
        if df is None or df.empty:
            return None, True
        now = pd.Timestamp(self.datetime)
        index = pd.DatetimeIndex(df.index)
        if index.tz is None:
            index = safe_tz_localize(index, now.tz or "America/New_York")
        if now.tz is None:
            now = safe_tz_localize(now, index.tz)
        frame = df.copy()
        frame.index = index.tz_convert(now.tz)
        if "bar_is_observed" in frame.columns:
            observed = frame["bar_is_observed"].map(lambda v: True if v != v else bool(v))
            frame = frame[observed.astype(bool)]
        if timestep == "day":
            frame = frame[[ts.date() <= now.date() for ts in frame.index]]
        else:
            frame = frame[safe_tz_floor(frame.index, "min") <= safe_tz_floor(now, "min")]
        return (frame if not frame.empty else None), True

    def _bar_matches_now(self, ts) -> bool:
        now = pd.Timestamp(self.datetime)
        ts = pd.Timestamp(ts)
        if now.tz is None and ts.tz is not None:
            now = safe_tz_localize(now, ts.tz)
        elif now.tz is not None and ts.tz is not None:
            ts = ts.tz_convert(now.tz)
        if str(getattr(self.data_source, "_timestep", "minute")) == "day":
            return ts.date() == now.date()
        if ts.tzinfo is not None and now.tzinfo is not None:
            return (ts.value // 60_000_000_000) == (now.value // 60_000_000_000)
        return safe_tz_floor(ts, "min") == safe_tz_floor(now, "min")

    def _bars_match_now(self, index) -> np.ndarray:
        """``_bar_matches_now`` for every timestamp of an index at once (same rule, one pass)."""
        index = pd.DatetimeIndex(index)
        if len(index) == 0:
            return np.zeros(0, dtype=bool)
        now = pd.Timestamp(self.datetime)
        if index.tz is not None:
            if now.tz is None:
                now = safe_tz_localize(now, index.tz)
            else:
                index = index.tz_convert(now.tz)
        elif now.tz is not None:
            # Naive bar times against an aware clock: the scalar rule compares them as given.
            return np.array([self._bar_matches_now(ts) for ts in index], dtype=bool)
        if str(getattr(self.data_source, "_timestep", "minute")) == "day":
            target = now.date()
            return np.array([d == target for d in index.date], dtype=bool)
        if index.tz is not None and now.tzinfo is not None:
            try:
                ns_index = index.as_unit("ns")
            except (AttributeError, TypeError):
                ns_index = index
            except Exception:
                ns_index = None
            if ns_index is not None:
                return np.asarray((ns_index.asi8 // 60_000_000_000) == (now.value // 60_000_000_000), dtype=bool)
        return np.asarray(safe_tz_floor(index, "min") == safe_tz_floor(now, "min"), dtype=bool)

    def _current_broker_datetime_ns(self) -> Optional[int]:
        dt = self.datetime
        if dt is None or getattr(dt, "tzinfo", None) is None:
            return None
        cached = getattr(self, "_cached_broker_dt_ns", None)
        if cached is not None and (
            cached[0] is dt
            or (
                cached[0] == dt
                and getattr(cached[0], "fold", 0) == getattr(dt, "fold", 0)
                and cached[0].utcoffset() == dt.utcoffset()
            )
        ):
            return cached[1]
        ns = int(pd.Timestamp(dt).value)
        self._cached_broker_dt_ns = (dt, ns)
        return ns

    def _leg_bar_open_now(self, leg) -> Optional[float]:
        """Open of a real (observed) bar starting at the current backtest time, else None.

        Calendar padding rows (forward-filled copies of an earlier print) are never used.
        """
        # PERF: minute feeds that expose raw numpy arrays (e.g. AlpacaBacktesting) resolve
        # the current-minute bar open directly without building a Bars object, copying a
        # DataFrame, or running DatetimeIndex.floor("min") on every get_quote() call.
        # Request length=3 so the cached tuple is shared with option_marks_for_valuation().
        if str(getattr(self.data_source, "_timestep", "minute")) == "minute":
            now_ns = self._current_broker_datetime_ns()
            if now_ns is not None:
                minute_bucket = now_ns // 60_000_000_000
                arrays_full = self._valuation_arrays_full(leg.asset, leg.quote, 3, minute_bucket)
                if arrays_full is not None:
                    stamps, opens, _closes = arrays_full
                    if len(stamps) == 0 or (int(stamps[-1]) // 60_000_000_000) != minute_bucket:
                        return None
                    if self._is_forming_open_fabricated(
                        leg.asset, leg.quote, pd.Timestamp(int(stamps[-1]), tz="UTC")
                    ):
                        return None
                    raw_open = opens[-1].item() if hasattr(opens[-1], "item") else opens[-1]
                    price = self._coerce_price(raw_open)
                    if price is None or self._is_invalid_price(price):
                        return None
                    return float(price)

        frame = self._recent_real_bars(leg.asset, leg.quote, 2)
        if frame is None or not self._bar_matches_now(frame.index[-1]):
            return None
        if self._is_forming_open_fabricated(leg.asset, leg.quote, frame.index[-1]):
            return None
        price = self._coerce_price(frame["open"].iloc[-1])
        if price is None or self._is_invalid_price(price):
            return None
        return float(price)

    def _quote_price_now(self, order) -> Optional[float]:
        prev_suppress = getattr(self, "_suppress_synthetic_option_quote", False)
        self._suppress_synthetic_option_quote = True
        try:
            quote = self.get_quote(order.asset, quote=order.quote, exchange=getattr(order, "exchange", None))
        except Exception:
            return None
        finally:
            self._suppress_synthetic_option_quote = prev_suppress
        if quote is None or not self._quote_matches_current_execution_bar(quote, order):
            return None
        raw_meta = getattr(quote, "raw_data", None)
        if isinstance(raw_meta, dict) and raw_meta.get("synthetic_quote"):
            return None
        price = self._coerce_price(getattr(quote, "ask" if order.is_buy_order() else "bid", None))
        if price is None or self._is_invalid_price(price):
            return None
        try:
            price = float(price)
        except (TypeError, ValueError):
            return None
        return price if math.isfinite(price) else None

    def _option_underlying_asset(self, asset):
        underlying = getattr(asset, "underlying_asset", None)
        if underlying is not None:
            return underlying
        return Asset(symbol=asset.symbol, asset_type=Asset.AssetType.STOCK)

    def _option_years_to_expiry(self, asset, when) -> Optional[float]:
        expiration = getattr(asset, "expiration", None)
        if expiration is None:
            return None
        exp_key = (expiration.year, expiration.month, expiration.day)
        exp_cache = getattr(self, "_option_expiry_close_ns_cache", None)
        if exp_cache is None:
            exp_cache = {}
            self._option_expiry_close_ns_cache = exp_cache
        expiry_close_ns = exp_cache.get(exp_key)
        if expiry_close_ns is None:
            expiry_close = safe_tz_localize(
                pd.Timestamp(datetime(exp_key[0], exp_key[1], exp_key[2], 16, 0)),
                "America/New_York",
            )
            expiry_close_ns = int(expiry_close.value)
            if len(exp_cache) > 4096:
                exp_cache.clear()
            exp_cache[exp_key] = expiry_close_ns

        if getattr(when, "tzinfo", None) is not None:
            if when is self.datetime or when == self.datetime:
                when_ns = self._current_broker_datetime_ns()
            else:
                when_ns = int(pd.Timestamp(when).value)
        else:
            when_ns = int(safe_tz_localize(pd.Timestamp(when), "America/New_York").value)
        if when_ns is None:
            when_ns = int(safe_tz_localize(pd.Timestamp(when), "America/New_York").value)
        seconds = (expiry_close_ns - when_ns) / 1e9
        if seconds <= 0:
            return None
        return seconds / (365.0 * 86400.0)

    # The newest real trade is looked for in the newest few bars first, then in the full
    # lookback. The newest few bars are the newest part of the full lookback, so the answer is
    # the same; a contract that traded recently no longer needs (and on data sources that load
    # history lazily, no longer loads) a week of bars.
    OPTION_IV_FIRST_LOOK_MINUTE_BARS = 60
    OPTION_IV_FIRST_LOOK_DAY_BARS = 5

    def _last_real_trade(self, asset, quote, before_now: bool = True, allow_extend_history: bool = False):
        timestep = str(getattr(self.data_source, "_timestep", "minute"))
        source_name = str(getattr(self.data_source, "SOURCE", "") or "").upper()
        is_alpaca_minute_option = (
            source_name == "ALPACA"
            and timestep != "day"
            and str(getattr(asset, "asset_type", "") or "").lower() == "option"
        )
        if timestep == "day":
            lookbacks = (self.OPTION_IV_FIRST_LOOK_DAY_BARS, self.OPTION_IV_LOOKBACK_DAY_BARS)
        elif is_alpaca_minute_option:
            # Alpaca minute option frames store sparse real trade prints only (never reindexed or
            # zero-filled), so probing 2 bars first returns the latest print before `now` without
            # forcing a multi-month backfill whenever an option has < 60 prints in the lookup month.
            lookbacks = (2, self.OPTION_IV_FIRST_LOOK_MINUTE_BARS, self.OPTION_IV_LOOKBACK_MINUTE_BARS)
        else:
            lookbacks = (self.OPTION_IV_FIRST_LOOK_MINUTE_BARS, self.OPTION_IV_LOOKBACK_MINUTE_BARS)
        for lookback in sorted(set(int(n) for n in lookbacks if n)):
            if allow_extend_history:
                try:
                    frame = self._recent_real_bars(asset, quote, lookback, allow_extend_history=True)
                except TypeError:
                    frame = self._recent_real_bars(asset, quote, lookback)
            else:
                frame = self._recent_real_bars(asset, quote, lookback)
            if frame is None:
                if lookback == max(lookbacks):
                    return None
                continue
            if before_now:
                frame = frame[~self._bars_match_now(frame.index)]
            resolver = getattr(self, "_resolve_backing_data_obj", None)
            backing_dobj = (
                resolver(asset, quote, timestep=timestep)
                if before_now and timestep != "day" and callable(resolver)
                else None
            )
            for ts, close in zip(reversed(frame.index), reversed(frame["close"].tolist())):
                if (
                    backing_dobj is not None
                    and getattr(backing_dobj, "timestep", None) != "day"
                ):
                    try:
                        b_pos = backing_dobj.get_iter_count(ts)
                        if (
                            b_pos is not None
                            and b_pos >= 0
                            and backing_dobj._intraday_state_at(b_pos, self.datetime) == "forming"
                        ):
                            continue
                    except Exception:
                        pass
                price = self._coerce_price(close)
                if price is not None and not self._is_invalid_price(price) and float(price) > 0:
                    return ts, float(price)
        return None

    def _read_underlying_reference_bars(self, underlying, quote, lookback: int, timestep: str, target_ts=None):
        """Read underlying bars for option-IV lookup, anchored to ``target_ts`` when older than the initial window.

        Uses the same no-lookahead <= now filtering as ``_read_recent_real_bars``, drops
        ``_extend_history=False`` when the data source supports ``history_before_start`` (so a
        day-1 option trade from just before ``datetime_start`` can resolve its matching underlying
        close), anchors Alpaca reads directly to ``target_ts`` via ``timeshift`` (or widens daily
        lookback on other sources) when an illiquid option's last print is older than 30 underlying
        sessions, and clamps ``length`` cleanly when a short explicit-config window holds fewer bars.
        """
        now_key = self.datetime
        now = pd.Timestamp(self.datetime)
        target = pd.Timestamp(target_ts) if target_ts is not None else None
        if target is not None:
            if now.tz is not None and target.tz is None:
                target = safe_tz_localize(target, now.tz)
            elif now.tz is not None and target.tz is not None:
                target = target.tz_convert(now.tz)
            elif now.tz is None and target.tz is not None:
                now = safe_tz_localize(now, target.tz)
        gap_td = max(pd.Timedelta(0), now - target) if target is not None else pd.Timedelta(0)

        memo = getattr(self, "_recent_real_bars_memo", None)
        if memo is None or memo[0] != now_key:
            memo = (now_key, {})
            self._recent_real_bars_memo = memo
        try:
            target_key = int(target.value) if target is not None else None
            cache_key = (underlying, quote, int(lookback), timestep, "ref", target_key)
            hit = memo[1].get(cache_key)
        except TypeError:
            cache_key, hit = None, None
        ref_sig, ref_refs = self._recent_bars_live_sig(underlying, quote, timestep, length=lookback, target_ts=target)
        if hit is not None and ref_sig is not None and hit[1] == ref_sig:
            val = hit[0]
            return None if val is _NO_RECENT_BARS else val

        lookup_asset = underlying if getattr(underlying, "asset_type", None) != "crypto" else (underlying, quote)
        source_name = str(getattr(self.data_source, "SOURCE", "") or "").upper()
        allow_extend = bool(getattr(self.data_source, "_history_before_start", False))

        anchor_alpaca = source_name == "ALPACA" and target is not None and gap_td > pd.Timedelta(0)
        if anchor_alpaca:
            req_len = min(max(1, int(lookback)), 5)
        elif timestep == "day" and target is not None and gap_td > pd.Timedelta(0):
            gap_days = int(math.ceil(gap_td.total_seconds() / 86400.0)) + 5
            req_len = max(int(lookback), min(self.OPTION_IV_LOOKBACK_MINUTE_BARS, gap_days))
        else:
            req_len = max(1, int(lookback))

        def _fetch(fetch_len: int):
            if source_name in {"CCXT", "YAHOO", "ALPACA", "DATABENTO", "DATABENTO_POLARS"}:
                timeshift, kwargs = self._execution_bar_request(source_name)
                if allow_extend:
                    kwargs.pop("_extend_history", None)
                if anchor_alpaca:
                    timeshift = gap_td.to_pytimedelta()
                return self.data_source.get_historical_prices(
                    asset=lookup_asset, length=max(1, int(fetch_len)), quote=quote, timeshift=timeshift, **kwargs
                )
            return self.data_source.get_historical_prices(
                asset=lookup_asset, length=max(3, int(fetch_len) + 1), quote=quote, timeshift=-1, timestep=timestep
            )

        bars = None
        for _ in range(8):
            try:
                bars = _fetch(req_len)
                break
            except ValueError as exc:
                # Short explicit-config windows can hold fewer bars than the full IV lookback.
                # Clamp to the reported available bar count (or halve) so we still use the
                # real bars that exist in the window instead of dropping synthetic pricing.
                msg = str(exc)
                if "not found in the dataset" in msg or "exceeds the dataset range" in msg:
                    break
                next_len = None
                if "only " in msg and " available" in msg:
                    try:
                        avail = int(msg.split("only ", 1)[1].split(" ", 1)[0])
                        if 0 < avail < req_len:
                            next_len = avail
                    except (TypeError, ValueError):
                        next_len = None
                if next_len is None and req_len > 1:
                    next_len = max(1, req_len // 2)
                if next_len is None or next_len >= req_len:
                    break
                req_len = next_len
            except Exception:
                return None

        df = getattr(bars, "df", None)
        if df is None or df.empty:
            if cache_key is not None:
                post_sig, post_refs = (
                    (ref_sig, ref_refs)
                    if ref_sig is not None
                    else self._recent_bars_live_sig(underlying, quote, timestep, length=lookback, target_ts=target)
                )
                if post_sig is not None:
                    memo[1][cache_key] = (_NO_RECENT_BARS, post_sig, post_refs)
            return None
        index = pd.DatetimeIndex(df.index)
        if index.tz is None:
            index = safe_tz_localize(index, now.tz or "America/New_York")
        if now.tz is None:
            now = safe_tz_localize(now, index.tz)
        frame = df.copy()
        frame.index = index.tz_convert(now.tz)
        if "bar_is_observed" in frame.columns:
            observed = frame["bar_is_observed"].map(lambda v: True if v != v else bool(v))
            frame = frame[observed.astype(bool)]
        if timestep == "day":
            frame = frame[[t.date() <= now.date() for t in frame.index]]
        else:
            frame = frame[safe_tz_floor(frame.index, "min") <= safe_tz_floor(now, "min")]
        result = frame if not frame.empty else None
        if cache_key is not None:
            post_sig, post_refs = (
                (ref_sig, ref_refs)
                if ref_sig is not None
                else self._recent_bars_live_sig(underlying, quote, timestep, length=lookback, target_ts=target)
            )
            if post_sig is not None:
                memo[1][cache_key] = (_NO_RECENT_BARS if result is None else result, post_sig, post_refs)
        return result

    def _underlying_price_at(self, underlying, quote, ts) -> Optional[float]:
        timestep = str(getattr(self.data_source, "_timestep", "minute"))
        lookback = (
            self.OPTION_IV_LOOKBACK_DAY_BARS
            if timestep == "day"
            else self.OPTION_IV_LOOKBACK_MINUTE_BARS
        )
        frame = self._recent_real_bars(underlying, quote, lookback)
        ts_val = pd.Timestamp(ts)
        resolver = getattr(self, "_resolve_backing_data_obj", None)
        und_dobj = (
            None
            if timestep == "day" or not callable(resolver)
            else resolver(underlying, quote, timestep=timestep)
        )

        def _extract_prior(bars_frame):
            if bars_frame is None or bars_frame.empty:
                return None
            target = ts_val
            if target.tz is not None and bars_frame.index.tz is not None:
                target = target.tz_convert(bars_frame.index.tz)
            elif target.tz is None and bars_frame.index.tz is not None:
                target = safe_tz_localize(target, bars_frame.index.tz)
            prior = bars_frame[bars_frame.index <= target]
            if prior.empty:
                return None
            if und_dobj is not None and getattr(und_dobj, "timestep", None) != "day":
                keep_u = [
                    not self._bar_is_forming_at_now(underlying, quote, t, dobj=und_dobj)
                    for t in prior.index
                ]
                if not all(keep_u):
                    prior = prior[keep_u]
                    if prior.empty:
                        return None
            price = self._coerce_price(prior["close"].iloc[-1])
            return None if price is None or self._is_invalid_price(price) else float(price)

        price = _extract_prior(frame)
        if price is not None:
            return price
        ref_frame = self._read_underlying_reference_bars(underlying, quote, lookback, timestep, target_ts=ts_val)
        return _extract_prior(ref_frame)

    def _neighbor_option_strikes(self, asset) -> list:
        underlying = self._option_underlying_asset(asset)
        try:
            chains = self.data_source.get_chains(underlying)
        except Exception:
            return []
        try:
            by_right = (chains or {}).get("Chains", {}) if isinstance(chains, dict) else chains["Chains"]
            side = by_right.get(str(asset.right).upper()) or by_right.get(str(asset.right).lower()) or {}
            expiration = asset.expiration
            strikes = side.get(expiration) or side.get(str(expiration)) or side.get(expiration.isoformat()) or []
        except Exception:
            return []
        own = float(asset.strike)
        others = sorted({float(s) for s in strikes if float(s) != own}, key=lambda s: abs(s - own))
        return others[: self.OPTION_IV_NEIGHBOR_STRIKES]

    # ------------------------------------------------------------------
    # Chain-based estimate: a volatility smile from the other contracts of the expiration
    # ------------------------------------------------------------------
    # When minute trade bars of enough other contracts of the same expiration are ALREADY in
    # memory, the estimate uses a smoothed volatility smile fitted from all of them
    # (lumibot.tools.option_price_estimate) instead of only the contract's own last trade.
    # Nothing is fetched for this: a backtest that loaded only its own legs keeps the
    # own-trade model. Only trade bars that ended before the current bar are read.
    OPTION_CHAIN_MIN_OTHER_CONTRACTS = 5
    OPTION_CHAIN_SESSION_MINUTES = 390
    OPTION_CHAIN_PARITY_MINUTES = 15
    OPTION_CHAIN_SOURCES = frozenset({"smile", "smile_parity", "smile_other_side", "neighbor"})

    def _loaded_option_contracts(self, asset) -> list:
        """(contract, minute data) pairs of the same underlying and expiration held in memory.

        A data source that keeps its option trade bars outside a store of ``Data`` objects lists
        them itself with ``loaded_option_minute_frames(asset)``: (contract, minute trade frame)
        pairs it already holds, never fetching. Without that method the ``Data`` store is read.
        """
        lister = getattr(self.data_source, "loaded_option_minute_frames", None)
        if callable(lister):
            try:
                listed = lister(asset) or []
            except Exception:
                logger.debug("Listing loaded option contracts failed; using the contract's own trade", exc_info=True)
                listed = []
            if listed:
                return [
                    (contract, SimpleNamespace(df=frame, timestep="minute"))
                    for contract, frame in listed
                    if self._is_option_asset(contract)
                    and getattr(contract, "strike", None) is not None
                    and getattr(contract, "right", None) is not None
                    and isinstance(frame, pd.DataFrame)
                ]
        store = getattr(self.data_source, "_data_store", None)
        if not isinstance(store, dict) or not store:
            return []
        speculative = getattr(self.data_source, "_option_speculative_keys", None) or ()
        cache = getattr(self, "_option_chain_store_cache", None)
        ds_rev = getattr(self.data_source, "_data_store_revision", 0)
        val_refs = tuple(store.values()) if len(store) <= 256 else None
        val_ids = tuple(id(v) for v in val_refs) if val_refs is not None else None
        stamp = (id(store), len(store), len(speculative), ds_rev, val_ids)
        if cache is None or cache.get("stamp") != stamp:
            grouped = {}
            for key, data in list(store.items()):
                if key in speculative:
                    continue
                contract = key[0] if isinstance(key, tuple) else key
                if not self._is_option_asset(contract):
                    continue
                if getattr(contract, "strike", None) is None or getattr(contract, "right", None) is None:
                    continue
                if str(getattr(data, "timestep", "")) != "minute":
                    continue
                grouped.setdefault((contract.symbol, contract.expiration), {}).setdefault(contract, data)
            cache = {"stamp": stamp, "val_refs": val_refs, "groups": {k: list(v.items()) for k, v in grouped.items()}}
            self._option_chain_store_cache = cache
        return cache["groups"].get((asset.symbol, asset.expiration), [])

    def _last_loaded_trade_before_now(self, data, now, *, contract=None, quote=None):
        """(bar start, close) of the latest real trade bar that ended before the current bar."""
        df = getattr(data, "df", None)
        if not isinstance(df, pd.DataFrame) or df.empty or "close" not in df.columns:
            return None
        index = df.index
        if not isinstance(index, pd.DatetimeIndex):
            return None
        cutoff = safe_tz_floor(now, "min")
        cutoff = cutoff.tz_localize(None) if index.tz is None else safe_tz_localize(cutoff, index.tz)
        end = int(index.searchsorted(cutoff, side="left"))
        if end <= 0:
            return None
        start_pos = max(0, end - self.OPTION_CHAIN_SESSION_MINUTES)
        window = df.iloc[start_pos:end]
        close = pd.to_numeric(window["close"], errors="coerce").to_numpy(dtype=float)
        real = np.isfinite(close) & (close > 0)
        if "bar_is_observed" in window.columns:
            # calendar padding rows (copies of an earlier print) are never trades
            real &= window["bar_is_observed"].map(lambda v: True if v != v else bool(v)).to_numpy(dtype=bool)
        if "missing" in window.columns:
            real &= ~window["missing"].map(lambda v: False if v != v else bool(v)).to_numpy(dtype=bool)
        if "volume" in window.columns:
            # a bar that reports a volume of zero is not a trade
            volume = pd.to_numeric(window["volume"], errors="coerce").to_numpy(dtype=float)
            real &= ~(volume == 0)
        hits = np.nonzero(real)[0]
        if hits.size == 0:
            return None
        state_fn = getattr(data, "_intraday_state_at", None)
        is_intraday = getattr(data, "timestep", "minute") != "day"
        for h_idx in reversed(hits):
            h_i = int(h_idx)
            ts = safe_tz_localize(pd.Timestamp(window.index[h_i]), now.tz)
            if is_intraday:
                if callable(state_fn):
                    try:
                        if state_fn(start_pos + h_i, now) == "forming":
                            continue
                    except Exception:
                        pass
                elif contract is not None and self._bar_is_forming_at_now(contract, quote, ts):
                    continue
            return ts, float(close[h_i])
        return None

    def _chain_option_estimate_now(self, order, asset, underlying, spot, years_now) -> Optional[float]:
        """Smile-based estimate from the expiration's contracts held in memory, or None."""
        if str(getattr(self.data_source, "_timestep", "minute")) != "minute":
            return None
        try:
            contracts = self._loaded_option_contracts(asset)
            if len(contracts) < self.OPTION_CHAIN_MIN_OTHER_CONTRACTS:
                return None
            now = safe_tz_localize(pd.Timestamp(self.datetime), "America/New_York")
            session_start = safe_tz_floor(now, "min") - pd.Timedelta(minutes=self.OPTION_CHAIN_SESSION_MINUTES)

            trades = {}
            for contract, data in contracts:
                trade = self._last_loaded_trade_before_now(data, now, contract=contract, quote=order.quote)
                if trade is not None and trade[0] >= session_start:
                    trades[contract] = trade
            others = [contract for contract in trades if contract != asset]
            if len(others) < self.OPTION_CHAIN_MIN_OTHER_CONTRACTS:
                return None

            underlying_frame = self._recent_real_bars(underlying, order.quote, self.OPTION_CHAIN_SESSION_MINUTES + 2)
            if underlying_frame is None:
                return None
            resolver = getattr(self, "_resolve_backing_data_obj", None)
            und_dobj = resolver(underlying, order.quote) if callable(resolver) else None
            if und_dobj is not None and getattr(und_dobj, "timestep", None) != "day":
                keep_u = [
                    not self._bar_is_forming_at_now(underlying, order.quote, t, dobj=und_dobj)
                    for t in underlying_frame.index
                ]
                if not all(keep_u):
                    underlying_frame = underlying_frame[keep_u]
                    if underlying_frame.empty:
                        return None
            underlying_index = underlying_frame.index
            underlying_close = pd.to_numeric(underlying_frame["close"], errors="coerce").to_numpy(dtype=float)

            ordered = [asset] + sorted(others, key=lambda c: (float(c.strike), str(c.right)))
            count = len(ordered)
            strike = np.array([float(c.strike) for c in ordered])
            is_call = np.array([str(c.right).lower().startswith("c") for c in ordered])
            trade_price = np.full(count, np.nan)
            trade_spot = np.full(count, np.nan)
            trade_years = np.full(count, np.nan)
            trade_age = np.full(count, np.nan)
            trade_bar = [None] * count
            for i, contract in enumerate(ordered):
                if contract not in trades:
                    continue
                ts, close = trades[contract]
                years_then = self._option_years_to_expiry(contract, ts)
                # the underlying price for a trade bar is the close of the same underlying bar
                position = int(underlying_index.searchsorted(ts, side="right")) - 1
                if years_then is None or position < 0:
                    continue
                trade_price[i] = close
                trade_spot[i] = underlying_close[position]
                trade_years[i] = years_then
                # a trade bar is known from its end, one minute after its start
                trade_age[i] = max(0.0, (now - ts).total_seconds() / 60.0 - 1.0)
                trade_bar[i] = ts

            from lumibot.tools.option_price_estimate import estimate_option_prices, parity_forward_factor

            forward_factor = None
            if self._normalize_asset_type(getattr(underlying, "asset_type", "")) == "index":
                # European-style index options: read the forward from calls and puts that traded
                # at the same strike in the same recent minute (put-call parity).
                by_strike_and_bar = {}
                for i in range(count):
                    if trade_bar[i] is not None and trade_age[i] <= self.OPTION_CHAIN_PARITY_MINUTES:
                        by_strike_and_bar.setdefault((strike[i], trade_bar[i]), {})[bool(is_call[i])] = i
                pairs = [(s[True], s[False]) for s in by_strike_and_bar.values() if len(s) == 2]
                if pairs:
                    calls = np.array([c for c, _ in pairs])
                    puts = np.array([p for _, p in pairs])
                    forward_factor = parity_forward_factor(
                        trade_price[calls], trade_price[puts], strike[calls], trade_spot[calls], trade_years[calls]
                    )

            result = estimate_option_prices(
                strike,
                is_call,
                float(spot),
                float(years_now),
                trade_price=trade_price,
                trade_underlying_price=trade_spot,
                trade_years_to_expiry=trade_years,
                trade_age_minutes=trade_age,
                forward_factor=forward_factor,
            )
            if str(result.source[0]) not in self.OPTION_CHAIN_SOURCES:
                return None
            estimate = float(result.price[0])
            return estimate if math.isfinite(estimate) and estimate >= 0 else None
        except Exception:
            logger.debug("Chain-based option estimate unavailable; using the contract's own last trade", exc_info=True)
            return None

    def _estimate_option_price_now(self, order) -> Optional[float]:
        """Model value of an option at the current bar (unpenalized), or None.

        Uses the expiration's volatility smile when enough of its contracts are in memory,
        otherwise Black-Scholes with the volatility of the contract's own last real trade.
        """
        from lumibot.tools.black_scholes import BS

        asset = order.asset
        if getattr(asset, "strike", None) is None or getattr(asset, "right", None) is None:
            return None
        is_call = str(asset.right).lower().startswith("c")
        underlying = self._option_underlying_asset(asset)
        underlying_frame = self._recent_real_bars(underlying, order.quote, 2)
        if underlying_frame is None or not self._bar_matches_now(underlying_frame.index[-1]):
            return None
        if self._is_forming_open_fabricated(underlying, order.quote, underlying_frame.index[-1]):
            return None
        spot = self._coerce_price(underlying_frame["open"].iloc[-1])
        years_now = self._option_years_to_expiry(asset, self.datetime)
        if spot is None or self._is_invalid_price(spot) or years_now is None:
            return None

        chain_estimate = self._chain_option_estimate_now(order, asset, underlying, spot, years_now)
        if chain_estimate is not None:
            return chain_estimate

        allow_extend = bool(getattr(self.data_source, "_history_before_start", False))
        reference = self._last_real_trade(asset, order.quote, allow_extend_history=allow_extend)
        reference_strike = float(asset.strike)
        if reference is None:
            neighbor_strikes = self._neighbor_option_strikes(asset)
            neighbor_assets = [
                Asset(
                    symbol=asset.symbol,
                    asset_type=Asset.AssetType.OPTION,
                    expiration=asset.expiration,
                    strike=strike,
                    right=asset.right,
                    underlying_asset=getattr(asset, "underlying_asset", None),
                )
                for strike in neighbor_strikes
            ]
            store = getattr(self.data_source, "_data_store", None)
            pre_store_keys = set(store.keys()) if isinstance(store, dict) else None
            existing_spec = set(getattr(self.data_source, "_option_speculative_keys", None) or ())
            try:
                if len(neighbor_assets) >= 2:
                    prefetch = getattr(self.data_source, "prefetch_option_bars", None)
                    if callable(prefetch):
                        try:
                            now_dt = getattr(self, "datetime", None)
                            try:
                                if now_dt is not None:
                                    prefetch(neighbor_assets, until=now_dt, speculative=True)
                                else:
                                    prefetch(neighbor_assets, speculative=True)
                            except TypeError:
                                if now_dt is not None:
                                    prefetch(neighbor_assets, until=now_dt)
                                else:
                                    prefetch(neighbor_assets)
                        except Exception:
                            pass
                for strike, neighbor in zip(neighbor_strikes, neighbor_assets):
                    reference = self._last_real_trade(neighbor, order.quote, allow_extend_history=allow_extend)
                    if reference is not None:
                        reference_strike = strike
                        break
            finally:
                # Keep neighbor contracts loaded purely by this internal fallback isolated from
                # the volatility-smile contract pool so pricing does not depend on whether
                # get_quote() ran before fill estimation at the same simulated time.
                if pre_store_keys is not None and isinstance(store, dict):
                    newly_loaded = set(store.keys()) - pre_store_keys
                    restore_spec = newly_loaded | (existing_spec & set(store.keys()))
                    if restore_spec:
                        spec_set = getattr(self.data_source, "_option_speculative_keys", None)
                        if spec_set is None:
                            state_fn = getattr(self.data_source, "_state", None)
                            if callable(state_fn):
                                spec_set = state_fn("_option_speculative_keys", set)
                            else:
                                spec_set = set()
                                try:
                                    setattr(self.data_source, "_option_speculative_keys", spec_set)
                                except Exception:
                                    spec_set = None
                        if isinstance(spec_set, set):
                            spec_set.update(restore_spec)
        if reference is None:
            return None
        reference_ts, reference_price = reference
        reference_spot = self._underlying_price_at(underlying, order.quote, reference_ts)
        years_then = self._option_years_to_expiry(asset, reference_ts)
        if reference_spot is None or years_then is None:
            return None
        def value(underlying_price, strike, days, volatility_pct):
            model = BS([float(underlying_price), float(strike), 0.0, days], volatility=volatility_pct)
            return float(model.callPrice if is_call else model.putPrice)

        try:
            # Bisection on volatility (percent). Monotonic in volatility; 80 halvings of
            # [0.01, 1000] are far below a cent. The library solver rounds too coarsely here.
            days_then = years_then * 365.0
            low, high = 0.01, 1000.0
            if reference_price > value(reference_spot, reference_strike, days_then, high):
                return None  # above anything a volatility can reach: an unusable print
            if reference_price <= value(reference_spot, reference_strike, days_then, low):
                # At or below its value with no volatility (a deep in-the-money contract whose
                # print and the underlying bar were not stamped at the same instant): the trade
                # carried no time value, so the estimate carries none either. Returning nothing
                # here left the order, and any package holding this leg, unfilled forever.
                volatility = low
            else:
                for _ in range(80):
                    mid = (low + high) / 2.0
                    if value(reference_spot, reference_strike, days_then, mid) < reference_price:
                        low = mid
                    else:
                        high = mid
                volatility = (low + high) / 2.0
            estimate = value(spot, asset.strike, years_now * 365.0, volatility)
        except Exception:
            return None
        return estimate if math.isfinite(estimate) and estimate >= 0 else None

    def get_quote(self, asset: Asset, quote: Asset = None, exchange: str = None):
        """Return the latest quote, synthesizing calibrated bid/ask for trade-only option feeds.

        When the underlying data source already supplies real bid and ask quotes, return them
        untouched. On trade-only option feeds (e.g. Alpaca option history where ``bid`` and
        ``ask`` are ``None`` and ``last_price`` can be hours stale), mark the option at the
        current simulated bar using the broker's unpenalized trade/smile estimator and wrap it
        in a calibrated synthetic bid/ask spread so both ``get_quote()`` callers and
        ``SMART_LIMIT`` orders operate accurately without downgrading to market.
        """
        quote_cls = BacktestingBroker.__dict__.get("_QUOTE_CLS")
        if quote_cls is None:
            from lumibot.entities import Quote as quote_cls

            BacktestingBroker._QUOTE_CLS = quote_cls

        suppress_synth = bool(getattr(self, "_suppress_synthetic_option_quote", False))
        now_dt = self.__dict__.get("_datetime")
        if now_dt is None:
            now_dt = getattr(self, "datetime", None)
        ds = self.data_source
        data_store = getattr(ds, "_data_store", None)
        store_rev = getattr(data_store, "revision", None)
        ds_rev = getattr(ds, "_data_store_revision", 0)
        comp = getattr(ds, "_routed_companion", None)
        comp_store = getattr(comp, "_data_store", None) if comp is not None else None
        comp_store_rev = getattr(comp_store, "revision", None)
        comp_rev = getattr(comp, "_data_store_revision", 0) if comp is not None else 0
        if store_rev is not None:
            store_ver = (store_rev, ds_rev)
        else:
            store_ver = (len(data_store) if isinstance(data_store, dict) else -1, ds_rev)
        if comp_store_rev is not None:
            comp_ver = (comp_store_rev, comp_rev)
        else:
            comp_ver = (len(comp_store) if isinstance(comp_store, dict) else -1, comp_rev)

        prev_now_pair = self.__dict__.get("_per_bar_broker_quote_now")
        if prev_now_pair is not None and prev_now_pair[0] is now_dt:
            now_key = prev_now_pair[1]
        elif now_dt is not None:
            now_key = (
                now_dt,
                getattr(now_dt, "fold", 0),
                now_dt.utcoffset() if getattr(now_dt, "tzinfo", None) is not None else None,
            )
            self.__dict__["_per_bar_broker_quote_now"] = (now_dt, now_key)
        else:
            now_key = None

        quote_cache_stamp = (now_key, store_ver, id(ds), id(data_store), comp_ver, id(comp_store))
        quote_cache = self.__dict__.get("_per_bar_broker_quote_cache")
        if quote_cache is None or self.__dict__.get("_per_bar_broker_quote_stamp") != quote_cache_stamp:
            quote_cache = {}
            self.__dict__["_per_bar_broker_quote_cache"] = quote_cache
            self.__dict__["_per_bar_broker_quote_stamp"] = quote_cache_stamp

        # Always validate live backing store entry, DataFrame/block identities, cadence metadata,
        # and all live quote/OHLCV/timestamp cell scalars so same-bar store reloads, df/column
        # replacements, and in-place cell edits invalidate cached quotes immediately even without
        # revision bumps.
        can_cache_quote = (
            now_dt is not None
            and not suppress_synth
            and "get_quote" not in getattr(ds, "__dict__", {})
            and (comp is None or "get_quote" not in getattr(comp, "__dict__", {}))
        )

        _quote_sig_cols = (
            "open",
            "high",
            "low",
            "close",
            "volume",
            "bid",
            "ask",
            "bid_size",
            "ask_size",
            "bid_condition",
            "ask_condition",
            "bid_exchange",
            "ask_exchange",
            "last_bid_time",
            "last_ask_time",
            "last_trade_time",
            "bar_timestamp",
            "bar_is_observed",
            "datetime",
            "stock_splits",
        )

        def _norm_quote_cell(raw_v):
            if raw_v is None:
                return None
            t = type(raw_v)
            if t is float or t is np.float64 or isinstance(raw_v, np.floating):
                f_v = float(raw_v)
                return None if math.isnan(f_v) else f_v
            if t is int or t is bool or isinstance(raw_v, (np.integer, np.bool_)):
                return raw_v.item() if hasattr(raw_v, "item") else raw_v
            if isinstance(raw_v, pd.Timestamp):
                return None if pd.isna(raw_v) else (raw_v.value, str(raw_v.tz))
            if isinstance(raw_v, np.datetime64):
                return None if pd.isna(raw_v) else int(raw_v.view("int64"))
            try:
                if pd.isna(raw_v):
                    return None
            except Exception:
                pass
            return raw_v

        def _live_data_entry_sig(dkey, dobj):
            df_obj = getattr(dobj, "df", None)
            if not isinstance(df_obj, pd.DataFrame):
                stub_dict = getattr(dobj, "__dict__", None)
                if isinstance(stub_dict, dict) and len(stub_dict) <= 16:
                    try:
                        stub_items = tuple(
                            (k, _norm_quote_cell(v))
                            for k, v in sorted(stub_dict.items())
                        )
                        hash(stub_items)
                        return (dkey, id(dobj), stub_items), (dobj,), True
                    except TypeError:
                        return None, None, False
                return None, None, False
            mgr_obj = getattr(df_obj, "_mgr", None)
            blocks_obj = getattr(mgr_obj, "blocks", None) if mgr_obj is not None else None
            bvals = tuple(b.values for b in blocks_obj) if blocks_obj is not None else None
            block_ids = tuple(id(v) for v in bvals) if bvals is not None else None
            dl_ok = self._datalines_match_live_df(dobj)
            if not dl_ok:
                return None, None, False
            meta = (
                getattr(dobj, "timestep", None),
                getattr(dobj, "_native_timestep_quantity", None),
                getattr(dobj, "_native_timestep_unit", None),
                getattr(dobj, "datetime_start", None),
                getattr(dobj, "datetime_end", None),
                bool(getattr(dobj, "strict_end_check", False)),
                getattr(dobj, "_verified_prefetch_window", None),
            )
            live_prices = None
            if now_dt is not None:
                try:
                    pos = dobj.get_iter_count(now_dt)
                    if pos is not None and 0 <= pos < len(df_obj):
                        sync_tz = getattr(dobj, "_sync_tz_timestamp_row", None)
                        if callable(sync_tz):
                            sync_tz(pos)
                        dl_map = dobj.datalines
                        vals = [pos]
                        for col_name in _quote_sig_cols:
                            dl_entry = dl_map.get(col_name)
                            if dl_entry is not None:
                                dl_arr = dl_entry.dataline
                                if pos < len(dl_arr):
                                    vals.append((col_name, _norm_quote_cell(dl_arr[pos])))
                        live_prices = tuple(vals)
                    else:
                        live_prices = (pos,)
                except Exception:
                    return None, None, False
            sig_t = (
                dkey,
                id(dobj),
                id(df_obj),
                len(df_obj),
                id(df_obj.index),
                tuple(df_obj.columns),
                block_ids,
                meta,
                live_prices,
            )
            strong_refs = (dobj, df_obj, df_obj.index, df_obj.columns, bvals)
            return sig_t, strong_refs, True

        def _live_quote_store_sig(ds_obj, store_obj):
            if not isinstance(store_obj, dict):
                return None, None, True
            get_quote_mod = getattr(getattr(type(ds_obj), "get_quote", None), "__module__", "") or ""
            ds_mod = getattr(type(ds_obj), "__module__", "") or ""
            is_custom_subclass = (
                not isinstance(ds_obj, DataSourceBacktesting)
                or not get_quote_mod.startswith("lumibot.")
                or not ds_mod.startswith("lumibot.")
            )
            if is_custom_subclass:
                if len(store_obj) > 64:
                    return None, None, False
                stub_sigs = []
                stub_refs = []
                for sk, sv in store_obj.items():
                    sig_entry, refs_entry, sig_ok = _live_data_entry_sig(sk, sv)
                    if not sig_ok:
                        return None, None, False
                    stub_sigs.append(sig_entry)
                    if refs_entry is not None:
                        stub_refs.append(refs_entry)
                return tuple(stub_sigs), tuple(stub_refs), True

            lookup_asset = asset
            lookup_quote = quote
            if isinstance(asset, tuple) and len(asset) == 2:
                lookup_asset, lookup_quote = asset
            norm_lookup_asset = lookup_asset
            norm_asset_fn = getattr(ds_obj, "_normalize_lookup_asset", None)
            if callable(norm_asset_fn):
                try:
                    norm_lookup_asset = norm_asset_fn(lookup_asset)
                except Exception:
                    norm_lookup_asset = lookup_asset

            candidate_keys = []
            finder = getattr(ds_obj, "find_asset_in_data_store", None)
            if callable(finder):
                for fa, fq in (
                    (lookup_asset, lookup_quote),
                    (norm_lookup_asset, lookup_quote),
                    (asset, quote),
                ):
                    try:
                        found_key = finder(fa, fq)
                        if found_key is not None:
                            candidate_keys.append(found_key)
                    except Exception:
                        pass
            # Collect ALL matching 1/2/3/4-tuple keys (including tuple (asset, quote) args,
            # exchange-qualified IBKR keys, custom timestep strings like "5min", hour keys,
            # and mixed minute/day feeds) instead of stopping at the first match.
            usd_default = BacktestingBroker.__dict__.get("_USD_FOREX_ASSET")
            if usd_default is None:
                usd_default = Asset("USD", asset_type=Asset.AssetType.FOREX)
                BacktestingBroker._USD_FOREX_ASSET = usd_default
            quote_for_keys = lookup_quote if lookup_quote is not None else usd_default
            eff_ex = exchange if exchange is not None else getattr(ds_obj, "exchange", None)
            ex_key = None
            norm_ex_fn = getattr(ds_obj, "_normalize_exchange_key", None)
            if callable(norm_ex_fn):
                try:
                    ex_key = norm_ex_fn(eff_ex)
                except Exception:
                    ex_key = None
            ex_variants = []
            for ex_v in (exchange, eff_ex, ex_key):
                if ex_v is not None and ex_v not in ex_variants:
                    ex_variants.append(ex_v)

            asset_cands = [lookup_asset]
            if norm_lookup_asset != lookup_asset:
                asset_cands.append(norm_lookup_asset)
            quote_cands = [lookup_quote]
            if lookup_quote is None or lookup_quote != usd_default:
                quote_cands.append(usd_default)

            ts_probes = ["minute", "hour", "day"]
            ds_ts_val = getattr(ds_obj, "_timestep", None)
            if isinstance(ds_ts_val, str) and ds_ts_val and ds_ts_val not in ts_probes:
                ts_probes.append(ds_ts_val)

            build_keys = getattr(ds_obj, "_build_dataset_keys", None)
            if callable(build_keys):
                for a_cand in asset_cands:
                    for ts_probe in ts_probes:
                        try:
                            built = build_keys(a_cand, quote_for_keys, ts_probe, eff_ex)
                            if isinstance(built, (tuple, list)):
                                candidate_keys.extend(built)
                        except Exception:
                            pass

            for a_cand in asset_cands:
                for q_cand in quote_cands:
                    for ts_probe in ts_probes:
                        candidate_keys.append((a_cand, q_cand, ts_probe))
                        for ex_v in ex_variants:
                            candidate_keys.append((a_cand, q_cand, ts_probe, ex_v))
                    for ex_v in ex_variants:
                        candidate_keys.append((a_cand, q_cand, ex_v))
                    candidate_keys.append((a_cand, q_cand))
                candidate_keys.append((a_cand,))
                candidate_keys.append(a_cand)

            # Also match any additional store keys referencing `lookup_asset` (e.g. custom
            # multi-minute timestep keys like `(asset, quote, "5min")`).
            if len(store_obj) <= 128:
                for sk in store_obj:
                    try:
                        if sk in asset_cands or (
                            isinstance(sk, tuple) and any(part in asset_cands for part in sk)
                        ):
                            candidate_keys.append(sk)
                    except Exception:
                        continue

            seen_keys = set()
            entry_sigs = []
            entry_refs = []
            for probe_key in candidate_keys:
                if probe_key is None:
                    continue
                try:
                    if probe_key in seen_keys:
                        continue
                    seen_keys.add(probe_key)
                    cand = store_obj.get(probe_key)
                except TypeError:
                    continue
                if cand is None:
                    continue
                sig_entry, refs_entry, sig_ok = _live_data_entry_sig(probe_key, cand)
                if not sig_ok:
                    return None, None, False
                entry_sigs.append(sig_entry)
                if refs_entry is not None:
                    entry_refs.append(refs_entry)

            if not entry_sigs:
                return (None, 0, len(store_obj)), None, True
            return tuple(entry_sigs), tuple(entry_refs), True

        def _compute_quote_sig():
            p_sig, p_refs, p_ok = _live_quote_store_sig(ds, data_store)
            if not p_ok:
                return None, None, False
            if comp is not None:
                c_sig, c_refs, c_ok = _live_quote_store_sig(comp, comp_store)
                if not c_ok:
                    return None, None, False
                return (p_sig, c_sig), (p_refs, c_refs), True
            return (p_sig, None), (p_refs, None), True

        def _clone_cached_quote(q_obj):
            if q_obj is None:
                return None
            cloned = copy.copy(q_obj)
            raw_d = getattr(cloned, "raw_data", None)
            if isinstance(raw_d, dict):
                cloned.raw_data = dict(raw_d)
            return cloned

        q_cache_key = None
        cur_sig = ()
        cur_refs = None
        cur_sig_ok = False
        if can_cache_quote:
            try:
                q_cache_key = (asset, quote, exchange)
                cur_sig, cur_refs, cur_sig_ok = _compute_quote_sig()
                if cur_sig_ok:
                    cached_entry = quote_cache.get(q_cache_key)
                    if cached_entry is not None and cached_entry[1] == cur_sig:
                        return _clone_cached_quote(cached_entry[0])
            except TypeError:
                q_cache_key = None
                cur_sig_ok = False

        def _store_quote_cache(quote_val):
            if q_cache_key is None:
                return
            sig_to_store = cur_sig
            refs_to_store = cur_refs
            sig_ok = cur_sig_ok
            if not sig_ok:
                # `data_source.get_quote()` may have lazily repaired datalines or loaded data;
                # capture the post-call signature only if live datalines are now synchronized.
                try:
                    sig_to_store, refs_to_store, sig_ok = _compute_quote_sig()
                except Exception:
                    sig_ok = False
            if sig_ok:
                quote_cache[q_cache_key] = (_clone_cached_quote(quote_val), sig_to_store, refs_to_store)

        cached_type = getattr(asset, "_cached_asset_type_key", None)
        asset_type = cached_type if cached_type is not None else self._normalize_asset_type(getattr(asset, "asset_type", ""))
        quotes_have_bid_ask = getattr(self.data_source, "quotes_have_bid_ask", None)
        trade_only_option_source = (
            not suppress_synth
            and asset_type == "option"
            and callable(quotes_have_bid_ask)
            and not quotes_have_bid_ask(asset)
            and "get_quote" not in getattr(self.data_source, "__dict__", {})
        )

        raw_quote = None
        if not trade_only_option_source:
            raw_quote = self.data_source.get_quote(asset, quote, exchange)
            if suppress_synth:
                return raw_quote
            if asset_type != "option":
                _store_quote_cache(raw_quote)
                return raw_quote

            existing_bid = self._coerce_price(getattr(raw_quote, "bid", None)) if raw_quote is not None else None
            existing_ask = self._coerce_price(getattr(raw_quote, "ask", None)) if raw_quote is not None else None
            if existing_bid is not None and existing_ask is not None and existing_bid > 0 and existing_ask >= existing_bid:
                _store_quote_cache(raw_quote)
                return raw_quote

        probe = self._MarkProbe(asset, quote)
        mid = None
        price_source = None
        try:
            bar_open = self._leg_bar_open_now(probe)
            if bar_open is not None:
                mid, price_source = bar_open, "trade"
            else:
                est = self._estimate_option_price_now(probe)
                if est is not None:
                    mid, price_source = est, "estimated"
        except Exception:
            mid, price_source = None, None
        mid_val = self._coerce_price(mid)
        if mid_val is None or mid_val <= 0:
            if trade_only_option_source:
                raw_quote = self.data_source.get_quote(asset, quote, exchange)
            raw_price = self._coerce_price(getattr(raw_quote, "price", None)) if raw_quote is not None else None
            if raw_price is not None and raw_price > 0:
                mid_val = raw_price
                price_source = price_source or "trade_bar"
            else:
                return raw_quote

        synth_fn = getattr(self, "_synthetic_option_bid_ask_fn", None)
        if synth_fn is None:
            from lumibot.tools.option_price_estimate import synthetic_option_bid_ask

            synth_fn = synthetic_option_bid_ask
            self._synthetic_option_bid_ask_fn = synth_fn

        dte_days = 0.0
        try:
            if now_dt is None:
                now_dt = self.datetime
            years = self._option_years_to_expiry(asset, now_dt)
            if years is not None and math.isfinite(years) and years > 0:
                dte_days = float(years) * 365.0
        except Exception:
            dte_days = 0.0

        bid, ask = synth_fn(mid_val, dte_days=dte_days, symbol=getattr(asset, "symbol", None))
        existing_raw = getattr(raw_quote, "raw_data", None) if raw_quote is not None else None
        if isinstance(existing_raw, dict):
            merged_raw = dict(existing_raw)
        elif trade_only_option_source and str(getattr(self.data_source, "SOURCE", "") or "").upper() == "ALPACA":
            merged_raw = {"source": "alpaca_trade_bars"}
        else:
            merged_raw = {}
        merged_raw.update(
            {
                "synthetic_quote": True,
                "price_source": price_source or "estimated",
            }
        )
        result_quote = quote_cls(
            asset=asset,
            price=float(mid_val),
            bid=bid,
            ask=ask,
            timestamp=now_dt or (getattr(raw_quote, "timestamp", None) if raw_quote is not None else None),
            raw_data=merged_raw,
        )
        # Do not cache synthetic/estimated option quotes in the single-asset quote cache:
        # they depend on the underlying spot, historical option trades, and smile neighbors.
        return result_quote

    def _option_fill_price_at_bar(self, order) -> tuple:
        """(price, source) for an option order at the current bar; (None, None) if no price.

        source is "quote", "trade" or "estimated". Estimated prices are the model value as
        computed, plus the optional spread penalty when one is set (default none).
        """
        price = self._quote_price_now(order)
        if price is not None:
            return price, "quote"
        price = self._leg_bar_open_now(order)
        if price is not None:
            return price, "trade"
        estimate = self._estimate_option_price_now(order)
        if estimate is None:
            return None, None
        return self._penalized_estimate(estimate, order.is_buy_order()), "estimated"

    # ------------------------------------------------------------------
    # Account valuation: every option leg is valued for the same moment
    # ------------------------------------------------------------------
    # An option contract is marked from its real trades. Legs of one position rarely print in
    # the same bar, so a plain "last trade" mark values one leg at this bar's trade and another
    # at a trade from hours or a day earlier while the underlying moved in between. The account
    # value then swings for one row and comes back (a call spread can read as worth more than
    # the distance between its strikes). Rule:
    #   1. a leg with a real quote or a real trade on the valuation bar keeps that real price;
    #   2. any other leg is valued at a model estimate for this moment: the underlying's price
    #      now and the volatility implied by the leg's own last real trade (with the underlying
    #      price of that trade's bar). Counted as "estimated" in the run's data provenance.
    # A price from an earlier bar is never used as if it were current. On daily bars a day's
    # first trade carries no time of day, so the day's bar counts as a real mark only once the
    # session has closed (its close); before that the leg is estimated from the earlier bars.
    # Valuation only: no bar, quote, trade or fill is created or changed.

    class _MarkProbe:
        """The few things the quote lookup reads from an order, for a held contract."""

        order_type = Order.OrderType.MARKET

        def __init__(self, asset, quote):
            self.asset = asset
            self.quote = quote

        @staticmethod
        def is_buy_order():
            return True

    def option_valuation_mark_counts(self) -> dict:
        """How option positions were valued so far: {"real": n, "estimated": n}."""
        return dict(getattr(self, "_option_valuation_mark_counts", None) or {})

    def _count_option_valuation_mark(self, source: str) -> None:
        counts = getattr(self, "_option_valuation_mark_counts", None)
        if counts is None:
            counts = {}
            self._option_valuation_mark_counts = counts
        counts[source] = counts.get(source, 0) + 1

    def _daily_session_phase(self, now) -> str:
        """"before", "open" or "closed" for today's session at ``now`` (daily bars only)."""
        try:
            if not self._sessions_built:
                self._build_daily_sessions()
            sessions = [s for s in self._daily_sessions.get(now.date(), []) if s[1].date() == now.date()]
        except Exception:
            sessions = []
        if not sessions:
            return "before"
        start = min(s[0] for s in sessions)
        end = max(s[1] for s in sessions)
        if now >= end:
            # One timestamp per day (open == close): that instant is the day's bar.
            return "closed"
        return "before" if now < start else "open"

    def _valuation_bars(self, asset, quote, length: int, bucket):
        """``_recent_real_bars`` remembered for the current valuation bar.

        On daily bars the answer is the same for every valuation row of one day, so the
        lookup is paid once per contract per day, not once per row.
        """
        timestep = str(getattr(self.data_source, "_timestep", "minute"))
        cache = getattr(self, "_option_valuation_bar_cache", None)
        if cache is None:
            cache = {}
            self._option_valuation_bar_cache = cache
        key = (asset, quote, length)
        hit = cache.get(key)
        live_sig, live_refs = self._recent_bars_live_sig(asset, quote, timestep, length=length)
        if hit is not None and hit[0] == bucket and live_sig is not None and hit[2] == live_sig:
            return hit[1]
        frame = self._recent_real_bars(asset, quote, length)
        post_sig, post_refs = (
            (live_sig, live_refs)
            if live_sig is not None
            else self._recent_bars_live_sig(asset, quote, timestep, length=length)
        )
        if post_sig is not None:
            cache[key] = (bucket, frame, post_sig, post_refs)
        return frame

    def _valuation_arrays_full(self, asset, quote, length: int, bucket):
        """(UTC nanosecond stamps, opens, closes) of ``_recent_real_bars`` from data source arrays."""
        timestep = str(getattr(self.data_source, "_timestep", "minute"))
        cache = self.__dict__.get("_option_valuation_array_full_cache")
        if cache is None:
            cache = {}
            self.__dict__["_option_valuation_array_full_cache"] = cache
        key = (asset, quote, int(length))
        hit = cache.get(key)
        live_sig, live_refs = self._recent_bars_live_sig(asset, quote, timestep, length=length)
        if hit is not None and hit[0] == bucket and live_sig is not None and hit[2] == live_sig:
            return hit[1]
        ds = self.data_source
        ds_cap = self.__dict__.get("_valuation_arrays_source_cap")
        if ds_cap is None or ds_cap[0] is not ds:
            lookup = getattr(ds, "recent_bar_arrays", None)
            source_name = str(getattr(ds, "SOURCE", "") or "").upper()
            supported = callable(lookup) and source_name in {"CCXT", "YAHOO", "ALPACA", "DATABENTO", "DATABENTO_POLARS"}
            ds_cap = (ds, supported, lookup, source_name)
            self.__dict__["_valuation_arrays_source_cap"] = ds_cap
        if not ds_cap[1] or getattr(asset, "asset_type", None) == "crypto":
            return None
        lookup, source_name = ds_cap[2], ds_cap[3]
        result = None
        try:
            timeshift, kwargs = self._execution_bar_request(source_name)
            got = lookup(asset=asset, length=max(1, int(length)), quote=quote, timeshift=timeshift, **kwargs)
        except Exception:
            got = None
        if got is not None:
            stamps, opens, closes = got
            now_ns = self._current_broker_datetime_ns()
            if len(stamps) and now_ns is not None:
                # _read_recent_real_bars keeps rows whose minute is at or before the current one.
                cur_min = now_ns // 60_000_000_000
                if (int(stamps[-1]) // 60_000_000_000) <= cur_min:
                    result = (stamps, opens, closes)
                else:
                    keep = (stamps // 60_000_000_000) <= cur_min
                    stamps, opens, closes = stamps[keep], opens[keep], closes[keep]
                    result = (stamps, opens, closes) if len(stamps) else None
        post_sig, post_refs = (
            (live_sig, live_refs)
            if live_sig is not None
            else self._recent_bars_live_sig(asset, quote, timestep, length=length)
        )
        if post_sig is not None:
            cache[key] = (bucket, result, post_sig, post_refs)
        return result

    def _valuation_arrays(self, asset, quote, length: int, bucket):
        """(UTC nanosecond stamps, closes) of ``_recent_real_bars`` from the data source's arrays."""
        full = self._valuation_arrays_full(asset, quote, length, bucket)
        if full is None:
            return None
        return full[0], full[2]

    def option_marks_for_valuation(self, assets, quote) -> dict:
        """{contract: estimated price} for held option contracts with no real price on this bar.

        Contracts that have a real quote or trade on the valuation bar, and contracts that cannot
        be estimated, are left out: the caller keeps the price it already has for them.
        """
        fns = getattr(self, "_option_estimate_fns", None)
        if fns is None:
            from lumibot.tools.option_price_estimate import black_scholes_forward_price, implied_volatility_forward

            fns = (black_scholes_forward_price, implied_volatility_forward)
            self._option_estimate_fns = fns
        black_scholes_forward_price, implied_volatility_forward = fns

        marks = {}
        daily = str(getattr(self.data_source, "_timestep", "minute")) == "day"
        now_ns = None if daily else self._current_broker_datetime_ns()
        if now_ns is not None:
            now = None
            today = None
            phase = None
            bucket = now_ns // 60_000_000_000
        else:
            now = safe_tz_localize(pd.Timestamp(self.datetime), "America/New_York")
            today = now.date()
            phase = self._daily_session_phase(now) if daily else None
            bucket = today if daily else safe_tz_floor(now, "min")
        lookback = self.OPTION_IV_LOOKBACK_DAY_BARS if daily else self.OPTION_IV_LOOKBACK_MINUTE_BARS
        iv_cache = getattr(self, "_option_valuation_iv_cache", None)
        if iv_cache is None:
            iv_cache = {}
            self._option_valuation_iv_cache = iv_cache
        spot_now = {}

        def earlier_rows(frame, target_asset=None, target_dobj=None):
            if frame is None:
                return None
            if daily:
                # Daily bars: today's bar is not a mark for this moment (see the rule above).
                rows = frame[[pd.Timestamp(ts).date() < today for ts in frame.index]]
                return rows if not rows.empty else None
            # Intraday bars: never read the unfinished close of a still-forming multi-minute or
            # padded bar (e.g. a 2:55 PM 5m bar evaluated at 2:56 PM or 2:59 PM).
            if target_dobj is not None and getattr(target_dobj, "timestep", None) != "day":
                keep = [
                    not self._bar_is_forming_at_now(target_asset, quote, ts, dobj=target_dobj)
                    for ts in frame.index
                ]
                if not all(keep):
                    rows = frame[keep]
                    return rows if not rows.empty else None
            return frame

        for asset in assets:
            try:
                if getattr(asset, "strike", None) is None or getattr(asset, "right", None) is None:
                    continue
                resolver = getattr(self, "_resolve_backing_data_obj", None)
                opt_dobj = None if daily or not callable(resolver) else resolver(asset, quote)
                # A short look first: most rows only need to know when the contract last traded.
                # Minute bars: read the data source's stored arrays when it offers them (the
                # same rows, no Bars object per leg per bar); otherwise the frame path below.
                arrays = None if daily else self._valuation_arrays(asset, quote, 3, bucket)
                if arrays is not None:
                    stamps, closes = arrays
                    last_ts = None
                    # Same rule as _bar_matches_now (minute of the last bar == current minute);
                    # US exchange offsets are whole minutes, so UTC minutes compare the same.
                    cmp_ns = now_ns if now_ns is not None else now.value
                    last_bar_now = int(stamps[-1]) // 60_000_000_000 == cmp_ns // 60_000_000_000
                else:
                    last_bar_now = None
                    frame = self._valuation_bars(asset, quote, 3, bucket)
                    if frame is None:
                        frame = self._valuation_bars(asset, quote, lookback, bucket)
                        if frame is None:
                            continue  # no trade history to judge by: keep the source's own mark
                    last_ts = pd.Timestamp(frame.index[-1])
                if daily:
                    if last_ts.date() == today and phase == "closed":
                        self._count_option_valuation_mark("real")
                        continue
                elif last_bar_now if last_bar_now is not None else self._bar_matches_now(last_ts):
                    self._count_option_valuation_mark("real")
                    continue
                if now is None:
                    now = safe_tz_localize(pd.Timestamp(self.datetime), "America/New_York")
                # A source whose quotes never carry a bid or ask (trade-bar sources) cannot
                # answer this check; asking costs a full quote lookup per leg per bar.
                quotes_have_bid_ask = getattr(self.data_source, "quotes_have_bid_ask", None)
                if (not callable(quotes_have_bid_ask) or quotes_have_bid_ask(asset)) and (
                    self._quote_price_now(self._MarkProbe(asset, quote)) is not None
                ):
                    self._count_option_valuation_mark("real")
                    continue

                if arrays is None:
                    earlier = earlier_rows(frame, asset, opt_dobj)
                    if earlier is None:
                        earlier = earlier_rows(self._valuation_bars(asset, quote, lookback, bucket), asset, opt_dobj)
                        if earlier is None:
                            continue

                underlying = self._option_underlying_asset(asset)
                if underlying not in spot_now:
                    try:
                        price = self.data_source.get_last_price(underlying, quote=quote)
                        price = None if price is None else float(price)
                    except Exception:
                        price = None
                    spot_now[underlying] = price if price is not None and math.isfinite(price) and price > 0 else None
                spot = spot_now[underlying]
                if spot is None:
                    continue

                if daily and phase == "before":
                    # Before the open nothing has traded since the last completed session. A leg
                    # whose last trade is from that session keeps it: all such legs share a bar.
                    sessions = earlier_rows(self._valuation_bars(underlying, quote, 3, bucket))
                    if sessions is not None and (
                        pd.Timestamp(earlier.index[-1]).date() == pd.Timestamp(sessions.index[-1]).date()
                    ):
                        self._count_option_valuation_mark("real")
                        continue

                reference = None
                if arrays is not None:
                    for position in range(len(closes) - 1, -1, -1):
                        stamp = pd.Timestamp(int(stamps[position]), tz="UTC").tz_convert(now.tz)
                        if self._bar_is_forming_at_now(asset, quote, stamp, dobj=opt_dobj):
                            continue
                        value = self._coerce_price(closes[position].item())
                        if value is not None and not self._is_invalid_price(value) and float(value) > 0:
                            reference = (stamp, float(value))
                            break
                else:
                    for ts, close in zip(reversed(earlier.index), reversed(earlier["close"].tolist())):
                        value = self._coerce_price(close)
                        if value is not None and not self._is_invalid_price(value) and float(value) > 0:
                            reference = (pd.Timestamp(ts), float(value))
                            break
                years_now = self._option_years_to_expiry(asset, now)
                if reference is None or years_now is None:
                    continue
                reference_ts, reference_price = reference
                is_call = str(asset.right).lower().startswith("c")
                strike = float(asset.strike)

                cached = iv_cache.get(asset)
                iv_hit = False
                volatility = None
                if cached is not None and cached[0] == (reference_ts, reference_price) and len(cached) == 8:
                    c_vol, c_und, c_ref_spot_ts, c_ref_spot, c_und_dobj, c_und_df, c_und_idx = cached[1:]
                    if c_und == underlying and c_ref_spot_ts == reference_ts and c_und_dobj is not None:
                        resolver = getattr(self, "_resolve_backing_data_obj", None)
                        cur_und_dobj = resolver(underlying, quote) if callable(resolver) else None
                        cur_und_df = getattr(cur_und_dobj, "df", None) if cur_und_dobj is not None else None
                        if (
                            cur_und_dobj is c_und_dobj
                            and cur_und_df is c_und_df
                            and isinstance(cur_und_df, pd.DataFrame)
                            and cur_und_df.index is c_und_idx
                            and self._datalines_match_live_df(cur_und_dobj)
                            and (daily or not self._bar_is_forming_at_now(underlying, quote, c_ref_spot_ts, dobj=cur_und_dobj))
                        ):
                            try:
                                u_pos = cur_und_dobj.get_iter_count(c_ref_spot_ts)
                                if u_pos is not None and 0 <= u_pos < len(cur_und_df):
                                    sync_u = getattr(cur_und_dobj, "_sync_tz_timestamp_row", None)
                                    if callable(sync_u):
                                        sync_u(u_pos)
                                    u_dl = cur_und_dobj.datalines
                                    obs_dl = u_dl.get("bar_is_observed")
                                    u_obs = True if obs_dl is None else bool(obs_dl.dataline[u_pos])
                                    if u_obs and "close" in u_dl:
                                        live_ref_spot = self._coerce_price(u_dl["close"].dataline[u_pos])
                                        if live_ref_spot is not None and float(live_ref_spot) == c_ref_spot:
                                            volatility = c_vol
                                            iv_hit = True
                            except Exception:
                                iv_hit = False
                if not iv_hit:
                    # Computed once per real trade of the contract, then reused while the
                    # underlying reference bar remains unchanged.
                    underlying_frame = self._valuation_bars(underlying, quote, lookback, bucket)
                    # A daily bar's close is the end of that session, not the midnight it is labeled with.
                    reference_time = reference_ts.normalize() + pd.Timedelta(hours=16) if daily else reference_ts
                    years_then = self._option_years_to_expiry(asset, reference_time)
                    if underlying_frame is None or years_then is None:
                        continue
                    resolver = getattr(self, "_resolve_backing_data_obj", None)
                    und_dobj = resolver(underlying, quote) if callable(resolver) else None
                    if daily:
                        prior = underlying_frame[
                            [pd.Timestamp(ts).date() <= reference_ts.date() for ts in underlying_frame.index]
                        ]
                    else:
                        und_closed = earlier_rows(underlying_frame, underlying, und_dobj)
                        if und_closed is None:
                            continue
                        prior = und_closed[und_closed.index <= reference_ts]
                    if prior.empty:
                        continue
                    ref_spot_ts = pd.Timestamp(prior.index[-1])
                    reference_spot = self._coerce_price(prior["close"].iloc[-1])
                    if reference_spot is None or self._is_invalid_price(reference_spot):
                        continue
                    reference_spot = float(reference_spot)
                    low, high = 1e-4, 8.0
                    volatility = float(
                        implied_volatility_forward(
                            reference_price, reference_spot, strike, years_then, is_call, low=low, high=high
                        )
                    )
                    if not math.isfinite(volatility):
                        # No volatility reproduces the trade against that underlying price (the
                        # two were not stamped at the same instant). At or below the no-volatility
                        # value the trade carried no time value; above the ceiling it is unusable.
                        floor_value = float(
                            black_scholes_forward_price(reference_spot, strike, years_then, low, is_call)
                        )
                        if reference_price <= floor_value + 1e-9:
                            volatility = low
                        else:
                            continue
                    und_df_ref = getattr(und_dobj, "df", None) if und_dobj is not None else None
                    iv_cache[asset] = (
                        (reference_ts, reference_price),
                        volatility,
                        underlying,
                        ref_spot_ts,
                        reference_spot,
                        und_dobj,
                        und_df_ref if isinstance(und_df_ref, pd.DataFrame) else None,
                        und_df_ref.index if isinstance(und_df_ref, pd.DataFrame) else None,
                    )

                estimate = float(black_scholes_forward_price(spot, strike, years_now, volatility, is_call))
                if not math.isfinite(estimate) or estimate < 0:
                    continue
                marks[asset] = estimate
                self._count_option_valuation_mark("estimated")
            except Exception:
                logger.debug("Option valuation estimate unavailable for %s; keeping its last trade", asset, exc_info=True)
        return marks

    def _leg_package_fill_price(self, leg) -> tuple:
        """(price, source) for one package leg at the current bar."""
        if self._is_option_asset(getattr(leg, "asset", None)):
            return self._option_fill_price_at_bar(leg)
        price = self._quote_price_now(leg)
        if price is not None:
            return price, "quote"
        price = self._leg_bar_open_now(leg)
        return (price, "trade") if price is not None else (None, None)

    def _try_fill_option_market_order(self, order, strategy) -> bool:
        """Fill a single-leg option market order at the current bar, if it can be priced."""
        price, source = self._option_fill_price_at_bar(order)
        if price is None:
            return False
        order.trade_slippage = 0.0
        setattr(order, "_price_source", source)
        self._record_fill_price_source(source)
        self._execute_filled_order(order=order, price=price, filled_quantity=order.quantity, strategy=strategy)
        return True

    @staticmethod
    def _is_atomic_market_package(parent_order_type, orders) -> bool:
        """True when a multi-leg submit is a plain market package (all legs market orders)."""
        def _kind(value):
            return str(getattr(value, "value", value) or "").lower()

        if _kind(parent_order_type) != "market" or len(orders) < 2:
            return False
        return all(_kind(getattr(child, "order_type", None)) == "market" for child in orders)

    def _fill_package_at_net_limit(self, order: Order, strategy) -> bool:
        """Fill every leg of a package order on this bar, or none of them.

        Applies to credit/debit/even limit packages (net limit checked) and to market
        packages (no limit). Every leg price belongs to the current bar: a quote or trade
        on this bar, or for options a marked Black-Scholes estimate for this bar (see
        ``_option_fill_price_at_bar``). If any leg cannot be priced, nothing fills.
        """
        legs = order.child_orders
        prices = []
        sources = []
        for leg in legs:
            price, source = self._leg_package_fill_price(leg)
            if price is None:
                return False
            prices.append(price)
            sources.append(source)
        _, ratios = get_multileg_quantity_units(leg.quantity for leg in legs)
        net = sum(
            (price if leg.is_buy_order() else -price) * ratio
            for leg, price, ratio in zip(legs, prices, ratios)
        )
        net_limit = getattr(order, "_package_net_limit", None)
        if net_limit is not None and net > float(net_limit) + 1e-9:
            return False
        for leg, price, source in zip(legs, prices, sources):
            leg.trade_slippage = 0.0
            if self._is_option_asset(getattr(leg, "asset", None)):
                setattr(leg, "_price_source", source)
                self._record_fill_price_source(source)
            else:
                setattr(leg, "_price_source", "package_limit")
            self._execute_filled_order(order=leg, price=price, filled_quantity=leg.quantity, strategy=strategy)
        return True

    def _fill_multileg_children_at_market_open(self, order: Order, strategy) -> bool:
        """Fallback for multileg SMART_LIMIT when quotes are missing.

        Fill each child order at its own OHLC open (market-style) so the backtest
        doesn't stall or fill only the parent placeholder.

        Every leg is priced before any leg fills, so the package fills whole or not at
        all. An option leg with no bar to open on is priced the way a market package
        prices it (``_option_fill_price_at_bar``: a quote or trade on this bar, else the
        labeled estimate) and keeps that price source in the trade log. Without this a
        contract that did not trade on the bar left the whole package waiting until the
        SMART_LIMIT timeout canceled it, and an earlier leg could already have filled.
        """
        if not order.child_orders:
            return False
        audit_enabled = self._audit_enabled()
        shared_underlying_fields: dict[str, Any] = {}
        if audit_enabled:
            try:
                shared_underlying_fields = self._audit_underlying_quote_fields(order.child_orders[0])
            except Exception:
                shared_underlying_fields = {}

        priced_legs: list[tuple[Any, float, str]] = []
        for leg in order.child_orders:
            asset = leg.asset if getattr(leg.asset, "asset_type", None) != "crypto" else (leg.asset, leg.quote)
            leg_exchange = getattr(leg, "exchange", None) or getattr(order, "exchange", None)
            try:
                timestep = getattr(self.data_source, "_timestep", "minute")
                try:
                    ohlc = self.data_source.get_historical_prices(
                        asset=asset,
                        length=2,
                        quote=leg.quote,
                        timeshift=0 if str(timestep) == "day" else -1,
                        timestep=timestep,
                        **({"exchange": leg_exchange} if leg_exchange is not None else {}),
                    )
                except TypeError:
                    ohlc = self.data_source.get_historical_prices(
                        asset=asset,
                        length=2,
                        quote=leg.quote,
                        timeshift=0 if str(timestep) == "day" else -1,
                        timestep=timestep,
                    )
                if str(timestep) == "day" and ohlc is not None and not ohlc.empty:
                    try:
                        df_check = getattr(ohlc, "df", None)
                        last_dt = df_check.index.max() if df_check is not None and hasattr(df_check, "index") else None

                        def _ny_date(value):
                            ts = safe_tz_localize(pd.Timestamp(value), "America/New_York")
                            return ts.date()

                        if last_dt is not None and _ny_date(last_dt) < _ny_date(self.datetime):
                            try:
                                ohlc_next = self.data_source.get_historical_prices(
                                    asset=asset,
                                    length=2,
                                    quote=leg.quote,
                                    timeshift=-1,
                                    timestep=timestep,
                                    **({"exchange": leg_exchange} if leg_exchange is not None else {}),
                                )
                            except TypeError:
                                ohlc_next = self.data_source.get_historical_prices(
                                    asset=asset,
                                    length=2,
                                    quote=leg.quote,
                                    timeshift=-1,
                                    timestep=timestep,
                                )
                            if ohlc_next is not None and not ohlc_next.empty:
                                ohlc = ohlc_next
                    except Exception:
                        pass
            except Exception:
                ohlc = None

            open_price = None
            df = getattr(ohlc, "df", None) if ohlc is not None else None
            if df is not None:
                try:
                    if hasattr(df, "index"):
                        open_price = df["open"].iloc[-1]
                    else:
                        open_price = df["open"][-1]
                except Exception:
                    open_price = None

            open_price = self._coerce_price(open_price)
            price_source = "market"
            if open_price is None or self._is_invalid_price(open_price):
                open_price = None
                if self._is_option_asset(getattr(leg, "asset", None)):
                    open_price, price_source = self._option_fill_price_at_bar(leg)
                    open_price = self._coerce_price(open_price)
                if open_price is None or self._is_invalid_price(open_price):
                    return False
            priced_legs.append((leg, float(open_price), price_source))

        for leg, open_price, price_source in priced_legs:
            leg.trade_slippage = 0.0
            setattr(leg, "_price_source", price_source)
            if price_source != "market":
                self._record_fill_price_source(price_source)
            if audit_enabled:
                self._audit_merge(
                    leg,
                    {
                        "fill.model": (
                            "market_open_fallback_leg" if price_source == "market"
                            else f"market_{price_source}_fallback_leg"
                        ),
                        "fill.price": float(open_price),
                        "parent.identifier": getattr(order, "identifier", None),
                        "bar.open": float(open_price),
                        "data_source": getattr(getattr(self, "data_source", None), "SOURCE", None),
                        "timestep": getattr(getattr(self, "data_source", None), "_timestep", None),
                    },
                    overwrite=False,
                )
                self._audit_merge(leg, shared_underlying_fields, overwrite=False)
            self._execute_filled_order(
                order=leg,
                price=float(open_price),
                filled_quantity=leg.quantity,
                strategy=strategy,
            )

        return True

    def _limit_fills_at_open(self, order, open_):
        """True when a limit order is already marketable at the bar's open (a gap)."""
        open_val = self._coerce_price(open_)
        limit_val = self._coerce_price(order.limit_price)
        if open_val is None or limit_val is None:
            return False
        if order.is_buy_order():
            return limit_val >= open_val
        return limit_val <= 0 or limit_val <= open_val

    def _linked_exit_fill_price(self, order, open_, high, low, *, want_limit, at_open_only=False):
        """Price the one-cancels-other sibling of ``order`` would fill at on this bar.

        Used only to settle a bar that reaches both a bracket/OCO target and its
        stop. Pure: it never changes the sibling. ``want_limit`` selects which kind
        of sibling counts; ``at_open_only`` counts a limit sibling only when the bar
        opened beyond it.
        """
        sibling = getattr(order, "dependent_order", None)
        if (
            sibling is None
            or sibling is order
            or getattr(sibling, "dependent_order", None) is not order
            or not sibling.is_active()
            or getattr(sibling, "dependent_order_filled", False)
            or sibling.asset != order.asset
        ):
            return None
        side = "buy" if sibling.is_buy_order() else "sell"
        sibling_type = sibling.order_type
        if want_limit:
            if sibling_type != Order.OrderType.LIMIT:
                return None
            if at_open_only and not self._limit_fills_at_open(sibling, open_):
                return None
            return self.limit_order(sibling.limit_price, side, open_, high, low)
        if sibling_type == Order.OrderType.STOP:
            return self.stop_order(sibling.stop_price, side, open_, high, low)
        if sibling_type == Order.OrderType.STOP_LIMIT:
            if getattr(sibling, "price_triggered", False):
                return self.limit_order(sibling.limit_price, side, open_, high, low)
            triggered = self.stop_order(sibling.stop_price, side, open_, high, low)
            if triggered is None:
                return None
            return self.limit_order(sibling.limit_price, side, triggered, high, low)
        if sibling_type == Order.OrderType.TRAIL:
            trail = sibling.get_current_trail_stop_price()
            return self.stop_order(trail, side, open_, high, low) if trail else None
        return None

    def limit_order(self, limit_price, side, open_, high, low):
        """Limit order logic."""
        open_val = self._coerce_price(open_)
        high_val = self._coerce_price(high)
        low_val = self._coerce_price(low)
        limit_val = self._coerce_price(limit_price)

        # For limit orders:
        # - bar prices must be strictly positive
        # - limit prices must be present (not None/NaN)
        #
        # BUT: allow `limit_price <= 0` as a shorthand for "marketable sell" (common pattern: sell limit @ 0).
        # This is used in tests and real strategies to express "fill immediately at best available price".
        if any(self._is_invalid_price(val) for val in (open_val, high_val, low_val)):
            return None
        if limit_val is None:
            return None
        try:
            if isinstance(limit_val, float) and math.isnan(limit_val):
                return None
            if pd.isna(limit_val):
                return None
        except Exception:
            pass

        # Gap Up case: Limit wasn't triggered by previous candle but current candle opens higher, fill it now
        if side == "sell" and (limit_val <= 0 or limit_val <= open_val):
            return open_val

        # Gap Down case: Limit wasn't triggered by previous candle but current candle opens lower, fill it now
        if side == "buy" and limit_val >= open_val:
            return open_val

        # Current candle triggered limit normally
        if low_val <= limit_val <= high_val:
            return limit_val

        # Limit has not been met
        return None

    def stop_order(self, stop_price, side, open_, high, low):
        """Stop order logic."""
        open_val = self._coerce_price(open_)
        high_val = self._coerce_price(high)
        low_val = self._coerce_price(low)
        stop_val = self._coerce_price(stop_price)

        if any(self._is_invalid_price(val) for val in (open_val, high_val, low_val, stop_val)):
            return None

        # Gap Down case: Stop wasn't triggered by previous candle but current candle opens lower, fill it now
        if side == "sell" and stop_val >= open_val:
            return open_val

        # Gap Up case: Stop wasn't triggered by previous candle but current candle opens higher, fill it now
        if side == "buy" and stop_val <= open_val:
            return open_val

        # Current candle triggered stop normally
        if low_val <= stop_val <= high_val:
            return stop_val

        # Stop has not been met
        return None

    # =========Market functions=======================
    def get_last_bar(self, asset):
        """Returns OHLCV dictionary for last bar of the asset."""
        return self.data_source.get_historical_prices(asset, 1)

    # ==========Processing streams data=======================

    def _get_stream_object(self):
        """get the broker stream connection"""
        stream = CustomStream()
        return stream

    def _register_stream_events(self):
        """Register the function on_trade_event
        to be executed on each trade_update event"""
        broker = self

        @broker.stream.add_action(broker.NEW_ORDER)
        def on_trade_event(order):
            try:
                broker._process_trade_event(
                    order,
                    broker.NEW_ORDER,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.PLACEHOLDER_ORDER)
        def on_trade_event(order):
            try:
                broker._process_trade_event(
                    order,
                    broker.PLACEHOLDER_ORDER,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.FILLED_ORDER)
        def on_trade_event(order, price, filled_quantity, quantity=None, multiplier=1):
            try:
                broker._process_trade_event(
                    order,
                    broker.FILLED_ORDER,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=multiplier,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.PARTIALLY_FILLED_ORDER)
        def on_partial(order, price, filled_quantity=None, quantity=None, multiplier=1):
            broker._process_trade_event(
                order, broker.PARTIALLY_FILLED_ORDER, price=price,
                filled_quantity=filled_quantity if filled_quantity is not None else quantity, multiplier=multiplier,
            )

        @broker.stream.add_action(broker.CANCELED_ORDER)
        def on_trade_event(order, **payload):
            try:
                broker._process_trade_event(
                    order,
                    broker.CANCELED_ORDER,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.MODIFIED_ORDER)
        def on_trade_event(order, price):
            try:
                broker._process_trade_event(
                    order,
                    broker.MODIFIED_ORDER,
                    price=price,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.CASH_SETTLED)
        def on_trade_event(order, price, filled_quantity):
            try:
                broker._process_trade_event(
                    order,
                    broker.CASH_SETTLED,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.ASSIGNED)
        def on_trade_event(order, price, filled_quantity):
            try:
                broker._process_trade_event(
                    order,
                    broker.ASSIGNED,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.EXERCISED)
        def on_trade_event(order, price, filled_quantity):
            try:
                broker._process_trade_event(
                    order,
                    broker.EXERCISED,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier,
                )
                return True
            except:
                logger.error(traceback.format_exc())

        @broker.stream.add_action(broker.EXPIRED_OPTION)
        def on_trade_event(order, price, filled_quantity):
            try:
                broker._process_trade_event(
                    order,
                    broker.EXPIRED_OPTION,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier,
                )
                return True
            except:
                logger.error(traceback.format_exc())

    def _run_stream(self):
        self._stream_established()
        self.stream._run()

    def _pull_positions(self, strategy):
        """Get the account positions. return a list of
        position objects"""
        response = self._pull_broker_positions(strategy)
        result = self._parse_broker_positions(response, strategy.name)
        return result

    def _pull_position(self, strategy, asset):
        """
        Pull a single position from the broker that matches the asset and strategy. If no position is found, None is
        returned.

        Parameters
        ----------
        strategy: Strategy
            The strategy object that placed the order to pull
        asset: Asset
            The asset to pull the position for

        Returns
        -------
        Position
            The position object for the asset and strategy if found, otherwise None
        """
        response = self._pull_broker_position(asset)
        result = self._parse_broker_position(response, strategy)
        return result
