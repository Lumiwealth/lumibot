from __future__ import annotations

import math
import os
import time
import threading
from collections import deque
from abc import ABC, abstractmethod
from queue import Queue
from threading import RLock, Thread

from lumibot._lazy_imports import LazyLogger, LazyModule, LazyStrategyLogger, lazy_class

logger = LazyLogger(__name__)
TYPE_CHECKING = False

from ..trading_builtins import SafeList, SafeOrderDict

if TYPE_CHECKING:
    from ..data_sources import DataSource
    from ..entities import CashEvent, Position, Quote

pd = LazyModule("pandas")
mcal = LazyModule("pandas_market_calendars")
datetime = lazy_class("datetime", "datetime")
timedelta = lazy_class("datetime", "timedelta")
timezone = lazy_class("datetime", "timezone")
Asset = lazy_class("lumibot.entities", "Asset")
Order = lazy_class("lumibot.entities", "Order")
Decimal = lazy_class("decimal", "Decimal")


def colored(*args, **kwargs):
    from termcolor import colored as _colored

    return _colored(*args, **kwargs)


def _json_dumps(*args, **kwargs):
    import json

    return json.dumps(*args, **kwargs)


def _local_tz():
    from dateutil import tz

    return tz.tzlocal()


def _cash_event_class():
    from ..entities import CashEvent

    return CashEvent


def _position_class():
    from ..entities import Position

    return Position


def _quote_class():
    from ..entities import Quote

    return Quote


_LAZY_ENTITY_EXPORTS = {
    "CashEvent": _cash_event_class,
    "Position": _position_class,
    "Quote": _quote_class,
}


def __getattr__(name):
    factory = _LAZY_ENTITY_EXPORTS.get(name)
    if factory is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = factory()
    globals()[name] = value
    return value


def coerce_object_columns_to_json_strings(*args, **kwargs):
    from lumibot.tools.parquet_utils import coerce_object_columns_to_json_strings as _impl

    return _impl(*args, **kwargs)


def is_parquet_required(*args, **kwargs):
    from lumibot.tools.parquet_utils import is_parquet_required as _impl

    return _impl(*args, **kwargs)


def write_parquet_with_logging(*args, **kwargs):
    from lumibot.tools.parquet_utils import write_parquet_with_logging as _impl

    return _impl(*args, **kwargs)

DEFAULT_CLEANUP_CONFIG = {
    "enabled": True,
    "cleanup_interval_iterations": 100,  # Clean up every 100 trading iterations
    "retention_policies": {
        "filled_orders": {
            "max_age_days": 30,      # Keep orders for 30 days
            "max_count": 10000,      # Keep max 10,000 orders
            "min_keep": 100          # Always keep at least 100 recent orders
        },
        "canceled_orders": {
            "max_age_days": 7,       # Keep canceled orders for 7 days
            "max_count": 1000,       # Keep max 1,000 canceled orders  
            "min_keep": 50           # Always keep at least 50 recent orders
        },
        "error_orders": {
            "max_age_days": 30,      # Keep error orders for 30 days
            "max_count": 1000,       # Keep max 1,000 error orders
            "min_keep": 50           # Always keep at least 50 recent orders
        },
        "filled_positions": {
            "max_age_days": 30,      # Keep positions for 30 days
            "max_count": 5000,       # Keep max 5,000 positions
            "min_keep": 100          # Always keep at least 100 recent positions
        }
    }
}

# PERF: Trade event logs are append-only and can be very large in backtests. Building a full
# per-event dict (dozens of keys) is expensive and dominates hot-path CPU when a strategy submits
# many orders. For the common case where audits are disabled, store a compact tuple instead and
# materialize a DataFrame lazily with a fixed schema.
TRADE_EVENT_LOG_COLUMNS = (
    "time",
    "strategy",
    "exchange",
    "identifier",
    "symbol",
    "side",
    "type",
    "status",
    "price",
    "filled_quantity",
    "multiplier",
    "trade_cost",
    "trade_slippage",
    "time_in_force",
    "asset.right",
    "asset.strike",
    "asset.multiplier",
    "asset.expiration",
    "asset.asset_type",
    "price_source",
    "event_kind",
    "event_id",
    "cash_event_type",
    "cash_event_amount",
    "cash_event_currency",
    "cash_event_description",
    "cash_event_direction",
    "cash_event_reason",
    "is_external_cash_flow",
    "cash_event_raw_type",
    "cash_event_raw_subtype",
    "cash_event_broker_name",
    "cash_event_broker_event_id",
    "asset.contract_spec",
)

# Consolidate errors from different brokers into a single class that can be easily caught even
# if the user decides to switch brokers.
class LumibotBrokerAPIError(Exception):
    pass


class OrderSubmissionUncertain(LumibotBrokerAPIError):
    """A broker may have accepted a submission and must be queried before retrying."""


# How a broker holds an order. One declaration per broker class (Broker.ORDER_SUPPORT)
# answers supports_order(), drives the refusal in submit_order(), and is checked
# against the real request builders by tests/test_broker_order_type_contract.py.
ORDER_NATIVE = "native"            # sent to the broker; it holds the order even if LumiBot stops
ORDER_SIMULATED = "simulated"      # LumiBot watches and acts; only works while the strategy runs
ORDER_UNSUPPORTED = "unsupported"  # refused with a plain error, nothing is sent
ORDER_UNKNOWN = "unknown"          # this broker has not declared it; LumiBot sends it as asked

_ORDER_SUPPORT_LABELS = {
    "market": "market orders",
    "limit": "limit orders",
    "stop": "stop orders",
    "stop_limit": "stop-limit orders",
    "trailing_stop": "trailing stop orders",
    "smart_limit": "smart limit orders",
    "simple": "simple orders",
    "bracket": "bracket orders",
    "oto": "OTO orders",
    "oco": "OCO orders",
    "multileg": "multi-leg orders",
    "multileg_bracket": "multi-leg bracket orders",
    "trailing_leg": "trailing stop legs on bracket, OTO or OCO orders",
    "stop_limit_leg": "stop-limit legs on bracket or OTO orders",
}

_CAPABILITY_BASE_ORDER_TYPES = ("market", "limit", "stop", "stop_limit", "trailing_stop")
_CAPABILITY_ORDER_TYPES = (*_CAPABILITY_BASE_ORDER_TYPES, "smart_limit")
_CAPABILITY_COMPOUND_CLASSES = ("bracket", "oco", "oto")
_CAPABILITY_ORDER_CLASSES = ("simple", "bracket", "oco", "oto", "multileg", "multileg_bracket")
_CAPABILITY_EXTRA_FEATURES = ("trailing_leg", "stop_limit_leg")
_SMART_LIMIT_SIMULATED_REASON = (
    "LumiBot re-prices smart limit orders only while the strategy is running; "
    "the last limit price stays at the broker when it stops."
)


class OrderSupport(tuple):
    """Answer from Broker.supports_order: ``mode`` and a plain ``reason``.

    ``supported`` is True for native or simulated orders, False when the broker
    refuses them and None when the broker has not declared the case.
    """

    __slots__ = ()

    def __new__(cls, mode, reason):
        return super().__new__(cls, (mode, reason))

    mode = property(lambda self: self[0])
    reason = property(lambda self: self[1])

    @property
    def supported(self):
        return {ORDER_NATIVE: True, ORDER_SIMULATED: True, ORDER_UNSUPPORTED: False}.get(self.mode)

    @property
    def native(self):
        return self.mode == ORDER_NATIVE

    @property
    def simulated(self):
        return self.mode == ORDER_SIMULATED

    def __repr__(self):
        return f"OrderSupport(mode={self.mode!r}, reason={self.reason!r})"

class Broker(ABC):
    # Metainfo
    IS_BACKTESTING_BROKER = False
    REQUIRES_ORDERS_THREAD = False
    _REQUIRE_EXECUTION_PRICE_ON_OBSERVATION = False

    # Trading events flags
    NEW_ORDER = "new"
    CANCELED_ORDER = "canceled"
    FILLED_ORDER = "fill"
    MODIFIED_ORDER = "modified"
    PARTIALLY_FILLED_ORDER = "partial_fill"
    CASH_SETTLED = "cash_settled"
    ASSIGNED = "assigned"
    EXERCISED = "exercised"
    EXPIRED_OPTION = "expired"
    ERROR_ORDER = "error"
    PLACEHOLDER_ORDER = "placeholder"
    # Trade-event log status of a multi-leg parent once every leg filled (a log row only, not an
    # order status). Not a fill status, so trade counters keep counting the legs only.
    MULTILEG_LEGS_FILLED = "legs_filled"

    @staticmethod
    def _truthy_env(value: str | None) -> bool:
        return (value or "").strip().lower() in {"1", "true", "yes", "y", "on"}

    def _normalize_symbol_for_internal(self, symbol: object, asset_type: object = "stock"):
        """Normalize a broker/native symbol into LumiBot's canonical internal format."""
        from lumibot.tools.symbol_normalization import normalize_symbol_for_internal

        return normalize_symbol_for_internal(symbol, asset_type=asset_type)

    def _normalize_symbol_for_broker(
        self,
        symbol: object,
        asset_type: object = "stock",
        broker_name: str | None = None,
    ):
        """Normalize an internal symbol into this broker's preferred native format."""
        from lumibot.tools.symbol_normalization import normalize_symbol_for_broker

        effective_broker_name = broker_name or getattr(self, "name", "")
        return normalize_symbol_for_broker(symbol, broker_name=effective_broker_name, asset_type=asset_type)

    def get_cash_events(
        self,
        *,
        since: datetime | None = None,
        limit: int | None = 100,
    ) -> list[CashEvent]:
        """Return normalized broker cash events.

        Live brokers can override this to surface deposits, withdrawals, interest, dividends,
        fees, and other non-trade cash activity. The default implementation returns an empty
        list so unsupported brokers remain no-op.
        """
        return []

    def record_cash_event(
        self,
        cash_event: CashEvent,
        *,
        strategy: str | None = None,
        exchange: str | None = None,
        reason: str | None = None,
        occurred_at: datetime | None = None,
    ) -> None:
        """Append a normalized cash event to the broker's event log.

        Backtests use this to surface deposits, withdrawals, and financing as first-class rows in
        the existing trade-event stream so downstream artifacts can render them without requiring a
        separate cash-event file.
        """
        if not getattr(self, "_trade_event_log_enabled", True):
            return
        if not isinstance(cash_event, _cash_event_class()):
            raise ValueError("cash_event must be a CashEvent")

        event_time = occurred_at or cash_event.occurred_at
        audit_enabled = getattr(self, "_backtest_audit_enabled", None)
        if audit_enabled is None:
            audit_enabled = self._truthy_env(os.environ.get("LUMIBOT_BACKTEST_AUDIT"))

        if audit_enabled:
            new_row = {
                "time": event_time,
                "strategy": strategy,
                "exchange": exchange,
                "identifier": cash_event.event_id,
                "symbol": None,
                "side": cash_event.direction,
                "type": "cash_event",
                "status": cash_event.event_type,
                "price": None,
                "filled_quantity": None,
                "multiplier": None,
                "trade_cost": None,
                "trade_slippage": None,
                "time_in_force": None,
                "asset.right": None,
                "asset.strike": None,
                "asset.multiplier": None,
                "asset.expiration": None,
                "asset.asset_type": None,
                "price_source": None,
                "event_kind": "cash_event",
                "event_id": cash_event.event_id,
                "cash_event_type": cash_event.event_type,
                "cash_event_amount": cash_event.amount,
                "cash_event_currency": cash_event.currency,
                "cash_event_description": cash_event.description,
                "cash_event_direction": cash_event.direction,
                "cash_event_reason": reason,
                "is_external_cash_flow": cash_event.is_external_cash_flow,
                "cash_event_raw_type": cash_event.raw_type,
                "cash_event_raw_subtype": cash_event.raw_subtype,
                "cash_event_broker_name": cash_event.broker_name,
                "cash_event_broker_event_id": cash_event.broker_event_id,
                "asset.contract_spec": None,
            }
        else:
            new_row = (
                event_time,
                strategy,
                exchange,
                cash_event.event_id,
                None,
                cash_event.direction,
                "cash_event",
                cash_event.event_type,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "cash_event",
                cash_event.event_id,
                cash_event.event_type,
                cash_event.amount,
                cash_event.currency,
                cash_event.description,
                cash_event.direction,
                reason,
                cash_event.is_external_cash_flow,
                cash_event.raw_type,
                cash_event.raw_subtype,
                cash_event.broker_name,
                cash_event.broker_event_id,
                None,
            )

        self._trade_event_log_rows.append(new_row)
        self._trade_event_log_df_cache = None

    def record_corporate_action_event(
        self,
        *,
        action_type: str,
        asset: Asset,
        strategy: str | None = None,
        ratio: float | None = None,
        quantity_before: float | None = None,
        quantity_after: float | None = None,
        occurred_at: datetime | None = None,
        description: str | None = None,
    ) -> None:
        """Append a non-cash corporate-action row to the trade-event stream."""
        if not getattr(self, "_trade_event_log_enabled", True):
            return

        event_time = occurred_at
        if event_time is None:
            data_source = getattr(self, "data_source", None)
            event_time = getattr(data_source, "_datetime", None)
            if event_time is None and data_source is not None:
                get_datetime = getattr(data_source, "get_datetime", None)
                if callable(get_datetime):
                    event_time = get_datetime()
        if event_time is None:
            event_time = datetime.now(timezone.utc)

        symbol = getattr(asset, "symbol", str(asset))
        normalized_action_type = str(action_type or "corporate_action").strip().lower() or "corporate_action"
        ratio_text = "" if ratio is None else f":{float(ratio):.12g}"
        event_id = f"corporate_action:{normalized_action_type}:{strategy or ''}:{symbol}:{event_time.date()}{ratio_text}"
        event_description = description or (
            f"{symbol} {normalized_action_type}"
            + (f" ratio={float(ratio):.6f}" if ratio is not None else "")
            + (
                f" quantity {float(quantity_before):.6f}->{float(quantity_after):.6f}"
                if quantity_before is not None and quantity_after is not None
                else ""
            )
        )
        raw_subtype_parts = []
        if ratio is not None:
            raw_subtype_parts.append(f"ratio={float(ratio):.12g}")
        if quantity_before is not None:
            raw_subtype_parts.append(f"quantity_before={float(quantity_before):.12g}")
        if quantity_after is not None:
            raw_subtype_parts.append(f"quantity_after={float(quantity_after):.12g}")
        raw_subtype = ";".join(raw_subtype_parts) or None

        audit_enabled = getattr(self, "_backtest_audit_enabled", None)
        if audit_enabled is None:
            audit_enabled = self._truthy_env(os.environ.get("LUMIBOT_BACKTEST_AUDIT"))

        if audit_enabled:
            new_row = {
                "time": event_time,
                "strategy": strategy,
                "exchange": None,
                "identifier": event_id,
                "symbol": symbol,
                "side": "neutral",
                "type": "corporate_action",
                "status": normalized_action_type,
                "price": ratio,
                "filled_quantity": quantity_after,
                "multiplier": None,
                "trade_cost": None,
                "trade_slippage": None,
                "time_in_force": None,
                "asset.right": asset.right if asset is not None else None,
                "asset.strike": asset.strike if asset is not None else None,
                "asset.multiplier": asset.multiplier if asset is not None else None,
                "asset.expiration": asset.expiration if asset is not None else None,
                "asset.asset_type": asset.asset_type if asset is not None else None,
                "price_source": None,
                "event_kind": "corporate_action",
                "event_id": event_id,
                "cash_event_type": None,
                "cash_event_amount": None,
                "cash_event_currency": None,
                "cash_event_description": event_description,
                "cash_event_direction": "neutral",
                "cash_event_reason": normalized_action_type,
                "is_external_cash_flow": False,
                "cash_event_raw_type": normalized_action_type,
                "cash_event_raw_subtype": raw_subtype,
                "cash_event_broker_name": self.name,
                "cash_event_broker_event_id": event_id,
                "asset.contract_spec": None,
            }
        else:
            new_row = (
                event_time,
                strategy,
                None,
                event_id,
                symbol,
                "neutral",
                "corporate_action",
                normalized_action_type,
                ratio,
                quantity_after,
                None,
                None,
                None,
                None,
                asset.right if asset is not None else None,
                asset.strike if asset is not None else None,
                asset.multiplier if asset is not None else None,
                asset.expiration if asset is not None else None,
                asset.asset_type if asset is not None else None,
                None,
                "corporate_action",
                event_id,
                None,
                None,
                None,
                event_description,
                "neutral",
                normalized_action_type,
                False,
                normalized_action_type,
                raw_subtype,
                self.name,
                event_id,
                None,
            )

        self._trade_event_log_rows.append(new_row)
        self._trade_event_log_df_cache = None

    def __init__(self, name="", connect_stream=True, data_source: DataSource = None, option_source: DataSource = None,
                 config=None, max_workers=20, extended_trading_minutes=0, cleanup_config=None,
                 start_orders_thread=True):
        """Broker constructor"""
        # Shared Variables between threads
        self.name = name
        self._lock = RLock()
        self._positions_snapshot_started = 0
        self._positions_snapshot_applied = 0
        self._stop_event = threading.Event()  # Add stop event for clean shutdown
        self._runtime_telemetry = None
        # PERF: Backtesting is single-threaded, but SafeList lock acquisition shows up as
        # a measurable overhead in minute-level backtests. Use lock-free SafeLists in backtests
        # while keeping thread-safe lists for live brokers.
        if not self.IS_BACKTESTING_BROKER:
            Broker._enable_order_status_times()
        safelist_lock = None if self.IS_BACKTESTING_BROKER else self._lock
        # PERF: Backtests remove orders by `identifier` extremely frequently as they move through
        # the order-state buckets (unprocessed -> new -> partial -> filled/canceled/error). A
        # list-backed container makes those removals O(n) scans and shows up as a dominant CPU
        # cost in high-churn minute backtests.
        #
        # Use a dict-backed container for the "active" buckets in backtesting only (live brokers
        # remain list-backed for compatibility and because their order counts are usually small).
        order_bucket = SafeOrderDict if self.IS_BACKTESTING_BROKER else SafeList
        self._unprocessed_orders = order_bucket(safelist_lock)
        self._placeholder_orders = order_bucket(safelist_lock)
        self._new_orders = order_bucket(safelist_lock)
        self._canceled_orders = SafeList(safelist_lock)
        self._partially_filled_orders = order_bucket(safelist_lock)
        self._filled_orders = SafeList(safelist_lock)
        self._error_orders = SafeList(safelist_lock)
        self._filled_positions = SafeList(safelist_lock)
        self._subscribers = SafeList(safelist_lock)
        self.stream = None
        self._is_stream_subscribed = False
        self._tracked_orders_cache_key = None
        self._tracked_orders_cache_value = []
        self._tracked_orders_filter_cache = {}
        self._active_tracked_orders_filter_cache = {}
        self._tracked_positions_cache = {}
        self._tracked_position_cache = {}
        self._asset_potential_total_cache = {}
        # PERF: appending to a pandas DataFrame with concat on every trade event is extremely slow
        # (option-heavy intraday backtests can generate 100k+ events). Store rows in a Python list
        # and materialize a DataFrame lazily when needed.
        self._trade_event_log_enabled = True
        # In live mode we must avoid unbounded growth in long-running workers (Render/ECS).
        # Backtests keep full history for analysis.
        self._trade_event_log_max_rows = None if self.IS_BACKTESTING_BROKER else 5000
        self._trade_event_log_rows = (
            deque(maxlen=self._trade_event_log_max_rows) if self._trade_event_log_max_rows else []
        )
        self._trade_event_log_df_cache = None
        self._trade_event_log_columns = TRADE_EVENT_LOG_COLUMNS
        self._hold_trade_events = False
        self._held_trades = []
        self._config = config
        self._strategy_name = ""
        self.data_source = data_source
        self.option_source = option_source
        self.max_workers = min(max_workers, 200)
        self.quote_assets = set()  # Quote positions will never be removed from tracking during sync operations

        # Brokers like Tradier allows SPY option trading for 15 additional min after market close
        # This will need to be set directly by the strategy
        self.extended_trading_minutes = extended_trading_minutes

        # Set the state of first iteration to True. This will later be updated to False by the strategy executor
        self._first_iteration = True

        # Initialize cleanup configuration and tracking
        self._cleanup_config = self._initialize_cleanup_config(cleanup_config)
        self._iteration_counter = 0
        self._last_cleanup_time = None

        # Create an adapter with 'strategy_name' set to the instance's name
        self.logger = LazyStrategyLogger(__name__, "unknown")

        # --- Market calendar setting ---
        # StrategyExecutor relies on broker.market to decide whether trading is
        # 24/7 or should follow an exchange calendar.  Derive it from config or
        # env, else default to "NASDAQ" which is compatible with pandas-market-calendars.
        self.market = (config.get("MARKET") if config else None) or os.environ.get("MARKET") or "NASDAQ"
        # Auto-adjust market for certain known non-equity data sources when still at generic default.
        try:
            if self.market in ("NASDAQ", "NYSE", "stock") and self.data_source is not None:
                ds_name = self.data_source.__class__.__name__
                if ds_name in ("ProjectXData", "TradovateData"):
                    self.market = "us_futures"
                    logger.debug(f"Auto-set broker.market to 'us_futures' for data source {ds_name}")
                elif ds_name in ("CcxtData", "CcxtBacktestingData", "CCXTData"):
                    self.market = "24/7"
                    logger.debug(f"Auto-set broker.market to '24/7' for data source {ds_name}")
        except Exception as _auto_mkt_exc:
            logger.debug(f"Auto market inference skipped: {_auto_mkt_exc}")

        if self.data_source is None:
            raise ValueError("Broker must have a data source")

        # setting the orders queue and threads
        if not self.IS_BACKTESTING_BROKER:
            self._orders_queue = Queue()
            self._orders_thread = None
            if self.REQUIRES_ORDERS_THREAD:
                start_orders_thread = True
            if start_orders_thread:
                self._start_orders_thread()

        # setting the stream object
        if connect_stream:
            self.stream = self._get_stream_object()
            if self.stream is not None:
                self._launch_stream()

        # Trading calendar placeholder; StrategyExecutor will initialize.
        self._trading_days = None

        self._start_runtime_telemetry()

    def _get_order_health(self):
        if not hasattr(self, "_order_health"):
            from lumibot.tools.runtime_telemetry import OrderRuntimeHealth
            with getattr(self, "_lock", threading.RLock()):
                if not hasattr(self, "_order_health"):
                    self._order_health = OrderRuntimeHealth()
        return self._order_health

    def _record_order_feed(self, connected):
        try:
            self._get_order_health().feed(connected)
            if not connected and self.get_active_tracked_orders():
                self._order_contradiction("order_feed_disconnected_with_open_orders")
        except Exception:
            pass

    def _order_contradiction(self, reason):
        try:
            self._get_order_health().contradiction(reason)
            self.logger.warning("[OrderContradiction] reason=%s", reason)
        except Exception:
            pass

    def _record_foreign_callback(self):
        if not self.IS_BACKTESTING_BROKER:
            try:
                self._get_order_health().count("foreign_callback_attempts")
                self._order_contradiction("unowned_order_callback")
            except Exception:
                pass

    @staticmethod
    def _enable_order_status_times():
        """Live processes record when an order status changed; backtests skip the clock call."""
        # Do not import Order here: scheduled runs keep it unloaded until an order exists.
        import sys

        from lumibot.entities import _status_clock

        _status_clock.ENABLED = True
        order_module = sys.modules.get("lumibot.entities.order")
        if order_module is not None:
            order_module.Order._record_status_times = True

    def _speed_summary(self):
        """The live speed recorder for this broker (see lumibot.tools.speed_summary)."""
        recorder = self.__dict__.get("_speed_summary_recorder")
        if recorder is None:
            from lumibot.tools.speed_summary import SpeedSummary

            recorder = self.__dict__.setdefault("_speed_summary_recorder", SpeedSummary())
        return recorder

    def _record_fill_callback_entry(self):
        if not self.IS_BACKTESTING_BROKER:
            try:
                self._get_order_health().count("fill_callback_entries")
            except Exception:
                pass

    def _record_fill_proof(self, order, quantity):
        if self.IS_BACKTESTING_BROKER:
            return
        try:
            cumulative = sum(float(t.quantity) for t in order.transactions)
            reported = getattr(order, "_broker_reported_filled_quantity", None)
            source = getattr(order, "_observation_source", "broker_callback")
            self._get_order_health().count("fill_callbacks_enqueued")
            self.logger.info(
                "[OrderFillProof] event_quantity=%s cumulative_quantity=%s broker_filled_quantity=%s source=%s",
                quantity, cumulative, reported, source,
            )
            if cumulative > float(order.quantity):
                self._order_contradiction("filled_above_order_quantity")
            if (Order.is_equivalent_status(getattr(order, "raw_order_status", ""), self.CANCELED_ORDER)
                    and reported is not None and float(reported) == 0 and float(quantity) > 0):
                self._order_contradiction("canceled_zero_broker_filled_with_execution")
        except Exception:
            pass

    def on_order_observation(self, *, order, payload, source):
        """Optional application observation hook. Override to retain broker evidence.

        Called outside strategy decisions. Consumers own storage and must handle
        private broker data appropriately. Consumer failures never stop orders.
        """

    def _telemetry_snapshot(self) -> dict:
        """Lightweight, best-effort broker snapshot for runtime telemetry."""
        snap: dict[str, object] = {}
        try:
            snap["orders_unprocessed"] = int(len(self._unprocessed_orders))
            snap["orders_placeholder"] = int(len(self._placeholder_orders))
            snap["orders_new"] = int(len(self._new_orders))
            snap["orders_partial"] = int(len(self._partially_filled_orders))
            snap["orders_filled"] = int(len(self._filled_orders))
            snap["orders_canceled"] = int(len(self._canceled_orders))
            snap["orders_error"] = int(len(self._error_orders))
        except Exception:
            pass

        try:
            snap["positions_tracked"] = int(len(self._filled_positions))
        except Exception:
            pass

        try:
            snap["trade_events_rows"] = int(len(self._trade_event_log_rows))
        except Exception:
            pass

        for key in (
            "_telemetry_polls_total",
            "_telemetry_events_dispatched_total",
            "_telemetry_orders_seen_max",
        ):
            try:
                if hasattr(self, key):
                    snap[key.removeprefix("_telemetry_")] = int(getattr(self, key))
            except Exception:
                continue

        if not self.IS_BACKTESTING_BROKER and hasattr(self, "_order_health"):
            snap["order_health"] = self._order_health.snapshot()
        return snap

    def _start_runtime_telemetry(self) -> None:
        """Start always-on runtime memory telemetry (best-effort)."""
        try:
            raw_telemetry = os.environ.get("LUMIBOT_TELEMETRY")
            if raw_telemetry is None and self._truthy_env(os.environ.get("LUMIBOT_SCHEDULED_EXECUTION")):
                return
            if raw_telemetry is not None and not self._truthy_env(raw_telemetry):
                return

            from lumibot.tools.runtime_telemetry import RuntimeTelemetryConfig, RuntimeTelemetryEmitter

            cfg = RuntimeTelemetryConfig.from_env(is_backtesting=bool(self.IS_BACKTESTING_BROKER))
            if not cfg.enabled:
                return

            self._runtime_telemetry = RuntimeTelemetryEmitter(
                broker=self,
                stop_event=self._stop_event,
                config=cfg,
                logger=getattr(self, "logger", None),
            )
            self._runtime_telemetry.start()
        except Exception:
            return

    # --- Trading calendar initialization ---
    def initialize_market_calendars(self, trading_days_df):
        """Initialize broker trading calendar from a DataFrame.

        Sorts by market_close and sets index for fast lookups; stores
        DataFrame on the broker as `_trading_days`.
        """
        if trading_days_df is None:
            self._trading_days = None
            return
        try:
            df = trading_days_df.sort_values('market_close').copy()
            df.set_index('market_close', inplace=True)
            self._trading_days = df
        except Exception:
            # If trading_days_df is already indexed/sorted, accept as-is
            self._trading_days = trading_days_df

    def _update_attributes_from_config(self, config):
        value_dict = config
        if not isinstance(config, dict):
            value_dict = config.__dict__

        for key in value_dict:
            attr = "is_paper" if "paper" in key.lower() else key.lower()
            if hasattr(self, attr):
                setattr(self, attr, config[key])

    # =================================================================================
    # ================================ Cleanup Methods ===============================

    def _initialize_cleanup_config(self, cleanup_config):
        """Initialize cleanup configuration with defaults."""
        if cleanup_config is None:
            return DEFAULT_CLEANUP_CONFIG.copy()
        
        # Start with defaults and merge user config
        import copy
        config = copy.deepcopy(DEFAULT_CLEANUP_CONFIG)
        
        if cleanup_config:
            # Update top-level settings
            for key in ["enabled", "cleanup_interval_iterations"]:
                if key in cleanup_config:
                    config[key] = cleanup_config[key]
            
            # Merge retention policies
            if "retention_policies" in cleanup_config:
                for policy_name, policy_config in cleanup_config["retention_policies"].items():
                    if policy_name in config["retention_policies"]:
                        # Merge individual policy settings, preserving defaults
                        config["retention_policies"][policy_name].update(policy_config)
                    else:
                        config["retention_policies"][policy_name] = policy_config
        
        return config

    def _cleanup_old_tracking_data(self):
        """Perform cleanup of old orders and positions based on configured policies."""
        if not self._cleanup_config.get("enabled", True):
            return
            
        current_time = self.data_source.get_datetime()
        cleanup_stats = {}
        
        # Clean up each type of tracking data
        for list_name, policy in self._cleanup_config["retention_policies"].items():
            list_obj = getattr(self, f"_{list_name}", None)
            if list_obj is None:
                continue
                
            initial_count = len(list_obj)
            removed_count = self._cleanup_tracking_list(list_obj, policy, current_time)
            cleanup_stats[list_name] = {
                "initial_count": initial_count,
                "removed_count": removed_count, 
                "final_count": len(list_obj)
            }
        
        # Log cleanup results if any items were removed
        if any(stats["removed_count"] > 0 for stats in cleanup_stats.values()):
            self.logger.info(f"Memory cleanup completed: {cleanup_stats}")
        
        self._last_cleanup_time = current_time

    def _cleanup_tracking_list(self, safe_list, policy, current_time):
        """Clean up a specific SafeList based on retention policy."""
        items = safe_list.get_list()
        if len(items) <= policy.get("min_keep", 0):
            return 0  # Don't clean up if below minimum threshold
        
        max_age_days = policy.get("max_age_days")
        max_count = policy.get("max_count")
        min_keep = policy.get("min_keep", 0)

        # PERF (backtesting): these tracking lists are append-only in deterministic chronological
        # order. Sorting (O(n log n)) and repeated `remove()` scans are major hot spots in long
        # backtests, especially for strategies that trade frequently.
        #
        # In backtesting, prefer a cheap short-circuit when nothing could be removed, and use
        # `trim_to_last()` for count-based retention.
        if getattr(self, "IS_BACKTESTING_BROKER", False):
            item_count = len(items)

            # Short-circuit: under max_count AND oldest item within age window => nothing to do.
            if max_count and item_count <= int(max_count or 0) and max_age_days:
                try:
                    oldest_ts = self._get_item_timestamp(items[0]) if items else None
                    if oldest_ts is not None and (current_time - oldest_ts).days < int(max_age_days):
                        return 0
                except Exception:
                    pass
            if max_count and item_count <= int(max_count or 0) and not max_age_days:
                return 0

            removed_total = 0

            # Age retention (when configured): drop oldest until cutoff, keeping `min_keep`.
            if max_age_days:
                cutoff = current_time - timedelta(days=int(max_age_days))
                drop = 0
                for item in items:
                    try:
                        ts = self._get_item_timestamp(item)
                    except Exception:
                        ts = None
                    if ts is None or ts >= cutoff:
                        break
                    drop += 1
                keep_last_age = max(int(min_keep or 0), item_count - drop)
                removed_total += safe_list.trim_to_last(keep_last_age)

            # Count retention (when configured): keep the most recent `max_count` items (but never
            # fewer than `min_keep`).
            if max_count:
                keep_last_count = max(int(min_keep or 0), int(max_count or 0))
                removed_total += safe_list.trim_to_last(keep_last_count)

            return removed_total

        # Default (live + unknown ordering): sort by age (newest first) to preserve recent items.
        items_to_remove = []
        sorted_items = sorted(items, key=self._get_item_timestamp, reverse=True)

        for i, item in enumerate(sorted_items):
            should_remove = False

            # Always keep minimum number of recent items
            if i < min_keep:
                continue

            # Remove by age
            if max_age_days and self._is_item_too_old(item, current_time, max_age_days):
                should_remove = True

            # Remove by count (keep most recent)
            if max_count and i >= max_count:
                should_remove = True

            if should_remove:
                items_to_remove.append(item)

        # Remove items (thread-safe)
        for item in items_to_remove:
            try:
                safe_list.remove(item)
            except ValueError:
                # Item might have been removed by another thread
                pass

        return len(items_to_remove)

    def _get_item_timestamp(self, item):
        """Get the timestamp to use for age-based cleanup."""
        if hasattr(item, 'broker_update_date') and item.broker_update_date:
            return item.broker_update_date
        elif hasattr(item, 'broker_create_date') and item.broker_create_date:
            return item.broker_create_date
        elif hasattr(item, '_date_created') and item._date_created:
            return item._date_created
        else:
            # Fallback to current time (won't be cleaned up)
            return self.data_source.get_datetime()

    def _is_item_too_old(self, item, current_time, max_age_days):
        """Check if an item is too old based on retention policy."""
        item_time = self._get_item_timestamp(item)
        if item_time is None:
            return False
        
        age_delta = current_time - item_time
        return age_delta.days >= max_age_days

    def _trigger_periodic_cleanup(self):
        """Trigger cleanup based on iteration counter."""
        self._iteration_counter += 1
        cleanup_interval = self._cleanup_config.get("cleanup_interval_iterations", 100)
        
        if self._iteration_counter % cleanup_interval == 0:
            try:
                self._cleanup_old_tracking_data()
            except Exception as e:
                self.logger.warning(f"Memory cleanup failed: {e}")

    def force_cleanup(self):
        """Force immediate cleanup of old tracking data (for testing or manual cleanup)."""
        try:
            self._cleanup_old_tracking_data()
            self.logger.info("Manual cleanup completed successfully")
        except Exception as e:
            self.logger.error(f"Manual cleanup failed: {e}")

    def cleanup_streams(self):
        """Clean up stream threads properly to prevent segmentation faults"""
        if hasattr(self, "_order_health") and not getattr(self, "_order_health_summary_logged", False):
            try:
                self._order_health.feed(False) if self._order_health.feed_started is not None else None
                self.logger.info("[OrderRunHealth] %s", _json_dumps(self._order_health.snapshot(), sort_keys=True))
                self._order_health_summary_logged = True
            except Exception:
                pass
        # Set stop event to signal all threads to stop
        if hasattr(self, '_stop_event'):
            self._stop_event.set()

        # Stop the stream
        if hasattr(self, 'stream') and self.stream:
            try:
                self.stream.stop()
            except Exception as e:
                if hasattr(self, 'logger'):
                    self.logger.warning(f"Error stopping stream: {e}")

        # Clean up the orders queue
        if hasattr(self, '_orders_queue'):
            try:
                # Clear the queue to unblock any waiting threads
                while not self._orders_queue.empty():
                    self._orders_queue.get_nowait()
                    self._orders_queue.task_done()
            except:
                pass

        # Wait for threads to finish
        if hasattr(self, '_orders_thread') and self._orders_thread:
            try:
                self._orders_thread.join(timeout=1)
            except:
                pass

        if getattr(self, "_runtime_telemetry", None) is not None:
            try:
                self._runtime_telemetry.join(timeout=1)  # type: ignore[union-attr]
            except Exception:
                pass

    def __del__(self):
        """Cleanup when broker is destroyed"""
        try:
            self.cleanup_streams()
        except:
            pass  # Suppress any errors during cleanup

    # =================================================================================
    # ================================ Required Implementations========================
    # =========Order Handling=======================
    @abstractmethod
    def cancel_order(self, order: Order) -> None:
        """Cancel an order at the broker"""
        pass

    @abstractmethod
    def _modify_order(self, order: Order, limit_price: Union[float, None] = None,
                      stop_price: Union[float, None] = None):
        """
        Modify an order at the broker. Nothing will be done for orders that are already cancelled or filled. You are
        only allowed to change the limit price and/or stop price. If you want to change the quantity,
        you must cancel the order and submit a new one.
        """
        pass

    @abstractmethod
    def _submit_order(self, order: Order) -> Order:
        """Submit an order to the broker"""
        pass

    # =========Account functions=======================
    @abstractmethod
    def _get_balances_at_broker(self, quote_asset: Asset, strategy) -> tuple:
        """
        Get the actual cash balance at the broker.
        Parameters
        ----------
        quote_asset : Asset
            The quote asset to get the balance of.

        Returns
        -------
        tuple of float
            A tuple containing (cash, positions_value, total_liquidation_value).
            Cash = cash in the account (whatever the quote asset is).
            Positions value = the value of all the positions in the account.
            Portfolio value = the total equity value of the account (aka. portfolio value).
        """
        pass

    @abstractmethod
    def get_historical_account_value(self) -> dict:
        """
        Get the historical account value of the account.
        TODO: Fill out the docstring with more information.
        """
        pass

    # =========Streaming functions=======================

    @abstractmethod
    def _get_stream_object(self):
        """
        Get the broker stream connection
        """
        pass

    @abstractmethod
    def _register_stream_events(self):
        """Register the function on_trade_event
        to be executed on each trade_update event"""
        pass

    @abstractmethod
    def _run_stream(self):
        pass

    # =========Broker Positions=======================

    @abstractmethod
    def _pull_positions(self, strategy: 'Strategy') -> list[Position]:
        """
        Get the account positions. return a list of position objects

        Parameters
        ----------
        strategy : Strategy
            The strategy object to pull the positions for

        Returns
        -------
        list[Position]
            A list of position objects
        """
        pass

    @abstractmethod
    def _pull_position(self, strategy: 'Strategy', asset: Asset) -> Position:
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
        pass

    # =========Broker Orders=======================

    @abstractmethod
    def _parse_broker_order(self, response: dict, strategy_name: str, strategy_object: 'Strategy' = None) -> Order:
        """
        Parse a broker order representation to an order object

        Parameters
        ----------
        response : dict
            The broker order representation
        strategy_name : str
            The name of the strategy that placed the order

        Returns
        -------
        Order
            The order object
        """
        pass

    @abstractmethod
    def _pull_broker_order(self, identifier: str) -> Order:
        """
        Get a broker order representation by its id

        Parameters
        ----------
        identifier : str
            The identifier of the order to pull

        Returns
        -------
        Order
            The order object
        """
        pass

    @abstractmethod
    def _pull_broker_all_orders(self) -> list[dict]:
        """
        Get the broker open orders

        Returns
        -------
        list[dict]
            A list of order responses from the broker query. These will be passed to _parse_broker_order() to
             be converted to Order objects.
        """
        pass

    def sync_positions(self, strategy):
        """
        Sync the broker positions with the lumibot positions. Remove any lumibot positions that are not at the broker.
        """
        # Sequence requests under the tracker lock, but never hold it across
        # network I/O: fills and newer accessor reads must remain able to run.
        with self._lock:
            self._positions_snapshot_started += 1
            snapshot_id = self._positions_snapshot_started
            # Only pre-existing positions are eligible for stale pruning.
            positions_before_snapshot = {id(position) for position in self._filled_positions.get_list()}
        positions_broker = self._pull_positions(strategy)
        with self._lock:
            # A slow response cannot erase or overwrite a newer applied snapshot.
            # Failed newer reads do not supersede an older successful response.
            if snapshot_id < self._positions_snapshot_applied:
                return
            for position in positions_broker:
                # Check if the position is None
                if position is None:
                    continue

                # Check against existing position.
                position_lumi = [
                    pos_lumi
                    for pos_lumi in self._filled_positions.get_list()
                    if self._same_position(pos_lumi, position)
                ]
                position_lumi = position_lumi[0] if len(position_lumi) > 0 else None

                if position_lumi:
                    # A streamed fill added while the read was in flight is
                    # newer than this snapshot, including its fields and owner.
                    if id(position_lumi) not in positions_before_snapshot:
                        continue
                    self._sync_position_fields_from_broker(position_lumi, position)

                    # No current brokers have any way to distinguish between strategies for an open position.
                    # Therefore, we will just update the strategy to the current strategy.
                    # This is added here because with initial polling, no strategy is set for the positions so we
                    # can create ones that have no strategy attached. This will ensure that all stored positions have a
                    # strategy with subsequent updates.
                    if strategy:
                        strategy_name = strategy.name if not isinstance(strategy, str) else strategy
                        if position_lumi.strategy != strategy_name and (
                            not position_lumi.strategy or getattr(position_lumi, "position_side", None) is None
                        ):
                            position_lumi.strategy = strategy_name
                            self._filled_positions.revision += 1
                else:
                    # Add to positions in lumibot, position does not exist
                    # in lumibot.
                    if position.quantity != 0.0:
                        self._filled_positions.append(position)

            # Now iterate through lumibot positions.
            # Remove lumibot position if not at the broker.
            # get_list() exposes the live list; removing from it while iterating
            # skips consecutive stale positions.
            for position in list(self._filled_positions.get_list()):
                found = False
                for position_broker in positions_broker:
                    if position_broker is None:
                        continue
                    if self._same_position(position_broker, position):
                        found = True
                        break
                if (
                    not found
                    and id(position) in positions_before_snapshot
                    and (position.asset not in self.quote_assets)
                ):
                    self._filled_positions.remove(position)
            self._positions_snapshot_applied = snapshot_id

    # Default short burst-reuse TTL (seconds) for live get_position/get_positions
    # when the caller does not pass an explicit max_age or broker_refresh_ttl_seconds.
    # Brokers that wire _note_order_activity() / _invalidate_live_position_cache()
    # into every order mutation, fill, and stream balance event opt in with a small
    # positive default. LUMIBOT_LIVE_POSITION_CACHE_TTL overrides globally (0 disables).
    DEFAULT_LIVE_POSITION_CACHE_TTL_SECONDS = 0.0

    # Default short burst-reuse TTL (seconds) for live broad get_orders()
    # when the caller does not pass identifiers, max_age, or broker_refresh_ttl_seconds.
    # Brokers that wire _note_order_activity() / _invalidate_live_order_cache()
    # into every order mutation, fill, and stream order/balance event opt in with a small
    # positive default. LUMIBOT_LIVE_ORDER_CACHE_TTL overrides globally (0 disables).
    DEFAULT_LIVE_ORDER_CACHE_TTL_SECONDS = 0.0

    def _default_live_position_cache_ttl(self) -> float:
        raw = os.environ.get("LUMIBOT_LIVE_POSITION_CACHE_TTL")
        if raw is not None and str(raw).strip():
            try:
                value = float(raw)
            except ValueError:
                value = float(getattr(self, "DEFAULT_LIVE_POSITION_CACHE_TTL_SECONDS", 0.0) or 0.0)
            return value if value > 0.0 and math.isfinite(value) else 0.0
        value = float(getattr(self, "DEFAULT_LIVE_POSITION_CACHE_TTL_SECONDS", 0.0) or 0.0)
        return value if value > 0.0 and math.isfinite(value) else 0.0

    def _default_live_order_cache_ttl(self) -> float:
        raw = os.environ.get("LUMIBOT_LIVE_ORDER_CACHE_TTL")
        if raw is not None and str(raw).strip():
            try:
                value = float(raw)
            except ValueError:
                value = float(getattr(self, "DEFAULT_LIVE_ORDER_CACHE_TTL_SECONDS", 0.0) or 0.0)
            return value if value > 0.0 and math.isfinite(value) else 0.0
        value = float(getattr(self, "DEFAULT_LIVE_ORDER_CACHE_TTL_SECONDS", 0.0) or 0.0)
        return value if value > 0.0 and math.isfinite(value) else 0.0

    def _invalidate_live_position_cache(self) -> None:
        """Drop cached live position sync timestamps and any broker account snapshot."""
        self._live_position_cache_epoch = getattr(self, "_live_position_cache_epoch", 0) + 1
        cache = getattr(self, "_live_positions_refresh_at", None)
        if isinstance(cache, dict):
            cache.clear()
        drop = getattr(self, "_drop_account_snapshot", None)
        if callable(drop):
            drop()

    def _invalidate_live_order_cache(self) -> None:
        """Drop cached live order-list sync timestamps and advance the order-cache invalidation epoch."""
        self._live_order_cache_epoch = getattr(self, "_live_order_cache_epoch", 0) + 1
        cache = getattr(self, "_live_orders_refresh_at", None)
        if isinstance(cache, dict):
            cache.clear()

    def _begin_live_trading_iteration(self) -> None:
        """Advance the live trading iteration boundary so a new iteration never reuses prior-pass positions or orders."""
        if getattr(self, "IS_BACKTESTING_BROKER", False):
            return
        self._live_iteration_id = getattr(self, "_live_iteration_id", 0) + 1
        Broker._invalidate_live_position_cache(self)
        Broker._invalidate_live_order_cache(self)

    def _record_live_orders_refresh(
        self,
        strategy,
        *,
        epoch_before: int,
        iteration_before: int,
        cache_epoch_before: int | None = None,
        refreshed_at: float | None = None,
    ) -> None:
        """Stamp a completed live order sync only if no order activity, invalidation, or iteration rollover occurred in flight."""
        if getattr(self, "IS_BACKTESTING_BROKER", False):
            return
        current_cache_epoch = getattr(self, "_live_order_cache_epoch", 0)
        expected_cache_epoch = current_cache_epoch if cache_epoch_before is None else cache_epoch_before
        if (
            getattr(self, "_order_activity_epoch", 0) != epoch_before
            or getattr(self, "_live_iteration_id", 0) != iteration_before
            or current_cache_epoch != expected_cache_epoch
        ):
            return
        strategy_name = self._strategy_name_from_input(strategy)
        cache = getattr(self, "_live_orders_refresh_at", None)
        if cache is None:
            cache = {}
            self._live_orders_refresh_at = cache
        ts = time.monotonic() if refreshed_at is None else refreshed_at
        cache[strategy_name] = (ts, epoch_before, iteration_before, expected_cache_epoch)

    def _record_live_positions_refresh(
        self,
        strategy,
        *,
        epoch_before: int,
        iteration_before: int,
        cache_epoch_before: int | None = None,
        refreshed_at: float | None = None,
    ) -> None:
        """Stamp a completed live position sync only if no order activity, invalidation, or iteration rollover occurred in flight."""
        if getattr(self, "IS_BACKTESTING_BROKER", False):
            return
        current_cache_epoch = getattr(self, "_live_position_cache_epoch", 0)
        expected_cache_epoch = current_cache_epoch if cache_epoch_before is None else cache_epoch_before
        if (
            getattr(self, "_order_activity_epoch", 0) != epoch_before
            or getattr(self, "_live_iteration_id", 0) != iteration_before
            or current_cache_epoch != expected_cache_epoch
        ):
            return
        strategy_name = self._strategy_name_from_input(strategy)
        cache = getattr(self, "_live_positions_refresh_at", None)
        if cache is None:
            cache = {}
            self._live_positions_refresh_at = cache
        ts = time.monotonic() if refreshed_at is None else refreshed_at
        cache[strategy_name] = (ts, epoch_before, iteration_before, expected_cache_epoch)

    def _requested_account_snapshot_max_age(self) -> float | None:
        """Return the caller-requested freshness limit (seconds) for an active refresh_positions() call on this thread."""
        tls = self.__dict__.get("_position_refresh_freshness_tls")
        return getattr(tls, "max_age", None) if tls is not None else None

    def refresh_positions(self, strategy, ttl_seconds: float | None = None):
        """Refresh live broker positions with an activity-epoch-guarded short throttle.

        Backtesting brokers are deterministic and should not perform live broker
        reads from strategy accessors.
        """
        if self.IS_BACKTESTING_BROKER:
            return

        if ttl_seconds is None:
            resolved_ttl = self._default_live_position_cache_ttl()
        else:
            try:
                resolved_ttl = float(ttl_seconds)
            except (TypeError, ValueError):
                resolved_ttl = 0.0
            if not math.isfinite(resolved_ttl) or resolved_ttl < 0.0:
                resolved_ttl = 0.0

        strategy_name = self._strategy_name_from_input(strategy)
        now = time.monotonic()
        cache = getattr(self, "_live_positions_refresh_at", None)
        if cache is None:
            cache = {}
            self._live_positions_refresh_at = cache

        epoch = getattr(self, "_order_activity_epoch", 0)
        iteration_id = getattr(self, "_live_iteration_id", 0)
        cache_epoch = getattr(self, "_live_position_cache_epoch", 0)
        last_entry = cache.get(strategy_name)
        if resolved_ttl > 0.0 and last_entry is not None:
            if isinstance(last_entry, tuple) and len(last_entry) == 4:
                last_refresh, last_epoch, last_iteration, last_cache_epoch = last_entry
                if (
                    last_epoch == epoch
                    and last_iteration == iteration_id
                    and last_cache_epoch == cache_epoch
                    and 0.0 <= now - last_refresh < resolved_ttl
                ):
                    return
            elif isinstance(last_entry, tuple) and len(last_entry) == 3:
                last_refresh, last_epoch, last_iteration = last_entry
                if (
                    last_epoch == epoch
                    and last_iteration == iteration_id
                    and 0.0 <= now - last_refresh < resolved_ttl
                ):
                    return
            elif isinstance(last_entry, (int, float)):
                if 0.0 <= now - last_entry < resolved_ttl:
                    return

        tls = self.__dict__.setdefault("_position_refresh_freshness_tls", threading.local())
        prev_max_age = getattr(tls, "max_age", None)
        tls.max_age = resolved_ttl
        try:
            self.sync_positions(strategy)
        finally:
            tls.max_age = prev_max_age
        self._record_live_positions_refresh(
            strategy,
            epoch_before=epoch,
            iteration_before=iteration_id,
            cache_epoch_before=cache_epoch,
            refreshed_at=now,
        )

    # ----- Idle read skip ----------------------------------------------------
    # Live only. While a strategy has nothing that can still change at the broker,
    # its per-iteration order-list and account reads are served from the last good
    # read instead of asking the broker again. Safety rules (real money):
    #   * any submit, modify, cancel or trade event since those reads -> read again
    #     (an "activity epoch"; a read that started before the activity does not count);
    #   * any tracked order that is UNKNOWN or still working (NEW, SUBMITTED, OPEN,
    #     PARTIALLY FILLED, CANCELLING ...) -> read;
    #   * a canceled, rejected or expired order keeps reads going for
    #     ``ended_order_watch_seconds`` after LumiBot first sees it end (late fills);
    #   * a submit that ended without a broker order id (timeout, server error,
    #     missing id) keeps reads going for ``unresolved_submit_watch_seconds``;
    #   * the last good read is never older than LUMIBOT_IDLE_SYNC_MAX_AGE seconds
    #     (default 30, 0 turns the skip off): a periodic full-read backstop;
    #   * before any order action after a served (skipped) read, the order list is
    #     read again first (``_fresh_read_before_order_action``).
    # Brokers opt in with STAMPS_GOOD_READS = True and by calling
    # _note_orders_list_ok / _note_account_read_ok after a successful read; other
    # brokers never skip and never get the unresolved-submit watch.
    STAMPS_GOOD_READS = False
    ended_order_watch_seconds = 120.0
    unresolved_submit_watch_seconds = 300.0

    def _note_order_activity(self):
        self._order_activity_epoch = getattr(self, "_order_activity_epoch", 0) + 1
        Broker._invalidate_live_position_cache(self)
        Broker._invalidate_live_order_cache(self)

    def _note_orders_list_ok(self, epoch_before):
        self._orders_list_ok = (time.monotonic(), epoch_before)
        self._idle_served_since_read = False

    def _note_account_read_ok(self, epoch_before):
        self._account_read_ok = (time.monotonic(), epoch_before)
        self._account_skipped_since_read = False

    def _note_unresolved_submit(self, order=None, submitted_at=None, returned_at=None):
        """A submit ended without a broker id: the order may still be live at the broker.

        Only brokers that stamp their reads (STAMPS_GOOD_READS) watch for it; the order
        is remembered so the adapter can re-attach it when it shows up in the order list.
        """
        if not getattr(self, "STAMPS_GOOD_READS", False):
            return
        watch = float(getattr(self, "unresolved_submit_watch_seconds", 300.0) or 0.0)
        now = time.monotonic()
        self._unresolved_submit_until = now + watch
        if order is not None:
            pending = self.__dict__.setdefault("_unresolved_submits", [])
            pending[:] = [item for item in pending if item["until"] > now and item["order"] is not order]
            pending.append({"order": order, "submitted_at": submitted_at, "returned_at": returned_at,
                            "until": now + watch, "warned": False})
        Broker._note_order_activity(self)
        logger.warning(
            "Order submit ended without a broker order id (%s); the order list is read every "
            "iteration for %.0f s so an order that reached the broker is seen. Open account orders "
            "LumiBot does not manage are named in a separate warning.",
            getattr(getattr(order, "asset", None), "symbol", "order"),
            float(getattr(self, "unresolved_submit_watch_seconds", 300.0) or 0.0),
        )

    @staticmethod
    def _idle_sync_max_age():
        raw = os.environ.get("LUMIBOT_IDLE_SYNC_MAX_AGE")
        if raw is None or not str(raw).strip():
            return 30.0
        try:
            value = float(raw)
        except ValueError:
            return 30.0
        return value if value > 0 and math.isfinite(value) else 0.0

    def _order_may_still_change(self, order, now) -> bool:
        if order.status == Order.OrderStatus.UNKNOWN or order.is_active():
            return True
        if order.is_filled():
            return any(child.is_active() for child in (getattr(order, "child_orders", None) or []))
        # Canceled, rejected, expired: a late fill can still arrive for a while.
        first_seen = self.__dict__.setdefault("_ended_order_first_seen", {})
        seen = first_seen.setdefault(str(order.identifier), now)
        return now - seen < float(getattr(self, "ended_order_watch_seconds", 120.0) or 0.0)

    def idle_read_skip_age(self, strategy):
        """Seconds since the last good order-list and account read when both may be reused, else None."""
        if self.IS_BACKTESTING_BROKER:
            return None
        max_age = self._idle_sync_max_age()
        orders_ok = getattr(self, "_orders_list_ok", None)
        acct_ok = getattr(self, "_account_read_ok", None)
        if max_age <= 0 or orders_ok is None or acct_ok is None:
            return None
        epoch = getattr(self, "_order_activity_epoch", 0)
        if orders_ok[1] != epoch or acct_ok[1] != epoch:
            return None
        if getattr(self, "_held_trades", None):
            return None
        queued = getattr(getattr(self, "_orders_queue", None), "queue", None)
        if queued:
            return None
        now = time.monotonic()
        if now < float(getattr(self, "_unresolved_submit_until", 0.0) or 0.0):
            return None
        age = now - min(orders_ok[0], acct_ok[0])
        if age < 0 or age >= max_age:
            return None
        try:
            name = self._strategy_name_from_input(strategy)
            for order in self.get_tracked_orders(name):
                if self._order_may_still_change(order, now):
                    return None
        except Exception:
            return None
        self._idle_served_since_read = True
        self._account_skipped_since_read = True
        Broker._invalidate_live_position_cache(self)
        Broker._invalidate_live_order_cache(self)
        return age

    def _before_order_action(self, strategy_name):
        """Fresh order read if the last reads were served idle, then mark order activity."""
        Broker._fresh_read_before_order_action(self, strategy_name)
        Broker._note_order_activity(self)

    def _fresh_read_before_order_action(self, strategy_name):
        """Read the order list before an order action when the last reads were served idle."""
        if getattr(self, "IS_BACKTESTING_BROKER", False) or not getattr(self, "_idle_served_since_read", False):
            return
        orders_ok = getattr(self, "_orders_list_ok", None)
        age = time.monotonic() - orders_ok[0] if orders_ok else float("nan")
        logger.info("[IdleRead] reading orders before an order action; last read %.1f s old", age)
        self._idle_served_since_read = False
        try:
            self.sync_orders(strategy_name)
        except Exception as exc:
            logger.warning("Order read before an order action failed: %s", exc)

    def _invalidate_order_caches(self):
        self._tracked_orders_cache_key = None
        self._tracked_orders_filter_cache.clear()
        self._active_tracked_orders_filter_cache.clear()
        self.__dict__.pop("_bucket_filter_indexes", None)

    @staticmethod
    def _iter_order_tree(orders):
        """Walk normalized package/contingent legs without losing nested executions."""
        pending = list(reversed(orders))
        seen = set()
        while pending:
            order = pending.pop()
            if order is None or id(order) in seen:
                continue
            seen.add(id(order))
            yield order
            pending.extend(reversed(getattr(order, "child_orders", []) or []))

    @staticmethod
    def _get_all_order_identifiers(orders_broker: list[Order]) -> set:
        return {order.identifier for order in Broker._iter_order_tree(orders_broker)}

    @staticmethod
    def _valid_fill_price(order, price):
        # A package price is a signed net debit/credit, not a leg execution.
        return price.is_finite() and (price > 0 or order.order_class == Order.OrderClass.MULTILEG)

    def _get_broker_lock(self) -> RLock:
        """Return the broker tracker RLock, initializing lazily for partial Broker.__new__ stubs."""
        return self.__dict__.setdefault("_lock", RLock())

    def _get_order_reconcile_lock(self, order) -> RLock:
        """Return a per-order RLock stored directly on ``order`` so concurrent observations serialize cleanly.

        Storing the lock on the order instance rather than a WeakKeyDictionary preserves lock identity
        across mutable ``order.identifier`` updates (which change ``Order.__hash__``).
        """
        lock = getattr(order, "_reconcile_lock", None)
        if lock is not None:
            return lock
        with self._get_broker_lock():
            lock = getattr(order, "_reconcile_lock", None)
            if lock is None:
                lock = RLock()
                order._reconcile_lock = lock
            return lock

    @staticmethod
    def _processed_fill_quantity(order) -> Decimal:
        """Authoritative cumulative fill quantity already reconciled for ``order``.

        Uses the exact Decimal broker receipt when no external transactions were appended
        since the last broker reconciliation so IEEE-754 float rounding on high-precision
        crypto partial fills cannot drift above or below the exchange's cumulative total.
        """
        synced = getattr(order, "_broker_synced_filled_quantity", None)
        if synced is not None and len(order.transactions) == getattr(order, "_broker_synced_tx_count", -1):
            return synced
        tx_sum = sum((Decimal(str(t.quantity)) for t in order.transactions), Decimal(0))
        return max(tx_sum, synced if synced is not None else Decimal(0))

    def _reconcile_cumulative_execution(
        self,
        order,
        cumulative_quantity,
        average_price,
        *,
        terminal=False,
        raw=None,
        _include_default_multiplier=True,
    ):
        """Process only unrecorded quantity from a confirmed cumulative fill.

        Account synchronization and submit responses can copy a terminal status
        before the fill lifecycle runs. Transactions are the processed receipt;
        a matching status string alone is not proof of callback delivery.
        """
        with self._get_order_reconcile_lock(order):
            with self._get_broker_lock():
                try:
                    total_quantity = Decimal(str(cumulative_quantity))
                    price = Decimal(str(average_price))
                    prior_quantity = self._processed_fill_quantity(order)
                    prior_value = sum(
                        (Decimal(str(transaction.quantity)) * Decimal(str(transaction.price))
                         for transaction in order.transactions), Decimal(0)
                    )
                    remaining_quantity = total_quantity - prior_quantity
                    if not terminal and total_quantity.is_finite() and 0 <= total_quantity <= prior_quantity:
                        order.filled_quantity = prior_quantity
                        return True
                    if (terminal and total_quantity.is_finite()
                            and 0 < total_quantity <= Decimal(str(order.quantity))
                            and total_quantity == prior_quantity
                            and (price.is_finite() and self._valid_fill_price(order, price))):
                        if order.is_filled() and order._filled_event.is_set():
                            order.filled_quantity = prior_quantity
                            return True
                        finalize_without_delta = True
                    else:
                        finalize_without_delta = False
                    if not finalize_without_delta:
                        remaining_price = (total_quantity * price - prior_value) / remaining_quantity
                        valid_fill = (
                            total_quantity.is_finite() and price.is_finite()
                            and (0 < total_quantity <= Decimal(str(order.quantity)) if terminal
                                 else 0 < total_quantity < Decimal(str(order.quantity)))
                            and self._valid_fill_price(order, price) and remaining_quantity > 0
                            and prior_quantity.is_finite() and prior_quantity >= 0
                            and self._valid_fill_price(order, remaining_price)
                        )
                    else:
                        valid_fill = True
                except Exception:
                    return False
                if not valid_fill:
                    return False
                if getattr(order, "_confirmed_fill_pending", False):
                    return True
                order._confirmed_fill_pending = True
                if raw is not None:
                    order.update_raw(raw)
                order.avg_fill_price = float(price)
            # Never call a strategy subscriber while holding the broker tracker
            # lock: the strategy executor can hold its own lock while querying it.
            try:
                if finalize_without_delta:
                    self._finalize_already_filled_order(
                        order,
                        total_quantity,
                        average_price=float(price),
                        raw=raw,
                        _allow_pending=True,
                        _hold_order_lock=False,
                    )
                else:
                    trade_kwargs = {
                        "price": float(remaining_price),
                        "filled_quantity": float(remaining_quantity),
                    }
                    multiplier = getattr(getattr(order, "asset", None), "multiplier", 1)
                    if _include_default_multiplier or multiplier not in (None, 1):
                        trade_kwargs["multiplier"] = multiplier
                    self._process_trade_event(
                        order, self.FILLED_ORDER if terminal else self.PARTIALLY_FILLED_ORDER, **trade_kwargs,
                    )
                    with self._get_broker_lock():
                        order.filled_quantity = total_quantity
                        order._broker_synced_filled_quantity = total_quantity
                        order._broker_synced_tx_count = len(order.transactions)
                return True
            finally:
                with self._get_broker_lock():
                    order._confirmed_fill_pending = False

    def _finalize_already_filled_order(
        self, order, total_quantity, *, average_price=None, raw=None, _allow_pending=False, _hold_order_lock=True
    ):
        """Transition an order whose executions were already recorded into terminal FILLED state.

        Brokers (such as quote-sized crypto market buys closing below requested quantity after
        partial fills) can confirm terminal filled/closed status after all executed quantity was
        already processed via partial-fill events (delta == 0). Enqueue on_filled_order first
        with incremental delta quantity 0.0 (per on_filled_order contract) and only mark events
        and trackers terminal once enqueue succeeds; roll back transient order field updates on
        enqueue failure so retries still deliver the callback.
        """
        if _hold_order_lock:
            with self._get_order_reconcile_lock(order):
                return self._finalize_already_filled_order(
                    order,
                    total_quantity,
                    average_price=average_price,
                    raw=raw,
                    _allow_pending=_allow_pending,
                    _hold_order_lock=False,
                )

        total_dec = Decimal(str(total_quantity))
        valid_avg_price = None
        if average_price is not None:
            try:
                avg_dec = Decimal(str(average_price))
            except Exception:
                avg_dec = None
            if avg_dec is not None and self._valid_fill_price(order, avg_dec):
                valid_avg_price = float(avg_dec)
        with self._get_broker_lock():
            if not _allow_pending and getattr(order, "_confirmed_fill_pending", False):
                return False
            # Never re-emit on_filled_order for an order that was already marked filled
            # (for example, restored from a checkpoint or previously filled by a stream event).
            already_filled = order.is_filled() or order._filled_event.is_set()
            if already_filled:
                was_in_non_filled_bucket = any(
                    order.identifier == tracked.identifier
                    for bucket in (
                        self._unprocessed_orders,
                        self._new_orders,
                        self._partially_filled_orders,
                        self._canceled_orders,
                        self._error_orders,
                    )
                    for tracked in bucket.get_list()
                )
                was_event_unset = not order._filled_event.is_set() or not order._closed_event.is_set()
                for bucket in (
                    self._unprocessed_orders,
                    self._new_orders,
                    self._partially_filled_orders,
                    self._canceled_orders,
                    self._error_orders,
                ):
                    bucket.remove(order.identifier, key="identifier")
                order.status = self.FILLED_ORDER
                order.set_filled()
                order.filled_quantity = total_dec
                order._broker_synced_filled_quantity = max(
                    total_dec,
                    getattr(order, "_broker_synced_filled_quantity", Decimal(0)),
                )
                order._broker_synced_tx_count = len(order.transactions)
                if valid_avg_price is not None:
                    order.avg_fill_price = valid_avg_price
                if raw is not None:
                    order.update_raw(raw)
                was_missing_from_filled = order not in self._filled_orders
                if was_missing_from_filled:
                    self._filled_orders.append(order)
                self._invalidate_order_caches()
                return was_in_non_filled_bucket or was_event_unset or was_missing_from_filled

            # Snapshot fields so a rejected subscriber queue write rolls back cleanly
            # without closing _filled_event/_closed_event or dropping the order from active trackers.
            prev_status = order.status
            prev_filled_qty = getattr(order, "filled_quantity", None)
            has_prev_synced_qty = hasattr(order, "_broker_synced_filled_quantity")
            prev_synced_qty = getattr(order, "_broker_synced_filled_quantity", None)
            has_prev_synced_tx = hasattr(order, "_broker_synced_tx_count")
            prev_synced_tx = getattr(order, "_broker_synced_tx_count", None)
            prev_avg_price = getattr(order, "avg_fill_price", None)
            prev_raw = getattr(order, "_raw", None)
            prev_transmitted = getattr(order, "_transmitted", False)

            order.status = self.FILLED_ORDER
            order.filled_quantity = total_dec
            order._broker_synced_filled_quantity = max(
                total_dec,
                getattr(order, "_broker_synced_filled_quantity", Decimal(0)),
            )
            order._broker_synced_tx_count = len(order.transactions)
            if valid_avg_price is not None:
                order.avg_fill_price = valid_avg_price
            if raw is not None:
                order.update_raw(raw)

        try:
            fill_price = valid_avg_price
            if fill_price is None:
                fill_price = order.get_fill_price()
            if fill_price is None:
                fill_price = getattr(order, "avg_fill_price", None)
            if fill_price is None:
                fill_price = 0.0

            multiplier = getattr(getattr(order, "asset", None), "multiplier", 1) or 1
            if order.order_class == Order.OrderClass.MULTILEG:
                position = None
            else:
                position = self._position_for_order(order)
                if position is None:
                    position = order.to_position(total_dec)

            if position or order.order_class == Order.OrderClass.MULTILEG:
                # Incremental fill delta is 0.0 because all executed quantity was already
                # applied by prior partial-fill callbacks (no cash or transaction replay).
                self._on_filled_order(
                    position,
                    order,
                    float(fill_price),
                    0.0,
                    multiplier,
                )
        except Exception:
            with self._get_broker_lock():
                order.status = prev_status
                order.filled_quantity = prev_filled_qty
                if has_prev_synced_qty:
                    order._broker_synced_filled_quantity = prev_synced_qty
                else:
                    order.__dict__.pop("_broker_synced_filled_quantity", None)
                if has_prev_synced_tx:
                    order._broker_synced_tx_count = prev_synced_tx
                else:
                    order.__dict__.pop("_broker_synced_tx_count", None)
                order.avg_fill_price = prev_avg_price
                order._raw = prev_raw
                order._transmitted = prev_transmitted
                self._invalidate_order_caches()
            raise

        with self._get_broker_lock():
            for bucket in (
                self._unprocessed_orders,
                self._new_orders,
                self._partially_filled_orders,
                self._canceled_orders,
                self._error_orders,
            ):
                bucket.remove(order.identifier, key="identifier")
            order.status = self.FILLED_ORDER
            order.set_filled()
            if order not in self._filled_orders:
                self._filled_orders.append(order)
            self._invalidate_order_caches()

        if not getattr(self, "IS_BACKTESTING_BROKER", False):
            Broker._note_order_activity(self)
        return True


    def _process_broker_synced_order(self, order):
        """Hydrate native lifecycle state; broker fill quantities are cumulative."""
        with self._lock:
            observed_status = order.status
            incoming = order
            tracked = self.get_tracked_order(incoming.identifier)
            if tracked is not None and tracked is not incoming:
                order = tracked
            observed = getattr(incoming, "filled_quantity", None)
            explicitly_reported_filled = observed is not None
            if observed is None and observed_status == Order.OrderStatus.FILLED:
                observed = order.quantity
            processed = sum((Decimal(str(t.quantity)) for t in order.transactions), Decimal(0))
            # Execution callbacks retain their compatible numeric ledger. Keep
            # the exact broker receipt too, so float serialization cannot turn
            # a repeated high-precision observation into another tiny execution.
            processed = max(processed, getattr(order, "_broker_synced_filled_quantity", Decimal(0)))
            importing_history = tracked is None and processed == 0
            cumulative = Decimal(str(observed)) if observed is not None else None
            if processed > 0 and processed >= Decimal(str(order.quantity)) and observed_status != Order.OrderStatus.FILLED:
                # A cancel or older partial observation cannot undo immutable
                # executions. Explicit trade-bust events have a different owner.
                order.status = Order.OrderStatus.FILLED
                return
            effective_avg_price = incoming.avg_fill_price
            if order is not incoming:
                if incoming.order_class == Order.OrderClass.MULTILEG and incoming.asset.asset_type == "multileg":
                    if order.asset != incoming.asset:
                        order.asset = incoming.asset
                        self._invalidate_order_caches()
                order.quantity = incoming.quantity
                if incoming.avg_fill_price is not None:
                    order.avg_fill_price = incoming.avg_fill_price
                order.error_message = incoming.error_message
            if cumulative is not None and (
                not cumulative.is_finite() or cumulative < 0 or cumulative > Decimal(str(order.quantity))
            ):
                raise ValueError("Broker cumulative fill quantity is invalid")
            # Reconcile executions before a terminal transition. A partially
            # filled canceled/replaced/expired/rejected order keeps its fills.
            if cumulative is not None and cumulative > processed and effective_avg_price is not None:
                prior_value = sum(
                    (Decimal(str(t.quantity)) * Decimal(str(t.price)) for t in order.transactions), Decimal(0)
                )
                delta = cumulative - processed
                price = (cumulative * Decimal(str(effective_avg_price)) - prior_value) / delta
                if not self._valid_fill_price(order, price):
                    raise ValueError("Broker cumulative fill price is invalid")
                self._process_new_order(order)
                if importing_history:
                    # This execution predates local tracking. The broker's cash
                    # and net positions already include it (and any fees).
                    # Seed the execution ledger without charging quote cash again.
                    order.add_transaction(float(price), float(delta))
                elif observed_status == Order.OrderStatus.FILLED:
                    self._process_filled_order(order, float(price), float(delta))
                    order._broker_synced_filled_quantity = cumulative
                    return
                else:
                    self._process_partially_filled_order(order, float(price), float(delta))
            if (
                cumulative is not None and cumulative >= processed
                and (cumulative == processed or effective_avg_price is not None)
            ):
                order._broker_synced_filled_quantity = cumulative
            if observed_status == Order.OrderStatus.FILLED:
                has_unpriced_unrecorded_fill = (
                    cumulative is not None
                    and cumulative > processed
                    and effective_avg_price is None
                    and (explicitly_reported_filled or self._REQUIRE_EXECUTION_PRICE_ON_OBSERVATION)
                )
                if has_unpriced_unrecorded_fill and order not in self._filled_orders:
                    # Never close an order with unrecorded executions that lack an execution price.
                    if processed > 0:
                        self._new_orders.remove(order.identifier, key="identifier")
                        self._unprocessed_orders.remove(order.identifier, key="identifier")
                        order.status = Order.OrderStatus.PARTIALLY_FILLED
                        order.set_partially_filled()
                        if order not in self._partially_filled_orders:
                            self._partially_filled_orders.append(order)
                    else:
                        self._process_new_order(order)
                        order.status = Order.OrderStatus.NEW
                    return
                # All executions were already recorded (or order was already in _filled_orders).
                # Track the terminal state without inventing another fill.
                for bucket in (self._new_orders, self._unprocessed_orders, self._partially_filled_orders):
                    bucket.remove(order.identifier, key="identifier")
                order.status = observed_status
                order.set_filled()
                if order not in self._filled_orders:
                    self._filled_orders.append(order)
            elif observed_status in (Order.OrderStatus.CANCELED, Order.OrderStatus.REPLACED, Order.OrderStatus.EXPIRED):
                self._process_new_order(order)
                self._process_canceled_order(order)
                order.status = observed_status
            elif observed_status == Order.OrderStatus.ERROR:
                self._process_new_order(order)
                self._process_error_order(order, order.error_message)
            elif observed_status == Order.OrderStatus.PARTIALLY_FILLED:
                self._new_orders.remove(order.identifier, key="identifier")
                self._unprocessed_orders.remove(order.identifier, key="identifier")
                order.status = observed_status
                order.set_partially_filled()
                if order not in self._partially_filled_orders:
                    self._partially_filled_orders.append(order)
            elif order.is_active():
                self._process_new_order(order)
                order.status = observed_status
            else:
                order.status = observed_status
                if order.is_filled():
                    order.set_filled()
                    if order not in self._filled_orders:
                        self._filled_orders.append(order)
                elif order not in self._unprocessed_orders:
                    self._unprocessed_orders.append(order)

    def _mark_missing_order_unknown(
        self,
        order_lumi,
        broker_order_count=0,
        logger_obj=None,
        reason="direct lookup returned no order",
    ):
        """Mark an unresolved missing local order non-active without pretending it canceled."""
        log = logger_obj or getattr(self, "logger", logger)
        order_lumi.status = Order.OrderStatus.UNKNOWN
        order_lumi.error_message = (
            f"Local active order was missing from the broad broker order list "
            f"(bkr cnt={broker_order_count}); {reason}."
        )
        log.warning(
            f"Marking missing local order {order_lumi} (id={order_lumi.identifier}) as UNKNOWN/non-active; "
            f"{reason}."
        )
        return True

    def _refresh_missing_active_order_from_broker(
        self,
        order_lumi,
        strategy_name,
        strategy_object=None,
        broker_order_count=0,
        logger_obj=None,
        terminalize_missing=False,
    ):
        """Refresh an active local order by id before treating a broad-list miss as terminal.

        Schwab and some other brokers can return incomplete recent-order lists during
        reconnects, account-history parsing errors, or transient API failures. A broad
        list miss is not proof that the broker canceled the order.
        """
        log = logger_obj or getattr(self, "logger", logger)
        if not order_lumi.identifier:
            log.warning(f"Active order {order_lumi} has no broker identifier; leaving it active.")
            return False

        try:
            response = self._pull_broker_order(order_lumi.identifier)
        except Exception as exc:
            if not getattr(self, "IS_BACKTESTING_BROKER", False):
                Broker._invalidate_live_order_cache(self)
            log.warning(
                f"Active order {order_lumi} (id={order_lumi.identifier}) was missing from the broad broker "
                f"order list (bkr cnt={broker_order_count}), and direct lookup failed: {exc}. "
                "Leaving the local order active instead of marking it canceled."
            )
            return False

        if not response:
            if terminalize_missing:
                return self._mark_missing_order_unknown(
                    order_lumi,
                    broker_order_count=broker_order_count,
                    logger_obj=log,
                    reason="direct lookup returned no order",
                )
            if not getattr(self, "IS_BACKTESTING_BROKER", False):
                Broker._invalidate_live_order_cache(self)
            log.warning(
                f"Active order {order_lumi} (id={order_lumi.identifier}) was missing from the broad broker "
                f"order list (bkr cnt={broker_order_count}), and direct lookup returned no order. "
                "Leaving the local order active instead of marking it canceled."
            )
            return False

        try:
            broker_order = self._parse_broker_order(response, strategy_name, strategy_object=strategy_object)
        except Exception as exc:
            if not getattr(self, "IS_BACKTESTING_BROKER", False):
                Broker._invalidate_live_order_cache(self)
            log.warning(
                f"Active order {order_lumi} (id={order_lumi.identifier}) was missing from the broad broker "
                f"order list (bkr cnt={broker_order_count}), and direct lookup parsing failed: {exc}. "
                "Leaving the local order active instead of marking it canceled."
            )
            return False

        if broker_order is None:
            if not getattr(self, "IS_BACKTESTING_BROKER", False):
                Broker._invalidate_live_order_cache(self)
            log.warning(
                f"Active order {order_lumi} (id={order_lumi.identifier}) was missing from the broad broker "
                f"order list (bkr cnt={broker_order_count}), and direct lookup could not be parsed. "
                "Leaving the local order active instead of marking it canceled."
            )
            return False

        candidates = [broker_order, *getattr(broker_order, "child_orders", [])]
        matched_order = next(
            (candidate for candidate in candidates if candidate.identifier == order_lumi.identifier),
            broker_order,
        )

        changed = self._apply_direct_order_observation(order_lumi, matched_order)
        log.info(
            f"Refreshed local order {order_lumi} (id={order_lumi.identifier}) with direct broker lookup "
            f"after broad order-list miss. Broker status is {matched_order.status}."
        )
        return changed

    def _apply_direct_order_observation(self, order_lumi, matched_order):
        """Reduce a normalized observation before copying its terminal status.

        A working order can acquire executions without changing status, and a
        cancellation can include the last partial execution. This common owner
        also serves adapters without a venue-specific reducer.
        """
        with self._get_order_reconcile_lock(order_lumi):
            cumulative = getattr(matched_order, "filled_quantity", None)
            explicitly_reported_filled = cumulative is not None
            if cumulative is None and matched_order.is_filled():
                cumulative = matched_order.quantity
            if cumulative is not None:
                total = Decimal(str(cumulative))
                if not total.is_finite() or total < 0 or total > Decimal(str(matched_order.quantity)):
                    raise ValueError("Broker cumulative fill quantity is invalid")
                processed = self._processed_fill_quantity(order_lumi)
                if total < processed:
                    # A snapshot missing a known execution also cannot set current terms.
                    return False
                if (self._REQUIRE_EXECUTION_PRICE_ON_OBSERVATION
                        and total > processed and matched_order.avg_fill_price is None):
                    raise ValueError("Broker reported a new execution without an execution price")

            with self._get_broker_lock():
                if getattr(order_lumi, "_confirmed_fill_pending", False):
                    return False

            previous_status = order_lumi.status
            previously_closed = order_lumi._closed_event.is_set()
            changed = False
            if (matched_order.order_class == Order.OrderClass.MULTILEG
                    and matched_order.asset.asset_type == "multileg" and order_lumi.asset != matched_order.asset):
                order_lumi.asset = matched_order.asset
                self._invalidate_order_caches()
                changed = True
            if matched_order.child_orders:
                order_lumi.child_orders = [
                    self.get_tracked_order(child.identifier) or child for child in matched_order.child_orders
                ]
                for child in order_lumi.child_orders:
                    child.parent_identifier = order_lumi.identifier
            if order_lumi.quantity != matched_order.quantity:
                order_lumi.quantity = matched_order.quantity
                changed = True

            for order_attr in ("limit_price", "stop_price"):
                local_value = getattr(order_lumi, order_attr, None)
                broker_value = getattr(matched_order, order_attr, None)
                if local_value != broker_value:
                    setattr(order_lumi, order_attr, broker_value)
                    changed = True

            if cumulative is not None:
                broker_terminal_fill = matched_order.is_filled() and total > 0
                if total > processed and matched_order.avg_fill_price is not None:
                    if not self._reconcile_cumulative_execution(
                        order_lumi, total, matched_order.avg_fill_price,
                        terminal=broker_terminal_fill or total == Decimal(str(matched_order.quantity)),
                        raw=matched_order._raw,
                    ):
                        raise ValueError("Broker cumulative fill observation is inconsistent")
                    changed = True
                elif (
                    broker_terminal_fill
                    and total == processed
                    and not (order_lumi.is_filled() and order_lumi._filled_event.is_set())
                ):
                    if self._finalize_already_filled_order(
                        order_lumi,
                        total,
                        average_price=matched_order.avg_fill_price,
                        raw=matched_order._raw,
                        _hold_order_lock=False,
                    ):
                        changed = True
                reconciled_total = self._processed_fill_quantity(order_lumi)
                if reconciled_total >= total and getattr(order_lumi, "filled_quantity", None) != total:
                    order_lumi.filled_quantity = total
                    changed = True

            for attr in ("broker_status", "broker_create_date", "broker_update_date", "replaces", "replaced_by", "parent_identifier"):
                value = getattr(matched_order, attr, None)
                if value is not None and getattr(order_lumi, attr, None) != value:
                    setattr(order_lumi, attr, value)
                    changed = True
            if matched_order._raw is not None:
                order_lumi.update_raw(matched_order._raw)
            if order_lumi.is_filled() and order_lumi._filled_event.is_set():
                if previously_closed:
                    self._clean_order_trackers(order_lumi)
                return changed
            if previously_closed and matched_order.is_active():
                # A delayed working snapshot cannot reopen a terminal order. Its
                # newly reported executions still belong to that closed order;
                # a complete execution above takes precedence over cancellation.
                order_lumi.status = previous_status
                self._clean_order_trackers(order_lumi)
                return changed
            if not order_lumi.equivalent_status(matched_order.status):
                if matched_order.is_filled():
                    if (
                        explicitly_reported_filled
                        or self._REQUIRE_EXECUTION_PRICE_ON_OBSERVATION
                        or self._processed_fill_quantity(order_lumi) > 0
                    ):
                        # Never mark an order filled or close its trackers without reconciled
                        # execution accounting when explicit fill quantities or priced fills
                        # are required.
                        return changed
                    order_lumi.status = matched_order.status
                    changed = True
                    return changed
                if matched_order.status in (Order.OrderStatus.CANCELED, Order.OrderStatus.EXPIRED, Order.OrderStatus.REPLACED):
                    self._process_trade_event(order_lumi, self.CANCELED_ORDER)
                elif matched_order.status == Order.OrderStatus.ERROR:
                    self._process_trade_event(order_lumi, self.ERROR_ORDER, error=matched_order.error_message)
                order_lumi.status = matched_order.status
                changed = True
            return changed

    def _orders_for_strategy_sync(self, orders, strategy):
        """Adapter boundary for verified strategy history versus account visibility."""
        return orders

    def _local_orders_for_strategy_sync(self, strategy_name):
        return self.get_all_orders()

    def _iter_executable_order_tree(self, orders):
        return self._iter_order_tree(orders)

    def sync_orders(self, strategy):
        """Sync broker orders into Lumibot without promoting stale terminal history.

        Some brokers return broad recent account history from their order-list
        endpoint. Unknown terminal orders from that history should not become
        new active orders for the current strategy.
        """
        if self.IS_BACKTESTING_BROKER:
            return

        strategy_name = self._strategy_name_from_input(strategy)
        orders_broker = self._orders_for_strategy_sync(self._pull_all_orders(strategy_name, strategy), strategy)
        orders_broker = list(self._iter_executable_order_tree(orders_broker))

        changed = False
        orders_lumi = self._local_orders_for_strategy_sync(strategy_name)

        observation_errors = []
        for order in orders_broker:
            try:
                matches = [ord_lumi for ord_lumi in orders_lumi if ord_lumi.identifier == order.identifier]
                if len(matches) > 1:
                    logger.warning(
                        f"Multiple orders found in lumibot with the same identifier {order.identifier}. "
                        f"This should not happen and indicates a bug in the order tracking. Orders: {matches}"
                    )
                    order_lumi = self._clean_order_trackers(matches[0])
                else:
                    order_lumi = matches[0] if len(matches) > 0 else None

                if order_lumi:
                    # Both broad history and direct lookup must use the adapter's
                    # lifecycle owner. Copying status here first can suppress fills,
                    # rejection details and callbacks in adapters with a reducer.
                    changed = self._apply_direct_order_observation(order_lumi, order) or changed
                elif self._first_iteration or order.is_active():
                    self._process_broker_synced_order(order)
                    changed = True
            except (ValueError, ArithmeticError) as exc:
                observation_errors.append(exc)
                logger.error("Could not reconcile broker order %s (%s)", order.identifier, type(exc).__name__)

        broker_identifiers = {order.identifier for order in orders_broker}
        for order_lumi in orders_lumi:
            if order_lumi.identifier in broker_identifiers:
                continue

            if hasattr(order_lumi, '_synced_from_broker') and order_lumi._synced_from_broker:
                logger.debug(
                    f"Skipping auto-cancellation for synced order {order_lumi} (id={order_lumi.identifier}) - "
                    f"was synced from broker and may have been filled/canceled between sync and validation"
                )
                continue

            if order_lumi.is_active():
                created_at = getattr(order_lumi, "created_at", None)
                if isinstance(created_at, datetime):
                    if created_at.tzinfo is not None:
                        age = datetime.now(timezone.utc) - created_at.astimezone(timezone.utc)
                    else:
                        age = datetime.now() - created_at
                    if age < timedelta(seconds=10):
                        logger.debug(
                            f"Order {order_lumi} (id={order_lumi.identifier}) is only {int(age.total_seconds())}s old, "
                            f"skipping auto-cancel (might be filling)"
                        )
                        continue

                try:
                    changed = (
                        self._refresh_missing_active_order_from_broker(
                            order_lumi,
                            strategy_name,
                            strategy_object=strategy,
                            broker_order_count=len(orders_broker),
                            terminalize_missing=(
                                order_lumi.order_type and order_lumi.order_type == Order.OrderType.MARKET
                            ),
                        )
                        or changed
                    )
                except (ValueError, ArithmeticError) as exc:
                    observation_errors.append(exc)
                    logger.error("Could not reconcile broker order %s (%s)", order_lumi.identifier, type(exc).__name__)

        if changed:
            self._invalidate_order_caches()
            if not getattr(self, "IS_BACKTESTING_BROKER", False):
                Broker._invalidate_live_position_cache(self)
        if observation_errors:
            raise ValueError(
                f"Broker order synchronization is incomplete: {len(observation_errors)} observations failed reconciliation"
            ) from observation_errors[0]

    def refresh_orders(self, strategy, ttl_seconds: float | None = None):
        """Refresh live broker orders with an activity-epoch-guarded short throttle."""
        if self.IS_BACKTESTING_BROKER:
            return

        if ttl_seconds is None:
            resolved_ttl = self._default_live_order_cache_ttl()
        else:
            try:
                resolved_ttl = float(ttl_seconds)
            except (TypeError, ValueError):
                resolved_ttl = 0.0
            if not math.isfinite(resolved_ttl) or resolved_ttl < 0.0:
                resolved_ttl = 0.0

        strategy_name = self._strategy_name_from_input(strategy)
        now = time.monotonic()
        cache = getattr(self, "_live_orders_refresh_at", None)
        if cache is None:
            cache = {}
            self._live_orders_refresh_at = cache

        epoch = getattr(self, "_order_activity_epoch", 0)
        iteration_id = getattr(self, "_live_iteration_id", 0)
        cache_epoch = getattr(self, "_live_order_cache_epoch", 0)
        last_entry = cache.get(strategy_name)
        if resolved_ttl > 0.0 and last_entry is not None:
            if isinstance(last_entry, tuple) and len(last_entry) == 4:
                last_refresh, last_epoch, last_iteration, last_cache_epoch = last_entry
                if (
                    last_epoch == epoch
                    and last_iteration == iteration_id
                    and last_cache_epoch == cache_epoch
                    and 0.0 <= now - last_refresh < resolved_ttl
                ):
                    return
            elif isinstance(last_entry, tuple) and len(last_entry) == 3:
                last_refresh, last_epoch, last_iteration = last_entry
                if (
                    last_epoch == epoch
                    and last_iteration == iteration_id
                    and 0.0 <= now - last_refresh < resolved_ttl
                ):
                    return
            elif isinstance(last_entry, (int, float)):
                if 0.0 <= now - last_entry < resolved_ttl:
                    return

        try:
            self.sync_orders(strategy)
        except Exception:
            cache.pop(strategy_name, None)
            raise
        self._record_live_orders_refresh(
            strategy,
            epoch_before=epoch,
            iteration_before=iteration_id,
            cache_epoch_before=cache_epoch,
            refreshed_at=now,
        )

    def _sync_position_fields_from_broker(self, position_lumi, position_broker):
        """
        Refresh an existing tracked position from a broker-sourced position.

        Broker adapters attach mark data such as current_price, market_value,
        and pnl to the Position object. When the same asset already exists in
        the local tracker, copying only quantity leaves stale mark fields next
        to the fresh broker quantity. That produces impossible cloud snapshots
        like 744 shares with a two-share market value.
        """
        changed = False
        broker_fields = (
            "quantity",
            "avg_fill_price",
            "current_price",
            "market_value",
            "pnl",
            "pnl_percent",
            "side",
            "available",
            "hold",
            "asset_type",
            "exchange",
            "currency",
            "multiplier",
            "position_side",
            "position_id",
        )

        for field in broker_fields:
            if hasattr(position_broker, field):
                new_value = getattr(position_broker, field)
                if getattr(position_lumi, field, None) != new_value:
                    setattr(position_lumi, field, new_value)
                    changed = True
            elif hasattr(position_lumi, field) and field not in {"quantity", "avg_fill_price", "available", "hold"}:
                delattr(position_lumi, field)
                changed = True

        if changed:
            self._filled_positions.revision += 1

    # =========Market functions=======================

    def get_order_size_rules(self, asset, quote=None):
        """Smallest valid order and quantity step for an instrument, or None when unknown.

        Returns ``{"min_quantity", "quantity_step", "contract_size", "quantity_unit"}``
        (Decimals, ``quantity_unit`` is ``"contracts"`` or ``"base"``). Brokers that know
        their instruments' sizing override this; the base broker does not know it.
        """
        return None

    def get_contract_spec(self, asset, quote=None):
        """Return explicit instrument terms from the asset or selected data source."""
        spec = getattr(asset, "contract_spec", None)
        if spec is not None:
            return spec
        getter = getattr(self.data_source, "get_contract_spec", None)
        if callable(getter):
            spec = getter(asset, quote)
            if isinstance(asset, Asset):
                # Keep the terms already resolved for execution available to event exports.
                # This is provenance, not a cache: another quote must still reach the source.
                asset._resolved_contract_spec = spec
            return spec
        raise ValueError("Derivative contract terms are unavailable; supply Asset.contract_spec or provider metadata")

    def get_contract_exposure(self, asset, quantity, price, quote=None):
        """Base and quote exposure for an adapter-native derivative quantity."""
        return self.get_contract_spec(asset, quote).exposure(quantity, price)

    def get_quantity_for_notional(self, asset, notional, price=None, quote=None):
        """Size a derivative in its quote currency, preserving native order units."""
        if price is None:
            price = self.get_last_price(asset, quote=quote)
        if price is None:
            raise ValueError(f"Last price is unavailable for {asset}")
        return self.get_contract_spec(asset, quote).quantity_for_notional(notional, price)

    def get_last_price(self, asset: Asset, quote=None, exchange=None) -> Union[float, Decimal, None]:
        """
        Takes an asset and returns the last known price

        Parameters
        ----------
        asset : Asset
            The asset to get the price of.
        quote : Asset
            The quote asset to get the price of.
        exchange : str
            The exchange to get the price of.

        Returns
        -------
        float or Decimal or None
            The last known price of the asset.
        """
        if self.option_source and "option" == asset.asset_type:
            return self.option_source.get_last_price(asset, quote=quote, exchange=exchange)
        else:
            return self.data_source.get_last_price(asset, quote=quote, exchange=exchange)

    def get_last_prices(self, assets, quote=None, exchange=None):
        """
        Takes a list of assets and returns the last known prices

        Parameters
        ----------
        assets : list
            The assets to get the prices of.
        quote : Asset
            The quote asset to get the prices of.
        exchange : str
            The exchange to get the prices of.

        Returns
        -------
        dict
            The last known prices of the assets.
        """
        return self.data_source.get_last_prices(assets=assets, quote=quote, exchange=exchange)

    # =================================================================================
    # ================================ Common functions ================================
    @property
    def _tracked_orders(self):
        # Every live tracker uses this same RLock.  Holding it for the complete
        # snapshot prevents readers from observing the intentional remove/append
        # gap while a broker callback moves an order between lifecycle buckets.
        with self._lock:
            cache_key = (
                getattr(self._unprocessed_orders, "revision", 0),
                getattr(self._new_orders, "revision", 0),
                getattr(self._partially_filled_orders, "revision", 0),
                getattr(self._filled_orders, "revision", 0),
                getattr(self._error_orders, "revision", 0),
                getattr(self._canceled_orders, "revision", 0),
                getattr(self._placeholder_orders, "revision", 0),
            )
            if self._tracked_orders_cache_key == cache_key:
                return self._tracked_orders_cache_value

            orders: list[Order] = []
            orders.extend(self._unprocessed_orders.get_list())
            orders.extend(self._new_orders.get_list())
            orders.extend(self._partially_filled_orders.get_list())
            orders.extend(self._filled_orders.get_list())
            orders.extend(self._error_orders.get_list())
            orders.extend(self._canceled_orders.get_list())
            orders.extend(self._placeholder_orders.get_list())
            self._tracked_orders_cache_key = cache_key
            self._tracked_orders_cache_value = orders
            return orders

    @staticmethod
    def _strategy_name_from_input(strategy):
        if strategy is not None and not isinstance(strategy, str):
            return getattr(strategy, "name", getattr(strategy, "_name", None))
        return strategy

    @staticmethod
    def identifiers_equal(left, right) -> bool:
        """Compare broker identifiers across native and serialized boundaries.

        Alpaca returns ``uuid.UUID`` identifiers, while agent tools, JSON, and
        scheduled-runtime state necessarily carry the same value as text. Keep
        the broker-native value on the order, but make lookup tolerant of its
        lossless string representation.
        """
        if left == right:
            return True
        if left is None or right is None:
            return False
        return str(left) == str(right)

    @staticmethod
    def _cache_result(cache: dict, key, value):
        if len(cache) >= 256:
            cache.clear()
        cache[key] = value
        return value

    def is_backtesting_broker(self):
        return self.IS_BACKTESTING_BROKER

    def get_chains(self, asset) -> dict:
        """Returns option chains.

        Obtains option chain information for the asset (stock) from each
        of the exchanges the options trade on and returns a dictionary
        for each exchange.

        Parameters
        ----------
        asset : Asset
            The stock whose option chain is being fetched. Represented
            as an asset object.

        Returns
        -------
        dictionary of dictionary
            Format:
            - `Multiplier` (str) eg: `100`
            - 'Chains' - paired Expiration/Strke info to guarentee that the stikes are valid for the specific
                         expiration date.
                         Format:
                           chains['Chains']['CALL'][exp_date] = [strike1, strike2, ...]
                         Expiration Date Format: 2023-07-31
        """
        # PERF: Strategies can call `get_chains()` hundreds of times per trading day. Normalizing the
        # chain (copying strike maps + sorting) is expensive and, in backtests, the chain for a given
        # (asset, date, constraints) is immutable. Cache the normalized result within a backtest to
        # avoid repeating that work.
        cache_key = None
        if getattr(self, "IS_BACKTESTING_BROKER", False):
            try:
                cache_date = self.data_source.get_datetime().date()
            except Exception:
                cache_date = None

            constraints = getattr(self.data_source, "_chain_constraints", None) or {}
            try:
                constraints_key = _json_dumps(constraints, sort_keys=True, default=str)
            except Exception:
                constraints_key = str(constraints)

            cache_key = (
                getattr(asset, "symbol", str(asset)),
                str(getattr(asset, "asset_type", "")),
                cache_date,
                constraints_key,
            )

            if getattr(self, "_chains_cache_date", None) != cache_date:
                self._chains_cache_date = cache_date
                self._chains_cache = {}

            cached = getattr(self, "_chains_cache", {}).get(cache_key)
            if cached is not None:
                return cached

        raw_chains = self.data_source.get_chains(asset)
        from ..entities.chains import normalize_option_chains

        normalized_chains = normalize_option_chains(raw_chains)

        # PERF: ThetaData historical chains can contain hundreds of expirations. Eagerly fetching
        # strike lists for each expiration (option/list/strikes fanout) makes cold backtests
        # unusably slow. For ThetaData backtests, enable lazy strike loading so we only fetch
        # strikes for the expirations a strategy actually accesses.
        if (
            getattr(self, "IS_BACKTESTING_BROKER", False)
            and isinstance(raw_chains, dict)
            and raw_chains.get("_chain_cache_version") is not None
        ):
            try:
                from datetime import date as _date, datetime as _dt

                from lumibot.tools import thetadata_helper

                underlying_symbol = getattr(asset, "symbol", None) or normalized_chains.underlying_symbol or str(asset)
                symbol_upper = str(underlying_symbol).upper()

                # If this underlying has future splits relative to the chain's as-of date, Theta's
                # strike lists can be on the pre-split scale. Reuse the same per-strike selection
                # heuristic as build_historical_chain so strategies continue to see split-adjusted
                # strikes when using lazy strike loading.
                strike_normalizer = None
                try:
                    is_stock_underlying = str(getattr(asset, "asset_type", "")).lower() == "stock"
                    as_of_date = self.data_source.get_datetime().date()
                except Exception:
                    is_stock_underlying = False
                    as_of_date = None

                if is_stock_underlying and isinstance(as_of_date, _date):
                    try:
                        splits = thetadata_helper._get_theta_splits(asset, as_of_date, _date.today())
                        if splits is not None and not splits.empty and "event_date" in splits.columns:
                            import math
                            import pandas as _pd

                            as_of_datetime = _pd.Timestamp(as_of_date)
                            if splits["event_date"].dtype != "datetime64[ns]":
                                splits["event_date"] = _pd.to_datetime(splits["event_date"])
                            future_splits = splits[splits["event_date"] > as_of_datetime]
                            if not future_splits.empty:
                                cumulative_split_factor = float(future_splits["ratio"].prod())
                                if cumulative_split_factor != 1.0:
                                    reference_price = None
                                    try:
                                        ref_asset = Asset(asset.symbol, asset_type="stock")
                                        ref_dt = _dt(as_of_date.year, as_of_date.month, as_of_date.day)
                                        ref_df = thetadata_helper.get_price_data(
                                            asset=ref_asset,
                                            start=ref_dt,
                                            end=ref_dt,
                                            timespan="day",
                                            datastyle="ohlc",
                                            include_after_hours=False,
                                        )
                                        if ref_df is not None and not ref_df.empty:
                                            for col in ("close", "Close", "adj_close", "Adj Close"):
                                                if col in ref_df.columns:
                                                    reference_price = float(ref_df[col].iloc[-1])
                                                    break
                                    except Exception:
                                        reference_price = None

                                    def _select_normalized_strike(raw_strike: float) -> float:
                                        adjusted = raw_strike / cumulative_split_factor
                                        if reference_price and reference_price > 0:
                                            try:
                                                raw_score = abs(math.log(raw_strike / reference_price))
                                                adjusted_score = abs(math.log(adjusted / reference_price))
                                            except (ValueError, ZeroDivisionError):
                                                return adjusted
                                            return adjusted if adjusted_score < raw_score else raw_strike
                                        return adjusted

                                    strike_normalizer = _select_normalized_strike
                    except Exception:
                        strike_normalizer = None

                def _load_strikes(expiry_key: str) -> list[float]:
                    try:
                        exp_date = _dt.strptime(str(expiry_key), "%Y-%m-%d").date()
                    except Exception:
                        return []

                    strike_symbol = str(underlying_symbol)
                    if symbol_upper == "SPX":
                        strike_symbol = "SPX" if thetadata_helper._is_third_friday(exp_date) else "SPXW"

                    try:
                        strikes = thetadata_helper.get_strikes(strike_symbol, _dt.combine(exp_date, _dt.min.time()))
                        if strike_normalizer is not None and strikes:
                            normalized = {
                                round(float(strike_normalizer(float(s))), 5)
                                for s in strikes
                                if s is not None
                            }
                            return sorted(normalized)
                        return strikes
                    except Exception:
                        return []

                # NOTE: Lazy strike fetching can trigger `option/list/strikes` fanout. In
                # backtesting/CI acceptance runs we enforce a strict warm-cache invariant (no
                # downloader queue submissions), so never enable lazy strike hydration there.
                if not bool(getattr(self, "IS_BACKTESTING_BROKER", False)):
                    normalized_chains.enable_lazy_strikes(_load_strikes)
            except Exception:
                pass

        if not normalized_chains:
            logger.warning(
                colored(
                    f"Option chains unavailable for {getattr(asset, 'symbol', asset)}; continuing without options data.",
                    "yellow",
                )
            )

        if cache_key is not None:
            try:
                self._chains_cache[cache_key] = normalized_chains
            except Exception:
                pass

        return normalized_chains

    def get_chain(self, chains, exchange="SMART") -> dict:
        """Returns option chain for a particular exchange.

        Takes in a full set of chains for all the exchanges and returns
        on chain for a given exchange. The full chains are returned
        from `get_chains` method.

        Parameters
        ----------
        chains : dictionary of dictionaries
            The chains dictionary created by `get_chains` method.

        exchange : str optional
            The exchange such as `SMART`, `CBOE`. Default is `SMART`

        Returns
        -------
        dictionary of dictionary
            Format:
            - `Multiplier` (str) eg: `100`
            - 'Chains' - paired Expiration/Strke info to guarentee that the stikes are valid for the specific
                         expiration date.
                         Format:
                           chains['Chains']['CALL'][exp_date] = [strike1, strike2, ...]
                         Expiration Date Format: 2023-07-31
        """
        return chains[exchange] if exchange in chains else chains

    def get_chain_full_info(self, asset: Asset, expiry: str, chains=None, underlying_price=None, risk_free_rate=None,
                            strike_min=None, strike_max=None) -> pd.DataFrame:
        """
        Get the full chain information for an option asset, including: greeks, bid/ask, open_interest, etc. For
        brokers that do not support this, greeks will be calculated locally. For brokers like Tradier this function
        is much faster as only a single API call can be done to return the data for all options simultaneously.

        Parameters
        ----------
        asset : Asset
            The option asset to get the chain information for.
        expiry
            The expiry date of the option chain.
        chains
            The chains dictionary created by `get_chains` method. This is used
            to get the list of strikes needed to calculate the greeks.
        underlying_price
            Price of the underlying asset.
        risk_free_rate
            The risk-free rate used in interest calculations.
        strike_min
            The minimum strike price to return in the chain. If None, will return all strikes.
        strike_max
            The maximum strike price to return in the chain. If None, will return all strikes.

        Returns
        -------
        pd.DataFrame
            A DataFrame containing the full chain information for the option asset. Greeks columns will be named as
            'greeks.delta', 'greeks.theta', etc.
        """
        return self.data_source.get_chain_full_info(asset, expiry, chains, underlying_price, risk_free_rate,
                                                    strike_min, strike_max)

    def get_greeks(self, asset, asset_price, underlying_price, risk_free_rate, query_greeks=False):
        """
        Get the greeks of an option asset.

        Parameters
        ----------
        asset : Asset
            The option asset to get the greeks of.
        asset_price : float, optional
            The price of the option asset, by default None
        underlying_price : float, optional
            The price of the underlying asset, by default None
        risk_free_rate : float, optional
            The risk-free rate used in interest calculations, by default None
        query_greeks : bool, optional
            Whether to query the greeks from the broker. By default, the greeks are calculated locally, but if the
            broker supports it, they can be queried instead which could theoretically be more precise.

        Returns
        -------
        dict
            A dictionary containing the greeks of the option asset.
        """
        if query_greeks:
            greeks = self.data_source.query_greeks(asset)

            # If greeks could not be queried, continue and calculate them locally
            if greeks:
                return greeks
            self.logger.info("Greeks could not be queried from the broker. Calculating locally instead.")

        return self.data_source.calculate_greeks(asset, asset_price, underlying_price, risk_free_rate)

    def get_multiplier(self, chains, exchange="SMART"):
        """Returns option chain for a particular exchange.

        Using the `chains` dictionary obtained from `get_chains` finds
        all the multipliers for the option chains on a given
        exchange.

        Parameters
        ----------
        chains : dictionary of dictionaries
            The chains dictionary created by `get_chains` method.

        exchange : str optional
            The exchange such as `SMART`, `CBOE`. Default is `SMART`

        Returns
        -------
        int
            The multiplier for the option chain.
        """
        return self.get_chain(chains, exchange)["Multiplier"]

    def get_expiration(self, chains):
        """Returns expiration dates for an option chain for a particular
        exchange.

        Using the `chains` dictionary obtained from `get_chains` finds
        all the expiry dates for the option chains on a given
        exchange. The return list is sorted.

        Parameters
        ---------
        chains : dictionary of dictionaries
            The chains dictionary created by `get_chains` method.

        Returns
        -------
        list of datetime.date
            Sorted list of option expiry dates.
        """
        return sorted(set(chains["Chains"]["CALL"].keys()) | set(chains["Chains"]["PUT"].keys()))

    def get_strikes(self, asset, chains=None):
        """Returns the strikes for an option asset with right and expiry."""
        # If provided chains, use them. It is faster than querying the data source.
        if chains and "Chains" in chains:
            if "option" == asset.asset_type:
                return chains["Chains"][asset.right][asset.expiration]
            else:
                strikes = set()
                for right in chains["Chains"]:
                    for exp in chains["Chains"][right]:
                        strikes |= set(chains["Chains"][right][exp])
        else:
            strikes = self.data_source.get_strikes(asset)

        return sorted(strikes)

    def _start_orders_thread(self):
        self._orders_thread = Thread(target=self._wait_for_orders, daemon=True, name=f"{self.name}_orders_thread")
        self._orders_thread.start()

    def _wait_for_orders(self):
        import queue as queue_module
        while not self._stop_event.is_set():
            try:
                # Use timeout to periodically check stop event
                block = self._orders_queue.get(timeout=0.1)
            except queue_module.Empty:
                continue
            except Exception as e:
                if self._stop_event.is_set():
                    break
                self.logger.error(f"Error in _wait_for_orders: {e}")
                continue

            try:
                if isinstance(block, Order):
                    result = [self._submit_order(block)]
                else:
                    result = self._submit_orders(block)

                for order in result:
                    if order is None:
                        continue

                    if order.was_transmitted():
                        flat_orders = self._flatten_order(order)
                        for flat_order in flat_orders:
                            if self.logger.isEnabledFor(20):
                                self.logger.info(
                                    colored(
                                        f"Order {flat_order} was sent to broker {self.name}",
                                        color="green",
                                    )
                                )
                            self._unprocessed_orders.append(flat_order)

                # Trigger periodic cleanup after processing orders
                self._trigger_periodic_cleanup()

                self._orders_queue.task_done()
            except Exception as e:
                if self._stop_event.is_set():
                    break
                self.logger.error(f"Error processing order: {e}")
                self._orders_queue.task_done()

    # =========Internal functions==============

    def _set_initial_positions(self, strategy):
        """Set initial positions"""
        positions = self._pull_positions(strategy)
        for pos in positions:
            if pos.quantity != 0.0:
                self._filled_positions.append(pos)

    def _clean_order_trackers(self, broker_order):
        """
        ProjectX has a race condition where an order is filled and added to new trackers at the same time and the
        'new' queue never gets cleared. This function is used to clean the order trackers of any duplicated orders.
        Keep orders that are completed (i.e. filled, canceled, error) and remove any duplicates from the 'new' and
        'unprocessed' trackers.
        """
        buckets = (
            self._unprocessed_orders,
            self._new_orders,
            self._partially_filled_orders,
            self._filled_orders,
            self._error_orders,
            self._canceled_orders,
            self._placeholder_orders,
        )
        with self._lock:
            matches = [
                order
                for bucket in buckets
                for order in bucket.get_list()
                if order.identifier == broker_order.identifier
            ]
            survivor = matches[0] if matches else broker_order

            # Keep the original strategy-owned object so decision provenance and
            # local metadata survive, while applying the broker's authoritative
            # lifecycle fields.
            survivor.status = broker_order.status
            survivor.quantity = broker_order.quantity
            for attr in ("limit_price", "stop_price", "avg_fill_price", "error_message"):
                broker_value = getattr(broker_order, attr, None)
                if broker_value is not None:
                    setattr(survivor, attr, broker_value)
            raw = getattr(broker_order, "_raw", None)
            if raw is not None:
                survivor.update_raw(raw)

            for bucket in buckets:
                while any(
                    order.identifier == broker_order.identifier
                    for order in bucket.get_list()
                ):
                    bucket.remove(broker_order.identifier, key="identifier")

            if survivor.is_filled():
                destination = self._filled_orders
            elif survivor.status == Order.OrderStatus.ERROR:
                destination = self._error_orders
            elif survivor.is_canceled():
                destination = self._canceled_orders
            elif survivor.status == Order.OrderStatus.PARTIALLY_FILLED:
                destination = self._partially_filled_orders
            elif survivor.is_active():
                destination = self._new_orders
            else:
                destination = self._unprocessed_orders
            destination.append(survivor)
            self._invalidate_order_caches()
            return survivor

    def _process_new_order(self, order):
        with self._lock:
            # The lookup and transition are one atomic operation. Broker stream
            # callbacks can deliver the same NEW event concurrently; checking
            # before taking the lock lets both callbacks believe the order is
            # absent and return different local objects for one broker id.
            existing_order = self.get_tracked_order(order.identifier)
            if existing_order:
                if existing_order in self._new_orders:
                    return existing_order
                if existing_order not in self._unprocessed_orders:
                    return existing_order
                order = existing_order

            self._unprocessed_orders.remove(order.identifier, key="identifier")
            order.status = self.NEW_ORDER
            order.set_new()
            self._new_orders.append(order)
        return order

    def _process_placeholder_order(self, order):
        """Used to track a placeholder order that never gets filled. I.e. OCO parent order"""
        with self._lock:
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            order.status = self.NEW_ORDER
            order.set_new()
            self._placeholder_orders.append(order)
        return order

    def _process_canceled_order(self, order):
        with self._lock:
            self._new_orders.remove(order.identifier, key="identifier")
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            self._partially_filled_orders.remove(order.identifier, key="identifier")
            order.status = self.CANCELED_ORDER
            order.set_canceled()
            # A repeated cancel event for the same order must not track it twice.
            if order not in self._canceled_orders:
                self._canceled_orders.append(order)
        return order

    def _process_partially_filled_order(self, order, price, quantity):
        with self._lock:
            self._new_orders.remove(order.identifier, key="identifier")
            # Like a full fill, a partial fill moves the order out of every
            # earlier bucket; one left in "unprocessed" is listed twice as active.
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            order.add_transaction(price, quantity)
            order.status = self.PARTIALLY_FILLED_ORDER
            order.set_partially_filled()
            if order not in self._partially_filled_orders:
                self._partially_filled_orders.append(order)

        if order.order_class == Order.OrderClass.MULTILEG:
            return order, None
        position = self._position_for_order(order)
        if position is None:
            # Create new position for this given strategy and asset
            position = order.to_position(quantity)
        else:
            # Add the order to the already existing position
            position.add_order(order)

        if order.asset and "crypto" == order.asset.asset_type:
            self._process_crypto_quote(order, quantity, price)

        return order, position

    def _process_filled_order(self, order, price, quantity):
        with self._lock:
            self._new_orders.remove(order.identifier, key="identifier")
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            self._partially_filled_orders.remove(order.identifier, key="identifier")
            order.add_transaction(price, quantity)
            order.status = self.FILLED_ORDER
            order.set_filled()
            self._filled_orders.append(order)

        if order.order_class == Order.OrderClass.MULTILEG:
            return None
        position = self._position_for_order(order)
        if position is None:
            # Create new position for this given strategy and asset
            position = order.to_position(quantity)
            if position is None:
                # Order is invalid, skip processing
                logger.error(f"Skipping filled order processing - could not create position from order {order.identifier}")
                return
        else:
            # Add the order to the already existing position
            position.add_order(order)  # Don't update quantity here, it's handled by querying broker

        if order.asset and "crypto" == order.asset.asset_type:
            self._process_crypto_quote(order, quantity, price)

        return position

    def _process_error_order(self, order, error):
        with self._lock:
            self._new_orders.remove(order.identifier, key="identifier")
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            self._partially_filled_orders.remove(order.identifier, key="identifier")
            self._filled_orders.remove(order.identifier, key="identifier")
            order.status = self.ERROR_ORDER
            order.set_error(error)
            self._error_orders.append(order)
        return order

    def _process_option_lifecycle_event(self, order, price, quantity, lifecycle_status, lifecycle_label):
        price_value = 0.0 if price is None else float(price)
        quantity_value = 0.0 if quantity is None else float(quantity)

        asset_symbol = getattr(getattr(order, "asset", None), "symbol", None) or "unknown asset"
        self.logger.info(
            colored(
                f"{lifecycle_label}: {order.side} {quantity_value} of {asset_symbol} at {price_value:,.8f} USD per share",
                color="green",
            )
        )
        with self._lock:
            self._new_orders.remove(order.identifier, key="identifier")
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            self._partially_filled_orders.remove(order.identifier, key="identifier")
            order.add_transaction(price_value, quantity_value)
            order.status = lifecycle_status
            order.set_filled()
            self._filled_orders.append(order)

        position = self._position_for_order(order)
        if position is not None:
            # Live brokers will update positions via polling, but in backtesting there is no broker-side
            # reconciliation. Cash settlement must therefore adjust the position quantity immediately so
            # expired contracts don't remain open forever (which can cause long backtests to "freeze"
            # due to exploding open positions).
            if getattr(self, "IS_BACKTESTING_BROKER", False):
                try:
                    position.add_order(order, Decimal(str(quantity_value)))
                except Exception:
                    # Fallback: still record the settlement order even if quantity normalization failed.
                    position.add_order(order)

                if position.quantity == 0:
                    try:
                        self._filled_positions.remove(position)
                    except Exception:
                        # SafeList/remove semantics vary by broker; leaving a 0-qty position is acceptable.
                        pass
                    try:
                        # Expired/settled contracts should not leave active close orders behind.
                        try:
                            self._cancel_open_orders_for_asset(
                                order.strategy,
                                order.asset,
                                {order.identifier},
                                quote=getattr(order, "quote", None),
                                exchange=getattr(order, "exchange", None),
                            )
                        except TypeError:
                            self._cancel_open_orders_for_asset(order.strategy, order.asset, {order.identifier})
                    except Exception:
                        pass
            else:
                # Add the order to the already existing position; don't update quantity here because it's
                # handled by querying broker positions in live trading.
                position.add_order(order)

    def _process_cash_settlement(self, order, price, quantity):
        self._process_option_lifecycle_event(
            order=order,
            price=price,
            quantity=quantity,
            lifecycle_status=self.CASH_SETTLED,
            lifecycle_label="Cash Settled",
        )

    def _process_assigned_option(self, order, price, quantity):
        self._process_option_lifecycle_event(
            order=order,
            price=price,
            quantity=quantity,
            lifecycle_status=self.ASSIGNED,
            lifecycle_label="Assigned",
        )

    def _process_exercised_option(self, order, price, quantity):
        self._process_option_lifecycle_event(
            order=order,
            price=price,
            quantity=quantity,
            lifecycle_status=self.EXERCISED,
            lifecycle_label="Exercised",
        )

    def _process_expired_option(self, order, price, quantity):
        self._process_option_lifecycle_event(
            order=order,
            price=price,
            quantity=quantity,
            lifecycle_status=self.EXPIRED_OPTION,
            lifecycle_label="Expired",
        )

    def _process_crypto_quote(self, order, quantity, price):
        """Used to process the quote side of a crypto trade."""
        # Handle cases where price might be None (can happen with some filled orders)
        if price is None:
            # Try to use the limit price if available, otherwise skip processing
            if hasattr(order, 'limit_price') and order.limit_price is not None:
                price = order.limit_price
                logger.debug(f"Using limit_price {price} for crypto quote processing since avg_fill_price was None for order {order.identifier}")
            else:
                logger.debug(f"Skipping crypto quote processing for order {order.identifier} - both avg_fill_price and limit_price are None")
                return

        quote_quantity = Decimal(quantity) * Decimal(price)
        if order.is_buy_order():
            quote_quantity = -quote_quantity
        position = self.get_tracked_position(order.strategy, order.quote)
        if position is None:
            position = _position_class()(
                order.strategy,
                order.quote,
                quote_quantity,
            )
            self._filled_positions.append(position)
        else:
            position.quantity = position._quantity + quote_quantity

    # =========Clock functions=====================

    def utc_to_local(self, utc_dt):
        if utc_dt.tzinfo is None:
            utc_dt = utc_dt.replace(tzinfo=timezone.utc)
        else:
            utc_dt = utc_dt.astimezone(timezone.utc)
        return utc_dt.astimezone(tz=_local_tz())

    def market_hours(self, market="NASDAQ", close=True, next=False, date=None):
        """[summary]

        Parameters
        ----------
        market : str, optional
            Which market to test, by default "NASDAQ"
        close : bool, optional
            Choose open or close to check, by default True
        next : bool, optional
            Check current day or next day, by default False
        date : [type], optional
            Date to check, `None` for today, by default None

        Returns
        -------
        market open or close: Timestamp
            Timestamp of the market open or close time depending on the parameters passed

        """

        market = self.market if self.market is not None else market
        mkt_cal = mcal.get_calendar(market)

        # Get the current datetime in UTC (because the market hours are in UTC)
        dt_now_utc = datetime.now(timezone.utc)

        date = date if date is not None else dt_now_utc
        # The live executor asks for the open/close every second. A calendar's schedule
        # depends only on the calendar day of `start_date` (pandas_market_calendars strips
        # time and timezone in `clean_dates`), so the two-row result is reused for the same
        # market and day instead of rebuilding a one-week schedule each call. On an idle
        # bot that rebuild was most of the CPU it used between iterations.
        try:
            cache_day = pd.Timestamp(date).tz_localize(None).normalize()
        except Exception:
            cache_day = None
        cache = getattr(self, "_market_hours_schedule_cache", None)
        if cache is None:
            cache = {}
            try:
                self._market_hours_schedule_cache = cache
            except Exception:
                pass
        cache_key = (market, cache_day)
        trading_hours = cache.get(cache_key) if cache_day is not None else None
        if trading_hours is None:
            trading_hours = mkt_cal.schedule(start_date=date, end_date=date + pd.DateOffset(weeks=1)).head(2)
            if cache_day is not None:
                if len(cache) >= 16:
                    cache.clear()
                cache[cache_key] = trading_hours

        row = 0 if not next else 1
        th = trading_hours.iloc[row, :]
        market_open, market_close = th.iloc[0], th.iloc[1]

        if close:
            return market_close + timedelta(minutes=self.extended_trading_minutes)
        else:
            return market_open

    def _is_market_open_from_initialized_calendar(self, now_utc=None):
        """Fast market-open check using the calendar already initialized by StrategyExecutor."""
        trading_days = getattr(self, "_trading_days", None)
        if trading_days is None or getattr(trading_days, "empty", False):
            return None

        try:
            now_utc = now_utc or datetime.now(timezone.utc)
            if now_utc.tzinfo is None:
                now_utc = now_utc.replace(tzinfo=timezone.utc)
            else:
                now_utc = now_utc.astimezone(timezone.utc)

            rows = trading_days
            if "market_close" not in getattr(rows, "columns", ()):
                rows = rows.reset_index()

            earliest_calendar_date = None
            latest_calendar_date = None
            for row in rows.itertuples(index=False):
                market_open = getattr(row, "market_open", None)
                market_close = getattr(row, "market_close", None)
                if market_open is None or market_close is None:
                    continue

                if hasattr(market_open, "to_pydatetime"):
                    market_open = market_open.to_pydatetime()
                if hasattr(market_close, "to_pydatetime"):
                    market_close = market_close.to_pydatetime()

                if market_open.tzinfo is None:
                    market_open = market_open.replace(tzinfo=timezone.utc)
                else:
                    market_open = market_open.astimezone(timezone.utc)
                if market_close.tzinfo is None:
                    market_close = market_close.replace(tzinfo=timezone.utc)
                else:
                    market_close = market_close.astimezone(timezone.utc)

                market_close = market_close + timedelta(minutes=self.extended_trading_minutes)
                open_date = market_open.date()
                close_date = market_close.date()
                earliest_calendar_date = (
                    open_date
                    if earliest_calendar_date is None
                    else min(earliest_calendar_date, open_date)
                )
                latest_calendar_date = (
                    close_date
                    if latest_calendar_date is None
                    else max(latest_calendar_date, close_date)
                )
                if market_open <= now_utc <= market_close:
                    return True

            if (
                earliest_calendar_date is not None
                and earliest_calendar_date <= now_utc.date() <= latest_calendar_date
            ):
                return False
            return None
        except Exception:
            return None

    def should_continue(self):
        """In production mode always returns True.
        Needs to be overloaded for backtesting to
        check if the limit timestamp was reached"""
        return True

    def _session_close_time(self, now_utc=None):
        """Close (UTC, with extended minutes) of the initialized-calendar session open now.

        Sessions such as ``us_futures`` open in the evening and belong to the next calendar
        row, so the row for today's date can already be closed while the market is open.
        Returns ``None`` when no initialized session contains ``now_utc``.
        """
        trading_days = getattr(self, "_trading_days", None)
        if trading_days is None or getattr(trading_days, "empty", False):
            return None
        try:
            now_utc = now_utc or datetime.now(timezone.utc)
            now_utc = now_utc.replace(tzinfo=timezone.utc) if now_utc.tzinfo is None else now_utc.astimezone(timezone.utc)
            # Converting every row to UTC sessions is pandas-heavy and the live loop calls
            # this every second. The converted (open, close) list only changes when a new
            # calendar is initialized or the extended minutes change, so it is built once
            # per (frame, extended minutes) and only the cheap comparison runs per call.
            extended_minutes = self.extended_trading_minutes
            cached = getattr(self, "_session_bounds_cache", None)
            if cached is not None and cached[0] is trading_days and cached[1] == extended_minutes:
                sessions = cached[2]
            else:
                sessions = []
                rows = trading_days
                if "market_close" not in getattr(rows, "columns", ()):
                    rows = rows.reset_index()
                for row in rows.itertuples(index=False):
                    market_open = getattr(row, "market_open", None)
                    market_close = getattr(row, "market_close", None)
                    if market_open is None or market_close is None:
                        continue
                    market_open = pd.Timestamp(market_open)
                    market_close = pd.Timestamp(market_close)
                    market_open = market_open.tz_localize("UTC") if market_open.tzinfo is None else market_open.tz_convert("UTC")
                    market_close = market_close.tz_localize("UTC") if market_close.tzinfo is None else market_close.tz_convert("UTC")
                    market_close = market_close + timedelta(minutes=extended_minutes)
                    sessions.append((market_open, market_close))
                try:
                    # Keep a reference to the frame itself so identity cannot be reused.
                    self._session_bounds_cache = (trading_days, extended_minutes, sessions)
                except Exception:
                    pass
            for market_open, market_close in sessions:
                if market_open <= now_utc <= market_close:
                    return market_close
        except Exception:
            return None
        return None

    def market_close_time(self):
        session_close = self._session_close_time()
        if session_close is not None:
            return self.utc_to_local(session_close)
        return self.utc_to_local(self.market_hours(close=True))

    def market_open_time(self):
        return self.utc_to_local(self.market_hours(close=False))

    def _is_continuous_market(self, market_name):
        """
        Determine if a market trades continuously (24/7 or near-24/7) by checking its trading schedule.
        
        This method uses pandas_market_calendars to check actual trading hours and caches results
        to avoid expensive repeated lookups.
        
        Args:
            market_name (str): Name of the market (e.g., 'NYSE', 'us_futures', '24/7')
            
        Returns:
            bool: True if market trades continuously (>=20 hours per day), False otherwise
        """

        if not hasattr(self, '_market_type_cache'):
            self._market_type_cache = {}
            
        if market_name in self._market_type_cache:
            result = self._market_type_cache[market_name]
            
            return result
            
        try:
            # Special cases that are definitely continuous
            if market_name == '24/7':
                self._market_type_cache[market_name] = True
                
                return True
                
            cal = mcal.get_calendar(market_name)

            # Sample ~1.5 weeks so weekend/maintenance gaps are not misclassified as always-open.
            reference_day = pd.Timestamp('2025-01-13', tz='UTC')  # Monday
            schedule = cal.schedule(
                start_date=(reference_day - timedelta(days=3)),
                end_date=(reference_day + timedelta(days=7)),
            )
            
            if schedule.empty:
                # No trading on this date, assume it's not continuous
                self._market_type_cache[market_name] = False
                
                return False
                
            durations = schedule["market_close"] - schedule["market_open"]
            avg_duration = durations.mean()
            duration_hours = avg_duration.total_seconds() / 3600 if avg_duration is not pd.NaT else 0

            if len(schedule) >= 2:
                next_opens = schedule["market_open"].iloc[1:].reset_index(drop=True)
                prev_closes = schedule["market_close"].iloc[:-1].reset_index(drop=True)
                gaps = next_opens - prev_closes
                max_gap = gaps.max()
                gap_hours = max_gap.total_seconds() / 3600 if isinstance(max_gap, pd.Timedelta) else 0
            else:
                gap_hours = 0
            
            is_continuous = (duration_hours >= 20.0) and (gap_hours < 6.0)
            
            self._market_type_cache[market_name] = is_continuous
            
            return is_continuous
            
        except Exception as e:
            # If we can't determine market type, default to non-continuous for safety
            # Log the error for debugging
            
            if hasattr(self, 'logger'):
                self.logger.warning(f'Could not determine market type for {market_name}: {e}')
            self._market_type_cache[market_name] = False
            return False

    def is_market_open(self):
        """Determines if the market is open.

        Parameters
        ----------
        None

        Returns
        -------
        boolean
            True if market is open, false if the market is closed.

        Examples
        --------
        >>> self.is_market_open()
        True
        """

        # Handle 24/7 markets immediately
        if self.market == '24/7':
            
            return True

        initialized_calendar_result = self._is_market_open_from_initialized_calendar()
        if initialized_calendar_result is not None:
            return initialized_calendar_result
            
        # Check if this is a continuous market (futures, forex, crypto)
        if self._is_continuous_market(self.market):
            
            return True
            
        current_time = datetime.now().astimezone(tz=_local_tz())

        # For ANY market, check both today's and tomorrow's sessions since trading sessions 
        # can span multiple calendar days (futures: 6pm Thu -> 6pm Fri, forex: Sun 5pm -> Fri 5pm, 
        # crypto sessions, international markets, etc.)
        
        # Check today's session
        try:
            open_time_today = self.utc_to_local(self.market_hours(close=False, next=False))
            close_time_today = self.utc_to_local(self.market_hours(close=True, next=False))
            
            if (current_time >= open_time_today) and (close_time_today >= current_time):
                return True
        except:
            pass  # Today might not have a session
        
        # Check tomorrow's session (which might have started today)
        try:
            open_time_tomorrow = self.utc_to_local(self.market_hours(close=False, next=True))
            close_time_tomorrow = self.utc_to_local(self.market_hours(close=True, next=True))
            
            if (current_time >= open_time_tomorrow) and (close_time_tomorrow >= current_time):
                return True
        except:
            pass  # Tomorrow might not have a session
        
        return False

    def get_time_to_open(self):
        """Return the remaining time for the market to open in seconds"""
        open_time_this_day = self.utc_to_local(self.market_hours(close=False, next=False))
        open_time_next_day = self.utc_to_local(self.market_hours(close=False, next=True))
        now = self.utc_to_local(datetime.now(timezone.utc))
        open_time = open_time_this_day if open_time_this_day > now else open_time_next_day
        current_time = datetime.now().astimezone(tz=_local_tz())
        if self.is_market_open():
            return 0
        else:
            result = open_time.timestamp() - current_time.timestamp()
            return result

    def get_time_to_close(self):
        """Return the remaining time for the market to close in seconds"""
        session_close = self._session_close_time()
        market_hours = session_close if session_close is not None else self.market_hours(close=True)
        close_time = self.utc_to_local(market_hours)
        current_time = datetime.now().astimezone(tz=_local_tz())
        if self.is_market_open():
            result = close_time.timestamp() - current_time.timestamp()
            return result
        else:
            return 0

    def sleep(self, sleeptime):
        """The broker custom method for sleeping.
        Needs to be overloaded depending whether strategy is
        running live or in backtesting mode"""
        time.sleep(sleeptime)

    def _sleep_unless_stopped(self, sleeptime, strategy=None):
        """Sleep up to ``sleeptime`` seconds, returning early once the strategy is stopped.

        The market-hours waits can last a full trading day (or a weekend). Waiting on the
        strategy executor's ``stop_event`` instead of a bare sleep lets a stop request take
        effect at once. Without an executor (direct callers), this is ``self.sleep``.
        """
        stop_event = getattr(getattr(strategy, "_executor", None), "stop_event", None)
        if stop_event is None:
            self.sleep(sleeptime)
        else:
            stop_event.wait(sleeptime)

    def _await_market_to_open(self, timedelta=None, strategy=None):
        """Executes infinite loop until market opens"""
        isOpen = self.is_market_open()
        if not isOpen:
            time_to_open = self.get_time_to_open()
            if timedelta is not None:
                time_to_open -= 60 * timedelta

            sleeptime = max(0, time_to_open)
            self.logger.info("Sleeping until the market opens")
            self._sleep_unless_stopped(sleeptime, strategy)

    def _await_market_to_close(self, timedelta=None, strategy=None):
        """Sleep until market closes"""
        isOpen = self.is_market_open()
        if isOpen:
            time_to_close = self.get_time_to_close()
            if timedelta is not None:
                time_to_close -= 60 * timedelta

            sleeptime = max(0, time_to_close)
            self.logger.info("Sleeping until the market closes")
            self._sleep_unless_stopped(sleeptime, strategy)

    # =========Positions functions==================
    @staticmethod
    def _same_position(left, right):
        if left is None or right is None:
            return False
        # A missing side or id is unknown, not a different leg: a position tracked
        # before its broker reported a side (an earlier fill or snapshot) must be
        # updated in place, keeping its strategy owner, rather than replaced.
        if left.asset != right.asset:
            return False
        left_side, right_side = getattr(left, "position_side", None), getattr(right, "position_side", None)
        if left_side is not None and right_side is not None and left_side != right_side:
            return False
        left_id, right_id = getattr(left, "position_id", None), getattr(right, "position_id", None)
        return left_id is None or right_id is None or left_id == right_id

    def _position_for_order(self, order):
        selectors = {key: getattr(order, key, None) for key in ("position_side", "position_id")
                     if getattr(order, key, None) is not None}
        asset = getattr(order, "asset", None)
        raw_type = str(getattr(asset, "asset_type", "") or "").strip().lower()
        if "." in raw_type:
            raw_type = raw_type.split(".")[-1]
        if raw_type in {"future", "cont_future"}:
            filled_positions = getattr(self, "_filled_positions", None)
            if filled_positions is None:
                return self.get_tracked_position(order.strategy, order.asset, **selectors)
            strategy_name = self._strategy_name_from_input(order.strategy)
            pos_side = str(selectors["position_side"]).lower() if "position_side" in selectors else None
            pos_id = selectors.get("position_id")
            default_exch = getattr(getattr(self, "data_source", None), "exchange", None)

            def _raw_q(q_val):
                if q_val is None:
                    return None
                if isinstance(q_val, str):
                    return q_val.strip().upper() or None
                return str(getattr(q_val, "symbol", "") or "").strip().upper() or None

            def _raw_e(e_val):
                if e_val is None:
                    return None
                return str(e_val or "").strip().upper() or None

            def _norm_q(q_val) -> str:
                return _raw_q(q_val) or "USD"

            def _norm_e(e_val) -> str:
                raw_e = e_val if e_val is not None else default_exch
                return str(raw_e or "").strip().upper() or "AUTO"

            base_matches = [
                position
                for position in filled_positions
                if position.asset == asset
                and (strategy_name is None or position.strategy == strategy_name)
                and (pos_side is None or getattr(position, "position_side", None) == pos_side)
                and (pos_id is None or getattr(position, "position_id", None) == pos_id)
            ]
            order_q = _norm_q(getattr(order, "quote", None))
            order_e = _norm_e(getattr(order, "exchange", None))
            matches = [
                position
                for position in base_matches
                if _norm_q(getattr(position, "quote", None)) == order_q
                and _norm_e(getattr(position, "exchange", None)) == order_e
            ]
            if not matches and not getattr(self, "IS_BACKTESTING_BROKER", False):
                # Live brokers (e.g. InteractiveBrokers._parse_broker_position) often track
                # futures positions without quote/exchange metadata. Fall back to matching when
                # either side omits quote or exchange so closing orders update the tracked
                # position instead of splitting into a phantom opposite leg.
                ord_rq = _raw_q(getattr(order, "quote", None))
                ord_re = _raw_e(getattr(order, "exchange", None))
                compat = [
                    position
                    for position in base_matches
                    if (
                        (pos_rq := _raw_q(getattr(position, "quote", None))) is None
                        or ord_rq is None
                        or pos_rq == ord_rq
                    )
                    and (
                        (pos_re := _raw_e(getattr(position, "exchange", None))) is None
                        or ord_re is None
                        or pos_re == ord_re
                    )
                ]
                if compat:
                    matches = compat
            if len(matches) > 1:
                raise ValueError(f"Multiple positions for {asset}; select position_side or position_id, or use get_positions()")
            return matches[0] if matches else None
        return self.get_tracked_position(order.strategy, order.asset, **selectors)

    def get_tracked_position(self, strategy, asset, position_side=None, position_id=None):
        """Return an exact position; select a side when an asset has two hedge legs."""
        strategy_name = self._strategy_name_from_input(strategy)
        position_side = str(position_side).lower() if position_side is not None else None
        cache_key = (getattr(self._filled_positions, "revision", 0), strategy_name, asset, position_side, position_id)
        if cache_key in self._tracked_position_cache:
            return self._tracked_position_cache[cache_key]
        matches = [position for position in self._filled_positions
                   if position.asset == asset and (strategy_name is None or position.strategy == strategy_name)
                   and (position_side is None or getattr(position, "position_side", None) == position_side)
                   and (position_id is None or getattr(position, "position_id", None) == position_id)]
        if len(matches) > 1:
            raise ValueError(f"Multiple positions for {asset}; select position_side or position_id, or use get_positions()")
        position = matches[0] if matches else None
        self._cache_result(self._tracked_position_cache, cache_key, position)
        return position

    def get_tracked_positions(self, strategy=None):
        """get all tracked positions for a given strategy"""
        strategy_name = self._strategy_name_from_input(strategy)
        cache_key = (getattr(self._filled_positions, "revision", 0), strategy_name)
        cached = self._tracked_positions_cache.get(cache_key)
        if cached is not None or cache_key in self._tracked_positions_cache:
            return list(cached)

        result = [position for position in self._filled_positions if strategy_name is None or position.strategy == strategy_name]
        self._cache_result(self._tracked_positions_cache, cache_key, result)
        return list(result)

    # =========Orders and assets functions=================

    def _lookup_order_in_bucket(self, bucket, key: str):
        """O(1) order lookup by stringified identifier across SafeOrderDict and SafeList buckets.

        SafeOrderDict already maintains an identifier-keyed dict. For SafeList buckets (such as
        `_filled_orders`, which can accumulate 16,000+ orders in intraday backtests), maintain
        an incremental dict index that indexes only newly appended tail elements when no removal
        occurred, falling back to a full rebuild on remove/trim.
        """
        fast_get = getattr(bucket, "get_by_identifier", None)
        if fast_get is not None:
            return fast_get(key)

        caches = getattr(self, "_order_bucket_id_indexes", None)
        if caches is None:
            caches = {}
            self._order_bucket_id_indexes = caches

        bucket_id = id(bucket)
        items = bucket.get_list()
        rev = getattr(bucket, "revision", None)
        n = len(items)
        is_backtesting = bool(getattr(self, "IS_BACKTESTING_BROKER", False))
        entry = caches.get(bucket_id)
        if entry is not None:
            idx_map, prev_rev, prev_len = entry
            if prev_rev == rev and prev_len == n:
                found = idx_map.get(key)
                if found is not None:
                    oid = getattr(found, "identifier", None)
                    if is_backtesting or (oid is not None and (oid if isinstance(oid, str) else str(oid)) == key):
                        return found
                elif is_backtesting:
                    return None
                # Live broker miss or in-place identifier mutation (e.g. Alpaca _modify_order):
                # rebuild the small live bucket index before concluding the order is absent.
            # Append-only growth: revision increased by exactly the number of appended items
            elif rev is not None and prev_rev is not None and n > prev_len and (rev - prev_rev) == (n - prev_len):
                for order in items[prev_len:]:
                    oid = getattr(order, "identifier", None)
                    if oid is not None:
                        s = oid if isinstance(oid, str) else str(oid)
                        if s not in idx_map:
                            idx_map[s] = order
                caches[bucket_id] = (idx_map, rev, n)
                found = idx_map.get(key)
                if found is not None:
                    oid = getattr(found, "identifier", None)
                    if is_backtesting or (oid is not None and (oid if isinstance(oid, str) else str(oid)) == key):
                        return found
                elif is_backtesting:
                    return None

        idx_map = {}
        for order in items:
            oid = getattr(order, "identifier", None)
            if oid is not None:
                s = oid if isinstance(oid, str) else str(oid)
                if s not in idx_map:
                    idx_map[s] = order
        caches[bucket_id] = (idx_map, rev, n)
        return idx_map.get(key)

    def get_tracked_order(self, identifier, use_placeholders=False):
        """get a tracked order given an identifier"""
        if identifier is None:
            return None
        key = identifier if isinstance(identifier, str) else str(identifier)
        with self._lock:
            for bucket in (
                self._unprocessed_orders,
                self._new_orders,
                self._partially_filled_orders,
                self._filled_orders,
                self._error_orders,
                self._canceled_orders,
                self._placeholder_orders,
            ):
                found = self._lookup_order_in_bucket(bucket, key)
                if found is not None:
                    return found
        return None

    def _sync_bucket_filter_index(self, bucket):
        """Incrementally maintain per-strategy and per-(strategy, asset) queues for one order bucket.

        In high-trade-count backtests (16,000+ fills), ``_filled_orders`` receives monotonic
        appends and periodic ``trim_to_last`` front-trims. Tracking ``trimmed_count`` and
        ``non_fifo_revision`` lets us pop only trimmed entries from the front and append only
        newly added entries to the back in O(delta) time, avoiding O(N^2) rebuilds. Any non-FIFO
        mutation (remove/replace) triggers a single clean rebuild for that bucket.
        """
        indexes = self.__dict__.get("_bucket_filter_indexes")
        if indexes is None:
            indexes = {}
            self.__dict__["_bucket_filter_indexes"] = indexes
        bucket_id = id(bucket)
        items = bucket.get_list()
        cur_len = len(items)
        cur_rev = getattr(bucket, "revision", None)
        cur_trimmed = getattr(bucket, "trimmed_count", None)
        cur_non_fifo = getattr(bucket, "non_fifo_revision", None)
        cur_total_seq = (cur_trimmed + cur_len) if cur_trimmed is not None else None
        state = indexes.get(bucket_id)
        if state is not None and state[0] is bucket:
            prev_rev, prev_trimmed, prev_non_fifo, prev_total_seq, by_strat, by_asset, by_strat_asset = state[1:]
            if cur_rev is not None and prev_rev == cur_rev and prev_total_seq == cur_total_seq:
                return by_strat, by_asset, by_strat_asset
            if (
                cur_trimmed is not None
                and prev_trimmed is not None
                and cur_non_fifo is not None
                and cur_non_fifo == prev_non_fifo
                and cur_trimmed >= prev_trimmed
                and cur_total_seq >= prev_total_seq
            ):
                if cur_trimmed > prev_trimmed:
                    for mapping in (by_strat, by_asset, by_strat_asset):
                        empty_keys = []
                        for k, (seqs, orders) in mapping.items():
                            while seqs and seqs[0] < cur_trimmed:
                                seqs.popleft()
                                orders.popleft()
                            if not seqs:
                                empty_keys.append(k)
                        for k in empty_keys:
                            del mapping[k]
                appended = cur_total_seq - prev_total_seq
                if appended > 0:
                    start_idx = max(0, cur_len - appended)
                    seq = cur_trimmed + start_idx
                    for order in items[start_idx:]:
                        s_name = order.strategy
                        a_obj = order.asset
                        entry = by_strat.get(s_name)
                        if entry is None:
                            entry = (deque(), deque())
                            by_strat[s_name] = entry
                        entry[0].append(seq)
                        entry[1].append(order)

                        entry = by_asset.get(a_obj)
                        if entry is None:
                            entry = (deque(), deque())
                            by_asset[a_obj] = entry
                        entry[0].append(seq)
                        entry[1].append(order)

                        sa_key = (s_name, a_obj)
                        entry = by_strat_asset.get(sa_key)
                        if entry is None:
                            entry = (deque(), deque())
                            by_strat_asset[sa_key] = entry
                        entry[0].append(seq)
                        entry[1].append(order)
                        seq += 1
                indexes[bucket_id] = (
                    bucket,
                    cur_rev,
                    cur_trimmed,
                    cur_non_fifo,
                    cur_total_seq,
                    by_strat,
                    by_asset,
                    by_strat_asset,
                )
                return by_strat, by_asset, by_strat_asset

        by_strat = {}
        by_asset = {}
        by_strat_asset = {}
        base_seq = cur_trimmed if cur_trimmed is not None else 0
        for offset, order in enumerate(items):
            seq = base_seq + offset
            s_name = order.strategy
            a_obj = order.asset
            entry = by_strat.get(s_name)
            if entry is None:
                entry = (deque(), deque())
                by_strat[s_name] = entry
            entry[0].append(seq)
            entry[1].append(order)

            entry = by_asset.get(a_obj)
            if entry is None:
                entry = (deque(), deque())
                by_asset[a_obj] = entry
            entry[0].append(seq)
            entry[1].append(order)

            sa_key = (s_name, a_obj)
            entry = by_strat_asset.get(sa_key)
            if entry is None:
                entry = (deque(), deque())
                by_strat_asset[sa_key] = entry
            entry[0].append(seq)
            entry[1].append(order)
        indexes[bucket_id] = (
            bucket,
            cur_rev,
            cur_trimmed,
            cur_non_fifo,
            cur_total_seq,
            by_strat,
            by_asset,
            by_strat_asset,
        )
        return by_strat, by_asset, by_strat_asset

    def get_tracked_orders(self, strategy=None, asset=None) -> list[Order]:
        """get all tracked orders for a given strategy"""
        strategy_name = self._strategy_name_from_input(strategy)
        if strategy_name is None and asset is None:
            return list(self._tracked_orders)

        with self._lock:
            cache_key = (
                getattr(self._unprocessed_orders, "revision", 0),
                getattr(self._new_orders, "revision", 0),
                getattr(self._partially_filled_orders, "revision", 0),
                getattr(self._filled_orders, "revision", 0),
                getattr(self._error_orders, "revision", 0),
                getattr(self._canceled_orders, "revision", 0),
                getattr(self._placeholder_orders, "revision", 0),
            )
            filter_key = (cache_key, strategy_name, asset)
            cached = self._tracked_orders_filter_cache.get(filter_key)
            if cached is not None or filter_key in self._tracked_orders_filter_cache:
                return list(cached)

            result: list[Order] = []
            for bucket in (
                self._unprocessed_orders,
                self._new_orders,
                self._partially_filled_orders,
                self._filled_orders,
                self._error_orders,
                self._canceled_orders,
                self._placeholder_orders,
            ):
                items = bucket.get_list()
                if not items:
                    continue
                if len(items) >= 32:
                    by_strat, by_asset, by_strat_asset = self._sync_bucket_filter_index(bucket)
                    if strategy_name is not None and asset is not None:
                        matched = by_strat_asset.get((strategy_name, asset))
                    elif strategy_name is not None:
                        matched = by_strat.get(strategy_name)
                    else:
                        matched = by_asset.get(asset)
                    if matched:
                        result.extend(matched[1])
                else:
                    for order in items:
                        if (strategy_name is None or order.strategy == strategy_name) and (
                            asset is None or order.asset == asset
                        ):
                            result.append(order)

            self._cache_result(self._tracked_orders_filter_cache, filter_key, result)
            return list(result)

    @staticmethod
    def _checkpoint_bool(value: object, *, default: bool = False) -> bool:
        if value is None:
            return default
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in ("1", "true", "yes", "on"):
                return True
            if lowered in ("0", "false", "no", "off"):
                return False
            return default
        return bool(value)

    @staticmethod
    def _checkpoint_identity_fingerprint(namespace: str, *parts: object) -> str | None:
        """Return a deterministic, non-secret keyed digest for checkpoint account scoping.

        Used by broker adapters whose API does not expose an explicit account number or
        account ID so raw key material is never persisted into order checkpoint JSON.
        """
        import hashlib
        import hmac

        cleaned = [str(part).strip() for part in parts if part is not None and str(part).strip()]
        if not cleaned:
            return None
        payload = "\x1f".join([str(namespace).strip().lower(), *cleaned]).encode("utf-8")
        return hmac.new(b"lumibot-order-checkpoint-account-identity-v1", payload, hashlib.sha256).hexdigest()[:32]

    def _order_checkpoint_account_identity(self):
        return getattr(self, "account_number", None)

    def export_order_state(self, strategy=None):
        """Checkpoint locally tracked identities, not broad account history.

        Keep this with the same strategy instance's private restart state.
        Bind order_ownership_id to a stable instance value for automatic recovery;
        matching a strategy display name is never recovery authority.
        """
        def has_active_order(order, seen=None):
            if order is None:
                return False
            if seen is None:
                seen = set()
            order_id = id(order)
            if order_id in seen:
                return False
            seen.add(order_id)
            status_text = str(getattr(order, "status", "") or "").lower()
            if status_text != "rejected" and order.is_active():
                return True
            return any(has_active_order(child, seen) for child in (getattr(order, "child_orders", None) or ()))

        def serialize(order):
            row = order.to_dict()
            row.pop("raw_broker_payload", None)
            row["child_orders"] = [serialize(child) for child in order.child_orders]
            fills = list(order.transactions)
            quantity = sum((Decimal(str(t.quantity)) for t in fills), Decimal(0))
            row["filled_quantity"] = str(quantity)
            if quantity:
                row["avg_fill_price"] = float(sum(
                    (Decimal(str(t.quantity)) * Decimal(str(t.price)) for t in fills), Decimal(0)
                ) / quantity)
            return row

        # Only persist active orders and parent orders that still have at least one
        # active child order (e.g., filled bracket entry with live OCO exit legs).
        # Terminal canceled/error/rejected/expired/filled orders with no active
        # children are excluded so restart state stays bounded over long sessions.
        orders = [serialize(order) for order in self.get_tracked_orders(strategy)
                  if has_active_order(order)]
        return {"broker": self.name, "account": self._order_checkpoint_account_identity(),
                "owner": getattr(self, "order_ownership_id", None), "orders": orders}

    def restore_order_state(self, state, strategy=None):
        """Restore this instance's saved orders before observing the account.

        This is a deliberate recovery operation. Never feed it an account order
        list. Historical executions seed the ledger without another callback or
        cash debit; later broker observations deliver only new executions.
        """
        if not isinstance(state, dict) or state.get("broker") != self.name:
            raise ValueError("Order checkpoint belongs to a different broker")
        if state.get("account") != self._order_checkpoint_account_identity():
            raise ValueError("Order checkpoint belongs to a different account")
        if state.get("owner") != getattr(self, "order_ownership_id", None):
            raise ValueError("Order checkpoint belongs to a different instance")
        strategy_name = self._strategy_name_from_input(strategy)
        orders = list(self._iter_executable_order_tree([Order.from_dict(row) for row in state.get("orders", [])]))
        # Bracket/OCO stop and target are saved by identifier; relink them so a
        # restarted bot still treats them as one cancel-the-other pair.
        Order._relink_dependent_orders(orders)
        if any(strategy_name and order.strategy != strategy_name for order in orders):
            raise ValueError("Order checkpoint belongs to a different strategy")
        for order in orders:
            if self.get_tracked_order(order.identifier, use_placeholders=True) is None:
                order._local_order_ownership = True
                self._process_broker_synced_order(order)

    def get_active_tracked_orders(self, strategy=None, asset=None) -> list[Order]:
        """Return only active (open) tracked orders for a strategy/asset.

        This is intentionally faster than `get_tracked_orders()` because it only scans
        the internal lists that can contain active orders (unprocessed/new/partially-filled
        plus placeholders), avoiding the much larger filled/canceled/error histories.
        """
        strategy_name = self._strategy_name_from_input(strategy)
        with self._lock:
            active_cache_key = (
                getattr(self._unprocessed_orders, "revision", 0),
                getattr(self._new_orders, "revision", 0),
                getattr(self._partially_filled_orders, "revision", 0),
                getattr(self._placeholder_orders, "revision", 0),
                strategy_name,
                asset,
            )
            cached = self._active_tracked_orders_filter_cache.get(active_cache_key)
            if cached is not None or active_cache_key in self._active_tracked_orders_filter_cache:
                return list(cached)

            result: list[Order] = []
            for bucket in (
                self._unprocessed_orders,
                self._new_orders,
                self._partially_filled_orders,
                self._placeholder_orders,
            ):
                for order in bucket.get_list():
                    if not order.is_active():
                        continue
                    if strategy_name is not None and order.strategy != strategy_name:
                        continue
                    if asset is not None and order.asset != asset:
                        continue
                    result.append(order)
            self._cache_result(self._active_tracked_orders_filter_cache, active_cache_key, result)
            return list(result)

    def get_all_orders(self) -> list[Order]:
        """get all tracked and completed orders"""
        return list(self._tracked_orders)

    def get_order(self, identifier) -> Order:
        """get a tracked order given an identifier"""
        for order in self.get_all_orders():
            if self.identifiers_equal(order.identifier, identifier):
                return order
        return None

    def get_tracked_assets(self, strategy):
        """Get the list of assets for positions
        and open orders for a given strategy"""
        orders = self.get_tracked_orders(strategy)
        positions = self.get_tracked_positions(strategy)
        result = [o.asset for o in orders] + [p.asset for p in positions]
        return list(set(result))

    def get_asset_potential_total(self, strategy, asset):
        """given a strategy and a asset, check the ongoing
        position and the tracked order and returns the total
        number of shares provided all orders went through"""
        strategy_name = self._strategy_name_from_input(strategy)
        cache_key = (
            getattr(self._filled_positions, "revision", 0),
            getattr(self._unprocessed_orders, "revision", 0),
            getattr(self._new_orders, "revision", 0),
            getattr(self._partially_filled_orders, "revision", 0),
            getattr(self._placeholder_orders, "revision", 0),
            strategy_name,
            asset,
        )
        cached = self._asset_potential_total_cache.get(cache_key)
        if cached is not None or cache_key in self._asset_potential_total_cache:
            return cached

        quantity = 0
        position = self.get_tracked_position(strategy_name, asset)
        if position is not None:
            quantity = position.quantity

        # Only active orders can contribute to future quantity. Filled/canceled/error orders
        # are already reflected elsewhere and never count toward the potential total.
        orders = self.get_active_tracked_orders(strategy_name, asset)

        # Add the quantity of the order to the total
        for order in orders:
            # Check if the order status is new (only new orders are considered because they are not filled yet
            # and the quantity does not include what will be filled)
            if order.status == Order.OrderStatus.NEW:
                # If the order is not filled, add the quantity of the order to the total
                quantity += float(order.get_increment())

        if type(quantity) == Decimal:
            if quantity.as_tuple().exponent > -4:
                quantity = float(quantity)  # has less than 5 decimal places, use float

        self._cache_result(self._asset_potential_total_cache, cache_key, quantity)
        return quantity

    def _parse_broker_orders(self, broker_orders, strategy_name, strategy_object=None):
        """parse a list of broker orders into a list of order objects"""
        result = []
        if broker_orders is not None:
            for broker_order in broker_orders:
                order = self._parse_broker_order(broker_order, strategy_name, strategy_object=strategy_object)
                # skip if parsing returned None
                if order is None:
                    continue

                # this seems very broker specific by assuming "leg" is how they package multileg orders
                # it should be removed if the broker specific _parse_broker_order() function handles multileg orders
                # Check if it is a multileg order and Parse the legs
                if isinstance(broker_order, dict) and "leg" in broker_order and isinstance(broker_order["leg"], list):
                    parsed_legs = []
                    for leg in broker_order["leg"]:
                        order_leg = self._parse_broker_order(leg, strategy_name, strategy_object=strategy_object)
                        if order_leg is not None:  # Additional None check for legs
                            order_leg.parent_identifier = order.identifier
                            parsed_legs.append(order_leg)

                    # Add the legs to the parent order
                    order.child_orders = parsed_legs

                # Add the parent order to the result
                result.append(order)

        else:
            self.logger.warning("No orders found in broker._parse_broker_orders: the broker_orders object is None")

        return result

    def _pull_order(self, identifier, strategy_name):
        """pull and parse a broker order by id"""
        response = self._pull_broker_order(identifier)
        if response:
            order = self._parse_broker_order(response, strategy_name)
            return order
        return None

    def _pull_all_orders(self, strategy_name, strategy_object) -> list[Order]:
        """Get a list of order objects representing the open
        orders"""
        response = self._pull_broker_all_orders()
        result = self._parse_broker_orders(response, strategy_name, strategy_object=strategy_object)
        return result

    def modify_order(self, order, stop_price: Union[float, None] = None, limit_price: Union[float, None] = None, *, quantity=None):
        """Modify an order. Quantity, when supported, is the new total including fills."""
        if not getattr(self, "IS_BACKTESTING_BROKER", False):
            Broker._before_order_action(self, getattr(order, "strategy", None))
        changes = {"stop_price": stop_price, "limit_price": limit_price}
        # Preserve older adapters' price-only signatures for compatible callers.
        if quantity is not None:
            changes["quantity"] = quantity
        return self._modify_order(order, **changes)

    # Broker-declared order capabilities. Keys: market, limit, stop, stop_limit,
    # trailing_stop, bracket, oto, oco, trailing_leg, stop_limit_leg. Values: ORDER_NATIVE,
    # ORDER_SIMULATED, ORDER_UNSUPPORTED, or (mode, reason). Optional
    # "advanced_entry_types" limits the entry type of bracket/OTO orders.
    # ORDER_SUPPORT_BY_ASSET maps an asset type to overrides of the same keys.
    # None means undeclared: supports_order answers "unknown" and nothing is refused.
    ORDER_SUPPORT = None
    ORDER_SUPPORT_BY_ASSET = None

    def _declared_order_support(self, feature, asset_type=None):
        """Return (mode, reason or None) for one feature from this broker's declaration."""
        declaration = dict(self.ORDER_SUPPORT or {})
        overrides = (self.ORDER_SUPPORT_BY_ASSET or {}).get(str(asset_type).lower()) if asset_type else None
        if overrides:
            declaration.update(overrides)
        value = declaration.get(feature, ORDER_UNKNOWN)
        if isinstance(value, tuple):
            return value[0], value[1]
        return value, None

    @classmethod
    def _build_capabilities_from_declaration(
        cls,
        declaration: dict,
        *,
        execution_mode: str,
        atomic_multileg_default: bool,
    ) -> dict:
        name = cls.__name__
        single_trade_mode = execution_mode == "single_trade"

        def _unpack(feature: str) -> tuple[str, str | None]:
            value = declaration.get(feature, ORDER_UNKNOWN)
            if isinstance(value, tuple):
                return value[0], value[1]
            return value, None

        def _supported_in_mode(status: str) -> bool:
            if single_trade_mode:
                return status == ORDER_NATIVE
            return status in (ORDER_NATIVE, ORDER_SIMULATED)

        def _feature_entry(feature: str, status: str, reason: str | None = None) -> dict:
            entry = {
                "status": status,
                "supportedInMode": _supported_in_mode(status),
            }
            if reason is None and status in (ORDER_UNSUPPORTED, ORDER_SIMULATED):
                label = _ORDER_SUPPORT_LABELS.get(feature, feature)
                if status == ORDER_SIMULATED:
                    reason = (
                        f"LumiBot simulates {label} on {name}; they only work while the strategy is running."
                    )
                else:
                    reason = f"{label[0].upper() + label[1:]} are not supported by {name}."
            if reason:
                entry["reason"] = reason
            return entry

        features: dict[str, dict] = {}
        for order_type in _CAPABILITY_BASE_ORDER_TYPES:
            status, reason = _unpack(order_type)
            features[order_type] = _feature_entry(order_type, status, reason)

        # Smart limit rides on limit orders and is always simulated while the strategy runs.
        limit_status = features["limit"]["status"]
        if limit_status in (ORDER_NATIVE, ORDER_SIMULATED):
            features["smart_limit"] = _feature_entry("smart_limit", ORDER_SIMULATED, _SMART_LIMIT_SIMULATED_REASON)
        elif limit_status == ORDER_UNSUPPORTED:
            features["smart_limit"] = _feature_entry(
                "smart_limit",
                ORDER_UNSUPPORTED,
                features["limit"].get("reason"),
            )
        else:
            features["smart_limit"] = _feature_entry("smart_limit", ORDER_UNKNOWN)

        # Simple order class is supported whenever at least one base order type is supported.
        base_statuses = [features[ot]["status"] for ot in _CAPABILITY_BASE_ORDER_TYPES]
        if ORDER_NATIVE in base_statuses:
            features["simple"] = _feature_entry("simple", ORDER_NATIVE)
        elif ORDER_SIMULATED in base_statuses:
            features["simple"] = _feature_entry("simple", ORDER_SIMULATED)
        elif all(st == ORDER_UNSUPPORTED for st in base_statuses):
            features["simple"] = _feature_entry("simple", ORDER_UNSUPPORTED)
        else:
            features["simple"] = _feature_entry("simple", ORDER_UNKNOWN)

        for compound in _CAPABILITY_COMPOUND_CLASSES:
            status, reason = _unpack(compound)
            features[compound] = _feature_entry(compound, status, reason)

        if "multileg" in declaration:
            ml_status, ml_reason = _unpack("multileg")
            features["multileg"] = _feature_entry("multileg", ml_status, ml_reason)
        elif atomic_multileg_default:
            features["multileg"] = _feature_entry("multileg", ORDER_NATIVE)
        else:
            features["multileg"] = _feature_entry(
                "multileg",
                ORDER_UNSUPPORTED,
                f"{name} does not support atomic multi-leg order submission.",
            )

        if "multileg_bracket" in declaration:
            mlb_status, mlb_reason = _unpack("multileg_bracket")
            features["multileg_bracket"] = _feature_entry("multileg_bracket", mlb_status, mlb_reason)
        else:
            features["multileg_bracket"] = _feature_entry(
                "multileg_bracket",
                ORDER_UNSUPPORTED,
                f"Multi-leg bracket orders are not supported by {name}.",
            )

        for extra in _CAPABILITY_EXTRA_FEATURES:
            status, reason = _unpack(extra)
            features[extra] = _feature_entry(extra, status, reason)

        order_types = [ot for ot in _CAPABILITY_ORDER_TYPES if features[ot]["supportedInMode"]]
        order_classes = [oc for oc in _CAPABILITY_ORDER_CLASSES if features[oc]["supportedInMode"]]
        result = {
            "orderTypes": order_types,
            "orderClasses": order_classes,
            "atomicMultileg": features["multileg"]["status"] == ORDER_NATIVE,
            "features": features,
        }
        allowed_entry = declaration.get("advanced_entry_types")
        if allowed_entry is not None:
            result["advancedEntryTypes"] = sorted(str(item) for item in allowed_entry)
        return result

    @classmethod
    def order_capabilities(cls, *, execution_mode: str = "strategy") -> dict:
        """Return pure, JSON-serializable order capabilities derived from class declarations.

        Performs zero network calls and zero broker instantiation. In ``"single_trade"``
        mode, only broker-native (``ORDER_NATIVE``) features are reported as supported;
        ``ORDER_SIMULATED`` features are excluded because one-shot trade executors exit
        immediately after submission.
        """
        mode = str(execution_mode or "").strip().lower()
        if mode not in ("strategy", "single_trade"):
            raise ValueError(f"Unsupported execution_mode {execution_mode!r}; expected 'strategy' or 'single_trade'")

        atomic_multileg_default = getattr(cls, "_submit_orders", None) is not getattr(Broker, "_submit_orders", None)
        base_declaration = dict(cls.ORDER_SUPPORT or {})
        base = cls._build_capabilities_from_declaration(
            base_declaration,
            execution_mode=mode,
            atomic_multileg_default=atomic_multileg_default,
        )

        by_asset: dict[str, dict] = {}
        for asset_key, overrides in (cls.ORDER_SUPPORT_BY_ASSET or {}).items():
            if not isinstance(overrides, dict):
                continue
            merged = dict(base_declaration)
            merged.update(overrides)
            by_asset[str(asset_key).lower()] = cls._build_capabilities_from_declaration(
                merged,
                execution_mode=mode,
                atomic_multileg_default=atomic_multileg_default,
            )

        payload = {
            "broker": cls.__name__,
            "executionMode": mode,
            "orderTypes": base["orderTypes"],
            "orderClasses": base["orderClasses"],
            "atomicMultileg": base["atomicMultileg"],
            "features": base["features"],
            "byAsset": by_asset,
        }
        if "advancedEntryTypes" in base:
            payload["advancedEntryTypes"] = base["advancedEntryTypes"]
        return payload

    def supports_order(self, order=None, *, order_type=None, order_class=None, asset_type=None,
                       trailing_leg=None, stop_limit_leg=None) -> OrderSupport:
        """Say whether this broker can place an order, and how.

        Pass an Order, or describe one with ``order_type`` / ``order_class`` /
        ``asset_type`` / ``trailing_leg``. The answer's ``mode`` is ``"native"``
        (the broker holds it, even while your strategy is not running),
        ``"simulated"`` (LumiBot watches price and acts, so it only works while the
        strategy is running), ``"unsupported"`` (submit_order refuses it with this
        reason and sends nothing) or ``"unknown"`` (not declared by this broker).
        """
        name = getattr(self, "name", None) or type(self).__name__
        if order is not None:
            order_type = order.order_type
            order_class = order.order_class
            asset = getattr(order, "asset", None)
            asset_type = getattr(asset, "asset_type", None) if asset is not None else asset_type
            trailing_leg = (
                order.secondary_trail_price is not None
                or order.secondary_trail_percent is not None
                or any(child.order_type == Order.OrderType.TRAIL for child in (order.child_orders or []))
            )
            stop_limit_leg = (
                order.secondary_stop_limit_price is not None
                or any(child.order_type == Order.OrderType.STOP_LIMIT for child in (order.child_orders or []))
            )
        order_type = str(order_type or Order.OrderType.MARKET).lower()
        order_class = str(order_class or Order.OrderClass.SIMPLE).lower()

        if order_type == Order.OrderType.SMART_LIMIT:
            # The broker only ever sees limit orders; LumiBot re-prices them.
            base = self.supports_order(order_type=Order.OrderType.LIMIT, order_class=order_class,
                                       asset_type=asset_type, trailing_leg=trailing_leg,
                                       stop_limit_leg=stop_limit_leg)
            if base.mode in (ORDER_UNSUPPORTED, ORDER_UNKNOWN):
                return base
            return OrderSupport(ORDER_SIMULATED, "LumiBot re-prices smart limit orders only while the strategy "
                                "is running; the last limit price stays at the broker when it stops.")

        features = []
        if order_class != Order.OrderClass.OCO:
            features.append(order_type)
        if order_class not in (Order.OrderClass.SIMPLE, Order.OrderClass.MULTILEG):
            features.append(order_class)
        if trailing_leg and order_class != Order.OrderClass.SIMPLE:
            features.append("trailing_leg")
        if stop_limit_leg and order_class in (Order.OrderClass.BRACKET, Order.OrderClass.OTO):
            features.append("stop_limit_leg")

        results = []
        for feature in features:
            mode, reason = self._declared_order_support(feature, asset_type)
            label = _ORDER_SUPPORT_LABELS.get(feature, feature)
            if reason is None:
                reason = {
                    ORDER_NATIVE: f"{label} are held by {name}.",
                    ORDER_SIMULATED: f"LumiBot simulates {label} on {name}; they only work while the strategy is running.",
                    ORDER_UNSUPPORTED: f"{label[0].upper() + label[1:]} are not supported by {name}.",
                    ORDER_UNKNOWN: f"{name} has not declared whether it supports {label}; LumiBot sends them as asked.",
                }[mode]
            results.append((mode, reason))

        if order_class in (Order.OrderClass.BRACKET, Order.OrderClass.OTO):
            allowed = (self.ORDER_SUPPORT or {}).get("advanced_entry_types")
            if allowed is not None and order_type not in allowed:
                results.append((ORDER_UNSUPPORTED, f"A {order_type} entry on a {order_class} order is not supported "
                                f"by {name}; use a {' or '.join(sorted(allowed))} entry."))

        for wanted in (ORDER_UNSUPPORTED, ORDER_UNKNOWN, ORDER_SIMULATED):
            matching = [reason for mode, reason in results if mode == wanted]
            if matching:
                return OrderSupport(wanted, " ".join(matching))
        return OrderSupport(ORDER_NATIVE, " ".join(reason for _, reason in results) or f"Held by {name}.")

    @staticmethod
    def _mark_local_order_ownership(order) -> None:
        """Mark a locally created/submitted order (and any child legs) as locally owned."""
        if order is None:
            return
        try:
            order._local_order_ownership = True
        except Exception:
            pass
        children = getattr(order, "child_orders", None)
        if isinstance(children, (list, tuple)):
            for child in children:
                if child is not None:
                    Broker._mark_local_order_ownership(child)

    def _refuse_unsupported_order(self, order) -> bool:
        """Mark an order the broker declares unsupported as an error; True if refused."""
        if self.ORDER_SUPPORT is None and type(self).supports_order is Broker.supports_order:
            return False  # undeclared (including the backtester): nothing to check, no hot-path cost
        try:
            support = self.supports_order(order)
        except Exception:  # a broken declaration must never block a supported order
            return False
        if support.mode != ORDER_UNSUPPORTED:
            return False
        error = LumibotBrokerAPIError(support.reason)
        logger.error(f"Order refused, nothing was sent: {support.reason}")
        Broker._mark_local_order_ownership(order)
        order.set_error(error)
        try:
            self._process_trade_event(order, self.ERROR_ORDER, error=error)
        except Exception:
            pass
        return True

    def accepts_cash_amount_order(self, order: Order) -> bool:
        """Whether the venue can size this order in currency instead of asset units."""
        return False

    def submit_order(self, order) -> Order:
        """Conform an order for an asset to broker constraints and submit it.

        An order this broker declares unsupported (see ``supports_order``) is
        refused with a plain error and never sent.
        """
        if order is None:
            raise ValueError("Cannot submit a null order")
        Broker._mark_local_order_ownership(order)
        if self._refuse_unsupported_order(order):
            return order
        self.resolve_option_order_intent(order)
        self._conform_order(order)
        if getattr(self, "IS_BACKTESTING_BROKER", False):
            return self._submit_order(order)
        Broker._before_order_action(self, getattr(order, "strategy", None))
        recorder = self._speed_summary()
        started = recorder.order_submitting()
        try:
            order._submit_cleanly_refused = False
        except Exception:
            pass
        import datetime as _datetime

        submitted_at = _datetime.datetime.now(_datetime.timezone.utc)
        try:
            result = self._submit_order(order)
        except BaseException:
            Broker._note_unresolved_submit(self, order, submitted_at,
                                           _datetime.datetime.now(_datetime.timezone.utc))
            raise
        if getattr(result, "identifier", None) is None and not getattr(order, "_submit_cleanly_refused", False):
            Broker._note_unresolved_submit(self, order, submitted_at,
                                           _datetime.datetime.now(_datetime.timezone.utc))
        recorder.order_submitted(getattr(result if result is not None else order, "identifier", None), started)
        return result

    def resolve_option_order_intent(
        self,
        order: Order,
        additional_active_orders: list[Order] | None = None,
    ) -> Order:
        """Resolve a single-leg option order to an explicit open/close side.

        Explicit ``*_to_open``/``*_to_close`` sides are preserved. Generic
        ``buy``/``sell`` sides remain supported for backwards compatibility,
        but are resolved here once using the tracked position and active orders.
        An order that would over-close or duplicate a fully reserved close is
        rejected instead of silently crossing through zero into a new position.
        """
        if getattr(getattr(order, "asset", None), "asset_type", None) != "option":
            return order

        side = Order.OrderSide(order.side)
        explicit_sides = {
            Order.OrderSide.BUY_TO_OPEN,
            Order.OrderSide.BUY_TO_CLOSE,
            Order.OrderSide.SELL_TO_OPEN,
            Order.OrderSide.SELL_TO_CLOSE,
        }
        if side not in explicit_sides and side not in {
            Order.OrderSide.BUY,
            Order.OrderSide.SELL,
        }:
            raise ValueError(f"Unsupported option order side: {side}")

        position = self._position_for_order(order)
        position_quantity = float(position.quantity) if position is not None else 0.0
        close_side = None
        open_side = None
        if position_quantity > 0:
            close_side = Order.OrderSide.SELL_TO_CLOSE
            open_side = Order.OrderSide.BUY_TO_OPEN
        elif position_quantity < 0:
            close_side = Order.OrderSide.BUY_TO_CLOSE
            open_side = Order.OrderSide.SELL_TO_OPEN

        if side in {Order.OrderSide.BUY, Order.OrderSide.SELL}:
            if position_quantity == 0:
                order.side = (
                    Order.OrderSide.BUY_TO_OPEN
                    if side == Order.OrderSide.BUY
                    else Order.OrderSide.SELL_TO_OPEN
                )
                return order

            generic_closes_position = (
                position_quantity > 0 and side == Order.OrderSide.SELL
            ) or (
                position_quantity < 0 and side == Order.OrderSide.BUY
            )
            order.side = close_side if generic_closes_position else open_side

        if order.side != close_side:
            return order

        reserved_quantity = 0.0
        oco_group_reserved: dict[Any, float] = {}
        active_orders = self.get_active_tracked_orders(order.strategy, order.asset)
        if additional_active_orders:
            active_orders.extend(
                candidate
                for candidate in additional_active_orders
                if candidate.strategy == order.strategy and candidate.asset == order.asset
            )
        for active_order in active_orders:
            try:
                active_side = Order.OrderSide(active_order.side)
            except (TypeError, ValueError):
                continue
            active_is_close = active_side == close_side
            if not active_is_close:
                active_is_close = (
                    position_quantity > 0 and active_side == Order.OrderSide.SELL
                ) or (
                    position_quantity < 0 and active_side == Order.OrderSide.BUY
                )
            if not active_is_close:
                continue

            filled_quantity = sum(
                float(transaction.quantity)
                for transaction in getattr(active_order, "transactions", [])
            )
            rem_qty = max(0.0, float(active_order.quantity) - filled_quantity)
            # Mutually exclusive OCO / bracket exit legs (linked via dependent_order or shared
            # parent_identifier with oco/bracket class) can only fill one leg, so reserve max(leg)
            # per mutually exclusive group rather than double-counting both legs.
            dep = getattr(active_order, "dependent_order", None)
            parent_id = getattr(active_order, "parent_identifier", None)
            order_cls = str(getattr(active_order, "order_class", "") or "").lower()
            if dep is not None and getattr(dep, "dependent_order", None) is active_order:
                key = ("dep", min(id(active_order), id(dep)), max(id(active_order), id(dep)))
                oco_group_reserved[key] = max(oco_group_reserved.get(key, 0.0), rem_qty)
            elif parent_id and order_cls in {"oco", "bracket"}:
                key = ("parent", str(parent_id))
                oco_group_reserved[key] = max(oco_group_reserved.get(key, 0.0), rem_qty)
            else:
                reserved_quantity += rem_qty

        reserved_quantity += sum(oco_group_reserved.values())

        remaining_closable = max(0.0, abs(position_quantity) - reserved_quantity)
        requested_quantity = float(order.quantity)
        if requested_quantity > remaining_closable + 1e-9:
            raise ValueError(
                f"Option close quantity {requested_quantity:g} exceeds remaining closable quantity "
                f"{remaining_closable:g} after active close orders"
            )
        return order

    def _conform_order(self, order):
        """Conform an order to broker constraints. Derived brokers should implement this method."""
        pass

    def submit_orders(self, orders, **kwargs) -> Union[Order, list[Order]]:
        """Submit orders"""
        if not getattr(self, "IS_BACKTESTING_BROKER", False):
            first = next((o for o in orders if o is not None), None)
            Broker._before_order_action(self, getattr(first, "strategy", None))
        resolved_orders = []
        for order in orders:
            if order is None:
                raise ValueError("Cannot submit a null order")
            Broker._mark_local_order_ownership(order)
        if not kwargs.get('is_multileg'):
            # Independent orders: refuse only the ones this broker cannot hold.
            refused = [order for order in orders if self._refuse_unsupported_order(order)]
            orders = [order for order in orders if all(order is not other for other in refused)]
            if not orders:
                return refused
        for order in orders:
            self.resolve_option_order_intent(order, additional_active_orders=resolved_orders)
            resolved_orders.append(order)
        if hasattr(self, '_submit_orders'):
            result = self._submit_orders(orders, **kwargs)
            if isinstance(result, (list, tuple)):
                for item in result:
                    Broker._mark_local_order_ownership(item)
            elif result is not None:
                Broker._mark_local_order_ownership(result)
            return result
        else:
            # Atomic packages must never degrade into independent leg submissions.
            # A partial fill would change the intended risk and can leave an orphan leg.
            if kwargs.get('is_multileg'):
                raise NotImplementedError(
                    f"{self.name} does not support atomic multi-leg order submission; "
                    "no legs were submitted"
                )

            from concurrent.futures import ThreadPoolExecutor, as_completed

            with ThreadPoolExecutor(
                max_workers=self.max_workers,
                thread_name_prefix=f"{self.name}_submitting_orders",
            ) as executor:
                tasks = []
                for order in orders:
                    tasks.append(executor.submit(self._submit_order, order))

                result = []
                for task in as_completed(tasks):
                    result.append(task.result())
                return result

    def wait_for_order_registration(self, order):
        """Wait for the order to be registered by the broker"""
        if not self.IS_BACKTESTING_BROKER:
            order.wait_to_be_registered()

    def wait_for_order_execution(self, order):
        """Wait for the order to execute/be canceled"""
        if not self.IS_BACKTESTING_BROKER:
            order.wait_to_be_closed()

    def wait_for_orders_registration(self, orders):
        """Wait for the orders to be registered by the broker"""
        if not self.IS_BACKTESTING_BROKER:
            for order in orders:
                order.wait_to_be_registered()

    def wait_for_orders_execution(self, orders):
        """Wait for the orders to execute/be canceled"""
        if not self.IS_BACKTESTING_BROKER:
            for order in orders:
                order.wait_to_be_closed()

    def cancel_orders(self, orders):
        """Cancel multiple orders concurrently, preserving cancellation of all
        remaining orders if one fails and surfacing any errors afterward."""
        from concurrent.futures import ThreadPoolExecutor

        order_list = list(orders or ())
        if not order_list:
            return []

        errors = []
        results = []
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            tasks = [(order, executor.submit(self.cancel_order, order)) for order in order_list]
            for order, future in tasks:
                try:
                    results.append(future.result())
                except Exception as exc:
                    order_id = (
                        getattr(order, "identifier", None)
                        or getattr(order, "id", None)
                        or getattr(order, "order_id", None)
                    )
                    self.logger.error(
                        "Failed to cancel order %s during cancel_orders: %s",
                        order_id,
                        exc,
                    )
                    errors.append((order_id, exc))

        if errors:
            if len(errors) == 1:
                raise errors[0][1]
            summary = "; ".join(f"{oid}: {exc}" for oid, exc in errors)
            first_exc = errors[0][1]
            if any(isinstance(exc, LumibotBrokerAPIError) for _, exc in errors):
                raise LumibotBrokerAPIError(
                    f"Failed to cancel {len(errors)} of {len(order_list)} orders: {summary}"
                ) from first_exc
            raise RuntimeError(
                f"Failed to cancel {len(errors)} of {len(order_list)} orders: {summary}"
            ) from first_exc
        return results

    def _sync_terminal_active_candidates(self, bucket):
        """Incrementally track orders in a terminal bucket (`_filled_orders`, `_error_orders`,
        `_canceled_orders`) that have `child_orders` or were active when appended, in O(delta) time.

        Preserves exact `get_tracked_orders()` membership and ordering for active bracket/OCO/OTO
        parents even when their child orders are not individually listed in `_new_orders` or lack
        parent back-pointers.
        """
        cache = self.__dict__.get("_terminal_active_candidate_index")
        if cache is None:
            cache = {}
            self.__dict__["_terminal_active_candidate_index"] = cache
        bucket_id = id(bucket)
        items = bucket.get_list()
        cur_len = len(items)
        if cur_len <= 256:
            # Small buckets are cheap to scan verbatim and catch even post-append mutations.
            return items
        cur_rev = getattr(bucket, "revision", None)
        cur_trimmed = getattr(bucket, "trimmed_count", None)
        cur_non_fifo = getattr(bucket, "non_fifo_revision", None)
        cur_mut_rev = Order._terminal_order_mutation_rev
        cur_total_seq = (cur_trimmed + cur_len) if cur_trimmed is not None else None
        state = cache.get(bucket_id)
        if state is not None and state[0] is bucket:
            prev_rev, prev_trimmed, prev_non_fifo, prev_mut_rev, prev_total_seq, seqs, candidates = state[1:]
            if prev_mut_rev == cur_mut_rev:
                if cur_rev is not None and prev_rev == cur_rev and prev_total_seq == cur_total_seq:
                    return candidates
                if (
                    cur_trimmed is not None
                    and prev_trimmed is not None
                    and cur_non_fifo is not None
                    and cur_non_fifo == prev_non_fifo
                    and cur_trimmed >= prev_trimmed
                    and cur_total_seq >= prev_total_seq
                ):
                    if cur_trimmed > prev_trimmed:
                        while seqs and seqs[0] < cur_trimmed:
                            seqs.popleft()
                            candidates.popleft()
                    appended = cur_total_seq - prev_total_seq
                    if appended > 0:
                        start_idx = max(0, cur_len - appended)
                        seq = cur_trimmed + start_idx
                        for order in items[start_idx:]:
                            flag = getattr(order, "_terminal_scanned_flag", None)
                            if flag is None or getattr(order, "child_orders", None) or order.is_active():
                                seqs.append(seq)
                                candidates.append(order)
                            else:
                                flag[0] = True
                            seq += 1
                    cache[bucket_id] = (
                        bucket,
                        cur_rev,
                        cur_trimmed,
                        cur_non_fifo,
                        cur_mut_rev,
                        cur_total_seq,
                        seqs,
                        candidates,
                    )
                    return candidates

        seqs = deque()
        candidates = deque()
        base_seq = cur_trimmed if cur_trimmed is not None else 0
        for offset, order in enumerate(items):
            flag = getattr(order, "_terminal_scanned_flag", None)
            if flag is None or getattr(order, "child_orders", None) or order.is_active():
                seqs.append(base_seq + offset)
                candidates.append(order)
            else:
                flag[0] = True
        cache[bucket_id] = (
            bucket,
            cur_rev,
            cur_trimmed,
            cur_non_fifo,
            cur_mut_rev,
            cur_total_seq,
            seqs,
            candidates,
        )
        return candidates

    def cancel_open_orders(self, strategy, orders: list[Order] | None = None):
        """Cancel all open orders for a given strategy.

        Parameters
        ----------
        strategy : str
            Strategy name whose orders should be canceled.
        orders : list[Order] | None
            Optional pre-filtered orders list. When provided, the broker
            skips re-fetching tracked orders and cancels the supplied
            active orders immediately. If None, the broker will gather
            the active orders itself.
        """
        if orders is None:
            if (
                self.IS_BACKTESTING_BROKER
                and type(self).get_tracked_orders is Broker.get_tracked_orders
                and "get_tracked_orders" not in self.__dict__
            ):
                # Mirror `get_tracked_orders()` exact 7-bucket membership & ordering in O(active)
                # by incrementally indexing terminal buckets for orders with children / active status.
                strategy_name = self._strategy_name_from_input(strategy)
                orders = []
                with self._lock:
                    bucket_scans = (
                        self._unprocessed_orders.get_list(),
                        self._new_orders.get_list(),
                        self._partially_filled_orders.get_list(),
                        list(self._sync_terminal_active_candidates(self._filled_orders)),
                        list(self._sync_terminal_active_candidates(self._error_orders)),
                        list(self._sync_terminal_active_candidates(self._canceled_orders)),
                        self._placeholder_orders.get_list(),
                    )
                for items in bucket_scans:
                    for o in items:
                        if (strategy_name is None or o.strategy == strategy_name) and o.is_active():
                            orders.append(o)
            else:
                orders = [o for o in self.get_tracked_orders(strategy) if o.is_active()]
        else:
            orders = [o for o in orders if o.is_active()]
        if not orders:
            self.logger.debug("cancel_open_orders(strategy=%s) -> no active orders", strategy)
            return []
        order_ids = [
            getattr(order, "identifier", None)
            or getattr(order, "id", None)
            or getattr(order, "order_id", None)
            for order in orders
        ]
        self.logger.debug(
            "cancel_open_orders(strategy=%s) -> active=%d ids=%s",
            strategy,
            len(orders),
            order_ids,
        )
        self.cancel_orders(orders)

    def wait_orders_clear(self, strategy, max_loop=5):
        # Returns true if outstanding orders for a strategy are complete.

        while max_loop > 0:
            outstanding_orders = [
                order
                for bucket in (self._unprocessed_orders, self._new_orders, self._partially_filled_orders)
                for order in bucket.get_list()
                if order.strategy == strategy
            ]

            if len(outstanding_orders) > 0:
                time.sleep(0.25)
                max_loop -= 1
                continue
            else:
                return 1
        return 0

    def sell_all(self, strategy_name, cancel_open_orders=True, strategy=None, is_multileg=False):
        """sell all positions"""
        self.logger.warning(f"Selling all positions for {strategy_name} strategy")
        if cancel_open_orders:
            self.cancel_open_orders(strategy_name)

        if not self.IS_BACKTESTING_BROKER:
            orders_result = self.wait_orders_clear(strategy_name)
            if not orders_result:
                self.logger.info("From sell_all, orders were still outstanding before the sell all event")

        orders = []
        positions = self.get_tracked_positions(strategy_name)
        for position in positions:
            if position.quantity == 0:
                continue

            order = None
            if strategy is not None:
                if strategy.quote_asset != position.asset:
                    order = self._create_position_closing_order(position, quote_asset=strategy.quote_asset)
            else:
                order = self._create_position_closing_order(position)
            if order is not None:
                orders.append(order)

        self.submit_orders(orders, is_multileg=is_multileg)

    def _create_position_closing_order(self, position, quote_asset=None):
        """Build a close order, including reduce-only crypto-futures fallback."""
        raw_type = str(getattr(getattr(position, "asset", None), "asset_type", "") or "").strip().lower()
        if "." in raw_type:
            raw_type = raw_type.split(".")[-1]
        pos_quote = getattr(position, "quote", None)
        pos_exchange = getattr(position, "exchange", None)
        effective_quote = (
            (pos_quote if pos_quote is not None else quote_asset)
            if raw_type in {"future", "cont_future"}
            else quote_asset
        )
        order = position.get_selling_order(quote_asset=effective_quote)
        if order is not None:
            if raw_type in {"future", "cont_future"}:
                if effective_quote is not None:
                    order.quote = effective_quote
                if pos_exchange is not None:
                    order.exchange = pos_exchange
            order.position_side = getattr(position, "position_side", None)
            order.position_id = getattr(position, "position_id", None)
            return order
        if position.quantity == 0:
            return None

        order = Order(
            position.strategy,
            position.asset,
            abs(position.quantity),
            side=Order.OrderSide.SELL if position.quantity > 0 else Order.OrderSide.BUY,
            quote=effective_quote,
            exchange=pos_exchange if raw_type in {"future", "cont_future"} else None,
            position_side=getattr(position, "position_side", None),
            position_id=getattr(position, "position_id", None),
        )
        order.reduce_only = True
        return order

    def _close_tracked_position(self, strategy_name: str, pos, fraction, fraction_value: float):
        """Build and submit a closing order for a specific tracked position without re-querying."""
        asset = pos.asset
        self.logger.info(
            "close_position(strategy=%s, asset=%s, fraction=%s) -> qty=%s",
            strategy_name,
            getattr(asset, "symbol", asset),
            fraction,
            pos.quantity,
        )
        subscriber = self._get_subscriber(strategy_name)
        quote_asset = getattr(subscriber, "quote_asset", None)
        if quote_asset is None:
            # Compatibility fallback for callers that do not register a
            # strategy subscriber (for example, small broker unit tests).
            quote_asset = next(iter(self.quote_assets), None)
        order = self._create_position_closing_order(pos, quote_asset=quote_asset)
        if order is None:
            self.logger.warning(
                "close_position(strategy=%s, asset=%s) could not build a close order",
                strategy_name,
                getattr(asset, "symbol", asset),
            )
            return None
        if fraction != 1.00:
            if isinstance(order.quantity, Decimal):
                multiplier = fraction if isinstance(fraction, Decimal) else Decimal(str(fraction_value))
                order.quantity = order.quantity * multiplier
            else:
                order.quantity = order.quantity * fraction_value
        order_id = getattr(order, "identifier", None) or getattr(order, "id", None) or getattr(order, "order_id", None)
        self.logger.info(
            "close_position(strategy=%s) submitting order %s qty=%s side=%s type=%s",
            strategy_name,
            order_id,
            getattr(order, "quantity", None),
            getattr(order, "side", None),
            getattr(order, "order_type", None),
        )
        return self.submit_order(order)

    def close_position(self, strategy_name: str, asset: Asset, fraction: float = 1.00, position_side=None, position_id=None):
        """
        Close a position for a given strategy and asset by submitting a sell order.

        Parameters
        ----------
        strategy_name : str
            Name of the strategy that owns the position.
        asset : Asset
            The asset whose position should be closed.
        fraction : float, optional
            Fraction of the position to close, between 0 and 1.0 (default is 1.0, meaning the full position).

        Returns
        -------
        Order or None
            The sell order submitted to close the position, or None if no open position exists
            or the position quantity is zero.
        """
        if isinstance(fraction, Decimal):
            if not (fraction.is_finite() and Decimal("0") < fraction <= Decimal("1")):
                raise ValueError("fraction must be greater than 0 and no more than 1")
            fraction_value = float(fraction)
        else:
            fraction_value = float(fraction)
            if not 0 < fraction_value <= 1:
                raise ValueError("fraction must be greater than 0 and no more than 1")

        selectors = {key: value for key, value in (("position_side", position_side), ("position_id", position_id))
                     if value is not None}
        if not selectors:
            legs = [pos for pos in self.get_tracked_positions(strategy_name) if pos.asset == asset and pos.quantity != 0]
            if len(legs) > 1:
                return [self._close_tracked_position(strategy_name, pos, fraction, fraction_value) for pos in legs]
        pos = self.get_tracked_position(strategy_name, asset, **selectors)
        if pos and pos.quantity != 0:
            return self._close_tracked_position(strategy_name, pos, fraction, fraction_value)
        self.logger.info(
            "close_position(strategy=%s, asset=%s) -> no tracked position or zero quantity",
            strategy_name,
            getattr(asset, "symbol", asset),
        )
        return None

    # =========Subscribers/Strategies functions==============

    def _add_subscriber(self, subscriber):
        """Adding a new strategy as a subscriber for the broker"""
        self._subscribers.append(subscriber)

    def _get_subscriber(self, name):
        """get a subscriber/strategy by name"""
        for subscriber in self._subscribers:
            if subscriber.name == name:
                return subscriber

        return None

    @staticmethod
    def normalize_broker_strategy_tag(value) -> str:
        """Normalize strategy names the way Tradier tags do (non-alnum -> '-')."""
        import re

        if value is None:
            return ""
        text = str(value).strip()
        if not text:
            return ""
        return re.sub(r"[^a-zA-Z0-9-]", "-", text)

    @classmethod
    def strategy_tag_matches(cls, tag, strategy_name) -> bool:
        """True when a broker order tag matches a strategy name under tag normalization."""
        if not tag or not strategy_name:
            return False
        return cls.normalize_broker_strategy_tag(tag) == cls.normalize_broker_strategy_tag(strategy_name)

    @staticmethod
    def option_underlying_symbol(asset) -> str | None:
        """Best-effort underlying symbol for option (or stock) assets used in hedge gates."""
        if asset is None:
            return None
        underlying = getattr(asset, "underlying_asset", None)
        if underlying is not None and getattr(underlying, "symbol", None):
            return str(underlying.symbol).upper()
        symbol = getattr(asset, "symbol", None)
        return str(symbol).upper() if symbol else None

    @classmethod
    def fills_match_underlying(cls, asset, underlyings) -> bool:
        """True when asset underlying/symbol is in the allowed underlying set (case-insensitive)."""
        if underlyings is None:
            return False
        allowed = {str(u).upper() for u in underlyings if u}
        if not allowed:
            return False
        symbol = cls.option_underlying_symbol(asset)
        return bool(symbol) and symbol in allowed

    def order_belongs_to_local_strategy(self, order, local_strategy_name: str | None = None) -> bool:
        """Require a tracked identity and compatible strategy attribution.

        Adapters must establish ownership before tracking broad account history.
        Schwab does so at its account-sync boundary; display names alone cannot.
        """
        local_name = local_strategy_name or getattr(self, "_strategy_name", None) or ""
        if not local_name and hasattr(self, "_subscribers") and len(self._subscribers) == 1:
            only = self._subscribers[0]
            local_name = getattr(only, "name", "") or str(only)

        if not local_name:
            # No local identity — cannot safely claim ownership.
            return False

        tracked = self.get_tracked_order(getattr(order, "identifier", None), use_placeholders=True)
        tag = getattr(order, "tag", None)
        if (tag and not self.strategy_tag_matches(tag, local_name)
                and not getattr(tracked, "_local_order_ownership", False)):
            return False
        return tracked is not None and tracked.strategy == local_name

    def order_is_foreign_to_local_strategy(self, order, local_strategy_name: str | None = None) -> bool:
        """Unknown account identities are not owned, even with a matching tag/name."""
        local_name = local_strategy_name or getattr(self, "_strategy_name", None) or ""
        if not local_name and hasattr(self, "_subscribers") and len(self._subscribers) == 1:
            only = self._subscribers[0]
            local_name = getattr(only, "name", "") or str(only)
        if not local_name:
            return False

        return not self.order_belongs_to_local_strategy(order, local_name)

    def _resolve_subscriber(self, strategy_name):
        """Get subscriber by name, falling back to the sole registered subscriber when strategy_name is falsy."""
        subscriber = self._get_subscriber(strategy_name)
        if subscriber is None and not strategy_name and len(self._subscribers) == 1:
            subscriber = self._subscribers[0]
        return subscriber

    def _on_new_order(self, order):
        """notify relevant subscriber/strategy about
        new order event"""

        if self.logger.isEnabledFor(20):
            self.logger.info(colored(f"New order was created: {order}", color="green"))

        payload = dict(order=order)
        subscriber = self._resolve_subscriber(order.strategy)
        if subscriber and not self.IS_BACKTESTING_BROKER and self.order_is_foreign_to_local_strategy(order, getattr(subscriber, "name", None)):
            self._record_foreign_callback()
            return
        if subscriber:
            # PERF: Many strategies do not override `Strategy.on_new_order()` (base impl is `pass`).
            # Avoid enqueueing/processing a no-op event in high-churn backtests.
            try:
                strategy_obj = getattr(subscriber, "strategy", None)
                handler = getattr(strategy_obj, "on_new_order", None)
                func = getattr(handler, "__func__", handler)
                if getattr(func, "__qualname__", "") == "Strategy.on_new_order":
                    return
            except Exception:
                pass
            subscriber.add_event(subscriber.NEW_ORDER, payload)

    def _on_canceled_order(self, order):
        """notify relevant subscriber/strategy about
        canceled order event"""

        if self.logger.isEnabledFor(20):
            self.logger.info(colored(f"Order was canceled: {order}", color="green"))

        payload = dict(order=order)
        subscriber = self._resolve_subscriber(order.strategy)
        if subscriber and not self.IS_BACKTESTING_BROKER and self.order_is_foreign_to_local_strategy(order, getattr(subscriber, "name", None)):
            self._record_foreign_callback()
            return
        if subscriber:
            # PERF: Many strategies do not override `Strategy.on_canceled_order()` (base impl is `pass`).
            # Avoid enqueueing/processing a no-op event in high-churn backtests.
            try:
                strategy_obj = getattr(subscriber, "strategy", None)
                handler = getattr(strategy_obj, "on_canceled_order", None)
                func = getattr(handler, "__func__", handler)
                if getattr(func, "__qualname__", "") == "Strategy.on_canceled_order":
                    return
            except Exception:
                pass
            subscriber.add_event(subscriber.CANCELED_ORDER, payload)

    def _on_partially_filled_order(self, position, order, price, quantity, multiplier):
        """notify relevant subscriber/strategy about
        partially filled order event"""

        if self.logger.isEnabledFor(20):
            self.logger.info(colored(f"Order was partially filled: {order}", color="green"))

        payload = dict(
            position=position,
            order=order,
            price=price,
            quantity=quantity,
            multiplier=multiplier,
        )
        subscriber = self._resolve_subscriber(order.strategy)
        if (
            subscriber
            and not self.IS_BACKTESTING_BROKER
            and self.order_is_foreign_to_local_strategy(order, getattr(subscriber, "name", None))
        ):
            self._record_foreign_callback()
            if self.logger.isEnabledFor(20):
                self.logger.info(
                    colored(
                        f"Skipping partial fill for foreign order {getattr(order, 'identifier', None)} "
                        f"(order.strategy={order.strategy!r}, tag={getattr(order, 'tag', None)!r}) "
                        f"vs subscriber {getattr(subscriber, 'name', None)!r}",
                        color="yellow",
                    )
                )
            return
        if subscriber:
            self._record_fill_proof(order, quantity)
            subscriber.add_event(subscriber.PARTIALLY_FILLED_ORDER, payload)
        else:
            self.logger.error(colored(f"Subscriber {order.strategy} not found", color="red"))

    def _on_filled_order(self, position, order, price, quantity, multiplier):
        """notify relevant subscriber/strategy about
        filled order event"""

        if self.logger.isEnabledFor(20):
            self.logger.info(colored(f"Order was filled: {order}", color="green"))

        payload = dict(
            position=position,
            order=order,
            price=price,
            quantity=quantity,
            multiplier=multiplier,
        )
        subscriber = self._resolve_subscriber(order.strategy)
        # Defense in depth: never deliver fills that are not owned by the subscriber.
        # Prevents shared-account MOS activity from triggering STM on_filled_order hedges.
        if (
            subscriber
            and not self.IS_BACKTESTING_BROKER
            and self.order_is_foreign_to_local_strategy(order, getattr(subscriber, "name", None))
        ):
            self._record_foreign_callback()
            if self.logger.isEnabledFor(20):
                self.logger.info(
                    colored(
                        f"Skipping fill for foreign order {getattr(order, 'identifier', None)} "
                        f"(order.strategy={order.strategy!r}, tag={getattr(order, 'tag', None)!r}) "
                        f"vs subscriber {getattr(subscriber, 'name', None)!r}",
                        color="yellow",
                    )
                )
            return
        if subscriber:
            self._record_fill_proof(order, quantity)
            subscriber.add_event(subscriber.FILLED_ORDER, payload)
        else:
            self.logger.error(colored(f"Subscriber {order.strategy} not found", color="red"))

    # ==========Processing streams data=======================

    def _stream_established(self):
        self._is_stream_subscribed = True

    @property
    def _trade_event_log_df(self) -> pd.DataFrame:
        """Trade event log as a DataFrame (materialized lazily for performance)."""
        if not getattr(self, "_trade_event_log_enabled", True):
            return getattr(self, "_trade_event_log_df_cache", pd.DataFrame())
        cache = getattr(self, "_trade_event_log_df_cache", None)
        if cache is None:
            rows = getattr(self, "_trade_event_log_rows", [])
            # `rows` may be a deque in live mode.
            if not rows:
                cache = pd.DataFrame()
            else:
                first = next(iter(rows), None)
                if isinstance(first, dict) or getattr(self, "_trade_event_log_has_dict_rows", False):
                    columns = getattr(self, "_trade_event_log_columns", None) or TRADE_EVENT_LOG_COLUMNS
                    cache = pd.DataFrame([row if isinstance(row, dict) else dict(zip(columns, row)) for row in rows])
                else:
                    cols = getattr(self, "_trade_event_log_columns", None) or None
                    cache = pd.DataFrame(list(rows), columns=list(cols) if cols else None)
            self._trade_event_log_df_cache = cache
        return cache

    @_trade_event_log_df.setter
    def _trade_event_log_df(self, value) -> None:
        # Preserve legacy test behavior where callers set this to None to disable logging.
        if value is None:
            self._trade_event_log_enabled = False
            self._trade_event_log_rows = []
            self._trade_event_log_df_cache = pd.DataFrame()
            return
        self._trade_event_log_enabled = True
        self._trade_event_log_df_cache = value
        # Preserve bounded live behavior even if a caller sets the DF explicitly.
        if getattr(self, "_trade_event_log_max_rows", None):
            self._trade_event_log_rows = deque(maxlen=self._trade_event_log_max_rows)
        else:
            self._trade_event_log_rows = []

    def process_held_trades(self):
        """Processes any held trade notifications."""
        while len(self._held_trades) > 0:
            th = self._held_trades.pop(0)

            # Unpack the held trade event
            stored_order = th[0]
            type_event = th[1]
            price = th[2]
            filled_quantity = th[3]
            multiplier = th[4]
            error = th[5] if len(th) > 5 else None

            if self.logger.isEnabledFor(20):
                self.logger.info(
                    f"Processing held trade event. Trade event received for stored_order: {stored_order}, "
                    f"type_event: {type_event}, ID: {stored_order.identifier}, price: {price}, "
                    f"filled_quantity: {filled_quantity}, multiplier: {multiplier}"
                )

            # Process the trade event
            self._process_trade_event(
                stored_order,
                type_event,
                price=price,
                filled_quantity=filled_quantity,
                multiplier=multiplier,
                error=error,
            )

    def _process_trade_event(self, stored_order, type_event, price=None, filled_quantity=None, multiplier=1, error=None): # Add error parameter
        """process an occurred trading event and update the
        corresponding order"""
        # PERF: This method is called once per broker event. In backtests, high-churn strategies
        # can emit hundreds of thousands of events, so minimize per-call overhead in the common
        # backtesting path.
        is_backtesting = getattr(self, "IS_BACKTESTING_BROKER", False)
        if not is_backtesting:
            Broker._note_order_activity(self)
        if not is_backtesting and type_event in ("fill", "partial_fill"):
            try:
                self._speed_summary().fill_seen(getattr(stored_order, "identifier", None))
            except Exception:
                pass
        if self.logger.isEnabledFor(20):
            self.logger.info(
                f"Processing trade event. Trade event received for {stored_order.strategy} strategy: {type_event} "
                f"{stored_order.symbol} ID={stored_order.identifier}, processed by broker {self.name}"
            )

        from lumibot.brokers.trade_event_priority import should_hold_trade_event_for_sync

        if should_hold_trade_event_for_sync(
            hold_trade_events=bool(self._hold_trade_events),
            is_backtesting=bool(is_backtesting),
            type_event=type_event,
        ):
            if self.logger.isEnabledFor(20):
                self.logger.info(
                    f"Trade event held for {stored_order.strategy} strategy: {type_event} {stored_order.symbol} "
                    f"ID={stored_order.identifier}, processed by broker {self.name}. "
                    f"self._hold_trade_events is {self._hold_trade_events}"
                )

            # Hold the trade event (non-fill). Fills take the priority path so
            # hedges are not delayed by sync_broker or a long trading iteration.
            self._held_trades.append(
                (
                    stored_order,
                    type_event,
                    price,
                    filled_quantity,
                    multiplier,
                    error,
                )
            )
            return

        # for fill and partial_fill events (including live broker status aliases),
        # price and filled_quantity must be specified
        is_fill_or_partial = (
            type_event in (self.FILLED_ORDER, self.PARTIALLY_FILLED_ORDER)
            if is_backtesting
            else (
                Order.is_equivalent_status(type_event, self.FILLED_ORDER)
                or Order.is_equivalent_status(type_event, self.PARTIALLY_FILLED_ORDER)
            )
        )
        if (
            is_fill_or_partial
            and stored_order.order_class != Order.OrderClass.OCO
            and (price is None or filled_quantity is None)
        ):
            raise ValueError(
                f"""For filled_order and partially_filled_order event,
                price and filled_quantity must be specified.
                Received respectively {price} and {filled_quantity}"""
            )

        if filled_quantity is not None and not isinstance(filled_quantity, float):
            try:
                filled_quantity = float(filled_quantity)
            except (TypeError, ValueError):
                raise ValueError(
                    f"filled_quantity must be an integer or float, received {filled_quantity} instead"
                ) from None

        if price is not None and not isinstance(price, float):
            try:
                price = float(price)
            except (TypeError, ValueError):
                raise ValueError(f"price must be a positive float, received {price} instead") from None

        # PERF: Backtesting emits the canonical event types from Broker constants, so we can avoid
        # the expensive "equivalent status" normalization logic intended for live brokers.
        if is_backtesting:
            if type_event == self.NEW_ORDER:
                order = self._process_new_order(stored_order)
                if order:
                    self._on_new_order(order)
            elif type_event == self.PLACEHOLDER_ORDER:
                self._process_placeholder_order(stored_order)
                # No notification needed for placeholder
            elif type_event == self.CANCELED_ORDER:
                order = self._process_canceled_order(stored_order)
                if order:
                    self._on_canceled_order(order)
            elif type_event == self.ERROR_ORDER:
                order = self._process_error_order(stored_order, error or LumibotBrokerAPIError("Unknown order error"))
                if order:
                    subscriber = self._resolve_subscriber(order.strategy)
                    if subscriber:
                        payload = dict(order=order, error=error)
                        subscriber.add_event(subscriber.ERROR_ORDER, payload)
            elif type_event == self.MODIFIED_ORDER:
                if self.logger.isEnabledFor(20):
                    self.logger.info(colored(f"Order was modified: {stored_order}", color="yellow"))
            elif type_event == self.PARTIALLY_FILLED_ORDER:
                stored_order, position = self._process_partially_filled_order(stored_order, price, filled_quantity)
                if position:
                    self._on_partially_filled_order(position, stored_order, price, filled_quantity, multiplier)
            elif type_event == self.FILLED_ORDER:
                position = self._process_filled_order(stored_order, price, filled_quantity)
                if position:
                    self._on_filled_order(position, stored_order, price, filled_quantity, multiplier)
            elif type_event == self.CASH_SETTLED:
                self._process_cash_settlement(stored_order, price, filled_quantity)
                stored_order.order_type = self.CASH_SETTLED
            elif type_event == self.ASSIGNED:
                self._process_assigned_option(stored_order, price, filled_quantity)
                stored_order.order_type = self.ASSIGNED
            elif type_event == self.EXERCISED:
                self._process_exercised_option(stored_order, price, filled_quantity)
                stored_order.order_type = self.EXERCISED
            elif type_event == self.EXPIRED_OPTION:
                self._process_expired_option(stored_order, price, filled_quantity)
                stored_order.order_type = self.EXPIRED_OPTION
            else:
                self.logger.warning(f"Unknown trade event type: {type_event}")
        else:
            if Order.is_equivalent_status(type_event, self.NEW_ORDER):
                order = self._process_new_order(stored_order)
                if order:
                    self._on_new_order(order)
            elif Order.is_equivalent_status(type_event, self.PLACEHOLDER_ORDER):
                self._process_placeholder_order(stored_order)
                # No notification needed for placeholder
            elif Order.is_equivalent_status(type_event, self.CANCELED_ORDER):
                order = self._process_canceled_order(stored_order)
                if order:
                    self._on_canceled_order(order)
            elif Order.is_equivalent_status(type_event, self.ERROR_ORDER):
                # Evaluate ownership BEFORE _process_error_order appends to _error_orders;
                # otherwise an untracked foreign order would look tracked during the check.
                # Locally submitted/refused orders keep _local_order_ownership=True even
                # before tracking and even when Order.tag is a custom label (e.g. "entry").
                subscriber = self._resolve_subscriber(getattr(stored_order, "strategy", None))
                local_name = getattr(subscriber, "name", None) if subscriber else None
                order_strategy = getattr(stored_order, "strategy", None)
                is_verified_local_origin = bool(getattr(stored_order, "_local_order_ownership", False)) and (
                    not order_strategy or not local_name or order_strategy == local_name
                )
                if (
                    subscriber
                    and not is_verified_local_origin
                    and self.order_is_foreign_to_local_strategy(stored_order, local_name)
                ):
                    self._record_foreign_callback()
                else:
                    order = self._process_error_order(
                        stored_order,
                        error or LumibotBrokerAPIError("Unknown order error"),
                    )
                    if order and subscriber:
                        payload = dict(order=order, error=error)
                        subscriber.add_event(subscriber.ERROR_ORDER, payload)
            elif Order.is_equivalent_status(type_event, self.MODIFIED_ORDER):
                # TODO: Implement modification logic and notification if needed
                if self.logger.isEnabledFor(20):
                    self.logger.info(colored(f"Order was modified: {stored_order}", color="yellow"))
                pass
            elif Order.is_equivalent_status(type_event, self.PARTIALLY_FILLED_ORDER):
                stored_order, position = self._process_partially_filled_order(stored_order, price, filled_quantity)
                if position or stored_order.order_class == Order.OrderClass.MULTILEG:
                    self._on_partially_filled_order(position, stored_order, price, filled_quantity, multiplier)
            elif Order.is_equivalent_status(type_event, self.FILLED_ORDER):
                position = self._process_filled_order(stored_order, price, filled_quantity)
                if position or stored_order.order_class == Order.OrderClass.MULTILEG:
                    self._on_filled_order(position, stored_order, price, filled_quantity, multiplier)
            elif Order.is_equivalent_status(type_event, self.CASH_SETTLED):
                self._process_cash_settlement(stored_order, price, filled_quantity)
                stored_order.order_type = self.CASH_SETTLED
            elif Order.is_equivalent_status(type_event, self.ASSIGNED):
                self._process_assigned_option(stored_order, price, filled_quantity)
                stored_order.order_type = self.ASSIGNED
            elif Order.is_equivalent_status(type_event, self.EXERCISED):
                self._process_exercised_option(stored_order, price, filled_quantity)
                stored_order.order_type = self.EXERCISED
            elif Order.is_equivalent_status(type_event, self.EXPIRED_OPTION):
                self._process_expired_option(stored_order, price, filled_quantity)
                stored_order.order_type = self.EXPIRED_OPTION
            else:
                self.logger.warning(f"Unknown trade event type: {type_event}")

        self._record_trade_event_row(stored_order, price, filled_quantity, multiplier)

        # Ensure cleanup runs even when a strategy rarely submits orders.
        try:
            self._trigger_periodic_cleanup()
        except Exception:
            pass

        return

    def _record_trade_event_row(self, stored_order, price, filled_quantity, multiplier=1, status=None):
        """Append one row to the trade-event log; ``status`` overrides the order's status."""
        is_backtesting = getattr(self, "IS_BACKTESTING_BROKER", False)
        # PERF: backtesting data sources often store the current dt on `_datetime`. Avoid the extra
        # method call overhead in the hot-path trade-event logger, but fall back to `get_datetime()`
        # for stubbed sources used in unit tests.
        if is_backtesting:
            current_dt = getattr(self.data_source, "_datetime", None) or self.data_source.get_datetime()
        else:
            current_dt = self.data_source.get_datetime()
        # Cache the audit-enabled flag when available (BacktestingBroker sets this in __init__).
        audit_enabled = getattr(self, "_backtest_audit_enabled", None)
        if audit_enabled is None:
            audit_enabled = self._truthy_env(os.environ.get("LUMIBOT_BACKTEST_AUDIT"))

        asset = stored_order.asset
        price_source = getattr(stored_order, "_price_source", None)
        contract_spec = getattr(asset, "contract_spec", None) or getattr(asset, "_resolved_contract_spec", None)
        serialized_contract_spec = (
            _json_dumps(contract_spec.to_dict(), sort_keys=True, separators=(",", ":"))
            if contract_spec is not None else None
        )

        if audit_enabled:
            new_row = {
                "time": current_dt,
                "strategy": stored_order.strategy,
                "exchange": stored_order.exchange,
                "identifier": stored_order.identifier,
                "symbol": stored_order.symbol,
                "side": stored_order.side,
                "type": stored_order.order_type,
                "status": stored_order.status if status is None else status,
                "price": price,
                "filled_quantity": filled_quantity,
                "multiplier": multiplier,
                "trade_cost": stored_order.trade_cost,
                "trade_slippage": getattr(stored_order, "trade_slippage", None),
                "time_in_force": stored_order.time_in_force,
                "asset.right": asset.right if asset is not None else None,
                "asset.strike": asset.strike if asset is not None else None,
                "asset.multiplier": asset.multiplier if asset is not None else None,
                "asset.expiration": asset.expiration if asset is not None else None,
                "asset.asset_type": asset.asset_type if asset is not None else None,
            }
            if price_source:
                new_row["price_source"] = price_source
            new_row["event_kind"] = "trade"
            new_row["event_id"] = None
            new_row["cash_event_type"] = None
            new_row["cash_event_amount"] = None
            new_row["cash_event_currency"] = None
            new_row["cash_event_description"] = None
            new_row["cash_event_direction"] = None
            new_row["cash_event_reason"] = None
            new_row["is_external_cash_flow"] = None
            new_row["cash_event_raw_type"] = None
            new_row["cash_event_raw_subtype"] = None
            new_row["cash_event_broker_name"] = None
            new_row["cash_event_broker_event_id"] = None
            new_row["asset.contract_spec"] = serialized_contract_spec
        else:
            # PERF: In backtests, trade events are appended in large volumes. Avoid property
            # lookups where we can safely access the backing fields.
            new_row = (
                current_dt,
                stored_order.strategy,
                stored_order.exchange,
                stored_order._identifier,
                stored_order.symbol,
                stored_order.side,
                stored_order.order_type,
                stored_order._status if status is None else status,
                price,
                filled_quantity,
                multiplier,
                stored_order.trade_cost,
                getattr(stored_order, "trade_slippage", None),
                stored_order.time_in_force,
                asset.right if asset is not None else None,
                asset.strike if asset is not None else None,
                asset.multiplier if asset is not None else None,
                asset.expiration if asset is not None else None,
                asset.asset_type if asset is not None else None,
                price_source,
                "trade",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                serialized_contract_spec,
            )

        journal = getattr(stored_order, "decision_journal", None)
        if isinstance(journal, dict) and journal.get("action_id"):
            if not isinstance(new_row, dict):
                new_row = dict(zip(TRADE_EVENT_LOG_COLUMNS, new_row))
            for key in ("decision_id", "action_id", "previous_action_id", "model_call_id", "reason_sha256", "strategy_revision_id"):
                new_row[f"decision.{key}"] = journal.get(key)
            self._trade_event_log_has_dict_rows = True

        # Backtest-only trade audit telemetry.
        #
        # WHY: NVDA/SPX investigations require a bulletproof, per-fill record of the *inputs used
        # to decide* a fill (bar OHLC, quote bid/ask, underlying quote, slippage model, etc.).
        # We keep this behind an env flag because it increases CSV width and can add overhead.
        if audit_enabled:
            audit = getattr(stored_order, "_audit", None)
            if isinstance(audit, dict) and audit:
                for key, value in audit.items():
                    # Namespace audit fields to avoid collisions with existing columns.
                    new_row[f"audit.{key}"] = value
            try:
                delattr(stored_order, "_audit")
            except Exception:
                pass

        if price_source:
            try:
                delattr(stored_order, "_price_source")
            except AttributeError:
                pass
        if getattr(self, "_trade_event_log_enabled", True):
            # PERF: Avoid pandas concat per event; append to list and materialize once.
            self._trade_event_log_rows.append(new_row)
            # Invalidate cached DataFrame representation.
            self._trade_event_log_df_cache = None


    def _launch_stream(self):
        """Set the asynchronous actions to be executed after
        when events are sent via socket streams"""
        self._register_stream_events()
        t = Thread(target=self._run_stream, daemon=True, name=f"broker_{self.name}_thread")
        t.start()
        if not self.IS_BACKTESTING_BROKER:
            self.logger.info(
                """Waiting for the socket stream connection to be established,
                method _stream_established must be called"""
            )
            timeout = 30  # 30 second timeout
            start_time = time.time()
            while not self._stop_event.is_set():
                if self._is_stream_subscribed is True:
                    break
                if time.time() - start_time > timeout:
                    self.logger.warning("Timeout waiting for stream to be established")
                    break
                time.sleep(0.1)
        return

    def get_quote(self, asset: Asset, quote: Asset = None, exchange: str = None) -> Quote:
        """
        Get the latest quote for an asset.
        Returns a Quote object with bid, ask, last, and other fields if available.

        Parameters
        ----------
        asset : Asset object
            The asset for which the quote is needed.
        quote : Asset object, optional
            The quote asset for cryptocurrency pairs.
        exchange : str, optional
            The exchange to get the quote from.

        Returns
        -------
        Quote
            A Quote object with the quote information.
        """
        return self.data_source.get_quote(asset, quote, exchange)

    def export_trade_events_to_csv(self, filename):
        safe_logger = getattr(self, "logger", None) or logger

        df = self._trade_event_log_df
        if df is None:
            df = pd.DataFrame()

        if df.empty:
            columns = getattr(self, "_trade_event_log_columns", None) or TRADE_EVENT_LOG_COLUMNS
            df = pd.DataFrame(columns=list(columns))
            df.to_csv(filename, index=False)
        else:
            # Preserve legacy "time as index" CSV formatting for readability.
            output_df = df.set_index("time") if "time" in df.columns else df
            output_df.to_csv(filename)

        parquet_filename = (
            filename[:-4] + ".parquet" if str(filename).lower().endswith(".csv") else str(filename) + ".parquet"
        )
        required = bool(self.IS_BACKTESTING_BROKER) and is_parquet_required()
        write_parquet_with_logging(
            df=df,
            path=parquet_filename,
            artifact="trade_events",
            logger=safe_logger,
            index=False,
            required=required,
            compression="zstd",
            sanitizer=coerce_object_columns_to_json_strings,
        )

    def set_strategy_name(self, strategy_name):
        """
        Let's the broker know the name of the strategy that is using it for logging purposes.

        Parameters
        ----------
        strategy_name : str
            The name of the strategy that is using the broker.
        """
        self._strategy_name = strategy_name

        # Update the strategy name in the logger
        self.logger.update_strategy_name(strategy_name)

    def _perform_cleanup(self):
        """Perform cleanup actions based on the configured strategy."""
        # Call our new comprehensive cleanup method
        try:
            self._cleanup_old_tracking_data()
        except Exception as e:
            self.logger.warning(f"Memory cleanup failed: {e}")
