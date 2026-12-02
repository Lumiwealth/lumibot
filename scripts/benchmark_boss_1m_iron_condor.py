#!/usr/bin/env python3
"""Deterministic $0.00 offline Boss Benchmark & Parity Harness for LumiBot backtesting.

Benchmarks and records exact trade-by-trade + equity-curve fingerprints for:
1. ``boss-full``: 2-year (504 scheduled NYSE trading sessions of 1-minute bars) SPY + SPX Iron Condor
   checking delta, quotes, VIX, and VIX1D every minute via AlpacaBacktesting +
   RoutedBacktestingPandas companion + OptionsHelper + VixHelper.
2. ``boss-quick``: 21-trading-day slice of the exact same Boss strategy
   for rapid cProfile iteration and exact parity checks.
3. ``high-trades``: High-trade-count (16,000+ fills) 1-minute strategy stress test for
   order/position/stats tracking scalability.

Zero external network or paid API calls. Uses deterministic Black-Scholes synthetic option bars
and synthetic underlying/index series fed into LumiBot's real production data stores.
"""

from __future__ import annotations

import argparse
import cProfile
import datetime as dt
import hashlib
import json
import math
import os
import pstats
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytz

from lumibot.backtesting import AlpacaBacktesting, PandasDataBacktesting
from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
from lumibot.components.options_helper import OptionsHelper
from lumibot.components.vix_helper import VixHelper
from lumibot.entities import Asset, Data, Order
from lumibot.strategies import Strategy
from lumibot.tools.helpers import get_trading_days

NY_TZ = pytz.timezone("America/New_York")


def _build_session_minute_index(trading_days: pd.DataFrame) -> pd.DatetimeIndex:
    """Build exact regular-session 1-minute bar timestamps (390 bars/full session)."""
    chunks = []
    for _, row in trading_days.iterrows():
        m_open = pd.Timestamp(row["market_open"]).tz_convert(NY_TZ)
        m_close = pd.Timestamp(row["market_close"]).tz_convert(NY_TZ)
        # Regular-session minute bars start at open and end 1 minute before close (09:30..15:59 = 390 bars)
        rng = pd.date_range(m_open, m_close - pd.Timedelta(minutes=1), freq="1min")
        chunks.append(rng)
    return chunks[0].append(chunks[1:]) if len(chunks) > 1 else chunks[0]


def _generate_gbm_ohlcv(
    index: pd.DatetimeIndex,
    *,
    start_price: float,
    drift_annual: float,
    vol_annual: float,
    seed: int,
    floor_price: float = 1.0,
) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    n = len(index)
    dt_step = 1.0 / (252.0 * 390.0)
    shocks = rng.normal(
        (drift_annual - 0.5 * vol_annual * vol_annual) * dt_step,
        vol_annual * math.sqrt(dt_step),
        size=n,
    )
    shocks[0] = 0.0
    opens = start_price * np.exp(np.cumsum(shocks))
    opens = np.maximum(opens, floor_price)
    intramin = rng.normal(0.0, vol_annual * math.sqrt(dt_step) * 0.5, size=n)
    closes = np.maximum(opens * np.exp(intramin), floor_price)
    spread = np.abs(rng.normal(0.0, vol_annual * math.sqrt(dt_step) * 0.6, size=n))
    highs = np.maximum(opens, closes) * (1.0 + spread)
    lows = np.maximum(np.minimum(opens, closes) * (1.0 - spread), floor_price * 0.5)
    volumes = rng.integers(50_000, 250_000, size=n).astype(float)
    return pd.DataFrame(
        {
            "open": np.round(opens, 4),
            "high": np.round(highs, 4),
            "low": np.round(lows, 4),
            "close": np.round(closes, 4),
            "volume": volumes,
        },
        index=index,
    )


def _generate_mean_reverting_vol_ohlcv(
    index: pd.DatetimeIndex,
    *,
    mean_level: float,
    kappa: float,
    vol_of_vol: float,
    seed: int,
) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    n = len(index)
    dt_step = 1.0 / (252.0 * 390.0)
    vals = np.empty(n, dtype=float)
    vals[0] = mean_level
    noise = rng.normal(0.0, math.sqrt(dt_step), size=n)
    for i in range(1, n):
        v = vals[i - 1]
        v = v + kappa * (mean_level - v) * dt_step + vol_of_vol * math.sqrt(max(v, 1.0)) * noise[i]
        vals[i] = min(max(v, 9.0), 48.0)
    opens = np.round(vals, 4)
    closes = np.round(np.roll(vals, -1), 4)
    closes[-1] = opens[-1]
    highs = np.round(np.maximum(opens, closes) * 1.003, 4)
    lows = np.round(np.minimum(opens, closes) * 0.997, 4)
    return pd.DataFrame(
        {
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": np.full(n, 1000.0),
        },
        index=index,
    )


def _weekly_expirations(trading_dates: list[dt.date]) -> list[dt.date]:
    """Return every Friday (or last trading day of each ISO week) as weekly option expirations."""
    by_week: dict[tuple[int, int], dt.date] = {}
    for d in trading_dates:
        iso = d.isocalendar()
        key = (iso.year, iso.week)
        if key not in by_week or d > by_week[key]:
            by_week[key] = d
    return sorted(by_week.values())


def _build_option_minute_frame(
    underlying_df: pd.DataFrame,
    *,
    expiry: dt.date,
    strike: float,
    is_call: bool,
    iv: float,
    window_days: int = 7,
) -> pd.DataFrame:
    """Vectorized Black-Scholes option minute bars for the contract's final trading week."""
    exp_close = NY_TZ.localize(dt.datetime(expiry.year, expiry.month, expiry.day, 16, 0))
    window_start = exp_close - dt.timedelta(days=window_days)
    sub = underlying_df[(underlying_df.index >= window_start) & (underlying_df.index <= exp_close)]
    if sub.empty:
        empty = pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
        empty.index = pd.DatetimeIndex([], tz=NY_TZ, name="timestamp")
        return empty

    spots = sub["open"].to_numpy(dtype=float)
    exp_ns = pd.Timestamp(exp_close).value
    sub_idx = sub.index
    try:
        sub_idx = sub_idx.as_unit("ns")
    except (AttributeError, TypeError):
        pass
    ts_ns = sub_idx.asi8
    t_years = np.maximum((exp_ns - ts_ns) / (365.0 * 86400.0 * 1e9), 1.0 / (365.0 * 1440.0))

    # Vectorized Black-Scholes (exact match with black_scholes_forward_price at r=0)
    sqrt_t = np.sqrt(t_years)
    sig_sqrt_t = iv * sqrt_t
    d1 = (np.log(spots / strike) + 0.5 * iv * iv * t_years) / sig_sqrt_t
    d2 = d1 - sig_sqrt_t
    # Fast vectorized erf approximation via scipy.special.erf or numpy-compatible math.erf
    from scipy.special import erf

    inv_sqrt2 = 1.0 / math.sqrt(2.0)
    nd1 = 0.5 * (1.0 + erf(d1 * inv_sqrt2))
    nd2 = 0.5 * (1.0 + erf(d2 * inv_sqrt2))
    if is_call:
        theo = spots * nd1 - strike * nd2
    else:
        theo = strike * (1.0 - nd2) - spots * (1.0 - nd1)
    theo = np.maximum(np.round(theo, 2), 0.05)

    frame = pd.DataFrame(
        {
            "open": theo,
            "high": np.round(theo * 1.01, 2),
            "low": np.maximum(np.round(theo * 0.99, 2), 0.05),
            "close": theo,
            "volume": np.full(len(sub), 25.0),
        },
        index=sub.index,
    )
    frame.index.name = "timestamp"
    return frame


class OfflineBossAlpacaBacktesting(AlpacaBacktesting):
    """Offline AlpacaBacktesting harness backed by deterministic in-memory synthetic frames.

    Runs 100% of AlpacaBacktesting's real lookup, option-chain, prefetch, mark-array, and
    companion-routing code paths without making any HTTP or disk-cache network calls.
    """

    def __init__(
        self,
        *,
        datetime_start: dt.datetime,
        datetime_end: dt.datetime,
        spy_df: pd.DataFrame,
        spx_df: pd.DataFrame,
        vix_df: pd.DataFrame,
        vix1d_df: pd.DataFrame,
        trading_days: pd.DataFrame,
        cache_dir: str,
    ):
        self._spy_df = spy_df
        self._spx_df = spx_df
        self._vix_df = vix_df
        self._vix1d_df = vix1d_df
        self._synthetic_iv = {"SPY": 0.18, "SPX": 0.17}
        self._synthetic_cache_dir = cache_dir

        super().__init__(
            datetime_start=datetime_start,
            datetime_end=datetime_end,
            config={"API_KEY": "OFFLINE_BENCH", "API_SECRET": "OFFLINE_BENCH", "PAPER": True},
            timestep="minute",
            market="NYSE",
            auto_adjust=True,
            warm_up_trading_days=0,
            full_window=True,
            show_progress_bar=False,
        )

        # Pre-seed SPY 1-minute stock bars into AlpacaBacktesting._data_store
        spy_asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
        spy_key = self._get_asset_key(
            base_asset=spy_asset,
            quote_asset=self.LUMIBOT_DEFAULT_QUOTE_ASSET,
            timestep="minute",
        )
        spy_frame = spy_df.copy()
        spy_frame.index.name = "timestamp"
        self._data_store[spy_key] = spy_frame

        # Pre-seed option contract month listings for BOTH SPY and SPX
        trading_dates = sorted({ts.date() for ts in spy_df.index})
        expirations = _weekly_expirations(trading_dates)
        self._preseed_option_months("SPY", spy_df, expirations, step=2.0, half_strikes=18)
        self._preseed_option_months("SPX", spx_df, expirations, step=25.0, half_strikes=18)

        # Configure real RoutedBacktestingPandas companion where Alpaca serves synthetic stocks
        # and options while the companion serves synthetic indices (SPX, VIX, VIX1D).
        self._other_source_routes = {"index": "ibkr"}
        companion = RoutedBacktestingPandas(
            datetime_start=datetime_start,
            datetime_end=datetime_end,
            config={"backtesting_data_routing": {"default": "ibkr", "index": "ibkr"}},
            show_progress_bar=False,
        )
        companion._timestep = "minute"
        companion._observed_intraday_cadence = True
        companion._effective_day_mode = False
        ibkr_spec = companion._provider_spec_for_asset(Asset("SPX", asset_type=Asset.AssetType.INDEX))
        ibkr_adapter = companion._registry.adapter_for_spec(ibkr_spec)
        for sym, frame in (("SPX", spx_df), ("VIX", vix_df), ("VIX1D", vix1d_df)):
            idx_asset = Asset(sym, asset_type=Asset.AssetType.INDEX)
            quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
            data_obj = Data(idx_asset, frame.copy(), timestep="minute", quote=quote)
            canonical_key, legacy_key = companion._build_dataset_keys(idx_asset, quote, "minute")
            companion._data_store[canonical_key] = data_obj
            companion._data_store[legacy_key] = data_obj
            ibkr_adapter._fully_loaded_series.add(canonical_key)
            ibkr_adapter._prefetch_start_by_series[canonical_key] = datetime_start - dt.timedelta(days=30)
        self._routed_companion = companion

    def _preseed_option_months(
        self,
        symbol: str,
        underlying_df: pd.DataFrame,
        expirations: list[dt.date],
        *,
        step: float,
        half_strikes: int,
    ) -> None:
        memory = self._state("_option_contract_months", dict)
        by_month: dict[dt.date, list] = {}
        # Center each expiration's strike grid using only the price available when the contract
        # series is listed (7 days before expiry, or the first trading day of the window), never
        # the future expiration-day price, so strike selection has zero lookahead bias.
        day_spots = underlying_df["open"].groupby(underlying_df.index.date).first().to_dict()
        sorted_days = sorted(day_spots)
        fallback_spot = float(underlying_df["open"].iloc[0])
        for exp in expirations:
            list_cutoff = exp - dt.timedelta(days=7)
            prior_days = [d for d in sorted_days if d <= list_cutoff]
            listing_day = prior_days[-1] if prior_days else sorted_days[0]
            spot = float(day_spots.get(listing_day, fallback_spot))
            atm = round(spot / step) * step
            strikes = [float(atm + i * step) for i in range(-half_strikes, half_strikes + 1) if atm + i * step > 0]
            month_start = exp.replace(day=1)
            bucket = by_month.setdefault(month_start, [])
            for right in ("CALL", "PUT"):
                for k in strikes:
                    bucket.append((exp, right, k, symbol))
        # Ensure every month in the backtest window exists in memory so _load_option_months never hits network
        start_m = self._data_datetime_start.date().replace(day=1)
        end_m = (self._data_datetime_end.date() + dt.timedelta(days=62)).replace(day=1)
        cur = start_m
        while cur <= end_m:
            memory[(symbol, cur)] = sorted(set(by_month.get(cur, [])))
            cur = self._next_month(cur)

    def _load_option_months(self, symbol: str, months: list) -> None:
        """Keep synthetic option listings strictly in memory (never read/write real Alpaca cache)."""
        memory = self._state("_option_contract_months", dict)
        for month in months:
            memory.setdefault((symbol, month), [])

    def _fetch_option_contracts(self, symbol: str, first: dt.date, last: dt.date):
        """Offline benchmark never makes network requests for out-of-window contract months."""
        return []

    def _synthesize_option_into_store(self, asset: Asset, quote: Asset, timestep: str) -> pd.DataFrame:
        asset, quote = self._sanitize_base_and_quote_asset(asset, quote)
        key = self._get_asset_key(base_asset=asset, quote_asset=quote, timestep=timestep)
        store = self._state("_data_store", dict)
        if key in store:
            return store[key]
        sym = str(asset.symbol).upper()
        underlying_df = self._spx_df if sym in ("SPX", "SPXW") else self._spy_df
        iv = self._synthetic_iv.get(sym, 0.18)
        is_call = str(asset.right or "").upper().startswith("C")
        frame = _build_option_minute_frame(
            underlying_df,
            expiry=asset.expiration,
            strike=float(asset.strike),
            is_call=is_call,
            iv=iv,
        )
        store[key] = frame
        return frame

    def prefetch_option_bars(
        self,
        assets,
        quote: Asset | None = None,
        timestep: str | None = None,
        until: dt.datetime | None = None,
        through_window_end: bool = False,
    ) -> int:
        ts = timestep or self._timestep
        q = quote or self.LUMIBOT_DEFAULT_QUOTE_ASSET
        count = 0
        for asset in assets or []:
            if self._is_option(asset):
                self._synthesize_option_into_store(asset, q, ts)
                count += 1
        return count

    def _download_and_cache_ohlcv_data(self, **kwargs):
        base_asset = kwargs["base_asset"]
        quote_asset = kwargs.get("quote_asset") or self.LUMIBOT_DEFAULT_QUOTE_ASSET
        timestep = kwargs.get("timestep") or self._timestep
        if self._is_option(base_asset):
            return self._synthesize_option_into_store(base_asset, quote_asset, timestep)
        raise RuntimeError(f"Unexpected offline download request for {base_asset} ({timestep})")


class _OfflineVixHelper(VixHelper):
    """Benchmark-only VixHelper that supplies fixed synthetic tables without network refreshes."""

    def __init__(self, strategy, vix_daily_df: pd.DataFrame, vix1d_daily_df: pd.DataFrame) -> None:
        super().__init__(strategy)
        self.historical_vix = vix_daily_df
        self.historical_vix_1d = vix1d_daily_df

    @property
    def last_historical_vix_update(self):
        # Always report today's date so VixHelper never triggers a Yahoo refresh across midnight.
        return dt.datetime.now()

    @last_historical_vix_update.setter
    def last_historical_vix_update(self, _value):
        pass

    @property
    def last_historical_vix_1d_update(self):
        return dt.datetime.now()

    @last_historical_vix_1d_update.setter
    def last_historical_vix_1d_update(self, _value):
        pass

    @property
    def last_historical_gvz_update(self):
        return dt.datetime.now()

    @last_historical_gvz_update.setter
    def last_historical_gvz_update(self, _value):
        pass

    def update_historical_vix_data(self):
        return None

    def update_historical_vix_1d_data(self):
        return None

    def update_historical_gvz_data(self):
        return None


class BossSpySpxIronCondorStrategy(Strategy):
    """2-year 1M SPY + SPX Iron Condor checking delta, quotes, VIX, and VIX1D every minute."""

    parameters = {
        "vix_daily_df": None,
        "vix1d_daily_df": None,
        "session_close_by_date": None,
        "target_put_delta": -0.16,
        "target_call_delta": 0.16,
        "max_vix": 30.0,
        "max_vix1d": 28.0,
        "profit_take_pct": 0.50,
        "stop_loss_pct": 1.50,
    }

    def initialize(self):
        self.sleeptime = "1M"
        self.set_market("NYSE")
        self.options_helper = OptionsHelper(self)
        self.vix_helper = _OfflineVixHelper(
            self,
            self.parameters["vix_daily_df"],
            self.parameters["vix1d_daily_df"],
        )

        self.spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
        self.spx = Asset("SPX", asset_type=Asset.AssetType.INDEX)
        self.vix_idx = Asset("VIX", asset_type=Asset.AssetType.INDEX)
        self.vix1d_idx = Asset("VIX1D", asset_type=Asset.AssetType.INDEX)

        self.vars.open_condors = {}  # symbol -> dict(legs, entry_credit, expiry)
        self.vars.last_entry_date = {}
        self.vars.iterations = 0

    def _next_weekly_expiry(self, chains, today: dt.date) -> dt.date | None:
        raw_expiries = chains.expirations("CALL") if hasattr(chains, "expirations") else []
        expiries = sorted(
            e if isinstance(e, dt.date) and not isinstance(e, dt.datetime) else dt.date.fromisoformat(str(e)[:10])
            for e in raw_expiries
        )
        for exp in expiries:
            dte = (exp - today).days
            if 1 <= dte <= 7:
                return exp
        return expiries[0] if expiries else None

    def _manage_existing_condor(self, sym: str, underlying: Asset, spot: float, now: dt.datetime) -> None:
        info = self.vars.open_condors.get(sym)
        if not info:
            return
        # If expired, clear tracking
        if now.date() > info["expiry"]:
            self.vars.open_condors.pop(sym, None)
            return

        legs = info["legs"]
        # Check live quotes on all 4 legs EVERY minute (classic Iron Condor risk loop)
        quotes = [self.get_quote(leg) for leg in legs]
        # Also check delta on short put & short call legs every minute
        _ = self.options_helper.get_delta_for_strike(
            underlying, spot, legs[0].strike, legs[0].expiration, "put"
        )
        _ = self.options_helper.get_delta_for_strike(
            underlying, spot, legs[2].strike, legs[2].expiration, "call"
        )

        prices = [getattr(q, "price", None) for q in quotes]
        if any(p is None for p in prices):
            return
        # Cost to close = buy back shorts (0, 2) - sell longs (1, 3)
        close_debit = (float(prices[0]) + float(prices[2])) - (float(prices[1]) + float(prices[3]))
        entry_credit = info["entry_credit"]
        pnl_pct = (entry_credit - close_debit) / max(entry_credit, 0.05)

        session_closes = self.parameters.get("session_close_by_date") or {}
        close_hm = session_closes.get(now.date(), 16 * 60)
        exit_hm = close_hm - 20
        now_hm = now.hour * 60 + now.minute
        force_exit = now.date() == info["expiry"] and now_hm >= exit_hm
        if (
            force_exit
            or pnl_pct >= self.parameters["profit_take_pct"]
            or pnl_pct <= -self.parameters["stop_loss_pct"]
        ):
            close_orders = [
                self.create_order(legs[0], 1, Order.OrderSide.BUY_TO_CLOSE),
                self.create_order(legs[1], 1, Order.OrderSide.SELL_TO_CLOSE),
                self.create_order(legs[2], 1, Order.OrderSide.BUY_TO_CLOSE),
                self.create_order(legs[3], 1, Order.OrderSide.SELL_TO_CLOSE),
            ]
            self.submit_orders(close_orders)
            self.vars.open_condors.pop(sym, None)

    def _maybe_open_condor(
        self,
        sym: str,
        underlying: Asset,
        spot: float,
        wing_width: float,
        now: dt.datetime,
    ) -> None:
        if sym in self.vars.open_condors:
            return
        if self.vars.last_entry_date.get(sym) == now.date():
            return
        # Enter during 09:45..14:30 ET
        hm = now.hour * 60 + now.minute
        if hm < 9 * 60 + 45 or hm > 14 * 60 + 30:
            return

        chains = self.get_chains(underlying)
        expiry = self._next_weekly_expiry(chains, now.date())
        if expiry is None:
            return

        short_put = self.options_helper.find_strike_for_delta(
            underlying, spot, self.parameters["target_put_delta"], expiry, "put", chains=chains
        )
        short_call = self.options_helper.find_strike_for_delta(
            underlying, spot, self.parameters["target_call_delta"], expiry, "call", chains=chains
        )
        if short_put is None or short_call is None or short_put >= short_call:
            return

        long_put = short_put - wing_width
        long_call = short_call + wing_width
        strikes_put = set(chains.strikes(expiry, "PUT"))
        strikes_call = set(chains.strikes(expiry, "CALL"))
        if long_put not in strikes_put or long_call not in strikes_call:
            return

        legs = [
            Asset(
                sym,
                asset_type=Asset.AssetType.OPTION,
                expiration=expiry,
                strike=short_put,
                right="PUT",
                underlying_asset=underlying,
            ),
            Asset(
                sym,
                asset_type=Asset.AssetType.OPTION,
                expiration=expiry,
                strike=long_put,
                right="PUT",
                underlying_asset=underlying,
            ),
            Asset(
                sym,
                asset_type=Asset.AssetType.OPTION,
                expiration=expiry,
                strike=short_call,
                right="CALL",
                underlying_asset=underlying,
            ),
            Asset(
                sym,
                asset_type=Asset.AssetType.OPTION,
                expiration=expiry,
                strike=long_call,
                right="CALL",
                underlying_asset=underlying,
            ),
        ]
        quotes = [self.get_quote(leg) for leg in legs]
        prices = [getattr(q, "price", None) for q in quotes]
        if any(p is None for p in prices):
            return
        entry_credit = (float(prices[0]) + float(prices[2])) - (float(prices[1]) + float(prices[3]))
        if entry_credit <= 0.10:
            return

        orders = [
            self.create_order(legs[0], 1, Order.OrderSide.SELL_TO_OPEN),
            self.create_order(legs[1], 1, Order.OrderSide.BUY_TO_OPEN),
            self.create_order(legs[2], 1, Order.OrderSide.SELL_TO_OPEN),
            self.create_order(legs[3], 1, Order.OrderSide.BUY_TO_OPEN),
        ]
        self.submit_orders(orders)
        self.vars.open_condors[sym] = {
            "legs": legs,
            "entry_credit": entry_credit,
            "expiry": expiry,
        }
        self.vars.last_entry_date[sym] = now.date()

    def on_trading_iteration(self):
        self.vars.iterations += 1
        now = self.get_datetime()

        # 1. Check SPY, SPX, VIX, and VIX1D EVERY minute (both routed get_last_price AND VixHelper)
        spy_price = self.get_last_price(self.spy)
        spx_price = self.get_last_price(self.spx)
        vix_live = self.get_last_price(self.vix_idx)
        vix1d_live = self.get_last_price(self.vix1d_idx)
        vix_daily = self.vix_helper.get_vix_value(now)
        vix1d_daily = self.vix_helper.get_vix_1d_value(now)

        if spy_price is None or spx_price is None:
            return

        # 2. Manage open SPY and SPX Iron Condors every minute
        self._manage_existing_condor("SPY", self.spy, float(spy_price), now)
        self._manage_existing_condor("SPX", self.spx, float(spx_price), now)

        # 3. Volatility filter gate
        vix_check = (
            float(vix_live)
            if vix_live is not None
            else (float(vix_daily) if vix_daily is not None else 20.0)
        )
        vix1d_check = (
            float(vix1d_live)
            if vix1d_live is not None
            else (float(vix1d_daily) if vix1d_daily is not None else 18.0)
        )
        if vix_check > self.parameters["max_vix"] or vix1d_check > self.parameters["max_vix1d"]:
            return

        # 4. Open SPY and SPX Iron Condors via OptionsHelper delta selection
        self._maybe_open_condor("SPY", self.spy, float(spy_price), 4.0, now)
        self._maybe_open_condor("SPX", self.spx, float(spx_price), 50.0, now)


class HighTradeCountScalperStrategy(Strategy):
    """High-trade-count stress strategy executing ~16,000+ trades on 1M bars."""

    def initialize(self):
        self.sleeptime = "1M"
        self.set_market("NYSE")
        self.asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
        self.vars.in_pos = False
        self.vars.step = 0

    def on_trading_iteration(self):
        self.vars.step += 1
        price = self.get_last_price(self.asset)
        if price is None:
            return
        # Trade every bar (alternating buy/sell every 2 minutes -> 16,000+ fills in ~33,000 bars)
        if not self.vars.in_pos:
            self.submit_order(self.create_order(self.asset, 10, Order.OrderSide.BUY))
            self.vars.in_pos = True
        else:
            self.submit_order(self.create_order(self.asset, 10, Order.OrderSide.SELL))
            self.vars.in_pos = False
        # Periodically inspect tracked orders/positions like real high-activity strategies do
        if self.vars.step % 25 == 0:
            _ = self.get_orders()
            _ = self.get_positions()


@contextmanager
def _without_backtesting_datasource_env():
    """Prevent external BACKTESTING_DATA_SOURCE env overrides from replacing the offline fixture."""
    saved = {}
    for var in ("BACKTESTING_DATA_SOURCE", "BACKTESTING_DATA_SOURCES"):
        if var in os.environ:
            saved[var] = os.environ.pop(var)
    try:
        yield
    finally:
        for var, val in saved.items():
            os.environ[var] = val


def _extract_parity_fingerprint(strat: Strategy) -> dict[str, Any]:
    broker = strat.broker
    # Fingerprint the COMPLETE untrimmed execution-event stream (broker._trade_event_log_df),
    # leaving broker._filled_orders retention trimming enabled during the run.
    trade_df = broker._trade_event_log_df
    fills = []
    if trade_df is not None and not trade_df.empty:
        for row in trade_df.to_dict(orient="records"):
            status = str(row.get("status") or "").lower()
            event_kind = str(row.get("event_kind") or "trade").lower()
            if event_kind != "trade" or status not in {"fill", "partial_fill", "filled"}:
                continue
            t_val = row.get("time")
            t_str = t_val.isoformat() if hasattr(t_val, "isoformat") else str(t_val)
            exp_val = row.get("asset.expiration")
            if exp_val is None or (isinstance(exp_val, float) and math.isnan(exp_val)) or pd.isna(exp_val):
                exp_str = None
            elif hasattr(exp_val, "isoformat"):
                exp_str = exp_val.isoformat()
            else:
                exp_str = str(exp_val)
            strike_val = row.get("asset.strike")
            strike_out = (
                None
                if (strike_val is None or pd.isna(strike_val))
                else repr(float(strike_val))
            )
            qty_val = row.get("filled_quantity")
            price_val = row.get("price")
            cost_val = row.get("trade_cost")
            fills.append(
                {
                    "time": t_str,
                    "symbol": row.get("symbol"),
                    "asset_type": str(row.get("asset.asset_type") or ""),
                    "strike": strike_out,
                    "right": str(row.get("asset.right") or ""),
                    "expiration": exp_str,
                    "side": str(row.get("side") or ""),
                    "status": status,
                    "qty": repr(float(qty_val)) if (qty_val is not None and not pd.isna(qty_val)) else None,
                    "price": repr(float(price_val)) if (price_val is not None and not pd.isna(price_val)) else None,
                    "trade_cost": repr(float(cost_val)) if (cost_val is not None and not pd.isna(cost_val)) else None,
                }
            )
    fills_hash = hashlib.sha256(json.dumps(fills, sort_keys=True).encode()).hexdigest()

    stats_rows = []
    for row in strat._stats_list:
        dt_val = row.get("datetime")
        dt_str = dt_val.isoformat() if hasattr(dt_val, "isoformat") else str(dt_val)
        pv = float(row.get("portfolio_value", 0.0) or 0.0)
        cash = float(row.get("cash", 0.0) or 0.0)
        stats_rows.append((dt_str, repr(pv), repr(cash)))
    equity_hash = hashlib.sha256(json.dumps(stats_rows).encode()).hexdigest()

    return {
        "iterations": int(getattr(strat.vars, "iterations", getattr(strat.vars, "step", 0))),
        "filled_order_count": len(fills),
        "fills_sha256": fills_hash,
        "stats_row_count": len(stats_rows),
        "equity_sha256": equity_hash,
        "start_portfolio_value": float(stats_rows[0][1]) if stats_rows else None,
        "mid_portfolio_value": float(stats_rows[len(stats_rows) // 2][1]) if stats_rows else None,
        "end_portfolio_value": float(stats_rows[-1][1]) if stats_rows else None,
        "end_cash": float(stats_rows[-1][2]) if stats_rows else None,
    }


def _select_trading_days(all_days: pd.DataFrame, num_days: int) -> pd.DataFrame:
    if type(num_days) is not int or num_days < 1 or num_days > len(all_days):
        raise ValueError(f"num_days must be between 1 and {len(all_days)}, got {num_days!r}")
    return all_days.iloc[:num_days]


def run_boss_benchmark(num_days: int, *, profile_out: str | None = None) -> dict[str, Any]:
    # Pick an exact NYSE trading-day window starting 2024-01-02
    all_days = get_trading_days(
        market="NYSE",
        start_date=NY_TZ.localize(dt.datetime(2024, 1, 2, 0, 0)),
        end_date=NY_TZ.localize(dt.datetime(2026, 2, 1, 0, 0)),
        tzinfo=NY_TZ,
    )
    selected_days = _select_trading_days(all_days, num_days)
    minute_index = _build_session_minute_index(selected_days)
    full_2yr_days = all_days.iloc[: min(504, len(all_days))]
    full_2yr_bars = len(_build_session_minute_index(full_2yr_days))
    start_dt = minute_index[0].to_pydatetime()
    end_dt = minute_index[-1].to_pydatetime()

    session_close_by_date: dict[dt.date, int] = {}
    for _, row in selected_days.iterrows():
        m_close = pd.Timestamp(row["market_close"]).tz_convert(NY_TZ)
        session_close_by_date[m_close.date()] = m_close.hour * 60 + m_close.minute

    gen_t0 = time.perf_counter()
    spy_df = _generate_gbm_ohlcv(minute_index, start_price=475.0, drift_annual=0.10, vol_annual=0.15, seed=101)
    spx_df = _generate_gbm_ohlcv(minute_index, start_price=4750.0, drift_annual=0.10, vol_annual=0.15, seed=101)
    vix_df = _generate_mean_reverting_vol_ohlcv(minute_index, mean_level=16.5, kappa=4.0, vol_of_vol=3.5, seed=202)
    vix1d_df = _generate_mean_reverting_vol_ohlcv(minute_index, mean_level=14.5, kappa=8.0, vol_of_vol=4.5, seed=303)

    # Daily OHLC frames for VixHelper (matching yfinance schema: Open/High/Low/Close)
    vix_daily = vix_df.resample("1D").agg({"open": "first", "high": "max", "low": "min", "close": "last"}).dropna()
    vix_daily.columns = ["Open", "High", "Low", "Close"]
    vix1d_daily = vix1d_df.resample("1D").agg({"open": "first", "high": "max", "low": "min", "close": "last"}).dropna()
    vix1d_daily.columns = ["Open", "High", "Low", "Close"]
    gen_elapsed = time.perf_counter() - gen_t0

    with tempfile.TemporaryDirectory(prefix="lumibot_boss_bench_") as tmp_dir:
        ds = OfflineBossAlpacaBacktesting(
            datetime_start=start_dt,
            datetime_end=end_dt,
            spy_df=spy_df,
            spx_df=spx_df,
            vix_df=vix_df,
            vix1d_df=vix1d_df,
            trading_days=selected_days,
            cache_dir=tmp_dir,
        )

        class _PrebuiltSource(OfflineBossAlpacaBacktesting):
            def __new__(cls, *args, **kwargs):
                return ds

            def __init__(self, *args, **kwargs):
                pass

        profiler = cProfile.Profile() if profile_out else None
        t0 = time.perf_counter()
        if profiler is not None:
            profiler.enable()
        try:
            with _without_backtesting_datasource_env():
                _results, strat = BossSpySpxIronCondorStrategy.run_backtest(
                    datasource_class=_PrebuiltSource,
                    backtesting_start=start_dt,
                    backtesting_end=end_dt,
                    budget=250_000.0,
                    risk_free_rate=0.045,
                    parameters={
                        "vix_daily_df": vix_daily,
                        "vix1d_daily_df": vix1d_daily,
                        "session_close_by_date": session_close_by_date,
                    },
                    show_plot=False,
                    show_tearsheet=False,
                    save_tearsheet=False,
                    show_indicators=False,
                    save_logfile=False,
                    save_stats_file=False,
                    show_progress_bar=False,
                    quiet_logs=True,
                    benchmark_asset=None,
                )
        finally:
            if profiler is not None:
                profiler.disable()
        elapsed = time.perf_counter() - t0

    fingerprint = _extract_parity_fingerprint(strat)
    top_cum = []
    top_tot = []
    if profiler is not None:
        profiler.dump_stats(profile_out)
        ps = pstats.Stats(profiler)
        for func, stat in sorted(ps.stats.items(), key=lambda kv: kv[1][3], reverse=True)[:20]:
            top_cum.append(
                {
                    "func": f"{os.path.basename(func[0])}:{func[1]}:{func[2]}",
                    "ncalls": stat[0],
                    "tottime": round(stat[2], 4),
                    "cumtime": round(stat[3], 4),
                }
            )
        for func, stat in sorted(ps.stats.items(), key=lambda kv: kv[1][2], reverse=True)[:20]:
            top_tot.append(
                {
                    "func": f"{os.path.basename(func[0])}:{func[1]}:{func[2]}",
                    "ncalls": stat[0],
                    "tottime": round(stat[2], 4),
                    "cumtime": round(stat[3], 4),
                }
            )

    actual_days = len(selected_days)
    return {
        "mode": f"boss_{actual_days}d",
        "trading_days": actual_days,
        "minute_bars": len(minute_index),
        "data_gen_seconds": round(gen_elapsed, 3),
        "backtest_seconds": round(elapsed, 3),
        "bars_per_second": round(len(minute_index) / max(elapsed, 1e-6), 1),
        "projected_2yr_seconds": round(elapsed * (float(full_2yr_bars) / max(len(minute_index), 1)), 2),
        "fingerprint": fingerprint,
        "top_cumtime": top_cum,
        "top_tottime": top_tot,
    }


def run_high_trade_benchmark(num_days: int = 45, *, profile_out: str | None = None) -> dict[str, Any]:
    """Run a 1M strategy generating 16,000+ filled orders to profile high-trade-count tracking."""
    all_days = get_trading_days(
        market="NYSE",
        start_date=NY_TZ.localize(dt.datetime(2024, 1, 2, 0, 0)),
        end_date=NY_TZ.localize(dt.datetime(2024, 6, 1, 0, 0)),
        tzinfo=NY_TZ,
    )
    selected_days = _select_trading_days(all_days, num_days)
    minute_index = _build_session_minute_index(selected_days)
    start_dt = minute_index[0].to_pydatetime()
    end_dt = minute_index[-1].to_pydatetime()

    spy_asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    spy_df = _generate_gbm_ohlcv(minute_index, start_price=475.0, drift_annual=0.08, vol_annual=0.14, seed=404)
    pandas_data = {spy_asset: Data(spy_asset, spy_df, timestep="minute")}

    profiler = cProfile.Profile() if profile_out else None
    t0 = time.perf_counter()
    if profiler is not None:
        profiler.enable()
    try:
        with _without_backtesting_datasource_env():
            _results, strat = HighTradeCountScalperStrategy.run_backtest(
                PandasDataBacktesting,
                start_dt,
                end_dt,
                pandas_data=pandas_data,
                budget=100_000.0,
                risk_free_rate=0.045,
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                save_stats_file=False,
                show_progress_bar=False,
                quiet_logs=True,
                benchmark_asset=None,
            )
    finally:
        if profiler is not None:
            profiler.disable()
    elapsed = time.perf_counter() - t0

    fingerprint = _extract_parity_fingerprint(strat)
    top_cum = []
    top_tot = []
    if profiler is not None:
        profiler.dump_stats(profile_out)
        ps = pstats.Stats(profiler)
        for func, stat in sorted(ps.stats.items(), key=lambda kv: kv[1][3], reverse=True)[:20]:
            top_cum.append(
                {
                    "func": f"{os.path.basename(func[0])}:{func[1]}:{func[2]}",
                    "ncalls": stat[0],
                    "tottime": round(stat[2], 4),
                    "cumtime": round(stat[3], 4),
                }
            )
        for func, stat in sorted(ps.stats.items(), key=lambda kv: kv[1][2], reverse=True)[:20]:
            top_tot.append(
                {
                    "func": f"{os.path.basename(func[0])}:{func[1]}:{func[2]}",
                    "ncalls": stat[0],
                    "tottime": round(stat[2], 4),
                    "cumtime": round(stat[3], 4),
                }
            )

    actual_days = len(selected_days)
    return {
        "mode": f"high_trades_{actual_days}d",
        "trading_days": actual_days,
        "minute_bars": len(minute_index),
        "backtest_seconds": round(elapsed, 3),
        "bars_per_second": round(len(minute_index) / max(elapsed, 1e-6), 1),
        "fingerprint": fingerprint,
        "top_cumtime": top_cum,
        "top_tottime": top_tot,
    }


def main():
    parser = argparse.ArgumentParser(description="Boss 1M SPY/SPX Iron Condor & High-Trade Benchmark")
    parser.add_argument("--mode", choices=["boss-quick", "boss-full", "high-trades"], default="boss-quick")
    parser.add_argument("--days", type=int, default=None, help="Override trading day count")
    parser.add_argument("--profile-out", type=str, default=None, help="Path to write cProfile .prof file")
    parser.add_argument("--json-out", type=str, default=None, help="Path to write JSON summary")
    args = parser.parse_args()

    try:
        if args.mode == "boss-quick":
            days = 21 if args.days is None else args.days
            summary = run_boss_benchmark(days, profile_out=args.profile_out)
        elif args.mode == "boss-full":
            days = 504 if args.days is None else args.days
            summary = run_boss_benchmark(days, profile_out=args.profile_out)
        else:
            days = 45 if args.days is None else args.days
            summary = run_high_trade_benchmark(days, profile_out=args.profile_out)
    except ValueError as exc:
        parser.error(str(exc))

    print(json.dumps(summary, indent=2))
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(summary, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
