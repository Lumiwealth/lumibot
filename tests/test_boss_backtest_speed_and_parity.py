"""Automated parity and regression tests for Wave 1A backtest hot-loop optimizations.

Every optimization is verified against its unoptimized reference algorithm for exact
result parity (bit-identical Greeks, trade-for-trade fills, equity curve, order tracking,
market input evidence, risk-free rates, and VIX/VIX1D lookups).
"""

import math
from datetime import datetime, timedelta
from decimal import Decimal

import numpy as np
import pandas as pd
import pytz

from lumibot.backtesting.backtesting_broker import BacktestingBroker
from lumibot.backtesting.market_input_evidence import MarketInputEvidence
from lumibot.components.vix_helper import VixHelper
from lumibot.entities import Asset, Order
from lumibot.tools import black_scholes
from lumibot.tools.yahoo_helper import YahooHelper
from lumibot.trading_builtins.safe_list import SafeList

NY_TZ = pytz.timezone("America/New_York")


def test_bs_iv_and_greeks_bit_identical_to_two_bs_calls():
    """Single-pass bs_iv_and_greeks must match BS(price) + BS(volatility) bit-for-bit."""
    spots = [100.0, 580.25, 5800.5]
    rates = [0.0, 4.35, 5.25]
    dtes = [0.125, 1.0, 7.0, 30.0]

    checked = 0
    for S in spots:
        for r in rates:
            for dte in dtes:
                for moneyness in (-0.06, -0.02, 0.0, 0.02, 0.06):
                    K = round(S * (1.0 + moneyness), 2)
                    # Generate a realistic option price using BS at 22% vol
                    ref_price_bs = black_scholes.BS([S, K, r, dte], volatility=22.0)
                    for is_call in (True, False):
                        opt_price = ref_price_bs.callPrice if is_call else ref_price_bs.putPrice
                        if opt_price is None or opt_price <= 0.01:
                            continue
                        opt_price = round(float(opt_price), 2)
                        fast = black_scholes.bs_iv_and_greeks(S, K, r, dte, opt_price, is_call)
                        assert fast is not None

                        if is_call:
                            iv_obj = black_scholes.BS([S, K, r, dte], callPrice=opt_price)
                        else:
                            iv_obj = black_scholes.BS([S, K, r, dte], putPrice=opt_price)
                        c_obj = black_scholes.BS([S, K, r, dte], volatility=iv_obj.impliedVolatility)
                        expected = dict(
                            implied_volatility=iv_obj.impliedVolatility,
                            delta=c_obj.callDelta if is_call else c_obj.putDelta,
                            option_price=c_obj.callPrice if is_call else c_obj.putPrice,
                            pv_dividend=None,
                            gamma=c_obj.gamma,
                            vega=c_obj.vega,
                            theta=c_obj.callTheta if is_call else c_obj.putTheta,
                            underlying_price=S,
                        )
                        for key, exp_val in expected.items():
                            got_val = fast[key]
                            if exp_val is None:
                                assert got_val is None, f"key={key} got={got_val}"
                            else:
                                assert got_val == exp_val, (
                                    f"Bit mismatch on {key} (S={S}, K={K}, r={r}, dte={dte}, "
                                    f"is_call={is_call}, px={opt_price}): got={got_val!r} exp={exp_val!r}"
                                )
                        checked += 1
    assert checked >= 150


def test_yahoo_risk_free_rate_searchsorted_matches_argmin_and_handles_dst(monkeypatch):
    """searchsorted lookup in YahooHelper.get_risk_free_rate must match abs(index - dt).argmin()."""
    dates = pd.date_range("2026-10-26", "2026-11-06", freq="D", tz="America/New_York")
    values = np.linspace(4.10, 4.60, len(dates))
    df = pd.DataFrame({"Close": values}, index=dates)

    YahooHelper._RISK_FREE_INDEX_CACHE = None
    monkeypatch.setattr(YahooHelper, "get_symbol_data", staticmethod(lambda *a, **kw: df))

    test_dts = [
        NY_TZ.localize(datetime(2026, 10, 20, 10, 0)),  # before start
        NY_TZ.localize(datetime(2026, 10, 26, 0, 0)),   # exact first midnight
        NY_TZ.localize(datetime(2026, 10, 28, 11, 59)), # just before noon tie
        NY_TZ.localize(datetime(2026, 10, 28, 12, 0)),  # exact noon tie (earlier index wins!)
        NY_TZ.localize(datetime(2026, 10, 28, 12, 1)),  # just after noon
        NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True),   # DST fall-back EDT
        NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=False),  # DST fall-back EST
        datetime(2026, 11, 1, 1, 30),                                # naive during DST fall-back
        NY_TZ.localize(datetime(2026, 11, 12, 15, 0)),  # after end
    ]

    for dt in test_dts:
        got = YahooHelper.get_risk_free_rate(dt=dt)
        dt_cmp = pd.Timestamp(dt)
        if dt_cmp.tzinfo is None:
            dt_cmp = dt_cmp.tz_localize("America/New_York", ambiguous=True, nonexistent="shift_forward")
        else:
            dt_cmp = dt_cmp.tz_convert("America/New_York")
        expected_idx = int(np.abs(df.index - dt_cmp).argmin())
        expected = float(df["Close"].iloc[expected_idx]) / 100.0
        assert got == expected, f"Mismatch at {dt}: got={got} expected={expected}"


def test_vix_helper_searchsorted_parity_and_dst_safety():
    """VixHelper numpy searchsorted lookups match pandas boolean filtering and survive DST transitions."""
    start = NY_TZ.localize(datetime(2026, 10, 31, 9, 30))
    idx = pd.date_range(start=start, periods=3000, freq="min")
    vix_vals = 15.0 + 0.001 * np.arange(len(idx))
    vix1d_vals = 12.0 + 0.002 * np.arange(len(idx))
    gvz_vals = 18.0 + 0.0005 * np.arange(len(idx))

    vix_df = pd.DataFrame({"Open": vix_vals - 0.1, "Close": vix_vals}, index=idx)
    vix1d_df = pd.DataFrame({"Open": vix1d_vals - 0.1, "Close": vix1d_vals}, index=idx)
    gvz_df = pd.DataFrame({"Open": gvz_vals - 0.1, "Close": gvz_vals}, index=idx)

    class _StubStrategy:
        def __init__(self, dt):
            self._dt = dt

        def get_datetime(self):
            return self._dt

        def add_marker(self, *a, **kw):
            pass

        def log_message(self, *a, **kw):
            pass

    helper = VixHelper(_StubStrategy(start))
    now_local = datetime.now()
    helper.historical_vix = vix_df
    helper.last_historical_vix_update = now_local
    helper.historical_vix_1d = vix1d_df
    helper.last_historical_vix_1d_update = now_local
    helper.historical_gvz = gvz_df
    helper.last_historical_gvz_update = now_local

    probe_dts = [
        idx[0] - timedelta(minutes=5),                          # before start -> None
        idx[0],                                                 # exact start
        idx[150] + timedelta(seconds=30),                       # between bars
        NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True),   # DST fall-back EDT
        NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=False),  # DST fall-back EST
        datetime(2026, 11, 1, 1, 30),                           # naive DST fall-back
        datetime(2026, 3, 8, 2, 30),                            # naive DST spring-forward
        idx[-1] + timedelta(hours=2),                           # after end
    ]

    for dt in probe_dts:
        for use_open in (False, True):
            col = "Open" if use_open else "Close"
            got_vix = helper.get_vix_value(dt, use_open=use_open)
            got_vix1d = helper.get_vix_1d_value(dt, use_open=use_open)
            got_gvz = helper.get_gvz_value(dt, use_open=use_open)

            ts = pd.Timestamp(dt)
            if ts.tzinfo is None:
                ts = ts.tz_localize(NY_TZ, ambiguous=True, nonexistent="shift_forward")
            else:
                ts = ts.tz_convert(NY_TZ)

            series_checks = (
                ("vix", got_vix, vix_df),
                ("vix1d", got_vix1d, vix1d_df),
                ("gvz", got_gvz, gvz_df),
            )
            for name, got, frame in series_checks:
                target_ts = ts if use_open else (ts - timedelta(days=1))
                sub = frame.loc[frame.index <= target_ts]
                if sub.empty:
                    assert got == (1000 if name in ("vix1d", "gvz") else None)
                else:
                    assert got == float(sub[col].iloc[-1])

    # Window lookup parity (get_vix_values / get_gvz_values)
    w_end = idx[-10]
    got_vix_win = helper.get_vix_values(w_end, window=1)
    nearest_vix = vix_df.index.asof(w_end - timedelta(days=1))
    exp_vix_win = vix_df.loc[nearest_vix - timedelta(days=1) : nearest_vix]["Close"].tolist()
    assert got_vix_win == exp_vix_win

    got_gvz_win = helper.get_gvz_values(w_end, window=1)
    nearest_gvz = gvz_df.index.asof(w_end - timedelta(days=1))
    exp_gvz_win = gvz_df.loc[nearest_gvz - timedelta(days=1) : nearest_gvz]["Close"].tolist()
    assert got_gvz_win == exp_gvz_win


def test_broker_tracked_orders_incremental_fifo_index_parity():
    """Incremental FIFO bucket index must match brute-force scan across append, trim_to_last, and remove."""
    broker = object.__new__(BacktestingBroker)
    from threading import RLock

    broker._lock = RLock()
    broker._unprocessed_orders = SafeList(broker._lock)
    broker._new_orders = SafeList(broker._lock)
    broker._partially_filled_orders = SafeList(broker._lock)
    broker._filled_orders = SafeList(broker._lock)
    broker._error_orders = SafeList(broker._lock)
    broker._canceled_orders = SafeList(broker._lock)
    broker._placeholder_orders = SafeList(broker._lock)
    broker._tracked_orders_cache_key = None
    broker._tracked_orders_cache_value = []
    broker._tracked_orders_filter_cache = {}

    assets = [Asset("SPY", "stock"), Asset("QQQ", "stock"), Asset("IWM", "stock")]
    strategies = ["strat_a", "strat_b"]

    def _brute(strategy_name, asset_obj):
        return [
            o
            for o in broker._tracked_orders
            if (strategy_name is None or o.strategy == strategy_name)
            and (asset_obj is None or o.asset == asset_obj)
        ]

    def _assert_all_queries_match():
        for s in [None, *strategies]:
            for a in [None, *assets]:
                got = broker.get_tracked_orders(strategy=s, asset=a)
                exp = _brute(s, a)
                assert got == exp, f"Mismatch for strategy={s}, asset={a}: len {len(got)} vs {len(exp)}"

    # Phase 1: monotonic appends past the 32-item index threshold (120 orders)
    for i in range(120):
        o = Order(strategies[i % 2], assets[i % 3], 1, "buy")
        o.identifier = f"ord-{i}"
        broker._filled_orders.append(o)
    _assert_all_queries_match()

    # Phase 2: trim_to_last (FIFO front-trim, simulating periodic cleanup) + more appends
    removed = broker._filled_orders.trim_to_last(80)
    assert removed == 40
    for i in range(120, 160):
        o = Order(strategies[i % 2], assets[i % 3], 1, "sell")
        o.identifier = f"ord-{i}"
        broker._filled_orders.append(o)
    _assert_all_queries_match()

    # Phase 3: non-FIFO middle removal (forces clean rebuild)
    broker._filled_orders.remove("ord-100", key="identifier")
    broker._new_orders.append(Order("strat_a", assets[0], 5, "buy"))
    _assert_all_queries_match()

    # Phase 4: trim to 0 then repopulate
    broker._filled_orders.trim_to_last(0)
    _assert_all_queries_match()
    for i in range(200, 250):
        o = Order(strategies[i % 2], assets[i % 3], 2, "buy")
        o.identifier = f"ord-{i}"
        broker._filled_orders.append(o)
    _assert_all_queries_match()


def test_market_input_evidence_deferred_last_price_buffering_exact_parity():
    """Deferred batched record_last_price() must produce 100% identical observations to unbuffered mode."""
    spy = Asset("SPY", "stock")
    spx = Asset("SPX", "index")
    usd = Asset("USD", "forex")
    base_dt = NY_TZ.localize(datetime(2026, 6, 1, 9, 30))

    def _run_sequence(use_deferred: bool, *, max_obs=None, max_bytes=None):
        ev = MarketInputEvidence(max_observations=max_obs)
        if max_bytes is not None:
            ev.max_last_price_bytes = max_bytes

        def _body():
            for i in range(50):
                dt = base_dt + timedelta(minutes=i)
                ev.record_last_price(asset=spy, quote=usd, exchange=None, when=dt, value=550.0 + i * 0.1)
                # Duplicate same-clock read for SPY
                ev.record_last_price(asset=spy, quote=usd, exchange=None, when=dt, value=550.0 + i * 0.1)
                # Second distinct asset at same clock
                ev.record_last_price(asset=spx, quote=usd, exchange=None, when=dt, value=5500.0 + i)
                # Duplicate of first asset after intervening asset at SAME clock!
                ev.record_last_price(asset=spy, quote=usd, exchange=None, when=dt, value=550.0 + i * 0.1)
            # Out-of-order replay of an earlier timestamp (must deduplicate identically!)
            ev.record_last_price(asset=spy, quote=usd, exchange=None, when=base_dt, value=550.0)
            # Decimal value + None value
            t_end = base_dt + timedelta(minutes=60)
            ev.record_last_price(asset=spy, quote=usd, exchange=None, when=t_end, value=Decimal("560.25"))
            ev.record_last_price(asset=spx, quote=usd, exchange=None, when=t_end, value=None)

        if use_deferred:
            with ev.deferred_commits():
                _body()
                # Mid-deferred random-access read must flush and match!
                mid_len = len(ev.observations)
                mid_last = ev.observations[mid_len - 1] if mid_len else None
        else:
            _body()
            mid_len = len(ev.observations)
            mid_last = ev.observations[mid_len - 1] if mid_len else None

        obs = list(ev.observations)
        state = (len(obs), obs, set(ev.incomplete), ev._last_price_payload_bytes, mid_len, mid_last)
        ev.close()
        return state

    # 1. Unlimited run
    assert _run_sequence(True) == _run_sequence(False)
    # 2. Observation limit hit
    assert _run_sequence(True, max_obs=25) == _run_sequence(False, max_obs=25)
    # 3. Byte limit hit
    assert _run_sequence(True, max_bytes=4096) == _run_sequence(False, max_bytes=4096)


def test_boss_1m_iron_condor_exact_parity_fingerprint():
    """5-day offline Boss 1M SPY+SPX Iron Condor backtest must run cleanly and match deterministic parity."""
    import importlib.util
    from pathlib import Path

    script_path = Path(__file__).resolve().parents[1] / "scripts" / "benchmark_boss_1m_iron_condor.py"
    spec = importlib.util.spec_from_file_location("benchmark_boss_1m_iron_condor", script_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)

    run1 = mod.run_boss_benchmark(5, profile_out=None)
    run2 = mod.run_boss_benchmark(5, profile_out=None)

    assert run1["fingerprint"] == run2["fingerprint"]
    # Reference oracle verified bit-identical against pre-Wave-1A baseline (origin/dev + 4.6.114):
    assert run1["fingerprint"]["fills_sha256"] == "060d2682f91d641ef4be8f58d437374927e34965fd38ec01fc3ec5533ad0c57c"
    assert run1["fingerprint"]["equity_sha256"] == "1fcec2e5ce0b27a3a191fce18547a75000decdbd83bea468cf438ec27e80ad5b"
    assert run1["fingerprint"]["iterations"] == 1930
    assert run1["fingerprint"]["filled_order_count"] == 80
    assert math.isfinite(run1["fingerprint"]["end_portfolio_value"])
    assert run1["fingerprint"]["end_portfolio_value"] > 0


# ---------------------------------------------------------------------------
# CodeRabbit review regression tests (resolution safety, cache invalidation,
# option pair normalization, quote/fallback fidelity, and benchmark hygiene)
# ---------------------------------------------------------------------------


def test_alpaca_option_tuple_pair_uses_option_mark_path_and_us_index_resolution():
    """(option, USD) pair must match bare option mark logic, and datetime64[us] indexes must align to ns."""
    from datetime import date as _date

    from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting

    src = object.__new__(AlpacaBacktesting)
    src._timestep = "minute"
    src.market = "NYSE"
    src.tzinfo = NY_TZ
    src._other_source_routes = {}
    src._data_store = {}
    src._data_datetime_start = NY_TZ.localize(datetime(2026, 6, 1, 9, 30))
    src._data_datetime_end = NY_TZ.localize(datetime(2026, 6, 1, 16, 0))
    src._auto_adjust = True
    src._remove_incomplete_current_bar = False
    src.LUMIBOT_DEFAULT_QUOTE_ASSET = Asset("USD", "forex")

    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=_date(2026, 6, 19), strike=500.0, right="CALL")
    usd = Asset("USD", "forex")
    # Build microsecond-resolution index with 09:30 trade (open 1.50, close 1.55) and NO 09:31 trade.
    idx_us = pd.DatetimeIndex(
        [NY_TZ.localize(datetime(2026, 6, 1, 9, 30)), NY_TZ.localize(datetime(2026, 6, 1, 9, 32))]
    ).as_unit("us")
    opt_df = pd.DataFrame(
        {"open": [1.50, 1.70], "high": [1.60, 1.75], "low": [1.45, 1.65], "close": [1.55, 1.72], "volume": [10.0, 10.0]},
        index=idx_us,
    )
    key = src._get_asset_key(base_asset=opt, quote_asset=usd, timestep="minute")
    src._data_store[key] = opt_df

    # At 09:30: open of current bar (1.50) — must NOT look ahead to 09:32 under datetime64[us]
    src._datetime = NY_TZ.localize(datetime(2026, 6, 1, 9, 30))
    assert src.get_last_price(opt) == 1.50
    assert src.get_last_price((opt, usd)) == 1.50

    # At 09:31 (no trade): prior trade's close (1.55) for BOTH bare Asset and (opt, usd) tuple!
    src._datetime = NY_TZ.localize(datetime(2026, 6, 1, 9, 31))
    assert src.get_last_price(opt) == 1.55
    assert src.get_last_price((opt, usd)) == 1.55


def test_backtesting_broker_calendar_reset_and_us_index_fill_and_bars_match_now():
    """Calendar replacement clears session bounds; datetime64[us] works in _bars_match_now and fill search."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    # 1. Calendar replacement clears _time_to_close_session_bounds
    t_open = NY_TZ.localize(datetime(2026, 6, 1, 9, 30))
    t_close_full = NY_TZ.localize(datetime(2026, 6, 1, 16, 0))
    t_close_early = NY_TZ.localize(datetime(2026, 6, 1, 13, 0))
    ds = PandasDataBacktesting(datetime_start=t_open, datetime_end=t_close_full, pandas_data={})
    broker = BacktestingBroker(data_source=ds)
    broker.initialize_market_calendars(pd.DataFrame({"market_open": [t_open]}, index=pd.DatetimeIndex([t_close_full])))
    broker._update_datetime(NY_TZ.localize(datetime(2026, 6, 1, 12, 0)))
    assert broker.get_time_to_close() == 4 * 3600
    # Replace calendar with 13:00 early close; cached 16:00 session bounds must be invalidated!
    broker.initialize_market_calendars(pd.DataFrame({"market_open": [t_open]}, index=pd.DatetimeIndex([t_close_early])))
    broker._update_datetime(NY_TZ.localize(datetime(2026, 6, 1, 12, 1)))
    assert broker.get_time_to_close() == 59 * 60

    # 2. _bars_match_now on datetime64[us] index matches _bar_matches_now
    t_0959 = NY_TZ.localize(datetime(2026, 6, 1, 9, 59))
    t_1000 = NY_TZ.localize(datetime(2026, 6, 1, 10, 0))
    t_1006 = NY_TZ.localize(datetime(2026, 6, 1, 10, 6))
    broker._datetime = t_1000
    ds._datetime = t_1000
    idx_us = pd.DatetimeIndex([t_0959, t_1000, t_1006]).as_unit("us")
    mask = broker._bars_match_now(idx_us)
    assert list(mask) == [False, True, False]

    # 3. Pandas stop order reaching fill search with datetime64[us] index (09:59 and 10:06) at 10:00
    # must reject 10:06 (outside 5-minute window) and use 09:59 past-bar fallback!
    from types import SimpleNamespace

    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    usd = Asset("USD", "forex")
    idx_gap_us = pd.DatetimeIndex([t_0959, t_1006]).as_unit("us")
    df_gap = pd.DataFrame(
        {"open": [100.0, 90.0], "high": [101.0, 91.0], "low": [99.0, 89.0], "close": [100.5, 90.5], "volume": [100.0, 100.0]},
        index=idx_gap_us,
    )
    ds2 = PandasDataBacktesting(
        datetime_start=t_0959,
        datetime_end=t_1006,
        pandas_data={(spy, usd): Data(spy, df_gap, timestep="minute", quote=usd)},
    )
    broker2 = BacktestingBroker(data_source=ds2)
    broker2._datetime = t_1000
    ds2._datetime = t_1000
    # Provide the raw us-resolution DataFrame directly via get_historical_prices_between_dates
    # to guarantee the fill search receives the exact datetime64[us] index without repair upcast.
    stub_bars = SimpleNamespace(df=df_gap)
    ds2.get_historical_prices_between_dates = lambda *a, **k: stub_bars
    stub_strat = SimpleNamespace(
        name="test_strat",
        log_message=lambda *a, **k: None,
        get_position=lambda *a, **k: None,
        cash=100_000.0,
        _quote_asset=usd,
        quote_asset=usd,
        buy_trading_fees=[],
        sell_trading_fees=[],
    )
    # Stop sell triggered at 95: 09:59 low is 99 (does NOT trigger), 10:06 low is 89 (would falsely trigger if picked!)
    stop_order = Order("test_strat", spy, 1, Order.OrderSide.SELL, order_type=Order.OrderType.STOP, stop_price=95.0, quote=usd)
    broker2._new_orders.append(stop_order)
    broker2.process_pending_orders(strategy=stub_strat)
    assert not stop_order.is_filled(), "10:06 bar outside 5-min window must not trigger a 10:00 stop order on us index"


def test_backtesting_broker_quote_cache_invalidates_on_same_key_data_replacement():
    """Replacing a Data object under an existing _data_store key on the same bar invalidates cached quotes."""
    from lumibot.entities import Quote

    class _StubSource:
        SOURCE = "IBKR"
        _timestep = "minute"

        def __init__(self):
            self._data_store = {}
            self._calls = 0

        def get_quote(self, asset, quote=None, exchange=None):
            self._calls += 1
            data_obj = self._data_store.get((asset, quote, "day"))
            return Quote(asset=asset, price=data_obj.val if data_obj is not None else None)

    class _Box:
        def __init__(self, val):
            self.val = val

    src = _StubSource()
    broker = object.__new__(BacktestingBroker)
    broker.data_source = src
    broker._datetime = NY_TZ.localize(datetime(2026, 6, 1, 10, 0))
    broker._suppress_synthetic_option_quote = False

    asset = Asset("AAPL", "stock")
    quote = Asset("USD", "forex")
    src._data_store[(asset, quote, "day")] = _Box(100.0)

    q1 = broker.get_quote(asset, quote=quote)
    q2 = broker.get_quote(asset, quote=quote)
    assert q1.price == 100.0 and q2.price == 100.0
    assert src._calls == 1  # cached while backing Data object unchanged

    # Replace backing Data object in place under the SAME key (store len unchanged!)
    src._data_store[(asset, quote, "day")] = _Box(105.0)
    q3 = broker.get_quote(asset, quote=quote)
    assert q3.price == 105.0
    assert src._calls == 2


def test_broker_invalidate_order_caches_clears_bucket_filter_indexes_after_multileg_asset_update():
    """Mutating a multileg parent's asset + _invalidate_order_caches must rebuild bucket asset indexes."""
    from threading import RLock

    broker = object.__new__(BacktestingBroker)
    broker._lock = RLock()
    broker._unprocessed_orders = SafeList(broker._lock)
    broker._new_orders = SafeList(broker._lock)
    broker._partially_filled_orders = SafeList(broker._lock)
    broker._filled_orders = SafeList(broker._lock)
    broker._error_orders = SafeList(broker._lock)
    broker._canceled_orders = SafeList(broker._lock)
    broker._placeholder_orders = SafeList(broker._lock)
    broker._tracked_orders_cache_key = None
    broker._tracked_orders_cache_value = []
    broker._tracked_orders_filter_cache = {}
    broker._active_tracked_orders_filter_cache = {}

    old_asset = Asset("SPY", "stock")
    new_asset = Asset("SPY_ML", "multileg")
    for i in range(40):
        o = Order("s1", old_asset, 1, "buy")
        o.identifier = f"ord-{i}"
        broker._filled_orders.append(o)
    parent = broker._filled_orders.get_list()[0]
    assert len(broker.get_tracked_orders(asset=old_asset)) == 40
    assert len(broker.get_tracked_orders(asset=new_asset)) == 0

    # Replace asset in place without modifying bucket revision/len, then invalidate caches
    parent.asset = new_asset
    broker._invalidate_order_caches()
    assert len(broker.get_tracked_orders(asset=new_asset)) == 1
    assert len(broker.get_tracked_orders(asset=old_asset)) == 39


def test_options_helper_respects_subclass_and_instance_get_quote_overrides():
    """AlpacaBacktesting subclass get_quote overrides stay on quote path; empty instance overrides keep fallback."""
    from datetime import date as _date

    from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting
    from lumibot.components.options_helper import OptionsHelper
    from lumibot.entities import Quote
    from lumibot.strategies.strategy import Strategy

    class _CustomQuoteAlpaca(AlpacaBacktesting):
        def get_quote(self, asset, quote=None, exchange=None, snapshot_only=False, **kwargs):
            return Quote(asset=asset, bid=2.0, ask=4.0, price=3.0)

        def get_last_price(self, asset, quote=None, exchange=None):
            return 1.0

    class _DummyStrat(Strategy):
        def __init__(self, broker):
            self.broker = broker
            self._dt = NY_TZ.localize(datetime(2026, 6, 1, 10, 0))

        def get_datetime(self):
            return self._dt

        def log_message(self, *a, **k):
            pass

        def get_greeks(self, asset, underlying_price=None, asset_price=None):
            return {"delta": float(asset_price) * 0.1}

    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=_date(2026, 6, 19), strike=500.0, right="CALL")
    underlying = Asset("SPY", asset_type=Asset.AssetType.STOCK)

    # 1. Subclass class-level get_quote override -> must return quote mid 3.0, NOT last_price 1.0
    src_sub = object.__new__(_CustomQuoteAlpaca)
    broker1 = type("_B", (), {"IS_BACKTESTING_BROKER": True, "option_source": src_sub, "data_source": src_sub})()
    strat1 = _DummyStrat(broker1)
    oh1 = OptionsHelper(strat1)
    mark, bid, ask = oh1._get_option_mark_from_quote(opt, snapshot=True)
    assert mark == 3.0 and bid == 2.0 and ask == 4.0

    # 2. Instance-level source.get_quote returning empty quote -> must STILL fall back to strategy.get_last_price
    src_inst = object.__new__(AlpacaBacktesting)
    src_inst.get_quote = lambda asset, quote=None, exchange=None, snapshot_only=False, **kw: Quote(asset=asset, price=None)
    broker2 = type(
        "_B2",
        (),
        {
            "IS_BACKTESTING_BROKER": True,
            "option_source": src_inst,
            "data_source": src_inst,
            "get_last_price": lambda self, asset, **kw: 2.5,
        },
    )()
    strat2 = _DummyStrat(broker2)
    strat2.get_last_price = lambda asset, **kw: 2.5
    oh2 = OptionsHelper(strat2)
    delta = oh2.get_delta_for_strike(underlying, 500.0, 500.0, _date(2026, 6, 19), "call")
    assert delta == 0.25


def test_vix_helper_and_yahoo_rfr_microsecond_index_parity_and_yahoo_cache_isolation(tmp_path, monkeypatch):
    """us and ns indexes give identical VIX/RFR results; Yahoo cache isolates mutating callers and bounds writes."""
    # 1. VixHelper us vs ns parity
    start = NY_TZ.localize(datetime(2026, 10, 1, 9, 30))
    idx_ns = pd.date_range(start=start, periods=10, freq="D").as_unit("ns")
    idx_us = idx_ns.as_unit("us")
    vals = np.linspace(15.0, 24.0, len(idx_ns))

    class _StubS:
        def get_datetime(self):
            return idx_ns[2]

    h_ns, h_us = VixHelper(_StubS()), VixHelper(_StubS())
    h_ns.historical_vix = pd.DataFrame({"Open": vals, "Close": vals + 0.5}, index=idx_ns)
    h_us.historical_vix = pd.DataFrame({"Open": vals, "Close": vals + 0.5}, index=idx_us)
    now_local = datetime.now()
    h_ns.last_historical_vix_update = now_local
    h_us.last_historical_vix_update = now_local
    assert h_us.get_vix_value(idx_ns[1], use_open=True) == h_ns.get_vix_value(idx_ns[1], use_open=True) == vals[1]
    assert h_us.get_vix_values(idx_ns[5], window=3) == h_ns.get_vix_values(idx_ns[5], window=3)

    # 2. YahooHelper.get_risk_free_rate us vs ns parity
    irx_dates_us = pd.DatetimeIndex([NY_TZ.localize(datetime(2026, 8, d)) for d in (3, 4, 5)]).as_unit("us")
    irx_df_us = pd.DataFrame({"Close": [4.10, 4.20, 4.30]}, index=irx_dates_us)
    YahooHelper._RISK_FREE_INDEX_CACHE = None
    monkeypatch.setattr(YahooHelper, "get_symbol_data", staticmethod(lambda *a, **k: irx_df_us))
    assert YahooHelper.get_risk_free_rate(dt=NY_TZ.localize(datetime(2026, 8, 4, 10, 0))) == 4.20 / 100

    # 3. YahooHelper pickle & formatted caches isolate mutating callers + bound writes
    monkeypatch.setattr(YahooHelper, "LUMIBOT_YAHOO_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(YahooHelper, "CACHING_ENABLED", True)
    YahooHelper._PICKLE_MEM_CACHE.clear()
    YahooHelper._FORMATTED_DF_CACHE.clear()

    raw_df = pd.DataFrame(
        {
            "Open": [10.0],
            "High": [11.0],
            "Low": [9.0],
            "Close": [10.5],
            "Adj Close": [10.2],
            "Adj Open": [9.7],
            "Adj High": [10.7],
            "Adj Low": [8.7],
        },
        index=pd.DatetimeIndex([NY_TZ.localize(datetime(2026, 8, 4))]),
    )
    # Without Adj Open/High/Low, format_df(False) previously returned the raw frame directly!
    raw_min_df = pd.DataFrame(
        {"Open": [10.0], "High": [11.0], "Low": [9.0], "Close": [10.5], "Adj Close": [10.2]},
        index=pd.DatetimeIndex([NY_TZ.localize(datetime(2026, 8, 4))]),
    )
    YahooHelper.dump_pickle_file("MUTTEST", "1d", raw_min_df)
    unadj = YahooHelper.format_df(YahooHelper.check_pickle_file("MUTTEST", "1d").data, auto_adjust=False)
    del unadj["Adj Close"]  # Simulates YahooData._append_data() mutation
    again = YahooHelper.check_pickle_file("MUTTEST", "1d").data
    assert "Adj Close" in again.columns, "Caller mutation must never corrupt _PICKLE_MEM_CACHE"

    # Bounded write eviction
    monkeypatch.setattr(YahooHelper, "_PICKLE_MEM_CACHE_MAX", 3)
    YahooHelper._PICKLE_MEM_CACHE.clear()
    for i in range(6):
        YahooHelper.dump_pickle_file(f"BOUND{i}", "1d", raw_df)
    assert len(YahooHelper._PICKLE_MEM_CACHE) <= 3


def test_data_intraday_bar_state_exact_nanoseconds_for_python_datetime():
    """Aware Python datetime with microseconds must preserve exact nanoseconds in _intraday_bar_state."""
    from datetime import timezone as _tz

    from lumibot.entities.data import _intraday_bar_state

    dt_start = datetime(2026, 1, 5, 14, 30, 0, 2, tzinfo=_tz.utc)
    ts_start = pd.Timestamp(dt_start)
    idx = pd.DatetimeIndex([ts_start, ts_start + pd.Timedelta(minutes=1)])
    idx_ns = idx.as_unit("ns").asi8
    owner = type("_O", (), {})()

    # Exact bar start must classify as "forming" for BOTH Python datetime and pd.Timestamp
    assert _intraday_bar_state(idx_ns, 0, dt_start, timestep="minute", index_tz=_tz.utc, cache_owner=owner) == "forming"
    assert _intraday_bar_state(idx_ns, 0, ts_start, timestep="minute", index_tz=_tz.utc, cache_owner=owner) == "forming"
    # After bar completes (on bar 1 start -> bar 1 forming; bar 1 + 1min -> bar 1 closed)
    dt_closed = datetime(2026, 1, 5, 14, 32, 0, 2, tzinfo=_tz.utc)
    assert _intraday_bar_state(idx_ns, 1, dt_closed, timestep="minute", index_tz=_tz.utc, cache_owner=owner) == "closed"


def test_strategy_risk_free_rate_cache_tie_breaking_and_dst_shift(monkeypatch):
    """Strategy.risk_free_rate keeps 12:00:00 tie with morning and shifts midpoint on DST days."""
    import lumibot.strategies.strategy as strat_mod
    from lumibot.strategies.strategy import Strategy

    calls = []

    def fake_rfr(dt=None):
        calls.append(dt)
        # Mirror YahooHelper.get_risk_free_rate nearest-midnight rule with <= tie to earlier midnight
        ts = pd.Timestamp(dt).tz_convert(NY_TZ)
        d0 = pd.Timestamp(NY_TZ.localize(datetime(ts.year, ts.month, ts.day)))
        d1 = pd.Timestamp(NY_TZ.localize(datetime(ts.year, ts.month, ts.day) + timedelta(days=1)))
        return 0.04 if abs(ts - d0) <= abs(d1 - ts) else 0.05

    monkeypatch.setattr(strat_mod, "get_risk_free_rate", fake_rfr)

    strat = object.__new__(Strategy)
    strat._risk_free_rate = None
    strat.is_backtesting = True
    current = [NY_TZ.localize(datetime(2026, 6, 1, 12, 0, 0))]
    strat.get_datetime = lambda: current[0]

    # Exact 12:00:00 tie -> earlier date (0.04); 12:00:01 -> later date (0.05)!
    assert strat.risk_free_rate == 0.04
    current[0] = NY_TZ.localize(datetime(2026, 6, 1, 12, 0, 1))
    assert strat.risk_free_rate == 0.05
    # Subsequent afternoon minutes reuse cache without extra calls
    calls_before = len(calls)
    current[0] = NY_TZ.localize(datetime(2026, 6, 1, 14, 0, 0))
    assert strat.risk_free_rate == 0.05
    assert len(calls) == calls_before

    # DST fall-back day (2026-11-01, 25h day -> midpoint is 11:30:00 EST)
    current[0] = NY_TZ.localize(datetime(2026, 11, 1, 11, 30, 0), is_dst=False)
    assert strat.risk_free_rate == 0.04
    current[0] = NY_TZ.localize(datetime(2026, 11, 1, 11, 30, 1), is_dst=False)
    assert strat.risk_free_rate == 0.05

    # DST spring-forward day (2026-03-08, 23h day -> midpoint is 12:30:00 EDT)
    current[0] = NY_TZ.localize(datetime(2026, 3, 8, 12, 30, 0), is_dst=True)
    assert strat.risk_free_rate == 0.04
    current[0] = NY_TZ.localize(datetime(2026, 3, 8, 12, 30, 1), is_dst=True)
    assert strat.risk_free_rate == 0.05


def test_market_input_evidence_iso_cache_distinguishes_dst_folds():
    """Distinct ZoneInfo DST fold occurrences compare equal in Python but must record both ISO timestamps."""
    from zoneinfo import ZoneInfo

    ny_zi = ZoneInfo("America/New_York")
    t0 = datetime(2026, 11, 1, 1, 30, tzinfo=ny_zi, fold=0)
    t1 = datetime(2026, 11, 1, 1, 30, tzinfo=ny_zi, fold=1)
    assert t0 == t1  # Python PEP 495 equality ignores fold!
    assert t0.isoformat() != t1.isoformat()

    ev = MarketInputEvidence()
    spy = Asset("SPY", "stock")
    usd = Asset("USD", "forex")
    ev.record_last_price(asset=spy, quote=usd, exchange=None, when=t0, value=500.0)
    ev.record_last_price(asset=spy, quote=usd, exchange=None, when=t1, value=500.0)
    obs = list(ev.observations)
    ev.close()
    assert len(obs) == 2
    assert obs[0]["observedAt"] == t0.isoformat()
    assert obs[1]["observedAt"] == t1.isoformat()


def test_boss_benchmark_harness_hygiene_env_override_cache_isolation_and_days_validation(monkeypatch):
    """Benchmark ignores BACKTESTING_DATA_SOURCE, validates --days, and keeps synthetic chains in memory."""
    import importlib.util
    from pathlib import Path

    script_path = Path(__file__).resolve().parents[1] / "scripts" / "benchmark_boss_1m_iron_condor.py"
    spec = importlib.util.spec_from_file_location("benchmark_boss_1m_iron_condor", script_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)

    # 1. BACKTESTING_DATA_SOURCE=polygon must NOT hijack the offline benchmark
    monkeypatch.setenv("BACKTESTING_DATA_SOURCE", "polygon")
    res = mod.run_boss_benchmark(2, profile_out=None)
    assert res["trading_days"] == 2
    assert res["fingerprint"]["iterations"] > 700

    # 2. Invalid --days values must raise ValueError
    import pytest

    for bad_days in (0, -1, 1000):
        with pytest.raises(ValueError, match="num_days"):
            mod.run_boss_benchmark(bad_days)


def test_yahoo_format_df_reflects_in_place_caller_mutation():
    """Public YahooHelper.format_df must never return stale memoized values after in-place input mutation."""
    from lumibot.tools.yahoo_helper import YahooHelper

    YahooHelper._FORMATTED_DF_CACHE.clear()
    df = pd.DataFrame(
        {
            "Open": [10.0],
            "High": [11.0],
            "Low": [9.0],
            "Close": [10.5],
            "Adj Close": [10.2],
            "Adj Open": [9.7],
            "Adj High": [10.7],
            "Adj Low": [8.7],
        },
        index=pd.DatetimeIndex([NY_TZ.localize(datetime(2026, 8, 4))]),
    )
    first = YahooHelper.format_df(df, auto_adjust=False)
    assert float(first["Close"].iloc[0]) == 10.5

    df["Close"] = 20.5
    second = YahooHelper.format_df(df, auto_adjust=False)
    assert float(second["Close"].iloc[0]) == 20.5

    first_adj = YahooHelper.format_df(df, auto_adjust=True)
    assert float(first_adj["Close"].iloc[0]) == 10.2

    df["Adj Close"] = 22.2
    second_adj = YahooHelper.format_df(df, auto_adjust=True)
    assert float(second_adj["Close"].iloc[0]) == 22.2


def test_broker_sync_multileg_asset_mutation_invalidates_filter_caches():
    """In-place multileg asset updates during order sync must invalidate all tracked-order filter caches."""
    from lumibot.brokers.broker import Broker
    from lumibot.entities import Order

    class _DummySyncBroker(Broker):
        def _get_balances_at_broker(self, quote_asset, strategy):
            return (0.0, 0.0, 0.0)

        def _get_stream_object(self):
            return None

        def _modify_order(self, order, limit_price=None, stop_price=None):
            pass

        def _parse_broker_order(self, response, strategy_name, strategy_object=None):
            return None

        def _pull_broker_all_orders(self):
            return []

        def _pull_broker_order(self, identifier):
            return None

        def _pull_position(self, strategy, asset):
            return None

        def _pull_positions(self, strategy):
            return []

        def _register_stream_events(self):
            pass

        def _run_stream(self):
            pass

        def _submit_order(self, order):
            return order

        def cancel_order(self, order):
            pass

        def get_historical_account_value(self):
            return {}

    broker = _DummySyncBroker(name="test_broker", connect_stream=False, data_source=type("_DS", (), {"SOURCE": "TEST"})())
    filler_asset = Asset("SPY", asset_type="stock")
    old_asset = Asset("MULTILEG_OLD", asset_type="multileg")
    new_asset = Asset("MULTILEG_NEW", asset_type="multileg")

    # Populate >= 32 orders so both _tracked_orders_filter_cache and _bucket_filter_indexes are exercised
    for idx in range(35):
        o = Order(strategy="strat", asset=filler_asset, quantity=1, side="buy")
        o.identifier = f"filler-{idx}"
        o.status = Order.OrderStatus.NEW
        broker._new_orders.append(o)

    tracked = Order(strategy="strat", asset=old_asset, quantity=1, side="buy", order_class=Order.OrderClass.MULTILEG)
    tracked.identifier = "ml-1"
    tracked.status = Order.OrderStatus.NEW
    broker._new_orders.append(tracked)

    # Prime both filter caches and the bucket index
    assert broker.get_tracked_orders(strategy="strat", asset=old_asset) == [tracked]
    assert broker.get_tracked_orders(strategy="strat", asset=new_asset) == []
    assert broker.get_active_tracked_orders(strategy="strat", asset=old_asset) == [tracked]
    assert broker.get_active_tracked_orders(strategy="strat", asset=new_asset) == []

    # 1. _process_broker_synced_order mutates order.asset in place without changing bucket
    incoming = Order(strategy="strat", asset=new_asset, quantity=1, side="buy", order_class=Order.OrderClass.MULTILEG)
    incoming.identifier = "ml-1"
    incoming.status = Order.OrderStatus.NEW
    broker._process_broker_synced_order(incoming)

    assert broker.get_tracked_orders(strategy="strat", asset=new_asset) == [tracked]
    assert broker.get_tracked_orders(strategy="strat", asset=old_asset) == []
    assert broker.get_active_tracked_orders(strategy="strat", asset=new_asset) == [tracked]
    assert broker.get_active_tracked_orders(strategy="strat", asset=old_asset) == []

    # 2. _apply_direct_order_observation mutates order_lumi.asset even if a later step raises
    newest_asset = Asset("MULTILEG_NEWEST", asset_type="multileg")
    matched = Order(strategy="strat", asset=newest_asset, quantity=1, side="buy", order_class=Order.OrderClass.MULTILEG)
    matched.identifier = "ml-1"
    matched.status = Order.OrderStatus.NEW
    broker._apply_direct_order_observation(tracked, matched)

    assert broker.get_tracked_orders(strategy="strat", asset=newest_asset) == [tracked]
    assert broker.get_tracked_orders(strategy="strat", asset=new_asset) == []
    assert broker.get_active_tracked_orders(strategy="strat", asset=newest_asset) == [tracked]
    assert broker.get_active_tracked_orders(strategy="strat", asset=new_asset) == []


def test_market_input_evidence_replay_after_batch_rollback_keeps_counts_exact():
    """Replaying an already-committed last_price observation after a failed batch rollback must not inflate counts."""
    import sqlite3

    ev = MarketInputEvidence()
    spy = Asset("SPY", "stock")
    usd = Asset("USD", "forex")
    t1 = NY_TZ.localize(datetime(2026, 8, 4, 10, 0))
    t2 = NY_TZ.localize(datetime(2026, 8, 4, 10, 1))

    # Commit observation 1 inside deferred_commits
    with ev.deferred_commits():
        ev.record_last_price(asset=spy, quote=usd, exchange=None, when=t1, value=500.0)

    assert len(ev.observations) == 1

    # Simulate a failed batch commit rollback while inside deferred_commits
    class _FailingCommitConn:
        def __init__(self, inner):
            self._inner = inner

        def commit(self):
            raise sqlite3.OperationalError("simulated batch commit failure")

        def __getattr__(self, name):
            return getattr(self._inner, name)

    real_conn = ev._connection
    with ev.deferred_commits():
        ev._connection = _FailingCommitConn(real_conn)
        with ev.batch():
            pass
        ev._connection = real_conn
        assert "capture_error" in ev.incomplete

        # Replay already-committed observation at t1, then record a genuinely new observation at t2
        ev.record_last_price(asset=spy, quote=usd, exchange=None, when=t1, value=500.0)
        ev.record_last_price(asset=spy, quote=usd, exchange=None, when=t2, value=501.0)

    persisted = list(ev.observations)
    assert len(ev.observations) == len(persisted) == 2
    assert ev.observations[0]["value"] == 500.0
    assert ev.observations[1]["value"] == 501.0
    assert [row["sequence"] for row in persisted] == [0, 1]
    ev.close()
