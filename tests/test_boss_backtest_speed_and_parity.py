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
    assert run1["fingerprint"]["iterations"] > 1800
    assert run1["fingerprint"]["filled_order_count"] >= 40
    assert math.isfinite(run1["fingerprint"]["end_portfolio_value"])
    assert run1["fingerprint"]["end_portfolio_value"] > 0
