"""Regression, speed, and bit-identical parity tests for v4.6.150 backtesting speedups.

Covers:
1. Synthetic 14-day 5-minute continuous futures (MES) strategy calling
   `get_historical_prices`, `self.indicators.ema`/`bbands`, bracket orders, and tearsheet
   generation — proving 100% bit-identical fills, trades, portfolio equity, indicator
   values, tearsheet CSV/metrics, and market-input-evidence CSVs/manifests vs the
   non-incremental reference path, plus speed regression guards.
2. Mixed `get_historical_prices(200)` + `self.indicators` on >4,096-row 1-minute padded
   `PandasData` (guards forever against the `_SeenRows` prefix eviction bug).
3. In-place mutation detection, column-block replacement invalidation, and automatic
   memory-spool-to-SQLite spill in `MarketInputEvidence.record_slice()`.
4. `_sync_futures_contract_metadata` revision invalidation (50x->5x refresh) while
   preserving explicit caller multipliers (including explicit `multiplier=1`).
5. Deferred credentials import on cold backtest startup (`IS_BACKTESTING=true` +
   `LUMIBOT_DISABLE_DOTENV=1` + `SAVE_LOGFILE=true`) and pure-Python `is_color_like`.
6. O(active) `Broker.cancel_open_orders` bracket-parent parity and O(1) empty
   `flush_shared_bar_writes()`.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
from lumibot.backtesting.market_input_evidence import (
    MarketInputEvidence,
    write_market_input_evidence,
)
from lumibot.entities import Asset, Data, Order
from lumibot.strategies import Strategy
from lumibot.strategies.strategy import is_color_like
from lumibot.tools import report_speedups
from lumibot.tools.shared_bar_cache import flush_shared_bar_writes


def _make_synthetic_5m_mes_df(periods: int = 3731, seed: int = 42, freq: str = "5min") -> pd.DataFrame:
    start = pd.Timestamp("2025-02-02 18:00:00", tz="America/New_York")
    idx = pd.date_range(start, periods=periods, freq=freq)
    rng = np.random.default_rng(seed)
    returns = rng.normal(0.0, 0.0006, len(idx))
    close = np.round(6000.0 * np.cumprod(1.0 + returns) * 4.0) / 4.0
    spread = np.round(np.abs(rng.normal(0.5, 0.5, len(idx))) * 4.0) / 4.0
    open_ = np.concatenate(([close[0]], close[:-1]))
    high = np.maximum(open_, close) + spread
    low = np.minimum(open_, close) - spread
    vol = rng.integers(50, 5000, len(idx)).astype(np.int64)
    return pd.DataFrame(
        {"open": open_, "high": high, "low": low, "close": close, "volume": vol},
        index=idx,
    )


class _Native5mPandasBacktesting(PandasDataBacktesting):
    """Native 5-minute bar store without 1-minute padding (mirrors routed native intraday stores)."""

    def load_data(self):
        self._data_store = self.pandas_data
        self._date_index = self.update_date_index()
        self._find_asset_in_data_store_cache.clear()
        self._data_store_revision = getattr(self, "_data_store_revision", 0) + 1
        self.__dict__.get("_futures_contract_metadata", {}).clear()
        self.__dict__.get("_futures_root_metadata", {}).clear()
        for data_obj in self._data_store.values():
            if data_obj is not None and hasattr(data_obj, "asset"):
                self._record_futures_contract_metadata(data_obj.asset)
        self._timestep = "minute"
        return self.get_trading_days_pandas()


def _normalize_trades_csv(path: Path) -> str:
    df = pd.read_csv(path)
    uuid_cols = [c for c in ("id", "identifier", "order_id", "parent_identifier", "event_id") if c in df.columns]
    if uuid_cols:
        df = df.drop(columns=uuid_cols)
    return df.to_csv(index=False)


def _run_mes_strategy(
    tmp_path: Path,
    df: pd.DataFrame,
    *,
    datasource_cls=_Native5mPandasBacktesting,
    native_5m: bool = True,
    save_tearsheet: bool = True,
):
    mes_seed = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    mes_seed.min_tick = 0.25
    data = Data(mes_seed, df.copy(), timestep="minute")
    if native_5m:
        data._native_timestep_quantity = 5
        data._native_timestep_unit = "minute"
        data.repair_times_and_fill(data.df.index)

    observed_indicators: list[tuple] = []

    class MesEmaBbandsStrategy(Strategy):
        def initialize(self):
            self.sleeptime = "5M"
            self.set_market("24/7")
            self.vars.bars_seen = 0

        def on_trading_iteration(self):
            mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
            bars = self.get_historical_prices(mes, 200, timestep="5min")
            if bars is None or bars.df is None or len(bars.df) < 50:
                return
            ema20 = self.indicators.ema(mes, length=20, timestep="5min")
            ema50 = self.indicators.ema(mes, length=50, timestep="5min")
            bb = self.indicators.bbands(mes, length=20, std=2.0, timestep="5min")
            if ema20 is None or ema50 is None or bb is None:
                return
            if pd.isna(ema20) or pd.isna(ema50):
                return
            bbl = bb.BBL_20_2_0
            bbu = bb.BBU_20_2_0
            if pd.isna(bbl) or pd.isna(bbu):
                return
            self.vars.bars_seen += 1
            if self.vars.bars_seen % 25 == 0:
                observed_indicators.append(
                    (
                        self.get_datetime().isoformat(),
                        round(float(ema20), 8),
                        round(float(ema50), 8),
                        round(float(bbl), 8),
                        round(float(bbu), 8),
                        int(mes.multiplier),
                    )
                )
            close_px = float(bars.df["close"].iloc[-1])
            pos = self.get_position(mes)
            qty = pos.quantity if pos is not None else 0
            if qty == 0 and ema20 > ema50 and close_px > bbl:
                tp = round((close_px + 12.0) * 4.0) / 4.0
                sl = round((close_px - 8.0) * 4.0) / 4.0
                order = self.create_order(
                    mes,
                    1,
                    "buy",
                    order_class="bracket",
                    secondary_limit_price=tp,
                    secondary_stop_price=sl,
                )
                self.submit_order(order)
            elif qty > 0 and ema20 < ema50 and close_px < bbu:
                self.sell_all()

    old_cwd = os.getcwd()
    old_bds = os.environ.pop("BACKTESTING_DATA_SOURCE", None)
    run_dir = tmp_path / f"run_{time.perf_counter_ns()}"
    run_dir.mkdir(parents=True, exist_ok=True)
    os.chdir(run_dir)
    try:
        start_dt = df.index[205].to_pydatetime()
        end_dt = df.index[-1].to_pydatetime()
        t0 = time.perf_counter()
        _res, strat = MesEmaBbandsStrategy.run_backtest(
            datasource_cls,
            start_dt,
            end_dt,
            pandas_data=[data],
            benchmark_asset=None,
            risk_free_rate=0.0,
            show_plot=False,
            show_tearsheet=False,
            save_tearsheet=save_tearsheet,
            show_indicators=False,
            show_progress_bar=False,
            quiet_logs=True,
            save_logfile=False,
            save_stats_file=True,
        )
        elapsed_s = time.perf_counter() - t0
        logs_dir = run_dir / "logs"
        manifest = json.loads((logs_dir / "market_input_manifest.json").read_text(encoding="utf-8"))
        inputs_csv_sha = hashlib.sha256((logs_dir / "market_inputs.csv").read_bytes()).hexdigest()
        obs_csv_sha = hashlib.sha256((logs_dir / "market_input_observations.csv").read_bytes()).hexdigest()
        trades_files = list(logs_dir.glob("*_trades.csv"))
        trades_norm_sha = (
            hashlib.sha256(_normalize_trades_csv(trades_files[0]).encode("utf-8")).hexdigest()
            if trades_files
            else None
        )
        tearsheet_csvs = list(logs_dir.glob("*_tearsheet.csv"))
        tearsheet_csv_sha = hashlib.sha256(tearsheet_csvs[0].read_bytes()).hexdigest() if tearsheet_csvs else None
        metrics_files = list(logs_dir.glob("*_tearsheet_metrics.json"))
        scalar_metrics = (
            json.loads(metrics_files[0].read_text(encoding="utf-8")).get("scalar_metrics") if metrics_files else None
        )
        stats_df = strat._stats
        portfolio_vals = (
            [round(float(x), 6) for x in stats_df["portfolio_value"].tolist()]
            if stats_df is not None and "portfolio_value" in stats_df.columns
            else []
        )
        return {
            "elapsed_s": elapsed_s,
            "bars_seen": strat.vars.bars_seen,
            "final_portfolio_value": round(float(strat.portfolio_value), 6),
            "trades_count": (
                len(strat.broker._trade_event_log_df) if strat.broker._trade_event_log_df is not None else 0
            ),
            "portfolio_sha256": hashlib.sha256(json.dumps(portfolio_vals).encode()).hexdigest(),
            "indicators_sha256": hashlib.sha256(json.dumps(observed_indicators).encode()).hexdigest(),
            "trades_norm_sha256": trades_norm_sha,
            "tearsheet_csv_sha256": tearsheet_csv_sha,
            "scalar_metrics": scalar_metrics,
            "market_inputs_csv_sha256": inputs_csv_sha,
            "market_input_observations_csv_sha256": obs_csv_sha,
            "manifest": manifest,
        }
    finally:
        os.chdir(old_cwd)
        if old_bds is not None:
            os.environ["BACKTESTING_DATA_SOURCE"] = old_bds


def test_native_5m_mes_parity_against_non_incremental_reference(tmp_path, monkeypatch):
    """Fast path (slice evidence + memory spool + zero-slice indicators + report cache) must
    produce 100% bit-identical trades, equity, indicators, tearsheet, and evidence vs reference."""
    import lumibot.backtesting.market_input_evidence as mie
    from lumibot.indicators.indicators import Indicators

    df_sub = _make_synthetic_5m_mes_df(periods=650, seed=42)
    fast = _run_mes_strategy(tmp_path, df_sub, save_tearsheet=True)

    # Reference run: disable incremental evidence, disable fast indicator whole-series dispatch,
    # and disable report computation cache.
    orig_mie_cls = mie.MarketInputEvidence

    class _NonIncrementalEvidence(orig_mie_cls):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.incremental = False

    monkeypatch.setattr(mie, "MarketInputEvidence", _NonIncrementalEvidence)
    # Cleanly force fallback to full _dispatch by returning indicators._MISSING
    import lumibot.indicators.indicators as ind_mod

    monkeypatch.setattr(Indicators, "_try_fast_whole_series_dispatch", lambda *a, **kw: ind_mod._MISSING)
    monkeypatch.setattr(report_speedups, "drawdown_cache_enabled", lambda: False)

    ref = _run_mes_strategy(tmp_path, df_sub, save_tearsheet=True)

    assert fast["bars_seen"] == ref["bars_seen"] > 400
    assert fast["final_portfolio_value"] == ref["final_portfolio_value"]
    assert fast["trades_count"] == ref["trades_count"] > 0
    assert fast["portfolio_sha256"] == ref["portfolio_sha256"]
    assert fast["indicators_sha256"] == ref["indicators_sha256"]
    assert fast["trades_norm_sha256"] == ref["trades_norm_sha256"]
    assert fast["tearsheet_csv_sha256"] == ref["tearsheet_csv_sha256"]
    assert fast["scalar_metrics"] == ref["scalar_metrics"]
    assert fast["market_inputs_csv_sha256"] == ref["market_inputs_csv_sha256"]
    assert fast["market_input_observations_csv_sha256"] == ref["market_input_observations_csv_sha256"]
    assert fast["manifest"]["complete"] is True
    assert (
        fast["manifest"]["files"]["market_inputs.csv"]["rows"]
        == ref["manifest"]["files"]["market_inputs.csv"]["rows"]
    )
    assert (
        fast["manifest"]["files"]["market_input_observations.csv"]["rows"]
        == ref["manifest"]["files"]["market_input_observations.csv"]["rows"]
    )


def test_native_5m_mes_3731_bar_speed_and_determinism(tmp_path):
    """Full 14-day (3,731-bar) native 5m MES workload completes rapidly with exact determinism."""
    df_full = _make_synthetic_5m_mes_df(periods=3731, seed=42)
    run = _run_mes_strategy(tmp_path, df_full, save_tearsheet=True)

    assert run["bars_seen"] == 3525
    assert run["final_portfolio_value"] == 99945.0
    assert run["trades_count"] == 1182
    assert run["manifest"]["complete"] is True
    assert run["manifest"]["files"]["market_inputs.csv"]["rows"] == 3729
    assert run["manifest"]["files"]["market_input_observations.csv"]["rows"] == 7050
    # Generous CI guard (baseline was ~6.8s local / ~23s AWS; v4.6.150 is ~1.7s local total).
    assert run["elapsed_s"] < 15.0, f"3,731-bar 5m MES backtest regressed to {run['elapsed_s']:.2f}s"


def test_mixed_history_and_indicators_over_4096_rows_no_eviction_regression(tmp_path):
    """Regression guard for >4,096-row prefix eviction when combining 200-bar get_historical_prices
    with full-history indicators on the same >4,096-row stream."""
    df_4500 = _make_synthetic_5m_mes_df(periods=4500, seed=42, freq="5min")
    run = _run_mes_strategy(
        tmp_path,
        df_4500,
        datasource_cls=_Native5mPandasBacktesting,
        native_5m=True,
        save_tearsheet=False,
    )
    assert run["bars_seen"] > 4200
    assert run["manifest"]["complete"] is True
    assert run["manifest"]["files"]["market_inputs.csv"]["rows"] > 4096
    assert run["elapsed_s"] < 15.0, f">4096-row mixed history+indicator backtest regressed to {run['elapsed_s']:.2f}s"


def test_record_slice_mutation_detection_and_memory_spool_spill_parity(tmp_path):
    """record_slice() must detect both in-place numpy mutations and column block replacements,
    and automatic memory-spool spilling to SQLite must produce bit-identical CSVs."""
    df = _make_synthetic_5m_mes_df(periods=30, seed=9)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    # Low spool cap (4 records) forces automatic spill to SQLite mid-run.
    rec_fast = MarketInputEvidence()
    rec_fast.max_memory_spool_records = 4
    rec_ref = MarketInputEvidence()
    rec_ref.incremental = False

    with rec_fast.deferred_commits():
        for end in range(5, 18):
            when = df.index[end - 1].to_pydatetime()
            rec_fast.record_slice(
                asset=mes, timestep="5min", when=when, base_frame=df, start=0, end=end, purpose="indicator"
            )
            rec_ref.record(
                asset=mes, timestep="5min", when=when, frame=df.iloc[0:end], purpose="indicator"
            )

        # In-place mutation of an earlier cell must NOT be missed by cached views/overlap.
        df.iloc[3, df.columns.get_loc("close")] = 6123.75
        when_mut = df.index[18].to_pydatetime()
        rec_fast.record_slice(
            asset=mes, timestep="5min", when=when_mut, base_frame=df, start=0, end=19, purpose="indicator"
        )
        rec_ref.record(
            asset=mes, timestep="5min", when=when_mut, frame=df.iloc[0:19], purpose="indicator"
        )

        # Full column block replacement must invalidate _SLICE_FRAME_META_CACHE immediately.
        df["close"] = df["close"] + 1.25
        when_blk = df.index[19].to_pydatetime()
        rec_fast.record_slice(
            asset=mes, timestep="5min", when=when_blk, base_frame=df, start=0, end=20, purpose="indicator"
        )
        rec_ref.record(
            asset=mes, timestep="5min", when=when_blk, frame=df.iloc[0:20], purpose="indicator"
        )

    assert rec_fast._sqlite_has_input_rows is True
    assert rec_fast._sqlite_has_observations is True

    from types import SimpleNamespace

    fast_dir = tmp_path / "fast"
    ref_dir = tmp_path / "ref"
    fast_dir.mkdir()
    ref_dir.mkdir()
    write_market_input_evidence(SimpleNamespace(_market_input_evidence=rec_fast), fast_dir, finalize=True)
    write_market_input_evidence(SimpleNamespace(_market_input_evidence=rec_ref), ref_dir, finalize=True)

    assert (fast_dir / "market_inputs.csv").read_bytes() == (ref_dir / "market_inputs.csv").read_bytes()
    assert (fast_dir / "market_input_observations.csv").read_bytes() == (
        ref_dir / "market_input_observations.csv"
    ).read_bytes()


def test_futures_metadata_revision_invalidation_and_explicit_override():
    """O(1) _lumibot_synced_meta_state cache must refresh on 50x->5x provider update while
    preserving explicit caller-supplied multipliers (including explicit multiplier=1)."""
    df = _make_synthetic_5m_mes_df(periods=20, seed=3)
    src_50 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=50)
    src_50.min_tick = 0.25
    ds = PandasDataBacktesting(
        datetime_start=df.index[0].to_pydatetime(),
        datetime_end=df.index[-1].to_pydatetime(),
        pandas_data=[Data(src_50, df.copy(), timestep="minute")],
    )
    ds.load_data()

    caller = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    ds._sync_futures_contract_metadata(caller, src_50)
    assert caller.multiplier == 50
    assert getattr(caller, "min_tick", None) == 0.25

    # Provider refreshes authoritative multiplier 50 -> 5: cached fast-path must invalidate.
    src_5 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    src_5.min_tick = 0.5
    ds._record_futures_metadata_values(
        src_5,
        multiplier=5,
        min_tick=0.5,
        overwrite_mult=True,
        overwrite_tick=True,
    )
    ds._sync_futures_contract_metadata(caller, src_5)
    assert caller.multiplier == 5
    assert getattr(caller, "min_tick", None) == 0.5

    # Explicit caller multiplier=1 must never be overwritten.
    explicit_one = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=1)
    ds._sync_futures_contract_metadata(explicit_one, src_5)
    assert explicit_one.multiplier == 1


def test_cold_backtest_import_defers_credentials_and_pure_python_is_color_like():
    """Cold import under IS_BACKTESTING=true + LUMIBOT_DISABLE_DOTENV=1 + SAVE_LOGFILE=true
    must not eagerly load lumibot.credentials, matplotlib, or quantstats_lumi."""
    repo_root = str(Path(__file__).resolve().parents[1])
    env = os.environ.copy()
    env["IS_BACKTESTING"] = "true"
    env["LUMIBOT_DISABLE_DOTENV"] = "1"
    env["SAVE_LOGFILE"] = "true"
    env["PYTHONPATH"] = repo_root

    code = """
import sys
from lumibot.strategies import Strategy
from lumibot.strategies.strategy import is_color_like

assert "lumibot.credentials" not in sys.modules, "credentials eagerly imported on backtest startup"
assert "matplotlib" not in sys.modules, "matplotlib eagerly imported on backtest startup"
assert "quantstats_lumi" not in sys.modules, "quantstats_lumi eagerly imported on backtest startup"

assert is_color_like("blue") is True
assert is_color_like("#1f77b4") is True
assert is_color_like("#abc") is True
assert is_color_like("yellow") is True
assert "matplotlib.colors" not in sys.modules, "standard colors should not eagerly import matplotlib.colors"
print("OK")
"""
    out = subprocess.check_output([sys.executable, "-c", code], env=env, text=True)
    assert out.strip().splitlines()[-1] == "OK"
    assert is_color_like("not-a-valid-color-xyz") is False


def test_broker_cancel_open_orders_preserves_bracket_parent_parity():
    """O(active) cancel_open_orders must match get_tracked_orders() bracket parent+child semantics."""
    df = _make_synthetic_5m_mes_df(periods=30, seed=11)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ds = PandasDataBacktesting(
        datetime_start=df.index[0].to_pydatetime(),
        datetime_end=df.index[-1].to_pydatetime(),
        pandas_data=[Data(mes, df.copy(), timestep="minute")],
    )
    ds.load_data()
    broker = BacktestingBroker(data_source=ds)

    bracket = Order(
        strategy="strat_a",
        asset=mes,
        quantity=1,
        side="buy",
        order_class="bracket",
        secondary_limit_price=6020.0,
        secondary_stop_price=5980.0,
    )
    bracket.status = Order.OrderStatus.FILLED
    bracket.position_filled = True
    broker._filled_orders.append(bracket)
    for child in bracket.child_orders:
        child.status = Order.OrderStatus.OPEN
        broker._new_orders.append(child)

    # Also add many historical filled orders that must not slow down cancel_open_orders.
    for _ in range(250):
        hist = Order(strategy="strat_a", asset=mes, quantity=1, side="buy", order_type="market")
        hist.status = Order.OrderStatus.FILLED
        hist.position_filled = True
        broker._filled_orders.append(hist)

    canceled_seen: list[Order] = []
    broker.cancel_orders = lambda orders, **kw: canceled_seen.extend(orders)
    broker.cancel_open_orders("strat_a")

    assert len(canceled_seen) == 3
    assert canceled_seen[:2] == list(bracket.child_orders)
    assert canceled_seen[2] is bracket


def test_shared_bar_cache_flush_empty_queue_returns_immediately():
    """flush_shared_bar_writes() must return immediately when no writes are pending."""
    t0 = time.perf_counter()
    res = flush_shared_bar_writes(timeout=5.0)
    assert res["flushed"] is True
    assert res["pending"] == 0
    assert (time.perf_counter() - t0) < 0.2


# ---------------------------------------------------------------------------
# Codex Round 1 Quantitative & Causality Audit Regression Tests (P0 #1-3, P1 #4-9, P2 #10-13)
# ---------------------------------------------------------------------------


def test_codex_p0_1_between_run_same_size_reload_triggers_stop():
    """P0 #1: Same-size reload of store Data / data.df must invalidate _between_run_bar_arrays
    so a resting $90 stop order still fills when the reloaded bar drops to $85 low."""
    import pytz

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-01 09:30", periods=10, freq="1min", tz=tz)
    df_calm = pd.DataFrame(
        {"open": 100.0, "high": 102.0, "low": 95.0, "close": 100.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")
    data_calm = Data(aapl, df_calm.copy(), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: data_calm},
        show_progress_bar=False,
    )
    ds.load_data()
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[0].to_pydatetime())

    stop_order = Order("strat_stop", aapl, 10, "sell", stop_price=90.0)
    stop_order.status = Order.OrderStatus.OPEN
    broker._new_orders.append(stop_order)

    # First lookup warms _between_run_series_keys with calm data (low = $95 -> no hit).
    class _DummyStrat:
        name = "strat_stop"

    strat = _DummyStrat()
    hit_before = broker._next_between_run_event(strat, idx[6].to_pydatetime())
    assert hit_before is None

    # Same-size store reload: replace store entry with identical store length (len == 1),
    # now containing a drop to $85 low at bar 3 (09:33).
    df_drop = df_calm.copy()
    df_drop.iloc[3, df_drop.columns.get_loc("low")] = 85.0
    df_drop.iloc[3, df_drop.columns.get_loc("close")] = 88.0
    store_key = next(iter(ds._data_store.keys()))
    reloaded_data = Data(aapl, df_drop, timestep="minute")
    reloaded_data.repair_times_and_fill(df_drop.index)
    ds._data_store[store_key] = reloaded_data
    assert len(ds._data_store) == 1

    hit_after_store_replace = broker._next_between_run_event(strat, idx[6].to_pydatetime())
    assert hit_after_store_replace == idx[3].to_pydatetime()

    # Also test same-size in-place data.df + repair_times_and_fill reload on the same Data instance.
    df_drop2 = df_calm.copy()
    df_drop2.iloc[4, df_drop2.columns.get_loc("low")] = 84.0
    cur_data = ds._data_store[store_key]
    cur_data.df = df_drop2
    cur_data.repair_times_and_fill(df_drop2.index)
    hit_after_inplace_reload = broker._next_between_run_event(strat, idx[6].to_pydatetime())
    assert hit_after_inplace_reload == idx[4].to_pydatetime()

    # And even replacing data.df directly WITHOUT calling repair_times_and_fill must still catch the stop!
    df_drop3 = df_calm.copy()
    df_drop3.iloc[5, df_drop3.columns.get_loc("low")] = 83.0
    cur_data.df = df_drop3
    hit_without_repair = broker._next_between_run_event(strat, idx[6].to_pydatetime())
    assert hit_without_repair == idx[5].to_pydatetime()


def test_codex_p0_2_indicators_reindex_never_exposes_future_prices():
    """P0 #2: Reindexing data.df.index across bars must NEVER trust stale positional cursors
    or stale _index_values_ns to expose future (May 7) prices on an earlier date (May 4)."""
    from types import SimpleNamespace

    import pytz

    from lumibot.indicators.indicators import Indicators

    tz = pytz.timezone("America/New_York")
    # Build 65 daily-like/intraday bars with 5-minute spacing starting May 1, then warm EMA
    # at bar 60 (May 3), then reindex the frame forward so bar 60 sits on May 7.
    idx_orig = pd.date_range("2025-05-01 09:30", periods=80, freq="1h", tz=tz)
    closes = np.linspace(100.0, 179.0, 80)
    # Put a giant spike on rows >= 61 so any lookahead is unmistakable.
    closes[61:] = 9000.0
    df = pd.DataFrame(
        {"open": closes, "high": closes + 1.0, "low": closes - 1.0, "close": closes, "volume": 1000.0},
        index=idx_orig,
    )
    aapl = Asset("AAPL")
    data = Data(aapl, df.copy(), timestep="hour")
    data._native_timestep_quantity = 1
    data._native_timestep_unit = "hour"
    data.repair_times_and_fill(data.df.index)

    ds = PandasDataBacktesting(
        datetime_start=idx_orig[0].to_pydatetime(),
        datetime_end=idx_orig[-1].to_pydatetime(),
        pandas_data={aapl: data},
        show_progress_bar=False,
    )
    ds.load_data()

    clock = {"now": idx_orig[61].to_pydatetime()}  # bar 60 closed (hour 61 = May 3)
    strat = SimpleNamespace(
        is_backtesting=True,
        broker=SimpleNamespace(data_source=ds),
        quote_asset=Asset("USD", asset_type="forex"),
        get_datetime=lambda: clock["now"],
    )
    ind = Indicators(strat)
    val_before = ind.ema(aapl, length=10, timestep="1h")
    assert val_before is not None and float(val_before) < 200.0

    # Reindex data.df IN-PLACE shifting timestamps forward by +3 days (May 4..May 7)
    # WITHOUT calling repair_times_and_fill so data._index_values_ns still holds old May 1..May 4!
    shifted_idx = idx_orig + pd.Timedelta(days=3)
    data.df.index = shifted_idx

    # Advance clock by 1 hour (to old idx_orig[62], which is still BEFORE shifted_idx[0] == May 4 09:30,
    # or pick a timestamp on May 4 where only the earliest shifted bars <= now exist).
    may4_dt = (shifted_idx[5]).to_pydatetime()
    clock["now"] = may4_dt
    val_may4 = ind.ema(aapl, length=10, timestep="1h")
    # At shifted_idx[5] there are only 5 closed bars (< length=10), so EMA MUST be None/NaN
    # and MUST NEVER return a number from the 9000.0 future bars at May 7!
    assert val_may4 is None or pd.isna(val_may4), f"Reindexed future bar leaked: {val_may4}"

    # Now advance to shifted_idx[61] (where 61 bars <= now exist, all < 200.0, future 9000.0 at >=61).
    clock["now"] = shifted_idx[61].to_pydatetime()
    val_shifted = ind.ema(aapl, length=10, timestep="1h")
    assert val_shifted is not None and float(val_shifted) < 200.0


def test_codex_p0_3_data_cadence_1m_to_5m_hides_forming_candle():
    """P0 #3: Changing Data cadence from 1m -> 5m at the same dt must invalidate
    _last_row_bounds_dt_cache and hide the forming 5m candle (never leaking its close)."""
    from types import SimpleNamespace

    import pytz

    from lumibot.indicators.indicators import Indicators

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-05 09:30", periods=70, freq="5min", tz=tz)
    closes = np.full(70, 243.5, dtype=float)
    # Last bar (idx[65]) is a huge forming candle jump that must be hidden under 5m cadence at +2m.
    closes[65:] = 20000.0
    df = pd.DataFrame(
        {"open": closes, "high": closes + 1.0, "low": closes - 1.0, "close": closes, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")
    data = Data(aapl, df.copy(), timestep="minute")
    # Start as 1-minute native cadence
    data._native_timestep_quantity = 1
    data._native_timestep_unit = "minute"
    data.repair_times_and_fill(data.df.index)

    ds = _Native5mPandasBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: data},
        show_progress_bar=False,
    )
    ds.load_data()

    # Query at bar 65 start + 2 minutes: under 1m cadence bar 65 looks closed; under 5m it is FORMING.
    dt_mid = (idx[65] + pd.Timedelta(minutes=2)).to_pydatetime()
    _, end_1m, _ = data._get_bars_row_bounds(dt_mid, length=70)
    assert end_1m == 66  # bar 65 treated as closed under 1m cadence

    strat = SimpleNamespace(
        is_backtesting=True,
        broker=SimpleNamespace(data_source=ds),
        quote_asset=Asset("USD", asset_type="forex"),
        get_datetime=lambda: dt_mid,
    )
    ind = Indicators(strat)
    ema_1m = float(ind.ema(aapl, length=10, timestep="minute"))
    assert ema_1m > 1000.0  # saw bar 65 (20000.0) because cadence was 1m

    # Switch cadence 1m -> 5m at the EXACT SAME dt_mid!
    data._native_timestep_quantity = 5
    data._native_timestep_unit = "minute"
    _, end_5m, _ = data._get_bars_row_bounds(dt_mid, length=70)
    assert end_5m == 65  # forming 5m bar 65 MUST be hidden!

    ema_5m = float(ind.ema(aapl, length=10, timestep="5min"))
    assert abs(ema_5m - 243.5) < 1e-6, f"Forming 5m candle leaked after 1m->5m switch: {ema_5m}"


def test_codex_p1_4_indicators_quote_switch_and_replaced_closes_revalidation():
    """P1 #4: Switching strategy.quote_asset (USD -> EUR) on the same bar AND replacing/mutating
    close values (both column replacement and in-place middle-row edit) must revalidate immediately."""
    from types import SimpleNamespace

    import pytz

    from lumibot.indicators.indicators import Indicators

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-05 09:30", periods=80, freq="1min", tz=tz)
    btc = Asset("BTC", asset_type="crypto")
    usd = Asset("USD", asset_type="forex")
    eur = Asset("EUR", asset_type="forex")

    df_usd = pd.DataFrame(
        {"open": 174.5, "high": 175.5, "low": 173.5, "close": 174.5, "volume": 100.0},
        index=idx,
    )
    df_eur = pd.DataFrame(
        {"open": 1174.5, "high": 1175.5, "low": 1173.5, "close": 1174.5, "volume": 100.0},
        index=idx,
    )
    d_usd = Data(btc, df_usd.copy(), quote=usd, timestep="minute")
    d_eur = Data(btc, df_eur.copy(), quote=eur, timestep="minute")

    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(btc, usd): d_usd, (btc, eur): d_eur},
        show_progress_bar=False,
    )
    ds.load_data()

    now = idx[70].to_pydatetime()
    strat = SimpleNamespace(
        is_backtesting=True,
        broker=SimpleNamespace(data_source=ds),
        quote_asset=usd,
        get_datetime=lambda: now,
    )
    ind = Indicators(strat)

    # Part A: Same-bar quote_asset switch USD -> EUR
    ema_usd = float(ind.ema(btc, length=10, timestep="minute"))
    assert abs(ema_usd - 174.5) < 1e-6

    strat.quote_asset = eur
    ema_eur = float(ind.ema(btc, length=10, timestep="minute"))
    assert abs(ema_eur - 1174.5) < 1e-6, f"Stale USD quote cache leaked into EUR strategy: {ema_eur}"

    # Part B1: Replacing `close` column on the same DataFrame (same id/len/index)
    strat.quote_asset = usd
    assert abs(float(ind.ema(btc, length=10, timestep="minute")) - 174.5) < 1e-6

    d_usd.df["close"] = np.full(80, 285.5, dtype=float)
    ema_replaced = float(ind.ema(btc, length=10, timestep="minute"))
    assert abs(ema_replaced - 285.5) < 1e-6, f"Stale close cache returned {ema_replaced} instead of 285.5"

    # Part B2: In-place mutation of an earlier bar while keeping the FINAL bar (iloc[-1]) unchanged!
    close_loc = d_usd.df.columns.get_loc("close")
    d_usd.df.iloc[68, close_loc] = 1285.5  # visible bar 68, while row 79 (iloc[-1]) is still 285.5!
    ema_inplace = float(ind.ema(btc, length=10, timestep="minute"))
    assert ema_inplace > 400.0, f"In-place earlier-bar close mutation missed: {ema_inplace}"


def test_codex_p1_5_broker_respects_custom_get_quote_and_get_historical_prices():
    """P1 #5: BacktestingBroker direct-dataline fast paths must NEVER bypass subclass or
    instance overrides of get_quote() or get_historical_prices()."""
    from types import SimpleNamespace

    import pytz

    from lumibot.entities import Bars, Quote

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-05 09:30", periods=10, freq="1min", tz=tz)
    df = pd.DataFrame(
        {"open": 110.0, "high": 111.0, "low": 109.0, "close": 110.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")
    now = idx[2].to_pydatetime()

    # Case A: Instance monkeypatch of data_source.get_quote returning ask=121.0
    ds_q = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: Data(aapl, df.copy(), timestep="minute")},
        show_progress_bar=False,
    )
    ds_q.load_data()
    ds_q.get_quote = lambda asset, quote=None, exchange=None: Quote(
        asset=asset, bid=120.0, ask=121.0, price=120.5, timestamp=now
    )
    broker_q = BacktestingBroker(data_source=ds_q)
    broker_q._update_datetime(now)

    filled_q: list[float] = []
    broker_q._execute_filled_order = lambda order, price, filled_quantity, strategy, **kw: filled_q.append(float(price))
    order_q = Order("s_q", aapl, 1, "buy", order_type="market")
    order_q.status = Order.OrderStatus.OPEN
    broker_q._new_orders.append(order_q)
    strat_q = SimpleNamespace(name="s_q", _get_sleeptime_seconds=lambda: 60)
    broker_q._process_pending_orders_list(strat_q, [order_q])
    assert filled_q == [121.0], f"Custom instance get_quote bypassed: {filled_q}"

    # Case B: Instance monkeypatch of data_source.get_historical_prices returning bar open/close=310.0
    ds_b = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: Data(aapl, df.copy(), timestep="minute")},
        show_progress_bar=False,
    )
    ds_b.load_data()
    df_310 = pd.DataFrame(
        {"open": [310.0], "high": [311.0], "low": [309.0], "close": [310.0], "volume": [100.0]},
        index=pd.DatetimeIndex([idx[2]]),
    )
    ds_b.get_historical_prices = lambda asset, length, **kw: Bars(df_310, "PANDAS", aapl)
    broker_b = BacktestingBroker(data_source=ds_b)
    broker_b._update_datetime(now)

    filled_b: list[float] = []
    broker_b._execute_filled_order = lambda order, price, filled_quantity, strategy, **kw: filled_b.append(float(price))
    order_b = Order("s_b", aapl, 1, "buy", order_type="market")
    order_b.status = Order.OrderStatus.OPEN
    broker_b._new_orders.append(order_b)
    strat_b = SimpleNamespace(name="s_b", _get_sleeptime_seconds=lambda: 60)
    broker_b._process_pending_orders_list(strat_b, [order_b])
    assert filled_b == [310.0], f"Custom instance get_historical_prices bypassed: {filled_b}"


def test_codex_p1_6_cancel_open_orders_strategy_object_cancels_all_3_oco():
    """P1 #6: cancel_open_orders(strategy_obj) receiving a Strategy object (not a str) must
    normalize strategy.name and cancel all 3 OCO orders (2 active children + OCO placeholder parent)."""
    import pytz

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-05 09:30", periods=10, freq="1min", tz=tz)
    df = pd.DataFrame(
        {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: Data(aapl, df.copy(), timestep="minute")},
        show_progress_bar=False,
    )
    ds.load_data()
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[0].to_pydatetime())

    class _StratObj:
        name = "MyOcoStrat"

    strat_obj = _StratObj()
    c1 = Order("MyOcoStrat", aapl, 10, "sell", limit_price=110.0)
    c2 = Order("MyOcoStrat", aapl, 10, "sell", stop_price=90.0)
    oco = Order("MyOcoStrat", aapl, 10, "sell", order_class=Order.OrderClass.OCO, child_orders=[c1, c2])
    broker.submit_order(oco)

    assert len(broker.get_tracked_orders(strat_obj)) == 3
    canceled_ids: list[str] = []
    orig_cancel = broker.cancel_orders

    def _spy_cancel(orders_to_cancel):
        canceled_ids.extend(o.identifier for o in orders_to_cancel)
        return orig_cancel(orders_to_cancel)

    broker.cancel_orders = _spy_cancel
    broker.cancel_open_orders(strat_obj)

    assert len(canceled_ids) == 3, f"Expected 3 OCO orders canceled, got {len(canceled_ids)}"
    assert [o for o in broker.get_tracked_orders(strat_obj) if o.is_active()] == []


def test_codex_p1_7_market_input_evidence_mutated_futures_multipliers():
    """P1 #7: Mutating asset.multiplier (50 -> 5 -> 77) on a reused Asset instance must record
    distinct identities 50, 5, 77 (never stale cached 50, 50, 50)."""
    df = _make_synthetic_5m_mes_df(periods=15, seed=19)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=50)
    rec = MarketInputEvidence()
    with rec.deferred_commits():
        for i, mult in enumerate((50, 5, 77), start=5):
            mes.multiplier = mult
            rec.record_slice(
                asset=mes,
                timestep="5min",
                when=df.index[i - 1].to_pydatetime(),
                base_frame=df,
                start=0,
                end=i,
                purpose="indicator",
            )
    obs = list(rec.observations)
    rec.close()
    multipliers = [json.loads(o["asset"]).get("multiplier") for o in obs]
    assert multipliers == ["50", "5", "77"], f"Mutated multipliers recorded stale values: {multipliers}"


def test_codex_p1_8_evidence_records_returned_bars_not_backing_store(tmp_path):
    """P1 #8: If a subclass/override transforms returned Bars (close=409 vs backing store 109),
    market-input-evidence must record the actually returned 409, never the backing store 109."""
    import pytz

    from lumibot.entities import Bars

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-05 09:30", periods=15, freq="1min", tz=tz)
    df_109 = pd.DataFrame(
        {"open": 109.0, "high": 110.0, "low": 108.0, "close": 109.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")

    class _OverrideParsePandas(PandasDataBacktesting):
        def _parse_source_symbol_bars(self, response, asset, quote=None, length=None, return_polars=False):
            mod = response.copy()
            mod["close"] = 409.0
            return Bars(mod, self.SOURCE, asset, quote=quote, raw=mod, return_polars=return_polars)

    class _CheckEvidenceStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.set_market("24/7")

        def on_trading_iteration(self):
            bars = self.get_historical_prices(aapl, 5, timestep="minute")
            if bars is not None and len(bars.df):
                assert float(bars.df["close"].iloc[-1]) == 409.0

    old_cwd = os.getcwd()
    old_bds = os.environ.pop("BACKTESTING_DATA_SOURCE", None)
    run_dir = tmp_path / "override_evidence"
    run_dir.mkdir()
    os.chdir(run_dir)
    try:
        _CheckEvidenceStrat.run_backtest(
            _OverrideParsePandas,
            idx[6].to_pydatetime(),
            idx[8].to_pydatetime(),
            pandas_data={aapl: Data(aapl, df_109.copy(), timestep="minute")},
            benchmark_asset=None,
            show_plot=False,
            show_tearsheet=False,
            save_tearsheet=False,
            show_indicators=False,
            show_progress_bar=False,
            quiet_logs=True,
            save_logfile=False,
            save_stats_file=False,
        )
        inputs_df = pd.read_csv(run_dir / "logs" / "market_inputs.csv")
        assert len(inputs_df) > 0
        assert (inputs_df["close"] == 409.0).all(), f"Expected 409.0 in evidence, got {inputs_df['close'].unique()}"
    finally:
        os.chdir(old_cwd)
        if old_bds is not None:
            os.environ["BACKTESTING_DATA_SOURCE"] = old_bds


def test_codex_p1_9_indicator_row_holds_zero_references_to_future_frames():
    """P1 #9: IndicatorRow returned from whole-series multi-column indicators must store ONLY
    detached scalars for that bar, with ZERO private references to full DataFrames or future arrays."""
    import gc
    from types import SimpleNamespace

    from lumibot.indicators.indicators import IndicatorRow, Indicators

    df = _make_synthetic_5m_mes_df(periods=150, seed=7)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    data = Data(mes, df.copy(), timestep="minute")
    data._native_timestep_quantity = 5
    data._native_timestep_unit = "minute"
    data.repair_times_and_fill(data.df.index)

    ds = _Native5mPandasBacktesting(
        datetime_start=df.index[0].to_pydatetime(),
        datetime_end=df.index[-1].to_pydatetime(),
        pandas_data={mes: data},
        show_progress_bar=False,
    )
    ds.load_data()

    # Evaluate at bar 80 (bars 81..149 are future!).
    now = df.index[80].to_pydatetime()
    strat = SimpleNamespace(
        is_backtesting=True,
        broker=SimpleNamespace(data_source=ds),
        quote_asset=Asset("USD", asset_type="forex"),
        get_datetime=lambda: now,
    )
    ind = Indicators(strat)
    row = ind.bbands(mes, length=20, std=2.0, timestep="5min")
    assert isinstance(row, IndicatorRow)
    assert np.isfinite(float(row.BBL_20_2_0))
    assert np.isfinite(float(row["BBU_20_2.0"]))

    # BFS over gc.get_referents(row): ZERO DataFrames and ZERO multi-bar ndarrays may be reachable!
    seen: set[int] = set()
    queue = [row]
    while queue:
        obj = queue.pop()
        if id(obj) in seen:
            continue
        seen.add(id(obj))
        assert not isinstance(obj, pd.DataFrame), "IndicatorRow retained a DataFrame reference!"
        if isinstance(obj, np.ndarray):
            assert obj.size <= 1, f"IndicatorRow retained multi-bar ndarray of shape {obj.shape}!"
        for ref in gc.get_referents(obj):
            if not isinstance(ref, type) and id(ref) not in seen:
                queue.append(ref)

    # Also verify lazy _data Series works cleanly and still has no multi-bar array/DataFrame.
    s = row._data
    assert isinstance(s, pd.Series)
    assert float(s["BBL_20_2.0"]) == float(row.BBL_20_2_0)


def test_codex_p2_10_record_slice_negative_indices_match_iloc(tmp_path):
    """P2 #10: Negative slice indices in record_slice() must match DataFrame.iloc[start:end] bit-for-bit."""
    from types import SimpleNamespace

    df = _make_synthetic_5m_mes_df(periods=20, seed=13)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    rec_slice = MarketInputEvidence()
    rec_ref = MarketInputEvidence()
    rec_ref.incremental = False

    with rec_slice.deferred_commits():
        for i, (s, e) in enumerate([(0, 10), (-10, -2), (-5, None), (-12, -1)]):
            when = df.index[10 + i].to_pydatetime()
            rec_slice.record_slice(
                asset=mes, timestep="5min", when=when, base_frame=df, start=s, end=e, purpose="history"
            )
            rec_ref.record(
                asset=mes, timestep="5min", when=when, frame=df.iloc[s:e], purpose="history"
            )

    d1, d2 = tmp_path / "neg_slice", tmp_path / "neg_ref"
    d1.mkdir()
    d2.mkdir()
    write_market_input_evidence(SimpleNamespace(_market_input_evidence=rec_slice), d1, finalize=True)
    write_market_input_evidence(SimpleNamespace(_market_input_evidence=rec_ref), d2, finalize=True)
    assert (d1 / "market_inputs.csv").read_bytes() == (d2 / "market_inputs.csv").read_bytes()
    assert (d1 / "market_input_observations.csv").read_bytes() == (d2 / "market_input_observations.csv").read_bytes()


def test_codex_p2_11_spool_rollback_leaves_zero_uncommitted_rows(monkeypatch):
    """P2 #11: Mid-record and mid-batch failures must cleanly roll back all uncommitted memory-spool
    and SQLite state so zero partial rows leak into subsequent observations or exports."""
    import pytest

    df = _make_synthetic_5m_mes_df(periods=20, seed=21)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    # Case A: Exception raised inside record_slice() during state append must roll back pending rows & obs.
    rec = MarketInputEvidence()
    with rec.deferred_commits():
        rec.record_slice(
            asset=mes,
            timestep="5min",
            when=df.index[4].to_pydatetime(),
            base_frame=df,
            start=0,
            end=5,
            purpose="indicator",
        )
        assert len(rec.rows) == 5
        assert len(rec.observations) == 1

        # Poison _SeenRows.append_one_row to simulate mid-commit failure.
        stream_states = next(iter(rec._prefix_states.values()))
        state_cls = type(stream_states[0])

        def _boom(*args, **kwargs):
            raise RuntimeError("injected append failure")

        with monkeypatch.context() as mp:
            mp.setattr(state_cls, "append_one_row", _boom)
            with pytest.raises(RuntimeError, match="injected append failure"):
                rec.record_slice(
                    asset=mes,
                    timestep="5min",
                    when=df.index[6].to_pydatetime(),
                    base_frame=df,
                    start=0,
                    end=7,
                    purpose="indicator",
                )

        # Zero uncommitted rows or observations from the failed call may remain!
        assert len(rec.rows) == 5
        assert len(rec.observations) == 1

        # Subsequent valid recording still works cleanly.
        rec.record_slice(
            asset=mes,
            timestep="5min",
            when=df.index[7].to_pydatetime(),
            base_frame=df,
            start=0,
            end=8,
            purpose="indicator",
        )
        assert len(rec.rows) == 8
        assert len(rec.observations) == 2
    rec.close()

    # Case B: Exception raised inside with rec.batch(): rolls back SQLite cleanly.
    rec_b = MarketInputEvidence()
    rec_b.record(asset=mes, timestep="5min", when=df.index[4].to_pydatetime(), frame=df.iloc[:5], purpose="history")
    assert len(rec_b.rows) == 5
    with pytest.raises(RuntimeError, match="abort batch"):
        with rec_b.batch():
            rec_b.record(
                asset=mes,
                timestep="5min",
                when=df.index[6].to_pydatetime(),
                frame=df.iloc[:7],
                purpose="history",
            )
            raise RuntimeError("abort batch")
    assert len(rec_b.rows) == 5
    assert len(rec_b.observations) == 1
    rec_b.close()


def test_codex_p2_12_concurrent_report_computation_cache_restores_cleanly(monkeypatch):
    """P2 #12: Overlapping threads entering/exiting report_computation_cache() out of order must
    never clobber or leak QuantStats monkey-patches and must isolate per-thread caches."""
    import threading

    import quantstats_lumi.reports as qs_reports
    import quantstats_lumi.stats as qs_stats
    import quantstats_lumi.utils as qs_utils

    calls = {"dd": 0}
    orig_dd = qs_stats.drawdown_details
    orig_agg = qs_utils.aggregate_returns
    orig_metrics = qs_reports.metrics
    orig_prep = qs_utils._prepare_returns

    def counting_dd(series):
        calls["dd"] += 1
        return orig_dd(series)

    monkeypatch.setattr(qs_stats, "drawdown_details", counting_dd)
    s1 = pd.Series([0.0, -0.02, -0.01, 0.0], index=pd.date_range("2025-01-01", periods=4, freq="D"))

    t1_entered = threading.Event()
    t2_entered = threading.Event()
    t1_exited = threading.Event()
    errors: list[BaseException] = []

    def worker_1():
        try:
            with report_speedups.report_computation_cache():
                qs_stats.drawdown_details(s1)
                qs_stats.drawdown_details(s1)  # cached within T1
                t1_entered.set()
                assert t2_entered.wait(timeout=5.0)
            t1_exited.set()
        except BaseException as exc:
            errors.append(exc)
            t1_entered.set()
            t1_exited.set()

    def worker_2():
        try:
            assert t1_entered.wait(timeout=5.0)
            with report_speedups.report_computation_cache():
                t2_entered.set()
                # Wait until T1 exits FIRST (out-of-order unwind!)
                assert t1_exited.wait(timeout=5.0)
                # T2 must still have its own working cache while active.
                qs_stats.drawdown_details(s1)
                qs_stats.drawdown_details(s1)
        except BaseException as exc:
            errors.append(exc)
            t2_entered.set()

    th1 = threading.Thread(target=worker_1)
    th2 = threading.Thread(target=worker_2)
    th1.start()
    th2.start()
    th1.join(timeout=10.0)
    th2.join(timeout=10.0)

    assert not errors, f"Concurrent report_computation_cache raised: {errors}"
    # T1 computed once + T2 computed once (isolated per-thread caches, zero cross-thread leaks).
    assert calls["dd"] == 2
    # Every QuantStats global MUST be cleanly restored after out-of-order unwind!
    assert qs_stats.drawdown_details is counting_dd
    assert qs_utils.aggregate_returns is orig_agg
    assert qs_reports.metrics is orig_metrics
    assert qs_utils._prepare_returns is orig_prep


def test_codex_p2_13_create_tearsheet_does_not_persist_agg_backend(monkeypatch):
    """P2 #13: create_tearsheet() must restore the caller's interactive Matplotlib backend on exit
    (including on exceptions) and never leave the process globally stuck on Agg."""
    import matplotlib
    import matplotlib.pyplot as plt
    import pytest

    import lumibot.tools.indicators as tools_ind

    switches: list[str] = []
    backend_state = {"cur": "TkAgg"}

    monkeypatch.setattr(matplotlib, "get_backend", lambda: backend_state["cur"])
    monkeypatch.setattr(plt, "get_fignums", lambda: [])

    def fake_switch(name):
        switches.append(name)
        backend_state["cur"] = name

    monkeypatch.setattr(plt, "switch_backend", fake_switch)
    monkeypatch.setattr(plt, "close", lambda *a, **kw: None)
    monkeypatch.setattr(tools_ind, "_create_tearsheet_impl", lambda *a, **kw: "ok")

    assert tools_ind.create_tearsheet(save_tearsheet=True) == "ok"
    assert switches == ["Agg", "TkAgg"]
    assert backend_state["cur"] == "TkAgg"

    # Also verify backend restoration if _create_tearsheet_impl raises!
    switches.clear()

    def _fail(*a, **kw):
        raise RuntimeError("tearsheet boom")

    monkeypatch.setattr(tools_ind, "_create_tearsheet_impl", _fail)
    with pytest.raises(RuntimeError, match="tearsheet boom"):
        tools_ind.create_tearsheet(save_tearsheet=True)
    assert switches == ["Agg", "TkAgg"]
    assert backend_state["cur"] == "TkAgg"


# ---------------------------------------------------------------------------
# Codex Round 2 Quantitative & Causality Audit Regression Tests (2 P0 + 7 P1 + 1 P2)
# ---------------------------------------------------------------------------


def test_codex_r2_p0_1_negative_cursor_before_reindexed_history_never_indexes_end():
    """Round 2 P0 #1: Querying dt before a reindexed Data.df must NEVER allow negative
    iter_count (-1) to index datalines[-1] and leak future prices (e.g. May 7's $9,300 on May 4)."""
    import pytz

    tz = pytz.timezone("America/New_York")
    idx_orig = pd.date_range("2025-05-01 09:30", periods=7, freq="1D", tz=tz)
    prices = [100.0, 101.0, 102.0, 103.0, 9100.0, 9200.0, 9300.0]
    df = pd.DataFrame(
        {
            "open": prices,
            "high": [p + 1.0 for p in prices],
            "low": [p - 1.0 for p in prices],
            "close": prices,
            "volume": [1000.0] * 7,
        },
        index=idx_orig,
    )
    aapl = Asset("AAPL")
    data = Data(aapl, df.copy(), timestep="day")
    data.repair_times_and_fill(data.df.index)

    # Reindex data.df forward to start on May 5 (without calling repair_times_and_fill).
    data.df.index = idx_orig + pd.Timedelta(days=4)

    may4 = pd.Timestamp("2025-05-04 09:30", tz=tz).to_pydatetime()
    last_px = data.get_last_price(may4)
    assert last_px != 9300.0, f"Negative cursor wrapped to May 7 last bar: {last_px}"
    assert last_px is None

    snap = data.get_price_snapshot(may4)
    assert snap["close"] is None and snap["open"] is None

    q = data.get_quote(may4)
    assert q["close"] is None and q["open"] is None and q["bar_timestamp"] is None


def test_codex_r2_p0_2_broker_fill_respects_same_index_df_and_low_column_replacement():
    """Round 2 P0 #2: Both same-index data.df replacement AND in-place data.df['low'] column
    replacement must invalidate BacktestingBroker's direct-dataline fill path and Data._bars_df
    so a resting $90 stop actually fills when low drops to $85 (0 shares remaining, not 10)."""
    import pytz

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-01 09:30", periods=10, freq="1min", tz=tz)
    df_calm = pd.DataFrame(
        {"open": 100.0, "high": 102.0, "low": 95.0, "close": 100.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")

    for mode in ("same_index_df_replace", "low_column_replace"):
        data = Data(aapl, df_calm.copy(), timestep="minute")
        ds = PandasDataBacktesting(
            datetime_start=idx[0].to_pydatetime(),
            datetime_end=idx[-1].to_pydatetime(),
            pandas_data={aapl: data},
            show_progress_bar=False,
        )
        ds.load_data()
        broker = BacktestingBroker(data_source=ds)
        broker._update_datetime(idx[2].to_pydatetime())

        # Warm _bars_df and direct execution caches before mutation.
        _ = data.get_bars(idx[2].to_pydatetime(), length=2, timestep="minute", timeshift=-1)

        if mode == "same_index_df_replace":
            df_new = data.df.copy()
            df_new.iloc[2, df_new.columns.get_loc("low")] = 85.0
            df_new.iloc[2, df_new.columns.get_loc("close")] = 88.0
            # Keep exact same DatetimeIndex object!
            df_new.index = data.df.index
            data.df = df_new
        else:
            new_low = data.df["low"].to_numpy().copy()
            new_low[2] = 85.0
            data.df["low"] = new_low

        stop_order = Order("strat_stop", aapl, 10, "sell", stop_price=90.0)
        stop_order.status = Order.OrderStatus.OPEN
        broker._new_orders.append(stop_order)
        filled: list[float] = []
        broker._execute_filled_order = (
            lambda order, price, filled_quantity, strategy, _f=filled, **kw: _f.append(float(price))
        )

        from types import SimpleNamespace

        strat = SimpleNamespace(name="strat_stop", _get_sleeptime_seconds=lambda: 60)
        broker._process_pending_orders_list(strat, [stop_order])
        assert filled == [90.0], f"{mode}: stop missed $85 low; filled={filled}"


def test_codex_r2_p1_3_indicators_129_symbol_store_reload_revalidates():
    """Round 2 P1 #3: When _data_store has >128 symbols (e.g. 129), reloading the selected
    symbol's Data entry must invalidate all indicator caches immediately (EMA 501, not stale 100)."""
    from types import SimpleNamespace

    import pytz

    from lumibot.indicators.indicators import Indicators

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-01 09:30", periods=80, freq="1min", tz=tz)
    df_100 = pd.DataFrame(
        {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1000.0},
        index=idx,
    )
    df_501 = pd.DataFrame(
        {"open": 501.0, "high": 502.0, "low": 500.0, "close": 501.0, "volume": 1000.0},
        index=idx,
    )
    usd = Asset("USD", asset_type="forex")
    store = {}
    target_asset = Asset("SYM000")
    for i in range(129):
        sym = Asset(f"SYM{i:03d}")
        d = Data(sym, df_100.copy(), quote=usd, timestep="minute")
        d.repair_times_and_fill(d.df.index)
        store[(sym, usd)] = d

    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={},
        show_progress_bar=False,
    )
    ds._data_store = store
    assert len(ds._data_store) == 129

    clock = {"now": idx[65].to_pydatetime()}
    strat = SimpleNamespace(
        is_backtesting=True,
        broker=SimpleNamespace(data_source=ds),
        quote_asset=usd,
        get_datetime=lambda: clock["now"],
    )
    ind = Indicators(strat)
    ema1 = float(ind.ema(target_asset, length=10, timestep="minute"))
    assert abs(ema1 - 100.0) < 1e-6

    # Replace SYM000's entry in the 129-symbol store WITHOUT changing len(store) or _data_store_revision!
    new_data = Data(target_asset, df_501.copy(), quote=usd, timestep="minute")
    new_data.repair_times_and_fill(new_data.df.index)
    ds._data_store[(target_asset, usd)] = new_data
    assert len(ds._data_store) == 129

    # Next bar must see 501, never stale 100!
    clock["now"] = idx[66].to_pydatetime()
    ema2 = float(ind.ema(target_asset, length=10, timestep="minute"))
    assert abs(ema2 - 501.0) < 1e-6, f"129-symbol reload served stale EMA {ema2} instead of 501.0"


def test_codex_r2_p1_4_indicator_tools_sma_revalidates_after_column_block_replacement():
    """Round 2 P1 #4: Both calculate('sma') and calculate_tail('sma') must immediately reflect
    503 after df['close'] column/block replacement on the same bar (never retaining stale SMA 100)."""
    from types import SimpleNamespace

    import pytz

    from lumibot.indicators.indicators import Indicators

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-01 09:30", periods=80, freq="1min", tz=tz)
    df_100 = pd.DataFrame(
        {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")
    data = Data(aapl, df_100.copy(), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: data},
        show_progress_bar=False,
    )
    ds.load_data()

    now = idx[65].to_pydatetime()
    strat = SimpleNamespace(
        is_backtesting=True,
        broker=SimpleNamespace(data_source=ds),
        quote_asset=Asset("USD", asset_type="forex"),
        get_datetime=lambda: now,
    )
    ind = Indicators(strat)

    assert abs(float(ind.calculate(aapl, "sma", timestep="minute", parameters={"length": 10})) - 100.0) < 1e-6
    tail1 = ind.calculate_tail(aapl, "sma", tail=3, timestep="minute", parameters={"length": 10})
    assert abs(float(tail1[-1]["value"]) - 100.0) < 1e-6

    # Replace `close` column block on the SAME bar!
    data.df["close"] = np.full(len(data.df), 503.0, dtype=float)

    val2 = float(ind.calculate(aapl, "sma", timestep="minute", parameters={"length": 10}))
    assert abs(val2 - 503.0) < 1e-6, f"calculate('sma') retained stale {val2} instead of 503.0"

    tail2 = ind.calculate_tail(aapl, "sma", tail=3, timestep="minute", parameters={"length": 10})
    assert abs(float(tail2[-1]["value"]) - 503.0) < 1e-6, (
        f"calculate_tail('sma') retained stale {tail2[-1]['value']} instead of 503.0"
    )


def test_codex_r2_p1_5_inplace_mutation_records_updated_market_input_evidence(tmp_path):
    """Round 2 P1 #5: When an in-place close mutation on the same bar updates EMA (e.g. to 248.76),
    market-input evidence MUST record the mutated input row too (never skipping via _recorded_slice_keys)."""
    from types import SimpleNamespace

    import pytz

    from lumibot.indicators.indicators import Indicators

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-01 09:30", periods=80, freq="1min", tz=tz)
    df = pd.DataFrame(
        {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")
    data = Data(aapl, df.copy(), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: data},
        show_progress_bar=False,
    )
    ds.load_data()

    now = idx[65].to_pydatetime()
    strat = SimpleNamespace(
        is_backtesting=True,
        broker=SimpleNamespace(data_source=ds),
        quote_asset=Asset("USD", asset_type="forex"),
        get_datetime=lambda: now,
    )
    ind = Indicators(strat)

    ema1 = float(ind.ema(aapl, length=10, timestep="minute"))
    assert abs(ema1 - 100.0) < 1e-6

    # Mutate visible close IN-PLACE (exact same df, index, and _mgr.blocks ids!) on the SAME bar!
    close_loc = data.df.columns.get_loc("close")
    data.df.iloc[64, close_loc] = 918.18
    ema2 = float(ind.ema(aapl, length=10, timestep="minute"))
    assert ema2 > 200.0

    out_dir = tmp_path / "inplace_ev"
    out_dir.mkdir()
    write_market_input_evidence(ds, out_dir, finalize=True)
    inputs_df = pd.read_csv(out_dir / "market_inputs.csv")
    closes = set(round(float(x), 2) for x in inputs_df["close"].tolist())
    assert 918.18 in closes, f"In-place mutated close 918.18 missing from market_inputs.csv: {closes}"


def test_codex_r2_p1_6_broker_disables_per_bar_ohlc_cache_when_data_get_bars_overridden():
    """Round 2 P1 #6: When Data.get_bars is overridden (returning 121 then 122 across two orders
    on the same bar), per_bar_ohlc_cache must be disabled so both fills see 121 then 122."""
    from types import SimpleNamespace

    import pytz

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2025-05-05 09:30", periods=10, freq="1min", tz=tz)
    df = pd.DataFrame(
        {"open": 110.0, "high": 111.0, "low": 109.0, "close": 110.0, "volume": 1000.0},
        index=idx,
    )
    aapl = Asset("AAPL")
    now = idx[2].to_pydatetime()

    call_prices = iter([121.0, 122.0])

    class _CustomGetBarsData(Data):
        def get_bars(self, dt, length=1, timestep="minute", timeshift=0):
            px = next(call_prices)
            return pd.DataFrame(
                {"open": [px], "high": [px + 1.0], "low": [px - 1.0], "close": [px], "volume": [100.0]},
                index=pd.DatetimeIndex([idx[2]]),
            )

    custom_data = _CustomGetBarsData(aapl, df.copy(), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: custom_data},
        show_progress_bar=False,
    )
    ds.load_data()
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(now)

    filled: list[float] = []
    broker._execute_filled_order = lambda order, price, filled_quantity, strategy, **kw: filled.append(float(price))
    o1 = Order("s_bars", aapl, 1, "buy", order_type="market")
    o2 = Order("s_bars", aapl, 1, "buy", order_type="market")
    o1.status = Order.OrderStatus.OPEN
    o2.status = Order.OrderStatus.OPEN
    broker._new_orders.append(o1)
    broker._new_orders.append(o2)

    strat = SimpleNamespace(name="s_bars", _get_sleeptime_seconds=lambda: 60)
    broker._process_pending_orders_list(strat, [o1, o2])
    assert filled == [121.0, 122.0], f"Data.get_bars override cached across orders: {filled}"


def test_codex_r2_p1_7_sync_futures_metadata_mutated_symbol_es_to_mes():
    """Round 2 P1 #7: Mutating a reused Asset's symbol from ES (50) to MES (5) must invalidate
    _lumibot_synced_meta_state and update multiplier to 5 (never retaining ES's 50)."""
    df = _make_synthetic_5m_mes_df(periods=20, seed=5)
    es = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=50)
    es.min_tick = 0.25
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    mes.min_tick = 0.25
    ds = PandasDataBacktesting(
        datetime_start=df.index[0].to_pydatetime(),
        datetime_end=df.index[-1].to_pydatetime(),
        pandas_data=[Data(es, df.copy(), timestep="minute"), Data(mes, df.copy(), timestep="minute")],
    )
    ds.load_data()

    reused = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    ds._sync_futures_contract_metadata(reused)
    assert reused.multiplier == 50

    reused.symbol = "MES"
    ds._sync_futures_contract_metadata(reused)
    assert reused.multiplier == 5, f"ES->MES retained stale multiplier {reused.multiplier} instead of 5"


def test_codex_r2_p1_8_cancel_open_orders_selects_active_bracket_parents_without_tracked_children():
    """Round 2 P1 #8: cancel_open_orders() must select ALL active bracket parents sitting in
    _filled_orders (matching get_tracked_orders() identically), even when their active child_orders
    are not individually present in _new_orders or lack parent back-pointers."""
    df = _make_synthetic_5m_mes_df(periods=20, seed=17)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ds = PandasDataBacktesting(
        datetime_start=df.index[0].to_pydatetime(),
        datetime_end=df.index[-1].to_pydatetime(),
        pandas_data=[Data(mes, df.copy(), timestep="minute")],
    )
    ds.load_data()
    broker = BacktestingBroker(data_source=ds)

    # Add 300 inert historical filled orders to exercise the large-bucket path too!
    for _ in range(300):
        old = Order(strategy="strat_b", asset=mes, quantity=1, side="buy", order_type="market")
        old.status = Order.OrderStatus.FILLED
        old.position_filled = True
        broker._filled_orders.append(old)

    # Two filled bracket parents whose child orders are active but NOT in _new_orders!
    p1 = Order(
        strategy="strat_b",
        asset=mes,
        quantity=1,
        side="buy",
        order_class="bracket",
        secondary_limit_price=6020.0,
        secondary_stop_price=5980.0,
    )
    p2 = Order(
        strategy="strat_b",
        asset=mes,
        quantity=1,
        side="buy",
        order_class="bracket",
        secondary_limit_price=6030.0,
        secondary_stop_price=5970.0,
    )
    for p in (p1, p2):
        p.status = Order.OrderStatus.FILLED
        p.position_filled = True
        for c in p.child_orders:
            c.status = Order.OrderStatus.OPEN
            c._parent_order_ref = None
            c.parent_identifier = None
        broker._filled_orders.append(p)

    expected = [o for o in broker.get_tracked_orders("strat_b") if o.is_active()]
    assert expected == [p1, p2]

    canceled_seen: list[Order] = []
    broker.cancel_orders = lambda orders_to_cancel, **kw: canceled_seen.extend(orders_to_cancel)
    broker.cancel_open_orders("strat_b")
    assert canceled_seen == expected, f"Expected 2 active bracket parents, got {canceled_seen}"


def test_codex_r2_p2_10_nested_batch_and_post_append_rollback(monkeypatch):
    """Round 2 P2 #10: Nested batch() failures must roll back via SQLite SAVEPOINT (retaining
    outer rows only), and post-append failures in record() (e.g. _remember_rows raising) must
    roll back ALL uncommitted memory-spool and SQLite rows cleanly."""
    import pytest

    df = _make_synthetic_5m_mes_df(periods=20, seed=29)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    # Part A: Nested batch() failure must roll back ONLY the failed inner batch (5 rows, NOT 8!).
    rec = MarketInputEvidence()
    with rec.batch():
        rec.record(asset=mes, timestep="5min", when=df.index[4].to_pydatetime(), frame=df.iloc[:5], purpose="history")
        assert len(rec.rows) == 5
        with pytest.raises(RuntimeError, match="inner boom"):
            with rec.batch():
                rec.record(
                    asset=mes, timestep="5min", when=df.index[7].to_pydatetime(), frame=df.iloc[:8], purpose="history"
                )
                assert len(rec.rows) == 8
                raise RuntimeError("inner boom")
        assert len(rec.rows) == 5
        assert len(rec.observations) == 1
    assert len(rec.rows) == 5
    assert len(rec.observations) == 1
    rec.close()

    # Part B: Post-append failure inside record() memory-spool path (_remember_rows raising) must roll back 7 rows -> 5!
    rec2 = MarketInputEvidence()
    with rec2.deferred_commits():
        rec2.record(asset=mes, timestep="5min", when=df.index[4].to_pydatetime(), frame=df.iloc[:5], purpose="history")
        assert len(rec2.rows) == 5
        assert len(rec2.observations) == 1

        def _remember_boom(*args, **kwargs):
            raise RuntimeError("post-append remember failure")

        with monkeypatch.context() as mp:
            mp.setattr(rec2, "_remember_rows", _remember_boom)
            with pytest.raises(RuntimeError, match="post-append remember failure"):
                rec2.record(
                    asset=mes, timestep="5min", when=df.index[6].to_pydatetime(), frame=df.iloc[:7], purpose="history"
                )
        assert len(rec2.rows) == 5, f"Post-append failure leaked rows: {len(rec2.rows)}"
        assert len(rec2.observations) == 1, f"Post-append failure leaked obs: {len(rec2.observations)}"
    rec2.close()


# =============================================================================
# Codex Round 3 Regression Tests (2 P0 + 4 P1 — Red-First TDD)
# =============================================================================


def test_codex_r3_p0_1_prepend_history_to_data_df_returns_may4_not_may7():
    """Round 3 P0 #1: Prepending history onto `data.df` without calling `repair_times_and_fill()`
    must keep `datalines` synced with live `data.df` so querying May 4 returns May 4 ($103),
    NEVER stale May 7 ($9,300)."""
    from lumibot.entities import Data

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    orig_idx = pd.date_range("2025-05-04", periods=4, freq="1D", tz="America/New_York")
    orig_df = pd.DataFrame(
        {
            "open": [103.0, 9100.0, 9200.0, 9300.0],
            "high": [104.0, 9105.0, 9205.0, 9305.0],
            "low": [102.0, 9095.0, 9195.0, 9295.0],
            "close": [103.0, 9100.0, 9200.0, 9300.0],
            "volume": [1000.0] * 4,
        },
        index=orig_idx,
    )
    data = Data(asset=aapl, df=orig_df.copy(), timestep="day")
    data.repair_times_and_fill(orig_idx)

    may4 = orig_idx[0].to_pydatetime()
    assert data.get_last_price(may4) == 103.0

    # Prepend May 1..May 3 directly onto data.df without calling repair_times_and_fill().
    earlier_idx = pd.date_range("2025-05-01", periods=3, freq="1D", tz="America/New_York")
    earlier_df = pd.DataFrame(
        {
            "open": [100.0, 101.0, 102.0],
            "high": [101.0, 102.0, 103.0],
            "low": [99.0, 100.0, 101.0],
            "close": [100.0, 101.0, 102.0],
            "volume": [1000.0] * 3,
        },
        index=earlier_idx,
    )
    data.df = pd.concat([earlier_df, data.df])

    assert data.get_last_price(may4) == 103.0
    assert data.get_price_snapshot(may4)["close"] == 103.0
    assert data.get_quote(may4)["close"] == 103.0

    # Expanding datetime_start to cover prepended rows must also read prepended May 2 accurately.
    data.datetime_start = earlier_idx[0].to_pydatetime()
    may2 = earlier_idx[1].to_pydatetime()
    assert data.get_last_price(may2) == 101.0


def test_codex_r3_p0_2_mid_pass_reload_while_iterating_pending_orders():
    """Round 3 P0 #2: Reloading `_data_store[key]` or mutating `data.df` mid-pass while
    `_process_pending_orders_list` is iterating pending orders must invalidate per-bar
    store/bar caches so subsequent orders on the same bar fill against the reloaded bar."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order, Position

    def _run_mode(mode: str) -> None:
        aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        idx = pd.date_range("2025-05-05 09:30", periods=5, freq="1min", tz="America/New_York")
        df_initial = pd.DataFrame(
            {
                "open": [100.0] * 5,
                "high": [101.0] * 5,
                "low": [99.0] * 5,
                "close": [100.0] * 5,
                "volume": [1000.0] * 5,
            },
            index=idx,
        )
        df_reloaded = df_initial.copy()
        df_reloaded["low"] = 85.0

        data_obj = Data(asset=aapl, df=df_initial.copy(), timestep="minute")
        ds = PandasDataBacktesting(
            datetime_start=idx[0].to_pydatetime(),
            datetime_end=idx[-1].to_pydatetime(),
            pandas_data={aapl: data_obj},
            show_progress_bar=False,
        )
        broker = BacktestingBroker(data_source=ds)
        broker._update_datetime(idx[2].to_pydatetime())

        # Resolve live store key for AAPL
        store_key = ds.find_asset_in_data_store(aapl, timestep="minute")
        assert store_key is not None

        class _MidPassReloadStrat:
            name = "mid_pass_strat"
            is_backtesting = True
            quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
            parameters = {}
            _cash = 100_000.0

            def __init__(self):
                self.reloaded = False

            def log_message(self, *args, **kwargs):
                pass

            def _set_cash_position(self, value):
                self._cash = float(value)

            def get_cash(self):
                return self._cash

            def _get_sleeptime_seconds(self):
                return 60

        strat = _MidPassReloadStrat()
        broker._filled_positions.append(Position(strat.name, aapl, quantity=9))

        # Order 1: BUY limit 1 AAPL at $100.5 -> fills via OHLC bar (low=99 <= 100.5), populating
        # per_bar_store_cache and per_bar_direct_bar_cache for AAPL!
        order1 = Order(
            strategy=strat.name,
            asset=aapl,
            quantity=1,
            side=Order.OrderSide.BUY,
            limit_price=100.5,
            order_type=Order.OrderType.LIMIT,
        )
        order1.status = Order.OrderStatus.OPEN
        # Order 2: SELL stop 10 AAPL at $90.0 -> does NOT fill at initial low=99, MUST fill at reloaded low=85!
        order2 = Order(
            strategy=strat.name,
            asset=aapl,
            quantity=10,
            side=Order.OrderSide.SELL,
            stop_price=90.0,
            order_type=Order.OrderType.STOP,
        )
        order2.status = Order.OrderStatus.OPEN
        broker._new_orders.append(order1)
        broker._new_orders.append(order2)

        orig_exec = broker._execute_filled_order

        def _exec_and_reload(order, price, filled_quantity, strategy, *args, **kwargs):
            res = orig_exec(order, price, filled_quantity, strategy, *args, **kwargs)
            if order is order1 and not strat.reloaded:
                strat.reloaded = True
                if mode == "store_replace":
                    # Direct dict replacement WITHOUT bumping _data_store_revision!
                    new_data = Data(asset=aapl, df=df_reloaded.copy(), timestep="minute")
                    new_data.repair_times_and_fill(idx)
                    ds._data_store[store_key] = new_data
                elif mode == "df_replace":
                    ds._data_store[store_key].df = df_reloaded.copy()
                elif mode == "low_col_replace":
                    ds._data_store[store_key].df["low"] = pd.Series([85.0] * 5, index=idx)
            return res

        broker._execute_filled_order = _exec_and_reload
        broker.process_pending_orders(strat)

        assert strat.reloaded is True, f"mode={mode}: order1 did not trigger mid-pass reload"
        pos = broker.get_tracked_position(strat.name, aapl)
        rem_qty = 0 if pos is None else float(pos.quantity)
        assert rem_qty == 0.0, f"mode={mode}: expected 0 shares remaining after mid-pass reload, got {rem_qty}"

    for mode in ("store_replace", "df_replace", "low_col_replace"):
        _run_mode(mode)


def test_codex_r3_p1_3_bars_object_detaches_backing_store_and_never_serializes_future_bars():
    """Round 3 P1 #3: Returned `Bars` objects for 3 requested bars must NEVER retain a reference
    to the full 100-bar backing DataFrame or serialize future prices via pickle/copy."""
    import copy
    import pickle
    import struct

    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    idx = pd.date_range("2025-05-05 09:30", periods=100, freq="1min", tz="America/New_York")
    closes = np.linspace(100.0, 199.0, 100)
    sentinel_future_price = 987654.25
    closes[99] = sentinel_future_price
    df = pd.DataFrame(
        {
            "open": closes,
            "high": closes + 1.0,
            "low": closes - 1.0,
            "close": closes,
            "volume": np.full(100, 1000.0),
        },
        index=idx,
    )
    data_obj = Data(asset=aapl, df=df.copy(), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=(idx[-1] + pd.Timedelta(minutes=2)).to_pydatetime(),
        pandas_data={aapl: data_obj},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[5].to_pydatetime())

    sentinel_bytes = struct.pack("<d", sentinel_future_price)

    # Direct DataSource.get_historical_prices
    bars_ds = ds.get_historical_prices(aapl, 3, timestep="minute")
    assert bars_ds is not None and len(bars_ds.df) == 3
    assert not hasattr(bars_ds, "_evidence_source_slice")
    pickled_ds = pickle.dumps(bars_ds)
    assert sentinel_bytes not in pickled_ds, "Future bar #99 leaked into pickled Bars from PandasData!"
    restored_ds = pickle.loads(pickled_ds)
    assert len(restored_ds.df) == 3
    copied_ds = copy.deepcopy(bars_ds)
    assert len(copied_ds.df) == 3 and not hasattr(copied_ds, "_evidence_source_slice")

    # Strategy.get_historical_prices with MarketInputEvidence active
    captured = {}

    class _ThreeBarsStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.ran = False

        def on_trading_iteration(self):
            if self.ran:
                return
            self.ran = True
            b = self.get_historical_prices(aapl, 3, timestep="minute")
            captured["bars"] = b

    strat = _ThreeBarsStrat(broker=broker)
    ds._market_input_evidence = MarketInputEvidence()
    strat.initialize()
    strat.on_trading_iteration()

    bars_strat = captured["bars"]
    assert bars_strat is not None and len(bars_strat.df) == 3
    assert not hasattr(bars_strat, "_evidence_source_slice")
    pickled_strat = pickle.dumps(bars_strat)
    assert sentinel_bytes not in pickled_strat, "Future bar #99 leaked into pickled Bars from Strategy!"
    assert len(ds._market_input_evidence.rows) == 3
    ds._market_input_evidence.close()


def test_codex_r3_p1_4_indicators_exchange_switch_and_preferred_quote_reload():
    """Round 3 P1 #4: Switching `data_source.exchange` or `asset.exchange`, OR adding a preferred
    quote (USD alongside USDT fallback in a 129-symbol store at constant len=129) must re-route
    immediately and return 502 instead of stale 100."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    idx = pd.date_range("2025-05-05 09:30", periods=10, freq="1min", tz="America/New_York")

    def _const_df(val: float) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "open": [val] * 10,
                "high": [val + 1.0] * 10,
                "low": [val - 1.0] * 10,
                "close": [val] * 10,
                "volume": [1000.0] * 10,
            },
            index=idx,
        )

    # Part A: data_source.exchange switch & asset.exchange switch
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usd = Asset("USD", asset_type=Asset.AssetType.CRYPTO)
    d_cb = Data(asset=btc, quote=usd, df=_const_df(100.0), timestep="minute")
    d_cb.exchange = "COINBASE"
    d_bn = Data(asset=btc, quote=usd, df=_const_df(502.0), timestep="minute")
    d_bn.exchange = "BINANCE"
    d_cb.repair_times_and_fill(idx)
    d_bn.repair_times_and_fill(idx)

    class _ExchDS(PandasDataBacktesting):
        def _normalize_exchange_key(self, ex):
            return str(ex or "AUTO").strip().upper()

    ds_ex = _ExchDS(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={},
        show_progress_bar=False,
    )
    ds_ex.exchange = "COINBASE"
    ds_ex._data_store[(btc, usd, "minute", "COINBASE")] = d_cb
    ds_ex._data_store[(btc, usd, "minute", "BINANCE")] = d_bn
    broker_ex = BacktestingBroker(data_source=ds_ex)
    broker_ex._update_datetime(idx[6].to_pydatetime())

    class _IndStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    strat_ex = _IndStrat(broker=broker_ex)
    strat_ex.quote_asset = usd
    strat_ex.indicators._fallback_length = 5
    val1 = strat_ex.indicators.ema(btc, length=3, timestep="minute")
    assert abs(val1 - 100.0) < 1e-9

    # Switch data_source.exchange on next bar -> must return 502.0, NOT stale 100.0!
    ds_ex.exchange = "BINANCE"
    broker_ex._update_datetime(idx[7].to_pydatetime())
    val2 = strat_ex.indicators.ema(btc, length=3, timestep="minute")
    assert abs(val2 - 502.0) < 1e-9, f"Expected 502.0 after data_source.exchange switch, got {val2}"

    # Switch back to COINBASE on same bar -> 100.0
    ds_ex.exchange = "COINBASE"
    val3 = strat_ex.indicators.ema(btc, length=3, timestep="minute")
    assert abs(val3 - 100.0) < 1e-9, f"Expected 100.0 after same-bar exchange switch, got {val3}"

    # Explicit exchange= argument switching on same & next bar via calculate()
    val_cb = strat_ex.indicators.calculate(
        btc, "ema", timestep="minute", parameters={"length": 3}, exchange="COINBASE"
    )
    val_bn = strat_ex.indicators.calculate(
        btc, "ema", timestep="minute", parameters={"length": 3}, exchange="BINANCE"
    )
    assert abs(val_cb - 100.0) < 1e-9
    assert abs(val_bn - 502.0) < 1e-9

    # Asset.exchange switch with custom find_asset_in_data_store routing by asset.exchange
    aapl_ex = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    d_nyse = Data(asset=aapl_ex, df=_const_df(100.0), timestep="minute")
    d_nasdaq = Data(asset=aapl_ex, df=_const_df(502.0), timestep="minute")
    d_nyse.repair_times_and_fill(idx)
    d_nasdaq.repair_times_and_fill(idx)

    class _AssetExchDS(PandasDataBacktesting):
        def find_asset_in_data_store(self, asset, quote=None, timestep=None):
            ex = getattr(asset, "exchange", None) or "NYSE"
            return (asset, None, "minute") if ex == "NYSE" else (asset, None, "1minute")

    ds_aex = _AssetExchDS(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={},
        show_progress_bar=False,
    )
    ds_aex._data_store[(aapl_ex, None, "minute")] = d_nyse
    ds_aex._data_store[(aapl_ex, None, "1minute")] = d_nasdaq
    broker_aex = BacktestingBroker(data_source=ds_aex)
    broker_aex._update_datetime(idx[6].to_pydatetime())
    strat_aex = _IndStrat(broker=broker_aex)
    strat_aex.indicators._fallback_length = 5
    aapl_mut = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    aapl_mut.exchange = "NYSE"
    assert abs(strat_aex.indicators.ema(aapl_mut, length=3, timestep="minute") - 100.0) < 1e-9
    aapl_mut.exchange = "NASDAQ"
    broker_aex._update_datetime(idx[7].to_pydatetime())
    val_aex = strat_aex.indicators.ema(aapl_mut, length=3, timestep="minute")
    assert abs(val_aex - 502.0) < 1e-9, f"Expected 502.0 after asset.exchange switch, got {val_aex}"

    # Part B: Preferred-quote reload (USD added alongside USDT fallback in 129- & 300-symbol stores at constant len)
    usdt = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    d_usdt = Data(asset=btc, quote=usdt, df=_const_df(100.0), timestep="minute")
    d_usd = Data(asset=btc, quote=usd, df=_const_df(502.0), timestep="minute")
    d_usdt.repair_times_and_fill(idx)
    d_usd.repair_times_and_fill(idx)

    for dummy_count in (128, 299):
        ds_q = PandasDataBacktesting(
            datetime_start=idx[0].to_pydatetime(),
            datetime_end=idx[-1].to_pydatetime(),
            pandas_data={},
            show_progress_bar=False,
        )
        for k_i in range(dummy_count):
            dummy_asset = Asset(f"SYM{k_i}", asset_type=Asset.AssetType.STOCK)
            d_dummy = Data(asset=dummy_asset, df=_const_df(50.0 + k_i), timestep="minute")
            d_dummy.repair_times_and_fill(idx)
            ds_q._data_store[(dummy_asset, None, "minute")] = d_dummy
        ds_q._data_store[(btc, usdt, "minute")] = d_usdt
        assert len(ds_q._data_store) == dummy_count + 1

        broker_q = BacktestingBroker(data_source=ds_q)
        broker_q._update_datetime(idx[6].to_pydatetime())
        strat_q = _IndStrat(broker=broker_q)
        strat_q.quote_asset = usd
        strat_q.indicators._fallback_length = 5

        val_q1 = strat_q.indicators.ema(btc, length=3, timestep="minute")
        assert abs(val_q1 - 100.0) < 1e-9

        # Swap 1 dummy symbol out and add preferred (BTC, USD) WITHOUT bumping _data_store_revision
        # so len(store) stays constant AND old (BTC, USDT) remains present in store!
        first_dummy_key = (Asset("SYM0", asset_type=Asset.AssetType.STOCK), None, "minute")
        del ds_q._data_store[first_dummy_key]
        ds_q._data_store[(btc, usd, "minute")] = d_usd
        assert len(ds_q._data_store) == dummy_count + 1

        broker_q._update_datetime(idx[7].to_pydatetime())
        val_q2 = strat_q.indicators.ema(btc, length=3, timestep="minute")
        assert abs(val_q2 - 502.0) < 1e-9, (
            f"Expected 502.0 after preferred-quote USD reload in {dummy_count + 1}-symbol store, got {val_q2}"
        )


def test_codex_r3_p1_5_cancel_open_orders_detects_late_child_attachment_on_terminal_parent():
    """Round 3 P1 #5: Attaching a child order to a parent AFTER that parent was already indexed
    in a >256-order terminal bucket (`add_child_order`, `child_orders.append`, or reassignment)
    must still be selected by `cancel_open_orders()`."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order

    df = _make_synthetic_5m_mes_df(periods=10, seed=31)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ds = PandasDataBacktesting(
        datetime_start=df.index[0].to_pydatetime(),
        datetime_end=df.index[-1].to_pydatetime(),
        pandas_data={mes: Data(asset=mes, df=df.copy(), timestep="minute")},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)

    for _ in range(270):
        old = Order(strategy="strat_c", asset=mes, quantity=1, side="buy")
        old.status = Order.OrderStatus.FILLED
        old.position_filled = True
        broker._filled_orders.append(old)

    # Three filled parents with NO child_orders yet when indexed into _filled_orders
    p_add = Order(strategy="strat_c", asset=mes, quantity=1, side="buy")
    p_append = Order(strategy="strat_c", asset=mes, quantity=1, side="buy")
    p_assign = Order(strategy="strat_c", asset=mes, quantity=1, side="buy")
    for p in (p_add, p_append, p_assign):
        p.status = Order.OrderStatus.FILLED
        p.position_filled = True
        broker._filled_orders.append(p)

    # Two normal open orders in _new_orders
    open1 = Order(strategy="strat_c", asset=mes, quantity=1, side="sell", limit_price=6050.0)
    open2 = Order(strategy="strat_c", asset=mes, quantity=1, side="sell", stop_price=5950.0)
    open1.status = Order.OrderStatus.OPEN
    open2.status = Order.OrderStatus.OPEN
    broker._new_orders.append(open1)
    broker._new_orders.append(open2)

    # Warm _terminal_active_candidate_index while p_add/p_append/p_assign have empty child_orders!
    canceled_warm: list[Order] = []
    broker.cancel_orders = lambda orders_to_cancel, **kw: canceled_warm.extend(orders_to_cancel)
    broker.cancel_open_orders("strat_c")
    assert canceled_warm == [open1, open2]

    # Now attach active child orders AFTER parents are already indexed in _filled_orders!
    c1 = Order(strategy="strat_c", asset=mes, quantity=1, side="sell", limit_price=6060.0)
    c1.status = Order.OrderStatus.OPEN
    p_add.add_child_order(c1)

    expected_1 = [o for o in broker.get_tracked_orders("strat_c") if o.is_active()]
    assert len(expected_1) == 3
    canceled_1: list[Order] = []
    broker.cancel_orders = lambda orders_to_cancel, **kw: canceled_1.extend(orders_to_cancel)
    broker.cancel_open_orders("strat_c")
    assert canceled_1 == expected_1, f"Expected 3 cancellations after add_child_order, got {len(canceled_1)}"

    # Also test direct list mutation (`child_orders.append`) and list reassignment (`child_orders = [...]`)
    c2 = Order(strategy="strat_c", asset=mes, quantity=1, side="sell", limit_price=6070.0)
    c2.status = Order.OrderStatus.OPEN
    p_append.child_orders.append(c2)

    c3 = Order(strategy="strat_c", asset=mes, quantity=1, side="sell", limit_price=6080.0)
    c3.status = Order.OrderStatus.OPEN
    p_assign.child_orders = [c3]

    expected_2 = [o for o in broker.get_tracked_orders("strat_c") if o.is_active()]
    assert len(expected_2) == 5
    canceled_2: list[Order] = []
    broker.cancel_orders = lambda orders_to_cancel, **kw: canceled_2.extend(orders_to_cancel)
    broker.cancel_open_orders("strat_c")
    assert canceled_2 == expected_2, f"Expected 5 cancellations after append & assign, got {len(canceled_2)}"


def test_codex_r3_p1_6_pickle_bracket_and_oco_orders_succeeds():
    """Round 3 P1 #6: Pickling bracket, OCO, and OTO orders must succeed cleanly (no unpicklable
    weakref attribute) and preserve child orders and dependent_order links."""
    import pickle

    from lumibot.entities import Order

    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    bracket = Order(
        strategy="pickle_strat",
        asset=mes,
        quantity=2,
        side="buy",
        order_class="bracket",
        secondary_limit_price=6050.0,
        secondary_stop_price=5950.0,
    )
    oco = Order(
        strategy="pickle_strat",
        asset=mes,
        quantity=2,
        side="sell",
        order_class="oco",
        limit_price=6050.0,
        stop_price=5950.0,
    )
    oto = Order(
        strategy="pickle_strat",
        asset=mes,
        quantity=2,
        side="buy",
        order_class="oto",
        secondary_stop_price=5950.0,
    )

    for order in (bracket, oco, oto):
        for proto in range(pickle.HIGHEST_PROTOCOL + 1):
            restored = pickle.loads(pickle.dumps(order, protocol=proto))
            assert restored.order_class == order.order_class
            assert len(restored.child_orders) == len(order.child_orders)
            assert restored.child_orders._scanned_flag is restored._terminal_scanned_flag
            d = restored.to_dict()
            assert "child_orders" in d and len(d["child_orders"]) == len(order.child_orders)
            if len(restored.child_orders) == 2:
                assert restored.child_orders[0].dependent_order is restored.child_orders[1]
                assert restored.child_orders[1].dependent_order is restored.child_orders[0]


# =============================================================================
# Codex Round 4 Regression Tests (2 P0 + 3 P1 — Red-First TDD)
# =============================================================================


def test_codex_r4_p0_1_full_length_ioc_and_fok_aliases_cancel_immediately():
    """Round 4 P0 #1: Full-length IOC/FOK aliases (`immediate_or_cancel`, `fill_or_kill`,
    `immediate-or-cancel`, `fill-or-kill`) must cancel immediately when unfilled on bar 0,
    NEVER filling one minute later at $90."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order

    idx = pd.date_range("2025-05-05 09:30", periods=4, freq="1min", tz="America/New_York")
    df = pd.DataFrame(
        {
            "open": [100.0, 100.0, 90.0, 90.0],
            "high": [101.0, 101.0, 91.0, 91.0],
            "low": [99.0, 99.0, 85.0, 85.0],
            "close": [100.0, 100.0, 90.0, 90.0],
            "volume": [1000.0] * 4,
        },
        index=idx,
    )

    class _DummyStrat:
        name = "ioc_alias_strat"
        is_backtesting = True
        quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
        parameters = {}
        _cash = 100_000.0

        def log_message(self, *args, **kwargs):
            pass

        def _set_cash_position(self, value):
            self._cash = float(value)

        def get_cash(self):
            return self._cash

        def _get_sleeptime_seconds(self):
            return 60

    for tif_alias in ("immediate_or_cancel", "fill_or_kill", "immediate-or-cancel", "fill-or-kill"):
        aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        ds = PandasDataBacktesting(
            datetime_start=idx[0].to_pydatetime(),
            datetime_end=idx[-1].to_pydatetime(),
            pandas_data={aapl: Data(asset=aapl, df=df.copy(), timestep="minute")},
            show_progress_bar=False,
        )
        broker = BacktestingBroker(data_source=ds)
        broker._update_datetime(idx[1].to_pydatetime())
        strat = _DummyStrat()

        o = Order(
            strategy=strat.name,
            asset=aapl,
            quantity=10,
            side=Order.OrderSide.BUY,
            limit_price=90.0,
            order_type=Order.OrderType.LIMIT,
            time_in_force=tif_alias,
        )
        o.status = Order.OrderStatus.OPEN
        broker._new_orders.append(o)

        # Bar 1 has low=99 (> $90 limit): immediate TIF MUST cancel right now!
        broker.process_pending_orders(strat)
        assert o.is_canceled(), f"tif={tif_alias}: expected immediate cancellation on bar 1, got status={o.status}"
        assert not o.is_filled(), f"tif={tif_alias}: should not fill on bar 1"

        # Advancing to bar 2 (low=85 <= $90) must NEVER fill the canceled order!
        broker._update_datetime(idx[2].to_pydatetime())
        broker.process_pending_orders(strat)
        assert not o.is_filled(), f"tif={tif_alias}: filled one minute later at $90 instead of canceling!"
        pos = broker.get_tracked_position(strat.name, aapl)
        assert pos is None or float(pos.quantity) == 0.0


def test_codex_r4_p1_2_legacy_order_and_lazy_event_pickles_migrate_cleanly():
    """Round 4 P1 #2: Legacy pre-4.6.150 pickles (raw `child_orders` & `position_filled` in
    Order.__dict__ plus legacy `(None, {'_flag': bool, '_event': None})` _LazyEvent state)
    must unpickle without losing child_orders or corrupting event state."""
    import copyreg
    import pickle

    from lumibot.entities.order import Order, _LazyEvent

    # Simulate exact legacy _LazyEvent pickle state produced by Python __slots__ without __getstate__
    ev_unset = _LazyEvent()
    ev_unset.__setstate__((None, {"_flag": False, "_event": None}))
    assert ev_unset.is_set() is False, "Legacy unset _LazyEvent corrupted to True!"

    ev_set = _LazyEvent()
    ev_set.__setstate__((None, {"_flag": True, "_event": None}))
    assert ev_set.is_set() is True, "Legacy set _LazyEvent lost True state!"

    # Also test full pickle stream carrying legacy (None, {'_flag': False, '_event': None}) tuple
    # AND legacy Order.__dict__ with raw 'child_orders' list and 'position_filled' bool
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    c1 = Order(strategy="leg_s", asset=mes, quantity=1, side="sell", limit_price=6050.0)
    c2 = Order(strategy="leg_s", asset=mes, quantity=1, side="sell", stop_price=5950.0)

    parent = Order(strategy="leg_s", asset=mes, quantity=1, side="buy")
    legacy_dict = dict(parent.__dict__)
    legacy_dict.pop("_child_orders", None)
    legacy_dict.pop("_position_filled", None)
    legacy_dict.pop("_terminal_scanned_flag", None)
    legacy_dict["child_orders"] = [c1, c2]
    legacy_dict["position_filled"] = True

    class _LegacyLazyEventProxy:
        def __init__(self, flag: bool):
            self.flag = flag

        def __reduce_ex__(self, proto):
            return (copyreg._reconstructor, (_LazyEvent, object, None), (None, {"_flag": self.flag, "_event": None}))

    class _LegacyOrderProxy:
        def __init__(self, state_dict):
            self.state_dict = state_dict

        def __reduce_ex__(self, proto):
            return (copyreg._reconstructor, (Order, object, None), self.state_dict)

    legacy_dict["_new_event"] = _LegacyLazyEventProxy(False)
    legacy_dict["_filled_event"] = _LegacyLazyEventProxy(True)
    legacy_dict["_canceled_event"] = _LegacyLazyEventProxy(False)
    legacy_dict["_partial_filled_event"] = _LegacyLazyEventProxy(False)
    legacy_dict["_closed_event"] = _LegacyLazyEventProxy(False)

    for proto in (2, 3, 4, pickle.HIGHEST_PROTOCOL):
        blob = pickle.dumps(_LegacyOrderProxy(legacy_dict), protocol=proto)
        restored = pickle.loads(blob)
        assert isinstance(restored, Order)
        assert restored.child_orders is not None and len(restored.child_orders) == 2
        assert restored.position_filled is True
        assert restored._new_event.is_set() is False
        assert restored._filled_event.is_set() is True
        assert restored._canceled_event.is_set() is False


def test_codex_r4_p1_3_stub_broker_and_mock_order_fixture_compatibility():
    """Round 4 P1 #3: Stub `BacktestingBroker.__new__` without logger/_filled_orders,
    `Mock(spec=Order)` passed to `Broker._mark_local_order_ownership`, and patched
    `matplotlib.colors.is_color_like` must all work without raising."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock, Mock, patch

    from lumibot.backtesting import BacktestingBroker
    from lumibot.brokers.broker import Broker
    from lumibot.entities import Order

    # Part A: Stub BacktestingBroker.__new__ missing logger and order buckets
    stub = BacktestingBroker.__new__(BacktestingBroker)
    stub_dt = pd.Timestamp("2025-05-05 09:35", tz="America/New_York").to_pydatetime()
    stub._datetime = stub_dt
    stub.data_source = SimpleNamespace(SOURCE="CCXT", _timestep="minute", get_datetime=lambda: stub_dt)
    stub.hybrid_prefetcher = None
    stub.prefetcher = None
    stub._audit_enabled = lambda: False
    stub._process_pending_orders_list(SimpleNamespace(name="stub_strat"), [])

    # Part B: Mock(spec=Order) must not crash Broker._mark_local_order_ownership
    mock_order = Mock(spec=Order)
    Broker._mark_local_order_ownership(mock_order)
    assert mock_order._local_order_ownership is True

    # Part C: _normalize_plot_color respects patch("matplotlib.colors.is_color_like", ...)
    s = Strategy.__new__(Strategy)
    s.logger = MagicMock()
    with patch("matplotlib.colors.is_color_like", side_effect=RuntimeError("mpl err")):
        assert s._normalize_plot_color("red", default="blue", context="line") == "blue"


def test_codex_r4_p0_4_quote_cache_invalidates_on_store_df_column_and_inplace_reload():
    """Round 4 P0 #4: BacktestingBroker.get_quote() must invalidate cached quotes whenever the
    backing store entry, `data.df`, quote columns, or in-place quote cell values change on the
    same timestamp (e.g. $100.25 -> $110.25), even without incrementing `_data_store_revision`."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    idx = pd.date_range("2025-05-05 09:30", periods=5, freq="1min", tz="America/New_York")

    def _quote_df(bid_val: float, ask_val: float) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "open": [bid_val] * 5,
                "high": [ask_val] * 5,
                "low": [bid_val] * 5,
                "close": [bid_val] * 5,
                "bid": [bid_val] * 5,
                "ask": [ask_val] * 5,
                "volume": [1000.0] * 5,
            },
            index=idx,
        )

    data_obj = Data(asset=aapl, df=_quote_df(100.0, 100.25), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=(idx[-1] + pd.Timedelta(minutes=2)).to_pydatetime(),
        pandas_data={aapl: data_obj},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[2].to_pydatetime())

    q0 = broker.get_quote(aapl)
    assert q0 is not None and float(q0.ask) == 100.25

    store_key = ds.find_asset_in_data_store(aapl)
    assert store_key is not None

    # Mode 1: Direct _data_store[store_key] replacement without bumping _data_store_revision
    d_110 = Data(asset=aapl, df=_quote_df(110.0, 110.25), timestep="minute")
    d_110.repair_times_and_fill(idx)
    ds._data_store[store_key] = d_110
    q1 = broker.get_quote(aapl)
    assert q1 is not None and float(q1.ask) == 110.25, f"Mode 1 stale quote: {q1.ask}"

    # Mode 2: Same Data object, replaced .df
    d_110.df = _quote_df(120.0, 120.25)
    q2 = broker.get_quote(aapl)
    assert q2 is not None and float(q2.ask) == 120.25, f"Mode 2 stale quote: {q2.ask}"

    # Mode 3: Same Data object, replaced ask column block
    d_110.df["ask"] = pd.Series([130.25] * 5, index=idx)
    q3 = broker.get_quote(aapl)
    assert q3 is not None and float(q3.ask) == 130.25, f"Mode 3 stale quote: {q3.ask}"

    # Mode 4: Same Data object, in-place ask cell mutation
    ask_col_pos = d_110.df.columns.get_loc("ask")
    d_110.df.iloc[2, ask_col_pos] = 140.25
    q4 = broker.get_quote(aapl)
    assert q4 is not None and float(q4.ask) == 140.25, f"Mode 4 stale quote: {q4.ask}"


def test_codex_r4_p1_5_bars_numpy_buffers_and_index_are_detached_from_backing_store():
    """Round 4 P1 #5: Returned `Bars` DataFrames must have detached NumPy buffers and DatetimeIndex
    (no shared memory / `.base` exposing future backing-store rows, and mutating a returned Bars
    slice must never corrupt the backing store or subsequent calls on the same bar)."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    idx = pd.date_range("2025-05-05 09:30", periods=100, freq="1min", tz="America/New_York")
    closes = np.linspace(100.0, 199.0, 100)
    closes[99] = 987654.25
    df = pd.DataFrame(
        {
            "open": closes.copy(),
            "high": closes + 1.0,
            "low": closes - 1.0,
            "close": closes.copy(),
            "volume": np.full(100, 1000.0),
        },
        index=idx,
    )
    data_obj = Data(asset=aapl, df=df.copy(), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=(idx[-1] + pd.Timedelta(minutes=2)).to_pydatetime(),
        pandas_data={aapl: data_obj},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[5].to_pydatetime())

    stored = ds._data_store[ds.find_asset_in_data_store(aapl)]
    orig_close_val = float(stored.df["close"].iloc[2])

    b1 = ds.get_historical_prices(aapl, 3, timestep="minute")
    assert b1 is not None and len(b1.df) == 3
    assert not np.shares_memory(b1.df["close"].to_numpy(), stored.df["close"].to_numpy())
    assert not np.shares_memory(b1.df.index.asi8, stored.df.index.asi8)

    # Mutating b1.df must NOT mutate stored.df OR a second call on the same bar!
    b1.df.iloc[0, b1.df.columns.get_loc("close")] = -999.0
    assert float(stored.df["close"].iloc[2]) == orig_close_val

    b2 = ds.get_historical_prices(aapl, 3, timestep="minute")
    assert b2 is not None and float(b2.df["close"].iloc[0]) == orig_close_val
    assert not np.shares_memory(b2.df["close"].to_numpy(), stored.df["close"].to_numpy())
    assert not np.shares_memory(b2.df.index.asi8, stored.df.index.asi8)

    # Strategy.get_historical_prices with MarketInputEvidence active still records exact 3 bars
    class _DetachedBarsStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            self.last_bars = self.get_historical_prices(aapl, 3, timestep="minute")

    strat = _DetachedBarsStrat(broker=broker)
    ds._market_input_evidence = MarketInputEvidence()
    strat.initialize()
    strat.on_trading_iteration()
    assert len(strat.last_bars.df) == 3
    assert not np.shares_memory(strat.last_bars.df["close"].to_numpy(), stored.df["close"].to_numpy())
    assert not np.shares_memory(strat.last_bars.df.index.asi8, stored.df.index.asi8)
    assert len(ds._market_input_evidence.rows) == 3
    ds._market_input_evidence.close()


# =============================================================================
# Codex Round 5 Regression Tests (1 P0 + 2 P1 — Red-First TDD)
# =============================================================================


def test_codex_r5_p0_1_quote_cache_invalidates_on_inplace_open_high_low_volume_and_meta():
    """Round 5 P0 #1: BacktestingBroker.get_quote() must invalidate cached quotes on in-place
    mutations to `open` (used for forming intraday bars -> market fills), `high`, `low`, `volume`,
    `bid_size`, `ask_size`, `last_bid_time`, `bar_is_observed`, and companion store entries."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    idx = pd.date_range("2025-05-05 09:30", periods=5, freq="1min", tz="America/New_York")
    t0 = pd.Timestamp("2025-05-05 09:32:00", tz="America/New_York")
    t1 = pd.Timestamp("2025-05-05 09:32:05", tz="America/New_York")
    df = pd.DataFrame(
        {
            "open": [100.25] * 5,
            "high": [101.0] * 5,
            "low": [99.5] * 5,
            "close": [100.5] * 5,
            "volume": [1000.0] * 5,
            "bid": [np.nan] * 5,
            "ask": [np.nan] * 5,
            "bid_size": [100.0] * 5,
            "ask_size": [200.0] * 5,
            "last_bid_time": [t0] * 5,
            "bar_is_observed": [True] * 5,
        },
        index=idx,
    )
    data_obj = Data(asset=aapl, df=df.copy(), timestep="minute")
    data_obj.repair_times_and_fill(idx)
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=(idx[-1] + pd.Timedelta(minutes=2)).to_pydatetime(),
        pandas_data={aapl: data_obj},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[2].to_pydatetime())
    stored = ds._data_store[ds.find_asset_in_data_store(aapl)]

    # Forming bar at idx[2]: Data.get_quote uses `open` ($100.25) as `price`
    q0 = broker.get_quote(aapl)
    assert q0 is not None and float(q0.price) == 100.25

    # In-place mutation of `open` ($100.25 -> $110.25) MUST invalidate cached quote immediately!
    stored.df.iloc[2, stored.df.columns.get_loc("open")] = 110.25
    q1 = broker.get_quote(aapl)
    assert q1 is not None and float(q1.price) == 110.25, f"Stale quote after in-place open update: {q1.price}"

    stored.df.iloc[2, stored.df.columns.get_loc("bid_size")] = 777.0
    stored.df.iloc[2, stored.df.columns.get_loc("ask_size")] = 888.0
    q3 = broker.get_quote(aapl)
    assert q3 is not None and float(q3.bid_size) == 777.0 and float(q3.ask_size) == 888.0

    stored.datalines["last_bid_time"].dataline[2] = t1
    q4 = broker.get_quote(aapl)
    assert q4 is not None and q4.bid_time == t1.to_pydatetime()

    stored.df.iloc[2, stored.df.columns.get_loc("bar_is_observed")] = False
    q5 = broker.get_quote(aapl)
    assert q5 is not None and q5.raw_data.get("bar_is_observed") is False
    stored.df.iloc[2, stored.df.columns.get_loc("bar_is_observed")] = True
    q5b = broker.get_quote(aapl)
    assert q5b is not None and q5b.raw_data.get("bar_is_observed") is True

    # Actual market fill at idx[2] after in-place `open` update must execute at $110.25 (not $100.25)!
    class _FillStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    strat = _FillStrat(broker=broker)
    strat.initialize()
    strat._set_cash_position(100_000.0)
    order = Order(strategy=strat.name, asset=aapl, quantity=1, side="buy", order_type="market")
    broker._new_orders.append(order)
    broker.process_pending_orders(strat)
    assert order.is_filled()
    assert abs(float(order.avg_fill_price) - 110.25) < 1e-6, (
        f"Expected fill at updated open $110.25, got {order.avg_fill_price}"
    )

    # Advance monotonically to closed bar after idx[-1]: raw_data reflects in-place high/low/volume edits
    broker._update_datetime((idx[-1] + pd.Timedelta(minutes=1)).to_pydatetime())
    q_closed_0 = broker.get_quote(aapl)
    assert q_closed_0 is not None and float(q_closed_0.raw_data["high"]) == 101.0
    stored.df.iloc[-1, stored.df.columns.get_loc("high")] = 115.5
    stored.df.iloc[-1, stored.df.columns.get_loc("low")] = 95.25
    q_hl = broker.get_quote(aapl)
    assert q_hl is not None and float(q_hl.raw_data["high"]) == 115.5 and float(q_hl.raw_data["low"]) == 95.25

    stored.df.iloc[-1, stored.df.columns.get_loc("volume")] = 5555.0
    q2 = broker.get_quote(aapl)
    assert q2 is not None and float(q2.volume) == 5555.0, f"Stale quote after volume update: {q2.volume}"

    # Companion store in-place `open` mutation MUST also invalidate cached quote!
    comp_df = df.copy()
    comp_data = Data(asset=aapl, df=comp_df, timestep="minute")
    comp_data.repair_times_and_fill(idx)
    comp_ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: comp_data},
        show_progress_bar=False,
    )

    # Attach at class level so instance-dict bypass does not mask companion-store invalidation
    class _RoutedLikeDS(PandasDataBacktesting):
        def get_quote(self, asset_arg, quote_arg=None, exchange_arg=None):
            return self._routed_companion.get_quote(asset_arg, quote_arg, exchange_arg)

    rds = _RoutedLikeDS(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: Data(asset=aapl, df=df.copy(), timestep="minute")},
        show_progress_bar=False,
    )
    rds._routed_companion = comp_ds
    rbroker = BacktestingBroker(data_source=rds)
    rbroker._update_datetime(idx[2].to_pydatetime())
    comp_ds._datetime = idx[2].to_pydatetime()
    comp_stored = comp_ds._data_store[comp_ds.find_asset_in_data_store(aapl)]
    rq0 = rbroker.get_quote(aapl)
    assert rq0 is not None and float(rq0.price) == 100.25
    comp_stored.df.iloc[2, comp_stored.df.columns.get_loc("open")] = 114.75
    rq1 = rbroker.get_quote(aapl)
    assert rq1 is not None and float(rq1.price) == 114.75, (
        f"Stale quote after companion store in-place open update: {rq1.price}"
    )


def test_codex_r5_p1_2_unpriced_stock_and_future_valuation_never_raises_unbound_local():
    """Round 5 P1 #2: Valuing unpriced stocks or futures via carried `_last_known_prices` marks
    (with zero option positions held) must NEVER raise `UnboundLocalError` on session timestamp."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Position

    idx = pd.date_range("2025-05-05 09:30", periods=5, freq="1min", tz="America/New_York")
    dummy_df = pd.DataFrame(
        {"open": [10.0] * 5, "high": [10.0] * 5, "low": [10.0] * 5, "close": [10.0] * 5, "volume": [100.0] * 5},
        index=idx,
    )
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)

    class _ValuationStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    for asset, carried_price, qty in (
        (Asset("UNPRICED_STK", asset_type=Asset.AssetType.STOCK), 150.0, 10),
        (Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5), 6000.0, 2),
    ):
        ds = PandasDataBacktesting(
            datetime_start=idx[0].to_pydatetime(),
            datetime_end=idx[-1].to_pydatetime(),
            pandas_data={spy: Data(asset=spy, df=dummy_df.copy(), timestep="minute")},
            show_progress_bar=False,
        )
        broker = BacktestingBroker(data_source=ds)
        broker._update_datetime(idx[2].to_pydatetime())
        strat = _ValuationStrat(broker=broker)
        strat.initialize()
        strat._set_cash_position(100_000.0)
        pos = Position(strat.name, asset, quantity=qty, avg_fill_price=carried_price)
        broker._filled_positions.append(pos)
        strat._last_known_prices = {asset: carried_price}
        strat._portfolio_value_cache_key = None

        val = strat._update_portfolio_value()
        assert val is not None and np.isfinite(val)
        assert idx[2].date() in strat._forward_fill_warning_cache


def test_codex_r5_p1_3_raw_and_resampled_bars_detach_values_index_and_columns():
    """Round 5 P1 #3: Both raw 1-minute AND resampled 5-minute `Bars` frames (including
    `Data._resample_minute_window` cached slices) must detach values, DatetimeIndex, AND
    column labels so zero memory or future timestamps are shared with backing/cached frames."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    idx = pd.date_range("2025-05-05 09:30", periods=100, freq="1min", tz="America/New_York")
    closes = np.linspace(100.0, 199.0, 100)
    closes[99] = 987654.25
    df = pd.DataFrame(
        {
            "open": closes.copy(),
            "high": closes + 1.0,
            "low": closes - 1.0,
            "close": closes.copy(),
            "volume": np.full(100, 1000.0),
        },
        index=idx,
    )
    data_obj = Data(asset=aapl, df=df.copy(), timestep="minute")
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=(idx[-1] + pd.Timedelta(minutes=2)).to_pydatetime(),
        pandas_data={aapl: data_obj},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[35].to_pydatetime())
    stored = ds._data_store[ds.find_asset_in_data_store(aapl)]

    # 1. Raw 1-minute Bars: values, index, AND columns detached from backing store
    raw_bars = ds.get_historical_prices(aapl, 5, timestep="minute")
    assert raw_bars is not None and len(raw_bars.df) == 5
    assert not np.shares_memory(raw_bars.df["close"].to_numpy(), stored.df["close"].to_numpy())
    assert not np.shares_memory(raw_bars.df.index.asi8, stored.df.index.asi8)
    assert not np.shares_memory(raw_bars.df.columns.to_numpy(), stored.df.columns.to_numpy())
    if "bar_timestamp" in raw_bars.df.columns and "bar_timestamp" in stored.df.columns:
        assert not np.shares_memory(
            raw_bars.df["bar_timestamp"].array._ndarray,
            stored.df["bar_timestamp"].array._ndarray,
        )

    # 2. Resampled 5-minute Bars (hits Data._resample_minute_window at data.py:2013):
    # values, index, AND columns detached from BOTH backing store AND _window_resample_cache!
    res_bars = ds.get_historical_prices(aapl, 3, timestep="5min")
    assert res_bars is not None and len(res_bars.df) == 3
    assert not np.shares_memory(res_bars.df["close"].to_numpy(), stored.df["close"].to_numpy())
    assert not np.shares_memory(res_bars.df.index.asi8, stored.df.index.asi8)
    assert not np.shares_memory(res_bars.df.columns.to_numpy(), stored.df.columns.to_numpy())

    resample_cache = getattr(stored, "_window_resample_cache", None)
    assert resample_cache is not None
    whole_df = resample_cache[2]
    clean_df = resample_cache[4]
    assert whole_df is not None and len(whole_df) > len(res_bars.df)
    assert not np.shares_memory(res_bars.df["close"].to_numpy(), whole_df["close"].to_numpy())
    assert not np.shares_memory(res_bars.df.index.asi8, whole_df.index.asi8)
    assert not np.shares_memory(res_bars.df.columns.to_numpy(), whole_df.columns.to_numpy())
    assert not np.shares_memory(res_bars.df.index.asi8, clean_df.index.asi8)
    assert not np.shares_memory(res_bars.df.columns.to_numpy(), clean_df.columns.to_numpy())
    idx_base = res_bars.df.index.asi8.base
    assert idx_base is None or len(idx_base) == len(res_bars.df), (
        f"Resampled index buffer exposes extra rows: {len(idx_base)} vs {len(res_bars.df)}"
    )

    # 3. Mid-bin window (`starts_inside_bin=True`) AND non-dividing resample (`7min` -> resample_ohlcv)
    broker._update_datetime(idx[37].to_pydatetime())
    mid_bars = ds.get_historical_prices(aapl, 3, timestep="5min")
    assert mid_bars is not None and len(mid_bars.df) == 3
    assert not np.shares_memory(mid_bars.df["close"].to_numpy(), whole_df["close"].to_numpy())
    assert not np.shares_memory(mid_bars.df.index.asi8, whole_df.index.asi8)
    assert not np.shares_memory(mid_bars.df.columns.to_numpy(), whole_df.columns.to_numpy())

    seven_bars = ds.get_historical_prices(aapl, 3, timestep="7min")
    assert seven_bars is not None and len(seven_bars.df) == 3
    assert not np.shares_memory(seven_bars.df["close"].to_numpy(), stored.df["close"].to_numpy())
    assert not np.shares_memory(seven_bars.df.index.asi8, stored.df.index.asi8)
    assert not np.shares_memory(seven_bars.df.columns.to_numpy(), stored.df.columns.to_numpy())
    seven_base = seven_bars.df.index.asi8.base
    assert seven_base is None or len(seven_base) == len(seven_bars.df)

    # 4. Sparse minute series with NaN gap (hits `clean.iloc[lo:hi]` branch in `_resample_minute_window`)
    df_gap = df.copy()
    df_gap.iloc[5:10, :] = np.nan
    data_gap = Data(asset=aapl, df=df_gap, timestep="minute")
    ds_gap = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: data_gap},
        show_progress_bar=False,
    )
    broker_gap = BacktestingBroker(data_source=ds_gap)
    broker_gap._update_datetime(idx[35].to_pydatetime())
    stored_gap = ds_gap._data_store[ds_gap.find_asset_in_data_store(aapl)]
    gap_bars = ds_gap.get_historical_prices(aapl, 4, timestep="5min")
    assert gap_bars is not None and len(gap_bars.df) >= 1
    gap_cache = getattr(stored_gap, "_window_resample_cache", None)
    assert gap_cache is not None
    assert not np.shares_memory(gap_bars.df.index.asi8, gap_cache[4].index.asi8)
    assert not np.shares_memory(gap_bars.df.columns.to_numpy(), gap_cache[4].columns.to_numpy())


# =============================================================================
# Codex Round 6 Regression Tests (1 P0 + 2 P1 — Red-First TDD)
# =============================================================================


def test_codex_r6_p0_1_tz_aware_timestamp_inplace_edits_invalidate_primary_and_companion_quotes():
    """Round 6 P0 #1: In-place DataFrame edits to timezone-aware `last_bid_time`, `last_ask_time`,
    `last_trade_time`, and `bar_timestamp` on primary OR companion feeds must synchronize datalines
    and invalidate `BacktestingBroker.get_quote()` immediately."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    idx = pd.date_range("2025-05-05 09:30", periods=5, freq="1min", tz="America/New_York")
    t0 = pd.Timestamp("2025-05-05 09:32:00", tz="America/New_York")
    t1 = pd.Timestamp("2025-05-05 09:32:05", tz="America/New_York")
    t2 = pd.Timestamp("2025-05-05 09:32:12", tz="America/New_York")
    t_bar_new = pd.Timestamp("2025-05-05 09:32:03", tz="America/New_York")
    df = pd.DataFrame(
        {
            "open": [100.25] * 5,
            "high": [101.0] * 5,
            "low": [99.5] * 5,
            "close": [100.5] * 5,
            "volume": [1000.0] * 5,
            "bid": [100.1] * 5,
            "ask": [100.3] * 5,
            "last_bid_time": [t0] * 5,
            "last_ask_time": [t0] * 5,
            "last_trade_time": [t0] * 5,
        },
        index=idx,
    )
    data_obj = Data(asset=aapl, df=df.copy(), timestep="minute")
    data_obj.repair_times_and_fill(idx)
    ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=(idx[-1] + pd.Timedelta(minutes=2)).to_pydatetime(),
        pandas_data={aapl: data_obj},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    broker._update_datetime(idx[2].to_pydatetime())
    stored = ds._data_store[ds.find_asset_in_data_store(aapl)]

    q0 = broker.get_quote(aapl)
    assert q0 is not None
    assert q0.bid_time == t0.to_pydatetime()
    assert q0.ask_time == t0.to_pydatetime()
    assert q0.raw_data.get("bar_timestamp") == idx[2].to_pydatetime()

    # In-place tz-aware DataFrame edits on primary store MUST update both datalines and quote cache!
    stored.df.iloc[2, stored.df.columns.get_loc("last_bid_time")] = t1
    q1 = broker.get_quote(aapl)
    assert q1 is not None and q1.bid_time == t1.to_pydatetime(), f"Stale primary bid_time: {q1.bid_time}"

    stored.df.iloc[2, stored.df.columns.get_loc("last_ask_time")] = t2
    q2 = broker.get_quote(aapl)
    assert q2 is not None and q2.ask_time == t2.to_pydatetime(), f"Stale primary ask_time: {q2.ask_time}"

    stored.df.iloc[2, stored.df.columns.get_loc("bar_timestamp")] = t_bar_new
    q3 = broker.get_quote(aapl)
    assert q3 is not None and q3.raw_data.get("bar_timestamp") == t_bar_new.to_pydatetime(), (
        f"Stale primary bar_timestamp: {q3.raw_data.get('bar_timestamp')}"
    )

    stored.df.iloc[2, stored.df.columns.get_loc("last_bid_time")] = pd.NaT
    q_nat = broker.get_quote(aapl)
    assert q_nat is not None and q_nat.bid_time is None, f"Expected None after NaT edit, got {q_nat.bid_time}"

    # Companion store in-place tz-aware DataFrame edits MUST also invalidate cached quotes!
    comp_data = Data(asset=aapl, df=df.copy(), timestep="minute")
    comp_data.repair_times_and_fill(idx)
    comp_ds = PandasDataBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: comp_data},
        show_progress_bar=False,
    )

    class _RoutedTzDS(PandasDataBacktesting):
        def get_quote(self, asset_arg, quote_arg=None, exchange_arg=None):
            return self._routed_companion.get_quote(asset_arg, quote_arg, exchange_arg)

    rds = _RoutedTzDS(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: Data(asset=aapl, df=df.copy(), timestep="minute")},
        show_progress_bar=False,
    )
    rds._routed_companion = comp_ds
    rbroker = BacktestingBroker(data_source=rds)
    rbroker._update_datetime(idx[2].to_pydatetime())
    comp_ds._datetime = idx[2].to_pydatetime()
    comp_stored = comp_ds._data_store[comp_ds.find_asset_in_data_store(aapl)]

    rq0 = rbroker.get_quote(aapl)
    assert rq0 is not None and rq0.bid_time == t0.to_pydatetime()
    comp_stored.df.iloc[2, comp_stored.df.columns.get_loc("last_bid_time")] = t2
    rq1 = rbroker.get_quote(aapl)
    assert rq1 is not None and rq1.bid_time == t2.to_pydatetime(), (
        f"Stale companion bid_time after in-place df edit: {rq1.bid_time}"
    )


def test_codex_r6_p1_2_non_dataframe_quote_store_caches_per_bar_and_invalidates_on_replacement():
    """Round 6 P1 #2: Non-DataFrame stub/mock quote stores must hit the per-bar quote cache
    (1 source call for 2 identical reads on the same bar) and still invalidate on replacement."""
    import pytz

    from lumibot.backtesting import BacktestingBroker
    from lumibot.entities import Quote

    ny = pytz.timezone("America/New_York")

    class _StubSource:
        SOURCE = "IBKR"
        _timestep = "minute"

        def __init__(self):
            self._data_store = {}
            self._calls = 0

        def get_quote(self, asset, quote=None, exchange=None):
            self._calls += 1
            box = self._data_store.get((asset, quote, "day"))
            return Quote(asset=asset, price=box.val if box is not None else None)

    class _Box:
        def __init__(self, val):
            self.val = val

    src = _StubSource()
    broker = object.__new__(BacktestingBroker)
    broker.data_source = src
    broker._datetime = ny.localize(pd.Timestamp("2026-06-01 10:00").to_pydatetime())
    broker._suppress_synthetic_option_quote = False

    aapl = Asset("AAPL", "stock")
    usd = Asset("USD", "forex")
    src._data_store[(aapl, usd, "day")] = _Box(100.0)

    q1 = broker.get_quote(aapl, quote=usd)
    q2 = broker.get_quote(aapl, quote=usd)
    assert q1.price == 100.0 and q2.price == 100.0
    assert src._calls == 1, f"Expected 1 cached source call, got {src._calls}"

    src._data_store[(aapl, usd, "day")] = _Box(105.0)
    q3 = broker.get_quote(aapl, quote=usd)
    assert q3.price == 105.0 and src._calls == 2


def test_codex_r6_p1_3_empty_between_dates_and_cached_native_get_bars_detach_backing_arrays():
    """Round 6 P1 #3: Empty `_get_frame_between_dates` slices must NEVER expose backing future
    rows via `.base` or share columns/index memory, and cached native `Data.get_bars()` hits
    must return detached copies isolated from both backing arrays and prior caller mutations."""
    from lumibot.entities import Data

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    idx = pd.date_range("2025-05-05 09:30", periods=100, freq="1min", tz="America/New_York")
    closes = np.linspace(100.0, 199.0, 100)
    closes[99] = 987654.25
    df = pd.DataFrame(
        {
            "open": closes.copy(),
            "high": closes + 1.0,
            "low": closes - 1.0,
            "close": closes.copy(),
            "volume": np.full(100, 1000.0),
        },
        index=idx,
    )
    d = Data(asset=aapl, df=df.copy(), timestep="minute")
    d.repair_times_and_fill(idx)

    # 1. Empty slice from _get_frame_between_dates / get_bars_between_dates (data.py:1961)
    for empty in (
        d._get_frame_between_dates(start_date=idx[10], end_date=idx[5]),
        d.get_bars_between_dates(timestep="minute", start_date=idx[10], end_date=idx[5]),
    ):
        assert len(empty) == 0
        for col in ("open", "high", "low", "close", "volume"):
            arr = empty[col].to_numpy()
            assert not np.shares_memory(arr, d.df[col].to_numpy())
            assert arr.base is None or arr.base.size == 0, (
                f"Empty slice column {col}.base leaks {arr.base.shape} backing rows!"
            )
        idx_base = empty.index.asi8.base
        assert idx_base is None or idx_base.size == 0, (
            f"Empty slice index.asi8.base leaks {idx_base.shape} backing timestamps!"
        )
        assert not np.shares_memory(empty.columns.to_numpy(), d.df.columns.to_numpy())

    # 2. Cached native_1 & native_multi_minute get_bars returns (data.py:2250 & 2140)
    b1 = d.get_bars(idx[15], length=5, timestep="minute")
    b2 = d.get_bars(idx[15], length=5, timestep="minute")
    assert b1 is not None and b2 is not None
    pd.testing.assert_frame_equal(b1, b2)
    assert b1 is not b2
    assert not np.shares_memory(b1["close"].to_numpy(), b2["close"].to_numpy())
    assert not np.shares_memory(b1.index.asi8, b2.index.asi8)
    assert not np.shares_memory(b1.columns.to_numpy(), b2.columns.to_numpy())
    orig_c0 = float(b1["close"].iloc[0])
    b1.iloc[0, b1.columns.get_loc("close")] = -999.0
    b3 = d.get_bars(idx[15], length=5, timestep="minute")
    assert float(b2["close"].iloc[0]) == orig_c0
    assert float(b3["close"].iloc[0]) == orig_c0

    # Native multi-minute (15min) cache hit must also be detached
    idx15 = pd.date_range("2025-05-05 09:30", periods=30, freq="15min", tz="America/New_York")
    df15 = df.iloc[:30].copy()
    df15.index = idx15
    d15 = Data(asset=aapl, df=df15, timestep="minute")
    d15._native_timestep_quantity = 15
    d15._native_timestep_unit = "minute"
    d15.repair_times_and_fill(idx15)
    m1 = d15.get_bars(idx15[10], length=4, timestep="15minute")
    m2 = d15.get_bars(idx15[10], length=4, timestep="15minute")
    assert m1 is not None and m2 is not None
    pd.testing.assert_frame_equal(m1, m2)
    assert m1 is not m2
    assert not np.shares_memory(m1["close"].to_numpy(), m2["close"].to_numpy())
    assert not np.shares_memory(m1.index.asi8, m2.index.asi8)
    assert not np.shares_memory(m1.columns.to_numpy(), m2.columns.to_numpy())


# =============================================================================
# Codex Round 7 Regression Tests (Multi-Key Quote Cache, IBKR 4-Tuple Reload,
# Selective Column Resync, Strict Freshness Ordering, Forming-Bar Masking,
# and Live Zero-Copy History View under copy_on_write=False)
# =============================================================================


def _make_r7_fixture(freq=1, n=100, source=PandasDataBacktesting, quote=True, asset=None):
    from types import SimpleNamespace

    from lumibot.indicators.indicators import Indicators

    aapl = asset if asset is not None else Asset("AAPL")
    usd = Asset("USD", "forex")
    idx = pd.date_range("2025-05-05 09:30", periods=n, freq=f"{freq}min", tz="America/New_York")
    vals = np.arange(len(idx), dtype=float) + 100.0
    df = pd.DataFrame(
        {"open": vals, "high": vals + 1, "low": vals - 2, "close": vals + 0.5, "volume": vals * 3},
        index=idx,
    )
    if quote:
        df["bid"] = vals - 0.1
        df["ask"] = vals + 0.1
        for c, z in zip(
            ("last_bid_time", "last_ask_time", "last_trade_time"),
            ("Asia/Tokyo", "UTC", "Europe/Berlin"),
        ):
            df[c] = idx.tz_convert(z)
    d = Data(aapl, df.copy(), timestep="minute")
    d._native_timestep_quantity = freq
    d._native_timestep_unit = "minute"
    d.repair_times_and_fill(idx)
    ds = source(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={aapl: d},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    now = idx[65].to_pydatetime()
    broker._update_datetime(now)
    stored = ds._data_store[ds.find_asset_in_data_store(aapl)]
    strat_ns = SimpleNamespace(is_backtesting=True, broker=broker, quote_asset=usd, get_datetime=lambda: now)
    return idx, stored, ds, broker, now, Indicators(strat_ns)


def test_codex_r7_p0_1_multi_key_quote_cache_and_stub_keys():
    """Round 7 P0 #1: Quote cache must validate ALL matching store keys (2/3/4-tuple + stubs),
    never stopping at the first match when a subclass reads a more specific key."""
    from types import SimpleNamespace

    from lumibot.entities import Quote

    aapl = Asset("AAPL")
    usd = Asset("USD", "forex")

    class _MixedSource(PandasDataBacktesting):
        def get_quote(self, asset, quote=None, exchange=None):
            row = self._data_store[asset, quote, "minute"].get_quote(self.get_datetime())
            return Quote(
                asset=asset,
                bid=row["bid"],
                ask=row["ask"],
                price=row["close"],
                raw_data=row,
                timestamp=self.get_datetime(),
            )

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    def _updated(data_obj, idx, asset, ask):
        df2 = data_obj.df.copy()
        df2.at[idx[65], "ask"] = ask
        df2.at[idx[66], "ask"] = 166.75
        new_d = Data(asset, df2, timestep="minute")
        new_d.repair_times_and_fill(idx)
        return new_d

    idx, d, ds, broker, _now, _ = _make_r7_fixture(source=_MixedSource)
    st = _Strat(broker=broker)
    st.initialize()
    st._set_cash_position(100_000.0)
    ds._data_store[aapl, usd, "minute"] = _updated(d, idx, aapl, 165.25)
    assert broker.get_quote(aapl, usd).ask == 165.25
    ds._data_store[aapl, usd, "minute"] = _updated(d, idx, aapl, 165.75)
    assert ds.get_quote(aapl, usd).ask == 165.75
    order = Order(strategy=st.name, asset=aapl, quote=usd, quantity=1, side="buy", order_type="market")
    broker._new_orders.append(order)
    broker.process_pending_orders(st)
    assert order.is_filled() and float(order.avg_fill_price) == 165.75

    # Mixed stub keys holding both minute and day non-DataFrame entries
    class _Stub:
        SOURCE = "IBKR"
        _timestep = "minute"

        def __init__(self):
            self._data_store = {}
            self.calls = 0

        def get_quote(self, asset, quote=None, exchange=None):
            self.calls += 1
            return Quote(asset, price=self._data_store[asset, quote, "day"].val)

    s = _Stub()
    b_stub = object.__new__(BacktestingBroker)
    b_stub.data_source = s
    b_stub._datetime = pd.Timestamp("2025-05-05 10:35", tz="America/New_York").to_pydatetime()
    b_stub._suppress_synthetic_option_quote = False
    s._data_store[aapl, usd, "minute"] = SimpleNamespace(val=99.0)
    s._data_store[aapl, usd, "day"] = SimpleNamespace(val=100.0)
    assert b_stub.get_quote(aapl, usd).price == b_stub.get_quote(aapl, usd).price == 100.0
    assert s.calls == 1
    s._data_store[aapl, usd, "day"] = SimpleNamespace(val=105.0)
    assert b_stub.get_quote(aapl, usd).price == 105.0
    assert s.calls == 2


def test_codex_r7_p0_2_ibkr_4tuple_mes_fill_after_reload():
    """Round 7 P0 #2: Replacing a 4-tuple IBKR `_data_store` key must invalidate both
    `BacktestingBroker.get_quote()` and `_fast_ibkr_bid_ask()` on the same bar and next bar."""
    from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    for advance in (False, True):
        idx, d, _, _, now, _ = _make_r7_fixture(asset=mes)
        ib = InteractiveBrokersRESTBacktesting(
            datetime_start=idx[0].to_pydatetime(),
            datetime_end=idx[-1].to_pydatetime(),
            pandas_data={},
            show_progress_bar=False,
        )
        broker = BacktestingBroker(data_source=ib)
        broker._update_datetime(now)
        k = ib._build_dataset_keys(mes, usd, "minute", None)[0]
        ib._data_store[k] = d
        ib._fully_loaded_series.add(k)
        st = _Strat(broker=broker)
        st.initialize()
        st._set_cash_position(100_000.0)

        d.df.at[idx[65], "ask"] = 165.25
        o1 = Order(strategy=st.name, asset=mes, quote=usd, quantity=1, side="buy", order_type="market")
        broker._new_orders.append(o1)
        broker.process_pending_orders(st)
        assert o1.is_filled() and float(o1.avg_fill_price) == 165.25
        assert broker.get_quote(mes, usd).ask == 165.25

        df2 = d.df.copy()
        df2.at[idx[65], "ask"] = 165.50
        df2.at[idx[66], "ask"] = 166.75
        new_d = Data(mes, df2, timestep="minute")
        new_d.repair_times_and_fill(idx)
        ib._data_store[k] = new_d
        if advance:
            broker._update_datetime(idx[66].to_pydatetime())
        expected = 166.75 if advance else 165.50
        assert ib.get_quote(mes, usd).ask == expected
        assert broker.get_quote(mes, usd).ask == expected
        o2 = Order(strategy=st.name, asset=mes, quote=usd, quantity=1, side="buy", order_type="market")
        broker._new_orders.append(o2)
        broker.process_pending_orders(st)
        assert o2.is_filled() and float(o2.avg_fill_price) == expected


def test_codex_r7_p1_3_unrelated_column_replacement_preserves_direct_dataline_override():
    """Round 7 P1 #3: Replacing an unrelated column (`d.df['ask'] = ...`) must selectively rebuild
    only changed columns and preserve direct `datalines['last_bid_time']` overrides."""
    idx, d, _ds, _b, now, _ = _make_r7_fixture()
    override = idx[65].tz_convert("Asia/Tokyo") - pd.Timedelta(seconds=7)
    d.datalines["last_bid_time"].dataline[65] = override
    assert d.get_quote(now)["last_bid_time"] == override
    d.df["ask"] = d.df["ask"] + 0.1
    assert d.get_quote(now)["last_bid_time"] == override


def test_codex_r7_p1_4_strict_freshness_syncs_before_stale_check():
    """Round 7 P1 #4: `strict_end_check` must synchronize tz-aware `bar_timestamp` edits BEFORE
    evaluating staleness on `get_quote`, `get_price_snapshot`, and `get_last_price`."""
    for func in ("get_quote", "get_price_snapshot", "get_last_price"):
        idx, d, _ds, _b, now, _ = _make_r7_fixture()
        d.strict_end_check = True
        states = []
        for pos in (65, 45, 45, 65):
            d.df.at[idx[65], "bar_timestamp"] = idx[pos]
            try:
                getattr(d, func)(now)
                states.append("fresh")
            except ValueError as exc:
                assert "stale minute" in str(exc)
                states.append("stale")
        assert states == ["fresh", "stale", "stale", "fresh"], f"{func} states={states}"


def test_codex_r7_p0_5_forming_bar_hides_unfinished_high_low_close_and_volume():
    """Round 7 P0 #5: Forming intraday bar `get_quote()` and `get_price_snapshot()` must not
    expose unfinished bar high/low/close/volume values."""
    aapl = Asset("AAPL")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    results = []
    for spike in (0, 1000):
        idx, d, _ds, broker, now, ind = _make_r7_fixture(freq=5, quote=False)
        st = _Strat(broker=broker)
        st.initialize()
        st._set_cash_position(100_000.0)
        df = d.df.copy()
        df.loc[idx[65], ["high", "close", "volume"]] += spike
        df.loc[idx[65], "low"] -= spike / 10
        d.df = df
        d.repair_times_and_fill(idx)
        q = st.get_quote(aapl)
        bars = st.get_historical_prices(aapl, 10, timestep="5min")
        assert bars.df.index[-1] == idx[64] and bars.df.close.iloc[-1] == 164.5
        assert abs(float(ind.ema(aapl, length=10, timestep="5min")) - 160.0) < 1e-6
        assert q.price == 165.0
        results.append((q.raw_data["high"], q.raw_data["low"], q.volume, d.get_price_snapshot(now)["close"]))
    assert results[0] == results[1]


def test_codex_r7_p1_6_native_history_and_indicator_agree_after_cell_edit_cow_false():
    """Round 7 P1 #6: With `mode.copy_on_write=False`, in-place cell edits (`d.df.at[...]`)
    must reflect immediately in both native 1m/5m `get_historical_prices()` AND indicators."""
    aapl = Asset("AAPL")
    for freq in (1, 5):
        with pd.option_context("mode.copy_on_write", False):
            idx, d, ds, _b, _now, ind = _make_r7_fixture(freq=freq)
            ts = f"{freq}min"

            def _view():
                hist = ds.get_historical_prices(aapl, 10, timestep=ts).df
                return (float(hist.close.iloc[-1]), float(hist.close.mean()), float(ind.sma(aapl, length=10, timestep=ts)))

            assert _view() == (164.5, 160.0, 160.0)
            d.df.at[idx[64], "close"] = 564.5
            d.df.at[idx[64], "high"] = 565.0
            assert _view() == (564.5, 200.0, 200.0)


# =============================================================================
# Codex Round 8 Regression Tests (4 P0 + 3 P1 + Round 9 Pre-Defense Edge Cases)
# =============================================================================


def _make_r8_ib_fixture():
    from lumibot.backtesting import BacktestingBroker
    from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting

    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    usd = Asset("USD", "forex")
    idx, d, _, _, now, _ = _make_r7_fixture(asset=mes)
    ib = InteractiveBrokersRESTBacktesting(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ib)
    broker._update_datetime(now)
    k, leg = ib._build_dataset_keys(mes, usd, "minute", None)
    d.df.at[idx[65], "ask"] = 165.25
    d.df.at[idx[66], "ask"] = 166.25
    ib._data_store[k] = d
    ib._fully_loaded_series.add(k)

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    st = _Strat(broker=broker)
    st.initialize()
    st._set_cash_position(100_000.0)
    return mes, usd, idx, d, ib, broker, k, leg, st


def test_codex_r8_p0_1_fixed_frequency_two_row_index_respects_cadence():
    """Round 8 P0 #1: Two-row DataFrames with explicit pandas fixed frequencies (4/45/90 min)
    must remain forming at +2 min without regressing irregular 2-row sparse gaps."""
    from lumibot.entities import Data

    aapl = Asset("AAPL")
    for freq in (4, 5, 15, 45, 60, 90):
        for n in (2, 3):
            ix = pd.date_range("2025-05-05 09:30", periods=n, freq=f"{freq}min", tz="America/New_York")
            df = pd.DataFrame(
                dict(open=100.0, high=211.0, low=55.0, close=199.0, volume=1250.0, bid=199.0, ask=199.0),
                index=ix,
            )
            d = Data(aapl, df, timestep="minute")
            d.repair_times_and_fill(ix)
            assert d.df.index.freq == pd.Timedelta(minutes=freq)
            tm = (ix[0] + pd.Timedelta(minutes=2)).to_pydatetime()
            q = d.get_quote(tm)
            h = d.get_bars(tm, length=1, timestep="minute")
            s = d.get_price_snapshot(tm)
            assert (
                d.get_last_price(tm),
                q["close"],
                q["bid"],
                q["ask"],
                None if h is None or h.empty else h.close.iloc[-1],
                q["volume"],
                s["high"],
            ) == (100.0, 100.0, 100.0, 100.0, None, None, 100.0)


def test_codex_r8_p0_2_ibkr_mes_fast_fill_tracks_live_bid_ask_datalines():
    """Round 8 P0 #2: IBKR MES fast bid/ask fill cache must track live bid/ask Dataline
    objects across column replacement, frame replacement, repair, store replacement, cold
    first fill, and no-prior-read paths on both current and next bars."""
    from lumibot.entities import Data, Order

    def _buy(st, asset, usd):
        b = st.broker
        order = Order(strategy=st.name, asset=asset, quote=usd, quantity=1, side="buy", order_type="market")
        b._new_orders.append(order)
        b.process_pending_orders(st)
        assert order.is_filled()
        return float(order.avg_fill_price)

    for mode in ("column", "frame", "repair", "store", "cold", "no_read"):
        for step in (0, 1):
            mes, usd, idx, d, ib, broker, k, _leg, st = _make_r8_ib_fixture()
            if mode != "cold":
                assert _buy(st, mes, usd) == 165.25
            if mode == "frame":
                d.df = d.df.copy()
            if mode == "store":
                df2 = d.df.copy()
                df2.at[idx[65], "ask"] = 165.75
                df2.at[idx[66], "ask"] = 166.75
                new_d = Data(mes, df2, timestep="minute")
                new_d.repair_times_and_fill(idx)
                ib._data_store[k] = new_d
            else:
                d.df["ask"] = d.df["ask"] + 0.50
                if mode == "repair":
                    d.repair_times_and_fill(idx)
            if step:
                broker._update_datetime(idx[66].to_pydatetime())
            expected = 165.75 + step
            if mode not in ("cold", "no_read"):
                assert ib.get_quote(mes, usd).ask == expected
                assert broker.get_quote(mes, usd).ask == expected
            got = _buy(st, mes, usd)
            assert (got, ib.get_quote(mes, usd).ask) == (expected, expected), (mode, step, got, expected)


def test_codex_r8_p0_3_unobserved_open_cannot_fill_or_leak_forming_close():
    """Round 8 P0 #3: Missing `open` on a forming intraday bar (both repaired from future `close`
    and raw-reloaded as NaN) must NEVER leak future `close` into last price, quote, snapshot,
    or market order fills."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order

    aapl = Asset("AAPL")
    usd = Asset("USD", "forex")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    for freq in (1, 5):
        fills = []
        reads = []
        for spike in (0.0, 1000.0):
            ix = pd.date_range("2025-05-05 09:30", periods=100, freq=f"{freq}min", tz="America/New_York")
            df = pd.DataFrame(
                dict(open=165.0, high=166.0, low=164.0, close=165.5, volume=1200.0),
                index=ix,
            )
            df.at[ix[65], "open"] = np.nan
            df.at[ix[65], "close"] += spike
            df.at[ix[65], "high"] += spike
            d = Data(aapl, df, timestep="minute")
            d._native_timestep_quantity = freq
            d._native_timestep_unit = "minute"
            ds = PandasDataBacktesting(
                datetime_start=ix[0].to_pydatetime(),
                datetime_end=ix[-1].to_pydatetime(),
                pandas_data={aapl: d},
                show_progress_bar=False,
            )
            b = BacktestingBroker(data_source=ds)
            now = ix[65].to_pydatetime()
            b._update_datetime(now)
            st = _Strat(broker=b)
            st.initialize()
            st._set_cash_position(100_000.0)
            stored = ds._data_store[ds.find_asset_in_data_store(aapl)]
            q = stored.get_quote(now)
            snap = stored.get_price_snapshot(now)
            reads.append((stored.get_last_price(now), q["open"], q["close"], q["high"], q["volume"], snap["close"]))

            order = Order(strategy=st.name, asset=aapl, quote=usd, quantity=1, side="buy", order_type="market")
            b._new_orders.append(order)
            b.process_pending_orders(st)
            fills.append(float(order.avg_fill_price) if order.is_filled() else None)

            # Raw reload with NaN open (without calling repair_times_and_fill) must also mask forming bar.
            df_raw = stored.df.copy()
            df_raw.at[ix[65], "open"] = np.nan
            stored.df = df_raw
            q_raw = stored.get_quote(now)
            snap_raw = stored.get_price_snapshot(now)
            assert q_raw["close"] is None and q_raw["high"] is None and q_raw["volume"] is None
            assert snap_raw["close"] is None and snap_raw["high"] is None

        assert fills[0] == fills[1] and fills[0] is None, fills
        assert reads[0] == reads[1] == (None, None, None, None, None, None), reads


def test_codex_r8_p0_4_nullable_float64_and_int64_in_place_edits_sync():
    """Round 8 P0 #4: Nullable pandas extension dtypes (`Float64`, `Int64`) mutated in-place
    must sync into datalines, quotes, snapshots, and order fills under CoW False and True,
    including NA-safe forming-bar quote comparisons at rows holding `pd.NA`."""
    from lumibot.entities import Order

    aapl = Asset("AAPL")
    usd = Asset("USD", "forex")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    for cow in (False, True):
        for source in ("pandas", "ib"):
            with pd.option_context("mode.copy_on_write", cow):
                if source == "ib":
                    asset, usd, ix, d, ds, b, _k, _leg, st = _make_r8_ib_fixture()
                else:
                    asset = aapl
                    ix, d, ds, b, _now, _ = _make_r7_fixture()
                    st = _Strat(broker=b)
                    st.initialize()
                    st._set_cash_position(100_000.0)
                d.df["ask"] = pd.array(np.arange(100) + 100.25, dtype="Float64")
                d.df["bid_size"] = pd.array(np.arange(100) + 10, dtype="Int64")
                d.df.at[ix[0], "ask"] = pd.NA
                d.df.at[ix[0], "bid_size"] = pd.NA
                d.repair_times_and_fill(ix)

                # Reading forming row with pd.NA must not raise TypeError.
                q0 = d.get_quote(ix[0].to_pydatetime())
                s0 = d.get_price_snapshot(ix[0].to_pydatetime())
                assert pd.isna(q0["ask"]) and pd.isna(s0["ask"])

                assert b.get_quote(asset, usd).ask == 165.25
                assert b.get_quote(asset, usd).bid_size == 75
                d.df.at[ix[65], "ask"] = 165.75
                d.df.at[ix[65], "bid_size"] = 999
                order = Order(strategy=st.name, asset=asset, quote=usd, quantity=1, side="buy", order_type="market")
                b._new_orders.append(order)
                b.process_pending_orders(st)
                assert order.is_filled()
                assert (
                    d.df.at[ix[65], "ask"],
                    ds.get_quote(asset, usd).ask,
                    b.get_quote(asset, usd).ask,
                    float(order.avg_fill_price),
                    b.get_quote(asset, usd).bid_size,
                ) == (165.75, 165.75, 165.75, 165.75, 999)


def test_codex_r8_p1_5_broker_quote_cache_tuple_args_custom_keys_and_inplace_stubs():
    """Round 8 P1 #5: `BacktestingBroker.get_quote` must invalidate on `(asset, quote)` tuple
    calls, 4-tuple exchange keys without builders, default USD hour keys, 1-tuple keys,
    unrecognized custom-feed keys, and in-place stub attribute mutations."""
    from types import SimpleNamespace

    from lumibot.backtesting import BacktestingBroker
    from lumibot.entities import Data, Quote

    aapl = Asset("AAPL")
    usd = Asset("USD", "forex")

    for change in ("tick", "replace"):
        for form in ("pair", "single"):
            mes, usd, ix, d, ib, b, k, _leg, _st = _make_r8_ib_fixture()
            args = ((mes, usd),) if form == "pair" else (mes, usd)
            assert b.get_quote(*args).ask == 165.25
            if change == "tick":
                d.df.at[ix[65], "ask"] = 165.75
            else:
                df2 = d.df.copy()
                df2.at[ix[65], "ask"] = 165.75
                new_d = Data(mes, df2, timestep="minute")
                new_d.repair_times_and_fill(ix)
                ib._data_store[k] = new_d
            live = ib.get_quote(*args).ask
            assert live == 165.75 and b.get_quote(*args).ask == live

    key_map = {
        "four": (aapl, usd, "minute", "CME"),
        "hour": (aapl, usd, "hour"),
        "minute": (aapl, usd, "minute"),
        "stub": (aapl, usd, "day"),
        "simple": (aapl, usd),
        "single": (aapl,),
        "default_hour": (aapl, usd, "hour"),
        "builder": (aapl, usd, "minute", "CME"),
        "custom_str": "AAPL_CUSTOM",
    }
    for keytype, store_key in key_map.items():
        class _Feed:
            SOURCE = "IBKR"
            _timestep = "minute"
            exchange = "CME"

            def get_quote(self, asset, quote=None, exchange=None):
                return Quote(asset, price=self._data_store[self.key].val)

        if keytype == "builder":
            _Feed._build_dataset_keys = lambda self, asset, quote, t, e: ((asset, quote, t, e), (asset, quote, e))
        f = _Feed()
        f._data_store = {(aapl, usd, "day"): SimpleNamespace(val=50.0)}
        f.key = store_key
        f._data_store[store_key] = SimpleNamespace(val=100.0)
        b = object.__new__(BacktestingBroker)
        b.data_source = f
        b._datetime = pd.Timestamp("2025-05-05 10:35", tz="America/New_York").to_pydatetime()
        b._suppress_synthetic_option_quote = False
        q_arg = None if keytype == "default_hour" else usd
        assert b.get_quote(aapl, q_arg, "CME").price == 100.0
        if keytype == "stub":
            f._data_store[store_key].val = 105.0
        else:
            f._data_store[store_key] = SimpleNamespace(val=105.0)
        assert f.get_quote(aapl, q_arg, "CME").price == 105.0
        assert b.get_quote(aapl, q_arg, "CME").price == 105.0, keytype


def test_codex_r8_p1_6_native_history_reflects_in_place_edits_after_quote_sync():
    """Round 8 P1 #6: Replacing `ask` and calling `get_quote()` must not force stale cached
    native history slices when `close` is subsequently mutated in-place (CoW False and True)."""
    aapl = Asset("AAPL")
    for freq in (1, 5):
        for cow in (False, True):
            with pd.option_context("mode.copy_on_write", cow):
                ix, d, ds, _b, now, ind = _make_r7_fixture(freq=freq)
                ts = f"{freq}min"
                d.df["ask"] = d.df["ask"] + 0.25
                assert d.get_quote(now)["ask"] == 165.35
                first = ds.get_historical_prices(aapl, 10, timestep=ts).df
                assert first.close.iloc[-1] == 164.5
                d.df.at[ix[64], "close"] = 564.5
                d.df.at[ix[64], "high"] = 565.0
                second = ds.get_historical_prices(aapl, 10, timestep=ts).df
                assert (
                    first.close.iloc[-1],
                    second.close.iloc[-1],
                    second.close.mean(),
                    ind.sma(aapl, length=10, timestep=ts),
                ) == (164.5, 564.5, 200.0, 200.0)


def test_codex_r8_p1_7_newly_added_corporate_action_columns_visible_in_native_history():
    """Round 8 P1 #7: Adding `stock_splits` or `dividend` onto `d.df` after repair must make
    those columns visible immediately in native 1m and 5m history (with or without prior quote)."""
    aapl = Asset("AAPL")
    for freq in (1, 5):
        for call_quote in (True, False):
            ix, d, ds, _b, now, _ind = _make_r7_fixture(freq=freq)
            d.df["stock_splits"] = 0.0
            d.df.at[ix[64], "stock_splits"] = 2.0
            d.df["dividend"] = 0.0
            d.df.at[ix[64], "dividend"] = 0.75
            if call_quote:
                assert d.get_quote(now) is not None
            h = ds.get_historical_prices(aapl, 10, timestep=f"{freq}min").df
            assert "stock_splits" in h and h.stock_splits.iloc[-1] == 2.0
            assert "dividend" in h and h.dividend.iloc[-1] == 0.75


# =============================================================================
# Codex Round 9 Regression Tests (4 P0 + 3 P1)
# =============================================================================


def test_codex_r9_p0_1_fabricated_open_provenance_survives_refreshes_by_timestamp():
    """Round 9 P0 #1: Timestamp-keyed fabricated-open provenance must survive frame copy,
    column copy, index copy, repeated repair, append+repair, and unrelated edits on both
    stock and IBKR synthetic-quote feeds (1m and 5m)."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
    from lumibot.entities import Data, Order

    aapl = Asset("AAPL")
    usd = Asset("USD", "forex")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    def _run_case(refresh, freq, spike, kind):
        asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5) if kind == "ib" else aapl
        ix = pd.date_range("2025-05-05 09:30", periods=100, freq=f"{freq}min", tz="America/New_York")
        df = pd.DataFrame(dict(open=165.0, high=1166.0, low=164.0, close=165.5, volume=1200.0), index=ix)
        df.at[ix[65], "open"] = np.nan
        df.at[ix[65], "close"] += spike
        if kind == "ib":
            df["bid"] = df["ask"] = df["close"]
        d = Data(asset, df, timestep="minute")
        d._native_timestep_quantity = freq
        d._native_timestep_unit = "minute"
        if kind == "ib":
            d.repair_times_and_fill(ix)
            ds = InteractiveBrokersRESTBacktesting(
                datetime_start=ix[0].to_pydatetime(),
                datetime_end=ix[-1].to_pydatetime(),
                pandas_data={},
                show_progress_bar=False,
            )
            k, _ = ds._build_dataset_keys(asset, usd, "minute", None)
            ds._data_store[k] = d
            ds._fully_loaded_series.add(k)
        else:
            ds = PandasDataBacktesting(
                datetime_start=ix[0].to_pydatetime(),
                datetime_end=ix[-1].to_pydatetime(),
                pandas_data={asset: d},
                show_progress_bar=False,
            )
        b = BacktestingBroker(data_source=ds)
        now = ix[65].to_pydatetime()
        b._update_datetime(now)
        st = _Strat(broker=b)
        st.initialize()
        st._set_cash_position(100_000.0)
        if kind != "ib":
            d = ds._data_store[ds.find_asset_in_data_store(asset)]
        before = d.get_last_price(now)
        if refresh == "frame":
            d.df = d.df.copy()
        elif refresh == "column":
            d.df["open"] = d.df["open"].copy()
        elif refresh == "index":
            d.df.index = d.df.index.copy()
        elif refresh == "repaired":
            d.repair_times_and_fill(ix)
        elif refresh == "append":
            extra = d.df.iloc[[-1]].rename(index={ix[-1]: ix[-1] + pd.Timedelta(minutes=freq)})
            d.df = pd.concat([d.df, extra])
            d.repair_times_and_fill(d.df.index)
        elif refresh == "unrelated":
            d.df.at[ix[0], "open"] = 173.0
        order = Order(strategy=st.name, asset=asset, quote=usd, quantity=1, side="buy", order_type="market")
        b._new_orders.append(order)
        b.process_pending_orders(st)
        fill = float(order.avg_fill_price) if order.is_filled() else None
        return (before, d.get_last_price(now), d.get_quote(now)["close"], d.get_price_snapshot(now)["open"], fill)

    with pd.option_context("mode.copy_on_write", True):
        for freq in (1, 5):
            for kind in ("stock", "ib"):
                for refresh in ("none", "frame", "column", "index", "repaired", "append", "unrelated"):
                    vals = [_run_case(refresh, freq, spike, kind) for spike in (0.0, 1000.0)]
                    assert vals[0] == vals[1] == (None, None, None, None, None), (freq, kind, refresh, vals)


def test_codex_r9_p0_2_option_synthetic_quote_and_recent_bars_memo_live_sync():
    """Round 9 P0 #2: Option synthetic quote trade fallback must respect fabricated-open
    provenance, and `_recent_real_bars_memo` must invalidate immediately on same-bar open edits."""
    from datetime import date

    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order

    opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 6, 20), strike=165, right="CALL")
    usd = Asset("USD", "forex")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    for freq in (1, 5):
        for mode in ("missing", "correction"):
            outs = []
            for spike in (2.0, 10.0):
                ix = pd.date_range("2025-05-05 09:30", periods=100, freq=f"{freq}min", tz="America/New_York")
                df = pd.DataFrame(dict(open=1.5, high=11.0, low=1.0, close=1.5, volume=1200.0), index=ix)
                df.at[ix[65], "open"] = np.nan if mode == "missing" else 1.5
                df.at[ix[65], "close"] = spike
                d = Data(opt, df, timestep="minute")
                d._native_timestep_quantity = freq
                d._native_timestep_unit = "minute"
                ds = PandasDataBacktesting(
                    datetime_start=ix[0].to_pydatetime(),
                    datetime_end=ix[-1].to_pydatetime(),
                    pandas_data={opt: d},
                    show_progress_bar=False,
                )
                b = BacktestingBroker(data_source=ds)
                now = ix[65].to_pydatetime()
                b._update_datetime(now)
                st = _Strat(broker=b)
                st.initialize()
                st._set_cash_position(100_000.0)
                stored = ds._data_store[ds.find_asset_in_data_store(opt)]
                live0 = stored.get_last_price(now)
                q0 = st.get_quote(opt, usd)
                if mode == "correction":
                    stored.df.at[ix[65], "open"] = spike
                raw = stored.get_last_price(now)
                q1 = st.get_quote(opt, usd)
                order = Order(strategy=st.name, asset=opt, quote=usd, quantity=1, side="buy", order_type="market")
                b._new_orders.append(order)
                b.process_pending_orders(st)
                filled = float(order.avg_fill_price) if order.is_filled() else None
                outs.append((live0, q0.price, raw, q1.price, filled))
            if mode == "missing":
                assert outs[0] == outs[1], (freq, outs)
            else:
                assert all(y[3] == y[2] and y[4] == y[2] for y in outs), (freq, outs)


def test_codex_r9_p0_3_custom_pandas_subclass_5min_store_key_invalidates_broker_quote_cache():
    """Round 9 P0 #3: Custom `PandasDataBacktesting` subclass serving `(asset, quote, '5min')`
    alongside a default store entry must invalidate cached broker quotes and fills on replacement."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order, Quote

    aapl = Asset("AAPL")
    usd = Asset("USD", "forex")

    class _FiveMinFeed(PandasDataBacktesting):
        def get_quote(self, asset, quote=None, exchange=None):
            row = self._data_store[asset, quote, "5min"].get_quote(self.get_datetime())
            return Quote(
                asset=asset,
                bid=row["bid"],
                ask=row["ask"],
                price=row["close"],
                raw_data=row,
                timestamp=self.get_datetime(),
            )

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    ix, d, _ds0, _b0, now, _ = _make_r7_fixture()
    ds = _FiveMinFeed(
        datetime_start=ix[0].to_pydatetime(),
        datetime_end=ix[-1].to_pydatetime(),
        pandas_data={aapl: d},
        show_progress_bar=False,
    )
    b = BacktestingBroker(data_source=ds)
    b._update_datetime(now)
    st = _Strat(broker=b)
    st.initialize()
    st._set_cash_position(100_000.0)

    def _updated(ask_val):
        df2 = d.df.copy()
        df2.at[ix[65], "ask"] = ask_val
        nd = Data(aapl, df2, timestep="minute")
        nd.repair_times_and_fill(ix)
        return nd

    ds._data_store[aapl, usd, "5min"] = _updated(165.25)
    assert b.get_quote(aapl, usd).ask == 165.25
    ds._data_store[aapl, usd, "5min"] = _updated(165.75)
    order = Order(strategy=st.name, asset=aapl, quote=usd, quantity=1, side="buy", order_type="market")
    b._new_orders.append(order)
    b.process_pending_orders(st)
    assert order.is_filled()
    assert (ds.get_quote(aapl, usd).ask, b.get_quote(aapl, usd).ask, float(order.avg_fill_price)) == (165.75,) * 3


def test_codex_r9_p0_4_subcent_ibkr_futures_fast_fill_preserves_full_precision():
    """Round 9 P0 #4: `_fast_get_bid_ask_for_fill` must preserve full sub-cent precision
    matching `Data.get_quote()` (e.g. M6E 1.0841 / 1.0842) instead of rounding to 2 decimals."""
    from lumibot.backtesting import BacktestingBroker
    from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
    from lumibot.entities import Order

    m6e = Asset("M6E", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=12500)
    usd = Asset("USD", "forex")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    for side, expected in (("buy", 1.0842), ("sell", 1.0841)):
        ix, d, _, _, now, _ = _make_r7_fixture(asset=m6e)
        ib = InteractiveBrokersRESTBacktesting(
            datetime_start=ix[0].to_pydatetime(),
            datetime_end=ix[-1].to_pydatetime(),
            pandas_data={},
            show_progress_bar=False,
        )
        b = BacktestingBroker(data_source=ib)
        b._update_datetime(now)
        k, _ = ib._build_dataset_keys(m6e, usd, "minute", None)
        d.df.loc[ix[65], ["open", "high", "low", "close", "bid", "ask"]] = [
            1.0841,
            1.0846,
            1.0837,
            1.0843,
            1.0841,
            1.0842,
        ]
        ib._data_store[k] = d
        ib._fully_loaded_series.add(k)
        st = _Strat(broker=b)
        st.initialize()
        st._set_cash_position(100_000.0)
        assert b._fast_get_bid_ask_for_fill(m6e, usd) == (1.0841, 1.0842)
        order = Order(strategy=st.name, asset=m6e, quote=usd, quantity=1, side=side, order_type="market")
        b._new_orders.append(order)
        b.process_pending_orders(st)
        assert order.is_filled() and float(order.avg_fill_price) == expected


def test_codex_r9_p1_5_repeated_two_column_insertions_never_collide_on_reused_columns_id():
    """Round 9 P1 #5: Holding strong `df.columns` references instead of raw `id(df.columns)`
    eliminates intermittent corporate-action disappearance when Python reuses freed Index IDs."""
    from lumibot.entities import Data

    aapl = Asset("AAPL")
    for freq in (1, 5):
        ix = pd.date_range("2025-05-05 09:30", periods=100, freq=f"{freq}min", tz="America/New_York")
        now = ix[65].to_pydatetime()
        vals = np.arange(100, dtype=float) + 100.0
        base_df = pd.DataFrame(
            dict(open=vals, high=vals + 1, low=vals - 2, close=vals + 0.5, volume=vals * 3, bid=vals - 0.1, ask=vals + 0.1),
            index=ix,
        )
        for call_quote in (False, True):
            for _ in range(48):
                d = Data(aapl, base_df.copy(), timestep="minute")
                d._native_timestep_quantity = freq
                d._native_timestep_unit = "minute"
                d.repair_times_and_fill(ix)
                d.df["stock_splits"] = 0.0
                d.df.at[ix[64], "stock_splits"] = 2.0
                d.df["dividend"] = 0.0
                d.df.at[ix[64], "dividend"] = 0.75
                if call_quote:
                    d.get_quote(now)
                h = d.get_bars(now, length=10, timestep=f"{freq}min")
                assert "stock_splits" in h and "dividend" in h
                assert h.stock_splits.iloc[-1] == 2.0 and h.dividend.iloc[-1] == 0.75


def test_codex_r9_p1_6_derived_return_and_dividend_yield_stay_consistent_after_inplace_edits():
    """Round 9 P1 #6: Editing `close` or `dividend` in-place must recompute `return`,
    `price_change`, and `dividend_yield` on returned detached slices without mutating prior frames."""
    import pytest

    aapl = Asset("AAPL")
    for freq in (1, 5):
        for cow in (False, True):
            for kind in ("close", "dividend", "split"):
                with pd.option_context("mode.copy_on_write", cow):
                    ix, d, ds, _b, _now, _ind = _make_r7_fixture(freq=freq)
                    if kind in ("dividend", "split"):
                        d.df["dividend"] = 0.0
                        d.df["stock_splits"] = 0.0
                        d.repair_times_and_fill(ix)

                    before = ds.get_historical_prices(aapl, 10, timestep=f"{freq}min").df
                    orig = before.copy(deep=True)
                    if kind == "close":
                        d.df.at[ix[64], "close"] = 173.5
                        d.df.at[ix[64], "high"] = 174.0
                    elif kind == "dividend":
                        d.df.at[ix[64], "dividend"] = 1.0
                    else:
                        d.df.at[ix[64], "stock_splits"] = 2.0
                    frame = ds.get_historical_prices(aapl, 10, timestep=f"{freq}min").df
                    pd.testing.assert_frame_equal(before, orig)
                    assert frame.index[-1] == ix[64]
                    if kind == "split":
                        assert frame.iloc[-1].stock_splits == 2.0
                    if kind == "dividend":
                        assert frame.iloc[-1].dividend == 1.0
                        assert frame.dividend_yield.iloc[-1] == pytest.approx(1.0 / 164.5)
                    prev = frame.close.iloc[-2]
                    last = frame.close.iloc[-1]
                    expected = (last - prev) / prev + (1.0 / last if kind == "dividend" else 0.0)
                    assert frame["return"].iloc[-1] == pytest.approx(expected)


def test_codex_r9_p1_7_broker_quote_cache_returns_defensive_clones():
    """Round 9 P1 #7: Mutating a returned `Quote` (`.ask` or `.raw_data`) must NEVER poison
    the broker quote cache or alter subsequent quote reads or market fills."""
    from lumibot.entities import Order

    aapl = Asset("AAPL")
    usd = Asset("USD", "forex")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    for backend in ("ib", "pandas"):
        if backend == "ib":
            asset, usd, _ix, _d, ds, b, _k, _leg, st = _make_r8_ib_fixture()
        else:
            asset = aapl
            _ix, _d, ds, b, _now, _ = _make_r7_fixture()
            st = _Strat(broker=b)
            st.initialize()
            st._set_cash_position(100_000.0)
        q = b.get_quote(asset, usd)
        orig = q.ask
        q.ask = 888.0
        if isinstance(q.raw_data, dict):
            q.raw_data["ask"] = 888.0
        q2 = b.get_quote(asset, usd)
        assert q2.ask == orig
        q2.ask = 999.0
        order = Order(strategy=st.name, asset=asset, quote=usd, quantity=1, side="buy", order_type="market")
        b._new_orders.append(order)
        b.process_pending_orders(st)
        assert order.is_filled()
        assert (orig, ds.get_quote(asset, usd).ask, b.get_quote(asset, usd).ask, float(order.avg_fill_price)) == (
            orig,
        ) * 4


# =============================================================================
# Codex Round 10 Regression Tests (5 P0 + 1 P1)
# =============================================================================


def _make_r10_setup(
    freq=1,
    offset=0,
    *,
    stock_open=165.0,
    stock_close=165.0,
    option_open=np.nan,
    option_close=2.0,
    gap=0,
    mes_close=None,
    mes_missing=False,
    pre_repair=False,
    meta=True,
    native=False,
):
    from datetime import date

    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    stk = Asset("AAPL")
    opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 6, 20), strike=165, right="CALL")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    class _Demo(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    class _Native(PandasDataBacktesting):
        def load_data(self):
            self._data_store = self.pandas_data
            self._date_index = self.update_date_index()
            self._find_asset_in_data_store_cache.clear()
            self._data_store_revision = getattr(self, "_data_store_revision", 0) + 1
            self._timestep = "minute"
            return self.get_trading_days_pandas()

    ix = pd.date_range("2025-05-05 09:30", periods=76, freq=f"{freq}min", tz="America/New_York")
    series = [(stk, 165.0, 150.0, 185.0, stock_open, stock_close), (opt, 2.0, 0.2, 15.0, option_open, option_close)]
    if mes_close is not None:
        series = [(mes, 6000.0, 5950.0, 6050.0, np.nan if mes_missing else 6000.0, mes_close)]
    data = {}
    for asset, price, lo, hi, op, cl in series:
        df = pd.DataFrame(dict(open=price, high=hi, low=lo, close=price, volume=1200.0), index=ix)
        df.at[ix[65], "open"] = op
        df.at[ix[65], "close"] = cl
        if asset == opt and gap:
            df = df.drop(ix[66 - gap : 66])
        d = Data(asset, df, timestep="minute")
        if meta and freq > 1:
            d._native_timestep_quantity = freq
            d._native_timestep_unit = "minute"
        if pre_repair or native:
            d.repair_times_and_fill(d.df.index)
        data[asset] = d
    cls = _Native if native else PandasDataBacktesting
    ds = cls(
        datetime_start=ix[0].to_pydatetime(),
        datetime_end=ix[-1].to_pydatetime(),
        pandas_data=data,
        show_progress_bar=False,
    )
    b = BacktestingBroker(data_source=ds)
    now = (ix[65] + pd.Timedelta(minutes=offset)).to_pydatetime()
    b._update_datetime(now)
    st = _Demo(broker=b)
    st.initialize()
    st._set_cash_position(100_000.0)
    live = {asset: ds._data_store[ds.find_asset_in_data_store(asset)] for asset in data}
    return ix, live, b, st, now, usd, stk, opt, mes


def test_codex_r10_p0_1_padded_5m_mes_history_and_journey_never_leak_unfinished_close(tmp_path):
    """Round 10 P0 #1: Both padded and native 5m MES history at +0/+1/+4 minutes must hide
    the unfinished 2:55 PM candle close, and an end-to-end 1m-slept MES strategy reading 5m
    history at 2:56 PM must never trade on the future 3:00 PM close."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    for minute in (0, 1, 4):
        for native in (True, False):
            outs = []
            for close in (6000.0, 6020.0):
                _ix, _d, _b, st, _now, _usd, _stk, _opt, mes = _make_r10_setup(
                    5, minute, mes_close=close, native=native
                )
                h = st.get_historical_prices(mes, 3, timestep="5min").df
                outs.append((str(h.index[-1]), float(h.close.iloc[-1])))
            assert outs[0] == outs[1], (minute, native, outs)

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=76, freq="5min", tz="America/New_York")

    def _run_journey(close_val):
        df = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5950.0, close=6000.0, volume=1200.0), index=ix)
        df.at[ix[65], "close"] = close_val
        data = Data(mes, df, timestep="minute", quote=usd)
        data._native_timestep_quantity = 5
        data._native_timestep_unit = "minute"
        data.repair_times_and_fill(ix)
        rec = []

        class _RunMES(Strategy):
            def initialize(self):
                self.sleeptime = "1M"
                self.set_market("24/7")

            def on_trading_iteration(self):
                now = pd.Timestamp(self.get_datetime())
                if now != ix[65] + pd.Timedelta(minutes=1):
                    return
                h = self.get_historical_prices(mes, 3, timestep="5min", quote=usd).df
                amt = float(h.close.iloc[-1])
                rec.append(("read", now.isoformat(), str(h.index[-1]), amt))
                if amt > 6010:
                    self.submit_order(self.create_order(mes, 1, "buy", quote=usd))
                    rec.append(("submitted", now.isoformat()))

            def on_filled_order(self, position, order, price, quantity, multiplier):
                rec.append(("filled", self.get_datetime().isoformat(), float(price)))

        cwd = os.getcwd()
        run_dir = tmp_path / f"journey_{int(close_val)}"
        run_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chdir(run_dir)
            _RunMES.run_backtest(
                PandasDataBacktesting,
                ix[63].to_pydatetime(),
                ix[68].to_pydatetime(),
                pandas_data=[data],
                budget=1_000_000.0,
                benchmark_asset=None,
                risk_free_rate=0.0,
                analyze_backtest=False,
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                save_stats_file=False,
                show_progress_bar=False,
                quiet_logs=True,
            )
        finally:
            os.chdir(cwd)
        assert rec
        return rec

    left, right = _run_journey(6000.0), _run_journey(6020.0)
    assert left == right and len(left) == 1 and left[0][0] == "read", (left, right)


def test_codex_r10_p0_2_repeated_repair_propagates_fabricated_open_onto_padded_calendar():
    """Round 10 P0 #2: Pre-repairing a missing 5m open and then letting Pandas expand onto a
    1m calendar must propagate fabricated-open provenance onto padded rows (with or without meta)."""
    for pre_repair in (True, False):
        for meta in (True, False):
            outs = []
            for close in (6000.0, 6020.0):
                _ix, d, _b, st, now, usd, _stk, _opt, mes = _make_r10_setup(
                    5, 1, mes_close=close, mes_missing=True, pre_repair=pre_repair, meta=meta
                )
                outs.append(
                    (
                        d[mes].get_last_price(now),
                        st.get_quote(mes, usd).price,
                        d[mes].get_price_snapshot(now)["open"],
                    )
                )
            assert outs[0] == outs[1] == (None, None, None), (pre_repair, meta, outs)


def test_codex_r10_p0_3_missing_underlying_open_cannot_drive_option_quote_or_fill():
    """Round 10 P0 #3: Missing stock open must never let its future close drive synthetic
    option quotes or simulated option market fills."""
    from lumibot.entities import Order

    for freq in (1, 5):
        for gap in (0, 1):
            for missing in (True, False):
                outs = []
                for close in (165.0, 175.0):
                    _ix, _d, b, st, _now, usd, _stk, opt, _mes = _make_r10_setup(
                        freq, stock_open=np.nan if missing else 165.0, stock_close=close, gap=gap
                    )
                    q = st.get_quote(opt, usd)
                    order = Order(strategy=st.name, asset=opt, quote=usd, quantity=1, side="buy", order_type="market")
                    b._new_orders.append(order)
                    b.process_pending_orders(st)
                    fill = float(order.avg_fill_price) if order.is_filled() else None
                    outs.append((q.price, q.bid, q.ask, fill))
                assert outs[0] == outs[1], (freq, gap, missing, outs)


def test_codex_r10_p0_4_intraday_option_valuation_excludes_unfinished_forming_bars():
    """Round 10 P0 #4: Intraday option valuation on both native and calendar-padded 5m bars
    must exclude unfinished forming bars at +0/+1/+4 minutes."""
    from lumibot.entities import Position

    for minute in (0, 1, 4):
        for native in (True, False):
            outs = []
            for close in (2.0, 10.0):
                _ix, _d, b, st, _now, usd, _stk, opt, _mes = _make_r10_setup(
                    5, minute, option_open=2.1, option_close=close, native=native
                )
                b._filled_positions.append(Position(strategy=st.name, asset=opt, quantity=1))
                outs.append((st.get_quote(opt, usd).price, st._update_portfolio_value()))
            assert outs[0] == outs[1], (minute, native, outs)


def test_codex_r10_p0_5_and_p1_6_option_live_dependencies_and_uncached_synthetic_quotes():
    """Round 10 P0 #5 + P1 #6: Editing underlying open, prior option close, or older option
    close (after 2 absent rows) must produce identical option quotes and fills regardless of
    whether a prior quote read warmed `_recent_real_bars_memo` or broker caches (CoW False/True)."""
    from lumibot.entities import Order

    for field in ("underlying", "previous", "older"):
        for cow in (False, True):
            with pd.option_context("mode.copy_on_write", cow):
                outs = []
                for warm in (True, False):
                    ix, d, b, st, _now, usd, stk, opt, _mes = _make_r10_setup(gap=2 if field == "older" else 0)
                    if warm:
                        st.get_quote(opt, usd)
                    if field == "underlying":
                        d[stk].df.at[ix[65], "open"] = 175.0
                    else:
                        d[opt].df.at[ix[63 if field == "older" else 64], "close"] = 8.0
                    q = st.get_quote(opt, usd)
                    order = Order(strategy=st.name, asset=opt, quote=usd, quantity=1, side="buy", order_type="market")
                    b._new_orders.append(order)
                    b.process_pending_orders(st)
                    fill = float(order.avg_fill_price) if order.is_filled() else None
                    outs.append((q.price, q.bid, q.ask, fill))
                assert outs[0] == outs[1], (field, cow, outs)


def test_codex_r10_extra_deep_gap_option_live_dependencies():
    """Verify `_recent_bars_live_sig` invalidates on edits across deeper gaps (4, 5, 10 bars)
    under both Copy-on-Write modes."""
    from lumibot.entities import Order

    for gap in (4, 5, 10):
        for cow in (False, True):
            with pd.option_context("mode.copy_on_write", cow):
                outs = []
                for warm in (True, False):
                    ix, d, b, st, _now, usd, _stk, opt, _mes = _make_r10_setup(gap=gap)
                    if warm:
                        st.get_quote(opt, usd)
                    d[opt].df.at[ix[65 - gap], "close"] = 8.0
                    q = st.get_quote(opt, usd)
                    order = Order(strategy=st.name, asset=opt, quote=usd, quantity=1, side="buy", order_type="market")
                    b._new_orders.append(order)
                    b.process_pending_orders(st)
                    fill = float(order.avg_fill_price) if order.is_filled() else None
                    outs.append((q.price, q.bid, q.ask, fill))
                assert outs[0] == outs[1], (gap, cow, outs)


def test_codex_r10_extra_option_smile_excludes_unfinished_5m_neighbor_and_underlying_bars():
    """Volatility-smile option estimator must ignore still-forming 5m bars of neighbor strikes
    and underlying bars at +1 minute."""
    from datetime import date

    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data, Order

    usd = Asset("USD", "forex")
    stk = Asset("AAPL")
    opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 6, 20), strike=165, right="CALL")
    neighbors = [
        Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 6, 20), strike=k, right="CALL")
        for k in (162, 163, 164, 166, 167, 168)
    ]

    class _DemoSmile(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    ix5 = pd.date_range("2025-05-05 09:30", periods=76, freq="5min", tz="America/New_York")
    ix1 = pd.date_range("2025-05-05 09:30", periods=376, freq="1min", tz="America/New_York")

    for mutate in ("neighbor_close", "underlying_close"):
        outs = []
        vals = (2.0, 10.0) if mutate == "neighbor_close" else (165.0, 175.0)
        for val in vals:
            df_stk = pd.DataFrame(dict(open=165.0, high=185.0, low=150.0, close=165.0, volume=1200.0), index=ix1)
            if mutate == "underlying_close":
                df_stk.at[ix5[65], "close"] = val
            data_map = {stk: Data(stk, df_stk, timestep="minute")}
            for inst in [opt] + neighbors:
                base = 2.0 if inst == opt else max(2.0 + 0.5 * (165 - inst.strike), 0.5)
                df = pd.DataFrame(dict(open=base, high=15.0, low=0.2, close=base, volume=1200.0), index=ix5)
                if inst == opt:
                    df.at[ix5[65], "open"] = np.nan
                if mutate == "neighbor_close" and inst == neighbors[0]:
                    df.at[ix5[65], "close"] = val
                d = Data(inst, df, timestep="minute")
                d._native_timestep_quantity = 5
                d._native_timestep_unit = "minute"
                data_map[inst] = d
            ds = PandasDataBacktesting(
                datetime_start=ix5[0].to_pydatetime(),
                datetime_end=ix5[-1].to_pydatetime(),
                pandas_data=data_map,
                show_progress_bar=False,
            )
            b = BacktestingBroker(data_source=ds)
            b._update_datetime((ix5[65] + pd.Timedelta(minutes=1)).to_pydatetime())
            st = _DemoSmile(broker=b)
            st.initialize()
            st._set_cash_position(100_000.0)
            q = st.get_quote(opt, usd)
            order = Order(strategy=st.name, asset=opt, quote=usd, quantity=1, side="buy", order_type="market")
            b._new_orders.append(order)
            b.process_pending_orders(st)
            fill = float(order.avg_fill_price) if order.is_filled() else None
            outs.append((q.price, q.bid, q.ask, fill))
        assert outs[0] == outs[1], (mutate, outs)


def test_codex_r10_extra_option_valuation_iv_cache_invalidates_on_underlying_close_edit():
    """`option_marks_for_valuation` IV cache must invalidate when the underlying close at the
    option's reference bar changes in place (both CoW False and True)."""
    from lumibot.entities import Position

    for cow in (False, True):
        with pd.option_context("mode.copy_on_write", cow):
            outs = []
            for warm in (True, False):
                ix, d, b, st, now, usd, stk, opt, _mes = _make_r10_setup(
                    freq=5, offset=1, option_open=2.1, option_close=2.0
                )
                b._filled_positions.append(Position(strategy=st.name, asset=opt, quantity=1))
                if warm:
                    b.option_marks_for_valuation([opt], usd)
                d[stk].df.at[ix[64], "close"] = 172.0
                mark_now = b.option_marks_for_valuation([opt], usd).get(opt)
                b._update_datetime((pd.Timestamp(now) + pd.Timedelta(minutes=1)).to_pydatetime())
                pv_next = st._update_portfolio_value()
                outs.append((mark_now, pv_next))
            assert outs[0] == outs[1], (cow, outs)


def test_codex_r10_extra_get_bars_dict_and_padded_1m_gap_history_causality():
    """`Data._get_bars_dict` must exclude forming padded 5m bars at +1min, and a 1m series with
    a padded gap at `now` must never include a row stamped `now` in historical bar windows."""
    dict_outs = []
    for close in (6000.0, 6020.0):
        _ix, d, _b, _st, now, _usd, _stk, _opt, mes = _make_r10_setup(5, 1, mes_close=close, native=False)
        bd = d[mes]._get_bars_dict(now, length=3)
        dict_outs.append((str(bd["datetime"][-1]), float(bd["close"][-1])))
    assert dict_outs[0] == dict_outs[1], dict_outs

    _ix, _d, _b, st, now, _usd, _stk, opt, _mes = _make_r10_setup(freq=1, offset=0, gap=1)
    h1 = st.get_historical_prices(opt, 3, timestep="1min").df
    h5 = st.get_historical_prices(opt, 3, timestep="5min").df
    assert h1.index[-1] < pd.Timestamp(now), (h1.index[-1], now)
    assert h5.index[-1] < pd.Timestamp(now), (h5.index[-1], now)


def test_codex_r10_extra_pickle_restores_fabricated_open_flag():
    """Unpickling a `Data` object with fabricated-open provenance must restore the module
    fast-path flag so broker forming-open checks still run in fresh workers."""
    import pickle

    import lumibot.entities.data as data_mod

    _ix, d, _b, _st, now, _usd, stk, _opt, _mes = _make_r10_setup(freq=5, offset=0, stock_open=np.nan, stock_close=175.0)
    blob = pickle.dumps(d[stk])
    data_mod._ANY_DATA_HAS_FABRICATED_OPEN = False
    restored = pickle.loads(blob)
    assert data_mod._ANY_DATA_HAS_FABRICATED_OPEN is True
    assert restored.get_last_price(now) is None


# =============================================================================
# Codex Round 11 Regression Tests (P0 #1 Volume Padding, P0 #2 Native 5m Fills)
# =============================================================================


def test_codex_r11_p0_1_calendar_padded_5m_volume_does_not_multiply_5x(monkeypatch, tmp_path):
    """Round 11 P0 #1: Calendar padding 5-minute bars onto a 1-minute calendar must zero
    volume on non-observed rows so resampling sums only real observations (1200, never 6000)."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=76, freq="5min", tz="America/New_York")
    df = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5950.0, close=6000.0, volume=1200.0), index=ix)
    data = Data(mes, df, timestep="minute", quote=usd)
    data._native_timestep_quantity = 5
    data._native_timestep_unit = "minute"
    data.repair_times_and_fill(ix)

    rec = []

    class _VolMES(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.set_market("24/7")

        def on_trading_iteration(self):
            now = pd.Timestamp(self.get_datetime())
            if now != ix[65] + pd.Timedelta(minutes=1):
                return
            h = self.get_historical_prices(mes, 3, timestep="5min", quote=usd).df
            amt = float(h.volume.iloc[-1])
            rec.append(("read", now.isoformat(), str(h.index[-1]), amt))
            if amt > 2000:
                self.submit_order(self.create_order(mes, 1, "buy", quote=usd))
                rec.append(("submitted", now.isoformat()))

        def on_filled_order(self, position, order, price, quantity, multiplier):
            rec.append(("filled", self.get_datetime().isoformat(), float(price)))

    cwd = os.getcwd()
    try:
        os.chdir(tmp_path)
        _VolMES.backtest(
            PandasDataBacktesting,
            ix[63].to_pydatetime(),
            ix[68].to_pydatetime(),
            pandas_data=[data],
            budget=1_000_000.0,
            benchmark_asset=None,
            risk_free_rate=0.0,
            analyze_backtest=False,
            show_plot=False,
            show_tearsheet=False,
            save_tearsheet=False,
            show_indicators=False,
            save_logfile=False,
            save_stats_file=False,
            show_progress_bar=False,
            quiet_logs=True,
        )
    finally:
        os.chdir(cwd)
    assert len(rec) == 1 and rec[0][0] == "read" and rec[0][-1] == 1200.0, rec


def test_codex_r11_p0_2_native_5m_mid_bar_orders_never_fill_from_forming_prior_open_or_low(monkeypatch, tmp_path):
    """Round 11 P0 #2: Market and limit orders submitted mid-bar at 2:56 PM on a native 5-minute
    feed must not fill from the 2:55 PM bar's earlier open or unfinished low; they must wait for
    the 3:00 PM bar open (6031.0), matching the calendar-padded control."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=76, freq="5min", tz="America/New_York")

    def _run_exec(native: bool, kind: str, first_open: float, first_low: float, subdir: str):
        df = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5995.0, close=6000.0, volume=1200.0), index=ix)
        df.at[ix[65], "open"] = first_open
        df.at[ix[65], "low"] = first_low
        df.at[ix[66], "open"] = 6031.0
        data = Data(mes, df, timestep="minute", quote=usd)
        data._native_timestep_quantity = 5
        data._native_timestep_unit = "minute"
        data.repair_times_and_fill(ix)
        rec = []

        class _ExecMES(Strategy):
            def initialize(self):
                self.sleeptime = "1M"
                self.set_market("24/7")

            def on_trading_iteration(self):
                now = pd.Timestamp(self.get_datetime())
                if now != ix[65] + pd.Timedelta(minutes=1):
                    return
                self.get_historical_prices(mes, 3, timestep="5min", quote=usd)
                kw = {} if kind == "market" else {"limit_price": 5970.0}
                self.submit_order(self.create_order(mes, 1, "buy", quote=usd, **kw))
                rec.append(("submitted", now.isoformat()))

            def on_filled_order(self, position, order, price, quantity, multiplier):
                rec.append(("filled", self.get_datetime().isoformat(), float(price)))

        cwd = os.getcwd()
        run_dir = tmp_path / subdir
        run_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chdir(run_dir)
            _ExecMES.backtest(
                _Native5mPandasBacktesting if native else PandasDataBacktesting,
                ix[63].to_pydatetime(),
                ix[68].to_pydatetime(),
                pandas_data=[data],
                budget=1_000_000.0,
                benchmark_asset=None,
                risk_free_rate=0.0,
                analyze_backtest=False,
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                save_stats_file=False,
                show_progress_bar=False,
                quiet_logs=True,
            )
        finally:
            os.chdir(cwd)
        return rec

    for native in (True, False):
        for prior_open in (6001.0, 6011.0):
            ev = _run_exec(native, "market", prior_open, 5995.0, f"mkt_{native}_{int(prior_open)}")
            assert len(ev) == 2 and ev[1] == ("filled", "2025-05-05T15:00:00-04:00", 6031.0), (native, prior_open, ev)
        ev_lim = _run_exec(native, "limit", 6001.0, 5950.0, f"lim_{native}")
        assert all(
            e[0] != "filled" or pd.Timestamp(e[1]) >= pd.Timestamp("2025-05-05T15:00:00-04:00") for e in ev_lim
        ), (native, ev_lim)


def test_codex_r12_p0_1_missing_5m_candle_defers_fill_to_next_observed_open_and_blocks_past_low(monkeypatch, tmp_path):
    """Round 12 P0 #1: When the 3:00 PM 5-minute candle is missing, orders submitted at 2:56 PM,
    3:00 PM, or 3:01 PM must not fall back to the closed 2:55 PM bar's open or low; market orders
    must fill at the 3:05 PM open (6041.0) and non-touching limits must stay open."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=76, freq="5min", tz="America/New_York")

    def _run_gap(native: bool, offset: int, kind: str, subdir: str):
        df = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5995.0, close=6000.0, volume=1200.0), index=ix)
        df.at[ix[65], "open"] = 6001.0
        df.at[ix[65], "low"] = 5950.0
        df = df.drop(ix[66])
        df.at[ix[67], "open"] = 6041.0
        data = Data(mes, df, timestep="minute", quote=usd)
        data._native_timestep_quantity = 5
        data._native_timestep_unit = "minute"
        data.repair_times_and_fill(df.index)
        rec = []

        class _GapMES(Strategy):
            def initialize(self):
                self.sleeptime = "1M"
                self.set_market("24/7")

            def on_trading_iteration(self):
                now = pd.Timestamp(self.get_datetime())
                if now != ix[65] + pd.Timedelta(minutes=offset):
                    return
                self.get_historical_prices(mes, 3, timestep="5min", quote=usd)
                kw = {} if kind == "market" else {"limit_price": 5970.0}
                self.submit_order(self.create_order(mes, 1, "buy", quote=usd, **kw))
                rec.append(("submitted", now.isoformat()))

            def on_filled_order(self, position, order, price, quantity, multiplier):
                rec.append(("filled", self.get_datetime().isoformat(), float(price)))

        cwd = os.getcwd()
        run_dir = tmp_path / subdir
        run_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chdir(run_dir)
            _GapMES.backtest(
                _Native5mPandasBacktesting if native else PandasDataBacktesting,
                ix[63].to_pydatetime(),
                ix[68].to_pydatetime(),
                pandas_data=[data],
                budget=1_000_000.0,
                benchmark_asset=None,
                risk_free_rate=0.0,
                analyze_backtest=False,
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                save_stats_file=False,
                show_progress_bar=False,
                quiet_logs=True,
            )
        finally:
            os.chdir(cwd)
        return rec

    for native in (True, False):
        for offset in (1, 5, 6):
            mkt = _run_gap(native, offset, "market", f"gap_mkt_{native}_{offset}")
            assert len(mkt) == 2 and mkt[1] == ("filled", "2025-05-05T15:05:00-04:00", 6041.0), (native, offset, mkt)
            lim = _run_gap(native, offset, "limit", f"gap_lim_{native}_{offset}")
            assert len(lim) == 1, (native, offset, lim)


def test_codex_r12_p0_2_resampled_candle_volume_is_invariant_to_lookback_length(tmp_path):
    """Round 12 P0 #2: Resampling minute/5m data to 5m/15m must align the source window to full
    target buckets so a 3-bar lookback never truncates its earliest completed candle relative to a
    4-bar lookback."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    for freq, target, offsets in ((1, 5, (0, 1, 4)), (5, 5, (1,)), (5, 15, (0, 5, 10, 14))):
        ix = pd.date_range("2025-05-05 09:30", periods=400 // freq, freq=f"{freq}min", tz="America/New_York")
        df = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5950.0, close=6000.0, volume=1200.0), index=ix)
        expected = [1200.0 * target / freq] * 3
        for off in offsets:
            when = ix[0] + pd.Timedelta(minutes=300 + off)
            data = Data(mes, df.copy(), timestep="minute", quote=usd)
            data._native_timestep_quantity = freq
            data._native_timestep_unit = "minute"
            data.repair_times_and_fill(ix)
            ds = PandasDataBacktesting(
                datetime_start=(when - pd.Timedelta(minutes=3)).to_pydatetime(),
                datetime_end=(when + pd.Timedelta(minutes=5)).to_pydatetime(),
                pandas_data=[data],
                show_progress_bar=False,
            )
            ds.load_data()
            ds._update_datetime(when.to_pydatetime())
            short_df = ds.get_historical_prices(mes, 3, timestep=f"{target}min", quote=usd).df
            long_df = ds.get_historical_prices(mes, 4, timestep=f"{target}min", quote=usd).df
            assert short_df["volume"].tolist() == expected, (freq, target, off, short_df["volume"].tolist())
            assert long_df["volume"].reindex(short_df.index).tolist() == expected, (freq, target, off)


def test_codex_r12_p1_9_daily_calendar_padding_zeroes_unobserved_volume():
    """Round 12 P1 #9: Daily calendar padding when aligning an asset with a missing trading day
    against a peer must zero volume on the synthetic padded row instead of forward-filling volume."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    aapl = Asset("AAPL")
    spy = Asset("SPY")
    ix = pd.date_range("2025-05-05", periods=10, freq="B", tz="America/New_York")

    def _make(asset, index):
        frame = pd.DataFrame(dict(open=165.0, high=185.0, low=150.0, close=165.0, volume=1200.0), index=index)
        return Data(asset, frame, timestep="day", quote=usd)

    for with_peer in (False, True):
        items = [_make(aapl, ix.delete([5]))] + ([_make(spy, ix)] if with_peer else [])
        ds = PandasDataBacktesting(
            datetime_start=ix[0].to_pydatetime(),
            datetime_end=ix[-1].to_pydatetime(),
            pandas_data=items,
            show_progress_bar=False,
        )
        ds.load_data()
        broker = BacktestingBroker(data_source=ds)
        broker._update_datetime(ix[8].to_pydatetime())
        bars = ds.get_historical_prices(aapl, 5, timestep="day", quote=usd).df
        assert float(bars["volume"].get(ix[5], 0.0)) == 0.0, (with_peer, bars["volume"].to_dict())


def test_codex_r13_p0_5_deferred_market_order_fills_at_first_available_open_across_cadences(monkeypatch, tmp_path):
    """Round 13 P0 #5: When the 3:00 PM 5-minute candle is missing, ordinary deferred market
    orders must still fill at the first available 3:05 PM open (6041.0) on 1M, 3M, 5M, and 15M
    cadences (both native and padded), never skipping ahead to 3:15 PM (6043.0)."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=76, freq="5min", tz="America/New_York")

    for native in (False, True):
        for sleep in ("1M", "3M", "5M", "15M"):
            df = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5995.0, close=6000.0, volume=1200.0), index=ix)
            df.at[ix[65], "open"] = 6001.0
            df.at[ix[65], "low"] = 5950.0
            df.at[ix[67], "open"] = 6041.0
            df.at[ix[68], "open"] = 6042.0
            df.at[ix[69], "open"] = 6043.0
            df = df.drop(ix[66])
            data = Data(mes, df, timestep="minute", quote=usd)
            data._native_timestep_quantity = 5
            data._native_timestep_unit = "minute"
            if native:
                data.repair_times_and_fill(df.index)
            rec = []

            class _CadenceMES(Strategy):
                def initialize(self):
                    self.sleeptime = sleep
                    self.set_market("24/7")

                def on_trading_iteration(self):
                    now = pd.Timestamp(self.get_datetime())
                    if now != ix[66]:
                        return
                    self.get_historical_prices(mes, 3, timestep="5min", quote=usd)
                    self.submit_order(self.create_order(mes, 1, "buy", quote=usd))
                    rec.append(("submitted", now.isoformat()))

                def on_filled_order(self, position, order, price, quantity, multiplier):
                    rec.append(("filled", self.get_datetime().isoformat(), float(price)))

            cwd = os.getcwd()
            run_dir = tmp_path / f"cad_{native}_{sleep}"
            run_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.chdir(run_dir)
                _CadenceMES.backtest(
                    _Native5mPandasBacktesting if native else PandasDataBacktesting,
                    ix[63].to_pydatetime(),
                    ix[71].to_pydatetime(),
                    pandas_data=[data],
                    budget=1_000_000.0,
                    benchmark_asset=None,
                    risk_free_rate=0.0,
                    analyze_backtest=False,
                    show_plot=False,
                    show_tearsheet=False,
                    save_tearsheet=False,
                    show_indicators=False,
                    save_logfile=False,
                    save_stats_file=False,
                    show_progress_bar=False,
                    quiet_logs=True,
                )
            finally:
                os.chdir(cwd)
            assert len(rec) == 2 and rec[1] == ("filled", "2025-05-05T15:05:00-04:00", 6041.0), (native, sleep, rec)


def test_codex_r13_p0_6_native_1m_missing_candle_defers_fill_and_blocks_past_low(monkeypatch, tmp_path):
    """Round 13 P0 #6: Deleting the 10:36 AM bar on a native 1-minute feed must defer market
    orders to 10:37 AM (6041.0) and leave non-touching limits pending instead of filling at 10:35."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=76, freq="1min", tz="America/New_York")

    for native in (False, True):
        for kind in ("market", "limit"):
            df = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5995.0, close=6000.0, volume=1200.0), index=ix)
            df.at[ix[65], "open"] = 6001.0
            df.at[ix[65], "low"] = 5950.0
            df.at[ix[67], "open"] = 6041.0
            df = df.drop(ix[66])
            data = Data(mes, df, timestep="minute", quote=usd)
            data._native_timestep_quantity = 1
            data._native_timestep_unit = "minute"
            if native:
                data.repair_times_and_fill(df.index)
            rec = []

            class _MinGapMES(Strategy):
                def initialize(self):
                    self.sleeptime = "1M"
                    self.set_market("24/7")

                def on_trading_iteration(self):
                    now = pd.Timestamp(self.get_datetime())
                    if now != ix[66]:
                        return
                    self.get_historical_prices(mes, 3, timestep="1min", quote=usd)
                    kw = {} if kind == "market" else {"limit_price": 5970.0}
                    self.submit_order(self.create_order(mes, 1, "buy", quote=usd, **kw))
                    rec.append(("submitted", now.isoformat()))

                def on_filled_order(self, position, order, price, quantity, multiplier):
                    rec.append(("filled", self.get_datetime().isoformat(), float(price)))

            cwd = os.getcwd()
            run_dir = tmp_path / f"m1_{native}_{kind}"
            run_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.chdir(run_dir)
                _MinGapMES.backtest(
                    _Native5mPandasBacktesting if native else PandasDataBacktesting,
                    ix[63].to_pydatetime(),
                    ix[71].to_pydatetime(),
                    pandas_data=[data],
                    budget=1_000_000.0,
                    benchmark_asset=None,
                    risk_free_rate=0.0,
                    analyze_backtest=False,
                    show_plot=False,
                    show_tearsheet=False,
                    save_tearsheet=False,
                    show_indicators=False,
                    save_logfile=False,
                    save_stats_file=False,
                    show_progress_bar=False,
                    quiet_logs=True,
                )
            finally:
                os.chdir(cwd)
            if kind == "market":
                assert len(rec) == 2 and rec[1] == ("filled", "2025-05-05T10:37:00-04:00", 6041.0), (native, rec)
            else:
                assert len(rec) == 1, (native, rec)


def test_codex_r13_p0_7_daily_calendar_padding_defers_order_to_next_observed_open(monkeypatch, tmp_path):
    """Round 13 P0 #7: When daily calendar alignment pads a missing May 12 row from a SPY peer,
    orders placed on May 12 must not fill at May 9's open/low; market orders must fill at May 13's
    open (175.0) and non-touching limits must remain pending."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    usd = Asset("USD", "forex")
    ix = pd.date_range("2025-05-05", periods=10, freq="B", tz="America/New_York")

    for target_asset in (Asset("AAPL"), Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)):
        for kind in ("market", "limit"):
            raw = pd.DataFrame(dict(open=165.0, high=185.0, low=160.0, close=165.0, volume=1200.0), index=ix)
            raw.at[ix[4], "open"] = 163.0
            raw.at[ix[4], "low"] = 150.0
            raw.at[ix[6], "open"] = 175.0
            datasets = [
                Data(target_asset, raw.drop(ix[5]), timestep="day", quote=usd),
                Data(Asset("SPY"), raw.assign(open=165.0, low=160.0), timestep="day", quote=usd),
            ]
            rec = []

            class _DailyGap(Strategy):
                def initialize(self):
                    self.sleeptime = "1D"
                    self.set_market("NYSE")

                def on_trading_iteration(self):
                    now = pd.Timestamp(self.get_datetime())
                    if now.date() != ix[5].date():
                        return
                    kw = {} if kind == "market" else {"limit_price": 155.0}
                    self.submit_order(self.create_order(target_asset, 1, "buy", quote=usd, **kw))
                    rec.append(("submitted", now.isoformat()))

                def on_filled_order(self, position, order, price, quantity, multiplier):
                    rec.append(("filled", self.get_datetime().isoformat(), float(price)))

            cwd = os.getcwd()
            run_dir = tmp_path / f"daily_{target_asset.symbol}_{kind}"
            run_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.chdir(run_dir)
                _DailyGap.backtest(
                    PandasDataBacktesting,
                    ix[2].to_pydatetime(),
                    ix[-1].to_pydatetime(),
                    pandas_data=datasets,
                    budget=1_000_000.0,
                    benchmark_asset=None,
                    risk_free_rate=0.0,
                    analyze_backtest=False,
                    show_plot=False,
                    show_tearsheet=False,
                    save_tearsheet=False,
                    show_indicators=False,
                    save_logfile=False,
                    save_stats_file=False,
                    show_progress_bar=False,
                    quiet_logs=True,
                )
            finally:
                os.chdir(cwd)
            assert rec and rec[0][0] == "submitted", (target_asset, kind, rec)
            if kind == "market":
                assert len(rec) == 2 and rec[1][2] == 175.0, (target_asset, rec)
            else:
                assert len(rec) == 1, (target_asset, rec)


def test_r14_intraday_missing_bar_deferral_is_causal_across_assets_and_gap_lengths(monkeypatch, tmp_path):
    """Mid-session missing intraday bars must defer market and limit fills strictly causally
    (never depending on whether a future bar exists 2 hours later) for stock, crypto, and futures."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    usd = Asset("USD", "forex")
    ix = pd.date_range("2025-05-05 09:30", periods=240, freq="1min", tz="America/New_York")

    class _NativePandas(PandasDataBacktesting):
        def load_data(self):
            super().load_data()
            self._timestep = "minute"

        def _enforce_storage_limit(self, data_store):
            return data_store

    assets = [
        Asset("AAPL"),
        Asset("BTC", asset_type=Asset.AssetType.CRYPTO),
        Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5),
    ]
    for asset in assets:
        for span in (119, 120):
            for kind in ("market", "limit"):
                raw = pd.DataFrame(dict(open=6000.0, high=6050.0, low=5995.0, close=6000.0, volume=1200.0), index=ix)
                raw.at[ix[65], "open"] = 6001.0
                raw.at[ix[65], "low"] = 5950.0
                raw.at[ix[66], "open"] = 6031.0
                raw.loc[ix[185:187], "open"] = 6041.0
                df = raw.drop(ix[66 : 66 + span])
                data = Data(asset, df, timestep="minute", quote=usd)
                data._native_timestep_quantity = 1
                data._native_timestep_unit = "minute"
                data.repair_times_and_fill(df.index)
                peer = Data(Asset("SPY"), raw.copy(), timestep="minute", quote=usd)
                rec = []

                class _GapStrat(Strategy):
                    def initialize(self):
                        self.sleeptime = "1M"
                        self.set_market("24/7")

                    def on_trading_iteration(self):
                        now = pd.Timestamp(self.get_datetime())
                        if now != ix[66]:
                            return
                        self.get_historical_prices(asset, 3, timestep="1min", quote=usd)
                        kw = {} if kind == "market" else {"limit_price": 5970.0}
                        self.submit_order(self.create_order(asset, 1, "buy", quote=usd, **kw))
                        rec.append(("submitted", now.isoformat()))

                    def on_filled_order(self, position, order, price, quantity, multiplier):
                        rec.append(("filled", self.get_datetime().isoformat(), float(price)))

                cwd = os.getcwd()
                run_dir = tmp_path / f"r14_causal_{asset.symbol}_{span}_{kind}"
                run_dir.mkdir(parents=True, exist_ok=True)
                try:
                    os.chdir(run_dir)
                    _GapStrat.backtest(
                        _NativePandas,
                        ix[63].to_pydatetime(),
                        ix[191].to_pydatetime(),
                        pandas_data=[data, peer],
                        budget=1_000_000.0,
                        benchmark_asset=None,
                        risk_free_rate=0.0,
                        analyze_backtest=False,
                        show_plot=False,
                        show_tearsheet=False,
                        save_tearsheet=False,
                        show_indicators=False,
                        save_logfile=False,
                        save_stats_file=False,
                        show_progress_bar=False,
                        quiet_logs=True,
                    )
                finally:
                    os.chdir(cwd)
                assert rec[0] == ("submitted", "2025-05-05T10:36:00-04:00"), (asset, span, kind, rec)
                if kind == "limit":
                    assert len(rec) == 1, (asset, span, rec)
                else:
                    expected_when = (ix[66] + pd.Timedelta(minutes=span)).isoformat()
                    assert rec[1] == ("filled", expected_when, 6041.0), (asset, span, rec)


def test_r14_calendar_padded_resampling_preserves_observed_ohlc_and_omits_empty_buckets():
    """Calendar-padded rows must never contribute carried-forward OHLC prices or fabricate
    zero-volume candles when resampling via get_bars, PandasDataBacktesting, or get_bars_between_dates."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=390, freq="min", tz="America/New_York")
    anchor = ix[300]
    target = 15
    when = anchor + pd.Timedelta(minutes=2 * target)

    for freq in (1, 5):
        base = pd.DataFrame(dict(open=100.0, high=110.0, low=90.0, close=102.0, volume=123.0), index=ix[::freq])
        ix_prior = anchor - pd.Timedelta(minutes=freq)
        base.loc[ix_prior, ["open", "high", "low", "close"]] = [230.0, 240.0, 10.0, 220.0]
        for kind, drop_count in (("full", 0), ("leading", 1), ("all", target // freq)):
            raw = base.drop(ix[300 : 300 + drop_count * freq : freq])
            expected = raw.resample(f"{target}min").agg(
                dict(open="first", high="max", low="min", close="last", volume="sum")
            ).dropna()
            want = (
                expected.loc[anchor, ["open", "high", "low", "close", "volume"]].astype(float).tolist()
                if anchor in expected.index
                else []
            )
            for source in ("native", "public", "between"):
                data = Data(mes, raw.copy(), timestep="minute", quote=usd)
                data._native_timestep_quantity = freq
                data._native_timestep_unit = "minute"
                data.repair_times_and_fill(raw.index if source == "native" else ix)
                if source == "public":
                    peer = Data(
                        Asset("SPY"),
                        pd.DataFrame(dict(open=100.0, high=110.0, low=90.0, close=102.0, volume=300.0), index=ix),
                        timestep="minute",
                        quote=usd,
                    )
                    ds = PandasDataBacktesting(
                        datetime_start=ix[0].to_pydatetime(),
                        datetime_end=ix[-1].to_pydatetime(),
                        pandas_data=[data, peer],
                        show_progress_bar=False,
                    )
                    ds.load_data()
                    ds._update_datetime(when.to_pydatetime())
                    out = ds.get_historical_prices(mes, 3, timestep=f"{target}min", quote=usd).df
                elif source == "between":
                    out = data.get_bars_between_dates(timestep=f"{target}min", start_date=ix[270], end_date=when)
                else:
                    out = data.get_bars(when.to_pydatetime(), 3, timestep=f"{target}min")
                got = (
                    out.loc[anchor, ["open", "high", "low", "close", "volume"]].astype(float).tolist()
                    if anchor in out.index
                    else []
                )
                assert got == want, (freq, kind, source, want, got)


def test_r15_stock_open_and_option_gap_never_fill_on_prior_candle(monkeypatch, tmp_path):
    """Missing regular-session stock opening prints (09:30..09:34) must defer to 09:35 rather
    than filling on yesterday's 15:59 bar, and missing native 1-minute option prints must keep
    buy limits pending instead of filling on the prior candle's low."""
    from datetime import date

    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    usd = Asset("USD", "forex")
    stk = Asset("AAPL")
    opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 6, 20), strike=165.0, right="call")

    class _NativePandas(PandasDataBacktesting):
        def load_data(self):
            super().load_data()
            self._timestep = "minute"

        def _enforce_storage_limit(self, data_store):
            return data_store

    cases = [
        (False, True, "market", True),
        (False, True, "limit", True),
        (False, False, "market", True),
        (True, True, "limit", True),
        (True, True, "limit", False),
        (True, False, "limit", True),
    ]
    for idx_case, (is_opt, native, kind, prior_touch) in enumerate(cases):
        clock = pd.date_range("2025-05-05 09:30", periods=100, freq="min", tz="America/New_York")
        if not is_opt:
            clock = pd.date_range("2025-05-05 14:54", periods=66, freq="min", tz=clock.tz).append(
                clock + pd.Timedelta(days=1)
            )
        asset = opt if is_opt else stk
        px = 2.0 if is_opt else 165.0
        gap = 1 if is_opt else 5
        raw = pd.DataFrame(dict(open=px, high=px + 0.50, low=px - 0.05, close=px, volume=1200.0), index=clock)
        raw.at[clock[65], "open"] = px + 0.01
        if prior_touch:
            raw.at[clock[65], "low"] = px - 0.40
        raw.at[clock[66 + gap], "open"] = px + 0.41
        real = raw.drop(clock[66 : 66 + gap])
        data = Data(asset, real, timestep="minute", quote=usd)
        data._native_timestep_quantity = 1
        data._native_timestep_unit = "minute"
        if native:
            data.repair_times_and_fill(real.index)
        peer = Data(
            stk if is_opt else Asset("SPY"),
            pd.DataFrame(dict(open=165.0, high=166.0, low=164.0, close=165.0, volume=2000.0), index=clock),
            timestep="minute",
            quote=usd,
        )
        events = []

        class _Submit(Strategy):
            def initialize(self):
                self.sleeptime = "1M"
                self.set_market("24/7")

            def on_trading_iteration(self):
                if self.get_datetime() != clock[66]:
                    return
                self.get_historical_prices(asset, 3, timestep="minute", quote=usd)
                kw = {} if kind == "market" else {"limit_price": px - 0.30}
                self.submit_order(self.create_order(asset, 1, "buy", quote=usd, **kw))
                events.append(("submitted", self.get_datetime().isoformat()))

            def on_filled_order(self, position, order, price, quantity, multiplier):
                events.append(("filled", self.get_datetime().isoformat(), float(price)))

        cwd = os.getcwd()
        run_dir = tmp_path / f"r15_fill_{idx_case}"
        run_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chdir(run_dir)
            _Submit.backtest(
                _NativePandas if native else PandasDataBacktesting,
                clock[63].to_pydatetime(),
                clock[72 + gap].to_pydatetime(),
                pandas_data=[data, peer],
                budget=1_000_000.0,
                benchmark_asset=None,
                risk_free_rate=0.0,
                analyze_backtest=False,
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                save_stats_file=False,
                show_progress_bar=False,
                quiet_logs=True,
            )
        finally:
            os.chdir(cwd)
        assert events[0] == ("submitted", clock[66].isoformat()), (idx_case, events)
        if kind == "limit":
            assert len(events) == 1, (idx_case, events)
        else:
            assert events[1] == ("filled", clock[66 + gap].isoformat(), px + 0.41), (idx_case, events)


def test_r15_padded_multi_gap_lookback_and_inplace_correction_invalidate_resample_cache():
    """Calendar-padded resampled lookbacks must extend across multiple empty buckets to return
    all requested observed candles, and in-place DataFrame edits must immediately invalidate the
    window resample cache under both pandas copy-on-write modes."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ix = pd.date_range("2025-05-05 09:30", periods=390, freq="min", tz="America/New_York")
    t = ix[300]
    target = 15

    # 1. Multi-empty-bucket padded lookback extension
    for freq in (1, 5):
        base = pd.DataFrame(dict(open=100.0, high=110.0, low=90.0, close=102.0, volume=123.0), index=ix[::freq])
        for gaps in (0, 1, 2, 3):
            raw = base.drop(
                base.index[
                    (base.index >= t - pd.Timedelta(minutes=target * (gaps + 1)))
                    & (base.index < t - pd.Timedelta(minutes=target))
                ]
            )
            want = (
                raw[raw.index < t]
                .resample(f"{target}min")
                .agg(dict(open="first", high="max", low="min", close="last", volume="sum"))
                .dropna()
                .tail(3)
            )
            data = Data(mes, raw.copy(), timestep="minute", quote=usd)
            data._native_timestep_quantity = freq
            data._native_timestep_unit = "minute"
            data.repair_times_and_fill(ix)
            peer = Data(
                Asset("SPY"),
                pd.DataFrame(dict(open=100.0, high=110.0, low=90.0, close=102.0, volume=300.0), index=ix),
                timestep="minute",
                quote=usd,
            )
            ds = PandasDataBacktesting(
                datetime_start=ix[0].to_pydatetime(),
                datetime_end=ix[-1].to_pydatetime(),
                pandas_data=[data, peer],
                show_progress_bar=False,
            )
            ds.load_data()
            ds._update_datetime(t.to_pydatetime())
            got = ds.get_historical_prices(mes, 3, timestep=f"{target}min", quote=usd).df
            assert list(got.index) == list(want.index), (freq, gaps, list(want.index), list(got.index))
            assert got["volume"].tolist() == want["volume"].tolist(), (freq, gaps)

    # 2. In-place observation correction invalidates _window_resample_cache under both CoW modes
    for cow in (False, True):
        for field in ("high", "volume"):
            for pad in (False, True):
                with pd.option_context("mode.copy_on_write", cow):
                    def _run(warm: bool) -> float:
                        raw_df = pd.DataFrame(
                            dict(open=100.0, high=110.0, low=90.0, close=102.0, volume=123.0), index=ix
                        )
                        if pad:
                            raw_df = raw_df.drop(ix[250])
                        d_obj = Data(mes, raw_df, timestep="minute", quote=usd)
                        d_obj._native_timestep_quantity = 1
                        d_obj._native_timestep_unit = "minute"
                        d_obj.repair_times_and_fill(ix)
                        if warm:
                            d_obj.get_bars(t.to_pydatetime(), 3, timestep="15min")
                        d_obj.df.at[ix[295], field] = 800.0 if field == "high" else 999.0
                        return float(d_obj.get_bars(t.to_pydatetime(), 3, timestep="15min").iloc[-1][field])

                    expected_val = 800.0 if field == "high" else 2721.0
                    assert _run(True) == _run(False) == expected_val, (cow, field, pad)


def test_r16_premarket_stock_order_defers_past_prior_close_and_padded_cow_reuses_resample_cache(monkeypatch, tmp_path):
    """Premarket 09:29 stock orders on a 24/7 clock must defer past yesterday's 15:59 candle,
    and padded/unpadded minute resamples must reuse the cached whole-series resample across
    consecutive requests under both pandas copy-on-write modes."""
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    usd = Asset("USD", "forex")
    stk = Asset("AAPL")
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)

    # 1. Resample cache reuse under CoW with and without calendar padding
    ix_big = pd.date_range("2025-05-05 09:30", periods=3900, freq="min", tz="America/New_York")
    orig_resample = pd.DataFrame.resample
    for cow in (False, True):
        for pad in (False, True):
            raw_big = pd.DataFrame(dict(open=100.0, high=110.0, low=90.0, close=102.0, volume=123.0), index=ix_big)
            if pad:
                raw_big = raw_big.drop(ix_big[250])
            scans = []

            def _observed(df, *args, _scans=scans, **kwargs):
                _scans.append(len(df))
                return orig_resample(df, *args, **kwargs)

            monkeypatch.setattr(pd.DataFrame, "resample", _observed)
            with pd.option_context("mode.copy_on_write", cow):
                d_obj = Data(mes, raw_big, timestep="minute", quote=usd)
                d_obj._native_timestep_quantity = 1
                d_obj._native_timestep_unit = "minute"
                d_obj.repair_times_and_fill(ix_big)
                scans.clear()
                for i in range(20):
                    bars_df = d_obj.get_bars(ix_big[600 + 15 * i].to_pydatetime(), 3, timestep="15min")
                    assert len(bars_df) == 3 and bars_df["volume"].tolist() == [1845.0] * 3
                assert scans.count(len(raw_big)) <= 1, (pad, cow, scans)
            monkeypatch.setattr(pd.DataFrame, "resample", orig_resample)

    # 2. Premarket 09:29, 09:30, 09:31 stock orders defer past yesterday's 15:59 bar
    class _NativePandas(PandasDataBacktesting):
        def load_data(self):
            super().load_data()
            self._timestep = "minute"

        def _enforce_storage_limit(self, data_store):
            return data_store

    for idx_case, (clock_start, kind) in enumerate(
        [
            ("2025-05-06 09:29", "market"),
            ("2025-05-06 09:29", "limit"),
            ("2025-05-06 09:30", "market"),
            ("2025-05-06 09:31", "limit"),
        ]
    ):
        clock = pd.date_range("2025-05-05 14:54", periods=66, freq="min", tz="America/New_York").append(
            pd.date_range(clock_start, periods=30, freq="min", tz="America/New_York")
        )
        raw = pd.DataFrame(dict(open=165.0, high=165.5, low=164.95, close=165.0, volume=1200.0), index=clock)
        raw.at[clock[65], "open"] = 165.01
        raw.at[clock[65], "low"] = 164.60
        raw.at[clock[71], "open"] = 165.41
        real = raw.drop(clock[66:71])
        data = Data(stk, real, timestep="minute", quote=usd)
        data._native_timestep_quantity = 1
        data._native_timestep_unit = "minute"
        data.repair_times_and_fill(real.index)
        peer = Data(
            Asset("SPY"),
            pd.DataFrame(dict(open=165.0, high=166.0, low=164.0, close=165.0, volume=2000.0), index=clock),
            timestep="minute",
            quote=usd,
        )
        events = []

        class _PreOpen(Strategy):
            def initialize(self):
                self.sleeptime = "1M"
                self.set_market("24/7")

            def on_trading_iteration(self):
                if self.get_datetime() != clock[66]:
                    return
                self.get_historical_prices(stk, 3, timestep="minute", quote=usd)
                kw = {} if kind == "market" else {"limit_price": 164.70}
                self.submit_order(self.create_order(stk, 1, "buy", quote=usd, **kw))
                events.append(("submitted", self.get_datetime().isoformat()))

            def on_filled_order(self, position, order, price, quantity, multiplier):
                events.append(("filled", self.get_datetime().isoformat(), float(price)))

        cwd = os.getcwd()
        run_dir = tmp_path / f"r16_preopen_{idx_case}"
        run_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chdir(run_dir)
            _PreOpen.backtest(
                _NativePandas,
                clock[63].to_pydatetime(),
                clock[78].to_pydatetime(),
                pandas_data=[data, peer],
                budget=1_000_000.0,
                benchmark_asset=None,
                risk_free_rate=0.0,
                analyze_backtest=False,
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                save_stats_file=False,
                show_progress_bar=False,
                quiet_logs=True,
            )
        finally:
            os.chdir(cwd)
        assert events[0] == ("submitted", clock[66].isoformat()), (clock_start, kind, events)
        if kind == "limit":
            assert len(events) == 1, (clock_start, events)
        else:
            assert events[1] == ("filled", clock[71].isoformat(), 165.41), (clock_start, events)


def test_r17_parquet_timestamp_units_resampling_and_unpadded_observation_retraction(tmp_path, monkeypatch):
    """Sub-nanosecond/coarser DatetimeIndex resolutions (`us`, `ms`, `s`, `ns`) must produce
    identical resampled candles, bounded window resampling work, and identical strategy buy
    decisions on Parquet inputs; retracting `bar_is_observed = False` on an initially unpadded
    series must invalidate cached resamples under both Copy-on-Write modes."""
    from datetime import date

    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    assets = {
        "stock": Asset("AAPL"),
        "crypto": Asset("BTC", "crypto"),
        "future": Asset("MES", asset_type="future", expiration=date(2025, 12, 19)),
    }

    # 1. Single-session 5m and 15m direct reads across ns/us/ms/s
    for unit in ("ns", "us", "ms", "s"):
        ix = pd.date_range("2025-10-03 09:30", periods=390, freq="min", tz="America/New_York").as_unit(unit)
        prices = np.arange(len(ix), dtype=float) + 100.0
        raw = pd.DataFrame(
            {"open": prices, "high": prices + 1.0, "low": prices - 1.0, "close": prices + 0.5, "volume": 123.0},
            index=ix,
        )
        for kind, asset in assets.items():
            data = Data(asset, raw.copy(), timestep="minute", quote=usd)
            data.repair_times_and_fill(ix)
            for period in (5, 15):
                out = data.get_bars(ix[180].to_pydatetime(), 3, timestep=f"{period}min")
                expected = (
                    raw.iloc[:180]
                    .resample(f"{period}min")
                    .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
                    .tail(3)
                )
                assert [(t.strftime("%H:%M"), float(v)) for t, v in out["close"].items()] == [
                    (t.strftime("%H:%M"), float(v)) for t, v in expected["close"].items()
                ], (unit, kind, period)

    # 2. End-to-end Parquet `us` vs `ns` decision & fill parity
    for unit in ("ns", "us"):
        ix = pd.date_range("2025-10-03 09:30", periods=390, freq="min", tz="America/New_York").as_unit(unit)
        prices = 100.0 + np.arange(len(ix), dtype=float) / 100.0
        raw = pd.DataFrame(
            {"open": prices, "high": prices + 0.01, "low": prices - 0.01, "close": prices + 0.005, "volume": 123.0},
            index=ix,
        )
        pq_path = tmp_path / f"r17_{unit}.parquet"
        raw.to_parquet(pq_path)
        loaded = pd.read_parquet(pq_path)
        assert loaded.index.unit == unit
        for kind, asset in assets.items():
            data = Data(asset, loaded.copy(), timestep="minute", quote=usd)
            seen, fills = [], []

            class _DecisionStrat(Strategy):
                def initialize(self):
                    self.sleeptime = "1M"
                    self.set_market("24/7")

                def on_trading_iteration(self):
                    if self.get_datetime() != ix[180]:
                        return
                    bars = self.get_historical_prices(asset, 3, timestep="5min", quote=usd)
                    close_v = float(bars.df["close"].iloc[-1])
                    seen.append((len(bars.df), str(bars.df.index[-1]), round(close_v, 4)))
                    if close_v > 101.0:
                        self.submit_order(self.create_order(asset, 1, "buy", quote=usd))

                def on_filled_order(self, position, order, price, quantity, multiplier):
                    fills.append((self.get_datetime().isoformat(), float(price)))

            run_dir = tmp_path / f"r17_dec_{kind}_{unit}"
            run_dir.mkdir(parents=True, exist_ok=True)
            cwd = os.getcwd()
            try:
                os.chdir(run_dir)
                _DecisionStrat.run_backtest(
                    PandasDataBacktesting,
                    ix[175].to_pydatetime(),
                    ix[192].to_pydatetime(),
                    pandas_data=[data],
                    budget=1_000_000.0,
                    benchmark_asset=None,
                    risk_free_rate=0.0,
                    analyze_backtest=False,
                    show_plot=False,
                    show_tearsheet=False,
                    save_tearsheet=False,
                    show_indicators=False,
                    save_logfile=False,
                    save_stats_file=False,
                    show_progress_bar=False,
                    quiet_logs=True,
                )
            finally:
                os.chdir(cwd)
            assert len(fills) == 1 and seen == [(3, str(ix[175]), 101.795)], (kind, unit, seen, fills)

    # 3. 40k-row BTC window resampling stays O(1) after initial full pass across ns/us/ms
    orig_resample = pd.DataFrame.resample
    for unit in ("ns", "us", "ms"):
        ix = pd.date_range("2025-05-05 09:30", periods=40_000, freq="min", tz="America/New_York").as_unit(unit)
        raw = pd.DataFrame({"open": 100.0, "high": 110.0, "low": 90.0, "close": 102.0, "volume": 123.0}, index=ix)
        data = Data(assets["crypto"], raw, timestep="minute", quote=usd)
        data._native_timestep_quantity = 1
        data._native_timestep_unit = "minute"
        data.repair_times_and_fill(ix)
        scans = []

        def _count_resample(df_self, *a, **kw):
            scans.append(len(df_self))
            return orig_resample(df_self, *a, **kw)

        monkeypatch.setattr(pd.DataFrame, "resample", _count_resample)
        try:
            for i in range(8):
                x = data.get_bars(ix[27_000 + 15 * i].to_pydatetime(), 3, timestep="15min")
                wanted = ix[27_000 + 15 * i - 45 : 27_000 + 15 * i : 15]
                assert list(x.index) == list(wanted) and x["volume"].tolist() == [1845.0] * 3
            assert sum(n > 400 for n in scans) <= 1, (unit, scans)
        finally:
            monkeypatch.setattr(pd.DataFrame, "resample", orig_resample)

    # 4. Retracting `bar_is_observed = False` on unpadded and padded series across CoW and cell/column edits
    for cow in (False, True):
        for padded in (False, True):
            for edit in ("cell", "column"):
                with pd.option_context("mode.copy_on_write", cow):
                    ix = pd.date_range("2025-05-05 09:30", periods=390, freq="min", tz="America/New_York")
                    raw = pd.DataFrame(
                        {"open": 100.0, "high": 110.0, "low": 90.0, "close": 102.0, "volume": 123.0},
                        index=ix,
                    )
                    if padded:
                        raw = raw.drop(ix[10])
                    raw.at[ix[175], "high"] = 999.0
                    data = Data(assets["stock"], raw, timestep="minute", quote=usd)
                    data.repair_times_and_fill(ix)
                    before = data.get_bars(ix[180].to_pydatetime(), 3, timestep="15min")
                    assert (float(before["high"].iloc[-1]), float(before["volume"].iloc[-1])) == (999.0, 1845.0)
                    if edit == "cell":
                        data.df.at[ix[175], "bar_is_observed"] = False
                    else:
                        data.df["bar_is_observed"] = data.df["bar_is_observed"] & (data.df.index != ix[175])
                    after = data.get_bars(ix[180].to_pydatetime(), 3, timestep="15min")
                    assert (float(after["high"].iloc[-1]), float(after["volume"].iloc[-1])) == (110.0, 1722.0), (
                        cow,
                        padded,
                        edit,
                    )


def test_r18_extension_dtype_and_quotes_resample_cache_reuse_and_mutation(tmp_path, monkeypatch):
    """Nullable/extension dtypes (`Float64`, `Float32`, `float64[pyarrow]`, nullable `boolean`
    observations) with bid/ask quote columns must reuse `_window_resample_cache` (<= 1 full scan)
    under both Copy-on-Write modes while still invalidating on in-place edits."""
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    btc = Asset("BTC", "crypto")
    orig_resample = pd.DataFrame.resample

    for cow in (False, True):
        for kind in ("plain", "Float64", "Float32", "arrow", "nullable_volume", "nullable_obs"):
            with pd.option_context("mode.copy_on_write", cow):
                ix = pd.date_range("2025-05-05 09:30", periods=40_000, freq="min", tz="America/New_York").as_unit("ns")
                raw = pd.DataFrame(
                    {
                        "open": 100.0,
                        "high": 110.0,
                        "low": 90.0,
                        "close": 102.0,
                        "volume": 123.0,
                        "bid": 99.0,
                        "ask": 101.0,
                    },
                    index=ix,
                )
                if kind in ("Float64", "Float32"):
                    for c in ("open", "high", "low", "close", "volume"):
                        raw[c] = raw[c].astype(kind)
                elif kind == "arrow":
                    for c in ("open", "high", "low", "close", "volume"):
                        raw[c] = raw[c].astype("float64[pyarrow]")
                elif kind == "nullable_volume":
                    raw["volume"] = raw["volume"].astype("Float64")
                pq = tmp_path / f"r18_{cow}_{kind}.parquet"
                raw.to_parquet(pq)
                source = pd.read_parquet(pq)
                data = Data(btc, source, timestep="minute", quote=usd)
                data._native_timestep_quantity = 1
                data._native_timestep_unit = "minute"
                data.repair_times_and_fill(data.df.index)
                if kind == "nullable_obs":
                    data.df["bar_is_observed"] = data.df["bar_is_observed"].astype("boolean")

                scans = []

                def _count_res(df_self, *a, **kw):
                    scans.append(len(df_self))
                    return orig_resample(df_self, *a, **kw)

                monkeypatch.setattr(pd.DataFrame, "resample", _count_res)
                try:
                    for i in range(8):
                        out = data.get_bars(ix[27_000 + 15 * i].to_pydatetime(), 3, timestep="15min")
                        wanted = ix[27_000 + 15 * i - 45 : 27_000 + 15 * i : 15]
                        assert list(out.index) == list(wanted) and out["volume"].tolist() == [1845.0] * 3
                    assert sum(n > 400 for n in scans) <= 1, (cow, kind, scans)

                    # Verify in-place Float64 volume mutation still invalidates the cache
                    if kind == "nullable_volume":
                        data.df.at[ix[27_000 - 1], "volume"] = 500.0
                        mutated = data.get_bars(ix[27_000].to_pydatetime(), 3, timestep="15min")
                        assert float(mutated["volume"].iloc[-1]) == 1845.0 - 123.0 + 500.0
                finally:
                    monkeypatch.setattr(pd.DataFrame, "resample", orig_resample)


def test_r19_index_shift_invalidation_int64_single_resample_and_after_close_stock_deferral(tmp_path, monkeypatch):
    """Shifting `df.index` after warming `_window_resample_cache` must invalidate cached labels so
    forming-bar closes are never exposed; nullable `Int64` volume must hit the 1-resample target
    under both Copy-on-Write modes while catching in-place mutations; and after-close (17:00 ET)
    stock market and limit orders must defer to the next session's 09:30 open."""
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.entities import Data

    usd = Asset("USD", "forex")
    btc = Asset("BTC", "crypto")
    orig_resample = pd.DataFrame.resample

    # 1. Nullable Int64 volume hits 1-resample target under CoW False/True + invalidates on edits
    for cow in (False, True):
        with pd.option_context("mode.copy_on_write", cow):
            ix = pd.date_range("2025-05-05 09:30", periods=40_000, freq="min", tz="America/New_York")
            px = np.arange(len(ix), dtype=float) + 100.0
            df_i = pd.DataFrame(
                {
                    "open": px,
                    "high": px + 1.0,
                    "low": px - 1.0,
                    "close": px + 0.5,
                    "volume": pd.array([123] * len(ix), dtype="Int64"),
                    "bid": px - 0.1,
                    "ask": px + 0.1,
                },
                index=ix,
            )
            data = Data(btc, df_i, timestep="minute", quote=usd)
            data._native_timestep_quantity = 1
            data._native_timestep_unit = "minute"
            data.repair_times_and_fill(data.df.index)
            scans = []

            def _cnt(df_self, *a, **kw):
                scans.append(len(df_self))
                return orig_resample(df_self, *a, **kw)

            monkeypatch.setattr(pd.DataFrame, "resample", _cnt)
            try:
                for k in range(16):
                    j = 27_000 + 15 * k
                    out = data.get_bars(ix[j].to_pydatetime(), 3, timestep="15min")
                    assert list(out.index) == list(ix[j - 45 : j : 15]) and out["volume"].tolist() == [1845] * 3
                assert len(scans) == 1, (cow, scans)
                data.df.at[ix[j - 1], "volume"] = 500
                out_mut = data.get_bars(ix[j].to_pydatetime(), 3, timestep="15min")
                assert int(out_mut["volume"].iloc[-1]) == 2222
            finally:
                monkeypatch.setattr(pd.DataFrame, "resample", orig_resample)

    # 2. Shifting live df.index forward/backward invalidates cached labels (never leaks future close 888)
    for kind in ("float64", "Float64", "float64[pyarrow]", "Int64"):
        for offset in (1, -1):
            ix = pd.date_range("2025-05-05 09:30", periods=390, freq="min", tz="America/New_York")
            px = np.arange(len(ix), dtype=float) + 100.0
            raw = pd.DataFrame(
                {"open": px, "high": px + 1.0, "low": px - 1.0, "close": px + 0.5, "volume": 123.0, "bid": px - 0.1, "ask": px + 0.1},
                index=ix,
            )
            raw.loc[ix[179], ["high", "close"]] = [900.0, 888.0]
            if kind != "float64":
                raw["volume"] = raw["volume"].astype(kind)
            d = Data(btc, raw, timestep="minute", quote=usd)
            d._native_timestep_quantity = 1
            d._native_timestep_unit = "minute"
            d.repair_times_and_fill(d.df.index)
            ds = PandasDataBacktesting(
                datetime_start=ix[0].to_pydatetime(),
                datetime_end=ix[-1].to_pydatetime(),
                pandas_data={btc: d},
                show_progress_bar=False,
            )
            b = BacktestingBroker(data_source=ds)

            class _DummyS(Strategy):
                def initialize(self):
                    self.sleeptime = "1M"

                def on_trading_iteration(self):
                    pass

            s = _DummyS(broker=b)
            s.initialize()
            s._set_cash_position(100_000.0)
            live = next(obj for obj in ds._data_store.values() if obj.asset == btc)
            b._update_datetime(ix[165].to_pydatetime())
            assert float(s.get_historical_prices(btc, 3, timestep="15min", quote=usd).df["close"].iloc[-1]) == 264.5
            live.df.index = live.df.index + pd.Timedelta(minutes=offset)
            now = ix[180]
            b._update_datetime(now.to_pydatetime())
            got = s.get_historical_prices(btc, 3, timestep="15min", quote=usd).df
            expected = live.df.loc[live.df.index < now, "close"].resample("15min").last().tail(3)
            assert got.index.equals(expected.index) and got["close"].tolist() == expected.tolist(), (kind, offset)

    # 3. After-close (17:00 ET) native minute stock market & limit orders defer to next 09:30 open
    class _NativeDS(PandasDataBacktesting):
        def _pad_data_to_calendar(self, *args, **kwargs):
            return None

    ny = "America/New_York"
    left = pd.date_range("2025-05-05 14:54", periods=66, freq="min", tz=ny).append(
        pd.date_range("2025-05-05 16:00", periods=65, freq="min", tz=ny)
    )
    clock = left.append(pd.date_range("2025-05-06 09:26", periods=21, freq="min", tz=ny))
    stk = Asset("AAPL")
    for order_kind in ("market", "limit"):
        raw_s = pd.DataFrame(
            {"open": 165.0, "high": 165.5, "low": 164.97, "close": 165.05, "volume": 123.0},
            index=clock,
        )
        raw_s.at[clock[65], "low"] = 164.20
        raw_s.at[clock[135], "open"] = 165.41
        observed = raw_s.drop(clock[66:135])
        d_stk = Data(stk, observed, timestep="minute", quote=usd)
        d_stk._native_timestep_quantity = 1
        d_stk._native_timestep_unit = "minute"
        d_stk.repair_times_and_fill(d_stk.df.index)
        peer = Data(Asset("SPY"), raw_s.copy(), timestep="minute", quote=usd)
        fills = []

        class _AfterCloseStrat(Strategy):
            def initialize(self):
                self.sleeptime = "1M"
                self.set_market("24/7")

            def on_trading_iteration(self):
                if pd.Timestamp(self.get_datetime()) != clock[126]:
                    return
                kw = {} if order_kind == "market" else {"limit_price": 164.40}
                self.submit_order(self.create_order(stk, 1, "buy", quote=usd, **kw))

            def on_filled_order(self, position, order, price, quantity, multiplier):
                fills.append((pd.Timestamp(self.get_datetime()), float(price)))

        cwd = os.getcwd()
        run_d = tmp_path / f"r19_after_{order_kind}"
        run_d.mkdir(parents=True, exist_ok=True)
        try:
            os.chdir(run_d)
            _AfterCloseStrat.run_backtest(
                _NativeDS,
                clock[123].to_pydatetime(),
                clock[142].to_pydatetime(),
                pandas_data=[d_stk, peer],
                budget=1_000_000.0,
                benchmark_asset=None,
                risk_free_rate=0.0,
                analyze_backtest=False,
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                save_stats_file=False,
                show_progress_bar=False,
                quiet_logs=True,
            )
        finally:
            os.chdir(cwd)
        if order_kind == "limit":
            assert not fills, fills
        else:
            assert len(fills) == 1 and fills[0][0] == clock[135] and abs(fills[0][1] - 165.41) < 1e-6, fills


def test_r20_inplace_backing_timestamp_mutation_never_reads_forming_bar():
    """Round 20 regression: Mutating a DataFrame's backing DatetimeIndex int64 buffer in place
    (across ns/us/ms/s units, Copy-on-Write modes, same-time and advancing clocks, and both
    native 1m and 15m resampled history) must invalidate cached row positions and never leak
    a forming candle's close."""
    ny = "America/New_York"
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    unit_scales = {"ns": 1, "us": 1_000, "ms": 1_000_000, "s": 1_000_000_000}

    for cow in (False, True):
        with pd.option_context("mode.copy_on_write", cow):
            for unit, div in unit_scales.items():
                ix = pd.date_range("2025-05-05 09:30", periods=390, freq="min", tz=ny)
                px = np.arange(len(ix), dtype=float) + 100.0
                for step in ("minute", "15min"):
                    for same_time in (False, True):
                        raw = pd.DataFrame(
                            {
                                "open": px.copy(),
                                "high": px + 1.0,
                                "low": px - 1.0,
                                "close": px + 0.5,
                                "volume": pd.array([123] * len(ix), dtype="Int64"),
                                "bid": px - 0.1,
                                "ask": px + 0.1,
                            },
                            index=ix,
                        )
                        raw.loc[ix[179], ["high", "close"]] = [900.0, 888.0]
                        d = Data(btc, raw, timestep="minute", quote=usd)
                        d._native_timestep_quantity = 1
                        d._native_timestep_unit = "minute"
                        d.repair_times_and_fill(d.df.index)
                        d.df.index = d.df.index.as_unit(unit).copy(deep=True)
                        ticks = d.df.index.asi8
                        assert np.shares_memory(ticks, d.df.index.asi8)
                        first_idx = 180 if same_time else 165
                        first_out = d.get_bars(ix[first_idx].to_pydatetime(), 3, timestep=step)
                        if same_time:
                            assert float(first_out["close"].iloc[-1]) == 888.0
                        # Shift live backing timestamps +1 minute in place; row 179 is now 12:30 (forming at 12:30).
                        ticks[:] += pd.Timedelta(minutes=1).value // div
                        got = d.get_bars(ix[180].to_pydatetime(), 3, timestep=step)
                        assert got.index[-1] < ix[180], (cow, unit, step, same_time, got.index[-1])
                        assert float(got["close"].iloc[-1]) == 278.5, (cow, unit, step, same_time, got["close"].iloc[-1])


def test_r21_interior_timestamp_mutation_advancing_cursor_no_numpy_truthiness_error():
    """Round 21 regression: Moving an interior timestamp in place with unchanged endpoints on
    both large (>50,000 rows, no iter_index_dict) and small frames with mid-minute timestamps
    must refresh `_index_values_ns` cleanly without raising NumPy truthiness ValueError."""
    ny = "America/New_York"
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

    # 1. >50,000 rows (monotonic cursor path, no iter_index_dict) with unchanged endpoints
    ix_big = pd.date_range("2025-05-05 09:30", periods=50_002, freq="min", tz=ny).delete(181)
    df_big = pd.DataFrame(
        {"open": 100.0, "high": 111.0, "low": 90.0, "close": 102.0, "volume": 123.0},
        index=ix_big,
    )
    d_big = Data(btc, df_big, timestep="minute", quote=usd)
    d_big._native_timestep_quantity = 1
    d_big._native_timestep_unit = "minute"
    d_big.repair_times_and_fill(d_big.df.index)
    d_big.df.index = ix_big.as_unit("us").copy(deep=True)
    assert d_big.get_bars(ix_big[179].to_pydatetime(), 3, timestep="minute").index[-1] == ix_big[178]
    d_big.df.index.asi8[180] += 60_000_000
    out_big = d_big.get_bars(ix_big[180].to_pydatetime(), 3, timestep="minute")
    assert list(out_big.index) == list(ix_big[177:180])

    # 2. 390-row frame with mid-minute read (12:30:05) after interior +10s move across all units
    for unit, scale in (("ns", 10**9), ("us", 10**6), ("ms", 10**3), ("s", 1)):
        ix = pd.date_range("2025-05-05 09:30", periods=390, freq="min", tz=ny)
        df = pd.DataFrame(
            {"open": 100.0, "high": 111.0, "low": 90.0, "close": 102.0, "volume": 123.0},
            index=ix,
        )
        d = Data(btc, df, timestep="minute", quote=usd)
        d._native_timestep_quantity = 1
        d._native_timestep_unit = "minute"
        d.repair_times_and_fill(d.df.index)
        d.df.index = ix.as_unit(unit).copy(deep=True)
        assert list(d.get_bars(ix[179].to_pydatetime(), 3, timestep="minute").index) == list(ix[176:179])
        d.df.index.asi8[180] += 10 * scale
        now = (ix[180] + pd.Timedelta(seconds=5)).to_pydatetime()
        out = d.get_bars(now, 3, timestep="minute")
        assert list(out.index) == list(ix[177:180]) and d.get_iter_count(now) == 179


def test_pr1449_live_ibkr_position_matching_cadence_cache_bid_ask_and_expiry_cutoff():
    """Verify the 4 surgical PR #1449 safety + performance fixes:
    1. Live brokers match unscoped IBKR futures positions when orders carry quote/exchange,
       while BacktestingBroker retains strict (quote, exchange) isolation.
    2. _causal_bar_length_ns_at hits _causal_bar_obs_cache 100% on repeated reads for bool
       and nullable boolean bar_is_observed, while invalidating on cell and column edits.
    3. _between_run_series preserves bid/ask when rebuilding live_lines after df replacement.
    4. Futures expiration settlement converts Python datetime cutoff to pd.Timestamp so
       multi-minute bars still forming at cutoff are not leaked as closed.
    """
    from datetime import date
    from types import SimpleNamespace

    from lumibot.backtesting.backtesting_broker import BacktestingBroker
    from lumibot.brokers.interactive_brokers import InteractiveBrokers
    from lumibot.entities import Order, Position

    exp = date(2025, 3, 21)
    mes = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=exp, multiplier=5)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    eur = Asset("EUR", asset_type=Asset.AssetType.FOREX)

    # 1a. Live IBKR broker (IS_BACKTESTING_BROKER=False): tracked position omits quote/exchange.
    live_broker = InteractiveBrokers.__new__(InteractiveBrokers)
    assert not getattr(live_broker, "IS_BACKTESTING_BROKER", False)
    live_broker.data_source = SimpleNamespace(exchange=None)
    tracked_long = Position("strat", mes, 2)  # quote=None, exchange=None (live IBKR parser output)
    live_broker._filled_positions = [tracked_long]

    sell_cme = Order("strat", mes, 1, Order.OrderSide.SELL, quote=usd, exchange="CME")
    assert live_broker._position_for_order(sell_cme) is tracked_long

    # Live broker with explicit CME position still isolates distinct explicit EUREX order.
    tracked_cme = Position("strat", mes, 2)
    tracked_cme.quote = usd
    tracked_cme.exchange = "CME"
    live_broker._filled_positions = [tracked_cme]
    assert live_broker._position_for_order(Order("strat", mes, 1, Order.OrderSide.SELL, quote=usd, exchange="EUREX")) is None
    assert live_broker._position_for_order(Order("strat", mes, 1, Order.OrderSide.SELL, quote=eur, exchange="CME")) is None
    assert live_broker._position_for_order(Order("strat", mes, 1, Order.OrderSide.SELL)) is tracked_cme

    # 1b. BacktestingBroker (IS_BACKTESTING_BROKER=True): strict (quote, exchange) isolation preserved.
    bt_broker = BacktestingBroker.__new__(BacktestingBroker)
    bt_broker.IS_BACKTESTING_BROKER = True
    bt_broker.data_source = SimpleNamespace(exchange=None)
    bt_broker._filled_positions = [tracked_long]
    assert bt_broker._position_for_order(sell_cme) is None
    assert bt_broker._position_for_order(Order("strat", mes, 1, Order.OrderSide.SELL, quote=usd)) is tracked_long

    # 2. _causal_bar_length_ns_at cadence cache hits 19/19 and invalidates on cell/column edits.
    ny = "America/New_York"
    ix5 = pd.date_range("2025-01-02 09:30", periods=50, freq="5min", tz=ny)
    for dtype_name in ("bool", "boolean"):
        df5 = pd.DataFrame(
            {
                "open": np.arange(50, dtype=float) + 100.0,
                "high": np.arange(50, dtype=float) + 101.0,
                "low": np.arange(50, dtype=float) + 99.0,
                "close": np.arange(50, dtype=float) + 100.5,
                "volume": np.ones(50),
                "bar_is_observed": (
                    pd.array([True] * 50, dtype="boolean") if dtype_name == "boolean" else np.ones(50, dtype=bool)
                ),
                "bar_timestamp": ix5,
            },
            index=ix5,
        )
        d5 = Data(mes, df5, timestep="minute", quote=usd)
        d5._has_calendar_padding = True
        prev_cache = None
        hits = 0
        for i in range(20):
            assert d5._causal_bar_length_ns_at(ix5[10 + i]) == 5 * 60 * 1_000_000_000
            cur_cache = d5._causal_bar_obs_cache
            if prev_cache is not None and cur_cache is prev_cache:
                hits += 1
            prev_cache = cur_cache
        assert hits == 19, (dtype_name, hits)

        before_cell = d5._causal_bar_obs_cache
        d5.df.at[ix5[5], "bar_is_observed"] = False
        d5._causal_bar_length_ns_at(ix5[25])
        assert d5._causal_bar_obs_cache is not before_cell, dtype_name

        before_col = d5._causal_bar_obs_cache
        d5.df["bar_is_observed"] = np.ones(50, dtype=bool)
        d5._causal_bar_length_ns_at(ix5[25])
        assert d5._causal_bar_obs_cache is not before_col, dtype_name

    # 3. _between_run_series preserves bid/ask when rebuilding live_lines after DataFrame replacement.
    ix_q = pd.date_range("2025-01-02 09:30", periods=5, freq="1min", tz=ny)
    df_init = pd.DataFrame(
        {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 10.0},
        index=ix_q,
    )
    stock = Asset("SPY")
    d_q = Data(stock, df_init, timestep="minute", quote=usd)
    d_q.repair_times_and_fill(ix_q)
    # Replace d_q.df with a frame carrying bid/ask so datalines are stale against df.
    d_q.df = pd.DataFrame(
        {
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.0,
            "volume": 10.0,
            "bid": [99.8, 99.9, 100.0, 100.1, 100.2],
            "ask": [100.0, 100.1, 100.2, 100.3, 100.4],
        },
        index=ix_q,
    )
    ds_q = SimpleNamespace(
        _data_store={(stock, usd): d_q},
        _data_store_revision=1,
        _timestep="minute",
        find_asset_in_data_store=lambda asset, quote, timestep=None: (stock, usd),
    )
    bt_q = BacktestingBroker.__new__(BacktestingBroker)
    bt_q.data_source = ds_q
    bt_q._between_run_series_keys = {}
    ord_q = Order("strat", stock, 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=99.85, quote=usd)
    series_out = bt_q._between_run_bar_arrays(ord_q)
    assert series_out is not None
    _, _, live_lines = series_out
    assert "bid" in live_lines and "ask" in live_lines
    assert float(live_lines["bid"].dataline[0]) == 99.8
    assert float(live_lines["ask"].dataline[0]) == 100.0

    # 4. Expiry settlement converts Python datetime cutoff to pd.Timestamp on undeclared 5m history.
    ix_exp = pd.date_range("2025-03-21 09:30", periods=4, freq="5min", tz=ny)
    df_exp = pd.DataFrame(
        {
            "open": [5000.0, 5010.0, 5020.0, 5030.0],
            "high": [5005.0, 5015.0, 5025.0, 5035.0],
            "low": [4995.0, 5005.0, 5015.0, 5025.0],
            "close": [5002.0, 5012.0, 5022.0, 5999.0],  # 09:45 5m bar closes at 09:50 (still forming at 09:47!)
            "volume": [10.0] * 4,
        },
        index=ix_exp,
    )
    ds_exp = SimpleNamespace(
        _data_store={},
        exchange="CME",
        get_historical_prices=lambda asset, length, timestep="minute", **kw: SimpleNamespace(df=df_exp),
    )
    bt_exp = BacktestingBroker.__new__(BacktestingBroker)
    bt_exp.data_source = ds_exp
    # Cutoff = 2025-03-21 09:47 ET as plain Python datetime (09:45 5m bar closes at 09:50, so 09:40 -> 5022.0 must win, NOT 5999.0!).
    cutoff_py_dt = (ix_exp[3] + pd.Timedelta(minutes=2)).to_pydatetime()
    ds_exp.get_datetime = lambda: cutoff_py_dt
    bt_exp.get_last_price = lambda *a, **kw: None
    pos_exp = Position("strat", mes, 1)
    pos_exp.quote = usd
    pos_exp.exchange = "CME"
    settle_px = bt_exp._get_futures_settlement_price(mes, pos_exp, SimpleNamespace(name="strat"))
    assert settle_px == 5022.0, f"Expected closed 09:40 bar 5022.0 (5m delta), got {settle_px}"
