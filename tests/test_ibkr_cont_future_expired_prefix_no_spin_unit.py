"""Regression tests for continuous futures backtests with unresolvable expired roll segments.

When a multi-year `cont_future` backtest starts earlier than the earliest contract month
whose conid IBKR can resolve (e.g., 3-year `NQ`/`ES`/`GC`/`MNQ`/`MES` run starting in
Dec 2023 when expired 2023-2024 contracts are in TWS identity cooldown while Dec 2024+
contracts resolve cleanly):

1. Unresolved expired roll-segment failures must be memoized in-process during the cooldown
   so subsequent requests do not repeatedly re-read `conids.json`, re-invoke `_resolve_conid`,
   or spam ERROR logs on every bar.
2. Once the available roll range `[earliest_resolvable_start, backtest_end]` is loaded,
   both `RoutedBacktestingPandas` and `InteractiveBrokersRESTBacktesting` must treat the
   series as loaded instead of re-prefetching and re-reading every parquet file on every
   pre-history bar.
3. Genuine end-of-window underfills must still fail coverage checks so incomplete tails are
   never falsely treated as fully loaded.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.entities import Asset
from lumibot.tools import ibkr_helper
from lumibot.tools.ibkr_history_health import reset_ibkr_history_health_for_testing


class _CountingCache:
    enabled = False

    def __init__(self) -> None:
        self.ensure_calls: list[Path] = []
        self.update_calls: list[Path] = []

    def ensure_local_file(self, path, payload=None):
        self.ensure_calls.append(Path(path))

    def on_local_update(self, path, payload=None):
        self.update_calls.append(Path(path))


def _make_contract_bars(start_utc: datetime, end_utc: datetime, *, freq: str = "1min", base_price: float = 20000.0) -> pd.DataFrame:
    # Generate compact representative bars spanning [start_utc, end_utc] including boundary points.
    # Keep row counts small for fast deterministic tests while covering the exact start/end edges.
    start_ny = pd.Timestamp(start_utc).tz_convert(LUMIBOT_DEFAULT_PYTZ)
    end_ny = pd.Timestamp(end_utc).tz_convert(LUMIBOT_DEFAULT_PYTZ)
    if freq == "1min":
        # Anchor start, end, and daily markers + a dense minute slice near the start so
        # get_bars(length=600) works cleanly after the earliest contract starts.
        head = pd.date_range(start_ny, min(end_ny, start_ny + pd.Timedelta(minutes=700)), freq="1min")
        mid = pd.date_range(start_ny, end_ny, freq="6h")
        tail = pd.date_range(max(start_ny, end_ny - pd.Timedelta(minutes=30)), end_ny, freq="1min")
        idx = head.union(mid).union(tail).sort_values()
    else:
        idx = pd.date_range(start_ny, end_ny, freq=freq)
    if idx.empty:
        return pd.DataFrame()
    px = base_price + pd.Series(range(len(idx)), index=idx, dtype="float64") * 0.25
    return pd.DataFrame(
        {
            "open": px,
            "high": px + 1.0,
            "low": px - 1.0,
            "close": px + 0.5,
            "volume": 100.0,
        },
        index=idx,
    )


def _setup_expired_prefix_env(monkeypatch, tmp_path, *, symbol: str = "NQ", exchange: str = "CME", cutoff_date: date = date(2024, 12, 1)):
    """Configure real conids.json + real negative TWS cooldown for contracts expiring before `cutoff_date`."""
    reset_ibkr_history_health_for_testing()
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {symbol: exchange})
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)
    # Synthetic fixture parquets hold compact anchor rows instead of 700k 1-minute rows;
    # bypass interior gap repair so the test isolates the expired-prefix roll spin-loop.
    monkeypatch.setattr(ibkr_helper, "_repair_futures_minute_gaps", lambda df_cache, **kw: df_cache)

    cache = _CountingCache()
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: cache)

    # Populate conids.json ONLY for contracts expiring on/after cutoff_date (Dec 2024..Dec 2026),
    # and populate the 15-minute TWS identity cooldown in _NEGATIVE_CONID_CACHE for earlier contracts.
    from lumibot.tools import futures_roll

    asset = Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE)
    full_start = datetime(2023, 11, 15, tzinfo=timezone.utc)
    full_end = datetime(2026, 12, 10, 21, 0, tzinfo=timezone.utc)
    schedule = futures_roll.build_roll_schedule(asset, full_start, full_end, year_digits=2)

    conids: dict[str, int] = {}
    neg_cache: dict[str, dict] = {}
    now_ts = time.time()
    next_conid = 700_000_000
    expired_contracts: list[str] = []
    resolved_segments: list[tuple[str, date, datetime, datetime]] = []

    for contract_symbol, seg_start, seg_end in schedule:
        year, month = ibkr_helper._parse_contract_year_month(contract_symbol)
        expiration = ibkr_helper._contract_expiration_date(symbol, year=year, month=month)
        exp_str = expiration.strftime("%Y%m%d")
        if expiration < cutoff_date:
            expired_contracts.append(contract_symbol)
            neg_key = ibkr_helper.IbkrConidKey("future", symbol, "", exchange, exp_str).to_key()
            neg_cache[neg_key] = {
                "ts": now_ts,
                "reason": "tws_identity_retry_15m",
                "message": "partial_history: contract_identity_not_found; retry after 15 minutes or registry recovery",
            }
        else:
            next_conid += 1
            conids[ibkr_helper.IbkrConidKey("future", symbol, "", exchange, exp_str).to_key()] = next_conid
            conids[ibkr_helper.IbkrConidKey("future", symbol, "USD", exchange, exp_str).to_key()] = next_conid
            resolved_segments.append((contract_symbol, expiration, ibkr_helper._to_utc(seg_start), ibkr_helper._to_utc(seg_end)))

    conids_path = tmp_path / "ibkr" / "conids.json"
    conids_path.parent.mkdir(parents=True, exist_ok=True)
    conids_path.write_text(json.dumps(conids), encoding="utf-8")
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", neg_cache)

    # Never allow remote downloader calls during this unit test.
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kwargs: pytest.fail(f"Unexpected remote downloader call: {kwargs}"),
    )

    # Write real parquet caches for each resolved contract segment so recursive get_price_data
    # exercises the actual parquet cache path.
    parquet_reads = {"count": 0}
    real_read_cache = ibkr_helper._read_cache_frame_with_legacy_name

    def counting_read_cache(cache_file, timestep):
        parquet_reads["count"] += 1
        return real_read_cache(cache_file, timestep)

    monkeypatch.setattr(ibkr_helper, "_read_cache_frame_with_legacy_name", counting_read_cache)

    for contract_symbol, expiration, seg_start, seg_end in resolved_segments:
        seg_asset = Asset(symbol, asset_type=Asset.AssetType.FUTURE, expiration=expiration)
        cache_file = ibkr_helper._cache_file_for(
            asset=seg_asset,
            quote=Asset("USD", asset_type=Asset.AssetType.FOREX),
            timestep="minute",
            exchange=exchange,
            source="Trades",
            include_after_hours=True,
        )
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        seg_df = _make_contract_bars(
            seg_start - timedelta(minutes=5),
            seg_end + timedelta(minutes=5),
            freq="1min",
        )
        seg_df.to_parquet(cache_file)

    return cache, parquet_reads, expired_contracts, resolved_segments


@pytest.mark.parametrize(
    "symbol,exchange",
    [
        ("NQ", "CME"),
        ("ES", "CME"),
        ("GC", "COMEX"),
        ("MNQ", "CME"),
        ("MES", "CME"),
        ("CL", "NYMEX"),
    ],
)
def test_routed_cont_future_3yr_expired_prefix_prefetches_once_without_spin_loop(
    monkeypatch, tmp_path, caplog, symbol, exchange
):
    """3-year cont_future backtest starting before earliest resolvable contract must not spin per bar."""
    cache, parquet_reads, expired_contracts, resolved_segments = _setup_expired_prefix_env(
        monkeypatch, tmp_path, symbol=symbol, exchange=exchange
    )
    assert len(expired_contracts) >= 3, f"Expected >=3 expired 2023-2024 segments for {symbol}"
    assert len(resolved_segments) >= 4, f"Expected >=4 resolved 2024-2026 segments for {symbol}"

    start = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2023, 12, 1, 9, 30))
    end = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2026, 12, 10, 16, 0))
    router = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=end,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
        config={"backtesting_data_routing": {"default": "ibkr", "futures": "ibkr"}},
    )
    router.load_data()

    asset = Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    price_data_calls = {"count": 0}
    orig_get_price_data = ibkr_helper.get_price_data

    def wrapped_get_price_data(**kwargs):
        if getattr(kwargs.get("asset"), "asset_type", None) == Asset.AssetType.CONT_FUTURE:
            price_data_calls["count"] += 1
        return orig_get_price_data(**kwargs)

    monkeypatch.setattr(ibkr_helper, "get_price_data", wrapped_get_price_data)

    caplog.set_level(logging.WARNING, logger="lumibot.tools.ibkr_helper")

    # Simulate 30 bars in the unresolvable 2023-12-01 prefix window.
    t0 = time.perf_counter()
    for step in range(30):
        router._datetime = start + timedelta(minutes=step)
        bars = router.get_historical_prices(asset, length=600, timestep="minute", quote=quote)
        assert bars is None or bars.df.empty
    elapsed_prefix = time.perf_counter() - t0

    # Must prefetch ONCE, never spin on every bar!
    assert price_data_calls["count"] == 1, (
        f"{symbol}: expected 1 cont_future prefetch across 30 pre-history bars, got {price_data_calls['count']}"
    )
    assert parquet_reads["count"] == len(resolved_segments), (
        f"{symbol}: expected {len(resolved_segments)} parquet reads total, got {parquet_reads['count']}"
    )
    conids_ensures = [p for p in cache.ensure_calls if p.name == "conids.json"]
    assert len(conids_ensures) <= len(expired_contracts) + len(resolved_segments), (
        f"{symbol}: conids.json should not be re-checked on every bar; got {len(conids_ensures)} calls"
    )
    error_logs = [r for r in caplog.records if r.levelno >= logging.ERROR and "roll segment conid resolution failed" in r.getMessage()]
    assert 1 <= len(error_logs) <= len(expired_contracts), (
        f"{symbol}: expected each expired segment error logged once (<= {len(expired_contracts)}), got {len(error_logs)}"
    )
    warning_logs = [
        r for r in caplog.records
        if r.levelno == logging.WARNING and "earliest" in r.getMessage().lower()
    ]
    assert len(warning_logs) == 1, (
        f"{symbol}: expected a single clear warning naming the earliest available contract date, got {len(warning_logs)}"
    )
    assert elapsed_prefix < 5.0, f"{symbol}: 30 pre-history bars took {elapsed_prefix:.2f}s (spin-loop)"

    # Once the simulation advances into the resolvable 2025 window, bars must be served from memory
    # with ZERO additional get_price_data / parquet reads!
    first_resolved_start = resolved_segments[0][2].astimezone(LUMIBOT_DEFAULT_PYTZ)
    router._datetime = first_resolved_start + timedelta(minutes=650)
    post_bars = router.get_historical_prices(asset, length=600, timestep="minute", quote=quote)
    assert post_bars is not None and len(post_bars.df) >= 600
    assert price_data_calls["count"] == 1
    assert parquet_reads["count"] == len(resolved_segments)


def test_ibkr_rest_cont_future_3yr_expired_prefix_prefetches_once_without_spin_loop(monkeypatch, tmp_path, caplog):
    """InteractiveBrokersRESTBacktesting must also prefetch once and serve pre-history bars in O(1)."""
    cache, parquet_reads, expired_contracts, resolved_segments = _setup_expired_prefix_env(
        monkeypatch, tmp_path, symbol="NQ", exchange="CME"
    )
    start = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2023, 12, 1, 9, 30))
    end = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2026, 12, 10, 16, 0))
    ds = InteractiveBrokersRESTBacktesting(
        datetime_start=start,
        datetime_end=end,
        exchange="CME",
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )

    asset = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    price_data_calls = {"count": 0}
    orig_get_price_data = ibkr_helper.get_price_data

    def wrapped_get_price_data(**kwargs):
        if getattr(kwargs.get("asset"), "asset_type", None) == Asset.AssetType.CONT_FUTURE:
            price_data_calls["count"] += 1
        return orig_get_price_data(**kwargs)

    monkeypatch.setattr(ibkr_helper, "get_price_data", wrapped_get_price_data)
    caplog.set_level(logging.WARNING, logger="lumibot.tools.ibkr_helper")

    for step in range(30):
        ds._update_datetime(start + timedelta(minutes=step))
        bars = ds.get_historical_prices(asset, length=600, timestep="minute", quote=quote)
        assert bars is None or bars.df.empty
        assert ds.get_last_price(asset, quote=quote) is None

    assert price_data_calls["count"] == 1, f"Expected 1 prefetch, got {price_data_calls['count']}"
    assert parquet_reads["count"] == len(resolved_segments)

    # Verify post-cutoff history serves directly from memory without re-prefetching.
    first_resolved_start = resolved_segments[0][2].astimezone(LUMIBOT_DEFAULT_PYTZ)
    ds._update_datetime(first_resolved_start + timedelta(minutes=650))
    post_bars = ds.get_historical_prices(asset, length=600, timestep="minute", quote=quote)
    assert post_bars is not None and len(post_bars.df) >= 600
    assert price_data_calls["count"] == 1
    assert parquet_reads["count"] == len(resolved_segments)


def test_ibkr_helper_direct_pre_history_window_memoizes_unresolved_roll_segments(monkeypatch, tmp_path, caplog):
    """Repeated direct calls for a window before the earliest resolvable contract stay O(1) with no log spam."""
    cache, _, expired_contracts, _ = _setup_expired_prefix_env(
        monkeypatch, tmp_path, symbol="NQ", exchange="CME"
    )
    asset = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    resolve_calls = {"count": 0}
    orig_resolve = ibkr_helper._resolve_conid

    def counting_resolve(**kwargs):
        resolve_calls["count"] += 1
        return orig_resolve(**kwargs)

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", counting_resolve)
    caplog.set_level(logging.ERROR, logger="lumibot.tools.ibkr_helper")

    t0 = time.perf_counter()
    for step in range(50):
        req_start = datetime(2023, 12, 1, 9, 30, tzinfo=timezone.utc) + timedelta(minutes=step)
        req_end = req_start + timedelta(minutes=60)
        df = ibkr_helper.get_price_data(
            asset=asset,
            quote=quote,
            timestep="minute",
            start_dt=req_start,
            end_dt=req_end,
            exchange="CME",
        )
        assert df.empty
    elapsed = time.perf_counter() - t0

    # NQZ23 (and NQH24 if spanned) should each only be attempted ONCE across all 50 calls.
    assert resolve_calls["count"] <= 2, f"Expected <=2 _resolve_conid attempts, got {resolve_calls['count']}"
    conids_ensures = [p for p in cache.ensure_calls if p.name == "conids.json"]
    assert len(conids_ensures) <= 2, f"Expected <=2 conids.json checks, got {len(conids_ensures)}"
    assert len(caplog.records) <= 3, f"Expected bounded error logging, got {len(caplog.records)} records"
    assert elapsed < 1.0, f"50 pre-history direct calls took {elapsed:.3f}s"


def test_frame_covers_requested_window_still_rejects_underfilled_tail_with_unresolved_prefix():
    """An unresolved prefix must never mask a genuine missing tail at the end of the backtest."""
    asset = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
    start_dt = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2023, 12, 1, 9, 30))
    earliest = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2024, 12, 9, 0, 0))
    end_dt = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2026, 12, 10, 16, 0))

    # Frame starts at the earliest resolvable segment, but stops a full year too early!
    truncated_end = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 12, 10, 16, 0))
    df = _make_contract_bars(earliest.astimezone(timezone.utc), truncated_end.astimezone(timezone.utc))
    df.attrs["ibkr_cont_future_earliest_resolvable_start"] = earliest.astimezone(timezone.utc).isoformat()

    assert ibkr_helper.frame_covers_requested_window(
        df,
        asset=asset,
        timestep="minute",
        start_dt=start_dt,
        end_dt=end_dt,
    ) is False
