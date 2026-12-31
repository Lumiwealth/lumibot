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


def _setup_expired_prefix_env(
    monkeypatch,
    tmp_path,
    *,
    symbol: str = "NQ",
    exchange: str = "CME",
    cutoff_date: date = date(2024, 12, 1),
    full_start: datetime = datetime(2023, 11, 15, tzinfo=timezone.utc),
    full_end: datetime = datetime(2026, 12, 10, 21, 0, tzinfo=timezone.utc),
):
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


def test_ibkr_rest_auto_expiry_future_prefetches_from_datetime_start_when_accessed_mid_run(monkeypatch, tmp_path):
    """Asset(asset_type='future', expiration=None, auto_expiry='auto') must prefetch from
    datetime_start (matching RoutedBacktestingPandas), not end_dt - 7d, even when first
    accessed weeks into the backtest."""
    start = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 1, 2, 9, 30))
    end = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 4, 1, 16, 0))
    ds = InteractiveBrokersRESTBacktesting(
        datetime_start=start,
        datetime_end=end,
        exchange="CME",
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    # Jump 30 days into the run before first access.
    mid_run = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 2, 15, 10, 0))
    ds._update_datetime(mid_run)

    captured_starts: list[datetime] = []

    def fake_get_price_data(**kwargs):
        captured_starts.append(kwargs["start_dt"])
        return _make_contract_bars(
            start.astimezone(timezone.utc) - timedelta(days=2),
            end.astimezone(timezone.utc),
        )

    monkeypatch.setattr(ibkr_helper, "get_price_data", fake_get_price_data)
    asset = Asset("NQ", asset_type=Asset.AssetType.FUTURE, auto_expiry=Asset.AutoExpiry.AUTO)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    bars = ds.get_historical_prices(asset, length=60, timestep="minute", quote=quote)
    assert bars is not None and len(bars.df) >= 60
    assert len(captured_starts) == 1
    assert pd.Timestamp(captured_starts[0]).tz_convert("UTC") <= pd.Timestamp(start).tz_convert("UTC"), (
        f"Expected prefetch_start <= datetime_start ({start}), got {captured_starts[0]}"
    )


@pytest.mark.parametrize("timestep", ["hour", "day"])
def test_routed_cont_future_expired_prefix_no_spin_for_hour_and_day_cadences(monkeypatch, tmp_path, timestep):
    """Expired leading roll contracts must not spin for hour or day timesteps either."""
    cache, parquet_reads, expired_contracts, resolved_segments = _setup_expired_prefix_env(
        monkeypatch, tmp_path, symbol="NQ", exchange="CME"
    )
    # Also write matching hour/day parquets for resolved segments (IBKR derives futures day bars from hour bars).
    cadences_to_seed = [("hour", "60min")] if timestep == "hour" else [("hour", "60min"), ("day", "1D")]
    for _contract_sym, exp, seg_start, seg_end in resolved_segments:
        for seed_ts, freq in cadences_to_seed:
            idx = pd.date_range(seg_start - timedelta(days=2), seg_end + timedelta(days=2), freq=freq, tz="UTC")
            df_cadence = pd.DataFrame(
                {"open": 20000.0, "high": 20010.0, "low": 19990.0, "close": 20005.0, "volume": 500.0},
                index=idx,
            )
            p = ibkr_helper._cache_file_for(
                asset=Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=exp),
                quote=Asset("USD", asset_type=Asset.AssetType.FOREX),
                timestep=seed_ts,
                exchange="CME",
                source="Trades",
                include_after_hours=True,
            )
            p.parent.mkdir(parents=True, exist_ok=True)
            df_cadence.to_parquet(p)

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

    asset = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    price_data_calls = {"count": 0}
    orig_get_price_data = ibkr_helper.get_price_data

    def wrapped_get_price_data(**kwargs):
        if getattr(kwargs.get("asset"), "asset_type", None) == Asset.AssetType.CONT_FUTURE:
            price_data_calls["count"] += 1
        return orig_get_price_data(**kwargs)

    monkeypatch.setattr(ibkr_helper, "get_price_data", wrapped_get_price_data)

    delta = timedelta(hours=1) if timestep == "hour" else timedelta(days=1)
    for step in range(20):
        router._datetime = start + delta * step
        bars = router.get_historical_prices(asset, length=20, timestep=timestep, quote=quote)
        assert bars is None or bars.df.empty

    assert price_data_calls["count"] == 1, (
        f"timestep={timestep}: expected 1 prefetch across 20 pre-history bars, got {price_data_calls['count']}"
    )


def test_ibkr_rest_last_price_before_historical_prices_does_not_spin_on_expired_prefix(monkeypatch, tmp_path):
    """Calling get_last_price() before get_historical_prices(length=600) on a CONT_FUTURE with
    expired leading contracts must stay O(1) (at most 2 prefetches total, never per-bar spin)."""
    _setup_expired_prefix_env(monkeypatch, tmp_path, symbol="NQ", exchange="CME")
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

    for step in range(25):
        ds._update_datetime(start + timedelta(minutes=step * 5))
        assert ds.get_last_price(asset, quote=quote) is None
        bars = ds.get_historical_prices(asset, length=600, timestep="minute", quote=quote)
        assert bars is None or bars.df.empty

    # First call prefetches for get_last_price, second extends lookback for length=600, then 0 forever.
    assert price_data_calls["count"] <= 2, f"Expected <= 2 prefetches, got {price_data_calls['count']}"


def test_routed_cont_future_leading_expired_segment_with_conid_but_empty_bars_does_not_spin(
    monkeypatch, tmp_path
):
    """If an expired leading contract has a conid in conids.json but returns 0 bars from IBKR,
    the stitched frame must still anchor start coverage at the first non-empty segment so
    RoutedBacktestingPandas enters _fully_loaded_series instead of spinning per bar."""
    cache, parquet_reads, expired_contracts, resolved_segments = _setup_expired_prefix_env(
        monkeypatch, tmp_path, symbol="NQ", exchange="CME", cutoff_date=date(2024, 12, 1)
    )
    assert len(resolved_segments) >= 4

    # Remove the parquet for the FIRST resolved (already-expired) segment and make recursive
    # get_price_data return an empty DataFrame for that expired segment (simulating IBKR having
    # purged bars for an expired contract whose conid still sits in conids.json).
    first_expired_sym, first_expired_exp, _, _ = resolved_segments[0]
    second_resolved_start = resolved_segments[1][2]
    orig_get_price_data = ibkr_helper.get_price_data

    cont_calls = {"count": 0}

    def wrapped_get_price_data(**kwargs):
        a = kwargs.get("asset")
        if getattr(a, "asset_type", None) == Asset.AssetType.CONT_FUTURE:
            cont_calls["count"] += 1
        elif (
            getattr(a, "asset_type", None) == Asset.AssetType.FUTURE
            and getattr(a, "expiration", None) == first_expired_exp
        ):
            return pd.DataFrame()
        return orig_get_price_data(**kwargs)

    monkeypatch.setattr(ibkr_helper, "get_price_data", wrapped_get_price_data)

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

    asset = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    for step in range(20):
        router._datetime = start + timedelta(minutes=step)
        bars = router.get_historical_prices(asset, length=600, timestep="minute", quote=quote)
        assert bars is None or bars.df.empty

    assert cont_calls["count"] == 1, (
        f"Expected 1 prefetch even when expired segment {first_expired_sym} returned empty bars; "
        f"got {cont_calls['count']}"
    )

    # Advancing into the second resolved segment serves bars from memory with zero extra fetches.
    router._datetime = second_resolved_start.astimezone(LUMIBOT_DEFAULT_PYTZ) + timedelta(minutes=650)
    post_bars = router.get_historical_prices(asset, length=600, timestep="minute", quote=quote)
    assert post_bars is not None and len(post_bars.df) >= 600
    assert cont_calls["count"] == 1


def test_all_expired_window_empty_prefetch_does_not_spin_for_cont_future_and_auto_expiry(
    monkeypatch, tmp_path
):
    """When the ENTIRE backtest range predates IBKR's earliest retained contract (0 segments),
    both CONT_FUTURE and FUTURE(auto_expiry='auto') must short-circuit after 1 prefetch."""
    _setup_expired_prefix_env(monkeypatch, tmp_path, symbol="NQ", exchange="CME", cutoff_date=date(2024, 12, 1))
    start = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2023, 12, 1, 9, 30))
    end = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2024, 6, 1, 16, 0))
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    orig_get_price_data = ibkr_helper.get_price_data
    for asset in [
        Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE),
        Asset("NQ", asset_type=Asset.AssetType.FUTURE, auto_expiry="auto"),
    ]:
        reset_ibkr_history_health_for_testing()
        ds = InteractiveBrokersRESTBacktesting(
            datetime_start=start,
            datetime_end=end,
            exchange="CME",
            show_progress_bar=False,
            log_backtest_progress_to_file=False,
        )
        calls = {"count": 0}

        def counting_get_price_data(**kwargs):
            calls["count"] += 1
            return orig_get_price_data(**kwargs)

        monkeypatch.setattr(ibkr_helper, "get_price_data", counting_get_price_data)

        for step in range(15):
            ds._update_datetime(start + timedelta(minutes=step))
            assert ds.get_historical_prices(asset, length=600, timestep="minute", quote=quote) is None
            assert ds.get_last_price(asset, quote=quote) is None

        assert calls["count"] == 1, f"{asset}: expected 1 empty prefetch, got {calls['count']}"


@pytest.mark.parametrize("symbol", ["NQ", "MNQ", "ES", "MES", "RTY", "M2K", "YM", "MYM", "GC", "MGC", "CL", "MCL"])
def test_major_futures_expirations_2024_2028_avoid_exchange_holidays(symbol):
    """No major future's computed expiration date across 2024-2028 may land on a US exchange holiday
    (specifically Juneteenth 2026-06-19 must resolve to 2026-06-18 for CME equity-index futures)."""
    import pandas_market_calendars as mcal
    from lumibot.tools import futures_roll

    cal = mcal.get_calendar("CME_Equity")
    holidays = {pd.Timestamp(d).date() for d in cal.holidays().holidays}

    asset = Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE)
    schedule = futures_roll.build_roll_schedule(
        asset,
        datetime(2024, 1, 2, tzinfo=timezone.utc),
        datetime(2028, 12, 31, tzinfo=timezone.utc),
        year_digits=2,
    )
    assert schedule
    expirations = []
    for contract_symbol, _, _ in schedule:
        year, month = ibkr_helper._parse_contract_year_month(contract_symbol)
        exp = ibkr_helper._contract_expiration_date(symbol, year=year, month=month)
        assert exp.weekday() < 5, f"{symbol} {contract_symbol} expired on weekend {exp}"
        assert exp not in holidays, f"{symbol} {contract_symbol} expired on exchange holiday {exp}"
        expirations.append(exp)

    if symbol in {"NQ", "MNQ", "ES", "MES", "RTY", "M2K", "YM", "MYM"}:
        assert date(2026, 6, 18) in expirations, f"{symbol}: June 2026 must resolve to 2026-06-18 (Juneteenth shift)"
        assert date(2026, 6, 19) not in expirations, f"{symbol}: June 2026 must never resolve to Juneteenth 2026-06-19"
        assert date(2026, 9, 18) in expirations, f"{symbol}: normal third Friday 2026-09-18 must stay unchanged"


def test_non_expired_leading_empty_segment_does_not_falsely_shift_earliest_resolvable_start(
    monkeypatch, tmp_path
):
    """Positive control: if a CURRENT/FUTURE (non-expired) leading segment returns empty bars,
    ibkr_helper must NOT advance ibkr_cont_future_earliest_resolvable_start across it."""
    reset_ibkr_history_health_for_testing()
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"NQ": "CME"})
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)

    # Use dates in the past so get_price_data does not clamp to now, while contract expirations
    # remain strictly in the future relative to today (non-expired active contracts).
    future_exp_1 = date(2028, 3, 17)
    future_exp_2 = date(2028, 6, 16)
    seg1_start = datetime(2026, 9, 15, 0, 0, tzinfo=timezone.utc)
    seg1_end = datetime(2026, 10, 15, 0, 0, tzinfo=timezone.utc)
    seg2_start = datetime(2026, 10, 15, 0, 0, tzinfo=timezone.utc)
    seg2_end = datetime(2026, 11, 15, 0, 0, tzinfo=timezone.utc)

    monkeypatch.setattr(
        ibkr_helper,
        "_resolve_cont_future_segments",
        lambda **kw: [
            (Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=future_exp_1), seg1_start, seg1_end),
            (Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=future_exp_2), seg2_start, seg2_end),
        ],
    )

    orig_get_price_data = ibkr_helper.get_price_data

    def fake_get_price_data(**kwargs):
        a = kwargs.get("asset")
        if getattr(a, "asset_type", None) == Asset.AssetType.FUTURE:
            if a.expiration == future_exp_1:
                return pd.DataFrame()
            return _make_contract_bars(seg2_start, seg2_end, freq="1min")
        return orig_get_price_data(**kwargs)

    monkeypatch.setattr(ibkr_helper, "get_price_data", fake_get_price_data)

    stitched = ibkr_helper.get_price_data(
        asset=Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE),
        quote=Asset("USD", asset_type=Asset.AssetType.FOREX),
        timestep="minute",
        start_dt=seg1_start,
        end_dt=seg2_end,
        exchange="CME",
    )
    assert not stitched.empty
    assert "ibkr_cont_future_earliest_resolvable_start" not in stitched.attrs
    assert ibkr_helper.frame_covers_requested_window(
        stitched,
        asset=Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE),
        timestep="minute",
        start_dt=seg1_start,
        end_dt=seg2_end,
    ) is False


@pytest.mark.parametrize("symbol", ["MNQ", "MES"])
def test_cont_future_2020_to_2026_expired_prefix_warmup_passes_required_history(monkeypatch, tmp_path, symbol):
    """Multi-year 2020-01-01..2026-12-29 MNQ/MES cont_future where earliest available contract
    (*Z24) starts 2024-09-10 must treat leading expired contracts as expired_prefix_roll_contract
    so warmup lookback (6200 asked / 714 returned at 2024-09-10 12:00) records history_starts with
    required_complete=True, and post-warmup bars stay on the fast path."""
    from lumibot.tools import ibkr_history_health as health

    _setup_expired_prefix_env(
        monkeypatch,
        tmp_path,
        symbol=symbol,
        exchange="CME",
        cutoff_date=date(2024, 12, 1),
        full_start=datetime(2020, 1, 1, 0, 0, tzinfo=timezone.utc),
        full_end=datetime(2026, 12, 29, 21, 0, tzinfo=timezone.utc),
    )
    asset = Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE)

    start_utc = datetime(2020, 1, 1, 0, 0, tzinfo=timezone.utc)
    end_utc = datetime(2026, 12, 29, 21, 0, tzinfo=timezone.utc)
    segments = ibkr_helper._resolve_cont_future_segments(
        asset=asset, start_dt=start_utc, end_dt=end_utc, exchange="CME", timestep="minute"
    )
    assert segments
    first_seg_start = segments[0][1]

    snap_after_resolve = health.ibkr_history_health_snapshot()
    prefix_records = [s for s in snap_after_resolve["series"] if s["reason"] == "expired_prefix_roll_contract"]
    assert prefix_records, "Expected leading expired roll contracts recorded as expired_prefix_roll_contract"
    assert all(
        s["outcome"] == health.HistoryOutcome.CONFIRMED_NO_DATA.value and s["transient_failures"] == 0
        for s in prefix_records
    )
    assert not any(s["reason"] == "unresolved_roll_contract" for s in snap_after_resolve["series"])

    # Warmup bar on the first available contract's opening day: 6200 requested, 714 returned.
    first_ny = pd.Timestamp(first_seg_start).tz_convert(LUMIBOT_DEFAULT_PYTZ)
    warmup_idx = pd.date_range(first_ny, periods=714, freq="1min")
    warmup_df = pd.DataFrame(
        {"open": 20000.0, "high": 20001.0, "low": 19999.0, "close": 20000.5, "volume": 10.0},
        index=warmup_idx,
    )
    health.record_required_history(
        asset=asset,
        timestep="minute",
        requested_bars=6200,
        frame=warmup_df,
        when=warmup_idx[-1].to_pydatetime(),
    )

    # Also verify a second timestep ("hour") in the same run still gets expired_prefix_roll_contract
    # even when _RUNTIME_UNRESOLVED_ROLL_SEGMENTS hits the memo cache.
    segments_hour = ibkr_helper._resolve_cont_future_segments(
        asset=asset, start_dt=start_utc, end_dt=end_utc, exchange="CME", timestep="hour"
    )
    assert segments_hour
    warmup_hr_idx = pd.date_range(first_ny, periods=120, freq="1h")
    warmup_hr_df = pd.DataFrame(
        {"open": 20000.0, "high": 20001.0, "low": 19999.0, "close": 20000.5, "volume": 10.0},
        index=warmup_hr_idx,
    )
    health.record_required_history(
        asset=asset,
        timestep="hour",
        requested_bars=900,
        frame=warmup_hr_df,
        when=warmup_hr_idx[-1].to_pydatetime(),
    )

    # Post-warmup bar with full 6200 rows must stay on the zero-copy fast path.
    post_idx = pd.date_range(first_ny + pd.Timedelta(days=2), periods=6200, freq="1min")
    post_df = pd.DataFrame(
        {"open": 20000.0, "high": 20001.0, "low": 19999.0, "close": 20000.5, "volume": 10.0},
        index=post_idx,
    )
    assert health._enough_bars_and_no_known_hole(symbol, "cont_future", "minute", 6200, post_df) is True

    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is True, snap["required_failures"]
    assert snap["required_failures"] == []
    starts_by_ts = {h["timestep"]: h for h in snap["history_starts"]}
    assert "minute" in starts_by_ts and "hour" in starts_by_ts
    assert starts_by_ts["minute"]["requested_bars"] == 6200
    assert starts_by_ts["minute"]["returned_bars"] == 714
    assert starts_by_ts["hour"]["requested_bars"] == 900
    assert starts_by_ts["hour"]["returned_bars"] == 120


def test_mnq_2024_10_01_to_2025_06_17_900_hour_bar_lookback_passes_required_history(monkeypatch, tmp_path):
    """Production MNQ/NQ 2024-10-01..2025-06-17 run requesting 900 hour bars (reaching back into
    expired MNQU24 before MNQZ24 starts on 2024-09-10) must complete cleanly with history_starts."""
    from lumibot.tools import ibkr_history_health as health

    _setup_expired_prefix_env(monkeypatch, tmp_path, symbol="MNQ", exchange="CME", cutoff_date=date(2024, 12, 1))
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)

    prefetch_start = datetime(2024, 8, 15, 0, 0, tzinfo=timezone.utc)
    backtest_end = datetime(2025, 6, 17, 21, 0, tzinfo=timezone.utc)
    segments = ibkr_helper._resolve_cont_future_segments(
        asset=asset, start_dt=prefetch_start, end_dt=backtest_end, exchange="CME", timestep="hour"
    )
    assert segments
    first_seg_start = segments[0][1]

    idx = pd.date_range(
        pd.Timestamp(first_seg_start).tz_convert(LUMIBOT_DEFAULT_PYTZ),
        pd.Timestamp("2024-10-01 12:00", tz=LUMIBOT_DEFAULT_PYTZ),
        freq="1h",
    )
    assert 0 < len(idx) < 900
    frame = pd.DataFrame(
        {"open": 20000.0, "high": 20005.0, "low": 19995.0, "close": 20002.0, "volume": 50.0},
        index=idx,
    )
    health.record_required_history(
        asset=asset,
        timestep="hour",
        requested_bars=900,
        frame=frame,
        when=idx[-1].to_pydatetime(),
    )
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is True, snap["required_failures"]
    assert snap["required_failures"] == []
    assert len(snap["history_starts"]) == 1
    assert snap["history_starts"][0]["symbol"] == "MNQ"
    assert snap["history_starts"][0]["timestep"] == "hour"


def test_negative_control_interior_unresolved_roll_contract_still_fails(monkeypatch, tmp_path):
    """Negative control (i): An interior missing roll contract (between two resolved contracts)
    must remain unresolved_roll_contract and fail required_complete."""
    from lumibot.tools import ibkr_history_health as health

    _setup_expired_prefix_env(monkeypatch, tmp_path, symbol="MNQ", exchange="CME", cutoff_date=date(2024, 12, 1))
    orig_resolve = ibkr_helper._resolve_conid

    def fail_interior(*, asset, quote, exchange):
        # Fail March 2025 (interior between Dec 2024 and Jun 2025).
        if getattr(asset, "expiration", None) and asset.expiration.year == 2025 and asset.expiration.month == 3:
            raise ibkr_helper.IbkrFuturesConidLookupError("interior MNQH25 missing")
        return orig_resolve(asset=asset, quote=quote, exchange=exchange)

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", fail_interior)
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    segments = ibkr_helper._resolve_cont_future_segments(
        asset=asset,
        start_dt=datetime(2024, 6, 1, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 1, tzinfo=timezone.utc),
        exchange="CME",
        timestep="minute",
    )
    assert len(segments) >= 2
    snap_res = health.ibkr_history_health_snapshot()
    unresolved = [s for s in snap_res["series"] if s["reason"] == "unresolved_roll_contract"]
    assert any("MNQH25" in str(s.get("series_id")) for s in unresolved), snap_res["series"]

    # Reading bars across the interior hole must fail required_complete even with plenty of rows.
    idx = pd.date_range("2024-11-15 09:30", "2025-04-15 16:00", freq="6h", tz=LUMIBOT_DEFAULT_PYTZ)
    frame = pd.DataFrame(
        {"open": 20000.0, "high": 20005.0, "low": 19995.0, "close": 20002.0, "volume": 50.0},
        index=idx,
    )
    health.record_required_history(
        asset=asset, timestep="minute", requested_bars=50, frame=frame, when=idx[-1].to_pydatetime()
    )
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is False
    assert snap["required_failures"][0]["reason"] == "unresolved_required_contract"


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: RuntimeError("HTTP 429 rate_limited by downloader"),
        lambda: TimeoutError("Downloader request timed out"),
        lambda: RuntimeError("503 gateway temporarily unavailable"),
    ],
)
def test_negative_control_transient_or_rate_limited_leading_segment_still_fails(monkeypatch, tmp_path, exc_factory):
    """Negative control (ii): Rate-limit or transient failure on a leading expired segment must
    NOT be classified as expired_prefix_roll_contract, must NOT be memoized, and must fail."""
    from lumibot.tools import ibkr_history_health as health

    _setup_expired_prefix_env(monkeypatch, tmp_path, symbol="MNQ", exchange="CME", cutoff_date=date(2024, 12, 1))
    orig_resolve = ibkr_helper._resolve_conid

    def transient_leading(*, asset, quote, exchange):
        if getattr(asset, "expiration", None) and asset.expiration < date(2024, 12, 1):
            raise exc_factory()
        return orig_resolve(asset=asset, quote=quote, exchange=exchange)

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", transient_leading)
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    segments = ibkr_helper._resolve_cont_future_segments(
        asset=asset,
        start_dt=datetime(2024, 6, 1, tzinfo=timezone.utc),
        end_dt=datetime(2025, 3, 1, tzinfo=timezone.utc),
        exchange="CME",
        timestep="minute",
    )
    assert segments
    assert not ibkr_helper._RUNTIME_UNRESOLVED_ROLL_SEGMENTS, "Transient errors must not be memoized"

    snap_res = health.ibkr_history_health_snapshot()
    assert not any(s["reason"] == "expired_prefix_roll_contract" for s in snap_res["series"])
    assert any(
        s["outcome"] == health.HistoryOutcome.TRANSIENT_FAILURE.value
        and s["reason"] in {"rate_limited", "transient_history_failure"}
        for s in snap_res["series"]
    )

    first_ny = pd.Timestamp(segments[0][1]).tz_convert(LUMIBOT_DEFAULT_PYTZ)
    warmup_idx = pd.date_range(first_ny, periods=200, freq="1min")
    warmup_df = pd.DataFrame(
        {"open": 20000.0, "high": 20001.0, "low": 19999.0, "close": 20000.5, "volume": 10.0},
        index=warmup_idx,
    )
    health.record_required_history(
        asset=asset, timestep="minute", requested_bars=6200, frame=warmup_df, when=warmup_idx[-1].to_pydatetime()
    )
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is False


def test_negative_control_all_expired_zero_data_window_still_fails(monkeypatch, tmp_path):
    """Negative control (iii): An entire backtest window predating the earliest available
    contract (0 resolved segments, 0 bars returned anywhere) must still fail required_complete."""
    from lumibot.tools import ibkr_history_health as health

    _setup_expired_prefix_env(
        monkeypatch,
        tmp_path,
        symbol="MNQ",
        exchange="CME",
        cutoff_date=date(2024, 12, 1),
        full_start=datetime(2020, 1, 1, tzinfo=timezone.utc),
        full_end=datetime(2024, 12, 31, tzinfo=timezone.utc),
    )
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    segments = ibkr_helper._resolve_cont_future_segments(
        asset=asset,
        start_dt=datetime(2020, 1, 1, tzinfo=timezone.utc),
        end_dt=datetime(2023, 12, 31, tzinfo=timezone.utc),
        exchange="CME",
        timestep="minute",
    )
    assert segments == []

    snap_res = health.ibkr_history_health_snapshot()
    assert not any(s["reason"] == "expired_prefix_roll_contract" for s in snap_res["series"])
    assert any(s["reason"] == "unresolved_roll_contract" for s in snap_res["series"])

    health.record_required_history(
        asset=asset,
        timestep="minute",
        requested_bars=6200,
        frame=None,
        when=datetime(2023, 6, 1, 14, 0, tzinfo=timezone.utc),
    )
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is False
    assert snap["required_failures"]


def test_trsrv_futures_lookup_deduplicates_across_expired_contracts_and_skips_errors_and_resets(monkeypatch, tmp_path):
    """BUG B: Probing multiple expired contracts for the same root+exchange must hit
    /ibkr/trsrv/futures once per run, still bulk-populate mapping, never cache errors or empty
    payloads, and clear cleanly on reset_ibkr_history_health()."""
    from lumibot.tools.ibkr_history_health import reset_ibkr_history_health

    reset_ibkr_history_health()
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
    monkeypatch.setattr(
        ibkr_helper,
        "_lookup_conid_future_tws",
        lambda **kw: (_ for _ in ()).throw(RuntimeError("partial_history: contract_identity_not_found")),
    )

    trsrv_calls: list[dict] = []
    mode = {"behavior": "valid"}

    def fake_queue_request(*, url, querystring, headers=None, timeout=None, **kwargs):
        assert url.endswith("/ibkr/trsrv/futures")
        trsrv_calls.append(dict(querystring))
        if mode["behavior"] == "error":
            raise RuntimeError("transient gateway error")
        if mode["behavior"] == "empty":
            return {"MNQ": []}
        return {
            "MNQ": [
                {"symbol": "MNQ", "conid": 770561201, "expirationDate": 20260618, "ltd": 20260618},
                {"symbol": "MNQ", "conid": 793356225, "expirationDate": 20260918, "ltd": 20260918},
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    # 1. Error responses must NEVER be cached.
    mode["behavior"] = "error"
    with pytest.raises(RuntimeError, match="transient gateway error"):
        ibkr_helper._lookup_conid_future(
            asset=Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2020, 3, 20)),
            exchange="CME",
            mapping={},
            keys_added=set(),
        )
    assert len(trsrv_calls) == 1

    # 2. Empty contract lists must NEVER be cached (and fall through to TWS for expired).
    mode["behavior"] = "empty"
    with pytest.raises(RuntimeError, match="contract_identity_not_found"):
        ibkr_helper._lookup_conid_future(
            asset=Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2020, 6, 19)),
            exchange="CME",
            mapping={},
            keys_added=set(),
        )
    assert len(trsrv_calls) == 2

    # 3. Valid non-empty response: probing 5 expired contracts hits /ibkr/trsrv/futures ONCE
    #    and still bulk-populates `mapping` on every subsequent call.
    mode["behavior"] = "valid"
    expired_dates = [
        date(2020, 9, 18),
        date(2020, 12, 18),
        date(2021, 3, 19),
        date(2021, 6, 18),
        date(2021, 9, 17),
    ]
    for exp_date in expired_dates:
        mapping: dict[str, int] = {}
        keys_added: set[str] = set()
        with pytest.raises(RuntimeError, match="contract_identity_not_found"):
            ibkr_helper._lookup_conid_future(
                asset=Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=exp_date),
                exchange="CME",
                mapping=mapping,
                keys_added=keys_added,
            )
        assert mapping.get("future|MNQ||CME|20260618") == 770561201
        assert mapping.get("future|MNQ||CME|20260918") == 793356225
    assert len(trsrv_calls) == 3, f"Expected 1 valid trsrv/futures call across 5 expired probes; got {len(trsrv_calls) - 2}"

    # 4. reset_ibkr_history_health() clears _RUNTIME_TRSRV_FUTURES_CACHE so next call re-queries.
    reset_ibkr_history_health()
    conid = ibkr_helper._lookup_conid_future(
        asset=Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 6, 18)),
        exchange="CME",
        mapping={},
        keys_added=set(),
    )
    assert conid == 770561201
    assert len(trsrv_calls) == 4


@pytest.mark.parametrize("transient_empty", [False, True])
def test_leading_expired_segment_with_conid_but_empty_bars_records_prefix_or_transient_health(
    monkeypatch, tmp_path, transient_empty
):
    """When a leading expired contract has a conid in conids.json but returns 0 bars:
    - clean empty bars -> recorded as expired_prefix_roll_contract -> warmup passes
    - transient failure on that leading segment -> recorded as TRANSIENT_FAILURE -> warmup fails."""
    from lumibot.tools import ibkr_history_health as health

    _cache, _reads, _expired, resolved_segments = _setup_expired_prefix_env(
        monkeypatch, tmp_path, symbol="MNQ", exchange="CME", cutoff_date=date(2024, 12, 1)
    )
    first_exp = resolved_segments[0][1]
    second_start = resolved_segments[1][2]
    orig_get_price_data = ibkr_helper.get_price_data

    def fake_get_price_data(**kwargs):
        a = kwargs.get("asset")
        if getattr(a, "asset_type", None) == Asset.AssetType.FUTURE and getattr(a, "expiration", None) == first_exp:
            if transient_empty:
                health.record_history_health(
                    symbol="MNQ",
                    asset_type="future",
                    timestep="minute",
                    requested_start=kwargs["start_dt"],
                    requested_end=kwargs["end_dt"],
                    outcome=health.HistoryOutcome.TRANSIENT_FAILURE,
                    reason="rate_limited",
                    transient_failures=1,
                )
            return pd.DataFrame()
        return orig_get_price_data(**kwargs)

    monkeypatch.setattr(ibkr_helper, "get_price_data", fake_get_price_data)

    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    stitched = ibkr_helper.get_price_data(
        asset=asset,
        quote=Asset("USD", asset_type=Asset.AssetType.FOREX),
        timestep="minute",
        start_dt=resolved_segments[0][2],
        end_dt=resolved_segments[1][3],
        exchange="CME",
    )
    assert not stitched.empty
    first_ny = pd.Timestamp(second_start).tz_convert(LUMIBOT_DEFAULT_PYTZ)
    warmup = stitched.loc[stitched.index >= first_ny].head(200)
    assert 0 < len(warmup) < 6200
    health.record_required_history(
        asset=asset,
        timestep="minute",
        requested_bars=6200,
        frame=warmup,
        when=warmup.index[-1].to_pydatetime(),
    )
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is (not transient_empty), snap["required_failures"]


@pytest.mark.parametrize("alias", ["hour", "1h", "1hour", "60min"])
@pytest.mark.parametrize("fast", [True, False])
def test_codex_r11_p0_3_equivalent_timestep_aliases_produce_identical_history_verdicts(monkeypatch, tmp_path, alias, fast):
    """Round 11 P0 #3: Equivalent timestep spellings (`hour`, `1h`, `1hour`, `60min`) must match
    health records stored under `hour` for both prefix starts and interior holes."""
    from lumibot.tools import ibkr_history_health as health

    _setup_expired_prefix_env(
        monkeypatch,
        tmp_path,
        symbol="MNQ",
        exchange="CME",
        cutoff_date=date(2024, 12, 1),
        full_start=datetime(2024, 4, 1, tzinfo=timezone.utc),
        full_end=datetime(2025, 7, 1, tzinfo=timezone.utc),
    )
    monkeypatch.setattr(health, "_RECORD_FAST_PATH", fast)
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)

    # 1. Valid prefix start stored under "hour", queried under alias.
    segs = ibkr_helper._resolve_cont_future_segments(
        asset=asset,
        start_dt=datetime(2024, 8, 15, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 17, tzinfo=timezone.utc),
        exchange="CME",
        timestep="hour",
    )
    idx = pd.date_range(pd.Timestamp(segs[0][1]).tz_convert(LUMIBOT_DEFAULT_PYTZ), periods=40, freq="1h")
    frame = pd.DataFrame({"open": 20000.0, "high": 20005.0, "low": 19995.0, "close": 20002.0}, index=idx)
    health.record_required_history(asset=asset, timestep=alias, requested_bars=900, frame=frame, when=idx[-1])
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is True and bool(snap["history_starts"]), (alias, fast, snap)

    # 2. Interior hole stored under "hour", queried under alias -> must FAIL.
    health.record_history_health(
        symbol="MNQ",
        asset_type="cont_future",
        timestep="hour",
        requested_start=datetime(2024, 12, 10, tzinfo=timezone.utc),
        requested_end=datetime(2025, 3, 10, tzinfo=timezone.utc),
        outcome=health.HistoryOutcome.PARTIAL,
        reason="unresolved_roll_contract",
        series_id="CME:MNQH25",
    )
    idx2 = pd.date_range(pd.Timestamp("2024-11-01 09:30", tz=LUMIBOT_DEFAULT_PYTZ), periods=900, freq="1h")
    frame2 = pd.DataFrame({"open": 20000.0, "high": 20005.0, "low": 19995.0, "close": 20002.0}, index=idx2)
    health.record_required_history(
        asset=asset,
        timestep=alias,
        requested_bars=900,
        frame=frame2,
        when=pd.Timestamp("2025-02-05 12:00", tz=LUMIBOT_DEFAULT_PYTZ),
    )
    assert health.ibkr_history_health_snapshot()["required_complete"] is False, (alias, fast)


@pytest.mark.parametrize("which", ["head", "middle", "tail"])
@pytest.mark.parametrize("cause", ["rate_limited", "no_bars"])
def test_codex_r11_p0_4_empty_or_rate_limited_resolved_contract_fails_middle_and_tail(monkeypatch, tmp_path, which, cause):
    """Round 11 P0 #4: Empty or rate-limited interior/trailing resolved contracts must record
    cont_future health failures and fail required_complete even when older contracts supply rows."""
    from lumibot.tools import ibkr_history_health as health

    _, _, _, resolved = _setup_expired_prefix_env(monkeypatch, tmp_path, symbol="MNQ", exchange="CME")
    idx_pos = {"head": 0, "middle": 1, "tail": 2}[which]
    orig = ibkr_helper.get_price_data

    def load(**kwargs):
        a = kwargs["asset"]
        if a.asset_type == "future" and a.expiration == resolved[idx_pos][1]:
            if cause == "rate_limited":
                health.record_history_health(
                    symbol="MNQ",
                    asset_type="future",
                    timestep="minute",
                    requested_start=kwargs["start_dt"],
                    requested_end=kwargs["end_dt"],
                    outcome=health.HistoryOutcome.TRANSIENT_FAILURE,
                    reason="rate_limited",
                    transient_failures=1,
                )
            return pd.DataFrame()
        return orig(**kwargs)

    monkeypatch.setattr(ibkr_helper, "get_price_data", load)
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    end_dt = resolved[2][3]
    frame = ibkr_helper.get_price_data(
        asset=asset,
        quote=Asset("USD", "forex"),
        timestep="minute",
        start_dt=resolved[0][2],
        end_dt=end_dt,
        exchange="CME",
    )
    assert not frame.empty
    req_bars = len(frame) + (100 if which == "head" else 0)
    health.record_required_history(asset=asset, timestep="minute", requested_bars=req_bars, frame=frame, when=end_dt)
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is (which == "head" and cause == "no_bars"), (which, cause, snap)


@pytest.mark.parametrize("kind", ["http500", "http502", "typed503", "queue_timeout_503", "typed_timeout", "rate_limited_with_peer"])
def test_codex_r11_p0_5_provider_outages_never_cached_or_swallowed_by_peer_data(monkeypatch, kind):
    """Round 11 P0 #5: HTTP 500/502/503, DownloaderQueueTimeout, TimeoutError, and all-rate-limited
    series alongside another working symbol must never cache as confirmed absence or be skipped."""
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.data_downloader_queue_client import DownloaderQueueTimeout

    health.reset_ibkr_history_health()
    if kind == "rate_limited_with_peer":
        health.record_required_history(
            asset=Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE),
            timestep="hour",
            requested_bars=1,
            frame=pd.DataFrame({"close": [6000.0]}),
            when=datetime(2024, 10, 1, 14, 0, tzinfo=timezone.utc),
        )
        exc: BaseException = RuntimeError("429 rate_limited")
    elif kind == "http500":
        exc = RuntimeError("Unable to resolve IBKR conid: HTTP 500")
    elif kind == "http502":
        exc = RuntimeError("Unable to resolve IBKR conid: HTTP 502")
    elif kind == "typed503":
        exc = RuntimeError("partial_history: contract_identity_not_found")
        setattr(exc, "provider_details", {"status_code": 503, "classification": "upstream_error", "error": "Service Unavailable"})
    elif kind == "queue_timeout_503":
        exc = DownloaderQueueTimeout("Unable to resolve IBKR conid", provider_details={"status_code": 503, "error": "Service unavailable"})
    else:
        exc = TimeoutError("Unable to resolve IBKR conid")

    all_bad = kind == "rate_limited_with_peer"

    def fail_conid(*, asset, quote, exchange):
        if all_bad or asset.expiration < date(2024, 12, 1):
            raise exc
        return 101

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", fail_conid)
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    segs = ibkr_helper._resolve_cont_future_segments(
        asset=asset,
        exchange="CME",
        start_dt=datetime(2024, 8, 15, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 17, tzinfo=timezone.utc),
        timestep="hour",
    )
    assert not ibkr_helper._RUNTIME_UNRESOLVED_ROLL_SEGMENTS, f"{kind} must not be memoized"
    frame = pd.DataFrame({"close": 20000.0}, index=pd.date_range(segs[0][1], periods=35, freq="h")) if segs else pd.DataFrame()
    health.record_required_history(
        asset=asset,
        timestep="hour",
        requested_bars=900,
        frame=frame,
        when=datetime(2024, 10, 1, 14, 0, tzinfo=timezone.utc),
    )
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is False, (kind, snap)


@pytest.mark.parametrize("hours", [-2, 0, 0.1, 6])
def test_codex_r11_p1_7_prefix_cutoff_compares_utc_instants_strictly(hours):
    """Round 11 P1 #7: expired_prefix_roll_contract must compare UTC instants strictly
    (`requested_end <= first_bar`, zero slack) in both fast eligibility and history start checks."""
    from lumibot.tools import ibkr_history_health as health

    health.reset_ibkr_history_health()
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    t0 = pd.Timestamp("2024-09-10 00:06", tz=LUMIBOT_DEFAULT_PYTZ)
    health.record_history_health(
        symbol="MNQ",
        asset_type="cont_future",
        timestep="hour",
        requested_start=(t0 - pd.Timedelta(days=50)).to_pydatetime(),
        requested_end=(t0 + pd.Timedelta(hours=hours)).to_pydatetime(),
        outcome=health.HistoryOutcome.CONFIRMED_NO_DATA,
        reason="expired_prefix_roll_contract",
    )
    frame = pd.DataFrame({"close": 20000.0}, index=pd.date_range(t0, periods=35, freq="h"))
    eligible = health._enough_bars_and_no_known_hole("MNQ", "cont_future", "hour", 30, frame)
    health.record_required_history(asset=asset, timestep="hour", requested_bars=900, frame=frame, when=frame.index[-1])
    snap = health.ibkr_history_health_snapshot()
    expected = hours <= 0
    assert (eligible, snap["required_complete"]) == (expected, expected), (hours, eligible, snap)


def test_codex_r11_p1_8_trsrv_futures_cache_validation_deepcopy_generation_reset_and_singleflight(monkeypatch, tmp_path):
    """Round 11 P1 #8: _RUNTIME_TRSRV_FUTURES_CACHE must reject malformed contract lists,
    isolate mutations via deepcopy, prevent in-flight pre-reset overwrite, and single-flight
    concurrent misses."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, Lock

    from lumibot.tools import ibkr_history_health as health

    def _prep():
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_record_negative_conid", lambda **kw: None)
        monkeypatch.setattr(ibkr_helper, "_clear_negative_conid", lambda **kw: None)

    def _good(conid=101):
        return {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": conid}]}

    def _lookup(exch="CME"):
        return ibkr_helper._lookup_conid_future(
            asset=Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17)),
            exchange=exch,
            mapping={},
            keys_added=set(),
        )

    # 1. Malformed contract lists must never pollute the cache.
    for bad in ([{}], [None], [{"error": "upstream unavailable"}], []):
        _prep()
        calls = []

        def send(**kw):
            calls.append(kw)
            return {"MNQ": bad} if len(calls) == 1 else _good()

        monkeypatch.setattr(ibkr_helper, "queue_request", send)
        with pytest.raises(Exception):
            _lookup()
        assert _lookup() == 101 and len(calls) == 2

    # 2. Mutating caller payload must not corrupt cached entry.
    _prep()
    p = _good()
    monkeypatch.setattr(ibkr_helper, "queue_request", lambda **kw: p)
    assert _lookup() == 101
    p["MNQ"][0]["conid"] = 999
    assert _lookup() == 101

    # 3. In-flight pre-reset lookup must not overwrite post-reset entry.
    _prep()
    waiting, release = Event(), Event()

    def old_req(**kw):
        waiting.set()
        assert release.wait(timeout=4)
        return _good(101)

    monkeypatch.setattr(ibkr_helper, "queue_request", old_req)
    with ThreadPoolExecutor(1) as pool:
        fut = pool.submit(_lookup)
        assert waiting.wait(timeout=4)
        health.reset_ibkr_history_health()
        monkeypatch.setattr(ibkr_helper, "queue_request", lambda **kw: _good(202))
        assert _lookup() == 202
        release.set()
        assert fut.result(timeout=4) == 101
    assert _lookup() == 202

    # 4. Concurrent misses for the same key single-flight to 1 request.
    _prep()
    calls_sf = []
    started, rel_sf = Event(), Event()
    guard = Lock()

    def sf_req(**kw):
        with guard:
            calls_sf.append(kw["querystring"])
            if len(calls_sf) > 1:
                rel_sf.set()
            started.set()
        rel_sf.wait(timeout=1)
        return _good(101)

    monkeypatch.setattr(ibkr_helper, "queue_request", sf_req)
    with ThreadPoolExecutor(2) as pool:
        left = pool.submit(_lookup)
        assert started.wait(timeout=3)
        right = pool.submit(_lookup)
        assert left.result(timeout=3) == right.result(timeout=3) == 101
    assert len(calls_sf) == 1, calls_sf


@pytest.mark.parametrize("asset_kind", ["cont_future", "auto_expiry"])
@pytest.mark.parametrize("case", ["control", "empty", "partial429", "partial_timeout"])
@pytest.mark.parametrize("fast_path", [True, False])
def test_codex_r12_p0_3_partial_cached_roll_tail_and_auto_expiry_fail_validation(
    monkeypatch, tmp_path, asset_kind, case, fast_path
):
    """Round 12 P0 #3: A partly cached March contract whose tail refresh hits 429 or timeout,
    as well as an empty rate-limited tail on auto_expiry futures, must fail required-history
    validation on both fast and full paths."""
    from lumibot.tools import ibkr_history_health as health

    health.reset_ibkr_history_health()
    monkeypatch.setattr(health, "_RECORD_FAST_PATH", fast_path)
    ny = lambda s: pd.Timestamp(s, tz=LUMIBOT_DEFAULT_PYTZ).to_pydatetime()
    _, _, _, resolved = _setup_expired_prefix_env(
        monkeypatch,
        tmp_path,
        symbol="MNQ",
        full_start=ny("2024-04-01"),
        full_end=ny("2025-07-01"),
        cutoff_date=date(2024, 12, 1),
    )
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    for _name, exp, ss, se in resolved:
        idx = pd.date_range(ss - timedelta(days=2), se + timedelta(days=2), freq="60min", tz="UTC")
        if exp.year == 2025 and exp.month == 3 and case != "control":
            idx = idx[idx < pd.Timestamp("2024-12-20", tz="UTC")]
            if case == "empty":
                continue
        path = ibkr_helper._cache_file_for(
            asset=Asset("MNQ", asset_type="future", expiration=exp),
            quote=usd,
            timestep="hour",
            exchange="CME",
            source="Trades",
            include_after_hours=True,
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=500.0),
            index=idx,
        ).to_parquet(path)

    def _fail_fetch(**kw):
        if case == "partial_timeout":
            raise TimeoutError("history timed out")
        exc = RuntimeError("HTTP 429")
        exc.provider_details = {"status_code": 429, "classification": "rate_limited"}
        raise exc

    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", _fail_fetch)
    asset = (
        Asset("MNQ", asset_type="cont_future")
        if asset_kind == "cont_future"
        else Asset("MNQ", asset_type="future", auto_expiry="auto")
    )
    start = ny("2024-10-01 12:00")
    end = ny("2025-02-10 16:00")
    when = ny("2025-02-05 12:00")
    df = ibkr_helper.get_price_data(
        asset=asset,
        quote=usd,
        timestep="1h",
        start_dt=start,
        end_dt=end,
        exchange="CME",
    )
    window = df.loc[df.index <= pd.Timestamp(when)].tail(900)
    assert len(window) == 900
    health.record_required_history(asset=asset, timestep="1h", requested_bars=900, frame=window, when=when)
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is (case == "control"), (asset_kind, case, fast_path, snap)


def test_codex_r12_p0_4_http_524_stalled_queue_and_lost_request_are_retryable_and_never_skipped(monkeypatch):
    """Round 12 P0 #4: HTTP 524/520/529/598, DownloaderQueueStalled, and DownloaderQueueRequestLost
    must be classified as retryable transient failures, never memoized as confirmed expiry, and
    never silently skipped when another asset has data."""
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.data_downloader_queue_client import DownloaderQueueRequestLost, DownloaderQueueStalled

    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    peer = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    start = datetime(2024, 8, 15, tzinfo=timezone.utc)
    end = datetime(2025, 2, 10, tzinfo=timezone.utc)
    when = datetime(2025, 2, 5, 17, 0, tzinfo=timezone.utc)

    outages = [
        RuntimeError("HTTP 524"),
        DownloaderQueueStalled("queue is stuck right now"),
        DownloaderQueueRequestLost("Downloader no longer has request example"),
    ]
    for issue in outages:
        health.reset_ibkr_history_health()
        monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: (_ for _ in ()).throw(issue))
        segs = ibkr_helper._resolve_cont_future_segments(
            asset=asset, exchange="CME", start_dt=start, end_dt=end, timestep="hour"
        )
        assert segs == []
        assert not ibkr_helper._RUNTIME_UNRESOLVED_ROLL_SEGMENTS
        health.mark_asset_has_data(peer)
        health.record_required_history(asset=asset, timestep="hour", requested_bars=900, frame=pd.DataFrame(), when=when)
        snap = health.ibkr_history_health_snapshot()
        assert snap["required_complete"] is False and not snap["skipped_assets"], (issue, snap)
        assert snap["required_failures"][0]["retryable"] is True

    for code in (503, 520, 524, 529, 598):
        health.reset_ibkr_history_health()
        err = RuntimeError(f"partial_history: contract_identity_not_found HTTP {code}")

        def _fail_prefix(*, asset, quote, exchange):
            if asset.expiration < date(2024, 12, 1):
                raise err
            return 101

        monkeypatch.setattr(ibkr_helper, "_resolve_conid", _fail_prefix)
        segs = ibkr_helper._resolve_cont_future_segments(
            asset=asset, exchange="CME", start_dt=start, end_dt=end, timestep="hour"
        )
        assert not ibkr_helper._RUNTIME_UNRESOLVED_ROLL_SEGMENTS, code
        frame = pd.DataFrame({"close": 20000.0}, index=pd.date_range(segs[0][1], periods=35, freq="h"))
        health.record_required_history(
            asset=asset, timestep="hour", requested_bars=900, frame=frame, when=datetime(2024, 10, 1, 14, 0, tzinfo=timezone.utc)
        )
        snap = health.ibkr_history_health_snapshot()
        assert snap["required_complete"] is False, (code, snap)


@pytest.mark.parametrize(
    "when_str,expected_ok",
    [("2024-12-09 18:30", True), ("2024-12-09 20:00", True), ("2024-12-10 02:00", False)],
)
def test_codex_r12_p1_5_intraday_roll_cutoff_uses_utc_instants_not_dates(when_str, expected_ok):
    """Round 12 P1 #5: Intraday roll-segment overlap must compare exact UTC instants so a missing
    contract starting hours later on the same UTC date never invalidates earlier complete bars."""
    from lumibot.tools import ibkr_history_health as health

    health.reset_ibkr_history_health()
    asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    gap_start = pd.Timestamp("2024-12-10T05:06:00+00:00").to_pydatetime()
    gap_end = pd.Timestamp("2025-02-10T20:59:00+00:00").to_pydatetime()
    health.record_history_health(
        symbol="MNQ",
        asset_type="cont_future",
        timestep="hour",
        requested_start=gap_start,
        requested_end=gap_end,
        outcome=health.HistoryOutcome.PARTIAL,
        reason="unresolved_roll_contract",
        series_id="CME:MNQH25",
    )
    when = pd.Timestamp(when_str, tz=LUMIBOT_DEFAULT_PYTZ)
    frame_end = min(when - pd.Timedelta(hours=1), pd.Timestamp("2024-12-10T04:06:00+00:00").tz_convert(LUMIBOT_DEFAULT_PYTZ))
    frame = pd.DataFrame({"close": 20000.0}, index=pd.date_range(end=frame_end, periods=900, freq="h"))
    health.record_required_history(asset=asset, timestep="hour", requested_bars=900, frame=frame, when=when.to_pydatetime())
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is expected_ok, (when_str, snap)


def test_codex_r12_p1_6_trsrv_futures_validates_symbol_dates_conid_and_http200_error_bodies(monkeypatch, tmp_path):
    """Round 12 P1 #6: _lookup_conid_future must reject partial malformed rows, undated rows,
    mismatched root symbols, and HTTP 200 error bodies without caching or blocking retries."""
    from lumibot.tools import ibkr_history_health as health

    good = {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": 202}]}
    bad_cases = [
        {"MNQ": [{"symbol": "MNQ", "conid": 777, "expirationDate": 20280616}, {"symbol": "MNQ", "conid": "n/a", "expirationDate": 20280317}]},
        {"MNQ": [{"symbol": "MNQ", "conid": 101}]},
        {"MNQ": [{"symbol": "MES", "conid": 777, "expirationDate": 20280317}]},
        {"error": "rate limited", "status_code": 429},
        {"error": "unavailable", "status_code": 503},
    ]

    for bad in bad_cases:
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        calls = []

        def _req(**kw):
            calls.append(kw)
            return bad if len(calls) == 1 else good

        monkeypatch.setattr(ibkr_helper, "queue_request", _req)
        with pytest.raises(Exception):
            ibkr_helper._lookup_conid_future(
                asset=Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17)),
                exchange="CME",
                mapping={},
                keys_added=set(),
            )
        assert not ibkr_helper._NEGATIVE_CONID_CACHE, bad
        assert ibkr_helper._lookup_conid_future(
            asset=Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17)),
            exchange="CME",
            mapping={},
            keys_added=set(),
        ) == 202
        assert len(calls) == 2, bad


def test_codex_r12_p1_7_resolve_conid_guards_reset_race_and_force_refresh_bypasses_trsrv_cache(monkeypatch, tmp_path):
    """Round 12 P1 #7: An in-flight pre-reset _resolve_conid must not overwrite post-reset
    _RUNTIME_CONID_CACHE or conids.json, and force_refresh=True must bypass cached trsrv lists."""
    import json
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from lumibot.tools import ibkr_history_health as health

    def _good(conid):
        return {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": conid}]}

    # 1. Reset race
    health.reset_ibkr_history_health()
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "race"))
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
    waiting, release = Event(), Event()
    calls = []

    def _send(**kw):
        calls.append(kw)
        if len(calls) == 1:
            waiting.set()
            assert release.wait(timeout=6)
            return _good(101)
        return _good(202)

    monkeypatch.setattr(ibkr_helper, "queue_request", _send)
    fut_asset = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(ibkr_helper._resolve_conid, asset=fut_asset, quote=None, exchange="CME")
        assert waiting.wait(timeout=4)
        health.reset_ibkr_history_health()
        try:
            new_val = ibkr_helper._resolve_conid(asset=fut_asset, quote=None, exchange="CME")
        finally:
            release.set()
        old_val = old.result(timeout=4)
    assert old_val == 101 and new_val == 202
    assert ibkr_helper._resolve_conid(asset=fut_asset, quote=None, exchange="CME") == 202
    on_disk = json.loads((tmp_path / "race" / "ibkr" / "conids.json").read_text())
    assert set(on_disk.values()) == {202}, on_disk

    # 2. force_refresh bypasses _RUNTIME_TRSRV_FUTURES_CACHE
    health.reset_ibkr_history_health()
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "force"))
    calls_f = []
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: (calls_f.append(kw), _good(101 if len(calls_f) == 1 else 202))[1],
    )
    assert ibkr_helper._resolve_conid(asset=fut_asset, quote=None, exchange="CME") == 101
    assert ibkr_helper._resolve_conid(asset=fut_asset, quote=None, exchange="CME", force_refresh=True) == 202
    assert len(calls_f) == 2


@pytest.mark.parametrize("target", ["60min", "120min", "180min", "240min", "480min"])
@pytest.mark.parametrize("fast_path", [True, False])
def test_codex_r12_p1_8_multi_hour_minute_aliases_match_ibkr_health_verdict(monkeypatch, target, fast_path):
    """Round 12 P1 #8: Minute multiples of 60 (60min, 120min, 180min, 240min, 480min) must map
    to the same canonical hour key in ibkr_history_health as IBKR's bar mapping."""
    from lumibot.tools import ibkr_history_health as health

    health.reset_ibkr_history_health()
    monkeypatch.setattr(health, "_RECORD_FAST_PATH", fast_path)
    source = ibkr_helper._timestep_to_ibkr_bar(target)[2]
    assert ibkr_helper._timestep_to_ibkr_bar(target) == ibkr_helper._timestep_to_ibkr_bar(source)
    when = pd.Timestamp("2025-02-05 12:00", tz=LUMIBOT_DEFAULT_PYTZ).to_pydatetime()
    t = pd.Timestamp("2024-12-09 12:00", tz=LUMIBOT_DEFAULT_PYTZ).to_pydatetime()
    health.record_history_health(
        symbol="MNQ",
        asset_type="cont_future",
        timestep=source,
        requested_start=t,
        requested_end=when,
        outcome=health.HistoryOutcome.PARTIAL,
        reason="unresolved_roll_contract",
    )
    freq = ibkr_helper._timestep_to_ibkr_bar(source)[0]
    frame = pd.DataFrame({"close": 20000.0}, index=pd.date_range(end=t - timedelta(hours=1), periods=120, freq=freq))
    health.record_required_history(
        asset=Asset("MNQ", asset_type="cont_future"),
        timestep=target,
        requested_bars=len(frame),
        frame=frame,
        when=when,
    )
    assert health.ibkr_history_health_snapshot()["required_complete"] is False, (source, target, fast_path)


@pytest.mark.parametrize("auto_expiry", [False, True])
@pytest.mark.parametrize("fast_path", [True, False])
def test_codex_r13_p0_1_reset_clears_runtime_history_block_and_retry_tracks_across_runs(
    monkeypatch, tmp_path, auto_expiry, fast_path
):
    """Round 13 P0 #1: reset_ibkr_history_health() must also clear in-process history block
    and attempt-tracking caches so a second run in the same process retries recovery rather
    than accepting stale cached bars with zero requests."""
    from lumibot.tools import ibkr_history_health as health

    ny = lambda s: pd.Timestamp(s, tz=LUMIBOT_DEFAULT_PYTZ).to_pydatetime()
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    _, _, _, resolved = _setup_expired_prefix_env(
        monkeypatch,
        tmp_path,
        symbol="MNQ",
        full_start=ny("2024-04-01"),
        full_end=ny("2025-07-01"),
        cutoff_date=date(2024, 12, 1),
    )
    for _name, exp, ss, se in resolved:
        idx = pd.date_range(ss - timedelta(days=2), se + timedelta(days=2), freq="60min", tz="UTC")
        if exp.year == 2025 and exp.month == 3:
            idx = idx[idx < pd.Timestamp("2024-12-20", tz="UTC")]
        path = ibkr_helper._cache_file_for(
            asset=Asset("MNQ", asset_type="future", expiration=exp),
            quote=usd,
            timestep="hour",
            exchange="CME",
            source="Trades",
            include_after_hours=True,
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=500.0),
            index=idx,
        ).to_parquet(path)

    calls = []

    def _request(**kw):
        end_ts = pd.Timestamp(kw["start_time"])
        calls.append(end_ts)
        if end_ts < pd.Timestamp("2024-12-12", tz="UTC"):
            ix = [pd.Timestamp("2024-12-10 05:06", tz="UTC")]
            return {
                "volumeFactor": 1,
                "data": [
                    dict(t=int(ts.timestamp() * 1000), o=20000.0, h=20010.0, l=19990.0, c=20005.0, v=500.0)
                    for ts in ix
                ],
            }
        raise TimeoutError("history timed out")

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_request", _request)
    asset = (
        Asset("MNQ", asset_type="future", auto_expiry="auto")
        if auto_expiry
        else Asset("MNQ", asset_type="cont_future")
    )
    start, end, when = ny("2024-10-01 12:00"), ny("2025-02-10 16:00"), ny("2025-02-05 12:00")

    for run_idx in range(2):
        health.reset_ibkr_history_health()
        monkeypatch.setattr(health, "_RECORD_FAST_PATH", fast_path)
        calls.clear()
        df = ibkr_helper.get_price_data(asset=asset, quote=usd, timestep="hour", start_dt=start, end_dt=end, exchange="CME")
        window = df.loc[df.index <= pd.Timestamp(when)].tail(900)
        assert len(window) == 900
        health.record_required_history(asset=asset, timestep="hour", requested_bars=900, frame=window, when=when)
        snap = health.ibkr_history_health_snapshot()
        assert len(calls) > 0, (auto_expiry, fast_path, run_idx)
        assert snap["required_complete"] is False, (auto_expiry, fast_path, run_idx, snap)


@pytest.mark.parametrize("auto_expiry", [False, True])
@pytest.mark.parametrize("kind", ["empty_tail", "timeout", "524", "stub", "hole", "control"])
@pytest.mark.parametrize("fast_path", [True, False])
def test_codex_r13_p0_2_and_p1_4_real_pagination_incomplete_stub_hole_and_empty_tail_subrange(
    monkeypatch, tmp_path, auto_expiry, kind, fast_path
):
    """Round 13 P0 #2 & P1 #4: Real pagination responses returning an underfilled stub or
    25-day interior hole must fail Feb 5 validation, while an empty/timed-out refresh from
    Dec 19 onward must keep earlier complete Dec 17 decisions valid."""
    from lumibot.tools import ibkr_history_health as health

    health.reset_ibkr_history_health()
    monkeypatch.setattr(health, "_RECORD_FAST_PATH", fast_path)
    ny = lambda s: pd.Timestamp(s, tz=LUMIBOT_DEFAULT_PYTZ).to_pydatetime()
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    _, _, _, resolved = _setup_expired_prefix_env(
        monkeypatch,
        tmp_path,
        symbol="MNQ",
        full_start=ny("2024-04-01"),
        full_end=ny("2025-07-01"),
        cutoff_date=date(2024, 12, 1),
    )
    for _name, exp, ss, se in resolved:
        idx = pd.date_range(ss - timedelta(days=2), se + timedelta(days=2), freq="60min", tz="UTC")
        if exp.year == 2025 and exp.month == 3 and kind != "control":
            idx = idx[idx < pd.Timestamp("2024-12-20", tz="UTC")]
        path = ibkr_helper._cache_file_for(
            asset=Asset("MNQ", asset_type="future", expiration=exp),
            quote=usd,
            timestep="hour",
            exchange="CME",
            source="Trades",
            include_after_hours=True,
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=500.0),
            index=idx,
        ).to_parquet(path)

    def _request(**kw):
        end_ts = pd.Timestamp(kw["start_time"])
        if end_ts < pd.Timestamp("2024-12-12", tz="UTC"):
            ix = [pd.Timestamp("2024-12-10 05:06", tz="UTC")]
        elif kind == "empty_tail":
            ix = []
        elif kind == "timeout":
            raise TimeoutError("history timed out")
        elif kind == "524":
            raise RuntimeError("HTTP 524")
        elif kind == "stub":
            ix = pd.date_range("2024-12-19 23:06", periods=2, freq="60min", tz="UTC")
        elif kind == "hole":
            ix = pd.date_range(pd.Timestamp("2025-01-14 00:06", tz="UTC"), end=end_ts.tz_convert("UTC"), freq="60min").union(
                [pd.Timestamp("2024-12-19 23:06", tz="UTC")]
            )
        else:
            raise AssertionError(kind)
        return {
            "volumeFactor": 1,
            "data": [
                dict(t=int(ts.timestamp() * 1000), o=20000.0, h=20010.0, l=19990.0, c=20005.0, v=500.0)
                for ts in ix
            ],
        }

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_request", _request)
    asset = (
        Asset("MNQ", asset_type="future", auto_expiry="auto")
        if auto_expiry
        else Asset("MNQ", asset_type="cont_future")
    )
    start, end = ny("2024-10-01 12:00"), ny("2025-02-10 16:00")
    df = ibkr_helper.get_price_data(asset=asset, quote=usd, timestep="hour", start_dt=start, end_dt=end, exchange="CME")

    # Earlier Dec 17 decision (before Dec 19 tail issue) stays valid
    early_when = ny("2024-12-17 12:00")
    early_win = df.loc[df.index <= pd.Timestamp(early_when)].tail(900)
    assert len(early_win) == 900
    health.record_required_history(asset=asset, timestep="hour", requested_bars=900, frame=early_win, when=early_when)
    assert health.ibkr_history_health_snapshot()["required_complete"] is True, (auto_expiry, kind, fast_path)

    # Later Feb 5 decision fails for every incomplete kind and passes only for control
    late_when = ny("2025-02-05 12:00")
    late_win = df.loc[df.index <= pd.Timestamp(late_when)].tail(900)
    assert len(late_win) == 900
    health.record_required_history(asset=asset, timestep="hour", requested_bars=900, frame=late_win, when=late_when)
    assert health.ibkr_history_health_snapshot()["required_complete"] is (kind == "control"), (auto_expiry, kind, fast_path)


def test_codex_r13_p0_3_queue_transport_status_codes_and_wrong_root_never_skipped(monkeypatch, tmp_path):
    """Round 13 P0 #3: Non-200 HTTP 408/429/5xx status tuples from QueueClient.execute_request
    must raise with structured provider_details, and wrong-root/error responses must never be
    silently skipped as missing assets when a peer asset has data."""
    from types import SimpleNamespace

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health

    transport_cases = [
        (None, 408),
        (None, 429),
        (None, 503),
        (None, 524),
        ({"error": "gateway down"}, 503),
        ({"error": "gateway down", "status_code": 503}, 200),
        ({"MNQ": [{"symbol": "MES", "expirationDate": 20280317, "conid": 101}]}, 200),
        ({"error": "gateway down"}, 200),
        ({"error": "rate limited", "status_code": 429}, 200),
    ]
    start = datetime(2024, 10, 1, 16, 0, tzinfo=timezone.utc)
    end = datetime(2025, 2, 10, 21, 0, tzinfo=timezone.utc)
    when = datetime(2025, 2, 5, 17, 0, tzinfo=timezone.utc)
    mnq = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

    for idx, (payload, code) in enumerate(transport_cases):
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / f"tr_{idx}"))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)
        calls = []
        monkeypatch.setattr(
            qclient,
            "get_queue_client",
            lambda _p=payload, _c=code: SimpleNamespace(
                execute_request=lambda **kw: (calls.append(kw["path"]), (_p, _c))[1]
            ),
        )
        segs = ibkr_helper._resolve_cont_future_segments(asset=mnq, start_dt=start, end_dt=end, exchange="CME", timestep="hour")
        assert segs == [] and calls, (payload, code)
        health.mark_asset_has_data(mes)
        health.record_required_history(asset=mnq, timestep="hour", requested_bars=900, frame=pd.DataFrame(), when=when)
        snap = health.ibkr_history_health_snapshot()
        assert snap["required_complete"] is False and not snap["skipped_assets"], (payload, code, snap)


def test_codex_r13_p1_8_delayed_s3_publication_and_tws_negative_marker_respect_reset_generation(monkeypatch, tmp_path):
    """Round 13 P1 #8: A delayed S3 merge-upload retry and an in-flight empty TWS lookup must
    re-check the reset generation before writing to S3, local conids.json, or negative cache."""
    import json
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode
    from tests.test_ibkr_registry_publication import Registry

    # 1. Delayed S3 publication race
    health.reset_ibkr_history_health()
    race_dir = tmp_path / "s3_race"
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(race_dir))
    monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    waiting, release = Event(), Event()
    calls = []

    class _SlowRead(Registry):
        def get_object(self, **kw):
            resp = super().get_object(**kw)
            if not waiting.is_set():
                waiting.set()
                assert release.wait(timeout=10)
            return resp

    s3 = _SlowRead({})
    manager = SimpleNamespace(
        enabled=True,
        mode=CacheMode.S3_READWRITE,
        _settings=SimpleNamespace(backend="s3", bucket="test-bucket", version="v1"),
        remote_key_for=lambda *a, **k: "ibkr/conids.json",
        _get_client=lambda: s3,
        ensure_local_file=lambda *a, **k: None,
        on_local_update=lambda *a, **k: None,
    )
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: manager)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: (
            calls.append(kw),
            {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": 101 if len(calls) == 1 else 202}]},
        )[1],
    )
    fut_asset = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(ibkr_helper._resolve_conid, asset=fut_asset, quote=None, exchange="CME")
        assert waiting.wait(timeout=4)
        try:
            health.reset_ibkr_history_health()
            new_val = ibkr_helper._resolve_conid(asset=fut_asset, quote=None, exchange="CME", force_refresh=True)
        finally:
            release.set()
        old.result(timeout=8)
    disk = json.loads((race_dir / "ibkr" / "conids.json").read_text())
    assert new_val == 202 and set(disk.values()) == set(s3.mapping.values()) == {202}

    # 2. In-flight empty TWS lookup must not write 15-minute negative marker after reset
    health.reset_ibkr_history_health()
    neg_dir = tmp_path / "neg_race"
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(neg_dir))
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
    tws_wait, tws_rel = Event(), Event()
    neg_calls = []

    def _neg_send(**kw):
        neg_calls.append(kw["url"])
        if "/tws/" in kw["url"]:
            tws_wait.set()
            assert tws_rel.wait(timeout=6)
            return {"contracts": []}
        if len(neg_calls) == 1:
            return {"MNQ": []}
        return {"MNQ": [{"symbol": "MNQ", "expirationDate": 20250321, "conid": 202}]}

    monkeypatch.setattr(ibkr_helper, "queue_request", _neg_send)
    exp_asset = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
    with ThreadPoolExecutor(1) as pool:
        old_tws = pool.submit(ibkr_helper._resolve_conid, asset=exp_asset, quote=None, exchange="CME")
        assert tws_wait.wait(timeout=4)
        try:
            health.reset_ibkr_history_health()
            assert ibkr_helper._resolve_conid(asset=exp_asset, quote=None, exchange="CME", force_refresh=True) == 202
        finally:
            tws_rel.set()
        with pytest.raises(RuntimeError):
            old_tws.result(timeout=4)
    assert not ibkr_helper._NEGATIVE_CONID_CACHE
    assert not ibkr_helper._negative_conid_cache_file().exists()
    assert ibkr_helper._lookup_conid_future(asset=exp_asset, exchange="CME") == 202


def test_codex_r13_p1_9_trsrv_futures_rejects_bool_float_invalid_dates_errors_and_conflicts(monkeypatch, tmp_path):
    """Round 13 P1 #9: _lookup_conid_future must reject bool/float conids, invalid calendar
    dates (March 32, month 13), valid-looking lists paired with 429/503 error fields, null or
    nested-error roots, wrong exchange/secType, and conflicting duplicate dates without caching
    or writing persistent negative markers."""
    from lumibot.tools import ibkr_history_health as health

    def _c(conid=101, exp=20280317, **kw):
        return {"MNQ": [{"symbol": "MNQ", "conid": conid, "expirationDate": exp, **kw}]}

    good = _c(202)
    bad_payloads = [
        _c(True),
        _c(101.9),
        _c(101, 20280332),
        _c(101, 20281317),
        dict(_c(), error="rate limited", status_code=429),
        dict(_c(), status_code=503),
        {"MNQ": None},
        {"MNQ": {"error": "service unavailable", "status_code": 503}},
        {"MNQ": [], "status": 503},
        {"MNQ": [], "message": "Temporarily unavailable"},
        _c(exchange="NYMEX"),
        _c(secType="STK"),
        {"MNQ": [_c(101)["MNQ"][0], _c(202)["MNQ"][0]]},
    ]

    for idx, bad in enumerate(bad_payloads):
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / f"p13_{idx}"))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        calls = []
        monkeypatch.setattr(
            ibkr_helper,
            "queue_request",
            lambda _b=bad, **kw: (calls.append(kw), _b if len(calls) == 1 else good)[1],
        )
        fut = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
        with pytest.raises(Exception):
            ibkr_helper._lookup_conid_future(asset=fut, exchange="CME", mapping={}, keys_added=set())
        assert not ibkr_helper._NEGATIVE_CONID_CACHE, bad
        assert ibkr_helper._lookup_conid_future(asset=fut, exchange="CME", mapping={}, keys_added=set()) == 202
        assert len(calls) == 2, bad


def _r14_ny(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> datetime:
    return LUMIBOT_DEFAULT_PYTZ.localize(datetime(year, month, day, hour, minute))


@pytest.mark.parametrize("auto", [False, True])
@pytest.mark.parametrize("fast", [False, True])
@pytest.mark.parametrize("step,span", [("5min", 0), ("5min", 8), ("5min", 48), ("hour", 48), ("5min", 72)])
def test_r14_incomplete_futures_intraday_cache_gap_repair_and_session_coverage(
    monkeypatch, tmp_path, auto, fast, step, span
):
    """Timed-out or empty futures intraday gap repairs and 8h/48h/72h open weekday holes must
    always fail required-history validation on both fast and full paths for cont_future and auto_expiry."""
    from lumibot.backtesting import BacktestingBroker
    from lumibot.strategies import Strategy
    from lumibot.tools import ibkr_history_health as health

    class _NoopStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1D"

        def on_trading_iteration(self):
            pass

    start = _r14_ny(2024, 10, 1, 12, 0)
    end = _r14_ny(2025, 2, 10, 16, 0)
    orig_repair = ibkr_helper._repair_futures_minute_gaps
    _, _, _, resolved = _setup_expired_prefix_env(
        monkeypatch,
        tmp_path,
        symbol="MNQ",
        full_start=_r14_ny(2024, 4, 1),
        full_end=_r14_ny(2025, 7, 1),
        cutoff_date=date(2024, 12, 1),
    )
    monkeypatch.setattr(ibkr_helper, "_repair_futures_minute_gaps", orig_repair)
    monkeypatch.setattr(health, "_RECORD_FAST_PATH", fast)

    usd = Asset("USD", "forex")
    hole = pd.Timestamp(_r14_ny(2025, 2, 3, 8, 0))
    for _name, exp, ss, se in resolved:
        idx = pd.date_range(
            pd.Timestamp(ss).floor("h") - timedelta(days=2),
            se + timedelta(days=2),
            freq="60min" if step == "hour" else step,
            tz="UTC",
        )
        et = idx.tz_convert("America/New_York")
        idx = idx[
            ((et.weekday < 5) & (et.hour != 17) & ~((et.weekday == 4) & (et.hour >= 17)))
            | ((et.weekday == 6) & (et.hour >= 18))
        ]
        if span:
            idx = idx[(idx < hole) | (idx >= hole + timedelta(hours=span))]
        path = ibkr_helper._cache_file_for(
            asset=Asset("MNQ", asset_type="future", expiration=exp),
            quote=usd,
            timestep=step,
            exchange="CME",
            source="Trades",
            include_after_hours=True,
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=500.0),
            index=idx,
        ).to_parquet(path)

    def _timeout_req(**kw):
        if span:
            raise TimeoutError("history timed out")
        raise AssertionError(kw)

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_request", _timeout_req)
    router = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=end,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
        config={"backtesting_data_routing": {"default": "ibkr", "futures": "ibkr"}},
    )
    router.load_data()
    broker = BacktestingBroker(data_source=router)
    strat = _NoopStrat(broker=broker)
    strat.initialize()
    strat._set_cash_position(100000.0)
    asset = Asset("MNQ", asset_type="future", auto_expiry="auto") if auto else Asset("MNQ", asset_type="cont_future")
    broker._update_datetime(_r14_ny(2025, 2, 5, 12, 0))
    bars = strat.get_historical_prices(asset, 900, timestep=step, quote=usd)
    assert bars is not None and len(bars.df) == 900
    snap = health.ibkr_history_health_snapshot()
    assert snap["required_complete"] is (not span), (step, span, auto, fast, snap["series"])


@pytest.mark.parametrize("case", [408, 429, 500, 503, "auth", "dead", "empty", "wrongroot", "tws_error", "tws_bad"])
def test_r14_real_queue_client_polling_preserves_structured_errors_and_never_skips_asset(
    monkeypatch, tmp_path, case
):
    """Real QueueClient HTTP polling must preserve structured status/classification on 408/429/500/503,
    auth failures, dead jobs, empty/wrongroot payloads, and TWS error/bad payloads so MNQ is never
    silently moved into skipped_assets when another symbol has data."""
    from types import SimpleNamespace

    from lumibot.backtesting import BacktestingBroker
    from lumibot.strategies import Strategy
    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health

    class _NoopStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1D"

        def on_trading_iteration(self):
            pass

    def _resp(code, body):
        return SimpleNamespace(status_code=code, json=lambda: body, raise_for_status=lambda: None)

    health.reset_ibkr_history_health()
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
    monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)

    calls = []
    poll = qclient.QueueClient("http://localhost:8080", "test-key")

    class _HTTP:
        def post(self, url, json, **kwargs):
            assert url.endswith("/submit")
            calls.append(json["path"])
            return _resp(200, {"request_id": f"req{len(calls)}", "status": "pending"})

        def get(self, url, **kwargs):
            if "/status/" in url:
                if case == "auth":
                    return _resp(200, {"status": "failed", "last_error": "401 Unauthorized"})
                if case == "dead":
                    return _resp(
                        200,
                        {
                            "status": "dead",
                            "last_error": "provider unavailable",
                            "error_details": {"classification": "upstream_error", "status_code": 503},
                        },
                    )
                if case in (500, 503, 429, 408):
                    return _resp(
                        200,
                        {
                            "status": "failed",
                            "last_error": "provider unavailable",
                            "error_details": {"classification": "upstream_error", "status_code": case},
                        },
                    )
                return _resp(200, {"status": "completed"})
            assert url.endswith("/result")
            if isinstance(case, int):
                return _resp(case, {"error": "provider unavailable"})
            if case == "empty":
                return _resp(200, {"result": {}})
            if case == "wrongroot":
                return _resp(200, {"result": {"MES": []}})
            result = {"MNQ": []}
            if "/tws/" in calls[-1]:
                result = (
                    {"contracts": [], "error": "backend failed", "status_code": 503}
                    if case == "tws_error"
                    else {"contracts": None}
                )
            return _resp(200, {"result": result})

    monkeypatch.setattr(poll, "_get_session", lambda: _HTTP())
    monkeypatch.setattr(qclient, "get_queue_client", lambda: poll)

    router = RoutedBacktestingPandas(
        datetime_start=_r14_ny(2024, 10, 1, 12, 0),
        datetime_end=_r14_ny(2025, 2, 10, 16, 0),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
        config={"backtesting_data_routing": {"default": "ibkr", "futures": "ibkr"}},
    )
    router.load_data()
    broker = BacktestingBroker(data_source=router)
    strat = _NoopStrat(broker=broker)
    strat.initialize()
    strat._set_cash_position(100000.0)
    broker._update_datetime(_r14_ny(2025, 2, 5, 12, 0))
    health.mark_asset_has_data(Asset("MES", asset_type="cont_future"))
    strat.get_historical_prices(Asset("MNQ", asset_type="cont_future"), 900, timestep="hour", quote=Asset("USD", "forex"))
    snap = health.ibkr_history_health_snapshot()
    assert "ibkr/trsrv/futures" in calls
    assert not snap["required_complete"] and not snap["skipped_assets"], (case, snap["skipped_assets"])


def test_r14_trsrv_and_tws_malformed_or_error_envelopes_rejected_before_caching(monkeypatch, tmp_path):
    """Empty maps, nested row errors, top-level status/errors, malformed alternate date fields,
    one conid mapped to two expiries, and TWS 503 error envelopes must all fail before positive or
    negative caching."""
    from lumibot.tools import ibkr_history_health as health

    def _row(conid=101, exp=20280317, **kw):
        return {"MNQ": [{"symbol": "MNQ", "conid": conid, "expirationDate": exp, **kw}]}

    good = _row(202)
    bad_trsrv = [
        {},
        _row(error="gateway down", status_code=503),
        dict(_row(), status="error", message="service unavailable"),
        {"MNQ": [], "errors": ["service unavailable"]},
        dict(_row(), error="rate limited", status_code=429),
        _row(exp=20280332, ltd=20280317),
        {"MNQ": [_row()["MNQ"][0], _row(exp=20280616)["MNQ"][0]]},
    ]
    for idx, bad in enumerate(bad_trsrv):
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / f"trsrv_{idx}"))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        calls = []
        monkeypatch.setattr(
            ibkr_helper,
            "queue_request",
            lambda _b=bad, **kw: (calls.append(kw), _b if len(calls) == 1 else good)[1],
        )
        fut = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
        with pytest.raises(Exception):
            ibkr_helper._lookup_conid_future(asset=fut, exchange="CME", mapping={}, keys_added=set())
        assert not ibkr_helper._NEGATIVE_CONID_CACHE, bad
        assert ibkr_helper._lookup_conid_future(asset=fut, exchange="CME", mapping={}, keys_added=set()) == 202
        assert len(calls) == 2, bad

    for kind in ("valid", "malformed", "empty", "positive"):
        health.reset_ibkr_history_health()
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / f"tws_{kind}"))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        tws_calls = []

        def _send_tws(_kind=kind, **kw):
            if "/tws/" not in kw["url"]:
                return {"MNQ": []}
            tws_calls.append(kw["querystring"])
            rows = lambda v: [
                {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "expiry": "20250321", "conid": v}
            ]
            if len(tws_calls) == 1:
                if _kind == "malformed":
                    return {}
                if _kind == "empty":
                    return {"contracts": [], "error": "gateway down", "status_code": 503}
                if _kind == "positive":
                    return {"contracts": rows(101), "error": "gateway down", "status_code": 503}
                return {"contracts": rows(202)}
            return {"contracts": rows(202)}

        monkeypatch.setattr(ibkr_helper, "queue_request", _send_tws)
        exp_asset = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
        out = []
        for _ in range(2):
            try:
                out.append(ibkr_helper._resolve_conid(asset=exp_asset, quote=None, exchange="CME"))
            except RuntimeError as exc:
                out.append(str(exc))
        if kind == "valid":
            assert out == [202, 202] and len(tws_calls) == 1
        else:
            assert isinstance(out[0], str) and out[1] == 202 and len(tws_calls) == 2, (kind, out, tws_calls)
            assert not ibkr_helper._NEGATIVE_CONID_CACHE, kind


def test_r14_force_refresh_supersedes_inflight_conid_and_trsrv_requests(monkeypatch, tmp_path):
    """An older in-flight lookup returning 101 after force_refresh=True resolves 202 in the same
    run must not overwrite runtime conid cache, conids.json, or _RUNTIME_TRSRV_FUTURES_CACHE."""
    import json
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from lumibot.tools import ibkr_history_health as health

    health.reset_ibkr_history_health()
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())

    waiting, release = Event(), Event()
    calls = []

    def _good(v):
        return {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": v}]}

    def _send(**kw):
        calls.append(kw["querystring"])
        if len(calls) == 1:
            waiting.set()
            assert release.wait(timeout=6)
            return _good(101)
        return _good(202)

    monkeypatch.setattr(ibkr_helper, "queue_request", _send)
    fut = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(ibkr_helper._resolve_conid, asset=fut, quote=None, exchange="CME")
        assert waiting.wait(timeout=4)
        try:
            fresh = ibkr_helper._resolve_conid(asset=fut, quote=None, exchange="CME", force_refresh=True)
        finally:
            release.set()
        assert old.result(timeout=4) == 101

    assert fresh == 202
    assert ibkr_helper._resolve_conid(asset=fut, quote=None, exchange="CME") == 202
    assert ibkr_helper._lookup_conid_future(asset=fut, exchange="CME", mapping={}, keys_added=set()) == 202
    disk = json.loads((tmp_path / "ibkr" / "conids.json").read_text())
    assert set(disk.values()) == {202}, disk


def test_r14_delayed_v1_namespace_seed_and_strict_registry_identity_validation(monkeypatch, tmp_path):
    """A delayed v1 namespace seed cannot overwrite post-reset conids.json, and corrupt bool/float/
    impossible-calendar-date entries in local or seeded conids.json must fall through to fresh resolution."""
    import io
    import json
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    def _good(v):
        return {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": v}]}

    cases = [
        ("race", 101, "20280317"),
        ("local", True, "20280317"),
        ("local", 101.9, "20280316"),
        ("local", 101, "20280332"),
        ("seed", True, "20280317"),
        ("seed", 101.9, "20280317"),
        ("seed", 101, "20280332"),
        ("local", 202, "20280317"),
        ("seed", 202, "20280317"),
    ]
    for idx, (mode, value, expiry) in enumerate(cases):
        case_dir = tmp_path / f"reg_{idx}_{mode}"
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(case_dir))
        monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})

        waiting, release = Event(), Event()
        key = ibkr_helper.IbkrConidKey("future", "MNQ", "", "CME", expiry).to_key()

        class _S3:
            def get_object(self, **kw):
                assert kw["Key"] == "v1/ibkr/conids.json"
                if mode == "race" and not waiting.is_set():
                    waiting.set()
                    assert release.wait(timeout=8)
                return {"Body": io.BytesIO(json.dumps({key: value}).encode())}

        cache = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READONLY,
            _settings=SimpleNamespace(backend="s3", bucket="test-bucket", version="v2"),
            _get_client=lambda: _S3(),
            ensure_local_file=lambda *a, **k: None,
            on_local_update=lambda *a, **k: None,
        )
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: cache)
        monkeypatch.setattr(ibkr_helper, "queue_request", lambda **kw: _good(202))
        fut = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
        path = case_dir / "ibkr" / "conids.json"
        if mode == "local":
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({key: value}))
        if mode == "race":
            with ThreadPoolExecutor(1) as pool:
                old = pool.submit(ibkr_helper._resolve_conid, asset=fut, quote=None, exchange="CME")
                assert waiting.wait(timeout=4)
                try:
                    health.reset_ibkr_history_health()
                    assert ibkr_helper._resolve_conid(asset=fut, quote=None, exchange="CME", force_refresh=True) == 202
                finally:
                    release.set()
                old.result(timeout=5)
        hot = ibkr_helper._resolve_conid(asset=fut, quote=None, exchange="CME")
        health.reset_ibkr_history_health()
        after = ibkr_helper._resolve_conid(asset=fut, quote=None, exchange="CME")
        assert hot == after == 202, (mode, value, expiry, hot, after)


def test_r15_futures_open_holes_zero_unnecessary_calendar_scans_and_regular_hours_scope(monkeypatch, tmp_path):
    """Spans below min_open + bar_step (e.g. 6h-apart 1-minute bars) must invoke 0 calendar scans,
    and regular-hours futures requests (include_after_hours=False) must accept complete 08:00-17:00
    sessions without overnight repair requests or coverage failures."""
    from lumibot.tools import ibkr_history_health as health

    # 1. Zero calendar scans for 6h-apart 1-minute bars (5h59m missing < 6h threshold)
    idx_6h = pd.date_range("2025-01-06 00:00", periods=40, freq="6h", tz="America/New_York")
    df_6h = pd.DataFrame(dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=100.0), index=idx_6h)
    scan_calls = []
    orig_open_segs = ibkr_helper._futures_open_segments

    def _counting_open_segs(start, end, symbol, **kw):
        scan_calls.append(int((end - start).total_seconds()))
        return orig_open_segs(start, end, symbol, **kw)

    monkeypatch.setattr(ibkr_helper, "_futures_open_segments", _counting_open_segs)
    assert ibkr_helper._futures_intraday_open_holes(df_6h, symbol="MNQ", bar_step=timedelta(minutes=1)) == []
    assert scan_calls == [], f"Expected 0 calendar scans on 6h-apart 1m bars, got {scan_calls}"
    monkeypatch.setattr(ibkr_helper, "_futures_open_segments", orig_open_segs)

    # 2. Regular-hours (include_after_hours=False) vs extended-hours (True) session scope
    usd = Asset("USD", "forex")
    exp_asset = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
    for ahr in (False, True):
        for step in ("hour", "5min"):
            case_dir = tmp_path / f"sess_{ahr}_{step}"
            health.reset_ibkr_history_health()
            monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
            monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
            monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(case_dir))
            monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
            monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
            monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
            monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
            monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)
            monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 101)

            args = dict(asset=exp_asset, quote=usd, timestep=step, exchange="CME", source="Trades", include_after_hours=ahr)
            path = ibkr_helper._cache_file_for(**args)
            path.parent.mkdir(parents=True, exist_ok=True)
            first = pd.Timestamp("2025-02-03 08:00", tz="America/New_York")
            end = pd.Timestamp("2025-02-04 16:59", tz="America/New_York")
            ix = pd.date_range(first, end, freq="h" if step == "hour" else step)
            ix = ix[ix.hour != 17] if ahr else ix[((ix.hour * 60 + ix.minute) >= 480) & (ix.hour < 17)]
            pd.DataFrame(dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=500.0), index=ix).to_parquet(path)

            repair_calls = []
            monkeypatch.setattr(
                ibkr_helper,
                "_fetch_history_between_dates",
                lambda **kw: (repair_calls.append((kw["start_dt"], kw["end_dt"])), pd.DataFrame())[1],
            )
            frame = ibkr_helper.get_price_data(**args, start_dt=ix[0].to_pydatetime(), end_dt=ix[-1].to_pydatetime())
            health.record_required_history(
                asset=exp_asset, timestep=step, requested_bars=len(ix), frame=frame, when=ix[-1].to_pydatetime()
            )
            snap = health.ibkr_history_health_snapshot()
            assert frame.index.equals(ix)
            assert repair_calls == [], (ahr, step, repair_calls)
            assert snap["required_complete"] is True, (ahr, step, snap["series"])


def test_r15_queue_failed_and_200_envelope_and_503_wrapping_429_preserve_rate_limit(monkeypatch, tmp_path):
    """QueueClient must never return HTTP 200 results from failed jobs or error envelopes as
    empty contracts, and HTTP 503 wrapping provider 429 must retain rate_limited classification."""
    from types import SimpleNamespace

    from lumibot.backtesting import BacktestingBroker
    from lumibot.strategies import Strategy
    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health

    class _NoopStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1D"

        def on_trading_iteration(self):
            pass

    def _resp(code, body):
        return SimpleNamespace(status_code=code, json=lambda: body, raise_for_status=lambda: None)

    def _install_http(mode: str, code: int = 200):
        calls = []
        poll = qclient.QueueClient("http://localhost:8080", "test-key")
        details = {"classification": "rate_limited", "status_code": 429, "error": "provider rate limit"}

        class _HTTP:
            def post(self, url, json, **kwargs):
                calls.append(json["path"])
                return _resp(200, {"request_id": f"r15_{len(calls)}", "status": "pending"})

            def get(self, url, **kwargs):
                if "/status/" in url:
                    if mode == "failed":
                        return _resp(200, {"status": "failed", "last_error": "provider rate limit", "error_details": details})
                    return _resp(200, {"status": "completed"})
                result = {"contracts": []} if "/tws/" in calls[-1] else {"MNQ": []}
                if code != 200:
                    return _resp(code, {"error": "gateway failed", "error_details": details})
                if mode == "envelope":
                    return _resp(
                        200,
                        {"status": "failed", "error_details": details, "error": "provider rate limit", "result": result},
                    )
                return _resp(200, {"result": result})

        monkeypatch.setattr(poll, "_get_session", lambda: _HTTP())
        monkeypatch.setattr(qclient, "get_queue_client", lambda: poll)
        return calls

    for mode in ("failed", "envelope"):
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / f"q_{mode}"))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)
        calls = _install_http(mode, code=200)
        router = RoutedBacktestingPandas(
            datetime_start=_r14_ny(2024, 10, 1, 12, 0),
            datetime_end=_r14_ny(2025, 2, 10, 16, 0),
            show_progress_bar=False,
            log_backtest_progress_to_file=False,
            config={"backtesting_data_routing": {"default": "ibkr", "futures": "ibkr"}},
        )
        router.load_data()
        broker = BacktestingBroker(data_source=router)
        strat = _NoopStrat(broker=broker)
        strat.initialize()
        strat._set_cash_position(100000.0)
        broker._update_datetime(_r14_ny(2025, 2, 5, 12, 0))
        health.mark_asset_has_data(Asset("MES", asset_type="cont_future"))
        strat.get_historical_prices(Asset("MNQ", asset_type="cont_future"), 900, timestep="hour", quote=Asset("USD", "forex"))
        snap = health.ibkr_history_health_snapshot()
        assert "ibkr/trsrv/futures" in calls
        assert not snap["required_complete"] and not snap["skipped_assets"], (mode, snap)
        assert not ibkr_helper._NEGATIVE_CONID_CACHE, mode

    for code in (500, 503, 429):
        health.reset_ibkr_history_health()
        _install_http("failed", code=code)
        with pytest.raises(Exception) as exc_info:
            qclient.queue_request(
                "http://localhost:8080/ibkr/trsrv/futures", {"symbols": "MNQ"}, timeout=5, max_timeout_attempts=1
            )
        assert health.classify_history_failure(exc_info.value).reason == "rate_limited", (
            code,
            getattr(exc_info.value, "provider_details", None),
        )


def test_r15_tws_row_error_bulk_force_refresh_and_late_tws_negative_races(monkeypatch, tmp_path):
    """TWS row-level errors must fail before caching; a blocked lookup for another expiry must not
    overwrite a force-refreshed contract in memory, disk, or S3; and a delayed empty TWS response
    after same-expiry force refresh must not recreate a negative cache entry."""
    import io
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    def _prep(sub: str):
        case_dir = tmp_path / sub
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(case_dir))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        return case_dir / "ibkr" / "conids.json"

    # 1. TWS contract row carrying its own 503 error envelope
    reg1 = _prep("tws_row_err")
    exp_asset = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
    tws_calls = []

    def _tws_row_queue(**kw):
        if "/tws/" not in kw["url"]:
            return {"MNQ": []}
        tws_calls.append(kw["querystring"])
        bad = len(tws_calls) == 1
        row = dict(symbol="MNQ", exchange="CME", secType="FUT", currency="USD", expiry="20250321", conid=101 if bad else 202)
        if bad:
            row.update(error="gateway down", status_code=503)
        return {"contracts": [row]}

    monkeypatch.setattr(ibkr_helper, "queue_request", _tws_row_queue)
    with pytest.raises(RuntimeError):
        ibkr_helper._resolve_conid(asset=exp_asset, quote=None, exchange="CME")
    assert ibkr_helper._resolve_conid(asset=exp_asset, quote=None, exchange="CME") == 202
    assert len(tws_calls) == 2
    assert set(json.loads(reg1.read_text()).values()) == {202}

    # 2. Bulk resolution for another expiry (June) must not overwrite force-refreshed March on disk or S3
    reg2 = _prep("bulk_remote")
    writes = []

    class _MockStore:
        def get_object(self, **kw):
            return {"Body": io.BytesIO(json.dumps(writes[-1] if writes else {}).encode()), "ETag": str(len(writes))}

        def put_object(self, **kw):
            assert kw["IfMatch"] == str(len(writes))
            writes.append(json.loads(kw["Body"]))

    s3_cache = SimpleNamespace(
        enabled=True,
        mode=CacheMode.S3_READWRITE,
        _settings=SimpleNamespace(backend="s3", bucket="test", version="v1"),
        _get_client=lambda: _MockStore(),
        ensure_local_file=lambda *a, **k: None,
        on_local_update=lambda *a, **k: None,
        remote_key_for=lambda *a, **k: "v1/ibkr/conids.json",
    )
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: s3_cache)
    monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
    entered, release = Event(), Event()
    bulk_calls = []

    def _bulk_queue(**kw):
        bulk_calls.append(kw["querystring"])
        is_old = len(bulk_calls) == 1
        if is_old:
            entered.set()
            assert release.wait(timeout=10)
        return {
            "MNQ": [
                {"symbol": "MNQ", "expirationDate": 20280317, "conid": 101 if is_old else 202},
                {"symbol": "MNQ", "expirationDate": 20280616, "conid": 303},
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", _bulk_queue)
    march_asset = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
    june_asset = Asset("MNQ", asset_type="future", expiration=date(2028, 6, 16))
    march_key = "future|MNQ||CME|20280317"
    with ThreadPoolExecutor(1) as pool:
        old_fut = pool.submit(ibkr_helper._resolve_conid, asset=june_asset, quote=None, exchange="CME")
        assert entered.wait(timeout=6)
        try:
            assert ibkr_helper._resolve_conid(asset=march_asset, quote=None, exchange="CME", force_refresh=True) == 202
            assert writes[-1][march_key] == 202
        finally:
            release.set()
        old_fut.result(timeout=6)
    assert writes[-1][march_key] == 202
    assert json.loads(reg2.read_text())[march_key] == 202
    health.reset_ibkr_history_health()
    assert ibkr_helper._resolve_conid(asset=march_asset, quote=None, exchange="CME") == 202

    # 3. Late empty TWS response after same-expiry force refresh must not recreate negative cache
    _prep("late_tws_neg")
    neg_entered, neg_release = Event(), Event()
    neg_calls = []

    def _late_tws_queue(**kw):
        if "/tws/" not in kw["url"]:
            return {"MNQ": []}
        neg_calls.append(kw["querystring"])
        if len(neg_calls) == 1:
            neg_entered.set()
            assert neg_release.wait(timeout=10)
            return {"contracts": []}
        return {
            "contracts": [
                {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "expiry": "20250321", "conid": 202}
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", _late_tws_queue)
    with ThreadPoolExecutor(1) as pool:
        old_empty = pool.submit(ibkr_helper._resolve_conid, asset=exp_asset, quote=None, exchange="CME")
        assert neg_entered.wait(timeout=6)
        try:
            assert ibkr_helper._resolve_conid(asset=exp_asset, quote=None, exchange="CME", force_refresh=True) == 202
        finally:
            neg_release.set()
        with pytest.raises(RuntimeError):
            old_empty.result(timeout=6)
    assert not ibkr_helper._NEGATIVE_CONID_CACHE
    assert not ibkr_helper._negative_conid_cache_file().exists()


def test_r16_regular_hours_dst_transitions_and_overnight_end_times(monkeypatch, tmp_path):
    """Regular-hours futures requests across spring/fall DST transitions (both dated and roll
    wrappers) and with overnight end times must never crash with AmbiguousTimeError or fail
    coverage when all 08:00-17:00 ET bars exist."""
    from lumibot.tools import futures_roll
    from lumibot.tools import ibkr_history_health as health

    usd = Asset("USD", "forex")
    for idx_case, (day, endshift, step) in enumerate(
        [
            ("2025-10-31", 0, "hour"),
            ("2026-10-30", 0, "5min"),
            ("2025-03-07", 0, "hour"),
            ("2025-02-03", 6, "hour"),
            ("2025-02-03", 7, "5min"),
            ("2025-02-03", 15, "5min"),
        ]
    ):
        case_dir = tmp_path / f"dst_{idx_case}"
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(case_dir))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)
        monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 101)

        d = pd.Timestamp(day, tz="America/New_York")
        exp = date(d.year, 12, 18) if d.year == 2026 else date(2025, 12, 19)
        asset = Asset("MNQ", asset_type="future", expiration=exp)
        args = dict(asset=asset, quote=usd, timestep=step, exchange="CME", source="Trades", include_after_hours=False)
        path = ibkr_helper._cache_file_for(**args)
        path.parent.mkdir(parents=True, exist_ok=True)
        until = d + pd.offsets.BDay(1) + pd.Timedelta(hours=16, minutes=59)
        ix = pd.date_range(d + pd.Timedelta(hours=8), until, freq="h" if step == "hour" else step)
        ix = ix[(ix.weekday < 5) & (ix.hour >= 8) & (ix.hour < 17)]
        pd.DataFrame(dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=500.0), index=ix).to_parquet(path)

        monkeypatch.setattr(
            ibkr_helper,
            "_fetch_history_between_dates",
            lambda _p=path, _es=endshift, **kw: pd.read_parquet(_p).iloc[-1:].copy() if _es == 6 else pd.DataFrame(),
        )
        end_ts = until + pd.Timedelta(hours=endshift) if endshift else ix[-1]
        frame = ibkr_helper.get_price_data(**args, start_dt=ix[0].to_pydatetime(), end_dt=end_ts.to_pydatetime())
        health.record_required_history(
            asset=asset, timestep=step, requested_bars=len(ix), frame=frame, when=end_ts.to_pydatetime()
        )
        snap = health.ibkr_history_health_snapshot()
        assert frame.index.equals(ix)
        assert snap["required_complete"] is True, (day, endshift, step, snap["series"])

    # Also verify fall DST weekend via roll schedule wrappers (cont_future and auto_expiry)
    for auto in (False, True):
        case_dir = tmp_path / f"dst_wrap_{auto}"
        health.reset_ibkr_history_health()
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(case_dir))
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)
        monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 101)
        monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", lambda **kw: pd.DataFrame())
        start = pd.Timestamp("2025-10-31 08:00", tz="America/New_York")
        end = pd.Timestamp("2025-11-03 16:00", tz="America/New_York")
        ix = pd.date_range(start, end, freq="h")
        ix = ix[(ix.weekday < 5) & (ix.hour >= 8) & (ix.hour < 17)]
        schedule = futures_roll.build_roll_schedule(
            Asset("MNQ", asset_type="cont_future"),
            start.tz_convert("UTC").to_pydatetime(),
            end.tz_convert("UTC").to_pydatetime(),
            year_digits=2,
        )
        yy, mm = ibkr_helper._parse_contract_year_month(schedule[0][0])
        exp = ibkr_helper._contract_expiration_date("MNQ", year=yy, month=mm)
        p = ibkr_helper._cache_file_for(
            asset=Asset("MNQ", asset_type="future", expiration=exp),
            quote=usd,
            timestep="hour",
            exchange="CME",
            source="Trades",
            include_after_hours=False,
        )
        p.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(dict(open=20000.0, high=20010.0, low=19990.0, close=20005.0, volume=500.0), index=ix).to_parquet(p)
        asset = Asset("MNQ", asset_type="future", auto_expiry="auto") if auto else Asset("MNQ", asset_type="cont_future")
        frame = ibkr_helper.get_price_data(
            asset=asset,
            quote=usd,
            timestep="hour",
            exchange="CME",
            source="Trades",
            include_after_hours=False,
            start_dt=start.to_pydatetime(),
            end_dt=end.to_pydatetime(),
        )
        health.record_required_history(
            asset=asset, timestep="hour", requested_bars=len(ix), frame=frame, when=end.to_pydatetime()
        )
        assert frame.index.equals(ix)
        assert health.ibkr_history_health_snapshot()["required_complete"] is True


def test_r16_queue_envelopes_empty_error_details_and_terminal_error_status(monkeypatch, tmp_path):
    """QueueClient must treat empty error_details={} as clean success, normalize top-level 429
    codes and errors lists on HTTP 200 envelopes, and handle terminal status='error' on HTTP 503
    and 472 without timing out."""
    from types import SimpleNamespace

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health

    def _resp(code, body):
        return SimpleNamespace(status_code=code, json=lambda: body, raise_for_status=lambda: None)

    modes = [
        "outer-code",
        "errors",
        "explicit-429",
        "503-error",
        "503-failed",
        "nested",
        "empty",
        "clean",
        "472",
        "472-error",
    ]
    for mode in modes:
        health.reset_ibkr_history_health()
        poll = qclient.QueueClient("http://localhost:8080", "test-key")
        calls = []

        class _HTTP:
            def post(self, url, json, **kwargs):
                calls.append(json["path"])
                return _resp(200, {"request_id": f"r16_{len(calls)}", "status": "pending"})

            def get(self, url, **kwargs):
                if "/status/" in url:
                    return _resp(200, {"status": "completed"})
                result = {"MNQ": []}
                details = {"classification": "rate_limited", "status_code": 429, "error": "rate limited"}
                code = 200
                if mode in ("clean", "empty"):
                    result = {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": 101}]}
                body = {"result": result}
                if mode == "outer-code":
                    body.update(status_code=429, classification="rate_limited", message="quota exceeded")
                elif mode == "errors":
                    body.update(errors=["provider rate limit"], classification="rate_limited")
                elif mode == "nested":
                    body.update(error_details=details)
                elif mode == "explicit-429":
                    body.update(status_code=429, error="quota exceeded")
                elif mode == "empty":
                    body.update(status="completed", error=None, error_details={})
                elif mode == "503-error":
                    code = 503
                    body.update(status="error", error_details=details)
                elif mode == "503-failed":
                    code = 503
                    body.update(status="failed", error_details=details)
                elif mode in ("472", "472-error"):
                    code = 472
                    body.update(status="error" if mode == "472-error" else "failed")
                return _resp(code, body)

        monkeypatch.setattr(poll, "_get_session", lambda: _HTTP())
        monkeypatch.setattr(qclient, "get_queue_client", lambda: poll)
        if mode in ("clean", "empty"):
            res = qclient.queue_request(
                "http://localhost:8080/ibkr/trsrv/futures", {"symbols": "MNQ"}, timeout=2, max_timeout_attempts=1
            )
            assert res["MNQ"][0]["conid"] == 101, mode
        elif mode in ("472", "472-error"):
            res = qclient.queue_request(
                "http://localhost:8080/ibkr/trsrv/futures", {"symbols": "MNQ"}, timeout=2, max_timeout_attempts=1
            )
            assert res is None, mode
        else:
            with pytest.raises(Exception) as exc_info:
                qclient.queue_request(
                    "http://localhost:8080/ibkr/trsrv/futures", {"symbols": "MNQ"}, timeout=2, max_timeout_attempts=1
                )
            assert health.classify_history_failure(exc_info.value).reason == "rate_limited", (
                mode,
                getattr(exc_info.value, "provider_details", None),
            )


def test_r16_tws_nested_error_details_sibling_month_cache_and_delayed_remote_readback(monkeypatch, tmp_path):
    """Nested TWS error_details must fail before caching; bulk refresh of June must update March
    in memory as well as on disk; and a delayed remote readback snapshot from June must not revert
    a newer local March refresh on disk."""
    import io
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    def _prep(sub: str):
        case_dir = tmp_path / sub
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(case_dir))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
        return case_dir / "ibkr" / "conids.json"

    # 1. Nested TWS error_details on row and parent
    for part in ("nested-row", "nested-payload"):
        reg = _prep(f"tws_{part}")
        calls = []

        def _tws_q(_part=part, **kw):
            if "/tws/" not in kw["url"]:
                return {"MNQ": []}
            calls.append(kw["querystring"])
            bad = len(calls) == 1
            row = dict(symbol="MNQ", exchange="CME", secType="FUT", currency="USD", expiry="20250321", conid=101 if bad else 202)
            payload = {"contracts": [row]}
            if bad:
                (row if _part == "nested-row" else payload).update(
                    error_details={"status_code": 429, "classification": "rate_limited", "error": "quota exceeded"}
                )
            return payload

        monkeypatch.setattr(ibkr_helper, "queue_request", _tws_q)
        exp_a = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
        with pytest.raises(RuntimeError):
            ibkr_helper._resolve_conid(asset=exp_a, quote=None, exchange="CME")
        assert ibkr_helper._resolve_conid(asset=exp_a, quote=None, exchange="CME") == 202
        assert len(calls) == 2 and set(json.loads(reg.read_text()).values()) == {202}

    # 2. Bulk refresh of June updates sibling March in memory too (blank and USD quote variants)
    march, june = date(2028, 3, 17), date(2028, 6, 16)
    for quote in (None, Asset("USD", "forex")):
        reg = _prep(f"sibling_{getattr(quote, 'symbol', 'blank')}")
        scalls = []

        def _sib_q(**kw):
            scalls.append(kw["querystring"])
            return {
                "MNQ": [
                    {"symbol": "MNQ", "expirationDate": 20280317, "conid": 101 if len(scalls) == 1 else 202},
                    {"symbol": "MNQ", "expirationDate": 20280616, "conid": 303 if len(scalls) == 1 else 404},
                ]
            }

        monkeypatch.setattr(ibkr_helper, "queue_request", _sib_q)
        m_a = Asset("MNQ", asset_type="future", expiration=march)
        j_a = Asset("MNQ", asset_type="future", expiration=june)
        assert ibkr_helper._resolve_conid(asset=m_a, quote=quote, exchange="CME") == 101
        assert ibkr_helper._resolve_conid(asset=j_a, quote=quote, exchange="CME", force_refresh=True) == 404
        assert ibkr_helper._resolve_conid(asset=m_a, quote=quote, exchange="CME") == 202
        disk = json.loads(reg.read_text())
        assert disk["future|MNQ||CME|20280317"] == disk["future|MNQ|USD|CME|20280317"] == 202

    # 3. Delayed remote verification readback from June must not revert newer local March 202
    reg_rb = _prep("readback")
    ready, release = Event(), Event()
    writes = []
    m_key = "future|MNQ||CME|20280317"

    class _Store:
        def get_object(self, **kw):
            data = writes[-1].copy() if writes else {}
            ver = len(writes)
            if ver == 2 and not ready.is_set():
                ready.set()
                assert release.wait(15)
            return {"Body": io.BytesIO(json.dumps(data).encode()), "ETag": str(ver)}

        def put_object(self, **kw):
            assert kw["IfMatch"] == str(len(writes))
            writes.append(json.loads(kw["Body"]))

    s3_cache = SimpleNamespace(
        enabled=True,
        mode=CacheMode.S3_READWRITE,
        _settings=SimpleNamespace(backend="s3", bucket="test", version="v1"),
        _get_client=lambda: _Store(),
        ensure_local_file=lambda *a, **k: None,
        on_local_update=lambda *a, **k: None,
        remote_key_for=lambda *a, **k: "v1/ibkr/conids.json",
    )
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: s3_cache)
    monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
    answers = iter([(20280317, 101), (20280616, 303), (20280317, 202)])
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: {"MNQ": [{"symbol": "MNQ", "expirationDate": e, "conid": c} for e, c in [next(answers)]]},
    )
    m_a = Asset("MNQ", asset_type="future", expiration=march)
    j_a = Asset("MNQ", asset_type="future", expiration=june)
    assert ibkr_helper._resolve_conid(asset=m_a, quote=None, exchange="CME", force_refresh=True) == 101
    with ThreadPoolExecutor(1) as pool:
        old_j = pool.submit(ibkr_helper._resolve_conid, asset=j_a, quote=None, exchange="CME", force_refresh=True)
        assert ready.wait(10)
        try:
            assert ibkr_helper._resolve_conid(asset=m_a, quote=None, exchange="CME", force_refresh=True) == 202
        finally:
            release.set()
        assert old_j.result(timeout=10) == 303
    assert json.loads(reg_rb.read_text())[m_key] == 202
    health.reset_ibkr_history_health()
    assert ibkr_helper._resolve_conid(asset=m_a, quote=None, exchange="CME") == 202


def test_r17_queue_tws_contradictory_envelopes_and_conid_alias_reconciliation(monkeypatch, tmp_path):
    """Queue and TWS error checks must evaluate status_code, provider_status_code, numeric/string
    status, classification, and nested error_details independently while accepting empty-valued
    success error_details; remote conid corrections must reconcile blank and USD future aliases."""
    import io
    from types import SimpleNamespace

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    def _resp(code: int, body: dict):
        return SimpleNamespace(
            status_code=code,
            text=json.dumps(body),
            headers={},
            json=lambda: body,
            raise_for_status=lambda: None,
        )

    def _wire_queue(extra: dict):
        poll = qclient.QueueClient("http://localhost:8080", "test-key")
        calls = []

        class _HTTP:
            def post(self, url, json=None, **kw):
                calls.append(json["path"])
                return _resp(200, {"request_id": f"r17_{len(calls)}", "status": "pending"})

            def get(self, url, **kw):
                if "/status/" in url:
                    return _resp(200, {"status": "completed"})
                result = {"contracts": []} if "/tws/" in calls[-1] else {"MNQ": []}
                return _resp(200, {"result": result, **extra})

        monkeypatch.setattr(poll, "_get_session", lambda: _HTTP())
        monkeypatch.setattr(qclient, "get_queue_client", lambda: poll)
        return calls

    # 1. All 7 outage envelopes must raise (never silently return empty)
    outage_shapes = {
        "provider": {"provider_status_code": 429},
        "both": {"status_code": 200, "provider_status_code": 429},
        "status": {"status": 429},
        "unavailable": {"status": "unavailable"},
        "rate": {"classification": "rate_limited"},
        "nested": {"error_details": {"status_code": 429}},
        "error": {"status": "error"},
    }
    for name, details in outage_shapes.items():
        _wire_queue(details)
        with pytest.raises(Exception) as exc_info:
            qclient.queue_request(
                "http://localhost:8080/ibkr/trsrv/futures", {"symbols": "MNQ"}, timeout=2, max_timeout_attempts=1
            )
        cls = health.classify_history_failure(exc_info.value)
        assert cls.outcome == health.HistoryOutcome.TRANSIENT_FAILURE, (name, cls)

    # 2. All 5 valid empty-valued error_details envelopes must succeed
    success_shapes = {
        "success": {},
        "allnull": {"error_details": {"status_code": None, "classification": None, "error": None}},
        "zero": {"error_details": {"error": False}},
        "empty": {"error_details": {}},
        "noerror": {"error_details": {"status_code": 200, "error": None}},
    }
    for name, extra in success_shapes.items():
        body_extra = dict(extra)
        body_extra.update(status="completed", result={"MNQ": [{"symbol": "MNQ", "expirationDate": 20280317, "conid": 101}]})
        _wire_queue(body_extra)
        res = qclient.queue_request(
            "http://localhost:8080/ibkr/trsrv/futures", {"symbols": "MNQ"}, timeout=2, max_timeout_attempts=1
        )
        assert res["MNQ"][0]["conid"] == 101, name

    # 3. Contradictory TWS row/parent envelopes must fail before persisting and recover on retry
    tws_shapes = {
        "both": {"status_code": 200, "provider_status_code": 429},
        "status": {"status": "failed", "status_code": 200},
        "provider": {"provider_status_code": 429},
        "cls": {"classification": "rate_limited"},
        "nested": {"error_details": {"classification": "rate_limited"}},
    }
    for loc in ("row", "payload"):
        for shape, details in tws_shapes.items():
            sub_dir = tmp_path / f"tws_{loc}_{shape}"
            health.reset_ibkr_history_health()
            monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
            monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
            monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(sub_dir))
            monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
            monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
            monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
            monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
            monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
            monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())
            calls = []

            def _tws_q(_loc=loc, _details=details, **kw):
                if "/tws/" not in kw["url"]:
                    return {"MNQ": []}
                calls.append(kw["querystring"])
                row = dict(
                    symbol="MNQ",
                    exchange="CME",
                    secType="FUT",
                    currency="USD",
                    expiry="20250321",
                    conid=101 if len(calls) == 1 else 202,
                )
                payload = {"contracts": [row]}
                if len(calls) == 1:
                    (row if _loc == "row" else payload).update(_details)
                return payload

            monkeypatch.setattr(ibkr_helper, "queue_request", _tws_q)
            exp_a = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
            with pytest.raises(RuntimeError):
                ibkr_helper._resolve_conid(asset=exp_a, quote=None, exchange="CME")
            assert ibkr_helper._resolve_conid(asset=exp_a, quote=None, exchange="CME") == 202
            reg = sub_dir / "ibkr" / "conids.json"
            assert len(calls) == 2 and set(json.loads(reg.read_text()).values()) == {202}, (loc, shape)

    # 4. All 9 (local, remote) blank/USD/both alias combinations reconcile to 202 on remote readback
    m_key = "future|MNQ||CME|20280317"
    u_key = "future|MNQ|USD|CME|20280317"
    key_map = {"blank": [m_key], "usd": [u_key], "both": [m_key, u_key]}
    march, june = date(2028, 3, 17), date(2028, 6, 16)
    usd = Asset("USD", "forex")
    for local_mode in ("blank", "usd", "both"):
        for remote_mode in ("blank", "usd", "both"):
            sub_dir = tmp_path / f"alias_{local_mode}_{remote_mode}"
            health.reset_ibkr_history_health()
            monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
            monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
            monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(sub_dir))
            monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
            monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
            monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
            monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
            monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
            monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
            reg = sub_dir / "ibkr" / "conids.json"
            reg.parent.mkdir(parents=True, exist_ok=True)
            reg.write_text(json.dumps({k: 101 for k in key_map[local_mode]}))

            store_state = {"mapping": {k: 202 for k in key_map[remote_mode]}, "ver": 1}

            class _AliasS3:
                def get_object(self, **kw):
                    return {
                        "Body": io.BytesIO(json.dumps(store_state["mapping"]).encode()),
                        "ETag": str(store_state["ver"]),
                    }

                def put_object(self, **kw):
                    assert kw["IfMatch"] == str(store_state["ver"])
                    store_state["mapping"] = json.loads(kw["Body"])
                    store_state["ver"] += 1
                    return {"ETag": str(store_state["ver"])}

            s3_cache = SimpleNamespace(
                enabled=True,
                mode=CacheMode.S3_READWRITE,
                _settings=SimpleNamespace(backend="s3", bucket="test", version="v1"),
                _get_client=lambda: _AliasS3(),
                ensure_local_file=lambda *a, **k: None,
                on_local_update=lambda *a, **k: None,
                remote_key_for=lambda *a, **k: "v1/ibkr/conids.json",
            )
            monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: s3_cache)
            monkeypatch.setattr(
                ibkr_helper,
                "queue_request",
                lambda **kw: {"MNQ": [{"symbol": "MNQ", "expirationDate": 20280616, "conid": 303}]},
            )
            assert (
                ibkr_helper._resolve_conid(
                    asset=Asset("MNQ", asset_type="future", expiration=june), quote=None, exchange="CME", force_refresh=True
                )
                == 303
            )
            resolved = []
            for q in (None, usd):
                health.reset_ibkr_history_health()
                ibkr_helper._RUNTIME_CONID_CACHE.clear()
                resolved.append(
                    ibkr_helper._resolve_conid(
                        asset=Asset("MNQ", asset_type="future", expiration=march), quote=q, exchange="CME"
                    )
                )
            assert resolved == [202, 202], (local_mode, remote_mode, resolved, json.loads(reg.read_text()))


def test_r18_trsrv_correction_invalidation_alias_bulk_seed_late_read_and_float_nested_errors(monkeypatch, tmp_path):
    """Cached trsrv contract lists must not overwrite later verified corrections; multi-month
    fresh listings and legacy v1 seeds must keep blank/USD aliases unified; paused disk readers
    must not restore stale IDs into memory; and shared queue/TWS error checks must handle
    integer-valued float HTTP codes (429.0/503.0) and nested error_details message/detail."""
    import io
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    m_key = "future|MNQ||CME|20280317"
    u_key = "future|MNQ|USD|CME|20280317"
    march, june, expired = date(2028, 3, 17), date(2028, 6, 16), date(2025, 3, 21)
    usd = Asset("USD", "forex")

    def _setup_case(name: str, local: dict, remote: dict, version: str = "v1"):
        sub = tmp_path / name
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(sub))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME", "MES": "CME"})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
        reg = sub / "ibkr" / "conids.json"
        if local is not None:
            reg.parent.mkdir(parents=True, exist_ok=True)
            reg.write_text(json.dumps(local))
        state = {"mapping": dict(remote), "ver": 1, "puts": 0}

        class _Store:
            def get_object(self, **kw):
                return {"Body": io.BytesIO(json.dumps(state["mapping"]).encode()), "ETag": str(state["ver"])}

            def put_object(self, **kw):
                assert kw["IfMatch"] == str(state["ver"])
                state["mapping"] = json.loads(kw["Body"])
                state["ver"] += 1
                state["puts"] += 1
                return {"ETag": str(state["ver"])}

        s3_cache = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            _settings=SimpleNamespace(backend="s3", bucket="test", version=version, prefix=""),
            _get_client=lambda: _Store(),
            ensure_local_file=lambda *a, **k: None,
            on_local_update=lambda *a, **k: None,
            remote_key_for=lambda *a, **k: f"{version}/ibkr/conids.json",
        )
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: s3_cache)
        return reg, state

    # 1. Cached trsrv list must never roll back a verified correction read back via another root
    for correct in ("both", "blank", "usd"):
        reg, state = _setup_case(f"corr_{correct}", {}, {})
        calls = []

        def _q_corr(_correct=correct, **kw):
            if "/tws/" in kw["url"]:
                calls.append("TWS_MNQ")
                return {
                    "contracts": [
                        dict(symbol="MNQ", exchange="CME", secType="FUT", currency="USD", expiry="20250321", conid=404)
                    ]
                }
            sym = kw["querystring"].get("symbols")
            calls.append(sym)
            if sym == "MES":
                return {"MES": [dict(symbol="MES", expirationDate=20280616, conid=505)]}
            return {
                "MNQ": [
                    dict(symbol="MNQ", expirationDate=20280317, conid=101 if len(calls) == 1 else 202),
                    dict(symbol="MNQ", expirationDate=20280616, conid=303),
                ]
            }

        monkeypatch.setattr(ibkr_helper, "queue_request", _q_corr)
        assert ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=june), quote=None, exchange="CME") == 303
        state["mapping"].update({m_key: 202, u_key: 202})
        if correct == "blank":
            del state["mapping"][u_key]
        elif correct == "usd":
            del state["mapping"][m_key]
        state["ver"] += 1
        assert ibkr_helper._resolve_conid(asset=Asset("MES", asset_type="future", expiration=june), quote=None, exchange="CME") == 505
        assert ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=expired), quote=None, exchange="CME") == 404
        assert {state["mapping"][k] for k in (m_key, u_key) if k in state["mapping"]} == {202}, (correct, state["mapping"])

    # 2. Multi-month fresh refresh keeps blank & USD aliases unified even when local already matches
    for local, remote in (
        ({m_key: 202}, {m_key: 101}),
        ({m_key: 202, u_key: 202}, {m_key: 101}),
        ({u_key: 202}, {m_key: 101, u_key: 101}),
    ):
        reg, state = _setup_case(f"bulk_{len(local)}_{len(remote)}", local, remote)
        monkeypatch.setattr(
            ibkr_helper,
            "queue_request",
            lambda **kw: {
                "MNQ": [
                    dict(symbol="MNQ", expirationDate=20280317, conid=202),
                    dict(symbol="MNQ", expirationDate=20280616, conid=303),
                ]
            },
        )
        assert (
            ibkr_helper._resolve_conid(
                asset=Asset("MNQ", asset_type="future", expiration=june), quote=None, exchange="CME", force_refresh=True
            )
            == 303
        )
        assert {state["mapping"][k] for k in (m_key, u_key) if k in state["mapping"]} == {202}

    # 3. Paused disk reader must not restore stale 101 into memory after remote correction to 202
    reg, state = _setup_case("late_read", {m_key: 101}, {u_key: 202})
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: {"MNQ": [dict(symbol="MNQ", expirationDate=20280616, conid=303)]},
    )
    entered, release = Event(), Event()
    orig_read_text = Path.read_text
    main_tid = threading.current_thread()

    def _held_read(path, *a, **kw):
        snap = orig_read_text(path, *a, **kw)
        if path == reg and threading.current_thread() != main_tid and not entered.is_set():
            entered.set()
            assert release.wait(10)
        return snap

    monkeypatch.setattr(Path, "read_text", _held_read)
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(
            ibkr_helper._resolve_conid,
            asset=Asset("MNQ", asset_type="future", expiration=march),
            quote=None,
            exchange="CME",
        )
        assert entered.wait(8)
        try:
            assert (
                ibkr_helper._resolve_conid(
                    asset=Asset("MNQ", asset_type="future", expiration=june), quote=None, exchange="CME", force_refresh=True
                )
                == 303
            )
        finally:
            release.set()
        old.result(timeout=8)
    assert [
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=march), quote=q, exchange="CME")
        for q in (None, usd)
    ] == [202, 202]

    # 4. Legacy v1 seed must not add conflicting alias into v2 remote registry
    sub_seed = tmp_path / "legacy_seed"
    health.reset_ibkr_history_health()
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(sub_seed))
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    v2_state = {"mapping": {u_key: 202}, "ver": 1}
    v1_state = {"mapping": {m_key: 101}, "ver": 1}

    class _VersionedS3:
        def get_object(self, **kw):
            st = v1_state if kw["Key"].startswith("v1/") else v2_state
            return {"Body": io.BytesIO(json.dumps(st["mapping"]).encode()), "ETag": str(st["ver"])}

        def put_object(self, **kw):
            assert kw["IfMatch"] == str(v2_state["ver"])
            v2_state["mapping"] = json.loads(kw["Body"])
            v2_state["ver"] += 1
            return {"ETag": str(v2_state["ver"])}

    monkeypatch.setattr(
        ibkr_helper,
        "get_backtest_cache",
        lambda: SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            _settings=SimpleNamespace(backend="s3", bucket="test", version="v2", prefix=""),
            _get_client=lambda: _VersionedS3(),
            ensure_local_file=lambda *a, **k: None,
            on_local_update=lambda *a, **k: None,
            remote_key_for=lambda *a, **k: "v2/ibkr/conids.json",
        ),
    )
    monkeypatch.setattr(ibkr_helper, "queue_request", lambda **kw: pytest.fail("unexpected wire"))
    assert [
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=march), quote=q, exchange="CME")
        for q in (None, usd)
    ] == [202, 202]
    assert set(v2_state["mapping"].values()) == {202}

    # 5. Shared queue & TWS validation handles float HTTP codes and nested message/detail
    for bad_env in (
        {"provider_status_code": 429.0},
        {"error_details": {"message": "HTTP 503 Service unavailable"}},
        {"error_details": {"detail": "HTTP 429 Too Many Requests"}},
        {"error_details": {"status_code": 503.0}},
        {"error_details": {"status": "unavailable"}},
        {"error_details": {"provider_status_code": "429", "status_code": 200}},
    ):
        assert qclient.extract_response_error_envelope(bad_env) is not None, bad_env
        assert ibkr_helper._payload_has_error_envelope(bad_env) is not None, bad_env
    valid_env = {"error_details": {"error": None, "status_code": 200}}
    assert qclient.extract_response_error_envelope(valid_env) is None
    assert ibkr_helper._payload_has_error_envelope(valid_env) is None


def test_r19_overlapping_writes_delayed_readers_cached_selection_and_explicit_error_shapes(monkeypatch, tmp_path):
    """Unified commit-time conid epochs must prevent late wire listings and delayed disk readers
    (including readers started during a forced refresh or before an ordinary miss) from rolling
    back committed IDs; cached contract selection must respect from_cache; and transient_failure
    with code=503 plus budget_exhausted must be handled as transient failures on Queue and TWS."""
    import io
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    m_key = "future|MNQ||CME|20280317"
    u_key = "future|MNQ|USD|CME|20280317"
    march, june, dec = date(2028, 3, 17), date(2028, 6, 16), date(2028, 12, 15)
    usd = Asset("USD", "forex")

    def _setup(name: str, local: dict, remote: dict):
        sub = tmp_path / name
        health.reset_ibkr_history_health()
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(sub))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
        monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
        reg = sub / "ibkr" / "conids.json"
        reg.parent.mkdir(parents=True, exist_ok=True)
        reg.write_text(json.dumps(local))
        st = {"mapping": dict(remote), "ver": 1}

        class _Store:
            def get_object(self, **kw):
                return {"Body": io.BytesIO(json.dumps(st["mapping"]).encode()), "ETag": str(st["ver"])}

            def put_object(self, **kw):
                assert kw["IfMatch"] == str(st["ver"])
                st["mapping"] = json.loads(kw["Body"])
                st["ver"] += 1
                return {"ETag": str(st["ver"])}

        monkeypatch.setattr(
            ibkr_helper,
            "get_backtest_cache",
            lambda: SimpleNamespace(
                enabled=True,
                mode=CacheMode.S3_READWRITE,
                _settings=SimpleNamespace(backend="s3", bucket="test", version="v1", prefix=""),
                _get_client=lambda: _Store(),
                ensure_local_file=lambda *a, **k: None,
                on_local_update=lambda *a, **k: None,
                remote_key_for=lambda *a, **k: "v1/ibkr/conids.json",
            ),
        )
        return reg, st

    # 1. Late forced June listing must not overwrite ordinary December commit of March=202
    reg, st = _setup("overlap_fo", {m_key: 101, u_key: 101}, {m_key: 101, u_key: 101})
    started, resume = Event(), Event()
    calls = []

    def _q_overlap(**kw):
        calls.append(kw["querystring"])
        if len(calls) == 1:
            started.set()
            assert resume.wait(10)
            return {
                "MNQ": [
                    dict(symbol="MNQ", expirationDate=20280317, conid=101),
                    dict(symbol="MNQ", expirationDate=20280616, conid=303),
                ]
            }
        return {
            "MNQ": [
                dict(symbol="MNQ", expirationDate=20280317, conid=202),
                dict(symbol="MNQ", expirationDate=20281215, conid=404),
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", _q_overlap)
    with ThreadPoolExecutor(2) as pool:
        old = pool.submit(
            ibkr_helper._resolve_conid,
            asset=Asset("MNQ", asset_type="future", expiration=june),
            quote=None,
            exchange="CME",
            force_refresh=True,
        )
        assert started.wait(8)
        try:
            assert (
                ibkr_helper._resolve_conid(
                    asset=Asset("MNQ", asset_type="future", expiration=dec), quote=None, exchange="CME"
                )
                == 404
            )
            assert [st["mapping"][m_key], st["mapping"][u_key]] == [202, 202]
        finally:
            resume.set()
        assert old.result(timeout=8) == 303
    assert [st["mapping"][m_key], st["mapping"][u_key]] == [202, 202]
    assert [
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=march), quote=q, exchange="CME")
        for q in (None, usd)
    ] == [202, 202]

    # 2. Reader started during forced March refresh must not restore stale 101 into memory
    reg2, st2 = _setup("reader_during_force", {m_key: 101}, {m_key: 101, u_key: 101})
    f_started, f_answer, r_held, r_resume = Event(), Event(), Event(), Event()
    orig_read = Path.read_text

    def _q_force(**kw):
        f_started.set()
        assert f_answer.wait(10)
        return {"MNQ": [dict(symbol="MNQ", expirationDate=20280317, conid=202)]}

    def _pause_read(path, *a, **kw):
        val = orig_read(path, *a, **kw)
        if path == reg2 and f_started.is_set() and not r_held.is_set():
            r_held.set()
            assert r_resume.wait(10)
        return val

    monkeypatch.setattr(ibkr_helper, "queue_request", _q_force)
    monkeypatch.setattr(Path, "read_text", _pause_read)
    with ThreadPoolExecutor(2) as pool:
        ref = pool.submit(
            ibkr_helper._resolve_conid,
            asset=Asset("MNQ", asset_type="future", expiration=march),
            quote=None,
            exchange="CME",
            force_refresh=True,
        )
        assert f_started.wait(8)
        rdr = pool.submit(
            ibkr_helper._resolve_conid,
            asset=Asset("MNQ", asset_type="future", expiration=march),
            quote=None,
            exchange="CME",
        )
        try:
            assert r_held.wait(8)
            f_answer.set()
            assert ref.result(timeout=8) == 202
        finally:
            r_resume.set()
        rdr.result(timeout=8)
    monkeypatch.setattr(Path, "read_text", orig_read)
    assert [
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=march), quote=q, exchange="CME")
        for q in (None, usd)
    ] == [202, 202]

    # 3. Selected cached contract must respect from_cache (never overwrite 202 or add to keys_added)
    health.reset_ibkr_history_health()
    c_calls = []

    def _q_cached(**kw):
        c_calls.append(kw["querystring"])
        return {
            "MNQ": [
                dict(symbol="MNQ", expirationDate=20280317, conid=101),
                dict(symbol="MNQ", expirationDate=20280616, conid=303),
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", _q_cached)
    assert (
        ibkr_helper._lookup_conid_future(
            asset=Asset("MNQ", asset_type="future", expiration=june), exchange="CME", mapping={}, keys_added=set()
        )
        == 303
    )
    stale_map = {m_key: 202}
    stale_added: set[str] = set()
    ibkr_helper._lookup_conid_future(
        asset=Asset("MNQ", asset_type="future", expiration=march),
        exchange="CME",
        mapping=stale_map,
        keys_added=stale_added,
    )
    assert len(c_calls) == 1 and stale_map[m_key] == 202 and not stale_added

    # 4. Explicit transient_failure (code=503) and budget_exhausted shapes fail as TRANSIENT_FAILURE
    for payload in (
        {"error_details": {"classification": "transient_failure", "code": 503}},
        {"error_details": {"classification": "budget_exhausted"}},
    ):
        ext = qclient.extract_response_error_envelope(payload)
        assert ext is not None, payload
        assert ibkr_helper._payload_has_error_envelope(payload) is not None, payload
        exc = RuntimeError("queue error")
        exc.provider_details = ext
        assert health.classify_history_failure(exc).outcome == health.HistoryOutcome.TRANSIENT_FAILURE, (payload, ext)
    assert qclient.extract_response_error_envelope({"error_details": {"status_code": 200, "error": None, "detail": "  "}}) is None


def test_r20_pending_local_writes_per_key_publish_holiday_aliases_and_unified_transient(monkeypatch, tmp_path):
    """Round 20 regression:
    1. An unrelated peer upload (MES) must never overwrite an in-flight pending local correction
       (MNQ 101 -> 202) or cancel its publication.
    2. Superseding one month in a multi-month listing must NOT drop unrelated still-current months
       from shared-store publication.
    3. Holiday/synthetic expiration aliases (2026-06-19 -> listed 2026-06-18) must always reflect
       direct, listing, and remote corrections both hot and after cache reset.
    4. Unified transient error classification across queue client, IBKR roll classifier, and
       ibkr_history_health must treat `transient`, `transient_failure`, `budget_exhausted`,
       `queue_stalled`, `server_error`, and `gateway_error` as TRANSIENT_FAILURE BEFORE
       identity-miss absence or negative caching.
    """
    import io
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    march, june, dec = date(2028, 3, 17), date(2028, 6, 16), date(2028, 12, 15)
    m_key = "future|MNQ||CME|20280317"
    u_key = "future|MNQ|USD|CME|20280317"
    j_key = "future|MNQ||CME|20280616"
    ju_key = "future|MNQ|USD|CME|20280616"
    d_key = "future|MNQ||CME|20281215"
    du_key = "future|MNQ|USD|CME|20281215"

    def _make_store(sub: str, local_init: dict, remote_init: dict):
        health.reset_ibkr_history_health()
        root = tmp_path / sub
        reg = root / "ibkr" / "conids.json"
        reg.parent.mkdir(parents=True, exist_ok=True)
        reg.write_text(json.dumps(local_init), encoding="utf-8")
        st = {"mapping": dict(remote_init), "ver": 1, "puts": 0}

        class _Store:
            def get_object(self, **kw):
                if not st["mapping"]:
                    raise RuntimeError("NoSuchKey")
                return {"Body": io.BytesIO(json.dumps(st["mapping"]).encode()), "ETag": f"v{st['ver']}"}

            def put_object(self, **kw):
                if kw.get("IfNoneMatch") == "*" and st["mapping"]:
                    raise RuntimeError("PreconditionFailed")
                if kw.get("IfMatch") and kw["IfMatch"] != f"v{st['ver']}":
                    raise RuntimeError("PreconditionFailed")
                st["mapping"] = json.loads(kw["Body"].decode())
                st["ver"] += 1
                st["puts"] += 1

        store = _Store()
        cache = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            _settings=SimpleNamespace(backend="s3", bucket="test", version="v1"),
            _get_client=lambda: store,
            ensure_local_file=lambda *a, **k: None,
            on_local_update=lambda *a, **k: None,
            remote_key_for=lambda *a, **k: "v1/ibkr/conids.json",
        )
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(root))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: cache)
        monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
        return reg, st, store

    # 1. Cross-symbol concurrent MES upload must preserve pending MNQ 101 -> 202 correction
    reg1, st1, store1 = _make_store("cross_sym", {m_key: 101, u_key: 101}, {m_key: 101, u_key: 101})
    entered, resume = Event(), Event()
    orig_get1 = store1.get_object

    def _pause_first_get(**kw):
        res = orig_get1(**kw)
        if not entered.is_set():
            entered.set()
            assert resume.wait(10)
        return res

    monkeypatch.setattr(store1, "get_object", _pause_first_get)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: {
            kw["querystring"]["symbols"]: [
                dict(
                    symbol=kw["querystring"]["symbols"],
                    expirationDate=20280317,
                    conid=202 if kw["querystring"]["symbols"] == "MNQ" else 404,
                )
            ]
        },
    )
    with ThreadPoolExecutor(1) as pool:
        fut = pool.submit(
            ibkr_helper._resolve_conid,
            asset=Asset("MNQ", asset_type="future", expiration=march),
            quote=None,
            exchange="CME",
            force_refresh=True,
        )
        try:
            assert entered.wait(6)
            assert (
                ibkr_helper._resolve_conid(
                    asset=Asset("MES", asset_type="future", expiration=march), quote=None, exchange="CME"
                )
                == 404
            )
        finally:
            resume.set()
        assert fut.result(timeout=8) == 202
    disk1 = json.loads(reg1.read_text())
    assert [disk1[m_key], disk1[u_key], st1["mapping"][m_key], st1["mapping"][u_key]] == [202] * 4
    assert [
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=march), quote=q, exchange="CME")
        for q in (None, usd)
    ] == [202, 202]

    # 2. Overlapping March update must NOT drop still-current June month from leader's upload
    reg2, st2, store2 = _make_store("per_key_pub", {}, {j_key: 909, ju_key: 909})
    hit2, go2 = Event(), Event()
    orig_get2 = store2.get_object
    q2_calls = []

    def _pause_get2(**kw):
        res = orig_get2(**kw)
        if not hit2.is_set():
            hit2.set()
            assert go2.wait(10)
        return res

    def _q2(**kw):
        q2_calls.append(kw["querystring"])
        if len(q2_calls) == 1:
            pairs = [(20280616, 303), (20280317, 101)]
        else:
            pairs = [(20281215, 404), (20280317, 202)]
        return {"MNQ": [dict(symbol="MNQ", expirationDate=d, conid=c) for d, c in pairs]}

    monkeypatch.setattr(store2, "get_object", _pause_get2)
    monkeypatch.setattr(ibkr_helper, "queue_request", _q2)
    with ThreadPoolExecutor(1) as pool:
        leader = pool.submit(
            ibkr_helper._resolve_conid,
            asset=Asset("MNQ", asset_type="future", expiration=june),
            quote=None,
            exchange="CME",
            force_refresh=True,
        )
        try:
            assert hit2.wait(6)
            assert (
                ibkr_helper._resolve_conid(
                    asset=Asset("MNQ", asset_type="future", expiration=dec),
                    quote=None,
                    exchange="CME",
                    force_refresh=True,
                )
                == 404
            )
        finally:
            go2.set()
        assert leader.result(timeout=8) == 303
    disk2 = json.loads(reg2.read_text())
    expected_vec = [202, 202, 303, 303, 404, 404]
    assert [disk2.get(k) for k in (m_key, u_key, j_key, ju_key, d_key, du_key)] == expected_vec
    assert [st2["mapping"].get(k) for k in (m_key, u_key, j_key, ju_key, d_key, du_key)] == expected_vec

    # 3. Holiday/synthetic anchor (2026-06-19 -> listed 2026-06-18) reflects direct, listing, and remote corrections
    actual_d, anchor_d = date(2026, 6, 18), date(2026, 6, 19)
    a_key, b_key = "future|MNQ||CME|20260618", "future|MNQ|USD|CME|20260618"
    for seed_mode in ("disk", "wire"):
        for corr_mode in ("direct", "listing", "remote"):
            init_map = {a_key: 101, b_key: 101} if seed_mode == "disk" else {}
            reg3, st3, _ = _make_store(f"hol_{seed_mode}_{corr_mode}", init_map, dict(init_map))
            h_hits = []

            def _q_hol(**kw):
                sym = kw["querystring"]["symbols"]
                h_hits.append(sym)
                if sym == "MES":
                    return {sym: [dict(symbol=sym, expirationDate=20280317, conid=404)]}
                code = 101 if seed_mode == "wire" and len(h_hits) == 1 else 202
                return {
                    sym: [
                        dict(symbol=sym, expirationDate=20260618, conid=code),
                        dict(symbol=sym, expirationDate=20280317, conid=303),
                    ]
                }

            monkeypatch.setattr(ibkr_helper, "queue_request", _q_hol)
            a_req = Asset("MNQ", asset_type="future", expiration=anchor_d)
            assert ibkr_helper._resolve_conid(asset=a_req, quote=None, exchange="CME") == 101
            assert getattr(a_req, "_ibkr_resolved_expiration", None) == actual_d
            if corr_mode == "remote":
                st3["mapping"].update({a_key: 202, b_key: 202})
                st3["ver"] += 1
                assert (
                    ibkr_helper._resolve_conid(
                        asset=Asset("MES", asset_type="future", expiration=march), quote=None, exchange="CME"
                    )
                    == 404
                )
            elif corr_mode == "direct":
                assert (
                    ibkr_helper._resolve_conid(
                        asset=Asset("MNQ", asset_type="future", expiration=actual_d),
                        quote=None,
                        exchange="CME",
                        force_refresh=True,
                    )
                    == 202
                )
            else:
                assert (
                    ibkr_helper._resolve_conid(
                        asset=Asset("MNQ", asset_type="future", expiration=march),
                        quote=None,
                        exchange="CME",
                        force_refresh=(seed_mode == "wire"),
                    )
                    == 303
                )
            hot_vals = [
                ibkr_helper._resolve_conid(
                    asset=Asset("MNQ", asset_type="future", expiration=anchor_d), quote=q, exchange="CME"
                )
                for q in (None, usd)
            ]
            health.reset_ibkr_history_health()
            cold_vals = [
                ibkr_helper._resolve_conid(
                    asset=Asset("MNQ", asset_type="future", expiration=anchor_d), quote=q, exchange="CME"
                )
                for q in (None, usd)
            ]
            assert hot_vals == cold_vals == [202, 202], (seed_mode, corr_mode, hot_vals, cold_vals)

    # 4. Unified transient error classification across queue client, IBKR roll classifier, and history health
    for cls_name in (
        "transient",
        "transient_failure",
        "budget_exhausted",
        "server_error",
        "gateway_error",
        "queue_stalled",
    ):
        env = qclient.extract_response_error_envelope({"status_code": 200, "error_details": {"classification": cls_name}})
        assert env is not None and env.get("classification") == cls_name, (cls_name, env)
        exc = RuntimeError("partial_history: contract_identity_not_found")
        exc.provider_details = {"classification": cls_name}
        is_confirmed_id, is_transient, _reason = ibkr_helper._classify_roll_segment_failure(exc)
        h_cls = health.classify_history_failure(exc)
        assert not is_confirmed_id and is_transient, (cls_name, is_confirmed_id, is_transient)
        assert h_cls.outcome == health.HistoryOutcome.TRANSIENT_FAILURE and not h_cls.persist_negative_cache, (
            cls_name,
            h_cls,
        )


def test_r21_snapshot_versioning_retry_exhaustion_alias_cleanup_and_provider_error_details(monkeypatch, tmp_path):
    """Round 21 regression:
    1. A late peer snapshot taken before MNQ finishes publishing 202 must never roll back local
       disk/memory to 101 even after MNQ clears its pending entry.
    2. Exhausting S3 upload retries must keep local pending-write protection active so a later
       peer upload does not roll back the fresh local correction.
    3. Forced holiday-anchor refresh must remove stale synthetic keys from disk & remote even
       when canonical June 18 did not change; conditional alias deletion must never delete a
       distinct concurrent 707 ID; and a later exact listing must override cached indirection.
    4. Structured `error_details` on history `result` payloads, `provider_status_code` on
       HistoryPayloadError metadata, and raw nested 429/503 `message`/`detail` fields must
       classify as TRANSIENT_FAILURE without persisting missing markers, while plain
       `{"error": "asset does not exist"}` stays CONFIRMED_NO_DATA.
    """
    import io
    from collections import Counter
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, current_thread
    from types import SimpleNamespace

    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools.backtest_cache import CacheMode

    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    march = date(2028, 3, 17)
    actual, anchor = date(2026, 6, 18), date(2026, 6, 19)
    m_key, u_key = "future|MNQ||CME|20280317", "future|MNQ|USD|CME|20280317"
    a_key, b_key = "future|MNQ||CME|20260618", "future|MNQ|USD|CME|20260618"
    l_key, k_key = "future|MNQ||CME|20260619", "future|MNQ|USD|CME|20260619"

    def _make_store(sub: str, local_init: dict, remote_init: dict):
        health.reset_ibkr_history_health()
        root = tmp_path / sub
        reg = root / "ibkr" / "conids.json"
        reg.parent.mkdir(parents=True, exist_ok=True)
        reg.write_text(json.dumps(local_init), encoding="utf-8")
        st = {"mapping": dict(remote_init), "ver": 1, "concurrent": None}

        class _Store:
            def get_object(self, **kw):
                if not st["mapping"]:
                    raise RuntimeError("NoSuchKey")
                return {"Body": io.BytesIO(json.dumps(st["mapping"]).encode()), "ETag": f"v{st['ver']}"}

            def put_object(self, **kw):
                if st["concurrent"] is not None:
                    st["mapping"].update(st["concurrent"])
                    st["concurrent"] = None
                    st["ver"] += 1
                    raise RuntimeError("PreconditionFailed")
                if kw.get("IfNoneMatch") == "*" and st["mapping"]:
                    raise RuntimeError("PreconditionFailed")
                if kw.get("IfMatch") and kw["IfMatch"] != f"v{st['ver']}":
                    raise RuntimeError("PreconditionFailed")
                st["mapping"] = json.loads(kw["Body"].decode())
                st["ver"] += 1

        store = _Store()
        cache = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            _settings=SimpleNamespace(backend="s3", bucket="test", version="v1"),
            _get_client=lambda: store,
            ensure_local_file=lambda *a, **k: None,
            on_local_update=lambda *a, **k: None,
            remote_key_for=lambda *a, **k: "v1/ibkr/conids.json",
        )
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(root))
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: cache)
        monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
        return reg, st, store

    def _wire(**kw):
        sym = kw["querystring"]["symbols"]
        return {sym: [dict(symbol=sym, expirationDate=20280317, conid=202 if sym == "MNQ" else 404)]}

    # 1. Late MES snapshot after MNQ completed publication must not roll back disk/memory to 101
    reg1, st1, store1 = _make_store("snap", {m_key: 101, u_key: 101}, {m_key: 101, u_key: 101})
    monkeypatch.setattr(ibkr_helper, "queue_request", _wire)
    orig_get1 = store1.get_object
    caught, release, snapshotted, finish = Event(), Event(), Event(), Event()
    get_counts = Counter()

    def _hold_get(**kw):
        resp = orig_get1(**kw)
        who = current_thread().name.split("_")[0]
        get_counts[who] += 1
        if who == "MNQ" and get_counts[who] == 1:
            caught.set()
            assert release.wait(12)
        if who == "MES" and get_counts[who] == 2:
            snapshotted.set()
            assert finish.wait(12)
        return resp

    monkeypatch.setattr(store1, "get_object", _hold_get)
    with ThreadPoolExecutor(1, thread_name_prefix="MNQ") as p1, ThreadPoolExecutor(1, thread_name_prefix="MES") as p2:
        try:
            f_mnq = p1.submit(
                ibkr_helper._resolve_conid,
                asset=Asset("MNQ", asset_type="future", expiration=march),
                quote=None,
                exchange="CME",
                force_refresh=True,
            )
            assert caught.wait(6)
            f_mes = p2.submit(
                ibkr_helper._resolve_conid,
                asset=Asset("MES", asset_type="future", expiration=march),
                quote=None,
                exchange="CME",
            )
            assert snapshotted.wait(6)
            release.set()
            assert f_mnq.result(6) == 202
            finish.set()
            assert f_mes.result(6) == 404
        finally:
            release.set()
            finish.set()
    disk1 = json.loads(reg1.read_text())
    assert [st1["mapping"][m_key], st1["mapping"][u_key], disk1[m_key], disk1[u_key]] == [202] * 4
    assert [
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=march), quote=q, exchange="CME")
        for q in (None, usd)
    ] == [202, 202]

    # 2. Retry exhaustion preserves local correction across subsequent peer upload
    reg2, st2, store2 = _make_store("retry_exhaust", {m_key: 101, u_key: 101}, {m_key: 101, u_key: 101})
    monkeypatch.setattr(ibkr_helper, "queue_request", _wire)
    orig_put2 = store2.put_object
    puts2 = []

    def _flaky_put(**kw):
        puts2.append(1)
        if len(puts2) <= 3:
            raise TimeoutError("transient store outage")
        return orig_put2(**kw)

    monkeypatch.setattr(store2, "put_object", _flaky_put)
    assert (
        ibkr_helper._resolve_conid(
            asset=Asset("MNQ", asset_type="future", expiration=march), quote=None, exchange="CME", force_refresh=True
        )
        == 202
    )
    assert (
        ibkr_helper._resolve_conid(
            asset=Asset("MES", asset_type="future", expiration=march), quote=None, exchange="CME"
        )
        == 404
    )
    disk2 = json.loads(reg2.read_text())
    assert [disk2[m_key], disk2[u_key]] == [202, 202]

    # 3a. Forced anchor refresh drops stale synthetic key even when canonical June 18 is unchanged
    reg3, st3, _ = _make_store(
        "anchor_clean", {a_key: 202, b_key: 202, l_key: 101, k_key: 101}, {a_key: 202, b_key: 202, l_key: 101, k_key: 101}
    )
    monkeypatch.setattr(
        ibkr_helper, "queue_request", lambda **kw: {"MNQ": [dict(symbol="MNQ", expirationDate=20260618, conid=202)]}
    )
    a_ref = Asset("MNQ", asset_type="future", expiration=anchor)
    assert ibkr_helper._resolve_conid(asset=a_ref, quote=None, exchange="CME", force_refresh=True) == 202
    assert getattr(a_ref, "_ibkr_resolved_expiration", None) == actual
    assert not {l_key, k_key}.intersection(set(json.loads(reg3.read_text())) | set(st3["mapping"]))

    # 3b. Conditional alias cleanup on retry preserves concurrent 707 replacement
    reg4, st4, _ = _make_store(
        "race_keep_707",
        {a_key: 101, b_key: 101, l_key: 101, k_key: 101},
        {a_key: 101, b_key: 101, l_key: 101, k_key: 101},
    )
    st4["concurrent"] = {l_key: 707, k_key: 707}
    monkeypatch.setattr(
        ibkr_helper, "queue_request", lambda **kw: {"MNQ": [dict(symbol="MNQ", expirationDate=20260618, conid=202)]}
    )
    assert (
        ibkr_helper._resolve_conid(
            asset=Asset("MNQ", asset_type="future", expiration=actual), quote=None, exchange="CME", force_refresh=True
        )
        == 202
    )
    assert st4["mapping"][l_key] == st4["mapping"][k_key] == 707
    disk4 = json.loads(reg4.read_text())
    assert disk4[l_key] == disk4[k_key] == 707

    # 3c. Later exact listing overrides cached indirection immediately without cache reset
    _make_store("exact_override", {a_key: 101, b_key: 101}, {a_key: 101, b_key: 101})
    assert ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=anchor), quote=None, exchange="CME") == 101
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: {
            "MNQ": [
                dict(symbol="MNQ", expirationDate=20260618, conid=202),
                dict(symbol="MNQ", expirationDate=20260619, conid=707),
                dict(symbol="MNQ", expirationDate=20280317, conid=303),
            ]
        },
    )
    assert (
        ibkr_helper._resolve_conid(
            asset=Asset("MNQ", asset_type="future", expiration=march), quote=None, exchange="CME", force_refresh=True
        )
        == 303
    )
    assert [
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=anchor), quote=q, exchange="CME")
        for q in (None, usd)
    ] == [707, 707]

    # 4. Structured details preserved on history errors, provider_status_code, and nested 429/503 text
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: {"error": "asset does not exist", "error_details": {"classification": "transient", "error": "asset does not exist"}},
    )
    with pytest.raises(RuntimeError) as exc_info:
        ibkr_helper._ibkr_history_request(
            conid=202,
            period="1d",
            bar="1h",
            start_time=datetime(2025, 2, 3, 15, 0, tzinfo=timezone.utc),
            exchange="CME",
            include_after_hours=True,
            continuous=False,
            source="Trades",
        )
    cls_transient = health.classify_history_failure(exc_info.value)
    assert cls_transient.outcome == health.HistoryOutcome.TRANSIENT_FAILURE and not cls_transient.persist_negative_cache

    # Plain absence without transient details stays CONFIRMED_NO_DATA
    monkeypatch.setattr(ibkr_helper, "queue_request", lambda **kw: {"error": "asset does not exist"})
    with pytest.raises(RuntimeError) as exc_abs:
        ibkr_helper._ibkr_history_request(
            conid=202,
            period="1d",
            bar="1h",
            start_time=datetime(2025, 2, 3, 15, 0, tzinfo=timezone.utc),
            exchange="CME",
            include_after_hours=True,
            continuous=False,
            source="Trades",
        )
    cls_abs = health.classify_history_failure(exc_abs.value)
    assert cls_abs.outcome == health.HistoryOutcome.CONFIRMED_NO_DATA and cls_abs.persist_negative_cache

    # HistoryPayloadError preserves provider_status_code (429 / 503) and nested 429/503 message/detail
    for meta in (
        {"provider": "ibkr", "cache_write_policy": "deny", "error": "asset does not exist", "provider_status_code": 429},
        {"provider": "ibkr", "cache_write_policy": "deny", "error": "asset does not exist", "provider_status_code": 503},
    ):
        hp_err = health.HistoryPayloadError(meta)
        hp_cls = health.classify_history_failure(hp_err)
        assert hp_cls.outcome == health.HistoryOutcome.TRANSIENT_FAILURE and not hp_cls.persist_negative_cache, (meta, hp_cls)

    for raw_details in (
        {"error_details": {"detail": "HTTP 503 Service unavailable"}},
        {"error_details": {"message": "HTTP 429 Too Many Requests"}},
    ):
        r_err = RuntimeError("partial_history: contract_identity_not_found")
        r_err.provider_details = raw_details
        assert ibkr_helper._classify_roll_segment_failure(r_err)[:2] == (False, True), raw_details
        assert health.classify_history_failure(r_err).outcome == health.HistoryOutcome.TRANSIENT_FAILURE, raw_details


def test_pending_conid_removal_isolation_reused_asset_and_unified_outage_envelopes(tmp_path, monkeypatch):
    """Verify pending alias removals cannot be resurrected by concurrent peer snapshots or
    exhausted uploads (while preserving distinct replacements), reused Asset objects clear stale
    resolved expirations on exact hits, and queue/TWS/history/roll classifiers agree across all
    structured outage shapes while keeping benign status and genuine absence controls."""
    import io
    import json
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from datetime import date, datetime, timezone

    import lumibot.tools.data_downloader_queue_client as qclient
    import lumibot.tools.ibkr_helper as ibkr_helper
    import lumibot.tools.ibkr_history_health as health
    from lumibot.entities import Asset
    from lumibot.tools.backtest_cache import CacheMode

    actual = date(2026, 6, 18)
    anchor = date(2026, 6, 19)
    march = date(2028, 3, 17)
    a_key = "future|MNQ||CME|20260618"
    b_key = "future|MNQ|USD|CME|20260618"
    l_key = "future|MNQ||CME|20260619"
    k_key = "future|MNQ|USD|CME|20260619"
    usd = Asset("USD", asset_type="forex")

    def _make_store(subdir: str, remote_init: dict, local_init: dict, *, concurrent=None):
        cache_dir = tmp_path / subdir
        reg = cache_dir / "ibkr" / "conids.json"
        reg.parent.mkdir(parents=True, exist_ok=True)
        reg.write_text(json.dumps(local_init, sort_keys=True), encoding="utf-8")
        health.reset_ibkr_history_health()
        ibkr_helper._NEGATIVE_CONID_CACHE.clear()
        ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = True
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
        monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", False)
        state = {
            "mapping": dict(remote_init),
            "etag": 1,
            "concurrent": dict(concurrent) if concurrent else None,
        }

        class _S3:
            def get_object(self, **kw):
                return {"Body": io.BytesIO(json.dumps(state["mapping"]).encode()), "ETag": f"e{state['etag']}"}

            def put_object(self, **kw):
                if state["concurrent"] is not None:
                    state["mapping"].update(state["concurrent"])
                    state["concurrent"] = None
                    state["etag"] += 1
                    raise RuntimeError("PreconditionFailed")
                if kw.get("IfMatch") != f"e{state['etag']}":
                    raise RuntimeError("PreconditionFailed")
                state["mapping"] = json.loads(kw["Body"].decode())
                state["etag"] += 1

        s3 = _S3()

        class _CM:
            enabled = True
            mode = CacheMode.S3_READWRITE
            _settings = type("_S", (), {"backend": "s3", "bucket": "b", "prefix": "", "version": "v1"})()

            def ensure_local_file(self, *a, **k):
                return False

            def remote_key_for(self, *a, **k):
                return "ibkr/conids.json"

            def _get_client(self):
                return s3

            def on_local_update(self, *a, **k):
                return None

        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CM())
        return reg, s3, state

    def _listing(**kw):
        sym = kw["querystring"]["symbols"]
        if sym == "MES":
            return {sym: [dict(symbol=sym, expirationDate=20280317, conid=404)]}
        return {sym: [dict(symbol=sym, expirationDate=20260618, conid=202)]}

    # 1. Cross-symbol peer publication while synthetic June 19 alias is being retired
    for order in ("peer_first", "publish_first", "exhausted"):
        for replacement in (None, 707):
            init = {a_key: 202, b_key: 202, l_key: 101, k_key: 101}
            reg, s3, state = _make_store(
                f"retire_{order}_{replacement}",
                init,
                init,
                concurrent={l_key: replacement, k_key: replacement} if replacement else None,
            )
            monkeypatch.setattr(ibkr_helper, "queue_request", _listing)
            first, release, second, finish = (threading.Event() for _ in range(4))
            orig_get, orig_put = s3.get_object, s3.put_object
            calls: dict[str, int] = {}

            def _hold(**kw):
                resp = orig_get(**kw)
                who = threading.current_thread().name.split("_")[0]
                calls[who] = calls.get(who, 0) + 1
                if who == "MNQ" and calls[who] == 1:
                    first.set()
                    assert release.wait(10)
                if who == "MES" and calls[who] == 2:
                    second.set()
                    assert finish.wait(10)
                return resp

            def _write(**kw):
                if order == "exhausted" and threading.current_thread().name.startswith("MNQ"):
                    raise TimeoutError("temporary outage")
                return orig_put(**kw)

            monkeypatch.setattr(s3, "get_object", _hold)
            monkeypatch.setattr(s3, "put_object", _write)
            monkeypatch.setattr(ibkr_helper.time, "sleep", lambda _s: None)

            def _resolve_anchor(q=None, force=False):
                a = Asset("MNQ", asset_type="future", expiration=anchor)
                cid = ibkr_helper._resolve_conid(asset=a, quote=q, exchange="CME", force_refresh=force)
                return cid, getattr(a, "_ibkr_resolved_expiration", None)

            def _peer():
                return ibkr_helper._resolve_conid(
                    asset=Asset("MES", asset_type="future", expiration=march), quote=None, exchange="CME"
                )

            with ThreadPoolExecutor(1, thread_name_prefix="MNQ") as t1, ThreadPoolExecutor(1, thread_name_prefix="MES") as t2:
                try:
                    f = t1.submit(_resolve_anchor, None, True)
                    assert first.wait(5)
                    assert not {l_key, k_key}.intersection(json.loads(reg.read_text()))
                    if order == "exhausted":
                        release.set()
                        assert f.result(5) == (202, actual)
                    g = t2.submit(_peer)
                    assert second.wait(5)
                    if order == "peer_first":
                        finish.set()
                        assert g.result(5) == 404
                    release.set()
                    assert f.result(5) == (202, actual)
                    finish.set()
                    assert g.result(5) == 404
                finally:
                    release.set()
                    finish.set()

            disk = json.loads(reg.read_text())
            hot = [_resolve_anchor(q) for q in (None, usd)]
            health.reset_ibkr_history_health()
            ibkr_helper._RUNTIME_CONID_CACHE.clear()
            cold = [_resolve_anchor(q) for q in (None, usd)]
            if order != "exhausted":
                assert [state["mapping"].get(k) for k in (l_key, k_key)] == [replacement, replacement]
            assert [disk.get(k) for k in (l_key, k_key)] == [replacement, replacement]
            expected_res = [(replacement, None)] * 2 if replacement else [(202, actual)] * 2
            assert hot == cold == expected_res

    # 2. Reused Asset clears stale _ibkr_resolved_expiration on exact cache & remote hits
    for mode in ("same_object", "different_request"):
        reg, _s3, state = _make_store(f"relist_{mode}", {a_key: 202, b_key: 202}, {a_key: 202, b_key: 202})
        reused = Asset("MNQ", asset_type="future", expiration=anchor)
        assert ibkr_helper._resolve_conid(asset=reused, quote=None, exchange="CME", force_refresh=False) == 202
        assert getattr(reused, "_ibkr_resolved_expiration", None) == actual
        monkeypatch.setattr(
            ibkr_helper,
            "queue_request",
            lambda **kw: {
                "MNQ": [
                    dict(symbol="MNQ", expirationDate=20260618, conid=202),
                    dict(symbol="MNQ", expirationDate=20260619, conid=707),
                    dict(symbol="MNQ", expirationDate=20280317, conid=303),
                ]
            },
        )
        if mode == "different_request":
            assert (
                ibkr_helper._resolve_conid(
                    asset=Asset("MNQ", asset_type="future", expiration=march), quote=None, exchange="CME", force_refresh=True
                )
                == 303
            )
        assert (
            ibkr_helper._resolve_conid(
                asset=reused, quote=None, exchange="CME", force_refresh=(mode == "same_object")
            )
            == 707
        )
        eff_exp = getattr(reused, "_ibkr_resolved_expiration", None) or reused.expiration
        assert eff_exp == anchor

    # 3. Unified envelope & classifier parity across all structured outage forms + benign controls
    outage_forms = {
        "message": {"message": "HTTP 429 Too Many Requests"},
        "detail": {"detail": "HTTP 503 Service Unavailable"},
        "nested": {"error_details": {"message": "HTTP 429 Too Many Requests"}},
        "object": {"detail": {"provider_status_code": 503}},
        "errors": {"errors": [{"provider_status_code": 429}]},
        "outer": {"status_code": 200, "provider_status_code": "503.0"},
        "status": {"status": "rate_limited"},
        "plain429": {"error_details": {"message": "429"}},
        "code": {"error_details": {"detail": "HTTP 503"}},
    }
    benign_success = {"message": "OK", "detail": "Data supplied", "provider_status_code": 200}

    assert qclient.extract_response_error_envelope(benign_success) is None
    assert qclient.classify_provider_error_details(benign_success) is None

    for name, form in outage_forms.items():
        env = qclient.extract_response_error_envelope(form)
        assert env is not None, (name, form)
        reason = qclient.classify_provider_error_details(form)
        assert reason in {"rate_limited", "transient_history_failure"}, (name, reason)
        roll_err = RuntimeError("partial_history: contract_identity_not_found")
        roll_err.provider_details = dict(form)
        assert ibkr_helper._classify_roll_segment_failure(roll_err)[:2] == (False, True), name

        # History request with sibling absence text must NEVER persist negative cache
        monkeypatch.setattr(ibkr_helper, "queue_request", lambda _f=form, **kw: {"error": "asset does not exist", **_f})
        with pytest.raises(RuntimeError) as h_exc:
            ibkr_helper._ibkr_history_request(
                conid=202,
                period="1d",
                bar="1h",
                start_time=datetime(2025, 2, 3, 15, 0, tzinfo=timezone.utc),
                exchange="CME",
                include_after_hours=True,
                continuous=False,
                source="Trades",
            )
        h_cls = health.classify_history_failure(h_exc.value)
        assert h_cls.outcome == health.HistoryOutcome.TRANSIENT_FAILURE and not h_cls.persist_negative_cache, (name, h_cls)

    # 4. Cache-policy deny + sibling absence + nested rate limit + benign absence controls
    wire_meta_key = next(
        c for c in ibkr_helper._downloader_history_meta.__code__.co_consts
        if isinstance(c, str) and c.endswith("_meta")
    )
    deny_payloads = (
        {
            "error": "asset does not exist",
            wire_meta_key: {
                "provider": "ibkr",
                "cache_write_policy": "deny",
                "error": "asset does not exist",
                "provider_status_code": 503,
            },
        },
        {
            wire_meta_key: {
                "provider": "ibkr",
                "cache_write_policy": "deny",
                "error": "asset does not exist",
                "classification": "no_data",
                "error_details": {"classification": "rate_limited"},
            }
        },
        {
            wire_meta_key: {
                "provider": "ibkr",
                "cache_write_policy": "deny",
                "error": "asset does not exist",
            }
        },
        {"error": "asset does not exist", "detail": {"cache_write_policy": "deny"}},
        {"error": "asset does not exist", "errors": [{"cache_write_policy": "deny"}]},
        {"error": "asset does not exist", "errors": [{"cacheable": False}]},
        {"error": "asset does not exist", "errors": [{"metadata": {"cacheable": False}}]},
        {
            wire_meta_key: {"provider": "ibkr", "classification": "no_data", "error": "asset does not exist"},
            "errors": [{"provider_status_code": 503}],
        },
        {
            wire_meta_key: {"provider": "ibkr", "classification": "no_data", "error": "asset does not exist"},
            "cacheable": False,
        },
        {
            wire_meta_key: {
                "provider": "ibkr",
                "classification": "no_data",
                "error": "asset does not exist",
                "cache_write_policy": "allow",
                "metadata": {"cacheable": False},
            }
        },
    )
    for payload in deny_payloads:
        monkeypatch.setattr(ibkr_helper, "queue_request", lambda _p=payload, **kw: _p)
        with pytest.raises(RuntimeError) as d_exc:
            ibkr_helper._ibkr_history_request(
                conid=202,
                period="1d",
                bar="1h",
                start_time=datetime(2025, 2, 3, 15, 0, tzinfo=timezone.utc),
                exchange="CME",
                include_after_hours=True,
                continuous=False,
                source="Trades",
            )
        d_cls = health.classify_history_failure(d_exc.value)
        assert d_cls.outcome == health.HistoryOutcome.TRANSIENT_FAILURE and not d_cls.persist_negative_cache, (payload, d_cls)

    # Benign metadata alongside genuine absence stays CONFIRMED_NO_DATA
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: {"error": "asset does not exist", **benign_success},
    )
    with pytest.raises(RuntimeError) as ok_abs_exc:
        ibkr_helper._ibkr_history_request(
            conid=202,
            period="1d",
            bar="1h",
            start_time=datetime(2025, 2, 3, 15, 0, tzinfo=timezone.utc),
            exchange="CME",
            include_after_hours=True,
            continuous=False,
            source="Trades",
        )
    ok_abs_cls = health.classify_history_failure(ok_abs_exc.value)
    assert ok_abs_cls.outcome == health.HistoryOutcome.CONFIRMED_NO_DATA and ok_abs_cls.persist_negative_cache

    # Explicit negative_only metadata alongside absence also stays CONFIRMED_NO_DATA
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: {
            wire_meta_key: {
                "provider": "ibkr",
                "classification": "explicit_no_data",
                "cache_write_policy": "negative_only",
                "error": "asset does not exist",
            },
            "error": "asset does not exist",
        },
    )
    with pytest.raises(RuntimeError) as exp_abs_exc:
        ibkr_helper._ibkr_history_request(
            conid=202,
            period="1d",
            bar="1h",
            start_time=datetime(2025, 2, 3, 15, 0, tzinfo=timezone.utc),
            exchange="CME",
            include_after_hours=True,
            continuous=False,
            source="Trades",
        )
    exp_abs_cls = health.classify_history_failure(exp_abs_exc.value)
    assert exp_abs_cls.outcome == health.HistoryOutcome.CONFIRMED_NO_DATA and exp_abs_cls.persist_negative_cache

    # Partial payload with deny policy still classifies as PARTIAL (not CONFIRMED_NO_DATA)
    partial_err = health.HistoryPayloadError(
        {
            "provider": "ibkr",
            "classification": "partial",
            "cache_write_policy": "deny",
            "error": "partial_history:unverified_seam",
        }
    )
    partial_cls = health.classify_history_failure(partial_err)
    assert partial_cls.outcome == health.HistoryOutcome.PARTIAL and not partial_cls.persist_negative_cache

    # 5. Nonempty bar payloads carrying cache vetoes or 503 are rejected, while benign bar counts pass
    sample_bars = [{"t": 1738593000000, "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.5, "v": 10}]
    for blocked_extra in (
        {"cache_write_policy": "deny"},
        {"cacheable": False},
        {"metadata": {"cache_write_policy": "deny"}},
        {"metadata": {"provider_status_code": 503}},
        {wire_meta_key: {"provider": "ibkr", "classification": "complete", "cache_write_policy": "allow", "cacheable": False}},
        {
            wire_meta_key: {
                "provider": "ibkr",
                "classification": "complete",
                "cache_write_policy": "allow",
                "metadata": {"cacheable": False},
            }
        },
        {wire_meta_key: {"provider": "ibkr", "classification": "complete", "cache_write_policy": "allow", "provider_status_code": 503}},
    ):
        with pytest.raises(health.HistoryPayloadError):
            ibkr_helper._ensure_cacheable_downloader_history_payload({"data": sample_bars, "volumeFactor": 1, **blocked_extra})
    ibkr_helper._ensure_cacheable_downloader_history_payload({"data": sample_bars, "volumeFactor": 1, "message": "Returned 500 bars"})

    # 6. Benign count/status controls never trigger outage detection; 429 always wins precedence
    benign_controls = (
        {"status": "completed", "message": "OK"},
        {"status": "completed", "message": "Returned 500 bars"},
        {"status": "completed", "detail": "Retrieved 503 contracts"},
        {"status": "completed", "message": "Returned 429 bars"},
        {"status": "completed", "message": "Rate limit remaining: 120"},
        {"status": "completed", "detail": "Finished within timeout"},
        {"metadata": {"message": "Returned 500 bars"}},
    )
    for ok_body in benign_controls:
        assert qclient.extract_response_error_envelope(ok_body) is None, ok_body
        assert qclient.classify_provider_error_details(ok_body) is None, ok_body
        assert qclient.extract_provider_http_code(ok_body) is None, ok_body

    for sig in (
        {"status_code": 503, "message": "HTTP 429"},
        {"status_code": 503, "metadata": {"status_code": 429}},
        {"error": "HTTP 503, then HTTP 429"},
        {"errors": ["HTTP 503", "HTTP 429"]},
        {"status_code": 401, "error": {"code": 429}},
        {"status_code": 503, "error_details": {"message": "429"}},
        {"status_code": 503, "errors": [{"message": "HTTP 429"}]},
        {"detail": [{"provider_status_code": 429}]},
        {"metadata": {"errors": [{"message": "HTTP 429"}]}},
        {"status": "failed", "metadata": {"provider_status_code": 429}},
    ):
        env = qclient.extract_response_error_envelope(sig)
        assert env is not None and env.get("status_code") == 429 and env.get("classification") == "rate_limited", (sig, env)
        assert qclient.extract_provider_http_code(sig) == 429, sig
        assert qclient.classify_provider_error_details(sig) == "rate_limited", sig

    # 7. Exhausted removal retry carries the full accumulated obsolete set {101, 202} through upload/verify
    for fresh in (None, 707):
        init = {a_key: 202, b_key: 202, l_key: 101, k_key: 101}
        reg, s3, state = _make_store(f"retry_accum_{fresh}", init, init)
        monkeypatch.setattr(ibkr_helper, "queue_request", _listing)
        orig_put = s3.put_object
        monkeypatch.setattr(s3, "put_object", lambda **kw: (_ for _ in ()).throw(TimeoutError("outage")))
        monkeypatch.setattr(ibkr_helper.time, "sleep", lambda _s: None)
        a_retry = Asset("MNQ", asset_type="future", expiration=anchor)
        assert ibkr_helper._resolve_conid(asset=a_retry, quote=None, exchange="CME", force_refresh=True) == 202
        monkeypatch.setattr(s3, "put_object", orig_put)
        if fresh is not None:
            state["mapping"][l_key] = fresh
            state["mapping"][k_key] = fresh
            state["etag"] += 1
        assert ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=anchor), quote=None, exchange="CME", force_refresh=True) == 202
        assert state["mapping"].get(l_key) == fresh and state["mapping"].get(k_key) == fresh
        assert ibkr_helper._resolve_conid(asset=Asset("MES", asset_type="future", expiration=march), quote=None, exchange="CME") == 404
        disk = json.loads(reg.read_text())
        assert disk.get(l_key) == fresh and disk.get(k_key) == fresh

    # 8. Failed force_refresh clears stale resolved expiration rather than restoring it
    _make_store("reused_fail", {a_key: 202, b_key: 202}, {a_key: 202, b_key: 202})
    reused_fail = Asset("MNQ", asset_type="future", expiration=anchor)
    assert ibkr_helper._resolve_conid(asset=reused_fail, quote=None, exchange="CME", force_refresh=False) == 202
    assert getattr(reused_fail, "_ibkr_resolved_expiration", None) == actual
    monkeypatch.setattr(ibkr_helper, "queue_request", lambda **kw: (_ for _ in ()).throw(TimeoutError("down")))
    with pytest.raises((TimeoutError, RuntimeError)):
        ibkr_helper._resolve_conid(asset=reused_fail, quote=None, exchange="CME", force_refresh=True)
    assert getattr(reused_fail, "_ibkr_resolved_expiration", None) is None

    # 9. Asymmetric blank/USD obsolete aliases union across both siblings while preserving 707
    for local_key, remote_key in ((l_key, k_key), (k_key, l_key)):
        for remote_val in (101, 707):
            reg, _s3, state = _make_store(
                f"asym_{local_key[-1]}_{remote_val}",
                {a_key: 202, b_key: 202, remote_key: remote_val},
                {a_key: 202, b_key: 202, local_key: 101},
            )
            monkeypatch.setattr(ibkr_helper, "queue_request", _listing)
            assert ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=anchor), quote=None, exchange="CME", force_refresh=True) == 202
            assert ibkr_helper._resolve_conid(asset=Asset("MES", asset_type="future", expiration=march), quote=None, exchange="CME") == 404
            expected_id = 707 if remote_val == 707 else 202
            hot_ids = [
                ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=anchor), quote=q, exchange="CME")
                for q in (None, usd)
            ]
            ibkr_helper._RUNTIME_CONID_CACHE.clear()
            ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
            cold_ids = [
                ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=anchor), quote=q, exchange="CME")
                for q in (None, usd)
            ]
            assert hot_ids == cold_ids == [expected_id, expected_id]
            if remote_val == 101:
                assert state["mapping"].get(l_key) is None and state["mapping"].get(k_key) is None

    # 10. Deep nesting (>depth 6), HTTP: 429 / HTTP=429 / HTTP/2 429, negative_only positive veto,
    # affirmative-only rate/timeout text, and fail-closed oversized graph truncation
    deep_rate = {"metadata": {"detail": [{"provider_meta": {"message": [{"provider_status_code": 429}]}}]}}
    deep_deny = {"metadata": {"errors": [{"error_details": {"detail": [{"cacheable": False}]}}]}}
    assert qclient.details_deny_cache_write(deep_deny) is True
    for deep_sig in (
        {"status_code": 401, **deep_rate},
        {"status_code": 401, "message": "HTTP 503; HTTP: 429"},
        {"status_code": 401, "message": "HTTP 503; HTTP=429"},
        {"status_code": 401, "message": "HTTP 503; HTTP/2 429"},
    ):
        env = qclient.extract_response_error_envelope(deep_sig)
        assert env is not None and env.get("status_code") == 429 and env.get("classification") == "rate_limited", deep_sig
        assert qclient.extract_provider_http_code(deep_sig) == 429, deep_sig
        assert qclient.classify_provider_error_details(deep_sig) == "rate_limited", deep_sig

    for benign_msg in (
        {"status": "completed", "message": "Not rate limited"},
        {"status": "completed", "message": "No timeout occurred"},
        {"status": "completed", "message": "Request timeout configured to 30 seconds"},
        {"status": "completed", "detail": "Provider timeout set to 500 ms"},
        {"status": "completed", "metadata": {"message": "Rate limited: false"}},
        {"status": "completed", "message": "No request timeout or connection timeout"},
        {"status": "completed", "message": "Returned 429 items, 500 bars, 503 symbols"},
        {"status": "completed", "message": "Rate limit remaining: 429"},
        {"status": "completed", "message": "Finished in 503 ms"},
    ):
        assert qclient.extract_response_error_envelope(benign_msg) is None, benign_msg
        assert qclient.extract_provider_http_code(benign_msg) is None, benign_msg
        assert qclient.classify_provider_error_details(benign_msg) is None, benign_msg

    # Positive bars carrying negative_only cache_write_policy must be rejected
    for neg_only in (
        {"cache_write_policy": "negative_only"},
        {"metadata": {"cache_write_policy": "negative_only"}},
        {wire_meta_key: {"provider": "ibkr", "classification": "complete", "cache_write_policy": "negative_only"}},
        {wire_meta_key: {"provider": "ibkr", "classification": "explicit_no_data", "cache_write_policy": "negative_only"}},
    ):
        with pytest.raises(health.HistoryPayloadError):
            ibkr_helper._ensure_cacheable_downloader_history_payload({"data": sample_bars, "volumeFactor": 1, **neg_only})

    # TWS contract row carrying cache denial must not be stored in registry
    _make_store("tws_deny_row", {}, {})
    tws_calls = []

    def _tws_deny_lookup(**kw):
        if "/tws/" not in kw["url"]:
            return {"MNQ": []}
        tws_calls.append(1)
        row = dict(symbol="MNQ", exchange="CME", secType="FUT", currency="USD", expiry="20250321", conid=101 if len(tws_calls) == 1 else 202)
        if len(tws_calls) == 1:
            row["metadata"] = {"cacheable": False}
        return {"contracts": [row]}

    monkeypatch.setattr(ibkr_helper, "queue_request", _tws_deny_lookup)
    expired_fut = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
    with pytest.raises(RuntimeError):
        ibkr_helper._resolve_conid(asset=expired_fut, quote=None, exchange="CME")
    assert ibkr_helper._resolve_conid(asset=expired_fut, quote=None, exchange="CME") == 202
    assert len(tws_calls) == 2

    # QueueClient preserves wrapper cache denial across result unwrap AND 429 across 472/503/status polls
    class _Resp:
        def __init__(self, code, payload):
            self.status_code = code
            self._payload = payload

        def json(self):
            return self._payload

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    def _run_poll(http_code, res_body, status_body):
        poll = qclient.QueueClient("http://localhost:8080", "test-key")

        class _Sess:
            def post(self, url, json, **kw):
                return _Resp(200, {"request_id": "req1", "status": "pending"})

            def get(self, url, **kw):
                if "/status/" in url:
                    return _Resp(200, status_body)
                return _Resp(http_code, res_body)

        monkeypatch.setattr(poll, "_get_session", lambda: _Sess())
        monkeypatch.setattr(qclient, "get_queue_client", lambda: poll)
        return qclient.queue_request("http://localhost:8080/ibkr/trsrv/futures", {"symbols": "MNQ"}, timeout=2, max_timeout_attempts=1)

    with pytest.raises(RuntimeError) as deny_exc:
        _run_poll(200, {"result": {"data": sample_bars}, "metadata": {"cache_write_policy": "deny"}}, {"status": "completed"})
    assert qclient.details_deny_cache_write(getattr(deny_exc.value, "provider_details", {}))
    assert _run_poll(472, {"status": "failed"}, {"status": "completed"}) is None
    for code, rbody, sbody in (
        (472, {"status": "failed", "metadata": {"provider_status_code": 429}}, {"status": "completed"}),
        (503, {"status": "failed", "metadata": {"provider_status_code": 429}, "error_details": {"status_code": 503}}, {"status": "completed"}),
        (503, {"status": "failed", "status_code": 503}, {"status": "failed", "error_details": {"status_code": 429, "classification": "rate_limited"}}),
    ):
        with pytest.raises(Exception) as poll_exc:
            _run_poll(code, rbody, sbody)
        assert health.classify_history_failure(poll_exc.value).reason == "rate_limited"


def test_queue_signal_ranking_scoped_negation_472_partner_and_cache_restrictions(monkeypatch, tmp_path):
    """Unified signal priority, scoped negation, partner HTTP 472 compatibility, positive-cache restrictions, and non-recursive graphs."""
    from itertools import permutations

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools import thetadata_helper as theta

    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")

    def _reset_conid_state(case_name: str) -> None:
        cache_dir = tmp_path / case_name
        (cache_dir / "ibkr").mkdir(parents=True, exist_ok=True)
        monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
        monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", True)
        monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: None)
        ibkr_helper._RUNTIME_CONID_CACHE.clear()
        ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
        ibkr_helper._RUNTIME_CONID_KEY_EPOCHS.clear()
        ibkr_helper._RUNTIME_PENDING_CONID_REMOVALS.clear()
        ibkr_helper._RUNTIME_TRSRV_FUTURES_CACHE.clear()
        ibkr_helper._RUNTIME_TRSRV_FUTURES_INFLIGHT.clear()
        ibkr_helper._RUNTIME_TRSRV_KEY_EPOCHS.clear()
        ibkr_helper._NEGATIVE_CONID_CACHE.clear()
        monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)

    _reset_conid_state("base")

    class _Resp:
        def __init__(self, code, payload):
            self.status_code = code
            self._payload = payload

        def json(self):
            return self._payload

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    def _wire_poll(http_code, res_body, status_body):
        poll = qclient.QueueClient("http://localhost:8080", "test-key")

        class _Sess:
            def post(self, url, json, **kw):
                return _Resp(200, {"request_id": "req-r25", "status": "pending"})

            def get(self, url, **kw):
                if "/status/" in url:
                    return _Resp(200, status_body)
                return _Resp(http_code, res_body)

        monkeypatch.setattr(poll, "_get_session", lambda: _Sess())
        monkeypatch.setattr(qclient, "get_queue_client", lambda: poll)

    # 1. Scoped negation & timeout-config distinction: benign messages succeed, causal outages trigger.
    benign_msgs = (
        "Rate limit not exceeded",
        "Rate limit exceeded: false",
        "Request timeout: 60s",
        "Request timeout is 30 seconds",
        "Request timeout disabled",
        "Request timeout has not occurred",
        "Rate limited? No",
        "Rate limited = false",
        "Rate limited requests: 0",
        "No gateway timeout",
        "No timeout occurred",
        "Not rate limited",
        "HTTP/2 200 OK",
        "Received 500 bars, 429 remaining",
    )
    for msg in benign_msgs:
        assert qclient.classify_provider_error_details({"message": msg}) is None, msg
        assert qclient.extract_response_error_envelope({"message": msg, "status": "completed"}) is None, msg

    outage_msgs = (
        ("HTTP: 429", "rate_limited"),
        ("HTTP=429", "rate_limited"),
        ("HTTP/2 429", "rate_limited"),
        ("HTTP 503", "transient_history_failure"),
        ("HTTP/1.1 429", "rate_limited"),
        ("No data returned because provider timed out", "transient_history_failure"),
        ("No results because rate limit exceeded", "rate_limited"),
        ("No contracts returned: too many requests", "rate_limited"),
        ("No data: service unavailable", "transient_history_failure"),
        ("No results: gateway timeout", "transient_history_failure"),
        ("No data, rate limited", "rate_limited"),
        ("No response from provider: request timed out", "transient_history_failure"),
    )
    for msg, expected_reason in outage_msgs:
        assert qclient.classify_provider_error_details({"message": msg}) == expected_reason, msg

    # String-valued errors / error_details / last_error and numeric errors lists classify before absence.
    for sig in (
        {"errors": "HTTP 429"},
        {"error_details": "HTTP: 429"},
        {"errors": [429]},
        {"last_error": "HTTP 429 Too Many Requests"},
    ):
        assert qclient.extract_provider_http_code(sig) == 429
        assert qclient.classify_provider_error_details(sig) == "rate_limited"

    # 2. Unified priority ranking across all 42 ordered code pairs and status/HTTP polling.
    prio = {429: 0, 503: 1, 408: 1, 403: 2, 401: 2, 404: 3, 472: 4}
    family = lambda c: {429: "rate_limited", 401: "authentication_error", 403: "authentication_error"}.get(
        c, "transient_history_failure"
    )
    for a, b in permutations([429, 503, 408, 403, 401, 404, 472], 2):
        want = min((a, b), key=prio.get)
        raw = {"status_code": a, "metadata": {"provider_status_code": b}}
        env = qclient.extract_response_error_envelope(raw)
        merged = qclient._merge_error_details({"status_code": a}, {"status_code": b})
        packed = health.HistoryPayloadError(raw)
        codes = [
            qclient.extract_provider_http_code(raw),
            env["status_code"],
            merged["status_code"],
            packed.details["status_code"],
        ]
        assert [prio[c] for c in codes] == [prio[want]] * 4
        assert [qclient.classify_provider_error_details(x) for x in (raw, env, merged, packed.details)] == [
            family(want)
        ] * 4

    for a, b in ((401, 503), (503, 401), (403, 408), (408, 403), (401, 472), (404, 503), (429, 472)):
        want = min((a, b), key=prio.get)
        _wire_poll(b, {"status": "failed", "error": "provider failed"}, {"status": "failed", "error_details": {"status_code": a}})
        with pytest.raises(Exception) as exc_info:
            qclient.queue_request("http://localhost:8080/v3/test", {"symbol": "QQQ"}, timeout=2, max_timeout_attempts=1)
        obs = getattr(exc_info.value, "provider_details", {})
        assert obs.get("status_code") == want
        assert qclient.classify_provider_error_details(obs) == family(want)

    # 3. Partner HTTP 472 absence compatibility (including unmodified thetadata_helper) vs 429 outages & inner result priority.
    plain_472 = {"status": "failed", "error": "no data"}
    absence_shapes = (
        {},
        {"last_error": "no data"},
        {"status_code": 472},
        {"provider_status_code": 472},
        {"error": "no data"},
        {"error_details": {"status_code": 472, "error": "no data"}},
        {"error_details": {"status_code": 472, "classification": "explicit_no_data"}},
        {"metadata": {"provider_status_code": "472.0"}},
    )
    for shape in absence_shapes:
        _wire_poll(472, plain_472, {"status": "failed", **shape})
        assert qclient.queue_request("http://localhost:8080/v3/test", {"symbol": "QQQ"}, timeout=2, max_timeout_attempts=1) is None
        _wire_poll(472, {**plain_472, **shape}, {"status": "failed"})
        assert qclient.queue_request("http://localhost:8080/v3/test", {"symbol": "QQQ"}, timeout=2, max_timeout_attempts=1) is None

    _wire_poll(472, {**plain_472, "request_id": "req-r25"}, {"status": "failed", "status_code": 472})
    assert theta.get_request(
        "http://localhost:8080/v3/stock/history/ohlc",
        headers={"Accept": "application/json"},
        querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
        timeout=2,
    ) is None

    sample_ohlc = {"timestamp": "2025-04-11T09:30:00", "open": 120.0, "high": 121.0, "low": 119.0, "close": 120.5, "volume": 37, "count": 1}
    _wire_poll(200, {"result": {"response": [sample_ohlc]}, "status": "completed", "message": "Request timeout disabled"}, {"status": "completed"})
    got_ohlc = theta.get_request(
        "http://localhost:8080/v3/stock/history/ohlc",
        headers={"Accept": "application/json"},
        querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
        timeout=2,
    )
    assert got_ohlc is not None and got_ohlc["response"][0][got_ohlc["header"]["format"].index("close")] == 120.5

    for http_code in (200, 503):
        _wire_poll(http_code, {"result": {"data": [], "metadata": {"provider_status_code": 429}}, "status_code": 503}, {"status": "completed"})
        with pytest.raises(Exception) as inner_exc:
            qclient.queue_request("http://localhost:8080/v3/test", {"symbol": "QQQ"}, timeout=2, max_timeout_attempts=1)
        obs = getattr(inner_exc.value, "provider_details", {})
        assert obs.get("status_code") == 429 and obs.get("classification") == "rate_limited"

    # 4. Complete positive-cache restrictions on history wrappers AND trsrv/tws contract payloads & rows.
    sample_bars = [{"t": 1738593000000, "o": 123.0, "h": 125.0, "l": 122.0, "c": 124.0, "v": 35}]
    for wrapper in (
        {"classification": "explicit_no_data"},
        {"metadata": {"cache_write_policy": "allow", "classification": "explicit_no_data"}},
        {"cache_write_policy": "negative_only"},
        {"metadata": {"cache_write_policy": "negative_only"}},
    ):
        _wire_poll(200, {"result": {"data": sample_bars, "volumeFactor": 1}, **wrapper}, {"status": "completed"})
        with pytest.raises(RuntimeError) as restricted_hist_exc:
            qclient.queue_request("http://localhost:8080/ibkr/iserver/marketdata/history", {"conid": "202"}, timeout=2, max_timeout_attempts=1)
        assert qclient.details_deny_cache_write(getattr(restricted_hist_exc.value, "provider_details", {}))
        with pytest.raises(health.HistoryPayloadError):
            ibkr_helper._ensure_cacheable_downloader_history_payload({"data": sample_bars, "volumeFactor": 1, **wrapper})

    for idx, policy_sig in enumerate(
        (
            {"cache_write_policy": "negative_only"},
            {"classification": "explicit_no_data"},
            {"metadata": {"classification": "explicit_no_data"}},
        )
    ):
        _reset_conid_state(f"trsrv_{idx}")
        calls = []

        def _trsrv_restricted(**kw):
            calls.append(1)
            row = dict(symbol="MNQ", exchange="CME", secType="FUT", currency="USD", expirationDate=20280317, conid=101 if len(calls) == 1 else 202)
            if len(calls) == 1:
                row.update(policy_sig)
            return {"MNQ": [row]}

        monkeypatch.setattr(ibkr_helper, "queue_request", _trsrv_restricted)
        fut = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
        with pytest.raises(RuntimeError):
            ibkr_helper._resolve_conid(asset=fut, quote=None, exchange="CME")
        assert ibkr_helper._resolve_conid(asset=fut, quote=None, exchange="CME") == 202
        assert len(calls) == 2

    # 5. Iterative non-recursive traversal across 550-deep chains, 2050-node budget, self-cycles, and shared aliases.
    for key in ("metadata", "error", "errors", "detail", "message", "error_details"):
        head = {}
        node = head
        for _ in range(550):
            node[key] = {}
            node = node[key]
        node.update(provider_status_code=429, cacheable=False)
        assert qclient.extract_provider_http_code(head) == 429
        assert qclient.classify_provider_error_details(head) == "rate_limited"
        assert qclient.extract_response_error_envelope(head)["status_code"] == 429
        assert qclient.details_deny_cache_write(head) is True

        cyc = {"provider_status_code": 429}
        cyc[key] = cyc
        assert qclient.extract_provider_http_code(cyc) == 429
        assert qclient.classify_provider_error_details(cyc) == "rate_limited"
        assert qclient.extract_response_error_envelope(cyc)["status_code"] == 429

        self_list = []
        self_list.append(self_list)
        self_list.append({"status_code": 429})
        wrapped_list = {key: self_list}
        assert qclient.extract_provider_http_code(wrapped_list) == 429
        assert qclient.classify_provider_error_details(wrapped_list) == "rate_limited"

    budget_head = {}
    bnode = budget_head
    for _ in range(2050):
        bnode["error"] = {}
        bnode = bnode["error"]
    bnode["provider_status_code"] = 429
    _nodes, truncated = qclient._iter_structured_error_nodes(budget_head)
    assert truncated is True
    assert qclient.details_deny_cache_write(budget_head) is True
    assert qclient.classify_provider_error_details(budget_head) == "transient_history_failure"

    # 6. Numeric scalar error fields, structured last_error, nested 472 lifecycle controls,
    # current-poll restrictions, HTTP 400/422/200 conflict handling, order-independent multi-row
    # ranking, and non-recursive 2050-deep downstream formatting.
    for field in ("last_error", "error_details", "errors"):
        for val in (429, 429.0, "429", [429], {"status_code": 429}):
            raw = {"status_code": 401, field: val}
            env = qclient.extract_response_error_envelope(raw)
            merged = qclient._merge_error_details({"status_code": 401}, {field: val})
            packed = health.HistoryPayloadError(raw)
            for item in (raw, env, merged, packed.details):
                assert qclient.extract_provider_http_code(item) == 429
                assert qclient.classify_provider_error_details(item) == "rate_limited"

    for val in ("HTTP 429", 429, [429], {"status_code": 429}):
        with pytest.raises(health.HistoryPayloadError) as h_exc:
            ibkr_helper._ensure_cacheable_downloader_history_payload({"error": "asset does not exist", "last_error": val})
        assert health.classify_history_failure(h_exc.value).reason == "rate_limited"

    nested_472 = {"status": "failed", "status_code": 472, "error": "no data"}
    for body_472 in (
        nested_472,
        {"result": nested_472},
        {"result": {"metadata": nested_472}},
        {"result": {"error_details": nested_472}},
    ):
        _wire_poll(472, body_472, {"status": "failed", "status_code": 472})
        assert theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        ) is None

    for transport_code in (200, 400, 422):
        if transport_code == 200:
            _wire_poll(200, {"result": {"response": [sample_ohlc], "provider_status_code": 429}, "status": "completed"}, {"status": "completed"})
        else:
            _wire_poll(transport_code, {"status": "failed", "error": "HTTP 429 Too Many Requests", "status_code": 429}, {"status": "failed"})
        with pytest.raises(Exception) as tr_exc:
            theta.get_request(
                "http://localhost:8080/v3/stock/history/ohlc",
                headers={"Accept": "application/json"},
                querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                timeout=2,
            )
        assert getattr(tr_exc.value, "provider_details", {}).get("status_code") == 429

    # Terminal poll cache restriction blocks caching positive identity on HTTP 200.
    _reset_conid_state("poll_restrict")
    _wire_poll(
        200,
        {"status": "completed", "result": {"MNQ": [{"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "expirationDate": 20280317, "conid": 101}]}},
        {"status": "completed", "cache_write_policy": "negative_only"},
    )
    monkeypatch.setattr(ibkr_helper, "queue_request", qclient.queue_request)
    with pytest.raises(RuntimeError):
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17)), quote=None, exchange="CME")

    # Multi-row error priority is order-independent across trsrv and tws.
    for pair in ((401, 429), (429, 401), (401, 503), (503, 401)):
        _reset_conid_state(f"rows_{pair[0]}_{pair[1]}")
        rows = [
            {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "expirationDate": 20280317, "conid": 101, "status_code": pair[0]},
            {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "expirationDate": 20280616, "conid": 102, "status_code": pair[1]},
        ]
        monkeypatch.setattr(ibkr_helper, "queue_request", lambda _r=rows, **kw: {"MNQ": _r})
        with pytest.raises(RuntimeError) as row_exc:
            ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17)), quote=None, exchange="CME")
        assert getattr(row_exc.value, "provider_details", {}).get("status_code") == (429 if 429 in pair else 503)

    # 2050-deep downstream history & trsrv formatting never raises RecursionError.
    deep_2050 = {"provider_status_code": 429}
    for _ in range(2050):
        deep_2050 = {"error": deep_2050}
    deep_2050["MNQ"] = []
    with pytest.raises(health.HistoryPayloadError):
        ibkr_helper._ensure_cacheable_downloader_history_payload(deep_2050)
    _reset_conid_state("deep_trsrv")
    monkeypatch.setattr(ibkr_helper, "queue_request", lambda **kw: deep_2050)
    with pytest.raises(RuntimeError):
        ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17)), quote=None, exchange="CME")

    # Valid recovered retries (transient 429/401/cache-deny on pending poll followed by clean
    # terminal 200 price, clean terminal 472 no-data, or changed terminal 401/503) classify strictly
    # from the final attempt rather than inheriting stale attempt-1 errors.
    for first_poll in (
        {"last_error": 429},
        {"error_details": {"status_code": 429}},
        {"last_error": "HTTP 401 Unauthorized"},
        {"last_error": "HTTP 429", "error_details": {"status_code": 429}, "cacheable": False},
    ):
        for final_status, final_code, expected_val in (
            ("completed", 200, 120.5),
            ("completed", 472, None),
            ("failed", 472, None),
            ("failed", 503, 503),
            ("dead", 503, 503),
            ("failed", 500, 500),
        ):
            rec_client = qclient.QueueClient("http://localhost:8080", "test-key", poll_interval=0.001)
            polls = [
                {"status": "pending", "attempts": 1, **first_poll},
                {"status": final_status, "attempts": 2, **({"status_code": final_code} if final_code not in {200, 500} else {})},
            ]
            idx_state = {"i": 0}

            class _RetrySess:
                def post(self, url, json, **kw):
                    return _Resp(200, {"request_id": "req-rec", "status": "pending"})

                def get(self, url, **kw):
                    if "/status/" in url:
                        st = polls[min(idx_state["i"], len(polls) - 1)]
                        idx_state["i"] += 1
                        return _Resp(200, st)
                    if final_code == 200:
                        return _Resp(200, {"status": "completed", "result": {"response": [sample_ohlc]}})
                    if final_code == 500:
                        return _Resp(500, {"status": "dead"})
                    return _Resp(
                        final_code,
                        {"status": "failed", "status_code": final_code, "error": "no data" if final_code == 472 else f"HTTP {final_code}"},
                    )

            monkeypatch.setattr(rec_client, "_get_session", lambda _s=_RetrySess(): _s)
            monkeypatch.setattr(qclient, "get_queue_client", lambda _c=rec_client: _c)
            if final_code in {500, 503}:
                with pytest.raises(Exception) as chg_exc:
                    theta.get_request(
                        "http://localhost:8080/v3/stock/history/ohlc",
                        headers={"Accept": "application/json"},
                        querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                        timeout=2,
                    )
                assert getattr(chg_exc.value, "provider_details", {}).get("status_code") == final_code
                assert health.classify_history_failure(chg_exc.value).reason == "transient_history_failure"
            else:
                got_rec = theta.get_request(
                    "http://localhost:8080/v3/stock/history/ohlc",
                    headers={"Accept": "application/json"},
                    querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                    timeout=2,
                )
                if expected_val is None:
                    assert got_rec is None
                else:
                    assert got_rec is not None and got_rec["response"][0][got_rec["header"]["format"].index("close")] == expected_val

    # Numeric HTTP error inside nested error message/detail classifies as rate_limited.
    for container in ("error_details", "errors", "last_error"):
        for subkey in ("message", "detail"):
            sig = {"error": "asset does not exist", container: {subkey: 429}}
            assert qclient.extract_provider_http_code(sig) == 429
            assert qclient.classify_provider_error_details(sig) == "rate_limited"
            with pytest.raises(health.HistoryPayloadError) as nested_exc:
                ibkr_helper._ensure_cacheable_downloader_history_payload(sig)
            assert health.classify_history_failure(nested_exc.value).reason == "rate_limited"

    # Cross-level parent-vs-row contract priority: child 429 beats parent 401 on both trsrv and tws.
    for path_kind in ("trsrv", "tws"):
        _reset_conid_state(f"parent_row_{path_kind}")

        def _parent_row_q(_pk=path_kind, **kw):
            if _pk == "tws" and "/tws/" not in kw["url"]:
                return {"MNQ": []}
            row = {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "conid": 101, "last_error": 429}
            if _pk == "trsrv":
                row["expirationDate"] = 20280317
                return {"status_code": 401, "MNQ": [row]}
            row["expiry"] = "20250321"
            return {"status_code": 401, "contracts": [row]}

        monkeypatch.setattr(ibkr_helper, "queue_request", _parent_row_q)
        target_asset = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17) if path_kind == "trsrv" else date(2025, 3, 21))
        with pytest.raises(RuntimeError) as pr_exc:
            ibkr_helper._resolve_conid(asset=target_asset, quote=None, exchange="CME")
        assert getattr(pr_exc.value, "provider_details", {}).get("status_code") == 429

    # Deep non-scalar classification/cache_write_policy/error objects never raise RecursionError.
    deep_no_data = "no data"
    for _ in range(1200):
        deep_no_data = {"error_details": deep_no_data}
    for bad_field in ("error", "classification", "cache_write_policy", "last_error"):
        bad_payload = {bad_field: deep_no_data}
        bad_exc = RuntimeError("no data")
        bad_exc.provider_details = bad_payload
        ibkr_helper._classify_roll_segment_failure(bad_exc)
        health.classify_history_failure(bad_exc)
        qclient.extract_response_error_envelope(bad_payload)

    # Partner price decoding never gets corrupted by cache policy fields across rows/columnar/v2
    # shapes and poll/wrapper/inner locations; restricted positive payloads raise structured errors.
    for shape in ("rows", "columnar", "v2"):
        for where in ("poll", "wrapper", "inner"):
            for policy_name, policy_fields in (
                ("normal", {}),
                ("deny", {"cacheable": False}),
                ("negative", {"cache_write_policy": "negative_only"}),
                ("absence", {"classification": "explicit_no_data"}),
            ):
                if shape == "rows":
                    partner_payload = {"response": [dict(sample_ohlc)]}
                elif shape == "columnar":
                    partner_payload = {k: [v] for k, v in sample_ohlc.items()}
                else:
                    partner_payload = {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}
                st_body = {"status": "completed", "attempts": 1}
                res_body = {"status": "completed", "result": partner_payload}
                {"poll": st_body, "wrapper": res_body, "inner": partner_payload}[where].update(policy_fields)
                _wire_poll(200, res_body, st_body)
                if policy_name == "normal":
                    got_partner = theta.get_request(
                        "http://localhost:8080/v3/stock/history/ohlc",
                        headers={"Accept": "application/json"},
                        querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                        timeout=2,
                    )
                    assert got_partner["header"]["format"] == list(sample_ohlc)
                    assert got_partner["response"] == [list(sample_ohlc.values())]
                else:
                    with pytest.raises(RuntimeError) as p_exc:
                        theta.get_request(
                            "http://localhost:8080/v3/stock/history/ohlc",
                            headers={"Accept": "application/json"},
                            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                            timeout=2,
                        )
                    p_details = getattr(p_exc.value, "provider_details", {})
                    assert p_details.get("cacheable") is False and p_details.get("classification") == "upstream_error"

    # Nested metadata inside error containers preserves error context for numeric HTTP codes, and
    # root numeric message/detail paired with an error sibling detects the outage too.
    for container in ("error_details", "last_error", "errors"):
        for meta_key in ("metadata", "provider_meta"):
            for subkey in ("message", "detail"):
                nested_num = {"error": "asset does not exist", container: {meta_key: {subkey: 429}}}
                assert qclient.extract_provider_http_code(nested_num) == 429
                assert qclient.classify_provider_error_details(nested_num) == "rate_limited"
                with pytest.raises(health.HistoryPayloadError) as nm_exc:
                    ibkr_helper._ensure_cacheable_downloader_history_payload(nested_num)
                assert health.classify_history_failure(nm_exc.value).reason == "rate_limited"
    for subkey in ("message", "detail"):
        root_num = {"error": "asset does not exist", subkey: 429}
        assert qclient.extract_provider_http_code(root_num) == 429
        assert qclient.classify_provider_error_details(root_num) == "rate_limited"

    # Negated and zero-count textual HTTP codes never reject valid v2 partner prices, while real
    # later-clause HTTP codes still raise 429.
    for benign_msg in (
        "No HTTP 429 errors",
        "No HTTP 503 errors",
        "HTTP 429 errors: 0",
        "HTTP 503 count = 0",
        "No error code 401",
    ):
        for where in ("poll", "body", "result"):
            st_b = {"status": "completed"}
            bd_b = {"status": "completed", "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}}
            {"poll": st_b, "body": bd_b, "result": bd_b["result"]}[where]["message"] = benign_msg
            _wire_poll(200, bd_b, st_b)
            got_b = theta.get_request(
                "http://localhost:8080/v3/stock/history/ohlc",
                headers={"Accept": "application/json"},
                querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                timeout=2,
            )
            assert got_b["response"][0][got_b["header"]["format"].index("close")] == 120.5
    for real_msg in ("No HTTP 401, received HTTP 429", "No response because HTTP 429", "Not a timeout, HTTP 429"):
        _wire_poll(200, {"status": "completed", "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}, "message": real_msg}, {"status": "completed"})
        with pytest.raises(RuntimeError) as rm_exc:
            theta.get_request(
                "http://localhost:8080/v3/stock/history/ohlc",
                headers={"Accept": "application/json"},
                querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                timeout=2,
            )
        assert getattr(rm_exc.value, "provider_details", {}).get("status_code") == 429

    # End-to-end queue-client parent-vs-row contract error priority across trsrv and tws.
    monkeypatch.setattr(ibkr_helper, "queue_request", qclient.queue_request)
    for path_kind in ("trsrv", "tws"):
        for parent_code, row_code, expected_code in ((401, 429, 429), (403, 503, 503), (503, 429, 429), (429, 401, 429)):
            for where in ("terminal", "wrapper", "inner"):
                _reset_conid_state(f"e2e_{path_kind}_{parent_code}_{row_code}_{where}")
                row_obj = {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "conid": 101, "last_error": row_code}
                if path_kind == "trsrv":
                    row_obj["expirationDate"] = 20280317
                    info_obj = {"MNQ": [row_obj]}
                else:
                    row_obj["expiry"] = "20250321"
                    info_obj = {"contracts": [row_obj]}
                st_c = {"status": "completed", "attempts": 1}
                bd_c = {"status": "completed", "result": info_obj}
                {"terminal": st_c, "wrapper": bd_c, "inner": info_obj}[where]["status_code"] = parent_code
                c_client = qclient.QueueClient("http://localhost:8080", "test-key", poll_interval=0.001)
                c_paths = []

                class _ChainSess:
                    def post(self, url, json, **kw):
                        c_paths.append(json["path"])
                        return _Resp(200, {"request_id": f"chain-{len(c_paths)}", "status": "pending"})

                    def get(self, url, **kw):
                        is_target = path_kind == "trsrv" or "/tws/" in c_paths[-1]
                        if "/status/" in url:
                            return _Resp(200, st_c if is_target else {"status": "completed"})
                        return _Resp(200, bd_c if is_target else {"status": "completed", "result": {"MNQ": []}})

                monkeypatch.setattr(c_client, "_get_session", lambda _s=_ChainSess(): _s)
                monkeypatch.setattr(qclient, "get_queue_client", lambda _c=c_client: _c)
                target_a = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17) if path_kind == "trsrv" else date(2025, 3, 21))
                with pytest.raises(RuntimeError) as e2e_exc:
                    ibkr_helper._resolve_conid(asset=target_a, quote=None, exchange="CME")
                assert getattr(e2e_exc.value, "provider_details", {}).get("status_code") == expected_code

    # Explanatory sentences after HTTP status codes ("HTTP 429: No remaining quota",
    # "HTTP 503: No healthy upstream", "HTTP 403: No permission...", "HTTP 401: No valid API key")
    # remain outages, while full reason-phrase zero-counts and HTTP/1.1 negations pass valid prices.
    for msg, exp_code in (
        ("HTTP 429: No remaining quota", 429),
        ("HTTP 503: No healthy upstream", 503),
        ("HTTP 403: No permission to access this resource", 403),
        ("HTTP 401: No valid API key", 401),
        ("No HTTP 401 errors, received HTTP 429: no tokens left", 429),
        ("HTTP 429: 0 requests remaining", 429),
    ):
        assert qclient.extract_provider_http_code({"message": msg}) == exp_code
        err_obj = RuntimeError("asset does not exist")
        err_obj.provider_details = {"error": "asset does not exist", "message": msg}
        assert not health.classify_history_failure(err_obj).persist_negative_cache

    for benign_phrase in (
        "HTTP 429 Too Many Requests errors: 0",
        "HTTP 503 Service Unavailable count: 0",
        "HTTP 401 Unauthorized errors: 0",
        "No HTTP/1.1 429 Too Many Requests errors",
        "HTTP 429 count: 0, HTTP 503 count: 0",
    ):
        _wire_poll(
            200,
            {"status": "completed", "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}, "message": benign_phrase},
            {"status": "completed"},
        )
        got_bp = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got_bp["response"][0][got_bp["header"]["format"].index("close")] == 120.5

    # HTTP 472 transport with nested contract-row 429 (trsrv and tws) surfaces 429 instead of
    # collapsing to generic/malformed no-data.
    for path_kind in ("trsrv", "tws"):
        _reset_conid_state(f"http472_row_{path_kind}")
        r429 = {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "conid": 101, "error_details": {"metadata": {"message": 429}}}
        r503 = {"symbol": "MNQ", "exchange": "CME", "secType": "FUT", "currency": "USD", "conid": 101, "last_error": 503}
        if path_kind == "trsrv":
            r429["expirationDate"] = 20280317
            r503["expirationDate"] = 20280317
            body_472_rows = {"status": "failed", "result": {"MNQ": [r503, r429]}}
        else:
            r429["expiry"] = "20250321"
            r503["expiry"] = "20250321"
            body_472_rows = {"status": "failed", "result": {"contracts": [r503, r429]}}
        c472 = qclient.QueueClient("http://localhost:8080", "test-key", poll_interval=0.001)
        p472 = []

        class _Sess472:
            def post(self, url, json, **kw):
                p472.append(json["path"])
                return _Resp(200, {"request_id": f"c472-{len(p472)}", "status": "pending"})

            def get(self, url, **kw):
                is_target = path_kind == "trsrv" or "/tws/" in p472[-1]
                if "/status/" in url:
                    return _Resp(200, {"status": "completed"})
                return _Resp(472 if is_target else 200, body_472_rows if is_target else {"result": {"MNQ": []}})

        monkeypatch.setattr(c472, "_get_session", lambda _s=_Sess472(): _s)
        monkeypatch.setattr(qclient, "get_queue_client", lambda _c=c472: _c)
        target_472 = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17) if path_kind == "trsrv" else date(2025, 3, 21))
        with pytest.raises(RuntimeError) as e472:
            ibkr_helper._resolve_conid(asset=target_472, quote=None, exchange="CME")
        assert getattr(e472.value, "provider_details", {}).get("status_code") == 429

    # Fractional retry delays/balances (0.5s, 0.25 credits, 0.75s) never negate HTTP errors, while
    # zero-count time qualifiers and coordinated negated HTTP reason phrases pass valid prices.
    for frac_msg, frac_code in (
        ("HTTP 429 Too Many Requests: 0.5 seconds until retry", 429),
        ("HTTP 429 Too Many Requests: 0.25 credits remaining", 429),
        ("HTTP 503 Service Unavailable: 0.75 second retry delay", 503),
        ("HTTP 429: 0.5s until reset", 429),
        ("HTTP/1.1 408 Request Timeout: 0.5 seconds until retry", 408),
        ("HTTP/1.1 504 Gateway Timeout: 0.5 seconds until retry", 504),
        ("HTTP 429 errors: 0, new failure HTTP 401 Unauthorized", 401),
    ):
        assert qclient.extract_provider_http_code({"message": frac_msg}) == frac_code
        f_err = RuntimeError("asset does not exist")
        f_err.provider_details = {"error": "asset does not exist", "message": frac_msg}
        assert not health.classify_history_failure(f_err).persist_negative_cache

    for benign_q in (
        "HTTP 429 Too Many Requests errors: 0.",
        "HTTP 429 errors: 0 since last restart",
        "HTTP 429 errors: 0 in the past hour",
        "HTTP/1.1 503 Service Unavailable errors: 0 in the last 5 minutes",
        "No HTTP/1.1 429 or HTTP/1.1 503 Service Unavailable errors",
        "No HTTP/1.1 503 Service Unavailable or HTTP/1.1 429 Too Many Requests errors",
    ):
        _wire_poll(
            200,
            {"status": "completed", "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}, "message": benign_q},
            {"status": "completed"},
        )
        got_bq = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got_bq["response"][0][got_bq["header"]["format"].index("close")] == 120.5

    # Attempt/worker/timestamp zeros and comma decimals never negate HTTP outages; status-bearing
    # fields parse complete HTTP status lines while keeping 200 OK / lifecycle values clean.
    for r31_fields, r31_code in (
        ({"message": "HTTP 429 errors: 0 since last restart; attempt 0 HTTP 401 Unauthorized"}, 401),
        ({"message": "worker 0 HTTP 429 Too Many Requests: retry in 0.5 seconds"}, 429),
        ({"message": "2026-12-31 00:00:00.0 HTTP 503 Service Unavailable"}, 503),
        ({"message": "Retry-After: 0.0 HTTP 429 Too Many Requests"}, 429),
        ({"message": "HTTP 429 Too Many Requests: 0,5 seconds until retry"}, 429),
        ({"http_status": "503 Service Unavailable"}, 503),
        ({"status": "HTTP/1.1 503 Service Unavailable"}, 503),
        ({"provider_status_code": "429 Too Many Requests"}, 429),
        ({"status_code": "503 Service Unavailable"}, 503),
        ({"metadata": {"status": "503 Service Unavailable"}}, 503),
    ):
        assert qclient.extract_provider_http_code(r31_fields) == r31_code
        r31_err = RuntimeError("asset does not exist")
        r31_err.provider_details = {"error": "asset does not exist", **r31_fields}
        assert not health.classify_history_failure(r31_err).persist_negative_cache

    for r31_benign in (
        {"message": "No HTTP/1.1 429 errors or HTTP/1.1 503 Service Unavailable errors"},
        {"message": "HTTP 429 responses: 0 since last restart"},
        {"message": "HTTP 429 errors: 0 yesterday"},
        {"message": "HTTP 429 errors: 0 as of 14:35"},
        {"message": "No HTTP 401, HTTP 429 or HTTP 503 errors"},
        {"status": "200 OK"},
    ):
        _wire_poll(
            200,
            {"status": "completed", "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}, **r31_benign},
            {"status": "completed"},
        )
        got_r31 = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got_r31["response"][0][got_r31["header"]["format"].index("close")] == 120.5

    # Explicit currency mismatch in trsrv/futures is rejected for both target and sibling months,
    # while omitted currency remains accepted.
    for ccy_mode in ("wrong_currency", "sibling_currency", "missing_currency"):
        _reset_conid_state(f"ccy_{ccy_mode}")
        ccy_calls = []

        def _ccy_q(_mode=ccy_mode, **kw):
            ccy_calls.append(1)
            mar_row = {"symbol": "MNQ", "expirationDate": 20280317, "exchange": "CME", "currency": "USD", "secType": "FUT", "conid": 202}
            jun_row = {"symbol": "MNQ", "expirationDate": 20280616, "exchange": "CME", "currency": "USD", "secType": "FUT", "conid": 303}
            if len(ccy_calls) == 1:
                if _mode == "wrong_currency":
                    return {"MNQ": [{**mar_row, "currency": "EUR", "conid": 981}]}
                if _mode == "sibling_currency":
                    return {"MNQ": [mar_row, {**jun_row, "currency": "EUR", "conid": 981}]}
                if _mode == "missing_currency":
                    mar_row.pop("currency")
                    return {"MNQ": [mar_row, jun_row]}
            return {"MNQ": [mar_row, jun_row]}

        monkeypatch.setattr(ibkr_helper, "queue_request", _ccy_q)
        mar_asset = Asset("MNQ", asset_type="future", expiration=date(2028, 3, 17))
        jun_asset = Asset("MNQ", asset_type="future", expiration=date(2028, 6, 16))
        if ccy_mode == "wrong_currency":
            with pytest.raises(RuntimeError):
                ibkr_helper._resolve_conid(asset=mar_asset, quote=None, exchange="CME")
            assert ibkr_helper._resolve_conid(asset=mar_asset, quote=None, exchange="CME") == 202
        elif ccy_mode == "sibling_currency":
            assert ibkr_helper._resolve_conid(asset=mar_asset, quote=None, exchange="CME") == 202
            assert ibkr_helper._resolve_conid(asset=jun_asset, quote=None, exchange="CME") == 303
            assert len(ccy_calls) == 2
        else:
            assert ibkr_helper._resolve_conid(asset=mar_asset, quote=None, exchange="CME") == 202


def test_colon_zero_labels_full_status_lines_benign_lists_and_currency_isolation(monkeypatch, tmp_path):
    """Colon/equals field labels before zero and full RFC 4xx/5xx status lines still trigger
    outage retries, paired/comma/numeric-zero summaries stay benign, and explicit non-USD
    currencies stay isolated across cache hits and expired TWS contract lookups."""
    import json
    from types import SimpleNamespace

    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools import thetadata_helper as theta

    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")

    # 1. Colon/equals field labels before 0 and full RFC 4xx/5xx status lines MUST raise.
    for fields, expected_code in (
        ({"message": "attempt: 0 HTTP 503 Service Unavailable"}, 503),
        ({"message": "worker: 0 HTTP 429 Too Many Requests"}, 429),
        ({"message": "2026-12-31 08:30:0 HTTP 401 Unauthorized"}, 401),
        ({"message": "HTTP 429 errors: 0 since last restart; attempt: 0 HTTP 401 Unauthorized"}, 401),
        ({"message": "worker=0 HTTP 429 Too Many Requests"}, 429),
        ({"message": "Retry-After: 0 HTTP 503 Service Unavailable"}, 503),
        ({"message": "worker: 0.0 HTTP 503 Service Unavailable"}, 503),
        ({"message": "worker: 0,5 HTTP 503 Service Unavailable"}, 503),
        ({"message": "0 HTTP 503 Service Unavailable"}, 503),
        ({"message": "HTTP 429 responses: 0 and HTTP 503 Service Unavailable"}, 503),
        ({"http_status": "HTTP/2 503 Service Unavailable"}, 503),
        ({"http_status": "504 Gateway Time-out"}, 504),
        ({"http_status": "507 Insufficient Storage"}, 507),
        ({"provider_status": "407 Proxy Authentication Required"}, 407),
        ({"status_code": "431 Request Header Fields Too Large"}, 431),
        ({"provider_status_code": "505 HTTP Version Not Supported"}, 505),
        ({"http_status": "HTTP/1.1 505 HTTP Version Not Supported"}, 505),
        ({"status_code": "200 OK", "provider_status": "503 Service Unavailable"}, 503),
    ):
        assert qclient.extract_provider_http_code(fields) == expected_code
        err = RuntimeError("asset does not exist")
        err.provider_details = {"error": "asset does not exist", **fields}
        assert not health.classify_history_failure(err).persist_negative_cache

    # 2. Benign numeric-zero lists, comma-only negated lists, paired zero counts, and 472/200 controls.
    sample_ohlc = {"open": 120.0, "high": 121.0, "low": 119.5, "close": 120.5, "volume": 10}

    class _FakeResp:
        def __init__(self, code, payload):
            self.status_code = code
            self._payload = payload
            self.text = json.dumps(payload)
            self.headers = {"Content-Type": "application/json"}

        def json(self):
            return self._payload

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    def _wire_poll(payload):
        client = qclient.QueueClient(base_url="http://127.0.0.1:9", api_key="test", timeout=2)

        class _Sess:
            def post(self, url, **kw):
                return _FakeResp(200, {"request_id": "req-r32", "status": "pending"})

            def get(self, url, **kw):
                if "/status/" in url:
                    return _FakeResp(200, {"status": "completed"})
                return _FakeResp(200, payload)

        monkeypatch.setattr(client, "_get_session", lambda: _Sess())
        monkeypatch.setattr(qclient, "get_queue_client", lambda *a, **kw: client)
        monkeypatch.setattr(qclient, "is_queue_enabled", lambda: True)

    for benign_fields in (
        {"message": "0 HTTP 503 errors"},
        {"message": "reported 0 HTTP 503 errors"},
        {"message": "0 HTTP 429 errors or HTTP 503 errors"},
        {"message": "0 HTTP 401 errors, HTTP 429 errors or HTTP 503 errors"},
        {"message": "No HTTP 401, HTTP 429, HTTP 503 errors"},
        {"message": "HTTP 429 responses: 0 and HTTP 503 responses: 0"},
        {"status_code": "200 OK"},
        {"provider_status": "completed"},
        {"message": "429 rows returned, 503 rows available"},
    ):
        _wire_poll(
            {
                "status": "completed",
                "result": {
                    "header": {"format": list(sample_ohlc)},
                    "response": [list(sample_ohlc.values())],
                },
                **benign_fields,
            }
        )
        got = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got["response"][0][got["header"]["format"].index("close")] == 120.5

    # Explicit HTTP 472 No Data stays classified as non-outage no-data.
    assert qclient.extract_provider_http_code({"http_status": "472 No Data"}) == 472
    assert qclient.extract_response_error_envelope({"http_status": "472 No Data"}) is None

    # 3. Explicit currency isolation across warm/cold cache hits, sibling months, and expired TWS.
    cache_dir = tmp_path / "ccy_iso"
    cache_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: SimpleNamespace(enabled=False, ensure_local_file=lambda *a, **kw: False))
    health.reset_ibkr_history_health()
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
    ibkr_helper._RUNTIME_TRSRV_FUTURES_CACHE.clear()
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()

    mar_d = date(2028, 3, 17)
    jun_d = date(2028, 6, 16)
    exp_d = date(2024, 3, 15)
    calls = []

    def _provider(**kw):
        url = kw.get("url", "")
        if "/tws/" in url:
            calls.append(("tws", dict(kw.get("querystring") or {})))
            return {
                "contracts": [
                    {"symbol": "MNQ", "expiry": exp_d.strftime("%Y%m%d"), "exchange": "CME", "secType": "FUT", "currency": "USD", "conid": 444}
                ]
            }
        req_ccy = "USD" if len(calls) == 0 else "EUR"
        calls.append(("trsrv", req_ccy))
        off = 0 if req_ccy == "USD" else 700
        return {
            "MNQ": [
                {"symbol": "MNQ", "expirationDate": int(mar_d.strftime("%Y%m%d")), "exchange": "CME", "secType": "FUT", "currency": req_ccy, "conid": 202 + off},
                {"symbol": "MNQ", "expirationDate": int(jun_d.strftime("%Y%m%d")), "exchange": "CME", "secType": "FUT", "currency": req_ccy, "conid": 203 + off},
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", _provider)
    usd_q = Asset("USD", asset_type="forex")
    eur_q = Asset("EUR", asset_type="forex")
    mar_f = Asset("MNQ", asset_type="future", expiration=mar_d)
    jun_f = Asset("MNQ", asset_type="future", expiration=jun_d)
    exp_f = Asset("MNQ", asset_type="future", expiration=exp_d)

    assert ibkr_helper._resolve_conid(asset=mar_f, quote=usd_q, exchange="CME") == 202
    assert ibkr_helper._resolve_conid(asset=mar_f, quote=None, exchange="CME") == 202
    assert ibkr_helper._resolve_conid(asset=mar_f, quote=eur_q, exchange="CME") == 902
    assert ibkr_helper._resolve_conid(asset=jun_f, quote=eur_q, exchange="CME") == 903
    assert ibkr_helper._resolve_conid(asset=jun_f, quote=usd_q, exchange="CME") == 203
    # Cold reload preserves exact USD vs EUR separation (EUR never overwrites blank alias).
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    assert ibkr_helper._resolve_conid(asset=mar_f, quote=usd_q, exchange="CME") == 202
    assert ibkr_helper._resolve_conid(asset=mar_f, quote=eur_q, exchange="CME") == 902
    # Expired TWS lookup carries requested currency and rejects USD response for EUR request.
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        lambda **kw: (
            {"contracts": [{"symbol": "MNQ", "expiry": exp_d.strftime("%Y%m%d"), "exchange": "CME", "secType": "FUT", "currency": "USD", "conid": 444}]}
            if "/tws/" in kw.get("url", "")
            else {"MNQ": []}
        ),
    )
    ibkr_helper._RUNTIME_TRSRV_FUTURES_CACHE.clear()
    with pytest.raises(RuntimeError):
        ibkr_helper._resolve_conid(asset=exp_f, quote=eur_q, exchange="CME")
    conids_disk = json.loads((cache_dir / "ibkr" / "conids.json").read_text(encoding="utf-8"))
    assert 444 not in conids_disk.values()
    assert ibkr_helper._resolve_conid(asset=exp_f, quote=usd_q, exchange="CME") == 444


def test_data_get_bars_unpadded_cutoff_dst_midnight_and_multiday_anchor():
    """Completed candles honor the simulation clock on unpadded series, exclude unfinished
    DST fall-back/spring-forward daily bars, and anchor multi-day (2day) resamples to the full feed."""
    import numpy as np

    from lumibot.entities import Data

    et = "America/New_York"
    usd = Asset("USD", asset_type="forex")

    def _tape(idx):
        base = 100.0 + np.arange(len(idx)) * 0.125
        return pd.DataFrame(
            {"open": base, "high": base + 1.0, "low": base - 1.0, "close": base + 0.25, "volume": np.arange(len(idx)) + 1.0},
            index=idx,
        )

    # 1. Unpadded 1-minute series missing 09:59 still emits completed 09:30 30min bar at 10:00
    # while never exposing the 10:00 poison bar.
    ix = pd.date_range("2026-07-08 00:00", periods=900, freq="min", tz=et)
    raw_unpadded = _tape(ix.difference(ix[598:600]))
    raw_unpadded.loc[ix[600], ["high", "close"]] = [100000.0, 99999.0]
    d_mes = Data(Asset("MES", asset_type="cont_future", multiplier=5), raw_unpadded.copy(), timestep="minute", quote=usd)
    d_mes._native_timestep_quantity = 1
    d_mes._native_timestep_unit = "minute"
    d_mes.repair_times_and_fill(raw_unpadded.index)
    bars_30m = d_mes.get_bars(ix[600].to_pydatetime(), 3, timestep="30min")
    assert bars_30m is not None
    assert list(bars_30m.index) == [
        pd.Timestamp("2026-07-08 08:30:00", tz=et),
        pd.Timestamp("2026-07-08 09:00:00", tz=et),
        pd.Timestamp("2026-07-08 09:30:00", tz=et),
    ]
    assert bars_30m["high"].max() < 500.0

    # 2. DST fall-back (2026-11-01 11:41 ET) excludes unfinished current-day bar; multi-day 2D
    # anchors to the full feed and excludes unfinished May 13-15 bar on May 14.
    for day_str, target, expected_last_date in (
        ("2026-11-01", "1day", "2026-10-31"),
        ("2026-03-08", "1day", "2026-03-07"),
        ("2026-05-14", "2day", "2026-05-12"),
    ):
        t = pd.Timestamp(day_str, tz=et)
        full_ix = pd.date_range(t - pd.DateOffset(days=8), t + pd.DateOffset(days=1), freq="min")
        raw_btc = _tape(full_ix)
        d_btc = Data(Asset("BTC", asset_type="crypto"), raw_btc.copy(), timestep="minute", quote=usd)
        d_btc._native_timestep_quantity = 1
        d_btc._native_timestep_unit = "minute"
        d_btc.repair_times_and_fill(raw_btc.index)
        now = t + pd.Timedelta(minutes=761)
        got_bars = d_btc.get_bars(now.to_pydatetime(), 3, timestep=target)
        assert got_bars is not None
        assert len(got_bars) == 3
        assert str(got_bars.index[-1].date()) == expected_last_date


def test_r33_daily_utc_straddle_timeshift_dst_grid_currency_metadata_upgrade_and_queue(monkeypatch, tmp_path):
    """Permanent coverage for UTC daily multi-day causal exclusion, offset-bar straddle
    immutability, wall-clock timedelta timeshifts, DST-invariant intraday grid anchoring,
    currency propagation through rolls/metadata, contaminated registry upgrade quarantine,
    and punctuated RFC status lines + benign partner summaries."""
    import json
    from datetime import timedelta
    from types import SimpleNamespace

    import numpy as np

    from lumibot.entities import Data
    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools import thetadata_helper as theta

    et = "America/New_York"
    usd = Asset("USD", asset_type="forex")
    eur = Asset("EUR", asset_type="forex")

    def _tape(idx):
        base = 100.0 + np.arange(len(idx)) * 0.125
        return pd.DataFrame(
            {"open": base, "high": base + 1.0, "low": base - 1.0, "close": base + 0.25, "volume": np.ones(len(idx))},
            index=idx,
        )

    # 1. UTC daily multi-day (2day/3day) never leaks unclosed UTC daily high.
    for qty in (2, 3):
        ix_utc = pd.date_range("2026-04-01", periods=30, freq="D", tz="UTC")
        now_et = (ix_utc[11] + pd.Timedelta(hours=12)).tz_convert(et)
        seen_vals = []
        for sentinel in (999.0, 777.0):
            raw_u = _tape(ix_utc)
            raw_u.loc[ix_utc[11], "high"] = sentinel
            d_u = Data(Asset("BTC", asset_type="crypto"), raw_u, timestep="day", quote=usd)
            d_u.repair_times_and_fill(d_u.df.index)
            bars_u = d_u.get_bars(now_et.to_pydatetime(), 2, timestep=f"{qty}day")
            assert bars_u is not None and not bars_u.empty
            seen_vals.append((str(bars_u.index[-1]), float(bars_u["high"].iloc[-1])))
        assert seen_vals[0] == seen_vals[1] and seen_vals[0][1] < 777.0

    # 2. Half-hour-stamped hourly bars straddling noon never mutate an already-returned 4h bar.
    ix_h = pd.date_range("2026-07-08 00:00", periods=1080, freq="min", tz=et)
    raw_h = _tape(ix_h[30::60])
    raw_h.loc[ix_h[690], "high"] = 999.0
    d_h = Data(Asset("SPY"), raw_h.copy(), timestep="hour", quote=usd)
    d_h._native_timestep_quantity = 1
    d_h._native_timestep_unit = "hour"
    d_h.repair_times_and_fill(raw_h.index)
    b_noon = d_h.get_bars(ix_h[720].to_pydatetime(), 3, timestep="4hour")
    b_after = d_h.get_bars((ix_h[720] + pd.Timedelta(minutes=31)).to_pydatetime(), 3, timestep="4hour")
    shared_idx = b_noon.index.intersection(b_after.index)
    assert len(shared_idx) > 0
    assert np.array_equal(b_noon.loc[shared_idx, ["open", "high", "low", "close", "volume"]].values, b_after.loc[shared_idx, ["open", "high", "low", "close", "volume"]].values)

    # 3. Wall-clock timedelta timeshift matches direct clock across stride=5 and gapped minute series.
    ix_m = pd.date_range("2026-07-08", periods=900, freq="min", tz=et)
    for stride, gap in ((5, 0), (1, 3)):
        raw_s = _tape(ix_m[::stride].difference(ix_m[600 : 600 + gap]))
        raw_s.loc[ix_m[600 - stride], "high"] = 5678.0
        raw_s.loc[ix_m[605], "high"] = 9876.0
        d_s = Data(Asset("MES", asset_type="cont_future", multiplier=5), raw_s.copy(), timestep="minute", quote=usd)
        d_s._native_timestep_quantity = stride
        d_s._native_timestep_unit = "minute"
        d_s.repair_times_and_fill(raw_s.index)
        direct_s = d_s.get_bars(ix_m[600].to_pydatetime(), 2, timestep="30min")
        shifted_s = d_s.get_bars(ix_m[605].to_pydatetime(), 2, timestep="30min", timeshift=timedelta(minutes=5))
        assert direct_s is not None and shifted_s is not None
        assert list(direct_s.index) == list(shifted_s.index)
        assert float(shifted_s["high"].iloc[-1]) == 5678.0

    # 4. DST-invariant intraday grid anchor: short vs long lookback agree across spring/fall DST.
    for clock_str in ("2026-03-09 12:04", "2026-11-02 12:04"):
        t_dst = pd.Timestamp(clock_str, tz=et)
        ix_dst = pd.date_range(t_dst.normalize() - pd.DateOffset(days=15), t_dst + pd.Timedelta(days=1), freq="5min")
        d_dst = Data(Asset("BTC", asset_type="crypto"), _tape(ix_dst), timestep="minute", quote=usd)
        d_dst._native_timestep_quantity = 5
        d_dst._native_timestep_unit = "minute"
        d_dst.repair_times_and_fill(ix_dst)
        for target_tf in ("4hour", "6hour", "45min"):
            b_long = d_dst.get_bars(t_dst.to_pydatetime(), 15, timestep=target_tf)
            b_short = d_dst.get_bars(t_dst.to_pydatetime(), 1, timestep=target_tf)
            assert b_long is not None and b_short is not None
            assert b_short.index[-1] == b_long.index[-1]
            assert float(b_short["high"].iloc[-1]) == float(b_long["high"].iloc[-1])

    # 5. Currency propagation through roll selection + metadata AND contaminated registry quarantine.
    cache_dir = tmp_path / "ccy_meta_upgrade"
    (cache_dir / "ibkr").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: SimpleNamespace(enabled=False, ensure_local_file=lambda *a, **kw: False))
    monkeypatch.setattr(ibkr_helper, "_CONTRACT_INFO_MEMO", {})
    health.reset_ibkr_history_health()
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
    ibkr_helper._RUNTIME_TRSRV_FUTURES_CACHE.clear()
    ibkr_helper._RUNTIME_UNRESOLVED_ROLL_SEGMENTS.clear()
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()

    # Seed a contaminated v4.6.152/v4.6.153-style registry where EUR aliases USD conid 444.
    (cache_dir / "ibkr" / "conids.json").write_text(
        json.dumps(
            {
                "future|MNQ||CME|20250321": 444,
                "future|MNQ|USD|CME|20250321": 444,
                "future|MNQ|EUR|CME|20250321": 444,
            }
        ),
        encoding="utf-8",
    )
    start_ny = pd.Timestamp("2025-02-03 09:30", tz=et)
    end_ny = pd.Timestamp("2025-02-03 15:30", tz=et)

    def _meta_provider(**kw):
        url = kw["url"]
        qs = kw.get("querystring") or {}
        if "/trsrv/" in url:
            return {"MNQ": []}
        if "/tws/" in url:
            c = qs["currency"]
            return {"contracts": [{"symbol": "MNQ", "expiry": "20250321", "exchange": "CME", "secType": "FUT", "currency": c, "conid": 444 if c == "USD" else 944}]}
        if url.endswith("/info"):
            cid = int(url.split("/")[-2])
            return {"multiplier": 2, "minTick": 0.25, "currency": "USD"} if cid == 444 else {"multiplier": 10, "minTick": 0.05, "currency": "EUR"}
        cid = int(qs["conid"])
        px = 115.0 if cid == 444 else 125.0
        return {"data": [{"t": int(ts.value // 1_000_000), "o": px, "h": px + 1.0, "l": px - 1.0, "c": px, "v": 10} for ts in pd.date_range(start_ny, end_ny, freq="h")], "volumeFactor": 1}

    monkeypatch.setattr(ibkr_helper, "queue_request", _meta_provider)
    cont_eur = Asset("MNQ", asset_type="cont_future")
    df_eur = ibkr_helper.get_price_data(
        asset=cont_eur,
        quote=eur,
        timestep="hour",
        exchange="CME",
        source="Trades",
        include_after_hours=True,
        start_dt=start_ny.to_pydatetime(),
        end_dt=end_ny.to_pydatetime(),
    )
    assert len(df_eur) > 0 and (df_eur["close"] == 125.0).all()
    assert cont_eur.multiplier == 10 and getattr(cont_eur, "min_tick", None) == 0.05
    assert df_eur.attrs.get("ibkr_contract_multiplier") == 10
    assert df_eur.attrs.get("ibkr_contract_min_tick") == 0.05
    # USD control still resolves 444 cleanly from preserved legacy entries.
    assert ibkr_helper._resolve_conid(asset=Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21)), quote=usd, exchange="CME") == 444

    # 6. Punctuated RFC status lines raise; repeated zero-counts, shared counts/negations, and request counts stay benign.
    for fields, code in (
        ({"provider_status_code": "HTTP/1.1 503 Service Unavailable: Maintenance"}, 503),
        ({"provider_status_code": "HTTP/1.1 503 Service Unavailable - retry in 30 seconds"}, 503),
        ({"http_status": "503 Service Unavailable (maintenance)"}, 503),
        ({"provider_status": "HTTP/2 429 Too Many Requests (retry in 1s)"}, 429),
        ({"http_status": "416 Range Not Satisfiable"}, 416),
        ({"status_code": "431 Request Header Fields Too Large"}, 431),
        ({"message": "HTTP 429 responses: 0 and HTTP 503 responses: 1"}, 503),
        ({"message": "0 HTTP 429 errors, 2 HTTP 503 errors"}, 503),
        ({"message": "No HTTP 429 errors, HTTP 503 errors: 2"}, 503),
    ):
        assert qclient.extract_provider_http_code(fields) == code
        err = RuntimeError("asset does not exist")
        err.provider_details = {"error": "asset does not exist", **fields}
        assert not health.classify_history_failure(err).persist_negative_cache

    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    sample_ohlc = {"open": 120.0, "high": 121.0, "low": 119.5, "close": 120.5, "volume": 10}

    class _RespR33:
        def __init__(self, code, payload):
            self.status_code = code
            self._payload = payload
            self.text = json.dumps(payload)
            self.headers = {"Content-Type": "application/json"}

        def json(self):
            return self._payload

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    for benign_fields in (
        {"message": "0 HTTP 429 errors and 0 HTTP 503 errors"},
        {"message": "0 HTTP 429 responses and 0 HTTP 503 responses in the last hour"},
        {"message": "HTTP 429 and HTTP 503 errors: 0"},
        {"message": "No HTTP 429 errors and HTTP 503 errors"},
        {"provider_status": "429 requests remaining"},
        {"provider_status": "503 requests processed"},
        {"provider_status": "503 of 600 records"},
    ):
        client = qclient.QueueClient(base_url="http://127.0.0.1:9", api_key="test", timeout=2)
        payload = {
            "status": "completed",
            "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]},
            **benign_fields,
        }

        class _SessR33:
            def post(self, url, **kw):
                return _RespR33(200, {"request_id": "req-r33", "status": "pending"})

            def get(self, url, _p=payload, **kw):
                return _RespR33(200, {"status": "completed"} if "/status/" in url else _p)

        monkeypatch.setattr(client, "_get_session", lambda _s=_SessR33(): _s)
        monkeypatch.setattr(qclient, "get_queue_client", lambda *a, _c=client, **kw: _c)
        monkeypatch.setattr(qclient, "is_queue_enabled", lambda: True)
        got = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got["response"][0][got["header"]["format"].index("close")] == 120.5


def test_causal_bar_duration_currency_scoped_metadata_non_usd_cache_and_status_parsing(monkeypatch, tmp_path):
    """Causal bar duration, offset-grid stability, quote/venue metadata isolation, non-USD cache versioning, and strict status parsing."""
    import json
    from datetime import date

    import pytz

    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
    from lumibot.entities import Data, Order
    from lumibot.strategies import Strategy
    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as health
    from lumibot.tools import thetadata_helper as theta

    et = pytz.timezone("America/New_York")
    usd = Asset("USD", asset_type="forex")
    eur = Asset("EUR", asset_type="forex")

    def _tape(idx):
        n = len(idx)
        vals = [100.0 + 0.1 * i for i in range(n)]
        return pd.DataFrame(
            {"open": vals, "high": [v + 1.0 for v in vals], "low": [v - 1.0 for v in vals], "close": vals, "volume": [1.0] * n},
            index=idx,
        )

    class _ProbeStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    # 1. Appending a different-cadence suffix strictly after 12:07 must not alter 1m or 30m reads at 12:00.
    noon = pd.Timestamp("2026-07-08 12:00", tz=et)
    for pad in (True, False):
        for stride, offset in ((1, 0), (5, 2)):
            common = pd.date_range(noon - pd.Timedelta(minutes=180 - offset), noon - pd.Timedelta(minutes=1), freq=f"{stride}min")
            common = common.append(pd.DatetimeIndex([noon + pd.Timedelta(minutes=7)]))
            for tf in ("minute", "30min"):
                outputs = []
                for step in (1, 5):
                    ix = common.append(pd.date_range(noon + pd.Timedelta(minutes=7 + step), noon + pd.Timedelta(hours=12), freq=f"{step}min"))
                    raw = _tape(ix)
                    raw.loc[common[-2], "high"] = 999.0
                    btc = Asset("BTC", asset_type="crypto")
                    d = Data(btc, raw.copy(), timestep="minute", quote=usd)
                    if pad:
                        ds = PandasDataBacktesting(
                            datetime_start=ix[0].to_pydatetime(),
                            datetime_end=(noon + pd.Timedelta(hours=12)).to_pydatetime(),
                            pandas_data=[d],
                            show_progress_bar=False,
                            log_backtest_progress_to_file=False,
                        )
                        ds.load_data()
                    else:
                        d.repair_times_and_fill(ix)
                        ds = PandasDataBacktesting(
                            datetime_start=ix[0].to_pydatetime(),
                            datetime_end=(noon + pd.Timedelta(hours=1)).to_pydatetime(),
                            pandas_data=[d],
                            show_progress_bar=False,
                            log_backtest_progress_to_file=False,
                        )
                        ds._data_store = {(btc, usd): d}
                    broker = BacktestingBroker(data_source=ds)
                    st = _ProbeStrat(broker=broker)
                    st.initialize()
                    st.set_market("24/7")
                    broker._update_datetime(noon.to_pydatetime())
                    z = st.get_historical_prices(btc, 2, timestep=tf, quote=usd).df
                    outputs.append((str(z.index[-1]), float(z["high"].iloc[-1]), float(z["volume"].iloc[-1])))
                assert outputs[0] == outputs[1], (pad, stride, tf, outputs)

    # 2. Offset inferred multi-minute grids match identically between truncated and prefetched feeds.
    ix_grid = pd.date_range(noon.normalize(), noon + pd.Timedelta(hours=2), freq="min")
    for stride, offset, tf in ((5, 2, "30min"), (15, 5, "1hour"), (5, 0, "30min")):
        frame = _tape(ix_grid[offset::stride])
        if offset:
            frame.loc[noon - pd.Timedelta(minutes=stride - offset), "high"] = 999.0
        for pad in (True, False):
            def _run_grid(truncate, when):
                raw = frame[frame.index + pd.Timedelta(minutes=stride) <= noon] if truncate else frame
                d = Data(Asset("BTC", asset_type="crypto"), raw.copy(), timestep="minute", quote=usd)
                d.repair_times_and_fill(
                    ix_grid[(ix_grid >= raw.index[0]) & (ix_grid <= (noon if truncate else ix_grid[-1]))] if pad else raw.index
                )
                z = d.get_bars(when.to_pydatetime(), 3, timestep=tf)
                return (str(z.index[-1]), float(z["high"].iloc[-1]), float(z["volume"].iloc[-1]))

            prefix_res = _run_grid(True, noon)
            full_res = _run_grid(False, noon)
            later_res = _run_grid(False, noon + pd.Timedelta(minutes=offset))
            assert prefix_res == full_res, (stride, offset, pad, prefix_res, full_res)
            if offset:
                assert full_res[1] < 999.0 and later_res[1] == 999.0 and full_res[0] != later_res[0]

    # 3. Warm IBKR futures backtest isolates USD vs EUR contract terms across warm reads and order resolution.
    cache_dir = tmp_path / "ccy_scope"
    (cache_dir / "ibkr").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", True)
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: None)
    monkeypatch.setattr(ibkr_helper, "_CONTRACT_INFO_MEMO", {})
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
    ibkr_helper._RUNTIME_TRSRV_FUTURES_CACHE.clear()
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()

    terms = {"USD": (444, 2, 0.25, 115.0), "EUR": (944, 10, 0.05, 125.0)}
    start_dt = pd.Timestamp("2025-02-03 09:30", tz=et).to_pydatetime()
    end_dt = pd.Timestamp("2025-02-03 15:30", tz=et).to_pydatetime()
    history_calls = []

    def _dual_ccy_provider(**kw):
        url = kw["url"]
        qs = kw.get("querystring") or {}
        if "/trsrv/" in url:
            return {"MNQ": []}
        if "/tws/" in url:
            c = qs["currency"]
            return {"contracts": [{"symbol": "MNQ", "expiry": "20250321", "exchange": "CME", "secType": "FUT", "currency": c, "conid": terms[c][0]}]}
        if url.endswith("/info"):
            cid = int(url.split("/")[-2])
            c = "USD" if cid == 444 else "EUR"
            return {"multiplier": terms[c][1], "minTick": terms[c][2], "currency": c}
        cid = int(qs["conid"])
        history_calls.append(cid)
        p = 115.0 if cid == 444 else 125.0
        bar_idx = pd.date_range(pd.Timestamp("2025-02-02 18:00", tz=et), pd.Timestamp("2025-02-03 15:30", tz=et), freq="min")
        return {"data": [{"t": int(ts.value // 1_000_000), "o": p, "h": p + 1.0, "l": p - 1.0, "c": p, "v": 20} for ts in bar_idx], "volumeFactor": 1}

    monkeypatch.setattr(ibkr_helper, "queue_request", _dual_ccy_provider)
    for kind in ("future", "cont_future"):
        def _mk_asset(k=kind):
            return Asset("MNQ", asset_type=k, **({"expiration": date(2025, 3, 21)} if k == "future" else {}))

        ds = InteractiveBrokersRESTBacktesting(
            datetime_start=start_dt,
            datetime_end=end_dt,
            pandas_data={},
            show_progress_bar=False,
            exchange="CME",
            history_source="Trades",
        )
        broker = BacktestingBroker(data_source=ds)
        st = _ProbeStrat(broker=broker)
        st.initialize()
        st.set_market("24/7")
        broker._update_datetime(pd.Timestamp("2025-02-03 12:30", tz=et).to_pydatetime())
        for c in ("USD", "EUR", "USD", "EUR"):
            a = _mk_asset()
            q = Asset(c, asset_type="forex")
            h = st.get_historical_prices(a, 3, timestep="minute", quote=q, exchange="CME")
            assert float(h.df["close"].iloc[-1]) == terms[c][3]
            assert (a.multiplier, getattr(a, "min_tick", None)) == terms[c][1:3]
            ord_obj = Order(strategy=st.name, asset=_mk_asset(), quote=q, quantity=1, side="buy", order_type="market")
            resolved = ds.resolve_order_asset(ord_obj, [])
            assert (resolved.multiplier, getattr(resolved, "min_tick", None)) == terms[c][1:3]

    # 4. Non-USD futures Parquet cache is versioned (_CCY_V2) while USD caches remain reusable on upgrade.
    upg_dir = tmp_path / "upg_cache"
    (upg_dir / "ibkr").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(upg_dir))
    monkeypatch.setattr(ibkr_helper, "_CONTRACT_INFO_MEMO", {})
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
    fut_dated = Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21))
    eur_v2_path = ibkr_helper._cache_file_for(
        asset=fut_dated, quote=eur, timestep="hour", exchange="CME", source="TRADES", include_after_hours=True
    )
    usd_path = ibkr_helper._cache_file_for(
        asset=fut_dated, quote=usd, timestep="hour", exchange="CME", source="TRADES", include_after_hours=True
    )
    assert "_CCY_V2" in eur_v2_path.name
    assert "_CCY_V2" not in usd_path.name
    assert ibkr_helper._legacy_cache_file(eur_v2_path, "hour") is None
    # Seed legacy unversioned EUR Parquet (simulating v4.6.152/v4.6.153 writing USD close 115 into EUR file)
    # and a valid USD Parquet (close 115). Upgrade must ignore the legacy EUR file and reuse the USD file.
    legacy_eur_path = eur_v2_path.with_name(eur_v2_path.name.replace("_CCY_V2", ""))
    hr_idx = pd.date_range(pd.Timestamp("2025-02-03 09:30", tz=et), pd.Timestamp("2025-02-03 15:30", tz=et), freq="h")
    usd_seed_df = pd.DataFrame({"open": 115.0, "high": 116.0, "low": 114.0, "close": 115.0, "volume": 20.0}, index=hr_idx.tz_convert("UTC"))
    legacy_eur_path.parent.mkdir(parents=True, exist_ok=True)
    usd_seed_df.to_parquet(legacy_eur_path)
    usd_seed_df.to_parquet(usd_path)
    history_calls.clear()
    eur_df = ibkr_helper.get_price_data(
        asset=Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21)),
        quote=eur,
        timestep="hour",
        exchange="CME",
        source="Trades",
        include_after_hours=True,
        start_dt=start_dt,
        end_dt=end_dt,
    )
    assert (eur_df["close"] == 125.0).all() and 944 in history_calls
    history_calls.clear()
    usd_df = ibkr_helper.get_price_data(
        asset=Asset("MNQ", asset_type="future", expiration=date(2025, 3, 21)),
        quote=usd,
        timestep="hour",
        exchange="CME",
        source="Trades",
        include_after_hours=True,
        start_dt=start_dt,
        end_dt=end_dt,
    )
    assert (usd_df["close"] == 115.0).all() and history_calls == []

    # 5. Multiline/punctuated outages raise (including over HTTP 472), descriptive telemetry stays benign,
    # and mixed count with affirmative HTTP 429 reason preserves exact status_code 429.
    for fields, expected_code in (
        ({"provider_status_code": "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 30"}, 503),
        ({"http_status": "HTTP/2 429 Too Many Requests\nretry-after: 5"}, 429),
        ({"http_status": "503: Service Unavailable"}, 503),
        ({"provider_status": "503 - Service Unavailable"}, 503),
        ({"provider_status_code": "503 Service Unavailable, retry in 30 seconds"}, 503),
        ({"provider_status": "503 Service Unavailable. Retry in 30 seconds."}, 503),
        ({"http_status_code": "502 Bad Gateway."}, 502),
        ({"message": "503: Service Unavailable"}, 503),
        ({"message": "HTTP 429 Too Many Requests and HTTP 503 errors: 0"}, 429),
    ):
        assert qclient.extract_provider_http_code(fields) == expected_code, fields
        env = qclient.extract_response_error_envelope({"status": "failed", "status_code": 472, **fields}, ignore_plain_lifecycle_status=True)
        assert env is not None and env.get("status_code") == expected_code, (fields, env)
        err = RuntimeError("asset does not exist")
        err.provider_details = {"error": "asset does not exist", **fields}
        assert not health.classify_history_failure(err).persist_negative_cache, fields

    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    sample_ohlc = {"open": 95.0, "high": 96.0, "low": 94.5, "close": 95.5, "volume": 10}

    class _RespR34:
        def __init__(self, code, payload):
            self.status_code = code
            self._payload = payload
            self.text = json.dumps(payload)
            self.headers = {"Content-Type": "application/json"}

        def json(self):
            return self._payload

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    def _theta_472_call(poll_extra, body_extra):
        client = qclient.QueueClient(base_url="http://127.0.0.1:9", api_key="test", timeout=2)
        poll_body = {"status": "failed", **poll_extra}
        res_body = {"status": "failed", "error": "no data", "result": {"status": "failed", "error": "no data"}, **body_extra}

        class _Sess472:
            def post(self, url, **kw):
                return _RespR34(200, {"request_id": "req-472", "status": "pending"})

            def get(self, url, **kw):
                return _RespR34(200, poll_body) if "/status/" in url else _RespR34(472, res_body)

        monkeypatch.setattr(client, "_get_session", lambda: _Sess472())
        monkeypatch.setattr(qclient, "get_queue_client", lambda *a, **kw: client)
        monkeypatch.setattr(qclient, "is_queue_enabled", lambda: True)
        return theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )

    for pure_472 in (472, "472 No Data", "HTTP/1.1 472 No Data"):
        assert qclient.extract_response_error_envelope({"http_status": pure_472}) is None
        assert _theta_472_call({}, {"http_status": pure_472}) is None
        assert _theta_472_call({"http_status": pure_472}, {}) is None

    for mixed_val, want_code in (
        ("HTTP/1.1 503 Service Unavailable\r\nRetry-After: 30", 503),
        ("HTTP/2 429 Too Many Requests\nretry-after: 5", 429),
        ("503: Service Unavailable", 503),
        ("503 Service Unavailable, retry in 30 seconds", 503),
        ("502 Bad Gateway.", 502),
    ):
        with pytest.raises(RuntimeError) as exc_472:
            _theta_472_call({"provider_status": mixed_val}, {})
        assert getattr(exc_472.value, "provider_details", {}).get("status_code") == want_code
        with pytest.raises(RuntimeError) as exc_472_body:
            _theta_472_call({}, {"provider_status": mixed_val})
        assert getattr(exc_472_body.value, "provider_details", {}).get("status_code") == want_code

    for benign_fields in (
        {"provider_status": "429 API calls remaining"},
        {"provider_status": "503 API requests remaining"},
        {"provider_status": "503 historical bars returned"},
        {"provider_status": "503 successful requests"},
        {"provider_status": "HTTP 429 errors: 0 and HTTP 503 errors: 0"},
        {"message": "HTTP 429 errors: none. HTTP 503 errors: none."},
        {"message": "HTTP 429, HTTP 502 and HTTP 503 errors: 0"},
        {"message": "0 HTTP 429 errors, 0 HTTP 502 errors, and 0 HTTP 503 errors"},
        {"message": "No HTTP 429, HTTP 502 or HTTP 503 errors"},
    ):
        assert qclient.extract_response_error_envelope({"status": "completed", **benign_fields}) is None, benign_fields
        client = qclient.QueueClient(base_url="http://127.0.0.1:9", api_key="test", timeout=2)
        payload = {
            "status": "completed",
            "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]},
            **benign_fields,
        }

        class _SessR34:
            def post(self, url, **kw):
                return _RespR34(200, {"request_id": "req-r34", "status": "pending"})

            def get(self, url, _p=payload, **kw):
                return _RespR34(200, {"status": "completed"} if "/status/" in url else _p)

        monkeypatch.setattr(client, "_get_session", lambda _s=_SessR34(): _s)
        monkeypatch.setattr(qclient, "get_queue_client", lambda *a, _c=client, **kw: _c)
        monkeypatch.setattr(qclient, "is_queue_enabled", lambda: True)
        got = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got["response"][0][got["header"]["format"].index("close")] == 95.5


def test_causal_bar_invariance_per_expiry_venue_isolation_and_complete_outage_parsing(tmp_path, monkeypatch):
    """Verify:
    1. Intraday bar closure, prices, and history are strictly causal (changing or dropping
       future timestamps never alters historical visibility or inferred bar duration).
    2. Distinct dated futures expiries on the same (root, currency, venue) preserve separate
       multipliers and min_ticks across warm reads, order submission, and fills, while root
       fallback is retained only when unambiguous.
    3. Explicit order venues and quote currencies survive execution, mark-to-market valuation,
       ledger/position accounting, close-order cancellation, and closing-order generation.
    4. Multi-line proxy chains, same-line compound statuses, bare numeric/parenthesized/trailing
       outage descriptions override HTTP 472 and block partial/negative/registry persistence.
    5. Unambiguous zero-count and negated error summaries preserve valid partner responses while
       real outages elsewhere in the same payload still raise with exact status precedence.
    """
    import json
    from datetime import date

    import pandas as pd
    from zoneinfo import ZoneInfo

    import lumibot.tools.data_downloader_queue_client as qclient
    import lumibot.tools.ibkr_helper as ibkr_helper
    import lumibot.tools.ibkr_history_health as health
    import lumibot.tools.thetadata_helper as theta
    from lumibot.backtesting import BacktestingBroker, InteractiveBrokersRESTBacktesting, PandasDataBacktesting
    from lumibot.entities import Asset, Data
    from lumibot.strategies.strategy import Strategy

    et = ZoneInfo("America/New_York")

    class _CausalStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    # 1a. First-bar causality: shifting a strictly future second print (09:35 vs 09:46) must not
    # alter prices or historical bars returned at 09:32 across direct, padded, and strategy reads.
    t0 = pd.Timestamp("2026-07-08 09:30", tz=et)
    now_dt = pd.Timestamp("2026-07-08 09:32", tz=et).to_pydatetime()
    btc = Asset("BTC", asset_type="crypto")
    usd = Asset("USD", asset_type="forex")
    eur = Asset("EUR", asset_type="forex")

    for declared in (False, True):
        for padded in (False, True):
            snapshots = []
            for future_min in (5, 16):
                idx = pd.DatetimeIndex([t0, t0 + pd.Timedelta(minutes=future_min)])
                frame = pd.DataFrame(
                    {"open": [100.0, 200.0], "high": [999.0, 205.0], "low": [90.0, 195.0], "close": [177.0, 201.0], "volume": [10.0, 10.0]},
                    index=idx,
                )
                if padded:
                    frame["bar_timestamp"] = idx
                    frame["bar_is_observed"] = True
                data = Data(asset=btc, df=frame, quote=usd, timestep="minute")
                if declared:
                    data._native_bar_quantity = 5
                    data._native_bar_unit = "minute"
                if padded:
                    data._has_calendar_padding = True
                direct_price = data.get_last_price(now_dt)
                direct_hist = data.get_bars(now_dt, length=5, timestep="minute")
                ds = PandasDataBacktesting(
                    pandas_data={(btc, usd): data},
                    datetime_start=t0.to_pydatetime(),
                    datetime_end=(t0 + pd.Timedelta(minutes=30)).to_pydatetime(),
                    show_progress_bar=False,
                )
                broker = BacktestingBroker(data_source=ds)
                st = _CausalStrat(broker=broker)
                st.initialize()
                st.set_market("24/7")
                broker._update_datetime(now_dt)
                strat_price = st.get_last_price(btc, quote=usd)
                strat_bars = st.get_historical_prices(btc, 5, timestep="minute", quote=usd)
                strat_rows = [] if strat_bars is None or strat_bars.df.empty else strat_bars.df["close"].tolist()
                direct_rows = [] if direct_hist is None or direct_hist.empty else direct_hist["close"].tolist()
                snapshots.append((direct_price, direct_rows, strat_price, strat_rows))
            assert snapshots[0] == snapshots[1], (declared, padded, snapshots)

    # 1b. Cadence causality: removing a strictly future print on 5/7/11/15-minute feeds must not
    # change prices or bars returned at an earlier decision time (zero reliance on full df.index.freq).
    for stride in (5, 7, 11, 15):
        ix = pd.date_range("2026-07-08 09:30", periods=14, freq=f"{stride}min", tz=et)
        decision_dt = (ix[1] + pd.Timedelta(minutes=2)).to_pydatetime()
        full_df = pd.DataFrame(
            {
                "open": [100.0 + i for i in range(len(ix))],
                "high": [999.0 if i == 1 else 101.0 + i for i in range(len(ix))],
                "low": [95.0 + i for i in range(len(ix))],
                "close": [100.5 + i for i in range(len(ix))],
                "volume": [10.0] * len(ix),
            },
            index=ix,
        )
        dropped_df = full_df.drop(index=ix[12])
        res = []
        for frame in (full_df, dropped_df):
            d = Data(asset=btc, df=frame.copy(), quote=usd, timestep="minute")
            lp = d.get_last_price(decision_dt)
            bh = d.get_bars(decision_dt, length=5, timestep="minute")
            res.append((lp, [] if bh is None or bh.empty else bh["high"].tolist()))
        assert res[0] == res[1], (stride, res)

    # 2. Per-expiry metadata isolation + explicit venue preservation + cross-currency/cross-venue
    # ledger, position, valuation, and exit-order isolation.
    cache_dir = tmp_path / "r35_ibkr_cache"
    (cache_dir / "ibkr").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", True)
    monkeypatch.setattr(ibkr_helper, "_CONTRACT_INFO_MEMO", {})
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
    ibkr_helper._RUNTIME_TRSRV_FUTURES_CACHE.clear()
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()
    health.reset_ibkr_history_health()

    mar_exp = date(2025, 3, 21)
    jun_exp = date(2025, 6, 20)
    # (expiry_ymd, currency, exchange) -> (conid, multiplier, min_tick, price)
    spec_map = {
        ("20250321", "USD", "CME"): (501, 2, 0.25, 115.0),
        ("20250620", "USD", "CME"): (502, 10, 0.05, 130.0),
        ("20250321", "EUR", "CME"): (503, 10, 0.05, 125.0),
        ("20250321", "USD", "EUREX"): (504, 10, 0.05, 125.0),
    }
    conid_to_spec = {v[0]: v for v in spec_map.values()}
    start_dt = pd.Timestamp("2025-02-03 09:30", tz=et).to_pydatetime()
    end_dt = pd.Timestamp("2025-02-03 15:30", tz=et).to_pydatetime()
    bar_idx = pd.date_range(pd.Timestamp("2025-02-02 18:00", tz=et), pd.Timestamp("2025-02-03 15:30", tz=et), freq="min")

    def _multi_contract_provider(**kw):
        url = kw["url"]
        qs = kw.get("querystring") or {}
        if "/trsrv/" in url:
            return {"MNQ": []}
        if "/tws/" in url:
            exch = str(qs.get("exchange") or "CME").upper()
            ccy = str(qs.get("currency") or "USD").upper()
            exp_req = str(qs.get("expiry") or qs.get("lastTradeDateOrContractMonth") or "")
            rows = []
            for (exp_s, c_s, e_s), (cid, _m, _t, _p) in spec_map.items():
                if c_s == ccy and e_s == exch and (not exp_req or exp_s.startswith(exp_req)):
                    rows.append({"symbol": "MNQ", "expiry": exp_s, "exchange": e_s, "secType": "FUT", "currency": c_s, "conid": cid})
            return {"contracts": rows}
        if url.endswith("/info"):
            cid = int(url.split("/")[-2])
            _, m, t, _ = conid_to_spec[cid]
            ccy_info = next(k[1] for k, v in spec_map.items() if v[0] == cid)
            return {"multiplier": m, "minTick": t, "currency": ccy_info}
        cid = int(qs["conid"])
        p = conid_to_spec[cid][3]
        return {"data": [{"t": int(ts.value // 1_000_000), "o": p, "h": p + 1.0, "l": p - 1.0, "c": p, "v": 20} for ts in bar_idx], "volumeFactor": 1}

    monkeypatch.setattr(ibkr_helper, "queue_request", _multi_contract_provider)

    # 2a. March vs June distinct multipliers/ticks never overwrite each other.
    ds_exp = InteractiveBrokersRESTBacktesting(
        datetime_start=start_dt,
        datetime_end=end_dt,
        pandas_data={},
        show_progress_bar=False,
        exchange="CME",
        history_source="Trades",
    )
    broker_exp = BacktestingBroker(data_source=ds_exp)
    st_exp = _CausalStrat(broker=broker_exp)
    st_exp.initialize()
    st_exp.set_market("24/7")
    broker_exp._update_datetime(pd.Timestamp("2025-02-03 12:30", tz=et).to_pydatetime())
    for exp_d, want_m, want_t, want_p in ((mar_exp, 2, 0.25, 115.0), (jun_exp, 10, 0.05, 130.0), (mar_exp, 2, 0.25, 115.0)):
        a = Asset("MNQ", asset_type="future", expiration=exp_d)
        bars = st_exp.get_historical_prices(a, 3, timestep="minute", quote=usd, exchange="CME")
        assert float(bars.df["close"].iloc[-1]) == want_p
        assert (a.multiplier, getattr(a, "min_tick", None)) == (want_m, want_t)
        o = st_exp.create_order(Asset("MNQ", asset_type="future", expiration=exp_d), 1, "buy", quote=usd, exchange="CME")
        st_exp.submit_order(o)
        broker_exp.process_pending_orders(st_exp)
        assert (o.asset.multiplier, getattr(o.asset, "min_tick", None)) == (want_m, want_t)
        assert o.get_fill_price() == want_p

    # 2b. Explicit order venue overrides broker default in BOTH directions (CME vs EUREX).
    for default_exch, order_exch, want_price in (("CME", "EUREX", 125.0), ("EUREX", "CME", 115.0)):
        ds_v = InteractiveBrokersRESTBacktesting(
            datetime_start=start_dt,
            datetime_end=end_dt,
            pandas_data={},
            show_progress_bar=False,
            exchange=default_exch,
            history_source="Trades",
        )
        broker_v = BacktestingBroker(data_source=ds_v)
        st_v = _CausalStrat(broker=broker_v)
        st_v.initialize()
        st_v.set_market("24/7")
        broker_v._update_datetime(pd.Timestamp("2025-02-03 12:30", tz=et).to_pydatetime())
        # Warm both venues before order submission.
        st_v.get_historical_prices(Asset("MNQ", asset_type="future", expiration=mar_exp), 3, timestep="minute", quote=usd, exchange="CME")
        st_v.get_historical_prices(Asset("MNQ", asset_type="future", expiration=mar_exp), 3, timestep="minute", quote=usd, exchange="EUREX")
        ord_v = st_v.create_order(Asset("MNQ", asset_type="future", expiration=mar_exp), 1, "buy", quote=usd, exchange=order_exch)
        st_v.submit_order(ord_v)
        broker_v.process_pending_orders(st_v)
        assert ord_v.get_fill_price() == want_price

    # 2c. Cross-currency (USD vs EUR) and cross-venue (CME vs EUREX) contracts keep separate
    # positions, separate ledger lots, exact portfolio valuation, scoped close-order cancellation,
    # and quote/exchange-preserving closing orders.
    for leg_a, leg_b in (
        ((usd, "CME", 115.0), (eur, "CME", 125.0)),
        ((usd, "CME", 115.0), (usd, "EUREX", 125.0)),
    ):
        ds_s = InteractiveBrokersRESTBacktesting(
            datetime_start=start_dt,
            datetime_end=end_dt,
            pandas_data={},
            show_progress_bar=False,
            exchange="CME",
            history_source="Trades",
        )
        broker_s = BacktestingBroker(data_source=ds_s)
        st_s = _CausalStrat(broker=broker_s)
        st_s.initialize()
        st_s.set_market("24/7")
        broker_s._update_datetime(pd.Timestamp("2025-02-03 12:30", tz=et).to_pydatetime())
        o1 = st_s.create_order(Asset("MNQ", asset_type="future", expiration=mar_exp), 1, "buy", quote=leg_a[0], exchange=leg_a[1])
        o2 = st_s.create_order(Asset("MNQ", asset_type="future", expiration=mar_exp), 1, "sell", quote=leg_b[0], exchange=leg_b[1])
        st_s.submit_order(o1)
        st_s.submit_order(o2)
        broker_s.process_pending_orders(st_s)
        assert o1.get_fill_price() == leg_a[2]
        assert o2.get_fill_price() == leg_b[2]
        positions = st_s.get_positions()
        fut_positions = [p for p in positions if p.asset.asset_type == Asset.AssetType.FUTURE]
        assert len(fut_positions) == 2
        assert sorted(p.quantity for p in fut_positions) == [-1.0, 1.0]
        assert len(broker_s._futures_lot_ledgers) == 2
        # Portfolio mark-to-market uses each contract's own quote & venue price (zero phantom PnL).
        assert abs(st_s._update_portfolio_value() - 100000.0) < 1e-6
        # Resting sell limit on leg_b survives closing leg_a.
        resting_b = st_s.create_order(
            Asset("MNQ", asset_type="future", expiration=mar_exp),
            1,
            "sell",
            limit_price=200.0,
            quote=leg_b[0],
            exchange=leg_b[1],
        )
        st_s.submit_order(resting_b)
        pos_a = next(p for p in fut_positions if p.quantity > 0)
        close_a = pos_a.get_selling_order()
        assert close_a.quote == leg_a[0] and close_a.exchange == leg_a[1]
        st_s.submit_order(close_a)
        broker_s.process_pending_orders(st_s)
        assert resting_b.is_active()
        remaining = [p for p in st_s.get_positions() if p.asset.asset_type == Asset.AssetType.FUTURE]
        assert len(remaining) == 1 and remaining[0].quantity == -1.0

    # 3. Complete outage status parsing (proxy chains, same-line 472+503, bare numeric/paren/trailing)
    # AND benign zero-count/negation preservation.
    for outage_field, expected_code in (
        ({"http_status": "HTTP/1.1 200 Connection established\r\n\r\nHTTP/1.1 503 Service Unavailable\r\nRetry-After: 30"}, 503),
        ({"http_status": "HTTP 472 No Data; upstream HTTP 503 Service Unavailable"}, 503),
        ({"http_status": "HTTP 200 OK; upstream HTTP 503 Service Unavailable"}, 503),
        ({"provider_status": "503\r\nRetry-After: 30"}, 503),
        ({"provider_status": "503 (Service Unavailable)"}, 503),
        ({"provider_status": "502 Bad Gateway!"}, 502),
        ({"provider_status": "503 Service Unavailable / retrying"}, 503),
        ({"provider_status": "503 Service Unavailable due to maintenance"}, 503),
        ({"provider_status": "429 Too Many Requests for this account"}, 429),
    ):
        assert qclient.extract_provider_http_code(outage_field) == expected_code, outage_field
        env = qclient.extract_response_error_envelope(
            {"status": "failed", "status_code": 472, **outage_field},
            ignore_plain_lifecycle_status=True,
        )
        assert env is not None and env.get("status_code") == expected_code, (outage_field, env)
        err = RuntimeError("asset does not exist")
        err.provider_details = {"error": "asset does not exist", **outage_field}
        assert not health.classify_history_failure(err).persist_negative_cache, outage_field

    benign_r35 = (
        {"message": "HTTP 429 errors: 0.0"},
        {"message": "HTTP 429 error rate: 0%"},
        {"message": "HTTP 429 errors: 0 of 1000"},
        {"message": "HTTP 429 errors: none observed"},
        {"message": "HTTP 429 errors: none reported"},
        {"message": "No recent HTTP 429 errors"},
        {"message": "0 recent HTTP 429 errors"},
    )
    sample_ohlc = {"open": 95.0, "high": 96.0, "low": 94.5, "close": 95.5, "volume": 10}

    class _RespR35:
        def __init__(self, code, payload):
            self.status_code = code
            self._payload = payload
            self.text = json.dumps(payload)
            self.headers = {"Content-Type": "application/json"}

        def json(self):
            return self._payload

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    for ok_fields in benign_r35:
        assert qclient.extract_response_error_envelope({"status": "completed", **ok_fields}) is None, ok_fields
        client = qclient.QueueClient(base_url="http://127.0.0.1:9", api_key="test", timeout=2)
        payload = {
            "status": "completed",
            "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]},
            **ok_fields,
        }

        class _SessR35:
            def post(self, url, **kw):
                return _RespR35(200, {"request_id": "req-r35", "status": "pending"})

            def get(self, url, _p=payload, **kw):
                return _RespR35(200, {"status": "completed"} if "/status/" in url else _p)

        monkeypatch.setattr(client, "_get_session", lambda _s=_SessR35(): _s)
        monkeypatch.setattr(qclient, "get_queue_client", lambda *a, _c=client, **kw: _c)
        monkeypatch.setattr(qclient, "is_queue_enabled", lambda: True)
        got = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got["response"][0][got["header"]["format"].index("close")] == 95.5

    # Mixed benign summary + real outage elsewhere in the same response still raises exact code,
    # and comma-delimited zero counts + affirmative "No remaining quota" errors are classified cleanly.
    mixed = {"message": "No recent HTTP 429 errors", "http_status": "HTTP 472 No Data; upstream HTTP 503 Service Unavailable"}
    assert qclient.extract_provider_http_code(mixed) == 503
    mixed_env = qclient.extract_response_error_envelope(mixed)
    assert mixed_env is not None and mixed_env.get("status_code") == 503
    assert qclient.extract_provider_http_code({"message": "HTTP 429: No remaining quota"}) == 429
    assert qclient.extract_provider_http_code({"message": "HTTP 429 count: 0, HTTP 503 count: 0"}) is None
    assert qclient.extract_provider_http_code({"message": "HTTP 429 responses: 0, HTTP 503 Service Unavailable"}) == 503


def test_scoped_close_settlement_routed_venue_shared_asset_outage_clauses_and_first_candle(tmp_path, monkeypatch):
    """Verify:
    1. Position close helpers (sell_all, close_position single & multi-leg without recursion,
       Strategy.get_selling_order, Position.get_selling_order) preserve full futures (quote, exchange)
       identity, restore cash, clear ledgers, and keep sibling protective orders intact.
    2. Futures expiry settlement uses holding (quote, exchange) for pricing, order creation,
       cancellation, ledger realization, and verification; repeating expiry leaves cash unchanged.
    3. Routed IBKR backtesting propagates explicit venues identically to direct IBKR across history,
       marks, and fills, and reusing one Asset object across currencies/venues never mutates an
       earlier order/position's multiplier or min_tick (order-independent portfolio valuation).
    4. Zero remaining quota / healthy capacity outages, compound semicolon clauses, and Service
       Temporarily Unavailable raise exact priority codes (429 > 503 > 472), while benign zero/negated
       summaries preserve partner responses across HTTP 200 and clean HTTP 472.
    5. Undeclared multi-minute first candles (5/7/11/15m) withhold final close/high/low until closure
       is causally knowable, while declared durations expose exact bar boundaries.
    """
    import json
    from datetime import date
    from types import SimpleNamespace

    import pandas as pd
    from zoneinfo import ZoneInfo

    import lumibot.tools.data_downloader_queue_client as qclient
    import lumibot.tools.ibkr_helper as ibkr_helper
    import lumibot.tools.ibkr_history_health as health
    import lumibot.tools.thetadata_helper as theta
    from lumibot.backtesting import BacktestingBroker, InteractiveBrokersRESTBacktesting, PandasDataBacktesting
    from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
    from lumibot.entities import Asset, Data, Order
    from lumibot.strategies.strategy import Strategy

    et = ZoneInfo("America/New_York")

    class _Strat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    usd = Asset("USD", asset_type="forex")
    eur = Asset("EUR", asset_type="forex")
    mar = date(2025, 3, 21)

    # 1 & 2 & 3b. Direct IBKR lifecycle: single & paired close_position (no RecursionError),
    # sell_all, Strategy.get_selling_order, expiry settlement idempotency, and shared Asset isolation.
    cache_dir = tmp_path / "r36_ibkr_cache"
    (cache_dir / "ibkr").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(ibkr_helper, "_DISABLE_CONIDS_REMOTE_UPLOAD", True)
    monkeypatch.setattr(ibkr_helper, "_CONTRACT_INFO_MEMO", {})
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    ibkr_helper._RUNTIME_CONID_EXPIRATION_ALIASES.clear()
    ibkr_helper._RUNTIME_TRSRV_FUTURES_CACHE.clear()
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()
    health.reset_ibkr_history_health()

    specs = {
        ("USD", "CME"): (601, 2, 0.25, 115.0),
        ("EUR", "CME"): (602, 10, 0.05, 125.0),
        ("USD", "EUREX"): (603, 10, 0.05, 125.0),
    }
    by_cid = {v[0]: (k, v) for k, v in specs.items()}
    start_dt = pd.Timestamp("2025-03-21 09:30", tz=et).to_pydatetime()
    end_dt = pd.Timestamp("2025-03-21 15:30", tz=et).to_pydatetime()
    bar_idx = pd.date_range(pd.Timestamp("2025-03-20 18:00", tz=et), pd.Timestamp("2025-03-21 15:30", tz=et), freq="min")
    move_ts = int(pd.Timestamp("2025-03-21 12:35", tz=et).value // 1_000_000)

    def _make_provider(moving: bool = False):
        def _provider(**kw):
            url = kw["url"]
            qs = kw.get("querystring") or {}
            if "/trsrv/" in url:
                return {"MNQ": []}
            if "/tws/" in url:
                ccy = str(qs.get("currency") or "USD").upper()
                exch = str(qs.get("exchange") or "CME").upper()
                cid = specs[(ccy, exch)][0]
                return {"contracts": [{"symbol": "MNQ", "expiry": "20250321", "exchange": exch, "secType": "FUT", "currency": ccy, "conid": cid}]}
            if url.endswith("/info"):
                cid = int(url.split("/")[-2])
                (ccy, _exch), (_, mult, tick, _px) = by_cid[cid]
                return {"multiplier": mult, "minTick": tick, "currency": ccy}
            cid = int(qs["conid"])
            px = by_cid[cid][1][3]
            rows = []
            for ts in bar_idx:
                t_ms = int(ts.value // 1_000_000)
                p = px + ((1.0 if cid == 601 else 2.0) if (moving and t_ms >= move_ts) else 0.0)
                rows.append({"t": t_ms, "o": p, "h": p + 1.0, "l": p - 1.0, "c": p, "v": 20})
            return {"data": rows, "volumeFactor": 1}

        return _provider

    monkeypatch.setattr(ibkr_helper, "queue_request", _make_provider(moving=False))

    def _new_ctx():
        ds = InteractiveBrokersRESTBacktesting(
            datetime_start=start_dt,
            datetime_end=end_dt,
            pandas_data={},
            show_progress_bar=False,
            exchange="CME",
            history_source="Trades",
        )
        b = BacktestingBroker(data_source=ds)
        s = _Strat(broker=b)
        s.initialize()
        s.set_market("24/7")
        s._set_cash_position(100000.0)
        b._update_datetime(pd.Timestamp("2025-03-21 12:30", tz=et).to_pydatetime())
        return ds, b, s

    # Single EUR/CME and USD/EUREX close via sell_all, close_position, Strategy.get_selling_order, and repeated expiry.
    for quote_a, exch_a in ((eur, "CME"), (usd, "EUREX")):
        for mode in ("sell_all", "close_position", "strategy_get_selling_order", "expiry_repeat"):
            _ds, b, s = _new_ctx()
            o = Order(s.name, Asset("MNQ", "future", expiration=mar), 1, "buy", quote=quote_a, exchange=exch_a, order_type="market")
            b.submit_order(o)
            b.process_pending_orders(s)
            assert o.avg_fill_price == 125.0
            b._update_datetime(pd.Timestamp("2025-03-21 15:29", tz=et).to_pydatetime())
            if mode == "sell_all":
                s.sell_all()
                b.process_pending_orders(s)
            elif mode == "close_position":
                s.close_position(o.asset)
                b.process_pending_orders(s)
            elif mode == "strategy_get_selling_order":
                pos = b._position_for_order(o)
                close_ord = s.get_selling_order(pos)
                assert close_ord.quote == quote_a and close_ord.exchange == exch_a
                b.submit_order(close_ord)
                b.process_pending_orders(s)
            else:
                monkeypatch.setattr(b, "get_time_to_close", lambda: 0)
                b.process_expired_option_contracts(s)
                b.process_expired_option_contracts(s)
            open_futs = [p for p in b.get_tracked_positions(s.name) if p.asset.asset_type == "future" and p.quantity]
            assert not open_futs and not any(b._futures_lot_ledgers.values()) and s.cash == 100000.0, (quote_a, exch_a, mode)

    # Paired same-expiry close_position must NOT recurse and must close both legs cleanly.
    for second_leg in ((eur, "CME"), (usd, "EUREX")):
        _ds, b, s = _new_ctx()
        o1 = Order(s.name, Asset("MNQ", "future", expiration=mar), 1, "buy", quote=usd, exchange="CME", order_type="market")
        o2 = Order(s.name, Asset("MNQ", "future", expiration=mar), 1, "buy", quote=second_leg[0], exchange=second_leg[1], order_type="market")
        b.submit_order(o1)
        b.submit_order(o2)
        b.process_pending_orders(s)
        s.close_position(o2.asset)
        b.process_pending_orders(s)
        open_futs = [p for p in b.get_tracked_positions(s.name) if p.asset.asset_type == "future" and p.quantity]
        assert not open_futs and not any(b._futures_lot_ledgers.values()) and s.cash == 100000.0, second_leg

    # Shared Asset object reused across currencies or venues yields order-independent 100,022 valuation.
    moving_cache = tmp_path / "r36_moving_cache"
    (moving_cache / "ibkr").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(moving_cache))
    monkeypatch.setattr(ibkr_helper, "_CONTRACT_INFO_MEMO", {})
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    monkeypatch.setattr(ibkr_helper, "queue_request", _make_provider(moving=True))
    for pair in ([(usd, "CME"), (eur, "CME")], [(eur, "CME"), (usd, "CME")], [(usd, "CME"), (usd, "EUREX")], [(usd, "EUREX"), (usd, "CME")]):
        _ds, b, s = _new_ctx()
        shared_asset = Asset("MNQ", "future", expiration=mar)
        submitted = []
        for q_leg, e_leg in pair:
            ord_s = s.create_order(shared_asset, 1, "buy", quote=q_leg, exchange=e_leg)
            b.submit_order(ord_s)
            b.process_pending_orders(s)
            submitted.append(ord_s)
        assert sorted(o.asset.multiplier for o in submitted) == [2, 10]
        b._update_datetime(pd.Timestamp("2025-03-21 12:40", tz=et).to_pydatetime())
        assert s._update_portfolio_value() == 100022.0, pair

    # 3a. Routed IBKR propagates explicit venues identically to direct IBKR in either order.
    def _routed_prices(**kw):
        ex = kw.get("exchange") or "CME"
        c = kw["quote"].symbol
        px = 115.0 if (c, ex) == ("USD", "CME") else 125.0
        ix = pd.date_range(pd.Timestamp("2025-03-20 18:00", tz=et), pd.Timestamp("2025-03-21 16:00", tz=et), freq="min")
        return pd.DataFrame({"open": px, "high": px + 1.0, "low": px - 1.0, "close": px, "volume": 20.0}, index=ix)

    monkeypatch.setattr(ibkr_helper, "get_price_data", _routed_prices)
    for order_legs in ([("USD", "CME"), ("USD", "EUREX")], [("USD", "EUREX"), ("USD", "CME")]):
        ds_r = RoutedBacktestingPandas(
            config={"backtesting_data_routing": {"default": "ibkr", "futures": "ibkr"}},
            datetime_start=start_dt,
            datetime_end=end_dt,
            show_progress_bar=False,
            log_backtest_progress_to_file=False,
        )
        ds_r.load_data()
        b_r = BacktestingBroker(data_source=ds_r)
        s_r = _Strat(broker=b_r)
        s_r.initialize()
        s_r.set_market("24/7")
        b_r._update_datetime(pd.Timestamp("2025-03-21 12:30", tz=et).to_pydatetime())
        want = [115.0 if leg == ("USD", "CME") else 125.0 for leg in order_legs]
        hist_vals, mark_vals, ords = [], [], []
        for c_s, e_s in order_legs:
            a_r = Asset("MNQ", "future", expiration=mar, multiplier=2)
            q_r = Asset(c_s, "forex")
            h_r = s_r.get_historical_prices(a_r, 2, timestep="minute", quote=q_r, exchange=e_s)
            hist_vals.append(float(h_r.df["close"].iloc[-1]))
            mark_vals.append(float(s_r.get_last_price(a_r, quote=q_r, exchange=e_s)))
            o_r = s_r.create_order(a_r, 1, "buy", quote=q_r, exchange=e_s)
            b_r.submit_order(o_r)
            ords.append(o_r)
        b_r.process_pending_orders(s_r)
        assert hist_vals == mark_vals == [o.avg_fill_price for o in ords] == want

    # 4 & 5. Capacity-depletion outages, unified compound/phrase parsing, and benign zero summaries.
    for bad_fields, want_code in (
        ({"http_status": "HTTP 429: 0 of 1000 requests remaining"}, 429),
        ({"message": "HTTP 429: 0% of quota remaining"}, 429),
        ({"provider_status": "HTTP 503: 0 of 3 hosts healthy"}, 503),
        ({"message": "HTTP 503 Service Unavailable: 0% of nodes healthy"}, 503),
        ({"provider_status": "HTTP 472 No Data; 503 Upstream Error"}, 503),
        ({"http_status": "HTTP 200 OK; 503 Server Error"}, 503),
        ({"http_status": "503 Service Temporarily Unavailable"}, 503),
        ({"http_status": "HTTP/1.1 200 Connection established\r\n\r\n503 Service Temporarily Unavailable"}, 503),
        ({"message": "No recent HTTP 429 errors, but HTTP 503 Service Unavailable"}, 503),
        ({"message": "HTTP 429 error rate: 0.01%"}, 429),
        ({"provider_status": "HTTP 472 No Data; HTTP 503 Service Unavailable; HTTP 429: 0 of 1000 requests remaining"}, 429),
    ):
        assert qclient.extract_provider_http_code(bad_fields) == want_code, bad_fields
        err = RuntimeError("asset does not exist")
        err.provider_details = {"error": "asset does not exist", **bad_fields}
        assert not health.classify_history_failure(err).persist_negative_cache, bad_fields

    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    sample_ohlc = {"open": 95.0, "high": 96.0, "low": 94.5, "close": 95.5, "volume": 10}
    for ok_fields in (
        {"message": "0% HTTP 429 errors"},
        {"message": "No requests returned HTTP 429"},
        {"message": "0 of 1000 requests returned HTTP 429"},
        {"message": "No recent HTTP 429 or HTTP 503 errors"},
        {"message": "HTTP 429 errors: 0 of 1000"},
        {"message": "HTTP 429 errors: none observed"},
        {"provider_status": "HTTP 429 Too Many Requests errors: none observed"},
        {"message": "HTTP 429 error rate: 0.00%"},
    ):
        assert qclient.extract_response_error_envelope({"status": "completed", **ok_fields}) is None, ok_fields
        for code_tr in (200, 472):
            client = qclient.QueueClient(base_url="http://127.0.0.1:9", api_key="test", timeout=2)
            body = (
                {"status": "completed", "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}, **ok_fields}
                if code_tr == 200
                else {"status": "failed", "error": "no data", "result": {"status": "failed", "error": "no data"}, **ok_fields}
            )
            poll = {"status": "completed" if code_tr == 200 else "failed", **ok_fields}

            class _SessR36:
                def post(self, url, **kw):
                    return SimpleNamespace(status_code=200, json=lambda: {"request_id": "req-r36", "status": "pending"}, raise_for_status=lambda: None, text="{}")

                def get(self, url, _b=body, _p=poll, _c=code_tr, **kw):
                    return (
                        SimpleNamespace(status_code=200, json=lambda: _p, raise_for_status=lambda: None, text=json.dumps(_p))
                        if "/status/" in url
                        else SimpleNamespace(status_code=_c, json=lambda: _b, raise_for_status=lambda: None, text=json.dumps(_b))
                    )

            monkeypatch.setattr(client, "_get_session", lambda _s=_SessR36(): _s)
            monkeypatch.setattr(qclient, "get_queue_client", lambda *a, _c=client, **kw: _c)
            monkeypatch.setattr(qclient, "is_queue_enabled", lambda: True)
            got = theta.get_request(
                "http://localhost:8080/v3/stock/history/ohlc",
                headers={"Accept": "application/json"},
                querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
                timeout=2,
            )
            if code_tr == 200:
                assert got["response"][0][got["header"]["format"].index("close")] == 95.5
            else:
                assert got is None

    # 6. Undeclared multi-minute first candles (5/7/11/15m) withhold close until closure is knowable.
    btc = Asset("BTC", asset_type="crypto")
    for step in (5, 7, 11, 15):
        ix = pd.date_range(pd.Timestamp("2026-07-08 09:30", tz=et), periods=12, freq=f"{step}min")
        when = (ix[1] - pd.Timedelta(seconds=1)).to_pydatetime()
        seen = []
        for final_c in (101.0, 177.0):
            raw = pd.DataFrame({"open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "volume": 1.0}, index=ix)
            raw.iloc[0] = [100.0, final_c + 1.0, 99.0, final_c, 1.0]
            d = Data(btc, raw, timestep="minute", quote=usd)
            d.repair_times_and_fill(ix)
            ds_c = PandasDataBacktesting(
                datetime_start=ix[0].to_pydatetime(),
                datetime_end=ix[-1].to_pydatetime(),
                pandas_data=[d],
                show_progress_bar=False,
                log_backtest_progress_to_file=False,
            )
            ds_c.load_data()
            b_c = BacktestingBroker(data_source=ds_c)
            s_c = _Strat(broker=b_c)
            s_c.initialize()
            s_c.set_market("24/7")
            b_c._update_datetime(when)
            h_c = s_c.get_historical_prices(btc, 1, timestep="minute", quote=usd)
            seen.append((float(s_c.get_last_price(btc, quote=usd)), None if h_c is None or h_c.df.empty else float(h_c.df["close"].iloc[-1])))
        assert seen == [(100.0, None), (100.0, None)], (step, seen)


def test_round37_venue_settlement_routed_alias_reduce_only_forming_fills_and_queue_parser(
    monkeypatch, tmp_path
):
    """Regression coverage for Round 37 fixes:
    1. Direct and routed IBKR futures settle against the exact venue even when EUREX loads first
       and creates a 3-element `(asset, quote, venue)` alias.
    2. Routed IBKR does not mistake a 3-element exchange alias for a coarser cadence and skip
       default-venue minute fetches.
    3. `reduce_only` orders never open a new position or reverse a half-closed position; closing a
       short via plain `buy` (`Position.get_selling_order` / `Strategy.get_selling_order` /
       `close_position`) cancels stale protective exits for that leg while preserving sibling legs.
    4. Futures expiry settlement withholds unfinished undeclared first candles and post-expiry-cutoff
       candles instead of leaking their final `close`.
    5. Intraday limit/stop fills on forming multi-minute candles keep opening-price fills at open
       and withhold future high/low range touches until the candle completes.
    6. Queue outage parser detects fractional capacity depletion (`0/1000 requests remaining`,
       `0/3 hosts healthy`, `0/8 upstream servers ready`, `0.0% of API credits available`) and
       decimal non-zero rates (`1.0%`, `2.0 percent`) while preserving valid zero-error summaries
       (`HTTP 429 errors: 0/1000`, `No calls failed with HTTP 429`, `HTTP 429 error rate is 0%`,
       `HTTP 503 errors were 0`, `Last 60 seconds: 0 HTTP 429 errors`).
    """
    import json
    from types import SimpleNamespace

    from zoneinfo import ZoneInfo

    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
    from lumibot.backtesting.interactive_brokers_rest_backtesting import (
        InteractiveBrokersRESTBacktesting,
    )
    from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
    from lumibot.entities import Data
    from lumibot.strategies import Strategy
    from lumibot.tools import data_downloader_queue_client as qclient
    from lumibot.tools import ibkr_history_health as hh
    from lumibot.tools import thetadata_helper as theta

    et = ZoneInfo("America/New_York")
    usd = Asset("USD", asset_type="forex")
    mar = date(2025, 3, 21)
    jun = date(2025, 6, 20)

    class _Strat37(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")
    monkeypatch.setenv("DATADOWNLOADER_API_KEY", "test-key")
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE", {"MNQ": "CME"})
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _CountingCache())

    # 1 & 2. Direct and routed IBKR EUREX-first load preserves default/CME fetch + exact settlement.
    def _prices_by_venue(**kw):
        ex = kw.get("exchange") or "CME"
        px = 125.0 if ex == "EUREX" else 115.0
        ix = pd.date_range(pd.Timestamp("2025-03-20 18:00", tz=et), pd.Timestamp("2025-03-21 16:00", tz=et), freq="min")
        return pd.DataFrame({"open": px, "high": px + 1.0, "low": px - 1.0, "close": px, "volume": 30.0}, index=ix)

    monkeypatch.setattr(ibkr_helper, "get_price_data", _prices_by_venue)
    for direct in (True, False):
        kw = dict(
            datetime_start=datetime(2025, 3, 21, 9, 30, tzinfo=et),
            datetime_end=datetime(2025, 3, 24, 15, 30, tzinfo=et),
            show_progress_bar=False,
            log_backtest_progress_to_file=False,
        )
        if direct:
            ds = InteractiveBrokersRESTBacktesting(pandas_data={}, exchange="CME", history_source="Trades", **kw)
        else:
            ds = RoutedBacktestingPandas(config={"backtesting_data_routing": {"default": "ibkr", "futures": "ibkr"}}, **kw)
            ds.load_data()
        b = BacktestingBroker(data_source=ds)
        s = _Strat37(broker=b)
        s.initialize()
        s.set_market("24/7")
        s._set_cash_position(100000.0)
        b._update_datetime(datetime(2025, 3, 21, 12, 30, tzinfo=et))

        fut = Asset("MNQ", asset_type="future", expiration=mar, multiplier=2)
        h_eurex = s.get_historical_prices(fut, 2, timestep="minute", quote=usd, exchange="EUREX")
        assert h_eurex is not None and float(h_eurex.df["close"].iloc[-1]) == 125.0
        assert ds._data_store[(fut, usd, "EUREX")] is ds._data_store[(fut, usd, "minute", "EUREX")]

        req_ex = "CME" if direct else None
        h_cme = s.get_historical_prices(fut, 2, timestep="minute", quote=usd, exchange=req_ex)
        assert h_cme is not None and float(h_cme.df["close"].iloc[-1]) == 115.0
        o = s.create_order(fut, 1, "buy", quote=usd, exchange=req_ex)
        b.submit_order(o)
        b.process_pending_orders(s)
        assert o.avg_fill_price == 115.0
        pos = b._position_for_order(o)
        b._update_datetime(datetime(2025, 3, 24, 9, 35, tzinfo=et))
        assert b._get_futures_settlement_price(pos.asset, pos, s) == 115.0
        assert b.settle_expired_futures_contract(pos, s) is True
        assert s.cash == 100000.0

    # 3. `reduce_only` execution capping + short flat-close cancellation with `position_id` isolation.
    ix_m = pd.date_range(pd.Timestamp("2025-03-21 12:25", tz=et), pd.Timestamp("2025-03-21 12:45", tz=et), freq="min")
    df_m = pd.DataFrame({"open": 115.0, "high": 116.0, "low": 114.0, "close": 115.0, "volume": 10.0}, index=ix_m)
    df_m.loc[df_m.index >= pd.Timestamp("2025-03-21 12:35", tz=et), ["open", "high", "low", "close"]] = [116.0, 117.0, 115.0, 116.0]
    for close_mode in ("position", "strategy", "half"):
        fut_a = Asset("MNQ", asset_type="future", expiration=mar, multiplier=2)
        fut_b = Asset("MNQ", asset_type="future", expiration=jun, multiplier=2)
        ds_p = PandasDataBacktesting(
            datetime_start=ix_m[0].to_pydatetime(),
            datetime_end=ix_m[-1].to_pydatetime(),
            pandas_data=[Data(fut_a, df_m.copy(), timestep="minute", quote=usd), Data(fut_b, df_m.copy(), timestep="minute", quote=usd)],
            show_progress_bar=False,
            log_backtest_progress_to_file=False,
        )
        ds_p.load_data()
        b_p = BacktestingBroker(data_source=ds_p)
        s_p = _Strat37(broker=b_p)
        s_p.initialize()
        s_p.set_market("24/7")
        s_p._set_cash_position(100000.0)
        b_p._update_datetime(datetime(2025, 3, 21, 12, 30, tzinfo=et))
        oa = s_p.create_order(fut_a, 2, "sell", quote=usd, position_id="a")
        ob = s_p.create_order(fut_b, 2, "buy", quote=usd, position_id="b")
        b_p.submit_order(oa)
        b_p.submit_order(ob)
        b_p.process_pending_orders(s_p)
        pa = b_p._position_for_order(oa)
        ga = s_p.create_order(fut_a, 2, "buy_to_cover", stop_price=116.5, reduce_only=True, quote=usd, position_id="a")
        gb = s_p.create_order(fut_b, 2, "sell", stop_price=1.0, reduce_only=True, quote=usd, position_id="b")
        b_p.submit_order(ga)
        b_p.submit_order(gb)
        b_p._update_datetime(datetime(2025, 3, 21, 12, 31, tzinfo=et))
        b_p.process_pending_orders(s_p)
        assert ga.is_active() and gb.is_active()
        if close_mode == "position":
            b_p.submit_order(pa.get_selling_order(usd))
        elif close_mode == "strategy":
            b_p.submit_order(s_p.get_selling_order(pa))
        else:
            s_p.close_position(fut_a, position_id="a", fraction=0.5)
        b_p.process_pending_orders(s_p)
        b_p._update_datetime(datetime(2025, 3, 21, 12, 40, tzinfo=et))
        b_p.process_pending_orders(s_p)
        assert not ga.is_active() and gb.is_active()
        rem_a = [p for p in b_p.get_tracked_positions(s_p.name) if p.asset == fut_a and p.quantity]
        assert not rem_a
        if close_mode == "half":
            assert s_p.cash == 96597.0
        else:
            assert s_p.cash == 96600.0 and not ga.is_filled()

    # 4. Expiry settlement withholds undeclared unfinished first candle and post-cutoff close.
    for clock_str, when_dt in (
        ("09:30", datetime(2025, 3, 21, 9, 34, tzinfo=et)),
        ("23:55", datetime(2025, 3, 22, 0, 15, tzinfo=et)),
    ):
        marks = []
        for final_c in (101.0, 177.0):
            fut_e = Asset("MNQ", asset_type="future", expiration=mar, multiplier=2)
            ix_e = pd.date_range(pd.Timestamp(f"2025-03-21 {clock_str}", tz=et), periods=6, freq="15min")
            df_e = pd.DataFrame({"open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "volume": 10.0}, index=ix_e)
            df_e.iloc[0] = [100.0, final_c + 1.0, 99.0, final_c, 10.0]
            ds_e = PandasDataBacktesting(
                datetime_start=ix_e[0].to_pydatetime(),
                datetime_end=ix_e[-1].to_pydatetime(),
                pandas_data=[Data(fut_e, df_e, timestep="minute", quote=usd)],
                show_progress_bar=False,
                log_backtest_progress_to_file=False,
            )
            ds_e.load_data()
            b_e = BacktestingBroker(data_source=ds_e)
            s_e = _Strat37(broker=b_e)
            s_e.initialize()
            s_e.set_market("24/7")
            s_e._set_cash_position(100000.0)
            oe = s_e.create_order(fut_e, 1, "buy", quote=usd)
            b_e.submit_order(oe)
            b_e.process_pending_orders(s_e)
            pe = b_e._position_for_order(oe)
            b_e._update_datetime(when_dt)
            if clock_str == "09:30":
                monkeypatch.setattr(b_e, "get_last_price", lambda *a, **kw: None)
            marks.append(b_e._get_futures_settlement_price(fut_e, pe, s_e))
        assert marks == [100.0, 100.0], (clock_str, marks)

    # 5. Intraday limit/stop fills withhold forming-bar range at 09:30 and fill once bar completes at 09:45.
    for style, kwargs in (("limit", {"limit_price": 91.0}), ("stop", {"stop_price": 109.0})):
        early_outcomes = []
        late_fill = None
        for hi, lo in ((102.0, 99.0), (111.0, 85.0)):
            fut_f = Asset("MNQ", asset_type="future", expiration=jun, multiplier=2)
            ix_f = pd.date_range(pd.Timestamp("2025-03-21 09:30", tz=et), periods=6, freq="15min")
            df_f = pd.DataFrame({"open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "volume": 10.0}, index=ix_f)
            df_f.iloc[0] = [100.0, hi, lo, 101.0, 10.0]
            d_f = Data(fut_f, df_f, timestep="minute", quote=usd)
            d_f._native_timestep_quantity = 15
            d_f._native_timestep_unit = "minute"
            ds_f = PandasDataBacktesting(
                datetime_start=ix_f[0].to_pydatetime(),
                datetime_end=ix_f[-1].to_pydatetime(),
                pandas_data=[d_f],
                show_progress_bar=False,
                log_backtest_progress_to_file=False,
            )
            ds_f.load_data()
            b_f = BacktestingBroker(data_source=ds_f)
            s_f = _Strat37(broker=b_f)
            s_f.initialize()
            s_f.set_market("24/7")
            s_f._set_cash_position(100000.0)
            of = s_f.create_order(fut_f, 1, "buy", quote=usd, **kwargs)
            b_f.submit_order(of)
            b_f.process_pending_orders(s_f)
            early_outcomes.append((str(of.status), of.avg_fill_price, s_f.cash))
            if hi == 111.0:
                b_f._update_datetime(datetime(2025, 3, 21, 9, 45, tzinfo=et))
                b_f.process_pending_orders(s_f)
                late_fill = (str(of.status), of.avg_fill_price)
        assert early_outcomes[0] == early_outcomes[1] == ("new", None, 100000.0), (style, early_outcomes)
        assert late_fill == ("fill", 91.0 if style == "limit" else 109.0), (style, late_fill)

    # 6 & 7. Queue parser fractional capacity depletion, decimal rates, and valid zero-error summaries.
    outage_cases = [
        ({"http_status": "HTTP 429: 0/1000 requests remaining"}, 429),
        ({"provider_status": "HTTP 503: 0/3 hosts healthy"}, 503),
        ({"message": "HTTP 503: 0 / 3 backends available"}, 503),
        ({"http_status": "HTTP 472 No Data; HTTP 503 Service Unavailable; HTTP 429: 0/1000 requests remaining"}, 429),
        ({"message": "1.0% of requests returned HTTP 429"}, 429),
        ({"message": "2.0 percent of requests returned HTTP 503"}, 503),
        ({"message": "HTTP 429 Too Many Requests: 0/500 calls left"}, 429),
        ({"message": "HTTP 503 Service Unavailable: 0/10 healthy nodes"}, 503),
        ({"provider_status": "HTTP/1.1 200 Connection established\r\n\r\nHTTP/2 503: 0/8 upstream servers ready"}, 503),
        ({"message": "HTTP 429: 0 of 3,000 requests remaining"}, 429),
        ({"http_status": "HTTP 429: 0.0% of API credits available"}, 429),
    ]
    for fields, want in outage_cases:
        assert qclient.extract_provider_http_code(fields) == want, fields
        err = RuntimeError("asset does not exist")
        err.provider_details = {"error": str(err), **fields}
        assert not hh.classify_history_failure(err).persist_negative_cache, fields

    sample_ohlc = {"timestamp": "2025-04-11T09:30:00", "open": 90.0, "high": 100.0, "low": 80.0, "close": 95.5, "volume": 1, "count": 1}
    for ok_fields in (
        {"message": "HTTP 429 errors: 0/1000"},
        {"message": "HTTP 429 errors: 0/1000; HTTP 503 errors: 0/1000"},
        {"message": "No calls failed with HTTP 429"},
        {"message": "HTTP 429 error rate is 0%"},
        {"message": "HTTP 503 errors were 0"},
        {"message": "Last 60 seconds: 0 HTTP 429 errors"},
        {"message": "0/1000 requests returned HTTP 429"},
    ):
        assert qclient.extract_response_error_envelope({"status": "completed", **ok_fields}) is None, ok_fields
        client = qclient.QueueClient(base_url="http://127.0.0.1:9", api_key="test", timeout=2)
        body = {"status": "completed", "result": {"header": {"format": list(sample_ohlc)}, "response": [list(sample_ohlc.values())]}, **ok_fields}

        class _SessR37:
            def post(self, url, **kw):
                return SimpleNamespace(status_code=200, json=lambda: {"request_id": "req-r37", "status": "pending"}, raise_for_status=lambda: None, text="{}")

            def get(self, url, _b=body, **kw):
                return (
                    SimpleNamespace(status_code=200, json=lambda: {"status": "completed", **ok_fields}, raise_for_status=lambda: None, text="{}")
                    if "/status/" in url
                    else SimpleNamespace(status_code=200, json=lambda: _b, raise_for_status=lambda: None, text=json.dumps(_b))
                )

        monkeypatch.setattr(client, "_get_session", lambda _s=_SessR37(): _s)
        monkeypatch.setattr(qclient, "get_queue_client", lambda *a, _c=client, **kw: _c)
        monkeypatch.setattr(qclient, "is_queue_enabled", lambda: True)
        got = theta.get_request(
            "http://localhost:8080/v3/stock/history/ohlc",
            headers={"Accept": "application/json"},
            querystring={"symbol": "QQQ", "date": "2025-04-11", "interval": "1m", "format": "json"},
            timeout=2,
        )
        assert got["response"][0][got["header"]["format"].index("close")] == 95.5
