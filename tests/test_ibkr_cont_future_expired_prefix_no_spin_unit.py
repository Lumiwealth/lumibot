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
