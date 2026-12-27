"""TDD regression & speed/memory guards for multi-year Alpaca option spread backtests.

Covers the core bottlenecks in multi-year option spread backtests (vertical spreads,
Iron Condors, butterflies, and strike scans):
1. Two-leg spreads and 4-leg Iron Condors must NOT trigger chain-wide 150-324 strike dumps
   (``misses == 2`` false positive), and both legs must load ``through_window_end=True``.
2. ``BacktestingBroker._last_real_trade`` on sparse Alpaca minute option frames must probe
   ``length=2`` first instead of ``length=60``, eliminating multi-month backfills on fills.
3. ``_batched_backfill_candidates`` must skip untouched speculative strikes on first empty
   backfill and step back progressively (90 days first, then full window if still empty) with
   bit-identical parity.
4. Expired option frames (>5 days past expiry) must be evicted from ``_data_store`` and
   ``option_bar_bundle._MEMORY_CACHE`` must enforce a byte cap (preventing multi-year OOM).
5. ``option_bar_bundle`` remote uploads from backtests must run off the main thread, and
   ``prefetch_option_bars`` must align ``loaded_from`` to an existing expired bundle's
   ``cov_start`` when that bundle already covers ``[until - 7d, end]``.
6. ``shared_bar_cache`` must avoid redundant ``get_object`` before ``put_object`` on known-absent
   keys via ``IfNoneMatch="*"`` (with 412 race merge fallback) and stop probing dead legacy
   scopes after repeated 0-hit 404 misses.
"""

from __future__ import annotations

import threading
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest
from alpaca.data.models import BarSet

from lumibot import constants
from lumibot.backtesting.backtesting_broker import BacktestingBroker
from lumibot.entities import Asset
from lumibot.tools import backtest_cache, option_bar_bundle
from lumibot.tools import shared_bar_cache as sbc
from tests.test_alpaca_backtesting_multitimeframe_unit import _NY_TZ, _alpaca_source


@pytest.fixture(autouse=True)
def _isolate_local_cache(monkeypatch, tmp_path):
    from lumibot.tools import parquet_series_cache

    cache_dir = tmp_path / "isolated_cache"
    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: backtest_cache.BacktestCacheManager(None))
    option_bar_bundle.clear_memory_cache()
    sbc._reset_process_memory()
    yield
    option_bar_bundle.flush_option_bundle_writes(timeout=5.0)
    sbc.flush_shared_bar_writes(timeout=5.0)
    option_bar_bundle.clear_memory_cache()
    sbc._reset_process_memory()


def _opt(strike: float, expiry: date = date(2025, 4, 18), right: str = "PUT") -> Asset:
    return Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=float(strike), right=right)


def _occ(strike: float, expiry: date = date(2025, 4, 18), right: str = "PUT") -> str:
    r = "P" if right.upper().startswith("P") else "C"
    return f"SPY{expiry:%y%m%d}{r}{int(round(strike * 1000)):08d}"


class _RecordingOptionClient:
    """In-memory Alpaca option bar client recording exact requested symbols and date spans."""

    def __init__(self, rows_by_occ: dict[str, list[tuple]]):
        self._api_key = "test-alpaca-key"
        self._oauth_token = None
        self.rows_by_occ = rows_by_occ
        self.requests: list[list[str]] = []
        self.windows: list[tuple[tuple[str, ...], pd.Timestamp, pd.Timestamp]] = []

    def get_option_bars(self, request):
        symbols = request.symbol_or_symbols
        symbols = [symbols] if isinstance(symbols, str) else list(symbols)
        self.requests.append(list(symbols))
        start, end = pd.Timestamp(request.start), pd.Timestamp(request.end)
        start = start.tz_localize("UTC") if start.tzinfo is None else start.tz_convert("UTC")
        end = end.tz_localize("UTC") if end.tzinfo is None else end.tz_convert("UTC")
        self.windows.append((tuple(symbols), start, end))
        out = {}
        for sym in symbols:
            bars = [
                dict(t=t, o=o, h=h, l=lo, c=c, v=v, n=1, vw=c)
                for (t, o, h, lo, c, v) in self.rows_by_occ.get(sym, [])
                if start <= pd.Timestamp(t) <= end
            ]
            if bars:
                out[sym] = bars
        return BarSet(out)


def test_vertical_spread_and_iron_condor_never_trigger_chain_wide_prefetch(monkeypatch, tmp_path):
    """Reading 2 PUT legs (vertical spread) or 2 PUT + 2 CALL legs (Iron Condor) loads ONLY those legs."""
    expiry = date(2025, 4, 18)
    put_strikes = [float(s) for s in range(450, 630, 1)]  # 180 listed PUT strikes like real SPY
    call_strikes = [float(s) for s in range(450, 630, 1)]  # 180 listed CALL strikes
    short_put, long_put = 560.0, 555.0
    short_call, long_call = 595.0, 600.0

    rows = {
        _occ(short_put, expiry, "PUT"): [
            ("2025-03-19T14:30:00Z", 4.10, 4.20, 4.00, 4.15, 25),
            ("2025-03-20T14:30:00Z", 3.80, 3.90, 3.70, 3.85, 20),
        ],
        _occ(long_put, expiry, "PUT"): [
            ("2025-03-19T14:30:00Z", 3.20, 3.30, 3.10, 3.25, 18),
            ("2025-03-20T14:30:00Z", 2.95, 3.05, 2.90, 3.00, 15),
        ],
        _occ(short_call, expiry, "CALL"): [
            ("2025-03-19T14:30:00Z", 2.50, 2.60, 2.40, 2.55, 20),
            ("2025-03-20T14:30:00Z", 2.30, 2.40, 2.20, 2.35, 14),
        ],
        _occ(long_call, expiry, "CALL"): [
            ("2025-03-19T14:30:00Z", 1.70, 1.80, 1.60, 1.75, 12),
            ("2025-03-20T14:30:00Z", 1.55, 1.65, 1.50, 1.60, 10),
        ],
    }

    source = _alpaca_source(monkeypatch, tmp_path / "spread", start=datetime(2024, 2, 1), end=datetime(2025, 6, 1))
    client = _RecordingOptionClient(rows)
    source._option_client = client
    source._state("_option_contract_months", dict)[("SPY", date(2025, 4, 1))] = (
        [(expiry, "PUT", s, "SPY") for s in put_strikes]
        + [(expiry, "CALL", s, "SPY") for s in call_strikes]
    )
    source._datetime = _NY_TZ.localize(datetime(2025, 3, 19, 10, 30))

    # Day 1: read all 4 Iron Condor legs one by one (like a natural strategy).
    sp = source.get_last_price(_opt(short_put, expiry, "PUT"))
    lp = source.get_last_price(_opt(long_put, expiry, "PUT"))
    sc = source.get_last_price(_opt(short_call, expiry, "CALL"))
    lc = source.get_last_price(_opt(long_call, expiry, "CALL"))
    assert (sp, lp, sc, lc) == (4.10, 3.20, 2.50, 1.70)

    total_symbols_requested = sum(len(req) for req in client.requests)
    assert total_symbols_requested == 4, (
        f"Iron Condor should fetch ONLY its 4 legs, not trigger 180-strike dumps; got {total_symbols_requested}: "
        f"{[len(r) for r in client.requests]}"
    )

    # Day 2: checking the open spread must require ZERO extension requests because all 4 legs
    # loaded through_window_end=True on Day 1!
    reqs_after_day1 = len(client.requests)
    source._datetime = _NY_TZ.localize(datetime(2025, 3, 20, 10, 30))
    assert source.get_last_price(_opt(short_put, expiry, "PUT")) == 3.80
    assert source.get_last_price(_opt(long_put, expiry, "PUT")) == 2.95
    assert source.get_last_price(_opt(short_call, expiry, "CALL")) == 2.30
    assert source.get_last_price(_opt(long_call, expiry, "CALL")) == 1.55
    assert len(client.requests) == reqs_after_day1, (
        f"Day 2 reads on open spread triggered unexpected extension fetches: {client.requests[reqs_after_day1:]}"
    )


def test_last_real_trade_on_sparse_alpaca_option_avoids_multi_month_backfill(monkeypatch, tmp_path):
    """_last_real_trade must probe length=2 first on Alpaca minute options so <60 prints never backfill 19 months."""
    expiry = date(2025, 10, 10)
    opt = _opt(629.0, expiry, "PUT")
    occ = _occ(629.0, expiry, "PUT")
    rows = {
        occ: [
            ("2025-09-10T14:15:00Z", 3.10, 3.15, 3.05, 3.12, 10),
            ("2025-09-10T14:25:00Z", 3.20, 3.25, 3.18, 3.22, 12),
            ("2025-09-10T14:30:00Z", 3.30, 3.35, 3.25, 3.32, 15),
        ]
    }
    source = _alpaca_source(monkeypatch, tmp_path / "lrt", start=datetime(2024, 2, 1), end=datetime(2025, 11, 1))
    client = _RecordingOptionClient(rows)
    source._option_client = client
    source._datetime = _NY_TZ.localize(datetime(2025, 9, 10, 10, 31))

    # First read loads from 2025-09-01 (only 3 prints in September, well under 60!).
    assert source.get_last_price(opt) == 3.32
    reqs_before = len(client.requests)

    broker = BacktestingBroker(data_source=source)
    broker._datetime = source._datetime
    ref = broker._last_real_trade(opt, Asset("USD", asset_type="forex"), before_now=True, allow_extend_history=False)

    assert ref is not None
    ts, price = ref
    assert price == pytest.approx(3.32)
    assert pd.Timestamp(ts).tz_convert("UTC") == pd.Timestamp("2025-09-10T14:30:00Z")
    assert len(client.requests) == reqs_before, (
        f"_last_real_trade triggered unnecessary multi-month backfill despite recent real trades: "
        f"{client.windows[reqs_before:]}"
    )


def test_backfill_skips_speculative_strikes_and_steps_back_progressively_with_parity(monkeypatch, tmp_path):
    """Backfill must exclude untouched speculative strikes and step back 90d first before querying 2024-02-01."""
    expiry = date(2025, 10, 17)
    target = _opt(600.0, expiry, "PUT")
    leaps_target = _opt(605.0, expiry, "PUT")
    speculative_strikes = [_opt(float(k), expiry, "PUT") for k in range(500, 560, 5)]  # 12 untouched empty strikes

    rows = {
        # target printed 45 days before lookup (inside 90d step-back, NOT in Sept 2025).
        _occ(600.0, expiry, "PUT"): [("2025-07-25T15:00:00Z", 8.10, 8.20, 8.00, 8.15, 5)],
        # leaps_target printed 14 months before lookup (outside 90d step-back -> must still be found!).
        _occ(605.0, expiry, "PUT"): [("2024-07-15T15:00:00Z", 14.00, 14.50, 13.90, 14.25, 2)],
    }

    source = _alpaca_source(monkeypatch, tmp_path / "bf", start=datetime(2024, 2, 1), end=datetime(2025, 11, 1))
    client = _RecordingOptionClient(rows)
    source._option_client = client
    source._datetime = _NY_TZ.localize(datetime(2025, 9, 10, 11, 0))

    # Simulate a speculative batch (like a scan prefetch) containing target + 12 untouched strikes.
    source.prefetch_option_bars([target, *speculative_strikes], until=source._datetime, speculative=True)
    reqs_after_prefetch = len(client.requests)

    # Reading target (empty in Sept) must backfill ONLY target (not the 12 speculative strikes!),
    # and find the July print via the 90-day step-back WITHOUT ever querying back to 2024-02-01!
    price = source.get_last_price(target)
    assert price == pytest.approx(8.15)
    backfill_windows = client.windows[reqs_after_prefetch:]
    assert len(backfill_windows) == 1, f"Expected single 90d step-back request, got {backfill_windows}"
    syms, win_start, _win_end = backfill_windows[0]
    assert list(syms) == [_occ(600.0, expiry, "PUT")], f"Speculative strikes leaked into backfill: {syms}"
    assert win_start >= pd.Timestamp("2025-05-01T00:00:00Z"), (
        f"Progressive step-back jumped too far back ({win_start}); should step back ~90d first"
    )

    # Parity check: a LEAPS option whose last print was >90 days earlier MUST still fall back
    # to data_datetime_start and return the exact same price!
    assert source.get_last_price(leaps_target) == pytest.approx(14.25)


def test_expired_option_eviction_prevents_unbounded_data_store_memory_growth(monkeypatch, tmp_path):
    """Multi-year option backtests must evict options >5 days past expiry to prevent 4 GB OOM kills."""
    source = _alpaca_source(monkeypatch, tmp_path / "evict", start=datetime(2024, 2, 1), end=datetime(2026, 6, 1))
    rows: dict[str, list[tuple]] = {}
    expiries = [date(2024, 3, 1) + timedelta(days=7 * i) for i in range(90)]
    for exp in expiries:
        ts_day = exp - timedelta(days=3)
        for strike in (500.0, 495.0):
            rows[_occ(strike, exp, "PUT")] = [(f"{ts_day.isoformat()}T15:00:00Z", 2.0, 2.1, 1.9, 2.05, 10)]
    source._option_client = _RecordingOptionClient(rows)

    max_store_size = 0
    for exp in expiries:
        sim_day = exp - timedelta(days=2)
        source._datetime = _NY_TZ.localize(datetime(sim_day.year, sim_day.month, sim_day.day, 11, 0))
        assert source.get_last_price(_opt(500.0, exp, "PUT")) == pytest.approx(2.05)
        assert source.get_last_price(_opt(495.0, exp, "PUT")) == pytest.approx(2.05)
        max_store_size = max(max_store_size, len(source._data_store))

    # Without eviction, 90 expiries x 2 legs = 180+ entries growing forever.
    # With expired option eviction, _data_store stays tightly bounded.
    assert max_store_size <= 140, f"Expired options were not evicted; _data_store grew to {max_store_size} entries"
    # Final store should hold only recent/unexpired options, not the March 2024 contracts.
    assert len(source._data_store) < 30, (
        f"Expected expired options evicted at end of run, found {len(source._data_store)}"
    )


def test_option_bar_bundle_byte_cap_async_publish_and_warmer_window_alignment(monkeypatch, tmp_path):
    """option_bar_bundle enforces byte budget, publishes asynchronously, and aligns warmer mid-month starts."""
    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    option_bar_bundle.clear_memory_cache()

    # 1. Byte cap check: 100 KB limit must evict older bundles instead of retaining 32 large frames.
    monkeypatch.setenv("LUMIBOT_OPTION_BUNDLE_MEMORY_MB", "0.05")
    for m in range(1, 7):
        idx = pd.date_range(f"2025-0{m}-10 13:30:00+00:00", periods=400, freq="1min", tz="UTC")
        df = pd.DataFrame({"open": 2.0, "high": 2.1, "low": 1.9, "close": 2.05, "volume": 10}, index=idx)
        option_bar_bundle.write_bundle(
            root="SPY",
            expiry_month=f"2025-0{m}",
            timestep="1minute",
            frames={f"SPY250{m}18P00550000": df},
            coverage_start=datetime(2025, m, 1, tzinfo=timezone.utc),
            coverage_end=datetime(2025, m, 19, tzinfo=timezone.utc),
            cache_root=tmp_path,
        )
        option_bar_bundle.read_bundle_symbols(
            root="SPY", expiry_month=f"2025-0{m}", timestep="1minute",
            symbols=[f"SPY250{m}18P00550000"], cache_root=tmp_path,
        )
    assert len(option_bar_bundle._MEMORY_CACHE) <= 2, (
        f"Expected byte-capped bundle cache to evict old bundles, kept {len(option_bar_bundle._MEMORY_CACHE)}"
    )
    monkeypatch.delenv("LUMIBOT_OPTION_BUNDLE_MEMORY_MB", raising=False)

    # 2. Async remote bundle publish must never block the main simulation loop.
    uploaded = []

    class SlowBundleRemote:
        enabled = True
        mode = "s3_readwrite"

        def ensure_local_file(self, _path):
            return False

        def on_local_update(self, path):
            time.sleep(1.2)
            uploaded.append(path)

    monkeypatch.setattr(option_bar_bundle, "_get_remote_cache", lambda: SlowBundleRemote())
    idx = pd.date_range("2025-03-05 14:30:00+00:00", periods=5, freq="1min", tz="UTC")
    sample = pd.DataFrame({"open": 3.0, "high": 3.1, "low": 2.9, "close": 3.05, "volume": 15}, index=idx)
    t0 = time.perf_counter()
    option_bar_bundle.write_bundle(
        root="SPY",
        expiry_month="2025-04",
        timestep="1minute",
        frames={"SPY250404P00560000": sample},
        coverage_start=datetime(2025, 2, 20, tzinfo=timezone.utc),
        coverage_end=datetime(2025, 4, 5, tzinfo=timezone.utc),
        cache_root=tmp_path,
        publish_remote=True,
        async_publish=True,
    )
    elapsed = time.perf_counter() - t0
    assert elapsed < 0.8, f"async_publish blocked caller for {elapsed:.2f}s waiting on S3 PUT"
    flushed = option_bar_bundle.flush_option_bundle_writes(timeout=5.0)
    assert flushed is True
    assert len(uploaded) == 1

    # 3. Warmer mid-month coverage alignment: bundle warmed from 2025-02-20..2025-04-05 (45d before
    #    2025-04-04 expiry). Entry on 2025-03-06 has (until - 7d = Feb 27), whose month_start would
    #    be Feb 1 (BEFORE Feb 20!). AlpacaBacktesting must align loaded_from to Feb 20 and hit the
    #    bundle with ZERO provider calls!
    monkeypatch.setattr(option_bar_bundle, "_get_remote_cache", lambda: None)
    source = _alpaca_source(monkeypatch, tmp_path / "alpaca_src", start=datetime(2024, 2, 1), end=datetime(2025, 6, 1))
    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    client = _RecordingOptionClient({})
    source._option_client = client
    source._datetime = _NY_TZ.localize(datetime(2025, 3, 6, 10, 30))
    opt = _opt(560.0, date(2025, 4, 4), "PUT")
    price = source.get_last_price(opt)
    assert price == pytest.approx(3.05)
    assert client.requests == [], f"Expected 100% expired bundle hit without Alpaca call, got {client.requests}"


def test_shared_bar_cache_conditional_put_and_dead_legacy_scope_cutoff(monkeypatch, tmp_path):
    """save() uses IfNoneMatch='*' (0 extra GETs) with 412 race merge; dead legacy scopes cut off."""
    for env_name in ("LUMIBOT_SHARED_BARS", "LUMIBOT_SHARED_BARS_SCOPE", "LUMIBOT_SHARED_BARS_SETTLE_MINUTES"):
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    sbc._reset_process_memory()
    sbc.reset_run_stats()

    class ConditionalS3:
        def __init__(self):
            self.objects: dict[str, bytes] = {}
            self.gets: list[str] = []
            self.puts: list[tuple[str, str | None]] = []
            self.lock = threading.Lock()
            self.inject_race_once = False

        def get_object(self, Bucket, Key):  # noqa: N803
            with self.lock:
                self.gets.append(Key)
                if Key not in self.objects:
                    raise FileNotFoundError(Key)
                body = self.objects[Key]

            class Body:
                def read(self_inner):
                    return body

            return {"Body": Body()}

        def put_object(self, Bucket, Key, Body, IfNoneMatch=None):  # noqa: N803
            with self.lock:
                self.puts.append((Key, IfNoneMatch))
                if IfNoneMatch == "*" and (Key in self.objects or self.inject_race_once):
                    self.inject_race_once = False

                    class PreconditionFailed(Exception):
                        response = {
                            "Error": {"Code": "PreconditionFailed"},
                            "ResponseMetadata": {"HTTPStatusCode": 412},
                        }

                    raise PreconditionFailed("412 PreconditionFailed")
                self.objects[Key] = Body

    remote = ConditionalS3()
    manager = backtest_cache.BacktestCacheManager(
        backtest_cache.BacktestCacheSettings(
            backend="s3",
            mode=backtest_cache.CacheMode.S3_READWRITE,
            bucket="synthetic",
            prefix="env/cache",
            region="us-east-1",
            version="v44",
        ),
        client_factory=lambda _: remote,
    )
    from lumibot.tools import parquet_series_cache

    monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: manager)

    # 1. Conditional PUT skips redundant GET before PUT after a load() 404 miss.
    now = pd.Timestamp("2026-04-01T00:00:00Z")
    idx = pd.date_range("2026-03-02 14:30:00+00:00", periods=3, freq="1min", tz="UTC")
    bars_df = pd.DataFrame({"open": 1.0, "high": 1.1, "low": 0.9, "close": 1.05, "volume": 5}, index=idx)
    item = sbc.BarSeries.make(
        "alpaca", "SPY260320P00500000", "1minute", scope=sbc.shared_scope("alpaca"), adjusted=False
    )
    sbc.read_bars(item, "2026-03-02", "2026-03-03", lambda _a, _b: bars_df, now=now)
    sbc.flush_shared_bar_writes(5.0)
    assert len(remote.gets) == 1, f"Expected 1 GET (from load only, 0 in save), got {len(remote.gets)}"
    assert remote.puts[0][1] == "*", f"Expected conditional IfNoneMatch='*' PUT, got {remote.puts}"

    # 1b. Concurrent-writer 412 PreconditionFailed falls back safely to GET + merge + PUT.
    remote.gets.clear()
    remote.puts.clear()
    remote.inject_race_once = True
    idx_race = pd.date_range("2026-03-04 14:30:00+00:00", periods=2, freq="1min", tz="UTC")
    bars_race = pd.DataFrame({"open": 2.0, "high": 2.1, "low": 1.9, "close": 2.05, "volume": 7}, index=idx_race)
    item_race = sbc.BarSeries.make(
        "alpaca", "SPY260320P00505000", "1minute", scope=sbc.shared_scope("alpaca"), adjusted=False
    )
    sbc.read_bars(item_race, "2026-03-04", "2026-03-05", lambda _a, _b: bars_race, now=now)
    sbc.flush_shared_bar_writes(5.0)
    assert len(remote.puts) == 2 and remote.puts[0][1] == "*" and remote.puts[1][1] is None, (
        f"Expected 412 conditional PUT to retry with GET + unconditional PUT, got {remote.puts}"
    )

    # 2. Dead legacy scope cutoff: 60 misses across distinct contracts with a dead legacy_scope
    #    must stop probing that legacy_scope after threshold (<= 35 legacy GETs, not 60!).
    remote.gets.clear()
    dead_legacy = sbc.credential_scope("alpaca", "dead-api-key-never-written")
    items = [
        sbc.BarSeries.make(
            "alpaca", f"SPY260320P{500 + i:05d}000", "1minute",
            scope=sbc.shared_scope("alpaca"), legacy_scopes=(dead_legacy,), adjusted=False,
        )
        for i in range(60)
    ]
    sbc.read_bars_many(
        items, "2026-03-02", "2026-03-03",
        lambda members, _a, _b: {m: None for m in members},
        now=now,
    )
    sbc.flush_shared_bar_writes(5.0)
    # 60 shared GETs + at most ~32-40 legacy GETs before dead-scope cutoff (NOT 120 GETs!).
    assert len(remote.gets) <= 100, (
        f"Dead legacy scope was not cut off; issued {len(remote.gets)} GETs for 60 contracts (expected <= 100)"
    )

    # 3. Local legacy partitions on disk MUST still be read even after the remote-probe cutoff!
    local_item = sbc.BarSeries.make(
        "alpaca", "SPY260320P00777000", "1minute",
        scope=sbc.shared_scope("alpaca"), legacy_scopes=(dead_legacy,), adjusted=False,
    )
    local_legacy = local_item.legacy[0]
    local_idx = pd.date_range("2026-03-02 14:30:00+00:00", periods=2, freq="1min", tz="UTC")
    local_df = pd.DataFrame({"open": 3.0, "high": 3.2, "low": 2.9, "close": 3.1, "volume": 11}, index=local_idx)
    # Seed a local-only legacy partition on disk (bypassing remote S3).
    orig_getter = parquet_series_cache.get_backtest_cache
    monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: None)
    sbc.read_bars(local_legacy, "2026-03-02", "2026-03-03", lambda _a, _b: local_df, now=now)
    sbc.flush_shared_bar_writes(5.0)
    sbc._reset_process_memory()
    monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", orig_getter)
    # Re-trigger dead-scope cutoff for remote probes, then read local_item: must adopt local file
    # WITHOUT issuing a remote GET for the dead legacy scope!
    sbc._Store._legacy_miss_counts[("alpaca", dead_legacy)] = sbc._Store.LEGACY_SCOPE_MAX_CONSECUTIVE_MISSES
    remote.gets.clear()
    got = sbc.read_bars(
        local_item, "2026-03-02", "2026-03-03",
        lambda _a, _b: (_ for _ in ()).throw(AssertionError("provider should not be called when local legacy exists")),
        now=now,
    )
    assert got is not None and len(got) == 2
    assert got["close"].iloc[-1] == pytest.approx(3.1)
    assert all(dead_legacy not in k for k in remote.gets), f"Dead scope probed remotely: {remote.gets}"


def test_alpaca_progressive_backfill_continues_until_requested_bar_count_met(monkeypatch, tmp_path):
    """Progressive 90-day backfill must keep stepping when the first step returns < length bars."""
    opt = _opt(550.0, date(2025, 9, 19), "PUT")
    occ = _occ(550.0, date(2025, 9, 19), "PUT")
    # Two historical prints: Jul 15 2024 (outside first 90d step) and Jul 25 2025 (inside first 90d step).
    bars_by_occ = {
        occ: [
            ("2024-07-15T14:30:00Z", 1.20, 1.30, 1.15, 1.25, 10),
            ("2025-07-25T14:30:00Z", 2.40, 2.60, 2.35, 2.50, 12),
        ]
    }
    source = _alpaca_source(monkeypatch, tmp_path, start=datetime(2024, 2, 1), end=datetime(2025, 10, 1))
    client = _RecordingOptionClient(bars_by_occ)
    source._option_client = client
    source._datetime = _NY_TZ.localize(datetime(2025, 9, 10, 11, 0))

    # First read loads from Sep 1 2025 (0 bars) and records loaded_from=Sep 1 2025.
    # Requesting length=2 bars must step through Jun-Sep 2025 (1 bar) AND continue back to Feb 2024
    # to return BOTH prints (Jul 2024 and Jul 2025).
    bars = source.get_historical_prices(opt, 2, timestep="minute")
    assert bars is not None and len(bars.df) == 2, f"Expected 2 bars across multi-step backfill, got {bars}"
    assert list(bars.df["close"]) == pytest.approx([1.25, 2.50])


def test_option_bar_bundle_budget_single_entry_pending_cap_and_concurrent_read_write(monkeypatch, tmp_path):
    """Verify option_bar_bundle memory budget on single entry, bounded async pending bytes,
    daemon uploader threads, and generation safety against overlapping read/write.
    """
    from lumibot.tools import option_bar_bundle as obb

    obb.clear_memory_cache()

    def _mk_frame(ts_str: str, close: float, n: int = 1) -> pd.DataFrame:
        idx = pd.date_range(ts_str, periods=n, freq="1min", tz="UTC")
        return pd.DataFrame(
            {"open": close, "high": close, "low": close, "close": close, "volume": 1},
            index=idx,
        )

    # 1. Single oversized entry & zero budget must never be retained in _MEMORY_CACHE.
    monkeypatch.setenv("LUMIBOT_OPTION_BUNDLE_MEMORY_MB", "0.001")  # ~1,048 bytes
    dest = obb.write_bundle(
        root="SPY", expiry_month="2025-04", timestep="1minute",
        frames={"SPY250404P00500000": _mk_frame("2025-03-01T14:30:00Z", 2.0, n=500)},
        cache_root=tmp_path,
    )
    obb._read_bundle_raw(dest)
    assert obb._MEMORY_BYTES == 0 and len(obb._MEMORY_CACHE) == 0

    monkeypatch.setenv("LUMIBOT_OPTION_BUNDLE_MEMORY_MB", "0")
    obb._read_bundle_raw(dest)
    assert obb._MEMORY_BYTES == 0 and len(obb._MEMORY_CACHE) == 0
    monkeypatch.setenv("LUMIBOT_OPTION_BUNDLE_MEMORY_MB", "64")

    # 2. Overlapping write during read must NOT cache stale table A under B's file signature (A, B, C preserved).
    obb.clear_memory_cache()
    dest2 = obb.write_bundle(
        root="QQQ", expiry_month="2025-04", timestep="1minute",
        frames={"QQQ250404P00400000": _mk_frame("2025-03-01T14:30:00Z", 1.0)},
        cache_root=tmp_path,
    )
    import pyarrow.parquet as pq

    orig_read_table = pq.read_table
    injected = {"done": False}

    def overlapping_read(path, *a, **kw):
        tbl = orig_read_table(path, *a, **kw)
        if not injected["done"] and path == dest2:
            injected["done"] = True
            # Concurrent writer replaces dest2 with A + B before reader publishes cache.
            obb.write_bundle(
                root="QQQ", expiry_month="2025-04", timestep="1minute",
                frames={"QQQ250404P00405000": _mk_frame("2025-03-01T14:31:00Z", 2.0)},
                cache_root=tmp_path,
            )
        return tbl

    monkeypatch.setattr(pq, "read_table", overlapping_read)
    df_read, _, _ = obb._read_bundle_raw(dest2)
    assert set(df_read["symbol"]) == {"QQQ250404P00400000", "QQQ250404P00405000"}
    monkeypatch.setattr(pq, "read_table", orig_read_table)
    # Subsequent write of C must retain A, B, and C.
    obb.write_bundle(
        root="QQQ", expiry_month="2025-04", timestep="1minute",
        frames={"QQQ250404P00410000": _mk_frame("2025-03-01T14:32:00Z", 3.0)},
        cache_root=tmp_path,
    )
    df_final, _, _ = obb._read_bundle_raw(dest2)
    assert set(df_final["symbol"]) == {"QQQ250404P00400000", "QQQ250404P00405000", "QQQ250404P00410000"}

    # 3. Bounded pending async writes + daemon threads.
    uploader = obb._BundleUploader(workers=1)
    monkeypatch.setenv("LUMIBOT_OPTION_BUNDLE_PENDING_MB", "0.002")  # ~2,097 bytes
    ran = []
    uploader.submit("k1", lambda: ran.append("big"), nbytes=10_000)
    # Oversized single job runs synchronously so pending_bytes never exceeds budget.
    assert ran == ["big"]
    assert uploader.pending_bytes == 0
    done_ev = threading.Event()
    uploader.submit("k2", lambda: (ran.append("small"), done_ev.set()), nbytes=512)
    assert done_ev.wait(5.0)
    assert uploader.flush(5.0)
    assert uploader.pending_bytes == 0
    assert all(t is None or t.daemon for t in uploader._threads)


def test_alpaca_csv_cached_expired_options_are_tracked_and_evicted(monkeypatch, tmp_path):
    """Expired option frames loaded from CSV cache without provider calls must register
    expirations and be evicted once past OPTION_STORE_EVICT_GRACE_DAYS.
    """
    source = _alpaca_source(monkeypatch, tmp_path, start=datetime(2025, 1, 1), end=datetime(2025, 6, 1))
    client = _RecordingOptionClient({})
    source._option_client = client
    source._datetime = _NY_TZ.localize(datetime(2025, 2, 10, 10, 0))
    quote = Asset("USD", asset_type="forex")
    opts = [_opt(500.0 + i, date(2025, 2, 14), "PUT") for i in range(30)]
    sample_idx = pd.date_range("2025-02-10 14:30:00+00:00", periods=2, freq="1min", tz="UTC")
    sample_df = pd.DataFrame(
        {"open": [1.0, 1.1], "high": [1.2, 1.2], "low": [0.9, 1.0], "close": [1.05, 1.15], "volume": [5, 6]},
        index=sample_idx,
    )

    def fake_csv_load(key):
        source._data_store[key] = sample_df.copy()
        return True

    monkeypatch.setattr(source, "_load_ohlcv_into_data_store", fake_csv_load)
    source.prefetch_option_bars(opts, quote, "minute", until=source._datetime)
    assert client.requests == []
    tracked_keys = list(source._option_expirations.keys())
    assert len(tracked_keys) == 30
    assert all(k in source._data_store for k in tracked_keys)

    # Advance past expiry + 5d grace -> eviction drops all 30 CSV-loaded expired frames.
    source._datetime = _NY_TZ.localize(datetime(2025, 2, 25, 10, 0))
    source._evict_expired_options()
    assert len(source._option_expirations) == 0
    assert all(k not in source._data_store for k in tracked_keys)


def test_option_bar_bundle_uploader_preserves_order_on_flush_timeout(monkeypatch):
    """When _flush_key times out on an oversized write, the newer write must queue behind the
    older queued write rather than executing out of order and later being overwritten.
    """
    from lumibot.tools import option_bar_bundle as obb

    uploader = obb._BundleUploader(workers=1)
    monkeypatch.setenv("LUMIBOT_OPTION_BUNDLE_PENDING_MB", "0.002")  # ~2,097 bytes
    gate = threading.Event()
    started = threading.Event()
    order: list[str] = []

    def older_job():
        started.set()
        gate.wait(5.0)
        order.append("older")

    uploader.submit("same-path", older_job, nbytes=256)
    assert started.wait(5.0)
    # Simulate _flush_key timeout returning False while older_job is still in flight.
    monkeypatch.setattr(uploader, "_flush_key", lambda *_a, **_k: False)
    uploader.submit("same-path", lambda: order.append("newer"), nbytes=50_000)
    gate.set()
    assert uploader.flush(5.0)
    assert order == ["older", "newer"], f"Out-of-order write execution detected: {order}"
