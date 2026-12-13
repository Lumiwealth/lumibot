"""Unified live-streaming-safe Alpaca option-chain S3 bundling tests.

Covers:
- Live pure-unsettled reads bypassing cache completely (0 cache reads, 0 cache writes)
- Live mixed settled + unsettled reads (settled prefix bundled, live tail always fresh, never cached)
- Explicit refresh=True, limit, and sort bypasses
- Expired & active OCC options bundled for single-leg, vertical spread, and 4-leg Iron Condor (daily & minute)
- Active confirmed_empty 24h guard (EMPTY_SETTLE) and clearing when a real print arrives
- Legacy per-contract bars/v2/alpaca/ read-only adoption without new per-contract S3 PUTs
- Coalescing deferred background bundle uploads (rapid single-contract writes -> 1 S3 PUT)
- Concurrent remote-merge preserving strikes from both writers & unchanged-content skip (0 S3 PUTs)
- Disjoint coverage intervals without bridging gaps + 4.6.125 backward-compatible lumibot_coverage
- Strict OHLCV validation raising InvalidBars with zero cache writes
- shared_bar_cache confirmedEmpty coalescing (90 -> 1), unchanged remote skip, allow_remote_put hook,
  persist=False read-only mode, and Stock/Crypto normal persistence.
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pyarrow.parquet as pq
import pytest
from alpaca.data.requests import CryptoBarsRequest, OptionBarsRequest, StockBarsRequest
from alpaca.data.timeframe import TimeFrame

from lumibot import constants
from lumibot.data_sources.exceptions import InvalidBars
from lumibot.tools import backtest_cache, option_bar_bundle, parquet_series_cache, shared_bar_cache
from lumibot.tools.alpaca_history import fetch_alpaca_bars
from lumibot.tools.backtest_cache import BacktestCacheManager, BacktestCacheSettings, CacheMode


class InMemoryS3Client:
    """In-memory S3 double supporting both get/put_object and download/upload_file with call counters."""

    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.puts: list[str] = []
        self.gets: list[str] = []
        self._lock = threading.Lock()

    def get_object(self, Bucket, Key):  # noqa: N803
        with self._lock:
            self.gets.append(Key)
            if Key not in self.objects:
                raise FileNotFoundError(Key)
            body = self.objects[Key]

        class _Body:
            def read(self_inner, amt=None):
                if amt is None:
                    return body
                if getattr(self_inner, "_done", False):
                    return b""
                self_inner._done = True
                return body

            def close(self_inner):
                pass

        return {"Body": _Body(), "ContentLength": len(body)}

    def put_object(self, Bucket, Key, Body, **_kwargs):  # noqa: N803
        with self._lock:
            self.puts.append(Key)
            self.objects[Key] = bytes(Body)
        return {"ETag": f'"{len(Body)}"'}

    def download_file(self, bucket, key, path):
        with self._lock:
            self.gets.append(key)
            if key not in self.objects:
                raise FileNotFoundError(key)
            body = self.objects[key]
        Path(path).write_bytes(body)

    def upload_file(self, path, bucket, key):
        body = Path(path).read_bytes()
        with self._lock:
            self.puts.append(key)
            self.objects[key] = body


def _configure_env(monkeypatch, root: Path, remote_client: InMemoryS3Client | None = None, *, allow_remote_put=None):
    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(root))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(root))
    monkeypatch.delenv("LUMIBOT_SHARED_BARS", raising=False)
    monkeypatch.delenv("LUMIBOT_SHARED_BARS_SETTLE_MINUTES", raising=False)
    shared_bar_cache._reset_process_memory()
    option_bar_bundle.clear_memory_cache()
    if remote_client is None:
        manager = BacktestCacheManager(None)
    else:
        manager = BacktestCacheManager(
            BacktestCacheSettings(
                backend="s3",
                mode=CacheMode.S3_READWRITE,
                bucket="synthetic-test-bucket",
                prefix="test/cache",
                region="us-east-1",
                version="v1",
            ),
            client_factory=lambda _: remote_client,
        )
        if allow_remote_put is not None:
            manager.allow_remote_put = allow_remote_put
    monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: manager)
    monkeypatch.setattr(backtest_cache, "get_backtest_cache", lambda: manager)
    return manager


def _make_bars(timestamps, base_price: float = 5.0, symbols=("SPY251017C00580000",)) -> pd.DataFrame:
    idx = pd.DatetimeIndex(timestamps, tz="UTC") if pd.DatetimeIndex(timestamps).tz is None else pd.DatetimeIndex(timestamps).tz_convert("UTC")
    pieces = []
    for offset, sym in enumerate(symbols):
        p = base_price + offset * 0.5
        df = pd.DataFrame(
            {
                "open": [p + i * 0.01 for i in range(len(idx))],
                "high": [p + 0.25 + i * 0.01 for i in range(len(idx))],
                "low": [max(0.05, p - 0.25 + i * 0.01) for i in range(len(idx))],
                "close": [p + 0.1 + i * 0.01 for i in range(len(idx))],
                "volume": [10.0 + i for i in range(len(idx))],
            },
            index=idx,
        )
        df.index.name = "timestamp"
        pieces.append(pd.concat([df], keys=[sym], names=["symbol", "timestamp"]))
    return pd.concat(pieces).sort_index()


def _make_client():
    return SimpleNamespace(_api_key="synthetic-alpaca-key", _oauth_token=None)


def _window_provider(full_df: pd.DataFrame, calls: list):
    def _method(req):
        raw_syms = req.symbol_or_symbols
        syms = [raw_syms] if isinstance(raw_syms, str) else list(raw_syms)
        s = pd.Timestamp(req.start)
        e = pd.Timestamp(req.end)
        s = s.tz_localize("UTC") if s.tzinfo is None else s.tz_convert("UTC")
        e = e.tz_localize("UTC") if e.tzinfo is None else e.tz_convert("UTC")
        calls.append((tuple(syms), s, e))
        if full_df.empty:
            return SimpleNamespace(df=full_df.copy())
        idx_syms = full_df.index.get_level_values(0)
        idx_ts = full_df.index.get_level_values(1)
        mask = idx_syms.isin(syms) & (idx_ts >= s) & (idx_ts <= e)
        return SimpleNamespace(df=full_df.loc[mask].copy())

    return _method


# --------------------------------------------------------------------------- 1. Live streaming safety


def test_live_pure_unsettled_option_read_bypasses_all_caches(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "live", remote)
    sym = "SPY261218C00600000"
    now = datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc)
    # Settle cutoff for 1minute is 14:44Z; req_start=14:50Z is purely unsettled.
    req = OptionBarsRequest(
        symbol_or_symbols=[sym],
        start=datetime(2026, 6, 15, 14, 50, tzinfo=timezone.utc),
        end=now,
        timeframe=TimeFrame.Minute,
    )
    price = [4.0]
    calls = []

    def live_provider(r):
        calls.append(r)
        df = _make_bars([datetime(2026, 6, 15, 14, 55, tzinfo=timezone.utc), now], base_price=price[0], symbols=[sym])
        price[0] += 1.0
        return SimpleNamespace(df=df)

    first = fetch_alpaca_bars(_make_client(), req, live_provider, now=now).df
    second = fetch_alpaca_bars(_make_client(), req, live_provider, now=now).df
    shared_bar_cache.flush_shared_bar_writes(10)

    assert len(calls) == 2
    assert first.xs(sym)["close"].iloc[-1] != second.xs(sym)["close"].iloc[-1]
    assert remote.gets == []
    assert remote.puts == []
    assert list(tmp_path.rglob("*.parquet")) == []


def test_live_mixed_settled_and_unsettled_option_read_serves_settled_from_bundle_and_fetches_live_tail(
    tmp_path, monkeypatch
):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "mixed", remote)
    sym = "SPY261218C00600000"
    now = datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc)
    # 1minute settled cutoff = 14:44Z.
    settled_ts = pd.date_range("2026-06-15 13:30:00+00:00", "2026-06-15 14:44:00+00:00", freq="1min")
    live_ts = pd.date_range("2026-06-15 14:45:00+00:00", "2026-06-15 15:00:00+00:00", freq="1min")
    settled_df = _make_bars(settled_ts, base_price=5.0, symbols=[sym])
    live_price = [6.0]
    calls = []

    def provider(r):
        s = pd.Timestamp(r.start).tz_convert("UTC")
        e = pd.Timestamp(r.end).tz_convert("UTC")
        calls.append((s, e))
        live_df = _make_bars(live_ts, base_price=live_price[0], symbols=[sym])
        combined = pd.concat([settled_df, live_df]).sort_index()
        ts = combined.index.get_level_values(1)
        return SimpleNamespace(df=combined[(ts >= s) & (ts <= e)].copy())

    req = OptionBarsRequest(
        symbol_or_symbols=[sym],
        start=datetime(2026, 6, 15, 13, 30, tzinfo=timezone.utc),
        end=now,
        timeframe=TimeFrame.Minute,
    )
    first = fetch_alpaca_bars(_make_client(), req, provider, now=now).df
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]

    # Second call with live price bumped: settled prefix MUST come from bundle, only tail fetched fresh.
    live_price[0] = 9.0
    calls_before = len(calls)
    second = fetch_alpaca_bars(_make_client(), req, provider, now=now).df
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]

    new_calls = calls[calls_before:]
    assert len(new_calls) == 1
    assert new_calls[0][0] >= pd.Timestamp("2026-06-15 14:44:00+00:00")
    assert first.xs(sym)["close"].loc[pd.Timestamp("2026-06-15 15:00:00+00:00")] == pytest.approx(6.25)
    assert second.xs(sym)["close"].loc[pd.Timestamp("2026-06-15 15:00:00+00:00")] == pytest.approx(9.25)
    assert second.xs(sym)["close"].loc[pd.Timestamp("2026-06-15 13:30:00+00:00")] == pytest.approx(5.10)

    # Verify zero per-contract S3 files and zero unsettled bars (>14:44Z) written into bundle!
    assert all("option_bundles" in k for k in remote.objects)
    assert not any("bars/v2/" in k for k in remote.objects)
    bundle_files = list((tmp_path / "mixed").rglob("*.parquet"))
    assert len(bundle_files) == 1
    stored = pd.read_parquet(bundle_files[0])
    assert pd.to_datetime(stored["timestamp"], utc=True).max() <= pd.Timestamp("2026-06-15 14:44:00+00:00")


def test_refresh_limit_and_sort_bypasses_always_fetch_live_and_never_write_per_contract(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "bypass", remote)
    sym = "SPY261218C00600000"
    now = datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc)
    settled_ts = pd.date_range("2026-06-15 13:30:00+00:00", "2026-06-15 14:40:00+00:00", freq="5min")
    live_ts = pd.date_range("2026-06-15 14:45:00+00:00", "2026-06-15 15:00:00+00:00", freq="5min")
    calls = []

    def provider(r):
        calls.append(r)
        df = _make_bars(list(settled_ts) + list(live_ts), base_price=5.0 + len(calls), symbols=[sym])
        return SimpleNamespace(df=df)

    base_req = OptionBarsRequest(
        symbol_or_symbols=[sym],
        start=datetime(2026, 6, 15, 13, 30, tzinfo=timezone.utc),
        end=now,
        timeframe=TimeFrame.Minute,
    )
    # refresh=True always calls provider, caches ONLY settled slice into bundle (0 bars/v2/ files).
    r1 = fetch_alpaca_bars(_make_client(), base_req, provider, now=now, refresh=True).df
    r2 = fetch_alpaca_bars(_make_client(), base_req, provider, now=now, refresh=True).df
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert len(calls) == 2
    assert r2.xs(sym)["close"].iloc[-1] > r1.xs(sym)["close"].iloc[-1]
    assert not any("bars/v2/" in k for k in remote.objects)
    bundle_file = next((tmp_path / "bypass").rglob("*.parquet"))
    stored = pd.read_parquet(bundle_file)
    assert pd.to_datetime(stored["timestamp"], utc=True).max() <= pd.Timestamp("2026-06-15 14:44:00+00:00")

    # limit and sort bypass completely.
    lim_req = OptionBarsRequest(
        symbol_or_symbols=[sym],
        start=datetime(2026, 6, 15, 13, 30, tzinfo=timezone.utc),
        end=datetime(2026, 6, 15, 14, 0, tzinfo=timezone.utc),
        timeframe=TimeFrame.Minute,
        limit=2,
    )
    sort_req = OptionBarsRequest(
        symbol_or_symbols=[sym],
        start=datetime(2026, 6, 15, 13, 30, tzinfo=timezone.utc),
        end=datetime(2026, 6, 15, 14, 0, tzinfo=timezone.utc),
        timeframe=TimeFrame.Minute,
        sort="desc",
    )
    fetch_alpaca_bars(_make_client(), lim_req, provider, now=now)
    fetch_alpaca_bars(_make_client(), sort_req, provider, now=now)
    assert len(calls) == 4


# --------------------------------------------------------------------------- 2. Expired & active bundling


@pytest.mark.parametrize(
    "symbols",
    [
        ["SPY251017C00580000"],  # single-leg (len == 1)
        ["SPY251017P00570000", "SPY251017P00575000"],  # 2-leg vertical spread
        [
            "SPY251017P00560000",
            "SPY251017P00570000",
            "SPY251017C00590000",
            "SPY251017C00600000",
        ],  # 4-leg Iron Condor
    ],
)
@pytest.mark.parametrize("timeframe", [TimeFrame.Day, TimeFrame.Minute])
def test_expired_options_single_spread_and_condor_bundle_with_zero_per_contract_writes(
    tmp_path, monkeypatch, symbols, timeframe
):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "expired", remote)
    now = datetime(2025, 11, 1, tzinfo=timezone.utc)
    if timeframe == TimeFrame.Day:
        ts = pd.date_range("2025-10-06", "2025-10-10", freq="D", tz="UTC")
        start = datetime(2025, 10, 6, tzinfo=timezone.utc)
        end = datetime(2025, 10, 10, tzinfo=timezone.utc)
    else:
        ts = pd.date_range("2025-10-10 13:30:00+00:00", periods=5, freq="1min")
        start = datetime(2025, 10, 10, 13, 30, tzinfo=timezone.utc)
        end = datetime(2025, 10, 10, 14, 0, tzinfo=timezone.utc)

    full_df = _make_bars(ts, base_price=4.0, symbols=symbols)
    calls = []
    req = OptionBarsRequest(symbol_or_symbols=symbols, start=start, end=end, timeframe=timeframe)

    first = fetch_alpaca_bars(_make_client(), req, _window_provider(full_df, calls), now=now).df
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert len(calls) == 1

    # Repeat read from warm bundle must produce byte-identical OHLCV with 0 provider calls.
    second = fetch_alpaca_bars(_make_client(), req, _window_provider(full_df, calls), now=now).df
    assert len(calls) == 1
    pd.testing.assert_frame_equal(first, second)

    # Exactly 1 bundled Parquet file locally and in S3; 0 per-contract bars/v2/alpaca/ files!
    local_parquets = list((tmp_path / "expired").rglob("*.parquet"))
    assert len(local_parquets) == 1
    assert "option_bundles" in str(local_parquets[0])
    assert len(remote.objects) == 1
    assert all("option_bundles" in k for k in remote.objects)
    assert not any("bars/v2/" in k for k in remote.objects)


def test_active_options_bundle_extends_forward_and_guards_empty_settle(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "active", remote)
    sym_liquid = "SPY270115C00600000"
    sym_thin_recent = "SPY270115C00750000"
    sym_thin_old = "SPY270115C00800000"
    now = datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc)

    # 1. Active liquid contract: settled backtest cached in bundle, rolling forward extends bundle.
    day1_ts = pd.date_range("2026-06-10 13:30:00+00:00", periods=3, freq="1min")
    day2_ts = pd.date_range("2026-06-11 13:30:00+00:00", periods=3, freq="1min")
    full_df = _make_bars(list(day1_ts) + list(day2_ts), base_price=12.0, symbols=[sym_liquid])
    calls = []

    req1 = OptionBarsRequest(
        symbol_or_symbols=[sym_liquid],
        start=datetime(2026, 6, 10, 13, 0, tzinfo=timezone.utc),
        end=datetime(2026, 6, 10, 15, 0, tzinfo=timezone.utc),
        timeframe=TimeFrame.Minute,
    )
    res1 = fetch_alpaca_bars(_make_client(), req1, _window_provider(full_df, calls), now=now).df
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert len(calls) == 1
    assert len(res1) == 3
    assert not any("bars/v2/" in k for k in remote.objects)

    # Repeat same range -> bundle hit, 0 provider calls.
    res1_warm = fetch_alpaca_bars(_make_client(), req1, _window_provider(full_df, calls), now=now).df
    assert len(calls) == 1
    pd.testing.assert_frame_equal(res1, res1_warm)

    # Roll req_end forward to June 11 -> fetches new bars and extends bundle.
    req2 = OptionBarsRequest(
        symbol_or_symbols=[sym_liquid],
        start=datetime(2026, 6, 10, 13, 0, tzinfo=timezone.utc),
        end=datetime(2026, 6, 11, 15, 0, tzinfo=timezone.utc),
        timeframe=TimeFrame.Minute,
    )
    res2 = fetch_alpaca_bars(_make_client(), req2, _window_provider(full_df, calls), now=now).df
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert len(calls) == 2
    assert len(res2) == 6
    res2_warm = fetch_alpaca_bars(_make_client(), req2, _window_provider(full_df, calls), now=now).df
    assert len(calls) == 2
    pd.testing.assert_frame_equal(res2, res2_warm)

    # 2. Thin active contract with 0 rows inside 24h (EMPTY_SETTLE) MUST NOT be hidden as confirmed_empty!
    empty_df = pd.DataFrame(
        columns=["open", "high", "low", "close", "volume"],
        index=pd.MultiIndex.from_arrays([[], []], names=["symbol", "timestamp"]),
    )
    recent_calls = []
    req_recent = OptionBarsRequest(
        symbol_or_symbols=[sym_thin_recent],
        start=datetime(2026, 6, 15, 13, 30, tzinfo=timezone.utc),
        end=datetime(2026, 6, 15, 14, 0, tzinfo=timezone.utc),  # settled (<14:44Z), but within 24h!
        timeframe=TimeFrame.Minute,
    )
    assert fetch_alpaca_bars(
        _make_client(), req_recent, _window_provider(empty_df, recent_calls), now=now, empty_ok=lambda _: True
    ).df.empty
    assert fetch_alpaca_bars(
        _make_client(), req_recent, _window_provider(empty_df, recent_calls), now=now, empty_ok=lambda _: True
    ).df.empty
    assert len(recent_calls) == 2, "active option within 24h must NOT be hidden as confirmed_empty"

    # 3. Active contract with 0 rows >24h old + empty_ok=True IS remembered for that closed range,
    #    and cleared once a real bar prints in a later window.
    old_calls = []
    req_old = OptionBarsRequest(
        symbol_or_symbols=[sym_thin_old],
        start=datetime(2026, 6, 1, 13, 30, tzinfo=timezone.utc),
        end=datetime(2026, 6, 5, 20, 0, tzinfo=timezone.utc),  # >24h before now (June 15)
        timeframe=TimeFrame.Minute,
    )
    assert fetch_alpaca_bars(
        _make_client(), req_old, _window_provider(empty_df, old_calls), now=now, empty_ok=lambda _: True
    ).df.empty
    assert fetch_alpaca_bars(
        _make_client(), req_old, _window_provider(empty_df, old_calls), now=now, empty_ok=lambda _: True
    ).df.empty
    assert len(old_calls) == 1, "closed range >24h old with empty_ok=True must be cached"

    # Now a real bar prints on June 10; querying June 1..June 11 fetches it and clears confirmed_empty.
    later_bar = _make_bars([datetime(2026, 6, 10, 14, 0, tzinfo=timezone.utc)], base_price=0.5, symbols=[sym_thin_old])
    req_later = OptionBarsRequest(
        symbol_or_symbols=[sym_thin_old],
        start=datetime(2026, 6, 1, 13, 30, tzinfo=timezone.utc),
        end=datetime(2026, 6, 11, 20, 0, tzinfo=timezone.utc),
        timeframe=TimeFrame.Minute,
    )
    got_later = fetch_alpaca_bars(
        _make_client(), req_later, _window_provider(later_bar, old_calls), now=now, empty_ok=lambda _: True
    ).df
    assert len(got_later) == 1
    assert len(old_calls) == 2
    # Repeat both ranges -> both hit bundle cleanly (0 new provider calls).
    got_later_warm = fetch_alpaca_bars(
        _make_client(), req_later, _window_provider(later_bar, old_calls), now=now, empty_ok=lambda _: True
    ).df
    assert len(old_calls) == 2
    pd.testing.assert_frame_equal(got_later, got_later_warm)
    assert fetch_alpaca_bars(
        _make_client(), req_old, _window_provider(later_bar, old_calls), now=now, empty_ok=lambda _: True
    ).df.empty
    assert len(old_calls) == 2


# --------------------------------------------------------------------------- 3. Legacy per-contract adoption


def test_legacy_per_contract_bars_v2_adopted_read_only_into_option_bundle(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    sym = "SPY251017C00580000"
    now = datetime(2025, 11, 1, tzinfo=timezone.utc)
    ts = pd.date_range("2025-10-10 13:30:00+00:00", periods=4, freq="1min")
    legacy_df = _make_bars(ts, base_price=7.5, symbols=[sym])

    # Pre-populate a legacy per-contract file in S3 under bars/v2/alpaca/.
    _configure_env(monkeypatch, tmp_path / "writer-old", remote)
    legacy_series = shared_bar_cache.BarSeries.make(
        "alpaca",
        sym,
        "1minute",
        scope=shared_bar_cache.shared_scope("alpaca"),
        adjusted=False,
        requestType="OptionBarsRequest",
        timeframe=str(TimeFrame.Minute),
        feed=None,
        adjustment=None,
        asof=None,
        currency=None,
    )
    shared_bar_cache.read_bars(
        legacy_series,
        datetime(2025, 10, 10, 13, 30, tzinfo=timezone.utc),
        datetime(2025, 10, 10, 14, 0, tzinfo=timezone.utc),
        lambda a, b: legacy_df.xs(sym),
        now=now,
    )
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert any("bars/v2/alpaca/" in k for k in remote.objects)
    remote.puts.clear()

    # Fresh container reads through fetch_alpaca_bars: must reuse legacy S3 with 0 Alpaca calls,
    # 0 new per-contract bars/v2/ S3 PUTs, and migrate into option_bar_bundle!
    _configure_env(monkeypatch, tmp_path / "reader-new", remote)
    req = OptionBarsRequest(
        symbol_or_symbols=[sym],
        start=datetime(2025, 10, 10, 13, 30, tzinfo=timezone.utc),
        end=datetime(2025, 10, 10, 14, 0, tzinfo=timezone.utc),
        timeframe=TimeFrame.Minute,
    )
    provider = Mock(side_effect=AssertionError("Alpaca must not be called when legacy S3 holds bars"))
    adopted = fetch_alpaca_bars(_make_client(), req, provider, now=now).df
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]

    assert provider.call_count == 0
    pd.testing.assert_frame_equal(adopted, legacy_df)
    assert not any("bars/v2/" in k for k in remote.puts), f"Must not write per-contract S3 PUTs: {remote.puts}"
    assert any("option_bundles" in k for k in remote.puts)

    # Third fresh container now hits option_bar_bundle directly!
    _configure_env(monkeypatch, tmp_path / "reader-third", remote)
    remote.gets.clear()
    remote.puts.clear()
    from_bundle = fetch_alpaca_bars(_make_client(), req, provider, now=now).df
    pd.testing.assert_frame_equal(from_bundle, legacy_df)
    assert all("option_bundles" in k for k in remote.gets)
    assert remote.puts == []


# --------------------------------------------------------------------------- 4. Coalescing, concurrency, unchanged skip


def test_rapid_sequential_single_contract_writes_coalesce_into_one_s3_put(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "coalesce", remote)
    ts = pd.date_range("2025-10-10 13:30:00+00:00", periods=3, freq="1min")
    cov_s = datetime(2025, 10, 1, tzinfo=timezone.utc)
    cov_e = datetime(2025, 10, 18, tzinfo=timezone.utc)

    strikes = [f"SPY251017C{580 + i * 5:05d}000" for i in range(10)]
    for i, sym in enumerate(strikes):
        df = _make_bars(ts, base_price=1.0 + i, symbols=[sym]).xs(sym)
        option_bar_bundle.write_bundle(
            root="SPY",
            expiry_month="2025-10",
            timestep="1minute",
            frames={sym: df},
            coverage_start=cov_s,
            coverage_end=cov_e,
            publish_remote=True,
            defer_remote=True,
        )

    assert option_bar_bundle.pending_option_bundle_writes() == 1
    res = option_bar_bundle.flush_option_bundle_writes(timeout=10.0)
    assert res["flushed"] is True
    assert res["pending"] == 0
    assert option_bar_bundle.pending_option_bundle_writes() == 0

    # All 10 rapid sequential writes coalesced into exactly 1 S3 PUT!
    assert len(remote.puts) == 1
    loaded, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2025-10", timestep="1minute", symbols=strikes, start=cov_s, end=cov_e
    )
    assert set(loaded.keys()) == set(strikes)


def test_concurrent_remote_merge_preserves_both_writers_and_unchanged_rewrite_skips_s3_put(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    ts = pd.date_range("2025-10-10 13:30:00+00:00", periods=3, freq="1min")
    cov_s = datetime(2025, 10, 1, tzinfo=timezone.utc)
    cov_e = datetime(2025, 10, 18, tzinfo=timezone.utc)
    c1 = "SPY251017C00580000"
    c2 = "SPY251017P00580000"
    df1 = _make_bars(ts, base_price=5.0, symbols=[c1]).xs(c1)
    df2 = _make_bars(ts, base_price=3.0, symbols=[c2]).xs(c2)

    # Writer A writes c1 and flushes to S3.
    _configure_env(monkeypatch, tmp_path / "writer-a", remote)
    option_bar_bundle.write_bundle(
        root="SPY", expiry_month="2025-10", timestep="1minute",
        frames={c1: df1}, coverage_start=cov_s, coverage_end=cov_e,
        publish_remote=True, defer_remote=False,
    )
    assert len(remote.puts) == 1

    # Rewriting identical c1 on Writer A must do 0 S3 PUTs!
    option_bar_bundle.write_bundle(
        root="SPY", expiry_month="2025-10", timestep="1minute",
        frames={c1: df1}, coverage_start=cov_s, coverage_end=cov_e,
        publish_remote=True, defer_remote=False,
    )
    assert len(remote.puts) == 1

    # Writer B (cold container, no local copy of c1) writes c2 -> remote-merge preserves BOTH c1 and c2!
    _configure_env(monkeypatch, tmp_path / "writer-b", remote)
    option_bar_bundle.write_bundle(
        root="SPY", expiry_month="2025-10", timestep="1minute",
        frames={c2: df2}, coverage_start=cov_s, coverage_end=cov_e,
        publish_remote=True, defer_remote=True,
    )
    assert option_bar_bundle.flush_option_bundle_writes(timeout=10.0)["flushed"]
    assert len(remote.puts) == 2

    # Writer C (cold container) rewrites identical c1 -> remote-merge sees remote already has c1 -> 0 S3 PUTs!
    _configure_env(monkeypatch, tmp_path / "writer-c", remote)
    option_bar_bundle.write_bundle(
        root="SPY", expiry_month="2025-10", timestep="1minute",
        frames={c1: df1}, coverage_start=cov_s, coverage_end=cov_e,
        publish_remote=True, defer_remote=True,
    )
    assert option_bar_bundle.flush_option_bundle_writes(timeout=10.0)["flushed"]
    assert len(remote.puts) == 2, "unchanged remote-merge must skip S3 PUT"

    # Fresh reader sees both c1 and c2 from S3!
    _configure_env(monkeypatch, tmp_path / "reader-d", remote)
    loaded, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2025-10", timestep="1minute",
        symbols=[c1, c2], start=cov_s, end=cov_e, use_remote_cache=True,
    )
    assert set(loaded.keys()) == {c1, c2}


# --------------------------------------------------------------------------- 5. Disjoint intervals & 4.6.125 compat


def test_disjoint_coverage_intervals_do_not_bridge_gaps_and_keep_46125_compatible_metadata(tmp_path):
    option_bar_bundle.clear_memory_cache()
    sym = "SPY261016C00580000"
    sym2 = "SPY261016P00580000"
    ts1 = pd.date_range("2026-01-05 14:00:00+00:00", periods=2, freq="1min")
    ts2 = pd.date_range("2026-03-05 14:00:00+00:00", periods=2, freq="1min")
    df1 = _make_bars(ts1, base_price=5.0, symbols=[sym]).xs(sym)
    df2 = _make_bars(ts2, base_price=6.0, symbols=[sym]).xs(sym)
    df_s2 = _make_bars(ts1, base_price=4.0, symbols=[sym2]).xs(sym2)

    # First interval: Jan 1..Jan 10 (9 days).
    option_bar_bundle.write_bundle(
        root="SPY", expiry_month="2026-10", timestep="1minute",
        frames={sym: df1, sym2: df_s2},
        symbol_coverage={
            sym: (datetime(2026, 1, 1, tzinfo=timezone.utc), datetime(2026, 1, 10, tzinfo=timezone.utc)),
            sym2: (datetime(2026, 1, 2, tzinfo=timezone.utc), datetime(2026, 1, 8, tzinfo=timezone.utc)),
        },
        cache_root=tmp_path,
    )
    # Second DISJOINT interval for sym: Mar 1..Mar 5 (4 days) -> leaves Feb unfetched!
    path = option_bar_bundle.write_bundle(
        root="SPY", expiry_month="2026-10", timestep="1minute",
        frames={sym: df2},
        coverage_start=datetime(2026, 3, 1, tzinfo=timezone.utc),
        coverage_end=datetime(2026, 3, 5, tzinfo=timezone.utc),
        cache_root=tmp_path,
    )

    # 1. Both Jan and Mar windows hit; unfetched middle gap (Feb) and spanning window (Jan..Mar) MUST MISS!
    hit_jan, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2026-10", timestep="1minute", symbols=[sym],
        start=datetime(2026, 1, 2, tzinfo=timezone.utc), end=datetime(2026, 1, 9, tzinfo=timezone.utc),
        cache_root=tmp_path,
    )
    hit_mar, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2026-10", timestep="1minute", symbols=[sym],
        start=datetime(2026, 3, 2, tzinfo=timezone.utc), end=datetime(2026, 3, 5, tzinfo=timezone.utc),
        cache_root=tmp_path,
    )
    miss_feb, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2026-10", timestep="1minute", symbols=[sym],
        start=datetime(2026, 2, 1, tzinfo=timezone.utc), end=datetime(2026, 2, 15, tzinfo=timezone.utc),
        cache_root=tmp_path,
    )
    miss_span, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2026-10", timestep="1minute", symbols=[sym],
        start=datetime(2026, 1, 5, tzinfo=timezone.utc), end=datetime(2026, 3, 4, tzinfo=timezone.utc),
        cache_root=tmp_path,
    )
    assert set(hit_jan.keys()) == {sym}
    assert set(hit_mar.keys()) == {sym}
    assert miss_feb == {}
    assert miss_span == {}

    # 2. Verify raw Parquet metadata is 100% compatible with older 4.6.125 readers!
    meta = pq.read_schema(path).metadata or {}
    legacy_cov = json.loads(meta[b"lumibot_coverage"].decode("utf-8"))
    full_cov = json.loads(meta[b"lumibot_coverage_intervals"].decode("utf-8"))
    assert len(full_cov[sym]) == 2
    # Exact 4.6.125 parser check: every value in lumibot_coverage MUST be a flat 2-string [s, e]
    # and MUST NOT bridge Jan 1..Mar 5!
    parsed_46125 = {}
    for k, bounds in legacy_cov.items():
        assert isinstance(bounds, list) and len(bounds) == 2
        assert isinstance(bounds[0], str) and isinstance(bounds[1], str)
        parsed_46125[k] = (pd.Timestamp(bounds[0]), pd.Timestamp(bounds[1]))
    assert set(parsed_46125.keys()) == {sym, sym2}
    # Widest contiguous interval for sym is Jan 1..Jan 10 (NOT Jan 1..Mar 5!).
    assert parsed_46125[sym] == (pd.Timestamp("2026-01-01T00:00:00+00:00"), pd.Timestamp("2026-01-10T00:00:00+00:00"))


# --------------------------------------------------------------------------- 6. InvalidBars guard


@pytest.mark.parametrize("mode", ["settled", "live_unsettled", "live_mixed_bad_tail", "refresh"])
def test_invalid_ohlcv_raises_invalid_bars_and_writes_nothing(tmp_path, monkeypatch, mode):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / mode, remote)
    sym = "SPY261218C00600000"
    now = datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc)

    if mode == "settled":
        req = OptionBarsRequest(
            symbol_or_symbols=[sym],
            start=datetime(2026, 6, 10, 13, 30, tzinfo=timezone.utc),
            end=datetime(2026, 6, 10, 14, 0, tzinfo=timezone.utc),
            timeframe=TimeFrame.Minute,
        )
        bad_ts = [datetime(2026, 6, 10, 13, 35, tzinfo=timezone.utc)]
        refresh = False
    elif mode == "live_unsettled":
        req = OptionBarsRequest(
            symbol_or_symbols=[sym],
            start=datetime(2026, 6, 15, 14, 50, tzinfo=timezone.utc),
            end=now,
            timeframe=TimeFrame.Minute,
        )
        bad_ts = [datetime(2026, 6, 15, 14, 55, tzinfo=timezone.utc)]
        refresh = False
    elif mode == "live_mixed_bad_tail":
        req = OptionBarsRequest(
            symbol_or_symbols=[sym],
            start=datetime(2026, 6, 15, 13, 30, tzinfo=timezone.utc),
            end=now,
            timeframe=TimeFrame.Minute,
        )
        bad_ts = [datetime(2026, 6, 15, 14, 55, tzinfo=timezone.utc)]
        refresh = False
    else:
        req = OptionBarsRequest(
            symbol_or_symbols=[sym],
            start=datetime(2026, 6, 10, 13, 30, tzinfo=timezone.utc),
            end=datetime(2026, 6, 10, 14, 0, tzinfo=timezone.utc),
            timeframe=TimeFrame.Minute,
        )
        bad_ts = [datetime(2026, 6, 10, 13, 35, tzinfo=timezone.utc)]
        refresh = True

    def provider(r):
        e = pd.Timestamp(r.end)
        e = e.tz_localize("UTC") if e.tzinfo is None else e.tz_convert("UTC")
        if mode == "live_mixed_bad_tail" and e <= pd.Timestamp("2026-06-15 14:44:00+00:00"):
            good = _make_bars([datetime(2026, 6, 15, 13, 35, tzinfo=timezone.utc)], base_price=5.0, symbols=[sym])
            return SimpleNamespace(df=good)
        bad = _make_bars(bad_ts, base_price=5.0, symbols=[sym])
        bad.iloc[0, bad.columns.get_loc("low")] = 999.0  # low > high -> invalid!
        return SimpleNamespace(df=bad)

    with pytest.raises(InvalidBars):
        fetch_alpaca_bars(_make_client(), req, provider, now=now, refresh=refresh)
    shared_bar_cache.flush_shared_bar_writes(10)
    assert list((tmp_path / mode).rglob("*.parquet")) == []
    assert remote.puts == []


# --------------------------------------------------------------------------- 7. shared_bar_cache upgrades


def test_shared_bar_cache_coalesces_90_adjacent_confirmed_empty_markers_to_one():
    base = pd.Timestamp("2025-01-01T00:00:00Z")
    # 90 adjacent permanent daily markers
    perm_markers = [
        {
            "start": base + pd.Timedelta(days=i),
            "endExclusive": base + pd.Timedelta(days=i + 1),
            "recordedAt": base + pd.Timedelta(days=200 + i),
            "provider": "alpaca",
            "symbol": "SPY250620C00600000",
            "timestep": "1minute",
            "reason": shared_bar_cache.EMPTY_REASON,
        }
        for i in range(90)
    ]
    merged_perm = shared_bar_cache._merge_markers(perm_markers[:45], perm_markers[45:], [])
    assert len(merged_perm) == 1
    assert merged_perm[0]["start"] == base
    assert merged_perm[0]["endExclusive"] == base + pd.Timedelta(days=90)
    assert merged_perm[0]["recordedAt"] == base + pd.Timedelta(days=289)  # max for permanent

    # Adjacent recent markers (< EMPTY_RECENT) keep min(recordedAt) so re-checks are never delayed!
    rec_base = pd.Timestamp("2026-06-01T00:00:00Z")
    recent_markers = [
        {
            "start": rec_base + pd.Timedelta(days=i),
            "endExclusive": rec_base + pd.Timedelta(days=i + 1),
            "recordedAt": rec_base + pd.Timedelta(days=5 + i),
            "provider": "alpaca",
            "symbol": "SPY260620C00600000",
            "timestep": "1minute",
            "reason": shared_bar_cache.EMPTY_REASON,
        }
        for i in range(5)
    ]
    merged_recent = shared_bar_cache._merge_markers(recent_markers[:2], recent_markers[2:], [])
    assert len(merged_recent) == 1
    assert merged_recent[0]["start"] == rec_base
    assert merged_recent[0]["endExclusive"] == rec_base + pd.Timedelta(days=5)
    assert merged_recent[0]["recordedAt"] == rec_base + pd.Timedelta(days=5)  # min for recent


def test_shared_bar_cache_skips_remote_put_when_merged_partition_equals_remote(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "unchanged", remote)
    series = shared_bar_cache.BarSeries.make("synthetic", "SPY", "1day", scope="s1", adjusted=False)
    idx = pd.date_range("2025-02-01", periods=5, freq="D", tz="UTC")
    df = pd.DataFrame({"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0}, index=idx)
    now = pd.Timestamp("2025-06-01T00:00:00Z")

    shared_bar_cache.read_bars(series, "2025-02-01", "2025-02-05", lambda a, b: df, now=now)
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert len(remote.puts) == 1

    # Force a second save of the exact same partition from a fresh process -> merged == remote -> 0 new PUTs!
    _configure_env(monkeypatch, tmp_path / "unchanged-2", remote)
    shared_bar_cache.read_bars(series, "2025-02-01", "2025-02-05", lambda a, b: df, now=now, refresh=True)
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert len(remote.puts) == 1, f"unchanged remote partition should skip _remote_put, got {remote.puts}"


def test_shared_bar_cache_allow_remote_put_false_skips_put_without_errors(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    blocked_paths = []

    def deny_all(path):
        blocked_paths.append(path)
        return False

    _configure_env(monkeypatch, tmp_path / "deny", remote, allow_remote_put=deny_all)
    shared_bar_cache.reset_run_stats()
    series = shared_bar_cache.BarSeries.make("synthetic", "AAPL", "1day", scope="s1", adjusted=False)
    idx = pd.date_range("2025-02-01", periods=3, freq="D", tz="UTC")
    df = pd.DataFrame({"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0}, index=idx)

    shared_bar_cache.read_bars(series, "2025-02-01", "2025-02-03", lambda a, b: df, now="2025-06-01")
    flushed = shared_bar_cache.flush_shared_bar_writes(10)
    snap = shared_bar_cache.run_stats_snapshot()

    assert flushed["flushed"] is True
    assert blocked_paths
    assert remote.puts == []
    assert snap["uploads"] == 0
    assert snap["upload_errors"] == 0


def test_shared_bar_cache_persist_false_reads_without_writing_and_stocks_crypto_still_persist(tmp_path, monkeypatch):
    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "persist", remote)
    now = datetime(2025, 6, 1, tzinfo=timezone.utc)
    ts = pd.date_range("2025-02-01", periods=3, freq="D", tz="UTC")

    # 1. persist=False writes nothing locally or remotely.
    s_ro = shared_bar_cache.BarSeries.make("synthetic", "RO_SYM", "1day", scope="s1", adjusted=True)
    ro_df = _make_bars(ts, base_price=50.0, symbols=["RO_SYM"]).xs("RO_SYM")
    out = shared_bar_cache.read_bars(s_ro, "2025-02-01", "2025-02-03", lambda a, b: ro_df, now=now, persist=False)
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert len(out) == 3
    assert list((tmp_path / "persist").rglob("*.parquet")) == []
    assert list((tmp_path / "persist").rglob("series.json")) == []
    assert remote.puts == []

    # 2. Stock & Crypto through fetch_alpaca_bars still persist normally under bars/v2/alpaca/.
    for cls, sym in [(StockBarsRequest, "AAPL"), (CryptoBarsRequest, "BTC/USD")]:
        req = cls(
            symbol_or_symbols=[sym],
            start=datetime(2025, 2, 1, tzinfo=timezone.utc),
            end=datetime(2025, 2, 3, tzinfo=timezone.utc),
            timeframe=TimeFrame.Day,
        )
        df = _make_bars(ts, base_price=100.0, symbols=[sym])
        calls = []
        fetch_alpaca_bars(_make_client(), req, _window_provider(df, calls), now=now)
        fetch_alpaca_bars(_make_client(), req, _window_provider(df, calls), now=now)
        assert len(calls) == 1
    assert shared_bar_cache.flush_shared_bar_writes(10)["flushed"]
    assert any("bars/v2/alpaca/" in k for k in remote.puts)


def test_bundle_concurrent_thread_writes_preserve_all_strikes_without_corruption(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    option_bar_bundle.clear_memory_cache()
    ts = pd.date_range("2025-10-10 13:30:00+00:00", periods=5, freq="1min")
    cov_s = datetime(2025, 10, 1, tzinfo=timezone.utc)
    cov_e = datetime(2025, 10, 18, tzinfo=timezone.utc)
    strikes = [f"SPY251017P{550 + i * 5:05d}000" for i in range(8)]

    def write_one(idx: int):
        sym = strikes[idx]
        df = _make_bars(ts, base_price=2.0 + idx * 0.25, symbols=[sym]).xs(sym)
        option_bar_bundle.write_bundle(
            root="SPY",
            expiry_month="2025-10",
            timestep="1minute",
            frames={sym: df},
            coverage_start=cov_s,
            coverage_end=cov_e,
            cache_root=tmp_path,
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(write_one, range(len(strikes))))

    loaded, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2025-10", timestep="1minute",
        symbols=strikes, start=cov_s, end=cov_e, cache_root=tmp_path,
    )
    assert set(loaded.keys()) == set(strikes)
    assert all(len(frame) == 5 for frame in loaded.values())


def test_bundle_write_and_remote_merge_work_during_interpreter_shutdown(tmp_path, monkeypatch):
    import concurrent.futures.thread as cf_thread

    remote = InMemoryS3Client()
    _configure_env(monkeypatch, tmp_path / "shutdown", remote)
    sym = "SPY251017C00580000"
    # Enough rows to trigger pyarrow multi-threaded conversion if nthreads=1 were omitted.
    ts = pd.date_range("2025-10-10 13:30:00+00:00", periods=600, freq="1min")
    df = _make_bars(ts, base_price=5.0, symbols=[sym]).xs(sym)
    cov_s = datetime(2025, 10, 1, tzinfo=timezone.utc)
    cov_e = datetime(2025, 10, 18, tzinfo=timezone.utc)

    monkeypatch.setattr(cf_thread, "_shutdown", True)
    path = option_bar_bundle.write_bundle(
        root="SPY", expiry_month="2025-10", timestep="1minute",
        frames={sym: df}, coverage_start=cov_s, coverage_end=cov_e,
        publish_remote=True, defer_remote=False,
    )
    assert path.is_file()
    assert len(remote.puts) == 1

