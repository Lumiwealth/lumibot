"""Thread-safety and live risk-free-rate caching tests for YahooHelper."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pandas as pd

from lumibot.tools.yahoo_helper import YahooHelper


def test_concurrent_dump_and_read_pickle_never_corrupts_or_raises(tmp_path, monkeypatch):
    monkeypatch.setattr(YahooHelper, "LUMIBOT_YAHOO_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(YahooHelper, "CACHING_ENABLED", True)
    YahooHelper._PICKLE_MEM_CACHE.clear()

    base_df = pd.DataFrame(
        {"Open": [4.2] * 250, "High": [4.3] * 250, "Low": [4.1] * 250, "Close": [4.25] * 250},
        index=pd.date_range("2025-01-01", periods=250, freq="D"),
    )
    YahooHelper.dump_pickle_file("^IRX", "1d", base_df)

    errors: list[Exception] = []
    stop_event = threading.Event()
    start_barrier = threading.Barrier(5)
    reads_lock = threading.Lock()
    completed_reads = 0

    def writer():
        start_barrier.wait(timeout=5)
        for _ in range(40):
            try:
                YahooHelper.dump_pickle_file("^IRX", "1d", base_df)
            except Exception as exc:  # pragma: no cover - captured for assertion
                errors.append(exc)
        stop_event.set()

    def reader():
        nonlocal completed_reads
        start_barrier.wait(timeout=5)
        local_reads = 0
        while not stop_event.is_set() or local_reads == 0:
            try:
                # Clear in-memory entry to force actual disk pickle reads concurrently with writes.
                with YahooHelper._CACHE_LOCK:
                    YahooHelper._PICKLE_MEM_CACHE.clear()
                loaded = YahooHelper.check_pickle_file("^IRX", "1d")
                assert loaded is not None
                assert not loaded.data.empty
                local_reads += 1
            except Exception as exc:  # pragma: no cover - captured for assertion
                errors.append(exc)
                break
        with reads_lock:
            completed_reads += local_reads

    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = [pool.submit(writer)] + [pool.submit(reader) for _ in range(4)]
        for fut in futures:
            fut.result()

    assert errors == [], f"Concurrent pickle read/write raised: {errors!r}"
    assert completed_reads >= 4, f"Expected all readers to execute reads, got {completed_reads}"
    # No leftover temp files in cache folder
    leftover_tmps = [p.name for p in tmp_path.iterdir() if p.name.startswith(".tmp_")]
    assert leftover_tmps == []


def test_indicators_get_risk_free_rate_preserves_numeric_zero_fallback_on_empty_yahoo():
    from lumibot.tools import indicators

    YahooHelper._RISK_FREE_LIVE_CACHE = None
    with patch.object(YahooHelper, "get_symbol_last_price", return_value=None):
        rate = indicators.get_risk_free_rate(dt=None)
    assert rate == 0


def test_live_risk_free_rate_uses_thread_safe_ttl_cache_and_survives_transient_empty():
    YahooHelper._RISK_FREE_LIVE_CACHE = None
    call_count = 0
    call_lock = threading.Lock()

    def fake_last_price(symbol):
        nonlocal call_count
        assert symbol == "^IRX"
        time.sleep(0.02)
        with call_lock:
            call_count += 1
            return 4.35

    with patch.object(YahooHelper, "get_symbol_last_price", side_effect=fake_last_price):
        with ThreadPoolExecutor(max_workers=4) as pool:
            rates = list(pool.map(lambda _: YahooHelper.get_risk_free_rate(dt=None), range(8)))

    assert all(abs(r - 0.0435) < 1e-9 for r in rates)
    assert call_count == 1, f"Expected single Yahoo lookup across concurrent threads, got {call_count}"

    # When TTL expires and Yahoo transiently returns None (e.g. weekend/rate-limit),
    # fall back to the last known good rate instead of returning None.
    YahooHelper._RISK_FREE_LIVE_CACHE = (0.0435, 0.0)
    with patch.object(YahooHelper, "get_symbol_last_price", return_value=None):
        fallback_rate = YahooHelper.get_risk_free_rate(dt=None)
    assert abs(fallback_rate - 0.0435) < 1e-9

    # When caching=False, bypass TTL cache and fetch fresh.
    with patch.object(YahooHelper, "get_symbol_last_price", return_value=5.0) as fresh_mock:
        fresh_rate = YahooHelper.get_risk_free_rate(dt=None, caching=False)
    assert abs(fresh_rate - 0.05) < 1e-9
    assert fresh_mock.call_count == 1
