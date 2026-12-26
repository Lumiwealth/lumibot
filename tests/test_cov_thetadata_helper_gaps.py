"""Offline unit tests closing coverage gaps in lumibot/tools/thetadata_helper.py."""

from __future__ import annotations

import json
import subprocess
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import pytz
import requests

from lumibot.entities import Asset
from lumibot.tools import thetadata_helper as th
from lumibot.tools.backtest_cache import CacheMode


@pytest.fixture(autouse=True)
def _isolate_thetadata_globals(monkeypatch, tmp_path):
    """Isolate caches, env vars, and global terminal tracking for every test."""
    monkeypatch.setattr(th, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.delenv("DATADOWNLOADER_BASE_URL", raising=False)
    monkeypatch.delenv("DATADOWNLOADER_API_KEY", raising=False)
    monkeypatch.delenv("THETADATA_USERNAME", raising=False)
    monkeypatch.delenv("THETADATA_PASSWORD", raising=False)
    monkeypatch.delenv("IS_BACKTESTING", raising=False)
    monkeypatch.delenv("THETADATA_APPLY_CORPORATE_ACTIONS_INTRADAY", raising=False)
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", False)
    monkeypatch.setattr(th, "DOWNLOADER_MODE", False)
    monkeypatch.setattr(th, "DOWNLOADER_API_KEY", None)
    monkeypatch.setattr(th, "_downloader_base_env", None)

    th.clear_download_status()
    th.reset_connection_diagnostics()
    th.reset_theta_terminal_tracking()
    th._event_cache_memory.clear()
    th._FILE_HASH_CACHE.clear()
    with th._THETADATA_EXPIRY_MAP_LOCK:
        th._THETADATA_EXPIRY_MAP.clear()

    # Default disabled cache manager so no S3 calls happen unless explicitly mocked
    dummy_cache = SimpleNamespace(
        enabled=False,
        mode=CacheMode.DISABLED,
        ensure_local_file=MagicMock(return_value=False),
        on_local_update=MagicMock(),
        remote_key_for=MagicMock(return_value=None),
        _settings=None,
    )
    monkeypatch.setattr(th, "get_backtest_cache", lambda: dummy_cache)
    monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: dummy_cache)

    yield

    th.clear_download_status()
    th.reset_theta_terminal_tracking()
    th._event_cache_memory.clear()
    with th._THETADATA_EXPIRY_MAP_LOCK:
        th._THETADATA_EXPIRY_MAP.clear()


# ==============================================================================
# 1. Download status progress & queue info helpers
# ==============================================================================


class TestDownloadStatusHelpers:
    def test_advance_download_status_progress_guards_and_option_matching(self):
        stock = Asset("AAPL", asset_type="stock")
        opt_a = Asset("SPY", asset_type="option", expiration=date(2025, 6, 20), strike=500.0, right="CALL")
        opt_diff_exp = Asset("SPY", asset_type="option", expiration=date(2025, 7, 18), strike=500.0, right="CALL")
        opt_diff_right = Asset("SPY", asset_type="option", expiration=date(2025, 6, 20), strike=500.0, right="PUT")
        opt_diff_strike = Asset("SPY", asset_type="option", expiration=date(2025, 6, 20), strike=505.0, right="CALL")

        # step <= 0 or inactive does nothing
        th.advance_download_status_progress(step=0)
        th.advance_download_status_progress(step=1)
        assert th.get_download_status()["current"] == 0

        # Active stock download
        th.set_download_status(stock, "USD", "ohlc", "minute", 0, 4, timeout_s=30.0)
        # Mismatched data_type / timespan / symbol ignored
        th.advance_download_status_progress(asset=stock, data_type="quote", timespan="minute", step=1)
        th.advance_download_status_progress(asset=stock, data_type="ohlc", timespan="day", step=1)
        th.advance_download_status_progress(asset=Asset("MSFT"), data_type="ohlc", timespan="minute", step=1)
        assert th.get_download_status()["current"] == 0

        # Matching stock advances
        th.advance_download_status_progress(asset=stock, data_type="ohlc", timespan="minute", step=2)
        assert th.get_download_status()["current"] == 2
        assert th.get_download_status()["progress"] == 50

        # Option matching checks
        th.set_download_status(opt_a, "USD", "quote", "minute", 0, 2)
        th.advance_download_status_progress(asset=opt_diff_exp, data_type="quote", timespan="minute", step=1)
        th.advance_download_status_progress(asset=opt_diff_right, data_type="quote", timespan="minute", step=1)
        th.advance_download_status_progress(asset=opt_diff_strike, data_type="quote", timespan="minute", step=1)
        assert th.get_download_status()["current"] == 0

        # Non-float strike comparison fallback
        with th._download_status_lock:
            th._download_status["asset"]["strike"] = "bad_strike"
        th.advance_download_status_progress(asset=opt_a, data_type="quote", timespan="minute", step=1)
        assert th.get_download_status()["current"] == 0

        # Restore matching strike and advance
        with th._download_status_lock:
            th._download_status["asset"]["strike"] = 500.0
        th.advance_download_status_progress(asset=opt_a, data_type="quote", timespan="minute", step=1)
        assert th.get_download_status()["current"] == 1

        # Asset with broken attribute triggers exception handler cleanly
        class _BrokenAsset:
            @property
            def symbol(self):
                raise RuntimeError("boom")

        th.advance_download_status_progress(asset=_BrokenAsset(), data_type="quote", timespan="minute", step=1)
        assert th.get_download_status()["current"] == 1

        # Non-int / <=0 total and non-int current edge cases
        with th._download_status_lock:
            th._download_status["total"] = "not_an_int"
        th.advance_download_status_progress(step=1)
        with th._download_status_lock:
            th._download_status["total"] = 3
            th._download_status["current"] = "bad"
        th.advance_download_status_progress(step=1)
        assert th.get_download_status()["current"] == 1

    def test_update_download_status_queue_info_branches(self, monkeypatch):
        # Inactive does nothing
        th.update_download_status_queue_info(request_id="req-1", queue_status="pending")
        assert th.get_download_status()["request_id"] is None

        now = [1000.0]
        monkeypatch.setattr(th.time, "time", lambda: now[0])
        th.set_download_status(Asset("SPY"), "USD", "ohlc", "day", 0, 1)

        th.update_download_status_queue_info(
            request_id="req-1",
            correlation_id="corr-1",
            queue_status="pending",
            queue_position=3,
            estimated_wait=12.5,
            attempts=1,
            last_error="transient",
            submitted_at=1000.0,
            provider_wait={"provider": "theta", "classification": "rate_limited", "status_code": 429, "retry_at": 1010},
        )
        st = th.get_download_status()
        assert st["request_id"] == "req-1"
        assert st["correlation_id"] == "corr-1"
        assert st["queue_position"] == 3
        assert st["estimated_wait"] == 12.5
        assert st["attempts"] == 1
        assert st["last_error"] == "transient"
        assert st["provider_wait"]["classification"] == "rate_limited"

        # Within 1s for same request_id is throttled
        now[0] = 1000.5
        th.update_download_status_queue_info(request_id="req-1", queue_status="processing")
        assert th.get_download_status()["queue_status"] == "pending"

        # Switching without submitted_at is ignored
        th.update_download_status_queue_info(request_id="req-2", queue_status="pending")
        assert th.get_download_status()["request_id"] == "req-1"

        # Switching with older submitted_at is ignored
        th.update_download_status_queue_info(request_id="req-2", queue_status="pending", submitted_at=999.0)
        assert th.get_download_status()["request_id"] == "req-1"

        # Switching with non-float submitted_at falls through and switches
        th.update_download_status_queue_info(request_id="req-2", queue_status="processing", submitted_at="bad")
        assert th.get_download_status()["request_id"] == "req-2"
        assert th.get_download_status()["provider_wait"] is None

        # Switching with newer submitted_at succeeds
        now[0] = 1002.0
        th.update_download_status_queue_info(request_id="req-3", queue_status="completed", submitted_at=1002.0)
        assert th.get_download_status()["request_id"] == "req-3"


# ==============================================================================
# 2. URL, Flag, Concurrency, Payload & Timestamp Helpers
# ==============================================================================


class TestLowLevelHelpers:
    def test_url_and_skip_flag_helpers(self, monkeypatch):
        assert th._normalize_base_url(None) == th.DEFAULT_THETA_BASE
        assert th._normalize_base_url("   ") == th.DEFAULT_THETA_BASE
        assert th._normalize_base_url("127.0.0.1:25503/") == "http://127.0.0.1:25503"
        assert th._normalize_base_url("https://example.com/") == "https://example.com"

        assert th._is_loopback_url("http://127.0.0.1:8080") is True
        assert th._is_loopback_url("http://localhost:25503") is True
        assert th._is_loopback_url("https://remote.example.com") is False
        # Trigger urlparse exception
        monkeypatch.setattr(th, "urlparse", lambda _raw: (_ for _ in ()).throw(ValueError("bad")))
        assert th._is_loopback_url("bad") is False

    def test_coerce_skip_flag(self, monkeypatch):
        assert th._coerce_skip_flag("true", "http://127.0.0.1:8080") is True
        assert th._coerce_skip_flag("false", "https://remote.example.com") is False
        monkeypatch.setattr(th, "_downloader_base_env", "https://remote.example.com")
        assert th._coerce_skip_flag(None, "https://remote.example.com") is True
        assert th._coerce_skip_flag(None, "http://127.0.0.1:8080") is False

    def test_acquire_theta_slot_logs_slow_wait_and_interval_error(self, monkeypatch):
        ticks = iter([0.0, 2.0])
        monkeypatch.setattr(th.time, "perf_counter", lambda: next(ticks))
        monkeypatch.setattr(th, "THETADATA_CONCURRENCY_WAIT_LOG_THRESHOLD", 0.5)
        with th._acquire_theta_slot("slow-test"):
            pass

        with pytest.raises(ValueError, match="Unsupported ThetaData interval"):
            th._interval_label_from_ms(12345)

    def test_coerce_json_payload_and_columnar_records(self):
        # v3 response-only list of dicts with extra key on second row
        res = th._coerce_json_payload({"response": [{"a": 1}, {"a": 2, "b": 3}, "not-a-dict"]})
        assert res["header"]["format"] == ["a", "b"]
        assert res["response"] == [[1, None], [2, 3], [None, None]]

        # v3 response-only non-dict list
        res2 = th._coerce_json_payload({"response": [1, 2]})
        assert res2 == {"header": {"format": []}, "response": [1, 2]}

        # header + columnar dict response (uneven lengths + empty columns)
        res3 = th._coerce_json_payload({"header": {"format": ["x", "y"]}, "response": {"x": [1, 2], "y": [10]}})
        assert res3["header"]["format"] == ["x", "y"]
        assert res3["response"] == [[1, 10], [2, None]]

        res4 = th._coerce_json_payload({"header": {"format": []}, "response": {}})
        assert res4 == {"header": {"format": []}, "response": []}

        # Raw columnar dict (empty and uneven)
        assert th._coerce_json_payload({}) == {"header": {"format": []}, "response": []}
        res5 = th._coerce_json_payload({"c1": [1, 2], "c2": [9]})
        assert res5 == {"header": {"format": ["c1", "c2"]}, "response": [[1, 9], [2, None]]}

        # List and scalar payloads
        assert th._coerce_json_payload([1, 2]) == {"header": {"format": None}, "response": [1, 2]}
        assert th._coerce_json_payload("scalar") == {"header": {"format": None}, "response": ["scalar"]}

        # _columnar_payload_to_records
        assert th._columnar_payload_to_records({}) == []
        assert th._columnar_payload_to_records({"a": [1, 2], "b": [3, 4]}) == [{"a": 1, "b": 3}, {"a": 2, "b": 4}]
        with pytest.raises(ValueError, match="length mismatch"):
            th._columnar_payload_to_records({"a": [1, 2], "b": [3]})

    def test_localize_session_bounds_and_timestamp_extraction(self, monkeypatch):
        naive = pd.Series(["2025-01-02 09:30:00"])
        aware = pd.Series([pd.Timestamp("2025-01-02 14:30:00+00:00")])
        assert th._localize_timestamps(naive).dt.tz is not None
        assert th._localize_timestamps(aware).dt.tz is not None

        # _compute_session_bounds with non-pytz tzinfo (no localize) and inverted end < start
        monkeypatch.setattr(th, "LUMIBOT_DEFAULT_PYTZ", timezone.utc)
        d = date(2025, 1, 2)
        s, e = th._compute_session_bounds(
            d,
            datetime(2025, 1, 2, 11, 0, tzinfo=timezone.utc),
            datetime(2025, 1, 2, 10, 0, tzinfo=timezone.utc),
            include_after_hours=False,
            prefer_full_session=False,
        )
        assert s == "11:00:00" and e == "11:00:00"

        # _thetadata_index_root_symbol
        assert th._thetadata_index_root_symbol(Asset("SPXW", asset_type="index")) == "SPX"
        assert th._thetadata_index_root_symbol(Asset("NDXP", asset_type="index")) == "NDX"

        # _extract_timestamp_series: aware timestamp, date+ms_of_day, and none
        df_aware = pd.DataFrame({"timestamp": ["2025-01-02T14:30:00Z"], "close": [100.0]})
        ts_a, drops_a = th._extract_timestamp_series(df_aware)
        assert ts_a is not None and drops_a == ["timestamp"]

        df_ms = pd.DataFrame({"date": [20250102], "ms_of_day": [34200000], "close": [100.0]})
        ts_m, drops_m = th._extract_timestamp_series(df_ms)
        assert ts_m is not None and set(drops_m) == {"date", "ms_of_day"}

        df_none = pd.DataFrame({"close": [100.0]})
        ts_n, drops_n = th._extract_timestamp_series(df_none)
        assert ts_n is None and drops_n == []

        # _finalize_history_dataframe: all NaT, quote filter, stock count==0 filter, empty after filter
        df_nat = pd.DataFrame({"timestamp": ["not-a-date"], "close": [1.0]})
        assert th._finalize_history_dataframe(df_nat, "ohlc", Asset("SPY")).empty

        df_q = pd.DataFrame({
            "timestamp": ["2025-01-02 09:30:00", "2025-01-02 09:31:00"],
            "bid": [0.0, 1.0],
            "ask": [0.0, 1.1],
        })
        out_q = th._finalize_history_dataframe(df_q, "quote", Asset("SPY"))
        assert len(out_q) == 1

        df_cnt = pd.DataFrame({
            "timestamp": ["2025-01-02 09:30:00"],
            "close": [100.0],
            "count": [0],
        })
        assert th._finalize_history_dataframe(df_cnt, "ohlc", Asset("SPY")).empty


# ==============================================================================
# 3. Terminal Lifecycle: HTTP probes, Java check, Shutdown, Start, Check Conn
# ==============================================================================


class TestTerminalLifecycle:
    def test_terminal_http_alive_and_probe_ready(self, monkeypatch):
        calls = []

        def fake_get(url, **kwargs):
            calls.append(url)
            if "status" in url:
                raise requests.ConnectionError("refused")
            return SimpleNamespace(status_code=200, text="OK")

        monkeypatch.setattr(th.requests, "get", fake_get)
        assert th._terminal_http_alive() is True

        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=500, text="err"))
        assert th._terminal_http_alive() is False

        # _probe_terminal_ready: status endpoint CONNECTED vs DISCONNECTED vs 571 vs 404 vs 471
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=200, text="CONNECTED"))
        assert th._probe_terminal_ready() is True

        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=200, text="DISCONNECTED"))
        assert th._probe_terminal_ready() is False

        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=571, text="SERVER_STARTING"))
        assert th._probe_terminal_ready() is False

        seq = iter([
            SimpleNamespace(status_code=404, text="not found"),
            SimpleNamespace(status_code=200, text="{}"),
        ])
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: next(seq))
        assert th._probe_terminal_ready() is True

        seq2 = iter([
            SimpleNamespace(status_code=471, text="denied"),
            SimpleNamespace(status_code=473, text="bad"),
        ])
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: next(seq2))
        assert th._probe_terminal_ready() is False

        # urlencode exception + request exception
        monkeypatch.setattr(th, "urlencode", lambda _p: (_ for _ in ()).throw(ValueError("enc")))
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("net")))
        assert th._probe_terminal_ready() is False

    def test_ensure_java_runtime(self, monkeypatch):
        import shutil

        monkeypatch.setattr(shutil, "which", lambda _: None)
        with pytest.raises(RuntimeError, match="Java runtime not found"):
            th._ensure_java_runtime()

        monkeypatch.setattr(shutil, "which", lambda _: "/usr/bin/java")
        monkeypatch.setattr(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(OSError("exec fail")))
        with pytest.raises(RuntimeError, match="Failed to execute"):
            th._ensure_java_runtime()

        # Java 1.8 -> too old
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *a, **k: SimpleNamespace(stderr='java version "1.8.0_202"\n', stdout=""),
        )
        with pytest.raises(RuntimeError, match="requires Java 21"):
            th._ensure_java_runtime(min_major=21)

        # Unparseable output
        monkeypatch.setattr(subprocess, "run", lambda *a, **k: SimpleNamespace(stderr="weird output", stdout=""))
        with pytest.raises(RuntimeError, match="requires Java 21"):
            th._ensure_java_runtime(min_major=21)

        # Valid Java 21
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *a, **k: SimpleNamespace(stderr='openjdk version "21.0.3" 2024-04-16\n', stdout=""),
        )
        th._ensure_java_runtime(min_major=21)

    def test_request_shutdown_and_shutdown_theta_terminal(self, monkeypatch):
        # _request_terminal_shutdown
        seq = iter([
            RuntimeError("down"),
            SimpleNamespace(status_code=200),
        ])

        def fake_get(*a, **k):
            v = next(seq)
            if isinstance(v, Exception):
                raise v
            return v

        monkeypatch.setattr(th.requests, "get", fake_get)
        assert th._request_terminal_shutdown() is True

        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=503))
        assert th._request_terminal_shutdown() is False

        # shutdown_theta_terminal: remote downloader enabled
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", True)
        assert th.shutdown_theta_terminal() is True
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", False)

        # Already stopped
        monkeypatch.setattr(th, "is_process_alive", lambda: False)
        monkeypatch.setattr(th, "_terminal_http_alive", lambda timeout=0.2: False)
        assert th.shutdown_theta_terminal() is True

        # Graceful exit on second poll
        alive_states = iter([True, True, False])
        monkeypatch.setattr(th, "is_process_alive", lambda: next(alive_states, False))
        monkeypatch.setattr(th, "_terminal_http_alive", lambda timeout=0.2: False)
        monkeypatch.setattr(th, "_request_terminal_shutdown", lambda: True)
        monkeypatch.setattr(th.time, "sleep", lambda _: None)
        assert th.shutdown_theta_terminal(timeout=5.0) is True

        # Timeout with force=False
        monkeypatch.setattr(th, "is_process_alive", lambda: True)
        monkeypatch.setattr(th, "_terminal_http_alive", lambda timeout=0.2: True)
        assert th.shutdown_theta_terminal(timeout=0.0, force=False) is False

        # Timeout with force=True and PID kill success
        killed = []
        monkeypatch.setattr(th, "THETA_DATA_PID", 99999)
        monkeypatch.setattr(th.os, "kill", lambda pid, sig: killed.append((pid, sig)))
        assert th.shutdown_theta_terminal(timeout=0.0, force=True) is True
        assert killed and killed[0][0] == 99999

        # Timeout with force=True and PID kill raises
        monkeypatch.setattr(th, "THETA_DATA_PID", 99998)
        monkeypatch.setattr(th.os, "kill", lambda pid, sig: (_ for _ in ()).throw(ProcessLookupError("gone")))
        assert th.shutdown_theta_terminal(timeout=0.0, force=True) is True

        # Timeout with force=True and no PID
        monkeypatch.setattr(th, "THETA_DATA_PID", None)
        assert th.shutdown_theta_terminal(timeout=0.0, force=True) is True

    def test_is_process_alive_and_reset_tracking(self, monkeypatch):
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", True)
        assert th.is_process_alive() is True
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", False)

        # Running subprocess
        th.THETA_DATA_PROCESS = SimpleNamespace(poll=lambda: None)
        assert th.is_process_alive() is True

        # Exited subprocess resets tracking
        th.THETA_DATA_PROCESS = SimpleNamespace(poll=lambda: 1)
        assert th.is_process_alive() is False
        assert th.THETA_DATA_PROCESS is None

        # PID probe alive then dead
        th.THETA_DATA_PID = 12345
        monkeypatch.setattr(th.os, "kill", lambda pid, sig: None)
        assert th.is_process_alive() is True

        monkeypatch.setattr(th.os, "kill", lambda pid, sig: (_ for _ in ()).throw(OSError("no proc")))
        assert th.is_process_alive() is False
        assert th.THETA_DATA_PID is None

        # reset_theta_terminal_tracking closes handle even if close raises
        bad_handle = SimpleNamespace(close=MagicMock(side_effect=OSError("close fail")))
        th.THETA_DATA_LOG_HANDLE = bad_handle
        th.reset_theta_terminal_tracking()
        bad_handle.close.assert_called_once()
        assert th.THETA_DATA_LOG_HANDLE is None

    def test_start_theta_data_client_all_paths(self, monkeypatch, tmp_path):
        # Remote mode short-circuit
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", True)
        assert th.start_theta_data_client("u", "p") is None
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", False)

        fake_home = tmp_path / "home"
        fake_home.mkdir()
        monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))
        monkeypatch.setattr(th, "shutdown_theta_terminal", lambda **k: True)
        monkeypatch.setattr(th, "_ensure_java_runtime", lambda: None)

        # Missing creds -> ValueError
        with pytest.raises(ValueError, match="ThetaData credentials are required"):
            th.start_theta_data_client(None, None)

        # Unreadable creds.txt fallback + missing JAR -> FileNotFoundError
        theta_dir = fake_home / "ThetaData" / "ThetaTerminal"
        theta_dir.mkdir(parents=True, exist_ok=True)
        creds_file = theta_dir / "creds.txt"
        creds_file.write_text("olduser\noldpass\n")

        # Pretend no bundled jar exists by patching Path.exists on candidate paths
        real_exists = Path.exists

        def no_jar_exists(self):
            if self.name == "ThetaTerminal.jar":
                return False
            return real_exists(self)

        monkeypatch.setattr(Path, "exists", no_jar_exists)
        with pytest.raises(FileNotFoundError, match="ThetaTerminal.jar not available"):
            th.start_theta_data_client("u1", "p1")
        monkeypatch.setattr(Path, "exists", real_exists)

        # Create jar file, launch succeeds, reuse creds on second call
        jar_file = theta_dir / "ThetaTerminal.jar"
        jar_file.write_bytes(b"fake-jar-bytes")

        fake_proc = SimpleNamespace(pid=54321, poll=lambda: None)
        monkeypatch.setattr(subprocess, "Popen", lambda *a, **k: fake_proc)
        proc = th.start_theta_data_client("u1", "p1")
        assert proc is fake_proc
        assert th.THETA_DATA_PID == 54321
        # Reuse existing creds by passing None/None
        proc2 = th.start_theta_data_client(None, None)
        assert proc2 is fake_proc

        # Popen failure closes log handle and re-raises
        monkeypatch.setattr(subprocess, "Popen", lambda *a, **k: (_ for _ in ()).throw(OSError("spawn fail")))
        with pytest.raises(OSError, match="spawn fail"):
            th.start_theta_data_client("u1", "p1")
        assert th.THETA_DATA_LOG_HANDLE is None

    def test_check_connection_remote_and_local(self, monkeypatch):
        monkeypatch.setattr(th.time, "sleep", lambda _: None)

        # Remote mode: wait_for_connection=False
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", True)
        assert th.check_connection("u", "p", wait_for_connection=False) == (None, True)

        # Remote mode: wait_for_connection=True succeeds then fails all 3 attempts
        monkeypatch.setattr(th, "_probe_terminal_ready", lambda: True)
        assert th.check_connection("u", "p", wait_for_connection=True) == (None, True)
        monkeypatch.setattr(th, "_probe_terminal_ready", lambda: False)
        assert th.check_connection("u", "p", wait_for_connection=True) == (None, True)

        # Local mode: probe ready & process alive
        monkeypatch.setattr(th, "REMOTE_DOWNLOADER_ENABLED", False)
        monkeypatch.setattr(th, "_probe_terminal_ready", lambda: True)
        monkeypatch.setattr(th, "is_process_alive", lambda: True)
        assert th.check_connection("u", "p", wait_for_connection=False) == (None, True)

        # Local mode: probe ready & process NOT alive -> restarts then succeeds on wait_for_connection=True
        starts = []
        alive_seq = iter([False, False, True])
        monkeypatch.setattr(th, "is_process_alive", lambda: next(alive_seq, True))
        monkeypatch.setattr(th, "start_theta_data_client", lambda **k: starts.append(k))
        assert th.check_connection("u", "p", wait_for_connection=False) == (None, True)
        assert len(starts) == 1

        # Local mode: probe NOT ready while process alive -> force restart -> becomes ready
        probe_seq = iter([False, True])
        monkeypatch.setattr(th, "_probe_terminal_ready", lambda: next(probe_seq, True))
        monkeypatch.setattr(th, "is_process_alive", lambda: True)
        monkeypatch.setattr(th, "_request_terminal_shutdown", lambda: (_ for _ in ()).throw(RuntimeError("ignore")))
        assert th.check_connection("u", "p", wait_for_connection=False) == (None, True)
        assert len(starts) == 2

        # Local mode: wait_for_connection=True exhausts retries -> ThetaDataConnectionError
        monkeypatch.setattr(th, "CONNECTION_MAX_RETRIES", 2)
        monkeypatch.setattr(th, "_probe_terminal_ready", lambda: False)
        monkeypatch.setattr(th, "is_process_alive", lambda: False)
        with pytest.raises(th.ThetaDataConnectionError):
            th.check_connection("u", "p", wait_for_connection=True)


# ==============================================================================
# 4. Corporate Actions, Event Cache, Split Adjustments & Option Strikes
# ==============================================================================


class TestCorporateActionsAndEvents:
    def test_event_cache_io_and_coverage_helpers(self, monkeypatch, tmp_path):
        cache_path = tmp_path / "events" / "AAPL_splits.parquet"
        meta_path = tmp_path / "events" / "AAPL_splits.meta.json"

        # Missing files -> empty
        assert th._load_event_cache_frame(cache_path).empty
        assert th._load_event_metadata(meta_path) == []

        # Corrupt parquet & corrupt json -> empty
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_bytes(b"not-parquet")
        meta_path.write_text("{bad json")
        assert th._load_event_cache_frame(cache_path).empty
        assert th._load_event_metadata(meta_path) == []

        # Save + load valid event cache frame (with remote upload error swallowed)
        bad_cache = SimpleNamespace(
            enabled=True,
            ensure_local_file=MagicMock(side_effect=RuntimeError("s3 err")),
            on_local_update=MagicMock(side_effect=RuntimeError("upload err")),
        )
        monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: bad_cache)

        df = pd.DataFrame({"event_date": ["2024-06-10"], "ratio": [10.0], "symbol": ["NVDA"]})
        th._save_event_cache_frame(cache_path, df)
        loaded = th._load_event_cache_frame(cache_path)
        assert len(loaded) == 1
        assert loaded["event_date"].dt.tz is not None

        # Write & load metadata including inverted range & malformed entry
        th._write_event_metadata(meta_path, [(date(2024, 1, 1), date(2024, 6, 30))])
        assert th._load_event_metadata(meta_path) == [(date(2024, 1, 1), date(2024, 6, 30))]

        meta_path.write_text(json.dumps({"ranges": [["2024-05-10", "2024-05-01"], ["bad", "date"]]}))
        assert th._load_event_metadata(meta_path) == [(date(2024, 5, 1), date(2024, 5, 10))]

        # _merge_coverage_ranges & _calculate_missing_event_windows & _pad_event_window
        assert th._merge_coverage_ranges([]) == []
        merged = th._merge_coverage_ranges([
            (date(2024, 1, 1), date(2024, 1, 10)),
            (date(2024, 1, 11), date(2024, 1, 20)),
            (date(2024, 2, 1), date(2024, 2, 5)),
        ])
        assert merged == [(date(2024, 1, 1), date(2024, 1, 20)), (date(2024, 2, 1), date(2024, 2, 5))]

        assert th._calculate_missing_event_windows([], date(2024, 3, 10), date(2024, 3, 1)) == [
            (date(2024, 3, 1), date(2024, 3, 10))
        ]
        missing = th._calculate_missing_event_windows(
            [(date(2024, 1, 1), date(2024, 1, 5)), (date(2024, 1, 10), date(2024, 1, 15)), (date(2024, 2, 1), date(2024, 2, 5))],
            date(2024, 1, 8),
            date(2024, 1, 20),
        )
        assert missing == [(date(2024, 1, 8), date(2024, 1, 9)), (date(2024, 1, 16), date(2024, 1, 20))]

        p_s, p_e = th._pad_event_window(date(2024, 6, 1), date(2024, 5, 1))
        assert p_s <= p_e

    def test_event_coercion_and_normalization(self):
        assert th._coerce_event_dataframe(None).empty
        df_list = th._coerce_event_dataframe({"header": {"format": ["a", "b"]}, "response": [[1, 2]]})
        assert list(df_list.columns) == ["a", "b"]
        df_dicts = th._coerce_event_dataframe({"header": {}, "response": [{"a": 1}]})
        assert list(df_dicts.columns) == ["a"]
        df_other = th._coerce_event_dataframe({"header": {}, "response": [1, 2]})
        assert len(df_other) == 2

        assert th._coerce_event_timestamp(None).empty
        ts_num = th._coerce_event_timestamp(pd.Series([20240610]))
        assert ts_num.iloc[0].date() == date(2024, 6, 10)
        ts_str = th._coerce_event_timestamp(pd.Series(["2024-06-10"]))
        assert ts_str.iloc[0].date() == date(2024, 6, 10)

        # Dividend normalization: special distribution filter, missing date col, dedup, optional cols
        assert th._normalize_dividend_events(pd.DataFrame(), "AAPL").empty
        only_special = pd.DataFrame({"ex_date": [20240102], "amount": [1.0], "less_amount": [0.5]})
        assert th._normalize_dividend_events(only_special, "AAPL").empty
        no_date = pd.DataFrame({"amount": [1.0]})
        assert th._normalize_dividend_events(no_date, "AAPL").empty

        div_df = pd.DataFrame({
            "ex_date": [20240102, 20240102, 20240402],
            "amount": [0.24, 0.24, 0.25],
            "less_amount": [0.0, 0.0, 0.5],
            "record_date": [20240103, 20240103, 20240403],
            "pay_date": [20240110, 20240110, 20240410],
            "declared_date": [20231215, 20231215, 20240315],
            "frequency": [4, 4, 4],
        })
        norm_div = th._normalize_dividend_events(div_df, "AAPL")
        assert len(norm_div) == 1
        assert norm_div["cash_amount"].iloc[0] == pytest.approx(0.24)
        assert {"record_date", "pay_date", "declared_date", "frequency"}.issubset(norm_div.columns)

        # _parse_ratio_value
        assert th._parse_ratio_value(None) is None
        assert th._parse_ratio_value(4) == 4.0
        assert th._parse_ratio_value("  ") is None
        assert th._parse_ratio_value("20:1") == 20.0
        assert th._parse_ratio_value("20:0") is None
        assert th._parse_ratio_value("a:b") is None
        assert th._parse_ratio_value("2.5") == 2.5
        assert th._parse_ratio_value("not-a-num") is None

        # Split normalization
        assert th._normalize_split_events(pd.DataFrame(), "NVDA").empty
        assert th._normalize_split_events(pd.DataFrame({"before_shares": [1]}), "NVDA").empty
        split_raw = pd.DataFrame({
            "split_date": [20240610, 20240610, 20240611],
            "date": [20240610, 20240609, 20240611],
            "before_shares": [1, 1, 0],
            "after_shares": [10, 10, 1],
            "ratio": [None, None, "1:1"],
        })
        norm_split = th._normalize_split_events(split_raw, "NVDA")
        assert len(norm_split) == 1
        assert norm_split["ratio"].iloc[0] == pytest.approx(10.0)

        # Ratio fallback when numerator/denominator missing or bad
        split_ratio_only = pd.DataFrame({
            "date": [20220718, 20220719],
            "before_shares": ["bad", None],
            "after_shares": ["bad", None],
            "ratio": ["20:1", None],
        })
        norm_split2 = th._normalize_split_events(split_ratio_only, "GOOG")
        assert len(norm_split2) == 1
        assert norm_split2["ratio"].iloc[0] == pytest.approx(20.0)

    def test_download_ensure_and_cached_events(self, monkeypatch):
        stock = Asset("AAPL", asset_type="stock")
        # Invalid event_type / empty symbol
        assert th._download_corporate_events(stock, "invalid", date(2024, 1, 1), date(2024, 1, 2)).empty
        assert th._download_corporate_events(Asset("", asset_type="stock"), "splits", date(2024, 1, 1), date(2024, 1, 2)).empty

        # 404 returns empty; 500 re-raises
        monkeypatch.setattr(th, "get_request", lambda **k: (_ for _ in ()).throw(th.ThetaRequestError("nf", status_code=404)))
        assert th._download_corporate_events(stock, "dividends", date(2024, 1, 1), date(2024, 1, 2)).empty

        monkeypatch.setattr(th, "get_request", lambda **k: (_ for _ in ()).throw(th.ThetaRequestError("boom", status_code=500)))
        with pytest.raises(th.ThetaRequestError):
            th._download_corporate_events(stock, "splits", date(2024, 1, 1), date(2024, 1, 2))

        # None response -> empty
        monkeypatch.setattr(th, "get_request", lambda **k: None)
        assert th._download_corporate_events(stock, "dividends", date(2024, 1, 1), date(2024, 1, 2)).empty

        # Valid dividend response via _ensure_event_cache + _get_theta_events_cached + _get_theta_dividends
        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {
                "header": {"format": ["ex_date", "amount"]},
                "response": [[20240209, 0.24]],
            },
        )
        divs = th._get_theta_dividends(stock, date(2024, 1, 1), date(2024, 3, 1))
        assert len(divs) == 1
        # In-memory cache hit for sub-range
        divs_hit = th._get_theta_dividends(stock, date(2024, 2, 1), date(2024, 2, 20))
        assert len(divs_hit) == 1
        # Non-stock returns empty
        assert th._get_theta_dividends(Asset("SPX", asset_type="index"), date(2024, 1, 1), date(2024, 3, 1)).empty

        # Failure TTL suppression + invalid env var
        monkeypatch.setenv("THETADATA_EVENT_CACHE_FAILURE_TTL_S", "not-a-float")
        assert th._event_cache_failure_ttl_s() == 60.0
        monkeypatch.setenv("THETADATA_EVENT_CACHE_FAILURE_TTL_S", "60")

        calls = []
        monkeypatch.setattr(
            th,
            "_ensure_event_cache",
            lambda *a, **k: (calls.append(1), (_ for _ in ()).throw(RuntimeError("down")))[1],
        )
        assert th._get_theta_events_cached(Asset("MSFT"), "splits", date(2024, 1, 1), date(2024, 2, 1)).empty
        # Second call suppressed by TTL
        assert th._get_theta_events_cached(Asset("MSFT"), "splits", date(2024, 1, 1), date(2024, 2, 1)).empty
        assert len(calls) == 1
        assert th._get_theta_events_cached(Asset(""), "splits", date(2024, 1, 1), date(2024, 2, 1)).empty
        assert th._get_theta_events_cached(Asset("MSFT"), "unknown", date(2024, 1, 1), date(2024, 2, 1)).empty

    def test_option_query_strike_root_symbol_and_apply_corporate_actions(self, monkeypatch):
        # Missing strike raises
        opt_no_strike = SimpleNamespace(symbol="AAPL", strike=None, expiration=date(2025, 1, 17))
        with pytest.raises(ValueError, match="missing strike"):
            th._get_option_query_strike(opt_no_strike)

        # SPX short-circuit
        opt_spx = Asset("SPX", asset_type="option", expiration=date(2025, 1, 17), strike=5000.0, right="CALL")
        assert th._get_option_query_strike(opt_spx) == 5000.0

        # _is_third_friday & _thetadata_option_root_symbol
        assert th._is_third_friday("bad") is False
        assert th._thetadata_option_root_symbol(Asset("AAPL", asset_type="option", expiration=date(2025, 1, 17), strike=200, right="CALL")) == "AAPL"
        assert th._thetadata_option_root_symbol(SimpleNamespace(symbol="SPX", expiration=None)) == "SPX"
        # 2025-01-17 is 3rd Friday -> SPX; 2025-01-10 is 2nd Friday -> SPXW
        assert th._thetadata_option_root_symbol(SimpleNamespace(symbol="SPX", expiration=datetime(2025, 1, 17, 16, 0))) == "SPX"
        assert th._thetadata_option_root_symbol(SimpleNamespace(symbol="SPX", expiration=pd.Timestamp("2025-01-10"))) == "SPXW"

        # _get_option_query_strike with fallback to expiration and today + non-datetime event_date
        opt_goog = Asset("GOOG", asset_type="option", expiration=date(2020, 6, 19), strike=66.0, right="CALL")
        splits_df = pd.DataFrame({"event_date": ["2022-07-18"], "ratio": [20.0]})
        monkeypatch.setattr(th, "_get_theta_splits", lambda *a, **k: splits_df.copy())
        assert th._get_option_query_strike(opt_goog, sim_datetime=None) == pytest.approx(1320.0)
        opt_no_exp = SimpleNamespace(symbol="GOOG", strike=66.0, expiration=None)
        assert th._get_option_query_strike(opt_no_exp, sim_datetime=None) == pytest.approx(66.0)

        # _apply_corporate_actions_to_frame: empty, index, already adjusted, option no-splits & with-splits, stock with future split
        idx_asset = Asset("SPX", asset_type="index")
        assert th._apply_corporate_actions_to_frame(idx_asset, pd.DataFrame(), date(2024, 1, 1), date(2024, 1, 2)).empty

        df_idx = pd.DataFrame({"close": [5000.0]}, index=pd.DatetimeIndex(["2024-01-02"], tz="UTC"))
        out_idx = th._apply_corporate_actions_to_frame(idx_asset, df_idx, date(2024, 1, 1), date(2024, 1, 3))
        assert out_idx["dividend"].iloc[0] == 0.0 and out_idx["stock_splits"].iloc[0] == 0.0

        # Already split-adjusted skipped
        df_done = pd.DataFrame({"close": [100.0], "_split_adjusted": [True]}, index=pd.DatetimeIndex(["2024-01-02"], tz="UTC"))
        assert th._apply_corporate_actions_to_frame(Asset("AAPL"), df_done, date(2024, 1, 1), date(2024, 1, 3))["close"].iloc[0] == 100.0

        # Option with naive string index & splits (adjusts prices, strike, volume)
        df_opt = pd.DataFrame(
            {"open": [200.0], "close": [200.0], "bid": [190.0], "ask": [210.0], "strike": [1320.0], "volume": [10.0], "dividend": [1.0]},
            index=["2020-03-02 16:00:00"],
        )
        splits_tz = pd.DataFrame({"event_date": pd.to_datetime(["2022-07-18"], utc=True), "ratio": [20.0]})
        monkeypatch.setattr(th, "_get_theta_splits", lambda *a, **k: splits_tz)
        out_opt = th._apply_corporate_actions_to_frame(opt_goog, df_opt.copy(), date(2020, 3, 1), date(2020, 3, 5))
        assert out_opt["close"].iloc[0] == pytest.approx(10.0)
        assert out_opt["strike"].iloc[0] == pytest.approx(66.0)
        assert out_opt["volume"].iloc[0] == pytest.approx(200.0)
        assert out_opt["dividend"].iloc[0] == 0.0

        # Option with empty splits
        monkeypatch.setattr(th, "_get_theta_splits", lambda *a, **k: pd.DataFrame())
        out_opt_no_s = th._apply_corporate_actions_to_frame(opt_goog, df_opt.copy(), date(2020, 3, 1), date(2020, 3, 5))
        assert out_opt_no_s["close"].iloc[0] == pytest.approx(200.0)

        # Stock with dividends + past split + future split (beyond today)
        future_day = date.today() + timedelta(days=30)
        splits_mix = pd.DataFrame({
            "event_date": pd.to_datetime(["2022-07-18", future_day.isoformat()], utc=True),
            "ratio": [20.0, 2.0],
        })
        divs_df = pd.DataFrame({"event_date": pd.to_datetime(["2020-03-02"], utc=True), "cash_amount": [2.0]})
        monkeypatch.setattr(th, "_get_theta_splits", lambda *a, **k: splits_mix)
        monkeypatch.setattr(th, "_get_theta_dividends", lambda *a, **k: divs_df)
        df_stk = pd.DataFrame(
            {"open": [1000.0], "close": [1000.0], "volume": [100.0]},
            index=pd.DatetimeIndex(["2020-03-02 21:00:00"], tz="UTC"),
        )
        out_stk = th._apply_corporate_actions_to_frame(Asset("GOOG"), df_stk, date(2020, 3, 1), date(2020, 3, 5))
        assert out_stk["close"].iloc[0] == pytest.approx(50.0)
        assert out_stk["dividend"].iloc[0] == pytest.approx(0.1)
        assert out_stk["volume"].iloc[0] == pytest.approx(2000.0)

    def test_placeholder_alignment_and_clamp_helpers(self):
        # restore_numeric_dtypes
        df_obj = pd.DataFrame({"num": ["1.5", "2.5"], "txt": ["a", "b"]})
        restored = th.restore_numeric_dtypes(df_obj)
        assert pd.api.types.is_numeric_dtype(restored["num"])
        assert restored["txt"].dtype == object

        # _align_day_index_to_market_close_utc with non-DatetimeIndex and datetime column
        df_day = pd.DataFrame({"close": [10.0], "datetime": ["2025-01-02"]}, index=["2025-01-02"])
        aligned = th._align_day_index_to_market_close_utc(df_day)
        assert isinstance(aligned.index, pd.DatetimeIndex)
        assert aligned.index[0].hour == 21  # 16:00 EST == 21:00 UTC
        # Idempotent second call
        assert th._align_day_index_to_market_close_utc(aligned).index.equals(aligned.index)

        # append_missing_markers: empty missing_dates strips placeholders; naive index localized
        df_with_ph = pd.DataFrame(
            {"close": [10.0, float("nan")], "missing": [False, True]},
            index=pd.DatetimeIndex(["2025-01-02 21:00:00", "2025-01-03 21:00:00"], tz="UTC"),
        )
        stripped = th.append_missing_markers(df_with_ph, [])
        assert len(stripped) == 1 and "missing" not in stripped.columns

        df_naive = pd.DataFrame({"close": [10.0]}, index=pd.DatetimeIndex(["2025-01-02 21:00:00"]))
        marked = th.append_missing_markers(df_naive, [date(2025, 1, 3)])
        assert marked["missing"].sum() == 1

        # remove_missing_markers
        assert th.remove_missing_markers(None, [date(2025, 1, 3)]) is None
        cleared = th.remove_missing_markers(marked, [date(2025, 1, 3)])
        assert cleared["missing"].sum() == 0

        # _clamp_option_end
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500, right="CALL")
        clamped = th._clamp_option_end(opt, date(2025, 2, 1))
        assert clamped.date() == date(2025, 1, 17)
        unclamped = th._clamp_option_end(opt, datetime(2025, 1, 10, 12, 0))
        assert unclamped.date() == date(2025, 1, 10)


# ==============================================================================
# 5. _convert_columnar_to_row_format & get_request (Downloader + Local HTTP)
# ==============================================================================


class TestConvertColumnarAndGetRequest:
    def test_convert_columnar_to_row_format(self):
        assert th._convert_columnar_to_row_format({}) == {"header": {"format": []}, "response": []}
        assert th._convert_columnar_to_row_format(None) == {"header": {"format": []}, "response": []}
        assert th._convert_columnar_to_row_format({"a": 123}) == {"header": {"format": []}, "response": {"a": 123}}
        assert th._convert_columnar_to_row_format({"a": [1, 2], "b": [3]}) == {
            "header": {"format": []},
            "response": {"a": [1, 2], "b": [3]},
        }
        out = th._convert_columnar_to_row_format({"a": [1, 2], "b": [3, 4]})
        assert out == {"header": {"format": ["a", "b"]}, "response": [[1, 3], [2, 4]]}

    def test_get_request_downloader_mode(self, monkeypatch):
        monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://localhost:8080")

        # Missing API key -> RuntimeError
        with pytest.raises(RuntimeError, match="DATADOWNLOADER_API_KEY is missing"):
            th.get_request("http://localhost:8080/v3/stock/history/eod", {}, {})

        monkeypatch.setenv("DATADOWNLOADER_API_KEY", "secret-key")

        # Invalid timeout envs fall back cleanly + check all endpoint timeout branches
        monkeypatch.setenv("THETADATA_QUEUE_LIST_TIMEOUT", "bad")
        captured_timeouts = []

        def fake_queue_request(url, params, headers, timeout=None):
            captured_timeouts.append((url, timeout))
            return {"header": {"format": ["c"]}, "response": [[1]]}

        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.queue_request", fake_queue_request)

        for path in [
            "/v3/option/list/strikes",
            "/v3/option/history/quote",
            "/v3/option/history/ohlc",
            "/v3/stock/history/eod",
            "/v3/terminal/status",
        ]:
            res = th.get_request(f"http://localhost:8080{path}", {}, {"symbol": "SPY"})
            assert res["response"] == [[1]]

        assert [t for _, t in captured_timeouts] == [600.0, 300.0, 300.0, 1800.0, 900.0]

        # TimeoutError wrapped cleanly
        monkeypatch.setattr(
            "lumibot.tools.data_downloader_queue_client.queue_request",
            lambda *a, **k: (_ for _ in ()).throw(TimeoutError("queue timeout")),
        )
        with pytest.raises(TimeoutError, match="ThetaData queue request timed out"):
            th.get_request("http://localhost:8080/v3/stock/history/eod", {}, {"symbol": "SPY"})

        # None on first page -> None
        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.queue_request", lambda *a, **k: None)
        assert th.get_request("http://localhost:8080/v3/stock/history/eod", {}, {}) is None

        # Multi-page pagination (including non-list page and None terminating page)
        pages = iter([
            {"header": {"format": ["c"], "next_page": "http://localhost:8080/page2"}, "response": [[1]]},
            {"header": {"format": ["c"], "next_page": "http://localhost:8080/page3"}, "response": [[2]]},
            None,
        ])
        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.queue_request", lambda *a, **k: next(pages))
        paged = th.get_request("http://localhost:8080/v3/stock/history/eod", {}, {})
        assert paged["response"] == [[1], [2]]

        # Non-dict result
        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.queue_request", lambda *a, **k: ["raw"])
        assert th.get_request("http://localhost:8080/v3/stock/history/eod", {}, {}) == ["raw"]

    def test_get_request_local_http_all_status_codes(self, monkeypatch):
        monkeypatch.setattr(th.time, "sleep", lambda _: None)
        monkeypatch.setattr(th, "check_connection", lambda **k: (None, True))
        monkeypatch.setattr(th, "start_theta_data_client", lambda **k: None)

        # Missing credentials -> ValueError
        with pytest.raises(ValueError, match="ThetaData credentials are required"):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})

        monkeypatch.setenv("THETADATA_USERNAME", "user")
        monkeypatch.setenv("THETADATA_PASSWORD", "pass")

        # 472 NO_DATA for option (with exp+strike+right), exp-only, and stock
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=472, text=""))
        assert th.get_request(
            "http://127.0.0.1:25503/v3/option/history/eod",
            {},
            {"symbol": "SPY", "expiration": "2025-01-17", "strike": "500", "right": "call", "start_date": "20250102", "end_date": "2025-01-03"},
        ) is None
        assert th.get_request(
            "http://127.0.0.1:25503/v3/option/list/strikes",
            {},
            {"symbol": "SPY", "expiration": "2025-01-17", "start_date": "?", "end_date": "short"},
        ) is None
        assert th.get_request("http://127.0.0.1:25503/v2/hist/stock/dividend", {}, {"root": "SPY"}) is None

        # 571 then 200 with pagination
        seq = iter([
            SimpleNamespace(status_code=571, text="starting"),
            SimpleNamespace(
                status_code=200,
                text="",
                json=lambda: {"header": {"format": ["c"], "next_page": "http://127.0.0.1:25503/p2"}, "response": [[1]]},
            ),
            SimpleNamespace(
                status_code=200,
                text="",
                json=lambda: {"header": {"format": ["c"], "next_page": "null"}, "response": [[2]]},
            ),
        ])
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: next(seq))
        res = th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {"symbol": "SPY"})
        assert res["response"] == [[1], [2]]

        # 474 disconnect: 1st retries, 2nd restarts, then succeeds; also exhausts restart_budget
        seq_474 = iter([
            SimpleNamespace(status_code=474, text="disconnected"),
            SimpleNamespace(status_code=474, text="disconnected"),
            SimpleNamespace(status_code=200, text="", json=lambda: {"header": {"format": ["c"]}, "response": [[9]]}),
        ])
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: next(seq_474))
        assert th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})["response"] == [[9]]

        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=474, text="disc"))
        with pytest.raises(ValueError, match="Cannot connect to Theta Data!"):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})

        # 500 BadSession: restarts once, check_connection fails once then succeeds, then BadSession again -> ThetaDataSessionInvalidError
        conn_calls = [0]

        def flaky_check(**k):
            conn_calls[0] += 1
            if conn_calls[0] == 2:
                raise th.ThetaDataConnectionError("not ready yet")
            return None, True

        monkeypatch.setattr(th, "check_connection", flaky_check)
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=500, text="BadSession error"))
        with pytest.raises(th.ThetaDataSessionInvalidError):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})

        monkeypatch.setattr(th, "check_connection", lambda **k: (None, True))

        # 410 GONE and 471/473/476
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=410, text="gone"))
        with pytest.raises(RuntimeError, match="410 GONE"):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})

        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=473, text="entitlement"))
        with pytest.raises(RuntimeError, match="rejected with status 473"):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})

        # 503 queue_full + non-JSON 503 + circuit breaker exceeded
        monkeypatch.setattr(th, "SERVICE_UNAVAILABLE_MAX_WAIT", 1.5)
        monkeypatch.setattr(th, "QUEUE_FULL_BACKOFF_BASE", 1.0)
        monkeypatch.setattr(th, "QUEUE_FULL_BACKOFF_JITTER", 0.0)
        seq_503 = iter([
            SimpleNamespace(status_code=503, text="", json=lambda: {"error": "queue_full", "active": 8, "waiting": 12}),
            SimpleNamespace(status_code=503, text="Service unavailable", json=MagicMock(side_effect=ValueError("no json"))),
        ])
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: next(seq_503))
        with pytest.raises(th.ThetaRequestError) as exc_503:
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})
        assert exc_503.value.status_code == 503

        # Non-200 generic retry limit -> ThetaRequestError
        monkeypatch.setattr(th, "HTTP_RETRY_LIMIT", 2)
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: SimpleNamespace(status_code=502, text="bad gw"))
        with pytest.raises(th.ThetaRequestError) as exc_502:
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})
        assert exc_502.value.status_code == 502

        # 200 with CSV fallback
        monkeypatch.setattr(
            th.requests,
            "get",
            lambda *a, **k: SimpleNamespace(
                status_code=200,
                text="close,volume\n100.0,500\n",
                json=MagicMock(side_effect=ValueError("not json")),
            ),
        )
        csv_res = th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})
        assert csv_res["header"]["format"] == ["close", "volume"]
        assert csv_res["response"] == [[100.0, 500.0]]

        # 200 with header.error_type == NO_DATA and OTHER_ERROR
        monkeypatch.setattr(
            th.requests,
            "get",
            lambda *a, **k: SimpleNamespace(
                status_code=200, text="", json=lambda: {"header": {"format": [], "error_type": "NO_DATA"}, "response": []}
            ),
        )
        assert th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {}) is None

        monkeypatch.setattr(
            th.requests,
            "get",
            lambda *a, **k: SimpleNamespace(
                status_code=200, text="", json=lambda: {"header": {"format": [], "error_type": "INVALID_REQ"}, "response": []}
            ),
        )
        with pytest.raises(ValueError, match="error_type=INVALID_REQ"):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})

        # Generic network exception retries -> ThetaRequestError; ThetaDataConnectionError re-raises immediately
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: (_ for _ in ()).throw(requests.ConnectionError("reset")))
        with pytest.raises(th.ThetaRequestError):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})

        monkeypatch.setattr(th.requests, "get", lambda *a, **k: (_ for _ in ()).throw(th.ThetaDataConnectionError("dead")))
        with pytest.raises(th.ThetaDataConnectionError):
            th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})


# ==============================================================================
# 6. get_historical_eod_data & get_historical_data
# ==============================================================================


class TestHistoricalEodAndIntraday:
    def test_get_historical_eod_data_edges_and_splitting(self, monkeypatch):
        # Unsupported asset_type
        with pytest.raises(ValueError, match="Unsupported asset_type"):
            th.get_historical_eod_data(Asset("BTC", asset_type="crypto"), datetime(2025, 1, 2), datetime(2025, 1, 3))

        # Option missing expiration or strike
        with pytest.raises(ValueError, match="missing expiration or strike"):
            th.get_historical_eod_data(SimpleNamespace(symbol="SPY", asset_type="option", expiration=None, strike=None), datetime(2025, 1, 2), datetime(2025, 1, 3))

        # Recursive split when "Too many days between start and end date" raised
        calls = []

        def fake_get_request(url, headers, querystring):
            calls.append((querystring["start_date"], querystring["end_date"]))
            if querystring["start_date"] == "2025-01-02" and querystring["end_date"] == "2025-01-05":
                raise RuntimeError("Too many days between start and end date (max 365 days)")
            return {
                "header": {"format": ["created", "open", "high", "low", "close", "volume", "bid", "ask"]},
                "response": [
                    [f"{querystring['start_date']}T16:00:00", 10.0, 12.0, 9.0, 11.0, 100, 10.9, 11.1],
                    [f"{querystring['start_date']}T16:00:00", 10.0, 12.0, 9.0, 11.0, 100, 10.9, 11.1],  # duplicate
                    [f"{querystring['end_date']}T16:00:00", 0.0, 0.0, 0.0, 0.0, 50, 0.0, 0.0],  # all-zero OHLC
                ],
            }

        monkeypatch.setattr(th, "get_request", fake_get_request)
        monkeypatch.setattr(th, "_apply_corporate_actions_to_frame", lambda asset, df, *a, **k: df)

        df = th.get_historical_eod_data(
            Asset("SPY", asset_type="stock"),
            datetime(2025, 1, 2),
            datetime(2025, 1, 5),
            include_nbbo=True,
        )
        assert len(calls) >= 3
        assert "bid" in df.columns
        # All-zero OHLC row converted to missing=True and NaN
        assert df["missing"].any()
        assert df.loc[df["missing"], "volume"].iloc[0] == 0

        # Empty response returns None
        monkeypatch.setattr(th, "get_request", lambda **k: None)
        assert th.get_historical_eod_data(Asset("SPY"), datetime(2025, 1, 2), datetime(2025, 1, 3)) is None

        # Single-day ThetaRequestError and ValueError re-raise
        monkeypatch.setattr(th, "get_request", lambda **k: (_ for _ in ()).throw(th.ThetaRequestError("fail", status_code=500)))
        with pytest.raises(th.ThetaRequestError):
            th.get_historical_eod_data(Asset("SPY"), datetime(2025, 1, 2), datetime(2025, 1, 2))

        monkeypatch.setattr(th, "get_request", lambda **k: (_ for _ in ()).throw(ValueError("bad value")))
        with pytest.raises(ValueError, match="bad value"):
            th.get_historical_eod_data(Asset("SPY"), datetime(2025, 1, 2), datetime(2025, 1, 2))

        # combine_datetime edge cases: nested response dict, nested list[dict], dateutil fallback, missing timestamp -> KeyError
        nested_payloads = [
            {"header": {"format": ["response"]}, "response": [[{"date": "Jan 02 2025 16:00 EST", "close": 10.0}]]},
            {"header": {"format": ["response"]}, "response": [[{"trade_date": "Jan 03 2025", "close": 11.0}]]},
        ]
        for payload in nested_payloads:
            monkeypatch.setattr(th, "get_request", lambda _p=payload, **k: _p)
            out = th.get_historical_eod_data(Asset("SPY"), datetime(2025, 1, 2), datetime(2025, 1, 3), apply_corporate_actions=False)
            assert out is not None and len(out) == 1

        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {"header": {"format": ["open", "close"]}, "response": [[1.0, 2.0]]},
        )
        with pytest.raises(KeyError, match="missing timestamp fields"):
            th.get_historical_eod_data(Asset("SPY"), datetime(2025, 1, 2), datetime(2025, 1, 2), apply_corporate_actions=False)

    def test_get_historical_data_all_paths(self, monkeypatch):
        # Unsupported (asset_type, datastyle)
        with pytest.raises(ValueError, match="Unsupported ThetaData history request"):
            th.get_historical_data(Asset("BTC", asset_type="crypto"), datetime(2025, 1, 2), datetime(2025, 1, 3), 60000)

        # No trading days (Saturday to Sunday)
        assert th.get_historical_data(Asset("SPY"), datetime(2025, 1, 4), datetime(2025, 1, 5), 60000) is None

        # Index OHLC with SPXW -> SPX alias: None response, empty response, valid response
        spxw = Asset("SPXW", asset_type="index")
        monkeypatch.setattr(th, "get_request", lambda **k: None)
        assert th.get_historical_data(spxw, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 10, 0), 60000, download_timespan="minute") is None

        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {"response": [{"timestamp": "2025-01-02 09:30:00", "open": 5900, "high": 5910, "low": 5895, "close": 5905}]},
        )
        df_idx = th.get_historical_data(spxw, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 10, 0), 60000, download_timespan="minute")
        assert len(df_idx) == 1

        # Index quote with session_time_override
        df_idx_q = th.get_historical_data(
            spxw,
            datetime(2025, 1, 2, 9, 30),
            datetime(2025, 1, 2, 10, 0),
            60000,
            datastyle="quote",
            session_time_override=("09:30:00", "09:35:00"),
        )
        assert df_idx_q is not None and len(df_idx_q) == 1

        # Option missing expiration / missing strike
        with pytest.raises(ValueError, match="Expiration date missing"):
            th.get_historical_data(SimpleNamespace(symbol="SPY", asset_type="option", expiration=None, strike=500, right="CALL"), datetime(2025, 1, 2), datetime(2025, 1, 2), 60000)
        with pytest.raises(ValueError, match="Strike missing"):
            th.get_historical_data(SimpleNamespace(symbol="SPY", asset_type="option", expiration=date(2025, 1, 17), strike=None, right="CALL"), datetime(2025, 1, 2), datetime(2025, 1, 2), 60000)

        # Nested option payload: [{"contract": {...}, "data": [{timestamp, bid, ask}]}]
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="PUT")
        monkeypatch.setattr(th, "_get_option_query_strike", lambda *a, **k: 500.0)
        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {
                "response": [
                    {
                        "contract": {"symbol": "SPY"},
                        "data": [{"timestamp": "2025-01-02 09:30:00", "bid": 2.1, "ask": 2.3}],
                    }
                ]
            },
        )
        df_opt = th.get_historical_data(opt, date(2025, 1, 2), date(2025, 1, 3), 60000, datastyle="quote")
        assert df_opt is not None and len(df_opt) == 1  # deduplicated across 2 days returning same ts

        # All days returning empty -> None
        monkeypatch.setattr(th, "get_request", lambda **k: {"header": {"format": ["timestamp"]}, "response": []})
        assert th.get_historical_data(Asset("SPY"), date(2025, 1, 2), date(2025, 1, 2), 60000) is None


# ==============================================================================
# 7. Cache, Snapshot, Missing Dates, update_cache, update_df, get_price_data
# ==============================================================================


class TestCacheSnapshotAndGetPriceData:
    def test_snapshot_filename_and_cached_wrapper(self, monkeypatch):
        opt_no_exp = SimpleNamespace(symbol="SPY", asset_type="option", expiration=None, strike=500, right="CALL")
        with pytest.raises(ValueError, match="Expiration date is required"):
            th.build_snapshot_cache_filename(
                opt_no_exp, trading_day=date(2025, 1, 2), interval_label="1m", start_time="09:30:00", end_time="16:00:00", datastyle="quote"
            )

        stock = Asset("AAPL", asset_type="stock")
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        snap_path = th.build_snapshot_cache_filename(
            opt, trading_day=date(2025, 1, 2), interval_label="1m", start_time="09:30:00", end_time="16:00:00", datastyle="quote"
        )
        assert "option_SPY_250117_500.0_CALL_snapshot_20250102" in snap_path.name

        # Multi-day falls through to get_historical_data
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: pd.DataFrame({"bid": [1.0]}))
        res_multi = th.get_historical_data_snapshot_cached(
            stock, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 3, 16, 0), 60000
        )
        assert len(res_multi) == 1

        # S3_READONLY falls through to get_historical_data
        ro_cache = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READONLY,
            ensure_local_file=MagicMock(return_value=False),
        )
        monkeypatch.setattr(th, "get_backtest_cache", lambda: ro_cache)
        monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: ro_cache)
        res_ro = th.get_historical_data_snapshot_cached(
            stock, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 10, 0), 60000
        )
        assert len(res_ro) == 1

        # Normal RW cache: CI mode with missing cache returns None
        rw_cache = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            ensure_local_file=MagicMock(side_effect=RuntimeError("s3 miss")),
            remote_key_for=MagicMock(return_value=None),
            _settings=None,
        )
        monkeypatch.setattr(th, "get_backtest_cache", lambda: rw_cache)
        monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: rw_cache)
        monkeypatch.setenv("CI", "1")
        assert th.get_historical_data_snapshot_cached(
            opt, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 9, 35), 60000
        ) is None
        monkeypatch.delenv("CI")

        # Fetch raises -> writes placeholder & returns None; subsequent call hits placeholder-only cache
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("500 error")))
        assert th.get_historical_data_snapshot_cached(
            opt, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 9, 35), 60000
        ) is None
        assert snap_path.exists()

        # Subsequent call reads placeholder-only option snapshot cache without calling get_historical_data
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not fetch")))
        cached_ph = th.get_historical_data_snapshot_cached(
            opt, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 9, 35), 60000
        )
        assert cached_ph is not None and cached_ph["missing"].all()

        # Partial-session option cache triggers refetch; full-session option cache returns hit
        tz = th.LUMIBOT_DEFAULT_PYTZ
        partial_df = pd.DataFrame(
            {"bid": [1.0], "ask": [1.2], "missing": [False]},
            index=pd.DatetimeIndex([tz.localize(datetime(2025, 1, 2, 10, 0))], name="datetime").tz_convert("UTC"),
        )
        th.update_cache(snap_path, partial_df, None)

        full_df = pd.DataFrame(
            {"bid": [1.0, 1.5], "ask": [1.2, 1.7], "missing": [False, False]},
            index=pd.DatetimeIndex(
                [tz.localize(datetime(2025, 1, 2, 9, 30)), tz.localize(datetime(2025, 1, 2, 16, 0))],
                name="datetime",
            ).tz_convert("UTC"),
        )
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: full_df)
        refetched = th.get_historical_data_snapshot_cached(
            opt, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 9, 35), 60000
        )
        assert len(refetched) == 2

        # Now full session cached -> direct hit (merged partial + full = 3 rows)
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should hit")))
        hit = th.get_historical_data_snapshot_cached(
            opt, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 9, 35), 60000
        )
        assert len(hit) == 3

        # Stock snapshot fetch returns empty -> writes placeholder; non-empty -> returns cached
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: pd.DataFrame())
        empty_res = th.get_historical_data_snapshot_cached(
            stock, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 9, 35), 60000
        )
        assert empty_res.empty
        # Now cached stock snapshot returns hit
        hit_stk = th.get_historical_data_snapshot_cached(
            stock, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 9, 35), 60000
        )
        assert hit_stk is not None

    def test_load_cache_arrow_filter_zero_ohlc_and_hash(self, monkeypatch, tmp_path):
        # Missing file -> None
        assert th.load_cache(tmp_path / "nope.parquet") is None

        # Intraday option cache with empty filtered slice falls back to full read + converts all-zero OHLC option row to placeholder
        opt_cache = tmp_path / "option_SPY_250117_500.0_CALL_minute_ohlc.parquet"
        df_raw = pd.DataFrame({
            "datetime": [
                pd.Timestamp("2025-01-02 14:30:00+00:00"),
                pd.Timestamp("2025-01-02 14:31:00+00:00"),
            ],
            "open": [0.0, 2.0],
            "high": [0.0, 2.5],
            "low": [0.0, 1.9],
            "close": [0.0, 2.2],
            "volume": [0, 10],
            "expiration": ["2025-01-17", "2025-01-17"],
            "strike": [500.0, 500.0],
            "right": ["CALL", "CALL"],
        })
        df_raw.to_parquet(opt_cache, engine="pyarrow")

        # Requesting an out-of-range slice triggers empty fallback for small option cache
        loaded = th.load_cache(opt_cache, start=date(2025, 1, 10), end=date(2025, 1, 11))
        assert len(loaded) == 2
        assert bool(loaded["missing"].iloc[0]) is True

        # Stock cache: all-zero OHLC without quote is dropped; with actionable quote is kept
        stk_cache = tmp_path / "stock_SPY_minute_ohlc.parquet"
        df_stk = pd.DataFrame({
            "datetime": [
                pd.Timestamp("2025-01-02 14:30:00"),  # naive -> localized to UTC
                pd.Timestamp("2025-01-02 14:31:00"),
                pd.Timestamp("2025-01-02 14:32:00"),
            ],
            "open": [0.0, 0.0, 500.0],
            "high": [0.0, 0.0, 501.0],
            "low": [0.0, 0.0, 499.0],
            "close": [0.0, 0.0, 500.5],
            "bid": [0.0, 499.9, 500.4],
            "ask": [0.0, 500.1, 500.6],
        })
        df_stk.to_parquet(stk_cache, engine="pyarrow")
        loaded_stk = th.load_cache(
            stk_cache,
            start=datetime(2025, 1, 2, 9, 0),
            end=datetime(2025, 1, 2, 10, 0),
        )
        assert len(loaded_stk) == 2

        # _hash_file: missing, hit, cache eviction > 1000, read error
        assert th._hash_file(tmp_path / "missing.bin") is None
        h1 = th._hash_file(stk_cache)
        h2 = th._hash_file(stk_cache)
        assert h1 == h2 and h1 is not None
        # Populate >1000 entries to exercise eviction
        for i in range(1005):
            th._FILE_HASH_CACHE[(f"k{i}", float(i))] = "x"
        tmp_file = tmp_path / "evict.bin"
        tmp_file.write_bytes(b"hello")
        assert th._hash_file(tmp_file) is not None
        assert len(th._FILE_HASH_CACHE) < 600

        monkeypatch.setattr(Path, "open", lambda *a, **k: (_ for _ in ()).throw(OSError("denied")))
        th._FILE_HASH_CACHE.clear()
        assert th._hash_file(tmp_file) is None

    def test_update_cache_atomic_upload_and_update_df(self, monkeypatch, tmp_path):
        cache_file = tmp_path / "stock_AAPL_day_ohlc.parquet"
        # Empty df_all and no missing_dates -> no-op
        th.update_cache(cache_file, None, None)
        assert not cache_file.exists()

        # Mock S3_READWRITE atomic upload success
        fake_client = MagicMock()
        s3_mgr = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            _get_client=lambda: fake_client,
            remote_key_for=lambda p, payload=None: f"prefix/{p.name}",
            _settings=SimpleNamespace(bucket="test-bucket"),
        )
        monkeypatch.setattr(th, "get_backtest_cache", lambda: s3_mgr)

        df1 = pd.DataFrame(
            {"open": [10.0], "high": [11.0], "low": [9.0], "close": [10.5], "volume": [100]},
            index=pd.DatetimeIndex(["2025-01-02 21:00:00"], tz="UTC", name="datetime"),
        )
        th.update_cache(cache_file, df1, None, missing_dates=[date(2025, 1, 3)], remote_payload={"symbol": "AAPL"})
        assert cache_file.exists()
        assert fake_client.upload_file.call_count >= 1
        assert fake_client.copy.call_count >= 1

        # Equal df_cached -> skips write
        cached_loaded = th.load_cache(cache_file)
        fake_client.reset_mock()
        th.update_cache(cache_file, cached_loaded, cached_loaded)
        fake_client.upload_file.assert_not_called()

        # Missing remote_key / missing bucket paths
        s3_mgr.remote_key_for = lambda p, payload=None: None
        df2 = pd.DataFrame(
            {"open": [12.0], "high": [13.0], "low": [11.0], "close": [12.5], "volume": [200]},
            index=pd.DatetimeIndex(["2025-01-06 21:00:00"], tz="UTC", name="datetime"),
        )
        th.update_cache(cache_file, df2, cached_loaded)

        s3_mgr.remote_key_for = lambda p, payload=None: "key"
        s3_mgr._settings = None
        df3 = pd.DataFrame(
            {"open": [14.0], "high": [15.0], "low": [13.0], "close": [14.5], "volume": [300]},
            index=pd.DatetimeIndex(["2025-01-07 21:00:00"], tz="UTC", name="datetime"),
        )
        th.update_cache(cache_file, df3, cached_loaded)

        # update_df error & edge paths
        with pytest.raises(KeyError, match="datetime"):
            th.update_df(None, pd.DataFrame({"close": [1.0]}))

        # Option payload all-zero OHLC -> placeholder; Stock all-zero with quote -> kept; without quote -> dropped
        opt_rows = pd.DataFrame({
            "datetime": pd.to_datetime(["2025-01-02 09:30:00", "2025-01-02 09:31:00"]),
            "open": [0.0, 1.0],
            "high": [0.0, 1.2],
            "low": [0.0, 0.9],
            "close": [0.0, 1.1],
            "volume": [0, 5],
            "expiration": ["2025-01-17", "2025-01-17"],
            "strike": [500.0, 500.0],
            "right": ["CALL", "CALL"],
        })
        out_opt = th.update_df(None, opt_rows)
        assert bool(out_opt["missing"].iloc[0]) is True

        stk_rows = pd.DataFrame({
            "datetime": pd.to_datetime(["2025-01-02 09:30:00", "2025-01-02 09:31:00"]),
            "open": [0.0, 0.0],
            "high": [0.0, 0.0],
            "low": [0.0, 0.0],
            "close": [0.0, 0.0],
            "bid": [0.0, 100.0],
            "ask": [0.0, 100.5],
        })
        out_stk = th.update_df(None, stk_rows)
        assert len(out_stk) == 1

    def test_get_price_data_day_and_intraday_paths(self, monkeypatch):
        stock = Asset("AAPL", asset_type="stock")
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")

        # return_polars raises
        with pytest.raises(ValueError, match="polars"):
            th.get_price_data(stock, datetime(2025, 1, 2), datetime(2025, 1, 3), return_polars=True)

        # Inverted window -> empty DataFrame
        assert th.get_price_data(stock, datetime(2025, 1, 10), datetime(2025, 1, 2)).empty

        # Unsupported timespan -> ValueError
        with pytest.raises(ValueError, match="Unsupported timespan"):
            th.get_price_data(stock, datetime(2025, 1, 2), datetime(2025, 1, 3), timespan="3minute")

        # All future dates on day timespan -> placeholders only
        fut_start = datetime.now(pytz.UTC) + timedelta(days=30)
        fut_end = fut_start + timedelta(days=3)
        fut_res = th.get_price_data(stock, fut_start, fut_end, timespan="day")
        assert fut_res.empty

        # Day cache miss with empty EOD (option expired & stock)
        monkeypatch.setattr(th, "get_historical_eod_data", lambda **k: None)
        exp_res = th.get_price_data(opt, datetime(2025, 1, 20), datetime(2025, 1, 22), timespan="day")
        assert exp_res.empty

        # Day cache miss with partial EOD rows -> merges + records placeholders + trims
        def fake_eod(**k):
            return pd.DataFrame(
                {"open": [100.0], "high": [102.0], "low": [99.0], "close": [101.0], "volume": [1000]},
                index=pd.DatetimeIndex(["2025-01-02 00:00:00"], tz="UTC", name="datetime"),
            )

        monkeypatch.setattr(th, "get_historical_eod_data", fake_eod)
        monkeypatch.setattr(th, "_apply_corporate_actions_to_frame", lambda a, df, *ar, **kw: df)
        day_res = th.get_price_data(stock, datetime(2025, 1, 2), datetime(2025, 1, 3), timespan="day")
        assert len(day_res) == 1

        # Second call with preserve_full_history=True hits cache (with placeholder present)
        # First force corrupt duplicate index in cache to test integrity failure deletion
        cache_file = th.build_cache_filename(stock, "day", "ohlc")
        dup_df = pd.DataFrame({
            "datetime": [pd.Timestamp("2025-01-02 21:00:00+00:00"), pd.Timestamp("2025-01-02 21:00:00+00:00")],
            "open": [100.0, 100.0],
            "high": [102.0, 102.0],
            "low": [99.0, 99.0],
            "close": [101.0, 101.0],
            "volume": [1000, 1000],
            "missing": [False, False],
        })
        dup_df.to_parquet(cache_file, engine="pyarrow")
        # Re-calling deletes corrupt cache and refetches
        day_res2 = th.get_price_data(stock, datetime(2025, 1, 2), datetime(2025, 1, 2), timespan="day", preserve_full_history=True)
        assert len(day_res2) >= 1

        # Sidecar mismatch warning keeps cache
        sidecar = th._cache_sidecar_path(cache_file)
        sidecar.write_text(json.dumps({"rows": 999, "placeholders": 0}))
        day_res3 = th.get_price_data(stock, datetime(2025, 1, 2), datetime(2025, 1, 2), timespan="day")
        assert len(day_res3) == 1

        # Option schema upgrade for include_eod_nbbo=True when bid/ask missing
        opt_eod_cache = th.build_cache_filename(opt, "day", "ohlc")
        opt_eod_cache.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({
            "datetime": [pd.Timestamp("2025-01-02 21:00:00+00:00")],
            "open": [2.0], "high": [2.5], "low": [1.8], "close": [2.1], "volume": [10], "missing": [False],
        }).to_parquet(opt_eod_cache, engine="pyarrow")
        eod_called = []

        def fake_eod_nbbo(**k):
            eod_called.append(k)
            return pd.DataFrame(
                {"open": [2.0], "high": [2.5], "low": [1.8], "close": [2.1], "volume": [10], "bid": [2.0], "ask": [2.2]},
                index=pd.DatetimeIndex(["2025-01-02 21:00:00"], tz="UTC", name="datetime"),
            )

        monkeypatch.setattr(th, "get_historical_eod_data", fake_eod_nbbo)
        nbbo_res = th.get_price_data(opt, datetime(2025, 1, 2), datetime(2025, 1, 2), timespan="day", include_eod_nbbo=True)
        assert eod_called and "bid" in nbbo_res.columns

        # Intraday multi-chunk (MAX_DAYS=2) with ThreadPoolExecutor: one chunk succeeds, one fails
        monkeypatch.setattr(th, "MAX_DAYS", 2)
        monkeypatch.setenv("IS_BACKTESTING", "true")
        chunk_calls = [0]

        def fake_hist(asset, start_dt, end_dt, ivl, **k):
            chunk_calls[0] += 1
            if chunk_calls[0] == 1:
                raise RuntimeError("chunk transient fail")
            return pd.DataFrame(
                {
                    "open": [100.0, 101.0],
                    "high": [101.0, 102.0],
                    "low": [99.5, 100.5],
                    "close": [100.5, 101.5],
                    "volume": [10, 20],
                },
                index=pd.DatetimeIndex(
                    ["2025-01-06 14:30:00+00:00", "2025-01-06 21:00:00+00:00"],
                    name="datetime",
                ),
            )

        monkeypatch.setattr(th, "get_historical_data", fake_hist)
        intra_res = th.get_price_data(
            Asset("MSFT", asset_type="stock"),
            datetime(2025, 1, 2, 0, 0),
            datetime(2025, 1, 7, 0, 0),
            timespan="minute",
            datastyle="ohlc",
        )
        assert chunk_calls[0] >= 2
        assert intra_res is not None

        # Intraday cache hit with date-only start/end & midnight end & naive tz
        msft = Asset("MSFT", asset_type="stock")
        msft_cache = th.build_cache_filename(msft, "minute", "ohlc")
        pd.DataFrame({
            "datetime": [
                pd.Timestamp("2025-01-06 14:30:00+00:00"),
                pd.Timestamp("2025-01-06 21:00:00+00:00"),
            ],
            "open": [100.0, 101.0],
            "high": [101.0, 102.0],
            "low": [99.5, 100.5],
            "close": [100.5, 101.5],
            "volume": [10, 20],
            "missing": [False, False],
        }).to_parquet(msft_cache, engine="pyarrow")
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should hit")))
        hit_intra = th.get_price_data(msft, datetime(2025, 1, 6, 9, 0), datetime(2025, 1, 7, 0, 0), timespan="minute")
        assert len(hit_intra) == 2

        # Also test midnight-end normalization when preserve_full_history=False with stubbed load_cache
        monkeypatch.setattr(th, "load_cache", lambda p: pd.read_parquet(p).set_index("datetime"))
        hit_stub = th.get_price_data(msft, datetime(2025, 1, 6, 9, 0), datetime(2025, 1, 6, 0, 0), timespan="minute")
        assert hit_stub is not None

        # get_trading_dates inverted returns []
        assert th.get_trading_dates(stock, date(2025, 1, 10), date(2025, 1, 2)) == []


# ==============================================================================
# 8. Expiry Mapping, Strike Normalization, build_historical_chain & get_chains_cached
# ==============================================================================


class TestChainsAndExpiryMapping:
    def test_expiry_normalization_mapping_and_strike_helpers(self):
        # _normalize_expiration_value
        assert th._normalize_expiration_value(None) is None
        assert th._normalize_expiration_value(float("nan")) is None
        assert th._normalize_expiration_value(0) is None
        assert th._normalize_expiration_value(20250117) == "2025-01-17"
        assert th._normalize_expiration_value("  ") is None
        assert th._normalize_expiration_value("20250117") == "2025-01-17"
        assert th._normalize_expiration_value("2025-01-17") == "2025-01-17"
        assert th._normalize_expiration_value("bad") is None

        # _register_thetadata_expiry_map_from_chain: Saturday, Sunday, and Friday-preferred override
        th._register_thetadata_expiry_map_from_chain("", {})
        th._register_thetadata_expiry_map_from_chain("CVNA", {"Chains": "bad"})
        th._register_thetadata_expiry_map_from_chain(
            "CVNA",
            {
                "Chains": {
                    "CALL": {"2025-01-18": [100.0], "20250117": [100.0], "2025-01-19": [100.0], "": [], "bad-date": []},
                    "PUT": {"2025-01-18": [100.0]},
                }
            },
        )
        # Friday 2025-01-17 should win over Saturday 2025-01-18 and Sunday 2025-01-19
        assert th._thetadata_option_query_expiration(datetime(2025, 1, 17, 10, 0), symbol="CVNA") == date(2025, 1, 17)
        # Heuristic maps 3rd Friday to Saturday when unmapped
        assert th._thetadata_option_query_expiration_heuristic(datetime(2025, 1, 17)) == date(2025, 1, 18)

        # _isoformat_cache_payload_value & _option_provider_expiration_for_asset
        assert th._isoformat_cache_payload_value(datetime(2025, 1, 17, 12, 0)) == "2025-01-17"
        assert th._isoformat_cache_payload_value(date(2025, 1, 17)) == "2025-01-17"
        assert th._isoformat_cache_payload_value(123) == 123
        assert th._isoformat_cache_payload_value(object()).startswith("<object")

        assert th._option_provider_expiration_for_asset(Asset("SPY")) is None
        opt_cvna = Asset("CVNA", asset_type="option", expiration=date(2025, 1, 17), strike=100.0, right="CALL")
        assert th._option_provider_expiration_for_asset(opt_cvna) == date(2025, 1, 17)

        # _placeholder_option_cache_needs_provider_expiry_refresh
        assert th._placeholder_option_cache_needs_provider_expiry_refresh(Asset("SPY"), None, None) is False
        assert th._placeholder_option_cache_needs_provider_expiry_refresh(
            opt_cvna,
            {"cache_payload": {"provider_expiration": date(2025, 1, 18)}},
            {"provider_expiration": date(2025, 1, 17)},
        ) is True
        assert th._placeholder_option_cache_needs_provider_expiry_refresh(
            opt_cvna,
            None,
            None,
            allow_legacy_without_payload=True,
        ) is True
        assert th._placeholder_option_cache_needs_provider_expiry_refresh(
            opt_cvna,
            None,
            None,
            allow_legacy_without_payload=False,
        ) is False

        # _normalize_strike_value
        assert th._normalize_strike_value(None) is None
        assert th._normalize_strike_value("bad") is None
        assert th._normalize_strike_value(-5) is None
        assert th._normalize_strike_value(4500000) == 4500.0
        assert th._normalize_strike_value(18000) == 18000.0

    def test_build_historical_chain_spx_prefetch_errors_and_splits(self, monkeypatch):
        with pytest.raises(ValueError, match="as_of_date must be provided"):
            th.build_historical_chain(Asset("SPY"), None)

        # Empty expirations -> None
        monkeypatch.setattr(th, "get_request", lambda **k: None)
        assert th.build_historical_chain(Asset("SPY"), date(2025, 1, 2)) is None

        # Missing expiration column -> None
        monkeypatch.setattr(th, "get_request", lambda **k: {"header": {"format": ["other"]}, "response": [[1]]})
        assert th.build_historical_chain(Asset("SPY"), date(2025, 1, 2)) is None

        # SPX + SPXW with >50 expirations (exercises head+tail optimization + queue_client errors & 472 & splits)
        exps = [(date(2025, 1, 2) + timedelta(days=i)).isoformat() for i in range(60)]

        def fake_exp_req(url, headers, querystring):
            sym = querystring["symbol"]
            if sym == "SPX":
                return {"header": {"format": ["expiration"]}, "response": [["2025-01-17"], ["2025-02-21"]]}
            return {"header": {"format": ["expiration"]}, "response": [[e] for e in exps]}

        monkeypatch.setattr(th, "get_request", fake_exp_req)

        class _FakeQueueClient:
            max_concurrent = 4

            def __init__(self):
                self.n = 0

            def check_or_submit(self, method, path, query_params, headers):
                self.n += 1
                return f"req-{self.n}-{query_params['expiration']}", "pending", False

            def wait_for_result(self, request_id, timeout=None):
                idx = int(request_id.split("-")[1])
                if idx == 1:
                    return None, 472
                if idx == 2:
                    raise TimeoutError("strike timeout")
                if idx == 3:
                    raise RuntimeError("boom")
                if idx == 4:
                    return {"header": {"format": ["other"]}, "response": [[1]]}, 200
                if idx == 5:
                    return {"header": {"format": ["strike"]}, "response": [[0]]}, 200
                return {"header": {"format": ["strike"]}, "response": [[5900.0], [5950.0]]}, 200

        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.get_queue_client", lambda: _FakeQueueClient())
        monkeypatch.setattr(th, "_get_theta_splits", lambda *a, **k: pd.DataFrame())

        chain = th.build_historical_chain(Asset("SPX", asset_type="index"), date(2025, 1, 2), max_expirations=10)
        assert chain is not None
        assert chain["UnderlyingSymbol"] == "SPX"
        assert len(chain["Chains"]["CALL"]) >= 50

        # Stock chain with forward split + reference price log-space strike selection
        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {"header": {"format": ["expiration"]}, "response": [["2020-01-01"], ["2020-06-19"], ["2025-01-17"]]},
        )

        class _SplitQueueClient:
            max_concurrent = 2

            def check_or_submit(self, method, path, query_params, headers):
                return f"req-{query_params['expiration']}", "pending", False

            def wait_for_result(self, request_id, timeout=None):
                # Mix of pre-split (1320) and already post-split (65) strikes
                return {"header": {"format": ["strike"]}, "response": [[1320.0], [65.0]]}, 200

        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.get_queue_client", lambda: _SplitQueueClient())
        monkeypatch.setattr(
            th,
            "_get_theta_splits",
            lambda *a, **k: pd.DataFrame({"event_date": pd.to_datetime(["2022-07-18"], utc=True), "ratio": [20.0]}),
        )
        monkeypatch.setattr(
            th,
            "get_price_data",
            lambda **k: pd.DataFrame({"close": [60.0]}, index=pd.DatetimeIndex(["2020-03-02"], tz="UTC")),
        )
        split_chain = th.build_historical_chain(
            Asset("GOOG", asset_type="stock"),
            date(2020, 3, 2),
            chain_constraints={"min_expiration_date": date(2020, 4, 1), "max_expiration_date": date(2021, 1, 1)},
        )
        assert split_chain is not None
        assert split_chain["Chains"]["CALL"]["2020-06-19"] == [65.0, 66.0]

        # Test consecutive_strike_misses stopping scan + empty chain returning None
        class _EmptyQueueClient:
            max_concurrent = 2

            def check_or_submit(self, *a, **k):
                return "req-empty", "pending", False

            def wait_for_result(self, *a, **k):
                return None, 472

        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.get_queue_client", lambda: _EmptyQueueClient())
        assert th.build_historical_chain(
            Asset("GOOG", asset_type="stock"),
            date(2020, 3, 2),
            max_consecutive_misses=1,
            chain_constraints={"max_expiration_date": date(2021, 1, 1)},
        ) is None

    def test_get_expirations_get_strikes_and_get_chains_cached(self, monkeypatch):
        # get_expirations
        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {"header": {"format": ["expiration"]}, "response": [[20250110], [20250117], [None]]},
        )
        assert th.get_expirations("SPY", date(2025, 1, 15)) == ["2025-01-17"]

        monkeypatch.setattr(th, "get_request", lambda **k: {"header": {"format": ["other"]}, "response": [[1]]})
        assert th.get_expirations("SPY", date(2025, 1, 15)) == []

        # get_strikes
        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {"header": {"format": ["strike"]}, "response": [[500.0], [505.0], [0]]},
        )
        assert th.get_strikes("SPY", date(2025, 1, 17)) == [500.0, 505.0]
        monkeypatch.setattr(th, "get_request", lambda **k: {"header": {"format": ["other"]}, "response": [[1]]})
        assert th.get_strikes("SPY", date(2025, 1, 17)) == []

        # get_chains_cached: None current_date
        assert th.get_chains_cached(Asset("SPY"), None) is None

        # Write various invalid/outdated/expired/valid chain files to exercise all scan filters
        spy = Asset("SPY", asset_type="stock")
        chain_folder = Path(th.LUMIBOT_CACHE_FOLDER) / "thetadata" / "stock" / "option_chains"
        chain_folder.mkdir(parents=True, exist_ok=True)

        # Bad filename, wrong date, future date, too-old equity date, outdated version, expired chain, valid chain
        (chain_folder / "SPY_notadate.parquet").write_bytes(b"x")
        (chain_folder / "SPY_2025-02-01.parquet").write_bytes(b"x")  # future relative to 2025-01-15
        (chain_folder / "SPY_2024-12-01.parquet").write_bytes(b"x")  # older than 7 days

        pd.DataFrame({"data": [{"_chain_cache_version": 1, "Chains": {"CALL": {"2025-01-17": [500.0]}, "PUT": {"2025-01-17": [500.0]}}}]}).to_parquet(
            chain_folder / "SPY_2025-01-14.parquet", engine="pyarrow"
        )
        pd.DataFrame({"data": [{"_chain_cache_version": th.THETADATA_CHAIN_CACHE_VERSION, "Chains": {"CALL": {"2025-01-10": [500.0]}, "PUT": {"2025-01-10": [500.0]}}}]}).to_parquet(
            chain_folder / "SPY_2025-01-13.parquet", engine="pyarrow"
        )
        valid_chain = {
            "Multiplier": 100,
            "Exchange": "SMART",
            "Chains": {"CALL": {"2025-01-17": [500.0]}, "PUT": {"2025-01-17": [500.0]}},
            "_chain_cache_version": th.THETADATA_CHAIN_CACHE_VERSION,
        }
        pd.DataFrame({"data": [valid_chain]}).to_parquet(
            chain_folder / "SPY_2025-01-12.parquet", engine="pyarrow"
        )

        # Mock remote cache to exercise .s3key marker check & upload
        s3_mgr = SimpleNamespace(
            enabled=True,
            ensure_local_file=MagicMock(side_effect=RuntimeError("hydrate err")),
            remote_key_for=MagicMock(return_value="s3/spy_chain.parquet"),
            on_local_update=MagicMock(),
        )
        monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: s3_mgr)

        reused = th.get_chains_cached(spy, date(2025, 1, 15), chain_constraints={"min_expiration_date": "2025-01-16"})
        assert reused["UnderlyingSymbol"] == "SPY"
        s3_mgr.on_local_update.assert_called()

        # Cache miss when min_expiration_date exceeds cached max -> build_historical_chain called
        monkeypatch.setattr(th, "build_historical_chain", lambda **k: None)
        empty_built = th.get_chains_cached(spy, date(2025, 1, 15), chain_constraints={"min_expiration_date": date(2025, 6, 1)})
        assert empty_built["Chains"] == {"CALL": {}, "PUT": {}}

        built_data = {
            "Multiplier": 100,
            "Exchange": "SMART",
            "Chains": {"CALL": {"2025-06-20": [500.0]}, "PUT": {"2025-06-20": [500.0]}},
            "UnderlyingSymbol": "SPY",
            "_chain_cache_version": th.THETADATA_CHAIN_CACHE_VERSION,
        }
        monkeypatch.setattr(th, "build_historical_chain", lambda **k: built_data)
        saved = th.get_chains_cached(spy, date(2025, 1, 15), chain_constraints={"min_expiration_date": date(2025, 6, 1)})
        assert saved["Chains"]["CALL"]["2025-06-20"] == [500.0]
        assert (chain_folder / "SPY_2025-01-15.parquet").exists()


# ==============================================================================
# 9. Targeted Polish Pass for Remaining High-Yield Branches
# ==============================================================================


class TestHelperRemainingGaps:
    def test_eod_option_and_dateutil_fallback(self, monkeypatch):
        opt = Asset("SPX", asset_type="option", expiration=date(2025, 1, 10), strike=5900.0, right="PUT")
        captured = []

        def fake_req(url, headers, querystring):
            captured.append(querystring)
            return {
                "header": {"format": ["created", "open", "high", "low", "close", "volume"]},
                "response": [["2025-01-02 16:00:00", 10.0, 11.0, 9.0, 10.5, 50]],
            }

        monkeypatch.setattr(th, "get_request", fake_req)
        monkeypatch.setattr(th, "_apply_corporate_actions_to_frame", lambda a, df, *ar, **kw: df)
        df = th.get_historical_eod_data(opt, datetime(2025, 1, 2), datetime(2025, 1, 2))
        assert df is not None and len(df) == 1
        assert captured[0]["symbol"] == "SPXW"
        assert captured[0]["right"] == "put"

        # Force pd.to_datetime to return NaT for string timestamp so dateutil_parser path runs (naive & tz-aware)
        real_to_dt = pd.to_datetime

        def selective_to_dt(val, *a, **k):
            if isinstance(val, str) and val.startswith("DU_"):
                return pd.NaT
            return real_to_dt(val, *a, **k)

        monkeypatch.setattr(pd, "to_datetime", selective_to_dt)
        monkeypatch.setattr(
            th.dateutil_parser,
            "parse",
            lambda s: datetime(2025, 1, 2, 16, 0) if "NAIVE" in s else datetime(2025, 1, 2, 16, 0, tzinfo=timezone.utc),
        )
        monkeypatch.setattr(
            th,
            "get_request",
            lambda **k: {
                "header": {"format": ["created", "open", "high", "low", "close"]},
                "response": [
                    ["DU_NAIVE", 1.0, 2.0, 0.5, 1.5],
                    ["DU_AWARE", 1.0, 2.0, 0.5, 1.5],
                ],
            },
        )
        df_du = th.get_historical_eod_data(Asset("SPY"), datetime(2025, 1, 2), datetime(2025, 1, 2), apply_corporate_actions=False)
        assert df_du is not None and len(df_du) == 1

    def test_get_price_data_remote_hydrate_ci_intraday_coverage_and_single_chunk(self, monkeypatch):
        stock = Asset("NVDA", asset_type="stock")
        opt = Asset("CVNA", asset_type="option", expiration=date(2025, 1, 17), strike=200.0, right="CALL")

        # 1) Remote hydrate enabled: success then error; unrelated load_cache TypeError re-raises
        mgr_ok = SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            ensure_local_file=MagicMock(return_value=True),
            remote_key_for=MagicMock(return_value=None),
            _settings=None,
        )
        monkeypatch.setattr(th, "get_backtest_cache", lambda: mgr_ok)
        cache_file = th.build_cache_filename(stock, "day", "ohlc")
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({
            "datetime": [pd.Timestamp("2025-01-02 21:00:00+00:00")],
            "open": [10.0], "high": [11.0], "low": [9.0], "close": [10.5], "volume": [100], "missing": [False],
        }).to_parquet(cache_file, engine="pyarrow")
        monkeypatch.setattr(th, "_apply_corporate_actions_to_frame", lambda a, df, *ar, **kw: df)
        monkeypatch.setattr(th, "load_cache", lambda *a, **k: (_ for _ in ()).throw(TypeError("unrelated type error")))
        with pytest.raises(TypeError, match="unrelated type error"):
            th.get_price_data(stock, datetime(2025, 1, 2), datetime(2025, 1, 2), timespan="day")

        # Restore load_cache; test stale_max_date and too_few_rows and unparseable_index
        monkeypatch.undo()
        monkeypatch.setattr(th, "LUMIBOT_CACHE_FOLDER", str(cache_file.parents[4]))
        monkeypatch.setattr(th, "_apply_corporate_actions_to_frame", lambda a, df, *ar, **kw: df)
        monkeypatch.setattr(th, "get_backtest_cache", lambda: SimpleNamespace(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            ensure_local_file=MagicMock(side_effect=RuntimeError("remote err")),
            remote_key_for=MagicMock(return_value=None),
            _settings=None,
        ))
        # Unparseable index -> integrity failure deletes cache (on intraday frame so day alignment doesn't run first)
        monkeypatch.setattr(th, "load_cache", lambda *a, **k: pd.DataFrame({"close": [1.0], "missing": [False]}, index=["not-a-date"]))
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: pd.DataFrame(
            {"open": [10.0], "high": [11.0], "low": [9.0], "close": [10.5], "volume": [100]},
            index=pd.DatetimeIndex(["2025-01-02 15:00:00"], tz="UTC", name="datetime"),
        ))
        nvda_min_cache = th.build_cache_filename(stock, "minute", "ohlc")
        nvda_min_cache.parent.mkdir(parents=True, exist_ok=True)
        nvda_min_cache.write_bytes(b"placeholder")
        res_unp = th.get_price_data(stock, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 16, 0), timespan="minute")
        assert len(res_unp) == 1

        # Placeholder-only option cache with include_eod_nbbo=True skips schema upgrade + suppresses post-expiry placeholders
        monkeypatch.undo()
        monkeypatch.setattr(th, "LUMIBOT_CACHE_FOLDER", str(cache_file.parents[4]))
        monkeypatch.setattr(th, "_apply_corporate_actions_to_frame", lambda a, df, *ar, **kw: df)
        opt_cache = th.build_cache_filename(opt, "day", "ohlc")
        opt_cache.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({
            "datetime": [pd.Timestamp("2025-01-21 21:00:00+00:00")],
            "open": [float("nan")], "high": [float("nan")], "low": [float("nan")], "close": [float("nan")],
            "volume": [float("nan")], "missing": [True],
        }).to_parquet(opt_cache, engine="pyarrow")
        # Register Friday provider expiry mapping so placeholder refresh triggers on intraday quote
        th._register_thetadata_expiry_map_from_chain("CVNA", {"Chains": {"CALL": {"2025-01-17": [200.0]}, "PUT": {}}})
        res_opt_ph = th.get_price_data(opt, datetime(2025, 1, 21), datetime(2025, 1, 21), timespan="day", include_eod_nbbo=True)
        assert res_opt_ph.empty

        # Intraday partial coverage triggers refetch + single-chunk path (total_queries == 1) with exception
        monkeypatch.setenv("CI", "1")
        monkeypatch.setenv("IS_BACKTESTING", "true")
        monkeypatch.setattr(th, "get_backtest_cache", lambda: SimpleNamespace(
            enabled=True,
            mode=CacheMode.DISABLED,
            ensure_local_file=MagicMock(return_value=False),
            remote_key_for=MagicMock(return_value=None),
            _settings=None,
        ))
        partial_stk = Asset("AMD", asset_type="stock")
        amd_cache = th.build_cache_filename(partial_stk, "minute", "ohlc")
        amd_cache.parent.mkdir(parents=True, exist_ok=True)
        # Only has 11:00 ET (16:00 UTC), missing open (09:30 ET) and close (16:00 ET)
        pd.DataFrame({
            "datetime": [pd.Timestamp("2025-01-02 16:00:00+00:00")],
            "open": [120.0], "high": [121.0], "low": [119.0], "close": [120.5], "volume": [10], "missing": [False],
        }).to_parquet(amd_cache, engine="pyarrow")
        fetched_single = []
        monkeypatch.setattr(
            th,
            "get_historical_data",
            lambda *a, **k: (fetched_single.append(1), (_ for _ in ()).throw(RuntimeError("single chunk err")))[1],
        )
        res_amd = th.get_price_data(
            partial_stk,
            datetime(2025, 1, 2, 0, 0),
            datetime(2025, 1, 3, 0, 0),
            timespan="minute",
            dt=datetime(2025, 1, 2, 15, 0),
        )
        assert len(fetched_single) == 1
        assert res_amd is not None

        # Single-chunk expired option returning empty
        monkeypatch.delenv("CI")
        opt_exp = Asset("AMD", asset_type="option", expiration=date(2025, 1, 2), strike=120.0, right="CALL")
        monkeypatch.setattr(th, "get_historical_data", lambda *a, **k: pd.DataFrame())
        res_exp = th.get_price_data(opt_exp, datetime(2025, 1, 2, 9, 30), datetime(2025, 1, 2, 16, 0), timespan="minute")
        assert res_exp.empty

    def test_get_request_bad_json_and_bad_csv_and_chain_s3_edge_cases(self, monkeypatch, tmp_path):
        # Local HTTP 200 with invalid JSON and empty CSV -> hits json_resp is None -> continue retry -> recovers on 2nd call
        monkeypatch.setattr(th.time, "sleep", lambda _: None)
        monkeypatch.setattr(th, "check_connection", lambda **k: (None, True))
        monkeypatch.setattr(th, "HTTP_RETRY_LIMIT", 2)
        monkeypatch.setenv("THETADATA_USERNAME", "u")
        monkeypatch.setenv("THETADATA_PASSWORD", "p")
        bad_then_ok = iter([
            SimpleNamespace(status_code=200, text="", json=MagicMock(side_effect=ValueError("bad json"))),
            SimpleNamespace(status_code=200, text="", json=lambda: {"header": {"format": ["c"]}, "response": [[42]]}),
        ])
        monkeypatch.setattr(th.requests, "get", lambda *a, **k: next(bad_then_ok))
        recovered = th.get_request("http://127.0.0.1:25503/v3/stock/history/eod", {}, {})
        assert recovered["response"] == [[42]]

        # get_chains_cached: invalid tolerance env, index reuse beyond 7 days, matching .s3key marker, upload error on save
        monkeypatch.setenv("THETADATA_CHAIN_RECENT_FILE_TOLERANCE_DAYS", "not-an-int")
        idx_asset = Asset("SPX", asset_type="index")
        idx_folder = Path(th.LUMIBOT_CACHE_FOLDER) / "thetadata" / "index" / "option_chains"
        idx_folder.mkdir(parents=True, exist_ok=True)
        old_file = idx_folder / "SPX_2024-06-01.parquet"
        pd.DataFrame({
            "data": [{
                "Multiplier": 100,
                "Exchange": "SMART",
                "Chains": {"CALL": {"2025-06-20": [5900.0]}, "PUT": {"2025-06-20": [5900.0]}},
                "_chain_cache_version": th.THETADATA_CHAIN_CACHE_VERSION,
            }]
        }).to_parquet(old_file, engine="pyarrow")
        # Write matching .s3key so on_local_update is skipped
        old_file.with_suffix(".parquet.s3key").write_text("s3/spx_key")
        s3_mgr = SimpleNamespace(
            enabled=True,
            ensure_local_file=MagicMock(return_value=False),
            remote_key_for=MagicMock(return_value="s3/spx_key"),
            on_local_update=MagicMock(side_effect=RuntimeError("upload fail")),
        )
        monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: s3_mgr)

        reused_idx = th.get_chains_cached(
            idx_asset,
            date(2025, 1, 15),
            chain_constraints={"min_expiration_date": date(2025, 2, 1)},
        )
        assert reused_idx["UnderlyingSymbol"] == "SPX"
        s3_mgr.on_local_update.assert_not_called()

        # Also test invalid min_expiration_date coercion & save upload exception swallowed
        monkeypatch.setattr(
            th,
            "build_historical_chain",
            lambda **k: {
                "Multiplier": 100,
                "Exchange": "SMART",
                "Chains": {"CALL": {"2025-07-18": [100.0]}, "PUT": {"2025-07-18": [100.0]}},
                "UnderlyingSymbol": "QQQ",
                "_chain_cache_version": th.THETADATA_CHAIN_CACHE_VERSION,
            },
        )
        saved_qqq = th.get_chains_cached(
            Asset("QQQ", asset_type="stock"),
            date(2025, 1, 15),
            chain_constraints={"min_expiration_date": "not-a-date"},
        )
        assert saved_qqq["UnderlyingSymbol"] == "QQQ"

    def test_build_historical_chain_zero_added_and_ref_err(self, monkeypatch):
        # build_historical_chain: >50 expirations all missing strikes -> expirations_added == 0 returns pre-populated chain
        exps = [(date(2025, 1, 2) + timedelta(days=i)).isoformat() for i in range(55)]
        monkeypatch.setattr(th, "get_request", lambda **k: {"header": {"format": ["expiration"]}, "response": [[e] for e in exps]})

        class _MissQueue:
            max_concurrent = 4

            def check_or_submit(self, *a, **k):
                return "req-miss", "pending", False

            def wait_for_result(self, *a, **k):
                return None, 472

        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.get_queue_client", lambda: _MissQueue())
        chain_zero = th.build_historical_chain(Asset("SPY"), date(2025, 1, 2), max_consecutive_misses=2)
        assert chain_zero is not None and len(chain_zero["Chains"]["CALL"]) == 55

        # build_historical_chain: reference price exception fallback (uses adjusted strike directly)
        monkeypatch.setattr(th, "get_request", lambda **k: {"header": {"format": ["expiration"]}, "response": [["2020-06-19"]]})

        class _OkQueue:
            max_concurrent = 2

            def check_or_submit(self, *a, **k):
                return "req-ok", "pending", False

            def wait_for_result(self, *a, **k):
                return {"header": {"format": ["strike"]}, "response": [[1320.0]]}, 200

        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.get_queue_client", lambda: _OkQueue())
        monkeypatch.setattr(
            th,
            "_get_theta_splits",
            lambda *a, **k: pd.DataFrame({"event_date": pd.to_datetime(["2022-07-18"], utc=True), "ratio": [20.0]}),
        )
        monkeypatch.setattr(th, "get_price_data", lambda **k: (_ for _ in ()).throw(RuntimeError("ref fail")))
        chain_ref_err = th.build_historical_chain(Asset("GOOG"), date(2020, 3, 2))
        assert chain_ref_err["Chains"]["CALL"]["2020-06-19"] == [66.0]
