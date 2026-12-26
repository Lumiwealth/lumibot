"""Targeted offline coverage gap tests for lumibot/tools/* utility/cache/telemetry/IBKR-aux modules."""
from __future__ import annotations

import builtins
import copy
import datetime as dt
import io
import json
import math
import os
import pickle
import sys
import threading
import time
import types
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

from lumibot.data_sources.exceptions import InvalidBars


# =============================================================================
# 1. lumibot/tools/runtime_telemetry.py
# =============================================================================


class TestRuntimeTelemetryGaps:
    def test_order_health_connected_snapshot(self):
        from lumibot.tools.runtime_telemetry import OrderRuntimeHealth

        t = [100.0]
        h = OrderRuntimeHealth(clock=lambda: t[0])
        h.feed(True)
        t[0] = 110.0
        snap = h.snapshot()
        assert snap["feed_observed_seconds"] == pytest.approx(10.0)
        assert snap["feed_connected_percent"] == pytest.approx(100.0)

    def test_read_text_and_read_int(self, tmp_path):
        from lumibot.tools import runtime_telemetry as rt

        p = tmp_path / "num.txt"
        p.write_text("  42 \n", encoding="utf-8")
        assert rt._read_text(str(p)) == "  42 \n"
        assert rt._read_int(str(p)) == 42

        bad = tmp_path / "bad.txt"
        bad.write_text("not_an_int", encoding="utf-8")
        assert rt._read_int(str(bad)) is None
        assert rt._read_text(str(tmp_path / "missing.txt")) is None
        assert rt._read_int(str(tmp_path / "missing.txt")) is None

    def test_read_proc_self_status_all_branches(self, monkeypatch):
        from lumibot.tools import runtime_telemetry as rt

        monkeypatch.setattr(rt, "_read_text", lambda _p: None)
        assert rt.read_proc_self_status() == {}

        sample = "\n".join(
            [
                "NoColonLine",
                "Name:\tpython",
                "VmRSS:\t100 kB",
                "VmSize:\t200 kB",
                "VmRSS:\tbad kB",
                "VmSize:\t300 MB",
                "Threads:\t8",
                "Threads:\tnope",
            ]
        )
        monkeypatch.setattr(rt, "_read_text", lambda _p: sample)
        out = rt.read_proc_self_status()
        assert out["process_rss_bytes"] == 100 * 1024
        assert out["process_vms_bytes"] == 200 * 1024
        assert out["threads_count"] == 8

    def test_read_fd_count_and_ru_maxrss_bytes(self, monkeypatch):
        from lumibot.tools import runtime_telemetry as rt

        monkeypatch.setattr(os, "listdir", lambda _p: ["0", "1", "2"])
        assert rt.read_fd_count() == 3

        def boom(_p):
            raise OSError("no /proc")

        monkeypatch.setattr(os, "listdir", boom)
        assert rt.read_fd_count() is None

        fake_res = SimpleNamespace(
            RUSAGE_SELF=0,
            getrusage=lambda _who: SimpleNamespace(ru_maxrss=512),
        )
        monkeypatch.setitem(sys.modules, "resource", fake_res)
        monkeypatch.setattr(sys, "platform", "darwin")
        assert rt.read_ru_maxrss_bytes() == 512

        monkeypatch.setattr(sys, "platform", "linux")
        assert rt.read_ru_maxrss_bytes() == 512 * 1024

        fake_res_err = SimpleNamespace(
            RUSAGE_SELF=0,
            getrusage=lambda _who: (_ for _ in ()).throw(RuntimeError("fail")),
        )
        monkeypatch.setitem(sys.modules, "resource", fake_res_err)
        assert rt.read_ru_maxrss_bytes() is None

        real_import = builtins.__import__

        def fail_resource(name, *args, **kwargs):
            if name == "resource":
                raise ImportError("missing resource")
            return real_import(name, *args, **kwargs)

        monkeypatch.delitem(sys.modules, "resource", raising=False)
        monkeypatch.setattr(builtins, "__import__", fail_resource)
        assert rt.read_ru_maxrss_bytes() is None

    def test_read_cgroup_memory_v2_and_v1_branches(self, monkeypatch):
        from lumibot.tools import runtime_telemetry as rt

        # v2 with limit="max"
        monkeypatch.setattr(rt, "_read_int", lambda p: 100 if "memory.current" in p else None)
        monkeypatch.setattr(rt, "_read_text", lambda p: "max\n" if "memory.max" in p else None)
        assert rt.read_cgroup_memory() == {"cgroup_version": 2, "cgroup_mem_current_bytes": 100}

        # v2 with limit="0"
        monkeypatch.setattr(rt, "_read_text", lambda p: "0" if "memory.max" in p else None)
        assert rt.read_cgroup_memory() == {
            "cgroup_version": 2,
            "cgroup_mem_current_bytes": 100,
            "cgroup_mem_limit_bytes": 0,
        }

        # v2 with invalid limit
        monkeypatch.setattr(rt, "_read_text", lambda p: "not_int" if "memory.max" in p else None)
        assert rt.read_cgroup_memory() == {"cgroup_version": 2, "cgroup_mem_current_bytes": 100}

        # v1 missing
        monkeypatch.setattr(rt, "_read_text", lambda _p: None)
        monkeypatch.setattr(rt, "_read_int", lambda _p: None)
        assert rt.read_cgroup_memory() == {}

        # v1 bounded limit > 0
        v1_vals = {
            "/sys/fs/cgroup/memory/memory.usage_in_bytes": 250,
            "/sys/fs/cgroup/memory/memory.limit_in_bytes": 1000,
        }
        monkeypatch.setattr(rt, "_read_int", lambda p: v1_vals.get(p))
        assert rt.read_cgroup_memory() == {
            "cgroup_version": 1,
            "cgroup_mem_current_bytes": 250,
            "cgroup_mem_limit_bytes": 1000,
            "cgroup_mem_pct": 0.25,
        }

        # v1 limit == 0
        v1_vals["/sys/fs/cgroup/memory/memory.limit_in_bytes"] = 0
        assert rt.read_cgroup_memory() == {
            "cgroup_version": 1,
            "cgroup_mem_current_bytes": 250,
            "cgroup_mem_limit_bytes": 0,
        }

        # v1 unlimited sentinel
        v1_vals["/sys/fs/cgroup/memory/memory.limit_in_bytes"] = 1 << 62
        assert rt.read_cgroup_memory() == {
            "cgroup_version": 1,
            "cgroup_mem_current_bytes": 250,
        }

    def test_config_from_env_intervals(self, monkeypatch):
        from lumibot.tools.runtime_telemetry import RuntimeTelemetryConfig

        monkeypatch.setenv("LUMIBOT_TELEMETRY", "true")
        monkeypatch.setenv("LUMIBOT_TELEMETRY_INTERVAL_SECONDS", "2")
        cfg = RuntimeTelemetryConfig.from_env(is_backtesting=False)
        assert cfg.enabled is True
        assert cfg.base_interval_s == 5.0

        monkeypatch.setenv("LUMIBOT_TELEMETRY_INTERVAL_SECONDS", "bad")
        cfg2 = RuntimeTelemetryConfig.from_env(is_backtesting=False)
        assert cfg2.base_interval_s == 300.0

    def test_emitter_lifecycle_payload_burst_deep_emit_run(self, monkeypatch):
        import tracemalloc
        from lumibot.tools import runtime_telemetry as rt

        class BadBroker:
            @property
            def name(self):
                raise RuntimeError("broken name")

            def _telemetry_snapshot(self):
                raise RuntimeError("broken snap")

        stop = threading.Event()
        cfg = rt.RuntimeTelemetryConfig(
            enabled=True,
            base_interval_s=10.0,
            burst_threshold_pct=0.80,
            burst_interval_s=5.0,
            deep_enabled=True,
            deep_threshold_pct=0.90,
            deep_cooldown_s=3600.0,
        )
        records = []
        fake_logger = SimpleNamespace(info=lambda msg: records.append(msg))
        emitter = rt.RuntimeTelemetryEmitter(broker=BadBroker(), stop_event=stop, config=cfg, logger=fake_logger)

        # join before start is a no-op
        emitter.join(timeout=0.01)

        # _build_payload when all helpers raise
        monkeypatch.setattr(rt, "read_cgroup_memory", lambda: (_ for _ in ()).throw(RuntimeError("cg")))
        monkeypatch.setattr(rt, "read_proc_self_status", lambda: (_ for _ in ()).throw(RuntimeError("proc")))
        monkeypatch.setattr(rt, "read_fd_count", lambda: (_ for _ in ()).throw(RuntimeError("fd")))
        monkeypatch.setattr(rt, "read_ru_maxrss_bytes", lambda: (_ for _ in ()).throw(RuntimeError("ru")))
        p = emitter._build_payload()
        assert p["v"] == 1
        assert "broker_snapshot" not in p

        # _build_payload with None fd/rss and broker._telemetry_snapshot returning value vs None
        monkeypatch.setattr(rt, "read_cgroup_memory", lambda: {"cgroup_mem_pct": 0.5})
        monkeypatch.setattr(rt, "read_proc_self_status", lambda: {})
        monkeypatch.setattr(rt, "read_fd_count", lambda: None)
        monkeypatch.setattr(rt, "read_ru_maxrss_bytes", lambda: None)
        good_broker = SimpleNamespace(name="ibkr", _strategy_name="strat", _telemetry_snapshot=lambda: {"ok": 1})
        e2 = rt.RuntimeTelemetryEmitter(broker=good_broker, stop_event=stop, config=cfg, logger=fake_logger)
        p2 = e2._build_payload()
        assert p2["broker"] == "ibkr"
        assert p2["broker_snapshot"] == {"ok": 1}

        no_snap_broker = SimpleNamespace(name="ibkr", _strategy_name="strat")
        e3 = rt.RuntimeTelemetryEmitter(broker=no_snap_broker, stop_event=stop, config=cfg, logger=fake_logger)
        assert "broker_snapshot" not in e3._build_payload()

        e4 = rt.RuntimeTelemetryEmitter(
            broker=no_snap_broker, stop_event=stop, config=cfg, logger=fake_logger, snapshot_fn=lambda: None
        )
        assert "broker_snapshot" not in e4._build_payload()

        # _should_burst
        assert e2._should_burst({}) is False
        assert e2._should_burst({"cgroup_mem_pct": 0.5}) is False
        assert e2._should_burst({"cgroup_mem_pct": 0.85}) is True
        assert e2._should_burst({"cgroup_mem_pct": "bad"}) is False

        # _maybe_add_deep_snapshot
        disabled_cfg = rt.RuntimeTelemetryConfig(enabled=True, deep_enabled=False)
        e_disabled = rt.RuntimeTelemetryEmitter(broker=no_snap_broker, stop_event=stop, config=disabled_cfg)
        d_payload = {"cgroup_mem_pct": 0.99}
        e_disabled._maybe_add_deep_snapshot(d_payload)
        assert "deep" not in d_payload

        # RSS fallback below threshold and bad env threshold
        monkeypatch.setenv("LUMIBOT_TELEMETRY_DEEP_RSS_BYTES", "not_int")
        p_low = {"cgroup_mem_pct": "bad", "ru_maxrss_bytes": 10}
        e2._maybe_add_deep_snapshot(p_low)
        assert "deep" not in p_low

        # RSS fallback triggers tracemalloc using controlled doubles so any pre-existing caller session is untouched
        fake_stat = SimpleNamespace(
            traceback=[SimpleNamespace(filename="demo.py", lineno=42)],
            size=1024,
            count=3,
        )
        fake_snap = SimpleNamespace(statistics=lambda _key: [fake_stat])
        tracing_state = {"active": False, "started_with": []}

        def _fake_start(nframe=1):
            tracing_state["active"] = True
            tracing_state["started_with"].append(nframe)

        with monkeypatch.context() as mp:
            mp.setattr(tracemalloc, "is_tracing", lambda: tracing_state["active"])
            mp.setattr(tracemalloc, "start", _fake_start)
            mp.setattr(tracemalloc, "take_snapshot", lambda: fake_snap)

            mp.setenv("LUMIBOT_TELEMETRY_DEEP_RSS_BYTES", "100")
            p_rss = {"ru_maxrss_bytes": 200}
            e2._maybe_add_deep_snapshot(p_rss)
            assert "deep" in p_rss and p_rss["deep"]["mode"] == "tracemalloc"
            assert tracing_state["started_with"] == [10]

            # Cooldown blocks immediate second trigger
            p_cool = {"cgroup_mem_pct": 0.95}
            e2._maybe_add_deep_snapshot(p_cool)
            assert "deep" not in p_cool

            # Reset cooldown & test when tracemalloc is ALREADY tracing (start() not called again)
            e2._last_deep_snapshot_s = 0.0
            p_cg = {"cgroup_mem_pct": 0.95}
            e2._maybe_add_deep_snapshot(p_cg)
            assert "deep" in p_cg
            assert tracing_state["started_with"] == [10]

            # take_snapshot failure is swallowed gracefully
            e2._last_deep_snapshot_s = 0.0
            mp.setattr(tracemalloc, "take_snapshot", lambda: (_ for _ in ()).throw(RuntimeError("snap fail")))
            p_err = {"cgroup_mem_pct": 0.95}
            e2._maybe_add_deep_snapshot(p_err)
            assert "deep" not in p_err

        # _emit normal + serialization error
        e2._emit({"ok": True})
        assert any("LUMIBOT_TELEMETRY" in r for r in records)
        e2._emit({"bad": object()})  # swallowed

        # _run loop (2 iterations: one normal/burst, one raising, then stops)
        class FakeStop:
            def __init__(self):
                self.calls = 0
                self.waits = []

            def is_set(self):
                return self.calls >= 3

            def wait(self, timeout=None):
                self.waits.append(timeout)
                self.calls += 1
                return self.is_set()

        fake_stop = FakeStop()
        e_run = rt.RuntimeTelemetryEmitter(broker=good_broker, stop_event=fake_stop, config=cfg, logger=fake_logger)
        iter_n = [0]

        def build_or_fail():
            iter_n[0] += 1
            if iter_n[0] == 1:
                return {"cgroup_mem_pct": 0.85}
            raise RuntimeError("boom")

        monkeypatch.setattr(e_run, "_build_payload", build_or_fail)
        monkeypatch.setattr(e_run, "_maybe_add_deep_snapshot", lambda _p: None)
        e_run._run()
        assert fake_stop.waits == [2.0, 5.0, 10.0]

        # start() idempotency and join() exception branch
        started_stop = threading.Event()
        started_stop.set()
        e_thr = rt.RuntimeTelemetryEmitter(broker=good_broker, stop_event=started_stop, config=cfg, logger=fake_logger)
        e_thr.start()
        t_ref = e_thr._thread
        e_thr.start()  # already started -> early return
        assert e_thr._thread is t_ref
        e_thr.join(timeout=1.0)
        e_thr._thread = SimpleNamespace(join=lambda timeout=None: (_ for _ in ()).throw(RuntimeError("join fail")))
        e_thr.join(timeout=0.1)


# =============================================================================
# 2. lumibot/tools/backtest_cache.py
# =============================================================================


class TestBacktestCacheGaps:
    def test_settings_from_env_edge_cases(self):
        from lumibot.tools.backtest_cache import BacktestCacheSettings, CacheMode

        assert BacktestCacheSettings.from_env({"backend": "s3", "mode": "disabled"}) is None
        assert BacktestCacheSettings.from_env({"backend": "s3", "mode": "off"}) is None

        ro = BacktestCacheSettings.from_env(
            {
                "backend": "s3",
                "mode": "ro",
                "s3_bucket": "my-bucket",
                "s3_prefix": "pref",
                "s3_version": "/",
                # Same as primary -> fallback ignored
                "fallback_s3_bucket": "my-bucket",
                "fallback_s3_prefix": "pref",
                "fallback_s3_version": "v1",
            }
        )
        assert ro is not None
        assert ro.mode == CacheMode.S3_READONLY
        assert ro.version == "v1"
        assert ro.fallback_bucket is None

        with pytest.raises(ValueError, match="Unsupported LUMIBOT_CACHE_MODE"):
            BacktestCacheSettings.from_env({"backend": "s3", "mode": "bogus", "s3_bucket": "b"})

    def test_telemetry_cache_swallows_error(self, monkeypatch):
        from lumibot.tools import backtest_cache as bc
        from lumibot.tools import backtest_telemetry

        monkeypatch.setattr(backtest_telemetry, "record_cache", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("x")))
        bc._telemetry_cache("hit", {"provider": "ibkr"})  # no raise

    def test_fallback_read_client_get_object_and_download_file_all_paths(self, tmp_path, monkeypatch):
        from lumibot.tools.backtest_cache import (
            BacktestCacheManager,
            BacktestCacheSettings,
            CacheMode,
            _FallbackReadClient,
        )
        from lumibot.tools import backtest_telemetry

        settings = BacktestCacheSettings(
            backend="s3",
            mode=CacheMode.S3_READWRITE,
            bucket="prim",
            prefix="pfx",
            version="v2",
            fallback_bucket="fb",
            fallback_prefix="old",
            fallback_version="v1",
            fallback_prefer_larger=True,
        )

        class ClosableBody:
            def __init__(self, data: bytes, fail_close: bool = False):
                self._buf = io.BytesIO(data)
                self._fail_close = fail_close

            def read(self, n=-1):
                return self._buf.read(n)

            def close(self):
                if self._fail_close:
                    raise OSError("close failed")

        class FakeS3:
            def __init__(self):
                self.objects: dict[tuple[str, str], bytes] = {}
                self.fail_head: set[tuple[str, str]] = set()
                self.fail_get: dict[tuple[str, str], Exception] = {}
                self.fail_download: dict[tuple[str, str], Exception] = {}
                self.fail_close_keys: set[str] = set()
                self.no_body_close_keys: set[str] = set()

            def head_object(self, Bucket, Key):
                if (Bucket, Key) in self.fail_head:
                    raise RuntimeError("head denied")
                if (Bucket, Key) not in self.objects:
                    raise FileNotFoundError("NoSuchKey")
                return {"ContentLength": len(self.objects[(Bucket, Key)])}

            def get_object(self, Bucket, Key, **_kw):
                if (Bucket, Key) in self.fail_get:
                    raise self.fail_get[(Bucket, Key)]
                if (Bucket, Key) not in self.objects:
                    raise FileNotFoundError("NoSuchKey")
                data = self.objects[(Bucket, Key)]
                body = None if Key in self.no_body_close_keys else ClosableBody(data, fail_close=(Key in self.fail_close_keys))
                return {"Body": body, "ContentLength": len(data), "ETag": '"e1"', "VersionId": "v1"}

            def download_file(self, Bucket, Key, Filename, *_a, **_kw):
                if (Bucket, Key) in self.fail_download:
                    raise self.fail_download[(Bucket, Key)]
                if (Bucket, Key) not in self.objects:
                    raise FileNotFoundError("NoSuchKey")
                Path(Filename).write_bytes(self.objects[(Bucket, Key)])

        fake = FakeS3()
        mgr = BacktestCacheManager(settings, client_factory=lambda _s: fake)
        client = mgr._get_client()
        assert isinstance(client, _FallbackReadClient)

        # _fallback_key wrong prefix
        assert client._fallback_key("prim", "other/key") is None
        assert client._fallback_key("other", "pfx/v2/a") is None

        # Fast path: fallback_key is None -> skips fast path, calls primary
        fake.objects[("prim", "other/file")] = b"abc"
        assert client.get_object(Bucket="prim", Key="other/file")["Body"].read() == b"abc"

        # Fast path: primary raises non-not-found -> re-raises
        fake.fail_get[("prim", "pfx/v2/err")] = RuntimeError("500 internal")
        with pytest.raises(RuntimeError, match="500 internal"):
            client.get_object(Bucket="prim", Key="pfx/v2/err")

        # Fast path: primary 404, fallback also 404 -> caches _missing and re-raises
        with pytest.raises(FileNotFoundError):
            client.get_object(Bucket="prim", Key="pfx/v2/both_missing")
        # Second _try_fallback hits _missing cache directly
        assert client._try_fallback("old/v1/both_missing", lambda b, k: None) is None

        # Fast path: primary 404, fallback succeeds -> returns stripped response
        fake.objects[("fb", "old/v1/only_fb")] = b"fallback-bytes"
        resp = client.get_object(Bucket="prim", Key="pfx/v2/only_fb")
        assert "ETag" not in resp and "VersionId" not in resp
        assert resp["Body"].read() == b"fallback-bytes"

        # Fast path: fallback larger, body.close() raises, fallback serves
        fake.objects[("prim", "pfx/v2/grow")] = b"123"
        fake.objects[("fb", "old/v1/grow")] = b"1234567890"
        fake.fail_close_keys.add("pfx/v2/grow")
        resp_grow = client.get_object(Bucket="prim", Key="pfx/v2/grow")
        assert resp_grow["Body"].read() == b"1234567890"

        # Subsequent get_object for known larger key uses _PreferFallback slow path
        resp_grow2 = client.get_object(Bucket="prim", Key="pfx/v2/grow")
        assert resp_grow2["Body"].read() == b"1234567890"

        # Slow path _PreferFallback when fallback suddenly misses -> falls back to primary
        fake.objects.pop(("fb", "old/v1/grow"))
        resp_back = client.get_object(Bucket="prim", Key="pfx/v2/grow")
        assert resp_back["Body"].read() == b"123"

        # Fast path: fallback larger, body is None, fallback misses -> falls back to primary
        fake.objects[("prim", "pfx/v2/grow_miss")] = b"12"
        fake.objects[("fb", "old/v1/grow_miss")] = b"123456"
        fake.no_body_close_keys.add("pfx/v2/grow_miss")
        fake.fail_get[("fb", "old/v1/grow_miss")] = FileNotFoundError("NoSuchKey")
        resp_gm = client.get_object(Bucket="prim", Key="pfx/v2/grow_miss")
        assert resp_gm["ContentLength"] == 2

        # Slow path get_object non-not-found raises
        client._larger["pfx/v2/non404"] = False
        fake.fail_get[("prim", "pfx/v2/non404")] = RuntimeError("timeout")
        with pytest.raises(RuntimeError, match="timeout"):
            client.get_object(Bucket="prim", Key="pfx/v2/non404")

        # _fallback_is_larger direct paths: fresh head comparison, pool failure, _unusable
        fake.objects[("prim", "pfx/v2/dl")] = b"12"
        fake.objects[("fb", "old/v1/dl")] = b"12345678"
        assert client._fallback_is_larger("prim", "pfx/v2/dl") is True
        assert client._fallback_is_larger("prim", "pfx/v2/dl") is True  # cached hit
        assert client._fallback_is_larger("prim", "other/unmatched") is False

        # download_file via _PreferFallback (success + stat error + fallback miss -> primary)
        out_file = tmp_path / "dl1.bin"
        client.download_file("prim", "pfx/v2/dl", str(out_file))
        assert out_file.read_bytes() == b"12345678"

        # download_file _PreferFallback with stat() error (mock download_file not writing file)
        fake_no_write = tmp_path / "dl_missing.bin"
        orig_dl = fake.download_file
        monkeypatch.setattr(fake, "download_file", lambda b, k, f, *a, **kw: None)
        client.download_file("prim", "pfx/v2/dl", str(fake_no_write))
        monkeypatch.setattr(fake, "download_file", orig_dl)

        # download_file _PreferFallback when fallback misses -> falls back to primary
        fake.objects.pop(("fb", "old/v1/dl"))
        out_file2 = tmp_path / "dl2.bin"
        client.download_file("prim", "pfx/v2/dl", str(out_file2))
        assert out_file2.read_bytes() == b"12"

        # download_file normal path (primary succeeds)
        fake.objects[("prim", "pfx/v2/dl_norm")] = b"norm"
        out_norm = tmp_path / "dl_norm.bin"
        client.download_file("prim", "pfx/v2/dl_norm", str(out_norm))
        assert out_norm.read_bytes() == b"norm"

        # download_file primary 404 -> fallback succeeds (including stat failure)
        fake.objects[("fb", "old/v1/dl_fb")] = b"fb_only"
        out_fb = tmp_path / "dl_fb.bin"
        client.download_file("prim", "pfx/v2/dl_fb", str(out_fb))
        assert out_fb.read_bytes() == b"fb_only"

        # download_file primary 404 -> fallback 404 -> raises
        with pytest.raises(FileNotFoundError):
            client.download_file("prim", "pfx/v2/dl_none", str(tmp_path / "x.bin"))

        # download_file primary 404 with fallback_key None -> raises
        with pytest.raises(FileNotFoundError):
            client.download_file("prim", "other/nope", str(tmp_path / "x.bin"))

        # download_file primary non-404 -> raises
        fake.fail_download[("prim", "pfx/v2/dl_err")] = RuntimeError("boom")
        with pytest.raises(RuntimeError, match="boom"):
            client.download_file("prim", "pfx/v2/dl_err", str(tmp_path / "x.bin"))

        # download_file fallback succeeds but stat fails
        fake.objects[("fb", "old/v1/dl_nostat")] = b"x"
        def dl_only_fb_no_write(b, k, f, *a, **kw):
            if b == "prim":
                raise FileNotFoundError("404")
        monkeypatch.setattr(fake, "download_file", dl_only_fb_no_write)
        client.download_file("prim", "pfx/v2/dl_nostat", str(tmp_path / "does_not_exist.bin"))
        monkeypatch.setattr(fake, "download_file", orig_dl)

        # _fallback_is_larger exception inside pool.submit -> returns False
        client._larger.clear()
        monkeypatch.setattr(client, "_fallback_head_executor", lambda: (_ for _ in ()).throw(RuntimeError("pool")))
        assert client._fallback_is_larger("prim", "pfx/v2/pool_err") is False

        # _try_fallback non-404 twice (sets _unusable and hits already=True branch)
        assert client._try_fallback("old/v1/denied1", lambda b, k: (_ for _ in ()).throw(PermissionError("AccessDenied"))) is None
        assert client._unusable is True
        assert client._try_fallback("old/v1/denied2", lambda b, k: (_ for _ in ()).throw(PermissionError("AccessDenied"))) is None
        assert client._fallback_is_larger("prim", "pfx/v2/anything") is False

        # _record_fallback_hit swallows telemetry errors
        monkeypatch.setattr(backtest_telemetry, "record_cache", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("t")))
        mgr._record_fallback_hit("k", 10, 0.1)

        # Clean up executor if created
        ex = getattr(client, "_head_executor", None)
        if ex is not None:
            ex.shutdown(wait=False)

    def test_manager_ensure_upload_conditional_merge_summary_boto3_errors(self, tmp_path, monkeypatch):
        from lumibot.tools import backtest_cache as bc
        from lumibot.tools.backtest_cache import BacktestCacheManager, BacktestCacheSettings, CacheMode

        monkeypatch.setattr(bc, "LUMIBOT_CACHE_FOLDER", str(tmp_path))

        # Disabled manager errors
        disabled = BacktestCacheManager(None)
        disabled.log_summary()
        with pytest.raises(RuntimeError, match="disabled"):
            disabled._get_client()

        settings = BacktestCacheSettings(
            backend="s3",
            mode=CacheMode.S3_READWRITE,
            bucket="bkt",
            prefix="pfx",
            version="v1",
        )

        # Fake S3 client supporting get_object, put_object, upload_file
        class FakeClient:
            def __init__(self):
                self.store = {}
                self.get_hook = None
                self.put_hook = None
                self.uploads = []

            def get_object(self, Bucket, Key):
                if self.get_hook:
                    return self.get_hook(Bucket, Key)
                if Key not in self.store:
                    raise FileNotFoundError("404")
                body, etag = self.store[Key]
                return {"Body": io.BytesIO(body), "ETag": etag}

            def put_object(self, Bucket, Key, Body, **kwargs):
                if self.put_hook:
                    return self.put_hook(Bucket, Key, Body, kwargs)
                self.store[Key] = (Body, '"e-new"')
                return {"ETag": '"e-new"'}

            def upload_file(self, filename, bucket, key):
                self.uploads.append((filename, bucket, key))

        fake = FakeClient()
        mgr = BacktestCacheManager(settings, client_factory=lambda _s: fake)

        # remote_key_for with str path, traversal "..", outside cache root, and symlink inside cache root
        outside = tmp_path.parent / "outside_file.parquet"
        assert mgr.remote_key_for(str(outside)) is None
        assert mgr.remote_key_for(tmp_path / "a.parquet", remote_relative="../escape") is None
        real_f = tmp_path / "real.parquet"
        real_f.write_bytes(b"hi")
        link_f = tmp_path / "link.parquet"
        link_f.symlink_to(real_f)
        assert mgr.remote_key_for(link_f) == "pfx/v1/real.parquet"

        # ensure_local_file: str path, remote_key None, missing_remote_keys cache, inprocess_reuse, corrupted marker
        assert mgr.ensure_local_file(str(outside)) is False
        p = tmp_path / "sub" / "f1.parquet"
        rkey = mgr.remote_key_for(p)
        fake.store[rkey] = (b"hello", '"etag1"')
        assert mgr.ensure_local_file(str(p)) is True
        # Remove marker to trigger inprocess_reuse branch (lines 499-502)
        marker = p.with_suffix(p.suffix + ".s3key")
        marker.unlink()
        assert mgr.ensure_local_file(p) is False
        assert mgr.stats_snapshot()["inprocess_reuse"] == 1.0

        # Corrupted marker read_text raises -> downloads again
        marker.write_text("wrong", encoding="utf-8")
        mgr._downloaded_remote_keys.discard(rkey)
        orig_read_text = Path.read_text
        with monkeypatch.context() as mp:
            mp.setattr(
                Path,
                "read_text",
                lambda self, *a, **kw: (_ for _ in ()).throw(OSError("bad marker")) if self == marker else orig_read_text(self, *a, **kw),
            )
            assert mgr.ensure_local_file(p) is True

        # Miss populates _missing_remote_keys; second call hits negative cache (line 490)
        p_miss = tmp_path / "sub" / "miss.parquet"
        assert mgr.ensure_local_file(p_miss) is False
        assert mgr.ensure_local_file(p_miss) is False

        # Miss with existing local file + marker & unlink failures, plus non-404 re-raise
        p_miss2 = tmp_path / "sub" / "miss2.parquet"
        p_miss2.parent.mkdir(parents=True, exist_ok=True)
        p_miss2.write_bytes(b"stale")
        m2 = p_miss2.with_suffix(p_miss2.suffix + ".s3key")
        m2.write_text("wrong", encoding="utf-8")
        # Force unlink to fail on stale pre-delete so lines 507-508, 512-513, 592-595, 599-601 run
        orig_unlink = Path.unlink
        def fail_unlink(self, *a, **kw):
            if self in (p_miss2, m2):
                raise OSError("locked")
            return orig_unlink(self, *a, **kw)
        with monkeypatch.context() as mp:
            mp.setattr(Path, "unlink", fail_unlink)
            assert mgr.ensure_local_file(p_miss2, force_download=True) is False

        # get_object returns Body=None -> RuntimeError (lines 539, 583, 606)
        p_nobody = tmp_path / "sub" / "nobody.parquet"
        fake.get_hook = lambda b, k: {"Body": None}
        with pytest.raises(RuntimeError, match="missing Body"):
            mgr.ensure_local_file(p_nobody)
        fake.get_hook = None

        # get_object body.close() raises, tmp_path.stat() raises, marker write raises
        class BadCloseBody:
            def __init__(self):
                self._b = io.BytesIO(b"data")
            def read(self, n=-1):
                return self._b.read(n)
            def close(self):
                raise OSError("close")
        p_edge = tmp_path / "sub" / "edge.parquet"
        fake.get_hook = lambda b, k: {"Body": BadCloseBody(), "ETag": '"e"'}
        orig_stat = Path.stat
        orig_write_text = Path.write_text
        with monkeypatch.context() as mp:
            mp.setattr(Path, "stat", lambda self, *a, **kw: (_ for _ in ()).throw(OSError("no stat")) if self.name.endswith(".s3tmp") else orig_stat(self, *a, **kw))
            mp.setattr(Path, "write_text", lambda self, *a, **kw: (_ for _ in ()).throw(OSError("no marker")) if self.name.endswith(".tmp") else orig_write_text(self, *a, **kw))
            assert mgr.ensure_local_file(p_edge) is True
        fake.get_hook = None

        # Non-s3 backend with existing file (line 515-516)
        custom_settings = BacktestCacheSettings(backend="custom", mode=CacheMode.S3_READWRITE, bucket="bkt")
        mgr_custom = BacktestCacheManager(custom_settings, client_factory=lambda _s: fake)
        assert mgr_custom.ensure_local_file(p) is False

        # on_local_update: str path, nonexistent file, remote_key None, stat & marker write errors
        assert mgr.on_local_update(str(tmp_path / "nonexistent.parquet")) is False
        outside.write_bytes(b"out")
        assert mgr.on_local_update(str(outside)) is False
        outside.unlink(missing_ok=True)
        stat_n = [0]
        def fail_second_stat(self, *a, **kw):
            if self == p:
                stat_n[0] += 1
                if stat_n[0] >= 3:
                    raise OSError("stat fail")
            return orig_stat(self, *a, **kw)
        with monkeypatch.context() as mp:
            mp.setattr(Path, "stat", fail_second_stat)
            mp.setattr(Path, "write_text", lambda self, *a, **kw: (_ for _ in ()).throw(OSError("marker fail")) if self.name.endswith(".tmp") else orig_write_text(self, *a, **kw))
            assert mgr.on_local_update(str(p)) is True

        # _conditional_upload_parquet error & retry-exhausted paths + _download_object_bytes + _merge_parquet_bytes
        df1 = pd.DataFrame(
            {"close": [1.0], "missing": [True]},
            index=pd.DatetimeIndex(["2026-01-01"], tz="UTC"),
        )
        pq_path = tmp_path / "sub" / "ibkr.parquet"
        df1.to_parquet(pq_path)
        pq_key = mgr.remote_key_for(pq_path)

        # Remote get raises non-404 during initial fetch
        fake.get_hook = lambda b, k: (_ for _ in ()).throw(RuntimeError("network"))
        with pytest.raises(RuntimeError, match="network"):
            mgr.on_local_update(pq_path, payload={"provider": "ibkr"})

        # Remote get returns Body=None in _download_object_bytes
        fake.get_hook = lambda b, k: {"Body": None}
        with pytest.raises(RuntimeError, match="missing Body"):
            mgr._download_object_bytes(fake, pq_key)

        # _download_object_bytes body.close() raises (lines 737-738)
        fake.get_hook = lambda b, k: {"Body": BadCloseBody(), "ETag": '"e"'}
        raw_bytes, got_etag = mgr._download_object_bytes(fake, pq_key)
        assert raw_bytes == b"data" and got_etag == '"e"'
        fake.get_hook = None

        # Remote put raises non-precondition error (line 718)
        fake.store[pq_key] = (pq_path.read_bytes(), '"e0"')
        fake.put_hook = lambda b, k, body, kw: (_ for _ in ()).throw(RuntimeError("access denied"))
        with pytest.raises(RuntimeError, match="access denied"):
            mgr.on_local_update(pq_path, payload={"provider": "ibkr"})

        # Remote put raises PreconditionFailed 3 times -> RuntimeError (line 723) + merge with all-missing rows (752->754)
        fake.put_hook = lambda b, k, body, kw: (_ for _ in ()).throw(RuntimeError("PreconditionFailed"))
        with pytest.raises(RuntimeError, match="changed repeatedly"):
            mgr.on_local_update(pq_path, payload={"provider": "ibkr"})

        # Put returns dict without ETag (branch 710->713)
        fake.put_hook = lambda b, k, body, kw: {}
        assert mgr.on_local_update(pq_path, payload={"provider": "ibkr"}) is True
        fake.put_hook = None

        # log_summary (lines 768-772)
        mgr.log_summary()

        # _is_not_found_error message token match (line 921) & _is_precondition_failed_error message fallback (932-933)
        assert BacktestCacheManager._is_not_found_error(RuntimeError("NoSuchKey here")) is True
        assert BacktestCacheManager._is_precondition_failed_error(RuntimeError("precondition failed")) is True
        assert BacktestCacheManager._is_precondition_failed_error(RuntimeError("other")) is False

        # reset_backtest_cache_manager(for_testing=False) (line 966)
        bc.reset_backtest_cache_manager(for_testing=False)
        bc.reset_backtest_cache_manager(for_testing=True)


# =============================================================================
# 3. lumibot/tools/data_downloader_queue_client.py
# =============================================================================


class TestDataDownloaderQueueClientGaps:
    def test_sanitize_normalize_redact_and_helpers(self, monkeypatch):
        from lumibot.tools import data_downloader_queue_client as q

        class Unprintable:
            def __str__(self):
                raise RuntimeError("boom")

        out = q._sanitize_query_params(
            {
                "api_key": "secret123",
                "limit": 10,
                "flag": True,
                "empty": None,
                "bad": Unprintable(),
                "long": "x" * 250,
            }
        )
        assert out["api_key"] == "<redacted>"
        assert out["limit"] == 10
        assert out["flag"] is True
        assert out["empty"] is None
        assert out["bad"] == "<unprintable>"
        assert out["long"].endswith("...(truncated)")

        # _record_telemetry with unknown kind
        q._record_telemetry("custom_unknown", "/test")

        assert q._normalize_downloader_base_url("") == ""
        assert q._redact_downloader_base_url_for_logs("") == ""

        assert q._telemetry_scope_for_path("other/endpoint") == ("downloader", None)
        assert q._result_rows({"other": 1}) is None
        assert q._result_rows("scalar") is None

        # _get_default_client_id all branches
        monkeypatch.setenv("THETADATA_QUEUE_CLIENT_ID", "env-cid")
        assert q._get_default_client_id() == "env-cid"
        monkeypatch.delenv("THETADATA_QUEUE_CLIENT_ID", raising=False)
        monkeypatch.setattr(sys, "argv", ["/path/to/my_strat.py"])
        assert q._get_default_client_id() == "my_strat"
        monkeypatch.setattr(sys, "argv", [""])
        assert q._get_default_client_id() is None
        monkeypatch.setattr(sys, "argv", ["/"])
        assert q._get_default_client_id() is None
        monkeypatch.setattr(os.path, "basename", lambda _p: (_ for _ in ()).throw(RuntimeError("err")))
        monkeypatch.setattr(sys, "argv", ["abc.py"])
        assert q._get_default_client_id() is None

    def test_queue_client_submit_refresh_wait_execute_gaps(self, monkeypatch):
        from lumibot.tools import data_downloader_queue_client as q
        from lumibot.tools import backtest_telemetry

        client = q.QueueClient(
            base_url="http://127.0.0.1:8080",
            api_key="k",
            poll_interval=0.001,
            timeout=1.0,
            max_concurrent=1,
            client_id="c1",
        )
        monkeypatch.setattr(time, "sleep", lambda _s: None)

        # _backoff_sleep swallows telemetry error (lines 341-342)
        monkeypatch.setattr(backtest_telemetry, "record_wait", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("t")))
        client._backoff_sleep(0.01)

        # get_request_info (lines 395-396) & _forget_lost_request unknown (745)
        assert client.get_request_info("missing") is None
        client._forget_lost_request("unknown-req")

        # _compute_backoff_delay non-numeric retry_after & jitter_pct=0
        d = client._compute_backoff_delay(1, 1.0, 10.0, 0.0, retry_after="not-a-num")
        assert d == 1.0

        # check_or_submit: DownloaderQueueStalled with UI helper failing, and DownloaderQueueRequestLost on POST vs GET
        cid_post = client._build_correlation_id("POST", "/p", {})
        client._pending_requests[cid_post] = q.QueuedRequestInfo("r-post", cid_post, "/p", "pending")
        client._request_id_to_correlation["r-post"] = cid_post

        fake_theta = types.ModuleType("lumibot.tools.thetadata_helper")
        fake_theta.update_download_status_queue_info = lambda **kw: (_ for _ in ()).throw(RuntimeError("ui"))
        monkeypatch.setitem(sys.modules, "lumibot.tools.thetadata_helper", fake_theta)

        monkeypatch.setattr(client, "_refresh_status", lambda _rid: (_ for _ in ()).throw(q.DownloaderQueueStalled("stalled")))
        with pytest.raises(q.DownloaderQueueStalled):
            client.check_or_submit("POST", "/p", {})

        monkeypatch.setattr(client, "_refresh_status", lambda _rid: (_ for _ in ()).throw(q.DownloaderQueueRequestLost("lost")))
        with pytest.raises(q.DownloaderQueueRequestLost):
            client.check_or_submit("POST", "/p", {})

        # On GET, DownloaderQueueRequestLost forgets the lost entry and falls through to _submit_request
        cid_get = client._build_correlation_id("GET", "/g", {})
        client._pending_requests[cid_get] = q.QueuedRequestInfo("r-get", cid_get, "/g", "pending")
        client._request_id_to_correlation["r-get"] = cid_get

        def lose_and_raise(rid):
            client._forget_lost_request(rid)
            raise q.DownloaderQueueRequestLost("lost")

        monkeypatch.setattr(client, "_refresh_status", lose_and_raise)
        monkeypatch.setattr(client, "_submit_request", lambda **kw: ("r-new", "pending"))
        assert client.check_or_submit("GET", "/g", {}) == ("r-new", "pending", False)
        monkeypatch.undo()
        monkeypatch.setattr(time, "sleep", lambda _s: None)
        monkeypatch.setitem(sys.modules, "lumibot.tools.thetadata_helper", fake_theta)

        # _submit_request: body encoding, non-dict JSON, invalid JSON -> ValueError, transient HTTP retry, non-retryable HTTP, long params, timeout
        class FakeResp:
            def __init__(self, status_code=200, json_val=None, json_err=None, text="err", headers=None):
                self.status_code = status_code
                self._json_val = json_val
                self._json_err = json_err
                self.text = text
                self.headers = headers or {}

            def json(self):
                if self._json_err:
                    raise self._json_err
                return self._json_val

            def raise_for_status(self):
                if self.status_code >= 400:
                    raise requests.exceptions.HTTPError(f"HTTP {self.status_code}")

        responses = [
            FakeResp(status_code=503, json_err=ValueError("not json")),
            FakeResp(status_code=200, json_val={"request_id": "req-1", "status": "pending", "queue_position": 1}),
        ]
        fake_sess = SimpleNamespace(
            post=lambda *a, **kw: responses.pop(0),
            get=lambda *a, **kw: FakeResp(status_code=200, json_val={"status": "pending"}),
        )
        monkeypatch.setattr(client, "_get_session", lambda: fake_sess)
        rid, st = client._submit_request(
            "POST", "/v3/stock/history", {"big": "a" * 600}, None, b"rawbody", "cid-body"
        )
        assert rid == "req-1" and st == "pending"

        # Non-retryable 400 HTTP error raises immediately
        fake_sess.post = lambda *a, **kw: FakeResp(status_code=400, json_val=["list_not_dict"])
        with pytest.raises(requests.exceptions.HTTPError):
            client._submit_request("GET", "/v3/bad", {}, None, None, "cid-400")

        # 200 with non-JSON response raises ValueError
        fake_sess.post = lambda *a, **kw: FakeResp(status_code=200, json_err=ValueError("bad"), text="<html>oops</html>")
        with pytest.raises(ValueError, match="was not JSON"):
            client._submit_request("GET", "/v3/nonjson", {}, None, None, "cid-nonjson")

        # Submit timeout budget exceeded (line 600)
        monkeypatch.setattr(q, "QUEUE_SUBMIT_MAX_WAIT", 0.001)
        t_seq = iter([100.0, 200.0])
        monkeypatch.setattr(time, "time", lambda: next(t_seq, 200.0))
        with pytest.raises(TimeoutError, match="Timed out submitting"):
            client._submit_request("GET", "/v3/slow", {}, None, None, "cid-timeout")
        monkeypatch.undo()
        monkeypatch.setattr(time, "sleep", lambda _s: None)
        monkeypatch.setitem(sys.modules, "lumibot.tools.thetadata_helper", fake_theta)

        # _submit_request params json.dumps error (lines 714-715)
        fake_sess.post = lambda *a, **kw: FakeResp(status_code=200, json_val={"request_id": "req-2", "status": "pending"})
        monkeypatch.setattr(client, "_get_session", lambda: fake_sess)
        orig_dumps = json.dumps
        monkeypatch.setattr(json, "dumps", lambda *a, **kw: (_ for _ in ()).throw(TypeError("no dump")))
        assert client._submit_request("GET", "/p", {"a": 1}, None, None, "cid-2") == ("req-2", "pending")
        monkeypatch.setattr(json, "dumps", orig_dumps)

        # _refresh_status for untracked request_id returns None (line 794)
        fake_sess.get = lambda *a, **kw: FakeResp(status_code=200, json_val={"status": "pending"})
        assert client._refresh_status("untracked-id") is None
        # _refresh_status for tracked id exercises UI hook failure (790-791)
        assert client._refresh_status("req-2") is not None

        # get_result exception -> (None, 0, "error") (lines 832-834)
        fake_sess.get = lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("conn dropped"))
        assert client.get_result("req-2") == (None, 0, "error")

        # wait_for_result: timeout when _refresh_status returns None (lines 913-915)
        monkeypatch.setattr(client, "_refresh_status", lambda _rid: None)
        monkeypatch.setattr(client, "_cancel_request_best_effort", lambda *a, **kw: None)
        times = iter([0.0, 5.0])
        monkeypatch.setattr(time, "time", lambda: next(times, 5.0))
        with pytest.raises(q.DownloaderQueueTimeout):
            client.wait_for_result("req-2", timeout=1.0)
        monkeypatch.undo()
        monkeypatch.setattr(time, "sleep", lambda _s: None)
        monkeypatch.setitem(sys.modules, "lumibot.tools.thetadata_helper", fake_theta)

        # wait_for_result: terminal IBKR chart data unavailable (>=3 attempts) (lines 1019-1022)
        ibkr_info = q.QueuedRequestInfo(
            "r-ibkr", "cid-ibkr", "ibkr/iserver/marketdata/history", "failed", attempts=3, error="Chart data unavailable"
        )
        client._pending_requests["cid-ibkr"] = ibkr_info
        monkeypatch.setattr(client, "_refresh_status", lambda _rid: ibkr_info)
        with pytest.raises(Exception, match="permanently failed"):
            client.wait_for_result("r-ibkr", timeout=10.0)
        assert client._pending_requests["cid-ibkr"].status == "dead"

        # Same with correlation_id missing from _pending_requests (branch 1020->1022 & 1009->1011 & 1075->1077)
        client._pending_requests.clear()
        auth_info = q.QueuedRequestInfo("r-auth", "missing-cid", "/p", "failed", error="401 unauthorized")
        monkeypatch.setattr(client, "_refresh_status", lambda _rid: auth_info)
        with pytest.raises(RuntimeError, match="terminal authentication failure"):
            client.wait_for_result("r-auth", timeout=10.0)

        dead_info = q.QueuedRequestInfo("r-dead", "missing-cid", "/p", "dead", error="dead")
        monkeypatch.setattr(client, "_refresh_status", lambda _rid: dead_info)
        with pytest.raises(Exception, match="permanently failed"):
            client.wait_for_result("r-dead", timeout=10.0)

        # wait_for_result: status=completed with 202 then 500/dead (lines 1030-1032, 1048-1052)
        comp_info = q.QueuedRequestInfo("r-comp", "cid-comp", "/p", "completed", error="boom")
        client._pending_requests["cid-comp"] = comp_info
        monkeypatch.setattr(client, "_refresh_status", lambda _rid: comp_info)
        res_seq = iter([(None, 202, "processing"), (None, 500, "dead")])
        monkeypatch.setattr(client, "get_result", lambda _rid: next(res_seq))
        with pytest.raises(Exception, match="permanently failed"):
            client.wait_for_result("r-comp", timeout=10.0)

        # wait_for_result: missing info streak heartbeat when elapsed >= 10 (lines 1085-1092)
        call_n = [0]
        def refresh_miss_then_done(_rid):
            call_n[0] += 1
            if call_n[0] == 1:
                return None
            return q.QueuedRequestInfo("r-hb", "cid-hb", "/p", "completed")
        monkeypatch.setattr(client, "_refresh_status", refresh_miss_then_done)
        monkeypatch.setattr(client, "get_result", lambda _rid: ({"ok": 1}, 200, "completed"))
        t_hb = iter([0.0, 15.0, 40.0, 41.0, 42.0, 43.0])
        monkeypatch.setattr(time, "time", lambda: next(t_hb, 45.0))
        assert client.wait_for_result("r-hb", timeout=0) == ({"ok": 1}, 200)
        monkeypatch.undo()
        monkeypatch.setattr(time, "sleep", lambda _s: None)
        monkeypatch.setitem(sys.modules, "lumibot.tools.thetadata_helper", fake_theta)

        # _execute_request semaphore wait timeout + slow-wait heartbeat (lines 1164-1179)
        class FakeSem:
            def __init__(self, acquire_seq):
                self._seq = iter(acquire_seq)
            def acquire(self, timeout=None):
                return next(self._seq, True)
            def release(self):
                pass

        client._concurrency_semaphore = FakeSem([False])
        mono_seq = iter([0.0, 5.0])
        monkeypatch.setattr(time, "monotonic", lambda: next(mono_seq, 5.0))
        with pytest.raises(TimeoutError, match="request slot"):
            client._execute_request("GET", "/p", {}, timeout=1.0, max_timeout_attempts=1)

        client._concurrency_semaphore = FakeSem([False, True])
        mono_seq2 = iter([0.0, 15.0, 40.0, 41.0])
        monkeypatch.setattr(time, "monotonic", lambda: next(mono_seq2, 41.0))
        client.timeout = 0
        monkeypatch.setattr(client, "check_or_submit", lambda **kw: ("r-ok", "pending", False))
        monkeypatch.setattr(client, "wait_for_result", lambda **kw: ({"ok": 1}, 200))
        assert client._execute_request("GET", "/p", {}, timeout=0) == ({"ok": 1}, 200)

        # _execute_request TimeoutError when _remaining_budget raises DownloaderQueueTimeout (lines 1234-1235) & UI hook error (1253-1254)
        client._concurrency_semaphore = FakeSem([True, True])
        budget_calls = [0]
        def fail_budget_on_second():
            budget_calls[0] += 1
            if budget_calls[0] >= 4:
                raise q.DownloaderQueueTimeout("deadline")
            return 10.0
        monkeypatch.setattr(client, "_remaining_budget", fail_budget_on_second)
        monkeypatch.setattr(client, "wait_for_result", lambda **kw: (_ for _ in ()).throw(TimeoutError("wait_to")))
        with pytest.raises(TimeoutError, match="wait_to"):
            client._execute_request("GET", "/p", {}, timeout=1.0, max_timeout_attempts=1)

        # UI hook failure inside TimeoutError handler (1253-1254)
        monkeypatch.setattr(client, "_remaining_budget", lambda: 10.0)
        with pytest.raises(TimeoutError, match="wait_to"):
            client._execute_request("GET", "/p", {}, timeout=1.0, max_timeout_attempts=1)

        # cleanup_completed returning 0
        client._pending_requests.clear()
        assert client.cleanup_completed() == 0

        # get_queue_client updates client_id on existing instance (line 1391) & queue_request status 472 and 206 (1505, 1509-1510)
        orig_global = q._queue_client
        try:
            q._queue_client = client
            assert q.get_queue_client(client_id="updated-id").client_id == "updated-id"
            monkeypatch.setattr(client, "execute_request", lambda **kw: (None, 472))
            assert q.queue_request("http://127.0.0.1:8080/v3/stock/history", {}) is None
            monkeypatch.setattr(client, "execute_request", lambda **kw: ({"partial": 1}, 206))
            assert q.queue_request("http://127.0.0.1:8080/v3/stock/history", {}) == {"partial": 1}
        finally:
            q._queue_client = orig_global


# =============================================================================
# 4. lumibot/tools/shared_bar_cache.py
# =============================================================================


class TestSharedBarCacheGaps:
    def _sample_df(self, dates, price=100.0):
        idx = pd.DatetimeIndex(dates, tz="UTC", name="timestamp")
        return pd.DataFrame(
            {"open": price, "high": price + 1.0, "low": price - 1.0, "close": price, "volume": 10.0},
            index=idx,
        )

    def test_settings_validation_remote_errors_and_local_helpers(self, tmp_path, monkeypatch):
        from lumibot import constants
        from lumibot.tools import backtest_telemetry, parquet_series_cache
        from lumibot.tools import shared_bar_cache as sbc

        monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))

        # Invalid env vars
        monkeypatch.setenv("LUMIBOT_SHARED_BARS_SETTLE_MINUTES", "bad")
        assert sbc.settle_margin() == pd.Timedelta(minutes=15)
        monkeypatch.setenv("LUMIBOT_SHARED_BARS_MEMORY_MB", "bad")
        assert sbc.memory_budget_bytes() == int(sbc.DEFAULT_MEMORY_MB * 1024 * 1024)
        monkeypatch.setenv("LUMIBOT_SHARED_BARS_UPLOAD_WORKERS", "bad")
        u = sbc._Uploader()
        assert u._workers == 8

        # _estimated_bytes error branch
        bad_part = SimpleNamespace(rows=SimpleNamespace(memory_usage=lambda **kw: (_ for _ in ()).throw(RuntimeError("x"))), empty=[])
        assert sbc._estimated_bytes(bad_part) == 1024

        # normalize_timestep error
        with pytest.raises(ValueError, match="Unsupported bar size"):
            sbc.normalize_timestep(1, "century")

        # validate_rows missing column and non-numeric value
        assert sbc.validate_rows(pd.DataFrame({"close": [1.0]}, index=pd.DatetimeIndex(["2026-01-01"], tz="UTC"))) is False
        bad_num = pd.DataFrame(
            {"open": ["x"], "high": [2.0], "low": [1.0], "close": [1.5]},
            index=pd.DatetimeIndex(["2026-01-01"], tz="UTC"),
        )
        assert sbc.validate_rows(bad_num) is False

        # _remote() errors (lines 401-402, 407-409)
        monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: (_ for _ in ()).throw(RuntimeError("no cache")))
        assert sbc._remote() == (None, None)

        bad_mgr = SimpleNamespace(enabled=True, _get_client=lambda: (_ for _ in ()).throw(RuntimeError("no client")))
        monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: bad_mgr)
        assert sbc._remote() == (None, None)

        # _path_provider unmatched (line 464) & _telemetry error (472-473)
        assert sbc._path_provider(tmp_path / "random" / "file.parquet") is None
        monkeypatch.setattr(backtest_telemetry, "record_cache", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("t")))
        sbc._telemetry("hit", "shared_bars", tmp_path / "bars" / "v2" / "alpaca" / "a" / "b")
        monkeypatch.undo()
        monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))

        # _remote_get key=None and unexpected error re-raise; _remote_put error
        mgr_none_key = SimpleNamespace(remote_key_for=lambda _p: None, _settings=SimpleNamespace(bucket="b"))
        assert sbc._remote_get(object(), mgr_none_key, tmp_path / "x.parquet") is None

        mgr_ok = SimpleNamespace(
            remote_key_for=lambda _p: "k/x.parquet",
            _settings=SimpleNamespace(bucket="b"),
            _is_not_found_error=lambda _e: False,
        )
        bad_client = SimpleNamespace(
            get_object=lambda **kw: (_ for _ in ()).throw(RuntimeError("500 server")),
            put_object=lambda **kw: (_ for _ in ()).throw(RuntimeError("500 put")),
        )
        with pytest.raises(RuntimeError, match="500 server"):
            sbc._remote_get(bad_client, mgr_ok, tmp_path / "x.parquet")
        with pytest.raises(RuntimeError, match="500 put"):
            sbc._remote_put(bad_client, mgr_ok, tmp_path / "x.parquet", b"data")

        # _decode_partition coverage out of bounds & bad marker reason
        series = sbc.BarSeries.make("alpaca", "SPY", "1day", scope="s1", adjusted=False)
        p_start = pd.Timestamp("2026-01-01", tz="UTC")
        p_stop = pd.Timestamp("2027-01-01", tz="UTC")
        part = sbc._Partition(series, p_start, p_stop, tmp_path / "2026.parquet")
        part.coverage = [(pd.Timestamp("2025-12-01", tz="UTC"), pd.Timestamp("2026-02-01", tz="UTC"))]
        body_oob = sbc._encode_partition(part)
        decoded_oob = sbc._decode_partition(sbc._Partition(series, p_start, p_stop, part.path), body_oob)
        assert decoded_oob.coverage == []

        part_bad_m = sbc._Partition(series, p_start, p_stop, part.path)
        part_bad_m.empty = [
            {
                "start": p_start,
                "endExclusive": pd.Timestamp("2026-02-01", tz="UTC"),
                "recordedAt": pd.Timestamp("2026-03-01", tz="UTC"),
                "reason": "wrong_reason",
            }
        ]
        body_bad_m = sbc._encode_partition(part_bad_m)
        decoded_bm = sbc._decode_partition(sbc._Partition(series, p_start, p_stop, part.path), body_bad_m)
        assert decoded_bm.empty == []

        # _ensure_local_dir overflow clear (line 660)
        with sbc._KNOWN_LOCAL_DIRS_LOCK:
            sbc._KNOWN_LOCAL_DIRS.update(f"/fake/{i}" for i in range(16_386))
        sbc._ensure_local_dir(tmp_path / "fresh_dir")
        assert len(sbc._KNOWN_LOCAL_DIRS) < 100

        # _write_local FileNotFoundError recovery (668-671) & unlink on replace error (678)
        target = tmp_path / "gone_dir" / "a.bin"
        sbc._ensure_local_dir(target.parent)
        target.parent.rmdir()  # still cached in _KNOWN_LOCAL_DIRS -> triggers FileNotFoundError
        sbc._write_local(target, b"ok")
        assert target.read_bytes() == b"ok"

        monkeypatch.setattr(os, "replace", lambda _a, _b: (_ for _ in ()).throw(OSError("replace fail")))
        with pytest.raises(OSError, match="replace fail"):
            sbc._write_local(target, b"fail")
        monkeypatch.undo()
        monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))

        # _merge_partitions other.epoch > base.epoch (line 684)
        p_old = sbc._Partition(series, p_start, p_stop, target, epoch=1)
        p_new = sbc._Partition(series, p_start, p_stop, target, epoch=2)
        assert sbc._merge_partitions(p_old, p_new) is p_new

        # _Uploader.flush timeout=0 returns False (line 832)
        u._pending["k"] = 1
        assert u.flush(timeout=0.0) is False
        u._pending.clear()

        # _flush_at_exit with pending > 0 (both summary ok & summary raising) (lines 857-864)
        monkeypatch.setattr(sbc._UPLOADER, "pending", lambda: 1)
        monkeypatch.setattr(sbc._UPLOADER, "flush", lambda _t: True)
        monkeypatch.setattr(sbc, "log_run_summary", lambda: (_ for _ in ()).throw(RuntimeError("log err")))
        sbc._flush_at_exit()
        monkeypatch.setattr(sbc, "pending", lambda: 0, raising=False)
        monkeypatch.setattr(sbc._UPLOADER, "pending", lambda: 0)
        sbc._flush_at_exit()

        # prewarm error swallowed (lines 891-892)
        sbc._PREWARMED = False
        monkeypatch.setattr(sbc, "_remote", lambda: (_ for _ in ()).throw(RuntimeError("warm fail")))
        sbc.prewarm()
        time.sleep(0.05)

        # _path_lock OSError fallback (lines 919-920, 925->931)
        with sbc._path_lock(tmp_path / "nonexistent_dir_lock" / "x.parquet"):
            pass

        # _confirmed_ranges inverted range skipped (1264->1262)
        f_inv = self._sample_df(["2026-01-02"])
        f_inv.attrs["confirmedEmpty"] = [(pd.Timestamp("2026-01-05", tz="UTC"), pd.Timestamp("2026-01-01", tz="UTC"))]
        assert sbc._confirmed_ranges(f_inv) == []

        # _rows_in unsorted/duplicate rows across partitions (line 1566)
        df_dup = self._sample_df(["2026-01-03", "2026-01-02"])
        p1 = sbc._Partition(series, p_start, p_stop, target, rows=df_dup)
        res_in = sbc._rows_in([p1], pd.Timestamp("2026-01-01", tz="UTC"), pd.Timestamp("2026-01-10", tz="UTC"))
        assert list(res_in.index) == sorted(res_in.index)

    def test_store_legacy_remote_save_and_read_bars_many_gaps(self, tmp_path, monkeypatch):
        from lumibot import constants
        from lumibot.tools import parquet_series_cache
        from lumibot.tools import shared_bar_cache as sbc

        monkeypatch.setenv("LUMIBOT_SHARED_BARS", "true")
        monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
        sbc._reset_process_memory()
        sbc._UPLOADER.errors.clear()

        class FakeRemoteClient:
            def __init__(self):
                self.objects: dict[str, bytes] = {}

            def get_object(self, Bucket, Key):
                if Key not in self.objects:
                    raise FileNotFoundError("404")
                return {"Body": io.BytesIO(self.objects[Key])}

            def put_object(self, Bucket, Key, Body):
                self.objects[Key] = Body

        remote_client = FakeRemoteClient()

        class FakeManager:
            enabled = True
            mode = SimpleNamespace(value="s3_readwrite")
            _settings = SimpleNamespace(bucket="bkt")

            def _get_client(self):
                return remote_client

            def remote_key_for(self, path: Path):
                return path.relative_to(tmp_path).as_posix()

            @staticmethod
            def _is_not_found_error(exc):
                return isinstance(exc, FileNotFoundError)

        monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: FakeManager())
        store = sbc._Store()

        # _load_bytes OSError on _write_local and on path.read_bytes (lines 966-967, 971-972)
        p_test = tmp_path / "bars" / "v2" / "alpaca" / "ab" / "cd" / "2026.parquet"
        remote_client.objects[p_test.relative_to(tmp_path).as_posix()] = b"bytes"
        monkeypatch.setattr(sbc, "_write_local", lambda _p, _b: (_ for _ in ()).throw(OSError("ro fs")))
        assert store._load_bytes(p_test) == b"bytes"
        monkeypatch.undo()
        monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
        monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: FakeManager())

        p_local = tmp_path / "bars" / "v2" / "alpaca" / "ab" / "cd" / "local_err.parquet"
        p_local.parent.mkdir(parents=True, exist_ok=True)
        p_local.write_bytes(b"abc")
        orig_read_bytes = Path.read_bytes
        series_u = sbc.BarSeries.make("alpaca", "QQQ", "1day", scope="s1", adjusted=False)
        p_start = pd.Timestamp("2026-01-01", tz="UTC")
        p_stop = pd.Timestamp("2027-01-01", tz="UTC")
        part_u = sbc._Partition(series_u, p_start, p_stop, p_local)
        store._downloaded.add(str(p_local))
        with monkeypatch.context() as mp:
            mp.setattr(
                Path,
                "read_bytes",
                lambda self: (_ for _ in ()).throw(OSError("no read")) if self == p_local else orig_read_bytes(self),
            )
            assert store._load_bytes(p_local) is None
            assert store._local_covering(part_u, (p_start, p_stop), pd.Timestamp("2026-06-01", tz="UTC")) is None
        p_local.write_bytes(sbc._encode_partition(part_u))
        # want outside partition -> hi <= lo -> returns local
        assert store._local_covering(
            part_u,
            (pd.Timestamp("2027-02-01", tz="UTC"), pd.Timestamp("2027-03-01", tz="UTC")),
            pd.Timestamp("2027-04-01", tz="UTC"),
        ) is not None

        # _memory_get OSError on stat (lines 1117-1118)
        store._remember(part_u, 123.0)
        orig_stat = Path.stat
        with monkeypatch.context() as mp:
            mp.setattr(Path, "stat", lambda self, *a, **kw: (_ for _ in ()).throw(OSError("stat err")) if self == p_local else orig_stat(self, *a, **kw))
            assert store._memory_get(p_local) is None

        # _write_merged OSError on read_bytes (lines 1147-1148)
        with monkeypatch.context() as mp:
            mp.setattr(Path, "read_bytes", lambda self: (_ for _ in ()).throw(OSError("rb")) if self == p_local else orig_read_bytes(self))
            merged_p, _ = store._write_merged(part_u)
            assert merged_p is part_u

        # adopt_legacy: empty legacy (1043), stale-epoch adjusted legacy (1047), valid adjusted legacy with bad manifest JSON (1078-1079) & part.epoch mismatch (1104-1105)
        sbc._reset_process_memory()
        old_empty = sbc.BarSeries.make("alpaca", "AAPL", "1day", scope="old_empty", adjusted=True)
        old_stale = sbc.BarSeries.make("alpaca", "AAPL", "1day", scope="old_stale", adjusted=True)
        old_good = sbc.BarSeries.make("alpaca", "AAPL", "1day", scope="old_good", adjusted=True)
        shared_s = sbc.BarSeries.make(
            "alpaca", "AAPL", "1day", scope="shared", adjusted=True,
            legacy_scopes=("old_empty", "old_stale", "old_good"),
        )
        # Write old_empty (no coverage)
        p_oe = sbc._series_dir(old_empty) / "2026.parquet"
        remote_client.objects[p_oe.relative_to(tmp_path).as_posix()] = sbc._encode_partition(
            sbc._Partition(old_empty, p_start, p_stop, p_oe)
        )
        # Write old_stale (epoch=0, manifest epoch=2)
        p_os = sbc._series_dir(old_stale) / "2026.parquet"
        stale_part = sbc._Partition(
            old_stale, p_start, p_stop, p_os,
            rows=self._sample_df(["2026-01-05"]),
            coverage=[(p_start, pd.Timestamp("2026-01-10", tz="UTC"))],
            epoch=0,
        )
        remote_client.objects[p_os.relative_to(tmp_path).as_posix()] = sbc._encode_partition(stale_part)
        m_os = sbc._series_dir(old_stale) / "series.json"
        remote_client.objects[m_os.relative_to(tmp_path).as_posix()] = json.dumps({"epoch": 2}).encode()
        # Write old_good (epoch=0, corrupt manifest JSON -> _Manifest(0, None), coverage ok)
        p_og = sbc._series_dir(old_good) / "2026.parquet"
        good_part = sbc._Partition(
            old_good, p_start, p_stop, p_og,
            rows=self._sample_df(["2026-01-05"]),
            coverage=[(p_start, pd.Timestamp("2026-01-10", tz="UTC"))],
            epoch=0,
        )
        remote_client.objects[p_og.relative_to(tmp_path).as_posix()] = sbc._encode_partition(good_part)
        m_og = sbc._series_dir(old_good) / "series.json"
        remote_client.objects[m_og.relative_to(tmp_path).as_posix()] = b"{not-json"

        loaded, manifests = store.load([(shared_s, p_start, p_stop)])
        assert len(loaded) == 1 and len(loaded[0].rows) == 1
        sbc.flush_shared_bar_writes(5.0)

        # part.epoch != manifest.epoch resets part (lines 1104-1105)
        sbc._reset_process_memory()
        s_ep = sbc.BarSeries.make("alpaca", "MSFT", "1day", scope="s_ep", adjusted=True)
        p_ep = sbc._series_dir(s_ep) / "2026.parquet"
        remote_client.objects[p_ep.relative_to(tmp_path).as_posix()] = sbc._encode_partition(
            sbc._Partition(s_ep, p_start, p_stop, p_ep, rows=self._sample_df(["2026-01-05"]),
                           coverage=[(p_start, pd.Timestamp("2026-01-10", tz="UTC"))], epoch=0)
        )
        m_ep = sbc._series_dir(s_ep) / "series.json"
        remote_client.objects[m_ep.relative_to(tmp_path).as_posix()] = json.dumps({"epoch": 5}).encode()
        loaded_ep, _ = store.load([(s_ep, p_start, p_stop)])
        assert loaded_ep[0].epoch == 5 and loaded_ep[0].rows.empty

        # save() with remote_allowed=False (1177) & empty remote bytes (1184-1185)
        submitted_jobs = []
        monkeypatch.setattr(sbc._UPLOADER, "submit", lambda _k, job: submitted_jobs.append(job))
        p_sv = sbc._series_dir(s_ep) / "2026.parquet"
        part_sv = sbc._Partition(s_ep, p_start, p_stop, p_sv, rows=self._sample_df(["2026-01-06"]),
                                 coverage=[(p_start, pd.Timestamp("2026-01-10", tz="UTC"))], epoch=5)
        store.save(part_sv)
        submitted_jobs[-1](False)  # remote_allowed=False
        remote_client.objects[p_sv.relative_to(tmp_path).as_posix()] = b"corrupt-empty"
        submitted_jobs[-1](True)  # remote decodes empty -> _remote_put directly

        # save_manifest() with remote_allowed=False (1211), remote newer epoch (1216), remote corrupt JSON (1217-1218), remote older epoch (1219)
        store.save_manifest(s_ep, sbc._Manifest(epoch=3, verified_at=pd.Timestamp("2026-02-01", tz="UTC")))
        m_job = submitted_jobs[-1]
        m_job(False)
        remote_client.objects[m_ep.relative_to(tmp_path).as_posix()] = json.dumps({"epoch": 9}).encode()
        m_job(True)  # newer epoch on remote -> skips put
        assert json.loads(remote_client.objects[m_ep.relative_to(tmp_path).as_posix()])["epoch"] == 9
        remote_client.objects[m_ep.relative_to(tmp_path).as_posix()] = b"bad-json"
        m_job(True)  # bad JSON -> overwrites
        assert json.loads(remote_client.objects[m_ep.relative_to(tmp_path).as_posix()])["epoch"] == 3
        remote_client.objects[m_ep.relative_to(tmp_path).as_posix()] = json.dumps({"epoch": 1}).encode()
        m_job(True)  # older epoch -> overwrites
        assert json.loads(remote_client.objects[m_ep.relative_to(tmp_path).as_posix()])["epoch"] == 3

        monkeypatch.undo()
        monkeypatch.setenv("LUMIBOT_SHARED_BARS", "true")
        monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
        monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: None)
        sbc._reset_process_memory()

        # read_bars_many: mixed scoped + unscoped (1537-1538), vouched_empty overlapping real bar (1462) across 2 partitions (1481),
        # cov_stop <= cov_start (1493), save & save_manifest failures (1512-1513, 1522-1523), restarted strict invalid bars (1440)
        s_scoped = sbc.BarSeries.make("alpaca", "NVDA", "1day", scope="sc1", adjusted=True)
        s_unscoped = sbc.BarSeries.make("alpaca", "UNSCOPED", "1day", scope=None, adjusted=False)

        def fetch_mixed(members, a, b):
            out = {}
            for m in members:
                if m == s_scoped:
                    df = self._sample_df(["2026-01-05"], price=100.0)
                    df.attrs["confirmedEmpty"] = [
                        (pd.Timestamp("2025-12-20", tz="UTC"), pd.Timestamp("2026-01-10", tz="UTC")),
                    ]
                    out[m] = df
                else:
                    out[m] = self._sample_df(["2026-01-05"], price=50.0)
            return out

        res = sbc.read_bars_many(
            [s_scoped, s_unscoped],
            "2025-12-25",
            "2026-01-10",
            fetch_mixed,
            now="2026-06-01",
            coverage_from_rows=True,
        )
        assert len(res[s_scoped]) == 1 and len(res[s_unscoped]) == 1

        # Trigger restarted adjusted series returning invalid OHLCV (line 1440)
        call_count = [0]
        def fetch_changed(members, a, b):
            call_count[0] += 1
            if call_count[0] == 1:
                return {s_scoped: self._sample_df(["2026-01-05", "2026-01-12"], price=200.0)}
            # On restart, return invalid negative price
            return {s_scoped: self._sample_df(["2026-01-05"], price=-5.0)}

        with pytest.raises(InvalidBars):
            sbc.read_bars_many(
                [s_scoped],
                "2026-01-05",
                "2026-01-15",
                fetch_changed,
                now="2026-06-01",
                strict_ohlcv=True,
            )

        # cov_stop <= cov_start (unsettled tail only) (line 1493) + save/save_manifest errors (1512-1513, 1522-1523)
        s_unset = sbc.BarSeries.make("alpaca", "META", "1day", scope="sc2", adjusted=True)
        sbc.read_bars_many(
            [s_unset],
            "2026-06-01",
            "2026-06-01",
            lambda ms, a, b: {s_unset: self._sample_df(["2026-06-01"], price=500.0)},
            now="2026-06-01T12:00:00Z",
            coverage_from_rows=True,
        )

        monkeypatch.setattr(sbc._Store, "save", lambda self, _p: (_ for _ in ()).throw(RuntimeError("save err")))
        monkeypatch.setattr(sbc._Store, "save_manifest", lambda self, _s, _m: (_ for _ in ()).throw(RuntimeError("man err")))
        s_err = sbc.BarSeries.make("alpaca", "AMZN", "1day", scope="sc3", adjusted=True)
        res_err = sbc.read_bars_many(
            [s_err],
            "2026-01-02",
            "2026-01-05",
            lambda ms, a, b: {s_err: self._sample_df(["2026-01-02"], price=180.0)},
            now="2026-06-01",
        )
        assert len(res_err[s_err]) == 1


# =============================================================================
# 5. lumibot/tools/broker_history.py
# =============================================================================


class TestBrokerHistoryGaps:
    def test_rate_limiter_adapter_tradier_schwab_webull_and_make_adapter(self, monkeypatch):
        from lumibot.tools import broker_history as bh
        from lumibot.tools.webull_helpers import WebullAPIError

        # RateLimiter sleeping and expiring old timestamps (lines 89, 93->95)
        now = [0.0]
        sleeps = []

        def fake_sleep(s):
            sleeps.append(s)
            now[0] += s

        lim = bh.RateLimiter(1, clock=lambda: now[0], sleep=fake_sleep)
        assert lim.acquire() == 0.0
        now[0] += 70.0  # expires previous entry before acquiring (line 89)
        assert lim.acquire() == 0.0
        waited = lim.acquire()
        assert waited > 60.0 and len(sleeps) == 1

        # Base BrokerHistoryAdapter methods (lines 162, 171, 186, 189, 195)
        base = bh.BrokerHistoryAdapter(scope="s", clock=lambda: now[0], sleep=fake_sleep)
        assert base.is_rate_limited(RuntimeError("x")) is False
        with pytest.raises(NotImplementedError):
            base._daily("SPY", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 5))
        with pytest.raises(bh.BrokerHistoryUnavailable, match="does not have crypto history"):
            base.daily_bars("BTC", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 5), kind="crypto")

        class AlwaysRateLimited(bh.BrokerHistoryAdapter):
            name = "testbroker"
            limits = bh.BrokerHistoryLimits(requests_per_minute=1)
            RATE_LIMIT_WAITS = (1.0,)

            def _daily(self, symbol, start, end):
                raise RuntimeError("429")

            def is_rate_limited(self, exc):
                return True

        rl = AlwaysRateLimited(scope="s", clock=lambda: now[0], sleep=fake_sleep)
        rl.limiter.sent.append(now[0])  # force limiter wait on first attempt (line 162)
        with pytest.raises(bh.BrokerHistoryRateLimited):
            rl.daily_bars("SPY", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 5))

        # TradierHistory empty frame returns None (line 227)
        t_client = SimpleNamespace(market=SimpleNamespace(get_historical_quotes=lambda *a, **kw: pd.DataFrame()))
        th = bh.TradierHistory(t_client, scope="s")
        assert th._daily("SPY", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 5)) is None

        # SchwabHistory error status, missing candles, empty candles, is_rate_limited (lines 258, 261, 264, 270-271)
        s_bad_status = SimpleNamespace(
            get_price_history_every_day=lambda *a, **kw: SimpleNamespace(status_code=500, text="err")
        )
        sh_err = bh.SchwabHistory(s_bad_status, scope="s")
        with pytest.raises(RuntimeError, match="returned 500"):
            sh_err._daily("SPY", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 5))

        s_no_candles = SimpleNamespace(
            get_price_history_every_day=lambda *a, **kw: SimpleNamespace(status_code=200, json=lambda: {})
        )
        with pytest.raises(RuntimeError, match="no candles"):
            bh.SchwabHistory(s_no_candles, scope="s")._daily("SPY", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 5))

        s_empty = SimpleNamespace(
            get_price_history_every_day=lambda *a, **kw: SimpleNamespace(status_code=200, json=lambda: {"candles": []})
        )
        assert bh.SchwabHistory(s_empty, scope="s")._daily("SPY", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 5)) is None
        assert sh_err.is_rate_limited(RuntimeError("Schwab returned 429")) is True
        assert sh_err.is_rate_limited(RuntimeError("500")) is False

        # make_adapter: webull, tradier (missing & ok), schwab (missing & ok), unknown (lines 276-318)
        fake_wb_ds = SimpleNamespace(
            get_equity_daily_range=lambda s, a, b: pd.DataFrame({"close": [1.0]}),
            get_crypto_daily_range=lambda s, a, b: pd.DataFrame({"close": [2.0]}),
            get_option_daily_range=lambda s, a, b: pd.DataFrame({"close": [3.0]}),
        )
        wb = bh.make_adapter("webull", {"data_source": fake_wb_ds})
        assert isinstance(wb, bh.WebullHistory)
        with pytest.raises(bh.BrokerHistoryUnavailable):
            wb.check_asset(SimpleNamespace(asset_type="future", symbol="ES"))
        assert wb._daily("SPY", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)) is not None
        assert wb._daily_for_kind("crypto", "BTC", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)) is not None
        assert wb._daily_for_kind("option", "SPY260102C00500000", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)) is not None
        with pytest.raises(bh.BrokerHistoryUnavailable):
            wb._daily_for_kind("forex", "EURUSD", dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2))
        assert wb.is_rate_limited(WebullAPIError("429", status=429)) is True
        assert wb.is_rate_limited(WebullAPIError("500", status=500)) is False

        from lumibot import credentials
        monkeypatch.setattr(credentials, "TRADIER_CONFIG", {})
        with pytest.raises(bh.BrokerHistoryUnavailable, match="TRADIER_ACCESS_TOKEN"):
            bh.make_adapter("tradier", {})

        fake_tradier_mod = types.ModuleType("lumiwealth_tradier")
        fake_tradier_mod.Tradier = lambda acc, tok, paper: SimpleNamespace(acc=acc, tok=tok, paper=paper)
        monkeypatch.setitem(sys.modules, "lumiwealth_tradier", fake_tradier_mod)
        th_built = bh.make_adapter("tradier", {"ACCESS_TOKEN": "tok", "ACCOUNT_NUMBER": "acc", "PAPER": False})
        assert isinstance(th_built, bh.TradierHistory)

        monkeypatch.setattr(credentials, "SCHWAB_CONFIG", {})
        from lumibot.data_sources.schwab_data import SchwabData
        monkeypatch.setattr(SchwabData, "create_schwab_client", staticmethod(lambda *a, **kw: None))
        with pytest.raises(bh.BrokerHistoryUnavailable, match="connected Schwab client"):
            bh.make_adapter("schwab", {})

        sh_built = bh.make_adapter("schwab", {"SCHWAB_ACCOUNT_NUMBER": "123", "client": s_empty})
        assert isinstance(sh_built, bh.SchwabHistory)

        with pytest.raises(ValueError, match="Unknown broker history source"):
            bh.make_adapter("unknown_broker")


# =============================================================================
# 6. lumibot/tools/futures_roll.py
# =============================================================================


class TestFuturesRollGaps:
    def test_calendar_fallbacks_roll_rules_and_schedule_edges(self, monkeypatch):
        from lumibot.tools import futures_roll as fr

        # _normalize_reference_date(None) (line 239)
        assert fr._normalize_reference_date(None).tzinfo is not None

        # _get_us_futures_calendar & _previous_us_futures_trading_day fallback paths (lines 304-318)
        monkeypatch.setattr(fr, "_US_FUTURES_CALENDAR", False)
        assert fr._previous_us_futures_trading_day(dt.date(2026, 3, 22)) == dt.date(2026, 3, 20)  # Sun -> Fri

        empty_cal = SimpleNamespace(valid_days=lambda **kw: [])
        monkeypatch.setattr(fr, "_US_FUTURES_CALENDAR", empty_cal)
        assert fr._previous_us_futures_trading_day(dt.date(2026, 3, 20)) == dt.date(2026, 3, 20)

        # Force _get_us_futures_calendar and _get_cme_business_day_calendar import error paths
        fake_mcal = SimpleNamespace(get_calendar=lambda _n: (_ for _ in ()).throw(RuntimeError("no cal")))
        monkeypatch.setitem(sys.modules, "pandas_market_calendars", fake_mcal)
        monkeypatch.setattr(fr, "_US_FUTURES_CALENDAR", None)
        assert fr._get_us_futures_calendar() is False
        monkeypatch.setattr(fr, "_CME_BUSINESS_DAY_CALENDAR", None)
        assert fr._get_cme_business_day_calendar() is False

        # _prior_month_25th_minus_trading_days: month==1, no cal, empty valid, short valid (lines 354-374)
        monkeypatch.setattr(fr, "_CME_BUSINESS_DAY_CALENDAR", False)
        monkeypatch.setattr(fr, "_US_FUTURES_CALENDAR", False)
        dt_jan = fr._prior_month_25th_minus_trading_days(2026, 1, 3)
        assert dt_jan.year == 2025 and dt_jan.month == 12

        monkeypatch.setattr(fr, "_CME_BUSINESS_DAY_CALENDAR", empty_cal)
        dt_empty = fr._prior_month_25th_minus_trading_days(2026, 3, 3)
        assert dt_empty.day == 25

        short_cal = SimpleNamespace(valid_days=lambda **kw: [pd.Timestamp("2026-02-20")])
        monkeypatch.setattr(fr, "_CME_BUSINESS_DAY_CALENDAR", short_cal)
        dt_short = fr._prior_month_25th_minus_trading_days(2026, 3, 3)
        assert dt_short.date() == dt.date(2026, 2, 20)

        # _ng_last_trade_date & _calculate_roll_trigger insufficient valid_days (lines 428, 516)
        fr._ng_last_trade_date.cache_clear()
        fr._calculate_roll_trigger.cache_clear()
        monkeypatch.setitem(sys.modules, "pandas_market_calendars", SimpleNamespace(get_calendar=lambda _n: empty_cal))
        with pytest.raises(ValueError, match="three prior business days"):
            fr._ng_last_trade_date(2026, 4)
        with pytest.raises(ValueError, match="enough prior business days"):
            fr._calculate_roll_trigger(2026, 4, fr.ROLL_RULES["GC"])

        # _month_business_days weekday fallback when cal=False (line 443)
        fr._month_business_days.cache_clear()
        monkeypatch.setattr(fr, "_CME_BUSINESS_DAY_CALENDAR", False)
        days = fr._month_business_days(2026, 2)
        assert len(days) == 20

        # _business_day_on_or_before loop exhaustion (line 460)
        monkeypatch.setattr(fr, "_month_business_days", lambda y, m: ())
        assert fr._business_day_on_or_before(dt.date(2026, 2, 15)) == dt.date(2026, 2, 5)

        monkeypatch.undo()
        fr._ng_last_trade_date.cache_clear()
        fr._calculate_roll_trigger.cache_clear()
        fr._month_business_days.cache_clear()

        # _calculate_roll_trigger with unknown anchor and offset_business_days=0 (lines 539, 545)
        custom_rule = fr.RollRule(offset_business_days=0, anchor="unknown_anchor")
        r_dt = fr._calculate_roll_trigger(2026, 3, custom_rule)
        assert r_dt.day == 15 and r_dt.minute == 5

        # _get_contract_months(None) (line 561)
        assert fr._get_contract_months(None) == (3, 6, 9, 12)

        # _legacy_mid_month all branches (lines 588-599)
        assert fr._legacy_mid_month(dt.datetime(2026, 12, 15)) == (2027, 3)
        assert fr._legacy_mid_month(dt.datetime(2026, 11, 1)) == (2026, 12)
        assert fr._legacy_mid_month(dt.datetime(2026, 9, 16)) == (2026, 12)
        assert fr._legacy_mid_month(dt.datetime(2026, 8, 1)) == (2026, 9)
        assert fr._legacy_mid_month(dt.datetime(2026, 6, 16)) == (2026, 9)
        assert fr._legacy_mid_month(dt.datetime(2026, 5, 1)) == (2026, 6)
        assert fr._legacy_mid_month(dt.datetime(2026, 3, 16)) == (2026, 6)
        assert fr._legacy_mid_month(dt.datetime(2026, 2, 1)) == (2026, 3)

        # build_contract_symbol invalid month & year_digits=1, 4 (lines 651, 655)
        with pytest.raises(ValueError, match="Unsupported futures month"):
            fr.build_contract_symbol("ES", 2026, 13)
        assert fr.build_contract_symbol("ES", 2026, 3, year_digits=1) == "ESH6"
        assert fr.build_contract_symbol("ES", 2026, 3, year_digits=4) == "ESH2026"

        # resolve_symbols_for_range edge cases (lines 666, 671, 687, 697)
        es = SimpleNamespace(symbol="ES")
        assert fr.resolve_symbols_for_range(es, None, dt.datetime(2026, 3, 1)) == []
        syms_rev = fr.resolve_symbols_for_range(es, dt.datetime(2026, 4, 1), dt.datetime(2026, 2, 1))
        assert len(syms_rev) >= 1

        # Force final_symbol not in seen (line 697)
        seq = iter(["ESH26", "ESM26", "ESU26"])
        monkeypatch.setattr(fr, "resolve_symbol_for_datetime", lambda a, d, year_digits=2: next(seq, "ESZ26"))
        syms_extra = fr.resolve_symbols_for_range(es, dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2))
        assert syms_extra[-1] == "ESU26"
        monkeypatch.undo()

        # build_roll_schedule: None, reversed, unknown symbol (no rule), non-increasing RuntimeError, empty clipped (lines 702-750)
        assert fr.build_roll_schedule(es, None, dt.datetime(2026, 3, 1)) == []
        unk = SimpleNamespace(symbol="ZZZZ")
        sched_unk = fr.build_roll_schedule(unk, dt.datetime(2026, 4, 1), dt.datetime(2026, 3, 1))
        assert len(sched_unk) >= 1
        # Second call hits _note_default_rule already-noted branch
        fr.determine_contract_year_month("ZZZZ", dt.datetime(2026, 3, 1))

        # Non-increasing roll_dt <= cursor -> RuntimeError (line 721)
        monkeypatch.setattr(fr, "_calculate_roll_trigger", lambda y, m, r: fr._to_timezone(dt.datetime(2020, 1, 1)))
        with pytest.raises(RuntimeError, match="Non-increasing roll schedule"):
            fr.build_roll_schedule(es, dt.datetime(2026, 1, 1), dt.datetime(2026, 2, 1))
        monkeypatch.undo()

        # Same start == end -> empty clipped returns unclipped schedule (line 742)
        t_eq = dt.datetime(2026, 1, 10, 12, 0)
        sched_eq = fr.build_roll_schedule(es, t_eq, t_eq)
        assert len(sched_eq) >= 1


# =============================================================================
# 7. lumibot/tools/option_bar_bundle.py
# =============================================================================


class TestOptionBarBundleGaps:
    def test_option_bar_bundle_all_gaps(self, tmp_path, monkeypatch):
        from lumibot.tools import backtest_cache
        from lumibot.tools import option_bar_bundle as obb

        obb.clear_memory_cache()

        # _get_remote_cache exception (lines 44-45)
        monkeypatch.setattr(backtest_cache, "get_backtest_cache", lambda: (_ for _ in ()).throw(RuntimeError("x")))
        assert obb._get_remote_cache() is None

        # parse_occ_key non-str & invalid calendar date (lines 58, 65-66)
        assert obb.parse_occ_key(123) is None  # type: ignore[arg-type]
        assert obb.parse_occ_key("SPY250231C00100000") is None

        # normalize_bundle_timestep non-matching fallback (line 97)
        assert obb.normalize_bundle_timestep("5sec!") == "5sec"
        assert obb.normalize_bundle_timestep("5unknown") == "5unknown"

        # _normalize_contract_frame empty, unnamed index, missing volume col (lines 115, 117->121, 126-127)
        assert obb._normalize_contract_frame("SPY260116C00500000", pd.DataFrame()).empty
        df_min = pd.DataFrame(
            {"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5]},
            index=pd.DatetimeIndex(["2026-01-05"], tz="UTC"),
        )
        norm = obb._normalize_contract_frame("SPY260116C00500000", df_min)
        assert "volume" in norm.columns and float(norm["volume"].iloc[0]) == 0.0

        # _parse_coverage non-dict, bad bounds, bad JSON (lines 146-154)
        assert obb._parse_coverage(b"not-json") == {}
        assert obb._parse_coverage(b"[1, 2]") == {}
        assert obb._parse_coverage(json.dumps({"A": [1], "B": [None, "2026-01-02"]}).encode()) == {}

        # write_bundle & read_bundle_symbols: coverage merge (258), publish_remote=True & remote error (279-284),
        # remote ensure_local_file error (176-177), bad confirmed_empty JSON (192-193), stat OSError (202-203), LRU eviction (207),
        # expired option cutoff (308), empty wanted (326), empty df (338), no matching symbol in df (342)
        class FakeRemote:
            enabled = True
            def __init__(self, fail=False):
                self.fail = fail
                self.ensured = 0
                self.updated = 0
            def ensure_local_file(self, p):
                self.ensured += 1
                if self.fail:
                    raise RuntimeError("remote read fail")
            def on_local_update(self, p):
                self.updated += 1
                if self.fail:
                    raise RuntimeError("remote write fail")

        fr_fail = FakeRemote(fail=True)
        monkeypatch.setattr(backtest_cache, "get_backtest_cache", lambda: fr_fail)
        sym1 = "SPY260116C00500000"
        sym_empty = "SPY260116P00500000"
        p = obb.write_bundle(
            root="SPY",
            expiry_month="2026-01",
            timestep="1m",
            frames={sym1: df_min},
            confirmed_empty=[sym_empty],
            coverage_start="2026-01-02",
            coverage_end="2026-01-10",
            cache_root=tmp_path,
            publish_remote=True,
        )
        assert fr_fail.ensured == 1 and fr_fail.updated == 1

        # Second write merges coverage bounds (line 258) and succeeds publishing
        fr_ok = FakeRemote(fail=False)
        monkeypatch.setattr(backtest_cache, "get_backtest_cache", lambda: fr_ok)
        obb.write_bundle(
            root="SPY",
            expiry_month="2026-01",
            timestep="1m",
            frames={sym1: df_min},
            confirmed_empty=[sym_empty],
            coverage_start="2026-01-01",
            coverage_end="2026-01-18",
            cache_root=tmp_path,
            publish_remote=True,
        )
        assert fr_ok.updated == 1

        # Request ending AFTER expiry_cutoff (2026-01-17) is still covered by cov_end=2026-01-18 (line 308)
        loaded, empties = obb.read_bundle_symbols(
            root="SPY",
            expiry_month="2026-01",
            timestep="1m",
            symbols=[sym1, sym_empty],
            start="2026-01-01",
            end="2026-02-01",
            cache_root=tmp_path,
        )
        assert sym1 in loaded and sym_empty in empties
        assert obb.read_bundle_symbols(root="SPY", expiry_month="2026-01", timestep="1m", symbols=[], cache_root=tmp_path) == ({}, set())

        # Bundle with non-empty df where requested eligible symbol is only in confirmed_empty (line 342)
        loaded_only_e, emp_only = obb.read_bundle_symbols(
            root="SPY",
            expiry_month="2026-01",
            timestep="1m",
            symbols=[sym_empty],
            start="2026-01-01",
            end="2026-01-10",
            cache_root=tmp_path,
        )
        assert loaded_only_e == {} and emp_only == {sym_empty}

        # Empty-df bundle with confirmed_empty (line 338)
        obb.write_bundle(
            root="QQQ",
            expiry_month="2026-01",
            timestep="1m",
            frames={},
            confirmed_empty=["QQQ260116C00400000"],
            coverage_start="2026-01-01",
            coverage_end="2026-01-10",
            cache_root=tmp_path,
        )
        l_emp, s_emp = obb.read_bundle_symbols(
            root="QQQ",
            expiry_month="2026-01",
            timestep="1m",
            symbols=["QQQ260116C00400000"],
            start="2026-01-01",
            end="2026-01-10",
            cache_root=tmp_path,
        )
        assert l_emp == {} and s_emp == {"QQQ260116C00400000"}

        # Corrupt lumibot_confirmed_empty metadata + stat() OSError + LRU eviction (lines 192-193, 202-203, 207)
        import pyarrow.parquet as pq
        tbl = pq.read_table(p)
        meta = dict(tbl.schema.metadata or {})
        meta[b"lumibot_confirmed_empty"] = b"{bad-json"
        pq.write_table(tbl.replace_schema_metadata(meta), p)
        obb.clear_memory_cache()
        for i in range(35):
            obb._MEMORY_CACHE[tmp_path / f"fake_{i}.parquet"] = (0.0, pd.DataFrame(), set(), {})
        after_read = [False]
        orig_read_table = pq.read_table
        def read_table_hook(*a, **kw):
            res = orig_read_table(*a, **kw)
            after_read[0] = True
            return res
        orig_stat = Path.stat
        def stat_fail_after_read(self, *a, **kw):
            if self == p and after_read[0]:
                raise OSError("gone")
            return orig_stat(self, *a, **kw)
        with monkeypatch.context() as mp:
            mp.setattr(pq, "read_table", read_table_hook)
            mp.setattr(Path, "stat", stat_fail_after_read)
            df_r, empty_r, _ = obb._read_bundle_raw(p)
        assert not df_r.empty and empty_r == set()
        assert len(obb._MEMORY_CACHE) <= obb._MEMORY_CACHE_MAX
        obb.clear_memory_cache()


# =============================================================================
# 8. lumibot/tools/parquet_series_cache.py
# =============================================================================


class TestParquetSeriesCacheGaps:
    def test_parquet_series_cache_all_gaps(self, tmp_path, monkeypatch):
        from lumibot.tools import parquet_series_cache as psc

        p = tmp_path / "series.parquet"
        cache = psc.ParquetSeriesCache(path=p)

        # hydrate_remote exception (lines 40-41)
        monkeypatch.setattr(psc, "get_backtest_cache", lambda: SimpleNamespace(
            ensure_local_file=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("net")),
            on_local_update=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("up")),
        ))
        cache.hydrate_remote()

        # read corrupted parquet (48-49)
        p.write_bytes(b"not a parquet")
        assert cache.read().empty

        # read empty parquet (51)
        pd.DataFrame({"close": pd.Series(dtype=float)}).to_parquet(p)
        assert cache.read().empty

        # read with index_coercer raising (54-57)
        df_plain = pd.DataFrame({"datetime": ["2026-01-02T00:00:00Z"], "close": [10.0], "missing": [None]})
        df_plain.to_parquet(p)
        c_bad = psc.ParquetSeriesCache(path=p, index_coercer=lambda _d: (_ for _ in ()).throw(ValueError("coerce")))
        assert c_bad.read().empty

        # read non-DatetimeIndex with "datetime" column & "missing" column (60-62, 78)
        got = cache.read()
        assert len(got) == 1 and bool(got["missing"].iloc[0]) is False

        # read non-DatetimeIndex WITHOUT "datetime" column (64)
        pd.DataFrame({"close": [10.0]}).to_parquet(p)
        assert cache.read().empty

        # tz_convert fails -> tz_localize fails -> pass (71-75)
        df_idx = pd.DataFrame({"close": [1.0]}, index=pd.DatetimeIndex(["2026-01-02"], tz="UTC"))
        df_idx.to_parquet(p)
        c_bad_tz = psc.ParquetSeriesCache(path=p, tz="Not/A_Timezone")
        assert len(c_bad_tz.read()) == 1

        # _write non-DatetimeIndex raises ValueError (98)
        with pytest.raises(ValueError, match="indexed by datetime"):
            cache.write(pd.DataFrame({"close": [1.0]}))

        # _write on_local_update error swallowed (114-115)
        cache.write(df_idx)

        # merge empty incoming (122) & "missing" column fillna (126)
        assert psc.ParquetSeriesCache.merge(df_idx, pd.DataFrame()) is df_idx
        df_m1 = pd.DataFrame({"close": [1.0], "missing": [None]}, index=pd.DatetimeIndex(["2026-01-02"], tz="UTC"))
        df_m2 = pd.DataFrame({"close": [2.0], "missing": [True]}, index=pd.DatetimeIndex(["2026-01-03"], tz="UTC"))
        merged = psc.ParquetSeriesCache.merge(df_m1, df_m2)
        assert list(merged["missing"]) == [False, True]


# =============================================================================
# 9. lumibot/tools/ibkr_history_health.py
# =============================================================================


class TestIbkrHistoryHealthGaps:
    def test_ibkr_history_health_all_gaps(self, monkeypatch):
        from lumibot.tools import ibkr_history_health as hh

        hh.reset_ibkr_history_health()
        try:
            # classify_history_failure with provider_details attr (line 65)
            exc = RuntimeError("timeout")
            exc.provider_details = {"classification": "rate_limited", "status_code": 429}
            cls = hh.classify_history_failure(exc)
            assert cls.reason == "rate_limited"

            # group_contiguous_missing_sessions skips session not in expected (line 142)
            groups = hh.group_contiguous_missing_sessions(
                [pd.Timestamp("2026-01-02")],
                [pd.Timestamp("2026-01-05")],
            )
            assert groups == []

            # coalesce_nearby_session_groups empty group & > max span (lines 165, 173)
            coal = hh.coalesce_nearby_session_groups(
                [[], [pd.Timestamp("2026-01-02")], [pd.Timestamp("2026-02-01")]],
                max_calendar_span_days=5,
            )
            assert len(coal) == 2

            # split_session_groups invalid max_sessions (line 185) & padded_repair_window empty (line 202)
            with pytest.raises(ValueError):
                hh.split_session_groups([[pd.Timestamp("2026-01-02")]], max_sessions=0)
            with pytest.raises(ValueError):
                hh.padded_repair_window([])

            # record_optional_corporate_action_issue repeated (branch 251)
            now = dt.datetime(2026, 1, 5, 15, 0, tzinfo=dt.timezone.utc)
            hh.record_optional_corporate_action_issue(symbol="AAPL", when=now)
            hh.record_optional_corporate_action_issue(symbol="AAPL", when=now)

            # record_backtest_availability_requirement all branches (lines 293, 300-304)
            stock = SimpleNamespace(symbol="SPY", asset_type="stock", expiration="")
            crypto = SimpleNamespace(symbol="BTC", asset_type="crypto", expiration="")
            hh.record_backtest_availability_requirement(asset=stock, timestep="minute", when=now, history_as_of=None)
            hh.record_backtest_availability_requirement(asset=crypto, timestep="minute", when=now, history_as_of=now)
            hh.record_backtest_availability_requirement(asset=stock, timestep="day", when=now, history_as_of=now)
            hh.record_backtest_availability_requirement(
                asset=stock, timestep="minute", when=now - dt.timedelta(hours=1), history_as_of=now
            )
            # Open market window -> records required availability failure
            open_when = dt.datetime(2026, 1, 5, 16, 0, tzinfo=dt.timezone.utc)
            hh.record_backtest_availability_requirement(
                asset=stock, timestep="minute", when=open_when, history_as_of=open_when
            )

            # record_required_data_issue invalid recovery_cause (line 344) + repeated update (lines 301-303)
            with pytest.raises(ValueError, match="unknown recovery cause"):
                hh.record_required_data_issue(asset=stock, timestep="day", when=now, reason="r", recovery_cause="bogus")
            hh.record_required_data_issue(asset=stock, timestep="day", when=now, reason="dup_r", recovery_cause="unknown", retryable=True)
            hh.record_required_data_issue(asset=stock, timestep="day", when=now, reason="dup_r", recovery_cause="unknown", retryable=False)

            # _series_history_starts_at edge branches (lines 543, 545, 556)
            hh.record_history_health(
                symbol="OTHER", asset_type="stock", timestep="day",
                requested_start=dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc),
                requested_end=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
                outcome=hh.HistoryOutcome.COMPLETE,
            )
            hh.record_history_health(
                symbol="SPY", asset_type="stock", timestep="day",
                requested_start=dt.datetime(2026, 2, 1, tzinfo=dt.timezone.utc),
                requested_end=dt.datetime(2026, 3, 1, tzinfo=dt.timezone.utc),
                outcome=hh.HistoryOutcome.COMPLETE,
            )
            hh.record_history_health(
                symbol="SPY", asset_type="stock", timestep="day",
                requested_start=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
                requested_end=dt.datetime(2026, 1, 10, tzinfo=dt.timezone.utc),
                outcome=hh.HistoryOutcome.PARTIAL,
                missing_sessions=["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"],
            )
            with hh._HEALTH_LOCK:
                # Overstate missing_session_count > (first - requested_start).days -> returns False (line 556)
                for h in hh._HEALTH_BY_SERIES.values():
                    if h["outcome"] == hh.HistoryOutcome.PARTIAL.value:
                        h["missing_session_count"] = 999
                assert hh._series_history_starts_at("SPY", "stock", "day", pd.Timestamp("2026-01-05")) is False

            # record_required_history repeated with differing recovery_cause -> resets to "unknown" (line 519)
            hh.reset_ibkr_history_health()
            hh.record_history_health(
                symbol="SPY", asset_type="stock", timestep="day",
                requested_start=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
                requested_end=dt.datetime(2026, 1, 10, tzinfo=dt.timezone.utc),
                outcome=hh.HistoryOutcome.TRANSIENT_FAILURE,
                reason="rate_limited",
            )
            hh.record_required_history(asset=stock, timestep="day", requested_bars=2, frame=None, when=now)
            hh.reset_ibkr_history_health()
            hh.record_required_data_issue(
                asset=stock, timestep="day", when=now, reason="insufficient_required_history",
                recovery_cause="temporary_download_failure", retryable=True,
            )
            df_short = pd.DataFrame({"open": [1.0], "high": [2.0], "low": [1.0], "close": [1.5]}, index=pd.DatetimeIndex(["2026-01-05"], tz="UTC"))
            hh.record_required_history(asset=stock, timestep="day", requested_bars=5, frame=df_short, when=now)

            # record_skipped_asset hitting 500 cap (line 414)
            with hh._HEALTH_LOCK:
                for i in range(500):
                    hh._SKIPPED_ASSETS[(f"S{i}", "stock", "day")] = {"first_date": "2026-01-01", "last_date": "2026-01-01", "occurrences": 1, "symbol": f"S{i}", "asset_type": "stock", "timestep": "day", "reason": "r"}
            hh.record_skipped_asset(asset=SimpleNamespace(symbol="OVER", asset_type="stock"), timestep="day", when=now, reason="r")
            assert ("OVER", "stock", "day") not in hh._SKIPPED_ASSETS
            hh.reset_ibkr_history_health()

            # record_required_history: requested <= 0 (line 519), valuation (line 543), availability (line 545), reason is None (line 556)
            hh.record_required_history(asset=stock, timestep="day", requested_bars=0, frame=None, when=now)
            hh.record_required_history(asset=stock, timestep="day", requested_bars=1, frame=None, when=now, requirement="valuation")
            hh.record_required_history(asset=stock, timestep="day", requested_bars=1, frame=None, when=now, requirement="availability")

            # Fast path non-float close column (branch 496->506) and full path reason is None (line 556)
            df_int = pd.DataFrame(
                {"open": [1], "high": [2], "low": [1], "close": [2]},
                index=pd.DatetimeIndex(["2026-01-05"], tz="UTC"),
            )
            hh.record_required_history(asset=stock, timestep="day", requested_bars=1, frame=df_int, when=now)
            monkeypatch.setattr(hh, "_RECORD_FAST_PATH", False)
            hh.record_required_history(asset=stock, timestep="day", requested_bars=1, frame=df_int, when=now)
            monkeypatch.undo()

            # retry_after_datetime naive & aware (lines 684-687)
            naive = dt.datetime(2026, 1, 5, 12, 0)
            assert hh.retry_after_datetime(ttl_seconds=60, now=naive) == dt.datetime(2026, 1, 5, 12, 1, tzinfo=dt.timezone.utc)
            assert hh.retry_after_datetime(ttl_seconds=60, now=now) == now + dt.timedelta(seconds=60)

            # audit_ibkr_cache_frame(None) (line 694)
            assert hh.audit_ibkr_cache_frame(None)["rows"] == 0

            # reset_ibkr_history_health clears ibkr_helper caches when loaded (branch 675)
            fake_helper = SimpleNamespace(_IBKR_EQUITY_BASIS_CACHE={"a": 1})
            monkeypatch.setitem(sys.modules, "lumibot.tools.ibkr_helper", fake_helper)
            hh.reset_ibkr_history_health()
            assert fake_helper._IBKR_EQUITY_BASIS_CACHE == {}
        finally:
            hh.reset_ibkr_history_health()


# =============================================================================
# 10. lumibot/tools/ibkr_equity_basis.py
# =============================================================================


class TestIbkrEquityBasisGaps:
    def test_ibkr_equity_basis_validation_errors(self):
        from lumibot.tools.ibkr_equity_basis import (
            EquityBasisError,
            EquityBasisSnapshot,
            _session_date,
            equity_basis_from_frame,
        )

        # _session_date errors (lines 27, 31-32)
        with pytest.raises(EquityBasisError):
            _session_date(None)
        with pytest.raises(EquityBasisError):
            _session_date(pd.NaT)
        with pytest.raises(EquityBasisError):
            _session_date("not-a-date")

        aware = "2026-01-10T15:00:00+00:00"
        # __post_init__ checks (lines 66-90)
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot("2026-01-10T15:00:00", "2026-01-10", ())  # naive as_of (line 66)
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot("not-a-ts", "2026-01-10", ())
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot(aware, "2026-01-10", (), actions_verified="yes")  # type: ignore[arg-type]
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot(aware, "2026-01-10", (), actions_verified=False)
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot(aware, "2026-01-15", ())  # coverage after as_of (line 77)
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot(aware, "2026-01-10", [])  # type: ignore[arg-type]
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot(aware, "2026-01-10", (("2026-01-05", 0.5),))
        with pytest.raises(EquityBasisError):
            EquityBasisSnapshot(aware, "2026-01-10", (("2026-01-05", "0.5", 1.0),))

        # from_verified_actions checks (lines 116, 118)
        with pytest.raises(EquityBasisError, match="cannot be after as_of"):
            EquityBasisSnapshot.from_verified_actions(
                pd.DataFrame({"Dividends": [], "Stock Splits": []}),
                as_of=aware,
                coverage_through="2026-01-15",
            )
        dup_cols = pd.DataFrame([[0.0, 0.0, 0.0]], columns=["Dividends", "Dividends", "Stock Splits"], index=["2026-01-05"])
        with pytest.raises(EquityBasisError, match="columns must be unique"):
            EquityBasisSnapshot.from_verified_actions(dup_cols, as_of=aware, coverage_through="2026-01-10")
        dup_dates = pd.DataFrame(
            {"Dividends": [0.0, 0.0], "Stock Splits": [0.0, 0.0]},
            index=["2026-01-05", "2026-01-05"],
        )
        with pytest.raises(EquityBasisError, match="dates must be unique"):
            EquityBasisSnapshot.from_verified_actions(dup_dates, as_of=aware, coverage_through="2026-01-10")

        # equity_basis_from_frame errors (lines 172, 175, 189)
        f_bad_schema = pd.DataFrame({"close": [1.0]})
        f_bad_schema.attrs["ibkr_equity_basis"] = {"schema": "unknown"}
        with pytest.raises(EquityBasisError):
            equity_basis_from_frame(f_bad_schema)

        f_contra = pd.DataFrame({"close": [1.0]})
        f_contra.attrs["ibkr_equity_basis"] = {"schema": "ibkr-equity-actions-v1", "actions_verified": False}
        with pytest.raises(EquityBasisError):
            equity_basis_from_frame(f_contra)

        # _frame_basis with invalid metadata dict missing split_fingerprint (line 189)
        from lumibot.tools.ibkr_equity_basis import _frame_basis
        f_bad_meta = pd.DataFrame({"close": [1.0]})
        f_bad_meta.attrs["ibkr_equity_basis"] = {"split_fingerprint": ""}
        with pytest.raises(EquityBasisError):
            _frame_basis(f_bad_meta)


# =============================================================================
# 11. lumibot/tools/report_speedups.py
# =============================================================================


class TestReportSpeedupsGaps:
    def test_report_speedups_all_gaps(self, monkeypatch):
        from lumibot.tools import report_speedups as rs
        import importlib

        # _import_report_modules failure returns cleanly (lines 57, 59)
        orig_import = importlib.import_module
        monkeypatch.setattr(importlib, "import_module", lambda _n: (_ for _ in ()).throw(ImportError("nope")))
        rs._import_report_modules()
        monkeypatch.setattr(importlib, "import_module", orig_import)

        # start_requested_report_prewarm when requested=True (lines 110-111)
        rs._prewarm_requested = True
        called = []
        monkeypatch.setattr(rs, "prewarm_report_imports", lambda: called.append(1))
        rs.start_requested_report_prewarm()
        assert called == [1] and rs._prewarm_requested is False

        # wait_for_risk_free_prefetch with a live thread (branch 174->173)
        ev = threading.Event()
        t = threading.Thread(target=lambda: ev.wait(2.0), daemon=True)
        t.start()
        with rs._risk_free_lock:
            rs._risk_free_threads["__cov_test__"] = t
        ev.set()
        rs.wait_for_risk_free_prefetch()
        with rs._risk_free_lock:
            rs._risk_free_threads.pop("__cov_test__", None)

        # _fingerprint edges (lines 188, 199, 210)
        assert rs._fingerprint([1, 2, 3]) is None
        s_obj = pd.Series(["a", "b"], index=["x", "y"])
        assert isinstance(rs._fingerprint(s_obj), str)

        # _drawdown_details_key & _aggregate_returns_key edges (lines 218, 227, 230, 236, 239)
        s = pd.Series([0.01, -0.02], index=pd.date_range("2026-01-01", periods=2))
        assert rs._drawdown_details_key((s, 2), {}) is None
        assert rs._drawdown_details_key((s,), {"a": 1}) is None
        assert rs._aggregate_returns_key((s, "month", True, "extra"), {}) is None
        assert rs._aggregate_returns_key((s, "month"), {"bad": 1}) is None
        assert rs._aggregate_returns_key((s, "day"), {}) is None
        assert rs._aggregate_returns_key((s, "month", "not_bool"), {}) is None
        assert rs._aggregate_returns_key(([1, 2], "month", True), {}) is None

        # _install_cached_functions key_builder raising falls through to original (lines 289-290)
        fake_mod = types.ModuleType("fake_qs_mod")
        fake_mod.fn = lambda x: x + 1
        monkeypatch.setitem(sys.modules, "fake_qs_mod", fake_mod)
        monkeypatch.setattr(
            rs,
            "_CACHED_FUNCTIONS",
            (("fake_qs_mod", "fn", lambda a, kw: (_ for _ in ()).throw(RuntimeError("key err"))),),
        )
        with rs.report_computation_cache():
            assert fake_mod.fn(5) == 6
        # Also test restore when someone else replaced the attribute (branch 263->262)
        with rs.report_computation_cache():
            fake_mod.fn = lambda x: x + 2
        assert fake_mod.fn(5) == 7


# =============================================================================
# 12. lumibot/tools/index_option_roots.py
# =============================================================================


class TestIndexOptionRootsGaps:
    def test_as_date_and_vix_monthly_holiday(self, monkeypatch):
        from lumibot.tools import index_option_roots as ior

        assert ior._as_date(None) is None
        assert ior._as_date(dt.datetime(2026, 3, 20, 12, 0)) == dt.date(2026, 3, 20)
        assert ior._as_date(dt.date(2026, 3, 20)) == dt.date(2026, 3, 20)
        assert ior._as_date(SimpleNamespace(date=lambda: dt.date(2026, 3, 20))) == dt.date(2026, 3, 20)
        assert ior._as_date(SimpleNamespace(date=lambda: (_ for _ in ()).throw(RuntimeError("bad")))) is None
        assert ior._as_date("2026-03-20") == dt.date(2026, 3, 20)
        assert ior._as_date("not-a-date") is None

        assert ior.is_index_monthly_expiration("SPX", None) is False

        # VIX Tuesday when Wednesday is an exchange holiday (e.g. 2026-07-15 Wed -> 2026-08-14? Check 30 days before 3rd Fri)
        # 2026-08-21 is 3rd Friday of Aug 2026; 30 days before is Wed 2026-07-22; day before is Tue 2026-07-21
        monkeypatch.setattr(ior, "_exchange_holidays", lambda: frozenset({dt.date(2026, 7, 22)}))
        assert ior.is_index_monthly_expiration("VIX", dt.date(2026, 7, 21)) is True


# =============================================================================
# 13. lumibot/tools/symbol_normalization.py
# =============================================================================


class TestSymbolNormalizationGaps:
    def test_symbol_normalization_all_gaps(self, monkeypatch):
        from lumibot.tools import symbol_normalization as sn

        class BadEq:
            def __ne__(self, other):
                raise RuntimeError("no ne")

        assert sn._is_nan(BadEq()) is False
        assert sn._normalize_symbol_text(None) is None
        assert math.isnan(sn._normalize_symbol_text(float("nan")))
        assert sn._parse_class_share_symbol("") is None
        assert sn.normalize_symbol_for_internal(None) is None
        assert sn.normalize_symbol_for_broker(None, "ibkr") is None

        assert sn.build_ccxt_crypto_symbol("") is None
        with monkeypatch.context() as mp:
            mp.setattr(sn, "parse_crypto_pair_symbol", lambda _s: (None, None))
            assert sn.build_ccxt_crypto_symbol("BTC") is None
        assert sn.build_ccxt_crypto_symbol("BTC") == "BTC"
        assert sn.crypto_ccxt_symbol_candidates(None) == []

        # resolve_ccxt_instrument_market multiple settlement contracts (line 277) & no match (line 278)
        multi_markets = {
            "BTC/USDT:USDT": {"symbol": "BTC/USDT:USDT", "contract": True, "swap": False},
            "BTC/USDT:USDC": {"symbol": "BTC/USDT:USDC", "contract": True, "swap": False},
        }
        with pytest.raises(ValueError, match="Multiple settlement contracts"):
            sn.resolve_ccxt_instrument_market(
                multi_markets, SimpleNamespace(symbol="BTC", asset_type="crypto_future"), "USDT"
            )
        with pytest.raises(ValueError, match="No CCXT market"):
            sn.resolve_ccxt_instrument_market({}, SimpleNamespace(symbol="BTC", asset_type="crypto"), "USD")


# =============================================================================
# 14. lumibot/tools/option_price_estimate.py
# =============================================================================


class TestOptionPriceEstimateGaps:
    def test_option_price_estimate_all_gaps(self):
        from lumibot.tools import option_price_estimate as ope

        # _plain_scalars non-numeric (lines 72-73)
        assert ope._plain_scalars("bad") is None
        # _black_scholes_scalar fallback when price is non-finite (line 95)
        assert ope._black_scholes_scalar(105.0, 100.0, 1.0, float("nan"), 1.0, 1.0) == 5.0

        # estimate_option_half_spread & synthetic_option_bid_ask edge inputs (lines 394-403, 424)
        assert ope.estimate_option_half_spread("bad") == 0.005  # type: ignore[arg-type]
        assert ope.estimate_option_half_spread(-1.0) == 0.005
        assert ope.estimate_option_half_spread(2.0, dte_days="bad") >= 0.005  # type: ignore[arg-type]
        assert ope.estimate_option_half_spread(2.0, dte_days=float("inf")) >= 0.005
        assert ope.synthetic_option_bid_ask(0.0) == (0.01, 0.02)
        assert ope.synthetic_option_bid_ask(float("nan")) == (0.01, 0.02)


# =============================================================================
# 15. lumibot/tools/http_retry_after.py
# =============================================================================


class TestHttpRetryAfterGaps:
    def test_http_retry_after_all_gaps(self, monkeypatch):
        from lumibot.tools import http_retry_after as hra

        assert hra._header_value(None, "Retry-After") is None
        assert hra._header_value(object(), "Retry-After") is None
        assert hra._header_value({"rEtRy-AfTeR": "5"}, "Retry-After") == "5"
        assert hra._header_value({"Other": "1"}, "Retry-After") is None

        assert hra.retry_after_seconds({"Retry-After": "   "}) is None
        assert hra.retry_after_seconds({"Retry-After": "not-a-date"}) is None
        monkeypatch.setattr(hra, "parsedate_to_datetime", lambda _t: None)
        assert hra.retry_after_seconds({"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}) is None


# =============================================================================
# 16. lumibot/tools/futures_symbols.py
# =============================================================================


class TestFuturesSymbolsGaps:
    def test_futures_symbols_all_gaps(self):
        from lumibot.tools import futures_symbols as fs

        assert fs.from_ib_expiration_to_code("2025") is None
        assert fs.from_ib_expiration_to_code(123456) is None
        assert fs.from_ib_expiration_to_code("202513") is None
        assert fs.from_ib_expiration_to_code("2025XX") is None
        assert fs.get_contract_priority_key("", ["ESZ25"]) == 999999
        assert fs.get_contract_priority_key("NOT_A_FUTURE", ["ESZ25"]) == 999999
        assert fs.build_ib_contract_variants("ES", "bad") == set()


# =============================================================================
# 17. lumibot/tools/smart_limit_utils.py
# =============================================================================


class TestSmartLimitUtilsGaps:
    def test_smart_limit_utils_all_gaps(self):
        from lumibot.tools import smart_limit_utils as slu

        # usable_extended_quote TypeError branch (lines 31-32)
        q_bad = SimpleNamespace(bid="not_num", ask=2.0, timestamp=dt.datetime.now(dt.timezone.utc))
        assert slu.usable_extended_quote(q_bad) is False

        # infer_tick_size None and non-multiple fallback (lines 37, 42)
        assert slu.infer_tick_size(None, 1.0) is None
        assert slu.infer_tick_size(1.003, 1.007) == 0.01

        # _is_multiple_of_tick ZeroDivisionError / InvalidOperation (lines 48-49)
        assert slu._is_multiple_of_tick(1.0, 0.0) is False
        assert slu._is_multiple_of_tick("bad", 0.01) is False  # type: ignore[arg-type]

        # round_to_tick tick_size=None / <= 0 (line 55)
        assert slu.round_to_tick(1.234, None) == 1.234
        assert slu.round_to_tick(1.234, 0.0) == 1.234


# =============================================================================
# 18. lumibot/tools/ibkr_secdef.py
# =============================================================================


class TestIbkrSecdefGaps:
    def test_select_futures_exchange_malformed_entries(self):
        from lumibot.tools.ibkr_secdef import select_futures_exchange_from_secdef_search_payload

        with pytest.raises(RuntimeError, match="no results"):
            select_futures_exchange_from_secdef_search_payload("ES", [])

        payload = [
            "not-a-dict",
            {"sections": "not-a-list"},
            {
                "currency": "USD",
                "sections": [
                    "not-a-dict",
                    {"secType": "STK", "exchange": "NYSE"},
                    {"secType": "FUT", "exchange": ""},
                    {"secType": "FUT", "exchange": "CME"},
                ],
            },
        ]
        assert select_futures_exchange_from_secdef_search_payload("ES", payload) == "CME"


# =============================================================================
# 19. lumibot/tools/speed_summary.py
# =============================================================================


class TestSpeedSummaryGaps:
    def test_speed_summary_all_gaps(self, monkeypatch):
        from lumibot.tools import speed_summary as ss

        monkeypatch.setenv("LUMIBOT_SPEED_SUMMARY_SECONDS", "not-float")
        assert ss._interval_seconds() == 60.0

        t = [0.0]
        rec = ss.SpeedSummary(clock=lambda: t[0], interval=1.0)
        rec.order_submitted(None, 0.0)
        for i in range(ss._MAX_SAMPLES + 2):
            rec._submitted_at[str(i)] = 0.0
        rec.order_submitted("fresh", 0.0)
        assert list(rec._submitted_at.keys()) == ["fresh"]

        t[0] = 2.0
        bad_logger = SimpleNamespace(info=lambda _m: (_ for _ in ()).throw(RuntimeError("log")))
        assert rec.maybe_emit(bad_logger) is not None


# =============================================================================
# 20. lumibot/tools/backtest_telemetry.py
# =============================================================================


class TestBacktestTelemetryGaps:
    def test_backtest_telemetry_all_gaps(self, tmp_path, monkeypatch):
        from lumibot.tools import backtest_telemetry as bt

        bt.reset()
        with bt.provider_scope("alpaca", "stock"):
            assert bt.current_scope() == ("alpaca", "stock")
        bt.record_cache("unknown_event", layer="l1")

        # _cpu_model branches (244-247)
        p_info = tmp_path / "cpuinfo"
        p_info.write_text("CPU implementer : 0x41\nCPU part : 0xd0c\n", encoding="utf-8")
        monkeypatch.setattr(bt, "_CPUINFO_PATH", str(p_info))
        assert bt._cpu_model() == "Arm Neoverse-N1"

        p_info.write_text("CPU implementer : 0x51\nCPU part : 0x123\n", encoding="utf-8")
        assert "0x51" in (bt._cpu_model() or "")

        p_info.write_text("vendor_id : generic\n", encoding="utf-8")
        bt._cpu_model()  # fallback to platform.processor() or None

        # snapshot() when lumibot.__version__ missing (lines 300-301)
        import lumibot
        monkeypatch.delattr(lumibot, "__version__", raising=False)
        snap = bt.snapshot()
        assert snap["lumibot_version"] is None

        # write() with bare filename (no directory component) (branch 318->320)
        monkeypatch.chdir(tmp_path)
        bt.write("telemetry.json")
        assert (tmp_path / "telemetry.json").exists()
        bt.reset()


# =============================================================================
# 21. lumibot/tools/unpriced_lookups.py, ibkr_volume.py, frame_metadata.py
# =============================================================================


class TestSmallAuxToolsGaps:
    def test_unpriced_lookups_gaps(self):
        from lumibot.tools.unpriced_lookups import UnpricedLookupCache, unpriced_asset_key

        assert isinstance(unpriced_asset_key({"a": 1}), str)
        cache = UnpricedLookupCache(max_entries=2)
        assert cache.day is None
        assert cache.reason("SPY", None) is None
        cache.mark_unpriced("SPY", dt.date(2026, 1, 5), "missing")
        assert cache.day == dt.date(2026, 1, 5)

    def test_ibkr_volume_non_mapping(self):
        from lumibot.tools.ibkr_volume import IbkrVolumeMetadataError, validated_volume_factor

        with pytest.raises(IbkrVolumeMetadataError):
            validated_volume_factor(["not", "a", "mapping"], "stock", "TRADES")  # type: ignore[arg-type]

    def test_frame_metadata_sequence_reduce(self):
        from lumibot.tools.frame_metadata import SharedFrameSequence

        seq = SharedFrameSequence([1, 2, 3])
        copied = copy.copy(seq)
        assert copied == [1, 2, 3] and type(copied) is list
        restored = pickle.loads(pickle.dumps(seq, protocol=1))
        assert restored == [1, 2, 3] and type(restored) is list
