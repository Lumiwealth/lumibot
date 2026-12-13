"""Bundled (underlying, expiry_month, timestep) option-bar Parquet storage.

Why: storing one S3 Parquet + manifest per individual OCC option contract produced millions of tiny
objects and high S3 PUT/GET costs. Packing OCC option contracts for a given
``(root, YYYY-MM, timestep)`` into a single zstd-compressed Parquet file cuts S3 PUT/GET counts
by ~100x to 200x and reduces multi-strike chain loads from dozens of HTTP round-trips to one.

Reads check the bundle first and fall back seamlessly to legacy per-contract ``shared_bar_cache``
files (read-only) before calling the provider. Coverage metadata writes both full sorted unioned
interval lists (``lumibot_coverage_intervals``) and a single contiguous interval per symbol in
``lumibot_coverage`` for backward compatibility with older readers.
"""
from __future__ import annotations

import atexit
import io
import json
import logging
import os
import re
import tempfile
import threading
import time
from collections import OrderedDict
from datetime import date
from pathlib import Path
from threading import RLock
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
import pandas as pd

from lumibot import constants

logger = logging.getLogger(__name__)

BUNDLE_SCHEMA = 1
_OCC_RE = re.compile(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
_BAR_COLUMNS = ("open", "high", "low", "close", "volume")
_INTERVAL_TOUCH_EPSILON = pd.Timedelta(microseconds=1)
_MEMORY_CACHE_MAX = 64
_MEMORY_LOCK = RLock()
_MEMORY_CACHE: "OrderedDict[Path, tuple[tuple[int, int], pd.DataFrame, set[str], dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]]]" = OrderedDict()
_REMOTE_CHECKED: set[Path] = set()
_REMOTE_SYNCED_SIG: dict[Path, tuple[int, int]] = {}

_PATH_LOCKS: dict[str, threading.Lock] = {}
_PATH_LOCKS_GUARD = threading.Lock()

_COALESCE_DELAY_SECONDS = 0.25
_UPLOAD_WORKERS = 4
_UPLOAD_FAILURES_BEFORE_GIVING_UP = 10
_UPLOAD_WORKER_IDLE_SECONDS = 5.0
_UPLOAD_WORKER_POLL_SECONDS = 0.05


def _file_sig(path: Path) -> tuple[int, int] | None:
    try:
        st = path.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


class _bundle_path_lock:
    """Exclusive lock on one bundle file across threads and processes."""

    def __init__(self, path: Path):
        self.path = path
        with _PATH_LOCKS_GUARD:
            self.thread_lock = _PATH_LOCKS.setdefault(str(path), threading.Lock())
        self.handle = None

    def __enter__(self):
        self.thread_lock.acquire()
        try:
            import fcntl

            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.handle = open(str(self.path) + ".lock", "a+")
            fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX)
        except (ImportError, OSError):
            self.handle = None
        return self

    def __exit__(self, *exc):
        try:
            if self.handle is not None:
                import fcntl

                fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
                self.handle.close()
        finally:
            self.thread_lock.release()
        return False


def _get_remote_cache():
    try:
        from lumibot.tools.backtest_cache import get_backtest_cache

        cache = get_backtest_cache()
        if cache is not None and getattr(cache, "enabled", False):
            return cache
    except Exception:
        return None
    return None


def clear_memory_cache() -> None:
    with _MEMORY_LOCK:
        _MEMORY_CACHE.clear()
        _REMOTE_CHECKED.clear()
        _REMOTE_SYNCED_SIG.clear()


def parse_occ_key(symbol: str) -> tuple[str, date, str] | None:
    """Return ``(root, expiry_date, expiry_month_str)`` for an OCC option symbol, or None."""
    if not isinstance(symbol, str):
        return None
    match = _OCC_RE.match(symbol.strip().upper())
    if not match:
        return None
    root, yy, mm, dd, _, _ = match.groups()
    try:
        expiry = date(2000 + int(yy), int(mm), int(dd))
    except ValueError:
        return None
    return root, expiry, f"{expiry:%Y-%m}"


_TS_ALIAS_RE = re.compile(r"^(\d*)\s*([a-z]+)$")
_TS_UNIT_MAP = {
    "m": "minute",
    "min": "minute",
    "mins": "minute",
    "minute": "minute",
    "minutes": "minute",
    "h": "hour",
    "hr": "hour",
    "hrs": "hour",
    "hour": "hour",
    "hours": "hour",
    "d": "day",
    "day": "day",
    "days": "day",
}


def normalize_bundle_timestep(timestep: str) -> str:
    """Canonicalize timestep spelling (e.g. '1m', '1min', 'minute' -> '1minute') to match shared_bar_cache."""
    raw = str(timestep or "").strip().lower()
    m = _TS_ALIAS_RE.match(raw)
    if m:
        qty = int(m.group(1)) if m.group(1) else 1
        unit = _TS_UNIT_MAP.get(m.group(2))
        if unit:
            return f"{qty}{unit}"
    return "".join(ch for ch in raw if ch.isalnum() or ch in "-_")


def bundle_path(
    root: str,
    expiry_month: str,
    timestep: str,
    *,
    cache_root: Path | None = None,
) -> Path:
    base = Path(cache_root) if cache_root is not None else Path(constants.LUMIBOT_CACHE_FOLDER)
    safe_root = "".join(ch for ch in str(root).upper() if ch.isalnum() or ch in "-_")
    safe_ts = normalize_bundle_timestep(timestep)
    return base / "alpaca" / "option_bundles" / f"v{BUNDLE_SCHEMA}" / safe_root / expiry_month / f"{safe_ts}.parquet"


def _empty_bundle_df() -> pd.DataFrame:
    return pd.DataFrame(columns=["symbol", "timestamp", *_BAR_COLUMNS])


def _normalize_contract_frame(symbol: str, frame: pd.DataFrame) -> pd.DataFrame:
    if frame is None or frame.empty:
        return _empty_bundle_df()
    out = frame.copy()
    if "timestamp" not in out.columns:
        out = out.reset_index()
        if "timestamp" not in out.columns and "index" in out.columns:
            out = out.rename(columns={"index": "timestamp"})
    out["timestamp"] = pd.to_datetime(out["timestamp"], utc=True)
    out["symbol"] = str(symbol)
    for col in _BAR_COLUMNS:
        if col not in out.columns:
            out[col] = 0.0
    return out[["symbol", "timestamp", *_BAR_COLUMNS]]


def _to_utc_ts(value) -> pd.Timestamp | None:
    if value is None:
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _union_intervals(
    intervals: Iterable[tuple[pd.Timestamp, pd.Timestamp]],
) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """Sort and coalesce overlapping or touching intervals without bridging disjoint gaps."""
    valid = sorted((s, e) for s, e in intervals if s is not None and e is not None and e >= s)
    if not valid:
        return []
    merged: list[list[pd.Timestamp]] = [[valid[0][0], valid[0][1]]]
    for s, e in valid[1:]:
        if s <= merged[-1][1] + _INTERVAL_TOUCH_EPSILON:
            if e > merged[-1][1]:
                merged[-1][1] = e
        else:
            merged.append([s, e])
    return [(s, e) for s, e in merged]


def _pick_legacy_coverage_interval(
    intervals: Sequence[tuple[pd.Timestamp, pd.Timestamp]],
) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Select one single contiguous interval (widest, tie-broken by most recent) for legacy readers."""
    return max(intervals, key=lambda iv: (iv[1] - iv[0], iv[1]))


def _parse_coverage(raw: bytes | None) -> dict[str, tuple[pd.Timestamp, pd.Timestamp]]:
    """Parse legacy flat ``lumibot_coverage`` metadata ``{sym: [start_iso, end_iso]}``."""
    if not raw:
        return {}
    out: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    try:
        parsed = json.loads(raw.decode("utf-8"))
        if isinstance(parsed, dict):
            for sym, bounds in parsed.items():
                if isinstance(bounds, (list, tuple)) and len(bounds) == 2 and not isinstance(bounds[0], (list, tuple)):
                    s_ts = _to_utc_ts(bounds[0])
                    e_ts = _to_utc_ts(bounds[1])
                    if s_ts is not None and e_ts is not None and e_ts >= s_ts:
                        out[str(sym)] = (s_ts, e_ts)
    except Exception:
        pass
    return out


def _parse_coverage_intervals(
    meta: Mapping[bytes, bytes] | None,
) -> dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]:
    """Parse both ``lumibot_coverage_intervals`` and legacy ``lumibot_coverage`` into unioned interval lists."""
    if not meta:
        return {}
    raw_by_sym: dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]] = {}

    legacy = _parse_coverage(meta.get(b"lumibot_coverage"))
    for sym, bounds in legacy.items():
        raw_by_sym.setdefault(sym, []).append(bounds)

    intervals_raw = meta.get(b"lumibot_coverage_intervals")
    if intervals_raw:
        try:
            parsed = json.loads(intervals_raw.decode("utf-8"))
            if isinstance(parsed, dict):
                for sym, iv_list in parsed.items():
                    if not isinstance(iv_list, (list, tuple)):
                        continue
                    for bounds in iv_list:
                        if isinstance(bounds, (list, tuple)) and len(bounds) == 2:
                            s_ts = _to_utc_ts(bounds[0])
                            e_ts = _to_utc_ts(bounds[1])
                            if s_ts is not None and e_ts is not None and e_ts >= s_ts:
                                raw_by_sym.setdefault(str(sym), []).append((s_ts, e_ts))
        except Exception:
            pass

    out: dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]] = {}
    for sym, ivs in raw_by_sym.items():
        unioned = _union_intervals(ivs)
        if unioned:
            out[sym] = unioned
    return out


def _decode_bundle_table(
    table,
) -> tuple[pd.DataFrame, set[str], dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]]:
    meta = table.schema.metadata or {}
    empty_raw = meta.get(b"lumibot_confirmed_empty")
    empty_syms: set[str] = set()
    if empty_raw:
        try:
            parsed = json.loads(empty_raw.decode("utf-8"))
            if isinstance(parsed, list):
                empty_syms = {str(s) for s in parsed}
        except Exception:
            pass
    coverage = _parse_coverage_intervals(meta)
    df = table.to_pandas()
    if df.empty:
        df = _empty_bundle_df()
    else:
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        df["symbol"] = df["symbol"].astype(str)
        for col in _BAR_COLUMNS:
            if col not in df.columns:
                df[col] = 0.0
        df = df[["symbol", "timestamp", *_BAR_COLUMNS]]
    return df, empty_syms, coverage


def _read_parquet_file_raw(
    path: Path,
) -> tuple[pd.DataFrame, set[str], dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]]:
    if not path.is_file():
        return _empty_bundle_df(), set(), {}
    import pyarrow.parquet as pq

    table = pq.read_table(path)
    return _decode_bundle_table(table)


def _decode_bundle_bytes(
    body: bytes | None,
) -> tuple[pd.DataFrame, set[str], dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]] | None:
    if not body:
        return None
    try:
        import pyarrow.parquet as pq

        table = pq.ParquetFile(io.BytesIO(body)).read()
        return _decode_bundle_table(table)
    except Exception:
        return None


def _bundle_state_equal(
    df_a: pd.DataFrame,
    empty_a: set[str],
    cov_a: Mapping[str, list[tuple[pd.Timestamp, pd.Timestamp]]],
    df_b: pd.DataFrame,
    empty_b: set[str],
    cov_b: Mapping[str, list[tuple[pd.Timestamp, pd.Timestamp]]],
) -> bool:
    if empty_a != empty_b:
        return False
    if len(cov_a) != len(cov_b):
        return False
    for sym, ivs_a in cov_a.items():
        if cov_b.get(sym) != ivs_a:
            return False
    if len(df_a) != len(df_b):
        return False
    if df_a.empty and df_b.empty:
        return True
    if not np.array_equal(df_a["symbol"].to_numpy(dtype=str), df_b["symbol"].to_numpy(dtype=str)):
        return False
    ts_a = pd.to_datetime(df_a["timestamp"], utc=True).to_numpy()
    ts_b = pd.to_datetime(df_b["timestamp"], utc=True).to_numpy()
    if not np.array_equal(ts_a, ts_b):
        return False
    vals_a = df_a[list(_BAR_COLUMNS)].to_numpy(dtype=float)
    vals_b = df_b[list(_BAR_COLUMNS)].to_numpy(dtype=float)
    return bool(np.array_equal(vals_a, vals_b, equal_nan=True))


def _merge_bundle_states(
    base_df: pd.DataFrame,
    base_empty: Iterable[str],
    base_cov: Mapping[str, Sequence[tuple[pd.Timestamp, pd.Timestamp]]],
    new_df: pd.DataFrame,
    new_empty: Iterable[str],
    new_cov: Mapping[str, Sequence[tuple[pd.Timestamp, pd.Timestamp]]],
) -> tuple[pd.DataFrame, set[str], dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]]:
    """Merge ``new_*`` on top of ``base_*`` (newest rows win on duplicate symbol+timestamp)."""
    pieces = []
    if base_df is not None and not base_df.empty:
        pieces.append(base_df)
    if new_df is not None and not new_df.empty:
        pieces.append(new_df)
    if pieces:
        combined = pd.concat(pieces, ignore_index=True)
        combined = combined.drop_duplicates(subset=["symbol", "timestamp"], keep="last")
        combined = combined.sort_values(["symbol", "timestamp"]).reset_index(drop=True)
        all_non_empty_syms = set(combined["symbol"].astype(str).unique())
    else:
        combined = _empty_bundle_df()
        all_non_empty_syms = set()

    merged_empty = (set(base_empty) | set(new_empty)) - all_non_empty_syms

    merged_cov: dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]] = {}
    for sym in set(base_cov.keys()) | set(new_cov.keys()):
        combined_ivs = list(base_cov.get(sym, ())) + list(new_cov.get(sym, ()))
        unioned = _union_intervals(combined_ivs)
        if unioned:
            merged_cov[str(sym)] = unioned
    return combined, merged_empty, merged_cov


def _write_bundle_atomic(
    dest: Path,
    combined: pd.DataFrame,
    merged_empty: set[str],
    merged_cov: Mapping[str, list[tuple[pd.Timestamp, pd.Timestamp]]],
) -> tuple[int, int]:
    """Write ``dest`` atomically with ``nthreads=1`` (shutdown safe) and update RAM cache."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    dest.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(combined, preserve_index=False, nthreads=1)
    metadata = dict(table.schema.metadata or {})
    metadata[b"lumibot_bundle_schema"] = str(BUNDLE_SCHEMA).encode("utf-8")
    metadata[b"lumibot_confirmed_empty"] = json.dumps(sorted(merged_empty)).encode("utf-8")
    if merged_cov:
        legacy_payload = {
            sym: [
                _pick_legacy_coverage_interval(intervals)[0].isoformat(),
                _pick_legacy_coverage_interval(intervals)[1].isoformat(),
            ]
            for sym, intervals in sorted(merged_cov.items())
            if intervals
        }
        intervals_payload = {
            sym: [[s.isoformat(), e.isoformat()] for s, e in intervals]
            for sym, intervals in sorted(merged_cov.items())
            if intervals
        }
        if legacy_payload:
            metadata[b"lumibot_coverage"] = json.dumps(legacy_payload).encode("utf-8")
        if intervals_payload:
            metadata[b"lumibot_coverage_intervals"] = json.dumps(intervals_payload).encode("utf-8")
    table = table.replace_schema_metadata(metadata)

    tmp_dest = dest.with_suffix(f".parquet.tmp.{os.getpid()}.{threading.get_ident()}")
    try:
        pq.write_table(table, tmp_dest, compression="zstd")
        os.replace(tmp_dest, dest)
    finally:
        if tmp_dest.exists():
            try:
                tmp_dest.unlink()
            except OSError:
                pass

    sig = _file_sig(dest) or (0, 0)
    with _MEMORY_LOCK:
        _MEMORY_CACHE[dest] = (sig, combined, set(merged_empty), {k: list(v) for k, v in merged_cov.items()})
        _MEMORY_CACHE.move_to_end(dest)
        while len(_MEMORY_CACHE) > _MEMORY_CACHE_MAX:
            _MEMORY_CACHE.popitem(last=False)
        _REMOTE_CHECKED.discard(dest)
    return sig


def _fetch_remote_bundle_bytes(remote, dest: Path) -> bytes | None:
    if remote is None or not getattr(remote, "enabled", False):
        return None
    if not (
        hasattr(remote, "_get_client")
        and hasattr(remote, "remote_key_for")
        and getattr(remote, "_settings", None) is not None
    ):
        return None
    key = remote.remote_key_for(dest)
    if key is None:
        return None
    bucket = remote._settings.bucket
    client = remote._get_client()
    try:
        if hasattr(client, "get_object"):
            resp = client.get_object(Bucket=bucket, Key=key)
            body = resp["Body"].read()
            try:
                resp["Body"].close()
            except Exception:
                pass
            return body
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / dest.name
            client.download_file(bucket, key, str(target))
            return target.read_bytes()
    except Exception as exc:
        is_not_found = getattr(remote, "_is_not_found_error", None)
        if (
            (callable(is_not_found) and is_not_found(exc))
            or isinstance(exc, FileNotFoundError)
            or "AccessDenied" in str(exc)
            or "403" in str(exc)
        ):
            return None
        raise


def _upload_bundle_to_remote(dest: Path, remote) -> None:
    """Merge local ``dest`` with the latest remote bundle and upload only if changed."""
    if remote is None or not getattr(remote, "enabled", False):
        return
    mode = getattr(remote, "mode", None)
    if mode is not None and not str(getattr(mode, "value", mode)).endswith("readwrite"):
        return
    allow_put = getattr(remote, "allow_remote_put", None)
    if callable(allow_put) and not allow_put(dest):
        return

    # Fetch remote bytes outside the local file lock so network I/O does not stall local reads/writes.
    remote_bytes = _fetch_remote_bundle_bytes(remote, dest)
    remote_state = _decode_bundle_bytes(remote_bytes) if remote_bytes is not None else None

    with _bundle_path_lock(dest):
        if not dest.is_file():
            return
        local_df, local_empty, local_cov = _read_parquet_file_raw(dest)
        local_sig = _file_sig(dest)
        if remote_state is not None:
            rem_df, rem_empty, rem_cov = remote_state
            merged_df, merged_empty, merged_cov = _merge_bundle_states(
                rem_df, rem_empty, rem_cov, local_df, local_empty, local_cov
            )
            if _bundle_state_equal(merged_df, merged_empty, merged_cov, rem_df, rem_empty, rem_cov):
                # Remote already contains all local data (and possibly more strikes).
                if not _bundle_state_equal(merged_df, merged_empty, merged_cov, local_df, local_empty, local_cov):
                    local_sig = _write_bundle_atomic(dest, merged_df, merged_empty, merged_cov)
                if local_sig is not None:
                    with _MEMORY_LOCK:
                        _REMOTE_SYNCED_SIG[dest] = local_sig
                return
            if not _bundle_state_equal(merged_df, merged_empty, merged_cov, local_df, local_empty, local_cov):
                local_sig = _write_bundle_atomic(dest, merged_df, merged_empty, merged_cov)
        upload_sig = local_sig

    remote.on_local_update(dest)
    if upload_sig is not None:
        with _MEMORY_LOCK:
            if _file_sig(dest) == upload_sig:
                _REMOTE_SYNCED_SIG[dest] = upload_sig


class _BundleUploader:
    """Coalescing background uploader: rapid writes to one bundle Path merge into 1 S3 PUT."""

    def __init__(self, *, workers: int = _UPLOAD_WORKERS):
        self._workers = max(1, workers)
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._dirty: dict[Path, tuple[float, Any]] = {}
        self._in_flight: set[Path] = set()
        self._threads: list[threading.Thread | None] = [None] * self._workers
        self._flush_waiters = 0
        self.errors: list[str] = []
        self._failures_in_a_row = 0
        self._remote_given_up = False

    def schedule(self, dest: Path, remote: Any) -> None:
        ready_at = time.monotonic() + _COALESCE_DELAY_SECONDS
        with self._lock:
            if self._remote_given_up:
                return
            self._dirty[dest] = (ready_at, remote)
            self._ensure_worker_locked()
            self._cond.notify_all()

    def _ensure_worker_locked(self) -> None:
        alive = sum(1 for t in self._threads if t is not None and t.is_alive())
        wanted = min(self._workers, max(1, len(self._dirty) + len(self._in_flight)))
        if alive >= wanted:
            return
        for idx, t in enumerate(self._threads):
            if t is None or not t.is_alive():
                thread = threading.Thread(
                    target=self._run,
                    args=(idx,),
                    name=f"lumibot-option-bundle-upload-{idx}",
                    daemon=False,
                )
                self._threads[idx] = thread
                thread.start()
                alive += 1
                if alive >= wanted:
                    break

    def _run(self, slot: int) -> None:
        idle_since = time.monotonic()
        while True:
            dest: Path | None = None
            remote: Any = None
            with self._lock:
                if self._remote_given_up:
                    self._dirty.clear()
                    self._threads[slot] = None
                    self._cond.notify_all()
                    return
                now = time.monotonic()
                immediate = self._flush_waiters > 0 or not threading.main_thread().is_alive()
                next_ready: float | None = None
                for path, (ready_at, rem) in list(self._dirty.items()):
                    if path in self._in_flight:
                        continue
                    if immediate or ready_at <= now:
                        dest = path
                        remote = rem
                        del self._dirty[path]
                        self._in_flight.add(path)
                        break
                    if next_ready is None or ready_at < next_ready:
                        next_ready = ready_at
                if dest is None:
                    if not self._dirty and not self._in_flight:
                        finishing = not threading.main_thread().is_alive()
                        if finishing or (time.monotonic() - idle_since >= _UPLOAD_WORKER_IDLE_SECONDS):
                            self._threads[slot] = None
                            return
                        wait_s = _UPLOAD_WORKER_POLL_SECONDS
                    elif next_ready is not None:
                        wait_s = min(_UPLOAD_WORKER_POLL_SECONDS, max(0.005, next_ready - now))
                    else:
                        wait_s = _UPLOAD_WORKER_POLL_SECONDS
                    self._cond.wait(timeout=wait_s)
                    continue

            try:
                _upload_bundle_to_remote(dest, remote)
                with self._lock:
                    self._failures_in_a_row = 0
            except Exception as exc:
                with self._lock:
                    self.errors.append(type(exc).__name__)
                    self._failures_in_a_row += 1
                    failures = self._failures_in_a_row
                    give_up = failures >= _UPLOAD_FAILURES_BEFORE_GIVING_UP
                    if give_up:
                        self._remote_given_up = True
                        self._dirty.clear()
                logger.debug("Option bar bundle background upload skipped (%s: %s)", type(exc).__name__, exc)
            finally:
                with self._lock:
                    self._in_flight.discard(dest)
                    self._cond.notify_all()
                idle_since = time.monotonic()

    def pending(self) -> int:
        with self._lock:
            return len(set(self._dirty.keys()) | self._in_flight)

    def flush(self, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._lock:
            self._flush_waiters += 1
            if self._dirty:
                self._ensure_worker_locked()
            self._cond.notify_all()
            try:
                while self._dirty or self._in_flight:
                    remaining = None if deadline is None else deadline - time.monotonic()
                    if remaining is not None and remaining <= 0:
                        return False
                    self._cond.wait(timeout=remaining)
                return True
            finally:
                self._flush_waiters -= 1


_BUNDLE_UPLOADER = _BundleUploader()


def flush_option_bundle_writes(timeout: float | None = 60.0) -> dict:
    """Wait for deferred background option-bundle uploads."""
    started = time.perf_counter()
    flushed = _BUNDLE_UPLOADER.flush(timeout)
    return {
        "flushed": flushed,
        "pending": _BUNDLE_UPLOADER.pending(),
        "ms": round((time.perf_counter() - started) * 1000, 3),
        "errors": list(_BUNDLE_UPLOADER.errors),
    }


def pending_option_bundle_writes() -> int:
    return _BUNDLE_UPLOADER.pending()


def _flush_at_exit() -> None:
    try:
        _BUNDLE_UPLOADER.flush(120)
    except Exception:
        pass


atexit.register(_flush_at_exit)


def _read_bundle_raw(
    path: Path,
    *,
    use_remote_cache: bool = False,
) -> tuple[pd.DataFrame, set[str], dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]]:
    need_remote = False
    with _MEMORY_LOCK:
        sig = _file_sig(path)
        if sig is not None:
            hit = _MEMORY_CACHE.get(path)
            if hit is not None and hit[0] == sig:
                _MEMORY_CACHE.move_to_end(path)
                return hit[1], hit[2], hit[3]
        elif use_remote_cache and path not in _REMOTE_CHECKED:
            _REMOTE_CHECKED.add(path)
            need_remote = True

    if need_remote:
        remote = _get_remote_cache()
        if remote is not None:
            try:
                remote.ensure_local_file(path)
                downloaded_sig = _file_sig(path)
                if downloaded_sig is not None:
                    with _MEMORY_LOCK:
                        _REMOTE_SYNCED_SIG[path] = downloaded_sig
            except Exception as exc:
                logger.debug("Option bar bundle remote read skipped (%s)", type(exc).__name__)

    if not path.is_file():
        return _empty_bundle_df(), set(), {}

    df, empty_syms, coverage = _read_parquet_file_raw(path)
    sig = _file_sig(path) or (0, 0)
    with _MEMORY_LOCK:
        _MEMORY_CACHE[path] = (sig, df, empty_syms, coverage)
        _MEMORY_CACHE.move_to_end(path)
        while len(_MEMORY_CACHE) > _MEMORY_CACHE_MAX:
            _MEMORY_CACHE.popitem(last=False)
    return df, empty_syms, coverage


def write_bundle(
    *,
    root: str,
    expiry_month: str,
    timestep: str,
    frames: Mapping[str, pd.DataFrame],
    confirmed_empty: Iterable[str] = (),
    coverage_start=None,
    coverage_end=None,
    symbol_coverage: Mapping[str, tuple[Any, Any]] | None = None,
    cache_root: Path | None = None,
    publish_remote: bool = False,
    defer_remote: bool = False,
) -> Path:
    """Merge and atomically write one bundled Parquet file for ``(root, expiry_month, timestep)``.

    When ``publish_remote=True`` and ``defer_remote=True``, local disk + in-memory cache are
    updated immediately and remote merge + upload is coalesced onto the background uploader.
    Unchanged merges skip both disk rewrites and remote uploads.
    """
    dest = bundle_path(root, expiry_month, timestep, cache_root=cache_root)
    dest.parent.mkdir(parents=True, exist_ok=True)
    remote = _get_remote_cache() if publish_remote else None

    # Hydrate an existing remote bundle before a synchronous write when local file is absent.
    if publish_remote and not defer_remote and not dest.is_file() and remote is not None:
        try:
            remote.ensure_local_file(dest)
            downloaded_sig = _file_sig(dest)
            if downloaded_sig is not None:
                with _MEMORY_LOCK:
                    _REMOTE_SYNCED_SIG[dest] = downloaded_sig
        except Exception as exc:
            logger.debug("Option bar bundle remote hydrate skipped (%s)", type(exc).__name__)

    new_pieces = []
    non_empty_syms: set[str] = set()
    for sym, frame in frames.items():
        norm = _normalize_contract_frame(sym, frame)
        if not norm.empty:
            new_pieces.append(norm)
            non_empty_syms.add(str(sym))
    new_df = pd.concat(new_pieces, ignore_index=True) if new_pieces else _empty_bundle_df()
    new_empty = {str(s) for s in confirmed_empty}

    cov_s = _to_utc_ts(coverage_start)
    cov_e = _to_utc_ts(coverage_end)
    new_cov: dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]] = {}
    cov_eligible_syms = non_empty_syms | new_empty
    if symbol_coverage is not None:
        for sym, bounds in symbol_coverage.items():
            sym_s = str(sym)
            if sym_s not in cov_eligible_syms:
                continue
            if isinstance(bounds, (list, tuple)) and len(bounds) == 2:
                s_ts = _to_utc_ts(bounds[0])
                e_ts = _to_utc_ts(bounds[1])
                if s_ts is not None and e_ts is not None and e_ts >= s_ts:
                    new_cov[sym_s] = [(s_ts, e_ts)]
    if cov_s is not None and cov_e is not None and cov_e >= cov_s:
        for sym_s in cov_eligible_syms:
            if sym_s not in new_cov:
                new_cov[sym_s] = [(cov_s, cov_e)]

    need_remote_upload = False
    with _bundle_path_lock(dest):
        existing_sig = _file_sig(dest)
        existing_existed = existing_sig is not None
        if existing_existed:
            existing_df, existing_empty, existing_cov = _read_parquet_file_raw(dest)
        else:
            existing_df, existing_empty, existing_cov = _empty_bundle_df(), set(), {}

        combined, merged_empty, merged_cov = _merge_bundle_states(
            existing_df, existing_empty, existing_cov, new_df, new_empty, new_cov
        )
        unchanged_local = existing_existed and _bundle_state_equal(
            combined, merged_empty, merged_cov, existing_df, existing_empty, existing_cov
        )
        if unchanged_local:
            if publish_remote and remote is not None:
                with _MEMORY_LOCK:
                    already_synced = _REMOTE_SYNCED_SIG.get(dest) == existing_sig
                need_remote_upload = not already_synced
        else:
            _write_bundle_atomic(dest, combined, merged_empty, merged_cov)
            need_remote_upload = bool(publish_remote and remote is not None)

    if need_remote_upload and remote is not None:
        if defer_remote:
            _BUNDLE_UPLOADER.schedule(dest, remote)
        else:
            try:
                _upload_bundle_to_remote(dest, remote)
            except Exception as exc:
                logger.debug("Option bar bundle remote upload skipped (%s)", type(exc).__name__)
    return dest


def _symbol_window_covered(
    sym: str,
    coverage: Mapping[str, Sequence[tuple[pd.Timestamp, pd.Timestamp]] | tuple[pd.Timestamp, pd.Timestamp]],
    req_start: pd.Timestamp | None,
    req_end: pd.Timestamp | None,
) -> bool:
    if req_start is None or req_end is None:
        return True
    raw_bounds = coverage.get(sym)
    if not raw_bounds:
        return False
    if (
        isinstance(raw_bounds, tuple)
        and len(raw_bounds) == 2
        and isinstance(raw_bounds[0], pd.Timestamp)
    ):
        intervals: Sequence[tuple[pd.Timestamp, pd.Timestamp]] = (raw_bounds,)
    else:
        intervals = raw_bounds  # type: ignore[assignment]

    parsed = parse_occ_key(sym)
    expiry_cutoff = pd.Timestamp(parsed[1], tz="UTC") + pd.Timedelta(days=1) if parsed is not None else None
    for cov_start, cov_end in intervals:
        if cov_start > req_start:
            continue
        if cov_end >= req_end:
            return True
        if expiry_cutoff is not None and cov_end >= expiry_cutoff:
            return True
    return False


def read_bundle_symbols(
    *,
    root: str,
    expiry_month: str,
    timestep: str,
    symbols: Iterable[str],
    start=None,
    end=None,
    cache_root: Path | None = None,
    use_remote_cache: bool = False,
) -> tuple[dict[str, pd.DataFrame], set[str]]:
    """Return ``(loaded_frames_by_symbol, confirmed_empty_symbols)`` from a local or remote bundle."""
    wanted = {str(s) for s in symbols}
    if not wanted:
        return {}, set()
    req_start = _to_utc_ts(start)
    req_end = _to_utc_ts(end)
    path = bundle_path(root, expiry_month, timestep, cache_root=cache_root)
    df, empty_syms, coverage = _read_bundle_raw(path, use_remote_cache=use_remote_cache)
    eligible = {
        sym for sym in wanted if _symbol_window_covered(sym, coverage, req_start, req_end)
    }
    if not eligible:
        return {}, set()
    matched_empty = eligible & empty_syms
    if df.empty:
        return {}, matched_empty

    sub = df[df["symbol"].isin(eligible)]
    if sub.empty:
        return {}, matched_empty

    loaded: dict[str, pd.DataFrame] = {}
    for sym, grp in sub.groupby("symbol", sort=False):
        frame = grp.drop(columns=["symbol"]).set_index("timestamp").sort_index()
        frame.index = pd.DatetimeIndex(frame.index, freq=None, name="timestamp")
        if req_start is not None:
            frame = frame[frame.index >= req_start]
        if req_end is not None:
            frame = frame[frame.index <= req_end]
        loaded[str(sym)] = frame
    return loaded, matched_empty
