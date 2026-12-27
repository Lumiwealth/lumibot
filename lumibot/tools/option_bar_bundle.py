"""Bundled (underlying, expiry_month, timestep) option-bar Parquet storage.

Why: storing one S3 Parquet + manifest per individual OCC option contract produced ~3.55M tiny
(~16 KB) objects and ~$38/mo in S3 PUT/GET fees. Packing expired contracts for a given
``(root, YYYY-MM, timestep)`` into a single zstd-compressed Parquet file cuts S3 PUT/GET counts
by ~100x to 200x and reduces multi-strike chain loads from dozens of HTTP round-trips to one.

Reads check the bundle first and fall back seamlessly to per-contract ``shared_bar_cache`` files.
"""
from __future__ import annotations

import atexit
import json
import logging
import os
import queue
import re
import threading
import time
from collections import OrderedDict
from datetime import date
from pathlib import Path
from threading import RLock
from typing import Callable, Iterable, Mapping

import pandas as pd

from lumibot import constants

logger = logging.getLogger(__name__)

BUNDLE_SCHEMA = 1
_OCC_RE = re.compile(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
_BAR_COLUMNS = ("open", "high", "low", "close", "volume")
DEFAULT_MEMORY_MB = 64.0
DEFAULT_PENDING_WRITE_MB = 32.0
_MEMORY_CACHE_MAX = 32
_MEMORY_LOCK = RLock()
_MEMORY_CACHE: "OrderedDict[Path, tuple[tuple[int, int, int] | float | None, pd.DataFrame, set[str], dict[str, tuple[pd.Timestamp, pd.Timestamp]], int]]" = OrderedDict()
_MEMORY_BYTES = 0
_REMOTE_CHECKED: set[Path] = set()
_PATH_GENERATION: dict[Path, int] = {}
_WRITE_LOCKS_GUARD = threading.Lock()
_WRITE_LOCKS: dict[Path, RLock] = {}


def memory_budget_bytes() -> int:
    """Byte cap for option-bar bundles kept in process memory (``LUMIBOT_OPTION_BUNDLE_MEMORY_MB``)."""
    raw = os.environ.get("LUMIBOT_OPTION_BUNDLE_MEMORY_MB")
    try:
        megabytes = float(raw) if raw else DEFAULT_MEMORY_MB
    except ValueError:
        megabytes = DEFAULT_MEMORY_MB
    return int(max(0.0, megabytes) * 1024 * 1024)


def pending_write_budget_bytes() -> int:
    """Byte cap for queued async bundle snapshots (``LUMIBOT_OPTION_BUNDLE_PENDING_MB``)."""
    raw = os.environ.get("LUMIBOT_OPTION_BUNDLE_PENDING_MB")
    try:
        megabytes = float(raw) if raw is not None and raw != "" else DEFAULT_PENDING_WRITE_MB
    except ValueError:
        megabytes = DEFAULT_PENDING_WRITE_MB
    return int(max(0.0, megabytes) * 1024 * 1024)


def _path_write_lock(path: Path) -> RLock:
    resolved = path.resolve() if path.is_absolute() else path
    with _WRITE_LOCKS_GUARD:
        lock = _WRITE_LOCKS.get(resolved)
        if lock is None:
            if len(_WRITE_LOCKS) > 4096:
                _WRITE_LOCKS.clear()
            lock = RLock()
            _WRITE_LOCKS[resolved] = lock
        return lock


def _file_signature(path: Path) -> tuple[int, int, int] | None:
    try:
        st = path.stat()
    except OSError:
        return None
    return (int(st.st_mtime_ns), int(st.st_ino), int(st.st_size))


def _estimate_frames_bytes(frames: Mapping[str, pd.DataFrame], empty_count: int = 0) -> int:
    total = 1024 + 96 * empty_count
    for frame in frames.values():
        if frame is None or getattr(frame, "empty", True):
            continue
        try:
            total += int(frame.memory_usage(index=True, deep=False).sum())
        except Exception:
            total += 1024
    return total


def _estimate_bundle_bytes(
    df: pd.DataFrame,
    empty_syms: set[str],
    coverage: Mapping[str, tuple[pd.Timestamp, pd.Timestamp]],
) -> int:
    try:
        rows = int(df.memory_usage(index=True, deep=False).sum())
    except Exception:
        rows = 0
    return rows + 4096 + 96 * (len(empty_syms) + len(coverage))


def _entry_bytes(entry: tuple) -> int:
    return int(entry[4]) if len(entry) > 4 else 0


def _trim_memory_cache_locked(budget: int) -> None:
    global _MEMORY_BYTES
    while _MEMORY_CACHE and (len(_MEMORY_CACHE) > _MEMORY_CACHE_MAX or _MEMORY_BYTES > budget):
        _, evicted = _MEMORY_CACHE.popitem(last=False)
        _MEMORY_BYTES = max(0, _MEMORY_BYTES - _entry_bytes(evicted))


def _remember_bundle(
    path: Path,
    file_sig: tuple[int, int, int] | float | None,
    df: pd.DataFrame,
    empty_syms: set[str],
    coverage: dict[str, tuple[pd.Timestamp, pd.Timestamp]],
) -> None:
    global _MEMORY_BYTES
    size = _estimate_bundle_bytes(df, empty_syms, coverage)
    budget = memory_budget_bytes()
    with _MEMORY_LOCK:
        prev = _MEMORY_CACHE.pop(path, None)
        if prev is not None:
            _MEMORY_BYTES = max(0, _MEMORY_BYTES - _entry_bytes(prev))
        if budget > 0 and size <= budget:
            _MEMORY_CACHE[path] = (file_sig, df, empty_syms, coverage, size)
            _MEMORY_CACHE.move_to_end(path)
            _MEMORY_BYTES += size
        _trim_memory_cache_locked(budget)


class _BundleUploader:
    """Background worker pool that serializes async bundle disk writes + S3 uploads per path."""

    def __init__(self, workers: int = 2):
        self._workers = max(1, workers)
        self._queues = [queue.Queue() for _ in range(self._workers)]
        self._threads: list[threading.Thread | None] = [None] * self._workers
        self._pending: dict[str, int] = {}
        self._pending_bytes: int = 0
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)

    @property
    def pending_bytes(self) -> int:
        with self._lock:
            return self._pending_bytes

    def _slot(self, key: str) -> int:
        return hash(key) % self._workers

    def _flush_key(self, key: str, timeout: float | None = 60.0) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._lock:
            while self._pending.get(key, 0) > 0:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return False
                self._idle.wait(remaining)
        return True

    def _enqueue_locked(self, slot: int, key: str, job: Callable[[], None], size: int) -> None:
        self._pending[key] = self._pending.get(key, 0) + 1
        self._pending_bytes += size
        thread = self._threads[slot]
        if thread is None or not thread.is_alive():
            thread = threading.Thread(
                target=self._run, args=(slot,), name=f"lumibot-option-bundle-upload-{slot}", daemon=True
            )
            self._threads[slot] = thread
            thread.start()
        self._queues[slot].put((key, job, size))

    def submit(self, key: str, job: Callable[[], None], nbytes: int = 0) -> None:
        size = max(0, int(nbytes))
        budget = pending_write_budget_bytes()
        slot = self._slot(key)
        on_worker = threading.current_thread() in self._threads
        if not on_worker and (budget <= 0 or size > budget):
            # Single snapshot exceeds pending budget (or budget is 0): drain prior writes for
            # this path first. Only execute synchronously once all older writes for `key` have
            # finished; if the drain times out, queue behind them to preserve strict write order.
            if self._flush_key(key, timeout=60.0):
                job()
                return
            with self._lock:
                self._enqueue_locked(slot, key, job, size)
            return
        with self._lock:
            while not on_worker and self._pending_bytes > 0 and (self._pending_bytes + size) > budget:
                self._idle.wait(timeout=0.5)
                budget = pending_write_budget_bytes()
                if budget <= 0 or size > budget:
                    break
            if not on_worker and (budget <= 0 or size > budget):
                run_sync = True
            else:
                run_sync = False
                self._enqueue_locked(slot, key, job, size)
        if run_sync:
            if self._flush_key(key, timeout=60.0):
                job()
            else:
                with self._lock:
                    self._enqueue_locked(slot, key, job, size)

    def _run(self, slot: int) -> None:
        jobs = self._queues[slot]
        idle_since = time.monotonic()
        while True:
            try:
                key, job, size = jobs.get(timeout=0.05)
            except queue.Empty:
                if not threading.main_thread().is_alive() or time.monotonic() - idle_since >= 5.0:
                    with self._lock:
                        if jobs.empty():
                            self._threads[slot] = None
                            return
                continue
            try:
                job()
            except Exception as exc:
                logger.debug("Async option bar bundle write skipped (%s: %s)", type(exc).__name__, exc)
            finally:
                with self._lock:
                    self._pending[key] -= 1
                    if self._pending[key] <= 0:
                        del self._pending[key]
                    self._pending_bytes = max(0, self._pending_bytes - size)
                    self._idle.notify_all()
                idle_since = time.monotonic()

    def flush(self, timeout: float | None = 60.0) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._lock:
            while self._pending:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return False
                self._idle.wait(remaining)
        return True


_BUNDLE_UPLOADER = _BundleUploader()


def flush_option_bundle_writes(timeout: float | None = 60.0) -> bool:
    """Wait for background option-bar bundle writes/uploads to finish."""
    return _BUNDLE_UPLOADER.flush(timeout)


atexit.register(lambda: _BUNDLE_UPLOADER.flush(60.0))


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
    global _MEMORY_BYTES
    with _MEMORY_LOCK:
        _MEMORY_CACHE.clear()
        _MEMORY_BYTES = 0
        _REMOTE_CHECKED.clear()
        _PATH_GENERATION.clear()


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


def _normalize_contract_frame(symbol: str, frame: pd.DataFrame) -> pd.DataFrame:
    if frame is None or frame.empty:
        return pd.DataFrame(columns=["symbol", "timestamp", *_BAR_COLUMNS])
    out = frame.copy()
    if "timestamp" not in out.columns:
        out = out.reset_index()
        if "timestamp" not in out.columns and "index" in out.columns:
            out = out.rename(columns={"index": "timestamp"})
    out["timestamp"] = pd.to_datetime(out["timestamp"], utc=True)
    out["symbol"] = symbol
    keep = ["symbol", "timestamp", *[c for c in _BAR_COLUMNS if c in out.columns]]
    for col in _BAR_COLUMNS:
        if col not in out.columns:
            out[col] = 0.0
            keep.append(col)
    return out[["symbol", "timestamp", *_BAR_COLUMNS]]


def _to_utc_ts(value) -> pd.Timestamp | None:
    if value is None:
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _parse_coverage(raw: bytes | None) -> dict[str, tuple[pd.Timestamp, pd.Timestamp]]:
    if not raw:
        return {}
    out: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    try:
        parsed = json.loads(raw.decode("utf-8"))
        if isinstance(parsed, dict):
            for sym, bounds in parsed.items():
                if isinstance(bounds, (list, tuple)) and len(bounds) == 2:
                    s_ts = _to_utc_ts(bounds[0])
                    e_ts = _to_utc_ts(bounds[1])
                    if s_ts is not None and e_ts is not None:
                        out[str(sym)] = (s_ts, e_ts)
    except Exception:
        pass
    return out


def _read_bundle_raw(
    path: Path,
    *,
    use_remote_cache: bool = False,
) -> tuple[pd.DataFrame, set[str], dict[str, tuple[pd.Timestamp, pd.Timestamp]]]:
    import pyarrow.parquet as pq

    last_decoded: tuple[pd.DataFrame, set[str], dict[str, tuple[pd.Timestamp, pd.Timestamp]]] | None = None
    for _attempt in range(3):
        with _MEMORY_LOCK:
            hit = _MEMORY_CACHE.get(path)
            if hit is not None:
                if hit[0] is None:
                    _MEMORY_CACHE.move_to_end(path)
                    return hit[1], hit[2], hit[3]
                sig = _file_signature(path)
                if sig is not None and sig == hit[0]:
                    _MEMORY_CACHE.move_to_end(path)
                    return hit[1], hit[2], hit[3]
            sig_before = _file_signature(path)
            if sig_before is None and use_remote_cache and path not in _REMOTE_CHECKED:
                _REMOTE_CHECKED.add(path)
                remote = _get_remote_cache()
                if remote is not None:
                    try:
                        remote.ensure_local_file(path)
                    except Exception as exc:
                        logger.debug("Option bar bundle remote read skipped (%s)", type(exc).__name__)
                sig_before = _file_signature(path)
            gen_before = _PATH_GENERATION.get(path, 0)

        if sig_before is None:
            if last_decoded is not None:
                return last_decoded
            return pd.DataFrame(columns=["symbol", "timestamp", *_BAR_COLUMNS]), set(), {}

        table = pq.read_table(path)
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
        coverage = _parse_coverage(meta.get(b"lumibot_coverage"))
        df = table.to_pandas()
        if not df.empty:
            df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        last_decoded = (df, empty_syms, coverage)

        with _MEMORY_LOCK:
            gen_after = _PATH_GENERATION.get(path, 0)
            sig_after = _file_signature(path)
            if gen_after == gen_before and sig_after == sig_before:
                _remember_bundle(path, sig_before, df, empty_syms, coverage)
                return df, empty_syms, coverage
            if gen_after == gen_before and sig_after is None:
                # File could not be re-statted after reading (e.g. unlinked or transient stat
                # error): return decoded data uncached and enforce memory cache bounds.
                _trim_memory_cache_locked(memory_budget_bytes())
                return df, empty_syms, coverage
    assert last_decoded is not None
    return last_decoded


def _write_bundle_sync(
    *,
    dest: Path,
    frames: Mapping[str, pd.DataFrame],
    confirmed_empty: Iterable[str],
    coverage_start,
    coverage_end,
    publish_remote: bool,
    remote_override=None,
) -> Path:
    import pyarrow as pa
    import pyarrow.parquet as pq

    dest.parent.mkdir(parents=True, exist_ok=True)
    with _path_write_lock(dest):
        existing_df, existing_empty, existing_cov = _read_bundle_raw(dest, use_remote_cache=publish_remote)
        pieces = []
        if not existing_df.empty:
            pieces.append(existing_df)
        non_empty_syms: set[str] = set()
        for sym, frame in frames.items():
            norm = _normalize_contract_frame(sym, frame)
            if not norm.empty:
                pieces.append(norm)
                non_empty_syms.add(sym)

        merged_empty = (existing_empty | set(confirmed_empty)) - non_empty_syms
        merged_cov = dict(existing_cov)
        cov_s = _to_utc_ts(coverage_start)
        cov_e = _to_utc_ts(coverage_end)
        if cov_s is not None and cov_e is not None:
            for sym in set(frames.keys()) | set(confirmed_empty):
                prev = merged_cov.get(sym)
                if prev is None:
                    merged_cov[sym] = (cov_s, cov_e)
                else:
                    merged_cov[sym] = (min(prev[0], cov_s), max(prev[1], cov_e))

        if pieces:
            combined = pd.concat(pieces, ignore_index=True)
            combined = combined.drop_duplicates(subset=["symbol", "timestamp"], keep="last")
            combined = combined.sort_values(["symbol", "timestamp"]).reset_index(drop=True)
        else:
            combined = pd.DataFrame(columns=["symbol", "timestamp", *_BAR_COLUMNS])

        table = pa.Table.from_pandas(combined, preserve_index=False, nthreads=1)
        metadata = dict(table.schema.metadata or {})
        metadata[b"lumibot_bundle_schema"] = str(BUNDLE_SCHEMA).encode("utf-8")
        metadata[b"lumibot_confirmed_empty"] = json.dumps(sorted(merged_empty)).encode("utf-8")
        if merged_cov:
            cov_payload = {
                sym: [bounds[0].isoformat(), bounds[1].isoformat()]
                for sym, bounds in sorted(merged_cov.items())
            }
            metadata[b"lumibot_coverage"] = json.dumps(cov_payload).encode("utf-8")
        table = table.replace_schema_metadata(metadata)

        tmp_dest = dest.with_suffix(f".parquet.tmp.{os.getpid()}.{threading.get_ident()}")
        pq.write_table(table, tmp_dest, compression="zstd")
        os.replace(tmp_dest, dest)
        with _MEMORY_LOCK:
            _PATH_GENERATION[dest] = _PATH_GENERATION.get(dest, 0) + 1
            prev = _MEMORY_CACHE.pop(dest, None)
            if prev is not None:
                global _MEMORY_BYTES
                _MEMORY_BYTES = max(0, _MEMORY_BYTES - _entry_bytes(prev))
            _REMOTE_CHECKED.discard(dest)
    if publish_remote:
        remote = remote_override if remote_override is not None else _get_remote_cache()
        if remote is not None:
            try:
                remote.on_local_update(dest)
            except Exception as exc:
                logger.debug("Option bar bundle remote upload skipped (%s)", type(exc).__name__)
    return dest


def write_bundle(
    *,
    root: str,
    expiry_month: str,
    timestep: str,
    frames: Mapping[str, pd.DataFrame],
    confirmed_empty: Iterable[str] = (),
    coverage_start=None,
    coverage_end=None,
    cache_root: Path | None = None,
    publish_remote: bool = False,
    async_publish: bool = False,
) -> Path:
    """Merge and atomically write one bundled Parquet file for ``(root, expiry_month, timestep)``.

    When ``async_publish=True``, the merge, zstd encode, disk write, and remote S3 upload run on
    a serialized per-path background worker so live backtests never block on bundle uploads.
    """
    dest = bundle_path(root, expiry_month, timestep, cache_root=cache_root)
    if async_publish:
        frames_snapshot = {sym: (frame.copy() if frame is not None else frame) for sym, frame in frames.items()}
        empty_snapshot = list(confirmed_empty)
        remote_snapshot = _get_remote_cache() if publish_remote else None
        snapshot_bytes = _estimate_frames_bytes(frames_snapshot, len(empty_snapshot))

        def _job():
            _write_bundle_sync(
                dest=dest,
                frames=frames_snapshot,
                confirmed_empty=empty_snapshot,
                coverage_start=coverage_start,
                coverage_end=coverage_end,
                publish_remote=publish_remote,
                remote_override=remote_snapshot,
            )

        _BUNDLE_UPLOADER.submit(str(dest), _job, nbytes=snapshot_bytes)
        return dest

    return _write_bundle_sync(
        dest=dest,
        frames=frames,
        confirmed_empty=confirmed_empty,
        coverage_start=coverage_start,
        coverage_end=coverage_end,
        publish_remote=publish_remote,
    )


def bundle_coverage_start(
    *,
    root: str,
    expiry_month: str,
    timestep: str,
    symbols: Iterable[str],
    min_start,
    req_end,
    cache_root: Path | None = None,
    use_remote_cache: bool = False,
) -> pd.Timestamp | None:
    """Return the latest ``cov_start <= min_start`` when an expired bundle covers every symbol in ``symbols``.

    Allows ``AlpacaBacktesting.prefetch_option_bars`` to align a lookup-month prefetch start to a
    warmer bundle's mid-month ``cov_start`` when the bundle already covers ``[until - 7d, end]``,
    preserving exact coverage semantics while avoiding needless cache misses.
    """
    wanted = list(dict.fromkeys(symbols))
    if not wanted:
        return None
    req_min_start = _to_utc_ts(min_start)
    req_end_ts = _to_utc_ts(req_end)
    if req_min_start is None or req_end_ts is None:
        return None
    path = bundle_path(root, expiry_month, timestep, cache_root=cache_root)
    _df, _empty_syms, coverage = _read_bundle_raw(path, use_remote_cache=use_remote_cache)
    if not coverage:
        return None
    tightest_start: pd.Timestamp | None = None
    for sym in wanted:
        bounds = coverage.get(sym)
        if bounds is None:
            return None
        cov_start, cov_end = bounds
        if cov_start > req_min_start:
            return None
        end_ok = cov_end >= req_end_ts
        if not end_ok:
            parsed = parse_occ_key(sym)
            if parsed is not None:
                expiry_cutoff = pd.Timestamp(parsed[1], tz="UTC") + pd.Timedelta(days=1)
                end_ok = cov_end >= expiry_cutoff
        if not end_ok:
            return None
        if tightest_start is None or cov_start > tightest_start:
            tightest_start = cov_start
    return tightest_start


def _symbol_window_covered(
    sym: str,
    coverage: Mapping[str, tuple[pd.Timestamp, pd.Timestamp]],
    req_start: pd.Timestamp | None,
    req_end: pd.Timestamp | None,
) -> bool:
    if req_start is None or req_end is None:
        return True
    bounds = coverage.get(sym)
    if bounds is None:
        return False
    cov_start, cov_end = bounds
    if cov_start > req_start:
        return False
    if cov_end >= req_end:
        return True
    parsed = parse_occ_key(sym)
    if parsed is not None:
        expiry_cutoff = pd.Timestamp(parsed[1], tz="UTC") + pd.Timedelta(days=1)
        if cov_end >= expiry_cutoff:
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
    wanted = set(symbols)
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
        if req_start is not None:
            frame = frame[frame.index >= req_start]
        if req_end is not None:
            frame = frame[frame.index <= req_end]
        loaded[str(sym)] = frame
    return loaded, matched_empty
