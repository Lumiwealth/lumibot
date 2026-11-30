"""Bundled (underlying, expiry_month, timestep) option-bar Parquet storage.

Why: storing one S3 Parquet + manifest per individual OCC option contract produced ~3.55M tiny
(~16 KB) objects and ~$38/mo in S3 PUT/GET fees. Packing expired contracts for a given
``(root, YYYY-MM, timestep)`` into a single zstd-compressed Parquet file cuts S3 PUT/GET counts
by ~100x to 200x and reduces multi-strike chain loads from dozens of HTTP round-trips to one.

Reads check the bundle first and fall back seamlessly to per-contract ``shared_bar_cache`` files.
"""
from __future__ import annotations

import json
import logging
import os
import re
from collections import OrderedDict
from datetime import date
from pathlib import Path
from threading import RLock
from typing import Iterable, Mapping

import pandas as pd

from lumibot import constants

logger = logging.getLogger(__name__)

BUNDLE_SCHEMA = 1
_OCC_RE = re.compile(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
_BAR_COLUMNS = ("open", "high", "low", "close", "volume")
_MEMORY_CACHE_MAX = 32
_MEMORY_LOCK = RLock()
_MEMORY_CACHE: "OrderedDict[Path, tuple[float, pd.DataFrame, set[str], dict[str, tuple[pd.Timestamp, pd.Timestamp]]]]" = OrderedDict()
_REMOTE_CHECKED: set[Path] = set()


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
    with _MEMORY_LOCK:
        if path.is_file():
            mtime = path.stat().st_mtime
            hit = _MEMORY_CACHE.get(path)
            if hit is not None and hit[0] == mtime:
                _MEMORY_CACHE.move_to_end(path)
                return hit[1], hit[2], hit[3]
        elif use_remote_cache and path not in _REMOTE_CHECKED:
            _REMOTE_CHECKED.add(path)
            remote = _get_remote_cache()
            if remote is not None:
                try:
                    remote.ensure_local_file(path)
                except Exception as exc:
                    logger.debug("Option bar bundle remote read skipped (%s)", type(exc).__name__)

    if not path.is_file():
        return pd.DataFrame(columns=["symbol", "timestamp", *_BAR_COLUMNS]), set(), {}
    import pyarrow.parquet as pq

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

    with _MEMORY_LOCK:
        try:
            mtime = path.stat().st_mtime
        except OSError:
            mtime = 0.0
        _MEMORY_CACHE[path] = (mtime, df, empty_syms, coverage)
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
    cache_root: Path | None = None,
    publish_remote: bool = False,
) -> Path:
    """Merge and atomically write one bundled Parquet file for ``(root, expiry_month, timestep)``."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    dest = bundle_path(root, expiry_month, timestep, cache_root=cache_root)
    dest.parent.mkdir(parents=True, exist_ok=True)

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

    table = pa.Table.from_pandas(combined, preserve_index=False)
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

    tmp_dest = dest.with_suffix(f".parquet.tmp.{os.getpid()}")
    pq.write_table(table, tmp_dest, compression="zstd")
    os.replace(tmp_dest, dest)
    with _MEMORY_LOCK:
        _MEMORY_CACHE.pop(dest, None)
        _REMOTE_CHECKED.discard(dest)
    if publish_remote:
        remote = _get_remote_cache()
        if remote is not None:
            try:
                remote.on_local_update(dest)
            except Exception as exc:
                logger.debug("Option bar bundle remote upload skipped (%s)", type(exc).__name__)
    return dest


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
