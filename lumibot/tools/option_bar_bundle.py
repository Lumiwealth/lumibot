"""Bundled (underlying, expiry_month, timestep) option-bar Parquet storage.

Why: storing one S3 Parquet + manifest per individual OCC option contract produced ~3.55M tiny
(~16 KB) objects and ~$38/mo in S3 PUT/GET fees. Packing expired contracts for a given
``(root, YYYY-MM, timestep)`` into a single zstd-compressed Parquet file cuts S3 PUT/GET counts
by ~100x to 200x and reduces multi-strike chain loads from dozens of HTTP round-trips to one.

Reads check the bundle first and fall back seamlessly to per-contract ``shared_bar_cache`` files.
"""
from __future__ import annotations

import json
import os
import re
from datetime import date
from pathlib import Path
from typing import Iterable, Mapping

import pandas as pd

from lumibot import constants

BUNDLE_SCHEMA = 1
_OCC_RE = re.compile(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
_BAR_COLUMNS = ("open", "high", "low", "close", "volume")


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


def bundle_path(
    root: str,
    expiry_month: str,
    timestep: str,
    *,
    cache_root: Path | None = None,
) -> Path:
    base = Path(cache_root) if cache_root is not None else Path(constants.LUMIBOT_CACHE_FOLDER)
    safe_root = "".join(ch for ch in str(root).upper() if ch.isalnum() or ch in "-_")
    safe_ts = "".join(ch for ch in str(timestep).lower() if ch.isalnum() or ch in "-_")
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


def _read_bundle_raw(path: Path) -> tuple[pd.DataFrame, set[str]]:
    if not path.is_file():
        return pd.DataFrame(columns=["symbol", "timestamp", *_BAR_COLUMNS]), set()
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
    df = table.to_pandas()
    if not df.empty:
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    return df, empty_syms


def write_bundle(
    *,
    root: str,
    expiry_month: str,
    timestep: str,
    frames: Mapping[str, pd.DataFrame],
    confirmed_empty: Iterable[str] = (),
    cache_root: Path | None = None,
) -> Path:
    """Merge and atomically write one bundled Parquet file for ``(root, expiry_month, timestep)``."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    dest = bundle_path(root, expiry_month, timestep, cache_root=cache_root)
    dest.parent.mkdir(parents=True, exist_ok=True)

    existing_df, existing_empty = _read_bundle_raw(dest)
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
    table = table.replace_schema_metadata(metadata)

    tmp_dest = dest.with_suffix(f".parquet.tmp.{os.getpid()}")
    pq.write_table(table, tmp_dest, compression="zstd")
    os.replace(tmp_dest, dest)
    return dest


def read_bundle_symbols(
    *,
    root: str,
    expiry_month: str,
    timestep: str,
    symbols: Iterable[str],
    cache_root: Path | None = None,
) -> tuple[dict[str, pd.DataFrame], set[str]]:
    """Return ``(loaded_frames_by_symbol, confirmed_empty_symbols)`` from a local bundle."""
    wanted = set(symbols)
    if not wanted:
        return {}, set()
    path = bundle_path(root, expiry_month, timestep, cache_root=cache_root)
    df, empty_syms = _read_bundle_raw(path)
    matched_empty = wanted & empty_syms
    if df.empty:
        return {}, matched_empty

    sub = df[df["symbol"].isin(wanted)]
    if sub.empty:
        return {}, matched_empty

    loaded: dict[str, pd.DataFrame] = {}
    for sym, grp in sub.groupby("symbol", sort=False):
        frame = grp.drop(columns=["symbol"]).set_index("timestamp").sort_index()
        loaded[str(sym)] = frame
    return loaded, matched_empty
