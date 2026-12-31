"""Streaming observations of actual framework inputs, independent of strategy charts.

This recorder neither fetches data nor changes simulation decisions. It preserves
market columns and observed times, including missing or future rows if an API
actually returned them. Its manifest states the scope and any incomplete capture.
"""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
from contextlib import contextmanager
import json
import math
import os
import sqlite3
import tempfile
import weakref
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from pathlib import Path
from threading import RLock

import numpy as np
import pandas as pd

MARKET_COLUMNS = {"open", "high", "low", "close", "volume", "dividend", "dividends",
                  "stock_splits", "split", "vwap", "bid", "ask"}

# Weakref-guarded cache keyed by id(frame.columns) -> (ref, market_cols, col_locs_or_None, columns_tuple, columns_encoded, header_digest)
_COLUMNS_META_CACHE: dict[int, tuple] = {}


def _columns_meta(col_index):
    cid = id(col_index)
    cached = _COLUMNS_META_CACHE.get(cid)
    if cached is not None and cached[0]() is col_index:
        return cached
    cols = [c for c in col_index if c in MARKET_COLUMNS]
    cols_tuple = tuple(cols)
    cols_encoded = _encoded(cols)
    header_digest = hashlib.sha256(('{"columns":' + cols_encoded + ',"rows":[').encode())
    col_locs = None
    if cols and col_index.is_unique:
        try:
            col_locs = tuple(int(col_index.get_loc(c)) for c in cols)
        except KeyError:
            col_locs = None
    entry = (weakref.ref(col_index), cols, col_locs, cols_tuple, cols_encoded, header_digest)
    if len(_COLUMNS_META_CACHE) >= 2048:
        _COLUMNS_META_CACHE.clear()
    _COLUMNS_META_CACHE[cid] = entry
    return entry


def _bars_frame_matches_source_slice(bars_df, src_df, start, end) -> bool:
    """Return True iff *bars_df* has the exact same index timestamps and bit-identical market
    column values as ``src_df.iloc[start:end]`` (zero value drift).

    Used to guarantee ``record_market_input_slice`` is only taken when the returned Bars DataFrame
    is bit-identical to the backing store slice (whether a view or a detached copy); any subclass
    override or mutated value falls back to ``record_market_input(frame=bars.pandas_df)``.
    """
    if not isinstance(bars_df, pd.DataFrame) or not isinstance(src_df, pd.DataFrame):
        return False
    src_len = len(src_df)
    try:
        s, e, _ = slice(start, end).indices(src_len)
    except Exception:
        return False
    expected_len = e - s
    if expected_len <= 0 or len(bars_df) != expected_len:
        return False
    b_idx = bars_df.index
    if not isinstance(b_idx, pd.DatetimeIndex):
        return False
    src_meta = _slice_frame_meta(src_df)
    if not isinstance(src_meta, tuple):
        return False
    (
        _s_cols,
        s_cols_tuple,
        _s_cols_enc,
        _s_hdr,
        s_arrs,
        s_bits,
        _s_dtypes,
        s_stamps,
        s_idx_dtype,
        _s_tz_name,
        s_idx_tz,
        _s_fast_tz,
        s_stamps_ptr_stride,
        s_col_ptrs_strides_dtypes,
    ) = src_meta
    if b_idx.dtype != s_idx_dtype or b_idx.tz != s_idx_tz:
        return False
    b_stamps = b_idx.asi8
    s_st_ptr, s_st_stride, s_st_dtype = s_stamps_ptr_stride
    if not isinstance(b_stamps, np.ndarray) or b_stamps.dtype != s_st_dtype or len(b_stamps) != expected_len:
        return False
    if not (b_stamps.strides[0] == s_st_stride and b_stamps.ctypes.data == s_st_ptr + s * s_st_stride):
        if not np.array_equal(b_stamps, s_stamps[s:e]):
            return False
    _, b_cols, b_locs, b_cols_tuple, _, _ = _columns_meta(bars_df.columns)
    if not b_cols or b_cols_tuple != s_cols_tuple or b_locs is None:
        return False
    b_mgr = getattr(bars_df, "_mgr", None)
    b_iget = getattr(b_mgr, "iget_values", None)
    if not callable(b_iget):
        return False
    for i, (b_loc, (s_ptr, s_stride, s_dtype)) in enumerate(zip(b_locs, s_col_ptrs_strides_dtypes)):
        b_arr = b_iget(b_loc)
        if not isinstance(b_arr, np.ndarray) or b_arr.ndim != 1 or b_arr.dtype != s_dtype or len(b_arr) != expected_len:
            return False
        if b_arr.strides[0] == s_stride and b_arr.ctypes.data == s_ptr + s * s_stride:
            continue
        if s_bits[i] is not None:
            if not np.array_equal(_bits(b_arr), s_bits[i][s:e]):
                return False
        elif not np.array_equal(b_arr, s_arrs[i][s:e]):
            return False
    return True


def _scalar(value):
    t = type(value)
    if t is float:
        if math.isfinite(value):
            return value
        return None if math.isnan(value) else str(value)
    if t is int or t is str or t is bool:
        return value
    if value is None or pd.isna(value):
        return None
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    return value if isinstance(value, (str, int, float, bool)) else str(value)


def asset_identity(asset, quote=None):
    if isinstance(asset, tuple):
        asset, quote = asset
    result = {"symbol": str(getattr(asset, "symbol", asset))}
    for field, label in (("asset_type", "assetType"), ("expiration", "expiration"),
                         ("strike", "strike"), ("right", "right"), ("multiplier", "multiplier")):
        value = getattr(asset, field, None)
        if value is not None and (field != "multiplier" or value != 1):
            result[label] = str(getattr(value, "value", value))
    if quote is not None:
        result["quote"] = asset_identity(quote)
    return result


def _column_raw_values(frame, columns):
    """Fetch underlying 1D column arrays without constructing intermediate pandas Series."""
    mgr = getattr(frame, "_mgr", None)
    iget_values = getattr(mgr, "iget_values", None)
    if callable(iget_values):
        col_index = frame.columns
        if col_index.is_unique:
            try:
                return [iget_values(int(col_index.get_loc(col))) for col in columns]
            except KeyError:
                pass
    return [frame[column]._values for column in columns]


def _frame_rows(frame, columns):
    """``frame[columns].itertuples(name=None)`` without building a Series per column.

    For plain numpy columns, ``ndarray.tolist()`` gives the same Python scalars that
    iterating the Series gives (both use ``ndarray.item``), and iterating the index gives the
    same Timestamps. Duplicate column names and extension dtypes (nullable, categorical,
    datetime) keep the itertuples path, so every row is exactly what it was.
    """
    if not columns or not frame.columns.is_unique:
        return frame[columns].itertuples(name=None)
    values = []
    for array in _column_raw_values(frame, columns):
        if not isinstance(array, np.ndarray) or array.dtype.kind not in "biufcO":
            return frame[columns].itertuples(name=None)
        values.append(array.tolist())
    return zip(frame.index, *values)


_DEFAULT_FRAME_ROWS = _frame_rows


def _iter_plain_rows(frame, arrays, start):
    """Iterate unread plain numpy rows without slicing the DataFrame or constructing Series."""
    if start >= len(frame):
        return ()
    idx = frame.index[start:] if start else frame.index
    return zip(idx, *(array[start:].tolist() if start else array.tolist() for array in arrays))


_FLOAT_BIT_DTYPES = {2: np.uint16, 4: np.uint32, 8: np.uint64}
# Weakref-guarded cache keyed by id(frame) -> (ref, id(mgr), block_vals_tuple, id(columns), nrows, arrays, bit_arrays, dtypes_tuple)
_PLAIN_ARRAYS_CACHE: dict[int, tuple] = {}
# Weakref-guarded cache keyed by id(base_frame) for record_slice() combining columns, plain arrays, and DatetimeIndex metadata.
_SLICE_FRAME_META_CACHE: dict[int, tuple] = {}


def _slice_frame_meta(base_frame):
    """Cached metadata for ``record_slice``: validates DataFrame, blocks, columns, index, and length in 1 lookup."""
    fid = id(base_frame)
    mgr = getattr(base_frame, "_mgr", None)
    idx = base_frame.index
    cols_obj = base_frame.columns
    nrows = len(base_frame)
    blocks = getattr(mgr, "blocks", None) if mgr is not None else None
    cached = _SLICE_FRAME_META_CACHE.get(fid)
    if cached is not None and cached[0]() is base_frame:
        if (
            cached[1] == id(mgr)
            and cached[3] == id(cols_obj)
            and cached[4] == id(idx)
            and cached[5] == nrows
            and blocks is not None
            and len(blocks) == len(cached[2])
        ):
            bvals = cached[2]
            same_blocks = True
            for i in range(len(blocks)):
                if blocks[i].values is not bvals[i]:
                    same_blocks = False
                    break
            if same_blocks:
                return cached[6]
    if not isinstance(idx, pd.DatetimeIndex):
        return "unsupported_index"
    _, columns, col_locs, columns_tuple, columns_encoded, header_digest = _columns_meta(cols_obj)
    if not columns:
        return "no_market_columns"
    plain = _plain_arrays_with_bits(base_frame, columns, col_locs)
    if plain is None:
        return None
    base_arrays, base_bit_arrays, dtypes_tuple = plain
    base_stamps = idx.asi8
    idx_dtype = idx.dtype
    idx_tz = idx.tz
    timezone_name = str(idx_tz)
    idx_unit = getattr(idx, "unit", "ns")
    fast_tz = (
        idx_unit == "ns"
        and (
            idx_tz is None
            or type(idx_tz) is timezone
            or getattr(type(idx_tz), "__module__", "").startswith("pytz.")
        )
    )
    stamps_ptr_stride = (base_stamps.ctypes.data, base_stamps.strides[0], base_stamps.dtype)
    col_ptrs_strides_dtypes = tuple(
        (arr.ctypes.data, arr.strides[0], arr.dtype) for arr in base_arrays
    )
    meta = (
        columns,
        columns_tuple,
        columns_encoded,
        header_digest,
        base_arrays,
        base_bit_arrays,
        dtypes_tuple,
        base_stamps,
        idx_dtype,
        timezone_name,
        idx_tz,
        fast_tz,
        stamps_ptr_stride,
        col_ptrs_strides_dtypes,
    )
    if blocks is not None:
        if len(_SLICE_FRAME_META_CACHE) >= 512:
            _SLICE_FRAME_META_CACHE.clear()
        _SLICE_FRAME_META_CACHE[fid] = (
            weakref.ref(base_frame),
            id(mgr),
            tuple(b.values for b in blocks),
            id(cols_obj),
            id(idx),
            nrows,
            meta,
        )
    return meta


def _bits(array):
    """Exact identity view: floats compare by bit pattern, so -0.0, 0.0 and NaN stay distinct."""
    if array.dtype.kind == "f":
        dt = _FLOAT_BIT_DTYPES.get(array.dtype.itemsize)
        return array.view(dt if dt is not None else f"u{array.dtype.itemsize}")
    return array


def _plain_arrays_with_bits(frame, columns, col_locs=None):
    """Return ``(arrays, bit_arrays, dtypes_tuple)`` for plain numpy columns, or ``None``.

    Weakref-cached per DataFrame/BlockManager block identity so repeated slices of the same
    backing store frame avoid repeated ``iget_values()`` and ``.view()`` allocations while
    immediately invalidating if any column block is replaced or retyped.
    """
    if not columns:
        return None
    mgr = getattr(frame, "_mgr", None)
    if col_locs is not None and mgr is not None:
        fid = id(frame)
        cols_id = id(frame.columns)
        nrows = len(frame)
        blocks = getattr(mgr, "blocks", None)
        cached = _PLAIN_ARRAYS_CACHE.get(fid)
        if cached is not None and cached[0]() is frame:
            if (
                cached[1] == id(mgr)
                and cached[3] == cols_id
                and cached[4] == nrows
                and blocks is not None
                and len(blocks) == len(cached[2])
            ):
                bvals = cached[2]
                same_blocks = True
                for i in range(len(blocks)):
                    if blocks[i].values is not bvals[i]:
                        same_blocks = False
                        break
                if same_blocks:
                    return cached[5], cached[6], cached[7]
        iget_values = getattr(mgr, "iget_values", None)
        if callable(iget_values):
            arrays = []
            bit_arrays = []
            dtypes = []
            for loc in col_locs:
                array = iget_values(loc)
                if not isinstance(array, np.ndarray) or array.dtype.kind not in "biuf":
                    return None
                arrays.append(array)
                bit_arrays.append(_bits(array))
                dtypes.append(array.dtype)
            dtypes_tuple = tuple(dtypes)
            if blocks is not None:
                if len(_PLAIN_ARRAYS_CACHE) >= 512:
                    _PLAIN_ARRAYS_CACHE.clear()
                _PLAIN_ARRAYS_CACHE[fid] = (
                    weakref.ref(frame),
                    id(mgr),
                    tuple(b.values for b in blocks),
                    cols_id,
                    nrows,
                    arrays,
                    bit_arrays,
                    dtypes_tuple,
                )
            return arrays, bit_arrays, dtypes_tuple
    if not frame.columns.is_unique:
        return None
    arrays = []
    bit_arrays = []
    dtypes = []
    for array in _column_raw_values(frame, columns):
        if not isinstance(array, np.ndarray) or array.dtype.kind not in "biuf":
            return None
        arrays.append(array)
        bit_arrays.append(_bits(array))
        dtypes.append(array.dtype)
    return arrays, bit_arrays, tuple(dtypes)


def _plain_arrays(frame, columns, col_locs=None):
    """The numpy arrays ``_frame_rows`` reads directly, or None when it would use itertuples.

    Object columns are excluded too: comparing them element by element is not cheaper than
    serializing them.
    """
    res = _plain_arrays_with_bits(frame, columns, col_locs)
    return res[0] if res is not None else None


def _arrays_equal_exact(a, b):
    """Bit-identical 1D array equality using SIMD NumPy comparison (inputs are int/uint/bool)."""
    if a.shape != b.shape:
        return False
    if a.dtype.kind == "f" or b.dtype.kind == "f":
        return bool(np.array_equal(a, b))
    return bool((a == b).all())


class _SeenRows:
    """Rows one stream already serialized and committed, kept as compact bytes.

    ``blob`` is the comma-joined encoded rows exactly as they enter a frame digest;
    ``starts``/``ends`` locate each row in it. Values are compared by bit pattern before any
    row is reused, so a reused row is the same row, byte for byte.
    """

    __slots__ = (
        "rows",
        "initial_rows",
        "touched_from_zero",
        "is_monotonic_increasing",
        "_last_k",
        "index_dtype",
        "_index_buf",
        "index",
        "dtypes",
        "_array_bufs",
        "arrays",
        "blob",
        "_starts_buf",
        "_ends_buf",
        "starts",
        "ends",
        "digest",
        "first_iso",
        "last_iso",
    )

    def __init__(self, frame, arrays, blob, starts, ends, digest, first_iso=None, last_iso=None, *, index_asi8=None, index_dtype=None, is_monotonic=None):
        n = len(index_asi8) if index_asi8 is not None else len(frame)
        self.rows = n
        self.initial_rows = n
        self.touched_from_zero = False
        self.is_monotonic_increasing = (
            bool(is_monotonic) if is_monotonic is not None else bool(frame.index.is_monotonic_increasing)
        )
        self._last_k = None
        self.index_dtype = index_dtype if index_dtype is not None else frame.index.dtype
        self._index_buf = (index_asi8 if index_asi8 is not None else frame.index.asi8).copy()
        self.index = self._index_buf[:n]
        self.dtypes = tuple(array.dtype for array in arrays)
        self._array_bufs = [_bits(array).copy() for array in arrays]
        self.arrays = tuple(self._array_bufs)
        # Frame digest after all of these rows, before it closes; a frame that starts with
        # exactly these rows (a growing history) continues it instead of rehashing them.
        self.blob = blob
        self._starts_buf = starts
        self._ends_buf = ends
        self.starts = self._starts_buf[:n]
        self.ends = self._ends_buf[:n]
        self.digest = digest
        self.first_iso = first_iso
        self.last_iso = last_iso

    def append_rows(self, new_index, new_bit_arrays, added_bytes, new_lengths, digest, *, last_iso=None):
        """Amortized O(m) append into backing buffers so sliding windows avoid per-tick copies."""
        m = len(new_index)
        if m == 0:
            if digest is not None:
                self.digest = digest
            if last_iso is not None:
                self.last_iso = last_iso
            return
        old = self.rows
        new_total = old + m
        cap = len(self._index_buf)
        if new_total > cap:
            new_cap = max(cap * 2, new_total, 64)
            idx_buf = np.empty(new_cap, dtype=self._index_buf.dtype)
            idx_buf[:old] = self._index_buf[:old]
            self._index_buf = idx_buf
            grown_arrays = []
            for buf in self._array_bufs:
                ab = np.empty(new_cap, dtype=buf.dtype)
                ab[:old] = buf[:old]
                grown_arrays.append(ab)
            self._array_bufs = grown_arrays
            starts_buf = np.empty(new_cap, dtype=np.int64)
            starts_buf[:old] = self._starts_buf[:old]
            self._starts_buf = starts_buf
            ends_buf = np.empty(new_cap, dtype=np.int64)
            ends_buf[:old] = self._ends_buf[:old]
            self._ends_buf = ends_buf

        if self.is_monotonic_increasing:
            if old > 0 and int(new_index[0]) <= int(self._index_buf[old - 1]):
                self.is_monotonic_increasing = False
            elif m > 1 and not bool((new_index[1:] > new_index[:-1]).all()):
                self.is_monotonic_increasing = False

        self._index_buf[old:new_total] = new_index
        for buf, src in zip(self._array_bufs, new_bit_arrays):
            buf[old:new_total] = src

        offset = len(self.blob) + 1 if self.blob else 0
        if self.blob:
            self.blob.append(44)  # b","
            self.blob.extend(added_bytes)
        else:
            self.blob = bytearray(added_bytes)

        if m == 1:
            self._starts_buf[old] = offset
            self._ends_buf[old] = offset + int(new_lengths[0])
        else:
            new_starts = offset + np.concatenate(([0], np.cumsum(new_lengths[:-1] + 1))).astype(np.int64)
            self._starts_buf[old:new_total] = new_starts
            self._ends_buf[old:new_total] = new_starts + new_lengths

        self.rows = new_total
        self.index = self._index_buf[:new_total]
        self.arrays = tuple(self._array_bufs)
        self.starts = self._starts_buf[:new_total]
        self.ends = self._ends_buf[:new_total]
        if digest is not None:
            self.digest = digest
        elif self.digest is not None:
            # Keep the running full-prefix SHA-256 warm even when a shorter tail window
            # (e.g. get_historical_prices(..., 200)) appends the new bar before indicators read 0..N.
            if old > 0:
                self.digest.update(b",")
            self.digest.update(added_bytes)
        if last_iso is not None:
            self.last_iso = last_iso

    def append_one_row(self, ts_ns, bit_arrays, row_pos, added_bytes, added_len, digest, *, last_iso=None):
        """Zero-slice single-row amortized append for the steady-state 1-new-bar hot path."""
        old = self.rows
        new_total = old + 1
        cap = len(self._index_buf)
        if new_total > cap:
            new_cap = max(cap * 2, new_total, 64)
            idx_buf = np.empty(new_cap, dtype=self._index_buf.dtype)
            idx_buf[:old] = self._index_buf[:old]
            self._index_buf = idx_buf
            grown_arrays = []
            for buf in self._array_bufs:
                ab = np.empty(new_cap, dtype=buf.dtype)
                ab[:old] = buf[:old]
                grown_arrays.append(ab)
            self._array_bufs = grown_arrays
            self.arrays = tuple(grown_arrays)
            starts_buf = np.empty(new_cap, dtype=np.int64)
            starts_buf[:old] = self._starts_buf[:old]
            self._starts_buf = starts_buf
            ends_buf = np.empty(new_cap, dtype=np.int64)
            ends_buf[:old] = self._ends_buf[:old]
            self._ends_buf = ends_buf

        if self.is_monotonic_increasing and old > 0 and ts_ns <= int(self._index_buf[old - 1]):
            self.is_monotonic_increasing = False

        self._index_buf[old] = ts_ns
        for buf, ba in zip(self._array_bufs, bit_arrays):
            buf[old] = ba[row_pos]

        offset = len(self.blob) + 1 if self.blob else 0
        if self.blob:
            self.blob.append(44)  # b","
            self.blob.extend(added_bytes)
        else:
            self.blob = bytearray(added_bytes)

        self._starts_buf[old] = offset
        self._ends_buf[old] = offset + added_len
        self.rows = new_total
        self.index = self._index_buf[:new_total]
        self.starts = self._starts_buf[:new_total]
        self.ends = self._ends_buf[:new_total]
        if digest is not None:
            self.digest = digest
        elif self.digest is not None:
            if old > 0:
                self.digest.update(b",")
            self.digest.update(added_bytes)
        if last_iso is not None:
            self.last_iso = last_iso

    def row_iso(self, pos):
        """Return the ISO timestamp string for stored row *pos* without boxing a pd.Timestamp."""
        if pos == 0 and self.first_iso is not None:
            return self.first_iso
        if pos == self.rows - 1 and self.last_iso is not None:
            return self.last_iso
        start = int(self.starts[pos])
        end = int(self.ends[pos])
        # Each encoded row is a JSON array starting with ["<iso>",...]
        row_bytes = self.blob[start:end]
        if len(row_bytes) >= 4 and row_bytes[0:2] == b'["':
            close_quote = row_bytes.find(b'"', 2)
            if close_quote > 2:
                return row_bytes[2:close_quote].decode("ascii")
        return None

    def overlap(
        self,
        frame,
        arrays,
        *,
        index_asi8=None,
        index_dtype=None,
        frame_len=None,
        bit_arrays=None,
        dtypes_tuple=None,
        slice_start: int = 0,
    ):
        """``(k, n)``: frame rows ``[0, n)`` equal this stream's rows ``[k, k + n)``, else None.

        The overlap reaches the end of the frame or the end of the stored rows, so every frame
        row after it is new to this stream.
        """
        f_idx_dtype = index_dtype if index_dtype is not None else frame.index.dtype
        if f_idx_dtype != self.index_dtype:
            return None
        if dtypes_tuple is not None:
            if dtypes_tuple != self.dtypes:
                return None
        else:
            if len(arrays) != len(self.dtypes):
                return None
            for array, dt in zip(arrays, self.dtypes):
                if array.dtype != dt:
                    return None
        index = index_asi8 if index_asi8 is not None else frame.index.asi8
        s = slice_start
        idx0 = index[s]
        rows = self.rows
        self_index = self.index
        if rows > 0 and self_index[0] == idx0:
            k = 0
        else:
            last_k = self._last_k
            if last_k is not None:
                cand = last_k + 1
                if cand < rows and self_index[cand] == idx0:
                    k = cand
                elif last_k < rows and self_index[last_k] == idx0:
                    k = last_k
                else:
                    k = int(np.searchsorted(self_index, idx0))
            else:
                k = int(np.searchsorted(self_index, idx0))
            if k >= rows or self_index[k] != idx0:
                return None
        flen = frame_len if frame_len is not None else (len(index) - s)
        n = rows - k
        if flen < n:
            n = flen
        s_end = s + n
        k_end = k + n
        if not (index[s:s_end] == self_index[k:k_end]).all():
            return None
        if bit_arrays is not None:
            self_arrays = self.arrays
            n_cols = len(bit_arrays)
            if n_cols == 5:
                if not (
                    (bit_arrays[0][s:s_end] == self_arrays[0][k:k_end]).all()
                    and (bit_arrays[1][s:s_end] == self_arrays[1][k:k_end]).all()
                    and (bit_arrays[2][s:s_end] == self_arrays[2][k:k_end]).all()
                    and (bit_arrays[3][s:s_end] == self_arrays[3][k:k_end]).all()
                    and (bit_arrays[4][s:s_end] == self_arrays[4][k:k_end]).all()
                ):
                    return None
            else:
                for ba, stored in zip(bit_arrays, self_arrays):
                    if not (ba[s:s_end] == stored[k:k_end]).all():
                        return None
        else:
            for array, stored in zip(arrays, self.arrays):
                arr_view = _bits(array)
                if not (arr_view[s:s_end] == stored[k:k_end]).all():
                    return None
        if k > 0:
            self._last_k = k
        return k, n

    def piece_bounds(self, k, n):
        origin = int(self.starts[k])
        end_off = int(self.ends[k + n - 1])
        return origin, end_off

    def piece(self, k, n):
        origin = int(self.starts[k])
        end_off = int(self.ends[k + n - 1])
        return bytearray(self.blob[origin:end_off]), self.starts[k:k + n] - origin, self.ends[k:k + n] - origin


_JSON_ENCODER = json.JSONEncoder(sort_keys=True, separators=(",", ":"), allow_nan=False).encode


def _encoded(value):
    return _JSON_ENCODER(value)


def _close_spool(connection, directory):
    try:
        connection.close()
    finally:
        directory.cleanup()


class _InputRows(Mapping):
    def __init__(self, recorder):
        self.recorder = recorder

    def __len__(self):
        return self.recorder._row_count

    def __iter__(self):
        for row in self.recorder._read_records("input_rows"):
            yield row["rowSha256"]

    def __getitem__(self, key):
        with self.recorder.lock:
            self.recorder._flush_pending_to_sqlite_locked()
            row = self.recorder._connection.execute(
                "SELECT payload FROM input_rows WHERE fingerprint = ?", (key,)
            ).fetchone()
        if row is None:
            raise KeyError(key)
        return json.loads(row[0])

    def values(self):
        return self.recorder._read_records("input_rows")


class _Observations(Sequence):
    def __init__(self, recorder):
        self.recorder = recorder

    def __len__(self):
        return self.recorder._observation_count

    def __iter__(self):
        return self.recorder._read_records("observations")

    def __getitem__(self, index):
        if isinstance(index, slice):
            return [self[i] for i in range(*index.indices(len(self)))]
        if index < 0:
            index += len(self)
        if index < 0 or index >= len(self):
            raise IndexError(index)
        with self.recorder.lock:
            if not self.recorder._sqlite_has_observations and index < len(self.recorder._pending_observations):
                _, _, item, is_lp = self.recorder._pending_observations[index]
                return json.loads(item) if is_lp else dict(item)
            self.recorder._flush_pending_to_sqlite_locked()
            row = self.recorder._connection.execute(
                "SELECT payload FROM observations WHERE sequence = ?", (index,)
            ).fetchone()
        if row is None:
            raise IndexError(index)
        return json.loads(row[0])


class MarketInputEvidence:
    """Spool complete history to disk with a bounded serialization cache.

    Optional capture ceilings remain available to an explicit caller. They never
    limit the underlying strategy or turn incomplete evidence into a full capture.
    """

    # Indicator inputs hand over the whole visible history on every call, one bar longer (or
    # one bar later) each time. Rows this stream already serialized and committed are reused
    # instead of being re-read in Python. Off only for reference tests.
    incremental = True
    # Streams remembered (asset, timestep, columns). A scan over hundreds of symbols is one
    # stream per symbol: at 32, every scan re-read every row of every symbol's window.
    # Memory stays bounded by max_prefix_rows (total rows remembered), which is unchanged.
    max_prefix_states = 4096
    max_prefix_states_per_stream = 4
    max_prefix_rows = 1_000_000
    max_last_price_bytes = 10 * 1024 * 1024
    # Bounded in-memory spool ceiling during deferred_commits(); exceeding this automatically
    # spills to the ephemeral SQLite disk spool so RAM stays bounded on multi-year 1m runs.
    max_memory_spool_records = 50_000

    def __init__(self, *, max_rows=None, max_observations=None, max_cache_rows=50_000):
        for name, value in (("max_rows", max_rows), ("max_observations", max_observations),
                            ("max_cache_rows", max_cache_rows)):
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError(f"{name} must be a nonnegative integer or None")
        if max_cache_rows is None:
            raise ValueError("max_cache_rows must be bounded")
        self.max_rows = max_rows
        self.max_observations = max_observations
        self.max_cache_rows = min(max_cache_rows, max_rows) if max_rows is not None else max_cache_rows
        self._serialized_rows = OrderedDict()
        self._prefix_states = OrderedDict()
        self._identity_cache = {}
        self._columns_cache = {}
        self._last_frame_obs = {}
        self.incomplete = set()
        self.lock = RLock()
        self._row_count = 0
        self._observation_count = 0
        self._last_price_payload_bytes = 0
        self._last_scalar_observation = None
        self._batch_depth = 0
        self._deferred_commit_depth = 0
        self._deferred_pending_writes = 0
        self._closed = False
        self._sqlite_has_input_rows = False
        self._sqlite_has_observations = False
        self._pending_input_rows = []
        self._pending_input_row_keys = set()
        self._pending_observations = []
        self._pending_last_price_fps = set()
        self._last_price_max_ts = None
        self._last_price_fps_at_max_ts = set()
        self._last_price_dedup_dirty = False
        self._obs_max_ts = None
        self._obs_keys_at_max_ts = set()
        self._obs_dedup_dirty = False
        self._last_when_cache = (None, None)
        self._prefix_evicted = False
        self._row_key_prefix_cache = {}
        self._directory = tempfile.TemporaryDirectory(prefix="lumibot-market-input-")
        self.spool_directory = Path(self._directory.name)
        try:
            self._connection = sqlite3.connect(self.spool_directory / "capture.sqlite", check_same_thread=False)
            # Ephemeral per-run spool deleted on close(): disable disk fsyncs so every
            # get_historical_prices() call in a high-frequency backtest does not stall on disk I/O.
            self._connection.execute("PRAGMA journal_mode = MEMORY")
            self._connection.execute("PRAGMA synchronous = OFF")
            self._connection.execute("PRAGMA cache_size = -4096")
            self._connection.execute("PRAGMA temp_store = MEMORY")
            self._connection.execute("CREATE TABLE input_rows (fingerprint TEXT PRIMARY KEY, payload TEXT NOT NULL)")
            self._connection.execute("CREATE TABLE observations (fingerprint TEXT UNIQUE, sequence INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
            self._connection.commit()
        except Exception:
            if hasattr(self, "_connection"):
                self._connection.close()
            self._directory.cleanup()
            raise
        self._finalizer = weakref.finalize(self, _close_spool, self._connection, self._directory)
        self.rows = _InputRows(self)
        self.observations = _Observations(self)

    def _flush_pending_to_sqlite_locked(self):
        in_rows = self._pending_input_rows
        obs_rows = self._pending_observations
        if not in_rows and not obs_rows:
            return
        if not self._connection.in_transaction:
            self._connection.execute("BEGIN")
        if in_rows:
            encoded_rows = [(key, _encoded(rec)) for key, rec in in_rows]
            self._connection.executemany(
                "INSERT OR IGNORE INTO input_rows (fingerprint, payload) VALUES (?, ?)",
                encoded_rows,
            )
            self._sqlite_has_input_rows = True
            self._deferred_pending_writes += len(encoded_rows)
            in_rows.clear()
            self._pending_input_row_keys.clear()
        if obs_rows:
            encoded_obs = []
            for fp, seq, item, is_lp in obs_rows:
                if is_lp:
                    encoded_obs.append((fp, seq, item))
                else:
                    obs_no_seq = {k: v for k, v in item.items() if k != "sequence"}
                    encoded_obs.append((_encoded(obs_no_seq), seq, _encoded(item)))
            self._connection.executemany(
                "INSERT OR IGNORE INTO observations (fingerprint, sequence, payload) VALUES (?, ?, ?)",
                encoded_obs,
            )
            self._sqlite_has_observations = True
            self._deferred_pending_writes += len(encoded_obs)
            obs_rows.clear()
            self._pending_last_price_fps.clear()

    def _flush_pending_last_price_locked(self):
        self._flush_pending_to_sqlite_locked()

    def _flush_deferred_locked(self) -> bool:
        if self._closed:
            return True
        if (
            self._pending_input_rows
            or self._pending_observations
            or self._deferred_pending_writes
            or self._connection.in_transaction
        ):
            try:
                self._flush_pending_to_sqlite_locked()
                self._connection.commit()
                return True
            except Exception:
                try:
                    self._connection.rollback()
                except Exception:
                    pass
                self._pending_input_rows.clear()
                self._pending_input_row_keys.clear()
                self._pending_observations.clear()
                self._pending_last_price_fps.clear()
                self._serialized_rows.clear()
                self._prefix_states.clear()
                self._last_frame_obs.clear()
                self._last_scalar_observation = None
                self._last_price_max_ts = None
                self._last_price_fps_at_max_ts.clear()
                self._last_price_dedup_dirty = True
                self._obs_max_ts = None
                self._obs_keys_at_max_ts.clear()
                self._obs_dedup_dirty = True
                try:
                    self._row_count = self._connection.execute("SELECT COUNT(*) FROM input_rows").fetchone()[0]
                    self._observation_count = self._connection.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
                    self._sqlite_has_input_rows = self._row_count > 0
                    self._sqlite_has_observations = self._observation_count > 0
                    self._last_price_payload_bytes = self._connection.execute(
                        "SELECT COALESCE(SUM(LENGTH(CAST(payload AS BLOB))), 0) FROM observations "
                        "WHERE json_extract(payload, '$.purpose') = 'last_price'"
                    ).fetchone()[0]
                except Exception:
                    pass
                self.incomplete.add("capture_error")
                return False
            finally:
                self._deferred_pending_writes = 0
        return True

    def close(self):
        with self.lock:
            if not self._closed and not self._batch_depth and not self._deferred_commit_depth:
                self._flush_deferred_locked()
            self._closed = True
            self._pending_input_rows.clear()
            self._pending_input_row_keys.clear()
            self._pending_observations.clear()
            self._pending_last_price_fps.clear()
            self._finalizer()
            self._serialized_rows.clear()
            self._last_frame_obs.clear()
            self._last_scalar_observation = None

    @contextmanager
    def deferred_commits(self):
        """Defer SQLite commits across many backtest iterations WITHOUT holding ``self.lock``.

        Unlike ``batch()`` (which holds ``self.lock`` across a single grouped history fetch),
        ``deferred_commits()`` releases ``self.lock`` during ``yield`` so concurrent broker
        stream threads can safely record observations without any lock-order inversion.
        """
        with self.lock:
            self._deferred_commit_depth += 1
        try:
            yield
        finally:
            with self.lock:
                self._deferred_commit_depth = max(0, self._deferred_commit_depth - 1)
                if not self._deferred_commit_depth and not self._batch_depth and not self._closed:
                    self._flush_deferred_locked()

    @contextmanager
    def _transaction(self):
        """One record's writes: its own commit, or a savepoint inside an open batch/deferred window."""
        if not self._batch_depth and not self._deferred_commit_depth:
            with self._connection:
                yield
            return
        if not self._connection.in_transaction:
            self._connection.execute("BEGIN")
        self._connection.execute("SAVEPOINT market_input_record")
        try:
            yield
        except BaseException:
            self._connection.execute("ROLLBACK TO market_input_record")
            self._connection.execute("RELEASE market_input_record")
            raise
        self._connection.execute("RELEASE market_input_record")
        if self._deferred_commit_depth and not self._batch_depth:
            self._deferred_pending_writes += 1
            if self._deferred_pending_writes >= 256:
                self._flush_deferred_locked()

    def _reset_caches_after_rollback_locked(self, initial_counts, initial_sqlite_flags=None):
        self._row_count, self._observation_count, self._last_price_payload_bytes = initial_counts
        if initial_sqlite_flags is not None:
            self._sqlite_has_input_rows, self._sqlite_has_observations = initial_sqlite_flags
        self._serialized_rows.clear()
        self._prefix_states.clear()
        self._last_frame_obs.clear()
        self._last_scalar_observation = None
        self._last_price_max_ts = None
        self._last_price_fps_at_max_ts.clear()
        self._last_price_dedup_dirty = True
        self._obs_max_ts = None
        self._obs_keys_at_max_ts.clear()
        self._obs_dedup_dirty = True
        self._pending_input_rows.clear()
        self._pending_input_row_keys.clear()
        self._pending_observations.clear()
        self._pending_last_price_fps.clear()

    @contextmanager
    def batch(self):
        """Commit many ``record`` calls once, using SQLite SAVEPOINTs for nested batches."""
        with self.lock:
            depth = self._batch_depth
            if depth == 0:
                self._flush_deferred_locked()
            initial_counts = (self._row_count, self._observation_count, self._last_price_payload_bytes)
            initial_sqlite_flags = (self._sqlite_has_input_rows, self._sqlite_has_observations)
            sp_name = f"market_input_batch_{depth}" if depth > 0 else None
            if depth == 0:
                if not self._connection.in_transaction:
                    self._connection.execute("BEGIN")
            else:
                if not self._connection.in_transaction:
                    self._connection.execute("BEGIN")
                self._connection.execute(f"SAVEPOINT {sp_name}")
            self._batch_depth += 1
            body_failed = False
            try:
                yield
            except BaseException:
                body_failed = True
                raise
            finally:
                self._batch_depth -= 1
                if sp_name is not None:
                    if body_failed:
                        try:
                            self._connection.execute(f"ROLLBACK TO {sp_name}")
                            self._connection.execute(f"RELEASE {sp_name}")
                        except Exception:
                            pass
                        self._reset_caches_after_rollback_locked(initial_counts, initial_sqlite_flags)
                    else:
                        try:
                            self._connection.execute(f"RELEASE {sp_name}")
                        except Exception:
                            try:
                                self._connection.execute(f"ROLLBACK TO {sp_name}")
                                self._connection.execute(f"RELEASE {sp_name}")
                            except Exception:
                                pass
                            self._reset_caches_after_rollback_locked(initial_counts, initial_sqlite_flags)
                            self.incomplete.add("capture_error")
                else:
                    if body_failed:
                        try:
                            self._connection.rollback()
                        except Exception:
                            pass
                        self._reset_caches_after_rollback_locked(initial_counts, initial_sqlite_flags)
                    else:
                        try:
                            self._connection.commit()
                        except Exception:
                            # Nothing uncommitted may survive as "already in the spool".
                            try:
                                self._connection.rollback()
                            except Exception:
                                pass
                            self._reset_caches_after_rollback_locked(initial_counts, initial_sqlite_flags)
                            self.incomplete.add("capture_error")

    def _read_records(self, table):
        # Table names are internal constants, never caller input.
        if table not in {"input_rows", "observations"}:
            raise ValueError("Unknown capture table")
        with self.lock:
            if table == "input_rows" and not self._sqlite_has_input_rows:
                snapshot = [dict(rec) for _, rec in self._pending_input_rows]
                for rec in snapshot:
                    yield rec
                return
            if table == "observations" and not self._sqlite_has_observations:
                snapshot = list(self._pending_observations)
                for _, _, item, is_lp in snapshot:
                    yield json.loads(item) if is_lp else dict(item)
                return
            self._flush_pending_to_sqlite_locked()
            cursor = self._connection.execute(f"SELECT payload FROM {table} ORDER BY rowid")
            try:
                while records := cursor.fetchmany(256):
                    for row in records:
                        yield json.loads(row[0])
            finally:
                cursor.close()

    def _encoded_identity(self, asset, quote=None):
        if type(asset) is tuple:
            raw_asset, raw_quote = asset
        else:
            raw_asset, raw_quote = asset, quote
        # Always read live identity attributes (including mutable futures multipliers and properties)
        # so in-place mutations on a reused Asset instance never serve a stale identity.
        sym = getattr(raw_asset, "symbol", raw_asset)
        at = getattr(raw_asset, "asset_type", None)
        exp = getattr(raw_asset, "expiration", None)
        strike = getattr(raw_asset, "strike", None)
        right = getattr(raw_asset, "right", None)
        mult = getattr(raw_asset, "multiplier", None)
        if raw_quote is None:
            q_key = None
        else:
            q_key = (
                getattr(raw_quote, "symbol", raw_quote),
                getattr(raw_quote, "asset_type", None),
                getattr(raw_quote, "expiration", None),
                getattr(raw_quote, "strike", None),
                getattr(raw_quote, "right", None),
                getattr(raw_quote, "multiplier", None),
            )
        key = (sym, at, exp, strike, right, mult, q_key)
        try:
            cached = self._identity_cache.get(key)
        except TypeError:
            return _encoded(asset_identity(asset, quote))
        if cached is None:
            cached = _encoded(asset_identity(asset, quote))
            if len(self._identity_cache) >= 4096:
                self._identity_cache.clear()
            self._identity_cache[key] = cached
        return cached

    def _encoded_columns_and_header(self, columns_tuple):
        cached = self._columns_cache.get(columns_tuple)
        if cached is None:
            encoded = _encoded(list(columns_tuple))
            header_digest = hashlib.sha256(('{"columns":' + encoded + ',"rows":[').encode())
            if len(self._columns_cache) >= 1024:
                self._columns_cache.clear()
            cached = (encoded, header_digest)
            self._columns_cache[columns_tuple] = cached
        return cached

    def _encoded_columns(self, columns_tuple):
        return self._encoded_columns_and_header(columns_tuple)[0]

    def _row_key_prefix(self, identity, columns_encoded, timestep_str):
        rk = (identity, columns_encoded, timestep_str)
        prefix = self._row_key_prefix_cache.get(rk)
        if prefix is None:
            prefix = (
                '{"asset":' + _encoded(identity)
                + ',"columns":' + _encoded(columns_encoded)
                + ',"timestep":' + _encoded(timestep_str)
                + ',"values":'
            )
            if len(self._row_key_prefix_cache) >= 2048:
                self._row_key_prefix_cache.clear()
            self._row_key_prefix_cache[rk] = prefix
        return prefix

    def record_slice(self, *, asset, timestep, when, base_frame, start, end, purpose, quote=None):
        """Fast path for ``record(..., frame=base_frame.iloc[start:end])`` without slicing pandas.

        Produces bit-for-bit identical rows, digests, and observations to ``record()``. Falls back
        to ``self.record(frame=base_frame.iloc[start:end])`` for non-plain frames, explicit ceilings,
        or non-incremental mode.
        """
        if (
            base_frame is None
            or not self.incremental
            or self.max_rows is not None
            or self.max_observations is not None
            or _frame_rows is not _DEFAULT_FRAME_ROWS
        ):
            sliced = None if base_frame is None else base_frame.iloc[start:end]
            return self.record(asset=asset, timestep=timestep, when=when, frame=sliced, purpose=purpose, quote=quote)
        base_len = len(base_frame)
        s, e, _ = slice(start, end).indices(base_len)
        frame_len = max(0, e - s)
        if frame_len == 0:
            return self.record(
                asset=asset, timestep=timestep, when=when, frame=base_frame.iloc[s:e], purpose=purpose, quote=quote
            )
        meta = _slice_frame_meta(base_frame)
        if meta == "unsupported_index":
            with self.lock:
                self.incomplete.add("unsupported_index")
            return
        if meta == "no_market_columns":
            with self.lock:
                self.incomplete.add("no_market_columns")
            return
        if meta is None:
            return self.record(
                asset=asset, timestep=timestep, when=when, frame=base_frame.iloc[s:e], purpose=purpose, quote=quote
            )
        (
            columns,
            columns_tuple,
            columns_encoded,
            header_digest,
            base_arrays,
            base_bit_arrays,
            dtypes_tuple,
            base_stamps,
            idx_dtype,
            timezone_name,
            idx_tz,
            fast_tz,
            _stamps_ptr_stride,
            _col_ptrs_strides_dtypes,
        ) = meta
        with self.lock:
            identity = self._encoded_identity(asset, quote)
            cached_when, observed = self._last_when_cache
            if not (cached_when is when and isinstance(when, datetime)):
                observed = when.isoformat()
                self._last_when_cache = (when, observed)
            timestep_str = timestep if type(timestep) is str else str(timestep)
            stream = (identity, timestep_str, columns_tuple, timezone_name)
            reused = None
            digest = None
            count, first, last = 0, None, None
            idx_validated = frame_len <= 1
            for state in self._prefix_states.get(stream, ()):
                span = state.overlap(
                    None,
                    base_arrays,
                    index_asi8=base_stamps,
                    index_dtype=idx_dtype,
                    frame_len=frame_len,
                    bit_arrays=base_bit_arrays,
                    dtypes_tuple=dtypes_tuple,
                    slice_start=s,
                )
                if span is not None:
                    n_matched = span[1]
                    if not idx_validated and state.is_monotonic_increasing:
                        if n_matched == frame_len:
                            idx_validated = True
                        elif n_matched == frame_len - 1:
                            if n_matched == 0 or int(base_stamps[s + n_matched]) > int(base_stamps[s + n_matched - 1]):
                                idx_validated = True
                        else:
                            tail_start = s + max(0, n_matched - 1)
                            if (base_stamps[tail_start + 1:e] > base_stamps[tail_start:e - 1]).all():
                                idx_validated = True
                    if not idx_validated:
                        return self.record(
                            asset=asset, timestep=timestep, when=when,
                            frame=base_frame.iloc[s:e], purpose=purpose, quote=quote,
                        )
                    if (
                        n_matched == frame_len
                        and self._last_frame_obs.get((stream, purpose)) == (observed, state, span)
                    ):
                        return
                    if span[0] == 0:
                        state.touched_from_zero = True
                    reaches_end = span[0] + n_matched == state.rows
                    replaces = reaches_end and frame_len >= state.rows
                    if span == (0, state.rows) and state.digest is not None:
                        digest = state.digest.copy()
                        reused = (state, span, True, True)
                    else:
                        digest = header_digest.copy()
                        origin, end_off = state.piece_bounds(*span)
                        digest.update(memoryview(state.blob)[origin:end_off])
                        reused = (state, span, replaces, False)
                    count = n_matched
                    first = state.row_iso(span[0]) or base_frame.index[s].isoformat()
                    last = state.row_iso(span[0] + count - 1) or base_frame.index[s + count - 1].isoformat()
                    break

            can_mem_obs = (
                reused is not None
                and self._deferred_commit_depth > 0
                and not self._batch_depth
                and not self._obs_dedup_dirty
                and (self._obs_max_ts is None or observed >= self._obs_max_ts)
            )
            # Case 1: all rows already covered by an existing _SeenRows state (99.9% indicator case).
            if can_mem_obs and count == frame_len:
                open_digest = digest.copy()
                digest.update(b"]}")
                frame_sha = digest.hexdigest()
                obs_key = (identity, timestep_str, columns_encoded, purpose, observed, frame_sha, count, first, last)
                need_obs = not (self._obs_max_ts == observed and obs_key in self._obs_keys_at_max_ts)
                prev_obs_len = len(self._pending_observations)
                prev_obs_count = self._observation_count
                prev_obs_max_ts = self._obs_max_ts
                prev_obs_keys = self._obs_keys_at_max_ts
                added_to_same_ts = prev_obs_max_ts == observed
                try:
                    if need_obs:
                        sequence = self._observation_count
                        obs_dict = {
                            "asset": identity, "timestep": timestep_str, "columns": columns_encoded,
                            "purpose": purpose, "observedAt": observed,
                            "frameSha256": frame_sha, "returnedRows": count,
                            "windowStart": first, "windowEnd": last, "sequence": sequence,
                        }
                        if not added_to_same_ts:
                            self._obs_max_ts = observed
                            self._obs_keys_at_max_ts = {obs_key}
                        else:
                            self._obs_keys_at_max_ts.add(obs_key)
                        self._pending_observations.append((None, sequence, obs_dict, False))
                        self._observation_count += 1
                    state, span, _, grew_from_zero = reused
                    if grew_from_zero and open_digest is not None and state.digest is None:
                        state.digest = open_digest
                    self._last_frame_obs[(stream, purpose)] = (observed, state, (span[0], frame_len))
                except BaseException:
                    del self._pending_observations[prev_obs_len:]
                    self._observation_count = prev_obs_count
                    self._obs_max_ts = prev_obs_max_ts
                    if need_obs and added_to_same_ts:
                        prev_obs_keys.discard(obs_key)
                    self._obs_keys_at_max_ts = prev_obs_keys
                    self._serialized_rows.clear()
                    self._prefix_states.clear()
                    self._last_frame_obs.clear()
                    raise
                if len(self._pending_observations) >= self.max_memory_spool_records:
                    self._flush_deferred_locked()
                return

            # Case 2: 1..64 new rows appended to the end of an existing _SeenRows state
            # (covers both native-bar m=1 AND resampled multi-minute 5m/15m/60m-on-1m runs!).
            m_new = frame_len - count
            if (
                can_mem_obs
                and not self._sqlite_has_input_rows
                and 1 <= m_new <= 64
                and frame_len <= self.max_prefix_rows
            ):
                state, span, _, grew_from_zero = reused
                k, n = span
                preserve_long_prefix = state.touched_from_zero or state.initial_rows > frame_len
                max_retained = (
                    self.max_prefix_rows
                    if preserve_long_prefix
                    else min(self.max_prefix_rows, max(4096, frame_len * 3))
                )
                if k + n == state.rows and state.rows + m_new <= max_retained:
                    # Stage ALL encoding and hashing in local lists BEFORE mutating any spool or
                    # _SeenRows state so a mid-call exception leaves zero uncommitted rows behind.
                    n_cols = len(base_arrays)
                    row_key_prefix = self._row_key_prefix(identity, columns_encoded, timestep_str)
                    sequence = self._observation_count
                    base_index = base_frame.index
                    can_skip_ser_base = not self._prefix_evicted and state.is_monotonic_increasing and state.rows > 0
                    prev_max_ts_ns = int(state.index[-1]) if can_skip_ser_base else None
                    start_pos = s + count
                    staged_rows = []
                    staged_keys_seen = set()
                    staged_state_appends = []
                    staged_cached = []
                    staged_count = count
                    staged_first = first
                    staged_last = last
                    for offset_i in range(m_new):
                        pos = start_pos + offset_i
                        ts_ns = int(base_stamps[pos])
                        skip_ser_cache = prev_max_ts_ns is not None and ts_ns > prev_max_ts_ns
                        if prev_max_ts_ns is not None and ts_ns > prev_max_ts_ns:
                            prev_max_ts_ns = ts_ns
                        if fast_tz and (ts_ns % 1_000_000_000 == 0):
                            sec = ts_ns // 1_000_000_000
                            row_iso = (
                                datetime.fromtimestamp(sec, timezone.utc).replace(tzinfo=None).isoformat()
                                if idx_tz is None
                                else datetime.fromtimestamp(sec, idx_tz).isoformat()
                            )
                        else:
                            row_iso = base_index[pos].isoformat()
                        if skip_ser_cache and n_cols == 5:
                            v0 = base_arrays[0][pos].item()
                            v1 = base_arrays[1][pos].item()
                            v2 = base_arrays[2][pos].item()
                            v3 = base_arrays[3][pos].item()
                            v4 = base_arrays[4][pos].item()
                            t0, t1, t2, t3, t4 = type(v0), type(v1), type(v2), type(v3), type(v4)
                            if (
                                (t0 is int or (t0 is float and math.isfinite(v0)))
                                and (t1 is int or (t1 is float and math.isfinite(v1)))
                                and (t2 is int or (t2 is float and math.isfinite(v2)))
                                and (t3 is int or (t3 is float and math.isfinite(v3)))
                                and (t4 is int or (t4 is float and math.isfinite(v4)))
                            ):
                                converted = (row_iso, v0, v1, v2, v3, v4)
                                encoded = f'["{row_iso}",{v0!r},{v1!r},{v2!r},{v3!r},{v4!r}]'
                            else:
                                converted = (row_iso, _scalar(v0), _scalar(v1), _scalar(v2), _scalar(v3), _scalar(v4))
                                encoded = _encoded(list(converted))
                            key = hashlib.sha256((row_key_prefix + encoded + "}").encode()).hexdigest()
                            persisted = False
                            cached = None
                        else:
                            row_vals = [arr[pos].item() for arr in base_arrays]
                            if skip_ser_cache:
                                converted = [row_iso]
                                for v in row_vals:
                                    tv = type(v)
                                    if tv is float:
                                        converted.append(v if math.isfinite(v) else (None if math.isnan(v) else str(v)))
                                    elif tv is int or tv is str or tv is bool:
                                        converted.append(v)
                                    else:
                                        converted.append(_scalar(v))
                                encoded = _encoded(converted)
                                key = hashlib.sha256((row_key_prefix + encoded + "}").encode()).hexdigest()
                                persisted = False
                                cached = None
                            else:
                                sig_vals = tuple(v.hex() if type(v) is float else (type(v), v) for v in row_vals)
                                signature = (identity, timestep_str, columns_tuple, timezone_name, ts_ns, sig_vals)
                                try:
                                    cached = self._serialized_rows.get(signature)
                                except TypeError:
                                    signature, cached = None, None
                                if cached is None:
                                    converted = [row_iso]
                                    for v in row_vals:
                                        tv = type(v)
                                        if tv is float:
                                            converted.append(v if math.isfinite(v) else (None if math.isnan(v) else str(v)))
                                        elif tv is int or tv is str or tv is bool:
                                            converted.append(v)
                                        else:
                                            converted.append(_scalar(v))
                                    encoded = _encoded(converted)
                                    key = hashlib.sha256((row_key_prefix + encoded + "}").encode()).hexdigest()
                                    cached = [converted, key, encoded, False]
                                    if signature is not None and self.max_cache_rows:
                                        self._serialized_rows[signature] = cached
                                        if len(self._serialized_rows) > self.max_cache_rows:
                                            self._serialized_rows.popitem(last=False)
                                elif signature is not None:
                                    self._serialized_rows.move_to_end(signature)
                                converted, key, encoded, persisted = cached
                                row_iso = converted[0]
                        encoded_bytes = encoded.encode()
                        if staged_count:
                            digest.update(b",")
                        digest.update(encoded_bytes)
                        if staged_first is None:
                            staged_first = row_iso
                        staged_last = row_iso
                        staged_count += 1
                        if not (persisted or key in self._pending_input_row_keys or key in staged_keys_seen):
                            if n_cols == 5:
                                record_dict = {
                                    "asset": identity, "timestep": timestep_str, "columns": columns_encoded,
                                    "rowSha256": key, "barTime": row_iso,
                                    "firstObservedAt": observed, "observedSequence": sequence,
                                    columns[0]: converted[1],
                                    columns[1]: converted[2],
                                    columns[2]: converted[3],
                                    columns[3]: converted[4],
                                    columns[4]: converted[5],
                                }
                            else:
                                record_dict = {
                                    "asset": identity, "timestep": timestep_str, "columns": columns_encoded,
                                    "rowSha256": key, "barTime": row_iso,
                                    "firstObservedAt": observed, "observedSequence": sequence,
                                }
                                for c_name, c_val in zip(columns, converted[1:]):
                                    record_dict[c_name] = c_val
                            staged_keys_seen.add(key)
                            staged_rows.append((key, record_dict))
                        if cached is not None:
                            staged_cached.append(cached)
                        staged_state_appends.append((
                            ts_ns,
                            pos,
                            encoded_bytes,
                            len(encoded_bytes),
                            digest.copy() if (grew_from_zero and offset_i == m_new - 1) else None,
                            row_iso,
                        ))
                    digest.update(b"]}")
                    frame_sha = digest.hexdigest()
                    obs_key = (
                        identity, timestep_str, columns_encoded, purpose, observed,
                        frame_sha, staged_count, staged_first, staged_last,
                    )
                    need_obs = not (self._obs_max_ts == observed and obs_key in self._obs_keys_at_max_ts)
                    obs_dict = (
                        {
                            "asset": identity, "timestep": timestep_str, "columns": columns_encoded,
                            "purpose": purpose, "observedAt": observed,
                            "frameSha256": frame_sha, "returnedRows": staged_count,
                            "windowStart": staged_first, "windowEnd": staged_last, "sequence": sequence,
                        }
                        if need_obs
                        else None
                    )
                    # Atomic in-memory commit with full rollback on any unexpected failure.
                    prev_in_len = len(self._pending_input_rows)
                    prev_obs_len = len(self._pending_observations)
                    prev_row_count = self._row_count
                    prev_obs_count = self._observation_count
                    prev_obs_max_ts = self._obs_max_ts
                    prev_obs_keys = self._obs_keys_at_max_ts
                    added_to_same_ts = prev_obs_max_ts == observed
                    added_row_keys = []
                    try:
                        for key, record_dict in staged_rows:
                            self._pending_input_row_keys.add(key)
                            added_row_keys.append(key)
                            self._pending_input_rows.append((key, record_dict))
                        self._row_count += len(staged_rows)
                        if need_obs:
                            if not added_to_same_ts:
                                self._obs_max_ts = observed
                                self._obs_keys_at_max_ts = {obs_key}
                            else:
                                self._obs_keys_at_max_ts.add(obs_key)
                            self._pending_observations.append((None, sequence, obs_dict, False))
                            self._observation_count += 1
                        for cached in staged_cached:
                            cached[3] = True
                        for ts_ns, pos, encoded_bytes, enc_len, opt_dig, row_iso in staged_state_appends:
                            state.append_one_row(
                                ts_ns,
                                base_bit_arrays,
                                pos,
                                encoded_bytes,
                                enc_len,
                                opt_dig,
                                last_iso=row_iso,
                            )
                        candidates = self._prefix_states.get(stream)
                        if candidates and candidates[0] is not state:
                            candidates = [entry for entry in candidates if entry is not state]
                            candidates.insert(0, state)
                            self._prefix_states[stream] = candidates[: self.max_prefix_states_per_stream]
                        if len(self._prefix_states) > 1:
                            self._prefix_states.move_to_end(stream)
                            if self.max_prefix_rows > 0:
                                total_rows = sum(s_entry.rows for entries in self._prefix_states.values() for s_entry in entries)
                                while total_rows > self.max_prefix_rows and len(self._prefix_states) > 1:
                                    _, evicted = self._prefix_states.popitem(last=False)
                                    self._prefix_evicted = True
                                    total_rows -= sum(s_entry.rows for s_entry in evicted)
                        self._last_frame_obs[(stream, purpose)] = (observed, state, (k, frame_len))
                    except BaseException:
                        del self._pending_input_rows[prev_in_len:]
                        for key in added_row_keys:
                            self._pending_input_row_keys.discard(key)
                        del self._pending_observations[prev_obs_len:]
                        self._row_count = prev_row_count
                        self._observation_count = prev_obs_count
                        self._obs_max_ts = prev_obs_max_ts
                        if need_obs and added_to_same_ts:
                            prev_obs_keys.discard(obs_key)
                        self._obs_keys_at_max_ts = prev_obs_keys
                        self._serialized_rows.clear()
                        self._prefix_states.clear()
                        self._last_frame_obs.clear()
                        raise
                    if (
                        len(self._pending_input_rows) >= self.max_memory_spool_records
                        or len(self._pending_observations) >= self.max_memory_spool_records
                    ):
                        self._flush_deferred_locked()
                    return
        # Fallback for first bar / multi-row / compaction / non-deferred calls: exact record() on sliced frame.
        return self.record(
            asset=asset, timestep=timestep, when=when, frame=base_frame._slice(slice(s, e)), purpose=purpose, quote=quote
        )

    def record(self, *, asset, timestep, when, frame, purpose, quote=None):
        with self.lock:
            if self.max_observations is not None and self._observation_count >= self.max_observations:
                self.incomplete.add("observation_limit")
                return
            if frame is not None and self.max_rows is not None and len(frame) > self.max_rows:
                self.incomplete.add("row_limit")
                return
            if frame is not None:
                idx = frame.index
                if not isinstance(idx, pd.DatetimeIndex):
                    self.incomplete.add("unsupported_index")
                    return
                _, columns, col_locs, columns_tuple, columns_encoded, header_digest = _columns_meta(frame.columns)
                if not frame.empty and not columns:
                    self.incomplete.add("no_market_columns")
                    return
            else:
                columns = []
                col_locs = None
                columns_tuple = ()
                columns_encoded, header_digest = self._encoded_columns_and_header(columns_tuple)
            identity = self._encoded_identity(asset, quote)
            cached_when, observed = self._last_when_cache
            if not (cached_when is when and isinstance(when, datetime)):
                observed = when.isoformat()
                self._last_when_cache = (when, observed)
            timestep_str = str(timestep)
            context = {"asset": identity, "timestep": timestep_str, "columns": columns_encoded}
            timezone_name = str(frame.index.tz) if frame is not None else ""
            digest = None
            count, first, last, added_rows = 0, None, None, 0
            sequence = self._observation_count
            stream = arrays = reused = open_digest = None
            new_encoded = []
            frame_len = len(frame) if frame is not None else 0
            idx_validated = frame_len <= 1
            if frame is not None and frame_len > 0 and self.incremental and self.max_rows is None:
                plain = _plain_arrays_with_bits(frame, columns, col_locs)
                if plain is not None:
                    arrays, bit_arrays, dtypes_tuple = plain
                    stream = (identity, timestep_str, columns_tuple, timezone_name)
                    for state in self._prefix_states.get(stream, ()):
                        span = state.overlap(
                            frame, arrays, bit_arrays=bit_arrays, dtypes_tuple=dtypes_tuple
                        )
                        if span is not None:
                            n_matched = span[1]
                            # Validate index uniqueness cheaply using already-verified state.index:
                            if not idx_validated and state.is_monotonic_increasing:
                                if n_matched == frame_len:
                                    idx_validated = True
                                elif n_matched == frame_len - 1:
                                    stamps = frame.index.asi8
                                    if n_matched == 0 or int(stamps[n_matched]) > int(stamps[n_matched - 1]):
                                        idx_validated = True
                                else:
                                    stamps = frame.index.asi8
                                    tail_start = max(0, n_matched - 1)
                                    if (stamps[tail_start + 1:] > stamps[tail_start:-1]).all():
                                        idx_validated = True
                            if not idx_validated:
                                idx = frame.index
                                if idx.is_monotonic_increasing:
                                    stamps = idx.asi8
                                    is_unique = bool((stamps[1:] > stamps[:-1]).all())
                                else:
                                    is_unique = bool(idx.is_unique)
                                if not is_unique:
                                    self.incomplete.add("unsupported_index")
                                    return
                                idx_validated = True
                            # Exact repeat of an already-committed observation on the same clock
                            # (e.g. multiple self.indicators calls on the same bar): identical rows
                            # and identical observation fingerprint would be an INSERT OR IGNORE no-op.
                            if (
                                n_matched == frame_len
                                and self._last_frame_obs.get((stream, purpose)) == (observed, state, span)
                            ):
                                return
                            if span[0] == 0:
                                state.touched_from_zero = True
                            reaches_end = sum(span) == state.rows
                            replaces = reaches_end and frame_len >= state.rows
                            # These rows are already in the committed spool; only the digest needs them.
                            if span == (0, state.rows) and state.digest is not None:
                                digest = state.digest.copy()
                                reused = (state, span, True, True)
                            else:
                                digest = header_digest.copy()
                                origin, end_off = state.piece_bounds(*span)
                                digest.update(memoryview(state.blob)[origin:end_off])
                                reused = (state, span, replaces, False)
                            count = n_matched
                            first = state.row_iso(span[0]) or frame.index[0].isoformat()
                            last = state.row_iso(span[0] + count - 1) or frame.index[count - 1].isoformat()
                            break
            if digest is None:
                digest = header_digest.copy()
            if not idx_validated:
                idx = frame.index
                if idx.is_monotonic_increasing:
                    stamps = idx.asi8
                    is_unique = bool((stamps[1:] > stamps[:-1]).all())
                else:
                    is_unique = bool(idx.is_unique)
                if not is_unique:
                    self.incomplete.add("unsupported_index")
                    return

            # PERF: inside deferred_commits() (backtest simulation loop), buffer new rows and
            # monotonically-timestamped observations in bounded memory (spilling automatically to
            # SQLite at max_memory_spool_records). This avoids per-bar SAVEPOINT/INSERT/RELEASE
            # SQLite executions and JSON encode/decode round-trips while keeping CSV & manifest
            # outputs 100% bit-identical.
            use_mem_obs_buffer = (
                self._deferred_commit_depth > 0
                and not self._batch_depth
                and not self._obs_dedup_dirty
                and self.max_rows is None
                and self.max_observations is None
                and (self._obs_max_ts is None or observed >= self._obs_max_ts)
            )
            use_mem_row_buffer = use_mem_obs_buffer and not self._sqlite_has_input_rows

            if use_mem_obs_buffer and (use_mem_row_buffer or (frame is None or count == len(frame))):
                pending_new_rows = []
                pending_cached_seen = []
                row_key_prefix = None
                if frame is not None and count < len(frame):
                    if arrays is not None and _frame_rows is _DEFAULT_FRAME_ROWS:
                        row_iter = _iter_plain_rows(frame, arrays, count)
                    else:
                        unread = frame.iloc[count:] if count else frame
                        row_iter = _frame_rows(unread, columns)
                    for index, *row in row_iter:
                        signature = (identity, timestep_str, columns_tuple, timezone_name, index.value,
                                     tuple(v.hex() if type(v) is float else (type(v), v) for v in row))
                        try:
                            cached = self._serialized_rows.get(signature)
                        except TypeError:
                            signature, cached = None, None
                        if cached is None:
                            converted = [index.isoformat(), *(_scalar(v) for v in row)]
                            encoded = _encoded(converted)
                            if row_key_prefix is None:
                                row_key_prefix = self._row_key_prefix(identity, columns_encoded, timestep_str)
                            key = hashlib.sha256((row_key_prefix + encoded + "}").encode()).hexdigest()
                            cached = [converted, key, encoded, False]
                            if signature is not None and self.max_cache_rows:
                                self._serialized_rows[signature] = cached
                                if len(self._serialized_rows) > self.max_cache_rows:
                                    self._serialized_rows.popitem(last=False)
                        elif signature is not None:
                            self._serialized_rows.move_to_end(signature)
                        converted, key, encoded, persisted = cached
                        if stream is not None:
                            new_encoded.append(encoded)
                        if count:
                            digest.update(b",")
                        digest.update(encoded.encode())
                        first = converted[0] if first is None else first
                        last = converted[0]
                        count += 1
                        if persisted or key in self._pending_input_row_keys:
                            pending_cached_seen.append(cached)
                            continue
                        record_dict = {**context, "rowSha256": key, "barTime": converted[0],
                                       "firstObservedAt": observed, "observedSequence": sequence,
                                       **dict(zip(columns, converted[1:]))}
                        pending_new_rows.append((key, record_dict, cached))
                if stream is not None:
                    open_digest = digest.copy()
                digest.update(b"]}")
                frame_sha = digest.hexdigest()
                obs_key = (identity, timestep_str, columns_encoded, purpose, observed, frame_sha, count, first, last)
                need_obs = not (self._obs_max_ts == observed and obs_key in self._obs_keys_at_max_ts)
                obs_dict = (
                    {**context, "purpose": purpose, "observedAt": observed,
                     "frameSha256": frame_sha, "returnedRows": count,
                     "windowStart": first, "windowEnd": last, "sequence": sequence}
                    if need_obs
                    else None
                )
                prev_in_len = len(self._pending_input_rows)
                prev_obs_len = len(self._pending_observations)
                prev_row_count = self._row_count
                prev_obs_count = self._observation_count
                prev_obs_max_ts = self._obs_max_ts
                prev_obs_keys = self._obs_keys_at_max_ts
                added_to_same_ts = prev_obs_max_ts == observed
                added_row_keys = []
                try:
                    inserted = 0
                    if need_obs:
                        if not added_to_same_ts:
                            self._obs_max_ts = observed
                            self._obs_keys_at_max_ts = {obs_key}
                        else:
                            self._obs_keys_at_max_ts.add(obs_key)
                        self._pending_observations.append((None, sequence, obs_dict, False))
                        inserted = 1
                    for key, record_dict, cached in pending_new_rows:
                        if key not in self._pending_input_row_keys:
                            self._pending_input_row_keys.add(key)
                            added_row_keys.append(key)
                            self._pending_input_rows.append((key, record_dict))
                            added_rows += 1
                        cached[3] = True
                    for cached in pending_cached_seen:
                        cached[3] = True
                    self._row_count += added_rows
                    self._observation_count += inserted
                    if stream is not None:
                        remembered = self._remember_rows(
                            stream, frame, arrays, reused, new_encoded, open_digest, first_iso=first, last_iso=last
                        )
                        if remembered is not None:
                            self._last_frame_obs[(stream, purpose)] = (observed, remembered[0], remembered[1])
                except BaseException:
                    del self._pending_input_rows[prev_in_len:]
                    for key in added_row_keys:
                        self._pending_input_row_keys.discard(key)
                    del self._pending_observations[prev_obs_len:]
                    self._row_count = prev_row_count
                    self._observation_count = prev_obs_count
                    self._obs_max_ts = prev_obs_max_ts
                    if need_obs and added_to_same_ts:
                        prev_obs_keys.discard(obs_key)
                    self._obs_keys_at_max_ts = prev_obs_keys
                    self._serialized_rows.clear()
                    self._prefix_states.clear()
                    self._last_frame_obs.clear()
                    raise
                if (
                    len(self._pending_input_rows) >= self.max_memory_spool_records
                    or len(self._pending_observations) >= self.max_memory_spool_records
                ):
                    self._flush_deferred_locked()
                return

            self._flush_pending_to_sqlite_locked()
            try:
                with self._transaction():
                    if frame is not None:
                        row_key_prefix = None
                        if arrays is not None and _frame_rows is _DEFAULT_FRAME_ROWS:
                            row_iter = _iter_plain_rows(frame, arrays, count)
                        else:
                            unread = frame.iloc[count:] if count else frame
                            row_iter = _frame_rows(unread, columns)
                        for index, *row in row_iter:
                            signature = (identity, timestep_str, columns_tuple, timezone_name, index.value,
                                         tuple(v.hex() if type(v) is float else (type(v), v) for v in row))
                            try:
                                cached = self._serialized_rows.get(signature)
                            except TypeError:
                                signature, cached = None, None
                            if cached is None:
                                converted = [index.isoformat(), *(_scalar(v) for v in row)]
                                encoded = _encoded(converted)
                                if row_key_prefix is None:
                                    # Keys of {**context, "values": converted} in sorted order:
                                    # asset, columns, timestep, values — bit-identical to _encoded(...)
                                    row_key_prefix = (
                                        '{"asset":' + _encoded(identity)
                                        + ',"columns":' + _encoded(columns_encoded)
                                        + ',"timestep":' + _encoded(timestep_str)
                                        + ',"values":'
                                    )
                                key = hashlib.sha256((row_key_prefix + encoded + "}").encode()).hexdigest()
                                cached = [converted, key, encoded, False]
                                if signature is not None and self.max_cache_rows:
                                    self._serialized_rows[signature] = cached
                                    if len(self._serialized_rows) > self.max_cache_rows:
                                        self._serialized_rows.popitem(last=False)
                            elif signature is not None:
                                self._serialized_rows.move_to_end(signature)
                            converted, key, encoded, persisted = cached
                            if stream is not None:
                                new_encoded.append(encoded)
                            if count:
                                digest.update(b",")
                            digest.update(encoded.encode())
                            first = converted[0] if first is None else first
                            last = converted[0]
                            count += 1
                            if persisted:
                                continue  # This bounded cache entry already exists in the committed spool.
                            if self.max_rows is not None and self._row_count + added_rows >= self.max_rows:
                                exists = self._connection.execute(
                                    "SELECT 1 FROM input_rows WHERE fingerprint = ?", (key,)
                                ).fetchone()
                                if exists is None:
                                    self.incomplete.add("row_limit")
                                else:
                                    cached[3] = True
                                continue
                            record = {**context, "rowSha256": key, "barTime": converted[0],
                                      "firstObservedAt": observed, "observedSequence": sequence,
                                      **dict(zip(columns, converted[1:]))}
                            cursor = self._connection.execute(
                                "INSERT OR IGNORE INTO input_rows (fingerprint, payload) VALUES (?, ?)",
                                (key, _encoded(record)),
                            )
                            self._sqlite_has_input_rows = True
                            added_rows += cursor.rowcount
                            cached[3] = True
                    if stream is not None:
                        open_digest = digest.copy()
                    digest.update(b"]}")
                    frame_sha = digest.hexdigest()
                    observation = {**context, "purpose": purpose, "observedAt": observed,
                                   "frameSha256": frame_sha, "returnedRows": count,
                                   "windowStart": first, "windowEnd": last}
                    inserted = self._connection.execute(
                        "INSERT OR IGNORE INTO observations (fingerprint, sequence, payload) VALUES (?, ?, ?)",
                        (_encoded(observation), sequence, _encoded({**observation, "sequence": sequence})),
                    ).rowcount
                    self._sqlite_has_observations = True
                    remembered = None
                    if stream is not None:
                        remembered = self._remember_rows(
                            stream, frame, arrays, reused, new_encoded, open_digest, first_iso=first, last_iso=last
                        )
            except BaseException:
                # An uncommitted row or post-insert cache failure must not survive as persisted.
                self._serialized_rows.clear()
                self._prefix_states.clear()
                self._last_frame_obs.clear()
                raise
            self._row_count += added_rows
            self._observation_count += inserted
            if inserted:
                obs_key = (identity, timestep_str, columns_encoded, purpose, observed, frame_sha, count, first, last)
                if self._obs_max_ts is None or observed > self._obs_max_ts:
                    self._obs_max_ts = observed
                    self._obs_keys_at_max_ts = {obs_key}
                elif observed == self._obs_max_ts:
                    self._obs_keys_at_max_ts.add(obs_key)
            if remembered is not None:
                self._last_frame_obs[(stream, purpose)] = (observed, remembered[0], remembered[1])

    def record_last_price(self, *, asset, quote, exchange, when, value, unavailable_reason=None):
        """Record a literal API return, never a historical bar or a price fetch."""
        value_type = type(value).__name__
        scalar = value.item() if isinstance(value, np.generic) else value
        reason = unavailable_reason
        if scalar is None:
            literal, reason = None, reason or "returned_none"
        elif isinstance(scalar, Decimal):
            literal = str(scalar)  # Keep decimal precision and scale.
            if not scalar.is_finite():
                reason = reason or "non_finite"
        elif isinstance(scalar, float) and not math.isfinite(scalar):
            literal, reason = str(scalar), reason or "non_finite"
        elif isinstance(scalar, (str, int, float, bool)):
            literal = scalar
        else:
            literal, reason = None, reason or "unsupported_scalar"
        with self.lock:
            cached_when, when_iso = self._last_when_cache
            if not (cached_when is when and isinstance(when, datetime)):
                when_iso = when.isoformat()
                self._last_when_cache = (when, when_iso)
            observation = {"asset": self._encoded_identity(asset, quote),
                           "timestep": "", "columns": "[]", "purpose": "last_price",
                           "method": "get_last_price", "observedAt": when_iso,
                           "exchange": exchange, "value": literal, "valueType": value_type,
                           "unavailableReason": reason}
            fingerprint = _encoded(observation)
            # A cached same-clock read adds no new observation or disk write.
            if fingerprint == self._last_scalar_observation:
                return
            if self._last_price_max_ts == when_iso and fingerprint in self._last_price_fps_at_max_ts:
                self._last_scalar_observation = fingerprint
                return
            if fingerprint in self._pending_last_price_fps:
                self._last_scalar_observation = fingerprint
                return
            sequence = self._observation_count
            payload = _encoded({**observation, "sequence": sequence})
            payload_bytes = len(payload.encode("utf-8"))
            limit_reason = None
            if self.max_observations is not None and self._observation_count >= self.max_observations:
                limit_reason = "observation_limit"
            elif self._last_price_payload_bytes + payload_bytes > self.max_last_price_bytes:
                limit_reason = "last_price_byte_limit"
            if limit_reason:
                self._flush_pending_last_price_locked()
                # An already-recorded same-time return is not omitted evidence.
                if self._connection.execute(
                    "SELECT 1 FROM observations WHERE fingerprint = ?", (fingerprint,)
                ).fetchone():
                    self._last_scalar_observation = fingerprint
                    return
                self.incomplete.add(limit_reason)
                return
            # PERF: inside deferred_commits(), buffer monotonically-timestamped scalar
            # observations and insert via executemany() in chunks of 4,096 instead of running
            # SAVEPOINT + INSERT + RELEASE (3 SQLite executions) on every single get_last_price().
            if (
                self._deferred_commit_depth
                and not self._batch_depth
                and not self._last_price_dedup_dirty
                and (self._last_price_max_ts is None or when_iso >= self._last_price_max_ts)
            ):
                if self._last_price_max_ts != when_iso:
                    self._last_price_max_ts = when_iso
                    self._last_price_fps_at_max_ts = {fingerprint}
                else:
                    self._last_price_fps_at_max_ts.add(fingerprint)
                self._pending_observations.append((fingerprint, sequence, payload, True))
                self._pending_last_price_fps.add(fingerprint)
                self._observation_count += 1
                self._last_price_payload_bytes += payload_bytes
                self._last_scalar_observation = fingerprint
                if len(self._pending_observations) >= self.max_memory_spool_records:
                    self._flush_deferred_locked()
                return
            self._flush_pending_to_sqlite_locked()
            with self._transaction():
                inserted = self._connection.execute(
                    "INSERT OR IGNORE INTO observations (fingerprint, sequence, payload) VALUES (?, ?, ?)",
                    (fingerprint, sequence, payload),
                ).rowcount
                self._sqlite_has_observations = True
            self._observation_count += inserted
            self._last_price_payload_bytes += payload_bytes * inserted
            self._last_scalar_observation = fingerprint
            if inserted:
                if self._last_price_max_ts is None or when_iso > self._last_price_max_ts:
                    self._last_price_max_ts = when_iso
                    self._last_price_fps_at_max_ts = {fingerprint}
                elif when_iso == self._last_price_max_ts:
                    self._last_price_fps_at_max_ts.add(fingerprint)

    def _remember_rows(self, stream, frame, arrays, reused, new_encoded, open_digest, *, first_iso=None, last_iso=None):
        frame_len = len(frame)
        if reused is not None and not new_encoded:
            state, span, _, grew_from_zero = reused
            if grew_from_zero and open_digest is not None and state.digest is None:
                state.digest = open_digest
            candidates = self._prefix_states.get(stream)
            if candidates:
                if candidates[0] is not state:
                    candidates = [entry for entry in candidates if entry is not state]
                    candidates.insert(0, state)
                    self._prefix_states[stream] = candidates[: self.max_prefix_states_per_stream]
                self._prefix_states.move_to_end(stream)
            return (state, (span[0], frame_len))
        candidates = self._prefix_states.pop(stream, [])
        if frame_len > self.max_prefix_rows:
            if candidates:
                self._prefix_states[stream] = candidates
            return None
        if len(new_encoded) == 1:
            one_text = new_encoded[0]
            lengths = np.array((len(one_text),), dtype=np.int64)
            added = one_text.encode()
        else:
            lengths = np.fromiter((len(text) for text in new_encoded), dtype=np.int64, count=len(new_encoded))
            added = ",".join(new_encoded).encode()  # json.dumps output is ASCII: one byte per character
        active_state = None
        active_span = (0, frame_len)
        if reused is not None:
            state, span, replaces, grew_from_zero = reused
            k, n = span
            m = len(new_encoded)
            reaches_end = k + n == state.rows
            # Amortized in-place append: when a sliding or growing window reaches the end of an
            # existing state, append only the new tail rows without slicing/copying the full buffer
            # on every tick. Never let a shorter tail window (e.g. 200-bar get_historical_prices)
            # compact/evict a full-history prefix state (e.g. self.indicators reading 0..N).
            preserve_long_prefix = state.touched_from_zero or state.initial_rows > frame_len
            max_retained = (
                self.max_prefix_rows
                if preserve_long_prefix
                else min(self.max_prefix_rows, max(4096, frame_len * 3))
            )
            if reaches_end and state.rows + m <= max_retained:
                if m > 0:
                    state.append_rows(
                        frame.index.asi8[n:],
                        [_bits(a)[n:] for a in arrays],
                        added,
                        lengths,
                        open_digest if grew_from_zero else None,
                        last_iso=last_iso,
                    )
                candidates = [entry for entry in candidates if entry is not state]
                candidates.insert(0, state)
                active_state = state
                active_span = (k, frame_len)
            elif m == 0:
                # Exact sub-slice already stored inside `state`; no need to duplicate or rewrite it.
                candidates = [entry for entry in candidates if entry is not state]
                candidates.insert(0, state)
                active_state = state
                active_span = (k, frame_len)
            else:
                blob, starts, ends = state.piece(*span)
                if replaces or (reaches_end and not preserve_long_prefix):
                    candidates = [entry for entry in candidates if entry is not state]
                if added:
                    offset = len(blob) + 1 if blob else 0
                    if blob:
                        blob.append(44)  # b","
                        blob.extend(added)
                    else:
                        blob = bytearray(added)
                    new_starts = offset + np.concatenate(([0], np.cumsum(lengths[:-1] + 1))).astype(np.int64)
                    starts = np.concatenate((starts, new_starts))
                    ends = np.concatenate((ends, new_starts + lengths))
                active_state = _SeenRows(
                    frame, arrays, blob, starts, ends, open_digest, first_iso=first_iso, last_iso=last_iso
                )
                candidates.insert(0, active_state)
        else:
            blob = bytearray(added) if added else bytearray()
            if added:
                starts = np.concatenate(([0], np.cumsum(lengths[:-1] + 1))).astype(np.int64)
                ends = starts + lengths
            else:
                starts = np.empty(0, np.int64)
                ends = np.empty(0, np.int64)
            active_state = _SeenRows(
                frame, arrays, blob, starts, ends, open_digest, first_iso=first_iso, last_iso=last_iso
            )
            candidates.insert(0, active_state)
        states = self._prefix_states
        states[stream] = candidates[: self.max_prefix_states_per_stream]
        total = sum(state.rows for entries in states.values() for state in entries)
        while len(states) > self.max_prefix_states or total > self.max_prefix_rows:
            dropped_stream, dropped = states.popitem(last=False)
            total -= sum(state.rows for state in dropped)
            for obs_key in [k for k in self._last_frame_obs if k[0] == dropped_stream]:
                self._last_frame_obs.pop(obs_key, None)
        return (active_state, active_span) if active_state is not None else None


@contextmanager
def market_input_deferred_commits(source):
    """Defer SQLite commits for a backtest run without holding the recorder lock across yield."""
    recorder = getattr(source, "_market_input_evidence", None)
    try:
        if recorder is None:
            recorder = MarketInputEvidence()
            source._market_input_evidence = recorder
        ctx = recorder.deferred_commits()
        ctx.__enter__()
    except Exception:
        yield
        return
    try:
        yield
    finally:
        try:
            ctx.__exit__(None, None, None)
        except Exception:
            with recorder.lock:
                recorder.incomplete.add("capture_error")


@contextmanager
def market_input_batch(source):
    """Group the ``record_market_input`` calls of one grouped history request into one commit."""
    recorder = getattr(source, "_market_input_evidence", None)
    try:
        if recorder is None:
            recorder = MarketInputEvidence()
            source._market_input_evidence = recorder
        batch = recorder.batch()
        batch.__enter__()
    except Exception:
        yield
        return
    try:
        yield
    finally:
        try:
            batch.__exit__(None, None, None)
        except Exception:
            with recorder.lock:
                recorder.incomplete.add("capture_error")


def _record_capture_error(source, recorder):
    # A failed recording attempt may precede creation of a usable spool.
    try:
        source._market_input_evidence_capture_error = True
    except Exception:
        pass  # Recording must not change the caller's actual input or return value.
    if recorder is not None:
        with recorder.lock:
            recorder.incomplete.add("capture_error")


def record_market_input(*, source, asset, timestep, when, frame, purpose, quote=None):
    recorder = getattr(source, "_market_input_evidence", None)
    try:
        if recorder is None:
            recorder = MarketInputEvidence()
            source._market_input_evidence = recorder
        recorder.record(asset=asset, timestep=timestep, when=when, frame=frame,
                        purpose=purpose, quote=quote)
    except Exception:
        _record_capture_error(source, recorder)


_DEFAULT_RECORD_MARKET_INPUT = record_market_input


def record_market_input_slice(*, source, asset, timestep, when, base_frame, start, end, purpose, quote=None):
    recorder = getattr(source, "_market_input_evidence", None)
    try:
        if recorder is None:
            recorder = MarketInputEvidence()
            source._market_input_evidence = recorder
        recorder.record_slice(
            asset=asset, timestep=timestep, when=when,
            base_frame=base_frame, start=start, end=end,
            purpose=purpose, quote=quote,
        )
    except Exception:
        _record_capture_error(source, recorder)


def record_last_price_input(*, source, asset, quote, exchange, when, value, unavailable_reason=None):
    recorder = getattr(source, "_market_input_evidence", None)
    try:
        if recorder is None:
            recorder = MarketInputEvidence()
            source._market_input_evidence = recorder
        recorder.record_last_price(asset=asset, quote=quote, exchange=exchange, when=when,
                                   value=value, unavailable_reason=unavailable_reason)
    except Exception:
        _record_capture_error(source, recorder)


def _write_csv(path, fields, rows):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", newline="", encoding="utf-8", dir=path.parent,
                                         prefix=path.name + ".", suffix=".tmp", delete=False) as handle:
            temporary = Path(handle.name)
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return {"bytes": path.stat().st_size, "sha256": digest.hexdigest()}


def write_market_input_evidence(source, directory, *, prefix="", finalize=False):
    recorder = getattr(source, "_market_input_evidence", None)
    if recorder is None:
        return
    try:
        if prefix not in {"", "option_"}:
            raise ValueError("Unsupported input artifact prefix")
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        with recorder.lock:
            can_stream_memory = (
                finalize
                and not recorder._batch_depth
                and not recorder._sqlite_has_input_rows
                and not recorder._sqlite_has_observations
                and not recorder._connection.in_transaction
                and recorder._deferred_pending_writes == 0
            )
            if not can_stream_memory and not recorder._batch_depth:
                recorder._flush_deferred_locked()
            if getattr(source, "_market_input_evidence_capture_error", False) is True:
                recorder.incomplete.add("capture_error")
            manifest_path = directory / (prefix + "market_input_manifest.json")
            manifest_path.unlink(missing_ok=True)  # A failed replacement is never an old complete snapshot.
            context_fields = ["asset", "timestep", "columns"]
            files = {}
            if can_stream_memory:
                rows_iter = (rec for _, rec in recorder._pending_input_rows)
                obs_iter = (
                    json.loads(item) if is_lp else item
                    for _, _, item, is_lp in recorder._pending_observations
                )
            else:
                rows_iter = recorder.rows.values()
                obs_iter = iter(recorder.observations)
            records = (
                ("market_inputs.csv", context_fields + ["rowSha256", "barTime", "firstObservedAt", "observedSequence"]
                 + sorted(MARKET_COLUMNS), rows_iter, len(recorder.rows)),
                ("market_input_observations.csv", context_fields + ["purpose", "observedAt", "frameSha256", "returnedRows",
                 "windowStart", "windowEnd", "sequence", "method", "exchange", "value", "valueType",
                 "unavailableReason"], obs_iter, len(recorder.observations)),
            )
            for name, fields, rows, count in records:
                name = prefix + name
                files[name] = {"rows": count, **_write_csv(directory / name, fields, rows)}
            manifest = {"schemaVersion": 1, "producer": "lumibot-framework",
                        "scope": ("Observed history and indicator frames and literal get_last_price returns; "
                                  "last-price returns are not exchange quotes or broker fills. "
                                  "Raw custom data accesses are not captured."),
                        "complete": not recorder.incomplete, "incompleteReasons": sorted(recorder.incomplete),
                        "rowLimit": recorder.max_rows, "observationLimit": recorder.max_observations,
                        "lastPriceByteLimit": recorder.max_last_price_bytes,
                        "lastPricePayloadBytes": recorder._last_price_payload_bytes,
                        "serializationCacheLimit": recorder.max_cache_rows, "storage": "disk-spool",
                        "files": files}
            manifest_path.write_text(_encoded(manifest) + "\n", encoding="utf-8")
    finally:
        if finalize:
            recorder.close()
