"""Streaming observations of actual framework inputs, independent of strategy charts.

This recorder neither fetches data nor changes simulation decisions. It preserves
market columns and observed times, including missing or future rows if an API
actually returned them. Its manifest states the scope and any incomplete capture.
"""
from __future__ import annotations

import csv
from datetime import datetime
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


def _plain_arrays(frame, columns):
    """The numpy arrays ``_frame_rows`` reads directly, or None when it would use itertuples.

    Object columns are excluded too: comparing them element by element is not cheaper than
    serializing them.
    """
    if not columns or not frame.columns.is_unique:
        return None
    arrays = []
    for array in _column_raw_values(frame, columns):
        if not isinstance(array, np.ndarray) or array.dtype.kind not in "biuf":
            return None
        arrays.append(array)
    return arrays


def _bits(array):
    """Exact identity view: floats compare by bit pattern, so -0.0, 0.0 and NaN stay distinct."""
    if array.dtype.kind == "f":
        return array.view(f"u{array.dtype.itemsize}")
    return array


class _SeenRows:
    """Rows one stream already serialized and committed, kept as compact bytes.

    ``blob`` is the comma-joined encoded rows exactly as they enter a frame digest;
    ``starts``/``ends`` locate each row in it. Values are compared by bit pattern before any
    row is reused, so a reused row is the same row, byte for byte.
    """

    __slots__ = (
        "rows",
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

    def __init__(self, frame, arrays, blob, starts, ends, digest, first_iso=None, last_iso=None):
        n = len(frame)
        self.rows = n
        self.index_dtype = frame.index.dtype
        self._index_buf = frame.index.asi8.copy()
        self.index = self._index_buf[:n]
        self.dtypes = tuple(array.dtype for array in arrays)
        self._array_bufs = [_bits(array).copy() for array in arrays]
        self.arrays = [buf[:n] for buf in self._array_bufs]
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
        self.arrays = [buf[:new_total] for buf in self._array_bufs]
        self.starts = self._starts_buf[:new_total]
        self.ends = self._ends_buf[:new_total]
        self.digest = digest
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

    def overlap(self, frame, arrays):
        """``(k, n)``: frame rows ``[0, n)`` equal this stream's rows ``[k, k + n)``, else None.

        The overlap reaches the end of the frame or the end of the stored rows, so every frame
        row after it is new to this stream.
        """
        if frame.index.dtype != self.index_dtype or self.dtypes != tuple(array.dtype for array in arrays):
            return None
        index = frame.index.asi8
        k = int(np.searchsorted(self.index, index[0]))
        if k >= self.rows or self.index[k] != index[0]:
            return None
        n = min(self.rows - k, len(frame))
        if not np.array_equal(index[:n], self.index[k:k + n]):
            return None
        if not all(np.array_equal(_bits(array)[:n], stored[k:k + n]) for array, stored in zip(arrays, self.arrays)):
            return None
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
            self.recorder._flush_pending_last_price_locked()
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
        self._pending_last_price_rows = []
        self._pending_last_price_fps = set()
        self._last_price_max_ts = None
        self._last_price_fps_at_max_ts = set()
        self._last_price_dedup_dirty = False
        self._last_when_cache = (None, None)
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

    def _flush_pending_last_price_locked(self):
        rows = self._pending_last_price_rows
        if not rows:
            return
        if not self._connection.in_transaction:
            self._connection.execute("BEGIN")
        self._connection.executemany(
            "INSERT OR IGNORE INTO observations (fingerprint, sequence, payload) VALUES (?, ?, ?)",
            rows,
        )
        self._deferred_pending_writes += len(rows)
        rows.clear()
        self._pending_last_price_fps.clear()

    def _flush_deferred_locked(self):
        if self._pending_last_price_rows or self._deferred_pending_writes or self._connection.in_transaction:
            try:
                self._flush_pending_last_price_locked()
                self._connection.commit()
            except Exception:
                self._connection.rollback()
                self._pending_last_price_rows.clear()
                self._pending_last_price_fps.clear()
                self._serialized_rows.clear()
                self._prefix_states.clear()
                self._last_frame_obs.clear()
                self._last_scalar_observation = None
                self._last_price_max_ts = None
                self._last_price_fps_at_max_ts.clear()
                self._last_price_dedup_dirty = True
                try:
                    self._row_count = self._connection.execute("SELECT COUNT(*) FROM input_rows").fetchone()[0]
                    self._observation_count = self._connection.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
                    self._last_price_payload_bytes = self._connection.execute(
                        "SELECT COALESCE(SUM(LENGTH(CAST(payload AS BLOB))), 0) FROM observations "
                        "WHERE json_extract(payload, '$.purpose') = 'last_price'"
                    ).fetchone()[0]
                except Exception:
                    pass
                self.incomplete.add("capture_error")
            finally:
                self._deferred_pending_writes = 0

    def close(self):
        with self.lock:
            if not self._batch_depth:
                self._flush_deferred_locked()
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
                if not self._deferred_commit_depth and not self._batch_depth:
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

    @contextmanager
    def batch(self):
        """Commit many ``record`` calls once.

        A grouped history call records one observation per asset. One commit per asset was
        most of a 500-stock scan's time; the records and their order are unchanged.
        """
        with self.lock:
            if not self._batch_depth and self._deferred_commit_depth:
                self._flush_deferred_locked()
            else:
                self._flush_pending_last_price_locked()
            initial_counts = self._row_count, self._observation_count, self._last_price_payload_bytes
            if not self._batch_depth and not self._connection.in_transaction:
                self._connection.execute("BEGIN")
            self._batch_depth += 1
            try:
                yield
            finally:
                self._batch_depth -= 1
                if not self._batch_depth:
                    try:
                        self._connection.commit()
                    except Exception:
                        # Nothing uncommitted may survive as "already in the spool".
                        self._connection.rollback()
                        self._row_count, self._observation_count, self._last_price_payload_bytes = initial_counts
                        self._serialized_rows.clear()
                        self._prefix_states.clear()
                        self._last_frame_obs.clear()
                        self._last_scalar_observation = None
                        self._last_price_max_ts = None
                        self._last_price_fps_at_max_ts.clear()
                        self._last_price_dedup_dirty = True
                        self._pending_last_price_rows.clear()
                        self._pending_last_price_fps.clear()
                        self.incomplete.add("capture_error")

    def _read_records(self, table):
        # Table names are internal constants, never caller input.
        if table not in {"input_rows", "observations"}:
            raise ValueError("Unknown capture table")
        with self.lock:
            self._flush_pending_last_price_locked()
            cursor = self._connection.execute(f"SELECT payload FROM {table} ORDER BY rowid")
            try:
                while records := cursor.fetchmany(256):
                    for row in records:
                        yield json.loads(row[0])
            finally:
                cursor.close()

    def _encoded_identity(self, asset, quote=None):
        raw_asset, raw_quote = asset if isinstance(asset, tuple) else (asset, quote)
        key = (
            getattr(raw_asset, "symbol", raw_asset),
            getattr(raw_asset, "asset_type", None),
            getattr(raw_asset, "expiration", None),
            getattr(raw_asset, "strike", None),
            getattr(raw_asset, "right", None),
            getattr(raw_asset, "multiplier", None),
            None if raw_quote is None else (
                getattr(raw_quote, "symbol", raw_quote),
                getattr(raw_quote, "asset_type", None),
            ),
        )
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

    def _encoded_columns(self, columns_tuple):
        cached = self._columns_cache.get(columns_tuple)
        if cached is None:
            cached = _encoded(list(columns_tuple))
            if len(self._columns_cache) >= 1024:
                self._columns_cache.clear()
            self._columns_cache[columns_tuple] = cached
        return cached

    def record(self, *, asset, timestep, when, frame, purpose, quote=None):
        with self.lock:
            self._flush_pending_last_price_locked()
            if self.max_observations is not None and self._observation_count >= self.max_observations:
                self.incomplete.add("observation_limit")
                return
            if frame is not None and self.max_rows is not None and len(frame) > self.max_rows:
                self.incomplete.add("row_limit")
                return
            columns = [c for c in frame.columns if c in MARKET_COLUMNS] if frame is not None else []
            if frame is not None:
                idx = frame.index
                if not isinstance(idx, pd.DatetimeIndex):
                    self.incomplete.add("unsupported_index")
                    return
                # PERF: DatetimeIndex.is_unique builds a pandas hash table on every bar.
                # For sorted bar frames, checking strictly increasing int64 timestamps is ~50x faster.
                n_idx = len(idx)
                if n_idx > 1:
                    if idx.is_monotonic_increasing:
                        stamps = idx.asi8
                        is_unique = bool((stamps[1:] > stamps[:-1]).all())
                    else:
                        is_unique = bool(idx.is_unique)
                    if not is_unique:
                        self.incomplete.add("unsupported_index")
                        return
            if frame is not None and not frame.empty and not columns:
                self.incomplete.add("no_market_columns")
                return
            identity = self._encoded_identity(asset, quote)
            observed = when.isoformat()
            columns_tuple = tuple(columns)
            columns_encoded = self._encoded_columns(columns_tuple)
            timestep_str = str(timestep)
            context = {"asset": identity, "timestep": timestep_str, "columns": columns_encoded}
            timezone_name = str(frame.index.tz) if frame is not None else ""
            digest = hashlib.sha256(('{"columns":' + columns_encoded + ',"rows":[').encode())
            count, first, last, added_rows = 0, None, None, 0
            sequence = self._observation_count
            stream = arrays = reused = open_digest = None
            new_encoded = []
            if frame is not None and not frame.empty and self.incremental and self.max_rows is None:
                arrays = _plain_arrays(frame, columns)
                if arrays is not None:
                    stream = (identity, timestep_str, columns_tuple, timezone_name)
                    for state in self._prefix_states.get(stream, ()):
                        span = state.overlap(frame, arrays)
                        if span is not None:
                            # Exact repeat of an already-committed observation on the same clock
                            # (e.g. multiple self.indicators calls on the same bar): identical rows
                            # and identical observation fingerprint would be an INSERT OR IGNORE no-op.
                            if (
                                span[1] == len(frame)
                                and self._last_frame_obs.get((stream, purpose)) == (observed, state, span)
                            ):
                                return
                            reaches_end = sum(span) == state.rows
                            replaces = reaches_end and len(frame) >= state.rows
                            # These rows are already in the committed spool; only the digest needs them.
                            if span == (0, state.rows) and state.digest is not None:
                                digest = state.digest.copy()
                                reused = (state, span, True, True)
                            else:
                                origin, end_off = state.piece_bounds(*span)
                                digest.update(memoryview(state.blob)[origin:end_off])
                                reused = (state, span, replaces, False)
                            count = span[1]
                            first = state.row_iso(span[0]) or frame.index[0].isoformat()
                            last = state.row_iso(span[0] + count - 1) or frame.index[count - 1].isoformat()
                            break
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
                            digest.update(("," if count else "").encode())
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
                            added_rows += cursor.rowcount
                            cached[3] = True
                    if stream is not None:
                        open_digest = digest.copy()
                    digest.update(b"]}")
                    observation = {**context, "purpose": purpose, "observedAt": observed,
                                   "frameSha256": digest.hexdigest(), "returnedRows": count,
                                   "windowStart": first, "windowEnd": last}
                    inserted = self._connection.execute(
                        "INSERT OR IGNORE INTO observations (fingerprint, sequence, payload) VALUES (?, ?, ?)",
                        (_encoded(observation), sequence, _encoded({**observation, "sequence": sequence})),
                    ).rowcount
            except Exception:
                # An uncommitted row must not survive as a persisted cache hit.
                self._serialized_rows.clear()
                raise
            self._row_count += added_rows
            self._observation_count += inserted
            if stream is not None:
                remembered = self._remember_rows(
                    stream, frame, arrays, reused, new_encoded, open_digest, first_iso=first, last_iso=last
                )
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
                self._pending_last_price_rows.append((fingerprint, sequence, payload))
                self._pending_last_price_fps.add(fingerprint)
                self._observation_count += 1
                self._last_price_payload_bytes += payload_bytes
                self._last_scalar_observation = fingerprint
                if len(self._pending_last_price_rows) >= 4096:
                    self._flush_deferred_locked()
                return
            self._flush_pending_last_price_locked()
            with self._transaction():
                inserted = self._connection.execute(
                    "INSERT OR IGNORE INTO observations (fingerprint, sequence, payload) VALUES (?, ?, ?)",
                    (fingerprint, sequence, payload),
                ).rowcount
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
        candidates = self._prefix_states.pop(stream, [])
        if len(frame) > self.max_prefix_rows:
            if candidates:
                self._prefix_states[stream] = candidates
            return None
        lengths = np.fromiter((len(text) for text in new_encoded), dtype=np.int64, count=len(new_encoded))
        added = ",".join(new_encoded).encode()  # json.dumps output is ASCII: one byte per character
        active_state = None
        active_span = (0, len(frame))
        if reused is not None:
            state, span, replaces, grew_from_zero = reused
            k, n = span
            m = len(new_encoded)
            reaches_end = k + n == state.rows
            # Amortized in-place append: when a sliding or growing window reaches the end of an
            # existing state, append only the new tail rows without slicing/copying the full buffer
            # on every tick. Compact once the dropped prefix exceeds ~2x window size.
            max_retained = min(self.max_prefix_rows, max(4096, len(frame) * 3))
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
                active_span = (k, len(frame))
            elif m == 0:
                # Exact sub-slice already stored inside `state`; no need to duplicate or rewrite it.
                candidates = [entry for entry in candidates if entry is not state]
                candidates.insert(0, state)
                active_state = state
                active_span = (k, len(frame))
            else:
                blob, starts, ends = state.piece(*span)
                if replaces or reaches_end:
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
            if not recorder._batch_depth:
                recorder._flush_deferred_locked()
            if getattr(source, "_market_input_evidence_capture_error", False) is True:
                recorder.incomplete.add("capture_error")
            manifest_path = directory / (prefix + "market_input_manifest.json")
            manifest_path.unlink(missing_ok=True)  # A failed replacement is never an old complete snapshot.
            context_fields = ["asset", "timestep", "columns"]
            files = {}
            records = (
                ("market_inputs.csv", context_fields + ["rowSha256", "barTime", "firstObservedAt", "observedSequence"]
                 + sorted(MARKET_COLUMNS), recorder.rows.values(), len(recorder.rows)),
                ("market_input_observations.csv", context_fields + ["purpose", "observedAt", "frameSha256", "returnedRows",
                 "windowStart", "windowEnd", "sequence", "method", "exchange", "value", "valueType",
                 "unavailableReason"], iter(recorder.observations), len(recorder.observations)),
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
