"""Per-strategy technical indicator accessor.

Usage inside a Strategy::

    # Built-in pandas-ta-classic passthrough (~130 indicators available)
    sma200 = self.indicators.sma(asset, length=200)           # float
    rsi14  = self.indicators.rsi(asset, length=14)            # float
    bb     = self.indicators.bbands(asset, length=20, std=2)  # IndicatorRow
    print(bb.BBL_20_2_0, bb.BBM_20_2_0, bb.BBU_20_2_0)

    # Custom user-defined indicator (takes df, returns Series or DataFrame)
    latest = self.indicators.custom(
        "my_signal", my_signal_fn, asset, timestep="day", length=50,
    )

Only rows at or before the strategy datetime enter a calculation. Results are
memoized for identical observed input and parameters, not for the whole future
backtest dataset. Negative offsets and explicitly noncausal parameters fail
visibly. Source adapters retain ownership of bar timestamp/completion semantics.
"""

from __future__ import annotations

import hashlib
import logging
from typing import Any, Callable

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

_TA_MODULE: Any = None


def _get_ta_module():
    """Lazy import pandas-ta-classic so the indicators module is importable
    even in environments where the indicator backend is missing (e.g. slim
    installs that never call ``self.indicators``).
    """
    global _TA_MODULE
    if _TA_MODULE is None:
        if not hasattr(np, "NaN"):
            np.NaN = np.nan
        import pandas_ta_classic as ta

        _TA_MODULE = ta
    return _TA_MODULE


_MISSING = object()


def _key_spelling(key) -> str:
    """One spelling for an indicator column: ``BBL_20_2.0`` and ``BBL_20_2_0`` are the same key."""
    return str(key).replace(".", "_").replace("-", "_").replace(" ", "_")


def _resolve_key(keys, key):
    """The stored key matching ``key`` in either spelling, or ``_MISSING``."""
    if key in keys:
        return key
    wanted = _key_spelling(key)
    for stored in keys:
        if _key_spelling(stored) == wanted:
            return stored
    return _MISSING


def _missing_message(key, keys) -> str:
    return (f"Indicator value {key!r} does not exist. Available: {', '.join(map(str, keys))}. "
            "Either spelling works (for example 'BBL_20_2.0' or 'BBL_20_2_0').")


class IndicatorValues(dict):
    """``IndicatorRow.as_dict()``: a plain dict with the source keys that also accepts the
    attribute spelling, and says so when a key is missing instead of quietly returning None."""

    def __missing__(self, key):
        stored = _resolve_key(list(self.keys()), key)
        if stored is _MISSING:
            raise KeyError(_missing_message(key, list(self.keys())))
        return dict.__getitem__(self, stored)

    def __contains__(self, key):
        return _resolve_key(list(self.keys()), key) is not _MISSING

    def get(self, key, default=_MISSING):
        stored = _resolve_key(list(self.keys()), key)
        if stored is not _MISSING:
            return dict.__getitem__(self, stored)
        if default is _MISSING:
            logger.warning(_missing_message(key, list(self.keys())))
            return None
        return default


class IndicatorRow:
    """Attribute-style read-only view over a single pandas Series (one row of
    a multi-column indicator output).

    Given a DataFrame indicator result like pandas-ta's ``bbands``
    (columns ``BBL_20_2.0``, ``BBM_20_2.0``, ``BBU_20_2.0`` …), this wrapper
    lets the strategy write ``bb.BBL_20_2_0``, ``bb["BBL_20_2.0"]``,
    ``bb["BBL_20_2_0"]`` or ``bb.get(...)``: dots, dashes and spaces in a column
    name match underscores. A missing key raises (or, for ``get`` without a
    default, logs a warning listing the available keys).
    """

    __slots__ = ("_data",)

    def __init__(self, data: pd.Series):
        self._data = data

    def _lookup(self, key):
        data = object.__getattribute__(self, "_data")
        return data, _resolve_key(list(data.index), key)

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        data, stored = self._lookup(name)
        if stored is _MISSING:
            raise AttributeError(_missing_message(name, list(data.index)))
        return data[stored]

    def __getitem__(self, key):
        data, stored = self._lookup(key)
        if stored is _MISSING:
            raise KeyError(_missing_message(key, list(data.index)))
        return data[stored]

    def get(self, key, default=_MISSING):
        return self.as_dict().get(key) if default is _MISSING else self.as_dict().get(key, default)

    def __contains__(self, key):
        return self._lookup(key)[1] is not _MISSING

    def as_dict(self) -> dict:
        return IndicatorValues(self._data)

    def __repr__(self) -> str:
        return f"IndicatorRow({dict(self._data)!r})"


class Indicators:
    """Per-strategy indicator accessor. See module docstring for usage."""

    # Backtests calculate these built-in indicators once over the stored bar series and
    # read the row of the current bar, instead of recalculating over the history on every
    # bar. Every name is pinned by tests/test_indicators_call_cost.py, which compares this
    # path with the per-bar calculation bar by bar; a name that fails there must be removed.
    #
    # Prefix-stable: row i depends only on rows 0..i, so when the bars seen so far are the
    # leading rows of the stored series, row i of one whole-series calculation is the
    # same number. (stoch and t3 fail this in pandas-ta-classic and are not listed.)
    _WHOLE_SERIES_BUILTINS = frozenset({
        "supertrend", "ema", "rsi", "atr", "macd", "adx", "bbands", "obv", "cci", "willr", "roc", "mom",
        "wma", "donchian", "psar", "hma", "dema", "tema", "mfi", "rma", "aroon", "cmf",
        "kama", "vwma", "stdev", "zscore",
    })
    # Window-stable: the input is the most recent ``_fallback_length`` bars, which no longer
    # start at the first stored row. These either look at a fixed number of recent bars with
    # exact arithmetic (highest/lowest, differences, weighted means) or forget their start
    # (smoothing whose memory of the first bar has decayed to nothing over that many bars).
    # Running totals (obv, cmf) and rolling sums (sma, bbands, cci, mfi, stdev) are not
    # listed: their last digits depend on where the calculation started.
    _WINDOW_STABLE_BUILTINS = frozenset({
        "supertrend", "ema", "rsi", "atr", "macd", "adx", "rma", "dema", "tema", "willr", "roc", "mom",
        "wma", "hma", "donchian", "aroon", "psar", "kama",
    })
    # Below this many visible bars the per-bar path runs: it is cheap there, and it owns
    # the warm-up answers (None until an indicator has enough bars).
    _WHOLE_SERIES_MIN_BARS = 500

    def __init__(self, strategy):
        self._strategy = strategy
        self._cache: dict = {}
        # Indicator v2 streaming state for get(): one live instance per
        # (asset, timestep, key, version, inputs, quote, exchange).
        self._streams: dict = {}
        self._fallback_length: int = 10_000
        # Backtests: one calculation per stored series for prefix-stable built-ins.
        self._whole_series: dict = {}
        # Per-timestamp slice cache so multiple indicators called on the same bar
        # reuse the validated causal prefix without re-slicing or re-validating df.
        self._bar_slice_cache_now: Any = None
        self._bar_slice_cache: dict = {}
        self._store_df_cache: dict = {}
        self._recorded_slice_keys: set = set()
        # Fast asset->Data index for _stored_backtest_series (avoids O(N) store scans).
        self._stored_data_index_key: Any = None
        self._stored_data_index: dict = {}

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        ta = _get_ta_module()
        if not hasattr(ta, name):
            raise AttributeError(
                f"pandas_ta_classic has no indicator named {name!r}. "
                f"For user-defined indicators use self.indicators.custom(name, fn, asset, ...)."
            )

        def _call(asset, timestep: str = "day", **kwargs):
            return self._dispatch(asset, timestep, name, kwargs, custom_fn=None)

        _call.__name__ = f"indicators.{name}"
        _call.__doc__ = (
            f"As-of pandas-ta-classic ``{name}`` indicator for the given "
            f"asset+timestep. Identical observed input reuses the cached result."
        )
        return _call

    def custom(
        self,
        name: str,
        fn: Callable[..., Any],
        asset,
        timestep: str = "day",
        **kwargs,
    ):
        """Register-and-evaluate a user-defined indicator.

        Parameters
        ----------
        name : str
            Arbitrary label used in the cache key. Give each distinct user
            indicator a stable label so repeat calls hit the memo.
        fn : callable
            ``fn(df, **kwargs) -> pandas.Series | pandas.DataFrame``.
            Function to run over a copy of history available as of strategy time.
        asset : Asset
            Underlying asset.
        timestep : str
            ``"day"``, ``"minute"``, etc. — matched against the data source.
        **kwargs
            Forwarded to ``fn`` and included in the cache key.
        """
        if not callable(fn):
            raise TypeError(f"custom indicator fn must be callable, got {type(fn).__name__}")
        return self._dispatch(asset, timestep, name, kwargs, custom_fn=fn)

    def fibonacci(self, asset, timestep="day", *, direction="up", length=None, **kwargs):
        """Range retracements: up measures down from the high, down up from the low.

        Uses only observed OHLC bars. Omit length for the full available range,
        or use calculate_window/get_indicator start+end for a month or year.
        This does not infer trend direction, swing pivots, or trading signals.
        """
        return self._dispatch(
            asset, timestep, "fibonacci", {"direction": direction, "length": length, **kwargs}, None
        )

    def get(self, key, asset, *, version=None, timestep="day", quote=None, exchange=None, **inputs):
        """Current-bar outputs of an Indicator v2 from the registry.

        ``self.indicators.get("rsi", asset, length=14)`` returns
        ``{"rsi": 55.1}`` (``None`` values while warming up, ``None`` overall
        when no bars exist yet). ``version`` pins the indicator math; omit it
        for the latest registered version. Custom indicators registered with
        ``lumibot.indicators.register`` work the same way.

        Only bars at or before strategy time are fed. The indicator keeps its
        streaming state between calls, so each new bar costs one ``update``
        instead of a full-history recompute. If time moves backwards or the
        last bar it saw has changed, it rebuilds from the observed history.

        In backtests, if the prepared indicator object exposes
        ``compute_history(bars_df)`` (see ``lumibot.indicators.execution``),
        it is called once per stream over the stored series and the value at
        the current bar is returned instead.
        """
        from lumibot.indicators.base import iter_bars
        from lumibot.indicators.indicator_registry import registry

        cls = registry.get(key, version)
        resolved = cls.resolve_inputs(inputs)
        stream_key = (
            self._asset_key(asset),
            timestep,
            cls.key,
            cls.version,
            tuple(sorted((k, repr(v)) for k, v in resolved.items())),
            self._asset_key(quote) if quote is not None else None,
            exchange,
        )
        df = self._full_history(asset, timestep, quote=quote, exchange=exchange)
        if df is None or df.empty:
            self._record_consumed_input(asset, timestep, None, quote=quote)
            return None
        if not isinstance(df.index, pd.DatetimeIndex) or not df.index.is_monotonic_increasing or not df.index.is_unique:
            raise ValueError("Indicator history requires a unique, increasing DatetimeIndex.")
        end = self._position_at(df.index, self._strategy.get_datetime()) + 1
        observed = df.iloc[:end]
        self._record_consumed_input(asset, timestep, observed, quote=quote)
        if end <= 0:
            return None

        entry = self._streams.get(stream_key)
        if entry is not None and entry.get("history") is not None:
            return self._whole_history_values(entry, df, end)
        if entry is not None:
            count = entry["count"]
            last_seen = next(iter(iter_bars(observed.iloc[count - 1 : count]))) if 0 < count <= end else None
            if last_seen is None or last_seen != entry["last_bar"]:
                entry = None  # rewound or corrected: rebuild from observed history
        if entry is None:
            from lumibot.indicators.execution import prepare_indicator

            entry = {"indicator": prepare_indicator(cls(**resolved)), "count": 0, "last_bar": None, "values": None}
            self._streams[stream_key] = entry
            if getattr(self._strategy, "is_backtesting", False) and callable(
                    getattr(entry["indicator"], "compute_history", None)):
                entry["history"] = {}
                return self._whole_history_values(entry, df, end)
        if entry["count"] < end:
            indicator = entry["indicator"]
            bar = None
            for bar in iter_bars(observed.iloc[entry["count"] : end]):
                entry["values"] = indicator.update(bar, closed=True)
            entry["count"], entry["last_bar"] = end, bar
        return dict(entry["values"])

    @staticmethod
    def _whole_history_values(entry, df: pd.DataFrame, end: int) -> dict:
        """Backtest path for prepared indicators that expose ``compute_history``.

        ``compute_history(bars_df)`` returns ``{output_id: sequence}`` with one
        value per row, where row ``i`` depends only on rows ``0..i``. It runs
        once per stream over the full stored series, and again only when that
        series changes (length, bounds or last bar). ``get`` at bar N reads row
        N, so strategies see exactly what the per-bar path would give them.
        """
        history = entry["history"]
        last = df.iloc[-1]
        fingerprint = (len(df), df.index[0], df.index[-1],
                       tuple(last.get(name) for name in ("open", "high", "low", "close", "volume")))
        if history.get("fingerprint") != fingerprint:
            computed = entry["indicator"].compute_history(df)
            columns = {}
            for spec in entry["indicator"].outputs:
                values = list((computed or {}).get(spec.id, ()))
                if len(values) != len(df):
                    raise ValueError(
                        f"compute_history must return one value per row for output {spec.id!r}: "
                        f"got {len(values)} for {len(df)} bars"
                    )
                columns[spec.id] = values
            history.update(fingerprint=fingerprint, columns=columns)
        return {output_id: values[end - 1] for output_id, values in history["columns"].items()}

    def invalidate(self, asset=None) -> None:
        """Drop memoized indicator results.

        With no argument, clears everything. With an asset, drops only that
        asset's entries (useful if a user ever needs to force a recompute —
        should be rare since the memo is per-strategy-instance).
        """
        if asset is None:
            self._cache.clear()
            self._whole_series.clear()
            self._streams.clear()
            return
        asset_key = self._asset_key(asset)
        for key in [k for k in self._cache if k[0] == asset_key]:
            self._cache.pop(key, None)
        for key in [k for k in self._whole_series if k[0] == asset_key]:
            self._whole_series.pop(key, None)
        for key in [k for k in self._streams if k[0] == asset_key]:
            self._streams.pop(key, None)

    @property
    def cache_size(self) -> int:
        """Number of memoized indicator results currently held."""
        return len(self._cache) + len(self._whole_series)

    def validate_window(self, start, end):
        """Validate an inclusive, explicitly zoned historical calculation window."""
        try:
            bounds = [pd.Timestamp(value) for value in (start, end)]
            now = pd.Timestamp(self._strategy.get_datetime())
            if any(pd.isna(value) or value.tzinfo is None for value in bounds) or now.tzinfo is None:
                raise ValueError("timezone required")
            if bounds[0] > bounds[1] or bounds[1] > now:
                raise ValueError("reversed or future bounds")
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("Indicator window requires zoned start <= end <= strategy time.") from exc
        return tuple(value.tz_convert("UTC") for value in bounds)

    def calculate(
        self,
        asset,
        indicator,
        *,
        timestep="day",
        parameters=None,
        quote=None,
        exchange=None,
    ):
        """Calculate one indicator while retaining the complete market identity."""
        if not isinstance(indicator, str) or indicator.startswith("_") or (
            indicator != "fibonacci" and not callable(getattr(_get_ta_module(), indicator, None))
        ):
            raise ValueError("Unknown indicator.")
        return self._dispatch(
            asset,
            timestep,
            indicator,
            parameters or {},
            None,
            quote=quote,
            exchange=exchange,
        )

    def calculate_window(
        self,
        asset,
        indicator,
        *,
        start,
        end,
        timestep="day",
        parameters=None,
        quote=None,
        exchange=None,
    ):
        """Calculate using only bars inside an inclusive window, with no borrowed warmup.

        Bounds must include timezones and end no later than strategy time. An
        insufficient window returns the indicator's missing value, never zero.
        Source adapters still own bar completion and timestamp conventions.
        """
        bounds = self.validate_window(start, end)
        if not isinstance(indicator, str) or indicator.startswith("_") or (
            indicator != "fibonacci" and not callable(getattr(_get_ta_module(), indicator, None))
        ):
            raise ValueError("Unknown window indicator.")
        return self._dispatch(
            asset,
            timestep,
            indicator,
            parameters or {},
            None,
            window=bounds,
            quote=quote,
            exchange=exchange,
        )

    def _dispatch(self, asset, timestep, name, kwargs, custom_fn, *, window=None, quote=None, exchange=None):
        self._validate_causal_parameters(kwargs)
        key = self._cache_key(asset, timestep, name, kwargs) + (
            window,
            self._asset_key(quote) if quote is not None else None,
            exchange,
        )
        # SMA is a finite rolling calculation. Recursive/custom indicators
        # retain their existing full-history seeding contract; a period alone
        # is not sufficient to bound those calculations safely.
        history_length = None
        length = kwargs.get("length", 10)
        if (name == "sma" and custom_fn is None and window is None
                and isinstance(length, int) and not isinstance(length, bool) and length > 0):
            history_length = length + int(kwargs.get("offset") or 0)
        now = self._strategy.get_datetime()
        if now != self._bar_slice_cache_now:
            self._bar_slice_cache_now = now
            self._bar_slice_cache.clear()
            self._store_df_cache.clear()
            self._recorded_slice_keys.clear()
        df = self._full_history(asset, timestep, quote=quote, exchange=exchange,
                                required_length=history_length)
        if df is None or df.empty:
            self._record_consumed_input(asset, timestep, None, quote=quote)
            return None
        slice_key = (id(df), len(df))
        cached_slice = self._bar_slice_cache.get(slice_key)
        if cached_slice is not None and cached_slice[0] is df:
            end, visible_df = cached_slice[1], cached_slice[2]
        else:
            if not isinstance(df.index, pd.DatetimeIndex) or not df.index.is_monotonic_increasing or not df.index.is_unique:
                raise ValueError("Indicator history requires a unique, increasing DatetimeIndex.")
            end = self._position_at(df.index, now) + 1
            visible_df = df.iloc[:end]
            self._bar_slice_cache[slice_key] = (df, end, visible_df)
        # Slicing OUTPUT cannot make an arbitrary calculation causal: negative
        # shifts, centered windows and custom functions can use later rows.
        # Copy only when a custom user function could mutate the provider frame;
        # built-in read-only indicators never mutate df.
        df = visible_df.copy() if custom_fn is not None else visible_df
        if window is not None:
            if df.index.tz is None:
                raise ValueError("Indicator window history requires timezone-aware timestamps.")
            df = df.loc[(df.index >= window[0]) & (df.index <= window[1])]
        elif history_length is not None:
            df = df.iloc[-history_length:]
        rec_key = None
        if custom_fn is None and window is None and history_length is None:
            rec_key = (id(visible_df), len(visible_df), self._asset_key(asset), str(timestep), self._asset_key(quote) if quote is not None else None)
        if rec_key is None or rec_key not in self._recorded_slice_keys:
            self._record_consumed_input(asset, timestep, df, quote=quote)
            if rec_key is not None:
                self._recorded_slice_keys.add(rec_key)
        if df.empty:
            return None
        if name == "sma" and custom_fn is None and window is None:
            fast_ok, fast_val = self._fast_sma(df, kwargs)
            if fast_ok:
                self._cache[key] = (None, fast_val)
                return fast_val
        if (name in self._WHOLE_SERIES_BUILTINS and window is None and history_length is None
                and custom_fn is None):
            located = self._stored_backtest_series(asset, df, quote=quote)
            found, value = self._whole_series_value(key, name, kwargs, located, df)
            if found:
                return value
        digest = hashlib.sha256(pd.util.hash_pandas_object(df, index=True).values.tobytes()).hexdigest()
        data_tag = (tuple(df.columns), digest, custom_fn)
        cached = self._cache.get(key)
        if cached is None or cached[0] != data_tag:
            result = self._compute(df, name, kwargs, custom_fn)
            self._cache[key] = (data_tag, result)
        return self._at_current_bar(self._cache[key][1])

    @staticmethod
    def _fast_sma(df: pd.DataFrame, kwargs: dict) -> tuple[bool, Any]:
        """Exact NumPy fast path for standard ``sma(length=N, offset=0)`` without Series/hash overhead."""
        if not set(kwargs.keys()).issubset({"length", "offset"}):
            return False, None
        length = kwargs.get("length", 10)
        offset = kwargs.get("offset", 0) or 0
        if (
            not isinstance(length, int)
            or isinstance(length, bool)
            or length <= 0
            or not isinstance(offset, int)
            or isinstance(offset, bool)
            or offset < 0
        ):
            return False, None
        if "close" not in df.columns or not df.columns.is_unique:
            return False, None
        mgr = getattr(df, "_mgr", None)
        iget = getattr(mgr, "iget_values", None)
        if callable(iget):
            col_pos = int(df.columns.get_loc("close"))
            arr = iget(col_pos)
        else:
            arr = df["close"]._values
        if not isinstance(arr, np.ndarray) or arr.dtype.kind not in "iuf":
            return False, None
        n = len(arr)
        needed = length + offset
        if n < needed:
            return True, None
        stop = n - offset
        window_arr = arr[stop - length : stop]
        if window_arr.dtype.kind == "f" and np.isnan(window_arr).any():
            return False, None
        val = float(np.mean(window_arr, dtype=np.float64))
        return True, (val if np.isfinite(val) else None)

    _OHLCV = ("open", "high", "low", "close", "volume")

    def _stored_backtest_series(self, asset, observed, *, quote=None):
        """``(stored frame, position of the last observed bar)`` when ``observed`` is a run of
        consecutive rows of a bar series stored for this backtest, else None.

        Matched by content, not by how the bar size was spelled: same asset, the observed
        first and last bars sit exactly ``len(observed) - 1`` rows apart in the stored
        frame and carry the same prices there.
        """
        if not getattr(self._strategy, "is_backtesting", False) or observed is None or len(observed) < 2:
            return None
        broker = getattr(self._strategy, "broker", None)
        data_source = getattr(broker, "data_source", None) if broker is not None else None
        store = getattr(data_source, "_data_store", None) if data_source is not None else None
        if not store:
            return None
        from lumibot.entities import Data

        columns = [column for column in self._OHLCV if column in observed.columns]
        if "close" not in columns:
            return None
        first_at, last_at, count = observed.index[0], observed.index[-1], len(observed)
        store_sig = (id(store), len(store))
        if self._stored_data_index_key != store_sig:
            index_map: dict = {}
            for stored_key, data_obj in list(store.items()):
                if not isinstance(data_obj, Data):
                    continue
                stored_asset = stored_key[0] if isinstance(stored_key, tuple) else stored_key
                stored_quote = None
                if isinstance(stored_asset, tuple) and stored_asset:
                    stored_asset, stored_quote = stored_asset[0], stored_asset[1] if len(stored_asset) > 1 else None
                elif isinstance(stored_key, tuple) and len(stored_key) > 1 and hasattr(stored_key[1], "symbol"):
                    stored_quote = stored_key[1]
                a_key = self._asset_key(stored_asset)
                index_map.setdefault(a_key, []).append((stored_asset, stored_quote, data_obj))
            self._stored_data_index_key = store_sig
            self._stored_data_index = index_map
        candidates = self._stored_data_index.get(self._asset_key(asset), ())
        for stored_asset, stored_quote, data_obj in candidates:
            if stored_asset != asset or (quote is not None and stored_quote is not None and stored_quote != quote):
                continue
            stored = data_obj.df
            if (stored is None or len(stored) < count or not isinstance(stored.index, pd.DatetimeIndex)
                    or not stored.index.is_monotonic_increasing or not stored.index.is_unique
                    or any(column not in stored.columns for column in columns)):
                continue
            try:
                position = int(stored.index.searchsorted(last_at, side="left"))
                start = position + 1 - count
                if (position >= len(stored) or start < 0 or stored.index[position] != last_at
                        or stored.index[start] != first_at):
                    continue
                stored_mgr = getattr(stored, "_mgr", None)
                stored_iget = getattr(stored_mgr, "iget_values", None)
                obs_mgr = getattr(observed, "_mgr", None)
                obs_iget = getattr(obs_mgr, "iget_values", None)
                if (
                    callable(stored_iget)
                    and callable(obs_iget)
                    and stored.columns.is_unique
                    and observed.columns.is_unique
                ):
                    same = True
                    for column in columns:
                        s_arr = stored_iget(int(stored.columns.get_loc(column)))
                        o_arr = obs_iget(int(observed.columns.get_loc(column)))
                        s0, s1 = float(s_arr[start]), float(s_arr[position])
                        o0, o1 = float(o_arr[0]), float(o_arr[-1])
                        if not (
                            (s0 == o0 or (np.isnan(s0) and np.isnan(o0)))
                            and (s1 == o1 or (np.isnan(s1) and np.isnan(o1)))
                        ):
                            same = False
                            break
                else:
                    same = all(
                        np.array_equal(stored[column].to_numpy()[[start, position]].astype(float),
                                       observed[column].to_numpy()[[0, -1]].astype(float), equal_nan=True)
                        for column in columns)
            except (TypeError, ValueError):
                continue
            if same:
                return stored, position
        return None

    def _whole_series_value(self, key, name, kwargs, located, observed):
        """``(True, value)`` read from one calculation over the stored series, or ``(False, None)``.

        ``observed`` is the input the per-bar path would calculate from and its last row is
        the row read here, so no later bar can reach the answer. The per-bar path keeps
        every case this cannot prove equal: few bars, options that move or fill values, an
        input that is neither the leading rows of the stored series nor a full window of a
        window-stable indicator, a result that is not one row per bar.
        """
        end = len(observed)
        if located is None or end < 2:
            return False, None
        stored, position = located
        start = position + 1 - end
        if start != 0:
            if end < self._WHOLE_SERIES_MIN_BARS or not (
                name in self._WINDOW_STABLE_BUILTINS and end >= self._fallback_length
            ):
                return False, None
        sizes = []
        for option, setting in kwargs.items():
            if option in {"offset", "fillna", "fill_method"} and setting:
                return False, None
            if isinstance(setting, bool) or setting is None or isinstance(setting, str):
                continue
            if not isinstance(setting, (int, float)) or not np.isfinite(setting):
                return False, None
            sizes.append(abs(float(setting)))
        if start != 0 and sizes and end < 4 * max(sizes) + 100:
            return False, None  # truncated window still near warm-up of a long setting
        if start == 0:
            # For an exact leading prefix (rows 0..position of stored), wait past indicator
            # warm-up so None/NaN warm-up behavior remains owned by the per-bar path.
            min_prefix = int(max(sizes) * 2 + 10) if sizes else 40
            if end < min_prefix:
                return False, None
        cached = self._whole_series.get(key)
        # Fast fingerprint without building a pandas Series via stored.iloc[-1].
        mgr = getattr(stored, "_mgr", None)
        iget = getattr(mgr, "iget_values", None)
        if callable(iget) and stored.columns.is_unique:
            last_vals = tuple(
                str(iget(int(stored.columns.get_loc(c)))[-1])
                for c in self._OHLCV
                if c in stored.columns
            )
        else:
            last = stored.iloc[-1]
            last_vals = tuple(str(last.get(column)) for column in self._OHLCV)
        fingerprint = (id(stored), len(stored), stored.index[0], stored.index[-1], last_vals)
        if cached is None or cached[0] != fingerprint:
            result = self._compute(stored.copy(), name, kwargs, None)
            if not isinstance(result, (pd.Series, pd.DataFrame)) or len(result) != len(stored) or not result.index.equals(
                    stored.index):
                result = None
            cached = (fingerprint, result)
            self._whole_series[key] = cached
        result = cached[1]
        if result is None:
            return False, None
        row = result.iloc[position]
        return True, (IndicatorRow(row) if isinstance(result, pd.DataFrame) else row)

    def _record_consumed_input(self, asset, timestep, frame, *, quote=None):
        normalize = getattr(self._strategy, "_sanitize_user_asset", None)
        asset = normalize(asset) if callable(normalize) else asset
        broker = getattr(self._strategy, "broker", None)
        source = getattr(broker, "data_source", None)
        if getattr(broker, "option_source", None) is not None and getattr(asset, "asset_type", None) == "option":
            source = broker.option_source
        pair = getattr(self._strategy, "crypto_assets_to_tuple", None)
        if callable(pair):
            asset = pair(asset, quote if quote is not None else getattr(self._strategy, "quote_asset", None))
        record = getattr(source, "record_indicator_input", None)
        if getattr(self._strategy, "is_backtesting", False):
            from lumibot.backtesting.market_input_evidence import record_market_input

            effective_quote = quote if quote is not None else getattr(self._strategy, "quote_asset", None)
            record_market_input(source=source, asset=asset, quote=effective_quote,
                timestep=timestep, when=self._strategy.get_datetime(), frame=frame, purpose="indicator")
        if callable(record):
            record(asset=asset, timestep=timestep, frame=frame)

    @staticmethod
    def _validate_causal_parameters(kwargs):
        offset = kwargs.get("offset", 0)
        if offset is not None:
            try:
                valid_offset = np.isfinite(float(offset)) and float(offset) >= 0 and float(offset).is_integer()
            except (TypeError, ValueError, OverflowError):
                valid_offset = False
            if not valid_offset:
                raise ValueError("Only causal indicators are supported: offset must be a nonnegative integer.")
        if kwargs.get("center") or kwargs.get("lookahead"):
            raise ValueError("Only causal indicators are supported: center and lookahead must be false.")

    def _asset_key(self, asset):
        if hasattr(asset, "symbol"):
            return (asset.symbol, getattr(asset, "asset_type", None))
        return (str(asset), None)

    def _cache_key(self, asset, timestep, name, kwargs):
        kw_items = []
        for k, v in sorted(kwargs.items()):
            try:
                hash(v)
                kw_items.append((k, v))
            except TypeError:
                kw_items.append((k, repr(v)))
        return (self._asset_key(asset), timestep, name, tuple(kw_items))

    def _full_history(self, asset, timestep, *, quote=None, exchange=None,
                      required_length=None) -> pd.DataFrame | None:
        """Return the full known bar series DataFrame for ``asset``.

        In backtest mode this may contain the entire simulated dataset.
        ``_dispatch`` restricts the INPUT before computing, never just output.

        In routed/live modes ``_data_store`` is populated lazily. If it is
        empty we prefetch, then re-read the resulting full series. Known finite
        calculations request their required bars; arbitrary calculations retain
        the generous optional-history fallback. Future rows do not satisfy a
        required current window.
        """
        broker = getattr(self._strategy, "broker", None)
        data_source = getattr(broker, "data_source", None) if broker is not None else None

        df = self._read_store_df(data_source, asset, timestep, quote=quote)
        if df is not None:
            if required_length is None or not isinstance(df.index, pd.DatetimeIndex):
                return df
            if self._position_at(df.index, self._strategy.get_datetime()) + 1 >= required_length:
                return df

        try:
            history_kwargs = {"length": required_length or self._fallback_length, "timestep": timestep}
            if quote is not None:
                history_kwargs["quote"] = quote
            if exchange is not None:
                history_kwargs["exchange"] = exchange
            # Keep the Strategy owner's asset identity and resampling behavior.
            # Lightweight strategy-like clients without the private cache API
            # retain their existing public getter contract.
            prefetch = (self._strategy.get_historical_prices if required_length is not None
                        else getattr(self._strategy, "_prefetch_indicator_history", self._strategy.get_historical_prices))
            bars = prefetch(asset, **history_kwargs)
        except Exception as exc:
            logger.debug("indicators: get_historical_prices fallback failed for %s: %s", asset, exc)
            bars = None

        self._store_df_cache.clear()
        self._stored_data_index_key = None
        df = self._read_store_df(data_source, asset, timestep, quote=quote)
        if df is not None:
            return df

        if bars is None:
            return None
        return getattr(bars, "df", None)

    def _read_store_df(self, data_source, asset, timestep, *, quote=None) -> pd.DataFrame | None:
        if data_source is None or getattr(data_source, "_data_store", None) is None:
            return None
        now = self._strategy.get_datetime()
        if now != self._bar_slice_cache_now:
            self._bar_slice_cache_now = now
            self._bar_slice_cache.clear()
            self._store_df_cache.clear()
            self._recorded_slice_keys.clear()
        cache_key = (
            id(data_source),
            len(data_source._data_store),
            self._asset_key(asset),
            str(timestep),
            self._asset_key(quote) if quote is not None else None,
        )
        cached = self._store_df_cache.get(cache_key)
        if cached is not None:
            raw_df, cached_len, sliced_df = cached
            if len(raw_df) == cached_len:
                return sliced_df
        data_obj = self._find_in_store(data_source, asset, timestep, quote=quote)
        if data_obj is None or not hasattr(data_obj, "df"):
            return None
        df = data_obj.df
        if df is None or df.empty:
            return None
        # A stored Data frame contains eventual OHLCV for the forming bar too.
        # Reuse its history-read boundary rather than treating a bar's opening
        # timestamp as the time when its final close became observable. Bare
        # provider frames keep their existing at-or-before timestamp contract.
        from lumibot.entities import Data

        if isinstance(data_obj, Data):
            _, visible_end, _ = data_obj._get_bars_row_bounds(
                now, length=len(df)
            )
            sliced = df.iloc[:visible_end]
            self._store_df_cache[cache_key] = (df, len(df), sliced)
            return sliced
        self._store_df_cache[cache_key] = (df, len(df), df)
        return df

    def _find_in_store(self, data_source, asset, timestep=None, *, quote=None):
        store = data_source._data_store

        def matches_timeframe(data):
            stored_timestep = getattr(data, "timestep", None)
            # Older/custom stores can omit timeframe metadata. When it is
            # present, never relabel daily bars as intraday (or vice versa).
            # Resampling belongs to the selected data source's history method.
            return stored_timestep is None or timestep is None or stored_timestep == timestep

        if hasattr(data_source, "find_asset_in_data_store"):
            for ts_arg in (timestep, None):
                try:
                    key = (
                        data_source.find_asset_in_data_store(asset, timestep=ts_arg)
                        if ts_arg
                        else data_source.find_asset_in_data_store(asset)
                    )
                except TypeError:
                    try:
                        key = data_source.find_asset_in_data_store(asset)
                    except Exception:
                        key = None
                except Exception:
                    key = None
                if key is not None and key in store and matches_timeframe(store[key]):
                    return store[key]
        for stored_key, data in store.items():
            stored_asset = stored_key[0] if isinstance(stored_key, tuple) else stored_key
            stored_quote = None
            if isinstance(stored_asset, tuple) and stored_asset:
                stored_asset, stored_quote = stored_asset[0], stored_asset[1] if len(stored_asset) > 1 else None
            if stored_asset == asset and (quote is None or stored_quote == quote) and matches_timeframe(data):
                return data
        return None

    def _compute(self, df, name, kwargs, custom_fn):
        if custom_fn is not None:
            return custom_fn(df, **kwargs)
        if name == "fibonacci":
            return self._fibonacci_range(df, **kwargs)
        # sma/ema/rsi/macd/bbands/atr in their plain form run on fin-primitives'
        # float64 kernels: same index, names, columns and values as pandas-ta-classic,
        # in one Rust pass. Any other form returns None and keeps the pandas-ta path.
        from lumibot.indicators import fast_backend

        result = fast_backend.compute(df, name, kwargs)
        if result is not None:
            return result
        ta = _get_ta_module()
        fn = getattr(ta, name)
        call_args = {}
        for col in ("open", "high", "low", "close", "volume"):
            if col in df.columns:
                call_args[col] = df[col]
        call_args.update(kwargs)
        # These pandas-ta indicators otherwise enable noncausal components by
        # default. An explicit true is rejected before reaching this boundary.
        if name in {"dpo", "ichimoku"}:
            call_args["lookahead"] = False
        return fn(**call_args)

    @staticmethod
    def _fibonacci_range(df, *, direction="up", length=None, **unsupported):
        if unsupported or direction not in {"up", "down"}:
            raise ValueError("Fibonacci supports direction='up'/'down' and optional positive integer length only.")
        if length is not None:
            if type(length) is not int or length <= 0:
                raise ValueError("Fibonacci length must be a positive integer.")
            if len(df) < length:
                return None
            df = df.iloc[-length:]
        if not {"high", "low"}.issubset(df.columns):
            raise ValueError("Fibonacci requires high and low observations.")
        prices = df[["high", "low"]].to_numpy(dtype=float)
        if not np.isfinite(prices).all() or (df.high < df.low).any():
            raise ValueError("Fibonacci requires finite, non-crossed high/low observations.")
        high, low = float(df.high.max()), float(df.low.min())
        values = {"high": high, "low": low}
        for ratio in (0, 0.236, 0.382, 0.5, 0.618, 0.786, 1):
            values[f"retracement_{ratio:g}"] = (
                high - (high - low) * ratio if direction == "up" else low + (high - low) * ratio
            )
        return pd.DataFrame([values], index=df.index[-1:])

    def _at_current_bar(self, result):
        now = self._strategy.get_datetime()
        if isinstance(result, pd.Series):
            return self._latest_scalar(result, now)
        if isinstance(result, pd.DataFrame):
            row = self._latest_row(result, now)
            if row is None:
                return None
            return IndicatorRow(row)
        return result

    @staticmethod
    def _position_at(index: pd.Index, now) -> int:
        """Return the integer position of the most recent bar at-or-before ``now``.

        Uses ``searchsorted`` for O(log N) lookup without allocating a slice.
        Returns -1 if no bar is on-or-before ``now``.
        """
        try:
            pos = index.searchsorted(now, side="right") - 1
        except TypeError:
            idx = index.get_indexer([now], method="pad")
            return int(idx[0]) if len(idx) else -1
        return int(pos)

    @staticmethod
    def _latest_scalar(series: pd.Series, now):
        if series.empty:
            return np.nan
        pos = Indicators._position_at(series.index, now)
        if pos < 0:
            return np.nan
        return series.iloc[pos]

    @staticmethod
    def _latest_row(df: pd.DataFrame, now):
        if df.empty:
            return None
        pos = Indicators._position_at(df.index, now)
        if pos < 0:
            return None
        return df.iloc[pos]
