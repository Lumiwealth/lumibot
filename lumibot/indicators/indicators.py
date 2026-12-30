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
        # Track verified full-history store objects and last fetch clock per store object
        # (quote-independent, keyed by data_source/data_obj/asset/timestep) so failed/empty
        # prefetches or cross-bar stale lazy frames never poison indicators or agent bar caches.
        self._full_history_obj_sig: dict[tuple, tuple[int, int, int, Any, Any]] = {}
        self._obj_fetch_now: dict[tuple, Any] = {}
        self._last_unmatched_multi_quote: bool = False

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
            self._full_history_obj_sig.clear()
            self._obj_fetch_now.clear()
            return
        asset_key = self._asset_key(asset)
        for key in [k for k in self._cache if k[0] == asset_key]:
            self._cache.pop(key, None)
        for key in [k for k in self._whole_series if k[0] == asset_key]:
            self._whole_series.pop(key, None)
        for key in [k for k in self._streams if k[0] == asset_key]:
            self._streams.pop(key, None)
        for key in [k for k in self._full_history_obj_sig if k[2] == asset_key]:
            self._full_history_obj_sig.pop(key, None)
        for key in [k for k in self._obj_fetch_now if k[2] == asset_key]:
            self._obj_fetch_now.pop(key, None)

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

    def calculate_tail(
        self,
        asset,
        indicator,
        *,
        tail: int = 5,
        timestep="day",
        parameters=None,
        start=None,
        end=None,
        quote=None,
        exchange=None,
    ) -> list[dict[str, Any]]:
        """Return the last ``tail`` strictly causal indicator points at or before strategy time.

        Every returned point at timestamp ``t_j`` is mathematically guaranteed to depend only on
        bars ``<= t_j``: indicators proven prefix-stable (no non-default offset/drift/fill_method
        and no window override) read rows ``[pos-tail+1 .. pos]`` from one causal prefix pass,
        while all other indicators evaluate each tail point ``j`` strictly on ``df.iloc[:j + 1]``
        so later candles can never alter earlier tail values.
        """
        if isinstance(tail, bool) or not isinstance(tail, int) or not 1 <= tail <= 50:
            raise ValueError("Indicator tail must be an integer between 1 and 50.")
        window = None
        if start is not None or end is not None:
            if start is None or end is None:
                raise ValueError("Indicator window requires both start and end.")
            window = self.validate_window(start, end)
        if not isinstance(indicator, str) or indicator.startswith("_") or (
            indicator != "fibonacci" and not callable(getattr(_get_ta_module(), indicator, None))
        ):
            raise ValueError("Unknown indicator.")
        kwargs = dict(parameters or {})
        self._validate_causal_parameters(kwargs)

        # Single-pass fast path ONLY for tail == 1 or pure rolling SMA (proven exact finite window
        # over close[j-length+1..j] with no dependency on later rows). Every other multi-bar tail
        # (including supertrend, stoch, tos_stdevall, increasing, fibonacci, etc.) evaluates each
        # tail point j strictly on visible_df.iloc[:j + 1] so later candles can NEVER alter earlier
        # tail values.
        is_exact_finite_sma = (
            indicator == "sma"
            and window is None
            and not kwargs.get("offset")
            and not kwargs.get("drift")
            and not kwargs.get("fill_method")
        )
        if tail == 1 or is_exact_finite_sma:
            series_or_df = self._dispatch(
                asset,
                timestep,
                indicator,
                kwargs,
                None,
                window=window,
                quote=quote,
                exchange=exchange,
                return_series=True,
                tail_bars=tail,
            )
            if series_or_df is None:
                return []
            now = self._strategy.get_datetime()
            if isinstance(series_or_df, (pd.Series, pd.DataFrame)):
                if series_or_df.empty:
                    return []
                pos = self._position_at(series_or_df.index, now)
                if pos < 0:
                    return []
                start_idx = max(0, pos + 1 - tail)
                sliced = series_or_df.iloc[start_idx : pos + 1]
                rows: list[dict[str, Any]] = []
                if isinstance(sliced, pd.DataFrame):
                    for ts, row in sliced.iterrows():
                        dt_str = ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
                        rows.append({"datetime": dt_str, "value": IndicatorRow(row)})
                else:
                    for ts, val in sliced.items():
                        dt_str = ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
                        rows.append({"datetime": dt_str, "value": val})
                return rows
            dt_str = now.isoformat() if hasattr(now, "isoformat") else str(now)
            return [{"datetime": dt_str, "value": series_or_df}]

        # General strictly causal path: evaluate each tail step j strictly on bars <= t_j so
        # whole-window / regression / stateful indicators (e.g. tos_stdevall, increasing, stoch,
        # fibonacci) can never let a later candle alter an earlier tail entry.
        now = self._strategy.get_datetime()
        if now != self._bar_slice_cache_now:
            self._bar_slice_cache_now = now
            self._bar_slice_cache.clear()
            self._store_df_cache.clear()
            self._recorded_slice_keys.clear()
        df = self._full_history(asset, timestep, quote=quote, exchange=exchange)
        if df is None or df.empty:
            self._record_consumed_input(asset, timestep, None, quote=quote)
            return []
        if not isinstance(df.index, pd.DatetimeIndex) or not df.index.is_monotonic_increasing or not df.index.is_unique:
            raise ValueError("Indicator history requires a unique, increasing DatetimeIndex.")
        if window is not None and df.index.tz is None:
            raise ValueError("Indicator window history requires timezone-aware timestamps.")
        end_pos = self._position_at(df.index, now) + 1
        visible_df = df.iloc[:end_pos]
        if window is not None:
            visible_df = visible_df.loc[(visible_df.index >= window[0]) & (visible_df.index <= window[1])]
        self._record_consumed_input(asset, timestep, visible_df, quote=quote)
        if visible_df.empty:
            return []

        n = len(visible_df)
        start_idx = max(0, n - tail)
        rows = []
        for idx_pos in range(start_idx, n):
            prefix_df = visible_df.iloc[: idx_pos + 1]
            ts = prefix_df.index[-1]
            dt_str = ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
            computed = self._compute(prefix_df, indicator, kwargs, None)
            if computed is None:
                val: Any = None
            elif isinstance(computed, pd.DataFrame):
                val = IndicatorRow(computed.iloc[-1]) if not computed.empty else None
            elif isinstance(computed, pd.Series):
                val = computed.iloc[-1] if not computed.empty else None
            else:
                val = computed
            rows.append({"datetime": dt_str, "value": val})
        return rows

    def _dispatch(
        self,
        asset,
        timestep,
        name,
        kwargs,
        custom_fn,
        *,
        window=None,
        quote=None,
        exchange=None,
        return_series: bool = False,
        tail_bars: int = 1,
    ):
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
            extra_tail = max(0, int(tail_bars) - 1) if return_series else 0
            history_length = length + int(kwargs.get("offset") or 0) + extra_tail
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
            if window is not None and df.index.tz is None:
                raise ValueError("Indicator window history requires timezone-aware timestamps.")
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
        if not return_series and name == "sma" and custom_fn is None and window is None:
            fast_ok, fast_val = self._fast_sma(df, kwargs)
            if fast_ok:
                self._cache[key + (False,)] = (None, fast_val)
                return fast_val
        if (not return_series and name in self._WHOLE_SERIES_BUILTINS and window is None and history_length is None
                and custom_fn is None):
            located = self._stored_backtest_series(asset, df, timestep=timestep, quote=quote, exchange=exchange)
            found, value = self._whole_series_value(key, name, kwargs, located, df)
            if found:
                return value
        cache_key = key + (bool(return_series),)
        digest = hashlib.sha256(pd.util.hash_pandas_object(df, index=True).values.tobytes()).hexdigest()
        data_tag = (tuple(df.columns), digest, custom_fn)
        cached = self._cache.get(cache_key)
        if cached is None or cached[0] != data_tag:
            result = self._compute(df, name, kwargs, custom_fn)
            self._cache[cache_key] = (data_tag, result)
        if return_series:
            return self._cache[cache_key][1]
        return self._at_current_bar(self._cache[cache_key][1])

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

    def _stored_backtest_series(self, asset, observed, *, timestep=None, quote=None, exchange=None):
        """``(stored frame, position of the last observed bar)`` when ``observed`` is a run of
        consecutive rows of a bar series stored for this backtest, else None.

        Matched by identity and exact observed slice content, never endpoints alone: same asset,
        quote, exchange, compatible cadence, identical index slice, and identical prices across
        all observed rows.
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
        req_ts_pair = self._parse_timestep_pair(timestep) if timestep is not None else None
        store_rev = getattr(data_source, "_data_store_revision", 0)
        store_len = len(store)
        store_obj_sig = 0
        if store_len <= 128:
            values_snapshot = None
            for _ in range(5):
                try:
                    values_snapshot = list(store.values())
                    break
                except RuntimeError:
                    continue
            if values_snapshot is None:
                return None
            store_len = len(values_snapshot)
            store_obj_sig = (
                sum(
                    (id(v) * 31 + id(getattr(v, "df", None)) * 7 + len(getattr(v, "df", ()))) & 0xFFFFFFFFFFFFFFFF
                    for v in values_snapshot
                    if v is not None
                )
                & 0xFFFFFFFFFFFFFFFF
            )
        store_sig = (id(store), store_len, store_rev, store_obj_sig)
        if self._stored_data_index_key != store_sig:
            index_map: dict = {}
            for stored_key, data_obj in list(store.items()):
                if not isinstance(data_obj, Data):
                    continue
                stored_asset, stored_quote, stored_ts_pair, stored_exch = self._extract_stored_metadata(stored_key, data_obj)
                has_explicit_cadence = (
                    getattr(data_obj, "_native_timestep_quantity", None) is not None
                    and getattr(data_obj, "_native_timestep_unit", None) is not None
                ) or (
                    isinstance(stored_key, tuple)
                    and (
                        (len(stored_key) >= 3 and self._parse_timestep_pair(stored_key[2]) is not None)
                        or (len(stored_key) == 2 and isinstance(stored_key[1], str) and self._parse_timestep_pair(stored_key[1]) is not None)
                    )
                )
                a_key = self._asset_key(stored_asset)
                index_map.setdefault(a_key, []).append(
                    (stored_asset, stored_quote, stored_ts_pair, has_explicit_cadence, stored_exch, data_obj)
                )
            self._stored_data_index_key = store_sig
            self._stored_data_index = index_map
        candidates = self._stored_data_index.get(self._asset_key(asset), ())
        for stored_asset, stored_quote, stored_ts_pair, has_explicit_cadence, stored_exch, data_obj in candidates:
            if stored_asset != asset or (quote is not None and not self._quotes_match(stored_quote, quote)):
                continue
            if not self._exchange_matches(stored_exch, exchange, data_source):
                continue
            if req_ts_pair is not None and has_explicit_cadence and stored_ts_pair is not None and stored_ts_pair != req_ts_pair:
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
                if not stored.index[start : position + 1].equals(observed.index):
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
                        s_slice = s_arr[start : position + 1]
                        if np.shares_memory(s_slice, o_arr) and len(s_slice) == len(o_arr):
                            continue
                        if not np.array_equal(
                            np.asarray(s_slice, dtype=float),
                            np.asarray(o_arr, dtype=float),
                            equal_nan=True,
                        ):
                            same = False
                            break
                else:
                    same = all(
                        np.array_equal(
                            stored[column].to_numpy()[start : position + 1].astype(float),
                            observed[column].to_numpy().astype(float),
                            equal_nan=True,
                        )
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
            if option == "fillna" and setting is not None:
                return False, None
            if option == "fill_method" and setting is not None and setting != "":
                return False, None
            if option == "offset" and setting:
                return False, None
            if option == "drift" and setting is not None:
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
            # warm-up (including built-in defaults such as kama slow=30, macd slow=26,
            # stdev/zscore=30) so None/NaN warm-up behavior remains owned by the per-bar
            # path even when a smaller explicit kwarg (e.g. kama length=5) is passed.
            default_size = {
                "kama": 30.0,
                "macd": 26.0,
                "stdev": 30.0,
                "zscore": 30.0,
            }.get(name, 0.0)
            eff_max = max(sizes + ([default_size] if default_size else [])) if (sizes or default_size) else 0.0
            min_prefix = max(50, int(eff_max * 3 + 20) if eff_max else 50)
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
        broker = getattr(self._strategy, "broker", None)
        data_source = getattr(broker, "data_source", None) if broker is not None else None
        store_rev = getattr(data_source, "_data_store_revision", 0) if data_source is not None else 0
        fingerprint = (id(stored), len(stored), stored.index[0], stored.index[-1], last_vals, store_rev)
        if cached is None or cached[0] != fingerprint:
            pre_guards = self._non_zero_range_guards(stored, name, kwargs)
            if self._non_zero_range_mismatch(pre_guards, start, position):
                return False, None
            result = self._compute(stored.copy(), name, kwargs, None)
            if not isinstance(result, (pd.Series, pd.DataFrame)) or len(result) != len(stored) or not result.index.equals(
                    stored.index):
                result = None
                guards = pre_guards
            else:
                guards = pre_guards + self._post_result_non_zero_range_guards(stored, result, name)
            cached = (fingerprint, result, guards)
            self._whole_series[key] = cached
        result = cached[1]
        guards = cached[2] if len(cached) > 2 else ()
        if result is None or self._non_zero_range_mismatch(guards, start, position):
            return False, None
        row = result.iloc[position]
        return True, (IndicatorRow(row) if isinstance(result, pd.DataFrame) else row)

    @staticmethod
    def _zero_diff_cumsum(series_a: pd.Series, series_b: pd.Series) -> np.ndarray:
        diff = series_a.to_numpy(dtype=float) - series_b.to_numpy(dtype=float)
        return np.cumsum(diff == 0.0, dtype=np.int64)

    @classmethod
    def _non_zero_range_guards(cls, stored: pd.DataFrame, name: str, kwargs: dict) -> tuple[tuple[np.ndarray, int], ...]:
        """Prefix sums of zero-range rows for pandas-ta indicators calling ``non_zero_range``.

        ``pandas_ta_classic.utils.non_zero_range(a, b)`` adds ``epsilon`` to EVERY row when
        ANY row in the input has ``a - b == 0``. If a zero-range bar occurs outside the
        observed window (for example on a future/forming bar), the whole-series computation
        would perturb earlier rows and can flip threshold indicators such as Supertrend.
        """
        guards: list[tuple[np.ndarray, int]] = []
        if name in {"supertrend", "atr", "adx", "cmf"}:
            if "high" in stored.columns and "low" in stored.columns:
                guards.append((cls._zero_diff_cumsum(stored["high"], stored["low"]), 0))
            if name == "cmf" and "close" in stored.columns and "open" in stored.columns:
                guards.append((cls._zero_diff_cumsum(stored["close"], stored["open"]), 0))
        elif name == "kama" and "close" in stored.columns:
            raw_len = kwargs.get("length")
            length = int(raw_len) if raw_len and raw_len > 0 else 10
            raw_drift = kwargs.get("drift")
            drift = int(raw_drift) if isinstance(raw_drift, int) and not isinstance(raw_drift, bool) and raw_drift > 0 else 1
            close = stored["close"]
            if length > 0:
                guards.append((cls._zero_diff_cumsum(close, close.shift(length)), length))
            if drift > 0:
                guards.append((cls._zero_diff_cumsum(close, close.shift(drift)), drift))
        return tuple(guards)

    @classmethod
    def _post_result_non_zero_range_guards(
        cls,
        stored: pd.DataFrame,
        result: pd.Series | pd.DataFrame,
        name: str,
    ) -> tuple[tuple[np.ndarray, int], ...]:
        if name != "bbands" or not isinstance(result, pd.DataFrame) or "close" not in stored.columns:
            return ()
        upper_col = next((c for c in result.columns if str(c).startswith("BBU_")), None)
        lower_col = next((c for c in result.columns if str(c).startswith("BBL_")), None)
        if upper_col is None or lower_col is None:
            return ()
        return (
            (cls._zero_diff_cumsum(result[upper_col], result[lower_col]), 0),
            (cls._zero_diff_cumsum(stored["close"], result[lower_col]), 0),
        )

    @staticmethod
    def _non_zero_range_mismatch(
        guards: tuple[tuple[np.ndarray, int], ...],
        start: int,
        position: int,
    ) -> bool:
        for cs, shift_k in guards:
            if len(cs) == 0 or int(cs[-1]) == 0:
                continue
            obs_lo = start + shift_k
            if obs_lo > position:
                return True
            obs_hits = int(cs[position]) - (int(cs[obs_lo - 1]) if obs_lo > 0 else 0)
            if obs_hits <= 0:
                return True
        return False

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
                valid_offset = (
                    not isinstance(offset, bool)
                    and np.isfinite(float(offset))
                    and float(offset) >= 0
                    and float(offset).is_integer()
                )
            except (TypeError, ValueError, OverflowError):
                valid_offset = False
            if not valid_offset:
                raise ValueError("Only causal indicators are supported: offset must be a nonnegative integer.")
        drift = kwargs.get("drift")
        if drift is not None:
            try:
                valid_drift = (
                    not isinstance(drift, bool)
                    and np.isfinite(float(drift))
                    and float(drift) >= 0
                    and float(drift).is_integer()
                )
            except (TypeError, ValueError, OverflowError):
                valid_drift = False
            if not valid_drift:
                raise ValueError("Only causal indicators are supported: drift must be a nonnegative integer.")
        fill_method = kwargs.get("fill_method")
        if fill_method is not None and str(fill_method).strip().lower() in {"bfill", "backfill"}:
            raise ValueError("Only causal indicators are supported: backward fill_method is not allowed.")
        if kwargs.get("center") or kwargs.get("lookahead") or kwargs.get("virgin_cpr"):
            raise ValueError("Only causal indicators are supported: center, lookahead, and virgin_cpr must be false.")

    def _asset_key(self, asset):
        if hasattr(asset, "symbol"):
            asset_type = getattr(asset, "asset_type", None)
            outcome = getattr(asset, "outcome", None)
            chain_id = getattr(asset, "chain_id", None)
            token_address = getattr(asset, "token_address", None)
            if chain_id is not None or token_address is not None:
                return ("evm", asset_type, chain_id, token_address, outcome)
            expiration = getattr(asset, "expiration", None)
            auto_expiry = getattr(asset, "auto_expiry", None) if expiration is None else None
            underlier_key = getattr(asset, "_futures_underlier_key", None)
            if underlier_key is None:
                underlier = getattr(asset, "underlying_asset", None)
                if underlier is not None:
                    underlier_key = self._asset_key(underlier)
            return (
                asset.symbol,
                asset_type,
                expiration,
                getattr(asset, "strike", None),
                getattr(asset, "right", None),
                auto_expiry,
                underlier_key,
                outcome,
            )
        return (str(asset), None, None, None, None, None, None, None)

    _VALID_TIMESTEP_UNITS = frozenset({"second", "minute", "hour", "day", "week", "month"})

    @classmethod
    def _parse_timestep_pair(cls, value) -> tuple[int, str] | None:
        if not isinstance(value, str) or not value.strip():
            return None
        from lumibot.tools.helpers import parse_timestep_qty_and_unit

        try:
            qty, unit = parse_timestep_qty_and_unit(value)
        except Exception:
            return None
        unit_norm = str(unit or "").strip().lower()
        if unit_norm not in cls._VALID_TIMESTEP_UNITS:
            return None
        try:
            qty_int = int(qty)
        except (TypeError, ValueError):
            return None
        return (qty_int, unit_norm) if qty_int > 0 else None

    @staticmethod
    def _normalize_exchange(exchange) -> str:
        if not isinstance(exchange, str):
            return ""
        return exchange.strip().upper()

    @staticmethod
    def _quotes_match(stored_quote, requested_quote) -> bool:
        if requested_quote is None:
            return True
        if stored_quote == requested_quote:
            return True
        if stored_quote is None:
            return False
        s_sym = getattr(stored_quote, "symbol", None)
        r_sym = getattr(requested_quote, "symbol", None)
        if (
            s_sym == "USD"
            and r_sym == "USD"
            and getattr(stored_quote, "chain_id", None) is None
            and getattr(requested_quote, "chain_id", None) is None
            and not getattr(stored_quote, "token_address", None)
            and not getattr(requested_quote, "token_address", None)
            and not getattr(stored_quote, "outcome", None)
            and not getattr(requested_quote, "outcome", None)
        ):
            s_type = str(getattr(stored_quote, "asset_type", "") or "").strip().lower()
            r_type = str(getattr(requested_quote, "asset_type", "") or "").strip().lower()
            if s_type in {"forex", "crypto"} and r_type in {"forex", "crypto"}:
                return True
        return False

    @classmethod
    def _exchange_matches(cls, stored_exchange: str, requested_exchange, data_source) -> bool:
        req_exch = cls._normalize_exchange(requested_exchange)
        stored_norm = cls._normalize_exchange(stored_exchange)
        norm_fn = getattr(data_source, "_normalize_exchange_key", None)
        if not stored_norm:
            if req_exch and callable(norm_fn):
                return False
            return True
        if req_exch:
            return stored_norm == req_exch
        default_exch = ""
        if callable(norm_fn):
            try:
                default_exch = cls._normalize_exchange(norm_fn(getattr(data_source, "exchange", None)))
            except Exception:
                default_exch = ""
        if not default_exch:
            default_exch = "AUTO"
        return stored_norm == default_exch

    @classmethod
    def _extract_stored_metadata(cls, stored_key, data):
        stored_asset = stored_key
        stored_quote = None
        key_ts_pair = None
        stored_exchange = ""
        if isinstance(stored_key, tuple) and stored_key:
            first = stored_key[0]
            if isinstance(first, tuple) and first:
                stored_asset = first[0]
                stored_quote = first[1] if len(first) > 1 else None
                if len(stored_key) > 1 and isinstance(stored_key[1], str):
                    key_ts_pair = cls._parse_timestep_pair(stored_key[1])
            else:
                stored_asset = first
                if len(stored_key) > 1:
                    second = stored_key[1]
                    if second is None or hasattr(second, "symbol"):
                        stored_quote = second
                    elif isinstance(second, str):
                        key_ts_pair = cls._parse_timestep_pair(second)
                if len(stored_key) >= 4:
                    if isinstance(stored_key[2], str):
                        key_ts_pair = cls._parse_timestep_pair(stored_key[2]) or key_ts_pair
                    if isinstance(stored_key[3], str):
                        stored_exchange = cls._normalize_exchange(stored_key[3])
                elif len(stored_key) == 3 and isinstance(stored_key[2], str):
                    parsed_third = cls._parse_timestep_pair(stored_key[2])
                    if parsed_third is not None:
                        key_ts_pair = parsed_third
                    else:
                        stored_exchange = cls._normalize_exchange(stored_key[2])
        if stored_quote is None and data is not None:
            stored_quote = getattr(data, "quote", None)
        if not stored_exchange and data is not None:
            stored_exchange = cls._normalize_exchange(getattr(data, "exchange", None))

        stored_ts_pair = None
        if data is not None:
            native_qty = getattr(data, "_native_timestep_quantity", None)
            native_unit = getattr(data, "_native_timestep_unit", None)
            if native_qty is not None and native_unit is not None:
                try:
                    qty_int = int(native_qty)
                    unit_norm = str(native_unit).strip().lower()
                    if qty_int > 0 and unit_norm in cls._VALID_TIMESTEP_UNITS:
                        stored_ts_pair = (qty_int, unit_norm)
                except (TypeError, ValueError):
                    stored_ts_pair = None
        if stored_ts_pair is None:
            stored_ts_pair = key_ts_pair
        if stored_ts_pair is None and data is not None:
            stored_ts_pair = cls._parse_timestep_pair(getattr(data, "timestep", None))
        return stored_asset, stored_quote, stored_ts_pair, stored_exchange

    @classmethod
    def _extract_stored_asset_and_quote(cls, stored_key, data):
        stored_asset, stored_quote, _, _ = cls._extract_stored_metadata(stored_key, data)
        return stored_asset, stored_quote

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
        asset_key = self._asset_key(asset)
        ts_key = self._parse_timestep_pair(timestep) or str(timestep)
        has_prefetch = callable(
            getattr(self._strategy, "_prefetch_indicator_history", None)
            or getattr(self._strategy, "get_historical_prices", None)
        )

        now = self._strategy.get_datetime()

        def _obj_key(sig) -> tuple:
            return (id(data_source), sig[0], asset_key, ts_key)

        def _cmp_ts(lhs, rhs) -> int | None:
            if lhs is None or rhs is None:
                return None
            try:
                lt = pd.Timestamp(lhs)
                rt = pd.Timestamp(rhs)
                if lt.tzinfo is not None and rt.tzinfo is not None:
                    rt = rt.tz_convert(lt.tzinfo)
                elif lt.tzinfo is not None and rt.tzinfo is None:
                    rt = rt.tz_localize(lt.tzinfo)
                elif lt.tzinfo is None and rt.tzinfo is not None:
                    rt = rt.tz_localize(None)
                if lt > rt:
                    return 1
                if lt < rt:
                    return -1
                return 0
            except Exception:
                return None

        def _ts_covers_now(last_ts_val, current_now) -> bool:
            cmp_val = _cmp_ts(last_ts_val, current_now)
            return bool(cmp_val is not None and cmp_val >= 0)

        def _now_not_advanced(prev_now, current_now) -> bool:
            if prev_now is None or current_now is None:
                return False
            cmp_val = _cmp_ts(current_now, prev_now)
            if cmp_val is not None:
                return cmp_val <= 0
            return prev_now == current_now

        df, store_sig = self._read_store_entry(data_source, asset, timestep, quote=quote, exchange=exchange)
        if not has_prefetch:
            return df
        if df is not None:
            if not isinstance(df.index, pd.DatetimeIndex):
                return df
            visible_bars = self._position_at(df.index, now) + 1
            raw_last_ts = store_sig[4] if store_sig is not None else (df.index[-1] if not df.empty else None)
            obj_key = _obj_key(store_sig) if store_sig is not None else None
            fetched_now = self._obj_fetch_now.get(obj_key) if obj_key is not None else None
            covers_now = _ts_covers_now(raw_last_ts, now) or _now_not_advanced(fetched_now, now)
            if required_length is not None:
                if visible_bars >= required_length and covers_now:
                    return df
            else:
                prev_full_sig = self._full_history_obj_sig.get(obj_key) if obj_key is not None else None
                same_full_frame = (
                    prev_full_sig is not None
                    and store_sig is not None
                    and store_sig[0] == prev_full_sig[0]
                    and store_sig[2] >= prev_full_sig[2]
                    and store_sig[3] == prev_full_sig[3]
                )
                if covers_now and (same_full_frame or visible_bars >= self._fallback_length):
                    return df

        prefetch_failed = False
        try:
            prefetch_timestep = (
                "day"
                if ts_key == (1, "day") and callable(getattr(data_source, "_finalize_day_frame", None))
                else timestep
            )
            history_kwargs = {"length": required_length or self._fallback_length, "timestep": prefetch_timestep}
            effective_quote = quote
            if (
                effective_quote is None
                and df is None
                and self._last_unmatched_multi_quote
                and getattr(self._strategy, "quote_asset", None) is not None
            ):
                effective_quote = self._strategy.quote_asset
            if effective_quote is not None:
                history_kwargs["quote"] = effective_quote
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
            prefetch_failed = True

        self._store_df_cache.clear()
        self._stored_data_index_key = None
        store_df, post_sig = self._read_store_entry(data_source, asset, timestep, quote=quote, exchange=exchange)

        bars_df = None
        if bars is not None:
            quote_ok = True
            if quote is not None:
                bars_quote = getattr(bars, "quote", None)
                if bars_quote is None and isinstance(getattr(bars, "asset", None), tuple) and len(bars.asset) > 1:
                    bars_quote = bars.asset[1]
                if bars_quote is not None and not self._quotes_match(bars_quote, quote):
                    quote_ok = False
            if quote_ok:
                candidate = getattr(bars, "df", None)
                if isinstance(candidate, pd.DataFrame) and not candidate.empty:
                    bars_df = candidate

        if prefetch_failed:
            return None

        if bars_df is None:
            # Never fall back to a pre-existing truncated or stale store frame after an empty
            # prefetch; only allow a store frame that prefetch itself just populated from empty.
            if store_sig is None and post_sig is not None and store_df is not None:
                post_key = _obj_key(post_sig)
                self._obj_fetch_now[post_key] = now
                if required_length is None:
                    self._full_history_obj_sig[post_key] = post_sig
                return store_df
            return None

        use_bars_df = store_df is None or store_df.empty or len(bars_df) > len(store_df)
        if not use_bars_df and not bars_df.empty and not store_df.empty:
            newer_end = _cmp_ts(bars_df.index[-1], store_df.index[-1])
            earlier_start = _cmp_ts(store_df.index[0], bars_df.index[0])
            if (newer_end is not None and newer_end > 0) or (earlier_start is not None and earlier_start > 0):
                use_bars_df = True

        chosen = bars_df if use_bars_df else store_df
        if post_sig is not None and chosen is store_df:
            post_key = _obj_key(post_sig)
            self._obj_fetch_now[post_key] = now
            if required_length is None:
                self._full_history_obj_sig[post_key] = post_sig
        return chosen

    def _read_store_df(self, data_source, asset, timestep, *, quote=None, exchange=None) -> pd.DataFrame | None:
        df, _ = self._read_store_entry(data_source, asset, timestep, quote=quote, exchange=exchange)
        return df

    def _read_store_entry(
        self,
        data_source,
        asset,
        timestep,
        *,
        quote=None,
        exchange=None,
    ) -> tuple[pd.DataFrame | None, tuple[int, int, int, Any, Any] | None]:
        if data_source is None or getattr(data_source, "_data_store", None) is None:
            return None, None
        now = self._strategy.get_datetime()
        if now != self._bar_slice_cache_now:
            self._bar_slice_cache_now = now
            self._bar_slice_cache.clear()
            self._store_df_cache.clear()
            self._recorded_slice_keys.clear()
        store = data_source._data_store
        store_len = len(store) if isinstance(store, dict) else 0
        store_obj_sig = 0
        if isinstance(store, dict) and store_len <= 128:
            values_snapshot = None
            for _ in range(5):
                try:
                    values_snapshot = list(store.values())
                    break
                except RuntimeError:
                    continue
            if values_snapshot is None:
                return None, None
            store_len = len(values_snapshot)
            store_obj_sig = (
                sum(
                    (id(v) * 31 + id(getattr(v, "df", None)) * 7 + len(getattr(v, "df", ()))) & 0xFFFFFFFFFFFFFFFF
                    for v in values_snapshot
                    if v is not None
                )
                & 0xFFFFFFFFFFFFFFFF
            )
        eff_quote_key = (
            self._asset_key(quote)
            if quote is not None
            else (
                "strat",
                self._asset_key(getattr(self._strategy, "quote_asset", None))
                if getattr(self._strategy, "quote_asset", None) is not None
                else None,
            )
        )
        cache_key = (
            id(data_source),
            id(store),
            store_len,
            getattr(data_source, "_data_store_revision", 0),
            store_obj_sig,
            self._asset_key(asset),
            str(timestep),
            eff_quote_key,
            self._normalize_exchange(exchange),
        )
        cached = self._store_df_cache.get(cache_key)
        if cached is not None:
            cached_data_obj, raw_df, cached_len, sliced_df, sig, cached_asset = cached
            if getattr(cached_data_obj, "df", None) is raw_df and len(raw_df) == cached_len:
                sync_fn = getattr(data_source, "_sync_futures_contract_metadata", None)
                if callable(sync_fn):
                    sync_fn(asset, cached_asset)
                return sliced_df, sig
        data_obj = self._find_in_store(data_source, asset, timestep, quote=quote, exchange=exchange)
        if data_obj is None or not hasattr(data_obj, "df"):
            return None, None
        df = data_obj.df
        if df is None or df.empty:
            return None, None
        stored_asset = getattr(data_obj, "asset", None)
        sync_fn = getattr(data_source, "_sync_futures_contract_metadata", None)
        if callable(sync_fn):
            sync_fn(asset, stored_asset)
        sig = (id(data_obj), id(df), len(df), df.index[0], df.index[-1])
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
            self._store_df_cache[cache_key] = (data_obj, df, len(df), sliced, sig, stored_asset)
            return sliced, sig
        self._store_df_cache[cache_key] = (data_obj, df, len(df), df, sig, stored_asset)
        return df, sig

    def _find_in_store(self, data_source, asset, timestep=None, *, quote=None, exchange=None):
        from lumibot.entities import Data

        store = data_source._data_store
        req_ts_pair = self._parse_timestep_pair(timestep) if timestep is not None else None
        if req_ts_pair == (1, "day"):
            finalize_day = getattr(data_source, "_finalize_day_frame", None)
            if callable(finalize_day):
                # RoutedBacktestingPandas returns raw Data slices unchanged only for IBKR daily
                # bars; open-labeled 24/7 crypto daily bars (Binance/Coinbase/public) and ThetaData
                # daily bars apply causal completed-day filtering in _finalize_day_frame and must
                # always flow through get_historical_prices instead of reading raw _data_store rows.
                ibkr_direct_day = False
                spec_fn = getattr(data_source, "_provider_spec_for_asset", None)
                if callable(spec_fn):
                    try:
                        base = asset[0] if isinstance(asset, tuple) else asset
                        ibkr_direct_day = base is not None and spec_fn(base).provider == "ibkr"
                    except Exception:
                        ibkr_direct_day = False
                if not ibkr_direct_day:
                    return None

        def matches_entry(stored_key, data):
            _, stored_quote, stored_ts_pair, stored_exch = self._extract_stored_metadata(stored_key, data)
            if not self._quotes_match(stored_quote, quote):
                return False
            if not self._exchange_matches(stored_exch, exchange, data_source):
                return False
            if timestep is not None:
                if req_ts_pair is not None and stored_ts_pair is not None:
                    if stored_ts_pair != req_ts_pair:
                        return False
                else:
                    stored_timestep = getattr(data, "timestep", None)
                    if stored_timestep is not None and stored_timestep != timestep:
                        return False
                # Mirror Data.get_bars' direct-slice boundary: only bypass get_historical_prices
                # when Data.get_bars itself slices self.df directly (native 1-bar minute/hour/day
                # or native multi-minute). All other cadences (e.g. IBKR hour/2hour stored under
                # Data.timestep="minute", or 2hour on Data.timestep="hour") must flow through
                # Data.get_bars so resampling and latest_complete_label semantics stay identical.
                if isinstance(data, Data) and req_ts_pair is not None:
                    req_qty, req_unit = req_ts_pair
                    base_ts = str(getattr(data, "timestep", "") or "").strip().lower()
                    if base_ts:
                        native_qty = getattr(data, "_native_timestep_quantity", None)
                        native_unit = str(getattr(data, "_native_timestep_unit", "") or "").strip().lower()
                        direct_native_1 = req_qty == 1 and req_unit == base_ts and base_ts in {"minute", "hour", "day"}
                        direct_native_multi_min = (
                            req_unit == "minute"
                            and base_ts == "minute"
                            and req_qty > 1
                            and native_qty is not None
                            and int(native_qty) == req_qty
                            and native_unit == "minute"
                        )
                        if not (direct_native_1 or direct_native_multi_min):
                            return False
            return True

        def _snapshot_store_items() -> list[tuple[Any, Any]]:
            for _ in range(5):
                try:
                    return list(store.items())
                except RuntimeError:
                    continue
            return []

        store_items_cache: list[tuple[Any, Any]] | None = None

        def _get_store_items() -> list[tuple[Any, Any]]:
            nonlocal store_items_cache
            if store_items_cache is None:
                store_items_cache = _snapshot_store_items()
            return store_items_cache

        def _disambiguate_unquoted_matches() -> tuple[bool, Any]:
            """When quote is None, inspect quote currencies across all cadences of ``asset``
            before applying cadence matching so a non-strategy quote on the requested cadence
            (e.g. GBP/EUR daily alongside GBP/USD minute on a USD strategy) never shadows
            strategy.quote_asset."""
            if quote is not None:
                return False, None
            items_snapshot = _get_store_items()
            matched: list[tuple[Any, Any]] = []
            all_asset_quotes: set[Any] = set()
            for stored_key, data in items_snapshot:
                stored_asset, stored_quote, _, _ = self._extract_stored_metadata(stored_key, data)
                if stored_asset != asset:
                    continue
                if stored_quote is not None:
                    all_asset_quotes.add(self._asset_key(stored_quote))
                if matches_entry(stored_key, data):
                    matched.append((stored_quote, data))
            strategy_quote = getattr(self._strategy, "quote_asset", None)
            asset_type_norm = str(getattr(asset, "asset_type", "") or "").strip().lower()
            is_crypto = asset_type_norm in {"crypto", "crypto_future"}
            allow_single_usd_stable = False
            if len(all_asset_quotes) == 1 and strategy_quote is not None and is_crypto:
                single_q = next(
                    (
                        self._extract_stored_metadata(sk, d)[1]
                        for sk, d in items_snapshot
                        if self._extract_stored_metadata(sk, d)[0] == asset
                        and self._extract_stored_metadata(sk, d)[1] is not None
                    ),
                    None,
                )
                strat_is_plain_usd = (
                    str(getattr(strategy_quote, "symbol", "") or "").strip().upper() == "USD"
                    and getattr(strategy_quote, "chain_id", None) is None
                    and not getattr(strategy_quote, "token_address", None)
                    and not getattr(strategy_quote, "outcome", None)
                )
                single_is_plain_usd_stable = (
                    single_q is not None
                    and str(getattr(single_q, "symbol", "") or "").strip().upper()
                    in {"USDT", "USDC", "BUSD", "TUSD", "USDP", "DAI", "FDUSD"}
                    and getattr(single_q, "chain_id", None) is None
                    and not getattr(single_q, "token_address", None)
                    and not getattr(single_q, "outcome", None)
                )
                allow_single_usd_stable = strat_is_plain_usd and single_is_plain_usd_stable
            strat_has_evm_or_outcome = strategy_quote is not None and (
                getattr(strategy_quote, "chain_id", None) is not None
                or bool(getattr(strategy_quote, "token_address", None))
                or bool(getattr(strategy_quote, "outcome", None))
            )
            needs_disambiguation = len(all_asset_quotes) > 1 or (
                strategy_quote is not None
                and bool(all_asset_quotes)
                and not allow_single_usd_stable
                and (asset_type_norm in {"forex", "crypto", "crypto_future"} or strat_has_evm_or_outcome)
            )
            if not needs_disambiguation:
                return False, None
            if strategy_quote is not None:
                for stored_quote, data in matched:
                    if stored_quote == strategy_quote:
                        return True, data
                for stored_quote, data in matched:
                    if self._quotes_match(stored_quote, strategy_quote):
                        return True, data
                for stored_quote, data in matched:
                    if stored_quote is None:
                        return True, data
            return True, None

        self._last_unmatched_multi_quote = False
        handled_multi_quote, disambiguated = _disambiguate_unquoted_matches()
        if handled_multi_quote:
            if disambiguated is None:
                self._last_unmatched_multi_quote = True
            return disambiguated

        build_keys = getattr(data_source, "_build_dataset_keys", None)
        norm_ts = getattr(data_source, "_normalize_timestep_key", None)
        if callable(build_keys) and callable(norm_ts) and timestep is not None:
            try:
                ds_key = norm_ts(timestep)
                canonical_key, _ = build_keys(asset, quote, ds_key, exchange)
                if canonical_key in store and matches_entry(canonical_key, store[canonical_key]):
                    return store[canonical_key]
            except Exception:
                pass

        if hasattr(data_source, "find_asset_in_data_store"):
            for ts_arg in (timestep, None):
                key = None
                try:
                    if quote is not None:
                        key = (
                            data_source.find_asset_in_data_store(asset, quote=quote, timestep=ts_arg)
                            if ts_arg
                            else data_source.find_asset_in_data_store(asset, quote=quote)
                        )
                    else:
                        key = (
                            data_source.find_asset_in_data_store(asset, timestep=ts_arg)
                            if ts_arg
                            else data_source.find_asset_in_data_store(asset)
                        )
                except TypeError:
                    try:
                        if quote is not None:
                            key = data_source.find_asset_in_data_store(asset, quote=quote)
                        else:
                            key = data_source.find_asset_in_data_store(asset)
                    except TypeError:
                        try:
                            key = data_source.find_asset_in_data_store(asset)
                        except Exception:
                            key = None
                    except Exception:
                        key = None
                except Exception:
                    key = None
                if key is not None and key in store and matches_entry(key, store[key]):
                    return store[key]
        for stored_key, data in _get_store_items():
            stored_asset, _, _, _ = self._extract_stored_metadata(stored_key, data)
            if stored_asset == asset and matches_entry(stored_key, data):
                return data
        return None

    def _compute(self, df, name, kwargs, custom_fn):
        if custom_fn is not None:
            return custom_fn(df, **kwargs)
        if name == "fibonacci":
            return self._fibonacci_range(df, **kwargs)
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
