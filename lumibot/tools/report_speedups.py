"""Speed-ups for the end-of-backtest reports that never change a report number.

Two pieces of work used to sit on the critical path after every backtest:

1. Importing the report stack (QuantStats, scipy.stats, matplotlib). It only started once
   the simulation had finished. ``prewarm_report_imports()`` starts it in a background
   thread when a backtest that will write a tearsheet begins, so it overlaps with data
   setup and the simulation. ``wait_for_report_imports()`` joins it before the report is
   built. The modules are the same modules, so the output is identical.

2. Recomputing the drawdown table of the same drawdown series. QuantStats asks for
   ``stats.drawdown_details`` 13 times per tearsheet (metrics for the HTML, metrics again
   for the JSON, the worst-drawdowns table, the drawdown plot) for only a few distinct
   series. ``report_computation_cache()`` remembers the table per exact input (dates,
   values, dtype, name/columns) for the duration of one report and hands every caller its
   own copy, so callers cannot affect each other.

3. Downloading the risk-free rate (^IRX) after the simulation. ``prefetch_risk_free_rate()``
   starts it when the backtest starts (see the section below).

Switches (all on by default):
- ``LUMIBOT_PREFETCH_RISK_FREE_RATE=0`` turns the risk-free rate prefetch off.
- ``LUMIBOT_PREWARM_REPORT_IMPORTS=0`` turns the background import off.
- ``LUMIBOT_REPORT_DRAWDOWN_CACHE=0`` turns the table cache (drawdowns and period aggregations) off.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import json
import os
import sys
import threading

_REPORT_MODULES = (
    "quantstats_lumi",
    "quantstats_lumi.stats",
    "quantstats_lumi.reports",
    "quantstats_lumi.plots",
)

_prewarm_lock = threading.Lock()
_prewarm_thread: threading.Thread | None = None
_prewarm_requested = False


def _env_enabled(name: str) -> bool:
    value = os.environ.get(name)
    if value is None:
        return True
    return value.strip().lower() not in {"0", "false", "no", "off"}


def _import_report_modules() -> None:
    for module_name in _REPORT_MODULES:
        try:
            importlib.import_module(module_name)
        except Exception:
            # The report path imports these again and reports any real error there.
            return


def prewarm_report_imports() -> threading.Thread | None:
    """Start importing the report stack in a daemon thread (once per process)."""
    global _prewarm_thread
    if not _env_enabled("LUMIBOT_PREWARM_REPORT_IMPORTS"):
        return None
    with _prewarm_lock:
        if _prewarm_thread is None:
            _prewarm_thread = threading.Thread(
                target=_import_report_modules,
                name="lumibot-report-import-prewarm",
                daemon=True,
            )
            _prewarm_thread.start()
        return _prewarm_thread


def request_report_prewarm() -> None:
    """Schedule background report imports to start right after ``initialize()``.

    Deferring until after ``initialize()`` eliminates ~2-3 s of startup GIL contention
    against strategy setup and data loading. Every report, tearsheet, plot, QuantStats,
    and Matplotlib entry point calls ``wait_for_report_imports()`` (under ``_prewarm_lock``)
    so short backtests can never observe a half-imported module.
    """
    global _prewarm_requested
    if not _env_enabled("LUMIBOT_PREWARM_REPORT_IMPORTS"):
        return
    with _prewarm_lock:
        _prewarm_requested = True


def clear_report_prewarm_request() -> None:
    """Drop a request left by an earlier backtest in this process that never took a step.

    Called at the start of every backtest so only that backtest's own settings decide
    whether the report import starts.
    """
    global _prewarm_requested
    with _prewarm_lock:
        _prewarm_requested = False


def start_requested_report_prewarm() -> None:
    """Start the requested background import (no-op when none was requested)."""
    global _prewarm_requested
    with _prewarm_lock:
        if not _prewarm_requested:
            return
        _prewarm_requested = False
    prewarm_report_imports()


def wait_for_report_imports() -> None:
    """Wait for any started background import and cancel any unstarted request."""
    global _prewarm_requested
    with _prewarm_lock:
        _prewarm_requested = False
        thread = _prewarm_thread
    if thread is not None and thread is not threading.current_thread():
        thread.join()


# ---- Risk-free rate prefetch -------------------------------------------------------------
# The backtest statistics and tearsheet read the 13-week Treasury rate (^IRX) for the last
# simulated day. On a fresh machine that is a Yahoo download (two deliberate 2-5 s
# rate-limit sleeps plus the request: about 7-10 s) that used to start only after the
# simulation ended. The prefetch downloads the same series through the same YahooHelper
# cache path in a background thread when the backtest starts; the rate lookup joins it
# first, then reads the cached series exactly as before. Only YahooHelper (static, its own
# pickle cache and the thread-safe remote cache manager) is touched: no broker, router or
# data-source state.

_risk_free_lock = threading.Lock()
_risk_free_threads: dict[object, threading.Thread] = {}


def _prefetch_risk_free_series(last_needed_datetime) -> None:
    try:
        from lumibot.tools.yahoo_helper import YahooHelper

        YahooHelper.get_symbol_data("^IRX", last_needed_datetime=last_needed_datetime)
    except Exception:
        # The real lookup at report time fetches again and handles any error as before.
        return


def prefetch_risk_free_rate(last_needed_datetime) -> threading.Thread | None:
    """Start downloading the risk-free series needed up to ``last_needed_datetime``."""
    if last_needed_datetime is None or not _env_enabled("LUMIBOT_PREFETCH_RISK_FREE_RATE"):
        return None
    key = getattr(last_needed_datetime, "date", lambda: last_needed_datetime)()
    with _risk_free_lock:
        thread = _risk_free_threads.get(key)
        if thread is None:
            thread = threading.Thread(
                target=_prefetch_risk_free_series,
                args=(last_needed_datetime,),
                name="lumibot-risk-free-prefetch",
                daemon=True,
            )
            _risk_free_threads[key] = thread
            thread.start()
        return thread


def wait_for_risk_free_prefetch() -> None:
    """Wait for any started risk-free download so a lookup never downloads it twice."""
    if not _risk_free_threads:
        return
    with _risk_free_lock:
        threads = [t for t in _risk_free_threads.values() if t.is_alive()]
    if not threads:
        return
    current = threading.current_thread()
    for thread in threads:
        if thread is not current:
            thread.join()


def drawdown_cache_enabled() -> bool:
    return _env_enabled("LUMIBOT_REPORT_DRAWDOWN_CACHE")


def _fingerprint(obj) -> str | None:
    """Exact content key for a pandas Series/DataFrame, or None when not cacheable."""
    import numpy as np
    import pandas as pd

    if not isinstance(obj, (pd.Series, pd.DataFrame)):
        return None
    digest = hashlib.sha1()
    index = obj.index
    digest.update(type(obj).__name__.encode())
    digest.update(repr(obj.shape).encode())
    digest.update(str(index.dtype).encode())
    digest.update(str(getattr(index, "tz", None)).encode())
    digest.update(repr(index.name).encode())
    if hasattr(index, "asi8"):
        digest.update(np.ascontiguousarray(index.asi8).tobytes())
    else:
        digest.update(repr(index.tolist()).encode())
    if isinstance(obj, pd.Series):
        columns = [(obj.name, obj)]
    else:
        digest.update(repr(list(obj.columns)).encode())
        columns = [(label, obj.iloc[:, position]) for position, label in enumerate(obj.columns)]
    for label, column in columns:
        digest.update(repr(label).encode())
        digest.update(str(column.dtype).encode())
        values = column.to_numpy()
        if values.dtype == object:
            digest.update(repr(values.tolist()).encode())
        else:
            digest.update(np.ascontiguousarray(values).tobytes())
    return digest.hexdigest()


def _drawdown_details_key(args, kwargs):
    if kwargs or len(args) != 1:
        return None
    return _fingerprint(args[0])


def _aggregate_returns_key(args, kwargs):
    # aggregate_returns(returns, period=None, compounded=True). With no period (or a daily
    # one) it hands back the caller's own object; that identity is kept by not caching.
    params = dict(zip(("returns", "period", "compounded"), args))
    if len(args) > 3:
        return None
    params.update(kwargs)
    if set(params) - {"returns", "period", "compounded"}:
        return None
    period = params.get("period")
    if not isinstance(period, str) or "day" in period:
        return None
    compounded = params.get("compounded", True)
    if not isinstance(compounded, bool):
        return None
    returns_key = _fingerprint(params.get("returns"))
    if returns_key is None:
        return None
    return f"{returns_key}|{period}|{compounded}"


_REPORTS_METRICS_POS_NAMES = (
    "returns",
    "benchmark",
    "rf",
    "display",
    "mode",
    "sep",
    "compounded",
    "periods_per_year",
    "prepare_returns",
    "match_dates",
)


def _reports_metrics_key(args, kwargs):
    if len(args) > len(_REPORTS_METRICS_POS_NAMES):
        return None
    params = dict(zip(_REPORTS_METRICS_POS_NAMES, args))
    params.update(kwargs)
    # Only cache pure non-printing metrics calls (used identically by html() and metrics_json()).
    if params.get("display", True) is not False:
        return None
    returns_key = _fingerprint(params.pop("returns", None))
    if returns_key is None:
        return None
    benchmark = params.pop("benchmark", None)
    if benchmark is None:
        bench_key = "None"
        params.pop("benchmark_title", None)
    else:
        bench_key = _fingerprint(benchmark)
        if bench_key is None:
            return None
        params.setdefault("benchmark_title", "Benchmark")
    sep = bool(params.pop("sep", False))
    params.setdefault("rf", 0.0)
    params.setdefault("mode", "basic")
    params.setdefault("compounded", True)
    params.setdefault("periods_per_year", 365)
    params.setdefault("prepare_returns", True)
    params.setdefault("match_dates", True)
    params.setdefault("strategy_title", "Strategy")
    params.setdefault("risk_capital", None)
    if not params.get("custom_metrics"):
        params["custom_metrics"] = None
    try:
        rest_key = json.dumps(params, sort_keys=True, default=repr)
    except Exception:
        return None
    return (f"{returns_key}|{bench_key}|{rest_key}", sep)


_PREPARE_RETURNS_SKIP_RF = frozenset({
    "_prepare_benchmark",
    "cagr",
    "gain_to_pain_ratio",
    "rolling_volatility",
})


_patch_lock = threading.Lock()
_patch_refcount = 0
_patch_state: list[tuple[object, str, object, object]] = []
_thread_cache_local = threading.local()


def _make_fast_prepare_returns_dispatcher(qs_utils, orig_prepare):
    import numpy as _np
    import pandas as _pd

    orig_is_builtin_qs = (
        getattr(orig_prepare, "__module__", None) == "quantstats_lumi.utils"
        and getattr(orig_prepare, "__name__", None) == "_prepare_returns"
    )
    if not orig_is_builtin_qs:
        # Preserve caller-patched `_prepare_returns` (e.g. unit-test lambdas with narrower
        # signatures like `lambda s: s`) without wrapping or adding keyword arguments.
        return orig_prepare

    def _dispatch_prepare_returns(data, rf=0.0, nperiods=None):
        """Identical to ``quantstats_lumi.utils._prepare_returns`` using ``sys._getframe(1)``
        instead of ``inspect.stack()[1][3]`` (which parsed 160+ source files from disk per report).

        Preserves exact caller-sensitive ``rf`` skip semantics (``gain_to_pain_ratio``, ``cagr``,
        ``_prepare_benchmark``, ``rolling_volatility``) for BOTH cached threads AND concurrent
        uncached threads outside ``report_computation_cache()``!
        """
        try:
            function = sys._getframe(1).f_code.co_name
        except Exception:
            function = ""
        stack = getattr(_thread_cache_local, "stack", None)
        if not stack:
            # orig_prepare reads inspect.stack()[1][3], which sees this dispatcher instead of
            # the real caller; suppress rf explicitly when the real caller skips excess returns.
            effective_rf = 0.0 if function in _PREPARE_RETURNS_SKIP_RF else rf
            return orig_prepare(data, rf=effective_rf, nperiods=nperiods)
        data = data.copy()
        if isinstance(data, _pd.DataFrame):
            for col in data.columns:
                col_valid = data[col].dropna()
                if not col_valid.empty and col_valid.min() >= 0 and col_valid.max() > 1:
                    data[col] = data[col].pct_change()
        elif data.min() >= 0 and data.max() > 1:
            data = data.pct_change()

        data = data.replace([_np.inf, -_np.inf], float("NaN"))
        if isinstance(data, (_pd.DataFrame, _pd.Series)):
            data = data.fillna(0).replace([_np.inf, -_np.inf], float("NaN"))

        if function not in _PREPARE_RETURNS_SKIP_RF and rf > 0:
            return qs_utils.to_excess_returns(data, rf, nperiods)
        return data

    return _dispatch_prepare_returns


# (module, function, key builder). Each function is pure: the same input gives the same
# table. Callers receive a deep copy, so nothing one caller does reaches another.
_CACHED_FUNCTIONS = (
    ("quantstats_lumi.stats", "drawdown_details", _drawdown_details_key),
    ("quantstats_lumi.utils", "aggregate_returns", _aggregate_returns_key),
    ("quantstats_lumi.reports", "metrics", _reports_metrics_key),
)


def _restore_patch_state_locked() -> None:
    # Restore only our own dispatchers; never clobber a replacement made by someone else.
    for module, function_name, original, dispatcher in reversed(_patch_state):
        if getattr(module, function_name, None) is dispatcher:
            setattr(module, function_name, original)
    _patch_state.clear()


def _install_cached_functions_locked() -> None:
    for module_name, function_name, key_builder in _CACHED_FUNCTIONS:
        module = importlib.import_module(module_name)
        original = getattr(module, function_name)
        cache_slot = (module_name, function_name)

        if function_name == "metrics":
            def cached(
                *args,
                _original=original,
                _slot=cache_slot,
                _key_builder=key_builder,
                **kwargs,
            ):
                stack = getattr(_thread_cache_local, "stack", None)
                if not stack:
                    return _original(*args, **kwargs)
                _cache = stack[-1][_slot]
                try:
                    key = _key_builder(args, kwargs)
                except Exception:
                    key = None
                if key is None:
                    return _original(*args, **kwargs)
                if key not in _cache:
                    base_key, sep = key
                    # quantstats_lumi.reports.metrics(sep=False) differs from sep=True solely by
                    # dropping blank "" separator rows at the end; reuse html()'s table directly.
                    if not sep and (base_key, True) in _cache:
                        with_sep = _cache[(base_key, True)]
                        if hasattr(with_sep, "index"):
                            _cache[key] = with_sep[with_sep.index != ""]
                        else:
                            _cache[key] = _original(*args, **kwargs)
                    else:
                        _cache[key] = _original(*args, **kwargs)
                result = _cache[key]
                return result.copy(deep=True) if hasattr(result, "copy") else result
        else:
            def cached(
                *args,
                _original=original,
                _slot=cache_slot,
                _key_builder=key_builder,
                **kwargs,
            ):
                stack = getattr(_thread_cache_local, "stack", None)
                if not stack:
                    return _original(*args, **kwargs)
                _cache = stack[-1][_slot]
                try:
                    key = _key_builder(args, kwargs)
                except Exception:
                    key = None
                if key is None:
                    return _original(*args, **kwargs)
                if key not in _cache:
                    _cache[key] = _original(*args, **kwargs)
                result = _cache[key]
                return result.copy(deep=True) if hasattr(result, "copy") else result

        setattr(module, function_name, cached)
        _patch_state.append((module, function_name, original, cached))

    qs_utils = importlib.import_module("quantstats_lumi.utils")
    orig_prepare = getattr(qs_utils, "_prepare_returns", None)
    if callable(orig_prepare):
        fast_prepare = _make_fast_prepare_returns_dispatcher(qs_utils, orig_prepare)
        setattr(qs_utils, "_prepare_returns", fast_prepare)
        _patch_state.append((qs_utils, "_prepare_returns", orig_prepare, fast_prepare))


@contextlib.contextmanager
def report_computation_cache():
    """Cache pure QuantStats tables per exact input for the duration of one report.

    Thread-safe and re-entrant: global QuantStats dispatchers are refcounted under a lock and
    each active context keeps its own isolated per-thread cache dictionary, so overlapping
    threads never leak or clobber monkey-patches on unwind.
    """
    global _patch_refcount
    if not drawdown_cache_enabled():
        yield
        return

    acquired = False
    with _patch_lock:
        if _patch_refcount == 0:
            try:
                _install_cached_functions_locked()
            except Exception:
                _restore_patch_state_locked()
                acquired = False
            else:
                _patch_refcount = 1
                acquired = True
        else:
            _patch_refcount += 1
            acquired = True

    if not acquired:
        yield
        return

    ctx_caches = {(m, f): {} for m, f, _ in _CACHED_FUNCTIONS}
    stack = getattr(_thread_cache_local, "stack", None)
    if stack is None:
        stack = []
        _thread_cache_local.stack = stack
    stack.append(ctx_caches)
    try:
        yield
    finally:
        stack.pop()
        with _patch_lock:
            _patch_refcount -= 1
            if _patch_refcount <= 0:
                _patch_refcount = 0
                _restore_patch_state_locked()
