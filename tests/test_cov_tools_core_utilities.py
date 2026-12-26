"""Comprehensive offline unit tests for core lumibot.tools utility modules:
helpers, lumibot_logger, candles, decorators, debugers, pandas, types, lumibot_time.
"""

from __future__ import annotations

import builtins
import csv
import datetime as dt
import io
import logging
import os
import sys
import threading
import time
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest
import pytz

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.tools import (
    candles,
    debugers,
    decorators,
    helpers,
    lumibot_logger,
    lumibot_time,
    pandas as lb_pandas,
    types as lb_types,
)


# ---------------------------------------------------------------------------
# 1. lumibot/tools/debugers.py
# ---------------------------------------------------------------------------


def test_perf_counters_accumulate_and_singleton():
    pc = debugers.PerfCounters()
    pc.add_counter("step_a")
    assert pc.counters["step_a"] == [0, 0]

    pc.tic_counter("step_a")
    _ = sum(range(100))
    pc.toc_counter("step_a")
    first_elapsed = pc.counters["step_a"][0]
    assert first_elapsed >= 0

    pc.tic_counter("step_a")
    _ = sum(range(100))
    pc.toc_counter("step_a")
    assert pc.counters["step_a"][0] >= first_elapsed

    assert isinstance(debugers.perf_counters, debugers.PerfCounters)


# ---------------------------------------------------------------------------
# 2. lumibot/tools/lumibot_time.py
# ---------------------------------------------------------------------------


def test_lumibot_time_warning_sleep_authorized_and_regular_threads(monkeypatch):
    calls = []
    monkeypatch.setattr(lumibot_time, "default_time_sleep", lambda s: calls.append(s))
    monkeypatch.setattr(lumibot_time, "warned_against_calling_time_sleep", False)

    # Authorized thread name does not flip warned flag
    t = threading.Thread(
        target=lambda: lumibot_time.warning_time_sleep(0.01),
        name="worker_requesting_data_1",
    )
    t.start()
    t.join()
    assert calls == [0.01]
    assert lumibot_time.warned_against_calling_time_sleep is False

    # Regular thread flips warned flag on first call
    t2 = threading.Thread(
        target=lambda: lumibot_time.warning_time_sleep(0.02),
        name="strategy_main_loop",
    )
    t2.start()
    t2.join()
    assert calls == [0.01, 0.02]
    assert lumibot_time.warned_against_calling_time_sleep is True

    # Subsequent call when already warned still delegates to default_time_sleep
    lumibot_time.warning_time_sleep(0.03)
    assert calls == [0.01, 0.02, 0.03]


# ---------------------------------------------------------------------------
# 3. lumibot/tools/decorators.py
# ---------------------------------------------------------------------------


def test_decorators_static_frames_snatch_append_and_execute_after(monkeypatch):
    # staticdecorator
    class Holder:
        @staticmethod
        def add(x, y):
            return x + y

    callable_static = decorators.staticdecorator(Holder.__dict__["add"])
    assert callable_static(3, 4) == 7

    # call_function_get_frame with regular function + existing profiler hook
    profile_events = []

    def prev_prof(frame, event, arg):
        profile_events.append(event)

    def sample_fn(a, b):
        computed = a * b + 1
        return computed

    orig_profile = sys.getprofile()
    sys.setprofile(prev_prof)
    try:
        frame_snap, res = decorators.call_function_get_frame(sample_fn, 3, 5)
        restored = sys.getprofile()
    finally:
        sys.setprofile(orig_profile)

    assert restored is prev_prof
    assert res == 16
    assert frame_snap.f_locals["computed"] == 16
    assert len(profile_events) > 0

    # Bound method (__func__)
    class Calc:
        def compute(self, n):
            doubled = n * 2
            return doubled

    snap_m, res_m = decorators.call_function_get_frame(Calc().compute, 7)
    assert res_m == 14
    assert snap_m.f_locals["doubled"] == 14

    # snatch_locals sets module-level decorators.store
    @decorators.snatch_locals({})
    def snatched(x):
        secret_local = x + 10
        return secret_local

    try:
        assert snatched(5) == 15
        assert decorators.store["secret_local"] == 15
    finally:
        if hasattr(decorators, "store"):
            delattr(decorators, "store")

    # append_locals attaches .locals on wrapper (both normal and None frame)
    @decorators.append_locals
    def appended(v):
        tag = f"val-{v}"
        return tag

    assert appended(9) == "val-9"
    assert appended.locals["tag"] == "val-9"

    with monkeypatch.context() as mp:
        mp.setattr(decorators, "call_function_get_frame", lambda f, *a, **k: (None, f(*a, **k)))
        assert appended(10) == "val-10"
        assert appended.locals is None

    # Verify profiler hook protocol directly (covers non-return, target return, and previous_profile chaining)
    chained = []

    def prev_hook(frame, event, arg):
        chained.append(event)

    captured_hook = []
    real_setprofile = sys.setprofile

    def spy_setprofile(fn):
        if fn is not None and fn is not prev_hook:
            captured_hook.append(fn)
        real_setprofile(fn)

    orig_profile_2 = sys.getprofile()
    sys.setprofile(prev_hook)
    monkeypatch.setattr(sys, "setprofile", spy_setprofile)
    try:
        decorators.call_function_get_frame(sample_fn, 2, 4)
    finally:
        monkeypatch.setattr(sys, "setprofile", real_setprofile)
        sys.setprofile(orig_profile_2)

    assert len(captured_hook) == 1
    fake_frame = SimpleNamespace(f_code=sample_fn.__code__, f_locals={"a": 2, "b": 4})
    captured_hook[0](fake_frame, "call", None)
    captured_hook[0](fake_frame, "return", 9)
    assert "call" in chained and "return" in chained

    # execute_after runs actions strictly after decorated function
    order = []

    @decorators.execute_after([lambda: order.append("after1"), lambda: order.append("after2")])
    def work(label):
        order.append(f"main:{label}")

    work("ok")
    assert order == ["main:ok", "after1", "after2"]


# ---------------------------------------------------------------------------
# 4. lumibot/tools/pandas.py
# ---------------------------------------------------------------------------


def test_pandas_utilities():
    # day_deduplicate: unique index returns copy unchanged
    idx_unique = pd.date_range("2024-01-01", periods=2, freq="D")
    df_u = pd.DataFrame({"val": [1, 2], "return": [0.1, 0.2]}, index=idx_unique)
    dedup_u = lb_pandas.day_deduplicate(df_u)
    assert dedup_u.equals(df_u)
    assert dedup_u is not df_u

    # day_deduplicate: duplicate timestamps compound 'return' & sum 'cash_*_period'
    t1 = pd.Timestamp("2024-01-01 10:00")
    t2 = pd.Timestamp("2024-01-02 10:00")
    df_dup = pd.DataFrame(
        {
            "val": [100, 110, 120],
            "return": [0.10, 0.20, -0.05],
            "cash_deposits_period": [50.0, 25.0, 0.0],
            "other_cash": [1.0, 2.0, 3.0],
            0: ["a", "b", "c"],
        },
        index=[t1, t1, t2],
    )
    dedup = lb_pandas.day_deduplicate(df_dup)
    assert len(dedup) == 2
    assert dedup.loc[t1, "val"] == 110  # tail(1)
    assert dedup.loc[t1, "return"] == pytest.approx((1.10 * 1.20) - 1.0)
    assert dedup.loc[t1, "cash_deposits_period"] == pytest.approx(75.0)
    assert dedup.loc[t1, "other_cash"] == 2.0

    # day_deduplicate without 'return' column
    df_no_ret = pd.DataFrame({"val": [1, 2]}, index=[t1, t1])
    assert lb_pandas.day_deduplicate(df_no_ret).loc[t1, "val"] == 2

    # is_daily_data
    assert lb_pandas.is_daily_data(pd.DataFrame({"a": [1, 2]}, index=pd.date_range("2024-01-01", periods=2, freq="D"))) is True
    assert lb_pandas.is_daily_data(pd.DataFrame({"a": [1, 2]}, index=[t1, t2])) is False

    # fill_void: interior gap AND trailing gap before end
    df_gap = pd.DataFrame(
        {"price": [10.0, 20.0, 30.0]},
        index=[pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-05")],
    )
    filled = lb_pandas.fill_void(df_gap, dt.timedelta(days=1), pd.Timestamp("2024-01-07"))
    assert len(filled) == 7
    assert filled.loc[pd.Timestamp("2024-01-03"), "price"] == 20.0
    assert filled.loc[pd.Timestamp("2024-01-04"), "price"] == 20.0
    assert filled.loc[pd.Timestamp("2024-01-06"), "price"] == 30.0
    assert filled.loc[pd.Timestamp("2024-01-07"), "price"] == 30.0

    # fill_void when last index >= end (no trailing fill) and on empty DataFrame
    filled_no_tail = lb_pandas.fill_void(df_gap, dt.timedelta(days=1), pd.Timestamp("2024-01-05"))
    assert len(filled_no_tail) == 5
    empty_filled = lb_pandas.fill_void(df_gap.iloc[:0], dt.timedelta(days=1), pd.Timestamp("2024-01-05"))
    assert empty_filled.empty

    # Display option helpers (save & restore options cleanly)
    saved_opts = {
        k: pd.get_option(k)
        for k in ("display.max_columns", "display.max_colwidth", "display.max_rows", "display.width", "display.float_format")
    }
    try:
        lb_pandas.print_full_pandas_dataframes()
        assert pd.get_option("display.max_columns") is None
        assert pd.get_option("display.width") == 1000
        lb_pandas.set_pandas_float_display_precision(3)
        assert pd.get_option("display.float_format")(1.23456) == "1.235"
    finally:
        for k, v in saved_opts.items():
            pd.set_option(k, v)

    # prettify_dataframe_with_decimals
    df_dec = pd.DataFrame(
        {
            "dec": [Decimal("1.23456")],
            "flt": [np.float64(2.5)],
            "num": [np.int64(7)],
            "txt": ["AAPL"],
        }
    )
    pretty = lb_pandas.prettify_dataframe_with_decimals(df_dec, decimal_places=2)
    assert "1.23" in pretty
    assert "2.50" in pretty
    assert "7.00" in pretty
    assert "AAPL" in pretty


# ---------------------------------------------------------------------------
# 5. lumibot/tools/types.py
# ---------------------------------------------------------------------------


def test_types_strenum_and_numeric_checks():
    class Side(lb_types.StrEnum):
        BUY = "buy"
        SELL = "sell"

    from enum import Enum

    class Other(Enum):
        BUY = "buy"

    assert str(Side.BUY) == "buy"
    assert Side.BUY == Side.BUY
    assert Side.BUY == "buy"
    assert not (Side.BUY == "sell")
    assert not (Side.BUY == Other.BUY)
    assert not (Side.BUY == 123)
    assert {Side.BUY: 1}[Side.BUY] == 1

    # check_numeric: nullable, string/Decimal conversion, errors, positive/strict, ratio
    assert lb_types.check_numeric(None, float, "err", nullable=True) is None
    assert lb_types.check_numeric("3.25", float, "err") == pytest.approx(3.25)
    assert lb_types.check_numeric(5, Decimal, "err") == Decimal(5)
    assert lb_types.check_numeric(Decimal("2.5"), Decimal, "err") == Decimal("2.5")

    with pytest.raises(ValueError, match="bad num"):
        lb_types.check_numeric("not_a_num", float, "bad num")

    with pytest.raises(ValueError, match="bad dec"):
        lb_types.check_numeric("nope", Decimal, "bad dec")

    # allow_negative=False, positive=True, strict=True/False
    assert lb_types.check_numeric(1.0, float, "err", positive=True, strict=True, allow_negative=False) == 1.0
    with pytest.raises(ValueError):
        lb_types.check_numeric(0.0, float, "err", positive=True, strict=True, allow_negative=False)
    with pytest.raises(ValueError):
        lb_types.check_numeric(-1.0, float, "err", positive=True, strict=True, allow_negative=False)

    assert lb_types.check_numeric(0.0, float, "err", positive=True, strict=False, allow_negative=False) == 0.0
    with pytest.raises(ValueError):
        lb_types.check_numeric(-0.1, float, "err", positive=True, strict=False, allow_negative=False)

    # allow_negative=False, positive=False
    assert lb_types.check_numeric(-5.0, float, "err", positive=False, allow_negative=False) == -5.0

    # ratio checks
    assert lb_types.check_numeric(0.5, float, "err", ratio=True) == 0.5
    assert lb_types.check_numeric(-0.5, float, "err", ratio=True) == -0.5
    with pytest.raises(ValueError):
        lb_types.check_numeric(1.2, float, "err", ratio=True)
    with pytest.raises(ValueError):
        lb_types.check_numeric(-1.2, float, "err", ratio=True)

    # check_positive / check_quantity / check_price
    assert lb_types.check_positive("10", float, custom_message="extra", strict=True) == 10.0
    assert lb_types.check_positive(5, int, strict=False) == 5
    with pytest.raises(ValueError, match="extra"):
        lb_types.check_positive("bad", float, custom_message="extra", strict=True)

    assert lb_types.check_quantity("2.5", custom_message="qty msg") == Decimal("2.5")
    assert lb_types.check_quantity(3) == Decimal(3)

    assert lb_types.check_price(None, nullable=True) is None
    assert lb_types.check_price("12.34", custom_message="px") == pytest.approx(12.34)
    with pytest.raises(ValueError, match="px"):
        lb_types.check_price(-5.0, custom_message="px", allow_negative=False)


# ---------------------------------------------------------------------------
# 6. lumibot/tools/candles.py
# ---------------------------------------------------------------------------


def test_candles_timeframes_source_selection_and_batch():
    assert candles.parse_timeframe(pd.Timedelta(minutes=5)) == pd.Timedelta(minutes=5)
    assert candles.parse_timeframe(dt.timedelta(hours=2)) == pd.Timedelta(hours=2)
    assert candles.parse_timeframe("15min") == pd.Timedelta(minutes=15)
    assert candles.parse_timeframe("minute") == pd.Timedelta(minutes=1)
    assert candles.parse_timeframe("30s") == pd.Timedelta(seconds=30)
    assert candles.parse_timeframe("2 days") == pd.Timedelta(days=2)

    for bad in ("", "1M", "1w", "5foo", "123", 123, "0m", pd.Timedelta(seconds=-5)):
        with pytest.raises(ValueError):
            candles.parse_timeframe(bad)

    assert candles.timeframe_label("1d") == "1d"
    assert candles.timeframe_label("2h") == "2h"
    assert candles.timeframe_label("15m") == "15m"
    assert candles.timeframe_label("45s") == "45s"
    with pytest.raises(ValueError, match="whole number of seconds"):
        candles.timeframe_label(pd.Timedelta(milliseconds=500))

    # choose_candle_source
    assert candles.choose_candle_source("15m", {"1m": "1m", "15m": "15m", "1M": "1M"}) == ("15m", False)
    assert candles.choose_candle_source("15m", ["1m", "5m", "1w"]) == ("1m", True)
    assert candles.choose_candle_source("1h", ["5m", "15m", "4h"], fallback="1m") == ("15m", True)
    with pytest.raises(ValueError, match="no native timeframe"):
        candles.choose_candle_source("7m", ["5m", "15m"])

    # resample_ohlcv
    idx = pd.date_range("2024-06-01 00:00", periods=10, freq="1min", tz="UTC")
    df = pd.DataFrame(
        {
            "open": np.arange(10, 20, dtype=float),
            "high": np.arange(11, 21, dtype=float),
            "low": np.arange(9, 19, dtype=float),
            "close": np.arange(10.5, 20.5, dtype=float),
            "volume": [100.0] * 10,
        },
        index=idx,
    )
    r5 = candles.resample_ohlcv(df.iloc[::-1], "5m", origin="epoch")
    assert len(r5) == 2
    assert r5.iloc[0]["open"] == 10.0
    assert r5.iloc[0]["high"] == 15.0
    assert r5.iloc[0]["low"] == 9.0
    assert r5.iloc[0]["close"] == 14.5
    assert r5.iloc[0]["volume"] == 500.0

    # Pandas-only rule ("W"), sort=False, custom agg, dropna modes
    r_week = candles.resample_ohlcv(df, "W", sort=False, dropna="any")
    assert len(r_week) == 1
    r_none = candles.resample_ohlcv(df, "5m", dropna=None)
    assert len(r_none) == 2
    r_vol_only = candles.resample_ohlcv(df[["volume"]], "5m", aggregation={"volume": "sum"}, dropna="ohlc")
    assert len(r_vol_only) == 2
    with pytest.raises(ValueError, match="dropna must be"):
        candles.resample_ohlcv(df, "5m", dropna="bogus")

    # build_candles: empty, naive, tz-aware, include_forming True/False
    assert candles.build_candles(df.iloc[:0], "5m").empty

    df_partial = df.iloc[:7].copy()  # 00:00..00:04 complete, 00:05..00:06 forming
    b_incl = candles.build_candles(df_partial, "5m", include_forming=True)
    b_excl = candles.build_candles(df_partial, "5m", include_forming=False)
    assert len(b_incl) == 2
    assert len(b_excl) == 1

    # Complete last bucket kept when include_forming=False
    b_complete = candles.build_candles(df, "5m", include_forming=False)
    assert len(b_complete) == 2

    # Naive index stays naive, NY tz stays NY tz
    df_naive = df.copy()
    df_naive.index = df_naive.index.tz_localize(None)
    assert candles.build_candles(df_naive, "5m").index.tz is None
    df_ny = df.copy()
    df_ny.index = df_ny.index.tz_convert("America/New_York")
    assert str(candles.build_candles(df_ny, "5m").index.tz) == "America/New_York"


def test_candle_builder_streaming_all_formats_and_errors():
    with pytest.raises(ValueError, match="must divide"):
        candles.CandleBuilder("7m", source_timeframe="5m")
    with pytest.raises(ValueError, match="must divide"):
        candles.CandleBuilder("1m", source_timeframe="5m")

    cb = candles.CandleBuilder("5m", source_timeframe="1m")
    assert cb.forming is None
    assert cb.close_through("2024-06-01T00:05:00Z") == []

    # Invalid inputs
    with pytest.raises(ValueError, match="needs a time"):
        cb.update({"o": 1, "h": 2, "l": 1, "c": 2})
    with pytest.raises(ValueError, match="must be finite"):
        cb.update({"t": "2024-06-01T00:00:00Z", "o": float("nan"), "h": 2, "l": 1, "c": 2})
    with pytest.raises(ValueError, match="must be finite"):
        cb.update({"t": "2024-06-01T00:00:00Z", "o": float("inf"), "h": 2, "l": 1, "c": 2})

    # Minute 00:00 as dict (no volume / NaN volume)
    ev0 = cb.update({"t": "2024-06-01T00:00:00Z", "o": 100, "h": 102, "l": 99, "c": 101, "v": float("nan")})
    assert len(ev0) == 1 and not ev0[0].closed and ev0[0].volume is None
    assert cb.forming == ev0[0]

    # Re-send minute 00:00 (replaces instead of double counting) via CCXT 6-row epoch ms
    t0_ms = int(pd.Timestamp("2024-06-01T00:00:00Z").value // 1_000_000)
    ev0b = cb.update([t0_ms, 100, 103, 98, 102, 50])
    assert ev0b[0].high == 103 and ev0b[0].volume == 50.0

    # Minute 00:01 via object with attributes (first fold into _done)
    bar1 = SimpleNamespace(
        time=pd.Timestamp("2024-06-01 00:01:00"),  # naive -> UTC
        open=102, high=105, low=101, close=104, volume=30,
    )
    ev1 = cb.update(bar1)
    assert ev1[0].open == 100 and ev1[0].high == 105 and ev1[0].low == 98 and ev1[0].volume == 80.0

    # Minute 00:02 via CCXT 5-row (missing volume -> folds into existing _done)
    t2_ms = int(pd.Timestamp("2024-06-01T00:02:00Z").value // 1_000_000)
    ev2 = cb.update([t2_ms, 104, 106, 103, 105])
    assert ev2[0].high == 106 and ev2[0].volume == 80.0

    # Out-of-order bar inside same bucket raises
    with pytest.raises(ValueError, match="older than the latest bar"):
        cb.update(bar1)

    # Bar from an older bucket raises
    with pytest.raises(ValueError, match="older than the forming candle"):
        cb.update({"t": "2024-05-31T23:55:00Z", "o": 1, "h": 2, "l": 1, "c": 2})

    # close_through before bucket end returns []
    assert cb.close_through("2024-06-01T00:04:00Z") == []

    # Last bar of bucket (00:04) with closed=True closes the candle immediately
    ev_close = cb.update({"t": "2024-06-01T00:04:00Z", "o": 105, "h": 107, "l": 104, "c": 106, "v": 20}, closed=True)
    assert len(ev_close) == 1 and ev_close[0].closed is True
    assert ev_close[0].volume == 100.0
    assert cb.forming is None

    # Bar belonging to already-closed bucket raises
    with pytest.raises(ValueError, match="already closed"):
        cb.update({"t": "2024-06-01T00:03:00Z", "o": 1, "h": 2, "l": 1, "c": 2})

    # New bucket 00:05 with two volume=None bars then jump to 00:10 -> covers has_volume=False & v=None
    cb.update({"t": "2024-06-01T00:05:00Z", "o": 106, "h": 108, "l": 105, "c": 107, "v": None})
    ev_novol2 = cb.update({"t": "2024-06-01T00:06:00Z", "o": 107, "h": 109, "l": 106, "c": 107.5, "v": None})
    assert ev_novol2[0].volume is None
    ev_roll = cb.update({"t": "2024-06-01T00:10:00Z", "o": 107, "h": 109, "l": 106, "c": 108, "v": None})
    assert len(ev_roll) == 2
    assert ev_roll[0].closed is True and ev_roll[0].volume is None
    assert ev_roll[1].closed is False

    # close_through at bucket end locks forming candle
    closed_by_clock = cb.close_through("2024-06-01T00:15:00Z")
    assert len(closed_by_clock) == 1 and closed_by_clock[0].closed is True

    # reset forgets locked_through
    cb.reset()
    ev_after_reset = cb.update({"t": "2024-06-01T00:00:00Z", "o": 1, "h": 2, "l": 1, "c": 2})
    assert len(ev_after_reset) == 1


# ---------------------------------------------------------------------------
# 7. lumibot/tools/lumibot_logger.py
# ---------------------------------------------------------------------------


@pytest.fixture
def isolated_lumibot_logger():
    """Snapshot and restore global lumibot_logger and logging state."""
    root = logging.getLogger("lumibot")
    orig_handlers = list(root.handlers)
    orig_level = root.level
    orig_propagate = root.propagate
    orig_configured = lumibot_logger._handlers_configured
    orig_quiet = lumibot_logger._BACKTESTING_QUIET_LOGS_ENABLED
    orig_reg = dict(lumibot_logger._logger_registry)
    orig_sreg = dict(lumibot_logger._strategy_logger_registry)
    orig_api_key = lumibot_logger.LUMIWEALTH_API_KEY
    yield root
    for h in list(root.handlers):
        root.removeHandler(h)
        if h not in orig_handlers:
            try:
                h.close()
            except Exception:
                pass
    for h in orig_handlers:
        root.addHandler(h)
    root.setLevel(orig_level)
    root.propagate = orig_propagate
    lumibot_logger._handlers_configured = orig_configured
    lumibot_logger._BACKTESTING_QUIET_LOGS_ENABLED = orig_quiet
    lumibot_logger._logger_registry.clear()
    lumibot_logger._logger_registry.update(orig_reg)
    lumibot_logger._strategy_logger_registry.clear()
    lumibot_logger._strategy_logger_registry.update(orig_sreg)
    lumibot_logger.LUMIWEALTH_API_KEY = orig_api_key


def test_csv_error_handler_dedup_normalization_and_critical_shutdown(tmp_path, monkeypatch, capsys):
    csv_path = tmp_path / "logs" / "errors.csv"
    handler = lumibot_logger.CSVErrorHandler(str(csv_path))

    # INFO is ignored
    info_rec = logging.LogRecord("lumibot.test", logging.INFO, __file__, 10, "ignored", (), None)
    handler.emit(info_rec)
    assert not csv_path.exists()

    # Structured warning & duplicate with dynamic request_id/date/timestamp -> deduplicated to count=2
    rec1 = logging.LogRecord(
        "lumibot.broker",
        logging.ERROR,
        __file__,
        20,
        'API_ERR: timeout | {"request_id":"req-1"} /2024-01-01/2024-01-02 2024-01-01T10:00:00 2024-01-01 10:00:00 2024-01-01 request_id=abc',
        (),
        None,
    )
    rec2 = logging.LogRecord(
        "lumibot.broker",
        logging.ERROR,
        __file__,
        20,
        'API_ERR: timeout | {"request_id":"req-9"} /2025-05-05/2025-05-06 2025-05-05T12:00:00 2025-05-05 12:00:00 2025-05-05 request_id=xyz',
        (),
        None,
    )
    handler.emit(rec1)
    handler.emit(rec2)

    # Unstructured warning + pipe-before-colon edge case -> fallback error_code from logger name
    rec3 = logging.LogRecord("lumibot.strat", logging.WARNING, __file__, 30, "plain warning", (), None)
    rec4 = logging.LogRecord("lumibot.strat", logging.WARNING, __file__, 31, "prefix | later: colon", (), None)
    handler.emit(rec3)
    handler.emit(rec4)

    with open(csv_path, encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 3
    by_code = {r["error_code"]: r for r in rows}
    assert int(by_code["API_ERR"]["count"]) == 2
    assert "<REDACTED>" in by_code["API_ERR"]["details"]
    assert "<DATE_RANGE>" in by_code["API_ERR"]["details"]
    assert "<TIMESTAMP>" in by_code["API_ERR"]["details"]
    assert "STRAT_WARNING" in by_code

    # New handler loads existing counts from CSV
    handler2 = lumibot_logger.CSVErrorHandler(str(csv_path))
    handler2._ensure_csv_initialized()
    assert sum(handler2._error_counts.values()) == 4

    # Corrupt CSV handled gracefully in _load_existing_error_counts
    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("wrong_col\nbad_val\n", encoding="utf-8")
    handler_bad = lumibot_logger.CSVErrorHandler(str(bad_csv))
    handler_bad._ensure_csv_initialized()
    assert handler_bad._error_counts == {}

    # Error before temp file exists (open fails -> temp_file doesn't exist in except)
    real_open = builtins.open
    monkeypatch.setattr(builtins, "open", lambda *a, **k: (_ for _ in ()).throw(PermissionError("denied")))
    with pytest.raises(PermissionError):
        handler._rewrite_csv_with_updated_counts()
    monkeypatch.setattr(builtins, "open", real_open)

    # Temp file cleanup when os.replace raises (swallowed by emit)
    with monkeypatch.context() as mp:
        mp.setattr(os, "replace", lambda _s, _d: (_ for _ in ()).throw(OSError("disk full")))
        handler.emit(rec3)
        assert not os.path.exists(str(csv_path) + ".tmp")

    # CRITICAL triggers emergency shutdown (mock sys.exit, logging.shutdown, time.sleep!)
    shutdown_called = []
    exit_codes = []
    monkeypatch.setattr(logging, "shutdown", lambda: (_ for _ in ()).throw(RuntimeError("ignore")))
    monkeypatch.setattr(time, "sleep", lambda _s: shutdown_called.append(_s))
    monkeypatch.setattr(sys, "exit", lambda code: exit_codes.append(code))

    crit_rec = logging.LogRecord("lumibot.core", logging.CRITICAL, __file__, 99, "FATAL: bad state | details", (), None)
    handler.emit(crit_rec)
    assert exit_codes == [1]
    assert shutdown_called == [0.1]
    assert "EMERGENCY SHUTDOWN" in capsys.readouterr().err


def test_botspot_error_handler_rate_limiting_fingerprinting_and_pruning(monkeypatch):
    # No API key -> disabled
    monkeypatch.setattr(lumibot_logger, "LUMIWEALTH_API_KEY", None)
    monkeypatch.delenv("LUMIWEALTH_API_KEY", raising=False)
    h_disabled = lumibot_logger.BotspotErrorHandler()
    assert h_disabled.requests is None
    assert h_disabled._report_to_botspot(lumibot_logger.BotspotSeverity.CRITICAL, "E", "m", "d", 1) is False
    rec_err = logging.LogRecord("lumibot.x", logging.ERROR, "/path/a.py", 12, "boom", (), None, func="fn")
    h_disabled.emit(rec_err)  # early return

    # ImportError for requests handled cleanly
    monkeypatch.setenv("LUMIWEALTH_API_KEY", "test-key")
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "requests":
            raise ImportError("no requests")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    h_noreq = lumibot_logger.BotspotErrorHandler()
    assert h_noreq.requests is None
    monkeypatch.setattr(builtins, "__import__", real_import)

    # Active handler with mocked requests + controllable clock
    monkeypatch.setenv("BOTSPOT_RATE_LIMIT_WINDOW", "60")
    monkeypatch.setenv("BOTSPOT_MAX_ERRORS_PER_MINUTE", "2")
    now_box = [1000.0]
    monkeypatch.setattr(lumibot_logger.time, "time", lambda: now_box[0])

    handler = lumibot_logger.BotspotErrorHandler()
    sent_payloads = []
    status_box = [200]

    class FakeRequests:
        def post(self, url, headers=None, json=None, timeout=None):
            if status_box[0] == "raise":
                raise ConnectionError("offline")
            sent_payloads.append((url, headers, json))
            return SimpleNamespace(status_code=status_box[0], text="resp")

    handler.requests = FakeRequests()

    # Severity mapping across all levels
    assert handler._map_log_level_to_severity(logging.CRITICAL) == lumibot_logger.BotspotSeverity.CRITICAL
    assert handler._map_log_level_to_severity(logging.ERROR) == lumibot_logger.BotspotSeverity.CRITICAL
    assert handler._map_log_level_to_severity(logging.WARNING) == lumibot_logger.BotspotSeverity.WARNING
    assert handler._map_log_level_to_severity(logging.INFO) == lumibot_logger.BotspotSeverity.INFO
    assert handler._map_log_level_to_severity(logging.DEBUG) == lumibot_logger.BotspotSeverity.DEBUG

    # _extract_error_info variants
    r_strat_struct = logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "[Alpha] E1: msg | d1", (), None, func="run")
    assert handler._extract_error_info(r_strat_struct)[0] == "E1"
    assert handler._extract_error_info(r_strat_struct)[1] == "[Alpha] msg"
    assert "File: /p/f.py:1" in handler._extract_error_info(r_strat_struct)[2]

    r_strat_plain = logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "[Alpha] plain err", (), None, func="run")
    assert handler._extract_error_info(r_strat_plain)[0] == "ALPHA_ERROR"

    r_with_file = logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "E2: m | File: custom", (), None, func="run")
    assert handler._extract_error_info(r_with_file)[2] == "File: custom"

    r_pipe_before_colon = logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "left | right: colon", (), None, func="run")
    assert handler._extract_error_info(r_pipe_before_colon)[0] == "S_ERROR"

    # _make_fingerprint edge cases: empty base before pipe & broken getMessage
    r_pipe = logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "| only details", (), None, func="run")
    assert handler._make_fingerprint("E", r_pipe)[3] == "| only details"

    bad_rec = SimpleNamespace(pathname="/p/f.py", funcName="run", msg="fallback", getMessage=lambda: (_ for _ in ()).throw(ValueError()))
    assert handler._make_fingerprint("E", bad_rec)[3] == "fallback"

    # Emit: below ERROR ignored
    handler.emit(logging.LogRecord("lumibot.s", logging.WARNING, "/p/f.py", 1, "warn", (), None))
    assert len(sent_payloads) == 0

    # First occurrence sends immediately
    handler.emit(r_strat_struct)
    assert len(sent_payloads) == 1
    assert "count" not in sent_payloads[0][2]

    # Duplicate inside 60s window is suppressed
    now_box[0] = 1010.0
    handler.emit(r_strat_struct)
    assert len(sent_payloads) == 1

    # Different error succeeds (hits global cap of 2/min)
    handler.emit(r_strat_plain)
    assert len(sent_payloads) == 2

    # Third distinct error within same minute blocked by global cap
    r_third = logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "third err", (), None, func="run")
    handler.emit(r_third)
    assert len(sent_payloads) == 2

    # Advance > 60s: global cap resets and suppressed count is aggregated (1 + 1 = 2)
    now_box[0] = 1070.0
    handler.emit(r_strat_struct)
    assert len(sent_payloads) == 3
    assert sent_payloads[2][2]["count"] == 2

    # HTTP 500 & exception paths return False (including inside emit so success=False branch is hit)
    status_box[0] = 500
    assert handler._report_to_botspot(lumibot_logger.BotspotSeverity.CRITICAL, "E", "m", "", 1) is False
    handler.emit(logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "emit_fail_500", (), None, func="run"))
    status_box[0] = "raise"
    assert handler._report_to_botspot(lumibot_logger.BotspotSeverity.CRITICAL, "E", "m", "d", 2) is False
    status_box[0] = 200

    # Opportunistic pruning when > 500 fingerprints
    now_box[0] = 10000.0
    for i in range(505):
        handler._fingerprints[("E", "f.py", "fn", f"stale_{i}")] = {
            "last_sent": 1000.0,
            "suppressed_count": 0,
            "total_count": 1,
            "last_details": "",
            "last_message": "",
        }
    handler.emit(logging.LogRecord("lumibot.s", logging.ERROR, "/p/f.py", 1, "trigger prune", (), None, func="run"))
    assert len(handler._fingerprints) < 50

    # Exception inside emit is swallowed
    monkeypatch.setattr(handler, "_extract_error_info", lambda _r: (_ for _ in ()).throw(RuntimeError("boom")))
    handler.emit(r_strat_struct)


def test_lumibot_logger_formatter_adapter_config_and_level_helpers(isolated_lumibot_logger, tmp_path, monkeypatch):
    root = isolated_lumibot_logger

    # LumibotFormatter formatting for INFO, WARNING, ERROR + non-string msg
    fmt = lumibot_logger.LumibotFormatter()
    rec_i = logging.LogRecord("lumibot.m", logging.INFO, "/dir/file.py", 10, "  hello  \n", (), None, func="f")
    rec_w = logging.LogRecord("lumibot.m", logging.WARNING, "/dir/file.py", 11, " warn ", (), None, func="f")
    rec_e = logging.LogRecord("lumibot.m", logging.ERROR, "/dir/file.py", 12, " err ", (), None, func="f")
    rec_num = logging.LogRecord("lumibot.m", logging.INFO, "/dir/file.py", 13, 12345, (), None, func="f")
    assert "INFO | hello" in fmt.format(rec_i)
    assert "file.py:f:11 | warn" in fmt.format(rec_w)
    assert "file.py:f:12 | err" in fmt.format(rec_e)
    assert "12345" in fmt.format(rec_num)

    # Full fresh initialization with CSV + module-level LUMIWEALTH_API_KEY fallback + invalid log level fallback
    lumibot_logger._handlers_configured = False
    monkeypatch.setenv("LUMIBOT_LOG_LEVEL", "NOT_A_LEVEL")
    monkeypatch.setenv("LOG_ERRORS_TO_CSV", "true")
    monkeypatch.setenv("LUMIBOT_ERROR_CSV_PATH", str(tmp_path / "init_err.csv"))
    monkeypatch.delenv("LUMIWEALTH_API_KEY", raising=False)
    monkeypatch.setattr(lumibot_logger, "LUMIWEALTH_API_KEY", "mod-level-key")
    monkeypatch.delenv("IS_BACKTESTING", raising=False)
    monkeypatch.delenv("BACKTESTING_QUIET_LOGS", raising=False)

    lumibot_logger._ensure_handlers_configured(is_backtest=False, skip_if_configured=False)
    assert any(isinstance(h, lumibot_logger.CSVErrorHandler) for h in root.handlers)
    assert any(isinstance(h, lumibot_logger.BotspotErrorHandler) for h in root.handlers)
    assert root.level == logging.INFO

    # skip_if_configured=True returns early
    root.setLevel(logging.DEBUG)
    lumibot_logger._ensure_handlers_configured(skip_if_configured=True)
    assert root.level == logging.DEBUG

    # Re-apply when console handlers are missing or have non-LumibotFormatter
    for h in list(root.handlers):
        root.removeHandler(h)
    lumibot_logger._ensure_handlers_configured(is_backtest=True)  # defaults BACKTESTING_QUIET_LOGS=true
    assert lumibot_logger._BACKTESTING_QUIET_LOGS_ENABLED is True
    assert root.level == logging.ERROR
    assert len(root.handlers) == 1

    root.handlers[0].setFormatter(logging.Formatter("%(message)s"))
    monkeypatch.setenv("LUMIBOT_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("BACKTESTING_QUIET_LOGS", "false")
    lumibot_logger._ensure_handlers_configured(is_backtest=True)
    assert lumibot_logger._BACKTESTING_QUIET_LOGS_ENABLED is False
    assert root.level == logging.DEBUG
    assert isinstance(root.handlers[0].formatter, lumibot_logger.LumibotFormatter)

    # get_logger & get_strategy_logger (cache hit + adapter methods)
    l1 = lumibot_logger.get_logger("custom_mod")
    assert l1.name == "lumibot.custom_mod"
    l2 = lumibot_logger.get_logger("lumibot.direct")
    assert l2.name == "lumibot.direct"

    s1 = lumibot_logger.get_strategy_logger("custom_mod", "Alpha")
    s1_again = lumibot_logger.get_strategy_logger("custom_mod", "Alpha")
    assert s1 is s1_again
    assert s1.process("  hello  ", {}) == ("[Alpha] hello", {})
    assert s1.process(123, {}) == ("[Alpha] 123", {})

    # StrategyLoggerAdapter quiet mode vs verbose mode
    lumibot_logger._BACKTESTING_QUIET_LOGS_ENABLED = True
    assert s1.isEnabledFor(logging.INFO) is False
    assert s1.isEnabledFor(logging.ERROR) is True
    s1.info("suppressed")
    s1.debug("suppressed")
    s1.warning("suppressed")

    lumibot_logger._BACKTESTING_QUIET_LOGS_ENABLED = False
    s1.info("visible")
    s1.debug("visible")
    s1.warning("visible")
    s1.update_strategy_name("Beta")
    assert s1.strategy_name == "Beta"
    assert s1.extra["strategy_name"] == "Beta"
    s1.extra = None
    s1.update_strategy_name("Gamma")
    assert s1.strategy_name == "Gamma"

    # add_file_handler (valid + invalid)
    log_file = tmp_path / "run.log"
    lumibot_logger.add_file_handler(str(log_file), level="DEBUG", is_backtest=False)
    with pytest.raises(ValueError, match="Invalid log level"):
        lumibot_logger.add_file_handler(str(log_file), level="BOGUS")

    # set_log_level: live, backtest quiet, backtest verbose, invalid
    monkeypatch.setenv("IS_BACKTESTING", "false")
    lumibot_logger.set_log_level("WARNING")
    assert root.level == logging.WARNING

    monkeypatch.setenv("IS_BACKTESTING", "true")
    monkeypatch.delenv("BACKTESTING_QUIET_LOGS", raising=False)
    lumibot_logger.set_log_level("INFO")
    console_hs = [h for h in root.handlers if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)]
    file_hs = [h for h in root.handlers if isinstance(h, logging.FileHandler)]
    assert all(h.level == logging.ERROR for h in console_hs)
    assert all(h.level == logging.INFO for h in file_hs)

    monkeypatch.setenv("BACKTESTING_QUIET_LOGS", "false")
    lumibot_logger.set_log_level("DEBUG")
    assert all(h.level == logging.DEBUG for h in console_hs)

    with pytest.raises(ValueError, match="Invalid log level"):
        lumibot_logger.set_log_level("NOTALEVEL")

    # set_console_log_level (valid + AttributeError path)
    lumibot_logger.set_console_log_level("ERROR")
    assert all(h.level == logging.ERROR for h in console_hs)

    # Trigger AttributeError branch in set_console_log_level via a monkeypatched StreamHandler
    orig_set_level = console_hs[0].setLevel
    monkeypatch.setattr(console_hs[0], "setLevel", lambda _lvl: (_ for _ in ()).throw(AttributeError("bad")))
    with pytest.raises(ValueError, match="Invalid log level"):
        lumibot_logger.set_console_log_level("BAD")
    monkeypatch.setattr(console_hs[0], "setLevel", orig_set_level)


# ---------------------------------------------------------------------------
# 8. lumibot/tools/helpers.py
# ---------------------------------------------------------------------------


def test_helpers_multileg_chunks_dedup_decimals_and_symbols():
    pkg, ratios = helpers.get_multileg_quantity_units([2, 4])
    assert pkg == Decimal(2) and ratios == [1, 2]

    pkg_f, ratios_f = helpers.get_multileg_quantity_units([Decimal("0.5"), Decimal("1.5")])
    assert pkg_f == Decimal("0.5") and ratios_f == [1, 3]

    pkg_neg, ratios_neg = helpers.get_multileg_quantity_units([-3, 6])
    assert pkg_neg == Decimal(3) and ratios_neg == [1, 2]

    for bad in ([], [0, 2], [Decimal("NaN")], [Decimal("Infinity")]):
        with pytest.raises(ValueError):
            helpers.get_multileg_quantity_units(bad)

    assert helpers.get_chunks([1, 2, 3, 4, 5], 2) == [[1, 2], [3, 4], [5]]
    assert helpers.get_chunks([], 3) == []

    seq = [1, 2, 1, 3, 2]
    assert helpers.deduplicate_sequence(seq) == [1, 2, 3]
    objs = [SimpleNamespace(id=1, v="a"), SimpleNamespace(id=1, v="b"), SimpleNamespace(id=2, v="c")]
    deduped = helpers.deduplicate_sequence(objs, key="id")
    assert [(o.id, o.v) for o in deduped] == [(1, "a"), (2, "c")]

    # Decimals & quantization
    assert helpers.get_decimals(1.234) == 3
    assert helpers.get_decimals(42) == 0
    assert helpers.quantize_to_num_decimals(1.235, 2) == pytest.approx(1.24)  # ROUND_HALF_EVEN
    assert helpers.quantize_to_num_decimals(Decimal("1.225"), 2) == pytest.approx(1.22)
    with pytest.raises(ValueError):
        helpers.quantize_to_num_decimals("1.23", 2)
    assert helpers.has_more_than_n_decimal_places(1.234, 2) is True
    assert helpers.has_more_than_n_decimal_places(1.23, 2) is False
    assert helpers.has_more_than_n_decimal_places(10, 2) is False

    # Symbols
    assert helpers.create_options_symbol("AAPL", "2025-01-17", "Call", 150.5) == "AAPL250117C00150500"
    assert helpers.create_options_symbol("SPY", dt.date(2025, 6, 20), "Put", 16.33) == "SPY250620P00016330"
    assert helpers.parse_symbol("AAPL") is not None


def test_helpers_timestep_parsing_and_canonicalization():
    assert helpers._timestep_unit_from_alias("") is None
    assert helpers._timestep_unit_from_alias("mins") == "minute"
    assert helpers._timestep_unit_from_alias("hours") == "hour"
    assert helpers._timestep_unit_from_alias("t") == "minute"
    assert helpers._timestep_unit_from_alias("ts") == "minute"  # trailing 's' fallback
    assert helpers._timestep_unit_from_alias("bogus") is None

    assert helpers.parse_canonical_timestep(None) is None
    assert helpers.parse_canonical_timestep("   ") is None
    assert helpers.parse_canonical_timestep("minute") == (1, "minute")
    assert helpers.parse_canonical_timestep("5Min") == (5, "minute")
    assert helpers.parse_canonical_timestep("15   minutes") == (15, "minute")
    assert helpers.parse_canonical_timestep("30S") == (30, "second")
    assert helpers.parse_canonical_timestep("2H") == (2, "hour")
    assert helpers.parse_canonical_timestep("1Day") == (1, "day")
    assert helpers.parse_canonical_timestep("2wks") == (2, "week")
    assert helpers.parse_canonical_timestep("3mos") == (3, "month")
    assert helpers.parse_canonical_timestep("0min") is None
    assert helpers.parse_canonical_timestep("5unknown") is None
    assert helpers.parse_canonical_timestep("!!!") is None

    # SDK TimeFrame-like object (must be hashable for @lru_cache)
    from typing import NamedTuple

    class _Unit(NamedTuple):
        value: str

    class _TF(NamedTuple):
        amount: int
        unit: _Unit

    tf_ok = _TF(5, _Unit("Min"))
    tf_zero = _TF(0, _Unit("Min"))
    tf_bad = _TF(5, _Unit("fortnight"))
    assert helpers.parse_canonical_timestep(tf_ok) == (5, "minute")
    assert helpers.parse_canonical_timestep(tf_zero) is None
    assert helpers.parse_canonical_timestep(tf_bad) is None

    assert helpers.canonicalize_timestep("1Min") == "minute"
    assert helpers.canonicalize_timestep("5Min") == "5 minutes"
    assert helpers.canonicalize_timestep("bad") is None

    assert helpers.parse_timestep_qty_and_unit("5Min") == (5, "minute")
    assert helpers.parse_timestep_qty_and_unit("3bars") == (3, "bar")
    assert helpers.parse_timestep_qty_and_unit("custom") == (1, "custom")


def test_helpers_timezone_localization_flooring_and_datetime_utils():
    ny = pytz.timezone("America/New_York")
    utc = pytz.UTC
    ist = pytz.timezone("Asia/Kolkata")  # +05:30 non-hour offset

    # safe_tz_localize with tz=None
    s_aware = pd.Series(pd.date_range("2024-06-01", periods=2, freq="h", tz=utc))
    assert helpers.safe_tz_localize(s_aware, None).dt.tz is None
    s_naive = pd.Series(pd.date_range("2024-06-01", periods=2, freq="h"))
    assert helpers.safe_tz_localize(s_naive, None).dt.tz is None
    assert helpers.safe_tz_localize(pd.Timestamp("2024-06-01", tz=utc), None).tz is None
    assert helpers.safe_tz_localize(pd.Timestamp("2024-06-01"), None).tz is None
    assert helpers.safe_tz_localize(dt.datetime(2024, 6, 1, tzinfo=utc), None).tzinfo is None
    assert helpers.safe_tz_localize("raw", None) == "raw"

    # safe_tz_localize with Timestamp (same obj, same zone different obj, different tz, naive DST)
    ts_utc = pd.Timestamp("2024-06-01 12:00", tz=utc)
    assert helpers.safe_tz_localize(ts_utc, utc) is ts_utc
    ts_ny = pd.Timestamp("2024-06-01 12:00", tz=ny)
    assert helpers.safe_tz_localize(ts_ny, ny) is ts_ny
    assert helpers.safe_tz_localize(ts_ny, "America/New_York") is ts_ny
    assert helpers.safe_tz_localize(pd.Timestamp("2024-06-01 16:00", tz=utc), ny).hour == 12
    # Fall-back ambiguous hour (2024-11-03 01:30) and spring-forward nonexistent hour (2024-03-10 02:30)
    ts_amb = helpers.safe_tz_localize(pd.Timestamp("2024-11-03 01:30"), ny)
    assert ts_amb.tzinfo is not None
    ts_nonex = helpers.safe_tz_localize(pd.Timestamp("2024-03-10 02:30"), ny)
    assert ts_nonex.hour == 3

    # safe_tz_localize with DatetimeIndex (aware, monotonic DST infer, non-inferable fallback)
    idx_aware = pd.date_range("2024-06-01", periods=2, freq="h", tz=utc)
    assert str(helpers.safe_tz_localize(idx_aware, ny).tz) == "America/New_York"
    idx_mono = pd.DatetimeIndex(["2024-11-03 00:30", "2024-11-03 01:30", "2024-11-03 01:30", "2024-11-03 02:30"])
    idx_mono_loc = helpers.safe_tz_localize(idx_mono, ny)
    assert len(idx_mono_loc) == 4
    idx_amb_single = pd.DatetimeIndex(["2024-11-03 01:30"])
    assert len(helpers.safe_tz_localize(idx_amb_single, ny)) == 1

    # safe_tz_localize with Series (aware, infer, ambiguous fallback)
    assert str(helpers.safe_tz_localize(s_aware, ny).dt.tz) == "America/New_York"
    assert len(helpers.safe_tz_localize(pd.Series(idx_mono), ny)) == 4
    assert len(helpers.safe_tz_localize(pd.Series(idx_amb_single), ny)) == 1

    # safe_tz_localize with Python datetime (aware, naive, nonexistent="NaT")
    py_aware = dt.datetime(2024, 6, 1, 16, 0, tzinfo=utc)
    assert helpers.safe_tz_localize(py_aware, ny).hour == 12
    py_naive = dt.datetime(2024, 6, 1, 12, 0)
    assert isinstance(helpers.safe_tz_localize(py_naive, ny), dt.datetime)
    assert pd.isna(helpers.safe_tz_localize(dt.datetime(2024, 3, 10, 2, 30), ny, nonexistent="NaT"))

    # String fallback
    assert helpers.safe_tz_localize("2024-06-01 12:00", ny).tzinfo is not None

    # _parse_utc_floor_step_seconds
    assert helpers._parse_utc_floor_step_seconds("1s") == 1
    assert helpers._parse_utc_floor_step_seconds("1min") == 60
    assert helpers._parse_utc_floor_step_seconds("1h") == 3600
    assert helpers._parse_utc_floor_step_seconds("15min") == 900
    assert helpers._parse_utc_floor_step_seconds("30s") == 30
    assert helpers._parse_utc_floor_step_seconds("90min") is None
    assert helpers._parse_utc_floor_step_seconds("4000s") is None
    assert helpers._parse_utc_floor_step_seconds("1D") is None

    # _tz_offsets_align_with_step
    assert helpers._tz_offsets_align_with_step(idx_aware, 0) is False
    assert helpers._tz_offsets_align_with_step(idx_aware, 700) is False
    assert helpers._tz_offsets_align_with_step(pd.DatetimeIndex(["2024-06-01"]), 60) is False
    idx_ny = pd.date_range("2024-06-01 09:30", periods=3, freq="5min", tz=ny)
    assert helpers._tz_offsets_align_with_step(idx_ny, 900) is True
    idx_ist = pd.date_range("2024-06-01 09:30", periods=3, freq="5min", tz=ist)
    assert helpers._tz_offsets_align_with_step(idx_ist, 3600) is False
    assert helpers._tz_offsets_align_with_step(idx_ist, 1800) is True

    # Historical LMT boundary timestamp fails boundary alignment even though modern NY aligns with 900s
    idx_lmt = pd.DatetimeIndex([pd.Timestamp("1880-01-01 12:00", tz=ny), pd.Timestamp("2024-06-01 12:00", tz=ny)])
    assert helpers._tz_offsets_align_with_step(idx_lmt, 900) is False

    # Cache overflow clearing (> 512 entries)
    saved_cache = dict(helpers._UTC_FLOOR_OFFSET_ALIGNED_CACHE)
    try:
        helpers._UTC_FLOOR_OFFSET_ALIGNED_CACHE.clear()
        for i in range(515):
            helpers._UTC_FLOOR_OFFSET_ALIGNED_CACHE[(f"Dummy/{i}", 60)] = True
        idx_chi = pd.date_range("2024-06-01 09:30", periods=2, freq="5min", tz=pytz.timezone("America/Chicago"))
        assert helpers._tz_offsets_align_with_step(idx_chi, 900) is True
        assert len(helpers._UTC_FLOOR_OFFSET_ALIGNED_CACHE) < 10
    finally:
        helpers._UTC_FLOOR_OFFSET_ALIGNED_CACHE.clear()
        helpers._UTC_FLOOR_OFFSET_ALIGNED_CACHE.update(saved_cache)

    # safe_tz_floor: Timestamp (naive, aware), DatetimeIndex (naive, empty, UTC-aligned, non-aligned, DST fallback), string
    assert helpers.safe_tz_floor(pd.Timestamp("2024-06-01 12:34:56"), "h") == pd.Timestamp("2024-06-01 12:00:00")
    ts_edt = ny.localize(dt.datetime(2024, 11, 3, 1, 30), is_dst=True)
    ts_est = ny.localize(dt.datetime(2024, 11, 3, 1, 30), is_dst=False)
    assert helpers.safe_tz_floor(pd.Timestamp(ts_edt), "h").utcoffset() == dt.timedelta(hours=-4)
    assert helpers.safe_tz_floor(pd.Timestamp(ts_est), "h").utcoffset() == dt.timedelta(hours=-5)

    assert len(helpers.safe_tz_floor(pd.DatetimeIndex([], tz=ny), "h")) == 0
    assert helpers.safe_tz_floor(pd.DatetimeIndex(["2024-06-01 12:34"]), "h")[0] == pd.Timestamp("2024-06-01 12:00")
    assert len(helpers.safe_tz_floor(idx_ny, "15min")) == 3
    assert len(helpers.safe_tz_floor(idx_ist, "1h")) == 3

    # Trigger DST ambiguous fallback paths on DatetimeIndex (both infer and dst_flags)
    # Using freq="45min" bypasses UTC fast path (3600 % 2700 != 0) and floors 01:30 -> 01:30 (ambiguous!)
    idx_dst_infer = pd.DatetimeIndex(
        [
            ny.localize(dt.datetime(2024, 11, 3, 0, 50), is_dst=True),
            ts_edt,
            ts_est,
            ny.localize(dt.datetime(2024, 11, 3, 2, 20), is_dst=False),
        ]
    )
    floored_infer = helpers.safe_tz_floor(idx_dst_infer, "45min")
    assert len(floored_infer) == 4
    assert floored_infer[1].utcoffset() == dt.timedelta(hours=-4)
    assert floored_infer[2].utcoffset() == dt.timedelta(hours=-5)

    idx_dst_single = pd.DatetimeIndex([pd.Timestamp(ts_est)])
    floored_single = helpers.safe_tz_floor(idx_dst_single, "45min")
    assert len(floored_single) == 1
    assert floored_single[0].utcoffset() == dt.timedelta(hours=-5)

    # String fallback
    assert helpers.safe_tz_floor("2024-06-01 12:34:56", "h") == pd.Timestamp("2024-06-01 12:00:00")

    # _format_datetime_to_tz, get_lumibot_datetime, to_datetime_aware, get_timezone_from_datetime
    assert pd.isna(helpers._format_datetime_to_tz(pd.NaT, ny))
    assert isinstance(helpers._format_datetime_to_tz("2024-06-01 12:00", ny), dt.datetime)
    assert helpers.get_lumibot_datetime().tzinfo is not None

    assert helpers.to_datetime_aware(None) is None
    assert helpers.to_datetime_aware(dt.datetime(2024, 6, 1, 12, 0)).tzinfo is not None
    assert helpers.to_datetime_aware(py_aware) is py_aware
    assert helpers.to_datetime_aware("not_dt") == "not_dt"

    class NullOffsetTz(dt.tzinfo):
        def utcoffset(self, _d):
            return None

        def dst(self, _d):
            return None

        def tzname(self, _d):
            return "NULL"

    with pytest.raises(ValueError):
        helpers.to_datetime_aware(dt.datetime(2024, 6, 1, 12, 0, tzinfo=NullOffsetTz()))

    assert helpers.get_timezone_from_datetime(dt.datetime(2024, 6, 1)) == LUMIBOT_DEFAULT_PYTZ
    assert helpers.get_timezone_from_datetime(ny.localize(dt.datetime(2024, 6, 1))).zone == "America/New_York"
    assert helpers.get_timezone_from_datetime(dt.datetime(2024, 6, 1, tzinfo=utc)) is utc
    assert helpers.get_timezone_from_datetime(dt.datetime(2024, 6, 1, tzinfo=ZoneInfo("America/Chicago"))).zone == "America/Chicago"

    class ZoneAttrTz(dt.tzinfo):
        zone = "Europe/London"

        def utcoffset(self, _d):
            return dt.timedelta(0)

    class StrOnlyTz(dt.tzinfo):
        def utcoffset(self, _d):
            return dt.timedelta(0)

        def __str__(self):
            return "UTC"

    class BadTz(dt.tzinfo):
        def utcoffset(self, _d):
            return dt.timedelta(0)

        def __str__(self):
            return "Not/A_Real_Zone"

    assert helpers.get_timezone_from_datetime(dt.datetime(2024, 6, 1, tzinfo=ZoneAttrTz())).zone == "Europe/London"
    assert helpers.get_timezone_from_datetime(dt.datetime(2024, 6, 1, tzinfo=StrOnlyTz())).zone == "UTC"
    assert helpers.get_timezone_from_datetime(dt.datetime(2024, 6, 1, tzinfo=BadTz())) == LUMIBOT_DEFAULT_PYTZ


def test_helpers_trading_calendars_sessions_and_comparison(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_TRADING_DAYS_CACHE_DIR", str(tmp_path / "td_cache"))
    ny = pytz.timezone("America/New_York")

    # TwentyFourSevenCalendar properties
    cal247 = helpers.TwentyFourSevenCalendar(tzinfo="UTC")
    assert cal247.name == "24/7"
    assert cal247.tz == pytz.UTC
    assert cal247.open_time_default == dt.time(0, 0)
    assert cal247.close_time_default == dt.time(23, 59)
    assert cal247.regular_holidays == []
    assert cal247.special_closes == []
    assert cal247.special_closes_adherence == []
    assert cal247.special_opens == []
    assert cal247.special_opens_adherence == []
    assert len(cal247.valid_days("2024-01-01", "2024-01-03")) == 3

    # _normalize_schedule_index with string index and mixed-tz fallback
    s_str = pd.DataFrame({"a": [1, 2]}, index=["2024-01-02", "2024-01-03"])
    assert helpers._normalize_schedule_index(s_str, ny).index.tz is not None
    s_mix = pd.DataFrame({"a": [1, 2]}, index=["2024-01-02T00:00:00-05:00", "2024-07-02T00:00:00-04:00"])
    assert helpers._normalize_schedule_index(s_mix, ny).index.tz is not None

    # get_trading_days validation, empty range, short range, multi-year, disk cache hit, 24/7, >= 365 day span
    with pytest.raises(TypeError):
        helpers.get_trading_days(tzinfo="America/New_York")

    empty_days = helpers.get_trading_days("NYSE", start_date="2024-06-10", end_date="2024-06-10", tzinfo=ny)
    assert empty_days.empty

    days_nyse = helpers.get_trading_days("NYSE", start_date="2024-06-03", end_date="2024-06-08", tzinfo=ny)
    assert len(days_nyse) == 5

    # In-memory cache hit
    days_nyse_cached = helpers.get_trading_days("NYSE", start_date="2024-06-03", end_date="2024-06-08", tzinfo=ny)
    assert len(days_nyse_cached) == 5

    # _get_trading_days_cache_dir / disk cache path when env var unset
    monkeypatch.delenv("LUMIBOT_TRADING_DAYS_CACHE_DIR", raising=False)
    orig_expanduser = os.path.expanduser
    monkeypatch.setattr(os.path, "expanduser", lambda _p: "/fake/home")
    assert helpers._get_trading_days_cache_dir() == os.path.join("/fake/home", ".cache", "lumibot", "trading_days")
    monkeypatch.setattr(os.path, "expanduser", lambda _p: "")
    assert helpers._get_trading_days_cache_dir() is None
    assert helpers._get_trading_days_disk_cache_path("NYSE", "2024-01-01", "2024-01-05", "UTC") is None
    monkeypatch.setattr(os.path, "expanduser", orig_expanduser)
    monkeypatch.setenv("LUMIBOT_TRADING_DAYS_CACHE_DIR", str(tmp_path / "td_cache"))

    # Clear memory cache to force disk cache read, then corrupt disk cache to test fallback
    helpers._TRADING_CALENDAR_CACHE.clear()
    days_from_disk = helpers.get_trading_days("NYSE", start_date="2024-06-03", end_date="2024-06-08", tzinfo=ny)
    assert len(days_from_disk) == 5

    helpers._TRADING_CALENDAR_CACHE.clear()
    for pkl in (tmp_path / "td_cache").glob("*.pkl"):
        pkl.write_bytes(b"corrupt pickle bytes")
    days_recomputed = helpers.get_trading_days("NYSE", start_date="2024-06-03", end_date="2024-06-08", tzinfo=ny)
    assert len(days_recomputed) == 5

    # end_date=None uses get_lumibot_datetime()
    monkeypatch.setattr(helpers, "get_lumibot_datetime", lambda: ny.localize(dt.datetime(2024, 6, 8, 12, 0)))
    days_default_end = helpers.get_trading_days("NYSE", start_date="2024-06-03", end_date=None, tzinfo=ny)
    assert len(days_default_end) == 5

    # Multi-year short span (< 365 days crossing Dec->Jan)
    days_cross_yr = helpers.get_trading_days("NYSE", start_date="2024-12-27", end_date="2025-01-04", tzinfo=ny)
    assert len(days_cross_yr) >= 4

    # 24/7 market and NYSE with >= 365 day span
    days_247_short = helpers.get_trading_days("24/7", start_date="2024-06-01", end_date="2024-06-04", tzinfo=ny)
    assert len(days_247_short) == 3
    days_247_long = helpers.get_trading_days("24/7", start_date="2023-01-01", end_date="2024-01-05", tzinfo=ny)
    assert len(days_247_long) >= 365
    days_nyse_long = helpers.get_trading_days("NYSE", start_date="2023-01-01", end_date="2024-01-05", tzinfo=ny)
    assert len(days_nyse_long) >= 250

    # Disk write failure is swallowed cleanly (both >= 365 and < 365 paths)
    helpers._TRADING_CALENDAR_CACHE.clear()
    monkeypatch.setenv("LUMIBOT_TRADING_DAYS_CACHE_DIR", str(tmp_path / "unwritable"))
    orig_makedirs = os.makedirs
    monkeypatch.setattr(os, "makedirs", lambda *a, **k: (_ for _ in ()).throw(PermissionError("ro")))
    assert len(helpers.get_trading_days("24/7", start_date="2024-06-01", end_date="2024-06-03", tzinfo=ny)) == 2
    assert len(helpers.get_trading_days("24/7", start_date="2023-01-01", end_date="2024-01-05", tzinfo=ny)) >= 365
    monkeypatch.setattr(os, "makedirs", orig_makedirs)
    monkeypatch.setenv("LUMIBOT_TRADING_DAYS_CACHE_DIR", str(tmp_path / "td_cache"))

    # get_trading_times: day, minute (NYSE & 24/7), invalid
    with pytest.raises(ValueError, match="timestep must be"):
        helpers.get_trading_times(days_nyse, timestep="hour")
    assert len(helpers.get_trading_times(days_nyse, timestep="day")) == 5
    nyse_mins = helpers.get_trading_times(days_nyse.iloc[:1], timestep="minute")
    assert len(nyse_mins) == 390  # 09:30..15:59
    c247_mins = helpers.get_trading_times(days_247_short.iloc[:1], timestep="minute")
    assert len(c247_mins) == 1440  # 00:00..23:59

    # date_n_trading_days_from_date
    d0 = dt.datetime(2024, 6, 5, 11, 0)  # Wed naive
    assert helpers.date_n_trading_days_from_date(0, d0) == dt.date(2024, 6, 5)
    with pytest.raises(ValueError):
        helpers.date_n_trading_days_from_date(1, "2024-06-05")
    assert helpers.date_n_trading_days_from_date(2, d0, market="24/7") == dt.date(2024, 6, 3)
    assert helpers.date_n_trading_days_from_date(3, d0, market="NYSE") == dt.date(2024, 5, 31)  # Fri prior week
    assert helpers.date_n_trading_days_from_date(-3, d0, market="NYSE") == dt.date(2024, 6, 10)  # Mon next week

    # Empty schedule fallback via monkeypatch
    orig_get_td = helpers.get_trading_days
    monkeypatch.setattr(helpers, "get_trading_days", lambda **kw: pd.DataFrame(columns=["market_open", "market_close"]))
    assert helpers.date_n_trading_days_from_date(2, d0, market="NYSE") == dt.date(2024, 6, 5)

    # Trigger retry path when first schedule is too short (both positive and negative n_days, naive index, empty retry)
    retry_calls = {"n": 0}

    def short_then_full(**kw):
        retry_calls["n"] += 1
        if retry_calls["n"] == 1:
            return orig_get_td(market="NYSE", start_date="2024-06-05", end_date="2024-06-06", tzinfo=kw["tzinfo"])
        return orig_get_td(**kw)

    monkeypatch.setattr(helpers, "get_trading_days", short_then_full)
    assert helpers.date_n_trading_days_from_date(2, d0, market="NYSE") == dt.date(2024, 6, 3)
    assert retry_calls["n"] == 2

    # Negative n_days retry with naive index + pos >= len(session_idx)
    neg_calls = {"n": 0}

    def neg_short_then_naive(**kw):
        neg_calls["n"] += 1
        if neg_calls["n"] == 1:
            df_n = pd.DataFrame(
                {"market_open": [pd.Timestamp("2024-06-03")], "market_close": [pd.Timestamp("2024-06-03")]},
                index=pd.DatetimeIndex(["2024-06-03"]),
            )
            return df_n
        df_n2 = pd.DataFrame(
            {"market_open": [pd.Timestamp("2024-06-03")], "market_close": [pd.Timestamp("2024-06-03")]},
            index=pd.DatetimeIndex(["2024-06-03"]),
        )
        return df_n2

    monkeypatch.setattr(helpers, "get_trading_days", neg_short_then_naive)
    assert helpers.date_n_trading_days_from_date(-2, d0, market="NYSE") == dt.date(2024, 6, 3)

    # Retry returning empty schedule falls back to start_datetime.date()
    emp_calls = {"n": 0}

    def short_then_empty(**kw):
        emp_calls["n"] += 1
        if emp_calls["n"] == 1:
            return orig_get_td(market="NYSE", start_date="2024-06-05", end_date="2024-06-06", tzinfo=kw["tzinfo"])
        return pd.DataFrame(columns=["market_open", "market_close"])

    monkeypatch.setattr(helpers, "get_trading_days", short_then_empty)
    assert helpers.date_n_trading_days_from_date(2, d0, market="NYSE") == dt.date(2024, 6, 5)
    monkeypatch.setattr(helpers, "get_trading_days", orig_get_td)

    # is_market_open: normal, closed, unknown market, schedule exception, open_at_time ValueError & generic Exception
    assert helpers.is_market_open(ny.localize(dt.datetime(2024, 6, 5, 12, 0)), "NYSE") is True
    assert helpers.is_market_open(ny.localize(dt.datetime(2024, 6, 5, 20, 0)), "NYSE") is False
    assert helpers.is_market_open(ny.localize(dt.datetime(2024, 6, 5, 12, 0)), "NO_SUCH_MARKET_XYZ") is False

    orig_gmc = helpers.get_market_calendar
    monkeypatch.setattr(
        helpers,
        "get_market_calendar",
        lambda m, fn: SimpleNamespace(schedule=lambda **kw: (_ for _ in ()).throw(RuntimeError("sched boom"))),
    )
    assert helpers.is_market_open(ny.localize(dt.datetime(2024, 6, 5, 12, 0)), "NYSE") is False

    monkeypatch.setattr(
        helpers,
        "get_market_calendar",
        lambda m, fn: SimpleNamespace(
            schedule=lambda **kw: pd.DataFrame(),
            open_at_time=lambda s, d: (_ for _ in ()).throw(RuntimeError("open boom")),
        ),
    )
    assert helpers.is_market_open(ny.localize(dt.datetime(2024, 6, 5, 12, 0)), "NYSE") is None
    monkeypatch.setattr(helpers, "get_market_calendar", orig_gmc)

    # is_regular_trading_session
    assert helpers.is_regular_trading_session(ny.localize(dt.datetime(2024, 6, 5, 10, 0)), "NYSE") is True
    assert helpers.is_regular_trading_session(dt.datetime(2024, 6, 5, 10, 0), "NYSE") is True  # naive
    assert helpers.is_regular_trading_session(ny.localize(dt.datetime(2024, 6, 5, 16, 0)), "NYSE", include_close=False) is False
    assert helpers.is_regular_trading_session(ny.localize(dt.datetime(2024, 6, 5, 16, 0)), "NYSE", include_close=True) is True
    assert helpers.is_regular_trading_session(ny.localize(dt.datetime(2024, 6, 8, 12, 0)), "NYSE") is False  # Saturday
    assert helpers.is_regular_trading_session(ny.localize(dt.datetime(2024, 6, 5, 12, 0)), "NO_SUCH_MARKET_XYZ") is False
    assert helpers.is_regular_trading_session("not-a-timestamp", "NYSE") is False

    # ComparaisonMixin
    class Item(helpers.ComparaisonMixin):
        def __init__(self, timestamp):
            self.timestamp = timestamp

    a, b, a2 = Item(10), Item(20), Item(10)
    assert a == a2
    assert a != b
    assert b > a
    assert b >= a
    assert a < b
    assert a <= a2  # equality covers __le__ cleanly


def test_helpers_print_progress_bar_modes_throttling_and_fallback(monkeypatch):
    mono = [100.0]
    monkeypatch.setattr(helpers.time, "monotonic", lambda: mono[0])
    started = dt.datetime.now() - dt.timedelta(seconds=5)

    # 1. Weakrefable StringIO, quiet_logs=true, percent=0 then throttled then elapsed then 100%
    monkeypatch.setenv("BACKTESTING_QUIET_LOGS", "true")
    buf = io.StringIO()
    helpers.print_progress_bar(0, 0, 100, started, file=buf, length=20, prefix="TestP")
    first_out = buf.getvalue()
    assert "0.00%" in first_out
    assert not first_out.endswith("\n")

    # Throttled within 1 second (percent < 100)
    mono[0] = 100.2
    helpers.print_progress_bar(25, 0, 100, started, file=buf, length=20, prefix="TestP")
    assert buf.getvalue() == first_out

    # After 1s, prints with datetime value, portfolio_value, eta_override, and auto terminal length
    mono[0] = 102.0
    monkeypatch.setenv("BACKTESTING_QUIET_LOGS", "false")
    with monkeypatch.context() as mp:
        mp.setattr(os, "get_terminal_size", lambda *_a, **_kw: os.terminal_size((120, 40)))
        t_start = dt.datetime(2024, 1, 1)
        t_mid = dt.datetime(2024, 1, 15)
        t_end = dt.datetime(2024, 1, 31)
        helpers.print_progress_bar(
            t_mid,
            t_start,
            t_end,
            started,
            file=buf,
            length=None,
            prefix="TestP",
            portfolio_value=125000,
            eta_override=dt.timedelta(seconds=10),
        )
    out2 = buf.getvalue()
    assert "Sim Time: 2024-01-15" in out2
    assert "Val: $125,000" in out2
    assert out2.endswith("\n")

    # 100% bypasses throttle even if < 1s; also test os.get_terminal_size OSError fallback
    mono[0] = 102.1
    with monkeypatch.context() as mp:
        mp.setattr(os, "get_terminal_size", lambda *_a, **_kw: (_ for _ in ()).throw(OSError("no tty")))
        helpers.print_progress_bar(100, 0, 100, started, file=buf, length=None, prefix="TestP")
    assert "100.00%" in buf.getvalue()

    # 2. Non-weakrefable file-like object hits _PROGRESS_LAST_PRINT_FALLBACK
    class NonWeakRefWriter:
        __slots__ = ("chunks",)

        def __init__(self):
            self.chunks = []

        def write(self, s):
            self.chunks.append(s)

        def flush(self):
            pass

    nw = NonWeakRefWriter()
    mono[0] = 200.0
    helpers.print_progress_bar(50, 0, 100, started, file=nw, length=10, prefix="NW")
    assert len(nw.chunks) == 1
    mono[0] = 200.2
    helpers.print_progress_bar(60, 0, 100, started, file=nw, length=10, prefix="NW")
    assert len(nw.chunks) == 1  # throttled
    mono[0] = 200.3
    helpers.print_progress_bar(100, 0, 100, started, file=nw, length=10, prefix="NW")
    assert len(nw.chunks) == 2  # 100% allowed through
