"""Comprehensive offline unit tests for lumibot.entities data/bars/bar/dataline modules.

Covers:
- lumibot/entities/data.py
- lumibot/entities/bars.py
- lumibot/entities/bar.py
- lumibot/entities/dataline.py
"""

from __future__ import annotations

import datetime
from decimal import Decimal
import sys
from unittest.mock import patch
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import polars as pl
import pytest
import pytz

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.entities.asset import Asset
from lumibot.entities.bar import Bar
from lumibot.entities.bars import (
    Bars,
    PolarsConversionTracker,
    _PANDAS_COLUMNS_FLAGS_CACHE,
    _get_polars,
    _is_polars_df,
)
from lumibot.entities.data import (
    Data,
    _intraday_bar_closed_at,
    _intraday_bar_state,
    _repair_quote_source_times,
    _warn_off_grid_actions,
)
from lumibot.entities.dataline import Dataline

NY = LUMIBOT_DEFAULT_PYTZ
UTC = pytz.UTC


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_minute_df(
    start: str = "2025-01-06 09:30",
    periods: int = 120,
    freq: str = "1min",
    tz=NY,
    include_dividend: bool = False,
    include_splits: bool = False,
    include_quotes: bool = False,
    include_quote_times: bool = False,
) -> pd.DataFrame:
    idx = pd.date_range(start=start, periods=periods, freq=freq, tz=tz)
    base = 100.0 + np.arange(periods, dtype="float64") * 0.5
    data = {
        "open": base,
        "high": base + 1.0,
        "low": base - 0.5,
        "close": base + 0.25,
        "volume": np.full(periods, 1000.0, dtype="float64"),
    }
    if include_dividend:
        div = np.zeros(periods, dtype="float64")
        if periods > 5:
            div[5] = 0.5
        data["dividend"] = div
    if include_splits:
        splits = np.zeros(periods, dtype="float64")
        if periods > 10:
            splits[10] = 2.0
        data["stock_splits"] = splits
    if include_quotes:
        data["bid"] = base + 0.10
        data["ask"] = base + 0.30
        data["bid_size"] = np.full(periods, 50.0, dtype="float64")
        data["ask_size"] = np.full(periods, 60.0, dtype="float64")
        data["bid_condition"] = np.full(periods, 1.0, dtype="float64")
        data["ask_condition"] = np.full(periods, 2.0, dtype="float64")
        data["bid_exchange"] = np.full(periods, 3.0, dtype="float64")
        data["ask_exchange"] = np.full(periods, 4.0, dtype="float64")
    if include_quote_times:
        data["last_bid_time"] = idx
        data["last_ask_time"] = idx
        data["last_trade_time"] = idx
    return pd.DataFrame(data, index=idx)


def _make_daily_df(
    start: str = "2025-01-02",
    periods: int = 15,
    tz=NY,
    include_dividend: bool = False,
    include_splits: bool = False,
) -> pd.DataFrame:
    idx = pd.date_range(start=start, periods=periods, freq="1D", tz=tz)
    base = 50.0 + np.arange(periods, dtype="float64") * 1.0
    data = {
        "open": base,
        "high": base + 2.0,
        "low": base - 1.0,
        "close": base + 0.5,
        "volume": np.full(periods, 5000.0, dtype="float64"),
    }
    if include_dividend:
        div = np.zeros(periods, dtype="float64")
        if periods > 3:
            div[3] = 1.0
        data["dividend"] = div
    if include_splits:
        splits = np.zeros(periods, dtype="float64")
        if periods > 4:
            splits[4] = 2.0
        data["stock_splits"] = splits
    return pd.DataFrame(data, index=idx)


def _make_hourly_df(
    start: str = "2025-01-06 09:00",
    periods: int = 48,
    tz=NY,
) -> pd.DataFrame:
    idx = pd.date_range(start=start, periods=periods, freq="1h", tz=tz)
    base = 200.0 + np.arange(periods, dtype="float64")
    return pd.DataFrame(
        {
            "open": base,
            "high": base + 3.0,
            "low": base - 2.0,
            "close": base + 1.0,
            "volume": np.full(periods, 2000.0, dtype="float64"),
        },
        index=idx,
    )


# ===========================================================================
# 1. Dataline
# ===========================================================================


class TestDataline:
    def test_dataline_init(self):
        asset = Asset("AAPL")
        arr = np.array([1.0, 2.0, 3.0])
        dl = Dataline(asset, "close", arr, arr.dtype)
        assert dl.asset == asset
        assert dl.name == "close"
        assert np.array_equal(dl.dataline, arr)
        assert dl.dtype == arr.dtype


# ===========================================================================
# 2. Bar
# ===========================================================================


class TestBar:
    def test_empty_bar_and_properties(self):
        bar = Bar.get_empty_bar()
        assert bar.timestamp == 0
        assert bar.open == 0.0
        assert bar.high == 0.0
        assert bar.low == 0.0
        assert bar.close == 0.0
        assert bar.volume == 0.0
        assert bar.dividend == 0.0
        assert bar.stock_splits == 0.0
        assert bar.raw["timestamp"] == 0

    def test_bar_setters_valid_and_invalid(self):
        ts = 1736173800  # 2025-01-06 09:30 EST
        bar = Bar(
            {
                "timestamp": ts,
                "open": 100.0,
                "high": 105.0,
                "low": 99.0,
                "close": 104.0,
                "volume": 5000,
                "dividend": 0.25,
                "stock_splits": 2.0,
            }
        )
        bar.timestamp = ts + 60
        assert bar.timestamp == ts + 60
        assert bar.raw["timestamp"] == ts + 60

        bar.open = "101.5"
        bar.high = "106.5"
        bar.low = "98.5"
        bar.close = "103.5"
        bar.volume = "6000"
        bar.dividend = "0.5"
        bar.stock_splits = "3.0"
        assert (bar.open, bar.high, bar.low, bar.close, bar.volume, bar.dividend, bar.stock_splits) == (
            101.5,
            106.5,
            98.5,
            103.5,
            6000.0,
            0.5,
            3.0,
        )

        for attr in ("timestamp", "open", "high", "low", "close", "volume", "dividend", "stock_splits"):
            with pytest.raises(ValueError):
                setattr(bar, attr, "not-a-number")

    def test_bar_datetime_getter_setter_and_comparison(self):
        ts = 1736173800
        bar = Bar(
            {
                "timestamp": ts,
                "open": 10,
                "high": 12,
                "low": 9,
                "close": 11,
                "volume": 100,
                "dividend": 0,
                "stock_splits": 0,
            }
        )
        dt_val = bar.datetime
        assert dt_val.tzinfo is not None

        # Valid update using same tzinfo as bar.datetime
        new_dt = dt_val + datetime.timedelta(minutes=5)
        bar.datetime = new_dt
        assert bar.timestamp == int(new_dt.timestamp())

        # Non-datetime raises ValueError
        with pytest.raises(ValueError, match="datetime object"):
            bar.datetime = "2025-01-06"

        # Wrong timezone raises ValueError
        with pytest.raises(ValueError, match="localized"):
            bar.datetime = datetime.datetime(2025, 1, 6, 14, 30, tzinfo=UTC)

        # Comparison via ComparaisonMixin
        bar2 = Bar(dict(bar.raw, timestamp=bar.timestamp + 60))
        assert bar < bar2
        assert bar != bar2

    def test_bar_parse_property_errors_and_no_type(self):
        with pytest.raises(ValueError, match="required field"):
            Bar({"timestamp": 100})

        with pytest.raises(ValueError, match="does not fit"):
            Bar(
                {
                    "timestamp": 100,
                    "open": "bad",
                    "high": 1,
                    "low": 1,
                    "close": 1,
                    "volume": 1,
                    "dividend": 0,
                    "stock_splits": 0,
                }
            )

        bar = Bar.get_empty_bar()
        assert bar._parse_property({"foo": "bar"}, "foo", required=False, type=None) == "bar"
        assert bar._parse_property({"foo": "bar"}, "foo", required=True, type=None) == "bar"


# ===========================================================================
# 3. Bars & PolarsConversionTracker
# ===========================================================================


class TestBars:
    def setup_method(self):
        PolarsConversionTracker.reset()

    def test_polars_helpers_and_tracker(self):
        assert _get_polars() is pl
        pl_df = pl.DataFrame({"a": [1, 2]})
        assert _is_polars_df(pl_df) is True
        assert _is_polars_df(pd.DataFrame({"a": [1, 2]})) is False

        with patch.dict(sys.modules, {"polars": None}):
            assert _is_polars_df(pl_df) is False

        tracker = PolarsConversionTracker()
        tracker.show_summary()  # 0 conversions branch
        for sym in ["A", "B", "C", "D", "E", "F", "A"]:
            tracker.track_conversion(sym)
        assert tracker._total_conversions == 7
        assert len(tracker._warned_assets) == 6
        tracker.show_summary()  # >5 assets branch
        PolarsConversionTracker.reset()
        assert tracker._total_conversions == 0
        # Also test <=5 assets branch
        tracker.track_conversion("SPY")
        tracker.show_summary()
        PolarsConversionTracker.reset()

    def test_bars_init_pandas_derived_and_cache(self):
        asset = Asset("AAPL")
        df_no_div = _make_minute_df(periods=5)
        bars = Bars(df_no_div, "yahoo", asset)
        assert bars.source == "YAHOO"
        assert bars.symbol == "AAPL"
        assert "return" in bars.df.columns
        assert len(bars) == 5
        assert bars.empty is False
        assert isinstance(repr(bars), str)
        assert isinstance(bars._repr_html_(), str)

        # Second Bars with exact same columns object hits _PANDAS_COLUMNS_FLAGS_CACHE
        bars_cached = Bars(bars.df, "yahoo", asset)
        assert len(bars_cached) == 5

        # Tuple asset (crypto pair)
        pair_bars = Bars(
            _make_minute_df(periods=3),
            "ccxt",
            (Asset("BTC", "crypto"), Asset("USDT", "crypto")),
        )
        assert pair_bars.symbol == "BTC/USDT"

        # With dividend column
        df_div = _make_minute_df(periods=8, include_dividend=True, include_splits=True)
        bars_div = Bars(df_div, "yahoo", asset)
        assert "price_change" in bars_div.df.columns
        assert "dividend_yield" in bars_div.df.columns
        assert "return" in bars_div.df.columns
        assert bars_div.get_last_price() == pytest.approx(df_div["close"].iloc[-1])
        assert bars_div.get_last_dividend() == pytest.approx(0.0)
        assert bars_div.get_last_stock_split() == pytest.approx(0.0)

        # Without dividend or stock_splits columns
        assert bars.get_last_dividend() == 0
        assert bars.get_last_stock_split() == 0

        # Single-row DataFrame with and without dividend
        single_df = _make_minute_df(periods=1)
        b_single = Bars(single_df, "yahoo", asset)
        assert len(b_single) == 1
        single_div = _make_minute_df(periods=1, include_dividend=True)
        b_single_div = Bars(single_div, "yahoo", asset)
        assert len(b_single_div) == 1

        # Empty pandas df logs warning
        empty_df = pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
        b_empty = Bars(empty_df, "yahoo", asset)
        assert b_empty.empty is True
        assert len(b_empty) == 0

    def test_bars_pandas_object_dtypes_copy_and_cache_eviction(self):
        asset = Asset("MSFT")
        idx = pd.date_range("2025-01-06 09:30", periods=3, freq="1min", tz=NY)
        # Object dtype strings that fail direct float64 to_numpy
        df_obj_div = pd.DataFrame(
            {
                "open": ["10", "11", "12"],
                "high": ["11", "12", "13"],
                "low": ["9", "10", "11"],
                "close": ["10.5", "bad", "12.5"],
                "volume": [100, 100, 100],
                "dividend": ["0.0", "bad", "0.5"],
            },
            index=idx,
            dtype=object,
        )
        b1 = Bars(df_obj_div, "yahoo", asset)
        assert "dividend_yield" in b1.df.columns

        df_obj_nodiv = pd.DataFrame(
            {
                "open": ["10", "11", "12"],
                "high": ["11", "12", "13"],
                "low": ["9", "10", "11"],
                "close": ["10.5", "bad", "12.5"],
                "volume": [100, 100, 100],
            },
            index=idx,
            dtype=object,
        )
        b2 = Bars(df_obj_nodiv, "yahoo", asset)
        assert "return" in b2.df.columns

        # Trigger _is_copy detach branch and copy exception fallback
        class _FailCopyDF(pd.DataFrame):
            def copy(self, deep=True):
                raise RuntimeError("boom")

        fail_df = _FailCopyDF(_make_minute_df(periods=2))
        object.__setattr__(fail_df, "_is_copy", lambda: None)
        b3 = Bars(fail_df, "yahoo", asset)
        assert len(b3) == 2

        # Normal _is_copy detach (copy succeeds)
        slice_df = _make_minute_df(periods=4).iloc[:2]
        object.__setattr__(slice_df, "_is_copy", lambda: None)
        b3b = Bars(slice_df, "yahoo", asset)
        assert len(b3b) == 2

        # Trigger stale weakref cache entry & cache eviction (> 2048 entries)
        df_plain = _make_minute_df(periods=2)
        import weakref

        class _DummyObj:
            pass

        dead = _DummyObj()
        dead_ref = weakref.ref(dead)
        del dead
        _PANDAS_COLUMNS_FLAGS_CACHE[id(df_plain.columns)] = (dead_ref, (False, False, False, False))
        # Also populate > 2048 dummy entries to trigger clear
        for k in range(2050):
            _PANDAS_COLUMNS_FLAGS_CACHE[-10000 - k] = (dead_ref, (False, False, False, False))
        b4 = Bars(df_plain, "yahoo", asset)
        assert len(b4) == 2
        assert len(_PANDAS_COLUMNS_FLAGS_CACHE) < 2048

    def test_bars_polars_paths_and_conversions(self):
        asset = Asset("SPY")
        ts_list = [
            datetime.datetime(2025, 1, 6, 14, 30, tzinfo=datetime.timezone.utc),
            datetime.datetime(2025, 1, 6, 14, 31, tzinfo=datetime.timezone.utc),
            datetime.datetime(2025, 1, 6, 14, 32, tzinfo=datetime.timezone.utc),
        ]
        pl_df = pl.DataFrame(
            {
                "datetime": ts_list,
                "open": [100.0, 101.0, 102.0],
                "high": [101.0, 102.0, 103.0],
                "low": [99.0, 100.0, 101.0],
                "close": [100.5, 101.5, 102.5],
                "volume": [1000.0, 1100.0, 1200.0],
                "dividend": [0.0, 0.5, 0.0],
            }
        )
        # Keep as Polars with tz conversion (UTC -> America/New_York)
        b_pl = Bars(pl_df, "thetadata", asset, return_polars=True, tzinfo="America/New_York")
        assert isinstance(b_pl.df, pl.DataFrame)
        assert b_pl.polars_df is b_pl._df
        assert len(b_pl) == 3
        assert b_pl.empty is False
        assert b_pl.get_last_price() == pytest.approx(102.5)
        # On-demand pandas_df conversion + cache hit
        pdf1 = b_pl.pandas_df
        pdf2 = b_pl.pandas_df
        assert pdf1 is pdf2
        assert isinstance(pdf1.index, pd.DatetimeIndex)

        # Polars without dividend, same tz (UTC), converted to pandas immediately
        pl_nodiv = pl_df.drop("dividend")
        b_conv = Bars(pl_nodiv, "thetadata", asset, return_polars=False, tzinfo="UTC")
        assert isinstance(b_conv.df, pd.DataFrame)
        assert isinstance(b_conv.polars_df, pl.DataFrame)
        assert b_conv.polars_df is b_conv._polars_cache  # cache hit

        # Polars with `timestamp` column (tests col_name loop) and no datetime column
        pl_ts = pl_nodiv.rename({"datetime": "timestamp"})
        b_ts = Bars(pl_ts, "thetadata", asset, return_polars=True)
        assert isinstance(b_ts.pandas_df.index, pd.DatetimeIndex)

        # Polars with datetime.timezone.utc (no .zone/.key) and no-datetime column -> pandas_df
        b_pl_stdtz = Bars(pl_nodiv, "thetadata", asset, return_polars=True, tzinfo=datetime.timezone.utc)
        assert len(b_pl_stdtz) == 3

        pl_nodt = pl_nodiv.drop("datetime")
        b_nodt = Bars(pl_nodt, "thetadata", asset, return_polars=False)
        assert not isinstance(b_nodt.df.index, pd.DatetimeIndex)
        b_nodt_pl = Bars(pl_nodt, "thetadata", asset, return_polars=True)
        assert not isinstance(b_nodt_pl.pandas_df.index, pd.DatetimeIndex)

        # Empty polars DataFrame
        empty_pl = pl_nodiv.head(0)
        b_empty_pl = Bars(empty_pl, "thetadata", asset, return_polars=True)
        assert b_empty_pl.empty is True

        # Pandas input with return_polars=True (both named "datetime" and custom index name)
        pdf = _make_minute_df(periods=4)
        pdf.index.name = "custom_dt"
        b_p2pl = Bars(pdf, "yahoo", asset, return_polars=True)
        assert isinstance(b_p2pl.df, pl.DataFrame)
        assert "datetime" in b_p2pl.df.columns
        assert isinstance(b_p2pl.pandas_df, pd.DataFrame)

        pdf_named = _make_minute_df(periods=3)
        pdf_named.index.name = "datetime"
        b_p2pl_named = Bars(pdf_named, "yahoo", asset, return_polars=True)
        assert "datetime" in b_p2pl_named.df.columns

        # Non-DatetimeIndex pandas -> polars
        pdf_range = pd.DataFrame({"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [10.0]})
        b_range = Bars(pdf_range, "yahoo", asset, return_polars=True)
        assert isinstance(b_range.df, pl.DataFrame)

    def test_bars_df_setter_and_timezone_branches(self):
        asset = Asset("QQQ")
        df = _make_minute_df(periods=3)
        bars = Bars(df, "yahoo", asset, return_polars=False)

        # Set pandas df when return_polars=False
        bars.df = _make_minute_df(periods=4)
        assert len(bars) == 4

        # Set polars df when return_polars=False (with timestamp col)
        pl_df = pl.DataFrame(
            {
                "timestamp": [
                    datetime.datetime(2025, 1, 6, 14, 30, tzinfo=datetime.timezone.utc),
                    datetime.datetime(2025, 1, 6, 14, 31, tzinfo=datetime.timezone.utc),
                ],
                "open": [1.0, 2.0],
                "high": [2.0, 3.0],
                "low": [0.5, 1.5],
                "close": [1.5, 2.5],
                "volume": [10.0, 20.0],
            }
        )
        bars.df = pl_df
        assert isinstance(bars.df, pd.DataFrame)
        assert len(bars) == 2

        # Set polars df without datetime column when return_polars=False
        bars.df = pl_df.drop("timestamp")
        assert isinstance(bars.df, pd.DataFrame)
        assert not isinstance(bars.df.index, pd.DatetimeIndex)

        # Set pandas df when return_polars=True
        bars_pl = Bars(df, "yahoo", asset, return_polars=True)
        bars_pl.df = _make_minute_df(periods=2)
        assert isinstance(bars_pl.df, pl.DataFrame)
        # Set polars df when return_polars=True
        bars_pl.df = pl_df
        assert isinstance(bars_pl.df, pl.DataFrame)

        # __len__ fallback for non-DataFrame _df
        bars_custom = Bars(df, "yahoo", asset)
        bars_custom._df = [1, 2, 3]
        bars_custom._pandas_cache = df
        assert len(bars_custom) == 3

        # _apply_timezone edge cases
        # 1. non-DataFrame
        assert bars._apply_timezone("not-a-df") == "not-a-df"
        # 2. tz-naive DatetimeIndex with normal timestamps
        naive_df = _make_minute_df(periods=3, tz=None)
        b_naive = Bars(naive_df, "yahoo", asset, tzinfo="America/New_York")
        assert b_naive.df.index.tz is not None
        # 3. tz-naive DatetimeIndex with single DST fall-back ambiguous timestamp (triggers ambiguous=True fallback)
        ambig_idx = pd.DatetimeIndex(["2024-11-03 01:30:00"])
        ambig_df = pd.DataFrame(
            {"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [10]},
            index=ambig_idx,
        )
        b_ambig = Bars(ambig_df, "yahoo", asset, tzinfo=NY)
        assert b_ambig.df.index.tz is not None
        # 4. ZoneInfo matching key
        zi = ZoneInfo("America/New_York")
        zi_df = _make_minute_df(periods=2, tz=zi)
        b_zi = Bars(zi_df, "yahoo", asset, tzinfo=zi)
        assert len(b_zi) == 2
        # 5. Different tz -> tz_convert
        utc_df = _make_minute_df(periods=2, tz=UTC)
        b_utc = Bars(utc_df, "yahoo", asset, tzinfo="America/New_York")
        assert str(b_utc.df.index.tz) == "America/New_York"
        # 6. _tzinfo set as string directly and exception path
        b_utc._tzinfo = "UTC"
        res = b_utc._apply_timezone(b_utc.df.copy())
        assert str(res.index.tz) == "UTC"
        b_utc._tzinfo = "Invalid/Timezone_Does_Not_Exist"
        with pytest.raises(pytz.UnknownTimeZoneError):
            b_utc._apply_timezone(b_utc.df.copy())
        # Trigger inner try/except with bad tz object
        b_utc._tzinfo = object()
        res_err = b_utc._apply_timezone(b_utc.df.copy())
        assert isinstance(res_err, pd.DataFrame)

    def test_bars_parse_bar_list_split_filter_momentum_volume(self):
        asset = Asset("AAPL")
        t0 = datetime.datetime(2025, 1, 6, 9, 30, tzinfo=datetime.timezone.utc)
        bar_list = [
            {
                "datetime": t0 + datetime.timedelta(minutes=i),
                "open": 100.0 + i,
                "high": 101.0 + i,
                "low": 99.0 + i,
                "close": 100.0 + i,
                "volume": 100.0 * (i + 1),
                "dividend": 0.5 if i == 2 else 0.0,
                "stock_splits": 0.0,
            }
            for i in range(5)
        ]
        bars = Bars.parse_bar_list(bar_list, "alpaca", asset)
        assert len(bars) == 5

        # split() from pandas-backed Bars and polars-backed Bars
        split_pd = bars.split()
        assert len(split_pd) == 5
        assert all(isinstance(b, Bar) for b in split_pd)

        bars_pl = Bars(bars.polars_df, "alpaca", asset, return_polars=True)
        split_pl = bars_pl.split()
        assert len(split_pl) == 5

        # split() fallback when dt column is not pl.Datetime/pl.Date (Object column of datetimes)
        pl_obj_dt = pl.DataFrame(
            {
                "timestamp": pl.Series("timestamp", [t0], dtype=pl.Object),
                "open": [100.0],
                "high": [101.0],
                "low": [99.0],
                "close": [100.5],
                "volume": [10.0],
                "dividend": [0.0],
                "stock_splits": [0.0],
            }
        )
        bars_obj_dt = Bars(pl_obj_dt, "alpaca", asset, return_polars=True)
        assert len(bars_obj_dt.split()) == 1

        # filter() and get_total_volume() (match NY timezone of bars.polars_df)
        t1 = (t0 + datetime.timedelta(minutes=1)).astimezone(NY)
        t3 = (t0 + datetime.timedelta(minutes=3)).astimezone(NY)
        filtered = bars.filter(start=t1, end=t3)
        assert filtered.height == 3
        assert bars.get_total_volume(start=t1, end=t3) == pytest.approx(200.0 + 300.0 + 400.0)
        # Empty filter -> total volume 0
        future = (t0 + datetime.timedelta(days=5)).astimezone(NY)
        assert bars.get_total_volume(start=future) == 0

        # filter() with no Datetime dtype column (fallback name search & no dt col)
        pl_str_ts = pl.DataFrame(
            {
                "timestamp": ["2025-01-06 09:30:00", "2025-01-06 09:31:00"],
                "open": [1.0, 2.0],
                "high": [2.0, 3.0],
                "low": [0.5, 1.5],
                "close": [1.5, 2.5],
                "volume": [10.0, 20.0],
            }
        )
        b_str = Bars(pl_str_ts, "test", asset, return_polars=True)
        assert b_str.filter().height == 2  # start=None, end=None

        pl_no_dt = pl.DataFrame({"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [10.0]})
        b_nodt = Bars(pl_no_dt, "test", asset, return_polars=True)
        assert b_nodt.filter(start=t0, end=t3).height == 1

        # get_momentum with return column
        mom_with_ret = bars.get_momentum(num_periods=2)
        assert np.isfinite(mom_with_ret)

        # get_momentum without return column (both len > num_periods and len <= num_periods)
        df_noreturn = _make_minute_df(periods=4)
        b_nr = Bars(df_noreturn, "yahoo", asset)
        b_nr._df = b_nr._df.drop(columns=["return"])
        b_nr._polars_cache = None
        assert np.isfinite(b_nr.get_momentum(num_periods=2))
        assert np.isnan(b_nr.get_momentum(num_periods=10))

    def test_bars_aggregate_bars_all_paths(self):
        asset = Asset("SPY")
        df = _make_minute_df(periods=30)
        bars = Bars(df, "yahoo", asset)

        # Direct simple form and flexible alias forms
        agg_5m = bars.aggregate_bars("5m")
        assert isinstance(agg_5m, Bars)
        assert len(agg_5m) == 6

        agg_alias = bars.aggregate_bars("15 minutes")
        assert len(agg_alias) == 2

        agg_t = bars.aggregate_bars("10 T")
        assert len(agg_t) == 3

        agg_hr = bars.aggregate_bars("1 hour")
        assert len(agg_hr) == 1

        # Preserve return_polars=True
        bars_pl = Bars(df, "yahoo", asset, return_polars=True)
        agg_pl = bars_pl.aggregate_bars("5min")
        assert isinstance(agg_pl.df, pl.DataFrame)

        # Integer epoch seconds (both Polars-backed and Pandas-backed)
        base_epoch = 1736173800
        pl_epoch_s = pl.DataFrame(
            {
                "timestamp": [base_epoch + i * 60 for i in range(10)],
                "open": [100.0 + i for i in range(10)],
                "high": [101.0 + i for i in range(10)],
                "low": [99.0 + i for i in range(10)],
                "close": [100.5 + i for i in range(10)],
                "volume": [10.0] * 10,
            }
        )
        b_sec = Bars(pl_epoch_s, "test", asset, return_polars=True)
        assert len(b_sec.aggregate_bars("5m")) == 2
        b_sec_pd = Bars(pl_epoch_s.to_pandas(), "test", asset, return_polars=False)
        assert len(b_sec_pd.aggregate_bars("5m")) == 2

        # Integer epoch milliseconds (> 10**12)
        pl_epoch_ms = pl_epoch_s.with_columns((pl.col("timestamp") * 1000).alias("timestamp"))
        b_ms = Bars(pl_epoch_ms, "test", asset, return_polars=True)
        assert len(b_ms.aggregate_bars("5m")) == 2

        # Utf8 string timestamp column (both Polars-backed and Pandas-backed)
        pl_str = pl.DataFrame(
            {
                "timestamp": [f"2025-01-06 09:{30 + i:02d}:00" for i in range(10)],
                "open": [100.0 + i for i in range(10)],
                "high": [101.0 + i for i in range(10)],
                "low": [99.0 + i for i in range(10)],
                "close": [100.5 + i for i in range(10)],
                "volume": [10.0] * 10,
            }
        )
        b_str = Bars(pl_str, "test", asset, return_polars=True)
        assert len(b_str.aggregate_bars("5 minutes")) == 2
        b_str_pd = Bars(pl_str.to_pandas(), "test", asset, return_polars=False)
        assert len(b_str_pd.aggregate_bars("5 minutes")) == 2

        # Errors: non-string frequency, bad frequency string, missing datetime col, unsupported dt dtype
        with pytest.raises(ValueError, match="frequency must be a string"):
            bars.aggregate_bars(5)
        with pytest.raises(ValueError, match="Unsupported frequency"):
            bars.aggregate_bars("5weeks")
        with pytest.raises(ValueError, match="Unsupported frequency"):
            bars.aggregate_bars("not-a-freq")

        b_no_dt = Bars(
            pl.DataFrame({"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [1.0]}),
            "test",
            asset,
            return_polars=True,
        )
        with pytest.raises(ValueError, match="No datetime column"):
            b_no_dt.aggregate_bars("5m")

        b_float_ts = Bars(
            pl.DataFrame(
                {
                    "timestamp": [1.5, 2.5],
                    "open": [1.0, 2.0],
                    "high": [2.0, 3.0],
                    "low": [0.5, 1.5],
                    "close": [1.5, 2.5],
                    "volume": [1.0, 2.0],
                }
            ),
            "test",
            asset,
            return_polars=True,
        )
        with pytest.raises(ValueError, match="unsupported dtype"):
            b_float_ts.aggregate_bars("5m")


# ===========================================================================
# 4. Data module helpers & Data class
# ===========================================================================


class TestDataHelpers:
    def test_intraday_bar_state_all_branches(self):
        class Owner:
            pass

        idx = pd.date_range("2025-01-06 09:30", periods=5, freq="1min", tz=NY)
        idx_ns = idx.as_unit("ns").asi8
        owner = Owner()

        # Non-intraday or None index_ns
        assert _intraday_bar_state(idx_ns, 0, idx[0], timestep="day", index_tz=NY, cache_owner=owner) is None
        assert _intraday_bar_state(None, 0, idx[0], timestep="minute", index_tz=NY, cache_owner=owner) is None
        # Invalid i
        assert _intraday_bar_state(idx_ns, "bad", idx[0], timestep="minute", index_tz=NY, cache_owner=owner) is None
        assert _intraday_bar_state(idx_ns, -1, idx[0], timestep="minute", index_tz=NY, cache_owner=owner) is None
        assert _intraday_bar_state(idx_ns, 99, idx[0], timestep="minute", index_tz=NY, cache_owner=owner) is None
        # Invalid dt
        assert _intraday_bar_state(idx_ns, 0, "not-a-date", timestep="minute", index_tz=NY, cache_owner=owner) is None

        # Forming at bar start
        assert _intraday_bar_state(idx_ns, 0, idx[0], timestep="minute", index_tz=NY, cache_owner=owner) == "forming"
        # Next bar exists at idx[1] -> returns None for i=0 at idx[1]
        assert _intraday_bar_state(idx_ns, 0, idx[1], timestep="minute", index_tz=NY, cache_owner=owner) is None
        # bar_start > dt_ns -> None
        assert (
            _intraday_bar_state(
                idx_ns, 2, idx[1], timestep="minute", index_tz=NY, cache_owner=owner
            )
            is None
        )

        # Last bar at +30s is forming, at +60s is closed
        assert (
            _intraday_bar_state(
                idx_ns, 4, idx[4] + pd.Timedelta(seconds=30), timestep="minute", index_tz=NY, cache_owner=owner
            )
            == "forming"
        )
        assert (
            _intraday_bar_closed_at(
                idx_ns, 4, idx[4] + pd.Timedelta(seconds=60), timestep="minute", index_tz=NY, cache_owner=owner
            )
            is True
        )

        # Aware Python datetime, naive pd.Timestamp, naive Python datetime, string dt
        py_dt = (idx[4] + pd.Timedelta(seconds=60)).to_pydatetime()
        assert _intraday_bar_state(idx_ns, 4, py_dt, timestep="minute", index_tz=NY, cache_owner=owner) == "closed"
        naive_ts = pd.Timestamp("2025-01-06 09:35:00")
        assert _intraday_bar_state(idx_ns, 4, naive_ts, timestep="minute", index_tz=NY, cache_owner=owner) == "closed"
        naive_py = datetime.datetime(2025, 1, 6, 9, 35, 0)
        assert _intraday_bar_state(idx_ns, 4, naive_py, timestep="minute", index_tz=NY, cache_owner=owner) == "closed"

        # Naive index with aware pd.Timestamp and aware datetime
        naive_idx = pd.date_range("2025-01-06 09:30", periods=3, freq="5min")
        naive_ns = naive_idx.as_unit("ns").asi8
        owner2 = Owner()
        aware_ts = pd.Timestamp("2025-01-06 09:45:00", tz="UTC")
        assert (
            _intraday_bar_state(naive_ns, 2, aware_ts, timestep="minute", index_tz=None, cache_owner=owner2)
            == "closed"
        )
        aware_py = datetime.datetime(2025, 1, 6, 9, 41, 0, tzinfo=datetime.timezone.utc)
        assert (
            _intraday_bar_state(naive_ns, 2, aware_py, timestep="minute", index_tz=None, cache_owner=owner2)
            == "forming"
        )

        # Hour timestep + immutable cache_owner (setattr fails gracefully)
        hr_idx = pd.date_range("2025-01-06 09:00", periods=2, freq="1h", tz=NY)
        hr_ns = hr_idx.as_unit("ns").asi8
        assert (
            _intraday_bar_state(
                hr_ns, 1, hr_idx[1] + pd.Timedelta(hours=1), timestep="hour", index_tz=NY, cache_owner=object()
            )
            == "closed"
        )

        # Single-row intraday series (n == 1) without declared native duration stays "forming"
        # because closure is not causally knowable from one observation alone; declaring a native
        # 1-minute duration closes it at +1min. Overnight-only gaps (positive.size == 0) fall back
        # to nominal_ns (1 minute).
        single_idx = pd.date_range("2025-01-06 09:30", periods=1, freq="1min", tz=NY)
        single_ns = single_idx.as_unit("ns").asi8
        assert (
            _intraday_bar_state(
                single_ns, 0, single_idx[0] + pd.Timedelta(minutes=1), timestep="minute", index_tz=NY, cache_owner=Owner()
            )
            == "forming"
        )
        assert (
            _intraday_bar_state(
                single_ns, 0, single_idx[0] + pd.Timedelta(minutes=15), timestep="minute", index_tz=NY, cache_owner=Owner()
            )
            == "forming"
        )
        declared_owner = Owner()
        declared_owner._native_timestep_quantity = 1
        declared_owner._native_timestep_unit = "minute"
        assert (
            _intraday_bar_state(
                single_ns, 0, single_idx[0] + pd.Timedelta(minutes=1), timestep="minute", index_tz=NY, cache_owner=declared_owner
            )
            == "closed"
        )
        overnight_idx = pd.DatetimeIndex(["2025-01-06 16:00", "2025-01-07 09:30"], tz=NY)
        overnight_ns = overnight_idx.as_unit("ns").asi8
        assert (
            _intraday_bar_state(
                overnight_ns,
                1,
                overnight_idx[1] + pd.Timedelta(minutes=1),
                timestep="minute",
                index_tz=NY,
                cache_owner=Owner(),
            )
            == "closed"
        )

    def test_repair_quote_source_times_and_warn_off_grid(self, caplog):
        idx = pd.date_range("2025-01-06 09:30", periods=3, freq="1min", tz=NY)
        # Missing side column -> fills NaT
        frame_no_side = pd.DataFrame({"last_bid_time": idx}, index=idx)
        _repair_quote_source_times(frame_no_side, frame_no_side.copy())
        assert frame_no_side["last_bid_time"].isna().all()

        # Present side column with observed unknown-time event
        before = pd.DataFrame(
            {
                "bid": [10.0, np.nan, 11.0],
                "last_bid_time": [idx[0], pd.NaT, pd.NaT],
            },
            index=idx,
        )
        after = before.copy()
        after["bid"] = after["bid"].ffill()
        _repair_quote_source_times(after, before)
        assert after["last_bid_time"].iloc[0] == idx[0]
        assert after["last_bid_time"].iloc[1] == idx[0]
        assert pd.isna(after["last_bid_time"].iloc[2])

        # _warn_off_grid_actions
        class DummyOwner:
            asset = Asset("AAPL")

        owner = DummyOwner()
        # Empty target index
        _warn_off_grid_actions(owner, pd.DataFrame(index=idx), pd.DatetimeIndex([]))
        assert not getattr(owner, "_off_grid_actions_warned", False)

        # Off-grid dividend & stock_splits inside window
        raw_df = pd.DataFrame(
            {"dividend": [0.0, 0.5, 0.0], "stock_splits": [0.0, 2.0, 0.0]},
            index=idx,
        )
        target_idx = pd.DatetimeIndex([idx[0], idx[2]])
        _warn_off_grid_actions(owner, raw_df, target_idx)
        assert owner._off_grid_actions_warned is True
        # Already warned -> no-op
        _warn_off_grid_actions(owner, raw_df, target_idx)


class TestDataInitAndTrim:
    def test_init_validations_and_columns(self):
        df = _make_minute_df(periods=10)
        btc = Asset("BTC", "crypto")
        usd = Asset("USD", "crypto")

        # Crypto without quote
        with pytest.raises(ValueError, match="without a corresponding"):
            Data(btc, df)
        # Quote not an Asset
        with pytest.raises(ValueError, match="must be an Asset object"):
            Data(btc, df, quote="USD")
        # Invalid timestep
        with pytest.raises(ValueError, match="Timestep must be one of"):
            Data(Asset("AAPL"), df, timestep="week")
        # Valid crypto with quote
        d_crypto = Data(btc, df, quote=usd)
        assert d_crypto.quote == usd

        # Date column in columns (not index) + uppercase OHLCV columns + explicit timezone
        df_col = _make_minute_df(periods=5, tz=None).reset_index()
        df_col = df_col.rename(
            columns={"index": "Timestamp", "open": "Open", "high": "High", "low": "Low", "close": "Close", "volume": "Volume"}
        )
        d_col = Data(Asset("AAPL"), df_col, timezone="America/New_York")
        assert list(d_col.df.columns[:5]) == ["open", "high", "low", "close", "volume"]

        # Single DST fall-back ambiguous timestamp triggers ambiguous=True fallback in __init__ and set_date_format
        ambig = pd.DataFrame(
            {
                "open": [10.0],
                "high": [11.0],
                "low": [9.0],
                "close": [10.5],
                "volume": [100.0],
            },
            index=pd.DatetimeIndex(["2024-11-03 01:30:00"]),
        )
        d_ambig_tz = Data(Asset("AAPL"), ambig.copy(), timezone="America/New_York")
        assert len(d_ambig_tz.df) == 1
        d_ambig_default = Data(Asset("AAPL"), ambig.copy())
        assert len(d_ambig_default.df) == 1

        # UTC index converted to DEFAULT_PYTZ
        d_utc = Data(Asset("AAPL"), _make_daily_df(periods=5, tz=UTC), timestep="day")
        assert d_utc._day_label_timezone is not None
        assert str(d_utc.df.index.tz) == str(NY)

        # TypeError when passing datetime.date instead of datetime.datetime
        with pytest.raises(TypeError, match="full datetimes"):
            Data(Asset("AAPL"), df, date_start=datetime.date(2025, 1, 6))

        # Empty after trim raises ValueError
        with pytest.raises(ValueError, match="empty dataframe"):
            Data(
                Asset("AAPL"),
                df,
                date_start=datetime.datetime(2020, 1, 1),
                date_end=datetime.datetime(2020, 1, 2),
            )

        # iter_index property getter and setter override
        d = Data(Asset("AAPL"), df)
        idx_series = d.iter_index
        assert len(idx_series) == 10
        d.iter_index = pd.Series([0, 1])
        assert len(d.iter_index) == 2

        # NaN detection flags
        df_nan = _make_minute_df(periods=5, include_dividend=True, include_splits=True)
        df_nan.iloc[1, df_nan.columns.get_loc("close")] = np.nan
        df_nan.iloc[1, df_nan.columns.get_loc("volume")] = np.nan
        df_nan.iloc[1, df_nan.columns.get_loc("dividend")] = np.nan
        df_nan.iloc[1, df_nan.columns.get_loc("stock_splits")] = np.nan
        d_nan = Data(Asset("AAPL"), df_nan)
        assert d_nan._ohlc_has_nan is True
        assert d_nan._volume_has_nan is True
        assert d_nan._dividend_has_nan is True
        assert d_nan._stock_splits_has_nan is True


class TestDataRepairAndLookup:
    def test_repair_times_and_fill_comprehensive(self):
        # Build 2-session minute dataset with duplicates, missing OHLC/volume, quotes across gap, corporate actions
        idx1 = pd.date_range("2025-01-06 09:30", periods=5, freq="1min", tz=NY)
        idx2 = pd.date_range("2025-01-07 09:30", periods=5, freq="1min", tz=NY)
        raw_idx = pd.DatetimeIndex([idx1[0], idx1[0], idx1[2], idx2[1], idx2[3]])
        raw_df = pd.DataFrame(
            {
                "open": [100.0, 100.0, np.nan, 110.0, 112.0],
                "high": [101.0, 101.0, 103.0, 111.0, 113.0],
                "low": [99.0, 99.0, 101.0, 109.0, 111.0],
                "close": [100.5, 100.5, 102.0, 110.5, 112.5],
                "volume": [500.0, 500.0, np.nan, 600.0, 700.0],
                "bid": [100.4, 100.4, 101.9, 110.4, 112.4],
                "ask": [100.6, 100.6, 102.1, 110.6, 112.6],
                "bid_size": [10.0, 10.0, 20.0, 30.0, 40.0],
                "ask_size": [15.0, 15.0, 25.0, 35.0, 45.0],
                "last_bid_time": [idx1[0], idx1[0], idx1[2], idx2[1], idx2[3]],
                "last_ask_time": [idx1[0], idx1[0], idx1[2], idx2[1], idx2[3]],
                "dividend": [0.0, 0.0, 0.5, 0.0, 0.0],
                "stock_splits": [0.0, 0.0, 0.0, 2.0, 0.0],
            },
            index=raw_idx,
        )
        data = Data(Asset("AAPL"), raw_df, timestep="minute")
        full_idx = idx1.append(idx2)
        data.repair_times_and_fill(full_idx)

        # Deduplicated and aligned across both sessions (up to datetime_end = idx2[3])
        assert len(data.df) == len(full_idx) - 1
        assert data.df.loc[idx1[0], "bar_is_observed"] == True  # noqa: E712
        assert data.df.loc[idx1[1], "bar_is_observed"] == False  # noqa: E712
        # Dividend & stock_splits NOT forward-filled onto inserted rows
        assert data.df.loc[idx1[2], "dividend"] == pytest.approx(0.5)
        assert data.df.loc[idx1[3], "dividend"] == pytest.approx(0.0)
        assert data.df.loc[idx2[1], "stock_splits"] == pytest.approx(2.0)
        assert data.df.loc[idx2[2], "stock_splits"] == pytest.approx(0.0)
        # Session boundary gap (>2h) clears ffilled quote on idx2[0], preserves real quote on idx2[1]
        assert pd.isna(data.df.loc[idx2[0], "bid"])
        assert data.df.loc[idx2[1], "bid"] == pytest.approx(110.4)
        # NaN open filled from close, NaN volume filled with 0
        assert data.df.loc[idx1[2], "open"] == pytest.approx(102.0)
        assert data.df.loc[idx1[2], "volume"] == pytest.approx(0.0)
        # Derived columns precomputed
        assert {"price_change", "dividend_yield", "return"}.issubset(data.df.columns)

        # Repeated repair with newly appended raw row (bar_is_observed=NaN -> True)
        extra_ts = idx2[-1] + pd.Timedelta(minutes=1)
        extra_row = pd.DataFrame(
            {"open": [113.0], "high": [114.0], "low": [112.0], "close": [113.5], "volume": [800.0]},
            index=pd.DatetimeIndex([extra_ts]),
        )
        data.df = pd.concat([data.df, extra_row])
        data.datetime_end = extra_ts.to_pydatetime()
        data.repair_times_and_fill(data.df.index)
        assert data.df.loc[extra_ts, "bar_is_observed"] == True  # noqa: E712

    def test_repair_missing_columns_microsecond_index_and_large_frame(self, monkeypatch):
        # Dataset missing volume and open/high/low (quote-only)
        idx = pd.date_range("2025-01-06 09:30", periods=4, freq="1min", tz=NY)
        df_qonly = pd.DataFrame({"bid": [1.0, 1.1, 1.2, 1.3], "ask": [1.2, 1.3, 1.4, 1.5]}, index=idx)
        d_q = Data(Asset("AAPL"), df_qonly, timestep="minute")
        d_q.repair_times_and_fill(idx)
        assert "volume" in d_q.df.columns
        assert {"open", "high", "low", "close"}.issubset(d_q.df.columns)

        # Microsecond precision index normalized to ns + large-frame branch (_ITER_INDEX_DICT_MAX_ROWS=2)
        import lumibot.entities.data as data_mod

        monkeypatch.setattr(data_mod, "_ITER_INDEX_DICT_MAX_ROWS", 2)
        us_idx = idx.as_unit("us")
        df_us = _make_minute_df(periods=4)
        df_us.index = us_idx
        d_us = Data(Asset("SPY"), df_us, timestep="minute")
        d_us.repair_times_and_fill(us_idx)
        assert d_us.iter_index_dict == {}  # large frame skipped dict build
        assert d_us._index_values_ns is not None
        # Binary search and monotonic cursor work accurately on microsecond index
        assert d_us.get_iter_count(us_idx[1]) == 1
        assert d_us.get_iter_count(us_idx[1]) == 1  # repeated dt short-circuit
        assert d_us.get_iter_count(us_idx[3]) == 3  # cursor forward advance
        assert d_us.get_iter_count(us_idx[0]) == 0  # backward binary search

        # Fallback when _index_values_ns is None
        d_us._index_values_ns = None
        d_us._iter_count_last_dt_key = None
        assert d_us.get_iter_count(us_idx[2]) == 2

    def test_repair_object_dtype_derived_columns_fallback(self):
        idx = pd.date_range("2025-01-06 09:30", periods=3, freq="1min", tz=NY)
        df_div = pd.DataFrame(
            {
                "open": ["10", "11", "12"],
                "high": ["11", "12", "13"],
                "low": ["9", "10", "11"],
                "close": ["10", "bad", "12"],
                "volume": [100, 100, 100],
                "dividend": ["0", "bad", "0.5"],
            },
            index=idx,
            dtype=object,
        )
        d1 = Data(Asset("AAPL"), df_div, timestep="minute")
        d1.repair_times_and_fill(idx)
        assert "return" in d1.df.columns

        df_nodiv = df_div.drop(columns=["dividend"])
        d2 = Data(Asset("AAPL"), df_nodiv, timestep="minute")
        d2.repair_times_and_fill(idx)
        assert "return" in d2.df.columns

        # Single-row DataFrames with and without dividend, plus pre-existing derived columns
        one_div = _make_minute_df(periods=1, include_dividend=True)
        d_one_div = Data(Asset("AAPL"), one_div, timestep="minute")
        d_one_div.repair_times_and_fill(one_div.index)
        assert "return" in d_one_div.df.columns
        # Second repair sees derived columns already present
        d_one_div.repair_times_and_fill(d_one_div.df.index)

        one_nodiv = _make_minute_df(periods=1)
        d_one_nodiv = Data(Asset("AAPL"), one_nodiv, timestep="minute")
        d_one_nodiv.repair_times_and_fill(one_nodiv.index)
        d_one_nodiv.repair_times_and_fill(d_one_nodiv.df.index)

        # Daily with non-midnight timestamp -> _day_label_timezone stays None
        non_mid_idx = pd.date_range("2025-01-02 16:00", periods=3, freq="1D", tz=NY)
        df_nm = _make_daily_df(periods=3)
        df_nm.index = non_mid_idx
        d_nm = Data(Asset("AAPL"), df_nm, timestep="day")
        assert d_nm._day_label_timezone is None

        # _range_comparison_index with naive index
        naive_idx = pd.date_range("2025-01-02", periods=3, freq="1D")
        assert d_nm._range_comparison_index(naive_idx).equals(naive_idx)

        # Lazy repair_times_and_fill via get_iter_count, check_data, and _date_range_row_bounds
        d_lazy = Data(Asset("AAPL"), _make_minute_df(periods=5), timestep="minute")
        assert d_lazy.get_iter_count(d_lazy.df.index[2]) == 2
        d_lazy2 = Data(Asset("AAPL"), _make_minute_df(periods=5), timestep="minute")
        assert d_lazy2.get_last_price(d_lazy2.df.index[2]) is not None
        d_lazy3 = Data(Asset("AAPL"), _make_minute_df(periods=5), timestep="minute")
        assert d_lazy3._date_range_row_bounds(None, None) == (0, 5)


class TestDataStrictChecksPricingAndQuotes:
    def test_strict_end_and_stale_bar_checks(self):
        df = _make_minute_df(periods=10)
        d = Data(Asset("AAPL"), df, timestep="minute")
        d.repair_times_and_fill(d.df.index)

        # strict_end_check False -> tolerances are None
        assert d._strict_intraday_bar_age_tolerance() is None
        assert d._strict_end_lag_tolerance(None) is None
        assert d._strict_end_lag_tolerance("bad_unit") is None
        assert d._strict_end_lag_tolerance("day") is None

        # Enable strict_end_check
        d.strict_end_check = True
        assert d._strict_intraday_bar_age_tolerance() == datetime.timedelta(minutes=3)
        assert d._strict_intraday_bar_age_tolerance("5minute") == datetime.timedelta(minutes=10)
        assert d._strict_intraday_bar_age_tolerance("1minute") == datetime.timedelta(minutes=1)
        assert d._strict_intraday_bar_age_tolerance("2hour") == datetime.timedelta(hours=4)
        assert d._strict_intraday_bar_age_tolerance("day") is None
        assert d._strict_end_lag_tolerance("5minute") == datetime.timedelta(minutes=10)
        assert d._strict_end_lag_tolerance("2hour") == datetime.timedelta(hours=4)
        assert d._strict_end_lag_tolerance("1minute") == datetime.timedelta(minutes=1)

        # Crypto multipliers
        btc = Asset("BTC", "crypto")
        usd = Asset("USD", "crypto")
        d_crypto = Data(btc, df.copy(), quote=usd, timestep="minute")
        d_crypto.strict_end_check = True
        assert d_crypto._strict_intraday_bar_age_tolerance() == datetime.timedelta(minutes=15)
        assert d_crypto._strict_intraday_bar_age_tolerance("5minute") == datetime.timedelta(minutes=15)
        assert d_crypto._strict_end_lag_tolerance("5minute") == datetime.timedelta(minutes=15)

        # _timestamp_for_iter_count negative / out-of-range / NaT
        assert d._timestamp_for_iter_count(-1) is None
        assert d._timestamp_for_iter_count(9999) is None

        # Stale bar error across gap
        stale_dt = d.df.index[-1] + pd.Timedelta(minutes=30)
        err = d._strict_intraday_stale_bar_error(
            dt_key=stale_dt.to_pydatetime(), iter_count=len(d.df) - 1, length=1, timeshift=0
        )
        assert err is not None and "stale" in err

        # Within tolerance -> None
        fresh_dt = d.df.index[-1] + pd.Timedelta(seconds=30)
        assert (
            d._strict_intraday_stale_bar_error(
                dt_key=fresh_dt.to_pydatetime(), iter_count=len(d.df) - 1, length=1, timeshift=0
            )
            is None
        )

        # Naive dt vs aware bar_ts
        naive_stale = d.df.index[-1].tz_localize(None) + pd.Timedelta(minutes=30)
        assert (
            d._strict_intraday_stale_bar_error(
                dt_key=naive_stale.to_pydatetime(), iter_count=len(d.df) - 1, length=1, timeshift=0
            )
            is not None
        )

        # Invalid dt_key -> None, plus naive bar_ts vs aware dt_key and both naive, and NaT bar_ts
        assert d._strict_intraday_stale_bar_error(dt_key="not-a-date", iter_count=0, length=1, timeshift=0) is None
        assert d._strict_intraday_stale_bar_error(dt_key=pd.NaT, iter_count=0, length=1, timeshift=0) is None
        assert d._strict_intraday_bar_age_tolerance("bogus_unit") is None
        with patch("lumibot.entities.data.parse_timestep_qty_and_unit", side_effect=RuntimeError("boom")):
            assert d._strict_intraday_bar_age_tolerance("bad") is None
            assert d._strict_end_lag_tolerance("bad") is None

        with patch.object(d, "_timestamp_for_iter_count", return_value=pd.Timestamp("2025-01-06 09:30:00")):
            assert (
                d._strict_intraday_stale_bar_error(
                    dt_key=datetime.datetime(2025, 1, 6, 10, 0, tzinfo=NY), iter_count=0, length=1, timeshift=0
                )
                is not None
            )
            assert (
                d._strict_intraday_stale_bar_error(
                    dt_key=datetime.datetime(2025, 1, 6, 10, 0), iter_count=0, length=1, timeshift=0
                )
                is not None
            )
        with patch.object(d, "_timestamp_for_iter_count", return_value=None):
            assert d._strict_intraday_stale_bar_error(dt_key=d.df.index[0], iter_count=0, length=1, timeshift=0) is None

        # Stale bar inside range triggers stale_bar_error in check_data (mid-dataset gap)
        gap_idx = pd.DatetimeIndex(["2025-01-06 09:30", "2025-01-06 10:30"], tz=NY)
        d_midgap = Data(Asset("AAPL"), _make_minute_df(periods=2).set_axis(gap_idx), timestep="minute")
        d_midgap.repair_times_and_fill(gap_idx)
        d_midgap.strict_end_check = True
        with pytest.raises(ValueError, match="stale"):
            d_midgap.get_last_price(pd.Timestamp("2025-01-06 10:00", tz=NY))

        # NaT in bar_timestamp -> _timestamp_for_iter_count returns None
        d_midgap.datalines["bar_timestamp"].dataline = np.array([pd.NaT, pd.NaT], dtype=object)
        assert d_midgap._timestamp_for_iter_count(0) is None

        # Strict check via check_data when dt > datetime_end
        with pytest.raises(ValueError, match="after the available data's end"):
            d.get_last_price(stale_dt)

        # Strict check passes when within _strict_request_timestep tolerance (5min -> 10min lag tolerance)
        within_dt = d.df.index[-1] + pd.Timedelta(minutes=2)
        assert d._validate_bars_request(within_dt, length=1, _strict_request_timestep="5minute") is True

        # Non-strict end check: within 3 days warns and succeeds; > 3 days raises
        d.strict_end_check = False
        within_3d = d.df.index[-1] + pd.Timedelta(days=1)
        assert d.get_last_price(within_3d) == pytest.approx(d.df["close"].iloc[-1])
        over_3d = d.df.index[-1] + pd.Timedelta(days=5)
        with pytest.raises(ValueError, match="after the available data's end"):
            d.get_last_price(over_3d)

        # Before datetime_start raises
        with pytest.raises(ValueError, match="outside of the data's date range"):
            d.get_last_price(d.df.index[0] - pd.Timedelta(minutes=5))

        # Invalid length type raises TypeError
        with pytest.raises(TypeError, match="Length must be an integer"):
            d.get_last_price(d.df.index[5], length="5")

        # timeshift=None and timedelta timeshift + insufficient history warning (data_index < 0)
        assert d.get_last_price(d.df.index[5], timeshift=None) is not None
        assert d.get_last_price(d.df.index[5], timeshift=datetime.timedelta(minutes=2)) is not None
        assert d.get_last_price(d.df.index[1], length=50) is not None

        # Daily check_data with dt > datetime_end within 3 days (debug log) and timedelta timeshift
        d_day = Data(Asset("AAPL"), _make_daily_df(periods=10), timestep="day")
        d_day.repair_times_and_fill(d_day.df.index)
        assert d_day.get_last_price(d_day.df.index[-1] + pd.Timedelta(days=1)) == pytest.approx(
            d_day.df["close"].iloc[-1]
        )
        assert d_day.get_last_price(d_day.df.index[5], timeshift=datetime.timedelta(days=2)) is not None

        # Hour timedelta timeshift
        d_hr = Data(Asset("AAPL"), _make_hourly_df(periods=10), timestep="hour")
        d_hr.repair_times_and_fill(d_hr.df.index)
        assert d_hr.get_last_price(d_hr.df.index[5], timeshift=datetime.timedelta(hours=2)) is not None

    def test_get_last_price_snapshot_and_quote(self):
        df = _make_minute_df(periods=10, include_quotes=True, include_quote_times=True)
        # Synthesize one bar where bid == ask == close to test forming-bar anti-lookahead rewrite
        df.iloc[2, df.columns.get_loc("bid")] = df.iloc[2]["close"]
        df.iloc[2, df.columns.get_loc("ask")] = df.iloc[2]["close"]
        d = Data(Asset("AAPL"), df, timestep="minute")
        d.repair_times_and_fill(d.df.index)

        # Forming bar -> get_last_price returns open; get_quote rewrites close (and synthesized bid/ask) to open
        t2 = d.df.index[2]
        assert d.get_last_price(t2) == pytest.approx(df.iloc[2]["open"])
        q2 = d.get_quote(t2)
        assert q2["close"] == pytest.approx(df.iloc[2]["open"])
        assert q2["bid"] == pytest.approx(df.iloc[2]["open"])
        assert q2["ask"] == pytest.approx(df.iloc[2]["open"])
        assert q2["bar_timestep"] == "minute"
        assert q2["bar_is_observed"] is True

        # Forming bar with real bid/ask != close keeps real bid/ask
        t3 = d.df.index[3]
        q3 = d.get_quote(t3)
        assert q3["close"] == pytest.approx(df.iloc[3]["open"])
        assert q3["bid"] == pytest.approx(df.iloc[3]["bid"])
        assert q3["ask"] == pytest.approx(df.iloc[3]["ask"])

        # Closed last bar -> get_last_price returns close
        t_after = d.df.index[-1] + pd.Timedelta(minutes=2)
        assert d.get_last_price(t_after) == pytest.approx(df.iloc[-1]["close"])

        # get_last_price when _intraday_state_at returns None
        with patch.object(d, "_intraday_state_at", return_value=None):
            assert d.get_last_price(t2) == pytest.approx(df.iloc[2]["open"])
            assert d.get_last_price(t_after) == pytest.approx(df.iloc[-1]["close"])

        # get_last_price returning None on NaN / None
        d_nan = Data(Asset("AAPL"), _make_daily_df(periods=3), timestep="day")
        d_nan.repair_times_and_fill(d_nan.df.index)
        d_nan.datalines["close"].dataline = np.array([np.nan, None, Decimal("42.5")], dtype=object)
        assert d_nan.get_last_price(d_nan.df.index[0]) is None
        assert d_nan.get_last_price(d_nan.df.index[1]) is None
        assert d_nan.get_last_price(d_nan.df.index[2]) == Decimal("42.5")

        # get_price_snapshot with various timestamp types (Timestamp, datetime, str, NaN, NaT, None, invalid)
        snap = d.get_price_snapshot(t3)
        assert snap["open"] == pytest.approx(df.iloc[3]["open"])
        assert isinstance(snap["last_trade_time"], datetime.datetime)
        assert isinstance(snap["last_bid_time"], datetime.datetime)

        d.datalines["last_trade_time"].dataline = np.array(
            [
                None,
                float("nan"),
                pd.NaT,
                datetime.datetime(2025, 1, 6, 9, 33, tzinfo=datetime.timezone.utc),
                "2025-01-06T09:34:00+00:00",
                "not-a-timestamp",
                pd.Timestamp("2025-01-06 09:36:00+00:00"),
                None,
                None,
                None,
            ],
            dtype=object,
        )
        assert d.get_price_snapshot(d.df.index[0])["last_trade_time"] is None
        assert d.get_price_snapshot(d.df.index[1])["last_trade_time"] is None
        assert d.get_price_snapshot(d.df.index[2])["last_trade_time"] is None
        assert isinstance(d.get_price_snapshot(d.df.index[3])["last_trade_time"], datetime.datetime)
        assert isinstance(d.get_price_snapshot(d.df.index[4])["last_trade_time"], datetime.datetime)
        assert d.get_price_snapshot(d.df.index[5])["last_trade_time"] is None
        assert isinstance(d.get_price_snapshot(d.df.index[6])["last_trade_time"], datetime.datetime)

        # Missing price cols & missing quote cols warning path in get_quote and get_price_snapshot
        df_partial = pd.DataFrame({"close": [10.0, 11.0], "volume": ["bad", "bad"]}, index=d.df.index[:2])
        d_part = Data(Asset("AAPL"), df_partial, timestep="minute")
        d_part.repair_times_and_fill(d_part.df.index)
        # Missing bid / last_trade_time in get_price_snapshot
        snap_part = d_part.get_price_snapshot(d_part.df.index[0])
        assert snap_part["bid"] is None and snap_part["last_trade_time"] is None
        # Remove open from datalines to trigger _quote_required_cols_present = False
        del d_part.datalines["open"]
        d_part._quote_required_cols_present = False
        d_part._quote_presence_logged = False
        q_part = d_part.get_quote(d_part.df.index[0])
        assert q_part["open"] is None
        assert q_part["bid"] is None
        assert q_part["volume"] == "bad"  # TypeError fallback in round()
        # Trigger missing_quote_cols warning separately
        d_part._quote_required_cols_present = True
        d_part._quote_presence_logged = False
        d_part.get_quote(d_part.df.index[1])
        assert d_part._quote_presence_logged is True


class TestDataGetBarsAndResampling:
    def test_get_bars_dict_and_between_dates_dict(self):
        df_min = _make_minute_df(periods=20)
        d_min = Data(Asset("AAPL"), df_min, timestep="minute")
        d_min.repair_times_and_fill(d_min.df.index)

        # Intraday forming -> excludes bar at dt
        res = d_min._get_bars_dict(d_min.df.index[5], length=3, timeshift=None)
        assert len(res["close"]) == 3
        assert res["close"][-1] == pytest.approx(df_min.iloc[4]["close"])

        # Intraday closed after last bar -> includes last bar
        res_closed = d_min._get_bars_dict(d_min.df.index[-1] + pd.Timedelta(minutes=2), length=3)
        assert res_closed["close"][-1] == pytest.approx(df_min.iloc[-1]["close"])

        # Timedelta timeshift + negative/huge timeshift clamping
        res_td = d_min._get_bars_dict(d_min.df.index[10], length=3, timeshift=datetime.timedelta(minutes=2))
        assert len(res_td["close"]) == 3
        res_neg = d_min._get_bars_dict(d_min.df.index[10], length=3, timeshift=-100)
        assert len(res_neg["close"]) == 3
        res_zero = d_min._get_bars_dict(d_min.df.index[5], length=0)
        assert len(res_zero["close"]) == 1
        res_far = d_min._get_bars_dict(d_min.df.index[2], length=2, timeshift=100)
        assert len(res_far["close"]) == 0

        # Daily _get_bars_dict and timedelta
        d_day = Data(Asset("AAPL"), _make_daily_df(periods=10), timestep="day")
        d_day.repair_times_and_fill(d_day.df.index)
        res_d = d_day._get_bars_dict(d_day.df.index[5], length=3, timeshift=datetime.timedelta(days=1))
        assert len(res_d["close"]) == 3

        # Hour timedelta in _get_bars_dict & _normalize_timeshift_to_rows
        d_hr = Data(Asset("AAPL"), _make_hourly_df(periods=10), timestep="hour")
        d_hr.repair_times_and_fill(d_hr.df.index)
        res_h = d_hr._get_bars_dict(d_hr.df.index[5], length=2, timeshift=datetime.timedelta(hours=1))
        assert len(res_h["close"]) == 2
        assert d_hr._normalize_timeshift_to_rows(datetime.timedelta(hours=3)) == 3
        assert d_day._normalize_timeshift_to_rows(datetime.timedelta(days=2)) == 2
        assert d_min._normalize_timeshift_to_rows(datetime.timedelta(minutes=4)) == 4
        assert d_min._normalize_timeshift_to_rows(None) == 0

        # _get_bars_between_dates_dict
        between = d_min._get_bars_between_dates_dict(
            start_date=d_min.df.index[2], end_date=d_min.df.index[7]
        )
        assert len(between["close"]) == 5

    def test_get_bars_native_fast_paths_and_nan_handling(self):
        # 1. Native 1-minute fast path with cache hit
        df_min = _make_minute_df(periods=30, include_dividend=True, include_splits=True)
        d = Data(Asset("AAPL"), df_min, timestep="minute")
        d.repair_times_and_fill(d.df.index)
        t = d.df.index[15]
        b1 = d.get_bars(t, length=5, timestep="minute")
        b2 = d.get_bars(t, length=5, timestep="minute")  # cache hit (returns detached copy)
        pd.testing.assert_frame_equal(b1, b2)
        assert b1 is not b2
        assert not np.shares_memory(b1["close"].to_numpy(), b2["close"].to_numpy())
        assert len(b1) == 5

        # Clear cached schema flags & set NaN flags to cover fillna + dropna branch on native_1
        d._get_bars_slice_cache_key = None
        for attr in ("_bars_has_volume", "_bars_has_dividend", "_bars_has_stock_splits", "_bars_required_cols"):
            delattr(d, attr)
        d._volume_has_nan = True
        d._dividend_has_nan = True
        d._stock_splits_has_nan = True
        d._ohlc_has_nan = True
        b3 = d.get_bars(t, length=5, timestep="minute")
        assert len(b3) == 5

        # Empty window returns None
        assert d.get_bars(d.df.index[0], length=5, timestep="minute") is None

        # 2. Native multi-minute fast path (_native_timestep_quantity=15, _native_timestep_unit="minute")
        idx15 = pd.date_range("2025-01-06 09:30", periods=10, freq="15min", tz=NY)
        df15 = _make_minute_df(start="2025-01-06 09:30", periods=10, freq="15min", include_dividend=True, include_splits=True)
        d15 = Data(Asset("SPY"), df15, timestep="minute")
        d15._native_timestep_quantity = 15
        d15._native_timestep_unit = "minute"
        d15.repair_times_and_fill(idx15)
        m1 = d15.get_bars(idx15[5], length=3, timestep="15minute")
        m2 = d15.get_bars(idx15[5], length=3, timestep="15minute")  # cache hit (returns detached copy)
        pd.testing.assert_frame_equal(m1, m2)
        assert m1 is not m2
        assert not np.shares_memory(m1["close"].to_numpy(), m2["close"].to_numpy())
        assert len(m1) == 3

        # Trigger fillna/dropna & missing schema cache flags on native multi-minute path
        d15._get_bars_slice_cache_key = None
        for attr in ("_bars_has_volume", "_bars_has_dividend", "_bars_has_stock_splits", "_bars_required_cols"):
            delattr(d15, attr)
        d15._volume_has_nan = True
        d15._dividend_has_nan = True
        d15._stock_splits_has_nan = True
        d15._ohlc_has_nan = True
        m3 = d15.get_bars(idx15[5], length=3, timestep="15minute")
        assert len(m3) == 3
        assert d15.get_bars(idx15[0], length=3, timestep="15minute") is None

        # 3. Native 1-hour and 1-day fast paths
        d_hr = Data(Asset("AAPL"), _make_hourly_df(periods=12), timestep="hour")
        d_hr.repair_times_and_fill(d_hr.df.index)
        assert len(d_hr.get_bars(d_hr.df.index[5], length=3, timestep="hour")) == 3

        d_day = Data(Asset("AAPL"), _make_daily_df(periods=12), timestep="day")
        d_day.repair_times_and_fill(d_day.df.index)
        assert len(d_day.get_bars(d_day.df.index[5], length=3, timestep="day")) == 3

    def test_get_bars_resampling_and_window_resample_cache(self):
        # Multi-day minute series so we can resample to 5min, 7min, 1hour, 2hour, and day
        idx_d1 = pd.date_range("2025-01-06 09:30", periods=180, freq="1min", tz=NY)
        idx_d2 = pd.date_range("2025-01-07 09:30", periods=180, freq="1min", tz=NY)
        idx_d3 = pd.date_range("2025-01-08 09:30", periods=180, freq="1min", tz=NY)
        idx_all = idx_d1.append(idx_d2).append(idx_d3)
        base = 100.0 + np.arange(len(idx_all), dtype="float64") * 0.1
        df_all = pd.DataFrame(
            {
                "open": base,
                "high": base + 0.5,
                "low": base - 0.5,
                "close": base + 0.2,
                "volume": np.full(len(idx_all), 100.0, dtype="float64"),
                "dividend": np.zeros(len(idx_all), dtype="float64"),
                "stock_splits": np.zeros(len(idx_all), dtype="float64"),
            },
            index=idx_all,
        )
        d = Data(Asset("AAPL"), df_all, timestep="minute")
        d.repair_times_and_fill(idx_all)

        # 5min -> uses _resample_minute_window (aligned and unaligned start inside bin + cache hit!)
        t_aligned = idx_d2[20]  # 09:50
        r5_a = d.get_bars(t_aligned, length=3, timestep="5minute")
        assert len(r5_a) == 3
        # Unaligned start inside bin (09:52, length=3 -> 15 min back = 09:37 inside 09:35 bin)
        t_unaligned = idx_d2[22]
        r5_u = d.get_bars(t_unaligned, length=3, timestep="5minute")
        assert len(r5_u) <= 3

        # Unaligned start inside single bin with no body rows (len(body) == 0)
        agg_min = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        r_single_bin = d._resample_minute_window(d._bars_df.iloc[1:4], 1, 4, 5, agg_min)
        assert r_single_bin is not None and len(r_single_bin) == 1

        # Empty window on resampling path returns None (row 0 requesting 5min)
        assert d.get_bars(idx_d1[0], length=2, timestep="5minute") is None

        # _get_bars_source_frame when _bars_df is None (with and without _bars_cols)
        d._bars_df = None
        assert d._get_bars_source_frame() is not None
        d._bars_df = None
        orig_cols = d._bars_cols
        d._bars_cols = []
        assert d._get_bars_source_frame() is d.df
        d._bars_cols = orig_cols

        # _get_bars_dict direct call with timeshift=None & timedelta (bypassing check_data)
        raw_fn = Data._get_bars_dict.__closure__[0].cell_contents
        assert len(raw_fn(d, idx_d1[5], length=2, timeshift=None)["close"]) == 2
        assert len(raw_fn(d, idx_d1[5], length=2, timeshift=datetime.timedelta(minutes=1))["close"]) == 2
        assert len(raw_fn(d, idx_d1[5], length=-2, timeshift=0)["close"]) == 1
        d_hr_tmp = Data(Asset("AAPL"), _make_hourly_df(periods=6), timestep="hour")
        d_hr_tmp.repair_times_and_fill(d_hr_tmp.df.index)
        assert len(raw_fn(d_hr_tmp, d_hr_tmp.df.index[3], length=2, timeshift=datetime.timedelta(hours=1))["close"]) == 2
        d_dy_tmp = Data(Asset("AAPL"), _make_daily_df(periods=6), timestep="day")
        d_dy_tmp.repair_times_and_fill(d_dy_tmp.df.index)
        assert len(raw_fn(d_dy_tmp, d_dy_tmp.df.index[3], length=2, timeshift=datetime.timedelta(days=1))["close"]) == 2

        # 5min with a gap (NaN bin in whole resample -> triggers clean.iloc[lo:hi] branch!)
        idx_gap = idx_d1[:20].append(idx_d1[40:60])
        d_gap = Data(Asset("AAPL"), df_all.loc[idx_gap].copy(), timestep="minute")
        d_gap.repair_times_and_fill(idx_gap)
        r_gap = d_gap.get_bars(idx_gap[-1] + pd.Timedelta(minutes=1), length=6, timestep="5minute")
        assert len(r_gap) >= 1

        # 7min -> not in _WINDOW_RESAMPLE_MINUTES -> falls back to resample_ohlcv
        r7 = d.get_bars(idx_d2[50], length=4, timestep="7minute")
        assert len(r7) >= 1

        # minute -> 1hour and 2hour
        r_1h = d.get_bars(idx_d2[120], length=2, timestep="1hour")
        assert len(r_1h) >= 1
        r_2h = d.get_bars(idx_d2[150], length=2, timestep="2hour")
        assert len(r_2h) >= 1

        # minute -> day (drops partial current day)
        r_day = d.get_bars(idx_d3[30], length=2, timestep="day")
        assert len(r_day) == 2
        assert r_day.index.max() < idx_d3[30].replace(hour=0, minute=0, second=0, microsecond=0)

        # hour -> 2hour and hour -> day
        d_hr = Data(Asset("AAPL"), _make_hourly_df(periods=72), timestep="hour")
        d_hr.repair_times_and_fill(d_hr.df.index)
        assert len(d_hr.get_bars(d_hr.df.index[30], length=3, timestep="2hour")) >= 1
        assert len(d_hr.get_bars(d_hr.df.index[60], length=2, timestep="day")) >= 1

        # day -> 2day
        d_day = Data(Asset("AAPL"), _make_daily_df(periods=15, include_dividend=True, include_splits=True), timestep="day")
        d_day.repair_times_and_fill(d_day.df.index)
        assert len(d_day.get_bars(d_day.df.index[12], length=3, timestep="2day")) >= 1

        # Error cases in get_bars
        with pytest.raises(ValueError, match="higher-timeframe"):
            d_day.get_bars(d_day.df.index[5], length=2, timestep="minute")
        with pytest.raises(ValueError, match="higher-timeframe"):
            d_hr.get_bars(d_hr.df.index[5], length=2, timestep="minute")
        with pytest.raises(ValueError, match="daily data source"):
            d_day.get_bars(d_day.df.index[5], length=2, timestep="hour")
        with pytest.raises(ValueError, match="Only minute, hour, and day"):
            d.get_bars(idx_d1[10], length=2, timestep="1week")

        # Direct edge cases on _resample_minute_window returning None
        agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        assert d._resample_minute_window(None, 0, 5, 5, agg) is None
        assert d._resample_minute_window(d.df.iloc[:5], -1, 5, 5, agg) is None
        assert d._resample_minute_window(d.df.iloc[:5], 5, 5, 5, agg) is None
        # Non-unique index
        d._index_is_unique = False
        assert d._resample_minute_window(d.df.iloc[:5], 0, 5, 5, agg) is None
        d._index_is_unique = True
        # Non-float column
        assert d._resample_minute_window(d.df.iloc[:5], 0, 5, 5, {"missing": "first"}) is None
        # Non-monotonic index
        d_unsorted = Data(Asset("AAPL"), _make_minute_df(periods=10), timestep="minute")
        d_unsorted.repair_times_and_fill(d_unsorted.df.index)
        d_unsorted._bars_df = d_unsorted._bars_df.iloc[::-1]
        assert d_unsorted._resample_minute_window(d_unsorted._bars_df.iloc[:5], 0, 5, 5, agg) is None
        # Second call hits cached None
        assert d_unsorted._resample_minute_window(d_unsorted._bars_df.iloc[:5], 0, 5, 5, agg) is None

    def test_get_bars_between_dates_and_frame_helpers(self):
        df_min = _make_minute_df(periods=60, include_dividend=True, include_splits=True)
        d_min = Data(Asset("AAPL"), df_min, timestep="minute")
        d_min.repair_times_and_fill(d_min.df.index)

        # 1minute direct return
        b_1m = d_min.get_bars_between_dates(
            timestep="minute", start_date=d_min.df.index[5], end_date=d_min.df.index[15]
        )
        assert len(b_1m) == 10

        # 5minute and 1hour resample (with and without dividend/stock_splits)
        b_5m = d_min.get_bars_between_dates(
            timestep="5minute", start_date=d_min.df.index[0], end_date=d_min.df.index[30]
        )
        assert len(b_5m) == 6
        assert "dividend" in b_5m.columns and "stock_splits" in b_5m.columns

        d_plain = Data(Asset("AAPL"), _make_minute_df(periods=20), timestep="minute")
        d_plain.repair_times_and_fill(d_plain.df.index)
        b_5m_plain = d_plain.get_bars_between_dates(timestep="5minute")
        assert len(b_5m_plain) == 4 and "dividend" not in b_5m_plain.columns

        b_1h = d_min.get_bars_between_dates(
            timestep="1hour", start_date=d_min.df.index[0], end_date=d_min.df.index[-1]
        )
        assert len(b_1h) >= 1

        # Empty range
        b_empty = d_min.get_bars_between_dates(
            timestep="minute", start_date=d_min.df.index[-1] + pd.Timedelta(days=1)
        )
        assert b_empty.empty

        # Daily with _day_label_timezone (UTC midnight) -> converts to label timezone before resample
        d_day_utc = Data(
            Asset("SPY"),
            _make_daily_df(periods=10, tz=UTC, include_dividend=True, include_splits=True),
            timestep="day",
        )
        d_day_utc.repair_times_and_fill(d_day_utc.df.index)
        b_day = d_day_utc.get_bars_between_dates(
            timestep="day",
            start_date=datetime.datetime(2025, 1, 3, tzinfo=NY),
            end_date=datetime.datetime(2025, 1, 8, tzinfo=NY),
        )
        assert len(b_day) == 5

        # Unnamed index in _get_frame_between_dates gets renamed to "datetime"
        d_min.df.index.name = None
        f_renamed = d_min._get_frame_between_dates(start_date=d_min.df.index[0], end_date=d_min.df.index[5])
        assert f_renamed.index.name == "datetime"

        # _get_bars_row_bounds with _data_len=None, negative length, and _intraday_state_at with _index_values_ns=None
        d_min._data_len = None
        d_min._index_values_ns = None
        sr, er, ts = d_min._get_bars_row_bounds(d_min.df.index[5], length=0)
        assert er - sr == 1
        assert ts == 0
        sr2, er2, _ = d_min._get_bars_row_bounds(d_min.df.index[5], length=-3)
        assert er2 - sr2 == 1

        # Error cases in get_bars_between_dates
        d_hr = Data(Asset("AAPL"), _make_hourly_df(periods=10), timestep="hour")
        with pytest.raises(ValueError, match="higher-timeframe"):
            d_day_utc.get_bars_between_dates(timestep="minute")
        with pytest.raises(ValueError, match="higher-timeframe"):
            d_hr.get_bars_between_dates(timestep="minute")
        with pytest.raises(ValueError, match="daily data source"):
            d_day_utc.get_bars_between_dates(timestep="hour")
        with pytest.raises(ValueError, match="Only minute, hour, and day"):
            d_min.get_bars_between_dates(timestep="1week")
