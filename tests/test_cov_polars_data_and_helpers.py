"""Offline deterministic unit tests for Polars utilities, PolarsMixin, and
Polars-optimized Yahoo & Polygon helpers.

Covers:
- lumibot/tools/polars_utils.py
- lumibot/data_sources/polars_mixin.py
- lumibot/tools/yahoo_helper_polars_optimized.py
- lumibot/tools/polygon_helper_polars_optimized.py
"""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import polars as pl
import pytest
import pytz

from lumibot.data_sources import polars_mixin as polars_mixin_mod
from lumibot.data_sources.polars_mixin import PolarsMixin
from lumibot.entities import Asset, Bars
from lumibot.tools import polygon_helper_polars_optimized as poly_opt
from lumibot.tools.polars_utils import PolarsResampleError, resample_polars_ohlc
from lumibot.tools.yahoo_helper_polars_optimized import (
    YahooHelperPolarsOptimized,
    get_symbol_data,
)


# =============================================================================
# Shared test helpers / fixtures
# =============================================================================


class _DummyPolarsHost(PolarsMixin):
    """Minimal host mixing in PolarsMixin with configurable timestep helpers."""

    def __init__(self, tzinfo=None, with_start_helper=True, start_helper_raises=False):
        self._init_polars_storage()
        self.tzinfo = tzinfo
        self._start_helper_raises = start_helper_raises
        if not with_start_helper:
            # Shadow/hide method on instance via custom subclass below
            pass

    def convert_timestep_str_to_timedelta(self, timestep: str):
        if timestep in ("day", "1d", "1day"):
            return timedelta(days=1), "day"
        if timestep in ("hour", "1h"):
            return timedelta(hours=1), "hour"
        return timedelta(minutes=1), "minute"

    def get_start_datetime_and_ts_unit(self, length, timestep, start_dt=None):
        if self._start_helper_raises:
            raise RuntimeError("simulated start helper failure")
        delta, unit = self.convert_timestep_str_to_timedelta(timestep)
        if unit == "day":
            return start_dt - timedelta(days=length), unit
        return start_dt - delta * length, unit


class _DummyPolarsHostNoStartHelper(PolarsMixin):
    """Host without get_start_datetime_and_ts_unit to test fallback branch."""

    def __init__(self, tzinfo=None):
        self._init_polars_storage()
        self.tzinfo = tzinfo

    def convert_timestep_str_to_timedelta(self, timestep: str):
        if timestep in ("day", "1d", "1day"):
            return timedelta(days=1), "day"
        return timedelta(minutes=1), "minute"


def _make_ohlcv_df(
    start: datetime = datetime(2024, 1, 2, 14, 30),
    rows: int = 6,
    step: timedelta = timedelta(minutes=1),
    tz: str | None = None,
    include_volume: bool = True,
    include_quotes: bool = False,
    include_derived: bool = False,
    include_missing: bool = False,
    dt_col_name: str = "datetime",
) -> pl.DataFrame:
    dts = [start + step * i for i in range(rows)]
    data = {
        dt_col_name: dts,
        "open": [100.0 + i for i in range(rows)],
        "high": [101.0 + i for i in range(rows)],
        "low": [99.0 + i for i in range(rows)],
        "close": [100.5 + i for i in range(rows)],
    }
    if include_volume:
        data["volume"] = [1000.0 + i * 10 for i in range(rows)]
    if include_quotes:
        data["bid"] = [100.4 + i for i in range(rows)]
        data["ask"] = [100.6 + i for i in range(rows)]
    if include_derived:
        data["return"] = [None if i == 0 else 0.01 for i in range(rows)]
        data["price_change"] = [float("nan") if i == 0 else 0.01 for i in range(rows)]
        data["dividend_yield"] = [None if i == 0 else 0.002 for i in range(rows)]
    if include_missing:
        data["missing"] = [i == 1 for i in range(rows)]
    df = pl.DataFrame(data)
    if tz is not None:
        df = df.with_columns(pl.col(dt_col_name).dt.replace_time_zone(tz))
    return df


@pytest.fixture
def isolated_yahoo_cache(tmp_path, monkeypatch):
    cache_dir = tmp_path / "yahoo_polars_cache"
    monkeypatch.setattr(YahooHelperPolarsOptimized, "CACHE_DIR", cache_dir)
    return cache_dir


@pytest.fixture
def isolated_polygon_env(tmp_path, monkeypatch):
    monkeypatch.setattr(poly_opt, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    poly_opt.schedule_cache.clear()
    poly_opt.buffered_schedules.clear()
    yield tmp_path
    poly_opt.schedule_cache.clear()
    poly_opt.buffered_schedules.clear()


class _FakeCalendar:
    """Deterministic offline market calendar substitute."""

    def __init__(self, name: str = "FAKE_NYSE", skip_weekends: bool = True):
        self.name = name
        self.skip_weekends = skip_weekends
        self.calls: list[tuple[date, date]] = []

    def schedule(self, start_date, end_date):
        self.calls.append((start_date, end_date))
        days = pd.date_range(start=start_date, end=end_date, freq="D")
        if self.skip_weekends:
            days = days[days.dayofweek < 5]
        return pd.DataFrame(
            {"market_open": days, "market_close": days},
            index=days,
        )


# =============================================================================
# 1. lumibot/tools/polars_utils.py
# =============================================================================


class TestPolarsUtils:
    def test_empty_dataframe_returns_immediately(self):
        empty = pl.DataFrame({"datetime": pl.Series([], dtype=pl.Datetime), "close": pl.Series([], dtype=pl.Float64)})
        out = resample_polars_ohlc(empty, multiplier=5, base_unit="minute")
        assert out.is_empty()

    @pytest.mark.parametrize("bad_mult", [0, -1, -5])
    def test_non_positive_multiplier_raises(self, bad_mult):
        df = _make_ohlcv_df(rows=3)
        with pytest.raises(PolarsResampleError, match="positive"):
            resample_polars_ohlc(df, multiplier=bad_mult, base_unit="minute")

    def test_unsupported_base_unit_raises(self):
        df = _make_ohlcv_df(rows=3)
        with pytest.raises(PolarsResampleError, match="Unsupported base unit"):
            resample_polars_ohlc(df, multiplier=1, base_unit="week")

    def test_missing_datetime_column_raises(self):
        df = pl.DataFrame({"open": [1.0, 2.0], "close": [1.5, 2.5]})
        with pytest.raises(PolarsResampleError, match="lacks a datetime-like column"):
            resample_polars_ohlc(df, multiplier=1, base_unit="minute")

    @pytest.mark.parametrize("dt_col", ["datetime", "timestamp", "date", "time"])
    def test_alternative_datetime_columns_and_second_unit(self, dt_col):
        start = datetime(2024, 1, 2, 9, 30, 0)
        df = pl.DataFrame(
            {
                dt_col: [start + timedelta(seconds=i * 10) for i in range(6)],
                "open": [10.0 + i for i in range(6)],
                "high": [12.0 + i for i in range(6)],
                "low": [9.0 + i for i in range(6)],
                "close": [11.0 + i for i in range(6)],
                "volume": [100] * 6,
                "dividend": [0.0, 0.25, 0.0, 0.0, 0.5, 0.0],
                "custom_flag": [1, 2, 3, 4, 5, 6],
            }
        )
        out = resample_polars_ohlc(df, multiplier=30, base_unit="second", label_offset="0s")
        assert out.height == 2
        row0 = out.row(0, named=True)
        assert row0["open"] == 10.0
        assert row0["high"] == 14.0
        assert row0["low"] == 9.0
        assert row0["close"] == 13.0
        assert row0["volume"] == 300
        assert row0["dividend"] == pytest.approx(0.25)
        assert row0["custom_flag"] == 3

    def test_resample_without_ohlc_or_volume_or_dividend_and_no_extra_cols(self):
        # Frame with ONLY datetime + metric (no open/high/low/close/volume/dividend)
        start = datetime(2024, 1, 2, 9, 30)
        df = pl.DataFrame(
            {
                "datetime": [start + timedelta(minutes=i) for i in range(6)],
                "mid": [50.0 + i for i in range(6)],
            }
        )
        out = resample_polars_ohlc(df, multiplier=3, base_unit="minute", length=1)
        assert out.height == 1
        assert out["mid"][0] == 55.0

    def test_resample_only_ohlc_filters_null_buckets_and_length_bounds(self):
        start = datetime(2024, 1, 2, 9, 30)
        # Bucket 1 has valid OHLC, bucket 2 has null open so it gets filtered out
        df = pl.DataFrame(
            {
                "datetime": [start, start + timedelta(minutes=1), start + timedelta(minutes=5)],
                "open": [100.0, 101.0, None],
                "high": [102.0, 103.0, 105.0],
                "low": [99.0, 100.0, 101.0],
                "close": [101.0, 102.0, 104.0],
            }
        )
        out = resample_polars_ohlc(df, multiplier=5, base_unit="minute", length=10)
        assert out.height == 1
        assert out["open"][0] == 100.0
        assert out["close"][0] == 102.0

        # length=0 should not truncate
        out_zero = resample_polars_ohlc(df, multiplier=5, base_unit="minute", length=0)
        assert out_zero.height == 1

    def test_resample_day_with_label_offset(self):
        start = datetime(2024, 1, 1, 0, 0)
        df = pl.DataFrame(
            {
                "datetime": [start + timedelta(hours=6 * i) for i in range(8)],
                "close": [10.0 + i for i in range(8)],
            }
        )
        out = resample_polars_ohlc(df, multiplier=1, base_unit="day", label_offset="0h")
        assert out.height == 2
        assert out["close"].to_list() == [13.0, 17.0]


# =============================================================================
# 2. lumibot/data_sources/polars_mixin.py
# =============================================================================


class TestPolarsMixin:
    def test_store_and_get_data_lazy_variants(self):
        host = _DummyPolarsHost()
        spy = Asset("SPY")

        assert host._store_data_polars(spy, None) is None
        empty_df = pl.DataFrame({"datetime": pl.Series([], dtype=pl.Datetime)})
        assert host._store_data_polars(spy, empty_df) is None
        assert host._get_data_lazy(spy) is None

        # Columns requiring rename + Date column needing cast to Datetime("us")
        raw_df = pl.DataFrame(
            {
                "Date": [date(2024, 1, 2), date(2024, 1, 3)],
                "Open": [100.0, 101.0],
                "High": [102.0, 103.0],
                "Low": [99.0, 100.0],
                "Close": [101.0, 102.0],
                "Volume": [1000, 1200],
                "Dividends": [0.0, 0.5],
                "Stock Splits": [0.0, 0.0],
                "Adj Close": [101.0, 102.0],
            }
        )
        lazy = host._store_data_polars(spy, raw_df, rename_columns=True)
        assert isinstance(lazy, pl.LazyFrame)
        collected = lazy.collect()
        assert {"datetime", "open", "high", "low", "close", "volume", "dividend", "stock_splits", "adj_close"} <= set(
            collected.columns
        )
        assert collected["datetime"].dtype == pl.Datetime("us")
        assert host._get_data_lazy(spy) is lazy
        assert "close" in host._column_indices[spy]

        # Already-standardized columns (existing_renames empty) + Datetime already typed
        std_df = _make_ohlcv_df(rows=2)
        lazy2 = host._store_data_polars(Asset("AAPL"), std_df, rename_columns=True)
        assert lazy2.collect().height == 2

        # rename_columns=False and no datetime column
        no_dt = pl.DataFrame({"o": [1.0], "c": [2.0]})
        lazy3 = host._store_data_polars(Asset("MSFT"), no_dt, rename_columns=False)
        assert lazy3.collect().columns == ["o", "c"]

        # Tuple key lookup
        pair = (Asset("BTC", Asset.AssetType.CRYPTO), Asset("USD", Asset.AssetType.FOREX))
        host._store_data_polars(pair, std_df)
        assert host._get_data_lazy(pair) is not None

    def test_parse_source_symbol_bars_polars_standard_and_debug(self, monkeypatch):
        tz_ny = pytz.timezone("America/New_York")
        host = _DummyPolarsHost(tzinfo=tz_ny)
        spy = Asset("SPY")

        # Empty DataFrame
        empty_df = pl.DataFrame(
            {
                "datetime": pl.Series([], dtype=pl.Datetime("us")),
                "open": pl.Series([], dtype=pl.Float64),
                "high": pl.Series([], dtype=pl.Float64),
                "low": pl.Series([], dtype=pl.Float64),
                "close": pl.Series([], dtype=pl.Float64),
                "volume": pl.Series([], dtype=pl.Float64),
            }
        )
        bars_empty = host._parse_source_symbol_bars_polars(empty_df, spy, "TEST")
        assert isinstance(bars_empty, Bars)

        # Response is None hits empty input path (Bars.__init__ raises AttributeError on None)
        with pytest.raises(AttributeError):
            host._parse_source_symbol_bars_polars(None, spy, "TEST")

        # Full DataFrame with extra metadata columns, naive datetime -> replace_time_zone
        df = _make_ohlcv_df(rows=5).with_columns(
            pl.lit(1).alias("rtype"),
            pl.lit(42).alias("publisher_id"),
            pl.lit(False).alias("missing"),
        )
        bars = host._parse_source_symbol_bars_polars(df, spy, "TEST", length=3, return_polars=True)
        assert isinstance(bars, Bars)
        assert bars._df.height == 3
        assert "rtype" not in bars._df.columns
        assert "publisher_id" not in bars._df.columns
        assert bars._df.schema["datetime"].time_zone == "America/New_York"

        # UTC-aware datetime -> convert_time_zone to America/New_York
        df_utc = _make_ohlcv_df(rows=3, tz="UTC")
        bars_utc = host._parse_source_symbol_bars_polars(df_utc, spy, "TEST", return_polars=False)
        assert isinstance(bars_utc, Bars)
        assert len(bars_utc.df) == 3

        # Already in target_tz -> no conversion needed
        df_ny = _make_ohlcv_df(rows=3, tz="America/New_York")
        bars_ny = host._parse_source_symbol_bars_polars(df_ny, spy, "TEST", return_polars=True)
        assert bars_ny._df.schema["datetime"].time_zone == "America/New_York"

        # tzinfo using ZoneInfo (.key attribute) and tzinfo without .zone/.key (datetime.timezone.utc)
        host_zi = _DummyPolarsHost(tzinfo=ZoneInfo("America/New_York"))
        bars_zi = host_zi._parse_source_symbol_bars_polars(_make_ohlcv_df(rows=2), spy, "TEST", return_polars=True)
        assert bars_zi._df.schema["datetime"].time_zone == "America/New_York"

        host_utc_tz = _DummyPolarsHost(tzinfo=timezone.utc)
        bars_no_zone = host_utc_tz._parse_source_symbol_bars_polars(_make_ohlcv_df(rows=2), spy, "TEST", return_polars=True)
        assert bars_no_zone._df.height == 2

        # No tzinfo on host and no datetime column in response
        host_none = _DummyPolarsHost(tzinfo=None)
        df_no_dt = pl.DataFrame({"open": [1.0, 2.0], "close": [1.5, 2.5]})
        bars_no_dt = host_none._parse_source_symbol_bars_polars(df_no_dt, spy, "TEST", return_polars=True)
        assert bars_no_dt._df.height == 2

        # Non-matching columns only (keep_cols is empty) - Bars needs close, so test via Bars patch
        weird_df = pl.DataFrame({"foo": [1, 2]})
        monkeypatch.setattr(polars_mixin_mod, "Bars", lambda *a, **kw: SimpleNamespace(_df=a[0], _return_polars=kw.get("return_polars")))
        res_weird = host_none._parse_source_symbol_bars_polars(weird_df, spy, "TEST", return_polars=True)
        assert res_weird._df.columns == ["foo"]

        # Response with non-Datetime "datetime" column (no .time_zone attr) + target_tz
        # (use non-converting target_tz check where current_tz is None -> replace_time_zone skipped if target_tz is None)
        host_bad_dt = _DummyPolarsHost(tzinfo=tz_ny)
        df_date_col = pl.DataFrame({"datetime": [date(2024, 1, 2)], "close": [10.0]})
        with pytest.raises(Exception):
            host_bad_dt._parse_source_symbol_bars_polars(df_date_col, spy, "TEST", return_polars=True)

        # Exercise _THETA_PARITY_DEBUG = True paths (entry, empty, truncation, sample_data, after_bars)
        monkeypatch.setattr(polars_mixin_mod, "_THETA_PARITY_DEBUG", True)
        host_dbg = _DummyPolarsHost(tzinfo=tz_ny)
        host_dbg._parse_source_symbol_bars_polars(empty_df, spy, "DBG", return_polars=True)
        host_dbg._parse_source_symbol_bars_polars(None, spy, "DBG", return_polars=True)
        host_dbg._parse_source_symbol_bars_polars(df, spy, "DBG", length=2, return_polars=True)

        # Trigger sample_data exception path in debug logging
        class _BadSliceFrame(pl.DataFrame):
            pass

        orig_bars = polars_mixin_mod.Bars
        # Mock response whose __getitem__ fails on 'open' during debug logging
        bad_resp = MagicMock()
        bad_resp.is_empty.return_value = False
        bad_resp.height = 2
        bad_resp.columns = ["open", "close"]
        bad_resp.select.return_value = bad_resp
        bad_resp.__getitem__.side_effect = RuntimeError("slice boom")
        host_dbg._parse_source_symbol_bars_polars(bad_resp, spy, "DBG", return_polars=True)
        assert orig_bars is not None

    def test_cache_last_price_and_clear_cache(self):
        host = _DummyPolarsHost()
        spy = Asset("SPY")
        aapl = Asset("AAPL")

        dt1 = datetime(2024, 1, 2, 10, 0)
        dt2 = datetime(2024, 1, 2, 10, 1)
        dt_next_day = datetime(2024, 1, 3, 10, 0)

        # Minute cache miss -> set -> hit -> invalidated on new datetime
        assert host._get_cached_last_price_polars(spy, dt1, timestep="minute") is None
        host._cache_last_price_polars(spy, 450.25, dt1, timestep="minute")
        assert host._get_cached_last_price_polars(spy, dt1, timestep="minute") == 450.25
        assert host._get_cached_last_price_polars(spy, dt2, timestep="minute") is None
        assert host._cache_datetime == dt2

        # Day cache miss -> set -> hit -> invalidated on new date
        host._cache_last_price_polars(spy, 451.0, dt1, timestep="day")
        assert host._get_cached_last_price_polars(spy, dt1, timestep="day") == 451.0
        assert host._get_cached_last_price_polars(spy, dt_next_day, timestep="day") is None
        assert host._cache_date == dt_next_day.date()

        # Pass plain date object (no .date attribute)
        d = date(2024, 1, 4)
        host._cache_last_price_polars(aapl, 180.0, d, timestep="day")
        assert host._get_cached_last_price_polars(aapl, d, timestep="day") == 180.0

        # _clear_cache_polars(asset) when asset is not in caches (False branches)
        host._clear_cache_polars(Asset("UNKNOWN"))

        # _clear_cache_polars(asset) when direct asset key exists in both caches
        pair_key = (spy, Asset("USD", Asset.AssetType.FOREX))
        host._last_price_cache[pair_key] = 100.0
        host._filtered_data_cache[pair_key] = _make_ohlcv_df(rows=1)
        host._filtered_data_cache[(pair_key, date(2024, 1, 2), "day")] = _make_ohlcv_df(rows=1)
        host._clear_cache_polars(pair_key)
        assert pair_key not in host._last_price_cache
        assert (pair_key, date(2024, 1, 2), "day") not in host._filtered_data_cache

        # _clear_cache_polars(None) clears everything
        host._last_price_cache[("x",)] = 1.0
        host._filtered_data_cache[("x",)] = _make_ohlcv_df(rows=1)
        host._clear_cache_polars(None)
        assert host._last_price_cache == {}
        assert host._filtered_data_cache == {}
        assert host._cache_datetime is None
        assert host._cache_date is None

    def test_convert_datetime_for_filtering_all_types(self):
        host = _DummyPolarsHost()

        # Timezone-aware ET datetime -> naive UTC (+5 hours in EST)
        et = pytz.timezone("America/New_York").localize(datetime(2024, 1, 2, 18, 0, 0))
        naive_utc = host._convert_datetime_for_filtering(et)
        assert naive_utc.tzinfo is None
        assert naive_utc == datetime(2024, 1, 2, 23, 0, 0)

        # Custom pandas-like Timestamp stub with tzinfo=None and tz_localize/tz_convert
        class _FakeTs:
            tzinfo = None

            def tz_convert(self, tz):
                return self

            def tz_localize(self, tz):
                return datetime(2024, 1, 2, 12, 0, 0)

        assert host._convert_datetime_for_filtering(_FakeTs()) == datetime(2024, 1, 2, 12, 0, 0)

        # Naive Python datetime (has replace)
        naive_dt = datetime(2024, 1, 2, 10, 0, 0)
        assert host._convert_datetime_for_filtering(naive_dt) == naive_dt

        # Non-datetime passthrough (int has no tzinfo/tz_localize/replace)
        assert host._convert_datetime_for_filtering(12345) == 12345

    def test_enforce_storage_limit_polars(self):
        host = _DummyPolarsHost()
        # No limit -> immediate return
        host._enforce_storage_limit_polars(None)
        host._enforce_storage_limit_polars(0)

        a1 = Asset("SPY")
        a2 = Asset("AAPL")
        a3 = Asset("BAD")
        # a1 has 10 cols -> 10000*80 = 800,000 bytes; a2 has 2 cols -> 160,000 bytes
        df1 = pl.DataFrame({f"c{i}": [1.0] for i in range(10)})
        df2 = pl.DataFrame({"c0": [1.0], "c1": [2.0]})
        host._store_data_polars(a1, df1, rename_columns=False)
        host._store_data_polars(a2, df2, rename_columns=False)

        # Add a broken LazyFrame whose collect_schema raises -> except: continue
        broken = MagicMock()
        broken.collect_schema.side_effect = RuntimeError("schema fail")
        host._data_store[a3] = broken

        # Under limit -> keeps all
        host._enforce_storage_limit_polars(max_memory=10_000_000)
        assert a1 in host._data_store
        assert a2 in host._data_store

        # Add direct + tuple keys in _last_price_cache for a1 (use tuple asset so k[0] works)
        pair = (Asset("QQQ"), Asset("USD", Asset.AssetType.FOREX))
        pair_df = pl.DataFrame({f"c{i}": [1.0] for i in range(12)})
        host._store_data_polars(pair, pair_df, rename_columns=False)
        # Note logger.debug uses asset.symbol, so keep a1 as largest and pair smaller OR give pair .symbol
        del host._data_store[pair]
        del host._column_indices[pair]

        # Test eviction stops once <= 0.8 * max_memory (total = 960,000; limit = 500,000 -> evicts a1=800k -> 160k <= 400k -> breaks!)
        host._enforce_storage_limit_polars(max_memory=500_000)
        assert a1 not in host._data_store
        assert a1 not in host._column_indices
        assert a2 in host._data_store

        # Evict asset stored directly in _data_store without _column_indices entry
        raw_asset = Asset("DIA")
        host._data_store[raw_asset] = df1.lazy()
        host._enforce_storage_limit_polars(max_memory=100_000)
        assert raw_asset not in host._data_store

        # Also test eviction when asset IS in _last_price_cache (using custom Asset subclass supporting index)
        class _IndexableAsset(Asset):
            def __getitem__(self, idx):
                return self

        idx_asset = _IndexableAsset("IWM")
        host._store_data_polars(idx_asset, df1, rename_columns=False)
        host._last_price_cache[idx_asset] = 99.0
        host._last_price_cache[(idx_asset, "minute", None, None, datetime(2024, 1, 2))] = 100.0
        host._enforce_storage_limit_polars(max_memory=200_000)
        assert idx_asset not in host._data_store
        assert (idx_asset, "minute", None, None, datetime(2024, 1, 2)) not in host._last_price_cache

    def test_filter_data_polars_comprehensive_branches(self, monkeypatch):
        host = _DummyPolarsHost()
        spy = Asset("SPY")

        # 1) Missing datetime column -> returns None
        no_dt = pl.DataFrame({"open": [1.0], "close": [2.0]}).lazy()
        assert host._filter_data_polars(spy, no_dt, datetime(2024, 1, 2), 5) is None

        # 2) Timezone-aware minute data with OHLCV + bid/ask + missing/NaN/zero-volume + derived + existing missing col
        start_utc = datetime(2024, 1, 2, 14, 30)
        df_minute = pl.DataFrame(
            {
                "datetime": [start_utc + timedelta(minutes=i) for i in range(5)],
                "open": [100.0, None, float("nan"), 103.0, 104.0],
                "high": [101.0, None, 102.5, 104.0, 105.0],
                "low": [99.0, None, 101.5, 102.0, 103.0],
                "close": [100.5, None, 102.0, 103.5, 104.5],
                "volume": [1000.0, None, 500.0, 0.0, 800.0],
                "bid": [100.4, 101.0, 101.9, 103.4, 104.4],
                "ask": [100.6, 101.4, 102.1, 103.6, 104.6],
                "return": [None, 0.01, float("nan"), 0.02, 0.01],
                "price_change": [None, 0.01, 0.01, float("nan"), 0.01],
                "dividend_yield": [None, 0.0, 0.0, float("nan"), 0.0],
                "missing": [False, False, True, False, False],
            }
        ).with_columns(pl.col("datetime").dt.replace_time_zone("UTC"))

        end_et = pytz.timezone("America/New_York").localize(datetime(2024, 1, 2, 9, 34))  # 14:34 UTC
        res = host._filter_data_polars(spy, df_minute.lazy(), end_et, length=4, timestep="minute", use_strict_less_than=False)
        assert res is not None
        assert res.height == 4
        # Row 1 (all OHLCV null) should be flagged missing=True and filled with midpoint (101.2)
        assert res["missing"].to_list()[0] is True  # tail(4) starts at index 1!
        assert res["close"].to_list()[0] == pytest.approx(101.2)
        # Row with zero volume + valid bid/ask (index 3 -> tail pos 2) uses midpoint 103.5
        assert res["open"].to_list()[2] == pytest.approx(103.5)
        assert all(v is not None and not np.isnan(v) for v in res["return"].to_list())
        assert "_lumibot_missing_price" not in res.columns

        # 3) Strict less than (<) with length > 0 excludes exact end_filter timestamp
        res_strict = host._filter_data_polars(spy, df_minute.lazy(), end_et, length=5, timestep="minute", use_strict_less_than=True)
        assert res_strict.height == 4

        # 4) length=0 (no start_filter_with_tz) with both use_strict_less_than=True and False
        res_strict_no_len = host._filter_data_polars(spy, df_minute.lazy(), end_et, length=0, timestep="minute", use_strict_less_than=True)
        assert res_strict_no_len.height == 4
        res_le_no_len = host._filter_data_polars(spy, df_minute.lazy(), end_et, length=0, timestep="minute", use_strict_less_than=False)
        assert res_le_no_len.height == 5

        # 5) Without quote columns (bid/ask absent) -> uses close_fallback
        df_no_quotes = _make_ohlcv_df(rows=4).with_columns(
            pl.when(pl.int_range(0, 4) == 2).then(None).otherwise(pl.col("open")).alias("open"),
            pl.when(pl.int_range(0, 4) == 2).then(None).otherwise(pl.col("high")).alias("high"),
            pl.when(pl.int_range(0, 4) == 2).then(None).otherwise(pl.col("low")).alias("low"),
            pl.when(pl.int_range(0, 4) == 2).then(None).otherwise(pl.col("close")).alias("close"),
            pl.when(pl.int_range(0, 4) == 2).then(None).otherwise(pl.col("volume")).alias("volume"),
        )
        res_nq = host._filter_data_polars(spy, df_no_quotes.lazy(), datetime(2024, 1, 2, 14, 33), length=4, timestep="minute")
        assert res_nq["close"][2] == pytest.approx(res_nq["close"][1])
        assert res_nq["volume"][2] == 0.0

        # 6) OHLC WITHOUT volume column (elif has_price_columns)
        df_no_vol = _make_ohlcv_df(rows=4, include_volume=False).with_columns(
            pl.when(pl.int_range(0, 4) == 1).then(None).otherwise(pl.col("open")).alias("open"),
            pl.when(pl.int_range(0, 4) == 1).then(None).otherwise(pl.col("high")).alias("high"),
            pl.when(pl.int_range(0, 4) == 1).then(None).otherwise(pl.col("low")).alias("low"),
            pl.when(pl.int_range(0, 4) == 1).then(None).otherwise(pl.col("close")).alias("close"),
        )
        res_nv = host._filter_data_polars(spy, df_no_vol.lazy(), datetime(2024, 1, 2, 14, 33), length=4, timestep="minute")
        assert res_nv["close"][1] == pytest.approx(res_nv["close"][0])

        # 7) Frame WITHOUT full OHLC columns (has_price_columns=False) & no forward-fill cols
        df_minimal = pl.DataFrame(
            {
                "timestamp": [datetime(2024, 1, 2, 14, 30) + timedelta(minutes=i) for i in range(3)],
                "custom": [10.0, 20.0, 30.0],
            }
        )
        res_min = host._filter_data_polars(spy, df_minimal.lazy(), datetime(2024, 1, 2, 14, 32), length=2, timestep="minute")
        assert res_min.height == 2
        assert res_min["missing"].to_list() == [False, False]

    def test_filter_data_polars_day_cache_fallbacks_and_debug(self, monkeypatch):
        spy = Asset("SPY")

        # Day data with host WITHOUT get_start_datetime_and_ts_unit (tests both day & minute fallback)
        host_no_helper = _DummyPolarsHostNoStartHelper()
        day_df = _make_ohlcv_df(start=datetime(2024, 1, 2), rows=6, step=timedelta(days=1))
        end_dt = datetime(2024, 1, 7)

        res1 = host_no_helper._filter_data_polars(spy, day_df.lazy(), end_dt, length=3, timestep="day")
        assert res1.height == 3
        # Cache hit on day timestep with len(cached) >= length
        res_cached = host_no_helper._filter_data_polars(spy, day_df.lazy(), end_dt, length=2, timestep="day")
        assert res_cached.height == 2
        # Cache miss when requested length > cached height
        res_longer = host_no_helper._filter_data_polars(spy, day_df.lazy(), end_dt, length=5, timestep="day")
        assert res_longer.height == 5

        # Minute timestep on host without start helper
        min_df = _make_ohlcv_df(rows=4)
        res_min = host_no_helper._filter_data_polars(spy, min_df.lazy(), datetime(2024, 1, 2, 14, 33), length=2, timestep="minute")
        assert res_min.height == 2

        # Host whose get_start_datetime_and_ts_unit raises -> falls back to convert_timestep_str_to_timedelta
        host_err = _DummyPolarsHost(start_helper_raises=True)
        assert host_err._filter_data_polars(spy, day_df.lazy(), end_dt, length=2, timestep="day").height == 2
        assert host_err._filter_data_polars(spy, min_df.lazy(), datetime(2024, 1, 2, 14, 33), length=2, timestep="minute").height == 2

        # Fallback when filter window returns empty with _THETA_PARITY_DEBUG=False first
        far_future = datetime(2025, 6, 1)
        res_fb_nodbg = host_err._filter_data_polars(spy, day_df.lazy(), far_future, length=2, timestep="day")
        assert res_fb_nodbg.height == 2

        empty_lazy = pl.DataFrame(
            {
                "datetime": pl.Series([], dtype=pl.Datetime("us")),
                "open": pl.Series([], dtype=pl.Float64),
                "high": pl.Series([], dtype=pl.Float64),
                "low": pl.Series([], dtype=pl.Float64),
                "close": pl.Series([], dtype=pl.Float64),
                "volume": pl.Series([], dtype=pl.Float64),
            }
        ).lazy()
        res_empty_nodbg = host_err._filter_data_polars(spy, empty_lazy, far_future, length=2, timestep="minute")
        assert res_empty_nodbg.is_empty()

        # Now repeat fallbacks with _THETA_PARITY_DEBUG=True
        monkeypatch.setattr(polars_mixin_mod, "_THETA_PARITY_DEBUG", True)
        res_fb = host_err._filter_data_polars(spy, day_df.lazy(), datetime(2025, 6, 2), length=2, timestep="day")
        assert res_fb.height == 2

        # (b) lazy_data is completely empty -> fallback also empty
        res_empty = host_err._filter_data_polars(spy, empty_lazy, far_future, length=2, timestep="minute")
        assert res_empty.is_empty()

        # Length truncation when result > length (e.g., cached extra or wide window)
        # Filter with length=2 on 6 rows where start_filter covers 2 days -> let's use minute data with duplicate window
        wide_df = _make_ohlcv_df(start=datetime(2024, 1, 2, 14, 30), rows=6, step=timedelta(seconds=20))
        res_trunc = host_err._filter_data_polars(spy, wide_df.lazy(), datetime(2024, 1, 2, 14, 32), length=2, timestep="minute")
        assert res_trunc.height == 2


# =============================================================================
# 3. lumibot/tools/yahoo_helper_polars_optimized.py
# =============================================================================


class TestYahooHelperPolarsOptimized:
    def test_cache_key_path_memory_and_disk_roundtrip(self, isolated_yahoo_cache, monkeypatch):
        helper = YahooHelperPolarsOptimized()
        assert isolated_yahoo_cache.exists()

        start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        end = datetime(2024, 1, 10, tzinfo=timezone.utc)
        key = helper._get_cache_key("SPY", "1d", start, end)
        assert key == "SPY_1d_2024-01-01_2024-01-10"
        assert helper._get_cache_path(key) == isolated_yahoo_cache / f"{key}.parquet"

        # Cache miss
        assert helper._load_from_cache(key) is None

        # Save to cache -> hits memory cache
        df = _make_ohlcv_df(rows=3)
        helper._save_to_cache(key, df)
        mem_lazy = helper._load_from_cache(key)
        assert mem_lazy is not None
        assert mem_lazy.collect().height == 3

        # New helper instance -> loads from disk cache into memory cache
        helper2 = YahooHelperPolarsOptimized()
        disk_lazy = helper2._load_from_cache(key)
        assert disk_lazy is not None
        assert disk_lazy.collect().height == 3
        assert key in helper2._memory_cache

        # Corrupted parquet / scan_parquet exception -> warns and returns None
        bad_key = "BAD_1d_2024-01-01_2024-01-02"
        helper2._get_cache_path(bad_key).write_bytes(b"not a parquet file")
        monkeypatch.setattr(
            "lumibot.tools.yahoo_helper_polars_optimized.pl.scan_parquet",
            MagicMock(side_effect=OSError("corrupted parquet")),
        )
        assert helper2._load_from_cache(bad_key) is None

        # _save_to_cache write failure is caught gracefully
        bad_df = MagicMock()
        bad_df.write_parquet.side_effect = OSError("disk full")
        helper2._save_to_cache("FAIL_KEY", bad_df)
        assert "FAIL_KEY" not in helper2._memory_cache

    def test_get_symbol_data_optimized_fetch_intervals_and_cache_hit(self, isolated_yahoo_cache, monkeypatch):
        assert get_symbol_data == YahooHelperPolarsOptimized.get_symbol_data_optimized

        # Build pandas history with Date index (plain date objects -> triggers cast to Datetime("us"))
        dates = [date(2024, 1, 3), date(2024, 1, 2)]  # intentionally unsorted
        hist_date = pd.DataFrame(
            {
                "Open": [101.0, 100.0],
                "High": [103.0, 102.0],
                "Low": [100.0, 99.0],
                "Close": [102.0, 101.0],
                "Volume": [2000, 1000],
                "Dividends": [0.0, 0.5],
                "Stock Splits": [0.0, 0.0],
                "Adj Close": [102.0, 101.0],
            },
            index=pd.Index(dates, name="Date"),
        )

        mock_ticker = MagicMock()
        mock_ticker.history.return_value = hist_date
        ticker_factory = MagicMock(return_value=mock_ticker)
        monkeypatch.setattr("lumibot.tools.yahoo_helper_polars_optimized.yf.Ticker", ticker_factory)

        start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        end = datetime(2024, 1, 10, tzinfo=timezone.utc)
        df = YahooHelperPolarsOptimized.get_symbol_data_optimized("SPY", interval="day", start=start, end=end)
        assert df is not None
        assert df.height == 2
        assert df["datetime"].dtype == pl.Datetime("us")
        # Sorted ascending by datetime
        assert df["open"].to_list() == [100.0, 101.0]
        mock_ticker.history.assert_called_once_with(
            start=start, end=end, interval="1d", auto_adjust=True, prepost=True, actions=True
        )

        # Second call with same args hits disk cache -> yf.Ticker NOT called again
        ticker_factory.reset_mock()
        df_cached = YahooHelperPolarsOptimized.get_symbol_data_optimized("SPY", interval="day", start=start, end=end)
        assert df_cached.equals(df)
        ticker_factory.assert_not_called()

        # Intraday Datetime index (already Datetime -> skips cast branch) + default start/end
        dt_index = pd.DatetimeIndex(
            [datetime(2024, 1, 2, 9, 30), datetime(2024, 1, 2, 9, 35)], name="Datetime"
        )
        hist_dt = pd.DataFrame(
            {"Open": [50.0, 51.0], "High": [52.0, 53.0], "Low": [49.0, 50.0], "Close": [51.0, 52.0], "Volume": [10, 20]},
            index=dt_index,
        )
        mock_ticker.history.return_value = hist_dt
        df_5m = YahooHelperPolarsOptimized.get_symbol_data_optimized("AAPL", interval="5minutes")
        assert df_5m is not None
        assert df_5m.height == 2
        assert isinstance(df_5m["datetime"].dtype, pl.Datetime)

    def test_get_symbol_data_optimized_empty_and_exception(self, isolated_yahoo_cache, monkeypatch):
        mock_ticker = MagicMock()
        mock_ticker.history.return_value = pd.DataFrame()
        monkeypatch.setattr("lumibot.tools.yahoo_helper_polars_optimized.yf.Ticker", lambda sym: mock_ticker)

        start = datetime(2024, 1, 1)
        end = datetime(2024, 1, 5)
        assert YahooHelperPolarsOptimized.get_symbol_data_optimized("EMPTY", interval="1d", start=start, end=end) is None

        # DataFrame without Date/Datetime index -> covers `if "datetime" in df.columns:` False branch
        mock_ticker.history.return_value = pd.DataFrame(
            {"Open": [1.0], "Close": [2.0]}, index=pd.Index([0], name="CustomIdx")
        )
        assert YahooHelperPolarsOptimized.get_symbol_data_optimized("NOIDX", interval="1d", start=start, end=end) is None

        # Exception during yfinance call -> returns None
        mock_ticker.history.side_effect = RuntimeError("network down")
        assert YahooHelperPolarsOptimized.get_symbol_data_optimized("ERR", interval="1h", start=start, end=end) is None

    def test_clear_cache_all_and_older_than_days_and_errors(self, isolated_yahoo_cache, monkeypatch):
        isolated_yahoo_cache.mkdir(parents=True, exist_ok=True)
        old_file = isolated_yahoo_cache / "OLD.parquet"
        new_file = isolated_yahoo_cache / "NEW.parquet"
        old_file.write_bytes(b"old")
        new_file.write_bytes(b"new")

        # Backdate old_file by 10 days
        old_ts = (datetime.now() - timedelta(days=10)).timestamp()
        os.utime(old_file, (old_ts, old_ts))

        YahooHelperPolarsOptimized.clear_cache(older_than_days=5)
        assert not old_file.exists()
        assert new_file.exists()

        # Error during older_than_days delete is caught
        def _boom_unlink(self, *a, **kw):
            raise PermissionError("locked")

        monkeypatch.setattr(Path, "unlink", _boom_unlink)
        old_file2 = isolated_yahoo_cache / "OLD2.parquet"
        old_file2.write_bytes(b"old2")
        os.utime(old_file2, (old_ts, old_ts))
        YahooHelperPolarsOptimized.clear_cache(older_than_days=5)
        assert old_file2.exists()

        # Error during clear_cache(None) is caught
        YahooHelperPolarsOptimized.clear_cache(older_than_days=None)
        assert new_file.exists()

        # Restore unlink and clear all
        monkeypatch.undo()
        monkeypatch.setattr(YahooHelperPolarsOptimized, "CACHE_DIR", isolated_yahoo_cache)
        YahooHelperPolarsOptimized.clear_cache(older_than_days=None)
        assert list(isolated_yahoo_cache.glob("*.parquet")) == []


# =============================================================================
# 4. lumibot/tools/polygon_helper_polars_optimized.py
# =============================================================================


class TestPolygonHelperPolarsOptimized:
    def test_get_cached_schedule_hits_both_cache_tiers(self, isolated_polygon_env):
        cal = _FakeCalendar("TEST_CAL")
        s1 = poly_opt.get_cached_schedule(cal, date(2024, 1, 2), date(2024, 1, 5), buffer_days=20)
        assert len(cal.calls) == 1
        assert len(s1) == 4

        # Exact cache hit in schedule_cache
        s2 = poly_opt.get_cached_schedule(cal, date(2024, 1, 2), date(2024, 1, 5), buffer_days=20)
        assert len(cal.calls) == 1
        assert s2.equals(s1)

        # Sub-range covered by buffered_schedules -> still no extra cal.schedule call
        s3 = poly_opt.get_cached_schedule(cal, date(2024, 1, 3), date(2024, 1, 10), buffer_days=20)
        assert len(cal.calls) == 1
        assert s3.index.min() >= pd.Timestamp(date(2024, 1, 3))
        assert s3.index.max() <= pd.Timestamp(date(2024, 1, 10))

        # Out-of-range request -> triggers fresh cal.schedule call
        s4 = poly_opt.get_cached_schedule(cal, date(2024, 3, 1), date(2024, 3, 5), buffer_days=10)
        assert len(cal.calls) == 2
        assert len(s4) >= 1

    def test_build_cache_filename_polars(self, isolated_polygon_env):
        stock = Asset("SPY", Asset.AssetType.STOCK)
        p_stock = poly_opt.build_cache_filename_polars(stock, "minute")
        assert p_stock == isolated_polygon_env / "polygon_polars" / "stock_SPY_minute.parquet"

        eur = Asset("EUR", Asset.AssetType.FOREX)
        usd = Asset("USD", Asset.AssetType.FOREX)
        p_fx = poly_opt.build_cache_filename_polars(eur, "day", quote_asset=usd)
        assert p_fx.name == "forex_EUR_USD_day.parquet"

        opt = Asset("SPY", Asset.AssetType.OPTION, expiration=date(2024, 6, 21), strike=500.0, right="CALL")
        p_opt = poly_opt.build_cache_filename_polars(opt, "minute")
        assert p_opt.name == "option_SPY_240621_500.0_CALL_minute.parquet"

        opt_no_exp = Asset("SPY", Asset.AssetType.OPTION, strike=500.0, right="CALL")
        opt_no_exp.expiration = None
        with pytest.raises(ValueError, match="Expiration date is required"):
            poly_opt.build_cache_filename_polars(opt_no_exp, "minute")

    def test_get_trading_dates_all_asset_types(self, isolated_polygon_env, monkeypatch):
        fake_nyse = _FakeCalendar("NYSE")
        fake_fx = _FakeCalendar("CME_FX")
        monkeypatch.setattr(
            poly_opt.mcal,
            "get_calendar",
            lambda name: fake_nyse if name == "NYSE" else fake_fx,
        )

        start = datetime(2024, 1, 5)  # Friday
        end = datetime(2024, 1, 8)    # Monday

        crypto_days = poly_opt.get_trading_dates(Asset("BTC", Asset.AssetType.CRYPTO), start, end)
        assert crypto_days == [date(2024, 1, 5), date(2024, 1, 6), date(2024, 1, 7), date(2024, 1, 8)]

        for atype in (Asset.AssetType.STOCK, Asset.AssetType.INDEX, Asset.AssetType.OPTION):
            kwargs = {"expiration": date(2024, 2, 1), "strike": 100, "right": "CALL"} if atype == Asset.AssetType.OPTION else {}
            days = poly_opt.get_trading_dates(Asset("SPY", atype, **kwargs), start, end)
            assert days == [date(2024, 1, 5), date(2024, 1, 8)]

        fx_days = poly_opt.get_trading_dates(Asset("EUR", Asset.AssetType.FOREX), start, end)
        assert fx_days == [date(2024, 1, 5), date(2024, 1, 8)]

        with pytest.raises(ValueError, match="Unsupported asset type"):
            poly_opt.get_trading_dates(Asset("ES", Asset.AssetType.FUTURE), start, end)

    def test_get_polygon_symbol_all_asset_types(self):
        client = MagicMock()

        assert poly_opt.get_polygon_symbol(Asset("BTC", Asset.AssetType.CRYPTO), client) == "X:BTCUSD"
        assert (
            poly_opt.get_polygon_symbol(
                Asset("BTC", Asset.AssetType.CRYPTO), client, quote_asset=Asset("ETH", Asset.AssetType.CRYPTO)
            )
            == "X:BTCETH"
        )
        assert poly_opt.get_polygon_symbol(Asset("SPY", Asset.AssetType.STOCK), client) == "SPY"
        assert poly_opt.get_polygon_symbol(Asset("SPX", Asset.AssetType.INDEX), client) == "I:SPX"
        assert (
            poly_opt.get_polygon_symbol(
                Asset("EUR", Asset.AssetType.FOREX), client, quote_asset=Asset("USD", Asset.AssetType.FOREX)
            )
            == "C:EURUSD"
        )
        with pytest.raises(ValueError, match="quote_asset is required"):
            poly_opt.get_polygon_symbol(Asset("EUR", Asset.AssetType.FOREX), client, quote_asset=None)

        # Expired option found
        client.list_options_contracts.return_value = iter([SimpleNamespace(ticker="O:SPY200117C00300000")])
        past_opt = Asset("SPY", Asset.AssetType.OPTION, expiration=date(2020, 1, 17), strike=300.0, right="CALL")
        assert poly_opt.get_polygon_symbol(past_opt, client) == "O:SPY200117C00300000"
        assert client.list_options_contracts.call_args.kwargs["expired"] is True

        # Unexpired option found
        future_exp = date.today() + timedelta(days=30)
        client.list_options_contracts.return_value = iter([SimpleNamespace(ticker="O:SPY990117P00500000")])
        fut_opt = Asset("SPY", Asset.AssetType.OPTION, expiration=future_exp, strike=500.0, right="PUT")
        assert poly_opt.get_polygon_symbol(fut_opt, client) == "O:SPY990117P00500000"
        assert client.list_options_contracts.call_args.kwargs["expired"] is False

        # Option not found -> returns None
        client.list_options_contracts.return_value = iter([])
        assert poly_opt.get_polygon_symbol(fut_opt, client) is None

        # Unsupported asset type
        with pytest.raises(ValueError, match="Unsupported asset type"):
            poly_opt.get_polygon_symbol(Asset("ES", Asset.AssetType.FUTURE), client)

    def test_missing_dates_load_update_cache_and_update_polygon_data(self, isolated_polygon_env, monkeypatch):
        monkeypatch.setattr(poly_opt.mcal, "get_calendar", lambda name: _FakeCalendar(name))

        # Option trading dates capped at expiration
        opt = Asset("SPY", Asset.AssetType.OPTION, expiration=date(2024, 1, 3), strike=450.0, right="CALL")
        missing_opt = poly_opt.get_missing_dates_polars(None, opt, datetime(2024, 1, 2), datetime(2024, 1, 5))
        assert missing_opt == [date(2024, 1, 2), date(2024, 1, 3)]

        # update_polygon_data_polars: empty result, zero-length DataFrame, fresh DataFrame, and merge/deduplicate
        assert poly_opt.update_polygon_data_polars(None, []) is None
        assert poly_opt.update_polygon_data_polars(None, None) is None
        assert (
            poly_opt.update_polygon_data_polars(
                None, {"o": [], "h": [], "l": [], "c": [], "v": [], "t": []}
            )
            is None
        )

        t1 = int(datetime(2024, 1, 2, 14, 30, tzinfo=timezone.utc).timestamp() * 1000)
        t2 = int(datetime(2024, 1, 3, 14, 30, tzinfo=timezone.utc).timestamp() * 1000)
        df_all = poly_opt.update_polygon_data_polars(
            None,
            [{"o": 100.0, "h": 102.0, "l": 99.0, "c": 101.0, "v": 1000, "t": t1}],
        )
        assert df_all.height == 1
        assert df_all["close"][0] == 101.0

        # Merge duplicate t1 (identical bar) and new t2 (deduplicated to 2 rows)
        df_all = poly_opt.update_polygon_data_polars(
            df_all,
            [
                {"o": 100.0, "h": 102.0, "l": 99.0, "c": 101.0, "v": 1000, "t": t1},
                {"o": 102.0, "h": 104.0, "l": 101.0, "c": 103.0, "v": 1200, "t": t2},
            ],
        )
        df_sorted = df_all.sort("datetime")
        assert df_sorted.height == 2
        assert df_sorted["close"].to_list() == [101.0, 103.0]

        # Partial cache missing dates
        stock = Asset("SPY", Asset.AssetType.STOCK)
        missing_stock = poly_opt.get_missing_dates_polars(df_all, stock, datetime(2024, 1, 2), datetime(2024, 1, 4))
        assert missing_stock == [date(2024, 1, 4)]

        # update_cache_polars: None + no missing dates -> empty DataFrame, no file written
        cache_empty = isolated_polygon_env / "polygon_polars" / "empty.parquet"
        out_empty = poly_opt.update_cache_polars(cache_empty, None, [])
        assert out_empty.is_empty()
        assert not cache_empty.exists()

        # update_cache_polars: None + missing dates -> writes dummy rows
        cache_dummy = isolated_polygon_env / "polygon_polars" / "dummy.parquet"
        out_dummy = poly_opt.update_cache_polars(cache_dummy, None, [date(2024, 1, 4), date(2024, 1, 3)])
        assert out_dummy.height == 2
        assert cache_dummy.exists()
        assert out_dummy["missing"].to_list() == [True, True]

        # update_cache_polars: existing df_all (matching columns) + 1 already-cached date + 1 new missing date
        df_with_missing = pl.DataFrame(
            {
                "datetime": [datetime(2024, 1, 3, 14, 30, tzinfo=timezone.utc), datetime(2024, 1, 2, 14, 30, tzinfo=timezone.utc)],
                "missing": [False, False],
                "open": [102.0, 100.0],
                "high": [104.0, 102.0],
                "low": [101.0, 99.0],
                "close": [103.0, 101.0],
                "volume": [1200.0, 1000.0],
            }
        )
        cache_mixed = isolated_polygon_env / "polygon_polars" / "mixed.parquet"
        out_mixed = poly_opt.update_cache_polars(cache_mixed, df_with_missing, [date(2024, 1, 2), date(2024, 1, 4)])
        assert out_mixed.height == 3
        loaded = poly_opt.load_cache_polars(cache_mixed)
        assert loaded.height == 3
        assert loaded["datetime"].is_sorted()

        # update_cache_polars: existing df_all with no missing dates
        out_no_miss = poly_opt.update_cache_polars(cache_mixed, df_with_missing, [])
        assert out_no_miss.height == 2

    def test_validate_cache_polars_all_branches(self, isolated_polygon_env, monkeypatch):
        cache_file = isolated_polygon_env / "polygon_polars" / "stock_SPY_day.parquet"
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_file.write_bytes(b"placeholder")
        splits_file = Path(str(cache_file).rpartition(".parquet")[0] + "_splits.parquet")

        # Non-stock/option bypasses validation
        crypto = Asset("BTC", Asset.AssetType.CRYPTO)
        assert poly_opt.validate_cache_polars(False, crypto, cache_file, "KEY") is False

        stock = Asset("SPY", Asset.AssetType.STOCK)
        mock_client = MagicMock()
        monkeypatch.setattr("lumibot.tools.polygon_helper.PolygonClient.create", lambda api_key: mock_client)

        # 1) No splits file yet, list_splits returns non-Iterator -> logs warning, returns False
        mock_client.list_splits.return_value = ["not_an_iterator"]
        assert poly_opt.validate_cache_polars(False, stock, cache_file, "KEY") is False
        assert cache_file.exists()

        # 2) No splits file yet, empty iterator -> no invalidation
        mock_client.list_splits.return_value = iter([])
        assert poly_opt.validate_cache_polars(False, stock, cache_file, "KEY") is False

        # 3) No splits file yet, real splits -> invalidates cache, writes splits file, returns True
        split_rows = [{"execution_date": "2020-08-31", "split_from": 1, "split_to": 4}]
        mock_client.list_splits.return_value = iter(split_rows)
        assert poly_opt.validate_cache_polars(False, stock, cache_file, "KEY") is True
        assert not cache_file.exists()
        assert splits_file.exists()

        # 4) Fresh splits file (mtime == today) and force=False -> does NOT call client, returns False
        mock_client.list_splits.reset_mock()
        assert poly_opt.validate_cache_polars(False, stock, cache_file, "KEY") is False
        mock_client.list_splits.assert_not_called()

        # 5) Stale splits file with UNCHANGED splits -> touches file, does NOT invalidate
        yesterday = (datetime.now() - timedelta(days=2)).timestamp()
        os.utime(splits_file, (yesterday, yesterday))
        cache_file.write_bytes(b"fresh_cache")
        mock_client.list_splits.return_value = iter(split_rows)
        assert poly_opt.validate_cache_polars(False, stock, cache_file, "KEY") is False
        assert cache_file.exists()

        # 6) Stale splits file with CHANGED splits -> invalidates cache & rewrites splits
        os.utime(splits_file, (yesterday, yesterday))
        new_splits = split_rows + [{"execution_date": "2024-06-10", "split_from": 1, "split_to": 10}]
        mock_client.list_splits.return_value = iter(new_splits)
        assert poly_opt.validate_cache_polars(False, stock, cache_file, "KEY") is True
        assert not cache_file.exists()

    def test_get_price_data_from_polygon_polars_full_lifecycle(self, isolated_polygon_env, monkeypatch):
        monkeypatch.setattr(poly_opt.mcal, "get_calendar", lambda name: _FakeCalendar(name))
        monkeypatch.setattr(poly_opt.time, "sleep", lambda s: None)

        mock_client = MagicMock()
        mock_client.list_splits.return_value = iter([])
        monkeypatch.setattr("lumibot.tools.polygon_helper.PolygonClient.create", lambda api_key: mock_client)

        stock = Asset("SPY", Asset.AssetType.STOCK)

        # Case 1: Weekend range -> 0 trading dates -> missing_dates empty, df_all is None -> returns None
        res_wknd = poly_opt.get_price_data_from_polygon_polars(
            "KEY", stock, datetime(2024, 1, 6), datetime(2024, 1, 7), timespan="day"
        )
        assert res_wknd is None

        # Case 2: Option with no Polygon contract (symbol is None) -> marks dates checked & returns dummy df
        mock_client.list_options_contracts.return_value = iter([])
        opt = Asset("SPY", Asset.AssetType.OPTION, expiration=date(2024, 1, 10), strike=999.0, right="CALL")
        res_no_sym = poly_opt.get_price_data_from_polygon_polars(
            "KEY", opt, datetime(2024, 1, 2), datetime(2024, 1, 3), timespan="day"
        )
        assert res_no_sym is not None
        assert res_no_sym["missing"].to_list() == [True, True]

        # Case 3: Multi-chunk download (> 10 chunks -> triggers mid-loop results_buffer flush AND remainder flush)
        # Also exercises retry success on attempt 2, total retry failure, and final scan_parquet without "missing" col
        call_counter = {"n": 0}

        def fake_get_aggs(ticker, from_, to, multiplier, timespan, limit):
            call_counter["n"] += 1
            n = call_counter["n"]
            if n == 1:
                raise RuntimeError("transient error")
            if n == 2:
                # Succeed on retry for chunk 1
                pass
            if from_ == date(2024, 3, 22):
                raise RuntimeError("permanent chunk error")
            rows = []
            d = from_
            while d <= to:
                if d.weekday() < 5:
                    ts = int(datetime(d.year, d.month, d.day, 14, 30, tzinfo=timezone.utc).timestamp() * 1000)
                    rows.append({"o": 400.0, "h": 402.0, "l": 399.0, "c": 401.0, "v": 1000, "t": ts})
                d += timedelta(days=1)
            return rows

        mock_client.get_aggs.side_effect = fake_get_aggs

        # 90-day crypto range -> 12+ chunks of 7 days, no weekend gaps, exercises >= 10 buffer flush
        crypto = Asset("BTC", Asset.AssetType.CRYPTO)
        # Keep crypto weekday-matching rows OR return all days for crypto
        def fake_crypto_aggs(ticker, from_, to, multiplier, timespan, limit):
            call_counter["n"] += 1
            if call_counter["n"] == 1:
                raise RuntimeError("transient retry")
            if from_ == date(2024, 3, 21):
                raise RuntimeError("permanent fail")
            rows = []
            d = from_
            while d <= to:
                ts = int(datetime(d.year, d.month, d.day, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
                rows.append({"o": 40000.0, "h": 40500.0, "l": 39500.0, "c": 40200.0, "v": 500, "t": ts})
                d += timedelta(days=1)
            return rows

        mock_client.get_aggs.side_effect = fake_crypto_aggs
        res_crypto = poly_opt.get_price_data_from_polygon_polars(
            "KEY",
            crypto,
            datetime(2024, 1, 1),
            datetime(2024, 3, 20),  # 80 days -> 11 chunks -> hits >=10 flush AND trailing remainder
            timespan="day",
            max_workers=2,
        )
        assert res_crypto is not None
        assert res_crypto.height == 80

        # Case 4: Cache hit path (all dates present) - normal scan_parquet AND fallback to load_cache_polars
        mock_client.get_aggs.reset_mock()
        res_hit = poly_opt.get_price_data_from_polygon_polars(
            "KEY", crypto, datetime(2024, 1, 1), datetime(2024, 1, 10), timespan="day"
        )
        assert res_hit.height == 80
        mock_client.get_aggs.assert_not_called()

        # Force scan_parquet failure -> exercises fallback to load_cache_polars on initial read
        real_scan = pl.scan_parquet
        monkeypatch.setattr(poly_opt.pl, "scan_parquet", MagicMock(side_effect=RuntimeError("scan fail")))
        res_fb_read = poly_opt.get_price_data_from_polygon_polars(
            "KEY", crypto, datetime(2024, 1, 1), datetime(2024, 1, 10), timespan="day"
        )
        assert res_fb_read.height == 80
        monkeypatch.setattr(poly_opt.pl, "scan_parquet", real_scan)

        # Case 5: Final cache read WITH "missing" column (both scan_parquet success and scan_parquet fallback)
        eth = Asset("ETH", Asset.AssetType.CRYPTO)
        # Return empty aggs so update_cache_polars writes dummy rows with "missing"=True
        mock_client.get_aggs.side_effect = lambda **kw: []
        res_eth_miss = poly_opt.get_price_data_from_polygon_polars(
            "KEY", eth, datetime(2024, 1, 1), datetime(2024, 1, 2), timespan="day", max_workers=1
        )
        assert res_eth_miss.is_empty()

        # Same with scan_parquet raising on final read (fallback to load_cache_polars WITH "missing" col)
        monkeypatch.setattr(poly_opt.pl, "scan_parquet", MagicMock(side_effect=RuntimeError("scan fail")))
        res_eth_miss_fb = poly_opt.get_price_data_from_polygon_polars(
            "KEY", eth, datetime(2024, 1, 3), datetime(2024, 1, 4), timespan="day", force_cache_update=True, max_workers=1
        )
        assert res_eth_miss_fb.is_empty()

        # Fallback to load_cache_polars WITHOUT "missing" col + permanent chunk failure branch
        sol = Asset("SOL", Asset.AssetType.CRYPTO)
        def _sol_aggs(**kw):
            ts = int(datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
            return [{"o": 100.0, "h": 105.0, "l": 95.0, "c": 102.0, "v": 10, "t": ts}]
        mock_client.get_aggs.side_effect = _sol_aggs
        res_sol = poly_opt.get_price_data_from_polygon_polars(
            "KEY", sol, datetime(2024, 1, 1), datetime(2024, 1, 1), timespan="day", max_workers=1
        )
        assert res_sol.height == 1

        # Case 6: Future raising unexpected error during processing + fetch_chunk exhausting retries
        doge = Asset("DOGE", Asset.AssetType.CRYPTO)
        mock_client.get_aggs.side_effect = RuntimeError("hard failure")
        res_doge = poly_opt.get_price_data_from_polygon_polars(
            "KEY", doge, datetime(2024, 1, 1), datetime(2024, 1, 1), timespan="day", max_workers=1
        )
        assert res_doge.is_empty()

        # Trigger exception in as_completed future.result()
        monkeypatch.setattr(poly_opt.pl, "scan_parquet", real_scan)
        bad_future = MagicMock()
        bad_future.result.side_effect = TimeoutError("chunk timeout")

        class _FakeExecutor:
            def __init__(self, max_workers=None):
                pass
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False
            def submit(self, fn, *a, **kw):
                return bad_future

        monkeypatch.setattr(poly_opt, "ThreadPoolExecutor", _FakeExecutor)
        monkeypatch.setattr(poly_opt, "as_completed", lambda futs: list(futs))
        ada = Asset("ADA", Asset.AssetType.CRYPTO)
        res_ada = poly_opt.get_price_data_from_polygon_polars(
            "KEY", ada, datetime(2024, 1, 1), datetime(2024, 1, 1), timespan="day", max_workers=1
        )
        assert res_ada.is_empty()

    def test_get_chains_cached_download_filtering_and_reuse(self, isolated_polygon_env, monkeypatch):
        nvda = Asset("NVDA", Asset.AssetType.STOCK)

        # 1) current_date is None -> returns None immediately
        assert poly_opt.get_chains_cached("KEY", nvda, current_date=None) is None

        # 2) Pre-seed noise files in option_chains directory to test filename parsing branches
        chain_dir = isolated_polygon_env / "polygon_polars" / "option_chains"
        chain_dir.mkdir(parents=True, exist_ok=True)
        (chain_dir / "NVDA_not-a-date.parquet").write_bytes(b"bad")
        (chain_dir / "NVDA_2021-01-01.parquet").write_bytes(b"too_old")
        (chain_dir / "NVDA_2022-02-01.parquet").write_bytes(b"in_future")

        # Also test symbol containing underscore -> hits file_symbol != asset.symbol and len(parts) != 2
        brk = Asset("BRK_B", Asset.AssetType.STOCK)
        (chain_dir / "BRK_B_2022-01-06.parquet").write_bytes(b"mismatch")

        contracts_expired = [
            SimpleNamespace(shares_per_contract=100, primary_exchange="OPRA", contract_type="call", expiration_date="2022-01-21", strike_price=250.0),
            SimpleNamespace(shares_per_contract=10, primary_exchange="OPRA", contract_type="call", expiration_date="2022-01-21", strike_price=999.0),  # skipped mini
        ]
        contracts_active = [
            SimpleNamespace(shares_per_contract=100, primary_exchange="OPRA", contract_type="put", expiration_date="2022-01-21", strike_price=240.0),
        ]

        mock_client = MagicMock()
        mock_client.list_options_contracts.side_effect = [iter(contracts_expired), iter(contracts_active)]
        monkeypatch.setattr("lumibot.tools.polygon_helper.PolygonClient.create", lambda api_key: mock_client)

        # Download fresh (polygon_client=None triggers PolygonClient.create)
        chain = poly_opt.get_chains_cached("KEY", nvda, current_date=date(2022, 1, 8))
        assert chain["Multiplier"] == 100
        assert chain["Exchange"] == "OPRA"
        assert chain["Chains"]["CALL"]["2022-01-21"] == [250.0]
        assert chain["Chains"]["PUT"]["2022-01-21"] == [240.0]
        saved_file = chain_dir / "NVDA_2022-01-08.parquet"
        assert saved_file.exists()

        # Reuse cached file within RECENT_FILE_TOLERANCE_DAYS (e.g., 2022-01-12)
        mock_client.list_options_contracts.reset_mock()
        reused = poly_opt.get_chains_cached("KEY", nvda, current_date=date(2022, 1, 12), polygon_client=mock_client)
        assert reused["Multiplier"] == 100
        assert reused["Chains"]["CALL"]["2022-01-21"] == [250.0]
        assert isinstance(reused["Chains"]["PUT"]["2022-01-21"], list)
        mock_client.list_options_contracts.assert_not_called()

        # Trigger len(parts) != 2 via monkeypatched glob + file_symbol != asset.symbol
        mock_client2 = MagicMock()
        mock_client2.list_options_contracts.side_effect = [
            iter([SimpleNamespace(shares_per_contract=100, primary_exchange="OPRA", contract_type="call", expiration_date="2022-01-21", strike_price=300.0)]),
            iter([SimpleNamespace(shares_per_contract=100, primary_exchange="OPRA", contract_type="put", expiration_date="2022-01-21", strike_price=290.0)]),
        ]
        orig_glob = Path.glob
        monkeypatch.setattr(
            Path,
            "glob",
            lambda self, pat: [chain_dir / "NOUNDERSCORE.parquet", chain_dir / "BRK_B_2022-01-06.parquet"]
            if self == chain_dir
            else orig_glob(self, pat),
        )
        brk_chain = poly_opt.get_chains_cached("KEY", brk, current_date=date(2022, 1, 8), polygon_client=mock_client2)
        assert brk_chain["Multiplier"] == 100
        assert brk_chain["Chains"]["CALL"]["2022-01-21"] == [300.0]
