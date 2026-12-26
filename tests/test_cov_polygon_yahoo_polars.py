"""Offline deterministic unit tests for YahooDataPolars and PolygonDataPolars.

Covers:
- lumibot/data_sources/yahoo_data_polars.py
- lumibot/data_sources/polygon_data_polars.py

Both modules currently carry a top-level ``raise RuntimeError(...)`` guard that
disables direct production import while preserving the class implementations.
These tests verify:
1. Direct ``importlib.import_module(...)`` raises the expected ``RuntimeError``.
2. The full class implementations inside both modules (loaded in an isolated
   module namespace with the original file path and line numbering intact)
   behave correctly across every method, branch, cache tier, and error path.
"""

from __future__ import annotations

import builtins
import importlib
import sys
import types
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import polars as pl
import pytest
import pytz
from massive.exceptions import BadResponse

from lumibot.entities import Asset, Bars

REPO_ROOT = Path(__file__).resolve().parents[1]
YAHOO_POLARS_PATH = REPO_ROOT / "lumibot" / "data_sources" / "yahoo_data_polars.py"
POLYGON_POLARS_PATH = REPO_ROOT / "lumibot" / "data_sources" / "polygon_data_polars.py"


def _load_disabled_module(path: Path, synthetic_name: str) -> types.ModuleType:
    """Compile and execute a disabled module while keeping exact file/line mapping.

    Only the top-level ``raise RuntimeError(...)`` line is replaced with a same-line
    ``pass`` statement so every subsequent line number matches the on-disk source
    1-to-1 and no production files are modified.
    """
    raw_lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    patched_lines = []
    replaced = False
    for line in raw_lines:
        if not replaced and line.startswith("raise RuntimeError("):
            patched_lines.append("pass\n")
            replaced = True
        else:
            patched_lines.append(line)
    assert replaced, f"Expected top-level RuntimeError guard in {path}"

    module = types.ModuleType(synthetic_name)
    module.__file__ = str(path)
    code = compile("".join(patched_lines), str(path), "exec")
    exec(code, module.__dict__)
    return module


def _make_price_df(
    start: datetime = datetime(2024, 1, 2),
    rows: int = 8,
    step: timedelta = timedelta(days=1),
    include_dividend: bool = True,
    include_adj_close: bool = True,
    as_date: bool = False,
) -> pl.DataFrame:
    dts = [start + step * i for i in range(rows)]
    if as_date:
        dts = [d.date() for d in dts]
    data = {
        "datetime": dts,
        "open": [100.0 + i for i in range(rows)],
        "high": [102.0 + i for i in range(rows)],
        "low": [99.0 + i for i in range(rows)],
        "close": [101.0 + i for i in range(rows)],
        "volume": [1000.0 + i * 50 for i in range(rows)],
    }
    if include_dividend:
        data["dividend"] = [0.0 if i % 2 == 0 else 0.5 for i in range(rows)]
    if include_adj_close:
        data["adj_close"] = [101.0 + i for i in range(rows)]
    return pl.DataFrame(data)


# =============================================================================
# 1. Direct import RuntimeError guard verification
# =============================================================================


class TestDisabledPolarsImportGuards:
    def test_yahoo_data_polars_import_raises_runtime_error(self):
        sys.modules.pop("lumibot.data_sources.yahoo_data_polars", None)
        with pytest.raises(RuntimeError, match="not production-ready"):
            importlib.import_module("lumibot.data_sources.yahoo_data_polars")

    def test_polygon_data_polars_import_raises_runtime_error(self):
        sys.modules.pop("lumibot.data_sources.polygon_data_polars", None)
        with pytest.raises(RuntimeError, match="not production-ready"):
            importlib.import_module("lumibot.data_sources.polygon_data_polars")


# =============================================================================
# 2. lumibot/data_sources/yahoo_data_polars.py
# =============================================================================


@pytest.fixture(scope="module")
def yahoo_polars_mod():
    return _load_disabled_module(YAHOO_POLARS_PATH, "_test_yahoo_data_polars")


class TestYahooDataPolars:
    def test_init_defaults_and_explicit_dates(self, yahoo_polars_mod):
        YahooDataPolars = yahoo_polars_mod.YahooDataPolars

        ds_default = YahooDataPolars(show_progress_bar=False)
        assert ds_default.name == "yahoo_optimized"
        assert ds_default.auto_adjust is False
        assert ds_default.datetime_start is not None
        assert ds_default.datetime_end is not None

        start = datetime(2024, 1, 2, tzinfo=pytz.UTC)
        end = datetime(2024, 1, 15, tzinfo=pytz.UTC)
        ds = YahooDataPolars(auto_adjust=True, datetime_start=start, datetime_end=end, show_progress_bar=False)
        assert ds.auto_adjust is True

    def test_store_data_validation_and_derived_columns(self, yahoo_polars_mod):
        YahooDataPolars = yahoo_polars_mod.YahooDataPolars
        ds_adj = YahooDataPolars(
            auto_adjust=True,
            datetime_start=datetime(2024, 1, 2, tzinfo=pytz.UTC),
            datetime_end=datetime(2024, 1, 15, tzinfo=pytz.UTC),
            show_progress_bar=False,
        )
        spy = Asset("SPY")

        # Non-polars input raises TypeError
        with pytest.raises(TypeError, match="Only polars DataFrames"):
            ds_adj._store_data(spy, {"close": [1.0]})

        # With adj_close & auto_adjust=True -> drops adj_close; with dividend -> computes yield & return
        df_div = _make_price_df(rows=4, include_dividend=True, include_adj_close=True)
        lazy_div = ds_adj._store_data(spy, df_div)
        collected = lazy_div.collect()
        assert "adj_close" not in collected.columns
        assert {"price_change", "dividend_yield", "return"} <= set(collected.columns)
        assert collected["dividend_yield"][1] == pytest.approx(0.5 / 102.0)

        # Without dividend & auto_adjust=False -> keeps adj_close, dividend_yield=0.0
        ds_raw = YahooDataPolars(
            auto_adjust=False,
            datetime_start=datetime(2024, 1, 2, tzinfo=pytz.UTC),
            datetime_end=datetime(2024, 1, 15, tzinfo=pytz.UTC),
            show_progress_bar=False,
        )
        df_nodiv = _make_price_df(rows=4, include_dividend=False, include_adj_close=True)
        collected_raw = ds_raw._store_data(spy, df_nodiv).collect()
        assert "adj_close" in collected_raw.columns
        assert collected_raw["dividend_yield"].to_list() == [0.0, 0.0, 0.0, 0.0]

    def test_format_symbol_stocks_futures_indices(self, yahoo_polars_mod):
        YahooDataPolars = yahoo_polars_mod.YahooDataPolars
        ds = YahooDataPolars(
            datetime_start=datetime(2024, 1, 2, tzinfo=pytz.UTC),
            datetime_end=datetime(2024, 1, 10, tzinfo=pytz.UTC),
            show_progress_bar=False,
        )

        # Stock with and without $ prefix
        assert ds._format_symbol(Asset("AAPL")) == "AAPL"
        assert ds._format_symbol(Asset("$SPY")) == "SPY"

        # Futures mapping (ES, SPX, CL, GC, NQ, generic)
        assert ds._format_symbol(Asset("ES", Asset.AssetType.FUTURE)) == "ES=F"
        assert ds._format_symbol(Asset("SPX", Asset.AssetType.FUTURE)) == "ES=F"
        assert ds._format_symbol(Asset("CL", Asset.AssetType.FUTURE)) == "CL=F"
        assert ds._format_symbol(Asset("GC", Asset.AssetType.FUTURE)) == "GC=F"
        assert ds._format_symbol(Asset("NQ", Asset.AssetType.FUTURE)) == "NQ=F"
        assert ds._format_symbol(Asset("ZB", Asset.AssetType.FUTURE)) == "ZB=F"

        # Indices mapping (mapped, unmapped, already prefixed)
        assert ds._format_symbol(Asset("$SPX", Asset.AssetType.INDEX)) == "^GSPC"
        assert ds._format_symbol(Asset("VIX", Asset.AssetType.INDEX)) == "^VIX"
        assert ds._format_symbol(Asset("NYA", Asset.AssetType.INDEX)) == "^NYA"
        assert ds._format_symbol(Asset("^GSPC", Asset.AssetType.INDEX)) == "^GSPC"

    def test_pull_source_symbol_bars_and_pull_source_bars(self, yahoo_polars_mod, monkeypatch):
        YahooDataPolars = yahoo_polars_mod.YahooDataPolars
        start = datetime(2024, 1, 2, tzinfo=pytz.UTC)
        end = datetime(2024, 1, 15, tzinfo=pytz.UTC)
        ds = YahooDataPolars(datetime_start=start, datetime_end=end, show_progress_bar=False)
        ds._datetime = datetime(2024, 1, 10, 12, 0, tzinfo=pytz.UTC)

        spy = Asset("SPY")
        aapl = Asset("AAPL")
        empty_asset = Asset("EMPTY")
        usd = Asset("USD", Asset.AssetType.FOREX)

        df_day = _make_price_df(start=datetime(2024, 1, 1), rows=10, step=timedelta(days=1))

        def fake_fetch(symbol, interval, start, end, auto_adjust):
            if symbol == "EMPTY":
                return None
            return df_day

        monkeypatch.setattr(
            yahoo_polars_mod.YahooHelperPolarsOptimized,
            "get_symbol_data_optimized",
            staticmethod(fake_fetch),
        )

        # 1) Empty fetch returns None
        assert ds._pull_source_symbol_bars(empty_asset, length=3, timestep="day") is None

        # 2) First day fetch with quote warning + int timeshift + caches dt_col & filtered day cache
        res = ds._pull_source_symbol_bars(spy, length=3, timestep="day", timeshift=1, quote=usd)
        assert res is not None
        assert res.height == 3
        assert (spy, "dt_col") in ds._last_price_cache

        # 3) Second day fetch hits _filtered_data_cache directly when len >= length
        res_cached = ds._pull_source_symbol_bars(spy, length=2, timestep="day")
        assert res_cached.height == 2

        # 4) Request more bars than available -> hits len(result) < length debug log + cached dt_col path
        res_more = ds._pull_source_symbol_bars(spy, length=50, timestep="day")
        assert res_more is not None
        assert res_more.height < 50

        # 5) Request with result taller than length from _filter_data_polars (mocked taller return)
        monkeypatch.setattr(ds, "_filter_data_polars", lambda *a, **kw: df_day)
        ds._filtered_data_cache.clear()
        res_trunc = ds._pull_source_symbol_bars(spy, length=4, timestep="day", timeshift=timedelta(days=1))
        assert res_trunc.height == 4
        monkeypatch.undo()
        monkeypatch.setattr(
            yahoo_polars_mod.YahooHelperPolarsOptimized,
            "get_symbol_data_optimized",
            staticmethod(fake_fetch),
        )

        # 6) Minute timestep with Date-typed column (hits str(dtype) in ['Datetime', 'Date'])
        msft = Asset("MSFT")
        df_min = _make_price_df(start=datetime(2024, 1, 10, 11, 50), rows=10, step=timedelta(minutes=1))
        ds._store_data(msft, df_min)
        res_min = ds._pull_source_symbol_bars(msft, length=3, timestep="minute")
        assert res_min is not None
        assert res_min.height == 3

        # Asset stored with pl.Date column -> hits dtype == 'Date' branch
        qqq = Asset("QQQ")
        df_with_date = pl.DataFrame(
            {
                "trade_day": [date(2024, 1, 2), date(2024, 1, 3)],
                "open": [10.0, 11.0],
                "high": [12.0, 13.0],
                "low": [9.0, 10.0],
                "close": [11.0, 12.0],
                "volume": [100.0, 200.0],
            }
        )
        ds._data_store[qqq] = df_with_date.lazy()
        # _filter_data_polars checks col names ['datetime', 'date', 'timestamp'] so patch filter for this check
        monkeypatch.setattr(ds, "_filter_data_polars", lambda *a, **kw: df_day.head(2))
        assert ds._pull_source_symbol_bars(qqq, length=2, timestep="day").height == 2
        assert ds._last_price_cache[(qqq, "dt_col")] == "trade_day"

        # Asset with NO datetime column -> returns None
        nodt = Asset("NODT")
        ds._data_store[nodt] = pl.DataFrame({"open": [1.0], "close": [2.0]}).lazy()
        assert ds._pull_source_symbol_bars(nodt, length=1, timestep="day") is None

        # 7) _pull_source_bars for multiple assets (mix of already-stored, fetched, and empty)
        multi = ds._pull_source_bars([spy, aapl, empty_asset], length=2, timestep="day")
        assert spy in multi
        assert aapl in multi
        assert empty_asset not in multi

    def test_parse_last_price_historical_chains_quote_strikes(self, yahoo_polars_mod, monkeypatch):
        YahooDataPolars = yahoo_polars_mod.YahooDataPolars
        start = datetime(2024, 1, 2, tzinfo=pytz.UTC)
        end = datetime(2024, 1, 15, tzinfo=pytz.UTC)
        ds = YahooDataPolars(datetime_start=start, datetime_end=end, show_progress_bar=False)
        ds._datetime = datetime(2024, 1, 10, 12, 0, tzinfo=pytz.UTC)

        spy = Asset("SPY")
        usd = Asset("USD", Asset.AssetType.FOREX)
        df_day = _make_price_df(start=datetime(2024, 1, 1), rows=10, step=timedelta(days=1))
        ds._store_data(spy, df_day)

        # _parse_source_symbol_bars with quote warning
        bars_q = ds._parse_source_symbol_bars(df_day.head(3), spy, quote=usd, length=2, return_polars=True)
        assert isinstance(bars_q, Bars)
        assert bars_q._df.height == 2

        # get_historical_prices (default timestep=None, valid and None bars_data)
        hp = ds.get_historical_prices(spy, length=3, return_polars=True)
        assert isinstance(hp, Bars)
        assert hp._df.height == 3

        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: None)
        assert ds.get_historical_prices(spy, length=3, timestep="day") is None

        # get_last_price when bars_data is None -> caches None and returns None
        assert ds.get_last_price(spy) is None

        # get_last_price with np.int64 -> Decimal, and cache hit
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: {"open": [np.int64(455)]})
        price_int = ds.get_last_price(spy, timestep="day")
        assert price_int == Decimal(455)
        # Cached hit!
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should hit cache")))
        assert ds.get_last_price(spy, timestep="day") == Decimal(455)

        # get_last_price with np.float64 -> float on minute timestep
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: {"open": [np.float64(456.75)]})
        price_flt = ds.get_last_price(spy, timestep="minute")
        assert price_flt == pytest.approx(456.75)

        # get_last_price with plain Python float
        ds._clear_cache_polars()
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: df_day.head(1))
        assert ds.get_last_price(spy, timestep="day") == pytest.approx(100.0)

        # get_chains, get_quote, get_strikes
        assert ds.get_chains(spy) is None
        assert ds.get_quote(spy) is None
        with pytest.raises(NotImplementedError, match="does not support historical options"):
            ds.get_strikes(spy)


# =============================================================================
# 3. lumibot/data_sources/polygon_data_polars.py
# =============================================================================


@pytest.fixture(scope="module")
def polygon_polars_mod():
    return _load_disabled_module(POLYGON_POLARS_PATH, "_test_polygon_data_polars")


def _make_polygon_ds(polygon_polars_mod, monkeypatch, **kwargs):
    mock_client = MagicMock()
    monkeypatch.setattr("lumibot.tools.polygon_helper.PolygonClient.create", lambda api_key: mock_client)
    defaults = dict(
        datetime_start=datetime(2024, 1, 2, tzinfo=pytz.UTC),
        datetime_end=datetime(2024, 1, 20, tzinfo=pytz.UTC),
        api_key="FAKE_KEY",
        show_progress_bar=False,
    )
    defaults.update(kwargs)
    return polygon_polars_mod.PolygonDataPolars(**defaults)


class TestPolygonDataPolars:
    def test_import_fallback_when_async_helper_unavailable(self, monkeypatch):
        real_import = builtins.__import__

        def fake_import(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "lumibot.tools" and fromlist and "polygon_helper_async" in fromlist:
                raise ImportError("no async helper")
            return real_import(name, globals, locals, fromlist, level)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        mod_no_async = _load_disabled_module(POLYGON_POLARS_PATH, "_test_polygon_no_async")
        assert mod_no_async.ASYNC_AVAILABLE is False

    def test_init_storage_limit_and_store_data(self, polygon_polars_mod, monkeypatch):
        ds = _make_polygon_ds(polygon_polars_mod, monkeypatch, max_memory=500_000, use_async=True)
        assert ds.MAX_STORAGE_BYTES == 500_000

        ds_sync = _make_polygon_ds(polygon_polars_mod, monkeypatch, use_async=False)
        assert ds_sync.use_async is False

        spy = Asset("SPY")
        assert ds._store_data(spy, None) is None

        # With dividend (mix of null and non-null)
        df_div = pl.DataFrame(
            {
                "datetime": [datetime(2024, 1, 2) + timedelta(days=i) for i in range(4)],
                "open": [100.0, 101.0, 102.0, 103.0],
                "high": [101.0, 102.0, 103.0, 104.0],
                "low": [99.0, 100.0, 101.0, 102.0],
                "close": [100.5, 101.5, 102.5, 103.5],
                "volume": [1000.0, 1100.0, 1200.0, 1300.0],
                "dividend": [None, 0.5, None, 0.25],
            }
        )
        lazy_div = ds._store_data(spy, df_div)
        col = lazy_div.collect()
        assert {"price_change", "dividend_yield", "return"} <= set(col.columns)
        assert col["dividend_yield"][0] == 0.0
        assert col["dividend_yield"][1] == pytest.approx(0.5 / 101.5)

        # Without dividend column -> hits `if "dividend" not in data.columns:` branch
        df_nodiv = _make_price_df(rows=3, include_dividend=False, include_adj_close=False)
        aapl = Asset("AAPL")
        lazy_nodiv = ds._store_data(aapl, df_nodiv)
        assert lazy_nodiv is not None

        # _enforce_storage_limit cleans _eager_cache for assets evicted from data_store
        evicted_asset = Asset("EVICTED")
        ds._eager_cache[evicted_asset] = df_div
        ds._eager_cache[spy] = df_div
        ds._enforce_storage_limit(ds._data_store)
        assert evicted_asset not in ds._eager_cache

    def test_get_start_datetime_and_is_data_cached(self, polygon_polars_mod, monkeypatch):
        ds = _make_polygon_ds(polygon_polars_mod, monkeypatch)

        # Day timestep with explicit start_dt
        ref = datetime(2024, 1, 20, tzinfo=pytz.UTC)
        start_day, unit_day = ds.get_start_datetime_and_ts_unit(10, "day", start_dt=ref)
        assert unit_day == "day"
        # 10 days -> 2 weeks -> +6 extra padding -> 16 days + 5 day buffer = 21 days earlier
        assert start_day == ref - timedelta(days=21)

        # Minute timestep with start_dt=None (uses self.datetime_start)
        start_min, unit_min = ds.get_start_datetime_and_ts_unit(30, "minute", start_dt=None)
        assert unit_min == "minute"
        assert start_min == ds.datetime_start - timedelta(minutes=30) - timedelta(days=5)

        # is_data_cached branches
        spy = Asset("SPY")
        usd = Asset("USD", Asset.AssetType.FOREX)
        pair = (spy, usd)
        s_dt = datetime(2024, 1, 2, tzinfo=pytz.UTC)
        e_dt = datetime(2024, 1, 10, tzinfo=pytz.UTC)

        assert ds.is_data_cached(spy, s_dt, e_dt, "day") is False
        assert ds.is_data_cached(pair, s_dt, e_dt, "day") is False

        df = _make_price_df(rows=3)
        ds._data_store[pair] = df.lazy()
        assert ds.is_data_cached(pair, s_dt, e_dt, "day") is False

        # Day filtered cache hit
        ds._filtered_data_cache[(pair, s_dt.date(), "day")] = df
        assert ds.is_data_cached(pair, s_dt, e_dt, "day") is True

        # Prefetch cache hit (minute timestep)
        assert ds.is_data_cached(pair, s_dt, e_dt, "minute") is False
        ds._prefetch_cache[(pair, s_dt.date(), e_dt.date(), "minute")] = True
        assert ds.is_data_cached(pair, s_dt, e_dt, "minute") is True

    def test_update_data_async_sync_cache_and_all_errors(self, polygon_polars_mod, monkeypatch):
        spy = Asset("SPY")
        usd = Asset("USD", Asset.AssetType.FOREX)
        df = _make_price_df(rows=5)

        # 1) Async download success + tuple asset + day cache hit/miss
        ds_async = _make_polygon_ds(polygon_polars_mod, monkeypatch, use_async=True)
        ds_async._datetime = datetime(2024, 1, 10, tzinfo=pytz.UTC)
        async_mock = MagicMock(return_value=df)
        monkeypatch.setattr(
            polygon_polars_mod.polygon_helper_async,
            "get_price_data_from_polygon_async",
            async_mock,
        )

        ds_async._update_data((spy, usd), None, 3, "day")
        assert async_mock.call_count == 1
        assert (spy, usd) in ds_async._data_store

        # Seed filtered day cache with 3 rows -> length=3 is a cache hit!
        ds_async._filtered_data_cache[((spy, usd), ds_async._datetime.date(), "day")] = df.head(3)
        ds_async._update_data(spy, usd, 3, "day")
        assert async_mock.call_count == 1  # no second download

        # Request length=5 > 3 cached -> cache miss, downloads again
        ds_async._update_data(spy, usd, 5, "day")
        assert async_mock.call_count == 2

        # 2) Sync download success + empty data warning (with symbol lookup success and failure)
        ds_sync = _make_polygon_ds(polygon_polars_mod, monkeypatch, use_async=False)
        ds_sync._datetime = datetime(2024, 1, 10, tzinfo=pytz.UTC)
        sync_mock = MagicMock(return_value=df)
        monkeypatch.setattr(
            polygon_polars_mod.polygon_helper_polars_optimized,
            "get_price_data_from_polygon_polars",
            sync_mock,
        )
        ds_sync._update_data(spy, None, 2, "minute")
        assert sync_mock.call_count == 1
        assert (spy, usd) in ds_sync._data_store

        # Empty DataFrame returned (symbol lookup succeeds)
        sync_mock.return_value = pl.DataFrame()
        monkeypatch.setattr("lumibot.tools.polygon_helper.get_polygon_symbol", lambda a, c, q: "SPY")
        ds_sync._update_data(Asset("NODATA"), None, 2, "minute")
        assert (Asset("NODATA"), usd) not in ds_sync._data_store

        # None returned (symbol lookup raises -> caught)
        sync_mock.return_value = None
        monkeypatch.setattr(
            "lumibot.tools.polygon_helper.get_polygon_symbol",
            MagicMock(side_effect=RuntimeError("sym boom")),
        )
        ds_sync._update_data(Asset("BADSYM"), None, 2, "minute")

        # 3) BadResponse: plan limitation -> non-fatal return (does not raise)
        sync_mock.side_effect = BadResponse("Your plan doesn't include this data timeframe")
        ds_sync._update_data(spy, None, 2, "minute")

        # 4) BadResponse: Unknown API Key -> raises wrapped Exception
        sync_mock.side_effect = BadResponse("Unknown API Key")
        with pytest.raises(Exception, match="API key is invalid"):
            ds_sync._update_data(spy, None, 2, "minute")

        # 5) BadResponse: other error -> re-raises BadResponse directly
        sync_mock.side_effect = BadResponse("Internal 500 error")
        with pytest.raises(BadResponse, match="Internal 500 error"):
            ds_sync._update_data(spy, None, 2, "minute")

        # 6) Generic exception -> wrapped as "Error getting data from Polygon"
        sync_mock.side_effect = ValueError("unexpected socket reset")
        with pytest.raises(Exception, match="Error getting data from Polygon"):
            ds_sync._update_data(spy, None, 2, "minute")

    def test_pull_bars_last_price_historical_between_dates_chains_quote(self, polygon_polars_mod, monkeypatch):
        ds = _make_polygon_ds(polygon_polars_mod, monkeypatch, use_async=False)
        ds._datetime = datetime(2024, 1, 10, 15, 0, tzinfo=pytz.UTC)

        spy = Asset("SPY")
        usd = Asset("USD", Asset.AssetType.FOREX)
        df_day = _make_price_df(start=datetime(2024, 1, 1), rows=10, step=timedelta(days=1))
        df_min = _make_price_df(start=datetime(2024, 1, 10, 14, 50), rows=10, step=timedelta(minutes=1))

        monkeypatch.setattr(
            polygon_polars_mod.polygon_helper_polars_optimized,
            "get_price_data_from_polygon_polars",
            lambda *a, **kw: df_day if kw.get("timespan") == "day" else df_min,
        )

        # 1) _pull_source_symbol_bars when quote=None -> _update_data stores (spy, usd) while lookup uses spy -> None
        assert ds._pull_source_symbol_bars(Asset("MISSING_NO_QUOTE"), length=2, timestep="day") is None

        # 2) _pull_source_symbol_bars with explicit quote (key matches (spy, usd)) + int timeshift
        res_day = ds._pull_source_symbol_bars(spy, length=3, timestep="day", timeshift=1, quote=usd)
        assert res_day is not None
        assert res_day.height == 3

        # 3) Early day cache hit (len >= length)
        res_day_hit = ds._pull_source_symbol_bars(spy, length=2, timestep="day", quote=usd)
        assert res_day_hit.height == 2

        # 4) Request length > cached height -> passes early cache, hits second day cache branch, logs len < length
        res_day_long = ds._pull_source_symbol_bars(spy, length=25, timestep="day", quote=usd)
        assert res_day_long is not None
        assert res_day_long.height < 25

        # 5) Minute timestep + timedelta timeshift
        res_min = ds._pull_source_symbol_bars(spy, length=4, timestep="minute", timeshift=timedelta(minutes=1), quote=usd)
        assert res_min is not None
        assert res_min.height == 4

        # 6) _filter_data_polars returning None -> returns None
        monkeypatch.setattr(ds, "_filter_data_polars", lambda *a, **kw: None)
        ds._filtered_data_cache.clear()
        assert ds._pull_source_symbol_bars(spy, length=2, timestep="minute", quote=usd) is None
        monkeypatch.undo()

        # Re-establish polygon download mock
        monkeypatch.setattr(
            polygon_polars_mod.polygon_helper_polars_optimized,
            "get_price_data_from_polygon_polars",
            lambda *a, **kw: df_day if kw.get("timespan") == "day" else df_min,
        )

        # 7) _parse_source_symbol_bars (with and without quote)
        bars_q = ds._parse_source_symbol_bars(df_day.head(3), spy, quote=usd, length=2, return_polars=True)
        assert isinstance(bars_q, Bars)
        assert bars_q._df.height == 2
        bars_nq = ds._parse_source_symbol_bars(df_day.head(3), spy, quote=None, length=2, return_polars=True)
        assert bars_nq._df.height == 2

        # 8) get_historical_prices (default timestep=None, valid and None)
        hp = ds.get_historical_prices(spy, length=3, quote=usd, return_polars=True)
        assert isinstance(hp, Bars)
        assert ds.get_historical_prices(Asset("NONE_ASSET"), length=3, timestep="day") is None

        # 9) get_last_price: normal, cache hit, _update_data error, empty bars, np.int64, np.float64, timestep=None
        ds._clear_cache_polars()
        price1 = ds.get_last_price(spy, timestep="day", quote=usd)
        assert price1 is not None
        # Cache hit
        assert ds.get_last_price(spy, timestep="day", quote=usd) == price1

        # timestep=None + _update_data raises -> caches None and returns None
        ds._clear_cache_polars()
        monkeypatch.setattr(ds, "_update_data", MagicMock(side_effect=RuntimeError("api fail")))
        assert ds.get_last_price(spy, timestep=None, quote=usd) is None

        # Empty bars_data -> returns None
        monkeypatch.setattr(ds, "_update_data", lambda *a, **kw: None)
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: None)
        assert ds.get_last_price(spy, timestep="minute", quote=usd) is None

        # np.int64 -> Decimal
        ds._clear_cache_polars()
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: {"open": [np.int64(510)]})
        assert ds.get_last_price(spy, timestep="minute", quote=usd) == Decimal(510)

        # np.float64 -> float
        ds._clear_cache_polars()
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **kw: {"open": [np.float64(512.25)]})
        assert ds.get_last_price(spy, timestep="minute", quote=usd) == pytest.approx(512.25)
        monkeypatch.undo()

        # 10) get_historical_prices_between_dates: lazy_data None, both dates, only start, only end, neither, empty
        monkeypatch.setattr(
            polygon_polars_mod.polygon_helper_polars_optimized,
            "get_price_data_from_polygon_polars",
            lambda *a, **kw: df_day,
        )
        assert ds.get_historical_prices_between_dates(Asset("NO_LAZY"), timestep="day") is None

        bars_both = ds.get_historical_prices_between_dates(
            spy,
            timestep="day",
            quote=usd,
            start_date=datetime(2024, 1, 3),
            end_date=datetime(2024, 1, 6),
        )
        assert isinstance(bars_both, Bars)
        assert len(bars_both.df) == 4

        bars_all = ds.get_historical_prices_between_dates(spy, timestep="day", quote=usd)
        assert isinstance(bars_all, Bars)
        assert len(bars_all.df) == 10

        bars_empty_range = ds.get_historical_prices_between_dates(
            spy,
            timestep="day",
            quote=usd,
            start_date=datetime(2030, 1, 1),
            end_date=datetime(2030, 1, 5),
        )
        assert bars_empty_range is None

        # 11) get_chains & get_quote
        fake_chain = {"Multiplier": 100, "Exchange": "OPRA", "Chains": {"CALL": {}, "PUT": {}}}
        chains_mock = MagicMock(return_value=fake_chain)
        monkeypatch.setattr(polygon_polars_mod.polygon_helper_polars_optimized, "get_chains_cached", chains_mock)
        assert ds.get_chains(spy, quote=usd, exchange="OPRA") == fake_chain
        chains_mock.assert_called_once()
        assert ds.get_quote(spy) is None

    def test_batch_prefetch_data_all_branches(self, polygon_polars_mod, monkeypatch):
        ds = _make_polygon_ds(polygon_polars_mod, monkeypatch, use_async=False)
        spy = Asset("SPY")
        aapl = Asset("AAPL")
        bad = Asset("BAD")
        s_dt = datetime(2024, 1, 2, tzinfo=pytz.UTC)
        e_dt = datetime(2024, 1, 10, tzinfo=pytz.UTC)

        # 1) Empty requests -> immediate return
        ds.batch_prefetch_data([])

        # 2) Pre-mark spy as cached -> all cached branch
        ds._data_store[spy] = _make_price_df(rows=2).lazy()
        ds._prefetch_cache[(spy, s_dt.date(), e_dt.date(), "day")] = True
        ds.batch_prefetch_data([(spy, s_dt, e_dt, "day")])

        # 3) Mix of already-cached (spy), day (aapl), minute (msft), and failing (bad)
        msft = Asset("MSFT")
        calls = []

        def fake_update(asset, quote, length, timestep, start_dt=None):
            calls.append((asset.symbol, length, timestep))
            if asset == bad:
                raise RuntimeError("prefetch boom")

        monkeypatch.setattr(ds, "_update_data", fake_update)
        ds.batch_prefetch_data(
            [
                (spy, s_dt, e_dt, "day"),
                (aapl, s_dt, e_dt, "day"),
                (msft, s_dt, e_dt, "minute"),
                (bad, s_dt, e_dt, "day"),
            ]
        )

        called_syms = {c[0] for c in calls}
        assert called_syms == {"AAPL", "MSFT", "BAD"}
        assert ("AAPL", 38, "day") in calls
        assert ("MSFT", 200, "minute") in calls
        assert (aapl, s_dt.date(), e_dt.date(), "day") in ds._prefetch_cache
        assert (msft, s_dt.date(), e_dt.date(), "minute") in ds._prefetch_cache
        assert (bad, s_dt.date(), e_dt.date(), "day") not in ds._prefetch_cache
