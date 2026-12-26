"""Comprehensive offline unit tests for YahooData, AlphaVantageData, and IBKR gateways."""

from __future__ import annotations

import os
import stat
import subprocess
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import pytz

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.data_sources.alpha_vantage_data import AlphaVantageData
from lumibot.data_sources.ibkr_gateway import (
    DEFAULT_IBEAM_HOST_PORT,
    DEFAULT_IBEAM_TAG,
    IBEAM_CONTAINER_PORT,
    IBEAM_INPUTS_DIR,
    ExternalIbkrGateway,
    IBeamGateway,
    IbkrGatewayError,
    _devnull,
    _run_command,
)
from lumibot.data_sources.yahoo_data import YahooData
from lumibot.entities import Asset, Bars


def _make_yahoo_df(dates, opens=None, closes=None, include_adj=True, int64_open=False):
    n = len(dates)
    opens = opens if opens is not None else [100.0 + i for i in range(n)]
    closes = closes if closes is not None else [101.0 + i for i in range(n)]
    if int64_open:
        opens = np.array([int(x) for x in opens], dtype=np.int64)
    data = {
        "Open": opens,
        "High": [float(x) + 2.0 for x in opens],
        "Low": [float(x) - 1.0 for x in opens],
        "Close": closes,
        "Volume": [1000 * (i + 1) for i in range(n)],
        "Dividends": [0.0] * n,
        "Stock Splits": [0.0] * n,
    }
    if include_adj:
        data["Adj Close"] = closes
    return pd.DataFrame(data, index=pd.DatetimeIndex(dates))


# =============================================================================
# 1. YahooData tests (lumibot/data_sources/yahoo_data.py)
# =============================================================================


class TestYahooData:
    def test_init_defaults_and_custom_dates(self):
        ds_default = YahooData(show_progress_bar=False)
        assert ds_default.name == "yahoo"
        assert ds_default.auto_adjust is False
        assert ds_default.datetime_start is not None
        assert ds_default.datetime_end is not None

        start = datetime(2025, 1, 2)
        end = datetime(2025, 1, 20)
        ds = YahooData(auto_adjust=True, datetime_start=start, datetime_end=end, show_progress_bar=False)
        assert ds.auto_adjust is True
        assert YahooData._store_key(Asset("AAPL"), "1d") == Asset("AAPL")
        assert YahooData._store_key(Asset("AAPL"), "1m") == (Asset("AAPL"), "1m")

    def test_format_futures_and_index_symbols(self):
        ds = YahooData(datetime_start=datetime(2025, 1, 2), datetime_end=datetime(2025, 1, 20), show_progress_bar=False)

        # Futures: with $, dot exchange, =F continuous, specific contract, plain root
        assert ds._format_futures_symbol("$ES=F") == ["ES=F"]
        assert ds._format_futures_symbol("ESZ25.CME") == ["ESZ25.CME", "ES=F"]
        assert ds._format_futures_symbol("CL=F") == ["CL=F"]
        assert ds._format_futures_symbol("ESH25") == [
            "ESH25.CME", "ESH25.NYMEX", "ESH25.CBOT", "ESH25.COMEX", "ESH25.NYBOT", "ES=F", "ESH25"
        ]
        assert ds._format_futures_symbol("ES") == ["ES=F", "ES"]

        # Index: with and without ^
        assert ds._format_index_symbol("^SPX") == ["^SPX", "SPX"]
        assert ds._format_index_symbol("SPX") == ["^SPX", "SPX"]

    def test_append_data_with_and_without_adj_close(self):
        ds = YahooData(datetime_start=datetime(2025, 1, 2), datetime_end=datetime(2025, 1, 20), show_progress_bar=False)
        dates = pd.date_range("2025-01-02", periods=3, freq="D", tz=LUMIBOT_DEFAULT_PYTZ)
        aapl = Asset("AAPL")

        df1 = ds._append_data(aapl, _make_yahoo_df(dates, include_adj=True), interval="1d")
        assert "Adj Close" not in df1.columns
        assert {"open", "high", "low", "close", "volume", "dividend", "stock_splits", "price_change", "dividend_yield", "return"}.issubset(df1.columns)
        assert aapl in ds._data_store
        assert aapl in ds._data_open_values

        df2 = ds._append_data(aapl, _make_yahoo_df(dates, include_adj=False), interval="15m")
        assert (aapl, "15m") in ds._data_store
        assert len(df2) == 3

    def test_get_source_symbol_data_futures_index_retry_and_failure(self):
        start = datetime(2025, 1, 2, tzinfo=pytz.timezone("America/New_York"))
        end = datetime(2025, 1, 20, tzinfo=pytz.timezone("America/New_York"))
        ds = YahooData(datetime_start=start, datetime_end=end, show_progress_bar=False)
        dates = pd.date_range("2025-01-02", periods=5, freq="D", tz="America/New_York")
        sample = _make_yahoo_df(dates)

        # String asset + cache hit
        with patch("lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data", return_value=sample) as mock_get:
            res = ds._get_source_symbol_data("AAPL", "day")
            assert res is not None and len(res) == 5
            res_cached = ds._get_source_symbol_data(Asset("AAPL"), "day")
            assert res_cached is res
            assert mock_get.call_count == 1

        # Future asset: first candidate raises, second succeeds (logs symbol format update)
        es = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        with patch(
            "lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data",
            side_effect=[RuntimeError("no ES=F"), sample.copy()],
        ):
            res_fut = ds._get_source_symbol_data(es, "day")
            assert res_fut is not None

        # Index asset: first candidate returns empty df, second returns data
        spx = Asset("SPX", asset_type=Asset.AssetType.INDEX)
        with patch(
            "lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data",
            side_effect=[pd.DataFrame(), sample.copy()],
        ):
            res_idx = ds._get_source_symbol_data(spx, "day")
            assert res_idx is not None

        # Non-list returns from format helpers wrapped into list
        with patch.object(ds, "_format_futures_symbol", return_value="CL=F"), \
             patch("lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data", return_value=sample.copy()):
            assert ds._get_source_symbol_data(Asset("CL", asset_type=Asset.AssetType.FUTURE), "day") is not None

        with patch.object(ds, "_format_index_symbol", return_value="^DJI"), \
             patch("lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data", return_value=sample.copy()):
            assert ds._get_source_symbol_data(Asset("DJI", asset_type=Asset.AssetType.INDEX), "day") is not None

        # All attempts fail -> returns None
        with patch("lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data", return_value=None):
            assert ds._get_source_symbol_data(Asset("MISSING"), "day") is None

    def test_pull_source_symbol_bars_and_filtered_end_index(self):
        tz = pytz.timezone("America/New_York")
        start = tz.localize(datetime(2025, 1, 6, 10, 0))
        end = tz.localize(datetime(2025, 1, 20, 16, 0))
        ds = YahooData(datetime_start=start, datetime_end=end, show_progress_bar=False)
        dates = pd.date_range("2025-01-02", periods=10, freq="D", tz="America/New_York")
        aapl = Asset("AAPL")
        ds._append_data(aapl, _make_yahoo_df(dates), interval="1d")

        # Day timestep with exchange & quote warnings + integer timeshift + insufficient length warning
        bars_df = ds._pull_source_symbol_bars(
            aapl, length=10, timestep="day", timeshift=1, quote=Asset("USD"), exchange="NYSE"
        )
        assert bars_df is not None and len(bars_df) < 10

        # Empty slice (before any data) -> None
        ds._datetime = tz.localize(datetime(2024, 12, 31, 10, 0))
        assert ds._pull_source_symbol_bars(aapl, length=2, timestep="day") is None

        # Missing symbol -> None
        with patch.object(ds, "_get_source_symbol_data", return_value=None):
            assert ds._pull_source_symbol_bars(Asset("NOPE"), length=2, timestep="day") is None

        # Minute timestep + asset=None + custom asm8 / plain datetime fallback in _get_filtered_end_index
        min_dates = pd.date_range("2025-01-06 09:30", periods=5, freq="1min", tz="America/New_York")
        min_df = ds._append_data(aapl, _make_yahoo_df(min_dates), interval="1m")
        ds._datetime = tz.localize(datetime(2025, 1, 6, 9, 33))
        idx = ds._get_filtered_end_index(min_df, "minute", timeshift=timedelta(minutes=1), asset=None)
        assert idx == 2

        # Exercise `hasattr(end_filter, "to_numpy")` and `hasattr(end_filter, "asm8")` branches
        ds._datetime = pd.Timestamp("2025-01-06 09:33", tz="America/New_York")
        with patch.object(ds, "to_default_timezone", return_value=pd.Timestamp("2025-01-06 09:33", tz="America/New_York")):
            assert ds._get_filtered_end_index(min_df, "minute", asset=(aapl, "1m")) == 3

        class _Asm8Only:
            def __init__(self, ts):
                self.asm8 = ts.asm8

        with patch.object(ds, "to_default_timezone", return_value=_Asm8Only(pd.Timestamp("2025-01-06 09:33", tz="America/New_York"))):
            assert ds._get_filtered_end_index(min_df, "minute", asset=(aapl, "1m")) == 3

    def test_pull_source_bars_batch_and_parse(self):
        tz = pytz.timezone("America/New_York")
        ds = YahooData(
            datetime_start=tz.localize(datetime(2025, 1, 8, 10, 0)),
            datetime_end=tz.localize(datetime(2025, 1, 20, 16, 0)),
            show_progress_bar=False,
        )
        dates = pd.date_range("2025-01-02", periods=6, freq="D", tz="America/New_York")
        aapl = Asset("AAPL")
        msft = Asset("MSFT")
        es = Asset("ES=F", asset_type=Asset.AssetType.FUTURE)
        spx = Asset("^SPX", asset_type=Asset.AssetType.INDEX)

        # Pre-cache MSFT so only missing assets are fetched
        ds._append_data(msft, _make_yahoo_df(dates), interval="1d")

        def fake_get_symbols_data(symbols, interval="1d", auto_adjust=False):
            # Return dict including a None df and matching entries (list keys are unhashable so return str for AAPL)
            return {"AAPL": _make_yahoo_df(dates), "EMPTY": None}

        # Patch format helpers to return strings so dict keys match cleanly and all branches execute
        with patch.object(ds, "_format_futures_symbol", return_value="ES=F"), \
             patch.object(ds, "_format_index_symbol", return_value="^SPX"), \
             patch(
                 "lumibot.data_sources.yahoo_data.YahooHelper.get_symbols_data",
                 return_value={
                     "AAPL": _make_yahoo_df(dates),
                     "ES=F": _make_yahoo_df(dates),
                     "^SPX": _make_yahoo_df(dates),
                     "UNMATCHED": _make_yahoo_df(dates),
                     "SKIP": None,
                 },
             ):
            res = ds._pull_source_bars([aapl, msft, es, spx], length=3, timestep="day", quote=Asset("USD"))

        assert res[aapl] is not None and len(res[aapl]) == 3
        assert res[msft] is not None and len(res[msft]) == 3
        assert res[es] is not None and len(res[es]) == 3
        assert res[spx] is not None and len(res[spx]) == 3

        # Second call with all assets already cached (missing_assets empty, quote=None)
        with patch("lumibot.data_sources.yahoo_data.YahooHelper.get_symbols_data", side_effect=AssertionError("cached")):
            res_cached = ds._pull_source_bars([aapl, msft], length=2, timestep="day")
        assert len(res_cached[aapl]) == 2

        # Parse bars with and without quote warning
        parsed = ds._parse_source_symbol_bars(res[aapl], aapl, quote=Asset("USD"))
        assert isinstance(parsed, Bars)
        parsed_no_q = ds._parse_source_symbol_bars(res[aapl], aapl)
        assert isinstance(parsed_no_q, Bars)

    def test_get_last_price_daily_and_intraday_caches_and_edge_cases(self):
        tz = pytz.timezone("America/New_York")
        ds = YahooData(
            datetime_start=tz.localize(datetime(2025, 1, 6, 10, 0)),
            datetime_end=tz.localize(datetime(2025, 1, 20, 16, 0)),
            show_progress_bar=False,
        )
        dates = pd.date_range("2025-01-02", periods=10, freq="D", tz="America/New_York")
        aapl = Asset("AAPL")
        ds._append_data(aapl, _make_yahoo_df(dates, int64_open=True), interval="1d")

        # Default timestep is day -> uses _get_last_daily_open_price & caches per date & converts numpy.int64 -> Decimal
        p1 = ds.get_last_price(aapl, quote=Asset("USD"), exchange="NYSE")
        assert isinstance(p1, Decimal)
        # Same date hits cache
        with patch.object(ds, "_get_last_daily_open_price", side_effect=AssertionError("should use cache")):
            assert ds.get_last_price(aapl, quote=Asset("USD"), exchange="NYSE") == p1

        # Advance date -> clears cache, also test missing _data_open_values fallback and float open value
        ds._datetime = tz.localize(datetime(2025, 1, 7, 10, 0))
        del ds._data_open_values[aapl]
        p2 = ds.get_last_price(aapl, timestep="day")
        assert isinstance(p2, Decimal) and p2 == p1 + Decimal(1)

        msft = Asset("MSFT")
        ds._append_data(msft, _make_yahoo_df(dates, int64_open=False), interval="1d")
        p_float = ds._get_last_daily_open_price(msft, "day")
        assert isinstance(p_float, (float, np.floating))

        # Daily edge cases: data is None, end_idx <= 0
        with patch.object(ds, "_get_source_symbol_data", return_value=None):
            assert ds._get_last_daily_open_price(Asset("MISS"), "day") is None
        ds._datetime = tz.localize(datetime(2024, 1, 1, 10, 0))
        assert ds._get_last_daily_open_price(aapl, "day") is None

        # Intraday get_last_price: DataFrame with numpy.int64, cache hit, cache clear, float, None, dict-like df
        ds._datetime = tz.localize(datetime(2025, 1, 6, 10, 5))
        fake_bars_int64 = SimpleNamespace(df=pd.DataFrame({"open": np.array([155], dtype=np.int64)}))
        with patch.object(ds, "get_historical_prices", return_value=fake_bars_int64) as mock_hist:
            assert ds.get_last_price(aapl, timestep="minute") == Decimal(155)
            # Cache hit
            assert ds.get_last_price(aapl, timestep="minute") == Decimal(155)
            assert mock_hist.call_count == 1

        # Advance datetime -> cache cleared
        ds._datetime = tz.localize(datetime(2025, 1, 6, 10, 6))
        with patch.object(ds, "get_historical_prices", return_value=123.45):
            assert ds.get_last_price(aapl, timestep="minute") == 123.45

        ds._datetime = tz.localize(datetime(2025, 1, 6, 10, 7))
        with patch.object(ds, "get_historical_prices", return_value=None):
            assert ds.get_last_price(aapl, timestep="minute") is None

        ds._datetime = tz.localize(datetime(2025, 1, 6, 10, 8))
        fake_bars_dict = SimpleNamespace(df={"open": [222.5]})
        with patch.object(ds, "get_historical_prices", return_value=fake_bars_dict):
            assert ds.get_last_price(aapl, timestep="minute") == 222.5

    def test_get_chains_strikes_and_get_historical_prices(self):
        tz = pytz.timezone("America/New_York")
        ds = YahooData(
            datetime_start=tz.localize(datetime(2025, 1, 6, 10, 0)),
            datetime_end=tz.localize(datetime(2025, 1, 20, 16, 0)),
            show_progress_bar=False,
        )
        with pytest.raises(NotImplementedError):
            ds.get_chains(Asset("AAPL"))
        with pytest.raises(NotImplementedError):
            ds.get_strikes(Asset("AAPL"))

        dates = pd.date_range("2025-01-02", periods=6, freq="D", tz="America/New_York")
        df = _make_yahoo_df(dates)

        with patch("lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data", return_value=df.copy()):
            # Empty timestep defaults to self.get_timestep()
            bars_default_ts = ds.get_historical_prices("AAPL", 2)
            assert isinstance(bars_default_ts, Bars)
            assert len(bars_default_ts.df) == 2

            # Asset object + explicit timestep
            bars_stk = ds.get_historical_prices(Asset("AAPL"), 2, timestep="day")
            assert isinstance(bars_stk, Bars)
            assert len(bars_stk.df) == 2

        # Float and None passthrough
        with patch.object(ds, "_pull_source_symbol_bars", return_value=42.0):
            assert ds.get_historical_prices("AAPL", 1, timestep="day") == 42.0
        with patch.object(ds, "_pull_source_symbol_bars", return_value=None):
            assert ds.get_historical_prices("AAPL", 1, timestep="day") is None

    @pytest.mark.xfail(
        strict=True,
        reason="Known YahooData defect: string futures symbol passes invalid asset_type='futures' to Asset.",
    )
    def test_yahoo_historical_prices_futures_string_returns_bars(self):
        tz = pytz.timezone("America/New_York")
        ds = YahooData(
            datetime_start=tz.localize(datetime(2025, 1, 6, 10, 0)),
            datetime_end=tz.localize(datetime(2025, 1, 20, 16, 0)),
            show_progress_bar=False,
        )
        dates = pd.date_range("2025-01-02", periods=6, freq="D", tz="America/New_York")
        df = _make_yahoo_df(dates)
        with patch("lumibot.data_sources.yahoo_data.YahooHelper.get_symbol_data", return_value=df.copy()):
            bars = ds.get_historical_prices("ESZ25.CME", 2)
        assert isinstance(bars, Bars)
        assert len(bars.df) == 2


# =============================================================================
# 2. AlphaVantageData tests (lumibot/data_sources/alpha_vantage_data.py)
# =============================================================================


class _ConcreteAlphaVantageData(AlphaVantageData):
    """Concrete subclass so tests can exercise AlphaVantageData despite missing ABC methods."""

    def get_historical_prices(self, asset, length, timestep="", timeshift=None, quote=None, exchange=None, include_after_hours=True):
        raw = self._pull_source_symbol_bars(asset, length, timestep=timestep or self.MIN_TIMESTEP, timeshift=timeshift, quote=quote, exchange=exchange)
        return self._parse_source_symbol_bars(raw, asset, quote=quote, length=length)

    def get_last_price(self, asset, quote=None, exchange=None):
        return None


class TestAlphaVantageData:
    def test_abstract_instantiation_init_append_data_and_get_chains(self):
        cfg = SimpleNamespace(API_KEY="DEMO_KEY")
        # Direct instantiation fails because AlphaVantageData omits DataSource abstract methods
        with pytest.raises(TypeError, match="abstract"):
            AlphaVantageData(config=cfg)

        ds = _ConcreteAlphaVantageData(config=cfg, auto_adjust=False)
        assert ds.name == "alpha vantage"
        assert ds.auto_adjust is False

        raw = pd.DataFrame(
            {
                "1. open": [10.0],
                "2. high": [12.0],
                "3. low": [9.0],
                "4. close": [11.0],
                "5. volume": [500],
            }
        )
        renamed = ds._append_data(Asset("AAPL"), raw)
        assert list(renamed.columns) == ["open", "high", "low", "close", "volume"]

        with pytest.raises(NotImplementedError):
            ds.get_chains(Asset("AAPL"))

    def test_pull_from_fresh_csv_timestamp_and_time_columns_and_cache(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        cfg = SimpleNamespace(API_KEY="TEST_KEY")
        ds = _ConcreteAlphaVantageData(config=cfg)
        ds._datetime = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 6, 10, 15, 0))

        # Fresh CSV with 'timestamp' column (daily)
        csv_day = tmp_path / "AAPL_day.csv"
        pd.DataFrame(
            {
                "timestamp": ["2025-06-08", "2025-06-09", "2025-06-10", "2025-06-11"],
                "open": [100.0, 101.0, 102.0, 103.0],
                "high": [101.0, 102.0, 103.0, 104.0],
                "low": [99.0, 100.0, 101.0, 102.0],
                "close": [100.5, 101.5, 102.5, 103.5],
                "volume": [100, 200, 300, 400],
            }
        ).to_csv(csv_day, index=False)

        aapl = Asset("AAPL")
        res = ds._pull_source_symbol_bars(aapl, length=2, timestep="day", exchange="NASDAQ")
        assert len(res) == 2
        assert list(res["close"]) == [101.5, 102.5]

        # Second call served from _data_store even if file is deleted
        csv_day.unlink()
        res_cached = ds._pull_source_symbol_bars(aapl, length=2, timestep="day")
        assert list(res_cached["close"]) == [101.5, 102.5]

        # Fresh CSV with 'time' column (minute)
        csv_min = tmp_path / "MSFT_minute.csv"
        pd.DataFrame(
            {
                "time": ["2025-06-10 14:58:00", "2025-06-10 14:59:00", "2025-06-10 15:00:00"],
                "open": [400.0, 401.0, 402.0],
                "high": [401.0, 402.0, 403.0],
                "low": [399.0, 400.0, 401.0],
                "close": [400.5, 401.5, 402.5],
                "volume": [10, 20, 30],
            }
        ).to_csv(csv_min, index=False)

        msft = Asset("MSFT")
        res_min = ds._pull_source_symbol_bars(msft, length=2, timestep="minute")
        assert len(res_min) == 2
        assert list(res_min["close"]) == [401.5, 402.5]

        # Fresh CSV with neither 'timestamp' nor 'time' column (fallback branch)
        csv_other = tmp_path / "NVDA_day.csv"
        pd.DataFrame(
            {
                "open": [10.0, 11.0],
                "high": [12.0, 13.0],
                "low": [9.0, 10.0],
                "close": [11.0, 12.0],
                "volume": [5, 6],
            },
            index=pd.Index(["2025-06-09", "2025-06-10"]),
        ).to_csv(csv_other)
        nvda = Asset("NVDA")
        with patch("lumibot.data_sources.alpha_vantage_data.pd.read_csv", return_value=pd.DataFrame(
            {"open": [10.0], "high": [11.0], "low": [9.0], "close": [10.5], "volume": [1]},
            index=pd.Index(["2025-06-09"]),
        )):
            res_other = ds._pull_source_symbol_bars(nvda, length=1, timestep="day")
            assert len(res_other) == 1

    def test_download_daily_and_minute_and_stale_csv_and_batch(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        cfg = SimpleNamespace(API_KEY="KEY123")
        ds = _ConcreteAlphaVantageData(config=cfg)
        ds._datetime = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 6, 10, 15, 0))

        # Stale CSV triggers fresh download for day
        stale_file = tmp_path / "SPY_day.csv"
        stale_file.write_text("stale")
        old_ts = (datetime.now() - timedelta(days=5)).timestamp()
        os.utime(stale_file, (old_ts, old_ts))

        downloaded_day = pd.DataFrame(
            {
                "timestamp": ["2025-06-09", "2025-06-10"],
                "open": [500.0, 502.0],
                "high": [503.0, 505.0],
                "low": [499.0, 501.0],
                "close": [501.0, 504.0],
                "volume": [1000, 2000],
            }
        )
        urls_called = []

        def fake_read_csv(url_or_path):
            urls_called.append(str(url_or_path))
            return downloaded_day.copy()

        spy = Asset("SPY")
        with patch("lumibot.data_sources.alpha_vantage_data.pd.read_csv", side_effect=fake_read_csv):
            df_spy = ds._pull_source_symbol_bars(spy, length=2, timestep="day")
        assert len(df_spy) == 2
        assert "TIME_SERIES_DAILY_ADJUSTED" in urls_called[0]
        assert "apikey=KEY123" in urls_called[0]

        # Download minute (24 slices, time.sleep mocked)
        slice_urls = []

        def fake_read_csv_min(url_or_path):
            slice_urls.append(str(url_or_path))
            return pd.DataFrame(
                {"open": [50.0], "high": [51.0], "low": [49.0], "close": [50.5], "volume": [100]},
                index=pd.Index(["2025-06-10 14:55:00"]),
            )

        qqq = Asset("QQQ")
        with patch("lumibot.data_sources.alpha_vantage_data.pd.read_csv", side_effect=fake_read_csv_min), \
             patch("lumibot.data_sources.alpha_vantage_data.time.sleep") as mock_sleep:
            df_qqq = ds._pull_source_symbol_bars(qqq, length=3, timestep="minute")
        assert len(slice_urls) == 24
        assert "slice=year1month1" in slice_urls[0]
        assert "slice=year2month12" in slice_urls[-1]
        assert mock_sleep.call_count == 24
        assert (tmp_path / "QQQ_minute.csv").exists()
        assert len(df_qqq) == 3

        # _pull_source_bars and _parse_source_symbol_bars
        batch = ds._pull_source_bars([spy, qqq], length=2, timestep="day")
        assert set(batch.keys()) == {spy, qqq}
        bars = ds._parse_source_symbol_bars(df_spy, spy)
        assert isinstance(bars, Bars)
        assert bars.source == "ALPHA_VANTAGE"

        # Unsupported timestep without cache leaves data=None -> AttributeError
        with pytest.raises(AttributeError):
            ds._pull_source_symbol_bars(Asset("UNSUP"), length=2, timestep="hour")


# =============================================================================
# 3. IBKR Gateway tests (lumibot/data_sources/ibkr_gateway.py)
# =============================================================================


class TestIbkrGateway:
    def test_external_gateway(self):
        gw = ExternalIbkrGateway("  https://localhost:5000/v1/api/  ")
        assert gw.base_url == "https://localhost:5000/v1/api"
        assert gw.start() is None
        assert gw.stop() is None

        for bad in ("", "   ", None):
            with pytest.raises(ValueError, match="requires a base URL"):
                ExternalIbkrGateway(bad)  # type: ignore[arg-type]

    def test_module_subprocess_helpers(self):
        assert _devnull() == subprocess.DEVNULL
        sentinel = SimpleNamespace(returncode=0)
        with patch("subprocess.run", return_value=sentinel) as mock_run:
            assert _run_command(["echo", "hi"], check=False) is sentinel
            mock_run.assert_called_once_with(["echo", "hi"], check=False)

    def test_ibeam_init_validation_and_sanitization(self):
        # Missing credentials
        with pytest.raises(ValueError, match="username and password"):
            IBeamGateway(username="  ", password="secret", conf_text="a: 1")
        with pytest.raises(ValueError, match="username and password"):
            IBeamGateway(username="user", password="", conf_text="a: 1")

        # Invalid ports
        with pytest.raises(ValueError, match="must be an integer"):
            IBeamGateway(username="u", password="p", conf_text="", host_port="bad")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="between 1 and 65535"):
            IBeamGateway(username="u", password="p", conf_text="", host_port=0)
        with pytest.raises(ValueError, match="between 1 and 65535"):
            IBeamGateway(username="u", password="p", conf_text="", host_port=70000)

        # Invalid docker tag
        with pytest.raises(ValueError, match="IBEAM_DOCKER_TAG"):
            IBeamGateway(username="u", password="p", conf_text="", image_tag="0.5;rm -rf /")
        with pytest.raises(ValueError, match="IBEAM_DOCKER_TAG"):
            IBeamGateway(username="u", password="p", conf_text="", image_tag="")

        # Invalid instance_id (no alphanumeric after strip)
        with pytest.raises(ValueError, match="instance id"):
            IBeamGateway(username="u", password="p", conf_text="", instance_id="---...___")

        # Non-positive timeouts
        with pytest.raises(ValueError, match="timeouts must be positive"):
            IBeamGateway(username="u", password="p", conf_text="", docker_probe_timeout=0)
        with pytest.raises(ValueError, match="timeouts must be positive"):
            IBeamGateway(username="u", password="p", conf_text="", docker_pull_timeout=-1)

        # Valid sanitization, truncation to 48 chars, default UUID instance id
        gw_san = IBeamGateway(
            username="alice",
            password="pw",
            conf_text="listenPort: 4234\n",
            host_port=5555,
            paper=False,
            image_tag="0.5.13-rc1",
            instance_id=" My/Very Long Instance ID " + ("x" * 60),
        )
        assert len(gw_san.instance_id) == 48
        assert gw_san.container_name == f"lumibot-client-portal-{gw_san.instance_id}"
        assert gw_san.image == "voyz/ibeam:0.5.13-rc1"
        assert gw_san.base_url == "https://localhost:5555/v1/api"
        env_live = gw_san._child_environment()
        assert env_live["IBEAM_USE_PAPER_ACCOUNT"] == "false"
        assert env_live["IBEAM_ACCOUNT"] == "alice"
        assert env_live["IBEAM_PASSWORD"] == "pw"
        assert env_live["IBEAM_GATEWAY_BASE_URL"] == f"https://localhost:{IBEAM_CONTAINER_PORT}"
        assert env_live["IBEAM_INPUTS_DIR"] == IBEAM_INPUTS_DIR

        gw_def = IBeamGateway(username="bob", password="pw", conf_text="x: 1")
        assert gw_def.host_port == DEFAULT_IBEAM_HOST_PORT
        assert gw_def.image_tag == DEFAULT_IBEAM_TAG
        assert len(gw_def.instance_id) == 10
        assert gw_def._child_environment()["IBEAM_USE_PAPER_ACCOUNT"] == "true"
        assert IBeamGateway._returncode(object()) == 1

    def test_ibeam_start_idempotent_pull_fallback_and_stop(self):
        calls = []

        def fake_runner(command, **kwargs):
            calls.append((command, kwargs))
            # Simulate docker pull failing (local image still cached) while all other calls succeed
            if command[:2] == ["docker", "pull"]:
                return SimpleNamespace(returncode=1)
            return SimpleNamespace(returncode=0)

        gw = IBeamGateway(
            username="trader",
            password="super-secret-password",
            conf_text="listenPort: 4234\n",
            host_port=4999,
            paper=True,
            instance_id="test-01",
            runner=fake_runner,
        )
        try:
            gw.start()
            assert gw._container_started is True
            assert gw._conf_path is not None and gw._conf_path.exists()
            mode = stat.S_IMODE(gw._conf_path.stat().st_mode)
            assert mode == 0o600
            assert gw._conf_path.read_text(encoding="utf-8") == "listenPort: 4234\n"

            # Verify docker run command does NOT leak password in argv, uses env forwarding & loopback port
            run_cmd, run_kwargs = calls[3]
            assert run_cmd[:3] == ["docker", "run", "-d"]
            assert "super-secret-password" not in " ".join(run_cmd)
            assert f"127.0.0.1:4999:{IBEAM_CONTAINER_PORT}" in run_cmd
            assert run_kwargs["env"]["IBEAM_PASSWORD"] == "super-secret-password"

            # Second start() is a no-op
            gw.start()
            assert len(calls) == 4

            conf_path_before_stop = gw._conf_path
            gw.stop()
            assert gw._container_started is False
            assert gw._conf_path is None
            assert not conf_path_before_stop.exists()
            assert calls[-1][0] == ["docker", "rm", "-f", "lumibot-client-portal-test-01"]

            # Calling stop() again does not invoke docker rm
            gw.stop()
            assert len(calls) == 5
        finally:
            gw._remove_conf()

    def test_ibeam_start_and_stop_error_paths(self):
        # 1. docker --version fails
        gw1 = IBeamGateway(
            username="u", password="p", conf_text="x: 1",
            runner=lambda cmd, **kw: SimpleNamespace(returncode=1),
        )
        with pytest.raises(IbkrGatewayError, match="Docker is required"):
            gw1.start()

        # 2. docker ps fails
        def fail_ps(cmd, **kw):
            return SimpleNamespace(returncode=1 if cmd[:2] == ["docker", "ps"] else 0)

        gw2 = IBeamGateway(username="u", password="p", conf_text="x: 1", runner=fail_ps)
        with pytest.raises(IbkrGatewayError, match="Docker daemon is not available"):
            gw2.start()

        # 3. docker run returns non-zero -> removes conf file and raises
        def fail_run(cmd, **kw):
            return SimpleNamespace(returncode=1 if cmd[:2] == ["docker", "run"] else 0)

        gw3 = IBeamGateway(username="u", password="p", conf_text="x: 1", instance_id="failrun", runner=fail_run)
        with pytest.raises(IbkrGatewayError, match="failed to start for instance failrun"):
            gw3.start()
        assert gw3._conf_path is None
        assert gw3._container_started is False

        # 4. docker run times out -> removes conf file and raises IbkrGatewayError
        def timeout_run(cmd, **kw):
            if cmd[:2] == ["docker", "run"]:
                raise subprocess.TimeoutExpired(cmd=cmd, timeout=5)
            return SimpleNamespace(returncode=0)

        gw4 = IBeamGateway(username="u", password="p", conf_text="x: 1", runner=timeout_run)
        with pytest.raises(IbkrGatewayError, match="Timed out while starting the IBeam container"):
            gw4.start()
        assert gw4._conf_path is None

        # 5. stop() removes conf file even if docker rm times out
        def timeout_rm(cmd, **kw):
            if cmd[:2] == ["docker", "rm"]:
                raise subprocess.TimeoutExpired(cmd=cmd, timeout=5)
            return SimpleNamespace(returncode=0)

        gw5 = IBeamGateway(username="u", password="p", conf_text="x: 1", runner=timeout_rm)
        gw5.start()
        conf_path = gw5._conf_path
        assert conf_path is not None and conf_path.exists()
        with pytest.raises(IbkrGatewayError, match="Timed out while stopping the IBeam container"):
            gw5.stop()
        assert gw5._conf_path is None
        assert not conf_path.exists()
