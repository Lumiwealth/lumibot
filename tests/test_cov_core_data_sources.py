import csv
import datetime as dt
from collections import OrderedDict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import polars as pl
import pytest
import pytz

from lumibot.data_sources import data_source as ds_mod
from lumibot.data_sources.data_source import (
    DataSource,
    MultiAssetBarsResult,
    _black_scholes,
    _create_options_symbol,
    _dead_ref,
    _frame_prices_are_split_adjusted_uncached,
    _greeks_cache_key,
    _normalized_data_error,
    _split_frame_facts,
    _weak_or_none,
)
from lumibot.data_sources.data_source_backtesting import DataSourceBacktesting
from lumibot.data_sources.exceptions import (
    InvalidBars,
    NoDataFound,
    UnavailabeTimestep,
    UnsupportedAsset,
)
from lumibot.data_sources.pandas_data import PandasData
from lumibot.data_sources.polars_data import PolarsData
from lumibot.entities import Asset, AssetsMapping, Bars, Data, Quote
from lumibot.entities.contract import ContractSpec
from lumibot.entities.data_polars import DataPolars

NY_TZ = pytz.timezone("America/New_York")


@dataclass(frozen=True)
class _NamedKey:
    name: str
    symbol: str
    asset_type: str


# ---------------------------------------------------------------------------
# Concrete test helpers
# ---------------------------------------------------------------------------


class DummyDataSource(DataSource):
    SOURCE = "DUMMY"
    MIN_TIMESTEP = "minute"
    TIMESTEP_MAPPING = [
        {"timestep": "minute", "representations": ["1Min", "minute", "1m"]},
        {"timestep": "hour", "representations": ["1H", "hour"]},
        {"timestep": "day", "representations": ["1D", "day"]},
    ]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._chains_map = {}
        self._prices_map = {}
        self._bars_map = {}
        self._quotes_map = {}
        self._fixed_dt = None

    def get_datetime(self, adjust_for_delay=False):
        if self._fixed_dt is not None:
            return self._fixed_dt
        return super().get_datetime(adjust_for_delay=adjust_for_delay)

    def get_chains(self, asset, quote=None):
        return self._chains_map.get(asset.symbol, {"Multiplier": 100, "Chains": {}})

    def get_historical_prices(
        self,
        asset,
        length,
        timestep="",
        timeshift=None,
        quote=None,
        exchange=None,
        include_after_hours=True,
        **kwargs,
    ):
        val = self._bars_map.get((asset, quote), self._bars_map.get(asset))
        if isinstance(val, Exception):
            raise val
        if callable(val):
            return val(asset, length, timestep, timeshift, quote, exchange)
        return val

    def get_last_price(self, asset, quote=None, exchange=None):
        val = self._prices_map.get(asset)
        if callable(val):
            return val(asset)
        return val

    def _parse_source_symbol_bars(self, data, asset, quote=None):
        return Bars(data, self.SOURCE, asset, quote=quote, raw=data)


class DummyBacktestSource(DataSourceBacktesting):
    SOURCE = "DUMMY_BT"
    TIMESTEP_MAPPING = [
        {"timestep": "day", "representations": ["1D", "day"]},
        {"timestep": "minute", "representations": ["1M", "minute"]},
    ]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._hist_bars = None
        self._last_price_val = None

    def get_chains(self, asset, quote=None):
        return {}

    def get_historical_prices(
        self,
        asset,
        length,
        timestep="",
        timeshift=None,
        quote=None,
        exchange=None,
        include_after_hours=True,
        **kwargs,
    ):
        return self._hist_bars

    def get_last_price(self, asset, quote=None, exchange=None):
        return self._last_price_val


def _make_ohlcv_df(start="2024-01-02 09:30:00", periods=10, freq="1min", tz="America/New_York", base_price=100.0):
    idx = pd.date_range(start=start, periods=periods, freq=freq, tz=tz)
    return pd.DataFrame(
        {
            "open": [base_price + i for i in range(periods)],
            "high": [base_price + i + 1.0 for i in range(periods)],
            "low": [base_price + i - 1.0 for i in range(periods)],
            "close": [base_price + i + 0.5 for i in range(periods)],
            "volume": [1000 + 10 * i for i in range(periods)],
        },
        index=idx,
    )


def _make_polars_df(start="2024-01-02 09:30:00", periods=120, freq="1min", tz="America/New_York", base_price=100.0):
    pdf = _make_ohlcv_df(start=start, periods=periods, freq=freq, tz=tz, base_price=base_price).reset_index()
    pdf = pdf.rename(columns={"index": "datetime"})
    pdf["volume"] = pdf["volume"].astype(float)
    return pl.from_pandas(pdf)


# ===========================================================================
# 1. exceptions.py
# ===========================================================================


class TestExceptions:
    def test_exception_classes_and_messages(self):
        err_invalid = InvalidBars("bad bar")
        assert isinstance(err_invalid, ValueError)
        assert str(err_invalid) == "bad bar"

        err_unsupported = UnsupportedAsset("no options")
        assert isinstance(err_unsupported, ValueError)
        assert str(err_unsupported) == "no options"

        err_no_data = NoDataFound("ALPACA", "AAPL")
        assert isinstance(err_no_data, Exception)
        assert "ALPACA did not return data for symbol AAPL." in str(err_no_data)

        err_ts = UnavailabeTimestep("YAHOO", "3tick")
        assert isinstance(err_ts, Exception)
        assert "YAHOO data source does not have data with '3tick' timestep" == str(err_ts)


# ===========================================================================
# 2. data_source.py
# ===========================================================================


class TestDataSourceCore:
    def test_module_helpers(self):
        opt_sym = _create_options_symbol("AAPL", date(2025, 1, 17), "CALL", 150.0)
        assert isinstance(opt_sym, str) and "AAPL" in opt_sym

        # Exercise _black_scholes both cold and cached
        orig_bs = ds_mod._BLACK_SCHOLES_MOD
        try:
            ds_mod._BLACK_SCHOLES_MOD = None
            bs1 = _black_scholes()
            bs2 = _black_scholes()
            assert bs1 is bs2
        finally:
            ds_mod._BLACK_SCHOLES_MOD = orig_bs

        res_default = MultiAssetBarsResult({"a": 1})
        assert res_default["a"] == 1
        assert res_default.errors == {}

        res_with_err = MultiAssetBarsResult({"a": None}, errors={"a": {"category": "unavailable"}})
        assert res_with_err.errors == {"a": {"category": "unavailable"}}

        norm_ni = _normalized_data_error(NotImplementedError("nope"))
        assert norm_ni == {
            "category": "unsupported",
            "errorType": "unsupported_operation",
            "retryable": False,
        }
        norm_other = _normalized_data_error(RuntimeError("boom"))
        assert norm_other == {
            "category": "unavailable",
            "errorType": "data_unavailable",
            "retryable": True,
        }

        opt = Asset("AAPL", asset_type="option", expiration=date(2025, 1, 17), strike=150, right="CALL")
        now = NY_TZ.localize(datetime(2024, 6, 1, 10, 0))
        key = _greeks_cache_key(opt, 5.5, 152.0, 0.05, now)
        assert key == ("AAPL", 150.0, "CALL", date(2025, 1, 17), 5.5, 152.0, 0.05, now)

    def test_init_delay_env_tz_and_thread_pool(self, monkeypatch):
        # Default (no env var)
        monkeypatch.delenv("DATA_SOURCE_DELAY", raising=False)
        ds = DummyDataSource()
        assert ds._delay == timedelta(minutes=0)
        # Cached _delay access
        assert ds._delay == timedelta(minutes=0)
        # Setter overrides _delay_minutes
        ds._delay = timedelta(minutes=7)
        assert ds._delay == timedelta(minutes=7)
        assert ds._delay_minutes is None

        # Valid env var
        monkeypatch.setenv("DATA_SOURCE_DELAY", "15")
        ds_env = DummyDataSource()
        assert ds_env._delay == timedelta(minutes=15)

        # Invalid env var -> ignored, _delay_minutes stays None
        monkeypatch.setenv("DATA_SOURCE_DELAY", "not_an_int")
        ds_bad = DummyDataSource()
        assert ds_bad._delay is None

        # Explicit delay overrides env
        ds_explicit = DummyDataSource(delay=5, max_workers=3, cache_dividends=False)
        assert ds_explicit._delay == timedelta(minutes=5)
        assert ds_explicit._thread_pool_max_workers == 3
        assert ds_explicit._dividend_cache_enabled is False

        # tzinfo lazy load (with _load) & setter
        assert ds.tzinfo is not None
        ds.tzinfo = timezone.utc
        assert ds.tzinfo == timezone.utc

        # Subclass where DEFAULT_PYTZ does NOT have _load
        class PlainTzSource(DummyDataSource):
            DEFAULT_PYTZ = pytz.UTC

        ds_plain = PlainTzSource()
        assert ds_plain.tzinfo == pytz.UTC

        # Thread pool creation, reuse, and shutdown (both active and already None)
        ds.shutdown()  # no-op when None
        pool1 = ds._get_or_create_thread_pool()
        pool2 = ds._get_or_create_thread_pool()
        assert pool1 is pool2
        ds.shutdown()
        assert ds._thread_pool is None

        # Abstract methods cannot be instantiated directly
        with pytest.raises(TypeError):
            DataSource()
        # Invoke abstract stubs via super to verify pass paths
        assert DataSource.get_chains(ds, Asset("AAPL")) is None
        assert DataSource.get_historical_prices(ds, Asset("AAPL"), 1) is None
        assert DataSource.get_last_price(ds, Asset("AAPL")) is None

    def test_datetime_helpers_and_dst_localization(self):
        ds = DummyDataSource(delay=15)
        t_no_delay = ds.get_datetime(adjust_for_delay=False)
        t_delayed = ds.get_datetime(adjust_for_delay=True)
        assert 14 * 60 <= (t_no_delay - t_delayed).total_seconds() <= 16 * 60

        ds._fixed_dt = NY_TZ.localize(datetime(2024, 6, 15, 11, 23, 45, 123456))
        assert ds.get_timestamp() == ds._fixed_dt.timestamp()
        assert ds.get_round_minute() == NY_TZ.localize(datetime(2024, 6, 15, 11, 23, 0, 0))
        assert ds.get_round_minute(timeshift=5) == NY_TZ.localize(datetime(2024, 6, 15, 11, 18, 0, 0))
        assert ds.get_last_minute() == NY_TZ.localize(datetime(2024, 6, 15, 11, 22, 0, 0))
        assert ds.get_round_day() == NY_TZ.localize(datetime(2024, 6, 15, 0, 0, 0, 0))
        assert ds.get_round_day(timeshift=2) == NY_TZ.localize(datetime(2024, 6, 13, 0, 0, 0, 0))
        assert ds.get_last_day() == NY_TZ.localize(datetime(2024, 6, 14, 0, 0, 0, 0))

        # get_datetime_range minute & day with/without timeshift
        s_min, e_min = ds.get_datetime_range(10, timestep="minute")
        assert e_min - s_min == timedelta(minutes=10)
        s_day, e_day = ds.get_datetime_range(5, timestep="day", timeshift=timedelta(days=2))
        assert e_day - s_day == timedelta(days=5)
        assert e_day == ds.get_last_day() - timedelta(days=2)

        # localize_datetime: aware -> converted to default tz
        utc_dt = datetime(2024, 6, 15, 15, 0, tzinfo=timezone.utc)
        loc_aware = ds.localize_datetime(utc_dt)
        assert loc_aware.tzinfo.zone == "America/New_York"

        # localize_datetime: naive normal
        loc_naive = ds.localize_datetime(datetime(2024, 6, 15, 10, 0))
        assert loc_naive.tzinfo is not None

        # localize_datetime: DST AmbiguousTimeError (Nov 3, 2024 01:30 EDT/EST) -> takes earlier is_dst=True (EDT, -4)
        ambig = ds.localize_datetime(datetime(2024, 11, 3, 1, 30))
        assert ambig.utcoffset() == timedelta(hours=-4)

        # localize_datetime: DST NonExistentTimeError (Mar 10, 2024 02:30) -> shifts forward
        nonexist = ds.localize_datetime(datetime(2024, 3, 10, 2, 30))
        assert nonexist.hour == 3 and nonexist.minute == 30

        # localize_datetime: tz without .localize (stdlib timezone.utc)
        ds.tzinfo = timezone.utc
        loc_stdlib = ds.localize_datetime(datetime(2024, 6, 15, 10, 0))
        assert loc_stdlib.tzinfo == timezone.utc

        # get_timestep default vs explicit
        assert ds.get_timestep() == "minute"
        ds._timestep = "day"
        assert ds.get_timestep() == "day"

    def test_convert_timestep_and_parse_source_timestep(self, monkeypatch):
        cases = [
            ("30S", timedelta(seconds=30), "second"),
            ("5Min", timedelta(minutes=5), "minute"),
            ("5T", timedelta(minutes=5), "minute"),
            ("minute", timedelta(minutes=1), "minute"),
            ("2hour", timedelta(hours=2), "hour"),
            ("1Day", timedelta(days=1), "day"),
            ("2week", timedelta(weeks=2), "week"),
            ("3month", timedelta(days=90), "month"),
        ]
        for raw, exp_td, exp_unit in cases:
            td, unit = DataSource.convert_timestep_str_to_timedelta(raw)
            assert td == exp_td and unit == exp_unit

        with pytest.raises(ValueError, match="Unknown timestep"):
            DataSource.convert_timestep_str_to_timedelta("nonsense_step")

        import lumibot.tools.helpers as helpers_mod

        with patch.object(helpers_mod, "parse_canonical_timestep", return_value=(1, "century")):
            with pytest.raises(ValueError, match="Unknown unit"):
                DataSource.convert_timestep_str_to_timedelta("1century")

        ds = DummyDataSource()
        assert ds._parse_source_timestep("1Min") == "minute"
        assert ds._parse_source_timestep("minute") == "minute"
        assert ds._parse_source_timestep("1Day") == "day"
        assert ds._parse_source_timestep("day", reverse=True) == "1D"
        assert ds._parse_source_timestep("1H", reverse=True) == "1H"
        with pytest.raises(UnavailabeTimestep):
            ds._parse_source_timestep("5tick")
        with pytest.raises(UnavailabeTimestep):
            ds._parse_source_timestep("5tick", reverse=True)

        # _parse_source_bars
        a1 = Asset("AAPL")
        a2 = Asset("MSFT")
        a3 = Asset("GOOG")
        df = _make_ohlcv_df(periods=3)
        parsed = ds._parse_source_bars({a1: None, a2: 123.45, a3: df})
        assert parsed[a1] is None
        assert parsed[a2] == 123.45
        assert isinstance(parsed[a3], Bars)

    def test_get_bars_parallel_dedup_tuples_errors_and_sleep(self, monkeypatch):
        ds = DummyDataSource(max_workers=2)
        try:
            with pytest.raises(ValueError, match="positive"):
                ds.get_bars(["AAPL"], 5, chunk_size=0)
            with pytest.raises(ValueError, match="positive"):
                ds.get_bars(["AAPL"], 5, max_workers=0)

            df = _make_ohlcv_df(periods=3)
            aapl = Asset("AAPL")
            msft = Asset("MSFT")
            btc = Asset("BTC", asset_type="crypto")
            usd = Asset("USD", asset_type="forex")
            bad_ni = Asset("BADNI")
            bad_err = Asset("BADERR")

            class NoSymbolObj:
                pass

            no_sym = NoSymbolObj()

            ds._bars_map[aapl] = Bars(df, "DUMMY", aapl)
            ds._bars_map[msft] = Bars(df, "DUMMY", msft)
            ds._bars_map[(btc, usd)] = Bars(df, "DUMMY", btc, quote=usd)
            ds._bars_map[bad_ni] = NotImplementedError("unsupported")
            ds._bars_map[bad_err] = RuntimeError("timeout")
            ds._bars_map[no_sym] = RuntimeError("no symbol")

            sleeps = []
            monkeypatch.setattr(ds_mod.time, "sleep", lambda s: sleeps.append(s))

            # Single non-list string asset -> wrapped in list & converted to Asset
            single_res = ds.get_bars("AAPL", 3, sleep_time=0.01)
            assert isinstance(single_res, MultiAssetBarsResult)
            assert single_res[aapl] is not None
            assert sleeps == [0.01]

            # Multi-asset with duplicates, tuple, errors, and > worker_count*chunk_size chunks
            multi = ds.get_bars(
                ["AAPL", aapl, msft, (btc, usd), bad_ni, bad_err, no_sym],
                length=3,
                chunk_size=1,
                max_workers=2,
                sleep_time=None,  # non-backtest -> 0.1
            )
            assert len(multi) == 6
            assert multi[aapl] is not None
            assert multi[msft] is not None
            assert multi[(btc, usd)] is not None
            assert multi[bad_ni] is None
            assert multi.errors[bad_ni]["category"] == "unsupported"
            assert multi[bad_err] is None
            assert multi.errors[bad_err]["category"] == "unavailable"
            assert multi[no_sym] is None
            assert multi.errors[no_sym]["retryable"] is True
            assert 0.1 in sleeps

            # Backtesting mode uses effective_sleep_time=0.0
            sleeps.clear()
            ds.IS_BACKTESTING_DATA_SOURCE = True
            bt_res = ds.get_bars([aapl], 3)
            assert bt_res[aapl] is not None
            assert sleeps == []
        finally:
            ds.shutdown()

    def test_get_last_prices_and_prediction_market_defaults(self):
        ds = DummyDataSource()
        aapl = Asset("AAPL")
        ds._prices_map[aapl] = 155.25

        mapping = ds.get_last_prices([aapl])
        assert isinstance(mapping, AssetsMapping)
        assert mapping[aapl] == 155.25

        ds.SOURCE = "CCXT"
        raw_dict = ds.get_last_prices([aapl])
        assert type(raw_dict) is dict
        assert raw_dict[aapl] == 155.25

        # Prediction market no-op defaults
        assert ds.search_markets("election") == []
        assert ds.get_event("evt-1") == {}
        assert ds.get_market_metadata("mkt") == {}
        assert ds.get_market_rules("mkt") == {}
        assert ds.get_resolution_status("mkt") == {
            "status": "unsupported",
            "resolved": None,
            "winner": None,
            "raw": None,
        }
        assert ds.get_recent_trades("mkt") == []
        assert ds.get_open_interest("mkt") is None
        assert ds.get_holders("mkt") == []

        # Default get_quote raises NotImplementedError -> get_spread/get_midpoint return None
        with pytest.raises(NotImplementedError):
            ds.get_quote(aapl)
        assert ds.get_spread(aapl) is None
        assert ds.get_midpoint(aapl) is None

        # When get_quote is None on instance
        ds.get_quote = None
        assert ds.get_spread(aapl) is None
        assert ds.get_midpoint(aapl) is None

        # With valid Quote objects covering all branches of get_spread and get_midpoint
        ds.get_quote = lambda asset, quote=None, exchange=None: SimpleNamespace(
            bid=100.0, ask=101.0, mid_price=100.5, price=100.25
        )
        assert ds.get_spread(aapl) == 1.0
        assert ds.get_midpoint(aapl) == 100.5

        # mid_price is None -> falls back to (bid + ask) / 2
        ds.get_quote = lambda asset, quote=None, exchange=None: SimpleNamespace(
            bid=100.0, ask=102.0, mid_price=None, price=99.0
        )
        assert ds.get_midpoint(aapl) == 101.0

        # bid or ask is None -> spread is None, midpoint falls back to price
        ds.get_quote = lambda asset, quote=None, exchange=None: SimpleNamespace(
            bid=None, ask=102.0, mid_price=None, price=101.5
        )
        assert ds.get_spread(aapl) is None
        assert ds.get_midpoint(aapl) == 101.5

        # as-traded daily closes defaults
        assert ds.get_backtest_as_traded_daily_closes(aapl) is None
        assert ds.prefetch_backtest_as_traded_daily_closes([aapl]) is None
        assert ds.query_greeks(aapl) == {}

    @pytest.mark.xfail(
        strict=True,
        reason="Known bug in DataSource.get_strikes: loop variable `strikes` shadows outer accumulator, dropping CALL strikes.",
    )
    def test_get_strikes_unions_call_and_put_rights(self):
        ds = DummyDataSource()
        aapl = Asset("AAPL")
        ds._chains_map["AAPL"] = {
            "Multiplier": 100,
            "Chains": {"CALL": {"2025-01-17": {150.0, 155.0}}, "PUT": {"2025-01-17": {145.0, 150.0}}},
        }
        assert ds.get_strikes(aapl) == [145.0, 150.0, 155.0]

    def test_strikes_dividends_splits_and_corporate_action_helpers(self):
        ds = DummyDataSource()
        aapl = Asset("AAPL")
        usd = Asset("USD", "forex")
        eur = Asset("EUR", "forex")

        # _normalize_stock_split_ratio
        assert DataSource._normalize_stock_split_ratio(None) == 0.0
        assert DataSource._normalize_stock_split_ratio("abc") == 0.0
        assert DataSource._normalize_stock_split_ratio(float("nan")) == 0.0
        assert DataSource._normalize_stock_split_ratio(float("inf")) == 0.0
        assert DataSource._normalize_stock_split_ratio(0) == 0.0
        assert DataSource._normalize_stock_split_ratio(-2.0) == 0.0
        assert DataSource._normalize_stock_split_ratio(1.0) == 0.0
        assert DataSource._normalize_stock_split_ratio(2.0) == 2.0
        assert DataSource._normalize_stock_split_ratio(0.25) == 0.25

        # _asset_values_match & _quote_values_match
        assert DataSource._asset_values_match(aapl, aapl) is True
        assert DataSource._asset_values_match(SimpleNamespace(symbol="aapl", asset_type="STOCK"), aapl) is True
        assert DataSource._asset_values_match(Asset("MSFT"), aapl) is False

        class BadStr:
            @property
            def symbol(self):
                raise RuntimeError("boom")

        assert DataSource._asset_values_match(BadStr(), aapl) is False
        assert DataSource._quote_values_match(None, None) is True
        assert DataSource._quote_values_match(usd, None) is True
        assert DataSource._quote_values_match(eur, None) is False
        assert DataSource._quote_values_match(BadStr(), None) is False
        assert DataSource._quote_values_match(eur, eur) is True

        # _backtest_daily_corporate_action_length
        assert ds._backtest_daily_corporate_action_length() == 2000
        ds.datetime_start = datetime(2024, 1, 1)
        ds.datetime_end = datetime(2024, 1, 5)
        assert ds._backtest_daily_corporate_action_length() == 30
        ds.datetime_end = datetime(2024, 6, 1)
        assert ds._backtest_daily_corporate_action_length() == (ds.datetime_end.date() - ds.datetime_start.date()).days + 11
        ds.datetime_end = "bad_date"
        assert ds._backtest_daily_corporate_action_length() == 2000
        del ds.datetime_start
        del ds.datetime_end

    def test_corporate_action_frames_split_facts_and_stale_price_adjustments(self):
        ds = DummyDataSource()
        aapl = Asset("AAPL")
        usd = Asset("USD", "forex")
        msft = Asset("MSFT")

        # Empty/missing _data_store
        assert ds._get_backtest_daily_corporate_action_frame(aapl) is None

        # Minute frame with dividend & stock_splits -> resampled to 1D
        idx_min = pd.date_range("2024-03-01 09:30", periods=3, freq="1min", tz=NY_TZ)
        df_min = pd.DataFrame(
            {"close": [100.0, 101.0, 102.0], "dividend": [0.0, 0.5, 0.0], "stock_splits": [0.0, 0.0, 0.0]},
            index=idx_min,
        )
        data_min = SimpleNamespace(timestep="minute", asset=(aapl, usd), quote=None, df=df_min)
        assert ds._daily_stock_split_frame_from_data(None, aapl) is None
        assert ds._daily_stock_split_frame_from_data(SimpleNamespace(timestep="hour"), aapl) is None
        assert ds._daily_stock_split_frame_from_data(SimpleNamespace(timestep="day", asset=(msft,), quote=None, df=df_min), aapl) is None
        assert ds._daily_stock_split_frame_from_data(SimpleNamespace(timestep="day", asset=aapl, quote=Asset("EUR", "forex"), df=df_min), aapl) is None
        assert ds._daily_stock_split_frame_from_data(SimpleNamespace(timestep="day", asset=aapl, quote=None, df=None), aapl) is None
        assert ds._daily_stock_split_frame_from_data(
            SimpleNamespace(timestep="day", asset=aapl, quote=None, df=pd.DataFrame({"close": [1.0]})), aapl
        ) is None
        resampled = ds._daily_stock_split_frame_from_data(data_min, aapl)
        assert resampled is not None and resampled["dividend"].iloc[0] == 0.5

        # Daily frame with split at 16:00 ET
        idx_day = pd.DatetimeIndex(
            [NY_TZ.localize(datetime(2024, 6, 7, 16, 0)), NY_TZ.localize(datetime(2024, 6, 10, 16, 0))]
        )
        df_day = pd.DataFrame(
            {"close": [200.0, 100.0], "stock_splits": [0.0, 2.0], "dividend": [0.0, 0.25]},
            index=idx_day,
        )
        data_day = SimpleNamespace(timestep="day", asset=aapl, quote=usd, df=df_day)
        ds._data_store = {(aapl, usd): data_day}

        # Finder paths: 3-arg, 2-arg TypeError fallback, exception fallback, store.values() fallback
        ds.find_asset_in_data_store = lambda asset, quote, ts: (aapl, usd)
        assert ds._get_backtest_daily_corporate_action_frame(aapl) is df_day

        ds.find_asset_in_data_store = lambda asset, quote: (aapl, usd)  # triggers TypeError on 3 args
        assert ds._get_backtest_daily_corporate_action_frame(aapl) is df_day

        def _raising_2arg(asset, quote):
            raise RuntimeError("fail 2")

        ds.find_asset_in_data_store = _raising_2arg
        assert ds._get_backtest_daily_corporate_action_frame(aapl) is df_day  # falls back to store.values()

        def _raising_3arg(asset, quote, ts):
            raise RuntimeError("fail 3")

        ds.find_asset_in_data_store = _raising_3arg
        assert ds._get_backtest_daily_corporate_action_frame(aapl) is df_day

        class BrokenStore:
            def __bool__(self):
                return True

            def values(self):
                raise RuntimeError("broken")

        ds._data_store = BrokenStore()
        ds.find_asset_in_data_store = None
        assert ds._get_backtest_daily_corporate_action_frame(aapl) is None

        # should_apply_stock_splits_to_positions
        ds._data_store = {(aapl, usd): data_day}
        assert ds.should_apply_stock_splits_to_positions(aapl) is True
        ds.APPLY_BACKTEST_POSITION_SPLITS = False
        assert ds.should_apply_stock_splits_to_positions(aapl) is False
        ds.APPLY_BACKTEST_POSITION_SPLITS = True
        ds.AUTO_ADJUST_IMPLIES_SPLIT_ADJUSTED_PRICES = True
        ds.auto_adjust = True
        assert ds.should_apply_stock_splits_to_positions(aapl) is False
        ds.auto_adjust = False
        ds.AUTO_ADJUST_IMPLIES_SPLIT_ADJUSTED_PRICES = False

        # Split-adjusted frame marker
        df_adj = df_day.copy()
        df_adj["_split_adjusted"] = [False, True]
        ds._data_store = {(aapl, usd): SimpleNamespace(timestep="day", asset=aapl, quote=usd, df=df_adj)}
        assert ds.should_apply_stock_splits_to_positions(aapl) is False

        # _frame_prices_are_split_adjusted & _frame_prices_are_split_adjusted_uncached edge cases
        assert DataSource._frame_prices_are_split_adjusted(None) is False
        assert _frame_prices_are_split_adjusted_uncached(None) is False
        assert _frame_prices_are_split_adjusted_uncached(SimpleNamespace(columns=["_split_adjusted"], __getitem__=None)) is False

        class FakeSplitFrame:
            columns = ["_split_adjusted", "stock_splits"]

            def __init__(self, marker):
                self._marker = marker
                self.index = [datetime(2024, 6, 10, 16, 0)]

            def __getitem__(self, key):
                if key == "_split_adjusted":
                    return self._marker
                return [2.0]

            def iterrows(self):
                yield self.index[0], {"stock_splits": 2.0}

        fake_true = FakeSplitFrame(True)
        assert _frame_prices_are_split_adjusted_uncached(fake_true) is True
        assert DataSource._frame_prices_are_split_adjusted(fake_true) is True

        class RaisingMarker:
            def __bool__(self):
                raise RuntimeError("nope")

        assert _frame_prices_are_split_adjusted_uncached(FakeSplitFrame(RaisingMarker())) is False

        # _stock_split_cache_from_frame: Series path + non-Series iterrows fallback + None
        assert ds._stock_split_cache_from_frame(None) == {}
        assert ds._stock_split_cache_from_frame(df_day) == {date(2024, 6, 10): 2.0}
        assert ds._stock_split_cache_from_frame(fake_true) == {date(2024, 6, 10): 2.0}

        # _stale_daily_split_ratio & _adjust_stale_daily_price(s)_for_stock_split
        # Before split timestamp (09:30 < 16:00) -> divides by 2.0
        dt_pre = NY_TZ.localize(datetime(2024, 6, 10, 9, 30))
        dt_post = NY_TZ.localize(datetime(2024, 6, 10, 16, 0))
        dt_naive_pre = datetime(2024, 6, 10, 9, 30)
        assert ds._adjust_stale_daily_price_for_stock_split(data_day, 200.0, dt_pre) == 100.0
        assert ds._adjust_stale_daily_price_for_stock_split(data_day, 200.0, dt_naive_pre) == 100.0
        assert ds._adjust_stale_daily_price_for_stock_split(data_day, 200.0, dt_post) == 200.0
        assert ds._adjust_stale_daily_price_for_stock_split(data_day, None, dt_pre) is None
        assert ds._adjust_stale_daily_price_for_stock_split(None, 200.0, dt_pre) == 200.0
        assert ds._adjust_stale_daily_price_for_stock_split(data_min, 200.0, dt_pre) == 200.0
        assert ds._adjust_stale_daily_price_for_stock_split(
            SimpleNamespace(timestep="day", df=pd.DataFrame({"close": [1.0]})), 200.0, dt_pre
        ) == 200.0
        assert ds._adjust_stale_daily_price_for_stock_split(
            SimpleNamespace(timestep="day", df=df_adj), 200.0, dt_pre
        ) == 200.0
        assert ds._adjust_stale_daily_price_for_stock_split(data_day, 200.0, "not-a-timestamp") == 200.0
        assert ds._adjust_stale_daily_price_for_stock_split(
            data_day, 200.0, NY_TZ.localize(datetime(2024, 6, 7, 9, 30))
        ) == 200.0

        # Naive event index vs aware dt
        df_naive = pd.DataFrame(
            {"close": [200.0], "stock_splits": [2.0]},
            index=pd.DatetimeIndex([datetime(2024, 6, 10, 16, 0)]),
        )
        data_naive = SimpleNamespace(timestep="day", df=df_naive)
        assert ds._adjust_stale_daily_price_for_stock_split(data_naive, 200.0, dt_pre) == 100.0
        assert ds._stale_daily_split_ratio(data_naive, dt_pre) == 2.0
        assert ds._stale_daily_split_ratio(data_naive, dt_post) is ds_mod._NO_STALE_SPLIT
        assert ds._stale_daily_split_ratio(None, dt_pre) is ds_mod._NO_STALE_SPLIT
        assert ds._stale_daily_split_ratio(
            SimpleNamespace(timestep="day", df=pd.DataFrame({"close": [1.0]})), dt_pre
        ) is ds_mod._NO_STALE_SPLIT
        assert ds._stale_daily_split_ratio(SimpleNamespace(timestep="day", df=df_adj), dt_pre) is ds_mod._NO_STALE_SPLIT
        assert ds._stale_daily_split_ratio(data_naive, "not-a-timestamp") is ds_mod._NO_STALE_SPLIT

        # Batch _adjust_stale_daily_prices_for_stock_split (including empty keys, None price, non-float price fallback)
        prices = {"open": 200.0, "close": None, "bad": "not-a-float"}
        assert ds._adjust_stale_daily_prices_for_stock_split(data_day, prices, ("missing",), dt_pre) is prices
        out = ds._adjust_stale_daily_prices_for_stock_split(data_day, prices, ("open", "close", "bad"), dt_pre)
        assert out["open"] == 100.0
        assert out["close"] is None
        assert out["bad"] == "not-a-float"

        # AUTO_ADJUST_IMPLIES_SPLIT_ADJUSTED_PRICES short-circuit in stale split helpers
        ds.AUTO_ADJUST_IMPLIES_SPLIT_ADJUSTED_PRICES = True
        ds._auto_adjust = True
        assert ds._stale_daily_split_ratio(data_day, dt_pre) is ds_mod._NO_STALE_SPLIT
        assert ds._adjust_stale_daily_price_for_stock_split(data_day, 200.0, dt_pre) == 200.0
        ds.AUTO_ADJUST_IMPLIES_SPLIT_ADJUSTED_PRICES = False
        ds._auto_adjust = False

        # _weak_or_none / _dead_ref / _split_frame_facts cache overflow & uncached fallback
        assert _dead_ref() is None
        assert _weak_or_none(123)() is None  # int is not weakrefable
        assert _split_frame_facts(None) is None

        # Trigger cache hit, upgrade to with_events=True, invalidation on column mutation, and cache clear
        orig_max = ds_mod._SPLIT_FACTS_CACHE_MAX
        try:
            ds_mod._SPLIT_FACTS_CACHE.clear()
            ds_mod._SPLIT_FACTS_CACHE_MAX = 1
            f1 = _split_frame_facts(df_day, with_events=False)
            assert f1 == (False, None)
            f2 = _split_frame_facts(df_day, with_events=True)
            assert f2[0] is False and date(2024, 6, 10) in f2[1]
            # Fast-path cache hit
            f3 = _split_frame_facts(df_day, with_events=True)
            assert f3 == f2
            # Overflow triggers cache clear
            f_other = _split_frame_facts(df_naive, with_events=True)
            assert f_other is not None
        finally:
            ds_mod._SPLIT_FACTS_CACHE_MAX = orig_max
            ds_mod._SPLIT_FACTS_CACHE.clear()

        # Uncached fallback in _stale_daily_split_ratio & _adjust_stale_daily_price_for_stock_split
        with patch.object(ds_mod, "_split_frame_facts", return_value=None):
            assert ds._stale_daily_split_ratio(data_day, dt_pre) == 2.0
            assert ds._adjust_stale_daily_price_for_stock_split(data_day, 200.0, dt_pre) == 100.0

    def test_yesterday_dividends_and_stock_splits_backtest_and_live(self):
        ds = DummyDataSource()
        try:
            aapl = Asset("AAPL")
            msft = Asset("MSFT")
            nvda = Asset("NVDA")
            usd = Asset("USD", "forex")

            idx = pd.DatetimeIndex(
                [NY_TZ.localize(datetime(2024, 6, 10, 16, 0)), NY_TZ.localize(datetime(2024, 6, 11, 16, 0))]
            )
            df = pd.DataFrame(
                {
                    "open": [100.0, 101.0],
                    "high": [102.0, 103.0],
                    "low": [99.0, 100.0],
                    "close": [101.0, 102.0],
                    "volume": [1000, 1000],
                    "dividend": [0.75, 0.0],
                    "stock_splits": [0.0, 4.0],
                },
                index=idx,
            )
            bars = Bars(df, "DUMMY", aapl)
            ds._bars_map[aapl] = bars

            # Single-asset wrappers (non-backtest mode)
            assert ds.get_yesterday_dividend(aapl) == 0.0  # last bar has dividend 0.0
            assert ds.get_yesterday_stock_split(aapl) == 4.0

            # Non-backtest get_yesterday_dividends / get_yesterday_stock_splits
            class FakeBarsNoMethod:
                def __init__(self, frame):
                    self.df = frame

                def get_last_dividend(self):
                    return 0.5

            ds._bars_map[msft] = FakeBarsNoMethod(df)
            ds._bars_map[nvda] = None
            divs_live = ds.get_yesterday_dividends([aapl, msft, nvda])
            assert divs_live[msft] == 0.5
            splits_live = ds.get_yesterday_stock_splits([aapl, msft, nvda])
            assert splits_live[aapl] == 4.0
            assert splits_live[msft] == 4.0

            # Backtesting mode with preloaded complete frame & fallback get_bars & error handling
            ds._datetime = NY_TZ.localize(datetime(2024, 6, 10, 9, 30))
            ds.datetime_start = NY_TZ.localize(datetime(2024, 6, 10, 9, 30))
            ds.datetime_end = NY_TZ.localize(datetime(2024, 6, 11, 16, 0))
            ds._data_store = {(aapl, usd): SimpleNamespace(timestep="day", asset=aapl, quote=usd, df=df)}

            # aapl hits preloaded complete frame; msft fetches via get_bars; nvda has no bars; bad raises
            bad = Asset("BAD")
            ds._bars_map[bad] = RuntimeError("fail")
            ds._bars_map[msft] = Bars(
                pd.DataFrame(
                    {"open": [10.0], "high": [11.0], "low": [9.0], "close": [10.0], "volume": [100], "dividend": [0.0], "stock_splits": [0.0]},
                    index=pd.DatetimeIndex([NY_TZ.localize(datetime(2024, 6, 10, 16, 0))]),
                ),
                "DUMMY",
                msft,
            )

            divs_bt = ds.get_yesterday_dividends([aapl, msft, bad])
            assert divs_bt[aapl] == 0.75
            assert divs_bt[msft] == 0.0
            assert divs_bt[bad] == 0
            # Cached second call
            assert ds.get_yesterday_dividends([aapl])[aapl] == 0.75

            ds._datetime = NY_TZ.localize(datetime(2024, 6, 11, 9, 30))
            splits_bt = ds.get_yesterday_stock_splits([aapl, msft, bad])
            assert splits_bt[aapl] == 4.0
            assert splits_bt[msft] == 0
            assert splits_bt[bad] == 0
            # Cached second call
            assert ds.get_yesterday_stock_splits([aapl])[aapl] == 4.0
        finally:
            ds.shutdown()

    def test_greeks_single_batch_and_chain_full_info(self, monkeypatch):
        ds = DummyDataSource()
        ds._fixed_dt = NY_TZ.localize(datetime(2024, 6, 1, 10, 0))
        exp_date = date(2024, 7, 19)
        exp_dt = datetime(2024, 7, 19, 16, 0)
        call_opt = Asset("AAPL", asset_type="option", expiration=exp_date, strike=150.0, right="CALL")
        put_opt = Asset("AAPL", asset_type="option", expiration=exp_dt, strike=150.0, right="PUT")
        bad_opt = Asset("AAPL", asset_type="option", expiration=exp_date, strike=150.0, right="CALL")
        bad_opt.right = "STRADDLE"

        # None inputs -> None
        assert ds.calculate_greeks(call_opt, None, 150.0, 0.05) is None
        assert ds.calculate_greeks(call_opt, 5.0, None, 0.05) is None
        assert ds.calculate_greeks(call_opt, 5.0, 150.0, None) is None

        # Invalid right -> ValueError
        with pytest.raises(ValueError, match="Invalid option type"):
            ds.calculate_greeks(bad_opt, 5.0, 150.0, 0.05)

        # Fast path (bs_iv_and_greeks) for CALL and PUT + cache hit
        g_call = ds.calculate_greeks(call_opt, 6.5, 152.0, 0.05)
        assert isinstance(g_call, dict) and 0 < g_call["delta"] < 1
        assert ds.calculate_greeks(call_opt, 6.5, 152.0, 0.05) is g_call

        g_put = ds.calculate_greeks(put_opt, 4.5, 152.0, 0.05)
        assert isinstance(g_put, dict) and -1 < g_put["delta"] < 0

        # Fallback path when bs_iv_and_greeks returns None (exercises BS() calls for CALL & PUT)
        bs_mod = _black_scholes()
        with patch.object(bs_mod, "bs_iv_and_greeks", return_value=None):
            ds._greeks_cache.clear()
            g_call_fb = ds.calculate_greeks(call_opt, 6.5, 152.0, 0.05)
            g_put_fb = ds.calculate_greeks(put_opt, 4.5, 152.0, 0.05)
            assert "implied_volatility" in g_call_fb and "gamma" in g_call_fb
            assert "implied_volatility" in g_put_fb and g_put_fb["delta"] < 0

        # Eviction when _greeks_cache > 10000 and _greeks_expiry_dt_cache > 2048
        ds._greeks_cache = {f"k{i}": {} for i in range(10001)}
        ds._greeks_expiry_dt_cache = {f"e{i}": None for i in range(2049)}
        g_after_evict = ds.calculate_greeks(call_opt, 6.5, 152.0, 0.05)
        assert g_after_evict is not None
        assert len(ds._greeks_cache) == 5002
        assert len(ds._greeks_expiry_dt_cache) == 1

        # calculate_greeks_many
        assert ds.calculate_greeks_many([call_opt], [6.5], None, 0.05) == [None]
        ds._greeks_cache.clear()
        opt_nan_iv = Asset("AAPL", asset_type="option", expiration=exp_date, strike=155.0, right="CALL")
        orig_many = bs_mod.implied_volatility_bs_many

        def _many_with_one_nan(s, k, r, dte, p, is_call):
            out = list(orig_many(s, k, r, dte, p, is_call))
            if len(out) >= 3:
                out[-1] = float("nan")
            return out

        with patch.object(bs_mod, "implied_volatility_bs_many", side_effect=_many_with_one_nan):
            batch = ds.calculate_greeks_many(
                [call_opt, call_opt, put_opt, call_opt, opt_nan_iv],
                [6.5, 6.5, 4.5, None, 3.0],
                152.0,
                0.05,
            )
        assert len(batch) == 5
        assert batch[0] == batch[1]
        assert batch[2]["delta"] < 0
        assert batch[3] is None
        assert batch[4] is not None

        # calculate_greeks_many cache eviction branch (> 10000)
        ds._greeks_cache = {f"k{i}": {} for i in range(10001)}
        batch_evict = ds.calculate_greeks_many([call_opt], [6.6], 152.0, 0.05)
        assert batch_evict[0] is not None
        assert len(ds._greeks_cache) == 5002

        # get_chain_full_info
        aapl = Asset("AAPL")
        ds._chains_map["AAPL"] = {
            "Multiplier": 100,
            "Chains": {
                "CALL": {"2024-07-19": [140.0, 150.0, 160.0, 170.0]},
                "PUT": {"2024-07-19": [150.0]},
            },
        }

        def _opt_price(opt):
            if opt.strike == 150.0 and opt.right == "CALL":
                return 6.5
            if opt.strike == 150.0 and opt.right == "PUT":
                return 4.5
            if opt.strike == 160.0:
                return -1.0  # non-positive skipped
            return None  # None skipped

        ds._prices_map = {}
        ds.get_last_price = _opt_price  # 1-arg signature triggers TypeError fallback in get_chain_full_info

        with pytest.raises(TypeError, match="expiry must be"):
            ds.get_chain_full_info(aapl, "2024-07-19", underlying_price=152.0, risk_free_rate=0.05)

        with pytest.raises(KeyError, match="not available"):
            ds.get_chain_full_info(aapl, date(2024, 8, 16), underlying_price=152.0, risk_free_rate=0.05)

        chain_df = ds.get_chain_full_info(
            aapl,
            datetime(2024, 7, 19, 12, 0),
            underlying_price=152.0,
            risk_free_rate=0.05,
            strike_min=145.0,
            strike_max=165.0,
        )
        assert len(chain_df) == 2
        assert "greeks.delta" in chain_df.columns
        assert list(chain_df["strike"]) == [150.0, 150.0]

        # Empty result when no strikes have valid prices
        ds.get_last_price = lambda opt, allow_stale_option_last=False: None
        empty_df = ds.get_chain_full_info(aapl, exp_date, underlying_price=152.0, risk_free_rate=0.05)
        assert empty_df.empty


# ===========================================================================
# 3. data_source_backtesting.py
# ===========================================================================


class TestDataSourceBacktesting:
    def test_init_pure_pandas_vs_derived_and_estimate_length(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BACKTESTING_PROGRESS_HEARTBEAT", "false")
        start = datetime(2024, 1, 2, 9, 30)
        end = datetime(2024, 1, 5, 16, 0)

        # Derived class subtracts 1 minute from datetime_end
        csv_path = tmp_path / "nested" / "progress.csv"
        ds = DummyBacktestSource(
            datetime_start=start,
            datetime_end=end,
            backtesting_started=datetime(2024, 1, 2, 9, 0),
            show_progress_bar=False,
            log_backtest_progress_to_file=True,
            progress_csv_path=str(csv_path),
        )
        try:
            assert ds.datetime_end == ds.localize_datetime(end) - timedelta(minutes=1)
            assert csv_path.exists()
            # Calling _write_initial_progress_csv again is a no-op when file exists
            ds._write_initial_progress_csv()
            with open(csv_path, newline="") as f:
                rows = list(csv.reader(f))
            assert len(rows) == 2
            assert rows[0] == list(DataSourceBacktesting._PROGRESS_CSV_HEADER)
        finally:
            ds.shutdown()

        # Pure PandasData keeps datetime_end intact
        pd_ds = PandasData(datetime_start=start, datetime_end=end, show_progress_bar=False)
        try:
            assert pd_ds.datetime_end == pd_ds.localize_datetime(end)
            # _write_initial_progress_csv no-op when log_backtest_progress_to_file=False
            pd_ds._write_initial_progress_csv()
            assert pd_ds.flush_runtime_timings() is False
        finally:
            pd_ds.shutdown()

        # estimate_requested_length
        assert DataSourceBacktesting.estimate_requested_length(length=12) == 12
        assert DataSourceBacktesting.estimate_requested_length(length=0) == 1
        assert DataSourceBacktesting.estimate_requested_length(length="bad", start_date=None, end_date=None) == 1
        assert DataSourceBacktesting.estimate_requested_length(start_date=start, end_date=end, timestep="bad_ts") == 1
        # Swaps reversed start/end
        assert DataSourceBacktesting.estimate_requested_length(start_date=end, end_date=start, timestep="day") == 4
        assert (
            DataSourceBacktesting.estimate_requested_length(
                start_date=datetime(2024, 1, 2, 9, 30),
                end_date=datetime(2024, 1, 2, 10, 0),
                timestep="5minute",
            )
            == 7
        )

    def test_perpetual_funding_risk_and_mark(self, monkeypatch):
        monkeypatch.setenv("BACKTESTING_PROGRESS_HEARTBEAT", "false")
        btc = Asset("BTC", asset_type="crypto_future")
        eth = Asset("ETH", asset_type="crypto_future")
        start = NY_TZ.localize(datetime(2024, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime(2024, 1, 2, 12, 0))

        t0 = pd.Timestamp("2024-01-02 10:00:00", tz="UTC")
        t1 = pd.Timestamp("2024-01-02 10:05:00", tz="UTC")
        funding_df = pd.DataFrame(
            {"rate": [0.0001, 0.0002]},
            index=pd.DatetimeIndex([datetime(2024, 1, 2, 10, 0), datetime(2024, 1, 2, 10, 5)]),
        )
        marks = {
            "BTC": [
                {"timestamp": int(t0.timestamp() * 1000), "markPrice": 45000.0},
                {"timestamp": "2024-01-02 10:05:00", "markPrice": 45100.0},
            ]
        }
        risks = {btc: {"maintenance_margin": 0.005, "liquidation_fee": 0.001}}

        ds = DummyBacktestSource(
            datetime_start=start,
            datetime_end=end,
            show_progress_bar=False,
            funding_rates={btc: funding_df},
            mark_prices=marks,
            perpetual_risk=risks,
        )
        try:
            assert ds.get_funding_events(eth, t0, t1) is None
            evts = ds.get_funding_events(btc, t0, t1)
            assert len(evts) == 2 and evts[0]["rate"] == 0.0001
            assert ds.get_funding_events(btc, t1 + timedelta(hours=1), t1 + timedelta(hours=2)) == []

            assert ds.get_perpetual_risk(btc)["maintenance_margin"] == 0.005
            assert ds.get_perpetual_risk(eth) is None

            # Mark from explicit mark_prices
            price, is_exact = ds.get_perpetual_mark(btc, t1)
            assert price == 45100.0 and is_exact is True

            # Mark falls back to closed bar in historical prices when no mark visible at timestamp
            ds._datetime = t1.to_pydatetime()
            bar_df = pd.DataFrame(
                {"open": [44000.0], "high": [44100.0], "low": [43900.0], "close": [44050.0], "volume": [10]},
                index=pd.DatetimeIndex([pd.Timestamp("2024-01-02 09:50:00", tz="UTC")]),
            )
            ds._hist_bars = Bars(bar_df, "DUMMY_BT", btc)
            price_closed, is_exact_closed = ds.get_perpetual_mark(btc, pd.Timestamp("2024-01-02 09:55:00", tz="UTC"))
            assert price_closed == 44050.0 and is_exact_closed is False

            # No closed bar -> falls back to get_last_price iff at == get_datetime(), else (None, False)
            ds._hist_bars = None
            ds._last_price_val = 44200.0
            assert ds.get_perpetual_mark(eth, ds.get_datetime()) == (44200.0, False)
            assert ds.get_perpetual_mark(eth, ds.get_datetime() - timedelta(minutes=5)) == (None, False)
        finally:
            ds.shutdown()

    def test_milestones_progress_csv_heartbeat_and_update_datetime(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BACKTESTING_PROGRESS_HEARTBEAT", "false")
        monkeypatch.setenv("BACKTESTING_PROGRESS_BAR_INTERVAL_SECONDS", "0.25")
        csv_path = tmp_path / "logs" / "progress.csv"
        start = NY_TZ.localize(datetime(2024, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime(2024, 1, 2, 11, 30))
        started_wall = dt.datetime.now() - timedelta(seconds=40)

        ds = DummyBacktestSource(
            datetime_start=start,
            datetime_end=end,
            backtesting_started=started_wall,
            show_progress_bar=True,
            log_backtest_progress_to_file=True,
            progress_csv_path=str(csv_path),
        )
        try:
            # Milestones: invalid ignored, first wins, exception swallowed
            ds.record_runtime_milestone("invalid_name")
            assert ds.get_runtime_timings() == {}
            ds.record_runtime_milestone("initialize_entered_at")
            first_ts = ds.get_runtime_timings()["initialize_entered_at"]
            ds.record_runtime_milestone("initialize_entered_at")
            assert ds.get_runtime_timings()["initialize_entered_at"] == first_ts

            class BrokenLock:
                def __enter__(self):
                    raise RuntimeError("lock broken")

                def __exit__(self, *a):
                    pass

            orig_lock = ds._runtime_timings_lock
            ds._runtime_timings_lock = BrokenLock()
            ds.record_runtime_milestone("initialize_completed_at")  # swallowed
            ds._runtime_timings_lock = orig_lock

            # Mock print_progress_bar & report prewarm
            printed = []
            monkeypatch.setattr(
                "lumibot.data_sources.data_source_backtesting.print_progress_bar",
                lambda *a, **kw: printed.append(kw),
            )
            monkeypatch.setattr(
                "lumibot.data_sources.data_source_backtesting.start_requested_report_prewarm",
                lambda: None,
            )

            # Seed an old ETA sample so pruning runs + a recent sample so eta_override computes
            ds._eta_history.append((dt.datetime.now() - timedelta(seconds=60), 1.0))
            ds._eta_history.append((dt.datetime.now() - timedelta(seconds=5), 5.0))

            # Advance datetime -> prints progress bar, writes CSV with numeric portfolio_value
            ds._update_datetime(
                start + timedelta(minutes=30),
                cash=50000.0,
                portfolio_value=110000.0,
                positions=[{"asset": {"symbol": "AAPL"}, "qty": 10}],
                initial_budget=100000.0,
                orders=[{"asset": {"symbol": "AAPL"}, "side": "buy"}],
            )
            assert "first_simulation_advance_at" in ds.get_runtime_timings()
            assert len(printed) == 1
            assert printed[0]["eta_override"] is not None

            # Immediate second call within throttle interval -> progress bar throttled & CSV throttled
            ds._update_datetime(start + timedelta(minutes=35), portfolio_value=None)
            assert len(printed) == 1

            # Force past throttle interval + non-numeric string portfolio_value + percent == 100
            ds._last_logging_time = dt.datetime.now() - timedelta(seconds=5)
            ds._update_datetime(
                ds.datetime_end,
                cash=1000.0,
                portfolio_value="not-a-number",
                initial_budget=100000.0,
            )
            assert len(printed) == 2

            # Numeric string portfolio_value & None fallback when _portfolio_value was set
            ds._last_logging_time = None
            ds._update_datetime(start + timedelta(minutes=40), portfolio_value="105000.5", initial_budget=100000.0)
            ds._last_logging_time = None
            ds._portfolio_value = None
            ds._update_datetime(start + timedelta(minutes=45), portfolio_value=None)

            # Early return when both show_progress_bar and log_backtest_progress_to_file are False
            ds._show_progress_bar = False
            ds.log_backtest_progress_to_file = False
            ds._update_datetime(start + timedelta(minutes=50))
            ds.log_backtest_progress_to_file = True

            # flush_runtime_timings writes CSV
            assert ds.flush_runtime_timings() is True

            # Download status active, inactive, error inside log_backtest_progress_to_csv & heartbeat
            import lumibot.tools.thetadata_helper as td_helper

            monkeypatch.setattr(td_helper, "get_download_status", lambda: {"active": True, "progress": 50})
            ds._progress_heartbeat_enabled = True
            ds._last_logging_time = dt.datetime.now() - timedelta(seconds=10)
            assert ds._write_progress_heartbeat_if_downloading() is True
            # Throttled on immediate retry
            assert ds._write_progress_heartbeat_if_downloading() is False

            monkeypatch.setattr(td_helper, "get_download_status", lambda: {"active": False})
            assert ds._write_progress_heartbeat_if_downloading() is False

            # log_backtest_progress_to_csv catches generic exception from get_download_status and recreates missing dir
            monkeypatch.setattr(td_helper, "get_download_status", MagicMock(side_effect=RuntimeError("boom")))
            ds._progress_csv_path = str(tmp_path / "newdir" / "progress.csv")
            ds._portfolio_value = "99,000.00"
            ds.log_backtest_progress_to_csv(50.0, timedelta(seconds=10), None, None)
            assert (tmp_path / "newdir" / "progress.csv").exists()

            # Heartbeat disabled & log disabled branches
            ds._progress_heartbeat_enabled = False
            assert ds._write_progress_heartbeat_if_downloading() is False
            ds.log_backtest_progress_to_file = False
            assert ds._write_progress_heartbeat_if_downloading() is False

            # Heartbeat thread start/stop & loop exception handling
            ds._progress_heartbeat_interval_seconds = 0
            ds._start_progress_heartbeat_thread()
            assert ds._progress_heartbeat_thread is None

            ds.log_backtest_progress_to_file = True
            ds._progress_heartbeat_enabled = True
            ds._progress_heartbeat_interval_seconds = 0.01
            calls = []

            def _hb_once():
                calls.append(1)
                ds.stop_progress_heartbeat()
                raise RuntimeError("transient")

            ds._write_progress_heartbeat_if_downloading = _hb_once
            ds._start_progress_heartbeat_thread()
            # Calling again when thread already set is a no-op
            ds._start_progress_heartbeat_thread()
            ds._progress_heartbeat_thread.join(timeout=2.0)
            assert len(calls) >= 1

            # stop_progress_heartbeat with None event
            ds._progress_heartbeat_stop_event = None
            ds.stop_progress_heartbeat()

            # get_datetime_range with naive _datetime (minute & day + timeshift)
            ds._datetime = datetime(2024, 1, 2, 10, 0)
            s1, e1 = ds.get_datetime_range(5, timestep="minute")
            assert e1 - s1 == timedelta(minutes=5)
            s2, e2 = ds.get_datetime_range(3, timestep="day", timeshift=timedelta(days=1))
            assert e2 - s2 == timedelta(days=3)
        finally:
            ds.shutdown()


# ===========================================================================
# 4. pandas_data.py
# ===========================================================================


class TestPandasData:
    def test_init_keys_load_data_calendar_and_asset_lookup(self):
        aapl = Asset("AAPL")
        msft = Asset("MSFT")
        usd = Asset("USD", "forex")
        df_aapl = _make_ohlcv_df("2024-01-02 09:30:00", periods=10, freq="1min")
        df_msft = _make_ohlcv_df("2024-01-02 09:32:00", periods=10, freq="1min", base_price=200.0)

        data_aapl = Data(aapl, df_aapl, timestep="minute")  # quote=None -> defaults to USD
        data_msft = Data(msft, df_msft, timestep="minute", quote=usd)

        # Tuple asset inside a Data-like object
        tuple_data = SimpleNamespace(asset=(aapl, usd), quote=None)
        keyed_tuple = PandasData._set_pandas_data_keys([tuple_data])
        assert (aapl, usd) in keyed_tuple

        # Invalid asset raises ValueError
        with pytest.raises(ValueError, match="Asset must be"):
            PandasData._set_pandas_data_keys([SimpleNamespace(asset="INVALID", quote=None)])

        # Init with dict & load_data (minute)
        ds = PandasData(
            datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
            datetime_end=NY_TZ.localize(datetime(2024, 1, 2, 9, 45)),
            pandas_data={aapl: data_aapl, msft: data_msft},
            show_progress_bar=False,
        )
        try:
            pcal = ds.load_data()
            assert not pcal.empty
            assert ds._timestep == "minute"
            assert len(ds.get_assets()) == 2

            # Init with list & daily data
            df_day = _make_ohlcv_df("2024-01-02 16:00:00", periods=5, freq="1D")
            data_day = Data(aapl, df_day, timestep="day")
            ds_day = PandasData(
                datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 0, 0)),
                datetime_end=NY_TZ.localize(datetime(2024, 1, 5, 23, 59)),
                pandas_data=[data_day],
                show_progress_bar=False,
            )
            pcal_day = ds_day.load_data()
            assert ds_day._timestep == "day"
            assert len(ds_day._date_index) == 4  # Jan 6 dropped because > datetime_end
            assert not pcal_day.empty
            ds_day.shutdown()

            # Empty data store -> dummy index & dummy trading days calendar
            ds_empty = PandasData(
                datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
                datetime_end=NY_TZ.localize(datetime(2024, 1, 2, 9, 35)),
                show_progress_bar=False,
            )
            pcal_empty = ds_empty.load_data()
            assert not pcal_empty.empty
            ds_empty._date_index = pd.DatetimeIndex([])
            dummy_pcal = ds_empty.get_trading_days_pandas()
            assert "market_open" in dummy_pcal.columns and "market_close" in dummy_pcal.columns
            ds_empty.shutdown()

            # Out-of-bounds datetime_end < dt_index[0] and datetime_start > dt_index[-1]
            ds_early = PandasData(
                datetime_start=NY_TZ.localize(datetime(2023, 1, 1)),
                datetime_end=NY_TZ.localize(datetime(2023, 1, 2)),
                pandas_data=[data_aapl],
                show_progress_bar=False,
            )
            with pytest.raises(ValueError, match="earliest data"):
                ds_early.update_date_index()
            ds_early.shutdown()

            ds_late = PandasData(
                datetime_start=NY_TZ.localize(datetime(2025, 1, 1)),
                datetime_end=NY_TZ.localize(datetime(2025, 1, 2)),
                pandas_data=[data_aapl],
                show_progress_bar=False,
            )
            with pytest.raises(ValueError, match="latest data"):
                ds_late.update_date_index()
            ds_late.shutdown()

            # get_asset_by_name and get_asset_by_symbol
            named_a = _NamedKey(name="Apple", symbol="AAPL", asset_type="stock")
            named_b = _NamedKey(name="AppleOpt", symbol="AAPL", asset_type="option")
            ds._data_store = OrderedDict([(named_a, data_aapl), (named_b, data_msft)])
            assert ds.get_asset_by_name("Apple") == [named_a]
            assert ds.get_asset_by_symbol("AAPL") == [named_a, named_b]
            assert ds.get_asset_by_symbol("AAPL", asset_type="option") == [named_b]
        finally:
            ds.shutdown()

    def test_find_asset_prices_quotes_bars_chains_and_start_datetime(self, monkeypatch):
        aapl = Asset("AAPL")
        spx = Asset("SPX", asset_type=Asset.AssetType.INDEX)
        usd = Asset("USD", "forex")
        usdt = Asset("USDT", "crypto")
        perp = Asset(
            "BTC",
            asset_type="crypto_future",
            contract_spec=ContractSpec(base="BTC", quote="USDT", settle="USDT"),
        )
        opt_call = Asset("AAPL", asset_type="option", expiration=date(2024, 6, 21), strike=150.0, right="CALL")
        opt_put = Asset("AAPL", asset_type="option", expiration=date(2024, 6, 21), strike=140.0, right="PUT")
        other_opt = Asset("MSFT", asset_type="option", expiration=date(2024, 6, 21), strike=300.0, right="CALL")

        df_min = _make_ohlcv_df("2024-01-02 09:30:00", periods=15, freq="1min")
        df_min["bid"] = df_min["close"] - 0.1
        df_min["ask"] = df_min["close"] + 0.1
        df_day = _make_ohlcv_df("2024-01-02 16:00:00", periods=5, freq="1D")
        df_day["dividend"] = [0.0, 0.25, 0.0, 0.0, 0.0]

        data_min = Data(aapl, df_min, timestep="minute")
        data_day = Data(aapl, df_day, timestep="day")
        data_perp = Data(perp, df_min, timestep="minute", quote=usdt)
        data_opt_c = Data(opt_call, df_min, timestep="minute")
        data_opt_p = Data(opt_put, df_min, timestep="minute")
        data_other_opt = Data(other_opt, df_min, timestep="minute")

        ds = PandasData(
            datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 35)),
            datetime_end=NY_TZ.localize(datetime(2024, 1, 5, 16, 0)),
            pandas_data=[data_min, data_opt_c, data_opt_p, data_other_opt],
            show_progress_bar=False,
        )
        try:
            ds.load_data()
            ds._datetime = NY_TZ.localize(datetime(2024, 1, 2, 9, 36))

            # find_asset_in_data_store variants & cache hit
            key1 = ds.find_asset_in_data_store(aapl, None, "5min")
            assert key1 == (aapl, usd)
            assert ds.find_asset_in_data_store(aapl, None, "5min") == key1  # cache hit
            assert ds.find_asset_in_data_store((aapl, usd), None, "15minutes") == (aapl, usd)
            assert ds.find_asset_in_data_store(aapl, None, "2hours") == (aapl, usd)
            assert ds.find_asset_in_data_store(aapl, None, "1day") == (aapl, usd)

            # PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX rejects minute data for stock day request
            ds._find_asset_in_data_store_cache.clear()
            ds.PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = True
            assert ds.find_asset_in_data_store(aapl, None, "day") is None
            ds._data_store[(aapl, usd, "day")] = data_day
            assert ds.find_asset_in_data_store(aapl, None, "day") == (aapl, usd, "day")
            ds.PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = False

            # crypto_future contract_spec quote lookup
            ds._data_store[(perp, usdt, "minute")] = data_perp
            assert ds.find_asset_in_data_store(perp, usd, "minute") == (perp, usdt, "minute")

            # Custom non-standard timestep unit + None data_obj skipped + unhashable asset
            ds._data_store[(aapl, usd, "second")] = None
            assert ds.find_asset_in_data_store(aapl, None, "second") is None
            ds._data_store[(aapl, usd, "second")] = SimpleNamespace(timestep="second")
            assert ds.find_asset_in_data_store(aapl, None, "second") == (aapl, usd, "second")
            # Trigger cache_key = None exception fallback when cache lookup raises
            orig_cache = ds._find_asset_in_data_store_cache
            ds._find_asset_in_data_store_cache = None
            assert ds.find_asset_in_data_store(aapl, None, "1m") == (aapl, usd)
            ds._find_asset_in_data_store_cache = orig_cache

            # parse_timestep_qty_and_unit raising Exception fallback
            with patch("lumibot.data_sources.pandas_data.parse_timestep_qty_and_unit", side_effect=RuntimeError("bad")):
                assert ds.find_asset_in_data_store(aapl, None, "custom") is None
            with patch("lumibot.data_sources.pandas_data.parse_timestep_qty_and_unit", return_value=("bad_int", "m")):
                assert ds.find_asset_in_data_store(aapl, None, "1m") == (aapl, usd)

            # get_last_price: valid, get_last_prices, NaN, None, non-positive, non-floatable, exception, missing + seed
            p = ds.get_last_price(aapl)
            assert p is not None and p > 0
            assert ds.get_last_prices([aapl])[aapl] == p

            fake_data = MagicMock()
            fake_data.timestep = "minute"
            ds._data_store[(spx, usd)] = fake_data
            ds._find_asset_in_data_store_cache.clear()
            fake_data.get_last_price.return_value = float("nan")
            assert ds.get_last_price(spx) is None
            fake_data.get_last_price.return_value = None
            assert ds.get_last_price(spx) is None
            fake_data.get_last_price.return_value = -5.0
            assert ds.get_last_price(spx) is None
            fake_data.get_last_price.side_effect = RuntimeError("broken")
            assert ds.get_last_price(spx) is None

            # NaN for non-index stock
            msft = Asset("MSFT")
            fake_stock = MagicMock()
            fake_stock.timestep = "minute"
            fake_stock.get_last_price.return_value = float("nan")
            ds._data_store[(msft, usd)] = fake_stock
            assert ds.get_last_price(msft) is None

            # Missing stock & missing INDEX triggers seeding attempt (including raising)
            missing_idx = Asset("VIX", asset_type=Asset.AssetType.INDEX)
            assert ds.get_last_price(missing_idx) is None
            with patch.object(ds, "get_historical_prices", side_effect=RuntimeError("seed fail")):
                assert ds.get_last_price(Asset("ZZZ")) is None

            # get_quote: valid, non-positive bid/ask stripped, non-numeric bid, NaN dict, missing asset
            q = ds.get_quote(aapl)
            assert isinstance(q, Quote) and q.price is not None

            fake_q = MagicMock()
            fake_q.timestep = "minute"
            fake_q.get_quote.return_value = {"close": 100.0, "bid": 0.0, "ask": "bad_ask", "volume": 10}
            ds._data_store[(msft, usd)] = fake_q
            q_clean = ds.get_quote(msft)
            assert q_clean.bid is None
            fake_q.get_quote.return_value = float("nan")
            assert ds.get_quote(msft).price is None
            assert ds.get_quote(Asset("MISSING")).price is None

            # _pull_source_symbol_bars, _pull_source_symbol_bars_between_dates, _pull_source_bars
            bars = ds.get_historical_prices("AAPL", 3, timestep=None, exchange="NYSE")
            assert isinstance(bars, Bars) and len(bars.df) == 3

            # Missing asset warning gated to first encounter (regular + INDEX)
            assert ds._pull_source_symbol_bars(Asset("NOPE"), 3) is None
            assert ds._pull_source_symbol_bars(Asset("NOPE"), 3) is None
            assert ds._pull_source_symbol_bars(Asset("NDX", asset_type=Asset.AssetType.INDEX), 3) is None

            # data.get_bars raising ValueError -> returns None
            fake_q.get_bars.side_effect = ValueError("too few bars")
            assert ds._pull_source_symbol_bars(msft, 3) is None

            # _pull_source_symbol_bars_between_dates: valid, ValueError, missing stock & INDEX
            between = ds._pull_source_symbol_bars_between_dates(
                aapl,
                timestep="minute",
                start_date=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
                end_date=NY_TZ.localize(datetime(2024, 1, 2, 9, 35)),
            )
            assert between is not None and not between.empty
            fake_q.get_bars_between_dates.side_effect = ValueError("bad range")
            assert ds._pull_source_symbol_bars_between_dates(msft) is None
            assert ds._pull_source_symbol_bars_between_dates(Asset("NOPE2")) is None
            assert ds._pull_source_symbol_bars_between_dates(Asset("RUT", asset_type=Asset.AssetType.INDEX)) is None

            # _pull_source_bars drops missing assets
            pulled = ds._pull_source_bars([aapl, Asset("NOPE")], 2, timestep="minute")
            assert aapl in pulled and Asset("NOPE") not in pulled

            # _parse_source_symbol_bars with tuple asset
            tuple_bars = ds._parse_source_symbol_bars(df_min.head(2), (aapl, usd))
            assert tuple_bars.asset == aapl and tuple_bars.quote == usd

            # get_historical_prices returning float passthrough and None
            with patch.object(ds, "_pull_source_symbol_bars", return_value=42.5):
                assert ds.get_historical_prices(aapl, 1) == 42.5
            with patch.object(ds, "_pull_source_symbol_bars", return_value=None):
                assert ds.get_historical_prices(aapl, 1) is None

            # get_chains filters to matching option symbol
            chains = ds.get_chains(aapl)
            assert chains["Multiplier"] == 100
            assert chains["Exchange"] == "SMART"
            assert chains["Chains"]["CALL"][date(2024, 6, 21)] == [150.0]
            assert chains["Chains"]["PUT"][date(2024, 6, 21)] == [140.0]

            # get_start_datetime_and_ts_unit (day vs minute, explicit start_dt vs default)
            sd1, u1 = ds.get_start_datetime_and_ts_unit(10, "day")
            assert u1 == "day" and sd1 < ds.datetime_start
            sd2, u2 = ds.get_start_datetime_and_ts_unit(30, "minute", start_dt=NY_TZ.localize(datetime(2024, 2, 1, 10, 0)))
            assert u2 == "minute" and sd2 == NY_TZ.localize(datetime(2024, 2, 1, 10, 0)) - timedelta(minutes=30, days=5)

            # get_yesterday_dividend(s) delegation
            ds._datetime = NY_TZ.localize(datetime(2024, 1, 3, 9, 30))
            assert ds.get_yesterday_dividends([aapl])[aapl] == 0.25
            with patch.object(ds, "get_historical_prices", return_value=Bars(df_day, "PANDAS", aapl)):
                assert ds.get_yesterday_dividend(aapl) == 0.0
        finally:
            ds.shutdown()

    @pytest.mark.xfail(
        strict=True,
        reason="Production bug in PandasData.get_last_price: non-numeric underlying values are returned verbatim instead of None",
    )
    def test_get_last_price_non_numeric_should_return_none(self):
        spx = Asset("SPX", asset_type=Asset.AssetType.INDEX)
        usd = Asset("USD", "forex")
        ds = PandasData(
            datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
            datetime_end=NY_TZ.localize(datetime(2024, 1, 2, 10, 0)),
            pandas_data={},
            show_progress_bar=False,
        )
        try:
            ds._datetime = NY_TZ.localize(datetime(2024, 1, 2, 9, 45))
            fake_data = MagicMock()
            fake_data.timestep = "minute"
            fake_data.get_last_price.return_value = "opaque_price"
            ds._data_store[(spx, usd)] = fake_data
            ds._find_asset_in_data_store_cache.clear()
            assert ds.get_last_price(spx) is None
        finally:
            ds.shutdown()


# ===========================================================================
# 5. polars_data.py
# ===========================================================================


class TestPolarsData:
    def test_init_load_clean_trading_times_and_asset_lookup(self):
        aapl = Asset("AAPL")
        msft = Asset("MSFT")
        usd = Asset("USD", "forex")

        pl_df1 = _make_polars_df("2024-01-02 09:30:00", periods=30, freq="1min")
        pl_df2 = _make_polars_df("2024-01-02 09:35:00", periods=30, freq="1min", base_price=200.0)
        dp1 = DataPolars(aapl, pl_df1, timestep="minute")
        dp2 = DataPolars(msft, pl_df2, timestep="minute", quote=usd)

        # _set_pandas_data_keys tuple, dict, list, invalid
        assert (aapl, usd) in PolarsData._set_pandas_data_keys([SimpleNamespace(asset=(aapl, usd), quote=None)])
        with pytest.raises(ValueError, match="Asset must be"):
            PolarsData._set_pandas_data_keys([SimpleNamespace(asset=123, quote=None)])

        ds = PolarsData(
            datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
            datetime_end=NY_TZ.localize(datetime(2024, 1, 2, 10, 30)),
            pandas_data={aapl: dp1, msft: dp2},
            show_progress_bar=False,
        )
        try:
            pcal = ds.load_data()
            assert not pcal.empty
            assert len(ds.get_assets()) == 2

            # clean_trading_times with naive dt_index and naive pcal columns & daily timestep
            naive_idx = pd.date_range("2024-01-02 09:30:00", periods=3, freq="1min")
            naive_pcal = pd.DataFrame(
                {
                    "market_open": [datetime(2024, 1, 2, 9, 30)],
                    "market_close": [datetime(2024, 1, 2, 9, 35)],
                },
                index=pd.DatetimeIndex([datetime(2024, 1, 2)]),
            )
            cleaned_min = ds.clean_trading_times(naive_idx, naive_pcal)
            assert len(cleaned_min) == 3

            ds._timestep = "day"
            cleaned_day = ds.clean_trading_times(naive_idx, naive_pcal)
            assert len(cleaned_day) == 3

            # Empty store -> dummy index & dummy pcal
            ds_empty = PolarsData(
                datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
                datetime_end=NY_TZ.localize(datetime(2024, 1, 2, 9, 35)),
                show_progress_bar=False,
            )
            ds_empty.load_data()
            ds_empty._date_index = pd.DatetimeIndex([])
            assert not ds_empty.get_trading_days_pandas().empty
            ds_empty.shutdown()

            # update_date_index boundary ValueErrors
            ds_early = PolarsData(
                datetime_start=NY_TZ.localize(datetime(2023, 1, 1)),
                datetime_end=NY_TZ.localize(datetime(2023, 1, 2)),
                pandas_data=[dp1],
                show_progress_bar=False,
            )
            with pytest.raises(ValueError, match="earliest data"):
                ds_early.update_date_index()
            ds_early.shutdown()

            ds_late = PolarsData(
                datetime_start=NY_TZ.localize(datetime(2025, 1, 1)),
                datetime_end=NY_TZ.localize(datetime(2025, 1, 2)),
                pandas_data=[dp1],
                show_progress_bar=False,
            )
            with pytest.raises(ValueError, match="latest data"):
                ds_late.update_date_index()
            ds_late.shutdown()

            # get_asset_by_name / get_asset_by_symbol
            na = _NamedKey(name="A", symbol="AAPL", asset_type="stock")
            nb = _NamedKey(name="B", symbol="AAPL", asset_type="option")
            ds._data_store = OrderedDict([(na, dp1), (nb, dp2)])
            assert ds.get_asset_by_name("A") == [na]
            assert ds.get_asset_by_symbol("AAPL") == [na, nb]
            assert ds.get_asset_by_symbol("AAPL", asset_type="stock") == [na]
        finally:
            ds.shutdown()

    def test_trimming_aggregation_cache_and_memory_eviction(self):
        aapl = Asset("AAPL")
        msft = Asset("MSFT")
        usd = Asset("USD", "forex")
        pl_df = _make_polars_df("2024-01-02 09:30:00", periods=120, freq="1min")
        dp = DataPolars(aapl, pl_df, timestep="minute")

        ds = PolarsData(
            datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
            datetime_end=NY_TZ.localize(datetime(2024, 1, 2, 12, 0)),
            pandas_data=[dp],
            show_progress_bar=False,
        )
        try:
            ds._datetime = NY_TZ.localize(datetime(2024, 1, 2, 11, 25))

            # _trim_cached_data: below threshold returns early
            ds._TRIM_FREQUENCY_BARS = 2
            ds._HISTORY_WINDOW_BARS = 10
            ds._trim_cached_data()
            assert ds._trim_iteration_count == 1

            # Add non-trimmable item & failing trim item alongside DataPolars
            non_trim = SimpleNamespace(timestep="minute")
            failing_trim = SimpleNamespace(timestep="minute", trim_before=MagicMock(side_effect=RuntimeError("trim err")))
            ds._data_store[(msft, usd)] = non_trim
            ds._data_store[(Asset("FAIL"), usd)] = failing_trim
            ds._trim_cached_data()
            assert ds._trim_iteration_count == 0
            # Rebuild fresh DataPolars for aggregation tests
            dp_fresh = DataPolars(aapl, pl_df, timestep="minute")
            ds._data_store = OrderedDict([((aapl, usd), dp_fresh)])

            # _get_aggregation_cache_key (plain and tuple)
            assert ds._get_aggregation_cache_key(aapl, usd, "5 minutes") == (aapl, usd, "5 minutes")
            assert ds._get_aggregation_cache_key((aapl, usd), None, "5 minutes") == (aapl, usd, "5 minutes")

            # _aggregate_polars_bars edge cases & valid aggregation
            assert ds._aggregate_polars_bars(SimpleNamespace(), "5 minutes") is None
            assert ds._aggregate_polars_bars(SimpleNamespace(polars_df=pl.DataFrame()), "5 minutes") is None
            assert ds._aggregate_polars_bars(dp_fresh, "3 minutes") is None
            # Exception path (broken polars_df)
            assert ds._aggregate_polars_bars(SimpleNamespace(polars_df=pl.DataFrame({"x": [1]})), "5 minutes") is None

            agg5 = ds._aggregate_polars_bars(dp_fresh, "5 minutes")
            assert agg5 is not None and agg5.height > 0

            # _get_or_aggregate_bars: miss -> caches -> hit -> missing asset -> non-DataPolars -> unsupported ts
            got1 = ds._get_or_aggregate_bars(aapl, usd, 5, "minute", "5 minutes")
            assert got1 is not None
            got2 = ds._get_or_aggregate_bars(aapl, usd, 5, "minute", "5 minutes")
            assert got2 is got1
            assert ds._get_or_aggregate_bars(Asset("MISSING"), usd, 5, "minute", "5 minutes") is None
            ds._data_store[(msft, usd)] = SimpleNamespace(timestep="minute")
            assert ds._get_or_aggregate_bars(msft, usd, 5, "minute", "5 minutes") is None
            assert ds._get_or_aggregate_bars(aapl, usd, 5, "minute", "3 minutes") is None

            # _enforce_memory_limits
            # Skipped when _trim_iteration_count != 0
            ds._trim_iteration_count = 1
            ds._enforce_memory_limits()
            ds._trim_iteration_count = 0

            # Under limit -> no eviction
            ds.MAX_STORAGE_BYTES = 100_000_000
            ds._enforce_memory_limits()
            assert len(ds._aggregated_cache) == 1

            # Over limit -> evicts aggregated_cache (both normal & no-estimated_size), then data_store (non-polars, empty, normal)
            ds._aggregated_cache[("nosize", usd, "5 minutes")] = object()
            ds._data_store[(Asset("EMPTY"), usd)] = SimpleNamespace(polars_df=pl.DataFrame())
            # Move heavy DataPolars item to the end so LRU evicts non-polars & empty items first
            ds._data_store.move_to_end((aapl, usd))
            ds.MAX_STORAGE_BYTES = 1
            ds._enforce_memory_limits()
            assert len(ds._aggregated_cache) == 0
            assert len(ds._data_store) == 0

            # Exception caught cleanly in _enforce_memory_limits
            class BadStore:
                def values(self):
                    raise RuntimeError("boom")

            ds._data_store = BadStore()
            ds._enforce_memory_limits()
        finally:
            ds.shutdown()

    def test_prices_quotes_pull_bars_polars_agg_and_chains(self):
        aapl = Asset("AAPL")
        msft = Asset("MSFT")
        spx = Asset("SPX", asset_type=Asset.AssetType.INDEX)
        usd = Asset("USD", "forex")
        opt_c = Asset("AAPL", asset_type="option", expiration=date(2024, 6, 21), strike=150.0, right="CALL")
        opt_other = Asset("MSFT", asset_type="option", expiration=date(2024, 6, 21), strike=300.0, right="CALL")

        pl_df = _make_polars_df("2024-01-02 09:30:00", periods=120, freq="1min")
        dp = DataPolars(aapl, pl_df, timestep="minute")
        dp_opt = DataPolars(opt_c, pl_df.head(5), timestep="minute")
        dp_other = DataPolars(opt_other, pl_df.head(5), timestep="minute")

        ds = PolarsData(
            datetime_start=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
            datetime_end=NY_TZ.localize(datetime(2024, 1, 2, 12, 0)),
            pandas_data=[dp, dp_opt, dp_other],
            show_progress_bar=False,
        )
        try:
            ds._datetime = NY_TZ.localize(datetime(2024, 1, 2, 11, 0))

            # get_last_price & get_last_prices & get_quote
            lp = ds.get_last_price(aapl)
            assert lp is not None
            assert ds.get_last_prices([aapl])[aapl] == lp

            fake = MagicMock()
            fake.get_last_price.return_value = float("nan")
            fake.get_quote.return_value = {
                "close": 105.0,
                "bid": 104.9,
                "ask": 105.1,
                "volume": 500,
                "bid_size": 10,
                "ask_size": 20,
            }
            ds._data_store[(spx, usd)] = fake
            assert ds.get_last_price(spx) is None
            q = ds.get_quote(spx)
            assert q.price == 105.0 and q.bid == 104.9
            fake.get_quote.return_value = float("nan")
            assert ds.get_quote(spx).price is None

            fake_stock = MagicMock()
            fake_stock.get_last_price.return_value = float("nan")
            ds._data_store[(msft, usd)] = fake_stock
            assert ds.get_last_price(msft) is None
            fake_stock.get_last_price.side_effect = RuntimeError("fail")
            assert ds.get_last_price(msft) is None

            # Missing stock & INDEX
            assert ds.get_last_price(Asset("VIX", asset_type=Asset.AssetType.INDEX)) is None
            assert ds.get_last_price(Asset("NOPE")) is None
            assert ds.get_quote(Asset("NOPE")).price is None

            # _get_polars_data_entry: exact quote, USD fallback, linear scan, miss
            dp_5m = DataPolars(aapl, _make_polars_df("2024-01-02 09:30:00", periods=20, freq="5min"), timestep="minute")
            dp_5m.timestep = "5 minutes"
            eur = Asset("EUR", "forex")
            ds._polars_data = {
                (aapl, eur, "5 minutes"): dp_5m,
                (aapl, usd, "hour"): dp_5m,
            }
            assert ds._get_polars_data_entry(aapl, eur, "5 minutes") is dp_5m
            assert ds._get_polars_data_entry(aapl, None, "hour") is dp_5m
            # Linear scan when quote is None and cached key uses non-USD quote
            assert ds._get_polars_data_entry(aapl, None, "5 minutes") is dp_5m
            assert ds._get_polars_data_entry(msft, None, "5 minutes") is None
            ds._polars_data = {}

            # find_asset_in_data_store with timestep & quote
            ds._data_store[(aapl, usd, "minute")] = dp
            assert ds.find_asset_in_data_store(aapl, eur, "minute") == (aapl, usd, "minute")
            assert ds.find_asset_in_data_store(aapl, usd) == (aapl, usd)
            assert ds.find_asset_in_data_store(Asset("NONE")) is None

            # _pull_source_symbol_bars via aggregated cache:
            # 1) int timeshift + aware now + aware polars tz -> sufficient rows
            bars_5m = ds.get_historical_prices("AAPL", 5, timestep="5 minutes", timeshift=-1, exchange="ARCA", return_polars=True)
            assert isinstance(bars_5m, Bars) and len(bars_5m) == 5

            # 2) timedelta timeshift + naive now
            ds._datetime = datetime(2024, 1, 2, 16, 0)  # naive -> localized UTC
            bars_5m_td = ds.get_historical_prices(aapl, 3, timestep="5 minutes", timeshift=timedelta(minutes=-5))
            assert isinstance(bars_5m_td, Bars) and len(bars_5m_td) == 3

            # 3) insufficient rows -> evicts cache, checks direct_match, falls back to get_bars
            ds._datetime = NY_TZ.localize(datetime(2024, 1, 2, 11, 0))
            ds._aggregated_cache[(aapl, None, "hour")] = pl_df.head(1)
            ds._polars_data = {}
            res_fb = ds._pull_source_symbol_bars(aapl, 10, timestep="hour")
            assert res_fb is not None
            assert (aapl, None, "hour") not in ds._aggregated_cache
            # Also exercise direct_match found on post-eviction fallback
            dp_hour_fallback = MagicMock()
            dp_hour_fallback.timestep = "hour"
            dp_hour_fallback.get_bars.return_value = pl_df.head(5)
            ds._aggregated_cache[(aapl, None, "hour")] = pl_df.head(1)
            call_count = [0]
            orig_get_entry = ds._get_polars_data_entry

            def _entry_on_second_call(a, q, ts):
                call_count[0] += 1
                if call_count[0] >= 2:
                    return dp_hour_fallback
                return None

            with patch.object(ds, "_get_polars_data_entry", side_effect=_entry_on_second_call):
                assert ds._pull_source_symbol_bars(aapl, 10, timestep="hour") is not None
            assert orig_get_entry(aapl, None, "hour") is None

            # Direct match hit before aggregation when current_timestep != desired_timestep
            ds._polars_data = {(aapl, usd, "day"): dp_hour_fallback}
            res_direct = ds._pull_source_symbol_bars(aapl, 2, timestep="day")
            assert res_direct is not None
            ds._polars_data = {}

            # data.get_bars ValueError -> None
            fake_stock.timestep = "minute"
            fake_stock.get_bars.side_effect = ValueError("bad bars")
            assert ds._pull_source_symbol_bars(msft, 2, timestep="minute") is None

            # Missing asset warning (regular & INDEX)
            assert ds._pull_source_symbol_bars(Asset("NOPE"), 2) is None
            assert ds._pull_source_symbol_bars(Asset("VIX", asset_type=Asset.AssetType.INDEX), 2) is None

            # _pull_source_symbol_bars_between_dates: valid, ValueError, missing stock & INDEX
            res_between = ds._pull_source_symbol_bars_between_dates(
                aapl,
                timestep="minute",
                start_date=NY_TZ.localize(datetime(2024, 1, 2, 9, 30)),
                end_date=NY_TZ.localize(datetime(2024, 1, 2, 9, 40)),
            )
            assert res_between is not None
            fake_stock.get_bars_between_dates.side_effect = ValueError("bad range")
            assert ds._pull_source_symbol_bars_between_dates(msft) is None
            assert ds._pull_source_symbol_bars_between_dates(Asset("NOPE")) is None
            assert ds._pull_source_symbol_bars_between_dates(Asset("VIX", asset_type=Asset.AssetType.INDEX)) is None

            # _pull_source_bars & _parse_source_symbol_bars (tuple) & get_historical_prices float/None/default timestep
            pulled = ds._pull_source_bars([aapl, Asset("NOPE")], 2, timestep="minute")
            assert aapl in pulled and Asset("NOPE") not in pulled

            tb = ds._parse_source_symbol_bars(pl_df.head(2), (aapl, usd), return_polars=False)
            assert tb.asset == aapl and tb.quote == usd

            assert ds.get_historical_prices(aapl, 2, timestep=None) is not None
            with patch.object(ds, "_pull_source_symbol_bars", return_value=12.34):
                assert ds.get_historical_prices(aapl, 1) == 12.34
            with patch.object(ds, "_pull_source_symbol_bars", return_value=None):
                assert ds.get_historical_prices(aapl, 1) is None

            # get_yesterday_dividend(s) no-ops
            assert ds.get_yesterday_dividend(aapl) is None
            assert ds.get_yesterday_dividends([aapl]) is None

            # get_chains
            chains = ds.get_chains(aapl)
            assert chains["Chains"]["CALL"][date(2024, 6, 21)] == [150.0]

            # get_start_datetime_and_ts_unit
            sd_d, u_d = ds.get_start_datetime_and_ts_unit(10, "day")
            assert u_d == "day" and sd_d < ds.datetime_start
            sd_m, u_m = ds.get_start_datetime_and_ts_unit(15, "minute", start_dt=NY_TZ.localize(datetime(2024, 2, 1, 10, 0)))
            assert u_m == "minute"
        finally:
            ds.shutdown()
