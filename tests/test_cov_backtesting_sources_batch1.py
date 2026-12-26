"""Comprehensive offline unit tests for backtesting data sources & helpers (batch 1).

Covers:
1. lumibot/backtesting/data_provenance.py
2. lumibot/backtesting/budget.py
3. lumibot/backtesting/projectx_backtesting.py
4. lumibot/backtesting/broker_history_backtesting.py
5. lumibot/backtesting/polygon_backtesting.py
6. lumibot/backtesting/polymarket_backtesting.py
7. lumibot/backtesting/databento_backtesting_pandas.py
8. lumibot/backtesting/databento_backtesting_polars.py
"""

from __future__ import annotations

import datetime
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import polars as pl
import pytest
import pytz
from massive.exceptions import BadResponse

from lumibot.backtesting import (
    budget,
    data_provenance,
    polygon_backtesting,
    projectx_backtesting,
)
from lumibot.backtesting.broker_history_backtesting import (
    BrokerHistoryBacktesting,
    SchwabHistoryBacktesting,
    TradierHistoryBacktesting,
    WebullHistoryBacktesting,
)
from lumibot.backtesting.databento_backtesting_pandas import DataBentoDataBacktestingPandas
from lumibot.backtesting.databento_backtesting_polars import DataBentoDataBacktestingPolars
from lumibot.backtesting.polygon_backtesting import PolygonDataBacktesting
from lumibot.backtesting.polymarket_backtesting import PolymarketBacktesting
from lumibot.backtesting.projectx_backtesting import ProjectXBacktesting
from lumibot.entities import Asset, Bars, Data, Order
from lumibot.entities.data_polars import DataPolars
from lumibot.tools import broker_history, databento_helper, databento_helper_polars, polygon_helper, shared_bar_cache
from lumibot.tools.broker_history import BrokerHistoryUnavailable
from lumibot.tools.databento_helper import DataBentoAuthenticationError as PandasAuthError
from lumibot.tools.databento_helper_polars import DataBentoAuthenticationError as PolarsAuthError

NY_TZ = pytz.timezone("America/New_York")


# =============================================================================
# Shared helpers
# =============================================================================


def _make_pandas_bars(
    start: datetime.datetime,
    periods: int = 30,
    freq: str = "1min",
    tz=NY_TZ,
    base_price: float = 100.0,
    with_quotes: bool = False,
) -> pd.DataFrame:
    idx = pd.date_range(start=start, periods=periods, freq=freq, tz=tz, name="datetime")
    opens = [base_price + i * 0.5 for i in range(periods)]
    data = {
        "open": opens,
        "high": [o + 1.0 for o in opens],
        "low": [o - 1.0 for o in opens],
        "close": [o + 0.25 for o in opens],
        "volume": [1000.0 + i * 10 for i in range(periods)],
    }
    if with_quotes:
        data["bid"] = [o + 0.20 for o in opens]
        data["ask"] = [o + 0.30 for o in opens]
    return pd.DataFrame(data, index=idx)


def _make_polars_bars(
    start: datetime.datetime,
    periods: int = 30,
    step: datetime.timedelta = datetime.timedelta(minutes=1),
    tz: str | None = "UTC",
    base_price: float = 100.0,
    with_quotes: bool = False,
) -> pl.DataFrame:
    times = [start + step * i for i in range(periods)]
    opens = [base_price + i * 0.5 for i in range(periods)]
    data = {
        "datetime": times,
        "open": opens,
        "high": [o + 1.0 for o in opens],
        "low": [o - 1.0 for o in opens],
        "close": [o + 0.25 for o in opens],
        "volume": [1000.0 + i * 10 for i in range(periods)],
    }
    if with_quotes:
        data["bid"] = [o + 0.20 for o in opens]
        data["ask"] = [o + 0.30 for o in opens]
    df = pl.DataFrame(data)
    if tz:
        return df.with_columns(pl.col("datetime").cast(pl.Datetime("us", tz)))
    return df.with_columns(pl.col("datetime").cast(pl.Datetime("us")))


# =============================================================================
# 1. data_provenance.py
# =============================================================================


class TestDataProvenance:
    def test_policy_version_and_infer_vendor(self, monkeypatch):
        monkeypatch.delenv("BOTSPOT_DATA_ROUTING_POLICY", raising=False)
        assert data_provenance._policy_version() is None

        monkeypatch.setenv("BOTSPOT_DATA_ROUTING_POLICY", "not-json")
        assert data_provenance._policy_version() is None

        monkeypatch.setenv("BOTSPOT_DATA_ROUTING_POLICY", "[]")
        assert data_provenance._policy_version() is None

        monkeypatch.setenv("BOTSPOT_DATA_ROUTING_POLICY", json.dumps({"other": 1}))
        assert data_provenance._policy_version() is None

        monkeypatch.setenv("BOTSPOT_DATA_ROUTING_POLICY", json.dumps({"version": "2026-01"}))
        assert data_provenance._policy_version() == "2026-01"

        assert data_provenance._infer_vendor("YahooDataBacktesting") == "yahoo"
        assert data_provenance._infer_vendor("ThetaDataBacktestingPandas") == "thetadata"
        assert data_provenance._infer_vendor("InteractiveBrokersRESTBacktesting") == "interactive-brokers"
        assert data_provenance._infer_vendor("IbkrDataBacktesting") == "interactive-brokers"
        assert data_provenance._infer_vendor("CcxtBacktesting") == "ccxt"
        assert data_provenance._infer_vendor("CoinbaseBacktesting") == "coinbase"
        assert data_provenance._infer_vendor("PolygonDataBacktesting") == "polygon"
        assert data_provenance._infer_vendor("AlpacaBacktesting") == "alpaca"
        assert data_provenance._infer_vendor("DataBentoDataBacktestingPolars") == "databento"
        assert data_provenance._infer_vendor("CustomFooDataBacktesting") == "customfoo"
        assert data_provenance._infer_vendor("CustomBarBacktesting") == "custombar"

    def test_build_and_write_provenance(self, monkeypatch, tmp_path):
        monkeypatch.setenv("BOTSPOT_DATA_ROUTING_POLICY", json.dumps({"version": "v3"}))

        class _RichSource:
            def get_data_provenance(self):
                return {
                    "observedRoutes": [
                        "ignore-me",
                        {"unknown": "dropped"},
                        {
                            "assetClass": "crypto",
                            "symbol": "BTC",
                            "adapter": "CoinbaseBacktesting",
                            "vendor": "coinbase",
                            "priceSource": "coinbase",
                            "servedSymbol": "BTC-USD",
                            "nested": {"ignored": True},
                            "exchange": None,
                        },
                    ],
                    "notices": [
                        "skip",
                        {"bad": "skip"},
                        {"kind": "gap", "source": "coinbase", "symbol": "BTC", "message": "partial", "extra": [1]},
                    ],
                }

        prov = data_provenance.build_backtest_data_provenance(
            _RichSource(),
            fill_price_counts={"quote": 4, "estimated": 1, "bad": "ignore"},
            valuation_mark_counts={"real": 10, "estimated": 2},
        )
        assert prov["policyVersion"] == "v3"
        assert prov["selection"] == "BotSpot Auto"
        assert len(prov["observedRoutes"]) == 1
        assert prov["observedRoutes"][0]["servedSymbol"] == "BTC-USD"
        assert len(prov["notices"]) == 1
        assert prov["optionFillPrices"] == {"quote": 4, "estimated": 1}
        assert prov["optionValuationMarks"] == {"real": 10, "estimated": 2}

        # Failing getter falls back to class name + inferred vendor
        monkeypatch.delenv("BOTSPOT_DATA_ROUTING_POLICY", raising=False)

        class YahooCustomDataBacktesting:
            def get_data_provenance(self):
                raise RuntimeError("boom")

        artifact = data_provenance.write_backtest_data_provenance(YahooCustomDataBacktesting(), tmp_path / "out")
        assert artifact.exists()
        saved = json.loads(artifact.read_text(encoding="utf-8"))
        assert saved["selection"] == "Explicit data source"
        assert saved["observedRoutes"] == [{"adapter": "YahooCustomDataBacktesting", "vendor": "yahoo"}]
        assert "notices" not in saved

        # Non-dict getter return also falls back cleanly
        class PolygonCustom:
            def get_data_provenance(self):
                return "not-a-dict"

        prov2 = data_provenance.build_backtest_data_provenance(PolygonCustom())
        assert prov2["observedRoutes"][0]["vendor"] == "polygon"


# =============================================================================
# 2. budget.py
# =============================================================================


class TestBudgetConversion:
    def test_time_relation_all_cases(self):
        start_aware = datetime.datetime(2025, 6, 10, 12, 0, tzinfo=datetime.timezone.utc)
        start_naive = datetime.datetime(2025, 6, 10, 12, 0)

        assert budget._time_relation(None, start_aware) == "unspecified"
        assert budget._time_relation("2025-06-10", None) == "unspecified"

        assert budget._time_relation(datetime.date(2025, 6, 9), start_aware) == "date_before_start"
        assert budget._time_relation(datetime.date(2025, 6, 10), start_aware) == "date_at_start"
        assert budget._time_relation(datetime.date(2025, 6, 11), start_aware) == "date_after_start"

        assert budget._time_relation("2025-06-09", start_aware) == "date_before_start"
        assert budget._time_relation("2025-06-10", start_aware) == "date_at_start"
        assert budget._time_relation("2025-06-11", start_aware) == "date_after_start"

        assert budget._time_relation("2025-06-10T11:00:00Z", start_aware) == "before_start"
        assert budget._time_relation("2025-06-10T12:00:00Z", start_aware) == "at_start"
        assert budget._time_relation("2025-06-10T13:00:00Z", start_aware) == "after_start"
        assert budget._time_relation(start_aware, start_aware) == "at_start"

        # Naive datetime or naive start -> unspecified
        assert budget._time_relation(start_naive, start_aware) == "unspecified"
        assert budget._time_relation(start_aware, start_naive) == "unspecified"
        # Invalid string -> unspecified
        assert budget._time_relation("not-a-date", start_aware) == "unspecified"

    def test_convert_backtest_budget_validation_and_happy_paths(self):
        usd = Asset("USD", "forex")
        usdt = Asset("USDT", "crypto")
        start = datetime.datetime(2025, 6, 10, 12, 0, tzinfo=datetime.timezone.utc)

        # None conversion and ignored env values
        assert budget.convert_backtest_budget(10000, usd, None) == (10000, None)
        assert budget.convert_backtest_budget(10000, usd, None, environment_value="   ") == (10000, None)
        assert budget.convert_backtest_budget(10000, usd, None, environment_value="null") == (10000, None)

        # Bad env JSON
        with pytest.raises(ValueError, match="must be a JSON conversion record"):
            budget.convert_backtest_budget(10000, usd, None, environment_value="{bad")

        # Non-mapping conversion
        with pytest.raises(ValueError, match="must be a conversion record"):
            budget.convert_backtest_budget(10000, usd, ["bad"])

        # Missing amount
        with pytest.raises(ValueError, match="explicit budget amount"):
            budget.convert_backtest_budget(None, usd, {"budget_currency": "EUR", "quote_currency": "USD", "quote_per_budget": 1.1})

        # Missing budget_currency / quote_currency / mismatch
        with pytest.raises(ValueError, match="budget_currency"):
            budget.convert_backtest_budget(1000, usd, {"budget_currency": " ", "quote_currency": "USD", "quote_per_budget": 1.1})
        with pytest.raises(ValueError, match="quote currency"):
            budget.convert_backtest_budget(1000, usd, {"budget_currency": "EUR", "quote_currency": "", "quote_per_budget": 1.1})
        with pytest.raises(ValueError, match="must match quote_asset"):
            budget.convert_backtest_budget(1000, usd, {"budget_currency": "EUR", "quote_currency": "USDT", "quote_per_budget": 1.1})

        # Invalid rates & non-finite amounts
        for bad_rate in (0, -2, "nan", "Infinity", "abc"):
            with pytest.raises(ValueError, match="positive finite"):
                budget.convert_backtest_budget(
                    1000, usd, {"budget_currency": "EUR", "quote_currency": "USD", "quote_per_budget": bad_rate}
                )
        with pytest.raises(ValueError, match="must be finite"):
            budget.convert_backtest_budget(
                float("inf"), usd, {"budget_currency": "EUR", "quote_currency": "USD", "quote_per_budget": 1.1}
            )

        # Happy path via argument
        amt, receipt = budget.convert_backtest_budget(
            10000,
            usdt,
            {
                "budget_currency": "usd",
                "quote_currency": "usdt",
                "quote_per_budget": "1.001",
                "as_of": "2025-06-10",
                "source": "manual",
                "note": "approx",
            },
            start=start,
        )
        assert amt == pytest.approx(10010.0)
        assert receipt["supplied_by"] == "argument"
        assert receipt["budget_currency"] == "USD"
        assert receipt["quote_currency"] == "USDT"
        assert receipt["time_relation"] == "date_at_start"

        # Happy path via environment_value
        env_json = json.dumps({"budget_currency": "EUR", "quote_currency": "USD", "quote_per_budget": 1.2})
        amt2, rec2 = budget.convert_backtest_budget(500, usd, None, environment_value=env_json, start=start)
        assert amt2 == pytest.approx(600.0)
        assert rec2["supplied_by"] == "environment"
        assert rec2["time_relation"] == "unspecified"


# =============================================================================
# 3. projectx_backtesting.py
# =============================================================================


class TestProjectXBacktesting:
    def test_projectx_backtesting_full_flow(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 2, 10, 0))
        es = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        df = _make_pandas_bars(start - datetime.timedelta(minutes=5), periods=40, freq="1min", base_price=5000.0)

        fake_client = MagicMock()
        fake_px_data = MagicMock()
        fake_px_data.client = fake_client

        def fake_get_bars(asset, s, e, ts):
            if asset.symbol == "EMPTY":
                return Bars(pd.DataFrame(columns=["open", "high", "low", "close", "volume"]), "PROJECTX", asset)
            asset.multiplier = 50
            return Bars(df.copy(), "PROJECTX", asset)

        fake_px_data.get_bars_from_datetime.side_effect = fake_get_bars

        ds = ProjectXBacktesting(
            datetime_start=start,
            datetime_end=end,
            projectx_data=fake_px_data,
            assets=[es, "EMPTY"],
        )
        assert es.multiplier == 50
        assert len(ds._date_index) >= len(df)

        # Tuple asset + multiplier propagation on fresh equivalent Asset instance
        es2 = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        assert es2.multiplier == 1
        ds._ensure_asset((es2, Asset("USD", "forex")), length=2, timestep="minute")
        assert es2.multiplier == 50
        # Cached hit did not re-fetch ES
        assert sum(1 for c in fake_px_data.get_bars_from_datetime.call_args_list if c.args[0].symbol == "ES") == 1

        # Trigger deeper lookback with timestep="day"
        ds._ensure_asset(es, length=20, timestep="day")
        assert sum(1 for c in fake_px_data.get_bars_from_datetime.call_args_list if c.args[0].symbol == "ES") == 2

        # Exercise _pull_source_symbol_bars, get_last_price, get_quote, close
        ds._datetime = start + datetime.timedelta(minutes=5)
        bars_df = ds._pull_source_symbol_bars(es, length=3, timestep="minute")
        assert bars_df is not None
        assert ds.get_last_price(es) is not None
        assert ds.get_quote(es) is not None
        ds.close()
        fake_client.close.assert_called_once()

        # Lazy ProjectXData creation when projectx_data=None + close when None
        created = []

        class _FakePXData:
            def __init__(self, cfg):
                created.append(cfg)
                self.client = MagicMock()

            def get_bars_from_datetime(self, asset, s, e, ts):
                return None

        monkeypatch.setattr(projectx_backtesting, "ProjectXData", _FakePXData)
        ds2 = ProjectXBacktesting(datetime_start=start, datetime_end=end, config={"k": "v"})
        ds2.close()  # no-op when projectx_data is None
        ds2._ensure_asset(Asset("NQ", asset_type=Asset.AssetType.FUTURE))
        assert created == [{"k": "v"}]
        ds2.close()
        ds2.projectx_data.client.close.assert_called_once()

        # Preloaded pandas_data hits cached is not None and loaded is None early return
        pre_asset = Asset("CL", asset_type=Asset.AssetType.FUTURE)
        pre_data = Data(pre_asset, df.copy(), timestep="minute", quote=Asset("USD", "forex"))
        ds3 = ProjectXBacktesting(
            datetime_start=start,
            datetime_end=end,
            pandas_data={(pre_asset, Asset("USD", "forex")): pre_data},
            projectx_data=fake_px_data,
        )
        ds3._ensure_asset(pre_asset)


# =============================================================================
# 4. broker_history_backtesting.py
# =============================================================================


class _FakeHistoryAdapter:
    name = "schwab"
    title = "Schwab"
    scope = "scope-1"
    legacy_scope = "legacy-1"

    def __init__(self, frames_by_call=None):
        self.frames_by_call = list(frames_by_call or [])
        self.calls = []
        self.data_source = SimpleNamespace(option_symbol=lambda a: f"{a.symbol}_OPT")

    def check_asset(self, asset):
        if asset.asset_type == Asset.AssetType.FUTURE:
            raise BrokerHistoryUnavailable("Futures not supported")

    def intraday_unavailable(self, minutes):
        return BrokerHistoryUnavailable(f"Intraday {minutes}m unavailable")

    def check_daily_window(self, start_dt):
        if start_dt.year < 1990:
            raise BrokerHistoryUnavailable("Too far back")

    def daily_bars(self, symbol, start, end, kind=None):
        self.calls.append((symbol, start, end, kind))
        if self.frames_by_call:
            return self.frames_by_call.pop(0)
        return None


class TestBrokerHistoryBacktesting:
    def test_init_requires_broker_or_adapter_and_subclasses_use_make_adapter(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 10, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 20, 16, 0))

        with pytest.raises(ValueError, match="needs a broker"):
            BrokerHistoryBacktesting(start, end)

        seen = []

        def fake_make_adapter(name, cfg):
            seen.append((name, cfg))
            return _FakeHistoryAdapter()

        monkeypatch.setattr(broker_history, "make_adapter", fake_make_adapter)
        s = SchwabHistoryBacktesting(start, end, config={"token": "x"})
        t = TradierHistoryBacktesting(start, end, config="not-a-dict")
        assert seen == [("schwab", {"token": "x"}), ("tradier", None)]
        assert s.history_broker == "schwab"
        assert t._timestep == "day"

    def test_update_read_pull_and_errors(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 15, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 25, 16, 0))
        spy = Asset("SPY")

        # Initial window bars + an earlier stretch + a future bar that should be dropped
        idx_initial = pd.date_range("2025-01-06 16:00", periods=15, freq="1D", tz=NY_TZ)
        df_initial = pd.DataFrame(
            {"open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "volume": 1000.0},
            index=idx_initial,
        )
        # Include a future bar to test filtering
        future_row = pd.DataFrame(
            {"open": 999.0, "high": 999.0, "low": 999.0, "close": 999.0, "volume": 1.0},
            index=pd.DatetimeIndex([pd.Timestamp("2099-01-01 16:00", tz=NY_TZ)]),
        )
        df_with_future = pd.concat([df_initial, future_row])

        idx_earlier = pd.date_range("2024-12-01 16:00", periods=40, freq="1D", tz=NY_TZ)
        df_earlier = pd.DataFrame(
            {"open": 95.0, "high": 97.0, "low": 94.0, "close": 96.0, "volume": 900.0},
            index=idx_earlier,
        )

        adapter = _FakeHistoryAdapter([df_with_future, df_earlier, pd.DataFrame()])

        def fake_read_bars(series, start_utc, end_utc, fetch):
            return fetch(start_utc, end_utc)

        monkeypatch.setattr(shared_bar_cache, "read_bars", fake_read_bars)
        monkeypatch.setattr(shared_bar_cache, "to_timezone", lambda df, tz: df.tz_convert(tz))

        ds = BrokerHistoryBacktesting(start, end, adapter=adapter)
        ds._datetime = NY_TZ.localize(datetime.datetime(2025, 1, 20, 10, 0))

        # Intraday raises intraday_unavailable (both minute and hour)
        with pytest.raises(BrokerHistoryUnavailable, match="Intraday 1m"):
            ds._update_pandas_data(spy, None, 5, "minute", ds.get_datetime())
        with pytest.raises(BrokerHistoryUnavailable, match="Intraday 60m"):
            ds._update_pandas_data(spy, None, 5, "hour", ds.get_datetime())

        # Initial load + tuple asset + future bar dropped
        bars = ds._pull_source_symbol_bars((spy, Asset("USD", "forex")), length=3, timestep="day")
        assert bars is not None
        assert pd.Timestamp("2099-01-01 16:00", tz=NY_TZ) not in ds._loaded_frames[(spy, Asset("USD", "forex"))].index

        # Second call within already-loaded range hits cache (no new adapter call)
        calls_before = len(adapter.calls)
        ds.get_last_price(spy)
        assert len(adapter.calls) == calls_before

        # Longer lookback fetches only earlier stretch and concatenates
        ds._update_pandas_data(spy, None, 25, "day", ds.get_datetime())
        assert len(adapter.calls) == calls_before + 1

        # Even longer lookback where earlier fetch returns empty still retains existing frame
        ds._update_pandas_data(spy, None, 60, "day", ds.get_datetime())
        assert len(adapter.calls) == calls_before + 2

        # get_historical_prices_between_dates (valid & None response)
        hist = ds.get_historical_prices_between_dates(
            spy,
            timestep="day",
            start_date=NY_TZ.localize(datetime.datetime(2025, 1, 10, 9, 30)),
            end_date=NY_TZ.localize(datetime.datetime(2025, 1, 18, 16, 0)),
        )
        assert hist is not None

        monkeypatch.setattr(
            BrokerHistoryBacktesting.__mro__[1],
            "_pull_source_symbol_bars_between_dates",
            lambda *a, **k: None,
        )
        assert ds.get_historical_prices_between_dates(spy, timestep="day") is None

        # get_chains raises BrokerHistoryUnavailable
        with pytest.raises(BrokerHistoryUnavailable, match="option chains are not available"):
            ds.get_chains(spy)

        # Empty bars on brand-new symbol raises BrokerHistoryUnavailable
        with pytest.raises(BrokerHistoryUnavailable, match="returned no daily bars"):
            ds._update_pandas_data(Asset("MISSING"), None, 1, "day", ds.get_datetime())

    def test_webull_history_backtesting_all_asset_types(self):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 10, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 20, 16, 0))
        idx = pd.date_range("2025-01-08 16:00", periods=5, freq="1D", tz=NY_TZ)
        sample_df = pd.DataFrame({"open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "volume": 100.0}, index=idx)

        adapter = _FakeHistoryAdapter([sample_df, sample_df, sample_df, None])
        wb = WebullHistoryBacktesting(start, end, adapter=adapter)

        btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
        opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 1, 15), strike=200.0, right="CALL")
        aapl = Asset("AAPL")

        f_crypto = wb._read_daily(btc, pd.Timestamp(start), pd.Timestamp(end), quote=usd)
        f_opt = wb._read_daily(opt, pd.Timestamp(start), pd.Timestamp(end), quote=usd)
        f_stock = wb._read_daily(aapl, pd.Timestamp(start), pd.Timestamp(end), quote=usd)
        f_empty = wb._read_daily(aapl, pd.Timestamp(start), pd.Timestamp(end), quote=usd)

        assert f_crypto is not None and adapter.calls[0][0] == "BTCUSD" and adapter.calls[0][3] == "crypto"
        assert f_opt is not None and adapter.calls[1][0] == "AAPL_OPT" and adapter.calls[1][3] == "option"
        assert f_stock is not None and adapter.calls[2][0] == "AAPL"
        assert f_empty is None

        with pytest.raises(BrokerHistoryUnavailable, match="Historical chain snapshots are unavailable"):
            wb.get_chains(aapl)


# =============================================================================
# 5. polygon_backtesting.py
# =============================================================================


class TestPolygonDataBacktesting:
    def test_polygon_backtesting_all_paths(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 3, 16, 0))
        spy = Asset("SPY")
        qqq = Asset("QQQ")
        usd = Asset("USD", "forex")

        monkeypatch.setattr(polygon_backtesting.PolygonClient, "create", staticmethod(lambda api_key=None: MagicMock()))

        # Test _set_pandas_data_keys with dict/list and finest-interval alias preference
        df_min_early = _make_pandas_bars(start - datetime.timedelta(days=6), periods=10, freq="1min", base_price=499.0)
        df_min_live = _make_pandas_bars(start, periods=20, freq="1min", base_price=500.0)
        df_min = pd.concat([df_min_early, df_min_live])
        df_day = _make_pandas_bars(start - datetime.timedelta(days=10), periods=15, freq="1D", base_price=500.0)
        d_day = Data(spy, df_day, timestep="day", quote=usd)
        d_min = Data(spy, df_min, timestep="minute", quote=usd)

        keys_from_list = PolygonDataBacktesting._set_pandas_data_keys([d_day, d_min])
        assert keys_from_list[(spy, usd)] is d_min  # minute beats day
        keys_from_dict = PolygonDataBacktesting._set_pandas_data_keys({"a": d_min, "b": d_day})
        assert keys_from_dict[(spy, usd)] is d_min

        ds = PolygonDataBacktesting(datetime_start=start, datetime_end=end, api_key="test-key", max_memory=1)
        ds._datetime = start + datetime.timedelta(minutes=5)

        # Download minute bars -> triggers storage limit eviction
        fetch_calls = []

        def fake_get_price(api_key, asset, s, e, timespan, quote_asset):
            fetch_calls.append((asset.symbol, timespan))
            if asset.symbol == "SPY" and timespan == "minute":
                return df_min.copy()
            if asset.symbol == "SPY" and timespan == "day":
                return df_day.copy()
            if asset.symbol == "EMPTY":
                return pd.DataFrame()
            return df_min.copy()

        monkeypatch.setattr(polygon_helper, "get_price_data_from_polygon", fake_get_price)

        # With max_memory=1, enforce_storage_limit evicts after update
        ds._update_pandas_data(spy, usd, 2, "minute", ds.get_datetime())
        assert len(ds.pandas_data) == 0

        # Increase max_memory so data stays cached
        ds.MAX_STORAGE_BYTES = 10_000_000
        ds._update_pandas_data((spy, usd), None, 2, "minute", ds.get_datetime())
        assert (spy, usd, "minute") in ds.pandas_data
        assert (spy, usd) in ds.pandas_data

        # Cache hit on same interval & covered start
        before = len(fetch_calls)
        ds._update_pandas_data(spy, usd, 2, "minute", ds.get_datetime())
        assert len(fetch_calls) == before

        # Loading day bars after minute bars preserves minute as finest alias
        ds._update_pandas_data(spy, usd, 2, "day", ds.get_datetime())
        assert ds.pandas_data[(spy, usd)].timestep == "minute"
        assert (spy, usd, "day") in ds.pandas_data

        # Empty dataframe returns without adding key
        ds._update_pandas_data(Asset("EMPTY"), usd, 2, "minute", ds.get_datetime())
        assert (Asset("EMPTY"), usd, "minute") not in ds.pandas_data

        # Pull bars, get_historical_prices_between_dates, get_last_price, get_quote, get_chains
        pulled = ds._pull_source_symbol_bars(spy, length=2, timestep="minute")
        assert pulled is not None
        between = ds.get_historical_prices_between_dates(spy, timestep="minute", start_date=start, end_date=end)
        assert between is not None
        assert ds.get_last_price(spy, timestep="minute") is not None
        assert ds.get_quote(spy) is not None

        monkeypatch.setattr(polygon_helper, "get_chains_cached", lambda **kw: {"Multiplier": 100, "Chains": {}})
        assert ds.get_chains(spy) == {"Multiplier": 100, "Chains": {}}

        # None response in get_historical_prices_between_dates
        monkeypatch.setattr(
            PolygonDataBacktesting.__mro__[1],
            "_pull_source_symbol_bars_between_dates",
            lambda *a, **k: None,
        )
        assert ds.get_historical_prices_between_dates(spy, timestep="minute") is None

        # Error branches in _update_pandas_data
        monkeypatch.setattr(
            polygon_helper,
            "get_price_data_from_polygon",
            lambda *a, **k: (_ for _ in ()).throw(BadResponse("NOT_AUTHORIZED: plan does not cover")),
        )
        # Plan limitation logs error and returns cleanly (no raise)
        ds._update_pandas_data(qqq, usd, 2, "minute", ds.get_datetime())

        monkeypatch.setattr(
            polygon_helper,
            "get_price_data_from_polygon",
            lambda *a, **k: (_ for _ in ()).throw(BadResponse("Unknown API Key")),
        )
        with pytest.raises(Exception, match="API key is invalid"):
            ds._update_pandas_data(qqq, usd, 2, "minute", ds.get_datetime())

        monkeypatch.setattr(
            polygon_helper,
            "get_price_data_from_polygon",
            lambda *a, **k: (_ for _ in ()).throw(BadResponse("Rate limit 429")),
        )
        with pytest.raises(BadResponse):
            ds._update_pandas_data(qqq, usd, 2, "minute", ds.get_datetime())

        monkeypatch.setattr(
            polygon_helper,
            "get_price_data_from_polygon",
            lambda *a, **k: (_ for _ in ()).throw(RuntimeError("network down")),
        )
        with pytest.raises(Exception, match="Error getting data from Polygon"):
            ds._update_pandas_data(qqq, usd, 2, "minute", ds.get_datetime())

        # get_last_price catches update error and falls back to super().get_last_price
        assert ds.get_last_price(qqq, timestep="minute") is None


# =============================================================================
# 6. polymarket_backtesting.py
# =============================================================================


class TestPolymarketBacktesting:
    def _make_pred_df(self, start, periods=10, tz=NY_TZ, include_bid_ask=True):
        idx = pd.date_range(start=start, periods=periods, freq="1min", tz=tz, name="datetime")
        d = {
            "open": [0.40 + i * 0.02 for i in range(periods)],
            "high": [0.42 + i * 0.02 for i in range(periods)],
            "low": [0.39 + i * 0.02 for i in range(periods)],
            "close": [0.41 + i * 0.02 for i in range(periods)],
            "volume": [100.0 for _ in range(periods)],
        }
        if include_bid_ask:
            d["bid"] = [0.40 + i * 0.02 for i in range(periods)]
            d["ask"] = [0.42 + i * 0.02 for i in range(periods)]
        return pd.DataFrame(d, index=idx)

    def test_polymarket_loading_quotes_settlement_and_validation(self):
        start = NY_TZ.localize(datetime.datetime(2025, 2, 1, 10, 0))
        end = NY_TZ.localize(datetime.datetime(2025, 2, 1, 10, 20))
        contract = Asset("TOK_YES", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
        df = self._make_pred_df(start, periods=10, include_bid_ask=False)

        fake_pm = MagicMock()
        fake_pm.resolve_market.return_value = {"id": "mkt-1", "close": start + datetime.timedelta(minutes=6)}
        fake_pm.resolve_contract.return_value = contract
        fake_pm.get_historical_prices.return_value = Bars(df.copy(), "POLYMARKET", contract)
        fake_pm.get_market_close.return_value = start + datetime.timedelta(minutes=6)
        fake_pm.get_settlement_price.return_value = 1.0
        fake_pm.get_market_metadata.return_value = {"id": "mkt-1"}
        fake_pm.get_market_rules.return_value = {"min_order_size": 5, "tick_size": "0.01"}
        fake_pm.get_resolution_status.return_value = {"resolved": True}

        ds = PolymarketBacktesting(
            start,
            end,
            markets=[{"slug": "will-it-rain", "outcome": "Yes"}],
            polymarket_data=fake_pm,
            timestep="1m",
        )
        assert ds.name == "polymarket_backtesting"
        assert ds.get_market_metadata("mkt-1") == {"id": "mkt-1"}
        assert ds.get_market_rules("mkt-1")["min_order_size"] == 5
        assert ds.get_resolution_status("mkt-1") == {"resolved": True}
        assert ds.get_settlement_price(contract) == 1.0

        # Current time inside bars -> get_quote defaults missing bid/ask to close
        ds._datetime = start + datetime.timedelta(minutes=3)
        q = ds.get_quote("TOK_YES")
        assert q.price == pytest.approx(0.47)
        assert q.bid == pytest.approx(0.47)
        assert q.ask == pytest.approx(0.47)
        assert ds.get_last_price(contract) == pytest.approx(0.47)

        # Settlement bar at close_dt = start + 6 min
        ds._datetime = start + datetime.timedelta(minutes=6)
        assert ds.get_last_price(contract) == pytest.approx(1.0)

        # Historical prices passthrough
        hist = ds.get_historical_prices(contract, length=2, timestep="minute")
        assert hist is not None

        # Missing contract -> empty Quote / None last price
        missing = Asset("UNKNOWN_TOK", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
        assert ds.get_quote(missing).price is None
        assert ds.get_last_price(missing) is None

        # Non-prediction asset coercion raises
        with pytest.raises(ValueError, match="requires prediction_contract"):
            ds.get_quote(Asset("SPY"))

        # validate_order: non-prediction ignored, min size, price range, tick size, valid
        ds.validate_order(Order("s", Asset("SPY"), 1, Order.OrderSide.BUY))  # ignored
        with pytest.raises(ValueError, match="below the market minimum"):
            ds.validate_order(Order("s", contract, 2, Order.OrderSide.BUY, limit_price=0.5))
        with pytest.raises(ValueError, match="between 0 and 1"):
            ds.validate_order(Order("s", contract, 10, Order.OrderSide.BUY, limit_price=1.5))
        with pytest.raises(ValueError, match="does not conform to market tick size"):
            ds.validate_order(Order("s", contract, 10, Order.OrderSide.BUY, limit_price=0.555))
        # Valid limit order & valid market order (limit_price=None)
        ds.validate_order(Order("s", contract, 10, Order.OrderSide.BUY, limit_price=0.55))
        ds.validate_order(Order("s", contract, 10, Order.OrderSide.BUY))

        # tick_size <= 0 and missing tick_size and rules exception
        fake_pm.get_market_rules.return_value = {"tick_size": 0}
        ds.validate_order(Order("s", contract, 10, Order.OrderSide.BUY, limit_price=0.555))
        fake_pm.get_market_rules.return_value = {}
        ds.validate_order(Order("s", contract, 10, Order.OrderSide.BUY, limit_price=0.555))
        fake_pm.get_market_rules.side_effect = RuntimeError("rules fail")
        ds.validate_order(Order("s", contract, 10, Order.OrderSide.BUY, limit_price=0.555))

    def test_polymarket_static_and_edge_branches(self):
        start = NY_TZ.localize(datetime.datetime(2025, 2, 1, 10, 0))
        end = NY_TZ.localize(datetime.datetime(2025, 2, 1, 10, 20))
        contract = Asset("TOK_B", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
        df = self._make_pred_df(start, periods=5)
        pre = Data(contract, df, timestep="minute", quote=Asset("USD", "forex"))
        fake_pm = MagicMock()

        # Init with pandas_data directly
        ds = PolymarketBacktesting(start, end, pandas_data=[pre], polymarket_data=fake_pm)

        # _current_prediction_row error branches
        bad_data = SimpleNamespace(get_iter_count=lambda dt: (_ for _ in ()).throw(RuntimeError("x")))
        assert ds._current_prediction_row(bad_data) == (None, None)
        neg_data = SimpleNamespace(get_iter_count=lambda dt: -1)
        assert ds._current_prediction_row(neg_data) == (None, None)
        iloc_err = SimpleNamespace(
            get_iter_count=lambda dt: 999,
            df=pd.DataFrame({"close": [0.5]}),
        )
        assert ds._current_prediction_row(iloc_err) == (None, None)
        ts_err = SimpleNamespace(
            get_iter_count=lambda dt: 0,
            df=pd.DataFrame({"close": [0.5]}),
            _timestamp_for_iter_count=lambda i: (_ for _ in ()).throw(RuntimeError("ts")),
        )
        row, ts = ds._current_prediction_row(ts_err)
        assert row is not None and ts is None

        # When row is None in get_quote / get_last_price
        ds._current_prediction_row = lambda data: (None, None)
        assert ds.get_quote(contract).price is None
        assert ds.get_last_price(contract) is None

        # _row_price edge cases
        assert PolymarketBacktesting._row_price(None, "close") is None
        assert PolymarketBacktesting._row_price(pd.Series({"close": np.nan}), "close") is None
        assert PolymarketBacktesting._row_price(pd.Series({"close": "bad"}), "close") == "bad"
        assert PolymarketBacktesting._row_price(pd.Series({"close": "0.75"}), "close") == 0.75

        # _normalize_timestep
        assert PolymarketBacktesting._normalize_timestep("1m") == "minute"
        assert PolymarketBacktesting._normalize_timestep("1h") == "hour"
        assert PolymarketBacktesting._normalize_timestep("1d") == "day"
        with pytest.raises(ValueError, match="Unsupported Polymarket"):
            PolymarketBacktesting._normalize_timestep("5s")

        # _normalize_timestamp naive & aware combinations
        naive_idx = pd.DatetimeIndex([pd.Timestamp("2025-02-01 10:00")])
        aware_idx = pd.DatetimeIndex([pd.Timestamp("2025-02-01 10:00", tz="UTC")])
        assert PolymarketBacktesting._normalize_timestamp(pd.Timestamp("2025-02-01 10:00", tz="UTC"), naive_idx).tzinfo is None
        assert str(PolymarketBacktesting._normalize_timestamp(pd.Timestamp("2025-02-01 10:00"), aware_idx).tz) == "UTC"
        assert str(PolymarketBacktesting._normalize_timestamp(start, aware_idx).tz) == "UTC"

        # _validate_price_frame edge cases
        PolymarketBacktesting._validate_price_frame(pd.DataFrame(), contract)
        with pytest.raises(ValueError, match="missing close"):
            PolymarketBacktesting._validate_price_frame(pd.DataFrame({"open": [0.5], "high": [0.5], "low": [0.5]}), contract)
        with pytest.raises(ValueError, match="non-numeric"):
            PolymarketBacktesting._validate_price_frame(
                pd.DataFrame({"open": ["x"], "high": [0.5], "low": [0.5], "close": [0.5]}), contract
            )
        with pytest.raises(ValueError, match="between 0 and 1"):
            PolymarketBacktesting._validate_price_frame(
                pd.DataFrame({"open": [1.5], "high": [1.5], "low": [0.5], "close": [0.5]}), contract
            )

        # _apply_market_close_and_settlement: exceptions & out-of-window settlement
        fake_pm.get_market_close.side_effect = RuntimeError("close err")
        fake_pm.get_settlement_price.side_effect = RuntimeError("settle err")
        res_same = ds._apply_market_close_and_settlement(df, contract, market={"id": "m"}, start=start, end=end)
        assert len(res_same) == len(df)

        fake_pm.get_market_close.side_effect = None
        fake_pm.get_market_close.return_value = end + datetime.timedelta(days=5)
        fake_pm.get_settlement_price.side_effect = None
        fake_pm.get_settlement_price.return_value = 1.0
        res_oob = ds._apply_market_close_and_settlement(df, contract, market={"id": "m"}, start=start, end=end)
        assert len(res_oob) == len(df)  # settlement_ts > end_ts so not appended

        # Non-prediction asset passed in assets= raises
        with pytest.raises(ValueError, match="must use asset_type='prediction_contract'"):
            PolymarketBacktesting(start, end, assets=[Asset("SPY")], polymarket_data=fake_pm)


# =============================================================================
# 7. databento_backtesting_pandas.py
# =============================================================================


class TestDataBentoBacktestingPandas:
    def test_init_unavailable_raises(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 2, 11, 0))
        monkeypatch.setattr(databento_helper, "DATABENTO_AVAILABLE", False)
        with pytest.raises(ImportError, match="DataBento package not available"):
            DataBentoDataBacktestingPandas(start, end, api_key="k")

    def test_multiplier_prefetch_update_bars_price_chains(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 2, 10, 30))
        monkeypatch.setattr(databento_helper, "DATABENTO_AVAILABLE", True)

        ds = DataBentoDataBacktestingPandas(start, end, api_key="db-key")
        assert ds.get_chains(Asset("ES", "future")) == {}

        # _ensure_futures_multiplier paths
        stock = Asset("AAPL")
        ds._ensure_futures_multiplier(stock)  # non-future ignored

        es_preset = Asset("ES", asset_type=Asset.AssetType.FUTURE, multiplier=50)
        ds._ensure_futures_multiplier(es_preset)  # multiplier != 1 ignored

        monkeypatch.setattr(databento_helper, "DataBentoClient", lambda key: MagicMock())
        monkeypatch.setattr(databento_helper, "_format_futures_symbol_for_databento", lambda a, reference_date=None: f"{a.symbol}H5")
        mult_calls = []

        def fake_fetch_mult(client, asset, resolved_symbol, dataset, reference_date):
            mult_calls.append(resolved_symbol)
            asset.multiplier = 50

        monkeypatch.setattr(databento_helper, "_fetch_and_update_futures_multiplier", fake_fetch_mult)
        es_fut = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        es_cont = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
        ds._ensure_futures_multiplier(es_fut)
        ds._ensure_futures_multiplier(es_cont)
        assert es_fut.multiplier == 50 and es_cont.multiplier == 50

        # Cached attempt even if multiplier stays 1
        cl_fut = Asset("CL", asset_type=Asset.AssetType.FUTURE)
        monkeypatch.setattr(
            databento_helper, "_fetch_and_update_futures_multiplier", lambda **kw: (_ for _ in ()).throw(RuntimeError("api err"))
        )
        ds._ensure_futures_multiplier(cl_fut)  # swallows error & caches attempt
        ds._ensure_futures_multiplier(cl_fut)  # hits cache

        # Auth error propagates
        gc_fut = Asset("GC", asset_type=Asset.AssetType.FUTURE)
        monkeypatch.setattr(
            databento_helper,
            "_fetch_and_update_futures_multiplier",
            lambda **kw: (_ for _ in ()).throw(PandasAuthError("bad key")),
        )
        with pytest.raises(PandasAuthError):
            ds._ensure_futures_multiplier(gc_fut)

        # prefetch_data & initialize_data_for_backtest
        ds.prefetch_data([])  # empty no-op
        df_full = _make_pandas_bars(start - datetime.timedelta(days=10), periods=200, freq="1min", base_price=5000.0)
        # Span past datetime_end too
        df_span = _make_pandas_bars(start - datetime.timedelta(days=12), periods=350, freq="1h", base_price=5000.0)

        def fake_get_db(api_key, asset, start, end, timestep, venue, force_cache_update):
            if asset.symbol == "EMPTY":
                return pd.DataFrame()
            if asset.symbol == "BADIDX":
                return pd.DataFrame({"open": [1.0], "high": [1.0], "low": [1.0], "close": [1.0], "volume": [1.0]})
            if asset.symbol == "BOOM":
                raise RuntimeError("boom")
            if asset.symbol == "AUTH":
                raise PandasAuthError("auth fail")
            if timestep == "hour":
                return df_span.copy()
            if timestep == "day":
                return _make_pandas_bars(start - datetime.timedelta(days=12), periods=20, freq="1D", base_price=100.0)
            return df_full.copy()

        monkeypatch.setattr(databento_helper, "get_price_data_from_databento", fake_get_db)

        ds.initialize_data_for_backtest(["ESH25", "AAPL", Asset("EMPTY")], timestep="minute")
        # Already prefetched skipped
        ds.prefetch_data([Asset("AAPL")], timestep="minute")
        # Generic error swallowed
        ds.prefetch_data([Asset("BOOM")], timestep="minute")
        # Auth error propagates
        with pytest.raises(PandasAuthError):
            ds.prefetch_data([Asset("AUTH")], timestep="minute")

        # _update_pandas_data: prefetched early return, sufficient coverage hit, empty, bad index, errors
        ds._update_pandas_data(Asset("AAPL"), None, 5, "minute")  # already prefetched
        msft = Asset("MSFT")
        ds._update_pandas_data((msft, Asset("USD", "forex")), None, 5, "hour")
        assert (msft, Asset("USD", "forex")) in ds.pandas_data
        # Sufficient coverage cache hit
        ds._update_pandas_data(msft, None, 5, "hour")
        # Empty, bad index, generic error, auth error
        ds._update_pandas_data(Asset("EMPTY"), None, 2, "minute")
        ds._update_pandas_data(Asset("BADIDX"), None, 2, "minute")
        ds._update_pandas_data(Asset("BOOM"), None, 2, "minute")
        with pytest.raises(PandasAuthError):
            ds._update_pandas_data(Asset("AUTH"), None, 2, "minute")

        # _pull_source_symbol_bars + cache hit + int/timedelta/negative timeshift + hour/day/empty/missing
        ds._datetime = start - datetime.timedelta(days=10) + datetime.timedelta(minutes=30)
        b1 = ds._pull_source_symbol_bars(Asset("AAPL"), length=5, timestep="minute")
        assert b1 is not None and len(b1) == 5
        # Cache hit on same dt
        b1_cached = ds._pull_source_symbol_bars(Asset("AAPL"), length=5, timestep="minute")
        assert b1_cached is b1

        # Positive int timeshift, negative int timeshift, timedelta timeshift, empty timestep default
        assert ds._pull_source_symbol_bars((Asset("AAPL"), Asset("USD", "forex")), length=3, timestep="", timeshift=2) is not None
        assert ds._pull_source_symbol_bars(Asset("AAPL"), length=3, timestep="minute", timeshift=-2) is not None
        assert ds._pull_source_symbol_bars(Asset("AAPL"), length=3, timestep="minute", timeshift=datetime.timedelta(minutes=2)) is not None

        # Hour and day bar_delta branches
        ds._datetime = start
        assert ds._pull_source_symbol_bars(msft, length=2, timestep="hour", timeshift=1) is not None
        spy_day = Asset("SPY")
        ds._update_pandas_data(spy_day, None, 2, "day")
        assert ds._pull_source_symbol_bars(spy_day, length=2, timestep="day", timeshift=1) is not None

        # Empty filtered_df (dt far before data), empty Data, missing Data
        ds._datetime = NY_TZ.localize(datetime.datetime(2020, 1, 1, 9, 30))
        assert ds._pull_source_symbol_bars(Asset("AAPL"), length=2, timestep="minute") is None
        assert ds._pull_source_symbol_bars(Asset("EMPTY"), length=2, timestep="minute") is None
        assert ds._pull_source_symbol_bars(Asset("BADIDX"), length=2, timestep="minute") is None

        # _get_bars_dict: int timeshift, timedelta timeshift, _include_current_bar_for_orders, empty, missing, errors
        ds._datetime = start - datetime.timedelta(days=10) + datetime.timedelta(minutes=30)
        ds._include_current_bar_for_orders = True
        d_res = ds._get_bars_dict(
            [Asset("AAPL"), (Asset("AAPL"), Asset("USD", "forex")), Asset("EMPTY"), Asset("BADIDX")],
            length=3,
            timestep="minute",
            timeshift=2,
        )
        assert d_res[Asset("AAPL")] is not None
        assert d_res[Asset("EMPTY")] is None
        assert d_res[Asset("BADIDX")] is None

        d_td = ds._get_bars_dict([Asset("AAPL")], length=2, timestep="minute", timeshift=datetime.timedelta(minutes=2))
        assert d_td[Asset("AAPL")] is not None

        # No data at very early dt in _get_bars_dict
        ds._datetime = NY_TZ.localize(datetime.datetime(2020, 1, 1, 9, 30))
        assert ds._get_bars_dict([Asset("AAPL")], length=2, timestep="minute")[Asset("AAPL")] is None

        # Auth error and generic error in _get_bars_dict
        with pytest.raises(PandasAuthError):
            ds._get_bars_dict([Asset("AUTH")], length=2, timestep="minute")
        orig_upd = ds._update_pandas_data
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("x")))
        assert ds._get_bars_dict([Asset("AAPL")], length=2, timestep="minute")[Asset("AAPL")] is None
        monkeypatch.setattr(ds, "_update_pandas_data", orig_upd)

        # get_last_price: minute, hour, day, first-bar fallback, cache hit, hydration path, direct fallback, auth/generic error
        ds._datetime = start - datetime.timedelta(days=10) + datetime.timedelta(minutes=10)
        p1 = ds.get_last_price(Asset("AAPL"))
        assert p1 is not None
        assert ds.get_last_price(Asset("AAPL")) == p1  # cache hit
        assert ds.get_last_price((Asset("AAPL"), Asset("USD", "forex"))) == p1

        # First-bar fallback (filtered_df at cutoff_dt is empty, falls back to <= current_dt_aware)
        ds._datetime = df_full.index[0]
        assert ds.get_last_price(Asset("AAPL")) == pytest.approx(df_full["close"].iloc[0])

        # Hour and day last price
        ds._datetime = start
        assert ds.get_last_price(msft) is not None
        assert ds.get_last_price(spy_day) is not None

        # Hydration via get_historical_prices for uncached symbol
        nvda = Asset("NVDA")
        ds._datetime = start - datetime.timedelta(days=10) + datetime.timedelta(minutes=10)
        assert ds.get_last_price(nvda) is not None

        # Hydration exception -> fallback to get_last_price_from_databento
        monkeypatch.setattr(ds, "get_historical_prices", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("hyd fail")))
        monkeypatch.setattr(databento_helper, "get_last_price_from_databento", lambda **kw: 123.45)
        assert ds.get_last_price(Asset("UNCACHED")) == 123.45

        # Auth error propagates, generic error returns None
        monkeypatch.setattr(
            databento_helper, "get_last_price_from_databento", lambda **kw: (_ for _ in ()).throw(PandasAuthError("bad"))
        )
        with pytest.raises(PandasAuthError):
            ds.get_last_price(Asset("UNCACHED2"))

        monkeypatch.setattr(
            databento_helper, "get_last_price_from_databento", lambda **kw: (_ for _ in ()).throw(RuntimeError("fail"))
        )
        assert ds.get_last_price(Asset("UNCACHED3")) is None


# =============================================================================
# 8. databento_backtesting_polars.py
# =============================================================================


class TestDataBentoBacktestingPolars:
    def test_init_unavailable_raises(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 2, 11, 0))
        monkeypatch.setattr(databento_helper_polars, "DATABENTO_AVAILABLE", False)
        with pytest.raises(ImportError, match="DataBento package not available"):
            DataBentoDataBacktestingPolars(start, end, api_key="k")

    def test_multiplier_prefetch_update_cache_price_quote_bars(self, monkeypatch):
        start = NY_TZ.localize(datetime.datetime(2025, 1, 2, 9, 30))
        end = NY_TZ.localize(datetime.datetime(2025, 1, 2, 10, 30))
        monkeypatch.setattr(databento_helper_polars, "DATABENTO_AVAILABLE", True)

        ds = DataBentoDataBacktestingPolars(start, end, api_key="db-key")
        assert ds.SOURCE == "DATABENTO_POLARS"
        assert ds.get_chains(Asset("ES", "future")) == {}

        # _ensure_futures_multiplier paths
        ds._ensure_futures_multiplier(Asset("AAPL"))
        ds._ensure_futures_multiplier(Asset("ES", asset_type=Asset.AssetType.FUTURE, multiplier=50))
        monkeypatch.setattr(databento_helper_polars, "DataBentoClient", lambda key: MagicMock())
        monkeypatch.setattr(
            databento_helper_polars, "_format_futures_symbol_for_databento", lambda a, reference_date=None: f"{a.symbol}H5"
        )
        monkeypatch.setattr(
            databento_helper_polars,
            "_fetch_and_update_futures_multiplier",
            lambda **kw: setattr(kw["asset"], "multiplier", 20),
        )
        es_f = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        nq_c = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
        ds._ensure_futures_multiplier(es_f)
        ds._ensure_futures_multiplier(nq_c)
        assert es_f.multiplier == 20 and nq_c.multiplier == 20

        monkeypatch.setattr(
            databento_helper_polars,
            "_fetch_and_update_futures_multiplier",
            lambda **kw: (_ for _ in ()).throw(RuntimeError("err")),
        )
        cl_f = Asset("CL", asset_type=Asset.AssetType.FUTURE)
        ds._ensure_futures_multiplier(cl_f)
        ds._ensure_futures_multiplier(cl_f)  # cached

        monkeypatch.setattr(
            databento_helper_polars,
            "_fetch_and_update_futures_multiplier",
            lambda **kw: (_ for _ in ()).throw(PolarsAuthError("bad")),
        )
        with pytest.raises(PolarsAuthError):
            ds._ensure_futures_multiplier(Asset("GC", asset_type=Asset.AssetType.FUTURE))

        # Prepare polars & pandas frames covering start-12d..end+2d
        base_utc = (start - datetime.timedelta(days=10)).astimezone(datetime.timezone.utc)
        pl_min = _make_polars_bars(base_utc, periods=300, step=datetime.timedelta(minutes=1), tz="UTC", with_quotes=True)
        pl_hr_span = _make_polars_bars(base_utc, periods=350, step=datetime.timedelta(hours=1), tz="UTC", with_quotes=True)
        pl_day_span = _make_polars_bars(base_utc, periods=20, step=datetime.timedelta(days=1), tz="UTC")
        pl_naive = _make_polars_bars(base_utc.replace(tzinfo=None), periods=350, step=datetime.timedelta(hours=1), tz=None)
        pd_hr_span = _make_pandas_bars(start - datetime.timedelta(days=10), periods=350, freq="1h", with_quotes=True)

        def fake_fetch(api_key, asset, start, end, timestep, venue, force_cache_update, return_polars=False):
            sym = asset.symbol
            if sym == "NONE":
                return None
            if sym == "EMPTY_PD":
                return pd.DataFrame()
            if sym == "EMPTY_PL":
                return pl.DataFrame({"datetime": [], "close": []})
            if sym == "PD_OK":
                return pd_hr_span.copy()
            if sym == "PD_BADIDX":
                return pd.DataFrame({"open": [1.0], "close": [1.0]})
            if sym == "WEIRD":
                return "not-a-dataframe"
            if sym == "NAIVE":
                return pl_naive.clone()
            if sym == "BOOM":
                raise RuntimeError("boom")
            if sym == "AUTH":
                raise PolarsAuthError("auth fail")
            if not return_polars:
                # prefetch_data path (no return_polars kwarg)
                return pd_hr_span.copy()
            if timestep == "hour":
                return pl_hr_span.clone()
            if timestep == "day":
                return pl_day_span.clone()
            return pl_min.clone()

        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento", fake_fetch)

        # prefetch_data & initialize_data_for_backtest
        ds.prefetch_data([])
        ds.initialize_data_for_backtest(["ESH25", "AAPL", Asset("NONE"), Asset("EMPTY_PD"), Asset("EMPTY_PL")], timestep="hour")
        ds.prefetch_data([Asset("AAPL")], timestep="hour")  # already prefetched
        ds.prefetch_data([Asset("BOOM")], timestep="hour")  # generic err swallowed
        with pytest.raises(PolarsAuthError):
            ds.prefetch_data([Asset("AUTH")], timestep="hour")

        # _update_pandas_data: prefetched, DataPolars cache hit & miss, naive DataPolars, pandas Data hit, empty, badidx, weird, errors
        ds._update_pandas_data(Asset("AAPL"), None, 5, "hour")  # prefetched hit

        msft = Asset("MSFT")
        ds._update_pandas_data((msft, Asset("USD", "forex")), None, 5, "hour")
        assert isinstance(ds.pandas_data[(msft, Asset("USD", "forex"))], DataPolars)
        # Sufficient DataPolars cache hit
        ds._update_pandas_data(msft, None, 5, "hour")
        # Insufficient DataPolars cache miss (requesting huge lookback)
        ds._update_pandas_data(msft, None, 5000, "hour")

        # Naive polars df (exercises naive branch in _update_pandas_data & _cache_datetime_series)
        naive_a = Asset("NAIVE")
        ds._update_pandas_data(naive_a, None, 5, "hour")
        ds._update_pandas_data(naive_a, None, 5, "hour")

        # Pandas Data branch in _update_pandas_data
        pd_a = Asset("PD_OK")
        ds._update_pandas_data(pd_a, None, 5, "hour")
        assert isinstance(ds.pandas_data[(pd_a, Asset("USD", "forex"))], Data)
        ds._update_pandas_data(pd_a, None, 5, "hour")  # pandas cache hit

        # Empty / bad index / weird type / errors
        ds._update_pandas_data(Asset("NONE"), None, 2, "minute")
        ds._update_pandas_data(Asset("PD_BADIDX"), None, 2, "minute")
        ds._update_pandas_data(Asset("WEIRD"), None, 2, "minute")
        ds._update_pandas_data(Asset("BOOM"), None, 2, "minute")
        with pytest.raises(PolarsAuthError):
            ds._update_pandas_data(Asset("AUTH"), None, 2, "minute")

        # _cache_datetime_series with naive pandas index and exception path + _datetime_to_utc_ns naive/aware
        naive_pd_data = SimpleNamespace(
            timestep="minute",
            df=pd.DataFrame({"close": [1.0]}, index=pd.DatetimeIndex([pd.Timestamp("2025-01-01 10:00")])),
        )
        ds._cache_datetime_series((Asset("NPD"), Asset("USD", "forex")), naive_pd_data)
        ds._cache_datetime_series((Asset("ERR"), Asset("USD", "forex")), SimpleNamespace(timestep="minute"))  # exception swallowed
        assert ds._datetime_to_utc_ns(datetime.datetime(2025, 1, 1, 0, 0)) == ds._datetime_to_utc_ns(
            datetime.datetime(2025, 1, 1, 0, 0, tzinfo=datetime.timezone.utc)
        )

        # get_last_price: DataPolars (minute, hour, day, first-bar fallback, cache hit, missing ns cache)
        spy_min = Asset("SPY")
        spy_day = Asset("SPYD")
        ds._update_pandas_data(spy_min, None, 5, "minute")
        ds._update_pandas_data(spy_day, None, 5, "day")

        ds._datetime = (base_utc + datetime.timedelta(minutes=20)).astimezone(NY_TZ)
        # Clear _datetime_ns_cache to exercise lazy rebuild
        ds._datetime_ns_cache.clear()
        lp_min = ds.get_last_price(spy_min)
        assert lp_min is not None
        assert ds.get_last_price(spy_min) == lp_min  # iteration cache hit
        assert ds.get_last_price((spy_min, Asset("USD", "forex"))) == lp_min

        # First-bar fallback (last_pos < 0 at cutoff_ns -> uses current_ns)
        ds._datetime = base_utc.astimezone(NY_TZ)
        assert ds.get_last_price(spy_min) == pytest.approx(pl_min["close"][0])

        # Hour & day DataPolars + regular pandas Data (hour, day, first-bar fallback)
        ds._datetime = start
        assert ds.get_last_price(msft) is not None
        assert ds.get_last_price(spy_day) is not None
        assert ds.get_last_price(pd_a) is not None
        # First-bar fallback on pandas Data
        ds._datetime = pd_hr_span.index[0]
        assert ds.get_last_price(pd_a) == pytest.approx(pd_hr_span["close"].iloc[0])

        # Uncached asset triggers _update_pandas_data inside get_last_price, then fallback to helper when empty
        monkeypatch.setattr(databento_helper_polars, "get_last_price_from_databento", lambda **kw: 77.7)
        ds._datetime = start
        assert ds.get_last_price(Asset("EMPTY_PL")) == 77.7

        monkeypatch.setattr(
            databento_helper_polars, "get_last_price_from_databento", lambda **kw: (_ for _ in ()).throw(PolarsAuthError("bad"))
        )
        with pytest.raises(PolarsAuthError):
            ds.get_last_price(Asset("EMPTY_PD"))

        monkeypatch.setattr(
            databento_helper_polars, "get_last_price_from_databento", lambda **kw: (_ for _ in ()).throw(RuntimeError("err"))
        )
        assert ds.get_last_price(Asset("NONE")) is None

        # get_quote: DataPolars, pandas Data, uncached fallback via _pull_source_symbol_bars, auth error, generic error
        q_pl = ds.get_quote(msft)
        assert q_pl.source == "polars" and q_pl.mid_price is not None
        q_pd = ds.get_quote(pd_a)
        assert q_pd.source == "polars" and q_pd.price is not None
        q_tuple = ds.get_quote((msft, Asset("USD", "forex")))
        assert q_tuple.price is not None

        ds._datetime = (base_utc + datetime.timedelta(minutes=20)).astimezone(NY_TZ)
        q_uncached = ds.get_quote(Asset("FRESH_Q"))
        assert q_uncached.price is not None

        orig_pull = ds._pull_source_symbol_bars
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **k: (_ for _ in ()).throw(PolarsAuthError("bad")))
        with pytest.raises(PolarsAuthError):
            ds.get_quote(Asset("Q_AUTH"))
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("err")))
        assert ds.get_quote(Asset("Q_ERR")).price is None
        monkeypatch.setattr(ds, "_pull_source_symbol_bars", orig_pull)

        # _pull_source_symbol_bars: DataPolars (minute/hour/day, int/neg/timedelta timeshift, naive, cache hit, empty, missing)
        ds._datetime = (base_utc + datetime.timedelta(minutes=30)).astimezone(NY_TZ)
        p_bars = ds._pull_source_symbol_bars(spy_min, length=5, timestep="minute")
        assert isinstance(p_bars, pl.DataFrame) and p_bars.height == 5
        assert ds._pull_source_symbol_bars(spy_min, length=5, timestep="minute") is p_bars  # cache hit
        assert ds._pull_source_symbol_bars((spy_min, Asset("USD", "forex")), length=3, timestep="", timeshift=2) is not None
        assert ds._pull_source_symbol_bars(spy_min, length=3, timestep="minute", timeshift=-2) is not None
        assert ds._pull_source_symbol_bars(spy_min, length=3, timestep="minute", timeshift=datetime.timedelta(minutes=2)) is not None

        ds._datetime = start
        assert ds._pull_source_symbol_bars(msft, length=2, timestep="hour", timeshift=1) is not None
        assert ds._pull_source_symbol_bars(spy_day, length=2, timestep="day", timeshift=1) is not None
        assert ds._pull_source_symbol_bars(naive_a, length=2, timestep="hour", timeshift=1) is not None

        # Empty datetime_ns cache & last_pos < 0 & empty DataPolars / empty Data / missing
        ds._datetime = NY_TZ.localize(datetime.datetime(2020, 1, 1, 9, 30))
        assert ds._pull_source_symbol_bars(spy_min, length=2, timestep="minute") is None
        ds._datetime = start
        ds._datetime_ns_cache[((msft, Asset("USD", "forex")), "hour")] = np.array([], dtype=np.int64)
        ds._filtered_bars_cache.clear()
        assert ds._pull_source_symbol_bars(msft, length=2, timestep="hour") is None
        assert ds._pull_source_symbol_bars(Asset("NONE"), length=2, timestep="minute") is None
        assert ds._pull_source_symbol_bars(Asset("PD_BADIDX"), length=2, timestep="minute") is None

        # Regular Data with empty datetime_ns cache returns None cleanly
        ds._datetime_ns_cache[((pd_a, Asset("USD", "forex")), "hour")] = np.array([], dtype=np.int64)
        ds._filtered_bars_cache.clear()
        assert ds._pull_source_symbol_bars(pd_a, length=2, timestep="hour") is None

        # _get_bars_dict: int/timedelta timeshift, _include_current_bar_for_orders, empty, missing, auth/generic error
        ds._datetime = start
        ds._include_current_bar_for_orders = True
        gb = ds._get_bars_dict(
            [pd_a, (pd_a, Asset("USD", "forex")), Asset("NONE"), Asset("PD_BADIDX")],
            length=3,
            timestep="hour",
            timeshift=2,
        )
        assert gb[pd_a] is not None
        assert gb[Asset("NONE")] is None
        assert gb[Asset("PD_BADIDX")] is None
        gb_td = ds._get_bars_dict([pd_a], length=2, timestep="hour", timeshift=datetime.timedelta(hours=1))
        assert gb_td[pd_a] is not None
        ds._datetime = NY_TZ.localize(datetime.datetime(2020, 1, 1, 9, 30))
        assert ds._get_bars_dict([pd_a], length=2, timestep="hour")[pd_a] is None

        with pytest.raises(PolarsAuthError):
            ds._get_bars_dict([Asset("AUTH")], length=2, timestep="hour")
        orig_u = ds._update_pandas_data
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("x")))
        assert ds._get_bars_dict([pd_a], length=2, timestep="hour")[pd_a] is None
        monkeypatch.setattr(ds, "_update_pandas_data", orig_u)
