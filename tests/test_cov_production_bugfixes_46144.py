"""Regression tests for real production bugs fixed in v4.6.144."""

from __future__ import annotations

import copy
import threading
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import pytz

from lumibot._lazy_imports import LazyLogger, LazyStrategyLogger
from lumibot.backtesting.backtesting_broker import (
    TYPICAL_FUTURES_MARGINS,
    BacktestingBroker,
    get_futures_margin_requirement,
)
from lumibot.backtesting.databento_backtesting_pandas import DataBentoDataBacktestingPandas
from lumibot.backtesting.databento_backtesting_polars import DataBentoDataBacktestingPolars
from lumibot.backtesting.thetadata_backtesting_pandas import ThetaDataBacktestingPandas
from lumibot.entities import Asset, Data, Order, Position
from lumibot.indicators.indicators import Indicators
from lumibot.strategies._strategy import _Strategy
from lumibot.tools import black_scholes, databento_helper_polars, polygon_helper, thetadata_helper
from lumibot.tools.helpers import ComparaisonMixin
from lumibot.tools.projectx_helpers import _projectx_firm_display_name
from lumibot.trading_builtins import SafeList


def test_backtesting_broker_futures_margin_and_lookup_fixes():
    # ESH4 / MESZ25 resolve to ES / MES margins instead of $5,000 DEFAULT
    assert get_futures_margin_requirement(Asset("ESH4", asset_type=Asset.AssetType.FUTURE)) == TYPICAL_FUTURES_MARGINS["ES"]
    assert get_futures_margin_requirement(Asset("MESZ25", asset_type=Asset.AssetType.FUTURE)) == TYPICAL_FUTURES_MARGINS["MES"]

    broker = BacktestingBroker.__new__(BacktestingBroker)
    broker._lock = threading.RLock()
    broker._filled_positions = SafeList(None)
    pos = Position("strat", Asset("AAPL"), 10)
    broker._filled_positions.append(pos)
    assert broker._pull_broker_positions() == [pos]

    broker._new_orders = SafeList(None)
    broker._unprocessed_orders = SafeList(None)
    broker._partially_filled_orders = SafeList(None)
    broker._filled_orders = SafeList(None)
    broker._canceled_orders = SafeList(None)
    broker._error_orders = SafeList(None)
    broker._placeholder_orders = SafeList(None)
    broker._tracked_orders_cache = None
    broker._tracked_orders_cache_key = None
    order = Order("strat", Asset("AAPL"), 10, "buy")
    broker._new_orders.append(order)
    assert broker._pull_broker_order(order.identifier) is order
    assert broker._pull_broker_order("missing") is None


def test_safe_list_remove_all_and_position_hold_deleter():
    sl = SafeList(None, [1, 2, 3, 4, 5])
    sl.remove_all()
    assert len(sl) == 0

    pos = Position("strat", Asset("BTC", asset_type=Asset.AssetType.CRYPTO), Decimal("2.0"))
    pos._available = Decimal("1.5")
    pos._hold = Decimal("0.5")
    del pos.hold
    assert pos.hold == Decimal("0")
    assert pos.available == Decimal("1.5")


def test_comparaison_mixin_le_and_projectx_firm_display_name():
    class _Item(ComparaisonMixin):
        COMPARAISON_PROP = "v"

        def __init__(self, v):
            self.v = v

    assert _Item(1) <= _Item(2)
    assert _Item(2) <= _Item(2)
    assert not (_Item(3) <= _Item(2))

    assert _projectx_firm_display_name("MyFirm") == "MyFirm"
    assert _projectx_firm_display_name("TOPSTEPX") == "TopstepX"
    assert _projectx_firm_display_name("APEX") == "Apex"


def test_lazy_logger_deepcopy_and_black_scholes_gk_put_rho_f():
    ll = LazyLogger("test.mod")
    ll_copy = copy.deepcopy(ll)
    assert isinstance(ll_copy, LazyLogger) and ll_copy is not ll

    lsl = LazyStrategyLogger("test.mod", "MyStrat")
    lsl_copy = copy.deepcopy(lsl)
    assert isinstance(lsl_copy, LazyStrategyLogger) and lsl_copy is not lsl

    gk = black_scholes.GK([1.4565, 1.45, 1, 2, 30])
    assert hasattr(gk, "putRhoF") and gk.putRhoF is None


def test_polygon_get_trading_dates_accepts_date_objects():
    days = polygon_helper.get_trading_dates(Asset("AAPL"), date(2025, 1, 2), date(2025, 1, 6))
    assert date(2025, 1, 2) in days


def test_indicators_calculate_window_naive_index_raises_value_error():
    idx = pd.date_range("2025-01-02 09:30", periods=5, freq="1min")
    df = pd.DataFrame({"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 10.0}, index=idx)
    strat = SimpleNamespace(
        get_datetime=lambda: datetime(2025, 1, 2, 14, 34, tzinfo=timezone.utc),
        get_historical_prices=lambda *a, **k: SimpleNamespace(df=df),
    )
    ind = Indicators(strat)
    ind._full_history = lambda *a, **k: df
    with pytest.raises(ValueError, match="timezone-aware"):
        ind.calculate_window(
            Asset("AAPL"),
            "sma",
            start=datetime(2025, 1, 2, 14, 30, tzinfo=timezone.utc),
            end=datetime(2025, 1, 2, 14, 34, tzinfo=timezone.utc),
            timestep="minute",
            parameters={"length": 3},
        )


def test_databento_polars_pandas_data_branch_and_cache_index(monkeypatch, tmp_path):
    idx = pd.date_range("2025-01-02 14:30", periods=5, freq="1min", tz="UTC")
    pdf = pd.DataFrame(
        {"open": [100.0] * 5, "high": [101.0] * 5, "low": [99.0] * 5, "close": [100.5] * 5, "volume": [10.0] * 5},
        index=idx,
    )
    cache_file = tmp_path / "tz_cache.parquet"
    pdf.reset_index().rename(columns={"index": "datetime"}).to_parquet(cache_file)
    loaded = databento_helper_polars._load_cache(cache_file)
    assert isinstance(loaded.index, pd.DatetimeIndex)

    es = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
    ds = DataBentoDataBacktestingPolars.__new__(DataBentoDataBacktestingPolars)
    ds._datetime = datetime(2025, 1, 2, 14, 34, tzinfo=timezone.utc)
    ds._cache_datetime = ds._datetime
    ds._api_key = "test"
    ds._filtered_bars_cache = {}
    ds._datetime_ns_cache = {}
    ds._last_price_cache = {}
    ds._last_price_cache_dt = None
    ds._multiplier_fetched_assets = set()
    data_obj = Data(es, pdf, timestep="minute")
    ds.pandas_data = {es: data_obj, (es, Asset("USD", "forex")): data_obj}
    ds._update_pandas_data = lambda *a, **k: None
    res = ds._pull_source_symbol_bars(es, 2, timestep="minute")
    assert res is not None and len(res) == 2

    # Tuple asset logging on direct fetch fallback does not raise AttributeError
    monkeypatch.setattr(databento_helper_polars, "get_last_price_from_databento", lambda **k: 123.45, raising=False)
    monkeypatch.setattr("lumibot.backtesting.databento_backtesting_polars.databento_helper.get_last_price_from_databento", lambda **k: 123.45)
    ds.pandas_data = {}
    assert ds.get_last_price((es, Asset("USD", "forex"))) == pytest.approx(123.45)

    ds_pd = DataBentoDataBacktestingPandas.__new__(DataBentoDataBacktestingPandas)
    ds_pd._datetime = datetime(2025, 1, 2, 14, 34, tzinfo=timezone.utc)
    ds_pd._cache_datetime = ds_pd._datetime
    ds_pd._api_key = "test"
    ds_pd._last_price_cache = {}
    ds_pd._multiplier_fetched_assets = set()
    ds_pd.pandas_data = {}
    monkeypatch.setattr("lumibot.backtesting.databento_backtesting_pandas.databento_helper.get_last_price_from_databento", lambda **k: 123.45)
    assert ds_pd.get_last_price((es, Asset("USD", "forex"))) == pytest.approx(123.45)


def test_thetadata_http_200_non_json_stops_after_retry_limit_and_date_validation(monkeypatch, tmp_path):
    # Non-JSON / empty-CSV HTTP 200 terminates with ThetaRequestError instead of looping forever
    bad_resp = SimpleNamespace(status_code=200, text="", json=lambda: (_ for _ in ()).throw(ValueError("no json")))
    monkeypatch.setattr(thetadata_helper, "HTTP_RETRY_LIMIT", 2)
    monkeypatch.setattr(thetadata_helper, "check_connection", lambda **k: True)
    monkeypatch.setattr(thetadata_helper.time, "sleep", lambda _s: None)
    monkeypatch.setattr(thetadata_helper.requests, "get", lambda *a, **k: bad_resp)
    monkeypatch.delenv("DATADOWNLOADER_BASE_URL", raising=False)

    with pytest.raises(thetadata_helper.ThetaRequestError):
        thetadata_helper.get_request(
            "http://127.0.0.1:25510/v2/hist/stock/eod",
            headers={},
            querystring={},
            username="u",
            password="p",
        )

    # get_price_data validates cached frame with date-only start/end without AttributeError
    monkeypatch.setattr(thetadata_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    aapl = Asset("AAPL")
    cache_file = thetadata_helper.build_cache_filename(aapl, "day", "ohlc")
    cache_file.parent.mkdir(parents=True, exist_ok=True)
    idx = pd.DatetimeIndex(["2025-01-02 21:00:00+00:00"], name="datetime")
    frame = pd.DataFrame(
        {"open": [100.0], "high": [101.0], "low": [99.0], "close": [100.5], "volume": [10], "missing": [False]},
        index=idx,
    )
    frame.reset_index().to_parquet(cache_file)
    loaded_td = thetadata_helper.get_price_data(
        username="u",
        password="p",
        asset=aapl,
        start=date(2025, 1, 2),
        end=date(2025, 1, 2),
        timespan="day",
        datastyle="ohlc",
    )
    assert loaded_td is not None and not loaded_td.empty

    # Non-option fast-reuse block in ThetaDataBacktestingPandas is reachable for stocks
    ny = pytz.timezone("America/New_York")
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://127.0.0.1:8080")
    monkeypatch.setattr(thetadata_helper, "reset_theta_terminal_tracking", lambda: None)
    monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.set_queue_client_id", lambda _c: None)
    ds = ThetaDataBacktestingPandas(
        datetime_start=datetime(2025, 1, 2),
        datetime_end=datetime(2025, 1, 10),
        username="u",
        password="p",
        use_quote_data=False,
    )
    ds._datetime = ny.localize(datetime(2025, 1, 6, 10, 0))
    spy = Asset("SPY")
    usd = Asset("USD", "forex")
    day_idx = pd.DatetimeIndex(["2024-12-26 21:00:00+00:00", "2025-01-13 21:00:00+00:00"], name="datetime")
    day_df = pd.DataFrame({"open": [500.0, 505.0], "high": [502.0, 507.0], "low": [499.0, 504.0], "close": [501.0, 506.0], "volume": [100, 100]}, index=day_idx)
    d = Data(spy, day_df, timestep="day", quote=usd)
    ds.pandas_data[(spy, usd, "day")] = d
    ds._dataset_metadata[(spy, usd, "day")] = {
        "timestep": "day",
        "start": ny.localize(datetime(2024, 12, 26, 16, 0)),
        "end": ny.localize(datetime(2025, 1, 13, 16, 0)),
        "rows": 2,
        "has_ohlc": True,
        "has_quotes": False,
        "prefetch_complete": True,
        "ffilled": True,
    }
    fetch_spy = MagicMock()
    monkeypatch.setattr(thetadata_helper, "get_price_data", fetch_spy)
    assert ds._update_pandas_data(spy, usd, 2, "day", require_quote_data=False, require_ohlc_data=True) is None
    fetch_spy.assert_not_called()


def test_strategy_discord_summary_missing_attr_and_run_backtest_none_default(monkeypatch):
    strat = _Strategy.__new__(_Strategy)
    strat.discord_webhook_url = "https://discord.test/hook"
    strat.logger = MagicMock()
    assert strat.should_send_account_summary_to_discord() is False

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    monkeypatch.setattr("lumibot.credentials.BACKTESTING_DATA_SOURCE", None, raising=False)
    with pytest.raises(ValueError, match="No backtesting data source provided"):
        _Strategy.run_backtest(
            datasource_class=None,
            backtesting_start=datetime(2025, 1, 2),
            backtesting_end=datetime(2025, 1, 3),
        )


def test_databento_direct_fetch_bounded_to_simulated_time(monkeypatch):
    from types import SimpleNamespace

    from lumibot.backtesting.databento_backtesting_polars import DataBentoDataBacktestingPolars
    from lumibot.tools import databento_helper

    asset = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    sim_dt = datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc)
    future_end = pd.Timestamp("2025-06-01 20:00:00", tz="UTC")

    def _make_hist_cls(captured_dict, future_only=False):
        class _FakeHist:
            def __init__(self, _key):
                self.metadata = SimpleNamespace(get_dataset_range=lambda dataset: SimpleNamespace(end=future_end))
                self.timeseries = SimpleNamespace(get_range=self._get_range)

            def _get_range(self, **kw):
                captured_dict.update(kw)
                if future_only:
                    return pd.DataFrame(
                        {"close": [5099.0]},
                        index=pd.DatetimeIndex(["2025-01-02 15:05:00+00:00"], name="ts_event"),
                    )
                return pd.DataFrame(
                    {"close": [5010.0, 5099.0]},
                    index=pd.DatetimeIndex(
                        ["2025-01-02 14:59:00+00:00", "2025-01-02 15:05:00+00:00"],
                        name="ts_event",
                    ),
                )

        return _FakeHist

    for helper in (databento_helper, databento_helper_polars):
        captured = {}
        monkeypatch.setattr(helper, "DATABENTO_AVAILABLE", True)
        monkeypatch.setattr(helper, "Historical", _make_hist_cls(captured, future_only=False))
        price = helper.get_last_price_from_databento("k", asset, reference_date=sim_dt)
        assert price == 5010.0
        assert pd.Timestamp(captured["end"]) <= pd.Timestamp(sim_dt)

        # If provider only returns bars after reference_date, must return None
        monkeypatch.setattr(helper, "Historical", _make_hist_cls({}, future_only=True))
        assert helper.get_last_price_from_databento("k", asset, reference_date=sim_dt) is None

    # DataBentoDataBacktestingPolars fallback forwards simulated time as reference_date
    seen_ref = {}
    ds = DataBentoDataBacktestingPolars(
        datetime_start=datetime(2025, 1, 2, 14, 0, tzinfo=timezone.utc),
        datetime_end=datetime(2025, 1, 3, 14, 0, tzinfo=timezone.utc),
        api_key="k",
        enable_cache=False,
    )
    ds._datetime = sim_dt
    monkeypatch.setattr(
        databento_helper_polars,
        "get_last_price_from_databento",
        lambda **kw: seen_ref.setdefault("ref", kw.get("reference_date")) and 5010.0,
    )
    assert ds.get_last_price(asset) == 5010.0
    assert seen_ref["ref"] == sim_dt


def test_thetadata_intraday_fast_reuse_requires_full_timestamp_coverage(monkeypatch):
    ny = pytz.timezone("America/New_York")
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://127.0.0.1:8080")
    monkeypatch.setattr(thetadata_helper, "reset_theta_terminal_tracking", lambda: None)
    monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.set_queue_client_id", lambda _c: None)
    ds = ThetaDataBacktestingPandas(
        datetime_start=datetime(2025, 1, 2),
        datetime_end=datetime(2025, 1, 10),
        username="u",
        password="p",
        use_quote_data=False,
    )
    ds._datetime = ny.localize(datetime(2025, 1, 6, 11, 0))
    spy = Asset("SPY")
    usd = Asset("USD", "forex")
    min_idx = pd.DatetimeIndex(
        [ny.localize(datetime(2025, 1, 6, 9, 30)), ny.localize(datetime(2025, 1, 6, 10, 0))],
        name="datetime",
    )
    min_df = pd.DataFrame(
        {"open": [500.0, 501.0], "high": [502.0, 503.0], "low": [499.0, 500.0], "close": [501.0, 502.0], "volume": [10, 10]},
        index=min_idx,
    )
    ds.pandas_data[(spy, usd, "minute")] = Data(spy, min_df, timestep="minute", quote=usd)
    ds._dataset_metadata[(spy, usd, "minute")] = {
        "timestep": "minute",
        "start": ny.localize(datetime(2025, 1, 6, 9, 30)),
        "end": ny.localize(datetime(2025, 1, 6, 10, 0)),
        "data_start": ny.localize(datetime(2025, 1, 6, 9, 30)),
        "data_end": ny.localize(datetime(2025, 1, 6, 10, 0)),
        "rows": 2,
        "has_ohlc": True,
        "has_quotes": False,
        "prefetch_complete": True,
        "ffilled": True,
    }
    fetch_spy = MagicMock(return_value=None)
    monkeypatch.setattr(thetadata_helper, "get_price_data", fetch_spy)
    with pytest.raises(ValueError, match="No OHLC data returned"):
        ds._update_pandas_data(spy, usd, 2, "minute", require_quote_data=False, require_ohlc_data=True)
    assert fetch_spy.call_count >= 1

    # When intraday cache covers >= current_dt (12:00 >= 11:00) and start, fast-reuse skips fetch
    fetch_spy.reset_mock()
    ds._dataset_metadata[(spy, usd, "minute")]["start"] = ny.localize(datetime(2024, 12, 26, 9, 30))
    ds._dataset_metadata[(spy, usd, "minute")]["data_start"] = ny.localize(datetime(2024, 12, 26, 9, 30))
    ds._dataset_metadata[(spy, usd, "minute")]["end"] = ny.localize(datetime(2025, 1, 6, 12, 0))
    ds._dataset_metadata[(spy, usd, "minute")]["data_end"] = ny.localize(datetime(2025, 1, 6, 12, 0))
    assert ds._update_pandas_data(spy, usd, 2, "minute", require_quote_data=False, require_ohlc_data=True) is None
    fetch_spy.assert_not_called()


def test_ibkr_position_symbol_normalization_and_stop_limit_children():
    from lumibot.brokers.interactive_brokers import IBApp, InteractiveBrokers
    from lumibot.entities import Order

    broker = InteractiveBrokers.__new__(InteractiveBrokers)
    broker.name = "interactive_brokers"
    broker.ib = MagicMock()
    broker.ib.get_positions.return_value = [
        {"symbol": "BRK B", "asset_type": "stock", "position": 5.0},
    ]
    matched = broker._pull_broker_position(Asset("BRK.B", asset_type="stock"))
    assert matched is not None and matched["position"] == 5.0

    app = IBApp.__new__(IBApp)
    ids = iter(range(100, 120))
    app.nextOrderId = lambda: next(ids)

    oto_stop_limit = Order(
        strategy="s",
        asset=Asset("AAPL"),
        quantity=10,
        side="buy",
        limit_price=100.0,
        order_class=Order.OrderClass.OTO,
        secondary_stop_price=90.0,
        secondary_stop_limit_price=89.0,
    )
    oto_orders = app.create_order(oto_stop_limit)
    assert len(oto_orders) == 2
    assert oto_orders[1].orderType == "STP LMT"
    assert oto_orders[1].auxPrice == 90.0
    assert oto_orders[1].lmtPrice == 89.0

    bracket_stop_limit = Order(
        strategy="s",
        asset=Asset("AAPL"),
        quantity=10,
        side="buy",
        limit_price=100.0,
        order_class=Order.OrderClass.BRACKET,
        secondary_limit_price=110.0,
        secondary_stop_price=90.0,
        secondary_stop_limit_price=89.0,
    )
    bracket_orders = app.create_order(bracket_stop_limit)
    assert len(bracket_orders) == 3
    assert bracket_orders[1].orderType == "LMT"
    assert bracket_orders[1].lmtPrice == 110.0
    assert bracket_orders[2].orderType == "STP LMT"
    assert bracket_orders[2].auxPrice == 90.0
    assert bracket_orders[2].lmtPrice == 89.0

    # Explicit plain STOP child must override inherited secondary_stop_limit_price (emits STP)
    explicit_stop_child = Order(strategy="s", asset=Asset("AAPL"), quantity=10, side="sell", stop_price=91.0)
    oto_override = Order(
        strategy="s",
        asset=Asset("AAPL"),
        quantity=10,
        side="buy",
        limit_price=100.0,
        order_class=Order.OrderClass.OTO,
        child_orders=[explicit_stop_child],
    )
    oto_override.secondary_limit_price = 115.0
    oto_override.secondary_stop_limit_price = 89.0
    oto_override_orders = app.create_order(oto_override)
    assert len(oto_override_orders) == 2
    assert oto_override_orders[1].orderType == "STP"
    assert oto_override_orders[1].auxPrice == 91.0

    # Conflicting stop_limit_price vs limit_price on STOP_LIMIT child must fail fast
    bad_child = Order(
        strategy="s",
        asset=Asset("AAPL"),
        quantity=10,
        side="sell",
        stop_price=90.0,
        stop_limit_price=89.0,
    )
    bad_child.limit_price = 88.0
    oto_conflict = Order(
        strategy="s",
        asset=Asset("AAPL"),
        quantity=10,
        side="buy",
        limit_price=100.0,
        order_class=Order.OrderClass.OTO,
        child_orders=[bad_child],
    )
    with pytest.raises(ValueError, match="Conflicting stop_limit_price"):
        app.create_order(oto_conflict)


def test_strategy_run_backtest_forwards_polygon_api_key_to_option_source(monkeypatch):
    captured_option_kwargs = {}

    class FakeStockSource:
        def __init__(self, *args, **kwargs):
            pass

    class PolygonDataBacktesting:
        def __init__(self, *args, **kwargs):
            captured_option_kwargs.update(kwargs)

    class CustomOptionSource:
        def __init__(self, *args, **kwargs):
            captured_option_kwargs.update(kwargs)

    class _SentinelStop(Exception):
        pass

    class FakeBroker:
        def __init__(self, data_source, option_source=None):
            raise _SentinelStop("constructed")

    class FakeTrader:
        def __init__(self, **kwargs):
            pass

    monkeypatch.setattr(
        "lumibot.strategies._strategy._get_backtesting_class",
        lambda name: FakeBroker if name == "BacktestingBroker" else type(name, (), {}),
    )
    monkeypatch.setattr("lumibot.tools.report_speedups.prefetch_risk_free_rate", lambda *_a, **_kw: None)
    monkeypatch.setattr("lumibot.credentials.POLYGON_MAX_MEMORY_BYTES", "500000", raising=False)

    class DummyStrategy(_Strategy):
        IS_BACKTESTABLE = True

    # 1. Env POLYGON_MAX_MEMORY_BYTES string converted to int; api_key forwarded
    with pytest.raises(_SentinelStop):
        DummyStrategy.run_backtest(
            datasource_class={"STOCK": FakeStockSource, "OPTION": PolygonDataBacktesting},
            backtesting_start=datetime(2025, 1, 2),
            backtesting_end=datetime(2025, 1, 3),
            polygon_api_key="explicit-poly-key",
            trader_class=FakeTrader,
            show_plot=False,
            show_tearsheet=False,
            save_tearsheet=False,
            show_indicators=False,
        )
    assert captured_option_kwargs.get("api_key") == "explicit-poly-key"
    assert captured_option_kwargs.get("max_memory") == 500000

    # 2. Explicit max_memory kwarg preserved without duplicate-kwarg TypeError
    captured_option_kwargs.clear()
    with pytest.raises(_SentinelStop):
        DummyStrategy.run_backtest(
            datasource_class={"STOCK": FakeStockSource, "OPTION": PolygonDataBacktesting},
            backtesting_start=datetime(2025, 1, 2),
            backtesting_end=datetime(2025, 1, 3),
            polygon_api_key="explicit-poly-key",
            max_memory=123456,
            trader_class=FakeTrader,
            show_plot=False,
            show_tearsheet=False,
            save_tearsheet=False,
            show_indicators=False,
        )
    assert captured_option_kwargs.get("max_memory") == 123456

    # 3. Non-ThetaData, non-Polygon option adapter does NOT receive ThetaData credentials
    captured_option_kwargs.clear()
    with pytest.raises(_SentinelStop):
        DummyStrategy.run_backtest(
            datasource_class={"STOCK": FakeStockSource, "OPTION": CustomOptionSource},
            backtesting_start=datetime(2025, 1, 2),
            backtesting_end=datetime(2025, 1, 3),
            thetadata_username="td_user",
            thetadata_password="td_password",
            trader_class=FakeTrader,
            show_plot=False,
            show_tearsheet=False,
            save_tearsheet=False,
            show_indicators=False,
        )
    assert "username" not in captured_option_kwargs
    assert "password" not in captured_option_kwargs
