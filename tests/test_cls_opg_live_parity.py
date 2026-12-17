from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from lumibot.backtesting import PandasDataBacktesting
from lumibot.brokers.interactive_brokers_rest import InteractiveBrokersREST
from lumibot.entities import Asset, Data, Order
from lumibot.strategies import Strategy


@pytest.fixture(autouse=True)
def _isolate_pandas_data_source(monkeypatch):
    """Ensure local .env BACKTESTING_DATA_SOURCE never overrides PandasDataBacktesting in unit tests."""
    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    monkeypatch.delenv("BACKTESTING_DATA_SOURCES", raising=False)


def _make_daily_data(symbol: str = "SPY") -> dict:
    dates = pd.bdate_range("2025-01-02", periods=6, freq="B", tz="America/New_York")
    # Distinct open vs close on every bar so fill price proves which auction filled.
    df = pd.DataFrame(
        {
            "open": [100.0, 110.0, 120.0, 130.0, 140.0, 150.0],
            "high": [108.0, 118.0, 128.0, 138.0, 148.0, 158.0],
            "low": [99.0, 109.0, 119.0, 129.0, 139.0, 149.0],
            "close": [105.0, 115.0, 125.0, 135.0, 145.0, 155.0],
            "volume": [1_000_000] * 6,
        },
        index=dates,
    )
    asset = Asset(symbol, asset_type=Asset.AssetType.STOCK)
    return {asset: Data(asset, df, timestep="day")}


def _make_minute_data(symbol: str = "SPY") -> dict:
    days = ["2025-01-02", "2025-01-03", "2025-01-06"]
    idx = []
    opens = []
    closes = []
    for day_i, d in enumerate(days):
        rng = pd.date_range(f"{d} 09:30", f"{d} 15:59", freq="1min", tz="America/New_York")
        idx.extend(rng)
        base = 100.0 + day_i * 20.0
        for m in range(len(rng)):
            # Open ramps by 0.01/min; final bar (15:59) has distinct close = base + 9.99.
            o = base + m * 0.01
            c = (base + 9.99) if m == len(rng) - 1 else (o + 0.005)
            opens.append(o)
            closes.append(c)
    idx = pd.DatetimeIndex(idx)
    opens = np.array(opens)
    closes = np.array(closes)
    df = pd.DataFrame(
        {
            "open": opens,
            "high": np.maximum(opens, closes) + 0.02,
            "low": np.minimum(opens, closes) - 0.02,
            "close": closes,
            "volume": np.full(len(idx), 10_000),
        },
        index=idx,
    )
    asset = Asset(symbol, asset_type=Asset.AssetType.STOCK)
    return {asset: Data(asset, df, timestep="minute")}


def test_daily_cls_order_fills_at_session_close_not_open():
    fills = []

    class DailyClsStrategy(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.sent = False

        def on_trading_iteration(self):
            if not self.sent:
                self.sent = True
                order = self.create_order("SPY", 10, "buy", time_in_force="cls")
                self.submit_order(order)

        def on_filled_order(self, position, order, price, quantity, multiplier):
            fills.append((self.get_datetime(), float(price), order.time_in_force))

    DailyClsStrategy.run_backtest(
        PandasDataBacktesting,
        datetime(2025, 1, 2),
        datetime(2025, 1, 9),
        pandas_data=_make_daily_data(),
        benchmark_asset=None,
        show_plot=False,
        show_tearsheet=False,
        show_indicators=False,
        save_tearsheet=False,
        save_logfile=False,
        quiet_logs=True,
    )
    assert len(fills) == 1
    dt, price, tif = fills[0]
    assert tif == "cls"
    # Close prices are 105, 115, 125... (ends in .0 and % 10 == 5), whereas opens are 100, 110, 120...
    assert price % 10.0 == pytest.approx(5.0), f"Expected CLS fill at close (x5.0), got {price} at {dt}"


def test_minute_cls_order_waits_for_closing_bar_and_fills_at_close():
    fills = []

    class MinuteClsStrategy(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.sent = False

        def on_trading_iteration(self):
            now = self.get_datetime()
            if not self.sent and now.hour == 10 and now.minute == 0:
                self.sent = True
                order = self.create_order("SPY", 10, "buy", time_in_force="cls")
                self.submit_order(order)

        def on_filled_order(self, position, order, price, quantity, multiplier):
            fills.append((self.get_datetime(), float(price)))

    MinuteClsStrategy.run_backtest(
        PandasDataBacktesting,
        datetime(2025, 1, 2),
        datetime(2025, 1, 4),
        pandas_data=_make_minute_data(),
        benchmark_asset=None,
        show_plot=False,
        show_tearsheet=False,
        show_indicators=False,
        save_tearsheet=False,
        save_logfile=False,
        quiet_logs=True,
    )
    assert len(fills) == 1
    dt, price = fills[0]
    assert dt.hour == 15 and dt.minute >= 59, f"Expected CLS fill at closing bar, got {dt}"
    assert price == pytest.approx(109.99, abs=1e-4)


def test_minute_opg_order_submitted_midday_fills_at_next_session_open():
    fills = []

    class MinuteOpgStrategy(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.sent = False

        def on_trading_iteration(self):
            now = self.get_datetime()
            if not self.sent and now.date().day == 2 and now.hour == 14 and now.minute == 0:
                self.sent = True
                order = self.create_order("SPY", 10, "buy", time_in_force="opg")
                self.submit_order(order)

        def on_filled_order(self, position, order, price, quantity, multiplier):
            fills.append((self.get_datetime(), float(price)))

    MinuteOpgStrategy.run_backtest(
        PandasDataBacktesting,
        datetime(2025, 1, 2),
        datetime(2025, 1, 4),
        pandas_data=_make_minute_data(),
        benchmark_asset=None,
        show_plot=False,
        show_tearsheet=False,
        show_indicators=False,
        save_tearsheet=False,
        save_logfile=False,
        quiet_logs=True,
    )
    assert len(fills) == 1
    dt, price = fills[0]
    assert dt.date().day == 3 and dt.hour == 9 and dt.minute == 30, f"Expected next-day 09:30 open fill, got {dt}"
    assert price == pytest.approx(120.0, abs=1e-4)


def test_ibkr_rest_maps_cls_and_opg_order_types():
    broker = InteractiveBrokersREST.__new__(InteractiveBrokersREST)
    broker.data_source = MagicMock()
    broker.data_source.get_conid_from_asset.return_value = 756733
    broker.data_source.get_contract_rules.return_value = {"rules": {"increment": 0.01}}

    asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)

    moc_order = Order("strat", asset, 10, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, time_in_force="cls")
    moc_payload = broker.get_order_data_from_order(moc_order)
    assert moc_payload["orderType"] == "MOC"
    assert moc_payload["tif"] == "DAY"

    loc_order = Order(
        "strat",
        asset,
        10,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=500.0,
        time_in_force="cls",
    )
    loc_payload = broker.get_order_data_from_order(loc_order)
    assert loc_payload["orderType"] == "LOC"
    assert loc_payload["tif"] == "DAY"

    moo_order = Order("strat", asset, 10, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, time_in_force="opg")
    moo_payload = broker.get_order_data_from_order(moo_order)
    assert moo_payload["orderType"] == "MKT"
    assert moo_payload["tif"] == "OPG"
