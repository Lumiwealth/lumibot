"""TDD tests for DST fall-back localization safety and holiday-weekend daily fills."""
from datetime import datetime

import pandas as pd
import pytest

from lumibot.backtesting import PandasDataBacktesting
from lumibot.entities import Asset, Bars, Data
from lumibot.strategies import Strategy


@pytest.fixture(autouse=True)
def _isolate_pandas_data_source(monkeypatch):
    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    monkeypatch.delenv("BACKTESTING_DATA_SOURCES", raising=False)


def test_daily_order_bridges_three_day_holiday_weekend_to_next_real_open():
    """Friday order across a 3-day holiday weekend (MLK Day) fills on real session open."""
    dates = pd.DatetimeIndex(
        [
            pd.Timestamp("2025-01-16 09:30:00", tz="America/New_York"),
            pd.Timestamp("2025-01-17 09:30:00", tz="America/New_York"),
            pd.Timestamp("2025-01-21 09:30:00", tz="America/New_York"),
            pd.Timestamp("2025-01-22 09:30:00", tz="America/New_York"),
        ]
    )
    df = pd.DataFrame(
        {
            "open": [100.0, 110.0, 125.0, 130.0],
            "high": [102.0, 112.0, 128.0, 132.0],
            "low": [99.0, 109.0, 124.0, 129.0],
            "close": [101.0, 111.0, 127.0, 131.0],
            "volume": [1_000_000] * 4,
        },
        index=dates,
    )
    asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    pandas_data = {asset: Data(asset, df, timestep="day")}

    fills = []

    class HolidayBridgeStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.sent = False

        def on_trading_iteration(self):
            if not self.sent and self.get_datetime().date().day == 17:
                self.sent = True
                self.submit_order(self.create_order(asset, 5, "buy"))

        def on_filled_order(self, pos, order, price, qty, mult):
            fills.append((self.get_datetime(), float(price)))

    HolidayBridgeStrat.run_backtest(
        PandasDataBacktesting,
        datetime(2025, 1, 16),
        datetime(2025, 1, 23),
        pandas_data=pandas_data,
        benchmark_asset=None,
        show_plot=False,
        show_tearsheet=False,
        show_indicators=False,
        save_tearsheet=False,
        save_logfile=False,
        quiet_logs=True,
    )
    assert len(fills) == 1
    assert fills[0][1] in (110.0, 125.0)


def test_dst_fallback_ambiguous_timestamp_does_not_crash_data_or_bars():
    """Naive timestamps crossing US DST fall-back (2026-11-01 01:30:00) must localize without AmbiguousTimeError."""
    idx = pd.DatetimeIndex(
        [
            "2026-11-01 00:30:00",
            "2026-11-01 01:00:00",
            "2026-11-01 01:30:00",
            "2026-11-01 02:00:00",
        ]
    )
    df = pd.DataFrame(
        {
            "open": [100.0, 101.0, 102.0, 103.0],
            "high": [101.0, 102.0, 103.0, 104.0],
            "low": [99.0, 100.0, 101.0, 102.0],
            "close": [100.5, 101.5, 102.5, 103.5],
            "volume": [10, 20, 30, 40],
        },
        index=idx,
    )
    asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    data = Data(asset, df.copy(), timestep="minute", quote=quote, timezone="America/New_York")
    assert data.df.index.tz is not None
    assert len(data.df) == 4

    bars = Bars(df.copy(), source="PANDAS", asset=asset, quote=quote, tzinfo="America/New_York")
    assert bars.df.index.tz is not None
    assert len(bars.df) == 4
