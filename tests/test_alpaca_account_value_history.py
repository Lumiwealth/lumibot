"""Regression tests for Alpaca.get_historical_account_value with alpaca-py TradingClient."""

from datetime import timezone
from types import SimpleNamespace
from unittest.mock import create_autospec

import math
import pandas as pd
import pytest

from alpaca.trading.client import TradingClient
from alpaca.trading.models import PortfolioHistory
from alpaca.trading.requests import GetPortfolioHistoryRequest

from lumibot.brokers.alpaca import Alpaca


def _make_alpaca_stub(api):
    broker = object.__new__(Alpaca)
    broker.api = api
    return broker


def test_alpaca_declares_account_history_resolutions():
    assert Alpaca.ACCOUNT_HISTORY_RESOLUTIONS == frozenset({"minute", "hour", "day"})


def test_alpaca_get_historical_account_value_uses_get_portfolio_history_request_and_returns_utc_frames():
    recorded_requests = []

    class StrictTradingClientStub:
        # Exact signature of alpaca.trading.client.TradingClient.get_portfolio_history.
        # Rejects legacy alpaca-trade-api keyword arguments such as period=...
        def get_portfolio_history(self, history_filter=None):
            assert isinstance(history_filter, GetPortfolioHistoryRequest)
            recorded_requests.append(history_filter)
            if history_filter.timeframe == "1D":
                return PortfolioHistory(
                    timestamp=[1704153600, 1704240000],
                    equity=[20000.0, 20500.25],
                    profit_loss=[0.0, 500.25],
                    profit_loss_pct=[0.0, 0.0250125],
                    base_value=20000.0,
                    timeframe="1D",
                )
            if history_filter.timeframe == "1H":
                return PortfolioHistory(
                    timestamp=[1704294000, 1704297600],
                    equity=[20500.25, 20450.0],
                    profit_loss=[0.0, -50.25],
                    profit_loss_pct=[None, -0.002451],
                    base_value=20500.25,
                    timeframe="1H",
                )
            if history_filter.timeframe == "1Min":
                return PortfolioHistory(
                    timestamp=[1704297600, 1704297660],
                    equity=[20450.0, 0.0],
                    profit_loss=[0.0, -20450.0],
                    profit_loss_pct=[0.0, -1.0],
                    base_value=20450.0,
                    timeframe="1Min",
                )
            raise AssertionError(f"Unexpected timeframe: {history_filter.timeframe}")

    broker = _make_alpaca_stub(StrictTradingClientStub())

    result = broker.get_historical_account_value()

    assert set(result.keys()) == {"minute", "hour", "day"}
    assert [(r.period, r.timeframe, r.extended_hours) for r in recorded_requests] == [
        ("12M", "1D", None),
        ("30D", "1H", True),
        ("1D", "1Min", True),
    ]

    for resolution in ("day", "hour", "minute"):
        df = result[resolution]
        assert isinstance(df, pd.DataFrame)
        assert isinstance(df.index, pd.DatetimeIndex)
        assert df.index.name == "timestamp"
        assert df.index.tz is not None
        assert all(ts.to_pydatetime().tzinfo == timezone.utc for ts in df.index)
        assert list(df.columns) == ["equity", "profit_loss", "profit_loss_pct"]

    assert result["day"]["equity"].tolist() == [20000.0, 20500.25]
    assert result["day"]["profit_loss"].tolist() == [0.0, 500.25]
    assert result["day"]["profit_loss_pct"].tolist() == pytest.approx([0.0, 0.0250125])
    assert result["day"].index.tolist() == list(
        pd.to_datetime([1704153600, 1704240000], unit="s", utc=True)
    )

    assert result["hour"]["equity"].tolist() == [20500.25, 20450.0]
    assert math.isnan(result["hour"]["profit_loss_pct"].iloc[0])
    assert result["hour"]["profit_loss_pct"].iloc[1] == pytest.approx(-0.002451)

    assert result["minute"]["equity"].tolist() == [20450.0, 0.0]
    assert result["minute"].index.tolist() == list(
        pd.to_datetime([1704297600, 1704297660], unit="s", utc=True)
    )


def test_alpaca_get_historical_account_value_matches_real_trading_client_autospec():
    api = create_autospec(TradingClient, instance=True)
    api.get_portfolio_history.side_effect = [
        PortfolioHistory(
            timestamp=[1704153600],
            equity=[10000.0],
            profit_loss=[0.0],
            profit_loss_pct=[0.0],
            base_value=10000.0,
            timeframe="1D",
        ),
        PortfolioHistory(
            timestamp=[1704294000],
            equity=[10100.0],
            profit_loss=[100.0],
            profit_loss_pct=[0.01],
            base_value=10000.0,
            timeframe="1H",
        ),
        PortfolioHistory(
            timestamp=[1704297600],
            equity=[10125.5],
            profit_loss=[125.5],
            profit_loss_pct=[0.01255],
            base_value=10000.0,
            timeframe="1Min",
        ),
    ]
    broker = _make_alpaca_stub(api)

    import numpy as np

    with np.errstate(all="raise"):
        result = broker.get_historical_account_value()

    assert api.get_portfolio_history.call_count == 3
    for call in api.get_portfolio_history.call_args_list:
        assert len(call.args) == 1
        assert call.kwargs == {}
        assert isinstance(call.args[0], GetPortfolioHistoryRequest)
    assert result["minute"]["equity"].tolist() == [10125.5]
    assert result["hour"]["equity"].tolist() == [10100.0]
    assert result["day"]["equity"].tolist() == [10000.0]


def test_alpaca_get_historical_account_value_handles_empty_none_and_raw_dict_responses():
    api = create_autospec(TradingClient, instance=True)
    api.get_portfolio_history.side_effect = [
        # Empty PortfolioHistory (e.g., brand-new account)
        PortfolioHistory(
            timestamp=[],
            equity=[],
            profit_loss=[],
            profit_loss_pct=[],
            base_value=None,
            timeframe="1D",
        ),
        # None response
        None,
        # Raw dict (e.g., TradingClient(raw_data=True)) with a None timestamp,
        # a None equity value, and shorter profit_loss_pct list
        {
            "timestamp": [1704297660, None, 1704297600],
            "equity": [None, 9999.0, 15000.0],
            "profit_loss": [None, 0.0, 250.0],
            "profit_loss_pct": [0.0],
        },
    ]
    broker = _make_alpaca_stub(api)

    import numpy as np

    with np.errstate(all="raise"):
        result = broker.get_historical_account_value()

    for resolution in ("day", "hour"):
        df = result[resolution]
        assert df.empty
        assert isinstance(df.index, pd.DatetimeIndex)
        assert df.index.tz is not None
        assert list(df.columns) == ["equity", "profit_loss", "profit_loss_pct"]

    minute_df = result["minute"]
    # Invalid None timestamp row dropped; remaining rows sorted chronologically in UTC.
    assert minute_df.index.tolist() == list(
        pd.to_datetime([1704297600, 1704297660], unit="s", utc=True)
    )
    assert minute_df["equity"].iloc[0] == 15000.0
    assert math.isnan(minute_df["equity"].iloc[1])
    assert minute_df["profit_loss"].iloc[0] == 250.0
    assert math.isnan(minute_df["profit_loss_pct"].iloc[0])


def test_alpaca_get_historical_account_value_preserves_legacy_kwargs_and_df_mocks():
    legacy_calls = []

    def _frame(value):
        return pd.DataFrame(
            {"equity": [value], "profit_loss": [0.0], "profit_loss_pct": [0.0]},
            index=pd.to_datetime([1704297600], unit="s", utc=True),
        )

    class LegacyAlpacaTradeApiStub:
        def get_portfolio_history(self, period=None, timeframe=None, extended_hours=None):
            legacy_calls.append((period, timeframe, extended_hours))
            return SimpleNamespace(df=_frame(12345.0))

    broker = _make_alpaca_stub(LegacyAlpacaTradeApiStub())

    result = broker.get_historical_account_value()

    assert legacy_calls == [
        ("12M", "1D", None),
        ("30D", "1H", True),
        ("1D", "1Min", True),
    ]
    assert result["day"]["equity"].tolist() == [12345.0]
    assert result["hour"]["equity"].tolist() == [12345.0]
    assert result["minute"]["equity"].tolist() == [12345.0]


def test_alpaca_get_historical_account_value_handles_non_finite_timestamps_and_request_df_wrapper():
    df_stub = pd.DataFrame(
        {"equity": [5000.0], "profit_loss": [0.0], "profit_loss_pct": [0.0]},
        index=pd.to_datetime([1704297600], unit="s", utc=True),
    )

    api = create_autospec(TradingClient, instance=True)
    api.get_portfolio_history.side_effect = [
        # Non-finite and string timestamps must be coerced and dropped without OverflowError.
        {
            "timestamp": [float("inf"), float("nan"), "bad", 1704153600],
            "equity": [1.0, 2.0, 3.0, 25000.0],
            "profit_loss": [0.0, 0.0, 0.0, 100.0],
            "profit_loss_pct": [0.0, 0.0, 0.0, 0.004],
        },
        # All-invalid timestamps should yield a clean empty UTC-indexed DataFrame.
        {
            "timestamp": [None, "invalid", float("inf")],
            "equity": [1.0, 2.0, 3.0],
            "profit_loss": [0.0, 0.0, 0.0],
            "profit_loss_pct": [0.0, 0.0, 0.0],
        },
        # Request-based mock returning a legacy .df wrapper.
        SimpleNamespace(df=df_stub),
    ]
    broker = _make_alpaca_stub(api)

    import numpy as np

    with np.errstate(all="raise"):
        result = broker.get_historical_account_value()

    assert result["day"].index.tolist() == list(pd.to_datetime([1704153600], unit="s", utc=True))
    assert result["day"]["equity"].tolist() == [25000.0]

    assert result["hour"].empty
    assert isinstance(result["hour"].index, pd.DatetimeIndex)
    assert result["hour"].index.tz is not None

    assert result["minute"] is df_stub

