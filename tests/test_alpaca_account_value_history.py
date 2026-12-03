from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
from alpaca.trading.models import PortfolioHistory
from alpaca.trading.requests import GetPortfolioHistoryRequest

from lumibot.brokers.alpaca import Alpaca


def _fake_trading_client(responses):
    """Enforce the exact alpaca-py TradingClient.get_portfolio_history(history_filter=...) signature."""

    def get_portfolio_history(history_filter=None):
        assert isinstance(history_filter, GetPortfolioHistoryRequest)
        return responses[history_filter.timeframe]

    return SimpleNamespace(get_portfolio_history=Mock(side_effect=get_portfolio_history))


def test_alpaca_get_historical_account_value_uses_get_portfolio_history_request():
    broker = object.__new__(Alpaca)
    responses = {
        "1D": PortfolioHistory(
            timestamp=[1796169600, 1796256000],
            equity=[100_000.0, 101_250.5],
            profit_loss=[0.0, 1_250.5],
            profit_loss_pct=[0.0, 0.012505],
            base_value=100_000.0,
            timeframe="1D",
        ),
        "1H": PortfolioHistory(
            timestamp=[1796241600, 1796245200],
            equity=[101_000.0, 101_250.5],
            profit_loss=[1_000.0, 1_250.5],
            profit_loss_pct=[0.01, 0.012505],
            base_value=100_000.0,
            timeframe="1H",
        ),
        "1Min": PortfolioHistory(
            timestamp=[1796245140, 1796245200],
            equity=[101_200.0, 101_250.5],
            profit_loss=[1_200.0, 1_250.5],
            profit_loss_pct=[0.012, 0.012505],
            base_value=100_000.0,
            timeframe="1Min",
        ),
    }
    broker.api = _fake_trading_client(responses)

    result = broker.get_historical_account_value()

    assert set(result) == {"minute", "hour", "day"}
    for key in ("minute", "hour", "day"):
        frame = result[key]
        assert isinstance(frame, pd.DataFrame)
        assert frame.index.tz is not None
        assert "equity" in frame.columns
    assert result["minute"].index.tolist() == list(
        pd.to_datetime([1796245140, 1796245200], unit="s", utc=True)
    )
    assert result["minute"]["equity"].tolist() == [101_200.0, 101_250.5]
    assert result["day"]["equity"].tolist() == [100_000.0, 101_250.5]


def test_alpaca_get_historical_account_value_handles_dict_and_empty_responses():
    broker = object.__new__(Alpaca)
    responses = {
        "1D": {"timestamp": [], "equity": [], "profit_loss": [], "profit_loss_pct": []},
        "1H": {"timestamp": [1796245200], "equity": [99_500.0], "profit_loss": [-500.0], "profit_loss_pct": [-0.005]},
        "1Min": PortfolioHistory(
            timestamp=[],
            equity=[],
            profit_loss=[],
            profit_loss_pct=[],
            base_value=100_000.0,
            timeframe="1Min",
        ),
    }
    broker.api = _fake_trading_client(responses)

    result = broker.get_historical_account_value()

    assert result["day"].empty
    assert result["minute"].empty
    assert list(result["day"].columns) == ["equity", "profit_loss", "profit_loss_pct"]
    assert result["hour"]["equity"].tolist() == [99_500.0]
    assert result["hour"].index.tz is not None
