"""Alpaca supplies a stable account identity so scheduled restarts restore order checkpoints."""
from types import SimpleNamespace
from unittest.mock import MagicMock

from alpaca.data.historical import (
    CryptoHistoricalDataClient, OptionHistoricalDataClient, StockHistoricalDataClient,
)
from alpaca.trading.client import TradingClient
from lumibot.brokers.alpaca import Alpaca
from lumibot.data_sources.alpaca_data import AlpacaData


def make_broker(trading):
    data = AlpacaData(
        {"PAPER": True},
        stock_client=MagicMock(spec=StockHistoricalDataClient),
        crypto_client=MagicMock(spec=CryptoHistoricalDataClient),
        option_client=MagicMock(spec=OptionHistoricalDataClient),
    )
    return Alpaca({"PAPER": True}, trading_client=trading, data_source=data,
                  connect_stream=False, start_orders_thread=False)


def account(**fields):
    base = dict(id="7c1e2f4a-0000-4000-8000-000000000001", account_number="PA0000TEST1",
                cash="1000", long_market_value="0", short_market_value="0", portfolio_value="1000")
    base.update(fields)
    return SimpleNamespace(**base)


def test_identity_comes_from_the_account_api_and_is_read_once():
    trading = MagicMock(spec=TradingClient)
    trading.get_account.return_value = account()
    broker = make_broker(trading)
    identity = broker._order_checkpoint_account_identity()
    assert identity == {"account_id": "7c1e2f4a-0000-4000-8000-000000000001", "environment": "paper"}
    assert broker._order_checkpoint_account_identity() == identity
    trading.get_account.assert_called_once_with()


def test_identity_falls_back_to_account_number_and_is_none_when_unreadable():
    trading = MagicMock(spec=TradingClient)
    trading.get_account.return_value = account(id=None)
    assert make_broker(trading)._order_checkpoint_account_identity() == {
        "account_id": "PA0000TEST1", "environment": "paper"}

    failing = MagicMock(spec=TradingClient)
    failing.get_account.side_effect = RuntimeError("network down")
    broker = make_broker(failing)
    assert broker._order_checkpoint_account_identity() is None
    # A transient failure is not cached; the next attempt can still bind.
    failing.get_account.side_effect = None
    failing.get_account.return_value = account()
    assert broker._order_checkpoint_account_identity()["account_id"].startswith("7c1e2f4a")


def test_checkpoint_from_one_run_restores_in_the_next_run_on_the_same_account():
    first_client = MagicMock(spec=TradingClient)
    first_client.get_account.return_value = account()
    state = make_broker(first_client).export_order_state("same-name")
    assert state["account"]["account_id"] == "7c1e2f4a-0000-4000-8000-000000000001"

    second_client = MagicMock(spec=TradingClient)
    second_client.get_account.return_value = account()
    make_broker(second_client).restore_order_state(state, "same-name")  # no ValueError

    other_client = MagicMock(spec=TradingClient)
    other_client.get_account.return_value = account(id="other-account", account_number="PA0000OTHER")
    try:
        make_broker(other_client).restore_order_state(state, "same-name")
    except ValueError as exc:
        assert "different account" in str(exc)
    else:
        raise AssertionError("checkpoint from another account must not restore")
