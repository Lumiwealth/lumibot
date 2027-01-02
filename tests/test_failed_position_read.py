"""A failed position read must not look like an empty account."""
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.interactive_brokers_rest import InteractiveBrokersREST
from lumibot.brokers.tradier import Tradier
from lumibot.entities import Asset, Position

OWNER = SimpleNamespace(name="S", quote_asset=Asset("USD", "forex"))


def ibkr_rest():
    source = MagicMock(SOURCE="InteractiveBrokersREST")
    source.get_positions.return_value = None
    return InteractiveBrokersREST(
        {"IB_ACCOUNT_ID": "DU1", "API_URL": "http://127.0.0.1:1"}, data_source=source, connect_stream=False
    )


def tradier():
    broker = Tradier(account_number="A1", access_token="token", paper=True, connect_stream=False)
    broker.tradier = MagicMock()
    broker.tradier.account.get_positions.side_effect = RuntimeError("bad response")
    return broker


@pytest.fixture(params=[ibkr_rest, tradier], ids=lambda make: make.__name__)
def broker(request):
    broker = request.param()
    broker._filled_positions.append(Position("S", Asset("SPY"), 100))
    broker.submit_orders = MagicMock()
    return broker


def closing_orders(broker):
    broker.sell_all("S", strategy=OWNER)
    (orders,), _ = broker.submit_orders.call_args
    return [(order.side, order.quantity) for order in orders]


def test_failed_read_keeps_tracked_positions(broker):
    broker.sync_positions(OWNER)
    assert broker.get_tracked_position("S", Asset("SPY")).quantity == 100


def test_sell_all_closes_last_known_positions(broker):
    assert closing_orders(broker) == [("sell", 100)]


def test_empty_account_still_clears_tracked_positions(broker, monkeypatch):
    monkeypatch.setattr(broker, "_pull_positions", lambda _strategy: [])
    assert closing_orders(broker) == []
