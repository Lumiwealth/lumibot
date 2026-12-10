"""Alpaca multi-leg packages made of plain MARKET legs with no package price.

A strategy that builds market legs and calls ``submit_orders(legs, is_multileg=True)``
without ``order_type``/``price`` must send a market ``mleg`` order. It must not
be turned into a limit order and refused for a missing limit price.
"""
from datetime import date
from unittest.mock import Mock, patch

import pytest

from lumibot.brokers.alpaca import Alpaca
from lumibot.entities.asset import Asset
from lumibot.entities.order import Order


def _broker():
    with patch("lumibot.brokers.alpaca.TradingClient") as client:
        client.return_value = Mock()
        broker = Alpaca({"API_KEY": "k_market_mleg", "API_SECRET": "s_market_mleg", "PAPER": True}, connect_stream=False)
    broker.api = Mock()
    broker.api.submit_order.return_value = Mock(id="mleg-1", status="new", legs=None)
    broker.resolve_option_order_intent = Mock()
    return broker


def _put(strike):
    return Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=strike, right="put")


def _legs(order_type=Order.OrderType.MARKET, limit_price=None):
    return [
        Order(strategy="s", asset=_put(600), quantity=1, side="sell_to_open", order_type=order_type, limit_price=limit_price),
        Order(strategy="s", asset=_put(595), quantity=1, side="buy_to_open", order_type=order_type, limit_price=limit_price),
    ]


def _sent(broker):
    return broker.api.submit_order.call_args.kwargs["order_data"]


def test_market_legs_without_price_submit_market_mleg():
    broker = _broker()
    parent = broker._submit_orders(_legs(), is_multileg=True)[0]
    data = _sent(broker)
    assert str(data.type).lower().endswith("market")
    assert data.order_class == "mleg"
    assert str(data.time_in_force).lower().endswith("day")
    assert getattr(data, "limit_price", None) is None
    assert parent.order_class == Order.OrderClass.MULTILEG


def test_explicit_market_type_without_price_submits_market_mleg():
    broker = _broker()
    broker._submit_orders(_legs(), is_multileg=True, order_type="market")
    assert str(_sent(broker).type).lower().endswith("market")


def test_limit_legs_without_price_still_require_price():
    broker = _broker()
    with pytest.raises(ValueError, match="limit price is required"):
        broker._submit_orders(_legs(Order.OrderType.LIMIT, 1.0), is_multileg=True)
    broker.api.submit_order.assert_not_called()


def test_package_price_without_type_stays_limit():
    broker = _broker()
    broker._submit_orders(_legs(), is_multileg=True, price=1.25)
    data = _sent(broker)
    assert str(data.type).lower().endswith("limit")
    assert float(data.limit_price) == 1.25
