"""Targeted offline unit tests for Bitunix modify_order precision rounding and contract specs."""

from __future__ import annotations

from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.bitunix import Bitunix
from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.entities import Asset, ContractSpec, Order


@pytest.fixture
def bitunix_broker(monkeypatch):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    client = MagicMock()
    client.get_trading_pairs.return_value = {
        "code": 0,
        "data": [
            {
                "symbol": "BTCUSDT",
                "base": "BTC",
                "quote": "USDT",
                "marginCoin": "USDT",
                "basePrecision": 4,
                "quotePrecision": 2,
                "minTradeVolume": "0.001",
            },
            {
                "symbol": "SOLUSDT",
                "base": "SOL",
                "quote": "USDT",
                "basePrecision": 1,
                "quotePrecision": 3,
                "minTradeVolume": "0.1",
            },
        ],
    }
    client.get_position_mode.return_value = {"code": 0, "data": {"positionMode": "HEDGE"}}
    client.change_leverage.return_value = {"code": 0}
    client.modify_order.return_value = {"code": 0, "data": {"orderId": "ord-1"}}

    monkeypatch.setattr("lumibot.brokers.bitunix._get_bitunix_client_class", lambda: (lambda **_: client))
    ds = MagicMock()
    ds.client_symbols = set()
    broker = Bitunix(
        {"API_KEY": "k", "API_SECRET": "s", "TRADING_MODE": "FUTURES"},
        connect_stream=False,
        data_source=ds,
    )
    try:
        yield broker, client
    finally:
        broker.cleanup_streams()


def test_modify_order_via_base_broker_quantizes_price_and_quantity_round_down(bitunix_broker):
    broker, client = bitunix_broker
    asset = Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE, leverage=3)
    order = Order("strat", asset, Decimal("0.25"), side="buy", order_type="limit", limit_price=50000.0)
    order.identifier = "ord-1"

    updated = broker.modify_order(order, limit_price=50123.999, quantity=0.12349)

    assert updated is order
    client.modify_order.assert_called_once_with(
        orderId="ord-1",
        symbol="BTCUSDT",
        price="50123.99",
        quantity="0.1234",
    )
    assert order.limit_price == Decimal("50123.99")
    assert order.quantity == Decimal("0.1234")


def test_modify_order_refuses_stop_price_and_below_minimum_quantity(bitunix_broker):
    broker, client = bitunix_broker
    asset = Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE)
    order = Order("strat", asset, Decimal("0.25"), side="buy", order_type="limit", limit_price=50000.0)
    order.identifier = "ord-1"

    with pytest.raises(LumibotBrokerAPIError, match="Stop price modification is not supported"):
        broker.modify_order(order, stop_price=49000.0)

    with pytest.raises(LumibotBrokerAPIError, match="minTradeVolume"):
        broker.modify_order(order, quantity=0.0005)

    with pytest.raises(LumibotBrokerAPIError, match="must be positive"):
        broker.modify_order(order, limit_price=0.001)

    client.modify_order.assert_not_called()


def test_modify_order_legacy_price_keyword_remains_compatible(bitunix_broker):
    broker, client = bitunix_broker
    asset = Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE)
    order = Order("strat", asset, Decimal("0.25"), side="buy", order_type="limit", limit_price=50000.0)
    order.identifier = "ord-legacy"

    broker._modify_order(order, price=49999.555)

    client.modify_order.assert_called_once_with(orderId="ord-legacy", symbol="BTCUSDT", price="49999.55")


def test_get_contract_spec_returns_base_unit_and_defaults_margin_coin(bitunix_broker):
    broker, client = bitunix_broker
    btc_spec = broker.get_contract_spec(Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE))
    assert isinstance(btc_spec, ContractSpec)
    assert (btc_spec.base, btc_spec.quote, btc_spec.settle, btc_spec.quantity_unit) == (
        "BTC",
        "USDT",
        "USDT",
        "base",
    )

    sol_spec = broker.get_contract_spec(Asset("SOLUSDT", Asset.AssetType.CRYPTO_FUTURE))
    assert (sol_spec.base, sol_spec.quote, sol_spec.settle, sol_spec.quantity_unit) == (
        "SOL",
        "USDT",
        "USDT",
        "base",
    )

    client.get_trading_pairs.return_value = {"code": 10002, "msg": "error"}
    with pytest.raises(LumibotBrokerAPIError, match="contract metadata"):
        broker.get_contract_spec(Asset("UNKNOWNUSDT", Asset.AssetType.CRYPTO_FUTURE))


def test_submit_rejects_non_crypto_future_asset_without_calling_exchange(bitunix_broker):
    broker, client = bitunix_broker
    stock_order = Order("strat", Asset("SPY", Asset.AssetType.STOCK), Decimal("1"), side="buy")

    result = broker.submit_order(stock_order)

    assert result.status == Order.OrderStatus.ERROR
    assert "CRYPTO_FUTURE" in str(result.error_message)
    client.place_order.assert_not_called()
