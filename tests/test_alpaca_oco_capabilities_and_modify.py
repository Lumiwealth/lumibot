"""TDD regressions for Alpaca OCO wire payload, crypto TIF precedence, asset capabilities, and qty modify."""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_UNSUPPORTED
from lumibot.entities import Asset, Order


def _make_alpaca_broker():
    broker = Alpaca.__new__(Alpaca)
    broker.name = "Alpaca"
    broker.api = MagicMock()
    broker.api.submit_order.return_value = SimpleNamespace(id="alpaca-ord-1", status="new")
    broker._unprocessed_orders = []
    broker._new_orders = []
    return broker


def _submitted_fields(broker):
    return broker.api.submit_order.call_args.kwargs["order_data"].to_request_fields()


def test_alpaca_oco_omits_conflicting_top_level_limit_and_stop_prices():
    broker = _make_alpaca_broker()
    order = Order(
        "strat",
        Asset("SPY", asset_type=Asset.AssetType.STOCK),
        10,
        side="sell",
        order_class=Order.OrderClass.OCO,
        limit_price=520.0,
        stop_price=490.0,
        position_filled=True,
    )

    broker._submit_order(order)

    fields = _submitted_fields(broker)
    assert fields["order_class"] == Order.OrderClass.OCO
    assert fields["type"] == Order.OrderType.LIMIT
    assert "limit_price" not in fields, f"OCO must not send top-level limit_price: {fields}"
    assert "stop_price" not in fields, f"OCO must not send top-level stop_price: {fields}"
    assert fields["take_profit"] == {"limit_price": 520.0}
    assert fields["stop_loss"] == {"stop_price": 490.0}


def test_alpaca_oco_with_stop_limit_leg_omits_top_level_prices_and_keeps_leg_limit():
    broker = _make_alpaca_broker()
    order = Order(
        "strat",
        Asset("SPY", asset_type=Asset.AssetType.STOCK),
        5,
        side="sell",
        order_class=Order.OrderClass.OCO,
        limit_price=520.0,
        stop_price=490.0,
        stop_limit_price=489.5,
        position_filled=True,
    )

    broker._submit_order(order)

    fields = _submitted_fields(broker)
    assert "limit_price" not in fields
    assert "stop_price" not in fields
    assert fields["take_profit"] == {"limit_price": 520.0}
    assert fields["stop_loss"] == {"stop_price": 490.0, "limit_price": 489.5}


def test_alpaca_crypto_preserves_ioc_time_in_force_and_defaults_invalid_tif_to_gtc():
    broker = _make_alpaca_broker()
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

    ioc_order = Order("strat", btc, Decimal("0.5"), side="buy", order_type=Order.OrderType.LIMIT, limit_price=60000.0, time_in_force="ioc", quote=usd)
    broker._submit_order(ioc_order)
    assert _submitted_fields(broker)["time_in_force"] == "ioc"

    day_order = Order("strat", btc, Decimal("0.5"), side="buy", order_type=Order.OrderType.LIMIT, limit_price=60000.0, time_in_force="day", quote=usd)
    broker._submit_order(day_order)
    assert _submitted_fields(broker)["time_in_force"] == "gtc"


def test_alpaca_order_support_by_asset_reflects_stock_option_and_crypto_rules():
    caps = Alpaca.order_capabilities(execution_mode="single_trade")
    by_asset = caps["byAsset"]
    # Alpaca now also declares prediction_contract (simple limit orders only).
    assert set(by_asset.keys()) == {"stock", "option", "crypto", "prediction_contract"}

    assert sorted(by_asset["prediction_contract"]["orderTypes"]) == ["limit"]
    assert sorted(by_asset["prediction_contract"]["orderClasses"]) == ["simple"]
    assert by_asset["prediction_contract"]["atomicMultileg"] is False
    assert by_asset["prediction_contract"]["features"]["market"]["status"] == ORDER_UNSUPPORTED
    assert by_asset["prediction_contract"]["features"]["bracket"]["status"] == ORDER_UNSUPPORTED

    assert sorted(by_asset["stock"]["orderTypes"]) == ["limit", "market", "stop", "stop_limit", "trailing_stop"]
    assert sorted(by_asset["stock"]["orderClasses"]) == ["bracket", "oco", "oto", "simple"]
    assert by_asset["stock"]["atomicMultileg"] is False

    assert sorted(by_asset["crypto"]["orderTypes"]) == ["limit", "market", "stop_limit"]
    assert sorted(by_asset["crypto"]["orderClasses"]) == ["simple"]
    assert by_asset["crypto"]["atomicMultileg"] is False
    assert by_asset["crypto"]["features"]["stop"]["status"] == ORDER_UNSUPPORTED
    assert by_asset["crypto"]["features"]["bracket"]["status"] == ORDER_UNSUPPORTED

    assert sorted(by_asset["option"]["orderTypes"]) == ["limit", "market"]
    assert sorted(by_asset["option"]["orderClasses"]) == ["multileg", "simple"]
    assert by_asset["option"]["atomicMultileg"] is True
    assert by_asset["option"]["features"]["stop"]["status"] == ORDER_UNSUPPORTED
    assert by_asset["option"]["features"]["bracket"]["status"] == ORDER_UNSUPPORTED
    assert by_asset["option"]["features"]["multileg"]["status"] == ORDER_NATIVE

    broker = _make_alpaca_broker()
    crypto_bracket = Order(
        "strat",
        Asset("BTC", asset_type=Asset.AssetType.CRYPTO),
        1,
        side="buy",
        order_class=Order.OrderClass.BRACKET,
        secondary_limit_price=70000.0,
        secondary_stop_price=55000.0,
        quote=Asset("USD", asset_type=Asset.AssetType.FOREX),
    )
    assert broker.supports_order(crypto_bracket).mode == ORDER_UNSUPPORTED

    option_stop = Order(
        "strat",
        Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration="2027-01-15", strike=500, right="CALL"),
        1,
        side="buy_to_open",
        order_type=Order.OrderType.STOP,
        stop_price=5.0,
    )
    assert broker.supports_order(option_stop).mode == ORDER_UNSUPPORTED


def test_alpaca_modify_order_supports_quantity_and_updates_order():
    broker = _make_alpaca_broker()
    old_id = str(UUID(int=10))
    new_id = str(UUID(int=11))
    broker.api.get_order_by_id.return_value = SimpleNamespace(id=old_id, status="new", limit_price="100.00")
    broker.api.replace_order_by_id.return_value = SimpleNamespace(id=new_id, status="new", qty="7", limit_price="102.50")

    order = Order("strat", Asset("SPY"), 3, side="buy", limit_price=100.0)
    order.set_identifier(old_id)

    broker._modify_order(order, limit_price=102.50, quantity=7)

    req = broker.api.replace_order_by_id.call_args.kwargs["order_data"]
    fields = req.to_request_fields()
    assert fields["qty"] == 7
    assert fields["limit_price"] == 102.50
    assert str(order.identifier) == new_id
    assert order.quantity == Decimal("7")
    assert order.limit_price == 102.50


def test_alpaca_modify_order_quantity_only_and_rejects_invalid_quantity():
    broker = _make_alpaca_broker()
    old_id = str(UUID(int=20))
    new_id = str(UUID(int=21))
    broker.api.get_order_by_id.return_value = SimpleNamespace(id=old_id, status="new", limit_price="100.00")
    broker.api.replace_order_by_id.return_value = SimpleNamespace(id=new_id, status="new", qty="5")

    order = Order("strat", Asset("SPY"), 2, side="buy", limit_price=100.0)
    order.set_identifier(old_id)

    broker._modify_order(order, quantity=5)
    fields = broker.api.replace_order_by_id.call_args.kwargs["order_data"].to_request_fields()
    assert fields == {"qty": 5}
    assert order.quantity == Decimal("5")

    with pytest.raises(ValueError, match="positive"):
        broker._modify_order(order, quantity=0)

    with pytest.raises(ValueError, match="whole"):
        broker._modify_order(order, quantity=1.5)
