"""TDD regressions for _modify_order(quantity=...) across Schwab/Tradier/ProjectX/CCXT + Schwab error propagation."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

from lumibot.brokers.broker import LumibotBrokerAPIError
from lumibot.brokers.ccxt import Ccxt
from lumibot.brokers.projectx import ProjectX
from lumibot.brokers.schwab import Schwab
from lumibot.brokers.tradier import Tradier
from lumibot.entities import Asset, Order


def _make_schwab_broker():
    broker = Schwab.__new__(Schwab)
    broker.name = "Schwab"
    broker.schwab_authorization_error = False
    broker.hash_value = "hash-123"
    broker.client = MagicMock()
    broker._schwab_pace = Mock()
    broker._pull_broker_order = Mock(return_value={"orderId": 1001, "status": "WORKING"})
    return broker


def test_schwab_modify_order_supports_quantity_on_stock_and_option():
    broker = _make_schwab_broker()
    resp = SimpleNamespace(status_code=201, headers={"Location": "https://api.schwabapi.com/orders/2002"}, text="")
    broker.client.replace_order.return_value = resp

    stock_order = Order("strat", Asset("AAPL", asset_type=Asset.AssetType.STOCK), 10, side="buy", limit_price=180.0)
    stock_order.set_identifier("1001")

    broker._modify_order(stock_order, limit_price=182.5, quantity=25)

    spec = broker.client.replace_order.call_args.args[2]
    assert spec["orderLegCollection"][0]["quantity"] == 25
    assert str(stock_order.identifier) == "2002"
    assert stock_order.quantity == Decimal("25")
    assert stock_order.limit_price == 182.5

    # Option quantity modify
    resp2 = SimpleNamespace(status_code=201, headers={"Location": "https://api.schwabapi.com/orders/2003"}, text="")
    broker.client.replace_order.return_value = resp2
    opt_asset = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2027, 1, 15), strike=500, right="CALL")
    opt_order = Order("strat", opt_asset, 2, side=Order.OrderSide.BUY_TO_OPEN, limit_price=4.50)
    opt_order.set_identifier("1002")

    broker._modify_order(opt_order, limit_price=4.75, quantity=5)

    opt_spec = broker.client.replace_order.call_args.args[2]
    assert opt_spec["orderLegCollection"][0]["quantity"] == 5
    assert str(opt_order.identifier) == "2003"
    assert opt_order.quantity == Decimal("5")


def test_schwab_modify_order_propagates_errors_instead_of_swallowing():
    order = Order("strat", Asset("AAPL"), 10, side="buy", limit_price=180.0)
    order.set_identifier("1001")

    # 1. Auth error raises LumibotBrokerAPIError
    broker = _make_schwab_broker()
    broker.schwab_authorization_error = True
    with pytest.raises(LumibotBrokerAPIError, match="authorization"):
        broker._modify_order(order, limit_price=181.0)

    # 2. Missing client/hash raises LumibotBrokerAPIError
    broker = _make_schwab_broker()
    broker.hash_value = None
    with pytest.raises(LumibotBrokerAPIError, match="initialized"):
        broker._modify_order(order, limit_price=181.0)

    # 3. Missing identifier raises ValueError
    broker = _make_schwab_broker()
    no_id = Order("strat", Asset("AAPL"), 10, side="buy", limit_price=180.0)
    no_id.identifier = None
    with pytest.raises(ValueError, match="identifier"):
        broker._modify_order(no_id, limit_price=181.0)

    # 4. HTTP 400 rejection raises LumibotBrokerAPIError instead of silently returning None
    broker = _make_schwab_broker()
    broker.client.replace_order.return_value = SimpleNamespace(
        status_code=400, headers={}, text='{"message":"Order cannot be replaced"}'
    )
    with pytest.raises(LumibotBrokerAPIError, match="400"):
        broker._modify_order(order, limit_price=181.0)

    # 5. Transport exception propagates as LumibotBrokerAPIError instead of being swallowed
    broker = _make_schwab_broker()
    broker.client.replace_order.side_effect = RuntimeError("schwab gateway timeout")
    with pytest.raises(LumibotBrokerAPIError, match="schwab gateway timeout"):
        broker._modify_order(order, limit_price=181.0)

    # 6. Missing original order raises LumibotBrokerAPIError
    broker = _make_schwab_broker()
    broker._pull_broker_order.return_value = None
    with pytest.raises(LumibotBrokerAPIError, match="original order"):
        broker._modify_order(order, limit_price=181.0)

    # 7. Non-positive quantity raises ValueError before wire call
    broker = _make_schwab_broker()
    with pytest.raises(ValueError, match="positive"):
        broker._modify_order(order, quantity=0)
    broker.client.replace_order.assert_not_called()


def test_tradier_modify_order_accepts_quantity_and_rejects_unsupported_quantity_change():
    broker = Tradier.__new__(Tradier)
    broker.name = "Tradier"
    broker.tradier = SimpleNamespace(orders=SimpleNamespace(modify=Mock(return_value={"id": "55", "status": "ok"})))

    order = Order("strat", Asset("SPY"), 10, side="buy", limit_price=500.0)
    order.set_identifier("55")

    # Changing quantity raises ValueError cleanly (not TypeError) with zero wire calls
    with pytest.raises(ValueError, match="quantity"):
        broker._modify_order(order, limit_price=501.0, quantity=20)
    broker.tradier.orders.modify.assert_not_called()

    # Passing unchanged quantity alongside a price change succeeds without error
    broker._modify_order(order, limit_price=501.0, quantity=10)
    broker.tradier.orders.modify.assert_called_once_with("55", limit_price=501.0, stop_price=None)


def test_projectx_modify_order_supports_quantity_and_updates_order():
    broker = ProjectX.__new__(ProjectX)
    broker.name = "ProjectX"
    broker.account_id = 42
    broker.logger = MagicMock()
    broker.data_source = SimpleNamespace(_get_contract_id_from_asset=Mock(return_value="CON.F.US.MES.Z26"))
    broker.client = SimpleNamespace(
        get_contract_tick_size=Mock(return_value=0.25),
        round_to_tick_size=Mock(side_effect=lambda p, t: round(p / t) * t),
        order_modify=Mock(return_value={"success": True}),
    )

    order = Order("strat", Asset("MES", asset_type=Asset.AssetType.FUTURE), 2, side="buy", limit_price=5000.0)
    order.set_identifier("9001")

    ok = broker._modify_order(order, limit_price=5001.25, quantity=5)

    assert ok is True
    broker.client.order_modify.assert_called_once_with(
        account_id=42,
        order_id=9001,
        size=5,
        limit_price=5001.25,
        stop_price=None,
    )
    assert order.quantity == Decimal("5")
    assert order.limit_price == 5001.25

    with pytest.raises(ValueError, match="positive"):
        broker._modify_order(order, quantity=0)


def test_ccxt_modify_order_supports_quantity_and_guards_edit_order_capability(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
    broker = Ccxt(
        {"exchange_id": "okx", "apiKey": "k", "secret": "s", "password": "p", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets([{
        "id": "BTC-USDT", "symbol": "BTC/USDT", "base": "BTC", "quote": "USDT",
        "baseId": "BTC", "quoteId": "USDT", "settle": None, "settleId": None,
        "type": "spot", "spot": True, "swap": False, "future": False, "option": False,
        "contract": False, "linear": False, "inverse": False, "active": True,
        "precision": {"amount": 0.001, "price": 0.1},
        "limits": {"amount": {"min": None, "max": None}, "price": {"min": None, "max": None}, "cost": {"min": None, "max": None}},
        "info": {},
    }])
    broker.data_source._markets_loaded = True
    broker.api.edit_order = Mock(return_value={"id": "ord-1", "status": "open", "filled": 0.0, "amount": 2.5, "price": 61000.0})

    order = Order("strat", Asset("BTC", asset_type="crypto"), Decimal("1.0"), side="buy", limit_price=60000.0, quote=Asset("USDT", asset_type="crypto"))
    order.set_identifier("ord-1")
    order.status = Order.OrderStatus.OPEN

    broker._modify_order(order, limit_price=61000.0, quantity=Decimal("2.5"))

    assert broker.api.edit_order.call_count == 1
    args = broker.api.edit_order.call_args.args
    assert args[0] == "ord-1"
    assert args[1] == "BTC/USDT"
    assert Decimal(str(args[4])) == Decimal("2.5")
    assert Decimal(str(args[5])) == Decimal("61000")
    assert order.quantity == Decimal("2.5")
    assert order.limit_price == Decimal("61000")

    # Guard when exchange.has['editOrder'] is False
    broker.api.edit_order.reset_mock()
    broker.api.has["editOrder"] = False
    with pytest.raises(NotImplementedError, match="editOrder"):
        broker._modify_order(order, limit_price=62000.0, quantity=Decimal("3.0"))
    broker.api.edit_order.assert_not_called()
