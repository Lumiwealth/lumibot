"""TDD regressions for Tradovate _parse_broker_order prices/timestamps and _pull_all_orders startup/reconnect."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock

from lumibot.brokers.tradovate import Tradovate
from lumibot.entities import Order


def _make_tradovate_broker():
    broker = Tradovate(
        config={
            "USERNAME": "demo_user",
            "DEDICATED_PASSWORD": "demo_password",
            "CID": "123",
            "SECRET": "demo_secret",
            "IS_PAPER": True,
            "CONNECT_ON_INIT": False,
        },
        connect_stream=False,
    )
    broker._get_contract_details = Mock(return_value={"id": 101, "name": "MESZ6"})
    return broker


def test_tradovate_parse_broker_order_populates_all_prices_and_timestamps():
    broker = _make_tradovate_broker()

    # Working stop-limit order with both stopPrice and price, plus created/updated timestamps
    working_raw = {
        "id": 5001,
        "contractId": 101,
        "orderQty": 3,
        "action": "Buy",
        "orderType": "StopLimit",
        "price": 5102.25,
        "stopPrice": 5100.00,
        "ordStatus": "Working",
        "timestamp": "2026-12-10T14:30:00Z",
        "updatedAt": "2026-12-10T14:31:15Z",
    }
    parsed = broker._parse_broker_order(working_raw, strategy_name="strat")
    assert parsed is not None
    assert parsed.order_type == Order.OrderType.STOP_LIMIT
    assert parsed.limit_price == 5102.25
    assert parsed.stop_limit_price == 5102.25
    assert parsed.stop_price == 5100.00
    assert parsed.created_at == datetime(2026, 12, 10, 14, 30, 0, tzinfo=timezone.utc)
    assert parsed.broker_create_date == datetime(2026, 12, 10, 14, 30, 0, tzinfo=timezone.utc)
    assert parsed.updated_at == datetime(2026, 12, 10, 14, 31, 15, tzinfo=timezone.utc)
    assert parsed.broker_update_date == datetime(2026, 12, 10, 14, 31, 15, tzinfo=timezone.utc)
    assert parsed.filled_at is None
    assert parsed._raw == working_raw

    # Filled limit order with avgFillPrice, filledQuantity, and filledAt
    filled_raw = {
        "id": 5002,
        "contractId": 101,
        "orderQty": 2,
        "filledQuantity": 2,
        "action": "Sell",
        "orderType": "Limit",
        "price": 5110.50,
        "avgFillPrice": 5110.75,
        "ordStatus": "Filled",
        "timestamp": "2026-12-10T15:00:00Z",
        "updatedAt": "2026-12-10T15:02:00Z",
        "filledAt": "2026-12-10T15:02:00Z",
    }
    filled = broker._parse_broker_order(filled_raw, strategy_name="strat")
    assert filled is not None
    assert filled.order_type == Order.OrderType.LIMIT
    assert filled.limit_price == 5110.50
    assert filled.avg_fill_price == 5110.75
    assert filled.filled_quantity == Decimal("2")
    assert filled.created_at == datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)
    assert filled.updated_at == datetime(2026, 12, 10, 15, 2, 0, tzinfo=timezone.utc)
    assert filled.filled_at == datetime(2026, 12, 10, 15, 2, 0, tzinfo=timezone.utc)


def test_tradovate_pull_all_orders_does_not_drop_orders_on_first_iteration_or_reconnect():
    broker = _make_tradovate_broker()
    assert broker._first_iteration is True

    broker._pull_broker_all_orders = Mock(return_value=[
        {
            "id": 7001,
            "contractId": 101,
            "orderQty": 1,
            "action": "Buy",
            "orderType": "Limit",
            "price": 5050.0,
            "ordStatus": "Working",
            "timestamp": "2026-12-10T16:00:00Z",
        },
        {
            "id": 7002,
            "contractId": 101,
            "orderQty": 1,
            "action": "Sell",
            "orderType": "Market",
            "avgFillPrice": 5060.0,
            "filledQuantity": 1,
            "ordStatus": "Filled",
            "timestamp": "2026-12-10T16:01:00Z",
        },
    ])

    orders = broker._pull_all_orders("strat", None)

    assert len(orders) == 2
    assert [str(o.identifier) for o in orders] == ["7001", "7002"]
    assert orders[0].limit_price == 5050.0
    assert orders[1].avg_fill_price == 5060.0
    assert orders[1].filled_at == datetime(2026, 12, 10, 16, 1, 0, tzinfo=timezone.utc)
