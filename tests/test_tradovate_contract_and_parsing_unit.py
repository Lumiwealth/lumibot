"""Targeted offline unit tests for Tradovate contract normalization, order parsing, and balances."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.tradovate import Tradovate, TradovateAPIError
from lumibot.entities import Asset, Order


def _make_tradovate(monkeypatch) -> Tradovate:
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    broker = Tradovate(
        config={
            "USERNAME": "demo",
            "DEDICATED_PASSWORD": "pass",
            "CID": "12",
            "SECRET": "sec",
            "IS_PAPER": True,
            "CONNECT_ON_INIT": False,
        },
        connect_stream=False,
    )
    broker.trading_token = "tok"
    broker.account_spec = "DEMO"
    broker.account_id = 42
    broker._tradovate_connected = True
    broker._contract_cache = {
        101: {"id": 101, "name": "MESZ6", "contractMaturityId": 1},
        102: {"id": 102, "name": "MNQZ6", "contractMaturityId": 2},
    }
    return broker


@pytest.mark.parametrize(
    "raw_symbol,expected",
    [
        ("MESZ25", "MESZ5"),
        ("ESH2026", "ESH6"),
        ("MNQ.U26", "MNQU6"),
        ("nqh6", "NQH6"),
        ("CLM27", "CLM7"),
        ("MESZ6", "MESZ6"),
    ],
)
def test_format_tradovate_contract_normalizes_single_digit_year(raw_symbol, expected):
    assert Tradovate._format_tradovate_contract(raw_symbol) == expected


def test_parse_broker_order_preserves_limit_stop_stoplimit_prices_and_timestamp(monkeypatch):
    broker = _make_tradovate(monkeypatch)

    limit_order = broker._parse_broker_order(
        {
            "id": 1001,
            "contractId": 101,
            "orderQty": 2,
            "action": "Buy",
            "orderType": "Limit",
            "price": 5125.25,
            "ordStatus": "Working",
            "timestamp": "2026-06-01T14:30:00Z",
        },
        "strat",
    )
    assert limit_order.order_type == Order.OrderType.LIMIT
    assert limit_order.limit_price == 5125.25
    assert limit_order.broker_create_date == datetime(2026, 6, 1, 14, 30, tzinfo=timezone.utc)

    stop_order = broker._parse_broker_order(
        {
            "id": 1002,
            "contractId": 101,
            "orderQty": 1,
            "action": "Sell",
            "orderType": "Stop",
            "stopPrice": 4990.50,
            "ordStatus": "Working",
        },
        "strat",
    )
    assert stop_order.order_type == Order.OrderType.STOP
    assert stop_order.stop_price == 4990.50

    stop_limit = broker._parse_broker_order(
        {
            "id": 1003,
            "contractId": 101,
            "orderQty": 3,
            "action": "Sell",
            "orderType": "StopLimit",
            "stopPrice": 4990.50,
            "price": 4989.00,
            "ordStatus": "Working",
        },
        "strat",
    )
    assert stop_limit.order_type == Order.OrderType.STOP_LIMIT
    assert stop_limit.stop_price == 4990.50
    assert stop_limit.stop_limit_price == 4989.00


def test_submit_stoplimit_sends_both_stop_price_and_price(monkeypatch):
    broker = _make_tradovate(monkeypatch)
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = {"orderId": 777}
    broker._request = MagicMock(return_value=resp)

    order = Order(
        "strat",
        Asset("MESZ6", asset_type=Asset.AssetType.FUTURE),
        2,
        side="sell",
        order_type=Order.OrderType.STOP_LIMIT,
        stop_price=4990.50,
        stop_limit_price=4989.25,
    )
    submitted = broker.submit_order(order)

    assert submitted.identifier == "777"
    sent = broker._request.call_args.kwargs["json"]
    assert sent["orderType"] == "StopLimit"
    assert sent["stopPrice"] == 4990.50
    assert sent["price"] == 4989.25


def test_pull_positions_preserves_long_and_short_signs_and_skips_missing_contract_id(monkeypatch):
    broker = _make_tradovate(monkeypatch)
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = [
        {"contractId": 101, "netPos": 3, "netPrice": 5100.0},
        {"contractId": 102, "netPos": -2, "netPrice": 18250.5},
        {"netPos": 1, "netPrice": 100.0},  # Missing contractId must be skipped safely
    ]
    broker._request = MagicMock(return_value=resp)

    positions = broker._pull_positions("strat")
    by_sym = {p.asset.symbol: (p.quantity, p.avg_fill_price) for p in positions}
    assert by_sym == {"MESZ6": (3, 5100.0), "MNQZ6": (-2, 18250.5)}


def test_get_balances_missing_required_fields_raises(monkeypatch):
    broker = _make_tradovate(monkeypatch)
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = {"totalCashValue": 10000.0}  # missing netLiq
    broker._request = MagicMock(return_value=resp)

    with pytest.raises(TradovateAPIError):
        broker._get_balances_at_broker(Asset("USD", asset_type=Asset.AssetType.FOREX), None)
