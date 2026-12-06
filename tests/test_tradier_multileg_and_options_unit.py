"""Targeted offline unit tests for Tradier options, multi-leg validation, and position parsing."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import pandas as pd
import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.tradier import Tradier
from lumibot.entities import Asset, Order, Position


def _make_tradier(monkeypatch) -> Tradier:
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    broker = Tradier(
        account_number="VA12345678",
        access_token="synthetic-token",
        paper=True,
        connect_stream=False,
    )
    broker.tradier = MagicMock()
    broker.tradier.orders.multileg_order.return_value = {"id": 9001, "status": "ok"}
    broker.tradier.orders.order_option.return_value = {"id": 9002, "status": "ok"}
    broker.tradier.orders.order.return_value = {"id": 9003, "status": "ok"}
    return broker


def _vertical_legs(strategy: str = "opt_strat", symbol_a: str = "SPY", symbol_b: str = "SPY") -> list[Order]:
    expiry = date(2027, 6, 18)
    return [
        Order(
            strategy,
            Asset(symbol_a, asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=500, right="CALL"),
            2,
            side=Order.OrderSide.BUY_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
        ),
        Order(
            strategy,
            Asset(symbol_b, asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=510, right="CALL"),
            2,
            side=Order.OrderSide.SELL_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
        ),
    ]


@pytest.mark.parametrize("bad_type", ["stop", "stop_limit", "trailing_stop", "limit"])
def test_multileg_rejects_invalid_order_type_without_sending(monkeypatch, bad_type):
    broker = _make_tradier(monkeypatch)
    legs = _vertical_legs()

    with pytest.raises(ValueError, match="Invalid order type"):
        broker.submit_orders(legs, is_multileg=True, order_type=bad_type, duration="day", price=1.50)

    broker.tradier.orders.multileg_order.assert_not_called()


@pytest.mark.parametrize("bad_duration", ["ioc", "fok", "gtd", "invalid"])
def test_multileg_rejects_invalid_duration_without_sending(monkeypatch, bad_duration):
    broker = _make_tradier(monkeypatch)
    legs = _vertical_legs()

    with pytest.raises(ValueError, match="Invalid duration"):
        broker.submit_orders(legs, is_multileg=True, order_type="debit", duration=bad_duration, price=1.50)

    broker.tradier.orders.multileg_order.assert_not_called()


@pytest.mark.parametrize("order_type", ["debit", "credit"])
def test_multileg_debit_and_credit_require_explicit_price(monkeypatch, order_type):
    broker = _make_tradier(monkeypatch)
    legs = _vertical_legs()

    with pytest.raises(ValueError, match="Price is required"):
        broker.submit_orders(legs, is_multileg=True, order_type=order_type, duration="day", price=None)

    broker.tradier.orders.multileg_order.assert_not_called()


def test_multileg_even_allows_none_price_and_sanitizes_tag(monkeypatch):
    broker = _make_tradier(monkeypatch)
    legs = _vertical_legs(strategy="my_spread_strat!@#")
    legs[0].tag = "tag_with_underscores!2026"

    result = broker.submit_orders(legs, is_multileg=True, order_type="even", duration="day", price=None)

    assert len(result) == 1
    parent = result[0]
    assert parent.identifier == 9001
    assert parent.order_class == Order.OrderClass.MULTILEG
    assert all(child.parent_identifier == 9001 for child in parent.child_orders)
    assert broker.get_tracked_order(9001) is parent
    kwargs = broker.tradier.orders.multileg_order.call_args.kwargs
    assert kwargs["order_type"] == "even"
    assert kwargs["price"] is None
    assert "_" not in kwargs["tag"] and "!" not in kwargs["tag"]


def test_multileg_rejects_mismatched_underlyings_without_sending(monkeypatch):
    broker = _make_tradier(monkeypatch)
    legs = _vertical_legs(symbol_a="SPY", symbol_b="QQQ")

    with pytest.raises(ValueError, match="same symbol"):
        broker.submit_orders(legs, is_multileg=True, order_type="debit", duration="day", price=1.20)

    broker.tradier.orders.multileg_order.assert_not_called()


def test_multileg_empty_orders_returns_without_calling_sdk(monkeypatch):
    broker = _make_tradier(monkeypatch)
    assert broker._submit_orders([], is_multileg=True) is None
    broker.tradier.orders.multileg_order.assert_not_called()


def test_single_option_overclose_blocked_by_option_intent_resolver(monkeypatch):
    broker = _make_tradier(monkeypatch)
    expiry = date(2027, 6, 18)
    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=500, right="CALL")
    # Strategy holds +2 contracts and already has an active sell_to_close for 2 contracts.
    broker._filled_positions.append(Position("opt_strat", opt, 2))
    existing_close = Order(
        "opt_strat",
        opt,
        2,
        side=Order.OrderSide.SELL_TO_CLOSE,
        order_type=Order.OrderType.LIMIT,
        limit_price=5.0,
    )
    existing_close.identifier = 555
    existing_close.status = Order.OrderStatus.OPEN
    broker._new_orders.append(existing_close)

    duplicate_close = Order(
        "opt_strat",
        opt,
        1,
        side=Order.OrderSide.SELL_TO_CLOSE,
        order_type=Order.OrderType.LIMIT,
        limit_price=5.25,
    )
    with pytest.raises(ValueError, match="exceeds remaining closable quantity"):
        broker.submit_order(duplicate_close)

    broker.tradier.orders.order_option.assert_not_called()


def test_pull_positions_preserves_short_sign_and_skips_unusable_rows(monkeypatch):
    broker = _make_tradier(monkeypatch)
    broker.tradier.account.get_positions.return_value = pd.DataFrame(
        [
            {"symbol": "SPY", "quantity": 15.0},
            {"symbol": "QQQ", "quantity": -8.0},
            {"symbol": "", "quantity": 5.0},
            {"symbol": None, "quantity": 3.0},
        ]
    )

    positions = broker._pull_positions("opt_strat")
    by_symbol = {p.asset.symbol: p.quantity for p in positions}
    assert by_symbol == {"SPY": 15.0, "QQQ": -8.0}
