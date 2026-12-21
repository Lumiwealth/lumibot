"""Regression tests for Alpaca client_order_id idempotency and ambiguous-error order recovery."""

import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.alpaca import Alpaca
from lumibot.entities import Asset, Order
from lumibot.trading_builtins import SafeList


def _make_broker():
    broker = Alpaca.__new__(Alpaca)
    broker.api = MagicMock()
    broker._unprocessed_orders = []
    broker._new_orders = []
    broker._filled_positions = SafeList(threading.RLock())
    broker._tracked_position_cache = {}
    return broker


def test_single_leg_submit_sends_unique_client_order_id_within_alpaca_limit():
    broker = _make_broker()
    broker.api.submit_order.return_value = SimpleNamespace(id="alpaca-order-1", status="new")
    order = Order("strat", Asset("SPY"), 5, side="buy")

    broker._submit_order(order)

    fields = broker.api.submit_order.call_args.kwargs["order_data"].to_request_fields()
    coid = fields.get("client_order_id")
    assert isinstance(coid, str) and 8 <= len(coid) <= 48
    assert getattr(order, "_generated_client_order_id", None) == coid
    assert not order.custom_params


def test_shared_custom_params_dict_is_not_mutated_and_second_order_does_not_steal_first_id():
    """Two orders sharing one custom_params dict must get distinct IDs and never cross-recover."""
    broker = _make_broker()
    shared_params = {"extended_hours": True}
    seen_coids = []
    first_response = SimpleNamespace(
        id="alpaca-first-1",
        status="new",
        symbol="SPY",
        side="buy",
        qty="5",
        order_class="simple",
    )

    def submit_side_effect(order_data):
        fields = order_data.to_request_fields()
        seen_coids.append(fields["client_order_id"])
        if len(seen_coids) == 1:
            first_response.client_order_id = fields["client_order_id"]
            return first_response
        raise RuntimeError("504 Gateway Time-out")

    broker.api.submit_order.side_effect = submit_side_effect
    broker.api.get_order_by_client_id.side_effect = (
        lambda cid: first_response if cid == first_response.client_order_id else None
    )

    o1 = Order("strat", Asset("SPY"), 5, side="buy", custom_params=shared_params)
    o2 = Order("strat", Asset("QQQ"), 3, side="buy", custom_params=shared_params)
    broker._submit_order(o1)
    assert "client_order_id" not in shared_params

    with pytest.raises(RuntimeError, match="504 Gateway Time-out"):
        broker._submit_order(o2)

    assert len(seen_coids) == 2
    assert seen_coids[0] != seen_coids[1]
    assert o2.status == Order.OrderStatus.ERROR
    assert o2.identifier != first_response.id


def test_oversized_client_order_id_is_rejected_without_truncation():
    """Caller-supplied client_order_id > 48 chars must raise ValueError in both submit paths."""
    from datetime import date

    broker = _make_broker()
    oversized = "x" * 49
    single = Order("strat", Asset("SPY"), 1, side="buy", custom_params={"client_order_id": oversized})
    with pytest.raises(ValueError, match="at most 48 characters"):
        broker._submit_order(single)
    broker.api.submit_order.assert_not_called()

    leg1 = Order(
        "strat",
        Asset("SPY", asset_type="option", expiration=date(2026, 12, 31), strike=500.0, right="PUT"),
        1,
        side="sell_to_open",
        custom_params={"client_order_id": oversized},
    )
    leg2 = Order(
        "strat",
        Asset("SPY", asset_type="option", expiration=date(2026, 12, 31), strike=495.0, right="PUT"),
        1,
        side="buy_to_open",
    )
    with pytest.raises(ValueError, match="at most 48 characters"):
        broker._submit_multileg_order([leg1, leg2], order_type="credit", duration="day", price=1.25)
    broker.api.submit_order.assert_not_called()


def test_4xx_rejection_never_recovers_earlier_order_and_mismatched_intent_is_refused():
    """Definite 4xx rejections skip recovery, and mismatched recovered orders are never attached."""
    class _Api422(RuntimeError):
        status_code = 422

    broker = _make_broker()
    earlier = SimpleNamespace(
        id="alpaca-earlier-77",
        status="new",
        client_order_id="caller-coid-1",
        symbol="SPY",
        side="buy",
        qty="5",
        order_class="simple",
    )
    broker.api.submit_order.side_effect = _Api422("client_order_id must be unique")
    broker.api.get_order_by_client_id.return_value = earlier

    order_422 = Order("strat", Asset("SPY"), 5, side="buy", custom_params={"client_order_id": "caller-coid-1"})
    with pytest.raises(_Api422):
        broker._submit_order(order_422)
    broker.api.get_order_by_client_id.assert_not_called()
    assert order_422.status == Order.OrderStatus.ERROR

    # Now simulate a 504 where lookup returns a different symbol/side order -> must refuse!
    broker2 = _make_broker()
    broker2.api.submit_order.side_effect = RuntimeError("504 Gateway Time-out")
    broker2.api.get_order_by_client_id.return_value = SimpleNamespace(
        id="alpaca-wrong-88",
        status="new",
        client_order_id="caller-coid-2",
        symbol="AAPL",
        side="sell",
        qty="5",
        order_class="simple",
    )
    order_mismatch = Order("strat", Asset("SPY"), 5, side="buy", custom_params={"client_order_id": "caller-coid-2"})
    with pytest.raises(RuntimeError, match="504 Gateway Time-out"):
        broker2._submit_order(order_mismatch)
    assert order_mismatch.status == Order.OrderStatus.ERROR
    assert order_mismatch.identifier != "alpaca-wrong-88"


def test_single_leg_submit_recovers_existing_order_on_504_or_connection_error():
    """If Alpaca accepted the order before a 504/connection drop, lookup by client_order_id re-attaches it."""
    broker = _make_broker()
    accepted = SimpleNamespace(id="alpaca-recovered-42", status="accepted")
    seen_coid = {}

    def submit_side_effect(order_data):
        fields = order_data.to_request_fields()
        seen_coid["value"] = fields["client_order_id"]
        raise RuntimeError("504 Gateway Time-out")

    def lookup_side_effect(client_order_id):
        assert client_order_id == seen_coid["value"]
        return accepted

    broker.api.submit_order.side_effect = submit_side_effect
    broker.api.get_order_by_client_id.side_effect = lookup_side_effect

    order = Order("strat", Asset("SPY"), 5, side="buy")
    result = broker._submit_order(order)

    assert result is order
    assert order.identifier == "alpaca-recovered-42"
    assert order.status == Order.OrderStatus.OPEN
    assert order in broker._unprocessed_orders
    broker.api.get_order_by_client_id.assert_called_once_with(seen_coid["value"])


def test_single_leg_submit_reraises_when_broker_did_not_accept_order():
    """Real rejections (not found by client_order_id) still mark the order errored and raise."""
    broker = _make_broker()
    broker.api.submit_order.side_effect = RuntimeError("insufficient buying power")
    broker.api.get_order_by_client_id.side_effect = RuntimeError("404 order not found")

    order = Order("strat", Asset("SPY"), 5, side="buy")
    with pytest.raises(RuntimeError, match="insufficient buying power"):
        broker._submit_order(order)

    assert order.status == Order.OrderStatus.ERROR
    assert order not in broker._unprocessed_orders


def test_multileg_submit_sends_client_order_id_and_recovers_after_504():
    broker = _make_broker()
    accepted = SimpleNamespace(id="alpaca-mleg-99", status="new")
    seen_coid = {}

    def submit_side_effect(order_data):
        fields = order_data.to_request_fields()
        seen_coid["value"] = fields["client_order_id"]
        raise RuntimeError("504 Gateway Time-out")

    broker.api.submit_order.side_effect = submit_side_effect
    broker.api.get_order_by_client_id.side_effect = lambda cid: accepted if cid == seen_coid["value"] else None

    from datetime import date

    leg1 = Order(
        "strat",
        Asset("SPY", asset_type="option", expiration=date(2026, 12, 31), strike=500.0, right="PUT"),
        1,
        side="sell_to_open",
    )
    leg2 = Order(
        "strat",
        Asset("SPY", asset_type="option", expiration=date(2026, 12, 31), strike=495.0, right="PUT"),
        1,
        side="buy_to_open",
    )

    parent = broker._submit_multileg_order([leg1, leg2], order_type="credit", duration="day", price=1.25)

    assert parent.identifier == "alpaca-mleg-99"
    assert len(seen_coid["value"]) <= 48
    assert leg1.parent_identifier == "alpaca-mleg-99"
    assert leg2.parent_identifier == "alpaca-mleg-99"
    assert parent in broker._unprocessed_orders
