"""Regression tests ensuring Broker.export_order_state() prunes terminal non-active orders.

Prevents unbounded growth of ``_lumibot_order_state`` when live strategies cancel or
reject many orders over a trading session, while strictly preserving active orders,
in-flight cancels, partial fills, and any parent order whose child orders are still active.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
from pathlib import Path

import pytest

from lumibot.entities import Asset, Order

_SPEC = importlib.util.spec_from_file_location(
    "checkpoint_pruning_transport", Path(__file__).parent / "fixtures/schwab_lifecycle_transport.py"
)
_TRANSPORT = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_TRANSPORT)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def reject(*args, **kwargs):
        raise AssertionError("Order-state checkpoint tests cannot send HTTP")

    monkeypatch.setattr("httpx.Client.send", reject)
    monkeypatch.setattr("requests.sessions.Session.send", reject)


def _option_asset(symbol: str = "SPY", strike: float = 500.0, right: str = "CALL") -> Asset:
    return Asset(
        symbol=symbol,
        asset_type=Asset.AssetType.OPTION,
        expiration=dt.date(2027, 1, 15),
        strike=strike,
        right=right,
    )


def test_export_order_state_prunes_canceled_and_error_orders_and_stays_compact():
    transport = _TRANSPORT.SchwabLifecycleTransport()
    broker, _ = _TRANSPORT.data_only_schwab_broker(transport, name="scanner-strat")
    opt = _option_asset()

    # 500 terminal canceled option orders (matching a high-churn live session)
    for idx in range(500):
        canceled = Order(
            "scanner-strat",
            opt,
            1,
            Order.OrderSide.BUY_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
            limit_price=1.25,
            identifier=f"cxl-{idx}",
        )
        canceled.status = Order.OrderStatus.CANCELED
        canceled.set_canceled()
        broker._canceled_orders.append(canceled)

    # 50 terminal error/rejected/expired/replaced option orders
    terminal_statuses = (
        Order.OrderStatus.ERROR,
        "rejected",
        Order.OrderStatus.EXPIRED,
        Order.OrderStatus.REPLACED,
        "cancelled",
    )
    for idx in range(50):
        errored = Order(
            "scanner-strat",
            opt,
            1,
            Order.OrderSide.BUY_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
            limit_price=1.25,
            identifier=f"err-{idx}",
        )
        status = terminal_statuses[idx % len(terminal_statuses)]
        if status == Order.OrderStatus.ERROR:
            errored.set_error("insufficient buying power")
        else:
            errored.status = status
        broker._error_orders.append(errored)

    # Active working order
    active_new = Order(
        "scanner-strat",
        opt,
        2,
        Order.OrderSide.BUY_TO_OPEN,
        order_type=Order.OrderType.LIMIT,
        limit_price=1.30,
        identifier="active-new-1",
    )
    active_new.status = Order.OrderStatus.NEW
    broker._new_orders.append(active_new)

    # Active partially-filled order (must keep its fill ledger across restarts)
    active_partial = Order(
        "scanner-strat",
        opt,
        10,
        Order.OrderSide.BUY_TO_OPEN,
        order_type=Order.OrderType.LIMIT,
        limit_price=1.50,
        identifier="active-partial-1",
    )
    active_partial.status = Order.OrderStatus.PARTIALLY_FILLED
    active_partial.add_transaction(1.48, 4)
    broker._partially_filled_orders.append(active_partial)

    # Active cancel-in-flight order (must remain tracked until broker confirms terminal)
    active_cancelling = Order(
        "scanner-strat",
        opt,
        1,
        Order.OrderSide.BUY_TO_OPEN,
        order_type=Order.OrderType.LIMIT,
        limit_price=1.20,
        identifier="active-cancelling-1",
    )
    active_cancelling.status = Order.OrderStatus.CANCELLING
    broker._new_orders.append(active_cancelling)

    # Filled parent bracket order with active OCO stop/target child orders
    bracket_target = Order(
        "scanner-strat",
        Asset("AAPL"),
        5,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.LIMIT,
        limit_price=215.0,
        identifier="bracket-target-1",
        status=Order.OrderStatus.NEW,
    )
    bracket_stop = Order(
        "scanner-strat",
        Asset("AAPL"),
        5,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.STOP,
        stop_price=192.0,
        identifier="bracket-stop-1",
        status=Order.OrderStatus.NEW,
    )
    bracket_target.dependent_order = bracket_stop
    bracket_stop.dependent_order = bracket_target
    bracket_entry = Order(
        "scanner-strat",
        Asset("AAPL"),
        5,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=200.0,
        order_class=Order.OrderClass.BRACKET,
        identifier="bracket-entry-1",
        child_orders=[bracket_target, bracket_stop],
    )
    bracket_entry.status = Order.OrderStatus.FILLED
    bracket_entry.set_filled()
    broker._filled_orders.append(bracket_entry)

    state = broker.export_order_state("scanner-strat")
    encoded = json.dumps(state)

    exported_ids = {row["identifier"] for row in state["orders"]}
    assert exported_ids == {
        "active-new-1",
        "active-partial-1",
        "active-cancelling-1",
        "bracket-entry-1",
    }
    assert all(not oid.startswith(("cxl-", "err-")) for oid in exported_ids)
    # 6 active order objects (3 simple + 1 bracket entry with 2 OCO legs) vs 550 pruned terminal orders
    assert len(encoded) < 10_000, f"Expected compact checkpoint (< 10 KB), got {len(encoded)} bytes"

    # Verify full restore round-trip preserves active orders, fill ledger, and OCO links
    recovered, _ = _TRANSPORT.data_only_schwab_broker(transport, name="scanner-strat")
    recovered.restore_order_state(json.loads(encoded), "scanner-strat")
    assert recovered.get_tracked_order("active-new-1") is not None
    assert recovered.get_tracked_order("active-cancelling-1") is not None
    restored_partial = recovered.get_tracked_order("active-partial-1")
    assert restored_partial is not None
    assert sum(t.quantity for t in restored_partial.transactions) == 4
    restored_target = recovered.get_tracked_order("bracket-target-1")
    restored_stop = recovered.get_tracked_order("bracket-stop-1")
    assert restored_target is not None and restored_stop is not None
    assert restored_target.dependent_order is restored_stop
    assert restored_stop.dependent_order is restored_target
    assert recovered.get_tracked_order("cxl-0") is None
    assert recovered.get_tracked_order("err-0") is None


def test_export_order_state_single_active_with_550_terminal_orders_stays_under_5kb():
    transport = _TRANSPORT.SchwabLifecycleTransport()
    broker, _ = _TRANSPORT.data_only_schwab_broker(transport, name="compact-strat")
    opt = _option_asset()

    for idx in range(500):
        canceled = Order(
            "compact-strat",
            opt,
            1,
            Order.OrderSide.BUY_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
            limit_price=1.25,
            identifier=f"cxl-{idx}",
        )
        canceled.status = Order.OrderStatus.CANCELED
        canceled.set_canceled()
        broker._canceled_orders.append(canceled)

    for idx in range(50):
        errored = Order(
            "compact-strat",
            opt,
            1,
            Order.OrderSide.BUY_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
            limit_price=1.25,
            identifier=f"err-{idx}",
        )
        errored.set_error("rejected by broker")
        broker._error_orders.append(errored)

    active = Order(
        "compact-strat",
        opt,
        1,
        Order.OrderSide.BUY_TO_OPEN,
        order_type=Order.OrderType.LIMIT,
        limit_price=1.30,
        identifier="live-order-1",
    )
    active.status = Order.OrderStatus.NEW
    broker._new_orders.append(active)

    state = broker.export_order_state("compact-strat")
    encoded = json.dumps(state)
    assert [row["identifier"] for row in state["orders"]] == ["live-order-1"]
    assert len(encoded) < 5_000, f"Expected single-active checkpoint < 5 KB, got {len(encoded)} bytes"


def test_export_order_state_prunes_completed_bracket_and_keeps_canceled_parent_with_active_child():
    transport = _TRANSPORT.SchwabLifecycleTransport()
    broker, _ = _TRANSPORT.data_only_schwab_broker(transport, name="bracket-strat")

    # Completely finished bracket (entry filled, target filled, stop canceled) -> must be pruned
    done_entry = Order(
        "bracket-strat",
        Asset("SPY"),
        1,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=500.0,
        identifier="done-entry",
    )
    done_entry.status = Order.OrderStatus.FILLED
    done_entry.set_filled()
    done_target = Order(
        "bracket-strat",
        Asset("SPY"),
        1,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.LIMIT,
        limit_price=510.0,
        identifier="done-target",
        status=Order.OrderStatus.FILLED,
    )
    done_target.set_filled()
    done_stop = Order(
        "bracket-strat",
        Asset("SPY"),
        1,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.STOP,
        stop_price=495.0,
        identifier="done-stop",
        status=Order.OrderStatus.CANCELED,
    )
    done_stop.set_canceled()
    done_target.dependent_order = done_stop
    done_stop.dependent_order = done_target
    done_entry.child_orders = [done_target, done_stop]
    broker._filled_orders.append(done_entry)

    # Canceled parent (e.g. partial fill + canceled remainder) whose exit child is still active -> must stay
    canceled_parent = Order(
        "bracket-strat",
        Asset("XYZ"),
        2,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=50.0,
        identifier="cxl-parent-live-child",
    )
    canceled_parent.status = Order.OrderStatus.CANCELED
    canceled_parent.set_canceled()
    live_child = Order(
        "bracket-strat",
        Asset("XYZ"),
        1,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.STOP,
        stop_price=48.0,
        identifier="live-exit-child",
        status=Order.OrderStatus.NEW,
    )
    canceled_parent.child_orders = [live_child]
    broker._canceled_orders.append(canceled_parent)

    # OCO wrapper with UNKNOWN parent status but active children -> must stay
    unknown_oco = Order(
        "bracket-strat",
        Asset("AAPL"),
        1,
        Order.OrderSide.SELL,
        order_class=Order.OrderClass.OCO,
        identifier="unknown-oco-parent",
        child_orders=[
            Order("bracket-strat", Asset("AAPL"), 1, Order.OrderSide.SELL, limit_price=220.0, identifier="oco-tp", status="new"),
            Order("bracket-strat", Asset("AAPL"), 1, Order.OrderSide.SELL, stop_price=190.0, identifier="oco-sl", status="new"),
        ],
    )
    unknown_oco.status = Order.OrderStatus.UNKNOWN
    broker._unprocessed_orders.append(unknown_oco)

    state = broker.export_order_state("bracket-strat")
    exported_ids = {row["identifier"] for row in state["orders"]}
    assert exported_ids == {"cxl-parent-live-child", "unknown-oco-parent"}
    assert "done-entry" not in exported_ids


def test_export_order_state_prunes_direct_rejected_status_without_children():
    transport = _TRANSPORT.SchwabLifecycleTransport()
    broker, _ = _TRANSPORT.data_only_schwab_broker(transport, name="status-strat")

    direct_rejected = Order(
        "status-strat",
        Asset("AAPL"),
        1,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=150.0,
        identifier="raw-rejected-1",
    )
    # Guard even if _status was set directly without going through STATUS_ALIAS_MAP
    direct_rejected._status = "rejected"
    broker._error_orders.append(direct_rejected)

    state = broker.export_order_state("status-strat")
    assert state["orders"] == []
