"""Tests for generic live Strategy order-approval hook (Python + AI agent strategies)."""

from __future__ import annotations

import datetime
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lumibot.components.agents.builtins import _bind_submit_order
from lumibot.entities import Asset, Order
from lumibot.strategies.strategy import Strategy


class _StubBroker:
    IS_BACKTESTING_BROKER = False
    name = "stub_live"

    def __init__(self, *, is_backtesting: bool = False):
        self.IS_BACKTESTING_BROKER = is_backtesting
        self.submitted_orders = []
        self.quote_assets = set()
        self.data_source = SimpleNamespace(
            get_datetime=lambda adjust_for_delay=False: datetime.datetime(2026, 11, 30, 14, 30, tzinfo=datetime.timezone.utc)
        )

    def submit_order(self, order):
        order.status = Order.OrderStatus.SUBMITTED
        order.identifier = order.identifier or "broker-order-1"
        self.submitted_orders.append(order)
        return order

    def submit_orders(self, orders, **kwargs):
        for idx, o in enumerate(orders, start=1):
            o.status = Order.OrderStatus.SUBMITTED
            o.identifier = o.identifier or f"broker-order-{idx}"
        self.submitted_orders.append((orders, kwargs))
        return orders

    def get_last_price(self, asset, quote=None, exchange=None):
        return 100.0


def _make_strategy(
    *,
    is_backtesting: bool = False,
    order_approval_handler=None,
):
    """Build a lightweight Strategy instance without live broker I/O."""
    strategy = Strategy.__new__(Strategy)
    strategy._name = "TestApprovalStrategy"
    strategy.broker = _StubBroker(is_backtesting=is_backtesting)
    strategy.is_backtesting = is_backtesting
    strategy._quote_asset = Asset("USD", Asset.AssetType.FOREX)
    strategy._asset_mapping = {}
    strategy.parameters = {}
    strategy.logger = MagicMock()
    strategy.logged_messages = []
    strategy.log_message = lambda msg, color=None, broadcast=False: strategy.logged_messages.append(
        str(msg)
    )
    strategy._validate_order = lambda order: True
    strategy._refresh_account_before_order_action = lambda: None
    strategy._journal_order_action = lambda *args, **kwargs: None
    strategy._perform_journaled_order_action = lambda ref, fn: fn()
    strategy.order_approval_handler = order_approval_handler
    strategy.get_last_price = lambda asset, quote=None, exchange=None: 150.0
    strategy.get_positions = lambda: []
    strategy.get_orders = lambda: []
    return strategy


def test_python_strategy_submit_order_routes_through_approval_handler_live_executed_by_platform():
    """Plain Python self.submit_order in live mode routes through order_approval_handler."""
    from lumibot.strategies.order_approval import OrderApprovalDecision

    captured = []

    def handler(order, *, reason=None, is_multileg=False, strategy=None, kwargs=None):
        captured.append({"order": order, "reason": reason, "is_multileg": is_multileg})
        return OrderApprovalDecision(
            decision="approved",
            executed_by_approver=True,
            action_id="action-123",
            approval_url="https://botspot.trade/authorize-action/action-123",
            broker_order_id="schwab-ord-999",
            broker_status="submitted",
        )

    strategy = _make_strategy(is_backtesting=False, order_approval_handler=handler)
    order = strategy.create_order(Asset("AAPL", Asset.AssetType.STOCK), 10, "buy", limit_price=220.0)

    result = strategy.submit_order(order, reason="Breakout above 20-day high")

    assert len(captured) == 1
    assert captured[0]["reason"] == "Breakout above 20-day high"
    assert strategy.broker.submitted_orders == []  # Zero duplicate broker orders!
    assert result.status == Order.OrderStatus.SUBMITTED
    assert result.identifier == "schwab-ord-999"
    assert getattr(result, "approval_action_id", None) == "action-123"


def test_python_strategy_submit_order_rejected_cancels_cleanly_without_broker_call():
    """Rejected orders cancel cleanly without crashing or hitting the broker."""
    from lumibot.strategies.order_approval import OrderApprovalDecision

    def handler(order, **kwargs):
        return OrderApprovalDecision(
            decision="rejected",
            executed_by_approver=False,
            action_id="action-reject-1",
            approval_url="https://botspot.trade/authorize-action/action-reject-1",
            message="Owner declined order",
        )

    strategy = _make_strategy(is_backtesting=False, order_approval_handler=handler)
    order = strategy.create_order(Asset("MSFT", Asset.AssetType.STOCK), 5, "buy")

    result = strategy.submit_order(order)

    assert strategy.broker.submitted_orders == []
    assert result.status == Order.OrderStatus.CANCELED
    assert result.submission_outcome["broker_state_certainty"] == "confirmed_not_submitted"


def test_python_strategy_submit_order_pending_returns_awaiting_approval_and_logs_url():
    """Timed-out or non-blocking pending approvals return AWAITING_APPROVAL and log URL."""
    from lumibot.strategies.order_approval import OrderApprovalDecision

    def handler(order, **kwargs):
        return OrderApprovalDecision(
            decision="pending",
            executed_by_approver=False,
            action_id="action-pending-1",
            approval_url="https://botspot.trade/authorize-action/action-pending-1",
        )

    strategy = _make_strategy(is_backtesting=False, order_approval_handler=handler)
    order = strategy.create_order(Asset("NVDA", Asset.AssetType.STOCK), 4, "buy")

    result = strategy.submit_order(order)

    assert strategy.broker.submitted_orders == []
    assert result.status == Order.OrderStatus.AWAITING_APPROVAL
    assert getattr(result, "approval_url", None) == "https://botspot.trade/authorize-action/action-pending-1"
    assert any("https://botspot.trade/authorize-action/action-pending-1" in m for m in strategy.logged_messages)


def test_backtesting_never_triggers_order_approval_handler(monkeypatch):
    """Backtesting must NEVER invoke order_approval_handler or env-configured approval."""
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://example.invalid/internal/deployments/1/proposed-trades")

    called = False

    def handler(*args, **kwargs):
        nonlocal called
        called = True
        raise AssertionError("Handler must never run in backtesting")

    strategy = _make_strategy(is_backtesting=True, order_approval_handler=handler)
    order = strategy.create_order(Asset("SPY", Asset.AssetType.STOCK), 10, "buy")

    result = strategy.submit_order(order)

    assert called is False
    assert len(strategy.broker.submitted_orders) == 1
    assert result.status == Order.OrderStatus.SUBMITTED


def test_ai_agent_submit_order_routes_through_approval_handler_with_reason():
    """AI agent orders_submit_order routes through order_approval_handler and preserves reason."""
    from lumibot.strategies.order_approval import OrderApprovalDecision

    captured = []

    def handler(order, *, reason=None, is_multileg=False, strategy=None, kwargs=None):
        captured.append({"symbol": order.asset.symbol, "reason": reason})
        return OrderApprovalDecision(
            decision="approved",
            executed_by_approver=True,
            action_id="ai-action-1",
            approval_url="https://botspot.trade/authorize-action/ai-action-1",
            broker_order_id="broker-ai-77",
            broker_status="submitted",
        )

    strategy = _make_strategy(is_backtesting=False, order_approval_handler=handler)
    # Minimal readiness state for _bind_submit_order
    strategy._agent_readiness_state = SimpleNamespace(
        has_price_for=lambda symbol: True,
        require_order_readiness=lambda *args, **kwargs: None,
    )
    bound = _bind_submit_order(strategy, manager=SimpleNamespace())
    long_reason = (
        "AAPL momentum breakout confirmed on elevated volume above 20-day moving average; "
        "sizing 10 shares represents 2.5% of account equity with strict risk discipline and "
        "invalidation below 215.00 support based on current quote and portfolio check."
    )

    # Patch readiness check helper to isolate tool -> strategy.submit_order -> approval handler path
    import lumibot.components.agents.builtins as builtins_mod

    orig_check = getattr(builtins_mod, "_require_order_readiness", None)
    try:
        if orig_check is not None:
            builtins_mod._require_order_readiness = lambda *a, **kw: None
        response = bound.function(
            symbol="AAPL",
            quantity=10,
            side="buy",
            order_type="limit",
            limit_price=225.0,
            reason=long_reason,
        )
    finally:
        if orig_check is not None:
            builtins_mod._require_order_readiness = orig_check

    assert len(captured) == 1
    assert captured[0]["symbol"] == "AAPL"
    assert captured[0]["reason"] == long_reason
    assert strategy.broker.submitted_orders == []
    assert response["ok"] is True
    assert response["order"]["identifier"] == "broker-ai-77"


def test_multileg_option_order_serialization_and_approval():
    """Multi-leg option orders route cleanly with full option leg metadata."""
    from lumibot.strategies.order_approval import OrderApprovalDecision, serialize_order_for_approval

    leg1 = Order(
        "TestApprovalStrategy",
        Asset("SPY", Asset.AssetType.OPTION, expiration=datetime.date(2026, 12, 18), strike=600.0, right="CALL"),
        1,
        "buy_to_open",
    )
    leg2 = Order(
        "TestApprovalStrategy",
        Asset("SPY", Asset.AssetType.OPTION, expiration=datetime.date(2026, 12, 18), strike=610.0, right="CALL"),
        1,
        "sell_to_open",
    )
    payload = serialize_order_for_approval([leg1, leg2], is_multileg=True, reason="Bull call spread")
    assert payload["trade"]["orderClass"] == "multileg"
    assert len(payload["trade"]["legs"]) == 2
    assert payload["trade"]["legs"][0]["expiration"] == "2026-12-18"
    assert payload["trade"]["legs"][0]["strike"] == 600.0
    assert payload["trade"]["legs"][0]["right"] == "call"
    assert payload["reason"] == "Bull call spread"

    captured = []

    def handler(orders, *, reason=None, is_multileg=False, strategy=None, kwargs=None):
        captured.append((len(orders), is_multileg, reason))
        return OrderApprovalDecision(
            decision="approved",
            executed_by_approver=True,
            action_id="mleg-1",
            broker_order_id="mleg-broker-1",
            broker_status="submitted",
        )

    strategy = _make_strategy(is_backtesting=False, order_approval_handler=handler)
    returned = strategy.submit_order([leg1, leg2], is_multileg=True, reason="Bull call spread")
    assert captured == [(2, True, "Bull call spread")]
    assert strategy.broker.submitted_orders == []
    assert isinstance(returned, list) and len(returned) == 2
    assert all(o.status == Order.OrderStatus.SUBMITTED for o in returned)


def test_env_driven_http_handler_stages_polls_and_handles_auto_approved(monkeypatch):
    """LUMIBOT_TRADE_APPROVAL_MODE=require_approval activates HttpOrderApprovalHandler."""
    from lumibot.strategies import order_approval

    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://api.example.test/internal/deployments/dep-1/proposed-trades")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_TOKEN", "test-runtime-token")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS", "5")

    calls = []

    def fake_request(method, url, *, headers=None, body=None, timeout=15):
        calls.append({"method": method, "url": url, "headers": headers, "body": body})
        if method == "POST":
            return 201, {
                "actionId": "act-poll-1",
                "status": "pending_authorization",
                "decision": "pending",
                "executedByPlatform": False,
                "approvalUrl": "https://botspot.trade/authorize-action/act-poll-1",
            }
        # First poll pending, second poll approved
        poll_count = sum(1 for c in calls if c["method"] == "GET")
        if poll_count == 1:
            return 200, {
                "actionId": "act-poll-1",
                "status": "pending_authorization",
                "decision": "pending",
                "executedByPlatform": False,
                "approvalUrl": "https://botspot.trade/authorize-action/act-poll-1",
            }
        return 200, {
            "actionId": "act-poll-1",
            "status": "completed",
            "decision": "approved",
            "executedByPlatform": True,
            "orderId": "ord-live-888",
            "brokerStatus": "filled",
            "approvalUrl": "https://botspot.trade/authorize-action/act-poll-1",
        }

    monkeypatch.setattr(order_approval, "_http_json_request", fake_request)
    monkeypatch.setattr(order_approval, "_sleep", lambda _s: None)

    strategy = _make_strategy(is_backtesting=False)
    order = strategy.create_order(Asset("AAPL", Asset.AssetType.STOCK), 3, "buy", limit_price=210.0)
    result = strategy.submit_order(order, reason="Buy dip")

    assert len(calls) == 3
    assert calls[0]["method"] == "POST"
    assert calls[0]["headers"]["Authorization"] == "Bearer test-runtime-token"
    assert calls[1]["method"] == "GET"
    assert calls[1]["url"].endswith("/act-poll-1")
    assert strategy.broker.submitted_orders == []
    assert result.identifier == "ord-live-888"
    assert result.status == Order.OrderStatus.FILLED
    assert any("https://botspot.trade/authorize-action/act-poll-1" in m for m in strategy.logged_messages)


def test_default_auto_mode_submits_directly_to_broker(monkeypatch):
    """Default mode (auto / unset) preserves existing live trading with zero interception."""
    monkeypatch.delenv("LUMIBOT_TRADE_APPROVAL_MODE", raising=False)
    monkeypatch.delenv("LUMIBOT_TRADE_APPROVAL_URL", raising=False)

    strategy = _make_strategy(is_backtesting=False)
    order = strategy.create_order(Asset("QQQ", Asset.AssetType.STOCK), 2, "buy")
    result = strategy.submit_order(order)

    assert len(strategy.broker.submitted_orders) == 1
    assert result.status == Order.OrderStatus.SUBMITTED


def test_http_handler_auto_approved_executes_locally_on_broker(monkeypatch):
    """When server returns decision=execute_locally (bot switched to auto), LumiBot submits locally."""
    from lumibot.strategies import order_approval

    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://api.example.test/internal/deployments/dep-2/proposed-trades")

    monkeypatch.setattr(
        order_approval,
        "_http_json_request",
        lambda method, url, **kw: (200, {"status": "auto_approved", "decision": "execute_locally"}),
    )

    strategy = _make_strategy(is_backtesting=False)
    order = strategy.create_order(Asset("IWM", Asset.AssetType.STOCK), 4, "buy")
    result = strategy.submit_order(order)

    assert len(strategy.broker.submitted_orders) == 1
    assert result.status == Order.OrderStatus.SUBMITTED


def test_deprecated_submit_orders_also_routes_through_approval_handler():
    """Legacy Strategy.submit_orders delegates through submit_order and hits the approval hook."""
    from lumibot.strategies.order_approval import OrderApprovalDecision

    called = []

    def handler(orders, **kwargs):
        called.append(len(orders))
        return OrderApprovalDecision(
            decision="pending",
            executed_by_approver=False,
            action_id="batch-1",
            approval_url="https://botspot.trade/authorize-action/batch-1",
        )

    strategy = _make_strategy(is_backtesting=False, order_approval_handler=handler)
    o1 = strategy.create_order(Asset("AAPL", Asset.AssetType.STOCK), 1, "buy")
    o2 = strategy.create_order(Asset("MSFT", Asset.AssetType.STOCK), 1, "buy")
    returned = strategy.submit_orders([o1, o2], is_multileg=False)

    assert called == [2]
    assert strategy.broker.submitted_orders == []
    assert all(o.status == Order.OrderStatus.AWAITING_APPROVAL for o in returned)


def test_http_handler_fails_closed_on_server_error(monkeypatch):
    """An HTTP 500 staging failure blocks broker execution instead of trading unapproved."""
    from lumibot.strategies import order_approval

    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://api.example.test/internal/deployments/dep-3/proposed-trades")

    monkeypatch.setattr(
        order_approval,
        "_http_json_request",
        lambda method, url, **kw: (500, {"message": "Approval service unavailable"}),
    )

    strategy = _make_strategy(is_backtesting=False)
    order = strategy.create_order(Asset("TSLA", Asset.AssetType.STOCK), 1, "buy")
    result = strategy.submit_order(order)

    assert strategy.broker.submitted_orders == []
    assert result.status == Order.OrderStatus.ERROR
    assert result.submission_outcome["broker_state_certainty"] == "confirmed_not_submitted"

