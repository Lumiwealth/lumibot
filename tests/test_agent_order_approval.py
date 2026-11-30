"""Tests for optional live-only AI agent order approval hooks on AgentManager."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from lumibot.components.agents import BuiltinTools
from lumibot.components.agents.manager import AgentManager
from lumibot.components.agents.order_approval import (
    HttpOrderApprovalHandler,
    resolve_order_approval_handler,
)
from lumibot.components.agents.tool_context import agent_tool_context
from lumibot.entities import Asset, Order

REASON = (
    "Momentum breakout confirmed above 20-day resistance with institutional volume, "
    "position sized to 2% portfolio risk, stop invalidation set below prior swing low, "
    "and checked against current executable market quotes and available buying power."
)


class _DummyStrategy:
    def __init__(self, *, is_backtesting: bool = False) -> None:
        self.is_backtesting = is_backtesting
        self.parameters: dict[str, Any] = {}
        self.submitted_single: list[tuple[Any, dict[str, Any]]] = []
        self.submitted_batches: list[tuple[Any, dict[str, Any]]] = []
        self.logged: list[str] = []
        self.broker = SimpleNamespace(name="synthetic_broker")

    def get_datetime(self) -> datetime:
        return datetime(2026, 11, 30, 15, 0, tzinfo=timezone.utc)

    def log_message(self, message: str, color: str | None = None) -> None:
        self.logged.append(message)

    def create_order(self, asset: Asset, quantity: float, side: str, **kwargs: Any) -> Order:
        order = Order(strategy=self, asset=asset, quantity=quantity, side=side, **kwargs)
        order.identifier = f"ord-{asset.symbol}-{side}-{int(quantity)}"
        return order

    def submit_order(self, order: Any, **kwargs: Any) -> Any:
        self.submitted_single.append((order, kwargs))
        if isinstance(order, list):
            for item in order:
                item.status = "submitted"
            return order
        order.status = "submitted"
        return order

    def submit_orders(self, orders: list[Order], **kwargs: Any) -> list[Order]:
        self.submitted_batches.append((orders, kwargs))
        for item in orders:
            item.status = "submitted"
        return orders

    def get_positions(self) -> list[Any]:
        return []

    def get_orders(self) -> list[Any]:
        return []


def _run_with_readiness(strategy: _DummyStrategy, symbol: str, fn):
    ctx = {
        "order_readiness": {
            "account_snapshot_complete": True,
            "price_checked_symbols": {symbol.upper()},
            "option_chain_checked_symbols": {symbol.upper()},
            "option_greeks_checked": set(),
            "option_market_evaluated": set(),
        }
    }
    with agent_tool_context(ctx):
        return fn()


def test_backtest_mode_never_blocks_even_with_approval_handler_and_env(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://example.test/proposed-trades")

    strategy = _DummyStrategy(is_backtesting=True)
    manager = AgentManager(strategy)
    handler_calls: list[dict[str, Any]] = []
    manager.set_order_approval_handler(lambda proposal: handler_calls.append(proposal) or {"decision": "rejected"})

    submit_tool = BuiltinTools.orders.submit().binder(strategy, manager).function
    result = _run_with_readiness(
        strategy,
        "AAPL",
        lambda: submit_tool(symbol="AAPL", quantity=10, side="buy", order_type="market", reason=REASON),
    )

    assert result["ok"] is True
    assert len(handler_calls) == 0
    assert len(strategy.submitted_single) == 1


def test_live_mode_pending_approval_logs_url_and_does_not_submit_duplicate_order():
    strategy = _DummyStrategy(is_backtesting=False)
    manager = AgentManager(strategy)
    proposals: list[dict[str, Any]] = []

    def handler(proposal: dict[str, Any]) -> dict[str, Any]:
        proposals.append(proposal)
        return {
            "decision": "pending_approval",
            "status": "pending_authorization",
            "executedByPlatform": False,
            "actionId": "act-123",
            "approvalUrl": "https://botspot.trade/authorize-action/act-123",
        }

    manager.set_order_approval_handler(handler)
    submit_tool = BuiltinTools.orders.submit().binder(strategy, manager).function
    result = _run_with_readiness(
        strategy,
        "NVDA",
        lambda: submit_tool(
            symbol="NVDA",
            quantity=5,
            side="buy",
            order_type="limit",
            limit_price=125.5,
            reason=REASON,
        ),
    )

    assert len(proposals) == 1
    assert proposals[0]["trade"]["symbol"] == "NVDA"
    assert proposals[0]["trade"]["limitPrice"] == 125.5
    assert proposals[0]["reason"] == REASON
    assert len(strategy.submitted_single) == 0
    assert result["ok"] is True
    assert result["status"] == "pending_approval"
    assert result["pending_approval"] is True
    assert result["action_id"] == "act-123"
    assert result["approval_url"] == "https://botspot.trade/authorize-action/act-123"
    assert any("https://botspot.trade/authorize-action/act-123" in line for line in strategy.logged)


def test_live_mode_approved_and_executed_by_platform_does_not_double_submit():
    strategy = _DummyStrategy(is_backtesting=False)
    manager = AgentManager(strategy)
    manager.set_order_approval_handler(
        lambda proposal: {
            "decision": "approved",
            "status": "completed",
            "executedByPlatform": True,
            "actionId": "act-456",
            "approvalUrl": "https://botspot.trade/authorize-action/act-456",
            "executionResult": {"status": "accepted"},
        }
    )

    submit_tool = BuiltinTools.orders.submit().binder(strategy, manager).function
    result = _run_with_readiness(
        strategy,
        "SPY",
        lambda: submit_tool(symbol="SPY", quantity=3, side="buy", order_type="market", reason=REASON),
    )

    assert len(strategy.submitted_single) == 0
    assert result["ok"] is True
    assert result["status"] == "approved_and_executed"
    assert result["executed_by_platform"] is True
    assert result["action_id"] == "act-456"


def test_live_mode_window_approved_executes_locally_once():
    strategy = _DummyStrategy(is_backtesting=False)
    manager = AgentManager(strategy)
    manager.set_order_approval_handler(
        lambda proposal: {
            "decision": "window_approved",
            "status": "completed",
            "executedByPlatform": False,
            "actionId": "act-789",
        }
    )

    submit_tool = BuiltinTools.orders.submit().binder(strategy, manager).function
    result = _run_with_readiness(
        strategy,
        "QQQ",
        lambda: submit_tool(symbol="QQQ", quantity=4, side="sell", order_type="market", reason=REASON),
    )

    assert len(strategy.submitted_single) == 1
    assert result["ok"] is True


def test_live_mode_rejected_does_not_submit_order():
    strategy = _DummyStrategy(is_backtesting=False)
    manager = AgentManager(strategy)
    manager.set_order_approval_handler(
        lambda proposal: {
            "decision": "rejected",
            "status": "denied",
            "executedByPlatform": False,
            "actionId": "act-999",
            "approvalUrl": "https://botspot.trade/authorize-action/act-999",
        }
    )

    submit_tool = BuiltinTools.orders.submit().binder(strategy, manager).function
    result = _run_with_readiness(
        strategy,
        "TSLA",
        lambda: submit_tool(symbol="TSLA", quantity=2, side="buy", order_type="market", reason=REASON),
    )

    assert len(strategy.submitted_single) == 0
    assert result["ok"] is False
    assert result["status"] == "rejected"
    assert result["action_id"] == "act-999"


def test_live_mode_handler_exception_fails_closed_without_submitting():
    strategy = _DummyStrategy(is_backtesting=False)
    manager = AgentManager(strategy)

    def broken_handler(proposal: dict[str, Any]) -> dict[str, Any]:
        raise RuntimeError("approval service unreachable")

    manager.set_order_approval_handler(broken_handler)
    submit_tool = BuiltinTools.orders.submit().binder(strategy, manager).function
    result = _run_with_readiness(
        strategy,
        "MSFT",
        lambda: submit_tool(symbol="MSFT", quantity=1, side="buy", order_type="market", reason=REASON),
    )

    assert len(strategy.submitted_single) == 0
    assert result["ok"] is False
    assert result["tool_error"] is True
    assert "approval service unreachable" in result["error"]["message"]


def test_http_approval_handler_polls_bounded_and_returns_approved_or_pending(monkeypatch):
    requests_made: list[tuple[str, str]] = []
    poll_responses = [
        {"decision": "pending_approval", "status": "pending_authorization", "executedByPlatform": False, "actionId": "act-poll-1", "approvalUrl": "https://example.test/authorize-action/act-poll-1"},
        {"decision": "approved", "status": "completed", "executedByPlatform": True, "actionId": "act-poll-1", "approvalUrl": "https://example.test/authorize-action/act-poll-1"},
    ]

    def fake_transport(method: str, url: str, headers: dict[str, str], body: dict[str, Any] | None, timeout: float) -> dict[str, Any]:
        requests_made.append((method, url))
        if method == "POST":
            return {
                "decision": "pending_approval",
                "status": "pending_authorization",
                "executedByPlatform": False,
                "actionId": "act-poll-1",
                "approvalUrl": "https://example.test/authorize-action/act-poll-1",
            }
        return poll_responses.pop(0)

    clock = [0.0]

    def fake_monotonic() -> float:
        return clock[0]

    def fake_sleep(seconds: float) -> None:
        clock[0] += seconds

    handler = HttpOrderApprovalHandler(
        endpoint_url="https://example.test/internal/deployments/dep-1/proposed-trades",
        auth_token="test-token",
        timeout_seconds=10.0,
        poll_interval_seconds=2.0,
        transport=fake_transport,
        sleep_fn=fake_sleep,
        monotonic_fn=fake_monotonic,
    )

    outcome = handler({"trade": {"symbol": "AAPL", "side": "buy", "quantity": 1}, "reason": REASON})
    assert outcome["decision"] == "approved"
    assert outcome["executedByPlatform"] is True
    assert requests_made[0][0] == "POST"
    assert requests_made[1] == ("GET", "https://example.test/internal/deployments/dep-1/proposed-trades/act-poll-1")
    assert len(requests_made) == 3

    # Verify env resolution builds HttpOrderApprovalHandler when LUMIBOT_TRADE_APPROVAL_MODE=require_approval
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://example.test/internal/deployments/dep-1/proposed-trades")
    resolved = resolve_order_approval_handler(strategy=_DummyStrategy(is_backtesting=False), explicit_handler=None)
    assert isinstance(resolved, HttpOrderApprovalHandler)

    # Auto mode returns None
    monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "auto")
    assert resolve_order_approval_handler(strategy=_DummyStrategy(is_backtesting=False), explicit_handler=None) is None


def test_live_mode_batch_orders_stages_each_order_without_duplicate_submit():
    strategy = _DummyStrategy(is_backtesting=False)
    manager = AgentManager(strategy)
    seen: list[str] = []

    def handler(proposal: dict[str, Any]) -> dict[str, Any]:
        sym = proposal["trade"]["symbol"]
        seen.append(sym)
        return {
            "decision": "pending_approval",
            "status": "pending_authorization",
            "executedByPlatform": False,
            "actionId": f"act-{sym}",
            "approvalUrl": f"https://botspot.trade/authorize-action/act-{sym}",
        }

    manager.set_order_approval_handler(handler)
    batch_tool = BuiltinTools.orders.submit_orders().binder(strategy, manager).function
    orders_payload = json.dumps([
        {"symbol": "AAPL", "quantity": 2, "side": "buy"},
        {"symbol": "MSFT", "quantity": 3, "side": "buy"},
    ])
    ctx = {
        "order_readiness": {
            "account_snapshot_complete": True,
            "price_checked_symbols": {"AAPL", "MSFT"},
            "option_chain_checked_symbols": set(),
            "option_greeks_checked": set(),
            "option_market_evaluated": set(),
        }
    }
    with agent_tool_context(ctx):
        result = batch_tool(orders_json=orders_payload, reason=REASON)

    assert seen == ["AAPL", "MSFT"]
    assert len(strategy.submitted_batches) == 0
    assert result["ok"] is True
    assert result["status"] == "pending_approval"
    assert len(result["approvals"]) == 2
