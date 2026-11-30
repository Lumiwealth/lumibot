"""Generic live order-approval hook for LumiBot strategies (Python and AI agents).

When enabled in live trading (never backtesting), every order submitted through
``Strategy.submit_order`` / ``Strategy.submit_orders`` can be staged for explicit
human review before reaching the broker.

Default mode is ``auto`` (zero behavior change). Enable via:
- ``Strategy(..., order_approval_handler=callable)`` or ``strategy.order_approval_handler``
- Or environment variables:
  - ``LUMIBOT_TRADE_APPROVAL_MODE=require_approval``
  - ``LUMIBOT_TRADE_APPROVAL_URL=https://<approval-endpoint>``
  - ``LUMIBOT_TRADE_APPROVAL_TOKEN=<optional-bearer-token>``
  - ``LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS=600`` (0 = stage and return immediately)
"""

from __future__ import annotations

import datetime
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Iterable
from uuid import uuid4

from lumibot.entities import Order

DEFAULT_POLL_TIMEOUT_SECONDS = 600.0
_POLL_BACKOFF_SCHEDULE_SECONDS = (2.0, 3.0, 5.0, 10.0)


@dataclass
class OrderApprovalDecision:
    """Outcome returned by an order approval handler."""

    decision: str  # 'approved' | 'rejected' | 'pending' | 'expired' | 'auto_approved' | 'error'
    executed_by_approver: bool = False
    action_id: str | None = None
    approval_url: str | None = None
    broker_order_id: str | None = None
    broker_status: str | None = None
    message: str | None = None


OrderApprovalHandler = Callable[..., OrderApprovalDecision | dict[str, Any] | None]


def _sleep(seconds: float) -> None:
    """Sleep helper separated for deterministic unit testing."""
    time.sleep(seconds)


def _http_json_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    body: dict[str, Any] | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict[str, Any]]:
    """Send a JSON HTTP request using Python's standard library (zero extra deps)."""
    req_headers = {"Accept": "application/json", **(headers or {})}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=data, headers=req_headers, method=method.upper())
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8", errors="replace")
            status = getattr(response, "status", response.getcode())
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace") if err.fp else ""
        status = err.code
    try:
        parsed = json.loads(raw) if raw.strip() else {}
    except json.JSONDecodeError:
        parsed = {"message": raw[:500]}
    if not isinstance(parsed, dict):
        parsed = {"data": parsed}
    return int(status), parsed


def _enum_str(value: Any) -> str | None:
    if value is None:
        return None
    val = getattr(value, "value", value)
    text = str(val).strip()
    return text or None


def _clean_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if num != num or num in (float("inf"), float("-inf")):
        return None
    return num


def _format_expiration(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.strftime("%Y-%m-%d")
    text = str(value).strip()
    return text[:10] if len(text) >= 10 else (text or None)


def _serialize_single_order(order: Order) -> dict[str, Any]:
    asset = getattr(order, "asset", None)
    quote = getattr(order, "quote", None)
    asset_type = (_enum_str(getattr(asset, "asset_type", None)) or "stock").lower()
    if asset_type == "us_equity":
        asset_type = "stock"
    side = (_enum_str(getattr(order, "side", None)) or "buy").lower()
    order_type = (_enum_str(getattr(order, "order_type", None)) or "market").lower()
    order_class = (_enum_str(getattr(order, "order_class", None)) or "simple").lower()
    time_in_force = (_enum_str(getattr(order, "time_in_force", None)) or "day").lower()

    payload: dict[str, Any] = {
        "symbol": getattr(asset, "symbol", None),
        "side": side,
        "quantity": _clean_float(getattr(order, "quantity", None)),
        "assetType": asset_type,
        "orderType": order_type,
        "orderClass": order_class,
        "timeInForce": time_in_force,
    }
    for attr, key in (
        ("limit_price", "limitPrice"),
        ("stop_price", "stopPrice"),
        ("stop_limit_price", "stopLimitPrice"),
        ("trail_price", "trailPrice"),
        ("trail_percent", "trailPercent"),
        ("secondary_limit_price", "secondaryLimitPrice"),
        ("secondary_stop_price", "secondaryStopPrice"),
        ("secondary_stop_limit_price", "secondaryStopLimitPrice"),
        ("secondary_trail_price", "secondaryTrailPrice"),
        ("secondary_trail_percent", "secondaryTrailPercent"),
    ):
        num = _clean_float(getattr(order, attr, None))
        if num is not None and num > 0:
            payload[key] = num

    if asset_type == "option":
        exp = _format_expiration(getattr(asset, "expiration", None))
        if exp:
            payload["expiration"] = exp
        strike = _clean_float(getattr(asset, "strike", None))
        if strike is not None and strike > 0:
            payload["strike"] = strike
        right = _enum_str(getattr(asset, "right", None))
        if right:
            payload["right"] = right.lower()

    quote_symbol = getattr(quote, "symbol", None)
    if quote_symbol and asset_type in {"crypto", "forex"}:
        payload["quoteSymbol"] = str(quote_symbol).upper()

    exchange = getattr(order, "exchange", None)
    if exchange:
        payload["exchange"] = str(exchange)

    identifier = getattr(order, "identifier", None)
    if identifier:
        payload["clientOrderId"] = str(identifier)

    return {k: v for k, v in payload.items() if v is not None}


def _estimate_notional_usd(strategy: Any, order_or_orders: Order | list[Order]) -> float | None:
    orders = order_or_orders if isinstance(order_or_orders, list) else [order_or_orders]
    total = 0.0
    found = False
    for order in orders:
        qty = _clean_float(getattr(order, "quantity", None))
        if qty is None or qty <= 0:
            continue
        asset = getattr(order, "asset", None)
        asset_type = (_enum_str(getattr(asset, "asset_type", None)) or "stock").lower()
        multiplier = 100.0 if asset_type == "option" else 1.0
        price = (
            _clean_float(getattr(order, "limit_price", None))
            or _clean_float(getattr(order, "stop_limit_price", None))
            or _clean_float(getattr(order, "stop_price", None))
        )
        if price is None and strategy is not None and asset is not None:
            try:
                last_price = strategy.get_last_price(asset, quote=getattr(order, "quote", None))
                price = _clean_float(last_price)
            except Exception:
                price = None
        if price is not None and price > 0:
            total += qty * price * multiplier
            found = True
    return round(total, 2) if found else None


def serialize_order_for_approval(
    order: Order | list[Order],
    *,
    is_multileg: bool = False,
    reason: str | None = None,
    strategy: Any = None,
    kwargs: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Serialize a LumiBot Order or multi-leg Order list for an approval callback."""
    extra = kwargs or {}
    if isinstance(order, list):
        legs = [_serialize_single_order(o) for o in order]
        trade: dict[str, Any] = {
            "orderClass": "multileg" if is_multileg else "simple",
            "legs": legs,
        }
        if extra.get("order_type"):
            trade["orderType"] = str(extra["order_type"]).lower()
        if extra.get("price") is not None:
            price_val = _clean_float(extra.get("price"))
            if price_val is not None and price_val > 0:
                trade["limitPrice"] = price_val
        if extra.get("duration"):
            trade["timeInForce"] = str(extra["duration"]).lower()
        if legs and legs[0].get("symbol"):
            trade["symbol"] = legs[0]["symbol"]
    else:
        trade = _serialize_single_order(order)

    result: dict[str, Any] = {
        "trade": trade,
        "idempotencyKey": f"lumibot-{uuid4().hex}",
    }
    estimated_notional = _estimate_notional_usd(strategy, order)
    if estimated_notional is not None and estimated_notional > 0:
        result["estimatedNotionalUsd"] = estimated_notional
    if reason and str(reason).strip():
        result["reason"] = str(reason).strip()
    return result


class HttpOrderApprovalHandler:
    """Stages live orders to an external HTTP approval endpoint and polls with bounded backoff."""

    def __init__(
        self,
        endpoint_url: str,
        *,
        bearer_token: str | None = None,
        api_key: str | None = None,
        poll_timeout_seconds: float = DEFAULT_POLL_TIMEOUT_SECONDS,
    ):
        self.endpoint_url = endpoint_url.rstrip("/")
        self.bearer_token = bearer_token.strip() if bearer_token else None
        self.api_key = api_key.strip() if api_key else None
        self.poll_timeout_seconds = max(0.0, float(poll_timeout_seconds))

    @classmethod
    def from_env(cls) -> "HttpOrderApprovalHandler | None":
        mode = str(os.environ.get("LUMIBOT_TRADE_APPROVAL_MODE", "auto")).strip().lower()
        if mode != "require_approval":
            return None
        endpoint_url = str(os.environ.get("LUMIBOT_TRADE_APPROVAL_URL", "")).strip()
        if not endpoint_url:
            return None
        token = (
            os.environ.get("LUMIBOT_TRADE_APPROVAL_TOKEN")
            or os.environ.get("BOTSPOT_TRADE_APPROVAL_TOKEN")
            or ""
        )
        api_key = os.environ.get("LUMIBOT_TRADE_APPROVAL_API_KEY") or ""
        raw_timeout = os.environ.get("LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS")
        timeout = DEFAULT_POLL_TIMEOUT_SECONDS
        if raw_timeout is not None and str(raw_timeout).strip():
            try:
                timeout = float(raw_timeout)
            except ValueError:
                timeout = DEFAULT_POLL_TIMEOUT_SECONDS
        return cls(
            endpoint_url,
            bearer_token=token or None,
            api_key=api_key or None,
            poll_timeout_seconds=timeout,
        )

    def _headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        elif self.api_key:
            headers["x-api-key"] = self.api_key
        return headers

    def _decision_from_body(self, body: dict[str, Any]) -> OrderApprovalDecision:
        raw_decision = str(body.get("decision") or "").strip().lower()
        status = str(body.get("status") or "").strip().lower()
        executed_by_platform = bool(body.get("executedByPlatform", body.get("executed_by_approver", False)))
        action_id = body.get("actionId") or body.get("action_id")
        approval_url = body.get("approvalUrl") or body.get("approval_url")
        order_id = body.get("orderId") or body.get("brokerOrderId") or body.get("resultResourceId")
        broker_status = body.get("brokerStatus") or body.get("broker_status")
        message = body.get("message") or body.get("errorDetails")

        if raw_decision in {"execute_locally", "auto_approved"} or status == "auto_approved":
            decision = "auto_approved"
        elif raw_decision == "approved" or status in {"completed", "executing"}:
            decision = "approved"
        elif raw_decision in {"rejected", "denied"} or status == "denied":
            decision = "rejected"
        elif raw_decision == "expired" or status == "expired":
            decision = "expired"
        elif raw_decision == "failed" or status == "failed":
            decision = "error"
        else:
            decision = "pending"

        return OrderApprovalDecision(
            decision=decision,
            executed_by_approver=executed_by_platform,
            action_id=str(action_id) if action_id else None,
            approval_url=str(approval_url) if approval_url else None,
            broker_order_id=str(order_id) if order_id else None,
            broker_status=str(broker_status) if broker_status else None,
            message=str(message) if message else None,
        )

    def __call__(
        self,
        order: Order | list[Order],
        *,
        reason: str | None = None,
        is_multileg: bool = False,
        strategy: Any = None,
        kwargs: dict[str, Any] | None = None,
    ) -> OrderApprovalDecision:
        payload = serialize_order_for_approval(
            order,
            is_multileg=is_multileg,
            reason=reason,
            strategy=strategy,
            kwargs=kwargs,
        )
        status_code, body = _http_json_request(
            "POST",
            self.endpoint_url,
            headers=self._headers(),
            body=payload,
        )
        if status_code >= 400:
            return OrderApprovalDecision(
                decision="error",
                executed_by_approver=False,
                message=str(body.get("message") or f"Trade approval staging failed (HTTP {status_code})"),
            )

        decision = self._decision_from_body(body)
        if decision.approval_url and strategy is not None and hasattr(strategy, "log_message"):
            strategy.log_message(
                f"[TRADE APPROVAL] Order staged for owner approval: {decision.approval_url}",
                color="yellow",
            )

        if decision.decision != "pending" or not decision.action_id or self.poll_timeout_seconds <= 0:
            return decision

        deadline = time.monotonic() + self.poll_timeout_seconds
        poll_url = f"{self.endpoint_url}/{decision.action_id}"
        attempt = 0
        while time.monotonic() < deadline:
            backoff = _POLL_BACKOFF_SCHEDULE_SECONDS[
                min(attempt, len(_POLL_BACKOFF_SCHEDULE_SECONDS) - 1)
            ]
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            _sleep(min(backoff, remaining))
            attempt += 1
            poll_status, poll_body = _http_json_request("GET", poll_url, headers=self._headers())
            if poll_status >= 400:
                continue
            polled = self._decision_from_body(poll_body)
            if polled.approval_url is None:
                polled.approval_url = decision.approval_url
            if polled.action_id is None:
                polled.action_id = decision.action_id
            if polled.decision != "pending":
                return polled

        return decision


def resolve_order_approval_handler(strategy: Any) -> OrderApprovalHandler | None:
    """Resolve the active order approval handler for a LIVE strategy (never in backtesting)."""
    if getattr(strategy, "is_backtesting", False):
        return None
    broker = getattr(strategy, "broker", None)
    if broker is not None and getattr(broker, "IS_BACKTESTING_BROKER", False):
        return None
    explicit = getattr(strategy, "order_approval_handler", None)
    if callable(explicit):
        return explicit
    return HttpOrderApprovalHandler.from_env()


def _coerce_decision(raw: OrderApprovalDecision | dict[str, Any] | None) -> OrderApprovalDecision:
    if isinstance(raw, OrderApprovalDecision):
        return raw
    if isinstance(raw, dict):
        return OrderApprovalDecision(
            decision=str(raw.get("decision") or "pending").lower(),
            executed_by_approver=bool(raw.get("executed_by_approver", raw.get("executedByPlatform", False))),
            action_id=raw.get("action_id") or raw.get("actionId"),
            approval_url=raw.get("approval_url") or raw.get("approvalUrl"),
            broker_order_id=raw.get("broker_order_id") or raw.get("orderId"),
            broker_status=raw.get("broker_status") or raw.get("brokerStatus"),
            message=raw.get("message"),
        )
    return OrderApprovalDecision(decision="auto_approved", executed_by_approver=False)


def _map_broker_status(broker_status: str | None) -> Order.OrderStatus:
    normalized = str(broker_status or "").strip().lower()
    if normalized in {"fill", "filled"}:
        return Order.OrderStatus.FILLED
    if normalized in {"partial_fill", "partially_filled"}:
        return Order.OrderStatus.PARTIALLY_FILLED
    if normalized in {"canceled", "cancelled"}:
        return Order.OrderStatus.CANCELED
    if normalized in {"rejected", "failed", "error"}:
        return Order.OrderStatus.ERROR
    if normalized == "expired":
        return Order.OrderStatus.EXPIRED
    return Order.OrderStatus.SUBMITTED


def _attach_metadata(orders: Iterable[Order], decision: OrderApprovalDecision) -> None:
    for item in orders:
        if decision.action_id:
            item.approval_action_id = decision.action_id
        if decision.approval_url:
            item.approval_url = decision.approval_url


def apply_order_approval_decision(
    strategy: Any,
    order: Order | list[Order],
    raw_decision: OrderApprovalDecision | dict[str, Any] | None,
) -> tuple[bool, Order | list[Order]]:
    """Apply an approval decision to ``order``.

    Returns ``(should_submit_to_broker, order)``.
    When ``should_submit_to_broker`` is False, the caller MUST NOT submit to the broker
    again (either the approver already executed the order, or it is pending/rejected).
    """
    decision = _coerce_decision(raw_decision)
    orders = order if isinstance(order, list) else [order]
    _attach_metadata(orders, decision)

    if decision.decision == "auto_approved" or (
        decision.decision == "approved" and not decision.executed_by_approver
    ):
        return True, order

    if decision.decision == "approved" and decision.executed_by_approver:
        mapped_status = _map_broker_status(decision.broker_status)
        for item in orders:
            item.status = mapped_status
            if decision.broker_order_id:
                item.identifier = decision.broker_order_id
            item.submission_outcome = {
                "broker_state_certainty": "confirmed_submitted",
                "reconciliation_required": False,
                "executed_by_approver": True,
                "approval_action_id": decision.action_id,
            }
        return False, order

    if decision.decision in {"rejected", "expired"}:
        target_status = (
            Order.OrderStatus.EXPIRED
            if decision.decision == "expired"
            else Order.OrderStatus.CANCELED
        )
        for item in orders:
            item.status = target_status
            item.error = decision.message or f"Order {decision.decision} during owner approval."
            item.submission_outcome = {
                "broker_state_certainty": "confirmed_not_submitted",
                "reconciliation_required": False,
                "approval_decision": decision.decision,
                "approval_action_id": decision.action_id,
            }
        if strategy is not None and hasattr(strategy, "log_message"):
            strategy.log_message(
                f"[TRADE APPROVAL] Order {decision.decision}: {decision.message or 'not executed.'}",
                color="yellow",
            )
        return False, order

    if decision.decision == "pending":
        for item in orders:
            item.status = Order.OrderStatus.AWAITING_APPROVAL
            item.submission_outcome = {
                "broker_state_certainty": "confirmed_not_submitted",
                "reconciliation_required": False,
                "approval_decision": "pending",
                "approval_action_id": decision.action_id,
                "approval_url": decision.approval_url,
            }
        if decision.approval_url and strategy is not None and hasattr(strategy, "log_message"):
            strategy.log_message(
                f"[TRADE APPROVAL] Awaiting owner approval at {decision.approval_url}",
                color="yellow",
            )
        return False, order

    # Error staging approval: fail closed so no unapproved broker order is ever placed!
    for item in orders:
        item.status = Order.OrderStatus.ERROR
        item.error = decision.message or "Order approval check failed."
        item.submission_outcome = {
            "broker_state_certainty": "confirmed_not_submitted",
            "reconciliation_required": False,
            "approval_decision": "error",
        }
    if strategy is not None and hasattr(strategy, "log_message"):
        strategy.log_message(
            f"[TRADE APPROVAL] Order blocked (approval error): {decision.message or 'unknown error'}",
            color="red",
        )
    return False, order
