"""Generic, broker-neutral live-order approval hooks for AI agents.

This module allows a live strategy to require explicit owner approval before an
AI agent submits orders to a broker, without coupling LumiBot to any specific
broker or hosting platform.

Invariants:
- Backtesting NEVER invokes order approval hooks or makes network calls.
- Live approval handlers fail closed: if approval is required and the handler
  errors or rejects, the order is NOT submitted to the broker.
- When an external approval service executes the order on the owner's behalf
  (``executedByPlatform: True``), LumiBot returns ``approved_and_executed`` and
  does NOT submit a duplicate order to the broker.
- Bounded polling: HTTP status polling enforces hard upper bounds on wait time
  and minimum poll interval so a waiting trade never hangs indefinitely.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import urllib.error
import urllib.request
from typing import Any, Callable

DEFAULT_APPROVAL_POLL_INTERVAL_SECONDS = 5.0
MIN_APPROVAL_POLL_INTERVAL_SECONDS = 1.0
MAX_APPROVAL_TIMEOUT_SECONDS = 300.0
DEFAULT_HTTP_REQUEST_TIMEOUT_SECONDS = 15.0

OrderApprovalHandler = Callable[[dict[str, Any]], dict[str, Any] | None]
HttpTransportFn = Callable[
    [str, str, dict[str, str], dict[str, Any] | None, float],
    dict[str, Any],
]


def _default_http_transport(
    method: str,
    url: str,
    headers: dict[str, str],
    body: dict[str, Any] | None,
    timeout: float,
) -> dict[str, Any]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url=url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            return json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        raise RuntimeError(f"Approval endpoint HTTP {exc.code}: {detail or exc.reason}") from exc


class HttpOrderApprovalHandler:
    """Generic HTTP client for submitting proposed agent orders for owner approval."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        auth_token: str | None = None,
        timeout_seconds: float = 0.0,
        poll_interval_seconds: float = DEFAULT_APPROVAL_POLL_INTERVAL_SECONDS,
        request_timeout_seconds: float = DEFAULT_HTTP_REQUEST_TIMEOUT_SECONDS,
        transport: HttpTransportFn | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        cleaned_url = str(endpoint_url or "").strip().rstrip("/")
        if not cleaned_url:
            raise ValueError("endpoint_url is required for HttpOrderApprovalHandler")
        self.endpoint_url = cleaned_url
        self.auth_token = str(auth_token).strip() if auth_token else None
        self.timeout_seconds = max(0.0, min(float(timeout_seconds), MAX_APPROVAL_TIMEOUT_SECONDS))
        self.poll_interval_seconds = max(
            MIN_APPROVAL_POLL_INTERVAL_SECONDS,
            float(poll_interval_seconds),
        )
        self.request_timeout_seconds = max(1.0, float(request_timeout_seconds))
        self._transport = transport or _default_http_transport
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn

    def _headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        return headers

    def __call__(self, proposal: dict[str, Any]) -> dict[str, Any]:
        initial = self._transport(
            "POST",
            self.endpoint_url,
            self._headers(),
            proposal,
            self.request_timeout_seconds,
        )
        if not isinstance(initial, dict):
            raise RuntimeError("Approval endpoint returned a non-object response.")

        decision = str(initial.get("decision") or "").strip().lower()
        action_id = str(initial.get("actionId") or initial.get("action_id") or "").strip()
        if decision != "pending_approval" or not action_id or self.timeout_seconds <= 0.0:
            return initial

        status_url = f"{self.endpoint_url}/{action_id}"
        deadline = self._monotonic() + self.timeout_seconds
        latest = initial
        while self._monotonic() < deadline:
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                break
            self._sleep(min(self.poll_interval_seconds, remaining))
            latest = self._transport(
                "GET",
                status_url,
                self._headers(),
                None,
                self.request_timeout_seconds,
            )
            if not isinstance(latest, dict):
                raise RuntimeError("Approval status endpoint returned a non-object response.")
            latest_decision = str(latest.get("decision") or "").strip().lower()
            if latest_decision != "pending_approval":
                return latest
        return latest


def _env_float(name: str, default: float) -> float:
    raw = str(os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
        return value if value >= 0 else default
    except ValueError:
        return default


def resolve_order_approval_handler(
    *,
    strategy: Any,
    explicit_handler: OrderApprovalHandler | None,
) -> OrderApprovalHandler | None:
    """Resolve the active live-order approval handler, or None if trading is automatic.

    Always returns None during backtesting.
    """
    if bool(getattr(strategy, "is_backtesting", False)):
        return None
    if callable(explicit_handler):
        return explicit_handler

    mode = str(os.environ.get("LUMIBOT_TRADE_APPROVAL_MODE") or "").strip().lower()
    if mode != "require_approval":
        return None

    endpoint_url = str(os.environ.get("LUMIBOT_TRADE_APPROVAL_URL") or "").strip()
    if not endpoint_url:
        raise RuntimeError(
            "LUMIBOT_TRADE_APPROVAL_MODE=require_approval requires LUMIBOT_TRADE_APPROVAL_URL "
            "or an explicit AgentManager.order_approval_handler."
        )

    auth_token = (
        str(os.environ.get("LUMIBOT_TRADE_APPROVAL_TOKEN") or "").strip()
        or str(os.environ.get("LUMIBOT_RUNTIME_TOKEN") or "").strip()
        or None
    )
    timeout_seconds = _env_float("LUMIBOT_TRADE_APPROVAL_TIMEOUT_SECONDS", 0.0)
    poll_interval_seconds = _env_float(
        "LUMIBOT_TRADE_APPROVAL_POLL_INTERVAL_SECONDS",
        DEFAULT_APPROVAL_POLL_INTERVAL_SECONDS,
    )
    return HttpOrderApprovalHandler(
        endpoint_url=endpoint_url,
        auth_token=auth_token,
        timeout_seconds=timeout_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )


def _normalize_asset_type(asset: Any) -> str:
    raw = str(getattr(asset, "asset_type", "stock") or "stock").strip().lower()
    if raw == "us_equity":
        return "stock"
    return raw


def order_to_approval_trade_payload(order: Any) -> dict[str, Any]:
    """Serialize one LumiBot Order into a generic proposed-trade dictionary."""
    asset = getattr(order, "asset", None)
    payload: dict[str, Any] = {
        "symbol": str(getattr(asset, "symbol", "") or "").upper(),
        "side": str(getattr(order, "side", "buy") or "buy").lower(),
        "quantity": float(getattr(order, "quantity", 0) or 0),
        "assetType": _normalize_asset_type(asset),
        "orderType": str(getattr(order, "order_type", None) or getattr(order, "type", "market") or "market").lower(),
        "timeInForce": str(getattr(order, "time_in_force", "day") or "day").lower(),
    }

    limit_price = getattr(order, "limit_price", None)
    stop_price = getattr(order, "stop_price", None)
    stop_limit_price = getattr(order, "stop_limit_price", None)
    trail_price = getattr(order, "trail_price", None)
    trail_percent = getattr(order, "trail_percent", None)
    if limit_price is not None:
        payload["limitPrice"] = float(limit_price)
    if stop_price is not None:
        payload["stopPrice"] = float(stop_price)
    if stop_limit_price is not None:
        payload["stopLimitPrice"] = float(stop_limit_price)
    if trail_price is not None:
        payload["trailPrice"] = float(trail_price)
    if trail_percent is not None:
        payload["trailPercent"] = float(trail_percent)

    if payload["assetType"] == "option" and asset is not None:
        expiration = getattr(asset, "expiration", None)
        if expiration is not None:
            payload["expiration"] = expiration.isoformat() if hasattr(expiration, "isoformat") else str(expiration)
        strike = getattr(asset, "strike", None)
        if strike is not None:
            payload["strike"] = float(strike)
        right = getattr(asset, "right", None)
        if right is not None:
            payload["right"] = str(right).lower()

    quote = getattr(order, "quote", None)
    if quote is not None and getattr(quote, "symbol", None):
        payload["quoteSymbol"] = str(quote.symbol).upper()

    return payload


def multileg_to_approval_trade_payload(
    orders: list[Any],
    *,
    order_type: str,
    price: float | None = None,
    time_in_force: str = "day",
) -> dict[str, Any]:
    """Serialize a multi-leg order package into a generic proposed-trade dictionary."""
    payload: dict[str, Any] = {
        "orderClass": "multileg",
        "orderType": str(order_type or "market").lower(),
        "timeInForce": str(time_in_force or "day").lower(),
        "legs": [order_to_approval_trade_payload(leg) for leg in orders],
    }
    if price is not None:
        payload["limitPrice"] = float(price)
    return payload


def _log_approval_message(strategy: Any, message: str) -> None:
    log_message = getattr(strategy, "log_message", None)
    if callable(log_message):
        try:
            log_message(message, color="yellow")
            return
        except Exception:
            pass
    logger = getattr(strategy, "logger", None)
    if logger is not None and hasattr(logger, "info"):
        logger.info(message)


def _stable_idempotency_key(strategy: Any, trade_payload: dict[str, Any], reason: str) -> str:
    dt_fn = getattr(strategy, "get_datetime", None)
    timestamp = ""
    if callable(dt_fn):
        try:
            dt = dt_fn()
            timestamp = dt.isoformat() if hasattr(dt, "isoformat") else str(dt)
        except Exception:
            timestamp = ""
    digest = hashlib.sha256(
        json.dumps({"ts": timestamp, "trade": trade_payload, "reason": reason}, sort_keys=True).encode("utf-8")
    ).hexdigest()[:32]
    return f"lumibot-approval-{digest}"


def evaluate_order_approval(
    *,
    strategy: Any,
    manager: Any,
    trade_payload: dict[str, Any],
    reason: str,
    tool_name: str,
) -> dict[str, Any] | None:
    """Run the optional live order approval hook before submitting to a broker.

    Returns:
        ``None`` when the order is authorized for immediate local broker submission.
        Otherwise returns a complete tool result dict so the caller MUST NOT submit
        the order directly to the broker.
    """
    try:
        handler = resolve_order_approval_handler(
            strategy=strategy,
            explicit_handler=getattr(manager, "order_approval_handler", None),
        )
    except Exception as exc:
        return {
            "ok": False,
            "tool_error": True,
            "tool_name": tool_name,
            "error": {"type": exc.__class__.__name__, "message": str(exc)},
            "execution_outcome": {
                "certainty": "not_submitted",
                "retryability": "non_retryable",
                "decision_completed": False,
            },
        }

    if handler is None:
        return None

    proposal = {
        "trade": trade_payload,
        "reason": reason,
        "idempotencyKey": _stable_idempotency_key(strategy, trade_payload, reason),
    }
    try:
        response = handler(proposal)
    except Exception as exc:
        _log_approval_message(
            strategy,
            f"[order-approval] Failed to submit proposed order for approval; order NOT sent: {exc}",
        )
        return {
            "ok": False,
            "tool_error": True,
            "tool_name": tool_name,
            "error": {"type": exc.__class__.__name__, "message": str(exc)},
            "execution_outcome": {
                "certainty": "not_submitted",
                "retryability": "non_retryable",
                "decision_completed": False,
            },
        }

    if not isinstance(response, dict):
        return {
            "ok": False,
            "tool_error": True,
            "tool_name": tool_name,
            "error": {
                "type": "RuntimeError",
                "message": "Order approval handler returned an invalid response.",
            },
            "execution_outcome": {
                "certainty": "not_submitted",
                "retryability": "non_retryable",
                "decision_completed": False,
            },
        }

    decision = str(response.get("decision") or "").strip().lower()
    executed_by_platform = bool(
        response.get("executedByPlatform") or response.get("executed_by_platform")
    )
    action_id = response.get("actionId") or response.get("action_id")
    approval_url = response.get("approvalUrl") or response.get("approval_url")

    # Approved for immediate local broker submission (auto mode, active window, or non-executing approver).
    if decision in {"auto_approved", "window_approved"} and not executed_by_platform:
        return None
    if decision == "approved" and not executed_by_platform:
        return None

    # Approved and ALREADY executed by the approval platform -> do NOT place a duplicate order!
    if decision == "approved" and executed_by_platform:
        _log_approval_message(
            strategy,
            f"[order-approval] Order approved and executed via approval flow "
            f"(action_id={action_id}, url={approval_url}).",
        )
        return {
            "ok": True,
            "status": "approved_and_executed",
            "executed_by_platform": True,
            "action_id": action_id,
            "approval_url": approval_url,
            "execution_result": response.get("executionResult") or response.get("execution_result"),
            "execution_outcome": {
                "certainty": "confirmed_submitted",
                "retryability": "non_retryable",
                "decision_completed": True,
            },
        }

    # Still awaiting owner review -> log URL and return pending_approval cleanly without duplicating.
    if decision == "pending_approval":
        _log_approval_message(
            strategy,
            f"[order-approval] Order staged for owner approval (action_id={action_id}). "
            f"Review and approve at: {approval_url}",
        )
        return {
            "ok": True,
            "status": "pending_approval",
            "pending_approval": True,
            "executed_by_platform": False,
            "action_id": action_id,
            "approval_url": approval_url,
            "expires_at": response.get("expiresAt") or response.get("expires_at"),
            "message": (
                "Order staged for owner approval. Do not resubmit this order; "
                "it will execute automatically once the owner approves it."
            ),
            "execution_outcome": {
                "certainty": "pending_approval",
                "retryability": "non_retryable",
                "decision_completed": True,
            },
        }

    # Rejected, expired, or failed -> do NOT submit to broker.
    normalized_status = decision if decision in {"rejected", "denied", "expired", "failed"} else "rejected"
    _log_approval_message(
        strategy,
        f"[order-approval] Proposed order was not approved (status={normalized_status}, action_id={action_id}).",
    )
    return {
        "ok": False,
        "status": normalized_status,
        "executed_by_platform": False,
        "action_id": action_id,
        "approval_url": approval_url,
        "message": f"Proposed order was {normalized_status} and was not submitted to the broker.",
        "execution_outcome": {
            "certainty": "not_submitted",
            "retryability": "non_retryable",
            "decision_completed": True,
        },
    }
