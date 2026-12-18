"""Cancelable tastytrade account-streamer WebSocket client for private order events."""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any, Callable


class TastytradeAccountEvents:
    """Account-scoped private WebSocket listener with heartbeats and bounded reconnect.

    Never mutates broker cash, positions, or strategy state directly: it only validates
    account scope and forwards raw order/complex-order payloads to ``on_observation``.
    """

    def __init__(
        self,
        streamer_url: str,
        account_number: str,
        token_supplier: Callable[[], str],
        *,
        heartbeat_seconds: float = 30.0,
        connect_fn: Callable[..., Any] | None = None,
    ):
        self._url = str(streamer_url)
        self._account = str(account_number)
        self._token_supplier = token_supplier
        self._heartbeat_seconds = max(2.0, min(55.0, float(heartbeat_seconds)))
        self._connect_fn = connect_fn
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._ws: Any = None
        self._request_id = 0

    def _next_request_id(self) -> int:
        self._request_id += 1
        return self._request_id

    def run(
        self,
        on_observation: Callable[[dict[str, Any]], None],
        on_state: Callable[[str], None],
    ) -> None:
        connect_fn = self._connect_fn
        ws_kwargs: dict[str, Any] = {"open_timeout": 10, "close_timeout": 2}
        if connect_fn is None:
            from websockets.sync.client import connect as ws_connect

            connect_fn = ws_connect
            # Prevent DEBUG-level websockets frame dumps from logging bearer tokens / account IDs.
            ws_log = logging.getLogger("lumibot.brokers.tastytrade_events.ws")
            ws_log.setLevel(logging.WARNING)
            ws_kwargs["logger"] = ws_log

        delay = 1.0
        while not self._stop.is_set():
            on_state("connecting")
            ws = None
            try:
                token = self._token_supplier()
                auth_header = token if token.startswith("Bearer ") else f"Bearer {token}"
                with self._lock:
                    if self._stop.is_set():
                        break
                    ws = connect_fn(self._url, **ws_kwargs)
                    self._ws = ws

                ws.send(
                    json.dumps({
                        "action": "connect",
                        "value": [self._account],
                        "auth-token": auth_header,
                        "request-id": self._next_request_id(),
                    })
                )
                last_heartbeat = time.monotonic()

                while not self._stop.is_set():
                    now = time.monotonic()
                    if now - last_heartbeat >= self._heartbeat_seconds:
                        fresh = self._token_supplier()
                        hb_auth = fresh if fresh.startswith("Bearer ") else f"Bearer {fresh}"
                        ws.send(
                            json.dumps({
                                "action": "heartbeat",
                                "auth-token": hb_auth,
                                "request-id": self._next_request_id(),
                            })
                        )
                        last_heartbeat = now

                    try:
                        raw = ws.recv(timeout=1.0)
                    except TimeoutError:
                        continue
                    if not raw:
                        break
                    try:
                        message = json.loads(raw)
                    except (TypeError, ValueError):
                        continue
                    if not isinstance(message, dict):
                        continue

                    action = message.get("action")
                    status = message.get("status")
                    if action == "connect":
                        if status == "ok":
                            on_state("acknowledged")
                            delay = 1.0
                        else:
                            on_state("authentication_failed")
                            return
                        continue

                    msg_type = message.get("type")
                    data = message.get("data")
                    if msg_type in ("Order", "ComplexOrder") and isinstance(data, dict):
                        acct = data.get("account-number")
                        if acct in (None, self._account):
                            on_observation({"type": msg_type, "data": data})
            except Exception:
                if self._stop.is_set():
                    break
            finally:
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:
                        pass
                with self._lock:
                    self._ws = None

            if not self._stop.is_set():
                on_state("recovering")
                self._stop.wait(delay)
                delay = min(delay * 2.0, 30.0)

        on_state("stopped")

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            ws = self._ws
            self._ws = None
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass
