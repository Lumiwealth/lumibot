"""Comprehensive offline TDD unit tests for Public.com broker and data source.

All HTTP interactions are simulated in-memory; zero live network calls are made.
"""

from __future__ import annotations

import base64
import json
import math
import os
import subprocess
import sys
import threading
from datetime import date, datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import pandas as pd
import pytest
import requests

from lumibot.brokers.broker import (
    ORDER_NATIVE,
    ORDER_UNSUPPORTED,
    Broker,
    OrderSubmissionUncertain,
)
from lumibot.brokers.public import Public, PublicOrderUncertain
from lumibot.data_sources.public_data import PublicData
from lumibot.entities import Asset, Chains, Order
from lumibot.tools.public_helpers import (
    PublicAPIError,
    PublicClient,
    asset_to_public_instrument,
    format_osi_option_symbol,
    parse_osi_option_symbol,
    public_instrument_to_asset,
    redact_secrets,
)
from tests.broker_conformance.contract import CallbackRecorder, drain_broker_stream
from tests.broker_conformance.expectations import PUBLIC, check_capabilities


def _json_response(
    status_code: int,
    payload: Any = None,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status_code
    if headers:
        resp.headers.update(headers)
    if payload is None:
        resp._content = b""
    else:
        resp._content = json.dumps(payload).encode("utf-8")
        resp.headers.setdefault("Content-Type", "application/json")
    return resp


def _fake_jwt(exp_epoch: int, tag: str = "tok") -> str:
    header = base64.urlsafe_b64encode(json.dumps({"alg": "HS256"}).encode()).rstrip(b"=").decode()
    body = base64.urlsafe_b64encode(json.dumps({"sub": tag, "exp": exp_epoch}).encode()).rstrip(b"=").decode()
    return f"{header}.{body}.signature_{tag}"


class _MockPublicServer:
    """Deterministic in-memory simulator for api.public.com."""

    def __init__(self, account_id: str = "PUB-ACCT-42"):
        self.account_id = account_id
        self.calls: list[dict[str, Any]] = []
        self.token_calls = 0
        self.token_counter = 0
        self.valid_tokens: set[str] = set()
        self.require_latest_token = False
        self.latest_token: str | None = None
        self.accounts: list[dict[str, Any]] = [
            {
                "accountId": account_id,
                "accountType": "BROKERAGE",
                "brokerageAccountType": "MARGIN",
                "tradePermissions": "BUY_AND_SELL",
                "optionsLevel": "LEVEL_4",
            }
        ]
        self.equity: Any = [
            {"type": "CASH", "value": "25000.00"},
            {"type": "STOCK", "value": "10000.00"},
        ]
        self.buying_power: dict[str, str] = {
            "cashOnlyBuyingPower": "25000.00",
            "buyingPower": "70000.00",
            "optionsBuyingPower": "25000.00",
        }
        self.positions: list[dict[str, Any]] = []
        self.orders: dict[str, dict[str, Any]] = {}
        self.aged_out_ids: set[str] = set()
        self.quotes_by_symbol: dict[str, dict[str, Any]] = {}
        self.expirations_by_symbol: dict[str, list[str]] = {}
        self.chains_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        self.bars_payload: dict[str, Any] = {}
        self.scripted_responses: dict[tuple[str, str], list[Any]] = {}
        self.token_exp_epoch: int | None = None

    def script(self, method: str, path_suffix: str, *outcomes: Any) -> None:
        self.scripted_responses.setdefault((method.upper(), path_suffix), []).extend(outcomes)

    def _pop_scripted(self, method: str, url: str) -> Any:
        for (verb, suffix), queue in list(self.scripted_responses.items()):
            if verb == method and url.endswith(suffix) and queue:
                return queue.pop(0)
        return None

    def request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> requests.Response:
        verb = method.upper()
        self.calls.append({"method": verb, "url": url, "params": params, "json": json, "headers": dict(headers or {})})

        scripted = self._pop_scripted(verb, url)
        if scripted is not None:
            if isinstance(scripted, Exception):
                raise scripted
            if callable(scripted):
                return scripted(verb, url, json, headers)
            return scripted

        if url.endswith("/userapiauthservice/personal/access-tokens"):
            self.token_calls += 1
            self.token_counter += 1
            if self.token_exp_epoch is not None:
                tok = _fake_jwt(self.token_exp_epoch, f"t{self.token_counter}")
            else:
                tok = f"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0b2t7fSJ9.sig{self.token_counter}"
            self.valid_tokens.add(tok)
            self.latest_token = tok
            return _json_response(200, {"accessToken": tok})

        auth_header = (headers or {}).get("Authorization", "")
        bearer = auth_header.removeprefix("Bearer ").strip() if auth_header.startswith("Bearer ") else ""
        if self.require_latest_token and bearer != self.latest_token:
            return _json_response(401, {"code": "TOKEN_EXPIRED"})

        if verb == "GET" and url.endswith("/userapigateway/trading/account"):
            return _json_response(200, {"accounts": list(self.accounts)})

        if verb == "GET" and url.endswith(f"/userapigateway/trading/{self.account_id}/portfolio/v2"):
            open_orders = [
                dict(row)
                for row in self.orders.values()
                if row.get("status") not in ("FILLED", "CANCELLED", "REJECTED", "EXPIRED")
            ]
            return _json_response(
                200,
                {
                    "accountId": self.account_id,
                    "accountType": "BROKERAGE",
                    "buyingPower": dict(self.buying_power),
                    "equity": self.equity,
                    "positions": list(self.positions),
                    "orders": open_orders,
                },
            )

        if verb == "POST" and url.endswith(f"/userapigateway/trading/{self.account_id}/order"):
            body = dict(json or {})
            oid = str(body["orderId"])
            stored = {**body, "orderId": oid, "status": "NEW", "filledQuantity": "0", "version": 1}
            receipt: dict[str, Any] = {"orderId": oid}
            if body.get("orderClass") in ("BRACKET", "OTO", "OCO"):
                stored["bracketId"] = oid
                receipt["bracketId"] = oid
                if "takeProfit" in body:
                    tp_id = f"tp-{oid[:8]}"
                    receipt["takeProfitOrderId"] = tp_id
                    self.orders[tp_id] = {
                        "orderId": tp_id,
                        "bracketId": oid,
                        "instrument": body["instrument"],
                        "orderSide": "SELL" if body.get("orderSide") == "BUY" else "BUY",
                        "orderType": "LIMIT",
                        "quantity": body["quantity"],
                        "limitPrice": body["takeProfit"]["limitPrice"],
                        "expiration": body["expiration"],
                        "status": "NEW",
                        "filledQuantity": "0",
                        "version": 1,
                    }
                if "stopLoss" in body:
                    sl_id = f"sl-{oid[:8]}"
                    receipt["stopLossOrderId"] = sl_id
                    sl_obj = body["stopLoss"]
                    sl_type = (
                        "TRAILING_STOP"
                        if "trailingStop" in sl_obj
                        else ("STOP_LIMIT" if "limitPrice" in sl_obj else "STOP")
                    )
                    self.orders[sl_id] = {
                        "orderId": sl_id,
                        "bracketId": oid,
                        "instrument": body["instrument"],
                        "orderSide": "SELL" if body.get("orderSide") == "BUY" else "BUY",
                        "orderType": sl_type,
                        "quantity": body["quantity"],
                        "stopPrice": sl_obj.get("stopPrice"),
                        "limitPrice": sl_obj.get("limitPrice"),
                        "trailingStop": sl_obj.get("trailingStop"),
                        "expiration": body["expiration"],
                        "status": "NEW",
                        "filledQuantity": "0",
                        "version": 1,
                    }
            self.orders[oid] = stored
            return _json_response(200, receipt)

        if verb == "POST" and url.endswith(f"/userapigateway/trading/{self.account_id}/order/multileg"):
            body = dict(json or {})
            oid = str(body["orderId"])
            stored = {**body, "orderId": oid, "status": "NEW", "filledQuantity": "0", "version": 1}
            self.orders[oid] = stored
            return _json_response(200, {"orderId": oid})

        if verb == "PUT" and url.endswith(f"/userapigateway/trading/{self.account_id}/order"):
            body = dict(json or {})
            oid = str(body["orderId"])
            if oid in self.orders:
                row = self.orders[oid]
                for key in ("limitPrice", "stopPrice", "quantity", "orderType", "expiration"):
                    if key in body:
                        row[key] = body[key]
                row["version"] = int(row.get("version", 1)) + 1
            return _json_response(200, {"orderId": oid, "requestId": body.get("requestId")})

        if verb == "POST" and url.endswith(f"/userapigateway/trading/{self.account_id}/order/search"):
            visible = [
                dict(row)
                for oid, row in self.orders.items()
                if oid not in self.aged_out_ids
            ]
            return _json_response(200, {"orders": visible})

        order_prefix = f"/userapigateway/trading/{self.account_id}/order/"
        if order_prefix in url:
            oid = url.split(order_prefix, 1)[1]
            if verb == "GET":
                if oid in self.aged_out_ids or oid not in self.orders:
                    return _json_response(404, {"code": "ORDER_NOT_FOUND"})
                return _json_response(200, dict(self.orders[oid]))
            if verb == "DELETE":
                row = self.orders.get(oid)
                if row is None:
                    return _json_response(404, {"code": "ORDER_NOT_FOUND"})
                if row.get("status") in ("FILLED", "CANCELLED", "REJECTED", "EXPIRED"):
                    return _json_response(409, {"code": "ORDER_ALREADY_TERMINAL"})
                row["status"] = "CANCELLED"
                row["version"] = int(row.get("version", 1)) + 1
                return _json_response(200, {"orderId": oid, "status": "PENDING_CANCEL"})

        if verb == "POST" and url.endswith(f"/userapigateway/marketdata/{self.account_id}/quotes"):
            instruments = (json or {}).get("instruments") or []
            out = []
            for inst in instruments:
                sym = str(inst.get("symbol") or "").upper()
                if sym in self.quotes_by_symbol:
                    out.append(dict(self.quotes_by_symbol[sym]))
            return _json_response(200, {"quotes": out})

        if verb == "POST" and url.endswith(f"/userapigateway/marketdata/{self.account_id}/option-expirations"):
            sym = str(((json or {}).get("instrument") or {}).get("symbol") or "").upper()
            return _json_response(200, {"expirations": list(self.expirations_by_symbol.get(sym, []))})

        if verb == "POST" and url.endswith(f"/userapigateway/marketdata/{self.account_id}/option-chain"):
            sym = str(((json or {}).get("instrument") or {}).get("symbol") or "").upper()
            exp = str((json or {}).get("expirationDate") or "")
            return _json_response(200, dict(self.chains_by_key.get((sym, exp), {})))

        if verb == "GET" and "/userapigateway/historicdata/" in url:
            return _json_response(200, dict(self.bars_payload))

        return _json_response(404, {"code": "UNKNOWN_ENDPOINT"})

    def close(self) -> None:
        return None


def _make_broker(
    monkeypatch,
    server: _MockPublicServer | None = None,
    *,
    api_secret: str = "super-secret-public-key-xyz",
    clock=None,
    wall_clock=None,
    sleep_fn=None,
) -> tuple[Public, _MockPublicServer, PublicClient]:
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    srv = server or _MockPublicServer()
    client = PublicClient(
        api_secret=api_secret,
        session=srv,  # type: ignore[arg-type]
        clock=clock,
        wall_clock=wall_clock,
        sleep_fn=sleep_fn or (lambda _: None),
    )
    broker = Public(
        {"API_SECRET": api_secret, "ACCOUNT_ID": srv.account_id},
        client=client,
        connect_stream=False,
        start_orders_thread=False,
    )
    return broker, srv, client


# ---------------------------------------------------------------------------
# 1. Authentication, Token Caching, Thread-Safe Refresh & Secret Redaction
# ---------------------------------------------------------------------------


def test_token_exchange_caches_and_refreshes_before_expiry_and_on_401():
    now_mono = [1000.0]
    now_wall = [1_700_000_000.0]
    srv = _MockPublicServer()
    srv.token_exp_epoch = int(now_wall[0] + 600)
    client = PublicClient(
        api_secret="my-secret-value-999",
        validity_minutes=15,
        session=srv,  # type: ignore[arg-type]
        clock=lambda: now_mono[0],
        wall_clock=lambda: now_wall[0],
        sleep_fn=lambda _: None,
    )

    # First call exchanges secret -> cached JWT.
    t1 = client.get_access_token()
    assert srv.token_calls == 1
    assert client.get_access_token() == t1
    assert srv.token_calls == 1

    # Advance inside 60s expiry margin (exp is +600s, margin is 60s -> refresh at +545s).
    now_mono[0] += 545.0
    now_wall[0] += 545.0
    srv.token_exp_epoch = int(now_wall[0] + 900)
    t2 = client.get_access_token()
    assert t2 != t1
    assert srv.token_calls == 2

    # Force 401 on GET -> single automatic token refresh + retry succeeds.
    srv.script("GET", "/userapigateway/trading/account", _json_response(401, {"code": "EXPIRED"}))
    accounts = client.get_accounts()
    assert len(accounts) == 1
    assert srv.token_calls == 3


def test_concurrent_401_refresh_is_thread_safe_single_exchange():
    srv = _MockPublicServer()
    client = PublicClient(
        api_secret="thread-secret-abc",
        session=srv,  # type: ignore[arg-type]
        sleep_fn=lambda _: None,
    )
    first = client.get_access_token()
    assert srv.token_calls == 1

    barrier = threading.Barrier(4)
    tokens: list[str] = []
    lock = threading.Lock()

    def worker():
        barrier.wait()
        tok = client.get_access_token(force_refresh=True, failed_token=first)
        with lock:
            tokens.append(tok)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert srv.token_calls == 2
    assert len(set(tokens)) == 1
    assert tokens[0] != first


def test_secrets_and_bearer_tokens_redacted_in_errors():
    secret = "TOP_SECRET_API_KEY_123456"
    jwt = _fake_jwt(2_000_000_000, "secretuser")
    srv = _MockPublicServer()
    srv.script(
        "POST",
        "/userapiauthservice/personal/access-tokens",
        _json_response(401, {"code": "INVALID_SECRET", "message": f"bad {secret}"}),
    )
    client = PublicClient(api_secret=secret, session=srv, sleep_fn=lambda _: None)  # type: ignore[arg-type]
    with pytest.raises(PublicAPIError) as exc_info:
        client.get_accounts()
    assert secret not in str(exc_info.value)
    assert exc_info.value.status == 401

    redacted = redact_secrets(
        f'Authorization: Bearer {jwt} "secret": "{secret}" token={jwt}',
        secrets=(secret,),
    )
    assert secret not in redacted
    assert jwt not in redacted
    assert "[REDACTED]" in redacted


def test_paper_mode_refused_loudly_since_public_has_no_sandbox():
    with pytest.raises(ValueError, match="sandbox"):
        Public({"API_SECRET": "abc", "PAPER": True}, connect_stream=False, start_orders_thread=False)


# ---------------------------------------------------------------------------
# 2. Strict GET-only Retry & Zero Duplicate POST/PUT/DELETE Writes
# ---------------------------------------------------------------------------


def test_get_retries_on_429_and_503_with_backoff_while_post_never_retries(monkeypatch):
    sleeps: list[float] = []
    broker, srv, _ = _make_broker(monkeypatch, sleep_fn=sleeps.append)

    # GET /portfolio/v2 recovers after 429 (Retry-After) + 503.
    srv.script(
        "GET",
        f"/userapigateway/trading/{srv.account_id}/portfolio/v2",
        _json_response(429, {"code": "RATE_LIMIT"}, headers={"Retry-After": "1.5"}),
        _json_response(503, {"code": "UNAVAILABLE"}),
    )
    cash, pos_val, total = broker._get_balances_at_broker(Asset("USD", "forex"), None)
    assert (cash, pos_val, total) == (25000.0, 10000.0, 35000.0)
    assert sleeps == [1.5, 1.0]

    # POST /order hitting 429 MUST NOT retry and MUST raise OrderSubmissionUncertain if readback 404s.
    for failure in (
        _json_response(429, {"code": "RATE_LIMIT"}),
        _json_response(503, {"code": "SERVICE_UNAVAILABLE"}),
        _json_response(408, {"code": "REQUEST_TIMEOUT"}),
        requests.Timeout("socket timed out"),
    ):
        before_posts = sum(
            1 for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")
        )
        srv.script("POST", f"/userapigateway/trading/{srv.account_id}/order", failure)
        order = Order("strat", Asset("AAPL"), 2, side="buy", order_type="limit", limit_price=190.0)
        with pytest.raises(OrderSubmissionUncertain) as exc_info:
            broker.submit_order(order)
        assert isinstance(exc_info.value, PublicOrderUncertain)
        after_posts = sum(
            1 for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")
        )
        assert after_posts == before_posts + 1


def test_uncertain_post_timeout_reconciles_via_order_id_readback(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)
    client_oid = "11111111-2222-4333-8444-555555555555"

    # Simulate venue actually accepting the order right before socket timed out.
    def accept_then_timeout(verb, url, body, headers):
        srv.orders[body["orderId"]] = {
            **body,
            "orderId": body["orderId"],
            "status": "NEW",
            "filledQuantity": "0",
            "version": 1,
        }
        raise requests.Timeout("read timed out after server accepted")

    srv.script("POST", f"/userapigateway/trading/{srv.account_id}/order", accept_then_timeout)
    order = Order(
        "strat",
        Asset("AAPL"),
        5,
        side="buy",
        order_type="limit",
        limit_price=200.0,
        custom_params={"client_order_id": client_oid},
    )
    result = broker.submit_order(order)
    assert result.identifier == client_oid
    assert broker.get_tracked_order(client_oid) is not None
    post_calls = [c for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")]
    assert len(post_calls) == 1


# ---------------------------------------------------------------------------
# 3. Symbol & Instrument Mapping + Capabilities Matrix
# ---------------------------------------------------------------------------


def test_symbol_and_osi_mapping_roundtrips():
    stock = Asset("AAPL")
    assert asset_to_public_instrument(stock) == {"symbol": "AAPL", "type": "EQUITY"}
    parsed_stock, q = public_instrument_to_asset({"symbol": "AAPL", "type": "EQUITY"})
    assert parsed_stock == stock and q is None

    opt = Asset("AAPL", asset_type="option", expiration=date(2026, 12, 18), strike=250.5, right="CALL")
    osi = format_osi_option_symbol(opt)
    assert osi == "AAPL261218C00250500"
    assert parse_osi_option_symbol(osi) == ("AAPL", date(2026, 12, 18), "CALL", 250.5)
    assert parse_osi_option_symbol("AAPL  261218P00012500") == ("AAPL", date(2026, 12, 18), "PUT", 12.5)
    parsed_opt, _ = public_instrument_to_asset({"symbol": osi, "type": "OPTION"})
    assert parsed_opt.symbol == "AAPL" and parsed_opt.strike == 250.5 and parsed_opt.right == "CALL"

    crypto = Asset("BTC", asset_type="crypto")
    assert asset_to_public_instrument(crypto, quote=Asset("USD", "forex")) == {
        "symbol": "BTC-USD",
        "type": "CRYPTO",
    }
    parsed_crypto, parsed_q = public_instrument_to_asset({"symbol": "BTC-USD", "type": "CRYPTO"})
    assert parsed_crypto == crypto and parsed_q == Asset("USD", "forex")

    with pytest.raises(ValueError, match="futures"):
        asset_to_public_instrument(Asset("ESZ6", asset_type="future"))


@pytest.mark.parametrize("mode", ["strategy", "single_trade"])
def test_order_capabilities_per_asset_matrix_exact(mode):
    caps = Public.order_capabilities(execution_mode=mode)
    assert set(caps["byAsset"]) == {"stock", "option", "crypto", "future"}
    for asset_key, expected in PUBLIC.items():
        check_capabilities(caps["byAsset"][asset_key], expected, mode)
    assert caps["byAsset"]["future"]["orderTypes"] == []
    assert caps["byAsset"]["future"]["orderClasses"] == []
    assert caps["byAsset"]["stock"]["features"]["trailing_leg"]["status"] == ORDER_NATIVE
    assert caps["byAsset"]["option"]["features"]["trailing_leg"]["status"] == ORDER_UNSUPPORTED
    assert caps["byAsset"]["crypto"]["features"]["bracket"]["status"] == ORDER_UNSUPPORTED


# ---------------------------------------------------------------------------
# 4. Order Types: Simple, Trailing, BRACKET, OTO, OCO, and 2-6 Leg Spreads
# ---------------------------------------------------------------------------


def test_trailing_stop_simple_and_bracket_trailing_and_stop_limit_legs(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)

    # 1. Standalone trailing stop (PERCENTAGE: 0.05 = 5% + limitOffset -> TRAILING_STOP_LIMIT).
    trail = Order(
        "strat",
        Asset("AAPL"),
        3,
        side="sell",
        order_type="trailing_stop",
        trail_percent=0.05,
        custom_params={"limitOffset": 0.01},
    )
    broker.submit_order(trail)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["orderType"] == "TRAILING_STOP_LIMIT"
    assert sent["trailingStop"] == {"type": "PERCENTAGE", "value": "0.05", "limitOffset": "0.01"}

    # Reject non-fractional trail_percent (>= 1).
    bad_trail = Order("strat", Asset("AAPL"), 1, side="sell", order_type="trailing_stop", trail_percent=5.0)
    with pytest.raises(ValueError, match="decimal fraction"):
        broker.submit_order(bad_trail)

    # 2. Native BRACKET with stop-limit exit leg + preserved bracketId and child IDs.
    bracket_sl = Order(
        "strat",
        Asset("SPY"),
        2,
        side="buy",
        order_type="limit",
        order_class="bracket",
        limit_price=500.0,
        secondary_limit_price=520.0,
        secondary_stop_price=490.0,
        secondary_stop_limit_price=489.0,
    )
    res = broker.submit_order(bracket_sl)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["orderClass"] == "BRACKET"
    assert sent["takeProfit"] == {"limitPrice": "520"}
    assert sent["stopLoss"] == {"stopPrice": "490", "limitPrice": "489"}
    assert res._raw["bracketId"] == res.identifier
    assert len(res.child_orders) == 2
    assert any(c.identifier.startswith("tp-") for c in res.child_orders)
    assert any(c.identifier.startswith("sl-") for c in res.child_orders)

    # 3. Native BRACKET with trailingStop leg (uses stopLoss.trailingStop instead of stopPrice).
    bracket_trail = Order(
        "strat",
        Asset("MSFT"),
        1,
        side="buy",
        order_type="market",
        order_class="bracket",
        secondary_limit_price=450.0,
        secondary_trail_percent=0.05,
    )
    broker.submit_order(bracket_trail)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["orderClass"] == "BRACKET"
    assert "stopPrice" not in sent["stopLoss"]
    assert sent["stopLoss"]["trailingStop"] == {"type": "PERCENTAGE", "value": "0.05"}

    # 4. Native OTO with trailing stop leg.
    oto = Order(
        "strat",
        Asset("NVDA"),
        1,
        side="buy",
        order_type="limit",
        order_class="oto",
        limit_price=120.0,
        secondary_trail_price=4.5,
    )
    broker.submit_order(oto)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["orderClass"] == "OTO"
    assert "takeProfit" not in sent
    assert sent["stopLoss"] == {"trailingStop": {"type": "AMOUNT", "value": "4.5"}}

    # 5. Native OCO (requires LIMIT primary).
    oco = Order(
        "strat",
        Asset("AAPL"),
        2,
        side="sell",
        order_type="limit",
        order_class="oco",
        limit_price=240.0,
        stop_price=210.0,
        stop_limit_price=209.5,
        position_filled=True,
    )
    broker.submit_order(oco)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["orderClass"] == "OCO"
    assert sent["orderType"] == "LIMIT"
    assert sent["limitPrice"] == "240"
    assert sent["stopLoss"] == {"stopPrice": "210", "limitPrice": "209.5"}

    # 6. Option trailing stop & crypto bracket refused without wire call!
    before_posts = sum(1 for c in srv.calls if c["method"] == "POST" and "/order" in c["url"])
    opt_trail = Order(
        "strat",
        Asset("AAPL", asset_type="option", expiration=date(2027, 1, 15), strike=200, right="CALL"),
        1,
        side="sell_to_close",
        order_type="trailing_stop",
        trail_price=1.0,
    )
    refused_opt = broker.submit_order(opt_trail)
    assert str(refused_opt.status).lower() == "error"

    crypto_bracket = Order(
        "strat",
        Asset("BTC", asset_type="crypto"),
        1,
        side="buy",
        order_type="limit",
        order_class="bracket",
        limit_price=60000.0,
        secondary_limit_price=65000.0,
        secondary_stop_price=55000.0,
        quote=Asset("USD", "forex"),
    )
    refused_crypto = broker.submit_order(crypto_bracket)
    assert str(refused_crypto.status).lower() == "error"
    after_posts = sum(1 for c in srv.calls if c["method"] == "POST" and "/order" in c["url"])
    assert after_posts == before_posts


def test_multileg_option_spreads_debit_credit_butterfly_6leg_and_covered(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)
    exp = date(2027, 1, 15)

    # 1. Credit vertical (negative limitPrice!).
    credit_legs = [
        Order(
            "strat", Asset("SPY", asset_type="option", expiration=exp, strike=500, right="CALL"),
            2, side="sell_to_open",
        ),
        Order(
            "strat", Asset("SPY", asset_type="option", expiration=exp, strike=505, right="CALL"),
            2, side="buy_to_open",
        ),
    ]
    [parent_credit] = broker.submit_orders(credit_legs, is_multileg=True, order_type="credit", price=1.45)
    sent = [c["json"] for c in srv.calls if c["url"].endswith("/order/multileg")][-1]
    assert sent["orderType"] == "LIMIT" and sent["type"] == "LIMIT"
    assert sent["quantity"] == "2"
    assert sent["limitPrice"] == "-1.45"
    assert [leg["ratioQuantity"] for leg in sent["legs"]] == [1, 1]
    assert [leg["openCloseIndicator"] for leg in sent["legs"]] == ["OPEN", "OPEN"]
    assert parent_credit.identifier == sent["orderId"]

    # 2. Butterfly (ratios 1, 2, 1) with debit positive limitPrice.
    bfly_legs = [
        Order(
            "strat", Asset("SPY", asset_type="option", expiration=exp, strike=495, right="CALL"),
            1, side="buy_to_open",
        ),
        Order(
            "strat", Asset("SPY", asset_type="option", expiration=exp, strike=500, right="CALL"),
            2, side="sell_to_open",
        ),
        Order(
            "strat", Asset("SPY", asset_type="option", expiration=exp, strike=505, right="CALL"),
            1, side="buy_to_open",
        ),
    ]
    broker.submit_orders(bfly_legs, is_multileg=True, order_type="debit", price=0.85)
    sent = [c["json"] for c in srv.calls if c["url"].endswith("/order/multileg")][-1]
    assert sent["limitPrice"] == "0.85"
    assert [leg["ratioQuantity"] for leg in sent["legs"]] == [1, 2, 1]

    # 3. Covered call (1 equity leg + 1 option leg -> ratioQuantity 100 and 1).
    covered_legs = [
        Order("strat", Asset("AAPL"), 100, side="buy"),
        Order(
            "strat", Asset("AAPL", asset_type="option", expiration=exp, strike=220, right="CALL"),
            1, side="sell_to_open",
        ),
    ]
    broker.submit_orders(covered_legs, is_multileg=True, order_type="debit", price=195.5)
    sent = [c["json"] for c in srv.calls if c["url"].endswith("/order/multileg")][-1]
    assert [leg["instrument"]["type"] for leg in sent["legs"]] == ["EQUITY", "OPTION"]
    assert [leg["ratioQuantity"] for leg in sent["legs"]] == [100, 1]

    # 4. 6-leg package accepted; 7-leg and MARKET and stock-only rejected without wire calls!
    six_legs = [
        Order(
            "strat", Asset("SPY", asset_type="option", expiration=exp, strike=480 + i * 5, right="CALL"),
            1, side="buy_to_open",
        )
        for i in range(6)
    ]
    broker.submit_orders(six_legs, is_multileg=True, order_type="limit", price=2.5)
    assert len([c["json"] for c in srv.calls if c["url"].endswith("/order/multileg")][-1]["legs"]) == 6

    ml_before = sum(1 for c in srv.calls if c["url"].endswith("/order/multileg"))
    with pytest.raises(ValueError, match="2 and 6"):
        broker.submit_orders(six_legs + [six_legs[0]], is_multileg=True, order_type="limit", price=2.5)
    with pytest.raises(ValueError, match="LIMIT"):
        broker.submit_orders(credit_legs, is_multileg=True, order_type="market", price=1.0)
    with pytest.raises(ValueError, match="option leg"):
        broker.submit_orders(
            [Order("strat", Asset("AAPL"), 10, side="buy"), Order("strat", Asset("AAPL"), 10, side="sell")],
            is_multileg=True,
            order_type="limit",
            price=1.0,
        )
    assert sum(1 for c in srv.calls if c["url"].endswith("/order/multileg")) == ml_before


# ---------------------------------------------------------------------------
# 5. Sessions (CORE / EXTENDED / TWENTY_FOUR_HOURS) & TIF (DAY / GTC / GTD)
# ---------------------------------------------------------------------------


def test_sessions_and_time_in_force_rules(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)

    # EXTENDED whole-share DAY order succeeds.
    ext = Order(
        "strat",
        Asset("AAPL"),
        5,
        side="buy",
        order_type="limit",
        limit_price=210.0,
        time_in_force="day",
        custom_params={"equityMarketSession": "EXTENDED"},
    )
    broker.submit_order(ext)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["equityMarketSession"] == "EXTENDED"
    assert sent["expiration"] == {"timeInForce": "DAY"}

    # TWENTY_FOUR_HOURS whole-share DAY order succeeds.
    overnight = Order(
        "strat",
        Asset("SPY"),
        1,
        side="buy",
        order_type="limit",
        limit_price=500.0,
        time_in_force="day",
        custom_params={"equityMarketSession": "TWENTY_FOUR_HOURS"},
    )
    broker.submit_order(overnight)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["equityMarketSession"] == "TWENTY_FOUR_HOURS"

    # EXTENDED rejects fractional share & GTC & contingent BRACKET.
    with pytest.raises(ValueError, match="whole-share"):
        broker.submit_order(
            Order("strat", Asset("AAPL"), 1.5, side="buy", order_type="limit", limit_price=210.0,
                  custom_params={"equityMarketSession": "EXTENDED"})
        )
    with pytest.raises(ValueError, match="DAY"):
        broker.submit_order(
            Order("strat", Asset("AAPL"), 1, side="buy", order_type="limit", limit_price=210.0,
                  time_in_force="gtc", custom_params={"equityMarketSession": "EXTENDED"})
        )
    with pytest.raises(ValueError, match="CORE"):
        broker.submit_order(
            Order("strat", Asset("AAPL"), 1, side="buy", order_type="limit", order_class="bracket",
                  limit_price=200.0, secondary_limit_price=220.0, secondary_stop_price=190.0,
                  custom_params={"equityMarketSession": "EXTENDED"})
        )

    # GTC sent verbatim (never fabricated as GTD), GTD requires <= 90 days.
    gtc_order = Order("strat", Asset("MSFT"), 1, side="buy", order_type="limit", limit_price=400.0, time_in_force="gtc")
    broker.submit_order(gtc_order)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["expiration"] == {"timeInForce": "GTC"}

    gtd_dt = datetime.now(timezone.utc) + timedelta(days=30)
    gtd_order = Order(
        "strat", Asset("MSFT"), 1, side="buy", order_type="limit", limit_price=395.0,
        time_in_force="gtd", good_till_date=gtd_dt,
    )
    broker.submit_order(gtd_order)
    sent = [c["json"] for c in srv.calls if c["method"] == "POST" and c["url"].endswith("/order")][-1]
    assert sent["expiration"]["timeInForce"] == "GTD"
    assert sent["expiration"]["expirationTime"].endswith("Z")

    with pytest.raises(ValueError, match="90 days"):
        broker.submit_order(
            Order("strat", Asset("MSFT"), 1, side="buy", order_type="limit", limit_price=395.0,
                  time_in_force="gtd", good_till_date=datetime.now(timezone.utc) + timedelta(days=120))
        )


# ---------------------------------------------------------------------------
# 6. Order Replacement (PUT /order) & Bracket Entry Refusal
# ---------------------------------------------------------------------------


def test_replace_order_and_refuse_bracket_entry_replacement(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)

    # Standard LIMIT replacement sends old orderId + fresh requestId UUID + full details.
    order = Order("strat", Asset("AAPL"), 5, side="buy", order_type="limit", limit_price=190.0)
    broker.submit_order(order)
    broker.modify_order(order, limit_price=192.5, quantity=6)

    put_calls = [c["json"] for c in srv.calls if c["method"] == "PUT" and c["url"].endswith("/order")]
    assert len(put_calls) == 1
    req = put_calls[0]
    assert req["orderId"] == order.identifier
    assert req["requestId"] != req["orderId"]
    UUID(req["requestId"])  # Valid RFC 4122 UUID
    assert req["orderType"] == "LIMIT"
    assert req["limitPrice"] == "192.5"
    assert req["quantity"] == "6"
    assert req["expiration"] == {"timeInForce": "DAY"}

    # Bracket entry replacement MUST be refused with 0 wire PUT calls.
    bracket = Order(
        "strat", Asset("SPY"), 2, side="buy", order_type="limit", order_class="bracket",
        limit_price=500.0, secondary_limit_price=520.0, secondary_stop_price=490.0,
    )
    broker.submit_order(bracket)
    puts_before = len([c for c in srv.calls if c["method"] == "PUT"])
    with pytest.raises(ValueError, match="bracket or OTO entry"):
        broker.modify_order(bracket, limit_price=501.0)
    assert len([c for c in srv.calls if c["method"] == "PUT"]) == puts_before

    # Closing leg price update succeeds, but changing closing leg quantity is refused!
    tp_child = next(c for c in bracket.child_orders if c.order_type == Order.OrderType.LIMIT)
    with pytest.raises(ValueError, match="retain original quantity"):
        broker.modify_order(tp_child, limit_price=525.0, quantity=5)
    assert len([c for c in srv.calls if c["method"] == "PUT"]) == puts_before

    broker.modify_order(tp_child, limit_price=525.0)
    assert len([c for c in srv.calls if c["method"] == "PUT"]) == puts_before + 1


# ---------------------------------------------------------------------------
# 7. Cancel-After-Fill Reconciliation & 30-Day Order Lookup Fallback
# ---------------------------------------------------------------------------


def test_cancel_after_fill_preserves_filled_status_without_corruption(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)
    order = Order("strat", Asset("AAPL"), 4, side="buy", order_type="limit", limit_price=200.0)
    broker.submit_order(order)

    # Order filled at the venue right before cancel_order ran -> DELETE returns 409.
    srv.orders[order.identifier]["status"] = "FILLED"
    srv.orders[order.identifier]["filledQuantity"] = "4"
    srv.orders[order.identifier]["averagePrice"] = "199.90"

    broker.cancel_order(order)
    assert order.is_filled()
    assert not order.is_canceled()
    assert float(order.avg_fill_price) == pytest.approx(199.90)
    assert sum(float(t.quantity) for t in order.transactions) == pytest.approx(4.0)


def test_30_day_aged_gtd_order_fallback_and_no_false_expiry(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)
    gtd_exp = datetime.now(timezone.utc) + timedelta(days=45)
    order = Order(
        "strat", Asset("AAPL"), 2, side="buy", order_type="limit", limit_price=150.0,
        time_in_force="gtd", good_till_date=gtd_exp,
    )
    broker.submit_order(order)
    order.broker_create_date = datetime.now(timezone.utc) - timedelta(days=40)

    # Order ages past Public's 30-day GET /order/{id} and POST /order/search window,
    # yet still lives in GET /portfolio/v2 open orders!
    srv.aged_out_ids.add(order.identifier)
    pulled = broker._pull_order(order.identifier, "strat")
    assert pulled is not None
    assert pulled.identifier == order.identifier
    assert pulled.is_active()

    # Even if absent from portfolio/v2 AND 30-day search, aged GTD is NOT falsely expired.
    srv.orders.pop(order.identifier)
    broker.sync_orders("strat")
    assert order.is_active()
    assert not Order.is_equivalent_status(order.status, Order.OrderStatus.EXPIRED)
    assert order.identifier in broker._unreconciled_aged_orders


# ---------------------------------------------------------------------------
# 8. Versioned Order Updates & Trade-Bust (tradeId CANCELLED) Reconciliation
# ---------------------------------------------------------------------------


def test_versioned_order_updates_and_trade_bust_reconciliation(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)
    order = Order("strat", Asset("SPY"), 10, side="buy", order_type="limit", limit_price=500.0)
    broker.submit_order(order)

    # Apply version 3 fill, then ignore stale version 2 partial update.
    broker.handle_order_update(
        {
            "channel": "order",
            "type": "ORDER_UPDATE",
            "data": {
                "orderId": order.identifier,
                "version": 3,
                "status": "FILLED",
                "filledQuantity": "10",
                "averagePrice": "499.50",
            },
        }
    )
    assert order.is_filled()
    broker.handle_order_update(
        {
            "channel": "order",
            "type": "ORDER_UPDATE",
            "data": {
                "orderId": order.identifier,
                "version": 2,
                "status": "PARTIALLY_FILLED",
                "filledQuantity": "4",
                "averagePrice": "499.00",
            },
        }
    )
    assert order.is_filled()
    assert sum(float(t.quantity) for t in order.transactions) == pytest.approx(10.0)

    # Trade without orderId handled cleanly without crash.
    orphan = broker.handle_trade_event(
        {"channel": "trade", "type": "TRADE", "data": {"tradeId": "trd-orphan", "quantity": "1", "price": "500.00"}}
    )
    assert orphan["orderId"] is None

    # Record executed tradeId, then receive CANCELLED trade bust!
    broker.handle_trade_event(
        {
            "channel": "trade",
            "type": "TRADE",
            "data": {
                "tradeId": "trd-bust-1",
                "orderId": order.identifier,
                "status": "EXECUTED",
                "quantity": "4",
                "price": "499.50",
            },
        }
    )
    # Venue now reflects only 6 shares remaining after bust.
    srv.orders[order.identifier]["status"] = "PARTIALLY_FILLED"
    srv.orders[order.identifier]["filledQuantity"] = "6"
    srv.orders[order.identifier]["averagePrice"] = "499.50"
    srv.positions = [{"instrument": {"symbol": "SPY", "type": "EQUITY"}, "quantity": "6"}]

    bust = broker.handle_trade_event(
        {
            "channel": "trade",
            "type": "TRADE",
            "data": {
                "tradeId": "trd-bust-1",
                "orderId": order.identifier,
                "status": "CANCELLED",
                "quantity": "4",
                "price": "499.50",
            },
        }
    )
    assert bust["reconciled"] is True
    assert bust["reversed_quantity"] == pytest.approx(4.0)
    # Trade bust is NOT an order cancellation!
    assert not order.is_canceled()
    assert sum(float(t.quantity) for t in order.transactions) == pytest.approx(6.0)

    # Duplicate bust event for the same tradeId is strictly idempotent.
    bust_dup = broker.handle_trade_event(
        {
            "channel": "trade",
            "type": "TRADE",
            "data": {
                "tradeId": "trd-bust-1",
                "orderId": order.identifier,
                "status": "CANCELLED",
                "quantity": "4",
                "price": "499.50",
            },
        }
    )
    assert bust_dup["already_reconciled"] is True
    assert sum(float(t.quantity) for t in order.transactions) == pytest.approx(6.0)


# ---------------------------------------------------------------------------
# 9. Restart Recovery (export_order_state / restore_order_state) & Credentials
# ---------------------------------------------------------------------------


def test_restart_recovery_export_and_restore_order_state(monkeypatch):
    broker1, srv, _ = _make_broker(monkeypatch)
    order = Order("strat", Asset("AAPL"), 10, side="buy", order_type="limit", limit_price=200.0)
    broker1.submit_order(order)
    srv.orders[order.identifier]["status"] = "PARTIALLY_FILLED"
    srv.orders[order.identifier]["filledQuantity"] = "4"
    srv.orders[order.identifier]["averagePrice"] = "199.00"
    broker1._refresh_tracked_order(order)

    checkpoint = broker1.export_order_state("strat")
    assert checkpoint["broker"] == "Public"
    assert checkpoint["account"] == {"account_id": srv.account_id, "environment": "live"}
    assert len(checkpoint["orders"]) == 1

    # Fresh broker instance restores state before first sync -> seeds prior 4 shares
    # without firing duplicate callbacks!
    broker2, _, _ = _make_broker(monkeypatch, server=srv)
    recorder2 = CallbackRecorder("strat")
    broker2._add_subscriber(recorder2)
    broker2.restore_order_state(checkpoint, "strat")
    drain_broker_stream(broker2)
    assert recorder2.drain_events() == []
    restored = broker2.get_tracked_order(order.identifier)
    assert restored is not None
    assert restored.identifier == order.identifier
    assert len(restored.transactions) == 1
    assert float(restored.transactions[0].quantity) == pytest.approx(4.0)

    # Subsequent full fill books ONLY the remaining 6-share delta at $201.00!
    srv.orders[order.identifier]["status"] = "FILLED"
    srv.orders[order.identifier]["filledQuantity"] = "10"
    srv.orders[order.identifier]["averagePrice"] = "200.20"
    broker2._refresh_tracked_order(restored)
    drain_broker_stream(broker2)
    assert restored.is_filled()
    assert len(restored.transactions) == 2
    assert float(restored.transactions[1].quantity) == pytest.approx(6.0)
    assert float(restored.transactions[1].price) == pytest.approx(201.0, rel=1e-3)
    assert sum(float(t.quantity) for t in restored.transactions) == pytest.approx(10.0)
    fill_events = [(ev, p) for ev, p in recorder2.drain_events() if ev == Broker.FILLED_ORDER]
    assert len(fill_events) == 1
    assert float(fill_events[0][1]["quantity"]) == pytest.approx(6.0)

    # Wrong account checkpoint is refused.
    bad_checkpoint = {**checkpoint, "account": {"account_id": "DIFFERENT", "environment": "live"}}
    broker3, _, _ = _make_broker(monkeypatch, server=srv)
    with pytest.raises(ValueError, match="different account"):
        broker3.restore_order_state(bad_checkpoint, "strat")


def test_credentials_lazy_public_selection_zero_network():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
from lumibot.credentials import get_default_broker_and_data_source
from lumibot.brokers import Public
from lumibot.data_sources import PublicData
broker, data = get_default_broker_and_data_source()
assert isinstance(broker, Public)
assert isinstance(data, PublicData)
assert broker.data_source is data
assert broker.account_id == "offline-pub-001"
assert broker.is_paper is False
assert not getattr(broker, "stream", None)
""",
        ],
        env={
            "PATH": os.environ["PATH"],
            "PYTHONPATH": os.getcwd(),
            "IS_BACKTESTING": "false",
            "LUMIBOT_DISABLE_DOTENV": "1",
            "TRADING_BROKER": "public",
            "DATA_SOURCE": "public",
            "PUBLIC_API_SECRET": "offline-secret-key",
            "PUBLIC_ACCOUNT_ID": "offline-pub-001",
            "LUMIBOT_SCHEDULED_EXECUTION": "true",
            "LUMIBOT_LAZY_CREDENTIALS": "true",
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


# ---------------------------------------------------------------------------
# 10. PublicData: Quotes (NaN/Inf sanitization + SMART_LIMIT), Chains, Bars
# ---------------------------------------------------------------------------


def test_public_data_quotes_sanitizes_nan_inf_and_supports_smart_limit():
    srv = _MockPublicServer()
    srv.quotes_by_symbol["AAPL"] = {
        "instrument": {"symbol": "AAPL", "type": "EQUITY"},
        "outcome": "SUCCESS",
        "last": "180.50",
        "bid": "180.40",
        "ask": "180.60",
        "bidSize": 100,
        "askSize": 200,
        "volume": "NaN",
        "lastTimestamp": "2026-12-11T15:30:00Z",
    }
    srv.quotes_by_symbol["BTC-USD"] = {
        "instrument": {"symbol": "BTC-USD", "type": "CRYPTO"},
        "outcome": "SUCCESS",
        "last": "Infinity",
        "bid": "95000.00",
        "ask": "95020.00",
    }
    client = PublicClient(api_secret="sec", session=srv, sleep_fn=lambda _: None)  # type: ignore[arg-type]
    ds = PublicData({"ACCOUNT_ID": srv.account_id}, client=client)

    q_aapl = ds.get_quote(Asset("AAPL"))
    assert q_aapl.price == pytest.approx(180.50)
    assert q_aapl.bid == pytest.approx(180.40)
    assert q_aapl.ask == pytest.approx(180.60)
    assert q_aapl.mid_price == pytest.approx(180.50)
    assert q_aapl.volume is None  # NaN sanitized cleanly!
    assert ds.get_last_price(Asset("AAPL")) == pytest.approx(180.50)

    q_btc = ds.get_quote(Asset("BTC", asset_type="crypto"), quote=Asset("USD", "forex"))
    assert q_btc.price is None  # Infinity sanitized cleanly!
    assert q_btc.mid_price == pytest.approx(95010.0)
    assert math.isfinite(ds.get_last_price(Asset("BTC", asset_type="crypto"), quote=Asset("USD", "forex")))


def test_public_data_chains_cached_sorted_and_falsy_when_empty():
    srv = _MockPublicServer()
    future_exp = (date.today() + timedelta(days=30)).isoformat()
    past_exp = (date.today() - timedelta(days=5)).isoformat()
    srv.expirations_by_symbol["AAPL"] = [past_exp, future_exp]
    srv.chains_by_key[("AAPL", future_exp)] = {
        "calls": [
            {"instrument": {"symbol": f"AAPL{future_exp[2:].replace('-', '')}C00210000", "type": "OPTION"}},
            {"instrument": {"symbol": f"AAPL{future_exp[2:].replace('-', '')}C00200000", "type": "OPTION"}},
        ],
        "puts": [
            {"instrument": {"symbol": f"AAPL{future_exp[2:].replace('-', '')}P00190000", "type": "OPTION"}},
        ],
    }
    client = PublicClient(api_secret="sec", session=srv, sleep_fn=lambda _: None)  # type: ignore[arg-type]
    ds = PublicData({"ACCOUNT_ID": srv.account_id}, client=client)

    chains = ds.get_chains(Asset("AAPL"))
    assert bool(chains) is True
    assert chains["Multiplier"] == 100
    assert chains.calls()[future_exp] == [200.0, 210.0]
    assert chains.puts()[future_exp] == [190.0]
    assert past_exp not in chains.calls()

    # Second call served from cache without extra HTTP calls.
    calls_after_first = len(srv.calls)
    chains_cached = ds.get_chains(Asset("AAPL"))
    assert len(srv.calls) == calls_after_first
    assert chains_cached.calls()[future_exp] == [200.0, 210.0]

    # Empty chain must be falsy Chains({}).
    empty = ds.get_chains(Asset("NOOPTIONS"))
    assert isinstance(empty, Chains)
    assert bool(empty) is False


def test_public_data_historical_prices_excludes_leading_fill_and_incomplete_bars(monkeypatch):
    srv = _MockPublicServer()
    now_utc = datetime(2026, 12, 11, 15, 5, 30, tzinfo=timezone.utc)
    srv.bars_payload = {
        "leadingFill": {"startTime": "2026-12-01T00:00:00Z", "endTime": "2026-12-11T14:30:00Z", "price": "100.00"},
        "preMarket": {
            "bars": [
                {
                    "timestamp": "2026-12-11T14:00:00Z",
                    "open": "199.0", "high": "199.5", "low": "198.5", "close": "199.2", "volume": "500",
                }
            ]
        },
        "regularMarket": {
            "bars": [
                {
                    "timestamp": "2026-12-11T15:02:00Z",
                    "open": "200.0", "high": "200.5", "low": "199.5", "close": "200.2", "volume": "1000",
                    "leadingFill": True,  # Synthetic lead-in bar MUST be excluded!
                },
                {
                    "timestamp": "2026-12-11T15:03:00Z",
                    "open": "200.2", "high": "201.0", "low": "200.0", "close": "200.8", "volume": "1200",
                },
                {
                    "timestamp": "2026-12-11T15:04:00Z",
                    "open": "200.8", "high": "201.2", "low": "200.6", "close": "201.0", "volume": "1400",
                },
                {
                    # 15:05 bar ends at 15:06 > 15:05:30 -> INCOMPLETE, MUST be excluded (zero look-ahead)!
                    "timestamp": "2026-12-11T15:05:00Z",
                    "open": "201.0", "high": "205.0", "low": "201.0", "close": "204.9", "volume": "900",
                },
            ]
        },
    }
    client = PublicClient(api_secret="sec", session=srv, sleep_fn=lambda _: None)  # type: ignore[arg-type]
    ds = PublicData({"ACCOUNT_ID": srv.account_id}, client=client)
    monkeypatch.setattr(ds, "get_datetime", lambda: now_utc)

    bars_all = ds.get_historical_prices(Asset("AAPL"), 10, timestep="minute", include_after_hours=True)
    assert bars_all is not None
    df = bars_all.df
    timestamps = list(df.index)
    assert pd.Timestamp("2026-12-11T14:00:00Z") in timestamps
    assert pd.Timestamp("2026-12-11T15:03:00Z") in timestamps
    assert pd.Timestamp("2026-12-11T15:04:00Z") in timestamps
    assert pd.Timestamp("2026-12-11T15:02:00Z") not in timestamps  # leadingFill filtered!
    assert pd.Timestamp("2026-12-11T15:05:00Z") not in timestamps  # incomplete bar filtered!

    # Regular hours only excludes preMarket.
    bars_rth = ds.get_historical_prices(Asset("AAPL"), 10, timestep="minute", include_after_hours=False)
    assert bars_rth is not None
    assert pd.Timestamp("2026-12-11T14:00:00Z") not in list(bars_rth.df.index)
    assert len(bars_rth.df) == 2


# ---------------------------------------------------------------------------
# 11. Zero Network Calls in Backtest Mode
# ---------------------------------------------------------------------------


def test_zero_network_calls_in_backtest_mode(monkeypatch):
    broker, srv, _ = _make_broker(monkeypatch)
    broker.IS_BACKTESTING_BROKER = True
    broker.sync_orders("strat")
    broker.refresh_orders("strat")
    broker.refresh_positions("strat")
    broker._poll_tracked_orders()
    assert len(srv.calls) == 0


def test_public_rejects_conflicting_paper_flags_and_plaintext_base_url(monkeypatch):
    with pytest.raises(ValueError, match="paper trading sandbox"):
        Public({"API_SECRET": "sec", "PAPER": "false", "IS_PAPER": True}, connect_stream=False, start_orders_thread=False)
    with pytest.raises(ValueError, match="paper trading sandbox"):
        Public({"API_SECRET": "sec", "IS_SANDBOX": "true"}, connect_stream=False, start_orders_thread=False)
    with pytest.raises(ValueError, match="HTTPS"):
        PublicClient(api_secret="sec", base_url="http://api.public.com")

    from lumibot import credentials

    monkeypatch.setenv("PUBLIC_PAPER", "true")
    monkeypatch.setenv("PUBLIC_API_SECRET", "sec")
    assert credentials._public_config()["PAPER"] == "true"


def test_public_checkpoint_identity_resolves_single_account_before_sync(monkeypatch):
    _, srv, client = _make_broker(monkeypatch)
    broker = Public({"API_SECRET": "sec"}, client=client, connect_stream=False, start_orders_thread=False)
    assert broker.account_id is None
    ident = broker._order_checkpoint_account_identity()
    assert ident == {"account_id": srv.account_id, "environment": "live"}
