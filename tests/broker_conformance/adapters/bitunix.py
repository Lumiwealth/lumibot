"""Conformance adapter for LumiBot's Bitunix crypto-futures broker.

Runs every request through the REAL ``BitUnixClient`` (signing, JSON serialization,
and wire payload validation), mocking ONLY ``client.session.request`` so wire bugs
such as ``modify_order`` parameter mismatches or wrong ``cancel_orders`` schemas
can never hide behind high-level client stubs.
"""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from typing import Any
from urllib.parse import urlparse

import pytest
import requests

from lumibot.brokers.bitunix import Bitunix
from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.data_sources.bitunix_data import BitunixData
from lumibot.entities import Asset, Order
from lumibot.tools.bitunix_helpers import BitUnixClient
from lumibot.trading_builtins import PollingStream
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _WireResponse:
    def __init__(self, payload: dict[str, Any], status_code: int = 200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakeBitunixWireServer:
    """In-memory Bitunix Futures REST v1 HTTP server backing ``client.session.request``."""

    def __init__(self, client_id: str, signing_tag: str):
        self._client_id = client_id
        self._signing_tag = signing_tag
        self.calls: list[tuple[str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self._seq = 5000
        self.position_mode = "HEDGE"
        self.trading_pairs = [
            {
                "symbol": "BTCUSDT",
                "base": "BTC",
                "quote": "USDT",
                "marginCoin": "USDT",
                "basePrecision": 4,
                "quotePrecision": 2,
                "minTradeVolume": "0.001",
                "maxLeverage": 200,
            },
            {
                "symbol": "ETHUSDT",
                "base": "ETH",
                "quote": "USDT",
                "marginCoin": "USDT",
                "basePrecision": 3,
                "quotePrecision": 2,
                "minTradeVolume": "0.01",
                "maxLeverage": 100,
            },
        ]
        self.account_data: dict[str, str] = {
            "available": "10000.00",
            "frozen": "0.00",
            "margin": "500.00",
            "crossUnrealizedPNL": "0.00",
            "isolationUnrealizedPNL": "0.00",
        }
        self.positions_rows: list[dict[str, Any]] = []
        self.orders_by_id: dict[str, dict[str, Any]] = {}
        self.next_submit_error: Exception | None = None
        self.auth_error: dict[str, Any] | Exception | None = None
        self.fail_cancel_ids: set[str] = set()

    def _verify_signature(self, headers: dict[str, str], params: dict[str, Any] | None, data: str | None) -> None:
        nonce = headers["nonce"]
        timestamp = headers["timestamp"]
        assert headers["api-key"] == self._client_id
        qp = "".join(f"{k}{params[k]}" for k in sorted(params)) if params else ""
        body_str = data or ""
        digest = hashlib.sha256((nonce + timestamp + self._client_id + qp + body_str).encode("utf-8")).hexdigest()
        expected = hashlib.sha256((digest + self._signing_tag).encode("utf-8")).hexdigest()
        assert headers["sign"] == expected, (
            f"Bitunix wire signature mismatch for params={params!r} body={body_str!r}"
        )

    def request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
        data: str | None = None,
        timeout: float | None = None,
    ) -> _WireResponse:
        path = urlparse(url).path
        self._verify_signature(headers or {}, params, data)
        body = json.loads(data) if data else {}

        if path == "/api/v1/futures/market/trading_pairs":
            self.calls.append(("get_trading_pairs", (params or {}).get("symbols")))
            if isinstance(self.auth_error, Exception):
                raise self.auth_error
            return _WireResponse({"code": 0, "data": list(self.trading_pairs)})

        if path == "/api/v1/futures/account/position_mode":
            self.calls.append(("get_position_mode", None))
            if isinstance(self.auth_error, Exception):
                raise self.auth_error
            return _WireResponse({"code": 0, "data": {"positionMode": self.position_mode}})

        if path == "/api/v1/futures/account/change_leverage":
            self.calls.append(("change_leverage", (body["symbol"], body["leverage"], body.get("marginCoin"))))
            return _WireResponse({"code": 0, "data": {"symbol": body["symbol"], "leverage": body["leverage"]}})

        if path == "/api/v1/futures/account":
            self.calls.append(("get_account", (params or {}).get("marginCoin")))
            if isinstance(self.auth_error, Exception):
                raise self.auth_error
            if isinstance(self.auth_error, dict):
                return _WireResponse(dict(self.auth_error))
            return _WireResponse({"code": 0, "data": dict(self.account_data)})

        if path == "/api/v1/futures/position/get_pending_positions":
            self.calls.append(("get_positions", None))
            if isinstance(self.auth_error, Exception):
                raise self.auth_error
            if isinstance(self.auth_error, dict):
                return _WireResponse(dict(self.auth_error))
            return _WireResponse({"code": 0, "data": [dict(r) for r in self.positions_rows]})

        if path == "/api/v1/futures/trade/place_order":
            self.submit_count += 1
            self.calls.append(("place_order", dict(body)))
            if self.next_submit_error is not None:
                err = self.next_submit_error
                self.next_submit_error = None
                raise err
            self._seq += 1
            order_id = str(self._seq)
            row = {
                "orderId": order_id,
                "symbol": body["symbol"],
                "status": "NEW",
                "side": body["side"],
                "orderType": body["orderType"],
                "qty": str(body["qty"]),
                "tradeQty": "0",
                "price": str(body.get("price") or "0"),
                "avgPrice": "0",
                "leverage": "2",
                "tradeSide": body.get("tradeSide", "OPEN"),
                "positionMode": self.position_mode,
            }
            self.orders_by_id[order_id] = row
            return _WireResponse({"code": 0, "data": {"orderId": order_id}})

        if path == "/api/v1/futures/trade/cancel_orders":
            self.cancel_count += 1
            order_list = body.get("orderList")
            assert isinstance(order_list, list) and order_list, f"cancel_orders requires non-empty orderList: {body}"
            for item in order_list:
                assert isinstance(item, dict) and "orderId" in item, (
                    f"Bitunix cancel_orders orderList items must be {{'orderId': ...}} dicts, got {item!r}"
                )
            self.calls.append(("cancel_order", (body["symbol"], order_list)))
            success_list = []
            failure_list = []
            for item in order_list:
                oid = str(item["orderId"])
                if oid in self.fail_cancel_ids:
                    failure_list.append({"orderId": oid, "errorCode": "20004", "errorMsg": "Order cannot be canceled"})
                    continue
                row = self.orders_by_id.get(oid)
                if row is not None and row["status"] not in ("FILLED", "CANCELED"):
                    row["status"] = "CANCELED"
                success_list.append({"orderId": oid})
            return _WireResponse({"code": 0, "data": {"successList": success_list, "failureList": failure_list}})

        if path == "/api/v1/futures/trade/modify_order":
            self.modify_count += 1
            assert "orderId" in body and "symbol" in body, f"modify_order requires orderId and symbol: {body}"
            assert "quantity" not in body, f"Bitunix modify_order wire field is 'qty', never 'quantity': {body}"
            self.calls.append(("modify_order", dict(body)))
            oid = str(body["orderId"])
            if oid in self.orders_by_id:
                if "price" in body:
                    self.orders_by_id[oid]["price"] = str(body["price"])
                if "qty" in body:
                    self.orders_by_id[oid]["qty"] = str(body["qty"])
            return _WireResponse({"code": 0, "data": {"orderId": oid}})

        if path == "/api/v1/futures/trade/get_order_detail":
            oid = (params or {}).get("orderId")
            self.calls.append(("get_order_detail", oid))
            row = self.orders_by_id.get(str(oid))
            return _WireResponse({"code": 0, "data": dict(row) if row is not None else None})

        if path == "/api/v1/futures/trade/get_pending_orders":
            symbol = (params or {}).get("symbol")
            self.calls.append(("get_pending_orders", symbol))
            rows = [dict(r) for r in self.orders_by_id.values() if symbol is None or r["symbol"] == symbol]
            return _WireResponse({"code": 0, "data": {"orderList": rows}})

        if path == "/api/v1/futures/market/funding_rate":
            symbol = (params or {}).get("symbol")
            self.calls.append(("get_funding_rate", symbol))
            return _WireResponse({"code": 0, "data": {"symbol": symbol, "markPrice": "60000.0"}})

        raise AssertionError(f"Unhandled Bitunix wire request: {method} {path} params={params} body={body}")


class BitunixConformanceAdapter:
    name = "bitunix"
    broker_cls = Bitunix
    strategy_name = "conformance-bitunix"
    quote_asset = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    supports_modify = True
    supports_new_id_replace = False
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("BTCUSDT", asset_type=Asset.AssetType.CRYPTO_FUTURE, leverage=2)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        client_id = "conformance-client-1"
        signing_tag = "conformance-tag-1"
        transport = _FakeBitunixWireServer(client_id=client_id, signing_tag=signing_tag)
        real_client = BitUnixClient(api_key=client_id, secret_key=signing_tag)
        monkeypatch.setattr(real_client.session, "request", transport.request)

        monkeypatch.setattr("lumibot.brokers.bitunix._get_bitunix_client_class", lambda: (lambda **_: real_client))
        monkeypatch.setattr("lumibot.data_sources.bitunix_data._get_bitunix_client_class", lambda: (lambda *_a, **_k: real_client))
        data_source = BitunixData({"API_KEY": client_id, "API_SECRET": signing_tag})
        broker = Bitunix(
            {"API_KEY": client_id, "API_SECRET": signing_tag, "TRADING_MODE": "FUTURES"},
            connect_stream=False,
            data_source=data_source,
        )
        broker._strategy_name = self.strategy_name
        recorder = CallbackRecorder(self.strategy_name)
        broker._add_subscriber(recorder)
        broker.stream = PollingStream(30)
        broker._register_stream_events()
        return ConformanceContext(
            adapter=self,
            broker=broker,
            transport=transport,
            recorder=recorder,
            strategy_name=self.strategy_name,
        )

    def cleanup(self, ctx: ConformanceContext) -> None:
        ctx.broker.cleanup_streams()

    def make_order(
        self,
        order_type: str,
        *,
        side: str = "buy",
        quantity: float = 1,
        order_class: str | None = None,
        limit_price: float | None = None,
        stop_price: float | None = None,
        stop_limit_price: float | None = None,
        secondary_limit_price: float | None = None,
        secondary_stop_price: float | None = None,
        custom_params: dict[str, Any] | None = None,
    ) -> Order:
        kwargs: dict[str, Any] = {"order_type": order_type}
        if order_class is not None:
            kwargs["order_class"] = order_class
        if limit_price is not None:
            kwargs["limit_price"] = limit_price
        if stop_price is not None:
            kwargs["stop_price"] = stop_price
        if stop_limit_price is not None:
            kwargs["stop_limit_price"] = stop_limit_price
        if secondary_limit_price is not None:
            kwargs["secondary_limit_price"] = secondary_limit_price
        if secondary_stop_price is not None:
            kwargs["secondary_stop_price"] = secondary_stop_price
        if custom_params is not None:
            kwargs["custom_params"] = custom_params
        return Order(self.strategy_name, self.primary_asset(), Decimal(str(quantity)), side=side, **kwargs)

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]] | None:
        return None

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            self.primary_asset(),
            Decimal("1"),
            side="sell",
            order_type=Order.OrderType.STOP,
            stop_price=95.0,
        )

    def seed_balances_and_positions(
        self,
        ctx: ConformanceContext,
        *,
        cash: float,
        long_qty: float,
        short_qty: float | None,
    ) -> None:
        ctx.transport.account_data = {
            "available": f"{cash:.2f}",
            "frozen": "0.00",
            "margin": "500.00",
            "crossUnrealizedPNL": "25.00",
            "isolationUnrealizedPNL": "0.00",
        }
        rows = [
            {
                "symbol": "BTCUSDT",
                "qty": str(long_qty),
                "side": "LONG",
                "avgOpenPrice": "100.00",
                "positionMode": "HEDGE",
                "positionId": "pos-long-1",
            }
        ]
        if short_qty is not None:
            rows.append(
                {
                    "symbol": "ETHUSDT",
                    "qty": str(abs(short_qty)),
                    "side": "SHORT",
                    "avgOpenPrice": "50.00",
                    "positionMode": "HEDGE",
                    "positionId": "pos-short-1",
                }
            )
        ctx.transport.positions_rows = rows

    def count_submission_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.submit_count

    def count_cancel_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.cancel_count

    def count_modify_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.modify_count

    def count_total_transport_calls(self, ctx: ConformanceContext) -> int:
        return len(ctx.transport.calls)

    def observe_fill_update(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        status: str,
        cumulative_qty: float,
        avg_fill_price: float,
    ) -> None:
        row = ctx.transport.orders_by_id[str(order.identifier)]
        row["status"] = "PARTIALLY_FILLED" if status == "partial_fill" else "FILLED"
        row["tradeQty"] = str(cumulative_qty)
        row["avgPrice"] = str(avg_fill_price)
        ctx.broker.do_polling()
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        row = ctx.transport.orders_by_id[str(order.identifier)]
        row["status"] = "FILLED" if terminal_status == "filled" else "CANCELED"

    def setup_replace_response(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        new_limit_price: float,
        new_identifier: str | None = None,
    ) -> None:
        return None

    def inject_ambiguous_submit_timeout(self, ctx: ConformanceContext) -> None:
        ctx.transport.next_submit_error = requests.Timeout("simulated bitunix write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        ctx.transport.orders_by_id[foreign_id] = {
            "orderId": foreign_id,
            "symbol": "ETHUSDT",
            "status": "FILLED",
            "side": "BUY",
            "orderType": "MARKET",
            "qty": "5",
            "tradeQty": "5",
            "price": "0",
            "avgPrice": "50.00",
            "leverage": "2",
            "tradeSide": "OPEN",
            "positionMode": "HEDGE",
        }
        return Order(
            foreign_strategy,
            Asset("ETHUSDT", Asset.AssetType.CRYPTO_FUTURE),
            Decimal("5"),
            side="buy",
            identifier=foreign_id,
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        with pytest.raises(ValueError, match="API_KEY"):
            Bitunix({"TRADING_MODE": "FUTURES"}, connect_stream=False)

        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.auth_error = {"code": 10003, "msg": "Invalid API key"}
            with pytest.raises(LumibotBrokerAPIError):
                ctx.broker._pull_positions(self.strategy_name)
        finally:
            self.cleanup(ctx)
