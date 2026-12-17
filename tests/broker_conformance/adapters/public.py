"""Conformance adapter for LumiBot's Public.com broker."""

from __future__ import annotations

import json
from datetime import date
from typing import Any

import pytest
import requests

from lumibot.brokers.broker import Broker
from lumibot.brokers.public import Public
from lumibot.entities import Asset, Order
from lumibot.tools.public_helpers import PublicAPIError, PublicClient
from tests.broker_conformance.contract import (
    CallbackRecorder,
    ConformanceContext,
    drain_broker_stream,
)


def _make_response(status_code: int, body: Any = None, headers: dict[str, str] | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status_code
    if headers:
        resp.headers.update(headers)
    if body is None:
        resp._content = b""
    else:
        resp._content = json.dumps(body).encode("utf-8")
        resp.headers.setdefault("Content-Type", "application/json")
    return resp


class _FakePublicSession:
    """In-memory HTTP session matching Public.com's official REST wire schema."""

    def __init__(self, account_id: str = "pub-conformance-001"):
        self.account_id = account_id
        self.calls: list[tuple[str, str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self.token_exchanges = 0
        self.orders: dict[str, dict[str, Any]] = {}
        self.equity_payload: list[dict[str, str]] = [
            {"type": "CASH", "value": "15000.00", "percentageOfPortfolio": "75.00"},
            {"type": "STOCK", "value": "5000.00", "percentageOfPortfolio": "25.00"},
        ]
        self.buying_power_payload: dict[str, str] = {
            "cashOnlyBuyingPower": "15000.00",
            "buyingPower": "30000.00",
            "optionsBuyingPower": "15000.00",
        }
        self.positions_payload: list[dict[str, Any]] = []
        self.next_submit_error: Exception | None = None
        self.auth_status_error: int | None = None
        self.terminal_cancel_ids: set[str] = set()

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
        self.calls.append((verb, url, json))

        if url.endswith("/userapiauthservice/personal/access-tokens"):
            self.token_exchanges += 1
            if self.auth_status_error is not None:
                return _make_response(self.auth_status_error, {"code": "UNAUTHORIZED"})
            return _make_response(200, {"accessToken": f"jwt-conformance-token-{self.token_exchanges}"})

        if self.auth_status_error is not None:
            return _make_response(self.auth_status_error, {"code": "UNAUTHORIZED"})

        if verb == "GET" and url.endswith("/userapigateway/trading/account"):
            return _make_response(
                200,
                {
                    "accounts": [
                        {
                            "accountId": self.account_id,
                            "accountType": "BROKERAGE",
                            "brokerageAccountType": "MARGIN",
                            "optionsLevel": "LEVEL_3",
                            "tradePermissions": "BUY_AND_SELL",
                        }
                    ]
                },
            )

        if verb == "GET" and url.endswith(f"/userapigateway/trading/{self.account_id}/portfolio/v2"):
            open_orders = [
                dict(row)
                for row in self.orders.values()
                if row.get("status") not in ("FILLED", "CANCELLED", "REJECTED", "EXPIRED")
            ]
            return _make_response(
                200,
                {
                    "accountId": self.account_id,
                    "accountType": "BROKERAGE",
                    "buyingPower": dict(self.buying_power_payload),
                    "equity": list(self.equity_payload),
                    "positions": list(self.positions_payload),
                    "orders": open_orders,
                },
            )

        if verb == "POST" and (
            url.endswith(f"/userapigateway/trading/{self.account_id}/order")
            or url.endswith(f"/userapigateway/trading/{self.account_id}/order/multileg")
        ):
            self.submit_count += 1
            if self.next_submit_error is not None:
                err = self.next_submit_error
                self.next_submit_error = None
                raise err
            payload = dict(json or {})
            oid = str(payload["orderId"])
            stored = {
                **payload,
                "orderId": oid,
                "status": "NEW",
                "filledQuantity": "0",
                "version": 1,
            }
            if payload.get("orderClass") in ("BRACKET", "OTO", "OCO"):
                stored["bracketId"] = oid
            self.orders[oid] = stored
            receipt: dict[str, Any] = {"orderId": oid}
            if stored.get("bracketId"):
                receipt["bracketId"] = stored["bracketId"]
            return _make_response(200, receipt)

        if verb == "PUT" and url.endswith(f"/userapigateway/trading/{self.account_id}/order"):
            self.modify_count += 1
            payload = dict(json or {})
            oid = str(payload["orderId"])
            if oid in self.orders:
                row = self.orders[oid]
                if "limitPrice" in payload:
                    row["limitPrice"] = payload["limitPrice"]
                if "stopPrice" in payload:
                    row["stopPrice"] = payload["stopPrice"]
                if "quantity" in payload:
                    row["quantity"] = payload["quantity"]
                row["version"] = int(row.get("version", 1)) + 1
            return _make_response(200, {"orderId": oid, "requestId": payload.get("requestId")})

        if verb == "POST" and url.endswith(f"/userapigateway/trading/{self.account_id}/order/search"):
            return _make_response(200, {"orders": [dict(row) for row in self.orders.values()]})

        prefix = f"/userapigateway/trading/{self.account_id}/order/"
        if prefix in url:
            oid = url.split(prefix, 1)[1]
            if verb == "DELETE":
                self.cancel_count += 1
                row = self.orders.get(oid)
                if oid in self.terminal_cancel_ids or (
                    row is not None and row.get("status") in ("FILLED", "CANCELLED", "REJECTED", "EXPIRED")
                ):
                    return _make_response(409, {"code": "ORDER_ALREADY_TERMINAL"})
                if row is not None:
                    row["status"] = "CANCELLED"
                    row["version"] = int(row.get("version", 1)) + 1
                return _make_response(200, {"orderId": oid, "status": "PENDING_CANCEL"})
            if verb == "GET":
                row = self.orders.get(oid)
                if row is None:
                    return _make_response(404, {"code": "ORDER_NOT_FOUND"})
                return _make_response(200, dict(row))

        return _make_response(404, {"code": "NOT_FOUND"})

    def close(self) -> None:
        return None


class PublicConformanceAdapter:
    name = "public"
    broker_cls = Public
    strategy_name = "conformance-public"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = False
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("SPY", asset_type=Asset.AssetType.STOCK)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakePublicSession()
        client = PublicClient(
            api_secret="test-public-secret-conformance",
            session=transport,  # type: ignore[arg-type]
            sleep_fn=lambda _: None,
        )
        broker = Public(
            {"ACCOUNT_ID": transport.account_id, "API_SECRET": "test-public-secret-conformance"},
            client=client,
            connect_stream=False,
            start_orders_thread=False,
        )
        broker._strategy_name = self.strategy_name
        recorder = CallbackRecorder(self.strategy_name)
        broker._add_subscriber(recorder)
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
        trail_price: float | None = None,
        secondary_limit_price: float | None = None,
        secondary_stop_price: float | None = None,
        custom_params: dict[str, Any] | None = None,
    ) -> Order:
        kwargs: dict[str, Any] = {"order_type": order_type, "time_in_force": "day"}
        if order_class is not None:
            kwargs["order_class"] = order_class
        if limit_price is not None:
            kwargs["limit_price"] = limit_price
        if stop_price is not None:
            kwargs["stop_price"] = stop_price
        if stop_limit_price is not None:
            kwargs["stop_limit_price"] = stop_limit_price
        if trail_price is not None:
            kwargs["trail_price"] = trail_price
        if secondary_limit_price is not None:
            kwargs["secondary_limit_price"] = secondary_limit_price
        if secondary_stop_price is not None:
            kwargs["secondary_stop_price"] = secondary_stop_price
        if custom_params is not None:
            kwargs["custom_params"] = custom_params
        if order_class == Order.OrderClass.OCO:
            kwargs["position_filled"] = True
        return Order(self.strategy_name, self.primary_asset(), quantity, side=side, **kwargs)

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]]:
        expiry = date(2027, 1, 15)
        legs = [
            Order(
                self.strategy_name,
                Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=500, right="CALL"),
                1,
                side=Order.OrderSide.BUY_TO_OPEN,
                order_type=Order.OrderType.LIMIT,
                limit_price=5.0,
            ),
            Order(
                self.strategy_name,
                Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=505, right="CALL"),
                1,
                side=Order.OrderSide.SELL_TO_OPEN,
                order_type=Order.OrderType.LIMIT,
                limit_price=3.75,
            ),
        ]
        return legs, {"is_multileg": True, "order_type": "debit", "duration": "day", "price": "1.25"}

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            Asset("MESZ7", asset_type=Asset.AssetType.FUTURE),
            1,
            side="buy",
            order_type=Order.OrderType.LIMIT,
            limit_price=5000.0,
            time_in_force="day",
        )

    def seed_balances_and_positions(
        self,
        ctx: ConformanceContext,
        *,
        cash: float,
        long_qty: float,
        short_qty: float | None,
    ) -> None:
        long_val = abs(long_qty) * 100.0
        short_val = abs(short_qty or 0.0) * 50.0
        net_positions = long_val - short_val
        total = cash + net_positions
        ctx.transport.equity_payload = [
            {"type": "CASH", "value": f"{cash:.2f}"},
            {"type": "STOCK", "value": f"{net_positions:.2f}"},
        ]
        ctx.transport.buying_power_payload = {
            "cashOnlyBuyingPower": f"{cash:.2f}",
            "buyingPower": f"{total * 2:.2f}",
            "optionsBuyingPower": f"{cash:.2f}",
        }
        rows = [
            {
                "instrument": {"symbol": "SPY", "type": "EQUITY"},
                "quantity": str(long_qty),
                "currentValue": f"{long_val:.2f}",
            }
        ]
        if short_qty is not None:
            rows.append(
                {
                    "instrument": {"symbol": "QQQ", "type": "EQUITY"},
                    "quantity": str(-abs(short_qty)),
                    "currentValue": f"{-short_val:.2f}",
                }
            )
        ctx.transport.positions_payload = rows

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
        row = ctx.transport.orders[str(order.identifier)]
        row["status"] = "PARTIALLY_FILLED" if status == "partial_fill" else "FILLED"
        row["filledQuantity"] = str(cumulative_qty)
        row["averagePrice"] = str(avg_fill_price)
        row["version"] = int(row.get("version", 1)) + 1
        ctx.broker._refresh_tracked_order(order)
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        oid = str(order.identifier)
        row = ctx.transport.orders[oid]
        row["status"] = "FILLED" if terminal_status == "filled" else "CANCELLED"
        ctx.transport.terminal_cancel_ids.add(oid)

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
        ctx.transport.next_submit_error = requests.Timeout("simulated public.com write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        ctx.transport.orders[foreign_id] = {
            "orderId": foreign_id,
            "instrument": {"symbol": "MSFT", "type": "EQUITY"},
            "orderSide": "BUY",
            "orderType": "MARKET",
            "quantity": "5",
            "expiration": {"timeInForce": "DAY"},
            "status": "FILLED",
            "filledQuantity": "5",
            "averagePrice": "410.00",
            "version": 2,
        }
        return Order(
            foreign_strategy,
            Asset("MSFT"),
            5,
            side="buy",
            identifier=foreign_id,
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        with pytest.raises(ValueError, match="PUBLIC_API_SECRET"):
            Public({}, connect_stream=False, start_orders_thread=False)

        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.auth_status_error = 401
            with pytest.raises(PublicAPIError) as exc_info:
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
            assert exc_info.value.status == 401
        finally:
            self.cleanup(ctx)
