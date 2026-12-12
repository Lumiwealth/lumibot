"""Conformance adapter for LumiBot's Tradovate futures broker."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.tradovate import Tradovate, TradovateAPIError
from lumibot.entities import Asset, Order
from lumibot.trading_builtins import PollingStream
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeHTTPResponse:
    def __init__(self, body: Any, status_code: int = 200):
        self._body = body
        self.status_code = status_code
        self.text = str(body)

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests

            err = requests.exceptions.HTTPError(f"HTTP {self.status_code}")
            err.response = self
            raise err


class _FakeTradovateTransport:
    """In-memory REST transport matching Tradovate v1 wire payloads."""

    def __init__(self):
        self.calls: list[tuple[str, str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self._seq = 8000
        self.cash_balance = 25000.0
        self.net_liq = 25000.0
        self.contracts: dict[int, dict[str, Any]] = {
            101: {"id": 101, "name": "MESZ6", "contractMaturityId": 1},
            102: {"id": 102, "name": "MNQZ6", "contractMaturityId": 2},
        }
        self.symbol_to_contract_id: dict[str, int] = {"MESZ6": 101, "MNQZ6": 102}
        self.positions: list[dict[str, Any]] = []
        self.orders: dict[int, dict[str, Any]] = {}
        self.fills: list[dict[str, Any]] = []
        self.next_submit_error: Exception | None = None
        self.auth_refusal_body: dict[str, Any] | None = None

    def request(self, method: str, url: str, **kwargs):
        path = urlparse(url).path
        self.calls.append((method, path, kwargs.get("json") or kwargs.get("params")))
        if path.endswith("/auth/accesstokenrequest"):
            if self.auth_refusal_body is not None:
                return _FakeHTTPResponse(self.auth_refusal_body, status_code=200)
            return _FakeHTTPResponse(
                {"accessToken": "tv-token", "mdAccessToken": "tv-md-token", "hasMarketData": True}
            )
        if path.endswith("/account/list"):
            return _FakeHTTPResponse([{"id": 12345, "name": "DEMO-ACC"}])
        if path.endswith("/user/list"):
            return _FakeHTTPResponse([{"id": 999}])
        if path.endswith("/cashBalance/getcashbalancesnapshot"):
            return _FakeHTTPResponse({"totalCashValue": self.cash_balance, "netLiq": self.net_liq})
        if path.endswith("/position/list"):
            return _FakeHTTPResponse(list(self.positions))
        if path.endswith("/contract/item"):
            cid = int((kwargs.get("params") or {})["id"])
            return _FakeHTTPResponse(self.contracts[cid])
        if path.endswith("/order/placeorder"):
            self.submit_count += 1
            if self.next_submit_error is not None:
                err = self.next_submit_error
                self.next_submit_error = None
                raise err
            payload = kwargs["json"]
            self._seq += 1
            oid = self._seq
            sym = payload["symbol"]
            cid = self.symbol_to_contract_id.setdefault(sym, 200 + len(self.contracts))
            self.contracts.setdefault(cid, {"id": cid, "name": sym, "contractMaturityId": cid})
            self.orders[oid] = {
                "id": oid,
                "contractId": cid,
                "orderQty": payload["orderQty"],
                "action": payload["action"],
                "orderType": payload["orderType"],
                "price": payload.get("price"),
                "stopPrice": payload.get("stopPrice"),
                "ordStatus": "Working",
                "filledQuantity": 0,
                "timestamp": "2026-06-01T14:30:00Z",
            }
            return _FakeHTTPResponse({"orderId": oid})
        if path.endswith("/order/cancelorder"):
            self.cancel_count += 1
            oid = int(kwargs["json"]["orderId"])
            if oid in self.orders and self.orders[oid]["ordStatus"] not in ("Filled", "Canceled"):
                self.orders[oid]["ordStatus"] = "Canceled"
            return _FakeHTTPResponse({"commandId": 1})
        if path.endswith("/order/list"):
            return _FakeHTTPResponse([dict(o) for o in self.orders.values()])
        if path.endswith("/order/item"):
            oid = int((kwargs.get("params") or {})["id"])
            return _FakeHTTPResponse(dict(self.orders[oid]))
        if path.endswith("/fill/list"):
            return _FakeHTTPResponse(list(self.fills))
        raise AssertionError(f"Unexpected Tradovate URL: {method} {url}")


class TradovateConformanceAdapter:
    name = "tradovate"
    broker_cls = Tradovate
    strategy_name = "conformance-tradovate"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = False
    supports_new_id_replace = False
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("MESZ6", asset_type=Asset.AssetType.FUTURE)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeTradovateTransport()
        config = {
            "USERNAME": "demo_user",
            "DEDICATED_PASSWORD": "demo_password",
            "CID": "123",
            "SECRET": "demo_secret",
            "IS_PAPER": True,
            "CONNECT_ON_INIT": False,
        }
        broker = Tradovate(config=config, connect_stream=False)
        broker._request = transport.request
        broker._ensure_connected()
        broker._strategy_name = self.strategy_name
        broker._first_iteration = False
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
        return Order(self.strategy_name, self.primary_asset(), int(quantity), side=side, **kwargs)

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]] | None:
        return None

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            self.primary_asset(),
            1,
            side="buy",
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=5100.0,
            secondary_stop_price=4900.0,
        )

    def seed_balances_and_positions(
        self,
        ctx: ConformanceContext,
        *,
        cash: float,
        long_qty: float,
        short_qty: float | None,
    ) -> None:
        ctx.transport.cash_balance = cash
        ctx.transport.net_liq = cash + 250.0
        ctx.broker._last_balance_sync = None
        ctx.broker._cached_balances = None
        rows = [{"contractId": 101, "netPos": int(long_qty), "netPrice": 5000.0}]
        if short_qty is not None:
            rows.append({"contractId": 102, "netPos": -int(abs(short_qty)), "netPrice": 18000.0})
        ctx.transport.positions = rows

    def count_submission_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.submit_count

    def count_cancel_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.cancel_count

    def count_modify_calls(self, ctx: ConformanceContext) -> int:
        return 0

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
        oid = int(order.identifier)
        row = ctx.transport.orders[oid]
        row["ordStatus"] = "PartialFill" if status == "partial_fill" else "Filled"
        row["filledQuantity"] = cumulative_qty
        row["avgFillPrice"] = avg_fill_price
        observed = ctx.broker._parse_broker_order(row, self.strategy_name)
        assert observed is not None
        observed.filled_quantity = cumulative_qty
        observed.avg_fill_price = avg_fill_price
        ctx.broker._apply_direct_order_observation(order, observed)
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        oid = int(order.identifier)
        ctx.transport.orders[oid]["ordStatus"] = "Filled" if terminal_status == "filled" else "Canceled"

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
        import requests

        ctx.transport.next_submit_error = requests.exceptions.ReadTimeout("simulated tradovate write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        fid = 990011
        ctx.transport.orders[fid] = {
            "id": fid,
            "contractId": 102,
            "orderQty": 3,
            "action": "Buy",
            "orderType": "Market",
            "ordStatus": "Filled",
            "filledQuantity": 3,
            "avgFillPrice": 18000.0,
            "timestamp": datetime(2026, 6, 1, 14, 35, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        return Order(
            foreign_strategy,
            Asset("MNQZ6", asset_type=Asset.AssetType.FUTURE),
            3,
            side="buy",
            identifier=str(fid),
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        with pytest.raises(TradovateAPIError, match="Missing required Tradovate credentials"):
            Tradovate(config={})

        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeTradovateTransport()
        transport.auth_refusal_body = {"errorText": "Incorrect username or password."}
        broker = Tradovate(
            config={
                "USERNAME": "bad_user",
                "DEDICATED_PASSWORD": "bad_password",
                "CID": "123",
                "SECRET": "bad_secret",
                "IS_PAPER": True,
                "CONNECT_ON_INIT": False,
            },
            connect_stream=False,
        )
        broker._request = transport.request
        with pytest.raises(TradovateAPIError) as raised:
            broker._get_tokens()
        assert raised.value.status_code == 401
