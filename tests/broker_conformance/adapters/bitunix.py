"""Conformance adapter for LumiBot's Bitunix crypto-futures broker."""

from __future__ import annotations

from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.bitunix import Bitunix
from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.entities import Asset, Order
from lumibot.trading_builtins import PollingStream
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeBitunixClient:
    """In-memory fake matching BitUnixClient REST v1 payloads."""

    def __init__(self):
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
            },
            {
                "symbol": "ETHUSDT",
                "base": "ETH",
                "quote": "USDT",
                "marginCoin": "USDT",
                "basePrecision": 3,
                "quotePrecision": 2,
                "minTradeVolume": "0.01",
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

    def get_trading_pairs(self, symbols=None):
        self.calls.append(("get_trading_pairs", symbols))
        if isinstance(self.auth_error, Exception):
            raise self.auth_error
        return {"code": 0, "data": list(self.trading_pairs)}

    def get_position_mode(self):
        self.calls.append(("get_position_mode", None))
        if isinstance(self.auth_error, Exception):
            raise self.auth_error
        return {"code": 0, "data": {"positionMode": self.position_mode}}

    def change_leverage(self, *, symbol, leverage, margin_coin):
        self.calls.append(("change_leverage", (symbol, leverage, margin_coin)))
        return {"code": 0}

    def get_account(self, margin_coin="USDT"):
        self.calls.append(("get_account", margin_coin))
        if isinstance(self.auth_error, Exception):
            raise self.auth_error
        if isinstance(self.auth_error, dict):
            return dict(self.auth_error)
        return {"code": 0, "data": dict(self.account_data)}

    def get_positions(self):
        self.calls.append(("get_positions", None))
        if isinstance(self.auth_error, Exception):
            raise self.auth_error
        if isinstance(self.auth_error, dict):
            return dict(self.auth_error)
        return {"code": 0, "data": [dict(r) for r in self.positions_rows]}

    def place_order(self, **params):
        self.submit_count += 1
        self.calls.append(("place_order", dict(params)))
        if self.next_submit_error is not None:
            err = self.next_submit_error
            self.next_submit_error = None
            raise err
        self._seq += 1
        order_id = str(self._seq)
        row = {
            "orderId": order_id,
            "symbol": params["symbol"],
            "status": "NEW",
            "side": params["side"],
            "orderType": params["orderType"],
            "qty": str(params["qty"]),
            "tradeQty": "0",
            "price": str(params.get("price") or "0"),
            "avgPrice": "0",
            "leverage": "2",
            "tradeSide": params.get("tradeSide", "OPEN"),
            "positionMode": self.position_mode,
        }
        self.orders_by_id[order_id] = row
        return {"code": 0, "data": {"orderId": order_id}}

    def cancel_order(self, *, order_id, symbol):
        self.cancel_count += 1
        self.calls.append(("cancel_order", (order_id, symbol)))
        row = self.orders_by_id.get(str(order_id))
        if row is not None and row["status"] not in ("FILLED", "CANCELED"):
            row["status"] = "CANCELED"
        return {"code": 0}

    def modify_order(self, **params):
        self.modify_count += 1
        self.calls.append(("modify_order", dict(params)))
        oid = str(params["orderId"])
        if oid in self.orders_by_id:
            if "price" in params:
                self.orders_by_id[oid]["price"] = str(params["price"])
            if "quantity" in params:
                self.orders_by_id[oid]["qty"] = str(params["quantity"])
        return {"code": 0, "data": {"orderId": oid}}

    def get_order_detail(self, *, order_id):
        self.calls.append(("get_order_detail", order_id))
        row = self.orders_by_id.get(str(order_id))
        return {"code": 0, "data": dict(row) if row is not None else None}

    def get_pending_orders(self, symbol=None):
        self.calls.append(("get_pending_orders", symbol))
        rows = [dict(r) for r in self.orders_by_id.values() if symbol is None or r["symbol"] == symbol]
        return {"code": 0, "data": {"orderList": rows}}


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
        transport = _FakeBitunixClient()
        fake_data_source = MagicMock()
        fake_data_source.client_symbols = set()
        monkeypatch.setattr("lumibot.brokers.bitunix._get_bitunix_client_class", lambda: (lambda **_: transport))
        broker = Bitunix(
            {"API_KEY": "synthetic-key", "API_SECRET": "synthetic-secret", "TRADING_MODE": "FUTURES"},
            connect_stream=False,
            data_source=fake_data_source,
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
        ctx.transport.next_submit_error = TimeoutError("simulated bitunix write timeout")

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
