"""Conformance adapter for LumiBot's Tradier broker."""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd
import pytest
from lumiwealth_tradier.base import TradierApiError

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.brokers.tradier import Tradier
from lumibot.entities import Asset, Order
from lumibot.trading_builtins import PollingStream
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeTradierAccount:
    def __init__(self, parent: _FakeTradierSDK):
        self._parent = parent

    def get_account_balance(self):
        self._parent.calls.append(("get_account_balance", None))
        if self._parent.auth_error is not None:
            raise self._parent.auth_error
        return self._parent.balance_df.copy()

    def get_positions(self):
        self._parent.calls.append(("get_positions", None))
        if self._parent.auth_error is not None:
            raise self._parent.auth_error
        return self._parent.positions_df.copy()


class _FakeTradierOrders:
    def __init__(self, parent: _FakeTradierSDK):
        self._parent = parent

    def order(
        self,
        symbol,
        side,
        quantity,
        order_type="market",
        duration="day",
        limit_price=None,
        stop_price=None,
        tag=None,
    ):
        self._parent.submit_count += 1
        payload = {
            "symbol": symbol,
            "side": side,
            "quantity": quantity,
            "type": order_type,
            "duration": duration,
            "price": limit_price,
            "stop_price": stop_price,
            "tag": tag,
        }
        self._parent.calls.append(("orders.order", payload))
        if self._parent.next_submit_error is not None:
            err = self._parent.next_submit_error
            self._parent.next_submit_error = None
            raise err
        order_id = self._parent.next_order_id()
        self._parent.orders_by_id[order_id] = {
            "id": order_id,
            "class": "equity",
            "symbol": symbol,
            "side": side,
            "quantity": float(quantity),
            "type": str(order_type),
            "duration": str(duration),
            "price": limit_price,
            "stop_price": stop_price,
            "status": "open",
            "exec_quantity": 0.0,
            "avg_fill_price": 0.0,
            "tag": tag,
            "create_date": "2026-06-01T14:30:00Z",
        }
        return {"id": order_id, "status": "ok"}

    def order_option(
        self,
        stock_symbol,
        option_symbol,
        side,
        quantity,
        order_type="market",
        duration="day",
        limit_price=None,
        stop_price=None,
        tag=None,
    ):
        self._parent.submit_count += 1
        self._parent.calls.append(("orders.order_option", option_symbol))
        if self._parent.next_submit_error is not None:
            err = self._parent.next_submit_error
            self._parent.next_submit_error = None
            raise err
        order_id = self._parent.next_order_id()
        self._parent.orders_by_id[order_id] = {
            "id": order_id,
            "class": "option",
            "symbol": stock_symbol,
            "option_symbol": option_symbol,
            "side": side,
            "quantity": float(quantity),
            "type": str(order_type),
            "duration": str(duration),
            "price": limit_price,
            "stop_price": stop_price,
            "status": "open",
            "exec_quantity": 0.0,
            "avg_fill_price": 0.0,
            "tag": tag,
            "create_date": "2026-06-01T14:30:00Z",
        }
        return {"id": order_id, "status": "ok"}

    def advanced_order(self, duration, order_class, legs, tag=None):
        self._parent.submit_count += 1
        self._parent.calls.append(("orders.advanced_order", {"order_class": order_class, "legs": legs, "tag": tag}))
        if self._parent.next_submit_error is not None:
            err = self._parent.next_submit_error
            self._parent.next_submit_error = None
            raise err
        order_id = self._parent.next_order_id()
        self._parent.orders_by_id[order_id] = {
            "id": order_id,
            "class": order_class,
            "status": "open",
            "duration": duration,
            "tag": tag,
            "create_date": "2026-06-01T14:30:00Z",
        }
        return {"id": order_id, "status": "ok"}

    def multileg_order(self, symbol, order_type, duration, legs, price=None, tag=None):
        self._parent.submit_count += 1
        self._parent.calls.append(("orders.multileg_order", {"symbol": symbol, "order_type": order_type, "legs": legs}))
        order_id = self._parent.next_order_id()
        self._parent.orders_by_id[order_id] = {
            "id": order_id,
            "class": "multileg",
            "symbol": symbol,
            "type": order_type,
            "duration": duration,
            "price": price,
            "status": "open",
            "tag": tag,
            "create_date": "2026-06-01T14:30:00Z",
        }
        return {"id": order_id, "status": "ok"}

    def cancel(self, order_id):
        self._parent.cancel_count += 1
        self._parent.calls.append(("orders.cancel", order_id))
        if order_id in self._parent.orders_by_id:
            if self._parent.orders_by_id[order_id]["status"] not in ("filled", "canceled"):
                self._parent.orders_by_id[order_id]["status"] = "canceled"
        return {"id": order_id, "status": "ok"}

    def modify(self, order_id, limit_price=None, stop_price=None):
        self._parent.modify_count += 1
        self._parent.calls.append(
            ("orders.modify", {"order_id": order_id, "limit_price": limit_price, "stop_price": stop_price})
        )
        if order_id in self._parent.orders_by_id:
            if limit_price is not None:
                self._parent.orders_by_id[order_id]["price"] = limit_price
            if stop_price is not None:
                self._parent.orders_by_id[order_id]["stop_price"] = stop_price
        return {"id": order_id, "status": "ok"}

    def get_orders(self):
        self._parent.calls.append(("orders.get_orders", None))
        if not self._parent.orders_by_id:
            return pd.DataFrame()
        return pd.DataFrame(list(self._parent.orders_by_id.values()))

    def get_order(self, order_id):
        self._parent.calls.append(("orders.get_order", order_id))
        row = self._parent.orders_by_id.get(order_id)
        return pd.DataFrame([row]) if row is not None else pd.DataFrame()


class _FakeTradierSDK:
    def __init__(self):
        self.calls: list[tuple[str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self._seq = 1000
        self.orders_by_id: dict[int, dict[str, Any]] = {}
        self.balance_df = pd.DataFrame([{"total_cash": 20000.0, "total_equity": 25000.0}])
        self.positions_df = pd.DataFrame()
        self.next_submit_error: Exception | None = None
        self.auth_error: Exception | None = None
        self.account = _FakeTradierAccount(self)
        self.orders = _FakeTradierOrders(self)

    def next_order_id(self) -> int:
        self._seq += 1
        return self._seq


class _FakeTradierDataSource:
    SOURCE = "Tradier"
    is_backtesting_mode = False

    def __init__(self):
        self.tradier = None

    def get_datetime(self):
        from datetime import datetime, timezone

        return datetime(2026, 6, 1, 14, 30, tzinfo=timezone.utc)


class TradierConformanceAdapter:
    name = "tradier"
    broker_cls = Tradier
    strategy_name = "conformance-tradier"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = False
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("SPY", asset_type=Asset.AssetType.STOCK)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeTradierSDK()
        data_source = _FakeTradierDataSource()
        broker = Tradier(
            account_number="VA00000001",
            access_token="synthetic-tradier-token",
            paper=True,
            connect_stream=False,
            data_source=data_source,
        )
        broker.tradier = transport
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
        kwargs: dict[str, Any] = {"order_type": order_type, "time_in_force": "day"}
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
            ),
            Order(
                self.strategy_name,
                Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=505, right="CALL"),
                1,
                side=Order.OrderSide.SELL_TO_OPEN,
                order_type=Order.OrderType.LIMIT,
            ),
        ]
        return legs, {"is_multileg": True, "order_type": "debit", "duration": "day", "price": 1.25}

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            self.primary_asset(),
            1,
            side="sell",
            trail_percent=2.0,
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
        ctx.transport.balance_df = pd.DataFrame(
            [{"total_cash": cash, "total_equity": cash + long_val - short_val}]
        )
        rows = [{"symbol": "SPY", "quantity": float(long_qty)}]
        if short_qty is not None:
            rows.append({"symbol": "QQQ", "quantity": -float(abs(short_qty))})
        ctx.transport.positions_df = pd.DataFrame(rows)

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
        drain_broker_stream(ctx.broker)
        wire_status = "partially_filled" if status == "partial_fill" else "filled"
        row = ctx.transport.orders_by_id[order.identifier]
        row["status"] = wire_status
        row["exec_quantity"] = float(cumulative_qty)
        row["avg_fill_price"] = float(avg_fill_price)
        ctx.broker.do_polling()
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        row = ctx.transport.orders_by_id[order.identifier]
        row["status"] = "filled" if terminal_status == "filled" else "canceled"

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
        ctx.transport.next_submit_error = TimeoutError("simulated tradier write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        numeric_id = 998877
        ctx.transport.orders_by_id[numeric_id] = {
            "id": numeric_id,
            "class": "equity",
            "symbol": "MSFT",
            "side": "buy",
            "quantity": 5.0,
            "type": "market",
            "duration": "day",
            "status": "filled",
            "exec_quantity": 5.0,
            "avg_fill_price": 410.0,
            "tag": foreign_strategy,
            "create_date": "2026-06-01T14:35:00Z",
        }
        return Order(
            foreign_strategy,
            Asset("MSFT"),
            5,
            side="buy",
            identifier=numeric_id,
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.auth_error = TradierApiError("HTTP 401 Unauthorized")
            with pytest.raises((ValueError, TradierApiError, LumibotBrokerAPIError)):
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
        finally:
            self.cleanup(ctx)
