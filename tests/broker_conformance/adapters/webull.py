"""Conformance adapter for LumiBot's Webull broker."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from typing import Any

import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.webull import Webull
from lumibot.entities import Asset, Order
from lumibot.tools.webull_helpers import WebullAPIError
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


def _reply(data: Any):
    return SimpleNamespace(json=lambda: data, raise_for_status=lambda: None)


class _FakeWebullAccountV2:
    def __init__(self, parent: _FakeWebullClient):
        self._parent = parent

    def get_account_list(self):
        self._parent.calls.append(("get_account_list", None))
        if self._parent.auth_error is not None:
            raise self._parent.auth_error
        return _reply([{"account_id": self._parent.account_id, "account_class": "EQUITY"}])

    def get_account_balance(self, account_id):
        self._parent.calls.append(("get_account_balance", account_id))
        if self._parent.auth_error is not None:
            raise self._parent.auth_error
        return _reply(dict(self._parent.balance_payload))

    def get_account_position(self, account_id):
        self._parent.calls.append(("get_account_position", account_id))
        if self._parent.auth_error is not None:
            raise self._parent.auth_error
        return _reply(list(self._parent.positions_payload))


class _FakeWebullOrderV3:
    def __init__(self, parent: _FakeWebullClient):
        self._parent = parent

    def place_order(self, account_id, rows, **kwargs):
        self._parent.submit_count += 1
        self._parent.calls.append(("place_order", (account_id, rows, kwargs)))
        if self._parent.next_submit_error is not None:
            err = self._parent.next_submit_error
            self._parent.next_submit_error = None
            raise err
        first = rows[0]
        client_id = first["client_order_id"]
        broker_id = f"wb-{self._parent.submit_count}"
        for row in rows:
            stored = {
                **row,
                "order_id": broker_id,
                "total_quantity": row.get("quantity", "1"),
                "status": "WORKING",
                "filled_quantity": "0",
            }
            self._parent.orders[row["client_order_id"]] = stored
        return _reply({"client_order_id": client_id, "order_id": broker_id})

    def cancel_order(self, account_id, client_order_id):
        self._parent.cancel_count += 1
        self._parent.calls.append(("cancel_order", (account_id, client_order_id)))
        row = self._parent.orders.get(client_order_id)
        if row is not None and row["status"] not in ("FILLED", "CANCELLED"):
            row["status"] = "CANCELLED"
        return _reply({})

    def replace_order(self, account_id, rows):
        self._parent.modify_count += 1
        self._parent.calls.append(("replace_order", (account_id, rows)))
        for mod in rows:
            cid = mod["client_order_id"]
            if cid in self._parent.orders:
                if "limit_price" in mod:
                    self._parent.orders[cid]["limit_price"] = mod["limit_price"]
                if "stop_price" in mod:
                    self._parent.orders[cid]["stop_price"] = mod["stop_price"]
                if "quantity" in mod:
                    self._parent.orders[cid]["total_quantity"] = mod["quantity"]
        return _reply({"order_id": f"wb-mod-{self._parent.modify_count}"})

    def get_order_detail(self, account_id, client_order_id):
        self._parent.calls.append(("get_order_detail", (account_id, client_order_id)))
        row = self._parent.orders.get(client_order_id)
        if row is None:
            return _reply({"orders": []})
        return _reply({"combo_type": "NORMAL", "client_order_id": client_order_id, "orders": [dict(row)]})

    def list_order_open(self, account_id, **kwargs):
        self._parent.calls.append(("list_order_open", account_id))
        groups = [
            {"combo_type": "NORMAL", "client_order_id": cid, "orders": [dict(row)]}
            for cid, row in self._parent.orders.items()
        ]
        return _reply({"data": groups})

    def list_order_history(self, account_id, **kwargs):
        self._parent.calls.append(("list_order_history", account_id))
        return _reply({"data": []})


class _FakeWebullClient:
    def __init__(self, account_id: str = "sandbox-conformance"):
        self.account_id = account_id
        self.calls: list[tuple[str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self.orders: dict[str, dict[str, Any]] = {}
        self.balance_payload: dict[str, Any] = {
            "total_asset_currency": "USD",
            "total_cash_balance": "15000.00",
            "total_market_value": "5000.00",
            "total_net_liquidation_value": "20000.00",
            "account_currency_assets": [{"currency": "USD", "buying_power": "30000.00"}],
        }
        self.positions_payload: list[dict[str, Any]] = []
        self.next_submit_error: Exception | None = None
        self.auth_error: Exception | None = None
        self.account_v2 = _FakeWebullAccountV2(self)
        self.order_v3 = _FakeWebullOrderV3(self)


class WebullConformanceAdapter:
    name = "webull"
    broker_cls = Webull
    strategy_name = "conformance-webull"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = False
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("SPY", asset_type=Asset.AssetType.STOCK)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeWebullClient()
        broker = Webull(
            {"ACCOUNT_ID": transport.account_id, "PAPER": True},
            trading_client=transport,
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
        if trail_price is not None:
            kwargs["trail_price"] = trail_price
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
                order_type=Order.OrderType.MARKET,
            ),
            Order(
                self.strategy_name,
                Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=505, right="CALL"),
                1,
                side=Order.OrderSide.SELL_TO_OPEN,
                order_type=Order.OrderType.MARKET,
            ),
        ]
        return legs, {"is_multileg": True, "order_type": "debit", "duration": "day", "price": "1.25"}

    def make_unsupported_order(self) -> Order:
        # Webull does not support native bracket orders on futures or event contracts.
        return Order(
            self.strategy_name,
            Asset("MESZ7", asset_type=Asset.AssetType.FUTURE),
            1,
            side="buy",
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=5100.0,
            secondary_stop_price=4900.0,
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
        ctx.transport.balance_payload = {
            "total_asset_currency": "USD",
            "total_cash_balance": f"{cash:.2f}",
            "total_market_value": f"{net_positions:.2f}",
            "total_net_liquidation_value": f"{cash + net_positions:.2f}",
            "account_currency_assets": [{"currency": "USD", "buying_power": f"{cash * 2:.2f}"}],
        }
        rows = [{"symbol": "SPY", "instrument_type": "EQUITY", "quantity": str(long_qty)}]
        if short_qty is not None:
            rows.append({"symbol": "QQQ", "instrument_type": "EQUITY", "quantity": str(-abs(short_qty))})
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
        row["filled_quantity"] = str(cumulative_qty)
        row["filled_price"] = str(avg_fill_price)
        ctx.broker._refresh_tracked_order(order)
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        row = ctx.transport.orders[str(order.identifier)]
        row["status"] = "FILLED" if terminal_status == "filled" else "CANCELLED"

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
        ctx.transport.next_submit_error = TimeoutError("simulated webull write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        ctx.transport.orders[foreign_id] = {
            "client_order_id": foreign_id,
            "order_id": "wb-foreign-1",
            "symbol": "MSFT",
            "instrument_type": "EQUITY",
            "side": "BUY",
            "total_quantity": "5",
            "order_type": "MARKET",
            "time_in_force": "DAY",
            "status": "FILLED",
            "filled_quantity": "5",
            "filled_price": "410.00",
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
        with pytest.raises(ValueError, match="ACCOUNT_ID"):
            Webull({}, connect_stream=False, start_orders_thread=False)

        ctx = self.create_context(monkeypatch)
        try:
            class _Unauthorized(Exception):
                def get_http_status(self):
                    return 401

            ctx.transport.auth_error = _Unauthorized("unauthorized")
            with pytest.raises(WebullAPIError):
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
        finally:
            self.cleanup(ctx)
