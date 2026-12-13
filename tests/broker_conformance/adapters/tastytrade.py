"""Conformance adapter for LumiBot's Tastytrade broker."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.tastytrade import Tastytrade
from lumibot.entities import Asset, Order
from lumibot.tools.tastytrade_helpers import TastytradeClient, TastytradeError
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeTastytradeTransport:
    """In-memory fake of tastytrade's REST API matching the real wire envelope."""

    def __init__(self, account_number: str = "5WT-CONFORMANCE"):
        self.account_number = account_number
        self.sandbox = True
        self.host = "https://api.cert.tastyworks.com"
        self.streamer_url = "wss://streamer.cert.tastyworks.com"
        self.calls: list[tuple[str, str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self._next_order_num = 1000
        self.orders: dict[str, dict[str, Any]] = {}
        self.complex_orders: dict[str, dict[str, Any]] = {}
        self.oco_siblings: dict[str, str] = {}
        self.next_replace_id: str | None = None
        self.next_submit_error: Exception | None = None
        self.next_cancel_error: Exception | None = None
        self.next_read_errors: list[Exception] = []
        self.auth_error: Exception | None = None
        self.balance_payload: dict[str, Any] = {
            "currency": "USD",
            "cash-balance": "15000.00",
            "net-liquidating-value": "20000.00",
        }
        self.positions_payload: list[dict[str, Any]] = []
        self.option_chains: dict[str, list[dict[str, Any]]] = {
            "SPY": [
                {
                    "root-symbol": "SPY",
                    "shares-per-contract": 100,
                    "expirations": [
                        {
                            "expiration-date": "2027-01-15",
                            "strikes": [
                                {
                                    "strike-price": "500.0",
                                    "call": "SPY   270115C00500000",
                                    "call-streamer-symbol": ".SPY270115C500",
                                    "put": "SPY   270115P00500000",
                                    "put-streamer-symbol": ".SPY270115P500",
                                },
                                {
                                    "strike-price": "505.0",
                                    "call": "SPY   270115C00505000",
                                    "call-streamer-symbol": ".SPY270115C505",
                                    "put": "SPY   270115P00505000",
                                    "put-streamer-symbol": ".SPY270115P505",
                                },
                            ],
                        }
                    ],
                }
            ]
        }

    def _alloc_id(self) -> str:
        self._next_order_num += 1
        return str(self._next_order_num)

    def _store_order(
        self,
        body: dict[str, Any],
        *,
        order_id: str | None = None,
        complex_id: str | None = None,
        status: str = "Live",
    ) -> dict[str, Any]:
        oid = str(order_id or self._alloc_id())
        legs = []
        for leg in body.get("legs") or ():
            legs.append({
                **leg,
                "remaining-quantity": leg["quantity"],
                "fills": [],
            })
        row: dict[str, Any] = {
            "id": oid,
            "account-number": self.account_number,
            "time-in-force": body.get("time-in-force", "Day"),
            "order-type": body.get("order-type", "Limit"),
            "status": status,
            "cancellable": status not in ("Filled", "Cancelled", "Replaced", "Rejected", "Expired"),
            "legs": legs,
            "external-identifier": body.get("external-identifier"),
        }
        if "price" in body:
            row["price"] = str(body["price"])
            row["price-effect"] = body.get("price-effect", "Debit")
        if "stop-trigger" in body:
            row["stop-trigger"] = str(body["stop-trigger"])
        if "gtc-date" in body:
            row["gtc-date"] = body["gtc-date"]
        if complex_id is not None:
            row["complex-order-id"] = complex_id
        self.orders[oid] = row
        return dict(row)

    def request_paginated(self, path: str, params: dict[str, Any] | None = None, **kwargs: Any) -> list[dict[str, Any]]:
        data = self.request("GET", path, params=params)
        return list(data.get("items") or []) if isinstance(data, dict) else list(data)

    def request(self, method: str, path: str, body: Any = None, params: dict[str, Any] | None = None) -> Any:
        verb = method.upper()
        self.calls.append((verb, path, body))
        if self.auth_error is not None:
            raise self.auth_error
        if verb == "GET" and self.next_read_errors:
            err = self.next_read_errors.pop(0)
            raise err

        prefix = f"/accounts/{self.account_number}"

        if verb == "GET" and path == "/customers/me/accounts":
            return {"items": [{"account": {"account-number": self.account_number, "is-closed": False}}]}

        if verb == "GET" and path.startswith("/option-chains/") and path.endswith("/nested"):
            sym = path.split("/")[2].upper()
            return {"items": list(self.option_chains.get(sym, []))}

        if verb == "GET" and path == prefix + "/balances":
            return dict(self.balance_payload)

        if verb == "GET" and path == prefix + "/positions":
            return {"items": [dict(r) for r in self.positions_payload]}

        if verb == "GET" and path == prefix + "/orders/live":
            return {"items": [dict(r) for r in self.orders.values()]}

        if verb == "GET" and path.startswith(prefix + "/orders/"):
            oid = path.rsplit("/", 1)[-1]
            row = self.orders.get(oid)
            if row is None:
                raise TastytradeError(404, "order-not-found")
            return dict(row)

        if verb == "POST" and path == prefix + "/orders":
            self.submit_count += 1
            if self.next_submit_error is not None:
                err = self.next_submit_error
                self.next_submit_error = None
                raise err
            row = self._store_order(body)
            return {"order": row}

        if verb == "POST" and path == prefix + "/complex-orders":
            self.submit_count += 1
            if self.next_submit_error is not None:
                err = self.next_submit_error
                self.next_submit_error = None
                raise err
            complex_id = self._alloc_id()
            group_type = body["type"]
            trigger_row = None
            if body.get("trigger-order"):
                trigger_row = self._store_order(body["trigger-order"], complex_id=complex_id, status="Live")
            child_status = "Contingent" if trigger_row is not None else "Live"
            child_rows = [
                self._store_order(child_body, complex_id=complex_id, status=child_status)
                for child_body in body.get("orders") or ()
            ]
            if group_type in ("OCO", "OTOCO") and len(child_rows) == 2:
                self.oco_siblings[child_rows[0]["id"]] = child_rows[1]["id"]
                self.oco_siblings[child_rows[1]["id"]] = child_rows[0]["id"]
            complex_obj: dict[str, Any] = {
                "id": complex_id,
                "account-number": self.account_number,
                "type": group_type,
                "orders": child_rows,
            }
            if trigger_row is not None:
                complex_obj["trigger-order"] = trigger_row
            self.complex_orders[complex_id] = complex_obj
            return {"complex-order": complex_obj}

        if verb == "PUT" and path.startswith(prefix + "/orders/"):
            self.modify_count += 1
            old_id = path.rsplit("/", 1)[-1]
            old_row = self.orders.get(old_id)
            if old_row is None:
                raise TastytradeError(404, "order-not-found")
            new_id = self.next_replace_id or self._alloc_id()
            self.next_replace_id = None
            new_row = self._store_order(body, order_id=new_id, status="Live")
            new_row["replaces-order-id"] = old_id
            old_row["status"] = "Replaced"
            old_row["cancellable"] = False
            old_row["replacing-order-id"] = new_id
            self.orders[new_id] = new_row
            return {"order": dict(new_row)}

        if verb == "DELETE" and path.startswith(prefix + "/orders/"):
            self.cancel_count += 1
            if self.next_cancel_error is not None:
                err = self.next_cancel_error
                self.next_cancel_error = None
                raise err
            oid = path.rsplit("/", 1)[-1]
            row = self.orders.get(oid)
            if row is None:
                raise TastytradeError(404, "order-not-found")
            if row["status"] in ("Filled", "Cancelled", "Canceled", "Replaced", "Rejected", "Expired"):
                raise TastytradeError(422, "order-not-cancellable")
            row["status"] = "Cancelled"
            row["cancellable"] = False
            return {"order": dict(row)}

        if verb == "DELETE" and path.startswith(prefix + "/complex-orders/"):
            self.cancel_count += 1
            if self.next_cancel_error is not None:
                err = self.next_cancel_error
                self.next_cancel_error = None
                raise err
            cid = path.rsplit("/", 1)[-1]
            group = self.complex_orders.get(cid)
            if group is None:
                raise TastytradeError(404, "complex-order-not-found")
            trig = group.get("trigger-order")
            if trig and trig["id"] in self.orders and self.orders[trig["id"]]["status"] not in ("Filled", "Cancelled"):
                self.orders[trig["id"]]["status"] = "Cancelled"
            for child in group.get("orders") or ():
                if child["id"] in self.orders and self.orders[child["id"]]["status"] not in ("Filled", "Cancelled"):
                    self.orders[child["id"]]["status"] = "Cancelled"
            return {"complex-order": dict(group)}

        raise AssertionError(f"Unhandled fake tastytrade route: {verb} {path}")


class TastytradeConformanceAdapter:
    name = "tastytrade"
    broker_cls = Tastytrade
    strategy_name = "conformance-tastytrade"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = True
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("SPY", asset_type=Asset.AssetType.STOCK)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeTastytradeTransport()
        broker = Tastytrade(
            {"ACCOUNT_NUMBER": transport.account_number, "IS_SANDBOX": True},
            trading_client=transport,
            connect_stream=False,
            start_orders_thread=False,
            enable_account_stream=False,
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
                limit_price=2.0,
            ),
            Order(
                self.strategy_name,
                Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=505, right="CALL"),
                1,
                side=Order.OrderSide.SELL_TO_OPEN,
                order_type=Order.OrderType.LIMIT,
                limit_price=0.75,
            ),
        ]
        return legs, {"is_multileg": True, "order_type": "debit", "duration": "day", "price": "1.25"}

    def make_unsupported_order(self) -> Order:
        # Crypto API trading is retired on tastytrade; must be refused with zero wire calls.
        return Order(
            self.strategy_name,
            Asset("BTC", asset_type=Asset.AssetType.CRYPTO),
            1,
            side="buy",
            quote=self.quote_asset,
            order_type=Order.OrderType.LIMIT,
            limit_price=50000.0,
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
            "currency": "USD",
            "cash-balance": f"{cash:.2f}",
            "net-liquidating-value": f"{cash + net_positions:.2f}",
        }
        rows = [
            {
                "symbol": "SPY",
                "instrument-type": "Equity",
                "quantity": str(abs(long_qty)),
                "quantity-direction": "Long",
            }
        ]
        if short_qty is not None:
            rows.append({
                "symbol": "QQQ",
                "instrument-type": "Equity",
                "quantity": str(abs(short_qty)),
                "quantity-direction": "Short",
            })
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
        oid = str(order.identifier)
        row = ctx.transport.orders[oid]
        leg = row["legs"][0]
        prev_filled = sum((Decimal(str(f["quantity"])) for f in leg["fills"]), Decimal(0))
        prev_val = sum(
            (Decimal(str(f["quantity"])) * Decimal(str(f["fill-price"])) for f in leg["fills"]),
            Decimal(0),
        )
        cum_dec = Decimal(str(cumulative_qty))
        avg_dec = Decimal(str(avg_fill_price))
        delta_qty = cum_dec - prev_filled
        if delta_qty > 0:
            delta_val = cum_dec * avg_dec - prev_val
            delta_px = delta_val / delta_qty
            leg["fills"].append({"quantity": format(delta_qty, "f"), "fill-price": format(delta_px, "f")})
        total_qty = Decimal(str(leg["quantity"]))
        leg["remaining-quantity"] = format(max(Decimal(0), total_qty - cum_dec), "f")
        row["status"] = "Filled" if status == "fill" else "Live"
        if status == "fill":
            row["cancellable"] = False
            # If this order is a complex bracket/OTO trigger, activate its contingent children!
            cid = row.get("complex-order-id")
            if cid and cid in ctx.transport.complex_orders:
                group = ctx.transport.complex_orders[cid]
                if group.get("trigger-order") and str(group["trigger-order"]["id"]) == oid:
                    for ch in group.get("orders") or ():
                        cid_str = ch["id"]
                        if cid_str in ctx.transport.orders and ctx.transport.orders[cid_str]["status"] == "Contingent":
                            ctx.transport.orders[cid_str]["status"] = "Live"
                            ctx.transport.orders[cid_str]["cancellable"] = True
            # If this order is an OCO sibling, cancel the other sibling automatically!
            sibling_id = ctx.transport.oco_siblings.get(oid)
            if sibling_id and sibling_id in ctx.transport.orders:
                sib = ctx.transport.orders[sibling_id]
                if sib["status"] not in ("Filled", "Cancelled"):
                    sib["status"] = "Cancelled"
                    sib["cancellable"] = False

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
        if terminal_status == "filled":
            row["status"] = "Filled"
            leg = row["legs"][0]
            if not leg["fills"]:
                leg["fills"] = [{"quantity": str(leg["quantity"]), "fill-price": row.get("price", "100.00")}]
            leg["remaining-quantity"] = "0"
        else:
            row["status"] = "Cancelled"
        row["cancellable"] = False

    def setup_replace_response(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        new_limit_price: float,
        new_identifier: str | None = None,
    ) -> None:
        if new_identifier is not None:
            ctx.transport.next_replace_id = str(new_identifier)

    def inject_ambiguous_submit_timeout(self, ctx: ConformanceContext) -> None:
        ctx.transport.next_submit_error = TastytradeError(0, "transport-error", uncertain=True)

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        numeric_id = "999001"
        ctx.transport.orders[numeric_id] = {
            "id": numeric_id,
            "account-number": ctx.transport.account_number,
            "time-in-force": "Day",
            "order-type": "Market",
            "status": "Filled",
            "cancellable": False,
            "external-identifier": foreign_id,
            "legs": [
                {
                    "symbol": "MSFT",
                    "instrument-type": "Equity",
                    "action": "Buy to Open",
                    "quantity": 5,
                    "remaining-quantity": 0,
                    "fills": [{"quantity": 5, "fill-price": "410.00"}],
                }
            ],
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
        with pytest.raises(ValueError, match="ACCOUNT_NUMBER"):
            Tastytrade({}, trading_client=object(), connect_stream=False, start_orders_thread=False)

        with pytest.raises(ValueError, match="CLIENT_SECRET"):
            TastytradeClient({"IS_SANDBOX": True})

        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.auth_error = TastytradeError(401, "unauthorized")
            with pytest.raises(TastytradeError, match="401"):
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
        finally:
            self.cleanup(ctx)
