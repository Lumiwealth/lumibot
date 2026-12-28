"""Conformance adapter for LumiBot's Kalshi prediction-market broker."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.kalshi import Kalshi
from lumibot.entities import Asset, Order
from lumibot.tools.kalshi_client import KalshiAPIError
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeKalshiClient:
    """In-memory fake matching Kalshi REST v2 prediction-market wire schemas."""

    def __init__(self):
        self.is_demo = True
        self.base_url = "https://external-api.demo.kalshi.co"
        self.read_base_url = "https://external-api-read.demo.kalshi.co"
        self.api_key_id = "conformance-kalshi-key-id"
        self.calls: list[tuple[str, str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self._seq = 3000
        self._ts = 1_780_000_000_000
        self.cash_dollars = Decimal("15000.50")
        self.portfolio_cents = 0
        self.markets: dict[str, dict[str, Any]] = {
            "KXTEST-26DEC-T50": {
                "ticker": "KXTEST-26DEC-T50",
                "status": "active",
                "title": "Synthetic Test Market",
                "yes_sub_title": "Yes",
                "no_sub_title": "No",
                "price_ranges": [{"start": "0.01", "end": "0.99", "step": "0.01"}],
                "last_price_dollars": "0.45",
                "volume_fp": "100.00",
            }
        }
        self.positions_rows: list[dict[str, Any]] = []
        self.orders: dict[str, dict[str, Any]] = {}
        self.fills: list[dict[str, Any]] = []
        self.next_submit_error: Exception | None = None
        self.auth_error: Exception | None = None

    def _next_iso(self) -> str:
        self._ts += 1000
        return datetime.fromtimestamp(self._ts / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")

    def close(self):
        return None

    def request(self, method: str, path: str, *, params=None, json=None, authenticated: bool = True):
        self.calls.append((method, path, {"params": params, "json": json, "authenticated": authenticated}))
        if self.auth_error is not None:
            raise self.auth_error

        if method == "GET" and path == "/portfolio/balance":
            return {
                "balance_dollars": f"{self.cash_dollars:.2f}",
                "balance": int(self.cash_dollars * 100),
                "portfolio_value": self.portfolio_cents,
                "updated_ts": self._ts,
            }

        if method == "GET" and path.startswith("/markets/"):
            ticker = path.split("/markets/", 1)[1]
            market = self.markets.get(ticker)
            if market is None:
                raise KalshiAPIError(f"Market {ticker} not found", status_code=404)
            return {"market": dict(market)}

        if method == "POST" and path == "/portfolio/events/orders":
            self.submit_count += 1
            if self.next_submit_error is not None:
                err = self.next_submit_error
                self.next_submit_error = None
                raise err
            self._seq += 1
            oid = f"kalshi-ord-{self._seq}"
            now_iso = self._next_iso()
            count = Decimal(str(json["count"]))
            price = Decimal(str(json["price"]))
            row = {
                "order_id": oid,
                "client_order_id": json.get("client_order_id"),
                "ticker": json["ticker"],
                "book_side": json["side"],
                "yes_price_dollars": f"{price:.4f}",
                "initial_count_fp": f"{count:.2f}",
                "fill_count_fp": "0.00",
                "remaining_count_fp": f"{count:.2f}",
                "status": "resting",
                "created_time": now_iso,
                "last_update_time": now_iso,
            }
            self.orders[oid] = row
            return {"order_id": oid, "ts_ms": self._ts}

        if method == "DELETE" and path.startswith("/portfolio/events/orders/"):
            self.cancel_count += 1
            oid = path.rsplit("/", 1)[-1]
            row = self.orders.get(oid)
            if row is not None and row["status"] == "resting":
                row["status"] = "canceled"
                row["remaining_count_fp"] = "0.00"
                row["last_update_time"] = self._next_iso()
            return {"order_id": oid, "ts_ms": self._ts}

        if method == "POST" and path.endswith("/amend"):
            self.modify_count += 1
            oid = path.split("/portfolio/events/orders/", 1)[1].rsplit("/amend", 1)[0]
            row = self.orders[oid]
            new_total = Decimal(str(json["count"]))
            filled = Decimal(str(row["fill_count_fp"]))
            row["yes_price_dollars"] = f"{Decimal(str(json['price'])):.4f}"
            row["remaining_count_fp"] = f"{max(Decimal(0), new_total - filled):.2f}"
            row["client_order_id"] = json["updated_client_order_id"]
            row["last_update_time"] = self._next_iso()
            return {"order_id": oid, "ts_ms": self._ts}

        if method == "GET" and path.startswith("/portfolio/orders/"):
            oid = path.split("/portfolio/orders/", 1)[1]
            row = self.orders.get(oid)
            if row is None:
                raise KalshiAPIError("Order not found", status_code=404)
            return {"order": dict(row)}

        raise AssertionError(f"Unexpected Kalshi request: {method} {path}")

    def pages(self, path: str, key: str, *, params=None):
        self.calls.append(("PAGES", path, dict(params or {})))
        if self.auth_error is not None:
            raise self.auth_error
        if path == "/portfolio/positions":
            return [dict(r) for r in self.positions_rows]
        if path == "/portfolio/orders":
            return [dict(r) for r in self.orders.values()]
        if path == "/historical/orders":
            return []
        if path == "/portfolio/fills":
            oid = (params or {}).get("order_id")
            return [dict(f) for f in self.fills if oid is None or str(f["order_id"]) == str(oid)]
        if path == "/historical/fills":
            return []
        raise AssertionError(f"Unexpected Kalshi pages path: {path}")


class KalshiConformanceAdapter:
    name = "kalshi"
    broker_cls = Kalshi
    strategy_name = "conformance-kalshi"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = False
    supports_short_positions = False

    def primary_asset(self) -> Asset:
        return Asset("KXTEST-26DEC-T50", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes", precision="0.01")

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeKalshiClient()
        broker = Kalshi(client=transport, connect_stream=False, polling_interval=30)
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
        ctx.broker.close()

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
        kwargs: dict[str, Any] = {"order_type": order_type, "time_in_force": "gtc"}
        if order_class is not None:
            kwargs["order_class"] = order_class
        if limit_price is not None:
            # Prediction prices lie strictly in (0, 1) on the 0.01 grid.
            px = limit_price if 0 < limit_price < 1 else 0.45
            kwargs["limit_price"] = round(px, 2)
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
        return Order(self.strategy_name, self.primary_asset(), Decimal(str(quantity)), side=side, **kwargs)

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]] | None:
        return None

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            self.primary_asset(),
            1,
            side="buy",
            order_type=Order.OrderType.STOP,
            stop_price=0.50,
        )

    def seed_balances_and_positions(
        self,
        ctx: ConformanceContext,
        *,
        cash: float,
        long_qty: float,
        short_qty: float | None,
    ) -> None:
        ctx.transport.cash_dollars = Decimal(f"{cash:.2f}")
        ctx.transport.portfolio_cents = int(round(long_qty * 45))
        ctx.broker._invalidate_balance()
        ctx.transport.positions_rows = [
            {
                "ticker": "KXTEST-26DEC-T50",
                "position_fp": f"{long_qty:.2f}",
                "market_exposure_dollars": f"{long_qty * 0.45:.2f}",
            }
        ]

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
        prior_fills = [f for f in ctx.transport.fills if f["order_id"] == oid]
        prior_qty = sum(Decimal(str(f["count_fp"])) for f in prior_fills)
        prior_notional = sum(Decimal(str(f["count_fp"])) * Decimal(str(f["yes_price_dollars"])) for f in prior_fills)
        target_qty = Decimal(str(cumulative_qty))
        delta_qty = target_qty - prior_qty
        if delta_qty > 0:
            delta_price = (target_qty * Decimal(str(avg_fill_price)) - prior_notional) / delta_qty
            ctx.transport.fills.append(
                {
                    "fill_id": f"fill-{len(ctx.transport.fills) + 1}",
                    "order_id": oid,
                    "ticker": row["ticker"],
                    "count_fp": f"{delta_qty:.2f}",
                    "yes_price_dollars": f"{delta_price:.4f}",
                    "fee_cost": "0.00",
                }
            )
        initial = Decimal(str(row["initial_count_fp"]))
        remaining = max(Decimal("0.00"), initial - target_qty)
        row["fill_count_fp"] = f"{target_qty:.2f}"
        row["remaining_count_fp"] = f"{remaining:.2f}"
        row["status"] = "resting" if status == "partial_fill" else "executed"
        row["last_update_time"] = ctx.transport._next_iso()
        ctx.broker._pull_order(oid, ctx.strategy_name)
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
        row["status"] = "executed" if terminal_status == "filled" else "canceled"
        row["remaining_count_fp"] = "0.00"
        row["last_update_time"] = ctx.transport._next_iso()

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
        ctx.transport.next_submit_error = KalshiAPIError("simulated kalshi timeout", status_code=504)

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        fid = "kalshi-foreign-999"
        now_iso = ctx.transport._next_iso()
        ctx.transport.orders[fid] = {
            "order_id": fid,
            "client_order_id": foreign_id,
            "ticker": "KXTEST-26DEC-T50",
            "book_side": "bid",
            "yes_price_dollars": "0.4000",
            "initial_count_fp": "5.00",
            "fill_count_fp": "0.00",
            "remaining_count_fp": "5.00",
            "status": "resting",
            "created_time": now_iso,
            "last_update_time": now_iso,
        }
        return Order(
            foreign_strategy,
            self.primary_asset(),
            Decimal("5"),
            side="buy",
            limit_price=0.40,
            identifier=fid,
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.auth_error = KalshiAPIError("Unauthorized", status_code=401)
            with pytest.raises(KalshiAPIError):
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
        finally:
            self.cleanup(ctx)
