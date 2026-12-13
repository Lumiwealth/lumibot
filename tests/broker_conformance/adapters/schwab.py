"""Conformance adapter for LumiBot's Schwab broker."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

import httpx

from lumibot.brokers.broker import Broker
from lumibot.brokers.schwab import Schwab
from lumibot.entities import Asset, Order
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream

_TRANSPORT_SPEC = importlib.util.spec_from_file_location(
    "conformance_schwab_transport",
    Path(__file__).resolve().parents[2] / "fixtures" / "schwab_lifecycle_transport.py",
)
_TRANSPORT_MOD = importlib.util.module_from_spec(_TRANSPORT_SPEC)
_TRANSPORT_SPEC.loader.exec_module(_TRANSPORT_MOD)


class _ExtendedSchwabTransport(_TRANSPORT_MOD.SchwabLifecycleTransport):
    """Extends SchwabLifecycleTransport with account balances, positions, and replace_order."""

    class Account:
        class Fields:
            POSITIONS = "positions"

    def __init__(self):
        super().__init__(max_requests=512)
        self.account_payload: dict[str, Any] = {
            "aggregatedBalance": {"currentLiquidationValue": 30000.0},
            "securitiesAccount": {
                "type": "MARGIN",
                "currentBalances": {"cashBalance": 20000.0, "liquidationValue": 30000.0},
                "positions": [],
            },
        }
        self.account_status_code = 200
        self.next_submit_exception: Exception | None = None
        self.next_replace_id: str | None = None
        self.replace_count = 0

    def place_order(self, account_hash, order_spec):
        if self.next_submit_exception is not None:
            exc = self.next_submit_exception
            self.next_submit_exception = None
            self._record("place_order", None, delivery="transport_exception")
            raise exc
        return super().place_order(account_hash, order_spec)

    def get_account(self, account_hash, *, fields=None):
        self._check_account(account_hash)
        call = self._record("get_account", status_code=self.account_status_code)
        body = self.account_payload if self.account_status_code == 200 else {"error": "unauthorized"}
        return self._deliver(call, None, "GET", None, self.account_status_code, body)

    def replace_order(self, account_hash, order_id, new_order_spec):
        self._check_account(account_hash)
        self.replace_count += 1
        new_id = self.next_replace_id or f"fixture-replaced-{self.replace_count}"
        self.next_replace_id = None
        spec = new_order_spec.build() if hasattr(new_order_spec, "build") else dict(new_order_spec)
        snapshot = dict(spec)
        snapshot.update(orderId=new_id, status="WORKING", filledQuantity=0)
        for leg in snapshot.get("orderLegCollection", []):
            leg["orderLegType"] = leg["instrument"]["assetType"]
        self._base[new_id] = snapshot
        self._latest[new_id] = dict(snapshot)
        if str(order_id) in self._latest and self._latest[str(order_id)] is not None:
            self._latest[str(order_id)]["status"] = "REPLACED"
        location = f"https://schwab-fixture.invalid/trader/v1/accounts/fixture-account/orders/{new_id}"
        call = self._record("replace_order", new_id, status_code=201)
        return self._deliver(call, None, "PUT", new_id, 201, None, location=location)


class SchwabConformanceAdapter:
    name = "schwab"
    broker_cls = Schwab
    strategy_name = "conformance-schwab"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = True
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("SPY", asset_type=Asset.AssetType.STOCK)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _ExtendedSchwabTransport()
        broker, queues = _TRANSPORT_MOD.data_only_schwab_broker(transport, name=self.strategy_name)
        # Skip wall-clock pacing sleeps against the in-memory conformance transport.
        monkeypatch.setattr(broker, "_schwab_pace", lambda *args, **kwargs: None)
        # Replace subscriber with CallbackRecorder so tests can drain events uniformly.
        recorder = CallbackRecorder(self.strategy_name)
        broker._subscribers = [recorder]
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

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]] | None:
        return None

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
        positions = [
            {
                "instrument": {"symbol": "SPY", "assetType": "EQUITY"},
                "longQuantity": float(long_qty),
                "shortQuantity": 0.0,
                "averagePrice": 100.0,
                "marketValue": long_val,
            }
        ]
        if short_qty is not None:
            positions.append(
                {
                    "instrument": {"symbol": "QQQ", "assetType": "EQUITY"},
                    "longQuantity": 0.0,
                    "shortQuantity": float(abs(short_qty)),
                    "averagePrice": 50.0,
                    "marketValue": -short_val,
                }
            )
        ctx.transport.account_payload = {
            "aggregatedBalance": {"currentLiquidationValue": cash + long_val - short_val},
            "securitiesAccount": {
                "type": "MARGIN",
                "currentBalances": {
                    "cashBalance": cash,
                    "liquidationValue": cash + long_val - short_val,
                },
                "positions": positions,
            },
        }
        ctx.broker._drop_account_snapshot()

    def count_submission_calls(self, ctx: ConformanceContext) -> int:
        return sum(1 for c in ctx.transport.calls if c["method"] == "place_order")

    def count_cancel_calls(self, ctx: ConformanceContext) -> int:
        return sum(1 for c in ctx.transport.calls if c["method"] == "cancel_order")

    def count_modify_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.replace_count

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
        wire_status = "PARTIALLY_FILLED" if status == "partial_fill" else "FILLED"
        ctx.transport.queue_order_reads(
            order.identifier,
            {
                "status": wire_status,
                "filledQuantity": cumulative_qty,
                "averagePrice": avg_fill_price,
            },
        )
        ctx.broker._reconcile_active_schwab_orders()
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        wire_status = "FILLED" if terminal_status == "filled" else "CANCELED"
        ctx.transport.queue_cancel_response(order.identifier, 400, "Order cannot be canceled in terminal state")
        ctx.transport.queue_order_reads(
            order.identifier,
            {
                "status": wire_status,
                "filledQuantity": float(order.quantity) if terminal_status == "filled" else 0.0,
                "averagePrice": float(order.limit_price or 100.0) if terminal_status == "filled" else 0.0,
            },
        )

    def setup_replace_response(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        new_limit_price: float,
        new_identifier: str | None = None,
    ) -> None:
        ctx.transport.next_replace_id = new_identifier or "fixture-schwab-replaced-1"

    def inject_ambiguous_submit_timeout(self, ctx: ConformanceContext) -> None:
        ctx.transport.next_submit_exception = httpx.ReadTimeout("simulated schwab write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        foreign_snapshot = {
            "orderId": foreign_id,
            "status": "FILLED",
            "filledQuantity": 5,
            "quantity": 5,
            "averagePrice": 410.0,
            "orderType": "MARKET",
            "orderStrategyType": "SINGLE",
            "duration": "DAY",
            "orderLegCollection": [
                {
                    "instruction": "BUY",
                    "quantity": 5,
                    "orderLegType": "EQUITY",
                    "instrument": {"symbol": "MSFT", "assetType": "EQUITY"},
                }
            ],
        }
        existing = [dict(v) for v in ctx.transport._latest.values() if v is not None]
        ctx.transport.queue_history_response([*existing, foreign_snapshot])
        return Order(
            foreign_strategy,
            Asset("MSFT"),
            5,
            side="buy",
            identifier=foreign_id,
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.account_status_code = 401
            ctx.broker._drop_account_snapshot()
            # Schwab returns None on failed balance read rather than fabricating fake zero/non-zero cash.
            assert ctx.broker._get_balances_at_broker(self.quote_asset, None) is None
            ctx.broker.schwab_authorization_error = True
            assert ctx.broker._get_balances_at_broker(self.quote_asset, None) is None
        finally:
            self.cleanup(ctx)
