"""Conformance adapter for LumiBot's ProjectX futures broker."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.projectx import ProjectX
from lumibot.entities import Asset, Order
from lumibot.tools.projectx_helpers import ProjectXOrderSubmissionError
from lumibot.trading_builtins import PollingStream
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeProjectXClient:
    """In-memory fake matching ProjectXClient REST payloads."""

    def __init__(self):
        self.calls: list[tuple[str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self._seq = 7000
        self.account_id = 4201
        self.cash_balance = 25000.0
        self.equity = 25000.0
        self.contracts = {
            "MES": "CON.F.US.MES.Z26",
            "MNQ": "CON.F.US.MNQ.Z26",
        }
        self.contract_to_symbol = {v: k for k, v in self.contracts.items()}
        self.positions_rows: list[dict[str, Any]] = []
        self.orders_by_id: dict[int, dict[str, Any]] = {}
        self.trades: list[dict[str, Any]] = []
        self.next_submit_error: Exception | None = None
        self.auth_error: Exception | None = None
        self.api = SimpleNamespace(trade_search=self._trade_search)

    def _trade_search(self, **kwargs):
        self.calls.append(("trade_search", dict(kwargs)))
        return {"success": True, "trades": [dict(t) for t in self.trades]}

    def get_preferred_account_id(self):
        self.calls.append(("get_preferred_account_id", None))
        if self.auth_error is not None:
            raise self.auth_error
        return self.account_id

    def get_account_balance(self, account_id):
        self.calls.append(("get_account_balance", account_id))
        if self.auth_error is not None:
            raise self.auth_error
        return {"cash": self.cash_balance, "equity": self.equity}

    def get_positions(self, account_id):
        self.calls.append(("get_positions", account_id))
        if self.auth_error is not None:
            raise self.auth_error
        return [dict(row) for row in self.positions_rows]

    def get_contract_tick_size(self, contract_id):
        self.calls.append(("get_contract_tick_size", contract_id))
        return 0.25

    def round_to_tick_size(self, price, tick_size):
        return round(float(price) / float(tick_size)) * float(tick_size)

    def get_contract_details(self, contract_id):
        self.calls.append(("get_contract_details", contract_id))
        symbol = self.contract_to_symbol.get(contract_id, "MES")
        return {"id": contract_id, "symbolId": symbol, "name": symbol, "tickSize": 0.25}

    def order_place(
        self,
        *,
        account_id,
        contract_id,
        type,  # noqa: A002
        side,
        size,
        limit_price=None,
        stop_price=None,
        custom_tag=None,
    ):
        self.submit_count += 1
        self.calls.append(
            (
                "order_place",
                {
                    "account_id": account_id,
                    "contract_id": contract_id,
                    "type": type,
                    "side": side,
                    "size": int(size),
                    "limit_price": limit_price,
                    "stop_price": stop_price,
                    "custom_tag": custom_tag,
                },
            )
        )
        if self.next_submit_error is not None:
            err = self.next_submit_error
            self.next_submit_error = None
            raise err
        self._seq += 1
        oid = self._seq
        now = datetime(2026, 6, 1, 14, 30, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        self.orders_by_id[oid] = {
            "id": oid,
            "accountId": account_id,
            "contractId": contract_id,
            "type": type,
            "side": side,
            "size": int(size),
            "filledSize": 0,
            "limitPrice": limit_price,
            "stopPrice": stop_price,
            "status": 1,  # Open
            "customTag": custom_tag,
            "creationTimestamp": now,
            "updateTimestamp": now,
        }
        return {"success": True, "orderId": oid, "errorCode": 0, "errorMessage": None}

    def order_cancel(self, account_id, order_id):
        self.cancel_count += 1
        self.calls.append(("order_cancel", (account_id, order_id)))
        row = self.orders_by_id.get(int(order_id))
        if row is not None and row["status"] not in (2, 3):
            row["status"] = 3
        return {"success": True}

    def order_modify(self, *, account_id, order_id, size, limit_price=None, stop_price=None):
        self.modify_count += 1
        self.calls.append(
            ("order_modify", {"account_id": account_id, "order_id": order_id, "size": size, "limit_price": limit_price, "stop_price": stop_price})
        )
        row = self.orders_by_id.get(int(order_id))
        if row is not None:
            row["size"] = int(size)
            if limit_price is not None:
                row["limitPrice"] = limit_price
            if stop_price is not None:
                row["stopPrice"] = stop_price
        return {"success": True}

    def order_search(self, *, account_id, start_datetime, end_datetime):
        self.calls.append(("order_search", (account_id, start_datetime, end_datetime)))
        if self.auth_error is not None:
            raise self.auth_error
        return {"success": True, "orders": [dict(r) for r in self.orders_by_id.values()]}

    def search_open_orders(self, account_id):
        self.calls.append(("search_open_orders", account_id))
        return [dict(r) for r in self.orders_by_id.values() if r.get("status") in (1, 6, 7)]


class ProjectXConformanceAdapter:
    name = "projectx"
    broker_cls = ProjectX
    strategy_name = "conformance-projectx"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = False
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("MES", asset_type=Asset.AssetType.FUTURE)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeProjectXClient()

        class _FakeProjectXData:
            def __init__(self, client):
                self.client = client
                self._timestep = "minute"

            def get_datetime(self):
                return datetime.now(timezone.utc)

            def _get_contract_id_from_asset(self, asset):
                return self.client.contracts.get(asset.symbol, f"CON.F.US.{asset.symbol}.Z26")

        fake_ds = _FakeProjectXData(transport)
        monkeypatch.setattr("lumibot.brokers.projectx.ProjectXClient", lambda config: transport)
        config = {
            "firm": "demo",
            "api_key": "synthetic-projectx-key",
            "username": "synthetic-user",
            "base_url": "https://api.demo.projectx.test",
            "streaming_base_url": "https://rtc.demo.projectx.test",
        }
        broker = ProjectX(config=config, data_source=fake_ds, connect_stream=False)
        broker.account_id = transport.account_id
        broker._strategy_name = self.strategy_name
        broker._asset_cache["CON.F.US.MES.Z26"] = Asset("MES", asset_type=Asset.AssetType.FUTURE)
        broker._asset_cache["CON.F.US.MNQ.Z26"] = Asset("MNQ", asset_type=Asset.AssetType.FUTURE)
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
        trail_price: float | None = None,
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
        if trail_price is not None:
            kwargs["trail_price"] = trail_price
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
            side="sell",
            order_class=Order.OrderClass.OCO,
            limit_price=5100.0,
            stop_price=4900.0,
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
        ctx.transport.equity = cash + 125.0
        rows = [
            {
                "contractId": "CON.F.US.MES.Z26",
                "type": 1,  # long
                "size": int(long_qty),
                "averagePrice": 5000.0,
                "unrealizedPnl": 125.0,
            }
        ]
        if short_qty is not None:
            rows.append(
                {
                    "contractId": "CON.F.US.MNQ.Z26",
                    "type": 2,  # short
                    "size": int(abs(short_qty)),
                    "averagePrice": 18000.0,
                    "unrealizedPnl": 50.0,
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
        oid = int(order.identifier)
        row = ctx.transport.orders_by_id[oid]
        # Compute incremental trade matching cumulative_qty and avg_fill_price
        prior_trades = [t for t in ctx.transport.trades if int(t["orderId"]) == oid]
        prior_qty = sum(float(t["size"]) for t in prior_trades)
        prior_value = sum(float(t["size"]) * float(t["price"]) for t in prior_trades)
        delta_qty = float(cumulative_qty) - prior_qty
        if delta_qty > 0:
            delta_price = (float(cumulative_qty) * float(avg_fill_price) - prior_value) / delta_qty
            ctx.transport.trades.append(
                {
                    "id": len(ctx.transport.trades) + 1,
                    "orderId": oid,
                    "contractId": row["contractId"],
                    "size": delta_qty,
                    "price": delta_price,
                    "creationTimestamp": datetime(2026, 6, 1, 14, 31, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z"),
                }
            )
        row["filledSize"] = int(cumulative_qty)
        row["filledPrice"] = float(avg_fill_price)
        row["status"] = 7 if status == "partial_fill" else 2
        ctx.broker._handle_order_update(dict(row))
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        oid = int(order.identifier)
        ctx.transport.orders_by_id[oid]["status"] = 2 if terminal_status == "filled" else 3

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
        ctx.transport.next_submit_error = ProjectXOrderSubmissionError(
            {"errorMessage": "simulated projectx write timeout"}
        )

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        fid = 998877
        ctx.transport.orders_by_id[fid] = {
            "id": fid,
            "accountId": ctx.transport.account_id,
            "contractId": "CON.F.US.MNQ.Z26",
            "type": 2,
            "side": 0,
            "size": 3,
            "filledSize": 3,
            "filledPrice": 18000.0,
            "status": 2,
            "customTag": f"{foreign_strategy}-deadbeef01",
            "creationTimestamp": "2026-06-01T14:35:00Z",
        }
        return Order(
            foreign_strategy,
            Asset("MNQ", asset_type=Asset.AssetType.FUTURE),
            3,
            side="buy",
            identifier=str(fid),
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        with pytest.raises(ValueError, match="Missing required ProjectX"):
            ProjectX(config={"firm": "demo"}, data_source=MagicMock(), connect_stream=False)

        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.auth_error = RuntimeError("HTTP 401 Unauthorized")
            with pytest.raises(Exception, match="401"):
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
        finally:
            self.cleanup(ctx)
