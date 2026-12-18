"""Conformance adapter for LumiBot's Alpaca broker."""

from __future__ import annotations

from datetime import date, datetime, timezone
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
from alpaca.common.exceptions import APIError
from alpaca.trading.models import Order as ProviderOrder

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.broker import Broker
from lumibot.data_sources.alpaca_data import AlpacaData
from lumibot.entities import Asset, Order
from lumibot.trading_builtins import PollingStream
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeAlpacaTradingClient:
    """In-memory fake matching alpaca-py TradingClient wire models."""

    def __init__(self):
        self.calls: list[tuple[str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.replace_count = 0
        self._seq = 100
        self._orders: dict[str, ProviderOrder] = {}
        self._account = SimpleNamespace(
            id="7c1e2f4a-0000-4000-8000-000000000001",
            account_number="PA0000CONF1",
            cash="25000.00",
            long_market_value="10000.00",
            short_market_value="2000.00",
            portfolio_value="33000.00",
        )
        self._positions: list[Any] = []
        self._next_submit_error: Exception | None = None
        self._cancel_errors: dict[str, Exception] = {}
        self._replace_next_id: str | None = None
        self._auth_error: Exception | None = None

    def _next_uuid(self) -> UUID:
        self._seq += 1
        return UUID(int=self._seq)

    def get_account(self):
        self.calls.append(("get_account", None))
        if self._auth_error is not None:
            raise self._auth_error
        return self._account

    def get_all_positions(self):
        self.calls.append(("get_all_positions", None))
        if self._auth_error is not None:
            raise self._auth_error
        return list(self._positions)

    def submit_order(self, *, order_data):
        self.submit_count += 1
        self.calls.append(("submit_order", order_data))
        if self._next_submit_error is not None:
            err = self._next_submit_error
            self._next_submit_error = None
            raise err
        fields = order_data.to_request_fields()
        order_id = self._next_uuid()
        now = datetime(2026, 6, 1, 14, 30, tzinfo=timezone.utc)
        order_class = str(fields.get("order_class") or "simple")
        if order_class == "oco":
            assert "limit_price" not in fields and "stop_price" not in fields, (
                f"Alpaca OCO must not send top-level limit_price/stop_price alongside legs: {fields}"
            )
        symbol = fields.get("symbol")
        legs_raw = fields.get("legs") or []
        parsed_legs = []
        for idx, leg in enumerate(legs_raw, start=1):
            parsed_legs.append(
                ProviderOrder(
                    id=self._next_uuid(),
                    client_order_id=f"alpaca-leg-{self._seq}-{idx}",
                    asset_id=UUID(int=9000 + idx),
                    created_at=now,
                    updated_at=now,
                    submitted_at=now,
                    symbol=leg["symbol"],
                    asset_class="us_option",
                    qty=str(fields.get("qty", "1")),
                    filled_qty="0",
                    side=leg["side"],
                    order_class="simple",
                    type=str(fields.get("type", "market")),
                    time_in_force=str(fields.get("time_in_force", "day")),
                    status="new",
                    extended_hours=False,
                )
            )
        provider_order = ProviderOrder(
            id=order_id,
            client_order_id=f"alpaca-order-{self._seq}",
            asset_id=UUID(int=5000) if symbol else None,
            created_at=now,
            updated_at=now,
            submitted_at=now,
            symbol=symbol,
            asset_class="us_equity" if symbol else None,
            qty=str(fields.get("qty", "1")),
            filled_qty="0",
            filled_avg_price=None,
            side=fields.get("side") or "buy",
            order_class=order_class,
            type=str(fields.get("type", "market")),
            time_in_force=str(fields.get("time_in_force", "day")),
            limit_price=str(fields["limit_price"]) if fields.get("limit_price") is not None else None,
            stop_price=str(fields["stop_price"]) if fields.get("stop_price") is not None else None,
            status="new",
            extended_hours=False,
            legs=parsed_legs or None,
        )
        self._orders[str(order_id)] = provider_order
        return provider_order

    def get_order_by_id(self, order_id, filter=None):  # noqa: A002
        self.calls.append(("get_order_by_id", str(order_id)))
        return self._orders[str(order_id)]

    def get_orders(self, filter=None):  # noqa: A002
        self.calls.append(("get_orders", filter))
        return list(self._orders.values())

    def cancel_order_by_id(self, order_id):
        self.cancel_count += 1
        self.calls.append(("cancel_order_by_id", str(order_id)))
        err = self._cancel_errors.pop(str(order_id), None)
        if err is not None:
            raise err
        existing = self._orders.get(str(order_id))
        if existing is not None:
            self._orders[str(order_id)] = existing.model_copy(update={"status": "canceled"})

    def replace_order_by_id(self, *, order_id, order_data):
        self.replace_count += 1
        self.calls.append(("replace_order_by_id", (str(order_id), order_data)))
        existing = self._orders[str(order_id)]
        new_id = UUID(self._replace_next_id) if self._replace_next_id else self._next_uuid()
        self._replace_next_id = None
        fields = order_data.to_request_fields()
        new_qty = str(fields["qty"]) if fields.get("qty") is not None else existing.qty
        new_limit = (
            str(fields["limit_price"]) if fields.get("limit_price") is not None else existing.limit_price
        )
        new_stop = (
            str(fields["stop_price"]) if fields.get("stop_price") is not None else existing.stop_price
        )
        replaced = existing.model_copy(
            update={
                "id": new_id,
                "qty": new_qty,
                "limit_price": new_limit,
                "stop_price": new_stop,
                "status": "new",
            }
        )
        self._orders[str(order_id)] = existing.model_copy(update={"status": "replaced"})
        self._orders[str(new_id)] = replaced
        return replaced


class AlpacaConformanceAdapter:
    name = "alpaca"
    broker_cls = Alpaca
    strategy_name = "conformance_alpaca"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = True
    supports_new_id_replace = True
    supports_short_positions = True

    def primary_asset(self) -> Asset:
        return Asset("SPY", asset_type=Asset.AssetType.STOCK)

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        transport = _FakeAlpacaTradingClient()
        data_source = AlpacaData({"OAUTH_TOKEN": "synthetic-alpaca-token"})
        broker = Alpaca(
            {"PAPER": True},
            trading_client=transport,
            data_source=data_source,
            connect_stream=False,
            start_orders_thread=False,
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
        trail_price: float | None = None,
        secondary_limit_price: float | None = None,
        secondary_stop_price: float | None = None,
        custom_params: dict[str, Any] | None = None,
    ) -> Order:
        kwargs: dict[str, Any] = {
            "order_type": order_type,
            "time_in_force": "day",
        }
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
        return legs, {"is_multileg": True, "order_type": "limit", "duration": "day", "price": 1.50}

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            self.primary_asset(),
            1,
            side="buy",
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=120.0,
            secondary_trail_percent=2.0,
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
        ctx.transport._account = SimpleNamespace(
            cash=f"{cash:.2f}",
            long_market_value=f"{long_val:.2f}",
            short_market_value=f"{short_val:.2f}",
            portfolio_value=f"{cash + long_val - short_val:.2f}",
        )
        positions = [
            SimpleNamespace(
                symbol="SPY",
                asset_class="us_equity",
                qty=str(long_qty),
                avg_entry_price="100.00",
                unrealized_pl="25.00",
                current_price="102.50",
                side="long",
                market_value=f"{long_val:.2f}",
            )
        ]
        if short_qty is not None:
            positions.append(
                SimpleNamespace(
                    symbol="QQQ",
                    asset_class="us_equity",
                    qty=str(-abs(short_qty)),
                    avg_entry_price="50.00",
                    unrealized_pl="10.00",
                    current_price="48.00",
                    side="short",
                    market_value=f"{-short_val:.2f}",
                )
            )
        ctx.transport._positions = positions

    def count_submission_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.submit_count

    def count_cancel_calls(self, ctx: ConformanceContext) -> int:
        return ctx.transport.cancel_count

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
        wire_status = "partially_filled" if status == "partial_fill" else "filled"
        existing = ctx.transport._orders[str(order.identifier)]
        ctx.transport._orders[str(order.identifier)] = existing.model_copy(
            update={
                "status": wire_status,
                "filled_qty": str(cumulative_qty),
                "filled_avg_price": str(avg_fill_price),
            }
        )
        ctx.broker.do_polling()
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        existing = ctx.transport._orders[str(order.identifier)]
        if terminal_status == "filled":
            ctx.transport._orders[str(order.identifier)] = existing.model_copy(
                update={
                    "status": "filled",
                    "filled_qty": str(order.quantity),
                    "filled_avg_price": str(order.limit_price or 100.0),
                }
            )
        else:
            ctx.transport._orders[str(order.identifier)] = existing.model_copy(update={"status": "canceled"})
        api_error = APIError('{"code":42210000,"message":"order is already in terminal state"}')
        api_error._http_error = SimpleNamespace(response=SimpleNamespace(status_code=422))
        ctx.transport._cancel_errors[str(order.identifier)] = api_error

    def setup_replace_response(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        new_limit_price: float,
        new_identifier: str | None = None,
    ) -> None:
        ctx.transport._replace_next_id = new_identifier or str(UUID(int=999999))

    def inject_ambiguous_submit_timeout(self, ctx: ConformanceContext) -> None:
        ctx.transport._next_submit_error = TimeoutError("simulated alpaca write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        now = datetime(2026, 6, 1, 14, 35, tzinfo=timezone.utc)
        uid = UUID("11111111-2222-3333-4444-555555555555")
        foreign_provider = ProviderOrder(
            id=uid,
            client_order_id=foreign_id,
            asset_id=UUID(int=7777),
            created_at=now,
            updated_at=now,
            submitted_at=now,
            symbol="MSFT",
            asset_class="us_equity",
            qty="5",
            filled_qty="5",
            filled_avg_price="410.00",
            side="buy",
            order_class="simple",
            type="market",
            time_in_force="day",
            status="filled",
            extended_hours=False,
        )
        ctx.transport._orders[str(uid)] = foreign_provider
        return Order(
            foreign_strategy,
            Asset("MSFT"),
            5,
            side="buy",
            identifier=str(uid),
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        ctx = self.create_context(monkeypatch)
        try:
            err = APIError('{"message":"forbidden"}')
            err._http_error = SimpleNamespace(response=SimpleNamespace(status_code=401))
            ctx.transport._auth_error = err
            with pytest.raises(APIError):
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
        finally:
            self.cleanup(ctx)
