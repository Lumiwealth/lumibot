"""Conformance adapter for LumiBot's Polymarket (.com CLOB) broker."""

from __future__ import annotations

from typing import Any

import pytest

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.brokers.polymarket import Polymarket
from lumibot.data_sources.polymarket_data import PolymarketData
from lumibot.entities import Asset, Order
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakePolymarketMarketDataClient:
    def __init__(self, transport: _FakePolymarketTransport):
        self._transport = transport

    def get(self, url, params=None):
        self._transport.calls.append(("market_data.get", url, params))
        if url.endswith("/tick-size"):
            return {"minimum_tick_size": "0.01"}
        if url.endswith("/book"):
            return {
                "bids": [{"price": "0.40", "size": "100"}],
                "asks": [{"price": "0.45", "size": "100"}],
                "tick_size": "0.01",
                "neg_risk": False,
            }
        raise AssertionError(f"Unexpected Polymarket market-data URL: {url}")


class _FakePolymarketDataApiClient:
    def __init__(self, transport: _FakePolymarketTransport):
        self._transport = transport

    def get(self, url, params=None):
        self._transport.calls.append(("data_api.get", url, params))
        if url.endswith("/positions"):
            return list(self._transport.positions_rows)
        if url.endswith("/value"):
            return [{"value": f"{self._transport.positions_value:.2f}"}]
        if url.endswith("/trades"):
            return []
        raise AssertionError(f"Unexpected Polymarket data-api URL: {url}")


class _FakePolymarketTransport:
    """In-memory fake matching py-clob-client-v2 ClobClient + Polymarket Data API."""

    def __init__(self):
        self.calls: list[tuple[Any, ...]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self._seq = 1
        self.cash_balance = 100.00
        self.positions_value = 0.00
        self.positions_rows: list[dict[str, Any]] = []
        self.orders: dict[str, dict[str, Any]] = {}
        self.next_submit_error: Exception | None = None
        self.auth_error: Exception | None = None

    def get_balance_allowance(self, *args, **kwargs):
        self.calls.append(("get_balance_allowance", args, kwargs))
        if self.auth_error is not None:
            raise self.auth_error
        return {"balance": str(round(self.cash_balance * 1_000_000))}

    def update_balance_allowance(self, payload):
        self.calls.append(("update_balance_allowance", payload))
        return {"updated": True}

    def get_portfolio_values(self):
        self.calls.append(("get_portfolio_values",))
        if self.auth_error is not None:
            raise self.auth_error
        return {
            "positions_value": f"{self.positions_value:.6f}",
            "portfolio_value": f"{self.cash_balance + self.positions_value:.6f}",
        }

    def list_positions(self):
        self.calls.append(("list_positions",))
        if self.auth_error is not None:
            raise self.auth_error
        return list(self.positions_rows)

    def get_open_orders(self):
        self.calls.append(("get_open_orders",))
        if self.auth_error is not None:
            raise self.auth_error
        return [dict(o) for o in self.orders.values()]

    def get_order(self, identifier):
        self.calls.append(("get_order", identifier))
        if self.auth_error is not None:
            raise self.auth_error
        row = self.orders.get(str(identifier))
        return dict(row) if row is not None else None

    def create_and_post_market_order(self, payload, **kwargs):
        self.submit_count += 1
        self.calls.append(("create_and_post_market_order", payload, kwargs))
        if self.next_submit_error is not None:
            err = self.next_submit_error
            self.next_submit_error = None
            raise err
        self._seq += 1
        oid = f"0xpm-mkt-{self._seq}"
        token_id = payload["token_id"] if isinstance(payload, dict) else payload.token_id
        side = payload["side"] if isinstance(payload, dict) else payload.side
        amount = payload.get("amount") or payload.get("shares") if isinstance(payload, dict) else payload.amount
        price = payload.get("price", "0.45") if isinstance(payload, dict) else (payload.price or 0.45)
        row = {
            "id": oid,
            "orderID": oid,
            "asset_id": token_id,
            "side": side,
            "type": "market",
            "original_size": str(amount),
            "size": str(amount),
            "size_matched": str(amount),
            "status": "matched",
            "price": str(price),
        }
        self.orders[oid] = row
        return dict(row)

    def create_and_post_order(self, payload, **kwargs):
        self.submit_count += 1
        self.calls.append(("create_and_post_order", payload, kwargs))
        if self.next_submit_error is not None:
            err = self.next_submit_error
            self.next_submit_error = None
            raise err
        self._seq += 1
        oid = f"0xpm-lmt-{self._seq}"
        token_id = payload["token_id"] if isinstance(payload, dict) else payload.token_id
        side = payload["side"] if isinstance(payload, dict) else payload.side
        size = payload["size"] if isinstance(payload, dict) else payload.size
        price = payload["price"] if isinstance(payload, dict) else payload.price
        row = {
            "id": oid,
            "orderID": oid,
            "asset_id": token_id,
            "side": side,
            "type": "limit",
            "original_size": str(size),
            "size": str(size),
            "size_matched": "0",
            "status": "live",
            "price": str(price),
        }
        self.orders[oid] = row
        return dict(row)

    def cancel_order(self, payload):
        self.cancel_count += 1
        self.calls.append(("cancel_order", payload))
        oid = getattr(payload, "orderID", None) or str(payload)
        if oid in self.orders and self.orders[oid]["status"] not in ("matched", "filled", "canceled"):
            self.orders[oid]["status"] = "canceled"
        return {"canceled": [oid], "not_canceled": {}}


class PolymarketConformanceAdapter:
    name = "polymarket"
    broker_cls = Polymarket
    strategy_name = "conformance-polymarket"
    quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    supports_modify = False
    supports_new_id_replace = False
    supports_short_positions = False

    def primary_asset(self) -> Asset:
        return Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT, precision="0.000001")

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
        transport = _FakePolymarketTransport()
        data_source = PolymarketData(client=_FakePolymarketMarketDataClient(transport))
        broker = Polymarket(
            {
                "WALLET_ADDRESS": "0xconformancewallet",
                "MAX_MARKET_ORDER_NOTIONAL": "50",
            },
            data_source=data_source,
            secure_client=transport,
            data_api_client=_FakePolymarketDataApiClient(transport),
            connect_stream=False,
            use_websocket=False,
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
        secondary_limit_price: float | None = None,
        secondary_stop_price: float | None = None,
        custom_params: dict[str, Any] | None = None,
    ) -> Order:
        params = dict(custom_params or {})
        kwargs: dict[str, Any] = {"order_type": order_type}
        if order_class is not None:
            kwargs["order_class"] = order_class
        if order_type == Order.OrderType.MARKET:
            kwargs["time_in_force"] = "fak"
            if side == "buy":
                params.setdefault("amount", "2.00")
                params.setdefault("price", "0.45")
            params.setdefault("order_type", "FAK")
        elif order_type == Order.OrderType.LIMIT:
            kwargs["time_in_force"] = "gtc"
            # Prediction contract prices live in (0, 1) aligned to tick size 0.01.
            price = limit_price if (limit_price is not None and 0 < limit_price < 1) else 0.42
            kwargs["limit_price"] = price
        else:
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
        if params:
            kwargs["custom_params"] = params
        return Order(self.strategy_name, self.primary_asset(), quantity, side=side, **kwargs)

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]] | None:
        return None

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            self.primary_asset(),
            5,
            side="sell",
            order_type=Order.OrderType.STOP,
            stop_price=0.30,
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
        ctx.transport.positions_value = round(abs(long_qty) * 0.42, 4)
        ctx.transport.positions_rows = [
            {
                "asset": "111",
                "size": str(long_qty),
                "avgPrice": "0.35",
                "curPrice": "0.42",
                "currentValue": f"{ctx.transport.positions_value:.4f}",
                "outcome": "Yes",
            }
        ]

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
        # Scale price into valid prediction-contract range (0, 1) if needed.
        pm_price = avg_fill_price if 0 < avg_fill_price < 1 else round(avg_fill_price / 200.0, 4)
        row = ctx.transport.orders[str(order.identifier)]
        row["status"] = "partially_filled" if status == "partial_fill" else "matched"
        row["size_matched"] = str(cumulative_qty)
        row["average_price"] = str(pm_price)
        observed = ctx.broker._pull_order(order.identifier, self.strategy_name)
        assert observed is not None
        ctx.broker._apply_direct_order_observation(order, observed)
        drain_broker_stream(ctx.broker)

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        row = ctx.transport.orders[str(order.identifier)]
        row["status"] = "matched" if terminal_status == "filled" else "canceled"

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
        ctx.transport.next_submit_error = TimeoutError("simulated polymarket CLOB write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        ctx.transport.orders[foreign_id] = {
            "id": foreign_id,
            "orderID": foreign_id,
            "asset_id": "222",
            "side": "BUY",
            "type": "limit",
            "original_size": "5",
            "size": "5",
            "size_matched": "5",
            "status": "matched",
            "price": "0.50",
        }
        return Order(
            foreign_strategy,
            Asset("222", asset_type=Asset.AssetType.PREDICTION_CONTRACT, precision="0.000001"),
            5,
            side="buy",
            identifier=foreign_id,
            tag=foreign_strategy,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
        for key in (
            "POLYMARKET_PRIVATE_KEY",
            "POLYMARKET_WALLET_ADDRESS",
            "POLYMARKET_OWNER_ADDRESS",
            "POLYMARKET_CLOB_API_KEY",
            "POLYMARKET_CLOB_API_SECRET",
            "POLYMARKET_CLOB_API_PASSPHRASE",
        ):
            monkeypatch.delenv(key, raising=False)
        data_source = PolymarketData(client=_FakePolymarketMarketDataClient(_FakePolymarketTransport()))
        broker = Polymarket({}, data_source=data_source, connect_stream=False, use_websocket=False)
        try:
            with pytest.raises(LumibotBrokerAPIError, match="POLYMARKET_PRIVATE_KEY"):
                broker._initialize_clients()
            with pytest.raises(LumibotBrokerAPIError, match="POLYMARKET_WALLET_ADDRESS"):
                broker._pull_positions(self.strategy_name)
        finally:
            broker.cleanup_streams()
