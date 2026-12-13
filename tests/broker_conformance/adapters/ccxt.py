"""Conformance adapters for LumiBot's CCXT broker across 5 representative exchange archetypes.

Archetypes:
1. ``ccxt_spot``: Standard spot CEX (market/limit/stop/stop_limit/trailing, editOrder, fetchClosedOrders).
2. ``ccxt_perp_swap``: Linear perpetual / swap CEX (Phemex/Bybit-style linear swap, shorts, trigger orders).
3. ``ccxt_restricted_side``: Restricted-side swap CEX (Modetrade-style buy/sell-only enforcement, swap).
4. ``ccxt_demo_usdm``: BinanceUSDM demo/sandbox mode (verifies ``enable_demo_trading(True)``, linear swap).
5. ``ccxt_no_closed_fallback``: Exchange lacking ``fetchClosedOrders`` & ``editOrder`` (uses ``fetchOrders`` fallback).
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import ccxt
import pytest

from lumibot.brokers.broker import Broker
from lumibot.brokers.ccxt import Ccxt
from lumibot.entities import Asset, Order
from tests.broker_conformance.contract import CallbackRecorder, ConformanceContext, drain_broker_stream


class _FakeCcxtExchangeTransport:
    """In-memory transport wired onto a real CCXT Exchange instance for offline conformance."""

    def __init__(
        self,
        *,
        symbol: str,
        is_swap: bool,
        restricted_sides: bool = False,
        supports_edit: bool = True,
        supports_fetch_closed: bool = True,
    ):
        self.symbol = symbol
        self.is_swap = is_swap
        self.restricted_sides = restricted_sides
        self.supports_edit = supports_edit
        self.supports_fetch_closed = supports_fetch_closed
        self.calls: list[tuple[str, Any]] = []
        self.submit_count = 0
        self.cancel_count = 0
        self.modify_count = 0
        self._seq = 4000
        self.balance_rows: dict[str, dict[str, float]] = {
            "USDT": {"free": 15000.50, "used": 0.0, "total": 15000.50},
            "USDC": {"free": 15000.50, "used": 0.0, "total": 15000.50},
        }
        self.positions_rows: list[dict[str, Any]] = []
        self.orders: dict[str, dict[str, Any]] = {}
        self.next_submit_error: Exception | None = None
        self.auth_error: Exception | None = None
        self.replace_next_id: str | None = None

    def fetch_balance(self, params=None):
        self.calls.append(("fetch_balance", params))
        if self.auth_error is not None:
            raise self.auth_error
        free = {k: v["free"] for k, v in self.balance_rows.items()}
        used = {k: v["used"] for k, v in self.balance_rows.items()}
        total = {k: v["total"] for k, v in self.balance_rows.items()}
        return {**self.balance_rows, "free": free, "used": used, "total": total}

    def fetch_ticker(self, symbol, params=None):
        self.calls.append(("fetch_ticker", symbol))
        if self.auth_error is not None:
            raise self.auth_error
        return {"symbol": symbol, "last": 100.0, "bid": 99.9, "ask": 100.1, "timestamp": 1763600000000}

    def fetch_positions(self, symbols=None, params=None):
        self.calls.append(("fetch_positions", params))
        if self.auth_error is not None:
            raise self.auth_error
        return [dict(r) for r in self.positions_rows]

    def set_leverage(self, leverage, symbol, params=None):
        self.calls.append(("set_leverage", (leverage, symbol)))
        return {"leverage": leverage, "symbol": symbol}

    def create_order(self, symbol, order_type, side, amount, price=None, params=None):
        self.submit_count += 1
        self.calls.append(("create_order", (symbol, order_type, side, amount, price, dict(params or {}))))
        if self.auth_error is not None:
            raise self.auth_error
        if self.next_submit_error is not None:
            err = self.next_submit_error
            self.next_submit_error = None
            raise err
        if self.restricted_sides and str(side).lower() not in ("buy", "sell"):
            raise ccxt.BadRequest("The side must be BUY or SELL.")
        self._seq += 1
        oid = f"ccxt-ord-{self._seq}"
        p = dict(params or {})
        row = {
            "id": oid,
            "clientOrderId": p.get("clientOrderId"),
            "symbol": symbol,
            "type": order_type,
            "side": str(side).lower(),
            "amount": float(amount),
            "filled": 0.0,
            "remaining": float(amount),
            "price": float(price) if price is not None else None,
            "average": None,
            "cost": 0.0,
            "triggerPrice": float(p["triggerPrice"]) if p.get("triggerPrice") is not None else None,
            "status": "open",
            "timestamp": 1763600000000,
            "info": {},
        }
        self.orders[oid] = row
        return dict(row)

    def cancel_order(self, order_id, symbol=None, params=None):
        self.cancel_count += 1
        self.calls.append(("cancel_order", (order_id, symbol, dict(params or {}))))
        if self.auth_error is not None:
            raise self.auth_error
        row = self.orders.get(str(order_id))
        if row is not None and row["status"] not in ("closed", "canceled"):
            row["status"] = "canceled"
            row["remaining"] = 0.0
        return dict(row) if row is not None else {"id": str(order_id), "status": "canceled"}

    def edit_order(self, order_id, symbol, order_type, side, amount=None, price=None, params=None):
        self.modify_count += 1
        self.calls.append(("edit_order", (order_id, symbol, order_type, side, amount, price, dict(params or {}))))
        if self.auth_error is not None:
            raise self.auth_error
        row = self.orders[str(order_id)]
        if amount is not None:
            row["amount"] = float(amount)
            row["remaining"] = max(0.0, float(amount) - float(row.get("filled") or 0.0))
        if price is not None:
            row["price"] = float(price)
        if self.replace_next_id:
            new_id = self.replace_next_id
            self.replace_next_id = None
            new_row = dict(row, id=new_id)
            row["status"] = "canceled"
            self.orders[new_id] = new_row
            return dict(new_row)
        return dict(row)

    def fetch_order(self, order_id, symbol=None, params=None):
        self.calls.append(("fetch_order", (order_id, symbol)))
        if self.auth_error is not None:
            raise self.auth_error
        return dict(self.orders[str(order_id)])

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        self.calls.append(("fetch_open_orders", (symbol, dict(params or {}))))
        if self.auth_error is not None:
            raise self.auth_error
        return [
            dict(r)
            for r in self.orders.values()
            if r["status"] in ("open", "new", "pending") and (symbol is None or r["symbol"] == symbol)
        ]

    def fetch_closed_orders(self, symbol=None, since=None, limit=None, params=None):
        self.calls.append(("fetch_closed_orders", (symbol, dict(params or {}))))
        if self.auth_error is not None:
            raise self.auth_error
        return [
            dict(r)
            for r in self.orders.values()
            if r["status"] not in ("open", "new", "pending") and (symbol is None or r["symbol"] == symbol)
        ]

    def fetch_orders(self, symbol=None, since=None, limit=None, params=None):
        self.calls.append(("fetch_orders", (symbol, dict(params or {}))))
        if self.auth_error is not None:
            raise self.auth_error
        return [
            dict(r)
            for r in self.orders.values()
            if symbol is None or r["symbol"] == symbol
        ]


class _BaseCcxtConformanceAdapter:
    broker_cls = Ccxt
    supports_new_id_replace = False

    def __init__(
        self,
        *,
        name: str,
        exchange_id: str,
        symbol: str,
        base: str,
        quote: str,
        is_swap: bool,
        sandbox: bool = False,
        restricted_sides: bool = False,
        supports_modify: bool = True,
        supports_fetch_closed: bool = True,
    ):
        self.name = name
        self.exchange_id = exchange_id
        self.symbol = symbol
        self.base = base
        self.quote = quote
        self.is_swap = is_swap
        self.sandbox = sandbox
        self.restricted_sides = restricted_sides
        self.supports_modify = supports_modify
        self.supports_fetch_closed = supports_fetch_closed
        self.supports_short_positions = is_swap
        self.strategy_name = f"conformance-{name}"
        self.quote_asset = Asset(quote, asset_type=Asset.AssetType.CRYPTO)

    def primary_asset(self) -> Asset:
        if self.is_swap:
            return Asset(self.symbol, asset_type=Asset.AssetType.CRYPTO_FUTURE)
        return Asset(self.base, asset_type=Asset.AssetType.CRYPTO)

    def _market_rows(self) -> list[dict[str, Any]]:
        if self.is_swap:
            return [
                {
                    "id": f"{self.base}{self.quote}",
                    "symbol": self.symbol,
                    "base": self.base,
                    "quote": self.quote,
                    "baseId": self.base,
                    "quoteId": self.quote,
                    "settle": self.quote,
                    "settleId": self.quote,
                    "type": "swap",
                    "spot": False,
                    "swap": True,
                    "future": False,
                    "option": False,
                    "contract": True,
                    "linear": True,
                    "inverse": False,
                    "contractSize": 1,
                    "active": True,
                    "precision": {"amount": 0.001, "price": 0.01},
                    "limits": {
                        "amount": {"min": None, "max": None},
                        "price": {"min": None, "max": None},
                        "cost": {"min": None, "max": None},
                        "leverage": {"min": None, "max": None},
                    },
                    "info": {},
                },
                {
                    "id": f"ETH{self.quote}",
                    "symbol": f"ETH/{self.quote}:{self.quote}",
                    "base": "ETH",
                    "quote": self.quote,
                    "baseId": "ETH",
                    "quoteId": self.quote,
                    "settle": self.quote,
                    "settleId": self.quote,
                    "type": "swap",
                    "spot": False,
                    "swap": True,
                    "future": False,
                    "option": False,
                    "contract": True,
                    "linear": True,
                    "inverse": False,
                    "contractSize": 1,
                    "active": True,
                    "precision": {"amount": 0.001, "price": 0.01},
                    "limits": {
                        "amount": {"min": None, "max": None},
                        "price": {"min": None, "max": None},
                        "cost": {"min": None, "max": None},
                        "leverage": {"min": None, "max": None},
                    },
                    "info": {},
                },
            ]
        return [
            {
                "id": f"{self.base}-{self.quote}",
                "symbol": self.symbol,
                "base": self.base,
                "quote": self.quote,
                "baseId": self.base,
                "quoteId": self.quote,
                "settle": None,
                "settleId": None,
                "type": "spot",
                "spot": True,
                "swap": False,
                "future": False,
                "option": False,
                "contract": False,
                "linear": False,
                "inverse": False,
                "contractSize": None,
                "active": True,
                "precision": {"amount": 0.001, "price": 0.01},
                "limits": {
                    "amount": {"min": None, "max": None},
                    "price": {"min": None, "max": None},
                    "cost": {"min": None, "max": None},
                },
                "info": {},
            }
        ]

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
        monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
        config = {
            "exchange_id": self.exchange_id,
            "apiKey": "synthetic-key",
            "secret": "synthetic-secret",
            "sandbox": self.sandbox,
        }
        if self.exchange_id in ("okx", "kucoin"):
            config["password"] = "synthetic-passphrase"
        broker = Ccxt(config, connect_stream=False, start_orders_thread=False)
        broker.api.precisionMode = ccxt.TICK_SIZE
        broker.api.set_markets(self._market_rows())
        broker.api.currencies = {
            self.base: {"code": self.base, "precision": 0.001},
            self.quote: {"code": self.quote, "precision": 0.01},
            "ETH": {"code": "ETH", "precision": 0.001},
        }
        broker.data_source._markets_loaded = True
        broker.api.has["createTrailingAmountOrder"] = True
        broker.api.has["createTrailingPercentOrder"] = True
        broker.api.has["editOrder"] = self.supports_modify
        broker.api.has["fetchClosedOrders"] = self.supports_fetch_closed
        broker.api.has["fetchOrders"] = True
        broker.api.has["fetchPositions"] = self.is_swap

        transport = _FakeCcxtExchangeTransport(
            symbol=self.symbol,
            is_swap=self.is_swap,
            restricted_sides=self.restricted_sides,
            supports_edit=self.supports_modify,
            supports_fetch_closed=self.supports_fetch_closed,
        )
        broker.api.fetch_balance = transport.fetch_balance
        broker.api.fetch_ticker = transport.fetch_ticker
        broker.api.fetch_positions = transport.fetch_positions
        broker.api.set_leverage = transport.set_leverage
        broker.api.create_order = transport.create_order
        broker.api.cancel_order = transport.cancel_order
        broker.api.edit_order = transport.edit_order
        broker.api.fetch_order = transport.fetch_order
        broker.api.fetch_open_orders = transport.fetch_open_orders
        broker.api.fetch_closed_orders = transport.fetch_closed_orders
        broker.api.fetch_orders = transport.fetch_orders

        broker._strategy_name = self.strategy_name
        broker.quote_asset = self.quote_asset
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
        kwargs: dict[str, Any] = {
            "order_type": order_type,
            "quote": self.quote_asset,
            "time_in_force": "gtc",
        }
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
        return Order(self.strategy_name, self.primary_asset(), Decimal(str(quantity)), side=side, **kwargs)

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]] | None:
        return None

    def make_unsupported_order(self) -> Order:
        return Order(
            self.strategy_name,
            self.primary_asset(),
            Decimal("1"),
            side="buy",
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=120.0,
            secondary_stop_price=90.0,
            quote=self.quote_asset,
        )

    def seed_balances_and_positions(
        self,
        ctx: ConformanceContext,
        *,
        cash: float,
        long_qty: float,
        short_qty: float | None,
    ) -> None:
        ctx.transport.balance_rows = {
            self.quote: {"free": cash, "used": 0.0, "total": cash},
        }
        if self.is_swap:
            rows = [
                {
                    "symbol": self.symbol,
                    "contracts": float(long_qty),
                    "side": "long",
                    "entryPrice": 100.0,
                    "markPrice": 102.0,
                    "unrealizedPnl": 20.0,
                    "info": {},
                }
            ]
            if short_qty is not None:
                rows.append(
                    {
                        "symbol": f"ETH/{self.quote}:{self.quote}",
                        "contracts": float(abs(short_qty)),
                        "side": "short",
                        "entryPrice": 50.0,
                        "markPrice": 48.0,
                        "unrealizedPnl": 8.0,
                        "info": {},
                    }
                )
            ctx.transport.positions_rows = rows
        else:
            ctx.transport.balance_rows[self.base] = {
                "free": float(long_qty),
                "used": 0.0,
                "total": float(long_qty),
            }
            ctx.transport.positions_rows = []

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
        row["filled"] = float(cumulative_qty)
        row["remaining"] = max(0.0, float(row["amount"]) - float(cumulative_qty))
        row["average"] = float(avg_fill_price)
        row["cost"] = float(cumulative_qty) * float(avg_fill_price)
        row["status"] = "open" if status == "partial_fill" else "closed"
        ctx.broker._on_ccxt_orders([dict(row)], {"type": "swap" if self.is_swap else "spot"}, False)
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
        row["status"] = "closed" if terminal_status == "filled" else "canceled"
        if terminal_status == "filled":
            row["filled"] = float(row["amount"])
            row["remaining"] = 0.0
            row["average"] = float(order.limit_price or 100.0)
            row["cost"] = row["filled"] * row["average"]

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
        ctx.transport.next_submit_error = ccxt.RequestTimeout("simulated ccxt write timeout")

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        fid = "ccxt-foreign-999"
        ctx.transport.orders[fid] = {
            "id": fid,
            "clientOrderId": foreign_id,
            "symbol": self.symbol,
            "type": "limit",
            "side": "buy",
            "amount": 5.0,
            "filled": 0.0,
            "remaining": 5.0,
            "price": 100.0,
            "average": None,
            "cost": 0.0,
            "status": "open",
            "timestamp": 1763600000000,
            "info": {},
        }
        return Order(
            foreign_strategy,
            self.primary_asset(),
            Decimal("5"),
            side="buy",
            limit_price=100.0,
            identifier=fid,
            tag=foreign_strategy,
            quote=self.quote_asset,
        )

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        ctx = self.create_context(monkeypatch)
        try:
            ctx.transport.auth_error = ccxt.AuthenticationError("invalid api key")
            with pytest.raises(ccxt.AuthenticationError):
                ctx.broker._get_balances_at_broker(self.quote_asset, None)
        finally:
            self.cleanup(ctx)


def build_ccxt_archetype_adapters() -> tuple[_BaseCcxtConformanceAdapter, ...]:
    return (
        _BaseCcxtConformanceAdapter(
            name="ccxt_spot",
            exchange_id="okx",
            symbol="BTC/USDT",
            base="BTC",
            quote="USDT",
            is_swap=False,
        ),
        _BaseCcxtConformanceAdapter(
            name="ccxt_perp_swap",
            exchange_id="bybit",
            symbol="BTC/USDT:USDT",
            base="BTC",
            quote="USDT",
            is_swap=True,
        ),
        _BaseCcxtConformanceAdapter(
            name="ccxt_restricted_side",
            exchange_id="modetrade",
            symbol="BTC/USDC:USDC",
            base="BTC",
            quote="USDC",
            is_swap=True,
            restricted_sides=True,
        ),
        _BaseCcxtConformanceAdapter(
            name="ccxt_demo_usdm",
            exchange_id="binanceusdm",
            symbol="BTC/USDT:USDT",
            base="BTC",
            quote="USDT",
            is_swap=True,
            sandbox=True,
        ),
        _BaseCcxtConformanceAdapter(
            name="ccxt_no_closed_fallback",
            exchange_id="mexc",
            symbol="BTC/USDT",
            base="BTC",
            quote="USDT",
            is_swap=False,
            supports_modify=False,
            supports_fetch_closed=False,
        ),
    )
