"""tastytrade Open API broker adapter. Orders are never automatically resubmitted."""

from __future__ import annotations

import logging
import re
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from threading import Lock, Thread
from typing import Any
from uuid import uuid4

from lumibot.brokers.broker import (
    ORDER_NATIVE,
    ORDER_UNSUPPORTED,
    Broker,
)
from lumibot.data_sources import TastytradeData
from lumibot.entities import Asset, Order, Position
from lumibot.tools.helpers import get_multileg_quantity_units
from lumibot.tools.tastytrade_helpers import (
    TastytradeClient,
    TastytradeError,
    TastytradeSubmissionUncertain,
    asset_for,
    parse_timestamp,
    positive,
    require_number,
    sandbox_mode,
)
from lumibot.trading_builtins import PollingStream

logger = logging.getLogger(__name__)

_TYPES = {
    Order.OrderType.MARKET: "Market",
    Order.OrderType.LIMIT: "Limit",
    Order.OrderType.SMART_LIMIT: "Limit",
    Order.OrderType.STOP: "Stop",
    Order.OrderType.STOP_LIMIT: "Stop Limit",
}
_WIRE_TO_TYPE = {
    "Market": Order.OrderType.MARKET,
    "Notional Market": Order.OrderType.MARKET,
    "Limit": Order.OrderType.LIMIT,
    "Stop": Order.OrderType.STOP,
    "Stop Limit": Order.OrderType.STOP_LIMIT,
}

_SIDES = {
    Order.OrderSide.BUY_TO_OPEN: "Buy to Open",
    Order.OrderSide.SELL_TO_OPEN: "Sell to Open",
    Order.OrderSide.BUY_TO_CLOSE: "Buy to Close",
    Order.OrderSide.SELL_TO_CLOSE: "Sell to Close",
    Order.OrderSide.SELL_SHORT: "Sell to Open",
    Order.OrderSide.BUY_TO_COVER: "Buy to Close",
}
_WIRE_TO_OPTION_SIDE = {
    "Buy to Open": Order.OrderSide.BUY_TO_OPEN,
    "Sell to Open": Order.OrderSide.SELL_TO_OPEN,
    "Buy to Close": Order.OrderSide.BUY_TO_CLOSE,
    "Sell to Close": Order.OrderSide.SELL_TO_CLOSE,
}
_WIRE_TO_STOCK_SIDE = {
    "Buy to Open": Order.OrderSide.BUY,
    "Sell to Close": Order.OrderSide.SELL,
    "Sell to Open": Order.OrderSide.SELL_SHORT,
    "Buy to Close": Order.OrderSide.BUY_TO_COVER,
    "Buy": Order.OrderSide.BUY,
    "Sell": Order.OrderSide.SELL,
}
_WIRE_TO_FUTURE_SIDE = {
    "Buy": Order.OrderSide.BUY,
    "Sell": Order.OrderSide.SELL,
    "Buy to Open": Order.OrderSide.BUY,
    "Sell to Close": Order.OrderSide.SELL,
    "Sell to Open": Order.OrderSide.SELL,
    "Buy to Close": Order.OrderSide.BUY,
}
_DURATIONS = {
    "day": "Day",
    "gtc": "GTC",
    "gtd": "GTD",
    "ext": "Ext",
    "gtc ext": "GTC Ext",
    "gtc_ext": "GTC Ext",
    "ext overnight": "Ext Overnight",
    "ext_overnight": "Ext Overnight",
    "ioc": "IOC",
}
_STATES = {
    "Received": "submitted",
    "Routed": "submitted",
    "In Flight": "submitted",
    "Live": "open",
    "Contingent": "submitted",
    "Cancel Requested": "cancelling",
    "Replace Requested": "pending_replace",
    "Cancelled": "canceled",
    "Canceled": "canceled",
    "Rejected": "error",
    "Expired": "expired",
    "Filled": "fill",
    "Removed": "canceled",
    "Partially Removed": "canceled",
    "Replaced": "replaced",
}
_TERMINAL_WIRE_STATES = frozenset({
    "Cancelled",
    "Canceled",
    "Rejected",
    "Expired",
    "Filled",
    "Removed",
    "Partially Removed",
    "Replaced",
})
_IN_FLIGHT_WIRE_STATES = frozenset({
    "Received",
    "Routed",
    "In Flight",
    "Replace Requested",
    "Cancel Requested",
})
_IN_FLIGHT_UPDATE_CODES = frozenset({
    "cannot_update_order",
    "order_not_cancellable",
    "order_not_editable",
})


def _is_in_flight_row(row: dict[str, Any] | None, *, action: str) -> bool:
    if not isinstance(row, dict):
        return False
    status = str(row.get("status") or "")
    if status in _TERMINAL_WIRE_STATES:
        return False
    if status in _IN_FLIGHT_WIRE_STATES:
        return True
    if action == "cancel" and row.get("cancellable") is False:
        return True
    if action == "modify" and row.get("editable") is False:
        return True
    return False

_CRYPTO_DISABLED_REASON = "Tastytrade disabled cryptocurrency order placement via API in release 20260629."
_NO_TRAILING_REASON = "Tastytrade Open API does not support native trailing stop orders."
_NO_TRAILING_LEG_REASON = "Tastytrade Open API does not support native trailing stop legs."
_NO_MULTILEG_BRACKET_REASON = "Tastytrade does not support native multi-leg bracket orders."


def _id(value: Any) -> str:
    text = str(value).strip()
    if not text.isdecimal():
        raise ValueError("Expected a numeric tastytrade order ID")
    return text


def _is_terminal_order(order: Order) -> bool:
    return (
        order.is_filled()
        or order.is_canceled()
        or Order.is_equivalent_status(order.status, Order.OrderStatus.EXPIRED)
        or Order.is_equivalent_status(order.status, Order.OrderStatus.ERROR)
    )


class Tastytrade(Broker):
    """One explicitly selected US tastytrade account. Defaults to certification sandbox."""

    _REQUIRE_EXECUTION_PRICE_ON_OBSERVATION = True

    ORDER_SUPPORT = {
        "market": ORDER_NATIVE,
        "limit": ORDER_NATIVE,
        "stop": ORDER_NATIVE,
        "stop_limit": ORDER_NATIVE,
        "trailing_stop": (ORDER_UNSUPPORTED, _NO_TRAILING_REASON),
        "bracket": ORDER_NATIVE,
        "oto": ORDER_NATIVE,
        "oco": ORDER_NATIVE,
        "multileg": ORDER_NATIVE,
        "multileg_bracket": (ORDER_UNSUPPORTED, _NO_MULTILEG_BRACKET_REASON),
        "trailing_leg": (ORDER_UNSUPPORTED, _NO_TRAILING_LEG_REASON),
        "stop_limit_leg": ORDER_NATIVE,
    }
    ORDER_SUPPORT_BY_ASSET = {
        "stock": {
            "multileg": (ORDER_UNSUPPORTED, "Tastytrade multi-leg spreads require option legs."),
        },
        "option": {},
        "future": {
            "multileg": (
                ORDER_UNSUPPORTED,
                "Tastytrade outright futures do not support equity option multi-leg packages.",
            ),
        },
        "crypto": dict.fromkeys(
            (
                "market",
                "limit",
                "stop",
                "stop_limit",
                "trailing_stop",
                "bracket",
                "oto",
                "oco",
                "multileg",
                "multileg_bracket",
                "trailing_leg",
                "stop_limit_leg",
            ),
            (ORDER_UNSUPPORTED, _CRYPTO_DISABLED_REASON),
        ),
    }

    def __init__(
        self,
        config: dict[str, Any],
        data_source: Any = None,
        connect_stream: bool = True,
        *,
        trading_client: Any = None,
        start_orders_thread: bool = True,
        option_source: Any = None,
        enable_account_stream: bool = True,
        **kwargs: Any,
    ):
        self._tastytrade_config = dict(config)
        self.account_number = str(config.get("ACCOUNT_NUMBER") or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9-]+", self.account_number):
            raise ValueError("Select a tastytrade ACCOUNT_NUMBER")
        self.is_paper = sandbox_mode(config.get("IS_SANDBOX", True))
        self._owns_client = trading_client is None
        self.trading_client = trading_client if trading_client is not None else TastytradeClient(config)
        if getattr(self.trading_client, "sandbox", self.is_paper) != self.is_paper:
            raise ValueError("tastytrade account environment mismatch")

        self._verified = False
        self._selection_lock = Lock()
        self._replaced_to_active: dict[str, str] = {}
        self._cancel_pending: set[str] = set()
        self._poll_index = 0
        self._closed_order_read_days: int | None = None
        self._enable_account_stream = bool(enable_account_stream)
        self._events: Any = None
        self._events_thread: Thread | None = None
        self.order_event_state = "disabled"

        self._external_data_source = data_source
        self._contracts = (
            data_source
            if isinstance(data_source, TastytradeData)
            else TastytradeData(config, data_client=self.trading_client)
        )
        super().__init__(
            "Tastytrade",
            connect_stream=connect_stream,
            data_source=data_source or self._contracts,
            option_source=option_source,
            start_orders_thread=start_orders_thread,
            **kwargs,
        )

    def _order_checkpoint_account_identity(self) -> dict[str, Any]:
        return {"account_number": self.account_number, "sandbox": self.is_paper}

    def export_order_state(self, strategy: Any = None) -> dict[str, Any]:
        state = super().export_order_state(strategy=strategy)
        exported_ids: set[str] = set()

        def _collect_ids(rows: list[dict[str, Any]]) -> None:
            for row in rows:
                oid = row.get("identifier")
                if oid is not None:
                    exported_ids.add(str(oid))
                _collect_ids(row.get("child_orders") or [])

        _collect_ids(state.get("orders") or [])
        with self._lock:
            lineage = {
                old_id: new_id
                for old_id, new_id in self._replaced_to_active.items()
                if new_id in exported_ids or old_id in exported_ids
            }
        if lineage:
            state["replacement_lineage"] = lineage
        return state

    def restore_order_state(self, state: dict[str, Any], strategy: Any = None) -> None:
        super().restore_order_state(state, strategy=strategy)
        lineage = state.get("replacement_lineage")
        with self._lock:
            if isinstance(lineage, dict):
                for old_id, new_id in lineage.items():
                    if old_id and new_id:
                        self._replaced_to_active[str(old_id)] = str(new_id)
            for order in self.get_all_orders():
                params = order.custom_params or {}
                prior_ids = params.get("_tastytrade_replaced_ids") or []
                for old_id in prior_ids:
                    if old_id and order.identifier:
                        self._replaced_to_active[str(old_id)] = str(order.identifier)
                replaces = getattr(order, "replaces", None)
                if replaces and order.identifier:
                    self._replaced_to_active[str(replaces)] = str(order.identifier)

    def _resolve_active_id(self, identifier: Any) -> str:
        current = str(identifier)
        seen = {current}
        with self._lock:
            while current in self._replaced_to_active:
                nxt = self._replaced_to_active[current]
                if nxt in seen:
                    break
                seen.add(nxt)
                current = nxt
        return current

    def _select_account(self) -> None:
        with self._selection_lock:
            if self._verified:
                return
            if hasattr(self.trading_client, "request_paginated"):
                rows = self.trading_client.request_paginated("/customers/me/accounts")
            else:
                resp = self.trading_client.request("GET", "/customers/me/accounts")
                rows = resp.get("items") if isinstance(resp, dict) else resp
            if not isinstance(rows, list):
                raise ValueError("Selected tastytrade account is unavailable")
            matches = [
                r
                for r in rows
                if isinstance(r, dict)
                and isinstance(r.get("account"), dict)
                and r["account"].get("account-number") == self.account_number
                and not r["account"].get("is-closed")
            ]
            if len(matches) != 1:
                raise ValueError("Selected tastytrade account is unavailable")
            self._verified = True

    def _request(self, method: str, path: str, body: Any = None, params: dict[str, Any] | None = None) -> Any:
        self._select_account()
        full_path = "/accounts/" + self.account_number + path
        if params is not None:
            return self.trading_client.request(method, full_path, body, params=params)
        return self.trading_client.request(method, full_path, body)

    def get_trading_status(self) -> dict[str, Any]:
        """Read account trading permissions (margin, options level, futures, closing-only)."""
        return self._request("GET", "/trading-status")

    def _get_balances_at_broker(self, quote_asset: Asset | None, strategy: Any) -> tuple[float, float, float]:
        row = self._request("GET", "/balances")
        currency = row.get("currency")
        if quote_asset is not None and currency and currency != quote_asset.symbol:
            raise ValueError("Unexpected tastytrade currency")
        cash = require_number(row.get("cash-balance"), "cash-balance")
        total = require_number(row.get("net-liquidating-value"), "net-liquidating-value")
        return float(cash), float(total - cash), float(total)

    def get_historical_account_value(self):
        raise NotImplementedError("Historical account values are unavailable in tastytrade certification")

    def _pull_positions(self, strategy: Any) -> list[Position]:
        self._select_account()
        path = "/accounts/" + self.account_number + "/positions"
        if hasattr(self.trading_client, "request_paginated"):
            items = self.trading_client.request_paginated(path)
        else:
            resp = self.trading_client.request("GET", path)
            items = resp.get("items") if isinstance(resp, dict) else resp
        if not isinstance(items, list):
            raise TastytradeError(0, "invalid-positions-response")

        strategy_name = self._strategy_name_from_input(strategy)
        positions: list[Position] = []
        for row in items:
            qty = require_number(row.get("quantity"), "position quantity")
            if not qty:
                continue
            direction = row.get("quantity-direction")
            sign = {"Long": 1, "Short": -1}.get(direction)
            if sign is None:
                raise ValueError(f"Unrecognized tastytrade position quantity-direction: {direction!r}")
            positions.append(Position(strategy_name, asset_for(row), qty.copy_abs() * sign))
        return positions

    def _pull_position(self, strategy: Any, asset: Asset) -> Position | None:
        return next((p for p in self._pull_positions(strategy) if p.asset == asset), None)

    def _leg(self, order: Order) -> dict[str, Any]:
        asset = order.asset
        if asset.asset_type == Asset.AssetType.STOCK:
            kind = "Equity"
        elif asset.asset_type == Asset.AssetType.OPTION:
            underlier = getattr(asset, "underlying_asset", None)
            if underlier is not None and underlier.asset_type in (
                Asset.AssetType.FUTURE,
                Asset.AssetType.CONT_FUTURE,
                Asset.AssetType.CRYPTO_FUTURE,
            ):
                kind = "Future Option"
            else:
                kind = "Equity Option"
        elif asset.asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE):
            kind = "Future"
        else:
            raise ValueError(f"Expected an equity, listed option, or future; got {asset.asset_type}")

        quantity = require_number(positive(order.quantity, "quantity"), "quantity")
        if quantity % 1:
            raise ValueError("tastytrade quantity orders require whole units")

        if kind == "Future":
            if order.is_buy_order():
                action = "Buy"
            elif order.is_sell_order():
                action = "Sell"
            else:
                raise ValueError(f"Unsupported tastytrade future order side: {order.side}")
        else:
            action = _SIDES.get(order.side)
            if action is None and kind == "Equity" and order.side in (Order.OrderSide.BUY, Order.OrderSide.SELL):
                action = "Buy to Open" if order.side == Order.OrderSide.BUY else "Sell to Close"
            if action is None:
                raise ValueError("Expected explicit opening or closing intent")

        return {
            "instrument-type": kind,
            "symbol": self._contracts.symbol(asset),
            "quantity": int(quantity),
            "action": action,
        }

    @staticmethod
    def _resolve_duration(order: Order, wire_order_type: str) -> str:
        raw_tif = str(order.time_in_force or "day").strip().lower()
        duration = _DURATIONS.get(raw_tif)
        if wire_order_type == "Market" and duration == "GTC":
            if not getattr(order, "time_in_force_defaulted", False):
                raise ValueError("tastytrade does not allow GTC market orders")
            duration = "Day"
        if not duration:
            raise ValueError(f"Unsupported tastytrade duration: {order.time_in_force!r}")
        return duration

    def _build_order(self, order: Order, *, allow_nested_child: bool = False) -> dict[str, Any]:
        if not allow_nested_child and (
            order.child_orders or order.order_class not in (None, Order.OrderClass.SIMPLE)
        ):
            raise ValueError("Use a supported native tastytrade order")

        kind = _TYPES.get(order.order_type)
        if not kind:
            raise ValueError(f"Unsupported tastytrade order type: {order.order_type!r}")
        duration = self._resolve_duration(order, kind)

        body: dict[str, Any] = {
            "time-in-force": duration,
            "order-type": kind,
            "legs": [self._leg(order)],
        }
        if not allow_nested_child:
            body["external-identifier"] = str(order.identifier)
        if duration == "GTD":
            gtd = order.good_till_date
            if not gtd:
                raise ValueError("GTD needs a good_till_date")
            body["gtc-date"] = gtd.strftime("%Y-%m-%d") if hasattr(gtd, "strftime") else str(gtd)[:10]

        if kind in ("Limit", "Stop Limit"):
            limit_val = order.limit_price if kind == "Limit" else order.stop_limit_price
            body["price"] = positive(limit_val, "limit price")
            body["price-effect"] = "Debit" if order.is_buy_order() else "Credit"
        if kind in ("Stop", "Stop Limit"):
            body["stop-trigger"] = positive(order.stop_price, "stop trigger")
        return body

    def _ensure_complex_children(self, order: Order) -> list[Order]:
        if order.child_orders:
            return list(order.child_orders)

        children: list[Order] = []
        if order.order_class == Order.OrderClass.OCO:
            if order.limit_price is not None:
                children.append(
                    Order(
                        order.strategy,
                        order.asset,
                        order.quantity,
                        order.side,
                        order_type=Order.OrderType.LIMIT,
                        limit_price=order.limit_price,
                        time_in_force=order.time_in_force,
                        good_till_date=order.good_till_date,
                    )
                )
            if order.stop_price is not None:
                stop_type = (
                    Order.OrderType.STOP_LIMIT if order.stop_limit_price is not None else Order.OrderType.STOP
                )
                children.append(
                    Order(
                        order.strategy,
                        order.asset,
                        order.quantity,
                        order.side,
                        order_type=stop_type,
                        stop_price=order.stop_price,
                        stop_limit_price=order.stop_limit_price,
                        time_in_force=order.time_in_force,
                        good_till_date=order.good_till_date,
                    )
                )
        elif order.order_class in (Order.OrderClass.BRACKET, Order.OrderClass.OTO):
            exit_side = Order.OrderSide.SELL_TO_CLOSE if order.is_buy_order() else Order.OrderSide.BUY_TO_CLOSE
            if order.secondary_limit_price is not None:
                children.append(
                    Order(
                        order.strategy,
                        order.asset,
                        order.quantity,
                        exit_side,
                        order_type=Order.OrderType.LIMIT,
                        limit_price=order.secondary_limit_price,
                        time_in_force=order.time_in_force,
                        good_till_date=order.good_till_date,
                    )
                )
            if order.secondary_stop_price is not None:
                stop_type = (
                    Order.OrderType.STOP_LIMIT
                    if order.secondary_stop_limit_price is not None
                    else Order.OrderType.STOP
                )
                children.append(
                    Order(
                        order.strategy,
                        order.asset,
                        order.quantity,
                        exit_side,
                        order_type=stop_type,
                        stop_price=order.secondary_stop_price,
                        stop_limit_price=order.secondary_stop_limit_price,
                        time_in_force=order.time_in_force,
                        good_till_date=order.good_till_date,
                    )
                )

        if len(children) == 2:
            children[0].dependent_order = children[1]
            children[1].dependent_order = children[0]
        order.child_orders = children
        return children

    def _build_complex_order(self, order: Order) -> dict[str, Any]:
        group = order.order_class
        children = self._ensure_complex_children(order)

        if group == Order.OrderClass.OCO:
            if len(children) != 2:
                raise ValueError("tastytrade OCO requires exactly 2 sibling orders")
            return {
                "type": "OCO",
                "orders": [self._build_order(child, allow_nested_child=True) for child in children],
            }

        if group == Order.OrderClass.OTO:
            if len(children) != 1:
                raise ValueError("tastytrade OTO requires a trigger order and 1 contingent child order")
            trigger = self._build_order(order, allow_nested_child=True)
            trigger.pop("external-identifier", None)
            return {
                "type": "OTO",
                "trigger-order": trigger,
                "orders": [self._build_order(children[0], allow_nested_child=True)],
            }

        if group == Order.OrderClass.BRACKET:
            if len(children) not in (2, 4, 6):
                raise ValueError("tastytrade OTOCO bracket requires 2, 4, or 6 contingent exit orders")
            trigger = self._build_order(order, allow_nested_child=True)
            trigger.pop("external-identifier", None)
            return {
                "type": "OTOCO",
                "trigger-order": trigger,
                "orders": [self._build_order(child, allow_nested_child=True) for child in children],
            }

        raise ValueError(f"Unsupported tastytrade complex order class: {group!r}")

    def _build_multileg_order(
        self,
        orders: list[Order],
        *,
        order_type: str | None = None,
        duration: str = "day",
        price: Any = None,
        external_identifier: str | None = None,
    ) -> tuple[Order, dict[str, Any]]:
        if not orders or not (2 <= len(orders) <= 4):
            raise ValueError("tastytrade multi-leg orders support 2 to 4 legs")

        for leg in orders:
            self.resolve_option_order_intent(leg)

        leg_payloads = [self._leg(leg) for leg in orders]
        symbols = [lp["symbol"] for lp in leg_payloads]
        if len(set(symbols)) != len(symbols):
            raise ValueError("tastytrade multi-leg orders require distinct leg symbols")

        package_quantity, _ratios = get_multileg_quantity_units(leg.quantity for leg in orders)

        kind_lower = str(order_type or "limit").strip().lower()
        if kind_lower == "market":
            raise ValueError("tastytrade multi-leg orders require a net limit price (market spreads are unsupported)")

        if kind_lower == "debit":
            if price is None:
                raise ValueError("tastytrade debit multi-leg order requires a positive net price")
            net_price = require_number(price, "package net price").copy_abs()
            if net_price <= 0:
                raise ValueError("tastytrade debit multi-leg order requires a positive net price")
            price_effect = "Debit"
            side = Order.OrderSide.BUY
        elif kind_lower == "credit":
            if price is None:
                raise ValueError("tastytrade credit multi-leg order requires a positive net price")
            net_price = require_number(price, "package net price").copy_abs()
            if net_price <= 0:
                raise ValueError("tastytrade credit multi-leg order requires a positive net price")
            price_effect = "Credit"
            side = Order.OrderSide.SELL
        elif kind_lower == "even":
            net_price = Decimal("0")
            price_effect = "Debit"
            side = Order.OrderSide.BUY
        elif kind_lower == "limit":
            if price is None:
                raise ValueError("tastytrade limit multi-leg order requires a net price")
            signed = require_number(price, "package net price")
            net_price = signed.copy_abs()
            price_effect = "Credit" if signed < 0 else "Debit"
            side = Order.OrderSide.SELL if signed < 0 else Order.OrderSide.BUY
        else:
            raise ValueError(f"Unsupported tastytrade multi-leg order_type: {order_type!r}")

        tif = _DURATIONS.get(str(duration or "day").strip().lower())
        if not tif:
            raise ValueError(f"Unsupported tastytrade duration: {duration!r}")

        parent = Order(
            orders[0].strategy,
            Asset(orders[0].asset.symbol, asset_type=Asset.AssetType.MULTILEG),
            package_quantity,
            side,
            order_type=Order.OrderType.LIMIT,
            order_class=Order.OrderClass.MULTILEG,
            child_orders=list(orders),
            limit_price=float(net_price),
            time_in_force=tif.lower(),
            tag=orders[0].tag,
            custom_params={"_tastytrade_price_effect": price_effect},
        )
        if external_identifier:
            parent.identifier = str(external_identifier)
        Broker._mark_local_order_ownership(parent)

        body: dict[str, Any] = {
            "time-in-force": tif,
            "order-type": "Limit",
            "price": format(net_price, "f"),
            "price-effect": price_effect,
            "legs": leg_payloads,
            "external-identifier": str(parent.identifier),
        }
        return parent, body

    def preview_order(self, order: Order) -> dict[str, Any]:
        """Ask tastytrade to dry-run validate a simple or complex order without placing it."""
        if order.order_class in (Order.OrderClass.OCO, Order.OrderClass.OTO, Order.OrderClass.BRACKET):
            return self._request("POST", "/complex-orders/dry-run", self._build_complex_order(order))
        return self._request("POST", "/orders/dry-run", self._build_order(order))

    def preview_multileg_order(
        self,
        orders: list[Order],
        *,
        order_type: str = "debit",
        duration: str = "day",
        price: Any = None,
    ) -> dict[str, Any]:
        """Dry-run validate a 2–4 leg option spread without placing it."""
        _, body = self._build_multileg_order(orders, order_type=order_type, duration=duration, price=price)
        return self._request("POST", "/orders/dry-run", body)

    def _submit_order(self, order: Order) -> Order:
        if order.order_class in (Order.OrderClass.OCO, Order.OrderClass.OTO, Order.OrderClass.BRACKET):
            return self._place_complex(order, self._build_complex_order(order))
        return self._place(order, self._build_order(order))

    def _submit_orders(
        self,
        orders: list[Order],
        is_multileg: bool = False,
        order_type: str | None = None,
        duration: str = "day",
        price: Any = None,
        **kwargs: Any,
    ) -> list[Order]:
        if not is_multileg:
            return [self.submit_order(order) for order in orders]
        if not orders:
            return []
        parent, body = self._build_multileg_order(
            orders,
            order_type=order_type,
            duration=duration,
            price=price,
            external_identifier=kwargs.get("external_identifier"),
        )
        return [self._place(parent, body)]

    def _place(self, order: Order, body: dict[str, Any]) -> Order:
        self._select_account()
        external_id = str(body["external-identifier"])
        with self._lock:
            if self.get_tracked_order(order.identifier) is not None:
                raise ValueError("Order is already tracked")
            params = dict(order.custom_params or {})
            params["_tastytrade_external_identifier"] = external_id
            order.custom_params = params
            self._unprocessed_orders.append(order)

        try:
            result = self._request("POST", "/orders", body)
            row = result.get("order", result) if isinstance(result, dict) else {}
            native = _id(row["id"])
        except (TastytradeError, KeyError, TypeError, ValueError, AttributeError) as exc:
            if isinstance(exc, TastytradeError) and not exc.uncertain:
                with self._lock:
                    self._unprocessed_orders.remove(order.identifier, key="identifier")
                order.set_error(exc)
                self._process_trade_event(order, self.ERROR_ORDER, error=str(exc))
                return order
            try:
                matches = [
                    r
                    for r in self._pull_broker_all_orders()
                    if r.get("external-identifier") == external_id
                ]
                (row,) = matches
                native = _id(row["id"])
            except (TastytradeError, KeyError, ValueError, TypeError, AttributeError):
                order.status = Order.OrderStatus.SUBMITTED
                raise TastytradeSubmissionUncertain(
                    "Check the original tastytrade external identifier before retrying",
                    status=getattr(exc, "status", 0),
                ) from None

        with self._lock:
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            order.identifier = native
            order.time_in_force = body["time-in-force"].lower()
            if row.get("status"):
                order.broker_status = row["status"]
            order.update_raw({"id": native, "external-identifier": external_id})
            for child in order.child_orders or ():
                child.parent_identifier = native
            self._process_new_order(order)
        return order

    def _place_complex(self, order: Order, body: dict[str, Any]) -> Order:
        self._select_account()
        external_id = str(order.identifier)
        with self._lock:
            if self.get_tracked_order(order.identifier, use_placeholders=True) is not None:
                raise ValueError("Order is already tracked")
            params = dict(order.custom_params or {})
            params["_tastytrade_external_identifier"] = external_id
            order.custom_params = params
            self._unprocessed_orders.append(order)

        try:
            result = self._request("POST", "/complex-orders", body)
            complex_row = result.get("complex-order", result) if isinstance(result, dict) else {}
            complex_id = _id(complex_row["id"])
            trigger_row = complex_row.get("trigger-order")
            child_rows = complex_row.get("orders") or []
            if len(child_rows) != len(order.child_orders or ()):
                raise ValueError("Unexpected tastytrade complex order leg count")
        except (TastytradeError, KeyError, TypeError, ValueError, AttributeError) as exc:
            if isinstance(exc, TastytradeError) and not exc.uncertain:
                with self._lock:
                    self._unprocessed_orders.remove(order.identifier, key="identifier")
                order.set_error(exc)
                self._process_trade_event(order, self.ERROR_ORDER, error=str(exc))
                return order
            order.status = Order.OrderStatus.SUBMITTED
            raise TastytradeSubmissionUncertain(
                "Check tastytrade complex orders before retrying",
                status=getattr(exc, "status", 0),
            ) from None

        with self._lock:
            self._unprocessed_orders.remove(order.identifier, key="identifier")
            params = dict(order.custom_params or {})
            params["_tastytrade_complex_order_id"] = complex_id
            order.custom_params = params
            if order.order_class == Order.OrderClass.OCO:
                order.identifier = complex_id
                order.update_raw({"id": complex_id, "complex-order-id": complex_id, "type": "OCO"})
                self._process_placeholder_order(order)
            else:
                trigger_id = _id((trigger_row or {})["id"])
                order.identifier = trigger_id
                if isinstance(trigger_row, dict) and trigger_row.get("status"):
                    order.broker_status = trigger_row["status"]
                order.update_raw({
                    "id": trigger_id,
                    "complex-order-id": complex_id,
                    "external-identifier": external_id,
                    "type": body["type"],
                })
                self._process_new_order(order)

            for child, crow in zip(order.child_orders or (), child_rows):
                cid = _id(crow["id"])
                child.identifier = cid
                child.parent_identifier = order.identifier
                if crow.get("status"):
                    child.broker_status = crow["status"]
                cparams = dict(child.custom_params or {})
                cparams["_tastytrade_complex_order_id"] = complex_id
                child.custom_params = cparams
                child.update_raw({"id": cid, "complex-order-id": complex_id})
                self._process_new_order(child)
        return order

    def _build_replacement_body(
        self,
        order: Order,
        *,
        limit_price: float | None = None,
        stop_price: float | None = None,
    ) -> dict[str, Any]:
        if order.order_class == Order.OrderClass.MULTILEG and order.child_orders:
            if limit_price is None or stop_price is not None:
                raise ValueError("tastytrade multi-leg replacement supports net limit_price only")
            price_effect = (order.custom_params or {}).get("_tastytrade_price_effect")
            if price_effect not in ("Debit", "Credit"):
                price_effect = "Credit" if order.is_sell_order() else "Debit"
            tif = _DURATIONS.get(str(order.time_in_force or "day").strip().lower(), "Day")
            return {
                "time-in-force": tif,
                "order-type": "Limit",
                "price": positive(abs(limit_price), "limit price"),
                "price-effect": price_effect,
                "legs": [self._leg(leg) for leg in order.child_orders],
                "external-identifier": str(uuid4()),
            }

        body = self._build_order(order, allow_nested_child=True)
        wire_type = body["order-type"]
        if limit_price is not None:
            if wire_type not in ("Limit", "Stop Limit"):
                raise ValueError("Order has no limit price to replace")
            body["price"] = positive(limit_price, "limit price")
        if stop_price is not None:
            if wire_type not in ("Stop", "Stop Limit"):
                raise ValueError("Order has no stop trigger to replace")
            body["stop-trigger"] = positive(stop_price, "stop trigger")
        body["external-identifier"] = str(uuid4())
        return body

    def _follow_replacement_chain(self, row: dict[str, Any], *, max_hops: int = 8) -> dict[str, Any]:
        """Follow replacing-order-id links cycle-safely to discover the latest successor."""
        current = row
        seen = {str(current.get("id"))}
        for _ in range(max_hops):
            successor_id = current.get("replacing-order-id")
            if not successor_id:
                break
            sid = _id(successor_id)
            if sid in seen:
                break
            seen.add(sid)
            nxt = self._pull_broker_order(sid)
            if not isinstance(nxt, dict) or not nxt.get("id"):
                break
            current = nxt
        return current

    def _apply_replacement_identity(self, order: Order, original_id: str, row: dict[str, Any], observed: Order) -> None:
        """Update tracked Order in-place to the confirmed replacement ID and preserve lineage."""
        new_id = observed.identifier
        with self._lock:
            self._replaced_to_active[original_id] = new_id
            order.replaces = original_id
            order.identifier = new_id
            if observed.limit_price is not None:
                order.limit_price = observed.limit_price
            if observed.stop_price is not None:
                order.stop_price = observed.stop_price
            if observed.stop_limit_price is not None:
                order.stop_limit_price = observed.stop_limit_price
            if observed.broker_status:
                order.broker_status = observed.broker_status

            params = dict(order.custom_params or {})
            replaced_ids = list(params.get("_tastytrade_replaced_ids") or [])
            if original_id not in replaced_ids:
                replaced_ids.append(original_id)
            params["_tastytrade_replaced_ids"] = replaced_ids
            if row.get("external-identifier"):
                params["_tastytrade_external_identifier"] = row["external-identifier"]
            order.custom_params = params

            order.update_raw({
                "id": new_id,
                "replaces-order-id": original_id,
                "external-identifier": row.get("external-identifier"),
            })
            for child in order.child_orders or ():
                child.parent_identifier = new_id

            # Ensure the order remains indexed in tracked buckets under its new identifier.
            if self.get_tracked_order(new_id, use_placeholders=True) is None:
                self._process_new_order(order)

    def _modify_order(
        self,
        order: Order,
        limit_price: float | None = None,
        stop_price: float | None = None,
        *,
        quantity: Any = None,
    ) -> Order:
        if quantity is not None:
            requested_qty = require_number(quantity, "quantity")
            current_qty = require_number(order.quantity, "current quantity")
            if requested_qty != current_qty:
                raise ValueError("tastytrade order replacement does not support changing quantity")
        if limit_price is None and stop_price is None:
            raise ValueError("tastytrade order replacement requires limit_price or stop_price")

        body = self._build_replacement_body(order, limit_price=limit_price, stop_price=stop_price)
        original = _id(self._resolve_active_id(order.identifier))

        # A lost PUT reply may mean the original is already canceled and a
        # replacement is live. Never retry PUT on uncertain 5xx/timeout errors;
        # only retry bounded when tastytrade returns a deterministic 422
        # cannot_update_order while the order is still in-flight (Received/Routed)
        # with no successor yet.
        result: Any = None
        for attempt in range(5):
            try:
                result = self._request("PUT", "/orders/" + original, body)
                break
            except TastytradeError as exc:
                if not exc.uncertain:
                    existing_row = None
                    try:
                        existing_row = self._pull_broker_order(original)
                    except Exception:
                        existing_row = None
                    if (
                        exc.status == 422
                        and (exc.code in _IN_FLIGHT_UPDATE_CODES or not exc.code)
                        and attempt < 4
                        and isinstance(existing_row, dict)
                        and not existing_row.get("replacing-order-id")
                        and _is_in_flight_row(existing_row, action="modify")
                    ):
                        time.sleep(min(1.5, 0.5 + 0.25 * attempt))
                        continue
                    # Reconcile if order already filled/canceled before rejection.
                    try:
                        if isinstance(existing_row, dict) and existing_row.get("status") in _TERMINAL_WIRE_STATES:
                            final_row = self._follow_replacement_chain(existing_row)
                            if str(final_row.get("id")) == original:
                                parsed = self._parse_broker_order(final_row, order.strategy)
                                if parsed is not None:
                                    with self._lock:
                                        self._apply_direct_order_observation(order, parsed)
                    except Exception:
                        pass
                    raise
                result = {}
                break

        try:
            row = result.get("order", result) if isinstance(result, dict) else {}
            if not row.get("id") or str(row["id"]) == original or "legs" not in row:
                previous = self._pull_broker_order(original)
                successor = previous.get("replacing-order-id") if isinstance(previous, dict) else None
                if successor is not None:
                    row = self._pull_broker_order(_id(successor))
                else:
                    live_rows = self._pull_broker_all_orders()
                    matches = [
                        item
                        for item in live_rows
                        if str(item.get("replaces-order-id")) == original
                        or item.get("external-identifier") == body["external-identifier"]
                    ]
                    (row,) = matches
            if not isinstance(row, dict) or str(row.get("id")) == original:
                raise ValueError("Unverified replacement")
            replaces_wire = row.get("replaces-order-id")
            if replaces_wire is not None and str(replaces_wire) != original:
                raise ValueError("Replacement lineage mismatch")
            observed = self._parse_broker_order(row, order.strategy)
            if observed is None:
                raise ValueError("Unable to parse replacement order")
        except (TastytradeError, KeyError, ValueError, TypeError, AttributeError, ArithmeticError):
            raise TastytradeSubmissionUncertain(
                "Reconcile tastytrade order and its replacement before retrying"
            ) from None

        self._apply_replacement_identity(order, original, row, observed)
        return order

    def cancel_order(self, order: Order) -> Any:
        # Always contact the broker (never silently no-op on local CANCELLING status).
        complex_id = (order.custom_params or {}).get("_tastytrade_complex_order_id")
        if order.order_class in (Order.OrderClass.OCO, Order.OrderClass.OTO, Order.OrderClass.BRACKET) and complex_id:
            cid = _id(complex_id)
            for attempt in range(3):
                try:
                    return self._request("DELETE", "/complex-orders/" + cid)
                except TastytradeError as exc:
                    if not (exc.uncertain and attempt < 2):
                        if order.order_class == Order.OrderClass.OCO:
                            raise
                        break
                    time.sleep(0.4 * (attempt + 1))

        orig_active_id = _id(self._resolve_active_id(order.identifier))
        active_id = orig_active_id
        with self._lock:
            if orig_active_id in self._cancel_pending:
                return None
            self._cancel_pending.add(orig_active_id)

        try:
            for attempt in range(7):
                try:
                    return self._request("DELETE", "/orders/" + active_id)
                except TastytradeError as exc:
                    # On 400/404/409/422 or uncertain 5xx/429, inspect exact order state and
                    # follow any replacing-order-id successor link before deciding outcome.
                    if exc.status in (400, 404, 409, 422) or exc.uncertain:
                        try:
                            raw_row = self._pull_broker_order(active_id)
                        except (TastytradeError, ValueError):
                            raw_row = None

                        final_row = None
                        if isinstance(raw_row, dict) and raw_row.get("id"):
                            final_row = self._follow_replacement_chain(raw_row)
                            final_id = _id(final_row["id"])
                            final_status = str(final_row.get("status") or "")

                            # If replaced by a live successor, adopt successor ID and loop to cancel it cleanly.
                            if final_id != active_id:
                                parsed_succ = self._parse_broker_order(final_row, order.strategy)
                                if parsed_succ is not None:
                                    self._apply_replacement_identity(order, active_id, final_row, parsed_succ)
                                    if final_status not in _TERMINAL_WIRE_STATES:
                                        active_id = final_id
                                        continue
                                    with self._lock:
                                        self._apply_direct_order_observation(order, parsed_succ)
                                    return None

                            # Same order is already terminal (Filled / Cancelled / Expired / Rejected):
                            # reconcile truthful status & fills without corrupting state.
                            # Never treat "Replaced" as canceled when its successor is unresolved.
                            if final_status in _TERMINAL_WIRE_STATES and not (
                                final_status == "Replaced" and final_row.get("replacing-order-id")
                            ):
                                try:
                                    parsed = self._parse_broker_order(final_row, order.strategy)
                                except ValueError:
                                    parsed = None
                                if parsed is not None and _is_terminal_order(parsed):
                                    with self._lock:
                                        self._apply_direct_order_observation(order, parsed)
                                    return None

                        # During live market hours (especially options), tastytrade's OMS can return
                        # 422 cannot_update_order while an order is in-flight, contingent, or not yet
                        # indexed on /orders/live. Since terminal orders were already reconciled above
                        # and DELETE is idempotent, retry bounded while the order is not terminal.
                        if (
                            exc.status == 422
                            and (exc.code in _IN_FLIGHT_UPDATE_CODES or not exc.code)
                            and attempt < 6
                            and (final_row is None or str(final_row.get("status") or "") not in _TERMINAL_WIRE_STATES)
                        ):
                            time.sleep(min(1.5, 0.5 + 0.25 * attempt))
                            continue

                        # DELETE is idempotent: if transient 5xx/429 left the order open, retry cleanly.
                        if exc.uncertain and attempt < 6:
                            time.sleep(min(1.5, 0.4 * (attempt + 1)))
                            continue
                    raise
        finally:
            with self._lock:
                self._cancel_pending.discard(orig_active_id)

    def set_closed_order_read_window(self, days: int | None) -> None:
        self._closed_order_read_days = days

    def _pull_broker_order(self, identifier: Any) -> dict[str, Any] | None:
        resolved = self._resolve_active_id(identifier)
        if resolved.isdecimal():
            target_id = _id(resolved)
            try:
                return self._request("GET", "/orders/" + target_id)
            except TastytradeError as exc:
                # Tastytrade certification (and occasional order-api faults) return 500 on
                # GET /orders/{id} while GET /orders/live returns the full order object.
                if exc.status >= 500 or exc.status == 404:
                    for row in self._pull_broker_all_orders():
                        if str(row.get("id")) == target_id:
                            return row
                    if exc.status == 404:
                        return None
                raise
        rows = [r for r in self._pull_broker_all_orders() if r.get("external-identifier") == resolved]
        if len(rows) > 1:
            raise ValueError("Ambiguous tastytrade external identifier")
        return rows[0] if rows else None

    def _pull_broker_all_orders(self) -> list[dict[str, Any]]:
        if isinstance(self.trading_client, TastytradeClient):
            self._select_account()
            items = list(self.trading_client.request_paginated("/accounts/" + self.account_number + "/orders/live"))
        else:
            live = self._request("GET", "/orders/live")
            items = list(live.get("items") or []) if isinstance(live, dict) else []
        if self._closed_order_read_days:
            start_date = (datetime.now(timezone.utc) - timedelta(days=int(self._closed_order_read_days))).strftime(
                "%Y-%m-%d"
            )
            path = "/accounts/" + self.account_number + "/orders"
            self._select_account()
            if hasattr(self.trading_client, "request_paginated"):
                hist = self.trading_client.request_paginated(path, params={"start-date": start_date})
            else:
                hresp = self.trading_client.request("GET", path, params={"start-date": start_date})
                hist = list(hresp.get("items") or []) if isinstance(hresp, dict) else []
            seen = {str(item.get("id")) for item in items if item.get("id") is not None}
            for row in hist:
                rid = str(row.get("id")) if row.get("id") is not None else None
                if rid and rid not in seen:
                    seen.add(rid)
                    items.append(row)
        return items

    def _parse_single_leg_side(self, asset: Asset, wire_action: str) -> Order.OrderSide:
        if asset.asset_type == Asset.AssetType.FUTURE:
            side = _WIRE_TO_FUTURE_SIDE.get(wire_action)
        elif asset.asset_type == Asset.AssetType.STOCK:
            side = _WIRE_TO_STOCK_SIDE.get(wire_action)
        else:
            side = _WIRE_TO_OPTION_SIDE.get(wire_action)
        if side is None:
            raise ValueError(f"Unrecognized tastytrade order action {wire_action!r} for {asset.asset_type}")
        return side

    def _parse_broker_order(
        self,
        response: dict[str, Any],
        strategy_name: str,
        strategy_object: Any = None,
    ) -> Order | None:
        if not isinstance(response, dict):
            return None
        if response.get("account-number", self.account_number) != self.account_number:
            raise ValueError("Wrong tastytrade account")

        legs = response.get("legs") or []
        if not legs:
            return None

        wire_status = str(response.get("status") or "")
        state = _STATES.get(wire_status, "unknown")
        wire_type = str(response.get("order-type") or "")
        kind = _WIRE_TO_TYPE.get(wire_type)
        if kind is None:
            raise ValueError(f"Unrecognized tastytrade order-type: {wire_type!r}")
        tif = str(response.get("time-in-force") or "day").lower()
        native_id = _id(response["id"])

        if len(legs) > 1:
            return self._parse_multileg_broker_order(response, strategy_name, native_id, state, kind, tif)

        leg = legs[0]
        asset = asset_for(leg)
        side = self._parse_single_leg_side(asset, str(leg.get("action") or ""))
        qty = require_number(leg.get("quantity"), "leg quantity")
        fills = leg.get("fills") or []
        filled = sum((require_number(f.get("quantity"), "fill quantity") for f in fills), Decimal(0))
        cost = sum(
            (
                require_number(f.get("quantity"), "fill quantity")
                * require_number(f.get("fill-price"), "fill price")
                for f in fills
            ),
            Decimal(0),
        )
        if state == "fill" and filled != qty:
            raise ValueError("Incomplete tastytrade execution detail")
        if state in ("open", "submitted", "cancelling", "pending_replace") and Decimal(0) < filled < qty:
            state = "partial_fill"

        prices: dict[str, Any] = {}
        if kind in (Order.OrderType.LIMIT, Order.OrderType.STOP_LIMIT) and response.get("price") not in (None, ""):
            price_val = float(require_number(response["price"], "price"))
            prices["limit_price" if kind == Order.OrderType.LIMIT else "stop_limit_price"] = price_val
        if (
            kind in (Order.OrderType.STOP, Order.OrderType.STOP_LIMIT)
            and response.get("stop-trigger") not in (None, "")
        ):
            prices["stop_price"] = float(require_number(response["stop-trigger"], "stop-trigger"))
        if tif == "gtd" and response.get("gtc-date"):
            gtc_val = response["gtc-date"]
            prices["good_till_date"] = parse_timestamp(gtc_val) or date.fromisoformat(str(gtc_val)[:10])

        result = Order(
            strategy_name,
            asset,
            qty,
            side,
            identifier=native_id,
            status=state,
            time_in_force=tif,
            order_type=kind,
            avg_fill_price=float(cost / filled) if filled else None,
            **prices,
        )
        result.filled_quantity = filled
        result.broker_status = wire_status
        result.broker_create_date = parse_timestamp(response.get("received-at") or response.get("created-at"))
        result.broker_update_date = parse_timestamp(response.get("updated-at")) or result.broker_create_date
        if response.get("replaces-order-id") is not None:
            result.replaces = str(response["replaces-order-id"])
        if response.get("replacing-order-id") is not None:
            result.replaced_by = str(response["replacing-order-id"])
        result.update_raw({
            "id": result.identifier,
            "external-identifier": response.get("external-identifier"),
            "replaces-order-id": response.get("replaces-order-id"),
            "replacing-order-id": response.get("replacing-order-id"),
            "complex-order-id": response.get("complex-order-id"),
        })
        return result

    def _parse_multileg_broker_order(
        self,
        response: dict[str, Any],
        strategy_name: str,
        native_id: str,
        state: str,
        kind: Order.OrderType,
        tif: str,
    ) -> Order:
        legs = response["legs"]
        children: list[Order] = []
        leg_quantities: list[Decimal] = []
        leg_fill_ratios: list[Decimal] = []
        net_cash_flow = Decimal(0)
        any_fills = False

        for leg in legs:
            asset = asset_for(leg)
            side = self._parse_single_leg_side(asset, str(leg.get("action") or ""))
            qty = require_number(leg.get("quantity"), "leg quantity")
            leg_quantities.append(qty)
            fills = leg.get("fills") or []
            filled = sum((require_number(f.get("quantity"), "fill quantity") for f in fills), Decimal(0))
            cost = sum(
                (
                    require_number(f.get("quantity"), "fill quantity")
                    * require_number(f.get("fill-price"), "fill price")
                    for f in fills
                ),
                Decimal(0),
            )
            if filled:
                any_fills = True
                buy_sides = (
                    Order.OrderSide.BUY,
                    Order.OrderSide.BUY_TO_OPEN,
                    Order.OrderSide.BUY_TO_CLOSE,
                    Order.OrderSide.BUY_TO_COVER,
                )
                sign = Decimal(1) if side in buy_sides else Decimal(-1)
                net_cash_flow += sign * cost
            leg_fill_ratios.append(filled / qty if qty else Decimal(0))
            child = Order(
                strategy_name,
                asset,
                qty,
                side,
                order_type=Order.OrderType.MARKET,
                status=state,
                avg_fill_price=float(cost / filled) if filled else None,
            )
            child.filled_quantity = filled
            child.parent_identifier = native_id
            children.append(child)

        pkg_qty, _ = get_multileg_quantity_units(leg_quantities)
        pkg_qty_dec = require_number(pkg_qty, "package quantity")
        min_fill_ratio = min(leg_fill_ratios) if leg_fill_ratios else Decimal(0)
        filled_packages = (pkg_qty_dec * min_fill_ratio).quantize(Decimal("0.0001"))

        if state == "fill" and not any_fills:
            raise ValueError("Incomplete tastytrade execution detail")
        if state in ("open", "submitted") and Decimal(0) < filled_packages < pkg_qty_dec:
            state = "partial_fill"

        price_effect = str(response.get("price-effect") or "Debit")
        side = Order.OrderSide.SELL if price_effect == "Credit" else Order.OrderSide.BUY
        limit_px = (
            float(require_number(response["price"], "price"))
            if response.get("price") not in (None, "")
            else None
        )
        avg_pkg_price = float((net_cash_flow / filled_packages).copy_abs()) if filled_packages > 0 else None
        underlying_sym = str(response.get("underlying-symbol") or children[0].asset.symbol).upper()

        parent = Order(
            strategy_name,
            Asset(underlying_sym, asset_type=Asset.AssetType.MULTILEG),
            pkg_qty_dec,
            side,
            identifier=native_id,
            status=state,
            time_in_force=tif,
            order_type=kind,
            order_class=Order.OrderClass.MULTILEG,
            child_orders=children,
            limit_price=limit_px,
            avg_fill_price=avg_pkg_price,
            custom_params={"_tastytrade_price_effect": price_effect},
        )
        parent.filled_quantity = filled_packages
        parent.broker_status = str(response.get("status") or "")
        parent.update_raw({
            "id": parent.identifier,
            "external-identifier": response.get("external-identifier"),
            "replaces-order-id": response.get("replaces-order-id"),
            "replacing-order-id": response.get("replacing-order-id"),
        })
        return parent

    def _orders_for_strategy_sync(self, orders: list[Order], strategy: Any) -> list[Order]:
        # Account order lists include manual trades and other strategies.
        # Only locally tracked or explicitly restored IDs establish strategy ownership.
        name = self._strategy_name_from_input(strategy)
        owned: list[Order] = []
        for row in orders:
            tracked = self.get_tracked_order(row.identifier, use_placeholders=True)
            if tracked is not None and tracked.strategy == name:
                owned.append(row)
        return owned

    def _local_orders_for_strategy_sync(self, strategy_name: str) -> list[Order]:
        return [o for o in self.get_all_orders() if o.strategy == strategy_name]

    def _iter_executable_order_tree(self, orders: list[Order]):
        for order in orders:
            if order.order_class == Order.OrderClass.MULTILEG:
                yield order
            else:
                yield from self._iter_order_tree([order])

    def _refresh_tracked_order(self, order: Order) -> bool:
        """Pull authoritative broker state for one tracked order, following replacements."""
        before_id = str(order.identifier)
        lookup_id = self._resolve_active_id(before_id)
        raw_row = self._pull_broker_order(lookup_id)
        if not isinstance(raw_row, dict) or not raw_row.get("id"):
            return False

        final_row = self._follow_replacement_chain(raw_row)
        observed = self._parse_broker_order(final_row, order.strategy)
        if observed is None:
            return False

        with self._lock:
            if str(order.identifier) != before_id:
                # Discard stale poll captured before a concurrent replacement committed.
                return False
            if str(order.identifier) != str(observed.identifier):
                # Either recovered from an uncertain external-identifier submit OR
                # discovered a replacing-order-id successor across a restart!
                ext_id = (order.custom_params or {}).get("_tastytrade_external_identifier") or str(order.identifier)
                if not str(order.identifier).isdecimal():
                    if final_row.get("external-identifier") != ext_id:
                        raise ValueError("Unexpected tastytrade order identity")
                    self._unprocessed_orders.remove(order.identifier, key="identifier")
                    order.identifier = observed.identifier
                    order.update_raw(observed._raw)
                    self._process_new_order(order)
                else:
                    self._apply_replacement_identity(order, str(order.identifier), final_row, observed)
            return bool(self._apply_direct_order_observation(order, observed))

    def _get_stream_object(self):
        return PollingStream(polling_interval=5)

    def _register_stream_events(self):
        self.stream.add_action(self.stream.POLL_EVENT)(self._poll_tracked_orders)
        self.stream.add_action("tastytrade_order_observed")(self._poll_signaled_order)

    def _poll_signaled_order(self, order_id: str) -> None:
        order = self.get_tracked_order(self._resolve_active_id(order_id))
        if order is not None and order.is_active():
            try:
                self._refresh_tracked_order(order)
            except (TastytradeError, KeyError, ValueError, ArithmeticError):
                logger.warning("tastytrade signaled order reconciliation pending")

    def _poll_tracked_orders(self) -> None:
        active = [
            order
            for order in self.get_active_tracked_orders()
            if order.is_active() and order.order_class != Order.OrderClass.OCO
        ]
        if not active:
            return
        start = self._poll_index % len(active)
        batch = (active[start:] + active[:start])[:4]
        self._poll_index += len(batch)
        for order in batch:
            try:
                self._refresh_tracked_order(order)
            except (TastytradeError, KeyError, ValueError, ArithmeticError):
                logger.warning("tastytrade order reconciliation pending")

    def _on_account_event(self, payload: dict[str, Any]) -> None:
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return
        if data.get("account-number") not in (None, self.account_number):
            return
        order_ids: list[str] = []
        if payload.get("type") == "ComplexOrder":
            trig = data.get("trigger-order")
            if isinstance(trig, dict) and trig.get("id") is not None:
                order_ids.append(str(trig["id"]))
            for child in data.get("orders") or ():
                if isinstance(child, dict) and child.get("id") is not None:
                    order_ids.append(str(child["id"]))
        elif data.get("id") is not None:
            order_ids.append(str(data["id"]))

        for oid in order_ids:
            resolved = self._resolve_active_id(oid)
            if self.get_tracked_order(resolved) is not None:
                self.stream.dispatch("tastytrade_order_observed", order_id=resolved)

    def _set_event_state(self, state: str) -> None:
        self.order_event_state = state

    def _start_account_events(self) -> None:
        if not self._enable_account_stream:
            self.order_event_state = "polling"
            return
        streamer_url = getattr(self.trading_client, "streamer_url", None)
        token_fn = getattr(self.trading_client, "access_token", None)
        if not streamer_url or not callable(token_fn):
            self.order_event_state = "polling"
            return
        try:
            self._select_account()
            from lumibot.brokers.tastytrade_events import TastytradeAccountEvents

            self._events = TastytradeAccountEvents(
                streamer_url,
                self.account_number,
                token_fn,
            )
            if not self._stop_event.is_set():
                self._events.run(self._on_account_event, self._set_event_state)
        except (TastytradeError, ImportError, KeyError, ValueError):
            self.order_event_state = "polling"

    def _run_stream(self):
        self._stream_established()
        if self._enable_account_stream:
            self._events_thread = Thread(
                target=self._start_account_events,
                daemon=True,
                name="tastytrade-account-events",
            )
            self._events_thread.start()
        else:
            self.order_event_state = "polling"
        self.stream._run()

    def cleanup_streams(self):
        super().cleanup_streams()
        events = getattr(self, "_events", None)
        if events is not None:
            events.close()
        thread = getattr(self, "_events_thread", None)
        if thread is not None and thread.is_alive():
            thread.join(timeout=2)
        contracts = getattr(self, "_contracts", None)
        if contracts is not None and contracts is not getattr(self, "_external_data_source", None):
            contracts.shutdown()
        if getattr(self, "_owns_client", False) and hasattr(self.trading_client, "close"):
            self.trading_client.close()
