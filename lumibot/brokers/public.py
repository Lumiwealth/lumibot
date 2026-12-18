"""Public.com Trading API broker integration for LumiBot.

Built directly against Public.com's official REST API (``https://api.public.com``)
without third-party broker SDK bloat.

NOTE: Public.com currently does not offer a paper trading sandbox; all API
accounts execute against live brokerage accounts.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from logging import getLogger
from threading import Lock
from typing import Any
from uuid import uuid4

from lumibot.brokers.broker import (
    ORDER_NATIVE,
    ORDER_UNSUPPORTED,
    Broker,
    OrderSubmissionUncertain,
)
from lumibot.entities import Asset, Order, Position
from lumibot.tools.helpers import get_multileg_quantity_units
from lumibot.tools.public_helpers import (
    DEFAULT_TOKEN_VALIDITY_MINUTES,
    PUBLIC_API_BASE_URL,
    PublicAPIError,
    PublicClient,
    asset_to_public_instrument,
    ensure_uuid,
    format_decimal,
    optional_finite_float,
    parse_iso_timestamp,
    positive_decimal_str,
    public_instrument_to_asset,
    require_decimal,
    signed_decimal_str,
)
from lumibot.trading_builtins import PollingStream

logger = getLogger(__name__)

_ORDER_TYPES_TO_WIRE = {
    Order.OrderType.MARKET: "MARKET",
    Order.OrderType.LIMIT: "LIMIT",
    Order.OrderType.SMART_LIMIT: "LIMIT",
    Order.OrderType.STOP: "STOP",
    Order.OrderType.STOP_LIMIT: "STOP_LIMIT",
    Order.OrderType.TRAIL: "TRAILING_STOP",
}

_WIRE_TO_ORDER_TYPE = {
    "MARKET": Order.OrderType.MARKET,
    "LIMIT": Order.OrderType.LIMIT,
    "STOP": Order.OrderType.STOP,
    "STOP_LIMIT": Order.OrderType.STOP_LIMIT,
    "TRAILING_STOP": Order.OrderType.TRAIL,
    "TRAILING_STOP_LIMIT": Order.OrderType.TRAIL,
}

_ORDER_SIDES_TO_WIRE = {
    Order.OrderSide.BUY: "BUY",
    Order.OrderSide.SELL: "SELL",
    Order.OrderSide.SELL_SHORT: "SELL",
    Order.OrderSide.BUY_TO_COVER: "BUY",
    Order.OrderSide.BUY_TO_OPEN: "BUY",
    Order.OrderSide.BUY_TO_CLOSE: "BUY",
    Order.OrderSide.SELL_TO_OPEN: "SELL",
    Order.OrderSide.SELL_TO_CLOSE: "SELL",
}

_OPEN_CLOSE_FROM_SIDE = {
    Order.OrderSide.BUY_TO_OPEN: "OPEN",
    Order.OrderSide.SELL_TO_OPEN: "OPEN",
    Order.OrderSide.BUY_TO_CLOSE: "CLOSE",
    Order.OrderSide.SELL_TO_CLOSE: "CLOSE",
}

_STATUS_MAP = {
    "NEW": "new",
    "OPEN": "open",
    "PENDING": "submitted",
    "SUBMITTED": "submitted",
    "ACCEPTED": "new",
    "PARTIALLY_FILLED": "partial_fill",
    "FILLED": "fill",
    "PENDING_CANCEL": "cancelling",
    "QUEUED_CANCELLED": "cancelling",
    "CANCELLED": "canceled",
    "CANCELED": "canceled",
    "PENDING_REPLACE": "pending_replace",
    "REPLACED": "replaced",
    "REJECTED": "error",
    "FAILED": "error",
    "EXPIRED": "expired",
}

_TERMINAL_WIRE_STATUSES = {"FILLED", "CANCELLED", "CANCELED", "REJECTED", "FAILED", "EXPIRED", "REPLACED"}

_VALID_SESSIONS = {"CORE", "EXTENDED", "TWENTY_FOUR_HOURS"}
_RESPONSE_SESSION_NORMALIZATION = {
    "REGULAR": "CORE",
    "CORE": "CORE",
    "REST_OF_DAY": "EXTENDED",
    "EXTENDED": "EXTENDED",
    "TWENTY_FOUR_HOURS": "TWENTY_FOUR_HOURS",
}
_VALID_TIFS = {"DAY", "GTC", "GTD"}
_MAX_GTD_DAYS = 90
_ORDER_HISTORY_WINDOW_DAYS = 30


def _is_truthy_paper(value: Any) -> bool:
    if value is None or value is False:
        return False
    if value is True:
        return True
    text = str(value).strip().lower()
    if text in ("false", "0", "no", "off", ""):
        return False
    if text in ("true", "1", "yes", "on"):
        return True
    raise ValueError("PUBLIC_PAPER must be true or false")


class PublicOrderUncertain(PublicAPIError, OrderSubmissionUncertain):
    """Raised when a Public.com order mutation's outcome is unknown after a timeout/429/5xx.

    The original client ``orderId`` remains tracked so LumiBot reconciles via
    ``GET /order/{orderId}`` before ever risking a duplicate submission.
    """


class Public(Broker):
    """LumiBot broker adapter for Public.com's official Trading API.

    Note: Public.com does not currently offer a paper trading sandbox.
    """

    _NO_FUTURES_REASON = "Public.com has no dated futures execution endpoint."
    _NO_CRYPTO_ADVANCED_REASON = (
        "Public.com supports simple market, limit, stop, and stop-limit orders for crypto only."
    )

    ORDER_SUPPORT = {
        "market": ORDER_NATIVE,
        "limit": ORDER_NATIVE,
        "stop": ORDER_NATIVE,
        "stop_limit": ORDER_NATIVE,
        "trailing_stop": ORDER_NATIVE,
        "bracket": ORDER_NATIVE,
        "oto": ORDER_NATIVE,
        "oco": ORDER_NATIVE,
        "trailing_leg": ORDER_NATIVE,
        "stop_limit_leg": ORDER_NATIVE,
        "multileg": ORDER_NATIVE,
        "advanced_entry_types": ("market", "limit"),
    }

    ORDER_SUPPORT_BY_ASSET = {
        "stock": {
            "multileg": (ORDER_UNSUPPORTED, "Public.com multi-leg packages require at least one option leg."),
        },
        "option": {
            "trailing_stop": (ORDER_UNSUPPORTED, "Public.com does not support trailing stop orders on options."),
            "trailing_leg": (ORDER_UNSUPPORTED, "Public.com does not support trailing stop legs on options."),
        },
        "crypto": {
            "trailing_stop": (ORDER_UNSUPPORTED, _NO_CRYPTO_ADVANCED_REASON),
            "bracket": (ORDER_UNSUPPORTED, _NO_CRYPTO_ADVANCED_REASON),
            "oto": (ORDER_UNSUPPORTED, _NO_CRYPTO_ADVANCED_REASON),
            "oco": (ORDER_UNSUPPORTED, _NO_CRYPTO_ADVANCED_REASON),
            "trailing_leg": (ORDER_UNSUPPORTED, _NO_CRYPTO_ADVANCED_REASON),
            "stop_limit_leg": (ORDER_UNSUPPORTED, _NO_CRYPTO_ADVANCED_REASON),
            "multileg": (ORDER_UNSUPPORTED, _NO_CRYPTO_ADVANCED_REASON),
        },
        "future": {
            "market": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "limit": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "stop": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "stop_limit": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "trailing_stop": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "bracket": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "oto": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "oco": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "trailing_leg": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "stop_limit_leg": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
            "multileg": (ORDER_UNSUPPORTED, _NO_FUTURES_REASON),
        },
    }

    _REQUIRE_EXECUTION_PRICE_ON_OBSERVATION = True

    def __init__(
        self,
        config: dict[str, Any] | None,
        data_source=None,
        connect_stream: bool = True,
        *,
        client: PublicClient | None = None,
        start_orders_thread: bool = True,
        option_source=None,
        **kwargs: Any,
    ):
        self._public_config = dict(config or {})
        if any(
            _is_truthy_paper(self._public_config.get(flag))
            for flag in ("PAPER", "IS_PAPER", "PUBLIC_PAPER", "IS_SANDBOX", "SANDBOX")
        ):
            raise ValueError(
                "Public.com does not currently provide a paper trading sandbox; "
                "configure a live account with PAPER=False."
            )
        self.is_paper = False

        api_secret = self._public_config.get("API_SECRET") or self._public_config.get("PUBLIC_API_SECRET")
        access_token = self._public_config.get("ACCESS_TOKEN") or self._public_config.get("PUBLIC_ACCESS_TOKEN")
        if client is None and not (str(api_secret or "").strip() or str(access_token or "").strip()):
            raise ValueError("Public.com requires PUBLIC_API_SECRET (or ACCESS_TOKEN)")

        configured_account = (
            self._public_config.get("ACCOUNT_ID")
            or self._public_config.get("PUBLIC_ACCOUNT_ID")
            or ""
        )
        self.account_id: str | None = str(configured_account).strip() or None
        self._client = client
        self._client_lock = Lock()
        self._account_verified = False
        self._account_metadata: dict[str, Any] | None = None
        self._poll_offset = 0

        # Order version tracking + trade-bust ledger
        self._order_versions: dict[str, int] = {}
        self._trades_by_id: dict[str, dict[str, Any]] = {}
        self._busted_trade_ids: set[str] = set()
        self._trade_busts: list[dict[str, Any]] = []
        self._needs_position_reconciliation = False
        self._unreconciled_aged_orders: set[str] = set()

        from lumibot.data_sources import PublicData

        self._external_data_source = data_source
        if isinstance(data_source, PublicData):
            self._public_data = data_source
        else:
            self._public_data = PublicData(
                self._public_config,
                client=client,
                account_id=self.account_id,
            )

        super().__init__(
            "Public",
            connect_stream=connect_stream,
            data_source=data_source or self._public_data,
            option_source=option_source,
            start_orders_thread=start_orders_thread,
            **kwargs,
        )

    @property
    def client(self) -> PublicClient:
        with self._client_lock:
            if self._client is None:
                api_secret = (
                    self._public_config.get("API_SECRET")
                    or self._public_config.get("PUBLIC_API_SECRET")
                )
                access_token = (
                    self._public_config.get("ACCESS_TOKEN")
                    or self._public_config.get("PUBLIC_ACCESS_TOKEN")
                )
                base_url = (
                    self._public_config.get("BASE_URL")
                    or self._public_config.get("PUBLIC_BASE_URL")
                    or PUBLIC_API_BASE_URL
                )
                validity = int(
                    self._public_config.get("VALIDITY_MINUTES")
                    or self._public_config.get("PUBLIC_VALIDITY_MINUTES")
                    or DEFAULT_TOKEN_VALIDITY_MINUTES
                )
                self._client = PublicClient(
                    api_secret=api_secret,
                    access_token=access_token,
                    base_url=base_url,
                    validity_minutes=validity,
                )
                if getattr(self._public_data, "_client", None) is None:
                    self._public_data._client = self._client
            return self._client

    def _order_checkpoint_account_identity(self) -> dict[str, Any] | None:
        account_id = self.account_id
        if not account_id:
            try:
                account_id = self._selected_account()
            except Exception:
                return None
        return {"account_id": account_id, "environment": "live"}

    def _selected_account(self) -> str:
        client = self.client
        with self._client_lock:
            if self._account_verified and self.account_id:
                return self.account_id
        accounts = client.get_accounts()
        valid_rows = [
            row for row in accounts
            if isinstance(row, dict) and str(row.get("accountId") or "").strip()
        ]
        if not valid_rows:
            raise ValueError("No Public.com trading account was returned for these credentials")

        with self._client_lock:
            if self.account_id:
                matches = [
                    row for row in valid_rows
                    if str(row.get("accountId")).strip() == self.account_id
                ]
                if len(matches) != 1:
                    raise ValueError(
                        f"Selected Public.com account {self.account_id!r} was not found for these credentials"
                    )
                selected = matches[0]
            elif len(valid_rows) == 1:
                selected = valid_rows[0]
                self.account_id = str(selected["accountId"]).strip()
            else:
                raise ValueError(
                    "Multiple Public.com accounts found; specify PUBLIC_ACCOUNT_ID explicitly"
                )
            self._account_metadata = dict(selected)
            self._account_verified = True
            self._public_data._account_id = self.account_id
            return self.account_id

    # ------------------------------------------------------------------
    # Account balances & positions (GET /portfolio/v2)
    # ------------------------------------------------------------------

    def _read_portfolio(self) -> dict[str, Any]:
        return self.client.get_portfolio(self._selected_account())

    @staticmethod
    def _extract_balances(
        portfolio: dict[str, Any],
        quote_asset: Asset | None = None,
    ) -> tuple[float, float, float]:
        if quote_asset is not None and str(quote_asset.symbol).upper() != "USD":
            raise ValueError("Public.com brokerage accounts report balances in USD only")

        equity = portfolio.get("equity")
        top_total = portfolio.get("totalAccountValue")
        cash_dec: Decimal | None = None
        positions_dec: Decimal | None = None
        total_dec: Decimal | None = (
            require_decimal(top_total, "totalAccountValue") if top_total not in (None, "") else None
        )

        if isinstance(equity, list):
            cash_sum = Decimal("0")
            other_sum = Decimal("0")
            saw_cash = False
            saw_other = False
            for row in equity:
                if not isinstance(row, dict):
                    continue
                val = require_decimal(row.get("value"), "equity value")
                eq_type = str(row.get("type") or "").strip().upper()
                if eq_type == "CASH":
                    cash_sum += val
                    saw_cash = True
                else:
                    other_sum += val
                    saw_other = True
            if saw_cash or saw_other:
                cash_dec = cash_sum
                if total_dec is None:
                    total_dec = cash_sum + other_sum
                positions_dec = other_sum if saw_other else (total_dec - cash_sum)
        elif isinstance(equity, dict):
            if equity.get("cash") not in (None, ""):
                cash_dec = require_decimal(equity.get("cash"), "cash")
            if total_dec is None:
                raw_total = (
                    equity.get("totalEquity")
                    if equity.get("totalEquity") not in (None, "")
                    else equity.get("totalAccountValue")
                )
                if raw_total not in (None, ""):
                    total_dec = require_decimal(raw_total, "totalEquity")
            if equity.get("positionsValue") not in (None, ""):
                positions_dec = require_decimal(equity.get("positionsValue"), "positionsValue")
            elif equity.get("portfolioValue") not in (None, "") and total_dec is not None and cash_dec is not None:
                # Public's dict payload may report portfolioValue as positions value when
                # totalEquity == cash + portfolioValue, or as total account value.
                pv = require_decimal(equity.get("portfolioValue"), "portfolioValue")
                positions_dec = pv if (cash_dec + pv == total_dec) else (total_dec - cash_dec)
            elif total_dec is not None and cash_dec is not None:
                positions_dec = total_dec - cash_dec
            elif cash_dec is not None and equity.get("portfolioValue") not in (None, ""):
                positions_dec = require_decimal(equity.get("portfolioValue"), "portfolioValue")
                total_dec = cash_dec + positions_dec

        if cash_dec is None or total_dec is None or positions_dec is None:
            raise ValueError("Public.com portfolio response is missing required cash/equity balances")

        return float(cash_dec), float(positions_dec), float(total_dec)

    def _get_balances_at_broker(self, quote_asset, strategy) -> tuple[float, float, float]:
        return self._extract_balances(self._read_portfolio(), quote_asset=quote_asset)

    def get_balance_snapshot(self, quote_asset: Asset | None = None) -> dict[str, Any]:
        """Return cash, positions, total equity, and buying power from one portfolio read."""
        portfolio = self._read_portfolio()
        cash, positions_val, total_val = self._extract_balances(portfolio, quote_asset=quote_asset)
        bp_block = portfolio.get("buyingPower") if isinstance(portfolio.get("buyingPower"), dict) else {}
        return {
            "currency": "USD",
            "cash": cash,
            "positions_value": positions_val,
            "portfolio_value": total_val,
            "buying_power": optional_finite_float(bp_block.get("buyingPower")),
            "cash_only_buying_power": optional_finite_float(bp_block.get("cashOnlyBuyingPower")),
            "options_buying_power": optional_finite_float(bp_block.get("optionsBuyingPower")),
        }

    def get_buying_power(self) -> float | None:
        return self.get_balance_snapshot()["buying_power"]

    def get_historical_account_value(self):
        raise NotImplementedError("Public.com API has no historical account equity curve endpoint")

    def _pull_positions(self, strategy) -> list[Position]:
        portfolio = self._read_portfolio()
        rows = portfolio.get("positions") or []
        strategy_name = self._strategy_name_from_input(strategy)
        holdings: dict[Asset, Decimal] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            qty = require_decimal(row.get("quantity"), "position quantity")
            if qty == 0:
                continue
            side_hint = str(row.get("side") or row.get("positionSide") or "").strip().upper()
            if side_hint == "SHORT" and qty > 0:
                qty = -qty
            instrument = row.get("instrument")
            if not isinstance(instrument, dict):
                instrument = {"symbol": row.get("symbol"), "type": row.get("instrumentType") or row.get("type")}
            asset, _ = public_instrument_to_asset(instrument)
            holdings[asset] = holdings.get(asset, Decimal("0")) + qty

        self._needs_position_reconciliation = False
        return [
            Position(strategy_name, asset, float(qty))
            for asset, qty in holdings.items()
            if qty != 0
        ]

    def _pull_position(self, strategy, asset) -> Position | None:
        for pos in self._pull_positions(strategy):
            if pos.asset == asset:
                return pos
        return None

    # ------------------------------------------------------------------
    # Validation & serialization helpers
    # ------------------------------------------------------------------

    def _refuse_unsupported_order(self, order) -> bool:
        asset_type = str(getattr(getattr(order, "asset", None), "asset_type", "") or "").lower()
        if asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE):
            error = PublicAPIError("order validation", detail=self._NO_FUTURES_REASON, uncertain=False)
            Broker._mark_local_order_ownership(order)
            order.set_error(error)
            try:
                self._process_trade_event(order, self.ERROR_ORDER, error=error)
            except Exception:
                pass
            return True
        return super()._refuse_unsupported_order(order)

    @staticmethod
    def _build_expiration(order: Order, *, now_utc: datetime | None = None) -> dict[str, Any]:
        tif = str(order.time_in_force or "day").strip().upper()
        if tif not in _VALID_TIFS:
            raise ValueError(
                f"Public.com unsupported time_in_force {order.time_in_force!r}; use DAY, GTC, or GTD"
            )
        if tif == "DAY":
            return {"timeInForce": "DAY"}
        if tif == "GTC":
            return {"timeInForce": "GTC"}

        # GTD requires an explicit expirationTime <= 90 days in the future.
        params = order.custom_params or {}
        raw_expiry = order.good_till_date or params.get("expirationTime") or params.get("expiration_time")
        if raw_expiry is None:
            raise ValueError("Public.com GTD orders require good_till_date (or expirationTime)")
        if isinstance(raw_expiry, datetime):
            expiry_dt = (
                raw_expiry.astimezone(timezone.utc)
                if raw_expiry.tzinfo is not None
                else raw_expiry.replace(tzinfo=timezone.utc)
            )
        elif isinstance(raw_expiry, date):
            expiry_dt = datetime(raw_expiry.year, raw_expiry.month, raw_expiry.day, 23, 59, 59, tzinfo=timezone.utc)
        else:
            parsed = parse_iso_timestamp(raw_expiry)
            if parsed is None:
                raise ValueError("Public.com GTD orders require a valid ISO-8601 expirationTime")
            expiry_dt = parsed

        ref_now = now_utc or datetime.now(timezone.utc)
        if expiry_dt > ref_now + timedelta(days=_MAX_GTD_DAYS):
            raise ValueError(
                f"Public.com GTD expirationTime cannot exceed {_MAX_GTD_DAYS} days from now"
            )
        return {
            "timeInForce": "GTD",
            "expirationTime": expiry_dt.isoformat().replace("+00:00", "Z"),
        }

    @staticmethod
    def _build_equity_session(
        order: Order,
        *,
        is_contingent: bool,
        quantity_dec: Decimal | None,
        is_cash_amount: bool,
    ) -> str | None:
        if order.asset.asset_type != Asset.AssetType.STOCK:
            return None
        params = order.custom_params or {}
        raw_session = (
            params.get("equityMarketSession")
            or params.get("equity_market_session")
            or params.get("session")
            or "CORE"
        )
        session = str(raw_session).strip().upper()
        if session not in _VALID_SESSIONS:
            raise ValueError(
                f"Public.com equityMarketSession must be CORE, EXTENDED, or TWENTY_FOUR_HOURS; got {raw_session!r}"
            )
        if is_contingent and session != "CORE":
            raise ValueError("Public.com contingent orders (BRACKET/OTO/OCO) require CORE session")
        if session in ("EXTENDED", "TWENTY_FOUR_HOURS"):
            tif = str(order.time_in_force or "day").strip().upper()
            if tif != "DAY":
                raise ValueError(f"Public.com {session} session requires DAY time_in_force")
            if is_cash_amount or quantity_dec is None or quantity_dec != quantity_dec.to_integral_value():
                raise ValueError(f"Public.com {session} session requires whole-share quantity orders")
        return session

    @staticmethod
    def _build_trailing_stop_spec(
        *,
        trail_price: Any,
        trail_percent: Any,
        limit_offset: Any = None,
    ) -> dict[str, str]:
        if trail_price is not None and trail_percent is not None:
            raise ValueError("Specify either trail_price or trail_percent, not both")
        if trail_price is not None:
            spec: dict[str, str] = {
                "type": "AMOUNT",
                "value": positive_decimal_str(trail_price, "trail price"),
            }
        elif trail_percent is not None:
            pct = require_decimal(trail_percent, "trail percent")
            if pct <= 0 or pct >= 1:
                raise ValueError(
                    "Public.com trailingStop PERCENTAGE must be a decimal fraction between 0 and 1 "
                    "(e.g., 0.05 for 5%)"
                )
            spec = {
                "type": "PERCENTAGE",
                "value": format_decimal(pct),
            }
        else:
            raise ValueError("Public.com trailing stop requires trail_price or trail_percent")

        if limit_offset is not None:
            offset_dec = require_decimal(limit_offset, "limitOffset")
            if offset_dec <= 0:
                raise ValueError("Public.com trailingStop limitOffset must be positive")
            if spec["type"] == "PERCENTAGE" and offset_dec >= 1:
                raise ValueError(
                    "Public.com trailingStop PERCENTAGE limitOffset must be a decimal fraction between 0 and 1"
                )
            spec["limitOffset"] = format_decimal(offset_dec)
        return spec

    def _build_stop_loss_block(self, order: Order, stop_child: Order | None) -> dict[str, Any]:
        """Build Public's ``stopLoss`` object for BRACKET, OTO, or OCO orders."""
        asset_type = order.asset.asset_type
        params = order.custom_params or {}
        child_params = (stop_child.custom_params or {}) if stop_child is not None else {}
        limit_offset = (
            child_params.get("limitOffset")
            or child_params.get("limit_offset")
            or params.get("stop_loss_limit_offset")
            or params.get("limitOffset")
        )

        trail_price = (
            stop_child.trail_price
            if stop_child is not None and stop_child.trail_price is not None
            else order.secondary_trail_price
            if order.secondary_trail_price is not None
            else (order.trail_price if order.order_class == Order.OrderClass.OCO else None)
        )
        trail_percent = (
            stop_child.trail_percent
            if stop_child is not None and stop_child.trail_percent is not None
            else order.secondary_trail_percent
            if order.secondary_trail_percent is not None
            else (order.trail_percent if order.order_class == Order.OrderClass.OCO else None)
        )

        if trail_price is not None or trail_percent is not None:
            if asset_type != Asset.AssetType.STOCK:
                raise ValueError("Public.com trailing stop legs are supported on equities only")
            return {
                "trailingStop": self._build_trailing_stop_spec(
                    trail_price=trail_price,
                    trail_percent=trail_percent,
                    limit_offset=limit_offset,
                )
            }

        stop_price = (
            stop_child.stop_price
            if stop_child is not None and stop_child.stop_price is not None
            else order.secondary_stop_price
            if order.secondary_stop_price is not None
            else order.stop_price
        )
        stop_limit_price = (
            (stop_child.stop_limit_price or stop_child.limit_price)
            if stop_child is not None and stop_child.order_type == Order.OrderType.STOP_LIMIT
            else (
                order.secondary_stop_limit_price
                if order.secondary_stop_limit_price is not None
                else (order.stop_limit_price if order.order_class == Order.OrderClass.OCO else None)
            )
        )
        block: dict[str, Any] = {
            "stopPrice": positive_decimal_str(stop_price, "stop loss stopPrice"),
        }
        if stop_limit_price is not None:
            block["limitPrice"] = positive_decimal_str(stop_limit_price, "stop loss limitPrice")
        return block

    def _build_single_order_payload(self, order: Order) -> dict[str, Any]:
        asset = order.asset
        asset_type = asset.asset_type
        if asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE):
            raise ValueError(self._NO_FUTURES_REASON)

        instrument = asset_to_public_instrument(asset, quote=order.quote)
        order_class = order.order_class or Order.OrderClass.SIMPLE
        is_contingent = order_class in (
            Order.OrderClass.BRACKET,
            Order.OrderClass.OTO,
            Order.OrderClass.OCO,
        )

        if is_contingent and asset_type not in (Asset.AssetType.STOCK, Asset.AssetType.OPTION):
            raise ValueError("Public.com BRACKET, OTO, and OCO orders are supported for equities and options only")

        params = order.custom_params or {}
        cash_amount = params.get("amount") if "amount" in params else params.get("total_cash_amount")
        is_cash_amount = cash_amount is not None
        if is_cash_amount:
            if is_contingent or asset_type == Asset.AssetType.OPTION or order.order_type != Order.OrderType.MARKET:
                raise ValueError(
                    "Public.com cash-amount orders require a standalone MARKET equity or crypto order"
                )
            quantity_dec = None
        else:
            quantity_dec = require_decimal(order.quantity, "order quantity")
            if quantity_dec <= 0:
                raise ValueError("Public.com requires a positive order quantity")
            if is_contingent and quantity_dec != quantity_dec.to_integral_value():
                raise ValueError("Public.com BRACKET, OTO, and OCO orders require whole-share/contract quantities")
            if asset_type == Asset.AssetType.OPTION and quantity_dec != quantity_dec.to_integral_value():
                raise ValueError("Public.com option orders require whole contract quantities")

        side_wire = _ORDER_SIDES_TO_WIRE.get(order.side)
        if side_wire is None:
            raise ValueError(f"Public.com unsupported order side: {order.side!r}")

        expiration = self._build_expiration(order)
        session = self._build_equity_session(
            order,
            is_contingent=is_contingent,
            quantity_dec=quantity_dec,
            is_cash_amount=is_cash_amount,
        )

        payload: dict[str, Any] = {
            "orderId": str(order.identifier),
            "instrument": instrument,
            "orderSide": side_wire,
            "expiration": expiration,
        }
        if is_cash_amount:
            payload["amount"] = positive_decimal_str(cash_amount, "order amount")
        else:
            assert quantity_dec is not None
            payload["quantity"] = format_decimal(quantity_dec)

        if session is not None:
            payload["equityMarketSession"] = session

        if asset_type == Asset.AssetType.OPTION:
            open_close = _OPEN_CLOSE_FROM_SIDE.get(order.side) or params.get("openCloseIndicator")
            if not open_close:
                raise ValueError(
                    "Public.com option orders require an explicit open/close side "
                    "(buy_to_open, sell_to_open, buy_to_close, or sell_to_close)"
                )
            payload["openCloseIndicator"] = str(open_close).upper()

        if order_class == Order.OrderClass.OCO:
            # Public OCO orders MUST be LIMIT orders with a stopLoss leg.
            limit_child = next(
                (c for c in (order.child_orders or []) if c.order_type == Order.OrderType.LIMIT),
                None,
            )
            stop_child = next(
                (
                    c
                    for c in (order.child_orders or [])
                    if c.order_type in (Order.OrderType.STOP, Order.OrderType.STOP_LIMIT, Order.OrderType.TRAIL)
                ),
                None,
            )
            oco_limit = (
                limit_child.limit_price
                if limit_child is not None and limit_child.limit_price is not None
                else order.limit_price
            )
            if order.order_type not in (Order.OrderType.LIMIT, None) and limit_child is None:
                raise ValueError("Public.com OCO orders require a LIMIT primary leg")
            if oco_limit is None:
                raise ValueError("Public.com OCO orders require a positive limitPrice")
            payload["orderClass"] = "OCO"
            payload["orderType"] = "LIMIT"
            payload["limitPrice"] = positive_decimal_str(oco_limit, "OCO limitPrice")
            payload["stopLoss"] = self._build_stop_loss_block(order, stop_child)
            return payload

        wire_type = _ORDER_TYPES_TO_WIRE.get(order.order_type)
        if wire_type is None:
            raise ValueError(f"Public.com unsupported order type: {order.order_type!r}")

        if is_contingent and order.order_type not in (
            Order.OrderType.MARKET,
            Order.OrderType.LIMIT,
            Order.OrderType.SMART_LIMIT,
        ):
            raise ValueError(
                f"Public.com {order_class.upper()} entry orders must be MARKET or LIMIT"
            )

        if order.order_type == Order.OrderType.TRAIL:
            if asset_type != Asset.AssetType.STOCK:
                raise ValueError("Public.com trailing stop orders are supported on equities only")
            limit_offset = params.get("limitOffset") or params.get("limit_offset")
            trailing_spec = self._build_trailing_stop_spec(
                trail_price=order.trail_price,
                trail_percent=order.trail_percent,
                limit_offset=limit_offset,
            )
            payload["orderType"] = "TRAILING_STOP_LIMIT" if "limitOffset" in trailing_spec else "TRAILING_STOP"
            payload["trailingStop"] = trailing_spec
        else:
            payload["orderType"] = wire_type
            if order.order_type in (Order.OrderType.LIMIT, Order.OrderType.SMART_LIMIT):
                payload["limitPrice"] = positive_decimal_str(order.limit_price, "limitPrice")
            elif order.order_type == Order.OrderType.STOP:
                payload["stopPrice"] = positive_decimal_str(order.stop_price, "stopPrice")
            elif order.order_type == Order.OrderType.STOP_LIMIT:
                payload["stopPrice"] = positive_decimal_str(order.stop_price, "stopPrice")
                payload["limitPrice"] = positive_decimal_str(
                    order.stop_limit_price if order.stop_limit_price is not None else order.limit_price,
                    "stopLimitPrice",
                )

        if order_class == Order.OrderClass.BRACKET:
            payload["orderClass"] = "BRACKET"
            tp_child = next(
                (c for c in (order.child_orders or []) if c.order_type == Order.OrderType.LIMIT),
                None,
            )
            sl_child = next(
                (
                    c
                    for c in (order.child_orders or [])
                    if c.order_type in (Order.OrderType.STOP, Order.OrderType.STOP_LIMIT, Order.OrderType.TRAIL)
                ),
                None,
            )
            tp_price = (
                tp_child.limit_price
                if tp_child is not None and tp_child.limit_price is not None
                else order.secondary_limit_price
            )
            if tp_price is None:
                raise ValueError("Public.com BRACKET orders require takeProfit limitPrice")
            payload["takeProfit"] = {"limitPrice": positive_decimal_str(tp_price, "takeProfit limitPrice")}
            payload["stopLoss"] = self._build_stop_loss_block(order, sl_child)
        elif order_class == Order.OrderClass.OTO:
            payload["orderClass"] = "OTO"
            tp_child = next(
                (c for c in (order.child_orders or []) if c.order_type == Order.OrderType.LIMIT),
                None,
            )
            sl_child = next(
                (
                    c
                    for c in (order.child_orders or [])
                    if c.order_type in (Order.OrderType.STOP, Order.OrderType.STOP_LIMIT, Order.OrderType.TRAIL)
                ),
                None,
            )
            if tp_child is not None or order.secondary_limit_price is not None:
                tp_price = tp_child.limit_price if tp_child is not None else order.secondary_limit_price
                payload["takeProfit"] = {"limitPrice": positive_decimal_str(tp_price, "takeProfit limitPrice")}
            if (
                sl_child is not None
                or order.secondary_stop_price is not None
                or order.secondary_trail_price is not None
                or order.secondary_trail_percent is not None
            ):
                payload["stopLoss"] = self._build_stop_loss_block(order, sl_child)
            if "takeProfit" not in payload and "stopLoss" not in payload:
                raise ValueError("Public.com OTO orders require either a takeProfit or stopLoss leg")

        return payload

    # ------------------------------------------------------------------
    # Order submission & uncertain-write reconciliation
    # ------------------------------------------------------------------

    def _submit_order(self, order: Order) -> Order:
        custom_key = (order.custom_params or {}).get("client_order_id") or (order.custom_params or {}).get("orderId")
        with self._lock:
            candidate_id = ensure_uuid(custom_key or order.identifier)
            if self.get_tracked_order(candidate_id) is not None:
                raise ValueError(
                    "This Public.com orderId is already tracked; reconcile it before submitting"
                )
            order.identifier = candidate_id

        payload = self._build_single_order_payload(order)
        return self._dispatch_submission(order, payload, multileg=False)

    def _submit_orders(
        self,
        orders: list[Order],
        is_multileg: bool = False,
        order_type: str | None = None,
        duration: str = "day",
        price: float | Decimal | str | None = None,
        **kwargs: Any,
    ) -> list[Order]:
        if not is_multileg:
            return [self.submit_order(order) for order in orders]
        if not orders:
            return []
        if len(orders) < 2 or len(orders) > 6:
            raise ValueError("Public.com multi-leg orders require between 2 and 6 legs")

        for leg in orders:
            self.resolve_option_order_intent(leg)

        option_legs = [leg for leg in orders if leg.asset.asset_type == Asset.AssetType.OPTION]
        equity_legs = [leg for leg in orders if leg.asset.asset_type == Asset.AssetType.STOCK]
        other_legs = [
            leg for leg in orders
            if leg.asset.asset_type not in (Asset.AssetType.OPTION, Asset.AssetType.STOCK)
        ]
        if other_legs:
            raise ValueError("Public.com multi-leg orders accept only option and equity legs")
        if not option_legs:
            raise ValueError("Public.com multi-leg orders require at least one option leg")
        if len(equity_legs) > 1:
            raise ValueError("Public.com multi-leg orders allow at most one equity leg")
        if len({leg.asset.symbol.upper() for leg in orders}) != 1:
            raise ValueError("Public.com multi-leg legs must share a single underlying symbol")

        norm_type = str(order_type or "limit").strip().lower()
        if norm_type == "market":
            raise ValueError("Public.com multi-leg orders support LIMIT pricing only (MARKET is unsupported)")
        if norm_type not in ("limit", "debit", "credit"):
            raise ValueError(
                f"Public.com multi-leg orders support LIMIT (debit/credit) pricing only; got {order_type!r}"
            )
        if price is None:
            raise ValueError("Public.com multi-leg LIMIT orders require an explicit net limit price")

        raw_price_dec = require_decimal(price, "multileg limitPrice")
        if norm_type == "debit":
            signed_price_dec = raw_price_dec.copy_abs()
            if signed_price_dec == 0:
                raise ValueError("Public.com debit multi-leg order requires a positive limit price")
        elif norm_type == "credit":
            signed_price_dec = -raw_price_dec.copy_abs()
            if signed_price_dec == 0:
                raise ValueError("Public.com credit multi-leg order requires a non-zero limit price")
        else:
            signed_price_dec = raw_price_dec

        package_quantity, ratios = get_multileg_quantity_units(leg.quantity for leg in orders)
        package_qty_dec = require_decimal(package_quantity, "package quantity")
        if package_qty_dec <= 0 or package_qty_dec != package_qty_dec.to_integral_value():
            raise ValueError("Public.com multi-leg orders require a positive whole-number package quantity")

        wire_legs: list[dict[str, Any]] = []
        for leg, ratio in zip(orders, ratios):
            side_wire = _ORDER_SIDES_TO_WIRE.get(leg.side)
            if side_wire is None:
                raise ValueError(f"Unsupported multi-leg side: {leg.side!r}")
            leg_entry: dict[str, Any] = {
                "instrument": asset_to_public_instrument(leg.asset),
                "side": side_wire,
                "ratioQuantity": int(ratio),
            }
            open_close = _OPEN_CLOSE_FROM_SIDE.get(leg.side) or (leg.custom_params or {}).get("openCloseIndicator")
            if leg.asset.asset_type == Asset.AssetType.OPTION:
                if not open_close:
                    raise ValueError("Public.com multi-leg option legs require openCloseIndicator")
                leg_entry["openCloseIndicator"] = str(open_close).upper()
            elif open_close:
                leg_entry["openCloseIndicator"] = str(open_close).upper()
            wire_legs.append(leg_entry)

        parent_side = Order.OrderSide.BUY if signed_price_dec >= 0 else Order.OrderSide.SELL
        parent = Order(
            orders[0].strategy,
            Asset(orders[0].asset.symbol.upper(), asset_type=Asset.AssetType.MULTILEG),
            int(package_qty_dec),
            parent_side,
            order_type=Order.OrderType.LIMIT,
            order_class=Order.OrderClass.MULTILEG,
            child_orders=list(orders),
            limit_price=float(signed_price_dec),
            time_in_force=duration,
            good_till_date=kwargs.get("good_till_date") or orders[0].good_till_date,
            tag=orders[0].tag,
        )
        custom_key = kwargs.get("client_order_id") or kwargs.get("orderId")
        parent.identifier = ensure_uuid(custom_key or parent.identifier)
        Broker._mark_local_order_ownership(parent)

        expiration = self._build_expiration(parent)
        payload = {
            "orderId": str(parent.identifier),
            "type": "LIMIT",
            "orderType": "LIMIT",
            "expiration": expiration,
            "quantity": format_decimal(package_qty_dec),
            "limitPrice": signed_decimal_str(signed_price_dec, "multileg limitPrice"),
            "legs": wire_legs,
        }
        return [self._dispatch_submission(parent, payload, multileg=True)]

    def _dispatch_submission(self, order: Order, payload: dict[str, Any], *, multileg: bool) -> Order:
        account_id = self._selected_account()
        with self._lock:
            if self.get_tracked_order(order.identifier) is not None:
                raise ValueError(
                    "This Public.com orderId is already tracked; reconcile it before submitting"
                )
            initial_status = order.status
            self._unprocessed_orders.append(order)

        try:
            if multileg:
                receipt = self.client.place_multileg_order(account_id, payload)
            else:
                receipt = self.client.place_order(account_id, payload)
        except (PublicAPIError, TimeoutError) as error:
            uncertain = isinstance(error, TimeoutError) or getattr(error, "uncertain", True)
            if not uncertain:
                order.set_error(error)
                self._process_trade_event(order, self.ERROR_ORDER, error=str(error))
                return order

            # Uncertain write (timeout / 408 / 429 / 5xx): NEVER retry POST.
            # Attempt idempotent readback using the client-generated orderId.
            try:
                observed = self._pull_order(order.identifier, order.strategy)
            except (PublicAPIError, ValueError):
                observed = None

            if observed is not None:
                self._record_receipt_metadata(order, observed._raw or {})
                self._track_submitted_order(order)
                self._apply_direct_order_observation(order, observed)
                return order

            with self._lock:
                confirmed = order.status != initial_status
                if not confirmed:
                    order.status = Order.OrderStatus.SUBMITTED
            if confirmed:
                return order

            status_code = getattr(error, "status", None)
            code = getattr(error, "code", "TIMEOUT")
            raise PublicOrderUncertain(
                "order placement",
                status=status_code,
                code=code,
                uncertain=True,
                detail="outcome is unknown; reconcile using original orderId before resubmitting",
            ) from None

        if not isinstance(receipt, dict):
            receipt = {}
        returned_id = receipt.get("orderId")
        if returned_id and str(returned_id) != str(order.identifier):
            order.identifier = str(returned_id)
        self._record_receipt_metadata(order, receipt, sent_payload=payload)
        self._track_submitted_order(order)
        return order

    def _record_receipt_metadata(
        self,
        order: Order,
        receipt: dict[str, Any],
        *,
        sent_payload: dict[str, Any] | None = None,
    ) -> None:
        meta: dict[str, Any] = {}
        for key in (
            "orderId",
            "bracketId",
            "orderClass",
            "takeProfitOrderId",
            "stopLossOrderId",
            "equityMarketSession",
            "status",
        ):
            if receipt.get(key) is not None:
                meta[key] = receipt[key]
        if sent_payload:
            if sent_payload.get("orderClass") and "orderClass" not in meta:
                meta["orderClass"] = sent_payload["orderClass"]
            if sent_payload.get("equityMarketSession") and "equityMarketSession" not in meta:
                meta["equityMarketSession"] = sent_payload["equityMarketSession"]
            if sent_payload.get("orderClass") in ("BRACKET", "OTO", "OCO") and "bracketId" not in meta:
                meta["bracketId"] = str(order.identifier)

        # Preserve child order IDs returned by Public for BRACKET/OTO/OCO.
        child_orders = list(order.child_orders or [])
        tp_id = receipt.get("takeProfitOrderId")
        sl_id = receipt.get("stopLossOrderId")
        resp_children = receipt.get("childOrders") if isinstance(receipt.get("childOrders"), list) else []

        if tp_id:
            tp_child = next((c for c in child_orders if c.order_type == Order.OrderType.LIMIT), None)
            if tp_child is not None:
                tp_child.identifier = str(tp_id)
                tp_child.parent_identifier = order.identifier
                tp_child.update_raw(
                    {"orderId": str(tp_id), "bracketId": meta.get("bracketId", str(order.identifier))}
                )
        if sl_id:
            sl_child = next(
                (
                    c
                    for c in child_orders
                    if c.order_type in (Order.OrderType.STOP, Order.OrderType.STOP_LIMIT, Order.OrderType.TRAIL)
                ),
                None,
            )
            if sl_child is not None:
                sl_child.identifier = str(sl_id)
                sl_child.parent_identifier = order.identifier
                sl_child.update_raw(
                    {"orderId": str(sl_id), "bracketId": meta.get("bracketId", str(order.identifier))}
                )
        if resp_children and child_orders:
            for resp_child in resp_children:
                if not isinstance(resp_child, dict) or not resp_child.get("orderId"):
                    continue
                rc_type = _WIRE_TO_ORDER_TYPE.get(
                    str(resp_child.get("orderType") or resp_child.get("type") or "").upper()
                )
                target = next(
                    (
                        c
                        for c in child_orders
                        if c.order_type == rc_type and str(c.identifier) != str(resp_child["orderId"])
                    ),
                    None,
                )
                if target is not None:
                    target.identifier = str(resp_child["orderId"])
                    target.parent_identifier = order.identifier
                    target.update_raw(
                        {
                            "orderId": str(resp_child["orderId"]),
                            "bracketId": resp_child.get("bracketId") or meta.get("bracketId", str(order.identifier)),
                        }
                    )

        if meta:
            order.update_raw(meta)

    def _track_submitted_order(self, order: Order) -> None:
        with self._lock:
            self._process_new_order(order)
            if order.order_class in (Order.OrderClass.BRACKET, Order.OrderClass.OTO, Order.OrderClass.OCO):
                bracket_id = (order._raw or {}).get("bracketId") or str(order.identifier)
                for child in order.child_orders or []:
                    child.parent_identifier = order.identifier
                    child.update_raw({"bracketId": bracket_id})
                    if child.identifier and self.get_tracked_order(child.identifier) is None:
                        self._process_new_order(child)

    # ------------------------------------------------------------------
    # Order replacement (PUT /userapigateway/trading/{accountId}/order)
    # ------------------------------------------------------------------

    def _modify_order(
        self,
        order: Order,
        limit_price: float | None = None,
        stop_price: float | None = None,
        *,
        quantity: float | None = None,
    ) -> dict[str, Any]:
        params = order.custom_params or {}
        if "amount" in params or "total_cash_amount" in params:
            raise ValueError("Public.com replacement requires a quantity order, not a cash-amount order")
        if order.asset.asset_type not in (
            Asset.AssetType.STOCK,
            Asset.AssetType.OPTION,
            Asset.AssetType.CRYPTO,
        ):
            raise ValueError("Public.com replacement supports equity, option, and crypto quantity orders only")

        raw = order._raw if isinstance(order._raw, dict) else {}
        bracket_id = raw.get("bracketId")
        is_bracket_entry = (
            order.order_class in (Order.OrderClass.BRACKET, Order.OrderClass.OTO)
            and (
                order.parent_identifier is None
                or str(order.parent_identifier) == str(order.identifier)
                or (bracket_id is not None and str(bracket_id) == str(order.identifier))
            )
        )
        if is_bracket_entry:
            raise ValueError("Public.com does not allow replacing a bracket or OTO entry order")

        is_bracket_closing_leg = (
            (bracket_id is not None and str(bracket_id) != str(order.identifier))
            or (order.parent_identifier is not None and str(order.parent_identifier) != str(order.identifier))
        )

        current_qty = require_decimal(order.quantity, "order quantity")
        target_qty = current_qty if quantity is None else require_decimal(quantity, "replacement quantity")
        if target_qty <= 0:
            raise ValueError("Public.com replacement quantity must be positive")
        filled_qty = require_decimal(getattr(order, "filled_quantity", None) or 0, "filled quantity")
        if target_qty <= filled_qty:
            raise ValueError("Public.com replacement quantity must exceed completed fills")
        if is_bracket_closing_leg and target_qty != current_qty:
            raise ValueError(
                "Public.com bracket closing leg replacement must retain original quantity, orderType, and expiration"
            )

        wire_type = _ORDER_TYPES_TO_WIRE.get(order.order_type)
        if wire_type is None or wire_type == "MARKET":
            raise ValueError(f"Public.com cannot replace an order of type {order.order_type!r}")
        if wire_type == "TRAILING_STOP":
            raise ValueError("Public.com does not support replacing trailing stop orders in place")

        effective_limit = (
            limit_price
            if limit_price is not None
            else (
                order.stop_limit_price
                if order.order_type == Order.OrderType.STOP_LIMIT
                else order.limit_price
            )
        )
        effective_stop = stop_price if stop_price is not None else order.stop_price

        request_id = str(uuid4())
        payload: dict[str, Any] = {
            "orderId": str(order.identifier),
            "requestId": request_id,
            "orderType": wire_type,
            "expiration": self._build_expiration(order),
            "quantity": format_decimal(target_qty),
        }
        if wire_type == "LIMIT":
            payload["limitPrice"] = positive_decimal_str(effective_limit, "limitPrice")
        elif wire_type == "STOP":
            payload["stopPrice"] = positive_decimal_str(effective_stop, "stopPrice")
        elif wire_type == "STOP_LIMIT":
            payload["stopPrice"] = positive_decimal_str(effective_stop, "stopPrice")
            payload["limitPrice"] = positive_decimal_str(effective_limit, "limitPrice")

        try:
            response = self.client.replace_order(self._selected_account(), payload)
        except PublicAPIError as error:
            if error.uncertain:
                raise PublicOrderUncertain(
                    "order replacement",
                    status=error.status,
                    code=error.code,
                    uncertain=True,
                    detail="replacement outcome is unknown; read back orderId before retrying",
                ) from None
            raise

        with self._lock:
            if effective_limit is not None:
                if order.order_type == Order.OrderType.STOP_LIMIT:
                    order.stop_limit_price = float(require_decimal(effective_limit, "limitPrice"))
                    order.limit_price = order.stop_limit_price
                elif order.order_type in (Order.OrderType.LIMIT, Order.OrderType.SMART_LIMIT):
                    order.limit_price = float(require_decimal(effective_limit, "limitPrice"))
            if effective_stop is not None and order.order_type in (Order.OrderType.STOP, Order.OrderType.STOP_LIMIT):
                order.stop_price = float(require_decimal(effective_stop, "stopPrice"))
            order.quantity = float(target_qty)
            order.update_raw({"lastRequestId": request_id})
            if isinstance(response, dict) and response.get("orderId"):
                returned_id = str(response["orderId"])
                if returned_id != str(order.identifier):
                    order.replaces = str(order.identifier)
                    order.identifier = returned_id
                    self._invalidate_order_caches()

        return response if isinstance(response, dict) else {}

    # ------------------------------------------------------------------
    # Order cancellation (DELETE /order/{orderId} + terminal reconciliation)
    # ------------------------------------------------------------------

    def cancel_order(self, order: Order) -> None:
        # Always contact the broker even if local status appears CANCELLING/CANCELED.
        order_id = str(order.identifier)
        with self._lock:
            if getattr(order, "_public_cancel_pending", None) == order_id:
                return None
            order._public_cancel_pending = order_id

        try:
            account_id = self._selected_account()
            try:
                self.client.cancel_order(account_id, order_id)
            except PublicAPIError as error:
                if error.status in (400, 404, 409, 422):
                    observed = self._safe_pull_order(order_id, order.strategy)
                    if observed is not None and self._is_terminal_order(observed):
                        with self._lock:
                            self._apply_direct_order_observation(order, observed)
                        return None
                raise

            # Reconcile via readback after async cancel acknowledgement so a concurrent
            # fill is preserved and terminal state is never corrupted.
            observed = self._safe_pull_order(order_id, order.strategy)
            if observed is not None:
                with self._lock:
                    self._apply_direct_order_observation(order, observed)
            return None
        finally:
            with self._lock:
                order._public_cancel_pending = None

    def _safe_pull_order(self, identifier: str, strategy_name: Any) -> Order | None:
        try:
            return self._pull_order(identifier, strategy_name)
        except (PublicAPIError, ValueError):
            return None

    @staticmethod
    def _is_terminal_order(order: Order) -> bool:
        return (
            order.is_filled()
            or order.is_canceled()
            or Order.is_equivalent_status(order.status, Order.OrderStatus.EXPIRED)
            or Order.is_equivalent_status(order.status, Order.OrderStatus.ERROR)
            or Order.is_equivalent_status(order.status, Order.OrderStatus.REPLACED)
            or str(getattr(order, "broker_status", "") or "").upper() in _TERMINAL_WIRE_STATUSES
        )

    # ------------------------------------------------------------------
    # 30-day order lookup guard & order reconciliation
    # ------------------------------------------------------------------

    def _pull_broker_order(self, identifier: Any) -> dict[str, Any] | None:
        order_id = str(identifier)
        account_id = self._selected_account()
        try:
            detail = self.client.get_order(account_id, order_id)
            if isinstance(detail, dict) and (detail.get("orderId") or detail.get("status")):
                return detail
        except PublicAPIError as error:
            if error.status != 404:
                raise

        # Fallback 1: Portfolio v2 open orders (covers >30-day open GTD orders outside GET /order window).
        try:
            portfolio = self.client.get_portfolio(account_id)
            for row in portfolio.get("orders") or []:
                if isinstance(row, dict) and str(row.get("orderId") or "") == order_id:
                    return row
        except PublicAPIError:
            pass

        # Fallback 2: POST /order/search (last 30 days, up to 500 orders).
        try:
            for row in self.client.search_orders(account_id, {}):
                if isinstance(row, dict) and str(row.get("orderId") or "") == order_id:
                    return row
        except PublicAPIError:
            pass

        return None

    def _pull_broker_all_orders(self) -> list[dict[str, Any]]:
        account_id = self._selected_account()
        merged: dict[str, dict[str, Any]] = {}

        # 1. Portfolio v2 open orders (authoritative for all live working orders including aged GTD > 30 days).
        portfolio = self.client.get_portfolio(account_id)
        for row in portfolio.get("orders") or []:
            if isinstance(row, dict) and row.get("orderId"):
                merged[str(row["orderId"])] = row

        # 2. Recent orders via POST /order/search (last 30 days) for fills/cancels/rejects.
        try:
            searched = self.client.search_orders(account_id, {})
        except PublicAPIError:
            searched = []
        for row in searched:
            if not isinstance(row, dict) or not row.get("orderId"):
                continue
            oid = str(row["orderId"])
            existing = merged.get(oid)
            if existing is None:
                merged[oid] = row
            else:
                new_ver = row.get("version")
                old_ver = existing.get("version")
                if isinstance(new_ver, int) and isinstance(old_ver, int) and new_ver > old_ver:
                    merged[oid] = row

        return list(merged.values())

    def _orders_for_strategy_sync(self, orders: list[Order], strategy: Any) -> list[Order]:
        """Strict strategy isolation: only locally created or restored tracked orders sync."""
        strategy_name = self._strategy_name_from_input(strategy)
        owned: list[Order] = []
        for observed in orders:
            tracked = self.get_tracked_order(observed.identifier, use_placeholders=True)
            if tracked is not None and tracked.strategy == strategy_name:
                owned.append(observed)
        return owned

    def _local_orders_for_strategy_sync(self, strategy_name: str) -> list[Order]:
        return [order for order in self.get_all_orders() if order.strategy == strategy_name]

    def _iter_executable_order_tree(self, orders: list[Order]):
        for order in orders:
            if order.order_class == Order.OrderClass.MULTILEG:
                yield order
            else:
                yield from self._iter_order_tree([order])

    def sync_orders(self, strategy) -> None:
        """Sync orders while guarding aged (>30 day) GTD orders against false expiry."""
        if self.IS_BACKTESTING_BROKER:
            return

        strategy_name = self._strategy_name_from_input(strategy)
        now_utc = datetime.now(timezone.utc)
        aged_gtd_ids: set[str] = set()
        for local_order in self._local_orders_for_strategy_sync(strategy_name):
            if not local_order.is_active():
                continue
            tif = str(getattr(local_order, "time_in_force", "") or "").upper()
            created = getattr(local_order, "broker_create_date", None) or getattr(local_order, "date_created", None)
            if tif == "GTD" and isinstance(created, datetime):
                created_utc = (
                    created.astimezone(timezone.utc) if created.tzinfo else created.replace(tzinfo=timezone.utc)
                )
                if (now_utc - created_utc) > timedelta(days=_ORDER_HISTORY_WINDOW_DAYS):
                    aged_gtd_ids.add(str(local_order.identifier))

        # Preserve aged GTD orders by temporarily flagging them as synced if absent from
        # 30-day search so base sync_orders never auto-cancels/expires them blindly.
        protected_prev_flags: dict[str, bool | None] = {}
        for oid in aged_gtd_ids:
            tracked = self.get_tracked_order(oid)
            if tracked is not None:
                protected_prev_flags[oid] = getattr(tracked, "_synced_from_broker", None)
                tracked._synced_from_broker = True

        try:
            super().sync_orders(strategy)
        finally:
            for oid, prev in protected_prev_flags.items():
                tracked = self.get_tracked_order(oid)
                if tracked is None:
                    continue
                if prev is None:
                    if hasattr(tracked, "_synced_from_broker"):
                        delattr(tracked, "_synced_from_broker")
                else:
                    tracked._synced_from_broker = prev
                if tracked.is_active():
                    self._unreconciled_aged_orders.add(oid)
                    logger.warning(
                        "Public.com aged GTD order %s exceeds the 30-day order lookup window; "
                        "not assuming expired without explicit broker confirmation.",
                        oid,
                    )

    # ------------------------------------------------------------------
    # Response parsing
    # ------------------------------------------------------------------

    def _parse_broker_order(self, response: dict[str, Any], strategy_name: str, strategy_object=None) -> Order | None:
        if not isinstance(response, dict) or not response.get("orderId"):
            return None

        order_id = str(response["orderId"])
        legs = response.get("legs") if isinstance(response.get("legs"), list) else None
        is_multileg = (
            bool(legs and len(legs) >= 2)
            or str((response.get("instrument") or {}).get("type") or "").upper() == "MULTI_LEG_INSTRUMENT"
        )
        if is_multileg:
            return self._parse_multileg_order(response, strategy_name)

        instrument = response.get("instrument")
        if not isinstance(instrument, dict):
            instrument = {"symbol": response.get("symbol"), "type": response.get("instrumentType") or "EQUITY"}
        asset, quote_asset = public_instrument_to_asset(instrument)

        raw_type = str(response.get("orderType") or response.get("type") or "").strip().upper()
        order_type = _WIRE_TO_ORDER_TYPE.get(raw_type, "unknown")

        raw_side = str(response.get("orderSide") or response.get("side") or "").strip().upper()
        open_close = str(response.get("openCloseIndicator") or "").strip().upper()
        if asset.asset_type == Asset.AssetType.OPTION and open_close in ("OPEN", "CLOSE"):
            side = {
                ("BUY", "OPEN"): Order.OrderSide.BUY_TO_OPEN,
                ("BUY", "CLOSE"): Order.OrderSide.BUY_TO_CLOSE,
                ("SELL", "OPEN"): Order.OrderSide.SELL_TO_OPEN,
                ("SELL", "CLOSE"): Order.OrderSide.SELL_TO_CLOSE,
            }.get((raw_side, open_close), raw_side.lower() or "unknown")
        else:
            side = raw_side.lower() if raw_side in ("BUY", "SELL") else "unknown"

        raw_status = str(response.get("status") or "").strip().upper()
        status = _STATUS_MAP.get(raw_status, "unknown")

        raw_qty = response.get("quantity")
        quantity = require_decimal(raw_qty, "order quantity") if raw_qty not in (None, "") else Decimal("0")

        expiration = response.get("expiration") if isinstance(response.get("expiration"), dict) else {}
        tif = str(expiration.get("timeInForce") or response.get("timeInForce") or "DAY").strip().lower()
        gtd = parse_iso_timestamp(expiration.get("expirationTime") or response.get("expirationTime"))

        prices: dict[str, Any] = {}
        limit_val = optional_finite_float(response.get("limitPrice"))
        stop_val = optional_finite_float(response.get("stopPrice"))
        if order_type == Order.OrderType.STOP_LIMIT:
            if stop_val is not None:
                prices["stop_price"] = stop_val
            if limit_val is not None:
                prices["stop_limit_price"] = limit_val
        elif order_type == Order.OrderType.LIMIT:
            if limit_val is not None:
                prices["limit_price"] = limit_val
        elif order_type == Order.OrderType.STOP:
            if stop_val is not None:
                prices["stop_price"] = stop_val
        elif order_type == Order.OrderType.TRAIL:
            trail_obj = response.get("trailingStop") if isinstance(response.get("trailingStop"), dict) else {}
            trail_type = str(trail_obj.get("type") or "").upper()
            trail_val = optional_finite_float(trail_obj.get("value"))
            if trail_type == "AMOUNT" and trail_val is not None:
                prices["trail_price"] = trail_val
            elif trail_type == "PERCENTAGE" and trail_val is not None:
                prices["trail_percent"] = trail_val

        if gtd is not None:
            prices["good_till_date"] = gtd

        avg_fill = optional_finite_float(
            response.get("averagePrice")
            if response.get("averagePrice") not in (None, "")
            else response.get("avgFillPrice")
        )

        raw_class = str(response.get("orderClass") or "").strip().upper()
        order_class = {
            "BRACKET": Order.OrderClass.BRACKET,
            "OTO": Order.OrderClass.OTO,
            "OCO": Order.OrderClass.OCO,
            "SIMPLE": Order.OrderClass.SIMPLE,
        }.get(raw_class, Order.OrderClass.SIMPLE)

        params: dict[str, Any] = {}
        raw_session = response.get("equityMarketSession")
        if raw_session:
            params["equityMarketSession"] = _RESPONSE_SESSION_NORMALIZATION.get(
                str(raw_session).strip().upper(),
                str(raw_session).strip().upper(),
            )
            params["rawEquityMarketSession"] = str(raw_session).strip().upper()
        if response.get("amount") not in (None, ""):
            params["amount"] = str(response["amount"])

        # Avoid Order.__init__ auto-validation failure if a broker snapshot omits secondary prices
        # on an already-created bracket/OCO order by parsing as SIMPLE then setting order_class.
        init_class = Order.OrderClass.SIMPLE if order_class != Order.OrderClass.SIMPLE else order_class
        order = Order(
            strategy_name,
            asset,
            quantity,
            side,
            order_type=order_type,
            order_class=init_class,
            status=status,
            identifier=order_id,
            quote=quote_asset,
            time_in_force=tif,
            avg_fill_price=avg_fill,
            custom_params=params or None,
            **prices,
        )
        order.order_class = order_class
        return self._attach_execution_metadata(order, response)

    def _parse_multileg_order(self, response: dict[str, Any], strategy_name: str) -> Order:
        order_id = str(response["orderId"])
        legs = response.get("legs") or []
        children: list[Order] = []
        underlying = ""
        for leg in legs:
            if not isinstance(leg, dict):
                continue
            inst = leg.get("instrument") if isinstance(leg.get("instrument"), dict) else {}
            leg_asset, _ = public_instrument_to_asset(inst)
            if not underlying:
                underlying = leg_asset.symbol
            raw_side = str(leg.get("side") or "").upper()
            open_close = str(leg.get("openCloseIndicator") or "").upper()
            if leg_asset.asset_type == Asset.AssetType.OPTION and open_close in ("OPEN", "CLOSE"):
                leg_side = {
                    ("BUY", "OPEN"): Order.OrderSide.BUY_TO_OPEN,
                    ("BUY", "CLOSE"): Order.OrderSide.BUY_TO_CLOSE,
                    ("SELL", "OPEN"): Order.OrderSide.SELL_TO_OPEN,
                    ("SELL", "CLOSE"): Order.OrderSide.SELL_TO_CLOSE,
                }.get((raw_side, open_close), raw_side.lower() or "buy")
            else:
                leg_side = raw_side.lower() or "buy"
            ratio = require_decimal(leg.get("ratioQuantity") or 1, "leg ratioQuantity")
            children.append(
                Order(
                    strategy_name,
                    leg_asset,
                    ratio,
                    leg_side,
                    order_type=Order.OrderType.LIMIT,
                    identifier=str(leg.get("legId") or leg.get("id") or f"{order_id}:{len(children)}"),
                )
            )

        if not underlying:
            underlying = str((response.get("instrument") or {}).get("symbol") or "MULTILEG").upper()
        limit_val = optional_finite_float(response.get("limitPrice"))
        avg_fill = optional_finite_float(response.get("averagePrice"))
        qty = require_decimal(response.get("quantity") or 1, "multileg quantity")
        expiration = response.get("expiration") if isinstance(response.get("expiration"), dict) else {}
        tif = str(expiration.get("timeInForce") or "DAY").strip().lower()
        raw_status = str(response.get("status") or "").strip().upper()
        status = _STATUS_MAP.get(raw_status, "unknown")
        side = Order.OrderSide.BUY if (limit_val is None or limit_val >= 0) else Order.OrderSide.SELL

        order = Order(
            strategy_name,
            Asset(underlying, asset_type=Asset.AssetType.MULTILEG),
            qty,
            side,
            order_type=Order.OrderType.LIMIT,
            order_class=Order.OrderClass.MULTILEG,
            limit_price=limit_val,
            time_in_force=tif,
            status=status,
            child_orders=children,
            identifier=order_id,
            avg_fill_price=avg_fill,
        )
        return self._attach_execution_metadata(order, response)

    @staticmethod
    def _attach_execution_metadata(order: Order, row: dict[str, Any]) -> Order:
        filled_raw = row.get("filledQuantity")
        if filled_raw not in (None, ""):
            order.filled_quantity = require_decimal(filled_raw, "filledQuantity")
        order.broker_status = str(row.get("status") or "").strip().upper() or None
        order.broker_create_date = parse_iso_timestamp(row.get("createdAt") or row.get("openedAt"))
        order.broker_update_date = (
            parse_iso_timestamp(row.get("closedAt") or row.get("updatedAt"))
            or order.broker_create_date
        )
        bracket_id = row.get("bracketId")
        if bracket_id and str(bracket_id) != str(order.identifier):
            order.parent_identifier = str(bracket_id)
        if row.get("rejectReason") or row.get("errorMessage"):
            order.error_message = str(row.get("rejectReason") or row.get("errorMessage"))
        raw_keep = {
            k: row[k]
            for k in (
                "orderId",
                "bracketId",
                "orderClass",
                "version",
                "equityMarketSession",
                "status",
                "fees",
            )
            if k in row and row[k] is not None
        }
        if raw_keep:
            order.update_raw(raw_keep)
        return order

    # ------------------------------------------------------------------
    # Real-time order update (versioned) & trade-bust reconciliation
    # ------------------------------------------------------------------

    def handle_order_update(self, payload: dict[str, Any]) -> Order | None:
        """Apply a Public.com ``ORDER_UPDATE`` event strictly ordered by ``version``."""
        if not isinstance(payload, dict):
            return None
        data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        order_id = str(data.get("orderId") or "").strip()
        if not order_id:
            return None

        version = data.get("version")
        with self._lock:
            if isinstance(version, int):
                last_ver = self._order_versions.get(order_id)
                if last_ver is not None and version < last_ver:
                    return self.get_tracked_order(order_id)
                self._order_versions[order_id] = version

            tracked = self.get_tracked_order(order_id)
            if tracked is None:
                return None

            # Merge full snapshot fields with existing tracked fields if stream omits instrument/qty.
            merged = dict(data)
            if "instrument" not in merged:
                merged["instrument"] = asset_to_public_instrument(tracked.asset, quote=tracked.quote)
            if "quantity" not in merged:
                merged["quantity"] = str(tracked.quantity)
            if "orderSide" not in merged and "side" not in merged:
                merged["orderSide"] = _ORDER_SIDES_TO_WIRE.get(tracked.side, "BUY")
            if "orderType" not in merged and "type" not in merged:
                merged["orderType"] = _ORDER_TYPES_TO_WIRE.get(tracked.order_type, "LIMIT")

            observed = self._parse_broker_order(merged, tracked.strategy)
            if observed is not None:
                self._apply_direct_order_observation(tracked, observed)
            return tracked

    def handle_trade_event(
        self,
        payload: dict[str, Any],
        *,
        reconcile_positions: bool = True,
    ) -> dict[str, Any]:
        """Record a Public.com ``TRADE`` event by ``tradeId`` and reconcile trade busts.

        A Public.com trade event may have ``orderId=None``, and a previously
        executed ``tradeId`` can later arrive with ``status="CANCELLED"`` (a trade
        bust). Trade busts are distinct from order cancellations: they do NOT mark
        the parent order as ``CANCELED``, they reverse the busted fill quantity
        idempotently, and they trigger REST position/order reconciliation.
        """
        if not isinstance(payload, dict):
            raise ValueError("Public.com trade event must be a dict")
        data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        trade_id = str(data.get("tradeId") or "").strip()
        if not trade_id:
            raise ValueError("Public.com trade event is missing tradeId")

        order_id = str(data.get("orderId") or "").strip() or None
        raw_status = str(data.get("status") or payload.get("type") or "EXECUTED").strip().upper()
        is_bust = raw_status in ("CANCELLED", "CANCELED", "TRADE_CANCELLED", "BUSTED", "REVERSED")
        qty_dec = (
            require_decimal(data.get("quantity"), "trade quantity")
            if data.get("quantity") not in (None, "")
            else Decimal("0")
        )
        price_val = optional_finite_float(data.get("price"))

        with self._lock:
            existing = self._trades_by_id.get(trade_id)
            fallback_qty = existing.get("quantity", Decimal("0")) if existing else Decimal("0")
            record = {
                "tradeId": trade_id,
                "orderId": order_id or (existing.get("orderId") if existing else None),
                "quantity": qty_dec if qty_dec > 0 else fallback_qty,
                "price": price_val if price_val is not None else (existing.get("price") if existing else None),
                "status": "CANCELLED" if is_bust else raw_status,
                "busted": is_bust,
            }
            self._trades_by_id[trade_id] = record

            if not is_bust:
                return dict(record)

            # Idempotent bust handling: never double-reverse the same tradeId.
            if trade_id in self._busted_trade_ids:
                return {**record, "already_reconciled": True}
            self._busted_trade_ids.add(trade_id)
            self._needs_position_reconciliation = True

            effective_order_id = record["orderId"]
            busted_qty = record["quantity"]
            tracked = self.get_tracked_order(effective_order_id) if effective_order_id else None
            reversed_qty = Decimal("0")

            if tracked is not None and busted_qty > 0:
                current_filled = sum(
                    (Decimal(str(tx.quantity)) for tx in tracked.transactions),
                    Decimal("0"),
                )
                if current_filled > 0:
                    # Remove or reduce matching transaction(s) without marking the order CANCELED.
                    remaining_to_reverse = min(busted_qty, current_filled)
                    new_transactions = []
                    for tx in reversed(list(tracked.transactions)):
                        tx_qty = Decimal(str(tx.quantity))
                        if remaining_to_reverse <= 0:
                            new_transactions.append(tx)
                            continue
                        if tx_qty <= remaining_to_reverse:
                            remaining_to_reverse -= tx_qty
                            reversed_qty += tx_qty
                        else:
                            kept_qty = tx_qty - remaining_to_reverse
                            reversed_qty += remaining_to_reverse
                            remaining_to_reverse = Decimal("0")
                            new_transactions.append(Order.Transaction(quantity=kept_qty, price=tx.price))
                    new_transactions.reverse()
                    tracked.transactions = new_transactions

                new_filled = sum((Decimal(str(tx.quantity)) for tx in tracked.transactions), Decimal("0"))
                tracked.filled_quantity = new_filled
                if hasattr(tracked, "_broker_synced_filled_quantity"):
                    tracked._broker_synced_filled_quantity = new_filled
                if new_filled < Decimal(str(tracked.quantity)) and tracked.is_filled():
                    tracked._filled_event.clear()
                    tracked._closed_event.clear()
                    tracked.status = (
                        Order.OrderStatus.PARTIALLY_FILLED
                        if new_filled > 0
                        else Order.OrderStatus.OPEN
                    )
                    self._filled_orders.remove(tracked.identifier, key="identifier")
                    if new_filled > 0:
                        self._partially_filled_orders.append(tracked)
                    else:
                        self._new_orders.append(tracked)
                tracked.update_raw({"lastBustedTradeId": trade_id})

            bust_entry = {
                "tradeId": trade_id,
                "orderId": effective_order_id,
                "busted_quantity": float(busted_qty),
                "reversed_quantity": float(reversed_qty),
                "price": record["price"],
                "reconciled": False,
            }
            self._trade_busts.append(bust_entry)

        # Perform REST reconciliation outside lock to verify actual positions & order state.
        if reconcile_positions and not self.IS_BACKTESTING_BROKER:
            try:
                strategy_name = tracked.strategy if tracked is not None else getattr(self, "_strategy_name", None)
                if strategy_name is not None:
                    self._pull_positions(strategy_name)
                if effective_order_id and tracked is not None:
                    refreshed = self._safe_pull_order(effective_order_id, tracked.strategy)
                    if refreshed is not None and refreshed.broker_status in _STATUS_MAP:
                        with self._lock:
                            self._apply_direct_order_observation(tracked, refreshed)
                bust_entry["reconciled"] = True
            except (PublicAPIError, ValueError) as exc:
                logger.warning(
                    "Public.com trade-bust reconciliation deferred (%s); position reconciliation still flagged.",
                    type(exc).__name__,
                )

        return dict(bust_entry)

    # ------------------------------------------------------------------
    # PollingStream lifecycle
    # ------------------------------------------------------------------

    def _get_stream_object(self):
        return PollingStream(polling_interval=5)

    def _register_stream_events(self):
        self.stream.add_action(self.stream.POLL_EVENT)(self._poll_tracked_orders)

    def _run_stream(self):
        self._stream_established()
        self.stream._run()

    def _poll_tracked_orders(self):
        if self.IS_BACKTESTING_BROKER:
            return
        orders = [
            order
            for order in self.get_all_orders()
            if order.is_active() and not order.is_filled() and not order.is_canceled()
        ]
        if not orders:
            return
        index = self._poll_offset % len(orders)
        selected = (orders[index:] + orders[:index])[:4]
        self._poll_offset += len(selected)
        for order in selected:
            try:
                self._refresh_tracked_order(order)
            except (PublicAPIError, ValueError, ArithmeticError) as exc:
                logger.warning(
                    "Public.com order poll failed (%s); will retry on next poll",
                    type(exc).__name__,
                )

    def _refresh_tracked_order(self, order: Order) -> bool:
        observed = self._pull_order(order.identifier, order.strategy)
        if observed is not None and observed.broker_status in _STATUS_MAP:
            with self._lock:
                return bool(self._apply_direct_order_observation(order, observed))
        return False

    def cleanup_streams(self):
        super().cleanup_streams()
        public_data = getattr(self, "_public_data", None)
        if public_data is not None and public_data is not getattr(self, "_external_data_source", None):
            public_data.shutdown()
        client = getattr(self, "_client", None)
        if client is not None and hasattr(client, "close"):
            client.close()
