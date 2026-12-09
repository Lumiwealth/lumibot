from __future__ import annotations

import asyncio
import contextlib
import json
import os
import queue
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError, ORDER_NATIVE, ORDER_UNSUPPORTED
from lumibot.data_sources.polymarket_data import PolymarketData
from lumibot.entities import Asset, Order, Position
from lumibot.trading_builtins import CustomStream, PollingStream


POLYMARKET_SECRET_KEYS = {
    "PRIVATE_KEY",
    "CLOB_API_KEY",
    "CLOB_API_SECRET",
    "CLOB_API_PASSPHRASE",
    "RELAYER_API_KEY",
    "RELAYER_API_KEY_ADDRESS",
    "BUILDER_API_KEY",
    "BUILDER_SECRET",
    "BUILDER_PASSPHRASE",
    "BUILDER_PASS_PHRASE",
    "API_CREDENTIALS_JSON",
}


@dataclass(frozen=True)
class PolymarketCredentials:
    private_key: str | None = None
    owner_address: str | None = None
    wallet_address: str | None = None
    signature_type: str | None = None
    clob_api_key: str | None = None
    clob_api_secret: str | None = None
    clob_api_passphrase: str | None = None
    relayer_api_key: str | None = None
    relayer_api_key_address: str | None = None
    api_credentials_json: str | None = None
    builder_code: str | None = None


class PolymarketCredentialStore:
    """Loads Polymarket CLOB credentials without logging raw secret values."""

    ENV_PREFIX = "POLYMARKET_"

    def __init__(self, config: dict | None = None):
        self.config = config or {}

    def load(self) -> PolymarketCredentials:
        return PolymarketCredentials(
            private_key=self._get("PRIVATE_KEY"),
            owner_address=self._get("OWNER_ADDRESS"),
            wallet_address=self._get("WALLET_ADDRESS"),
            signature_type=self._get("SIGNATURE_TYPE"),
            clob_api_key=self._get("CLOB_API_KEY"),
            clob_api_secret=self._get("CLOB_API_SECRET"),
            clob_api_passphrase=self._get("CLOB_API_PASSPHRASE"),
            relayer_api_key=self._get("RELAYER_API_KEY"),
            relayer_api_key_address=self._get("RELAYER_API_KEY_ADDRESS"),
            api_credentials_json=self._get("API_CREDENTIALS_JSON"),
            builder_code=self._get("BUILDER_CODE"),
        )

    def redacted_config(self) -> dict:
        redacted = {}
        for key, value in self.config.items():
            if self._is_secret_key(key):
                redacted[key] = "<redacted>" if value else value
            else:
                redacted[key] = value
        return redacted

    def _get(self, suffix: str) -> str | None:
        return self.config.get(suffix) or self.config.get(f"{self.ENV_PREFIX}{suffix}") or os.environ.get(
            f"{self.ENV_PREFIX}{suffix}"
        )

    @staticmethod
    def _is_secret_key(key: str) -> bool:
        normalized = key.removeprefix("POLYMARKET_")
        return normalized in POLYMARKET_SECRET_KEYS


class PolymarketCLOBStream(CustomStream):
    """LumiBot stream bridge for Polymarket market/user events.

    Public market events update the attached PolymarketData quote cache. Private user events are reconciled into the
    normal LumiBot order lifecycle events. HTTP polling remains active as the reconciliation source of truth.
    """

    def __init__(
        self,
        broker: "Polymarket",
        *,
        polling_interval: float = 5.0,
        use_websocket: bool = True,
        market_token_ids: list[str] | None = None,
        websocket_factory: Any | None = None,
    ):
        super().__init__()
        self.broker = broker
        self.polling_interval = polling_interval
        self.use_websocket = use_websocket
        self.market_token_ids = {str(token_id) for token_id in (market_token_ids or []) if token_id}
        self.websocket_factory = websocket_factory
        self._websocket_threads: list[threading.Thread] = []
        self._seen_user_event_keys: set[tuple[str, str, str]] = set()
        self._matched_qty_by_order: dict[str, Decimal] = {}
        self._trade_fills_by_order: dict[str, dict[str, Decimal]] = {}
        self._trade_applied_deltas_by_order: dict[str, dict[str, tuple[Decimal, float | None]]] = {}
        self._order_associated_trades: dict[str, set[str]] = {}
        self._seen_trade_ids_by_order: dict[str, set[str]] = {}
        self._unattributed_order_qty: dict[str, Decimal] = {}
        self._terminal_filled_orders: set[str] = set()
        self._trade_stub_orders: set[str] = set()
        self._orders_by_id: dict[str, Order] = {}
        self._cached_signer_address: str | None = None
        self._signer_address_checked: bool = False
        self.enqueue_timeout: float = 0.25

    _BATCH_QUEUE_EVENT = "__polymarket_batch__"
    _REVERT_TRADE_FILL_EVENT = "__polymarket_revert_trade_fill__"

    def subscribe_market_assets(self, token_ids: list[str] | tuple[str, ...] | set[str]) -> None:
        for token_id in token_ids or []:
            if token_id:
                self.market_token_ids.add(str(token_id))

    def handle_market_event(self, event: Any) -> None:
        self.broker.data_source.apply_market_event(event)

    def _apply_revert_trade_fill(self, order: Order | None, quantity: Any, price: Any) -> None:
        if order is None or quantity is None:
            return
        revert_dec = self.broker._decimal(quantity)
        if revert_dec <= 0:
            return
        price_val = float(price) if price is not None else None
        lock = getattr(self.broker, "_lock", None)
        ctx = lock if lock is not None else contextlib.nullcontext()
        with ctx:
            txs = getattr(order, "transactions", None)
            if isinstance(txs, list) and txs:
                match_idx = None
                for idx in range(len(txs) - 1, -1, -1):
                    tx_qty = self.broker._decimal(txs[idx].quantity)
                    price_ok = (
                        price_val is None
                        or txs[idx].price is None
                        or abs(float(txs[idx].price) - price_val) <= 1e-9
                    )
                    if abs(tx_qty - revert_dec) <= Decimal("1e-9") and price_ok:
                        match_idx = idx
                        break
                if match_idx is None:
                    for idx in range(len(txs) - 1, -1, -1):
                        if abs(self.broker._decimal(txs[idx].quantity) - revert_dec) <= Decimal("1e-9"):
                            match_idx = idx
                            break
                if match_idx is not None:
                    txs.pop(match_idx)
                else:
                    remaining = revert_dec
                    for idx in range(len(txs) - 1, -1, -1):
                        if remaining <= 0:
                            break
                        tx_qty = self.broker._decimal(txs[idx].quantity)
                        if tx_qty <= remaining + Decimal("1e-9"):
                            remaining -= tx_qty
                            txs.pop(idx)
                        else:
                            txs[idx] = order.Transaction(
                                price=txs[idx].price,
                                quantity=float(tx_qty - remaining),
                            )
                            remaining = Decimal("0")

            if (
                not getattr(order, "transactions", None)
                and hasattr(self.broker, "_partially_filled_orders")
                and order in self.broker._partially_filled_orders
            ):
                self.broker._partially_filled_orders.remove(order.identifier, key="identifier")
                order.status = self.broker.NEW_ORDER
                order.set_new()
                if order not in self.broker._new_orders:
                    self.broker._new_orders.append(order)

    def _process_queue_event(self, event, payload):
        if event == self._BATCH_QUEUE_EVENT and isinstance(payload, dict):
            for sub_event, sub_payload in payload.get("items") or ():
                self._process_queue_event(sub_event, sub_payload)
            return
        if event == self._REVERT_TRADE_FILL_EVENT and isinstance(payload, dict):
            self._apply_revert_trade_fill(
                payload.get("order"),
                payload.get("quantity"),
                payload.get("price"),
            )
            return
        super()._process_queue_event(event, payload)

    def _enqueue_user_event(self, event: str, **payload: Any) -> bool:
        if self._stop_event.is_set():
            return False
        try:
            if self.enqueue_timeout and self.enqueue_timeout > 0:
                self._queue.put((event, payload), block=True, timeout=self.enqueue_timeout)
            else:
                self._queue.put_nowait((event, payload))
            return True
        except queue.Full:
            self.broker.logger.warning(f"Polymarket user stream queue full, deferring state commit for {event}")
            return False

    def _enqueue_user_events_atomic(self, items: list[tuple[str, dict[str, Any]]]) -> bool:
        if not items:
            return True
        if len(items) == 1:
            event, payload = items[0]
            return self._enqueue_user_event(event, **payload)
        return self._enqueue_user_event(self._BATCH_QUEUE_EVENT, items=items)

    def _is_known_order_id(self, order_id: str) -> bool:
        if not order_id:
            return False
        if (
            order_id in self._orders_by_id
            or order_id in self._matched_qty_by_order
            or order_id in self.broker._recent_order_cache
        ):
            return True
        if hasattr(self.broker, "get_tracked_order"):
            return self.broker.get_tracked_order(order_id, use_placeholders=True) is not None
        return False

    def _lookup_existing_order(self, order_id: str) -> Order | None:
        if not order_id:
            return None
        existing = None
        if hasattr(self.broker, "get_tracked_order"):
            existing = self.broker.get_tracked_order(order_id, use_placeholders=True)
        if existing is None:
            existing = self._orders_by_id.get(order_id)
        return existing

    def _positive_original_size_decimal(self, payload: dict | None) -> Decimal | None:
        if payload is None:
            return None
        raw_orig = self.broker._first_present(payload, "original_size", "originalSize")
        if raw_orig is None or (isinstance(raw_orig, str) and not raw_orig.strip()):
            return None
        try:
            orig_dec = self.broker._decimal(raw_orig)
        except ValueError:
            return None
        return orig_dec if orig_dec > 0 else None

    def _known_order_total_decimal(
        self,
        order_id: str,
        target_order: Order,
        payload: dict,
        *,
        is_trade: bool = False,
        force_stub: bool = False,
    ) -> Decimal | None:
        orig_dec = self._positive_original_size_decimal(payload)
        if orig_dec is not None:
            return orig_dec
        if is_trade and (force_stub or order_id in self._trade_stub_orders):
            return None
        if target_order.quantity is not None:
            qty_dec = self.broker._decimal(target_order.quantity)
            if qty_dec > 0:
                return qty_dec
        return None

    def _resolve_target_order(
        self,
        parsed: Order,
        *,
        payload: dict | None = None,
        is_trade: bool = False,
    ) -> Order:
        order_id = parsed.identifier
        if not order_id:
            return parsed
        existing = self._lookup_existing_order(order_id)
        if existing is None:
            return parsed
        existing._raw = getattr(parsed, "_raw", None)
        if getattr(parsed, "broker_update_date", None):
            existing.broker_update_date = parsed.broker_update_date
        if parsed.avg_fill_price is not None:
            existing._avg_fill_price = parsed.avg_fill_price
        if (existing.asset is None or existing.asset.symbol == "UNKNOWN") and parsed.asset is not None:
            existing.asset = parsed.asset
        raw_orig = self.broker._first_present(payload, "original_size", "originalSize") if payload is not None else None
        authoritative_orig: float | None = None
        if raw_orig is not None and not (isinstance(raw_orig, str) and not raw_orig.strip()):
            try:
                orig_dec = self.broker._decimal(raw_orig)
            except ValueError:
                orig_dec = Decimal("0")
            if orig_dec > 0:
                authoritative_orig = float(orig_dec)
        if not existing.quantity and parsed.quantity:
            existing.quantity = authoritative_orig if authoritative_orig is not None else parsed.quantity
            if authoritative_orig is not None:
                self._trade_stub_orders.discard(order_id)
        elif authoritative_orig is not None and (order_id in self._trade_stub_orders or not is_trade):
            existing.quantity = authoritative_orig
            self._trade_stub_orders.discard(order_id)
        if existing.side == Order.OrderSide.UNKNOWN and parsed.side != Order.OrderSide.UNKNOWN:
            existing.side = parsed.side
        return existing

    def _derived_signer_address(self) -> str | None:
        if self._signer_address_checked:
            return self._cached_signer_address
        self._signer_address_checked = True
        private_key = self.broker.credentials.private_key
        if not private_key:
            return None
        try:
            from eth_account import Account

            self._cached_signer_address = str(Account.from_key(private_key).address).strip().lower()
        except Exception:
            self._cached_signer_address = None
        return self._cached_signer_address

    def _known_account_identities(self) -> tuple[set[str], set[str]]:
        known_addrs = {
            addr.strip().lower()
            for addr in self.broker._position_query_addresses()
            if addr and str(addr).strip()
        }
        if self.broker.credentials.relayer_api_key_address:
            known_addrs.add(str(self.broker.credentials.relayer_api_key_address).strip().lower())
        secure_client = getattr(self.broker, "_secure_client", None)
        if secure_client is not None:
            funder = getattr(secure_client, "funder", None)
            if isinstance(funder, str) and funder.strip():
                known_addrs.add(funder.strip().lower())
            signer = getattr(secure_client, "signer", None)
            if signer is not None:
                signer_addr = getattr(signer, "address", None)
                try:
                    resolved_addr = signer_addr() if callable(signer_addr) else signer_addr
                except Exception:
                    resolved_addr = None
                if isinstance(resolved_addr, str) and resolved_addr.strip():
                    known_addrs.add(resolved_addr.strip().lower())
        signer_from_key = self._derived_signer_address()
        if signer_from_key:
            known_addrs.add(signer_from_key)

        known_owners = set(known_addrs)
        for creds_source in (
            {"api_key": self.broker.credentials.clob_api_key},
            self.broker._derived_api_creds,
            self.broker._build_api_creds_from_loaded_values(),
            getattr(secure_client, "creds", None) if secure_client is not None else None,
        ):
            if not creds_source:
                continue
            api_key = self.broker._first_present(creds_source, "api_key", "apiKey", "key")
            if api_key and str(api_key).strip():
                known_owners.add(str(api_key).strip().lower())
        return known_addrs, known_owners

    @staticmethod
    def _extract_associated_trade_ids(payload: dict | None) -> set[str]:
        if not payload:
            return set()
        raw = Polymarket._first_present(payload, "associate_trades", "associateTrades")
        if raw is None:
            return set()
        if isinstance(raw, (list, tuple, set)):
            return {str(item).strip() for item in raw if item is not None and str(item).strip()}
        if isinstance(raw, str):
            return {part.strip() for part in raw.split(",") if part.strip()}
        return set()

    def _record_order_delta_attribution(self, order_id: str, payload: dict, delta: Decimal) -> None:
        assoc_ids = self._extract_associated_trade_ids(payload)
        if assoc_ids:
            self._order_associated_trades.setdefault(order_id, set()).update(assoc_ids)
        elif delta > 0:
            self._unattributed_order_qty[order_id] = (
                self._unattributed_order_qty.get(order_id, Decimal("0")) + delta
            )

    def _fetch_authoritative_order(self, order_id: str) -> dict | None:
        if not order_id:
            return None
        secure_client = self.broker._maybe_secure_client()
        if secure_client is None:
            return None
        try:
            raw = self.broker._call_if_exists(secure_client, "get_order", order_id)
        except Exception:
            self.broker.logger.debug(
                f"Failed to fetch authoritative Polymarket order {order_id}",
                exc_info=True,
            )
            return None
        payload = PolymarketData._model_to_dict(raw)
        return payload if isinstance(payload, dict) and payload else None

    def _authoritative_trade_already_counted(
        self,
        order_id: str,
        trade_id: str,
        leg_qty: Decimal,
        prior: Decimal,
    ) -> tuple[bool, Decimal | None, set[str]]:
        """Check authoritative REST order/trade state before deduplicating an unattributed order delta.

        Returns (already_counted, authoritative_matched, authoritative_associated_ids).
        Never deduplicates by quantity equality alone.
        """
        auth_raw = self._fetch_authoritative_order(order_id)
        if auth_raw is not None:
            auth_assoc = self._extract_associated_trade_ids(auth_raw)
            auth_matched = self.broker._matched_quantity_decimal(auth_raw)
            if auth_assoc:
                if trade_id and trade_id not in auth_assoc:
                    return False, auth_matched, auth_assoc
                if auth_matched is not None:
                    return auth_matched <= prior, auth_matched, auth_assoc
                seen_ids = self._seen_trade_ids_by_order.get(order_id, set())
                unseen_auth = auth_assoc - seen_ids
                if trade_id and unseen_auth == {trade_id}:
                    return True, None, auth_assoc
                return False, None, auth_assoc
            if auth_matched is not None:
                return auth_matched <= prior, auth_matched, set()

        secure_client = self.broker._maybe_secure_client()
        if secure_client is not None:
            try:
                raw_trades = self.broker._call_if_exists(secure_client, "get_trades")
            except Exception:
                raw_trades = None
            if raw_trades is not None:
                matched_sum = Decimal("0")
                matched_count = 0
                saw_trade_id = False
                for row in self.broker._listify(raw_trades):
                    row_dict = PolymarketData._model_to_dict(row) or {}
                    row_status = str(self.broker._first_present(row_dict, "status", "state") or "").strip().lower()
                    if row_status in {"failed", "error", "rejected"}:
                        continue
                    legs = self._extract_trade_legs(row_dict)
                    for _, leg_p in legs:
                        if self.broker._resolve_order_identifier(leg_p) != order_id:
                            continue
                        qty = self.broker._matched_quantity_decimal(leg_p)
                        if qty is None:
                            qty_f = self.broker._order_quantity(leg_p, Order.OrderSide.BUY)
                            qty = self.broker._decimal(qty_f) if qty_f is not None else None
                        if qty is not None and qty > 0:
                            matched_sum += qty
                            matched_count += 1
                            rid = str(
                                self.broker._first_present(
                                    row_dict,
                                    "trade_id",
                                    "tradeId",
                                    "id",
                                    "transactionHash",
                                    "transaction_hash",
                                )
                                or ""
                            ).strip()
                            if trade_id and rid == trade_id:
                                saw_trade_id = True
                if matched_count > 0:
                    effective_sum = matched_sum if (not trade_id or saw_trade_id) else (matched_sum + leg_qty)
                    return effective_sum <= prior, effective_sum, set()

        return False, None, set()

    def _extract_trade_legs(self, payload: dict) -> list[tuple[str, dict]]:
        trade_id = str(
            self.broker._first_present(
                payload,
                "trade_id",
                "tradeId",
                "id",
                "transactionHash",
                "transaction_hash",
            )
            or ""
        )
        trader_side = str(self.broker._first_present(payload, "trader_side", "traderSide") or "").strip().upper()
        raw_makers = self.broker._first_present(payload, "maker_orders", "makerOrders")
        maker_list = (
            [PolymarketData._model_to_dict(item) or {} for item in raw_makers]
            if isinstance(raw_makers, (list, tuple))
            else []
        )
        known_addrs, known_owners = self._known_account_identities()

        legs: list[tuple[str, dict]] = []
        for idx, maker in enumerate(maker_list):
            if not isinstance(maker, dict):
                continue
            maker_oid = str(self.broker._first_present(maker, "order_id", "orderId", "orderID", "id") or "")
            if not maker_oid:
                continue
            maker_addr = str(self.broker._first_present(maker, "maker_address", "makerAddress") or "").strip().lower()
            maker_owner = str(self.broker._first_present(maker, "owner", "api_key", "apiKey") or "").strip().lower()
            matches_maker = (
                self._is_known_order_id(maker_oid)
                or bool(maker_addr and maker_addr in known_addrs)
                or bool(maker_owner and maker_owner in known_owners)
            )
            if not matches_maker:
                continue
            leg_payload = dict(payload)
            leg_payload.pop("taker_order_id", None)
            leg_payload.pop("takerOrderId", None)
            leg_payload.pop("maker_orders", None)
            leg_payload.pop("makerOrders", None)
            leg_payload["order_id"] = maker_oid
            maker_asset = self.broker._first_present(maker, "asset_id", "assetId", "token_id", "tokenId", "asset")
            if maker_asset is not None:
                leg_payload["asset_id"] = maker_asset
            maker_side = self.broker._first_present(maker, "side", "direction")
            if maker_side is not None:
                leg_payload["side"] = maker_side
            maker_price = self.broker._first_present(maker, "price", "limitPrice")
            if maker_price is not None:
                leg_payload["price"] = maker_price
            maker_size = self.broker._first_present(
                maker,
                "matched_amount",
                "matchedAmount",
                "size",
                "shares",
                "quantity",
            )
            if maker_size is not None:
                leg_payload["size"] = maker_size
            leg_key = f"{trade_id or maker_oid}:maker:{maker_oid}:{idx}"
            legs.append((leg_key, leg_payload))

        taker_oid = str(
            self.broker._first_present(
                payload,
                "taker_order_id",
                "takerOrderId",
                "order_id",
                "orderId",
                "orderID",
            )
            or ""
        )
        include_taker = bool(taker_oid) and (
            trader_side == "TAKER"
            or self._is_known_order_id(taker_oid)
            or (trader_side != "MAKER" and not legs and not maker_list)
        )
        if include_taker:
            leg_payload = dict(payload)
            leg_payload["order_id"] = taker_oid
            leg_key = f"{trade_id or taker_oid}:taker:{taker_oid}"
            legs.append((leg_key, leg_payload))
        elif not legs and trader_side != "MAKER" and not maker_list:
            fallback_oid = self.broker._resolve_order_identifier(payload)
            leg_payload = dict(payload)
            if fallback_oid:
                leg_payload["order_id"] = fallback_oid
            leg_key = f"{trade_id or fallback_oid}:trade"
            legs.append((leg_key, leg_payload))
        return legs

    def _handle_trade_user_event(self, payload: dict, event_key: tuple[str, str, str]) -> None:
        legs = self._extract_trade_legs(payload)
        if not legs:
            return
        trade_id = str(
            self.broker._first_present(
                payload,
                "trade_id",
                "tradeId",
                "id",
                "transactionHash",
                "transaction_hash",
            )
            or ""
        ).strip()
        raw_status = str(self.broker._first_present(payload, "status", "state") or "").strip().lower()
        if raw_status in {"failed", "error", "rejected"}:
            staged_error_events: list[tuple[str, dict[str, Any]]] = []
            reconciled_orders: list[
                tuple[str, str, Decimal, Order | None, dict | None, Decimal, bool]
            ] = []
            for leg_key, leg_payload in legs:
                order_id = self.broker._resolve_order_identifier(leg_payload)
                self.broker.logger.warning(
                    f"Polymarket trade settlement failed (trade_id={trade_id or 'unknown'}, "
                    f"order_id={order_id or 'unknown'}, status={raw_status})"
                )
                applied_entry = (
                    self._trade_applied_deltas_by_order.get(order_id, {}).get(leg_key)
                    if order_id
                    else None
                )
                reverted_delta = applied_entry[0] if applied_entry is not None else Decimal("0")
                reverted_price = applied_entry[1] if applied_entry is not None else None
                existing_target = self._lookup_existing_order(order_id) if order_id else None
                prior_matched = self._matched_qty_by_order.get(order_id, Decimal("0")) if order_id else Decimal("0")
                applied_after_revert = max(Decimal("0"), prior_matched - reverted_delta)

                auth_raw = self._fetch_authoritative_order(order_id) if order_id else None
                auth_target: Order | None = existing_target
                next_applied_matched = applied_after_revert
                is_catchup_terminal = False

                if reverted_delta > 0 and existing_target is not None:
                    staged_error_events.append(
                        (
                            self._REVERT_TRADE_FILL_EVENT,
                            {
                                "order": existing_target,
                                "quantity": float(reverted_delta),
                                "price": reverted_price,
                            },
                        )
                    )

                if auth_raw is not None:
                    auth_parsed = self.broker._parse_broker_order(auth_raw, self.broker._strategy_name or "")
                    if order_id:
                        auth_parsed.identifier = order_id
                    auth_target = self._resolve_target_order(auth_parsed, payload=auth_raw, is_trade=False)
                    auth_matched = self.broker._matched_quantity_decimal(auth_raw)
                    if auth_parsed.status in (Order.OrderStatus.ERROR, Order.OrderStatus.REJECTED):
                        staged_error_events.append((self.broker.ERROR_ORDER, {"order": auth_target}))
                    elif auth_parsed.status in (Order.OrderStatus.CANCELED, Order.OrderStatus.EXPIRED):
                        if auth_matched is not None and auth_matched > applied_after_revert:
                            catchup_delta = auth_matched - applied_after_revert
                            order_total = self._known_order_total_decimal(order_id, auth_target, auth_raw)
                            is_catchup_terminal = order_total is not None and auth_matched >= order_total
                            fill_ev = (
                                self.broker.FILLED_ORDER
                                if is_catchup_terminal
                                else self.broker.PARTIALLY_FILLED_ORDER
                            )
                            fill_px = (
                                auth_parsed.avg_fill_price
                                if auth_parsed.avg_fill_price is not None
                                else auth_target.avg_fill_price
                            )
                            staged_error_events.append(
                                (
                                    fill_ev,
                                    {
                                        "order": auth_target,
                                        "price": fill_px,
                                        "quantity": float(catchup_delta),
                                        "filled_quantity": float(catchup_delta),
                                    },
                                )
                            )
                            next_applied_matched = auth_matched
                        staged_error_events.append((self.broker.CANCELED_ORDER, {"order": auth_target}))
                    elif auth_matched is not None and auth_matched > applied_after_revert:
                        catchup_delta = auth_matched - applied_after_revert
                        order_total = self._known_order_total_decimal(order_id, auth_target, auth_raw)
                        is_catchup_terminal = order_total is not None and auth_matched >= order_total
                        fill_ev = (
                            self.broker.FILLED_ORDER
                            if is_catchup_terminal
                            else self.broker.PARTIALLY_FILLED_ORDER
                        )
                        fill_px = (
                            auth_parsed.avg_fill_price
                            if auth_parsed.avg_fill_price is not None
                            else auth_target.avg_fill_price
                        )
                        staged_error_events.append(
                            (
                                fill_ev,
                                {
                                    "order": auth_target,
                                    "price": fill_px,
                                    "quantity": float(catchup_delta),
                                    "filled_quantity": float(catchup_delta),
                                },
                            )
                        )
                        next_applied_matched = auth_matched

                reconciled_orders.append(
                    (
                        order_id,
                        leg_key,
                        next_applied_matched,
                        auth_target,
                        auth_raw,
                        next_applied_matched - applied_after_revert,
                        is_catchup_terminal,
                    )
                )

            if not self._enqueue_user_events_atomic(staged_error_events):
                return
            for (
                order_id,
                leg_key,
                next_applied_matched,
                auth_target,
                auth_raw,
                catchup_committed,
                is_catchup_terminal,
            ) in reconciled_orders:
                if not order_id:
                    continue
                if order_id in self._trade_fills_by_order:
                    self._trade_fills_by_order[order_id].pop(leg_key, None)
                if order_id in self._trade_applied_deltas_by_order:
                    self._trade_applied_deltas_by_order[order_id].pop(leg_key, None)
                if trade_id:
                    self._order_associated_trades.get(order_id, set()).discard(trade_id)
                    self._seen_trade_ids_by_order.get(order_id, set()).discard(trade_id)
                self._matched_qty_by_order[order_id] = next_applied_matched
                if auth_raw is not None:
                    self.broker._recent_order_cache[order_id] = auth_raw
                    if catchup_committed > 0:
                        self._record_order_delta_attribution(order_id, auth_raw, catchup_committed)
                if is_catchup_terminal:
                    self._terminal_filled_orders.add(order_id)
                if auth_target is not None:
                    self._orders_by_id[order_id] = auth_target
            self._seen_user_event_keys.add(event_key)
            return
        if raw_status not in {
            "matched",
            "mined",
            "confirmed",
            "retrying",
            "filled",
            "fill",
            "partially_filled",
            "partial_fill",
            "partially matched",
            "partial",
        }:
            return

        staged_events: list[tuple[str, dict[str, Any]]] = []
        staged_commits: list[
            tuple[
                str,
                str,
                Decimal,
                Decimal,
                float | None,
                Decimal | None,
                Order,
                bool,
                Decimal,
                set[str],
                bool,
            ]
        ] = []
        working_matched = dict(self._matched_qty_by_order)
        working_trades = {oid: dict(entries) for oid, entries in self._trade_fills_by_order.items()}
        working_unattributed = dict(self._unattributed_order_qty)

        for leg_key, leg_payload in legs:
            order_id = self.broker._resolve_order_identifier(leg_payload)
            existing_order = self._lookup_existing_order(order_id)
            has_tracked_total = (
                existing_order is not None
                and order_id not in self._trade_stub_orders
                and bool(existing_order.quantity and self.broker._decimal(existing_order.quantity) > 0)
            )
            has_payload_orig = self._positive_original_size_decimal(leg_payload) is not None
            parsed = self.broker._parse_broker_order(leg_payload, self.broker._strategy_name or "")
            if order_id:
                parsed.identifier = order_id
            target_order = self._resolve_target_order(parsed, payload=leg_payload, is_trade=True)
            mark_stub = bool(order_id and not has_tracked_total and not has_payload_orig)

            leg_qty = self.broker._matched_quantity_decimal(leg_payload)
            if leg_qty is None and parsed.quantity is not None:
                leg_qty = self.broker._decimal(parsed.quantity)
            if leg_qty is None or leg_qty <= 0:
                continue

            order_total = self._known_order_total_decimal(
                order_id,
                target_order,
                leg_payload,
                is_trade=True,
                force_stub=mark_stub,
            )
            fill_price = parsed.avg_fill_price if parsed.avg_fill_price is not None else target_order.avg_fill_price
            consumed_unattributed = Decimal("0")
            learned_assoc: set[str] = set()
            if order_id:
                order_trades = working_trades.setdefault(order_id, {})
                prior = working_matched.get(order_id, Decimal("0"))
                pending_unattrib = working_unattributed.get(order_id, Decimal("0"))
                if leg_key in order_trades:
                    delta = leg_qty - order_trades[leg_key]
                    new_matched = prior + delta if delta > 0 else prior
                elif trade_id and trade_id in self._order_associated_trades.get(order_id, set()):
                    delta = Decimal("0")
                    new_matched = prior
                else:
                    already_counted = False
                    auth_matched: Decimal | None = None
                    if pending_unattrib > 0:
                        already_counted, auth_matched, learned_assoc = self._authoritative_trade_already_counted(
                            order_id,
                            trade_id,
                            leg_qty,
                            prior,
                        )
                    if already_counted:
                        consumed_unattributed = min(pending_unattrib, leg_qty)
                        working_unattributed[order_id] = max(
                            Decimal("0"),
                            pending_unattrib - consumed_unattributed,
                        )
                        delta = Decimal("0")
                        new_matched = prior
                    else:
                        raw_new_matched = prior + leg_qty
                        if auth_matched is not None and auth_matched > prior:
                            raw_new_matched = min(raw_new_matched, auth_matched)
                        new_matched = (
                            min(raw_new_matched, order_total)
                            if order_total is not None
                            else raw_new_matched
                        )
                        delta = max(Decimal("0"), new_matched - prior)
                        if delta < leg_qty and pending_unattrib > 0:
                            consumed_unattributed = min(pending_unattrib, leg_qty - delta)
                            working_unattributed[order_id] = max(
                                Decimal("0"),
                                pending_unattrib - consumed_unattributed,
                            )
                order_trades[leg_key] = leg_qty
                if delta > 0:
                    working_matched[order_id] = new_matched
            else:
                delta = leg_qty
                new_matched = leg_qty

            if delta <= 0:
                if order_id:
                    staged_commits.append(
                        (
                            order_id,
                            leg_key,
                            leg_qty,
                            Decimal("0"),
                            fill_price,
                            None,
                            target_order,
                            False,
                            consumed_unattributed,
                            learned_assoc,
                            mark_stub,
                        )
                    )
                continue

            is_terminal_fill = order_total is not None and new_matched >= order_total
            fill_event = self.broker.FILLED_ORDER if is_terminal_fill else self.broker.PARTIALLY_FILLED_ORDER
            fill_qty = float(delta)
            staged_events.append(
                (
                    fill_event,
                    {
                        "order": target_order,
                        "price": fill_price,
                        "quantity": fill_qty,
                        "filled_quantity": fill_qty,
                    },
                )
            )
            if order_id:
                staged_commits.append(
                    (
                        order_id,
                        leg_key,
                        leg_qty,
                        delta,
                        fill_price,
                        new_matched,
                        target_order,
                        is_terminal_fill,
                        consumed_unattributed,
                        learned_assoc,
                        mark_stub,
                    )
                )

        if not self._enqueue_user_events_atomic(staged_events):
            return
        for (
            order_id,
            leg_key,
            leg_qty,
            applied_delta,
            fill_price,
            committed_matched,
            target_order,
            is_terminal_fill,
            consumed_unattributed,
            learned_assoc,
            mark_stub,
        ) in staged_commits:
            if mark_stub:
                self._trade_stub_orders.add(order_id)
            self._trade_fills_by_order.setdefault(order_id, {})[leg_key] = leg_qty
            if applied_delta > 0:
                prev_applied = self._trade_applied_deltas_by_order.setdefault(order_id, {}).get(leg_key)
                total_leg_applied = (prev_applied[0] if prev_applied else Decimal("0")) + applied_delta
                self._trade_applied_deltas_by_order[order_id][leg_key] = (total_leg_applied, fill_price)
            if trade_id:
                self._seen_trade_ids_by_order.setdefault(order_id, set()).add(trade_id)
            if learned_assoc:
                self._order_associated_trades.setdefault(order_id, set()).update(learned_assoc)
            if consumed_unattributed > 0:
                self._unattributed_order_qty[order_id] = max(
                    Decimal("0"),
                    self._unattributed_order_qty.get(order_id, Decimal("0")) - consumed_unattributed,
                )
            if committed_matched is not None:
                self._matched_qty_by_order[order_id] = committed_matched
            if is_terminal_fill:
                self._terminal_filled_orders.add(order_id)
            self._orders_by_id[order_id] = target_order

        self._seen_user_event_keys.add(event_key)

    def handle_user_event(self, event: Any) -> None:
        payload = PolymarketData._model_to_dict(event) or {}
        event_key = self._user_event_key(payload)
        if event_key in self._seen_user_event_keys:
            return
        if self.broker._is_trade_payload(payload):
            self._handle_trade_user_event(payload, event_key)
            return
        parsed = self.broker._parse_broker_order(payload, self.broker._strategy_name or "")
        status = parsed.status
        matched_decimal = self.broker._matched_quantity_decimal(payload)
        order_id = self.broker._resolve_order_identifier(payload)
        if order_id:
            parsed.identifier = order_id
        target_order = self._resolve_target_order(parsed, payload=payload)
        fill_price = parsed.avg_fill_price if parsed.avg_fill_price is not None else target_order.avg_fill_price

        if status == Order.OrderStatus.FILLED:
            total_filled = matched_decimal
            if total_filled is None and parsed.quantity is not None:
                total_filled = self.broker._decimal(parsed.quantity)
            fill_qty = parsed.quantity
            next_matched = None
            committed_delta = Decimal("0")
            if order_id and total_filled is not None:
                prior = self._matched_qty_by_order.get(order_id, Decimal("0"))
                delta = total_filled - prior
                if delta <= 0 and prior > 0:
                    if target_order.is_filled() or order_id in self._terminal_filled_orders:
                        self._record_order_delta_attribution(order_id, payload, Decimal("0"))
                        self._seen_user_event_keys.add(event_key)
                        self._orders_by_id[order_id] = target_order
                        return
                    fill_qty = 0.0
                elif delta > 0:
                    fill_qty = float(delta)
                    committed_delta = delta
                next_matched = max(prior, total_filled)
            if not self._enqueue_user_event(
                self.broker.FILLED_ORDER,
                order=target_order,
                price=fill_price,
                quantity=fill_qty,
                filled_quantity=fill_qty,
            ):
                return
            self._seen_user_event_keys.add(event_key)
            if order_id:
                self._record_order_delta_attribution(order_id, payload, committed_delta)
                self._terminal_filled_orders.add(order_id)
                self._orders_by_id[order_id] = target_order
                if next_matched is not None:
                    self._matched_qty_by_order[order_id] = next_matched
        elif status == Order.OrderStatus.PARTIALLY_FILLED:
            fill_qty = float(matched_decimal) if matched_decimal is not None else parsed.quantity
            next_matched = None
            committed_delta = Decimal("0")
            if order_id and matched_decimal is not None:
                prior = self._matched_qty_by_order.get(order_id, Decimal("0"))
                delta = matched_decimal - prior
                if delta <= 0:
                    self._record_order_delta_attribution(order_id, payload, Decimal("0"))
                    self._seen_user_event_keys.add(event_key)
                    self._orders_by_id[order_id] = target_order
                    return
                fill_qty = float(delta)
                committed_delta = delta
                next_matched = matched_decimal
            if not self._enqueue_user_event(
                self.broker.PARTIALLY_FILLED_ORDER,
                order=target_order,
                price=fill_price,
                quantity=fill_qty,
                filled_quantity=fill_qty,
            ):
                return
            self._seen_user_event_keys.add(event_key)
            if order_id:
                self._record_order_delta_attribution(order_id, payload, committed_delta)
                self._orders_by_id[order_id] = target_order
                if next_matched is not None:
                    self._matched_qty_by_order[order_id] = next_matched
        elif status == Order.OrderStatus.CANCELED:
            items: list[tuple[str, dict[str, Any]]] = []
            committed_delta = Decimal("0")
            is_terminal_fill = False
            if order_id and matched_decimal is not None and matched_decimal > 0:
                prior = self._matched_qty_by_order.get(order_id, Decimal("0"))
                delta = matched_decimal - prior
                if delta > 0:
                    order_total = self._known_order_total_decimal(order_id, target_order, payload)
                    is_terminal_fill = order_total is not None and matched_decimal >= order_total
                    fill_event = self.broker.FILLED_ORDER if is_terminal_fill else self.broker.PARTIALLY_FILLED_ORDER
                    fill_qty = float(delta)
                    committed_delta = delta
                    items.append(
                        (
                            fill_event,
                            {
                                "order": target_order,
                                "price": fill_price,
                                "quantity": fill_qty,
                                "filled_quantity": fill_qty,
                            },
                        )
                    )
            items.append((self.broker.CANCELED_ORDER, {"order": target_order}))
            if not self._enqueue_user_events_atomic(items):
                return
            self._seen_user_event_keys.add(event_key)
            if order_id:
                self._record_order_delta_attribution(order_id, payload, committed_delta)
                if committed_delta > 0 and matched_decimal is not None:
                    self._matched_qty_by_order[order_id] = matched_decimal
                if is_terminal_fill:
                    self._terminal_filled_orders.add(order_id)
                self._orders_by_id[order_id] = target_order
        elif status in (Order.OrderStatus.ERROR, Order.OrderStatus.REJECTED):
            if not self._enqueue_user_event(self.broker.ERROR_ORDER, order=target_order):
                return
            self._seen_user_event_keys.add(event_key)
            if order_id:
                self._orders_by_id[order_id] = target_order
        else:
            if not self._enqueue_user_event(self.broker.NEW_ORDER, order=target_order):
                return
            self._seen_user_event_keys.add(event_key)
            if order_id:
                self._orders_by_id[order_id] = target_order

    def _run(self):
        if self.use_websocket:
            self._start_websocket_threads()
        self.broker._stream_established()
        last_poll = 0.0
        try:
            while not self._stop_event.is_set():
                timeout = min(max(self.polling_interval, 0.1), 0.5)
                try:
                    event, payload = self._queue.get(timeout=timeout)
                    self._process_queue_event(event, payload)
                    self._queue.task_done()
                    continue
                except queue.Empty:
                    pass
                except Exception:
                    self.broker.logger.exception("Polymarket stream event processing failed")

                if time.monotonic() - last_poll < self.polling_interval:
                    continue
                try:
                    self.broker.do_polling()
                    last_poll = time.monotonic()
                    self._refresh_market_subscriptions_from_broker_state()
                except Exception:
                    self.broker.logger.exception("Polymarket stream reconciliation failed")
        finally:
            for thread in self._websocket_threads:
                thread.join(timeout=1.0)

    def _start_websocket_threads(self) -> None:
        if self._websocket_threads:
            return
        workers = [("market", self._run_market_websocket), ("user", self._run_user_websocket)]
        for label, target in workers:
            thread = threading.Thread(target=target, name=f"PolymarketCLOBStream-{label}", daemon=True)
            self._websocket_threads.append(thread)
            thread.start()

    def _run_market_websocket(self) -> None:
        try:
            asyncio.run(self._market_websocket_loop())
        except Exception:
            if not self._stop_event.is_set():
                self.broker.logger.exception("Polymarket market WebSocket stopped unexpectedly")

    def _run_user_websocket(self) -> None:
        try:
            asyncio.run(self._user_websocket_loop())
        except Exception:
            if not self._stop_event.is_set():
                self.broker.logger.exception("Polymarket user WebSocket stopped unexpectedly")

    async def _market_websocket_loop(self) -> None:
        factory = await self._websocket_connect_factory()
        while not self._stop_event.is_set():
            token_ids = sorted(self.market_token_ids)
            if not token_ids:
                await asyncio.sleep(min(max(self.polling_interval, 0.25), 1.0))
                continue
            try:
                async with factory(PolymarketData.MARKET_WS_URL, ping_interval=20, close_timeout=5) as websocket:
                    await websocket.send(json.dumps(self._market_subscription_payload(token_ids)))
                    while not self._stop_event.is_set():
                        message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                        self.handle_market_event(json.loads(message))
            except asyncio.TimeoutError:
                continue
            except Exception:
                if not self._stop_event.is_set():
                    self.broker.logger.debug("Polymarket market WebSocket reconnecting", exc_info=True)
                    await asyncio.sleep(min(max(self.polling_interval, 0.5), 5.0))

    async def _user_websocket_loop(self) -> None:
        while not self._stop_event.is_set() and not self._can_route_user_events():
            await asyncio.sleep(0.1)
        auth = self.broker._websocket_auth_payload()
        if not auth:
            return
        factory = await self._websocket_connect_factory()
        while not self._stop_event.is_set():
            try:
                async with factory(PolymarketData.USER_WS_URL, ping_interval=20, close_timeout=5) as websocket:
                    await websocket.send(json.dumps(self._user_subscription_payload(auth)))
                    while not self._stop_event.is_set():
                        message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                        payload = json.loads(message)
                        for event in payload if isinstance(payload, list) else [payload]:
                            self.handle_user_event(event)
            except asyncio.TimeoutError:
                continue
            except Exception:
                if not self._stop_event.is_set():
                    self.broker.logger.debug("Polymarket user WebSocket reconnecting", exc_info=True)
                    await asyncio.sleep(min(max(self.polling_interval, 0.5), 5.0))

    async def _websocket_connect_factory(self):
        if self.websocket_factory is not None:
            return self.websocket_factory
        try:
            import websockets
        except Exception as exc:
            raise LumibotBrokerAPIError("websockets is required for Polymarket CLOB streaming") from exc
        return websockets.connect

    def _refresh_market_subscriptions_from_broker_state(self) -> None:
        token_ids = set()
        for raw in self.broker._recent_order_cache.values():
            token_id = self.broker._first_present(raw, "asset_id", "assetId", "token_id", "tokenId", "asset")
            if token_id:
                token_ids.add(str(token_id))
        try:
            for position in self.broker._pull_positions(self.broker._strategy_name or self.broker.name):
                token_ids.add(str(position.asset.symbol))
        except Exception:
            return
        self.subscribe_market_assets(token_ids)

    @staticmethod
    def _market_subscription_payload(token_ids: list[str]) -> dict:
        return {"assets_ids": token_ids, "type": "market", "custom_feature_enabled": True}

    @staticmethod
    def _user_subscription_payload(auth: dict) -> dict:
        return {"auth": auth, "type": "user"}

    def _can_route_user_events(self) -> bool:
        if self.broker._strategy_name:
            return True
        try:
            return len(self.broker._subscribers) == 1
        except Exception:
            return False

    @staticmethod
    def _user_event_key(payload: dict) -> tuple[str, str, str]:
        payload = PolymarketData._model_to_dict(payload) or {}
        is_trade = Polymarket._is_trade_payload(payload)
        order_id = Polymarket._resolve_order_identifier(payload)
        trade_id = Polymarket._first_present(
            payload,
            "trade_id",
            "tradeId",
            "id",
            "transactionHash",
            "transaction_hash",
        )
        if is_trade:
            identifier = f"trade:{order_id}:{trade_id or ''}" if (order_id or trade_id) else None
        else:
            identifier = order_id or trade_id
        side = Polymarket._map_side(Polymarket._first_present(payload, "side", "direction"))
        raw_quantity = Polymarket._order_quantity(payload, side)
        matched_decimal = Polymarket._matched_quantity_decimal(payload)
        resolved_status = Polymarket._resolve_order_status(
            payload,
            quantity=raw_quantity,
            matched_decimal=matched_decimal,
        )
        raw_status = Polymarket._first_present(payload, "status", "state", "type", "event_type", "eventType")
        if is_trade and str(raw_status or "").strip().lower() == "retrying":
            status_key = str(Order.OrderStatus.FILLED)
        else:
            status_key = (
                str(resolved_status)
                if resolved_status != Order.OrderStatus.UNKNOWN
                else str(raw_status or "")
            )
        progress = ""
        if matched_decimal is not None:
            progress = format(matched_decimal.normalize(), "f")
        elif (
            resolved_status == Order.OrderStatus.FILLED
            or (is_trade and status_key == str(Order.OrderStatus.FILLED))
        ) and raw_quantity is not None:
            progress = format(Polymarket._decimal(raw_quantity).normalize(), "f")
        if identifier is not None:
            return str(identifier), status_key, progress
        updated = Polymarket._first_present(payload, "updated_at", "updatedAt", "timestamp", "created_at", "createdAt")
        return "", status_key, str(updated or progress)


class Polymarket(Broker):
    NAME = "Polymarket"

    ORDER_SUPPORT = {
        "market": ORDER_NATIVE,
        "limit": ORDER_NATIVE,
        "stop": (
            ORDER_UNSUPPORTED,
            "Stop orders are not supported by Polymarket. Use a market or limit order instead.",
        ),
        "stop_limit": (
            ORDER_UNSUPPORTED,
            "Stop-limit orders are not supported by Polymarket. Use a market or limit order instead.",
        ),
        "trailing_stop": (
            ORDER_UNSUPPORTED,
            "Trailing stop orders are not supported by Polymarket. Use a market or limit order instead.",
        ),
        "bracket": (
            ORDER_UNSUPPORTED,
            "Bracket orders are not supported by Polymarket. Submit separate market or limit orders instead.",
        ),
        "oto": (
            ORDER_UNSUPPORTED,
            "OTO orders are not supported by Polymarket. Submit separate market or limit orders instead.",
        ),
        "oco": (
            ORDER_UNSUPPORTED,
            "OCO orders are not supported by Polymarket. Submit separate market or limit orders instead.",
        ),
        "trailing_leg": ORDER_UNSUPPORTED,
        "stop_limit_leg": ORDER_UNSUPPORTED,
    }

    def __init__(
        self,
        config: dict | None = None,
        data_source: PolymarketData | None = None,
        *,
        polling_interval: float = 1.0,
        use_websocket: bool = True,
        connect_stream: bool = True,
        max_workers: int = 20,
        secure_client: Any | None = None,
        data_api_client: Any | None = None,
    ):
        self.config = config or {}
        self.credential_store = PolymarketCredentialStore(self.config)
        self.credentials = self.credential_store.load()
        self.polling_interval = polling_interval
        self.use_websocket = use_websocket
        self._secure_client = secure_client or self.config.get("secure_client")
        self._data_api_client = data_api_client or httpx.Client(timeout=float(self.config.get("TIMEOUT", 10.0)))
        self._owns_data_api_client = data_api_client is None
        self._clients_initialized = secure_client is not None
        self._trading_ready = False
        self._derived_api_creds = None
        self._recent_order_cache: dict[str, Any] = {}
        self._recent_trade_cache: dict[str, Any] = {}
        self._unconfirmed_batch_orders: list[dict[str, Any]] = []

        if data_source is None:
            data_source = PolymarketData(config=self.config)

        broker_config = dict(self.config)
        broker_config.setdefault("MARKET", "24/7")
        super().__init__(
            name=self.NAME,
            data_source=data_source,
            config=broker_config,
            connect_stream=connect_stream,
            max_workers=max_workers,
        )

    def cleanup_streams(self):
        try:
            if self._owns_data_api_client and hasattr(self._data_api_client, "close"):
                self._data_api_client.close()
        finally:
            super().cleanup_streams()

    def _initialize_clients(self) -> Any:
        if self._clients_initialized and self._secure_client is not None:
            return self._secure_client

        if not self.credentials.private_key:
            raise LumibotBrokerAPIError(
                "Missing POLYMARKET_PRIVATE_KEY. Authenticated Polymarket CLOB reads/trading require a local wallet "
                "private key or session signer."
            )

        try:
            from py_clob_client_v2.client import ClobClient
            from py_clob_client_v2.clob_types import ApiCreds, BuilderConfig
            from py_clob_client_v2.constants import POLYGON
            from py_clob_client_v2.order_utils.model.signature_type_v2 import SignatureTypeV2
        except Exception as exc:
            raise LumibotBrokerAPIError(
                "The Polymarket CLOB SDK is required for authenticated operations. Install `py-clob-client-v2` and "
                "provide POLYMARKET_PRIVATE_KEY plus wallet/CLOB credentials."
            ) from exc

        creds = self._build_api_creds(ApiCreds)
        builder_config = None
        if self.credentials.builder_code:
            builder_config = BuilderConfig(builder_code=self.credentials.builder_code)

        signature_type = self._configured_signature_type(SignatureTypeV2)
        self._secure_client = ClobClient(
            self.config.get("CLOB_URL", PolymarketData.CLOB_URL),
            chain_id=int(self.config.get("CHAIN_ID", POLYGON)),
            key=self.credentials.private_key,
            creds=creds,
            signature_type=signature_type,
            funder=self.credentials.wallet_address,
            builder_config=builder_config,
            retry_on_error=True,
        )
        if creds is None:
            derived = self._secure_client.create_or_derive_api_key()
            self._secure_client.set_api_creds(derived)
            self._derived_api_creds = derived
        self._clients_initialized = True
        return self._secure_client

    def _build_api_creds(self, api_creds_cls):
        if self.credentials.api_credentials_json:
            try:
                raw = json.loads(self.credentials.api_credentials_json)
            except json.JSONDecodeError as exc:
                raise LumibotBrokerAPIError("POLYMARKET_API_CREDENTIALS_JSON is not valid JSON") from exc
            return api_creds_cls(
                api_key=raw.get("api_key") or raw.get("key"),
                api_secret=raw.get("api_secret") or raw.get("secret"),
                api_passphrase=raw.get("api_passphrase") or raw.get("passphrase"),
            )
        if (
            self.credentials.clob_api_key
            and self.credentials.clob_api_secret
            and self.credentials.clob_api_passphrase
        ):
            return api_creds_cls(
                api_key=self.credentials.clob_api_key,
                api_secret=self.credentials.clob_api_secret,
                api_passphrase=self.credentials.clob_api_passphrase,
            )
        return None

    def _default_signature_type(self, signature_type_cls) -> int:
        if self.credentials.owner_address and self.credentials.wallet_address:
            if self.credentials.owner_address.lower() != self.credentials.wallet_address.lower():
                return int(signature_type_cls.POLY_PROXY)
        return int(signature_type_cls.POLY_1271)

    def _configured_signature_type(self, signature_type_cls) -> int:
        value = self.config.get("SIGNATURE_TYPE") or self.config.get("POLYMARKET_SIGNATURE_TYPE")
        value = value or self.credentials.signature_type
        if value is None:
            return self._default_signature_type(signature_type_cls)
        return int(value)

    def _ensure_trading_ready(self) -> None:
        if self._trading_ready:
            return
        secure_client = self._initialize_clients()
        if self._truthy(self.config.get("AUTO_APPROVE") or os.environ.get("POLYMARKET_AUTO_APPROVE")):
            try:
                from py_clob_client_v2.clob_types import AssetType, BalanceAllowanceParams

                secure_client.update_balance_allowance(BalanceAllowanceParams(asset_type=AssetType.COLLATERAL))
            except Exception as exc:
                raise LumibotBrokerAPIError(f"Polymarket trading approval setup failed: {exc}") from exc
        self._trading_ready = True

    def _ensure_sell_token_allowance(self, token_id: str) -> None:
        """Sync conditional-token allowance before SELL orders."""
        secure_client = self._initialize_clients()
        try:
            from py_clob_client_v2.clob_types import AssetType, BalanceAllowanceParams
        except Exception as exc:
            raise LumibotBrokerAPIError("py-clob-client-v2 is required to approve Polymarket sell tokens") from exc
        try:
            secure_client.update_balance_allowance(
                BalanceAllowanceParams(asset_type=AssetType.CONDITIONAL, token_id=str(token_id))
            )
        except Exception as exc:
            raise LumibotBrokerAPIError(f"Polymarket conditional-token sell approval failed: {exc}") from exc

    def _get_balances_at_broker(self, quote_asset: Asset, strategy):
        positions_value = self._get_positions_value()
        cash = self._get_collateral_cash()
        portfolio_value = cash + positions_value

        secure_client = self._maybe_secure_client()
        if secure_client is not None:
            portfolio_values = self._call_if_exists(secure_client, "get_portfolio_values")
            total = self._first_present(portfolio_values, "total", "portfolio_value", "portfolioValue", "value")
            if total is not None:
                portfolio_value = self._to_float(total)
        return cash, positions_value, portfolio_value

    def get_historical_account_value(self) -> dict:
        secure_client = self._maybe_secure_client()
        if secure_client is None:
            return {}
        values = self._call_if_exists(secure_client, "get_portfolio_values")
        return PolymarketData._model_to_dict(values) if values is not None else {}

    def _get_stream_object(self):
        if self.use_websocket:
            token_ids = self._configured_stream_token_ids()
            return PolymarketCLOBStream(
                self,
                polling_interval=self.polling_interval,
                use_websocket=True,
                market_token_ids=token_ids,
            )
        return PollingStream(self.polling_interval)

    def _register_stream_events(self):
        broker = self
        stream = self.stream

        if isinstance(stream, PollingStream):
            @stream.add_action(stream.POLL_EVENT)
            def _poll_action():
                self.do_polling()

        @stream.add_action(broker.NEW_ORDER)
        def _new_order_action(order):
            try:
                broker._process_trade_event(order, broker.NEW_ORDER)
            except Exception:
                broker.logger.exception("Polymarket NEW order stream event processing failed")

        @stream.add_action(broker.FILLED_ORDER)
        def _filled_order_action(order, price=None, quantity=None, filled_quantity=None):
            try:
                filled_quantity = filled_quantity if filled_quantity is not None else quantity
                prior_tx_count = len(getattr(order, "transactions", ()) or ())
                broker._process_trade_event(
                    order,
                    broker.FILLED_ORDER,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier if order.asset else 1,
                )
                if (
                    filled_quantity is not None
                    and float(filled_quantity) == 0.0
                    and prior_tx_count > 0
                    and len(getattr(order, "transactions", ()) or ()) > prior_tx_count
                    and float(order.transactions[-1].quantity) == 0.0
                ):
                    order.transactions.pop()
            except Exception:
                broker.logger.exception("Polymarket FILLED order stream event processing failed")

        @stream.add_action(broker.PARTIALLY_FILLED_ORDER)
        def _partial_fill_action(order, price=None, quantity=None, filled_quantity=None):
            try:
                filled_quantity = filled_quantity if filled_quantity is not None else quantity
                broker._process_trade_event(
                    order,
                    broker.PARTIALLY_FILLED_ORDER,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier if order.asset else 1,
                )
            except Exception:
                broker.logger.exception("Polymarket PARTIAL order stream event processing failed")

        @stream.add_action(broker.CANCELED_ORDER)
        def _canceled_order_action(order):
            try:
                broker._process_trade_event(order, broker.CANCELED_ORDER)
            except Exception:
                broker.logger.exception("Polymarket CANCELED order stream event processing failed")

        @stream.add_action(broker.ERROR_ORDER)
        def _error_order_action(order, error=None):
            try:
                broker._process_trade_event(order, broker.ERROR_ORDER, error=error)
            except Exception:
                broker.logger.exception("Polymarket ERROR order stream event processing failed")

    def _run_stream(self):
        self.stream.run(self.name)

    def _pull_positions(self, strategy):
        rows = self._get_positions_payload()
        positions = []
        for row in rows:
            token_id = self._first_present(row, "asset", "token_id", "tokenId", "asset_id", "assetId")
            if not token_id:
                continue
            asset = Asset(str(token_id), asset_type=Asset.AssetType.PREDICTION_CONTRACT, precision="0.000001")
            quantity = self._to_float(self._first_present(row, "size", "quantity", "shares") or 0.0)
            avg_price = self._optional_float(self._first_present(row, "avgPrice", "avg_price", "averagePrice"))
            position = Position(strategy, asset, quantity, avg_fill_price=avg_price)
            position.current_price = self._optional_float(self._first_present(row, "curPrice", "currentPrice", "price"))
            position.market_value = self._optional_float(
                self._first_present(row, "currentValue", "marketValue", "value")
            )
            position.pnl = self._optional_float(self._first_present(row, "cashPnl", "pnl"))
            position.pnl_percent = self._optional_float(self._first_present(row, "percentPnl", "pnlPercent"))
            position.outcome = self._first_present(row, "outcome")
            position.condition_id = self._first_present(row, "conditionId", "condition_id")
            position.slug = self._first_present(row, "slug", "marketSlug")
            position._raw = row
            positions.append(position)
        return positions

    def _pull_position(self, strategy, asset):
        token_id = asset.symbol if isinstance(asset, Asset) else str(asset)
        for position in self._pull_positions(strategy):
            if str(position.asset.symbol) == str(token_id):
                return position
        return None

    def _pull_broker_all_orders(self):
        secure_client = self._initialize_clients()
        orders = self._call_if_exists(secure_client, "get_open_orders")
        return self._listify(orders)

    def _pull_broker_order(self, identifier):
        secure_client = self._initialize_clients()
        order = self._call_if_exists(secure_client, "get_order", identifier)
        if order is None:
            return self._recent_order_cache.get(str(identifier)) or self._recent_trade_cache.get(str(identifier))
        return order

    def _parse_broker_order(self, response: dict, strategy_name: str, strategy_object=None):
        payload = PolymarketData._model_to_dict(response) or {}
        token_id = self._first_present(payload, "asset_id", "assetId", "token_id", "tokenId", "asset", "market")
        asset = Asset(str(token_id or "UNKNOWN"), asset_type=Asset.AssetType.PREDICTION_CONTRACT, precision="0.000001")
        side = self._map_side(self._first_present(payload, "side", "direction"))
        price = self._optional_float(self._first_present(payload, "price", "limitPrice", "average_price", "avgPrice"))
        avg_fill_price = self._average_fill_price(payload, side=side, fallback=price)
        raw_quantity = self._order_quantity(payload, side)
        matched_decimal = self._matched_quantity_decimal(payload)
        quantity = raw_quantity
        if quantity is None:
            quantity = float(matched_decimal) if matched_decimal is not None else 0.0

        order_type = self._map_order_type(self._first_present(payload, "order_type", "orderType", "type"))
        status = self._resolve_order_status(payload, quantity=raw_quantity, matched_decimal=matched_decimal)
        order = Order(
            strategy_name,
            asset=asset,
            quantity=quantity,
            side=side,
            limit_price=price if order_type == Order.OrderType.LIMIT else None,
            order_type=order_type,
            identifier=self._resolve_order_identifier(payload),
            status=status,
            avg_fill_price=avg_fill_price,
            time_in_force=str(self._first_present(payload, "time_in_force", "timeInForce", "tif") or "gtc").lower(),
        )
        order._raw = payload
        order.broker_create_date = self._first_present(payload, "created_at", "createdAt", "created")
        order.broker_update_date = self._first_present(payload, "updated_at", "updatedAt", "updated")
        return order

    def _submit_order(self, order):
        self._validate_order(order)
        if order.order_type == Order.OrderType.MARKET:
            return self._submit_market_order(order)
        if order.order_type == Order.OrderType.LIMIT:
            return self._submit_limit_order(order)
        raise ValueError(f"Unsupported Polymarket order type: {order.order_type}")

    def _submit_market_order(self, order):
        self._ensure_trading_ready()
        token_id = self._token_id(order.asset)
        side = str(order.side).upper()
        params = order.custom_params or {}
        explicit_tif = params.get("order_type") or params.get("time_in_force")
        order_tif = str(order.time_in_force or "").upper()
        tif = str(explicit_tif or (order_tif if order_tif in {"FAK", "FOK"} else "FAK")).upper()
        if tif not in {"FAK", "FOK"}:
            raise ValueError("Polymarket market orders require FAK or FOK time-in-force")

        kwargs = {"token_id": token_id, "side": side, "order_type": tif}
        if side == "BUY":
            amount = params.get("amount")
            if amount is None:
                raise ValueError('Polymarket BUY market orders require custom_params["amount"] in dollars')
            self._validate_notional_cap(amount)
            kwargs["amount"] = str(amount)
            max_spend = params.get("max_spend")
            if max_spend is not None:
                kwargs["max_spend"] = str(max_spend)
            max_price = params.get("max_price") or params.get("price")
            if max_price is not None:
                kwargs["price"] = str(max_price)
        else:
            shares = params.get("shares") or order.quantity
            if shares is None:
                raise ValueError("Polymarket SELL market orders require shares or order.quantity")
            self._ensure_sell_token_allowance(token_id)
            kwargs["shares"] = str(shares)
            min_price = params.get("min_price") or params.get("price")
            if min_price is not None:
                kwargs["price"] = str(min_price)

        response = self._create_and_post_market_order(**kwargs)
        return self._order_from_submit_response(response, order)

    def _submit_limit_order(self, order):
        self._ensure_trading_ready()
        token_id = self._token_id(order.asset)
        if order.limit_price is None:
            raise ValueError("Polymarket limit orders require limit_price")
        self._validate_tick_size(token_id, order.limit_price)
        params = order.custom_params or {}
        time_in_force = str(order.time_in_force or params.get("time_in_force") or "GTC").upper()
        if time_in_force == "DAY":
            time_in_force = "GTC"
        if time_in_force not in {"GTC", "GTD"}:
            raise ValueError("Polymarket limit orders support GTC or GTD")
        expiration = self._resolve_gtd_expiration(order, params, time_in_force)
        post_only = self._truthy(params.get("post_only"))
        if post_only and time_in_force not in {"GTC", "GTD"}:
            raise ValueError("Polymarket post-only orders only support GTC or GTD")
        if str(order.side).upper() == "SELL":
            self._ensure_sell_token_allowance(token_id)
        response = self._create_and_post_limit_order(
            token_id=token_id,
            side=str(order.side).upper(),
            price=str(order.limit_price),
            size=str(order.quantity),
            time_in_force=time_in_force,
            expiration=expiration,
            post_only=post_only,
        )
        return self._order_from_submit_response(response, order)

    def cancel_order(self, order):
        identifier = getattr(order, "identifier", order)
        if not identifier:
            raise ValueError("Cannot cancel Polymarket order without an identifier")
        secure_client = self._initialize_clients()
        try:
            from py_clob_client_v2.clob_types import OrderPayload
        except Exception as exc:
            if hasattr(secure_client, "cancel_order"):
                response = secure_client.cancel_order(str(identifier))
                order.status = Order.OrderStatus.CANCELED
                return response
            raise LumibotBrokerAPIError("py-clob-client-v2 is required to cancel Polymarket orders") from exc
        response = secure_client.cancel_order(OrderPayload(orderID=str(identifier)))
        order.status = Order.OrderStatus.CANCELED
        return response

    def cancel_orders(self, orders):
        orders = orders or []
        if len(orders) == 0:
            return {"canceled": [], "not_canceled": {}}
        secure_client = self._initialize_clients()
        identifiers = [str(getattr(order, "identifier", order)) for order in orders if getattr(order, "identifier", order)]
        if not identifiers:
            raise ValueError("Cannot cancel Polymarket orders without identifiers")
        cancel_orders = getattr(secure_client, "cancel_orders", None)
        if cancel_orders is not None:
            response = cancel_orders(identifiers)
            for order in orders:
                if hasattr(order, "status"):
                    order.status = Order.OrderStatus.CANCELED
            return response
        results = []
        for order in orders:
            results.append(self.cancel_order(order))
        return results

    def cancel_all_orders(self):
        secure_client = self._initialize_clients()
        cancel_all = getattr(secure_client, "cancel_all", None)
        if cancel_all is not None:
            return cancel_all()
        return self.cancel_orders([self._parse_broker_order(raw, self._strategy_name or self.name) for raw in self._pull_broker_all_orders()])

    def cancel_market_orders(self, market: str | None = None, asset_id: str | Asset | None = None):
        secure_client = self._initialize_clients()
        asset_id = self._token_id(asset_id) if isinstance(asset_id, Asset) else asset_id
        cancel_market_orders = getattr(secure_client, "cancel_market_orders", None)
        if cancel_market_orders is not None:
            try:
                from py_clob_client_v2.clob_types import OrderMarketCancelParams
            except Exception:
                payload = {"market": market, "asset_id": asset_id}
            else:
                payload = OrderMarketCancelParams(market=market, asset_id=asset_id)
            return cancel_market_orders(payload)

        filtered = []
        for raw in self._pull_broker_all_orders():
            raw_market = self._first_present(raw, "market", "conditionId", "condition_id")
            raw_asset = self._first_present(raw, "asset_id", "assetId", "token_id", "tokenId", "asset")
            if market is not None and str(raw_market) != str(market):
                continue
            if asset_id is not None and str(raw_asset) != str(asset_id):
                continue
            filtered.append(self._parse_broker_order(raw, self._strategy_name or self.name))
        return self.cancel_orders(filtered)

    def submit_orders(self, orders, *args, **kwargs):
        if not orders:
            return []
        if not self._truthy(kwargs.get("batch") or (orders[0].custom_params or {}).get("batch")):
            return [self.submit_order(order) for order in orders]
        return self._submit_batch_orders(orders)

    def _modify_order(self, order, limit_price=None, stop_price=None):
        raise NotImplementedError("Polymarket does not support native order modification yet; use cancel-replace.")

    def do_polling(self):
        try:
            self._pull_positions(self._strategy_name or self.name)
        except Exception:
            self.logger.debug("Polymarket position polling failed", exc_info=True)
        try:
            for raw in self._pull_broker_all_orders():
                parsed = self._parse_broker_order(raw, self._strategy_name or self.name)
                if parsed.identifier:
                    self._recent_order_cache[parsed.identifier] = raw
        except Exception:
            self.logger.debug("Polymarket order polling failed", exc_info=True)
        try:
            for raw in self.get_recent_trades(limit=50):
                identifier = self._first_present(raw, "id", "trade_id", "tradeId", "transactionHash", "transaction_hash")
                if identifier:
                    self._recent_trade_cache[str(identifier)] = raw
        except Exception:
            self.logger.debug("Polymarket trade polling failed", exc_info=True)

    def get_recent_trades(self, *, market: str | None = None, user: str | None = None, limit: int = 100, **params) -> list[dict]:
        secure_client = self._maybe_secure_client()
        if secure_client is not None:
            try:
                rows = self._call_if_exists(secure_client, "get_trades")
            except TypeError:
                rows = None
            if rows is not None:
                return self._listify(rows)

        if user is None:
            addresses = self._position_query_addresses()
            user = addresses[0] if addresses else None
        params = dict(params)
        params.setdefault("limit", limit)
        if user is not None:
            params.setdefault("user", user)
        if market is not None:
            params.setdefault("market", market)
        return self._listify(self._data_api_get("/trades", params=params))

    def _get_positions_payload(self) -> list[dict]:
        secure_client = self._maybe_secure_client()
        if secure_client is not None:
            rows = self._call_if_exists(secure_client, "list_positions")
            if rows is not None:
                return self._listify(rows)

        addresses = self._position_query_addresses()
        if not addresses:
            raise LumibotBrokerAPIError("Missing POLYMARKET_WALLET_ADDRESS for Polymarket position reads")
        last_rows = []
        for address in addresses:
            payload = self._data_api_get("/positions", params={"user": address})
            rows = self._listify(payload)
            if rows:
                return rows
            last_rows = rows
        return last_rows

    def _get_positions_value(self) -> float:
        secure_client = self._maybe_secure_client()
        if secure_client is not None:
            values = self._call_if_exists(secure_client, "get_portfolio_values")
            value = self._first_present(values, "value", "positions_value", "positionsValue", "current_value")
            if value is not None:
                return self._to_float(value)

        addresses = self._position_query_addresses()
        if not addresses:
            return 0.0
        for address in addresses:
            try:
                payload = self._data_api_get("/value", params={"user": address})
            except Exception:
                continue
            rows = self._listify(payload)
            if rows:
                return self._to_float(self._first_present(rows[0], "value") or 0.0)
        return 0.0

    def _get_collateral_cash(self) -> float:
        secure_client = self._maybe_secure_client()
        if secure_client is not None:
            for method_name in ("get_balance_allowance", "get_balance", "get_collateral_balance"):
                if method_name == "get_balance_allowance":
                    try:
                        from py_clob_client_v2.clob_types import AssetType, BalanceAllowanceParams

                        value = secure_client.get_balance_allowance(
                            BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
                        )
                    except Exception:
                        value = self._call_if_exists(secure_client, "get_balance_allowance")
                else:
                    value = self._call_if_exists(secure_client, method_name)
                balance = self._first_present(value, "balance", "available", "cash", "collateral", "collateral_balance")
                if balance is not None:
                    return self._collateral_balance_to_float(balance, raw_units=(method_name == "get_balance_allowance"))
        override = self.config.get("CASH_BALANCE") or self.config.get("POLYMARKET_CASH_BALANCE")
        return self._to_float(override or 0.0)

    def _data_api_get(self, path: str, params: dict | None = None) -> Any:
        url = f"https://data-api.polymarket.com/{path.lstrip('/')}"
        response = self._data_api_client.get(url, params=params or {})
        if isinstance(response, (dict, list)):
            return response
        if hasattr(response, "raise_for_status"):
            response.raise_for_status()
        return response.json()

    def _maybe_secure_client(self):
        if self._secure_client is not None:
            return self._secure_client
        if self.credentials.private_key:
            return self._initialize_clients()
        return None

    def _create_and_post_market_order(self, **kwargs):
        secure_client = self._initialize_clients()
        try:
            from py_clob_client_v2.clob_types import MarketOrderArgs, OrderType
        except Exception as exc:
            if hasattr(secure_client, "create_and_post_market_order"):
                return secure_client.create_and_post_market_order(kwargs)
            raise LumibotBrokerAPIError("py-clob-client-v2 is required for Polymarket market orders") from exc

        order_type = getattr(OrderType, str(kwargs.get("order_type") or "FOK").upper())
        amount = kwargs.get("amount") if kwargs.get("side") == "BUY" else kwargs.get("shares")
        order_kwargs = dict(
            token_id=kwargs["token_id"],
            amount=float(amount),
            side=kwargs["side"],
            price=float(kwargs.get("price") or 0),
            order_type=order_type,
        )
        if self.credentials.builder_code:
            order_kwargs["builder_code"] = self.credentials.builder_code
        order_args = MarketOrderArgs(**order_kwargs)
        options = self._create_order_options(kwargs["token_id"])
        try:
            return secure_client.create_and_post_market_order(order_args, options=options, order_type=order_type)
        except Exception as exc:
            self._raise_order_error(exc)

    def _create_and_post_limit_order(self, **kwargs):
        secure_client = self._initialize_clients()
        try:
            from py_clob_client_v2.clob_types import OrderArgs, OrderType
        except Exception as exc:
            if hasattr(secure_client, "create_and_post_order"):
                return secure_client.create_and_post_order(kwargs)
            raise LumibotBrokerAPIError("py-clob-client-v2 is required for Polymarket limit orders") from exc

        tif = str(kwargs.get("time_in_force") or "GTC").upper()
        if tif == "DAY":
            tif = "GTC"
        if tif not in {"GTC", "GTD"}:
            raise ValueError("Polymarket limit orders support GTC or GTD")
        order_kwargs = dict(
            token_id=kwargs["token_id"],
            price=float(kwargs["price"]),
            size=float(kwargs["size"]),
            side=kwargs["side"],
        )
        if kwargs.get("expiration"):
            order_kwargs["expiration"] = int(kwargs["expiration"])
        if self.credentials.builder_code:
            order_kwargs["builder_code"] = self.credentials.builder_code
        order_args = OrderArgs(**order_kwargs)
        options = self._create_order_options(kwargs["token_id"])
        try:
            return secure_client.create_and_post_order(
                order_args,
                options=options,
                order_type=getattr(OrderType, tif),
                post_only=bool(kwargs.get("post_only")),
            )
        except Exception as exc:
            self._raise_order_error(exc)

    def _submit_batch_orders(self, orders):
        self._ensure_trading_ready()
        secure_client = self._initialize_clients()
        if len(orders) > 15:
            raise ValueError("Polymarket batch order submission supports at most 15 orders")
        try:
            from py_clob_client_v2 import clob_types as _clob_types

            OrderArgs = _clob_types.OrderArgs
            OrderType = _clob_types.OrderType
            post_orders_v2_cls = getattr(_clob_types, "PostOrdersV2Args", None) or _clob_types.PostOrdersArgs
            post_orders_v1_cls = getattr(_clob_types, "PostOrdersV1Args", post_orders_v2_cls)
        except Exception as exc:
            raise LumibotBrokerAPIError("py-clob-client-v2 is required for Polymarket batch orders") from exc

        grouped_post_args: dict[bool, list[tuple[int, Order, Any]]] = {}
        approved_sell_tokens: set[str] = set()
        for idx, order in enumerate(orders):
            self._validate_order(order)
            if order.order_type != Order.OrderType.LIMIT:
                raise ValueError("Polymarket batch submission currently supports limit orders only")
            if order.limit_price is None:
                raise ValueError("Polymarket limit orders require limit_price")
            token_id = self._token_id(order.asset)
            self._validate_tick_size(token_id, order.limit_price)
            params = order.custom_params or {}
            tif = str(order.time_in_force or params.get("time_in_force") or "GTC").upper()
            if tif == "DAY":
                tif = "GTC"
            if tif not in {"GTC", "GTD"}:
                raise ValueError("Polymarket limit orders support GTC or GTD")
            is_post_only = self._truthy(params.get("post_only"))
            if is_post_only and tif not in {"GTC", "GTD"}:
                raise ValueError("Polymarket post-only orders only support GTC or GTD")
            expiration = self._resolve_gtd_expiration(order, params, tif)
            side = str(order.side).upper()
            if side == "SELL" and token_id not in approved_sell_tokens:
                self._ensure_sell_token_allowance(token_id)
                approved_sell_tokens.add(token_id)
            order_kwargs = {
                "token_id": token_id,
                "price": float(order.limit_price),
                "size": float(order.quantity),
                "side": side,
            }
            if expiration:
                order_kwargs["expiration"] = expiration
            if self.credentials.builder_code:
                order_kwargs["builder_code"] = self.credentials.builder_code
            signed_order = secure_client.create_order(
                OrderArgs(**order_kwargs),
                options=self._create_order_options(token_id),
            )
            args_cls = (
                post_orders_v1_cls
                if type(signed_order).__name__.endswith("V1")
                else post_orders_v2_cls
            )
            grouped_post_args.setdefault(is_post_only, []).append(
                (idx, order, args_cls(order=signed_order, orderType=getattr(OrderType, tif)))
            )

        results: list[Order | None] = [None] * len(orders)
        any_accepted = False
        for is_post_only, entries in grouped_post_args.items():
            sub_args = [arg for _, _, arg in entries]
            submitted_at = datetime.now(timezone.utc)
            try:
                response = secure_client.post_orders(sub_args, post_only=is_post_only)
            except Exception as exc:
                returned_at = datetime.now(timezone.utc)
                for _, original, _ in entries:
                    Broker._note_unresolved_submit(self, original, submitted_at, returned_at)
                if not any_accepted:
                    self._raise_order_error(exc)
                for orig_idx, original, _ in entries:
                    results[orig_idx] = self._unconfirmed_batch_order(
                        original,
                        detail=f"Polymarket batch submission outcome unconfirmed: {exc}",
                        submitted_at=submitted_at,
                        returned_at=returned_at,
                    )
                continue

            returned_at = datetime.now(timezone.utc)
            rows = self._listify(response)
            for row_pos, (orig_idx, original, _) in enumerate(entries):
                if row_pos < len(rows):
                    parsed_result = self._order_from_submit_response(rows[row_pos], original)
                    if parsed_result.status != Order.OrderStatus.ERROR:
                        any_accepted = True
                else:
                    Broker._note_unresolved_submit(self, original, submitted_at, returned_at)
                    parsed_result = self._unconfirmed_batch_order(
                        original,
                        detail="Polymarket batch response omitted order result; outcome unconfirmed",
                        submitted_at=submitted_at,
                        returned_at=returned_at,
                    )
                results[orig_idx] = parsed_result

        return [res for res in results if res is not None]

    def _unconfirmed_batch_order(
        self,
        original_order: Order,
        *,
        detail: str,
        submitted_at: datetime,
        returned_at: datetime,
    ) -> Order:
        """Preserve an unconfirmed sub-batch order without closing it or marking it cleanly refused."""
        original_order.status = Order.OrderStatus.UNKNOWN
        original_order.error_message = detail
        try:
            original_order._submit_cleanly_refused = False
        except Exception:
            pass
        self._unconfirmed_batch_orders.append(
            {
                "order": original_order,
                "detail": detail,
                "submitted_at": submitted_at,
                "returned_at": returned_at,
            }
        )
        self.logger.warning(f"{detail} (client_order_id={original_order.identifier})")
        return original_order

    def _create_order_options(self, token_id: str):
        try:
            from py_clob_client_v2.clob_types import PartialCreateOrderOptions
        except Exception:
            return None

        tick_size = None
        neg_risk = None
        try:
            book = self.data_source.get_order_book(token_id)
            tick_size = self._first_present(book, "tick_size", "tickSize", "minimum_tick_size", "minimumTickSize")
            neg_risk = self._first_present(book, "neg_risk", "negRisk")
        except Exception:
            book = {}

        if tick_size is None:
            try:
                tick_size = self.data_source.get_tick_size(token_id)
            except Exception:
                tick_size = None

        return PartialCreateOrderOptions(
            tick_size=self._normalize_tick_size(tick_size) if tick_size is not None else None,
            neg_risk=self._optional_bool(neg_risk),
        )

    @staticmethod
    def _call_if_exists(obj: Any, method_name: str, *args, **kwargs):
        if obj is None:
            return None
        method = getattr(obj, method_name, None)
        if method is None:
            return None
        return method(*args, **kwargs)

    def _order_from_submit_response(self, response: Any, original_order: Order) -> Order:
        payload = PolymarketData._model_to_dict(response) or {}
        broker_identifier = self._resolve_order_identifier(payload)
        parsed = self._parse_broker_order(response, original_order.strategy)
        parsed.identifier = broker_identifier or original_order.identifier
        parsed.custom_params = original_order.custom_params
        parsed.quote = original_order.quote
        if parsed.asset.symbol == "UNKNOWN":
            parsed.asset = original_order.asset
        if parsed.quantity == 0:
            parsed.quantity = original_order.quantity
        if parsed.side == Order.OrderSide.UNKNOWN:
            parsed.side = original_order.side
        if parsed.order_type == Order.OrderType.UNKNOWN:
            parsed.order_type = original_order.order_type
        if parsed.limit_price is None:
            parsed.limit_price = original_order.limit_price
        if parsed.side == Order.OrderSide.SELL:
            corrected_quantity = self._order_quantity(payload, Order.OrderSide.SELL)
            corrected_avg_fill_price = self._average_fill_price(
                payload,
                side=Order.OrderSide.SELL,
                fallback=parsed.avg_fill_price,
            )
            if corrected_quantity is not None:
                parsed.quantity = corrected_quantity
            if corrected_avg_fill_price is not None:
                parsed._avg_fill_price = corrected_avg_fill_price

        success = self._optional_bool(self._first_present(payload, "success"))
        raw_error = self._first_present(payload, "errorMsg", "error_msg", "error")
        error_text = str(raw_error).strip() if raw_error is not None else ""
        is_rejected = (
            success is False
            or (bool(error_text) and success is not True)
            or parsed.status in {Order.OrderStatus.ERROR, Order.OrderStatus.REJECTED}
        )
        if is_rejected:
            reason = error_text or "Polymarket rejected order"
            api_error = LumibotBrokerAPIError(reason)
            parsed.set_error(api_error)
            parsed.status = Order.OrderStatus.ERROR
            original_order.set_error(api_error)
            try:
                parsed._submit_cleanly_refused = True
                original_order._submit_cleanly_refused = True
            except Exception:
                pass
            try:
                self._process_trade_event(parsed, self.ERROR_ORDER, error=api_error)
            except Exception:
                pass
            return parsed

        if broker_identifier:
            cached = dict(payload)
            if parsed.asset is not None and parsed.asset.symbol != "UNKNOWN":
                cached.setdefault("asset_id", str(parsed.asset.symbol))
            self._recent_order_cache.setdefault(str(broker_identifier), cached)
        return parsed

    def _validate_order(self, order: Order):
        if order.asset is None or order.asset.asset_type != Asset.AssetType.PREDICTION_CONTRACT:
            raise ValueError("Polymarket orders require asset_type='prediction_contract'")
        if order.order_class not in (None, Order.OrderClass.SIMPLE, "simple"):
            raise ValueError("Polymarket broker only supports simple orders")
        if order.side not in (Order.OrderSide.BUY, Order.OrderSide.SELL, "buy", "sell"):
            raise ValueError(f"Unsupported Polymarket side: {order.side}")

    def _validate_notional_cap(self, amount: Any):
        amount = self._decimal(amount)
        cap = self._decimal(
            self.config.get("MAX_MARKET_ORDER_NOTIONAL")
            or self.config.get("POLYMARKET_MAX_MARKET_ORDER_NOTIONAL")
            or os.environ.get("POLYMARKET_MAX_MARKET_ORDER_NOTIONAL")
            or os.environ.get("POLYMARKET_TEST_MAX_NOTIONAL")
            or "5"
        )
        if amount > cap:
            raise ValueError(f"Polymarket market order amount {amount} exceeds configured cap {cap}")

    def _validate_tick_size(self, token_id: str, price: Any):
        tick_size = self.data_source.get_tick_size(token_id)
        if tick_size is None:
            return
        price = self._decimal(price)
        if price % tick_size != 0:
            raise ValueError(f"Polymarket limit price {price} is not aligned to tick size {tick_size}")

    def _resolve_gtd_expiration(self, order: Order, params: dict, time_in_force: str) -> int | None:
        if time_in_force != "GTD":
            return None
        raw = (
            params.get("expiration")
            or params.get("expires_at")
            or params.get("good_till_date")
            or getattr(order, "good_till_date", None)
        )
        if raw is None:
            raise ValueError("Polymarket GTD limit orders require good_till_date or custom_params['expiration']")
        return self._to_epoch_seconds(raw)

    @classmethod
    def _to_epoch_seconds(cls, value: Any) -> int:
        if isinstance(value, (int, float, Decimal)):
            return int(value)
        if isinstance(value, str):
            stripped = value.strip()
            if stripped.isdigit():
                return int(stripped)
            dt = datetime.fromisoformat(stripped.replace("Z", "+00:00"))
        elif isinstance(value, datetime):
            dt = value
        else:
            raise ValueError(f"Unsupported Polymarket expiration value: {value!r}")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())

    def _configured_stream_token_ids(self) -> list[str]:
        values = []
        for key in ("STREAM_TOKEN_IDS", "POLYMARKET_STREAM_TOKEN_IDS", "TEST_TOKEN_ID", "POLYMARKET_TEST_TOKEN_ID"):
            raw = self.config.get(key) or os.environ.get(key)
            if not raw:
                continue
            values.extend(str(raw).replace(";", ",").split(","))
        return [value.strip() for value in values if value.strip()]

    def _position_query_addresses(self) -> list[str]:
        seen = set()
        addresses = []
        for address in (self.credentials.wallet_address, self.credentials.owner_address):
            if not address:
                continue
            normalized = address.lower()
            if normalized not in seen:
                seen.add(normalized)
                addresses.append(address)
        return addresses

    def _websocket_auth_payload(self) -> dict | None:
        self._initialize_clients()
        creds = self._derived_api_creds or self._build_api_creds_from_loaded_values()
        if not creds:
            return None
        api_key = self._first_present(creds, "api_key", "apiKey", "key")
        api_secret = self._first_present(creds, "api_secret", "apiSecret", "secret")
        api_passphrase = self._first_present(creds, "api_passphrase", "apiPassphrase", "passphrase")
        if not (api_key and api_secret and api_passphrase):
            return None
        return {"apiKey": api_key, "secret": api_secret, "passphrase": api_passphrase}

    def _build_api_creds_from_loaded_values(self) -> dict | None:
        if self.credentials.api_credentials_json:
            try:
                return json.loads(self.credentials.api_credentials_json)
            except json.JSONDecodeError:
                return None
        if (
            self.credentials.clob_api_key
            and self.credentials.clob_api_secret
            and self.credentials.clob_api_passphrase
        ):
            return {
                "api_key": self.credentials.clob_api_key,
                "api_secret": self.credentials.clob_api_secret,
                "api_passphrase": self.credentials.clob_api_passphrase,
            }
        return None

    @classmethod
    def _collateral_balance_to_float(cls, value: Any, *, raw_units: bool) -> float:
        decimal_value = cls._decimal(value)
        if raw_units and decimal_value == decimal_value.to_integral_value():
            decimal_value = decimal_value / Decimal("1000000")
        return float(decimal_value)

    @classmethod
    def _normalize_tick_size(cls, value: Any) -> str:
        tick_size = cls._decimal(value)
        text = format(tick_size.normalize(), "f")
        if text in {"0.1", "0.01", "0.001", "0.0001"}:
            return text
        return str(value)

    @classmethod
    def _optional_bool(cls, value: Any) -> bool | None:
        if value is None:
            return None
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}

    @staticmethod
    def _raise_order_error(exc: Exception):
        message = str(exc)
        lowered = message.lower()
        if (
            "maker address not allowed" in lowered
            or "deposit wallet flow" in lowered
            or "order signer address has to be the address of the api key" in lowered
            or "no deposit wallet found" in lowered
        ):
            raise LumibotBrokerAPIError(
                "Polymarket rejected the order because the account's CLOB API credentials, signer, and funder/deposit "
                "wallet are not aligned. Existing Magic/proxy accounts can read balances/orders with CLOB credentials "
                "but may need Polymarket's deposit-wallet flow, relayer/builder credentials, and regenerated CLOB L2 "
                f"credentials before live order submission works. Raw Polymarket error: {message}"
            ) from exc
        if "allowance is not enough" in lowered or "not enough balance / allowance" in lowered:
            raise LumibotBrokerAPIError(
                "Polymarket rejected the order because available balance or allowance was insufficient. BUY orders "
                "need pUSD collateral approval; SELL orders need conditional-token approval for the exact outcome "
                f"token. Raw Polymarket error: {message}"
            ) from exc
        if "invalid post-only order" in lowered or "order crosses book" in lowered:
            raise LumibotBrokerAPIError(
                "Polymarket rejected the post-only order because it would immediately cross the order book. Use a "
                f"less marketable limit price or remove custom_params['post_only']. Raw Polymarket error: {message}"
            ) from exc
        raise exc

    @staticmethod
    def _token_id(asset: Asset) -> str:
        if asset.asset_type != Asset.AssetType.PREDICTION_CONTRACT:
            raise ValueError("Polymarket orders require prediction_contract assets")
        return str(asset.symbol)

    @staticmethod
    def _map_side(value: Any):
        side = str(value or "").lower()
        if side == "buy":
            return Order.OrderSide.BUY
        if side == "sell":
            return Order.OrderSide.SELL
        return Order.OrderSide.UNKNOWN

    @staticmethod
    def _map_order_type(value: Any):
        order_type = str(value or "").lower()
        if order_type in {"market", "fak", "fok"}:
            return Order.OrderType.MARKET
        if order_type in {"limit", "gtc", "gtd"}:
            return Order.OrderType.LIMIT
        return Order.OrderType.UNKNOWN

    @classmethod
    def _is_trade_payload(cls, payload: dict) -> bool:
        ev_type = str(cls._first_present(payload, "event_type", "eventType", "type") or "").strip().lower()
        if ev_type == "trade":
            return True
        return any(
            cls._first_present(payload, key) is not None
            for key in ("taker_order_id", "takerOrderId", "maker_orders", "makerOrders", "trade_id", "tradeId")
        )

    @classmethod
    def _resolve_order_identifier(cls, payload: dict) -> str:
        if cls._is_trade_payload(payload):
            direct = cls._first_present(
                payload,
                "order_id",
                "orderId",
                "orderID",
                "taker_order_id",
                "takerOrderId",
            )
            if direct is not None and str(direct):
                return str(direct)
            raw_makers = cls._first_present(payload, "maker_orders", "makerOrders")
            if isinstance(raw_makers, (list, tuple)) and len(raw_makers) == 1:
                maker_oid = cls._first_present(raw_makers[0], "order_id", "orderId", "orderID", "id")
                if maker_oid is not None and str(maker_oid):
                    return str(maker_oid)
        return str(cls._first_present(payload, "order_id", "orderId", "orderID", "id") or "")

    @staticmethod
    def _map_status(value: Any):
        status = str(value or "").lower()
        if status in {"placement", "placed", "submitted", "live", "open", "update"}:
            return Order.OrderStatus.OPEN
        if status in {"partially_filled", "partial_fill", "partially matched", "partial"}:
            return Order.OrderStatus.PARTIALLY_FILLED
        if status in {"filled", "fill", "mined", "confirmed", "matched"}:
            return Order.OrderStatus.FILLED
        if status in {"canceled", "cancelled", "cancellation"}:
            return Order.OrderStatus.CANCELED
        if status == "expired":
            return Order.OrderStatus.EXPIRED
        if status in {"failed", "error", "rejected"}:
            return Order.OrderStatus.ERROR
        return Order.OrderStatus.UNKNOWN

    @classmethod
    def _matched_quantity_decimal(cls, payload: dict) -> Decimal | None:
        raw = cls._first_present(
            payload,
            "size_matched",
            "sizeMatched",
            "matched_size",
            "matchedSize",
            "filled_size",
            "filledSize",
        )
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return None
        return cls._decimal(raw)

    @classmethod
    def _resolve_order_status(
        cls,
        payload: dict,
        *,
        quantity: float | None = None,
        matched_decimal: Decimal | None = None,
    ):
        status = Order.OrderStatus.UNKNOWN
        for key in ("status", "state", "type", "event_type", "eventType"):
            candidate = cls._first_present(payload, key)
            if candidate is None:
                continue
            mapped = cls._map_status(candidate)
            if mapped != Order.OrderStatus.UNKNOWN:
                status = mapped
                break
        if status in {
            Order.OrderStatus.CANCELED,
            Order.OrderStatus.EXPIRED,
            Order.OrderStatus.ERROR,
            Order.OrderStatus.REJECTED,
        }:
            return status
        if matched_decimal is not None and matched_decimal > 0:
            total_decimal = cls._decimal(quantity) if (quantity is not None and quantity > 0) else None
            if total_decimal is not None and matched_decimal >= total_decimal:
                return Order.OrderStatus.FILLED
            if status in {Order.OrderStatus.OPEN, Order.OrderStatus.UNKNOWN}:
                return Order.OrderStatus.PARTIALLY_FILLED
        return status

    @staticmethod
    def _first_present(mapping: Any, *keys: str) -> Any:
        mapping = PolymarketData._model_to_dict(mapping)
        if not isinstance(mapping, dict):
            return None
        for key in keys:
            if key in mapping and mapping[key] is not None:
                return mapping[key]
        return None

    @classmethod
    def _average_fill_price(cls, payload: dict, *, side: Any = None, fallback: float | None = None) -> float | None:
        explicit = cls._optional_float(cls._first_present(payload, "average_price", "avgPrice", "price"))
        if explicit is not None:
            return explicit
        making_amount = cls._first_present(payload, "making_amount", "makingAmount")
        taking_amount = cls._first_present(payload, "taking_amount", "takingAmount")
        if making_amount is None or taking_amount is None:
            return fallback
        if isinstance(making_amount, str) and not making_amount.strip():
            return fallback
        if isinstance(taking_amount, str) and not taking_amount.strip():
            return fallback
        making_decimal = cls._decimal(making_amount)
        taking_decimal = cls._decimal(taking_amount)
        if taking_decimal == 0 or making_decimal == 0:
            return fallback
        if side == Order.OrderSide.SELL:
            return float(taking_decimal / making_decimal)
        return float(making_decimal / taking_decimal)

    @classmethod
    def _order_quantity(cls, payload: dict, side: Any) -> float | None:
        quantity = cls._optional_float(
            cls._first_present(payload, "size", "original_size", "originalSize", "shares", "quantity")
        )
        if quantity is not None:
            return quantity
        if side == Order.OrderSide.SELL:
            return cls._optional_float(cls._first_present(payload, "making_amount", "makingAmount"))
        return cls._optional_float(cls._first_present(payload, "taking_amount", "takingAmount"))

    @staticmethod
    def _listify(value: Any) -> list:
        value = PolymarketData._model_to_dict(value)
        if value is None:
            return []
        if isinstance(value, list):
            return value
        if isinstance(value, tuple):
            return list(value)
        if isinstance(value, dict):
            for key in ("items", "data", "orders", "positions", "trades", "results"):
                if key in value and isinstance(value[key], (list, tuple)):
                    return list(value[key])
            return [value]
        return [value]

    @staticmethod
    def _decimal(value: Any) -> Decimal:
        if isinstance(value, Decimal):
            return value
        try:
            return Decimal(str(value))
        except (InvalidOperation, TypeError) as exc:
            raise ValueError(f"Invalid Polymarket numeric value: {value!r}") from exc

    @classmethod
    def _to_float(cls, value: Any) -> float:
        return float(cls._decimal(value))

    @classmethod
    def _optional_float(cls, value: Any) -> float | None:
        if value is None:
            return None
        if isinstance(value, str) and not value.strip():
            return None
        return cls._to_float(value)

    @staticmethod
    def _truthy(value: Any) -> bool:
        return str(value or "").strip().lower() in {"1", "true", "yes", "y", "on"}
