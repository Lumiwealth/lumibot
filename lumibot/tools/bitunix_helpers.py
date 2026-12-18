import hashlib
import json
import os
import time
from decimal import Decimal
from typing import Any, Dict, Optional

from lumibot._lazy_imports import LazyLogger

logger = LazyLogger(__name__)

class BitUnixClient:
    """
    Generic BitUnix futures REST client.
    """

    BASE_URL = "https://fapi.bitunix.com"
    # Base URL for spot (spot REST prefix is /api/spot/…)
    DEFAULT_HEADERS = {
        "language": "en-US",
        "Content-Type": "application/json",
    }

    def __init__(self, api_key: str, secret_key: str, timeout: float = 10.0):
        self.api_key = api_key
        self.secret_key = secret_key
        self.timeout = timeout

    def _nonce(self) -> str:
        return os.urandom(16).hex()

    def _timestamp(self) -> str:
        return str(int(time.time() * 1000))

    def _sign(self, params: Dict[str, Any], body: Optional[Dict[str, Any] | str], nonce: str, timestamp: str) -> str:
        """
        Generate signature per BitUnix API docs:
        digest = SHA256(nonce + timestamp + apiKey + queryParams + bodyJson)
        sign = SHA256(digest + secretKey)
        """
        # Prepare sorted query string: concatenated key and value, sorted by key
        qp = ''.join(f"{k}{params[k]}" for k in sorted(params)) if params else ""
        # Prepare compact JSON body string without spaces; empty dict `{}` serializes as "{}"
        body_str = self._serialize_body(body)
        # Never log the digest input, digest, sign input, or signature: they contain or are
        # derived from the API key and secret key, and debug logs are shipped to log sinks.
        digest_input = nonce + timestamp + self.api_key + qp + body_str
        # First SHA-256 hash
        digest = hashlib.sha256(digest_input.encode('utf-8')).hexdigest()
        # Second SHA-256 hash over digest + secret. Bitunix's API spec requires this
        # double SHA-256 request signature; it is not password hashing.
        sign_input = digest + self.secret_key
        return hashlib.sha256(sign_input.encode('utf-8')).hexdigest()

    def _headers(
        self,
        params: Dict[str, Any],
        body: Optional[Dict[str, Any] | str],
    ) -> Dict[str, str]:
        nonce = self._nonce()
        timestamp = self._timestamp()
        sign = self._sign(params, body, nonce, timestamp)

        return {
            **self.DEFAULT_HEADERS,
            "api-key": self.api_key,
            "nonce": nonce,
            "timestamp": timestamp,
            "sign": sign,
        }

    @property
    def session(self):
        sess = getattr(self, "_session", None)
        if sess is None:
            import requests
            from requests.adapters import HTTPAdapter

            sess = requests.Session()
            adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
            self._session = sess
        return sess

    @session.setter
    def session(self, value: Any) -> None:
        self._session = value

    GET_RETRY_BACKOFFS: tuple[float, ...] = (0.2, 0.5)

    @property
    def get_retry_backoffs(self) -> tuple[float, ...]:
        configured = getattr(self, "_get_retry_backoffs", None)
        return tuple(configured) if configured is not None else tuple(self.GET_RETRY_BACKOFFS)

    @get_retry_backoffs.setter
    def get_retry_backoffs(self, value: Optional[tuple[float, ...]]) -> None:
        self._get_retry_backoffs = tuple(value) if value is not None else None

    def _reset_session(self, failed_session: Any = None) -> None:
        """Close and drop a stale HTTP session so broken keep-alive TLS sockets are not reused."""
        sess = getattr(self, "_session", None)
        if failed_session is not None and sess is not failed_session:
            target = failed_session
        else:
            self._session = None
            target = sess
        if target is not None:
            close = getattr(target, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    pass

    @staticmethod
    def _serialize_body(body: Optional[Dict[str, Any] | str]) -> str:
        if isinstance(body, str):
            return body
        if body is None:
            return ""
        return json.dumps(body, separators=(",", ":"), ensure_ascii=False)

    def _request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """
        Generic request to BitUnix.

        Args:
            method:    "GET", "POST", etc.
            endpoint:  e.g. "/api/v1/futures/account"
            params:    Query parameters
            json_body: JSON body for POST/PUT
        """
        params = params or {}
        method_upper = method.upper()
        url = self.BASE_URL + endpoint

        if method_upper == "GET":
            import ssl

            import requests

            transient_errors = (
                requests.exceptions.SSLError,
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
                ssl.SSLError,
                ConnectionError,
                TimeoutError,
            )
            configured_backoffs = getattr(self, "_get_retry_backoffs", None)
            backoffs = (
                tuple(configured_backoffs)
                if configured_backoffs is not None
                else tuple(self.GET_RETRY_BACKOFFS)
            )
            max_attempts = 1 + len(backoffs)
            for attempt in range(max_attempts):
                headers = self._headers(params, None)
                sess = self.session
                try:
                    resp = sess.request(
                        method=method_upper,
                        url=url,
                        headers=headers,
                        params=params,
                        timeout=self.timeout,
                    )
                    break
                except transient_errors as exc:
                    self._reset_session(sess)
                    if attempt >= len(backoffs):
                        raise
                    delay = backoffs[attempt]
                    logger.warning(
                        "BitUnix transient %s on GET %s (attempt %d/%d); resetting session and retrying in %.2fs: %s",
                        type(exc).__name__,
                        endpoint,
                        attempt + 1,
                        max_attempts,
                        delay,
                        exc,
                    )
                    if delay > 0:
                        time.sleep(delay)
        else:
            # Never retry non-GET (mutating) requests so we never risk duplicate orders.
            # Serialize once and pass the exact same string to both signing and HTTP body.
            body_str = self._serialize_body(json_body)
            headers = self._headers(params, body_str)
            resp = self.session.request(
                method=method_upper,
                url=url,
                headers=headers,
                data=body_str,
                timeout=self.timeout,
            )
        resp.raise_for_status()
        payload = resp.json()
        if isinstance(payload, dict) and payload.get("code") not in (0, None):
            logger.debug(
                "BitUnix business error %s on %s %s: %s",
                payload.get("code"), method_upper, endpoint, payload,
            )
        return payload

    # ——— Example wrappers ———

    def get_account(self, margin_coin: str = "USDT") -> Dict[str, Any]:
        """
        Retrieve FUTURES account metrics for the specified quote asset (`margin_coin`).
        This might also include spot balances depending on the API implementation.

        Args:
            margin_coin: The symbol of the quote asset (e.g., "USDT").

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {... account fields ...}}``
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/account",
            params={"marginCoin": margin_coin},
        )

    def get_positions(self) -> Dict[str, Any]:
        """
        List all open positions under the given quote asset (`margin_coin`).

        Args:
            margin_coin: The symbol of the quote asset (e.g., "USDT").

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...position...}, ... ]}``
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/position/get_pending_positions"
        )

    def place_order(
        self,
        symbol: str,
        side: str,
        orderType: str,
        qty: str | float | Decimal,
        take_profit_price: Optional[str | float | Decimal] = None,
        stop_loss_price: Optional[str | float | Decimal] = None,
        price: Optional[str | float | Decimal] = None,
        clientId: Optional[str] = None,
        tradeSide: Optional[str] = None,
        position_mode: Optional[str] = None,
        **kwargs,
    ) -> Dict[str, Any]:
        """
        Place a single futures order.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"orderId": str, ... }}``
            - If **reduceOnly** is True, Bitunix will reject the order if it would increase position size.
        Optionally include take_profit_price and/or stop_loss_price to attach TP/SL triggers in the same request.
        """
        body = {
            "symbol":    symbol,
            "side":      side,
            "tradeSide": tradeSide or ("CLOSE" if kwargs.get("reduceOnly") else "OPEN"),
            "orderType": orderType,
            "qty":       qty,
            **({"price": price}      if price is not None else {}),
            **({"clientId": clientId} if clientId is not None else {}),
            **({"tpPrice": take_profit_price} if take_profit_price is not None else {}),
            **({"slPrice": stop_loss_price} if stop_loss_price is not None else {}),
            **kwargs,
        }
        if position_mode == "ONE_WAY":
            # In one-way mode side is the execution direction; tradeSide and
            # positionId are hedge-leg selectors, not net-position commands.
            body.pop("tradeSide", None)
            body.pop("positionId", None)
        # Normalize after kwargs so native TP/SL fields obey the same wire contract.
        # Fixed-point formatting also avoids scientific notation for small quantities.
        for field in ("qty", "price", "tpPrice", "slPrice", "tpOrderPrice", "slOrderPrice"):
            if field in body and body[field] is not None:
                body[field] = format(Decimal(str(body[field])), "f")
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/place_order",
            json_body=body,
        )

    @staticmethod
    def _validate_cancel_response(resp: Any, symbol: str, order_ids: list[str]) -> Dict[str, Any]:
        if not isinstance(resp, dict) or resp.get("code") != 0:
            raise RuntimeError(f"Bitunix cancel_orders failed for {symbol} ({order_ids}): {resp}")
        data = resp.get("data")
        if isinstance(data, dict):
            failures = data.get("failureList") or []
            if failures:
                wanted = {str(oid) for oid in order_ids}
                matched = []
                for item in failures:
                    if isinstance(item, dict):
                        failed_id = str(item.get("orderId", ""))
                        if not wanted or failed_id in wanted:
                            matched.append(item)
                    elif str(item) in wanted:
                        matched.append(item)
                if matched:
                    raise RuntimeError(
                        f"Bitunix cancel_orders rejected {symbol} order(s) {order_ids}: {matched}"
                    )
        return resp

    def cancel_order(
        self,
        order=None,
        order_id_pos: Optional[str] = None,
        *,
        order_id: Optional[str] = None,
        symbol: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Cancel a single FUTURES order.

        Accepts ``cancel_order(symbol, order_id)``, ``cancel_order(order_id=..., symbol=...)``,
        or ``cancel_order(order_obj)``.
        """
        if isinstance(order, str):
            symbol = symbol or order
            if order_id_pos is not None:
                order_id = order_id or str(order_id_pos)
        elif order is not None:
            order_id = order_id or getattr(order, "identifier", None) or getattr(order, "id", None)
            symbol = symbol or getattr(order, "symbol", None)
            asset = getattr(order, "asset", None)
            if symbol is None and asset is not None:
                symbol = getattr(asset, "symbol", None)

        if not order_id:
            raise ValueError("BitUnixClient.cancel_order requires an order identifier")
        if not symbol:
            raise ValueError("BitUnixClient.cancel_order requires a symbol")

        order_id_str = str(order_id)
        resp = self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/cancel_orders",
            json_body={"symbol": symbol, "orderList": [{"orderId": order_id_str}]},
        )
        return self._validate_cancel_response(resp, symbol, [order_id_str])

    def adjust_position_margin(
        self,
        symbol: str,
        amount: str,
        margin_coin: str = "USDT",
        side: Optional[str] = None,
        position_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Add or remove margin from an existing position.

        Args:
            symbol: The trading pair symbol.
            amount: The amount of margin to add/remove.
            margin_coin: The symbol of the quote asset (e.g., "USDT").
            side: Position side (optional).
            position_id: Position ID (optional).

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"positionId": str, "margin": str}}``
        """
        body = {
            "symbol": symbol,
            "amount": amount,
            "marginCoin": margin_coin,
            **({"side": side} if side is not None else {}),
            **({"positionId": position_id} if position_id is not None else {}),
        }
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/account/adjust_position_margin",
            json_body=body,
        )

    def change_leverage(
        self,
        symbol: str,
        leverage: int,
        margin_coin: str = "USDT",
    ) -> Dict[str, Any]:
        """
        Change leverage for one symbol.

        Args:
            symbol: The trading pair symbol.
            leverage: The desired leverage multiplier.
            margin_coin: The symbol of the quote asset (e.g., "USDT").

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"symbol": str, "leverage": int}}``
        """
        body = {"symbol": symbol, "leverage": leverage, "marginCoin": margin_coin}
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/account/change_leverage",
            json_body=body,
        )

    def change_margin_mode(
        self,
        symbol: str,
        margin_mode: str,
        margin_coin: str = "USDT",
    ) -> Dict[str, Any]:
        """
        Switch isolated / cross margin for a symbol.

        Args:
            symbol: The trading pair symbol.
            margin_mode: "ISOLATED" or "CROSSED".
            margin_coin: The symbol of the quote asset (e.g., "USDT").

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"symbol": str, "marginMode": str}}``
        """
        body = {"symbol": symbol, "marginMode": margin_mode, "marginCoin": margin_coin}
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/account/change_margin_mode",
            json_body=body,
        )

    def get_position_mode(self) -> Dict[str, Any]:
        """Read the account's existing futures position mode without changing it."""
        return self._request(method="GET", endpoint="/api/v1/futures/account/position_mode")

    def change_position_mode(self, position_mode: str) -> Dict[str, Any]:
        """
        Switch hedge / one‑way mode for ALL symbols.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"positionMode": str}}``
        """
        body = {"positionMode": position_mode}
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/account/change_position_mode",
            json_body=body,
        )

    def get_leverage_and_margin_mode(
        self,
        symbol: str,
        margin_coin: str = "USDT",
    ) -> Dict[str, Any]:
        """
        Query current leverage setting and margin mode.

        Args:
            symbol: The trading pair symbol.
            margin_coin: The symbol of the quote asset (e.g., "USDT").

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"leverage": int, "marginMode": str}}``
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/account/get_leverage_margin_mode",
            params={"symbol": symbol, "marginCoin": margin_coin},
        )

    def get_depth(self, symbol: str, limit: Optional[str] = None) -> Dict[str, Any]:
        """
        Order‑book snapshot for `symbol`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"bids": [...], "asks": [...]}}``
        """
        params = {"symbol": symbol}
        if limit is not None:
            params["limit"] = limit
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/depth",
            params=params,
        )

    def get_funding_rate(self, symbol: str) -> Dict[str, Any]:
        """
        Current funding rate for `symbol`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"fundingRate": str, "nextFundingTime": int}}``
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/funding_rate",
            params={"symbol": symbol},
        )

    def get_kline(
        self,
        symbol: str,
        interval: str,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        limit: Optional[int] = None,
        type: Optional[str] = None,  # noqa: A002 - Preserve the public Bitunix kline keyword.
    ) -> Dict[str, Any]:
        """
        Historical OHLCV candles.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...kline...}, ... ]}``
        """
        params = {"symbol": symbol, "interval": interval}
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        if limit is not None:
            params["limit"] = limit
        if type is not None:
            params["type"] = type
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/kline",
            params=params,
        )

    def get_tickers(self, symbols: Optional[str] = None) -> Dict[str, Any]:
        """
        24‑hour rolling statistics for one or many symbols.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...ticker...}, ... ]}``
        """
        params = {}
        if symbols is not None:
            params["symbols"] = symbols
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/tickers",
            params=params,
        )

    def get_trading_pairs(self, symbols: Optional[str] = None) -> Dict[str, Any]:
        """
        Static information for trading pairs.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...pairInfo...}, ... ]}``
        """
        params = {}
        if symbols is not None:
            params["symbols"] = symbols
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/trading_pairs",
            params=params,
        )

    def get_open_interest(self, symbol: str) -> Dict[str, Any]:
        """
        Open interest for `symbol`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"openInterest": str}}``
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/open_interest",
            params={"symbol": symbol},
        )

    def get_mark_price(self, symbol: str) -> Dict[str, Any]:
        """
        Current mark price and funding details for `symbol`.

        Returns:
            Dict[str, Any]: Response with ``code``, ``msg``, and ``data`` containing
            ``markPrice``, ``fundingRate``, and ``nextFundingTime``.
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/mark_price",
            params={"symbol": symbol},
        )

    def get_index_price(self, symbol: str) -> Dict[str, Any]:
        """
        Index price for `symbol`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"indexPrice": str}}``
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/market/index_price",
            params={"symbol": symbol},
        )

    def get_history_positions(
        self,
        symbol: Optional[str] = None,
        position_id: Optional[str] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        skip: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Historical (closed) positions.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...position...}, ... ]}``
        """
        params = {}
        if symbol is not None:
            params["symbol"] = symbol
        if position_id is not None:
            params["positionId"] = position_id
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        if skip is not None:
            params["skip"] = skip
        if limit is not None:
            params["limit"] = limit
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/position/get_history_positions",
            params=params,
        )

    def get_position_tiers(self, symbol: str) -> Dict[str, Any]:
        """
        Risk tier ladder for a symbol.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...tier...}, ... ]}``
        """
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/position/get_position_tiers",
            params={"symbol": symbol},
        )

    def get_history_orders(
        self,
        symbol: Optional[str] = None,
        order_id: Optional[str] = None,
        client_id: Optional[str] = None,
        status: Optional[str] = None,
        order_type: Optional[str] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        skip: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Query past orders.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...order...}, ... ]}``
        """
        params = {}
        if symbol is not None:
            params["symbol"] = symbol
        if order_id is not None:
            params["orderId"] = order_id
        if client_id is not None:
            params["clientId"] = client_id
        if status is not None:
            params["status"] = status
        if order_type is not None:
            params["type"] = order_type
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        if skip is not None:
            params["skip"] = skip
        if limit is not None:
            params["limit"] = limit
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/trade/get_history_orders",
            params=params,
        )

    def get_history_trades(
        self,
        symbol: Optional[str] = None,
        order_id: Optional[str] = None,
        position_id: Optional[str] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        skip: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Query trade fills.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...trade...}, ... ]}``
        """
        params = {}
        if symbol is not None:
            params["symbol"] = symbol
        if order_id is not None:
            params["orderId"] = order_id
        if position_id is not None:
            params["positionId"] = position_id
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        if skip is not None:
            params["skip"] = skip
        if limit is not None:
            params["limit"] = limit
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/trade/get_history_trades",
            params=params,
        )

    def get_order_detail(
        self,
        order_id: Optional[str] = None,
        client_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Retrieve one order by `order_id` or `client_id`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {...order detail...}}``
        """
        params = {}
        if order_id is not None:
            params["orderId"] = order_id
        if client_id is not None:
            params["clientId"] = client_id
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/trade/get_order_detail",
            params=params,
        )

    def get_pending_orders(
        self,
        symbol: Optional[str] = None,
        order_id: Optional[str] = None,
        client_id: Optional[str] = None,
        status: Optional[str] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        skip: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Open (unfilled) orders.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...order...}, ... ]}``
        """
        params = {}
        if symbol is not None:
            params["symbol"] = symbol
        if order_id is not None:
            params["orderId"] = order_id
        if client_id is not None:
            params["clientId"] = client_id
        if status is not None:
            params["status"] = status
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        if skip is not None:
            params["skip"] = skip
        if limit is not None:
            params["limit"] = limit
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/trade/get_pending_orders",
            params=params,
        )

    def get_pending_positions(
        self,
        symbol: Optional[str] = None,
        position_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        List positions that are not yet fully opened/closed (i.e. in‑flight).

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [ {...position...}, ... ]}``
        """
        params: Dict[str, Any] = {}
        if symbol is not None:
            params["symbol"] = symbol
        if position_id is not None:
            params["positionId"] = position_id
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/position/get_pending_positions",
            params=params,
        )

    def batch_order(self, orders: list[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Submit up to 20 orders in one request.

        Each item in `orders` must follow the same structure as `place_order`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"success": int, "failed": int, "orders": [...]}}``
        """
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/batch_order",
            json_body={"orders": orders},
        )

    def cancel_orders(self, symbol: str, order_ids: list[str]) -> Dict[str, Any]:
        """
        Cancel multiple orders for ``symbol`` by id using Bitunix's Futures OpenAPI schema.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"successList": [...], "failureList": [...]}}``
        """
        if not symbol:
            raise ValueError("BitUnixClient.cancel_orders requires a symbol")
        if not order_ids:
            raise ValueError("BitUnixClient.cancel_orders requires at least one order id")
        normalized_ids = [str(i) for i in order_ids]
        resp = self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/cancel_orders",
            json_body={"symbol": symbol, "orderList": [{"orderId": i} for i in normalized_ids]},
        )
        return self._validate_cancel_response(resp, symbol, normalized_ids)

    def cancel_all_orders(self, symbol: Optional[str] = None) -> Dict[str, Any]:
        """
        Cancel **all** open orders; optionally only those for `symbol`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"cancelled": int}}``
        """
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/cancel_all_orders",
            json_body=({"symbol": symbol} if symbol else {}),
        )

    def get_pending_tpsl_orders(
        self,
        symbol: Optional[str] = None,
        position_id: Optional[str] = None,
        side: Optional[str] = None,
        skip: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        List pending TP/SL conditional orders.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": [...]}``
        """
        params: Dict[str, Any] = {}
        if symbol is not None:
            params["symbol"] = symbol
        if position_id is not None:
            params["positionId"] = position_id
        if side is not None:
            params["side"] = side
        if skip is not None:
            params["skip"] = skip
        if limit is not None:
            params["limit"] = limit
        return self._request(
            method="GET",
            endpoint="/api/v1/futures/tpsl/get_pending_orders",
            params=params,
        )

    def modify_order(
        self,
        order_id: str,
        symbol: str,
        **changes: Any,
    ) -> Dict[str, Any]:
        """
        Amend a pending order (price / qty / TP-SL).

        Accepts ``qty`` (and maps ``quantity`` -> ``qty``) formatted as plain fixed-point
        decimal strings per Bitunix's Futures OpenAPI specification.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"orderId": str, "status": str}}``
        """
        normalized = dict(changes)
        if "quantity" in normalized:
            qty_alias = normalized.pop("quantity")
            if "qty" in normalized and normalized["qty"] is not None and qty_alias is not None:
                if Decimal(str(normalized["qty"])) != Decimal(str(qty_alias)):
                    raise ValueError("Conflicting 'qty' and 'quantity' arguments in modify_order")
            if qty_alias is not None:
                normalized["qty"] = qty_alias
        body: Dict[str, Any] = {"orderId": str(order_id), "symbol": symbol, **normalized}
        for field in ("qty", "price", "tpPrice", "slPrice", "tpOrderPrice", "slOrderPrice"):
            if field in body and body[field] is not None:
                body[field] = format(Decimal(str(body[field])), "f")
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/modify_order",
            json_body=body,
        )

    def close_all_position(self, symbol: str) -> Dict[str, Any]:
        """
        Market‑close all size in `symbol`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"symbol": str, "closed": bool}}``
        """
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/close_all_position",
            json_body={"symbol": symbol},
        )

    def flash_close_position(
        self,
        position_id: str,
        side: str,
    ) -> Dict[str, Any]:
        """
        Fast‑close one position by `position_id`.

        Returns:
            Dict[str, Any]: ``{"code": int, "msg": str, "data": {"positionId": str, "status": str}}``
        """
        return self._request(
            method="POST",
            endpoint="/api/v1/futures/trade/flash_close_position",
            json_body={"positionId": position_id, "side": side},
        )

'''
# ---- usage ----
if __name__ == "__main__":
    client = BitUnixClient(api_key="YOUR_API_KEY", secret_key="YOUR_SECRET_KEY")

    # 1) Get account
    print(client.get_account())

    # 2) List positions
    print(client.get_positions())

    # 3) Place a LIMIT order
    order = client.place_order(
        symbol="BTCUSDT",
        side="BUY",
        type="LIMIT",
        quantity=0.001,
        price=50000,
    )
    print("Order placed:", order)

    # 4) Cancel that order
    cancel = client.cancel_order(order_id=order["data"]["orderId"], symbol="BTCUSDT")
    print("Cancelled:", cancel)
'''
