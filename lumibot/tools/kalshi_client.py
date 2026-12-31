"""Internal Kalshi REST transport. Public trading behavior belongs to the broker."""

from __future__ import annotations

import base64
import os
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import quote, urlsplit

import httpx
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

from lumibot.brokers.broker import LumibotBrokerAPIError
from lumibot.tools.pem_utils import normalize_pem_key


class KalshiAPIError(LumibotBrokerAPIError):
    """Sanitized provider error; response bodies may contain account information."""

    FOK_INSUFFICIENT_VOLUME = "fill_or_kill_insufficient_resting_volume"
    EXCHANGE_BALANCE_UNFUNDED = "insufficient_shard_balance"

    # Kalshi's documented codes for a write whose outcome is unknown (5xx/timeout) or a duplicate
    # client order id. Kept so a failure can be told apart afterwards (Dec 1 2026: five demo
    # order writes failed "HTTP 503" and the code that said why was dropped).
    OUTCOME_CODES = ("service_unavailable", "internal_server_error", "deadline_exceeded", "order_already_exists")

    def __init__(self, message, *, status_code=None, error_code=None):
        if error_code == self.EXCHANGE_BALANCE_UNFUNDED:
            message += (
                ". The selected Kalshi exchange balance is unfunded or insufficient. "
                "Use Kalshi's exchange-balance controls to fund it; LumiBot does not transfer funds automatically"
            )
        elif error_code in self.OUTCOME_CODES:
            message += f" ({error_code})"
        super().__init__(message)
        self.status_code = status_code
        # Preserve only explicitly recognized codes, never raw provider messages
        # or arbitrary account-specific values from the error response.
        known = (self.FOK_INSUFFICIENT_VOLUME, self.EXCHANGE_BALANCE_UNFUNDED, *self.OUTCOME_CODES)
        self.error_code = error_code if error_code in known else None


def decimal_value(value, name="value"):
    """Parse provider fixed-point numbers without accepting NaN or infinity."""
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"Kalshi {name} must be a finite number") from None
    if not result.is_finite():
        raise ValueError(f"Kalshi {name} must be a finite number")
    return result


def config_bool(value, name):
    if isinstance(value, bool):
        return value
    if str(value).lower() in ("true", "1"):
        return True
    if str(value).lower() in ("false", "0"):
        return False
    raise ValueError(f"{name} must be true or false")


class KalshiClient:
    """Small signed HTTP client shared by the broker and its data source.

    Only GET requests are retried automatically. An uncertain order response is
    surfaced to the caller; resubmitting with a new client ID could trade twice.
    """

    API_PATH = "/trade-api/v2"
    WS_PATH = "/trade-api/ws/v2"
    PRODUCTION_URL = "https://external-api.kalshi.com"
    DEMO_URL = "https://external-api.demo.kalshi.co"
    PRODUCTION_READ_URL = "https://external-api-read.kalshi.com"
    DEMO_READ_URL = "https://external-api-read.demo.kalshi.co"
    PRODUCTION_WS = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
    DEMO_WS = "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2"
    _LEGACY_READ_HOST_MAP = {
        "external-api.demo.kalshi.co": "external-api-read.demo.kalshi.co",
        "external-api.kalshi.com": "external-api-read.kalshi.com",
    }

    def __init__(self, config=None, *, http_client=None, require_auth=False, clock=time.time, sleep=time.sleep):
        config = config or {}

        def setting(key, default=None):
            return config.get(key, config.get(f"KALSHI_{key}", os.environ.get(f"KALSHI_{key}", default)))

        self.is_demo = config_bool(setting("IS_DEMO", True), "KALSHI_IS_DEMO")
        configured_base_url = setting("BASE_URL")
        self.base_url = configured_base_url or (self.DEMO_URL if self.is_demo else self.PRODUCTION_URL)
        configured_read_base_url = setting("READ_BASE_URL")
        if configured_read_base_url:
            self.read_base_url = configured_read_base_url
        elif not configured_base_url:
            self.read_base_url = self.DEMO_READ_URL if self.is_demo else self.PRODUCTION_READ_URL
        else:
            parsed_base = httpx.URL(self.base_url)
            mapped_read_host = self._LEGACY_READ_HOST_MAP.get((parsed_base.host or "").lower())
            if mapped_read_host is not None:
                self.read_base_url = str(parsed_base.copy_with(host=mapped_read_host))
            else:
                self.read_base_url = self.base_url
        self.ws_url = setting("WS_URL") or (self.DEMO_WS if self.is_demo else self.PRODUCTION_WS)
        self.api_key_id = setting("API_KEY_ID")
        self._private_key = None
        key = setting("PRIVATE_KEY")
        key_path = setting("PRIVATE_KEY_PATH")
        if key or key_path:
            try:
                if key:
                    if isinstance(key, bytes):
                        pem = key
                    else:
                        normalized = normalize_pem_key(key)
                        if isinstance(normalized, str) and normalized == key and "\\n" in normalized:
                            normalized = normalized.replace("\\n", "\n")
                        pem = normalized.encode()
                else:
                    pem = Path(key_path).read_bytes()
                self._private_key = serialization.load_pem_private_key(pem, password=None)
                if not isinstance(self._private_key, (rsa.RSAPrivateKey, ed25519.Ed25519PrivateKey)):
                    raise ValueError("Unsupported signing key")
            except (OSError, ValueError, TypeError):
                raise ValueError(
                    "Invalid Kalshi RSA or Ed25519 private key; check KALSHI_PRIVATE_KEY or KALSHI_PRIVATE_KEY_PATH"
                ) from None
        self._clock, self._sleep = clock, sleep
        if require_auth:
            self.require_auth()
        self._owns_http = http_client is None
        self._http = http_client if http_client is not None else httpx.Client(timeout=15, follow_redirects=False)
        self._closed = False

    def require_auth(self):
        if not self.api_key_id or self._private_key is None:
            raise ValueError("Kalshi requires KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY (or KALSHI_PRIVATE_KEY_PATH)")

    def auth_headers(self, method, path):
        self.require_auth()
        timestamp = str(int(self._clock() * 1000))
        message = (timestamp + method.upper() + urlsplit(path).path).encode()
        if isinstance(self._private_key, ed25519.Ed25519PrivateKey):
            signature = self._private_key.sign(message)
        else:
            signature = self._private_key.sign(
                message,
                padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=hashes.SHA256().digest_size),
                hashes.SHA256(),
            )
        return {
            "KALSHI-ACCESS-KEY": self.api_key_id,
            "KALSHI-ACCESS-TIMESTAMP": timestamp,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode(),
        }

    def request(self, method, path, *, params=None, json=None, authenticated=True):
        method = method.upper()
        if not path.startswith("/") or path.startswith("//") or "?" in path or "://" in path:
            raise ValueError("Kalshi request path must be relative; pass query parameters separately")
        base_str = self.read_base_url if method == "GET" else self.base_url
        base = httpx.URL(base_str)
        if authenticated and (base.scheme or "").lower() != "https":
            raise ValueError("Kalshi authenticated requests require an HTTPS URL")
        api_path = base.path.rstrip("/") or self.API_PATH
        url = base.copy_with(path=api_path + path).copy_merge_params(params or {})
        full_path = url.raw_path.decode().split("?", 1)[0]
        attempt = 0
        read_host_retried = False
        while True:
            headers = self.auth_headers(method, full_path) if authenticated else {}
            try:
                response = self._http.request(
                    method,
                    url,
                    json=json,
                    headers=headers,
                    follow_redirects=False,
                )
            except httpx.TransportError:
                if method == "GET" and attempt < 2:
                    self._sleep(0.25 * 2**attempt)
                    attempt += 1
                    continue
                raise KalshiAPIError("Kalshi request failed in transport; order outcome may be unknown") from None
            if response.status_code in (429, 500, 502, 503, 504) and method == "GET" and attempt < 2:
                self._sleep(0.25 * 2**attempt)
                attempt += 1
                continue
            if response.status_code >= 300:
                error_code = None
                try:
                    error_body = response.json()
                    if isinstance(error_body, dict):
                        error_body = error_body.get("error", error_body)
                        if isinstance(error_body, dict):
                            error_code = error_body.get("code")
                except ValueError:
                    pass
                fallback_host = (
                    self._LEGACY_READ_HOST_MAP.get((url.host or "").lower())
                    if method == "GET"
                    and response.status_code == 410
                    and error_code == "read_endpoint_moved"
                    and not read_host_retried
                    else None
                )
                if fallback_host is not None:
                    read_host_retried = True
                    url = url.copy_with(scheme="https", host=fallback_host, port=None)
                    continue
                raise KalshiAPIError(
                    f"Kalshi {method} request failed (HTTP {response.status_code})",
                    status_code=response.status_code,
                    error_code=error_code,
                )
            if response.status_code == 204:
                return {}
            try:
                result = response.json()
            except ValueError:
                raise KalshiAPIError("Kalshi returned invalid JSON") from None
            if not isinstance(result, dict):
                raise KalshiAPIError("Kalshi returned an invalid response object")
            return result

    def pages(self, path, key, *, params=None, authenticated=True):
        params = dict(params or {})
        seen = set()
        while True:
            payload = self.request("GET", path, params=params, authenticated=authenticated)
            rows = payload.get(key)
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise KalshiAPIError(f"Kalshi response is missing the {key} list")
            yield from rows
            cursor = payload.get("cursor")
            if not cursor:
                return
            if cursor in seen:
                raise KalshiAPIError("Kalshi pagination repeated a cursor")
            seen.add(cursor)
            params["cursor"] = cursor

    @staticmethod
    def path_id(value):
        return quote(str(value), safe="")

    def close(self):
        if self._owns_http and not self._closed:
            self._http.close()
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
