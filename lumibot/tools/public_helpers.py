"""Public.com Trading API HTTP transport, authentication, and symbol mapping helpers.

Built directly on ``requests`` and the Python standard library with zero third-party
broker SDK dependencies. Enforces strict GET-only retries on transient 429/5xx
failures and NEVER blindly retries POST/PUT/DELETE order writes.
"""

from __future__ import annotations

import base64
import json
import math
import re
import threading
import time
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Iterable
from urllib.parse import quote as url_quote
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import requests

from lumibot.brokers.broker import LumibotBrokerAPIError
from lumibot.entities import Asset

PUBLIC_API_BASE_URL = "https://api.public.com"
PUBLIC_WS_BASE_URL = "wss://api.public.com/userapigateway"

DEFAULT_TOKEN_VALIDITY_MINUTES = 15
MIN_TOKEN_VALIDITY_MINUTES = 5
MAX_TOKEN_VALIDITY_MINUTES = 1440
TOKEN_REFRESH_MARGIN_SECONDS = 60.0
DEFAULT_TIMEOUT_SECONDS = 15.0
MAX_RETRY_AFTER_SECONDS = 30.0

_BEARER_RE = re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._\-+/=]+")
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\b")
_SECRET_FIELD_RE = re.compile(
    r'(?i)("?(?:secret|accessToken|access_token|authorization|api_secret|password)"?\s*[:=]\s*"?)([^",\s}\]]+)'
)
_OSI_RE = re.compile(r"^([A-Z0-9./]+?)\s*(\d{6})([CP])(\d{8})$")
_SAFE_CODE_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,100}$")


def redact_secrets(text: str, secrets: Iterable[str] = ()) -> str:
    """Remove Bearer tokens, JWTs, JSON secret fields, and explicit secrets from text."""
    if not text:
        return ""
    sanitized = str(text)
    for secret in secrets:
        if secret and len(secret) >= 4:
            sanitized = sanitized.replace(secret, "[REDACTED]")
    sanitized = _BEARER_RE.sub(r"\1[REDACTED]", sanitized)
    sanitized = _JWT_RE.sub("[REDACTED_JWT]", sanitized)
    sanitized = _SECRET_FIELD_RE.sub(r"\1[REDACTED]", sanitized)
    return sanitized


def _sanitize_error_code(raw_code: Any) -> str | None:
    if raw_code is None:
        return None
    text = str(raw_code).strip()
    if text and _SAFE_CODE_RE.match(text):
        return text
    return None


class PublicAPIError(LumibotBrokerAPIError):
    """Redacted failure at the Public.com HTTP/API boundary.

    Attributes
    ----------
    operation : str
        Short description of the failed API operation.
    status : int | None
        HTTP status code if a response was received, else ``None``.
    code : str | None
        Safe provider error code (digits/ASCII identifier) if available.
    uncertain : bool
        ``True`` when the broker may have received and accepted a write request
        (e.g. transport timeout, connection drop, HTTP 408, 429, or 5xx). Callers
        must reconcile via ``orderId``/``requestId`` readback instead of blindly
        resubmitting.
    """

    def __init__(
        self,
        operation: str,
        *,
        status: int | None = None,
        code: str | None = None,
        uncertain: bool | None = None,
        detail: str | None = None,
        secrets: Iterable[str] = (),
    ):
        self.operation = operation
        self.status = status if isinstance(status, int) else None
        self.code = _sanitize_error_code(code)
        if uncertain is None:
            self.uncertain = self.status in (None, 408, 429) or (
                self.status is not None and self.status >= 500
            )
        else:
            self.uncertain = bool(uncertain)
        parts = [str(item) for item in (self.status, self.code) if item is not None]
        suffix = f" ({', '.join(parts)})" if parts else ""
        detail_part = f": {redact_secrets(detail, secrets)}" if detail else ""
        super().__init__(f"Public.com {operation} failed{suffix}{detail_part}")

    @property
    def write_outcome_unknown(self) -> bool:
        """Alias matching LumiBot's uncertain-write convention."""
        return self.uncertain


def require_decimal(value: Any, field: str) -> Decimal:
    """Parse ``value`` into a finite Decimal or raise ``ValueError``."""
    if value is None or isinstance(value, bool):
        raise ValueError(f"Public.com requires a valid {field}")
    text = str(value).strip()
    if not text:
        raise ValueError(f"Public.com requires a valid {field}")
    try:
        parsed = Decimal(text)
    except (InvalidOperation, ValueError):
        raise ValueError(f"Public.com did not supply a valid {field}") from None
    if not parsed.is_finite():
        raise ValueError(f"Public.com requires a finite {field}")
    return parsed


def format_decimal(value: Decimal) -> str:
    """Format a finite Decimal cleanly without scientific notation."""
    normalized = value.normalize()
    text = format(normalized, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("", "-0") else text


def positive_decimal_str(value: Any, field: str) -> str:
    """Validate a strictly positive finite number and return a decimal string."""
    parsed = require_decimal(value, field)
    if parsed <= 0:
        raise ValueError(f"Public.com requires a positive {field}")
    return format_decimal(parsed)


def signed_decimal_str(value: Any, field: str) -> str:
    """Validate a finite signed number (allowing negative credit prices) as a string."""
    parsed = require_decimal(value, field)
    return format_decimal(parsed)


def optional_finite_float(value: Any) -> float | None:
    """Convert ``value`` to a finite float or return ``None`` if absent/NaN/Inf."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = Decimal(text)
    except (InvalidOperation, ValueError):
        return None
    if not parsed.is_finite():
        return None
    number = float(parsed)
    return number if math.isfinite(number) else None


def ensure_uuid(value: Any = None) -> str:
    """Return a canonical RFC 4122 UUID string.

    Valid UUID strings (including 32-char hex strings) are normalized to
    hyphenated RFC 4122 form. Arbitrary non-UUID client keys are deterministically
    mapped via UUIDv5 so restart recovery preserves the same ``orderId``.
    """
    if value is None or not str(value).strip():
        return str(uuid4())
    raw = str(value).strip()
    try:
        return str(UUID(raw))
    except ValueError:
        return str(uuid5(NAMESPACE_URL, f"public:order:{raw}"))


def normalize_crypto_symbol(asset: Asset | str, quote: Asset | str | None = None) -> str:
    """Format a LumiBot crypto asset and quote currency into Public's ``BASE-QUOTE`` form."""
    raw_symbol = asset.symbol if isinstance(asset, Asset) else str(asset)
    symbol = raw_symbol.strip().upper().replace("/", "-")
    if not symbol:
        raise ValueError("Public.com crypto symbol must not be empty")
    quote_symbol = (
        quote.symbol.strip().upper()
        if isinstance(quote, Asset)
        else (str(quote).strip().upper() if quote else "")
    )
    if "-" in symbol:
        base, existing_quote = symbol.split("-", 1)
        if not base or not existing_quote:
            raise ValueError(f"Invalid Public.com crypto pair: {raw_symbol!r}")
        if quote_symbol and existing_quote != quote_symbol:
            raise ValueError(
                f"Public.com crypto pair {symbol!r} conflicts with quote currency {quote_symbol!r}"
            )
        return f"{base}-{existing_quote}"
    return f"{symbol}-{quote_symbol or 'USD'}"


def format_osi_option_symbol(asset: Asset) -> str:
    """Convert a LumiBot option ``Asset`` into Public's compact OSI symbol.

    Example: ``AAPL``, ``2026-12-18``, ``CALL``, ``250.0`` -> ``AAPL261218C00250000``.
    """
    if asset.asset_type != Asset.AssetType.OPTION:
        raise ValueError("Expected an option Asset for OSI symbol formatting")
    root = str(asset.symbol or "").strip().upper()
    if not root:
        raise ValueError("Public.com option requires an underlying symbol")
    expiration = asset.expiration
    if isinstance(expiration, datetime):
        expiration = expiration.date()
    elif isinstance(expiration, str):
        expiration = date.fromisoformat(expiration.strip()[:10])
    if not isinstance(expiration, date):
        raise ValueError("Public.com option requires a valid expiration date")
    right_raw = str(asset.right or "").strip().upper()
    if right_raw in ("C", "CALL"):
        right_char = "C"
    elif right_raw in ("P", "PUT"):
        right_char = "P"
    else:
        raise ValueError("Public.com option requires right CALL or PUT")
    strike = require_decimal(asset.strike, "option strike")
    if strike <= 0:
        raise ValueError("Public.com option requires a positive strike price")
    strike_thousandths = int((strike * Decimal("1000")).to_integral_value())
    if strike_thousandths <= 0 or strike_thousandths > 99_999_999:
        raise ValueError(f"Public.com option strike out of OSI range: {strike}")
    return f"{root}{expiration.strftime('%y%m%d')}{right_char}{strike_thousandths:08d}"


def parse_osi_option_symbol(symbol: str) -> tuple[str, date, str, float]:
    """Parse a compact or space-padded OSI symbol into ``(root, expiration, right, strike)``."""
    cleaned = str(symbol or "").strip().upper()
    match = _OSI_RE.match(cleaned)
    if not match:
        raise ValueError(f"Invalid OSI option symbol: {symbol!r}")
    root, yymmdd, cp, strike_str = match.groups()
    expiration = date(2000 + int(yymmdd[:2]), int(yymmdd[2:4]), int(yymmdd[4:6]))
    right = "CALL" if cp == "C" else "PUT"
    strike = float(Decimal(strike_str) / Decimal("1000"))
    return root, expiration, right, strike


def asset_to_public_instrument(asset: Asset | str, quote: Asset | None = None) -> dict[str, str]:
    """Map a LumiBot ``Asset`` to Public.com's ``{"symbol": ..., "type": ...}`` dict."""
    if isinstance(asset, str):
        asset = Asset(asset)
    asset_type = str(asset.asset_type).lower()
    if asset_type == Asset.AssetType.STOCK:
        symbol = str(asset.symbol or "").strip().upper()
        if not symbol:
            raise ValueError("Public.com equity symbol must not be empty")
        return {"symbol": symbol, "type": "EQUITY"}
    if asset_type == Asset.AssetType.OPTION:
        return {"symbol": format_osi_option_symbol(asset), "type": "OPTION"}
    if asset_type == Asset.AssetType.CRYPTO:
        return {"symbol": normalize_crypto_symbol(asset, quote=quote), "type": "CRYPTO"}
    if asset_type == Asset.AssetType.INDEX:
        symbol = str(asset.symbol or "").strip().upper()
        if not symbol:
            raise ValueError("Public.com index symbol must not be empty")
        return {"symbol": symbol, "type": "INDEX"}
    if asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE):
        raise ValueError("Public.com does not support dated futures execution or instrument mapping")
    raise ValueError(f"Public.com does not support asset type: {asset_type!r}")


def public_instrument_to_asset(instrument: dict[str, Any]) -> tuple[Asset, Asset | None]:
    """Convert a Public.com instrument dict back to ``(Asset, quote_asset_or_None)``."""
    if not isinstance(instrument, dict):
        raise ValueError("Public.com instrument must be a mapping")
    symbol = str(instrument.get("symbol") or "").strip().upper()
    inst_type = str(instrument.get("type") or "").strip().upper()
    if not symbol:
        raise ValueError("Public.com instrument is missing symbol")
    if inst_type in ("EQUITY", "STOCK", "ETF", ""):
        return Asset(symbol, asset_type=Asset.AssetType.STOCK), None
    if inst_type == "OPTION":
        root, expiration, right, strike = parse_osi_option_symbol(symbol)
        return (
            Asset(
                root,
                asset_type=Asset.AssetType.OPTION,
                expiration=expiration,
                strike=strike,
                right=right,
                multiplier=100,
            ),
            None,
        )
    if inst_type == "CRYPTO":
        if "-" in symbol:
            base, quote_sym = symbol.split("-", 1)
        elif "/" in symbol:
            base, quote_sym = symbol.split("/", 1)
        elif symbol.endswith("USD") and len(symbol) > 3:
            base, quote_sym = symbol[:-3], "USD"
        else:
            base, quote_sym = symbol, "USD"
        return (
            Asset(base, asset_type=Asset.AssetType.CRYPTO),
            Asset(quote_sym, asset_type=Asset.AssetType.FOREX),
        )
    if inst_type == "INDEX":
        return Asset(symbol, asset_type=Asset.AssetType.INDEX), None
    if inst_type == "MULTI_LEG_INSTRUMENT":
        return Asset(symbol, asset_type=Asset.AssetType.MULTILEG), None
    raise ValueError(f"Unmapped Public.com instrument type: {inst_type!r}")


def _decode_jwt_exp(token: str) -> float | None:
    """Extract numeric ``exp`` Unix epoch seconds from a JWT payload without verification."""
    parts = token.split(".")
    if len(parts) != 3:
        return None
    payload_b64 = parts[1]
    padding = "=" * (-len(payload_b64) % 4)
    try:
        raw = base64.urlsafe_b64decode(payload_b64 + padding)
        claims = json.loads(raw.decode("utf-8"))
    except Exception:
        return None
    exp = claims.get("exp") if isinstance(claims, dict) else None
    if isinstance(exp, (int, float)) and math.isfinite(exp) and exp > 0:
        return float(exp)
    return None


def _parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    try:
        seconds = float(str(header_value).strip())
    except (TypeError, ValueError):
        return None
    if not math.isfinite(seconds) or seconds < 0:
        return None
    return min(seconds, MAX_RETRY_AFTER_SECONDS)


def _extract_error_code(response: requests.Response) -> str | None:
    try:
        payload = response.json()
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    for key in ("code", "errorCode", "error_code", "error"):
        val = payload.get(key)
        if isinstance(val, (str, int)):
            safe = _sanitize_error_code(val)
            if safe:
                return safe
    return None


class PublicClient:
    """Lean, thread-safe REST client for Public.com's official Trading API.

    Safety invariants:
    - Exchanges personal API secret for a short-lived Bearer JWT via
      ``POST /userapiauthservice/personal/access-tokens`` and caches with an
      expiry margin + thread-safe refresh on ``401``.
    - Strictly limits transient ``429``/``5xx``/network retries to ``GET`` requests.
    - NEVER retries ``POST``/``PUT``/``DELETE`` order writes on timeouts, ``408``,
      ``429``, or ``5xx``; instead raises ``PublicAPIError(..., uncertain=True)``
      so LumiBot reconciles via ``orderId``/``requestId`` readback before risking
      duplicate orders.
    - Redacts all secrets and Bearer tokens from exceptions and logs.
    """

    def __init__(
        self,
        api_secret: str | None = None,
        *,
        access_token: str | None = None,
        base_url: str = PUBLIC_API_BASE_URL,
        validity_minutes: int = DEFAULT_TOKEN_VALIDITY_MINUTES,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_get_retries: int = 3,
        backoff_base: float = 0.5,
        session: requests.Session | None = None,
        clock: Callable[[], float] | None = None,
        wall_clock: Callable[[], float] | None = None,
        sleep_fn: Callable[[float], None] | None = None,
    ):
        self._api_secret = str(api_secret).strip() if api_secret else None
        self._static_access_token = str(access_token).strip() if access_token else None
        if not self._api_secret and not self._static_access_token:
            raise ValueError("Public.com requires PUBLIC_API_SECRET (or ACCESS_TOKEN)")
        if (
            not isinstance(validity_minutes, int)
            or validity_minutes < MIN_TOKEN_VALIDITY_MINUTES
            or validity_minutes > MAX_TOKEN_VALIDITY_MINUTES
        ):
            raise ValueError(
                f"Public.com token validityInMinutes must be between "
                f"{MIN_TOKEN_VALIDITY_MINUTES} and {MAX_TOKEN_VALIDITY_MINUTES}"
            )
        self.base_url = str(base_url or PUBLIC_API_BASE_URL).rstrip("/")
        if not self.base_url.lower().startswith("https://"):
            raise ValueError("Public.com base URL must use HTTPS")
        self.validity_minutes = validity_minutes
        self.timeout = float(timeout)
        self.max_get_retries = max(0, int(max_get_retries))
        self.backoff_base = float(backoff_base)
        self._session = session if session is not None else requests.Session()
        self._owns_session = session is None
        self._clock = clock or time.monotonic
        self._wall_clock = wall_clock or time.time
        self._sleep = sleep_fn or time.sleep

        self._token_lock = threading.RLock()
        self._access_token: str | None = self._static_access_token
        self._token_expires_at: float = float("inf") if self._static_access_token else 0.0
        self._refresh_margin = min(TOKEN_REFRESH_MARGIN_SECONDS, (validity_minutes * 60.0) / 2.0)

    def _secrets(self) -> tuple[str, ...]:
        values = []
        if self._api_secret:
            values.append(self._api_secret)
        if self._static_access_token:
            values.append(self._static_access_token)
        if self._access_token:
            values.append(self._access_token)
        return tuple(values)

    def close(self) -> None:
        if self._owns_session and hasattr(self._session, "close"):
            self._session.close()

    def get_access_token(self, *, force_refresh: bool = False, failed_token: str | None = None) -> str:
        """Return a valid Bearer JWT, exchanging the API secret under a lock when needed."""
        with self._token_lock:
            now = self._clock()
            if (
                not force_refresh
                and self._access_token is not None
                and now < (self._token_expires_at - self._refresh_margin)
            ):
                return self._access_token
            # If another thread already refreshed past ``failed_token``, reuse the new token.
            if (
                force_refresh
                and failed_token is not None
                and self._access_token is not None
                and self._access_token != failed_token
                and now < (self._token_expires_at - self._refresh_margin)
            ):
                return self._access_token
            if not self._api_secret:
                if force_refresh:
                    raise PublicAPIError(
                        "authentication",
                        status=401,
                        code="UNAUTHORIZED",
                        uncertain=False,
                        secrets=self._secrets(),
                    )
                assert self._static_access_token is not None
                return self._static_access_token
            return self._exchange_access_token_locked()

    def _exchange_access_token_locked(self) -> str:
        url = f"{self.base_url}/userapiauthservice/personal/access-tokens"
        payload = {
            "secret": self._api_secret,
            "validityInMinutes": self.validity_minutes,
        }
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        try:
            response = self._session.request(
                "POST",
                url,
                json=payload,
                headers=headers,
                timeout=self.timeout,
            )
        except requests.RequestException:
            raise PublicAPIError(
                "token exchange",
                status=None,
                code="TRANSPORT_ERROR",
                uncertain=False,
                secrets=self._secrets(),
            ) from None

        if response.status_code >= 400:
            raise PublicAPIError(
                "token exchange",
                status=response.status_code,
                code=_extract_error_code(response),
                uncertain=False,
                secrets=self._secrets(),
            )

        try:
            body = response.json()
        except Exception:
            raise PublicAPIError(
                "token exchange",
                status=response.status_code,
                code="INVALID_JSON",
                uncertain=False,
                secrets=self._secrets(),
            ) from None

        token = body.get("accessToken") if isinstance(body, dict) else None
        if not isinstance(token, str) or not token.strip():
            raise PublicAPIError(
                "token exchange",
                status=response.status_code,
                code="MISSING_ACCESS_TOKEN",
                uncertain=False,
                secrets=self._secrets(),
            )

        token = token.strip()
        now_mono = self._clock()
        ttl_seconds = float(self.validity_minutes) * 60.0
        jwt_exp = _decode_jwt_exp(token)
        if jwt_exp is not None:
            remaining = jwt_exp - self._wall_clock()
            if remaining > 0:
                ttl_seconds = min(ttl_seconds, remaining)
        self._access_token = token
        self._token_expires_at = now_mono + ttl_seconds
        return token

    def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        operation: str | None = None,
        retry_on_401: bool | None = None,
    ) -> Any:
        """Execute an authenticated HTTP call against ``api.public.com``.

        Retries on ``429``/``5xx``/transport failures are performed ONLY for ``GET``
        requests. Non-GET mutations (``POST``/``PUT``/``DELETE``) execute at most
        once on transport errors, ``408``, ``429``, and ``5xx`` and raise
        ``PublicAPIError(..., uncertain=True)`` so callers reconcile before retrying.
        """
        verb = method.upper().strip()
        op_name = operation or f"{verb} {path}"
        url = f"{self.base_url}/{path.lstrip('/')}"
        is_get = verb == "GET"
        allow_401_refresh = is_get if retry_on_401 is None else bool(retry_on_401)
        refreshed_after_401 = False
        attempt = 0

        while True:
            token = self.get_access_token()
            headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
            }
            if json_body is not None:
                headers["Content-Type"] = "application/json"

            try:
                response = self._session.request(
                    verb,
                    url,
                    params=params,
                    json=json_body,
                    headers=headers,
                    timeout=self.timeout,
                )
            except (requests.Timeout, TimeoutError):
                if is_get and attempt < self.max_get_retries:
                    delay = self.backoff_base * (2**attempt)
                    attempt += 1
                    self._sleep(delay)
                    continue
                raise PublicAPIError(
                    op_name,
                    status=None,
                    code="TIMEOUT",
                    uncertain=not is_get,
                    secrets=self._secrets(),
                ) from None
            except requests.RequestException:
                if is_get and attempt < self.max_get_retries:
                    delay = self.backoff_base * (2**attempt)
                    attempt += 1
                    self._sleep(delay)
                    continue
                raise PublicAPIError(
                    op_name,
                    status=None,
                    code="TRANSPORT_ERROR",
                    uncertain=not is_get,
                    secrets=self._secrets(),
                ) from None

            status = int(response.status_code)
            if status == 401:
                if allow_401_refresh and not refreshed_after_401 and self._api_secret:
                    refreshed_after_401 = True
                    self.get_access_token(force_refresh=True, failed_token=token)
                    continue
                if self._api_secret:
                    with self._token_lock:
                        if self._access_token == token:
                            self._access_token = None
                            self._token_expires_at = 0.0

            if status == 429 or status >= 500:
                if is_get and attempt < self.max_get_retries:
                    retry_after = _parse_retry_after(
                        response.headers.get("Retry-After") if response.headers else None
                    )
                    delay = retry_after if retry_after is not None else self.backoff_base * (2**attempt)
                    attempt += 1
                    self._sleep(delay)
                    continue
                raise PublicAPIError(
                    op_name,
                    status=status,
                    code=_extract_error_code(response),
                    uncertain=not is_get,
                    secrets=self._secrets(),
                )

            if status == 408:
                raise PublicAPIError(
                    op_name,
                    status=status,
                    code=_extract_error_code(response),
                    uncertain=not is_get,
                    secrets=self._secrets(),
                )

            if status >= 400:
                raise PublicAPIError(
                    op_name,
                    status=status,
                    code=_extract_error_code(response),
                    uncertain=False,
                    secrets=self._secrets(),
                )

            if status == 204 or not response.content:
                return {}
            try:
                return response.json()
            except Exception:
                raise PublicAPIError(
                    op_name,
                    status=status,
                    code="INVALID_JSON",
                    uncertain=not is_get,
                    secrets=self._secrets(),
                ) from None

    # ------------------------------------------------------------------
    # Account & Portfolio endpoints
    # ------------------------------------------------------------------

    def get_accounts(self) -> list[dict[str, Any]]:
        data = self.request("GET", "/userapigateway/trading/account", operation="account discovery")
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            accounts = data.get("accounts")
            if isinstance(accounts, list):
                return accounts
        raise PublicAPIError("account discovery", code="INVALID_RESPONSE")

    def get_portfolio(self, account_id: str) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        data = self.request("GET", f"/userapigateway/trading/{acct}/portfolio/v2", operation="portfolio read")
        if not isinstance(data, dict):
            raise PublicAPIError("portfolio read", code="INVALID_RESPONSE")
        return data

    def get_history(self, account_id: str, **params: Any) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        clean_params = {k: v for k, v in params.items() if v is not None}
        data = self.request(
            "GET",
            f"/userapigateway/trading/{acct}/history",
            params=clean_params or None,
            operation="account history",
        )
        return data if isinstance(data, dict) else {"transactions": data}

    # ------------------------------------------------------------------
    # Order endpoints (strictly zero blind retries on write mutations!)
    # ------------------------------------------------------------------

    def preflight_single_leg(self, account_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        return self.request(
            "POST",
            f"/userapigateway/trading/{acct}/preflight/single-leg",
            json_body=payload,
            operation="single-leg preflight",
            retry_on_401=True,
        )

    def preflight_multi_leg(self, account_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        return self.request(
            "POST",
            f"/userapigateway/trading/{acct}/preflight/multi-leg",
            json_body=payload,
            operation="multi-leg preflight",
            retry_on_401=True,
        )

    def place_order(self, account_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        return self.request(
            "POST",
            f"/userapigateway/trading/{acct}/order",
            json_body=payload,
            operation="order placement",
            retry_on_401=False,
        )

    def place_multileg_order(self, account_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        return self.request(
            "POST",
            f"/userapigateway/trading/{acct}/order/multileg",
            json_body=payload,
            operation="multileg order placement",
            retry_on_401=False,
        )

    def replace_order(self, account_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        return self.request(
            "PUT",
            f"/userapigateway/trading/{acct}/order",
            json_body=payload,
            operation="order replacement",
            retry_on_401=False,
        )

    def cancel_order(self, account_id: str, order_id: str) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        oid = url_quote(str(order_id), safe="")
        return self.request(
            "DELETE",
            f"/userapigateway/trading/{acct}/order/{oid}",
            operation="order cancellation",
            retry_on_401=False,
        )

    def get_order(self, account_id: str, order_id: str) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        oid = url_quote(str(order_id), safe="")
        data = self.request(
            "GET",
            f"/userapigateway/trading/{acct}/order/{oid}",
            operation="order detail",
        )
        return data if isinstance(data, dict) else {}

    def search_orders(self, account_id: str, payload: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        acct = url_quote(str(account_id), safe="")
        data = self.request(
            "POST",
            f"/userapigateway/trading/{acct}/order/search",
            json_body=payload or {},
            operation="order search",
            retry_on_401=True,
        )
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            orders = data.get("orders")
            if isinstance(orders, list):
                return orders
        return []

    # ------------------------------------------------------------------
    # Market data endpoints
    # ------------------------------------------------------------------

    def get_quotes(self, account_id: str, instruments: list[dict[str, str]]) -> list[dict[str, Any]]:
        acct = url_quote(str(account_id), safe="")
        data = self.request(
            "POST",
            f"/userapigateway/marketdata/{acct}/quotes",
            json_body={"instruments": instruments},
            operation="quote lookup",
            retry_on_401=True,
        )
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            quotes = data.get("quotes")
            if isinstance(quotes, list):
                return quotes
        return []

    def get_option_expirations(self, account_id: str, instrument: dict[str, str]) -> list[str]:
        acct = url_quote(str(account_id), safe="")
        data = self.request(
            "POST",
            f"/userapigateway/marketdata/{acct}/option-expirations",
            json_body={"instrument": instrument},
            operation="option expirations",
            retry_on_401=True,
        )
        if isinstance(data, list):
            return [str(d) for d in data if d]
        if isinstance(data, dict):
            expirations = data.get("expirations")
            if isinstance(expirations, list):
                return [str(d) for d in expirations if d]
        return []

    def get_option_chain(
        self,
        account_id: str,
        instrument: dict[str, str],
        expiration_date: str,
    ) -> dict[str, Any]:
        acct = url_quote(str(account_id), safe="")
        data = self.request(
            "POST",
            f"/userapigateway/marketdata/{acct}/option-chain",
            json_body={"instrument": instrument, "expirationDate": expiration_date},
            operation="option chain",
            retry_on_401=True,
        )
        return data if isinstance(data, dict) else {}

    def get_bars(
        self,
        instrument_type: str,
        symbol: str,
        period: str,
        aggregation: str,
        **params: Any,
    ) -> dict[str, Any]:
        itype = url_quote(str(instrument_type).upper(), safe="")
        sym = url_quote(str(symbol).upper(), safe="")
        per = url_quote(str(period).upper(), safe="")
        agg = url_quote(str(aggregation).upper(), safe="")
        clean_params = {k: v for k, v in params.items() if v is not None}
        data = self.request(
            "GET",
            f"/userapigateway/historicdata/{itype}/{sym}/{per}/{agg}",
            params=clean_params or None,
            operation="historical bars",
        )
        return data if isinstance(data, dict) else {}


def parse_iso_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 string or epoch ms/s timestamp into a UTC ``datetime``."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)) and math.isfinite(value):
        seconds = float(value) / 1000.0 if abs(value) > 1e11 else float(value)
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.isdigit():
        num = int(text)
        seconds = num / 1000.0 if num > 10**11 else float(num)
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
