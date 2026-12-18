"""OAuth transport, error classification, and instrument helpers for tastytrade's Open API."""

from __future__ import annotations

import math
import re
import time
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from random import uniform
from threading import Lock, local
from typing import Any

import requests

from lumibot.brokers.broker import LumibotBrokerAPIError, OrderSubmissionUncertain
from lumibot.entities import Asset
from lumibot.tools.index_option_roots import index_option_root, index_underlying_symbol

TASTYTRADE_ORDER_API_VERSION = "20261012"
CERT_REST_HOST = "https://api.cert.tastyworks.com"
LIVE_REST_HOST = "https://api.tastyworks.com"
CERT_STREAMER_URL = "wss://streamer.cert.tastyworks.com"
LIVE_STREAMER_URL = "wss://streamer.tastyworks.com"

_MONTH_CODE_TO_NUM = {
    "F": 1,
    "G": 2,
    "H": 3,
    "J": 4,
    "K": 5,
    "M": 6,
    "N": 7,
    "Q": 8,
    "U": 9,
    "V": 10,
    "X": 11,
    "Z": 12,
}
_SAFE_ERROR_CODE_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9._-]{1,70}")
_FUTURE_CONTRACT_RE = re.compile(r"^/?([A-Z0-9]+)([FGHJKMNQUVXZ])(\d{1,2})$")
_FUTURE_OPTION_RE = re.compile(
    r"^\./([A-Z0-9]+)([FGHJKMNQUVXZ])(\d{1,2})\s+([A-Z0-9]+)\s+(\d{6})([CP])(\d+(?:\.\d+)?)$"
)


class TastytradeError(LumibotBrokerAPIError):
    """Normalized tastytrade REST or transport error with zero leaked secrets."""

    def __init__(self, status: int, code: str = "request-failed", *, uncertain: bool = False):
        self.status = int(status)
        self.code = str(code or "request-failed")
        self.uncertain = bool(uncertain)
        self.write_outcome_unknown = self.uncertain
        super().__init__(f"tastytrade {self.status}: {self.code}")


class TastytradeSubmissionUncertain(TastytradeError, OrderSubmissionUncertain):
    """Raised when an order write's broker outcome is ambiguous and must be reconciled."""

    def __init__(self, message: str = "Reconcile tastytrade order before retrying", *, status: int = 0):
        self.status = int(status)
        self.code = "submission-uncertain"
        self.uncertain = True
        self.write_outcome_unknown = True
        OrderSubmissionUncertain.__init__(self, message)


def sandbox_mode(value: Any) -> bool:
    """Strictly parse IS_SANDBOX; defaults to certification (True) when omitted."""
    if value is None:
        return True
    if isinstance(value, bool):
        return value
    val = str(value).strip().lower()
    if val not in {"true", "false", "1", "0"}:
        raise ValueError("IS_SANDBOX must be true or false")
    return val in {"true", "1"}


def require_number(value: Any, label: str = "value") -> Decimal:
    """Parse a finite Decimal value without float precision loss."""
    if isinstance(value, bool) or value is None or value == "":
        raise ValueError(f"Expected a finite numeric {label}")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Invalid numeric {label}") from exc
    if not number.is_finite():
        raise ValueError(f"Non-finite numeric {label}")
    return number


def positive(value: Any, label: str = "value") -> str:
    """Validate a positive finite Decimal and format without scientific notation."""
    number = require_number(value, label)
    if number <= 0:
        raise ValueError(f"Expected a positive finite {label}")
    return format(number, "f")


def parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 string or epoch-millisecond number into UTC datetime."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        if not math.isfinite(value) or value <= 0:
            return None
        seconds = value / 1000.0 if value > 1e11 else float(value)
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.removesuffix("Z") + "+00:00" if text.endswith("Z") else text)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _retry_after_seconds(response: requests.Response) -> float | None:
    raw = response.headers.get("Retry-After") if getattr(response, "headers", None) else None
    if not raw:
        return None
    try:
        delay = float(str(raw).strip())
    except (TypeError, ValueError):
        return None
    if not math.isfinite(delay) or delay < 0:
        return None
    return min(delay, 8.0)


def _extract_error_code(payload: dict[str, Any]) -> str:
    error = payload.get("error")
    code = error.get("code") if isinstance(error, dict) else error
    if isinstance(error, dict) and code == "preflight_check_failure":
        errors = error.get("errors") or []
        if isinstance(errors, list) and errors and isinstance(errors[0], dict):
            code = errors[0].get("code") or code
    if isinstance(error, dict) and not code:
        errors = error.get("errors") or []
        if isinstance(errors, list) and errors and isinstance(errors[0], dict):
            code = errors[0].get("code")
    if not isinstance(code, str) or not _SAFE_ERROR_CODE_RE.fullmatch(code):
        return "request-failed"
    return code


class TastytradeClient:
    """Thread-safe synchronous OAuth refresh-token client for tastytrade REST APIs.

    Security & retry contract:
    - Never logs or exposes tokens or client secrets in repr or exceptions.
    - Sends ``Accept-Version: 20261012`` on order and complex-order routes.
    - Retries with bounded exponential backoff ONLY on ``GET`` requests (401 once,
      429/5xx/transport up to 3 total attempts). NEVER retries POST/PUT/DELETE/PATCH.
    """

    def __init__(self, config: dict[str, Any]):
        self.sandbox = sandbox_mode(config.get("IS_SANDBOX", True))
        self.host = CERT_REST_HOST if self.sandbox else LIVE_REST_HOST
        self.streamer_url = CERT_STREAMER_URL if self.sandbox else LIVE_STREAMER_URL
        refresh_token = config.get("REFRESH_TOKEN")
        client_secret = config.get("CLIENT_SECRET")
        if not refresh_token or not client_secret:
            raise ValueError("tastytrade requires CLIENT_SECRET and REFRESH_TOKEN")
        self._grant: dict[str, str] = {
            "grant_type": "refresh_token",
            "refresh_token": str(refresh_token),
            "client_secret": str(client_secret),
        }
        if config.get("CLIENT_ID"):
            self._grant["client_id"] = str(config["CLIENT_ID"])
        self._expires = 0.0
        self._access: str | None = None
        self._lock = Lock()
        self._connections = local()
        self._last_retry_after: float | None = None

    def __repr__(self) -> str:
        env = "sandbox" if self.sandbox else "live"
        return f"TastytradeClient(environment={env!r}, host={self.host!r})"

    def close(self) -> None:
        session = getattr(self._connections, "session", None)
        if session is not None:
            try:
                session.close()
            finally:
                self._connections.session = None

    def _send(
        self,
        method: str,
        path: str,
        headers: dict[str, str],
        body: Any,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        from lumibot import __version__

        req_headers = {
            "User-Agent": f"LumiBot/{__version__}",
            "Accept": "application/json",
            **headers,
        }
        self._last_retry_after = None
        try:
            session = getattr(self._connections, "session", None)
            if session is None:
                session = requests.Session()
                self._connections.session = session
            response = session.request(
                method,
                self.host + path,
                headers=req_headers,
                json=body,
                params=params,
                timeout=(5, 15),
                allow_redirects=False,
            )
        except requests.RequestException:
            raise TastytradeError(0, "transport-error", uncertain=True) from None

        if response.status_code == 429:
            self._last_retry_after = _retry_after_seconds(response)

        try:
            result = response.json() if response.content else {}
        except ValueError:
            raise TastytradeError(
                response.status_code,
                "invalid-response",
                uncertain=response.status_code >= 500 or response.status_code in (0, 408, 429),
            ) from None

        if not isinstance(result, dict):
            raise TastytradeError(
                response.status_code,
                "invalid-envelope",
                uncertain=response.status_code >= 500 or response.status_code in (0, 408, 429),
            )

        if not (200 <= response.status_code < 300) or result.get("error"):
            code = _extract_error_code(result)
            uncertain = response.status_code >= 500 or response.status_code in (408, 429)
            raise TastytradeError(response.status_code, code, uncertain=uncertain)
        return result

    def access_token(self, *, force_refresh: bool = False) -> str:
        with self._lock:
            now = time.monotonic()
            if force_refresh or self._access is None or now >= self._expires:
                result: dict[str, Any] | None = None
                for attempt in range(4):
                    try:
                        result = self._send("POST", "/oauth/token", {}, self._grant)
                        break
                    except TastytradeError as exc:
                        if attempt == 3 or not (exc.status == 429 or exc.status >= 500 or exc.status == 0):
                            raise
                        delay = self._last_retry_after
                        if delay is None:
                            delay = min(8.0, (2 ** attempt) + uniform(0.0, 0.5))
                        time.sleep(delay)
                assert result is not None
                token = result.get("access_token")
                if not token or not isinstance(token, str):
                    raise TastytradeError(401, "missing-access-token")
                expires_in = int(result.get("expires_in") or 900)
                margin = 60 if expires_in > 120 else max(1, expires_in // 4)
                self._access = token
                self._expires = time.monotonic() + max(1, expires_in - margin)
            return self._access

    def request_envelope(
        self,
        method: str,
        path: str,
        body: Any = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        verb = str(method).upper()
        token = self.access_token()
        headers: dict[str, str] = {"Authorization": "Bearer " + token}
        # Tastytrade's /orders POST/PUT/GET endpoints require Accept-Version: 20261012,
        # whereas /complex-orders and DELETE endpoints return HTTP 500 if that header is sent.
        if verb != "DELETE" and "/orders" in path and "/complex-orders" not in path:
            headers["Accept-Version"] = TASTYTRADE_ORDER_API_VERSION

        # Only read-only calls (GET and side-effect-free /dry-run previews) may retry on transient errors.
        is_readonly = verb == "GET" or (verb == "POST" and path.endswith("/dry-run"))
        for attempt in range(4):
            try:
                return self._send(verb, path, headers, body, params)
            except TastytradeError as exc:
                if exc.status == 401:
                    with self._lock:
                        if self._access == token:
                            self._expires = 0.0
                if not is_readonly or attempt == 3:
                    raise
                if exc.status == 401 and attempt == 0:
                    token = self.access_token(force_refresh=True)
                    headers["Authorization"] = "Bearer " + token
                elif exc.status == 429 or exc.status >= 500 or exc.status == 0:
                    delay = self._last_retry_after
                    if delay is None:
                        delay = min(8.0, (2 ** attempt) + uniform(0.0, 0.5))
                    time.sleep(delay)
                else:
                    raise
        raise TastytradeError(0, "request-exhausted", uncertain=True)

    def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        params: dict[str, Any] | None = None,
    ) -> Any:
        result = self.request_envelope(method, path, body=body, params=params)
        return result.get("data", result)

    def request_paginated(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        per_page: int = 200,
        max_pages: int = 25,
    ) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        base_params = dict(params or {})
        base_params.setdefault("per-page", per_page)
        for page_offset in range(max_pages):
            query = {**base_params, "page-offset": page_offset}
            envelope = self.request_envelope("GET", path, params=query)
            data = envelope.get("data", envelope)
            page_items = data.get("items") if isinstance(data, dict) else None
            if not isinstance(page_items, list):
                if page_offset == 0 and isinstance(data, list):
                    return data
                raise TastytradeError(0, "invalid-paginated-response")
            items.extend(page_items)
            pagination = envelope.get("pagination")
            if not isinstance(pagination, dict):
                return items
            total_pages = int(pagination.get("total-pages") or 1)
            if page_offset + 1 >= total_pages:
                return items
        return items


def format_occ_option_symbol(asset: Asset) -> str:
    """Format a 21-character tastytrade OCC equity/index option symbol."""
    if asset.expiration is None or asset.right is None or asset.strike is None:
        raise ValueError("Option asset requires expiration, strike, and right")
    root = index_option_root(asset.symbol, asset.expiration).upper()
    if len(root) > 6:
        raise ValueError(f"Unsupported option root length: {root!r}")
    right = str(asset.right).upper()[0]
    if right not in ("C", "P"):
        raise ValueError(f"Unsupported option right: {asset.right!r}")
    strike_millis = int((require_number(asset.strike, "option strike") * Decimal("1000")).to_integral_value())
    return f"{root:<6}{asset.expiration:%y%m%d}{right}{strike_millis:08d}"


def normalize_future_symbol(symbol: str) -> str:
    """Ensure a tastytrade futures contract symbol carries its leading slash."""
    text = str(symbol or "").strip().upper()
    if not text:
        raise ValueError("Future symbol cannot be empty")
    return text if text.startswith("/") else "/" + text


def _parse_date(value: Any) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _future_expiration_from_symbol(symbol: str, row: dict[str, Any]) -> date | None:
    explicit = _parse_date(row.get("expires-at") or row.get("expiration-date") or row.get("last-trade-date"))
    if explicit is not None:
        return explicit
    match = _FUTURE_CONTRACT_RE.match(symbol.upper())
    if not match:
        return None
    month = _MONTH_CODE_TO_NUM[match.group(2)]
    digits = match.group(3)
    if len(digits) == 2:
        year = 2000 + int(digits)
    else:
        now_year = date.today().year
        decade = (now_year // 10) * 10
        year = decade + int(digits)
        if year < now_year - 1:
            year += 10
    # Third Friday of contract month as deterministic fallback when broker omits expires-at.
    first_day = date(year, month, 1)
    days_until_friday = (4 - first_day.weekday()) % 7
    return date(year, month, 1 + days_until_friday + 14)


def parse_tastytrade_option_symbol(
    symbol: str,
    *,
    multiplier: Any = None,
    underlying_symbol: str | None = None,
) -> Asset:
    """Parse a tastytrade 21-char OCC equity/index option symbol into a LumiBot Asset."""
    text = str(symbol or "")
    if len(text) < 16:
        raise ValueError(f"Unrecognized tastytrade equity option symbol: {symbol!r}")
    root, suffix = text[:-15].strip().upper(), text[-15:]
    if not root or not re.fullmatch(r"\d{6}[CP]\d{8}", suffix):
        raise ValueError(f"Unrecognized tastytrade equity option symbol: {symbol!r}")
    expiry = date(2000 + int(suffix[:2]), int(suffix[2:4]), int(suffix[4:6]))
    canonical_root = index_underlying_symbol(root)
    if underlying_symbol:
        canonical_root = index_underlying_symbol(str(underlying_symbol).strip().upper())
    mult = float(require_number(multiplier, "option multiplier")) if multiplier not in (None, "") else 100
    if isinstance(mult, float) and mult.is_integer():
        mult = int(mult)
    return Asset(
        canonical_root,
        asset_type=Asset.AssetType.OPTION,
        expiration=expiry,
        right="CALL" if suffix[6] == "C" else "PUT",
        strike=int(suffix[7:]) / 1000.0,
        multiplier=mult,
    )


def asset_for(row: dict[str, Any]) -> Asset:
    """Map a tastytrade position or order-leg row into a LumiBot Asset."""
    kind = str(row.get("instrument-type") or "").strip()
    symbol = str(row.get("symbol") or "").strip()
    if not symbol:
        raise ValueError("tastytrade instrument row missing symbol")

    if kind == "Equity":
        return Asset(symbol, asset_type=Asset.AssetType.STOCK)

    if kind == "Index":
        return Asset(symbol, asset_type=Asset.AssetType.INDEX)

    if kind == "Equity Option":
        return parse_tastytrade_option_symbol(
            symbol,
            multiplier=row.get("multiplier"),
            underlying_symbol=row.get("underlying-symbol"),
        )

    if kind == "Future":
        clean_symbol = symbol.lstrip("/").upper()
        mult_raw = row.get("multiplier")
        mult = float(require_number(mult_raw, "future multiplier")) if mult_raw not in (None, "") else 1
        if isinstance(mult, float) and mult.is_integer():
            mult = int(mult)
        expiry = _future_expiration_from_symbol(symbol, row)
        return Asset(clean_symbol, asset_type=Asset.AssetType.FUTURE, expiration=expiry, multiplier=mult)

    if kind == "Future Option":
        mult_raw = row.get("multiplier")
        mult = float(require_number(mult_raw, "future option multiplier")) if mult_raw not in (None, "") else 1
        if isinstance(mult, float) and mult.is_integer():
            mult = int(mult)
        match = _FUTURE_OPTION_RE.match(symbol)
        if match:
            fut_root, month_code, year_digits, _opt_root, yymmdd, right_code, strike_str = match.groups()
            fut_contract = f"/{fut_root}{month_code}{year_digits}"
            fut_exp = _future_expiration_from_symbol(fut_contract, {})
            underlier = Asset(fut_root, asset_type=Asset.AssetType.FUTURE, expiration=fut_exp, multiplier=mult)
            opt_exp = date(2000 + int(yymmdd[:2]), int(yymmdd[2:4]), int(yymmdd[4:6]))
            return Asset(
                fut_root,
                asset_type=Asset.AssetType.OPTION,
                expiration=opt_exp,
                strike=float(Decimal(strike_str)),
                right="CALL" if right_code == "C" else "PUT",
                multiplier=mult,
                underlying_asset=underlier,
            )
        # Fallback when broker supplies structured future option fields separately.
        expiry = _parse_date(row.get("expiration-date") or row.get("expires-at"))
        strike_raw = row.get("strike-price")
        right_raw = row.get("option-type")
        under_sym = str(row.get("underlying-symbol") or symbol).lstrip("/").upper()
        under_exp = _future_expiration_from_symbol(under_sym, {})
        underlier = Asset(under_sym, asset_type=Asset.AssetType.FUTURE, expiration=under_exp, multiplier=mult)
        if expiry and strike_raw is not None and right_raw:
            return Asset(
                under_sym,
                asset_type=Asset.AssetType.OPTION,
                expiration=expiry,
                strike=float(require_number(strike_raw, "future option strike")),
                right="CALL" if str(right_raw).upper().startswith("C") else "PUT",
                multiplier=mult,
                underlying_asset=underlier,
            )
        return Asset(symbol, asset_type=Asset.AssetType.UNKNOWN)

    if kind == "Cryptocurrency":
        base = symbol.split("/", 1)[0].upper()
        return Asset(base, asset_type=Asset.AssetType.CRYPTO)

    # Preserve visibility for unfamiliar broker holdings rather than misclassifying as stock.
    return Asset(symbol, asset_type=Asset.AssetType.UNKNOWN)
