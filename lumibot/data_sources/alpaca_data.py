from __future__ import annotations

import math
import os
import ssl
import threading
import time

from lumibot._lazy_imports import LazyLogger, LazyModule, lazy_class

from .data_source import DataSource
from .exceptions import InvalidBars, UnsupportedAsset

logger = LazyLogger(__name__)


def index_option_root(symbol, expiration):
    """Lazy wrapper: keeps index_option_roots (datetime, typing) out of the startup import path."""
    from lumibot.tools.index_option_roots import index_option_root as _root

    return _root(symbol, expiration)
TYPE_CHECKING = False
dt = LazyModule("datetime")
pd = LazyModule("pandas")
Asset = lazy_class("lumibot.entities", "Asset")
CryptoHistoricalDataClient = None
OptionHistoricalDataClient = None
StockHistoricalDataClient = None
LUMIBOT_DEFAULT_QUOTE_ASSET_SYMBOL = "USD"
LUMIBOT_DEFAULT_QUOTE_ASSET_TYPE = "forex"

if TYPE_CHECKING:
    from lumibot.entities import Bars, Quote


# Default (connect_seconds, read_seconds) HTTP timeout for adapter-owned alpaca-py REST
# clients. alpaca-py leaves timeout=None by default, allowing half-open TLS sockets to
# stall on the OS TCP timeout (~15+ minutes) before raising SSLEOFError.
DEFAULT_ALPACA_HTTP_TIMEOUT = (10.0, 30.0)
DEFAULT_EVENT_CONTRACTS_DATA_BASE_URL = "https://data.alpaca.markets"
DEFAULT_EVENT_CONTRACT_EXCHANGE = "kalshi"
EVENT_CONTRACT_SYMBOLS_PER_REQUEST = 1000


def _resolve_alpaca_http_timeout():
    raw = os.environ.get("ALPACA_HTTP_TIMEOUT_SECONDS")
    if raw:
        try:
            parsed = float(raw)
            if math.isfinite(parsed) and parsed > 0:
                return (min(10.0, parsed), parsed)
        except ValueError:
            pass
    return DEFAULT_ALPACA_HTTP_TIMEOUT


def _apply_default_http_timeout(client, timeout=None) -> None:
    """Attach a default HTTP timeout to adapter-owned alpaca-py REST clients."""
    session = getattr(client, "_session", None)
    request_fn = getattr(session, "request", None)
    if not callable(request_fn) or getattr(request_fn, "_lumibot_timeout_wrapped", False):
        return
    resolved_timeout = timeout if timeout is not None else _resolve_alpaca_http_timeout()

    def _request_with_default_timeout(method, url, *args, **kwargs):
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = resolved_timeout
        return request_fn(method, url, *args, **kwargs)

    _request_with_default_timeout._lumibot_timeout_wrapped = True
    try:
        session.request = _request_with_default_timeout
    except Exception:
        pass


def _close_client_session(client) -> None:
    """Best-effort close of an adapter-owned alpaca-py requests.Session."""
    if client is None:
        return
    session = getattr(client, "_session", None)
    close_fn = getattr(session, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception:
            pass


class _ClientConstructionError(Exception):
    """Wraps a client-construction failure so batch bar handlers re-raise it."""


def _is_transient_transport_error(exc: BaseException) -> bool:
    """Return True for transient TLS/EOF/timeout/connection drops safe to retry on read-only data calls."""
    if isinstance(exc, _ClientConstructionError):
        return False
    transient_markers = (
        "ssleoferror",
        "unexpected_eof_while_reading",
        "eof occurred in violation of protocol",
        "remotedisconnected",
        "connection aborted",
        "connection reset by peer",
        "broken pipe",
        "read timed out",
        "connect timed out",
    )
    permanent_tls_markers = (
        "certificate verify failed",
        "cert_verify_failed",
        "hostname mismatch",
        "self signed certificate",
        "self-signed certificate",
        "wrong version number",
    )

    # Walk __cause__, __context__, urllib3 .reason, and exception .args so wrapped
    # TLS certificate errors are never mistaken for transient EOF drops.
    stack: list[BaseException] = [exc]
    visited: list[BaseException] = []
    seen: set[int] = set()
    while stack:
        cur = stack.pop()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        visited.append(cur)
        for attr in ("__cause__", "__context__", "reason"):
            nested = getattr(cur, attr, None)
            if isinstance(nested, BaseException) and id(nested) not in seen:
                stack.append(nested)
        for arg in getattr(cur, "args", ()):
            if isinstance(arg, BaseException) and id(arg) not in seen:
                stack.append(arg)

    for cur in visited:
        if isinstance(cur, ssl.SSLCertVerificationError):
            return False
        msg = str(cur).lower()
        if any(marker in msg for marker in permanent_tls_markers):
            return False

    for cur in visited:
        if isinstance(cur, (ssl.SSLEOFError, ConnectionResetError, BrokenPipeError, TimeoutError)):
            return True
        for base in type(cur).__mro__:
            base_name = f"{base.__module__}.{base.__name__}".lower()
            # requests.exceptions.SSLError subclasses ConnectionError; do not blindly
            # classify arbitrary SSLError subclasses as transient without an EOF/drop match.
            if "sslerror" in base_name:
                break
            if base_name in (
                "requests.exceptions.connectionerror",
                "requests.exceptions.chunkedencodingerror",
                "requests.exceptions.timeout",
                "urllib3.exceptions.protocolerror",
                "urllib3.exceptions.maxretryerror",
                "urllib3.exceptions.timeouterror",
            ):
                return True
        msg = str(cur).lower()
        if any(marker in msg for marker in transient_markers):
            return True
    return False


_is_transient_option_transport_error = _is_transient_transport_error


def _shared_alpaca_bars(client, request, method):
    from lumibot.tools.alpaca_history import fetch_alpaca_bars

    return fetch_alpaca_bars(client, request, method)


def _is_new_york_timezone(tzinfo) -> bool:
    return (getattr(tzinfo, "zone", None) or getattr(tzinfo, "key", None) or str(tzinfo)) == "America/New_York"


def _regular_market_hours_mask(index):
    return ((index.hour > 9) | ((index.hour == 9) & (index.minute >= 30))) & (index.hour < 16)


def _date_n_trading_days_from_date(*args, **kwargs):
    from lumibot.tools.helpers import date_n_trading_days_from_date

    return date_n_trading_days_from_date(*args, **kwargs)


def _parse_alpaca_timestep_value(timestep):
    from lumibot.tools.helpers import canonicalize_timestep

    # Shared alias normalizer covers 5Min/5T/1Day/etc. Keep this thin wrapper
    # so Alpaca forward and reverse paths stay on the same contract as every
    # other broker data source.
    return canonicalize_timestep(timestep)


# Alpaca serves Hour bars with an amount of 1 through 23.
_ALPACA_MAX_HOUR_AMOUNT = 23


def _alpaca_hour_amount(timestep):
    """Return N when ``timestep`` is an N-hour interval Alpaca serves natively, else None.

    Minute forms that are whole hours (``60min``) count as hours, because Alpaca
    only accepts minute amounts below 60.
    """
    from lumibot.tools.helpers import parse_canonical_timestep

    parsed = parse_canonical_timestep(timestep)
    if parsed is None:
        return None
    quantity, unit = parsed
    if unit == "minute" and quantity >= 60 and quantity % 60 == 0:
        quantity, unit = quantity // 60, "hour"
    if unit == "hour" and 1 <= quantity <= _ALPACA_MAX_HOUR_AMOUNT:
        return quantity
    return None


def _intraday_bar_minutes(timestep):
    """Minutes covered by one minute- or hour-based bar; None for any other unit."""
    from lumibot.tools.helpers import parse_canonical_timestep

    parsed = parse_canonical_timestep(timestep)
    if parsed is None:
        return None
    quantity, unit = parsed
    if unit == "minute":
        return quantity
    if unit == "hour":
        return quantity * 60
    return None


def _history_days_needed(timestep, length, buffer_days):
    """Trading days of history to request for ``length`` intraday bars.

    Sized from 390 regular-session minutes per trading day, which covers stock
    sessions and over-covers 24/7 crypto (extra rows are trimmed afterwards).
    """
    bar_minutes = _intraday_bar_minutes(timestep) or 1
    return (length * bar_minutes // 390) + buffer_days


def _drop_incomplete_bars(df, timestep, now):
    """Remove the bar that has not closed yet as of ``now``.

    One-minute and daily behavior is unchanged. Multi-minute, hourly, weekly,
    and monthly bars keep every bar whose closing period boundary is <= ``now``.
    """
    if timestep == "minute":
        current_minute = now.replace(second=0, microsecond=0)
        return df[df.index < current_minute]
    bar_minutes = _intraday_bar_minutes(timestep)
    if bar_minutes is not None and bar_minutes > 1:
        return df[df.index + pd.Timedelta(minutes=bar_minutes) <= now]
    from lumibot.tools.helpers import parse_timestep_qty_and_unit

    try:
        qty, unit = parse_timestep_qty_and_unit(timestep or "day")
    except Exception:
        qty, unit = 1, "day"
    if unit == "week":
        return df[df.index + pd.Timedelta(weeks=int(qty)) <= now]
    if unit == "month":
        offset = pd.DateOffset(months=int(qty))
        keep_mask = [ts + offset <= now for ts in df.index]
        return df[keep_mask]
    current_date = now.date()
    return df[df.index.date < current_date]


class AlpacaData(DataSource):
    SOURCE = "ALPACA"
    MIN_TIMESTEP = "minute"
    TIMESTEP_MAPPING = [
        {
            "timestep": "minute",
            "representations": ["minute"],
        },
        {
            "timestep": "5 minutes",
            "representations": ["5 minutes", "5min", "5m", "5t", "5Min", "5T"],
        },
        {
            "timestep": "10 minutes",
            "representations": ["10 minutes", "10min", "10m", "10t"],
        },
        {
            "timestep": "15 minutes",
            "representations": ["15 minutes", "15min", "15m", "15t", "15Min"],
        },
        {
            "timestep": "30 minutes",
            "representations": ["30 minutes", "30min", "30m", "30t"],
        },
        {
            "timestep": "hour",
            "representations": ["hour", "1 hour"],
        },
        {
            "timestep": "1 hour",
            "representations": ["1 hour", "hour", "1h"],
        },
        {
            "timestep": "2 hours",
            "representations": ["2 hours", "2h"],
        },
        {
            "timestep": "4 hours",
            "representations": ["4 hours", "4h"],
        },
        {
            "timestep": "day",
            "representations": ["day"],
        },
    ]
    LUMIBOT_DEFAULT_QUOTE_ASSET = None

    @classmethod
    def _default_quote_asset(cls):
        if cls.LUMIBOT_DEFAULT_QUOTE_ASSET is None:
            cls.LUMIBOT_DEFAULT_QUOTE_ASSET = Asset(
                LUMIBOT_DEFAULT_QUOTE_ASSET_SYMBOL,
                LUMIBOT_DEFAULT_QUOTE_ASSET_TYPE,
            )
        return cls.LUMIBOT_DEFAULT_QUOTE_ASSET

    """Common base class for data_sources/alpaca and brokers/alpaca"""

    @staticmethod
    def _format_datetime(dt):
        return pd.Timestamp(dt).isoformat()

    def _parse_source_timestep(self, timestep, reverse=False):
        parsed = _parse_alpaca_timestep_value(timestep)
        lookup_key = parsed if parsed is not None else timestep
        hour_amount = _alpaca_hour_amount(timestep) if reverse else None
        if hour_amount is not None:
            lookup_key = "hour" if hour_amount == 1 else f"{hour_amount} hours"

        if not reverse:
            if parsed is not None:
                return parsed
            return super()._parse_source_timestep(timestep, reverse=False)

        from alpaca.data.timeframe import TimeFrame, TimeFrameUnit

        mapping = {
            "minute": TimeFrame.Minute,
            "5 minutes": TimeFrame(5, TimeFrameUnit.Minute),
            "10 minutes": TimeFrame(10, TimeFrameUnit.Minute),
            "15 minutes": TimeFrame(15, TimeFrameUnit.Minute),
            "30 minutes": TimeFrame(30, TimeFrameUnit.Minute),
            "hour": TimeFrame.Hour,
            "1 hour": TimeFrame.Hour,
            "2 hours": TimeFrame(2, TimeFrameUnit.Hour),
            "4 hours": TimeFrame(4, TimeFrameUnit.Hour),
            "day": TimeFrame.Day,
        }
        # Dynamically accept any canonical "N minutes/hours/seconds/days" form.
        if isinstance(lookup_key, str) and lookup_key not in mapping:
            from lumibot.tools.helpers import parse_canonical_timestep

            quantity_unit = parse_canonical_timestep(lookup_key)
            if quantity_unit is not None:
                quantity, unit = quantity_unit
                if unit == "second" and hasattr(TimeFrameUnit, "Second"):
                    mapping[lookup_key] = TimeFrame(quantity, TimeFrameUnit.Second)
                elif unit == "minute":
                    mapping[lookup_key] = (
                        TimeFrame.Minute
                        if quantity == 1
                        else TimeFrame(quantity, TimeFrameUnit.Minute)
                    )
                elif unit == "hour":
                    mapping[lookup_key] = (
                        TimeFrame.Hour
                        if quantity == 1
                        else TimeFrame(quantity, TimeFrameUnit.Hour)
                    )
                elif unit == "day":
                    if quantity == 1:
                        mapping[lookup_key] = TimeFrame.Day

        mapped = mapping.get(lookup_key)
        if mapped is not None:
            return mapped
        if timestep in mapping:
            return mapping[timestep]
        return super()._parse_source_timestep(lookup_key, reverse=True)

    def supports_native_timestep(self, timestep, include_after_hours=True) -> bool:
        """Return whether Alpaca can serve ``timestep`` bars directly.

        Hourly intervals (1 to 23 hours) are downloaded as hourly bars instead of
        sixty times as many minute bars. Regular-session-only requests keep the
        minute path, because Alpaca's hourly bars include extended hours.
        """
        if not include_after_hours:
            return False
        return _alpaca_hour_amount(timestep) is not None

    def _handle_auth_error(self, e, operation="data request"):
        """
        Handle authentication errors with helpful error messages.
        This will mark the strategy as failed to stop execution.
        """
        error_message = str(e).lower()
        # Only treat specific authentication-related errors as auth failures
        is_auth_error = (
            "unauthorized" in error_message or 
            "401" in error_message or
            "403" in error_message or
            "invalid credentials" in error_message or
            "authentication failed" in error_message or
            "invalid api key" in error_message or
            "invalid token" in error_message
        )
        
        if is_auth_error:
            auth_method = "OAuth token" if self.oauth_token else "API key/secret"
            error_msg = (
                f"❌ ALPACA AUTHENTICATION ERROR: Your {auth_method} appears to be invalid or expired during {operation}.\n\n"
                f"🔧 To fix this:\n"
            )
            if self.oauth_token:
                error_msg += (
                    f"1. Check that your ALPACA_OAUTH_TOKEN environment variable is set correctly\n"
                    f"2. Verify your OAuth token is valid and not expired\n"
                    f"3. **MOST LIKELY**: Your OAuth token lacks MARKET DATA permissions\n"
                    f"   - OAuth tokens need separate scopes for trading vs market data\n"
                    f"   - Re-authorize through your application with market data permissions\n"
                    f"4. Alternative: Use API key/secret instead by setting ALPACA_API_KEY and ALPACA_API_SECRET\n"
                    f"5. For paper trading, ensure your OAuth token has paper trading permissions\n\n"
                    f"📋 Paper trading: {getattr(self, 'is_paper', 'Unknown')}\n"
                    f"💡 Note: Trading operations may work while market data fails due to different OAuth scopes\n\n"
                )
            else:
                error_msg += (
                    "1. Check that your ALPACA_API_KEY and ALPACA_API_SECRET environment variables are set correctly\n"
                    "2. Verify your API credentials are valid\n"
                    "3. Check that your account has proper data permissions\n\n"
                )
            error_msg += f"💀 STOPPING STRATEGY EXECUTION\n\nProvider error type: {type(e).__name__}"
            logger.error(error_msg)

            # Mark the data source as failed to stop further requests
            self._auth_failed = True

            # Raise a regular exception that will be caught by the strategy
            raise ValueError(f"Authentication failed: {auth_method} is invalid or expired. {error_msg}") from None
        else:
            # For non-auth errors, log the error but don't mark as auth failed
            logger.warning(f"Non-authentication error during {operation}: {e}")
            # Re-raise the original exception for other errors
            raise e

    _CLIENT_SLOTS = {
        "stock": (0, "_stock_client"),
        "crypto": (1, "_crypto_client"),
        "option": (2, "_option_client"),
    }

    def _has_injected_client(self, client_kind: str) -> bool:
        slot_idx, _ = self._CLIENT_SLOTS[client_kind]
        provided_clients = getattr(self, "_provided_clients", None)
        return (
            isinstance(provided_clients, tuple)
            and len(provided_clients) > slot_idx
            and provided_clients[slot_idx] is not None
        )

    def _use_worker_thread_client(self, client_kind: str) -> bool:
        if self._has_injected_client(client_kind):
            return False
        owner_tid = getattr(self, "_client_owner_thread_id", None)
        if owner_tid is None or threading.get_ident() == owner_tid:
            return False
        _, attr_name = self._CLIENT_SLOTS[client_kind]
        owner_client = getattr(self, attr_name, None)
        adapter_created = getattr(self, "_adapter_created_clients", None)
        # Respect caller/test monkeypatches assigned directly to self._<kind>_client.
        if owner_client is not None and (
            not isinstance(adapter_created, dict) or adapter_created.get(client_kind) is not owner_client
        ):
            return False
        return True

    def _track_worker_client(self, client) -> None:
        lock = getattr(self, "_worker_clients_lock", None)
        registry = getattr(self, "_worker_adapter_clients", None)
        if lock is None or registry is None:
            return
        with lock:
            registry.add(client)

    def _untrack_worker_client(self, client) -> None:
        lock = getattr(self, "_worker_clients_lock", None)
        registry = getattr(self, "_worker_adapter_clients", None)
        if lock is None or registry is None:
            return
        with lock:
            registry.discard(client)

    def _get_or_create_client(self, client_kind: str, create_fn):
        _, attr_name = self._CLIENT_SLOTS[client_kind]
        if self._use_worker_thread_client(client_kind):
            local_store = getattr(self, "_thread_local_clients", None)
            if local_store is None:
                local_store = threading.local()
                self._thread_local_clients = local_store
            cache = getattr(local_store, "clients", None)
            if cache is None:
                cache = {}
                local_store.clients = cache
            generation = getattr(self, "_client_generation", 0)
            entry = cache.get(client_kind)
            if entry is not None and entry[0] == generation and entry[1] is not None:
                return entry[1]
            if entry is not None and entry[1] is not None:
                self._untrack_worker_client(entry[1])
                _close_client_session(entry[1])
            client = create_fn()
            _apply_default_http_timeout(client)
            cache[client_kind] = (generation, client)
            self._track_worker_client(client)
            return client

        client = getattr(self, attr_name, None)
        if client is None:
            client = create_fn()
            _apply_default_http_timeout(client)
            adapter_created = getattr(self, "_adapter_created_clients", None)
            if not isinstance(adapter_created, dict):
                adapter_created = {}
                self._adapter_created_clients = adapter_created
            # Register adapter ownership before publishing to the owner slot so worker
            # threads never mistake a freshly constructed client for a caller override.
            adapter_created[client_kind] = client
            setattr(self, attr_name, client)
        return client

    def _reset_adapter_client(self, client_kind: str) -> None:
        if self._has_injected_client(client_kind):
            return
        if self._use_worker_thread_client(client_kind):
            local_store = getattr(self, "_thread_local_clients", None)
            cache = getattr(local_store, "clients", None) if local_store is not None else None
            if isinstance(cache, dict):
                entry = cache.pop(client_kind, None)
                if entry is not None:
                    self._untrack_worker_client(entry[1])
                    _close_client_session(entry[1])
            return
        _, attr_name = self._CLIENT_SLOTS[client_kind]
        old_client = getattr(self, attr_name, None)
        adapter_created = getattr(self, "_adapter_created_clients", None)
        if old_client is not None and (
            not isinstance(adapter_created, dict) or adapter_created.get(client_kind) is not old_client
        ):
            return
        _close_client_session(old_client)
        setattr(self, attr_name, None)
        if isinstance(adapter_created, dict):
            adapter_created.pop(client_kind, None)

    def _clear_adapter_clients_for_reauth(self) -> None:
        adapter_created = getattr(self, "_adapter_created_clients", None)
        if isinstance(adapter_created, dict):
            for client in list(adapter_created.values()):
                _close_client_session(client)
            adapter_created.clear()
        lock = getattr(self, "_worker_clients_lock", None)
        registry = getattr(self, "_worker_adapter_clients", None)
        worker_clients = []
        if lock is not None and registry is not None:
            with lock:
                worker_clients = list(registry)
                registry.clear()
        for client in worker_clients:
            _close_client_session(client)
        self._stock_client, self._crypto_client, self._option_client = self._provided_clients
        self._client_generation = getattr(self, "_client_generation", 0) + 1
        self._close_adapter_event_contract_session()

    def _close_adapter_event_contract_session(self) -> None:
        if getattr(self, "_event_contract_session_owned", False):
            session = getattr(self, "_event_contract_session", None)
            if session is not None:
                close_fn = getattr(session, "close", None)
                if callable(close_fn):
                    try:
                        close_fn()
                    except Exception:
                        pass
            self._event_contract_session = None
            self._event_contract_session_owned = False

    def shutdown(self):
        super().shutdown()
        self._clear_adapter_clients_for_reauth()

    def _get_stock_client(self):
        """Lazily initialize and return the stock client (thread-isolated on worker threads)."""
        try:
            def _build_stock_client():
                client_cls = StockHistoricalDataClient
                if client_cls is None:
                    from alpaca.data.historical import StockHistoricalDataClient as client_cls
                if self.oauth_token:
                    return client_cls(oauth_token=self.oauth_token)
                return client_cls(self.api_key, self.api_secret)

            return self._get_or_create_client("stock", _build_stock_client)
        except Exception as e:
            error_message = str(e).lower()
            if any(auth_keyword in error_message for auth_keyword in [
                "unauthorized", "401", "403", "invalid credentials",
                "authentication failed", "invalid api key", "invalid token"
            ]):
                self._handle_auth_error(e, "stock client initialization")
            else:
                logger.warning(f"Error initializing stock client (will retry): {e}")
                raise e

    def _get_crypto_client(self):
        """Lazily initialize and return the crypto client (thread-isolated on worker threads)."""
        try:
            def _build_crypto_client():
                client_cls = CryptoHistoricalDataClient
                if client_cls is None:
                    from alpaca.data.historical import CryptoHistoricalDataClient as client_cls
                if self.oauth_token:
                    return client_cls(oauth_token=self.oauth_token)
                return client_cls(self.api_key, self.api_secret)

            return self._get_or_create_client("crypto", _build_crypto_client)
        except Exception as e:
            error_message = str(e).lower()
            if any(auth_keyword in error_message for auth_keyword in [
                "unauthorized", "401", "403", "invalid credentials",
                "authentication failed", "invalid api key", "invalid token"
            ]):
                self._handle_auth_error(e, "crypto client initialization")
            else:
                logger.warning(f"Error initializing crypto client (will retry): {e}")
                raise e

    def _call_client_with_retry(
        self,
        client_kind: str,
        operation_name: str,
        call_fn,
        *,
        max_attempts: int = 3,
        base_delay: float = 0.25,
        reset_client: bool = True,
    ):
        """Retry read-only Alpaca market-data calls on transient TLS/timeout/connection EOF errors."""
        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                return call_fn()
            except Exception as exc:
                last_exc = exc
                if attempt >= max_attempts or not _is_transient_transport_error(exc):
                    raise
                logger.warning(
                    f"Transient Alpaca {client_kind} transport error during {operation_name} "
                    f"(attempt {attempt}/{max_attempts}); resetting client and retrying: {exc}"
                )
                if reset_client:
                    self._reset_adapter_client(client_kind)
                time.sleep(base_delay * (2 ** (attempt - 1)))
        raise last_exc  # pragma: no cover

    def _call_option_client_with_retry(
        self,
        operation_name: str,
        call_fn,
        *,
        max_attempts: int = 3,
        base_delay: float = 0.25,
        reset_client: bool = True,
    ):
        """Retry read-only Alpaca option snapshot/chain calls on transient TLS/connection EOF errors."""
        return self._call_client_with_retry(
            "option",
            operation_name,
            call_fn,
            max_attempts=max_attempts,
            base_delay=base_delay,
            reset_client=reset_client,
        )

    def _get_option_client(self):
        """Lazily initialize and return the option client (thread-isolated on worker threads)."""
        try:
            def _build_option_client():
                client_cls = OptionHistoricalDataClient
                if client_cls is None:
                    from alpaca.data.historical import OptionHistoricalDataClient as client_cls
                if self.oauth_token:
                    return client_cls(oauth_token=self.oauth_token)
                return client_cls(self.api_key, self.api_secret)

            return self._get_or_create_client("option", _build_option_client)
        except Exception as e:
            logger.error(f"Error initializing option client: {e}")
            error_message = str(e).lower()
            if any(auth_keyword in error_message for auth_keyword in [
                "unauthorized", "401", "403", "invalid credentials",
                "authentication failed", "invalid api key", "invalid token"
            ]):
                self._handle_auth_error(e, "option client initialization")
            else:
                raise e

    def __init__(
            self,
            config: dict,
            max_workers: int = 20,
            chunk_size: int = 100,
            delay: Optional[int] = None,
            tzinfo: Optional[pytz.timezone] = None,
            remove_incomplete_current_bar: bool = False,
            stock_client=None,
            crypto_client=None,
            option_client=None,
            **kwargs
    ) -> None:
        """
        Initializes the Alpaca Data Source.

        Parameters:
        - config (dict): Configuration containing API keys or OAuth authentication.
        - stock_client, crypto_client, option_client: Optional caller-owned clients
          implementing the respective Alpaca historical-data SDK interfaces. Each
          supplied client owns its authentication and survives authentication reset.
          Other product clients are created lazily from config when requested.
          Config may also provide STOCK_CLIENT, CRYPTO_CLIENT and OPTION_CLIENT;
          explicit keyword arguments take precedence over these values.
        - max_workers (int, optional): The maximum number of workers for parallel processing. Default is 20.
        - chunk_size (int, optional): The size of chunks for batch requests. Default is 100.
        - delay (Optional[int], optional): A delay parameter to control how many minutes to delay non-crypto data for. 
          Alpaca limits you to 15-min delayed non-crypto data unless you're on a paid data plan. 
          If not specified, uses DATA_SOURCE_DELAY environment variable or defaults to 16.
        - tzinfo (Optional[pytz.timezone], optional): The timezone used for historical data endpoints. Datetimes in 
          dataframes are adjusted to this timezone. Useful for setting UTC for crypto. Default is None.
        - remove_incomplete_current_bar (bool, optional): Default False.
          Whether to remove the incomplete current bar from the data.
          Alpaca includes incomplete bars for the current bar (ie: it gives you a daily bar for the current day even if
          the day isn't over yet). Some Lumibot users night not expect that, so this option will remove the incomplete
          bar from the data.
        **kwargs: Additional keyword arguments, such as:
                - auto_adjust (bool): if false, data is raw. If true, data is split and dividend automatically adjusted.
                Default is True.

        Returns:
        - None
        """
        # If delay is None, the parent class will use the environment variable or default to 0
        # For Alpaca, we want to default to 16 if neither delay nor environment variable is specified
        if delay is None and os.environ.get("DATA_SOURCE_DELAY") is None:
            delay = 16

        super().__init__(delay=delay, tzinfo=tzinfo)

        self.name = "alpaca"
        self.max_workers = min(max_workers, 200)
        self._remove_incomplete_current_bar = remove_incomplete_current_bar
        self._auto_adjust: bool = kwargs.get('auto_adjust', True)

        # When requesting data for assets for example,
        # if there is too many assets, the best thing to do would
        # be to split it into chunks and request data for each chunk
        self.chunk_size = min(chunk_size, 100)

        # Connection to alpaca REST API
        self.config = config

        # Initialize these to none so they will be lazily created and kept around
        # for better performance.
        def configured_client(supplied, name):
            if supplied is not None:
                return supplied
            return config.get(name) if isinstance(config, dict) else getattr(config, name, None)

        self._provided_clients = (
            configured_client(stock_client, "STOCK_CLIENT"),
            configured_client(crypto_client, "CRYPTO_CLIENT"),
            configured_client(option_client, "OPTION_CLIENT"),
        )
        self._stock_client, self._crypto_client, self._option_client = self._provided_clients
        self._client_owner_thread_id = threading.get_ident()
        self._thread_local_clients = threading.local()
        self._client_generation = 0
        self._adapter_created_clients = {}
        self._worker_clients_lock = threading.Lock()
        self._worker_adapter_clients = set()
        self._event_contract_session = None
        self._event_contract_session_owned = False
        self._event_contract_session_lock = threading.Lock()
        self._event_contract_series_cache = {}
        self._event_contract_series_cache_ttl = 300.0
        self._event_contract_base_url = self._resolve_event_contracts_base_url(config)

        # Initialize authentication credentials
        self.api_key = None
        self.api_secret = None
        self.oauth_token = None
        self._auth_failed = False  # Flag to track authentication failures

        # Check for API key/secret first (prefer API keys over OAuth tokens)
        if isinstance(config, dict) and "API_KEY" in config and config["API_KEY"]:
            self.api_key = config["API_KEY"]
            if "API_SECRET" in config and config["API_SECRET"]:
                self.api_secret = config["API_SECRET"]
            else:
                raise ValueError("API_SECRET not found in config when API_KEY is provided")
        elif hasattr(config, "API_KEY") and config.API_KEY:
            self.api_key = config.API_KEY
            if hasattr(config, "API_SECRET") and config.API_SECRET:
                self.api_secret = config.API_SECRET
            else:
                raise ValueError("API_SECRET not found in config when API_KEY is provided")
        # If no API key/secret, check for OAuth token
        elif isinstance(config, dict) and "OAUTH_TOKEN" in config and config["OAUTH_TOKEN"]:
            self.oauth_token = config["OAUTH_TOKEN"]
        elif hasattr(config, "OAUTH_TOKEN") and config.OAUTH_TOKEN:
            self.oauth_token = config.OAUTH_TOKEN
        elif all(client is None for client in self._provided_clients):
            raise ValueError("Either OAuth token or API key/secret must be provided for Alpaca authentication")

        # If an ENDPOINT is provided, warn the user that it is not used anymore
        # Instead they should use the "PAPER" parameter, which is boolean
        if isinstance(config, dict) and "ENDPOINT" in config:
            logger.warning(
                """The ENDPOINT parameter is not used anymore for AlpacaData, please use the PAPER parameter instead.
                The 'PAPER' parameter is boolean, and defaults to True.
                The ENDPOINT parameter will be removed in a future version of lumibot."""
            )

        # Get the PAPER parameter, which defaults to True
        if isinstance(config, dict) and "PAPER" in config:
            self.is_paper = config["PAPER"]
        elif hasattr(config, "PAPER"):
            self.is_paper = config.PAPER
        else:
            self.is_paper = True

        if isinstance(config, dict) and "VERSION" in config:
            self.version = config["VERSION"]
        elif hasattr(config, "VERSION"):
            self.version = config.VERSION
        else:
            self.version = "v2"

    def reset_auth_failure(self):
        """
        Reset the authentication failure state and clear cached clients.
        This allows the data source to retry authentication after a failure.
        """
        self._auth_failed = False
        self._clear_adapter_clients_for_reauth()
        logger.info("Authentication failure state has been reset - will retry API calls")

    def _sanitize_base_and_quote_asset(self, base_asset, quote_asset) -> tuple[Asset, Asset]:
        from lumibot.tools.alpaca_helpers import sanitize_base_and_quote_asset

        asset, quote = sanitize_base_and_quote_asset(base_asset, quote_asset)
        self._validate_market_data_asset(asset)
        return asset, quote

    @staticmethod
    def _validate_market_data_asset(asset: Asset) -> None:
        if asset.asset_type not in {
            Asset.AssetType.STOCK,
            Asset.AssetType.OPTION,
            Asset.AssetType.CRYPTO,
            Asset.AssetType.PREDICTION_CONTRACT,
        }:
            raise UnsupportedAsset(
                f"Alpaca market data is unavailable for asset type {asset.asset_type} ({asset.symbol})"
            )

    @staticmethod
    def _resolve_event_contracts_base_url(config) -> str:
        from urllib.parse import urlparse

        raw_url = None
        if isinstance(config, dict):
            raw_url = config.get("EVENT_CONTRACTS_DATA_BASE_URL") or config.get("DATA_BASE_URL")
        else:
            raw_url = getattr(config, "EVENT_CONTRACTS_DATA_BASE_URL", None) or getattr(config, "DATA_BASE_URL", None)
        if not raw_url:
            return DEFAULT_EVENT_CONTRACTS_DATA_BASE_URL
        base = str(raw_url).strip().rstrip("/")
        parsed = urlparse(base)
        if parsed.scheme.lower() != "https" or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError("Alpaca event contracts data base URL must be a valid HTTPS origin without credentials.")
        return base

    @staticmethod
    def _validate_prediction_contract_outcome(asset: Asset) -> str:
        outcome = getattr(asset, "outcome", None)
        normalized = str(outcome).strip().lower() if outcome is not None else ""
        if normalized not in ("yes", "no"):
            raise ValueError(
                f"Alpaca prediction contracts require an explicit Asset outcome='yes' or outcome='no' ({asset.symbol})."
            )
        return normalized

    def _event_contract_auth_headers(self) -> dict[str, str]:
        if getattr(self, "api_key", None) and getattr(self, "api_secret", None):
            return {
                "APCA-API-KEY-ID": self.api_key,
                "APCA-API-SECRET-KEY": self.api_secret,
            }
        if getattr(self, "oauth_token", None):
            return {"Authorization": f"Bearer {self.oauth_token}"}
        for client in getattr(self, "_provided_clients", ()):
            if client is None:
                continue
            auth_fn = getattr(client, "_get_auth_headers", None)
            if callable(auth_fn):
                headers = auth_fn()
                if isinstance(headers, dict) and headers:
                    return dict(headers)
        raise ValueError("Either OAuth token or API key/secret must be provided for Alpaca event contract data")

    def _get_event_contract_session(self):
        session = getattr(self, "_event_contract_session", None)
        if session is not None:
            return session
        lock = getattr(self, "_event_contract_session_lock", None)
        if lock is None:
            lock = threading.Lock()
            self._event_contract_session_lock = lock
        with lock:
            session = getattr(self, "_event_contract_session", None)
            if session is None:
                import requests

                session = requests.Session()
                self._event_contract_session = session
                self._event_contract_session_owned = True
            return session

    def _event_contract_request(
        self,
        path: str,
        params: dict | None = None,
        *,
        operation: str = "event contract request",
        max_attempts: int = 3,
        base_delay: float = 0.25,
    ) -> dict:
        if not path.startswith("/"):
            raise ValueError(f"Event contract API path must start with '/': {path!r}")
        if getattr(self, "_auth_failed", False):
            self._auth_failed = False
            self._clear_adapter_clients_for_reauth()

        base_url = getattr(self, "_event_contract_base_url", DEFAULT_EVENT_CONTRACTS_DATA_BASE_URL)
        url = f"{base_url}/v1/event_contracts{path}"
        headers = {"Accept": "application/json", **self._event_contract_auth_headers()}
        clean_params = {k: v for k, v in (params or {}).items() if v is not None}
        timeout = _resolve_alpaca_http_timeout()

        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            session = self._get_event_contract_session()
            try:
                resp = session.request(
                    "GET",
                    url,
                    params=clean_params,
                    headers=headers,
                    timeout=timeout,
                    allow_redirects=False,
                )
            except Exception as exc:
                last_exc = exc
                if attempt >= max_attempts or not _is_transient_transport_error(exc):
                    raise
                logger.warning(
                    f"Transient Alpaca event contract transport error during {operation} "
                    f"(attempt {attempt}/{max_attempts}); retrying: {exc}"
                )
                self._close_adapter_event_contract_session()
                time.sleep(base_delay * (2 ** (attempt - 1)))
                continue

            status_code = getattr(resp, "status_code", 200)
            if 300 <= status_code < 400:
                raise ValueError(
                    f"Unexpected HTTP {status_code} redirect from Alpaca event contract API during {operation}"
                )
            if status_code in (401, 403):
                self._handle_auth_error(ValueError(f"{status_code} unauthorized"), operation)
            if status_code == 429 and attempt < max_attempts:
                time.sleep(base_delay * (2 ** (attempt - 1)))
                continue
            if status_code >= 500 and attempt < max_attempts:
                time.sleep(base_delay * (2 ** (attempt - 1)))
                continue
            resp.raise_for_status()
            payload = resp.json()
            if not isinstance(payload, dict):
                raise ValueError(f"Alpaca event contract endpoint {path} returned unexpected JSON type")
            return payload
        raise last_exc  # pragma: no cover

    @staticmethod
    def _join_csv(value) -> str | None:
        if value is None:
            return None
        if isinstance(value, str):
            stripped = value.strip()
            return stripped or None
        if isinstance(value, (list, tuple, set)):
            items = [str(item).strip() for item in value if str(item).strip()]
            return ",".join(items) if items else None
        return str(value).strip() or None

    @staticmethod
    def _format_event_contract_ts(value) -> str:
        if isinstance(value, str):
            return value.strip()
        ts = pd.Timestamp(value)
        ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        return ts.isoformat().replace("+00:00", "Z")

    @staticmethod
    def _format_event_contract_timeframe(timestep: str) -> str:
        from lumibot.tools.helpers import parse_timestep_qty_and_unit

        qty, unit = parse_timestep_qty_and_unit(timestep or "minute")
        if qty <= 0 or int(qty) != qty:
            raise ValueError(f"Unsupported event contract timestep: {timestep!r}")
        qty_int = int(qty)
        if unit == "minute":
            if qty_int >= 60 and qty_int % 60 == 0:
                hours = qty_int // 60
                if 1 <= hours <= 23:
                    return f"{hours}Hour"
                if hours == 24:
                    return "1Day"
            if 1 <= qty_int <= 59:
                return f"{qty_int}Min"
        elif unit == "hour":
            if 1 <= qty_int <= 23:
                return f"{qty_int}Hour"
            if qty_int == 24:
                return "1Day"
        elif unit == "day" and qty_int == 1:
            return "1Day"
        elif unit == "week" and qty_int == 1:
            return "1Week"
        elif unit == "month" and qty_int in (1, 2, 3, 4, 6, 12):
            return f"{qty_int}Month"
        raise ValueError(f"Unsupported Alpaca event contract timeframe: {timestep!r}")

    @staticmethod
    def _parse_event_contract_price(raw_value):
        from decimal import Decimal

        if raw_value is None or raw_value == "":
            return None
        dec = Decimal(str(raw_value))
        if not dec.is_finite() or dec <= 0:
            return None
        return dec

    @staticmethod
    def _parse_event_contract_size(raw_value) -> float | None:
        from decimal import Decimal

        if raw_value is None or raw_value == "":
            return None
        dec = Decimal(str(raw_value))
        if not dec.is_finite() or dec <= 0:
            return None
        return float(dec)

    @classmethod
    def _event_contract_quote_from_raw(
        cls,
        asset: Asset,
        raw_quote: dict | None,
        *,
        exchange: str = DEFAULT_EVENT_CONTRACT_EXCHANGE,
    ):
        from decimal import Decimal
        from lumibot.entities import Quote

        outcome = cls._validate_prediction_contract_outcome(asset)
        if not isinstance(raw_quote, dict):
            return Quote(
                asset=asset,
                price=None,
                bid=None,
                ask=None,
                raw_data={"exchange": exchange, "symbol": asset.symbol, "outcome": outcome, "original_response": None},
            )

        if outcome == "yes":
            bid_dec = cls._parse_event_contract_price(raw_quote.get("ybp"))
            bid_size = cls._parse_event_contract_size(raw_quote.get("ybs")) if bid_dec is not None else None
            if "yap" in raw_quote:
                ask_dec = cls._parse_event_contract_price(raw_quote.get("yap"))
                ask_size = cls._parse_event_contract_size(raw_quote.get("yas")) if ask_dec is not None else None
            else:
                comp = cls._parse_event_contract_price(raw_quote.get("nbp"))
                ask_dec = (Decimal("1") - comp) if comp is not None and comp < Decimal("1") else None
                ask_size = cls._parse_event_contract_size(raw_quote.get("nbs")) if ask_dec is not None else None
        else:
            if "nbp" in raw_quote:
                bid_dec = cls._parse_event_contract_price(raw_quote.get("nbp"))
                bid_size = cls._parse_event_contract_size(raw_quote.get("nbs")) if bid_dec is not None else None
            else:
                comp = cls._parse_event_contract_price(raw_quote.get("yap"))
                bid_dec = (Decimal("1") - comp) if comp is not None and comp < Decimal("1") else None
                bid_size = cls._parse_event_contract_size(raw_quote.get("yas")) if bid_dec is not None else None
            if "nap" in raw_quote:
                ask_dec = cls._parse_event_contract_price(raw_quote.get("nap"))
                ask_size = cls._parse_event_contract_size(raw_quote.get("nas")) if ask_dec is not None else None
            else:
                comp = cls._parse_event_contract_price(raw_quote.get("ybp"))
                ask_dec = (Decimal("1") - comp) if comp is not None and comp < Decimal("1") else None
                ask_size = cls._parse_event_contract_size(raw_quote.get("ybs")) if ask_dec is not None else None

        mid_price = float((bid_dec + ask_dec) / Decimal("2")) if (bid_dec is not None and ask_dec is not None) else None
        raw_ts = raw_quote.get("t")
        timestamp = pd.Timestamp(raw_ts).to_pydatetime() if raw_ts else None

        return Quote(
            asset=asset,
            price=mid_price,
            bid=float(bid_dec) if bid_dec is not None else None,
            ask=float(ask_dec) if ask_dec is not None else None,
            bid_size=bid_size,
            ask_size=ask_size,
            timestamp=timestamp,
            raw_data={
                "exchange": raw_quote.get("x") or exchange,
                "symbol": asset.symbol,
                "outcome": outcome,
                "original_response": raw_quote,
            },
        )

    @classmethod
    def _event_contract_trade_price(cls, raw_trade: dict | None, outcome: str) -> float | None:
        from decimal import Decimal

        if not isinstance(raw_trade, dict):
            return None
        price_dec = cls._parse_event_contract_price(raw_trade.get("p"))
        if price_dec is None or price_dec > Decimal("1"):
            return None
        selected = price_dec if outcome == "yes" else (Decimal("1") - price_dec)
        return float(selected)

    def _event_contract_bars_to_dataframe(self, bar_rows: list[dict], outcome: str) -> pd.DataFrame | None:
        from decimal import Decimal

        if not bar_rows:
            return None
        records = []
        for row in bar_rows:
            if not isinstance(row, dict) or not row.get("t"):
                continue
            ts = pd.Timestamp(row["t"])
            ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
            o_dec = Decimal(str(row["o"]))
            h_dec = Decimal(str(row["h"]))
            l_dec = Decimal(str(row["l"]))
            c_dec = Decimal(str(row["c"]))
            vw_raw = row.get("vw")
            vw_dec = Decimal(str(vw_raw)) if vw_raw not in (None, "") else None
            if outcome == "no":
                o_val = float(Decimal("1") - o_dec)
                h_val = float(Decimal("1") - l_dec)
                l_val = float(Decimal("1") - h_dec)
                c_val = float(Decimal("1") - c_dec)
                vw_val = float(Decimal("1") - vw_dec) if vw_dec is not None else None
            else:
                o_val = float(o_dec)
                h_val = float(h_dec)
                l_val = float(l_dec)
                c_val = float(c_dec)
                vw_val = float(vw_dec) if vw_dec is not None else None
            rec = {
                "timestamp": ts,
                "open": o_val,
                "high": h_val,
                "low": l_val,
                "close": c_val,
                "volume": float(Decimal(str(row.get("v", "0")))),
                "trade_count": int(row.get("n", 0) or 0),
            }
            if vw_val is not None:
                rec["vwap"] = vw_val
            records.append(rec)
        if not records:
            return None
        df = pd.DataFrame(records).set_index("timestamp").sort_index()
        df.index = df.index.tz_convert(self.tzinfo)
        df = df[~df.index.duplicated(keep="first")]
        return df

    # -------- Alpaca Event Contracts (Prediction Markets) REST Helpers --------

    def get_event_contract_categories(self, exchanges: str | list[str] = DEFAULT_EVENT_CONTRACT_EXCHANGE) -> dict:
        """List available event contract categories and tags from Alpaca Market Data API."""
        return self._event_contract_request(
            "/categories",
            {"exchanges": self._join_csv(exchanges)},
            operation="event contract categories",
        )

    def get_event_contract_series(
        self,
        *,
        exchanges: str | list[str] = DEFAULT_EVENT_CONTRACT_EXCHANGE,
        symbols=None,
        categories=None,
        tags=None,
        limit: int = 100,
        page_token: str | None = None,
    ) -> dict:
        """List event contract series from Alpaca Market Data API."""
        return self._event_contract_request(
            "/series",
            {
                "exchanges": self._join_csv(exchanges),
                "symbols": self._join_csv(symbols),
                "categories": self._join_csv(categories),
                "tags": self._join_csv(tags),
                "limit": limit,
                "page_token": page_token,
            },
            operation="event contract series",
        )

    def get_event_contract_events(
        self,
        *,
        exchanges: str | list[str] = DEFAULT_EVENT_CONTRACT_EXCHANGE,
        symbols=None,
        series_symbols=None,
        categories=None,
        has_open_contracts: bool | None = None,
        include_contracts: bool | None = None,
        limit: int = 100,
        page_token: str | None = None,
    ) -> dict:
        """List event contract events from Alpaca Market Data API."""
        params: dict[str, object] = {
            "exchanges": self._join_csv(exchanges),
            "symbols": self._join_csv(symbols),
            "series_symbols": self._join_csv(series_symbols),
            "categories": self._join_csv(categories),
            "limit": limit,
            "page_token": page_token,
        }
        if has_open_contracts is not None:
            params["has_open_contracts"] = "true" if has_open_contracts else "false"
        if include_contracts is not None:
            params["include_contracts"] = "true" if include_contracts else "false"
        return self._event_contract_request("/events", params, operation="event contract events")

    def get_event_contract_contracts(
        self,
        *,
        exchanges: str | list[str] = DEFAULT_EVENT_CONTRACT_EXCHANGE,
        symbols=None,
        status=None,
        event_symbols=None,
        series_symbols=None,
        categories=None,
        settlement_ts_after=None,
        limit: int = 100,
        page_token: str | None = None,
    ) -> dict:
        """List event contracts from Alpaca Market Data API."""
        params: dict[str, object] = {
            "exchanges": self._join_csv(exchanges),
            "symbols": self._join_csv(symbols),
            "status": self._join_csv(status),
            "event_symbols": self._join_csv(event_symbols),
            "series_symbols": self._join_csv(series_symbols),
            "categories": self._join_csv(categories),
            "limit": limit,
            "page_token": page_token,
        }
        if settlement_ts_after is not None:
            params["settlement_ts_after"] = self._format_event_contract_ts(settlement_ts_after)
        return self._event_contract_request("/contracts", params, operation="event contract contracts")

    def get_event_contract_latest_quotes(
        self,
        symbols: str | list[str],
        *,
        exchange: str = DEFAULT_EVENT_CONTRACT_EXCHANGE,
    ) -> dict:
        """Fetch latest quotes map keyed by contract symbol."""
        joined = self._join_csv(symbols)
        if not joined:
            raise ValueError("Alpaca event contract latest quotes requires at least one symbol.")
        payload = self._event_contract_request(
            "/latest/quotes",
            {"symbols": joined, "exchange": exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE},
            operation="event contract latest quotes",
        )
        quotes = payload.get("quotes")
        return quotes if isinstance(quotes, dict) else {}

    def get_event_contract_latest_trades(
        self,
        symbols: str | list[str],
        *,
        exchange: str = DEFAULT_EVENT_CONTRACT_EXCHANGE,
    ) -> dict:
        """Fetch latest trades map keyed by contract symbol."""
        joined = self._join_csv(symbols)
        if not joined:
            raise ValueError("Alpaca event contract latest trades requires at least one symbol.")
        payload = self._event_contract_request(
            "/latest/trades",
            {"symbols": joined, "exchange": exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE},
            operation="event contract latest trades",
        )
        trades = payload.get("trades")
        return trades if isinstance(trades, dict) else {}

    def get_event_contract_latest_bars(
        self,
        symbols: str | list[str],
        *,
        exchange: str = DEFAULT_EVENT_CONTRACT_EXCHANGE,
    ) -> dict:
        """Fetch latest bars map keyed by contract symbol."""
        joined = self._join_csv(symbols)
        if not joined:
            raise ValueError("Alpaca event contract latest bars requires at least one symbol.")
        payload = self._event_contract_request(
            "/latest/bars",
            {"symbols": joined, "exchange": exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE},
            operation="event contract latest bars",
        )
        bars = payload.get("bars")
        return bars if isinstance(bars, dict) else {}

    def get_event_contract_bars(
        self,
        symbols: str | list[str],
        *,
        start,
        timeframe: str = "1Min",
        end=None,
        exchange: str = DEFAULT_EVENT_CONTRACT_EXCHANGE,
        limit: int = 1000,
        page_token: str | None = None,
        sort: str = "asc",
    ) -> dict:
        """Fetch a single page of historical bars for event contracts."""
        joined = self._join_csv(symbols)
        if not joined:
            raise ValueError("Alpaca event contract bars requires at least one symbol.")
        params: dict[str, object] = {
            "symbols": joined,
            "exchange": exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE,
            "start": self._format_event_contract_ts(start),
            "timeframe": timeframe,
            "limit": limit,
            "sort": sort,
            "page_token": page_token,
        }
        if end is not None:
            params["end"] = self._format_event_contract_ts(end)
        return self._event_contract_request("/bars", params, operation="event contract bars")

    def get_event_contract_snapshots(
        self,
        symbols: str | list[str],
        *,
        exchange: str = DEFAULT_EVENT_CONTRACT_EXCHANGE,
    ) -> dict:
        """Fetch latest snapshots map keyed by contract symbol."""
        joined = self._join_csv(symbols)
        if not joined:
            raise ValueError("Alpaca event contract snapshots requires at least one symbol.")
        payload = self._event_contract_request(
            "/snapshots",
            {"symbols": joined, "exchange": exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE},
            operation="event contract snapshots",
        )
        snapshots = payload.get("snapshots")
        return snapshots if isinstance(snapshots, dict) else {}

    def _fetch_all_event_contract_bars(
        self,
        symbols: list[str],
        *,
        start,
        end,
        timeframe: str,
        exchange: str,
        max_pages: int = 500,
    ) -> dict[str, list[dict]]:
        """Paginate Alpaca /v1/event_contracts/bars to completion; raise on stalled or unfinished paging."""
        collected: dict[str, list[dict]] = {s: [] for s in symbols}
        page_token: str | None = None
        pages_fetched = 0
        while True:
            if pages_fetched >= max_pages:
                raise RuntimeError(
                    f"Alpaca event contract bars pagination remained unfinished after {max_pages} pages; "
                    "refusing to return truncated history."
                )
            page = self.get_event_contract_bars(
                symbols,
                start=start,
                end=end,
                timeframe=timeframe,
                exchange=exchange,
                limit=10000,
                page_token=page_token,
            )
            pages_fetched += 1
            bars_map = page.get("bars") or {}
            for sym, rows in bars_map.items():
                if sym in collected and isinstance(rows, list):
                    collected[sym].extend(rows)
            next_token = page.get("next_page_token")
            if not next_token:
                break
            if next_token == page_token:
                raise RuntimeError("Alpaca event contract bars pagination did not advance.")
            page_token = next_token
        return collected

    # -------- Cross-Provider Prediction Market Discovery (KalshiData Parity) --------

    @staticmethod
    def _discovery_event_contract(row: dict) -> dict:
        if not isinstance(row, dict):
            raise ValueError("Alpaca returned invalid event contract metadata")
        symbol = row.get("symbol") or row.get("ticker")
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("Alpaca returned event contract metadata without a symbol")
        symbol = symbol.strip()
        result = dict(row)
        result["symbol"] = symbol
        result.setdefault("ticker", symbol)
        if row.get("event_symbol") and "event_ticker" not in result:
            result["event_ticker"] = row["event_symbol"]
        result["outcomes"] = ["yes", "no"]
        result["outcome_assets"] = [
            Asset(symbol, Asset.AssetType.PREDICTION_CONTRACT, outcome=outcome, precision="0.01").to_dict()
            for outcome in result["outcomes"]
        ]
        return result

    def get_market_metadata(self, market=None, **kwargs) -> dict:
        """Return normalized Alpaca event contract metadata matching KalshiData."""
        if isinstance(market, dict):
            return self._discovery_event_contract(market)
        symbol = market.symbol if isinstance(market, Asset) else market
        symbol = symbol or kwargs.get("symbol") or kwargs.get("market_id") or kwargs.get("ticker")
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("Alpaca get_market_metadata requires a contract symbol")
        symbol = symbol.strip()
        exchanges = kwargs.get("exchanges", kwargs.get("exchange", DEFAULT_EVENT_CONTRACT_EXCHANGE))
        payload = self.get_event_contract_contracts(exchanges=exchanges, symbols=symbol, limit=10)
        contracts = payload.get("contracts") or []
        for row in contracts:
            if isinstance(row, dict) and str(row.get("symbol", "")).strip().upper() == symbol.upper():
                return self._discovery_event_contract(row)
        raise ValueError(f"Alpaca event contract not found: {symbol}")

    def search_markets(self, query: str | None = None, limit: int = 20, **kwargs) -> list[dict]:
        """Discover Alpaca prediction market contracts matching KalshiData's interface."""
        from collections import deque
        from decimal import Decimal

        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise ValueError("Alpaca search_markets limit must be a nonnegative integer")
        if limit == 0:
            return []
        if query is not None and not isinstance(query, str):
            raise ValueError("Alpaca search_markets query must be a string")

        terms = (query or "").casefold().split()
        params = dict(kwargs)
        exchanges = params.pop("exchanges", params.pop("exchange", DEFAULT_EVENT_CONTRACT_EXCHANGE))
        categories = params.pop("categories", params.pop("category", None))
        tags = params.pop("tags", None)
        series_symbols = params.pop("series_symbols", params.pop("series_ticker", None))
        event_symbols = params.pop("event_symbols", params.pop("event_ticker", None))
        symbols = params.pop("symbols", params.pop("tickers", None))
        raw_status = params.pop("status", "active")
        status = "active" if str(raw_status).strip().lower() == "open" else raw_status
        scoped = bool(series_symbols or event_symbols or symbols)

        def _matches(row: dict) -> bool:
            if not terms:
                return True
            haystack = " ".join(
                str(row.get(k, ""))
                for k in ("symbol", "ticker", "title", "subtitle", "description", "categories", "tags", "event_symbol")
            ).casefold()
            return all(term in haystack for term in terms)

        def _iter_contract_pages(filter_kwargs: dict):
            page_token = None
            for _ in range(20):
                page = self.get_event_contract_contracts(
                    exchanges=exchanges,
                    status=status,
                    limit=min(max(limit, 50), 500),
                    page_token=page_token,
                    **filter_kwargs,
                )
                rows = page.get("contracts") or []
                for row in rows:
                    yield row
                next_token = page.get("next_page_token")
                if not next_token or next_token == page_token or not rows:
                    break
                page_token = next_token

        if (terms or categories or tags) and not scoped:
            cache_key = (self._join_csv(exchanges), self._join_csv(categories), self._join_csv(tags))
            cached = self._event_contract_series_cache.get(cache_key)
            now_mono = time.monotonic()
            if cached is not None and (now_mono - cached[0]) < self._event_contract_series_cache_ttl:
                series_rows = cached[1]
            else:
                series_rows = []
                page_token = None
                for _ in range(20):
                    page = self.get_event_contract_series(
                        exchanges=exchanges,
                        categories=categories,
                        tags=tags,
                        limit=500,
                        page_token=page_token,
                    )
                    batch = page.get("series") or []
                    series_rows.extend(row for row in batch if isinstance(row, dict) and row.get("symbol"))
                    next_token = page.get("next_page_token")
                    if not next_token or next_token == page_token or not batch:
                        break
                    page_token = next_token
                self._event_contract_series_cache[cache_key] = (now_mono, series_rows)

            selected = [row for row in series_rows if _matches(row)]

            def _series_volume(row: dict) -> Decimal:
                try:
                    return Decimal(str(row.get("volume") or 0))
                except Exception:
                    return Decimal("0")

            selected.sort(key=_series_volume, reverse=True)
            max_series_probes = max(limit * 3, 25)
            selected = selected[:max_series_probes]
            scopes = [({"series_symbols": row["symbol"]}, row) for row in selected]
        else:
            scopes = [
                (
                    {
                        "series_symbols": series_symbols,
                        "event_symbols": event_symbols,
                        "symbols": symbols,
                        "categories": categories,
                    },
                    None,
                )
            ]

        found: list[dict] = []
        seen: set[str] = set()
        active = deque((iter(_iter_contract_pages(flt)), series) for flt, series in scopes)
        while active:
            rows_iter, series = active.popleft()
            try:
                row = next(rows_iter)
            except StopIteration:
                continue
            active.append((rows_iter, series))
            market = self._discovery_event_contract(row)
            if scoped and terms and not _matches(market):
                continue
            sym = market["symbol"]
            if sym in seen:
                continue
            seen.add(sym)
            if series is not None:
                market.setdefault("series_symbol", series["symbol"])
                market.setdefault("series_ticker", series["symbol"])
                for key in ("categories", "tags"):
                    if series.get(key) and not market.get(key):
                        market[key] = series[key]
            found.append(market)
            if len(found) >= limit:
                return found
        return found

    def get_event(self, event_id=None, slug=None, **kwargs) -> dict:
        """Return an Alpaca event with nested enriched markets matching KalshiData."""
        symbol = event_id or slug or kwargs.pop("event_symbol", None) or kwargs.pop("event_ticker", None) or kwargs.pop("id", None)
        if not symbol or not str(symbol).strip():
            raise ValueError("Alpaca get_event requires an event symbol")
        symbol = str(symbol).strip()
        exchanges = kwargs.pop("exchanges", kwargs.pop("exchange", DEFAULT_EVENT_CONTRACT_EXCHANGE))
        exclude_markets = bool(kwargs.pop("exclude_markets", False))
        payload = self.get_event_contract_events(
            exchanges=exchanges,
            symbols=symbol,
            include_contracts=not exclude_markets,
            limit=10,
        )
        events = payload.get("events") or []
        for ev in events:
            if isinstance(ev, dict) and str(ev.get("symbol", "")).strip().upper() == symbol.upper():
                result = dict(ev)
                result.setdefault("event_ticker", result["symbol"])
                if result.get("series_symbol"):
                    result.setdefault("series_ticker", result["series_symbol"])
                contracts = result.get("contracts") or []
                result["markets"] = [self._discovery_event_contract(row) for row in contracts]
                return result
        raise ValueError(f"Alpaca event not found: {symbol}")

    def get_market_rules(self, market=None, **kwargs) -> dict:
        """Return structured resolution rules and payout metadata for an event contract."""
        metadata = self.get_market_metadata(market, **kwargs)
        primary = metadata.get("rules_primary")
        secondary = metadata.get("rules_secondary")
        return {
            "question": metadata.get("title"),
            "description": "\n\n".join(value for value in (primary, secondary) if value),
            "rules_primary": primary,
            "rules_secondary": secondary,
            "end_date": metadata.get("close_ts"),
            "expected_resolution_ts": metadata.get("expected_resolution_ts"),
            "latest_resolution_ts": metadata.get("latest_resolution_ts"),
            "can_close_early": metadata.get("can_close_early"),
            "outcomes": metadata["outcomes"],
            "outcome_assets": metadata["outcome_assets"],
            "raw": metadata,
        }

    @staticmethod
    def _option_chain_snapshots(raw_chain_data) -> dict:
        """Normalize Alpaca SDK and raw option-chain response shapes."""
        if not isinstance(raw_chain_data, dict):
            return {}
        for key in ("option_chains", "snapshots"):
            nested = raw_chain_data.get(key)
            if isinstance(nested, dict):
                return nested
        return raw_chain_data

    @staticmethod
    def _parse_option_symbol(symbol: str, underlying_symbol: str):
        """Return (expiration, right, strike) for an OCC-style Alpaca symbol."""
        if not isinstance(symbol, str) or not symbol.startswith(underlying_symbol):
            return None
        contract = symbol[len(underlying_symbol):]
        if len(contract) < 15:
            return None
        try:
            expiration = dt.date(
                int("20" + contract[:2]),
                int(contract[2:4]),
                int(contract[4:6]),
            )
            right_code = contract[6].upper()
            right = "CALL" if right_code == "C" else "PUT" if right_code == "P" else None
            if right is None:
                return None
            strike = float(contract[7:]) / 1000.0
        except (TypeError, ValueError, IndexError):
            return None
        return expiration, right, strike

    @staticmethod
    def _snapshot_value(value, *names, default=0.0):
        for name in names:
            candidate = value.get(name) if isinstance(value, dict) else getattr(value, name, None)
            if candidate is not None:
                return candidate
        return default

    def get_chains(self, asset: Asset) -> dict:
        """
        Get the options chain for the given asset.

        Parameters
        ----------
        asset : Asset
            The asset to get the chain data for.

        Returns
        -------
        chains : dict
            A dictionary containing the chain data in lumibot format:
            {
                "Chains": {
                    "PUT": {
                        "2025-01-17": [560, 565, 570, ...],
                        "2025-01-24": [560, 565, 570, ...],
                    },
                    "CALL": {
                        "2025-01-17": [560, 565, 570, ...],
                        "2025-01-24": [560, 565, 570, ...],
                    }
                }
            }
        """
        # Check if authentication has previously failed
        if getattr(self, '_auth_failed', False):
            logger.warning("Authentication failure flag is set - attempting to clear and retry")
            # Instead of immediately failing, reset the flag and let the actual error show
            self._auth_failed = False
            # Recreate adapter-owned clients; retain caller-owned authentication.
            self._clear_adapter_clients_for_reauth()

        try:
            # Use OptionChainRequest with underlying_symbol for stock assets
            from alpaca.data.requests import OptionChainRequest

            req = OptionChainRequest(
                underlying_symbol=asset.symbol,
            )

            # Get the option chain data from Alpaca with bounded retry on transient TLS/EOF drops
            raw_chain_data: dict = self._call_option_client_with_retry(
                "get_option_chain",
                lambda: self._get_option_client().get_option_chain(req),
            )

            # Transform the raw Alpaca data into lumibot format
            chains_data = {
                "Chains": {
                    "PUT": {},
                    "CALL": {}
                }
            }

            snapshots = self._option_chain_snapshots(raw_chain_data)
            option_symbols = [
                key
                for key in snapshots
                if isinstance(key, str) and key.startswith(asset.symbol) and len(key) > len(asset.symbol)
            ]

            if not option_symbols:
                logger.warning(f"No option symbols found for {asset.symbol}")
                return chains_data

            # Parse each option symbol
            parsed_count = 0
            for symbol in option_symbols:
                # Parse option symbol to extract details
                # Alpaca option symbols format: SPYYYMMDDCPPPPPPPPP
                # Where: SPY = underlying, YY = year, MM = month, DD = day,
                #        C/P = call/put, PPPPPPPPP = strike price (padded)

                if len(symbol) < 15:  # Skip invalid symbols
                    continue

                # Extract the underlying symbol (everything before the date)
                underlying_len = len(asset.symbol)
                if not symbol.startswith(asset.symbol):
                    continue

                # Extract date and option type
                date_and_type = symbol[underlying_len:underlying_len+8]  # YYMMDDCP
                if len(date_and_type) < 7:
                    continue

                try:
                    year = int("20" + date_and_type[:2])
                    month = int(date_and_type[2:4])
                    day = int(date_and_type[4:6])
                    option_type = date_and_type[6]  # C or P

                    # Extract strike price (remaining digits after C/P)
                    strike_str = symbol[underlying_len+7:]
                    # Strike is usually in format like 00595000 = $595.00
                    strike = float(strike_str) / 1000.0

                    # Format expiration date
                    expiration_date = f"{year}-{month:02d}-{day:02d}"

                    # Determine option type
                    if option_type == "C":
                        option_type_key = "CALL"
                    elif option_type == "P":
                        option_type_key = "PUT"
                    else:
                        continue

                    # Add to chains data
                    if expiration_date not in chains_data["Chains"][option_type_key]:
                        chains_data["Chains"][option_type_key][expiration_date] = []

                    if strike not in chains_data["Chains"][option_type_key][expiration_date]:
                        chains_data["Chains"][option_type_key][expiration_date].append(strike)
                        parsed_count += 1

                except (ValueError, IndexError):
                    continue

            # Sort strikes for each expiration date
            for option_type in ["PUT", "CALL"]:
                for expiration_date in chains_data["Chains"][option_type]:
                    chains_data["Chains"][option_type][expiration_date].sort()

            logger.debug(f"Successfully retrieved option chains for {asset.symbol}: {len(chains_data['Chains']['PUT'])} PUT expirations, {len(chains_data['Chains']['CALL'])} CALL expirations")

            return chains_data

        except Exception as e:
            # Log the actual error first so we can see what's really happening
            logger.error(f"Error retrieving option chains for {asset.symbol}: {e}")
            logger.error(f"Error type: {type(e).__name__}")
            logger.error(f"Full error details: {str(e)}")
            
            # Check if this is specifically an authentication error
            error_message = str(e).lower()
            
            # Be more specific about what constitutes an auth error
            # Don't treat every 401 as an auth error - could be data permissions, rate limits, etc.
            is_likely_auth_error = (
                ("unauthorized" in error_message and (
                    "invalid" in error_message or 
                    "expired" in error_message or 
                    "credentials" in error_message or
                    "api key" in error_message or
                    "token" in error_message
                )) or
                "authentication failed" in error_message or
                "invalid api key" in error_message or
                "invalid token" in error_message or
                "invalid credentials" in error_message
            )
            
            if is_likely_auth_error:
                logger.error("This appears to be an authentication error - handling as auth failure")
                # Handle authentication errors which will set _auth_failed flag
                self._handle_auth_error(e, "option chain retrieval")
            else:
                # For other errors (network, rate limits, data permissions, etc.), just re-raise the original error
                # This ensures the user sees the actual error, not a generic auth message
                logger.error("This does not appear to be an authentication error - re-raising original error")
                raise e

    def get_chain_full_info(
        self,
        asset: Asset,
        expiry,
        chains=None,
        underlying_price=None,
        risk_free_rate=None,
        strike_min=None,
        strike_max=None,
    ):
        """Return Alpaca option snapshots without discarding live bid/ask.

        Alpaca's option-chain endpoint already returns latest quotes, trades,
        implied volatility, and greeks. The base implementation reconstructs
        the chain from last prices and fills bid/ask with zero, which prevents
        live strategies from making executable-credit decisions.
        """
        if isinstance(expiry, dt.datetime):
            expiry_date = expiry.date()
        elif isinstance(expiry, dt.date):
            expiry_date = expiry
        elif isinstance(expiry, str):
            expiry_date = dt.date.fromisoformat(expiry[:10])
        else:
            raise TypeError("expiry must be a string, datetime.date, or datetime.datetime")

        from alpaca.data.requests import OptionChainRequest

        request = OptionChainRequest(
            underlying_symbol=asset.symbol,
            expiration_date=expiry_date,
            strike_price_gte=strike_min,
            strike_price_lte=strike_max,
        )
        snapshots = self._option_chain_snapshots(
            self._call_option_client_with_retry(
                "get_option_chain",
                lambda: self._get_option_client().get_option_chain(request),
            )
        )
        rows = []
        for symbol, snapshot in snapshots.items():
            parsed = self._parse_option_symbol(symbol, asset.symbol)
            if parsed is None:
                continue
            expiration, right, strike = parsed
            if expiration != expiry_date:
                continue
            if strike_min is not None and strike < strike_min:
                continue
            if strike_max is not None and strike > strike_max:
                continue

            quote = self._snapshot_value(snapshot, "latest_quote", "latestQuote", default=None)
            trade = self._snapshot_value(snapshot, "latest_trade", "latestTrade", default=None)
            greeks = self._snapshot_value(snapshot, "greeks", default=None)
            bid = float(self._snapshot_value(quote, "bid_price", "bp", default=0.0) or 0.0)
            ask = float(self._snapshot_value(quote, "ask_price", "ap", default=0.0) or 0.0)
            bid_size = float(self._snapshot_value(quote, "bid_size", "bs", default=0.0) or 0.0)
            ask_size = float(self._snapshot_value(quote, "ask_size", "as", default=0.0) or 0.0)
            last = float(self._snapshot_value(trade, "price", "p", default=0.0) or 0.0)
            last_size = float(self._snapshot_value(trade, "size", "s", default=0.0) or 0.0)
            if last <= 0:
                last = (bid + ask) / 2.0 if bid > 0 and ask > 0 else bid or ask

            row = {
                "symbol": symbol,
                "last": last,
                "expiration_date": expiration,
                "strike": strike,
                "option_type": right,
                "underlying": asset.symbol,
                "open_interest": 0,
                "bid": bid,
                "ask": ask,
                "bidsize": bid_size,
                "asksize": ask_size,
                "volume": 0,
                "last_volume": last_size,
                "average_volume": 0,
                "implied_volatility": float(
                    self._snapshot_value(snapshot, "implied_volatility", "impliedVolatility", default=0.0) or 0.0
                ),
                "type": "option",
            }
            for greek in ("delta", "gamma", "rho", "theta", "vega"):
                value = self._snapshot_value(greeks, greek, default=None)
                if value is not None:
                    row[f"greeks.{greek}"] = float(value)
            rows.append(row)

        return pd.DataFrame(rows)

    def get_last_price(self, asset, quote=None, exchange=None, **kwargs) -> Union[float, Decimal, None]:
        """
        Get the last price for an asset. For prediction contracts, uses the latest
        event contract trade price (inverted for NO) and falls back to the quote.
        """
        asset_sanitized, quote_sanitized = self._sanitize_base_and_quote_asset(asset, quote)
        if asset_sanitized.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            outcome = self._validate_prediction_contract_outcome(asset_sanitized)
            trades = self.get_event_contract_latest_trades(
                [asset_sanitized.symbol],
                exchange=exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE,
            )
            trade_price = self._event_contract_trade_price(trades.get(asset_sanitized.symbol), outcome)
            if trade_price is not None:
                return trade_price
        quote_data = self.get_quote(asset_sanitized, quote_sanitized, exchange)
        if quote_data and hasattr(quote_data, 'price') and quote_data.price is not None:
            return quote_data.price
        elif quote_data and hasattr(quote_data, 'bid') and quote_data.bid:
            return quote_data.bid
        elif quote_data and hasattr(quote_data, 'ask') and quote_data.ask:
            return quote_data.ask
        return None

    # ----------------------------------------------------------------------
    # Efficient Multi-Symbol Bars Fetch Override
    # ----------------------------------------------------------------------
    def get_bars(
        self,
        assets: List[Asset | str | tuple],
        length: int,
        timestep: str = "minute",
        timeshift: Optional[dt.timedelta] = None,
        chunk_size: int = 1000,
        max_workers: int = 1,  # kept for interface compatibility, unused here
        quote: Optional[Asset] = None,
        exchange: Optional[str] = None,
        include_after_hours: bool = True,
        sleep_time: float = 0.0,
    ) -> Dict[Asset, Bars]:
        """Fetch historical bars for multiple assets using Alpaca's multi-symbol API.

        This override batches symbols per asset class (stocks, options, crypto) and performs
        one request per class (with chunking if needed), dramatically reducing HTTP overhead
        compared to the threaded single-symbol approach in the base DataSource.

        Parameters mirror the base class; unsupported parameters are accepted for compatibility.
        Returns a dict mapping the original Asset objects to Bars objects.
        """
        if not assets:
            return {}

        from alpaca.data.enums import Adjustment
        from alpaca.data.requests import CryptoBarsRequest, OptionBarsRequest, StockBarsRequest
        from lumibot.entities import Bars

        # Normalize assets list to Asset objects
        norm_assets: List[Asset] = []
        for a in assets:
            if isinstance(a, Asset):
                norm_assets.append(a)
            elif isinstance(a, str):
                norm_assets.append(Asset(a))
            elif isinstance(a, tuple) and len(a) == 2 and all(isinstance(x, Asset) for x in a):
                # crypto pair tuple (base, quote)
                norm_assets.append(a[0])
            else:
                logger.warning(f"Unsupported asset entry {a}, skipping")

        # Validate the entire batch before any request; unsupported contracts must
        # never be interpreted as stock symbols with the same root.
        for asset in norm_assets:
            self._validate_market_data_asset(asset)
            if asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
                self._validate_prediction_contract_outcome(asset)

        now = dt.datetime.now(self.tzinfo)
        if timeshift is not None and not isinstance(timeshift, dt.timedelta):
            raise TypeError("timeshift must be a datetime.timedelta")

        # Organize symbols by asset class
        stock_assets: List[Asset] = []
        option_assets: List[Asset] = []
        crypto_assets: List[Asset] = []
        prediction_assets: List[Asset] = []
        for a in norm_assets:
            if a.asset_type == Asset.AssetType.OPTION:
                option_assets.append(a)
            elif a.asset_type == Asset.AssetType.CRYPTO:
                crypto_assets.append(a)
            elif a.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
                prediction_assets.append(a)
            else:
                stock_assets.append(a)

        result: Dict[Asset, Bars] = {}

        # Event contracts trade 24/7 with no equity delay or NYSE calendar restrictions.
        if prediction_assets:
            ec_end_dt = now - timeshift if timeshift is not None else now
            ec_start_dt = self._event_contract_history_start(ec_end_dt, timestep, length)
            ec_timeframe = self._format_event_contract_timeframe(timestep)
            ec_exchange = exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE
            unique_syms = list(dict.fromkeys(a.symbol for a in prediction_assets))
            collected: dict[str, list[dict]] = {s: [] for s in unique_syms}
            step = min(chunk_size, EVENT_CONTRACT_SYMBOLS_PER_REQUEST)
            for offset in range(0, len(unique_syms), step):
                sym_chunk = unique_syms[offset : offset + step]
                chunk_bars = self._fetch_all_event_contract_bars(
                    sym_chunk,
                    start=ec_start_dt,
                    end=ec_end_dt,
                    timeframe=ec_timeframe,
                    exchange=ec_exchange,
                )
                for sym, rows in chunk_bars.items():
                    collected[sym].extend(rows)
            for a in prediction_assets:
                outcome = self._validate_prediction_contract_outcome(a)
                df_ec = self._event_contract_bars_to_dataframe(collected.get(a.symbol, []), outcome)
                if df_ec is None or df_ec.empty:
                    continue
                if self._remove_incomplete_current_bar:
                    df_ec = _drop_incomplete_bars(df_ec, timestep, now)
                if len(df_ec) > length:
                    df_ec = df_ec.iloc[-length:]
                if not df_ec.empty:
                    result[a] = Bars(df_ec, self.SOURCE, a, raw=df_ec, tzinfo=self.tzinfo)

        if not (stock_assets or option_assets or crypto_assets):
            return result

        # Determine timeframe for equity/option/crypto SDK calls
        timeframe = self._parse_source_timestep(timestep, reverse=True)

        # Handle delay for non-crypto if delay set
        non_pm_assets = stock_assets + option_assets + crypto_assets
        if any(a.asset_type != Asset.AssetType.CRYPTO for a in non_pm_assets) and isinstance(self._delay, dt.timedelta):
            end_dt = now - self._delay
        else:
            end_dt = now
        if timeshift is not None:
            end_dt -= timeshift

        # Compute start date (rough heuristic using trading days for minute bars)
        if timestep == "day":
            days_needed = length
        else:
            days_needed = _history_days_needed(timestep, length, buffer_days=2)
        start_date = _date_n_trading_days_from_date(
            n_days=days_needed,
            start_datetime=end_dt,
            market="NYSE",
        )
        start_dt = self.tzinfo.localize(dt.datetime.combine(start_date, dt.datetime.min.time()))

        def _clean_df(df: pd.DataFrame, symbol: str) -> Optional[pd.DataFrame]:
            if df is None or df.empty:
                logger.warning(f"No pricing data available from Alpaca for {symbol}")
                return None
            # Timezone normalization
            if hasattr(df.index, "tz") and df.index.tz is not None:
                df.index = df.index.tz_convert(self.tzinfo)
            elif df.index.tz is None:
                df.index = df.index.tz_localize(self.tzinfo)
            df = df[~df.index.duplicated(keep="first")].sort_index()
            if "close" in df.columns:
                df = df[df.close > 0]
            if not include_after_hours and timestep == "minute" and _is_new_york_timezone(self.tzinfo):
                df = df[_regular_market_hours_mask(df.index)]
            if self._remove_incomplete_current_bar:
                df = _drop_incomplete_bars(df, timestep, now)
            if len(df) > length:
                df = df.iloc[-length:]
            return df

        # Helper to construct option symbol per Alpaca spec
        def _option_symbol(a: Asset) -> str:
            strike_formatted = f"{a.strike:08.3f}".replace('.', '').rjust(8, '0')
            date = a.expiration.strftime("%y%m%d")
            return f"{index_option_root(a.symbol, a.expiration)}{date}{a.right[0]}{strike_formatted}"

        # Chunking utility
        def _chunks(lst, size):
            for i in range(0, len(lst), size):
                yield lst[i : i + size]

        # Adjustment setting
        adjustment = Adjustment.ALL if getattr(self, "_auto_adjust", True) else Adjustment.RAW

        # Stocks batching
        if stock_assets:
            for chunk in _chunks(stock_assets, chunk_size):
                syms = [a.symbol for a in chunk]
                params = StockBarsRequest(
                    symbol_or_symbols=syms,
                    timeframe=timeframe,
                    start=start_dt,
                    end=end_dt,
                    adjustment=adjustment,
                )
                try:
                    def _fetch_stock_chunk(req=params):
                        try:
                            current_client = self._get_stock_client()
                        except Exception as init_exc:
                            raise _ClientConstructionError(init_exc) from init_exc
                        return _shared_alpaca_bars(current_client, req, current_client.get_stock_bars)

                    barset = self._call_client_with_retry("stock", "get_stock_bars", _fetch_stock_chunk)
                    df_multi = getattr(barset, 'df', None)
                    if df_multi is None:
                        continue
                    if isinstance(df_multi.index, pd.MultiIndex):
                        for sym in syms:
                            if sym in df_multi.index.get_level_values(0):
                                try:
                                    df_sym = df_multi.xs(sym, level=0, drop_level=True)
                                except KeyError:
                                    continue
                                cleaned = _clean_df(df_sym, sym)
                                if cleaned is not None:
                                    asset_obj = next(a for a in chunk if a.symbol == sym)
                                    result[asset_obj] = Bars(
                                        cleaned,
                                        self.SOURCE,
                                        asset_obj,
                                        raw=cleaned,
                                        tzinfo=self.tzinfo,
                                    )
                    else:  # Single symbol fallback
                        sym = syms[0]
                        cleaned = _clean_df(df_multi, sym)
                        if cleaned is not None:
                            asset_obj = chunk[0]
                            result[asset_obj] = Bars(
                                cleaned,
                                self.SOURCE,
                                asset_obj,
                                raw=cleaned,
                                tzinfo=self.tzinfo,
                            )
                except InvalidBars:
                    raise
                except _ClientConstructionError as e:
                    raise e.__cause__
                except Exception as e:
                    logger.error(f"Could not get stock pricing data from Alpaca for batch ({len(syms)} symbols): {e}")

        # Options batching
        if option_assets:
            for chunk in _chunks(option_assets, chunk_size):
                syms = [_option_symbol(a) for a in chunk]
                params = OptionBarsRequest(
                    symbol_or_symbols=syms,
                    timeframe=timeframe,
                    start=start_dt,
                    end=end_dt,
                )
                try:
                    def _fetch_option_chunk(req=params):
                        try:
                            current_client = self._get_option_client()
                        except Exception as init_exc:
                            raise _ClientConstructionError(init_exc) from init_exc
                        return _shared_alpaca_bars(current_client, req, current_client.get_option_bars)

                    barset = self._call_client_with_retry("option", "get_option_bars", _fetch_option_chunk)
                    df_multi = getattr(barset, 'df', None)
                    if df_multi is None:
                        continue
                    if isinstance(df_multi.index, pd.MultiIndex):
                        for sym, a in zip(syms, chunk):
                            if sym not in df_multi.index.get_level_values(0):
                                continue
                            try:
                                df_sym = df_multi.xs(sym, level=0, drop_level=True)
                            except KeyError:
                                continue
                            cleaned = _clean_df(df_sym, sym)
                            if cleaned is not None:
                                result[a] = Bars(
                                    cleaned,
                                    self.SOURCE,
                                    a,
                                    raw=cleaned,
                                    tzinfo=self.tzinfo,
                                )
                    else:  # Single symbol fallback
                        sym = syms[0]
                        cleaned = _clean_df(df_multi, sym)
                        if cleaned is not None:
                            result[chunk[0]] = Bars(
                                cleaned,
                                self.SOURCE,
                                chunk[0],
                                raw=cleaned,
                                tzinfo=self.tzinfo,
                            )
                except InvalidBars:
                    raise
                except _ClientConstructionError as e:
                    raise e.__cause__
                except Exception as e:
                    logger.error(f"Could not get option pricing data from Alpaca batch ({len(syms)} symbols): {e}")

        # Crypto batching (requires quote asset formatting BASE/QUOTE)
        if crypto_assets:
            for chunk in _chunks(crypto_assets, chunk_size):
                syms = []
                asset_map = {}
                for a in chunk:
                    # Attempt to sanitize base/quote using helper (falls back to provided quote parameter)
                    base_asset, quote_asset = a, quote if quote else self._default_quote_asset()
                    symbol_fmt = f"{base_asset.symbol}/{quote_asset.symbol}"
                    syms.append(symbol_fmt)
                    asset_map[symbol_fmt] = a
                params = CryptoBarsRequest(
                    symbol_or_symbols=syms,
                    timeframe=timeframe,
                    start=start_dt,
                    end=end_dt,
                )
                try:
                    def _fetch_crypto_chunk(req=params):
                        try:
                            current_client = self._get_crypto_client()
                        except Exception as init_exc:
                            raise _ClientConstructionError(init_exc) from init_exc
                        return _shared_alpaca_bars(current_client, req, current_client.get_crypto_bars)

                    barset = self._call_client_with_retry("crypto", "get_crypto_bars", _fetch_crypto_chunk)
                    df_multi = getattr(barset, 'df', None)
                    if df_multi is None:
                        continue
                    if isinstance(df_multi.index, pd.MultiIndex):
                        for sym in syms:
                            if sym not in df_multi.index.get_level_values(0):
                                continue
                            try:
                                df_sym = df_multi.xs(sym, level=0, drop_level=True)
                            except KeyError:
                                continue
                            cleaned = _clean_df(df_sym, sym)
                            if cleaned is not None:
                                a = asset_map[sym]
                                result[a] = Bars(
                                    cleaned,
                                    self.SOURCE,
                                    a,
                                    raw=cleaned,
                                    tzinfo=self.tzinfo,
                                )
                    else:
                        sym = syms[0]
                        cleaned = _clean_df(df_multi, sym)
                        if cleaned is not None:
                            a = asset_map[sym]
                            result[a] = Bars(
                                cleaned,
                                self.SOURCE,
                                a,
                                raw=cleaned,
                                tzinfo=self.tzinfo,
                            )
                except InvalidBars:
                    raise
                except _ClientConstructionError as e:
                    raise e.__cause__
                except Exception as e:
                    logger.error(f"Could not get crypto pricing data from Alpaca batch ({len(syms)} symbols): {e}")

        return result

    @staticmethod
    def _event_contract_history_start(end_dt: dt.datetime, timestep: str, length: int) -> dt.datetime:
        """Compute a 24/7 calendar lookback window for event contract bars (no NYSE calendar)."""
        from lumibot.tools.helpers import parse_timestep_qty_and_unit

        qty, unit = parse_timestep_qty_and_unit(timestep or "minute")
        bars_count = max(int(length), 1)
        if unit == "minute":
            delta = dt.timedelta(minutes=int(qty) * bars_count) + dt.timedelta(hours=1)
            return end_dt - delta
        if unit == "hour":
            delta = dt.timedelta(hours=int(qty) * bars_count) + dt.timedelta(days=1)
            return end_dt - delta
        if unit == "day":
            delta = dt.timedelta(days=int(qty) * (bars_count + 1) + 2)
            return end_dt - delta
        if unit == "week":
            delta = dt.timedelta(weeks=int(qty) * (bars_count + 1) + 1)
            return end_dt - delta
        # Month bars start on the 1st of the month; include an extra period and
        # snap to the 1st so remove_incomplete_current_bar=True retains `length`
        # completed monthly bars even at month-end (e.g. March 31).
        shifted = pd.Timestamp(end_dt) - pd.DateOffset(months=int(qty) * (bars_count + 1))
        return shifted.replace(day=1, hour=0, minute=0, second=0, microsecond=0).to_pydatetime()

    def get_historical_prices(
            self,
            asset: Asset,
            length: int,
            timestep: str = "",
            timeshift: Optional[dt.timedelta] = None,
            quote: Optional[Asset] = None,
            exchange: Optional[str] = None,
            include_after_hours: bool = True,
            return_polars: bool = False,
    ) -> Optional[Bars]:

        """Get bars for a given asset"""

        asset, quote = self._sanitize_base_and_quote_asset(asset, quote)

        if exchange is not None and asset.asset_type != Asset.AssetType.PREDICTION_CONTRACT:
            logger.warning(
                f"the exchange parameter is not implemented for AlpacaData, but {exchange} was passed as the exchange"
            )

        if not timestep:
            timestep = self.get_timestep()

        df = self._get_dataframe_from_api(
            asset=asset,
            length=length,
            timestep=timestep,
            timeshift=timeshift,
            quote=quote,
            exchange=exchange,
            include_after_hours=include_after_hours
        )
        if df is None:
            return None

        bars = self._parse_source_symbol_bars(df, asset, quote=quote, length=length)
        return bars

    def _get_dataframe_from_api(
            self,
            asset: Asset,
            length: int,
            timestep: str = "",
            timeshift: Optional[dt.timedelta] = None,
            quote: Optional[Asset] = None,
            exchange: Optional[str] = None,
            include_after_hours: bool = True
    ) -> Optional[pd.DataFrame]:

        now = dt.datetime.now(self.tzinfo)

        if asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            outcome = self._validate_prediction_contract_outcome(asset)
            if timeshift is not None and not isinstance(timeshift, dt.timedelta):
                raise TypeError("timeshift must be a timedelta")
            end_dt = now - timeshift if timeshift is not None else now
            start_dt = self._event_contract_history_start(end_dt, timestep, length)
            ec_timeframe = self._format_event_contract_timeframe(timestep)
            ec_exchange = exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE
            bars_by_symbol = self._fetch_all_event_contract_bars(
                [asset.symbol],
                start=start_dt,
                end=end_dt,
                timeframe=ec_timeframe,
                exchange=ec_exchange,
            )
            rows = bars_by_symbol.get(asset.symbol) or []
            df = self._event_contract_bars_to_dataframe(rows, outcome)
            if df is None or df.empty:
                logger.warning(f"No event contract pricing data available from Alpaca for {asset.symbol}")
                return None
            if self._remove_incomplete_current_bar:
                df = _drop_incomplete_bars(df, timestep, now)
            if len(df) > length:
                df = df.iloc[-length:]
            return df if not df.empty else None

        timeframe = self._parse_source_timestep(timestep, reverse=True)
        from alpaca.data.enums import Adjustment
        from alpaca.data.requests import CryptoBarsRequest, OptionBarsRequest, StockBarsRequest

        # Create end time
        if asset.asset_type != Asset.AssetType.CRYPTO and isinstance(self._delay, dt.timedelta):
            # Stocks/options need delay for last 15 minutes
            end_dt = now - self._delay
        else:
            end_dt = now

        if timeshift is not None:
            if not isinstance(timeshift, dt.timedelta):
                raise TypeError("timeshift must be a timedelta")
            end_dt = end_dt - timeshift

        # Calculate the start_dt
        if timestep == 'day':
            days_needed = length
        else:
            # Intraday bars: size the window from the bar length, accounting for weekends/holidays
            days_needed = _history_days_needed(timestep, length, buffer_days=1)

        start_date = _date_n_trading_days_from_date(
            n_days=days_needed,
            start_datetime=end_dt,
            # TODO: pass market into DataSource
            # This works for now. Crypto gets more bars but throws them out.
            market='NYSE'
        )
        start_dt = self.tzinfo.localize(dt.datetime.combine(start_date, dt.datetime.min.time()))

        # Make API request based on asset type
        try:
            if asset.asset_type == Asset.AssetType.CRYPTO:
                symbol = f"{asset.symbol}/{quote.symbol}"

                # noinspection PyArgumentList
                params = CryptoBarsRequest(
                    symbol_or_symbols=symbol,
                    timeframe=timeframe,
                    start=start_dt,
                    end=end_dt,
                )

                def _fetch_crypto_bars():
                    current_client = self._get_crypto_client()
                    return _shared_alpaca_bars(current_client, params, current_client.get_crypto_bars)

                barset = self._call_client_with_retry("crypto", "get_crypto_bars", _fetch_crypto_bars)

            elif asset.asset_type == Asset.AssetType.OPTION:
                strike_formatted = f"{asset.strike:08.3f}".replace('.', '').rjust(8, '0')
                date = asset.expiration.strftime("%y%m%d")
                symbol = f"{index_option_root(asset.symbol, asset.expiration)}{date}{asset.right[0]}{strike_formatted}"

                # noinspection PyArgumentList
                params = OptionBarsRequest(
                    symbol_or_symbols=symbol,
                    timeframe=timeframe,
                    start=start_dt,
                    end=end_dt,
                )

                def _fetch_option_bars():
                    current_client = self._get_option_client()
                    return _shared_alpaca_bars(current_client, params, current_client.get_option_bars)

                barset = self._call_client_with_retry("option", "get_option_bars", _fetch_option_bars)

            else:  # Stock/ETF
                symbol = asset.symbol

                # noinspection PyArgumentList
                params = StockBarsRequest(
                    symbol_or_symbols=symbol,
                    timeframe=timeframe,
                    start=start_dt,
                    end=end_dt,
                    adjustment=Adjustment.ALL if self._auto_adjust else Adjustment.RAW
                )

                def _fetch_stock_bars():
                    current_client = self._get_stock_client()
                    return _shared_alpaca_bars(current_client, params, current_client.get_stock_bars)

                barset = self._call_client_with_retry("stock", "get_stock_bars", _fetch_stock_bars)

            df = barset.df

        except InvalidBars:
            raise
        except Exception as e:
            logger.error(f"Could not get pricing data from Alpaca for {symbol} with error: {e}")
            return None

        # Handle case where no data was received
        if df.empty:
            logger.warning(f"No pricing data available from Alpaca for {symbol}")
            return None

        # Remove MultiIndex
        df = df.reset_index(level=0, drop=True)

        # Timezone conversion
        if hasattr(df.index, 'tz'):
            if df.index.tz is not None:
                df.index = df.index.tz_convert(self.tzinfo)
            else:
                df.index = self.tzinfo.localize(df.index)

        # Clean up the dataframe
        df = df[~df.index.duplicated(keep="first")]
        df = df.sort_index()
        df = df[df.close > 0]

        if not include_after_hours and timestep == 'minute' and _is_new_york_timezone(self.tzinfo):
            # Filter data to include only regular market hours
            df = df[_regular_market_hours_mask(df.index)]

        # Check for incomplete bars
        if self._remove_incomplete_current_bar:
            df = _drop_incomplete_bars(df, timestep, now)

        # Ensure df only contains the last N bars
        if len(df) > length:
            df = df.iloc[-length:]

        return df

    def _parse_source_symbol_bars(self, response, asset, quote=None, length=None):
        from lumibot.entities import Bars

        bars = Bars(
            response,
            self.SOURCE,
            asset,
            raw=response,
            quote=quote,
            tzinfo=self.tzinfo,
        )
        return bars

    def get_quote(self, asset: Asset, quote: Asset = None, exchange=None) -> Quote:
        """
        Get the latest quote for an asset (stock, option, or crypto).
        Returns a Quote object with bid, ask, last, and other fields if available.
        """
        from lumibot.entities import Quote

        # Check if authentication has previously failed
        if getattr(self, '_auth_failed', False):
            logger.warning("Authentication failure flag is set - attempting to clear and retry")
            # Instead of immediately failing, reset the flag and let the actual error show
            self._auth_failed = False
            # Recreate adapter-owned clients; retain caller-owned authentication.
            self._clear_adapter_clients_for_reauth()

        asset, quote = self._sanitize_base_and_quote_asset(asset, quote)
        if asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            self._validate_prediction_contract_outcome(asset)
            ec_exchange = exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE
            quotes_map = self.get_event_contract_latest_quotes([asset.symbol], exchange=ec_exchange)
            return self._event_contract_quote_from_raw(
                asset, quotes_map.get(asset.symbol), exchange=ec_exchange
            )
        if asset.asset_type == Asset.AssetType.CRYPTO:
            symbol = f"{asset.symbol}/{quote.symbol if quote else 'USD'}"
            from alpaca.data.requests import CryptoLatestQuoteRequest
            req = CryptoLatestQuoteRequest(symbol_or_symbols=symbol)
            result = self._call_client_with_retry(
                "crypto",
                "get_crypto_latest_quote",
                lambda: self._get_crypto_client().get_crypto_latest_quote(req),
            )
            q = result[list(result.keys())[0]]

            # Calculate mid price if both bid and ask are available
            last_price = None
            if hasattr(q, "bid_price") and hasattr(q, "ask_price") and q.bid_price and q.ask_price:
                last_price = (q.bid_price + q.ask_price) / 2

            return Quote(
                asset=asset,
                price=last_price,
                bid=getattr(q, "bid_price", None),
                ask=getattr(q, "ask_price", None),
                timestamp=getattr(q, "timestamp", None),
                raw_data={
                    "exchange": getattr(q, "exchange", None),
                    "symbol": symbol,
                    "original_response": q
                }
            )
        elif asset.asset_type == Asset.AssetType.OPTION:
            # Note: Alpaca only supports "market" and "limit" as valid order types for multi-leg orders.
            # If you pass "credit" or "debit" as the type, Alpaca will return an "invalid order type" error.
            symbol = self._latest_quote_option_symbol(asset)
            from alpaca.data.requests import OptionLatestQuoteRequest
            req = OptionLatestQuoteRequest(symbol_or_symbols=symbol)
            trade = self._call_client_with_retry(
                "option",
                "get_option_latest_quote",
                lambda: self._get_option_client().get_option_latest_quote(req),
            )
            return self._option_latest_quote(asset, symbol, trade[symbol])
        else:
            # Stocks
            symbol = asset.symbol
            from alpaca.data.requests import StockLatestQuoteRequest
            req = StockLatestQuoteRequest(symbol_or_symbols=symbol)
            q = self._call_client_with_retry(
                "stock",
                "get_stock_latest_quote",
                lambda: self._get_stock_client().get_stock_latest_quote(req),
            )[symbol]

            # Calculate mid price if both bid and ask are available
            last_price = None
            if hasattr(q, "bid_price") and hasattr(q, "ask_price") and q.bid_price and q.ask_price:
                last_price = (q.bid_price + q.ask_price) / 2

            return Quote(
                asset=asset,
                price=last_price,
                bid=getattr(q, "bid_price", None),
                ask=getattr(q, "ask_price", None),
                timestamp=getattr(q, "timestamp", None),
                raw_data={
                    "exchange": getattr(q, "exchange", None),
                    "symbol": symbol,
                    "original_response": q
                }
            )

    @staticmethod
    def _latest_quote_option_symbol(asset: Asset) -> str:
        strike_formatted = f"{asset.strike:08.3f}".replace('.', '').rjust(8, '0')
        date = asset.expiration.strftime("%y%m%d")
        return f"{index_option_root(asset.symbol, asset.expiration)}{date}{asset.right[0]}{strike_formatted}"

    @staticmethod
    def _option_latest_quote(asset: Asset, symbol: str, t):
        """The Quote ``get_quote`` returns for one Alpaca latest option quote ``t``."""
        from lumibot.entities import Quote

        return Quote(
            asset=asset,
            price= round((t.bid_price + t.ask_price) / 2, 2) if t.bid_price and t.ask_price else None,  #using mid?
            bid=getattr(t, "bid_price", None),
            ask=getattr(t, "ask_price", None),
            bid_size=getattr(t, "bid_size", None),
            ask_size=getattr(t, "ask_size", None),
            volume=None, #not in data from alpaca
            timestamp=getattr(t, "timestamp", None),
            raw_data={
                "exchange": getattr(t, "ask_exchange", None), #using ask_exchange, ignoring bid_exchange
                "conditions": getattr(t, "conditions", None),
                "symbol": symbol,
                "original_response": t
            }
        )

    # Alpaca's latest-quote endpoints accept up to 100 symbols per request.
    LATEST_QUOTE_SYMBOLS_PER_REQUEST = 100

    def get_quotes(self, assets, quote=None, exchange=None):
        """Latest quotes for many assets; options go out up to 100 contracts per request.

        Returns every requested Asset mapped to the Quote ``get_quote`` would build for it, or
        None when Alpaca returned no quote for that contract (a single ``get_quote`` fails
        for it). Other asset types are fetched one at a time with ``get_quote``. Request
        failures raise, so callers can tell them apart from an empty market.
        """
        assets = list(dict.fromkeys(assets))
        result = {}
        prediction_contracts = [a for a in assets if a.asset_type == Asset.AssetType.PREDICTION_CONTRACT]
        if prediction_contracts:
            for a in prediction_contracts:
                self._validate_prediction_contract_outcome(a)
            ec_exchange = exchange or DEFAULT_EVENT_CONTRACT_EXCHANGE
            unique_syms = list(dict.fromkeys(a.symbol for a in prediction_contracts))
            quotes_map: dict = {}
            step = EVENT_CONTRACT_SYMBOLS_PER_REQUEST
            for offset in range(0, len(unique_syms), step):
                batch_syms = unique_syms[offset : offset + step]
                quotes_map.update(self.get_event_contract_latest_quotes(batch_syms, exchange=ec_exchange))
            for a in prediction_contracts:
                raw_q = quotes_map.get(a.symbol)
                result[a] = (
                    self._event_contract_quote_from_raw(a, raw_q, exchange=ec_exchange)
                    if raw_q is not None
                    else None
                )
        options = [a for a in assets if a.asset_type == Asset.AssetType.OPTION]
        if options:
            from alpaca.data.requests import OptionLatestQuoteRequest

            symbols = {a: self._latest_quote_option_symbol(a) for a in options}
            step = self.LATEST_QUOTE_SYMBOLS_PER_REQUEST
            for offset in range(0, len(options), step):
                batch = options[offset:offset + step]
                wanted = list(dict.fromkeys(symbols[a] for a in batch))
                req = OptionLatestQuoteRequest(symbol_or_symbols=wanted)
                response = self._call_client_with_retry(
                    "option",
                    "get_option_latest_quote",
                    lambda r=req: self._get_option_client().get_option_latest_quote(r),
                )
                for a in batch:
                    t = response.get(symbols[a])
                    result[a] = self._option_latest_quote(a, symbols[a], t) if t is not None else None
        for a in assets:
            if a not in result:
                result[a] = self.get_quote(a, quote=quote, exchange=exchange)
        return {a: result[a] for a in assets}

    def query_greeks(self, asset: Asset):
        """
        Get the option greeks for an option asset via Alpaca Market Data API.
        Returns a dict mapping greek names to float values, e.g., {'delta': ..., 'gamma': ..., 'theta': ..., 'vega': ..., 'rho': ...}.
        """
        # Only options have greeks
        if asset.asset_type != Asset.AssetType.OPTION:
            return {}

        # Format option symbol for Alpaca Data API
        strike_formatted = f"{asset.strike:08.3f}".replace('.', '').rjust(8, '0')
        date = asset.expiration.strftime("%y%m%d")
        option_symbol = f"{index_option_root(asset.symbol, asset.expiration)}{date}{asset.right[0]}{strike_formatted}"

        # Reuse the adapter's thread-isolated/injected option client so caller-owned
        # clients (e.g. managed paper accounts without direct API keys) work cleanly.
        from alpaca.data.requests import OptionSnapshotRequest

        request = OptionSnapshotRequest(symbol_or_symbols=option_symbol)

        try:
            snapshots = self._call_option_client_with_retry(
                "get_option_snapshot",
                lambda: self._get_option_client().get_option_snapshot(request),
            )
            snapshot = snapshots.get(option_symbol)
            if not snapshot or not snapshot.greeks:
                return {}
            greeks_obj = snapshot.greeks
            return {
                'delta': greeks_obj.delta,
                'gamma': greeks_obj.gamma,
                'theta': greeks_obj.theta,
                'vega': greeks_obj.vega,
                'rho': greeks_obj.rho,
            }
        except Exception as e:
            logger.info(f"Error fetching greeks from Alpaca Data API: {e}", exc_info=True)
            return {}
