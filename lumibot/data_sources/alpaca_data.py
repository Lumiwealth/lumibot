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

    One-minute and daily behavior is unchanged. Multi-minute and hourly bars keep
    every bar from today that has already closed.
    """
    if timestep == "minute":
        current_minute = now.replace(second=0, microsecond=0)
        return df[df.index < current_minute]
    bar_minutes = _intraday_bar_minutes(timestep)
    if bar_minutes is not None and bar_minutes > 1:
        return df[df.index + pd.Timedelta(minutes=bar_minutes) <= now]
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
        if asset.asset_type not in {Asset.AssetType.STOCK, Asset.AssetType.OPTION, Asset.AssetType.CRYPTO}:
            raise UnsupportedAsset(
                f"Alpaca market data is unavailable for asset type {asset.asset_type} ({asset.symbol})"
            )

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
        Get the last price for an asset by calling get_quote and returning the last price.
        """
        quote_data = self.get_quote(asset, quote, exchange)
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

        # Determine timeframe
        timeframe = self._parse_source_timestep(timestep, reverse=True)
        now = dt.datetime.now(self.tzinfo)

        # Handle delay for non-crypto if delay set
        if any(a.asset_type != Asset.AssetType.CRYPTO for a in norm_assets) and isinstance(self._delay, dt.timedelta):
            end_dt = now - self._delay
        else:
            end_dt = now
        if timeshift is not None:
            if not isinstance(timeshift, dt.timedelta):
                raise TypeError("timeshift must be a datetime.timedelta")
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

        # Organize symbols by asset class
        stock_assets: List[Asset] = []
        option_assets: List[Asset] = []
        crypto_assets: List[Asset] = []
        for a in norm_assets:
            if a.asset_type == Asset.AssetType.OPTION:
                option_assets.append(a)
            elif a.asset_type == Asset.AssetType.CRYPTO:
                crypto_assets.append(a)
            else:
                stock_assets.append(a)

        result: Dict[Asset, Bars] = {}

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

        if exchange is not None:
            logger.warning(
                f"the exchange parameter is not implemented for AlpacaData, but {exchange} was passed as the exchange"
            )

        asset, quote = self._sanitize_base_and_quote_asset(asset, quote)

        if not timestep:
            timestep = self.get_timestep()

        df = self._get_dataframe_from_api(
            asset=asset,
            length=length,
            timestep=timestep,
            timeshift=timeshift,
            quote=quote,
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

        timeframe = self._parse_source_timestep(timestep, reverse=True)
        from alpaca.data.enums import Adjustment
        from alpaca.data.requests import CryptoBarsRequest, OptionBarsRequest, StockBarsRequest

        now = dt.datetime.now(self.tzinfo)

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

        # Initialize the historical data client
        from alpaca.data.requests import OptionSnapshotRequest

        client_cls = OptionHistoricalDataClient
        if client_cls is None:
            from alpaca.data.historical import OptionHistoricalDataClient as client_cls

        request = OptionSnapshotRequest(symbol_or_symbols=option_symbol)

        def _fetch_option_snapshot():
            if self.oauth_token:
                client = client_cls(oauth_token=self.oauth_token)
            else:
                client = client_cls(self.api_key, self.api_secret)
            _apply_default_http_timeout(client)
            try:
                return client.get_option_snapshot(request)
            finally:
                _close_client_session(client)

        try:
            snapshots = self._call_option_client_with_retry(
                "get_option_snapshot",
                _fetch_option_snapshot,
                reset_client=False,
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
