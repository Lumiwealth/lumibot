from __future__ import annotations

import math
import re
import threading
import time
from collections import deque

from lumibot._lazy_imports import LazyLogger, LazyModule, lazy_class
from .broker import Broker, LumibotBrokerAPIError
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED  # noqa: F401

# Set up module-specific logger for enhanced logging

logger = LazyLogger(__name__)
TYPE_CHECKING = False
datetime = lazy_class("datetime", "datetime")
timezone = lazy_class("datetime", "timezone")
requests = LazyModule("requests")
Asset = lazy_class("lumibot.entities", "Asset")
Order = lazy_class("lumibot.entities", "Order")
TradovateData = None

if TYPE_CHECKING:
    from lumibot.entities import Position


def colored(*args, **kwargs):
    from termcolor import colored as _colored

    return _colored(*args, **kwargs)


def _position_class():
    from lumibot.entities import Position

    return Position


def _format_exc():
    import traceback

    return traceback.format_exc()


def _random_uniform(*args, **kwargs):
    import random

    return random.uniform(*args, **kwargs)


def _get_tradovate_data_class():
    global TradovateData
    if TradovateData is None:
        from lumibot.data_sources import TradovateData
    return TradovateData

class TradovateAPIError(Exception):
    """Exception raised for errors in the Tradovate API."""
    def __init__(self, message, status_code=None, response_text=None, original_exception=None):
        self.status_code = status_code
        self.response_text = response_text
        self.original_exception = original_exception
        super().__init__(message)

class Tradovate(Broker):
    """
    Tradovate broker that implements connection to the Tradovate API.
    """

    # Single market, limit, stop and stop-limit orders only for now.
    ORDER_SUPPORT = {
        "market": ORDER_NATIVE, "limit": ORDER_NATIVE, "stop": ORDER_NATIVE, "stop_limit": ORDER_NATIVE,
        "trailing_stop": (ORDER_UNSUPPORTED, "Trailing stop orders are not supported by Tradovate in LumiBot. Use a "
                          "stop or stop-limit order instead."),
        "bracket": (ORDER_UNSUPPORTED, "Bracket orders are not supported by Tradovate in LumiBot yet. Submit the "
                    "entry, then submit the stop and target as separate orders."),
        "oto": (ORDER_UNSUPPORTED, "OTO orders are not supported by Tradovate in LumiBot yet. Submit the entry, "
                "then submit the exit as a separate order."),
        "oco": (ORDER_UNSUPPORTED, "OCO orders are not supported by Tradovate in LumiBot yet. Submit the stop and "
                "target as separate orders."),
        "trailing_leg": ORDER_UNSUPPORTED,
        "stop_limit_leg": ORDER_UNSUPPORTED,
    }

    NAME = "Tradovate"
    POLL_EVENT = "poll"

    def __init__(self, config=None, data_source=None, connect_stream=None):
        if config is None:
            config = {}

        is_paper = config.get("IS_PAPER", True)
        self.trading_api_url = "https://demo.tradovateapi.com/v1" if is_paper else "https://live.tradovateapi.com/v1"
        self.market_data_url = config.get("MD_URL", "https://md.tradovateapi.com/v1")
        self.username = config.get("USERNAME")
        self.password = config.get("DEDICATED_PASSWORD")
        self.app_id = config.get("APP_ID", "Lumibot")
        self.app_version = config.get("APP_VERSION", "1.0")
        self.cid = config.get("CID")
        self.sec = config.get("SECRET")
        self.polling_interval = float(config.get("POLLING_INTERVAL", 5.0))
        self._connect_on_init = bool(config.get("CONNECT_ON_INIT", False))
        self._tradovate_connected = False
        self._tradovate_connecting = False
        self._tradovate_connection_lock = threading.RLock()
        self.trading_token = None
        self.market_token = None
        self.has_market_data = False
        self.token_acquired_time = 0
        self.token_lifetime = 4800  # Tradovate tokens expire after 80 minutes
        self.account_spec = None
        self.account_id = None
        self.user_id = None
        self._order_fills: dict[str, dict[str, tuple[float, float]]] = {}
        self._fill_bootstrap_cutoff = datetime.now(timezone.utc)
        self._active_broker_identifiers: Optional[set[str]] = None

        # Configure lightweight in-process rate limiter for REST calls
        self._rate_limit_per_minute = max(int(config.get("RATE_LIMIT_PER_MINUTE", 60)), 1)
        self._rate_limit_window = 60.0
        self._request_times = deque()
        self._request_lock = threading.Lock()

        # Cache for contract lookups to avoid redundant requests
        self._contract_cache: dict[int, dict] = {}

        # Balance sync throttling state
        self._last_balance_sync: Optional[float] = None
        self._cached_balances: Optional[tuple[float, float, float]] = None
        self._balance_cooldown_seconds = max(int(config.get("BALANCE_SYNC_COOLDOWN", 30)), 1)
        self._balance_retry_cooldown = max(int(config.get("BALANCE_RETRY_COOLDOWN", 300)), 30)
        self._balance_backoff_until: Optional[float] = None

        self._validate_config()
        if connect_stream is None:
            connect_stream = self._connect_on_init

        if data_source is None:
            config["TRADING_API_URL"] = self.trading_api_url
            config["MD_URL"] = self.market_data_url
            data_source = _get_tradovate_data_class()(
                config=config,
                trading_token=self.trading_token,
                market_token=self.market_token
            )

        super().__init__(name=self.NAME, data_source=data_source, config=config, connect_stream=connect_stream)

        if self._connect_on_init:
            self._ensure_connected()

    def _order_checkpoint_account_identity(self):
        """Stable account binding for Tradovate order checkpoints across restarts."""
        account_id = getattr(self, "account_id", None)
        if account_id is None:
            try:
                self._ensure_connected()
            except Exception as exc:
                logger.debug("Tradovate account identity unavailable for order checkpoint: %s", type(exc).__name__)
                return None
            account_id = getattr(self, "account_id", None)
        if account_id is None or not str(account_id).strip():
            return None
        api_url = str(getattr(self, "trading_api_url", "") or "").lower()
        environment = "paper" if "demo" in api_url else "live"
        return {
            "account_id": str(account_id).strip(),
            "environment": environment,
        }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _validate_config(self):
        required_fields = {
            "USERNAME": self.username,
            "DEDICATED_PASSWORD": self.password,
            "CID": self.cid,
            "SECRET": self.sec,
        }
        missing = [name for name, value in required_fields.items() if not value]
        if missing:
            raise TradovateAPIError(
                f"Missing required Tradovate credentials: {', '.join(missing)}"
            )

    def _ensure_connected(self):
        if not hasattr(self, "_tradovate_connected"):
            self._tradovate_connected = bool(
                getattr(self, "trading_token", None) and getattr(self, "account_id", None)
            )
        if not hasattr(self, "_tradovate_connecting"):
            self._tradovate_connecting = False
        if not hasattr(self, "_tradovate_connection_lock"):
            self._tradovate_connection_lock = threading.RLock()

        with self._tradovate_connection_lock:
            if self._tradovate_connected:
                return

            self._tradovate_connecting = True
            try:
                tokens = self._get_tokens()
                self.trading_token = tokens["accessToken"]
                self.market_token = tokens["marketToken"]
                self.has_market_data = tokens["hasMarketData"]
                self.token_acquired_time = time.time()
                logger.info(colored("Successfully acquired tokens from Tradovate.", "green"))

                if hasattr(self, "data_source") and self.data_source:
                    self.data_source.trading_token = self.trading_token
                    self.data_source.market_token = self.market_token

                account_info = self._get_account_info(self.trading_token)
                self.account_spec = account_info["accountSpec"]
                self.account_id = account_info["accountId"]
                logger.info(colored(f"Account Info: {account_info}", "green"))

                self.user_id = self._get_user_info(self.trading_token)
                logger.info(colored(f"User ID: {self.user_id}", "green"))
                self._tradovate_connected = True
            except TradovateAPIError as e:
                logger.warning(colored(f"Failed initial connection to Tradovate: {e}", "yellow"))
                logger.warning(colored("Broker connection failed due to rate limiting or authentication.", "yellow"))
                raise e
            finally:
                self._tradovate_connecting = False

    def _throttle_rest(self):
        """Ensure REST calls respect a soft per-minute cap."""
        if self._rate_limit_per_minute <= 0:
            return

        with self._request_lock:
            now = time.time()
            window_start = now - self._rate_limit_window

            # Drop timestamps outside of window
            while self._request_times and self._request_times[0] < window_start:
                self._request_times.popleft()

            if len(self._request_times) >= self._rate_limit_per_minute:
                wait_for = self._rate_limit_window - (now - self._request_times[0])
                wait_for = max(wait_for, 0) + _random_uniform(0.05, 0.25)
                logger.debug(
                    "Tradovate REST throttle triggered; sleeping %.2fs to stay under limit",
                    wait_for,
                )
                time.sleep(wait_for)

                # Recalculate after sleeping
                now = time.time()
                window_start = now - self._rate_limit_window
                while self._request_times and self._request_times[0] < window_start:
                    self._request_times.popleft()

            self._request_times.append(now)

    def _request(self, method: str, url: str, **kwargs):
        """Wrapper around requests.request with throttling."""
        self._throttle_rest()
        return requests.request(method=method, url=url, **kwargs)

    def _get_headers(self, with_auth=True, with_content_type=False):
        """
        Create standard headers for API requests.
        
        Parameters
        ----------
        with_auth : bool
            Whether to include the Authorization header with the trading token
        with_content_type : bool
            Whether to include Content-Type header for JSON requests
            
        Returns
        -------
        dict
            Dictionary of headers for API requests
        """
        if with_auth and not self._tradovate_connecting and not self.trading_token:
            self._ensure_connected()

        headers = {"Accept": "application/json"}
        if with_auth:
            headers["Authorization"] = f"Bearer {self.trading_token}"
        if with_content_type:
            headers["Content-Type"] = "application/json"
        return headers

    def _get_tokens(self):
        """
        Authenticate with Tradovate and obtain the access tokens.
        """
        url = f"{self.trading_api_url}/auth/accesstokenrequest"

        payload = {
            "name": self.username,
            "password": self.password,
            "appId": self.app_id,
            "appVersion": "1.0.0",
            "cid": self.cid,
            "sec": self.sec,
        }
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        try:
            response = self._request("POST", url, json=payload, headers=headers, timeout=30)
            response.raise_for_status()
            data = response.json()

            # Check for authentication errors first. Tradovate answers a refused
            # login with HTTP 200 and an ``errorText`` body, so the transport
            # status says nothing. Carry 401 (Unauthorized) so callers can tell
            # a refused credential from a crash without reading message text.
            if "errorText" in data:
                error_text = data["errorText"]
                raise TradovateAPIError(
                    f"Tradovate authentication failed: {error_text}",
                    status_code=401,
                    response_text=response.text,
                )

            # Check if CAPTCHA is required
            if data.get("p-captcha"):
                p_time = data.get("p-time", 0)
                p_ticket = data.get("p-ticket", "")

                # p-time is in minutes from Tradovate API
                time_unit = "minutes" if p_time != 1 else "minute"

                # Determine correct web login URL
                web_url = "https://tradovate.com/"

                # A login throttle is a wait, not a refused credential: carry 429.
                raise TradovateAPIError(
                    status_code=429,
                    response_text=response.text,
                    message=f"Tradovate API is rate limiting login attempts. "
                    f"Please wait {p_time} {time_unit} before trying again, "
                    f"or log into your Tradovate account through the web interface "
                    f"({web_url}) to clear the restriction immediately."
                )

            access_token = data.get("accessToken")
            market_token = data.get("mdAccessToken")
            has_market_data = data.get("hasMarketData", False)

            if not access_token or not market_token:
                raise TradovateAPIError("Authentication succeeded but tokens are missing.")
            return {"accessToken": access_token, "marketToken": market_token, "hasMarketData": has_market_data}
        except requests.exceptions.RequestException as e:
            raise TradovateAPIError("Authentication failed",
                                     status_code=getattr(e.response, 'status_code', None),
                                     response_text=getattr(e.response, 'text', None),
                                     original_exception=e)

    def _get_account_info(self, trading_token):
        """
        Retrieve account information from Tradovate with retry logic for rate limiting.
        """
        url = f"{self.trading_api_url}/account/list"
        headers = self._get_headers()
        
        max_retries = 5
        retry_delay = 10  # Start with 10 seconds
        
        for attempt in range(max_retries):
            try:
                response = self._request("GET", url, headers=headers)
                
                # Handle rate limiting with exponential backoff
                if response.status_code == 429:
                    if attempt < max_retries - 1:
                        wait_time = retry_delay * (2 ** attempt)  # Exponential backoff
                        logger.warning(f"Rate limited on account list. Waiting {wait_time} seconds before retry {attempt + 1}/{max_retries}")
                        time.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"Account list still rate limited after {max_retries} attempts")
                        raise TradovateAPIError(f"Rate limited after {max_retries} attempts", 
                                                status_code=429,
                                                response_text=response.text)
                
                response.raise_for_status()
                accounts = response.json()
                if isinstance(accounts, list) and accounts:
                    account = accounts[0]
                    return {"accountSpec": account.get("name"), "accountId": account.get("id")}
                else:
                    logger.error(f"No accounts found. Response: {accounts}")
                    raise TradovateAPIError("No accounts found in the account list response.")
            except requests.exceptions.RequestException as e:
                if getattr(e.response, 'status_code', None) != 429:  # Don't log 429s as errors since we handle them
                    logger.error(f"Account list request failed: Status={getattr(e.response, 'status_code', None)}, Response={getattr(e.response, 'text', None)}")
                raise TradovateAPIError("Failed to retrieve account list",
                                         status_code=getattr(e.response, 'status_code', None),
                                         response_text=getattr(e.response, 'text', None),
                                         original_exception=e)

    def _get_user_info(self, trading_token):
        """
        Retrieve user information from Tradovate with retry logic for rate limiting.
        """
        url = f"{self.trading_api_url}/user/list"
        headers = self._get_headers()
        
        max_retries = 5
        retry_delay = 10  # Start with 10 seconds
        
        for attempt in range(max_retries):
            try:
                response = self._request("GET", url, headers=headers)
                
                # Handle rate limiting with exponential backoff
                if response.status_code == 429:
                    if attempt < max_retries - 1:
                        wait_time = retry_delay * (2 ** attempt)  # Exponential backoff
                        logger.warning(f"Rate limited on user list. Waiting {wait_time} seconds before retry {attempt + 1}/{max_retries}")
                        time.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"User list still rate limited after {max_retries} attempts")
                        raise TradovateAPIError(f"Rate limited after {max_retries} attempts", 
                                                status_code=429,
                                                response_text=response.text)
                
                response.raise_for_status()
                users = response.json()
                if isinstance(users, list) and users:
                    user = users[0]
                    return user.get("id")
                else:
                    raise TradovateAPIError("No users found in the user list response.")
            except requests.exceptions.RequestException as e:
                if getattr(e.response, 'status_code', None) != 429:  # Don't log 429s as errors since we handle them
                    logger.error(f"User list request failed: Status={getattr(e.response, 'status_code', None)}, Response={getattr(e.response, 'text', None)}")
                raise TradovateAPIError("Failed to retrieve user list",
                                         status_code=getattr(e.response, 'status_code', None),
                                         response_text=getattr(e.response, 'text', None),
                                     original_exception=e)

    def _check_and_renew_token(self, force: bool = False):
        """
        Check if the token is expired or about to expire and renew it if necessary.
        """
        if not self.trading_token:
            self._ensure_connected()
            return

        current_time = time.time()
        token_age = current_time - self.token_acquired_time

        # Renew token if forced (e.g. after HTTP 401) or older than 90% of its lifetime
        if force or token_age > (self.token_lifetime * 0.9):
            logger.info(colored("Token is about to expire, renewing...", "yellow"))
            try:
                tokens = self._get_tokens()
                self.trading_token = tokens["accessToken"]
                self.market_token = tokens["marketToken"]
                self.has_market_data = tokens["hasMarketData"]
                self.token_acquired_time = time.time()

                # Update the data source tokens if it exists
                if hasattr(self, 'data_source') and self.data_source:
                    self.data_source.trading_token = self.trading_token
                    self.data_source.market_token = self.market_token

                logger.info(colored("Successfully renewed Tradovate tokens.", "green"))
            except Exception as e:
                logger.error(colored(f"Failed to renew tokens: {e}", "red"))
                raise e

    def _handle_api_request(self, request_func, *args, **kwargs):
        """
        Wrapper to handle API requests with automatic token renewal on 401 errors.
        """
        try:
            return request_func(*args, **kwargs)
        except requests.exceptions.HTTPError as e:
            if e.response is not None and e.response.status_code == 401:
                logger.warning(colored("Received 401 error, attempting to renew token...", "yellow"))
                self._check_and_renew_token(force=True)
                # Retry the request once after renewal
                return request_func(*args, **kwargs)
            else:
                raise e

    def _resolve_tradovate_futures_symbol(self, asset) -> str:
        """
        Resolve futures assets to the symbol format expected by Tradovate.

        For continuous contracts this method delegates to
        ``Asset.resolve_continuous_futures_contract`` using a single-digit
        year (e.g., ``MNQZ5``). Specific contracts are normalized to the same
        single-digit year format so that cached data and order routing remain
        consistent.

        Parameters
        ----------
        asset : Asset
            The futures or continuous futures asset to resolve.

        Returns
        -------
        str
            Tradovate-specific futures contract symbol (single-digit year).
        """
        if asset.asset_type == Asset.AssetType.CONT_FUTURE:
            contract = asset.resolve_continuous_futures_contract(year_digits=1)
            return contract

        if asset.asset_type == Asset.AssetType.FUTURE:
            return self._format_tradovate_contract(asset.symbol)

        return asset.symbol

    @staticmethod
    def _format_tradovate_contract(contract: str) -> str:
        """Convert a futures contract symbol to Tradovate's single-digit year format."""
        if not contract:
            return contract

        normalized = contract.replace(".", "").upper()
        match = re.match(r"^([A-Z]+)([FGHJKMNQUVXZ])(\d{1,4})$", normalized)
        if not match:
            return normalized

        root, month_code, year_part = match.groups()
        try:
            year_int = int(year_part)
        except ValueError:
            return normalized

        single_digit_year = year_int % 10
        return f"{root}{month_code}{single_digit_year}"

    def _get_contract_details(self, contract_id: int) -> dict:
        """
        Retrieve contract details for a given contract id from Tradeovate using the /contract/item endpoint.
        
        Endpoint: GET /contract/item?id=<contract_id>
        Response Schema: { "id": int, "name": string, "contractMaturityId": int }
        """
        if contract_id in self._contract_cache:
            return self._contract_cache[contract_id]

        url = f"{self.trading_api_url}/contract/item"
        params = {"id": contract_id}
        headers = self._get_headers()
        try:
            response = self._request("GET", url, params=params, headers=headers)
            response.raise_for_status()
            data = response.json()
            if data:
                self._contract_cache[contract_id] = data
            return data
        except requests.exceptions.RequestException as e:
            raise TradovateAPIError(f"Failed to retrieve contract details for contract {contract_id}",
                                     status_code=getattr(e.response, 'status_code', None),
                                     response_text=getattr(e.response, 'text', None),
                                     original_exception=e)

    def _get_balances_at_broker(self, quote_asset: Asset, strategy) -> tuple:
        """
        Retrieve the account financial snapshot from Tradeovate and compute:
          - Cash balance (totalCashValue)
          - Positions value (netLiq - totalCashValue)
          - Portfolio value (netLiq)
        """
        now = time.time()

        # Respect cooldown between successful refreshes
        if (
            self._last_balance_sync is not None
            and now - self._last_balance_sync < self._balance_cooldown_seconds
            and self._cached_balances is not None
        ):
            logger.debug(
                "Skipping Tradovate balance sync; last refresh %.1fs ago < cooldown",
                now - self._last_balance_sync,
            )
            return self._cached_balances

        # Honor temporary backoff window triggered by repeated 429s
        if self._balance_backoff_until and now < self._balance_backoff_until:
            remaining = self._balance_backoff_until - now
            if self._cached_balances is not None:
                logger.warning(
                    "Tradovate balance sync in cooldown for another %.0fs; using cached snapshot",
                    remaining,
                )
                return self._cached_balances
            logger.warning(
                "Tradovate balance sync in cooldown for another %.0fs but no cached value found",
                remaining,
            )
            # fall through to attempt a fetch so we don't return None

        def _make_request():
            url = f"{self.trading_api_url}/cashBalance/getcashbalancesnapshot"
            headers = self._get_headers(with_content_type=True)
            payload = {"accountId": self.account_id}
            response = self._request("POST", url, json=payload, headers=headers)
            response.raise_for_status()
            return response

        max_retries = 5
        retry_delay = 10  # Start with 10 seconds
        last_status_code: Optional[int] = None
        final_exception: Optional[Exception] = None

        for attempt in range(max_retries):
            try:
                response = self._handle_api_request(_make_request)
                data = response.json()
                cash_balance = data.get("totalCashValue")
                net_liq = data.get("netLiq")
                if cash_balance is None or net_liq is None:
                    raise TradovateAPIError("Missing totalCashValue or netLiq in account financials response.")
                positions_value = net_liq - cash_balance
                portfolio_value = net_liq
                self._cached_balances = (cash_balance, positions_value, portfolio_value)
                self._last_balance_sync = time.time()
                # Successful call clears backoff gate
                self._balance_backoff_until = None
                return cash_balance, positions_value, portfolio_value
            except (requests.exceptions.RequestException, TradovateAPIError) as e:
                status_code = getattr(e.response if hasattr(e, 'response') else None, 'status_code', None)
                last_status_code = status_code
                final_exception = e
                
                # Handle rate limiting with exponential backoff
                if status_code == 429:
                    if attempt < max_retries - 1:
                        wait_time = retry_delay * (2 ** attempt)  # Exponential backoff
                        logger.warning(f"Rate limited on balance retrieval. Waiting {wait_time} seconds before retry {attempt + 1}/{max_retries}")
                        time.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"Balance retrieval still rate limited after {max_retries} attempts")
                        break
                
                # For non-rate-limiting errors or final attempt, raise the error
                raise TradovateAPIError("Failed to retrieve account financials",
                                         status_code=status_code,
                                         response_text=getattr(e.response if hasattr(e, 'response') else None, 'text', None),
                                         original_exception=e)

        # Only reached when retries exhausted (likely due to rate limiting)
        if last_status_code == 429:
            self._balance_backoff_until = time.time() + self._balance_retry_cooldown
            if self._cached_balances is not None:
                logger.warning(
                    "Returning cached Tradovate balances after repeated 429 responses; next live fetch after cooldown"
                )
                return self._cached_balances

        # No cached value to fall back on: re-raise original exception for visibility
        if final_exception:
            raise TradovateAPIError("Failed to retrieve account financials",
                                     status_code=last_status_code,
                                     response_text=getattr(final_exception.response if hasattr(final_exception, 'response') else None, 'text', None),
                                     original_exception=final_exception)

        raise TradovateAPIError("Failed to retrieve account financials")

    def _get_stream_object(self):
        """Return a polling stream to monitor Tradovate orders."""
        from lumibot.trading_builtins import PollingStream

        return PollingStream(self.polling_interval)

    def check_token_expiry(self):
        """
        Public method to proactively check and renew token if needed.
        This can be called periodically by the strategy or trading framework.
        """
        self._check_and_renew_token()

    @staticmethod
    def _parse_tradovate_timestamp(value):
        """Parse a Tradovate ISO-8601 or epoch timestamp into a UTC-aware datetime."""
        if value in (None, ""):
            return None
        if isinstance(value, datetime):
            return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        if isinstance(value, (int, float)):
            ts = float(value)
            if abs(ts) > 1e11:
                ts /= 1000.0
            return datetime.fromtimestamp(ts, tz=timezone.utc)
        if isinstance(value, str):
            raw = value.strip()
            if not raw:
                return None
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        return None

    def _parse_broker_order(self, response: dict, strategy_name: str, strategy_object=None) -> Order:
        """
        Convert a Tradeovate order dictionary into a Lumibot Order object.
        
        Expected Tradeovate fields:
        - id: order id
        - contractId: used to get asset details (for futures, asset_type is "future")
        - orderQty: the quantity
        - action: "Buy" or "Sell" (will be normalized to lowercase)
        - ordStatus: order status; possible values include "Working", "Filled", "PartialFill",
                    "Canceled", "Rejected", "Expired", "Submitted", etc.
        - timestamp / createdAt / updatedAt / filledAt: ISO timestamp strings (UTC)
        - orderType, price, stopPrice, avgFillPrice / avgPx: if provided
        
        This function retrieves contract details (using _get_contract_details) to create an Asset,
        maps raw statuses to Lumibot's expected statuses, converts timestamps into datetime objects,
        populates all price fields, and creates the Order. The quote is set to USD.
        """
        try:
            order_id = response.get("id")
            contract_id = response.get("contractId")
            asset = None
            if contract_id:
                try:
                    contract_details = self._get_contract_details(contract_id)
                    # For Tradeovate futures, assume asset_type is "future" and use the contract's name as the symbol.
                    symbol = contract_details.get("name", "")
                    asset = Asset(symbol=symbol, asset_type=Asset.AssetType.FUTURE)
                except TradovateAPIError as e:
                    # Log as debug instead of error - this is a common occurrence that doesn't need error-level logging
                    logger.debug(f"Could not retrieve contract details for order {order_id}: {e}")

            quantity = response.get("orderQty", 0)
            action = response.get("action", "").lower()
            raw_order_type = str(response.get("orderType") or "market").strip().lower()
            order_type = {
                "stoplimit": Order.OrderType.STOP_LIMIT,
                "stop_limit": Order.OrderType.STOP_LIMIT,
                "trailingstop": Order.OrderType.TRAIL,
                "trailing_stop": Order.OrderType.TRAIL,
                "trailingstoplimit": Order.OrderType.TRAIL,
                "mit": Order.OrderType.STOP,
                "market": Order.OrderType.MARKET,
                "limit": Order.OrderType.LIMIT,
                "stop": Order.OrderType.STOP,
            }.get(raw_order_type, raw_order_type)
            limit_price = response.get("price")
            stop_price = response.get("stopPrice")
            stop_limit_price = limit_price if order_type == Order.OrderType.STOP_LIMIT else None
            avg_fill_price = (
                response.get("avgFillPrice")
                if response.get("avgFillPrice") is not None
                else response.get("avgPx")
                if response.get("avgPx") is not None
                else response.get("fillPrice")
                if response.get("fillPrice") is not None
                else response.get("avgPrice")
            )

            # Map raw status to Lumibot's order status using common aliases.
            raw_status = response.get("ordStatus", "").lower()
            if raw_status in ["working"]:
                status = Order.OrderStatus.OPEN
            elif raw_status in ["filled"]:
                status = Order.OrderStatus.FILLED
            elif raw_status in ["partialfill", "partial_fill", "partially_filled"]:
                status = Order.OrderStatus.PARTIALLY_FILLED
            elif raw_status in ["canceled", "cancelled", "cancel"]:
                status = Order.OrderStatus.CANCELED
            elif raw_status in ["rejected"]:
                status = Order.OrderStatus.ERROR
            elif raw_status in ["expired"]:
                status = Order.OrderStatus.EXPIRED
            elif raw_status in ["submitted", "new", "pending"]:
                status = Order.OrderStatus.NEW
            else:
                status = raw_status

            created_at = self._parse_tradovate_timestamp(
                response.get("createdAt") or response.get("created_at") or response.get("timestamp")
            )
            updated_at = self._parse_tradovate_timestamp(
                response.get("updatedAt")
                or response.get("updated_at")
                or response.get("lastUpdateTimestamp")
                or response.get("timestamp")
            )
            filled_at = self._parse_tradovate_timestamp(
                response.get("filledAt") or response.get("filled_at") or response.get("fillTimestamp")
            )
            if filled_at is None and status == Order.OrderStatus.FILLED:
                filled_at = updated_at or created_at

            # Create the Lumibot Order with full price and timestamp metadata.
            order_obj = Order(
                strategy=strategy_name,
                asset=asset,
                quantity=quantity,
                side=action,
                limit_price=limit_price,
                stop_price=stop_price,
                stop_limit_price=stop_limit_price,
                order_type=order_type,
                identifier=order_id,
                avg_fill_price=avg_fill_price,
                date_created=created_at,
                quote=Asset("USD", asset_type=Asset.AssetType.FOREX),
            )
            order_obj.status = status
            filled_qty = (
                response.get("filledQuantity")
                if response.get("filledQuantity") is not None
                else response.get("cumQty")
            )
            if filled_qty is not None:
                from decimal import Decimal

                filled_dec = Decimal(str(filled_qty))
                if filled_dec > 0:
                    order_obj.filled_quantity = filled_dec
            order_obj.created_at = created_at
            order_obj.updated_at = updated_at
            order_obj.filled_at = filled_at
            order_obj.broker_create_date = created_at
            order_obj.broker_update_date = updated_at
            order_obj.update_raw(response)
            return order_obj
        except Exception as e:
            logger.error(colored(f"Error parsing order: {e}", "red"))
            return None

    def _pull_broker_all_orders(self) -> list:
        """
        Retrieve all orders from Tradeovate via the /order/list endpoint.
        Returns the raw JSON list of orders (dictionaries) without parsing.
        """
        url = f"{self.trading_api_url}/order/list"
        headers = self._get_headers()
        try:
            response = self._request("GET", url, headers=headers)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            raise TradovateAPIError("Failed to retrieve orders",
                                     status_code=getattr(e.response, 'status_code', None),
                                     response_text=getattr(e.response, 'text', None),
                                     original_exception=e)

    def _pull_broker_order(self, identifier: str) -> Order:
        """
        Retrieve a specific order by its order id using the /order/item endpoint.
        """
        url = f"{self.trading_api_url}/order/item"
        params = {"id": identifier}
        headers = self._get_headers()
        try:
            response = self._request("GET", url, params=params, headers=headers)
            response.raise_for_status()
            order_data = response.json()
            order_obj = self._parse_broker_order(order_data, strategy_name="")  # set strategy as needed
            return order_obj
        except requests.exceptions.RequestException as e:
            raise TradovateAPIError(f"Failed to retrieve order {identifier}",
                                     status_code=getattr(e.response, 'status_code', None),
                                     response_text=getattr(e.response, 'text', None),
                                     original_exception=e)

    def _pull_position(self, strategy, asset: Asset) -> Position:
        logger.error(colored(f"Method '_pull_position' for asset {asset} is not yet implemented.", "red"))
        return None

    def _pull_positions(self, strategy) -> list[Position]:
        """
        Retrieve all open positions from Tradeovate via the /position/list endpoint.
        For each returned position, create a Position object.
        Assumes that each position dict contains:
          - 'contractId': the contract identifier to retrieve asset details,
          - 'netPos': the position quantity,
          - 'netPrice': the average fill price.
        The asset is created using contract details retrieved from Tradeovate.
        """
        url = f"{self.trading_api_url}/position/list"
        headers = self._get_headers()
        try:
            response = self._request("GET", url, headers=headers)
            response.raise_for_status()
            positions_data = response.json()
            positions = []
            Position = _position_class()
            for pos in positions_data:
                contract_id = pos.get("contractId")
                if not contract_id:
                    logger.error("No contractId found in position data.")
                    continue
                try:
                    contract_details = self._get_contract_details(contract_id)
                except TradovateAPIError as e:
                    logger.error(colored(f"Failed to retrieve contract details for contractId {contract_id}: {e}", "red"))
                    continue
                # Extract asset details from the contract details.
                # For Tradeovate futures, assume asset_type is "future" and use the contract name as the symbol.
                symbol = contract_details.get("name", "")
                expiration = None
                multiplier = 1  # default multiplier
                asset = Asset(symbol=symbol, asset_type=Asset.AssetType.FUTURE, expiration=expiration, multiplier=multiplier)
                quantity = pos.get("netPos", 0)
                net_price = pos.get("netPrice", 0)
                hold = 0
                available = 0
                position_obj = Position(
                    strategy,
                    asset,
                    quantity,
                    orders=[],
                    hold=hold,
                    available=available,
                    avg_fill_price=net_price
                )
                positions.append(position_obj)
            return positions
        except requests.exceptions.RequestException as e:
            raise TradovateAPIError("Failed to retrieve positions",
                                     status_code=getattr(e.response, 'status_code', None),
                                     response_text=getattr(e.response, 'text', None),
                                     original_exception=e)

    def _register_stream_events(self):
        """Register polling callbacks that mirror the standard lifecycle pipeline."""
        stream = getattr(self, "stream", None)
        if stream is None:
            return

        broker = self

        @stream.add_action(self.POLL_EVENT)
        def on_trade_event_poll():
            try:
                self.do_polling()
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.exception("Tradovate polling failure: %s", exc)

        @stream.add_action(self.NEW_ORDER)
        def on_trade_event_new(order):
            logger.info(f"Tradovate processing NEW order event: {order}")
            try:
                broker._process_trade_event(order, broker.NEW_ORDER)
            except Exception:  # pragma: no cover
                logger.error(_format_exc())

        @stream.add_action(self.FILLED_ORDER)
        def on_trade_event_fill(order, price, filled_quantity):
            logger.info(
                f"Tradovate processing FILLED event: {order} price={price} qty={filled_quantity}"
            )
            try:
                broker._process_trade_event(
                    order,
                    broker.FILLED_ORDER,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier if order.asset else 1,
                )
            except Exception:  # pragma: no cover
                logger.error(_format_exc())

        @stream.add_action(self.PARTIALLY_FILLED_ORDER)
        def on_trade_event_partial(order, price, filled_quantity):
            logger.info(
                f"Tradovate processing PARTIAL event: {order} price={price} qty={filled_quantity}"
            )
            try:
                broker._process_trade_event(
                    order,
                    broker.PARTIALLY_FILLED_ORDER,
                    price=price,
                    filled_quantity=filled_quantity,
                    multiplier=order.asset.multiplier if order.asset else 1,
                )
            except Exception:  # pragma: no cover
                logger.error(_format_exc())

        @stream.add_action(self.CANCELED_ORDER)
        def on_trade_event_cancel(order):
            logger.info(f"Tradovate processing CANCEL event: {order}")
            try:
                broker._process_trade_event(order, broker.CANCELED_ORDER)
            except Exception:  # pragma: no cover
                logger.error(_format_exc())

        @stream.add_action(self.ERROR_ORDER)
        def on_trade_event_error(order, error_msg=None):
            logger.error(f"Tradovate processing ERROR event: {order} msg={error_msg}")
            try:
                broker._process_trade_event(order, broker.ERROR_ORDER, error=error_msg)
            except Exception:  # pragma: no cover
                logger.error(_format_exc())

    def _run_stream(self):
        """Start the polling loop and mark the connection as established."""
        self._stream_established()
        if getattr(self, "stream", None) is None:
            return
        try:
            self.stream._run()
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.exception("Tradovate polling stream terminated unexpectedly: %s", exc)

    # ------------------------------------------------------------------
    # Polling helpers
    # ------------------------------------------------------------------
    def _extract_fill_details(self, raw_order: dict, order: Order) -> tuple[Optional[float], Optional[float]]:
        """Attempt to derive fill price and quantity from a Tradovate order payload."""

        def first_number(*keys):
            for key in keys:
                try:
                    value = float(raw_order.get(key))
                except (TypeError, ValueError):
                    continue
                if value and math.isfinite(value):
                    return value
            return None

        # Limit and stop prices describe the instruction. A partial snapshot's
        # orderQty describes the whole order. Neither confirms an execution.
        price = first_number("avgFillPrice", "filledPrice", "tradePrice")
        quantity = first_number("filledQuantity", "filledQty", "execQuantity", "tradeQuantity")
        if quantity is None and order.is_filled():
            quantity = first_number("orderQty", "quantity")
        identifier = raw_order.get("id") or order.identifier
        if price is not None and quantity is not None and quantity > 0:
            # A subsequent fill list may only show newer IDs. Capture the
            # partial's execution IDs while they're visible, without adding
            # a synthetic ID that would double count a later full list.
            if order.status == Order.OrderStatus.PARTIALLY_FILLED:
                with self._lock:
                    recorded = sum(qty for qty, _ in self._order_fills.get(str(identifier), {}).values())
                if recorded < quantity:
                    self._fetch_recent_fill_details(identifier)
            return price, quantity
        fill_price, fill_qty = self._fetch_recent_fill_details(identifier)
        if quantity is not None and fill_qty != quantity:
            # Snapshot arrived ahead of the matching execution list.
            return None, None
        return fill_price, fill_qty

    def _fetch_recent_fill_details(self, order_identifier) -> tuple[Optional[float], Optional[float]]:
        """Fallback to /fill/list when Tradovate omits fill price/quantity in order payloads."""
        if not order_identifier:
            return None, None

        try:
            params = {"accountId": self.account_id, "orderId": order_identifier}
            response = self._request(
                "GET",
                f"{self.trading_api_url}/fill/list",
                params=params,
                headers=self._get_headers(),
            )
            response.raise_for_status()
            fills = response.json()
        except requests.exceptions.RequestException as exc:
            logger.debug("Tradovate fill lookup failed for order %s: %s", order_identifier, exc)
            return None, None

        if not isinstance(fills, list):
            return None, None

        # /fill/list may repeat old rows or expose only the newest fill.
        # Both paths into polling need the same cumulative total and VWAP.
        key = str(order_identifier)
        with self._lock:
            for fill in fills:
                if str(fill.get("orderId")) != key or fill.get("id") in (None, ""):
                    continue
                timestamp = fill.get("timestamp")
                if timestamp:
                    try:
                        stamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
                    except (TypeError, ValueError, AttributeError):
                        continue
                    if stamp.tzinfo is None:
                        stamp = stamp.replace(tzinfo=timezone.utc)
                    if stamp < self._fill_bootstrap_cutoff:
                        continue
                try:
                    qty, price = float(fill["qty"]), float(fill["price"])
                except (KeyError, TypeError, ValueError):
                    continue
                if not math.isfinite(qty) or qty <= 0 or not math.isfinite(price):
                    continue
                self._order_fills.setdefault(key, {}).setdefault(str(fill["id"]), (qty, price))
            executions = self._order_fills.get(key)
            if not executions:
                return None, None
            total = sum(qty for qty, _ in executions.values())
            return sum(qty * price for qty, price in executions.values()) / total, total

    def do_polling(self):
        """Poll Tradovate REST endpoints to keep order state synchronized."""
        if not self.trading_token or self.account_id is None:
            logger.debug("Skipping Tradovate polling until broker connection is established")
            return

        # Sync positions so position lookups remain accurate.
        try:
            self.sync_positions(None)
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.debug("Tradovate position sync failed during polling: %s", exc)

        try:
            raw_orders = self._pull_broker_all_orders() or []
        except TradovateAPIError as exc:
            logger.error(colored(f"Tradovate polling: failed to retrieve orders ({exc})", "red"))
            return
        except Exception as exc:  # pragma: no cover
            logger.exception("Tradovate polling: unexpected error retrieving orders: %s", exc)
            return

        stored_orders = {
            str(order.identifier): order
            for order in self.get_all_orders()
            if getattr(order, "identifier", None) is not None
        }
        seen_identifiers: set[str] = set()
        active_identifiers: set[str] = set()

        for raw_order in raw_orders:
            try:
                parsed_order = self._parse_broker_order(
                    raw_order,
                    strategy_name=self._strategy_name or (self.NAME if isinstance(self.NAME, str) else "Tradovate"),
                )
            except Exception as exc:  # pragma: no cover
                logger.debug("Tradovate polling: unable to parse order payload: %s", exc)
                continue

            if parsed_order is None or not parsed_order.identifier:
                continue

            identifier = str(parsed_order.identifier)
            seen_identifiers.add(identifier)
            stored_order = stored_orders.get(identifier)

            status = parsed_order.status
            status_str = status.value if isinstance(status, Order.OrderStatus) else str(status).lower()
            is_active_status = (
                status in {Order.OrderStatus.NEW, Order.OrderStatus.OPEN}
                or status_str in {"new", "submitted", "open", "working", "pending"}
            )
            if is_active_status:
                active_identifiers.add(identifier)

            if stored_order is None:
                logger.debug(f"Tradovate polling: discovered new order {identifier} (status={parsed_order.status})")
                if is_active_status:
                    self.stream.dispatch(self.NEW_ORDER, order=parsed_order)
                price = quantity = None
                if status in (Order.OrderStatus.FILLED, Order.OrderStatus.PARTIALLY_FILLED):
                    price, quantity = self._extract_fill_details(raw_order, parsed_order)

                if (status == Order.OrderStatus.FILLED or status_str == "filled") and price is not None and quantity is not None:
                    self.stream.dispatch(self.FILLED_ORDER, order=parsed_order, price=price, filled_quantity=quantity)
                elif (status == Order.OrderStatus.PARTIALLY_FILLED or status_str in {"partialfill", "partial_fill", "partially_filled"}) and price is not None and quantity is not None:
                    self.stream.dispatch(
                        self.PARTIALLY_FILLED_ORDER,
                        order=parsed_order,
                        price=price,
                        filled_quantity=quantity,
                    )
                elif status == Order.OrderStatus.CANCELED or status_str in {"canceled", "cancelled", "cancel"}:
                    self.stream.dispatch(self.CANCELED_ORDER, order=parsed_order)
                elif status == Order.OrderStatus.ERROR or status_str in {"error", "rejected"}:
                    error_msg = raw_order.get("failureText") or raw_order.get("failureReason")
                    self.stream.dispatch(self.ERROR_ORDER, order=parsed_order, error_msg=error_msg)
                continue

            # Terminal snapshots remain in the order list. A status without
            # processed executions still needs the normal reconciliation path.
            if status == Order.OrderStatus.FILLED and stored_order.is_filled():
                processed = max(
                    sum(t.quantity for t in stored_order.transactions),
                    getattr(stored_order, "_broker_synced_filled_quantity", 0),
                )
                if processed > 0 and processed == stored_order.quantity == parsed_order.quantity:
                    continue

            # Refresh stored order attributes for downstream consumers.
            if parsed_order.limit_price is not None:
                stored_order.limit_price = parsed_order.limit_price
            if parsed_order.stop_price is not None:
                stored_order.stop_price = parsed_order.stop_price
            if parsed_order.avg_fill_price:
                stored_order.avg_fill_price = parsed_order.avg_fill_price
            if parsed_order.quantity:
                stored_order.quantity = parsed_order.quantity

            # Venue IDs are integers in snapshots and strings at submit.
            # Polls report cumulative totals, including repeated partial statuses.
            if status in (Order.OrderStatus.FILLED, Order.OrderStatus.PARTIALLY_FILLED):
                price, quantity = self._extract_fill_details(raw_order, parsed_order)
                if price is not None and quantity is not None:
                    self._reconcile_cumulative_execution(
                        stored_order, quantity, price, terminal=status == Order.OrderStatus.FILLED,
                        raw=raw_order,
                    )
            elif not parsed_order.equivalent_status(stored_order):
                if status == Order.OrderStatus.CANCELED or status_str in {"canceled", "cancelled", "cancel"}:
                    self.stream.dispatch(self.CANCELED_ORDER, order=stored_order)
                elif status == Order.OrderStatus.ERROR or status_str in {"error", "rejected"}:
                    error_msg = raw_order.get("failureText") or raw_order.get("failureReason")
                    self.stream.dispatch(self.ERROR_ORDER, order=stored_order, error_msg=error_msg)
                else:
                    if is_active_status:
                        self.stream.dispatch(self.NEW_ORDER, order=stored_order)

        # Any active order missing from the broker response likely completed; reconcile as canceled.
        for order in list(self.get_all_orders()):
            identifier = getattr(order, "identifier", None)
            if not identifier:
                continue
            if str(identifier) not in seen_identifiers and order.is_active():
                fill_price, fill_qty = self._fetch_recent_fill_details(identifier)
                if fill_qty:
                    if fill_price is not None:
                        if (order.transactions or getattr(order, "_broker_synced_filled_quantity", 0)
                                or fill_qty != order.quantity):
                            self._reconcile_cumulative_execution(
                                order, fill_qty, fill_price, terminal=fill_qty == order.quantity,
                            )
                        else:
                            self.stream.dispatch(
                                self.FILLED_ORDER, order=order, price=float(fill_price), filled_quantity=float(fill_qty),
                            )
                    # An incomplete fill list cannot prove the remainder was canceled.
                    continue

                logger.debug(
                    f"Tradovate polling: order {identifier} missing from broker response; dispatching CANCEL to reconcile."
                )
                self.stream.dispatch(self.CANCELED_ORDER, order=order)

        if self._first_iteration:
            self._first_iteration = False

        self._active_broker_identifiers = active_identifiers

    # ------------------------------------------------------------------
    # Order management overrides
    # ------------------------------------------------------------------
    def _mark_order_inactive_locally(self, order: Order, status: str):
        """Update internal tracking lists without dispatching noisy lifecycle logs."""
        identifier = getattr(order, "identifier", None)
        if not identifier:
            return

        safe_lists = (
            self._new_orders,
            self._unprocessed_orders,
            self._partially_filled_orders,
            self._placeholder_orders,
        )
        for safe_list in safe_lists:
            safe_list.remove(identifier, key="identifier")

        if status == self.CANCELED_ORDER:
            self._canceled_orders.remove(identifier, key="identifier")
            order.status = self.CANCELED_ORDER
            order.set_canceled()
            self._canceled_orders.append(order)
        elif status == self.FILLED_ORDER:
            self._filled_orders.remove(identifier, key="identifier")
            order.status = self.FILLED_ORDER
            order.set_filled()
            self._filled_orders.append(order)
        else:
            order.status = status

    def cancel_open_orders(self, strategy, orders: list[Order] | None = None):
        """Cancel only the orders that are still active on Tradovate; prune the rest silently."""
        tracked_orders_source = orders if orders is not None else self.get_tracked_orders(strategy)
        tracked_orders = [order for order in tracked_orders_source if order.is_active()]
        if not tracked_orders:
            self.logger.info("cancel_open_orders(strategy=%s) -> no active orders tracked", strategy)
            return

        active_ids = getattr(self, "_active_broker_identifiers", None)
        if active_ids is None:
            active_ids = self._refresh_active_identifiers_snapshot()
        orders_to_cancel: list[Order] = []
        stale_count = 0

        for order in tracked_orders:
            identifier = getattr(order, "identifier", None)
            identifier_str = str(identifier) if identifier is not None else None
            if identifier_str is not None and identifier_str not in active_ids:
                stale_count += 1
                self._mark_order_inactive_locally(order, self.CANCELED_ORDER)
                continue
            orders_to_cancel.append(order)

        if stale_count:
            self.logger.debug(
                "Tradovate cancel_open_orders removed %d stale local orders not present at broker for strategy=%s",
                stale_count,
                strategy,
            )

        if not orders_to_cancel:
            self.logger.info("cancel_open_orders(strategy=%s) -> nothing to cancel after pruning", strategy)
            return

        order_ids = [
            getattr(order, "identifier", None)
            or getattr(order, "id", None)
            or getattr(order, "order_id", None)
            for order in orders_to_cancel
        ]
        self.logger.info(
            "cancel_open_orders(strategy=%s) -> active=%d ids=%s",
            strategy,
            len(orders_to_cancel),
            order_ids,
        )
        self.cancel_orders(orders_to_cancel)

    def _refresh_active_identifiers_snapshot(self) -> set[str]:
        """Retrieve latest open orders from Tradovate to seed the active-id cache."""
        active_ids: set[str] = set()
        try:
            payloads = self._pull_broker_all_orders() or []
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.debug("Tradovate active id refresh failed: %s", exc)
            self._active_broker_identifiers = active_ids
            return active_ids

        for payload in payloads:
            order_id = payload.get("id")
            if order_id is None:
                continue
            status = str(payload.get("ordStatus", "")).lower()
            if status in {"working", "pending", "submitted", "new", "open"}:
                active_ids.add(str(order_id))

        self._active_broker_identifiers = active_ids
        return active_ids

    def _submit_order(self, order: Order) -> Order:
        """
        Submit an order to Tradeovate.

        This method takes an Order object, extracts necessary details, builds the payload,
        and sends it to the Tradeovate API to place the order. On success, the order status
        is updated to 'submitted' and the raw response is attached to the order. Otherwise, 
        the order is marked with an error.
        """
        # Placed as asked, or refused with a plain error. Never silently send a
        # different order: a trailing stop sent as Market, or a bracket sent
        # without its exits, leaves the position unprotected.
        if order.order_class in (
            Order.OrderClass.BRACKET, Order.OrderClass.OTO, Order.OrderClass.OCO, Order.OrderClass.MULTILEG
        ) or order.child_orders:
            order.set_error(LumibotBrokerAPIError(
                f"{order.order_class} orders are not supported by Tradovate in LumiBot yet. Submit the "
                "entry, then submit the stop and target as separate orders."
            ))
            return order
        if order.order_type == Order.OrderType.MARKET:
            order_type = "Market"
        elif order.order_type == Order.OrderType.LIMIT:
            order_type = "Limit"
        elif order.order_type == Order.OrderType.STOP:
            order_type = "Stop"
        elif order.order_type == Order.OrderType.STOP_LIMIT:
            order_type = "StopLimit"
        else:
            order.set_error(LumibotBrokerAPIError(
                f"{order.order_type} orders are not supported by Tradovate in LumiBot. Use a stop or "
                "stop-limit order instead."
            ))
            return order

        self._ensure_connected()

        # Pre-submission validation
        if not self.account_spec or not self.account_id:
            error_msg = "Account information not properly initialized"
            logger.error(error_msg)
            order.set_error(error_msg)
            return order

        # Check if we have valid tokens
        if not hasattr(self, 'trading_token') or not self.trading_token:
            error_msg = "Trading token not available - authentication may have failed"
            logger.error(error_msg)
            order.set_error(error_msg)
            return order

        # Determine the action based on the order side
        action = "Buy" if order.is_buy_order() else "Sell"

        # Extract symbol from the order's asset and handle continuous futures conversion
        if order.asset.asset_type == order.asset.AssetType.CONT_FUTURE:
            # For continuous futures, resolve to the specific contract symbol using Tradovate format
            symbol = self._resolve_tradovate_futures_symbol(order.asset)
            logger.info(f"Resolved continuous future {order.asset.symbol} -> {symbol}")
        else:
            symbol = order.asset.symbol


        # Build the payload with numeric values sent as numbers and booleans as True/False.
        payload = {
            "accountSpec": self.account_spec,
            "accountId": self.account_id,
            "action": action,
            "symbol": symbol,
            # Convert order.quantity to an integer rather than a float.
            "orderQty": int(order.quantity),
            "orderType": order_type,
            "isAutomated": True
        }
        # If a limit price is specified for limit orders, include it.
        if order.limit_price is not None:
            payload["price"] = float(order.limit_price)
        # Tradovate's StopLimit carries its limit in `price` (documented: "a
        # Stop-Limit will require a price and a stopPrice"); LumiBot keeps it in
        # stop_limit_price.
        if order_type == "StopLimit" and order.stop_limit_price is not None:
            payload["price"] = float(order.stop_limit_price)
        # Similarly, include stop price if specified.
        if order.stop_price is not None:
            payload["stopPrice"] = float(order.stop_price)

        url = f"{self.trading_api_url}/order/placeorder"
        headers = self._get_headers(with_content_type=True)


        try:
            response = self._request("POST", url, json=payload, headers=headers)
            response.raise_for_status()
            data = response.json()

            # Check if the response indicates a failure
            if data.get('failureReason') or data.get('failureText'):
                failure_reason = data.get('failureReason', 'Unknown')
                failure_text = data.get('failureText', 'No details provided')
                error_message = f"Order rejected by Tradovate: {failure_reason} - {failure_text}"
                logger.error(error_message)

                # Add additional context for common errors
                if 'Access is denied' in failure_text:
                    logger.error("Possible causes: Account not authorized for trading, market closed, or insufficient permissions")
                elif 'UnknownReason' in failure_reason:
                    logger.error("Possible causes: Invalid symbol, market hours, account restrictions, or order parameters")

                order.set_error(error_message)
                return order
            else:
                # Order was successful
                order.status = Order.OrderStatus.SUBMITTED
                order.update_raw(data)
                order_id = (
                    data.get("orderId")
                    or data.get("id")
                    or (data.get("order") or {}).get("id")
                    or (data.get("orders") or {}).get("id")
                )
                if order_id is not None:
                    order.set_identifier(str(order_id))

                if hasattr(self, "_new_orders"):
                    try:
                        self._process_trade_event(order, self.NEW_ORDER)
                    except Exception:  # pragma: no cover - defensive
                        logger.error(_format_exc())
                return order

        except requests.exceptions.RequestException as e:
            error_message = f"Failed to submit order: {getattr(e.response, 'status_code', None)}, {getattr(e.response, 'text', None)}"
            logger.error(error_message)
            order.set_error(error_message)
            return order

    def cancel_order(self, order) -> None:
        """Cancel an order at Tradovate and propagate lifecycle events."""
        self._ensure_connected()

        target_order = None
        identifier = None

        if isinstance(order, Order):
            target_order = order
            identifier = order.identifier
        else:
            identifier = order

        if not identifier:
            raise ValueError("Order identifier is not set; unable to cancel order.")

        try:
            order_id_value = int(identifier)
        except (TypeError, ValueError):
            order_id_value = identifier

        payload = {
            "accountSpec": self.account_spec,
            "accountId": self.account_id,
            "orderId": order_id_value,
        }
        url = f"{self.trading_api_url}/order/cancelorder"
        headers = self._get_headers(with_content_type=True)

        try:
            response = self._request("POST", url, json=payload, headers=headers)
            response.raise_for_status()
        except requests.exceptions.RequestException as exc:
            logger.error(
                colored(
                    f"Tradovate cancel failed for order {identifier}: "
                    f"{getattr(exc.response, 'status_code', None)} {getattr(exc.response, 'text', None)}",
                    "red",
                )
            )
            raise TradovateAPIError(
                "Failed to cancel Tradovate order",
                status_code=getattr(exc.response, "status_code", None),
                response_text=getattr(exc.response, "text", None),
                original_exception=exc,
            ) from exc

        if target_order is None:
            target_order = self.get_tracked_order(identifier, use_placeholders=True)

        if target_order is not None and getattr(self, "stream", None) is not None:
            self.stream.dispatch(self.CANCELED_ORDER, order=target_order)

    def _pull_all_orders(self, strategy_name, strategy_object) -> list[Order]:
        """Return all open and recent Tradovate orders, including on initial sync / restart / reconnect."""
        orders = super()._pull_all_orders(strategy_name, strategy_object)
        if getattr(self, "_first_iteration", False):
            self._first_iteration = False
        return orders

    def _modify_order(self, order: Order, limit_price: Union[float, None] = None,
                      stop_price: Union[float, None] = None):
        logger.error(colored(f"Method '_modify_order' for order {order} is not yet implemented.", "red"))
        return None

    def get_historical_account_value(self) -> dict:
        logger.error(colored("Method 'get_historical_account_value' is not yet implemented.", "red"))
        return {}
