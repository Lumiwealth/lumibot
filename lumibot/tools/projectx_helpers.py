"""
ProjectX Helper Utilities for Lumibot Integration

This module provides the core ProjectX API client and streaming functionality
integrated into Lumibot's architecture based on the actual working Project X library.
"""

import math
import os
import time
import logging
import threading
import warnings
from datetime import datetime
from typing import Callable, Optional, Dict, List

import pandas as pd
import pytz
import requests

from lumibot.tools.lumibot_logger import get_logger

# Suppress SSL deprecation warnings from third-party websocket library
warnings.filterwarnings("ignore", category=DeprecationWarning, module="websocket")
warnings.filterwarnings("ignore", category=DeprecationWarning, message="ssl.PROTOCOL_TLS is deprecated")
warnings.filterwarnings("ignore", category=DeprecationWarning, message="websockets.legacy is deprecated")
warnings.filterwarnings("ignore", category=DeprecationWarning, message="websockets.client.connect is deprecated")
warnings.filterwarnings("ignore", category=DeprecationWarning, message="websockets.client.WebSocketClientProtocol is deprecated")

logger = get_logger(__name__)

def _configured_quote_wait() -> float | None:
    """Seconds a short-lived read process waits for a live quote, or None for the normal wait.

    A closed market sends one old snapshot and no update, so a quote read waits out its whole
    budget and then returns that snapshot with its original time. Trading processes do not set
    LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS and keep the normal wait.
    """
    try:
        seconds = float(os.environ.get("LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS", ""))
    except ValueError:
        return None
    return seconds if math.isfinite(seconds) and seconds > 0 else None


# SignalR imports - will be imported when needed
try:
    from signalrcore.hub_connection_builder import HubConnectionBuilder
    SIGNALR_AVAILABLE = True
except ImportError:
    SIGNALR_AVAILABLE = False


class _SignalRCredentialFilter(logging.Filter):
    """Retain SDK diagnostics without its token/Authorization debug values."""
    def filter(self, record):
        import re
        message = record.getMessage()
        message = re.sub(r"auth function result[^\n]*", "auth function result [redacted]", message)
        message = re.sub(r"(Bearer\s+)[^'\"\s,}]+", r"\1[redacted]", message, flags=re.I)
        message = re.sub(r"(access_token=)[^&\s]+", r"\1[redacted]", message, flags=re.I)
        record.msg, record.args = message, ()
        return True



class ProjectXAccountInactiveError(RuntimeError):
    """Raised when a ProjectX broker has no active tradable accounts (e.g. canTrade=False or expired subscription)."""


def _projectx_firm_display_name(firm: str | None) -> str:
    key = str(firm or "").strip().upper()
    if key == "TOPSTEPX":
        return "TopstepX"
    if not key:
        return "ProjectX"
    return key.title() if key.isupper() else str(firm).strip()


class ProjectXAuth:
    """ProjectX Authentication module using Lumibot config pattern"""
    
    @staticmethod
    def get_auth_token(config: dict) -> str:
        """Get authentication token using configuration dict from Lumibot"""
        auth_url = "api/auth/loginkey"
        
        username = config.get("username")
        api_key = config.get("api_key")
        base_url = config.get("base_url")
        
        # Validate required credentials are present
        missing_vars = []
        if not username:
            missing_vars.append("username")
        if not api_key:
            missing_vars.append("api_key")
        if not base_url:
            missing_vars.append("base_url")
        
        if missing_vars:
            raise ValueError(f"Missing required configuration: {', '.join(missing_vars)}")
        
        payload = {
            "userName": username,
            "apiKey": api_key,
        }
        
        try:
            full_url = f"{base_url}{auth_url}"
            response = requests.post(full_url, json=payload)
            auth_resp = response.json()
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Request error: {e}")
            return None
        except ValueError as e:
            logger.error(f"JSON decode error: {e}")
            return None
        
        # Return None if authentication failed
        if not auth_resp.get("success"):
            error_code = auth_resp.get("errorCode")
            error_message = auth_resp.get("errorMessage", "No error message provided")
            logger.error(f"Authentication failed - Error Code: {error_code}, Message: {error_message}")
            return None
        
        return auth_resp.get("token")


class ProjectXStreaming:
    """Authenticated user and market hubs with observable connection state."""

    def __init__(self, config: dict, token: str, account_id: int = None):
        if not SIGNALR_AVAILABLE:
            raise ImportError("signalrcore library is required for ProjectX streaming")
        sdk_logger = logging.getLogger("SignalRCoreClient")
        if not any(isinstance(item, _SignalRCredentialFilter) for item in sdk_logger.filters):
            sdk_logger.addFilter(_SignalRCredentialFilter())
        self.config = config
        self.firm = config.get("firm")
        self.token = token
        self.token_provider = None
        self.account_id = account_id
        self.base_url = (config.get("streaming_base_url") or config.get("base_url")).rstrip('/')
        self.user_hub_url = f"{self.base_url}/hubs/user"
        self.market_hub_url = f"{self.base_url}/hubs/market"
        self.user_connection = None
        self.market_connection = None
        self.is_user_connected = False
        self.is_market_connected = False
        self._user_ready = threading.Event()
        self._market_ready = threading.Event()
        self._start_lock = threading.RLock()
        self._quote_lock = threading.RLock()
        self._quotes = {}
        self._quote_events = {}
        self._quote_contracts = set()
        self._quote_subscription_times = {}
        self._subscribe_user = False
        self.on_account_update = None
        self.on_order_update = None
        self.on_position_update = None
        self.on_trade_update = None
        self.logger = get_logger(f"ProjectXStreaming_{self.firm}")

    def _access_token(self):
        if self.token_provider is not None:
            self.token = self.token_provider()
        return self.token

    def _build_hub(self, url):
        return (HubConnectionBuilder()
                .with_url(url, options={"access_token_factory": self._access_token})
                .with_automatic_reconnect({"type": "raw", "keep_alive_interval": 10,
                                          "reconnect_interval": 5, "max_attempts": 5})
                .build())

    def start_user_hub(self) -> bool:
        with self._start_lock:
            if (self.is_user_connected and self.user_connection is not None
                    and self.user_connection.transport.is_connected()):
                return True
            self._user_ready.clear()
            try:
                if self.user_connection is not None:
                    self.user_connection.stop()
                self.user_connection = self._build_hub(self.user_hub_url)
                self.user_connection.on_open(self._on_user_hub_open)
                self.user_connection.on_reconnect(self._on_user_hub_open)
                self.user_connection.on_close(self._on_user_hub_close)
                self.user_connection.on_error(self._on_user_hub_error)
                for event, handler in (("GatewayUserAccount", self._handle_account_update),
                                       ("GatewayUserOrder", self._handle_order_update),
                                       ("GatewayUserPosition", self._handle_position_update),
                                       ("GatewayUserTrade", self._handle_trade_update)):
                    self.user_connection.on(event, handler)
                self.user_connection.start()
                if not self._user_ready.wait(self.config.get("streaming_connect_timeout", 10)):
                    self.user_connection.stop()
                    self.is_user_connected = False
                    self.logger.warning("User hub did not establish a connection")
                return self.is_user_connected
            except Exception as exc:
                self._on_user_hub_close()
                self.logger.error("User hub connection failed (%s)", type(exc).__name__)
                return False

    def _on_user_hub_open(self):
        self.is_user_connected = True
        if self._subscribe_user and not self.subscribe_all(self.account_id):
            self.is_user_connected = False
            return
        self._user_ready.set()

    def _on_user_hub_close(self):
        self.is_user_connected = False
        self._user_ready.clear()

    def _on_user_hub_error(self, data):
        self._on_user_hub_close()
        self.logger.error("ProjectX user hub reported an error")

    def _handle_account_update(self, *args):
        if self.on_account_update:
            self.on_account_update(args[0] if args else None)

    def _handle_order_update(self, *args):
        if self.on_order_update:
            self.on_order_update(args[0] if args else None)

    def _handle_position_update(self, *args):
        if self.on_position_update:
            self.on_position_update(args[0] if args else None)

    def _handle_trade_update(self, *args):
        if self.on_trade_update:
            self.on_trade_update(args[0] if args else None)

    def subscribe_all(self, account_id: int = None) -> bool:
        if account_id is not None:
            self.account_id = account_id
        self._subscribe_user = True
        if not self.is_user_connected or self.user_connection is None:
            return False
        try:
            self.user_connection.send('SubscribeAccounts', [])
            if self.account_id is not None:
                for topic in ('SubscribeOrders', 'SubscribePositions', 'SubscribeTrades'):
                    self.user_connection.send(topic, [self.account_id])
            return True
        except Exception as exc:
            self._on_user_hub_close()
            self.logger.warning("User subscriptions failed (%s)", type(exc).__name__)
            return False

    def start_market_hub(self) -> bool:
        with self._start_lock:
            if (self.is_market_connected and self.market_connection is not None
                    and self.market_connection.transport.is_connected()):
                return True
            self._market_ready.clear()
            try:
                if self.market_connection is not None:
                    self.market_connection.stop()
                self.market_connection = self._build_hub(self.market_hub_url)
                self.market_connection.on_open(self._on_market_hub_open)
                self.market_connection.on_reconnect(self._on_market_hub_open)
                self.market_connection.on_close(self._on_market_hub_close)
                self.market_connection.on_error(self._on_market_hub_error)
                self.market_connection.on('GatewayQuote', self._handle_quote)
                self.market_connection.start()
                if not self._market_ready.wait(self.config.get("streaming_connect_timeout", 10)):
                    self.market_connection.stop()
                    self.is_market_connected = False
                    self.logger.warning("Market hub did not establish a connection")
                return self.is_market_connected
            except Exception as exc:
                self._on_market_hub_close()
                self.logger.error("Market hub connection failed (%s)", type(exc).__name__)
                return False

    def _on_market_hub_open(self):
        self.is_market_connected = True
        try:
            with self._quote_lock:
                contracts = tuple(self._quote_contracts)
                for contract_id in contracts:
                    self._quote_subscription_times[contract_id] = pd.Timestamp.now(tz='UTC')
            for contract_id in contracts:
                self.market_connection.send('SubscribeContractQuotes', [contract_id])
            self._market_ready.set()
        except Exception as exc:
            self._on_market_hub_close()
            self.logger.warning("Market subscriptions failed (%s)", type(exc).__name__)

    def _on_market_hub_close(self):
        self.is_market_connected = False
        self._market_ready.clear()
        with self._quote_lock:
            self._quotes.clear()
            self._quote_subscription_times.clear()
            for event in self._quote_events.values():
                event.clear()

    def _on_market_hub_error(self, data):
        self._on_market_hub_close()
        self.logger.error("ProjectX market hub reported an error")

    def _handle_quote(self, *args):
        values = args[0] if len(args) == 1 and isinstance(args[0], (list, tuple)) else args
        if len(values) != 2:
            return
        contract_id, payload = values
        if not isinstance(contract_id, str) or not isinstance(payload, dict):
            return
        with self._quote_lock:
            prior = self._quotes.get(contract_id, {})
            prior.update(payload)
            self._quotes[contract_id] = prior
            self._quote_events.setdefault(contract_id, threading.Event()).set()

    def get_market_quote(self, contract_id: str, timeout: float = 10):
        if not self.start_market_hub():
            return None
        deadline = time.monotonic() + timeout
        with self._quote_lock:
            first_subscription = contract_id not in self._quote_contracts
            self._quote_contracts.add(contract_id)
            if first_subscription:
                self._quote_subscription_times[contract_id] = pd.Timestamp.now(tz='UTC')
            event = self._quote_events.setdefault(contract_id, threading.Event())
        if first_subscription:
            try:
                self.market_connection.send('SubscribeContractQuotes', [contract_id])
            except Exception as exc:
                with self._quote_lock:
                    self._quote_contracts.discard(contract_id)
                    self._quote_subscription_times.pop(contract_id, None)
                self.logger.warning("Quote subscription failed (%s)", type(exc).__name__)
                return None
        while True:
            received = event.is_set() or event.wait(max(0, deadline - time.monotonic()))
            with self._quote_lock:
                payload = self._quotes.get(contract_id)
                payload = dict(payload) if payload else None
                subscribed_at = self._quote_subscription_times.get(contract_id)
                source_time = pd.to_datetime((payload or {}).get('timestamp'), utc=True, errors='coerce')
                initial_snapshot = (subscribed_at is not None and pd.notna(source_time)
                                    and source_time < subscribed_at)
                if not initial_snapshot or not received:
                    if not initial_snapshot:
                        self._quote_subscription_times.pop(contract_id, None)
                    return payload
                # Subscribe can replay an old snapshot before live GatewayQuote
                # updates. Wait within the original budget without relabeling it.
                # Clearing under the quote lock cannot lose a concurrent update.
                event.clear()

    def stop(self):
        self._subscribe_user = False
        for connection in (self.user_connection, self.market_connection):
            if connection is not None:
                connection.stop()
        self._on_user_hub_close()
        self._on_market_hub_close()


class ProjectX:
    """Main ProjectX API Client - Direct port of working Project X library"""
    
    def __init__(self, config: dict, token: str):
        self.config = config
        self.firm = config.get("firm")
        self.token = token
        self.base_url = config.get("base_url")
        
        if not self.base_url:
            raise ValueError(f"Base URL not found in config")
        
        if not self.base_url.endswith('/'):
            self.base_url += '/'
            
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json"
        }
        
        self.logger = get_logger(f"ProjectXClient_{self.firm}")
    
    def get_streaming_client(self, account_id: int = None) -> ProjectXStreaming:
        """Get streaming client instance"""
        return ProjectXStreaming(self.config, self.token, account_id)
    
    def _post(self, url, **kwargs):
        # A definitive 401 rejects the request before order acceptance. Never replay
        # order writes after a timeout or an ambiguous server/network failure.
        provider = getattr(self, "token_provider", None)
        if provider is not None:
            self.token = provider()
            self.headers["Authorization"] = f"Bearer {self.token}"
        response = requests.post(url, headers=self.headers, **kwargs)
        refresher = getattr(self, "token_refresher", None)
        if response.status_code == 401 and refresher is not None:
            self.token = refresher()
            self.headers["Authorization"] = f"Bearer {self.token}"
            response = requests.post(url, headers=self.headers, **kwargs)
        return response

    # ProjectX answers bursts with HTTP 429. Read calls wait and try again a few
    # times (honoring Retry-After, capped so a strategy never stalls long).
    # Order writes (place, modify, cancel) never use this: a write is sent once.
    READ_RATE_LIMIT_ATTEMPTS = 3
    READ_RATE_LIMIT_MAX_WAIT_SECONDS = 10.0

    def _read_post(self, url, **kwargs):
        attempts = self.READ_RATE_LIMIT_ATTEMPTS
        response = None
        for attempt in range(1, attempts + 1):
            response = self._post(url, **kwargs)
            if response.status_code != 429 or attempt == attempts:
                return response
            wait = float(attempt)
            retry_after = (getattr(response, "headers", None) or {}).get("Retry-After")
            try:
                if retry_after is not None:
                    wait = float(retry_after)
            except (TypeError, ValueError):
                pass
            wait = max(0.0, min(wait, self.READ_RATE_LIMIT_MAX_WAIT_SECONDS))
            self.logger.warning(
                f"ProjectX rate limited (HTTP 429) on {url.rsplit('/', 2)[-2:]}; "
                f"retry {attempt}/{attempts - 1} in {wait:.1f}s"
            )
            time.sleep(wait)
        return response

    @staticmethod
    def _http_error(response):
        reason = getattr(response, "reason", None) or ""
        return f"HTTP {response.status_code} {reason}".strip()

    def account_search(self, only_active_accounts: bool = True, timeout: float = 15.0) -> dict:
        """Returns a list of accounts for the user"""
        url = f"{self.base_url}api/account/search"
        
        payload = {
            "onlyActiveAccounts": only_active_accounts,
        }
        
        try:
            self.logger.debug(f"API Request: POST {url}")
            self.logger.debug(f"Request Data: {payload}")
            
            response = self._read_post(url, json=payload, timeout=timeout)
            
            self.logger.debug(f"Response Status: {response.status_code}")
            
            if response.status_code == 200:
                result = response.json()
                accounts = result.get("accounts") if isinstance(result, dict) else None
                self.logger.debug(
                    f"Account search returned success={result.get('success') if isinstance(result, dict) else None}, "
                    f"count={len(accounts) if isinstance(accounts, list) else 0}"
                )
                return result
            else:
                self.logger.error(f"API request failed: {response.status_code} {response.reason}")
                self.logger.debug(f"Error Response Text: {response.text}")
                return {"success": False, "error": self._http_error(response)}
                
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Request error: {e}")
            return {"success": False, "error": str(e)}
    
    def position_search_open(self, account_id: int) -> dict:
        """Search for open positions in an account"""
        url = f"{self.base_url}api/position/searchopen"
        
        payload = {
            "accountId": account_id,
        }
        
        try:
            # Light rate limiting
            import time
            time.sleep(0.05)  # 50ms delay between requests
            
            self.logger.debug(f"API Request: POST {url}")
            self.logger.debug(f"Request Data: {payload}")
            
            response = self._read_post(url, json=payload, timeout=10)
            
            self.logger.debug(f"Response Status: {response.status_code}")
            
            if response.status_code == 200:
                result = response.json()
                position_count = len(result.get("positions", [])) if result.get("success") else 0
                self.logger.debug(f"Retrieved {position_count} positions")
                return result
            else:
                self.logger.error(f"API request failed: {response.status_code} {response.reason}")
                return {"success": False, "error": self._http_error(response)}
                
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Request error: {e}")
            return {"success": False, "error": str(e)}
    
    def order_search(self, account_id: int, start_datetime: str, end_datetime: str = None) -> dict:
        """Search for orders in an account"""
        url = f"{self.base_url}api/order/search"
        
        payload = {
            "accountId": account_id,
            "startTimeStamp": start_datetime,
        }
        if end_datetime:
            payload["endTimeStamp"] = end_datetime
        
        try:
            # Light rate limiting
            import time
            time.sleep(0.05)  # 50ms delay between requests
            
            self.logger.debug(f"API Request: POST {url}")
            self.logger.debug(f"Request Data: {payload}")
            
            response = self._read_post(url, json=payload, timeout=10)
            
            self.logger.debug(f"Response Status: {response.status_code}")
            
            if response.status_code == 200:
                result = response.json()
                # Don't log huge order lists in detail 
                order_count = len(result.get("orders", [])) if result.get("success") else 0
                self.logger.debug(f"Retrieved {order_count} orders")
                return result
            else:
                self.logger.error(f"API request failed: {response.status_code} {response.reason}")
                return {"success": False, "error": self._http_error(response)}
                
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Request error: {e}")
            return {"success": False, "error": str(e)}
    
    def order_search_open(self, account_id: int) -> dict:
        """Working orders of an account, whatever their age, in one request."""
        url = f"{self.base_url}api/order/searchOpen"
        try:
            response = self._read_post(url, json={"accountId": account_id}, timeout=10)
            if response.status_code == 200:
                return response.json()
            self.logger.error(f"API request failed: {response.status_code} {response.reason}")
            return {"success": False, "error": self._http_error(response)}
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Request error: {e}")
            return {"success": False, "error": str(e)}

    def trade_search(self, account_id: int, start_timestamp: str, end_timestamp: str = None) -> dict:
        """Search for trades in an account - trades are ground truth for fills"""
        url = f"{self.base_url}api/trade/search"
        
        payload = {
            "accountId": account_id,
            "startTimestamp": start_timestamp,
        }
        if end_timestamp:
            payload["endTimestamp"] = end_timestamp
        
        try:
            # Light rate limiting
            import time
            time.sleep(0.05)  # 50ms delay between requests
            
            self.logger.debug(f"API Request: POST {url}")
            self.logger.debug(f"Request Data: {payload}")
            
            response = self._read_post(url, json=payload, timeout=10)
            
            self.logger.debug(f"Response Status: {response.status_code}")
            
            if response.status_code == 200:
                result = response.json()
                # Don't log huge trade lists in detail 
                trade_count = len(result.get("trades", [])) if result.get("success") else 0
                self.logger.debug(f"Retrieved {trade_count} trades")
                return result
            else:
                self.logger.error(f"API request failed: {response.status_code} {response.reason}")
                return {"success": False, "error": self._http_error(response)}
                
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Request error: {e}")
            return {"success": False, "error": str(e)}
    
    def order_place(self, account_id: int, contract_id: str, type: int, side: int, size: int,
                   limit_price: float = None, stop_price: float = None, trail_price: float = None,
                   custom_tag: str = None, linked_order_id: int = None) -> dict:
        """Place an order for a contract"""
        url = f"{self.base_url}api/order/place"
        
        from decimal import Decimal, InvalidOperation
        try:
            value = Decimal(str(size))
            if not value.is_finite() or value <= 0 or value != value.to_integral_value():
                raise ValueError("ProjectX futures quantities must be positive whole contracts")
            size_int = int(value)
        except (InvalidOperation, TypeError):
            raise ValueError("ProjectX futures quantities must be positive whole contracts") from None

        # Remove None values to avoid API model binding issues
        def _clean(d: dict) -> dict:
            return {k: v for k, v in d.items() if v is not None}

        base_payload = _clean({
            "accountId": account_id,
            "contractId": contract_id,
            "type": type,
            "side": side,
            "size": size_int,
            "limitPrice": limit_price,
            "stopPrice": stop_price,
            "trailPrice": trail_price,
            "customTag": custom_tag,
            "linkedOrderId": linked_order_id,
        })

        # Log the outgoing request (compact)
        self.logger.debug(f"ProjectX.order_place payload: {base_payload}")

        def _post(json_payload):
            return self._post(url, json=json_payload, timeout=10)

        def _receipt(response):
            try:
                data = response.json()
            except ValueError:
                data = {"success": False, "error": f"Non-JSON response {response.status_code}"}
            if not isinstance(data, dict):
                data = {"success": False, "error": "Malformed order response", "response": data}
            return {**data, "_projectx_http_status": response.status_code}

        try:
            response = _post(base_payload)
            data = _receipt(response)
            if response.status_code == 200 and data.get("success") is True:
                return data

            # Only a structured HTTP400 model-validation rejection proves the
            # first payload could not place an order. Pending/server/transport
            # failures must never trigger another placement handoff.
            errors = data.get("errors")
            needs_wrapper = (response.status_code == 400 and 'errorCode' not in data
                and isinstance(errors, dict) and bool({'request', '$.size'} & errors.keys()))
            if needs_wrapper:
                self.logger.info("Retrying order_place with wrapped 'request' payload structure")
                retry_response = _post({"request": base_payload})
                retry_data = _receipt(retry_response)
                if retry_response.status_code == 200 and retry_data.get("success") is True:
                    return retry_data
                return {"success": False, "error": retry_data, "first_attempt": data,
                        "_projectx_http_status": retry_response.status_code}
            return data

        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error placing order: {e}")
            return {"success": False, "error": str(e)}
    
    def order_cancel(self, account_id: int, order_id: int) -> dict:
        """Cancel an order"""
        url = f"{self.base_url}api/order/cancel"
        payload = {"accountId": account_id, "orderId": order_id}
        try:
            response = self._post(url, json=payload, timeout=10)
            try:
                data = response.json()
            except ValueError:
                data = {"success": False, "error": f"Non-JSON response {response.status_code}"}
            return data
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error cancelling order: {e}")
            return {"success": False, "error": str(e)}

    def order_modify(self, account_id: int, order_id: int, size: int = None, limit_price: float = None,
                     stop_price: float = None, trail_price: float = None) -> dict:
        """Modify an existing order"""
        url = f"{self.base_url}api/order/modify"
        payload = {
            "accountId": account_id,
            "orderId": order_id,
            "size": size,
            "limitPrice": limit_price,
            "stopPrice": stop_price,
            "trailPrice": trail_price,
        }
        # Remove None values to avoid API model binding issues
        payload = {k: v for k, v in payload.items() if v is not None}
        try:
            response = self._post(url, json=payload, timeout=10)
            try:
                data = response.json()
            except ValueError:
                data = {"success": False, "error": f"Non-JSON response {response.status_code}"}
            return data
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error modifying order: {e}")
            return {"success": False, "error": str(e)}

    def contract_search(self, search_text: str, live: bool = False, timeout: float = 15.0) -> dict:
        """Search for contracts by name"""
        url = f"{self.base_url}api/contract/search"
        
        payload = {
            "searchText": search_text,
            "live": live,
        }
        
        try:
            response = self._read_post(url, json=payload, timeout=timeout)
            return response.json()
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error: {e}")
            return {"success": False, "error": str(e)}
    
    def contract_search_id(self, contract_id: str) -> dict:
        """Get contract details by ID"""
        url = f"{self.base_url}api/contract/searchbyid"
        
        payload = {
            "contractId": contract_id,
        }
        
        try:
            # Light rate limiting
            import time
            time.sleep(0.05)  # 50ms delay between requests
            
            response = self._read_post(url, json=payload, timeout=10)
            
            if response.status_code == 200:
                try:
                    result = response.json()
                    return result
                except ValueError as json_error:
                    self.logger.error(f"JSON parsing error for contract {contract_id}: {json_error}")
                    self.logger.error(f"Raw response: {response.text[:200]}...")
                    return {"success": False, "error": "Invalid JSON response"}
            else:
                self.logger.error(f"Contract lookup failed: {response.status_code} {response.reason}")
                return {"success": False, "error": self._http_error(response)}
                
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error getting contract details: {e}")
            return {"success": False, "error": str(e)}
    
    def history_retrieve_bars(self, contract_id: str, start_datetime: str | datetime, end_datetime: str | datetime,
                             unit: int, unit_number: int, limit: int = 1000,
                             include_partial_bar: bool = True, live: bool = False,
                             is_est: bool = True) -> pd.DataFrame:
        """Retrieve historical bars for a contract"""
        url = f"{self.base_url}api/history/retrievebars"

        # Convert timezone if needed (handle both str and datetime inputs)
        if is_est:
            start_datetime = _to_utc_iso(start_datetime, is_est=True)
            end_datetime = _to_utc_iso(end_datetime, is_est=True)
        else:
            start_datetime = _to_utc_iso(start_datetime, is_est=False)
            end_datetime = _to_utc_iso(end_datetime, is_est=False)
        
        payload = {
            "contractId": contract_id,
            "startTime": start_datetime,
            "endTime": end_datetime,
            "unit": unit,
            "unitNumber": unit_number,
            "limit": limit,
            "includePartialBar": include_partial_bar,
            "live": live,
        }
        
        try:
            response = self._read_post(url, json=payload)
            result = response.json()
            
            if not result.get("success"):
                self.logger.error(f"Historical data request failed: {result}")
                return pd.DataFrame()
            
            # Convert to DataFrame
            df = pd.DataFrame(result.get("bars"), index=None)
            
            if df.empty:
                return df
            
            # Convert timestamps
            # ProjectX mixes times with and without fractional seconds in one
            # response; ISO8601 parses each value instead of inferring one format.
            df["t"] = pd.to_datetime(df["t"], utc=True, format="ISO8601").dt.tz_convert("America/New_York")
            
            # Filter by date range
            df = df[
                (df["t"] >= pd.to_datetime(start_datetime))
                & (df["t"] <= pd.to_datetime(end_datetime))
            ]

            # Map ProjectX column names to standard OHLCV format
            column_mapping = {
                'o': 'open',
                'h': 'high', 
                'l': 'low',
                'c': 'close',
                'v': 'volume',
                't': 'datetime',
            }
            
            # Rename columns to standard format
            df.rename(columns=column_mapping, inplace=True)
            
            # Reorder columns to standard format
            standard_columns = ["datetime", "open", "high", "low", "close", "volume"]
            available_columns = [col for col in standard_columns if col in df.columns]
            extra_columns = [col for col in df.columns if col not in standard_columns]
            df = df[available_columns + extra_columns]

            # Sort and reset index
            df.sort_values(by=["datetime"], inplace=True)
            df.reset_index(drop=True, inplace=True)
            
            return df
            
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error: {e}")
            return pd.DataFrame()


def projectx_order_placement_outcome(response):
    """Classify structured Place receipts; False alone does not prove rejection.

    https://gateway.docs.projectx.com/docs/api-reference/order/order-place/
    Codes 6 (pending) and 7 (unknown), transport errors and wrapper failures
    retain uncertainty. Never infer remote effects from an exception message.
    """
    if not isinstance(response, dict) or 'first_attempt' in response:
        return 'unknown'
    http_status = response.get('_projectx_http_status')
    if '_projectx_http_status' in response and (type(http_status) is not int or http_status != 200):
        return 'unknown'
    code = response.get('errorCode')
    valid_code = 'errorCode' not in response or type(code) is int
    if response.get('success') is True and valid_code and ('errorCode' not in response or code == 0):
        identifier = response.get('orderId')
        if not isinstance(identifier, bool) and str(identifier).isdigit() and int(identifier) > 0:
            return 'accepted'
    if response.get('success') is False and type(code) is int and code in {1, 2, 3, 4, 5, 8, 9, 10}:
        return 'rejected'
    return 'unknown'


class ProjectXOrderSubmissionError(Exception):
    """Preserve a failed/uncertain Place receipt without losing its effect certainty."""
    def __init__(self, response):
        self.response = response
        self.outcome = projectx_order_placement_outcome(response)
        super().__init__(f"Failed to place order: {response}")


class ProjectXClient:
    """
    ProjectX Client wrapper for Lumibot integration
    
    This is the main interface that Lumibot brokers will use.
    """
    
    def __init__(self, config: dict):
        """Initialize ProjectX client with broker configuration"""
        self.config = config
        self.firm = config.get("firm")
        
        # Setup logging
        self.logger = get_logger(f"ProjectXClient_{self.firm}")
        
        # Get authentication token
        self.token = ProjectXAuth.get_auth_token(config)
        if not self.token:
            raise Exception(f"Failed to authenticate with {self.firm}")
        
        # Initialize ProjectX API client
        self._auth_lock = threading.RLock()
        self.api = ProjectX(config, self.token)
        self.api.token_provider = self._ensure_auth_token
        self.api.token_refresher = self._refresh_auth_token
        
        # Streaming client
        self.streaming = None
        
        # Cache for contract details to reduce API calls
        self._contract_cache = {}
        self._contract_live_flags: Dict[str, bool] = {}
        
        # Enhanced caching
        self._account_cache = None
        self._account_cache_time = 0
        self._positions_cache = None
        self._positions_cache_time = 0
        self._positions_cache_key = None
        self._orders_cache = None
        self._orders_cache_time = 0
        self._orders_cache_key = None
        self._cache_ttl = 5  # seconds

    def _drop_order_cache(self):
        # A read right after an order write must see the write, not the list
        # cached a moment before it (a cancel confirmed against the old list
        # still showed the order working).
        self._orders_cache = None
        self._orders_cache_key = None

    def search_open_orders(self, account_id: int) -> List[Dict]:
        """Working orders of the account, whatever their age (Order/searchOpen)."""
        response = self.api.order_search_open(account_id)
        if response and response.get("success"):
            return list(response.get("orders") or [])
        detail = (response or {}).get("errorMessage") or (response or {}).get("error") or response
        raise RuntimeError(f"ProjectX working orders unavailable: {detail}")
    
    def _refresh_auth_token(self):
        with self._auth_lock:
            token = ProjectXAuth.get_auth_token(self.config)
            if not token:
                raise RuntimeError("ProjectX session renewal failed")
            self.token = token
            self.api.token = token
            self.api.headers["Authorization"] = f"Bearer {token}"
            if self.streaming is not None:
                self.streaming.token = token
                for hub in (self.streaming.user_connection, self.streaming.market_connection):
                    if hub is None:
                        continue
                    hub.token = token
                    hub.headers["Authorization"] = f"Bearer {token}"
                    transport = getattr(hub, "transport", None)
                    if transport is not None:
                        transport.token = token
                        transport.headers["Authorization"] = f"Bearer {token}"
            return token

    def _ensure_auth_token(self):
        # Expiry is a scheduling hint only; the provider still validates the JWT.
        import base64
        import json
        try:
            encoded = self.token.split('.')[1]
            claims = json.loads(base64.urlsafe_b64decode(encoded + '=' * (-len(encoded) % 4)))
            expiry = claims.get('exp')
        except (ValueError, TypeError, IndexError):
            expiry = None
        if isinstance(expiry, (int, float)) and expiry <= time.time() + 60:
            return self._refresh_auth_token()
        return self.token

    def get_accounts(self) -> List[Dict]:
        """Get list of available accounts"""
        # Use cached data only if non-empty and fresh (never cache an empty accounts list).
        if (self._account_cache and
            time.time() - self._account_cache_time < self._cache_ttl):
            self.logger.debug(f"🚀 Using cached account data")
            return self._account_cache

        response = self.api.account_search()
        if response and response.get("success"):
            accounts = response.get("accounts", [])
            if not accounts:
                self.logger.debug("ProjectX account_search returned empty active accounts list; retrying once")
                time.sleep(0.5)
                response = self.api.account_search()
                if response and response.get("success"):
                    accounts = response.get("accounts", [])
                else:
                    raise Exception(f"Failed to retrieve accounts: {response}")
            if accounts:
                self._account_cache = accounts
                self._account_cache_time = time.time()
            return accounts
        else:
            raise Exception(f"Failed to retrieve accounts: {response}")

    def get_preferred_account_id(self) -> int:
        """Get preferred account ID - use configured preferred account or highest balance"""
        accounts = self.get_accounts()

        self.logger.debug(f"Found {len(accounts)} accounts: {[acc.get('name', 'Unknown') for acc in accounts]}")

        # First priority: Use specifically configured preferred account name
        raw_preferred = self.config.get("preferred_account_name")
        preferred_name = str(raw_preferred).strip() if raw_preferred is not None else ""
        if preferred_name:
            self.logger.info(f"Looking for preferred account: {preferred_name}")
            for account in accounts:
                account_name = str(account.get("name") or "").strip()
                if account_name == preferred_name:
                    account_id = account.get('id')
                    account_balance = account.get('balance', 0)
                    self.logger.info(f"✅ Using preferred account: {preferred_name} (ID: {account_id}, Balance: ${account_balance:,.2f})")
                    return account_id

            active_names = ", ".join(str(acc.get("name") or "Unknown").strip() for acc in accounts)
            matched_inactive = None
            try:
                diag_response = self.api.account_search(only_active_accounts=False)
                if isinstance(diag_response, dict) and diag_response.get("success"):
                    for acc in diag_response.get("accounts") or []:
                        if str(acc.get("name") or "").strip() == preferred_name:
                            matched_inactive = acc
                            break
            except Exception as exc:
                self.logger.debug(f"Diagnostic inactive account search failed: {type(exc).__name__}")

            if matched_inactive is not None:
                raise ValueError(
                    f"Preferred account '{preferred_name}' is inactive or not tradable on ProjectX "
                    f"(canTrade={matched_inactive.get('canTrade')}); active accounts: [{active_names}]. "
                    "Update or reconnect your ProjectX account."
                )

            raise ValueError(
                f"Preferred account '{preferred_name}' was not found among active accounts [{active_names}]; "
                "no other account was selected. Update your saved preferred account name."
            )

        if not accounts:
            raise Exception("No accounts found")

        # Fallback: Select account with highest balance
        selected_account = max(accounts, key=lambda x: x.get('balance', 0))
        account_id = selected_account.get('id')
        account_name = selected_account.get('name', 'Unknown')
        account_balance = selected_account.get('balance', 0)

        self.logger.info(f"✅ Selected highest balance account: {account_name} (ID: {account_id}, Balance: ${account_balance:,.2f})")
        return account_id
    
    def get_account_balance(self, account_id: int) -> Dict:
        """Get account balance and details"""
        accounts = self.get_accounts()
        for account in accounts:
            if account.get('id') == account_id:
                balance = account.get('balance', 0)
                return {
                    'cash': balance,
                    'equity': balance,  # For futures, equity = cash when no positions
                    'buying_power': balance,  # Assume same as cash for futures
                    'account_value': balance
                }
        raise Exception(f"Account {account_id} not found")
    
    def get_positions(self, account_id: int) -> List[Dict]:
        """Get open positions with caching"""
        # Use cached data if available and fresh
        if (self._positions_cache is not None and self._positions_cache_key == account_id and
            time.time() - self._positions_cache_time < self._cache_ttl):
            self.logger.debug(f"🚀 Using cached positions data")
            return self._positions_cache
        
        response = self.api.position_search_open(account_id)
        if response and response.get("success"):
            positions = response.get("positions", [])
            # Update cache
            self._positions_cache = positions
            self._positions_cache_key = account_id
            self._positions_cache_time = time.time()
            return positions
        elif response and response.get("error") == "Rate limited":
            # For rate limiting, return cached data if available, otherwise empty list
            if self._positions_cache is not None and self._positions_cache_key == account_id:
                return self._positions_cache
            raise RuntimeError("ProjectX positions unavailable: rate limited")
        else:
            raise Exception(f"Failed to retrieve positions: {response}")
    
    def get_orders(self, account_id: int, start_date: str = None, end_date: str = None) -> List[Dict]:
        """Get orders within date range with caching"""
        cache_key = (account_id, start_date, end_date)
        if not start_date:
            # Default to last 30 days
            from datetime import datetime, timedelta
            start_date = (datetime.now() - timedelta(days=30)).isoformat()
        
        # Use cached data if available and fresh
        if (self._orders_cache is not None and self._orders_cache_key == cache_key and
            time.time() - self._orders_cache_time < self._cache_ttl):
            self.logger.debug(f"🚀 Using cached orders data")
            return self._orders_cache
        
        response = self.api.order_search(account_id, start_date, end_date)
        if response and response.get("success"):
            orders = response.get("orders", [])
            # Update cache
            self._orders_cache = orders
            self._orders_cache_key = cache_key
            self._orders_cache_time = time.time()
            return orders
        elif response and response.get("error") == "Rate limited":
            # For rate limiting, return cached data if available, otherwise empty list
            if self._orders_cache is not None and self._orders_cache_key == cache_key:
                return self._orders_cache
            raise RuntimeError("ProjectX orders unavailable: rate limited")
        else:
            raise Exception(f"Failed to retrieve orders: {response}")
    
    def place_order(self, account_id: int, contract_id: str, side: str, quantity: int, 
                   order_type: int, price: float = None) -> Dict:
        """Place a trading order"""
        # Convert side to ProjectX format
        side_map = {"BUY": 0, "SELL": 1}
        side_int = side_map.get(side.upper())
        if side_int is None:
            raise ValueError(f"Invalid side: {side}")
        
        self._drop_order_cache()
        response = self.api.order_place(
            account_id=account_id,
            contract_id=contract_id,
            type=order_type,
            side=side_int,
            size=quantity,
            limit_price=price if order_type == 1 else None  # Only set price for limit orders
        )
        
        if projectx_order_placement_outcome(response) == 'accepted':
            return response
        raise ProjectXOrderSubmissionError(response)
    
    def cancel_order(self, account_id: int, order_id: str) -> bool:
        """Cancel an order"""
        self._drop_order_cache()
        response = self.api.order_cancel(account_id, int(order_id))
        return response and response.get("success", False)
    
    def order_modify(self, account_id: int, order_id: int, size: int = None, 
                    limit_price: float = None, stop_price: float = None, trail_price: float = None) -> Dict:
        """Modify an existing order - definitely supported by ProjectX API"""
        # ProjectX certainly does support order modification
        self._drop_order_cache()
        response = self.api.order_modify(
            account_id=account_id,
            order_id=order_id,
            size=size,
            limit_price=limit_price,
            stop_price=stop_price,
            trail_price=trail_price
        )
        if response and response.get("success"):
            return response
        else:
            raise Exception(f"Failed to modify order: {response}")
    
    def get_historical_data(self, contract_id: str, start_time: str, end_time: str,
                           timeframe: str = "1minute") -> pd.DataFrame:
        """Get historical price data"""
        # Parse timeframe
        if timeframe == "1minute":
            unit, unit_number = 2, 1
        elif timeframe == "5minute":
            unit, unit_number = 2, 5
        elif timeframe == "1hour":
            unit, unit_number = 3, 1
        elif timeframe == "1day":
            unit, unit_number = 4, 1
        else:
            unit, unit_number = 2, 1  # Default to 1 minute
        
        df = self.api.history_retrieve_bars(
            contract_id=contract_id,
            start_datetime=start_time,
            end_datetime=end_time,
            unit=unit,
            unit_number=unit_number,
            live=self.get_contract_live_flag(contract_id),
        )
        
        return df
    
    def history_retrieve_bars(self, contract_id: str, start_datetime: str | datetime, end_datetime: str | datetime,
                             unit: int, unit_number: int, limit: int = 1000,
                             include_partial_bar: bool = True, live: bool = False,
                             is_est: bool = True) -> pd.DataFrame:
        """Direct access to history_retrieve_bars - wrapper to API method"""
        return self.api.history_retrieve_bars(
            contract_id=contract_id,
            start_datetime=start_datetime, 
            end_datetime=end_datetime,
            unit=unit,
            unit_number=unit_number,
            limit=limit,
            include_partial_bar=include_partial_bar,
            live=live,
            is_est=is_est
        )
    
    def _record_contract_live_flags(self, contracts, live_flag: bool) -> None:
        """Record feed provenance for returned contracts so history uses the matching feed."""
        if not isinstance(contracts, list):
            return
        for contract in contracts:
            if isinstance(contract, dict) and contract.get("id"):
                self._contract_live_flags[str(contract["id"])] = live_flag

    def get_contract_live_flag(self, contract_id: str) -> bool:
        """Return whether a resolved contract came from the live or sim ProjectX contract feed."""
        if contract_id in self._contract_live_flags:
            return self._contract_live_flags[contract_id]
        return bool(self.config.get("live", False))

    def search_contracts(self, search_text: str, live: Optional[bool] = None) -> List[Dict]:
        """Search for contracts"""
        use_live = bool(self.config.get("live", False)) if live is None else bool(live)
        response = self.api.contract_search(search_text, live=use_live)
        if response and response.get("success"):
            contracts = response.get("contracts", [])
            self._record_contract_live_flags(contracts, use_live)
            return contracts
        raise Exception(f"Failed to search contracts: {response}")

    def order_search(self, account_id: int, start_date: str = None, end_date: str = None, 
                    start_datetime: str = None, end_datetime: str = None) -> List[Dict]:
        """Search for orders - alias for get_orders with flexible parameter names"""
        # Handle both parameter name formats for compatibility
        start = start_datetime or start_date
        end = end_datetime or end_date
        return self.get_orders(account_id, start, end)
    
    def order_place(self, account_id: int, contract_id: str, type: int, side: int, size: int,
                   limit_price: float = None, stop_price: float = None, trail_price: float = None,
                   custom_tag: str = None, linked_order_id: int = None) -> dict:
        """Place an order for a contract - matches original ProjectX API"""
        self._drop_order_cache()
        response = self.api.order_place(
            account_id=account_id,
            contract_id=contract_id,
            type=type,
            side=side,
            size=size,
            limit_price=limit_price,
            stop_price=stop_price,
            trail_price=trail_price,
            custom_tag=custom_tag,
            linked_order_id=linked_order_id
        )
        
        if projectx_order_placement_outcome(response) == 'accepted':
            return response
        raise ProjectXOrderSubmissionError(response)
    
    def contract_search(self, search_text: str, live: Optional[bool] = None) -> dict:
        """Search for contracts - direct API wrapper"""
        use_live = bool(self.config.get("live", False)) if live is None else bool(live)
        response = self.api.contract_search(search_text, live=use_live)
        if isinstance(response, dict) and response.get("success"):
            self._record_contract_live_flags(response.get("contracts", []), use_live)
        return response
    
    def contract_search_id(self, contract_id: str) -> dict:
        """Get contract by ID - direct API wrapper"""
        return self.api.contract_search_id(contract_id)
    
    def get_contract_details(self, contract_id: str) -> Dict:
        """Get contract details by contract ID"""
        # Check cache first
        if contract_id in self._contract_cache:
            return self._contract_cache[contract_id]
        
        response = self.api.contract_search_id(contract_id)
        if response and response.get("success"):
            contracts = response.get("contracts", [])
            contract_details = response.get("contract") or (contracts[0] if contracts else None)
            if isinstance(contract_details, dict):
                # Cache the result
                self._contract_cache[contract_id] = contract_details
                return contract_details
            else:
                # No contracts found
                return {}
        elif response and response.get("error") in ["Rate limited", "Invalid JSON response"]:
            # Don't cache errors, but return empty dict gracefully
            return {}
        else:
            # For other errors, return empty dict instead of raising exception
            return {}
    
    def _raise_if_account_inactive_for_market_data(self, symbol: str) -> None:
        """Diagnose empty ProjectX contract searches: inactive/expired accounts return contracts: []."""
        try:
            active_resp = self.api.account_search(only_active_accounts=True)
        except Exception as exc:
            self.logger.debug("Diagnostic active account search failed (%s)", type(exc).__name__)
            return
        if not isinstance(active_resp, dict) or not active_resp.get("success"):
            return
        active_accounts = active_resp.get("accounts")
        if not isinstance(active_accounts, list) or len(active_accounts) > 0:
            return

        firm_label = _projectx_firm_display_name(self.firm)
        raw_preferred = self.config.get("preferred_account_name")
        preferred_name = str(raw_preferred).strip() if raw_preferred is not None else ""
        matched_inactive = None
        if preferred_name:
            try:
                all_resp = self.api.account_search(only_active_accounts=False)
                if isinstance(all_resp, dict) and all_resp.get("success"):
                    for acc in all_resp.get("accounts") or []:
                        if str(acc.get("name") or "").strip() == preferred_name:
                            matched_inactive = acc
                            break
            except Exception as exc:
                self.logger.debug("Diagnostic inactive account search failed (%s)", type(exc).__name__)

        if matched_inactive is not None:
            raise ProjectXAccountInactiveError(
                f"Preferred account '{preferred_name}' is inactive or not tradable on ProjectX "
                f"(canTrade={matched_inactive.get('canTrade')}); active accounts: []. "
                f"Activate or renew a Practice, Combine, or Funded account on {firm_label}, "
                f"then reconnect your {firm_label} account."
            )
        raise ProjectXAccountInactiveError(
            f"No active tradable accounts were found on {firm_label} (active accounts: []), "
            f"so {firm_label} cannot provide futures market data for {symbol}. "
            f"Activate or renew a Practice, Combine, or Funded account on {firm_label}, "
            f"then reconnect your {firm_label} account."
        )

    def find_contract_by_symbol(self, symbol: str, expiration=None) -> str:
        """Find contract ID by searching for symbol using Asset class continuous futures logic"""
        try:
            from lumibot.entities import Asset
            
            symbol_upper = symbol.upper()
            self.logger.info(f"🔍 Searching for contract: {symbol} -> {symbol_upper}")

            primary_live = bool(self.config.get("live", False))

            def matches(contract):
                name = str(contract.get('name') or contract.get('symbol') or contract.get('Symbol') or '').upper()
                if not (name == symbol_upper or name.startswith(symbol_upper)):
                    return False
                # Searching ES can also return MES; only match the requested root.
                suffix = name[len(symbol_upper):]
                if suffix and (suffix[0] not in 'FGHJKMNQUVXZ' or not suffix[1:].isdigit()):
                    return False
                if expiration is not None:
                    month = 'FGHJKMNQUVXZ'[expiration.month - 1]
                    cid = str(contract.get('contractId') or contract.get('id') or contract.get('ContractId') or '')
                    return (cid.endswith(f'.{month}{expiration.year % 100:02d}')
                            or name in {f'{symbol_upper}{month}{expiration.year}',
                                        f'{symbol_upper}{month}{expiration.year % 100:02d}',
                                        f'{symbol_upper}{month}{expiration.year % 10}'})
                return contract.get('activeContract', contract.get('active', True)) is not False

            # Search using the contract search API, trying the configured live flag first and
            # falling back to the alternate live flag so live-only accounts still resolve contracts.
            self.logger.info(f"🔍 Searching via API for: {symbol}")
            found_any_via_api = False
            for try_live in (primary_live, not primary_live):
                try:
                    contracts = (
                        self.search_contracts(symbol)
                        if try_live == primary_live
                        else self.search_contracts(symbol, live=try_live)
                    )
                except Exception as search_e:
                    self.logger.error(f"❌ API search failed (live={try_live}): {search_e}")
                    continue
                if contracts:
                    found_any_via_api = True
                    self.logger.info(f"📋 Found {len(contracts)} contracts via search")
                    matching = [contract for contract in contracts if matches(contract)]
                    if matching:
                        contract = matching[0]
                        contract_id = (contract.get('contractId') or contract.get('id')
                                       or contract.get('ContractId') or '')
                        if contract_id:
                            self._contract_cache[contract_id] = contract
                            self._contract_live_flags[contract_id] = try_live
                            return contract_id
            if not found_any_via_api:
                self.logger.warning(f"⚠️ No contracts found via API search, falling back to search Asset logic")

            if expiration is not None:
                self.logger.warning("No contract matched requested expiration for %s", symbol)
                self._raise_if_account_inactive_for_market_data(symbol_upper)
                return ''

            # Asset month codes are search hints, never an execution contract ID.
            try:
                asset = Asset(symbol_upper, asset_type=Asset.AssetType.CONT_FUTURE)
                for candidate in asset.get_potential_futures_contracts():
                    for contract in self.search_contracts(candidate):
                        name = str(contract.get('name') or contract.get('symbol') or '').upper()
                        if name == candidate.upper():
                            cid = contract.get('id') or contract.get('contractId')
                            if cid:
                                self._contract_cache[cid] = contract
                                self._contract_live_flags[cid] = primary_live
                                return cid
            except Exception as exc:
                self.logger.debug("Contract candidate search failed (%s)", type(exc).__name__)

            self._raise_if_account_inactive_for_market_data(symbol_upper)
            self.logger.error(f"❌ No contract found for symbol: {symbol}")
            return ''
            
        except ProjectXAccountInactiveError:
            raise
        except Exception as e:
            self.logger.error(f"Error finding contract for symbol {symbol}: {e}")
            return ''
    
    def get_contract_tick_size(self, contract_id: str) -> float:
        """Get tick size for a contract"""
        try:
            contract_details = self.get_contract_details(contract_id)
            tick_size = contract_details.get('tickSize', 0.25)  # Default to 0.25 for most futures
            return float(tick_size)
        except Exception as e:
            self.logger.warning(f"Could not get tick size for {contract_id}, using default 0.25: {e}")
            return 0.25
    
    def get_streaming_client(self, account_id: int = None) -> ProjectXStreaming:
        """Get the reusable user/market streaming owner."""
        if not self.streaming:
            self.streaming = ProjectXStreaming(self.config, self.token, account_id)
        if account_id is not None:
            self.streaming.account_id = account_id
        self.streaming.token_provider = self._ensure_auth_token
        return self.streaming

    def get_market_quote(self, contract_id: str):
        self._ensure_auth_token()
        stream = self.get_streaming_client()
        wait = _configured_quote_wait()
        if wait is None:
            return stream.get_market_quote(contract_id)
        return stream.get_market_quote(contract_id, timeout=wait)

    def close(self):
        if self.streaming is not None:
            self.streaming.stop()

    def round_to_tick_size(self, price: float, tick_size: float) -> float:
        """Round price to the nearest tick size increment"""
        if price is None or tick_size is None:
            return None
        from decimal import Decimal
        price_decimal = Decimal(str(price))
        tick_decimal = Decimal(str(tick_size))
        return float(round(price_decimal / tick_decimal) * tick_decimal)
    
    def order_cancel(self, account_id: int, order_id: int) -> dict:
        """Cancel an order via high-level client; always return dict."""
        self._drop_order_cache()
        try:
            response = self.api.order_cancel(account_id, order_id)
            # Underlying api.order_cancel returns dict (or False); normalize
            if isinstance(response, dict):
                return response
            return {"success": bool(response)}
        except Exception as e:
            self.logger.error(f"Error in order_cancel wrapper: {e}")
            return {"success": False, "error": str(e)}


def contract_price_multiplier(details):
    """ProjectX tickValue is dollars per tick; tickSize is price points per tick."""
    import math
    if not isinstance(details, dict):
        return None
    tick_size, tick_value = details.get("tickSize"), details.get("tickValue")
    try:
        value = float(tick_value) / float(tick_size)
        return value if math.isfinite(value) and value > 0 else None
    except (ValueError, TypeError, ZeroDivisionError):
        return None


def asset_from_contract_details(details):
    from lumibot.entities import Asset
    import re
    symbol = details.get("symbol") or details.get("Symbol")
    if not symbol:
        match = re.fullmatch(r"(.+)[FGHJKMNQUVXZ][0-9]{1,4}", str(details.get("name") or ""))
        symbol = match.group(1) if match else None
    if not symbol:
        return None
    return Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE,
                 multiplier=contract_price_multiplier(details))


def _to_utc_iso(dt_or_str, is_est: bool = True) -> str:
    """
    Normalize input (datetime or ISO string) to a UTC ISO formatted string.
    - If input is a string it accepts ISO formats with or without trailing 'Z'.
    - If input is a naive datetime and is_est is True, localize to America/New_York.
      If is_est is False and naive, assume UTC.
    - If input is timezone-aware, convert to UTC.
    Returns ISO string with +00:00 timezone.
    """
    if isinstance(dt_or_str, datetime):
        dt = dt_or_str
    elif isinstance(dt_or_str, str):
        s = dt_or_str
        if s.endswith('Z'):
            s = s[:-1] + '+00:00'
        # fromisoformat handles YYYY-MM-DDTHH:MM:SS[.ffffff][+HH:MM]
        dt = datetime.fromisoformat(s)
    else:
        raise TypeError("start/end datetime must be a str or datetime")

    if is_est:
        est = pytz.timezone("America/New_York")
        # If naive, localize to EST; if aware, convert to EST first (keeps DST correctness)
        if dt.tzinfo is None:
            dt = est.localize(dt)
        else:
            dt = dt.astimezone(est)
        dt_utc = dt.astimezone(pytz.utc)
    else:
        # Assume UTC for naive datetimes when is_est is False
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=pytz.utc)
        dt_utc = dt.astimezone(pytz.utc)

    return dt_utc.isoformat()


# ================= Bracket Helpers Overview =================
# The bracket-related helpers below encapsulate pure or minimally stateful logic
# originally embedded in the ProjectX broker. Goals:
#   - Reduce branching/noise inside broker methods
#   - Make race handling (early meta store / restoration) explicit
#   - Centralize naming/tagging conventions for bracket parent & children
#   - Enable future unit tests without broker wiring
# Helper Groups:
#   Creation/meta: create_bracket_meta, early_store_bracket_meta, restore_bracket_meta_if_needed
#   Tagging: normalize_bracket_entry_tag, derive_base_tag, bracket_child_tag, build_unique_order_tag
#   Pricing: select_effective_prices
#   Spawn flow: should_spawn_bracket_children, build_bracket_child_spec
# All helpers are defensive (swallow exceptions) to preserve original broker robustness.
# ===========================================================
# Core metadata factory
def create_bracket_meta(tp_price, sl_price):
    """Return the synthetic bracket metadata dict (pure function).

    Shape identical to inline version used in ProjectX broker so spawning/restoration logic stays unchanged.
    """
    return {
        'tp_price': tp_price,
        'sl_price': sl_price,
        'children': {},
        'active': True,
        'base_tag': None,
    }


def normalize_bracket_entry_tag(tag: str):
    """Normalize tag to BRK_ENTRY_<base>; return (normalized_tag, base_tag).

    If tag already has one of the bracket prefixes it is rewritten to entry form.
    Pure; no logging.
    """
    if not tag:
        return tag, None
    base = derive_base_tag(tag)
    return f"BRK_ENTRY_{base}", base

# ================= Additional Low-Risk Helpers =================
def projectx_strategy_identity(strategy_name):
    """A stable complete-name identity that fits the provider's 64-character tags."""
    import base64
    import hashlib
    digest = hashlib.sha256(str(strategy_name).encode('utf-8')).digest()[:24]
    return base64.urlsafe_b64encode(digest).decode('ascii')


def projectx_owner_identity(owner_id):
    """Tag identity for a launcher-bound order owner (``Broker.order_ownership_id``).

    A launcher that binds one stable instance value per running bot keeps
    order ownership across restarts even when the strategy's display name
    changes between code revisions.
    """
    return projectx_strategy_identity(f"owner:{owner_id}")


def build_unique_order_tag(order, owner_id=None):
    """Generate (or normalize) a unique order tag.

    Preserve a complete-name strategy identity (or, when a launcher bound
    ``owner_id``, that owner's identity) and append a unique order suffix.
    Explicit non-empty user tags remain unchanged.
    """
    try:
        import base64
        import uuid
        if not str(getattr(order, 'tag', '') or '').strip():
            strat_part = ''
            try:
                if hasattr(order, 'strategy') and order.strategy:
                    strat_name = order.strategy if isinstance(order.strategy, str) else getattr(order.strategy, 'name', '')
                    strat_part = strat_name or 'LB'
            except Exception:
                strat_part = 'LB'
            unique_suffix = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode('ascii').rstrip('=')
            # 32 owner characters + 22 random characters, plus the longest
            # BRK_ENTRY_ prefix, is exactly the provider's 64-character limit.
            identity = (projectx_owner_identity(owner_id) if owner_id not in (None, "")
                        else projectx_strategy_identity(strat_part))
            order.tag = identity + unique_suffix
    except Exception:
        # Silent; caller already logs on failure in original logic
        pass
    return order.tag


def select_effective_prices(order, client, tick_size):
    """Return (limit_price, stop_price) applying secondary_* precedence.

    Logic copied from inline broker section (non-bracket path):
    - Warn if deprecated take_profit_price / stop_loss_price present & not None.
    - secondary_limit_price supersedes order.limit_price (rounded)
    - secondary_stop_price supersedes order.stop_price (rounded)
    """
    limit_price = None
    stop_price = None

    # Deprecated warnings handled here so caller stays compact
    if hasattr(order, 'take_profit_price') and getattr(order, 'take_profit_price') is not None:
        try:
            # Expect caller's logger warning; if unavailable, ignore
            if hasattr(order, 'strategy') and hasattr(order.strategy, 'logger'):
                order.strategy.logger.warning("Order has deprecated attribute 'take_profit_price'. Set 'secondary_limit_price' instead.")
        except Exception:
            pass
    if hasattr(order, 'stop_loss_price') and getattr(order, 'stop_loss_price') is not None:
        try:
            if hasattr(order, 'strategy') and hasattr(order.strategy, 'logger'):
                order.strategy.logger.warning("Order has deprecated attribute 'stop_loss_price'. Set 'secondary_stop_price' instead.")
        except Exception:
            pass

    # Limit price precedence
    if hasattr(order, 'secondary_limit_price') and getattr(order, 'secondary_limit_price') is not None:
        try:
            limit_price = client.round_to_tick_size(getattr(order, 'secondary_limit_price'), tick_size)
        except Exception:
            if getattr(order, 'limit_price', None) is not None:
                try:
                    limit_price = client.round_to_tick_size(order.limit_price, tick_size)
                except Exception:
                    pass
    elif getattr(order, 'limit_price', None) is not None:
        try:
            limit_price = client.round_to_tick_size(order.limit_price, tick_size)
        except Exception:
            pass

    # Stop price precedence
    if hasattr(order, 'secondary_stop_price') and getattr(order, 'secondary_stop_price') is not None:
        try:
            stop_price = client.round_to_tick_size(getattr(order, 'secondary_stop_price'), tick_size)
        except Exception:
            if getattr(order, 'stop_price', None) is not None:
                try:
                    stop_price = client.round_to_tick_size(order.stop_price, tick_size)
                except Exception:
                    pass
    elif getattr(order, 'stop_price', None) is not None:
        try:
            stop_price = client.round_to_tick_size(order.stop_price, tick_size)
        except Exception:
            pass

    return limit_price, stop_price


def parse_bracket_tag(tag: str):
    """Return (kind, generation, parent base) only for an unambiguous bracket tag."""
    import re
    if not isinstance(tag, str) or not tag:
        return None
    for prefix, kind in (("BRK_ENTRY_", "entry"), ("BRK_TP_", "tp"), ("BRK_STOP_", "sl")):
        if tag.startswith(prefix) and len(tag) > len(prefix):
            return kind, 0, tag[len(prefix):]
    match = re.fullmatch(r"BG([1-9A-Z][0-9A-Z]*)([TS]):(.+)", tag)
    if match and len(tag.encode('utf-8')) <= 64:
        return ('tp' if match[2] == 'T' else 'sl'), int(match[1], 36), match[3]
    return None


def bracket_child_tag(kind: str, base_tag: str, generation: int = 0) -> str:
    """Keep parent identity while assigning every exit generation a unique tag."""
    if kind not in {'tp', 'sl'} or isinstance(generation, bool) or not isinstance(generation, int) or generation < 0:
        raise ValueError("Invalid bracket child kind or generation")
    if not generation:
        tag = f"{'BRK_TP_' if kind == 'tp' else 'BRK_STOP_'}{base_tag}"
    else:
        digits = ''
        remaining = generation
        while remaining:
            remaining, digit = divmod(remaining, 36)
            digits = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ'[digit] + digits
        tag = f"BG{digits}{'T' if kind == 'tp' else 'S'}:{base_tag}"
    if not base_tag or len(tag.encode('utf-8')) > 64:
        raise ValueError("ProjectX bracket tag exceeds the 64-character provider limit")
    return tag


def derive_base_tag(tag: str) -> str:
    parsed = parse_bracket_tag(tag)
    return parsed[2] if parsed else tag


def early_store_bracket_meta(store: dict, temp_key: str, meta: dict, logger=None):
    """Early store bracket meta under a provisional key if not already present.

    Mirrors inline try/except logic; silent on failure except optional debug logging.
    """
    try:
        if store is None:
            return
        if temp_key not in store:
            store[temp_key] = dict(meta)
            if logger:
                logger.debug(f"[BRACKET META EARLY] stored temp_key={temp_key} tp={meta.get('tp_price')} sl={meta.get('sl_price')}")
    except Exception:
        pass


def restore_bracket_meta_if_needed(order, cache, meta_map, logger=None):
    """Ensure order._synthetic_bracket is attached if present in cache or meta_map.

    Returns True if restoration / attachment happened, else False.
    """
    restored = False
    try:
        if hasattr(order, '_synthetic_bracket'):
            return False
        broker_id = getattr(order, 'identifier', None) or getattr(order, 'id', None)
        # Check cached order first
        if cache and broker_id in cache:
            cached = cache.get(broker_id)
            if cached and hasattr(cached, '_synthetic_bracket'):
                order._synthetic_bracket = dict(getattr(cached, '_synthetic_bracket'))
                restored = True
        # Fallback to meta_map
        if not restored and meta_map and broker_id in meta_map:
            meta = meta_map.get(broker_id)
            if meta:
                order._synthetic_bracket = dict(meta)
                restored = True
        if restored and logger:
            logger.debug(f"[BRACKET META RESTORE] order_id={broker_id} restored={restored}")
    except Exception:
        pass
    return restored


def should_spawn_bracket_children(meta: dict, parent) -> tuple:
    """Determine if bracket children should be spawned.

    Returns (eligible: bool, reason: str). Mutates meta for the 'no tp/sl' case to mirror current logic.
    This contains only decision logic; side effects like logging remain in caller.
    """
    if meta is None:
        return False, 'no_meta'
    if str(getattr(parent, 'status', '')).lower() not in {'fill', 'filled', 'partial_fill'}:
        return False, 'parent_not_filled'
    if meta.get('children') is None:
        return False, 'children_missing'
    quantity = float(getattr(parent, 'filled_quantity', 0) or 0)
    if not quantity and str(getattr(parent, 'status', '')).lower() in {'fill', 'filled'}:
        quantity = float(parent.quantity)
    if quantity <= 0:
        return False, 'parent_not_filled'
    if (meta.get('children_submitted') or getattr(parent, '_bracket_children_submitted', False)) and quantity <= meta.get('protected_quantity', quantity):
        return False, 'already_submitted'
    tp_price = meta.get('tp_price')
    sl_price = meta.get('sl_price')
    if tp_price is None and sl_price is None:
        meta['children_submitted'] = True
        meta['active'] = False
        return False, 'no_tp_sl'
    return True, 'ok'


def build_bracket_child_spec(parent, kind: str, price: float, base_tag: str) -> dict:
    """Return a pure spec dict for a bracket child before creating Order.

    Fields: side, order_type, tag, price_key, price_value.
    price_key is 'limit_price' for tp and 'stop_price' for sl.
    """
    side = 'sell' if parent.side.lower() == 'buy' else 'buy'
    if kind == 'tp':
        order_type = 'limit'
        price_key = 'limit_price'
    elif kind == 'sl':
        order_type = 'stop'
        price_key = 'stop_price'
    else:
        raise ValueError(f"Unknown bracket child kind: {kind}")
    tag = bracket_child_tag(kind, base_tag)
    return {
        'side': side,
        'order_type': order_type,
        'tag': tag,
        'price_key': price_key,
        'price_value': price,
    }
