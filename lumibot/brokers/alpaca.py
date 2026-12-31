from __future__ import annotations

import os
from collections import Counter

from lumibot._lazy_imports import LazyLogger, LazyModule, lazy_class

from .broker import Broker
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED  # noqa: F401

logger = LazyLogger(__name__)


def index_option_root(symbol, expiration):
    """Lazy wrapper: keeps index_option_roots (datetime, typing) out of the startup import path."""
    from lumibot.tools.index_option_roots import index_option_root as _root

    return _root(symbol, expiration)
datetime = LazyModule("datetime")
timezone = lazy_class("datetime", "timezone")
mcal = LazyModule("pandas_market_calendars")
Asset = lazy_class("lumibot.entities", "Asset")
Order = lazy_class("lumibot.entities", "Order")
Decimal = lazy_class("decimal", "Decimal")
TradingClient = None
TradingStream = None
_DEFERRED_ALPACA_DATA_CLASS = type("AlpacaData", (), {})


def _env_flag_enabled(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes", "y", "on")


def _scheduled_execution_requested() -> bool:
    return _env_flag_enabled("LUMIBOT_SCHEDULED_EXECUTION")


def _connect_stream_on_init_default() -> bool:
    value = os.environ.get("LUMIBOT_CONNECT_STREAM")
    if value is not None:
        return value.strip().lower() in ("1", "true", "yes", "y", "on")
    return not _scheduled_execution_requested()


def _start_orders_thread_on_init_default() -> bool:
    value = os.environ.get("LUMIBOT_START_ORDERS_THREAD")
    if value is not None:
        return value.strip().lower() in ("1", "true", "yes", "y", "on")
    return not _scheduled_execution_requested()


def _config_value(config, name):
    if isinstance(config, dict):
        return config.get(name)
    return getattr(config, name, None)


def _validate_alpaca_data_credentials_config(config):
    if (
        _config_value(config, "API_KEY")
        and not _config_value(config, "API_SECRET")
        and not _config_value(config, "OAUTH_TOKEN")
    ):
        raise ValueError("API_SECRET not found in config when API_KEY is provided")


class _LazyAlpacaDataSource:
    """Scheduled-startup proxy for the default AlpacaData source."""

    SOURCE = "ALPACA"
    IS_BACKTESTING_DATA_SOURCE = False
    MIN_TIMESTEP = "minute"
    TIMESTEP_MAPPING = []
    DEFAULT_TIMEZONE = "America/New_York"
    name = "alpaca"
    option_quote_fallback_allowed = False

    def __init__(self, config, max_workers=20, chunk_size=100):
        object.__setattr__(self, "_config", config)
        object.__setattr__(self, "_max_workers", max_workers)
        object.__setattr__(self, "_chunk_size", chunk_size)
        object.__setattr__(self, "_data_source", None)
        object.__setattr__(self, "_pending_attributes", {})
        object.__setattr__(self, "_data_store", {})
        self._timestep = None
        self.datetime_start = None
        self.datetime_end = None

    @property
    def __class__(self):
        import sys

        data_source = object.__getattribute__(self, "_data_source")
        if data_source is not None:
            return data_source.__class__
        if "lumibot.data_sources.alpaca_data" in sys.modules:
            from lumibot.data_sources.alpaca_data import AlpacaData

            return AlpacaData
        return _DEFERRED_ALPACA_DATA_CLASS

    def _load(self):
        data_source = object.__getattribute__(self, "_data_source")
        if data_source is None:
            from lumibot.data_sources import AlpacaData

            data_source = AlpacaData(
                object.__getattribute__(self, "_config"),
                max_workers=object.__getattribute__(self, "_max_workers"),
                chunk_size=object.__getattribute__(self, "_chunk_size"),
            )
            for name, value in object.__getattribute__(self, "_pending_attributes").items():
                setattr(data_source, name, value)
            object.__setattr__(self, "_data_source", data_source)
        return data_source

    def __getattr__(self, name):
        return getattr(self._load(), name)

    def __setattr__(self, name, value):
        if name.startswith("_") and name not in {"_timestep"}:
            object.__setattr__(self, name, value)
            return
        data_source = object.__getattribute__(self, "_data_source")
        if data_source is None:
            object.__getattribute__(self, "_pending_attributes")[name] = value
            object.__setattr__(self, name, value)
        else:
            setattr(data_source, name, value)

    def __delattr__(self, name):
        data_source = object.__getattribute__(self, "_data_source")
        if data_source is None:
            object.__getattribute__(self, "_pending_attributes").pop(name, None)
            object.__delattr__(self, name)
        else:
            delattr(data_source, name)

    def __dir__(self):
        data_source = object.__getattribute__(self, "_data_source")
        if data_source is None:
            return sorted(set(object.__dir__(self)) | set(object.__getattribute__(self, "_pending_attributes")))
        return dir(data_source)

    def __repr__(self):
        data_source = object.__getattribute__(self, "_data_source")
        if data_source is None:
            return "<lazy AlpacaData>"
        return repr(data_source)

    def shutdown(self):
        data_source = object.__getattribute__(self, "_data_source")
        if data_source is not None:
            return data_source.shutdown()
        return None


def _has_more_than_n_decimal_places(*args, **kwargs):
    from lumibot.tools.helpers import has_more_than_n_decimal_places

    return has_more_than_n_decimal_places(*args, **kwargs)


def _local_tz():
    from dateutil import tz

    return tz.tzlocal()


def _format_exc():
    import traceback

    return traceback.format_exc()


def colored(*args, **kwargs):
    from termcolor import colored as _colored

    return _colored(*args, **kwargs)


def _cash_event_class():
    from lumibot.entities import CashEvent

    return CashEvent


def _position_class():
    from lumibot.entities import Position

    return Position


def _quote_class():
    from lumibot.entities import Quote

    return Quote


_LAZY_ENTITY_EXPORTS = {
    "CashEvent": _cash_event_class,
    "Position": _position_class,
    "Quote": _quote_class,
}


def __getattr__(name):
    factory = _LAZY_ENTITY_EXPORTS.get(name)
    if factory is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = factory()
    globals()[name] = value
    return value


# Create our own OrderData class to pass to the API because this is easier to work with
# than the ones Alpaca provides, and because the new classes are missing bracket orders
class OrderData:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)

    def to_request_fields(self):
        return self.__dict__


class Alpaca(Broker):
    """A broker class that connects to Alpaca

    Attributes
    ----------
    api : tradeapi.REST
        Alpaca API object

    Methods
    -------
    get_timestamp()
        Returns the current UNIX timestamp representation from Alpaca

    is_market_open()
        Determines if the market is open.

    get_time_to_open()
        How much time in seconds remains until the market next opens?

    get_time_to_close()
        How much time in seconds remains until the market closes?

    Examples
    --------
    >>> # Connect to Alpaca
    >>> from lumibot.brokers import Alpaca
    >>> ALPACA_CONFIG = {
    ...     # Put your own Alpaca key here:
    ...     "API_KEY": "YOUR_API_KEY",
    ...     # Put your own Alpaca secret here:
    ...     "API_SECRET": "YOUR_API_SECRET",
    ...     # Set this to False to use a live account
    ...     "PAPER": True
    ... }
    >>> alpaca = Alpaca(ALPACA_CONFIG)
    >>> print(alpaca.get_time_to_open())
    >>> print(alpaca.get_time_to_close())
    >>> print(alpaca.is_market_open())

    >>> # Run a strategy on Alpaca
    >>> from lumibot.strategies import Strategy
    >>> from lumibot.brokers import Alpaca
    >>> from lumibot.traders import Trader
    >>>
    >>> ALPACA_CONFIG = {
    ...     # Put your own Alpaca key here:
    ...     "API_KEY": "YOUR_API_KEY",
    ...     # Put your own Alpaca secret here:
    ...     "API_SECRET": "YOUR_API_SECRET",
    ...     # Set this to False to use a live account
    ...     "PAPER": True
    ... }
    >>>
    >>> class AlpacaStrategy(Strategy):
    ...     def on_trading_interation(self):
    ...         if self.broker.is_market_open():
    ...             self.create_order(
    ...                 asset=Asset(symbol="AAPL"),
    ...                 quantity=1,
    ...                 order_type="market",
    ...                 side="buy",
    ...             )
    >>>
    >>> alpaca = Alpaca(ALPACA_CONFIG)
    >>> strategy = AlpacaStrategy(broker=alpaca)
    >>> trader = Trader()
    >>> trader.add_strategy(strategy)
    >>> trader.run()

    """

    # Alpaca holds every type; a bracket/OTO entry must be market or limit and its
    # stop_loss leg takes a fixed stop price only (no trailing leg).
    ORDER_SUPPORT = {
        "market": ORDER_NATIVE, "limit": ORDER_NATIVE, "stop": ORDER_NATIVE,
        "stop_limit": ORDER_NATIVE, "trailing_stop": ORDER_NATIVE,
        "bracket": ORDER_NATIVE, "oto": ORDER_NATIVE, "oco": ORDER_NATIVE,
        "trailing_leg": (ORDER_UNSUPPORTED, "A trailing stop leg on a bracket, OTO or OCO order is not supported "
                         "by Alpaca: its stop_loss leg takes only a fixed stop price. Submit the trailing stop as "
                         "its own order after the entry fills."),
        "advanced_entry_types": {"market", "limit"},
        "stop_limit_leg": ORDER_NATIVE,
    }
    _NO_COMPOUND_OR_MULTILEG = {
        "bracket": ORDER_UNSUPPORTED,
        "oto": ORDER_UNSUPPORTED,
        "oco": ORDER_UNSUPPORTED,
        "trailing_leg": ORDER_UNSUPPORTED,
        "stop_limit_leg": ORDER_UNSUPPORTED,
        "multileg": ORDER_UNSUPPORTED,
    }
    ORDER_SUPPORT_BY_ASSET = {
        "stock": {
            "multileg": (ORDER_UNSUPPORTED, "Alpaca multi-leg orders require option legs."),
        },
        "option": {
            "stop": (ORDER_UNSUPPORTED, "Stop orders are not supported for options by Alpaca."),
            "stop_limit": (ORDER_UNSUPPORTED, "Stop-limit orders are not supported for options by Alpaca."),
            "trailing_stop": (ORDER_UNSUPPORTED, "Trailing stop orders are not supported for options by Alpaca."),
            "bracket": (ORDER_UNSUPPORTED, "Bracket orders are not supported for options by Alpaca."),
            "oto": (ORDER_UNSUPPORTED, "OTO orders are not supported for options by Alpaca."),
            "oco": (ORDER_UNSUPPORTED, "OCO orders are not supported for options by Alpaca."),
            "trailing_leg": ORDER_UNSUPPORTED,
            "stop_limit_leg": ORDER_UNSUPPORTED,
            "multileg": ORDER_NATIVE,
        },
        "crypto": {
            **_NO_COMPOUND_OR_MULTILEG,
            "stop": (ORDER_UNSUPPORTED, "Plain stop orders are not supported for crypto by Alpaca; use stop_limit instead."),
            "trailing_stop": (ORDER_UNSUPPORTED, "Trailing stop orders are not supported for crypto by Alpaca."),
        },
        "prediction_contract": {
            **_NO_COMPOUND_OR_MULTILEG,
            "limit": ORDER_NATIVE,
            "market": (
                ORDER_UNSUPPORTED,
                "Market orders are not supported for prediction contracts by Alpaca; use a limit order instead.",
            ),
            "stop": (
                ORDER_UNSUPPORTED,
                "Stop orders are not supported for prediction contracts by Alpaca; use a limit order instead.",
            ),
            "stop_limit": (
                ORDER_UNSUPPORTED,
                "Stop-limit orders are not supported for prediction contracts by Alpaca; use a limit order instead.",
            ),
            "trailing_stop": (
                ORDER_UNSUPPORTED,
                "Trailing stop orders are not supported for prediction contracts by Alpaca; use a limit order instead.",
            ),
        },
    }


    ACCOUNT_HISTORY_RESOLUTIONS = frozenset({"minute", "hour", "day"})

    ASSET_TYPE_MAP = dict(
        stock=["us_equity"],
        option=["us_option"],
        future=[],
        forex=[],
        crypto=["crypto", "CRYPTO"],  # Added support for crypto asset class names
        prediction_contract=["event_contract"],
    )
    _PREDICTION_CONTRACT_ALLOWED_TIFS = frozenset({"day", "gtc", "ioc", "fok", "gtd"})
    _PREDICTION_CONTRACT_MIN_PRICE = "0.01"
    _PREDICTION_CONTRACT_MAX_PRICE = "0.99"
    CASH_ACTIVITY_TYPES = (
        "ACATC",
        "ACATS",
        "CFEE",
        "CIL",
        "CSD",
        "CSW",
        "DIV",
        "DIVCGL",
        "DIVCGS",
        "DIVNRA",
        "DIVROC",
        "DIVTXEX",
        "DIVWH",
        "EXTRD",
        "FEE",
        "FXTRD",
        "INT",
        "INTPNL",
        "JNLC",
        "JNLS",
        "MA",
        "MEM",
        "NC",
        "OCT",
        "OPASN",
        "OPCSH",
        "OPEXC",
        "OPEXP",
        "OPTRD",
        "PTC",
        "REORG",
        "SPIN",
        "SPLIT",
        "SWP",
        "VOF",
        "WH",
    )
    DIVIDEND_ACTIVITY_TYPES = {
        "DIV",
        "DIVCGL",
        "DIVCGS",
        "DIVNRA",
        "DIVROC",
        "DIVTXEX",
    }
    TAX_ACTIVITY_TYPES = {"DIVWH", "WH"}
    FEE_ACTIVITY_TYPES = {"CFEE", "FEE"}
    INTEREST_ACTIVITY_TYPES = {"INT", "INTPNL"}
    JOURNAL_ACTIVITY_TYPES = {"JNL", "JNLC", "JNLS"}
    EXTERNAL_CASH_ACTIVITY_TYPES = {"ACATC", "ACATS", "CSD", "CSW"}
    TRADE_LIKE_ACTIVITY_TYPES = {"FXTRD", "OPTRD"}
    ADJUSTMENT_ACTIVITY_TYPES = {
        "CIL",
        "EXTRD",
        "MA",
        "MEM",
        "NC",
        "OCT",
        "OPASN",
        "OPCSH",
        "OPEXC",
        "OPEXP",
        "PTC",
        "REORG",
        "SPIN",
        "SPLIT",
        "SWP",
        "VOF",
    }

    def __init__(
        self,
        config,
        max_workers=20,
        chunk_size=100,
        connect_stream=None,
        data_source=None,
        polling_interval=5.0,
        start_orders_thread=None,
        trading_client=None,
    ):
        """Create an adapter, optionally using a caller-owned trading client.

        ``trading_client`` implements the Alpaca SDK TradingClient interface and
        owns its authentication. Provide ``data_source`` or separate data
        credentials for market data. Injected HTTP clients use order polling.
        Config may also provide ``TRADING_CLIENT``; the keyword argument wins.
        """
        if not isinstance(config, dict):
            config = vars(config)
        # Calling init methods
        self.api_key = ""
        self.api_secret = ""
        self.oauth_token = ""
        self.is_paper = False
        self.polling_interval = polling_interval
        if trading_client is None:
            trading_client = _config_value(config, "TRADING_CLIENT")
        # A caller-owned SDK-compatible client manages its own authentication.
        self._injected_trading_client = trading_client
        self._api = trading_client

        _validate_alpaca_data_credentials_config(config)

        # Set the config values
        self._update_attributes_from_config(config)
        data_source_config = self._config_for_selected_credentials(config)

        # Check if we have OAuth-only (no API key/secret)
        self.is_oauth_only = bool(self.oauth_token and not (self.api_key and self.api_secret))
        # Injected HTTP clients use the existing polling lifecycle.
        self._use_polling = trading_client is not None or self.is_oauth_only

        # Debug logging for OAuth detection
        logger.debug(f"Alpaca Broker Init: oauth_token={'present' if self.oauth_token else 'missing'}, api_key={'present' if self.api_key else 'missing'}, api_secret={'present' if self.api_secret else 'missing'}")
        logger.debug(f"Alpaca Broker Init: is_oauth_only={self.is_oauth_only}")

        if connect_stream is None:
            connect_stream = _connect_stream_on_init_default()
        if start_orders_thread is None:
            start_orders_thread = _start_orders_thread_on_init_default()

        if data_source is None:
            if _scheduled_execution_requested() and not connect_stream and not start_orders_thread:
                data_source = _LazyAlpacaDataSource(data_source_config, max_workers=max_workers, chunk_size=chunk_size)
            else:
                from lumibot.data_sources import AlpacaData

                data_source = AlpacaData(data_source_config, max_workers=max_workers, chunk_size=chunk_size)

        super().__init__(
            name="alpaca",
            connect_stream=connect_stream,
            data_source=data_source,
            config=config,
            max_workers=max_workers,
            start_orders_thread=start_orders_thread,
        )

        # Validate authentication early, but defer TradingClient creation until the first
        # broker API call. Importing the Alpaca SDK dominates cold startup for scheduled runs.
        if trading_client is None and not ((self.api_key and self.api_secret) or self.oauth_token):
            raise ValueError("Either OAuth token or API key/secret must be provided for Alpaca authentication")
        if trading_client is None and TradingClient is not None:
            self._api = self._create_trading_client()

    @property
    def api(self):
        if self._api is None:
            self._api = self._create_trading_client()
        return self._api

    @api.setter
    def api(self, value):
        self._api = value

    @api.deleter
    def api(self):
        self._api = None

    def _order_checkpoint_account_identity(self):
        """Stable account binding for order checkpoints across scheduled restarts.

        Alpaca's account id (or account number) does not change between runs, so a
        checkpoint saved by one run can be restored by the next one on the same
        account. A failed read returns None (restore is skipped) and is retried later.
        """
        cached = getattr(self, "_checkpoint_account_identity", None)
        if cached is not None:
            return cached
        try:
            account = self.api.get_account()
        except Exception as exc:
            logger.debug("Alpaca account identity unavailable for order checkpoint: %s", type(exc).__name__)
            return None
        if isinstance(account, dict):
            account_id = account.get("id") or account.get("account_number")
        else:
            account_id = getattr(account, "id", None) or getattr(account, "account_number", None)
        if not account_id:
            return None
        self._checkpoint_account_identity = {
            "account_id": str(account_id),
            "environment": "paper" if self.is_paper else "live",
        }
        return self._checkpoint_account_identity

    def _create_trading_client(self):
        if self._injected_trading_client is not None:
            return self._injected_trading_client
        # Initialize TradingClient based on available authentication method (API keys have precedence)
        try:
            client_cls = TradingClient
            if client_cls is None:
                from alpaca.trading.client import TradingClient as client_cls

            if self.api_key and self.api_secret:
                return client_cls(self.api_key, self.api_secret, paper=self.is_paper)

            return client_cls(oauth_token=self.oauth_token, paper=self.is_paper)
        except Exception as e:
            # Better error handling for unauthorized access
            error_message = str(e).lower()
            if "unauthorized" in error_message or "401" in error_message or "authentication" in error_message:
                auth_method = "OAuth token" if self.oauth_token else "API key/secret"
                error_msg = (
                    f"❌ ALPACA BROKER AUTHENTICATION ERROR: Your {auth_method} appears to be invalid or expired.\n\n"
                    f"🔧 To fix this:\n"
                )
                if self.oauth_token:
                    error_msg += (
                        "1. Check that your ALPACA_OAUTH_TOKEN environment variable is set correctly\n"
                        "2. Verify your OAuth token is valid and not expired\n"
                        "3. Re-authorize through your application or broker\n"
                        "4. Or use API key/secret instead by setting ALPACA_API_KEY and ALPACA_API_SECRET\n\n"
                    )
                else:
                    error_msg += (
                        "1. Check that your ALPACA_API_KEY and ALPACA_API_SECRET environment variables are set correctly\n"
                        "2. Verify your API credentials are valid\n"
                        "3. Check that your account has trading permissions\n\n"
                    )
                error_msg += f"Provider error type: {type(e).__name__}"
                if "401" in error_message:
                    error_msg += " (401 Unauthorized)"
                elif "403" in error_message:
                    error_msg += " (403 Forbidden)"
                logger.error(error_msg)
                raise ValueError(error_msg) from None
            else:
                # Re-raise the original exception for other errors
                raise e

    def _update_attributes_from_config(self, config):
        """Override parent method to handle OAuth token configuration with API key precedence."""
        value_dict = config
        if not isinstance(config, dict):
            value_dict = config.__dict__

        # Initialize credentials
        temp_api_key = ""
        temp_api_secret = ""
        temp_oauth_token = ""
        
        # Extract all credential values
        for key in value_dict:
            if key == "OAUTH_TOKEN":
                temp_oauth_token = config[key] or ""
            elif key == "API_KEY":
                temp_api_key = config[key] or ""
            elif key == "API_SECRET":
                temp_api_secret = config[key] or ""
            # Handle paper trading
            elif "paper" in key.lower():
                self.is_paper = config[key]
            # Handle other attributes normally
            else:
                attr = key.lower()
                if hasattr(self, attr):
                    setattr(self, attr, config[key])
        
        # Apply precedence logic: API key/secret takes precedence over OAuth token
        if temp_api_key and temp_api_secret:
            self.api_key = temp_api_key
            self.api_secret = temp_api_secret
            self.oauth_token = ""  # Clear OAuth token when using API keys
        elif temp_oauth_token:
            self.oauth_token = temp_oauth_token
            self.api_key = ""
            self.api_secret = ""
        else:
            # Keep empty values
            self.api_key = ""
            self.api_secret = ""
            self.oauth_token = ""

    def _config_for_selected_credentials(self, config):
        if not self.oauth_token:
            return config

        value_dict = config if isinstance(config, dict) else config.__dict__
        data_source_config = dict(value_dict)
        data_source_config["OAUTH_TOKEN"] = self.oauth_token
        data_source_config.pop("API_KEY", None)
        data_source_config.pop("API_SECRET", None)
        return data_source_config

    # =========Clock functions=====================

    def get_timestamp(self):
        """Returns the current UNIX timestamp representation from Alpaca

        Parameters
        ----------
        None

        Returns
        -------
        int
            Sample unix timestamp return value: 1612172730.000234

        """
        clock = self.api.get_clock()
        curr_time = clock.timestamp.replace(tzinfo=timezone.utc).timestamp()
        return curr_time

    def is_market_open(self):
        """Determines if the market is open.

        Parameters
        ----------
        None

        Returns
        -------
        boolean
            True if market is open, false if the market is closed.

        Examples
        --------
        >>> self.is_market_open()
        True
        """
        if self.market is not None:
            if self.market == "24/7":
                return True

            initialized_calendar_result = self._is_market_open_from_initialized_calendar()
            if initialized_calendar_result is not None:
                return initialized_calendar_result

            open_time = self.utc_to_local(self.market_hours(close=False))
            close_time = self.utc_to_local(self.market_hours(close=True))
            current_time = datetime.datetime.now(tz=_local_tz())

            # Check if it is a holiday or weekend using pandas_market_calendars
            market_cal = mcal.get_calendar(self.market)
            schedule = market_cal.schedule(start_date=open_time, end_date=close_time)
            if schedule.empty:
                return False

            return (current_time >= open_time) and (close_time >= current_time)
        else:
            return self.api.get_clock().is_open

    def get_time_to_open(self):
        """How much time in seconds remains until the market next opens?

        Return the remaining time for the market to open in seconds

        Parameters
        ----------
        None

        Returns
        -------
        int
            Number of seconds until open.

        Examples
        --------
        If it is 0830 and the market next opens at 0930, then there are 3,600
        seconds until the next market open.

        >>> self.get_time_to_open()
        """
        clock = self.api.get_clock()
        opening_time = clock.next_open.timestamp()
        curr_time = clock.timestamp.timestamp()
        time_to_open = opening_time - curr_time
        return time_to_open

    def get_time_to_close(self):
        """How much time in seconds remains until the market closes?

        Return the remaining time for the market to closes in seconds

        Parameters
        ----------
        None

        Returns
        -------
        int
            Number of seconds until close.

        Examples
        --------
        If it is 1400 and the market closes at 1600, then there are 7,200
        seconds until the market closes.
        """
        clock = self.api.get_clock()
        closing_time = clock.next_close.timestamp()
        curr_time = clock.timestamp.timestamp()
        time_to_close = closing_time - curr_time
        return time_to_close

    def _await_market_to_close(self, timedelta=None, strategy=None):
        """
        Block execution until the regular-market close (live‑trading version).

        Parameters
        ----------
        timedelta : int | None
            Optional buffer in minutes before the official close to wake up.
        strategy : Strategy | None
            The calling strategy. Unused here: pending-order processing is a
            backtesting-broker step (simulated fills); live fills arrive via the
            trade stream.
        """
        # Seconds until the bell rings
        time_to_close = self.get_time_to_close()

        # Apply an optional buffer (minutes before close)
        if timedelta is not None:
            time_to_close -= 60 * timedelta

        # Nothing to wait for?  Bail out early.
        if time_to_close <= 0:
            return

        logger.info(f"Sleeping {time_to_close:.0f} seconds until market close")
        self._sleep_unless_stopped(time_to_close, strategy)

    # =========Positions functions==================

    def _get_balances_at_broker(self, quote_asset, strategy):
        """Get's the current actual cash, positions value, and total
        liquidation value from Alpaca.

        This method will get the current actual values from Alpaca
        for the actual cash, positions value, and total liquidation.

        Returns
        -------
        tuple of float
            (cash, positions_value, total_liquidation_value)
        """

        response = self.api.get_account()
        total_cash_value = float(response.cash)
        gross_positions_value = float(response.long_market_value) - float(response.short_market_value)
        net_liquidation_value = float(response.portfolio_value)

        return (total_cash_value, gross_positions_value, net_liquidation_value)

    @staticmethod
    def _is_pydantic_validation_error(exc: BaseException) -> bool:
        """Return True when exc (or its cause/context) is a pydantic ValidationError.

        alpaca-py <= 0.45.0 does not include ``event_contract`` in its Pydantic
        ``AssetClass`` enum, causing ``get_all_positions`` / ``get_orders`` /
        ``get_order_by_id`` / ``get_position`` to throw ValidationError whenever
        an account holds any event contract order or position.
        """
        seen: set[int] = set()
        stack: list[BaseException] = [exc]
        while stack:
            cur = stack.pop()
            if id(cur) in seen:
                continue
            seen.add(id(cur))
            if type(cur).__name__ == "ValidationError" and "pydantic" in (type(cur).__module__ or ""):
                return True
            for attr in ("__cause__", "__context__"):
                nested = getattr(cur, attr, None)
                if isinstance(nested, BaseException) and id(nested) not in seen:
                    stack.append(nested)
        return False

    @staticmethod
    def _response_field(obj, field: str, default=None):
        """Read ``field`` uniformly from either a raw JSON dict or an alpaca-py model object."""
        if obj is None:
            return default
        if isinstance(obj, dict):
            return obj.get(field, default)
        return getattr(obj, field, default)

    @staticmethod
    def _normalize_event_outcome(raw_outcome) -> str | None:
        if raw_outcome is None:
            return None
        val = getattr(raw_outcome, "value", raw_outcome)
        normalized = str(val).strip().lower()
        return normalized if normalized in ("yes", "no") else None

    @classmethod
    def _validate_prediction_contract_qty(cls, raw_qty) -> tuple[Decimal, str]:
        if raw_qty is None or isinstance(raw_qty, bool):
            raise ValueError("Alpaca prediction contract orders require a positive whole-number quantity.")
        try:
            qty_dec = Decimal(str(raw_qty))
        except Exception as exc:
            raise ValueError("Alpaca prediction contract orders require a positive whole-number quantity.") from exc
        if not qty_dec.is_finite() or qty_dec <= 0 or qty_dec != qty_dec.to_integral_value():
            raise ValueError("Alpaca prediction contract orders require a positive whole-number quantity.")
        return qty_dec, str(int(qty_dec))

    @classmethod
    def _validate_prediction_contract_limit_price(cls, raw_price) -> tuple[Decimal, str]:
        from decimal import ROUND_HALF_UP

        if raw_price is None or isinstance(raw_price, bool):
            raise ValueError("Alpaca prediction contract orders require a limit_price between 0.01 and 0.99.")
        try:
            price_dec = Decimal(str(raw_price))
        except Exception as exc:
            raise ValueError("Alpaca prediction contract orders require a limit_price between 0.01 and 0.99.") from exc
        if not price_dec.is_finite():
            raise ValueError("Alpaca prediction contract orders require a limit_price between 0.01 and 0.99.")
        min_price = Decimal(cls._PREDICTION_CONTRACT_MIN_PRICE)
        max_price = Decimal(cls._PREDICTION_CONTRACT_MAX_PRICE)
        if price_dec < min_price or price_dec > max_price:
            raise ValueError(
                f"Alpaca prediction contract limit_price must be between 0.01 and 0.99 (got {raw_price})."
            )
        quantized = price_dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if quantized < min_price or quantized > max_price:
            raise ValueError(
                f"Alpaca prediction contract limit_price must be between 0.01 and 0.99 (got {raw_price})."
            )
        return quantized, f"{quantized:.2f}"

    @staticmethod
    def _format_rfc3339_utc(value) -> str:
        if isinstance(value, str):
            text = value.strip()
            if not text:
                raise ValueError("expires_at must be a non-empty RFC-3339 timestamp.")
            return text
        if hasattr(value, "tzinfo"):
            dt_val = value
            if dt_val.tzinfo is None:
                dt_val = dt_val.replace(tzinfo=timezone.utc)
            else:
                dt_val = dt_val.astimezone(timezone.utc)
            return dt_val.isoformat().replace("+00:00", "Z")
        raise ValueError(f"Unsupported expires_at value for Alpaca GTD order: {type(value).__name__}")

    def _raw_trading_request(self, method: str, path: str, data=None):
        """Send an authenticated raw JSON request against Alpaca Trading API v2.

        Uses ``self.api``'s inherited ``RESTClient.{get,post,patch,delete}`` when
        available so caller-owned/injected clients, paper/live URLs, OAuth/API-key
        headers, ``allow_redirects=False``, and 429 retries are all preserved while
        bypassing ``alpaca-py`` Pydantic response deserialization.
        """
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError(f"Alpaca trading API path must start with '/': {path!r}")
        method_lower = method.strip().lower()
        method_fn = getattr(self.api, method_lower, None)
        if callable(method_fn):
            if data is None:
                return method_fn(path)
            return method_fn(path, data)

        # Fallback for minimal test stubs that do not inherit from RESTClient.
        from types import SimpleNamespace
        import requests
        from alpaca.common.exceptions import APIError
        from lumibot.data_sources.alpaca_data import _resolve_alpaca_http_timeout

        base_url = "https://paper-api.alpaca.markets" if getattr(self, "is_paper", False) else "https://api.alpaca.markets"
        url = f"{base_url}/v2{path}"
        headers = {"Accept": "application/json"}
        if getattr(self, "api_key", "") and getattr(self, "api_secret", ""):
            headers["APCA-API-KEY-ID"] = self.api_key
            headers["APCA-API-SECRET-KEY"] = self.api_secret
        elif getattr(self, "oauth_token", ""):
            headers["Authorization"] = f"Bearer {self.oauth_token}"
        else:
            raise ValueError("Either OAuth token or API key/secret must be provided for Alpaca authentication")

        req_kwargs = {
            "headers": headers,
            "allow_redirects": False,
            "timeout": _resolve_alpaca_http_timeout(),
        }
        if method_lower in ("get", "delete"):
            if data is not None:
                req_kwargs["params"] = data
        elif data is not None:
            req_kwargs["json"] = data

        resp = requests.request(method_lower.upper(), url, **req_kwargs)
        if 300 <= resp.status_code < 400:
            raise ValueError(
                f"Unexpected HTTP {resp.status_code} redirect from Alpaca Trading API for {method_lower.upper()} {path}"
            )
        if resp.status_code >= 400:
            err = APIError(resp.text)
            err._http_error = SimpleNamespace(response=resp)
            raise err
        return resp.json() if resp.text else {}

    def _get_order_by_id_safe(self, order_id, *, nested: bool = False):
        """Fetch an order by ID, falling back to raw JSON if alpaca-py rejects event_contract."""
        from urllib.parse import quote

        try:
            if nested:
                from alpaca.trading.requests import GetOrderByIdRequest

                return self.api.get_order_by_id(order_id, filter=GetOrderByIdRequest(nested=True))
            return self.api.get_order_by_id(order_id)
        except Exception as exc:
            if not self._is_pydantic_validation_error(exc):
                raise
            encoded_id = quote(str(order_id), safe="")
            params = {"nested": "true"} if nested else None
            return self._raw_trading_request("GET", f"/orders/{encoded_id}", params)

    def _create_position_closing_order(self, position, quote_asset=None):
        """Build a position closing order; Alpaca prediction contracts close via $0.01 IOC limit sell."""
        asset = getattr(position, "asset", None)
        if asset is not None and asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            if position.quantity == 0:
                return None
            order = Order(
                position.strategy,
                asset,
                abs(position.quantity),
                side=Order.OrderSide.SELL,
                order_type=Order.OrderType.LIMIT,
                limit_price=0.01,
                time_in_force="ioc",
                quote=quote_asset,
                position_side=getattr(position, "position_side", None),
                position_id=getattr(position, "position_id", None),
            )
            order.reduce_only = True
            return order
        return super()._create_position_closing_order(position, quote_asset=quote_asset)

    def _parse_broker_position(self, broker_position, strategy, orders=None):
        """parse a broker position representation
        into a position object"""
        raw_asset_class = self._response_field(broker_position, "asset_class")
        asset_class = str(getattr(raw_asset_class, "value", raw_asset_class) or "").strip().lower()
        raw_symbol = self._response_field(broker_position, "symbol") or ""

        if asset_class == "crypto":
            asset = Asset(
                symbol=str(raw_symbol).replace("USD", ""),
                asset_type=Asset.AssetType.CRYPTO,
            )
        elif asset_class in ("option", "us_option"):
            asset = Asset.symbol2asset(raw_symbol)
        elif asset_class in ("event_contract", "prediction_contract"):
            event_outcome = self._normalize_event_outcome(
                self._response_field(broker_position, "event_outcome")
            )
            asset = Asset(
                symbol=str(raw_symbol),
                asset_type=Asset.AssetType.PREDICTION_CONTRACT,
                outcome=event_outcome,
                precision="0.01",
            )
        else:
            asset = Asset(
                symbol=self._normalize_symbol_for_internal(raw_symbol, asset_type=Asset.AssetType.STOCK),
            )

        quantity = self._response_field(broker_position, "qty")
        raw_avg_entry = self._response_field(broker_position, "avg_entry_price")
        try:
            avg_fill_price = float(raw_avg_entry) if raw_avg_entry not in (None, "") else None
        except (ValueError, TypeError):
            avg_fill_price = None

        position_cls = _position_class()
        position = position_cls(strategy, asset, quantity, orders=orders, avg_fill_price=avg_fill_price)

        raw_unrealized_pl = self._response_field(broker_position, "unrealized_pl")
        raw_current_price = self._response_field(broker_position, "current_price")
        raw_market_value = self._response_field(broker_position, "market_value")
        raw_side = self._response_field(broker_position, "side")

        position.pnl = float(raw_unrealized_pl) if raw_unrealized_pl not in (None, "") else None
        position.current_price = float(raw_current_price) if raw_current_price not in (None, "") else None
        broker_side = getattr(raw_side, "value", raw_side)
        position.side = (
            position_cls.PositionSide.LONG
            if str(broker_side).lower() == "long"
            else position_cls.PositionSide.SHORT
        )
        position.market_value = float(raw_market_value) if raw_market_value not in (None, "") else None

        return position

    def _pull_broker_position(self, asset):
        """Given a asset, get the broker representation
        of the corresponding asset"""
        from urllib.parse import quote

        if isinstance(asset, Asset) and asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            return self._raw_trading_request("GET", f"/positions/{quote(str(asset.symbol), safe='')}")
        try:
            response = self.api.get_position(asset)
            return response
        except Exception as exc:
            if not self._is_pydantic_validation_error(exc):
                raise
            symbol = asset.symbol if isinstance(asset, Asset) else str(asset)
            return self._raw_trading_request("GET", f"/positions/{quote(str(symbol), safe='')}")

    def _pull_broker_positions(self, strategy=None):
        """Get the broker representation of all positions"""
        try:
            response = self.api.get_all_positions()
            return response
        except Exception as exc:
            if not self._is_pydantic_validation_error(exc):
                raise
            logger.debug(
                "Alpaca get_all_positions hit Pydantic ValidationError (likely event_contract); "
                "falling back to raw GET /v2/positions."
            )
            return self._raw_trading_request("GET", "/positions")

    def _parse_broker_positions(self, broker_positions, strategy):
        """parse a list of broker positions into a
        list of position objects"""
        result = []
        for broker_position in broker_positions:
            result.append(self._parse_broker_position(broker_position, strategy))

        return result

    def _pull_positions(self, strategy):
        """Get the account positions. return a list of
        position objects"""
        response = self._pull_broker_positions(strategy)
        # Handle case where strategy might be None
        strategy_name = strategy.name if strategy and hasattr(strategy, 'name') else "default"
        result = self._parse_broker_positions(response, strategy_name)
        return result

    def _pull_position(self, strategy, asset):
        """
        Pull a single position from the broker that matches the asset and strategy. If no position is found, None is
        returned.

        Parameters
        ----------
        strategy: Strategy
            The strategy object that placed the order to pull
        asset: Asset
            The asset to pull the position for

        Returns
        -------
        Position
            The position object for the asset and strategy if found, otherwise None
        """
        response = self._pull_broker_position(asset)
        if response is None:
            return None
        result = self._parse_broker_position(response, strategy)
        if (
            isinstance(asset, Asset)
            and asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT
            and asset.outcome is not None
            and result is not None
            and result.asset.outcome is not None
            and self._normalize_event_outcome(result.asset.outcome)
            != self._normalize_event_outcome(asset.outcome)
        ):
            return None
        return result

    # =======Orders and assets functions=========
    def map_asset_type(self, alpaca_type):
        # Make mapping case-insensitive for robustness
        alpaca_type_lower = alpaca_type.lower() if isinstance(alpaca_type, str) else alpaca_type
        for k, v in self.ASSET_TYPE_MAP.items():
            if alpaca_type_lower in [x.lower() for x in v]:
                return k
        raise ValueError(f"The type {alpaca_type} is not in the ASSET_TYPE_MAP in the Alpaca Module.")

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        """parse a broker order representation
        to an order object"""
        # Handle missing symbol and fallback to raw if possible
        if isinstance(response, dict):
            resp_raw = response
        elif hasattr(response, '_raw') and isinstance(response._raw, dict):
            resp_raw = response._raw
        else:
            resp_raw = {}

        # Primary symbol from attribute or raw JSON
        resp_symbol = getattr(response, 'symbol', None) or resp_raw.get('symbol')

        # Fallback: for multi-leg parent orders, use the first leg's symbol
        if resp_symbol is None:
            first_leg_symbol = None
            legs = resp_raw.get('legs') if isinstance(resp_raw, dict) else None
            if legs is None and hasattr(response, 'legs'):
                legs = response.legs
            if isinstance(legs, list) and legs:
                first_leg = legs[0]
                if isinstance(first_leg, dict):
                    first_leg_symbol = first_leg.get('symbol')
                else:
                    first_leg_symbol = getattr(first_leg, 'symbol', None)
            if first_leg_symbol:
                resp_symbol = first_leg_symbol
            else:
                raise ValueError(f"Order symbol is missing in response for order id {getattr(response, 'id', None)}")

        # Retrieve order fields, falling back to raw JSON for multi-leg legs
        if isinstance(response, dict):
            resp_raw = response
        elif hasattr(response, '_raw') and isinstance(response._raw, dict):
            resp_raw = response._raw
        else:
            resp_raw = {}

        # Asset class for mapping
        asset_class_value = getattr(response, 'asset_class', None) or resp_raw.get('asset_class')
        # Fallback: try to get asset_class from first leg if missing
        if asset_class_value is None:
            legs = resp_raw.get('legs') if isinstance(resp_raw, dict) else None
            if legs is None and hasattr(response, 'legs'):
                legs = response.legs
            if isinstance(legs, list) and legs:
                first_leg = legs[0]
                if isinstance(first_leg, dict):
                    asset_class_value = first_leg.get('asset_class')
                else:
                    asset_class_value = getattr(first_leg, 'asset_class', None)

        mapped_asset_type = self.map_asset_type(asset_class_value)

        # Parse symbol format based on the asset class. Only crypto uses slash pairs here.
        if "/" in resp_symbol and mapped_asset_type == Asset.AssetType.CRYPTO:
            symbol, quote = resp_symbol.split("/", 1)
            if quote != "USD":
                raise ValueError(
                    f"Order has non-USD quote for symbol {symbol}/{quote} in response for order id {getattr(response, 'id', None)}"
                )
        else:
            symbol = self._normalize_symbol_for_internal(resp_symbol, asset_type=mapped_asset_type)
        # Quantity and side
        qty_value = getattr(response, 'qty', None) or resp_raw.get('qty')
        side_value = getattr(response, 'side', None) or resp_raw.get('side')
        position_intent_value = (
            getattr(response, 'position_intent', None)
            or resp_raw.get('position_intent')
        )
        if mapped_asset_type == Asset.AssetType.OPTION and position_intent_value:
            side_value = getattr(position_intent_value, "value", position_intent_value)

        # Determine order and class types
        order_type_value = resp_raw.get('type') if isinstance(resp_raw, dict) else None
        if order_type_value is None:
            raw_type_attr = getattr(response, 'type', None)
            if isinstance(raw_type_attr, str):
                order_type_value = raw_type_attr
        if order_type_value is None:
            order_type_value = getattr(response, 'order_type', None)
        order_type_normalized = getattr(order_type_value, 'value', order_type_value)
        if isinstance(order_type_normalized, str):
            order_type_normalized = order_type_normalized.strip().lower() or None
        order_class_raw = getattr(response, 'order_class', None) or resp_raw.get('order_class')
        order_class_normalized = getattr(order_class_raw, 'value', order_class_raw)
        if isinstance(order_class_normalized, str):
            order_class_normalized = order_class_normalized.strip().lower() or None
        legs_raw = resp_raw.get("legs") if isinstance(resp_raw, dict) else None
        if legs_raw is None:
            legs_raw = getattr(response, "legs", None)

        # Prices and limits
        limit_price_value = getattr(response, 'limit_price', None) or resp_raw.get('limit_price')
        stop_price_value = getattr(response, 'stop_price', None) or resp_raw.get('stop_price')
        trail_price_value = getattr(response, 'trail_price', None) or resp_raw.get('trail_price')
        trail_percent_value = getattr(response, 'trail_percent', None) or resp_raw.get('trail_percent')
        stop_limit_price = limit_price_value if order_type_normalized == "stop_limit" else None

        def _extract_nested_price(container, field):
            if isinstance(container, dict):
                return container.get(field)
            return getattr(container, field, None)

        take_profit_raw = (
            resp_raw.get('take_profit') if isinstance(resp_raw, dict) else None
        )
        if take_profit_raw is None:
            take_profit_raw = getattr(response, 'take_profit', None)
        stop_loss_raw = (
            resp_raw.get('stop_loss') if isinstance(resp_raw, dict) else None
        )
        if stop_loss_raw is None:
            stop_loss_raw = getattr(response, 'stop_loss', None)
        secondary_limit_price = (
            _extract_nested_price(take_profit_raw, 'limit_price')
            if isinstance(take_profit_raw, dict) or (take_profit_raw is not None and not isinstance(take_profit_raw, (str, bytes)))
            else None
        )
        secondary_stop_price = (
            _extract_nested_price(stop_loss_raw, 'stop_price')
            if isinstance(stop_loss_raw, dict) or (stop_loss_raw is not None and not isinstance(stop_loss_raw, (str, bytes)))
            else None
        )
        secondary_stop_limit_price = (
            _extract_nested_price(stop_loss_raw, 'limit_price')
            if isinstance(stop_loss_raw, dict) or (stop_loss_raw is not None and not isinstance(stop_loss_raw, (str, bytes)))
            else None
        )
        # Guard against MagicMock attributes returning mock objects instead of real numeric prices.
        if not isinstance(secondary_limit_price, (int, float, Decimal, str)):
            secondary_limit_price = None
        if not isinstance(secondary_stop_price, (int, float, Decimal, str)):
            secondary_stop_price = None
        if not isinstance(secondary_stop_limit_price, (int, float, Decimal, str)):
            secondary_stop_limit_price = None
        # Average fill price: prefer raw dict first, support both Alpaca field names,
        # then fall back to explicit attributes on the response object
        avg_fill_price_value = (
            (resp_raw.get('filled_avg_price') if isinstance(resp_raw, dict) else None)
            or (resp_raw.get('avg_fill_price') if isinstance(resp_raw, dict) else None)
            or getattr(response, 'filled_avg_price', None)
            or getattr(response, 'avg_fill_price', None)
        )

        # Time in force and status
        time_in_force_value = getattr(response, 'time_in_force', None) or resp_raw.get('time_in_force')
        status_value = getattr(response, 'status', None) or resp_raw.get('status')

        if status_value in ('filled', 'fill', 'partially_filled') and avg_fill_price_value is None:
            logger.warning(f"Filled or partially filled order with no average price available for {resp_symbol}.\n{resp_raw}")

        # Identifier
        identifier_value = getattr(response, 'id', None) or resp_raw.get('id')

        # Handle None quantity - skip invalid orders
        if qty_value is None:
            logger.warning(
                f"Skipping order {identifier_value} - quantity is None (invalid order data from Alpaca). "
                f"Order details: symbol={symbol}, side={side_value}, status={status_value}, "
                f"order_type={order_type_value}, raw_data={resp_raw}"
            )
            return None

        child_orders = [
            child for leg in legs_raw or []
            if (child := self._parse_broker_order(leg, strategy_name, strategy_object=strategy_object)) is not None
        ] if isinstance(legs_raw, list) else []

        # Resolve order_class AFTER parsing child_orders. Alpaca labels both
        # container orders AND individual leaf legs (or un-nested/canceled/filled
        # historical orders without legs) with "mleg", "bracket", "oto", or "oco".
        # Constructing an Order with BRACKET/OTO/OCO when the broker returned no
        # linked exit legs or exit prices raises ValueError in Order.__init__.
        has_secondary_exit = secondary_limit_price is not None or secondary_stop_price is not None
        if order_class_normalized is None or order_class_normalized == "simple":
            order_class_value = Order.OrderClass.SIMPLE
        elif order_class_normalized in ("mleg", "multileg"):
            order_class_value = Order.OrderClass.MULTILEG if child_orders else Order.OrderClass.SIMPLE
        elif order_class_normalized == "bracket":
            order_class_value = (
                Order.OrderClass.BRACKET if (child_orders or has_secondary_exit)
                else Order.OrderClass.SIMPLE
            )
        elif order_class_normalized == "oto":
            if len(child_orders) == 1 or (
                not child_orders and (secondary_limit_price is not None) != (secondary_stop_price is not None)
            ):
                order_class_value = Order.OrderClass.OTO
            elif len(child_orders) > 1:
                order_class_value = Order.OrderClass.BRACKET
            else:
                order_class_value = Order.OrderClass.SIMPLE
        elif order_class_normalized == "oco":
            if len(child_orders) == 2 or (
                not child_orders and limit_price_value is not None and stop_price_value is not None
            ):
                order_class_value = Order.OrderClass.OCO
            else:
                order_class_value = Order.OrderClass.SIMPLE
        else:
            order_class_value = order_class_raw

        if order_class_value == Order.OrderClass.MULTILEG:
            underlying = child_orders[0].asset.symbol if child_orders else symbol
            asset = Asset(underlying, asset_type=Asset.AssetType.MULTILEG)
        elif mapped_asset_type == Asset.AssetType.OPTION:
            asset = Asset.symbol2asset(symbol)
        elif mapped_asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            event_outcome = self._normalize_event_outcome(
                self._response_field(response, "event_outcome") or resp_raw.get("event_outcome")
            )
            asset = Asset(
                symbol=symbol,
                asset_type=Asset.AssetType.PREDICTION_CONTRACT,
                outcome=event_outcome,
                precision="0.01",
            )
        else:
            asset = Asset(symbol=symbol, asset_type=mapped_asset_type)

        use_secondary_prices = (
            order_class_value in (Order.OrderClass.BRACKET, Order.OrderClass.OTO)
            and not child_orders
        )

        # Construct Order object
        order = Order(
            strategy_name,
            asset,
            quantity=Decimal(str(qty_value)),
            side=side_value,
            avg_fill_price=avg_fill_price_value,
            limit_price=limit_price_value if order_type_normalized != "stop_limit" else None,
            stop_price=stop_price_value,
            stop_limit_price=stop_limit_price,
            trail_price=trail_price_value if trail_price_value else None,
            trail_percent=trail_percent_value if trail_percent_value else None,
            secondary_limit_price=secondary_limit_price if use_secondary_prices else None,
            secondary_stop_price=secondary_stop_price if use_secondary_prices else None,
            secondary_stop_limit_price=secondary_stop_limit_price if use_secondary_prices else None,
            time_in_force=time_in_force_value,
            order_class=order_class_value,
            child_orders=child_orders,
            order_type=Order.OrderType.TRAIL if order_type_normalized == "trailing_stop" else order_type_value,
            # Prefer raw first to avoid MagicMock traps
            date_created=(resp_raw.get('created_at') if isinstance(resp_raw, dict) else None) or getattr(response, 'created_at', None),
            # TODO: remove hardcoding in case Alpaca allows crypto to crypto trading
            quote=Asset(symbol="USD", asset_type="forex"),
        )
        order.set_identifier(identifier_value)
        order.broker_create_date = (resp_raw.get('created_at') if isinstance(resp_raw, dict) else None) or getattr(response, 'created_at', None)
        order.broker_update_date = (resp_raw.get('updated_at') if isinstance(resp_raw, dict) else None) or getattr(response, 'updated_at', None)
        order.status = status_value
        order.broker_status = str(status_value) if status_value is not None else None
        filled_qty = resp_raw.get("filled_qty") if "filled_qty" in resp_raw else getattr(response, "filled_qty", None)
        if isinstance(filled_qty, (str, int, float)):
            order.filled_quantity = Decimal(str(filled_qty))
        from uuid import UUID

        for field in ("replaces", "replaced_by"):
            relation = resp_raw.get(field) or getattr(response, field, None)
            if isinstance(relation, (str, UUID)):
                setattr(order, field, str(relation))
        order.update_raw(response)
        return order

    def _pull_broker_order(self, identifier):
        """Get a broker order representation by its id"""
        return self._get_order_by_id_safe(identifier, nested=True)

    def _pull_broker_all_orders_raw(self):
        """Paginate Alpaca /v2/orders as raw JSON dicts (bypasses alpaca-py AssetClass enum)."""
        import pandas as pd

        recent = self._raw_trading_request(
            "GET", "/orders", {"status": "all", "limit": 100, "nested": "true"}
        )
        orders = {}
        for order in recent or []:
            oid = self._response_field(order, "id")
            if oid is not None:
                orders[str(oid)] = order
        until_ts = None
        while True:
            params = {"status": "open", "limit": 500, "nested": "true"}
            if until_ts is not None:
                params["until"] = until_ts.isoformat().replace("+00:00", "Z")
            page = self._raw_trading_request("GET", "/orders", params) or []
            for order in page:
                oid = self._response_field(order, "id")
                if oid is not None:
                    orders[str(oid)] = order
            if len(page) < 500:
                break
            parsed_times = []
            for order in page:
                raw_ts = self._response_field(order, "submitted_at")
                if raw_ts is not None:
                    ts = pd.Timestamp(raw_ts)
                    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
                    parsed_times.append(ts)
            if not parsed_times:
                break
            cursor = min(parsed_times)
            if until_ts is not None and cursor >= until_ts:
                raise ValueError("Alpaca open-order pagination did not advance")
            until_ts = cursor
        return list(orders.values())

    def _pull_broker_all_orders(self):
        """Get the broker orders"""
        # Use GetOrdersRequest with status="all" to get both open and filled orders
        # This is crucial for OAuth polling since orders can be filled quickly
        from alpaca.trading.enums import QueryOrderStatus
        from alpaca.trading.requests import GetOrdersRequest

        # Recent terminal executions are needed for callbacks, but they must not
        # displace older working orders from a bounded recent-history response.
        try:
            recent = self.api.get_orders(filter=GetOrdersRequest(status=QueryOrderStatus.ALL, limit=100, nested=True))
            orders = {str(self._response_field(order, "id")): order for order in recent}
            until = None
            while True:
                page = self.api.get_orders(filter=GetOrdersRequest(
                    status=QueryOrderStatus.OPEN, limit=500, until=until, nested=True,
                ))
                for order in page:
                    orders[str(self._response_field(order, "id"))] = order
                if len(page) < 500:
                    break
                cursor = min(
                    self._response_field(order, "submitted_at")
                    for order in page
                    if self._response_field(order, "submitted_at") is not None
                )
                if until is not None and cursor >= until:
                    raise ValueError("Alpaca open-order pagination did not advance")
                until = cursor
            return list(orders.values())
        except Exception as exc:
            if not self._is_pydantic_validation_error(exc):
                raise
            logger.debug(
                "Alpaca get_orders hit Pydantic ValidationError (likely event_contract); "
                "falling back to raw GET /v2/orders pagination."
            )
            return self._pull_broker_all_orders_raw()

    def _flatten_order(self, order):
        """Some submitted orders may trigger other orders.
        _flatten_order returns a list containing the main order
        and all the derived ones"""
        orders = [order]
        raw_legs = self._response_field(getattr(order, "_raw", None), "legs")
        if raw_legs:
            strategy_name = order.strategy
            for json_sub_order in raw_legs:
                sub_order = self._parse_broker_order(json_sub_order, strategy_name)
                orders.append(sub_order)

        return orders




    def _submit_orders(self, orders, is_multileg=False, order_type=None, duration="day", price=None):
        """
        Submit multiple orders to the broker. Supports multi-leg (MLeg) orders for options.
        """
        if not orders or len(orders) == 0:
            return

        if is_multileg:
            tag = orders[0].tag if hasattr(orders[0], "tag") and orders[0].tag else orders[0].strategy
            parent_order = self._submit_multileg_order(orders, order_type, duration, price, tag)
            return [parent_order]
        else:
            sub_orders = []
            for order in orders:
                sub_orders.append(self._submit_order(order))
            return sub_orders

    def _submit_multileg_order(self, orders, order_type="limit", duration="day", price=None, tag=None):
        """
        Submit a multi-leg (MLeg) options order to Alpaca.

        Note:
        - Tradier uses "credit" for net credit (receive premium) and "debit" for net debit (pay premium).
        - Alpaca only supports "market" and "limit" for multi-leg orders.
        - We convert "credit", "debit", and "even" to "limit" for Alpaca, as both are limit orders in Alpaca's API.
        - Alpaca uses a positive net limit for a debit and a negative limit for a credit.
        - Alpaca requires that the leg ratio quantities are relatively prime (GCD == 1).
        """
        requested_multileg_type = order_type if order_type in ("credit", "debit", "even") else None
        from lumibot.tools.helpers import get_multileg_quantity_units

        package_quantity, leg_ratios = get_multileg_quantity_units(order.quantity for order in orders)

        # Convert Tradier-specific order types to Alpaca-supported types
        if requested_multileg_type is not None:
            order_type = "limit"
        elif order_type is None and price is None and all(
            str(getattr(o, "order_type", "")).lower() == str(Order.OrderType.MARKET).lower() for o in orders
        ):
            # Every leg is a plain market order and no package price was given:
            # Alpaca accepts a market mleg package, so send it as one.
            order_type = "market"
        # All legs must have the same underlying symbol
        symbol = orders[0].asset.symbol
        qty = str(package_quantity)
        # Compose legs
        legs = []
        for order, ratio in zip(orders, leg_ratios):
            self.resolve_option_order_intent(order)
            # Format option symbol
            if order.asset.asset_type == Asset.AssetType.OPTION:
                strike_formatted = f"{order.asset.strike:08.3f}".replace('.', '').rjust(8, '0')
                date = order.asset.expiration.strftime("%y%m%d")
                option_symbol = f"{index_option_root(order.asset.symbol, order.asset.expiration)}{date}{order.asset.right[0]}{strike_formatted}"
            else:
                option_symbol = order.asset.symbol
            # Determine leg side + position intent for Alpaca's mleg payload.
            # - leg.side must be "buy" or "sell"
            # - leg.position_intent must be one of: buy_to_open, buy_to_close, sell_to_open, sell_to_close
            raw_side = order.side
            if raw_side in ("buy_to_open", "buy_to_close"):
                leg_side = "buy"
            elif raw_side in ("sell_to_open", "sell_to_close"):
                leg_side = "sell"
            else:
                raise ValueError(f"Alpaca option leg requires explicit position intent, got {raw_side}")
            legs.append({
                "symbol": option_symbol,
                "ratio_qty": str(ratio),
                "side": leg_side,
                "position_intent": str(raw_side)
            })
        # For multi-leg orders, we need to set the primary asset info from the first leg
        first_order = orders[0]
        
        # Determine top-level side for Alpaca.
        # Alpaca mleg orders require a primary side; for debit/credit packages, this should
        # reflect the net debit/credit rather than the first leg ordering.
        if requested_multileg_type == "debit":
            side = "buy"
        elif requested_multileg_type == "credit":
            side = "sell"
        else:
            side = first_order.side
            if side in ("buy_to_open", "buy_to_close"):
                side = "buy"
            elif side in ("sell_to_open", "sell_to_close"):
                side = "sell"
        
        # multileg is not a valid order_class for Alpaca. It is mleg now, and cannot be combined with a symbol.

        # Compose order payload
        kwargs = {
            # "symbol": symbol,  # Required: Primary symbol.   Not allowed for mleg order
            "qty": qty,        # Required: Total quantity
            "side": side,      # Required: Primary side (buy/sell)
            "type": order_type or "limit",  # Required: Order type
            "order_class": "mleg",      # Required: Must be "mleg" for multi-leg orders
            "time_in_force": duration,      # Required: Duration
            "legs": legs,      # Required: Individual legs
        }
        # For limit/credit/debit orders, price is required
        if (order_type in ["limit", "credit", "debit", None]) and price is None:
            raise ValueError("limit price is required for limit orders (multi-leg) on Alpaca.")
        if price is not None:
            # Ensure limit price is at most 2 decimal places (Alpaca requirement)
            limit_price = round(float(price), 2)
            if requested_multileg_type == "credit":
                limit_price = -abs(limit_price)
            elif requested_multileg_type == "debit":
                limit_price = abs(limit_price)
            elif requested_multileg_type == "even":
                limit_price = 0.0
            kwargs["limit_price"] = limit_price
        # Generate an idempotent client_order_id before sending so alpaca-py 504 retries
        # cannot create duplicate live orders and ambiguous errors can reconcile by client ID.
        explicit_coids = []
        for o in orders:
            if isinstance(getattr(o, "custom_params", None), dict) and o.custom_params.get("client_order_id"):
                validated = self._validate_client_order_id(o.custom_params["client_order_id"])
                if validated and validated not in explicit_coids:
                    explicit_coids.append(validated)
        if len(explicit_coids) > 1:
            raise ValueError(
                f"Conflicting client_order_id values across multi-leg orders: {explicit_coids}."
            )
        client_order_id = explicit_coids[0] if explicit_coids else ""
        is_generated_coid = not client_order_id
        if is_generated_coid:
            existing_generated = (
                getattr(orders[0], "_generated_client_order_id", None)
                if not getattr(orders[0], "_alpaca_broker_accepted", False)
                else None
            )
            if existing_generated:
                client_order_id = existing_generated
            else:
                import uuid
                client_order_id = f"lb-mleg-{uuid.uuid4().hex[:32]}"
                orders[0]._generated_client_order_id = client_order_id
        kwargs["client_order_id"] = client_order_id

        # Submit order
        try:
            try:
                response = self.api.submit_order(order_data=OrderData(**kwargs))
            except Exception as submit_err:
                response = self._recover_submitted_order_by_client_id(
                    client_order_id,
                    submit_err=submit_err,
                    is_generated_client_id=is_generated_coid,
                    expected_qty=qty,
                    expected_order_class="mleg",
                    expected_order_type=kwargs.get("type"),
                    expected_limit_price=kwargs.get("limit_price"),
                    expected_legs=legs,
                )
                if response is None:
                    raise submit_err
            parent_asset = Asset(symbol=symbol)
            parent_order = Order(
                identifier=response.id,
                asset=parent_asset,
                strategy=orders[0].strategy,
                order_class=Order.OrderClass.MULTILEG,
                side=orders[0].side,
                quantity=package_quantity,
                order_type=orders[0].order_type,
                time_in_force=duration,
                limit_price=kwargs.get("limit_price"),
                tag=tag,
                # Keep initial status SUBMITTED so polling/stream reconciliation processes
                # any terminal transition (e.g. filled/canceled) through the full lifecycle.
                status=Order.OrderStatus.SUBMITTED,
            )
            for o in orders:
                self._clear_retry_error_state(o)
                if o.status == Order.OrderStatus.ERROR:
                    o.status = Order.OrderStatus.SUBMITTED
                o.parent_identifier = parent_order.identifier
                o._alpaca_broker_accepted = True
            parent_order.child_orders = orders
            parent_order.update_raw(response)
            Broker._mark_local_order_ownership(parent_order)
            self._unprocessed_orders.append(parent_order)
            return parent_order
        except Exception as e:
            for o in orders:
                o.set_error(e)
            raise

    @staticmethod
    def _clear_retry_error_state(order) -> None:
        """Clear stale error/completion markers left by an earlier failed submit attempt."""
        if getattr(order, "_error", None) is not None or getattr(order, "error_message", None) is not None:
            order._error = None
            order.error_message = None
            closed_event = getattr(order, "_closed_event", None)
            if closed_event is not None:
                closed_event.clear()

    @staticmethod
    def _validate_client_order_id(raw_value) -> str:
        """Normalize and validate an Alpaca client_order_id (max 48 chars, never truncated)."""
        client_order_id = str(raw_value or "").strip()
        if len(client_order_id) > 48:
            raise ValueError(
                f"Alpaca client_order_id must be at most 48 characters (got {len(client_order_id)})."
            )
        return client_order_id

    @staticmethod
    def _extract_http_status_code(err: Exception | None) -> int | None:
        if err is None:
            return None
        for candidate in (
            getattr(err, "status_code", None),
            getattr(getattr(err, "response", None), "status_code", None),
        ):
            if isinstance(candidate, int):
                return candidate
            if isinstance(candidate, str) and candidate.isdigit():
                return int(candidate)
        return None

    @staticmethod
    def _normalize_recovery_enum(value) -> str:
        raw = getattr(value, "value", value)
        return str(raw or "").strip().lower()

    @staticmethod
    def _decimals_equal(left, right) -> bool:
        try:
            return Decimal(str(left)) == Decimal(str(right))
        except Exception:
            return False

    @classmethod
    def _leg_field(cls, leg, field: str):
        return leg.get(field) if isinstance(leg, dict) else getattr(leg, field, None)

    def _recovered_legs_match_intent(self, recovered_legs, expected_legs, expected_qty) -> bool:
        if len(recovered_legs) != len(expected_legs):
            return False
        pkg_qty = Decimal(str(expected_qty)) if expected_qty is not None else Decimal("1")
        check_qty = any(self._leg_field(leg, "qty") is not None for leg in recovered_legs)
        check_intent = any(
            self._normalize_recovery_enum(self._leg_field(leg, "position_intent"))
            for leg in recovered_legs
        )

        def _exp_key(leg):
            sym = str(self._leg_field(leg, "symbol") or "").strip().upper()
            side = self._normalize_recovery_enum(self._leg_field(leg, "side"))
            ratio = self._leg_field(leg, "ratio_qty")
            qty_key = (pkg_qty * Decimal(str(ratio if ratio is not None else 1))).normalize() if check_qty else None
            intent_key = self._normalize_recovery_enum(self._leg_field(leg, "position_intent")) if check_intent else ""
            return (sym, side, qty_key, intent_key)

        def _rec_key(leg):
            sym = str(self._leg_field(leg, "symbol") or "").strip().upper()
            side = self._normalize_recovery_enum(self._leg_field(leg, "side"))
            raw_qty = self._leg_field(leg, "qty")
            if check_qty:
                try:
                    qty_key = Decimal(str(raw_qty)).normalize() if raw_qty is not None else None
                except Exception:
                    qty_key = str(raw_qty)
            else:
                qty_key = None
            intent_key = self._normalize_recovery_enum(self._leg_field(leg, "position_intent")) if check_intent else ""
            return (sym, side, qty_key, intent_key)

        return Counter(_exp_key(leg) for leg in expected_legs) == Counter(_rec_key(leg) for leg in recovered_legs)

    def _recovered_order_matches_intent(
        self,
        recovered,
        client_order_id: str,
        *,
        expected_symbol: str | None = None,
        expected_side: str | None = None,
        expected_qty=None,
        expected_order_class: str | None = None,
        expected_order_type: str | None = None,
        expected_limit_price=None,
        expected_stop_price=None,
        expected_trail_price=None,
        expected_trail_percent=None,
        expected_legs=None,
        expected_event_outcome: str | None = None,
    ) -> bool:
        """Verify that a broker order looked up by client_order_id matches the submitted intent."""
        recovered_coid = self._response_field(recovered, "client_order_id")
        if isinstance(recovered_coid, str) and recovered_coid.strip() and recovered_coid.strip() != client_order_id:
            return False

        if expected_symbol:
            recovered_symbol = self._response_field(recovered, "symbol")
            if isinstance(recovered_symbol, str) and recovered_symbol.strip():
                norm_expected = str(expected_symbol).strip().upper().replace("/", "")
                norm_recovered = recovered_symbol.strip().upper().replace("/", "")
                if norm_expected != norm_recovered:
                    return False

        if expected_side:
            recovered_side = self._response_field(recovered, "side")
            if recovered_side is not None:
                norm_rec_side = self._normalize_recovery_enum(recovered_side)
                if norm_rec_side and norm_rec_side != self._normalize_recovery_enum(expected_side):
                    return False

        if expected_event_outcome is not None:
            recovered_outcome = self._normalize_event_outcome(self._response_field(recovered, "event_outcome"))
            if recovered_outcome != self._normalize_event_outcome(expected_event_outcome):
                return False

        if expected_qty is not None:
            recovered_qty = self._response_field(recovered, "qty")
            if isinstance(recovered_qty, (int, float, Decimal, str)) and str(recovered_qty).strip():
                if not self._decimals_equal(recovered_qty, expected_qty):
                    return False

        if expected_order_class is not None:
            recovered_class = self._response_field(recovered, "order_class")
            if recovered_class is not None:
                class_aliases = {"": "simple", "simple": "simple", "multileg": "mleg", "mleg": "mleg"}
                norm_expected_cls = class_aliases.get(
                    self._normalize_recovery_enum(expected_order_class),
                    self._normalize_recovery_enum(expected_order_class),
                )
                norm_recovered_cls = class_aliases.get(
                    self._normalize_recovery_enum(recovered_class),
                    self._normalize_recovery_enum(recovered_class),
                )
                if norm_recovered_cls and norm_expected_cls and norm_recovered_cls != norm_expected_cls:
                    return False

        if expected_order_type is not None:
            recovered_type = self._response_field(recovered, "order_type")
            if recovered_type is None:
                raw_type = self._response_field(recovered, "type")
                if isinstance(raw_type, str) or hasattr(raw_type, "value"):
                    recovered_type = raw_type
            if recovered_type is not None:
                type_aliases = {"trailing_stop": "trail", "trail": "trail"}
                norm_exp_type = type_aliases.get(
                    self._normalize_recovery_enum(expected_order_type),
                    self._normalize_recovery_enum(expected_order_type),
                )
                norm_rec_type = type_aliases.get(
                    self._normalize_recovery_enum(recovered_type),
                    self._normalize_recovery_enum(recovered_type),
                )
                if norm_rec_type and norm_exp_type and norm_rec_type != norm_exp_type:
                    return False

        for field_name, exp_price in (
            ("limit_price", expected_limit_price),
            ("stop_price", expected_stop_price),
            ("trail_price", expected_trail_price),
            ("trail_percent", expected_trail_percent),
        ):
            if exp_price is not None:
                rec_price = self._response_field(recovered, field_name)
                if isinstance(rec_price, (int, float, Decimal, str)) and str(rec_price).strip():
                    if not self._decimals_equal(rec_price, exp_price):
                        return False

        if expected_legs:
            recovered_legs = self._response_field(recovered, "legs")
            if isinstance(recovered_legs, list) and recovered_legs:
                if not self._recovered_legs_match_intent(recovered_legs, expected_legs, expected_qty):
                    return False

        return True

    def _recover_submitted_order_by_client_id(
        self,
        client_order_id: str | None,
        *,
        submit_err: Exception | None = None,
        is_generated_client_id: bool = False,
        expected_symbol: str | None = None,
        expected_side: str | None = None,
        expected_qty=None,
        expected_order_class: str | None = None,
        expected_order_type: str | None = None,
        expected_limit_price=None,
        expected_stop_price=None,
        expected_trail_price=None,
        expected_trail_percent=None,
        expected_legs=None,
        expected_event_outcome: str | None = None,
        use_raw_lookup: bool = False,
    ):
        """Look up an order by client_order_id after an ambiguous submit error (e.g. 504/timeout).

        Definite HTTP 4xx client rejections (other than 408 Request Timeout, or HTTP 422
        when retrying an adapter-generated client_order_id from an unresolved attempt) never
        recover an earlier order, and any recovered order must match the submitted intent
        before it is attached to the caller's order.
        """
        if not client_order_id:
            return None
        status_code = self._extract_http_status_code(submit_err)
        if status_code is not None and 400 <= status_code < 500 and status_code != 408:
            if not (is_generated_client_id and status_code == 422):
                return None

        recovered = None
        if use_raw_lookup:
            try:
                recovered = self._raw_trading_request(
                    "GET", "/orders:by_client_order_id", {"client_order_id": client_order_id}
                )
            except Exception:
                return None
        else:
            getter = getattr(self.api, "get_order_by_client_id", None)
            if not callable(getter):
                return None
            try:
                recovered = getter(client_order_id)
            except Exception as exc:
                if self._is_pydantic_validation_error(exc):
                    try:
                        recovered = self._raw_trading_request(
                            "GET", "/orders:by_client_order_id", {"client_order_id": client_order_id}
                        )
                    except Exception:
                        return None
                else:
                    return None

        recovered_id = self._response_field(recovered, "id")
        if recovered is None or not recovered_id:
            return None
        if not self._recovered_order_matches_intent(
            recovered,
            client_order_id,
            expected_symbol=expected_symbol,
            expected_side=expected_side,
            expected_qty=expected_qty,
            expected_order_class=expected_order_class,
            expected_order_type=expected_order_type,
            expected_limit_price=expected_limit_price,
            expected_stop_price=expected_stop_price,
            expected_trail_price=expected_trail_price,
            expected_trail_percent=expected_trail_percent,
            expected_legs=expected_legs,
            expected_event_outcome=expected_event_outcome,
        ):
            logger.warning(
                f"Refusing to attach Alpaca order {recovered_id} for "
                f"client_order_id={client_order_id}: broker order does not match submitted intent."
            )
            return None
        logger.warning(
            f"Recovered Alpaca order {recovered_id} via client_order_id={client_order_id} "
            "after ambiguous submit error."
        )
        return recovered

    def _submit_prediction_contract_order(self, order):
        """Validate and submit an Alpaca event contract (prediction market) order via raw REST."""
        if order.order_class != Order.OrderClass.SIMPLE:
            raise ValueError(
                f"{order.order_class} orders are not supported for prediction contracts by Alpaca."
            )
        if order.order_type != Order.OrderType.LIMIT:
            raise ValueError(
                f"{order.order_type} orders are not supported for prediction contracts by Alpaca; "
                "use a limit order instead."
            )

        event_outcome = self._normalize_event_outcome(getattr(order.asset, "outcome", None))
        if event_outcome is None:
            raise ValueError(
                "Alpaca prediction contract orders require Asset outcome='yes' or outcome='no'."
            )

        _, qty_str = self._validate_prediction_contract_qty(order.quantity)
        limit_dec, limit_str = self._validate_prediction_contract_limit_price(order.limit_price)

        tif = str(order.time_in_force or "day").strip().lower()
        if tif not in self._PREDICTION_CONTRACT_ALLOWED_TIFS:
            allowed_str = ", ".join(sorted(self._PREDICTION_CONTRACT_ALLOWED_TIFS))
            raise ValueError(
                f"Invalid time_in_force '{tif}' for Alpaca prediction contract order; "
                f"supported values are: {allowed_str}."
            )

        side_raw = str(order.side or "").strip().lower()
        if side_raw in ("buy", "buy_to_open", "buy_to_close"):
            side = "buy"
        elif side_raw in ("sell", "sell_to_open", "sell_to_close"):
            side = "sell"
        else:
            raise ValueError(
                f"Unsupported side '{order.side}' for Alpaca prediction contract order; use buy or sell."
            )

        trade_symbol = str(order.asset.symbol or "").strip()
        if not trade_symbol:
            raise ValueError("Alpaca prediction contract order requires a non-empty contract symbol.")

        payload: dict[str, object] = {
            "symbol": trade_symbol,
            "qty": qty_str,
            "side": side,
            "type": "limit",
            "limit_price": limit_str,
            "time_in_force": tif,
            "event_outcome": event_outcome,
        }

        if getattr(order, "custom_params", None):
            payload.update(order.custom_params)
            # Re-validate key fields after custom_params merge so caller overrides stay safe
            # and never desynchronize broker execution from the tracked Order identity/side.
            if str(payload.get("type", "")).strip().lower() != "limit":
                raise ValueError(
                    "Only limit orders are supported for prediction contracts by Alpaca."
                )
            payload["type"] = "limit"
            merged_symbol = str(payload.get("symbol") or "").strip()
            if not merged_symbol:
                raise ValueError("Alpaca prediction contract order requires a non-empty contract symbol.")
            if merged_symbol.upper() != trade_symbol.upper():
                raise ValueError(
                    f"custom_params symbol '{merged_symbol}' conflicts with order asset symbol '{trade_symbol}'."
                )
            payload["symbol"] = trade_symbol

            merged_outcome = self._normalize_event_outcome(payload.get("event_outcome"))
            if merged_outcome is None:
                raise ValueError("Alpaca prediction contract orders require event_outcome='yes' or 'no'.")
            if merged_outcome != event_outcome:
                raise ValueError(
                    f"custom_params event_outcome '{merged_outcome}' conflicts with order asset outcome '{event_outcome}'."
                )
            payload["event_outcome"] = event_outcome

            merged_side_raw = str(payload.get("side") or "").strip().lower()
            if merged_side_raw in ("buy", "buy_to_open", "buy_to_close"):
                merged_side = "buy"
            elif merged_side_raw in ("sell", "sell_to_open", "sell_to_close"):
                merged_side = "sell"
            else:
                raise ValueError(
                    f"Unsupported side '{payload.get('side')}' for Alpaca prediction contract order; use buy or sell."
                )
            if merged_side != side:
                raise ValueError(
                    f"custom_params side '{merged_side}' conflicts with order side '{side}'."
                )
            payload["side"] = side

            qty_dec, payload["qty"] = self._validate_prediction_contract_qty(payload.get("qty"))
            order.quantity = qty_dec
            limit_dec, payload["limit_price"] = self._validate_prediction_contract_limit_price(
                payload.get("limit_price")
            )
            tif = str(payload.get("time_in_force") or "day").strip().lower()
            if tif not in self._PREDICTION_CONTRACT_ALLOWED_TIFS:
                allowed_str = ", ".join(sorted(self._PREDICTION_CONTRACT_ALLOWED_TIFS))
                raise ValueError(
                    f"Invalid time_in_force '{tif}' for Alpaca prediction contract order; "
                    f"supported values are: {allowed_str}."
                )
            payload["time_in_force"] = tif

        if tif == "gtd":
            raw_expires = payload.get("expires_at") or getattr(order, "good_till_date", None)
            if raw_expires is None:
                raise ValueError(
                    "GTD prediction contract orders on Alpaca require expires_at or good_till_date."
                )
            payload["expires_at"] = self._format_rfc3339_utc(raw_expires)

        client_order_id = self._validate_client_order_id(payload.get("client_order_id"))
        is_generated_coid = not client_order_id
        if is_generated_coid:
            existing_generated = (
                getattr(order, "_generated_client_order_id", None)
                if not getattr(order, "_alpaca_broker_accepted", False)
                else None
            )
            if existing_generated:
                client_order_id = existing_generated
            else:
                import uuid

                client_order_id = f"lb-{uuid.uuid4().hex[:32]}"
                order._generated_client_order_id = client_order_id
        payload["client_order_id"] = client_order_id

        try:
            try:
                response = self._raw_trading_request("POST", "/orders", payload)
            except Exception as submit_err:
                response = self._recover_submitted_order_by_client_id(
                    client_order_id,
                    submit_err=submit_err,
                    is_generated_client_id=is_generated_coid,
                    expected_symbol=trade_symbol,
                    expected_side=str(payload["side"]),
                    expected_qty=str(payload["qty"]),
                    expected_order_class="simple",
                    expected_order_type="limit",
                    expected_limit_price=str(payload["limit_price"]),
                    expected_event_outcome=str(payload["event_outcome"]),
                    use_raw_lookup=True,
                )
                if response is None:
                    raise submit_err

            response_id = self._response_field(response, "id")
            response_status = self._response_field(response, "status")
            order.set_identifier(response_id)
            order.limit_price = float(limit_dec)
            order.time_in_force = tif
            order._alpaca_broker_accepted = True
            self._clear_retry_error_state(order)
            order.status = response_status
            order.update_raw(response)
            self._unprocessed_orders.append(order)
        except Exception as e:
            order.set_error(e)
            logger.error(
                colored(
                    f"{order} did not go through. The following error occurred: {e}",
                    color="red",
                )
            )
            raise

        return order

    def _submit_order(self, order):
        """Submit an order for an asset (single-leg, including options and prediction contracts)"""
        if order.asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT:
            return self._submit_prediction_contract_order(order)

        # For Alpaca, only "gtc" and "ioc" orders are supported for crypto
        # TODO: change this if Alpaca allows new order types for crypto
        if order.asset.asset_type == Asset.AssetType.CRYPTO:
            tif_lower = str(order.time_in_force or "").lower()
            if tif_lower not in ("gtc", "ioc"):
                order.time_in_force = "gtc"
            else:
                order.time_in_force = tif_lower
        # For Alpaca, only "day" is supported for option orders
        elif order.asset.asset_type == Asset.AssetType.OPTION:
            order.time_in_force = "day"

        qty = str(order.quantity)

        # Compose symbol for option
        if order.asset.asset_type == Asset.AssetType.OPTION:
            strike_formatted = f"{order.asset.strike:08.3f}".replace('.', '').rjust(8, '0')
            date = order.asset.expiration.strftime("%y%m%d")
            trade_symbol = f"{index_option_root(order.asset.symbol, order.asset.expiration)}{date}{order.asset.right[0]}{strike_formatted}"
        elif order.asset.asset_type == Asset.AssetType.CRYPTO:
            trade_symbol = f"{order.asset.symbol}/{order.quote.symbol}"
        else:
            trade_symbol = self._normalize_symbol_for_broker(order.asset.symbol, asset_type=order.asset.asset_type)

        # OCO is an exit pair and Alpaca requires type "limit" for it. A bracket/OTO
        # entry is sent as the type the strategy asked for (market or limit); any
        # other entry is refused rather than silently turned into a market order.
        alpaca_type = order.order_type
        if order.order_class == Order.OrderClass.OCO:
            alpaca_type = Order.OrderType.LIMIT
        elif order.order_class in [Order.OrderClass.BRACKET, Order.OrderClass.OTO]:
            if order.order_type not in (Order.OrderType.MARKET, Order.OrderType.LIMIT):
                raise ValueError(
                    f"A {order.order_type} entry for a {order.order_class} order is not supported by Alpaca "
                    "in LumiBot. Use a market or limit entry."
                )
        if order.order_class in [Order.OrderClass.OCO, Order.OrderClass.OTO, Order.OrderClass.BRACKET]:
            if any(child.order_type == Order.OrderType.TRAIL for child in order.child_orders):
                raise ValueError(
                    "A trailing stop leg on a bracket, OTO or OCO order is not supported by Alpaca: its "
                    "stop_loss leg takes only a fixed stop_price. Submit the trailing stop as its own order "
                    "after the entry fills."
                )

        # Validate stop-limit orders must have both stop and limit prices
        if order.order_type == Order.OrderType.STOP_LIMIT and (order.stop_price is None or order.stop_limit_price is None):
            raise ValueError("stop limit orders require both stop and limit price")

        # Determine raw prices
        raw_limit = order.limit_price if order.order_type != Order.OrderType.STOP_LIMIT else order.stop_limit_price
        raw_stop = order.stop_price
        raw_trail = order.trail_price
        raw_trail_pct = order.trail_percent

        # Helper to round according to asset type
        def _round_price(val: float) -> float:
            if order.asset.asset_type == Asset.AssetType.STOCK:
                return round(val, 2) if val >= 1.0 else round(val, 4)
            if order.asset.asset_type == Asset.AssetType.CRYPTO:
                return round(val, 9)
            # options and others: use 3 decimals by default
            return round(val, 3)

        # Apply rounding
        limit_price = _round_price(float(raw_limit)) if raw_limit is not None else None
        stop_price = _round_price(float(raw_stop)) if raw_stop is not None else None
        trail_price = _round_price(float(raw_trail)) if raw_trail is not None else None
        trail_percent = _round_price(float(raw_trail_pct)) if raw_trail_pct is not None else None

        # Map extended side values to simple buy/sell for Alpaca API
        side = order.side
        if side in ("buy_to_open", "buy_to_close"):
            side = "buy"
        elif side in ("sell_to_open", "sell_to_close"):
            side = "sell"

        # Build kwargs with rounded values and mapped side.
        # Alpaca rejects OCO submissions that carry top-level limit_price/stop_price
        # alongside the nested take_profit / stop_loss legs.
        is_oco = order.order_class == Order.OrderClass.OCO
        kwargs = {
            "symbol": trade_symbol,
            "qty": str(order.quantity),
            "side": side, # Use the mapped side value
            "type": alpaca_type,
            "order_class": order.order_class,
            "time_in_force": order.time_in_force,
            # Crypto can use 9 decimal places on Alpaca
            "limit_price": None if is_oco else (str(limit_price) if limit_price is not None else None),
            "stop_price": None if is_oco else (str(stop_price) if stop_price is not None else None),
            "trail_price": None if is_oco else (str(trail_price) if trail_price is not None else None),
            "trail_percent": None if is_oco else (str(trail_percent) if trail_percent is not None else None),
        }
        if order.asset.asset_type == Asset.AssetType.OPTION:
            kwargs["position_intent"] = str(order.side)
        # Remove items with None values
        kwargs = {k: v for k, v in kwargs.items() if v}

        # INJECT STRATEGY‑LEVEL CUSTOM_PARAMS
        if getattr(order, "custom_params", None):
            logger.info(f"🔧 ALPACA ORDER SUBMISSION - custom_params: {order.custom_params} for {order.asset}")
            kwargs.update(order.custom_params)
            logger.info(f"🔧 ALPACA ORDER SUBMISSION - Final kwargs being sent to Alpaca: {kwargs}")

        # Ensure every Alpaca order has a stable client_order_id (<=48 chars) before the first POST
        # so alpaca-py 504 retries are idempotent and ambiguous errors can recover accepted orders.
        # Keep generated IDs on the order instance rather than mutating caller-supplied custom_params,
        # and reuse them across retries until Alpaca has actually accepted the submission.
        client_order_id = self._validate_client_order_id(kwargs.get("client_order_id"))
        is_generated_coid = not client_order_id
        if is_generated_coid:
            existing_generated = (
                getattr(order, "_generated_client_order_id", None)
                if not getattr(order, "_alpaca_broker_accepted", False)
                else None
            )
            if existing_generated:
                client_order_id = existing_generated
            else:
                import uuid
                client_order_id = f"lb-{uuid.uuid4().hex[:32]}"
                order._generated_client_order_id = client_order_id
        kwargs["client_order_id"] = client_order_id

        if order.order_class in [Order.OrderClass.OCO, Order.OrderClass.OTO, Order.OrderClass.BRACKET]:
            child_limit_orders = [child for child in order.child_orders if child.order_type == Order.OrderType.LIMIT]
            child_stop_orders = [child for child in order.child_orders if child.is_stop_order()]
            child_limit = child_limit_orders[0] if child_limit_orders else None
            child_stop = child_stop_orders[0] if child_stop_orders else None
            if child_limit:
                kwargs["take_profit"] = {
                    "limit_price": float(round(child_limit.limit_price, 2))
                    if isinstance(child_limit.limit_price, Decimal) else child_limit.limit_price,
                }
            elif is_oco and limit_price is not None:
                kwargs["take_profit"] = {"limit_price": float(limit_price)}

            if child_stop:
                kwargs["stop_loss"] = {
                    "stop_price": float(round(child_stop.stop_price, 2))
                    if isinstance(child_stop.stop_price, Decimal) else child_stop.stop_price,
                }
                if child_stop.stop_limit_price:
                    kwargs["stop_loss"]["limit_price"] = float(
                        round(child_stop.stop_limit_price, 2)
                        if isinstance(child_stop.stop_limit_price, Decimal) else child_stop.stop_limit_price
                    )
            elif is_oco and stop_price is not None:
                kwargs["stop_loss"] = {"stop_price": float(stop_price)}
                if order.stop_limit_price is not None:
                    kwargs["stop_loss"]["limit_price"] = float(_round_price(float(order.stop_limit_price)))

        try:
            # Conform stop/stop_limit prices for stocks to Alpaca's minimum increment (0.01)
            if order.asset.asset_type == Asset.AssetType.STOCK:
                # Conform stop_price
                if order.is_stop_order() and order.stop_price is not None:
                    orig_stop = order.stop_price
                    conformed = False
                    if _has_more_than_n_decimal_places(order.stop_price, 2):
                        order.stop_price = round(order.stop_price, 2)
                        conformed = True
                    if conformed:
                        logger.warning(
                            f"Order {order} was changed to conform to Alpaca's requirements. "
                            f"The stop price was changed from {orig_stop} to {order.stop_price}."
                        )
                    # Update kwargs for stop_price
                    if "stop_price" in kwargs:
                        kwargs["stop_price"] = str(order.stop_price)
                # Conform stop_limit_price
                if order.order_type == Order.OrderType.STOP_LIMIT and order.stop_limit_price is not None:
                    orig_stop_limit = order.stop_limit_price
                    conformed = False
                    if _has_more_than_n_decimal_places(order.stop_limit_price, 2):
                        order.stop_limit_price = round(order.stop_limit_price, 2)
                        conformed = True
                    if conformed:
                        logger.warning(
                            f"Order {order} was changed to conform to Alpaca's requirements. "
                            f"The stop limit price was changed from {orig_stop_limit} to {order.stop_limit_price}."
                        )
                    # Update kwargs for stop_loss.limit_price if present
                    if "stop_loss" in kwargs and "limit_price" in kwargs["stop_loss"]:
                        kwargs["stop_loss"]["limit_price"] = float(order.stop_limit_price)

            order_data = OrderData(**kwargs)
            try:
                response = self.api.submit_order(order_data=order_data)
            except Exception as submit_err:
                response = self._recover_submitted_order_by_client_id(
                    client_order_id,
                    submit_err=submit_err,
                    is_generated_client_id=is_generated_coid,
                    expected_symbol=kwargs.get("symbol"),
                    expected_side=kwargs.get("side"),
                    expected_qty=kwargs.get("qty"),
                    expected_order_class=kwargs.get("order_class"),
                    expected_order_type=kwargs.get("type"),
                    expected_limit_price=kwargs.get("limit_price"),
                    expected_stop_price=kwargs.get("stop_price"),
                    expected_trail_price=kwargs.get("trail_price"),
                    expected_trail_percent=kwargs.get("trail_percent"),
                )
                if response is None:
                    raise submit_err

            order.set_identifier(response.id)
            order._alpaca_broker_accepted = True
            self._clear_retry_error_state(order)
            order.status = response.status
            order.update_raw(response)
            self._unprocessed_orders.append(order)

        except Exception as e:
            order.set_error(e)
            message = str(e)
            if "stop price must not be greater than base price / 1.001" in message:
                logger.error(
                    colored(
                        f"{order} did not go through because the share base price became lesser than the stop loss price.",
                        color="red",
                    )
                )
            elif "sub-penny increment does not fulfill minimum pricing criteria" in message:
                logger.error(
                    colored(
                        f"{order} did not go through because the stop price or stop limit price does not conform to Alpaca's minimum increment (0.01).",
                        color="red",
                    )
                )
            elif "stop limit orders require both stop and limit price" in message:
                logger.error(
                    colored(
                        f"{order} did not go through because both stop and limit price must be set for stop limit orders.",
                        color="red",
                    )
                )
            else:
                logger.error(
                    colored(
                        f"{order} did not go through. The following error occurred: {e}",
                        color="red",
                    )
                )

            raise

        return order

    def _conform_order(self, order):
        """Conform an order to Alpaca's requirements
        See: https://docs.alpaca.markets/docs/orders-at-alpaca
        """
        if order.asset.asset_type == Asset.AssetType.STOCK and order.order_type == Order.OrderType.LIMIT:
            """
            The minimum price variance exists for limit orders.
            Orders received in excess of the minimum price variance will be rejected.
            Limit price >=$1.00: Max Decimals = 2
            Limit price <$1.00: Max Decimals = 4
            """
            orig_price = order.limit_price
            conformed = False
            if order.limit_price >= 1.0 and _has_more_than_n_decimal_places(order.limit_price, 2):
                    order.limit_price = round(order.limit_price, 2)
                    conformed = True
            elif order.limit_price < 1.0 and _has_more_than_n_decimal_places(order.limit_price, 4):
                order.limit_price = round(order.limit_price, 4)
                conformed = True

            if conformed:
                logger.warning(
                    f"Order {order} was changed to conform to Alpaca's requirements. "
                    f"The limit price was changed from {orig_price} to {order.limit_price}."
                )

    def cancel_order(self, order):
        """Cancel an order

        Parameters
        ----------
        order : Order
            The order to cancel

        Returns
        -------
        Order
            The order that was cancelled
        """
        from alpaca.common.exceptions import APIError

        try:
            self.api.cancel_order_by_id(order.identifier)
        except APIError as cancel_error:
            if cancel_error.status_code != 422:
                raise
            # A fill can win the cancellation race while stream delivery is
            # absent/delayed. The rejection is not proof of a fill: confirm the
            # exact order through REST before processing any terminal event.
            try:
                confirmed = self._pull_broker_order(order.identifier)
            except Exception:
                raise cancel_error from None
            if str(self._response_field(confirmed, "id", "")) != str(order.identifier):
                raise
            status = self._response_field(confirmed, "status")
            status = getattr(status, "value", status)
            if status == "canceled":
                if not order.is_canceled():
                    self._process_trade_event(order, self.CANCELED_ORDER)
                return
            if status != "filled":
                raise
            if not self._reconcile_confirmed_fill(order, confirmed):
                raise cancel_error

    def _reconcile_confirmed_fill(self, order, confirmed):
        """Normalize provider cumulative execution fields at the adapter boundary."""
        if str(self._response_field(confirmed, "id", "")) != str(order.identifier):
            return False
        status = self._response_field(confirmed, "status", "filled")
        terminal = str(getattr(status, "value", status)).lower() in ("filled", "fill")
        return self._reconcile_cumulative_execution(
            order,
            self._response_field(confirmed, "filled_qty"),
            self._response_field(confirmed, "filled_avg_price"),
            terminal=terminal,
            raw=confirmed,
        )


    def _modify_order(
            self,
            order: Order,
            limit_price: float | None = None,
            stop_price: float | None = None,
            quantity: float | Decimal | None = None,
        ):
            """
            Modify an existing Alpaca order via TradingClient (or raw REST for event contracts).
            No-ops if already filled or canceled. Supports modifying limit_price,
            stop_price, and/or whole-number quantity (qty) via ReplaceOrderRequest / PATCH.
            """
            # Must have been submitted
            if not order.identifier:
                raise ValueError(
                    "Order identifier is missing; cannot modify. Did you submit the order?"
                )

            is_prediction_contract = (
                getattr(order, "asset", None) is not None
                and order.asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT
            )
            if is_prediction_contract and stop_price is not None:
                raise ValueError(
                    "Stop price is not supported for prediction contracts by Alpaca."
                )

            qty_dec: Decimal | None = None
            qty_int: int | None = None
            if quantity is not None:
                qty_dec = Decimal(str(quantity))
                if not qty_dec.is_finite() or qty_dec <= 0:
                    raise ValueError("Order quantity must be positive")
                if qty_dec != qty_dec.to_integral_value():
                    raise ValueError("Alpaca ReplaceOrderRequest requires a positive whole-number quantity")
                qty_int = int(qty_dec)

            prediction_limit_dec: Decimal | None = None
            prediction_limit_str: str | None = None
            if is_prediction_contract and limit_price is not None:
                prediction_limit_dec, prediction_limit_str = self._validate_prediction_contract_limit_price(
                    limit_price
                )

            # Fetch latest order status from Alpaca
            try:
                latest_order = self._get_order_by_id_safe(order.identifier, nested=False)
                latest_status = self._response_field(latest_order, "status")
            except Exception as e:
                logger.error(f"Could not fetch latest order status from Alpaca: {e}")
                return

            # alpaca-py statuses are str enums: str(OrderStatus.FILLED) is
            # "OrderStatus.FILLED", not the wire value "filled". A confirmed
            # terminal observation must also finish local lifecycle processing,
            # including any execution reported with a partial cancellation.
            latest_status = str(getattr(latest_status, "value", latest_status)).lower()
            if latest_status in ("filled", "canceled", "canceled_by_user", "expired", "rejected"):
                if str(self._response_field(latest_order, "id", "")) != str(order.identifier):
                    raise ValueError("Alpaca terminal observation does not match the requested order")
                observed = self._parse_broker_order(latest_order, order.strategy)
                if observed is None:
                    raise ValueError("Cannot reconcile terminal Alpaca order observation")
                self._apply_direct_order_observation(order, observed)
                return

            # Gather only provided fields
            update_kwargs: dict[str, int | float | str] = {}
            if qty_int is not None:
                update_kwargs["qty"] = str(qty_int) if is_prediction_contract else qty_int
            if limit_price is not None:
                if is_prediction_contract:
                    update_kwargs["limit_price"] = prediction_limit_str
                else:
                    if order.order_class == Order.OrderClass.MULTILEG:
                        package_type = (getattr(order, "_smart_limit_state", None) or {}).get("multileg_order_type")
                        prior_raw_limit = self._response_field(latest_order, "limit_price")
                        if package_type == "credit":
                            limit_price = -abs(limit_price)
                        elif package_type == "debit":
                            limit_price = abs(limit_price)
                        elif prior_raw_limit is not None:
                            # Ordinary packages also carry Alpaca's signed net
                            # price. Repricing a credit must not turn it into a debit.
                            prior_limit = float(prior_raw_limit)
                            limit_price = -abs(limit_price) if prior_limit < 0 else abs(limit_price)
                    update_kwargs["limit_price"] = limit_price
            if stop_price is not None:
                update_kwargs["stop_price"] = stop_price

            # Nothing to do?
            if not update_kwargs:
                return

            # Try to replace the order on Alpaca, handle APIError for accepted status
            try:
                old_id = str(order.identifier)
                if is_prediction_contract:
                    from urllib.parse import quote

                    replaced = self._raw_trading_request(
                        "PATCH", f"/orders/{quote(old_id, safe='')}", update_kwargs
                    )
                else:
                    from alpaca.trading.requests import ReplaceOrderRequest

                    replace_req = ReplaceOrderRequest(**update_kwargs)
                    replaced = self.api.replace_order_by_id(
                        order_id=order.identifier,
                        order_data=replace_req,
                    )
                # Alpaca issues a new replacement order id. Always propagate the
                # stringified successor id (and preserve the replaced id) so callers
                # and caches track the live replacement order rather than the dead id.
                raw_new_id = self._response_field(replaced, "id")
                if raw_new_id is not None:
                    new_id = str(raw_new_id)
                    if new_id and new_id != old_id:
                        if not isinstance(getattr(order, "custom_params", None), dict):
                            order.custom_params = {}
                        order.custom_params["replaced_order_id"] = old_id
                    if new_id:
                        order.identifier = new_id
                        try:
                            for child in getattr(order, "child_orders", []) or []:
                                child.parent_identifier = new_id
                        except Exception:
                            pass
                        try:
                            order.update_raw(replaced)
                        except Exception:
                            pass
                        if hasattr(self, "_invalidate_order_caches"):
                            try:
                                self._invalidate_order_caches()
                            except Exception:
                                pass
                if qty_dec is not None:
                    order.quantity = qty_dec
                if limit_price is not None and order.order_class != Order.OrderClass.MULTILEG:
                    order.limit_price = float(prediction_limit_dec) if is_prediction_contract else limit_price
                if stop_price is not None:
                    order.stop_price = stop_price
                return order
            except Exception as e:
                # If error is "cannot replace order in accepted status", just log and skip
                if hasattr(e, "args") and e.args and "cannot replace order in accepted status" in str(e.args[0]):
                    logger.info(f"Order {order.identifier} cannot be modified because it is still in 'accepted' status (Alpaca).")
                    return
                else:
                    raise

    # =======Account functions=========

    def _fetch_portfolio_history(self, *, period: str, timeframe: str, extended_hours: bool | None = None):
        """Fetch Alpaca portfolio history using alpaca-py's GetPortfolioHistoryRequest.

        Preserves backward compatibility with legacy alpaca-trade-api mocks/clients
        that declare ``period`` directly instead of ``history_filter``.
        """
        import inspect
        from alpaca.trading.requests import GetPortfolioHistoryRequest

        params = {"period": period, "timeframe": timeframe}
        if extended_hours is not None:
            params["extended_hours"] = extended_hours

        fn = self.api.get_portfolio_history
        use_legacy_kwargs = False
        try:
            param_names = set(inspect.signature(fn).parameters.keys())
            if "period" in param_names and "history_filter" not in param_names:
                use_legacy_kwargs = True
        except (TypeError, ValueError):
            pass

        if use_legacy_kwargs:
            return fn(**params)

        request = GetPortfolioHistoryRequest(**params)
        return fn(request)

    @staticmethod
    def _portfolio_history_to_dataframe(response):
        """Convert an alpaca-py PortfolioHistory (or raw dict / legacy .df wrapper) to a UTC DataFrame."""
        import pandas as pd

        columns = ["equity", "profit_loss", "profit_loss_pct"]
        empty_df = pd.DataFrame(
            columns=columns,
            index=pd.DatetimeIndex([], tz="UTC", name="timestamp"),
        )
        if response is None:
            return empty_df
        if isinstance(response, pd.DataFrame):
            return response

        legacy_df = getattr(response, "df", None)
        if isinstance(legacy_df, pd.DataFrame):
            return legacy_df

        def _get_field(name: str):
            if isinstance(response, dict):
                return response.get(name)
            return getattr(response, name, None)

        timestamps = _get_field("timestamp")
        if not timestamps:
            return empty_df

        raw_timestamps = list(timestamps)
        n = len(raw_timestamps)
        import math
        import numpy as np

        finite_positions = []
        finite_timestamps = []
        for idx_pos, raw_ts in enumerate(raw_timestamps):
            if raw_ts is None or isinstance(raw_ts, bool):
                continue
            try:
                val = float(raw_ts)
            except (TypeError, ValueError):
                continue
            if math.isfinite(val):
                finite_positions.append(idx_pos)
                finite_timestamps.append(val)

        if not finite_timestamps:
            return empty_df

        with np.errstate(over="ignore", invalid="ignore"):
            index = pd.DatetimeIndex(
                pd.to_datetime(finite_timestamps, unit="s", utc=True, errors="coerce"),
                name="timestamp",
            )

        def _align_numeric(name: str):
            values = _get_field(name)
            if values is None:
                seq = [None] * len(finite_positions)
            else:
                raw_list = list(values)
                seq = [raw_list[i] if i < len(raw_list) else None for i in finite_positions]
            return pd.to_numeric(seq, errors="coerce")

        df = pd.DataFrame(
            {col: _align_numeric(col) for col in columns},
            index=index,
        )
        df = df[~df.index.isna()]
        if df.empty:
            return empty_df
        return df.sort_index()

    def get_historical_account_value(self):
        """Get the historical account value of the account."""
        response_day = self._fetch_portfolio_history(period="12M", timeframe="1D")
        response_hour = self._fetch_portfolio_history(period="30D", timeframe="1H", extended_hours=True)
        response_minute = self._fetch_portfolio_history(period="1D", timeframe="1Min", extended_hours=True)

        return {
            "minute": self._portfolio_history_to_dataframe(response_minute),
            "hour": self._portfolio_history_to_dataframe(response_hour),
            "day": self._portfolio_history_to_dataframe(response_day),
        }

    @classmethod
    def _map_cash_event_type(cls, raw_type: str, amount: float) -> tuple[str, bool]:
        normalized_raw_type = str(raw_type or "").upper().strip()

        if normalized_raw_type == "CSD":
            return "deposit", True
        if normalized_raw_type in {"ACATS", "CSW"}:
            return "withdrawal", True
        if normalized_raw_type == "ACATC":
            return ("deposit" if amount >= 0 else "withdrawal"), True
        if normalized_raw_type in cls.DIVIDEND_ACTIVITY_TYPES:
            return "dividend", False
        if normalized_raw_type in cls.TAX_ACTIVITY_TYPES:
            return "tax", False
        if normalized_raw_type in cls.FEE_ACTIVITY_TYPES:
            return "fee", False
        if normalized_raw_type in cls.INTEREST_ACTIVITY_TYPES:
            return "interest", False
        if normalized_raw_type == "JNLC":
            return ("deposit" if amount >= 0 else "withdrawal"), True
        if normalized_raw_type in cls.JOURNAL_ACTIVITY_TYPES:
            return "journal", False
        if normalized_raw_type in cls.ADJUSTMENT_ACTIVITY_TYPES:
            return "adjustment", False
        return "other_cash", normalized_raw_type in cls.EXTERNAL_CASH_ACTIVITY_TYPES

    @staticmethod
    def _coerce_activity_dict(activity) -> dict | None:
        if isinstance(activity, dict):
            return activity
        for method_name in ("model_dump", "dict"):
            method = getattr(activity, method_name, None)
            if callable(method):
                try:
                    payload = method()
                except Exception:
                    continue
                if isinstance(payload, dict):
                    return payload
        payload = getattr(activity, "__dict__", None)
        if isinstance(payload, dict):
            return payload
        return None

    @classmethod
    def _coerce_activity_page(cls, raw_activities) -> list[dict]:
        if raw_activities is None or isinstance(raw_activities, (str, bytes)):
            return []

        if isinstance(raw_activities, dict):
            for key in ("activities", "activity"):
                nested = raw_activities.get(key)
                if nested:
                    return cls._coerce_activity_page(nested)
            else:
                if "activity_type" in raw_activities:
                    raw_activities = [raw_activities]
                else:
                    raw_activities = list(raw_activities.values())

        if isinstance(raw_activities, (str, bytes)) or not isinstance(raw_activities, (list, tuple)):
            return []

        activities = []
        for activity in raw_activities:
            activity_dict = cls._coerce_activity_dict(activity)
            if activity_dict is not None:
                activities.append(activity_dict)
        return activities

    @classmethod
    def _normalize_activity_to_cash_event(cls, activity: dict) -> CashEvent | None:
        activity = cls._coerce_activity_dict(activity)
        if activity is None:
            return None

        raw_type = str(activity.get("activity_type") or "").upper().strip()
        if not raw_type or raw_type == "FILL" or raw_type in cls.TRADE_LIKE_ACTIVITY_TYPES:
            return None

        cash_event_cls = _cash_event_class()
        amount = cash_event_cls.coerce_amount(activity.get("net_amount"))
        event_type, is_external_cash_flow = cls._map_cash_event_type(raw_type, amount)
        occurred_at = (
            activity.get("date")
            or activity.get("transaction_time")
            or activity.get("created_at")
        )

        return cash_event_cls(
            event_id=cash_event_cls.build_event_id(
                broker_name="alpaca",
                broker_event_id=activity.get("id"),
                raw_type=raw_type,
                raw_subtype=activity.get("status"),
                occurred_at=occurred_at,
                amount=amount,
                description=activity.get("description"),
            ),
            broker_event_id=activity.get("id"),
            broker_name="alpaca",
            event_type=event_type,
            raw_type=raw_type,
            raw_subtype=activity.get("status"),
            amount=amount,
            currency=activity.get("currency") or "USD",
            occurred_at=occurred_at,
            description=activity.get("description"),
            direction=cash_event_cls._infer_direction(amount),
            is_external_cash_flow=is_external_cash_flow,
        )

    def get_cash_events(
        self,
        *,
        since: datetime.datetime | None = None,
        limit: int | None = 100,
    ) -> list[CashEvent]:
        normalized_limit = max(int(limit or 100), 1)
        page_size = min(max(normalized_limit * 10, normalized_limit), 100)
        normalized_events = []
        seen_event_ids = set()

        # Query non-fill categories separately so real funding rows (TRANS/CSD/CSW) cannot be
        # hidden behind a first page dominated by dividends or other non-trade activity.
        activity_type_filters = ("TRANS", "DIV", "MISC")
        max_pages = 50
        raw_activity_count = 0
        raw_activity_type_counts = Counter()
        pages_read = 0
        for activity_type_filter in activity_type_filters:
            page_token = None
            events_before_filter = len(normalized_events)
            request_fields = {
                "activity_types": activity_type_filter,
                "direction": "desc",
                "page_size": page_size,
            }
            if since is not None:
                request_fields["after"] = _cash_event_class().coerce_datetime(since).isoformat()

            for _ in range(max_pages):
                if page_token:
                    request_fields["page_token"] = page_token
                else:
                    request_fields.pop("page_token", None)

                try:
                    raw_activities = self.api.get("/account/activities", request_fields)
                except Exception as exc:
                    logger.warning(
                        "Alpaca cash-event fetch failed: %s (activity_types=%s, page_size=%s, "
                        "page_token_present=%s, since_set=%s)",
                        exc,
                        request_fields.get("activity_types"),
                        request_fields.get("page_size"),
                        bool(request_fields.get("page_token")),
                        since is not None,
                    )
                    raise
                raw_activities = self._coerce_activity_page(raw_activities)

                if not raw_activities:
                    break
                pages_read += 1
                raw_activity_count += len(raw_activities)
                raw_activity_type_counts.update(
                    str(activity.get("activity_type") or "").upper().strip()
                    for activity in raw_activities
                    if isinstance(activity, dict)
                )

                for activity in raw_activities:
                    event = self._normalize_activity_to_cash_event(activity)
                    if event is not None and event.event_id not in seen_event_ids:
                        normalized_events.append(event)
                        seen_event_ids.add(event.event_id)

                if len(normalized_events) - events_before_filter >= normalized_limit:
                    break

                last_row = raw_activities[-1]
                next_token = last_row.get("id")
                if not next_token or next_token == page_token:
                    break
                page_token = next_token

        normalized_events.sort(key=lambda event: (event.occurred_at, event.event_id))
        if len(normalized_events) > normalized_limit:
            normalized_events = normalized_events[-normalized_limit:]
        logger.debug(
            "Alpaca returned %s normalized cash events from %s raw non-fill activities across %s pages "
            "(raw_activity_types=%s)",
            len(normalized_events),
            raw_activity_count,
            pages_read,
            dict(raw_activity_type_counts),
        )
        return normalized_events

    # =======Stream functions=========

    def _get_stream_object(self):
        """
        Get the broker stream connection.
        Returns PollingStream for OAuth or injected HTTP clients, TradingStream for API keys.
        """
        if self._use_polling:
            # OAuth and injected HTTP clients share the polling lifecycle.
            logger.debug("Alpaca Stream: Using PollingStream for HTTP client configuration")
            from lumibot.trading_builtins import PollingStream

            return PollingStream(self.polling_interval)
        elif self.api_key and self.api_secret:
            # Traditional API key/secret authentication
            logger.debug("Alpaca Stream: Using TradingStream for API key/secret authentication")
            stream_cls = TradingStream
            if stream_cls is None:
                from alpaca.trading.stream import TradingStream as stream_cls

            return stream_cls(self.api_key, self.api_secret, paper=self.is_paper)
        else:
            raise ValueError("Either OAuth token or API key/secret must be provided for Alpaca authentication")

    def _register_stream_events(self):
        """Register the function on_trade_event
        to be executed on each trade_update event"""
        if self._use_polling:
            # For OAuth-only, use polling events
            logger.debug("Alpaca Stream: Registering OAuth polling events")
            broker = self
            from lumibot.trading_builtins import PollingStream

            @broker.stream.add_action(PollingStream.POLL_EVENT)
            def on_trade_event_poll():
                logger.debug("Alpaca Stream: Polling event triggered, calling do_polling()")
                self.do_polling()

            @broker.stream.add_action(broker.NEW_ORDER)
            def on_trade_event_new(order):
                # Log that the order was submitted
                logger.info(f"Processing action for new order {order}")
                try:
                    broker._process_trade_event(order, broker.NEW_ORDER)
                    return True
                except:
                    logger.error(_format_exc())

            @broker.stream.add_action(broker.FILLED_ORDER)
            def on_trade_event_fill(order, price, filled_quantity):
                # Log that the order was filled
                logger.info(f"Processing action for filled order {order} | {price} | {filled_quantity}")
                try:
                    broker._process_trade_event(
                        order,
                        broker.FILLED_ORDER,
                        price=price,
                        filled_quantity=filled_quantity,
                        multiplier=order.asset.multiplier,
                    )
                    return True
                except:
                    logger.error(_format_exc())

            @broker.stream.add_action(broker.CANCELED_ORDER)
            def on_trade_event_cancel(order):
                # Log that the order was cancelled
                logger.info(f"Processing action for cancelled order {order}")
                try:
                    broker._process_trade_event(order, broker.CANCELED_ORDER)
                except:
                    logger.error(_format_exc())

            @broker.stream.add_action(broker.ERROR_ORDER)
            def on_trade_event_error(order, error_msg):
                # Log that the order had an error
                logger.error(f"Processing action for error order {order} | {error_msg}")
                try:
                    if order.is_active():
                        # If the order has children, cancel them first upon error
                        if order.child_orders:
                            for child_order in order.child_orders:
                                child_order.set_error(error_msg)
                                broker._process_trade_event(child_order, broker.ERROR_ORDER)

                        # Then cancel the parent order
                        broker._process_trade_event(order, broker.ERROR_ORDER)
                    logger.error(error_msg)
                    order.set_error(error_msg)
                except:
                    logger.error(_format_exc())
        else:
            # For API key/secret, use traditional streaming (existing code)
            pass

    def do_polling(self):
        """
        This function is called every polling_interval for OAuth-only configurations.
        It checks for new orders and dispatches them to the stream for processing.
        Similar to Tradier's polling implementation.
        """
        try:
            # Get the strategy from the broker's registered strategies
            strategy = None
            if hasattr(self, '_strategies') and self._strategies:
                strategy = list(self._strategies.values())[0] if self._strategies else None

            # Pull the current Alpaca positions and sync them with Lumibot's positions
            self.sync_positions(strategy)

            # Get current orders from Alpaca and dispatch them to the stream for processing
            raw_orders = self._pull_broker_all_orders()
            stored_orders = {str(x.identifier): x for x in self.get_all_orders()}

            # Only log summary, not detailed per-order processing
            logger.debug(f"OAuth Polling: Found {len(raw_orders)} raw orders from Alpaca, {len(stored_orders)} stored orders in Lumibot")

            for alpaca_order in raw_orders:
                try:
                    # Use strategy name if available, otherwise use a default
                    strategy_name = strategy.name if strategy else "default"
                    order = self._parse_broker_order(alpaca_order, strategy_name=strategy_name)

                    # Skip if parsing returned None (invalid order data)
                    if order is None:
                        logger.warning(f"OAuth Polling: Skipping invalid order from Alpaca - _parse_broker_order returned None")
                        continue

                    logger.debug(f"OAuth Polling: Processing Alpaca order {order.identifier} with status {order.status}")

                    # Check if this order exists in our stored orders
                    if str(order.identifier) in stored_orders:
                        stored_order = stored_orders[str(order.identifier)]

                        # Quantity can advance while the status remains partial,
                        # including an execution reported with a cancellation.
                        self._apply_direct_order_observation(stored_order, order)
                except (ValueError, ArithmeticError) as exc:
                    logger.error(
                        "OAuth Polling: Could not reconcile order %s (%s)",
                        self._response_field(alpaca_order, "id", "unknown"), type(exc).__name__,
                    )

            # Check for orders that are no longer in the broker's list
            tracked_orders = {str(x.identifier): x for x in self.get_tracked_orders()}
            broker_ids = [
                str(order_id_val)
                for o in raw_orders
                if (order_id_val := self._response_field(o, "id")) is not None
            ]

            logger.debug(f"OAuth Polling: Checking {len(tracked_orders)} tracked orders against {len(broker_ids)} broker order IDs")

            for order_id, order in tracked_orders.items():
                if order_id not in broker_ids and (order.is_active() or not order._closed_event.is_set()):
                    # Instead of assuming cancellation, verify the order individually
                    # This is much more robust than relying on timing or presence in bulk lists
                    try:
                        # Try to fetch this specific order from Alpaca
                        individual_order = self._get_order_by_id_safe(order_id, nested=False)
                        logger.debug(
                            f"OAuth Polling: Individual lookup found order {order_id} with status "
                            f"{self._response_field(individual_order, 'status')}"
                        )

                        observed = self._parse_broker_order(individual_order, strategy_name=order.strategy)
                        if observed is not None:
                            self._apply_direct_order_observation(order, observed)

                    except Exception as e:
                        if "404" in str(e) or "not found" in str(e).lower():
                            # Missing history is not evidence of cancellation.
                            logger.debug(f"OAuth Polling: Order {order_id} not found at broker; retaining last confirmed state")
                        else:
                            # Network/API error - don't assume anything, just log and continue
                            logger.debug(f"OAuth Polling: Could not verify order {order_id}: {e}")

        except Exception as e:
            # Handle authentication errors by stopping execution
            error_message = str(e).lower()
            if "unauthorized" in error_message or "401" in error_message or "authentication" in error_message:
                auth_method = "OAuth token" if self.oauth_token else "API key/secret"
                error_msg = (
                    f"❌ ALPACA BROKER AUTHENTICATION ERROR: Your {auth_method} appears to be invalid or expired.\n\n"
                    f"🔧 To fix this:\n"
                )
                if self.oauth_token:
                    error_msg += (
                        "1. Check that your ALPACA_OAUTH_TOKEN environment variable is set correctly\n"
                        "2. Verify your OAuth token is valid and not expired\n"
                        "3. Re-authorize through your application or broker\n"
                        "4. Or use API key/secret instead by setting ALPACA_API_KEY and ALPACA_API_SECRET\n\n"
                    )
                else:
                    error_msg += (
                        "1. Check that your ALPACA_API_KEY and ALPACA_API_SECRET environment variables are set correctly\n"
                        "2. Verify your API credentials are valid\n"
                        "3. Check that your account has trading permissions\n\n"
                    )
                error_msg += f"Provider error type: {type(e).__name__}"
                if "401" in error_message:
                    error_msg += " (401 Unauthorized)"
                elif "403" in error_message:
                    error_msg += " (403 Forbidden)"
                logger.error(error_msg)
                raise ValueError(error_msg) from None
            else:
                is_rate_limited = (
                    "rate limit" in error_message
                    or "too many requests" in error_message
                    or "42910000" in error_message
                    or "status code: 429" in error_message
                )
                if is_rate_limited:
                    logger.warning(f"OAuth Polling error (rate-limited): {e}", exc_info=True)
                else:
                    logger.error(f"OAuth Polling error: {e}", exc_info=True)
        # No need to schedule next poll - PollingStream handles this automatically via timeout

    def _run_stream(self):
        """Run the broker stream - either polling or WebSocket streaming depending on authentication method"""

        if self._use_polling:
            # For OAuth-only, use polling approach like Tradier
            self._stream_established()
            try:
                self.stream._run()
            except Exception as e:
                logger.error(f"Error while running polling stream: {e}")
                logger.error(_format_exc())
        else:
            # For API key/secret, use traditional WebSocket streaming
            import asyncio
            from asyncio import CancelledError

            async def _trade_update(trade_update):
                try:
                    payload = (
                        trade_update.get("data", trade_update)
                        if isinstance(trade_update, dict)
                        else trade_update
                    )
                    logged_order = self._response_field(payload, "order")
                    type_event = self._response_field(payload, "event")
                    identifier = self._response_field(logged_order, "id")
                    stored_order = self.get_tracked_order(identifier)
                    if stored_order is None:
                        logger.debug(f"Untracked order {identifier} was logged by broker {self.name}")
                        return False

                    def _to_float_if_str(val):
                        if isinstance(val, str) and val.strip():
                            try:
                                return float(val)
                            except ValueError:
                                return val
                        return val

                    price = _to_float_if_str(self._response_field(payload, "price"))
                    filled_quantity = _to_float_if_str(self._response_field(payload, "qty"))

                    is_fill_event = Order.is_equivalent_status(type_event, self.FILLED_ORDER)
                    is_partial_event = Order.is_equivalent_status(type_event, self.PARTIALLY_FILLED_ORDER)
                    if is_fill_event or is_partial_event:
                        with self._get_order_reconcile_lock(stored_order):
                            cumulative_qty = _to_float_if_str(self._response_field(logged_order, "filled_qty"))
                            cumulative_avg = self._response_field(logged_order, "filled_avg_price")
                            if cumulative_avg is None:
                                cumulative_avg = self._response_field(logged_order, "avg_fill_price")
                            if cumulative_avg is None:
                                cumulative_avg = self._response_field(payload, "avg_fill_price")
                            cumulative_avg = _to_float_if_str(cumulative_avg)

                            processed = self._processed_fill_quantity(stored_order)
                            if cumulative_qty is not None:
                                try:
                                    cum_qty_dec = Decimal(str(cumulative_qty))
                                    if not cum_qty_dec.is_finite():
                                        cum_qty_dec = None
                                except Exception:
                                    cum_qty_dec = None
                                if cum_qty_dec is not None and cum_qty_dec < processed:
                                    # Strictly stale out-of-order WS update: ignore without mutating or double-charging.
                                    return True
                                if cumulative_avg is not None:
                                    if self._reconcile_cumulative_execution(
                                        stored_order,
                                        cumulative_qty,
                                        cumulative_avg,
                                        terminal=is_fill_event,
                                        raw=logged_order,
                                        _include_default_multiplier=False,
                                    ):
                                        return True
                                if cum_qty_dec is not None:
                                    # Without an authoritative cumulative average price, never pass the
                                    # individual event execution price into _reconcile_cumulative_execution
                                    # as if it were a cumulative average. Bound incremental quantity by
                                    # remaining_delta = cum_qty_dec - processed and record directly at price.
                                    if stored_order.is_filled() and stored_order._filled_event.is_set():
                                        return True
                                    remaining_delta = cum_qty_dec - processed
                                    if remaining_delta <= 0:
                                        if is_fill_event:
                                            self._finalize_already_filled_order(
                                                stored_order,
                                                processed,
                                                average_price=cumulative_avg,
                                                raw=logged_order,
                                                _hold_order_lock=False,
                                            )
                                        return True
                                    record_qty_dec = remaining_delta
                                    if filled_quantity is not None:
                                        try:
                                            event_qty_dec = Decimal(str(filled_quantity))
                                            if event_qty_dec.is_finite():
                                                record_qty_dec = min(event_qty_dec, remaining_delta)
                                        except Exception:
                                            pass
                                    if record_qty_dec <= 0:
                                        return True
                                    filled_quantity = float(record_qty_dec)

                            if stored_order.is_filled() and stored_order._filled_event.is_set():
                                # Already finalized (including below-requested-quantity terminal fills):
                                # never emit duplicate terminal callbacks or stale partial fills.
                                return True

                            if filled_quantity is not None and stored_order.quantity is not None:
                                try:
                                    delta_dec = Decimal(str(filled_quantity))
                                    order_qty_dec = Decimal(str(stored_order.quantity))
                                except Exception:
                                    delta_dec = None
                                    order_qty_dec = None
                                if delta_dec is not None and order_qty_dec is not None and order_qty_dec > 0:
                                    if processed >= order_qty_dec:
                                        if is_fill_event and not (
                                            stored_order.is_filled() and stored_order._filled_event.is_set()
                                        ):
                                            self._finalize_already_filled_order(
                                                stored_order,
                                                processed,
                                                average_price=cumulative_avg,
                                                raw=logged_order,
                                                _hold_order_lock=False,
                                            )
                                        return True
                                    if processed + delta_dec > order_qty_dec:
                                        remaining = order_qty_dec - processed
                                        if remaining <= 0:
                                            return True
                                        filled_quantity = float(remaining)

                            if cumulative_avg is not None:
                                try:
                                    stored_order.avg_fill_price = cumulative_avg
                                except Exception:
                                    pass
                            trade_multiplier = getattr(getattr(stored_order, "asset", None), "multiplier", None)
                            trade_kwargs = {}
                            if trade_multiplier not in (None, 1):
                                trade_kwargs["multiplier"] = trade_multiplier
                            self._process_trade_event(
                                stored_order,
                                type_event,
                                price=price,
                                filled_quantity=filled_quantity,
                                **trade_kwargs,
                            )
                            with self._get_broker_lock():
                                new_processed = sum(
                                    (Decimal(str(t.quantity)) for t in stored_order.transactions), Decimal(0)
                                )
                                stored_order._broker_synced_filled_quantity = max(
                                    new_processed,
                                    getattr(stored_order, "_broker_synced_filled_quantity", Decimal(0)),
                                )
                                stored_order._broker_synced_tx_count = len(stored_order.transactions)
                                if (
                                    cumulative_avg is None
                                    and new_processed > 0
                                    and all(t.price is not None for t in stored_order.transactions)
                                ):
                                    try:
                                        tx_val_sum = sum(
                                            (
                                                Decimal(str(t.quantity)) * Decimal(str(t.price))
                                                for t in stored_order.transactions
                                            ),
                                            Decimal(0),
                                        )
                                        stored_order.avg_fill_price = float(tx_val_sum / new_processed)
                                    except Exception:
                                        pass
                            return True

                    # Propagate average filled price to stored order if available on non-fill updates
                    try:
                        avg_price = self._response_field(logged_order, "filled_avg_price")
                        if avg_price is None:
                            avg_price = self._response_field(logged_order, "avg_fill_price")
                        if avg_price is None:
                            avg_price = self._response_field(payload, "avg_fill_price")
                        if avg_price is None:
                            avg_price = price
                        avg_price = _to_float_if_str(avg_price)
                        if avg_price is not None:
                            stored_order.avg_fill_price = avg_price
                    except Exception:
                        pass

                    self._process_trade_event(
                        stored_order,
                        type_event,
                        price=price,
                        filled_quantity=filled_quantity,
                    )

                    return True
                except ValueError:
                    logger.error(_format_exc())

            # alpaca-py <= 0.45.0 TradingStream._cast validates TradeUpdate with a
            # Pydantic AssetClass enum that excludes "event_contract". Fall back to
            # the raw websocket message on ValidationError so API-key prediction
            # contract fills still reach _trade_update in real time.
            orig_cast = getattr(self.stream, "_cast", None)
            if callable(orig_cast) and not getattr(orig_cast, "_lumibot_event_contract_safe", False):
                def _safe_cast(msg, _orig=orig_cast):
                    try:
                        return _orig(msg)
                    except Exception as cast_exc:
                        if self._is_pydantic_validation_error(cast_exc):
                            return msg
                        raise

                _safe_cast._lumibot_event_contract_safe = True
                try:
                    self.stream._cast = _safe_cast
                except Exception:
                    pass

            self.stream.loop = asyncio.new_event_loop()
            loop = self.stream.loop
            should_renew = True  # should renew connection if it disconnects
            while should_renew:
                try:
                    if loop.is_closed():
                        self.stream.loop = asyncio.new_event_loop()
                        loop = self.stream.loop
                    self.stream.subscribe_trade_updates(_trade_update)
                    self._stream_established()
                    loop.run_until_complete(self.stream.run())
                except KeyboardInterrupt:
                    logger.info("Exiting on Interrupt")
                    should_renew = False
                except Exception as e:
                    m = "consume cancelled" if isinstance(e, CancelledError) else e
                    logger.error(f"error while consuming ws messages: {m}")
                    logger.error(_format_exc())
                    loop.run_until_complete(self.stream.close(should_renew))
                    if loop.is_running():
                        loop.close()

    def get_quote(self, asset: Asset, quote: Asset = None, exchange: str = None) -> Quote:
        """
        Get the latest quote for an asset (stock, option, or crypto).
        Returns a Quote object with bid, ask, last, and other fields if available.

        Parameters
        ----------
        asset : Asset object
            The asset for which the quote is needed.
        quote : Asset object, optional
            The quote asset for cryptocurrency pairs.
        exchange : str, optional
            The exchange to get the quote from.

        Returns
        -------
        Quote
            A Quote object with the quote information.
        """
        return self.data_source.get_quote(asset, quote, exchange)
