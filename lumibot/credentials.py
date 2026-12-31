# NOTE: 
# This file is not meant to be modified. This file loads the credentials from the ".env" file or secrets and sets them as environment variables.
# If you want to set the environment variables on your computer, you can do so by creating a ".env" file in the root directory of the project
# and adding the variables described in the "Secrets Configuration" section of the README.md file like this (but without the "# " at the front):
# IS_BACKTESTING=True
# POLYGON_API_KEY=your_polygon_key
# etc.

import os
import sys

from lumibot._lazy_imports import LazyLogger
from lumibot.tools.pem_utils import normalize_pem_key

_LOAD_DOTENV = None
_DATEUTIL_PARSER = None


logger = LazyLogger(__name__)


def _colored(*args, **kwargs):
    from termcolor import colored

    return colored(*args, **kwargs)


def _load_dotenv(dotenv_path, *, override=False):
    global _LOAD_DOTENV
    if _LOAD_DOTENV is None:
        from dotenv import load_dotenv

        _LOAD_DOTENV = load_dotenv
    return _LOAD_DOTENV(dotenv_path, override=override)


def _parse_datetime(value):
    global _DATEUTIL_PARSER
    if _DATEUTIL_PARSER is None:
        from dateutil import parser

        _DATEUTIL_PARSER = parser
    return _DATEUTIL_PARSER.parse(value)


def _metamask_config():
    return {
        "BROKER_URL": os.environ.get("METAMASK_BROKER_URL"),
        "BROKER_TOKEN": os.environ.get("METAMASK_BROKER_TOKEN"),
        "SESSION_FILE": os.environ.get("METAMASK_SESSION_FILE"),
        "STATE_FILE": os.environ.get("METAMASK_STATE_FILE"),
        "AGENT_ID": os.environ.get("METAMASK_AGENT_ID"),
        "PROJECT_ID": os.environ.get("METAMASK_PROJECT_ID"),
        "ACCESS_TOKEN": os.environ.get("METAMASK_ACCESS_TOKEN"),
        "REFRESH_TOKEN": os.environ.get("METAMASK_REFRESH_TOKEN"),
        "WALLET_ADDRESS": os.environ.get("METAMASK_WALLET_ADDRESS"),
        "NETWORK": os.environ.get("METAMASK_NETWORK"),
        "MODE": os.environ.get("METAMASK_MODE", "perp"),
    }


def _tastytrade_config():
    config = {
        key: os.environ.get("TASTYTRADE_" + key)
        for key in ("ACCOUNT_NUMBER", "CLIENT_SECRET", "CLIENT_ID", "REFRESH_TOKEN")
    }
    config["IS_SANDBOX"] = os.environ.get("TASTYTRADE_IS_SANDBOX", "true")
    return config


def _tastytrade_data_for_broker(broker):
    if broker is not None and broker.name.lower() == "tastytrade":
        return broker.data_source

    from .data_sources import TastytradeData

    return TastytradeData(_tastytrade_config())


def _webull_config():
    return {field: os.environ.get(f"WEBULL_{field}")
            for field in ("APP_KEY", "APP_SECRET", "ACCOUNT_ID", "PAPER", "TOKEN_DIR")}


def _webull_data_for_broker(broker):
    if broker is not None and broker.name.lower() == "webull":
        return broker.data_source

    from .data_sources import WebullData

    return WebullData(_webull_config())


def _public_config():
    return {
        "API_SECRET": os.environ.get("PUBLIC_API_SECRET"),
        "ACCESS_TOKEN": os.environ.get("PUBLIC_ACCESS_TOKEN"),
        "ACCOUNT_ID": os.environ.get("PUBLIC_ACCOUNT_ID"),
        "BASE_URL": os.environ.get("PUBLIC_BASE_URL"),
        "PAPER": os.environ.get("PUBLIC_PAPER"),
        "IS_SANDBOX": os.environ.get("PUBLIC_IS_SANDBOX"),
    }


def _public_data_for_broker(broker):
    if broker is not None and broker.name.lower() == "public":
        return broker.data_source

    from .data_sources import PublicData

    return PublicData(_public_config())


def _broker_class(name: str):
    from . import brokers

    return getattr(brokers, name)


_BROKER_CLASS_NAMES = {
    "Alpaca",
    "Ccxt",
    "InteractiveBrokers",
    "InteractiveBrokersREST",
    "Tradier",
    "Tradovate",
    "Schwab",
    "Bitunix",
    "ProjectX",
    "Polymarket",
    "MetaMask",
    "Kalshi",
    "Tastytrade",
    "Webull",
    "Public",
}


def __getattr__(name: str):
    if name in {"BROKER", "broker"}:
        value = get_default_broker()
        globals()[name] = value
        return value
    if name in {"DATA_SOURCE", "data_source"}:
        value = get_default_data_source()
        globals()[name] = value
        return value
    if name in _BROKER_CLASS_NAMES:
        cls = _broker_class(name)
        globals()[name] = cls
        return cls
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _env_flag_enabled(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes", "on")


def _quiet_backtest_logs_requested() -> bool:
    return _env_flag_enabled("BACKTESTING_QUIET_LOGS")


def _disable_dotenv_local_requested() -> bool:
    return _env_flag_enabled("LUMIBOT_DISABLE_DOTENV_LOCAL")


def _scheduled_execution_requested() -> bool:
    return _env_flag_enabled("LUMIBOT_SCHEDULED_EXECUTION")


def _connect_stream_on_init() -> bool:
    value = os.environ.get("LUMIBOT_CONNECT_STREAM")
    if value is not None:
        return value.strip().lower() in ("1", "true", "yes", "y", "on")
    return not _scheduled_execution_requested()


def _start_orders_thread_on_init() -> bool:
    value = os.environ.get("LUMIBOT_START_ORDERS_THREAD")
    if value is not None:
        return value.strip().lower() in ("1", "true", "yes", "y", "on")
    return not _scheduled_execution_requested()


def _defer_default_credentials() -> bool:
    value = os.environ.get("LUMIBOT_LAZY_CREDENTIALS")
    if value is not None:
        return value.strip().lower() in ("1", "true", "yes", "y", "on")
    return _scheduled_execution_requested()


def find_and_load_dotenv(base_dir) -> bool:
    current = os.path.abspath(base_dir)
    if os.path.isfile(current):
        current = os.path.dirname(current)

    while True:
        logger.debug(f"Checking {current} for .env file")
        dotenv_path = os.path.join(current, ".env")
        if os.path.isfile(dotenv_path):
            _load_dotenv(dotenv_path)

            colored_message = _colored(f".env file loaded from: {dotenv_path}", "green")
            if _quiet_backtest_logs_requested():
                logger.debug(colored_message)
            else:
                logger.info(colored_message)

            # Optional local override file. This is intentionally loaded *after* `.env` so it can
            # override settings without requiring edits to the primary file (which may contain
            # shared or sensitive values).
            dotenv_local_path = os.path.join(current, ".env.local")
            if not _disable_dotenv_local_requested() and os.path.isfile(dotenv_local_path):
                _load_dotenv(dotenv_local_path, override=True)
                colored_message = _colored(f".env.local file loaded from: {dotenv_local_path}", "green")
                if _quiet_backtest_logs_requested():
                    logger.debug(colored_message)
                else:
                    logger.info(colored_message)
            return True

        parent = os.path.dirname(current)
        if parent == current:
            break
        current = parent
    return False


# Get the directory of the original script being run
script_dir = os.path.dirname(os.path.abspath(sys.argv[0]))
logger.debug(f"script_dir: {script_dir}")
_disable_dotenv = _env_flag_enabled("LUMIBOT_DISABLE_DOTENV")

if _disable_dotenv:
    # In production backtests we should rely on injected environment variables rather than scanning
    # large directory trees for `.env` files. Recursive scanning can add seconds of startup latency and,
    # worse, can accidentally load an unrelated `.env` if the working directory contains nested repos.
    logger.debug("Skipping .env discovery because LUMIBOT_DISABLE_DOTENV is set.")
    found_dotenv = False
else:
    found_dotenv = find_and_load_dotenv(script_dir)

if not found_dotenv and not _disable_dotenv:
    # Get the root directory of the project
    cwd_dir = os.getcwd()
    logger.debug(f"cwd_dir: {cwd_dir}")
    found_dotenv = find_and_load_dotenv(cwd_dir)

# If no .env file was found, print a warning message
if not found_dotenv:
    logger.debug(
        "No .env file found. This is expected when relying on environment variables or external secrets."
    )

# dotenv.load_dotenv()
broker=None

# Check if we are backtesting or not
is_backtesting = os.environ.get("IS_BACKTESTING")
if _defer_default_credentials() and (not is_backtesting or is_backtesting.lower() == "false"):
    IS_BACKTESTING = False
elif not is_backtesting or is_backtesting.lower() == "false":
    IS_BACKTESTING = False
elif is_backtesting.lower() == "true":
    IS_BACKTESTING = True
else:
    # Log a warning if the value is not a boolean
    colored_message = _colored(f"IS_BACKTESTING must be set to 'true' or 'false'. Got '{is_backtesting}'. Defaulting to False.", "yellow")
    logger.warning(colored_message)
    IS_BACKTESTING = False

# Get the backtesting start and end dates
backtesting_start = os.environ.get("BACKTESTING_START")
backtesting_end = os.environ.get("BACKTESTING_END")

# Check if the dates are not None and not empty strings before parsing
BACKTESTING_START = None
if backtesting_start:
    BACKTESTING_START = _parse_datetime(backtesting_start)
BACKTESTING_END = None
if backtesting_end:
    BACKTESTING_END = _parse_datetime(backtesting_end)

# Get the backtesting data source
BACKTESTING_DATA_SOURCE = os.environ.get("BACKTESTING_DATA_SOURCE", "ThetaData")

# Get mode-neutral strategy parameter overrides (JSON string -> dict). The
# BACKTESTING_PARAMETERS alias is retained temporarily for verified external
# strategy runners; new callers must use LUMIBOT_STRATEGY_PARAMETERS.
STRATEGY_PARAMETERS = None
_strategy_params_raw = os.environ.get("LUMIBOT_STRATEGY_PARAMETERS")
if _strategy_params_raw is None:
    _strategy_params_raw = os.environ.get("BACKTESTING_PARAMETERS")
if _strategy_params_raw is not None:
    _strategy_params_raw = _strategy_params_raw.strip()
    if _strategy_params_raw and _strategy_params_raw.lower() not in ("none", "null", "{}"):
        try:
            import json as _json
            _parsed_params = _json.loads(_strategy_params_raw)
            if isinstance(_parsed_params, dict):
                STRATEGY_PARAMETERS = _parsed_params
            else:
                colored_message = _colored(
                    f"LUMIBOT_STRATEGY_PARAMETERS must be a JSON object/dict, got {type(_parsed_params).__name__}. Ignoring.",
                    "yellow",
                )
                logger.warning(colored_message)
        except Exception as _e:
            colored_message = _colored(
                f"Failed to parse LUMIBOT_STRATEGY_PARAMETERS: {_e}. Expected valid JSON dict. Ignoring.",
                "yellow",
            )
            logger.warning(colored_message)

# Compatibility readback for external code that imports the old constant.
BACKTESTING_PARAMETERS = STRATEGY_PARAMETERS

# Check if we should hide trades
hide_trades = os.environ.get("HIDE_TRADES")
if not hide_trades or hide_trades.lower() == "false":
    HIDE_TRADES = False
elif hide_trades.lower() == "true":
    HIDE_TRADES = True
else:
    # Log a warning if the value is not a boolean
    colored_message = _colored(f"HIDE_TRADES must be set to 'true' or 'false'. Got '{hide_trades}'. Defaulting to False.", "yellow")
    logger.warning(colored_message)
    HIDE_TRADES = False

# Check if we should hide positions
hide_positions = os.environ.get("HIDE_POSITIONS")
if not hide_positions or hide_positions.lower() == "false":
    HIDE_POSITIONS = False
elif hide_positions.lower() == "true":
    HIDE_POSITIONS = True
else:
    # Log a warning if the value is not a boolean
    colored_message = _colored(f"HIDE_POSITIONS must be set to 'true' or 'false'. Got '{hide_positions}'. Defaulting to False.", "yellow")
    logger.warning(colored_message)
    HIDE_POSITIONS = False

# Name for the strategy to be used in the database
STRATEGY_NAME = os.environ.get("STRATEGY_NAME")

# Market to be traded
MARKET = os.environ.get("MARKET")

# Live trading configuration (if applicable)
LIVE_CONFIG = os.environ.get("LIVE_CONFIG")

# Discord credentials
DISCORD_WEBHOOK_URL = os.environ.get("DISCORD_WEBHOOK_URL")

# Get SHOW_PLOT and SHOW_INDICATORS from the environment variables, default to True
SHOW_PLOT = os.environ.get("SHOW_PLOT", "True") == "True"
SHOW_INDICATORS = os.environ.get("SHOW_INDICATORS", "True") == "True"
SHOW_TEARSHEET = os.environ.get("SHOW_TEARSHEET", "True") == "True"

# Set DB_CONNECTION_STR to None by default
DB_CONNECTION_STR = None

# Add a warning if ACCOUNT_HISTORY_DB_CONNECTION_STR is set because it is now replaced by DB_CONNECTION_STR
if os.environ.get("ACCOUNT_HISTORY_DB_CONNECTION_STR"):
    print("ACCOUNT_HISTORY_DB_CONNECTION_STR is deprecated and will be removed in a future version. Please use DB_CONNECTION_STR instead.")
    DB_CONNECTION_STR = os.environ.get("ACCOUNT_HISTORY_DB_CONNECTION_STR")

# Database connection string
if os.environ.get("DB_CONNECTION_STR"):
    DB_CONNECTION_STR = os.environ.get("DB_CONNECTION_STR")

# Name for the strategy to be used in the database
STRATEGY_NAME = os.environ.get("STRATEGY_NAME")

# Flag to determine if backtest progress should be logged to a file (True/False)
LOG_BACKTEST_PROGRESS_TO_FILE = os.environ.get("LOG_BACKTEST_PROGRESS_TO_FILE")

BACKTESTING_SHOW_PROGRESS_BAR = os.environ.get("BACKTESTING_SHOW_PROGRESS_BAR", "true").lower() == "true"

# Determine if backtesting logs should be quiet via env variable (default None means not set)
_btl = os.environ.get("BACKTESTING_QUIET_LOGS", None)
if _btl is not None:
    if _btl.lower() == "true":
        BACKTESTING_QUIET_LOGS = True
    elif _btl.lower() == "false":
        BACKTESTING_QUIET_LOGS = False
    else:
        colored_message = _colored(f"BACKTESTING_QUIET_LOGS must be set to 'true' or 'false'. Got '{_btl}'. Defaulting to None.", "yellow")
        logger.warning(colored_message)
        BACKTESTING_QUIET_LOGS = None
else:
    BACKTESTING_QUIET_LOGS = True  # Default to quiet logs for better performance

# Set a hard limit on the memory polygon uses
POLYGON_MAX_MEMORY_BYTES = os.environ.get("POLYGON_MAX_MEMORY_BYTES")

POLYGON_CONFIG = {
    # Add POLYGON_API_KEY to your .env file or set it as secrets
    "API_KEY": os.environ.get("POLYGON_API_KEY"),
}

# Polygon API Key
POLYGON_API_KEY = POLYGON_CONFIG['API_KEY']

# Thetadata Configuration
THETADATA_CONFIG = {
    # Get the ThetaData API key from the .env file or secrets
    "THETADATA_USERNAME": os.environ.get("THETADATA_USERNAME"),
    "THETADATA_PASSWORD": os.environ.get("THETADATA_PASSWORD")
}

# DataBento Configuration
DATABENTO_CONFIG = {
    # Add DATABENTO_API_KEY to your .env file or set them as secrets
    "API_KEY": os.environ.get("DATABENTO_API_KEY"),
    "TIMEOUT": int(os.environ.get("DATABENTO_TIMEOUT", "30")),
    "MAX_RETRIES": int(os.environ.get("DATABENTO_MAX_RETRIES", "3")),
}

# Remote cache configuration (disabled by default)
CACHE_REMOTE_CONFIG = {
    "backend": os.environ.get("LUMIBOT_CACHE_BACKEND", "local"),
    "mode": os.environ.get("LUMIBOT_CACHE_MODE", "disabled"),
    "s3_bucket": os.environ.get("LUMIBOT_CACHE_S3_BUCKET"),
    "s3_prefix": os.environ.get("LUMIBOT_CACHE_S3_PREFIX", ""),
    "s3_region": os.environ.get("LUMIBOT_CACHE_S3_REGION"),
    "s3_access_key_id": os.environ.get("LUMIBOT_CACHE_S3_ACCESS_KEY_ID"),
    "s3_secret_access_key": os.environ.get("LUMIBOT_CACHE_S3_SECRET_ACCESS_KEY"),
    "s3_session_token": os.environ.get("LUMIBOT_CACHE_S3_SESSION_TOKEN"),
    "s3_version": os.environ.get("LUMIBOT_CACHE_S3_VERSION", "v1"),
    # Optional read-only second location: reads that miss the cache above are retried here.
    # Never written. "off" disables it without removing the settings.
    "fallback_s3_bucket": os.environ.get("LUMIBOT_CACHE_FALLBACK_S3_BUCKET"),
    "fallback_s3_prefix": os.environ.get("LUMIBOT_CACHE_FALLBACK_S3_PREFIX", ""),
    "fallback_s3_version": os.environ.get("LUMIBOT_CACHE_FALLBACK_S3_VERSION"),
    "fallback_mode": os.environ.get("LUMIBOT_CACHE_FALLBACK_MODE", "readonly"),
}

# Alpaca Configuration
ALPACA_CONFIG = {
    # Add ALPACA_API_KEY, ALPACA_API_SECRET, ALPACA_OAUTH_TOKEN, and ALPACA_IS_PAPER to your .env file or set them as secrets
    "API_KEY": os.environ.get("ALPACA_API_KEY"),
    "API_SECRET": os.environ.get("ALPACA_API_SECRET"),
    "OAUTH_TOKEN": os.environ.get("ALPACA_OAUTH_TOKEN"),
    "PAPER": os.environ.get("ALPACA_IS_PAPER").lower() == "true" if os.environ.get("ALPACA_IS_PAPER") else True,
}

# Alpaca OAuth Configuration Constants
ALPACA_OAUTH_CONFIG = {
    "CALLBACK_URL": "https://api.botspot.trade/broker_oauth/alpaca",
    "CLIENT_ID": "6625abd29ce3f95285dfa4405934de83",
    "REDIRECT_URL": "https://botspot.trade/oauth/alpaca/success",
}

# Alpaca test configuration for unit tests
ALPACA_TEST_CONFIG = {  # Paper trading!
    # Add ALPACA_TEST_API_KEY, ALPACA_TEST_API_SECRET, ALPACA_TEST_OAUTH_TOKEN to your .env file or set them as secrets
    "API_KEY": os.environ.get("ALPACA_TEST_API_KEY"),
    "API_SECRET": os.environ.get("ALPACA_TEST_API_SECRET"),
    "OAUTH_TOKEN": os.environ.get("ALPACA_TEST_OAUTH_TOKEN"),
    "PAPER": True
}

# Kalshi event-market account configuration (demo is the standalone default).
KALSHI_CONFIG = {
    "API_KEY_ID": os.environ.get("KALSHI_API_KEY_ID"),
    "PRIVATE_KEY": (
        normalize_pem_key(os.environ.get("KALSHI_PRIVATE_KEY"))
        if os.environ.get("KALSHI_PRIVATE_KEY")
        else None
    ),
    "PRIVATE_KEY_PATH": os.environ.get("KALSHI_PRIVATE_KEY_PATH"),
    "IS_DEMO": os.environ.get("KALSHI_IS_DEMO", "true"),
    "SUBACCOUNT": os.environ.get("KALSHI_SUBACCOUNT"),
    "EXCHANGE_INDEX": os.environ.get("KALSHI_EXCHANGE_INDEX"),
    "BASE_URL": os.environ.get("KALSHI_BASE_URL"),
}

# Polymarket International CLOB Configuration
POLYMARKET_CONFIG = {
    "PRIVATE_KEY": os.environ.get("POLYMARKET_PRIVATE_KEY"),
    "OWNER_ADDRESS": os.environ.get("POLYMARKET_OWNER_ADDRESS"),
    "WALLET_ADDRESS": os.environ.get("POLYMARKET_WALLET_ADDRESS"),
    "CLOB_API_KEY": os.environ.get("POLYMARKET_CLOB_API_KEY"),
    "CLOB_API_SECRET": os.environ.get("POLYMARKET_CLOB_API_SECRET"),
    "CLOB_API_PASSPHRASE": os.environ.get("POLYMARKET_CLOB_API_PASSPHRASE"),
    "RELAYER_API_KEY": os.environ.get("POLYMARKET_RELAYER_API_KEY"),
    "RELAYER_API_KEY_ADDRESS": os.environ.get("POLYMARKET_RELAYER_API_KEY_ADDRESS"),
    "API_CREDENTIALS_JSON": os.environ.get("POLYMARKET_API_CREDENTIALS_JSON"),
    "BUILDER_CODE": os.environ.get("POLYMARKET_BUILDER_CODE"),
    "CLOB_URL": os.environ.get("POLYMARKET_CLOB_URL", "https://clob.polymarket.com"),
    "GAMMA_URL": os.environ.get("POLYMARKET_GAMMA_URL", "https://gamma-api.polymarket.com"),
    "CHAIN_ID": os.environ.get("POLYMARKET_CHAIN_ID", "137"),
    "SIGNATURE_TYPE": os.environ.get("POLYMARKET_SIGNATURE_TYPE"),
    "AUTO_APPROVE": os.environ.get("POLYMARKET_AUTO_APPROVE"),
    "MAX_MARKET_ORDER_NOTIONAL": os.environ.get("POLYMARKET_MAX_MARKET_ORDER_NOTIONAL"),
}

# Tradier Configuration
TRADIER_CONFIG = {
    # Add TRADIER_ACCESS_TOKEN (or TRADIER_API_KEY), TRADIER_ACCOUNT_NUMBER, and TRADIER_IS_PAPER to your
    # .env file or set them as secrets.
    "ACCESS_TOKEN": os.environ.get("TRADIER_ACCESS_TOKEN") or os.environ.get("TRADIER_API_KEY"),
    "ACCOUNT_NUMBER": os.environ.get("TRADIER_ACCOUNT_NUMBER"),
    "PAPER": os.environ.get("TRADIER_IS_PAPER").lower() == "true"
    if os.environ.get("TRADIER_IS_PAPER")
    else True,
}

# Tradier test configuration for unit tests
TRADIER_TEST_CONFIG = {
    # Add TRADIER_TEST_ACCESS_TOKEN (or TRADIER_TEST_API_KEY) and TRADIER_TEST_ACCOUNT_NUMBER to your .env file
    # or set them as secrets.
    "ACCESS_TOKEN": os.environ.get("TRADIER_TEST_ACCESS_TOKEN") or os.environ.get("TRADIER_TEST_API_KEY"),
    "ACCOUNT_NUMBER": os.environ.get("TRADIER_TEST_ACCOUNT_NUMBER"),
    "PAPER": True
}

# Kraken Configuration
KRAKEN_CONFIG = {
    # Add KRAKEN_API_KEY and KRAKEN_API_SECRET to your .env file or set them as secrets
    "exchange_id": "kraken",
    "apiKey": os.environ.get("KRAKEN_API_KEY"),
    "secret": os.environ.get("KRAKEN_API_SECRET"),
    "margin": True,
    "sandbox": False,
}

# Coinbase Configuration
COINBASE_CONFIG = {
    # Add COINBASE_API_KEY and COINBASE_API_SECRET to your .env file or set them as secrets
    "exchange_id": "coinbase",
    "apiKey": os.environ.get("COINBASE_API_KEY_NAME"),   # API key name/identifier
    "secret": (
        normalize_pem_key(os.environ.get("COINBASE_PRIVATE_KEY"))
        if os.environ.get("COINBASE_PRIVATE_KEY")
        else None
    ),      # Your private key goes here
    "password": os.environ.get("COINBASE_API_PASSPHRASE"),   # Passphrase if required
    "margin": False,
    "sandbox": os.environ.get("COINBASE_SANDBOX", "false").lower() == "true",
}

# WEEX Configuration (spot trading only — WEEX is primarily a futures exchange,
# but perpetual-swap support is not implemented in the shared Ccxt broker today).
# WEEX requires three credentials (apiKey + secret + passphrase) and has no sandbox.
# NOTE: WEEX's Terms of Use exclude US and Canadian residents.
WEEX_CONFIG = {
    "exchange_id": "weex",
    "apiKey":   os.environ.get("WEEX_API_KEY"),
    "secret":   os.environ.get("WEEX_API_SECRET"),
    "password": os.environ.get("WEEX_API_PASSPHRASE"),  # mandatory passphrase
    "margin": False,
    "sandbox": False,  # WEEX has no public API sandbox
}

# Any other CCXT exchange: set TRADING_BROKER (or DATA_SOURCE) to its CCXT id,
# for example "okx", "binance" or "hyperliquid", and provide the credentials the
# exchange requires as <EXCHANGE>_API_KEY, <EXCHANGE>_API_SECRET,
# <EXCHANGE>_API_PASSPHRASE, <EXCHANGE>_WALLET_ADDRESS, <EXCHANGE>_PRIVATE_KEY and
# so on. The required fields come from CCXT itself; see
# lumibot/tools/ccxt_exchange_catalog.py. Native LumiBot broker names keep
# priority; "ccxt:<id>" reaches a CCXT exchange whose id collides with one.
def _is_generic_ccxt_name(name) -> bool:
    from .tools.ccxt_exchange_catalog import is_generic_ccxt_broker_name

    return is_generic_ccxt_broker_name(name)


def generic_ccxt_config(name, environ=None) -> dict:
    """Return the environment-built CCXT config for any CCXT exchange id."""
    from .tools.ccxt_exchange_catalog import build_ccxt_config_from_env, resolve_ccxt_exchange_id

    exchange_id = resolve_ccxt_exchange_id(name)
    if exchange_id is None:
        raise ValueError(f"'{name}' is not an exchange id in the installed CCXT package")
    return build_ccxt_config_from_env(exchange_id, environ)


def _generic_ccxt_broker(name, connect_stream=True):
    from .tools.ccxt_exchange_catalog import validate_ccxt_config

    config = generic_ccxt_config(name)
    validate_ccxt_config(config["exchange_id"], config)
    return _broker_class("Ccxt")(config, connect_stream=connect_stream)


def _generic_ccxt_data_source(name):
    """Market data needs no credentials on most exchanges; pass any that are set."""
    from .data_sources import CcxtData
    from .tools.ccxt_exchange_catalog import exchange_capabilities

    config = generic_ccxt_config(name)
    if config.get("sandbox") and not exchange_capabilities(config["exchange_id"])["sandbox"]:
        raise ValueError(f"CCXT exchange '{config['exchange_id']}' has no testnet/sandbox in CCXT")
    return CcxtData(config)


# Interactive Brokers Configuration
INTERACTIVE_BROKERS_CONFIG = {
    "SOCKET_PORT": int(os.environ.get("INTERACTIVE_BROKERS_PORT")) if os.environ.get("INTERACTIVE_BROKERS_PORT") else None,
    "CLIENT_ID": int(os.environ.get("INTERACTIVE_BROKERS_CLIENT_ID")) if os.environ.get("INTERACTIVE_BROKERS_CLIENT_ID") else None,
    "IP": os.environ.get("INTERACTIVE_BROKERS_IP", "127.0.0.1"),
    "IB_SUBACCOUNT": os.environ.get("IB_SUBACCOUNT", None)
}

# Interactive Brokers REST Configuration
INTERACTIVE_BROKERS_REST_CONFIG = {
    "IB_USERNAME": os.environ.get("IB_USERNAME"),
    "IB_PASSWORD": os.environ.get("IB_PASSWORD"),
    "IB_ACCOUNT_ID": os.environ.get("IB_ACCOUNT_ID"),
    "API_URL": os.environ.get("IB_API_URL"),
    "RUNNING_ON_SERVER": os.environ.get("RUNNING_ON_SERVER"),
    "GATEWAY_PORT": os.environ.get("IB_GATEWAY_PORT"),
    "GATEWAY_INSTANCE_ID": os.environ.get("IB_GATEWAY_INSTANCE_ID"),
    "USE_PAPER_ACCOUNT": os.environ.get("IB_USE_PAPER_ACCOUNT", "true"),
    "IBEAM_DOCKER_TAG": os.environ.get("IBEAM_DOCKER_TAG"),
    "AUTH_TIMEOUT": os.environ.get("IB_AUTH_TIMEOUT"),
    "AUTH_POLL_INTERVAL": os.environ.get("IB_AUTH_POLL_INTERVAL"),
    "REQUEST_TIMEOUT": os.environ.get("IB_REQUEST_TIMEOUT"),
    "VERIFY_SSL": os.environ.get("IB_VERIFY_SSL"),
}

# Tradovate Configuration
TRADOVATE_CONFIG = {
    "USERNAME": os.environ.get("TRADOVATE_USERNAME"),
    "DEDICATED_PASSWORD": os.environ.get("TRADOVATE_DEDICATED_PASSWORD"),
    "APP_ID": os.environ.get("TRADOVATE_APP_ID", "Lumibot"),
    "APP_VERSION": os.environ.get("TRADOVATE_APP_VERSION", "1.0"),
    "CID": os.environ.get("TRADOVATE_CID"),
    "SECRET": os.environ.get("TRADOVATE_SECRET"),
    "IS_PAPER": os.environ.get("TRADOVATE_IS_PAPER", "true").lower() == "true",
    "MD_URL": os.environ.get("TRADOVATE_MD_URL", "https://md.tradovateapi.com/v1"),
}

# Schwab Configuration
SCHWAB_CONFIG = {
    # Only these three matter
    "SCHWAB_TOKEN":          os.getenv("SCHWAB_TOKEN"),          # optional
    "SCHWAB_ACCOUNT_NUMBER": os.getenv("SCHWAB_ACCOUNT_NUMBER"), # required
    "SCHWAB_APP_KEY":        os.getenv("SCHWAB_APP_KEY"),        # required, loaded from env
    "SCHWAB_APP_SECRET":     os.getenv("SCHWAB_APP_SECRET"),     # required, loaded from env
    "SCHWAB_BACKEND_CALLBACK_URL": os.getenv("SCHWAB_BACKEND_CALLBACK_URL"), # required for auth flow
}

# Bitunix Configuration
BITUNIX_CONFIG = {
    "API_KEY": os.environ.get("BITUNIX_API_KEY"),
    "API_SECRET": os.environ.get("BITUNIX_API_SECRET"),
    "TRADING_MODE": os.environ.get("BITUNIX_TRADING_MODE", "FUTURES"), # Add TRADING_MODE, default to FUTURES
}

# ProjectX URL mappings - REST API base URLs (v2 gateway URLs preferred)
PROJECTX_BASE_URLS = {
    "topstepx": "https://api.topstepx.com/",
    "topone": "https://api.toponefutures.projectx.com/",  # Top One Futures
    "tickticktrader": "https://api.tickticktrader.projectx.com/",
    "alphaticks": "https://api.alphaticks.projectx.com/",
    "aquafutures": "https://api.aquafutures.projectx.com/",
    "blueguardianfutures": "https://api.blueguardianfutures.projectx.com/",
    "blusky": "https://api.blusky.projectx.com/",
    "bulenox": "https://api.bulenox.projectx.com/",
    "e8x": "https://api.e8.projectx.com/",  # E8X uses "e8" not "e8x"
    "fundingfutures": "https://api.fundingfutures.projectx.com/",
    "thefuturesdesk": "https://api.thefuturesdesk.projectx.com/",
    "futureselite": "https://api.futureselite.projectx.com/",
    "fxifyfutures": "https://api.fxifyfutures.projectx.com/",
    "goatfundedfutures": "https://api.goatfundedfutures.projectx.com/",
    "holaprime": "https://api.holaprime.projectx.com/",
    "nexgen": "https://api.nexgen.projectx.com/",
    "tx3funding": "https://api.tx3funding.projectx.com/",
    "demo": "https://gateway-api-demo.s2f.projectx.com/",  # Demo still uses old pattern
    "daytraders": "https://api.daytraders.projectx.com/",
}

# ProjectX SignalR streaming URL mappings
PROJECTX_STREAMING_URLS = {
    "topstepx": "https://rtc.topstepx.com/",
    "topone": "https://rtc.toponefutures.projectx.com/",  # Top One Futures
    "tickticktrader": "https://rtc.tickticktrader.projectx.com/",
    "alphaticks": "https://rtc.alphaticks.projectx.com/",
    "aquafutures": "https://rtc.aquafutures.projectx.com/",
    "blueguardianfutures": "https://rtc.blueguardianfutures.projectx.com/",
    "blusky": "https://rtc.blusky.projectx.com/",
    "bulenox": "https://rtc.bulenox.projectx.com/",
    "e8x": "https://rtc.e8.projectx.com/",
    "fundingfutures": "https://rtc.fundingfutures.projectx.com/",
    "thefuturesdesk": "https://rtc.thefuturesdesk.projectx.com/",
    "futureselite": "https://rtc.futureselite.projectx.com/",
    "fxifyfutures": "https://rtc.fxifyfutures.projectx.com/",
    "goatfundedfutures": "https://rtc.goatfundedfutures.projectx.com/",
    "holaprime": "https://rtc.holaprime.projectx.com/",
    "nexgen": "https://rtc.nexgen.projectx.com/",
    "tx3funding": "https://rtc.tx3funding.projectx.com/",
    "demo": "https://gateway-rtc-demo.s2f.projectx.com/",
    "daytraders": "https://rtc.daytraders.projectx.com/",
}

# ProjectX Configuration - Multi-firm support
def get_projectx_config(firm: str = None) -> dict:
    """Get ProjectX configuration for a specific firm with automatic URL resolution"""
    # If no firm specified, try to get from environment
    if firm is None:
        firm = os.environ.get("PROJECTX_FIRM")
    
    if not firm:
        # Try to auto-detect available firm
        available_firms = get_available_projectx_firms()
        if available_firms:
            firm = available_firms[0]  # Use first available
    
    if not firm:
        return {}
    
    firm_lower = firm.lower()
    firm_upper = firm.upper()
    
    # Get URLs: Environment override OR built-in mapping
    base_url = (os.environ.get(f"PROJECTX_{firm_upper}_BASE_URL") or 
                PROJECTX_BASE_URLS.get(firm_lower))
    
    streaming_url = (os.environ.get(f"PROJECTX_{firm_upper}_STREAMING_BASE_URL") or 
                     PROJECTX_STREAMING_URLS.get(firm_lower))
    
    return {
        "firm": firm_upper,
        "api_key": os.environ.get(f"PROJECTX_{firm_upper}_API_KEY"),
        "username": os.environ.get(f"PROJECTX_{firm_upper}_USERNAME"),
        "base_url": base_url,
        "preferred_account_name": os.environ.get(f"PROJECTX_{firm_upper}_PREFERRED_ACCOUNT_NAME"),
        "streaming_base_url": streaming_url,
    }

def get_available_projectx_firms() -> list:
    """Get list of firms that have ProjectX configuration available"""
    firms = []
    for key in os.environ.keys():
        if key.startswith("PROJECTX_") and key.endswith("_API_KEY"):
            # Extract firm name from PROJECTX_FIRMNAME_API_KEY
            firm_name = key[9:-8]  # Remove "PROJECTX_" and "_API_KEY"
            if firm_name:
                firms.append(firm_name)
    return firms

# Default ProjectX config (for backwards compatibility and auto-detection)
PROJECTX_CONFIG = get_projectx_config()

LUMIWEALTH_API_KEY = os.environ.get("LUMIWEALTH_API_KEY")

# Get TRADING_BROKER and DATA_SOURCE from environment variables
trading_broker_name = os.environ.get("TRADING_BROKER")
data_source_name = os.environ.get("DATA_SOURCE")

broker = None
data_source = None
_DEFAULT_CREDENTIALS_CACHE = None


def _build_default_live_credentials():
    broker = None
    data_source = None
    connect_stream = _connect_stream_on_init()
    start_orders_thread = _start_orders_thread_on_init()

    if trading_broker_name:
        broker_name = trading_broker_name.lower()
        if broker_name == "alpaca":
            broker = _broker_class("Alpaca")(
                ALPACA_CONFIG,
                connect_stream=connect_stream,
                start_orders_thread=start_orders_thread,
            )
        elif broker_name == "tastytrade":
            broker = _broker_class("Tastytrade")(
                _tastytrade_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
            data_source = broker.data_source
        elif broker_name == "webull":
            broker = _broker_class("Webull")(
                _webull_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
            data_source = broker.data_source
        elif broker_name in ("public", "public.com", "public_com"):
            broker = _broker_class("Public")(
                _public_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
            data_source = broker.data_source
        elif broker_name == "tradier":
            broker = _broker_class("Tradier")(TRADIER_CONFIG, connect_stream=connect_stream)
        elif broker_name in ("ccxt", "coinbase"):
            broker = _broker_class("Ccxt")(COINBASE_CONFIG, connect_stream=connect_stream)
        elif broker_name == "kraken":
            broker = _broker_class("Ccxt")(KRAKEN_CONFIG, connect_stream=connect_stream)
        elif broker_name == "weex":
            broker = _broker_class("Ccxt")(WEEX_CONFIG, connect_stream=connect_stream)
        elif broker_name in ("ib", "interactivebrokers"):
            broker = _broker_class("InteractiveBrokers")(INTERACTIVE_BROKERS_CONFIG, connect_stream=connect_stream)
        elif broker_name in ("ibrest", "interactivebrokersrest"):
            broker = _broker_class("InteractiveBrokersREST")(INTERACTIVE_BROKERS_REST_CONFIG, connect_stream=connect_stream)
        elif broker_name == "tradovate":
            broker = _broker_class("Tradovate")(TRADOVATE_CONFIG, connect_stream=connect_stream)
        elif broker_name == "schwab":
            broker = _broker_class("Schwab")(SCHWAB_CONFIG, connect_stream=connect_stream)
        elif broker_name == "bitunix":
            broker = _broker_class("Bitunix")(BITUNIX_CONFIG, connect_stream=connect_stream)
        elif broker_name == "metamask":
            broker = _broker_class("MetaMask")(
                _metamask_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
        elif broker_name == "kalshi":
            broker = _broker_class("Kalshi")(KALSHI_CONFIG, connect_stream=connect_stream)
            data_source = broker.data_source
        elif broker_name in ("polymarket", "polymarket_clob"):
            from .data_sources import PolymarketData

            data_source = PolymarketData(POLYMARKET_CONFIG)
            broker = _broker_class("Polymarket")(
                POLYMARKET_CONFIG,
                data_source=data_source,
                connect_stream=connect_stream,
            )
        elif broker_name == "projectx":
            try:
                firm = os.environ.get("PROJECTX_FIRM")
                config = get_projectx_config(firm)

                if not config or not config.get("api_key"):
                    raise ValueError("No valid ProjectX configuration found. Please set environment variables for at least one firm.")

                from .data_sources import ProjectXData

                data_source = ProjectXData(config)
                broker = _broker_class("ProjectX")(config, data_source=data_source, connect_stream=connect_stream)
            except Exception as e:
                colored_message = _colored(f"Failed to initialize ProjectX broker: {e}", "red")
                logger.error(colored_message)
        elif broker_name.startswith("projectx-"):
            try:
                firm_suffix = broker_name[9:]
                suffix_to_firm_mapping = {
                    'topstepx': 'TOPSTEPX',
                    'topone': 'TOPONE',
                    'tickticktrader': 'TICKTICKTRADER',
                    'alphaticks': 'ALPHATICKS',
                    'aquafutures': 'AQUAFUTURES',
                    'blueguardianfutures': 'BLUEGUARDIANFUTURES',
                    'blusky': 'BLUSKY',
                    'bulenox': 'BULENOX',
                    'e8x': 'E8X',
                    'fundingfutures': 'FUNDINGFUTURES',
                    'thefuturesdesk': 'THEFUTURESDESK',
                    'futureselite': 'FUTURESELITE',
                    'fxifyfutures': 'FXIFYFUTURES',
                    'goatfundedfutures': 'GOATFUNDEDFUTURES',
                    'holaprime': 'HOLAPRIME',
                    'nexgen': 'NEXGEN',
                    'tx3funding': 'TX3FUNDING',
                    'daytraders': 'DAYTRADERS',
                    'demo': 'DEMO',
                    'earn2trade': 'EARN2TRADE',
                    'uprofit': 'UPROFIT'
                }

                if firm_suffix not in suffix_to_firm_mapping:
                    raise ValueError(f"Unknown ProjectX firm: {firm_suffix}. Supported firms: {list(suffix_to_firm_mapping.keys())}")

                firm = suffix_to_firm_mapping[firm_suffix]
                config = get_projectx_config(firm)

                if not config or not config.get("api_key"):
                    raise ValueError(f"No valid ProjectX configuration found for firm {firm}. Please set environment variables.")

                from .data_sources import ProjectXData

                data_source = ProjectXData(config)
                broker = _broker_class("ProjectX")(config, data_source=data_source, connect_stream=connect_stream)
            except Exception as e:
                colored_message = _colored(f"Failed to initialize ProjectX broker {trading_broker_name}: {e}", "red")
                logger.error(colored_message)
        elif _is_generic_ccxt_name(trading_broker_name):
            broker = _generic_ccxt_broker(trading_broker_name, connect_stream=connect_stream)
        else:
            colored_message = _colored(f"Unknown trading broker name: {trading_broker_name}. Please check your environment variables.", "red")
            logger.error(colored_message)
    else:
        if ALPACA_CONFIG["API_KEY"] or ALPACA_CONFIG["OAUTH_TOKEN"]:
            try:
                broker = _broker_class("Alpaca")(
                    ALPACA_CONFIG,
                    connect_stream=connect_stream,
                    start_orders_thread=start_orders_thread,
                )
            except ValueError as e:
                if "Either OAuth token or API key/secret must be provided" in str(e):
                    pass
                else:
                    raise e
        elif TRADIER_CONFIG["ACCESS_TOKEN"]:
            broker = _broker_class("Tradier")(TRADIER_CONFIG, connect_stream=connect_stream)
        elif INTERACTIVE_BROKERS_CONFIG["CLIENT_ID"]:
            broker = _broker_class("InteractiveBrokers")(INTERACTIVE_BROKERS_CONFIG, connect_stream=connect_stream)
        elif INTERACTIVE_BROKERS_REST_CONFIG["IB_USERNAME"]:
            broker = _broker_class("InteractiveBrokersREST")(INTERACTIVE_BROKERS_REST_CONFIG, connect_stream=connect_stream)
        elif TRADOVATE_CONFIG["USERNAME"]:
            try:
                broker = _broker_class("Tradovate")(TRADOVATE_CONFIG, connect_stream=connect_stream)
            except Exception as e:
                error_str = str(e)
                if "rate limited" in error_str.lower() or "429" in error_str:
                    message = (
                        "Tradovate connection blocked due to rate limiting. "
                        "Too many requests were made. Wait 5-10 minutes and try again."
                    )
                    logger.error(_colored(message, "red"))
                    raise RuntimeError(message) from e
                logger.error(_colored(f"Could not initialize Tradovate broker: {e}", "red"))
                raise
        elif SCHWAB_CONFIG.get("SCHWAB_ACCOUNT_NUMBER"):
            broker = _broker_class("Schwab")(SCHWAB_CONFIG, connect_stream=connect_stream)
        elif COINBASE_CONFIG["apiKey"]:
            broker = _broker_class("Ccxt")(COINBASE_CONFIG, connect_stream=connect_stream)
        elif KRAKEN_CONFIG["apiKey"]:
            broker = _broker_class("Ccxt")(KRAKEN_CONFIG, connect_stream=connect_stream)
        elif WEEX_CONFIG["apiKey"] and WEEX_CONFIG["secret"] and WEEX_CONFIG["password"]:
            broker = _broker_class("Ccxt")(WEEX_CONFIG, connect_stream=connect_stream)
        elif BITUNIX_CONFIG["API_KEY"] and BITUNIX_CONFIG["API_SECRET"]:
            broker = _broker_class("Bitunix")(BITUNIX_CONFIG, connect_stream=connect_stream)
        elif get_available_projectx_firms():
            try:
                available_firms = get_available_projectx_firms()
                config = get_projectx_config(available_firms[0])

                if config.get("api_key") and config.get("username"):
                    from .data_sources import ProjectXData

                    data_source = ProjectXData(config)
                    broker = _broker_class("ProjectX")(config, data_source=data_source, connect_stream=connect_stream)
            except Exception as e:
                colored_message = _colored(f"Failed to initialize ProjectX broker: {e}", "red")
                logger.error(colored_message)

    if data_source_name:
        try:
            data_name = data_source_name.lower()
            if data_name == "alpaca":
                from .data_sources import AlpacaData
                data_source = AlpacaData(ALPACA_CONFIG)
            elif data_name == "tastytrade":
                data_source = _tastytrade_data_for_broker(broker)
            elif data_name == "webull":
                data_source = _webull_data_for_broker(broker)
            elif data_name in ("public", "public.com", "public_com"):
                data_source = _public_data_for_broker(broker)
            elif data_name == "tradier":
                from .data_sources import TradierData
                data_source = TradierData(TRADIER_CONFIG)
            elif data_name in ("ccxt", "coinbase"):
                from .data_sources import CcxtData
                data_source = CcxtData(COINBASE_CONFIG)
            elif data_name == "kraken":
                from .data_sources import CcxtData
                data_source = CcxtData(KRAKEN_CONFIG)
            elif data_name == "weex":
                from .data_sources import CcxtData
                data_source = CcxtData(WEEX_CONFIG)
            elif data_name in ("ib", "interactivebrokers"):
                from .data_sources import InteractiveBrokersData
                data_source = InteractiveBrokersData(INTERACTIVE_BROKERS_CONFIG)
            elif data_name in ("ibrest", "interactivebrokersrest"):
                from .data_sources import InteractiveBrokersRESTData
                data_source = InteractiveBrokersRESTData(INTERACTIVE_BROKERS_REST_CONFIG)
            elif data_name == "polygon":
                from .data_sources import PolygonData
                data_source = PolygonData(api_key=POLYGON_API_KEY)
            elif data_name == "yahoo":
                from .data_sources import YahooData

                data_source = YahooData()
                if BACKTESTING_START and BACKTESTING_END:
                    data_source._update_datetime_limits(BACKTESTING_START, BACKTESTING_END)
            elif data_name == "schwab":
                from .data_sources import SchwabData

                data_source = SchwabData(account_number=SCHWAB_CONFIG["SCHWAB_ACCOUNT_NUMBER"])
                if broker and broker.name.lower() == "schwab" and hasattr(broker, "client"):
                    data_source.set_client(broker.client)
            elif data_name == "metamask":
                from .data_sources import MetaMaskData

                selected_client = broker.client if broker and broker.name.lower() == "metamask" else None
                data_source = MetaMaskData(_metamask_config(), client=selected_client)
            elif data_name == "kalshi":
                from .data_sources import KalshiData

                selected_client = broker._client if broker and broker.name.lower() == "kalshi" else None
                data_source = KalshiData(KALSHI_CONFIG, client=selected_client)
            elif data_name in ("polymarket", "polymarket_clob"):
                from .data_sources import PolymarketData

                data_source = PolymarketData(POLYMARKET_CONFIG)
            elif data_name == "thetadata":
                if THETADATA_CONFIG["THETADATA_USERNAME"] and THETADATA_CONFIG["THETADATA_PASSWORD"]:
                    from .data_sources import ThetaData

                    data_source = ThetaData(
                        username=THETADATA_CONFIG["THETADATA_USERNAME"],
                        password=THETADATA_CONFIG["THETADATA_PASSWORD"]
                    )
                else:
                    colored_message = _colored("Missing ThetaData credentials. Please set THETADATA_USERNAME and THETADATA_PASSWORD environment variables.", "red")
                    logger.error(colored_message)
            elif data_name == "databento":
                if DATABENTO_CONFIG["API_KEY"]:
                    from .data_sources import DataBentoData

                    data_source = DataBentoData(
                        api_key=DATABENTO_CONFIG["API_KEY"],
                        timeout=DATABENTO_CONFIG["TIMEOUT"],
                        max_retries=DATABENTO_CONFIG["MAX_RETRIES"]
                    )
                else:
                    colored_message = _colored("Missing DataBento credentials. Please set DATABENTO_API_KEY environment variable.", "red")
                    logger.error(colored_message)
            elif data_name == "bitunix":
                from .data_sources import BitunixData

                data_source = BitunixData(BITUNIX_CONFIG)
                if broker and broker.name.lower() == "bitunix" and hasattr(broker, "api"):
                    data_source.client = broker.api
            elif data_name == "projectx":
                from .data_sources import ProjectXData

                firm = os.environ.get("PROJECTX_FIRM")
                config = get_projectx_config(firm)

                if not config or not config.get("api_key"):
                    colored_message = _colored("No valid ProjectX configuration found for data source. Please set environment variables for at least one firm.", "red")
                    logger.error(colored_message)
                else:
                    data_source = ProjectXData(config)
                    if broker and broker.name.lower().startswith("projectx") and hasattr(broker, "client"):
                        data_source.client = broker.client
            elif _is_generic_ccxt_name(data_source_name):
                data_source = _generic_ccxt_data_source(data_source_name)
            else:
                from lumibot.components.agents import botspot_hint

                _unknown = (
                    f"Unknown data source name: {data_source_name}. DATA_SOURCE picks the live data source; "
                    "the supported names are listed under each broker at https://lumibot.lumiwealth.com/brokers.html"
                )
                _tip = botspot_hint.data_tip_line("unknown_data_source")
                if _tip:
                    _unknown = f"{_unknown}\n{_tip}"
                colored_message = _colored(_unknown, "red")
                logger.error(colored_message)
        except ImportError as e:
            colored_message = _colored(f"Could not import data source {data_source_name}: {str(e)}", "red")
            logger.error(colored_message)

    if broker and data_source:
        logger.info(_colored(f"Using {data_source_name} as data source for {broker.name} broker", "green"))
        broker.data_source = data_source

    return broker, data_source


def get_default_broker_and_data_source():
    global broker, data_source, _DEFAULT_CREDENTIALS_CACHE
    if _DEFAULT_CREDENTIALS_CACHE is None:
        if "BROKER" in globals() or "DATA_SOURCE" in globals():
            broker = globals().get("BROKER")
            data_source = globals().get("DATA_SOURCE")
        elif not IS_BACKTESTING:
            broker, data_source = _build_default_live_credentials()
            globals()["BROKER"] = broker
            globals()["DATA_SOURCE"] = data_source
        _DEFAULT_CREDENTIALS_CACHE = (broker, data_source)
    return _DEFAULT_CREDENTIALS_CACHE


def get_default_broker():
    return get_default_broker_and_data_source()[0]


def get_default_data_source():
    return get_default_broker_and_data_source()[1]

# Check if we are backtesting or not
is_backtesting = os.environ.get("IS_BACKTESTING")
if _defer_default_credentials() and (not is_backtesting or is_backtesting.lower() == "false"):
    IS_BACKTESTING = False
elif not is_backtesting or is_backtesting.lower() == "false":
    IS_BACKTESTING = False
    
    # Determine which trading broker to use based on TRADING_BROKER environment variable or available configs
    if trading_broker_name:
        connect_stream = _connect_stream_on_init()
        start_orders_thread = _start_orders_thread_on_init()
        # Create broker instance based on explicitly specified name
        if trading_broker_name.lower() == "alpaca":
            broker = _broker_class("Alpaca")(
                ALPACA_CONFIG,
                connect_stream=connect_stream,
                start_orders_thread=start_orders_thread,
            )
        elif trading_broker_name.lower() == "tastytrade":
            broker = _broker_class("Tastytrade")(
                _tastytrade_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
            data_source = broker.data_source
        elif trading_broker_name.lower() == "webull":
            broker = _broker_class("Webull")(
                _webull_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
            data_source = broker.data_source
        elif trading_broker_name.lower() in ("public", "public.com", "public_com"):
            broker = _broker_class("Public")(
                _public_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
            data_source = broker.data_source
        elif trading_broker_name.lower() == "tradier":
            broker = _broker_class("Tradier")(TRADIER_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "ccxt":
            broker = _broker_class("Ccxt")(COINBASE_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "coinbase":
            broker = _broker_class("Ccxt")(COINBASE_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "kraken":
            broker = _broker_class("Ccxt")(KRAKEN_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "weex":
            broker = _broker_class("Ccxt")(WEEX_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "ib" or trading_broker_name.lower() == "interactivebrokers":
            broker = _broker_class("InteractiveBrokers")(INTERACTIVE_BROKERS_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "ibrest" or trading_broker_name.lower() == "interactivebrokersrest":
            broker = _broker_class("InteractiveBrokersREST")(INTERACTIVE_BROKERS_REST_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "tradovate":
            broker = _broker_class("Tradovate")(TRADOVATE_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "schwab":
            broker = _broker_class("Schwab")(SCHWAB_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "bitunix":
            broker = _broker_class("Bitunix")(BITUNIX_CONFIG, connect_stream=connect_stream)
        elif trading_broker_name.lower() == "metamask":
            broker = _broker_class("MetaMask")(
                _metamask_config(), connect_stream=connect_stream, start_orders_thread=start_orders_thread
            )
        elif trading_broker_name.lower() == "kalshi":
            broker = _broker_class("Kalshi")(KALSHI_CONFIG, connect_stream=connect_stream)
            data_source = broker.data_source
        elif trading_broker_name.lower() in ("polymarket", "polymarket_clob"):
            from .data_sources import PolymarketData

            data_source = PolymarketData(POLYMARKET_CONFIG)
            broker = _broker_class("Polymarket")(
                POLYMARKET_CONFIG,
                data_source=data_source,
                connect_stream=connect_stream,
            )
        elif trading_broker_name.lower() == "projectx":
            try:
                # Get specified firm or use auto-detection
                firm = os.environ.get("PROJECTX_FIRM")
                config = get_projectx_config(firm)
                
                if not config or not config.get("api_key"):
                    raise ValueError("No valid ProjectX configuration found. Please set environment variables for at least one firm.")
                
                from .data_sources import ProjectXData
                data_source = ProjectXData(config)
                broker = _broker_class("ProjectX")(config, data_source=data_source, connect_stream=connect_stream)
            except Exception as e:
                colored_message = _colored(f"Failed to initialize ProjectX broker: {e}", "red")
                logger.error(colored_message)
        elif trading_broker_name.lower().startswith("projectx-"):
            try:
                # Extract firm name from broker name (e.g., "projectx-topone" -> "topone")
                firm_suffix = trading_broker_name.lower()[9:]  # Remove "projectx-" prefix
                
                # Map broker suffixes to firm names (must match Node.js mapping)
                suffix_to_firm_mapping = {
                    'topstepx': 'TOPSTEPX',
                    'topone': 'TOPONE', 
                    'tickticktrader': 'TICKTICKTRADER',
                    'alphaticks': 'ALPHATICKS',
                    'aquafutures': 'AQUAFUTURES',
                    'blueguardianfutures': 'BLUEGUARDIANFUTURES',
                    'blusky': 'BLUSKY',
                    'bulenox': 'BULENOX',
                    'e8x': 'E8X',
                    'fundingfutures': 'FUNDINGFUTURES',
                    'thefuturesdesk': 'THEFUTURESDESK',
                    'futureselite': 'FUTURESELITE',
                    'fxifyfutures': 'FXIFYFUTURES',
                    'goatfundedfutures': 'GOATFUNDEDFUTURES',
                    'holaprime': 'HOLAPRIME',
                    'nexgen': 'NEXGEN',
                    'tx3funding': 'TX3FUNDING',
                    'daytraders': 'DAYTRADERS',
                    'demo': 'DEMO',
                    # Legacy brokers for backward compatibility
                    'earn2trade': 'EARN2TRADE',
                    'uprofit': 'UPROFIT'
                }
                
                if firm_suffix not in suffix_to_firm_mapping:
                    raise ValueError(f"Unknown ProjectX firm: {firm_suffix}. Supported firms: {list(suffix_to_firm_mapping.keys())}")
                
                firm = suffix_to_firm_mapping[firm_suffix]
                config = get_projectx_config(firm)
                
                if not config or not config.get("api_key"):
                    raise ValueError(f"No valid ProjectX configuration found for firm {firm}. Please set environment variables.")
                
                from .data_sources import ProjectXData
                data_source = ProjectXData(config)
                broker = _broker_class("ProjectX")(config, data_source=data_source, connect_stream=connect_stream)
            except Exception as e:
                colored_message = _colored(f"Failed to initialize ProjectX broker {trading_broker_name}: {e}", "red")
                logger.error(colored_message)
        elif _is_generic_ccxt_name(trading_broker_name):
            broker = _generic_ccxt_broker(trading_broker_name, connect_stream=connect_stream)
        else:
            colored_message = _colored(f"Unknown trading broker name: {trading_broker_name}. Please check your environment variables.", "red")
            logger.error(colored_message)
    else:
        connect_stream = _connect_stream_on_init()
        start_orders_thread = _start_orders_thread_on_init()
        # Auto-detect broker based on available credentials if not explicitly specified
        if ALPACA_CONFIG["API_KEY"] or ALPACA_CONFIG["OAUTH_TOKEN"]:
            try:
                broker = _broker_class("Alpaca")(
                    ALPACA_CONFIG,
                    connect_stream=connect_stream,
                    start_orders_thread=start_orders_thread,
                )
            except ValueError as e:
                # If Alpaca initialization fails due to missing credentials, skip it
                if "Either OAuth token or API key/secret must be provided" in str(e):
                    pass
                else:
                    raise e
        elif TRADIER_CONFIG["ACCESS_TOKEN"]:
            broker = _broker_class("Tradier")(TRADIER_CONFIG, connect_stream=connect_stream)
        elif INTERACTIVE_BROKERS_CONFIG["CLIENT_ID"]:
            broker = _broker_class("InteractiveBrokers")(INTERACTIVE_BROKERS_CONFIG, connect_stream=connect_stream)
        elif INTERACTIVE_BROKERS_REST_CONFIG["IB_USERNAME"]:
            broker = _broker_class("InteractiveBrokersREST")(INTERACTIVE_BROKERS_REST_CONFIG, connect_stream=connect_stream)
        elif TRADOVATE_CONFIG["USERNAME"]:
            try:
                broker = _broker_class("Tradovate")(TRADOVATE_CONFIG, connect_stream=connect_stream)
            except Exception as e:
                # Handle rate limiting and other connection errors gracefully
                error_str = str(e)
                if "rate limited" in error_str.lower() or "429" in error_str:
                    message = (
                        "Tradovate connection blocked due to rate limiting. "
                        "Too many requests were made. Wait 5-10 minutes and try again."
                    )
                    logger.error(_colored(message, "red"))
                    raise RuntimeError(message) from e
                else:
                    logger.error(_colored(f"Could not initialize Tradovate broker: {e}", "red"))
                    raise
        # Only check for SCHWAB_ACCOUNT_NUMBER to select Schwab
        elif SCHWAB_CONFIG.get("SCHWAB_ACCOUNT_NUMBER"):
            broker = _broker_class("Schwab")(SCHWAB_CONFIG, connect_stream=connect_stream)
        elif COINBASE_CONFIG["apiKey"]:
            broker = _broker_class("Ccxt")(COINBASE_CONFIG, connect_stream=connect_stream)
        elif KRAKEN_CONFIG["apiKey"]:
            broker = _broker_class("Ccxt")(KRAKEN_CONFIG, connect_stream=connect_stream)
        elif WEEX_CONFIG["apiKey"] and WEEX_CONFIG["secret"] and WEEX_CONFIG["password"]:
            broker = _broker_class("Ccxt")(WEEX_CONFIG, connect_stream=connect_stream)
        elif BITUNIX_CONFIG["API_KEY"] and BITUNIX_CONFIG["API_SECRET"]:
            broker = _broker_class("Bitunix")(BITUNIX_CONFIG, connect_stream=connect_stream)
        elif get_available_projectx_firms():
            try:
                # Use first available ProjectX firm
                available_firms = get_available_projectx_firms()
                config = get_projectx_config(available_firms[0])
                
                if config.get("api_key") and config.get("username"):
                    from .data_sources import ProjectXData
                    data_source = ProjectXData(config)
                    broker = _broker_class("ProjectX")(config, data_source=data_source, connect_stream=connect_stream)
            except Exception as e:
                colored_message = _colored(f"Failed to initialize ProjectX broker: {e}", "red")
                logger.error(colored_message)
    
    # Determine if we should use a custom data source based on DATA_SOURCE environment variable
    if data_source_name:
        try:
            # Import necessary data source classes
            if data_source_name.lower() == "alpaca":
                from .data_sources import AlpacaData
                data_source = AlpacaData(ALPACA_CONFIG)
            elif data_source_name.lower() == "tastytrade":
                data_source = _tastytrade_data_for_broker(broker)
            elif data_source_name.lower() == "webull":
                data_source = _webull_data_for_broker(broker)
            elif data_source_name.lower() in ("public", "public.com", "public_com"):
                data_source = _public_data_for_broker(broker)
            elif data_source_name.lower() == "tradier":
                from .data_sources import TradierData
                data_source = TradierData(TRADIER_CONFIG)
            elif data_source_name.lower() == "ccxt":
                from .data_sources import CcxtData
                data_source = CcxtData(COINBASE_CONFIG)
            elif data_source_name.lower() == "coinbase":
                from .data_sources import CcxtData
                data_source = CcxtData(COINBASE_CONFIG)
            elif data_source_name.lower() == "kraken":
                from .data_sources import CcxtData
                data_source = CcxtData(KRAKEN_CONFIG)
            elif data_source_name.lower() == "weex":
                from .data_sources import CcxtData
                data_source = CcxtData(WEEX_CONFIG)
            elif data_source_name.lower() == "ib" or data_source_name.lower() == "interactivebrokers":
                from .data_sources import InteractiveBrokersData
                data_source = InteractiveBrokersData(INTERACTIVE_BROKERS_CONFIG)
            elif data_source_name.lower() == "ibrest" or data_source_name.lower() == "interactivebrokersrest":
                from .data_sources import InteractiveBrokersRESTData
                data_source = InteractiveBrokersRESTData(INTERACTIVE_BROKERS_REST_CONFIG)
            elif data_source_name.lower() == "polygon":
                from .data_sources import PolygonData
                data_source = PolygonData(api_key=POLYGON_API_KEY)
            elif data_source_name.lower() == "yahoo":
                from .data_sources import YahooData
                
                # Initialize YahooData without explicitly passing dates
                # The class will handle defaults internally
                data_source = YahooData()
                
                # Only set dates if they're explicitly provided in environment variables
                if BACKTESTING_START and BACKTESTING_END:
                    data_source._update_datetime_limits(BACKTESTING_START, BACKTESTING_END)
            elif data_source_name.lower() == "schwab":
                from .data_sources import SchwabData
                # Only pass account_number, never api_key/secret
                data_source = SchwabData(
                    account_number=SCHWAB_CONFIG["SCHWAB_ACCOUNT_NUMBER"]
                )
                # If broker is also Schwab, share the client
                if broker and broker.name.lower() == "schwab" and hasattr(broker, "client"):
                    data_source.set_client(broker.client)
            elif data_source_name.lower() == "metamask":
                from .data_sources import MetaMaskData

                selected_client = broker.client if broker and broker.name.lower() == "metamask" else None
                data_source = MetaMaskData(_metamask_config(), client=selected_client)
            elif data_source_name.lower() == "kalshi":
                from .data_sources import KalshiData

                selected_client = broker._client if broker and broker.name.lower() == "kalshi" else None
                data_source = KalshiData(KALSHI_CONFIG, client=selected_client)
            elif data_source_name.lower() in ("polymarket", "polymarket_clob"):
                from .data_sources import PolymarketData

                data_source = PolymarketData(POLYMARKET_CONFIG)
            elif data_source_name.lower() == "thetadata":
                # Check if we have ThetaData configuration
                if THETADATA_CONFIG["THETADATA_USERNAME"] and THETADATA_CONFIG["THETADATA_PASSWORD"]:
                    from .data_sources import ThetaData
                    data_source = ThetaData(
                        username=THETADATA_CONFIG["THETADATA_USERNAME"],
                        password=THETADATA_CONFIG["THETADATA_PASSWORD"]
                    )
                else:
                    colored_message = _colored("Missing ThetaData credentials. Please set THETADATA_USERNAME and THETADATA_PASSWORD environment variables.", "red")
                    logger.error(colored_message)
            elif data_source_name.lower() == "databento":
                # Check if we have DataBento configuration
                if DATABENTO_CONFIG["API_KEY"]:
                    from .data_sources import DataBentoData
                    data_source = DataBentoData(
                        api_key=DATABENTO_CONFIG["API_KEY"],
                        timeout=DATABENTO_CONFIG["TIMEOUT"],
                        max_retries=DATABENTO_CONFIG["MAX_RETRIES"]
                    )
                else:
                    colored_message = _colored("Missing DataBento credentials. Please set DATABENTO_API_KEY environment variable.", "red")
                    logger.error(colored_message)
            elif data_source_name.lower() == "bitunix":
                from .data_sources import BitunixData
                data_source = BitunixData(BITUNIX_CONFIG)
                # If broker is also Bitunix, share the same client instance
                if broker and broker.name.lower() == "bitunix" and hasattr(broker, "api"):
                    data_source.client = broker.api
            elif data_source_name.lower() == "projectx":
                from .data_sources import ProjectXData
                # Get specified firm or use auto-detection
                firm = os.environ.get("PROJECTX_FIRM")
                config = get_projectx_config(firm)
                
                if not config or not config.get("api_key"):
                    colored_message = _colored("No valid ProjectX configuration found for data source. Please set environment variables for at least one firm.", "red")
                    logger.error(colored_message)
                else:
                    data_source = ProjectXData(config)
                    # If broker is also ProjectX, share the same client instance
                    if broker and broker.name.lower().startswith("projectx") and hasattr(broker, "client"):
                        data_source.client = broker.client
            elif _is_generic_ccxt_name(data_source_name):
                data_source = _generic_ccxt_data_source(data_source_name)
            else:
                from lumibot.components.agents import botspot_hint

                _unknown = (
                    f"Unknown data source name: {data_source_name}. DATA_SOURCE picks the live data source; "
                    "the supported names are listed under each broker at https://lumibot.lumiwealth.com/brokers.html"
                )
                _tip = botspot_hint.data_tip_line("unknown_data_source")
                if _tip:
                    _unknown = f"{_unknown}\n{_tip}"
                colored_message = _colored(_unknown, "red")
                logger.error(colored_message)
        except ImportError as e:
            colored_message = _colored(f"Could not import data source {data_source_name}: {str(e)}", "red")
            logger.error(colored_message)
    
    # If we have both a broker and a custom data source, set the broker's data source
    if broker and data_source:
        logger.info(_colored(f"Using {data_source_name} as data source for {broker.name} broker", "green"))
        # Store the original data source for reference
        original_broker_data_source = broker.data_source
        
        # Set the custom data source
        broker.data_source = data_source

elif is_backtesting.lower() == "true":
    IS_BACKTESTING = True
else:
    # Log a warning if the value is not a boolean
    colored_message = _colored(f"IS_BACKTESTING must be set to 'true' or 'false'. Got '{is_backtesting}'. Defaulting to False.", "yellow")
    logger.warning(colored_message)
    IS_BACKTESTING = False

# Export variables for use in strategies. Scheduled deployments resolve these
# lazily so importing strategy modules remains config-only until a live broker
# is actually needed.
if _defer_default_credentials() and not IS_BACKTESTING:
    # PEP 562 only calls module __getattr__ for missing names. Remove both
    # legacy lowercase exports and canonical uppercase exports so explicit
    # imports resolve the lazy broker instead of capturing the None sentinel.
    globals().pop("broker", None)
    globals().pop("data_source", None)
    globals().pop("BROKER", None)
    globals().pop("DATA_SOURCE", None)
else:
    BROKER = broker
    DATA_SOURCE = data_source
    _DEFAULT_CREDENTIALS_CACHE = (BROKER, DATA_SOURCE)
