from __future__ import annotations

import hashlib
import io
import math
import os
import threading
import time
from collections import deque
from importlib import import_module

from lumibot._lazy_imports import LazyClassMeta, LazyModule, LazyStrategyLogger, lazy_class, lazy_typing


def _env_flag_enabled(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes", "y", "on")


def _scheduled_live_strategy_import() -> bool:
    is_backtesting = os.environ.get("IS_BACKTESTING")
    return _env_flag_enabled("LUMIBOT_SCHEDULED_EXECUTION") and (
        is_backtesting is None or is_backtesting.strip().lower() == "false"
    )


def _backtest_deferred_credentials_import() -> bool:
    return _env_flag_enabled("IS_BACKTESTING") and _env_flag_enabled("LUMIBOT_DISABLE_DOTENV")


_DEFER_CREDENTIALS_ON_IMPORT = _scheduled_live_strategy_import() or _backtest_deferred_credentials_import()


def _credentials():
    return import_module("lumibot.credentials")


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "y", "on")


def _db_connection_str_from_env():
    if os.environ.get("ACCOUNT_HISTORY_DB_CONNECTION_STR"):
        return os.environ.get("ACCOUNT_HISTORY_DB_CONNECTION_STR")
    return os.environ.get("DB_CONNECTION_STR")


if _DEFER_CREDENTIALS_ON_IMPORT:
    IS_BACKTESTING = _env_flag_enabled("IS_BACKTESTING")
    BACKTESTING_START = None
    BACKTESTING_END = None
    BACKTESTING_DATA_SOURCE = os.environ.get("BACKTESTING_DATA_SOURCE", "ThetaData")
    BACKTESTING_SHOW_PROGRESS_BAR = _env_bool("BACKTESTING_SHOW_PROGRESS_BAR", True)
    DB_CONNECTION_STR = _db_connection_str_from_env()
    DISCORD_WEBHOOK_URL = os.environ.get("DISCORD_WEBHOOK_URL")
    HIDE_POSITIONS = _env_bool("HIDE_POSITIONS")
    HIDE_TRADES = _env_bool("HIDE_TRADES")
    LIVE_CONFIG = os.environ.get("LIVE_CONFIG")
    LOG_BACKTEST_PROGRESS_TO_FILE = os.environ.get("LOG_BACKTEST_PROGRESS_TO_FILE")
    LUMIWEALTH_API_KEY = os.environ.get("LUMIWEALTH_API_KEY")
    MARKET = os.environ.get("MARKET")
    POLYGON_API_KEY = os.environ.get("POLYGON_API_KEY")
    POLYGON_MAX_MEMORY_BYTES = os.environ.get("POLYGON_MAX_MEMORY_BYTES")
    SHOW_INDICATORS = os.environ.get("SHOW_INDICATORS", "True") == "True"
    SHOW_PLOT = os.environ.get("SHOW_PLOT", "True") == "True"
    SHOW_TEARSHEET = os.environ.get("SHOW_TEARSHEET", "True") == "True"
    STRATEGY_NAME = os.environ.get("STRATEGY_NAME")
    THETADATA_CONFIG = {
        "THETADATA_USERNAME": os.environ.get("THETADATA_USERNAME"),
        "THETADATA_PASSWORD": os.environ.get("THETADATA_PASSWORD"),
    }

    def get_default_broker():
        return _credentials().get_default_broker()

    def get_default_data_source():
        return _credentials().get_default_data_source()

else:
    from ..credentials import (
        BACKTESTING_DATA_SOURCE,
        BACKTESTING_END,
        BACKTESTING_SHOW_PROGRESS_BAR,
        BACKTESTING_START,
        DB_CONNECTION_STR,
        DISCORD_WEBHOOK_URL,
        HIDE_POSITIONS,
        HIDE_TRADES,
        LIVE_CONFIG,
        LOG_BACKTEST_PROGRESS_TO_FILE,
        LUMIWEALTH_API_KEY,
        MARKET,
        POLYGON_API_KEY,
        POLYGON_MAX_MEMORY_BYTES,
        SHOW_INDICATORS,
        SHOW_PLOT,
        SHOW_TEARSHEET,
        STRATEGY_NAME,
        THETADATA_CONFIG,
        get_default_broker,
        get_default_data_source,
    )
    from ..credentials import (
        IS_BACKTESTING as IS_BACKTESTING,
    )

mdates = LazyModule("matplotlib.dates")
pd = LazyModule("pandas")
pl = LazyModule("polars")
plt = LazyModule("matplotlib.pyplot")
requests = LazyModule("requests")
datetime = LazyModule("datetime")
ticker = LazyModule("matplotlib.ticker")
Asset = lazy_class("lumibot.entities", "Asset")
CashEvent = lazy_class("lumibot.entities", "CashEvent")
Data = lazy_class("lumibot.entities", "Data")
Order = lazy_class("lumibot.entities", "Order")
Decimal = lazy_class("decimal", "Decimal")
Dict = lazy_typing("Dict")
List = lazy_typing("List")
Union = lazy_typing("Union")
_DEFAULT_QUOTE_ASSET = object()
TYPE_CHECKING = False

# Legacy test/extension patch points. Normal default broker resolution goes
# through credentials getters so strategy imports stay cheap for scheduled runs.
BROKER = None
DATA_SOURCE = None

if TYPE_CHECKING:
    from ..entities import CashEvent, Data


def colored(*args, **kwargs):
    from termcolor import colored as _colored

    return _colored(*args, **kwargs)


def get_logger(*args, **kwargs):
    from lumibot.tools.lumibot_logger import get_logger as _get_logger

    return _get_logger(*args, **kwargs)


def get_strategy_logger(*args, **kwargs):
    from lumibot.tools.lumibot_logger import get_strategy_logger as _get_strategy_logger

    return _get_strategy_logger(*args, **kwargs)


def _default_trader_class():
    trader_cls = globals().get("Trader")
    if trader_cls is not None:
        return trader_cls

    from ..traders import Trader

    return Trader


def _cash_event_class():
    from ..entities import CashEvent

    return CashEvent


def _position_class():
    from ..entities import Position

    return Position


def _random_suffix(length: int = 6) -> str:
    import random
    import string

    return "".join(random.choices(string.ascii_letters + string.digits, k=length))


def _uuid4():
    import uuid

    return uuid.uuid4()


def _format_exc():
    import traceback

    return traceback.format_exc()


_LAZY_ENTITY_EXPORTS = {
    "CashEvent": _cash_event_class,
    "Position": _position_class,
}


def __getattr__(name):
    factory = _LAZY_ENTITY_EXPORTS.get(name)
    if factory is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = factory()
    globals()[name] = value
    return value


# Set the stats table name for when storing stats in a database, defined by db_connection_str
STATS_TABLE_NAME = "strategy_tracker"

_BACKTESTING_CLASS_MODULES = {
    "ProjectXBacktesting": "lumibot.backtesting.projectx_backtesting",
    "KalshiBacktesting": "lumibot.backtesting.kalshi_backtesting",
    "AlpacaBacktesting": "lumibot.backtesting.alpaca_backtesting",
    "BacktestingBroker": "lumibot.backtesting.backtesting_broker",
    "CcxtBacktesting": "lumibot.backtesting.ccxt_backtesting",
    "DataBentoDataBacktesting": "lumibot.backtesting.databento_backtesting",
    "InteractiveBrokersRESTBacktesting": "lumibot.backtesting.interactive_brokers_rest_backtesting",
    "PolymarketBacktesting": "lumibot.backtesting.polymarket_backtesting",
    "PolygonDataBacktesting": "lumibot.backtesting.polygon_backtesting",
    "RoutedBacktestingPandas": "lumibot.backtesting.routed_backtesting",
    "ThetaDataBacktesting": "lumibot.backtesting.thetadata_backtesting",
    "ThetaDataBacktestingPandas": "lumibot.backtesting.thetadata_backtesting_pandas",
    "YahooDataBacktesting": "lumibot.backtesting.yahoo_backtesting",
    "SchwabHistoryBacktesting": "lumibot.backtesting.broker_history_backtesting",
    "TradierHistoryBacktesting": "lumibot.backtesting.broker_history_backtesting",
    "WebullHistoryBacktesting": "lumibot.backtesting.broker_history_backtesting",
}

AlpacaBacktesting = lazy_class("lumibot.backtesting.alpaca_backtesting", "AlpacaBacktesting")
BacktestingBroker = lazy_class("lumibot.backtesting.backtesting_broker", "BacktestingBroker")
CcxtBacktesting = lazy_class("lumibot.backtesting.ccxt_backtesting", "CcxtBacktesting")
DataBentoDataBacktesting = lazy_class("lumibot.backtesting.databento_backtesting", "DataBentoDataBacktesting")
InteractiveBrokersRESTBacktesting = lazy_class(
    "lumibot.backtesting.interactive_brokers_rest_backtesting",
    "InteractiveBrokersRESTBacktesting",
)
PolymarketBacktesting = lazy_class("lumibot.backtesting.polymarket_backtesting", "PolymarketBacktesting")
PolygonDataBacktesting = lazy_class("lumibot.backtesting.polygon_backtesting", "PolygonDataBacktesting")
RoutedBacktestingPandas = lazy_class("lumibot.backtesting.routed_backtesting", "RoutedBacktestingPandas")
ThetaDataBacktesting = lazy_class("lumibot.backtesting.thetadata_backtesting", "ThetaDataBacktesting")
ThetaDataBacktestingPandas = lazy_class(
    "lumibot.backtesting.thetadata_backtesting_pandas",
    "ThetaDataBacktestingPandas",
)
YahooDataBacktesting = lazy_class("lumibot.backtesting.yahoo_backtesting", "YahooDataBacktesting")
Trader = lazy_class("lumibot.traders", "Trader")


def _get_backtesting_class(name):
    patched = globals().get(name)
    if patched is not None:
        return _resolve_lazy_class(patched)
    module = import_module(_BACKTESTING_CLASS_MODULES[name])
    return getattr(module, name)


def _resolve_lazy_class(value):
    if isinstance(value, LazyClassMeta):
        return value._load()
    return value


def _get_tool_function(name):
    from .. import tools

    return getattr(tools, name)


def _default_pytz():
    from lumibot.constants import LUMIBOT_DEFAULT_PYTZ

    return LUMIBOT_DEFAULT_PYTZ


def cash_flow_adjusted_returns(*args, **kwargs):
    return _get_tool_function("cash_flow_adjusted_returns")(*args, **kwargs)


def coerce_object_columns_to_json_strings(*args, **kwargs):
    from lumibot.tools.parquet_utils import coerce_object_columns_to_json_strings as _impl

    return _impl(*args, **kwargs)


def create_engine(*args, **kwargs):
    from sqlalchemy import create_engine as _create_engine

    return _create_engine(*args, **kwargs)


def _unpriced_lookup_state(strategy):
    """Return (negative cache, simulated datetime) for backtests, else (None, None)."""
    if not bool(getattr(strategy, "is_backtesting", False)):
        return None, None
    when = getattr(getattr(strategy, "broker", None), "datetime", None)
    cache = getattr(strategy, "__dict__", {}).get("_unpriced_lookup_cache")
    if cache is None:
        from lumibot.tools.unpriced_lookups import UnpricedLookupCache

        cache = UnpricedLookupCache()
        try:
            strategy._unpriced_lookup_cache = cache
        except Exception:
            return None, None
    return cache, when


def _record_unpriced_lookup(strategy, cache, when, asset, source, exc):
    """Remember a hard price-lookup failure for this simulated day and report it once."""
    base_asset = asset[0] if isinstance(asset, tuple) else asset
    symbol = getattr(base_asset, "symbol", base_asset)
    if cache.mark_unpriced(asset, when, f"{type(exc).__name__}: {exc}"):
        logger = getattr(strategy, "logger", None)
        if logger is None:
            import logging

            logger = logging.getLogger(__name__)
        logger.warning(
            "Backtest has no usable price for %s from %s at %s (%s: %s). Valuing it from its last real "
            "mark or fill price and skipping this lookup until the next simulated day.",
            symbol,
            type(source).__name__,
            when,
            type(exc).__name__,
            exc,
        )


def create_tearsheet(*args, **kwargs):
    return _get_tool_function("create_tearsheet")(*args, **kwargs)


def cumulative_to_period_flows(*args, **kwargs):
    return _get_tool_function("cumulative_to_period_flows")(*args, **kwargs)


def day_deduplicate(*args, **kwargs):
    return _get_tool_function("day_deduplicate")(*args, **kwargs)


def get_symbol_returns(*args, **kwargs):
    return _get_tool_function("get_symbol_returns")(*args, **kwargs)


def inspect(*args, **kwargs):
    from sqlalchemy import inspect as _inspect

    return _inspect(*args, **kwargs)


def is_parquet_required(*args, **kwargs):
    from lumibot.tools.parquet_utils import is_parquet_required as _impl

    return _impl(*args, **kwargs)


def plot_indicators(*args, **kwargs):
    return _get_tool_function("plot_indicators")(*args, **kwargs)


def plot_returns(*args, **kwargs):
    return _get_tool_function("plot_returns")(*args, **kwargs)


def stats_summary(*args, **kwargs):
    return _get_tool_function("stats_summary")(*args, **kwargs)


def text(*args, **kwargs):
    from sqlalchemy import text as _text

    return _text(*args, **kwargs)


def to_datetime_aware(*args, **kwargs):
    return _get_tool_function("to_datetime_aware")(*args, **kwargs)


def write_parquet_with_logging(*args, **kwargs):
    from lumibot.tools.parquet_utils import write_parquet_with_logging as _impl

    return _impl(*args, **kwargs)


class _LazyStrategyComponent:
    __slots__ = ("_factory", "_instance")

    def __init__(self, factory):
        object.__setattr__(self, "_factory", factory)
        object.__setattr__(self, "_instance", None)

    def _load(self):
        instance = object.__getattribute__(self, "_instance")
        if instance is None:
            instance = object.__getattribute__(self, "_factory")()
            object.__setattr__(self, "_instance", instance)
        return instance

    def __getattr__(self, name):
        return getattr(self._load(), name)

    def __setattr__(self, name, value):
        if name in {"_factory", "_instance"}:
            object.__setattr__(self, name, value)
            return
        setattr(self._load(), name, value)

    def __delattr__(self, name):
        if name in {"_factory", "_instance"}:
            object.__delattr__(self, name)
            return
        delattr(self._load(), name)

    def __getitem__(self, key):
        return self._load()[key]

    def __setitem__(self, key, value):
        self._load()[key] = value

    def __contains__(self, item):
        return item in self._load()

    def __iter__(self):
        return iter(self._load())

    def __len__(self):
        return len(self._load())

    def __bool__(self):
        return bool(self._load())

    def __dir__(self):
        return dir(self._load())

    def __repr__(self):
        instance = object.__getattribute__(self, "_instance")
        if instance is None:
            return "<lazy strategy component>"
        return repr(instance)


def _lazy_strategy_component(module_name, class_name, strategy):
    return _LazyStrategyComponent(lambda: getattr(import_module(module_name), class_name)(strategy))


_SAFE_JSON_ENCODER_CLASS = None


def _json_module():
    import json

    return json


def _json_dumps(*args, **kwargs):
    return _json_module().dumps(*args, **kwargs)


def _json_loads(*args, **kwargs):
    return _json_module().loads(*args, **kwargs)


def _get_strategy_parameters():
    if not _DEFER_CREDENTIALS_ON_IMPORT:
        return getattr(_credentials(), "STRATEGY_PARAMETERS", None)

    raw = os.environ.get("LUMIBOT_STRATEGY_PARAMETERS")
    if raw is None:
        raw = os.environ.get("BACKTESTING_PARAMETERS")
    if raw is None:
        return None
    raw = raw.strip()
    if not raw or raw.lower() in ("none", "null", "{}"):
        return None
    try:
        parsed = _json_loads(raw)
    except Exception:
        return None
    return parsed if isinstance(parsed, dict) else None


def _safe_json_encoder_class():
    global _SAFE_JSON_ENCODER_CLASS
    if _SAFE_JSON_ENCODER_CLASS is None:
        json = _json_module()

        class _SafeJSONEncoder(json.JSONEncoder):
            """Custom JSON encoder for Lumibot objects."""

            def default(self, obj):
                # Handle objects with to_dict method (Asset, Order, Position etc)
                if hasattr(obj, 'to_dict'):
                    return obj.to_dict()

                # Handle dates and times
                if isinstance(obj, (datetime.date, datetime.datetime)):
                    return obj.isoformat()

                # Handle Decimal
                if isinstance(obj, Decimal):
                    return float(obj)

                # Handle sets
                if isinstance(obj, set):
                    return list(obj)

                return super().default(obj)

        _SafeJSONEncoder.__name__ = "SafeJSONEncoder"
        _SAFE_JSON_ENCODER_CLASS = _SafeJSONEncoder
    return _SAFE_JSON_ENCODER_CLASS


def SafeJSONEncoder(*args, **kwargs):
    return _safe_json_encoder_class()(*args, **kwargs)

class Vars:
    def __init__(self):
        super().__setattr__('_vars_dict', {})

    def __getattr__(self, name):
        try:
            return self._vars_dict[name]
        except KeyError:
            raise AttributeError(f"'Vars' object has no attribute '{name}'")

    def __setattr__(self, name, value):
        self._vars_dict[name] = value

    def set(self, name, value):
        self._vars_dict[name] = value

    def get(self, name, default=None):
        """Gets the value of a variable, returning a default value if it doesn't exist."""
        return self._vars_dict.get(name, default)

    def all(self):
        return self._vars_dict.copy()


class _Strategy:
    @staticmethod
    def _normalize_backtest_datetime(value):
        """Ensure backtest boundary datetimes are timezone-aware.

        Naive datetimes are localized to the LumiBot default timezone; timezone-aware
        inputs are returned unchanged so their original offsets are preserved.
        """
        if value is None:
            return None
        if isinstance(value, datetime.datetime):
            tzinfo = value.tzinfo
            if tzinfo is None or tzinfo.utcoffset(value) is None:
                return to_datetime_aware(value)
            if not hasattr(tzinfo, "zone"):
                return value.astimezone(_default_pytz())
        return value

    @property
    def is_backtesting(self) -> bool:
        """Boolean flag indicating whether the strategy is running in backtesting mode."""
        return getattr(self, "_is_backtesting", False)

    @is_backtesting.setter
    def is_backtesting(self, value: bool) -> None:
        self._is_backtesting = bool(value)

    IS_BACKTESTABLE = True
    _trader = None

    def __init__(
        self,
        broker=None,
        data_source=None,
        minutes_before_closing=1,
        minutes_before_opening=60,
        minutes_after_closing=0,
        sleeptime="1M",
        stats_file=None,
        risk_free_rate=None,
        benchmark_asset: str | Asset | None = "SPY",
        analyze_backtest: bool = True,
        backtesting_start=None,
        backtesting_end=None,
        quote_asset=_DEFAULT_QUOTE_ASSET,
        starting_positions=None,
        filled_order_callback=None,
        name=None,
        budget=None,
        parameters={},
        buy_trading_fees=[],
        sell_trading_fees=[],
        buy_trading_slippages=[],
        sell_trading_slippages=[],
        force_start_immediately=False,
        discord_webhook_url=None,
        account_history_db_connection_str=None,
        db_connection_str=None,
        strategy_id=None,
        discord_account_summary_footer=None,
        should_backup_variables_to_database=True,
        should_send_summary_to_discord=True,
        save_logfile=False,
        lumiwealth_api_key=None,
        include_cash_positions=False,
        synchronize_broker_on_start=True,
        budget_conversion=None,
        order_approval_handler=None,
        **kwargs,
    ):
        """Initializes a Strategy object.

        Parameters
        ----------
        broker : Broker
            The broker to use for the strategy. Required. For backtesting, use the BacktestingBroker class.
        data_source : DataSource
            The data source to use for the strategy. If not specified, uses the broker's default data source.
        minutes_before_closing : int
            The number of minutes before closing that the before_market_closes lifecycle method will be called and the
            strategy will be stopped.
        minutes_before_opening : int
            The number of minutes before opening that the before_market_opens lifecycle method will be called.
        sleeptime : str
            The number of seconds to sleep between the start of each iteration of the strategy (on_trading_iteration).
            For example "1S" for 1 second, "5M" for 5 minutes, "2H" for 2 hours, or "1D" for 1 day.
            Defaults to "1M" (1 minute).
        stats_file : str
            The file name to save the stats to.
        risk_free_rate : float
            The risk-free rate to use for calculating the Sharpe ratio.
        benchmark_asset : Asset or str or None
            The asset to use as the benchmark for the strategy. Defaults to "SPY". Strings are converted to
            Asset objects with an asset_type="stock". None, means don't benchmark the strategy.
        analyze_backtest: bool
            Run the backtest_analysis function at the end.
        backtesting_start : datetime.datetime
            The date and time to start backtesting from. Required for backtesting.
        backtesting_end : datetime.datetime
            The date and time to end backtesting. Required for backtesting.
        pandas_data : pd.DataFrame
            The pandas dataframe to use for backtesting. Required if using the PandasDataBacktesting data source.
        quote_asset : Asset
            The asset to use as the quote asset. Defaults to a USD forex Asset object.
        starting_positions : dict
            A dictionary of starting positions to use for backtesting. The keys are the symbols of the assets and the
            values are the quantities of the assets to start with.
        filled_order_callback : function
            A function to call when an order is filled. The function should take two parameters: the strategy object
            and the order object.
        name : str
            The name of the strategy. Defaults to the name of the class.
        budget : float
            The starting budget to use for backtesting. Defaults to $100,000.
        parameters : dict
            A dictionary of parameters to use for the strategy, this will override parameters set in the strategy
            class. The keys are the names of the parameters and the values are the values of the parameters.
            Defaults to an empty dictionary.
        buy_trading_fees : list
            A list of TradingFee objects to use for buying assets. Defaults to an empty list.
        sell_trading_fees : list
            A list of TradingFee objects to use for selling assets. Defaults to an empty list.
        buy_trading_slippages : list
            A list of TradingSlippage objects to use for buy fills in backtesting. Defaults to empty list.
        sell_trading_slippages : list
            A list of TradingSlippage objects to use for sell fills in backtesting. Defaults to empty list.
        force_start_immidiately : bool
            If True, the strategy will start immediately. If False, the strategy will wait until the market opens
            to start. Defaults to True.
        discord_webhook_url : str
            The discord webhook url to use for sending alerts from the strategy. You can send alerts to a discord
            channel by setting broadcast=True in the log_message method. The strategy will also by default send
            and account summary to the discord channel at the end of each day (db_connection_str
            must be set for this to work). Defaults to None (no discord alerts).
            For instructions on how to create a discord webhook url, see this link:
            https://support.discord.com/hc/en-us/articles/228383668-Intro-to-Webhooks
        synchronize_broker_on_start : bool
            If True, live strategies fetch balances and positions during construction. Keep this
            enabled for normal trading strategies. Short-lived, read-only clients that explicitly
            refresh only the data they request can set it to False to avoid redundant broker calls.
        discord_account_summary_footer : str
            The footer to use for the account summary sent to the discord channel if discord_webhook_url is set and the
            db_connection_str is set.
            Defaults to None (no footer).
        db_connection_str : str
            The connection string to use for the account history database. This is used to store the account history
            for the strategy. The account history is sent to the discord channel at the end of each day. The connection
            string should be in the format: "sqlite:///path/to/database.db". The database should have a table named
            "strategy_tracker". If that table does not exist, it will be created. Defaults to None (no account history).
        strategy_id : str
            The id of the strategy that will be used to identify the strategy in the account history database.
            Defaults to None (lumibot will use the name of the strategy as the id).
        should_backup_variables_to_database : bool
            If True, the strategy will backup its variables to the account history database at the end of each day.
            Defaults to True.
        should_send_summary_to_discord : bool
            If True, the strategy will send an account summary to the discord channel at the end of each day.
            Defaults to True.
        save_logfile : bool
            Whether to save the logfile. Defaults to False. If True, the logfile will be saved to the logs directory.
            Turning on this option will slow down the backtest.
        include_cash_positions : bool
            If True, the strategy will include cash positions in the positions list returned by the get_positions
            method. Defaults to False.
        lumiwealth_api_key : str
            The API key to use for the LumiWealth data source. Defaults to None (saving to the cloud is off).
        kwargs : dict
            A dictionary of additional keyword arguments to pass to the strategy.

        """
        # TODO: Break up this function, too long!

        self.buy_trading_fees = buy_trading_fees
        self.sell_trading_fees = sell_trading_fees
        self.buy_trading_slippages = buy_trading_slippages
        self.sell_trading_slippages = sell_trading_slippages
        self.save_logfile = save_logfile
        broker_was_provided = broker is not None
        self.broker = broker

        # initialize cash variables
        self._position_value = None
        self._portfolio_value = None
        self._cash_deposits_total = 0.0
        self._cash_withdrawals_total = 0.0
        self._cash_adjustments_net_total = 0.0
        self._cash_financing_enabled = False
        self._cash_financing_account_mode = "margin"
        self._cash_financing_day_count_basis = 360
        self._cash_financing_missing_rate_policy = "carry_forward"
        self._cash_financing_credit_rate_annual = None
        self._cash_financing_debit_rate_annual = None
        self._cash_financing_last_valid_credit_rate_annual = None
        self._cash_financing_last_valid_debit_rate_annual = None
        self._cash_financing_last_accrual_date = None
        self._cash_financing_credit_total = 0.0
        self._cash_financing_debit_total = 0.0
        self._cash_financing_net_total = 0.0
        self._cash_financing_days_accrued = 0
        self._cash_financing_events = 0
        self._cash_financing_last_credit_rate_used = None
        self._cash_financing_last_debit_rate_used = None
        self._cash_event_initial_history_loaded = False
        self._cash_event_poll_lookback_days = 7
        self._cash_event_initial_poll_lookback_days = None
        self._cash_event_poll_interval_seconds = 300
        self._cash_event_cloud_emit_limit = 50
        self._cash_event_fetch_limit = 100
        self._cash_event_initial_fetch_limit = 5000
        self._cash_event_dedupe_capacity = 1000
        self._cash_event_last_poll_at = None
        self._cash_event_pending_for_cloud = []
        self._cash_event_sent_ids = set()
        self._cash_event_sent_id_order = deque()

        # Only log one message about cloud API key being missing
        self._logged_missing_lumiwealth_api_key = False

        if name is not None:
            self._name = name

        elif STRATEGY_NAME is not None:
            self._name = STRATEGY_NAME

        else:
            self._name = self.__class__.__name__

        # Create an adapter with 'strategy_name' set to the instance's name
        if not hasattr(self, "logger") or self.logger is None:
            self.logger = LazyStrategyLogger(__name__, self._name)

        # Don't set log level here - let the logger hierarchy and quiet logs setting handle it
        # The StrategyLoggerAdapter will check BACKTESTING_QUIET_LOGS in its methods

        # Track which assets we've logged "Getting historical prices" for to reduce noise
        self._logged_get_historical_prices_assets = set()

        if self.broker == None:
            self.broker = BROKER if BROKER is not None else get_default_broker()

        # Handle data source initialization
        self._data_source = data_source
        if self._data_source is None:
            # Live DATA_SOURCE overrides should not replace a backtesting broker's
            # concrete data source. Backtests are selected through
            # BACKTESTING_DATA_SOURCE or the explicit datasource_class argument.
            if self.broker is not None and getattr(self.broker, "IS_BACKTESTING_BROKER", False):
                self._data_source = None
            elif DATA_SOURCE is not None:
                self._data_source = DATA_SOURCE
            elif not (_DEFER_CREDENTIALS_ON_IMPORT and broker_was_provided and not os.environ.get("DATA_SOURCE")):
                self._data_source = get_default_data_source()

        # If we have a custom data source, attach it to the broker
        if self._data_source is not None and self.broker is not None:
            # Store the original data source for reference
            self._original_broker_data_source = self.broker.data_source

            # Set the custom data source
            self.broker.data_source = self._data_source

        self.hide_positions = HIDE_POSITIONS
        self.hide_trades = HIDE_TRADES
        self.include_cash_positions = include_cash_positions

        # If the MARKET env variable is set, use it as the market
        if MARKET:
            # Log the market being used
            colored_message = colored(f"Using market from environment variables: {MARKET}", "green")
            self.logger.info(colored_message)
            self.set_market(MARKET)

        self.live_config = LIVE_CONFIG
        self.discord_webhook_url = discord_webhook_url if discord_webhook_url is not None else DISCORD_WEBHOOK_URL

        if account_history_db_connection_str:
            self.db_connection_str = account_history_db_connection_str
            get_logger(__name__).warning("account_history_db_connection_str is deprecated and will be removed in future versions, please use db_connection_str instead")
        elif db_connection_str:
            self.db_connection_str = db_connection_str
        else:
            self.db_connection_str = DB_CONNECTION_STR if DB_CONNECTION_STR else None

        self.discord_account_summary_footer = discord_account_summary_footer
        self.backup_table_name="vars_backup"

        # Set the LumiWealth API key
        if lumiwealth_api_key:
            self.lumiwealth_api_key = lumiwealth_api_key
        else:
            self.lumiwealth_api_key = LUMIWEALTH_API_KEY

        if strategy_id is None:
            self.strategy_id = self._name
        else:
            self.strategy_id = strategy_id

        # Check if self.broker is set before accessing its attributes
        if self.broker is None:
            error_message = (
                "No broker is set. This typically happens when:\n"
                "1. IS_BACKTESTING is not set to 'true' (so it defaults to live trading)\n"
                "2. No broker credentials are configured in your environment variables\n\n"
                "To fix this, you need to:\n"
                "1. Create a .env file in your project root directory\n"
                "2. Set IS_BACKTESTING=true for backtesting, OR\n"
                "3. Configure a broker by setting the appropriate environment variables\n\n"
                "For example, add to your .env file:\n"
                "IS_BACKTESTING=true\n"
                "BACKTESTING_START=2023-01-01\n"
                "BACKTESTING_END=2023-12-31\n\n"
                "OR for live trading, set broker credentials like:\n"
                "ALPACA_API_KEY=your_api_key\n"
                "ALPACA_API_SECRET=your_api_secret\n"
                "ALPACA_IS_PAPER=true\n\n"
                "For more information, see: https://lumibot.lumiwealth.com/deployment.html#secrets-configuration"
            )
            from lumibot.components.agents import botspot_hint

            _tip = botspot_hint.no_broker_tip_line()
            if _tip:
                error_message = f"{error_message}\n\n{_tip}"
            self.logger.error(colored(error_message, "red"))
            raise ValueError(error_message)

        if quote_asset is _DEFAULT_QUOTE_ASSET:
            if self.broker.name == "metamask" and getattr(self.broker, "mode", "perp") == "perp":
                quote_asset = Asset("USDC", Asset.AssetType.CRYPTO)
            else:
                quote_asset = Asset(symbol="USD", asset_type="forex")

        self._quote_asset = quote_asset if self.broker.name != "bitunix" else Asset("USDT", Asset.AssetType.CRYPTO)

        # Check if the quote_assets exists on the broker
        if not hasattr(self.broker, "quote_assets"):
            self.broker.quote_assets = set()

        self.broker.quote_assets.add(self._quote_asset)

        # Setting the broker object
        if self.broker == None:
            self.is_backtesting = True
        else:
            self.is_backtesting = self.broker.IS_BACKTESTING_BROKER

        self._benchmark_asset = benchmark_asset
        self._analyze_backtest = analyze_backtest

        # Get the backtesting start and end dates from the broker data source if we are backtesting
        if self.is_backtesting:
            if self.broker.data_source.datetime_start is not None and self.broker.data_source.datetime_end is not None:
                self._backtesting_start = self.broker.data_source.datetime_start
                self._backtesting_end = self.broker.data_source.datetime_end

        # Force start immediately if we are backtesting
        self.force_start_immediately = force_start_immediately
        # Optional live-only order approval hook (never invoked in backtesting)
        self.order_approval_handler = order_approval_handler

        # Initialize the chart markers list
        self._chart_markers_list = []

        # Initialize the chart lines list
        self._chart_lines_list = []

        # Initialize the chart OHLC list
        self._chart_ohlc_list = []

        # Hold the asset objects for strings for stocks only.
        self._asset_mapping = dict()

        # Setting the data provider
        if self.is_backtesting:
            if self.broker.data_source.SOURCE == "PANDAS":
                self.broker.data_source.load_data()

            # Create initial starting positions.
            self.starting_positions = starting_positions
            if self.starting_positions is not None and len(self.starting_positions) > 0:
                for asset, quantity in self.starting_positions.items():
                    position = _position_class()(
                        self._name,
                        asset,
                        Decimal(quantity),
                        orders=None,
                        hold=0,
                        available=Decimal(quantity),
                    )
                    self.broker._filled_positions.append(position)

        # Set the the state of first iteration to True. This will later be updated to False by the strategy executor
        self._first_iteration = True

        # Public Strategy.initial_budget is available in both runtimes. Backtests
        # replace this with configured starting cash below; live strategies replace
        # it with the first broker-verified account equity snapshot.
        self._initial_budget = None
        self._budget_conversion = None

        # Setting execution parameters
        self._last_on_trading_iteration_datetime = None
        if not self.is_backtesting:
            # Normal live strategies need complete account state before trading. One-shot,
            # read-only clients can opt out and explicitly refresh only their requested data.
            if synchronize_broker_on_start:
                self.update_broker_balances()
                self.broker._set_initial_positions(self)
                self._initial_budget = self._portfolio_value
        else:
            # Determine initial cash ("budget") for backtesting.
            # NOTE: In BotSpot/BotManager runs we often inject settings via environment variables.
            # If BACKTESTING_BUDGET is provided, prefer it (even if strategy code passed an explicit budget)
            # so the starting cash can be controlled per-run without forcing a code change.
            effective_budget = budget
            env_budget_raw = os.environ.get("BACKTESTING_BUDGET")
            if env_budget_raw is not None:
                trimmed = env_budget_raw.strip()
                if trimmed and trimmed.lower() not in ("none", "null"):
                    normalized = (
                        trimmed.replace("$", "")
                        .replace(",", "")
                        .replace("_", "")
                        .strip()
                    )
                    multiplier = 1.0
                    suffix = normalized[-1:].lower()
                    if suffix in ("k", "m", "b") and len(normalized) > 1:
                        normalized = normalized[:-1].strip()
                        if suffix == "k":
                            multiplier = 1_000.0
                        elif suffix == "m":
                            multiplier = 1_000_000.0
                        elif suffix == "b":
                            multiplier = 1_000_000_000.0
                    try:
                        parsed = float(normalized) * multiplier
                        if not math.isfinite(parsed) or parsed <= 0:
                            raise ValueError("budget must be a finite positive number")
                        effective_budget = parsed
                        self.logger.info(
                            colored(
                                f"Using BACKTESTING_BUDGET={effective_budget:g} as starting backtest cash",
                                "green",
                            )
                        )
                    except Exception:
                        self.logger.warning(
                            colored(
                                f"Invalid BACKTESTING_BUDGET value: {env_budget_raw!r}. "
                                "Expected a positive number like 500, 5000, 5k, 1_000_000, or $10,000. "
                                "Ignoring and falling back to budget/default.",
                                "yellow",
                            )
                        )

            from lumibot.backtesting.budget import convert_backtest_budget

            effective_budget, self._budget_conversion = convert_backtest_budget(
                effective_budget, self._quote_asset, budget_conversion,
                environment_value=os.environ.get("BACKTESTING_BUDGET_CONVERSION"),
                start=getattr(self.broker.data_source, "datetime_start", None),
            )
            if self._budget_conversion is not None:
                self.logger.info(
                    "Starting backtest cash converted from %s %s to %s %s using a caller-supplied rate",
                    self._budget_conversion["input_amount"], self._budget_conversion["budget_currency"],
                    self._budget_conversion["quote_amount"], self._budget_conversion["quote_currency"],
                )
                relation = self._budget_conversion["time_relation"]
                if relation != "at_start" or self._budget_conversion["source"] is None:
                    self.logger.warning(
                        "Budget conversion is a caller-supplied assumption; date relation=%s, source=%s. "
                        "It is not independently verified as a simulation-start rate.",
                        relation, self._budget_conversion["source"],
                    )

            if effective_budget is None:
                effective_budget = 100000  # Default budget

            self._set_cash_position(effective_budget)
            self._initial_budget = effective_budget # Store the budget used

            # ## TODO: Should all this just use _update_portfolio_value()?
            # ## START
            # Portfolio value should start with the cash set by the budget
            self._portfolio_value = self.cash # Calls property, should reflect effective_budget now

            store_assets = list(self.broker.data_source._data_store.keys())
            if len(store_assets) > 0:
                positions_value = 0
                for position in self.get_positions():
                    price = None
                    if position.asset == self._quote_asset:
                        # Don't include the quote asset since it's already included with cash
                        price = 0
                    else:
                        price = self.get_last_price(position.asset, quote=self._quote_asset)
                    value = float(position.quantity) * price
                    positions_value += value

                self._portfolio_value = self._portfolio_value + positions_value

            else:
                self._position_value = 0

            # END
            ##############################################

        self._minutes_before_closing = minutes_before_closing
        self._minutes_before_opening = minutes_before_opening
        self._minutes_after_closing = minutes_after_closing
        self._sleeptime = sleeptime
        self._risk_free_rate = risk_free_rate

        if self._should_defer_executor_build():
            self._executor_instance = None
        else:
            self._executor_instance = self._build_executor()

        # Stats related variables
        self._stats_file = stats_file
        self._stats = None
        self._stats_list = []
        self._stats_dirty = False
        self._analysis = {}

        # Variable backup related variables
        self.should_backup_variables_to_database = should_backup_variables_to_database
        self.should_send_summary_to_discord = should_send_summary_to_discord
        self._last_backup_state = None
        self._scheduled_state_loaded_once = False
        self._scheduled_state_lock = threading.RLock()
        self.vars = Vars()
        self.agents = _lazy_strategy_component("lumibot.components.agents", "AgentManager", self)
        self.indicators = _lazy_strategy_component("lumibot.indicators", "Indicators", self)
        self.fundamentals = _lazy_strategy_component("lumibot.fundamentals", "SECFundamentals", self)
        self.macro = _lazy_strategy_component("lumibot.macro", "FREDMacroData", self)
        self.notifications = _lazy_strategy_component(
            "lumibot.components.notifications",
            "NotificationManager",
            self,
        )
        self.memory = _lazy_strategy_component("lumibot.components.memory", "MemoryStore", self)

        # Storing parameters for the initialize method
        if not hasattr(self, "parameters") or not isinstance(self.parameters, dict) or self.parameters is None:
            self.parameters = {}
        self.parameters = {**self.parameters, **kwargs}
        if parameters is not None and isinstance(self.parameters, dict):
            self.parameters = {**self.parameters, **parameters}

        # Apply one mode-neutral override with highest priority for both
        # backtests and live execution.
        strategy_parameter_overrides = _get_strategy_parameters()
        if strategy_parameter_overrides is not None and isinstance(strategy_parameter_overrides, dict):
            self.parameters = {**self.parameters, **strategy_parameter_overrides}
            self.logger.info(
                colored(
                    f"Applied strategy parameter override keys: {list(strategy_parameter_overrides.keys())}",
                    "green",
                )
            )

        cash_financing_cfg = self.parameters.get("cash_financing")
        if isinstance(cash_financing_cfg, dict):
            self._configure_cash_financing(
                enabled=cash_financing_cfg.get("enabled", True),
                account_mode=cash_financing_cfg.get("account_mode", "margin"),
                day_count_basis=cash_financing_cfg.get("day_count_basis", 360),
                missing_rate_policy=cash_financing_cfg.get("missing_rate_policy", "carry_forward"),
            )
            self._set_cash_financing_rates(
                credit_rate_annual=cash_financing_cfg.get("credit_rate_annual"),
                debit_rate_annual=cash_financing_cfg.get("debit_rate_annual"),
            )

        self._strategy_returns_df = None
        self._benchmark_returns_df = None

        self._filled_order_callback = filled_order_callback

    @property
    def _executor(self):
        executor = getattr(self, "_executor_instance", None)
        if executor is None:
            executor = self._build_executor()
            self._executor_instance = executor
        return executor

    @_executor.setter
    def _executor(self, executor):
        self._executor_instance = executor

    def _apply_pending_backtest_trade_events(self):
        """Apply fills produced inside the current backtest iteration to cash and portfolio value.

        Backtest fills update positions immediately but queue the cash update, which the
        executor otherwise drains only after ``on_trading_iteration`` returns. Without this,
        code that fills an order and then reads cash in the same iteration sees pre-fill cash.
        """
        if not self.is_backtesting:
            return
        executor = getattr(self, "_executor_instance", None)
        if executor is None or not hasattr(executor, "process_queue"):
            return
        executor.process_queue(skip_first_iteration_events=False)
        self._portfolio_value_cache_key = None
        self._portfolio_value_cache_value = None
        self._update_portfolio_value()

    def _build_executor(self):
        from .strategy_executor import StrategyExecutor

        executor = StrategyExecutor(self)
        subscribers = getattr(self.broker, "_subscribers", None)
        try:
            already_subscribed = subscribers is not None and executor in subscribers
        except TypeError:
            already_subscribed = False
        if not already_subscribed:
            self.broker._add_subscriber(executor)
        return executor

    def _should_defer_executor_build(self):
        if not (_DEFER_CREDENTIALS_ON_IMPORT and not self.is_backtesting):
            return False
        if getattr(self.broker, "stream", None) is not None:
            return False
        return getattr(self.broker, "_orders_thread", None) is None

    # =============Internal functions===================
    def _copy_dict(self):
        result = {}
        ignored_fields = ["broker", "data_source", "trading_pairs", "asset_gen"]
        for key in self.__dict__:
            if key[0] != "_" and key not in ignored_fields:
                try:
                    result[key] = self.__dict__[key]
                except KeyError:
                    pass
                    # self.logger.warning(
                    #     "Cannot perform deepcopy on %r" % self.__dict__[key]
                    # )
            elif key in [
                "_name",
                "_initial_budget",
                # "_cash",
                "_portfolio_value",
                "_minutes_before_closing",
                "_minutes_before_opening",
                "_sleeptime",
                "is_backtesting",
            ]:
                result[key[1:]] = self.__dict__[key]

        return result

    def _validate_order(self, order):
        """
        Validates an order to ensure it meets the necessary criteria before submission.

        Parameters:
        order (Order): The order to be validated.

        Returns:
        bool: True if the order is valid, False otherwise.

        Validation checks:
        - The order is not None.
        - The order is an instance of the Order class.
        - The order quantity is not zero.
        """

        # Check if order is None
        if order is None:
            self.logger.error(
                "Cannot submit a None order, please check to make sure that you have actually created an order before submitting."
            )
            return False

        # Check if the order is an Order object
        if not isinstance(order, Order):
            self.logger.error(
                f"Order must be an Order object. You entered {order}."
            )
            return False

        # Check if the order quantity is None
        if order.quantity is None:
            self.logger.error(
                "Order quantity cannot be None. Please provide a valid quantity value."
            )
            return False

        # Currency-sized orders get their asset quantity from the broker.
        if order.quantity == 0 and self.broker.accepts_cash_amount_order(order) is not True:
            self.logger.error(
                f"Order quantity cannot be zero. You entered {order.quantity}."
            )
            return False

        return True

    def _set_cash_position(self, cash: float):
        # Check if cash is in the list of positions yet
        for x in range(len(self.broker._filled_positions.get_list())):
            position = self.broker._filled_positions[x]
            if position is not None and position.asset == self._quote_asset and position.strategy == self._name:
                position.quantity = cash
                self.broker._filled_positions[x] = position
                self._cash_position = position
                return

        # If not in positions, create a new position for cash
        cash_decimal = Decimal(cash)
        available_cash = cash_decimal if self._quote_asset.asset_type == Asset.AssetType.CRYPTO else 0
        position = _position_class()(
            self._name,
            self._quote_asset,
            cash_decimal,
            orders=None,
            hold=0,
            available=available_cash,
        )
        self.broker._filled_positions.append(position)
        self._cash_position = position

    def _get_cash_position(self):
        cash_position = getattr(self, "_cash_position", None)
        if cash_position is not None:
            cp_asset = getattr(cash_position, "asset", None)
            if (
                (cp_asset is self._quote_asset or cp_asset == self._quote_asset)
                and getattr(cash_position, "strategy", None) == self._name
            ):
                return cash_position

        cash_position = self.broker.get_tracked_position(self._name, self._quote_asset)
        self._cash_position = cash_position
        return cash_position

    @staticmethod
    def _coerce_cash_rate(value, field_name):
        if value is None:
            return None
        try:
            rate = float(value)
        except (TypeError, ValueError):
            raise ValueError(f"{field_name} must be a finite non-negative number")
        if not math.isfinite(rate) or rate < 0:
            raise ValueError(f"{field_name} must be a finite non-negative number")
        return rate

    def _configure_cash_financing(
        self,
        *,
        enabled: bool | None = None,
        account_mode: str | None = None,
        day_count_basis: int | None = None,
        missing_rate_policy: str | None = None,
    ) -> None:
        if enabled is not None:
            self._cash_financing_enabled = bool(enabled)

        if account_mode is not None:
            normalized_account_mode = str(account_mode).strip().lower()
            if normalized_account_mode not in {"margin", "cash"}:
                raise ValueError("account_mode must be 'margin' or 'cash'")
            self._cash_financing_account_mode = normalized_account_mode

        if day_count_basis is not None:
            try:
                basis = int(day_count_basis)
            except (TypeError, ValueError):
                raise ValueError("day_count_basis must be a positive integer")
            if basis <= 0:
                raise ValueError("day_count_basis must be a positive integer")
            self._cash_financing_day_count_basis = basis

        if missing_rate_policy is not None:
            normalized_missing_policy = str(missing_rate_policy).strip().lower()
            if normalized_missing_policy not in {"carry_forward", "error"}:
                raise ValueError("missing_rate_policy must be 'carry_forward' or 'error'")
            self._cash_financing_missing_rate_policy = normalized_missing_policy

    def _set_cash_financing_rates(
        self,
        *,
        credit_rate_annual: float | None = None,
        debit_rate_annual: float | None = None,
    ) -> None:
        if credit_rate_annual is not None:
            normalized_credit_rate = self._coerce_cash_rate(credit_rate_annual, "credit_rate_annual")
            self._cash_financing_credit_rate_annual = normalized_credit_rate
            self._cash_financing_last_valid_credit_rate_annual = normalized_credit_rate

        if debit_rate_annual is not None:
            normalized_debit_rate = self._coerce_cash_rate(debit_rate_annual, "debit_rate_annual")
            self._cash_financing_debit_rate_annual = normalized_debit_rate
            self._cash_financing_last_valid_debit_rate_annual = normalized_debit_rate

    def _resolve_cash_financing_rate(self, *, side: str) -> float:
        if side == "credit":
            rate = self._cash_financing_credit_rate_annual
            fallback_rate = self._cash_financing_last_valid_credit_rate_annual
        elif side == "debit":
            rate = self._cash_financing_debit_rate_annual
            fallback_rate = self._cash_financing_last_valid_debit_rate_annual
        else:
            raise ValueError(f"Unknown financing side: {side}")

        if rate is not None:
            return float(rate)

        if self._cash_financing_missing_rate_policy == "carry_forward" and fallback_rate is not None:
            return float(fallback_rate)

        raise ValueError(
            f"Missing {side} financing rate for {self._name}. "
            "Set rates via set_cash_financing_rates()."
        )

    def _apply_cash_adjustment(
        self,
        *,
        delta_cash: float,
        reason: str,
        kind: str,
        allow_negative: bool | None = None,
    ) -> float:
        if not self.is_backtesting:
            raise RuntimeError("Cash adjustments are only supported in backtesting")

        try:
            delta = float(delta_cash)
        except (TypeError, ValueError):
            raise ValueError("delta_cash must be a finite number")

        if not math.isfinite(delta):
            raise ValueError("delta_cash must be a finite number")

        allow_negative_effective = (
            self._cash_financing_account_mode == "margin"
            if allow_negative is None
            else bool(allow_negative)
        )

        current_cash = float(self.cash or 0.0)
        updated_cash = current_cash + delta

        if (not allow_negative_effective) and updated_cash < 0:
            raise ValueError(
                f"Cash adjustment '{reason}' would create negative cash "
                f"({updated_cash:.2f}) while account_mode='cash'"
            )

        self._set_cash_position(updated_cash)

        if kind == "deposit":
            self._cash_deposits_total += abs(delta)
        elif kind == "withdrawal":
            self._cash_withdrawals_total += abs(delta)

        self._cash_adjustments_net_total += delta
        self._record_backtest_cash_event(
            event_type=kind if kind in {"deposit", "withdrawal", "adjustment"} else "adjustment",
            amount=delta,
            reason=reason,
            description=reason,
            is_external_cash_flow=True,
            raw_type=f"backtest_{kind}",
        )
        return updated_cash

    def _record_backtest_cash_event(
        self,
        *,
        event_type: str,
        amount: float,
        reason: str | None = None,
        description: str | None = None,
        is_external_cash_flow: bool = False,
        raw_type: str | None = None,
        raw_subtype: str | None = None,
    ) -> None:
        if not self.is_backtesting:
            return
        try:
            normalized_amount = float(amount)
        except (TypeError, ValueError):
            return
        if not math.isfinite(normalized_amount) or abs(normalized_amount) < 1e-12:
            return

        current_dt = self.get_datetime()
        if current_dt is None:
            return

        try:
            cash_event = _cash_event_class()(
                broker_name="backtesting",
                event_type=event_type,
                amount=normalized_amount,
                occurred_at=current_dt,
                raw_type=raw_type,
                raw_subtype=raw_subtype,
                description=description or reason,
                is_external_cash_flow=is_external_cash_flow,
            )
        except Exception:
            return

        broker = getattr(self, "broker", None)
        record_cash_event = getattr(broker, "record_cash_event", None)
        if callable(record_cash_event):
            record_cash_event(
                cash_event,
                strategy=getattr(self, "_name", None),
                reason=reason,
                occurred_at=current_dt,
            )

    def _apply_daily_cash_financing_if_needed(self) -> None:
        if not self.is_backtesting or not self._cash_financing_enabled:
            return

        current_dt = self.get_datetime()
        if current_dt is None:
            return
        current_date = current_dt.date() if hasattr(current_dt, "date") else current_dt

        if self._cash_financing_last_accrual_date == current_date:
            return

        if self._cash_financing_last_accrual_date is None:
            days_to_accrue = 1
        else:
            days_delta = (current_date - self._cash_financing_last_accrual_date).days
            if days_delta <= 0:
                return
            days_to_accrue = days_delta

        current_cash = float(self.cash or 0.0)
        if self._cash_financing_account_mode == "cash" and current_cash < 0:
            raise ValueError(
                "Negative cash is not permitted while account_mode='cash'. "
                "Switch to account_mode='margin' or prevent negative balances."
            )

        credit_rate = self._resolve_cash_financing_rate(side="credit")
        debit_rate = self._resolve_cash_financing_rate(side="debit")

        if current_cash >= 0:
            annual_rate = credit_rate
        else:
            annual_rate = debit_rate

        daily_rate = annual_rate / float(self._cash_financing_day_count_basis)
        cash_factor = (1.0 + daily_rate) ** days_to_accrue
        updated_cash = current_cash * cash_factor
        delta_cash = updated_cash - current_cash

        self._set_cash_position(updated_cash)

        if delta_cash >= 0:
            self._cash_financing_credit_total += delta_cash
        else:
            self._cash_financing_debit_total += abs(delta_cash)
        self._cash_financing_net_total += delta_cash
        self._cash_financing_days_accrued += days_to_accrue
        self._cash_financing_events += 1
        self._cash_financing_last_credit_rate_used = credit_rate
        self._cash_financing_last_debit_rate_used = debit_rate
        self._cash_financing_last_accrual_date = current_date

        if abs(delta_cash) >= 1e-12:
            financing_reason = "cash_financing_credit" if delta_cash >= 0 else "cash_financing_debit"
            financing_description = (
                f"Daily cash financing {'credit' if delta_cash >= 0 else 'debit'} "
                f"for {days_to_accrue} day(s)"
            )
            self._record_backtest_cash_event(
                event_type="interest",
                amount=delta_cash,
                reason=financing_reason,
                description=financing_description,
                is_external_cash_flow=False,
                raw_type=financing_reason,
                raw_subtype=f"annual_rate={annual_rate:.12f}",
            )

    def _sanitize_user_asset(self, asset):
        if isinstance(asset, Asset):
            return asset
        elif isinstance(asset, tuple):
            return asset
        elif isinstance(asset, str):
            # Make sure the asset is uppercase for consistency (and because some brokers require it)
            asset = asset.upper()
            cache = getattr(self, "_sanitized_string_asset_cache", None)
            if cache is None:
                cache = {}
                self._sanitized_string_asset_cache = cache
            cached = cache.get(asset)
            if cached is not None:
                return cached
            sanitized = Asset(symbol=asset)
            if len(cache) >= 256:
                cache.clear()
            cache[asset] = sanitized
            return sanitized
        else:
            if self.broker.data_source.SOURCE != "CCXT":
                raise ValueError(f"You must enter a symbol string or an asset object. You " f"entered {asset}")
            else:
                raise ValueError(
                    "You must enter symbol string or an asset object. If you "
                    "getting a quote, you may enter a string like `ETH/BTC` or "
                    "asset objects in a tuple like (Asset(ETH), Asset(BTC))."
                )

    def _log_strat_name(self):
        """Returns the name of the strategy as a string if not default"""
        return f"{self._name} " if self._name is not None else ""

    def update_broker_balances(self, force_update=True):
        """Updates the broker's balances, including cash and portfolio value

        Parameters
        ----------
        force_update : bool, optional
            If True, forces the broker to update the balances immediately.
            If False, the broker will only update the balances if the last
            update was more than 1 minute ago. The default is True.

        Returns
        -------
        bool
            True if the broker's balances were updated, False otherwise
        """
        if self.is_backtesting:
            return True

        if "last_broker_balances_update" not in self.__dict__:
            self.last_broker_balances_update = None

        UPDATE_INTERVAL = 59
        last_update = self.last_broker_balances_update
        now_monotonic = time.monotonic()
        if (
            last_update is None
            or force_update
            or not isinstance(last_update, (int, float))
            or last_update + UPDATE_INTERVAL < now_monotonic
        ):
            try:
                broker_balances = self.broker._get_balances_at_broker(self._quote_asset, self)
            except Exception as e:
                self.logger.info(f"Error getting broker balances: {e}", exc_info=True)
                return False

            if broker_balances is not None:
                cash, position_value, portfolio_value = broker_balances
                if cash is None or position_value is None or portfolio_value is None:
                    self.logger.warning(
                        "Broker returned incomplete balances; leaving cached cash and portfolio values unchanged."
                    )
                    return False

                # Update cash position instead of setting _cash directly
                self._set_cash_position(cash)
                self._position_value = position_value
                self._portfolio_value = portfolio_value

                self.last_broker_balances_update = now_monotonic
                return True

            else:
                self.logger.warning(
                    "Unable to get balances (cash, portfolio value, etc) from broker. "
                    "Please check your broker and your broker configuration."
                )
                return False
        else:
            self.logger.debug("Balances already updated recently. Skipping update.")

    # =============Auto updating functions=============

    @staticmethod
    def _position_fill_price(position):
        """The price this position was opened at, or None: its own average fill price, otherwise
        the newest filled order it holds. Used to value a position no market mark exists for yet."""
        candidates = [getattr(position, "avg_fill_price", None)]
        for order in reversed(getattr(position, "orders", None) or []):
            candidates.append(getattr(order, "avg_fill_price", None))
        for candidate in candidates:
            try:
                value = float(candidate)
            except (TypeError, ValueError):
                continue
            if math.isfinite(value) and value > 0:
                return value
        return None

    def _update_portfolio_value(self):
        """updates self.portfolio_value"""
        # Live runs don't need to recalculate portfolio value here, as the broker sync should handle it
        if not self.is_backtesting:
            return

        filled_positions = getattr(self.broker, "_filled_positions", None)
        filled_positions_revision = getattr(filled_positions, "revision", 0)
        broker_datetime = getattr(self.broker, "datetime", None)
        cache_key = (broker_datetime, filled_positions_revision)
        if getattr(self, "_portfolio_value_cache_key", None) == cache_key:
            return getattr(self, "_portfolio_value_cache_value", self._portfolio_value)

        with self._executor.lock:
            # Initialize last known prices tracker for forward-fill fallback.
            # This is used when OHLC data is missing (common for illiquid options like LEAPS).
            if not hasattr(self, '_last_known_prices'):
                self._last_known_prices = {}

            # Used for traditional brokers, for crypto this could be 0
            portfolio_value = self.cash
            quote_asset = self._quote_asset
            positions = self.broker.get_tracked_positions(self._name)
            if not positions or all(p.asset == quote_asset for p in positions):
                # Fast-path when flat (cash/quote-only): avoid per-minute timezone conversion
                # and option valuation setup when there are no non-quote positions to value.
                self._portfolio_value = portfolio_value
                self._portfolio_value_cache_key = cache_key
                self._portfolio_value_cache_value = portfolio_value
                return portfolio_value

            def _asset_type_key(asset_obj):
                cached_asset_type_key = getattr(asset_obj, "_cached_asset_type_key", None)
                if cached_asset_type_key is not None:
                    return cached_asset_type_key
                raw_asset_type = getattr(asset_obj, "asset_type", "")
                raw_asset_type = getattr(raw_asset_type, "value", raw_asset_type)
                return str(raw_asset_type).lower()

            has_option_positions = any(
                p.asset != quote_asset and _asset_type_key(p.asset) == "option"
                for p in positions
            )
            option_mark_time_local = None
            option_marking_allowed = True
            if has_option_positions:
                # Option quotes are frequently sparse/unreliable outside regular session hours.
                # For backtests, avoid ingesting off-session option marks into portfolio valuation,
                # which can otherwise poison forward-fill with stale placeholder values.
                broker_dt = getattr(self.broker, "datetime", None)
                if isinstance(broker_dt, datetime.datetime):
                    try:
                        if broker_dt.tzinfo is None:
                            option_mark_time_local = _default_pytz().localize(broker_dt)
                        else:
                            option_mark_time_local = broker_dt.astimezone(_default_pytz())
                    except Exception:
                        option_mark_time_local = None

                if option_mark_time_local is not None:
                    t_local = option_mark_time_local.time()
                    option_marking_allowed = (t_local >= datetime.time(9, 30)) and (t_local <= datetime.time(16, 0))
                    if not option_marking_allowed and self.is_backtesting:
                        try:
                            cadence_seconds = self._get_sleeptime_seconds()
                        except Exception:
                            cadence_seconds = None
                        if cadence_seconds is not None and cadence_seconds >= 20 * 3600:
                            # Daily-cadence backtests commonly evaluate at midnight while using
                            # daily/EOD bars. Treat those marks as valid for portfolio valuation;
                            # intraday backtests still reject off-session option marks.
                            option_marking_allowed = True

            data_source = self.broker.data_source
            option_source = self.broker.option_source

            # Set the base currency for crypto valuations.

            prices = {}
            if not hasattr(self, "_forward_fill_warning_cache"):
                # Sessions already reported for last-known valuation marks (one line each).
                self._forward_fill_warning_cache = set()
            carried_marks = []

            # Every option leg is valued for the same moment: a leg with no real price on this
            # bar gets an estimate for now instead of a trade from an earlier bar. See
            # BacktestingBroker.option_marks_for_valuation. Compute estimated marks first so
            # legs that get an estimated mark skip a redundant _get_price_from_source() read.
            estimated_marks = {}
            option_marker = getattr(self.broker, "option_marks_for_valuation", None) if has_option_positions else None
            if callable(option_marker) and option_marking_allowed:
                held_options = []
                seen_opts = set()
                for position in positions:
                    pos_asset = position.asset
                    if pos_asset != quote_asset and isinstance(pos_asset, Asset) and _asset_type_key(pos_asset) == "option":
                        if pos_asset not in seen_opts:
                            seen_opts.add(pos_asset)
                            held_options.append(pos_asset)
                if held_options:
                    try:
                        est = option_marker(held_options, quote_asset)
                    except Exception:
                        self.logger.debug("Option valuation estimates unavailable", exc_info=True)
                        est = None
                    if isinstance(est, dict):
                        estimated_marks = est
                        prices.update(estimated_marks)

            def _futures_valuation_scope(pos, pos_asset, pos_type_key):
                if pos_type_key not in {"future", "cont_future"}:
                    return pos_asset, None, None
                pos_quote = getattr(pos, "quote", None)
                pos_exchange = getattr(pos, "exchange", None)
                q_sym = str(getattr(pos_quote, "symbol", pos_quote) or "").strip().upper() or "USD" if pos_quote is not None else "USD"
                default_exch = getattr(data_source, "exchange", None)
                e_sym = str(pos_exchange if pos_exchange is not None else (default_exch or "")).strip().upper() or "AUTO"
                if q_sym == "USD" and pos_exchange is None:
                    return pos_asset, None, None
                return (pos_asset, q_sym, e_sym), pos_quote, pos_exchange

            for position in positions:
                asset = position.asset
                if asset != quote_asset:
                    asset_is_option = False
                    asset_type_key = _asset_type_key(asset)
                    price_key = asset
                    pos_quote = None
                    pos_exchange = None
                    if asset_type_key in {"crypto", "forex"}:
                        asset = (asset, quote_asset)
                        price_key = asset
                    elif asset_type_key == "option":
                        asset_is_option = True
                        if asset in estimated_marks:
                            continue
                    elif asset_type_key in {"future", "cont_future"}:
                        price_key, pos_quote, pos_exchange = _futures_valuation_scope(position, asset, asset_type_key)

                    if option_source is not None and asset_is_option:
                        source = option_source
                    else:
                        source = data_source
                    if pos_quote is not None or pos_exchange is not None:
                        prices[price_key] = self._get_price_from_source(
                            source, asset, quote=pos_quote, exchange=pos_exchange
                        )
                    else:
                        prices[price_key] = self._get_price_from_source(source, asset)

            for position in positions:
                position_asset = position.asset
                position_asset_type = _asset_type_key(position_asset)
                # Turn the asset into a tuple if it's a crypto asset
                asset = (
                    position_asset
                    if position_asset_type not in {"crypto", "forex"}
                    else (position_asset, quote_asset)
                )
                price_key, _, _ = _futures_valuation_scope(position, asset, position_asset_type)
                quantity = position.quantity
                price = prices.get(price_key)
                is_option_asset = isinstance(asset, Asset) and position_asset_type == "option"

                # If the asset is the quote asset, then we already have included it from cash
                # Eg. if we have a position of USDT and USDT is the quote_asset then we already consider it as cash
                if quote_asset is not None:
                    if isinstance(asset, tuple) and asset == (
                        quote_asset,
                        quote_asset,
                    ):
                        continue
                    elif isinstance(asset, Asset) and asset == quote_asset:
                        continue

                # Normalize "missing" prices to None so forward-fill fallback can apply.
                # Some data sources return 0 or NaN for "no price" (common on non-trading timestamps).
                if price is not None:
                    try:
                        price_float = float(price)
                    except (TypeError, ValueError):
                        price = None
                    else:
                        if (not math.isfinite(price_float)) or price_float == 0:
                            price = None
                        else:
                            price = price_float

                # For backtests, ignore option marks outside regular options hours.
                if self.is_backtesting and is_option_asset and not option_marking_allowed:
                    price = None

                # Track valid prices for forward-fill fallback
                if price is not None:
                    self._last_known_prices[price_key] = price

                if self.is_backtesting and price is None:
                    # A last-known mark may keep the ledger inspectable, but cannot
                    # qualify an unknown current-price gap as complete IBKR data.
                    # Provider adapters already handle verified market closures.
                    position_source = option_source if is_option_asset and option_source is not None else data_source
                    record_missing = getattr(position_source, "record_missing_valuation", None)
                    if quantity != 0 and callable(record_missing) and not (is_option_asset and not option_marking_allowed):
                        record_missing(asset)
                    # Forward-fill fallback: use last known price when current price is unavailable.
                    # This is critical for illiquid options (LEAPS) that may not trade for days.
                    if price_key in self._last_known_prices:
                        # Valuation only: the last real mark seen for this asset. No bar, trade or
                        # fill is created. Reported once per session below, not per contract.
                        price = self._last_known_prices[price_key]
                        base_asset = asset[0] if isinstance(asset, tuple) else asset
                        carried_marks.append(str(base_asset))
                    elif self._position_fill_price(position) is not None:
                        # No market mark has ever been seen for this position (it was just opened,
                        # before its contract printed or outside option marking hours). Its own fill
                        # price is a known price from the moment it was opened, so every leg of a
                        # new multi-leg position is valued from that same moment instead of some
                        # legs being left out. Valuation only: it is not stored as a market mark,
                        # so the first real mark replaces it.
                        price = self._position_fill_price(position)
                    else:
                        # No price history - must skip this position
                        if isinstance(asset, Asset):
                            asset_details = (
                                f"symbol: {asset.symbol}, type: {asset.asset_type}, right: {asset.right}, "
                                f"expiration: {asset.expiration}, strike: {asset.strike}"
                            )
                            self.logger.warning(
                                "Skipping valuation for asset (%s) because no price was available at %s.",
                                asset_details,
                                self.broker.datetime,
                            )
                        elif isinstance(asset, tuple):
                            base_asset = asset[0] if asset else None
                            if isinstance(base_asset, Asset):
                                asset_details = (
                                    f"symbol: {base_asset.symbol}, type: {base_asset.asset_type}, right: {base_asset.right}, "
                                    f"expiration: {base_asset.expiration}, strike: {base_asset.strike}"
                                )
                            else:
                                asset_details = str(asset)
                            self.logger.warning(
                                "Skipping valuation for pair (%s) because no price was available at %s.",
                                asset_details,
                                self.broker.datetime,
                            )
                        continue
                if isinstance(asset, tuple):
                    multiplier = 1
                else:
                    multiplier = asset.multiplier if position_asset_type in {"option", "future", "cont_future"} else 1

                # BACKTESTING ONLY: Special handling for futures portfolio value
                # In backtesting, cash has margin deducted, so we need to add it back
                # In live trading, brokers handle this internally
                if (
                    self.is_backtesting
                    and not isinstance(asset, tuple)
                    and position_asset_type in {"future", "cont_future"}
                ):
                    # Import here to avoid circular dependency
                    from lumibot.backtesting.backtesting_broker import get_futures_margin_requirement

                    # Add margin tied up in position (was deducted from cash)
                    margin_per_contract = get_futures_margin_requirement(asset)
                    total_margin = margin_per_contract * abs(float(quantity))
                    portfolio_value += total_margin

                    # Add unrealized P&L = (current_price - entry_price) × quantity × multiplier
                    entry_price = position.avg_fill_price if (hasattr(position, 'avg_fill_price') and position.avg_fill_price) else price
                    unrealized_pnl = (float(price) - float(entry_price)) * float(quantity) * multiplier
                    portfolio_value += unrealized_pnl
                elif self.is_backtesting and position_asset_type == "crypto_future":
                    portfolio_value += float(self.broker._perpetuals.unrealized(
                        self, position, price, currency=quote_asset.symbol))
                else:
                    # All other cases (stocks, options, crypto, live trading)
                    position_value = float(quantity) * float(price) * multiplier
                    portfolio_value += position_value

            if carried_marks:
                if option_mark_time_local is None:
                    broker_dt = getattr(self.broker, "datetime", None)
                    if isinstance(broker_dt, datetime.datetime):
                        try:
                            if broker_dt.tzinfo is None:
                                option_mark_time_local = _default_pytz().localize(broker_dt)
                            else:
                                option_mark_time_local = broker_dt.astimezone(_default_pytz())
                        except Exception:
                            option_mark_time_local = None
                session = getattr(option_mark_time_local, "date", lambda: None)() if option_mark_time_local else None
                if session not in self._forward_fill_warning_cache:
                    self._forward_fill_warning_cache.add(session)
                    self.logger.warning(
                        "Valuing %d position(s) at their last real mark at %s (no current price; valuation only, "
                        "no trade or bar is created; reported once per session): %s",
                        len(carried_marks), self.broker.datetime, ", ".join(carried_marks[:10]),
                    )

            self._portfolio_value = portfolio_value
            self._portfolio_value_cache_key = cache_key
            self._portfolio_value_cache_value = portfolio_value
        return portfolio_value

    def _get_price_from_source(self, source, asset, quote=None, exchange=None):
        """Return best available price from the provided data source."""
        if source is None:
            return None

        unpriced_asset = asset
        if quote is not None or exchange is not None:
            q_sym = str(getattr(quote, "symbol", quote) or "").strip().upper() or "USD" if quote is not None else "USD"
            e_sym = str(exchange or "").strip().upper() or "AUTO"
            unpriced_asset = (asset, q_sym, e_sym)

        unpriced_cache, unpriced_when = _unpriced_lookup_state(self)
        if unpriced_cache is not None and unpriced_cache.is_unpriced(unpriced_asset, unpriced_when):
            return None

        snapshot_price = None
        timestep_hint = None
        base_asset = asset[0] if isinstance(asset, tuple) else asset
        base_asset_type = getattr(base_asset, "_cached_asset_type_key", None)
        if base_asset_type is None:
            base_asset_type = getattr(base_asset, "asset_type", None)
            base_asset_type = getattr(base_asset_type, "value", base_asset_type)
            base_asset_type = str(base_asset_type).lower()
        is_option_asset = base_asset_type == "option"
        ThetaDataBacktestingPandas = _get_backtesting_class("ThetaDataBacktestingPandas") if self.is_backtesting else None
        is_thetadata_option_backtest = (
            self.is_backtesting
            and is_option_asset
            and isinstance(source, ThetaDataBacktestingPandas)
        )

        def _thetadata_quote_mark(quote_obj):
            if quote_obj is None:
                return None
            bid = getattr(quote_obj, "bid", None)
            ask = getattr(quote_obj, "ask", None)
            price = getattr(quote_obj, "price", None)

            def _coerce(val):
                try:
                    numeric = float(val)
                except (TypeError, ValueError):
                    return None
                if math.isnan(numeric) or numeric <= 0:
                    return None
                return numeric

            bid_val = _coerce(bid)
            ask_val = _coerce(ask)
            if bid_val is not None and ask_val is not None:
                return (bid_val + ask_val) / 2
            if bid_val is not None:
                return bid_val
            if ask_val is not None:
                return ask_val
            return _coerce(price)

        # Determine if this strategy is effectively daily cadence.
        try:
            cadence_seconds = self._get_sleeptime_seconds()
            if cadence_seconds is not None and cadence_seconds >= 20 * 3600:
                timestep_hint = "day"
        except Exception:
            timestep_hint = None

        # ThetaData backtesting: for options, mark-to-market should be quote-driven (NBBO mark) and
        # extremely fast. Calling `get_price_snapshot()` first causes an extra `_update_pandas_data()`
        # pass per asset (and often still falls back to `get_quote()`), which is the dominant cost in
        # long, option-heavy intraday backtests.
        if is_thetadata_option_backtest:
            try:
                get_quote = getattr(source, "get_quote", None)
                if callable(get_quote):
                    quote_asset = getattr(self, "_quote_asset", None)
                    # ThetaData backtesting option MTM should be quote-driven when available.
                    # Prefer the normal quote path first (usually day/EOD for daily cadence),
                    # then fall back to a minimal intraday NBBO snapshot when day/EOD pricing
                    # is missing (ThetaData can return 472/no-data for option EOD history even
                    # when intraday quote history exists).
                    if quote_asset is not None:
                        quote = get_quote(base_asset, quote=quote_asset, timestep=timestep_hint or "minute")
                    else:
                        quote = get_quote(base_asset, timestep=timestep_hint or "minute")
                    quote_mark = _thetadata_quote_mark(quote)
                    day_quote_mark = quote_mark
                    if timestep_hint != "day":
                        if quote_mark is not None:
                            return quote_mark

                    # Daily-cadence fallback: intraday quote snapshots are the most robust source
                    # of option marks. Even when day quotes exist, they can be stale in some
                    # provider/cache states; prefer snapshot mark when available.
                    if timestep_hint == "day":
                        # Only attempt snapshot-only lookup when it's safe to do so.
                        #
                        # Some unit tests (and custom sources) override `get_quote()` at the class
                        # level and treat repeated calls as an error (or always return the same
                        # quote object regardless of timestep). For bound methods, only the real
                        # ThetaDataBacktestingPandas implementation is guaranteed to understand
                        # `snapshot_only`. For non-bound callables (e.g., instance-level stubs used
                        # by tests), allow the fallback.
                        can_try_snapshot = True
                        func = getattr(get_quote, "__func__", None)
                        if func is not None and func is not ThetaDataBacktestingPandas.get_quote:
                            can_try_snapshot = False
                        if can_try_snapshot:
                            quote_kwargs = {"timestep": "minute", "snapshot_only": True}
                            if quote_asset is not None:
                                quote = get_quote(base_asset, quote=quote_asset, **quote_kwargs)
                            else:
                                quote = get_quote(base_asset, **quote_kwargs)
                            quote_mark = _thetadata_quote_mark(quote)
                            if quote_mark is not None:
                                return quote_mark

                        # If snapshot probing failed, avoid forcing day-quote marks for established
                        # positions when we already have a prior valid mark to forward-fill from.
                        # This prevents stale day quotes from creating artificial intraday MTM cliffs.
                        has_last_known_price = False
                        try:
                            has_last_known_price = base_asset in getattr(self, "_last_known_prices", {})
                        except Exception:
                            has_last_known_price = False

                        if has_last_known_price:
                            return None
                        if day_quote_mark is not None:
                            return day_quote_mark
            except Exception as e:
                self.logger.debug("ThetaData quote-mark lookup failed for %s: %s", base_asset, e)
            return None

        if hasattr(source, "get_price_snapshot"):
            try:
                snap_kwargs = {}
                if timestep_hint:
                    snap_kwargs["timestep"] = timestep_hint
                if quote is not None:
                    snap_kwargs["quote"] = quote
                if exchange is not None:
                    snap_kwargs["exchange"] = exchange
                if snap_kwargs:
                    try:
                        snapshot = source.get_price_snapshot(asset, **snap_kwargs)
                    except TypeError:
                        if timestep_hint:
                            snapshot = source.get_price_snapshot(asset, timestep=timestep_hint)
                        else:
                            snapshot = source.get_price_snapshot(asset)
                else:
                    snapshot = source.get_price_snapshot(asset)
            except Exception:
                self.logger.exception(
                    "Error retrieving price snapshot for %s from %s; falling back to last trade.",
                    asset,
                    type(source).__name__,
                )
            else:
                # ThetaData backtests: options often have no prints, but NBBO quotes exist.
                # Portfolio mark-to-market should use mark (mid) when bid/ask are available.
                if is_thetadata_option_backtest:
                    snapshot_price = self._pick_thetadata_option_mark_price(base_asset, snapshot)
                else:
                    snapshot_price = self._pick_snapshot_price(asset, snapshot)

        if snapshot_price is not None:
            return snapshot_price

        get_last_price = getattr(source, "get_last_price", None)
        if callable(get_last_price):
            try:
                lp_kwargs = {}
                if quote is not None:
                    lp_kwargs["quote"] = quote
                if exchange is not None:
                    lp_kwargs["exchange"] = exchange
                if lp_kwargs:
                    try:
                        price = get_last_price(asset, **lp_kwargs)
                    except TypeError:
                        price = get_last_price(asset)
                else:
                    price = get_last_price(asset)
            except Exception as exc:
                # Backtests only: a held symbol can stop being priceable (delisted, renamed,
                # absent from the provider). Valuation must continue from the last real mark
                # or fill price, and the failing lookup is not repeated until the next day.
                if unpriced_cache is None:
                    raise
                _record_unpriced_lookup(self, unpriced_cache, unpriced_when, unpriced_asset, source, exc)
                return None
            if price is not None:
                return price

        # Quote fallback for options when OHLC is missing.
        # Options often have sparse OHLC data (LEAPS may not trade for days),
        # but bid/ask quotes from market makers are typically available.
        # This calls get_quote() which loads minute-level quote data.
        if hasattr(base_asset, 'asset_type') and base_asset.asset_type == 'option':
            try:
                get_quote = getattr(source, 'get_quote', None)
                if callable(get_quote):
                    quote = get_quote(base_asset, timestep=timestep_hint or "minute")
                    if quote is not None:
                        bid = getattr(quote, 'bid', None)
                        ask = getattr(quote, 'ask', None)
                        try:
                            bid_val = float(bid) if bid is not None else None
                            ask_val = float(ask) if ask is not None else None
                        except (TypeError, ValueError):
                            bid_val = None
                            ask_val = None

                        # IMPORTANT: Treat 0/negative bid/ask as "no actionable quote".
                        # Returning 0 here causes positions to be valued at $0 and breaks
                        # the forward-fill MTM fallback, producing sawtooth equity curves.
                        if bid_val is None or ask_val is None:
                            return None
                        if bid_val <= 0 or ask_val <= 0:
                            return None

                        mid_price = (bid_val + ask_val) / 2
                        if mid_price > 0:
                            self.logger.debug(
                                "Using quote mid-price %.4f for %s (bid=%.4f, ask=%.4f)",
                                mid_price, base_asset, bid_val, ask_val
                            )
                            return mid_price
            except Exception as e:
                self.logger.debug("Quote fallback failed for %s: %s", base_asset, e)

        self.logger.warning(
            "Data source %s for asset %s does not provide get_last_price; returning None.",
            type(source).__name__,
            asset,
        )
        return None

    def _pick_thetadata_option_mark_price(self, option_asset: Asset, snapshot):
        """ThetaData backtests: prefer mark (NBBO mid) for option MTM when available."""
        if not snapshot:
            return None

        def _positive(value):
            value = self._coerce_snapshot_price(value)
            if value is None:
                return None
            try:
                numeric = float(value)
            except (TypeError, ValueError):
                return None
            if math.isnan(numeric) or numeric <= 0:
                return None
            return numeric

        bid = _positive(snapshot.get("bid"))
        ask = _positive(snapshot.get("ask"))
        close = _positive(snapshot.get("close"))

        if bid is not None and ask is not None:
            return (bid + ask) / 2.0
        if bid is not None:
            return bid
        if ask is not None:
            return ask
        if close is not None:
            return close

        expiry = getattr(option_asset, "expiration", None)
        now_dt = getattr(self.broker, "datetime", None)
        if expiry is not None and now_dt is not None:
            try:
                if now_dt.date() >= expiry:
                    return 0.0
            except Exception:
                pass

        return None

    def _pick_snapshot_price(self, asset, snapshot):
        """Decide which figure to use from a Theta snapshot."""
        if not snapshot:
            return None

        close_price = self._coerce_snapshot_price(snapshot.get("close"))
        bid_price = self._coerce_snapshot_price(snapshot.get("bid"))
        ask_price = self._coerce_snapshot_price(snapshot.get("ask"))
        threshold = self._snapshot_stale_threshold_seconds()

        now = self._normalize_snapshot_datetime(getattr(self.broker, "datetime", None))
        if now is None:
            now = self._normalize_snapshot_datetime(datetime.datetime.now(_default_pytz()))

        trade_time = self._normalize_snapshot_datetime(snapshot.get("last_trade_time"))
        bid_time = self._normalize_snapshot_datetime(snapshot.get("last_bid_time"))
        ask_time = self._normalize_snapshot_datetime(snapshot.get("last_ask_time"))

        def _is_fresh(ts):
            if ts is None or now is None:
                return False
            return (now - ts).total_seconds() <= threshold

        if close_price is not None and _is_fresh(trade_time):
            return close_price

        bid_fresh = bid_price is not None and _is_fresh(bid_time)
        ask_fresh = ask_price is not None and _is_fresh(ask_time)

        if bid_fresh and ask_fresh:
            mid_price = (bid_price + ask_price) / 2.0
            self.logger.debug(
                "Using bid/ask mid price for %s because last trade at %s is older than %ss.",
                asset,
                trade_time.isoformat() if trade_time else "unknown",
                threshold,
            )
            return mid_price
        if bid_fresh:
            self.logger.debug(
                "Using bid price for %s because last trade at %s is older than %ss.",
                asset,
                trade_time.isoformat() if trade_time else "unknown",
                threshold,
            )
            return bid_price
        if ask_fresh:
            self.logger.debug(
                "Using ask price for %s because last trade at %s is older than %ss.",
                asset,
                trade_time.isoformat() if trade_time else "unknown",
                threshold,
            )
            return ask_price

        if close_price is not None:
            # Use DEBUG - this is expected behavior in backtesting where historical data
            # may not have fresh bid/ask timestamps. WARNING here creates excessive noise.
            self.logger.debug(
                "Using stale trade price for %s; last trade=%s, last bid=%s, last ask=%s (threshold=%ss).",
                asset,
                trade_time.isoformat() if trade_time else "unknown",
                bid_time.isoformat() if bid_time else "unknown",
                ask_time.isoformat() if ask_time else "unknown",
                threshold,
            )
            return close_price

        return None

    @staticmethod
    def _coerce_snapshot_price(value):
        if value is None:
            return None
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None
        if math.isnan(numeric):
            return None
        return numeric

    def _normalize_snapshot_datetime(self, dt_value):
        if dt_value is None:
            return None
        if isinstance(dt_value, pd.Timestamp):
            dt_value = dt_value.to_pydatetime()
        elif isinstance(dt_value, str):
            try:
                dt_value = pd.to_datetime(dt_value).to_pydatetime()
            except (TypeError, ValueError):
                return None
        if isinstance(dt_value, datetime.datetime):
            if dt_value.tzinfo is None:
                try:
                    return _default_pytz().localize(dt_value)
                except ValueError:
                    return dt_value.replace(tzinfo=_default_pytz())
            return dt_value.astimezone(_default_pytz())
        return None

    @staticmethod
    def _snapshot_stale_threshold_seconds():
        try:
            return int(os.environ.get("THETADATA_MTM_STALE_SECONDS", "120"))
        except (TypeError, ValueError):
            return 120

    @staticmethod
    def _is_buy_side(side):
        if side is None:
            return False
        if isinstance(side, Order.OrderSide):
            normalized = side.value.lower()
        else:
            normalized = str(side).lower()
        return normalized in ("buy", "buy_to_open", "buy_to_cover", "buy_to_close")

    @staticmethod
    def _is_sell_side(side):
        if side is None:
            return False
        if isinstance(side, Order.OrderSide):
            normalized = side.value.lower()
        else:
            normalized = str(side).lower()
        return normalized in ("sell", "sell_short", "sell_to_close", "sell_to_open")

    def _update_cash(self, order_or_side, quantity, price, multiplier):
        """update the self.cash"""
        with self._executor.lock:
            cash_val = self.cash # Calls property
            if cash_val is None: # Handle if property somehow still returns None despite the fix in its getter
                # self.logger.warning("_update_cash: self.cash (property) returned None. Defaulting to 0.0 for calculation.")
                cash_val = 0.0

            current_cash = Decimal(str(cash_val)) # Convert to Decimal robustly

            # Ensure all operands are Decimal for precision
            quantity_dec = Decimal(str(quantity))
            price_dec = Decimal(str(price))
            multiplier_dec = Decimal(str(multiplier))

            order_obj = order_or_side if isinstance(order_or_side, Order) else None
            side = getattr(order_obj, "side", order_or_side)

            is_buy = order_obj.is_buy_order() if order_obj is not None else self._is_buy_side(side)
            is_sell = order_obj.is_sell_order() if order_obj is not None else self._is_sell_side(side)

            if is_buy:
                current_cash -= quantity_dec * price_dec * multiplier_dec
            if is_sell:
                current_cash += quantity_dec * price_dec * multiplier_dec

            self._set_cash_position(float(current_cash)) # _set_cash_position expects float

            # Todo also update the cash asset in positions?

            return self.cash # Return the updated cash by calling the property again

    def _update_cash_with_dividends(self):
        if not self.is_backtesting:
            # Live brokers natively credit cash for dividends into the brokerage account.
            # Skipping simulated dividend lookups avoids an expensive startup historical-prices
            # HTTP storm across all open equity positions before iteration 1 (e.g. Schwab).
            cash_position = self._get_cash_position()
            return (
                float(cash_position.quantity)
                if cash_position is not None and cash_position.quantity is not None
                else 0.0
            )
        current_dt = self.get_datetime()
        current_date = current_dt.date() if hasattr(current_dt, 'date') else current_dt
        if getattr(self, "_dividends_done_date", None) == current_date:
            if hasattr(self, "cash"):
                return self.cash
            cash_position = self._get_cash_position()
            return cash_position.quantity if cash_position is not None else 0.0
        with self._executor.lock:
            # IDEMPOTENCY CHECK: Track which (date, asset) combinations have already had dividends applied.
            # This prevents double/multiple dividend application when this method is called multiple times
            # per day from different locations in strategy_executor.py.
            if not hasattr(self, '_dividends_applied_tracker'):
                self._dividends_applied_tracker = set()

            positions = self.broker.get_tracked_positions(self._name)

            # ENTITLEMENT: only shares held when the day began earn that day's dividend. This runs
            # before every iteration, so a position bought on the ex-date existed by the next one
            # and used to be credited (release gate 2026-09-25: XBI bought 2026-06-22 11:31 on
            # its ex-date got 82 x 0.138). The first call of each date snapshots the holdings.
            if getattr(self, "_dividend_entitlement_date", None) != current_date:
                self._dividend_entitlement_date = current_date
                self._dividend_entitled_quantity = {
                    getattr(p.asset, "symbol", str(p.asset)): p.quantity for p in positions
                }
                self._dividends_checked_today = set()
            entitled_quantity = self._dividend_entitled_quantity
            checked_today = getattr(self, "_dividends_checked_today", None)
            if checked_today is None:
                checked_today = set()
                self._dividends_checked_today = checked_today

            assets = []
            for position in positions:
                if position.asset != self._quote_asset and position.asset.asset_type != "option":
                    sym = getattr(position.asset, "symbol", str(position.asset))
                    if sym in entitled_quantity and sym not in checked_today:
                        assets.append(position.asset)

            # Early return if no unchecked entitled assets - avoid expensive per-minute dividend lookups
            if not assets:
                self._dividends_done_date = current_date
                if hasattr(self, "cash"):
                    return self.cash
                cash_position = self._get_cash_position()
                return cash_position.quantity if cash_position is not None else 0.0

            dividends_per_share = self.get_yesterday_dividends(assets)
            if dividends_per_share is not None:
                data_source = getattr(self.broker, "data_source", None)
                unverified_getter = getattr(data_source, "unverified_dividend_symbols", None)
                unverified_syms = unverified_getter(current_date) if callable(unverified_getter) else ()
                for asset in assets:
                    sym = getattr(asset, "symbol", str(asset))
                    if sym not in unverified_syms:
                        checked_today.add(sym)
                if not unverified_syms:
                    self._dividends_done_date = current_date
            cash_position = self._get_cash_position()
            cash = cash_position.quantity if cash_position is not None else 0.0
            cash_delta = 0.0
            cash_updated = False

            for position in positions:
                asset = position.asset
                quantity = entitled_quantity.get(getattr(asset, "symbol", str(asset)))
                if quantity is None:
                    continue  # opened today: not entitled to today's dividend
                dividend_per_share = 0 if dividends_per_share is None else dividends_per_share.get(asset, 0)

                # Skip if no dividend or already applied for this (date, asset) combination
                if dividend_per_share == 0:
                    continue

                tracker_key = (current_date, getattr(asset, 'symbol', str(asset)))
                if tracker_key in self._dividends_applied_tracker:
                    continue  # Already applied dividend for this asset on this date

                dividend_amount = dividend_per_share * float(quantity)
                cash_delta += dividend_amount
                cash_updated = True
                self._record_backtest_cash_event(
                    event_type="dividend",
                    amount=dividend_amount,
                    reason="dividend",
                    description=(
                        f"{getattr(asset, 'symbol', str(asset))} dividend "
                        f"{float(dividend_per_share):.6f} x {float(quantity):.6f}"
                    ),
                    raw_type="dividend",
                    raw_subtype=getattr(asset, "symbol", None),
                )

                # Mark as applied
                self._dividends_applied_tracker.add(tracker_key)

            if cash_updated:
                updated_cash = cash + cash_delta
                self._set_cash_position(updated_cash)
                return updated_cash

            return cash

    def _update_positions_with_splits(self):
        """Apply raw-price splits and cancel carried orders in backtests only.

        Conservative backtest policy: cancel rather than guess a broker's price,
        quantity or rounding adjustments. This matches IBKR's GTC cancellation
        on forward/reverse splits (interactivebrokers.com/en/trading/ordertypes.php).
        FINRA 5330(b) also requires cancellation for reverse splits; forward-split
        adjustment rules vary by order and venue. Split-adjusted feeds need neither
        position changes nor order cancellation. Fractional holdings remain intact;
        no cash-in-lieu payment is invented without actual settlement information.
        """
        if not self.is_backtesting:
            return 0

        current_dt = self.get_datetime()
        current_date = current_dt.date() if hasattr(current_dt, 'date') else current_dt
        broker = self.broker
        pos_rev = getattr(getattr(broker, "_filled_positions", None), "revision", None)
        ord_revs = (
            getattr(getattr(broker, "_unprocessed_orders", None), "revision", None),
            getattr(getattr(broker, "_new_orders", None), "revision", None),
            getattr(getattr(broker, "_partially_filled_orders", None), "revision", None),
        )
        split_fast_sig = (current_date, pos_rev, ord_revs)
        if getattr(self, "_stock_splits_noop_sig", None) == split_fast_sig:
            return 0

        with self._executor.lock:
            if not hasattr(self, '_stock_splits_applied_tracker'):
                self._stock_splits_applied_tracker = set()

            if getattr(self, "_stock_splits_checked_date", None) != current_date:
                self._stock_splits_checked_date = current_date
                self._stock_splits_checked_today = set()
            splits_checked_today = self._stock_splits_checked_today
            positions = broker.get_tracked_positions(self._name)

            stock_positions = {}
            assets = []
            stock_at = Asset.AssetType.STOCK
            at_cls = Asset.AssetType
            for position in positions:
                asset = position.asset
                if asset is self._quote_asset or asset == self._quote_asset:
                    continue
                asset_type = getattr(asset, "asset_type", "")
                if type(asset_type) is at_cls:
                    if asset_type is not stock_at:
                        continue
                else:
                    asset_type = getattr(asset_type, "value", asset_type)
                    if str(asset_type).lower() != "stock":
                        continue
                if not position.quantity:
                    continue
                stock_positions[asset] = position
                if asset not in splits_checked_today:
                    assets.append(asset)

            carried_orders = {}
            for order in self.broker.get_active_tracked_orders(strategy=self._name):
                asset = order.asset
                asset_type = getattr(asset, "asset_type", "")
                if type(asset_type) is at_cls:
                    if asset_type is not stock_at or asset is self._quote_asset or asset == self._quote_asset:
                        continue
                else:
                    asset_type = getattr(asset_type, "value", asset_type)
                    if asset == self._quote_asset or str(asset_type).lower() != "stock":
                        continue
                created = getattr(order, "_date_created", None)
                # Orders created this session already use the post-split units.
                # An undated legacy order cannot safely retain pre-split prices.
                if created is not None and created.date() >= current_date:
                    continue
                carried_orders.setdefault(asset, []).append(order)
                if asset not in assets and asset not in splits_checked_today:
                    assets.append(asset)

            if not assets:
                self._stock_splits_noop_sig = split_fast_sig
                return 0

            data_source = getattr(getattr(self, "broker", None), "data_source", None)
            get_splits = getattr(data_source, "get_yesterday_stock_splits", None)
            if not callable(get_splits):
                return 0

            try:
                split_ratios = get_splits(assets, quote=self._quote_asset)
            except Exception:
                self.logger.debug("Unable to read stock split ratios for %s", current_date, exc_info=True)
                return 0

            applied = 0
            should_apply_splits = getattr(data_source, "should_apply_stock_splits_to_positions", None)
            for asset in assets:
                position = stock_positions.get(asset)
                if callable(should_apply_splits):
                    try:
                        if not should_apply_splits(asset, quote=self._quote_asset):
                            splits_checked_today.add(asset)
                            continue
                    except Exception:
                        self.logger.debug(
                            "Unable to determine stock split accounting mode for %s on %s",
                            getattr(asset, "symbol", asset),
                            current_date,
                            exc_info=True,
                        )
                        continue

                splits_checked_today.add(asset)
                raw_ratio = 0 if split_ratios is None else split_ratios.get(asset, 0)
                try:
                    split_ratio = float(raw_ratio)
                except (TypeError, ValueError):
                    continue
                if not math.isfinite(split_ratio) or split_ratio <= 0 or abs(split_ratio - 1.0) < 1e-12:
                    continue

                symbol = getattr(asset, 'symbol', str(asset))
                tracker_key = (current_date, symbol, f"{split_ratio:.12g}")
                if tracker_key in self._stock_splits_applied_tracker:
                    continue

                # Use the normal broker cancellation owner so state, events and
                # protective children are updated consistently. Never reprice.
                for order in carried_orders.get(asset, ()):
                    if order.is_active():
                        self.broker.cancel_order(order)
                if position is None:
                    self._stock_splits_applied_tracker.add(tracker_key)
                    continue

                try:
                    old_quantity = getattr(position, "_quantity", Decimal(str(position.quantity)))
                    split_ratio_decimal = Decimal(str(split_ratio))
                    new_quantity = old_quantity * split_ratio_decimal
                except Exception:
                    self.logger.warning(
                        "Skipping %s stock split ratio %.12g on %s because quantity %r could not be adjusted.",
                        symbol,
                        split_ratio,
                        current_date,
                        getattr(position, "quantity", None),
                    )
                    continue

                old_quantity_float = float(old_quantity)
                new_quantity_float = float(new_quantity)
                position.quantity = new_quantity

                avg_fill_price = getattr(position, "avg_fill_price", None)
                if avg_fill_price is not None:
                    try:
                        position.avg_fill_price = float(Decimal(str(avg_fill_price)) / split_ratio_decimal)
                    except Exception:
                        pass

                filled_positions = getattr(self.broker, "_filled_positions", None)
                if hasattr(filled_positions, "revision"):
                    filled_positions.revision += 1
                for cache_name in (
                    "_tracked_position_cache",
                    "_tracked_positions_cache",
                    "_asset_potential_total_cache",
                ):
                    cache = getattr(self.broker, cache_name, None)
                    if hasattr(cache, "clear"):
                        cache.clear()
                self._portfolio_value_cache_key = None
                self._portfolio_value_cache_value = None

                record_event = getattr(self.broker, "record_corporate_action_event", None)
                if callable(record_event):
                    record_event(
                        action_type="stock_split",
                        asset=asset,
                        strategy=getattr(self, "_name", None),
                        ratio=split_ratio,
                        quantity_before=old_quantity_float,
                        quantity_after=new_quantity_float,
                        occurred_at=current_dt,
                        description=(
                            f"{symbol} stock split ratio {split_ratio:.12g}: "
                            f"quantity {old_quantity_float:.12g} -> {new_quantity_float:.12g}"
                        ),
                    )

                self._stock_splits_applied_tracker.add(tracker_key)
                applied += 1
                self.logger.info(
                    "Applied %s stock split ratio %.12g on %s: quantity %.12g -> %.12g",
                    symbol,
                    split_ratio,
                    current_date,
                    old_quantity_float,
                    new_quantity_float,
                )

            return applied

    # =============Stats functions=====================

    def _append_row(self, row):
        self._stats_list.append(row)
        self._stats_dirty = True

    def _format_stats(self):
        if not self._stats_dirty and self._stats is not None:
            return self._stats

        self._stats = pd.DataFrame(self._stats_list)
        if "datetime" in self._stats.columns:
            self._stats = self._stats.set_index("datetime")
            self._stats = self._stats.sort_index(kind="stable")

        cumulative_period_columns = (
            ("cash_deposits_total", "cash_deposits_period"),
            ("cash_withdrawals_total", "cash_withdrawals_period"),
            ("cash_adjustments_net_total", "cash_adjustments_net_period"),
            ("cash_financing_credit_total", "cash_financing_credit_period"),
            ("cash_financing_debit_total", "cash_financing_debit_period"),
            ("cash_financing_net_total", "cash_financing_net_period"),
        )

        for total_col, period_col in cumulative_period_columns:
            if total_col in self._stats.columns:
                self._stats[period_col] = cumulative_to_period_flows(self._stats[total_col])

        if "portfolio_value" in self._stats.columns:
            portfolio_values = self._stats["portfolio_value"]
            portfolio_values_numeric = pd.to_numeric(portfolio_values, errors="coerce")
            external_flow_totals = (
                self._stats["cash_adjustments_net_total"]
                if "cash_adjustments_net_total" in self._stats.columns
                else None
            )
            self._stats["return"] = cash_flow_adjusted_returns(
                portfolio_values,
                external_flow_totals,
            )
            valid_portfolio_values = portfolio_values_numeric.dropna()
            if valid_portfolio_values.empty:
                self._stats["cash_adjusted_portfolio_value"] = pd.NA
                self._stats_dirty = False
                return self._stats
            base_index = portfolio_values_numeric.index[0]
            base_value = portfolio_values_numeric.iloc[0]
            if pd.isna(base_value):
                base_index = valid_portfolio_values.index[0]
                base_value = valid_portfolio_values.iloc[0]
            adjusted_base = float(base_value)
            if external_flow_totals is not None:
                try:
                    base_external_flow = external_flow_totals.loc[base_index]
                except Exception:
                    base_external_flow = external_flow_totals.iloc[0]
                if isinstance(base_external_flow, pd.Series):
                    base_external_flow = base_external_flow.iloc[0] if not base_external_flow.empty else pd.NA
                if pd.notna(base_external_flow):
                    adjusted_base -= float(base_external_flow)
            self._stats["cash_adjusted_portfolio_value"] = (
                (1.0 + self._stats["return"].fillna(0.0)).cumprod() * adjusted_base
            )
        self._stats_dirty = False

        return self._stats

    def _finalize_agent_artifacts(self):
        # Agent detail files are written incrementally during the run; this
        # writes the complete file. Only runs when the strategy used agents, so
        # strategies without agents never import the agent runtime here.
        agents = self.__dict__.get("agents")
        if isinstance(agents, _LazyStrategyComponent):
            agents = object.__getattribute__(agents, "_instance")
        finalize = getattr(agents, "finalize_artifacts", None)
        if callable(finalize):
            try:
                finalize()
            except Exception as exc:
                self.logger.warning(f"Could not finalize agent artifacts: {exc}")

    def _dump_stats(self):
        self._finalize_agent_artifacts()
        # Don't change logger levels - respect the configured quiet logs setting
        if len(self._stats_list) > 0:
            self._format_stats()
            if self._stats_file:
                # Get the directory name from the stats file path
                stats_directory = os.path.dirname(self._stats_file)

                # Check if the directory exists
                if not os.path.exists(stats_directory):
                    os.makedirs(stats_directory)

                self._stats.to_csv(self._stats_file)
                stats_parquet_file = (
                    self._stats_file[:-4] + ".parquet" if self._stats_file.lower().endswith(".csv") else self._stats_file + ".parquet"
                )
                required = bool(self.is_backtesting) and is_parquet_required()
                write_parquet_with_logging(
                    df=self._stats,
                    path=stats_parquet_file,
                    artifact="stats",
                    logger=self.logger,
                    index=True,
                    required=required,
                    compression="zstd",
                    sanitizer=coerce_object_columns_to_json_strings,
                )

            self._strategy_returns_df = day_deduplicate(self._stats)

            self._analysis = stats_summary(self._strategy_returns_df, self.risk_free_rate)
            assumptions = getattr(self.broker, "backtest_assumptions", None)
            if assumptions:
                self._analysis["backtest_assumptions"] = list(assumptions)
            funding_gaps = getattr(self.broker, "perpetual_funding_unavailable", None)
            if funding_gaps:
                self._analysis["perpetual_funding_unavailable"] = list(funding_gaps)
            data_sources = getattr(self.broker, "perpetual_data_sources", None)
            if data_sources:
                self._analysis["perpetual_data_sources"] = dict(data_sources)
            perpetual_events = getattr(self.broker, "perpetual_events", None)
            if perpetual_events:
                self._analysis["perpetual_events"] = [row for row in perpetual_events if row["strategy"] == self._name]

            # Get performance for the benchmark asset
            self._dump_benchmark_stats()


    def _routed_crypto_only_assets(self) -> list:
        """Crypto assets this backtest traded or loaded, or [] when it touched anything else.

        Used to keep a crypto-only backtest's benchmark off the stock data route. Quote
        assets (USD, USDT) are not counted as traded assets.
        """
        seen = []
        try:
            for order in self.broker.get_all_orders() or []:
                if getattr(order, "asset", None) is not None:
                    seen.append(order.asset)
        except Exception:
            pass
        try:
            for key in list(getattr(self.broker.data_source, "_data_store", {}) or {}):
                base = key[0] if isinstance(key, tuple) and key else key
                if isinstance(base, Asset):
                    seen.append(base)
        except Exception:
            pass
        crypto_types = {"crypto", "crypto_future"}
        quote_symbols = {str(getattr(self._quote_asset, "symbol", "") or "").upper()}
        assets = [a for a in seen if str(getattr(a, "symbol", "")).upper() not in quote_symbols]
        if not assets:
            return []
        if any(str(getattr(a, "asset_type", "")).lower() not in crypto_types for a in assets):
            return []
        unique = []
        for a in assets:
            if all(a.symbol != u.symbol for u in unique):
                unique.append(a)
        return unique

    BENCHMARK_WAIT_SECONDS_DEFAULT = 120.0

    @staticmethod
    def _benchmark_wait_seconds() -> float:
        """How long the end of a backtest waits for benchmark data (``LUMIBOT_BENCHMARK_WAIT_SECONDS``)."""
        raw = os.environ.get("LUMIBOT_BENCHMARK_WAIT_SECONDS", "")
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return _Strategy.BENCHMARK_WAIT_SECONDS_DEFAULT
        return value if value > 0 else _Strategy.BENCHMARK_WAIT_SECONDS_DEFAULT

    def _dump_benchmark_stats(self):
        """Read the benchmark comparison line without ever failing or stalling the backtest.

        Why: the strategy's results are complete before this runs; the benchmark is only a
        comparison line. A slow benchmark history read once held a finished backtest for about
        half an hour, and a data source that raised here failed the whole run. The read runs in
        a background thread with a bounded wait. A timeout, an error or an empty answer leaves
        the line empty, logs why and records it in the results as ``benchmark_unavailable``.
        A late answer after the wait is dropped.
        """
        if not self.is_backtesting or not self._benchmark_asset:
            return
        wait = _Strategy._benchmark_wait_seconds()
        state = {"done": False, "error": None, "abandoned": False}

        def _load():
            try:
                _Strategy._load_benchmark_returns(self)
            except Exception as exc:  # noqa: BLE001 - a comparison line never fails a backtest
                state["error"] = exc
            finally:
                if state["abandoned"]:
                    self._benchmark_returns_df = None
                state["done"] = True

        worker = threading.Thread(target=_load, name="lumibot-benchmark", daemon=True)
        worker.start()
        worker.join(wait)

        reason = None
        if not state["done"]:
            state["abandoned"] = True
            reason = f"benchmark data did not arrive within {wait:g} seconds"
        elif state["error"] is not None:
            reason = f"benchmark data could not be read: {state['error']}"
        else:
            frame = self._benchmark_returns_df
            empty = getattr(frame, "is_empty", None)
            if frame is None or (empty() if callable(empty) else bool(getattr(frame, "empty", False))):
                reason = "no benchmark data was returned"
        if reason is None:
            return
        if state["error"] is not None or state["abandoned"]:
            self._benchmark_returns_df = None
        self.logger.warning(
            "Benchmark %s unavailable: %s. The backtest results are complete; the comparison line is left empty.",
            self._benchmark_asset,
            reason,
        )
        analysis = getattr(self, "_analysis", None)
        if isinstance(analysis, dict):
            analysis["benchmark_unavailable"] = {"benchmark": str(self._benchmark_asset), "reason": reason}

    def _load_benchmark_returns(self):
        if self._backtesting_start is not None and self._backtesting_end is not None:
            # Need to adjust the backtesting end date because the data from Yahoo
            # is at the start of the day, so the graph cuts short. This may be needed
            # for other timeframes as well
            backtesting_end_adjusted = self._backtesting_end
            AlpacaBacktesting = _get_backtesting_class("AlpacaBacktesting")
            PolygonDataBacktesting = _get_backtesting_class("PolygonDataBacktesting")
            RoutedBacktestingPandas = _get_backtesting_class("RoutedBacktestingPandas")

            # If we are using the polgon data source, then get the benchmark returns from polygon
            if type(self.broker.data_source) == PolygonDataBacktesting:
                benchmark_asset = self._benchmark_asset
                # If the benchmark asset is a string, then convert it to an Asset object
                if isinstance(benchmark_asset, str):
                    benchmark_asset = Asset(benchmark_asset)

                timestep = "minute"
                # If the strategy sleeptime is in days then use daily data, eg. "1D"
                if "D" in str(self._sleeptime):
                    timestep = "day"

                bars = self.broker.data_source.get_historical_prices_between_dates(
                    benchmark_asset,
                    timestep,
                    start_date=self._backtesting_start,
                    end_date=backtesting_end_adjusted,
                    quote=self._quote_asset,
                )
                df = bars.df

                # Add returns column
                if hasattr(df, 'with_columns'):  # Polars DataFrame
                    df = df.with_columns(pl.col("close").pct_change().alias("return"))
                    # Add the symbol_cumprod column for polars
                    df = df.with_columns((1 + pl.col("return")).cum_prod().alias("symbol_cumprod"))
                else:  # Pandas DataFrame
                    df["return"] = df["close"].pct_change(fill_method=None)
                    # Add the symbol_cumprod column for pandas
                    df["symbol_cumprod"] = (1 + df["return"]).cumprod()

                self._benchmark_returns_df = df

            # For data sources of type CCXT, benchmark_asset gets bechmark_asset from the CCXT backtest data source.
            elif self.broker.data_source.SOURCE.upper() == "CCXT":
                benchmark_asset = self._benchmark_asset
                # If the benchmark asset is a string, then convert it to an Asset object
                if isinstance(benchmark_asset, str):
                    asset_quote = benchmark_asset.split("/")
                    if len(asset_quote) == 2:
                        benchmark_asset = (Asset(symbol=asset_quote[0], asset_type="crypto"),
                                           Asset(symbol=asset_quote[1], asset_type="crypto"))
                    else:
                        benchmark_asset = Asset(symbol=benchmark_asset, asset_type="crypto")

                timestep = "minute"
                # If the strategy sleeptime is in days then use daily data, eg. "1D"
                if "D" in str(self._sleeptime):
                    timestep = "day"

                bars = self.broker.data_source.get_historical_prices_between_dates(
                    benchmark_asset,
                    timestep,
                    start_date=self._backtesting_start,
                    end_date=backtesting_end_adjusted,
                    quote=self._quote_asset,
                )
                df = bars.df

                # Add the symbol_cumprod column
                df["symbol_cumprod"] = (1 + df["return"]).cumprod()

                self._benchmark_returns_df = df

            # IBKR backtests:
            # - For crypto benchmarks, prefer the IBKR data source (Yahoo crypto tickers are inconsistent).
            # - For equity benchmarks (e.g., SPY), prefer Yahoo to avoid IBKR history flakiness impacting
            #   tearsheet generation (benchmark is cosmetic; strategy stats are authoritative).
            elif str(getattr(self.broker.data_source, "SOURCE", "") or "").upper() == "INTERACTIVEBROKERSREST":
                def _fallback_benchmark() -> None:
                    """Avoid benchmark contamination by leaving benchmark empty on fetch failure."""
                    self.logger.warning(
                        "IBKR benchmark bars unavailable; leaving benchmark empty (no strategy-equity fallback)."
                    )
                    self._benchmark_returns_df = None
                    return

                benchmark_asset = self._benchmark_asset
                if isinstance(benchmark_asset, str):
                    parts = [p.strip() for p in benchmark_asset.split("/") if p.strip()]
                    if len(parts) == 2:
                        benchmark_asset = (
                            Asset(symbol=parts[0], asset_type="crypto"),
                            Asset(symbol=parts[1], asset_type="forex"),
                        )
                    else:
                        try:
                            self._benchmark_returns_df = get_symbol_returns(
                                benchmark_asset,
                                self._backtesting_start,
                                backtesting_end_adjusted,
                            )
                        except Exception:
                            _fallback_benchmark()
                        return
                elif isinstance(benchmark_asset, Asset) and str(getattr(benchmark_asset, "asset_type", "")).lower() == "stock":
                    try:
                        self._benchmark_returns_df = get_symbol_returns(
                            benchmark_asset.symbol,
                            self._backtesting_start,
                            backtesting_end_adjusted,
                        )
                    except Exception:
                        _fallback_benchmark()
                    return

                timestep = "minute"
                if "D" in str(self._sleeptime):
                    timestep = "day"

                bars = self.broker.data_source.get_historical_prices_between_dates(
                    benchmark_asset,
                    timestep,
                    start_date=self._backtesting_start,
                    end_date=backtesting_end_adjusted,
                    quote=self._quote_asset,
                )
                if bars is None or getattr(bars, "df", None) is None:
                    self.logger.error(f"Couldn't get benchmark bars from IBKR data source: {benchmark_asset}")
                    _fallback_benchmark()
                    return
                df = bars.df
                if df is None or df.empty or "close" not in df.columns:
                    self.logger.error(f"IBKR benchmark bars empty/invalid: {benchmark_asset}")
                    _fallback_benchmark()
                    return
                df = df.copy()
                df["return"] = df["close"].pct_change(fill_method=None)
                df["symbol_cumprod"] = (1 + df["return"]).cumprod()
                self._benchmark_returns_df = df

            # Router backtests (prod-like Theta+IBKR routing):
            # Prefer the routed data source over Yahoo so benchmarks remain cacheable and don't
            # require external network access (Yahoo can be rate-limited and slow).
            elif RoutedBacktestingPandas is not None and isinstance(self.broker.data_source, RoutedBacktestingPandas):
                def _fallback_benchmark(local_benchmark_asset) -> None:
                    """Fallback for router benchmark failures without using strategy-equity returns.

                    Why:
                    - Router benchmark fetches can fail transiently for symbols like SPY.
                    - Using strategy-equity as a benchmark contaminates tearsheet metrics.
                    - A Yahoo stock benchmark fallback keeps benchmark reporting available while
                      preserving strategy metric integrity.
                    """
                    fallback_symbol = None
                    if isinstance(local_benchmark_asset, str):
                        parts = [p.strip() for p in local_benchmark_asset.split("/") if p.strip()]
                        if len(parts) == 1:
                            fallback_symbol = parts[0]
                    elif (
                        isinstance(local_benchmark_asset, Asset)
                        and str(getattr(local_benchmark_asset, "asset_type", "")).lower() == "stock"
                    ):
                        fallback_symbol = local_benchmark_asset.symbol

                    if fallback_symbol:
                        try:
                            self._benchmark_returns_df = get_symbol_returns(
                                fallback_symbol,
                                self._backtesting_start,
                                backtesting_end_adjusted,
                            )
                            if self._benchmark_returns_df is not None and not self._benchmark_returns_df.empty:
                                self.logger.warning(
                                    "Router benchmark bars unavailable for %s; using Yahoo fallback.",
                                    fallback_symbol,
                                )
                                return
                        except Exception:
                            pass

                    self.logger.warning(
                        "Router benchmark bars unavailable; leaving benchmark empty (no strategy-equity fallback)."
                    )
                    self._benchmark_returns_df = None
                    return

                benchmark_asset = self._benchmark_asset
                crypto_assets = _Strategy._routed_crypto_only_assets(self)
                if isinstance(benchmark_asset, str):
                    parts = [p.strip() for p in benchmark_asset.split("/") if p.strip()]
                    if len(parts) == 2:
                        benchmark_asset = (
                            Asset(symbol=parts[0], asset_type="crypto"),
                            Asset(symbol=parts[1], asset_type="forex"),
                        )
                    else:
                        crypto_match = next(
                            (a for a in crypto_assets if a.symbol.upper() == benchmark_asset.strip().upper()), None
                        )
                        if crypto_match is not None:
                            # A crypto-only backtest naming one of its own coins ("BTC") means that coin,
                            # not a stock with the same ticker.
                            benchmark_asset = Asset(symbol=crypto_match.symbol, asset_type="crypto")
                        else:
                            # Keep behavior consistent with Yahoo benchmarks: use daily series.
                            benchmark_asset = Asset(symbol=benchmark_asset, asset_type="stock")

                if (
                    crypto_assets
                    and isinstance(benchmark_asset, Asset)
                    and str(getattr(benchmark_asset, "asset_type", "")).lower() in {"stock", "index"}
                ):
                    # A crypto-only backtest never fetches its stock benchmark through the stock route
                    # (a broker history line that may be cold or busy). The benchmark is only a
                    # comparison line: read it from the public daily series or leave it empty.
                    self.logger.info(
                        "Crypto-only backtest: reading stock benchmark %s from the public daily series, "
                        "not the stock data route.", benchmark_asset.symbol,
                    )
                    try:
                        self._benchmark_returns_df = get_symbol_returns(
                            benchmark_asset.symbol, self._backtesting_start, backtesting_end_adjusted,
                        )
                    except Exception:
                        self._benchmark_returns_df = None
                    if self._benchmark_returns_df is None or getattr(self._benchmark_returns_df, "empty", True):
                        self.logger.warning(
                            "Benchmark %s unavailable for this crypto-only backtest; leaving benchmark empty.",
                            benchmark_asset.symbol,
                        )
                        self._benchmark_returns_df = None
                    return

                # Use daily bars for benchmark across intraday strategies to keep tearsheet cost bounded.
                timestep = "day"
                benchmark_start = pd.Timestamp(self._backtesting_start).normalize()

                try:
                    bars = self.broker.data_source.get_historical_prices_between_dates(
                        benchmark_asset,
                        timestep,
                        start_date=benchmark_start,
                        end_date=backtesting_end_adjusted,
                        quote=self._quote_asset,
                    )
                except Exception:
                    bars = None

                if bars is None or getattr(bars, "df", None) is None:
                    self.logger.error(f"Couldn't get benchmark bars from Router data source: {benchmark_asset}")
                    _fallback_benchmark(benchmark_asset)
                    return
                df = bars.df
                if df is None or df.empty or "close" not in df.columns:
                    self.logger.error(f"Router benchmark bars empty/invalid: {benchmark_asset}")
                    _fallback_benchmark(benchmark_asset)
                    return
                from lumibot.tools.indicators import benchmark_returns_from_bars

                base_asset = benchmark_asset[0] if isinstance(benchmark_asset, tuple) else benchmark_asset
                asset_type = str(getattr(base_asset, "asset_type", "stock")).lower()
                market = {
                    "crypto": "24/7", "forex": "CME_FX",
                    "future": "us_futures", "cont_future": "us_futures",
                }.get(asset_type, getattr(self.broker, "market", "NYSE"))
                if asset_type in {"stock", "index"} and market in {"24/7", "CME_FX", "us_futures"}:
                    # A non-equity strategy calendar does not change the cash
                    # benchmark's sessions. Preserve configured equity markets.
                    market = "NYSE"
                try:
                    self._benchmark_returns_df = benchmark_returns_from_bars(
                        df, market=market, start_date=self._backtesting_start,
                        end_date=self._backtesting_end,
                    )
                except (TypeError, ValueError, RuntimeError):
                    _fallback_benchmark(benchmark_asset)

            elif type(self.broker.data_source) == AlpacaBacktesting:
                benchmark_asset = self._benchmark_asset
                source_timestep, _ = self.broker.data_source._normalize_timestep_for_source(
                    self.broker.data_source.get_timestep()
                )
                asset_type = str(getattr(benchmark_asset, "asset_type", "stock")).lower()
                market = "24/7" if asset_type == "crypto" else self.broker.data_source.market
                if asset_type != "crypto" and market in ("24/7", "24/5"):
                    market = "NYSE"
                try:
                    df = self.broker.data_source.get_historical_prices_between_dates(
                        base_asset=benchmark_asset,
                        **({"market": market} if source_timestep == "day" else {}),
                    )
                except Exception as exc:  # noqa: BLE001 - a comparison line never fails a backtest
                    # Alpaca has no history for some benchmarks (indexes such as SPX or VIX). The
                    # simulation is already finished: read the public daily series or leave the
                    # benchmark empty, never crash the run over its comparison line.
                    self.logger.warning(
                        "Alpaca has no bars for benchmark %s (%s); reading the public daily series.",
                        getattr(benchmark_asset, "symbol", benchmark_asset), exc,
                    )
                    try:
                        public = get_symbol_returns(
                            getattr(benchmark_asset, "symbol", str(benchmark_asset)),
                            self._backtesting_start, self._backtesting_end,
                        )
                    except Exception:  # noqa: BLE001
                        public = None
                    self._benchmark_returns_df = (
                        None if public is None or getattr(public, "empty", True) else public
                    )
                    return

                if df is None or df.empty:
                    self.logger.error(f"Couldn't get_historical_prices_between_dates: {benchmark_asset}")
                    return
                if source_timestep == "day":
                    from lumibot.tools.helpers import get_trading_days
                    from lumibot.tools.indicators import benchmark_returns_from_bars

                    if asset_type != "crypto":
                        df = df.copy()
                        index = pd.DatetimeIndex(df.index)
                        if index.tz is not None:
                            df.index = index.tz_convert("America/New_York")
                        sessions = get_trading_days(
                            market=market, start_date=pd.Timestamp(df.index.min()).normalize(),
                            end_date=pd.Timestamp(df.index.max()).normalize() + pd.Timedelta(days=1),
                        )
                        df = df.loc[pd.Index(pd.DatetimeIndex(df.index).date).isin(sessions.index.date)]
                    try:
                        self._benchmark_returns_df = benchmark_returns_from_bars(
                            df, market=market, start_date=self._backtesting_start,
                            end_date=self._backtesting_end,
                        )
                    except (TypeError, ValueError, RuntimeError):
                        self.logger.warning(
                            "Alpaca daily benchmark has incomplete or invalid observations; leaving it unavailable."
                        )
                        self._benchmark_returns_df = None
                    return
                df = df.loc[self._backtesting_start:self._backtesting_end].copy()
                if hasattr(df, 'with_columns'):  # Polars DataFrame
                    df = df.with_columns(pl.col("close").pct_change().alias("return"))
                    df = df.with_columns((1 + pl.col("return")).cum_prod().alias("symbol_cumprod"))
                else:  # Pandas DataFrame
                    df["return"] = df["close"].pct_change(fill_method=None)
                    df["symbol_cumprod"] = (1 + df["return"]).cumprod()
                self._benchmark_returns_df = df

            # If we are using any other data source, then get the benchmark returns from yahoo
            else:
                benchmark_asset = self._benchmark_asset

                # If the benchmark asset is a string, then just use the string as the symbol
                if isinstance(benchmark_asset, str):
                    benchmark_symbol = benchmark_asset
                # If the benchmark asset is an Asset object, then use the symbol of the asset
                elif isinstance(benchmark_asset, Asset):
                    benchmark_symbol = benchmark_asset.symbol
                # If the benchmark asset is a tuple, then use the symbols of the assets in the tuple
                elif isinstance(benchmark_asset, tuple):
                    benchmark_symbol = f"{benchmark_asset[0].symbol}/{benchmark_asset[1].symbol}"

                self._benchmark_returns_df = get_symbol_returns(
                    benchmark_symbol,
                    self._backtesting_start,
                    backtesting_end_adjusted,
                )

    def plot_returns_vs_benchmark(
        self,
        plot_file_html="backtest_result.html",
        trades_file=None,
        trades_df=None,
        show_plot=True,
    ):
        if self._strategy_returns_df is None:
            self.logger.warning("Cannot plot returns because the strategy returns are missing")
        elif self._benchmark_returns_df is None:
            self.logger.warning("Cannot plot returns because the benchmark returns are missing")
        else:
            plot_returns(
                self._strategy_returns_df,
                f"{self._log_strat_name()}Strategy",
                self._benchmark_returns_df,
                str(self._benchmark_asset),
                plot_file_html=plot_file_html,
                trades_file=trades_file,
                trades_df=trades_df,
                show_plot=show_plot,
                initial_budget=self._initial_budget,
            )

    @staticmethod
    def _extract_returns_series(frame, returns_col: str = "return", value_col: str | None = None) -> pd.Series:
        """Extract a clean returns series from a strategy/benchmark dataframe."""
        if frame is None or not isinstance(frame, pd.DataFrame) or frame.empty:
            return pd.Series(dtype=float)

        if returns_col in frame.columns:
            series = pd.to_numeric(frame[returns_col], errors="coerce")
        elif value_col and value_col in frame.columns:
            values = pd.to_numeric(frame[value_col], errors="coerce")
            series = values.pct_change(fill_method=None)
        else:
            return pd.Series(dtype=float)

        series = series.dropna()
        if series.empty:
            return pd.Series(dtype=float)

        try:
            idx = pd.to_datetime(series.index)
            if getattr(idx, "tz", None) is not None:
                idx = idx.tz_localize(None)
            series.index = idx
        except Exception:
            pass

        return series

    @staticmethod
    def _build_drawdown_inputs(strategy_returns: pd.Series) -> tuple[pd.Series, pd.DataFrame]:
        """Build drawdown series/details passed to custom tearsheet metric hooks."""
        if strategy_returns is None or strategy_returns.empty:
            return pd.Series(dtype=float), pd.DataFrame()

        growth = (1.0 + strategy_returns.fillna(0.0)).cumprod()
        high_water_mark = growth.cummax()
        drawdown = (growth / high_water_mark) - 1.0
        drawdown.name = "drawdown"

        drawdown_details = pd.DataFrame()
        try:
            from lumibot.tools.report_speedups import wait_for_report_imports

            wait_for_report_imports()
            import quantstats_lumi as _qs

            drawdown_details = _qs.stats.drawdown_details(drawdown)
        except Exception:
            drawdown_details = pd.DataFrame()

        return drawdown, drawdown_details

    def _default_cash_tearsheet_metrics(self) -> dict:
        metrics = {
            "Cash Deposits Total": float(getattr(self, "_cash_deposits_total", 0.0)),
            "Cash Withdrawals Total": float(getattr(self, "_cash_withdrawals_total", 0.0)),
            "Cash Adjustments Net Total": float(getattr(self, "_cash_adjustments_net_total", 0.0)),
            "Cash Financing Credit Total": float(getattr(self, "_cash_financing_credit_total", 0.0)),
            "Cash Financing Debit Total": float(getattr(self, "_cash_financing_debit_total", 0.0)),
            "Cash Financing Net Total": float(getattr(self, "_cash_financing_net_total", 0.0)),
            "Cash Financing Days Accrued": int(getattr(self, "_cash_financing_days_accrued", 0)),
            "Cash Financing Events": int(getattr(self, "_cash_financing_events", 0)),
        }

        has_non_zero_flow = any(
            abs(float(metrics[key])) > 0.0
            for key in (
                "Cash Deposits Total",
                "Cash Withdrawals Total",
                "Cash Adjustments Net Total",
                "Cash Financing Credit Total",
                "Cash Financing Debit Total",
                "Cash Financing Net Total",
            )
        )
        has_financing_config = bool(getattr(self, "_cash_financing_enabled", False))
        has_financing_activity = bool(metrics["Cash Financing Days Accrued"] or metrics["Cash Financing Events"])

        if not (has_non_zero_flow or has_financing_config or has_financing_activity):
            return {}

        return metrics

    def _collect_custom_tearsheet_metrics(self) -> dict:
        """Invoke Strategy.tearsheet_custom_metrics() if implemented."""
        base_metrics = self._default_cash_tearsheet_metrics()
        hook = getattr(self, "tearsheet_custom_metrics", None)
        if not callable(hook):
            return base_metrics
        # The base Strategy hook returns {}. Building its inputs (a deep stats copy, return series
        # and a drawdown-period table) costs seconds on long minute backtests, so skip it unless a
        # strategy overrides the hook. Same result: base_metrics merged with {}.
        hook_function = getattr(type(self), "tearsheet_custom_metrics", None)
        if (
            getattr(hook_function, "__module__", None) == "lumibot.strategies.strategy"
            and getattr(hook_function, "__qualname__", None) == "Strategy.tearsheet_custom_metrics"
        ):
            return base_metrics

        stats_df = self._stats.copy(deep=True) if isinstance(self._stats, pd.DataFrame) else None
        strategy_returns = self._extract_returns_series(
            self._strategy_returns_df,
            returns_col="return",
            value_col="portfolio_value",
        )
        benchmark_returns = self._extract_returns_series(
            self._benchmark_returns_df,
            returns_col="return",
            value_col="symbol_cumprod",
        )
        drawdown, drawdown_details = self._build_drawdown_inputs(strategy_returns)

        try:
            custom_metrics = hook(
                stats_df=stats_df,
                strategy_returns=strategy_returns,
                benchmark_returns=benchmark_returns if not benchmark_returns.empty else None,
                drawdown=drawdown,
                drawdown_details=drawdown_details,
                risk_free_rate=self.risk_free_rate,
            )
        except Exception as exc:
            self.logger.warning("tearsheet_custom_metrics() failed; continuing without custom metrics: %s", exc)
            return base_metrics

        if custom_metrics is None:
            return base_metrics
        if not isinstance(custom_metrics, dict):
            self.logger.warning(
                "tearsheet_custom_metrics() must return a dict, got %s; ignoring custom metrics.",
                type(custom_metrics).__name__,
            )
            return base_metrics

        return {**base_metrics, **custom_metrics}

    def tearsheet(
        self,
        save_tearsheet=True,
        tearsheet_file=None,
        show_tearsheet=True,
        tearsheet_metrics_file=None,
    ):
        if not save_tearsheet and not show_tearsheet:
            return None

        if show_tearsheet:
            save_tearsheet = True

        if self._strategy_returns_df is None:
            self.logger.warning("Cannot create a tearsheet because the strategy returns are missing")
        else:
            # Get the strategy parameters
            strategy_parameters = dict(self.parameters) if isinstance(self.parameters, dict) else {}

            # Remove pandas_data from the strategy parameters if it exists
            if "pandas_data" in strategy_parameters:
                del strategy_parameters["pandas_data"]

            # Always include backtest context in the QuantStats "Parameters Used" table.
            # This keeps reports self-describing (especially important when comparing sources).
            try:
                if self.is_backtesting:
                    strategy_parameters.setdefault(
                        "BACKTESTING_DATA_SOURCE",
                        os.environ.get("BACKTESTING_DATA_SOURCE") or type(self.broker.data_source).__name__,
                    )
                    if getattr(self.broker, "option_source", None) is not None:
                        strategy_parameters.setdefault(
                            "OPTION_DATA_SOURCE",
                            type(self.broker.option_source).__name__,
                        )
            except Exception:
                # Never fail tearsheet generation due to metadata/diagnostics.
                pass

            strat_name = self._name if self._name is not None else "Strategy"

            lumibot_version = None
            backtesting_data_sources = None
            backtest_time_seconds = None

            try:
                if self.is_backtesting:
                    try:
                        import lumibot as _lumibot

                        lumibot_version = getattr(_lumibot, "__version__", None)
                    except Exception:
                        lumibot_version = None

                    try:
                        backtesting_data_sources = (
                            os.environ.get("BACKTESTING_DATA_SOURCES")
                            or os.environ.get("BACKTESTING_DATA_SOURCE")
                            or type(self.broker.data_source).__name__
                        )
                    except Exception:
                        backtesting_data_sources = os.environ.get("BACKTESTING_DATA_SOURCE")

                    backtest_time_seconds = getattr(self, "_backtest_time_seconds", None)
                    if backtest_time_seconds is None:
                        start_ts = getattr(self, "_backtest_time_start_monotonic", None)
                        if start_ts is not None:
                            backtest_time_seconds = time.monotonic() - float(start_ts)
            except Exception:
                pass

            custom_metrics = self._collect_custom_tearsheet_metrics()

            result = create_tearsheet(
                self._strategy_returns_df,
                strat_name,
                tearsheet_file,
                self._benchmark_returns_df,
                self._benchmark_asset,
                show_tearsheet,
                save_tearsheet,
                risk_free_rate=self.risk_free_rate,
                strategy_parameters=strategy_parameters,
                lumibot_version=lumibot_version,
                backtesting_data_sources=backtesting_data_sources,
                backtest_time_seconds=backtest_time_seconds,
                tearsheet_metrics_file=tearsheet_metrics_file,
                custom_metrics=custom_metrics,
            )

            return result

    @classmethod
    def run_backtest(
        self,
        datasource_class=None,
        backtesting_start: datetime = None,
        backtesting_end: datetime = None,
        minutes_before_closing = 5,
        minutes_before_opening = 60,
        sleeptime = 1,
        stats_file = None,
        risk_free_rate = None,
        logfile = None,
        config = None,
        auto_adjust = False,
        name = None,
        budget = None,
        benchmark_asset: str | Asset | None="SPY",
        analyze_backtest: bool = True,
        plot_file_html = None,
        trades_file = None,
        settings_file = None,
        pandas_data: Union[List, Dict[Asset, Data]] = None,
        quote_asset = _DEFAULT_QUOTE_ASSET,
        starting_positions = None,
        show_plot = None,
        tearsheet_file = None,
        tearsheet_metrics_file = None,
        save_tearsheet = True,
        show_tearsheet = None,
        parameters = {},
        buy_trading_fees = [],
        sell_trading_fees = [],
        buy_trading_slippages = [],
        sell_trading_slippages = [],
        polygon_api_key = None,
        use_other_option_source = False,
        thetadata_username = None,
        thetadata_password = None,
        indicators_file = None,
        show_indicators = None,
        save_logfile = False,
        use_quote_data = False,
        show_progress_bar = True,
        quiet_logs = False,
        trader_class = None,
        include_cash_positions=False,
        save_stats_file = True,
        budget_conversion=None,
        **kwargs,
    ):
        """Backtest a strategy.

        Parameters
        ----------
        datasource_class : class, optional
            The datasource class to use. For example, if you want to use the yahoo finance datasource,
            then you would pass YahooDataBacktesting as the datasource_class. When BACKTESTING_DATA_SOURCE
            is configured in the environment, you may leave this as None and let the runtime resolve the
            effective backtesting data source from the environment instead.
        backtesting_start : datetime
            The start date of the backtesting period.
        backtesting_end : datetime
            The end date of the backtesting period.
        minutes_before_closing : int
            The number of minutes before closing that the minutes_before_closing strategy method will be called.
        minutes_before_opening : int
            The number of minutes before opening that the minutes_before_opening strategy method will be called.
        sleeptime : int
            The number of seconds to sleep between each iteration of the backtest.
        stats_file : str
            The file to write the stats to.
        risk_free_rate : float
            The risk-free rate to use.
        logfile : str
            The file to write the log to.
        config : dict
            The config to use to set up the brokers in live trading.
        auto_adjust : bool
            Whether to automatically adjust the strategy.
        name : str
            The name of the strategy.
        budget : float
            The initial budget to use for the backtest.
        budget_conversion : dict, optional
            Explicit starting-capital conversion. Required fields are budget_currency,
            quote_currency (matching quote_asset), and positive finite quote_per_budget.
            The existing budget amount is in budget_currency and is multiplied by that
            caller-supplied rate to initialize quote-wallet cash. Optional as_of, source,
            note and other metadata remain visible in settings.json. No prices are fetched;
            missing, approximate and known later dates are disclosed, not blocked.
            BACKTESTING_BUDGET_CONVERSION JSON replaces this record when configured.
        benchmark_asset : str or Asset or None
            The benchmark asset to use for the backtest to compare to. If it is a string then it will be converted
            to a stock Asset object. If it is None, no benchmarking will occur.
        analyze_backtest: bool = True
            Run the backtest_analysis method on the strategy.
        plot_file_html : str
            The file to write the plot html to.
        trades_file : str
            The file to write the trades to.
        pandas_data : list
            A list of Data objects that are used when the datasource_class object is set to PandasDataBacktesting.
            This contains all the data that will be used in backtesting.
        quote_asset : Asset (crypto)
            An Asset object for the cryptocurrency that will get used
            as a valuation asset for measuring overall porfolio values.
            Usually USDT, USD, USDC.
        starting_positions : dict
            A dictionary of starting positions for each asset. For example,
            if you want to start with $100 of SPY, and $200 of AAPL, then you
            would pass in starting_positions={'SPY': 100, 'AAPL': 200}.
        show_plot : bool
            Whether to show the plot.
        show_tearsheet : bool
            Whether to show the tearsheet.
        save_tearsheet : bool
            Whether to save the tearsheet.
        parameters : dict
            A dictionary of parameters to pass to the strategy. These parameters
            must be set up within the initialize() method.
        buy_trading_fees : list of TradingFee objects
            A list of TradingFee objects to apply to the buy orders during backtests.
        sell_trading_fees : list of TradingFee objects
            A list of TradingFee objects to apply to the sell orders during backtests.
        buy_trading_slippages : list of TradingSlippage objects
            Slippage amounts to apply to buy SMART_LIMIT fills when no per-order slippage is provided.
        sell_trading_slippages : list of TradingSlippage objects
            Slippage amounts to apply to sell SMART_LIMIT fills when no per-order slippage is provided.
        polygon_api_key : str
            The polygon api key to use for polygon data. Only required if you are using PolygonDataBacktesting as
            the datasource_class.
        indicators_file : str
            The file to write the indicators to.
        show_indicators : bool
            Whether to show the indicators plot.
        save_logfile : bool
            Whether to save the logfile. Defaults to False. If True, the logfile will be saved to the logs directory. Turning on this option will slow down the backtest.
        use_quote_data : bool
            Whether to use quote data for the backtest. Defaults to False. If True, the backtest will use quote data for the backtest. (Currently this is specific to ThetaData)
            When set to true this requests Quote data in addition to OHLC which adds time to backtests.
        show_progress_bar : bool
            Whether to show the progress bar during the backtest. Defaults to True.
        quiet_logs : bool
            Whether to quiet the logs during the backtest. Defaults to True.
        trader_class : class
            The class to use for the trader. Defaults to Trader.

        Returns
        -------
        tuple of (dict, Strategy)
            A tuple of the analysis dictionary and the strategy object. The analysis dictionary contains the
            analysis of the strategy returns. The strategy object is the strategy object that was backtested, where 
            you can access the strategy returns and other attributes.

        Examples
        --------

        >>> from datetime import datetime
        >>> from lumibot.backtesting import YahooDataBacktesting
        >>> from lumibot.strategies import Strategy
        >>>
        >>> # A simple strategy that buys AAPL on the first day
        >>> class MyStrategy(Strategy):
        >>>    def on_trading_iteration(self):
        >>>        if self.first_iteration:
        >>>            order = self.create_order("AAPL", quantity=1, side="buy")
        >>>            self.submit_order(order)
        >>>
        >>> # Create a backtest
        >>> backtesting_start = datetime(2018, 1, 1)
        >>> backtesting_end = datetime(2018, 1, 31)
        >>>
        >>> # The benchmark asset to use for the backtest to compare to
        >>> benchmark_asset = Asset(symbol="QQQ", asset_type="stock")
        >>>
        >>> backtest = MyStrategy.backtest(
        >>>     datasource_class=None,
        >>>     backtesting_start=backtesting_start,
        >>>     backtesting_end=backtesting_end,
        >>>     benchmark_asset=benchmark_asset,
        >>> )
        """
        import sys as _sys

        from lumibot.tools import backtest_telemetry

        backtest_telemetry.reset()
        loaded_credentials = _sys.modules.get("lumibot.credentials")
        if loaded_credentials is None and _env_flag_enabled("LUMIBOT_DISABLE_DOTENV"):
            def _parse_env_dt(env_key):
                raw = os.environ.get(env_key)
                if not raw:
                    return None
                try:
                    return datetime.datetime.fromisoformat(raw.strip())
                except Exception:
                    return getattr(_credentials(), env_key, None)

            default_backtesting_start = _parse_env_dt("BACKTESTING_START") if backtesting_start is None else None
            default_backtesting_end = _parse_env_dt("BACKTESTING_END") if backtesting_end is None else None
            default_backtesting_data_source = os.environ.get("BACKTESTING_DATA_SOURCE", "ThetaData")
            default_show_plot = os.environ.get("SHOW_PLOT", "True") == "True"
            default_show_tearsheet = os.environ.get("SHOW_TEARSHEET", "True") == "True"
            default_show_indicators = os.environ.get("SHOW_INDICATORS", "True") == "True"
            default_polygon_api_key = os.environ.get("POLYGON_API_KEY")
            default_thetadata_config = {
                "THETADATA_USERNAME": os.environ.get("THETADATA_USERNAME"),
                "THETADATA_PASSWORD": os.environ.get("THETADATA_PASSWORD"),
            }
            default_show_progress_bar = os.environ.get("BACKTESTING_SHOW_PROGRESS_BAR", "true").lower() == "true"
            default_polygon_max_memory_bytes = os.environ.get("POLYGON_MAX_MEMORY_BYTES")
            default_log_backtest_progress_to_file = os.environ.get("LOG_BACKTEST_PROGRESS_TO_FILE")
        else:
            backtesting_credentials = loaded_credentials if loaded_credentials is not None else _credentials()
            default_backtesting_start = getattr(backtesting_credentials, "BACKTESTING_START", BACKTESTING_START)
            default_backtesting_end = getattr(backtesting_credentials, "BACKTESTING_END", BACKTESTING_END)
            default_backtesting_data_source = getattr(
                backtesting_credentials,
                "BACKTESTING_DATA_SOURCE",
                BACKTESTING_DATA_SOURCE,
            )
            default_show_plot = getattr(backtesting_credentials, "SHOW_PLOT", SHOW_PLOT)
            default_show_tearsheet = getattr(backtesting_credentials, "SHOW_TEARSHEET", SHOW_TEARSHEET)
            default_show_indicators = getattr(backtesting_credentials, "SHOW_INDICATORS", SHOW_INDICATORS)
            default_polygon_api_key = getattr(backtesting_credentials, "POLYGON_API_KEY", POLYGON_API_KEY)
            default_thetadata_config = getattr(backtesting_credentials, "THETADATA_CONFIG", THETADATA_CONFIG)
            default_show_progress_bar = getattr(
                backtesting_credentials,
                "BACKTESTING_SHOW_PROGRESS_BAR",
                BACKTESTING_SHOW_PROGRESS_BAR,
            )
            default_polygon_max_memory_bytes = getattr(
                backtesting_credentials,
                "POLYGON_MAX_MEMORY_BYTES",
                POLYGON_MAX_MEMORY_BYTES,
            )
            default_log_backtest_progress_to_file = getattr(
                backtesting_credentials,
                "LOG_BACKTEST_PROGRESS_TO_FILE",
                LOG_BACKTEST_PROGRESS_TO_FILE,
            )

        if name is None:
            name = self.__name__

        self._name = name
        self._analyze_backtest = analyze_backtest

        from lumibot.tools.report_speedups import clear_report_prewarm_request, request_report_prewarm

        # A request from an earlier backtest that never took a step must not carry over.
        clear_report_prewarm_request()
        if analyze_backtest and save_tearsheet:
            # Import the report stack (QuantStats, scipy, matplotlib) in the background while
            # data loads and the simulation runs, instead of after it. Same modules, same output.
            # It must start here: started later, a short run's report raced the import (4.6.99).
            request_report_prewarm()

        if quote_asset is _DEFAULT_QUOTE_ASSET:
            quote_asset = Asset(symbol="USD", asset_type="forex")

        # Set backtesting_start: priority 1 - passed argument, 2 - BACKTESTING_START env var, 3 - default to 1 year ago
        if backtesting_start is not None:
            pass
        elif default_backtesting_start is not None:
            backtesting_start = default_backtesting_start
        else:
            backtesting_start = datetime.datetime.now() - datetime.timedelta(days=365)
            get_logger(__name__).warning(
            colored(
                "backtesting_start is set to one year ago by default. You can set it to a specific date by passing in the backtesting_start parameter or by setting the BACKTESTING_START environment variable.",
                "yellow"
            )
            )

        # Set backtesting_end: priority 1 - passed argument, 2 - BACKTESTING_END env var, 3 - default to yesterday
        if backtesting_end is not None:
            pass
        elif default_backtesting_end is not None:
            backtesting_end = default_backtesting_end
        else:
            backtesting_end = datetime.datetime.now() - datetime.timedelta(days=1)
            get_logger(__name__).warning(
            colored(
                "backtesting_end is set to the current date by default. You can set it to a specific date by passing in the backtesting_end parameter or by setting the BACKTESTING_END environment variable.",
                "yellow"
            )
            )

        # Create an adapter with 'strategy_name' set to the instance's name
        if not hasattr(self, "logger") or self.logger is None:
            self.logger = LazyStrategyLogger(__name__, self._name)

        if trader_class is None:
            trader_class = _default_trader_class()

        # If show_plot is None, then set it to True
        if show_plot is None:
            show_plot = default_show_plot

        # If show_tearsheet is None, then set it to True
        if show_tearsheet is None:
            show_tearsheet = default_show_tearsheet

        # If show_indicators is None, then set it to True
        if show_indicators is None:
            show_indicators = default_show_indicators

        # Determine whether an environment override exists. When BACKTESTING_DATA_SOURCE
        # is set (and not blank/\"none\"), it should take precedence even if a
        # datasource_class argument was provided.
        env_override_raw = os.environ.get("BACKTESTING_DATA_SOURCE")
        env_override_name = None
        env_override_routing = None

        if env_override_raw is not None:
            trimmed = env_override_raw.strip()
            if trimmed and trimmed.lower() != "none":
                if trimmed.startswith("{") and trimmed.endswith("}"):
                    try:
                        parsed = _json_loads(trimmed)
                    except Exception:
                        parsed = None
                    if isinstance(parsed, dict):
                        env_override_name = "router"
                        env_override_routing = parsed
                        # A map whose default is Alpaca keeps Alpaca as the engine: its option
                        # chains, real-trade option marks and fill rules live in AlpacaBacktesting.
                        # The routed source inherits ThetaData's option chains, so it must not run
                        # these maps. AlpacaBacktesting sends only the other asset types in the map
                        # (an index, for example) to their provider.
                        if str(parsed.get("default") or "").strip().lower() == "alpaca":
                            env_override_name = "alpaca"
                    else:
                        env_override_name = trimmed.lower()
                else:
                    env_override_name = trimmed.lower()
        elif datasource_class is None and default_backtesting_data_source:
            # No override provided and no class in code – fall back to the default
            # configured in credentials (ThetaData unless the project overrides it).
            env_override_name = default_backtesting_data_source.lower()

        if env_override_name is not None:
            datasource_map = {
                "projectx": "ProjectXBacktesting",
                "topstepx": "ProjectXBacktesting",
                "polygon": "PolygonDataBacktesting",
                "thetadata": "ThetaDataBacktesting",
                "yahoo": "YahooDataBacktesting",
                "alpaca": "AlpacaBacktesting",
                # Your own broker connection's daily history (stocks and ETFs).
                "schwab": "SchwabHistoryBacktesting",
                "tradier": "TradierHistoryBacktesting",
                "webull": "WebullHistoryBacktesting",
                "ccxt": "CcxtBacktesting",
                "databento": "DataBentoDataBacktesting",
                "ibkr": "InteractiveBrokersRESTBacktesting",
                "interactivebrokersrest": "InteractiveBrokersRESTBacktesting",
                "interactive_brokers_rest": "InteractiveBrokersRESTBacktesting",
                "polymarket": "PolymarketBacktesting",
                "kalshi": "KalshiBacktesting",
                "polymarket_clob": "PolymarketBacktesting",
                "router": "RoutedBacktestingPandas",
                "thetadata_ibkr": "RoutedBacktestingPandas",
                "theta_ibkr": "RoutedBacktestingPandas",
            }

            if env_override_name not in datasource_map:
                label = env_override_raw or default_backtesting_data_source
                raise ValueError(
                    f"Unknown BACKTESTING_DATA_SOURCE: '{label}'. "
                    f"Valid options: {list(datasource_map.keys())}"
                )

            datasource_class = _get_backtesting_class(datasource_map[env_override_name])

            if env_override_routing is not None:
                if config is None:
                    config = {}
                if isinstance(config, dict):
                    merged = dict(config)
                    merged["backtesting_data_routing"] = env_override_routing
                    config = merged
                else:
                    try:
                        setattr(config, "backtesting_data_routing", env_override_routing)
                    except Exception:
                        pass

            label = env_override_raw or default_backtesting_data_source
            if quiet_logs:
                get_logger(__name__).debug(
                    colored(
                        f"Using BACKTESTING_DATA_SOURCE setting for backtest data: {label}",
                        "green"
                    )
                )
            else:
                get_logger(__name__).info(
                    colored(
                        f"Using BACKTESTING_DATA_SOURCE setting for backtest data: {label}",
                        "green"
                    )
                )
        elif datasource_class is None:
            raise ValueError(
                "No backtesting data source provided. Set BACKTESTING_DATA_SOURCE in the environment "
                "or pass datasource_class when calling backtest()."
            )

        # Make sure polygon_api_key is set if using PolygonDataBacktesting
        polygon_api_key = polygon_api_key if polygon_api_key is not None else default_polygon_api_key
        if getattr(datasource_class, "__name__", None) == 'PolygonDataBacktesting' and polygon_api_key is None:
            raise ValueError(
                "Please set `POLYGON_API_KEY` to your API key from polygon.io as an environment variable if "
                "you are using PolygonDataBacktesting. If you don't have one, you can get a free API key "
                "from https://polygon.io/."
            )

        # Make sure thetadata_username and thetadata_password are set if using ThetaDataBacktesting
        if thetadata_username is None or thetadata_password is None:
            # Try getting the Theta Data credentials from credentials
            thetadata_username = default_thetadata_config.get('THETADATA_USERNAME')
            thetadata_password = default_thetadata_config.get('THETADATA_PASSWORD')

            # Check again if theta data username and pass are set (before checking dict)
            if getattr(datasource_class, "__name__", None) == 'ThetaDataBacktesting' and (thetadata_username is None or thetadata_password is None):
                raise ValueError(
                    "Please set `thetadata_username` and `thetadata_password` in the backtest() function if "
                    "you are using ThetaDataBacktesting. If you don't have one, you can do registeration "
                    "from https://www.thetadata.net/."
                )

        # check if datasource_class is a class or a dictionary
        if isinstance(datasource_class, dict):
            optionsource_class = datasource_class["OPTION"]
            datasource_class = datasource_class["STOCK"]
            # check if optionsource_class and datasource_class are the same type of class
            if optionsource_class == datasource_class:
                use_other_option_source = False
            else:
                use_other_option_source = True

            # Check ThetaData credentials for optionsource_class after dict extraction
            if optionsource_class.__name__ == 'ThetaDataBacktesting' and (thetadata_username is None or thetadata_password is None):
                raise ValueError(
                    "Please set `thetadata_username` and `thetadata_password` in the backtest() function if "
                    "you are using ThetaDataBacktesting. If you don't have one, you can do registeration "
                    "from https://www.thetadata.net/."
                )
        else:
            optionsource_class = None
            use_other_option_source = False

        # Make a string with 6 random numbers/letters (upper and lowercase) to avoid overwriting
        random_string = _random_suffix()

        datestring = datetime.datetime.now().strftime("%Y-%m-%d_%H-%M")
        base_filename = f"{name + '_' if name is not None else ''}{datestring}_{random_string}"

        logdir = "logs"
        env_save_logfile = os.environ.get("SAVE_LOGFILE")
        if env_save_logfile is not None:
            normalized = env_save_logfile.strip().lower()
            if normalized in ("true", "1", "yes", "y"):
                save_logfile = True
            elif normalized in ("false", "0", "no", "n"):
                save_logfile = False
        if logfile is None and save_logfile:
            logfile = f"{logdir}/{base_filename}_logs.csv"
        if stats_file is None and save_stats_file:
            stats_file = f"{logdir}/{base_filename}_stats.csv"

        # #############################################
        # Check the data types of the parameters
        # #############################################

        # Check datasource_class
        if not isinstance(datasource_class, type):
            raise ValueError(f"`datasource_class` must be a class. You passed in {datasource_class}")

        # Check optionsource_class
        if use_other_option_source and not isinstance(optionsource_class, type):
            raise ValueError(f"`optionsource_class` must be a class. You passed in {optionsource_class}")

        try:
            backtesting_start = self._normalize_backtest_datetime(backtesting_start)
            backtesting_end = self._normalize_backtest_datetime(backtesting_end)
        except AttributeError:
            get_logger(__name__).error(
                "`backtesting_start` and `backtesting_end` must be datetime objects. \n"
                "You are receiving this error most likely because you are using \n"
                "the original positional arguments for backtesting. \n\n"
            )
            return None

        backtesting_start, backtesting_end = self.verify_backtest_inputs(backtesting_start, backtesting_end)

        if risk_free_rate is None:
            # The statistics read the Treasury rate for the last simulated day; download it
            # while the backtest runs instead of after it (same series, same value).
            from lumibot.tools.report_speedups import prefetch_risk_free_rate

            prefetch_risk_free_rate(backtesting_end)

        quiet_logs_env = os.environ.get("BACKTESTING_QUIET_LOGS")
        if quiet_logs_env is not None:
            quiet_logs = quiet_logs_env.strip().lower() in ("true", "1", "yes", "on")

        show_progress_env = os.environ.get("BACKTESTING_SHOW_PROGRESS_BAR")
        if show_progress_env is not None:
            show_progress_bar = default_show_progress_bar

        previous_backtesting_env = {
            "IS_BACKTESTING": os.environ.get("IS_BACKTESTING"),
            "BACKTESTING_QUIET_LOGS": os.environ.get("BACKTESTING_QUIET_LOGS"),
            "BACKTESTING_SHOW_PROGRESS_BAR": os.environ.get("BACKTESTING_SHOW_PROGRESS_BAR"),
        }
        os.environ["IS_BACKTESTING"] = "true"
        os.environ["BACKTESTING_QUIET_LOGS"] = "true" if quiet_logs else "false"
        os.environ["BACKTESTING_SHOW_PROGRESS_BAR"] = "true" if show_progress_bar else "false"

        try:
            logger = get_logger(__name__)
            logger.info("Backtest start = %s", backtesting_start)
            logger.info("Backtest end = %s", backtesting_end)

            if not self.IS_BACKTESTABLE:
                logger.warning(f"Strategy {name + ' ' if name is not None else ''}cannot be " f"backtested at the moment")
                return None

            self._trader = trader_class(logfile=logfile, backtest=True, quiet_logs=quiet_logs)
            BacktestingBroker = _get_backtesting_class("BacktestingBroker")
            InteractiveBrokersRESTBacktesting = _get_backtesting_class("InteractiveBrokersRESTBacktesting")
            ThetaDataBacktestingPandas = _get_backtesting_class("ThetaDataBacktestingPandas")

            if datasource_class.__name__ == 'PolygonDataBacktesting':
                data_source = datasource_class(
                    backtesting_start,
                    backtesting_end,
                    config=config,
                    auto_adjust=auto_adjust,
                    api_key=polygon_api_key,
                    pandas_data=pandas_data,
                    show_progress_bar=show_progress_bar,
                    max_memory=default_polygon_max_memory_bytes,
                    log_backtest_progress_to_file=default_log_backtest_progress_to_file,
                    **kwargs,
                )
            elif issubclass(datasource_class, ThetaDataBacktestingPandas) or (
                optionsource_class and issubclass(optionsource_class, ThetaDataBacktestingPandas)
            ):
                data_source = datasource_class(
                    backtesting_start,
                    backtesting_end,
                    config=config,
                    auto_adjust=auto_adjust,
                    username=thetadata_username,
                    password=thetadata_password,
                    pandas_data=pandas_data,
                    use_quote_data=use_quote_data,
                    show_progress_bar=show_progress_bar,
                    log_backtest_progress_to_file=default_log_backtest_progress_to_file,
                    **kwargs,
                )
            elif datasource_class == InteractiveBrokersRESTBacktesting:
                data_source = datasource_class(
                    backtesting_start,
                    backtesting_end,
                    config=config,
                    auto_adjust=auto_adjust,
                    pandas_data=pandas_data,
                    show_progress_bar=show_progress_bar,
                    log_backtest_progress_to_file=default_log_backtest_progress_to_file,
                    **kwargs,
                )
            else:
                data_source = datasource_class(
                    datetime_start=backtesting_start,
                    datetime_end=backtesting_end,
                    config=config,
                    auto_adjust=auto_adjust,
                    pandas_data=pandas_data,
                    show_progress_bar=show_progress_bar,
                    log_backtest_progress_to_file=default_log_backtest_progress_to_file,
                    **kwargs,
                )

            if not use_other_option_source:
                backtesting_broker = BacktestingBroker(data_source)
            else:
                if optionsource_class.__name__ == 'PolygonDataBacktesting':
                    option_kwargs = dict(kwargs)
                    if "max_memory" not in option_kwargs:
                        if default_polygon_max_memory_bytes is not None and str(default_polygon_max_memory_bytes).strip() != "":
                            try:
                                option_kwargs["max_memory"] = int(default_polygon_max_memory_bytes)
                            except (TypeError, ValueError) as exc:
                                raise ValueError(
                                    f"Invalid POLYGON_MAX_MEMORY_BYTES value: {default_polygon_max_memory_bytes!r}"
                                ) from exc
                    option_kwargs.setdefault("log_backtest_progress_to_file", default_log_backtest_progress_to_file)
                    options_source = optionsource_class(
                        backtesting_start,
                        backtesting_end,
                        config=config,
                        auto_adjust=auto_adjust,
                        api_key=polygon_api_key,
                        pandas_data=pandas_data,
                        show_progress_bar=show_progress_bar,
                        **option_kwargs,
                    )
                elif issubclass(optionsource_class, ThetaDataBacktestingPandas):
                    options_source = optionsource_class(
                        backtesting_start,
                        backtesting_end,
                        config=config,
                        auto_adjust=auto_adjust,
                        username=thetadata_username,
                        password=thetadata_password,
                        pandas_data=pandas_data,
                        show_progress_bar=show_progress_bar,
                        **kwargs,
                    )
                else:
                    options_source = optionsource_class(
                        backtesting_start,
                        backtesting_end,
                        config=config,
                        auto_adjust=auto_adjust,
                        pandas_data=pandas_data,
                        show_progress_bar=show_progress_bar,
                        **kwargs,
                    )
                backtesting_broker = BacktestingBroker(data_source, options_source)

            strategy = self(
                backtesting_broker,
                minutes_before_closing=minutes_before_closing,
                minutes_before_opening=minutes_before_opening,
                sleeptime=sleeptime,
                risk_free_rate=risk_free_rate,
                stats_file=stats_file,
                benchmark_asset=benchmark_asset,
                analyze_backtest=analyze_backtest,
                backtesting_start=backtesting_start,
                backtesting_end=backtesting_end,
                pandas_data=pandas_data,
                quote_asset=quote_asset,
                starting_positions=starting_positions,
                name=name,
                budget=budget,
                parameters=parameters,
                buy_trading_fees=buy_trading_fees,
                sell_trading_fees=sell_trading_fees,
                buy_trading_slippages=buy_trading_slippages,
                sell_trading_slippages=sell_trading_slippages,
                save_logfile=save_logfile,
                include_cash_positions=include_cash_positions,
                **({"budget_conversion": budget_conversion} if budget_conversion is not None else {}),
                **kwargs,
            )
            self._trader.add_strategy(strategy)

            self.logger.info("Starting backtest...")
            strategy._backtest_time_start_monotonic = time.monotonic()
            try:
                from lumibot.tools.ibkr_history_health import reset_ibkr_history_health

                reset_ibkr_history_health()
            except Exception as exc:
                self.logger.warning("IBKR history-health telemetry reset failed: %s", exc)
            start = datetime.datetime.now()

            from contextlib import ExitStack

            from lumibot.backtesting.market_input_evidence import (
                market_input_deferred_commits,
                write_market_input_evidence,
            )

            capture_sources = [(data_source, "")]
            option_source = getattr(strategy.broker, "option_source", None)
            if option_source is not None and option_source is not data_source:
                capture_sources.append((option_source, "option_"))

            with ExitStack() as _backtest_evidence_stack:
                for capture_source, _prefix in capture_sources:
                    _backtest_evidence_stack.enter_context(market_input_deferred_commits(capture_source))

                result = self._trader.run_all(
                    show_plot=show_plot,
                    show_tearsheet=show_tearsheet,
                    save_tearsheet=save_tearsheet,
                    show_indicators=show_indicators,
                    plot_file_html=plot_file_html,
                    trades_file=trades_file,
                    settings_file=settings_file,
                    indicators_file=indicators_file,
                    tearsheet_file=tearsheet_file,
                    tearsheet_metrics_file=tearsheet_metrics_file,
                    base_filename=base_filename,
                )

                try:
                    from lumibot.backtesting.data_provenance import write_backtest_data_provenance

                    write_backtest_data_provenance(
                        data_source,
                        logdir,
                        fill_price_counts=getattr(strategy.broker, "_option_fill_price_counts", None),
                        valuation_mark_counts=getattr(strategy.broker, "_option_valuation_mark_counts", None),
                    )
                except Exception as exc:
                    # Diagnostics must not make an otherwise valid simulation fail.
                    self.logger.warning("Backtest data provenance artifact could not be written: %s", exc)

                for capture_source, prefix in capture_sources:
                    try:
                        write_market_input_evidence(capture_source, logdir, prefix=prefix, finalize=True)
                    except Exception as exc:
                        self.logger.warning("Backtest market-input artifact could not be written: %s", exc)

            try:
                # Wait for background cache uploads here (the process would wait at exit
                # anyway) so the telemetry file can report that time as its own phase.
                from lumibot.tools import shared_bar_cache

                if shared_bar_cache.pending_shared_bar_writes():
                    with backtest_telemetry.phase("uploads"):
                        shared_bar_cache.flush_shared_bar_writes(120)
                telemetry_dir = getattr(self._trader, "logdir", None) or logdir
                backtest_telemetry.write(os.path.join(str(telemetry_dir), f"{base_filename}_telemetry.json"))
            except Exception as exc:
                self.logger.warning("Backtest telemetry file could not be written: %s", exc)

            end = datetime.datetime.now()
            backtesting_length = backtesting_end - backtesting_start
            backtesting_run_time = end - start
            self.logger.info(
                f"Backtest took {backtesting_run_time} for a speed of {backtesting_run_time / backtesting_length:,.3f}"
            )

            return result[name], strategy
        finally:
            for key, previous_value in previous_backtesting_env.items():
                if previous_value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = previous_value

    def write_backtest_settings(self, settings_file):
        """
        Redefined in the Strategy class to that it has access to all the needed variables.
        """
        pass

    def backtest_analysis(
        self,
        logdir=None,
        show_plot=True,
        show_tearsheet=True,
        show_indicators=True,
        save_tearsheet=True,
        plot_file_html=None,
        tearsheet_file=None,
        trades_file=None,
        trade_events_file=None,
        settings_file=None,
        indicators_file=None,
        tearsheet_csv_file=None,
        tearsheet_metrics_file=None,
        base_filename=None
    ):
        if not self._analyze_backtest:
            return

        from lumibot.tools.report_speedups import wait_for_report_imports

        # Join any background report-stack import before analysis/plots/tearsheet touch matplotlib
        # or QuantStats so short runs never race a half-imported module.
        wait_for_report_imports()

        try:
            self.broker.data_source.record_runtime_milestone("reports_started_at")
        except Exception:
            pass

        if not base_filename:
            base_filename = self._name

        # Filename defaults
        if not logdir:
            logdir = "logs"
        os.makedirs(logdir, exist_ok=True)

        if not plot_file_html:
            plot_file_html = f"{logdir}/{base_filename}_trades.html"
        if not trades_file:
            trades_file = f"{logdir}/{base_filename}_trades.csv"
        if not trade_events_file:
            # Full trade-event export (includes optional `audit.*` telemetry when LUMIBOT_BACKTEST_AUDIT=1).
            # `plot_returns()` intentionally writes a simplified `_trades.csv` for UI/quick review, so
            # we keep the full event stream in a separate artifact for investigations.
            trade_events_file = f"{logdir}/{base_filename}_trade_events.csv"
        if not tearsheet_file:
            tearsheet_file = f"{logdir}/{base_filename}_tearsheet.html"
        if not settings_file:
            settings_file = f"{logdir}/{base_filename}_settings.json"
        if not indicators_file:
            indicators_file = f"{logdir}/{base_filename}_indicators.html"
        if not tearsheet_csv_file:
            tearsheet_csv_file = f"{logdir}/{base_filename}_tearsheet.csv"
        if not tearsheet_metrics_file:
            tearsheet_metrics_file = f"{logdir}/{base_filename}_tearsheet_metrics.json"

        try:
            start_ts = getattr(self, "_backtest_time_start_monotonic", None)
            if start_ts is not None:
                self._backtest_time_seconds = time.monotonic() - float(start_ts)
        except Exception:
            # Never fail analysis due to timing metadata.
            pass

        self.write_backtest_settings(settings_file)

        backtesting_broker = self.broker
        backtesting_broker.export_trade_events_to_csv(trade_events_file)
        # Legacy fallback: export trade events to the trades CSV path as well when plots
        # are disabled, in case downstream tooling reads the events-style format.
        # Note: plot_returns() now always writes the simplified trades CSV/parquet
        # regardless of show_plot, so this is a secondary export for compatibility.
        if not show_plot or self._benchmark_returns_df is None or self._strategy_returns_df is None:
            backtesting_broker.export_trade_events_to_csv(trades_file)
        self.plot_returns_vs_benchmark(
            plot_file_html=plot_file_html,
            trades_file=trades_file,
            trades_df=backtesting_broker._trade_event_log_df,
            show_plot=show_plot,
        )
        # Create chart lines dataframe
        chart_lines_df = pd.DataFrame(self._chart_lines_list)
        # Create chart OHLC dataframe
        chart_ohlc_df = pd.DataFrame(getattr(self, "_chart_ohlc_list", []))
        # Create chart markers dataframe
        chart_markers_df = pd.DataFrame(self._chart_markers_list)

        # Check if we have at least one indicator to plot
        if chart_markers_df is not None and chart_lines_df is not None:
            plot_indicators(
                indicators_file,
                chart_markers_df,
                chart_lines_df,
                chart_ohlc_df,
                f"{self._log_strat_name()}Strategy Indicators",
                show_indicators=show_indicators,
            )

        tearsheet_result = self.tearsheet(
            save_tearsheet=save_tearsheet,
            tearsheet_file=tearsheet_file,
            show_tearsheet=show_tearsheet,
            tearsheet_metrics_file=tearsheet_metrics_file,
        )

        # Save the result to a csv file
        if tearsheet_result is not None:
            tearsheet_result.to_csv(tearsheet_csv_file)

        try:
            self.broker.data_source.record_runtime_milestone("reports_completed_at")
            self.broker.data_source.flush_runtime_timings()
        except Exception:
            pass
        self.write_backtest_settings(settings_file)
        return tearsheet_result

    @classmethod
    def verify_backtest_inputs(cls, backtesting_start, backtesting_end):
        """
        Helper function to check that the inputs are set correctly for BackTest.
        Parameters
        ----------
        backtesting_start: datetime.datetime
            The start datetime of the backtesting period.
        backtesting_end: datetime.datetime
            The end datetime of the backtesting period.

        Raises
        -------
        ValueError
            If the inputs are not set correctly.

        Returns
        -------
        tuple[datetime.datetime, datetime.datetime]
            Normalized (timezone-aware) and validated start/end datetimes. If the provided
            end datetime is in the future, it is clamped to the current time.
        """
        # Check backtesting_start and backtesting_end
        if not isinstance(backtesting_start, datetime.datetime):
            raise ValueError(f"`backtesting_start` must be a datetime object. You passed in {backtesting_start}")

        if not isinstance(backtesting_end, datetime.datetime):
            raise ValueError(f"`backtesting_end` must be a datetime object. You passed in {backtesting_end}")

        start_dt = cls._normalize_backtest_datetime(backtesting_start)
        end_dt = cls._normalize_backtest_datetime(backtesting_end)

        # Check that backtesting end is after backtesting start
        if end_dt <= start_dt:
            raise ValueError(
                f"`backtesting_end` must be after `backtesting_start`. You passed in "
                f"{end_dt} and {start_dt}"
            )

        # If backtesting_end is in the future, clamp it to now. This avoids hard failures when
        # callers specify a "future" end date (e.g., tomorrow) and expect the backtest to stop
        # at the most recent available data.
        now = datetime.datetime.now(end_dt.tzinfo) if end_dt.tzinfo else datetime.datetime.now()
        if end_dt > now:
            get_logger(__name__).warning(
                "`backtesting_end` is in the future (%s > %s). Clamping to %s.",
                end_dt,
                now,
                now,
            )
            end_dt = now

        # After clamping, ensure end is still after start.
        if end_dt <= start_dt:
            raise ValueError(
                f"`backtesting_end` must be after `backtesting_start`. You passed in "
                f"{end_dt} and {start_dt}"
            )

        return start_dt, end_dt

    @staticmethod
    def _remember_sent_cash_event_id(self, event_id: str) -> None:
        if not event_id:
            return

        sent_ids = getattr(self, "_cash_event_sent_ids", None)
        sent_queue = getattr(self, "_cash_event_sent_id_order", None)
        if sent_ids is None or sent_queue is None:
            return

        if event_id in sent_ids:
            return

        dedupe_capacity = int(getattr(self, "_cash_event_dedupe_capacity", 1000) or 1000)
        while len(sent_queue) >= dedupe_capacity:
            expired_event_id = sent_queue.popleft()
            sent_ids.discard(expired_event_id)

        sent_queue.append(event_id)
        sent_ids.add(event_id)

    @staticmethod
    def _collect_cash_events_for_cloud(self) -> list[CashEvent]:
        pending_events = list(getattr(self, "_cash_event_pending_for_cloud", []) or [])
        emit_limit = int(getattr(self, "_cash_event_sync_emit_limit", None) or
                         getattr(self, "_cash_event_cloud_emit_limit", 50) or 50)
        if pending_events:
            return pending_events[:emit_limit]

        broker = getattr(self, "broker", None)
        get_cash_events = getattr(broker, "get_cash_events", None)
        if not callable(get_cash_events):
            return []

        last_poll_at = getattr(self, "_cash_event_last_poll_at", None)
        poll_interval_seconds = int(getattr(self, "_cash_event_poll_interval_seconds", 300) or 300)
        now_utc = datetime.datetime.now(datetime.timezone.utc)
        if (
            isinstance(last_poll_at, datetime.datetime)
            and (now_utc - last_poll_at).total_seconds() < poll_interval_seconds
        ):
            return []

        initial_history_loaded = bool(getattr(self, "_cash_event_initial_history_loaded", False))
        if initial_history_loaded:
            lookback_days = int(getattr(self, "_cash_event_poll_lookback_days", 7) or 7)
            fetch_limit = int(getattr(self, "_cash_event_fetch_limit", 100) or 100)
            fetch_since = now_utc - datetime.timedelta(days=lookback_days)
        else:
            initial_lookback_days = getattr(self, "_cash_event_initial_poll_lookback_days", None)
            fetch_limit = int(getattr(self, "_cash_event_initial_fetch_limit", 5000) or 5000)
            fetch_since = (
                now_utc - datetime.timedelta(days=int(initial_lookback_days))
                if initial_lookback_days
                else None
            )
        self._cash_event_last_poll_at = now_utc

        self._cash_event_fetch_failed = False
        try:
            get_sync = getattr(broker, "get_cash_event_sync", None)
            if callable(get_sync):
                from lumibot.entities import CashEventSync

                # Receipt batches bound delivery; truncating the read would leave the window partial forever.
                result = get_sync(since=fetch_since, limit=None)
                if not isinstance(result, CashEventSync):
                    raise ValueError("Broker returned invalid cash history evidence")
                # A receipt describes a whole read, including previously seen
                # events. Receiver event IDs make repeated windows idempotent.
                self._cash_event_sync_producer_kind = getattr(
                    self, "_cash_event_producer_kind",
                    "managed_bot" if os.environ.get("BOTSPOT_DEPLOYMENT_ID") else "external_bot",
                )
                self._cash_event_sync_for_cloud = result
                self._cash_event_sync_batch_index = 0
                self._cash_event_sync_emit_limit = emit_limit
                self._cash_event_sync_needs_delivery = True
                fetched_events = list(result.events)
            else:
                fetched_events = get_cash_events(since=fetch_since, limit=fetch_limit)
        except Exception as exc:
            self._cash_event_fetch_failed = True
            broker_name = getattr(broker, "name", None) or broker.__class__.__name__
            self.logger.warning(
                f"Failed to load broker cash events from {broker_name} "
                f"({broker.__class__.__name__}): {exc}"
            )
            self.logger.debug(_format_exc())
            return []
        result = getattr(self, "_cash_event_sync_for_cloud", None)
        if result is None or result.state == "complete":
            self._cash_event_initial_history_loaded = True

        sent_ids = getattr(self, "_cash_event_sent_ids", set())
        pending_ids = {
            getattr(event, "event_id", None)
            for event in getattr(self, "_cash_event_pending_for_cloud", []) or []
        }

        normalized_events = []
        for event in fetched_events or []:
            if not isinstance(event, _cash_event_class()):
                continue
            if (result is None and event.event_id in sent_ids) or event.event_id in pending_ids:
                continue
            normalized_events.append(event)

        normalized_events.sort(key=lambda event: (event.occurred_at, event.event_id))
        if normalized_events:
            self.logger.debug(
                "Loaded %s new cash events from broker '%s'",
                len(normalized_events),
                getattr(broker, "name", "unknown"),
            )
            self._cash_event_pending_for_cloud.extend(normalized_events)

        pending_events = list(getattr(self, "_cash_event_pending_for_cloud", []) or [])
        return pending_events[:emit_limit]

    @staticmethod
    def _mark_cash_events_sent(self, emitted_events: list[CashEvent]) -> None:
        if getattr(self, "_cash_event_sync_needs_delivery", False):
            self._cash_event_sync_batch_index += 1
            if len(getattr(self, "_cash_event_pending_for_cloud", ())) <= len(emitted_events):
                self._cash_event_sync_needs_delivery = False
                self._cash_event_sync_for_cloud = None
                self._cash_event_sync_emit_limit = None
        if not emitted_events:
            return

        emitted_event_ids = {event.event_id for event in emitted_events if getattr(event, "event_id", None)}
        if not emitted_event_ids:
            return

        remaining_pending_events = []
        for event in getattr(self, "_cash_event_pending_for_cloud", []) or []:
            if getattr(event, "event_id", None) in emitted_event_ids:
                _Strategy._remember_sent_cash_event_id(self, event.event_id)
            else:
                remaining_pending_events.append(event)

        self._cash_event_pending_for_cloud = remaining_pending_events

    def send_account_snapshot_to_cloud(self, *, max_batches=100):
        """Deliver a bounded snapshot including every pending cash-event batch.

        Failed batches stay pending for retry. Queue acceptance does not prove
        listener persistence. No strategy iteration or order is executed.
        """
        if type(max_batches) is not int or not 1 <= max_batches <= 10000:
            raise ValueError("max_batches must be an integer between 1 and 10000")
        lock = self.__dict__.setdefault("_cloud_update_lock", threading.RLock())
        with lock:
            previous_kind = self.__dict__.get("_cash_event_producer_kind")
            self._cash_event_producer_kind = "account_snapshot"
            try:
                for _ in range(max_batches):
                    before = len(getattr(self, "_cash_event_pending_for_cloud", ()) or ())
                    if not _Strategy.send_update_to_cloud(self):
                        return False
                    if getattr(self, "_cash_event_fetch_failed", False):
                        return False
                    after = len(getattr(self, "_cash_event_pending_for_cloud", ()) or ())
                    if not after:
                        return True
                    if before and after >= before:
                        self.logger.error("Snapshot cash-event delivery made no progress")
                        return False
                self.logger.error("Snapshot cash-event delivery exceeded its batch budget")
                return False
            finally:
                if previous_kind is None:
                    self.__dict__.pop("_cash_event_producer_kind", None)
                else:
                    self._cash_event_producer_kind = previous_kind

    def send_update_to_cloud(self):
        """
        Sends an update to the LumiWealth cloud server with the current portfolio value, cash, positions, and any outstanding orders.
        There is an API Key that is required to send the update to the cloud.
        The API Key is stored in the environment variable LUMIWEALTH_API_KEY.
        """
        # Concurrent callers must not acknowledge the same batch twice or
        # advance a receipt while another request is still using its identity.
        lock = self.__dict__.setdefault("_cloud_update_lock", threading.RLock())
        with lock:
            return _Strategy._send_update_to_cloud(self)

    def _send_update_to_cloud(self):
        # Check if we are in backtesting mode, if so, don't send the message
        if self.is_backtesting:
            self.logger.debug("Skipping cloud update - in backtesting mode")
            return

        # Check if self.lumiwealth_api_key has been set, if not, return
        if not hasattr(self, "lumiwealth_api_key") or self.lumiwealth_api_key is None or self.lumiwealth_api_key == "":
            # Log that we are not sending the update to the cloud
            if not self._logged_missing_lumiwealth_api_key:
                # A tip, not a problem: the bot runs fine without it (Rob, 2026-12-05).
                from lumibot.components.agents import botspot_hint

                self.logger.info(botspot_hint.missing_cloud_key_message())
                self._logged_missing_lumiwealth_api_key = True
            return

        # Log that we're starting to send data
        self.logger.debug(f"Starting authenticated cloud update for strategy '{self._name}'")

        # Refresh the broker account snapshot first. This prevents a failed
        # broker read from being published as stale/default account values.
        try:
            balances_updated = self.update_broker_balances(force_update=True)
        except Exception as e:
            self.logger.error(f"Failed to refresh broker balances for cloud update: {e}")
            self.logger.error(_format_exc())
            return False
        if not balances_updated:
            self.logger.warning(
                "Cloud account snapshot skipped because the broker did not return verified balances. "
                "No stale or default balances were published. This can be temporary, and the next "
                "cloud update will retry automatically. If it continues, inspect the preceding broker error."
            )
            return False

        def _verified_number(value, field_name):
            try:
                numeric_value = float(value)
            except (TypeError, ValueError) as e:
                raise ValueError(f"{field_name} is not numeric: {value!r}") from e
            if not math.isfinite(numeric_value):
                raise ValueError(f"{field_name} is not finite: {value!r}")
            return numeric_value

        try:
            portfolio_value = _verified_number(self._portfolio_value, "portfolio_value")
            cash = _verified_number(self.get_cash(), "cash")
            # Timestamp these balances before slower position/funding reads.
            # Serialization time is not the time this account value was observed.
            account_snapshot_checked_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
            self.logger.debug(f"Portfolio value: {portfolio_value}")
            self.logger.debug(f"Cash: {cash}")
        except Exception as e:
            self.logger.error(f"Failed to build verified account snapshot: {e}")
            self.logger.error(_format_exc())
            return False

        # Get the current positions. Cloud consumers treat an explicit
        # positions=[] as "verified flat", so do not publish positions unless
        # the broker/local position read actually succeeded.
        positions = None
        positions_snapshot_status = "verified"
        positions_snapshot_source = "strategy_positions_cache"
        try:
            sync_positions = getattr(self.broker, "sync_positions", None)
            if callable(sync_positions):
                sync_positions(self)
                positions_snapshot_source = "broker_positions_refresh"
            positions = self.get_positions()
            self.logger.debug(f"Number of positions: {len(positions)}")
            # DEBUG: Log position details safely so a missing optional attribute never drops the snapshot
            for pos in positions:
                if pos is None:
                    continue
                pos_symbol = getattr(pos, "symbol", getattr(getattr(pos, "asset", None), "symbol", "unknown"))
                pos_qty = getattr(pos, "quantity", None)
                self.logger.debug(f"[DEBUG] Position: {pos_symbol}, qty: {pos_qty}, has_price: {hasattr(pos, 'current_price')}")
                if hasattr(pos, '__dict__'):
                    attrs = {k: v for k, v in pos.__dict__.items() if not k.startswith('_')}
                    self.logger.debug(f"[DEBUG] Position attrs for {pos_symbol}: {list(attrs.keys())}")
        except Exception as e:
            positions_snapshot_status = "unverified"
            positions_snapshot_source = "positions_refresh_failed"
            self.logger.error(f"Failed to refresh/get positions for cloud update; omitting positions snapshot: {e}")
            self.logger.error(_format_exc())

        # Get the current orders
        try:
            orders = self.get_orders()
            self.logger.debug(f"Number of orders: {len(orders)}")
        except Exception as e:
            self.logger.error(f"Failed to get orders: {e}")
            self.logger.error(_format_exc())
            return False

        cash_events = _Strategy._collect_cash_events_for_cloud(self)
        self.logger.debug(f"Number of cash events: {len(cash_events)}")

        listener_url = (
            os.environ.get("LISTENER_WRITE_URL", "").strip()
            or "https://listener.lumiwealth.com/portfolio_events"
        )

        headers = {
            "x-api-key": f"{self.lumiwealth_api_key}",
            "Content-Type": "application/json",
        }

        data = {
            "data_type": "portfolio_event",
            "portfolio_value": portfolio_value,
            "cash": cash,
            "orders": [order.to_dict() for order in orders if order is not None and hasattr(order, "to_dict")],
            "cash_events": [event.to_dict() for event in cash_events if event is not None and hasattr(event, "to_dict")],
            "strategy_name": self._name,
            "broker_name": self.broker.name,
            "account_snapshot_status": "verified",
            "account_snapshot_source": "broker_balance_refresh",
            "account_snapshot_checked_at": account_snapshot_checked_at,
            "positions_snapshot_status": positions_snapshot_status,
            "positions_snapshot_source": positions_snapshot_source,
        }
        if getattr(self, "_cash_event_sync_needs_delivery", False):
            result = self._cash_event_sync_for_cloud
            data["funding_sync"] = result.to_dict(
                producer_kind=self._cash_event_sync_producer_kind,
                batch_index=self._cash_event_sync_batch_index,
                batch_size=self._cash_event_sync_emit_limit,
            )
        if positions is not None:
            data["positions"] = [
                position.to_dict() for position in positions if position is not None and hasattr(position, "to_dict")
            ]

        self.logger.debug(
            f"Preparing to send portfolio update: value={portfolio_value}, cash={cash}, "
            f"positions={len(positions) if positions is not None else 'omitted'}, "
            f"orders={len(orders)}, cash_events={len(cash_events)}"
        )

        # Iteratively replace non-finite floats (NaN, +/-Infinity) across dicts, lists, and tuples
        # so json.dumps always produces strict RFC 8259 JSON without hitting RecursionError on deep nesting.
        def replace_nan(root):
            if isinstance(root, float):
                return None if not math.isfinite(root) else root
            if not isinstance(root, (dict, list, tuple)):
                return root

            out = {} if isinstance(root, dict) else []
            active_ids = set()
            stack = [(False, root, out)]
            while stack:
                is_exit, src, dst = stack.pop()
                if is_exit:
                    active_ids.discard(src)
                    continue
                src_id = id(src)
                if src_id in active_ids:
                    raise ValueError("Circular reference detected")
                active_ids.add(src_id)
                stack.append((True, src_id, None))
                if isinstance(src, dict):
                    for k, v in src.items():
                        if isinstance(v, float) and not math.isfinite(v):
                            dst[k] = None
                        elif isinstance(v, (dict, list, tuple)):
                            child = {} if isinstance(v, dict) else []
                            dst[k] = child
                            stack.append((False, v, child))
                        else:
                            dst[k] = v
                else:
                    for v in src:
                        if isinstance(v, float) and not math.isfinite(v):
                            dst.append(None)
                        elif isinstance(v, (dict, list, tuple)):
                            child = {} if isinstance(v, dict) else []
                            dst.append(child)
                            stack.append((False, v, child))
                        else:
                            dst.append(v)
            return out

        try:
            # Sanitize and serialize inside the delivery error handler so malformed nested payloads
            # cannot crash the live trading loop.
            data = replace_nan(data)
            json_data = _json_dumps(data, default=str)
            data_size_kb = len(json_data.encode('utf-8')) / 1024
            self.logger.debug(f"Sending {data_size_kb:.2f} KB of data to the configured listener")

            response = requests.post(
                listener_url,
                headers=headers,
                data=json_data,
                timeout=10,
            )

            self.logger.debug(f"Cloud response: Status={response.status_code}")

        except requests.exceptions.ConnectionError:
            self.logger.info("Connection error when sending to cloud; a later snapshot will retry.")
            return False
        except requests.exceptions.Timeout:
            self.logger.info("Timeout error when sending to cloud; a later snapshot will retry.")
            return False
        except requests.exceptions.RequestException:
            self.logger.info("Request error when sending to cloud; inspect listener status telemetry.")
            return False
        except Exception as e:
            # SDK errors/response bodies can echo authentication headers or URLs.
            self.logger.error(f"Unexpected error when sending to cloud: {type(e).__name__}")
            return False

        # Check if the message was sent successfully
        if response.status_code == 200:
            _Strategy._mark_cash_events_sent(self, cash_events)
            self.logger.debug(f"Portfolio update sent successfully to cloud for strategy '{self._name}'")
            return True
        elif response.status_code == 401:
            self.logger.error("❌ Cloud authentication failed; check the configured listener credential.")
            return False
        elif response.status_code == 400:
            self.logger.error("❌ Bad request - Invalid data format")
            return False
        elif response.status_code == 413:
            self.logger.error(f"❌ Payload too large ({data_size_kb:.2f} KB)")
            return False
        else:
            self.logger.error(
                f"❌ Failed to send update to cloud. Status: {response.status_code}"
            )
            return False

    def notify(self, title, message=None, *, severity="info", enabled=None, **kwargs):
        """Send a strategy notification through configured providers.

        Backtests keep notifications disabled by default through
        ``self.notifications`` unless explicitly enabled.
        """
        if message is None:
            message = str(title)
            title = "Lumibot notification"
        return self.notifications.notify(
            str(title),
            str(message),
            severity=severity,
            enabled=enabled,
            **kwargs,
        )

    def send_email(
        self,
        *,
        to,
        subject,
        text=None,
        html=None,
        attachments=None,
        idempotency_key=None,
        enabled=None,
        provider="resend",
        **kwargs,
    ):
        """Send an email through the configured provider, or record it during a backtest."""
        return self.notifications.send_email(
            to=to,
            subject=subject,
            text=text,
            html=html,
            attachments=attachments,
            idempotency_key=idempotency_key,
            enabled=enabled,
            provider=provider,
            **kwargs,
        )

    def list_sent_emails(self, **kwargs):
        return self.notifications.list_sent_emails(**kwargs)

    def get_sent_email(self, email_id):
        return self.notifications.get_sent_email(email_id)

    def list_received_emails(self, **kwargs):
        return self.notifications.list_received_emails(**kwargs)

    def get_received_email(self, email_id):
        return self.notifications.get_received_email(email_id)

    def get_email_status(self, email_id):
        return self.notifications.get_email_status(email_id)

    def list_received_email_attachments(self, email_id):
        return self.notifications.list_received_email_attachments(email_id)

    def get_received_email_attachment(self, email_id, attachment_id):
        return self.notifications.get_received_email_attachment(email_id, attachment_id)

    def send_slack_message(self, text, *, channel=None, thread_ts=None, blocks=None, enabled=None):
        return self.notifications.send_slack_message(
            text,
            channel=channel,
            thread_ts=thread_ts,
            blocks=blocks,
            enabled=enabled,
        )

    def list_slack_messages(self, **kwargs):
        return self.notifications.list_slack_messages(**kwargs)

    def list_slack_channels(self, **kwargs):
        return self.notifications.list_slack_channels(**kwargs)

    def get_slack_message(self, message_ts, **kwargs):
        return self.notifications.get_slack_message(message_ts, **kwargs)

    def list_slack_thread(self, thread_ts, **kwargs):
        return self.notifications.list_slack_thread(thread_ts, **kwargs)

    def should_send_account_summary_to_discord(self):
        # Check if db_connection_str has been set, if not, return False
        if not hasattr(self, "db_connection_str"):
            # Log that we are not sending the account summary to Discord
            self.logger.info(
                "Not sending account summary to Discord because self does not have db_connection_str attribute")
            return False

        if self.db_connection_str is None or self.db_connection_str == "":
            # Log that we are not sending the account summary to Discord
            self.logger.debug("Not sending account summary to Discord because db_connection_str is not set")
            return False

        # Check if discord_webhook_url has been set, if not, return False
        if not self.discord_webhook_url or self.discord_webhook_url == "":
            # Log that we are not sending the account summary to Discord
            self.logger.info("Not sending account summary to Discord because discord_webhook_url is not set")
            return False

        # Check if should_send_summary_to_discord has been set, if not, return False
        should_send = getattr(self, "should_send_summary_to_discord", False)
        if not should_send:
            # Log that we are not sending the account summary to Discord
            self.logger.info(
                f"Not sending account summary to Discord because should_send_summary_to_discord is False or not set. The value is: {should_send}")
            return False

        # Check if last_account_summary_dt has been set, if not, set it to None
        if not hasattr(self, "last_account_summary_dt"):
            self.last_account_summary_dt = None

        # Get the current datetime
        now = datetime.datetime.now()

        # Calculate the time since the last account summary if it has been set
        if self.last_account_summary_dt is not None:
            time_since_last_account_summary = now - self.last_account_summary_dt
        else:
            time_since_last_account_summary = None

        # Check if it has been at least 24 hours minus 5 minutes since the last account summary
        # (5-minute buffer avoids skipping daily runs when scheduling jitter makes the gap ~23h59m).
        if self.last_account_summary_dt is None or time_since_last_account_summary.total_seconds() >= (86400 - 300):
            # Set the last account summary datetime to now
            self.last_account_summary_dt = now

            # Sleep for 5 seconds to make sure all the orders go through first
            time.sleep(5)

            # Return True because we should send the account summary to Discord
            return True

        else:
            # Log that we are not sending the account summary to Discord
            self.logger.info(f"Not sending account summary to Discord because it has not been at least 24 hours since the last account summary. It is currently {now} and the last account summary was at: {self.last_account_summary_dt}, which was {time_since_last_account_summary} ago.")

            # Return False because we should not send the account summary to Discord
            return False

    # ====== Messaging Methods ========================

    def send_discord_message(self, message, image_buf=None, silent=True):
        """
        Sends a message to Discord
        """

        # Check if we are in backtesting mode, if so, don't send the message
        if self.is_backtesting:
            return

        # Check if the message is empty
        if message == "" or message is None:
            # If the message is empty, log and return
            self.logger.debug("The discord message is empty. Please provide a message to send to Discord.")
            return

        # Check if the discord webhook URL is set
        if self.discord_webhook_url is None or self.discord_webhook_url == "":
            # If the webhook URL is not set, log and return
            self.logger.debug(
                "The discord webhook URL is not set. Please set the discord_webhook_url parameter in the strategy \
                initialization if you want to send messages to Discord."
            )
            return

        # Remove the extra spaces at the beginning of each line
        message = "\n".join(line.lstrip() for line in message.split("\n"))

        # Get the webhook URL from the environment variables
        webhook_url = self.discord_webhook_url

        # The payload for text content
        payload = {"content": message}

        # If silent is true, set the discord message to be silent
        if silent:
            payload["flags"] = [4096]

        # Check if we have an image
        try:
            if image_buf is not None:
                # The files that you want to send
                files = {"file": ("results.png", image_buf, "image/png")}

                # Make a POST request to the webhook URL with a bounded timeout so live bots never hang
                response = requests.post(webhook_url, data=payload, files=files, timeout=10)
            else:
                # Make a POST request to the webhook URL with a bounded timeout so live bots never hang
                response = requests.post(webhook_url, data=payload, timeout=10)
        except Exception as exc:
            # Log only the exception class name so transport errors never expose webhook URLs or tokens.
            self.logger.warning(f"Failed to send message to Discord ({type(exc).__name__}).")
            return

        # Check if the message was sent successfully
        if response.status_code == 200 or response.status_code == 204:
            self.logger.info("Discord message sent successfully.")
        else:
            self.logger.error(
                f"Failed to send message to Discord. Status code: {response.status_code}, message: {response.text}"
            )

    def send_spark_chart_to_discord(self, stats_df, portfolio_value, now, days=1095):
        # Check if we are in backtesting mode, if so, don't send the message
        if self.is_backtesting:
            return

        if stats_df is None or stats_df.empty or "datetime" not in stats_df.columns or "portfolio_value" not in stats_df.columns:
            return

        # Only keep the stats for the past X days
        stats_df = stats_df.loc[stats_df["datetime"] >= (now - pd.Timedelta(days=days))]

        # Set the default color
        color = "black"

        # Check what return we made over the past window
        if stats_df.shape[0] > 0:
            # Resample the stats dataframe to daily but keep the datetime column
            stats_df = stats_df.resample("D", on="datetime").last().reset_index()

            # Drop the cash column because it's not needed
            stats_df = stats_df.drop(columns=["cash"], errors="ignore")

            # Coerce Decimal/object portfolio values to float before dropna/plotting
            stats_df["portfolio_value"] = pd.to_numeric(stats_df["portfolio_value"], errors="coerce")

            # Remove nan values
            stats_df = stats_df.dropna(subset=["datetime", "portfolio_value"])

        if stats_df.empty:
            return

        try:
            portfolio_value_start = float(stats_df.iloc[0]["portfolio_value"])
            portfolio_value_cur = float(portfolio_value) if portfolio_value is not None else None
        except (TypeError, ValueError):
            portfolio_value_start = 0.0
            portfolio_value_cur = None

        if (
            portfolio_value_cur is not None
            and math.isfinite(portfolio_value_cur)
            and math.isfinite(portfolio_value_start)
            and portfolio_value_start != 0.0
        ):
            total_return = ((portfolio_value_cur / portfolio_value_start) - 1) * 100
            if total_return > 0:
                color = "green"
            else:
                color = "red"

        # Plotting the DataFrame
        fig = plt.figure()
        try:
            # Create an axes instance, setting the facecolor to white
            ax = fig.add_subplot(111, facecolor="white")

            # Convert 'datetime' to Matplotlib's numeric format right after cleaning
            stats_df = stats_df.copy()
            stats_df['mpl_datetime'] = mdates.date2num(stats_df['datetime'])

            # Plotting with a thicker line
            ax = stats_df.plot(
                x="mpl_datetime",
                y="portfolio_value",
                kind="line",
                linewidth=5,
                color=color,
                # label="Account Value",
                ax=ax,
                legend=False,
            )
            ax.set_title(f"{self._name} Account Value", fontsize=32, pad=60)
            ax.set_xlabel("")
            ax.set_ylabel("")

            # Use a custom formatter for currency
            formatter = ticker.FuncFormatter(lambda x, pos: f"${int(x):1,}")
            ax.yaxis.set_major_formatter(formatter)

            # Custom formatter function
            def custom_date_formatter(x, pos):
                try:
                    date = mdates.num2date(x)
                    if pos % 2 == 0:  # Every second tick
                        return date.strftime("%d\n%b\n%Y")
                    else:  # Other ticks
                        return date.strftime("%d")
                except Exception:
                    return ""

            # Set the locator for the x-axis to automatically find the dates
            locator = mdates.AutoDateLocator(minticks=3, maxticks=7)
            ax.xaxis.set_major_locator(locator)

            # Use custom formatter for the x-axis
            ax.xaxis.set_major_formatter(ticker.FuncFormatter(custom_date_formatter))

            # Increase the font size of the tick labels
            ax.tick_params(axis="x", which="major", labelsize=18, rotation=0)  # For x-axis
            ax.tick_params(axis="y", which="major", labelsize=18)  # For y-axis

            # Center align x-axis labels
            for label in ax.get_xticklabels():
                label.set_horizontalalignment("center")

            # Save the plot to an in-memory file
            buf = io.BytesIO()
            fig.savefig(buf, format="png", bbox_inches="tight", pad_inches=0.25)
            buf.seek(0)
        finally:
            plt.close(fig)

        # Send the image to Discord
        self.send_discord_message("-----------\n", buf)

    def send_result_text_to_discord(self, returns_text, portfolio_value, cash):
        # Check if we are in backtesting mode, if so, don't send the message
        if self.is_backtesting:
            return

        portfolio_value_display = None
        try:
            if portfolio_value is not None:
                parsed_pv = float(portfolio_value)
                if math.isfinite(parsed_pv):
                    portfolio_value_display = parsed_pv
        except (TypeError, ValueError):
            portfolio_value_display = None
        portfolio_value_f = portfolio_value_display if portfolio_value_display is not None else 0.0

        cash_display = None
        try:
            if cash is not None:
                parsed_cash = float(cash)
                if math.isfinite(parsed_cash):
                    cash_display = parsed_cash
        except (TypeError, ValueError):
            cash_display = None

        # Check if we should hide positions
        if self.hide_positions:
            # Log that we are hiding positions in the account summary
            self.logger.info("Hiding positions because hide_positions is set to True")

            # Set the positions text to hidden
            positions_text = "Positions are hidden"
        else:
            # Get the current positions
            positions = self.get_positions() or []

            # Log the positions
            self.logger.info(f"Positions for send_result_text_to_discord: {positions}")

            # Create the positions text
            positions_details_list = []
            for position in positions:
                if position is None or getattr(position, "asset", None) is None:
                    continue

                # Check if the position asset is the quote asset
                if position.asset == self._quote_asset:
                    last_price = 1
                else:
                    # Get the last price
                    last_price = self.get_last_price(position.asset)

                # Make sure last_price is a number
                if last_price is None or not isinstance(last_price, (int, float, Decimal)):
                    self.logger.info(f"Last price for {position.asset} is not a number: {last_price}")
                    continue

                # Calculate the value of the position. Contract assets use their own
                # multiplier, matching the rule used for portfolio valuation.
                raw_asset_type = getattr(position.asset, "asset_type", "")
                asset_type_key = str(getattr(raw_asset_type, "value", raw_asset_type)).lower()
                if asset_type_key in {"option", "future", "cont_future"}:
                    multiplier = getattr(position.asset, "multiplier", None) or 1
                else:
                    multiplier = 1
                # Quotes and broker quantities may be Decimal or float.
                quantity_f = float(position.quantity) if position.quantity is not None else 0.0
                position_value = quantity_f * float(last_price) * float(multiplier)

                if position_value > 0 and portfolio_value_f > 0:
                    # Calculate the percent of the portfolio that this position represents
                    percent_of_portfolio = position_value / portfolio_value_f
                else:
                    percent_of_portfolio = 0

                # Add the position details to the list
                positions_details_list.append(
                    {
                        "asset": position.asset,
                        "quantity": quantity_f,
                        "value": position_value,
                        "percent_of_portfolio": percent_of_portfolio,
                    }
                )

            # Sort the positions by the percent of the portfolio
            positions_details_list = sorted(positions_details_list, key=lambda x: x["percent_of_portfolio"], reverse=True)

            # Create the positions text
            positions_text = ""
            for position in positions_details_list:
                # positions_text += f"{position.quantity:,.2f} {position.asset} (${position.value:,.0f} or {position.percent_of_portfolio:,.0%})\n"
                positions_text += (
                    f"{position['quantity']:,.2f} {position['asset']} (${position['value']:,.0f} or {position['percent_of_portfolio']:,.0%})\n"
                )

        # Create a message to send to Discord (round the values to 2 decimal places)
        cash_str = f"{cash_display:,.2f}" if cash_display is not None else "N/A"
        portfolio_value_str = f"{portfolio_value_display:,.2f}" if portfolio_value_display is not None else "N/A"
        message = f"""
                **Update for {self._name}**
                **Account Value:** ${portfolio_value_str}
                **Cash:** ${cash_str}
                {returns_text}
                **Positions:**
                {positions_text}
                """

        # Remove any leading whitespace
        # Remove the extra spaces at the beginning of each line
        message = "\n".join(line.lstrip() for line in message.split("\n"))

        # Add self.discord_account_summary_footer to the message
        if hasattr(self, "discord_account_summary_footer") and self.discord_account_summary_footer is not None:
            message += f"{self.discord_account_summary_footer}\n\n"

        # Add powered by Lumiwealth to the message
        message += "[**Powered by 💡 Lumiwealth**](<https://lumiwealth.com>)\n-----------"

        # Send the message to Discord
        self.send_discord_message(message, None)

    def send_account_summary_to_discord(self):
        # Log that we are sending the account summary to Discord
        self.logger.debug("Considering sending account summary to Discord")

        # Check if we are in backtesting mode, if so, don't send the message
        if self.is_backtesting:
            # Log that we are not sending the account summary to Discord
            self.logger.debug("Not sending account summary to Discord because we are in backtesting mode")
            return

        # Check if last_account_summary_dt has been set, if not, set it to None
        if not hasattr(self, "last_account_summary_dt"):
            self.last_account_summary_dt = None

        # Check if we should send an account summary to Discord
        should_send_account_summary = self.should_send_account_summary_to_discord()
        if not should_send_account_summary:
            # Log that we are not sending the account summary to Discord
            return

        try:
            # Log that we are sending the account summary to Discord
            self.logger.info("Sending account summary to Discord")

            # Get the current portfolio value
            portfolio_value = self.get_portfolio_value()

            # Get the current cash
            cash = self.get_cash()

            # Get the datetime
            now = pd.Timestamp(datetime.datetime.now()).tz_localize(_default_pytz())

            # Get the returns
            returns_text, stats_df = self.calculate_returns()

            # Send a spark chart to Discord; isolate chart failures so text summary still delivers
            try:
                self.send_spark_chart_to_discord(stats_df, portfolio_value, now)
            except Exception as chart_exc:
                self.logger.warning(f"Failed to send Discord spark chart ({type(chart_exc).__name__}).")

            # Send the results text to Discord
            self.send_result_text_to_discord(returns_text, portfolio_value, cash)
        except Exception as exc:
            # Discord summary reporting must never crash a live trading iteration.
            # Log only the exception type so transport errors never expose webhook URLs or tokens.
            self.logger.warning(f"Failed to send account summary to Discord ({type(exc).__name__}).")

    def get_stats_from_database(self, stats_table_name, retries=5, delay=5):
        from sqlalchemy.exc import OperationalError

        attempt = 0
        while attempt < retries:
            try:
                # Create or verify the database connection
                if not hasattr(self, 'db_engine') or not self.db_engine:
                    self.db_engine = create_engine(self.db_connection_str)
                else:
                    # Verify the connection
                    with self.db_engine.connect() as conn:
                        conn.execute(text("SELECT 1"))

                # Check if the table exists
                if not inspect(self.db_engine).has_table(stats_table_name):
                    # Log that the table does not exist and we are creating it
                    self.logger.info(f"Table {stats_table_name} does not exist. Creating it now.")

                    # Get the current time in New York
                    ny_tz = _default_pytz()
                    now = datetime.datetime.now(ny_tz)

                    # Create an empty stats dataframe
                    stats_new = pd.DataFrame(
                        {
                            "id": [str(_uuid4())],
                            "datetime": [now],
                            "portfolio_value": [0.0],  # Default or initial value
                            "cash": [0.0],             # Default or initial value
                            "strategy_id": ["INITIAL VALUE"], # Default or initial value
                        }
                    )

                    # Set the index
                    stats_new.set_index("id", inplace=True)

                    # Create the table by saving this empty DataFrame to the database
                    self.to_sql(stats_new, stats_table_name, if_exists='replace', index=True)

                # Load the stats dataframe from the database
                stats_df = pd.read_sql_table(stats_table_name, self.db_engine)
                return stats_df

            except OperationalError as e:
                self.logger.error(f"OperationalError: {e}")
                attempt += 1
                if attempt < retries:
                    self.logger.info(f"Retrying in {delay} seconds and recreating db_engine...")
                    time.sleep(delay)
                    self.db_engine = create_engine(self.db_connection_str)  # Recreate the db_engine
                else:
                    self.logger.error("Max retries reached for get_stats_from_database. Failing operation.")
                    raise

    def to_sql(self, stats_df, stats_table_name, if_exists='replace', index=True, retries=5, delay=5):
        from sqlalchemy.exc import OperationalError

        attempt = 0
        while attempt < retries:
            try:
                stats_df.to_sql(stats_table_name, self.db_engine, if_exists=if_exists, index=index)
                return
            except OperationalError as e:
                self.logger.error(f"OperationalError during to_sql: {e}")
                attempt += 1
                if attempt < retries:
                    self.logger.info(f"Retrying in {delay} seconds and recreating db_engine...")
                    time.sleep(delay)
                    self.db_engine = create_engine(self.db_connection_str)  # Recreate the db_engine
                else:
                    self.logger.error("Max retries reached for to_sql. Failing operation.")
                    raise

    def _scheduled_state_enabled(self):
        if self.is_backtesting:
            return False
        scheduled = str(os.environ.get("LUMIBOT_SCHEDULED_EXECUTION", "")).strip().lower()
        persistent = str(os.environ.get("LUMIBOT_PERSISTENT_STATE_ENABLED", "")).strip().lower()
        if scheduled not in {"1", "true", "yes", "y", "on"} and persistent not in {"1", "true", "yes", "y", "on"}:
            return False
        if str(os.environ.get("LUMIBOT_SCHEDULED_STATE_BACKEND", "")).strip().lower() == "none":
            return False
        return bool(os.environ.get("LUMIBOT_SCHEDULED_STATE_FILE"))

    @staticmethod
    def _chains_cls():
        from lumibot.entities.chains import Chains
        return Chains

    def _get_scheduled_state_lock(self):
        lock = getattr(self, "_scheduled_state_lock", None)
        if lock is None:
            lock = threading.RLock()
            self._scheduled_state_lock = lock
        return lock

    @staticmethod
    def _encode_variable_for_backup(value):
        if isinstance(value, Asset):
            # Plain to_dict JSON loses the type required by position/chart APIs.
            # Tag only actual assets; user dictionaries must remain dictionaries.
            return {"__lumibot_type__": "Asset", "value": value.to_dict()}
        if isinstance(value, datetime.datetime):
            return {"__lumibot_type__": "datetime", "value": value.isoformat()}
        if isinstance(value, datetime.date):
            return {"__lumibot_type__": "date", "value": value.isoformat()}
        if isinstance(value, dict):
            items = list(value.items())
            chains_cls = _Strategy._chains_cls()
            if isinstance(value, chains_cls):
                return {
                    "__lumibot_type__": "Chains",
                    "value": {key: _Strategy._encode_variable_for_backup(nested) for key, nested in items},
                }
            if any(not isinstance(key, (str, int, float, bool, type(None))) for key, _ in items):
                # JSON object keys cannot hold typed envelopes; preserve them as pairs.
                return {
                    "__lumibot_type__": "dict_items",
                    "value": [
                        [_Strategy._encode_variable_for_backup(key), _Strategy._encode_variable_for_backup(nested)]
                        for key, nested in items
                    ],
                }
            encoded = {key: _Strategy._encode_variable_for_backup(nested) for key, nested in items}
            if {key for key, _ in items} == {"__lumibot_type__", "value"}:
                # Escape literal envelopes, including this escape tag itself.
                return {"__lumibot_type__": "dict", "value": encoded}
            return encoded
        if isinstance(value, tuple):
            return {
                "__lumibot_type__": "tuple",
                "value": [_Strategy._encode_variable_for_backup(nested) for nested in value],
            }
        if isinstance(value, set):
            # Snapshot set members to tolerate concurrent in-place mutations from async order callbacks.
            members = list(value)
            # Preserve existing contract for Asset sets (tested as list containers across restarts)
            # while keeping standard identifier/primitive sets intact so .add() never crashes.
            if any(isinstance(nested, Asset) for nested in members):
                return [_Strategy._encode_variable_for_backup(nested) for nested in members]
            encoded_items = [_Strategy._encode_variable_for_backup(nested) for nested in members]
            encoded_items.sort(key=lambda item: _json_dumps(item, sort_keys=True, cls=_safe_json_encoder_class()))
            return {
                "__lumibot_type__": "set",
                "value": encoded_items,
            }
        if isinstance(value, list):
            return [_Strategy._encode_variable_for_backup(nested) for nested in list(value)]
        return value

    @staticmethod
    def _decode_variable_from_backup(value):
        if isinstance(value, dict):
            if set(value.keys()) == {"__lumibot_type__", "value"}:
                if value["__lumibot_type__"] == "dict_items":
                    return {
                        _Strategy._decode_variable_from_backup(key): _Strategy._decode_variable_from_backup(nested)
                        for key, nested in value["value"]
                    }
                if value["__lumibot_type__"] == "dict":
                    return {
                        key: _Strategy._decode_variable_from_backup(nested)
                        for key, nested in value["value"].items()
                    }
                if value["__lumibot_type__"] == "Chains":
                    chains_cls = _Strategy._chains_cls()
                    return chains_cls(
                        {
                            key: _Strategy._decode_variable_from_backup(nested)
                            for key, nested in value["value"].items()
                        }
                    )
                if value["__lumibot_type__"] == "Asset":
                    return Asset.from_dict(value["value"])
                if value["__lumibot_type__"] == "datetime":
                    return datetime.datetime.fromisoformat(value["value"])
                if value["__lumibot_type__"] == "date":
                    return datetime.datetime.strptime(value["value"], "%Y-%m-%d").date()
                if value["__lumibot_type__"] == "tuple":
                    return tuple(_Strategy._decode_variable_from_backup(nested) for nested in value["value"])
                if value["__lumibot_type__"] == "set":
                    return {_Strategy._decode_variable_from_backup(nested) for nested in value["value"]}
            return {key: _Strategy._decode_variable_from_backup(nested) for key, nested in value.items()}
        if isinstance(value, list):
            return [_Strategy._decode_variable_from_backup(nested) for nested in value]
        return value

    @classmethod
    def _serialize_variables_for_backup(cls, variables):
        return _json_dumps(
            {key: cls._encode_variable_for_backup(value) for key, value in variables.items()},
            sort_keys=True,
            cls=_safe_json_encoder_class(),
        )

    @classmethod
    def _deserialize_variables_from_backup(cls, json_data, initialized_variables=None):
        data = _json_loads(json_data)
        if not isinstance(data, dict):
            raise ValueError("Variables backup must contain a JSON object")
        decoded = {key: cls._decode_variable_from_backup(value) for key, value in data.items()}
        return cls._restore_legacy_assets(decoded, initialized_variables)

    @classmethod
    def _restore_legacy_assets(cls, saved, initialized):
        # The initialized type is the schema. Never guess from a ticker or from
        # a dictionary's field names alone: user metadata can have that shape.
        if isinstance(initialized, Asset) and isinstance(saved, dict):
            expected_keys = set(initialized.to_dict())
            optional_keys = {"leverage", "auto_expiry", "explicit_multiplier", "auto_synced_multiplier"}
            # Historical serializers omitted some optional fields; newer ones may record multiplier provenance.
            if not expected_keys - optional_keys <= set(saved) <= expected_keys | optional_keys:
                raise ValueError("Legacy instrument state does not match the Asset schema")
            return Asset.from_dict(saved)
        if isinstance(saved, dict) and isinstance(initialized, dict):
            return {key: cls._restore_legacy_assets(value, initialized.get(key)) for key, value in saved.items()}
        if isinstance(initialized, set) and isinstance(saved, list):
            return {cls._restore_legacy_assets(value, None) for value in saved}
        if isinstance(saved, (list, tuple)) and isinstance(initialized, (list, tuple)):
            restored = [cls._restore_legacy_assets(value, initialized[index] if index < len(initialized) else None)
                        for index, value in enumerate(saved)]
            return tuple(restored) if isinstance(saved, tuple) else restored
        return saved

    def _checkpoint_order_ownership(self):
        exporter = getattr(getattr(self, "broker", None), "export_order_state", None)
        if callable(exporter):
            state = exporter(self._name)
            if isinstance(state, dict):
                # Keep typed order internals separate from user-variable
                # walkers and legacy dictionary/date coercion.
                self.vars.set("_lumibot_order_state", _json_dumps(state))

    def _restore_order_ownership(self):
        state = self.vars.all().get("_lumibot_order_state")
        restorer = getattr(getattr(self, "broker", None), "restore_order_state", None)
        if state is not None and callable(restorer):
            # The checkpoint lives in this strategy's own variable backup. Without a
            # launcher-set order_ownership_id it is restored when broker, account and strategy
            # name match (a plain restart). With an id, the id must match too. Two running
            # instances with the same name sharing one variable store are not supported.
            account_identity = getattr(self.broker, "_order_checkpoint_account_identity", lambda: None)()
            if account_identity is None:
                if not getattr(self, "_unbound_order_checkpoint_logged", False):
                    self.logger.warning("Order checkpoint not restored automatically: no stable account identity")
                    self._unbound_order_checkpoint_logged = True
                return
            if isinstance(state, str):
                state = _json_loads(state)
            try:
                restorer(state, self._name)
            except ValueError as exc:
                self.logger.warning("Order checkpoint not restored: %s", exc)

    def _load_variables_from_scheduled_state_file(self):
        state_file = os.environ.get("LUMIBOT_SCHEDULED_STATE_FILE")
        if not state_file:
            return

        with _Strategy._get_scheduled_state_lock(self):
            # A resident live process owns in-memory self.vars after its initial boot restore.
            # Reloading the local disk snapshot on later iterations overwrites mutations written
            # by async order callbacks (such as on_filled_order hedge guards) between iterations.
            if getattr(self, "_scheduled_state_loaded_once", False):
                return

            try:
                with open(state_file, "r", encoding="utf-8") as f:
                    original_json = f.read()
                decoded = self._deserialize_variables_from_backup(original_json)
                data = self._restore_legacy_assets(decoded, self.vars.all())
                if self._serialize_variables_for_backup(decoded) != self._serialize_variables_for_backup(data):
                    # Preserve original bytes before any variable or state write.
                    digest = hashlib.sha256(original_json.encode("utf-8")).hexdigest()
                    backup_path = f"{state_file}.legacy-{digest}.bak"
                    try:
                        fd = os.open(backup_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    except FileExistsError:
                        with open(backup_path, "r", encoding="utf-8") as backup:
                            if backup.read() != original_json:
                                raise ValueError("Legacy state backup does not match original bytes")
                    else:
                        with os.fdopen(fd, "w", encoding="utf-8") as backup:
                            backup.write(original_json)
            except FileNotFoundError:
                self._scheduled_state_loaded_once = True
                self.logger.info("Scheduled state file does not exist yet. Not restoring variables.")
                return

            for key, value in data.items():
                self.vars.set(key, value)

            self._restore_order_ownership()
            self._last_backup_state = self._serialize_variables_for_backup(self.vars.all())
            self._scheduled_state_loaded_once = True
            self.logger.info("Variables loaded successfully from scheduled state file")

    def _backup_variables_to_scheduled_state_file(self):
        state_file = os.environ.get("LUMIBOT_SCHEDULED_STATE_FILE")
        if not state_file:
            return

        with _Strategy._get_scheduled_state_lock(self):
            vars_payload = dict(self.vars.all())
            # Prune orphan `_agent_runtime_state` when the current strategy revision registers no
            # AI agents (prevents stale multi-hundred-KB agent history blobs from persisting across
            # strategy revisions after agents are removed).
            if "_agent_runtime_state" in vars_payload:
                agents_mgr = getattr(self, "_agents_manager", None) or getattr(self, "_agents", None)
                registered_agents = getattr(agents_mgr, "_agents", None) if agents_mgr is not None else None
                if not registered_agents:
                    vars_payload.pop("_agent_runtime_state", None)
                    try:
                        self.vars.delete("_agent_runtime_state")
                    except Exception:
                        try:
                            del self.vars._data["_agent_runtime_state"]
                        except Exception:
                            pass

            state_json = None
            for attempt in range(5):
                try:
                    state_json = self._serialize_variables_for_backup(vars_payload)
                    break
                except RuntimeError as exc:
                    if "changed size during iteration" in str(exc) and attempt < 4:
                        vars_payload = dict(self.vars.all())
                        continue
                    raise
            if state_json == self._last_backup_state:
                self.logger.info("No variables changed. Not backing up scheduled state.")
                return

            state_dir = os.path.dirname(state_file)
            if state_dir:
                os.makedirs(state_dir, exist_ok=True)
            tmp_path = f"{state_file}.{os.getpid()}.{_uuid4().hex}.tmp"
            fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(state_json)
                os.replace(tmp_path, state_file)
                os.chmod(state_file, 0o600)
            except Exception:
                try:
                    os.unlink(tmp_path)
                except FileNotFoundError:
                    pass
                raise

            self._last_backup_state = state_json
            self.logger.info("Variables backed up successfully to scheduled state file")

    def backup_variables_to_db(self):
        if self.is_backtesting:
            return

        if self._scheduled_state_enabled():
            try:
                self._checkpoint_order_ownership()
                self._backup_variables_to_scheduled_state_file()
            except Exception as e:
                self.logger.error(f"Error backing up variables to scheduled state file: {e}", exc_info=True)
            return

        if not hasattr(self, "db_connection_str") or self.db_connection_str is None or self.db_connection_str == "" or not self.should_backup_variables_to_database:
            return

        self._checkpoint_order_ownership()
        # Ensure we have a self.db_engine
        if not hasattr(self, 'db_engine') or not self.db_engine:
            self.db_engine = create_engine(self.db_connection_str)

        # Get the current time in New York
        ny_tz = _default_pytz()
        now = datetime.datetime.now(ny_tz)

        if not inspect(self.db_engine).has_table(self.backup_table_name):
            # Log that the table does not exist and we are creating it
            self.logger.info(f"Table {self.backup_table_name} does not exist. Creating it now.")

            # Create an empty stats dataframe
            stats_new = pd.DataFrame(
                {
                    "id": [str(_uuid4())],
                    "last_updated": [now],
                    "variables": ["INITIAL VALUE"],
                    "strategy_id": ["INITIAL VALUE"]
                }
            )

            # Set the index
            stats_new.set_index("id", inplace=True)

            # Create the table by saving this empty DataFrame to the database
            stats_new.to_sql(self.backup_table_name, self.db_engine, if_exists='replace', index=True)

        try:
            data_to_save = self.vars.all()
            current_state = self._serialize_variables_for_backup(data_to_save)
            if current_state == self._last_backup_state:
                self.logger.info("No variables changed. Not backing up.")
                return
            if data_to_save:
                json_data_to_save = current_state
                with self.db_engine.connect() as connection:
                    with connection.begin():
                        # Check if the row exists
                        check_query = text(f"""
                            SELECT 1 FROM {self.backup_table_name} WHERE strategy_id = :strategy_id
                        """)
                        result = connection.execute(check_query, {'strategy_id': self._name}).fetchone()

                        if result:
                            # Update the existing row
                            update_query = text(f"""
                                UPDATE {self.backup_table_name}
                                SET last_updated = :last_updated, variables = :variables
                                WHERE strategy_id = :strategy_id
                            """)
                            connection.execute(update_query, {
                                'last_updated': now,
                                'variables': json_data_to_save,
                                'strategy_id': self._name
                            })
                        else:
                            # Insert a new row
                            insert_query = text(f"""
                                INSERT INTO {self.backup_table_name} (id, last_updated, variables, strategy_id)
                                VALUES (:id, :last_updated, :variables, :strategy_id)
                            """)
                            connection.execute(insert_query, {
                                'id': str(_uuid4()),
                                'last_updated': now,
                                'variables': json_data_to_save,
                                'strategy_id': self._name
                            })

                self._last_backup_state = current_state
                self.logger.info("Variables backed up successfully")
            else:
                self.logger.info("No variables to back up")

        except Exception as e:
            self.logger.error(f"Error backing up variables to DB: {e}", exc_info=True)

    def load_variables_from_db(self):
        if self.is_backtesting:
            return

        if self._scheduled_state_enabled():
            try:
                self._load_variables_from_scheduled_state_file()
            except Exception as e:
                self.logger.error(f"Error loading variables from scheduled state file: {e}", exc_info=True)
            return
    
        if not hasattr(self, "db_connection_str") or self.db_connection_str is None or not self.should_backup_variables_to_database:
            return
    
        try:
            if not hasattr(self, 'db_engine') or not self.db_engine:
                self.db_engine = create_engine(self.db_connection_str)
    
            # Check if backup table exists
            inspector = inspect(self.db_engine)
            if not inspector.has_table(self.backup_table_name):
                self.logger.info(f"Backup for {self._name} does not exist in the database. Not restoring")
                return
    
            # Query the latest entry from the backup table
            query = text(
                f'SELECT * FROM {self.backup_table_name} WHERE strategy_id = :strategy_id ORDER BY last_updated DESC LIMIT 1'
            )
    
            params = {'strategy_id': self._name}
            df = pd.read_sql_query(query, self.db_engine, params=params)
    
            if df.empty:
                self.logger.debug("No data found in the backup")
                return
    
            json_data = df['variables'].iloc[0]

            import re

            iso_dt_re = re.compile(r"^\d{4}-\d{2}-\d{2}T")      # datetime prefix
            iso_date_re = re.compile(r"^\d{4}-\d{2}-\d{2}$")    # date only

            def _coerce_value(v):
                if not isinstance(v, str):
                    return v

                # ISO datetime (support trailing Z)
                if iso_dt_re.match(v):
                    try:
                        v2 = v.replace("Z", "+00:00") if v.endswith("Z") else v
                        return datetime.datetime.fromisoformat(v2)
                    except Exception:
                        return v

                # ISO date (YYYY-MM-DD)
                if iso_date_re.match(v):
                    try:
                        return datetime.datetime.strptime(v, "%Y-%m-%d").date()
                    except Exception:
                        return v

                return v

            def _coerce_legacy_dates(value):
                # Keep the database's historical date-string behavior, but only
                # after typed entities are decoded so Asset expiration stays valid.
                if isinstance(value, dict):
                    return {key: _coerce_value(_coerce_legacy_dates(nested)) for key, nested in value.items()}
                if isinstance(value, list):
                    return [_coerce_legacy_dates(nested) for nested in value]
                if isinstance(value, tuple):
                    return tuple(_coerce_legacy_dates(nested) for nested in value)
                return value

            data = _coerce_legacy_dates(self._deserialize_variables_from_backup(json_data, self.vars.all()))
    
            # Update self.vars dictionary
            for key, value in data.items():
                self.vars.set(key, value)
    
            self._restore_order_ownership()
            current_state = self._serialize_variables_for_backup(self.vars.all())
            self._last_backup_state = current_state
    
            self.logger.info("Variables loaded successfully from database")
    
        except Exception as e:
            self.logger.error(f"Error loading variables from database: {e}", exc_info=True)

    def calculate_returns(self):
        # Check if we are in backtesting mode, if so, don't send the message
        if self.is_backtesting:
            return

        # Calculate the return over the past 24 hours, 7 days, and 30 days using the stats dataframe

        # Get the current time in New York
        ny_tz = _default_pytz()

        # Get the datetime
        now = datetime.datetime.now(ny_tz)

        # Load the stats dataframe from the database
        stats_df = self.get_stats_from_database(STATS_TABLE_NAME)

        # Only keep the stats for this strategy ID
        stats_df = stats_df.loc[stats_df["strategy_id"] == self.strategy_id]

        # Convert the datetime column to a datetime
        stats_df["datetime"] = pd.to_datetime(stats_df["datetime"])  # , utc=True)

        # Check if the datetime column is timezone-aware
        if stats_df['datetime'].dt.tz is None:
            # If the datetime is timezone-naive, directly localize it to "America/New_York"
            stats_df["datetime"] = stats_df["datetime"].dt.tz_localize(_default_pytz(), ambiguous='infer')
        else:
            # If the datetime is already timezone-aware, first remove timezone and then localize
            stats_df["datetime"] = stats_df["datetime"].dt.tz_localize(None)
            stats_df["datetime"] = stats_df["datetime"].dt.tz_localize(_default_pytz(), ambiguous='infer')

        # Get the stats
        stats_new = pd.DataFrame(
            {
                "id": str(_uuid4()),
                "datetime": [now],
                "portfolio_value": [self.get_portfolio_value()],
                "cash": [self.get_cash()],
                "strategy_id": [self.strategy_id],
            }
        )

        # Set the index
        stats_new.set_index("id", inplace=True)

        # Add the new stats to the existing stats
        stats_df = pd.concat([stats_df, stats_new])

        # # Convert the datetime column to eastern time
        stats_df["datetime"] = stats_df["datetime"].dt.tz_convert(_default_pytz())

        # Remove any duplicate rows
        stats_df = stats_df[~stats_df["datetime"].duplicated(keep="last")]

        # Sort the stats by the datetime column
        stats_df = stats_df.sort_values("datetime")

        # Set the strategy ID column to be the strategy ID
        stats_df["strategy_id"] = self.strategy_id

        # Index should be a uuid, fill the index with uuids
        if "id" not in stats_df.columns:
            stats_df["id"] = [str(_uuid4()) for _ in range(len(stats_df))]
        else:
            stats_df.loc[pd.isna(stats_df["id"]), "id"] = [
                str(_uuid4()) for _ in range(len(stats_df.loc[pd.isna(stats_df["id"])]))
            ]

        # Set id as the index
        stats_df = stats_df.set_index("id")

        def _safe_return_and_delta(current_val, base_val):
            try:
                cur_f = float(current_val)
                base_f = float(base_val)
            except (TypeError, ValueError):
                return None, None, None
            if not (math.isfinite(cur_f) and math.isfinite(base_f)) or base_f == 0.0:
                return None, None, None
            return ((cur_f / base_f) - 1.0) * 100.0, cur_f - base_f, base_f

        # Check that the stats dataframe has at least 1 row and contains the portfolio_value column
        if stats_df.shape[0] > 0 and "portfolio_value" in stats_df.columns:
            # Save the stats to the database
            self.to_sql(stats_new, STATS_TABLE_NAME, "append", index=True)

            # Get the current portfolio value
            portfolio_value = self.get_portfolio_value()

            # Initialize the results
            results_text = ""

            # Add results for the past 24 hours
            # Get the datetime 24 hours ago
            datetime_24_hours_ago = now - pd.Timedelta(days=1)
            # Get the df for the past 24 hours
            stats_past_24_hours = stats_df.loc[stats_df["datetime"] >= datetime_24_hours_ago]
            # Check if there are any stats for the past 24 hours
            if stats_past_24_hours.shape[0] > 0:
                # Get the portfolio value 24 hours ago
                portfolio_value_24_hours_ago = stats_past_24_hours.iloc[0]["portfolio_value"]
                return_24_hours, delta_24_hours, _ = _safe_return_and_delta(
                    portfolio_value, portfolio_value_24_hours_ago
                )
                if return_24_hours is not None:
                    # Add the return to the results
                    results_text += f"**24 hour Return:** {return_24_hours:,.2f}% (${delta_24_hours:,.2f} change)\n"

            # Add results for the past 7 days
            # Get the datetime 7 days ago
            datetime_7_days_ago = now - pd.Timedelta(days=7)
            # First check if we have stats that are at least 7 days old
            if stats_df["datetime"].min() < datetime_7_days_ago:
                # Get the df for the past 7 days
                stats_past_7_days = stats_df.loc[stats_df["datetime"] >= datetime_7_days_ago]
                # Check if there are any stats for the past 7 days
                if stats_past_7_days.shape[0] > 0:
                    # Get the portfolio value 7 days ago
                    portfolio_value_7_days_ago = stats_past_7_days.iloc[0]["portfolio_value"]
                    return_7_days, delta_7_days, _ = _safe_return_and_delta(
                        portfolio_value, portfolio_value_7_days_ago
                    )
                    if return_7_days is not None:
                        # Add the return to the results
                        results_text += f"**7 day Return:** {return_7_days:,.2f}% (${delta_7_days:,.2f} change)\n"

                    # If we are up more than pct_up_threshold over the past 7 days, send a message to Discord
                    PERCENT_UP_THRESHOLD = 3
                    if return_7_days and return_7_days > PERCENT_UP_THRESHOLD:
                        # Create a message to send to Discord
                        message = f"""
                                🚀 {self._name} is up {return_7_days:,.2f}% in 7 days.
                                """

                        # Remove any leading whitespace
                        # Remove the extra spaces at the beginning of each line
                        message = "\n".join(line.lstrip() for line in message.split("\n"))

                        # Send the message to Discord
                        self.send_discord_message(message, silent=False)

            # Add results for the past 30 days
            # Get the datetime 30 days ago
            datetime_30_days_ago = now - pd.Timedelta(days=30)
            # First check if we have stats that are at least 30 days old
            if stats_df["datetime"].min() < datetime_30_days_ago:
                # Get the df for the past 30 days
                stats_past_30_days = stats_df.loc[stats_df["datetime"] >= datetime_30_days_ago]
                # Check if there are any stats for the past 30 days
                if stats_past_30_days.shape[0] > 0:
                    # Get the portfolio value 30 days ago
                    portfolio_value_30_days_ago = stats_past_30_days.iloc[0]["portfolio_value"]
                    return_30_days, delta_30_days, _ = _safe_return_and_delta(
                        portfolio_value, portfolio_value_30_days_ago
                    )
                    if return_30_days is not None:
                        # Add the return to the results
                        results_text += f"**30 day Return:** {return_30_days:,.2f}% (${delta_30_days:,.2f} change)\n"

            # Get inception date
            inception_date = stats_df["datetime"].min()

            # Inception date text
            inception_date_text = f"{inception_date.strftime('%b %d, %Y')}"

            # Add results since inception
            # Get the portfolio value at inception
            portfolio_value_inception = stats_df.iloc[0]["portfolio_value"]
            return_since_inception, delta_inception, base_inception = _safe_return_and_delta(
                portfolio_value, portfolio_value_inception
            )
            if return_since_inception is not None:
                # Add the return to the results
                results_text += f"**Since Inception ({inception_date_text}):** {return_since_inception:,.2f}% (started at ${base_inception:,.2f}, now ${delta_inception:,.2f} change)\n"

            return results_text, stats_df

        else:
            return "Not enough data to calculate returns", stats_df

    @property
    def cash(self):
        """Returns the current cash. This is the money that is not used for positions or
        orders (in other words, the money that is available to buy new assets, or cash).

        This property is updated whenever a transaction was filled by the broker or when dividends
        are paid.

        Crypto currencies are a form of cash. Therefore cash will always be zero.

        Returns
        -------
        cash : float
            The current cash.

        Example
        -------
        >>> # Get the current cash available in the account
        >>> self.log_message(self.cash)
        """

        self.update_broker_balances(force_update=False)

        cash_position = self.get_position(self._quote_asset)
        quantity = cash_position.quantity if cash_position else None

        # This is not really true:
        # if quantity is None:
        #     self._set_cash_position(0)
        #     quantity = 0

        if isinstance(quantity, Decimal):
            quantity = float(quantity)
        elif quantity is None: # Ensure we return a float if cash position doesn't exist
            quantity = 0.0

        return quantity
