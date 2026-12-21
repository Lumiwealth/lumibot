import copy
import os
import pickle
import re
import tempfile
import threading
import time
import random
from collections import OrderedDict
from pathlib import Path
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import yfinance as yf
from fp.fp import FreeProxy

from ..constants import LUMIBOT_CACHE_FOLDER, LUMIBOT_DEFAULT_PYTZ
from .lumibot_logger import get_logger
from .helpers import get_lumibot_datetime, safe_tz_localize

logger = get_logger(__name__)

INFO_DATA = "info"


def _cache_file_name(symbol, data_type, auto_adjust=False):
    """Keep adjusted and unadjusted Yahoo caches separate while preserving legacy unadjusted filenames."""
    normalized_type = data_type.lower()
    if normalized_type == INFO_DATA or not auto_adjust:
        return f"{symbol}_{normalized_type}.pickle"
    return f"{symbol}_{normalized_type}_adjusted.pickle"


class _YahooData:
    def __init__(self, symbol, type, data, auto_adjust=False):
        self.symbol = symbol
        self.type = type.lower()
        self.data = data
        self.auto_adjust = bool(auto_adjust)
        self.file_name = _cache_file_name(symbol, type, auto_adjust=auto_adjust)

    def is_up_to_date(self, last_needed_datetime=None):
        if last_needed_datetime is None:
            last_needed_datetime = get_lumibot_datetime()

        if self.type == '1d':
            last_needed_date = last_needed_datetime.date()
            last_day = self.data.index[-1].to_pydatetime().date()

            # ip_up_to_date will always return False on holidays even though
            # the data is up-to-date because the market is still closed
            return last_day >= last_needed_date

        if self.type == INFO_DATA:
            if self.data.get("error"):
                return False

            last_needed_date = last_needed_datetime.date()
            last_day = self.data.get("last_update").date()

            return last_day >= last_needed_date

        return False


class YahooHelper:
    # =========Internal initialization parameters and methods============

    CACHING_ENABLED = False
    # Temporarily disable FreeProxy by setting this to False
    YAHOO_FREE_PROXY_ENABLED = False  # os.environ.get("YAHOO_FREE_PROXY_ENABLED", "True") == "True"
    LUMIBOT_YAHOO_CACHE_FOLDER = os.path.join(LUMIBOT_CACHE_FOLDER, "yahoo")

    if not os.path.exists(LUMIBOT_YAHOO_CACHE_FOLDER):
        try:
            os.makedirs(LUMIBOT_YAHOO_CACHE_FOLDER)
            CACHING_ENABLED = True
        except Exception as e:
            pass
    else:
        CACHING_ENABLED = True

    @staticmethod
    def sleep_and_get_proxy():
        """
        This sleeps and optionally returns a proxy if PROXY_ENABLED is True, otherwise returns None.
        The most important thing this does is sleep. This prevents rate limiting by yahoo.
        """
        time.sleep(random.uniform(2, 5))

        if YahooHelper.YAHOO_FREE_PROXY_ENABLED:
            return FreeProxy(timeout=5).get()
        return None

    # ====================Caching methods=================================

    # In-memory cache of loaded pickle files keyed by pickle_file_path -> (mtime_ns, size, _YahooData)
    # Prevents thousands of repeated disk pickle.load() calls per minute in backtests (e.g. ^IRX).
    # Canonical cached objects stay private; public callers always receive isolated copies so
    # mutating consumers (e.g. YahooData._append_data deleting Adj Close) cannot corrupt cached frames.
    _CACHE_LOCK = threading.RLock()
    _RISK_FREE_LIVE_LOCK = threading.Lock()
    _RISK_FREE_LIVE_CACHE = None
    _RISK_FREE_LIVE_TTL_SECONDS = 900.0
    _PICKLE_MEM_CACHE = OrderedDict()
    _PICKLE_MEM_CACHE_MAX = 256
    _FORMATTED_DF_CACHE = OrderedDict()
    _FORMATTED_DF_CACHE_MAX = 256
    _RISK_FREE_INDEX_CACHE = None

    @staticmethod
    def _clone_yahoo_data(yahoo_data):
        if yahoo_data is None:
            return None
        data = yahoo_data.data
        if isinstance(data, pd.DataFrame):
            cloned_data = data.copy(deep=True)
        elif isinstance(data, (dict, list, set)):
            cloned_data = copy.deepcopy(data)
        else:
            cloned_data = data
        return _YahooData(yahoo_data.symbol, yahoo_data.type, cloned_data, auto_adjust=getattr(yahoo_data, "auto_adjust", False))

    @staticmethod
    def _put_pickle_mem_cache(pickle_file_path, mtime_ns, size, yahoo_data):
        with YahooHelper._CACHE_LOCK:
            cache = YahooHelper._PICKLE_MEM_CACHE
            cache[pickle_file_path] = (mtime_ns, size, yahoo_data)
            cache.move_to_end(pickle_file_path)
            while len(cache) > YahooHelper._PICKLE_MEM_CACHE_MAX:
                cache.popitem(last=False)

    @staticmethod
    def _check_pickle_file_cached(symbol, type, auto_adjust=False):
        if YahooHelper.CACHING_ENABLED:
            file_name = _cache_file_name(symbol, type, auto_adjust=auto_adjust)
            pickle_file_path = os.path.join(YahooHelper.LUMIBOT_YAHOO_CACHE_FOLDER, file_name)

            # CI/prod-like backtests start with empty disks. If the remote S3 cache is enabled,
            # hydrate the Yahoo pickle before deciding it's a cache miss (keeps runs deterministic
            # and avoids unnecessary Yahoo throttling sleeps).
            with YahooHelper._CACHE_LOCK:
                cached_mem = YahooHelper._PICKLE_MEM_CACHE.get(pickle_file_path)
                if cached_mem is not None:
                    try:
                        st = os.stat(pickle_file_path)
                        if st.st_mtime_ns == cached_mem[0] and st.st_size == cached_mem[1]:
                            YahooHelper._PICKLE_MEM_CACHE.move_to_end(pickle_file_path)
                            return cached_mem[2]
                    except OSError:
                        YahooHelper._PICKLE_MEM_CACHE.pop(pickle_file_path, None)

            try:
                from lumibot.tools.backtest_cache import get_backtest_cache

                cache = get_backtest_cache()
                if cache is not None and cache.enabled and not os.path.exists(pickle_file_path):
                    cache.ensure_local_file(Path(pickle_file_path))
            except Exception:
                pass

            with YahooHelper._CACHE_LOCK:
                if os.path.exists(pickle_file_path):
                    try:
                        st = os.stat(pickle_file_path)
                        with open(pickle_file_path, "rb") as f:
                            loaded = pickle.load(f)
                        YahooHelper._put_pickle_mem_cache(
                            pickle_file_path, st.st_mtime_ns, st.st_size, loaded
                        )
                        return loaded
                    except Exception as e:
                        logger.error("Error while loading pickle file %s: %s" % (pickle_file_path, e))
                        # Remove the file because it is corrupted.  This will enable re-download.
                        YahooHelper._PICKLE_MEM_CACHE.pop(pickle_file_path, None)
                        try:
                            os.remove(pickle_file_path)
                        except FileNotFoundError:
                            pass
                        return None

        return None

    @staticmethod
    def check_pickle_file(symbol, type, auto_adjust=False):
        loaded = YahooHelper._check_pickle_file_cached(symbol, type, auto_adjust=auto_adjust)
        return YahooHelper._clone_yahoo_data(loaded)

    @staticmethod
    def dump_pickle_file(symbol, type, data, auto_adjust=False):
        if YahooHelper.CACHING_ENABLED:
            yahoo_data = _YahooData(symbol, type, data, auto_adjust=auto_adjust)
            file_name = _cache_file_name(symbol, type, auto_adjust=auto_adjust)
            cache_dir = YahooHelper.LUMIBOT_YAHOO_CACHE_FOLDER
            os.makedirs(cache_dir, exist_ok=True)
            pickle_file_path = os.path.join(cache_dir, file_name)
            with YahooHelper._CACHE_LOCK:
                tmp_path = None
                try:
                    with tempfile.NamedTemporaryFile(
                        mode="wb",
                        dir=cache_dir,
                        prefix=".tmp_",
                        suffix=".pickle",
                        delete=False,
                    ) as f:
                        tmp_path = f.name
                        pickle.dump(yahoo_data, f)
                        f.flush()
                    os.replace(tmp_path, pickle_file_path)
                    tmp_path = None
                finally:
                    if tmp_path is not None:
                        try:
                            os.remove(tmp_path)
                        except OSError:
                            pass
                try:
                    st = os.stat(pickle_file_path)
                    # Store an isolated copy under the same bounded LRU policy as disk loads.
                    YahooHelper._put_pickle_mem_cache(
                        pickle_file_path,
                        st.st_mtime_ns,
                        st.st_size,
                        YahooHelper._clone_yahoo_data(yahoo_data),
                    )
                except OSError:
                    YahooHelper._PICKLE_MEM_CACHE.pop(pickle_file_path, None)
            try:
                from lumibot.tools.backtest_cache import get_backtest_cache

                cache = get_backtest_cache()
                if cache is not None and cache.enabled:
                    cache.on_local_update(Path(pickle_file_path))
            except Exception:
                pass

    # ====================Formatters methods===============================

    @staticmethod
    def _format_df_uncached(df, auto_adjust):
        # Check if df is empty
        if df is None or df.empty:
            return df

        if auto_adjust:
            formatted = df.copy()
            # Modern yfinance returns adjusted OHLC directly when auto_adjust=True.
            # Only translate legacy Adj Open/High/Low/Close columns when the complete set exists.
            adjusted_columns = {"Adj Open", "Adj High", "Adj Low", "Adj Close"}
            if adjusted_columns.issubset(formatted.columns):
                formatted = formatted.drop(columns=["Open", "High", "Low", "Close"], errors="ignore")
                formatted = formatted.rename(
                    columns={
                        "Adj Close": "Close",
                        "Adj Open": "Open",
                        "Adj High": "High",
                        "Adj Low": "Low",
                    }
                )
            return formatted
        drop_cols = [col for col in ("Adj Open", "Adj High", "Adj Low") if col in df.columns]
        if drop_cols:
            return df.drop(columns=drop_cols)
        return df.copy()

    @staticmethod
    def _format_df_cached(df, auto_adjust):
        """Memoized formatter strictly for privately owned read-only cached frames."""
        if df is None or df.empty:
            return df

        cache_key = (id(df), bool(auto_adjust))
        cached = YahooHelper._FORMATTED_DF_CACHE.get(cache_key)
        if cached is not None and cached[0] is df and cached[1] == len(df):
            YahooHelper._FORMATTED_DF_CACHE.move_to_end(cache_key)
            return cached[2]

        formatted = YahooHelper._format_df_uncached(df, auto_adjust)
        YahooHelper._FORMATTED_DF_CACHE[cache_key] = (df, len(df), formatted)
        YahooHelper._FORMATTED_DF_CACHE.move_to_end(cache_key)
        while len(YahooHelper._FORMATTED_DF_CACHE) > YahooHelper._FORMATTED_DF_CACHE_MAX:
            YahooHelper._FORMATTED_DF_CACHE.popitem(last=False)
        return formatted

    @staticmethod
    def format_df(df, auto_adjust):
        # Never memoize public inputs by object identity: callers may mutate df in place.
        return YahooHelper._format_df_uncached(df, auto_adjust)

    @staticmethod
    def process_df(df, asset_info=None):
        df = df.dropna().copy()

        # If the df is empty, return it
        if df.empty:
            return df

        # Ensure data is sorted by index before any other processing
        df.sort_index(inplace=True)

        if df.index.tzinfo is None:
            df.index = pd.to_datetime(df.index).tz_localize(LUMIBOT_DEFAULT_PYTZ)
        else:
            df.index = df.index.tz_convert(LUMIBOT_DEFAULT_PYTZ)

        return df

    # ===================Data download method=============================

    @staticmethod
    def download_symbol_info(symbol):
        proxy = YahooHelper.sleep_and_get_proxy()
        if proxy:
            yf.set_config(proxy=proxy)
        ticker = yf.Ticker(symbol)

        try:
            info = ticker.info
        except Exception as e:
            logger.debug(f"Error while downloading symbol info for {symbol}, setting info to None for now.")
            logger.debug(e)
            return {
                "ticker": symbol,
                "last_update": get_lumibot_datetime(),
                "error": True,
                "info": None,
            }

        return {
            "ticker": ticker.ticker,
            "last_update": get_lumibot_datetime(),
            "error": False,
            "info": info,
        }

    @staticmethod
    def get_symbol_info(symbol):
        proxy = YahooHelper.sleep_and_get_proxy()
        if proxy:
            yf.set_config(proxy=proxy)
        ticker = yf.Ticker(symbol)
        return ticker.info

    @staticmethod
    def get_symbol_last_price(symbol):
        proxy = YahooHelper.sleep_and_get_proxy()
        if proxy:
            yf.set_config(proxy=proxy)
        ticker = yf.Ticker(symbol)

        # Get the last price from the history
        df = ticker.history(period="7d", auto_adjust=False)
        if df.empty:
            return None

        return df["Close"].iloc[-1]

    @staticmethod
    def download_symbol_data(symbol, interval="1d", auto_adjust=False):
        """
        Attempts to download historical data from yfinance for the specified symbol and interval.
        Retries on empty/None data in case of transient rate limits.
        An exhausted retry returns unknown data; it does not blacklist a valid symbol.
        If symbol info is unavailable, we just skip timezone adjustments (do not return None).
        """

        ticker = yf.Ticker(symbol)

        # --- HISTORICAL DATA RETRY LOGIC ---
        max_retries = 3
        sleep_sec = 1
        df = None

        for attempt in range(1, max_retries + 1):
            try:
                proxy = YahooHelper.sleep_and_get_proxy()
                if proxy:
                    yf.set_config(proxy=proxy)
                if interval == "1m":
                    df = ticker.history(
                        interval=interval,
                        start=get_lumibot_datetime() - timedelta(days=7),
                        auto_adjust=auto_adjust,
                    )
                elif interval == "15m":
                    df = ticker.history(
                        interval=interval,
                        start=get_lumibot_datetime() - timedelta(days=60),
                        auto_adjust=auto_adjust,
                    )
                else:
                    df = ticker.history(
                        interval=interval,
                        period="max",
                        auto_adjust=auto_adjust,
                    )
            except Exception as e:
                logger.debug(f"{symbol}: Exception from ticker.history(): {e}")
                if attempt < max_retries:
                    logger.debug(f"{symbol}: Attempt {attempt} failed. Sleeping {sleep_sec}s, then retry.")
                    time.sleep(sleep_sec)
                    sleep_sec *= 2
                    continue
                else:
                    logger.debug(f"{symbol}: All {max_retries} attempts failed. Leaving retryable.")
                    return None

            if df is None or df.empty:
                logger.debug(f"{symbol}: Attempt {attempt} returned empty or None data.")
                if attempt < max_retries:
                    logger.debug(f"{symbol}: Sleeping {sleep_sec}s, then retry.")
                    time.sleep(sleep_sec)
                    sleep_sec *= 2
                else:
                    logger.debug(f"{symbol}: Data still empty after {max_retries} attempts. Leaving retryable.")
                    return None
            else:
                # Successfully got data, so break out of the loop
                break

        # --- SYMBOL INFO (OPTIONAL) ---
        info = None
        try:
            info = YahooHelper.get_symbol_info(symbol)
        except Exception as e:
            logger.debug(f"{symbol}: Exception from get_symbol_info(): {e}")

        # If we have valid info, handle timezone adjustments.
        # Using sub_info to avoid accessing .get() on None.
        if info and isinstance(info, dict):
            sub_info = info.get("info", {})
            if isinstance(sub_info, dict):
                market = sub_info.get("market", "")
                tz_name = sub_info.get("exchangeTimezoneName", None)

                # US market
                if market == "us_market" and tz_name:
                    if df.index.tzinfo is None:
                        df.index = df.index.tz_localize(tz_name)
                    else:
                        df.index = df.index.tz_convert(tz_name)
                    df.index = df.index.map(lambda t: t.replace(hour=16, minute=0))

                # Crypto/CCC market
                elif market == "ccc_market" and tz_name:
                    if df.index.tzinfo is None:
                        df.index = df.index.tz_localize(tz_name)
                    else:
                        df.index = df.index.tz_convert(tz_name)
                    df.index = df.index.map(lambda t: t.replace(hour=23, minute=59))

        # Finally, run any custom DataFrame processing
        df = YahooHelper.process_df(df, asset_info=info)
        return df

    @staticmethod
    def download_symbols_data(symbols, interval="1d", auto_adjust=False):
        if len(symbols) == 1:
            item = YahooHelper.download_symbol_data(symbols[0], interval, auto_adjust=auto_adjust)
            return {symbols[0]: item}

        result = {symbol: None for symbol in symbols}
        proxy = YahooHelper.sleep_and_get_proxy()
        if proxy:
            yf.set_config(proxy=proxy)
        tickers = yf.Tickers(" ".join(symbols))
        history_kwargs = {
            "interval": interval,
            "group_by": "ticker",
            "auto_adjust": auto_adjust,
            "progress": False,
        }
        if interval == "1m":
            history_kwargs["start"] = get_lumibot_datetime() - timedelta(days=7)
        elif interval == "15m":
            history_kwargs["start"] = get_lumibot_datetime() - timedelta(days=60)
        else:
            history_kwargs["period"] = "max"

        df_yf = tickers.history(**history_kwargs)
        if df_yf is None or df_yf.empty:
            return result

        if isinstance(df_yf.columns, pd.MultiIndex):
            requested_upper = {str(s).upper() for s in symbols}
            level0_map = {str(c).upper(): c for c in df_yf.columns.get_level_values(0)}
            level1_map = {str(c).upper(): c for c in df_yf.columns.get_level_values(1)}
            if requested_upper.intersection(level0_map):
                symbol_level = 0
                col_map = level0_map
            else:
                symbol_level = 1
                col_map = level1_map
            for symbol in symbols:
                matched_col = col_map.get(str(symbol).upper())
                if matched_col is not None:
                    symbol_data = YahooHelper.process_df(
                        df_yf.xs(matched_col, level=symbol_level, axis=1)
                    )
                    if not symbol_data.empty:
                        result[symbol] = symbol_data

        return result

    # ===================Cache retrieval and dumping=====================

    @staticmethod
    def fetch_symbol_info(symbol, caching=True, last_needed_datetime=None):
        if caching:
            cached_data = YahooHelper.check_pickle_file(symbol, INFO_DATA)
            if cached_data:
                if cached_data.is_up_to_date(last_needed_datetime=last_needed_datetime):
                    return cached_data.data

        # Caching is disabled or no previous data found
        # or data found not up to date
        data = YahooHelper.download_symbol_info(symbol)
        YahooHelper.dump_pickle_file(symbol, INFO_DATA, data)
        return data

    @staticmethod
    def fetch_symbol_data(symbol, caching=True, last_needed_datetime=None, interval="1d", auto_adjust=False):
        if caching:
            cached_data = (
                YahooHelper.check_pickle_file(symbol, interval, auto_adjust=True)
                if auto_adjust
                else YahooHelper.check_pickle_file(symbol, interval)
            )
            if cached_data:
                if cached_data.is_up_to_date(last_needed_datetime=last_needed_datetime):
                    return cached_data.data

        # Caching is disabled or no previous data found
        # or data found not up to date
        data = (
            YahooHelper.download_symbol_data(symbol, interval, auto_adjust=True)
            if auto_adjust
            else YahooHelper.download_symbol_data(symbol, interval)
        )

        # Check if the data is empty
        if data is None or data.empty:
            return data

        if auto_adjust:
            YahooHelper.dump_pickle_file(symbol, interval, data, auto_adjust=True)
        else:
            YahooHelper.dump_pickle_file(symbol, interval, data)
        return data

    @staticmethod
    def fetch_symbols_data(symbols, interval, caching=True, auto_adjust=False):
        result = {}
        missing_symbols = symbols.copy()

        if caching:
            for symbol in symbols:
                cached_data = (
                    YahooHelper.check_pickle_file(symbol, interval, auto_adjust=True)
                    if auto_adjust
                    else YahooHelper.check_pickle_file(symbol, interval)
                )
                if cached_data:
                    if cached_data.is_up_to_date():
                        result[symbol] = cached_data.data
                        missing_symbols.remove(symbol)

        if missing_symbols:
            missing_data = (
                YahooHelper.download_symbols_data(missing_symbols, interval, auto_adjust=True)
                if auto_adjust
                else YahooHelper.download_symbols_data(missing_symbols, interval)
            )
            for symbol, data in missing_data.items():
                result[symbol] = data
                if data is not None and not data.empty:
                    if auto_adjust:
                        YahooHelper.dump_pickle_file(symbol, interval, data, auto_adjust=True)
                    else:
                        YahooHelper.dump_pickle_file(symbol, interval, data)

        return result

    # ======Shortcut methods==================================

    @staticmethod
    def get_symbol_info(symbol, caching=True):
        return YahooHelper.fetch_symbol_info(symbol, caching=caching)

    @staticmethod
    def get_symbol_data(
        symbol,
        interval="1d",
        caching=True,
        auto_adjust=False, # Keep parameter name consistent
        last_needed_datetime=None,
    ):
        # Yahoo writes share classes with a dash ("ABC-B"); the dot form ("ABC.B") finds nothing.
        if isinstance(symbol, str) and re.fullmatch(r"[A-Za-z]+\.[A-Za-z]{1,2}", symbol):
            symbol = symbol.replace(".", "-").upper()
        if interval in ["1m", "15m", "1d"]:
            fetch_kwargs = dict(
                interval=interval,
                caching=caching,
                last_needed_datetime=last_needed_datetime,
            )
            if auto_adjust:
                fetch_kwargs["auto_adjust"] = True
            df = YahooHelper.fetch_symbol_data(symbol, **fetch_kwargs)
            # Pass the received auto_adjust value to format_df
            return YahooHelper.format_df(df, auto_adjust)
        else:
            raise ValueError("Unknown interval %s" % interval)

    @staticmethod
    def get_symbols_data(symbols, interval="1d", auto_adjust=True, caching=True):
        if interval not in ["1m", "15m", "1d"]:
            raise ValueError("Unknown interval %s" % interval)
        result = YahooHelper.fetch_symbols_data(
            symbols,
            interval=interval,
            caching=caching,
            auto_adjust=auto_adjust,
        )
        for key, df in result.items():
            result[key] = YahooHelper.format_df(df, auto_adjust)
        return result

    @staticmethod
    def get_symbol_dividends(symbol, caching=True):
        """https://github.com/ranaroussi/yfinance/blob/main/yfinance/base.py"""
        history = YahooHelper.get_symbol_data(symbol, caching=caching)
        dividends = history["Dividends"]
        return dividends[dividends != 0].dropna()

    @staticmethod
    def get_symbols_dividends(symbols, caching=True):
        result = {}
        data = YahooHelper.get_symbols_data(symbols, caching=caching)
        for symbol, df in data.items():
            if df is None:
                result[symbol] = None
                continue
            dividends = df["Dividends"]
            result[symbol] = dividends[dividends != 0].dropna()

        return result

    @staticmethod
    def get_symbol_splits(symbol, caching=True):
        """https://github.com/ranaroussi/yfinance/blob/main/yfinance/base.py"""
        history = YahooHelper.get_symbol_data(symbol, caching=caching)
        splits = history["Stock Splits"]
        return splits[splits != 0].dropna()

    @staticmethod
    def get_symbols_splits(symbols, caching=True):
        result = {}
        data = YahooHelper.get_symbols_data(symbols, caching=caching)
        for symbol, df in data.items():
            if df is None:
                result[symbol] = None
                continue
            splits = df["Stock Splits"]
            result[symbol] = splits[splits != 0].dropna()

        return result

    @staticmethod
    def get_symbol_actions(symbol, caching=True):
        """https://github.com/ranaroussi/yfinance/blob/main/yfinance/base.py"""
        history = YahooHelper.get_symbol_data(symbol, caching=caching)
        actions = history[["Dividends", "Stock Splits"]]
        return actions[actions != 0].dropna(how="all").fillna(0)

    @staticmethod
    def get_symbols_actions(symbols, caching=True):
        result = {}
        data = YahooHelper.get_symbols_data(symbols, caching=caching)
        for symbol, df in data.items():
            if df is None:
                result[symbol] = None
                continue
            actions = df[["Dividends", "Stock Splits"]]
            result[symbol] = actions[actions != 0].dropna(how="all").fillna(0)

        return result

    @staticmethod
    def _get_symbol_data_readonly(
        symbol,
        interval="1d",
        caching=True,
        auto_adjust=False,
        last_needed_datetime=None,
    ):
        """Internal read-only helper that reuses private cached frames without copying."""
        if isinstance(symbol, str) and re.fullmatch(r"[A-Za-z]+\.[A-Za-z]{1,2}", symbol):
            symbol = symbol.replace(".", "-").upper()
        if interval not in ["1m", "15m", "1d"]:
            raise ValueError("Unknown interval %s" % interval)
        raw_df = None
        if caching:
            cached_data = (
                YahooHelper._check_pickle_file_cached(symbol, interval, auto_adjust=True)
                if auto_adjust
                else YahooHelper._check_pickle_file_cached(symbol, interval)
            )
            if cached_data and cached_data.is_up_to_date(last_needed_datetime=last_needed_datetime):
                raw_df = cached_data.data
        if raw_df is None:
            fetch_kwargs = dict(
                interval=interval,
                caching=caching,
                last_needed_datetime=last_needed_datetime,
            )
            if auto_adjust:
                fetch_kwargs["auto_adjust"] = True
            raw_df = YahooHelper.fetch_symbol_data(symbol, **fetch_kwargs)
        return YahooHelper._format_df_cached(raw_df, auto_adjust)

    @staticmethod
    def get_risk_free_rate(with_logging: bool = False, caching: bool = True, dt: datetime = None):
        # 13 Week Treasury Rate (^IRX)
        if dt is None:
            # If we don't have a datetime, we will get the latest value.
            # Serialize and TTL-cache live ^IRX lookups across concurrent worker
            # threads so multi-threaded option scanners never hammer Yahoo or
            # lose the rate during transient empty/delisted responses.
            if caching:
                now = time.monotonic()
                cached_live = YahooHelper._RISK_FREE_LIVE_CACHE
                if (
                    cached_live is not None
                    and (now - cached_live[1]) < YahooHelper._RISK_FREE_LIVE_TTL_SECONDS
                ):
                    risk_free_rate = cached_live[0]
                    if with_logging:
                        logger.info(f"Risk Free Rate {risk_free_rate * 100:0.2f}%")
                    return risk_free_rate
                with YahooHelper._RISK_FREE_LIVE_LOCK:
                    now = time.monotonic()
                    cached_live = YahooHelper._RISK_FREE_LIVE_CACHE
                    if (
                        cached_live is not None
                        and (now - cached_live[1]) < YahooHelper._RISK_FREE_LIVE_TTL_SECONDS
                    ):
                        risk_free_rate = cached_live[0]
                        if with_logging:
                            logger.info(f"Risk Free Rate {risk_free_rate * 100:0.2f}%")
                        return risk_free_rate
                    irx_price = YahooHelper.get_symbol_last_price("^IRX")
                    if irx_price is None:
                        if cached_live is not None:
                            return cached_live[0]
                        return None
                    risk_free_rate = float(irx_price) / 100
                    YahooHelper._RISK_FREE_LIVE_CACHE = (risk_free_rate, time.monotonic())
                    if with_logging:
                        logger.info(f"Risk Free Rate {risk_free_rate * 100:0.2f}%")
                    return risk_free_rate
            irx_price = YahooHelper.get_symbol_last_price("^IRX")
            if irx_price is None:
                return None
        else:
            # If we do have a datetime, we will get the value at that datetime.
            # Reuse the private read-only cached frame when get_symbol_data has not been patched.
            if YahooHelper.get_symbol_data is _DEFAULT_YAHOO_GET_SYMBOL_DATA:
                irx_df = YahooHelper._get_symbol_data_readonly(
                    "^IRX",
                    caching=caching,
                    last_needed_datetime=dt,
                )
            else:
                irx_df = YahooHelper.get_symbol_data("^IRX", last_needed_datetime=dt)

            if irx_df is None or irx_df.empty:
                return None

            # PERF: cache the sorted int64 nanosecond index and Close array for this DataFrame so
            # minute-cadence option backtests resolve the exact closest ^IRX date via O(log N)
            # searchsorted instead of O(N) pandas TimedeltaIndex subtraction + argmin every minute.
            cached = YahooHelper._RISK_FREE_INDEX_CACHE
            if cached is not None and cached[0] is irx_df and cached[1] == len(irx_df):
                index_ns, closes_arr, idx_tz = cached[2], cached[3], cached[4]
            else:
                work_df = irx_df
                if not isinstance(work_df.index, pd.DatetimeIndex):
                    work_df = work_df.copy()
                    work_df.index = pd.to_datetime(work_df.index)
                if not work_df.index.is_monotonic_increasing:
                    work_df = work_df.sort_index()
                idx = work_df.index
                try:
                    idx = idx.as_unit("ns")
                except (AttributeError, TypeError):
                    pass
                index_ns = idx.asi8
                closes_arr = work_df["Close"].to_numpy()
                idx_tz = work_df.index.tz
                YahooHelper._RISK_FREE_INDEX_CACHE = (irx_df, len(irx_df), index_ns, closes_arr, idx_tz)

            dt_ts = pd.Timestamp(dt)
            if idx_tz is not None and dt_ts.tzinfo is None:
                dt_ts = safe_tz_localize(dt_ts, idx_tz)
            elif idx_tz is None and dt_ts.tzinfo is not None:
                dt_ts = dt_ts.tz_localize(None)
            elif idx_tz is not None:
                dt_ts = dt_ts.tz_convert(idx_tz)
            dt_ns = int(dt_ts.value)
            pos = int(np.searchsorted(index_ns, dt_ns, side="left"))
            n = len(index_ns)
            if pos <= 0:
                closest_date_index = 0
            elif pos >= n:
                closest_date_index = n - 1
            else:
                # Match abs(irx_df.index - dt).argmin() exact tie-breaking (earlier index wins ties)
                if abs(int(index_ns[pos - 1]) - dt_ns) <= abs(int(index_ns[pos]) - dt_ns):
                    closest_date_index = pos - 1
                else:
                    closest_date_index = pos
            irx_price = closes_arr[closest_date_index]

        risk_free_rate = irx_price / 100
        if with_logging:
            logger.info(f"Risk Free Rate {risk_free_rate * 100:0.2f}%")

        return risk_free_rate

    # ==========Appending Data====================================

    @staticmethod
    def append_actions_data(symbol, df, caching=True):
        if df.empty:
            return df

        df = df.copy()
        df["dividend"] = 0
        df["stock_splits"] = 0

        dividends_actions = YahooHelper.get_symbol_actions(symbol, caching=caching)
        start = df.index[0]
        end = df.index[-1]
        filtered_actions = dividends_actions[(dividends_actions.index >= start) & (dividends_actions.index <= end)]

        for index, row in filtered_actions.iterrows():
            dividends = row["Dividends"]
            stock_splits = row["Stock Splits"]
            search = df[df.index >= index]
            if not search.empty:
                target_day = search.index[0]
                df.loc[target_day, "dividend"] = dividends
                df.loc[target_day, "stock_splits"] = stock_splits

        return df


_DEFAULT_YAHOO_GET_SYMBOL_DATA = YahooHelper.get_symbol_data
