import time
import duckdb
import os
import uuid
import ccxt
from datetime import datetime, timezone, timedelta
from tabulate import tabulate
import pandas as pd
import numpy as np
from pandas import DataFrame
from ..constants import LUMIBOT_CACHE_FOLDER
from lumibot.tools.lumibot_logger import get_logger
import math
import json
import tempfile
from pathlib import Path
from urllib.parse import quote as encode_symbol
from decimal import Decimal
from typing import Union

logger = get_logger(__name__)

_TIMEFRAME_SECONDS = {
    "1m": 60,
    "1h": 60 * 60,
    "1d": 24 * 60 * 60,
}
_OHLCV_CACHE_COLUMNS = ["datetime", "open", "high", "low", "close", "volume", "missing"]
# Exchanges whose CCXT fetch_ohlcv binds a fixed [since, since + limit * timeframe] time window
# (returning all real candles in that window rather than scanning forward past quiet gaps).
_BOUNDED_OHLCV_WINDOW_EXCHANGES = frozenset(
    {
        "coinbase",
        "coinbaseexchange",
        "coinbaseadvanced",
        "coinbaseinternational",
        "phemex",
    }
)
_COINBASE_OHLCV_EXCHANGES = frozenset(
    {
        "coinbase",
        "coinbaseexchange",
        "coinbaseadvanced",
        "coinbaseinternational",
    }
)


class CcxtCacheDB:
    """A ccxt data cache class using duckdb.
    The data being cached is OHLCV data and is stored in UTC.
    After importing the data, you'll need to change the timezone if necessary.
    Create an exchange_id folder in the cache folder, and create a symbol_timeframe.duckdb file under it.
    ex) Create a BTC_USDT_1m.duckdb file in the binance folder.
    If there is an existing cache file, it will use it to fetch the data, otherwise it will use ccxt to fetch the data.
    If a cache file exists, but the requested data range is not in the cache file, the data will be fetched using ccxt.
    For example, if the cache file contains data from 2023-01-01 to 2023-01-10, and you request data from 2023-01-05 to 2023-01-15,
    the data from 2023-01-05 to 2023-01-10 will be fetched from the cache file, and the data from 2023-01-11 to 2023-01-15 will be fetched using ccxt.
    The newly fetched data is stored in the cache file and the range of data stored in the cache file is updated to 2023-01-05 ~ 2023-01-15.
    The cache file uses two tables to store the data using duckdb.
    The candles table, which stores the OHLCV data, has the columns open, high, low, close, volume, and missing.
    The cache_dt_ranges table, which stores the ranges of the cached data, has the following columns: id, start_dt, end_dt.
    We use the missing column to fill in missing data in the time series data.
    The missing column is 1 for missing data and 0 for non-missing data.

    If max_download_limit is not set, both 1m and 1d will be set to 50000.
    Provider download windows larger than max_download_limit are split into
    multiple requests. max_download_limit can be set in __init__.
    """

    def __init__(self, exchange_id:str,max_download_limit:int=None):
        """Initialize the CcxtCacheDB class.

        Args:
            exchange_id (str): "binance","coinbase","kraken" etc.
            max_download_limit (int, optional): Maximum number of data to be downloaded at once using CCXT. Defaults to None.

        """
        self.logger = get_logger(self.__class__.__name__)
        try:
            exchange_class = getattr(ccxt, exchange_id)
        except:
            raise Exception(
                "Could not find exchange named '{}'. Are you sure you are spelling the exchange_id correctly?".format(
                    exchange_id
                )
            )

        self.exchange_id = exchange_id
        self.api = exchange_class()
        from lumibot.tools.ccxt_partner_ids import apply_partner_config

        apply_partner_config(self.api)
        self._load_public_markets()
        # Recommended two or less api calls per second.
        self.api.enableRateLimit = True
        self.max_download_limit = 50000 if max_download_limit is None else max_download_limit

    def _load_public_markets(self):
        """Share public CCXT markets/currencies for one hour, never credentials."""
        from lumibot.tools.backtest_cache import get_backtest_cache
        from lumibot.tools.ccxt_phemex import normalize_markets

        path = Path(LUMIBOT_CACHE_FOLDER) / "ccxt" / self.exchange_id / "markets.json"
        payload = {"provider": "ccxt", "exchange": self.exchange_id, "kind": "markets"}
        manager = get_backtest_cache()
        if manager is not None:
            try:
                manager.ensure_local_file(path, payload=payload)
            except Exception:
                self.logger.debug("Public CCXT market snapshot unavailable remotely")
        now = self._current_utc_naive().replace(tzinfo=timezone.utc)
        try:
            snapshot = json.loads(path.read_text())
            fetched = datetime.fromisoformat(snapshot["fetchedAt"])
            if (snapshot.get("schema") == 1 and isinstance(snapshot.get("markets"), dict)
                    and snapshot["markets"] and timedelta(0) <= now - fetched < timedelta(hours=1)):
                self.api.set_markets(snapshot["markets"], snapshot.get("currencies"))
                normalize_markets(self.api)
                return
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            pass
        last_error = None
        for attempt in range(3):
            try:
                self.api.load_markets()
                normalize_markets(self.api)
                last_error = None
                break
            except Exception as exc:
                last_error = exc
                if attempt < 2:
                    time.sleep(1 + attempt)
        if last_error is not None:
            raise last_error
        markets = getattr(self.api, "markets", None)
        if not isinstance(markets, dict) or not markets:
            return
        snapshot = {"schema": 1, "fetchedAt": now.isoformat(), "markets": markets,
                    "currencies": getattr(self.api, "currencies", {})}
        path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(prefix=path.name, suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(descriptor, "w") as stream:
                json.dump(snapshot, stream, default=str)
            os.replace(temporary, path)
        finally:
            Path(temporary).unlink(missing_ok=True)
        if manager is not None:
            try:
                manager.on_local_update(path, payload=payload)
            except Exception:
                self.logger.debug("Public CCXT market snapshot upload unavailable")

    def get_market(self, asset, quote=None):
        from lumibot.tools.symbol_normalization import resolve_ccxt_instrument_market

        if isinstance(asset, tuple):
            asset, quote = asset
        return resolve_ccxt_instrument_market(self.api.markets, asset, quote, exchange_id=self.exchange_id)

    def get_contract_spec(self, asset, quote=None):
        from lumibot.entities import ContractSpec

        return ContractSpec.from_ccxt_market(self.get_market(asset, quote))

    @staticmethod
    def _utc_stamp(value):
        stamp = pd.Timestamp(value)
        return stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")

    def _fetch_funding_page(self, market, first, last):
        if self.exchange_id == "phemex":
            # CCXT's legacy inverse route is retired. V2 serves every native family.
            info = market.get("info") or {}
            native = market.get("baseId") if market.get("inverse") else market["id"]
            symbol = info.get("fundingRate8hSymbol") or f".{native}FR8H"
            response = self.api.v2GetApiDataPublicDataFundingRateHistory(
                {"symbol": symbol, "start": first, "end": last, "limit": 100})
            if str(response.get("code", 0)) != "0":
                raise ValueError(f"Phemex funding history failed: {response.get('code')}")
            return [{"timestamp": int(row["fundingTime"]), "fundingRate": row["fundingRate"]}
                    for row in response["data"]["rows"]]
        return self.api.fetch_funding_rate_history(market["symbol"], since=first, limit=100,
                                                   params={"until": last})

    @staticmethod
    def _observed_funding_coverage(frame):
        """Old query bounds are not proof that an unobserved settlement exists."""
        if frame.empty or not {"coverageStart", "coverageEnd", "fundingRate"} <= set(frame):
            return frame
        frame = frame.copy()
        for (low, high), rows in frame.groupby(["coverageStart", "coverageEnd"]):
            try:
                low, high = pd.Timestamp(low), pd.Timestamp(high)
                if low.tzinfo is None or high.tzinfo is None:
                    continue
                frame.loc[rows.index, "coverageStart"] = max(low, rows.index.min()).isoformat()
                frame.loc[rows.index, "coverageEnd"] = min(high, rows.index.max()).isoformat()
            except (ValueError, TypeError):
                continue
        return frame

    @staticmethod
    def _funding_gaps(frame, first, last):
        """Uncovered observed-history intervals, not missing event timestamps."""
        stop = last + pd.Timedelta(milliseconds=1)
        gaps = [(first, stop)]
        if frame.empty or not {"coverageStart", "coverageEnd", "fundingRate"} <= set(frame):
            return [(first, last)]
        for low, high in frame[["coverageStart", "coverageEnd"]].drop_duplicates().itertuples(index=False, name=None):
            try:
                low, high = pd.Timestamp(low), pd.Timestamp(high) + pd.Timedelta(milliseconds=1)
                if low.tzinfo is None or high.tzinfo is None or high <= low:
                    continue
            except (ValueError, TypeError):
                continue
            remaining = []
            for start, end in gaps:
                if high <= start or low >= end:
                    remaining.append((start, end))
                else:
                    if start < low:
                        remaining.append((start, low))
                    if high < end:
                        remaining.append((high, end))
            gaps = remaining
        return [(start, end - pd.Timedelta(milliseconds=1)) for start, end in gaps]

    def get_funding_events(self, asset, start, end):
        """Real sparse settlements in [start, end]; None means unavailable, never zero.

        Monthly shared records contain only provider events and coverage bounded
        by those observations. A partial response never closes its unknown tail.
        The same requested interval is queried once per instance, including an
        unavailable interval, without confusing that memo with shared coverage.
        """
        from lumibot.tools.parquet_series_cache import ParquetSeriesCache

        if not self.api.has.get("fetchFundingRateHistory"):
            return None
        first = self._utc_stamp(start)
        last = min(self._utc_stamp(end), self._utc_stamp(self._current_utc_naive()))
        if first > last:
            return None
        market = self.get_market(asset)
        symbol = market["symbol"]
        queries = self.__dict__.setdefault("_funding_queries", set())
        frames = self.__dict__.setdefault("_funding_frames", {})
        output = []
        month = first.normalize().replace(day=1)
        while month <= last:
            stop = month + pd.offsets.MonthBegin(1) - pd.Timedelta(milliseconds=1)
            through = min(stop, last)
            label = month.strftime("%Y-%m")
            key = (symbol, label)
            path = (Path(LUMIBOT_CACHE_FOLDER) / "ccxt" / self.exchange_id / "funding"
                    / encode_symbol(symbol, safe="") / f"{label}.parquet")
            cache = ParquetSeriesCache(path, remote_payload={"provider": "ccxt", "exchange": self.exchange_id,
                "symbol": symbol, "kind": "funding", "month": label}, tz=timezone.utc)
            if key not in frames:
                cache.hydrate_remote()
                frames[key] = self._observed_funding_coverage(cache.read())
            frame = frames[key]
            requested = (symbol, max(first, month), through)
            gaps = [] if requested in queries else self._funding_gaps(frame, max(first, month), through)
            queries.add(requested)  # Never retry this same failed/partial query every bar.
            for begin, finish_stamp in gaps:
                cursor, rows = int(begin.timestamp() * 1000), {}
                finish = int(finish_stamp.timestamp() * 1000)
                while cursor <= finish:
                    page = self._fetch_funding_page(market, cursor, finish)
                    if not page:
                        break
                    newest = max(int(row["timestamp"]) for row in page)
                    if newest < cursor:
                        raise ValueError("Funding history pagination did not advance")
                    for row in page:
                        timestamp = int(row["timestamp"])
                        if int(begin.timestamp() * 1000) <= timestamp <= finish:
                            rate = str(row["fundingRate"])
                            if not Decimal(rate).is_finite():
                                raise ValueError("Funding rate must be finite")
                            rows[timestamp] = rate
                    cursor = newest + 1
                    if len(page) < 100:
                        break
                if not rows:
                    continue
                incoming = pd.DataFrame({"fundingRate": list(rows.values())},
                    index=pd.to_datetime(list(rows), unit="ms", utc=True))
                incoming["coverageStart"] = incoming.index.min().isoformat()
                incoming["coverageEnd"] = incoming.index.max().isoformat()
                frame = ParquetSeriesCache.merge(frame, incoming)
                # The shared writer merges under its path transaction lock;
                # retain remote rows added by the conditional publisher too.
                cache.write(frame)
                frame = self._observed_funding_coverage(cache.read())
                frames[key] = frame
            if not frame.empty:
                chosen = frame[(frame.index >= first) & (frame.index <= last)]
                output.extend({"timestamp": stamp, "fundingRate": str(row["fundingRate"])}
                              for stamp, row in chosen.iterrows())
            month += pd.offsets.MonthBegin(1)
        return output or None

    def get_funding_coverage(self, asset):
        """Actual observed settlement bounds for the existing missing-data report."""
        market = self.get_market(asset)
        frames = [frame for (symbol, _month), frame in getattr(self, "_funding_frames", {}).items()
                  if symbol == market["symbol"] and not frame.empty]
        stamps = sorted({stamp for frame in frames for stamp in frame.index})
        spacing = pd.Series(stamps).diff().dropna() if len(stamps) > 1 else pd.Series(dtype="timedelta64[ns]")
        interval = spacing[spacing > pd.Timedelta(0)].median() if not spacing.empty else None
        if self.exchange_id == "phemex":
            from lumibot.tools.ccxt_phemex import funding_interval_seconds
            seconds = funding_interval_seconds(market)
            if seconds is not None:
                interval = pd.Timedelta(seconds=seconds)
        return {"source": f"ccxt:{self.exchange_id}", "first": stamps[0] if stamps else None,
                "last": stamps[-1] if stamps else None, "interval": interval}

    @staticmethod
    def _to_utc_naive(value: datetime) -> datetime:
        """Normalize cache boundaries to UTC-naive datetimes.

        DuckDB stores CCXT candle timestamps as UTC-naive values. A timezone-aware
        strategy clock must be converted to UTC before dropping tzinfo; otherwise
        midnight in New York is incorrectly queried as midnight UTC.
        """
        if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
            return value.replace(tzinfo=None)
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    def _current_utc_naive(self) -> datetime:
        return datetime.utcnow().replace(tzinfo=None)

    def _normalize_download_window(self, start: datetime, end: datetime | None) -> tuple[datetime, datetime]:
        """Expand cache windows by UTC date without requesting future provider bars."""
        now_dt = self._current_utc_naive()
        if end is None:
            end = now_dt

        start_dt = self._to_utc_naive(start)
        end_dt = self._to_utc_naive(end)

        # Cache coverage is tracked by UTC date buckets, but same-day requests
        # must stop at the provider's current time. Coinbase rejects OHLCV calls
        # whose paginated ``since`` value drifts into the future.
        start_dt = start_dt.replace(hour=0, minute=0, second=0, microsecond=0)
        end_dt = end_dt.replace(hour=23, minute=59, second=59, microsecond=999999)
        if end_dt > now_dt:
            end_dt = now_dt

        return start_dt, end_dt


    def get_cache_file_name(self, symbol:str, timeframe:str)->str:
        """Returns the cache file name. If the cache folder does not exist, it is created.
        cache folder is created under LUMIBOT_CACHE_FOLDER with exchange_id and symbol_timeframe.duckdb file.
        e.g. BTC_USDT_1m.duckdb file is created under binance folder.

        Args:
            symbol (str): BTC/USDT, ETH/USDT etc.
            timeframe (str): 1m, 1d etc.

        Raises:
            Exception: OSError if the cache folder cannot be created.

        Returns:
            str: cache full file name
        """
        cache_folder = os.path.join(LUMIBOT_CACHE_FOLDER,self.exchange_id)
        try:
            if not os.path.exists(cache_folder):
                os.makedirs(cache_folder)
        except OSError:
            raise Exception("Could not create cache folder at {}".format(cache_folder))

        cache_file = os.path.join(cache_folder,
                                  f"{symbol.replace('/', '_')}_{timeframe}.duckdb")
        return cache_file


    def get_data_from_cache(self, symbol:str, timeframe:str,
                            start:datetime, end:datetime)->DataFrame:
        """Fetch data from cache. Raise an exception if the cache file does not exist.
        Fetch data in the range start and end from the cache file.

        Args:
            symbol (str): BTC/USDT, ETH/USDT etc.
            timeframe (str): 1m, 1d etc.
            start (datetime): datetime object, ex) datetime(2023, 3, 2), datetime(2023, 3, 2, 12, 1, 0, 0)
            end (datetime): datetime object, ex) datetime(2023, 3, 4), datetime(2023, 3, 4, 10, 14, 0, 0)

        Raises:
            Exception: cache file이 없으면 예외를 발생시킨다.

        Returns:
            DataFrame: Data fetched from cache.
                       Use datetime as the index.
                       datetime, open, high, low, close, volume, missing columns.
        """

        cache_file = self.get_cache_file_name(symbol, timeframe)
        if not os.path.exists(cache_file):
            raise Exception(f"Cache file {cache_file} does not exist")

        start = self._to_utc_naive(start)
        end = self._to_utc_naive(end)

        with duckdb.connect(database = cache_file) as con:
            df = con.execute("""select datetime, open, high, low, close, volume, missing
                             from candles
                             where datetime  between  ? and ?
                             order by datetime asc
                             """,(start,end)).fetch_df()

        df = self._filter_executable_rows(df)
        df.drop_duplicates(inplace=True,subset=['datetime'])
        df.set_index("datetime", inplace=True)
        return df


    # timeframes: 1m, 1h, 1d
    def download_ohlcv(self, symbol:str,timeframe:str,
                       start:datetime, end:datetime,  limit:int=None)->DataFrame:
        """Download data according to the given symbol, timeframe, start, end, and limit.
        Store the downloaded data in a cache.
        Data that is not in the cache is downloaded using CCXT.
        If a cache file exists, but the requested data range is not in the cache file, the data will be fetched using ccxt.
        For example, if the cache file contains data from 2023-01-01 to 2023-01-10, and you request data from 2023-01-05 to 2023-01-15,
        the data from 2023-01-05 to 2023-01-10 will be fetched from the cache file, and the data from 2023-01-11 to 2023-01-15 will be fetched using ccxt.
        The newly fetched data is stored in the cache file and the range of data stored in the cache file is updated to 2023-01-05 ~ 2023-01-15.

        Args:
            symbol (str):  BTC/USDT, ETH/USDT etc.
            timeframe (str): 1m, 1d etc.
            start (datetime): datetime object, ex) datetime(2023, 3, 2), datetime(2023, 3, 2, 12, 1, 0, 0)
            end (datetime): datetime object, ex) datetime(2023, 3, 4), datetime(2023, 3, 4, 10, 14, 0, 0)
            limit (int, optional): max download limit. Defaults to None.

        Raises:
            Exception: Raise an exception if the max download limit is exceeded.

        Returns:
            DataFrame: Data fetched from cache.
                       Use datetime as the index.
                       datetime, open, high, low, close, volume, missing columns.
        """
        if limit is None:
            limit = self.max_download_limit

        if timeframe not in _TIMEFRAME_SECONDS:
            raise ValueError(f"Unsupported CCXT timeframe {timeframe!r}; expected one of {sorted(_TIMEFRAME_SECONDS)}")

        from lumibot.tools.symbol_normalization import build_ccxt_crypto_symbol

        normalized_symbol = build_ccxt_crypto_symbol(symbol, exchange_id=self.exchange_id)
        if normalized_symbol and normalized_symbol != symbol:
            self.logger.info(
                "Normalized crypto CCXT download symbol %s -> %s for %s",
                symbol,
                normalized_symbol,
                self.exchange_id,
            )
            symbol = normalized_symbol

        start_dt, end_dt = self._normalize_download_window(start, end)
        if start_dt > end_dt:
            self.logger.warning(
                "Requested CCXT range starts after the provider's current time; "
                "no historical bars are available yet for %s %s.",
                symbol,
                timeframe,
            )
            empty = self._empty_ohlcv_frame()
            empty.set_index("datetime", inplace=True)
            return empty

        from lumibot.tools import shared_bar_cache

        if shared_bar_cache.enabled():
            return self._download_ohlcv_shared(symbol, timeframe, start, end, start_dt, end_dt, limit)

        download_ranges,overap_range_ids,cache_range = self._calc_download_ranges(symbol, timeframe,start_dt, end_dt)

        self.logger.info(f"download ranges :\n{self._table_str(download_ranges,headers=['from','to'])}")

        attempted_download = bool(download_ranges)
        self._download_and_record_coverage(
            symbol=symbol,
            timeframe=timeframe,
            download_ranges=download_ranges,
            overlap_range_ids=overap_range_ids,
            limit=limit,
        )

        cache_file = self.get_cache_file_name(symbol, timeframe)

        with duckdb.connect(cache_file) as con:
            df = con.execute("""select * from cache_dt_ranges""").fetch_df()
        self.logger.info(f"cache ranges:\n{self._table_str(df[['start_dt', 'end_dt']],headers=['from','to'])}")

        df_cache = self.get_data_from_cache(symbol, timeframe, start, end)
        if not attempted_download and self._is_materially_underfilled(df_cache, start_dt, end_dt, timeframe):
            self.logger.warning(
                "CCXT cache metadata for %s %s returned underfilled rows for %s -> %s; "
                "rebuilding coverage from real candles and refetching missing ranges once.",
                symbol,
                timeframe,
                start_dt,
                end_dt,
            )
            self._rebuild_cache_ranges_from_candles(symbol, timeframe)
            retry_ranges, retry_overlap_ids, _ = self._calc_download_ranges(symbol, timeframe, start_dt, end_dt)
            self._download_and_record_coverage(
                symbol=symbol,
                timeframe=timeframe,
                download_ranges=retry_ranges,
                overlap_range_ids=retry_overlap_ids,
                limit=limit,
            )
            df_cache = self.get_data_from_cache(symbol, timeframe, start, end)
        return df_cache

    def download_mark_ohlcv(self, asset, timeframe, start, end):
        """Native mark candles, separately keyed from traded candles. No spot fallback."""
        if self.exchange_id != "phemex" and not self.api.has.get("fetchMarkOHLCV"):
            return None
        market = self.get_market(asset)
        first, last = self._normalize_download_window(start, end)
        if first > last:
            return None
        result = self._download_ohlcv_shared(market["symbol"], timeframe, start, end,
                                             first, last, self.max_download_limit, price="mark")
        return None if result is None or result.empty else result

    def get_perpetual_mark(self, asset, at):
        """Return the mark minute's OPEN, exact only at that minute's boundary.

        An intraminute instant may use that same minute's already-known open,
        labeled inexact. Never return a later close or a previous stale minute.
        """
        stamp = self._utc_stamp(at)
        minute = stamp.floor("min")
        prefetch_window = getattr(self, "_mark_prefetch_window", None)
        if prefetch_window is not None:
            win_start, win_end = prefetch_window
            win_start_ts = self._utc_stamp(win_start).floor("min")
            win_end_ts = self._utc_stamp(win_end).floor("min")
            if win_start_ts <= minute <= win_end_ts:
                market = self.get_market(asset)
                symbol = market["symbol"]
                loader = self.__dict__.get("download_mark_ohlcv")
                cache_key = (loader, symbol, win_start_ts, win_end_ts)
                mark_cache = self.__dict__.setdefault("_perpetual_mark_window_cache", {})
                if cache_key not in mark_cache:
                    frame = self.download_mark_ohlcv(
                        asset, "1m", win_start_ts.to_pydatetime(), win_end_ts.to_pydatetime()
                    )
                    if frame is None or frame.empty:
                        mark_cache[cache_key] = None
                    else:
                        idx = pd.to_datetime(frame.index, utc=True)
                        if hasattr(idx, "as_unit"):
                            idx = idx.as_unit("ns")
                        else:
                            idx = idx.astype("datetime64[ns, UTC]")
                        opens = frame["open"].to_numpy()
                        if not idx.is_monotonic_increasing:
                            order = np.argsort(idx.asi8, kind="mergesort")
                            idx = idx[order]
                            opens = opens[order]
                        mark_cache[cache_key] = (idx.asi8, opens)
                cached = mark_cache[cache_key]
                if cached is None:
                    return None, False
                stamps_ns, opens = cached
                target_ns = minute.value
                pos = int(np.searchsorted(stamps_ns, target_ns, side="right")) - 1
                if pos < 0 or stamps_ns[pos] != target_ns:
                    return None, False
                return float(opens[pos]), stamp == minute

        frame = self.download_mark_ohlcv(asset, "1m", minute.to_pydatetime(), minute.to_pydatetime())
        if frame is None or frame.empty:
            return None, False
        index = pd.to_datetime(frame.index, utc=True)
        rows = frame[index == minute]
        if rows.empty:
            return None, False
        return float(rows.iloc[-1]["open"]), stamp == minute

    def _market_listed(self, symbol: str) -> bool:
        """True when the exchange's own market list holds ``symbol`` (its empty answers are real)."""
        markets = getattr(self.api, "markets", None) or {}
        if symbol in markets:
            return True
        from lumibot.tools.symbol_normalization import resolve_ccxt_market_symbol

        try:
            return resolve_ccxt_market_symbol(markets, symbol, exchange_id=self.exchange_id) is not None
        except Exception:
            return False

    def shared_series(self, symbol: str, timeframe: str, *, price: str | None = None):
        """Shared bar cache identity of this exchange's public candles for ``symbol``.

        These candles come from the exchange's public market data (no API key),
        so every run reading the same exchange, symbol and bar size can reuse
        them. The exchange id is part of the key: two exchanges never share bars.
        """
        from lumibot.tools import shared_bar_cache

        unit = {"m": "minute", "h": "hour", "d": "day"}[timeframe[-1]]
        return shared_bar_cache.public_exchange_series(
            self.exchange_id,
            symbol,
            shared_bar_cache.normalize_timestep(int(timeframe[:-1] or 1), unit),
            price=price,
        )

    def _download_ohlcv_shared(
        self,
        symbol: str,
        timeframe: str,
        start: datetime,
        end: datetime,
        start_dt: datetime,
        end_dt: datetime,
        limit: int,
        *,
        price: str | None = None,
    ) -> DataFrame:
        """Serve ``download_ohlcv`` from the shared bar cache (local files plus S3).

        Only ranges the cache has not seen are paged from the exchange. The cache
        stores only real exchange candles and never stores a bar that has not
        settled (see ``shared_bar_cache``), so the still-forming bar is always
        fetched again. Returns the same shape as ``get_data_from_cache``.
        """
        from lumibot.tools import shared_bar_cache

        bar = timedelta(seconds=_TIMEFRAME_SECONDS[timeframe])
        tiny = timedelta(microseconds=1)

        def ask(chunk_start: datetime, chunk_end: datetime) -> DataFrame:
            count = max(1, self._count_timeframe_units(chunk_start, chunk_end, timeframe))
            return self._filter_executable_rows(self._get_barset_from_api(
                symbol, timeframe, count, chunk_start, chunk_end, **({"price": price} if price else {})))

        def utc_ranges(ranges):
            return [(pd.Timestamp(a, tz="UTC"), pd.Timestamp(b, tz="UTC")) for a, b in ranges]

        def fetch(gap_start: pd.Timestamp, gap_stop: pd.Timestamp) -> DataFrame | None:
            first = gap_start.tz_convert("UTC").tz_localize(None).to_pydatetime()
            last = (gap_stop - pd.Timedelta(microseconds=1)).tz_convert("UTC").tz_localize(None).to_pydatetime()
            # A range the exchange answered with zero candles, for a market it lists,
            # is remembered as empty, so a coin's pre-listing years are asked for once
            # instead of on every later request that starts earlier (see shared_bar_cache).
            listed = self._market_listed(symbol)
            markets_loaded = bool(getattr(self.api, "markets", None))
            unlisted_memo = self.__dict__.setdefault("_unlisted_empty_series", set())
            unlisted_key = (symbol, timeframe, price)
            if not listed and markets_loaded:
                # Never split an unlisted market into multi-chunk 1-year loops or repeat per bar.
                # Keep the negative memo strictly instance-local so shared S3/disk cache is never poisoned.
                if unlisted_key in unlisted_memo:
                    return None
                probe_span = timedelta(seconds=_TIMEFRAME_SECONDS[timeframe] * max(int(limit or 1), 1))
                probe_end = min(last, first + probe_span - tiny)
                probe_rows = ask(first, probe_end)
                if probe_rows.empty:
                    unlisted_memo.add(unlisted_key)
                    return None
                frames = [probe_rows]
                if probe_end < last:
                    for chunk_start, chunk_end in self._split_download_range(probe_end + tiny, last, timeframe, limit):
                        rows = ask(chunk_start, chunk_end)
                        if not rows.empty:
                            frames.append(rows)
                rows = pd.concat(frames).drop_duplicates(subset=["datetime"]).sort_values("datetime")
                rows = rows.set_index("datetime")
                rows.index = pd.DatetimeIndex(rows.index).tz_localize("UTC")
                rows = rows[["open", "high", "low", "close", "volume"]].astype(float)
                rows.attrs["confirmedEmpty"] = []
                return rows
            confirmed = []
            frames = []
            for chunk_start, chunk_end in self._split_download_range(first, last, timeframe, limit):
                rows = ask(chunk_start, chunk_end)
                if rows.empty:
                    if listed:
                        confirmed.append((chunk_start, chunk_end + tiny))
                    continue
                first_bar = pd.Timestamp(rows["datetime"].min()).to_pydatetime().replace(tzinfo=None)
                if listed and first_bar > chunk_start + bar:
                    # The answer starts late. Ask for the skipped head on its own: real
                    # candles there are kept, and only a zero-candle answer is remembered.
                    head = ask(chunk_start, first_bar - tiny)
                    if head.empty:
                        confirmed.append((chunk_start, first_bar))
                    else:
                        frames.append(head)
                frames.append(rows)
            if not frames:
                if not confirmed:
                    return None
                empty = pd.DataFrame(columns=["open", "high", "low", "close", "volume"],
                                     index=pd.DatetimeIndex([], tz="UTC"), dtype=float)
                empty.attrs["confirmedEmpty"] = utc_ranges(confirmed)
                return empty
            rows = pd.concat(frames).drop_duplicates(subset=["datetime"]).sort_values("datetime")
            rows = rows.set_index("datetime")
            rows.index = pd.DatetimeIndex(rows.index).tz_localize("UTC")
            rows = rows[["open", "high", "low", "close", "volume"]].astype(float)
            rows.attrs["confirmedEmpty"] = utc_ranges(confirmed)
            return rows

        rows = shared_bar_cache.read_bars(
            self.shared_series(symbol, timeframe, price=price),
            pd.Timestamp(start_dt, tz="UTC"),
            pd.Timestamp(end_dt, tz="UTC"),
            fetch,
            now=pd.Timestamp(self._current_utc_naive(), tz="UTC"),
            # An exchange answer starting later than asked is not proof that the
            # earlier bars do not exist; coverage starts at the first real bar.
            coverage_from_rows=True,
        )
        rows = rows[["open", "high", "low", "close", "volume"]].astype(float)
        rows.index = pd.DatetimeIndex(rows.index).tz_convert("UTC").tz_localize(None)
        rows.index.name = "datetime"
        rows["missing"] = 0
        first, last = self._to_utc_naive(start), self._to_utc_naive(end)
        return rows[(rows.index >= first) & (rows.index <= last)]

    def _download_and_record_coverage(
        self,
        *,
        symbol: str,
        timeframe: str,
        download_ranges: list[tuple[datetime, datetime]],
        overlap_range_ids: list[str],
        limit: int,
    ) -> None:
        downloaded_coverage_ranges = []

        for download_start, download_end in download_ranges:
            for chunk_start, chunk_end in self._split_download_range(download_start, download_end, timeframe, limit):
                range_cnt = self._count_timeframe_units(chunk_start, chunk_end, timeframe)

                df = self._get_barset_from_api(symbol, timeframe, range_cnt, chunk_start, chunk_end)
                df = self._fill_missing_data(df, timeframe)
                self._cache_ohlcv(symbol, df, timeframe)
                coverage_range = self._coverage_range_from_rows(df, chunk_start, chunk_end, timeframe)
                if coverage_range is not None:
                    downloaded_coverage_ranges.append(coverage_range)

        if not downloaded_coverage_ranges:
            return

        cache_file = self.get_cache_file_name(symbol, timeframe)
        with duckdb.connect(cache_file) as con:
            coverage_ranges = downloaded_coverage_ranges
            if len(overlap_range_ids) > 0:
                old_ranges = []
                for range_id in overlap_range_ids:
                    old_ranges.extend(
                        con.execute(
                            """SELECT start_dt, end_dt FROM cache_dt_ranges WHERE id = ?""",
                            (range_id,),
                        ).fetchall()
                    )
                coverage_ranges = old_ranges + coverage_ranges
                params = [(id,) for id in overlap_range_ids]
                con.executemany("""DELETE FROM cache_dt_ranges WHERE id = ?""", params)

            for coverage_start, coverage_end in self._merge_coverage_ranges(coverage_ranges):
                con.execute(
                    """INSERT INTO cache_dt_ranges VALUES (?, ?, ?)""",
                    (str(uuid.uuid4().hex), coverage_start, coverage_end),
                )


    def _cache_ohlcv(self, symbol:str, df:DataFrame, timeframe:str)->None:
        """ccxt에서 가져온 데이터를 cache에 저장한다.

        Args:
            symbol (str): BCH/USDT, ETH/USDT etc.
            df (DataFrame): DataFrame to store in cache(datetime, open, high, low, close, volume, missing columns)
            timeframe (str): 1m, 1d etc.
        """
        cache_file = self.get_cache_file_name(symbol, timeframe)

        with duckdb.connect(cache_file) as con:
            con.execute("""CREATE TABLE IF NOT EXISTS candles (
                            datetime DATETIME,
                            open DECIMAL, high DECIMAL, low DECIMAL, close DECIMAL, volume DECIMAL, missing INTEGER)""")

            # cache ranges table
            con.execute("""CREATE TABLE  IF NOT EXISTS cache_dt_ranges (
                            id STRING ,
                            start_dt DATETIME ,
                            end_dt DATETIME)""")
            # insert df to cache db
            if df is not None and not df.empty:
                con.execute("""INSERT INTO candles SELECT *  from df""")

    def _coverage_range_from_rows(
        self,
        df: DataFrame,
        requested_start: datetime,
        requested_end: datetime,
        timeframe: str,
    ) -> tuple[datetime, datetime] | None:
        """Return the actual cache coverage represented by provider bars.

        Cache metadata must describe real executable rows, not the requested
        window. Coinbase can return a partial page without raising; marking the
        entire requested window as cached would make later reads trust missing
        bars and fail with stale data.
        """
        df = self._filter_executable_rows(df)
        if df.empty:
            return None

        first_bar = pd.Timestamp(df["datetime"].min()).to_pydatetime().replace(tzinfo=None)
        last_bar = pd.Timestamp(df["datetime"].max()).to_pydatetime().replace(tzinfo=None)
        bar_end = last_bar + timedelta(seconds=_TIMEFRAME_SECONDS[timeframe]) - timedelta(microseconds=1)

        coverage_start = max(first_bar, requested_start)
        coverage_end = min(bar_end, requested_end)
        if coverage_end < coverage_start:
            return None

        return coverage_start, coverage_end

    def _is_materially_underfilled(
        self,
        df: DataFrame,
        requested_start: datetime,
        requested_end: datetime,
        timeframe: str,
    ) -> bool:
        """Detect stale cache metadata that overstates real candle coverage."""
        if df is None or df.empty:
            return requested_start <= requested_end

        actual_range = self._coverage_range_from_rows(df, requested_start, requested_end, timeframe)
        if actual_range is None:
            return True

        actual_start, actual_end = actual_range
        seconds = _TIMEFRAME_SECONDS[timeframe]
        tolerance = max(timedelta(seconds=seconds * 3), timedelta(hours=1))
        leading_gap = actual_start - requested_start
        trailing_gap = requested_end - actual_end
        return leading_gap > tolerance or trailing_gap > tolerance

    def _rebuild_cache_ranges_from_candles(self, symbol: str, timeframe: str) -> None:
        """Rebuild cache range metadata from real candle rows.

        Older LumiBot versions could write `cache_dt_ranges` for the requested
        window even when the provider returned only part of that window. Rebuild
        the metadata from executable rows so the next range calculation refetches
        the missing leading or trailing section instead of trusting stale metadata.
        """
        cache_file = self.get_cache_file_name(symbol, timeframe)
        if not os.path.exists(cache_file):
            return

        with duckdb.connect(cache_file) as con:
            tables = con.execute("SHOW TABLES").fetch_df()
            table_names = set(tables.iloc[:, 0].astype(str).tolist()) if not tables.empty else set()
            if "candles" not in table_names:
                return
            con.execute(
                """CREATE TABLE IF NOT EXISTS cache_dt_ranges (
                    id STRING,
                    start_dt DATETIME,
                    end_dt DATETIME
                )"""
            )
            coverage = con.execute(
                """
                SELECT MIN(datetime) AS start_dt, MAX(datetime) AS end_dt
                FROM candles
                WHERE (missing IS NULL OR missing = 0)
                  AND open IS NOT NULL
                  AND high IS NOT NULL
                  AND low IS NOT NULL
                  AND close IS NOT NULL
                """
            ).fetchone()
            con.execute("""DELETE FROM cache_dt_ranges""")
            if coverage is None or coverage[0] is None or coverage[1] is None:
                return
            coverage_start = pd.Timestamp(coverage[0]).to_pydatetime().replace(tzinfo=None)
            coverage_end = (
                pd.Timestamp(coverage[1]).to_pydatetime().replace(tzinfo=None)
                + timedelta(seconds=_TIMEFRAME_SECONDS[timeframe])
                - timedelta(microseconds=1)
            )
            con.execute(
                """INSERT INTO cache_dt_ranges VALUES (?, ?, ?)""",
                (str(uuid.uuid4().hex), coverage_start, coverage_end),
            )

    def _merge_coverage_ranges(
        self,
        ranges: list[tuple[datetime, datetime]],
    ) -> list[tuple[datetime, datetime]]:
        normalized = sorted((start, end) for start, end in ranges if start <= end)
        if not normalized:
            return []

        merged = [normalized[0]]
        for start, end in normalized[1:]:
            last_start, last_end = merged[-1]
            if start <= last_end + timedelta(microseconds=1):
                merged[-1] = (last_start, max(last_end, end))
            else:
                merged.append((start, end))
        return merged


    def _calc_download_ranges(self,symbol:str,timeframe:str,
                             start:datetime,
                             end:datetime)->tuple[list[tuple[datetime, datetime]],list[str]]:
        """Checks for duplicates between the data stored in the cache and the requested data,
        and returns a range of non-duplicate download data ranges, overap ranges ids, new cache range.
        For example, suppose you have the following data ranges stored in cache
        ----------------------------------
        | id |   start_dt   |   end_dt   |
        ----------------------------------
        | id1 | 2023-01-01 | 2023-01-10  |
        | id2 | 2023-02-03 | 2023-03-11  |
        | id3 | 2023-05-01 | 2023-06-07  |
        ----------------------------------

        If the requested data is 2023-01-05 to 2023-03-07, return 2023-01-11 to 2023-02-02 as the new download range,
        overlapping range ids returns [id1,id2].
        And the new cache_range returns (2023-01-01,2023-03-11).

        Args:
            symbol (str): BTC/USDT, ETH/USDT etc.
            timeframe (str): 1m, 1d etc.
            start (datetime): datetime object,
                  ex) datetime(2023, 1, 5), datetime(2023, 1, 5, 12, 1, 0, 0)
            end (datetime): datetime object,
                  ex) datetime(2023, 3, 7), datetime(2023, 3, 7, 10, 14, 0, 0)

        Returns:
            tuple[list[tuple[datetime, datetime]],list[str]]: (new download ranges,overap range ids,new cache range)
        """
        cache_file = self.get_cache_file_name(symbol, timeframe)
        if not os.path.exists(cache_file):
            return [(start, end)],[],(start, end)
        if os.path.exists(cache_file):
            # get cache data ranges (id, start_dt, end_dt)
            with duckdb.connect(cache_file) as con:
                df = con.execute("""select * from cache_dt_ranges""").fetch_df()
        if len(df) > 0:
            return self._find_non_overlapping_range(df,start, end)
        else:
            return [(start, end)],[],(start, end)


    def _find_non_overlapping_range(self,df:DataFrame,
                                    new_start:datetime, new_end:datetime)->list[list,list,tuple]:
        """Checks for duplicates between the data stored in the cache and the requested data,
        and returns a range of non-duplicate download data ranges, overap ranges ids, new cache range.

        Args:
            df (DataFrame): data ranges stored in cache (id, start_dt, end_dt)
            new_start (datetime): Data request start date time,ex) datetime(2023, 1, 5), datetime(2023, 1, 5, 12, 1, 0, 0)
            new_end (datetime): Data request end date time, ex) datetime(2023, 3, 7), datetime(2023, 3, 7, 10, 14, 0, 0)

        Returns:
            list[list,list,tuple]: (new download ranges,overap range ids,new cache range)
        """

        # find overlapping ranges
        def find_overlapping_range(row):
            id=row['id']
            e=row['end_dt']
            s=row['start_dt']
            if s <= new_end and new_start <= e:
                return  id, s, e
            else:
                return pd.NaT,pd.NaT,pd.NaT

        overap = df.apply(find_overlapping_range, axis=1)
        df['id'], df['start_dt'],df['end_dt'] = zip(*overap)
        df.dropna(inplace=True)

        if len(df) == 0:
            return [(new_start,new_end)],[], (new_start,new_end)

        df.sort_values(by='start_dt', inplace=True)
        df.reset_index(drop=True, inplace=True)
        dt_start,dt_end = df.start_dt.min(),df.end_dt.max()

        ranges = []

        start = new_start
        end = new_end

        if new_start < dt_start:
            ranges.append((new_start,df.start_dt.iloc[0]))
        else:
            start = dt_start

        if len(df) > 1:
            for i in  range(0,len(df)-1):
                ranges.append((df.end_dt.iloc[i], df.start_dt.iloc[i+1]))

        if new_end > dt_end:
            ranges.append((df.end_dt.iloc[-1],new_end))
        else:
            end = dt_end

        return ranges, df.id.tolist(), (start,end)


    def _get_barset_from_api(self, symbol:str, timeframe:str,
                             limit:int=None, start:datetime=None, end:datetime=None,
                             *, price: str | None = None)->Union[DataFrame ,None]:
        """Use CCXT to get historical candle data for a given cryptocurrency symbol and time parameters.
        Outputs a dataframe open, high, low, close columns and a native timezone index.

        Args:
            symbol (str): BTC/USDT, ETH/USDT etc.
            timeframe (str): 1m, 1d etc.
            limit (int, optional): max download limit. Defaults to None.
            start (datetime, optional): When to start downloading data. Defaults to None.
            end (datetime, optional): When the data download ends. Defaults to None.

        Raises:
            Exception: Raise an exception if there is no start or end date.
        Returns:
            DataFrame: candle data (datetime, open, high, low, close, volume)
        """

        if not self.api.has["fetchOHLCV"]:
            logger.error("Exchange does not support fetching OHLCV data")

        from lumibot.tools.symbol_normalization import (
            build_ccxt_crypto_symbol,
            crypto_ccxt_symbol_candidates,
            resolve_ccxt_market_symbol,
        )

        exchange_id = getattr(self.api, "id", None) or getattr(self, "exchange_id", None)
        requested_symbol = symbol
        normalized_symbol = build_ccxt_crypto_symbol(symbol, exchange_id=exchange_id) or symbol
        resolved_symbol = resolve_ccxt_market_symbol(
            getattr(self.api, "markets", None),
            normalized_symbol,
            exchange_id=exchange_id,
        )
        if resolved_symbol is None:
            # Also try the raw request in case callers already passed a market id alias.
            resolved_symbol = resolve_ccxt_market_symbol(
                getattr(self.api, "markets", None),
                requested_symbol,
                exchange_id=exchange_id,
            )
        if resolved_symbol is None:
            tried = crypto_ccxt_symbol_candidates(normalized_symbol, exchange_id=exchange_id)
            logger.error(
                "A request for market data for %s was submitted. "
                "The market for that pair does not exist on %s after crypto symbol normalization. "
                "Tried: %s. "
                "For Coinbase spot history use CCXT unified USD form like BTC/USD "
                "(base Asset('BTC') + quote USD), not BTC-USD or BTC-USD/USD.",
                requested_symbol,
                exchange_id or "ccxt",
                tried,
            )
            # Raise instead of silently returning empty candles so backtests cannot
            # complete with zero trades when the only issue was symbol/data resolution.
            raise ValueError(
                f"CCXT market not found for {requested_symbol!r} on {exchange_id or 'ccxt'}. "
                f"Tried {tried}. Use BASE/QUOTE (e.g. BTC/USD) rather than BTC-USD or BTC-USD/USD."
            )
        if resolved_symbol != requested_symbol:
            logger.info(
                "Normalized crypto CCXT symbol %s -> %s for %s market data",
                requested_symbol,
                resolved_symbol,
                exchange_id or "ccxt",
            )
        symbol = resolved_symbol
        market = self.api.markets.get(symbol, None)
        if market is None:
            logger.error(
                f"A request for market data for {symbol} was submitted. " f"The market for that pair does not exist"
            )
            return self._empty_ohlcv_frame()

        if end is None or start is None:
            raise Exception("Start and end must be specified")

        if limit is None:
            limit = self.max_download_limit

        if timeframe not in _TIMEFRAME_SECONDS:
            raise ValueError(f"Unsupported CCXT timeframe {timeframe!r}; expected one of {sorted(_TIMEFRAME_SECONDS)}")

        endunix = self.api.parse8601(end.strftime("%Y-%m-%d %H:%M:%S"))
        timeframe_ms = _TIMEFRAME_SECONDS[timeframe] * 1000

        frames: list[DataFrame] = []
        total_rows = 0
        curr_start = self.api.parse8601(start.strftime("%Y-%m-%d %H:%M:%S"))
        curr_start = curr_start if curr_start > 0 else 0

        cnt = 0

        api_exchange_id = str(getattr(self.api, "id", None) or "").strip().lower()
        loop_limit = 300
        try:
            features = getattr(self.api, "features", None) or {}
            market_type = (market or {}).get("type") or "spot"
            node = features.get(market_type) or {}
            if "fetchOHLCV" not in node:
                sub_type = "linear" if (market or {}).get("linear", True) else "inverse"
                node = node.get((market or {}).get("subType") or sub_type) or {}
            advertised_limit = (node.get("fetchOHLCV") or {}).get("limit")
            if advertised_limit and int(advertised_limit) > loop_limit:
                loop_limit = min(int(advertised_limit), 1000)
        except (TypeError, ValueError, AttributeError):
            pass
        if api_exchange_id in _COINBASE_OHLCV_EXCHANGES:
            # Coinbase's candles API enforces a 300-bar span; keep page_span_ms aligned with it.
            loop_limit = min(loop_limit, 300)

        rate_limit = 10  # Requests per second in burst.
        page_span_ms = loop_limit * timeframe_ms
        max_pages = max(1, math.ceil(max(endunix - curr_start, 0) / (300 * timeframe_ms)) + 5)

        while curr_start <= endunix:
            cnt += 1
            from lumibot.tools.ccxt_phemex import fetch_ohlcv, fetch_mark_ohlcv
            fetch = fetch_mark_ohlcv if price == "mark" else fetch_ohlcv
            try:
                candles = fetch(self.api, symbol, timeframe, since=curr_start, limit=loop_limit, params={})
            except ccxt.BadRequest:
                if loop_limit <= 300:
                    raise
                loop_limit = 300
                page_span_ms = loop_limit * timeframe_ms
                candles = fetch(self.api, symbol, timeframe, since=curr_start, limit=loop_limit, params={})
            if candles is None:
                return None

            df = pd.DataFrame(candles, columns=["datetime",
                                                "open", "high", "low", "close", "volume"])
            df["datetime"] = pd.to_datetime(df["datetime"], unit="ms")
            df = df.set_index("datetime")

            next_start = curr_start + page_span_ms

            if len(df) > 0:
                last_curr_end = self.api.parse8601(df.index[-1].strftime("%Y-%m-%d %H:%M:%S"))
                if api_exchange_id in _BOUNDED_OHLCV_WINDOW_EXCHANGES and len(df) < loop_limit:
                    # Bounded-window exchanges already returned every candle in [curr_start, curr_start + page_span_ms).
                    # Advance past the empty tail so thinly traded pairs do not re-query quiet minutes or exhaust max_pages.
                    next_start = max(last_curr_end + timeframe_ms, curr_start + page_span_ms)
                else:
                    next_start = max(last_curr_end + timeframe_ms, curr_start + timeframe_ms)
                frames.append(df)
                total_rows += len(df)
            else:
                last_curr_end = None

            if total_rows >= limit and last_curr_end is not None and last_curr_end >= endunix:
                break
            if last_curr_end is not None and last_curr_end >= endunix:
                break
            if next_start <= curr_start:
                break
            curr_start = next_start

            # CCXT spaces requests to the exchange's published limit when enableRateLimit is on;
            # only pause by hand when it is off (a second pause nearly doubles a cold download).
            if cnt % rate_limit == 0 and not getattr(self.api, "enableRateLimit", False):
                time.sleep(1)

            # Catch if endless loop.
            if cnt > max_pages:
                raise RuntimeError(
                    f"CCXT OHLCV pagination did not reach requested end for {symbol} {timeframe}: "
                    f"last_since={pd.to_datetime(curr_start, unit='ms')} end={end}"
                )

        if not frames:
            return self._empty_ohlcv_frame()

        df_ret = frames[0] if len(frames) == 1 else pd.concat(frames)
        df_ret = df_ret.sort_index()

        start_ts = pd.Timestamp(start)
        end_ts = pd.Timestamp(end)
        df_ret = df_ret[(df_ret.index >= start_ts) & (df_ret.index <= end_ts)]
        # Drop repeated pages by timestamp only. Two different minutes can carry
        # identical prices and volume (a quiet market); both are real candles.
        df_ret = df_ret[~df_ret.index.duplicated(keep="first")]
        df_ret.reset_index(inplace=True)

        return df_ret


    def _fill_missing_data(self, df:DataFrame, freq:str)->DataFrame:
        """Normalize provider candles without fabricating missing executable bars.

        Args:
            df (DataFrame): candle data (datetime, open, high, low, close, volume)
            freq (str): 1m, 1d etc.

        Returns:
            DataFrame: candle data (datetime, open, high, low, close, volume, missing)
        """
        return self._filter_executable_rows(df)

    def _empty_ohlcv_frame(self) -> DataFrame:
        return pd.DataFrame(
            {
                "datetime": pd.Series(dtype="datetime64[ns]"),
                "open": pd.Series(dtype="float64"),
                "high": pd.Series(dtype="float64"),
                "low": pd.Series(dtype="float64"),
                "close": pd.Series(dtype="float64"),
                "volume": pd.Series(dtype="float64"),
                "missing": pd.Series(dtype="int64"),
            }
        )

    def _count_timeframe_units(self, start: datetime, end: datetime, timeframe: str) -> int:
        seconds = _TIMEFRAME_SECONDS.get(timeframe)
        if seconds is None:
            raise ValueError(f"Unsupported CCXT timeframe {timeframe!r}; expected one of {sorted(_TIMEFRAME_SECONDS)}")
        return max(0, math.ceil((end - start).total_seconds() / seconds))

    def _split_download_range(
        self,
        start: datetime,
        end: datetime,
        timeframe: str,
        limit: int,
    ) -> list[tuple[datetime, datetime]]:
        if limit <= 0:
            raise ValueError(f"CCXT download limit must be positive, got {limit!r}")

        seconds = _TIMEFRAME_SECONDS.get(timeframe)
        if seconds is None:
            raise ValueError(f"Unsupported CCXT timeframe {timeframe!r}; expected one of {sorted(_TIMEFRAME_SECONDS)}")

        if start > end:
            return []

        total_units = self._count_timeframe_units(start, end, timeframe)
        if total_units <= limit:
            return [(start, end)]

        chunks = []
        step = timedelta(seconds=seconds * limit)
        chunk_start = start
        while chunk_start <= end:
            next_start = chunk_start + step
            chunk_end = min(end, next_start - timedelta(microseconds=1))
            if chunk_end < chunk_start:
                break
            chunks.append((chunk_start, chunk_end))
            chunk_start = next_start

        self.logger.info(
            "Split CCXT %s download range %s -> %s into %s chunks under limit %s",
            timeframe,
            start,
            end,
            len(chunks),
            limit,
        )
        return chunks

    def _filter_executable_rows(self, df:Union[DataFrame, None])->DataFrame:
        """Return only real provider bars that are safe to expose to strategies."""
        if df is None or df.empty:
            return self._empty_ohlcv_frame()

        df = df.copy()
        if "datetime" not in df.columns:
            df.reset_index(inplace=True)
            if "datetime" not in df.columns and "index" in df.columns:
                df.rename(columns={"index": "datetime"}, inplace=True)

        if "datetime" not in df.columns:
            return self._empty_ohlcv_frame()

        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
        df.dropna(subset=["datetime"], inplace=True)

        if "missing" in df.columns:
            try:
                missing_values = df["missing"].fillna(0).astype(int)
                df = df[missing_values == 0]
            except Exception:
                df = df[df["missing"].isna() | df["missing"].isin([0, False, "0", "False", "false"])]

        for col in ("open", "high", "low", "close"):
            if col not in df.columns:
                return self._empty_ohlcv_frame()
            df[col] = pd.to_numeric(df[col], errors="coerce")

        if "volume" not in df.columns:
            df["volume"] = 0
        df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0)

        df.dropna(subset=["open", "high", "low", "close"], inplace=True)
        if df.empty:
            return self._empty_ohlcv_frame()

        df["missing"] = 0
        df = df[_OHLCV_CACHE_COLUMNS]
        df.drop_duplicates(inplace=True, subset=["datetime"])
        df.sort_values("datetime", inplace=True)
        df.reset_index(drop=True, inplace=True)
        return df


    def _table_str(self, df, headers="keys"):
        return tabulate(df, headers=headers, tablefmt='psql')

if __name__ == "__main__":
    exchange_id = "binance"
    symbol = "SOL/USDT"
    timeframe = "1m"

    cache = CcxtCacheDB(exchange_id)

    cache_file_path = cache.get_cache_file_name(symbol,timeframe)
     # Remove cache file if exists.
    if os.path.exists(cache_file_path):
        os.remove(cache_file_path)

    # no overap new download range
    start = datetime(2023, 3, 1)
    end = datetime(2023, 3, 11)
    df = cache.download_ohlcv(symbol,timeframe,start,end)
    print(f"data length: {len(df)}")

    # no overap new download range
    start = datetime(2023, 3, 13)
    end = datetime(2023, 3, 15)
    df = cache.download_ohlcv(symbol,timeframe,start,end)
    print(f"data length: {len(df)}")

    # fully overap download range, no download
    start = datetime(2023, 3, 13)
    end = datetime(2023, 3, 14)
    df = cache.download_ohlcv(symbol,timeframe,start,end)
    print(f"data length: {len(df)}")

    # no overap new download range
    start = datetime(2023, 4, 5)
    end = datetime(2023, 4, 7)
    df = cache.download_ohlcv(symbol,timeframe,start,end)
    print(f"data length: {len(df)}")

    # Partially nested download ranges
    # cache ranges updated
    start = datetime(2023, 3, 9)
    end = datetime(2023, 3, 17)
    df = cache.download_ohlcv(symbol,timeframe,start,end)
    print(f"data length: {len(df)}")

    df = cache.get_data_from_cache("SOL/USDT","1m",datetime(2000,1,1),datetime(2025,1,1))
    print(f"total data length: {len(df)}")
