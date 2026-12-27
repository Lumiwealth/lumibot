import logging
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Dict, Union

import numpy as np
import pandas as pd
import pytz
from pandas import DataFrame

logger = logging.getLogger(__name__)

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.data_sources import DataSourceBacktesting
from lumibot.entities import Asset, Bars
from lumibot.tools import CcxtCacheDB


class CcxtBacktestingData(DataSourceBacktesting):
    """Use CcxtCacheDB to download and cache data.
    """
    # SOURCE must be `CCXT` for the DataSourceBacktesting to work
    # `CCXT` is used in DataSource name
    SOURCE = "CCXT"
    MIN_TIMESTEP = "minute"
    TIMESTEP_MAPPING = [
        {"timestep": "minute", "representations": ["1m"]},
        {"timestep": "hour", "representations": ["1h"]},
        {"timestep": "day", "representations": ["1d"]},
    ]

    def __init__(self, *args, auto_adjust:bool=False, **kwargs):
        # max data download limit
        # from current date to max data download limit
        download_limit = None
        exchange_id = "binance"
        if kwargs:
            download_limit = kwargs.pop("max_data_download_limit", download_limit)
            exchange_id = kwargs.pop("exchange_id", exchange_id)

        super().__init__(*args, **kwargs)
        self.name = exchange_id
        self.auto_adjust = auto_adjust
        self._data_store = {}
        # The number of historical data is downloaded earlier than the start date when downloading historical data.
        self._download_start_dt_prebuffer = 300

        self.cache_db = CcxtCacheDB(self.name,max_download_limit=download_limit)

    def get_market(self, asset, quote=None):
        return self.cache_db.get_market(asset, quote)

    def get_contract_spec(self, asset, quote=None):
        return self.cache_db.get_contract_spec(asset, quote)

    def get_funding_events(self, asset, start, end):
        supplied = super().get_funding_events(asset, start, end)
        if supplied is not None:
            return supplied
        rows = self.cache_db.get_funding_events(asset, self.datetime_start, self.datetime_end)
        if rows is None:
            return None
        return [row for row in self._perpetual_rows(rows) if start <= row["timestamp"] <= end]

    def get_perpetual_mark(self, asset, at):
        mark, exact = self.cache_db.get_perpetual_mark(asset, at)
        if mark is not None:
            return mark, exact
        return super().get_perpetual_mark(asset, at)

    def get_funding_coverage(self, asset):
        return self.cache_db.get_funding_coverage(asset)

    def _history_symbol(self, asset, quote=None):
        from lumibot.tools.symbol_normalization import build_ccxt_crypto_symbol

        if isinstance(asset, tuple):
            asset, quote = asset
        quote_symbol = getattr(quote, "symbol", quote if isinstance(quote, str) else None)
        symbol = build_ccxt_crypto_symbol(getattr(asset, "symbol", asset), quote_symbol)
        if getattr(asset, "asset_type", None) == "crypto_future" and ":" not in symbol:
            return self.get_market(asset, quote)["symbol"]
        return symbol


    def _to_utc_timezone(self, dt:datetime)->datetime:
        if dt.tzinfo is not None:
            dt = dt.astimezone(pytz.utc)
        else:
            dt = pytz.utc.localize(dt)
        return dt


    def _append_data(self, key:str, data:DataFrame)->DataFrame:
        """Adds data to a dict and returns the data.

        Args:
            key (str): BTC_USDT_1d, ETH_USDT_1d, etc
            data (DataFrame): ohlcv data (datetime, open, high, low, close, volume)

        Returns:
            DataFrame: ohlcv data
        """
        data["price_change"] = data["close"].pct_change()
        data["dividend_yield"] = 0
        data["return"] = data["dividend_yield"] + data["price_change"]
        self._data_store[key] = data
        return data


    def _pull_source_symbol_bars(
        self, asset:tuple[Asset,Asset], length:int = None, timestep:str=MIN_TIMESTEP,
            timeshift:int=None, quote=Asset, exchange:Any=None, include_after_hours:bool=True
    )->Union[DataFrame,None]:
        """Gets the OHCLV data for a specific asset.

        Args:
            asset (tuple[Asset,Asset]): base asset and quote asset
                                        ex) (Asset(symbol="SOL",asset_type="crypto"),Asset(symbol="USDT",asset_type="crypto"))
            length (int, optional): Number of data to import. Defaults to None.
            timestep (str, optional): "day", "hour", "minute". Defaults to "minute".
            timeshift (int, optional): The amount of shift for a given datetime. Defaults to None.
            quote (Asset, optional): quote asset. Defaults to Asset.
            exchange (Any, optional): exchange. Defaults to None.
            include_after_hours (bool, optional): include_after_hours. Defaults to True.

        Returns:
            DataFrame: candle data
        """
        if exchange is not None:
            logger.warning(
                f"the exchange parameter is not implemented for CcxtData, but {exchange} was passed as the exchange"
            )

        symbol = self._history_symbol(asset, quote)

        parsed_timestep = self._parse_source_timestep(timestep, reverse=True)
        symbol_timestep = f"{symbol}_{parsed_timestep}"
        if symbol_timestep in self._data_store:
            data = self._data_store[symbol_timestep]
        else:
            data = self._pull_source_bars([asset],length,timestep,timeshift,quote,include_after_hours)
            if data is None or data[symbol] is None or data[symbol].empty:
                message = f"{self.SOURCE} did not return data for asset {symbol}. Make sure this symbol is valid."
                logger.error(message)
                return None
            data = self._append_data(symbol_timestep, data[symbol])

        end = self.get_datetime()
        if timeshift:
            end = end - timeshift

        end = self.to_default_timezone(end)
        # CCXT stamps candles at their OPEN. Research may consume their OHLCV
        # only after the whole interval closes, not its future close/high/low.
        bar_duration, _ = self.convert_timestep_str_to_timedelta(timestep)
        cutoff = end - bar_duration
        if isinstance(data.index, pd.DatetimeIndex) and data.index.is_monotonic_increasing:
            # PERF: O(log N) searchsorted + zero-mask slice instead of copying the entire
            # history frame on every bar. Equivalent to `data[data.index + bar_duration <= end]`.
            cutoff_ts = pd.Timestamp(cutoff)
            if data.index.tz is not None:
                cutoff_ts = cutoff_ts.tz_localize(data.index.tz) if cutoff_ts.tzinfo is None else cutoff_ts.tz_convert(data.index.tz)
            elif cutoff_ts.tzinfo is not None:
                cutoff_ts = cutoff_ts.tz_localize(None)
            pos = int(data.index.searchsorted(cutoff_ts, side="right"))
            if length is None:
                return data.iloc[:pos]
            start_pos = max(0, pos - int(length)) if length > 0 else pos
            return data.iloc[start_pos:pos]

        result_data = data[data.index + bar_duration <= end]

        if length is None:
            return result_data

        return result_data.tail(length)

    def _pull_source_bars(
            self,
            assets: tuple[Asset,Asset],
            length: int,
            timestep: str = MIN_TIMESTEP,
            timeshift: int = None,
            quote: Asset = None,
            include_after_hours: bool = False
    ) -> Dict:
        """pull broker bars for a list assets"""
        parsed_timestep = self._parse_source_timestep(timestep, reverse=True)

        result = {}
        for asset in assets:
            symbol = self._history_symbol(asset, quote)

            # convert native timezone aware
            start_dt = self._to_utc_timezone(self.datetime_start)
            end_dt = self._to_utc_timezone(self.datetime_end)

            if parsed_timestep == "1d":
                start_dt = start_dt - timedelta(days=self._download_start_dt_prebuffer)
            elif parsed_timestep == "1h":
                start_dt = start_dt - timedelta(hours=self._download_start_dt_prebuffer)
            else:
                start_dt = start_dt - timedelta(minutes=self._download_start_dt_prebuffer)

            data = self.cache_db.download_ohlcv(
                symbol,parsed_timestep,
                start_dt,
                end_dt
            )

            if data is not None and not data.empty:
                data.index = data.index.tz_localize("UTC")
                data.index = data.index.tz_convert(LUMIBOT_DEFAULT_PYTZ)
            result[symbol] = data

        return result

    def get_historical_prices(self, asset:tuple[Asset,Asset], length:int, timestep:str=None,
            timeshift:int=None, quote:Asset=None, exchange:Any=None, include_after_hours:bool=True
    )->Bars:
        """Get bars for a given asset"""
        if isinstance(asset, str):
            asset = Asset(symbol=asset,asset_type="crypto")

        if not timestep:
            timestep = self.get_timestep()

        response = self._pull_source_symbol_bars(
            asset,
            length,
            timestep=timestep,
            timeshift=timeshift,
            quote=quote,
            exchange=exchange,
            include_after_hours=include_after_hours,
        )
        if isinstance(response, float):
            return response
        elif response is None:
            return None

        bars = self._parse_source_symbol_bars(response, asset, quote=quote, length=length)
        return bars

    # Get pricing data for an asset for the entire backtesting period
    def get_historical_prices_between_dates(
        self,
        asset:tuple[Asset,Asset],
        timestep:str="minute",
        quote:Asset=None,
        exchange:Any=None,
        include_after_hours:bool=True,
        start_date:datetime=None,
        end_date:datetime=None,
    )->Bars:
        parsed_timestep = self._parse_source_timestep(timestep, reverse=True)

        symbol = self._history_symbol(asset, quote)

        # convert utc timezone
        start_dt = self._to_utc_timezone(start_date)
        end_dt = self._to_utc_timezone(end_date)

        # Cache data is stored in UTC time. Use the normal download/cache path
        # here so cold-cache full-window backtests populate CCXT data instead of
        # behaving like the symbol has no history.
        data = self.cache_db.download_ohlcv(symbol, parsed_timestep, start_dt, end_dt)
        if data is None or data.empty:
            return None

        # convert to lumibot default timezone
        data.index  = data.index.tz_localize("UTC")
        data.index = data.index.tz_convert(LUMIBOT_DEFAULT_PYTZ)

        bars = self._parse_source_symbol_bars(data, asset, quote=quote)
        return bars


    def _parse_source_symbol_bars(self, response:DataFrame, asset:tuple[Asset,Asset],
                                  quote:Asset=None, length:int=None)->Bars:
        # Parse the dataframe returned from CCXT.
        bars = Bars(response, self.SOURCE, asset, quote=quote, raw=response)
        return bars

    def get_last_price(self, asset, timestep=None, quote=None, exchange=None, **kwargs) -> Union[float, Decimal, None]:
        """Takes an asset and returns the last known price of close"""
        if isinstance(asset, str):
            asset = Asset(symbol=asset, asset_type="crypto")
        if timestep is None:
            timestep = self.get_timestep()

        if (
            "get_historical_prices" not in self.__dict__
            and type(self).get_historical_prices is CcxtBacktestingData.get_historical_prices
        ):
            response = self._pull_source_symbol_bars(
                asset,
                1,
                timestep=timestep,
                timeshift=None,
                quote=quote,
                exchange=exchange,
            )
        else:
            bars = self.get_historical_prices(asset, 1, timestep=timestep, quote=quote)
            if isinstance(bars, float):
                return bars
            if bars is None:
                return None
            response = bars.df

        if isinstance(response, float):
            return response
        if response is None or getattr(response, "empty", True):
            return None

        if hasattr(response, "iloc"):
            close_ = response["close"].iat[-1]
        else:
            close_ = response["close"][0]
        if isinstance(close_, np.int64):
            close_ = Decimal(close_.item())
        return close_


    def get_chains(self, asset):
        """
        Get the chains for a given asset.  This is not implemented for BinanceData becuase Yahoo does not support
        historical options data."""

        raise NotImplementedError(
            "CcxtBactestingData does not support historical options data. If you need this "
            "feature, please use a different data source."
        )


    def get_strikes(self, asset):
        raise NotImplementedError(
            "CcxtBactestingData does not support historical options data. If you need this "
            "feature, please use a different data source."
        )

if __name__ == "__main__":
    # kwargs = {
    #     "max_data_download_limit":10000,
    # }

    start_date = datetime(2023,12,15)
    end_date = datetime(2023,12,31)

    # b = BinanceData(start_date,end_date, **kwargs)
    b = CcxtBacktestingData(start_date,end_date)
    r = b.get_historical_prices(
        asset=(Asset(symbol="SOL",asset_type="crypto"),Asset(symbol="USDT",asset_type="crypto")),
        length=20,
        timestep="day",
    )
    print(r)
    r = b.get_last_price(
        asset=(Asset(symbol="SOL",asset_type="crypto"),Asset(symbol="USDT",asset_type="crypto")),
        timestep="day",
    )
    print(r)
