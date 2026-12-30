import datetime
from decimal import Decimal
from typing import Optional, Union

import numpy as np
import pandas as pd

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ as DEFAULT_PYTZ
from lumibot.tools.candles import resample_ohlcv
from lumibot.tools.helpers import parse_timestep_qty_and_unit, safe_tz_localize, to_datetime_aware
from lumibot.tools.lumibot_logger import get_logger

from .asset import Asset
from .dataline import Dataline

logger = get_logger(__name__)

# PERF: Constants used in tight quote loops (avoid per-call allocations).
_DATA_REQUIRED_PRICE_COLS = ("open", "high", "low", "close", "volume")
_DATA_QUOTE_COLS = (
    "bid",
    "ask",
    "bid_size",
    "ask_size",
    "bid_condition",
    "ask_condition",
    "bid_exchange",
    "ask_exchange",
)
# Price fields keep the provider's precision (None = no rounding). They were rounded to 2 decimals,
# so a sub-cent crypto quote (SHIB 0.0000124) became 0.0 and was then dropped as non-positive.
_DATA_QUOTE_FIELDS = {
    "open": ("open", None),
    "high": ("high", None),
    "low": ("low", None),
    "close": ("close", None),
    "volume": ("volume", 0),
    "bid": ("bid", None),
    "ask": ("ask", None),
    "bid_size": ("bid_size", 0),
    "bid_condition": ("bid_condition", 0),
    "bid_exchange": ("bid_exchange", 0),
    "ask_size": ("ask_size", 0),
    "ask_condition": ("ask_condition", 0),
    "ask_exchange": ("ask_exchange", 0),
    "last_bid_time": ("last_bid_time", None),
    "last_ask_time": ("last_ask_time", None),
}

# PERF: module-level sentinel used to avoid eager-evaluating fallbacks in `getattr()` hot paths.
_MISSING = object()
_ITER_INDEX_DICT_MAX_ROWS = 50_000

# Set the option to raise an error if downcasting is not possible (if available in this pandas version)
try:
    pd.set_option('future.no_silent_downcasting', True)
except (pd._config.config.OptionError, AttributeError):
    # Option not available in this pandas version, skip it
    pass


_EPOCH_UTC = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def _intraday_bar_state(index_ns, i, dt, *, timestep, index_tz, cache_owner):
    """Return "closed", "forming" or None for the intraday bar at row ``i`` at time ``dt``.

    Minute and hour bars are stamped at their start (verified for IBKR and ThetaData trade bars:
    SPY 2024-01-30 09:30 has open 490.56 and close 490.92 in both). A bar is closed once
    ``bar_start + length <= dt``; before that its close, high, low and volume are the future.
    The length is the larger of the nominal step (1 minute or 1 hour) and the most common spacing
    in the series, so 5-minute bars stored as "minute" and hourly bars after a 09:30 half-hour bar
    are never treated as closed early. None means not an intraday bar at or before ``dt``.
    """
    nominal_ns = 60_000_000_000 if timestep == "minute" else 3_600_000_000_000 if timestep == "hour" else None
    if nominal_ns is None or index_ns is None:
        return None
    n = len(index_ns)
    try:
        i = int(i)
    except Exception:
        return None
    if i < 0 or i >= n:
        return None
    try:
        if isinstance(dt, pd.Timestamp):
            if dt.tzinfo is None and index_tz is not None:
                dt_ns = int(safe_tz_localize(dt, index_tz).value)
            elif dt.tzinfo is not None and index_tz is None:
                dt_ns = int(dt.tz_localize(None).value)
            else:
                dt_ns = int(dt.value)
        elif isinstance(dt, datetime.datetime) and dt.tzinfo is not None and index_tz is not None:
            delta = dt - _EPOCH_UTC
            dt_ns = ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
        else:
            ts = pd.Timestamp(dt)
            if ts.tzinfo is None and index_tz is not None:
                ts = safe_tz_localize(ts, index_tz)
            elif ts.tzinfo is not None and index_tz is None:
                ts = ts.tz_localize(None)
            dt_ns = int(ts.value)
    except Exception:
        return None
    bar_start = int(index_ns[i])
    if bar_start > dt_ns or (i + 1 < n and int(index_ns[i + 1]) <= dt_ns):
        return None
    native_ns = 0
    native_qty = getattr(cache_owner, "_native_timestep_quantity", None)
    native_unit = getattr(cache_owner, "_native_timestep_unit", None)
    if native_qty is not None and native_unit is not None:
        try:
            qty_int = int(native_qty)
            unit_ns = {
                "second": 1_000_000_000,
                "minute": 60_000_000_000,
                "hour": 3_600_000_000_000,
                "day": 86_400_000_000_000,
            }.get(str(native_unit).strip().lower(), 0)
            if qty_int > 0 and unit_ns > 0:
                native_ns = qty_int * unit_ns
        except (TypeError, ValueError):
            native_ns = 0
    if native_ns > 0:
        return "closed" if bar_start + native_ns <= dt_ns else "forming"
    cached = getattr(cache_owner, "_closed_bar_length_cache", None)
    if cached is None or len(cached) != 3 or cached[0] != n or cached[1] != timestep:
        spacing_ns = 0
        if n > 1:
            diffs = np.diff(np.asarray(index_ns, dtype="int64"))
            dates = pd.DatetimeIndex(index_ns, tz="UTC")
            if index_tz is not None:
                dates = dates.tz_convert(index_tz)
            session_dates = dates.normalize().asi8
            # Overnight/session-separated samples do not establish an intraday cadence.
            intraday = (session_dates[1:] == session_dates[:-1]) | (diffs <= 3_600_000_000_000)
            positive = diffs[(diffs > 0) & intraday]
            if positive.size:
                # Most common spacing: robust to a few odd rows inside 5-minute data and to the
                # gaps of a sparse 1-minute series.
                values, counts = np.unique(positive, return_counts=True)
                spacing_ns = int(values[int(np.argmax(counts))])
        cached = (n, timestep, max(nominal_ns, spacing_ns))
        try:
            cache_owner._closed_bar_length_cache = cached
        except Exception:
            pass
    return "closed" if bar_start + cached[2] <= dt_ns else "forming"


def _intraday_bar_closed_at(index_ns, i, dt, *, timestep, index_tz, cache_owner) -> bool:
    """True when the intraday bar at row ``i`` (the last bar at or before ``dt``) has closed by ``dt``.

    Intraday history hides the bar at ``dt``'s row because it may still be forming. When no later
    bar exists yet (after a session close, overnight, across a gap) that bar may already be
    complete: the 19:59 bar closes at 20:00, but it stayed hidden until the 04:00 bar existed
    (release gate 2026-09-25). See `_intraday_bar_state` for the bar length rule.
    """
    return _intraday_bar_state(index_ns, i, dt, timestep=timestep, index_tz=index_tz, cache_owner=cache_owner) == "closed"


def _repair_quote_source_times(frame, before_fill, segment_ids=None):
    """Carry a timestamp only with its quote event, including an unknown-time event."""
    for side in ("bid", "ask"):
        column = f"last_{side}_time"
        if column not in before_fill:
            continue
        if side not in before_fill:
            frame[column] = pd.NaT
            continue
        observed = before_fill[side].notna()
        event_ids = observed.cumsum()
        groups = event_ids if segment_ids is None else [event_ids, segment_ids]
        times = before_fill[column].where(observed).groupby(groups).ffill()
        frame[column] = times.where(frame[side].notna())


def _warn_off_grid_actions(owner, frame, index):
    """Warn once about real actions omitted inside the retained alignment window."""
    if len(index) == 0 or getattr(owner, "_off_grid_actions_warned", False):
        return

    omitted_columns = []
    for column in ("dividend", "stock_splits"):
        if column not in frame:
            continue
        events = frame[column]
        event_index = events.index[events.notna() & events.ne(0)]
        # Trimming the requested window and keeping the first duplicate are
        # established policies. Only inspect surviving events inside that window.
        event_index = event_index[(event_index >= index[0]) & (event_index <= index[-1])]
        if len(event_index) and not event_index.isin(index).all():
            omitted_columns.append(column)

    if omitted_columns:
        logger.warning(
            "Corporate-action alignment for %s omitted nonzero %s events between %s and %s "
            "because their timestamps are absent from the target index. "
            "Check the action timestamps and alignment index.",
            owner.asset,
            ", ".join(omitted_columns),
            index[0],
            index[-1],
        )
        owner._off_grid_actions_warned = True


class Data:
    """Input and manage Pandas dataframes for backtesting.

    Parameters
    ----------
    asset : Asset Object
        Asset to which this data is attached.
    df : dataframe
        Pandas dataframe containing OHLCV etc. trade data. Loaded by user
        from csv.
        Index is date and must be pandas datetime64.
        Columns are strictly ["open", "high", "low", "close", "volume"]
    quote : Asset Object
        The quote asset for this data. If not provided, then the quote asset will default to USD.
    date_start : Datetime or None
        Starting date for this data, if not provided then first date in
        the dataframe.
    date_end : Datetime or None
        Ending date for this data, if not provided then last date in
        the dataframe.
    trading_hours_start : datetime.time or None
        If not supplied, then default is 0001 hrs.
    trading_hours_end : datetime.time or None
        If not supplied, then default is 2359 hrs.
    timestep : str
        Either "minute" (default) or "day"
    localize_timezone : str or None
        If not None, then localize the timezone of the dataframe to the
        given timezone as a string. The values can be any supported by tz_localize,
        e.g. "US/Eastern", "UTC", etc.

    Attributes
    ----------
    asset : Asset Object
        Asset object to which this data is attached.
    sybmol : str
        The underlying or stock symbol as a string.
    df : dataframe
        Pandas dataframe containing OHLCV etc trade data. Loaded by user
        from csv.
        Index is date and must be pandas datetime64.
        Columns are strictly ["open", "high", "low", "close", "volume"]
    date_start : Datetime or None
        Starting date for this data, if not provided then first date in
        the dataframe.
    date_end : Datetime or None
        Ending date for this data, if not provided then last date in
        the dataframe.
    trading_hours_start : datetime.time or None
        If not supplied, then default is 0001 hrs.
    trading_hours_end : datetime.time or None
        If not supplied, then default is 2359 hrs.
    timestep : str
        Either "minute" (default) or "day"
    datalines : dict
        Keys are column names like `datetime` or `close`, values are
        numpy arrays.
    iter_index : Pandas Series
        Datetime in the index, range count in values. Used to retrieve
        the current df iteration for this data and datetime.

    Methods
    -------
    set_times
        Sets the start and end time for the data.
    repair_times_and_fill
        After all time series merged, adjust the local dataframe to reindex and fill nan's.
    columns
        Adjust date and column names to lower case.
    set_date_format
        Ensure datetime in local datetime64 format.
    set_dates
        Set start and end dates.
    trim_data
        Trim the dataframe to match the desired backtesting dates.
    to_datalines
        Create numpy datalines from existing date index and columns.
    get_iter_count
        Returns the current index number (len) given a date.
    check_data (wrapper)
        Validates if the provided date, length, timeshift, and timestep
        will return data. Runs function if data, returns None if no data.
    get_last_price
        Gets the last price from the current date.
    _get_bars_dict
        Returns bars in the form of a dict.
    get_bars
        Returns bars in the form of a dataframe.
    """

    MIN_TIMESTEP = "minute"
    TIMESTEP_MAPPING = [
        {"timestep": "day", "representations": ["1D", "day"]},
        {"timestep": "hour", "representations": ["1H", "hour"]},
        {"timestep": "minute", "representations": ["1M", "minute"]},
    ]

    @property
    def iter_index(self):
        override = self.__dict__.get("_iter_index_override")
        if override is not None:
            return override
        iter_index = pd.Series(self.df.index)
        return pd.Series(iter_index.index, index=iter_index)

    @iter_index.setter
    def iter_index(self, value):
        self.__dict__["_iter_index_override"] = value

    def __init__(
        self,
        asset,
        df,
        date_start=None,
        date_end=None,
        trading_hours_start=datetime.time(0, 0),
        trading_hours_end=datetime.time(23, 59),
        timestep="minute",
        quote=None,
        timezone=None,
    ):
        self.asset = asset
        self.symbol = self.asset.symbol

        if "crypto" == self.asset.asset_type and quote is None:
            raise ValueError(
                f"A crypto asset {self.symbol} was added to data without a corresponding"
                f"`quote` asset. Please add the quote asset. For example, if trying to add "
                f"`BTCUSD` to data, you would need to add `USD` as the quote asset."
                f"Quote must be provided for crypto assets."
            )
        else:
            self.quote = quote

        # Throw an error if the quote is not an asset object
        if self.quote is not None and not isinstance(self.quote, Asset):
            raise ValueError(
                f"The quote asset for Data must be an Asset object. You provided a {type(self.quote)} object."
            )

        if timestep not in ["minute", "hour", "day"]:
            raise ValueError(
                f"Timestep must be one of 'minute', 'hour', or 'day'. You entered: {timestep}"
            )

        self.timestep = timestep

        self.df = self.columns(df)

        # Check if the index is datetime (it has to be), and if it's not then try to find it in the columns
        if str(self.df.index.dtype).startswith("datetime") is False:
            date_cols = [
                "Date",
                "date",
                "Time",
                "time",
                "Datetime",
                "datetime",
                "timestamp",
                "Timestamp",
            ]
            for date_col in date_cols:
                if date_col in self.df.columns:
                    self.df[date_col] = pd.to_datetime(self.df[date_col])
                    self.df = self.df.set_index(date_col)
                    break

        if timezone is not None:
            try:
                self.df.index = self.df.index.tz_localize(timezone, ambiguous="infer", nonexistent="shift_forward")
            except Exception:
                self.df.index = self.df.index.tz_localize(timezone, ambiguous=True, nonexistent="shift_forward")

        # Midnight daily indices are source-calendar labels, not intraday
        # instants. Retain that calendar for date-range comparisons without
        # changing the stored timestamps used by pricing and bar lookups.
        self._day_label_timezone = None
        if self.timestep == "day":
            source_index = pd.to_datetime(self.df.index)
            if (source_index == source_index.normalize()).all():
                self._day_label_timezone = source_index.tz or DEFAULT_PYTZ
        self.df = self.set_date_format(self.df)
        self.df = self.df.sort_index()
        # PERF: many hot paths (quotes/bars) assume the underlying index is unique. Cache this once.
        # When the index is unique and we're not resampling, we can return bars without expensive resample/agg work.
        self._index_is_unique = bool(getattr(self.df.index, "is_unique", False))

        self.trading_hours_start, self.trading_hours_end = self.set_times(trading_hours_start, trading_hours_end)
        self.date_start, self.date_end = self.set_dates(date_start, date_end)

        self.df = self.trim_data(
            self.df,
            self.date_start,
            self.date_end,
            self.trading_hours_start,
            self.trading_hours_end,
        )
        # PERF: `get_bars()` is called extremely frequently in minute-level backtests. Cache the
        # current dataset length once so hot paths don't repeatedly call `len(DatetimeIndex)`.
        try:
            self._data_len = int(len(self.df.index))
        except Exception:
            self._data_len = None
        # PERF: `check_data` compares python datetimes against these bounds in tight loops.
        # Storing them as python datetimes avoids pandas scalar validation/conversion overhead.
        start_ts = self.df.index[0]
        end_ts = self.df.index[-1]
        self.datetime_start = start_ts.to_pydatetime() if isinstance(start_ts, pd.Timestamp) else start_ts
        self.datetime_end = end_ts.to_pydatetime() if isinstance(end_ts, pd.Timestamp) else end_ts

        # PERF: `get_bars()` is called extremely frequently in minute-level backtests.
        # Avoid doing expensive pandas operations (dropna/fillna) on every slice when we can
        # prove the underlying dataset is already complete.
        #
        # This keeps correctness: if the dataset contains NaNs in any OHLC column, we keep
        # the legacy dropna path for every slice.
        self._ohlc_has_nan = False
        self._volume_has_nan = False
        self._dividend_has_nan = False
        self._stock_splits_has_nan = False
        try:
            required = [c for c in ("open", "high", "low", "close") if c in self.df.columns]
            if required:
                try:
                    values = self.df[required].to_numpy(copy=False)
                except Exception:
                    values = self.df[required].to_numpy()
                self._ohlc_has_nan = bool(pd.isna(values).any())
            if "volume" in self.df.columns:
                self._volume_has_nan = bool(pd.isna(self.df["volume"].to_numpy(copy=False)).any())
            if "dividend" in self.df.columns:
                self._dividend_has_nan = bool(pd.isna(self.df["dividend"].to_numpy(copy=False)).any())
            if "stock_splits" in self.df.columns:
                self._stock_splits_has_nan = bool(pd.isna(self.df["stock_splits"].to_numpy(copy=False)).any())
        except Exception:
            self._ohlc_has_nan = True
            self._volume_has_nan = True
            self._dividend_has_nan = True
            self._stock_splits_has_nan = True

        # PERF: `get_bars()` slices and then selects OHLCV columns on every call. Cache a stable
        # OHLCV view once (initialized lazily after `repair_times_and_fill()` so it reflects any
        # NaN filling performed there).
        bars_cols = ["open", "high", "low", "close", "volume"]
        if "dividend" in self.df.columns:
            bars_cols.append("dividend")
        if "stock_splits" in self.df.columns:
            bars_cols.append("stock_splits")
        self._bars_cols = [c for c in bars_cols if c in self.df.columns]
        self._bars_df = None
        # PERF: `get_bars()` performs repeated `col in df.columns` membership checks which go
        # through `Index.__contains__` (hot in minute backtests). Cache the schema facts once.
        self._bars_has_volume = "volume" in self._bars_cols
        self._bars_has_dividend = "dividend" in self._bars_cols
        self._bars_has_stock_splits = "stock_splits" in self._bars_cols
        self._bars_required_cols = [c for c in ("open", "high", "low", "close") if c in self._bars_cols]

    def set_times(self, trading_hours_start, trading_hours_end):
        """Set the start and end times for the data. The default is 0001 hrs to 2359 hrs.

        Parameters
        ----------
        trading_hours_start : datetime.time
            The start time of the trading hours.

        trading_hours_end : datetime.time
            The end time of the trading hours.

        Returns
        -------
        trading_hours_start : datetime.time
            The start time of the trading hours.

        trading_hours_end : datetime.time
            The end time of the trading hours.
        """
        # Set the trading hours start and end times.
        if self.timestep == "minute":
            ts = trading_hours_start
            te = trading_hours_end
        else:
            ts = datetime.time(0, 0)
            te = datetime.time(23, 59, 59, 999999)
        return ts, te

    def columns(self, df):
        # Select columns to use, change to lower case, rename `date` if necessary.
        df.columns = [
            col.lower() if col.lower() in ["open", "high", "low", "close", "volume"] else col for col in df.columns
        ]

        return df

    def set_date_format(self, df):
        df.index.name = "datetime"
        df.index = pd.to_datetime(df.index)
        if not df.index.tzinfo:
            try:
                df.index = pd.to_datetime(df.index).tz_localize(
                    DEFAULT_PYTZ, ambiguous="infer", nonexistent="shift_forward"
                )
            except Exception:
                df.index = pd.to_datetime(df.index).tz_localize(
                    DEFAULT_PYTZ, ambiguous=True, nonexistent="shift_forward"
                )
        elif df.index.tzinfo != DEFAULT_PYTZ:
            df.index = df.index.tz_convert(DEFAULT_PYTZ)
        return df

    def _range_comparison_index(self, index):
        label_timezone = getattr(self, "_day_label_timezone", None)
        if label_timezone is None or index.tz is None:
            return index
        labels = index.tz_convert(label_timezone).tz_localize(None).normalize()
        return labels.tz_localize(index.tz, ambiguous=False, nonexistent="shift_forward")

    def _range_comparison_bound(self, value, index):
        stamp = pd.Timestamp(value)
        if getattr(self, "_day_label_timezone", None) is not None:
            # Daily labels describe calendar dates. A caller's aware bound
            # describes that same calendar window, rather than a UTC instant.
            # Preserve its wall time, including half-open intraday endpoints.
            stamp = stamp.tz_localize(None)
        if stamp.tzinfo is None and index.tz is not None:
            stamp = stamp.tz_localize(index.tz, ambiguous=False, nonexistent="shift_forward")
        return stamp

    def set_dates(self, date_start, date_end):
        # Set the start and end dates of the data.
        for dt in [date_start, date_end]:
            if dt and not isinstance(dt, datetime.datetime):
                raise TypeError(f"Start and End dates must be entries as full datetimes. {dt} " f"was entered")

        if not date_start:
            date_start = self._range_comparison_index(self.df.index).min()
        if not date_end:
            date_end = self._range_comparison_index(self.df.index).max()

        date_start = to_datetime_aware(date_start)
        date_end = to_datetime_aware(date_end)

        date_start = date_start.replace(hour=0, minute=0, second=0, microsecond=0)
        date_end = date_end.replace(hour=23, minute=59, second=59, microsecond=999999)

        return (
            date_start,
            date_end,
        )

    def trim_data(self, df, date_start, date_end, trading_hours_start, trading_hours_end):
        # Trim the dataframe to match the desired backtesting dates.

        comparison_index = self._range_comparison_index(df.index)
        date_start = self._range_comparison_bound(date_start, comparison_index)
        date_end = self._range_comparison_bound(date_end, comparison_index)
        df = df.loc[(comparison_index >= date_start) & (comparison_index <= date_end), :]
        if self.timestep in {"minute", "hour"}:
            df = df.between_time(trading_hours_start, trading_hours_end)
        if df.empty:
            raise ValueError(
                f"When attempting to load a dataframe for {self.asset}, "
                f"an empty dataframe was returned. This is likely due "
                f"to your backtesting start and end dates not being "
                f"within the start and end dates of the data provided. "
                f"\nPlease check that your at least one of your start "
                f"or end dates for backtesting is within the range of "
                f"your start and end dates for your data. "
            )
        return df

    # ./lumibot/build/__editable__.lumibot-3.1.14-py3-none-any/lumibot/entities/data.py:280:
    # FutureWarning: Downcasting object dtype arrays on .fillna, .ffill, .bfill is deprecated and will change in a future version.
    # Call result.infer_objects(copy=False) instead.
    # To opt-in to the future behavior, set `pd.set_option('future.no_silent_downcasting', True)`

    def repair_times_and_fill(self, idx):
        """Align rows and build datalines, keeping actions at their recorded timestamps.

        Warn once if a nonzero action inside the retained window has no matching row.
        """
        # OPTIMIZATION: Use searchsorted instead of expensive boolean indexing
        # Replace: idx[(idx >= self.datetime_start) & (idx <= self.datetime_end)]
        start_pos = idx.searchsorted(self.datetime_start, side='left')
        end_pos = idx.searchsorted(self.datetime_end, side='right')
        idx = idx[start_pos:end_pos]

        # OPTIMIZATION: More efficient duplicate removal
        if self.df.index.has_duplicates:
            self.df = self.df[~self.df.index.duplicated(keep='first')]

        # Calendar alignment creates valuation rows, not new trade observations.
        # Retain provenance across repeated repairs as well as the first repair.
        observed = self.df.get("bar_is_observed", pd.Series(True, index=self.df.index))
        # Provider refreshes concatenate raw rows with previously aligned rows.
        # Missing metadata on those new observations is not calendar padding.
        observed = observed.where(observed.notna(), True).astype(bool)
        if self.timestep != "day":
            source_times = pd.Series(self.df.index, index=self.df.index)
            previous_times = self.df.get("bar_timestamp", source_times)
            source_bar_times = previous_times.fillna(source_times.where(observed))
        _warn_off_grid_actions(self, self.df, idx)

        # Reindex the DataFrame with the new index and forward-fill missing values.
        df = self.df.reindex(idx, method="ffill")
        if self.timestep != "day":
            df["bar_timestamp"] = source_bar_times.reindex(idx, method="ffill")
            df["bar_is_observed"] = observed.reindex(idx, fill_value=False)

        # Check if we have a volume column, if not then add it and fill with 0 or NaN.
        if "volume" in df.columns:
            df.loc[df["volume"].isna(), "volume"] = 0
        else:
            df["volume"] = None

        # CRITICAL FIX: Time-gap aware forward-fill for bid/ask columns
        # Prevent stale weekend/after-hours quote data from being forward-filled
        # into the first bar of a new trading session.
        # The reindex above already did ffill, but we need to UNDO it for bid/ask
        # where there's a large time gap (> 2 hours).
        quote_cols = ["bid", "ask", "bid_size", "ask_size"]
        quote_cols_present = [col for col in quote_cols if col in df.columns]
        apply_quote_session_boundaries = self.timestep in {"minute", "hour"}

        # NOTE: Only apply session-boundary quote clearing for minute data.
        # Daily datasets (e.g., option EOD NBBO) are intentionally sparse and must be forward-filled
        # across sessions so mark-to-market pricing remains stable between observations.
        if apply_quote_session_boundaries and quote_cols_present and isinstance(df.index, pd.DatetimeIndex):
            # Calculate time gaps between consecutive rows
            time_diff = df.index.to_series().diff()
            max_gap_minutes = 120  # 2 hours - allows filling within a session
            gap_threshold = pd.Timedelta(minutes=max_gap_minutes)
            session_boundaries = time_diff > gap_threshold

            if session_boundaries.sum() > 0:
                # At session boundaries, revert bid/ask to NaN (undo the reindex ffill)
                # We need to get the ORIGINAL values from self.df to check if they were NaN
                for col in quote_cols_present:
                    if col in self.df.columns:
                        # Create a series aligned to df's index. Values will be NaN for newly
                        # introduced rows during the reindex/ffill step.
                        original_values = self.df[col].reindex(df.index)

                        # Only clear values that were forward-filled across a large time gap.
                        # Do NOT wipe real quotes that exist on the boundary bar (common for daily EOD NBBO).
                        clear_mask = session_boundaries & original_values.isna()
                        if clear_mask.any():
                            df.loc[clear_mask, col] = float("nan")

        quote_source_columns = ([col for col in ("bid", "ask", "last_bid_time", "last_ask_time") if col in df]
                                if "last_bid_time" in df or "last_ask_time" in df else [])
        quote_before_fill = df[quote_source_columns].copy()

        # OPTIMIZATION: More efficient column selection and forward fill
        ohlc_cols = ["open", "high", "low"]
        # MODIFIED: Exclude bid/ask from standard ffill - handle them separately
        quote_cols_set = set(quote_cols)
        corporate_action_cols = {"dividend", "stock_splits"}
        non_ohlc_cols = [
            col
            for col in df.columns
            if col not in ohlc_cols
            and col not in quote_cols_set
            and col not in corporate_action_cols
            and col not in {"last_bid_time", "last_ask_time"}
        ]
        if non_ohlc_cols:
            df[non_ohlc_cols] = df[non_ohlc_cols].ffill()

        # The first reindex also forward-fills events onto newly inserted rows. Restore
        # exact timestamp matches from the deduplicated input before computing returns.
        # Zero is the existing neutral value for an absent dividend or split event.
        # Supply it during reindexing to avoid float promotion rounding integer events.
        for col in corporate_action_cols:
            if col in df.columns:
                df[col] = self.df[col].reindex(df.index, fill_value=0).fillna(0)

        # For quote columns, do segment-wise ffill (don't fill across session boundaries)
        segment_ids = None
        if apply_quote_session_boundaries and quote_cols_present and isinstance(df.index, pd.DatetimeIndex):
            time_diff = df.index.to_series().diff()
            max_gap_minutes = 120
            gap_threshold = pd.Timedelta(minutes=max_gap_minutes)
            session_boundaries = time_diff > gap_threshold
            segment_ids = session_boundaries.cumsum()

            for col in quote_cols_present:
                # Group by segment and forward-fill within each group only
                df[col] = df.groupby(segment_ids)[col].ffill()

        _repair_quote_source_times(df, quote_before_fill, segment_ids)

        # If any of close, open, high, low columns are missing, add them with NaN.
        for col in ["close", "open", "high", "low"]:
            if col not in df.columns:
                df[col] = None

        # OPTIMIZATION: Vectorized NaN filling for OHLC columns
        if "close" in df.columns:
            for col in ["open", "high", "low"]:
                if col in df.columns:
                    try:
                        # More efficient: compute mask once, use where
                        mask = df[col].isna()
                        if mask.any():
                            df[col] = df[col].where(~mask, df["close"])
                    except Exception as e:
                        logger.error(f"Error filling {col} column: {e}")

        # PERF: `Bars.__init__` historically computed derived columns (notably `return`) on every
        # slice returned by `get_historical_prices()`. In minute-level backtests this is a dominant
        # cost because strategies often request historical windows every iteration. Precompute these
        # derived columns once per underlying dataset so per-call work is mostly slicing.
        #
        # NOTE: This intentionally favors speed. When slices include `return`, the first row's
        # `return` value reflects the prior row from the full series (not NaN as if computed on the
        # slice). This is generally acceptable and avoids repeated DataFrame column insertions.
        try:
            if "dividend" in df.columns:
                missing = any(c not in df.columns for c in ("price_change", "dividend_yield", "return"))
                if missing and "close" in df.columns:
                    close_series = df["close"]
                    try:
                        close = close_series.to_numpy(dtype="float64", copy=False)
                    except Exception:
                        close = pd.to_numeric(close_series, errors="coerce").to_numpy(dtype="float64", copy=False)

                    price_change = np.empty(len(close), dtype="float64")
                    price_change[:] = np.nan
                    if len(close) > 1:
                        prev = close[:-1]
                        curr = close[1:]
                        with np.errstate(divide="ignore", invalid="ignore"):
                            price_change[1:] = (curr - prev) / prev

                    div_series = df["dividend"]
                    try:
                        div = div_series.to_numpy(dtype="float64", copy=False)
                    except Exception:
                        div = pd.to_numeric(div_series, errors="coerce").to_numpy(dtype="float64", copy=False)
                    with np.errstate(divide="ignore", invalid="ignore"):
                        dividend_yield = div / close

                    df["price_change"] = price_change
                    df["dividend_yield"] = dividend_yield
                    df["return"] = dividend_yield + price_change
            else:
                if "return" not in df.columns and "close" in df.columns:
                    close_series = df["close"]
                    try:
                        close = close_series.to_numpy(dtype="float64", copy=False)
                    except Exception:
                        close = pd.to_numeric(close_series, errors="coerce").to_numpy(dtype="float64", copy=False)

                    returns = np.empty(len(close), dtype="float64")
                    returns[:] = np.nan
                    if len(close) > 1:
                        prev = close[:-1]
                        curr = close[1:]
                        with np.errstate(divide="ignore", invalid="ignore"):
                            returns[1:] = (curr - prev) / prev
                    df["return"] = returns
        except Exception:
            logger.debug("[DATA][REPAIR] failed to precompute derived columns", exc_info=True)

        self.df = df
        try:
            self._data_len = int(len(self.df.index))
        except Exception:
            self._data_len = None

        # PERF: Precompute an integer nanoseconds view of the datetime index so `get_iter_count()`
        # can use NumPy search/forward cursors without triggering pandas datetime scalar validation.
        #
        # NOTE: For tz-aware indexes, `.asi8` is integer-since-epoch in the index's NATIVE unit.
        # Pandas 1.x stored all datetime64 as `ns`. Pandas 2.x defaults tz-aware indexes to `us`,
        # which means `.asi8` returns microseconds — 1000x smaller than the `dt.timestamp() * 1e9`
        # nanoseconds that `get_iter_count()` builds for the comparison. On a `us`-precision index
        # every `dt_ns` is larger than every `idx_ns[i]`, so `np.searchsorted(idx, dt_ns,
        # side="right")` always returns `len(idx)` and iter_count lands on the last row — i.e. the
        # shortcut silently returns the last bar of the fetched frame for every sim_time.
        #
        # Observed 2026-04-20 in Alpha Picks prod: fresh IBKR parquets wrote as `datetime64[us,
        # America/New_York]`, so `get_last_price(COP, sim_time=2022-07-01)` returned $97.43 (the
        # close of 2022-07-29 — the last bar in the 5y-window fetch), instead of $90.98 (the real
        # 2022-07-01 close), poisoning position sizing despite the v4.5.0 look-ahead fix and the
        # v4.5.1 forward-fill. Local dev caches were written by older pandas as `datetime64[ns]`,
        # which happened to work and masked the bug.
        #
        # Fix: normalize to nanoseconds explicitly. `DatetimeIndex.as_unit("ns")` is the supported
        # pandas-2.x API; on older pandas it either no-ops (already ns) or raises AttributeError
        # in which case the index is already ns by definition.
        try:
            idx = self.df.index
            try:
                idx = idx.as_unit("ns")
            except (AttributeError, TypeError):
                pass  # pandas <2.0 — always ns
            self._index_values_ns = idx.asi8
        except Exception:
            self._index_values_ns = None

        self.__dict__.pop("_iter_index_override", None)
        try:
            data_len = int(self._data_len) if self._data_len is not None else int(len(self.df.index))
        except Exception:
            data_len = None

        # PERF: `to_dict()` produces keys as `pd.Timestamp`, which do not hash-equal to
        # `datetime.datetime` objects. Many hot paths pass python datetimes, causing dictionary
        # misses and forcing an expensive `asof()` fallback. Keep that exact timestamp dict for
        # small frames and tz-naive frames. Large tz-aware frames already have `_index_values_ns`,
        # so retaining another pandas Series plus Python datetime dict is avoidable memory.
        try:
            index_tz = getattr(self.df.index, "tz", None)
        except Exception:
            index_tz = None
        build_iter_dict = (
            self._index_values_ns is None
            or data_len is None
            or data_len <= _ITER_INDEX_DICT_MAX_ROWS
            or index_tz is None
        )
        if build_iter_dict:
            self.iter_index_dict = {
                (ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts): int(pos)
                for pos, ts in enumerate(self.df.index)
            }
        else:
            self.iter_index_dict = {}

        # Reset the per-series cursor used by `get_iter_count()` (safe; backtests are single-threaded).
        self._iter_count_cursor_ns = None
        self._iter_count_cursor_i = 0
        self._iter_count_last_dt_key = None

        # Populate the datalines dictionary (assuming to_datalines is defined elsewhere).
        self.datalines = dict()
        self.to_datalines()

        # Initialize the cached OHLCV view after any in-place NaN filling above so `get_bars()`
        # does not retain a stale pre-fill view (important for stubbed test fixtures that start
        # with NaNs in open/high/low but expect them to be filled from close).
        try:
            # Update cached column list if we added derived columns above.
            bars_cols = ["open", "high", "low", "close", "volume"]
            bars_cols.extend(c for c in ("bar_timestamp", "bar_is_observed") if c in self.df)
            if "dividend" in self.df.columns:
                bars_cols.append("dividend")
                for col in ("price_change", "dividend_yield", "return"):
                    if col in self.df.columns:
                        bars_cols.append(col)
            else:
                if "return" in self.df.columns:
                    bars_cols.append("return")
            if "stock_splits" in self.df.columns:
                bars_cols.append("stock_splits")

            self._bars_cols = [c for c in bars_cols if c in self.df.columns]
            if self._bars_cols:
                # `df[cols]` can produce a view with `_is_copy` metadata; downstream `Bars` may
                # legitimately add derived columns (e.g., `return`), which would otherwise emit
                # SettingWithCopyWarning in tight backtest loops.
                self._bars_df = self.df[self._bars_cols].copy(deep=False)
        except Exception:
            self._bars_df = None

    def to_datalines(self):
        self.datalines.update(
            {
                "datetime": Dataline(
                    self.asset,
                    "datetime",
                    self.df.index.to_numpy(),
                    self.df.index.dtype,
                )
            }
        )
        self.datetime = self.datalines["datetime"].dataline

        for column in self.df.columns:
            self.datalines.update(
                {
                    column: Dataline(
                        self.asset,
                        column,
                        self.df[column].to_numpy(),
                        self.df[column].dtype,
                    )
                }
            )
            setattr(self, column, self.datalines[column].dataline)

        # Cache column presence flags for `get_quote()` which is called extremely frequently.
        self._quote_required_cols_present = all(col in self.datalines for col in _DATA_REQUIRED_PRICE_COLS)
        self._quote_missing_cols = [col for col in _DATA_QUOTE_COLS if col not in self.datalines]
        self._quote_presence_logged = False

    def get_iter_count(self, dt):
        # Return the index location for a given datetime.

        # Check if the date is in the dataframe, if not then get the last
        # known data (this speeds up the process)
        i = None

        # Check if we have the iter_index_dict, if not then repair the times and fill (which will create the iter_index_dict)
        if getattr(self, "iter_index_dict", None) is None:
            self.repair_times_and_fill(self.df.index)

        # Normalize dt to a python datetime for fast dict lookups.
        # Callers can pass `pd.Timestamp` (common in pandas-heavy code paths); mixing Timestamp and
        # datetime keys leads to misses and forces an expensive `asof()` fallback.
        dt_key = dt.to_pydatetime() if isinstance(dt, pd.Timestamp) else dt

        # PERF: repeated calls in the same iteration commonly ask for the same `(data, dt)`.
        # Short-circuit before any dict membership/search work.
        last_dt_key = getattr(self, "_iter_count_last_dt_key", None)
        if last_dt_key == dt_key:
            cursor_i = getattr(self, "_iter_count_cursor_i", None)
            if cursor_i is not None:
                return int(cursor_i)

        # Fast-path: exact bar timestamp lookup.
        i = self.iter_index_dict.get(dt_key)
        if i is not None:
            index_ns = getattr(self, "_index_values_ns", None)
            if index_ns is not None:
                try:
                    # Cursor uses the index's own value to avoid timestamp() float math.
                    self._iter_count_cursor_ns = int(index_ns[int(i)])
                except Exception:
                    self._iter_count_cursor_ns = None
            self._iter_count_cursor_i = int(i)
            self._iter_count_last_dt_key = dt_key
            return i

        # Fast-path: monotonic cursor (common in backtests where dt advances by 1 bar).
        index_ns = getattr(self, "_index_values_ns", None)
        if index_ns is not None:
            try:
                dt_ns = int(dt_key.timestamp() * 1_000_000_000)
            except Exception:
                dt_ns = None

            if dt_ns is not None:
                cursor_ns = getattr(self, "_iter_count_cursor_ns", None)
                cursor_i = getattr(self, "_iter_count_cursor_i", None)
                if cursor_ns is not None and cursor_i is not None and dt_ns >= int(cursor_ns):
                    i = int(cursor_i)
                    n = len(index_ns)
                    while (i + 1) < n and int(index_ns[i + 1]) <= dt_ns:
                        i += 1
                    self._iter_count_cursor_ns = dt_ns
                    self._iter_count_cursor_i = i
                    self._iter_count_last_dt_key = dt_key
                    return i

                # Fallback: binary search on the integer index.
                i = int(np.searchsorted(index_ns, dt_ns, side="right")) - 1
                self._iter_count_cursor_ns = dt_ns
                self._iter_count_cursor_i = i
                self._iter_count_last_dt_key = dt_key
                return i

        # Fallback: pandas searchsorted (kept for safety when the fast-path index is unavailable).
        i = int(self.df.index.searchsorted(dt_key, side="right")) - 1
        self._iter_count_cursor_ns = None
        self._iter_count_cursor_i = int(i)
        self._iter_count_last_dt_key = dt_key
        return i

    def _strict_intraday_bar_age_tolerance(self, request_timestep=None) -> Optional[datetime.timedelta]:
        if not getattr(self, "strict_end_check", False):
            return None
        source_timestep = request_timestep or getattr(self, "timestep", None)
        try:
            quantity, unit = parse_timestep_qty_and_unit(source_timestep)
            quantity = max(1, int(quantity or 1))
        except Exception:
            quantity = 1
            unit = source_timestep

        unit_text = str(unit or "").strip().lower()
        if request_timestep is None:
            asset_type = getattr(getattr(self, "asset", None), "asset_type", None)
            asset_type = getattr(asset_type, "value", asset_type)
            multiplier = 15 if str(asset_type or "").lower() == "crypto" else 3
        elif quantity > 1:
            # Aggregated intraday history (for example, 5m bars built from 1m Coinbase candles)
            # can remain usable when the latest raw minute is a few completed buckets behind the
            # request. get_bars() still drops incomplete aggregate buckets, so this does not make
            # future or partial bars executable.
            asset_type = getattr(getattr(self, "asset", None), "asset_type", None)
            asset_type = getattr(asset_type, "value", asset_type)
            multiplier = 3 if str(asset_type or "").lower() == "crypto" else 2
        else:
            multiplier = 1
        if unit_text == "minute":
            return datetime.timedelta(minutes=quantity * multiplier)
        if unit_text == "hour":
            return datetime.timedelta(hours=quantity * multiplier)
        return None

    def _strict_end_lag_tolerance(self, request_timestep=None) -> Optional[datetime.timedelta]:
        if request_timestep is None:
            return None
        try:
            quantity, unit = parse_timestep_qty_and_unit(request_timestep)
            quantity = max(1, int(quantity or 1))
        except Exception:
            return None

        unit_text = str(unit or "").strip().lower()
        asset_type = getattr(getattr(self, "asset", None), "asset_type", None)
        asset_type = getattr(asset_type, "value", asset_type)
        multiplier = 3 if quantity > 1 and str(asset_type or "").lower() == "crypto" else (2 if quantity > 1 else 1)
        if unit_text == "minute":
            return datetime.timedelta(minutes=quantity * multiplier)
        if unit_text == "hour":
            return datetime.timedelta(hours=quantity * multiplier)
        return None

    def _timestamp_for_iter_count(self, iter_count: int) -> Optional[pd.Timestamp]:
        try:
            if iter_count < 0:
                return None
            source_column = "bar_timestamp" if "bar_timestamp" in self.datalines else "datetime"
            raw_timestamp = self.datalines[source_column].dataline[iter_count]
        except Exception:
            return None
        try:
            timestamp = pd.Timestamp(raw_timestamp)
        except Exception:
            return None
        if pd.isna(timestamp):
            return None
        return timestamp

    def _strict_intraday_stale_bar_error(
        self,
        *,
        dt_key,
        iter_count: int,
        length,
        timeshift,
        request_timestep=None,
    ) -> Optional[str]:
        tolerance = self._strict_intraday_bar_age_tolerance(request_timestep=request_timestep)
        if tolerance is None:
            return None

        bar_ts = self._timestamp_for_iter_count(iter_count)
        if bar_ts is None:
            return None
        try:
            dt_ts = pd.Timestamp(dt_key)
        except Exception:
            return None
        if pd.isna(dt_ts):
            return None

        try:
            if bar_ts.tzinfo is not None and dt_ts.tzinfo is not None:
                dt_cmp = dt_ts.tz_convert(bar_ts.tzinfo)
                bar_cmp = bar_ts
            elif bar_ts.tzinfo is not None:
                dt_cmp = safe_tz_localize(dt_ts, bar_ts.tzinfo)
                bar_cmp = bar_ts
            elif dt_ts.tzinfo is not None:
                dt_cmp = dt_ts
                bar_cmp = safe_tz_localize(bar_ts, dt_ts.tzinfo)
            else:
                dt_cmp = dt_ts
                bar_cmp = bar_ts
        except Exception:
            return None

        gap = dt_cmp - bar_cmp
        if gap <= tolerance:
            return None

        return (
            f"The date you are looking for ({dt_key}) for ({self.asset}) resolved to stale "
            f"{getattr(self, 'timestep', None)} data at {bar_ts} with gap={gap}, "
            f"length={length}, and timeshift={timeshift}; data refresh required instead of using stale bars."
        )

    def check_data(func):
        # Validates if the provided date, length, timeshift, and timestep
        # will return data. Runs function if data, returns None if no data.
        def checker(self, *args, **kwargs):
            strict_request_timestep = kwargs.pop("_strict_request_timestep", None)
            if type(kwargs.get("length", 1)) not in [int, float]:
                raise TypeError(f"Length must be an integer. {type(kwargs.get('length', 1))} was provided.")

            dt = args[0]
            dt_key = dt.to_pydatetime() if isinstance(dt, pd.Timestamp) else dt
            length = kwargs.get("length", 1)
            timeshift = kwargs.get("timeshift", 0)
            if timeshift is None:
                # Strategy.get_historical_prices defaults `timeshift=None` (no shift). Treat None
                # equivalently to 0 so backtests don't crash when callers omit timeshift.
                timeshift = 0
                kwargs["timeshift"] = 0

            if isinstance(timeshift, datetime.timedelta):
                if self.timestep == "day":
                    timeshift = int(timeshift.total_seconds() / (24 * 3600))
                elif self.timestep == "hour":
                    timeshift = int(timeshift.total_seconds() / 3600)
                else:
                    timeshift = int(timeshift.total_seconds() / 60)
                kwargs["timeshift"] = timeshift

            # Check if the iter date is outside of this data's date range.
            if dt_key < self.datetime_start:
                raise ValueError(
                    f"The date you are looking for ({dt_key}) for ({self.asset}) is outside of the data's date range ({self.datetime_start} to {self.datetime_end}). This could be because the data for this asset does not exist for the date you are looking for, or something else."
                )

            # For daily data, compare dates (not timestamps) to handle timezone issues.
            # ThetaData daily bars are timestamped at 00:00 UTC, which when converted to EST
            # appears as the previous day's evening. A bar for Nov 3 00:00 UTC represents
            # trading on Nov 3 and should cover the entire Nov 3 trading day.
            dt_exceeds_end = False
            if self.timestep == "day":
                # Convert datetime_end to UTC to get the actual date the bar represents
                import pytz
                utc = pytz.UTC
                if hasattr(self.datetime_end, 'astimezone'):
                    datetime_end_utc = self.datetime_end.astimezone(utc)
                else:
                    datetime_end_utc = self.datetime_end
                datetime_end_date = datetime_end_utc.date()
                dt_date = dt_key.date()
                dt_exceeds_end = dt_date > datetime_end_date
            else:
                dt_exceeds_end = dt_key > self.datetime_end

            if dt_exceeds_end:
                strict_end_check = getattr(self, "strict_end_check", False)
                if strict_end_check:
                    strict_lag_tolerance = self._strict_end_lag_tolerance(
                        request_timestep=strict_request_timestep
                    )
                    gap = dt_key - self.datetime_end
                    if strict_lag_tolerance is None or gap < datetime.timedelta(0) or gap > strict_lag_tolerance:
                        raise ValueError(
                            f"The date you are looking for ({dt_key}) for ({self.asset}) is after the available data's end ({self.datetime_end}) with length={length} and timeshift={timeshift}; data refresh required instead of using stale bars."
                        )
                gap = dt_key - self.datetime_end
                max_gap = datetime.timedelta(days=3)
                if gap > max_gap:
                    raise ValueError(
                        f"The date you are looking for ({dt_key}) for ({self.asset}) is after the available data's end ({self.datetime_end}) with length={length} and timeshift={timeshift}; data refresh required instead of using stale bars."
                    )
                message = (
                    f"The date you are looking for ({dt_key}) is after the available data's end ({self.datetime_end}) by {gap}. "
                    f"Using the last available bar (within tolerance of {max_gap})."
                )
                if self.timestep == "day":
                    logger.debug(message)
                else:
                    logger.warning(message)

            # Search for dt in self.iter_index_dict
            if getattr(self, "iter_index_dict", None) is None:
                self.repair_times_and_fill(self.df.index)

            # Use the optimized iter-count implementation (dict hit, cursor, or searchsorted fallback).
            i = self.get_iter_count(dt_key)

            stale_bar_error = self._strict_intraday_stale_bar_error(
                dt_key=dt_key,
                iter_count=i,
                length=length,
                timeshift=timeshift,
                request_timestep=strict_request_timestep,
            )
            if stale_bar_error is not None:
                raise ValueError(stale_bar_error)

            data_index = i + 1 - length - timeshift
            is_data = data_index >= 0
            if not is_data:
                # Log a warning
                logger.warning(
                    f"The date you are looking for ({dt_key}) is outside of the data's date range ({self.datetime_start} to {self.datetime_end}) after accounting for a length of {kwargs.get('length', 1)} and a timeshift of {kwargs.get('timeshift', 0)}. Keep in mind that the length you are requesting must also be available in your data, in this case we are {data_index} rows away from the data you need."
                )
                try:
                    idx_vals = self.df.index
                    idx_min = idx_vals.min()
                    idx_max = idx_vals.max()
                    logger.info(
                        "[DATA][CHECK] asset=%s timestep=%s dt=%s length=%s timeshift=%s iter_index=%s idx_min=%s idx_max=%s rows=%s",
                        getattr(self.asset, "symbol", self.asset),
                        getattr(self, "timestep", None),
                        dt_key,
                        length,
                        timeshift,
                        i,
                        idx_min,
                        idx_max,
                        len(idx_vals),
                    )
                except Exception:
                    logger.debug("[DATA][CHECK] failed to log index diagnostics", exc_info=True)

            res = func(self, *args, **kwargs)
            # print(f"Results last price: {res}")
            return res

        return checker

    @check_data
    def get_last_price(self, dt, length=1, timeshift=0) -> Union[float, Decimal, None]:
        """Returns the last known price of the data.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the last price.
        length : int
            The number of periods to get the last price.
        timestep : str
            The frequency of the data to get the last price.
        timeshift : int | datetime.timedelta
            The number of periods to shift the data, or a timedelta that will be converted to periods.

        Returns
        -------
        float or Decimal or None
            Returns the close price (or open price for intraday before bar completion).
            
            IMPORTANT: This method is trade/bar based only. It never falls back to bid/ask
            quotes. Use `get_quote()` / `get_price_snapshot()` for quote/mark pricing.
        """
        iter_count = self.get_iter_count(dt)
        open_price = self.datalines["open"].dataline[iter_count]
        close_price = self.datalines["close"].dataline[iter_count]
        # For daily bars, use the completed session's close; using the open can miss drawdowns.
        if self.timestep == "day":
            price = close_price
        else:
            # A bar stamped at its start is still forming until start + length: its close is the
            # future. Use its open (the price at dt) until it has closed.
            state = self._intraday_state_at(iter_count, dt)
            if state is None:
                price = close_price if dt > self.datalines["datetime"].dataline[iter_count] else open_price
            else:
                price = close_price if state == "closed" else open_price

        if price is None:
            return None
        try:
            if pd.isna(price):
                return None
        except (TypeError, ValueError):
            pass

        return price

    @check_data
    def get_price_snapshot(self, dt, length=1, timeshift=0):
        """Return OHLC, bid/ask, and timestamp metadata for the provided datetime."""
        iter_count = self.get_iter_count(dt)

        def _get_value(column: str):
            if column not in self.datalines:
                return None
            return self.datalines[column].dataline[iter_count]

        def _get_timestamp(column: str) -> Optional[datetime.datetime]:
            if column not in self.datalines:
                return None
            raw_value = self.datalines[column].dataline[iter_count]
            if raw_value is None:
                return None
            if isinstance(raw_value, float) and np.isnan(raw_value):
                return None
            if pd.isna(raw_value):
                return None
            if isinstance(raw_value, pd.Timestamp):
                return raw_value.to_pydatetime()
            if isinstance(raw_value, datetime.datetime):
                return raw_value
            try:
                ts = pd.Timestamp(raw_value)
            except Exception:
                return None
            return ts.to_pydatetime()

        snapshot = {
            "open": _get_value("open"),
            "high": _get_value("high"),
            "low": _get_value("low"),
            "close": _get_value("close"),
            "bid": _get_value("bid"),
            "ask": _get_value("ask"),
            "last_trade_time": _get_timestamp("last_trade_time"),
            "last_bid_time": _get_timestamp("last_bid_time"),
            "last_ask_time": _get_timestamp("last_ask_time"),
        }
        return snapshot

    @check_data
    def get_quote(self, dt, length=1, timeshift=0):
        """Returns the last known price of the data.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the last price.
        length : int
            The number of periods to get the last price.
        timestep : str
            The frequency of the data to get the last price.
        timeshift : int | datetime.timedelta
            The number of periods to shift the data, or a timedelta that will be converted to periods.

        Returns
        -------
        dict
        """
        if not getattr(self, "_quote_required_cols_present", True):
            # Log once per Data instance; avoid per-call warning spam in tight loops.
            #
            # IMPORTANT: Quote history datasets (e.g., ThetaData option NBBO) may not contain OHLCV
            # columns, but we still want to surface bid/ask. Missing price columns simply return
            # None for those fields.
            if not getattr(self, "_quote_presence_logged", False):
                missing_price_cols = [col for col in _DATA_REQUIRED_PRICE_COLS if col not in self.datalines]
                logger.warning(
                    "Data object %s is missing price columns %s required for quote retrieval.",
                    self.asset,
                    missing_price_cols,
                )
                self._quote_presence_logged = True

        missing_quote_cols = getattr(self, "_quote_missing_cols", None)
        if missing_quote_cols and not getattr(self, "_quote_presence_logged", False):
            logger.warning(
                "Data object %s is missing quote columns %s; returning None for those values.",
                self.asset,
                missing_quote_cols,
            )
            self._quote_presence_logged = True

        iter_count = self.get_iter_count(dt)

        def _get_value(column: str, round_digits: Optional[int]):
            if column not in self.datalines:
                return None
            value = self.datalines[column].dataline[iter_count]
            try:
                if round_digits is None:
                    return value
                return round(value, round_digits)
            except TypeError:
                return value

        quote_dict = {name: _get_value(column, digits) for name, (column, digits) in _DATA_QUOTE_FIELDS.items()}
        if self.timestep != "day" and self._intraday_state_at(iter_count, dt) == "forming":
            # 2026-09-25: the bar stamped at dt is still forming, so its close (the Quote price)
            # is the price one bar later. Bid/ask synthesized from that close (IBKR and Polygon
            # history have no quotes) leaked it too, while a market order at dt fills at the
            # bar's open. Report the open, the price at dt. Real quote snapshots are kept.
            open_value = quote_dict.get("open")
            close_value = quote_dict.get("close")
            if open_value is not None and not pd.isna(open_value):
                if quote_dict.get("bid") == close_value and quote_dict.get("ask") == close_value:
                    quote_dict["bid"] = open_value
                    quote_dict["ask"] = open_value
                quote_dict["close"] = open_value
        bar_timestamp = self._timestamp_for_iter_count(iter_count)
        quote_dict["bar_timestamp"] = bar_timestamp.to_pydatetime() if bar_timestamp is not None else None
        quote_dict["bar_timestep"] = getattr(self, "timestep", None)
        if "bar_is_observed" in self.datalines:
            quote_dict["bar_is_observed"] = bool(self.datalines["bar_is_observed"].dataline[iter_count])

        return quote_dict

    @check_data
    def _get_bars_dict(self, dt, length=1, timestep=None, timeshift=0):
        """Returns a dictionary of the data.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the data.
        length : int
            The number of periods to get the data.
        timestep : str
            The frequency of the data to get the data.
        timeshift : int
            The number of periods to shift the data.

        Returns
        -------
        dict

        """
        if timeshift is None:
            timeshift = 0

        if isinstance(timeshift, datetime.timedelta):
            if self.timestep == "day":
                timeshift = int(timeshift.total_seconds() / (24 * 3600))
            elif self.timestep == "hour":
                timeshift = int(timeshift.total_seconds() / 3600)
            else:
                timeshift = int(timeshift.total_seconds() / 60)

        iter_count = self.get_iter_count(dt)
        try:
            if pd.isna(iter_count):
                iter_count = 0
        except Exception:
            pass

        # IMPORTANT:
        # - This method slices with `end_row` as an *exclusive* bound.
        # - For daily data, `get_iter_count()` returns the last bar <= dt, and daily bars are
        #   already "complete" for any intraday dt on that date. We therefore add +1 so the
        #   last available bar is included by default.
        # - For intraday data, the legacy behaviour is preserved to avoid lookahead.
        if self.timestep == "day":
            end_row = iter_count + 1 - timeshift
        else:
            visible_end = iter_count
            if timeshift >= 0 and self._last_bar_closed_at(iter_count, dt):
                visible_end = iter_count + 1
            end_row = visible_end - timeshift

        data_len = len(next(iter(self.datalines.values())).dataline) if self.datalines else 0
        if end_row > data_len:
            end_row = data_len
        if end_row < 0:
            end_row = 0

        start_row = end_row - length
        if start_row < 0:
            start_row = 0
        if start_row > end_row:
            start_row = end_row
        if start_row == end_row and end_row > 0:
            start_row = max(0, end_row - 1)

        # Cast both start_row and end_row to int
        start_row = int(start_row)
        end_row = int(end_row)

        dict = {}
        for dl_name, dl in self.datalines.items():
            dict[dl_name] = dl.dataline[start_row:end_row]

        return dict

    def _get_bars_between_dates_dict(self, timestep=None, start_date=None, end_date=None):
        """Returns a dictionary of all the data available between the start and end dates.

        Parameters
        ----------
        timestep : str
            The frequency of the data to get the data.
        start_date : datetime.datetime
            The start date to get the data for.
        end_date : datetime.datetime
            The end date to get the data for.

        Returns
        -------
        dict
        """

        start_row, end_row = self._date_range_row_bounds(start_date, end_date)

        dict = {}
        for dl_name, dl in self.datalines.items():
            dict[dl_name] = dl.dataline[start_row:end_row]

        return dict

    @check_data
    def _validate_bars_request(self, dt, length=1, timestep=None, timeshift=0):
        return True

    def _normalize_timeshift_to_rows(self, timeshift):
        if timeshift is None:
            return 0

        if isinstance(timeshift, datetime.timedelta):
            if self.timestep == "day":
                return int(timeshift.total_seconds() / (24 * 3600))
            if self.timestep == "hour":
                return int(timeshift.total_seconds() / 3600)
            return int(timeshift.total_seconds() / 60)

        return int(timeshift or 0)

    def _intraday_state_at(self, iter_count, dt):
        index_ns = getattr(self, "_index_values_ns", None)
        if index_ns is None:
            try:
                index_ns = pd.DatetimeIndex(self.df.index).asi8
            except Exception:
                return None
        return _intraday_bar_state(
            index_ns,
            iter_count,
            dt,
            timestep=self.timestep,
            index_tz=getattr(self.df.index, "tz", None),
            cache_owner=self,
        )

    def _last_bar_closed_at(self, iter_count, dt) -> bool:
        return self._intraday_state_at(iter_count, dt) == "closed"

    def _get_bars_row_bounds(self, dt, length=1, timeshift=0):
        timeshift = self._normalize_timeshift_to_rows(timeshift)

        iter_count = self.get_iter_count(dt)
        try:
            if pd.isna(iter_count):
                iter_count = 0
        except Exception:
            pass

        if self.timestep == "day":
            end_row = int(iter_count) + 1 - timeshift
        else:
            visible_end = int(iter_count)
            if timeshift >= 0 and self._last_bar_closed_at(iter_count, dt):
                visible_end += 1
            end_row = visible_end - timeshift

        data_len = getattr(self, "_data_len", None)
        if data_len is None:
            data_len = len(next(iter(self.datalines.values())).dataline) if self.datalines else len(self.df.index)
            self._data_len = int(data_len)

        end_row = max(0, min(end_row, int(data_len)))
        start_row = max(0, end_row - int(length))
        if start_row > end_row:
            start_row = end_row
        if start_row == end_row and end_row > 0:
            start_row = max(0, end_row - 1)

        return int(start_row), int(end_row), int(timeshift)

    def _get_bars_source_frame(self):
        df_source = getattr(self, "_bars_df", None)
        if df_source is not None:
            return df_source

        try:
            bars_cols = getattr(self, "_bars_cols", None)
            df_source = self.df[bars_cols].copy(deep=False) if bars_cols else self.df
            if bars_cols:
                self._bars_df = df_source
        except Exception:
            df_source = self.df

        return df_source

    def _get_bars_frame_window(self, dt, length=1, timeshift=0):
        start_row, end_row, normalized_timeshift = self._get_bars_row_bounds(
            dt,
            length=length,
            timeshift=timeshift,
        )
        df_source = self._get_bars_source_frame()
        df = df_source._slice(slice(start_row, end_row))
        if df is None or df.shape[0] == 0:
            return None, start_row, end_row, normalized_timeshift
        return df, start_row, end_row, normalized_timeshift

    def _date_range_row_bounds(self, start_date, end_date):
        # Range endpoints are insertion points, not the last observation at or
        # before an instant. Flooring the exclusive end drops the final daily
        # bar when a benchmark ends after its last stored timestamp.
        if getattr(self, "iter_index_dict", None) is None:
            self.repair_times_and_fill(self.df.index)
        index = self._range_comparison_index(self.df.index)

        def bound(value, default):
            if value is None:
                return default
            stamp = self._range_comparison_bound(value, index)
            return int(index.searchsorted(stamp, side="left"))

        return bound(start_date, 0), bound(end_date, len(index))

    def _get_frame_between_dates(self, start_date=None, end_date=None, bars_only=False):
        start_row, end_row = self._date_range_row_bounds(start_date, end_date)

        df_source = self._get_bars_source_frame() if bars_only else self.df
        df = df_source._slice(slice(start_row, end_row))
        if df is None or df.empty:
            return df
        if df.index.name != "datetime":
            df = df.copy(deep=False)
            df.index = df.index.rename("datetime")
        return df

    # Bar sizes whose bins line up with every local midnight (time-zone offsets are whole
    # half hours), so a bin's position does not depend on where a request window starts.
    _WINDOW_RESAMPLE_MINUTES = frozenset({2, 3, 5, 6, 10, 15, 30})

    def _resample_minute_window(self, df, start_row, end_row, quantity, aggregation):
        """``resample_ohlcv(df, f"{quantity}min", aggregation, dropna="any", sort=False)`` for a window
        of this Data's minute rows, reading full bins from one resample of the whole series.

        Why: a strategy asking for N-minute bars every N minutes moves its window every call, so
        the window was resampled from scratch each time (a 1-month BTC 5-minute run spent most of
        its loop there). Bins wholly inside the window are identical to the same bins of the whole
        series; only a first bin that starts before the window is rebuilt from the window's rows.
        The newest bin may hold rows after the window in the whole series; callers drop every bin
        that is not complete at the window's last row, so those rows never reach a result.

        Returns None (caller uses the per-window resample) when the answer could differ: bar
        sizes that do not divide 30 minutes, an unsorted or non-datetime index, or a column that
        is not floating point (an empty bin would change its dtype differently per window).
        """
        if quantity not in self._WINDOW_RESAMPLE_MINUTES or df is None or df.empty:
            return None
        source = self._get_bars_source_frame()
        index = source.index
        if not isinstance(index, pd.DatetimeIndex) or not self._index_is_unique:
            return None
        if end_row > len(index) or start_row < 0 or start_row >= end_row:
            return None
        if any(column not in source.columns or source[column].dtype.kind != "f" for column in aggregation):
            return None

        key = (quantity, tuple(aggregation.items()), id(source), len(index))
        cached = getattr(self, "_window_resample_cache", None)
        if cached is None or cached[0] != key:
            if not index.is_monotonic_increasing:
                self._window_resample_cache = (key, None, None, None, None, None)
                return None
            freq_ns = quantity * 60 * 1_000_000_000
            stamps = index.asi8
            labels = stamps - (stamps % freq_ns)
            whole = source[list(aggregation)].resample(f"{quantity}min", label="left", closed="left").agg(aggregation)
            # PERF: the window's dropna ran on every call (about half of this method's time).
            # Keep the bins without a missing value once, with their positions in ``whole``; a
            # window that starts on a bin boundary is then a copied slice of them (same rows).
            valid = whole[list(aggregation)].notna().all(axis=1).to_numpy()
            clean = whole[list(aggregation)][valid]
            cached = (key, labels, whole, whole.index.asi8, clean, np.flatnonzero(valid))
            self._window_resample_cache = cached
        _, labels, whole, whole_stamps, clean, clean_positions = cached
        if labels is None:
            return None

        first_label = labels[start_row]
        last_label = labels[end_row - 1]
        first_pos = int(np.searchsorted(whole_stamps, first_label))
        last_pos = int(np.searchsorted(whole_stamps, last_label))
        if (
            first_pos >= len(whole_stamps)
            or whole_stamps[first_pos] != first_label
            or last_pos >= len(whole_stamps)
            or whole_stamps[last_pos] != last_label
        ):
            return None

        starts_inside_bin = start_row > 0 and labels[start_row - 1] == first_label
        if starts_inside_bin:
            in_first = int(np.searchsorted(labels[start_row:end_row], first_label, side="right"))
            head = df.iloc[:in_first][list(aggregation)].resample(
                f"{quantity}min", label="left", closed="left"
            ).agg(aggregation)
            body = whole.iloc[first_pos + 1:last_pos + 1]
            out = pd.concat([head, body]) if len(body) else head
        else:
            lo = int(np.searchsorted(clean_positions, first_pos, side="left"))
            hi = int(np.searchsorted(clean_positions, last_pos, side="right"))
            if hi - lo == last_pos - first_pos + 1:
                # Nothing to drop: dropna returned a copy of the slice, index frequency kept.
                return whole.iloc[first_pos:last_pos + 1][list(aggregation)].copy()
            return clean.iloc[lo:hi].copy()
        out = out[list(aggregation)]
        return out.dropna()

    def get_bars(self, dt, length=1, timestep=MIN_TIMESTEP, timeshift=0):
        """Returns a dataframe of the data.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the data.
        length : int
            The number of periods to get the data.
        timestep : str
            The frequency of the data to get the data. Only minute and day are supported.
        timeshift : int
            The number of periods to shift the data.

        Returns
        -------
        pandas.DataFrame

        """
        if timeshift is None:
            timeshift = 0
        # Parse the timestep
        quantity, timestep = parse_timestep_qty_and_unit(timestep)
        num_periods = length

        if timestep == "minute" and self.timestep in {"day", "hour"}:
            raise ValueError(
                "You are requesting minute data from a higher-timeframe data source. This is not supported."
            )

        if timestep == "hour" and self.timestep == "day":
            raise ValueError("You are requesting hour data from a daily data source. This is not supported.")

        if timestep not in {"minute", "hour", "day"}:
            raise ValueError(f"Only minute, hour, and day are supported for timestep. You provided: {timestep}")

        # Fast-path: when the underlying dataset is already in the requested multi-minute cadence
        # (e.g., IBKR-native "15min" bars loaded into a minute-based Data object), avoid building
        # a minute-level window and resampling on every call. Slice the native series directly.
        #
        # This is a key component of "prefetch once → slice forever" speed: a strategy that requests
        # 15-minute history every iteration should not pay a resample cost every time.
        native_qty = getattr(self, "_native_timestep_quantity", 1)
        native_unit = str(getattr(self, "_native_timestep_unit", "") or "").strip().lower()
        if (
            timestep == "minute"
            and self.timestep == "minute"
            and int(quantity) > 1
            and self._index_is_unique
            and int(native_qty) == int(quantity)
            and native_unit == "minute"
        ):
            df, start_row, end_row, timeshift = self._get_bars_frame_window(
                dt,
                length=num_periods,
                timeshift=timeshift,
            )
            if df is None:
                return None

            # PERF: Many strategies request multi-minute history every minute (e.g., 15m SMA while
            # running on a 1m cadence). When the "current" native bar has not advanced, the
            # resulting slice is identical. Cache the last slice to avoid repeated DataFrame
            # construction and allow downstream `Bars` to reuse precomputed derived columns.
            cache_key = (
                "native_multi_minute",
                int(quantity),
                int(num_periods),
                int(timeshift or 0),
                int(start_row),
                int(end_row),
            )
            cached_key = getattr(self, "_get_bars_slice_cache_key", None)
            if cached_key == cache_key:
                cached_df = getattr(self, "_get_bars_slice_cache_df", None)
                if cached_df is not None and cached_df.shape[0] != 0:
                    return cached_df

            # PERF: avoid `col in df.columns` membership checks (`Index.__contains__`) on every call.
            has_volume = getattr(self, "_bars_has_volume", _MISSING)
            if has_volume is _MISSING:
                has_volume = "volume" in df.columns
                self._bars_has_volume = has_volume
            has_dividend = getattr(self, "_bars_has_dividend", _MISSING)
            if has_dividend is _MISSING:
                has_dividend = "dividend" in df.columns
                self._bars_has_dividend = has_dividend
            has_stock_splits = getattr(self, "_bars_has_stock_splits", _MISSING)
            if has_stock_splits is _MISSING:
                has_stock_splits = "stock_splits" in df.columns
                self._bars_has_stock_splits = has_stock_splits

            # PERF: avoid fillna on every slice unless the dataset actually contains NaNs.
            needs_copy = False
            if has_volume and getattr(self, "_volume_has_nan", False):
                needs_copy = True
            if has_dividend and getattr(self, "_dividend_has_nan", False):
                needs_copy = True
            if has_stock_splits and getattr(self, "_stock_splits_has_nan", False):
                needs_copy = True
            if needs_copy:
                df = df.copy()
                if has_volume and getattr(self, "_volume_has_nan", False):
                    df["volume"] = df["volume"].fillna(0)
                if has_dividend and getattr(self, "_dividend_has_nan", False):
                    df["dividend"] = df["dividend"].fillna(0)
                if has_stock_splits and getattr(self, "_stock_splits_has_nan", False):
                    df["stock_splits"] = df["stock_splits"].fillna(0)

            required = getattr(self, "_bars_required_cols", None)
            if required is None:
                required = [c for c in ("open", "high", "low", "close") if c in df.columns]
                self._bars_required_cols = required
            if required and getattr(self, "_ohlc_has_nan", True):
                df = df.dropna(subset=required)

            self._get_bars_slice_cache_key = cache_key
            self._get_bars_slice_cache_df = df
            return df

        agg_column_map = {
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum",
        }

        # Fast-path: requesting native bars (1 minute or 1 day) from a Data object that is already in
        # that native timestep can avoid building dataline dicts and a resample/agg per call.
        #
        # IMPORTANT: this block must run *before* `_get_bars_dict()` to avoid paying for an unused
        # dataline slice when we can slice `self.df` directly.
        if (
            quantity == 1
            and self._index_is_unique
            and (
                (timestep == "minute" and self.timestep == "minute")
                or (timestep == "hour" and self.timestep == "hour")
                or (timestep == "day" and self.timestep == "day")
            )
        ):
            # PERF: avoid reconstructing a DataFrame from datalines on every call.
            # The underlying `self.df` is already indexed by datetime, so we can slice by
            # row bounds in O(1) and return a stable OHLCV schema.
            df, start_row, end_row, timeshift = self._get_bars_frame_window(dt, length=length, timeshift=timeshift)
            if df is None:
                return None

            # PERF: Cache the last native slice. This is particularly effective for `timestep="day"`
            # requests when strategies run on an intraday cadence: the daily window only changes
            # at most once per day, so most calls can reuse the same slice.
            cache_key = (
                "native_1",
                str(timestep),
                int(length),
                int(timeshift or 0),
                int(start_row),
                int(end_row),
            )
            cached_key = getattr(self, "_get_bars_slice_cache_key", None)
            if cached_key == cache_key:
                cached_df = getattr(self, "_get_bars_slice_cache_df", None)
                if cached_df is not None and cached_df.shape[0] != 0:
                    return cached_df

            # PERF: avoid `col in df.columns` membership checks (`Index.__contains__`) on every call.
            has_volume = getattr(self, "_bars_has_volume", _MISSING)
            if has_volume is _MISSING:
                has_volume = "volume" in df.columns
                self._bars_has_volume = has_volume
            has_dividend = getattr(self, "_bars_has_dividend", _MISSING)
            if has_dividend is _MISSING:
                has_dividend = "dividend" in df.columns
                self._bars_has_dividend = has_dividend
            has_stock_splits = getattr(self, "_bars_has_stock_splits", _MISSING)
            if has_stock_splits is _MISSING:
                has_stock_splits = "stock_splits" in df.columns
                self._bars_has_stock_splits = has_stock_splits

            # PERF: avoid fillna on every slice unless the dataset actually contains NaNs.
            needs_copy = False
            if has_volume and getattr(self, "_volume_has_nan", False):
                needs_copy = True
            if has_dividend and getattr(self, "_dividend_has_nan", False):
                needs_copy = True
            if has_stock_splits and getattr(self, "_stock_splits_has_nan", False):
                needs_copy = True
            if needs_copy:
                df = df.copy()
                if has_volume and getattr(self, "_volume_has_nan", False):
                    df["volume"] = df["volume"].fillna(0)
                if has_dividend and getattr(self, "_dividend_has_nan", False):
                    df["dividend"] = df["dividend"].fillna(0)
                if has_stock_splits and getattr(self, "_stock_splits_has_nan", False):
                    df["stock_splits"] = df["stock_splits"].fillna(0)

            required = getattr(self, "_bars_required_cols", None)
            if required is None:
                required = [c for c in ("open", "high", "low", "close") if c in df.columns]
                self._bars_required_cols = required
            if required and getattr(self, "_ohlc_has_nan", True):
                df = df.dropna(subset=required)

            self._get_bars_slice_cache_key = cache_key
            self._get_bars_slice_cache_df = df
            return df

        if timestep == "day" and self.timestep == "minute":
            # If the data is minute data and we are requesting daily data then multiply the length by 1440
            length = length * 1440
            unit = "D"
            strict_request_timestep = None

        elif timestep == "day" and self.timestep == "hour":
            # If the data is hourly data and we are requesting daily data then multiply the length by 24
            length = length * 24
            unit = "D"
            strict_request_timestep = None

        elif timestep == 'day' and self.timestep == 'day':
            unit = "D"
            strict_request_timestep = None

        elif timestep == "hour" and self.timestep == "minute":
            # Convert requested hours to minutes to pull enough base data for resample.
            length = length * 60 * quantity
            unit = "h"
            strict_request_timestep = f"{int(quantity)}{timestep}"

        elif timestep == "hour" and self.timestep == "hour":
            unit = "h"
            length = length * quantity
            strict_request_timestep = f"{int(quantity)}{timestep}" if int(quantity) > 1 else None

        else:
            unit = "min"  # Guaranteed to be minute timestep at this point
            length = length * quantity
            strict_request_timestep = f"{int(quantity)}{timestep}" if int(quantity) > 1 else None

        self._validate_bars_request(
            dt,
            length=length,
            timestep=timestep,
            timeshift=timeshift,
            _strict_request_timestep=strict_request_timestep,
        )
        df, start_row, end_row, _ = self._get_bars_frame_window(dt, length=length, timeshift=timeshift)
        if df is None:
            return None

        if "dividend" in df.columns:
            agg_column_map["dividend"] = "sum"
        if "stock_splits" in df.columns:
            agg_column_map["stock_splits"] = "max"
        df_result = None
        if unit == "min" and self.timestep == "minute":
            df_result = self._resample_minute_window(df, start_row, end_row, int(quantity), agg_column_map)
        if df_result is None:
            # Shared candle builder, same pandas call as before. Drop any rows that have NaN values
            # (this can happen if the data is not complete, eg. weekends).
            df_result = resample_ohlcv(df, f"{quantity}{unit}", aggregation=agg_column_map, dropna="any", sort=False)

        if timestep in {"minute", "hour"} and self.timestep in {"minute", "hour"}:
            base_delta = datetime.timedelta(minutes=1) if self.timestep == "minute" else datetime.timedelta(hours=1)
            if timestep == "minute":
                request_delta = datetime.timedelta(minutes=int(quantity))
            else:
                request_delta = datetime.timedelta(hours=int(quantity))

            if request_delta > base_delta and not df.empty:
                raw_end = df.index.max()
                if raw_end is not None and not pd.isna(raw_end):
                    latest_complete_label = raw_end + base_delta - request_delta
                    df_result = df_result[df_result.index <= latest_complete_label]

        # Remove partial day data from the current day, which can happen if the data is in minute timestep.
        if timestep == "day" and self.timestep in {"minute", "hour"}:
            df_result = df_result[df_result.index < dt.replace(hour=0, minute=0, second=0, microsecond=0)]

        # The original df_result may include more rows when timestep is day and self.timestep is minute.
        # In this case, we only want to return the last n rows.
        df_result = df_result.tail(n=int(num_periods))

        return df_result

    def get_bars_between_dates(self, timestep=MIN_TIMESTEP, exchange=None, start_date=None, end_date=None):
        """Returns a dataframe of all the data available between the start and end dates.

        Parameters
        ----------
        timestep : str
            The frequency of the data to get the data. Only minute and day are supported.
        exchange : str
            The exchange to get the data for.
        start_date : datetime.datetime
            The start date to get the data for.
        end_date : datetime.datetime
            The end date to get the data for.

        Returns
        -------
        pandas.DataFrame
        """

        quantity, timestep = parse_timestep_qty_and_unit(timestep)

        if timestep == "minute" and self.timestep in {"day", "hour"}:
            raise ValueError(
                "You are requesting minute data from a higher-timeframe data source. This is not supported."
            )

        if timestep == "hour" and self.timestep == "day":
            raise ValueError("You are requesting hour data from a daily data source. This is not supported.")

        if timestep not in {"minute", "hour", "day"}:
            raise ValueError(f"Only minute, hour, and day are supported for timestep. You provided: {timestep}")

        bars_only = not (timestep == "minute" and int(quantity) == 1)
        df = self._get_frame_between_dates(start_date=start_date, end_date=end_date, bars_only=bars_only)
        if df is None or df.empty:
            return df

        if timestep == "minute" and int(quantity) == 1:
            return df

        agg = {
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum",
        }
        if "dividend" in df.columns:
            agg["dividend"] = "sum"
        if "stock_splits" in df.columns:
            agg["stock_splits"] = "max"

        unit_code = "min" if timestep == "minute" else "h" if timestep == "hour" else "D"
        label_timezone = getattr(self, "_day_label_timezone", None)
        if timestep == "day" and self.timestep == "day" and label_timezone is not None:
            # Daily aggregation must use the same source-calendar labels as
            # range selection. Flooring converted evening timestamps in the
            # storage timezone would move each returned session back one day.
            df = df.tz_convert(label_timezone)
        df_result = resample_ohlcv(df, f"{int(quantity)}{unit_code}", aggregation=agg, dropna="any", sort=False)
        return df_result
