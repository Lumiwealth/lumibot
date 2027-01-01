import copy
import datetime
from decimal import Decimal
from typing import Optional, Union

import numpy as np
import pandas as pd

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ as DEFAULT_PYTZ
from lumibot.tools.candles import resample_ohlcv
from lumibot.tools.helpers import parse_timestep_qty_and_unit, safe_tz_floor, safe_tz_localize, to_datetime_aware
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


_NATIVE_UNIT_NS = {
    "second": 1_000_000_000,
    "minute": 60_000_000_000,
    "hour": 3_600_000_000_000,
    "day": 86_400_000_000_000,
}

_STANDARD_MINUTE_SPACINGS_NS = frozenset(
    m * 60_000_000_000 for m in (1, 2, 3, 5, 6, 10, 12, 15, 20, 30, 60)
)

_BASE_MASKED_ARRAY_CLS = getattr(
    getattr(getattr(getattr(pd, "core", None), "arrays", None), "masked", None),
    "BaseMaskedArray",
    (),
)

# Set to True once any Data instance records a missing `open` backfilled from `close`.
_ANY_DATA_HAS_FABRICATED_OPEN = False


def _scalar_eq(left, right) -> bool:
    """NA-safe scalar equality (never raises TypeError on pandas.NA)."""
    if left is None or right is None:
        return False
    try:
        if pd.isna(left) or pd.isna(right):
            return False
        return bool(left == right)
    except Exception:
        return False


def _dt_to_utc_ns(dt, index_tz) -> Optional[int]:
    """Convert *dt* to a UTC nanosecond int64 aligned with *index_tz*."""
    try:
        if type(dt) is datetime.datetime and dt.tzinfo is not None and index_tz is not None:
            delta = dt - _EPOCH_UTC
            return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
        if isinstance(dt, pd.Timestamp):
            if dt.tzinfo is None and index_tz is not None:
                dt = safe_tz_localize(dt, index_tz)
            elif dt.tzinfo is not None and index_tz is None:
                dt = dt.tz_localize(None)
            return int(dt.as_unit("ns").value) if hasattr(dt, "as_unit") else int(dt.value)
        if isinstance(dt, datetime.datetime) and dt.tzinfo is not None and index_tz is not None:
            delta = dt - _EPOCH_UTC
            return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
        ts = pd.Timestamp(dt)
        if ts.tzinfo is None and index_tz is not None:
            ts = safe_tz_localize(ts, index_tz)
        elif ts.tzinfo is not None and index_tz is None:
            ts = ts.tz_localize(None)
        return int(ts.as_unit("ns").value) if hasattr(ts, "as_unit") else int(ts.value)
    except Exception:
        return None


def _causal_bar_length_ns_at(cache_owner, index_ns, dt_ns: int, *, timestep: str, index_tz) -> int:
    """Return the causal intraday bar duration in nanoseconds known at decision time *dt_ns*.

    Priority:
    1. Explicit provider-declared duration (``_native_timestep_quantity`` / ``_native_timestep_unit``).
    2. Strictly causal startup / modal intraday spacing computed ONLY from observed bars with
       ``bar_start <= dt_ns``. Never inspects timestamps strictly after *dt_ns* and never reads
       full-series pandas ``index.freq`` metadata, so adding, removing, or modifying any future
       row strictly after *dt_ns* cannot alter historical closure, prices, or resampling.
    """
    nominal_ns = 60_000_000_000 if timestep == "minute" else 3_600_000_000_000 if timestep == "hour" else 0
    if nominal_ns == 0:
        return 0
    native_ns = 0
    native_qty = getattr(cache_owner, "_native_timestep_quantity", None)
    native_unit = getattr(cache_owner, "_native_timestep_unit", None)
    if native_qty is not None and native_unit is not None:
        cached_native = getattr(cache_owner, "_cached_native_ns_pair", None)
        if cached_native is not None and cached_native[0] == native_qty and cached_native[1] == native_unit:
            native_ns = cached_native[2]
        else:
            try:
                qty_int = int(native_qty)
                unit_ns = _NATIVE_UNIT_NS.get(str(native_unit).strip().lower(), 0)
                if qty_int > 0 and unit_ns > 0:
                    native_ns = qty_int * unit_ns
            except (TypeError, ValueError):
                native_ns = 0
            try:
                cache_owner._cached_native_ns_pair = (native_qty, native_unit, native_ns)
            except Exception:
                pass
    if native_ns > 0:
        return max(nominal_ns, native_ns)

    asset_obj = getattr(cache_owner, "asset", None)
    raw_asset_type = str(getattr(asset_obj, "asset_type", "") or "").strip().lower()
    if "." in raw_asset_type:
        raw_asset_type = raw_asset_type.split(".")[-1]
    if raw_asset_type == "option":
        # Illiquid options have sparse minute trade prints (often a single print or prints
        # separated by long gaps without trades). Unless a multi-minute native cadence is
        # explicitly declared, each minute bar has its nominal 1-minute duration.
        return nominal_ns

    # Strictly causal startup sentinel when no provider duration is declared and at most one
    # observation exists at or before dt_ns (`k <= 1`): bar closure is not yet causally knowable
    # (an undeclared "minute" feed may carry 5m/7m/11m/15m+ candles), so withhold final close/high/low
    # fields ("forming") until either a declared duration elapses or a second observation arrives.
    unknown_startup_ns = -1

    if index_ns is None:
        return unknown_startup_ns
    n = len(index_ns)
    if n == 0:
        return nominal_ns
    if n == 1:
        return unknown_startup_ns if int(index_ns[0]) <= dt_ns else nominal_ns

    df = getattr(cache_owner, "df", None)
    has_padding = bool(getattr(cache_owner, "_has_calendar_padding", False))
    df_is_frame = isinstance(df, pd.DataFrame)
    has_obs_col = df_is_frame and "bar_is_observed" in df.columns
    has_bt_col = df_is_frame and "bar_timestamp" in df.columns

    def _col_backing_info(col):
        vals = getattr(col, "_values", None)
        if isinstance(vals, np.ndarray):
            return (int(vals.__array_interface__["data"][0]), 0, vals.shape, str(vals.dtype)), vals, None
        nd = getattr(vals, "_ndarray", None)
        if isinstance(nd, np.ndarray):
            return (int(nd.__array_interface__["data"][0]), 0, nd.shape, str(vals.dtype)), nd, None
        data_buf = getattr(vals, "_data", None)
        mask_buf = getattr(vals, "_mask", None)
        if isinstance(data_buf, np.ndarray):
            m_arr = mask_buf if isinstance(mask_buf, np.ndarray) else None
            m_ptr = int(m_arr.__array_interface__["data"][0]) if m_arr is not None else 0
            return (int(data_buf.__array_interface__["data"][0]), m_ptr, data_buf.shape, str(vals.dtype)), data_buf, m_arr
        return (id(vals), 0, (len(col),), str(col.dtype)), vals, None

    def _snapshot_buf(buf):
        if buf is None:
            return None
        if isinstance(buf, np.ndarray):
            return buf.copy()
        try:
            return np.asarray(buf).copy()
        except Exception:
            return None

    def _buf_matches_snap(buf, snap) -> bool:
        if buf is None:
            return snap is None
        if snap is None:
            return False
        arr = buf if isinstance(buf, np.ndarray) else np.asarray(buf)
        if arr.shape != snap.shape or arr.dtype != snap.dtype:
            return False
        kind = arr.dtype.kind
        if kind in ("M", "m"):
            return bool(np.array_equal(arr.view("int64"), snap.view("int64")))
        if kind == "f":
            return bool(np.array_equal(arr, snap, equal_nan=True))
        if kind == "O":
            try:
                return bool(pd.Series(arr).equals(pd.Series(snap)))
            except Exception:
                return False
        return bool(np.array_equal(arr, snap))

    first_ns = int(index_ns[0])
    last_ns = int(index_ns[-1])
    if has_obs_col:
        obs_buf_key, obs_buf_ref, obs_mask_ref = _col_backing_info(df["bar_is_observed"])
    else:
        obs_buf_key, obs_buf_ref, obs_mask_ref = None, None, None
    if has_bt_col:
        bt_buf_key, bt_buf_ref, bt_mask_ref = _col_backing_info(df["bar_timestamp"])
    else:
        bt_buf_key, bt_buf_ref, bt_mask_ref = None, None, None
    tz_key = str(index_tz) if index_tz is not None else None
    obs_key = (
        id(df) if df_is_frame else 0,
        n,
        timestep,
        id(index_ns),
        first_ns,
        last_ns,
        has_padding,
        obs_buf_key,
        bt_buf_key,
        tz_key,
    )
    obs_cache = getattr(cache_owner, "_causal_bar_obs_cache", None)
    if (
        obs_cache is not None
        and len(obs_cache) == 11
        and obs_cache[0] == obs_key
        and obs_cache[3] is obs_buf_ref
        and obs_cache[4] is obs_mask_ref
        and obs_cache[5] is bt_buf_ref
        and obs_cache[6] is bt_mask_ref
        and _buf_matches_snap(obs_buf_ref, obs_cache[7])
        and _buf_matches_snap(obs_mask_ref, obs_cache[8])
        and _buf_matches_snap(bt_buf_ref, obs_cache[9])
        and _buf_matches_snap(bt_mask_ref, obs_cache[10])
    ):
        obs_ns = obs_cache[1]
        obs_s_dates = obs_cache[2]
    else:
        if not has_padding and not has_obs_col and not has_bt_col:
            obs_ns = np.asarray(index_ns, dtype="int64")
        else:
            try:
                if has_obs_col and len(df) == n:
                    obs_series = df["bar_is_observed"]
                    obs_mask = obs_series.where(obs_series.notna(), True).astype(bool).to_numpy()
                else:
                    obs_mask = np.ones(n, dtype=bool)
                if has_bt_col and len(df) == n:
                    bt_col = df["bar_timestamp"]
                    bt_arr = bt_col.array
                    if isinstance(bt_arr, pd.arrays.DatetimeArray):
                        raw_bt = bt_arr._ndarray.view("int64")
                        unit_str = getattr(bt_arr.dtype, "unit", "ns")
                        scale = 1 if unit_str == "ns" else 1_000 if unit_str == "us" else 1_000_000 if unit_str == "ms" else 1_000_000_000
                        nat_val = np.iinfo(np.int64).min
                        sel_bt = raw_bt[obs_mask]
                        sel_idx = np.asarray(index_ns, dtype="int64")[obs_mask]
                        is_nat = sel_bt == nat_val
                        raw_obs_ns = np.where(is_nat, sel_idx, sel_bt * scale if scale != 1 else sel_bt)
                    else:
                        idx_series = pd.Series(df.index, index=df.index)
                        src_times = bt_col.fillna(idx_series)[obs_mask].dropna()
                        obs_dti = pd.DatetimeIndex(src_times)
                        raw_obs_ns = obs_dti.as_unit("ns").asi8 if hasattr(obs_dti, "as_unit") else obs_dti.asi8
                else:
                    raw_obs_ns = np.asarray(index_ns, dtype="int64")[obs_mask]
                nat_val = np.iinfo(np.int64).min
                raw_obs_ns = np.asarray(raw_obs_ns, dtype="int64")
                raw_obs_ns = raw_obs_ns[raw_obs_ns != nat_val]
                obs_ns = np.unique(raw_obs_ns) if raw_obs_ns.size else np.empty(0, dtype="int64")
            except Exception:
                obs_ns = np.asarray(index_ns, dtype="int64")
        if len(obs_ns) > 1:
            dates = pd.DatetimeIndex(obs_ns, tz="UTC")
            if index_tz is not None:
                dates = dates.tz_convert(index_tz)
            obs_s_dates = dates.normalize().asi8
        else:
            obs_s_dates = np.empty(0, dtype="int64")
        try:
            cache_owner._causal_bar_obs_cache = (
                obs_key,
                obs_ns,
                obs_s_dates,
                obs_buf_ref,
                obs_mask_ref,
                bt_buf_ref,
                bt_mask_ref,
                _snapshot_buf(obs_buf_ref),
                _snapshot_buf(obs_mask_ref),
                _snapshot_buf(bt_buf_ref),
                _snapshot_buf(bt_mask_ref),
            )
            cache_owner._causal_bar_cursor = None
        except Exception:
            pass

    m = len(obs_ns)
    if m == 0:
        return nominal_ns
    if m == 1:
        return unknown_startup_ns if int(obs_ns[0]) <= dt_ns else nominal_ns

    cur = getattr(cache_owner, "_causal_bar_cursor", None)
    if cur is not None and cur[0] is obs_ns:
        kd = cur[1]
        if kd > 0 and int(obs_ns[kd - 1]) <= dt_ns and (kd == m or int(obs_ns[kd]) > dt_ns):
            k = kd
        elif kd < m and int(obs_ns[kd]) <= dt_ns and (kd + 1 == m or int(obs_ns[kd + 1]) > dt_ns):
            k = kd + 1
        else:
            k = int(np.searchsorted(obs_ns, dt_ns, side="right"))
    else:
        k = int(np.searchsorted(obs_ns, dt_ns, side="right"))

    if k <= 0:
        return nominal_ns
    if k == 1:
        # Only one observation exists at or before dt_ns and no native duration was declared:
        # closure is not yet causally knowable without peeking at future timestamps.
        return unknown_startup_ns

    if cur is None or cur[0] is not obs_ns:
        cur = [obs_ns, 1, {}, 0, 0]
        try:
            cache_owner._causal_bar_cursor = cur
        except Exception:
            pass

    if k == cur[1]:
        mode_ns = cur[3]
    elif k > cur[1]:
        start_j = cur[1] if cur[1] >= 1 else 1
        counts = cur[2]
        mode_ns = cur[3]
        mode_cnt = cur[4]
        if k - start_j > 512:
            sub_diffs = np.diff(obs_ns[start_j - 1 : k])
            sub_intra = (obs_s_dates[start_j:k] == obs_s_dates[start_j - 1 : k - 1]) | (sub_diffs <= 3_600_000_000_000)
            sub_pos = sub_diffs[(sub_diffs > 0) & sub_intra]
            if sub_pos.size:
                vals_u, cnts_u = np.unique(sub_pos, return_counts=True)
                for v_raw, c_raw in zip(vals_u.tolist(), cnts_u.tolist()):
                    nc = counts.get(v_raw, 0) + c_raw
                    counts[v_raw] = nc
                    if nc > mode_cnt or (nc == mode_cnt and (mode_ns == 0 or v_raw < mode_ns)):
                        mode_ns = v_raw
                        mode_cnt = nc
        else:
            for j in range(start_j, k):
                d = int(obs_ns[j]) - int(obs_ns[j - 1])
                if d > 0 and (d <= 3_600_000_000_000 or obs_s_dates[j] == obs_s_dates[j - 1]):
                    nc = counts.get(d, 0) + 1
                    counts[d] = nc
                    if nc > mode_cnt or (nc == mode_cnt and (mode_ns == 0 or d < mode_ns)):
                        mode_ns = d
                        mode_cnt = nc
        cur[1] = k
        cur[3] = mode_ns
        cur[4] = mode_cnt
    else:
        sub_diffs = np.diff(obs_ns[:k])
        sub_intra = (obs_s_dates[1:k] == obs_s_dates[: k - 1]) | (sub_diffs <= 3_600_000_000_000)
        sub_pos = sub_diffs[(sub_diffs > 0) & sub_intra]
        if sub_pos.size:
            vals_u, cnts_u = np.unique(sub_pos, return_counts=True)
            mode_ns = int(vals_u[int(np.argmax(cnts_u))])
        else:
            mode_ns = 0

    return max(nominal_ns, mode_ns)


def _intraday_bar_state(index_ns, i, dt, *, timestep, index_tz, cache_owner):
    """Return "closed", "forming" or None for the intraday bar at row ``i`` at time ``dt``.

    Minute and hour bars are stamped at their start (verified for IBKR and ThetaData trade bars:
    SPY 2024-01-30 09:30 has open 490.56 and close 490.92 in both). A bar is closed once
    ``bar_start + length <= dt``; before that its close, high, low and volume are the future.
    The length is the larger of the nominal step (1 minute or 1 hour) and the causal modal spacing
    known at ``dt`` (or the explicit provider-declared duration when present), so future timestamps
    strictly after ``dt`` never alter historical visibility. None means not an intraday bar at or
    before ``dt``.
    """
    nominal_ns = 60_000_000_000 if timestep == "minute" else 3_600_000_000_000 if timestep == "hour" else None
    if nominal_ns is None or index_ns is None:
        return None
    n = len(index_ns)
    if type(i) is not int:
        try:
            i = int(i)
        except Exception:
            return None
    if i < 0 or i >= n:
        return None
    dt_ns = _dt_to_utc_ns(dt, index_tz)
    if dt_ns is None:
        return None
    bar_start = int(index_ns[i])
    has_padding = bool(getattr(cache_owner, "_has_calendar_padding", False))
    if bar_start > dt_ns:
        return None
    if i + 1 < n and int(index_ns[i + 1]) <= dt_ns:
        if not has_padding:
            return None
        bt_fn_check = getattr(cache_owner, "_bar_timestamp_ns_at", None)
        if not callable(bt_fn_check):
            return None
        cur_bt_ns = bt_fn_check(i)
        next_bt_ns = bt_fn_check(i + 1)
        if cur_bt_ns is None or next_bt_ns != cur_bt_ns:
            return None
        bar_start = cur_bt_ns
    elif has_padding:
        bt_fn_cur = getattr(cache_owner, "_bar_timestamp_ns_at", None)
        if callable(bt_fn_cur):
            cur_bt_ns = bt_fn_cur(i)
            if cur_bt_ns is not None:
                bar_start = cur_bt_ns
    bar_len_ns = _causal_bar_length_ns_at(cache_owner, index_ns, dt_ns, timestep=timestep, index_tz=index_tz)
    if bar_len_ns < 0:
        return "forming"
    return "closed" if bar_start + bar_len_ns <= dt_ns else "forming"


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

    def __setstate__(self, state):
        self.__dict__.update(state)
        if state.get("_open_fabricated_by_ns"):
            global _ANY_DATA_HAS_FABRICATED_OPEN
            _ANY_DATA_HAS_FABRICATED_OPEN = True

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

        # Preserve any previously recorded timestamp-keyed fabricated-open provenance across
        # repeated repairs, copies, reindexing, and extensions, clearing only timestamps whose
        # `open` was explicitly overwritten with a genuinely distinct observed price.
        prev_fab_by_ns = getattr(self, "_open_fabricated_by_ns", None)
        if prev_fab_by_ns:
            prev_fab_by_ns = dict(prev_fab_by_ns)
            if "open" in self.df.columns and len(self.df) > 0:
                try:
                    pre_idx = pd.DatetimeIndex(self.df.index)
                    try:
                        pre_idx = pre_idx.as_unit("ns")
                    except (AttributeError, TypeError):
                        pass
                    pre_ns = pre_idx.asi8
                    pre_open = self.df["open"].to_numpy()
                    for pos_i in range(len(pre_ns)):
                        ts_k = int(pre_ns[pos_i])
                        if ts_k in prev_fab_by_ns:
                            cur_v = pre_open[pos_i]
                            orig_v = prev_fab_by_ns[ts_k]
                            if not pd.isna(cur_v) and (pd.isna(orig_v) or bool(cur_v != orig_v)):
                                prev_fab_by_ns.pop(ts_k, None)
                except Exception:
                    pass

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
            # Reset causal spacing caches so duration inference strictly reflects observations
            # at or before each decision time rather than global post-cutoff suffix rows.
            self._causal_bar_obs_cache = None
            self._causal_bar_cursor = None
            self._source_bar_length_ns = 0
        _warn_off_grid_actions(self, self.df, idx)

        # Reindex the DataFrame with the new index and forward-fill missing values.
        df = self.df.reindex(idx, method="ffill")
        if self.timestep != "day":
            df["bar_timestamp"] = source_bar_times.reindex(idx, method="ffill")
            df["bar_is_observed"] = observed.reindex(idx, fill_value=False)
            self._has_calendar_padding = bool((~df["bar_is_observed"]).any())
            # Calendar-padded rows carry forward prices for valuation, not trade volume.
            # Zero volume on non-observed rows so resampling sums only real observations.
            if self._has_calendar_padding and "volume" in df.columns:
                df.loc[~df["bar_is_observed"], "volume"] = 0
        else:
            daily_observed = observed.reindex(idx, fill_value=False)
            has_daily_padding = bool((~daily_observed).any())
            self._has_calendar_padding = has_daily_padding
            if has_daily_padding:
                df["bar_is_observed"] = daily_observed
                if "volume" in df.columns:
                    df.loc[~daily_observed, "volume"] = 0
            elif "bar_is_observed" in df.columns:
                df["bar_is_observed"] = daily_observed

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

        # Record rows whose `open` was originally unobserved before backfilling from `close`.
        # On a forming intraday bar, `close` is future data (bar end), so an inferred `open`
        # must never leak into forming quotes, snapshots, last prices, or order fills.
        open_na_mask = None
        if "open" in df.columns:
            try:
                na_s = df["open"].isna()
                if na_s.any():
                    open_na_mask = na_s.to_numpy(dtype=bool, copy=True)
            except Exception:
                open_na_mask = None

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

        fab_by_ns = dict(prev_fab_by_ns) if prev_fab_by_ns else {}
        if open_na_mask is not None and open_na_mask.any():
            try:
                post_idx = pd.DatetimeIndex(df.index)
                try:
                    post_idx = post_idx.as_unit("ns")
                except (AttributeError, TypeError):
                    pass
                post_ns = post_idx.asi8
                open_arr_after = df["open"].to_numpy()
                for p in np.flatnonzero(open_na_mask):
                    pi = int(p)
                    fab_by_ns[int(post_ns[pi])] = open_arr_after[pi]
            except Exception:
                pass

        # Propagate fabricated-open provenance from any source bar onto every calendar-padded
        # timestamp derived from that source bar (`bar_timestamp`), so repeated repairs that
        # expand 5m bars onto a 1m calendar never drop provenance on padded rows.
        if fab_by_ns and "bar_timestamp" in df.columns and len(df) > 0:
            try:
                bt_idx = pd.DatetimeIndex(df["bar_timestamp"])
                try:
                    bt_idx = bt_idx.as_unit("ns")
                except (AttributeError, TypeError):
                    pass
                bt_ns = bt_idx.asi8
                post_idx2 = pd.DatetimeIndex(df.index)
                try:
                    post_idx2 = post_idx2.as_unit("ns")
                except (AttributeError, TypeError):
                    pass
                post_ns2 = post_idx2.asi8
                open_arr_after2 = df["open"].to_numpy()
                for pi in range(len(post_ns2)):
                    src_ns = int(bt_ns[pi])
                    if src_ns in fab_by_ns:
                        row_ns = int(post_ns2[pi])
                        if row_ns not in fab_by_ns:
                            fab_by_ns[row_ns] = open_arr_after2[pi]
            except Exception:
                pass

        if fab_by_ns:
            self._open_fabricated_by_ns = fab_by_ns
            global _ANY_DATA_HAS_FABRICATED_OPEN
            _ANY_DATA_HAS_FABRICATED_OPEN = True
        else:
            self._open_fabricated_by_ns = None

        # PERF: `Bars.__init__` historically computed derived columns (notably `return`) on every
        # slice returned by `get_historical_prices()`. In minute-level backtests this is a dominant
        # cost because strategies often request historical windows every iteration. Precompute these
        # derived columns once per underlying dataset so per-call work is mostly slicing.
        #
        # NOTE: This intentionally favors speed. When slices include `return`, the first row's
        # `return` value reflects the prior row from the full series (not NaN as if computed on the
        # slice). This is generally acceptable and avoids repeated DataFrame column insertions.
        derived_close_snap = None
        derived_div_snap = None
        derived_computed = False
        already_precomputed = bool(getattr(self, "_derived_precomputed", False))
        try:
            if "dividend" in df.columns:
                missing = already_precomputed or any(
                    c not in df.columns for c in ("price_change", "dividend_yield", "return")
                )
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
                    derived_close_snap = close.copy()
                    derived_div_snap = div.copy()
                    derived_computed = True
            else:
                if (already_precomputed or "return" not in df.columns) and "close" in df.columns:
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
                    derived_close_snap = close.copy()
                    derived_computed = True
        except Exception:
            logger.debug("[DATA][REPAIR] failed to precompute derived columns", exc_info=True)

        self.df = df
        self._derived_precomputed = derived_computed or already_precomputed
        self._derived_close_snapshot = derived_close_snap
        self._derived_dividend_snapshot = derived_div_snap
        self._derived_source_index_ref = self.df.index if derived_computed else None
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
            self._index_values_ns_index_ref = self.df.index
            self._capture_index_liveness(self.df.index)
        except Exception:
            self._index_values_ns = None
            self._index_values_ns_index_ref = None
            self._index_endpoints_i8 = None
            self._index_dtype_str = None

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
            self._reset_bars_schema_cache(self.df)
            if self._bars_cols:
                live_view = self._build_live_bars_view(self.df, self._bars_cols)
                if live_view is not None:
                    self._bars_df = live_view
                    self._bars_df_owner_ref = self.df
                    self._bars_df_index_ref = self.df.index
                    self._bars_df_cols_ref = self.df.columns
                    _bmgr = getattr(self.df, "_mgr", None)
                    _bblocks = getattr(_bmgr, "blocks", None) if _bmgr is not None else None
                    self._bars_df_block_vals = tuple(b.values for b in _bblocks) if _bblocks is not None else None
                else:
                    self._bars_df = None
                    self._bars_df_owner_ref = None
                    self._bars_df_index_ref = None
                    self._bars_df_cols_ref = None
                    self._bars_df_block_vals = None
        except Exception:
            self._bars_df = None
            self._bars_df_owner_ref = None
            self._bars_df_index_ref = None
            self._bars_df_cols_ref = None
            self._bars_df_block_vals = None

    @staticmethod
    def _compute_bars_cols(df: pd.DataFrame) -> list:
        bars_cols = ["open", "high", "low", "close", "volume"]
        bars_cols.extend(c for c in ("bar_timestamp", "bar_is_observed") if c in df.columns)
        if "dividend" in df.columns:
            bars_cols.append("dividend")
            for col in ("price_change", "dividend_yield", "return"):
                if col in df.columns:
                    bars_cols.append(col)
        else:
            if "return" in df.columns:
                bars_cols.append("return")
        if "stock_splits" in df.columns:
            bars_cols.append("stock_splits")
        return [c for c in bars_cols if c in df.columns]

    def _reset_bars_schema_cache(self, df: pd.DataFrame, *, mark_dirty: bool = False) -> None:
        self._bars_cols = self._compute_bars_cols(df)
        self._bars_cols_ref = df.columns
        self._bars_cols_tuple = tuple(df.columns)
        self._bars_has_volume = _MISSING
        self._bars_has_dividend = _MISSING
        self._bars_has_stock_splits = _MISSING
        self._bars_required_cols = None
        if mark_dirty:
            self._volume_has_nan = True
            self._dividend_has_nan = True
            self._stock_splits_has_nan = True
            self._bars_df = None
            self._bars_df_owner_ref = None
            self._bars_df_index_ref = None
            self._bars_df_cols_ref = None
            self._bars_df_block_vals = None

    def _infer_observed_bar_length_ns(self, df: pd.DataFrame, *, observed=None, source_bar_times=None) -> int:
        """Infer the observed intraday candle duration in nanoseconds from *df*'s observed rows."""
        if not isinstance(df, pd.DataFrame) or df.empty or self.timestep == "day":
            return 0
        try:
            if observed is None:
                obs_raw = df.get("bar_is_observed", pd.Series(True, index=df.index))
                observed = obs_raw.where(obs_raw.notna(), True).astype(bool)
            if source_bar_times is None:
                source_times = pd.Series(df.index, index=df.index)
                previous_times = df.get("bar_timestamp", source_times)
                source_bar_times = previous_times.fillna(source_times.where(observed))
            obs_idx = pd.DatetimeIndex(source_bar_times[observed].dropna().unique()).sort_values()
            obs_freq = getattr(df.index, "freq", None) if bool(observed.all()) else None
            obs_freq_ns = 0
            if obs_freq is not None:
                try:
                    f_ns = int(pd.Timedelta(obs_freq).value)
                    if 0 < f_ns < 86_400_000_000_000:
                        obs_freq_ns = f_ns
                except (TypeError, ValueError):
                    obs_freq_ns = 0
            obs_spacing_ns = 0
            if len(obs_idx) > 1:
                try:
                    obs_ns = obs_idx.as_unit("ns").asi8
                except (AttributeError, TypeError):
                    obs_ns = obs_idx.asi8
                obs_diffs = np.diff(np.asarray(obs_ns, dtype="int64"))
                obs_dates = pd.DatetimeIndex(obs_ns, tz="UTC")
                if obs_idx.tz is not None:
                    obs_dates = obs_dates.tz_convert(obs_idx.tz)
                obs_s_dates = obs_dates.normalize().asi8
                obs_intraday = (obs_s_dates[1:] == obs_s_dates[:-1]) | (obs_diffs <= 3_600_000_000_000)
                obs_pos = obs_diffs[(obs_diffs > 0) & obs_intraday]
                if obs_pos.size:
                    vals_u, cnts_u = np.unique(obs_pos, return_counts=True)
                    mode_obs = int(vals_u[int(np.argmax(cnts_u))])
                    if (
                        len(obs_idx) == 2
                        and self.timestep == "minute"
                        and obs_freq is None
                        and mode_obs not in _STANDARD_MINUTE_SPACINGS_NS
                    ):
                        obs_spacing_ns = 0
                    else:
                        obs_spacing_ns = mode_obs
            return int(max(obs_spacing_ns, obs_freq_ns))
        except Exception:
            return 0

    def _causal_bar_length_ns_at(self, dt) -> int:
        """Return causal intraday bar length in nanoseconds known at decision time *dt*."""
        if self.timestep not in {"minute", "hour"}:
            return 0
        self._ensure_datalines_synced()
        df_index = getattr(getattr(self, "df", None), "index", None)
        index_ns = getattr(self, "_index_values_ns", None)
        if index_ns is None and isinstance(df_index, pd.DatetimeIndex) and len(df_index) > 0:
            index_ns = self._index_as_ns(df_index)
        index_tz = getattr(df_index, "tz", None)
        dt_ns = _dt_to_utc_ns(dt, index_tz)
        if dt_ns is None:
            return 60_000_000_000 if self.timestep == "minute" else 3_600_000_000_000
        return _causal_bar_length_ns_at(self, index_ns, dt_ns, timestep=self.timestep, index_tz=index_tz)

    def _bar_timestamp_ns_at(self, pos: int) -> Optional[int]:
        """Return the live UTC nanosecond source bar-start timestamp for row *pos*, reading
        `bar_timestamp` when present (reflecting in-place edits) else the row index."""
        if pos is None or pos < 0:
            return None
        df = getattr(self, "df", None)
        if isinstance(df, pd.DataFrame) and "bar_timestamp" in df.columns:
            try:
                col_arr = df["bar_timestamp"].array
                if isinstance(col_arr, pd.arrays.DatetimeArray) and pos < len(col_arr):
                    raw_i8 = int(col_arr._ndarray.view("int64")[pos])
                    if raw_i8 == np.iinfo(np.int64).min:
                        return None
                    unit = getattr(col_arr.dtype, "unit", "ns")
                    if unit == "ns":
                        return raw_i8
                    if unit == "us":
                        return raw_i8 * 1_000
                    if unit == "ms":
                        return raw_i8 * 1_000_000
                    if unit == "s":
                        return raw_i8 * 1_000_000_000
                val = df["bar_timestamp"].iat[pos]
                if val is not None and not pd.isna(val):
                    ts = pd.Timestamp(val)
                    return int(ts.as_unit("ns").value) if hasattr(ts, "as_unit") else int(ts.value)
            except Exception:
                pass
        df_index = getattr(df, "index", None) if df is not None else None
        live_ns = self._live_index_ns_at(df_index, pos) if isinstance(df_index, pd.DatetimeIndex) else None
        if live_ns is not None:
            return live_ns
        index_ns = getattr(self, "_index_values_ns", None)
        if index_ns is not None and pos < len(index_ns):
            return int(index_ns[pos])
        return None

    def _open_is_fabricated_at(self, pos: int) -> bool:
        """Return True if row *pos*'s `open` was synthesized from `close` during repair
        and has not been overwritten with a genuinely distinct observed opening price."""
        fab_by_ns = getattr(self, "_open_fabricated_by_ns", None)
        if not fab_by_ns or pos is None or pos < 0:
            return False
        df = getattr(self, "df", None)
        df_index = getattr(df, "index", None) if df is not None else None
        ts_ns = self._live_index_ns_at(df_index, pos) if isinstance(df_index, pd.DatetimeIndex) else None
        if ts_ns is None:
            index_ns = getattr(self, "_index_values_ns", None)
            if index_ns is None or pos >= len(index_ns):
                return False
            ts_ns = int(index_ns[pos])
        matched_key = ts_ns if ts_ns in fab_by_ns else None
        if matched_key is None and getattr(self, "_has_calendar_padding", False):
            bt_ns = self._bar_timestamp_ns_at(pos)
            if bt_ns is not None and bt_ns in fab_by_ns:
                matched_key = bt_ns
        if matched_key is None:
            return False
        orig_v = fab_by_ns[matched_key]
        if getattr(self, "_ext_dl_baseline", None):
            self._sync_tz_timestamp_row(pos)
        dl_map = getattr(self, "datalines", None)
        open_dl = dl_map.get("open") if isinstance(dl_map, dict) else None
        if open_dl is not None and pos < len(open_dl.dataline):
            cur_v = open_dl.dataline[pos]
            try:
                if pd.isna(cur_v):
                    return True
                if pd.isna(orig_v) or bool(cur_v != orig_v):
                    if matched_key == ts_ns:
                        fab_by_ns.pop(ts_ns, None)
                    return False
            except Exception:
                pass
        return True

    def _sync_derived_columns_on_slice(
        self,
        df: pd.DataFrame,
        df_source: pd.DataFrame,
        start_row: int,
        end_row: int,
    ) -> bool:
        """Recompute precomputed derived columns (`return`, `price_change`, `dividend_yield`)
        on the detached slice *df* whenever live `close` or `dividend` drifted from the repair
        snapshot. Returns True if *df* was modified."""
        if not getattr(self, "_derived_precomputed", False):
            return False
        if df is None or df.empty or "close" not in df.columns:
            return False
        has_return = "return" in df.columns
        has_dividend = "dividend" in df.columns
        if not has_return and not has_dividend:
            return False

        snap_close = getattr(self, "_derived_close_snapshot", None)
        snap_div = getattr(self, "_derived_dividend_snapshot", None)
        snap_idx_ref = getattr(self, "_derived_source_index_ref", None)

        lo = max(0, int(start_row) - 1)
        hi = int(end_row)
        try:
            full_close_ser = df_source["close"]
            try:
                full_close_arr = full_close_ser.to_numpy(dtype="float64", copy=False)
            except Exception:
                full_close_arr = pd.to_numeric(full_close_ser, errors="coerce").to_numpy(dtype="float64", copy=False)
        except Exception:
            return False

        close_window = full_close_arr[lo:hi]
        close_unchanged = (
            snap_close is not None
            and snap_idx_ref is df_source.index
            and hi <= len(snap_close)
            and bool(np.array_equal(close_window, snap_close[lo:hi], equal_nan=True))
        )

        div_window = None
        if has_dividend:
            try:
                full_div_ser = df_source["dividend"]
                try:
                    full_div_arr = full_div_ser.to_numpy(dtype="float64", copy=False)
                except Exception:
                    full_div_arr = pd.to_numeric(full_div_ser, errors="coerce").to_numpy(dtype="float64", copy=False)
                div_window = full_div_arr[start_row:hi]
            except Exception:
                div_window = None
            div_unchanged = (
                snap_div is not None
                and div_window is not None
                and snap_idx_ref is df_source.index
                and "price_change" in df.columns
                and "dividend_yield" in df.columns
                and "return" in df.columns
                and hi <= len(snap_div)
                and bool(np.array_equal(div_window, snap_div[start_row:hi], equal_nan=True))
            )
        else:
            div_unchanged = snap_div is None

        if close_unchanged and div_unchanged:
            return False

        # Recompute exact full-series-consistent derived columns on this detached slice only.
        n_slice = hi - int(start_row)
        if n_slice <= 0:
            return False
        slice_close = full_close_arr[start_row:hi]
        price_change = np.empty(n_slice, dtype="float64")
        if start_row > 0:
            prev_vals = full_close_arr[start_row - 1 : hi - 1]
            with np.errstate(divide="ignore", invalid="ignore"):
                price_change[:] = (slice_close - prev_vals) / prev_vals
        else:
            price_change[0] = np.nan
            if n_slice > 1:
                prev_vals = slice_close[:-1]
                curr_vals = slice_close[1:]
                with np.errstate(divide="ignore", invalid="ignore"):
                    price_change[1:] = (curr_vals - prev_vals) / prev_vals

        if has_dividend and div_window is not None:
            with np.errstate(divide="ignore", invalid="ignore"):
                dividend_yield = div_window / slice_close
            df["price_change"] = price_change
            df["dividend_yield"] = dividend_yield
            df["return"] = dividend_yield + price_change
        else:
            df["return"] = price_change
        return True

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
        # Snapshot df/block/columns identities backing `self.datalines` so fast paths detect direct
        # `data.df = ...`, `data.df["low"] = ...`, or column renames in O(blocks).
        self._datalines_df_ref = self.df
        self._datalines_cols_ref = self.df.columns
        self._datalines_cols_tuple = tuple(self.df.columns)
        mgr = getattr(self.df, "_mgr", None)
        blocks = getattr(mgr, "blocks", None) if mgr is not None else None
        self._datalines_block_vals = tuple(b.values for b in blocks) if blocks is not None else None
        # Track live buffers for tz-aware DatetimeArray and nullable BaseMaskedArray columns
        # (whose `.to_numpy()` creates a detached object-array copy in `self.datalines`), so
        # in-place `df` cell edits sync into `self.datalines` in O(tracked_cols) without
        # overwriting direct `datalines` mutations.
        tz_dl_baseline = {}
        ext_dl_baseline = {}
        col_bufs = {}
        col_dtypes = {}
        for column in self.df.columns:
            col_ser = self.df[column]
            col_arr = col_ser.array
            col_dtypes[column] = col_ser.dtype
            if isinstance(col_arr, pd.arrays.DatetimeArray):
                col_bufs[column] = col_arr._ndarray
                try:
                    live_i8 = col_arr._ndarray.view("int64")
                    tz_dl_baseline[column] = (live_i8, live_i8.copy())
                except Exception:
                    pass
            elif _BASE_MASKED_ARRAY_CLS and isinstance(col_arr, _BASE_MASKED_ARRAY_CLS):
                col_bufs[column] = col_arr
                try:
                    ext_dl_baseline[column] = (
                        col_arr._data,
                        col_arr._mask,
                        col_arr._data.copy(),
                        col_arr._mask.copy(),
                    )
                except Exception:
                    pass
            elif hasattr(col_arr, "_ndarray"):
                col_bufs[column] = col_arr._ndarray
            else:
                col_bufs[column] = col_arr
        self._tz_dl_baseline = tz_dl_baseline
        self._ext_dl_baseline = ext_dl_baseline
        self._datalines_col_bufs = col_bufs
        self._datalines_col_dtypes = col_dtypes
        if isinstance(self.df.index, pd.DatetimeIndex):
            try:
                idx_live_i8 = self.df.index.asi8
                self._idx_dl_baseline = (idx_live_i8, idx_live_i8.copy())
            except Exception:
                self._idx_dl_baseline = None
        else:
            self._idx_dl_baseline = None

    def _sync_tz_timestamp_row(self, pos: int) -> None:
        """Synchronize any in-place `self.df` edits to tz-aware datetime, index timestamps,
        or nullable masked-extension columns at row *pos* into `self.datalines` in O(tracked_cols)."""
        tz_base = getattr(self, "_tz_dl_baseline", None)
        ext_base = getattr(self, "_ext_dl_baseline", None)
        idx_base = getattr(self, "_idx_dl_baseline", None)
        if (not tz_base and not ext_base and idx_base is None) or pos is None or pos < 0:
            return
        df = getattr(self, "df", None)
        if not isinstance(df, pd.DataFrame):
            return
        dl_map = getattr(self, "datalines", None)
        if not dl_map:
            return
        if idx_base is not None:
            live_idx_i8, base_idx_i8 = idx_base
            if pos < len(live_idx_i8) and pos < len(base_idx_i8) and int(live_idx_i8[pos]) != int(base_idx_i8[pos]):
                dt_entry = dl_map.get("datetime")
                if dt_entry is not None and pos < len(dt_entry.dataline):
                    try:
                        dt_entry.dataline[pos] = df.index[pos]
                        base_idx_i8[pos] = live_idx_i8[pos]
                    except Exception:
                        pass
        if tz_base:
            for col, (live_i8, base_i8) in tz_base.items():
                if pos < len(live_i8) and pos < len(base_i8) and int(live_i8[pos]) != int(base_i8[pos]):
                    dl_entry = dl_map.get(col)
                    if dl_entry is not None and pos < len(dl_entry.dataline):
                        try:
                            dl_entry.dataline[pos] = df[col].iloc[pos]
                            base_i8[pos] = live_i8[pos]
                        except Exception:
                            pass
        if ext_base:
            for col, (live_data, live_mask, base_data, base_mask) in ext_base.items():
                if pos < len(live_data) and pos < len(base_data):
                    lm = bool(live_mask[pos])
                    bm = bool(base_mask[pos])
                    changed = lm != bm
                    if not changed and not lm:
                        lv = live_data[pos]
                        bv = base_data[pos]
                        try:
                            if lv != bv and not (
                                isinstance(lv, (float, np.floating))
                                and np.isnan(lv)
                                and isinstance(bv, (float, np.floating))
                                and np.isnan(bv)
                            ):
                                changed = True
                        except Exception:
                            changed = True
                    if changed:
                        dl_entry = dl_map.get(col)
                        if dl_entry is not None and pos < len(dl_entry.dataline):
                            try:
                                if lm:
                                    dl_entry.dataline[pos] = pd.NA
                                else:
                                    dl_entry.dataline[pos] = df[col].iloc[pos]
                            except (TypeError, ValueError):
                                try:
                                    col_ser = df[col]
                                    self.datalines[col] = Dataline(
                                        self.asset,
                                        col,
                                        col_ser.to_numpy(),
                                        col_ser.dtype,
                                    )
                                    setattr(self, col, self.datalines[col].dataline)
                                except Exception:
                                    pass
                            base_data[pos] = live_data[pos]
                            base_mask[pos] = live_mask[pos]

    def _capture_index_liveness(self, df_index) -> None:
        """Record O(1) endpoint/dtype fingerprint of a live DatetimeIndex buffer."""
        if isinstance(df_index, pd.DatetimeIndex):
            try:
                i8 = df_index.asi8
                self._index_endpoints_i8 = (int(i8[0]), int(i8[-1])) if len(i8) else None
                self._index_dtype_str = str(df_index.dtype)
                return
            except Exception:
                pass
        self._index_endpoints_i8 = None
        self._index_dtype_str = None

    def _index_buffer_mutated_at_endpoints(self, df_index) -> bool:
        """O(1) check for in-place backing timestamp shifts or dtype drift on ``df_index``."""
        if not isinstance(df_index, pd.DatetimeIndex):
            return False
        expected_dtype = getattr(self, "_index_dtype_str", None)
        if expected_dtype is not None and str(df_index.dtype) != expected_dtype:
            return True
        expected_ep = getattr(self, "_index_endpoints_i8", None)
        if expected_ep is None:
            return False
        try:
            i8 = df_index.asi8
            if len(i8) == 0:
                return True
            return int(i8[0]) != expected_ep[0] or int(i8[-1]) != expected_ep[1]
        except Exception:
            return True

    @staticmethod
    def _dt_to_index_ns(dt, index_tz) -> Optional[int]:
        """Convert *dt* to int64 epoch nanoseconds matching a ``DatetimeIndex`` timezone."""
        try:
            if type(dt) is datetime.datetime and dt.tzinfo is not None and index_tz is not None:
                delta = dt - _EPOCH_UTC
                return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
            if isinstance(dt, pd.Timestamp):
                if dt.tzinfo is None and index_tz is not None:
                    return int(safe_tz_localize(dt, index_tz).value)
                if dt.tzinfo is not None and index_tz is None:
                    return int(dt.tz_localize(None).value)
                return int(dt.value)
            if isinstance(dt, datetime.datetime) and dt.tzinfo is not None and index_tz is not None:
                delta = dt - _EPOCH_UTC
                return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
            ts = pd.Timestamp(dt)
            if ts.tzinfo is None and index_tz is not None:
                ts = safe_tz_localize(ts, index_tz)
            elif ts.tzinfo is not None and index_tz is None:
                ts = ts.tz_localize(None)
            return int(ts.value)
        except Exception:
            return None

    @classmethod
    def _live_index_ns_at(cls, df_index, pos: int) -> Optional[int]:
        """O(1) read of the live nanosecond timestamp at *pos* directly from ``df_index``."""
        if not isinstance(df_index, pd.DatetimeIndex) or pos < 0 or pos >= len(df_index):
            return None
        unit_ns = cls._index_unit_ns(df_index)
        if unit_ns > 0:
            return int(df_index.asi8[pos]) * unit_ns
        try:
            return int(cls._index_as_ns(df_index[pos : pos + 1])[0])
        except Exception:
            return None

    @classmethod
    def _pos_matches_live_index(cls, df_index, pos: int, dt_ns: int) -> bool:
        """O(1) boundary check that *pos* is the live right-search position for *dt_ns*."""
        if not isinstance(df_index, pd.DatetimeIndex):
            return True
        n = len(df_index)
        if pos < -1 or pos >= n:
            return False
        unit_ns = cls._index_unit_ns(df_index)
        if unit_ns > 0:
            live_i8 = df_index.asi8
            if pos >= 0 and int(live_i8[pos]) * unit_ns > dt_ns:
                return False
            if pos + 1 < n and int(live_i8[pos + 1]) * unit_ns <= dt_ns:
                return False
            return True
        if pos >= 0:
            cur_ns = cls._live_index_ns_at(df_index, pos)
            if cur_ns is None or cur_ns > dt_ns:
                return False
        if pos + 1 < n:
            nxt_ns = cls._live_index_ns_at(df_index, pos + 1)
            if nxt_ns is None or nxt_ns <= dt_ns:
                return False
        return True

    def _invalidate_stale_index_cache(self, df_index) -> Optional[np.ndarray]:
        """Refresh nanosecond index cache and drop stale lookup cursors after in-place timestamp mutation."""
        try:
            idx = pd.DatetimeIndex(df_index)
            try:
                idx = idx.as_unit("ns")
            except (AttributeError, TypeError):
                pass
            fresh_ns = idx.asi8
            self._index_values_ns = fresh_ns
            self._index_values_ns_index_ref = df_index
            self._capture_index_liveness(df_index)
        except Exception:
            fresh_ns = None
            self._index_values_ns = None
            self._index_values_ns_index_ref = None
            self._index_endpoints_i8 = None
            self._index_dtype_str = None
        self._iter_count_cursor_ns = None
        self._iter_count_cursor_i = 0
        self._iter_count_last_dt_key = None
        self._last_row_bounds_dt_cache = None
        self._closed_bar_length_cache = None
        self._causal_bar_obs_cache = None
        self._causal_bar_cursor = None
        self._get_bars_slice_cache_key = None
        self._get_bars_slice_cache_df = None
        self._get_bars_slice_cache_refs = None
        self._last_bars_slice_meta = None
        index_tz = getattr(df_index, "tz", None)
        if fresh_ns is not None and index_tz is not None:
            self.iter_index_dict = {}
        else:
            self.iter_index_dict = {
                (ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts): int(pos)
                for pos, ts in enumerate(df_index)
            }
        dl_map = getattr(self, "datalines", None)
        if isinstance(dl_map, dict) and "datetime" in dl_map:
            try:
                dl_map["datetime"] = Dataline(
                    self.asset,
                    "datetime",
                    df_index.to_numpy(),
                    df_index.dtype,
                )
                self.datetime = dl_map["datetime"].dataline
                if isinstance(df_index, pd.DatetimeIndex):
                    idx_live_i8 = df_index.asi8
                    self._idx_dl_baseline = (idx_live_i8, idx_live_i8.copy())
            except Exception:
                pass
        return fresh_ns

    def _ensure_datalines_synced(self) -> bool:
        """Keep `self.datalines`, `_index_values_ns`, and `iter_index_dict` synced with live `self.df`.

        Detects direct `data.df = ...` (e.g. prepending history), reindexing, in-place index
        buffer shifts, or column-block replacement (`data.df["low"] = ...`) in O(blocks) without
        calling full `repair_times_and_fill()`.
        """
        df = getattr(self, "df", None)
        if not isinstance(df, pd.DataFrame):
            return False
        df_index = df.index
        df_len = len(df)
        expected_idx_ref = getattr(self, "_index_values_ns_index_ref", None)
        index_ns = getattr(self, "_index_values_ns", None)
        dl_df_ref = getattr(self, "_datalines_df_ref", None)
        dl_cols_ref = getattr(self, "_datalines_cols_ref", None)
        dl_block_vals = getattr(self, "_datalines_block_vals", None)
        ep_mutated = self._index_buffer_mutated_at_endpoints(df_index)
        if dl_df_ref is None:
            # Stub Data objects constructed without `to_datalines()` only resync on index drift.
            synced = (
                (expected_idx_ref is None or df_index is expected_idx_ref)
                and (index_ns is None or len(index_ns) == df_len)
                and not ep_mutated
            )
        else:
            synced = (
                (dl_df_ref is df)
                and (dl_cols_ref is None or df.columns is dl_cols_ref)
                and (expected_idx_ref is None or df_index is expected_idx_ref)
                and (index_ns is None or len(index_ns) == df_len)
                and not ep_mutated
            )
            if synced and dl_block_vals is not None:
                mgr = getattr(df, "_mgr", None)
                blocks = getattr(mgr, "blocks", None) if mgr is not None else None
                if blocks is None or len(blocks) != len(dl_block_vals):
                    synced = False
                else:
                    for b_i in range(len(blocks)):
                        if blocks[b_i].values is not dl_block_vals[b_i]:
                            synced = False
                            break
        if synced:
            return True

        # If ONLY column blocks/columns changed on the SAME DataFrame & index (e.g. `d.df["ask"] = ...`),
        # selectively rebuild ONLY the replaced/added columns and preserve untouched datalines
        # (including any direct caller overrides on unrelated columns like `last_bid_time`).
        index_same = (
            dl_df_ref is df
            and expected_idx_ref is not None
            and df_index is expected_idx_ref
            and index_ns is not None
            and len(index_ns) == df_len
            and not ep_mutated
        )
        old_bufs = getattr(self, "_datalines_col_bufs", None)
        old_dtypes = getattr(self, "_datalines_col_dtypes", None)
        if index_same and isinstance(old_bufs, dict) and isinstance(old_dtypes, dict) and isinstance(self.datalines, dict):
            self._bars_df = None
            self._bars_df_owner_ref = None
            self._bars_df_index_ref = None
            self._bars_df_cols_ref = None
            self._bars_df_block_vals = None
            self._get_bars_slice_cache_key = None
            self._get_bars_slice_cache_df = None
            self._get_bars_slice_cache_refs = None
            self._last_bars_slice_meta = None

            tz_base = getattr(self, "_tz_dl_baseline", None)
            if not isinstance(tz_base, dict):
                tz_base = {}
                self._tz_dl_baseline = tz_base
            ext_base = getattr(self, "_ext_dl_baseline", None)
            if not isinstance(ext_base, dict):
                ext_base = {}
                self._ext_dl_baseline = ext_base
            live_cols_set = set(df.columns)
            for stale_col in list(self.datalines.keys()):
                if stale_col != "datetime" and stale_col not in live_cols_set:
                    self.datalines.pop(stale_col, None)
                    tz_base.pop(stale_col, None)
                    ext_base.pop(stale_col, None)
                    if stale_col in ("open", "high", "low", "close"):
                        self._ohlc_has_nan = True

            new_bufs = {}
            new_dtypes = {}
            for column in df.columns:
                col_ser = df[column]
                col_arr = col_ser.array
                col_dtype = col_ser.dtype
                if isinstance(col_arr, pd.arrays.DatetimeArray):
                    cur_buf = col_arr._ndarray
                elif _BASE_MASKED_ARRAY_CLS and isinstance(col_arr, _BASE_MASKED_ARRAY_CLS):
                    cur_buf = col_arr
                elif hasattr(col_arr, "_ndarray"):
                    cur_buf = col_arr._ndarray
                else:
                    cur_buf = col_arr
                new_bufs[column] = cur_buf
                new_dtypes[column] = col_dtype

                prev_buf = old_bufs.get(column)
                prev_dtype = old_dtypes.get(column)
                unchanged = False
                if column in self.datalines and prev_buf is not None and prev_dtype == col_dtype:
                    if prev_buf is cur_buf:
                        unchanged = True
                    elif isinstance(prev_buf, np.ndarray) and isinstance(cur_buf, np.ndarray):
                        try:
                            unchanged = bool(np.shares_memory(prev_buf, cur_buf))
                        except Exception:
                            unchanged = False
                if not unchanged:
                    self.datalines[column] = Dataline(
                        self.asset,
                        column,
                        col_ser.to_numpy(),
                        col_dtype,
                    )
                    setattr(self, column, self.datalines[column].dataline)
                    if column in ("open", "high", "low", "close"):
                        self._ohlc_has_nan = True
                    elif column == "volume":
                        self._volume_has_nan = True
                    elif column == "dividend":
                        self._dividend_has_nan = True
                    elif column == "stock_splits":
                        self._stock_splits_has_nan = True
                    if isinstance(col_arr, pd.arrays.DatetimeArray):
                        try:
                            live_i8 = col_arr._ndarray.view("int64")
                            tz_base[column] = (live_i8, live_i8.copy())
                        except Exception:
                            tz_base.pop(column, None)
                        ext_base.pop(column, None)
                    elif _BASE_MASKED_ARRAY_CLS and isinstance(col_arr, _BASE_MASKED_ARRAY_CLS):
                        try:
                            ext_base[column] = (
                                col_arr._data,
                                col_arr._mask,
                                col_arr._data.copy(),
                                col_arr._mask.copy(),
                            )
                        except Exception:
                            ext_base.pop(column, None)
                        tz_base.pop(column, None)
                    else:
                        tz_base.pop(column, None)
                        ext_base.pop(column, None)

            if df.columns is not getattr(self, "_bars_cols_ref", None):
                self._reset_bars_schema_cache(df)
            self._quote_required_cols_present = all(col in self.datalines for col in _DATA_REQUIRED_PRICE_COLS)
            self._quote_missing_cols = [col for col in _DATA_QUOTE_COLS if col not in self.datalines]
            self._datalines_cols_ref = df.columns
            self._datalines_cols_tuple = tuple(df.columns)
            mgr = getattr(df, "_mgr", None)
            blocks = getattr(mgr, "blocks", None) if mgr is not None else None
            self._datalines_block_vals = tuple(b.values for b in blocks) if blocks is not None else None
            self._datalines_col_bufs = new_bufs
            self._datalines_col_dtypes = new_dtypes
            return True

        try:
            idx = pd.DatetimeIndex(df_index)
            try:
                idx = idx.as_unit("ns")
            except (AttributeError, TypeError):
                pass
            self._index_values_ns = idx.asi8
            self._index_values_ns_index_ref = df_index
            self._capture_index_liveness(df_index)
        except Exception:
            self._index_values_ns = None
            self._index_values_ns_index_ref = None
            self._index_endpoints_i8 = None
            self._index_dtype_str = None

        self._data_len = df_len
        self._index_is_unique = bool(getattr(df_index, "is_unique", False))
        try:
            self._has_calendar_padding = bool(
                "bar_is_observed" in df.columns
                and (~df["bar_is_observed"].where(df["bar_is_observed"].notna(), True).astype(bool)).any()
            )
            self._causal_bar_obs_cache = None
            self._causal_bar_cursor = None
            self._source_bar_length_ns = 0
        except Exception:
            self._has_calendar_padding = False
        self._ohlc_has_nan = True
        self._volume_has_nan = True
        self._dividend_has_nan = True
        self._stock_splits_has_nan = True
        self._reset_bars_schema_cache(df)
        self._bars_df = None
        self._bars_df_owner_ref = None
        self._bars_df_index_ref = None
        self._bars_df_cols_ref = None
        self._bars_df_block_vals = None
        self._get_bars_slice_cache_key = None
        self._get_bars_slice_cache_df = None
        self._get_bars_slice_cache_refs = None
        self._last_row_bounds_dt_cache = None
        self._last_bars_slice_meta = None

        try:
            index_tz = getattr(df_index, "tz", None)
        except Exception:
            index_tz = None
        build_iter_dict = (
            self._index_values_ns is None
            or df_len <= _ITER_INDEX_DICT_MAX_ROWS
            or index_tz is None
        )
        if build_iter_dict:
            self.iter_index_dict = {
                (ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts): int(pos)
                for pos, ts in enumerate(df_index)
            }
        else:
            self.iter_index_dict = {}

        self._iter_count_cursor_ns = None
        self._iter_count_cursor_i = 0
        self._iter_count_last_dt_key = None
        self.datalines = {}
        self.to_datalines()
        return True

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

        # Ensure datalines, `_index_values_ns`, and `iter_index_dict` reflect live `self.df`
        # if `self.df` was replaced, prepended, reindexed, shifted in place, or had columns swapped.
        self._ensure_datalines_synced()

        df_index = self.df.index
        is_dt_index = isinstance(df_index, pd.DatetimeIndex)
        dt_ns = self._dt_to_index_ns(dt_key, getattr(df_index, "tz", None)) if is_dt_index else None

        # PERF: repeated calls in the same iteration commonly ask for the same `(data, dt)`.
        # Validate the cached position against live backing timestamps in O(1) before reuse.
        last_dt_key = getattr(self, "_iter_count_last_dt_key", None)
        if last_dt_key == dt_key:
            cursor_i = getattr(self, "_iter_count_cursor_i", None)
            if cursor_i is not None:
                cand_i = int(cursor_i)
                if dt_ns is None or self._pos_matches_live_index(df_index, cand_i, dt_ns):
                    return cand_i
                self._invalidate_stale_index_cache(df_index)

        # Fast-path: exact bar timestamp lookup (validated against live backing timestamps).
        i = self.iter_index_dict.get(dt_key)
        if i is not None:
            cand_i = int(i)
            if dt_ns is None or self._pos_matches_live_index(df_index, cand_i, dt_ns):
                index_ns = getattr(self, "_index_values_ns", None)
                if index_ns is not None:
                    try:
                        # Cursor uses the live index value to stay accurate across resolutions.
                        live_ns = self._live_index_ns_at(df_index, cand_i) if is_dt_index else int(index_ns[cand_i])
                        self._iter_count_cursor_ns = live_ns if live_ns is not None else int(index_ns[cand_i])
                    except Exception:
                        self._iter_count_cursor_ns = None
                self._iter_count_cursor_i = cand_i
                self._iter_count_last_dt_key = dt_key
                return cand_i
            self._invalidate_stale_index_cache(df_index)

        # Fast-path: monotonic cursor (common in backtests where dt advances by 1 bar).
        index_ns = getattr(self, "_index_values_ns", None)
        if index_ns is not None:
            if dt_ns is None:
                try:
                    dt_ns = int(dt_key.timestamp() * 1_000_000_000)
                except Exception:
                    dt_ns = None

            if dt_ns is not None:
                cursor_ns = getattr(self, "_iter_count_cursor_ns", None)
                cursor_i = getattr(self, "_iter_count_cursor_i", None)
                if cursor_ns is not None and cursor_i is not None and cursor_i >= 0 and dt_ns >= int(cursor_ns):
                    i = int(cursor_i)
                    n = len(index_ns)
                    while (i + 1) < n and int(index_ns[i + 1]) <= dt_ns:
                        i += 1
                    if not is_dt_index or self._pos_matches_live_index(df_index, i, dt_ns):
                        self._iter_count_cursor_ns = dt_ns
                        self._iter_count_cursor_i = i
                        self._iter_count_last_dt_key = dt_key
                        return i
                    fresh_ns = self._invalidate_stale_index_cache(df_index)
                    if fresh_ns is not None:
                        index_ns = fresh_ns

                # Fallback: binary search on the integer index (verified against live buffer).
                i = int(np.searchsorted(index_ns, dt_ns, side="right")) - 1
                if is_dt_index and not self._pos_matches_live_index(df_index, i, dt_ns):
                    fresh_ns = self._invalidate_stale_index_cache(df_index)
                    if fresh_ns is not None:
                        index_ns = fresh_ns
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
            self._sync_tz_timestamp_row(iter_count)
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

    def _verified_prefetch_covers(self, dt_key) -> bool:
        """True when a provider adapter explicitly prefetched a complete window covering ``dt_key``.

        Allows genuine exchange quiet gaps on thinly traded symbols (e.g., sparse 1m crypto)
        without relaxing stale-cache rejection on partial or unverified frames.
        """
        window = getattr(self, "_verified_prefetch_window", None)
        if not isinstance(window, tuple) or not window:
            return False
        if len(window) == 2 and not isinstance(window[0], tuple):
            intervals = (window,)
        else:
            intervals = tuple(iv for iv in window if isinstance(iv, tuple) and len(iv) == 2)
        if not intervals:
            return False
        try:
            dt_ts_base = pd.Timestamp(dt_key)
            if pd.isna(dt_ts_base):
                return False
        except Exception:
            return False
        for pf_start, pf_end in intervals:
            if pf_start is None or pf_end is None:
                continue
            try:
                dt_ts = dt_ts_base
                start_ts = pd.Timestamp(pf_start)
                end_ts = pd.Timestamp(pf_end)
                if pd.isna(start_ts) or pd.isna(end_ts):
                    continue
                if dt_ts.tzinfo is not None:
                    start_ts = safe_tz_localize(start_ts, dt_ts.tzinfo) if start_ts.tzinfo is None else start_ts.tz_convert(dt_ts.tzinfo)
                    end_ts = safe_tz_localize(end_ts, dt_ts.tzinfo) if end_ts.tzinfo is None else end_ts.tz_convert(dt_ts.tzinfo)
                elif start_ts.tzinfo is not None or end_ts.tzinfo is not None:
                    tz = start_ts.tzinfo or end_ts.tzinfo
                    dt_ts = safe_tz_localize(dt_ts, tz)
                    start_ts = safe_tz_localize(start_ts, tz) if start_ts.tzinfo is None else start_ts.tz_convert(tz)
                    end_ts = safe_tz_localize(end_ts, tz) if end_ts.tzinfo is None else end_ts.tz_convert(tz)
                if start_ts <= dt_ts <= end_ts:
                    return True
            except Exception:
                continue
        return False

    def _strict_intraday_stale_bar_error(
        self,
        *,
        dt_key,
        iter_count: int,
        length,
        timeshift,
        request_timestep=None,
    ) -> Optional[str]:
        if self._verified_prefetch_covers(dt_key):
            return None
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

            if dt_exceeds_end and not self._verified_prefetch_covers(dt_key):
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
        if iter_count is None or iter_count < 0:
            return None
        self._sync_tz_timestamp_row(iter_count)
        open_dl = self.datalines["open"].dataline
        close_dl = self.datalines["close"].dataline
        if iter_count >= len(open_dl) or iter_count >= len(close_dl):
            return None
        open_price = open_dl[iter_count]
        close_price = close_dl[iter_count]
        # For daily bars, use the completed session's close; using the open can miss drawdowns.
        if self.timestep == "day":
            price = close_price
        else:
            # A bar stamped at its start is still forming until start + length: its close is the
            # future. Use its open (the price at dt) until it has closed.
            state = self._intraday_state_at(iter_count, dt)
            if state is None:
                is_closed = dt > self.datalines["datetime"].dataline[iter_count]
            else:
                is_closed = state == "closed"
            if is_closed:
                price = close_price
            elif self._open_is_fabricated_at(iter_count):
                price = None
            else:
                price = open_price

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
        if iter_count is None or iter_count < 0:
            return {
                "open": None,
                "high": None,
                "low": None,
                "close": None,
                "bid": None,
                "ask": None,
                "last_trade_time": None,
                "last_bid_time": None,
                "last_ask_time": None,
            }
        self._sync_tz_timestamp_row(iter_count)

        def _get_value(column: str):
            if column not in self.datalines:
                return None
            dl = self.datalines[column].dataline
            if iter_count >= len(dl):
                return None
            return dl[iter_count]

        def _get_timestamp(column: str) -> Optional[datetime.datetime]:
            if column not in self.datalines:
                return None
            dl = self.datalines[column].dataline
            if iter_count >= len(dl):
                return None
            raw_value = dl[iter_count]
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
        if self.timestep != "day" and self._intraday_state_at(iter_count, dt) == "forming":
            open_value = snapshot.get("open")
            close_value = snapshot.get("close")
            open_missing = (
                open_value is None
                or pd.isna(open_value)
                or self._open_is_fabricated_at(iter_count)
            )
            if open_missing:
                if _scalar_eq(snapshot.get("bid"), close_value) and _scalar_eq(snapshot.get("ask"), close_value):
                    snapshot["bid"] = None
                    snapshot["ask"] = None
                snapshot["open"] = None
                snapshot["close"] = None
                snapshot["high"] = None
                snapshot["low"] = None
            else:
                if _scalar_eq(snapshot.get("bid"), close_value) and _scalar_eq(snapshot.get("ask"), close_value):
                    snapshot["bid"] = open_value
                    snapshot["ask"] = open_value
                snapshot["close"] = open_value
                snapshot["high"] = open_value
                snapshot["low"] = open_value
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
        if iter_count is None or iter_count < 0:
            quote_dict = {name: None for name in _DATA_QUOTE_FIELDS}
            quote_dict["bar_timestamp"] = None
            quote_dict["bar_timestep"] = getattr(self, "timestep", None)
            if "bar_is_observed" in self.datalines:
                quote_dict["bar_is_observed"] = False
            return quote_dict
        self._sync_tz_timestamp_row(iter_count)

        def _get_value(column: str, round_digits: Optional[int]):
            if column not in self.datalines:
                return None
            dl = self.datalines[column].dataline
            if iter_count >= len(dl):
                return None
            value = dl[iter_count]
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
            open_missing = (
                open_value is None
                or pd.isna(open_value)
                or self._open_is_fabricated_at(iter_count)
            )
            if open_missing:
                if _scalar_eq(quote_dict.get("bid"), close_value) and _scalar_eq(quote_dict.get("ask"), close_value):
                    quote_dict["bid"] = None
                    quote_dict["ask"] = None
                quote_dict["open"] = None
                quote_dict["close"] = None
                quote_dict["high"] = None
                quote_dict["low"] = None
                if "volume" in quote_dict:
                    vol_val = quote_dict.get("volume")
                    if "open" in self.datalines or isinstance(vol_val, (int, float, np.number, Decimal)):
                        quote_dict["volume"] = None
            else:
                if _scalar_eq(quote_dict.get("bid"), close_value) and _scalar_eq(quote_dict.get("ask"), close_value):
                    quote_dict["bid"] = open_value
                    quote_dict["ask"] = open_value
                quote_dict["close"] = open_value
                quote_dict["high"] = open_value
                quote_dict["low"] = open_value
                if "volume" in quote_dict:
                    quote_dict["volume"] = None
        bar_timestamp = self._timestamp_for_iter_count(iter_count)
        quote_dict["bar_timestamp"] = bar_timestamp.to_pydatetime() if bar_timestamp is not None else None
        quote_dict["bar_timestep"] = getattr(self, "timestep", None)
        if "bar_is_observed" in self.datalines:
            obs_dl = self.datalines["bar_is_observed"].dataline
            quote_dict["bar_is_observed"] = bool(obs_dl[iter_count]) if 0 <= iter_count < len(obs_dl) else False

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
            if timeshift >= 0:
                closed_at_dt = self._last_bar_closed_at(iter_count, dt)
                visible_end = self._intraday_visible_end(iter_count, dt, closed_at_dt)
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

        self._ensure_datalines_synced()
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

    def _fresh_index_ns_for_row(self, iter_count) -> Optional[np.ndarray]:
        """Return ``_index_values_ns`` guaranteed consistent with live ``self.df.index`` at
        ``iter_count`` (and ``iter_count + 1``) in O(1), refreshing if mutated in place."""
        df_index = self.df.index
        index_ns = getattr(self, "_index_values_ns", None)
        expected_idx_ref = getattr(self, "_index_values_ns_index_ref", None)
        needs_refresh = (
            index_ns is None
            or (expected_idx_ref is not None and df_index is not expected_idx_ref)
            or len(index_ns) != len(df_index)
        )
        if not needs_refresh and isinstance(df_index, pd.DatetimeIndex) and iter_count is not None:
            try:
                pos = int(iter_count)
                if 0 <= pos < len(df_index):
                    live_cur = self._live_index_ns_at(df_index, pos)
                    if live_cur is not None and live_cur != int(index_ns[pos]):
                        needs_refresh = True
                if not needs_refresh and 0 <= pos + 1 < len(df_index):
                    live_nxt = self._live_index_ns_at(df_index, pos + 1)
                    if live_nxt is not None and live_nxt != int(index_ns[pos + 1]):
                        needs_refresh = True
            except Exception:
                needs_refresh = True
        if needs_refresh:
            return self._invalidate_stale_index_cache(df_index)
        return index_ns

    def _intraday_state_at(self, iter_count, dt):
        df_index = self.df.index
        index_ns = self._fresh_index_ns_for_row(iter_count)
        if index_ns is None:
            return None
        return _intraday_bar_state(
            index_ns,
            iter_count,
            dt,
            timestep=self.timestep,
            index_tz=getattr(df_index, "tz", None),
            cache_owner=self,
        )

    def _last_bar_closed_at(self, iter_count, dt) -> bool:
        return self._intraday_state_at(iter_count, dt) == "closed"

    def _row_slot_closed_at(self, iter_count, dt) -> bool:
        """Return True if the row's own nominal intraday slot `[index[iter_count], index[iter_count] + step)`
        has ended by `dt`. Prevents a calendar-padded row stamped `dt` (copied from an already-closed
        prior bar) from appearing in historical bar slices before its own slot ends."""
        nominal_ns = 60_000_000_000 if self.timestep == "minute" else 3_600_000_000_000 if self.timestep == "hour" else None
        if nominal_ns is None:
            return True
        df_index = self.df.index
        index_ns = self._fresh_index_ns_for_row(iter_count)
        if index_ns is None:
            return False
        if iter_count is None or iter_count < 0 or iter_count >= len(index_ns):
            return False
        index_tz = getattr(df_index, "tz", None)
        try:
            if type(dt) is datetime.datetime and dt.tzinfo is not None and index_tz is not None:
                delta = dt - _EPOCH_UTC
                dt_ns = ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
            elif isinstance(dt, pd.Timestamp):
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
            return False
        return int(index_ns[iter_count]) + nominal_ns <= dt_ns

    def _intraday_visible_end(self, iter_count: int, dt, closed_at_dt: bool) -> int:
        """Exclusive upper row bound for completed intraday bars visible at `dt`."""
        has_padding = bool(getattr(self, "_has_calendar_padding", False))
        if closed_at_dt:
            if not has_padding or self._row_slot_closed_at(iter_count, dt):
                return iter_count + 1
            return iter_count
        visible_end = iter_count
        if has_padding:
            # On a calendar-padded intraday series (e.g. 5m bars padded onto a 1m
            # calendar), exclude the forming source bar AND every forward-filled
            # padding row derived from that same still-forming `bar_timestamp`.
            forming_bt = self._bar_timestamp_ns_at(iter_count)
            if forming_bt is not None:
                while visible_end > 0 and self._bar_timestamp_ns_at(visible_end - 1) == forming_bt:
                    visible_end -= 1
        return visible_end

    @staticmethod
    def _shift_wall_clock(dt, delta: datetime.timedelta):
        """Shift *dt* backward by a wall-clock timedelta cleanly across DST transitions."""
        if not delta:
            return dt
        if isinstance(dt, pd.Timestamp):
            return dt - delta
        try:
            ts = pd.Timestamp(dt) - delta
            return ts.to_pydatetime()
        except Exception:
            return dt - delta

    def _get_bars_row_bounds(self, dt, length=1, timeshift=0):
        if isinstance(timeshift, datetime.timedelta):
            dt = self._shift_wall_clock(dt, timeshift)
            timeshift = 0
        else:
            timeshift = 0 if timeshift == 0 else self._normalize_timeshift_to_rows(timeshift)

        df = self.df
        df_index = df.index
        df_len = len(df_index)
        data_len = getattr(self, "_data_len", None)
        if data_len is None or int(data_len) != df_len:
            data_len = df_len
            self._data_len = int(data_len)
        else:
            data_len = int(data_len)

        idx_ns = getattr(self, "_index_values_ns", None)
        expected_idx_ref = getattr(self, "_index_values_ns_index_ref", None)
        idx_synced = (
            idx_ns is not None
            and (expected_idx_ref is None or df_index is expected_idx_ref)
            and len(idx_ns) == df_len
        )
        if df_len == 0:
            first_k = last_k = None
            live_stamps = None
        elif isinstance(df_index, pd.DatetimeIndex):
            live_stamps = df_index.asi8
            first_k = int(live_stamps[0])
            last_k = int(live_stamps[-1])
        else:
            live_stamps = None
            first_k = df_index[0]
            last_k = df_index[-1]

        native_qty = getattr(self, "_native_timestep_quantity", None)
        native_unit = getattr(self, "_native_timestep_unit", None)
        has_padding = bool(getattr(self, "_has_calendar_padding", False))
        source_bar_len_ns = int(getattr(self, "_source_bar_length_ns", 0) or 0)
        dt_fold = getattr(dt, "fold", 0)
        dt_utcoff = dt.utcoffset() if getattr(dt, "tzinfo", None) is not None else None
        cached_bounds = getattr(self, "_last_row_bounds_dt_cache", None)
        cache_hit = False
        if (
            not has_padding
            and cached_bounds is not None
            and cached_bounds[0] == dt
            and cached_bounds[1] == data_len
            and cached_bounds[2] is (idx_ns if idx_synced else None)
            and cached_bounds[3] == self.timestep
            and cached_bounds[4] == native_qty
            and cached_bounds[5] == native_unit
            and cached_bounds[6] is df
            and cached_bounds[7] is df_index
            and cached_bounds[8] == first_k
            and cached_bounds[9] == last_k
            and len(cached_bounds) == 18
            and cached_bounds[12] == has_padding
            and cached_bounds[13] == source_bar_len_ns
            and cached_bounds[14] == dt_fold
            and cached_bounds[15] == dt_utcoff
        ):
            cand_iter = cached_bounds[10]
            if live_stamps is None:
                cache_hit = True
            else:
                cur_live = int(live_stamps[cand_iter]) if 0 <= cand_iter < df_len else None
                nxt_live = int(live_stamps[cand_iter + 1]) if 0 <= cand_iter + 1 < df_len else None
                if cur_live == cached_bounds[16] and nxt_live == cached_bounds[17]:
                    cache_hit = True
        if cache_hit:
            iter_count, closed_at_dt = cached_bounds[10], cached_bounds[11]
        else:
            iter_count = self.get_iter_count(dt)
            if type(iter_count) is not int:
                try:
                    if pd.isna(iter_count):
                        iter_count = 0
                    else:
                        iter_count = int(iter_count)
                except Exception:
                    iter_count = 0
            closed_at_dt = None if self.timestep == "day" else self._last_bar_closed_at(iter_count, dt)
            if not has_padding:
                cur_live = int(live_stamps[iter_count]) if live_stamps is not None and 0 <= iter_count < df_len else None
                nxt_live = int(live_stamps[iter_count + 1]) if live_stamps is not None and 0 <= iter_count + 1 < df_len else None
                cur_idx_ns = getattr(self, "_index_values_ns", None)
                cur_idx_ref = getattr(self, "_index_values_ns_index_ref", None)
                cur_idx_synced = (
                    cur_idx_ns is not None
                    and (cur_idx_ref is None or df_index is cur_idx_ref)
                    and len(cur_idx_ns) == data_len
                )
                self._last_row_bounds_dt_cache = (
                    dt,
                    data_len,
                    cur_idx_ns if cur_idx_synced else None,
                    self.timestep,
                    native_qty,
                    native_unit,
                    df,
                    df_index,
                    first_k,
                    last_k,
                    iter_count,
                    closed_at_dt,
                    has_padding,
                    source_bar_len_ns,
                    dt_fold,
                    dt_utcoff,
                    cur_live,
                    nxt_live,
                )

        if self.timestep == "day":
            end_row = iter_count + 1 - timeshift
        else:
            visible_end = iter_count
            if timeshift >= 0:
                visible_end = self._intraday_visible_end(iter_count, dt, bool(closed_at_dt))
            end_row = visible_end - timeshift

        if end_row < 0:
            end_row = 0
        elif end_row > data_len:
            end_row = data_len
        start_row = end_row - int(length)
        if start_row < 0:
            start_row = 0
        if start_row > end_row:
            start_row = end_row
        if start_row == end_row and end_row > 0:
            start_row = end_row - 1

        return int(start_row), int(end_row), int(timeshift)

    @staticmethod
    def _build_live_bars_view(df: pd.DataFrame, bars_cols: list) -> Optional[pd.DataFrame]:
        """Build a zero-copy live column-subset view of *df* so in-place cell edits (`df.at[...]`)
        remain visible even when pandas Copy-on-Write is disabled (where `df[cols]` copies blocks)."""
        if not isinstance(df, pd.DataFrame) or not bars_cols:
            return None
        if len(bars_cols) == len(df.columns) and list(df.columns) == list(bars_cols):
            return df
        if not getattr(df.columns, "is_unique", False):
            return None
        mgr = getattr(df, "_mgr", None)
        if mgr is None or type(mgr).__name__ != "BlockManager":
            return None
        try:
            from pandas._libs.internals import BlockPlacement
            from pandas.core.internals.blocks import new_block

            col_to_blk = {}
            for b in mgr.blocks:
                for pos_in_blk, col_loc in enumerate(b.mgr_locs):
                    col_to_blk[int(col_loc)] = (b, pos_in_blk)
            locs = df.columns.get_indexer(bars_cols)
            if any(loc < 0 for loc in locs):
                return None
            new_blocks = []
            for new_pos, old_loc in enumerate(locs):
                entry = col_to_blk.get(int(old_loc))
                if entry is None:
                    return None
                b, pos_in_blk = entry
                vals = b.values
                pl = BlockPlacement(slice(new_pos, new_pos + 1))
                if isinstance(vals, np.ndarray) and vals.ndim == 2:
                    sub = vals[pos_in_blk:pos_in_blk + 1, :]
                    new_blocks.append(new_block(sub, placement=pl, ndim=2))
                elif isinstance(vals, pd.arrays.DatetimeArray) and vals.ndim == 2:
                    sub = pd.arrays.DatetimeArray._simple_new(
                        vals._ndarray[pos_in_blk:pos_in_blk + 1, :],
                        dtype=vals.dtype,
                    )
                    new_blocks.append(new_block(sub, placement=pl, ndim=2))
                elif isinstance(vals, pd.api.extensions.ExtensionArray) and vals.ndim == 1:
                    new_blocks.append(new_block(vals, placement=pl, ndim=2))
                else:
                    return None
            new_axes = [pd.Index(bars_cols, name=df.columns.name), df.index]
            new_mgr = type(mgr)(new_blocks, new_axes, verify_integrity=False)
            view = pd.DataFrame._from_mgr(new_mgr, axes=new_mgr.axes)
            view._attrs = df._attrs
            return view
        except Exception:
            return None

    def _get_bars_source_frame(self):
        df = self.df
        prev_cols_ref = getattr(self, "_bars_cols_ref", None)
        cols_obj = df.columns
        if cols_obj is not prev_cols_ref:
            self._reset_bars_schema_cache(df, mark_dirty=(prev_cols_ref is not None))
        df_source = getattr(self, "_bars_df", None)
        if (
            df_source is not None
            and getattr(self, "_bars_df_owner_ref", None) is df
            and getattr(self, "_bars_df_index_ref", None) is df.index
            and getattr(self, "_bars_df_cols_ref", None) is cols_obj
            and len(df_source) == len(df)
        ):
            cached_bvals = getattr(self, "_bars_df_block_vals", None)
            mgr = getattr(df, "_mgr", None)
            blocks = getattr(mgr, "blocks", None) if mgr is not None else None
            if (
                cached_bvals is not None
                and blocks is not None
                and len(blocks) == len(cached_bvals)
                and all(blocks[i].values is cached_bvals[i] for i in range(len(blocks)))
            ):
                if df_source is not df and getattr(df_source, "_attrs", None) is not getattr(df, "_attrs", None):
                    df_source._attrs = df._attrs
                return df_source

        try:
            bars_cols = getattr(self, "_bars_cols", None)
            if bars_cols and all(c in df.columns for c in bars_cols):
                live_view = self._build_live_bars_view(df, bars_cols)
                if live_view is not None:
                    df_source = live_view
                    self._bars_df = df_source
                    self._bars_df_owner_ref = df
                    self._bars_df_index_ref = df.index
                    self._bars_df_cols_ref = cols_obj
                    mgr = getattr(df, "_mgr", None)
                    blocks = getattr(mgr, "blocks", None) if mgr is not None else None
                    self._bars_df_block_vals = tuple(b.values for b in blocks) if blocks is not None else None
                else:
                    # Non-viewable column dtypes (e.g. nullable ExtensionArrays): slice live on demand
                    # without caching a detached copy that could miss subsequent in-place cell edits.
                    df_source = df[bars_cols]
                    self._bars_df = None
            else:
                df_source = df
        except Exception:
            df_source = df

        return df_source

    @staticmethod
    def _detach_bars_slice(df: pd.DataFrame) -> pd.DataFrame:
        """Return a deep copy of *df* with detached NumPy column buffers, a detached
        index array, and detached column labels so returned ``Bars`` frames never share
        writable memory or expose future backing-store rows via ``.base``."""
        if len(df) == 0:
            idx = df.index
            if isinstance(idx, pd.DatetimeIndex):
                try:
                    raw = np.empty(0, dtype=idx._data._ndarray.dtype)
                    darr = pd.arrays.DatetimeArray._simple_new(raw, dtype=idx._data.dtype, freq=idx._data.freq)
                    new_idx = pd.DatetimeIndex._simple_new(darr, name=idx.name)
                except Exception:
                    new_idx = pd.DatetimeIndex([], tz=idx.tz, name=idx.name)
            elif isinstance(idx, pd.RangeIndex):
                new_idx = pd.RangeIndex(0, name=idx.name)
            else:
                try:
                    new_idx = pd.Index(np.empty(0, dtype=idx.dtype), name=idx.name)
                except Exception:
                    new_idx = idx[:0].copy(deep=True)
            cols = df.columns
            if isinstance(cols, pd.MultiIndex):
                new_cols = cols.copy(deep=True)
            elif isinstance(cols, pd.RangeIndex):
                new_cols = cols
            else:
                new_cols = pd.Index(cols.to_numpy(copy=True), name=cols.name)
            col_data = {}
            for pos_i, c in enumerate(df.columns):
                ser = df.iloc[:, pos_i]
                arr = ser.array
                if isinstance(arr, pd.arrays.DatetimeArray):
                    empty_arr = pd.arrays.DatetimeArray._simple_new(
                        np.empty(0, dtype=arr._ndarray.dtype), dtype=arr.dtype
                    )
                    col_data[pos_i] = pd.Series(empty_arr, index=new_idx, dtype=ser.dtype)
                elif isinstance(ser.dtype, pd.api.extensions.ExtensionDtype):
                    col_data[pos_i] = pd.Series(arr[:0].copy(), index=new_idx, dtype=ser.dtype)
                else:
                    col_data[pos_i] = pd.Series(np.empty(0, dtype=ser.dtype), index=new_idx, dtype=ser.dtype)
            empty_df = pd.DataFrame(col_data, index=new_idx)
            empty_df.columns = new_cols
            src_attrs = getattr(df, "_attrs", None)
            if src_attrs:
                empty_df._attrs = copy.deepcopy(src_attrs)
            return empty_df

        detached = df.copy(deep=True)
        idx = detached.index
        if isinstance(idx, pd.DatetimeIndex):
            try:
                raw = idx._data._ndarray.copy()
                darr = pd.arrays.DatetimeArray._simple_new(raw, dtype=idx._data.dtype, freq=idx._data.freq)
                detached.index = pd.DatetimeIndex._simple_new(darr, name=idx.name)
            except Exception:
                detached.index = pd.DatetimeIndex(idx.to_numpy(copy=True), tz=idx.tz, name=idx.name)
        elif not isinstance(idx, pd.RangeIndex):
            try:
                detached.index = pd.Index(idx.to_numpy(copy=True), name=idx.name)
            except Exception:
                pass
        cols = detached.columns
        if isinstance(cols, pd.MultiIndex):
            detached.columns = cols.copy(deep=True)
        elif not isinstance(cols, pd.RangeIndex):
            try:
                detached.columns = pd.Index(cols.to_numpy(copy=True), name=cols.name)
            except Exception:
                pass
        return detached

    @classmethod
    def _slice_and_detach_bars(cls, df_source: pd.DataFrame, start_row: int, end_row: int) -> pd.DataFrame:
        """Slice ``df_source[start_row:end_row]`` directly into a freshly copied BlockManager
        with detached NumPy buffers, a detached DatetimeIndex, and detached column labels
        (faster than ``_slice().copy()``)."""
        idx = df_source.index
        mgr = getattr(df_source, "_mgr", None)
        n_rows = len(df_source)
        if isinstance(idx, pd.DatetimeIndex) and mgr is not None and type(mgr).__name__ == "BlockManager":
            try:
                blocks = mgr.blocks
                new_blocks = []
                all_fast = True
                for b in blocks:
                    vals = b.values
                    if isinstance(vals, np.ndarray) and vals.ndim == 2 and vals.shape[1] == n_rows:
                        new_blocks.append(b.make_block_same_class(vals[:, start_row:end_row].copy()))
                    elif (
                        isinstance(vals, pd.arrays.DatetimeArray)
                        and vals.ndim == 2
                        and vals.shape[1] == n_rows
                    ):
                        sub_nd = vals._ndarray[:, start_row:end_row].copy()
                        new_blocks.append(
                            b.make_block_same_class(
                                pd.arrays.DatetimeArray._simple_new(sub_nd, dtype=vals.dtype)
                            )
                        )
                    else:
                        all_fast = False
                        break
                if all_fast:
                    idx_nd = idx._data._ndarray[start_row:end_row].copy()
                    new_idx = pd.DatetimeIndex._simple_new(
                        pd.arrays.DatetimeArray._simple_new(idx_nd, dtype=idx._data.dtype, freq=idx._data.freq),
                        name=idx.name,
                    )
                    orig_cols = mgr.axes[0]
                    if isinstance(orig_cols, pd.RangeIndex):
                        new_cols = orig_cols
                    elif isinstance(orig_cols, pd.MultiIndex):
                        new_cols = orig_cols.copy(deep=True)
                    else:
                        new_cols = pd.Index(orig_cols.to_numpy(copy=True), name=orig_cols.name)
                    new_mgr = type(mgr)(new_blocks, [new_cols, new_idx], verify_integrity=False)
                    out = pd.DataFrame._from_mgr(new_mgr, axes=new_mgr.axes)
                    src_attrs = getattr(df_source, "_attrs", None)
                    if src_attrs:
                        out._attrs = copy.deepcopy(src_attrs)
                    return out
            except Exception:
                pass
        return cls._detach_bars_slice(df_source._slice(slice(start_row, end_row)))

    def _get_bars_frame_window(self, dt, length=1, timeshift=0):
        start_row, end_row, normalized_timeshift = self._get_bars_row_bounds(
            dt,
            length=length,
            timeshift=timeshift,
        )
        if end_row <= start_row:
            self._last_window_derived_modified = False
            return None, start_row, end_row, normalized_timeshift
        df_source = self._get_bars_source_frame()
        df = self._slice_and_detach_bars(df_source, start_row, end_row)
        if df is None or df.shape[0] == 0:
            self._last_window_derived_modified = False
            return None, start_row, end_row, normalized_timeshift
        self._last_window_derived_modified = self._sync_derived_columns_on_slice(
            df, df_source, start_row, end_row
        )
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
        self._ensure_datalines_synced()
        start_row, end_row = self._date_range_row_bounds(start_date, end_date)

        df_source = self._get_bars_source_frame() if bars_only else self.df
        if end_row <= start_row:
            return self._detach_bars_slice(df_source._slice(slice(start_row, end_row)))
        df = self._slice_and_detach_bars(df_source, start_row, end_row)
        if df is None or df.empty:
            return df
        self._sync_derived_columns_on_slice(df, df_source, start_row, end_row)
        if df.index.name != "datetime":
            df.index = df.index.rename("datetime")
        return df

    # Bar sizes whose bins line up with every local midnight (time-zone offsets are whole
    # half hours), so a bin's position does not depend on where a request window starts.
    _WINDOW_RESAMPLE_MINUTES = frozenset({2, 3, 5, 6, 10, 15, 30})

    @staticmethod
    def _index_as_ns(index: pd.DatetimeIndex) -> np.ndarray:
        """Return int64 nanoseconds since epoch regardless of index resolution (s/ms/us/ns)."""
        if hasattr(index, "as_unit"):
            try:
                return index.as_unit("ns").asi8
            except Exception:
                pass
        return index.asi8

    @staticmethod
    def _index_unit_ns(index: pd.DatetimeIndex) -> int:
        """Return nanoseconds per native index tick (0 when resolution is unknown)."""
        unit = getattr(index, "unit", None)
        if unit == "ns":
            return 1
        if unit == "us":
            return 1_000
        if unit == "ms":
            return 1_000_000
        if unit == "s":
            return 1_000_000_000
        return 0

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
        if not isinstance(index, pd.DatetimeIndex):
            return None
        index_is_unique = (
            self._index_is_unique
            if index is getattr(self, "_index_values_ns_index_ref", None)
            else bool(index.is_unique)
        )
        if not index_is_unique:
            return None
        if end_row > len(index) or start_row < 0 or start_row >= end_row:
            return None

        def _is_eligible_dtype(dt_obj) -> bool:
            if dt_obj.kind == "f":
                return True
            if isinstance(dt_obj, pd.api.extensions.ExtensionDtype) and dt_obj.kind in ("i", "u"):
                return True
            return False

        if any(column not in source.columns or not _is_eligible_dtype(source[column].dtype) for column in aggregation):
            return None

        agg_cols = tuple(aggregation.keys())
        owner_df = self.df
        has_obs_col = bool("bar_is_observed" in owner_df.columns and len(owner_df) == len(source))
        owner_mgr = getattr(owner_df, "_mgr", None)
        owner_blocks = getattr(owner_mgr, "blocks", None) if owner_mgr is not None else None
        owner_block_vals = tuple(b.values for b in owner_blocks) if owner_blocks is not None else None

        def _col_comparable_slice(frame: pd.DataFrame, col_name: str, lo: int, hi: int) -> np.ndarray:
            ser = frame[col_name]
            dt_obj = ser.dtype
            if isinstance(dt_obj, np.dtype) and dt_obj.kind == "f":
                return ser.to_numpy()[lo:hi]
            if dt_obj.kind in ("i", "u"):
                return ser.iloc[lo:hi].to_numpy(dtype=object, na_value=None)
            return ser.iloc[lo:hi].to_numpy(dtype=np.float64, na_value=np.nan)

        def _col_snapshot(frame: pd.DataFrame, col_name: str) -> np.ndarray:
            ser = frame[col_name]
            if ser.dtype.kind in ("i", "u"):
                return ser.to_numpy(dtype=object, na_value=None, copy=True)
            return ser.to_numpy(dtype=np.float64, na_value=np.nan, copy=True)

        def _index_slice_ns(idx_ref: pd.DatetimeIndex, lo: int, hi: int) -> np.ndarray:
            unit_ns = self._index_unit_ns(idx_ref)
            if unit_ns == 1:
                return idx_ref.asi8[lo:hi]
            if unit_ns > 1:
                return idx_ref.asi8[lo:hi] * unit_ns
            return self._index_as_ns(idx_ref[lo:hi])

        # Key on stable owner_df identity, backing blocks, and index identity/dtype rather than
        # a transient view id(source), and never put `id(self.df["bar_is_observed"])` in the key
        # (CoW allocates temp Series on column lookup).
        key = (quantity, tuple(aggregation.items()), id(owner_df), id(index), str(index.dtype), len(index), has_obs_col)
        cached = getattr(self, "_window_resample_cache", None)
        cache_valid = False
        if cached is not None and cached[0] == key and cached[1] is not None:
            cached_blocks = cached[7]
            cached_col_snaps = cached[8]
            cached_obs_snap = cached[6]
            cached_index_ref = cached[9]
            cached_stamps_ns = cached[10]
            blocks_match = (
                cached_index_ref is index
                and cached_stamps_ns is not None
                and cached_blocks is not None
                and owner_block_vals is not None
                and len(cached_blocks) == len(owner_block_vals)
                and all(cached_blocks[i] is owner_block_vals[i] for i in range(len(cached_blocks)))
            )
            if blocks_match and cached_col_snaps is not None:
                # Guard against in-place mutations to underlying buffers or index timestamps by
                # verifying the requested window slice matches the snapshotted arrays.
                values_match = bool(
                    np.array_equal(_index_slice_ns(index, start_row, end_row), cached_stamps_ns[start_row:end_row])
                )
                if values_match:
                    for col, snap in zip(agg_cols, cached_col_snaps):
                        cur_slice = _col_comparable_slice(source, col, start_row, end_row)
                        if snap.dtype == object:
                            if not np.array_equal(cur_slice, snap[start_row:end_row]):
                                values_match = False
                                break
                        elif not np.array_equal(cur_slice, snap[start_row:end_row], equal_nan=True):
                            values_match = False
                            break
                if values_match and cached_obs_snap is not None and has_obs_col:
                    obs_ser_cur = owner_df["bar_is_observed"]
                    if isinstance(obs_ser_cur.dtype, np.dtype) and obs_ser_cur.dtype == bool:
                        cur_obs_arr = obs_ser_cur.to_numpy()[start_row:end_row]
                    else:
                        cur_obs_slice = obs_ser_cur.iloc[start_row:end_row]
                        cur_obs_arr = cur_obs_slice.where(cur_obs_slice.notna(), True).astype(bool).to_numpy()
                    values_match = bool(np.array_equal(cur_obs_arr, cached_obs_snap[start_row:end_row]))
                cache_valid = values_match
        if not cache_valid:
            if not index.is_monotonic_increasing:
                self._window_resample_cache = (key, None, None, None, None, None, None, None, None, None, None)
                return None
            freq_ns = quantity * 60 * 1_000_000_000
            stamps = self._index_as_ns(index).copy()
            labels = stamps - (stamps % freq_ns)
            obs_mask_all = None
            if has_obs_col:
                obs_ser = owner_df["bar_is_observed"]
                obs_mask_all = obs_ser.where(obs_ser.notna(), True).astype(bool).to_numpy(copy=True)
                if obs_mask_all.all():
                    resample_src = source[list(aggregation)]
                else:
                    resample_src = source.iloc[np.flatnonzero(obs_mask_all)][list(aggregation)]
            else:
                resample_src = source[list(aggregation)]
            if resample_src.empty:
                self._window_resample_cache = (key, None, None, None, None, None, None, None, None, None, None)
                return None
            whole = resample_src.resample(f"{quantity}min", label="left", closed="left").agg(aggregation)
            # PERF: the window's dropna ran on every call (about half of this method's time).
            # Keep the bins without a missing value once, with their positions in ``whole``; a
            # window that starts on a bin boundary is then a copied slice of them (same rows).
            valid = whole[list(aggregation)].notna().all(axis=1).to_numpy()
            clean = whole[list(aggregation)][valid]
            col_snaps = tuple(_col_snapshot(source, col) for col in agg_cols)
            cached = (
                key,
                labels,
                whole,
                self._index_as_ns(whole.index),
                clean,
                np.flatnonzero(valid),
                obs_mask_all,
                owner_block_vals,
                col_snaps,
                index,
                stamps,
            )
            self._window_resample_cache = cached
        _, labels, whole, whole_stamps, clean, clean_positions, obs_mask_all, _, _, _, _ = cached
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
        ends_inside_bin = end_row < len(labels) and labels[end_row] == last_label
        if starts_inside_bin or ends_inside_bin:
            if first_label == last_label:
                sub_df = df
                if obs_mask_all is not None:
                    sub_obs = obs_mask_all[start_row:end_row]
                    sub_df = sub_df.iloc[np.flatnonzero(sub_obs)]
                out = (
                    sub_df[list(aggregation)].resample(f"{quantity}min", label="left", closed="left").agg(aggregation)
                    if not sub_df.empty
                    else whole.iloc[0:0][list(aggregation)]
                )
            else:
                parts = []
                body_lo = first_pos
                body_hi = last_pos + 1
                if starts_inside_bin:
                    in_first = int(np.searchsorted(labels[start_row:end_row], first_label, side="right"))
                    head_df = df.iloc[:in_first]
                    if obs_mask_all is not None:
                        head_obs = obs_mask_all[start_row : start_row + in_first]
                        head_df = head_df.iloc[np.flatnonzero(head_obs)]
                    if not head_df.empty:
                        parts.append(
                            head_df[list(aggregation)].resample(f"{quantity}min", label="left", closed="left").agg(aggregation)
                        )
                    body_lo = first_pos + 1
                if ends_inside_bin:
                    body_hi = last_pos
                if body_lo < body_hi:
                    parts.append(whole.iloc[body_lo:body_hi][list(aggregation)])
                if ends_inside_bin:
                    tail_rel = int(np.searchsorted(labels[start_row:end_row], last_label, side="left"))
                    tail_df = df.iloc[tail_rel:]
                    if obs_mask_all is not None:
                        tail_obs = obs_mask_all[start_row + tail_rel : end_row]
                        tail_df = tail_df.iloc[np.flatnonzero(tail_obs)]
                    if not tail_df.empty:
                        parts.append(
                            tail_df[list(aggregation)].resample(f"{quantity}min", label="left", closed="left").agg(aggregation)
                        )
                out = pd.concat(parts) if parts else whole.iloc[0:0][list(aggregation)]
        else:
            lo = int(np.searchsorted(clean_positions, first_pos, side="left"))
            hi = int(np.searchsorted(clean_positions, last_pos, side="right"))
            if hi - lo == last_pos - first_pos + 1:
                # Nothing to drop: detach values, index, and column arrays while keeping index frequency.
                return self._detach_bars_slice(whole.iloc[first_pos:last_pos + 1][list(aggregation)])
            return self._detach_bars_slice(clean.iloc[lo:hi])
        out = out[list(aggregation)]
        return self._detach_bars_slice(out.dropna())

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
        elif isinstance(timeshift, datetime.timedelta):
            # Public API defines timedelta timeshift as a wall-clock shift; apply one shifted
            # clock consistently to row selection and candle completion cutoffs across all
            # strides and missing-bar gaps.
            dt = self._shift_wall_clock(dt, timeshift)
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
            and not getattr(self, "_has_calendar_padding", False)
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
            _mgr_mm = getattr(self.df, "_mgr", None)
            _blocks_mm = getattr(_mgr_mm, "blocks", None) if _mgr_mm is not None else None
            _bvals_mm = tuple(b.values for b in _blocks_mm) if _blocks_mm is not None else None
            _blocks_sig_mm = tuple(id(v) for v in _bvals_mm) if _bvals_mm is not None else None
            cache_key = (
                "native_multi_minute",
                int(quantity),
                int(num_periods),
                int(timeshift or 0),
                int(start_row),
                int(end_row),
                id(self.df),
                id(self.df.index),
                id(self.df.columns),
                len(self.df),
                _blocks_sig_mm,
                native_qty,
                native_unit,
            )
            cached_key = getattr(self, "_get_bars_slice_cache_key", None)
            cached_refs = getattr(self, "_get_bars_slice_cache_refs", None)
            refs_match = (
                cached_refs is not None
                and cached_refs[0] is self.df
                and cached_refs[1] is self.df.index
                and cached_refs[2] is self.df.columns
                and (
                    (cached_refs[3] is None and _bvals_mm is None)
                    or (
                        cached_refs[3] is not None
                        and _bvals_mm is not None
                        and len(cached_refs[3]) == len(_bvals_mm)
                        and all(cached_refs[3][bi] is _bvals_mm[bi] for bi in range(len(_bvals_mm)))
                    )
                )
            )
            if (
                cached_key == cache_key
                and refs_match
                and not getattr(self, "_get_bars_slice_cache_modified", False)
            ):
                cached_df = getattr(self, "_get_bars_slice_cache_df", None)
                if cached_df is not None and cached_df.shape[0] != 0:
                    # `df` is already a fresh detached slice from live `df_source`; return it
                    # directly so callers never share writable buffers or stale cached data.
                    self._get_bars_slice_cache_df = df
                    self._last_bars_slice_meta = (
                        None
                        if getattr(self, "_last_window_derived_modified", False)
                        else (df, self._get_bars_source_frame(), start_row, end_row)
                    )
                    return df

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
            dropped_ohlc = False
            if required and getattr(self, "_ohlc_has_nan", True):
                df = df.dropna(subset=required)
                dropped_ohlc = True

            modified_mm = bool(needs_copy or dropped_ohlc)
            if modified_mm:
                df = self._detach_bars_slice(df)
            self._get_bars_slice_cache_key = cache_key
            self._get_bars_slice_cache_refs = (self.df, self.df.index, self.df.columns, _bvals_mm)
            self._get_bars_slice_cache_df = self._detach_bars_slice(df) if modified_mm else df
            self._get_bars_slice_cache_modified = modified_mm
            self._last_bars_slice_meta = (
                (df, self._get_bars_source_frame(), start_row, end_row)
                if (not modified_mm and not getattr(self, "_last_window_derived_modified", False))
                else None
            )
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
            _mgr_n1 = getattr(self.df, "_mgr", None)
            _blocks_n1 = getattr(_mgr_n1, "blocks", None) if _mgr_n1 is not None else None
            _bvals_n1 = tuple(b.values for b in _blocks_n1) if _blocks_n1 is not None else None
            _blocks_sig_n1 = tuple(id(v) for v in _bvals_n1) if _bvals_n1 is not None else None
            cache_key = (
                "native_1",
                str(timestep),
                int(length),
                int(timeshift or 0),
                int(start_row),
                int(end_row),
                id(self.df),
                id(self.df.index),
                id(self.df.columns),
                len(self.df),
                _blocks_sig_n1,
                getattr(self, "_native_timestep_quantity", None),
                getattr(self, "_native_timestep_unit", None),
            )
            cached_key = getattr(self, "_get_bars_slice_cache_key", None)
            cached_refs = getattr(self, "_get_bars_slice_cache_refs", None)
            refs_match = (
                cached_refs is not None
                and cached_refs[0] is self.df
                and cached_refs[1] is self.df.index
                and cached_refs[2] is self.df.columns
                and (
                    (cached_refs[3] is None and _bvals_n1 is None)
                    or (
                        cached_refs[3] is not None
                        and _bvals_n1 is not None
                        and len(cached_refs[3]) == len(_bvals_n1)
                        and all(cached_refs[3][bi] is _bvals_n1[bi] for bi in range(len(_bvals_n1)))
                    )
                )
            )
            if (
                cached_key == cache_key
                and refs_match
                and not getattr(self, "_get_bars_slice_cache_modified", False)
            ):
                cached_df = getattr(self, "_get_bars_slice_cache_df", None)
                if cached_df is not None and cached_df.shape[0] != 0:
                    # `df` is already a fresh detached slice from live `df_source`; return it
                    # directly so callers never share writable buffers or stale cached data.
                    self._get_bars_slice_cache_df = df
                    self._last_bars_slice_meta = (
                        None
                        if getattr(self, "_last_window_derived_modified", False)
                        else (df, self._get_bars_source_frame(), start_row, end_row)
                    )
                    return df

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
            dropped_ohlc = False
            if required and getattr(self, "_ohlc_has_nan", True):
                df = df.dropna(subset=required)
                dropped_ohlc = True

            modified_n1 = bool(needs_copy or dropped_ohlc)
            if modified_n1:
                df = self._detach_bars_slice(df)
            self._get_bars_slice_cache_key = cache_key
            self._get_bars_slice_cache_refs = (self.df, self.df.index, self.df.columns, _bvals_n1)
            self._get_bars_slice_cache_df = self._detach_bars_slice(df) if modified_n1 else df
            self._get_bars_slice_cache_modified = modified_n1
            self._last_bars_slice_meta = (
                (df, self._get_bars_source_frame(), start_row, end_row)
                if (not modified_n1 and not getattr(self, "_last_window_derived_modified", False))
                else None
            )
            return df

        bucket_rows = 0
        bucket_freq = None
        if timestep == "day" and self.timestep == "minute":
            # Pull enough base minutes for all requested multi-day periods.
            length = length * 1440 * int(quantity)
            unit = "D"
            strict_request_timestep = None
            bucket_rows = 1440 * int(quantity)
            bucket_freq = f"{int(quantity)}D"

        elif timestep == "day" and self.timestep == "hour":
            # Pull enough base hours for all requested multi-day periods.
            length = length * 24 * int(quantity)
            unit = "D"
            strict_request_timestep = None
            bucket_rows = 24 * int(quantity)
            bucket_freq = f"{int(quantity)}D"

        elif timestep == 'day' and self.timestep == 'day':
            length = length * int(quantity)
            unit = "D"
            strict_request_timestep = None
            if int(quantity) > 1:
                bucket_rows = int(quantity)
                bucket_freq = f"{int(quantity)}D"

        elif timestep == "hour" and self.timestep == "minute":
            # Convert requested hours to minutes to pull enough base data for resample.
            length = length * 60 * quantity
            unit = "h"
            strict_request_timestep = f"{int(quantity)}{timestep}"
            bucket_rows = 60 * int(quantity)
            bucket_freq = f"{int(quantity)}h"

        elif timestep == "hour" and self.timestep == "hour":
            unit = "h"
            length = length * quantity
            strict_request_timestep = f"{int(quantity)}{timestep}" if int(quantity) > 1 else None
            if int(quantity) > 1:
                bucket_rows = int(quantity)
                bucket_freq = f"{int(quantity)}h"

        else:
            unit = "min"  # Guaranteed to be minute timestep at this point
            length = length * quantity
            strict_request_timestep = f"{int(quantity)}{timestep}" if int(quantity) > 1 else None
            if int(quantity) > 1:
                bucket_rows = int(quantity)
                bucket_freq = f"{int(quantity)}min"

        self._validate_bars_request(
            dt,
            length=length,
            timestep=timestep,
            timeshift=timeshift,
            _strict_request_timestep=strict_request_timestep,
        )
        full_source_ref = self._get_bars_source_frame()
        day_label_tz = (
            getattr(self, "_day_label_timezone", None)
            if (timestep == "day" and self.timestep == "day")
            else None
        )
        full_feed_origin = None
        if isinstance(full_source_ref.index, pd.DatetimeIndex) and len(full_source_ref.index) > 0:
            if day_label_tz is not None and full_source_ref.index.tz is not None:
                full_feed_origin = full_source_ref.index[0].tz_convert(day_label_tz).normalize()
            else:
                full_feed_origin = full_source_ref.index[0].normalize()

        def _align_bucket_start(row_idx: int, idx_ref: pd.Index) -> int:
            if (
                row_idx > 0
                and bucket_freq is not None
                and isinstance(idx_ref, pd.DatetimeIndex)
                and len(idx_ref) > row_idx
                and idx_ref.is_monotonic_increasing
            ):
                try:
                    if unit in {"min", "h"} and full_feed_origin is not None:
                        step_ns = int(quantity) * (60 if unit == "min" else 3600) * 1_000_000_000
                        stamps = self._index_as_ns(idx_ref)
                        origin_ns = int(full_feed_origin.value)
                        row_ns = int(stamps[row_idx])
                        target_ns = origin_ns + ((row_ns - origin_ns) // step_ns) * step_ns
                        aligned = int(np.searchsorted(stamps, target_ns, side="left"))
                    elif unit == "D" and full_feed_origin is not None:
                        row_ts = idx_ref[row_idx]
                        if day_label_tz is not None and row_ts.tzinfo is not None:
                            row_cal = row_ts.tz_convert(day_label_tz)
                        else:
                            row_cal = row_ts
                        day_delta = (row_cal.date() - full_feed_origin.date()).days
                        bucket_days = (day_delta // int(quantity)) * int(quantity)
                        first_bucket = full_feed_origin + pd.DateOffset(days=bucket_days)
                        if idx_ref.tz is not None and first_bucket.tzinfo is not None:
                            first_bucket = first_bucket.tz_convert(idx_ref.tz)
                        aligned = int(idx_ref.searchsorted(first_bucket, side="left"))
                    else:
                        first_bucket = safe_tz_floor(idx_ref[row_idx], bucket_freq)
                        aligned = int(idx_ref.searchsorted(first_bucket, side="left"))
                    if 0 <= aligned < row_idx:
                        return aligned
                except Exception:
                    pass
            return row_idx

        df_source = None
        if bucket_rows > 1 and bucket_freq is not None:
            # Pull one extra target bucket so an incomplete trailing bucket never starves
            # the requested completed-bar count, then align start_row back to a full target
            # bucket boundary so the earliest returned candle is never truncated mid-bucket.
            start_row, end_row, norm_timeshift = self._get_bars_row_bounds(
                dt,
                length=int(length) + int(bucket_rows),
                timeshift=timeshift,
            )
            if end_row <= start_row:
                return None
            df_source = full_source_ref
            start_row = _align_bucket_start(start_row, df_source.index)
            df = self._slice_and_detach_bars(df_source, start_row, end_row)
            if df is None or df.shape[0] == 0:
                return None
            self._sync_derived_columns_on_slice(df, df_source, start_row, end_row)
        else:
            df, start_row, end_row, norm_timeshift = self._get_bars_frame_window(dt, length=length, timeshift=timeshift)
            if df is None:
                return None

        if "dividend" in df.columns:
            agg_column_map["dividend"] = "sum"
        if "stock_splits" in df.columns:
            agg_column_map["stock_splits"] = "max"
        raw_end_before_filter = df.index.max() if not df.empty else None
        has_obs_col = bool("bar_is_observed" in self.df.columns)
        resample_origin = full_feed_origin if full_feed_origin is not None else "start_day"

        def _clock_cutoff_for_index(idx_ref: pd.Index) -> Optional[pd.Timestamp]:
            if dt is None:
                return None
            cutoff = pd.Timestamp(dt)
            idx_tz = getattr(idx_ref, "tz", None)
            if idx_tz is not None:
                if cutoff.tzinfo is None:
                    cutoff = cutoff.tz_localize(idx_tz)
                else:
                    cutoff = cutoff.tz_convert(idx_tz)
            elif cutoff.tzinfo is not None:
                cutoff = cutoff.tz_localize(None)
            return cutoff

        def _next_observed_timestamp_at_or_after(pos: int, target_tz) -> Optional[pd.Timestamp]:
            src_idx = full_source_ref.index
            n_src = len(src_idx)
            if pos >= n_src or not isinstance(src_idx, pd.DatetimeIndex):
                return None
            idx_hit = pos
            if has_obs_col and len(self.df) == n_src:
                obs_col = self.df["bar_is_observed"]
                while idx_hit < n_src:
                    val = obs_col.iloc[idx_hit]
                    if pd.isna(val) or bool(val):
                        break
                    idx_hit += 1
                if idx_hit >= n_src:
                    return None
            ts = src_idx[idx_hit]
            if pd.isna(ts):
                return None
            if target_tz is not None:
                ts = ts.tz_localize(target_tz) if ts.tzinfo is None else ts.tz_convert(target_tz)
            elif ts.tzinfo is not None:
                ts = ts.tz_localize(None)
            return ts

        def _resample_window_slice(cur_df: pd.DataFrame, cur_start: int, cur_end: int) -> pd.DataFrame:
            # Calendar-padded or retracted rows exist solely for valuation alignment; never let
            # carried-forward OHLC prices or volume from unobserved rows enter resampled candles
            # or fabricate wholly missing buckets.
            cur_for_resample = cur_df
            if has_obs_col:
                try:
                    obs_slice = self.df["bar_is_observed"].iloc[cur_start:cur_end]
                    if len(obs_slice) == len(cur_df):
                        obs_mask = obs_slice.where(obs_slice.notna(), True).astype(bool).to_numpy()
                        if not obs_mask.all():
                            cur_for_resample = cur_df.iloc[np.flatnonzero(obs_mask)]
                except Exception:
                    pass

            # Native daily multi-day resamples (e.g. 2day/3day on UTC daily rows): operate in
            # the source calendar timezone and exclude any unclosed source daily bar BEFORE
            # resampling so unclosed future highs never leak across calendar boundaries.
            if timestep == "day" and self.timestep == "day" and int(quantity) > 1 and not cur_for_resample.empty:
                work_df = cur_for_resample
                if day_label_tz is not None and getattr(work_df.index, "tz", None) is not None:
                    work_df = work_df.tz_convert(day_label_tz)
                day_cutoff = _clock_cutoff_for_index(work_df.index)
                if norm_timeshift == 0:
                    src_day_end = day_cutoff
                elif raw_end_before_filter is not None and not pd.isna(raw_end_before_filter):
                    rb = raw_end_before_filter
                    if day_label_tz is not None and rb.tzinfo is not None:
                        rb = rb.tz_convert(day_label_tz)
                    src_day_end = rb + pd.DateOffset(days=1)
                else:
                    src_day_end = day_cutoff
                if src_day_end is not None:
                    work_df = work_df[(work_df.index + pd.DateOffset(days=1)) <= src_day_end]
                if work_df.empty:
                    return work_df[[c for c in agg_column_map if c in work_df.columns]].copy()
                res = resample_ohlcv(
                    work_df,
                    f"{quantity}D",
                    aggregation=agg_column_map,
                    dropna="any",
                    sort=False,
                    origin=resample_origin,
                )
                if not res.empty and src_day_end is not None:
                    res = res[(res.index + pd.DateOffset(days=int(quantity))) <= src_day_end]
                return res

            res = None
            if unit == "min" and self.timestep == "minute":
                res = self._resample_minute_window(cur_df, cur_start, cur_end, int(quantity), agg_column_map)
            if res is None:
                if cur_for_resample.empty:
                    res = cur_for_resample[[c for c in agg_column_map if c in cur_for_resample.columns]].copy()
                else:
                    # Anchor intraday and daily resamples consistently to the full feed origin
                    # so changing lookback counts across DST never shifts the bar grid.
                    res = resample_ohlcv(
                        cur_for_resample,
                        f"{quantity}{unit}",
                        aggregation=agg_column_map,
                        dropna="any",
                        sort=False,
                        origin=resample_origin,
                    )
            cutoff_ts = _clock_cutoff_for_index(res.index) if not res.empty else None
            causal_src_ns = 0
            if self.timestep in {"minute", "hour"} and timestep in {"minute", "hour", "day"} and not res.empty:
                causal_src_ns = self._causal_bar_length_ns_at(dt)
            if timestep in {"minute", "hour"} and self.timestep in {"minute", "hour"}:
                nominal_delta = (
                    datetime.timedelta(minutes=1) if self.timestep == "minute" else datetime.timedelta(hours=1)
                )
                src_ns = (
                    causal_src_ns
                    if causal_src_ns > 0
                    else (60_000_000_000 if self.timestep == "minute" else 3_600_000_000_000)
                )
                horizon_delta = (
                    pd.Timedelta(src_ns, unit="ns")
                    if not getattr(self, "_has_calendar_padding", False)
                    else nominal_delta
                )
                request_delta = (
                    datetime.timedelta(minutes=int(quantity))
                    if timestep == "minute"
                    else datetime.timedelta(hours=int(quantity))
                )
                if request_delta > nominal_delta and not res.empty:
                    # Judge interval completion against the simulation clock so unpadded series
                    # missing the final base bar of a completed window still return that closed
                    # candle, while withholding any aggregate that can still acquire a straddling
                    # unfinished constituent bar (e.g. offset multi-minute or half-hour-stamped
                    # hourly bars) and capping strict live-edge feeds at the feed horizon.
                    if norm_timeshift == 0:
                        effective_end = cutoff_ts
                        if (
                            effective_end is not None
                            and getattr(self, "strict_end_check", False)
                            and len(full_source_ref.index) > 0
                        ):
                            feed_end = full_source_ref.index[-1]
                            if not pd.isna(feed_end):
                                feed_horizon = feed_end + horizon_delta
                                if effective_end > feed_horizon:
                                    effective_end = feed_horizon
                    elif raw_end_before_filter is not None and not pd.isna(raw_end_before_filter):
                        effective_end = raw_end_before_filter + horizon_delta
                        if cutoff_ts is not None and norm_timeshift > 0 and effective_end > cutoff_ts:
                            effective_end = cutoff_ts
                    else:
                        effective_end = cutoff_ts
                    if effective_end is not None:
                        bucket_ends = res.index + pd.Timedelta(request_delta)
                        valid_mask = bucket_ends <= effective_end
                        # Withhold any bucket into which the next still-forming observed source
                        # bar falls (`next_obs_ts < bucket_end`).
                        next_obs_ts = _next_observed_timestamp_at_or_after(cur_end, getattr(res.index, "tz", None))
                        if next_obs_ts is not None and next_obs_ts < effective_end:
                            valid_mask = valid_mask & (bucket_ends <= next_obs_ts)
                        # Also guard against offset/straddling source schedules (even on truncated
                        # feeds before the straddling bar arrives): use the same causal source
                        # duration as visibility to compute the close instant of the latest grid
                        # bar starting strictly inside `[bucket_start, bucket_end)`.
                        if src_ns > 0 and not cur_for_resample.empty:
                            cur_ns_arr = self._index_as_ns(cur_for_resample.index)
                            grid_phase_ns = int(cur_ns_arr[-1]) % src_ns
                            b_end_ns = self._index_as_ns(bucket_ends)
                            eff_end_ns = int(effective_end.as_unit("ns").value) if hasattr(effective_end, "as_unit") else int(effective_end.value)
                            last_grid_start_ns = (b_end_ns - 1) - (((b_end_ns - 1) - grid_phase_ns) % src_ns)
                            valid_mask = valid_mask & ((last_grid_start_ns + src_ns) <= eff_end_ns)
                        res = res[valid_mask]
            # Remove partial daily or multi-day candles using true local calendar boundaries
            # (DST fall-back/spring-forward safe) and the target period length.
            if timestep == "day" and self.timestep in {"minute", "hour"} and not res.empty:
                day_src_ns = (
                    causal_src_ns
                    if causal_src_ns > 0
                    else (3_600_000_000_000 if self.timestep == "hour" else 60_000_000_000)
                )
                day_horizon_delta = (
                    pd.Timedelta(day_src_ns, unit="ns")
                    if not getattr(self, "_has_calendar_padding", False)
                    else (datetime.timedelta(hours=1) if self.timestep == "hour" else datetime.timedelta(minutes=1))
                )
                if norm_timeshift == 0:
                    effective_day_end = cutoff_ts
                elif raw_end_before_filter is not None and not pd.isna(raw_end_before_filter):
                    effective_day_end = raw_end_before_filter + day_horizon_delta
                else:
                    effective_day_end = cutoff_ts
                if effective_day_end is not None:
                    day_ends = res.index + pd.DateOffset(days=int(quantity))
                    day_valid = day_ends <= effective_day_end
                    next_obs_day = _next_observed_timestamp_at_or_after(cur_end, getattr(res.index, "tz", None))
                    if next_obs_day is not None and next_obs_day < effective_day_end:
                        day_valid = day_valid & (day_ends <= next_obs_day)
                    if day_src_ns > 0 and not cur_for_resample.empty:
                        cur_ns_arr = self._index_as_ns(cur_for_resample.index)
                        grid_phase_ns = int(cur_ns_arr[-1]) % day_src_ns
                        d_end_ns = self._index_as_ns(day_ends)
                        eff_day_ns = int(effective_day_end.as_unit("ns").value) if hasattr(effective_day_end, "as_unit") else int(effective_day_end.value)
                        last_grid_start_ns = (d_end_ns - 1) - (((d_end_ns - 1) - grid_phase_ns) % day_src_ns)
                        day_valid = day_valid & ((last_grid_start_ns + day_src_ns) <= eff_day_ns)
                    res = res[day_valid]
            return res

        df_result = _resample_window_slice(df, start_row, end_row)

        # When missing buckets or calendar padding span multiple wholly empty target buckets,
        # extend the lookback window backward until the requested number of real observed
        # candles is gathered or source history is exhausted.
        if (
            bucket_rows > 1
            and bucket_freq is not None
            and len(df_result) < int(num_periods)
            and start_row > 0
        ):
            if df_source is None:
                df_source = full_source_ref
            expand_step = max(int(bucket_rows) * max(1, int(num_periods) - len(df_result)), int(bucket_rows))
            cur_start = start_row
            while len(df_result) < int(num_periods) and cur_start > 0:
                next_start = max(0, cur_start - expand_step)
                next_start = _align_bucket_start(next_start, df_source.index)
                if next_start >= cur_start:
                    next_start = max(0, cur_start - int(bucket_rows))
                cur_start = next_start
                cur_df = self._slice_and_detach_bars(df_source, cur_start, end_row)
                if cur_df is None or cur_df.shape[0] == 0:
                    break
                self._sync_derived_columns_on_slice(cur_df, df_source, cur_start, end_row)
                df_result = _resample_window_slice(cur_df, cur_start, end_row)
                expand_step = max(expand_step * 2, int(bucket_rows))

        # The original df_result may include more rows when timestep is day and self.timestep is minute.
        # In this case, we only want to return the last n rows, detached from any larger resampled buffer.
        df_result = df_result.tail(n=int(num_periods))

        return self._detach_bars_slice(df_result)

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

        if "bar_is_observed" in self.df.columns:
            try:
                sr_bd, er_bd = self._date_range_row_bounds(start_date, end_date)
                obs_bd = self.df["bar_is_observed"].iloc[sr_bd:er_bd]
                if len(obs_bd) == len(df):
                    obs_mask_bd = obs_bd.where(obs_bd.notna(), True).astype(bool).to_numpy()
                    if not obs_mask_bd.all():
                        df = df.iloc[np.flatnonzero(obs_mask_bd)]
            except Exception:
                pass
        if df.empty:
            return self._detach_bars_slice(df[[c for c in agg if c in df.columns]].copy())

        unit_code = "min" if timestep == "minute" else "h" if timestep == "hour" else "D"
        label_timezone = getattr(self, "_day_label_timezone", None)
        if timestep == "day" and self.timestep == "day" and label_timezone is not None:
            # Daily aggregation must use the same source-calendar labels as
            # range selection. Flooring converted evening timestamps in the
            # storage timezone would move each returned session back one day.
            df = df.tz_convert(label_timezone)
        df_result = resample_ohlcv(df, f"{int(quantity)}{unit_code}", aggregation=agg, dropna="any", sort=False)
        return self._detach_bars_slice(df_result)
