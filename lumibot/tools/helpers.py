from __future__ import annotations
import hashlib
from lumibot.tools.shared_market_calendars import get_market_calendar
import os
import re
import sys
import time
import weakref
from functools import lru_cache
from decimal import Decimal, ROUND_HALF_EVEN
from fractions import Fraction
from math import gcd, lcm

import pytz
import datetime as dt

import pandas as pd
import pandas_market_calendars as mcal
from pandas_market_calendars.market_calendar import MarketCalendar
from termcolor import colored

from ..constants import LUMIBOT_DEFAULT_PYTZ, LUMIBOT_DEFAULT_TIMEZONE


def get_multileg_quantity_units(quantities):
    """Return package count and relatively prime ratios preserving every leg.

    Quantities are absolute requested units, not already reduced leg ratios.
    Decimal/fractional quantities remain exact; venue-specific restrictions
    belong to the broker adapter rather than this arithmetic helper.
    """
    values = [Decimal(str(quantity)).copy_abs() for quantity in quantities]
    if not values or any(not value.is_finite() or value <= 0 for value in values):
        raise ValueError("Multi-leg quantities must be finite and nonzero.")
    fractions = [Fraction(value) for value in values]
    denominator = lcm(*(value.denominator for value in fractions))
    integers = [value.numerator * (denominator // value.denominator) for value in fractions]
    common = gcd(*integers)
    return Decimal(common) / Decimal(denominator), [value // common for value in integers]

# ============================================================================
# PERFORMANCE CACHES - Critical for backtesting performance
# ============================================================================
# Trading calendar cache.
#
# NOTE: `pandas_market_calendars` schedule generation is surprisingly expensive because it
# computes holidays/valid-days even for tiny windows. Options backtests can call
# `get_trading_days()` thousands of times (ThetaData coverage checks, session-bound clamping,
# order-fill utilities), and caching by the *exact* (start,end) range is not effective when
# callers pass slightly different sliding windows.
#
# We cache schedules by **year** (market, year, tz) and then slice to the requested window.
# Key: (market, year, tz_str)
# Slice cache (best-effort; primarily avoids repeated `.loc[]` slicing for identical windows).
# Key: (market, start_date_str, end_date_str, tz_str)
_TRADING_CALENDAR_CACHE = {}
_TRADING_CALENDAR_DISK_CACHE_VERSION = "v1"

# Progress bar throttling: when BACKTESTING_QUIET_LOGS=false we print progress as newline-separated
# lines. For fast simulations this can spam thousands of lines in a single second and drown out
# strategy logs. Throttle to at most ~1 line/second per (output, prefix) when not in quiet mode.
_PROGRESS_LAST_PRINT: "weakref.WeakKeyDictionary[object, dict[str, tuple[float, str]]]" = weakref.WeakKeyDictionary()
_PROGRESS_LAST_PRINT_FALLBACK: dict[tuple[int, str], tuple[float, str]] = {}


def safe_tz_localize(obj, tz, *, ambiguous_scalar: bool = True, nonexistent: str = "shift_forward"):
    """Localize or convert a Timestamp, DatetimeIndex, Series, or datetime safely across DST transitions.

    - Fall-back repeated hour (AmbiguousTimeError):
      - DatetimeIndex/Series try ``ambiguous="infer"`` first so monotonic 24/7 series keep
        both EDT and EST instants in order, falling back to ``ambiguous_scalar`` (default
        ``True``, the earlier instant, matching ``DataSource.localize_datetime`` so backtests
        never read ahead by an hour).
      - Scalar Timestamp/datetime use ``ambiguous_scalar`` (default ``True``).
    - Spring-forward skipped hour (NonExistentTimeError): shifts forward via ``nonexistent``.
    """
    if tz is None:
        if isinstance(obj, pd.Series):
            return obj.dt.tz_localize(None) if obj.dt.tz is not None else obj
        if isinstance(obj, (pd.Timestamp, pd.DatetimeIndex)):
            return obj.tz_localize(None) if obj.tz is not None else obj
        if isinstance(obj, dt.datetime):
            return obj.replace(tzinfo=None)
        return obj

    if isinstance(obj, pd.Timestamp):
        if obj.tzinfo is not None:
            if obj.tzinfo is tz:
                return obj
            obj_zone = getattr(obj.tzinfo, "zone", None)
            tz_zone = getattr(tz, "zone", tz if isinstance(tz, str) else None)
            if obj_zone is not None and obj_zone == tz_zone:
                return obj
            return obj.tz_convert(tz)
        return obj.tz_localize(tz, ambiguous=ambiguous_scalar, nonexistent=nonexistent)

    if isinstance(obj, pd.DatetimeIndex):
        if obj.tz is not None:
            return obj.tz_convert(tz)
        try:
            return obj.tz_localize(tz, ambiguous="infer", nonexistent=nonexistent)
        except (pytz.AmbiguousTimeError, ValueError):
            return obj.tz_localize(tz, ambiguous=ambiguous_scalar, nonexistent=nonexistent)

    if isinstance(obj, pd.Series):
        if obj.dt.tz is not None:
            return obj.dt.tz_convert(tz)
        try:
            return obj.dt.tz_localize(tz, ambiguous="infer", nonexistent=nonexistent)
        except (pytz.AmbiguousTimeError, ValueError):
            return obj.dt.tz_localize(tz, ambiguous=ambiguous_scalar, nonexistent=nonexistent)

    if isinstance(obj, dt.datetime):
        if obj.tzinfo is not None and obj.tzinfo.utcoffset(obj) is not None:
            return obj.astimezone(tz)
        # Apply the exact same DST policy (ambiguous_scalar + nonexistent, including "raise"
        # and ZoneInfo targets) as pandas Timestamps, then return a Python datetime.
        ts = pd.Timestamp(obj).tz_localize(tz, ambiguous=ambiguous_scalar, nonexistent=nonexistent)
        if pd.isna(ts):
            return ts
        return ts.to_pydatetime()

    ts = pd.Timestamp(obj)
    return safe_tz_localize(ts, tz, ambiguous_scalar=ambiguous_scalar, nonexistent=nonexistent)


_UTC_FLOOR_OFFSET_ALIGNED_CACHE: dict[tuple[str, int], bool] = {}


def _parse_utc_floor_step_seconds(freq: str) -> int | None:
    """Return step size in seconds when ``freq`` is a fixed-duration sub-day step, else None."""
    freq_norm = str(freq or "").strip().lower()
    if freq_norm in {"s", "1s"}:
        return 1
    if freq_norm in {"min", "1min", "t", "1t"}:
        return 60
    if freq_norm in {"h", "1h"}:
        return 3600
    if freq_norm.endswith("min") and freq_norm[:-3].isdigit():
        n = int(freq_norm[:-3])
        return n * 60 if n > 0 and n <= 60 else None
    if freq_norm.endswith("s") and freq_norm[:-1].isdigit():
        n = int(freq_norm[:-1])
        return n if n > 0 and n <= 3600 else None
    return None


def _tz_offsets_align_with_step(obj: pd.DatetimeIndex, step_seconds: int) -> bool:
    """True only when every timestamp's UTC offset in ``obj`` is a multiple of ``step_seconds``."""
    if step_seconds <= 0 or (3600 % step_seconds) != 0:
        return False
    tz = obj.tz
    if tz is None:
        return False
    tz_key = getattr(tz, "zone", None) or getattr(tz, "key", None) or str(tz)
    cache_key = (tz_key, step_seconds)
    zone_aligned = _UTC_FLOOR_OFFSET_ALIGNED_CACHE.get(cache_key)
    if zone_aligned is None:
        zone_aligned = True
        for probe_month in (1, 7):
            try:
                probe = pd.Timestamp(year=2026, month=probe_month, day=15, hour=12, tz=tz)
                off = probe.utcoffset()
                if off is None or int(off.total_seconds()) % step_seconds != 0:
                    zone_aligned = False
                    break
            except Exception:
                zone_aligned = False
                break
        if len(_UTC_FLOOR_OFFSET_ALIGNED_CACHE) > 512:
            _UTC_FLOOR_OFFSET_ALIGNED_CACHE.clear()
        _UTC_FLOOR_OFFSET_ALIGNED_CACHE[cache_key] = zone_aligned
    if not zone_aligned:
        return False
    # Also verify the actual boundary timestamps of ``obj`` (guards historical LMT/custom offsets).
    for sample in (obj[0], obj[-1]):
        off = sample.utcoffset()
        if off is None or int(off.total_seconds()) % step_seconds != 0:
            return False
    return True


def safe_tz_floor(obj, freq: str):
    """Floor a Timestamp or DatetimeIndex without raising DST AmbiguousTimeError/NonExistentTimeError.

    Preserves each aware timestamp's exact DST fold (EDT vs EST) during fall-back hours.
    """
    if isinstance(obj, pd.Timestamp):
        if obj.tzinfo is None:
            return obj.floor(freq)
        return obj.floor(freq, ambiguous=bool(obj.dst()), nonexistent="shift_forward")

    if isinstance(obj, pd.DatetimeIndex):
        if obj.tz is None or len(obj) == 0:
            return obj.floor(freq)
        # Only floor in UTC when every UTC offset aligns with the step (e.g. whole-hour offsets
        # with 1min/15min/1h steps); otherwise preserve local wall-clock bucket boundaries.
        step_seconds = _parse_utc_floor_step_seconds(freq)
        if step_seconds is not None and _tz_offsets_align_with_step(obj, step_seconds):
            try:
                return obj.tz_convert("UTC").floor(freq).tz_convert(obj.tz)
            except Exception:
                pass
        try:
            return obj.floor(freq)
        except (pytz.AmbiguousTimeError, pytz.NonExistentTimeError, ValueError):
            try:
                return obj.floor(freq, ambiguous="infer", nonexistent="shift_forward")
            except (pytz.AmbiguousTimeError, ValueError):
                dst_flags = [bool(t.dst()) for t in obj]
                return obj.floor(freq, ambiguous=dst_flags, nonexistent="shift_forward")

    return pd.Timestamp(obj).floor(freq)


def _format_datetime_to_tz(dtm, tzinfo: pytz.BaseTzInfo):
    if pd.isna(dtm):
        return dtm
    ts = safe_tz_localize(pd.Timestamp(dtm), tzinfo)
    return ts.to_pydatetime()


def _get_trading_days_cache_dir() -> str | None:
    cache_dir = os.environ.get("LUMIBOT_TRADING_DAYS_CACHE_DIR", "").strip()
    if cache_dir:
        return cache_dir
    home = os.path.expanduser("~")
    if not home:
        return None
    return os.path.join(home, ".cache", "lumibot", "trading_days")


def _get_trading_days_disk_cache_path(market: str, start_day, end_day, tz_name: str) -> str | None:
    cache_dir = _get_trading_days_cache_dir()
    if not cache_dir:
        return None

    market_cal_version = getattr(mcal, "__version__", "unknown")
    cache_key = "|".join(
        (
            _TRADING_CALENDAR_DISK_CACHE_VERSION,
            market_cal_version,
            str(market),
            str(start_day),
            str(end_day),
            str(tz_name),
        )
    )
    digest = hashlib.sha1(cache_key.encode("utf-8")).hexdigest()
    return os.path.join(cache_dir, f"{digest}.pkl")


def _normalize_schedule_index(schedule: pd.DataFrame, tzinfo: pytz.BaseTzInfo) -> pd.DataFrame:
    idx = schedule.index
    if isinstance(idx, pd.DatetimeIndex):
        schedule.index = safe_tz_localize(idx, tzinfo)
    else:
        try:
            tmp = pd.to_datetime(idx, errors="raise")
            schedule.index = safe_tz_localize(pd.DatetimeIndex(tmp), tzinfo)
        except ValueError:
            tmp = pd.to_datetime(idx, utc=True)
            schedule.index = tmp.tz_convert(tzinfo)
    return schedule


@lru_cache(maxsize=256)
def _get_trading_schedule_for_year(market: str, year: int, tz_name: str) -> pd.DataFrame:
    """Return a cached trading schedule for a full calendar year.

    NOTE: This function is intentionally module-scoped and `lru_cache`'d (thread-safe) to
    avoid repeated expensive schedule builds under backtest concurrency.
    """
    tzinfo = pytz.timezone(tz_name)
    year_start = pd.Timestamp(year=year, month=1, day=1)
    year_end = pd.Timestamp(year=year, month=12, day=31)

    if market == "24/7":
        cal = TwentyFourSevenCalendar(tzinfo=tzinfo)
    else:
        cal = get_market_calendar(market, mcal.get_calendar)

    schedule = cal.schedule(start_date=year_start, end_date=year_end, tz=tzinfo)
    return _normalize_schedule_index(schedule, tzinfo)


def get_chunks(l, chunk_size):
    chunks = []
    for i in range(0, len(l), chunk_size):
        chunks.append(l[i: i + chunk_size])
    return chunks


def deduplicate_sequence(seq, key=""):
    seen = set()
    pos = 0

    if key:
        get_ref = lambda item: getattr(item, key)
    else:
        get_ref = lambda item: item

    for item in seq:
        ref = get_ref(item)
        if ref not in seen:
            seen.add(ref)
            seq[pos] = item
            pos += 1
    del seq[pos:]
    return seq


class TwentyFourSevenCalendar(MarketCalendar):
    """
    Calendar for markets that trade 24/7, like crypto markets.
    Market open is set to midnight (00:00) and close to 23:59 for each day.
    """

    regular_market_times = {
        'market_open': [(None, dt.time(0, 0))],
        'market_close': [(None, dt.time(23, 59, 59, 999999))],
    }

    def __init__(self, tzinfo: str | pytz.BaseTzInfo = 'UTC'):
        self._tzinfo = pytz.timezone(tzinfo) if isinstance(tzinfo, str) else tzinfo
        super().__init__()

    @property
    def name(self):
        return "24/7"

    @property
    def tz(self):
        return self._tzinfo

    @property
    def open_time_default(self):
        return dt.time(0, 0)

    @property
    def close_time_default(self):
        return dt.time(23, 59)

    @property
    def regular_holidays(self):
        return []

    @property
    def special_closes(self):
        return []

    @property
    def special_closes_adherence(self):
        return []

    @property
    def special_opens(self):
        return []

    @property
    def special_opens_adherence(self):
        return []

    def valid_days(self, start_date, end_date, tz=None):
        return pd.date_range(start=start_date, end=end_date, freq='D')


def get_trading_days(
        market="NYSE",
        start_date="1950-01-01",
        end_date=None,
        tzinfo: pytz.tzinfo = pytz.timezone(LUMIBOT_DEFAULT_TIMEZONE)
) -> pd.DataFrame:
    """
    Gets a schedule of trading days and corresponding market open/close times
    for a specified market between given start and end dates, including proper
    timezone handling for datetime objects.

    PERFORMANCE OPTIMIZATION: Caches calendar schedules to avoid expensive
    holiday calculations. Caches by (market, year, tz) and slices to the
    requested window.

    Args:
        market (str, optional): Market identifier for which the trading days
            are to be retrieved. Defaults to "NYSE".
        start_date (str or datetime-like, optional): The start date for the
            range of trading days. Defaults to "1950-01-01".
        end_date (str or datetime-like, optional): The end date (exclusive) for
            the range of trading days. If not specified, the current date is used.
            Defaults to None.
        tzinfo (pytz.timezone, optional): Timezone information used for
            converting datetime objects. Defaults to pytz.timezone(LUMIBOT_DEFAULT_TIMEZONE).

    Returns:
        DataFrame: A pandas DataFrame containing the trading schedule with
            columns for 'market_open' and 'market_close', adjusted to the
            specified timezone.
    """
    if not isinstance(tzinfo, pytz.BaseTzInfo):
        raise TypeError('tzinfo must be a pytz.tzinfo object.')

    # More robust datetime conversion with explicit timezone handling
    def format_datetime(dtm):
        """
        Convert dtm to a timezone-aware Python datetime in tzinfo.

        Handles inputs that may be:
        - tz-naive (localize to tzinfo)
        - tz-aware (convert to tzinfo)
        - pandas Timestamp or Python datetime
        - NaT/None (returned as-is)
        """
        if pd.isna(dtm):
            return dtm
        ts = pd.Timestamp(dtm)
        if ts.tz is None:
            ts = ts.tz_localize(tzinfo)
        else:
            ts = ts.tz_convert(tzinfo)
        return ts.to_pydatetime()
    def ensure_tz_aware(dtm, tzinfo):
        dtm = pd.to_datetime(dtm)
        return dtm.tz_convert(tzinfo) if dtm.tz is not None else dtm.tz_localize(tzinfo)

    start_date = ensure_tz_aware(start_date, tzinfo)
    if end_date is not None:
        end_date = ensure_tz_aware(end_date, tzinfo)
    else:
        end_date = ensure_tz_aware(get_lumibot_datetime(), tzinfo)

    # Normalize to date-only boundaries, but ensure tz-awareness to match schedule index
    try:
        start_day = pd.Timestamp(start_date.date(), tz=tzinfo)
    except Exception:
        start_day = pd.Timestamp(pd.to_datetime(start_date).date(), tz=tzinfo)
    try:
        end_day_exclusive = pd.Timestamp(end_date.date(), tz=tzinfo)
    except Exception:
        end_day_exclusive = pd.Timestamp(pd.to_datetime(end_date).date(), tz=tzinfo)

    # Make end_date exclusive by moving it one day earlier.
    schedule_end_day = end_day_exclusive - pd.Timedelta(days=1)
    if schedule_end_day < start_day:
        return pd.DataFrame(columns=["market_open", "market_close"])

    # Create cache key from market, dates, and timezone
    cache_key = (
        market,
        str(start_date.date()),
        str(end_date.date()),
        str(tzinfo)
    )

    # Check cache first
    if cache_key in _TRADING_CALENDAR_CACHE:
        return _TRADING_CALENDAR_CACHE[cache_key].copy()

    start_year = int(start_day.year)
    end_year = int(schedule_end_day.year)
    tz_name = getattr(tzinfo, "zone", None) or str(tzinfo)
    disk_cache_path = _get_trading_days_disk_cache_path(market, start_day, schedule_end_day, tz_name)

    if disk_cache_path and os.path.exists(disk_cache_path):
        try:
            cached_days = pd.read_pickle(disk_cache_path)
            _TRADING_CALENDAR_CACHE[cache_key] = cached_days.copy()
            return cached_days.copy()
        except Exception:
            pass

    span_days = int((schedule_end_day - start_day).days)
    if span_days >= 365:
        if market == "24/7":
            cal = TwentyFourSevenCalendar(tzinfo=tzinfo)
        else:
            cal = get_market_calendar(market, mcal.get_calendar)

        days = cal.schedule(start_date=start_day, end_date=schedule_end_day, tz=tzinfo)
        days = _normalize_schedule_index(days, tzinfo)
        _TRADING_CALENDAR_CACHE[cache_key] = days.copy()
        if disk_cache_path:
            try:
                os.makedirs(os.path.dirname(disk_cache_path), exist_ok=True)
                days.to_pickle(disk_cache_path)
            except Exception:
                pass
        return days

    year_schedules = []
    for year in range(start_year, end_year + 1):
        year_schedules.append(_get_trading_schedule_for_year(market, int(year), tz_name))

    full_schedule = year_schedules[0] if len(year_schedules) == 1 else pd.concat(year_schedules, axis=0)
    days = full_schedule.loc[start_day:schedule_end_day].copy()

    # Cache the result
    _TRADING_CALENDAR_CACHE[cache_key] = days.copy()
    if disk_cache_path:
        try:
            os.makedirs(os.path.dirname(disk_cache_path), exist_ok=True)
            days.to_pickle(disk_cache_path)
        except Exception:
            pass

    return days


def get_trading_times(
        pcal: pd.DataFrame,
        timestep: str = 'day'
) -> pd.DatetimeIndex:
    """
    Generate a DatetimeIndex of trading times based on market calendar and timestep

    Parameters:
    -----------
    pcal : pd.DataFrame
        DataFrame with columns 'market_open' and 'market_close' containing datetime objects
    timestep : str
        'day' for daily bars or 'minute' for minute bars

    Returns:
    --------
    pd.DatetimeIndex : Index of all trading times
    """

    if timestep.lower() not in ['day', 'minute']:
        raise ValueError("timestep must be 'day' or 'minute'")

    if timestep.lower() == 'day':
        dates = pd.DatetimeIndex(pcal['market_open'])
        return dates

    # For minute bars, we need to generate minutes between open and close
    trading_minutes = []

    for _, row in pcal.iterrows():
        start = row['market_open']
        end = row['market_close']

        # Check if it's a 24/7 market by checking if close time is 23:59
        is_24_7 = end.hour == 23 and end.minute == 59

        # Generate minute bars between open and close
        minutes = pd.date_range(start=start, end=end, freq='min')

        # Only remove the last minute for non-24/7 markets
        if not is_24_7:
            minutes = minutes[:-1]

        trading_minutes.extend(minutes)

    return pd.DatetimeIndex(trading_minutes)


def date_n_trading_days_from_date(
        n_days: int,
        start_datetime: dt.datetime,
        market: str = "NYSE"
) -> dt.date:
    """
    Get the trading date n_days from start_datetime.
    Positive n_days means going backwards in time (earlier dates).
    Negative n_days means going forwards in time (later dates).
    Works with tz-aware indices and cross-midnight sessions.

    Semantics:
    - n_days > 0: move backward n trading sessions (earlier dates).
    - n_days < 0: move forward |n_days| trading sessions (later dates).
    - The "current" session is determined by the last market_open that is
      less than or equal to start_datetime in the given market tz.
    """
    if n_days == 0:
        return start_datetime.date()
    if not isinstance(start_datetime, dt.datetime):
        raise ValueError("start_datetime must be datetime")

    # Ensure timezone-aware start
    if start_datetime.tzinfo is None:
        start_datetime = LUMIBOT_DEFAULT_PYTZ.localize(start_datetime)

    tzinfo = start_datetime.tzinfo

    # 24/7 special case identical to legacy behavior
    if market == "24/7":
        return (start_datetime - dt.timedelta(days=n_days)).date()

    # Padding for non-trading days/holidays and to cover lookaround range
    buffer_days = max(10, abs(n_days) + (abs(n_days) // 5) * 3)

    # Build date window around start_datetime depending on direction
    if n_days > 0:
        start_date = (start_datetime - dt.timedelta(days=n_days + buffer_days)).date().isoformat()
        end_date = (start_datetime + dt.timedelta(days=1)).date().isoformat()
    else:
        start_date = start_datetime.date().isoformat()
        end_date = (start_datetime + dt.timedelta(days=abs(n_days) + buffer_days + 1)).date().isoformat()

    sched = get_trading_days(
        market=market,
        start_date=start_date,
        end_date=end_date,
        tzinfo=tzinfo,
    )

    if sched.empty:
        # Fallback: no sessions found; return start date to avoid crash
        return start_datetime.date()

    # Determine reference index position based on session DATE (schedule index)
    session_idx = pd.DatetimeIndex(sched.index)
    # Build target date matching index tz-awareness
    if getattr(session_idx, 'tz', None) is None:
        target_date_val = pd.Timestamp(start_datetime.astimezone(tzinfo).date())
    else:
        target_date_val = pd.Timestamp(start_datetime.astimezone(tzinfo).date(), tz=tzinfo)

    # Equivalent to bfill on dates: find first session with date >= target date
    pos = session_idx.searchsorted(target_date_val, side='left')
    if pos >= len(session_idx):
        pos = len(session_idx) - 1

    target_index = pos - n_days  # subtract because positive n_days means go back

    # If target index is outside range, attempt a single retry with larger buffer
    if target_index < 0 or target_index >= len(session_idx):
        extra = abs(n_days) + buffer_days + 30
        if n_days > 0:
            start_date = (start_datetime - dt.timedelta(days=abs(n_days) + extra)).date().isoformat()
            end_date = (start_datetime + dt.timedelta(days=1)).date().isoformat()
        else:
            start_date = start_datetime.date().isoformat()
            end_date = (start_datetime + dt.timedelta(days=abs(n_days) + extra + 1)).date().isoformat()
        sched = get_trading_days(market=market, start_date=start_date, end_date=end_date, tzinfo=tzinfo)
        if sched.empty:
            return start_datetime.date()
        session_idx = pd.DatetimeIndex(sched.index)
        # Match tz-awareness again on retry
        if getattr(session_idx, 'tz', None) is None:
            retry_target = pd.Timestamp(start_datetime.astimezone(tzinfo).date())
        else:
            retry_target = pd.Timestamp(start_datetime.astimezone(tzinfo).date(), tz=tzinfo)
        pos = session_idx.searchsorted(retry_target, side='left')
        if pos >= len(session_idx):
            pos = len(session_idx) - 1
        target_index = pos - n_days

    # Final clamp to valid range (should be valid after retry)
    target_index = max(0, min(target_index, len(session_idx) - 1))

    # Return the trading date (date component of the session index)
    session_date = session_idx[target_index].date()

    return session_date



def is_market_open(
        dtm: dt.datetime,
        market: str = "NYSE"
) -> bool:
    """
    Checks if the market is open at a given timezone-aware datetime.

    Args:
        dtm: A timezone-aware datetime object.
        market: A string representing the market (e.g., "NYSE").

    Returns:
        True if the market is open, False otherwise.
    """
    try:
        cal = get_market_calendar(market, mcal.get_calendar)
    except RuntimeError:
        print(f"Market calendar '{market}' not found.")
        return False

    try:
        schedule = cal.schedule(
            start_date=dtm - dt.timedelta(days=1),
            end_date=dtm,
            tz=dtm.tzinfo
        )
    except Exception as e:
        print(e)
        return False

    try:
        return cal.open_at_time(schedule, dtm)
    except ValueError:
        return False
    except Exception as e:
        print(e)


@lru_cache(maxsize=128)
def _market_calendar_timezone_name(market: str) -> str:
    cal = get_market_calendar(market, mcal.get_calendar)
    cal_tz = getattr(cal, "tz", None)
    return (
        getattr(cal_tz, "zone", None)
        or getattr(cal_tz, "key", None)
        or str(cal_tz)
        or "UTC"
    )


@lru_cache(maxsize=512)
def _regular_trading_sessions_by_year(
        market: str,
        year: int,
        tz_name: str,
) -> dict[str, tuple[pd.Timestamp, pd.Timestamp]]:
    cal = get_market_calendar(market, mcal.get_calendar)
    tzinfo = pytz.timezone(tz_name)
    schedule = cal.schedule(
        start_date=f"{year}-01-01",
        end_date=f"{year}-12-31",
        tz=tzinfo,
    )

    sessions: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    for session_date, row in schedule.iterrows():
        market_open = pd.Timestamp(row["market_open"])
        market_close = pd.Timestamp(row["market_close"])
        if market_open.tz is None:
            market_open = market_open.tz_localize(tzinfo)
        else:
            market_open = market_open.tz_convert(tzinfo)
        if market_close.tz is None:
            market_close = market_close.tz_localize(tzinfo)
        else:
            market_close = market_close.tz_convert(tzinfo)
        sessions[pd.Timestamp(session_date).date().isoformat()] = (market_open, market_close)
    return sessions


def _regular_trading_session_bounds(
        market: str,
        session_date_iso: str,
        tz_name: str,
) -> tuple[pd.Timestamp, pd.Timestamp] | None:
    year = int(session_date_iso[:4])
    sessions = _regular_trading_sessions_by_year(market, year, tz_name)
    return sessions.get(session_date_iso)


def is_regular_trading_session(
        dtm: dt.datetime,
        market: str = "NYSE",
        include_close: bool = False,
) -> bool:
    """
    Check whether a datetime is inside a market's regular trading session.

    This intentionally ignores any strategy-level broker market setting. It is
    useful for strategies that keep a broad scheduler calendar, such as 24/5,
    but only want to submit or model stock orders during regular exchange hours.

    Args:
        dtm: A timezone-aware datetime object. Naive datetimes are localized to
            the calendar timezone returned by pandas-market-calendars.
        market: Calendar name, for example "NYSE".
        include_close: If True, treat the exact market close timestamp as
            inside the session. Defaults to False because a normal market order
            submitted exactly at the close is not reliably executable as an
            intraday regular-hours order.

    Returns:
        True if `dtm` is within that day's regular session.
    """
    try:
        cal_tz_name = _market_calendar_timezone_name(market)
    except RuntimeError:
        print(f"Market calendar '{market}' not found.")
        return False

    try:
        ts = pd.Timestamp(dtm)
        cal_tz = pytz.timezone(cal_tz_name)
        if ts.tz is None:
            ts = ts.tz_localize(cal_tz)
        else:
            ts = ts.tz_convert(cal_tz)

        bounds = _regular_trading_session_bounds(market, ts.date().isoformat(), cal_tz_name)
        if bounds is None:
            return False
        market_open, market_close = bounds

        if include_close:
            return bool(market_open <= ts <= market_close)
        return bool(market_open <= ts < market_close)
    except Exception as e:
        print(e)
        return False


class ComparaisonMixin:
    COMPARAISON_PROP = "timestamp"

    def __eq__(self, other):
        return getattr(self, self.COMPARAISON_PROP) == getattr(other, self.COMPARAISON_PROP)

    def __ne__(self, other):
        return getattr(self, self.COMPARAISON_PROP) != getattr(other, self.COMPARAISON_PROP)

    def __gt__(self, other):
        return getattr(self, self.COMPARAISON_PROP) > getattr(other, self.COMPARAISON_PROP)

    def __ge__(self, other):
        return getattr(self, self.COMPARAISON_PROP) >= getattr(other, self.COMPARAISON_PROP)

    def __lt__(self, other):
        return getattr(self, self.COMPARAISON_PROP) < getattr(other, self.COMPARAISON_PROP)

    def __le__(self, other):
        return getattr(self, self.COMPARAISON_PROP) <= getattr(other, self.COMPARAISON_PROP)


def print_progress_bar(
    value,
    start_value,
    end_value,
    backtesting_started,
    file=sys.stdout,
    length=None,
    prefix="Progress",
    suffix="",
    decimals=2,
    fill=chr(9608),
    cash=None,
    portfolio_value=None,
    eta_override=None,
):
    # Progress bar should ALWAYS show, even with quiet logs
    # This is the ONLY output users want to see during quiet backtesting
    total_length = end_value - start_value
    current_length = value - start_value
    total_units = total_length.total_seconds() if hasattr(total_length, "total_seconds") else total_length
    if total_units <= 0:
        percent = 100.0 if value >= end_value else 0.0
    else:
        percent = min((current_length / total_length) * 100, 100)
    percent_str = ("  {:.%df}" % decimals).format(percent)
    percent_str = percent_str[-decimals - 4 :]

    # Check if quiet logs mode is enabled.
    # When quiet_logs=true: no newline, progress bar overwrites itself in place
    # When quiet_logs=false: add newline so log messages appear on their own lines
    quiet_logs = os.environ.get("BACKTESTING_QUIET_LOGS", "true").lower() == "true"

    # Progress output can be extremely chatty (especially minute-bar backtests) and, in
    # non-interactive log sinks (CloudWatch, CI), carriage returns don't overwrite prior output.
    # Cap progress printing to ~1 line/sec in all modes. Always allow the final 100% line through.
    now_mono = time.monotonic()
    prefix_key = str(prefix)
    try:
        per_file = _PROGRESS_LAST_PRINT.get(file)
        if per_file is None:
            per_file = {}
            _PROGRESS_LAST_PRINT[file] = per_file
        last = per_file.get(prefix_key)
        if last is not None:
            last_time, _ = last
            if (now_mono - last_time) < 1.0 and percent < 100:
                return
        per_file[prefix_key] = (now_mono, percent_str)
    except TypeError:
        # Fallback for file-like objects that aren't weakrefable/hashable.
        key = (id(file), prefix_key)
        last = _PROGRESS_LAST_PRINT_FALLBACK.get(key)
        if last is not None:
            last_time, _ = last
            if (now_mono - last_time) < 1.0 and percent < 100:
                return
        _PROGRESS_LAST_PRINT_FALLBACK[key] = (now_mono, percent_str)

    now = dt.datetime.now()
    elapsed = now - backtesting_started

    if percent > 0:
        if eta_override is not None:
            eta = eta_override
        else:
            eta = (elapsed * (100 / percent)) - elapsed
        eta_str = f"[Elapsed: {str(elapsed).split('.')[0]} ETA: {str(eta).split('.')[0]}]"
    else:
        eta_str = ""

    # Make the simulation datetime string (value is the current backtest datetime)
    sim_date_str = ""
    if hasattr(value, 'strftime'):
        sim_date_str = f"| Sim Time: {value.strftime('%Y-%m-%d %H:%M')}"

    # Make the portfolio value string
    if portfolio_value is not None:
        portfolio_value_str = f"| Val: ${portfolio_value:,.0f}"
    else:
        portfolio_value_str = ""

    if not isinstance(length, int):
        try:
            terminal_length, _ = os.get_terminal_size()
            # Calculate space needed for all components
            fixed_chars = len(prefix) + len(suffix) + decimals + len(eta_str) + len(portfolio_value_str) + len(sim_date_str) + 20
            length = max(10, terminal_length - fixed_chars)
        except:
            length = 30  # Default bar length if terminal size unavailable

    filled_length = int(length * percent / 100)
    bar = fill * filled_length + "-" * (length - filled_length)

    # Build the line and pad with spaces to clear any previous content
    line = f"\r{prefix} |{colored(bar, 'green')}| {percent_str}% {eta_str} {sim_date_str} {portfolio_value_str}"
    # Clear rest of line with ANSI escape code
    line += "\033[K"

    if not quiet_logs:
        line += "\n"

    file.write(line)
    file.flush()


def get_lumibot_datetime():
    return dt.datetime.now().astimezone(LUMIBOT_DEFAULT_PYTZ)


def to_datetime_aware(dt_in):
    """Convert naive time to datetime aware on default timezone."""
    if not dt_in:
        return dt_in
    elif isinstance(dt_in, dt.datetime) and (dt_in.tzinfo is None):
        return LUMIBOT_DEFAULT_PYTZ.localize(dt_in)
    elif isinstance(dt_in, dt.datetime) and (dt_in.tzinfo.utcoffset(dt_in) is None):
        # TODO: This will fail because an exception is thrown if tzinfo is not None.
        return LUMIBOT_DEFAULT_PYTZ.localize(dt_in)
    else:
        return dt_in


def parse_symbol(symbol):
    """
    Parse the given symbol and determine if it's an option or a stock.
    For options, extract and return the stock symbol, expiration date (as a datetime.date object),
    type (call or put), and strike price.
    For stocks, simply return the stock symbol.
    TODO: Crypto and Forex support
    """
    from .symbol_parser import parse_symbol as _parse_symbol

    return _parse_symbol(symbol)


def create_options_symbol(stock_symbol, expiration_date, option_type, strike_price):
    """
    Create an option symbol string from its components.

    Parameters
    ----------
    stock_symbol : str
        The stock symbol, e.g., 'AAPL'.
    expiration_date : dtm.date or datetime
        The expiration date of the option.
    option_type : str
        The type of the option, either 'Call' or 'Put'.
    strike_price : float
        The strike price of the option.

    Returns
    -------
    str
        The formatted option symbol.
    """
    # Format the expiration date
    if isinstance(expiration_date, str):
        expiration_date = dt.datetime.strptime(expiration_date, "%Y-%m-%d").date()
    expiration_str = expiration_date.strftime("%y%m%d")

    # Determine the option type character
    option_char = "C" if option_type.lower() == "call" else "P"

    # Format the strike price in thousandths. Round instead of truncating: in binary
    # floating point 16.33 * 1000 is 16329.999..., which int() would turn into 16.329.
    strike_price_str = f"{round(float(strike_price) * 1000):08d}"

    return f"{stock_symbol}{expiration_str}{option_char}{strike_price_str}"


# Unit aliases accepted by every broker-facing timestep parser.
# Includes pandas-style codes (T/min for minutes, S for seconds, H, D, W) and
# common trading shorthands (5Min, 5mins, 1Day, 30sec, etc.).
_TIMESTEP_UNIT_ALIASES = {
    # seconds
    "s": "second",
    "sec": "second",
    "secs": "second",
    "second": "second",
    "seconds": "second",
    # minutes (pandas historically used T/t for minutes)
    "t": "minute",
    "m": "minute",
    "min": "minute",
    "mins": "minute",
    "minute": "minute",
    "minutes": "minute",
    # hours
    "h": "hour",
    "hr": "hour",
    "hrs": "hour",
    "hour": "hour",
    "hours": "hour",
    # days
    "d": "day",
    "day": "day",
    "days": "day",
    # weeks
    "w": "week",
    "wk": "week",
    "wks": "week",
    "week": "week",
    "weeks": "week",
    # months (require "mo"/"month"; bare "m" stays minutes)
    "mo": "month",
    "mos": "month",
    "month": "month",
    "months": "month",
}


def _timestep_unit_from_alias(raw_unit: str) -> str | None:
    unit = str(raw_unit or "").strip().lower()
    if not unit:
        return None
    if unit in _TIMESTEP_UNIT_ALIASES:
        return _TIMESTEP_UNIT_ALIASES[unit]
    # Tolerate trailing plural "s" that was not stripped (e.g. "mins").
    if unit.endswith("s") and unit[:-1] in _TIMESTEP_UNIT_ALIASES:
        return _TIMESTEP_UNIT_ALIASES[unit[:-1]]
    return None


@lru_cache(maxsize=512)
def parse_canonical_timestep(timestep) -> tuple[int, str] | None:
    """Parse a messy timestep into ``(quantity, canonical_unit)``.

    ``canonical_unit`` is one of: second, minute, hour, day, week, month.

    Accepted examples include ``5Min``, ``5 min``, ``5minutes``, ``5Mins``,
    ``5T``, ``5t``, ``30S``, ``2H``, ``1Day``, ``1D``, ``day``, and
    ``15 minutes``.
    """
    if timestep is None:
        return None

    # Alpaca / SDK TimeFrame-like objects.
    amount = getattr(timestep, "amount", None)
    unit_obj = getattr(timestep, "unit", None)
    unit_value = getattr(unit_obj, "value", None)
    if amount is not None and unit_value is not None:
        mapped = _timestep_unit_from_alias(str(unit_value))
        if mapped is None:
            return None
        quantity = int(amount)
        if quantity <= 0:
            return None
        return quantity, mapped

    text = str(timestep).strip().lower()
    if not text:
        return None

    # Collapse internal whitespace: "5   minutes" -> "5 minutes"
    text = re.sub(r"\s+", " ", text)

    bare_units = {
        "second": (1, "second"),
        "seconds": (1, "second"),
        "minute": (1, "minute"),
        "minutes": (1, "minute"),
        "min": (1, "minute"),
        "m": (1, "minute"),
        "t": (1, "minute"),
        "hour": (1, "hour"),
        "hours": (1, "hour"),
        "h": (1, "hour"),
        "hr": (1, "hour"),
        "day": (1, "day"),
        "days": (1, "day"),
        "d": (1, "day"),
        "week": (1, "week"),
        "weeks": (1, "week"),
        "w": (1, "week"),
        "month": (1, "month"),
        "months": (1, "month"),
        "mo": (1, "month"),
    }
    if text in bare_units:
        return bare_units[text]

    match = re.fullmatch(r"(\d+)\s*([a-z]+)", text)
    if not match:
        return None

    quantity = int(match.group(1))
    if quantity <= 0:
        return None
    mapped = _timestep_unit_from_alias(match.group(2))
    if mapped is None:
        return None
    return quantity, mapped


@lru_cache(maxsize=512)
def canonicalize_timestep(timestep) -> str | None:
    """Return the stable Lumibot timestep string for broker adapters.

    Quantity ``1`` uses the singular unit (``minute``, ``day``, ``hour``,
    ``second``). Larger quantities use plural spaced forms (``5 minutes``,
    ``2 hours``, ``30 seconds``). Hours/weeks/months are preserved as their
    own units here; Strategy resampling may still convert them later.
    """
    parsed = parse_canonical_timestep(timestep)
    if parsed is None:
        return None

    quantity, unit = parsed
    if quantity == 1:
        return unit
    return f"{quantity} {unit}s"


@lru_cache(maxsize=256)
def _parse_timestep_qty_and_unit_cached(timestep_str: str) -> tuple[int, str]:
    """Cached implementation of `parse_timestep_qty_and_unit()`.

    This is a hot path in backtesting: strategies frequently request history using the same
    few timesteps (`minute`, `day`, and common multi-minute multiples). Caching avoids repeated
    regex parsing and normalization work.
    """
    parsed = parse_canonical_timestep(timestep_str)
    if parsed is not None:
        return parsed

    # Backward-compatible fallback for unrecognized units (preserve old behavior).
    quantity = 1
    unit = timestep_str
    m = re.search(r"(\d+)\s*(\w+)", timestep_str)
    if m:
        quantity = int(m.group(1))
        unit = m.group(2).rstrip("s")  # remove trailing 's' if any

    raw_unit = str(unit or "").strip().lower()
    canonical_unit = _timestep_unit_from_alias(raw_unit) or raw_unit
    return quantity, canonical_unit


def parse_timestep_qty_and_unit(timestep):
    """
    Parse the timestep string and return the quantity and unit.

    Parameters
    ----------
    timestep : str
        The timestep string to parse.

    Returns
    -------
    tuple
        The quantity and unit.
    """
    return _parse_timestep_qty_and_unit_cached(str(timestep or ""))


def get_decimals(number):
    return len(str(number).split('.')[-1]) if '.' in str(number) else 0


def quantize_to_num_decimals(num: float, num_decimals: int) -> float:
    if isinstance(num, Decimal):
        num = num
    elif isinstance(num, float):
        num = Decimal(str(num))
    else:
        raise ValueError(f"{num} is not a Decimal or float")

    # Create the proper decimal format (e.g., '0.01' for 2 decimals)
    decimal_format = Decimal('0.' + '0' * num_decimals)

    # quantize num using ROUND_HALF_EVEN
    quantized_num = num.quantize(decimal_format, rounding=ROUND_HALF_EVEN)
    return float(quantized_num)


def has_more_than_n_decimal_places(number: float, n: int) -> bool:
    """Return True if the number has more than n decimal places, False otherwise."""

    # Convert the number to a string
    number_str = str(number)

    # Split the string at the decimal point
    if '.' in number_str:
        decimal_part = number_str.split('.')[1]
        # Check if the length of the decimal part is greater than n
        return len(decimal_part) > n
    else:
        return False


def get_timezone_from_datetime(dtm: dt.datetime) -> pytz.timezone:
    """Convert datetime's timezone to pytz.timezone, handling both pytz and zoneinfo cases"""
    if dtm.tzinfo is None:
        return LUMIBOT_DEFAULT_PYTZ

    # If it's already a pytz timezone (checking both DstTzInfo and StaticTzInfo)
    if isinstance(dtm.tzinfo, (pytz.tzinfo.DstTzInfo, pytz.tzinfo.StaticTzInfo)):
        return dtm.tzinfo

    # Try different ways to get timezone name
    try:
        # Try key or zone attribute (works for both zoneinfo and pytz)
        if hasattr(dtm.tzinfo, 'key'):
            return pytz.timezone(dtm.tzinfo.key)
        elif hasattr(dtm.tzinfo, 'zone'):
            return pytz.timezone(dtm.tzinfo.zone)
        # Try getting string representation (fallback)
        timezone_name = str(dtm.tzinfo)
        return pytz.timezone(timezone_name)
    except (AttributeError, pytz.exceptions.UnknownTimeZoneError):
        return LUMIBOT_DEFAULT_PYTZ
