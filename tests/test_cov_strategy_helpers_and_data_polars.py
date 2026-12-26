"""Comprehensive offline unit tests for DataPolars, order_approval, session_manager, and scheduled_timing."""

from __future__ import annotations

import datetime
import io
import json
import logging
import threading
import time
import urllib.error
from types import SimpleNamespace

import pandas as pd
import polars as pl
import pytest
import pytz

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.entities import Asset, Order
from lumibot.entities.data_polars import DataPolars
from lumibot.strategies import order_approval
from lumibot.strategies.order_approval import (
    DEFAULT_POLL_TIMEOUT_SECONDS,
    HttpOrderApprovalHandler,
    OrderApprovalDecision,
    apply_order_approval_decision,
    resolve_order_approval_handler,
    serialize_order_for_approval,
)
from lumibot.strategies.scheduled_timing import ScheduledRunTiming
from lumibot.strategies.session_manager import (
    BacktestingSession,
    LiveTradingSession,
)


# =============================================================================
# Helpers
# =============================================================================


def _make_polars_minute_df(
    n: int = 180,
    *,
    start: datetime.datetime | None = None,
    tz: str | None = "UTC",
    include_quotes: bool = False,
    include_dividend: bool = False,
    include_splits: bool = False,
    uppercase_cols: bool = False,
    unsorted: bool = False,
    duplicate_first: bool = False,
) -> pl.DataFrame:
    if start is None:
        start = datetime.datetime(2025, 1, 2, 14, 30, tzinfo=datetime.timezone.utc if tz else None)
    times = [start + datetime.timedelta(minutes=i) for i in range(n)]
    if duplicate_first:
        times = [times[0]] + times
    count = len(times)
    opens = [100.0 + i * 0.5 for i in range(count)]
    highs = [o + 1.0 for o in opens]
    lows = [o - 1.0 for o in opens]
    closes = [o + 0.25 for o in opens]
    vols = [1000.0 + i for i in range(count)]

    data: dict[str, list] = {
        "datetime": times,
        "Open" if uppercase_cols else "open": opens,
        "High" if uppercase_cols else "high": highs,
        "Low" if uppercase_cols else "low": lows,
        "Close" if uppercase_cols else "close": closes,
        "Volume" if uppercase_cols else "volume": vols,
    }
    if include_quotes:
        data["bid"] = [c - 0.05 for c in closes]
        data["ask"] = [c + 0.05 for c in closes]
        data["bid_size"] = [10.4 for _ in range(count)]
        data["ask_size"] = [12.6 for _ in range(count)]
        data["bid_condition"] = [1 for _ in range(count)]
        data["ask_condition"] = [2 for _ in range(count)]
        data["bid_exchange"] = ["Q" for _ in range(count)]  # non-numeric to test round TypeError fallback
        data["ask_exchange"] = [3 for _ in range(count)]
        data["last_bid_time"] = times
        data["last_ask_time"] = times
    if include_dividend:
        divs = [0.0] * count
        divs[min(5, count - 1)] = 0.5
        data["dividend"] = divs
    if include_splits:
        splits = [0.0] * count
        splits[min(10, count - 1)] = 2.0
        data["stock_splits"] = splits

    df = pl.DataFrame(data)
    if tz:
        df = df.with_columns(pl.col("datetime").cast(pl.Datetime("us", tz)))
    else:
        df = df.with_columns(pl.col("datetime").cast(pl.Datetime("us")))
    if unsorted:
        df = df.reverse()
    return df


def _make_polars_daily_df(n: int = 10, *, tz: str | None = "UTC", include_dividend: bool = False) -> pl.DataFrame:
    start = datetime.datetime(2025, 1, 2, 16, 0, tzinfo=datetime.timezone.utc if tz else None)
    times = [start + datetime.timedelta(days=i) for i in range(n)]
    data = {
        "datetime": times,
        "open": [100.0 + i for i in range(n)],
        "high": [105.0 + i for i in range(n)],
        "low": [95.0 + i for i in range(n)],
        "close": [102.0 + i for i in range(n)],
        "volume": [10000.0 + i * 100 for i in range(n)],
    }
    if include_dividend:
        data["dividend"] = [0.25 if i == 2 else 0.0 for i in range(n)]
    df = pl.DataFrame(data)
    if tz:
        df = df.with_columns(pl.col("datetime").cast(pl.Datetime("us", tz)))
    else:
        df = df.with_columns(pl.col("datetime").cast(pl.Datetime("us")))
    return df


def _make_polars_hourly_df(n: int = 72, *, tz: str | None = "UTC") -> pl.DataFrame:
    start = datetime.datetime(2025, 1, 2, 10, 0, tzinfo=datetime.timezone.utc if tz else None)
    times = [start + datetime.timedelta(hours=i) for i in range(n)]
    df = pl.DataFrame(
        {
            "datetime": times,
            "open": [50.0 + i for i in range(n)],
            "high": [52.0 + i for i in range(n)],
            "low": [49.0 + i for i in range(n)],
            "close": [51.0 + i for i in range(n)],
            "volume": [500.0 + i for i in range(n)],
        }
    )
    if tz:
        return df.with_columns(pl.col("datetime").cast(pl.Datetime("us", tz)))
    return df.with_columns(pl.col("datetime").cast(pl.Datetime("us")))


# =============================================================================
# 1. DataPolars tests
# =============================================================================


class TestDataPolars:
    def test_init_validation_errors(self):
        df = _make_polars_minute_df(5)
        btc = Asset("BTC", asset_type="crypto")
        with pytest.raises(ValueError, match="without a corresponding"):
            DataPolars(btc, df)

        spy = Asset("SPY")
        with pytest.raises(ValueError, match="must be an Asset object"):
            DataPolars(spy, df, quote="USD")

        with pytest.raises(ValueError, match="Timestep must be one of"):
            DataPolars(spy, df, timestep="week")

        no_dt = pl.DataFrame({"open": [1.0], "close": [2.0]})
        with pytest.raises(ValueError, match="must have a 'datetime' column"):
            DataPolars(spy, no_dt)

        with pytest.raises(TypeError, match="full datetimes"):
            DataPolars(spy, df, date_start=datetime.date(2025, 1, 2))

        with pytest.raises(TypeError, match="full datetimes"):
            DataPolars(spy, df, date_end="2025-01-03")

    def test_init_crypto_with_quote_uppercase_unsorted_and_date_dtype(self):
        btc = Asset("BTC", asset_type="crypto")
        usd = Asset("USD", asset_type="forex")
        df = _make_polars_minute_df(10, uppercase_cols=True, unsorted=True, tz="UTC")
        dp = DataPolars(btc, df, quote=usd, timestep="minute")
        assert dp.quote == usd
        assert set(["open", "high", "low", "close", "volume"]).issubset(set(dp.polars_df.columns))
        # Ensure sorted ascending
        assert dp.polars_df["datetime"][0] < dp.polars_df["datetime"][-1]

        # Non-Datetime column (pl.Date) gets cast to Datetime("ns")
        date_df = pl.DataFrame(
            {
                "datetime": [datetime.date(2025, 1, 2), datetime.date(2025, 1, 3)],
                "open": [10.0, 11.0],
                "high": [12.0, 13.0],
                "low": [9.0, 10.0],
                "close": [11.0, 12.0],
                "volume": [100.0, 200.0],
            }
        )
        dp_date = DataPolars(Asset("SPY"), date_df, timestep="day")
        assert dp_date.polars_df["datetime"].dtype == pl.Datetime("ns")
        assert dp_date.trading_hours_start == datetime.time(0, 0)
        assert dp_date.trading_hours_end == datetime.time(23, 59, 59, 999999)

    def test_trim_data_empty_raises_and_naive_timezone(self):
        spy = Asset("SPY")
        df_naive = _make_polars_minute_df(5, tz=None)
        dp_naive = DataPolars(spy, df_naive, timestep="minute")
        assert dp_naive.df.index.tz is not None
        assert str(dp_naive.df.index.tz) == str(LUMIBOT_DEFAULT_PYTZ)

        # Out-of-range dates -> empty -> ValueError
        far_start = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
        far_end = datetime.datetime(2030, 1, 2, tzinfo=datetime.timezone.utc)
        with pytest.raises(ValueError, match="empty dataframe was returned"):
            DataPolars(spy, _make_polars_minute_df(5, tz="UTC"), date_start=far_start, date_end=far_end)

    def test_df_property_timezone_branches_and_caching(self):
        spy = Asset("SPY")
        # 1. Explicit timezone string
        dp_tz = DataPolars(spy, _make_polars_minute_df(5, tz="UTC"), timezone="US/Eastern")
        pdf1 = dp_tz.df
        assert str(pdf1.index.tz) == "US/Eastern"
        # Cached on second read
        assert dp_tz.df is pdf1

        # 2. Polars tz already equals DEFAULT_PYTZ
        ny_name = str(LUMIBOT_DEFAULT_PYTZ)
        dp_ny = DataPolars(spy, _make_polars_minute_df(5, tz=ny_name))
        assert str(dp_ny.df.index.tz) == ny_name

        # 3. _localize_or_convert_index direct branch coverage
        naive_idx = pd.DatetimeIndex([pd.Timestamp("2025-01-02 10:00")])
        loc = dp_tz._localize_or_convert_index(naive_idx, "UTC")
        assert str(loc.tz) == "UTC"
        same = dp_tz._localize_or_convert_index(loc, pytz.UTC)
        assert same is loc
        conv = dp_tz._localize_or_convert_index(loc, pytz.timezone("America/New_York"))
        assert str(conv.tz) == "America/New_York"

    def test_repair_times_and_fill_duplicates_corp_actions_missing_cols_and_quotes(self):
        spy = Asset("SPY")
        df = _make_polars_minute_df(
            15,
            tz="UTC",
            include_quotes=True,
            include_dividend=True,
            include_splits=True,
            duplicate_first=True,
        )
        dp = DataPolars(spy, df, timestep="minute")
        # Build a grid with an intermediate gap timestamp to exercise ffill & zero corporate action fill
        base_idx = dp.df.index.unique()
        extra_ts = base_idx[2] + pd.Timedelta(seconds=30)
        grid = base_idx.union(pd.DatetimeIndex([extra_ts])).sort_values()
        dp.repair_times_and_fill(grid)

        assert not dp.df.index.has_duplicates
        # Corporate action should NOT be forward-filled onto extra_ts
        assert dp.df.loc[extra_ts, "dividend"] == 0.0
        assert dp.df.loc[extra_ts, "stock_splits"] == 0.0
        assert "datetime" in dp.datalines
        assert "close" in dp.datalines

        # Case with missing volume and missing open/high/low (filled from close)
        minimal = pl.DataFrame(
            {
                "datetime": [
                    datetime.datetime(2025, 1, 2, 14, 30, tzinfo=datetime.timezone.utc),
                    datetime.datetime(2025, 1, 2, 14, 31, tzinfo=datetime.timezone.utc),
                ],
                "close": [100.0, 101.0],
                "open": [100.0, None],
            }
        ).with_columns(pl.col("datetime").cast(pl.Datetime("us", "UTC")))
        dp_min = DataPolars(spy, minimal, timestep="minute")
        dp_min.repair_times_and_fill(dp_min.df.index)
        assert "volume" in dp_min.df.columns
        assert "high" in dp_min.df.columns
        assert "low" in dp_min.df.columns
        assert dp_min.df["open"].iloc[1] == 101.0

    def test_get_iter_count_and_check_data_validation(self):
        spy = Asset("SPY")
        dp = DataPolars(spy, _make_polars_minute_df(10, tz="UTC"), timestep="minute")
        first_dt = dp.df.index[0]
        # Calls repair_times_and_fill lazily
        assert dp.get_iter_count(first_dt) == 0
        # Non-exact timestamp uses asof
        assert dp.get_iter_count(first_dt + pd.Timedelta(seconds=30)) == 0

        # Invalid length type -> TypeError
        with pytest.raises(TypeError, match="Length must be an integer"):
            dp.get_last_price(first_dt, length="bad")

        # Date before start -> ValueError
        with pytest.raises(ValueError, match="outside of the data's date range"):
            dp.get_last_price(first_dt - pd.Timedelta(minutes=5))

        # Trigger lazy repair inside check_data on a fresh DataPolars + timedelta timeshift + data_index < 0 warning
        dp2 = DataPolars(spy, _make_polars_minute_df(5, tz="UTC"), timestep="minute")
        dt2 = dp2.df.index[2] + pd.Timedelta(seconds=10)
        res = dp2._get_bars_dict(dt2, length=10, timeshift=datetime.timedelta(minutes=1))
        assert "close" in res

        # Daily timedelta timeshift inside check_data and _get_bars_dict
        dp_day = DataPolars(spy, _make_polars_daily_df(6, tz="UTC"), timestep="day")
        dt_day = dp_day.df.index[4]
        bars_day = dp_day._get_bars_dict(dt_day, length=2, timestep="day", timeshift=datetime.timedelta(days=1))
        assert len(bars_day["close"]) == 2

        # Hourly timedelta timeshift inside _get_bars_dict
        dp_hr = DataPolars(spy, _make_polars_hourly_df(10, tz="UTC"), timestep="hour")
        dt_hr = dp_hr.df.index[5]
        bars_hr = dp_hr._get_bars_dict(dt_hr, length=2, timestep="hour", timeshift=datetime.timedelta(hours=1))
        assert len(bars_hr["close"]) == 2

    def test_get_last_price_and_intraday_state(self):
        spy = Asset("SPY")
        # Daily: at exact bar timestamp -> open; after bar timestamp -> close
        dp_day = DataPolars(spy, _make_polars_daily_df(5, tz="UTC"), timestep="day")
        t1 = dp_day.df.index[1]
        assert dp_day._intraday_state_at(1, t1) is None
        assert dp_day.get_last_price(t1) == pytest.approx(dp_day.df["open"].iloc[1])
        assert dp_day.get_last_price(t1 + pd.Timedelta(hours=1)) == pytest.approx(dp_day.df["close"].iloc[1])

        # Intraday minute: exact bar timestamp is forming -> open; +60s or next closed -> close
        dp_min = DataPolars(spy, _make_polars_minute_df(10, tz="UTC"), timestep="minute")
        t2 = dp_min.df.index[2]
        assert dp_min.get_last_price(t2) == pytest.approx(dp_min.df["open"].iloc[2])
        # After last bar closes (>= last_bar + 1 min) -> closed -> close price
        t_last = dp_min.df.index[-1]
        assert dp_min.get_last_price(t_last + pd.Timedelta(minutes=1)) == pytest.approx(dp_min.df["close"].iloc[-1])

        # Force _intraday_state_at exception branch
        dp_broken = DataPolars(spy, _make_polars_minute_df(5, tz="UTC"), timestep="minute")
        dp_broken.iter_index = SimpleNamespace(index="not-an-index")
        assert dp_broken._intraday_state_at(0, t2) is None

    def test_get_quote_branches(self):
        spy = Asset("SPY")
        # 1. Full quotes with forming bar where bid/ask != close
        dp = DataPolars(spy, _make_polars_minute_df(10, tz="UTC", include_quotes=True), timestep="minute")
        t2 = dp.df.index[2]
        q_forming = dp.get_quote(t2)
        assert q_forming["close"] == pytest.approx(q_forming["open"])
        assert q_forming["bid_exchange"] == "Q"  # non-numeric preserved via TypeError fallback
        assert q_forming["bid_size"] == 10.0

        # 2. Forming bar where bid == close and ask == close -> both reset to open
        df_eq = _make_polars_minute_df(5, tz="UTC").with_columns(
            [pl.col("close").alias("bid"), pl.col("close").alias("ask")]
        )
        dp_eq = DataPolars(spy, df_eq, timestep="minute")
        q_eq = dp_eq.get_quote(dp_eq.df.index[1])
        assert q_eq["bid"] == pytest.approx(q_eq["open"])
        assert q_eq["ask"] == pytest.approx(q_eq["open"])
        assert q_eq["close"] == pytest.approx(q_eq["open"])

        # 3. Missing quote columns logs warning and returns None for missing quote fields
        dp_no_q = DataPolars(spy, _make_polars_minute_df(5, tz="UTC"), timestep="minute")
        q_no_q = dp_no_q.get_quote(dp_no_q.df.index[-1] + pd.Timedelta(minutes=1))
        assert q_no_q["bid"] is None
        assert q_no_q["close"] == pytest.approx(dp_no_q.df["close"].iloc[-1])

        # 4. Missing required price column returns empty dict
        dp_no_q.datalines.pop("volume")
        assert dp_no_q.get_quote(dp_no_q.df.index[1]) == {}

    def test_get_bars_and_get_bars_between_dates_all_combos(self):
        spy = Asset("SPY")
        # Minute source spanning 3 days for day/hour/minute resampling
        start = datetime.datetime(2025, 1, 2, 14, 30, tzinfo=datetime.timezone.utc)
        times = []
        for day_offset in range(4):
            day_start = start + datetime.timedelta(days=day_offset)
            for m in range(180):
                times.append(day_start + datetime.timedelta(minutes=m))
        n = len(times)
        df_multi = pl.DataFrame(
            {
                "datetime": times,
                "open": [100.0 + i * 0.1 for i in range(n)],
                "high": [101.0 + i * 0.1 for i in range(n)],
                "low": [99.0 + i * 0.1 for i in range(n)],
                "close": [100.5 + i * 0.1 for i in range(n)],
                "volume": [100.0 for _ in range(n)],
                "dividend": [0.1 if i == 10 else 0.0 for i in range(n)],
            }
        ).with_columns(pl.col("datetime").cast(pl.Datetime("us", "UTC")))
        dp_min = DataPolars(spy, df_multi, timestep="minute")
        dt_last = dp_min.df.index[-1]

        # minute -> minute (5minute)
        b_5m = dp_min.get_bars(dt_last, length=3, timestep="5minute")
        assert len(b_5m) == 3
        assert "dividend" in b_5m.columns

        # minute -> hour
        b_hr = dp_min.get_bars(dt_last, length=2, timestep="1hour")
        assert len(b_hr) == 2

        # minute -> day (strips partial current day)
        b_day = dp_min.get_bars(dt_last, length=2, timestep="1day")
        assert len(b_day) == 2
        assert all(ts < dt_last.replace(hour=0, minute=0, second=0, microsecond=0) for ts in b_day.index)

        # Hourly source -> hour and day
        dp_hr = DataPolars(spy, _make_polars_hourly_df(96, tz="UTC"), timestep="hour")
        dt_hr = dp_hr.df.index[-1]
        assert len(dp_hr.get_bars(dt_hr, length=3, timestep="2hour")) == 3
        assert len(dp_hr.get_bars(dt_hr, length=2, timestep="day")) == 2
        with pytest.raises(ValueError, match="minute data from a higher-timeframe"):
            dp_hr.get_bars(dt_hr, length=2, timestep="minute")

        # Daily source -> day, and errors for minute/hour/invalid
        dp_day = DataPolars(spy, _make_polars_daily_df(10, tz="UTC", include_dividend=True), timestep="day")
        dt_day = dp_day.df.index[-1]
        assert len(dp_day.get_bars(dt_day, length=3, timestep="day")) == 3
        with pytest.raises(ValueError, match="minute data from a higher-timeframe"):
            dp_day.get_bars(dt_day, length=2, timestep="minute")
        with pytest.raises(ValueError, match="hour data from a daily"):
            dp_day.get_bars(dt_day, length=2, timestep="hour")
        with pytest.raises(ValueError, match="Only minute, hour, and day"):
            dp_day.get_bars(dt_day, length=2, timestep="second")

        # When _get_bars_dict returns None
        dp_day_none = DataPolars(spy, _make_polars_daily_df(5, tz="UTC"), timestep="day")
        dp_day_none._get_bars_dict = lambda *a, **k: None
        assert dp_day_none.get_bars(dp_day_none.df.index[-1], length=2, timestep="day") is None

        # get_bars_between_dates: 1minute direct, 5minute resample, hour, day, empty, None, errors
        s_dt = dp_min.df.index[0]
        e_dt = dp_min.df.index[30]
        raw_1m = dp_min.get_bars_between_dates(timestep="minute", start_date=s_dt, end_date=e_dt)
        assert len(raw_1m) == 30
        res_5m = dp_min.get_bars_between_dates(timestep="5minute", start_date=s_dt, end_date=e_dt)
        assert not res_5m.empty
        assert "dividend" in res_5m.columns
        res_1h = dp_min.get_bars_between_dates(timestep="1hour", start_date=s_dt, end_date=dp_min.df.index[150])
        assert not res_1h.empty
        res_1d = dp_min.get_bars_between_dates(timestep="1day", start_date=s_dt, end_date=dt_last)
        assert not res_1d.empty

        # Empty range (start == end)
        empty_between = dp_min.get_bars_between_dates(timestep="5minute", start_date=s_dt, end_date=s_dt)
        assert empty_between.empty

        # start_row < 0 clamped in _get_bars_between_dates_dict
        orig_get_iter = dp_min.get_iter_count
        dp_min.get_iter_count = lambda dt: -5 if dt == "neg" else 5
        d_clamped = dp_min._get_bars_between_dates_dict(start_date="neg", end_date="pos")
        assert len(d_clamped["close"]) == 5
        dp_min.get_iter_count = orig_get_iter

        # Validation errors on get_bars_between_dates
        with pytest.raises(ValueError, match="minute data from a higher-timeframe"):
            dp_hr.get_bars_between_dates(timestep="minute", start_date=dp_hr.df.index[0], end_date=dt_hr)
        with pytest.raises(ValueError, match="hour data from a daily"):
            dp_day.get_bars_between_dates(timestep="hour", start_date=dp_day.df.index[0], end_date=dt_day)
        with pytest.raises(ValueError, match="Only minute, hour, and day"):
            dp_day.get_bars_between_dates(timestep="second", start_date=dp_day.df.index[0], end_date=dt_day)

        dp_day._get_bars_between_dates_dict = lambda *a, **k: None
        assert dp_day.get_bars_between_dates(timestep="day", start_date=dp_day.df.index[0], end_date=dt_day) is None


# =============================================================================
# 2. order_approval tests
# =============================================================================


class _FakeHttpResp:
    def __init__(self, status: int, body: str):
        self.status = status
        self._raw = body.encode("utf-8")

    def getcode(self):
        return self.status

    def read(self):
        return self._raw

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class TestOrderApproval:
    def test_helpers_and_http_json_request(self, monkeypatch):
        slept = []
        monkeypatch.setattr(order_approval.time, "sleep", lambda s: slept.append(s))
        order_approval._sleep(0.25)
        assert slept == [0.25]

        # Enum / float / expiration helpers
        assert order_approval._enum_str(None) is None
        assert order_approval._enum_str(Order.OrderSide.BUY) == "buy"
        assert order_approval._enum_str("   ") is None

        assert order_approval._clean_float(None) is None
        assert order_approval._clean_float("abc") is None
        assert order_approval._clean_float(float("nan")) is None
        assert order_approval._clean_float(float("inf")) is None
        assert order_approval._clean_float(float("-inf")) is None
        assert order_approval._clean_float("12.5") == 12.5

        assert order_approval._format_expiration(None) is None
        assert order_approval._format_expiration(datetime.date(2025, 6, 20)) == "2025-06-20"
        assert order_approval._format_expiration(datetime.datetime(2025, 6, 20, 16, 0)) == "2025-06-20"
        assert order_approval._format_expiration("2025-06-20T00:00:00Z") == "2025-06-20"
        assert order_approval._format_expiration("short") == "short"
        assert order_approval._format_expiration("   ") is None

        # _http_json_request: dict body, empty body, list body, invalid JSON, HTTPError with/without fp
        captured = {}

        def fake_urlopen(req, timeout=15.0):
            captured["url"] = req.full_url
            captured["method"] = req.get_method()
            captured["headers"] = dict(req.header_items())
            captured["data"] = req.data
            return _FakeHttpResp(200, json.dumps({"ok": True}))

        monkeypatch.setattr(order_approval.urllib.request, "urlopen", fake_urlopen)
        status, parsed = order_approval._http_json_request(
            "post", "https://example.test/approve", headers={"X-Test": "1"}, body={"a": 1}
        )
        assert status == 200 and parsed == {"ok": True}
        assert captured["method"] == "POST"
        assert captured["data"] == b'{"a": 1}'

        monkeypatch.setattr(order_approval.urllib.request, "urlopen", lambda req, timeout=15.0: _FakeHttpResp(204, ""))
        assert order_approval._http_json_request("GET", "https://example.test/x") == (204, {})

        monkeypatch.setattr(
            order_approval.urllib.request, "urlopen", lambda req, timeout=15.0: _FakeHttpResp(200, "[1, 2]")
        )
        assert order_approval._http_json_request("GET", "https://example.test/x") == (200, {"data": [1, 2]})

        monkeypatch.setattr(
            order_approval.urllib.request, "urlopen", lambda req, timeout=15.0: _FakeHttpResp(200, "not-json")
        )
        assert order_approval._http_json_request("GET", "https://example.test/x") == (200, {"message": "not-json"})

        def raise_http_err(req, timeout=15.0):
            raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", {}, io.BytesIO(b'{"message": "denied"}'))

        monkeypatch.setattr(order_approval.urllib.request, "urlopen", raise_http_err)
        assert order_approval._http_json_request("POST", "https://example.test/x") == (403, {"message": "denied"})

        def raise_http_err_no_fp(req, timeout=15.0):
            err = urllib.error.HTTPError(req.full_url, 502, "Bad Gateway", {}, None)
            err.fp = None
            raise err

        monkeypatch.setattr(order_approval.urllib.request, "urlopen", raise_http_err_no_fp)
        assert order_approval._http_json_request("POST", "https://example.test/x") == (502, {})

    def test_serialize_order_stock_option_crypto_and_multileg(self):
        # Stock with us_equity normalized to stock + prices + exchange + identifier
        stock_order = SimpleNamespace(
            asset=SimpleNamespace(symbol="AAPL", asset_type="us_equity"),
            quote=None,
            side=Order.OrderSide.BUY,
            quantity=10,
            order_type=Order.OrderType.LIMIT,
            order_class=Order.OrderClass.BRACKET,
            time_in_force="gtc",
            limit_price=150.0,
            stop_price=140.0,
            stop_limit_price=139.5,
            trail_price=2.0,
            trail_percent=1.5,
            secondary_limit_price=160.0,
            secondary_stop_price=145.0,
            secondary_stop_limit_price=144.0,
            secondary_trail_price=1.0,
            secondary_trail_percent=0.5,
            exchange="SMART",
            identifier="cid-1",
        )
        payload = serialize_order_for_approval(stock_order, reason="  rebalance  ")
        t = payload["trade"]
        assert t["assetType"] == "stock"
        assert t["limitPrice"] == 150.0
        assert t["secondaryTrailPercent"] == 0.5
        assert t["exchange"] == "SMART"
        assert t["clientOrderId"] == "cid-1"
        assert payload["estimatedNotionalUsd"] == 1500.0
        assert payload["reason"] == "rebalance"

        # Option order (multiplier 100) + fallback price from strategy.get_last_price
        opt_asset = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 12, 19), strike=500.0, right="CALL")
        opt_order = SimpleNamespace(asset=opt_asset, quote=None, side="buy", quantity=2, order_type="market")
        strat = SimpleNamespace(get_last_price=lambda asset, quote=None: 3.25)
        opt_payload = serialize_order_for_approval(opt_order, strategy=strat, reason="   ")
        assert opt_payload["trade"]["expiration"] == "2025-12-19"
        assert opt_payload["trade"]["strike"] == 500.0
        assert opt_payload["trade"]["right"] == "call"
        assert opt_payload["estimatedNotionalUsd"] == 650.0
        assert "reason" not in opt_payload

        # Crypto order with quoteSymbol + strategy.get_last_price raising exception
        crypto_order = SimpleNamespace(
            asset=Asset("BTC", asset_type="crypto"),
            quote=Asset("USD", asset_type="forex"),
            side="sell",
            quantity=0.5,
            order_type="market",
        )
        bad_strat = SimpleNamespace(get_last_price=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
        crypto_payload = serialize_order_for_approval(crypto_order, strategy=bad_strat)
        assert crypto_payload["trade"]["quoteSymbol"] == "USD"
        assert "estimatedNotionalUsd" not in crypto_payload

        # Multi-leg list with qty <= 0 skipped
        zero_order = SimpleNamespace(asset=Asset("SPY"), quantity=0, limit_price=10.0)
        ml_payload = serialize_order_for_approval(
            [opt_order, zero_order],
            is_multileg=True,
            strategy=strat,
            kwargs={"order_type": "LIMIT", "price": 1.25, "duration": "DAY"},
        )
        assert ml_payload["trade"]["orderClass"] == "multileg"
        assert ml_payload["trade"]["orderType"] == "limit"
        assert ml_payload["trade"]["limitPrice"] == 1.25
        assert ml_payload["trade"]["timeInForce"] == "day"
        assert ml_payload["trade"]["symbol"] == "SPY"
        assert len(ml_payload["trade"]["legs"]) == 2

    def test_http_handler_from_env_headers_and_decision_mapping(self, monkeypatch):
        for k in (
            "LUMIBOT_TRADE_APPROVAL_MODE",
            "LUMIBOT_TRADE_APPROVAL_URL",
            "LUMIBOT_TRADE_APPROVAL_TOKEN",
            "BOTSPOT_TRADE_APPROVAL_TOKEN",
            "LUMIBOT_TRADE_APPROVAL_API_KEY",
            "LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS",
        ):
            monkeypatch.delenv(k, raising=False)

        assert HttpOrderApprovalHandler.from_env() is None

        monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
        assert HttpOrderApprovalHandler.from_env() is None  # missing URL

        monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://approve.test/v1/")
        monkeypatch.setenv("BOTSPOT_TRADE_APPROVAL_TOKEN", " tok-1 ")
        monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS", "not-a-float")
        h = HttpOrderApprovalHandler.from_env()
        assert h is not None
        assert h.endpoint_url == "https://approve.test/v1"
        assert h.poll_timeout_seconds == DEFAULT_POLL_TIMEOUT_SECONDS
        assert h._headers() == {"Authorization": "Bearer tok-1"}

        monkeypatch.delenv("BOTSPOT_TRADE_APPROVAL_TOKEN")
        monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_API_KEY", " key-9 ")
        monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS", "30")
        h2 = HttpOrderApprovalHandler.from_env()
        assert h2.poll_timeout_seconds == 30.0
        assert h2._headers() == {"x-api-key": "key-9"}

        h3 = HttpOrderApprovalHandler("https://approve.test")
        assert h3._headers() == {}

        # _decision_from_body branches
        assert h._decision_from_body({"decision": "execute_locally"}).decision == "auto_approved"
        assert h._decision_from_body({"status": "auto_approved"}).decision == "auto_approved"
        d_app = h._decision_from_body(
            {
                "status": "completed",
                "executedByPlatform": True,
                "actionId": "a1",
                "approvalUrl": "https://u",
                "resultResourceId": "ord-1",
                "brokerStatus": "filled",
                "message": "done",
            }
        )
        assert d_app.decision == "approved"
        assert d_app.executed_by_approver is True
        assert d_app.broker_order_id == "ord-1"
        assert h._decision_from_body({"decision": "denied"}).decision == "rejected"
        assert h._decision_from_body({"status": "expired"}).decision == "expired"
        assert h._decision_from_body({"status": "failed", "errorDetails": "err"}).decision == "error"
        assert h._decision_from_body({"status": "awaiting"}).decision == "pending"

    def test_http_handler_call_and_polling(self, monkeypatch):
        order = Order("strat", Asset("AAPL"), 5, Order.OrderSide.BUY, limit_price=100.0)
        logs = []
        strat = SimpleNamespace(log_message=lambda msg, color=None: logs.append((msg, color)))

        # 1. HTTP error on initial POST
        handler = HttpOrderApprovalHandler("https://approve.test/actions", poll_timeout_seconds=10.0)
        monkeypatch.setattr(order_approval, "_http_json_request", lambda *a, **k: (500, {"message": "srv err"}))
        res_err = handler(order, strategy=strat)
        assert res_err.decision == "error" and "srv err" in res_err.message

        # 2. Immediate non-pending or poll_timeout == 0
        handler_no_poll = HttpOrderApprovalHandler("https://approve.test/actions", poll_timeout_seconds=0.0)
        monkeypatch.setattr(
            order_approval,
            "_http_json_request",
            lambda *a, **k: (200, {"status": "pending", "actionId": "act-1", "approvalUrl": "https://u/1"}),
        )
        res_imm = handler_no_poll(order, strategy=strat)
        assert res_imm.decision == "pending" and res_imm.action_id == "act-1"
        assert any("https://u/1" in m for m, _ in logs)

        # 3. Polling loop: 500 error (skipped) -> pending -> approved (preserves action_id & approval_url)
        calls = [
            (200, {"status": "pending", "actionId": "act-2", "approvalUrl": "https://u/2"}),
            (500, {"message": "transient"}),
            (200, {"status": "pending"}),
            (200, {"decision": "approved", "executedByPlatform": True, "orderId": "b-9", "brokerStatus": "filled"}),
        ]
        call_iter = iter(calls)
        monkeypatch.setattr(order_approval, "_http_json_request", lambda *a, **k: next(call_iter))
        now_t = [100.0]
        monkeypatch.setattr(order_approval.time, "monotonic", lambda: now_t[0])
        monkeypatch.setattr(order_approval, "_sleep", lambda s: now_t.__setitem__(0, now_t[0] + s))

        res_polled = handler(order, strategy=strat)
        assert res_polled.decision == "approved"
        assert res_polled.action_id == "act-2"
        assert res_polled.approval_url == "https://u/2"
        assert res_polled.broker_order_id == "b-9"

        # 4. Polling timeout returns initial pending decision
        poll_calls = [(200, {"status": "pending", "actionId": "act-3"})] + [(200, {"status": "pending"})] * 10
        it2 = iter(poll_calls)
        monkeypatch.setattr(order_approval, "_http_json_request", lambda *a, **k: next(it2))
        now_t[0] = 0.0
        handler_short = HttpOrderApprovalHandler("https://approve.test/actions", poll_timeout_seconds=3.0)
        res_to = handler_short(order)
        assert res_to.decision == "pending" and res_to.action_id == "act-3"

        # 5. remaining <= 0 break inside loop
        ticks = iter([0.0, 1.0, 5.0])  # deadline=3.0; while check 1.0 < 3.0; remaining = 3.0 - 5.0 <= 0
        monkeypatch.setattr(order_approval.time, "monotonic", lambda: next(ticks))
        monkeypatch.setattr(
            order_approval,
            "_http_json_request",
            lambda *a, **k: (200, {"status": "pending", "actionId": "act-4"}),
        )
        assert handler_short(order).decision == "pending"

    def test_resolve_handler_and_apply_decision_all_paths(self, monkeypatch):
        # Backtesting strategy or backtesting broker -> always None
        assert resolve_order_approval_handler(SimpleNamespace(is_backtesting=True)) is None
        assert (
            resolve_order_approval_handler(
                SimpleNamespace(is_backtesting=False, broker=SimpleNamespace(IS_BACKTESTING_BROKER=True))
            )
            is None
        )

        # Explicit callable handler
        fn = lambda o, **k: OrderApprovalDecision(decision="approved")
        assert resolve_order_approval_handler(SimpleNamespace(is_backtesting=False, order_approval_handler=fn)) is fn

        # Env fallback
        monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_MODE", "require_approval")
        monkeypatch.setenv("LUMIBOT_TRADE_APPROVAL_URL", "https://approve.test")
        resolved = resolve_order_approval_handler(SimpleNamespace(is_backtesting=False, broker=SimpleNamespace()))
        assert isinstance(resolved, HttpOrderApprovalHandler)

        # _map_broker_status all mappings
        assert order_approval._map_broker_status("fill") == Order.OrderStatus.FILLED
        assert order_approval._map_broker_status("partially_filled") == Order.OrderStatus.PARTIALLY_FILLED
        assert order_approval._map_broker_status("cancelled") == Order.OrderStatus.CANCELED
        assert order_approval._map_broker_status("rejected") == Order.OrderStatus.ERROR
        assert order_approval._map_broker_status("expired") == Order.OrderStatus.EXPIRED
        assert order_approval._map_broker_status("new") == Order.OrderStatus.SUBMITTED

        logs = []
        strat = SimpleNamespace(log_message=lambda msg, color=None: logs.append((msg, color)))

        # None -> coerced to auto_approved
        o1 = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)
        assert apply_order_approval_decision(strat, o1, None) == (True, o1)

        # Dict approved locally
        o2 = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)
        assert apply_order_approval_decision(strat, o2, {"decision": "approved", "actionId": "a1"}) == (True, o2)
        assert o2.approval_action_id == "a1"

        # Approved and executed by approver (list of orders)
        o3a = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)
        o3b = Order("s", Asset("MSFT"), 2, Order.OrderSide.BUY)
        should_submit, out_orders = apply_order_approval_decision(
            strat,
            [o3a, o3b],
            OrderApprovalDecision(
                decision="approved",
                executed_by_approver=True,
                action_id="act-exec",
                approval_url="https://u/e",
                broker_order_id="brk-77",
                broker_status="filled",
            ),
        )
        assert should_submit is False
        assert out_orders[0].status == Order.OrderStatus.FILLED
        assert out_orders[0].identifier == "brk-77"
        assert out_orders[1].approval_url == "https://u/e"

        # Rejected & Expired
        o4 = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)
        should_submit, _ = apply_order_approval_decision(
            strat, o4, OrderApprovalDecision(decision="rejected", message="user said no")
        )
        assert should_submit is False
        assert o4.status == Order.OrderStatus.CANCELED
        assert "user said no" in o4.error

        o5 = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)
        should_submit, _ = apply_order_approval_decision(strat, o5, OrderApprovalDecision(decision="expired"))
        assert should_submit is False
        assert o5.status == Order.OrderStatus.EXPIRED

        # Pending
        o6 = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)
        should_submit, _ = apply_order_approval_decision(
            strat, o6, OrderApprovalDecision(decision="pending", action_id="p1", approval_url="https://u/p1")
        )
        assert should_submit is False
        assert o6.status == Order.OrderStatus.AWAITING_APPROVAL
        assert any("Awaiting owner approval" in m for m, _ in logs)

        # Error -> fail closed
        o7 = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)
        should_submit, _ = apply_order_approval_decision(
            strat, o7, OrderApprovalDecision(decision="error", message="down")
        )
        assert should_submit is False
        assert o7.status == Order.OrderStatus.ERROR
        assert any(c == "red" for _, c in logs)


# =============================================================================
# 3. session_manager tests
# =============================================================================


class TestSessionManager:
    def test_backtesting_session_full_run_and_stop_conditions(self):
        calls = []
        strat = SimpleNamespace(
            datetime=datetime.datetime(2025, 1, 1, 9, 30),
            on_trading_iteration=lambda: calls.append("strat"),
        )
        broker = SimpleNamespace(should_continue=lambda: True)
        executor = SimpleNamespace(
            should_continue=True,
            broker=broker,
            strategy=strat,
            datetime=datetime.datetime(2025, 1, 1, 9, 30),
            is_backtesting_finished=lambda: False,
        )

        sess = BacktestingSession(executor)
        assert sess.get_session_duration() is None
        sess.set_time_parameters(
            datetime.datetime(2025, 1, 1, 9, 30),
            datetime.datetime(2025, 1, 4, 9, 30),
            datetime.timedelta(days=1),
        )
        sess.run_session()
        assert len(calls) == 3
        assert sess.get_session_duration() is not None
        assert sess.should_continue_session() is False  # reached end time

        # Stop condition: executor.should_continue == False
        exec_stop = SimpleNamespace(should_continue=False)
        assert BacktestingSession(exec_stop).should_continue_session() is False

        # Stop condition: broker.should_continue() == False
        exec_brk = SimpleNamespace(broker=SimpleNamespace(should_continue=lambda: False))
        assert BacktestingSession(exec_brk).should_continue_session() is False

        # Stop condition: is_backtesting_finished() == True
        exec_fin = SimpleNamespace(is_backtesting_finished=lambda: True)
        assert BacktestingSession(exec_fin).should_continue_session() is False

    def test_backtesting_session_advance_time_init_fallbacks_and_cycle_paths(self):
        # 1. Init _current_time from strategy.datetime
        s1 = SimpleNamespace(datetime=datetime.datetime(2025, 2, 1))
        e1 = SimpleNamespace(strategy=s1, datetime=datetime.datetime(2025, 2, 1))
        b1 = BacktestingSession(e1)
        assert b1.advance_time() is True
        assert s1.datetime == datetime.datetime(2025, 2, 2)
        assert e1.datetime == datetime.datetime(2025, 2, 2)

        # 2. Init _current_time from executor.datetime
        e2 = SimpleNamespace(datetime=datetime.datetime(2025, 3, 1))
        b2 = BacktestingSession(e2)
        assert b2.advance_time() is True
        assert e2.datetime == datetime.datetime(2025, 3, 2)

        # 3. Init _current_time from datetime.now()
        e3 = SimpleNamespace()
        b3 = BacktestingSession(e3)
        assert b3.advance_time() is True
        assert b3._current_time is not None

        # 4. execute_trading_cycle: executor.on_trading_iteration, no method warning, error propagation
        ran = []
        e_exec = SimpleNamespace(on_trading_iteration=lambda: ran.append(1))
        BacktestingSession(e_exec).execute_trading_cycle()
        assert ran == [1]

        # No iteration method -> warning no-op
        BacktestingSession(SimpleNamespace()).execute_trading_cycle()

        # Exception in cycle propagates out of run_session
        e_err = SimpleNamespace(on_trading_iteration=lambda: (_ for _ in ()).throw(RuntimeError("cycle boom")))
        b_err = BacktestingSession(e_err)
        with pytest.raises(RuntimeError, match="cycle boom"):
            b_err.run_session()

        # set_time_parameters without time_step keeps default
        b_def = BacktestingSession(SimpleNamespace())
        b_def.set_time_parameters(datetime.datetime(2025, 1, 1), datetime.datetime(2025, 1, 2))
        assert b_def._time_step == datetime.timedelta(days=1)

    def test_live_trading_session_all_paths(self, monkeypatch):
        ticks = [True, True, False]
        it_alive = iter(ticks)
        slept = []
        ran = []
        executor = SimpleNamespace(
            is_alive=lambda: next(it_alive),
            datetime=None,
            sleeptime=5,
            safe_sleep=lambda d: slept.append(d),
            on_trading_iteration=lambda: ran.append("live"),
        )
        live = LiveTradingSession(executor)
        live.run_session()
        assert len(ran) == 2
        assert slept == [5, 5]
        assert executor.datetime is not None

        # Without is_alive -> should_continue_session returns True
        minimal_exec = SimpleNamespace()
        live_min = LiveTradingSession(minimal_exec)
        assert live_min.should_continue_session() is True
        assert live_min.advance_time() is True
        live_min.execute_trading_cycle()  # logs warning

        # Fallback to time.sleep(1) when safe_sleep absent
        sys_slept = []
        monkeypatch.setattr(time, "sleep", lambda s: sys_slept.append(s))
        live_min.wait_for_next_cycle()
        assert sys_slept == [1]

        # Exception inside execute_trading_cycle propagates
        live_err = LiveTradingSession(
            SimpleNamespace(on_trading_iteration=lambda: (_ for _ in ()).throw(ValueError("live boom")))
        )
        with pytest.raises(ValueError, match="live boom"):
            live_err.execute_trading_cycle()


# =============================================================================
# 4. scheduled_timing tests
# =============================================================================


class TestScheduledRunTiming:
    def test_helpers_record_and_write(self, monkeypatch, tmp_path):
        for k in (
            "LUMIBOT_SCHEDULED_EXECUTION",
            "LUMIBOT_SCHEDULED_TARGET_RUN_AT",
            "LUMIBOT_SCHEDULED_TIMING_FILE",
            "LUMIBOT_SCHEDULED_MAX_TARGET_DRIFT_MS",
            "LUMIBOT_SCHEDULED_POST_ITERATION_SECONDS",
        ):
            monkeypatch.delenv(k, raising=False)

        logger = logging.getLogger("test_sched")
        sched = ScheduledRunTiming(logger=logger)

        assert sched.truthy("true") is True
        assert sched.truthy("YES") is True
        assert sched.truthy("0") is False
        assert sched.exact_enabled() is False

        assert sched.parse_datetime(None) is None
        assert sched.parse_datetime("") is None
        dt_z = sched.parse_datetime("2025-05-01T13:30:00Z")
        assert dt_z.tzinfo == datetime.timezone.utc
        dt_naive = sched.parse_datetime("2025-05-01T13:30:00")
        assert dt_naive.tzinfo == datetime.timezone.utc

        assert sched.now_utc().tzinfo == datetime.timezone.utc
        assert sched.iso(None) is None
        assert sched.iso(datetime.datetime(2025, 5, 1, 13, 30)).endswith("Z")
        assert sched.iso(dt_z) == "2025-05-01T13:30:00Z"

        monkeypatch.setenv("TEST_INT_ENV", "42")
        assert sched.int_env("TEST_INT_ENV", 10) == 42
        monkeypatch.setenv("TEST_INT_ENV", "bad")
        assert sched.int_env("TEST_INT_ENV", 10) == 10
        assert sched.timing_path() is None

        # record when disabled -> no-op
        sched.record(status="ignored")
        assert sched._timing == {}

        # record when enabled without target -> exact_timing_verified=False; write with no path -> no-op
        monkeypatch.setenv("LUMIBOT_SCHEDULED_EXECUTION", "1")
        sched.record(status="started", skipped=None)
        assert sched._timing == {"status": "started", "exact_timing_verified": False}

        # write to tmp file
        out_file = tmp_path / "sub" / "timing.json"
        monkeypatch.setenv("LUMIBOT_SCHEDULED_TIMING_FILE", str(out_file))
        sched.write()
        saved = json.loads(out_file.read_text(encoding="utf-8"))
        assert saved["status"] == "started"

        # write error path with logger and without logger
        bad_path = tmp_path / "as_file"
        bad_path.write_text("x", encoding="utf-8")
        monkeypatch.setenv("LUMIBOT_SCHEDULED_TIMING_FILE", str(bad_path / "nested.json"))
        sched.write()  # logs warning, does not raise
        ScheduledRunTiming(logger=None).write()

    def test_wait_until_target_paths(self, monkeypatch, tmp_path):
        timing_file = tmp_path / "t.json"
        monkeypatch.setenv("LUMIBOT_SCHEDULED_TIMING_FILE", str(timing_file))
        sched = ScheduledRunTiming()

        # Disabled -> returns True immediately
        monkeypatch.delenv("LUMIBOT_SCHEDULED_EXECUTION", raising=False)
        assert sched.wait_until_target() is True

        # Enabled with target: sleep in two steps (> 0.05 and <= 0.05) then reach target on time
        target = datetime.datetime(2025, 5, 1, 13, 30, 0, tzinfo=datetime.timezone.utc)
        monkeypatch.setenv("LUMIBOT_SCHEDULED_EXECUTION", "true")
        monkeypatch.setenv("LUMIBOT_SCHEDULED_TARGET_RUN_AT", "2025-05-01T13:30:00Z")
        monkeypatch.setenv("LUMIBOT_SCHEDULED_MAX_TARGET_DRIFT_MS", "500")

        now_values = iter(
            [
                target - datetime.timedelta(seconds=2.0),  # wait_started
                target - datetime.timedelta(seconds=0.5),  # > 0.05
                target - datetime.timedelta(seconds=0.02),  # <= 0.05
                target + datetime.timedelta(milliseconds=10),  # <= 0 -> break
                target + datetime.timedelta(milliseconds=15),  # wait_finished
            ]
        )
        mono_values = iter([10.0, 10.5])
        slept = []
        assert (
            sched.wait_until_target(
                now_utc=lambda: next(now_values),
                monotonic=lambda: next(mono_values),
                sleep=lambda s: slept.append(s),
            )
            is True
        )
        assert len(slept) == 2
        saved = json.loads(timing_file.read_text(encoding="utf-8"))
        assert saved["status"] == "target_reached"
        assert saved["exact_timing_verified"] is True

        # Missed target -> logs red message and returns False
        logs = []
        now_missed = iter(
            [
                target + datetime.timedelta(seconds=2),  # wait_started
                target + datetime.timedelta(seconds=2),  # remaining <= 0
                target + datetime.timedelta(seconds=2),  # wait_finished -> 2000ms > 500ms
            ]
        )
        mono_missed = iter([20.0, 20.0])
        assert (
            sched.wait_until_target(
                now_utc=lambda: next(now_missed),
                monotonic=lambda: next(mono_missed),
                sleep=lambda s: None,
                log_message=lambda msg, color=None: logs.append((msg, color)),
            )
            is False
        )
        assert logs and logs[0][1] == "red"
        assert json.loads(timing_file.read_text(encoding="utf-8"))["status"] == "missed_target"

        # parse_datetime returns None -> returns True
        monkeypatch.setattr(sched, "parse_datetime", lambda raw: None)
        assert sched.wait_until_target() is True

    def test_drain_after_iteration_paths(self, monkeypatch, tmp_path):
        timing_file = tmp_path / "drain.json"
        monkeypatch.setenv("LUMIBOT_SCHEDULED_EXECUTION", "1")
        monkeypatch.setenv("LUMIBOT_SCHEDULED_TIMING_FILE", str(timing_file))
        monkeypatch.setenv("LUMIBOT_SCHEDULED_POST_ITERATION_SECONDS", "0")
        sched = ScheduledRunTiming()
        stop = threading.Event()
        processed = []

        # 1. Immediate return when post_iteration_seconds == 0 and no pending work
        sched.drain_after_iteration(stop, lambda: processed.append(1))
        assert processed == []

        # 2. Normal drain with pending work finishing and post_iteration_seconds > 0
        monkeypatch.setenv("LUMIBOT_SCHEDULED_POST_ITERATION_SECONDS", "1")
        now_t = [0.0]
        pending_seq = iter([{"orders": 1}, False, False])
        slept = []
        sched.drain_after_iteration(
            stop,
            lambda: processed.append(1),
            now_utc=lambda: datetime.datetime(2025, 5, 1, 13, 30, tzinfo=datetime.timezone.utc),
            monotonic=lambda: now_t[0],
            sleep=lambda s: (slept.append(s), now_t.__setitem__(0, now_t[0] + max(s, 0.5))),
            pending_work=lambda: next(pending_seq, False),
            work_timeout_seconds=lambda: 5,
        )
        assert len(processed) >= 2
        assert slept
        assert json.loads(timing_file.read_text(encoding="utf-8"))["status"] == "drained"

        # 3. TimeoutError when pending work never clears
        now_t[0] = 0.0
        with pytest.raises(TimeoutError, match="did not finish before its deadline"):
            sched.drain_after_iteration(
                stop,
                lambda: None,
                now_utc=lambda: datetime.datetime(2025, 5, 1, 13, 30, tzinfo=datetime.timezone.utc),
                monotonic=lambda: now_t[0],
                sleep=lambda s: now_t.__setitem__(0, now_t[0] + 1.0),
                pending_work=lambda: {"smart_limit": 1},
                work_timeout_seconds=lambda: 2,
            )
        assert json.loads(timing_file.read_text(encoding="utf-8"))["status"] == "drain_failed"

        # 4. InterruptedError before process_queue
        stop.set()
        with pytest.raises(InterruptedError):
            sched.drain_after_iteration(
                stop,
                lambda: None,
                now_utc=lambda: datetime.datetime(2025, 5, 1, 13, 30, tzinfo=datetime.timezone.utc),
                monotonic=lambda: 0.0,
                sleep=lambda s: None,
                pending_work=lambda: True,
            )
        assert json.loads(timing_file.read_text(encoding="utf-8"))["status"] == "drain_interrupted"

        # 5. InterruptedError set DURING process_queue
        stop2 = threading.Event()
        with pytest.raises(InterruptedError):
            sched.drain_after_iteration(
                stop2,
                lambda: stop2.set(),
                now_utc=lambda: datetime.datetime(2025, 5, 1, 13, 30, tzinfo=datetime.timezone.utc),
                monotonic=lambda: 0.0,
                sleep=lambda s: None,
                pending_work=lambda: True,
            )
        assert json.loads(timing_file.read_text(encoding="utf-8"))["status"] == "drain_interrupted"
