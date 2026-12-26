"""Targeted offline unit tests closing coverage gaps in lumibot/tools/ibkr_helper.py."""

from __future__ import annotations

import io
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import numpy as np
import pandas as pd
import pytest

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.entities import Asset
from lumibot.tools import ibkr_helper
from lumibot.tools.backtest_cache import CacheMode
from lumibot.tools.data_downloader_queue_client import DownloaderQueueTimeout
from lumibot.tools.ibkr_equity_basis import EquityBasisSnapshot
from lumibot.tools.ibkr_history_health import (
    HistoryOutcome,
    reset_ibkr_history_health_for_testing,
)
from lumibot.tools.ibkr_secdef import IbkrFuturesExchangeAmbiguousError


@pytest.fixture(scope="module", autouse=True)
def _block_ibkr_network_for_module():
    """Install module-scoped offline network guards BEFORE any function-scoped monkeypatch.

    Module scope guarantees pytest tears down every test's function-scoped monkeypatch
    (restoring these guards) BEFORE this fixture tears down (restoring the real
    queue_request / YahooHelper.get_symbol_data) so guards can never leak into later files.
    """
    from lumibot.tools.yahoo_helper import YahooHelper

    mp = pytest.MonkeyPatch()
    mp.setattr(
        ibkr_helper,
        "queue_request",
        Mock(side_effect=AssertionError("Unexpected live queue_request in offline unit test")),
    )
    mp.setattr(
        YahooHelper,
        "get_symbol_data",
        staticmethod(Mock(side_effect=AssertionError("Unexpected live YahooHelper.get_symbol_data in offline unit test"))),
    )
    try:
        yield
    finally:
        mp.undo()


@pytest.fixture(autouse=True)
def _isolate_ibkr_state(tmp_path):
    """Keep all ibkr_helper tests isolated in tmp_path with clean module-level caches."""
    orig_cache_folder = ibkr_helper.LUMIBOT_CACHE_FOLDER
    reset_ibkr_history_health_for_testing()
    ibkr_helper.LUMIBOT_CACHE_FOLDER = tmp_path.as_posix()

    # Reset module-level caches/state before and after each test
    def _clear_all():
        ibkr_helper._FUTURES_EXCHANGE_CACHE.clear()
        ibkr_helper._FUTURES_EXCHANGE_FALLBACK_THIS_RUN.clear()
        ibkr_helper._FUTURES_EXCHANGE_CACHE_LOADED = False
        ibkr_helper._NEGATIVE_CONID_CACHE.clear()
        ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = False
        ibkr_helper._IBKR_EQUITY_ACTIONS_CACHE.clear()
        ibkr_helper._IBKR_EQUITY_BASIS_CACHE.clear()
        ibkr_helper._RUNTIME_CONID_CACHE.clear()
        ibkr_helper._RUNTIME_HISTORY_NO_DATA_WINDOWS.clear()
        ibkr_helper._RUNTIME_ATTEMPTED_HISTORY_SEGMENTS.clear()
        ibkr_helper._RUNTIME_EMPTY_TAIL_STREAK.clear()
        ibkr_helper._RUNTIME_DAILY_GAP_CHECKED_WINDOWS.clear()
        ibkr_helper._RUNTIME_DAILY_GAP_REPAIR_PAUSED_UNTIL = 0.0
        ibkr_helper._RUNTIME_HOURLY_GAP_CHECKED_SERIES.clear()
        ibkr_helper._RUNTIME_MINUTE_GAP_CHECKED_SERIES.clear()
        ibkr_helper._RUNTIME_MINUTE_GAP_FAILED_SESSIONS.clear()
        ibkr_helper._RUNTIME_MINUTE_GAP_REPAIR_STOPPED.clear()
        ibkr_helper._RUNTIME_MINUTE_GAP_LAST_WARNING.clear()
        ibkr_helper._DISABLE_CONIDS_REMOTE_UPLOAD = False
        ibkr_helper._LOGGED_CONIDS_REMOTE_UPLOAD_DISABLE = False
        ibkr_helper._LOGGED_HISTORY_ALIASES.clear()
        ibkr_helper._RUNTIME_UNRESOLVED_ROLL_SEGMENTS.clear()
        ibkr_helper._LOGGED_CONT_FUTURE_PREFIX_WARNINGS.clear()
        ibkr_helper._LOGGED_CONT_FUTURE_EMPTY_WARNINGS.clear()
        if hasattr(ibkr_helper, "_CONTRACT_INFO_MEMO"):
            ibkr_helper._CONTRACT_INFO_MEMO.clear()

    _clear_all()
    try:
        yield
    finally:
        ibkr_helper.LUMIBOT_CACHE_FOLDER = orig_cache_folder
        _clear_all()
        reset_ibkr_history_health_for_testing()


def _make_basis(coverage: str = "2026-10-09", split_rows=None) -> EquityBasisSnapshot:
    if split_rows is not None:
        ledger = pd.DataFrame(split_rows)
    else:
        ledger = pd.DataFrame(columns=["Dividends", "Stock Splits"])
    return EquityBasisSnapshot.from_verified_actions(
        ledger,
        as_of=pd.Timestamp("2026-10-10T17:00Z"),
        coverage_through=coverage,
    )


def _sample_ohlcv(times, close_val=100.0, **extra) -> pd.DataFrame:
    idx = pd.DatetimeIndex(times)
    data = {
        "open": [close_val] * len(idx),
        "high": [close_val + 1.0] * len(idx),
        "low": [close_val - 1.0] * len(idx),
        "close": [close_val] * len(idx),
        "volume": [100.0] * len(idx),
    }
    data.update(extra)
    return pd.DataFrame(data, index=idx)


# ---------------------------------------------------------------------------
# 1. Asset Normalization, Aliasing, Exchange & Negative Conid Caches, Dates
# ---------------------------------------------------------------------------

def test_normalization_aliasing_and_exchange_cache_errors(monkeypatch, tmp_path):
    assert ibkr_helper._normalize_asset_type("AssetType.STOCK") == "stock"
    aliased, label = ibkr_helper._alias_asset_for_ibkr_history(Asset("SPXW", asset_type=Asset.AssetType.INDEX))
    assert aliased.symbol == "SPX" and label == "SPXW->SPX"

    # _load_futures_exchange_cache: corrupt JSON, non-dict JSON, blank keys/vals
    exch_file = ibkr_helper._futures_exchange_cache_file()
    exch_file.parent.mkdir(parents=True, exist_ok=True)
    exch_file.write_text("{corrupt json", encoding="utf-8")
    ibkr_helper._FUTURES_EXCHANGE_CACHE_LOADED = False
    ibkr_helper._load_futures_exchange_cache()
    assert ibkr_helper._FUTURES_EXCHANGE_CACHE == {}

    exch_file.write_text('["not-a-dict"]', encoding="utf-8")
    ibkr_helper._FUTURES_EXCHANGE_CACHE_LOADED = False
    ibkr_helper._load_futures_exchange_cache()
    assert ibkr_helper._FUTURES_EXCHANGE_CACHE == {}

    exch_file.write_text(json.dumps({"": "CME", "ES": "", "NQ": "cme"}), encoding="utf-8")
    ibkr_helper._FUTURES_EXCHANGE_CACHE_LOADED = False
    ibkr_helper._load_futures_exchange_cache()
    assert ibkr_helper._FUTURES_EXCHANGE_CACHE == {"NQ": "CME"}

    # _persist_futures_exchange_cache: write error & on_local_update error
    bad_cache = SimpleNamespace(
        ensure_local_file=Mock(side_effect=RuntimeError("dl err")),
        on_local_update=Mock(side_effect=RuntimeError("up err")),
    )
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: bad_cache)
    ibkr_helper._persist_futures_exchange_cache()  # swallows on_local_update error

    monkeypatch.setattr(ibkr_helper, "_futures_exchange_cache_file", lambda: tmp_path)  # directory -> write fails
    ibkr_helper._persist_futures_exchange_cache()  # swallows write error


def test_negative_conid_cache_load_record_clear_and_dates(monkeypatch, tmp_path):
    bad_cache = SimpleNamespace(
        ensure_local_file=Mock(side_effect=RuntimeError("ensure fail")),
        on_local_update=Mock(side_effect=RuntimeError("upload fail")),
    )
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: bad_cache)

    neg_file = ibkr_helper._negative_conid_cache_file()
    neg_file.parent.mkdir(parents=True, exist_ok=True)

    # 1) Corrupt JSON -> {}
    neg_file.write_text("{bad", encoding="utf-8")
    ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = False
    ibkr_helper._load_negative_conid_cache()
    assert ibkr_helper._NEGATIVE_CONID_CACHE == {}

    # 2) Non-dict JSON -> early return
    neg_file.write_text("[1, 2]", encoding="utf-8")
    ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = False
    ibkr_helper._load_negative_conid_cache()
    assert ibkr_helper._NEGATIVE_CONID_CACHE == {}

    # 3) Mixed entries: empty key, non-dict val, bad ts, expired ts, valid fresh ts -> triggers rewrite (changed=True)
    now_ts = time.time()
    payload = {
        "": {"ts": now_ts},
        "non_dict": "bad",
        "bad_ts": {"ts": "not-a-float"},
        "expired_key": {"ts": 1.0, "reason": "old"},
        "fresh_key": {"ts": now_ts, "reason": "ok", "lookup_version": ibkr_helper.IBKR_CONID_NEGATIVE_LOOKUP_VERSION},
    }
    neg_file.write_text(json.dumps(payload), encoding="utf-8")
    ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = False
    ibkr_helper._load_negative_conid_cache()
    assert list(ibkr_helper._NEGATIVE_CONID_CACHE.keys()) == ["fresh_key"]

    # Reload with no expired entries -> changed=False branch
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()
    ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = False
    ibkr_helper._load_negative_conid_cache()
    assert "fresh_key" in ibkr_helper._NEGATIVE_CONID_CACHE

    # Also exercise write failure when changed=True inside _load_negative_conid_cache
    neg_file.write_text(json.dumps({"old": {"ts": 1.0}}), encoding="utf-8")
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()
    ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = False
    orig_write_text = Path.write_text
    monkeypatch.setattr(Path, "write_text", Mock(side_effect=OSError("disk full")))
    ibkr_helper._load_negative_conid_cache()
    monkeypatch.setattr(Path, "write_text", orig_write_text)

    # _negative_conid_entry_is_current with non-float ts
    assert ibkr_helper._negative_conid_entry_is_current({"ts": "bad"}) is False

    # _record_negative_conid & _clear_negative_conid: empty key, on_local_update fail, write fail
    ibkr_helper._record_negative_conid(key="", reason="r", message="m")
    ibkr_helper._clear_negative_conid(key="")

    ibkr_helper._record_negative_conid(key="k1", reason="r", message="m")
    assert "k1" in ibkr_helper._NEGATIVE_CONID_CACHE
    ibkr_helper._clear_negative_conid(key="k1")
    assert "k1" not in ibkr_helper._NEGATIVE_CONID_CACHE

    # Write failure in _record_negative_conid and _clear_negative_conid
    ibkr_helper._NEGATIVE_CONID_CACHE["k2"] = {"ts": now_ts}
    monkeypatch.setattr(ibkr_helper, "_negative_conid_cache_file", lambda: tmp_path)
    ibkr_helper._record_negative_conid(key="k3", reason="r", message="m")
    ibkr_helper._clear_negative_conid(key="k2")

    # Date helpers
    assert ibkr_helper._date_from_yyyymmdd("202501") is None
    assert ibkr_helper._date_from_yyyymmdd("20250230") is None
    assert ibkr_helper._expiration_date_only(datetime(2025, 6, 20, 12, 0)) == date(2025, 6, 20)
    assert ibkr_helper._is_future_or_current_expiration(None) is False


def test_futures_exchange_resolution_and_ambiguity(monkeypatch):
    with pytest.raises(RuntimeError):
        ibkr_helper._resolve_futures_exchange("")

    monkeypatch.setattr(ibkr_helper, "queue_request", Mock(return_value=None))
    with pytest.raises(RuntimeError):
        ibkr_helper._resolve_futures_exchange("ES")

    # _auto_futures_exchange re-raises IbkrFuturesExchangeAmbiguousError
    monkeypatch.setattr(
        ibkr_helper,
        "_resolve_futures_exchange",
        Mock(side_effect=IbkrFuturesExchangeAmbiguousError("ambiguous")),
    )
    with pytest.raises(IbkrFuturesExchangeAmbiguousError):
        ibkr_helper._auto_futures_exchange(Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 9, 19)))

    # _auto_futures_exchange with blank symbol root -> fallback without caching empty root
    monkeypatch.setattr(ibkr_helper, "_resolve_futures_exchange", Mock(side_effect=RuntimeError("down")))
    assert ibkr_helper._auto_futures_exchange(SimpleNamespace(symbol="")) == "CME"
    assert "" not in ibkr_helper._FUTURES_EXCHANGE_FALLBACK_THIS_RUN


# ---------------------------------------------------------------------------
# 2. Session Calendars, Closed Intervals, Lookbacks & Cursor Helpers
# ---------------------------------------------------------------------------

def test_closed_intervals_holidays_and_closed_futures_mark(monkeypatch):
    # _us_futures_closed_interval: naive datetimes (Saturday -> Sunday morning) & exception paths
    assert ibkr_helper._us_futures_closed_interval(datetime(2025, 7, 19, 10, 0), datetime(2025, 7, 19, 14, 0)) is True
    assert ibkr_helper._us_futures_closed_interval("bad", "bad") is False  # type: ignore[arg-type]

    # _futures_exchange_holiday_closed_interval: naive, reversed, >7d, and exception
    assert ibkr_helper._futures_exchange_holiday_closed_interval("ES", datetime(2025, 7, 4, 10, 0), datetime(2025, 7, 4, 12, 0)) is False
    t0 = datetime(2025, 7, 4, 10, 0, tzinfo=timezone.utc)
    assert ibkr_helper._futures_exchange_holiday_closed_interval("ES", t0, t0 - timedelta(hours=1)) is False
    assert ibkr_helper._futures_exchange_holiday_closed_interval("ES", t0, t0 + timedelta(days=10)) is False
    monkeypatch.setattr(ibkr_helper, "_futures_holiday_session_bounds", Mock(side_effect=RuntimeError("cal err")))
    assert ibkr_helper._futures_exchange_holiday_closed_interval("ES", t0, t0 + timedelta(hours=2)) is False

    # closed_futures_mark edge cases
    assert ibkr_helper.closed_futures_mark(pd.DataFrame(), timestep="minute", when=t0) is None
    df_min = _sample_ohlcv([pd.Timestamp("2025-07-18 16:59", tz="America/New_York")], close_val=5000.0)
    assert ibkr_helper.closed_futures_mark(df_min, timestep="day", when=datetime(2025, 7, 19, 12, 0, tzinfo=timezone.utc)) is None
    df_miss = df_min.copy()
    df_miss["missing"] = True
    assert ibkr_helper.closed_futures_mark(df_miss, timestep="minute", when=datetime(2025, 7, 19, 12, 0, tzinfo=timezone.utc)) is None
    df_bad_close = df_min.copy()
    df_bad_close["close"] = "not-a-float"
    assert ibkr_helper.closed_futures_mark(df_bad_close, timestep="minute", when=datetime(2025, 7, 19, 12, 0, tzinfo=timezone.utc)) is None


def test_equity_and_futures_lookbacks_and_cursor_helpers(monkeypatch):
    # _us_equity_session_bounds_for_year empty schedule
    ibkr_helper._us_equity_session_bounds_for_year.cache_clear()
    empty_cal = SimpleNamespace(schedule=Mock(return_value=pd.DataFrame()))
    monkeypatch.setattr(ibkr_helper, "get_market_calendar", lambda name, fn: empty_cal)
    opens, closes = ibkr_helper._us_equity_session_bounds_for_year(1910, False)
    assert len(opens) == 0 and len(closes) == 0
    ibkr_helper._us_equity_session_bounds_for_year.cache_clear()
    monkeypatch.undo()

    # _equity_history_start_for_bars: naive end_dt, length=0, and year < 1900 overflow
    res_zero = ibkr_helper._equity_history_start_for_bars(datetime(2025, 6, 10, 12, 0), 0, "day", include_after_hours=False)
    assert isinstance(res_zero, datetime)

    monkeypatch.setattr(ibkr_helper, "_us_equity_session_bounds_for_year", lambda y, e: (np.array([], dtype="int64"), np.array([], dtype="int64")))
    with pytest.raises(ValueError):
        ibkr_helper._equity_history_start_for_bars(datetime(1902, 1, 5, 12, 0, tzinfo=timezone.utc), 5, "day", include_after_hours=False)

    # _us_equity_closed_interval with empty year bounds, naive datetimes, and exception
    assert ibkr_helper._us_equity_closed_interval(datetime(2025, 7, 19, 10, 0), datetime(2025, 7, 19, 12, 0), include_after_hours=False) is True
    assert ibkr_helper._us_equity_closed_interval("bad", "bad", include_after_hours=False) is False  # type: ignore[arg-type]

    # _futures_history_start_for_bars_uncached exceeding 50-year calendar
    with pytest.raises(ValueError):
        ibkr_helper._futures_history_start_for_bars_uncached(
            datetime(2025, 6, 10, 12, 0, tzinfo=timezone.utc), 10_000_000, "day"
        )

    # _period_to_timedelta & _smaller_daily_period_after_chart_unavailable
    assert ibkr_helper._period_to_timedelta("0d") is None
    assert ibkr_helper._period_to_timedelta("10weeks") is None
    assert ibkr_helper._smaller_daily_period_after_chart_unavailable(
        asset_type="stock", bar="1d", period="bad", exc=RuntimeError("Chart data unavailable")
    ) is None

    # _cursor_before_closed_equity_page: bad period, closed pages skipped, and all 64 pages closed
    cur = datetime(2025, 7, 20, 12, 0, tzinfo=timezone.utc)
    assert ibkr_helper._cursor_before_closed_equity_page(
        asset_type="stock", bar="1min", period="bad", cursor_end=cur, include_after_hours=False
    ) is None
    # With mocked empty calendar bounds, all 64 steps are closed -> returns page_end (line 979)
    res_64 = ibkr_helper._cursor_before_closed_equity_page(
        asset_type="stock", bar="1min", period="1h", cursor_end=cur, include_after_hours=False
    )
    assert res_64 == cur - timedelta(hours=64)

    # Now restore real calendar and test closed-then-open transition (line 970)
    monkeypatch.undo()
    ibkr_helper._us_equity_session_bounds_for_year.cache_clear()
    # Sunday 12:00 ET with 10h pages steps back over Saturday/Sunday into Friday trading hours
    sun_et = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 7, 20, 12, 0)).astimezone(timezone.utc)
    stepped = ibkr_helper._cursor_before_closed_equity_page(
        asset_type="stock", bar="1min", period="10h", cursor_end=sun_et, include_after_hours=False
    )
    assert stepped is not None and stepped < sun_et

    # _cursor_before_closed_futures_page: bad period & 64 closed steps
    assert ibkr_helper._cursor_before_closed_futures_page(
        asset_type="future", bar="1min", period="bad", cursor_end=sun_et
    ) is None
    monkeypatch.setattr(ibkr_helper, "_us_futures_closed_interval", lambda s, e: True)
    res_fut_64 = ibkr_helper._cursor_before_closed_futures_page(
        asset_type="future", bar="1min", period="1h", cursor_end=sun_et
    )
    assert res_fut_64 == sun_et - timedelta(hours=64)
    monkeypatch.undo()

    # _previous_close_if_only_session_start_is_open: naive end, outside session, exception
    assert ibkr_helper._previous_close_if_only_session_start_is_open(
        page_start=datetime(2025, 7, 19, 10, 0),
        page_end=datetime(2025, 7, 19, 12, 0),
        extended=False,
    ) is None
    assert ibkr_helper._previous_close_if_only_session_start_is_open(
        page_start="bad", page_end="bad", extended=False  # type: ignore[arg-type]
    ) is None

    # _last_finished_us_equity_session_close: idx < 0 & exception
    monkeypatch.setattr(ibkr_helper, "_us_equity_session_bounds_for_year", lambda y, e: (np.array([], dtype="int64"), np.array([], dtype="int64")))
    assert ibkr_helper._last_finished_us_equity_session_close(datetime(2025, 7, 19, 12, 0, tzinfo=timezone.utc)) is None
    assert ibkr_helper._last_finished_us_equity_session_close("bad") is None  # type: ignore[arg-type]

    # _previous_equity_session_close_before: naive earliest, idx < 0, open_idx < 0, naive page_start, exception
    assert ibkr_helper._previous_equity_session_close_before(
        asset_type="stock", bar="1min", earliest=datetime(2025, 7, 18, 10, 0), include_after_hours=False
    ) is None
    monkeypatch.undo()
    ibkr_helper._us_equity_session_bounds_for_year.cache_clear()
    # Inside trading session with naive page_start before session open -> returns previous close
    in_session = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 7, 18, 10, 0))
    prev_c = ibkr_helper._previous_equity_session_close_before(
        asset_type="stock",
        bar="1min",
        earliest=in_session.replace(tzinfo=None),
        include_after_hours=False,
        page_start=datetime(2025, 7, 18, 10, 0),  # UTC 10:00 = 06:00 ET <= 09:30 ET open
    )
    assert prev_c is not None
    assert ibkr_helper._previous_equity_session_close_before(
        asset_type="stock", bar="1min", earliest="bad", include_after_hours=False  # type: ignore[arg-type]
    ) is None


# ---------------------------------------------------------------------------
# 3. get_price_data: String Asset, Reversed Dates, SPXW Alias, Cache Bid/Ask,
#    Basis Mismatch, Negative Cache, Futures Bid/Ask Augmentation, Daily Align
# ---------------------------------------------------------------------------

def test_get_price_data_edge_branches_and_cache_paths(monkeypatch, tmp_path):
    basis_a = _make_basis("2026-10-09")
    basis_b = _make_basis(
        "2026-10-09",
        split_rows=pd.DataFrame(
            {"Dividends": [0.0], "Stock Splits": [2.0]},
            index=pd.DatetimeIndex([pd.Timestamp("2025-05-01", tz=LUMIBOT_DEFAULT_PYTZ)]),
        ),
    )
    monkeypatch.setattr(ibkr_helper, "_get_current_equity_basis", lambda _: basis_a)
    monkeypatch.setenv("IBKR_HISTORY_SOURCE", "none")

    # 1) Equity split basis mismatch raises RuntimeError (line 1506) + IBKR_HISTORY_SOURCE="none" (1260->1263)
    with pytest.raises(RuntimeError, match="split basis changed"):
        ibkr_helper.get_price_data(
            asset="AAPL",  # string asset coerced (1222)
            quote=None,
            timestep="day",
            start_dt=datetime(2025, 6, 5, tzinfo=timezone.utc),  # reversed start > end (1227)
            end_dt=datetime(2025, 6, 2, tzinfo=timezone.utc),
            source="Trades",
            equity_basis=basis_b,
        )
    monkeypatch.delenv("IBKR_HISTORY_SOURCE", raising=False)

    # 2) SPXW index alias (logs once, skips duplicate on second call) + LUMIBOT_CACHE_MISS_DEBUG
    monkeypatch.setenv("LUMIBOT_CACHE_MISS_DEBUG", "1")
    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 999)
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_request",
        Mock(return_value={"volumeFactor": 1, "data": [{"t": 1749043800000, "o": 5000, "h": 5010, "l": 4990, "c": 5005, "v": 1}]}),
    )
    spxw = Asset("SPXW", asset_type=Asset.AssetType.INDEX)
    t1 = datetime(2025, 6, 4, 13, 0, tzinfo=timezone.utc)
    t2 = datetime(2025, 6, 4, 14, 0, tzinfo=timezone.utc)
    df1 = ibkr_helper.get_price_data(asset=spxw, quote=None, timestep="minute", start_dt=t1, end_dt=t2)
    assert not df1.empty
    assert "SPXW->SPX:minute" in ibkr_helper._LOGGED_HISTORY_ALIASES
    # Second call hits already-logged alias branch (1234->1238)
    ibkr_helper.get_price_data(asset=spxw, quote=None, timestep="minute", start_dt=t1, end_dt=t2)

    # 3) Option asset defaults history_source="Midpoint" (1272) & cache with bid-only / ask-only fills missing side (1556, 1562)
    opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 7, 18), strike=150.0, right="call")
    opt_cache_file = ibkr_helper._cache_file_for(
        asset=opt, quote=None, timestep="minute", exchange="SMART", source="Midpoint", include_after_hours=True
    )
    # Write parquet with bid present, ask absent
    df_bid_only = _sample_ohlcv([pd.Timestamp(t1).tz_convert(LUMIBOT_DEFAULT_PYTZ), pd.Timestamp(t2).tz_convert(LUMIBOT_DEFAULT_PYTZ)], close_val=5.0, bid=[4.9, 4.9])
    ibkr_helper._write_cache_frame(opt_cache_file, df_bid_only)
    out_opt = ibkr_helper.get_price_data(asset=opt, quote=None, timestep="minute", start_dt=t1, end_dt=t2, exchange="SMART")
    assert "ask" in out_opt.columns and float(out_opt["ask"].iloc[0]) == pytest.approx(5.0)

    # Write parquet with ask present, bid absent
    df_ask_only = _sample_ohlcv([pd.Timestamp(t1).tz_convert(LUMIBOT_DEFAULT_PYTZ), pd.Timestamp(t2).tz_convert(LUMIBOT_DEFAULT_PYTZ)], close_val=5.0, ask=[5.1, 5.1])
    ibkr_helper._write_cache_frame(opt_cache_file, df_ask_only)
    out_opt2 = ibkr_helper.get_price_data(asset=opt, quote=None, timestep="minute", start_dt=t1, end_dt=t2, exchange="SMART")
    assert "bid" in out_opt2.columns and float(out_opt2["bid"].iloc[0]) == pytest.approx(5.0)

    # 4) Disjoint cache fetch (1758) + terminal persist_negative_cache error (1861-1900)
    monkeypatch.setattr(
        ibkr_helper,
        "_fetch_history_between_dates",
        Mock(side_effect=ibkr_helper.IbkrFuturesConidLookupError("no conid")),
    )
    t_far_start = datetime(2025, 1, 2, 14, 0, tzinfo=timezone.utc)
    t_far_end = datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc)
    out_disjoint = ibkr_helper.get_price_data(asset=opt, quote=None, timestep="minute", start_dt=t_far_start, end_dt=t_far_end, exchange="SMART")
    assert out_disjoint.empty

    # 5) Daily stock/index cache misaligned timestamps re-aligned & saved (2085-2088)
    spx = Asset("SPX", asset_type=Asset.AssetType.INDEX)
    daily_cf = ibkr_helper._cache_file_for(
        asset=spx, quote=None, timestep="day", exchange="CBOE", source="Midpoint", include_after_hours=True
    )
    # Midnight timestamps instead of 16:00 session close -> triggers alignment write
    df_misaligned = _sample_ohlcv(
        [pd.Timestamp("2025-06-03 00:00", tz=LUMIBOT_DEFAULT_PYTZ), pd.Timestamp("2025-06-04 00:00", tz=LUMIBOT_DEFAULT_PYTZ)],
        close_val=5900.0,
    )
    ibkr_helper._write_cache_frame(daily_cf, df_misaligned)
    monkeypatch.setattr(ibkr_helper, "frame_covers_requested_window", Mock(side_effect=RuntimeError("cov err")))
    out_spx_d = ibkr_helper.get_price_data(
        asset=spx,
        quote=None,
        timestep="day",
        start_dt=datetime(2025, 6, 3, 0, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 5, 0, 0, tzinfo=timezone.utc),
        exchange="CBOE",
    )
    assert not out_spx_d.empty and out_spx_d.index[0].hour == 16


def test_get_price_data_cont_future_metadata_and_futures_bid_ask_augmentation(monkeypatch):
    # 1) cont_future copies multiplier & min_tick, skips degenerate segment, returns empty when no frames
    cf = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    seg1 = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20), multiplier=5)
    setattr(seg1, "min_tick", 0.25)
    t_start = datetime(2025, 6, 2, 14, 0, tzinfo=timezone.utc)
    t_end = datetime(2025, 6, 2, 16, 0, tzinfo=timezone.utc)

    monkeypatch.setattr(
        ibkr_helper,
        "_resolve_cont_future_segments",
        lambda **kw: [
            (seg1, t_end, t_start),  # seg_start >= seg_end -> skipped (1404)
            (seg1, t_start, t_end),
        ],
    )
    monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: None)
    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 777)
    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", Mock(return_value=pd.DataFrame()))
    out_empty = ibkr_helper.get_price_data(asset=cf, quote=None, timestep="minute", start_dt=t_start, end_dt=t_end, exchange="CME")
    assert out_empty.empty
    assert cf.multiplier == 5 and getattr(cf, "min_tick", None) == 0.25

    # 2) Futures bid/ask augmentation enabled via env (lines 2058-2078)
    monkeypatch.setenv("LUMIBOT_IBKR_ENABLE_FUTURES_BID_ASK", "true")
    fut = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20))
    idx = pd.DatetimeIndex([pd.Timestamp(t_start).tz_convert(LUMIBOT_DEFAULT_PYTZ), pd.Timestamp(t_end).tz_convert(LUMIBOT_DEFAULT_PYTZ)])
    trades_df = _sample_ohlcv(idx, close_val=5500.0)
    aug_df = trades_df.copy()
    aug_df["bid"] = 5499.75
    aug_df["ask"] = 5500.25

    fut_cf = ibkr_helper._cache_file_for(
        asset=fut, quote=None, timestep="minute", exchange="CME", source="Trades", include_after_hours=True
    )
    ibkr_helper._write_cache_frame(fut_cf, trades_df)
    monkeypatch.setattr(ibkr_helper, "_maybe_augment_futures_bid_ask", Mock(return_value=(aug_df, True)))
    out_fut = ibkr_helper.get_price_data(asset=fut, quote=None, timestep="minute", start_dt=t_start, end_dt=t_end, exchange="CME")
    assert float(out_fut["bid"].iloc[0]) == pytest.approx(5499.75)


# ---------------------------------------------------------------------------
# 4. Split/Roll/CachedBars/BidAsk Helpers & _fetch_history_between_dates_impl
# ---------------------------------------------------------------------------

def test_split_roll_contract_parsing_and_cached_bars_helpers(monkeypatch):
    assert ibkr_helper._frame_has_actionable_bid_ask(None) is False
    assert ibkr_helper._frame_has_actionable_bid_ask(pd.DataFrame()) is False

    # _normalize_split_ratio
    assert ibkr_helper._normalize_split_ratio("bad") is None
    assert ibkr_helper._normalize_split_ratio(0.0) is None
    assert ibkr_helper._normalize_split_ratio(1.0) is None
    assert ibkr_helper._normalize_split_ratio(float("nan")) is None
    assert ibkr_helper._normalize_split_ratio(2.0) == pytest.approx(2.0)

    # _normalize_equity_daily_prices_for_splits empty
    empty_df, changed = ibkr_helper._normalize_equity_daily_prices_for_splits(pd.DataFrame())
    assert empty_df.empty and changed is False

    # _parse_contract_year_month
    with pytest.raises(ValueError):
        ibkr_helper._parse_contract_year_month("ES")
    with pytest.raises(ValueError):
        ibkr_helper._parse_contract_year_month("MESZXX")
    with pytest.raises(ValueError):
        ibkr_helper._parse_contract_year_month("MESA25")

    # _contract_expiration_date fallback third Friday when futures_roll raises
    import lumibot.tools.futures_roll as fr_mod

    monkeypatch.setattr(fr_mod, "_business_day_on_or_before", Mock(side_effect=RuntimeError("roll err")))
    exp_fb = ibkr_helper._contract_expiration_date("MES", year=2025, month=6)
    assert exp_fb == date(2025, 6, 20)  # 3rd Friday of June 2025
    monkeypatch.undo()

    # _resolve_cont_future_segments edge branches
    cf = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    t0 = datetime(2025, 6, 2, tzinfo=timezone.utc)
    t1 = datetime(2025, 6, 10, tzinfo=timezone.utc)
    monkeypatch.setattr(fr_mod, "build_roll_schedule", Mock(side_effect=RuntimeError("sched fail")))
    assert ibkr_helper._resolve_cont_future_segments(asset=cf, start_dt=t1, end_dt=t0, exchange="CME") == []

    # Resolved expiration differs from computed expiration + expired failure cache popped
    monkeypatch.setattr(fr_mod, "build_roll_schedule", lambda a, s, e, year_digits=2: [("MESM25", t0, t1)])

    def _fake_resolve(asset, quote=None, exchange=None):
        setattr(asset, "_ibkr_resolved_expiration", date(2025, 6, 19))
        return 12345

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", _fake_resolve)
    cache_key_folder = str(Path(ibkr_helper.LUMIBOT_CACHE_FOLDER).resolve())
    memo_key = (cache_key_folder, id(_fake_resolve), "MES", "CME", "MESM25")
    ibkr_helper._RUNTIME_UNRESOLVED_ROLL_SEGMENTS[memo_key] = (time.monotonic() - 10.0, "expired")
    segs = ibkr_helper._resolve_cont_future_segments(asset=cf, start_dt=t0, end_dt=t1, exchange="CME")
    assert len(segs) == 1 and segs[0][0].expiration == date(2025, 6, 19)

    # _get_cached_bars_for_source: reversed dates, daily/sec _bar_delta, head fetch, fetch error -> empty
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    cf_day = ibkr_helper._cache_file_for(
        asset=btc, quote=usd, timestep="day", exchange="ZEROHASH", source="Midpoint", include_after_hours=True
    )
    # Seed cache starting at t1 so start_local < coverage_start triggers head segment fetch
    df_seed = _sample_ohlcv([pd.Timestamp(t1).tz_convert(LUMIBOT_DEFAULT_PYTZ)], close_val=60000.0)
    ibkr_helper._write_cache_frame(cf_day, df_seed)
    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", Mock(side_effect=RuntimeError("dl err")))
    out = ibkr_helper._get_cached_bars_for_source(
        asset=btc, quote=usd, timestep="day", start_dt=t1, end_dt=t0, exchange="ZEROHASH", include_after_hours=True, source="Midpoint"
    )
    assert not out.empty

    # Empty cache with fetch failure returns empty (line 2533)
    out_empty = ibkr_helper._get_cached_bars_for_source(
        asset=btc, quote=usd, timestep="15sec", start_dt=t0, end_dt=t1, exchange="ZEROHASH", include_after_hours=True, source="Bid_Ask"
    )
    assert out_empty.empty


def test_bid_ask_augmentation_helpers_all_branches(monkeypatch):
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    fut = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20))
    t0 = datetime(2025, 6, 2, 14, 0, tzinfo=timezone.utc)
    t1 = datetime(2025, 6, 2, 15, 0, tzinfo=timezone.utc)
    idx = pd.DatetimeIndex([pd.Timestamp(t0).tz_convert(LUMIBOT_DEFAULT_PYTZ)])
    df_no_ba = _sample_ohlcv(idx, close_val=100.0)
    df_with_ba = _sample_ohlcv(idx, close_val=100.0, bid=[99.5], ask=[100.5])

    # Crypto augmentation guards & error path
    assert ibkr_helper._maybe_augment_crypto_bid_ask(
        df_cache=pd.DataFrame(), asset=btc, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="ZEROHASH", include_after_hours=True
    )[1] is False
    assert ibkr_helper._maybe_augment_crypto_bid_ask(
        df_cache=df_with_ba, asset=btc, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="ZEROHASH", include_after_hours=True
    )[1] is False
    monkeypatch.setattr(ibkr_helper, "_get_cached_bars_for_source", Mock(side_effect=RuntimeError("boom")))
    assert ibkr_helper._maybe_augment_crypto_bid_ask(
        df_cache=df_no_ba, asset=btc, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="ZEROHASH", include_after_hours=True
    )[1] is False

    # Futures augmentation: disabled, empty, already actionable, fetch error, derived empty, non-actionable
    monkeypatch.setenv("LUMIBOT_IBKR_ENABLE_FUTURES_BID_ASK", "false")
    assert ibkr_helper._maybe_augment_futures_bid_ask(
        df_cache=df_no_ba, asset=fut, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True
    )[1] is False

    monkeypatch.setenv("LUMIBOT_IBKR_ENABLE_FUTURES_BID_ASK", "true")
    assert ibkr_helper._maybe_augment_futures_bid_ask(
        df_cache=pd.DataFrame(), asset=fut, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True
    )[1] is False
    assert ibkr_helper._maybe_augment_futures_bid_ask(
        df_cache=df_with_ba, asset=fut, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True
    )[1] is False
    assert ibkr_helper._maybe_augment_futures_bid_ask(
        df_cache=df_no_ba, asset=fut, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True
    )[1] is False

    monkeypatch.setattr(ibkr_helper, "_get_cached_bars_for_source", Mock(return_value=pd.DataFrame()))
    assert ibkr_helper._maybe_augment_futures_bid_ask(
        df_cache=df_no_ba, asset=fut, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True
    )[1] is False

    # Derived present but updated has NaN close/bid/ask -> non-actionable (line 2673)
    df_nan_close = _sample_ohlcv(idx, close_val=float("nan"))
    derived_bad = pd.DataFrame({"bid": [float("nan")], "ask": [float("nan")]}, index=idx)
    monkeypatch.setattr(ibkr_helper, "_derive_bid_ask_from_bid_ask_and_midpoint", lambda b, m: derived_bad)
    assert ibkr_helper._maybe_augment_futures_bid_ask(
        df_cache=df_nan_close, asset=fut, quote=None, timestep="minute", start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True
    )[1] is False
    monkeypatch.undo()

    # _derive_bid_ask_from_bid_ask_and_midpoint missing close & disjoint indices
    assert ibkr_helper._derive_bid_ask_from_bid_ask_and_midpoint(pd.DataFrame({"x": [1]}, index=idx), df_no_ba).empty
    idx2 = pd.DatetimeIndex([pd.Timestamp(t1 + timedelta(hours=5)).tz_convert(LUMIBOT_DEFAULT_PYTZ)])
    assert ibkr_helper._derive_bid_ask_from_bid_ask_and_midpoint(df_no_ba, _sample_ohlcv(idx2, close_val=100.0)).empty


def test_fetch_history_between_dates_impl_and_ibkr_history_request(monkeypatch):
    # 1) _ibkr_history_request: backend validation, continuous, max_timeout_attempts, None result, daily fallback
    with pytest.raises(ValueError):
        ibkr_helper._ibkr_history_request(
            conid=1, period="1d", bar="1d", start_time=datetime(2025, 6, 2, tzinfo=timezone.utc),
            exchange=None, include_after_hours=True, continuous=False, source="Trades", backend="invalid"
        )

    captured_kwargs = []

    def _fake_q(**kw):
        captured_kwargs.append(kw)
        return None

    monkeypatch.setattr(ibkr_helper, "queue_request", _fake_q)
    res_none = ibkr_helper._ibkr_history_request(
        conid=1, period="1d", bar="1d", start_time=datetime(2025, 6, 2, tzinfo=timezone.utc),
        exchange="CME", include_after_hours=True, source="Trades",
        backend="tws", continuous=True, max_timeout_attempts=2,
    )
    assert res_none == {}
    assert captured_kwargs[0]["querystring"]["ibkr_backend"] == "tws"
    assert captured_kwargs[0]["querystring"]["continuous"] == "true"
    assert captured_kwargs[0]["max_timeout_attempts"] == 2

    # Daily "Chart data unavailable" fallback loop: 1y->None, 6m->error, 3m->success
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(side_effect=[
            {"error": "Chart data unavailable"},
            None,
            {"error": "still unavailable"},
            {"data": [{"t": 1749043800000, "o": 1, "h": 2, "l": 1, "c": 2, "v": 10}], "volumeFactor": 1},
        ]),
    )
    res_fb = ibkr_helper._ibkr_history_request(
        conid=1, period="5y", bar="1d", start_time=datetime(2025, 6, 2, tzinfo=timezone.utc),
        exchange="SMART", include_after_hours=True, continuous=False, source="Trades",
    )
    assert "data" in res_fb

    # _downloader_history_meta non-dict & _history_payload_to_frame edge cases & _split_sized_ratio
    assert ibkr_helper._downloader_history_meta("not-a-dict") == {}
    assert ibkr_helper._history_payload_to_frame([], source_was_explicit=True, volume_factor=1.0).empty
    assert ibkr_helper._history_payload_to_frame([{"o": 1}], source_was_explicit=True, volume_factor=1.0).empty
    assert ibkr_helper._split_sized_ratio(-1.0) is None
    assert ibkr_helper._split_sized_ratio(float("nan")) is None

    # 2) _fetch_history_between_dates_impl:
    #    - Non-stock daily with start_dt >= cursor_end returns empty (line 2765)
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 123)
    future_t = datetime.now(timezone.utc) + timedelta(days=5)
    assert ibkr_helper._fetch_history_between_dates_impl(
        asset=btc, quote=None, timestep="day", start_dt=future_t, end_dt=future_t + timedelta(days=1),
        exchange="ZEROHASH", include_after_hours=True, source="Trades", source_was_explicit=True,
    ).empty

    #    - Expired deadline before first page raises TimeoutError (2799)
    t0 = datetime(2025, 6, 2, 14, 0, tzinfo=timezone.utc)
    t1 = datetime(2025, 6, 2, 16, 0, tzinfo=timezone.utc)
    with pytest.raises(TimeoutError):
        ibkr_helper._fetch_history_between_dates_impl(
            asset=btc, quote=None, timestep="minute", start_dt=t0, end_dt=t1,
            exchange="ZEROHASH", include_after_hours=True, source="Trades", source_was_explicit=True,
            _deadline_monotonic=time.perf_counter() - 1.0,
        )

    #    - conid_refreshed (identity_related error on stock/index) then empty data -> records health (2984)
    spx = Asset("SPX", asset_type=Asset.AssetType.INDEX)
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_request",
        Mock(side_effect=[RuntimeError("Invalid conid"), {"data": []}]),
    )
    assert ibkr_helper._fetch_history_between_dates_impl(
        asset=spx, quote=None, timestep="minute", start_dt=t0, end_dt=t1,
        exchange="CBOE", include_after_hours=True, source="Midpoint", source_was_explicit=True,
    ).empty

    #    - conid_refreshed then unparseable data (df.empty) -> records health (3004-3017)
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_request",
        Mock(side_effect=[RuntimeError("Invalid conid"), {"data": [{"o": 1}]}]),
    )
    assert ibkr_helper._fetch_history_between_dates_impl(
        asset=spx, quote=None, timestep="minute", start_dt=t0, end_dt=t1,
        exchange="CBOE", include_after_hours=True, source="Midpoint", source_was_explicit=True,
    ).empty

    #    - conid_refreshed then error again -> records health (2863) & re-raises
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_request",
        Mock(side_effect=[RuntimeError("Invalid conid"), RuntimeError("Invalid conid again")]),
    )
    with pytest.raises(RuntimeError):
        ibkr_helper._fetch_history_between_dates_impl(
            asset=spx, quote=None, timestep="minute", start_dt=t0, end_dt=t1,
            exchange="CBOE", include_after_hours=True, source="Midpoint", source_was_explicit=True,
        )

    #    - Page 1 succeeds + _page_checkpoint raises (swallowed) + page 2 returns unparseable df.empty -> breaks & keeps chunk 1 (3002, 3035)
    t_mid_ms = int(datetime(2025, 6, 2, 15, 30, tzinfo=timezone.utc).timestamp() * 1000)
    monkeypatch.setattr(ibkr_helper, "IBKR_PAGE_CHECKPOINT_EVERY", 1)
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_request",
        Mock(side_effect=[
            {"volumeFactor": 1, "data": [{"t": t_mid_ms, "o": 10, "h": 11, "l": 9, "c": 10.5, "v": 5}]},
            {"volumeFactor": 1, "data": [{"o": 1}]},
        ]),
    )
    df_kept = ibkr_helper._fetch_history_between_dates_impl(
        asset=btc, quote=None, timestep="minute", start_dt=t0, end_dt=t1,
        exchange="ZEROHASH", include_after_hours=True, source="Trades", source_was_explicit=True,
        _page_checkpoint=Mock(side_effect=RuntimeError("ckpt boom")),
    )
    assert len(df_kept) == 1

    #    - Equity basis split fingerprint changes mid-download -> raises RuntimeError (3022)
    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    basis1 = _make_basis("2026-10-09")
    basis2 = _make_basis(
        "2026-10-09",
        split_rows=pd.DataFrame(
            {"Dividends": [0.0], "Stock Splits": [4.0]},
            index=pd.DatetimeIndex([pd.Timestamp("2025-05-01", tz=LUMIBOT_DEFAULT_PYTZ)]),
        ),
    )
    monkeypatch.setattr(ibkr_helper, "_get_current_equity_basis", Mock(side_effect=[basis1, basis2]))
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_request",
        Mock(return_value={"volumeFactor": 1, "data": [{"t": t_mid_ms, "o": 10, "h": 11, "l": 9, "c": 10.5, "v": 5}]}),
    )
    with pytest.raises(RuntimeError, match="split basis changed"):
        ibkr_helper._fetch_history_between_dates_impl(
            asset=aapl, quote=None, timestep="minute", start_dt=t0, end_dt=t1,
            exchange="SMART", include_after_hours=True, source="Trades", source_was_explicit=True,
        )

    #    - Progress status helper failures in _fetch_history_between_dates swallowed (2695-2704)
    import lumibot.tools.thetadata_helper as td_mod

    monkeypatch.setattr(td_mod, "set_download_status", Mock(side_effect=RuntimeError("ui err")))
    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates_impl", Mock(return_value=pd.DataFrame()))
    assert ibkr_helper._fetch_history_between_dates(asset=btc, quote=None, timestep="minute").empty
    monkeypatch.setattr(td_mod, "set_download_status", Mock())
    monkeypatch.setattr(td_mod, "finalize_download_status", Mock(side_effect=RuntimeError("fin err")))
    assert ibkr_helper._fetch_history_between_dates(asset=btc, quote=None, timestep="minute").empty


# ---------------------------------------------------------------------------
# 5. frame_covers_requested_window, Closed Periods, Scale/Merge, Gap Repairs
# ---------------------------------------------------------------------------

def test_frame_covers_requested_window_and_closed_periods(monkeypatch):
    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    fut = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20))
    fx = Asset("EUR", asset_type=Asset.AssetType.FOREX)

    idx_aware = pd.DatetimeIndex([pd.Timestamp("2025-06-03 10:00", tz="UTC"), pd.Timestamp("2025-06-03 15:00", tz="UTC")])
    idx_naive = pd.DatetimeIndex([pd.Timestamp("2025-06-03 10:00"), pd.Timestamp("2025-06-03 15:00")])
    df_aware = _sample_ohlcv(idx_aware)
    df_naive = _sample_ohlcv(idx_naive)

    # Bad timestep -> False (3184)
    assert ibkr_helper.frame_covers_requested_window(
        df_aware, asset=aapl, timestep="invalid", start_dt=datetime(2025, 6, 3, 10, 0), end_dt=datetime(2025, 6, 3, 15, 0)
    ) is False

    # Daily align raises -> falls back to original df (3199-3200)
    monkeypatch.setattr(ibkr_helper, "_align_stock_index_daily_to_session_close", Mock(side_effect=RuntimeError("align err")))
    assert ibkr_helper.frame_covers_requested_window(
        df_aware, asset=aapl, timestep="day", start_dt=datetime(2025, 6, 3, 10, 0), end_dt=datetime(2025, 6, 3, 15, 0)
    ) is True
    monkeypatch.undo()

    # Aware df with naive start/end (3211, 3221) & naive df with aware start/end (3213, 3223)
    assert ibkr_helper.frame_covers_requested_window(
        df_aware, asset=aapl, timestep="hour", start_dt=datetime(2025, 6, 3, 10, 0), end_dt=datetime(2025, 6, 3, 15, 0)
    ) is True
    assert ibkr_helper.frame_covers_requested_window(
        df_naive, asset=aapl, timestep="hour",
        start_dt=datetime(2025, 6, 3, 10, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 3, 15, 0, tzinfo=timezone.utc),
    ) is True

    # Future earliest attrs with naive/aware combinations (3240, 3242, 3247-3248)
    df_aware_e = df_aware.copy()
    df_aware_e.attrs["ibkr_cont_future_earliest_resolvable_start"] = datetime(2025, 6, 3, 10, 0)  # naive
    assert ibkr_helper.frame_covers_requested_window(
        df_aware_e, asset=fut, timestep="hour",
        start_dt=datetime(2025, 6, 1, 10, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 3, 15, 0, tzinfo=timezone.utc),
    ) is True
    df_naive_e = df_naive.copy()
    df_naive_e.attrs["ibkr_cont_future_earliest_resolvable_start"] = datetime(2025, 6, 3, 10, 0, tzinfo=timezone.utc)  # aware vs naive df
    assert ibkr_helper.frame_covers_requested_window(
        df_naive_e, asset=fut, timestep="hour",
        start_dt=datetime(2025, 6, 1, 10, 0),
        end_dt=datetime(2025, 6, 3, 15, 0),
    ) is True
    df_bad_e = df_aware.copy()
    df_bad_e.attrs["ibkr_cont_future_earliest_resolvable_start"] = "not-a-timestamp"
    ibkr_helper.frame_covers_requested_window(
        df_bad_e, asset=fut, timestep="hour",
        start_dt=datetime(2025, 6, 1, 10, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 3, 15, 0, tzinfo=timezone.utc),
    )

    # Stock schedule with start after all closes (`not pending.any()`, 3282) and end before all opens (`not begun.any()`, 3289)
    import lumibot.tools.helpers as helpers_mod

    sched_one = pd.DataFrame(
        {"market_open": [pd.Timestamp("2025-06-03 13:30", tz="UTC")], "market_close": [pd.Timestamp("2025-06-03 15:00", tz="UTC")]}
    )
    monkeypatch.setattr(helpers_mod, "get_trading_days", lambda **kw: sched_one)
    assert ibkr_helper.frame_covers_requested_window(
        df_aware, asset=aapl, timestep="minute",
        start_dt=datetime(2025, 6, 3, 21, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 3, 22, 0, tzinfo=timezone.utc),
    ) is True
    assert ibkr_helper.frame_covers_requested_window(
        df_aware, asset=aapl, timestep="minute",
        start_dt=datetime(2025, 6, 3, 8, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 3, 12, 0, tzinfo=timezone.utc),
    ) is True
    # Schedule exception caught (3294-3295)
    monkeypatch.setattr(helpers_mod, "get_trading_days", Mock(side_effect=RuntimeError("sched err")))
    ibkr_helper.frame_covers_requested_window(
        df_aware, asset=aapl, timestep="minute",
        start_dt=datetime(2025, 6, 1, 8, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 5, 12, 0, tzinfo=timezone.utc),
    )

    # Futures & forex closed-period exception paths (3312-3313, 3330-3331)
    monkeypatch.setattr(ibkr_helper, "_futures_next_open", Mock(side_effect=RuntimeError("fut err")))
    ibkr_helper.frame_covers_requested_window(
        df_aware, asset=fut, timestep="minute",
        start_dt=datetime(2025, 6, 1, 8, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 5, 12, 0, tzinfo=timezone.utc),
    )
    monkeypatch.setattr(ibkr_helper, "_forex_next_open", Mock(side_effect=RuntimeError("fx err")))
    ibkr_helper.frame_covers_requested_window(
        df_aware, asset=fx, timestep="minute",
        start_dt=datetime(2025, 6, 1, 8, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 5, 12, 0, tzinfo=timezone.utc),
    )
    monkeypatch.undo()

    # _futures_closed_period Sunday before 18:00 ET (3354)
    sun_10am_et = pd.Timestamp("2025-07-20 10:00", tz="America/New_York").tz_convert("UTC")
    assert ibkr_helper._futures_closed_period(sun_10am_et) is not None

    # _forex_closed_period Friday >= 17:00 ET (3388) and weekday daily break (3401)
    fri_18_et = pd.Timestamp("2025-07-18 18:00", tz="America/New_York").tz_convert("UTC")
    assert ibkr_helper._forex_closed_period(fri_18_et, symbol="EUR") is not None
    mon_1705_et = pd.Timestamp("2025-07-14 17:05", tz="America/New_York").tz_convert("UTC")
    assert ibkr_helper._forex_closed_period(mon_1705_et, symbol="EUR") is not None


def test_scale_assertion_merge_and_daily_hourly_minute_gap_helpers(monkeypatch, tmp_path):
    # _assert_one_price_scale guards: missing close, interleaved, >5d gap
    d1 = pd.DatetimeIndex([pd.Timestamp("2025-06-02 16:00", tz=LUMIBOT_DEFAULT_PYTZ), pd.Timestamp("2025-06-04 16:00", tz=LUMIBOT_DEFAULT_PYTZ)])
    d2 = pd.DatetimeIndex([pd.Timestamp("2025-06-03 16:00", tz=LUMIBOT_DEFAULT_PYTZ), pd.Timestamp("2025-06-05 16:00", tz=LUMIBOT_DEFAULT_PYTZ)])
    d3 = pd.DatetimeIndex([pd.Timestamp("2025-06-20 16:00", tz=LUMIBOT_DEFAULT_PYTZ), pd.Timestamp("2025-06-23 16:00", tz=LUMIBOT_DEFAULT_PYTZ)])
    ibkr_helper._assert_one_price_scale(pd.DataFrame({"x": [1]}), _sample_ohlcv(d1))
    ibkr_helper._assert_one_price_scale(_sample_ohlcv(d1), _sample_ohlcv(d2))  # interleaved (3698)
    ibkr_helper._assert_one_price_scale(_sample_ohlcv(d1), _sample_ohlcv(d3))  # > 5d gap (3700)
    assert ibkr_helper._merge_frames(pd.DataFrame(), pd.DataFrame()).empty

    # _expected_us_daily_sessions & _daily_missing_placeholders & _retryable_us_daily_sessions
    import lumibot.tools.helpers as helpers_mod

    t0 = datetime(2025, 6, 2, tzinfo=timezone.utc)
    t1 = datetime(2025, 6, 10, tzinfo=timezone.utc)
    assert ibkr_helper._expected_us_daily_sessions(start_dt=t1, end_dt=t0) == []
    monkeypatch.setattr(helpers_mod, "get_trading_days", lambda **kw: pd.DataFrame())
    assert ibkr_helper._expected_us_daily_sessions(start_dt=t0, end_dt=t1) == []
    monkeypatch.undo()

    assert ibkr_helper._daily_missing_placeholders([], retry_after=t1).empty
    assert ibkr_helper._retryable_us_daily_sessions(pd.DataFrame(), start_dt=t0, end_dt=t1) == []

    df_naive_d = _sample_ohlcv(
        [pd.Timestamp("2025-06-02 16:00"), pd.Timestamp("2025-06-03 16:00")],
        missing=[False, True],
        missing_reason=["", ibkr_helper.IBKR_DAILY_GAP_MARKER_REASON],
        missing_retry_after=["", "not-a-date"],
    )
    # Naive now + naive index + NaT retry_after + empty expected window (same start/end)
    assert ibkr_helper._retryable_us_daily_sessions(df_naive_d, start_dt=t0, end_dt=t0, now=datetime(2025, 6, 10, 12, 0)) == []
    res_ret = ibkr_helper._retryable_us_daily_sessions(df_naive_d, start_dt=t0, end_dt=t1, now=datetime(2025, 6, 10, 12, 0))
    assert len(res_ret) >= 1

    # _confirmed_missing_daily_sessions: empty response & no date before session
    sess_list = [pd.Timestamp("2025-06-04 16:00", tz=LUMIBOT_DEFAULT_PYTZ)]
    have = _sample_ohlcv([pd.Timestamp("2025-06-06 16:00", tz=LUMIBOT_DEFAULT_PYTZ)])
    after_only = _sample_ohlcv([pd.Timestamp("2025-06-05 16:00", tz=LUMIBOT_DEFAULT_PYTZ)])
    confirmed = ibkr_helper._confirmed_missing_daily_sessions(
        have,
        [(sess_list, pd.DataFrame()), (sess_list, after_only)],
    )
    assert confirmed == []

    # _repair_us_stock_index_daily_gaps: DownloaderQueueTimeout on alternate route pauses repair (4093)
    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    cf = tmp_path / "aapl_daily.parquet"
    df_gap = _sample_ohlcv([
        pd.Timestamp("2025-06-02 16:00", tz=LUMIBOT_DEFAULT_PYTZ),
        pd.Timestamp("2025-06-09 16:00", tz=LUMIBOT_DEFAULT_PYTZ),
    ])
    ibkr_helper._write_cache_frame(cf, df_gap)
    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", Mock(side_effect=[pd.DataFrame(), DownloaderQueueTimeout("timeout")]))
    ibkr_helper._repair_us_stock_index_daily_gaps(
        df_cache=df_gap, cache_file=cf, asset=aapl, quote=None, timestep="day",
        start_dt=t0, end_dt=t1, exchange="SMART", include_after_hours=True, source="Trades",
        source_was_explicit=True,
    )
    assert ibkr_helper._RUNTIME_DAILY_GAP_REPAIR_PAUSED_UNTIL > time.monotonic()

    # Hourly internal gap helpers
    assert ibkr_helper._hourly_internal_gaps(pd.DataFrame(), start_dt=t0, end_dt=t1) == []
    df_one_hr = _sample_ohlcv([pd.Timestamp("2025-06-02 10:00")])  # naive, len < 2
    assert ibkr_helper._hourly_internal_gaps(df_one_hr, start_dt=t0, end_dt=t1, now=datetime(2025, 6, 10, 12, 0)) == []
    df_two_hr = _sample_ohlcv([pd.Timestamp("2025-05-01 10:00"), pd.Timestamp("2025-05-01 11:00")])  # outside window -> len < 2
    assert ibkr_helper._hourly_internal_gaps(df_two_hr, start_dt=t0, end_dt=t1, now=datetime(2025, 6, 10, 12, 0)) == []

    # _gap_has_fresh_retry_marker
    g_start = pd.Timestamp("2025-06-02 10:00", tz=LUMIBOT_DEFAULT_PYTZ)
    g_end = pd.Timestamp("2025-06-20 10:00", tz=LUMIBOT_DEFAULT_PYTZ)
    df_bad_idx = pd.DataFrame({"missing": [True], "missing_reason": ["hourly_internal_gap_empty"], "missing_retry_after": ["2099-01-01"]}, index=["not-a-date"])
    assert ibkr_helper._gap_has_fresh_retry_marker(df_bad_idx, gap_start=g_start, gap_end=g_end) is False

    df_one_marker = _sample_ohlcv(
        [pd.Timestamp("2025-06-05 10:00", tz=LUMIBOT_DEFAULT_PYTZ)],
        missing=[True], missing_reason=["hourly_internal_gap_empty"], missing_retry_after=["2099-01-01T00:00:00Z"],
    )
    assert ibkr_helper._gap_has_fresh_retry_marker(df_one_marker, gap_start=g_start, gap_end=g_end) is False

    df_bad_retry = _sample_ohlcv(
        [pd.Timestamp("2025-06-05 10:00", tz=LUMIBOT_DEFAULT_PYTZ), pd.Timestamp("2025-06-15 10:00", tz=LUMIBOT_DEFAULT_PYTZ)],
        missing=[True, True], missing_reason=["hourly_internal_gap_empty", "hourly_internal_gap_empty"], missing_retry_after=["bad", "bad"],
    )
    assert ibkr_helper._gap_has_fresh_retry_marker(df_bad_retry, gap_start=g_start, gap_end=g_end, now=datetime(2025, 6, 10, 12, 0)) is False

    df_good_retry = df_bad_retry.copy()
    df_good_retry["missing_retry_after"] = ["2099-01-01T00:00:00Z", "2099-01-01T00:00:00Z"]
    assert ibkr_helper._gap_has_fresh_retry_marker(df_good_retry, gap_start=g_start, gap_end=g_end, now=datetime(2025, 6, 10, 12, 0)) is True

    # _missing_window_placeholders & _hourly_cache_signature
    assert ibkr_helper._missing_window_placeholders(g_start, g_start + pd.Timedelta(minutes=30), retry_after=t1, bar_step=pd.Timedelta(hours=1)).empty
    ph = ibkr_helper._missing_window_placeholders(g_start, g_end, retry_after=t1, bar_step=pd.Timedelta(hours=1))
    assert len(ph) == 2
    assert ibkr_helper._hourly_cache_signature(pd.DataFrame()) == (0, "", "", 0)
    assert ibkr_helper._hourly_cache_signature(df_bad_idx)[0] == 1

    # _repair_us_stock_index_hourly_gaps: non-US exchange skip, fetch exception -> writes unresolved placeholders (4341, 4415-4458)
    df_hr_gap = _sample_ohlcv([g_start, g_end])
    assert ibkr_helper._repair_us_stock_index_hourly_gaps(
        df_cache=df_hr_gap, cache_file=cf, asset=aapl, quote=None, timestep="hour",
        start_dt=g_start.to_pydatetime(), end_dt=g_end.to_pydatetime(), exchange="LSE", include_after_hours=True,
        source="Trades", source_was_explicit=True,
    ) is df_hr_gap

    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", Mock(side_effect=RuntimeError("hr err")))
    ibkr_helper._repair_us_stock_index_hourly_gaps(
        df_cache=df_hr_gap, cache_file=cf, asset=aapl, quote=None, timestep="hour",
        start_dt=g_start.to_pydatetime(), end_dt=g_end.to_pydatetime(), exchange="SMART", include_after_hours=True,
        source="Trades", source_was_explicit=True,
    )
    # Empty fetch answer marks gap unresolved and persists placeholder markers (4441-4458)
    ibkr_helper._RUNTIME_HOURLY_GAP_CHECKED_SERIES.clear()
    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", Mock(return_value=pd.DataFrame()))
    repaired_hr = ibkr_helper._repair_us_stock_index_hourly_gaps(
        df_cache=df_hr_gap, cache_file=cf, asset=aapl, quote=None, timestep="hour",
        start_dt=g_start.to_pydatetime(), end_dt=g_end.to_pydatetime(), exchange="SMART", include_after_hours=True,
        source="Trades", source_was_explicit=True,
    )
    assert "missing" in repaired_hr.columns

    # Minute & futures minute gap helpers
    assert ibkr_helper._missing_us_minute_sessions(pd.DataFrame(), start_dt=t0, end_dt=t1) == []
    df_unsorted_min = _sample_ohlcv([pd.Timestamp("2025-06-05 10:00"), pd.Timestamp("2025-06-02 10:00")])  # naive & unsorted
    assert isinstance(ibkr_helper._missing_us_minute_sessions(df_unsorted_min, start_dt=t0, end_dt=t1), list)
    monkeypatch.setattr(helpers_mod, "get_trading_days", lambda **kw: pd.DataFrame())
    assert ibkr_helper._missing_us_minute_sessions(df_unsorted_min, start_dt=t0, end_dt=t1) == []
    monkeypatch.undo()

    assert ibkr_helper._minute_session_markers([], retry_after=t1).empty
    assert ibkr_helper._futures_series_bar_step("invalid") == pd.Timedelta(minutes=1)
    assert ibkr_helper._futures_minute_interior_gaps(pd.DataFrame(), start_dt=t0, end_dt=t1, symbol="ES") == []
    assert ibkr_helper._futures_minute_interior_gaps(df_one_hr, start_dt=t0, end_dt=t1, symbol="ES") == []

    # _futures_minute_interior_gaps with invalid bar_step & short open_time skipped (4672, 4687)
    t_fri = pd.Timestamp("2025-06-06 16:40", tz="America/New_York")
    t_sun = pd.Timestamp("2025-06-08 18:10", tz="America/New_York")  # only 30m of open time across weekend (< minimum)
    df_wknd = _sample_ohlcv([t_fri, t_sun])
    assert ibkr_helper._futures_minute_interior_gaps(
        df_wknd, start_dt=t_fri.to_pydatetime(), end_dt=t_sun.to_pydatetime(), symbol="ES", bar_step=pd.Timedelta(days=2)
    ) == []

    # _repair_us_stock_index_minute_gaps non-US exchange early return (4873)
    assert ibkr_helper._repair_us_stock_index_minute_gaps(
        df_cache=df_hr_gap, cache_file=cf, asset=aapl, quote=None, timestep="minute",
        start_dt=t0, end_dt=t1, exchange="TSE", include_after_hours=True, source="Trades", source_was_explicit=True,
    ) is df_hr_gap

    # _minute_marker_recheck_at exception path (5051-5052)
    assert ibkr_helper._minute_marker_recheck_at(df_bad_idx, start_dt=t0, end_dt=t1) is None


def test_placeholder_coverage_empty_daily_head_and_missing_window(monkeypatch, tmp_path):
    t_mid = pd.Timestamp("2025-06-05 12:00", tz=LUMIBOT_DEFAULT_PYTZ)
    t_left = pd.Timestamp("2025-06-02 12:00", tz=LUMIBOT_DEFAULT_PYTZ)
    t_right = pd.Timestamp("2025-06-08 12:00", tz=LUMIBOT_DEFAULT_PYTZ)

    # _window_is_placeholder_covered all guard paths
    df_no_miss = _sample_ohlcv([t_left, t_right], missing=[False, False])
    assert ibkr_helper._window_is_placeholder_covered(df_no_miss, start_local=t_left, end_local=t_right) is False

    # Missing rows do not bracket [t_left, t_right]
    df_narrow = _sample_ohlcv([t_mid, t_mid + pd.Timedelta(hours=1)], missing=[True, True])
    assert ibkr_helper._window_is_placeholder_covered(df_narrow, start_local=t_left, end_local=t_right) is False

    # Real bar inside bracket (5136)
    df_mixed = _sample_ohlcv(
        [t_left, t_mid, t_right],
        missing=[True, False, True],
        missing_outcome=[HistoryOutcome.CONFIRMED_NO_DATA.value, "", HistoryOutcome.CONFIRMED_NO_DATA.value],
        missing_retry_after=["2099-01-01T00:00:00Z", "", "2099-01-01T00:00:00Z"],
    )
    assert ibkr_helper._window_is_placeholder_covered(df_mixed, start_local=t_left, end_local=t_right) is False

    # NaT retry_after (5150)
    df_nat = _sample_ohlcv(
        [t_left, t_right],
        missing=[True, True],
        missing_outcome=[HistoryOutcome.CONFIRMED_NO_DATA.value, HistoryOutcome.CONFIRMED_NO_DATA.value],
        missing_retry_after=["bad", "2099-01-01T00:00:00Z"],
    )
    assert ibkr_helper._window_is_placeholder_covered(df_nat, start_local=t_left, end_local=t_right) is False

    # Naive now & valid future retry_after (5153)
    df_ok = _sample_ohlcv(
        [t_left, t_right],
        missing=[True, True],
        missing_outcome=[HistoryOutcome.CONFIRMED_NO_DATA.value, HistoryOutcome.CONFIRMED_NO_DATA.value],
        missing_retry_after=["2099-01-01T00:00:00Z", "2099-01-01T00:00:00Z"],
    )
    assert ibkr_helper._window_is_placeholder_covered(df_ok, start_local=t_left, end_local=t_right, now=datetime(2025, 6, 5)) is True

    # _real_bar_index & _drop_expired_empty_daily_head_markers
    assert ibkr_helper._real_bar_index(pd.DataFrame()).empty
    assert len(ibkr_helper._real_bar_index(_sample_ohlcv([t_left]))) == 1

    df_exp_head = _sample_ohlcv(
        [t_left, t_right],
        missing=[True, False],
        missing_reason=[ibkr_helper.IBKR_EMPTY_DAILY_HEAD_REASON, ""],
        missing_retry_after=["2020-01-01T00:00:00Z", ""],
    )
    dropped = ibkr_helper._drop_expired_empty_daily_head_markers(df_exp_head, now=datetime(2025, 6, 5, tzinfo=timezone.utc))
    assert len(dropped) == 1

    # _remember_empty_daily_head guards (empty real, seg_end > first_real, too recent)
    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    assert ibkr_helper._remember_empty_daily_head(
        asset=aapl, quote=None, timestep="day", exchange="SMART", source="Trades",
        include_after_hours=True, df_cache=pd.DataFrame(),
        seg_start=datetime(2024, 1, 1, tzinfo=timezone.utc), seg_end=datetime(2024, 2, 1, tzinfo=timezone.utc),
    ) is False
    df_real = _sample_ohlcv([pd.Timestamp("2025-06-05 16:00", tz=LUMIBOT_DEFAULT_PYTZ)])
    assert ibkr_helper._remember_empty_daily_head(
        asset=aapl, quote=None, timestep="day", exchange="SMART", source="Trades",
        include_after_hours=True, df_cache=df_real,
        seg_start=datetime(2025, 6, 1, tzinfo=timezone.utc), seg_end=datetime(2025, 6, 10, tzinfo=timezone.utc),
    ) is False
    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: datetime(2025, 6, 6, tzinfo=timezone.utc))
    assert ibkr_helper._remember_empty_daily_head(
        asset=aapl, quote=None, timestep="day", exchange="SMART", source="Trades",
        include_after_hours=True, df_cache=df_real,
        seg_start=datetime(2025, 6, 1, tzinfo=timezone.utc), seg_end=datetime(2025, 6, 4, tzinfo=timezone.utc),
    ) is False

    # _record_missing_window rejects non-CONFIRMED_NO_DATA (5261) & handles private non-shared path (5275)
    with pytest.raises(ValueError):
        ibkr_helper._record_missing_window(
            asset=aapl, quote=None, timestep="day", exchange="SMART", source="Trades",
            include_after_hours=True, start_dt=datetime(2025, 6, 1, tzinfo=timezone.utc),
            end_dt=datetime(2025, 6, 2, tzinfo=timezone.utc), outcome=HistoryOutcome.TRANSIENT_FAILURE,
            reason="transient",
        )
    monkeypatch.setattr(ibkr_helper, "_is_shared_cache_path", lambda p: False)
    ibkr_helper._record_missing_window(
        asset=aapl, quote=None, timestep="day", exchange="SMART", source="Trades",
        include_after_hours=True, start_dt=datetime(2025, 6, 1, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 2, tzinfo=timezone.utc), outcome=HistoryOutcome.CONFIRMED_NO_DATA,
        reason="confirmed",
    )


# ---------------------------------------------------------------------------
# 6. Crypto Daily Derivation & Futures Daily Bars
# ---------------------------------------------------------------------------

def test_crypto_daily_bars_and_derive_daily_from_intraday(monkeypatch):
    # _crypto_day_bounds when end_day < start_day (5323)
    d0 = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 6, 5, 0, 0))
    s_day, e_day = ibkr_helper._crypto_day_bounds(d0, d0)
    assert s_day == e_day

    # _derive_daily_from_intraday: empty, all-NaT, and <=3d gap forward-fill (5336-5387)
    d_start = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 6, 1, 0, 0))
    d_end = LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 6, 4, 0, 0))
    empty_d = ibkr_helper._derive_daily_from_intraday(pd.DataFrame(), start_day=d_start, end_day=d_end)
    assert bool(empty_d["missing"].all())

    bad_intraday = pd.DataFrame({"open": [1], "high": [2], "low": [1], "close": [2], "volume": [1]}, index=["not-a-ts"])
    empty_d2 = ibkr_helper._derive_daily_from_intraday(bad_intraday, start_day=d_start, end_day=d_end)
    assert bool(empty_d2["missing"].all())

    # Day 1 has bar, day 2-3 missing (<=3d -> forward-filled), day 4 has bar
    intraday_gap = _sample_ohlcv(
        [pd.Timestamp("2025-06-01 12:00", tz=LUMIBOT_DEFAULT_PYTZ), pd.Timestamp("2025-06-04 12:00", tz=LUMIBOT_DEFAULT_PYTZ)],
        close_val=50000.0,
    )
    filled_d = ibkr_helper._derive_daily_from_intraday(intraday_gap, start_day=d_start, end_day=d_end)
    assert not bool(filled_d["missing"].any())
    assert float(filled_d.loc[pd.Timestamp("2025-06-02 00:00", tz=LUMIBOT_DEFAULT_PYTZ), "close"]) == pytest.approx(50000.0)

    # _get_crypto_daily_bars: full cold fetch (hourly + minute fallback filling missing day + empty minute skipped) + warm cache hit
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

    # Hourly has day 5 only (days 1-4 are missing before day 5 so ffill won't fill days 1-4!)
    day5_hr = _sample_ohlcv([pd.Timestamp("2025-06-05 12:00", tz=LUMIBOT_DEFAULT_PYTZ)], close_val=60000.0)
    day2_min = _sample_ohlcv([pd.Timestamp("2025-06-02 12:00", tz=LUMIBOT_DEFAULT_PYTZ)], close_val=59000.0)

    def _fake_cached_bars(*, timestep, start_dt, **kw):
        if timestep == "hour":
            return day5_hr
        if timestep == "minute":
            if pd.Timestamp(start_dt).day == 2:
                return day2_min
            return pd.DataFrame()
        return pd.DataFrame()

    monkeypatch.setattr(ibkr_helper, "_get_cached_bars_for_source", _fake_cached_bars)
    res_cold = ibkr_helper._get_crypto_daily_bars(
        asset=btc, quote=usd,
        start_dt=datetime(2025, 6, 1, 0, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 6, 0, 0, tzinfo=timezone.utc),
        exchange="ZEROHASH", include_after_hours=True, source="Trades",
    )
    assert not res_cold.empty and "bid" in res_cold.columns and "ask" in res_cold.columns

    # Warm hit: no refetch required
    monkeypatch.setattr(ibkr_helper, "_get_cached_bars_for_source", Mock(side_effect=AssertionError("should use cache")))
    res_warm = ibkr_helper._get_crypto_daily_bars(
        asset=btc, quote=usd,
        start_dt=datetime(2025, 6, 2, 5, 0, tzinfo=timezone.utc),
        end_dt=datetime(2025, 6, 5, 12, 0, tzinfo=timezone.utc),
        exchange="ZEROHASH", include_after_hours=True, source="Trades",
    )
    assert not res_warm.empty


def test_get_futures_daily_bars_gaps(monkeypatch):
    fut = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 9, 19))
    t0 = datetime(2025, 6, 2, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2025, 6, 6, 0, 0, tzinfo=timezone.utc)

    # 1) Empty schedule -> empty DataFrame (5546)
    fake_cal = SimpleNamespace(schedule=Mock(return_value=pd.DataFrame()))
    monkeypatch.setattr(ibkr_helper, "get_market_calendar", lambda name, fn: fake_cal)
    assert ibkr_helper._get_futures_daily_bars(
        asset=fut, quote=None, start_dt=t1, end_dt=t0, exchange="CME", include_after_hours=True, source="Trades"
    ).empty
    monkeypatch.undo()

    # 2) Bid/ask derivation enabled + hourly has session 1, minute fallback fills session 2 (5628, 5663, 5674, 5686, 5688)
    monkeypatch.setenv("LUMIBOT_IBKR_ENABLE_FUTURES_BID_ASK", "true")
    hr_df = _sample_ohlcv(
        [pd.Timestamp("2025-06-03 10:00", tz="America/New_York")],
        close_val=5900.0, bid=[5899.75], ask=[5900.25],
    )
    min_df = _sample_ohlcv(
        [pd.Timestamp("2025-06-04 10:00", tz="America/New_York")],
        close_val=5920.0, bid=[5919.75], ask=[5920.25],
    )

    def _fake_fut_bars(*, timestep, **kw):
        return hr_df if timestep == "hour" else min_df

    monkeypatch.setattr(ibkr_helper, "_get_cached_bars_for_source", _fake_fut_bars)
    monkeypatch.setattr(ibkr_helper, "_maybe_augment_futures_bid_ask", lambda **kw: (kw["df_cache"], False))
    res = ibkr_helper._get_futures_daily_bars(
        asset=fut, quote=None, start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True, source="Trades"
    )
    assert len(res) >= 2 and "bid" in res.columns and "ask" in res.columns

    # 3) Intraday non-empty but outside all requested sessions -> rows empty -> returns empty (5694)
    outside_df = _sample_ohlcv([pd.Timestamp("2020-01-02 10:00", tz="America/New_York")], close_val=3000.0)
    monkeypatch.setattr(ibkr_helper, "_get_cached_bars_for_source", lambda **kw: outside_df if kw["timestep"] == "hour" else pd.DataFrame())
    res_empty = ibkr_helper._get_futures_daily_bars(
        asset=fut, quote=None, start_dt=t0, end_dt=t1, exchange="CME", include_after_hours=True, source="Trades"
    )
    assert res_empty.empty


# ---------------------------------------------------------------------------
# 7. _resolve_conid, S3 Download/Merge-Upload, Option/Forex/Crypto/Futures Lookups
# ---------------------------------------------------------------------------

def test_resolve_conid_s3_seed_same_month_and_force_refresh(monkeypatch, tmp_path):
    # 1) S3 v1 seed migration (requires cache_file NOT to exist yet) + upload error swallowed (5738-5796)
    conids_file = tmp_path / "ibkr" / "conids.json"

    s3_body = MagicMock()
    s3_body.read.return_value = json.dumps({"stock|AAPL|USD|SMART|": 265598, "bad": "nan"}).encode("utf-8")
    s3_body.close.side_effect = RuntimeError("close err")
    s3_client = SimpleNamespace(get_object=Mock(return_value={"Body": s3_body}))
    fake_cm = SimpleNamespace(
        enabled=True,
        mode=CacheMode.S3_READWRITE,
        _settings=SimpleNamespace(backend="s3", bucket="bkt", prefix="pfx", version="v2"),
        ensure_local_file=Mock(side_effect=RuntimeError("ensure fail")),
        _get_client=lambda: s3_client,
        on_local_update=Mock(),
        remote_key_for=Mock(return_value="pfx/v2/ibkr/conids.json"),
    )
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: fake_cm)
    monkeypatch.setattr(ibkr_helper, "_merge_upload_conids_json", Mock(side_effect=RuntimeError("up fail")))

    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    assert ibkr_helper._resolve_conid(asset=aapl, quote=usd, exchange="SMART") == 265598

    # 1b) Corrupt local conids.json triggers json error fallback (5745-5746)
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    conids_file.write_text("{corrupt", encoding="utf-8")
    monkeypatch.setattr(ibkr_helper, "_lookup_conid_remote", lambda **kw: 265599)
    assert ibkr_helper._resolve_conid(asset=aapl, quote=usd, exchange="SMART") == 265599

    # 2) Same-month future hit from mapping + empty exchange resolution + quote_symbol="USD" mirror (5717, 5726, 5822-5836)
    ibkr_helper._RUNTIME_CONID_CACHE.clear()
    conids_file.write_text(json.dumps({"future|MES||CME|20250620": 555111}), encoding="utf-8")
    monkeypatch.setattr(ibkr_helper, "_resolve_futures_exchange", lambda sym: "CME")
    fut_off = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 19))
    assert ibkr_helper._resolve_conid(asset=fut_off, quote=usd, exchange=None) == 555111
    assert getattr(fut_off, "_ibkr_resolved_expiration", None) == date(2025, 6, 20)

    # 3) force_refresh=True clears runtime + negative cache and mirrors alt_key when quote_symbol="USD" (5839-5863, 5872-5873)
    monkeypatch.setattr(ibkr_helper, "_lookup_conid_remote", lambda **kw: 555222)
    assert ibkr_helper._resolve_conid(asset=fut_off, quote=usd, exchange="CME", force_refresh=True) == 555222


def test_s3_helpers_and_merge_upload_conids_json(monkeypatch, tmp_path):
    monkeypatch.setattr(time, "sleep", lambda _: None)
    local_p = tmp_path / "conids.json"

    # _is_not_found_error: delegates to manager method, falls back on exception/missing
    cm_nf = SimpleNamespace(_is_not_found_error=lambda exc: True)
    assert ibkr_helper._is_not_found_error(cm_nf, RuntimeError("x")) is True
    cm_err = SimpleNamespace(_is_not_found_error=Mock(side_effect=RuntimeError("boom")))
    assert ibkr_helper._is_not_found_error(cm_err, RuntimeError("404 NoSuchKey")) is True
    assert ibkr_helper._is_not_found_error(SimpleNamespace(), RuntimeError("something else")) is False

    # _download_remote_conids_json: missing client, missing get_object, corrupt JSON, non-dict JSON
    assert ibkr_helper._download_remote_conids_json(SimpleNamespace(), bucket="b", key="k") == {}
    assert ibkr_helper._download_remote_conids_json(SimpleNamespace(_get_client=lambda: SimpleNamespace()), bucket="b", key="k") == {}
    bad_body = SimpleNamespace(read=lambda: b"{bad", close=lambda: None)
    assert ibkr_helper._download_remote_conids_json(
        SimpleNamespace(_get_client=lambda: SimpleNamespace(get_object=lambda **kw: {"Body": bad_body})), bucket="b", key="k"
    ) == {}
    list_body = SimpleNamespace(read=lambda: b"[1,2]", close=lambda: None)
    assert ibkr_helper._download_remote_conids_json(
        SimpleNamespace(_get_client=lambda: SimpleNamespace(get_object=lambda **kw: {"Body": list_body})), bucket="b", key="k"
    ) == {}

    # _persist_s3_marker swallows errors (5932-5933)
    monkeypatch.setattr(os, "replace", Mock(side_effect=OSError("replace fail")))
    ibkr_helper._persist_s3_marker(local_path=local_p, remote_key="k")
    monkeypatch.undo()
    monkeypatch.setattr(time, "sleep", lambda _: None)

    # _merge_upload_conids_json early guards (5952-5981)
    ibkr_helper._DISABLE_CONIDS_REMOTE_UPLOAD = True
    ibkr_helper._merge_upload_conids_json(SimpleNamespace(), local_p, mapping={}, required_keys=set())
    ibkr_helper._DISABLE_CONIDS_REMOTE_UPLOAD = False

    def _cm(**overrides):
        base = dict(
            enabled=True,
            mode=CacheMode.S3_READWRITE,
            _settings=SimpleNamespace(backend="s3", bucket="bkt"),
            remote_key_for=Mock(return_value="k"),
            _get_client=lambda: SimpleNamespace(get_object=Mock(), put_object=Mock()),
            on_local_update=Mock(),
        )
        base.update(overrides)
        return SimpleNamespace(**base)

    for cm in [
        _cm(_settings=SimpleNamespace(backend="local", bucket="bkt")),  # 5961
        _cm(remote_key_for=Mock(return_value="")),                     # 5966
        _cm(_settings=SimpleNamespace(backend="s3", bucket="")),       # 5971
        _cm(_get_client=None),                                         # 5976
        _cm(_get_client=lambda: SimpleNamespace()),                    # 5980
    ]:
        ibkr_helper._merge_upload_conids_json(cm, local_p, mapping={"a": 1}, required_keys={"a"})

    # Remote missing (404) -> puts with IfNoneMatch="*", verification fails once -> sleeps & retries -> succeeds on 2nd attempt
    s3_404 = SimpleNamespace(
        get_object=Mock(side_effect=RuntimeError("NoSuchKey 404")),
        put_object=Mock(),
    )
    cm_404 = _cm(_get_client=lambda: s3_404)
    monkeypatch.setattr(ibkr_helper, "_download_remote_conids_json", Mock(side_effect=[{}, {"a": 1}]))
    m = {"a": 1}
    ibkr_helper._merge_upload_conids_json(cm_404, local_p, mapping=m, required_keys={"a"}, max_attempts=3)
    assert s3_404.put_object.call_count == 2

    # Remote missing ETag -> raises ValueError (5999) and exhausts max_attempts -> warns (6037-6038)
    s3_no_etag = SimpleNamespace(
        get_object=Mock(return_value={"Body": io.BytesIO(b"{}")}),
        put_object=Mock(),
    )
    ibkr_helper._merge_upload_conids_json(
        _cm(_get_client=lambda: s3_no_etag), local_p, mapping={"a": 1}, required_keys={"a"}, max_attempts=2
    )

    # AccessDenied disables remote upload (6029-6034)
    s3_denied = SimpleNamespace(get_object=Mock(side_effect=RuntimeError("AccessDenied")), put_object=Mock())
    ibkr_helper._merge_upload_conids_json(
        _cm(_get_client=lambda: s3_denied), local_p, mapping={"a": 1}, required_keys={"a"}, max_attempts=2
    )
    assert ibkr_helper._DISABLE_CONIDS_REMOTE_UPLOAD is True


def test_option_remote_crypto_and_futures_conid_lookups(monkeypatch):
    # _as_expiration_date, _option_strike_text, _listed_option_strike
    assert ibkr_helper._as_expiration_date(datetime(2025, 7, 18, 12, 0)) == date(2025, 7, 18)
    assert ibkr_helper._as_expiration_date("20250718") == date(2025, 7, 18)
    assert ibkr_helper._as_expiration_date("07/18/2025") == date(2025, 7, 18)
    assert ibkr_helper._as_expiration_date("invalid") is None

    assert ibkr_helper._option_strike_text(SimpleNamespace(strike="bad")) == "BAD"
    assert ibkr_helper._option_strike_text(SimpleNamespace(strike=float("nan"))) == ""
    assert ibkr_helper._option_strike_text(SimpleNamespace(strike=150.5)) == "150p5"

    with pytest.raises(RuntimeError):
        ibkr_helper._listed_option_strike("bad", [100])
    with pytest.raises(RuntimeError):
        ibkr_helper._listed_option_strike(float("inf"), [100])
    assert ibkr_helper._listed_option_strike(150.5, ["bad", 150.5]) == "150.5"
    with pytest.raises(RuntimeError):
        ibkr_helper._listed_option_strike(999.0, [100.0])

    # _lookup_conid_option: missing fields, dict payload with non-dict entry, no match -> negative cache + raise
    with pytest.raises(RuntimeError):
        ibkr_helper._lookup_conid_option(asset=SimpleNamespace(symbol="AAPL", expiration=None, strike=150, right="CALL"), quote=None, exchange=None)

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 1001)
    opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 7, 18), strike=150.0, right="call")
    # Dict payload {"contracts": ["bad", {"maturityDate": "20250718", "conid": 7777}]} -> matches!
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(side_effect=[
            [],
            {"call": [150.0]},
            {"contracts": ["not-a-dict", {"maturityDate": "20250718", "conid": 7777, "tradingClass": "OTHER"}]},
        ]),
    )
    assert ibkr_helper._lookup_conid_option(asset=opt, quote=None, exchange="SMART") == 7777

    # No matching option conid -> records negative conid & raises (6180-6188)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(side_effect=[[], {"call": [150.0]}, {"contracts": []}]),
    )
    with pytest.raises(RuntimeError, match="Unable to resolve IBKR option conid"):
        ibkr_helper._lookup_conid_option(asset=opt, quote=None, exchange="SMART")

    # _lookup_conid_remote: future without expiration raises ValueError (6202)
    with pytest.raises(ValueError, match="explicit expiration"):
        ibkr_helper._lookup_conid_remote(asset=SimpleNamespace(symbol="ES", asset_type="future", expiration=None, auto_expiry=None), quote=None, exchange="CME")

    # _lookup_conid_remote: forex filtering edge branches (non-dict, missing conid, direct secType, currency mismatch, info_sec/base/quote mismatch)
    eur = Asset("EUR", asset_type=Asset.AssetType.FOREX)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(return_value=[
            "not-a-dict",
            {"secType": "CASH", "conid": None},
            {"secType": "CASH", "conid": 101, "symbol": "EUR", "currency": "GBP"},       # item_curr mismatch (6309)
            {"secType": "CASH", "conid": 102, "symbol": "EUR"},                           # info_sec mismatch (6320)
            {"secType": "CASH", "conid": 103, "symbol": "EUR"},                           # info_base mismatch (6328)
            {"secType": "CASH", "conid": 104, "symbol": "EUR"},                           # info_quote mismatch (6330)
            {"secType": "CASH", "conid": 105, "symbol": "EUR", "currency": "USD"},        # match!
        ]),
    )
    info_map = {
        102: {"secType": "STK", "currency": "USD"},
        103: {"secType": "CASH", "currency": "USD", "symbol": "GBP.USD"},
        104: {"secType": "CASH", "currency": "USD", "symbol": "EUR.CAD"},
    }
    monkeypatch.setattr(ibkr_helper, "_fetch_contract_info", lambda cid: info_map.get(cid, {}))
    assert ibkr_helper._lookup_conid_remote(asset=eur, quote=usd, exchange=None) == 105

    # _lookup_conid_crypto: non-list error, bad conid ints, venue match + currency mismatch/match, fallback_any, fail
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    monkeypatch.setattr(ibkr_helper, "queue_request", Mock(return_value={"bad": 1}))
    with pytest.raises(RuntimeError):
        ibkr_helper._lookup_conid_crypto(asset=btc, quote=usd)

    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(return_value=[
            {"conid": "bad-int", "currency": "EUR", "sections": [{"secType": "CRYPTO", "exchange": "PAXOS"}]},
            {"conid": 201, "currency": "EUR", "sections": [{"secType": "CRYPTO", "exchange": "ZEROHASH", "currency": "EUR"}]},
            {"conid": 202, "currency": "USD", "sections": [{"secType": "CRYPTO", "exchange": "ZEROHASH", "currency": "USD"}]},
        ]),
    )
    assert ibkr_helper._lookup_conid_crypto(asset=btc, quote=usd) == 202

    # fallback_any when no desired quote
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(return_value=[{"conid": 303, "sections": []}]),
    )
    assert ibkr_helper._lookup_conid_crypto(asset=btc, quote=None) == 303

    # Unable to resolve when desired quote set and no CRYPTO section matches
    with pytest.raises(RuntimeError, match="Unable to resolve IBKR crypto conid"):
        ibkr_helper._lookup_conid_crypto(asset=btc, quote=usd)


def test_futures_conid_lookup_same_month_tws_and_front_month(monkeypatch):
    # Helper guards
    assert ibkr_helper._future_contract_conid({"conid": "bad"}) is None
    ibkr_helper._remember_future_conid_mapping(mapping=None, keys_added=None, symbol="ES", exchange="CME", expiration="20250620", conid=1)
    ibkr_helper._remember_future_conid_mapping(mapping={}, keys_added=None, symbol="ES", exchange="CME", expiration="bad", conid=1)

    sel = ibkr_helper._select_future_contract_for_target(
        contracts=["not-dict", {"conid": "bad"}, {"conid": 1}, {"conid": 2, "expirationDate": "20250620"}],
        target="20250620",
    )
    assert sel[0]["conid"] == 2

    # _lookup_same_month_future_conid_from_mapping guards
    k = ibkr_helper.IbkrConidKey("future", "MES", "", "CME", "bad")
    assert ibkr_helper._lookup_same_month_future_conid_from_mapping(mapping={}, key=k) is None
    k2 = ibkr_helper.IbkrConidKey("future", "MES", "", "CME", "20250619")
    mapping = {
        "stock|AAPL|USD|SMART|": 1,
        "future|MES||CME|20250619": 2,
        "future|MES||CME|20250620": "bad-int",
        "future|MES||CME|20250621": 999,
    }
    assert ibkr_helper._lookup_same_month_future_conid_from_mapping(mapping=mapping, key=k2) == (999, "20250621")

    # _lookup_conid_future_tws malformed payload, non-dict contract, mismatched month, >7d diff
    fut_cl = Asset("CL", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20))
    monkeypatch.setattr(ibkr_helper, "queue_request", Mock(return_value="not-dict"))
    with pytest.raises(RuntimeError, match="malformed TWS"):
        ibkr_helper._lookup_conid_future_tws(asset=fut_cl, exchange="NYMEX", mapping=None, keys_added=None)

    monkeypatch.setattr(ibkr_helper, "queue_request", Mock(return_value={"contracts": ["bad"]}))
    with pytest.raises(RuntimeError, match="malformed TWS"):
        ibkr_helper._lookup_conid_future_tws(asset=fut_cl, exchange="NYMEX", mapping=None, keys_added=None)

    # Prior-month root (CL) attempt 2 (month_fallback=True): wrong month raises (6650), >7d skipped (6652)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(side_effect=[
            {"contracts": []},
            {"contracts": [{"conid": 1, "symbol": "CL", "exchange": "NYMEX", "secType": "FUT", "currency": "USD", "expiry": "20250920"}]},
        ]),
    )
    with pytest.raises(RuntimeError, match="mismatched TWS"):
        ibkr_helper._lookup_conid_future_tws(asset=fut_cl, exchange="NYMEX", mapping=None, keys_added=None)

    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(side_effect=[
            {"contracts": []},
            {"contracts": [{"conid": 1, "symbol": "CL", "exchange": "NYMEX", "secType": "FUT", "currency": "USD", "expiry": "20250601"}]},
        ]),
    )
    with pytest.raises(RuntimeError, match="contract_identity_not_found"):
        ibkr_helper._lookup_conid_future_tws(asset=fut_cl, exchange="NYMEX", mapping=None, keys_added=None)

    # _lookup_conid_future:
    # 1) Empty exchange -> resolves, raises on ambiguous, falls back on generic error (6686-6691)
    fut_future = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2099, 6, 20))
    monkeypatch.setattr(ibkr_helper, "_resolve_futures_exchange", Mock(side_effect=IbkrFuturesExchangeAmbiguousError("amb")))
    with pytest.raises(IbkrFuturesExchangeAmbiguousError):
        ibkr_helper._lookup_conid_future(asset=fut_future, exchange=None)

    monkeypatch.setattr(ibkr_helper, "_resolve_futures_exchange", Mock(side_effect=RuntimeError("err")))
    # Root negative cache hit (6708-6712)
    root_k = ibkr_helper.IbkrConidKey("future", "ES", "", "CME", "").to_key()
    ibkr_helper._NEGATIVE_CONID_CACHE[root_k] = {"ts": time.time(), "message": "cached root miss"}
    ibkr_helper._NEGATIVE_CONID_CACHE_LOADED = True
    with pytest.raises(ibkr_helper.IbkrFuturesConidLookupError, match="cached root miss"):
        ibkr_helper._lookup_conid_future(asset=fut_future, exchange=None)
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()

    # Non-dict payload retries with CONTFUT -> still non-dict raises RuntimeError (6736-6743)
    monkeypatch.setattr(ibkr_helper, "queue_request", Mock(side_effect=["bad1", "bad2"]))
    with pytest.raises(RuntimeError, match="Unexpected IBKR trsrv/futures"):
        ibkr_helper._lookup_conid_future(asset=fut_future, exchange="CME")

    # Empty contracts on expired future -> TWS discovers & clears negative cache (6749-6752)
    fut_old = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2020, 6, 19))
    monkeypatch.setattr(ibkr_helper, "queue_request", Mock(return_value={"ES": []}))
    monkeypatch.setattr(ibkr_helper, "_lookup_conid_future_tws", Mock(return_value=444555))
    assert ibkr_helper._lookup_conid_future(asset=fut_old, exchange="CME") == 444555

    # Empty contracts on non-expired future -> records negative & raises (6753-6755)
    with pytest.raises(ibkr_helper.IbkrFuturesConidLookupError):
        ibkr_helper._lookup_conid_future(asset=fut_future, exchange="CME")
    ibkr_helper._NEGATIVE_CONID_CACHE.clear()

    # Alternate date match warning (6814-6822) + bulk skip non-dict/bad-conid (6762, 6765)
    m_dict: dict[str, int] = {}
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(return_value={"ES": [
            "bad-contract",
            {"conid": "bad"},
            {"conid": 888001, "expirationDate": "20990621", "lastTradingDay": "20990620"},
        ]}),
    )
    assert ibkr_helper._lookup_conid_future(asset=fut_future, exchange="CME", mapping=m_dict) == 888001

    # Target missing with ambiguous same_month_dates -> records negative & raises (6833-6847)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(return_value={"ES": [
            {"conid": 888002, "expirationDate": "20990615"},
            {"conid": 888003, "expirationDate": "20990625"},
        ]}),
    )
    with pytest.raises(ibkr_helper.IbkrFuturesConidLookupError, match="unambiguous single contract"):
        ibkr_helper._lookup_conid_future(asset=fut_future, exchange="CME")

    # expiration=None selects earliest valid front-month contract (6850-6857)
    fut_no_exp = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(return_value={"ES": [
            {"conid": 9003, "expirationDate": "20251219"},
            {"conid": 9002, "expirationDate": "20250919"},
        ]}),
    )
    assert ibkr_helper._lookup_conid_future(asset=fut_no_exp, exchange="CME") == 9002


@pytest.mark.xfail(
    strict=True,
    reason="Production bug in ibkr_helper._lookup_conid_future: _exp_key returns 0 on unparseable dates so min() picks malformed contract over valid dates",
)
def test_lookup_conid_future_malformed_expiration_date_should_not_win(monkeypatch):
    fut_no_exp = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    monkeypatch.setattr(
        ibkr_helper,
        "queue_request",
        Mock(return_value={"ES": [
            {"conid": 9001, "expirationDate": "bad-date"},
            {"conid": 9002, "expirationDate": "20250919"},
        ]}),
    )
    assert ibkr_helper._lookup_conid_future(asset=fut_no_exp, exchange="CME") == 9002


# ---------------------------------------------------------------------------
# 8. Cache Files, Timesteps, Equity Actions, Metadata & Utilities
# ---------------------------------------------------------------------------

def test_cache_files_timesteps_equity_actions_and_metadata(monkeypatch, tmp_path):
    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)

    # _cache_file_for invalid equity_basis (6926)
    with pytest.raises(ValueError, match="Invalid equity split basis"):
        ibkr_helper._cache_file_for(
            asset=aapl, quote=None, timestep="day", exchange="SMART", source="Trades",
            include_after_hours=True, equity_basis="INVALID_BASIS",
        )

    # history_feed_is_delayed bad timestep fallback (6954-6955)
    assert ibkr_helper.history_feed_is_delayed("stock", "weird_ts") is True

    # _timestep_to_ibkr_bar: sec, hour, unsupported (6980-7014)
    assert ibkr_helper._timestep_to_ibkr_bar("15sec") == ("15sec", 15, "15second")
    assert ibkr_helper._timestep_to_ibkr_bar("2hour") == ("2h", 7200, "2hour")
    with pytest.raises(ValueError):
        ibkr_helper._timestep_to_ibkr_bar("3fortnights")

    # _normalize_history_source: empty & unsupported (7052, 7060)
    monkeypatch.setenv("IBKR_HISTORY_SOURCE", "")
    assert ibkr_helper._normalize_history_source("   ") == ibkr_helper.IBKR_DEFAULT_HISTORY_SOURCE
    with pytest.raises(ValueError):
        ibkr_helper._normalize_history_source("VWAP")

    # _get_cached_equity_actions: blank symbol, NaN, negative split, duplicate dates, naive index (7067-7109)
    assert ibkr_helper._get_cached_equity_actions("").empty

    from lumibot.tools.yahoo_helper import YahooHelper

    for bad_df in [
        pd.DataFrame({"Dividends": [float("nan")], "Stock Splits": [0.0]}, index=[pd.Timestamp("2025-01-02")]),
        pd.DataFrame({"Dividends": [0.0], "Stock Splits": [-2.0]}, index=[pd.Timestamp("2025-01-02")]),
        pd.DataFrame({"Dividends": [0.0, 0.0], "Stock Splits": [0.0, 0.0]}, index=[pd.Timestamp("2025-01-02"), pd.Timestamp("2025-01-02")]),
    ]:
        ibkr_helper._IBKR_EQUITY_ACTIONS_CACHE.clear()
        monkeypatch.setattr(YahooHelper, "get_symbol_data", staticmethod(lambda *a, _d=bad_df, **kw: _d))
        with pytest.raises(RuntimeError, match="corporate_actions_unavailable"):
            ibkr_helper._get_cached_equity_actions("AAPL")

    good_naive_df = pd.DataFrame({"Dividends": [0.25], "Stock Splits": [0.0]}, index=[pd.Timestamp("2025-01-02")])
    ibkr_helper._IBKR_EQUITY_ACTIONS_CACHE.clear()
    monkeypatch.setattr(YahooHelper, "get_symbol_data", staticmethod(lambda *a, **kw: good_naive_df))
    acts = ibkr_helper._get_cached_equity_actions("AAPL")
    assert len(acts) == 1 and acts.index.tz is not None

    # _verified_current_equity_basis: empty sessions & missing coverage_through (7175, 7195)
    import lumibot.tools.helpers as helpers_mod

    monkeypatch.setattr(helpers_mod, "get_trading_days", lambda **kw: pd.DataFrame())
    with pytest.raises(RuntimeError, match="session calendar unavailable"):
        ibkr_helper._verified_current_equity_basis("AAPL", datetime(2025, 6, 5, 18, 0, tzinfo=timezone.utc))
    monkeypatch.undo()
    monkeypatch.setattr(ibkr_helper, "_get_cached_equity_actions", lambda s, last_needed_datetime=None: pd.DataFrame(columns=["Dividends", "Stock Splits"]))
    with pytest.raises(RuntimeError, match="coverage is unknown"):
        ibkr_helper._verified_current_equity_basis("AAPL", datetime(2025, 6, 5, 18, 0, tzinfo=timezone.utc))

    # _append_equity_corporate_actions_daily: empty, env disabled, blank symbol, actions fetch failure, naive index (7213-7277)
    assert ibkr_helper._append_equity_corporate_actions_daily(pd.DataFrame(), aapl)[1] is False
    df_naive_bar = _sample_ohlcv([pd.Timestamp("2025-01-02 16:00")])
    monkeypatch.setenv("LUMIBOT_IBKR_ENRICH_EQUITY_CORPORATE_ACTIONS", "false")
    assert ibkr_helper._append_equity_corporate_actions_daily(df_naive_bar, aapl)[1] is False
    monkeypatch.setenv("LUMIBOT_IBKR_ENRICH_EQUITY_CORPORATE_ACTIONS", "true")
    assert ibkr_helper._append_equity_corporate_actions_daily(df_naive_bar, SimpleNamespace(symbol=""))[1] is False

    monkeypatch.setattr(ibkr_helper, "_get_cached_equity_actions", Mock(side_effect=RuntimeError("yf down")))
    out_unverified, chg = ibkr_helper._append_equity_corporate_actions_daily(df_naive_bar, aapl)
    assert chg is True and out_unverified.attrs.get("actions_verified") is False

    # Verified actions with naive frame index (7277)
    acts_ok = pd.DataFrame(
        {"Dividends": [0.5], "Stock Splits": [0.0]},
        index=pd.DatetimeIndex([pd.Timestamp("2025-01-02", tz=LUMIBOT_DEFAULT_PYTZ)]),
    )
    out_verified, chg2 = ibkr_helper._append_equity_corporate_actions_daily(df_naive_bar, aapl, actions=acts_ok)
    assert chg2 is True and float(out_verified["dividend"].iloc[0]) == pytest.approx(0.5)

    # _max_period_for_bar, _legacy_cache_file, _read_cache_frame, _write_cache_frame, _read_json, _write_json, _fetch_contract_info
    assert ibkr_helper._max_period_for_bar("unknown") == f"{ibkr_helper.IBKR_HISTORY_MAX_POINTS}min"
    assert ibkr_helper._legacy_cache_file(tmp_path / "x.parquet", "invalid") is None
    assert ibkr_helper._legacy_cache_file(tmp_path / "other" / "x.parquet", "hour") is None

    # Corrupt parquet, empty parquet, and "datetime" column parquet (7364-7372)
    corrupt_pq = tmp_path / "corrupt.parquet"
    corrupt_pq.write_bytes(b"not parquet")
    assert ibkr_helper._read_cache_frame(corrupt_pq).empty

    empty_pq = tmp_path / "empty.parquet"
    pd.DataFrame().to_parquet(empty_pq)
    assert ibkr_helper._read_cache_frame(empty_pq).empty

    col_pq = tmp_path / "col.parquet"
    pd.DataFrame({"datetime": ["2025-06-02T14:00:00Z"], "close": [100.0]}).to_parquet(col_pq)
    df_col = ibkr_helper._read_cache_frame(col_pq)
    assert len(df_col) == 1 and isinstance(df_col.index, pd.DatetimeIndex)

    # _write_cache_frame non-DatetimeIndex raises ValueError (7388)
    with pytest.raises(ValueError, match="indexed by datetime"):
        ibkr_helper._write_cache_frame(tmp_path / "bad.parquet", pd.DataFrame({"close": [1.0]}))

    # _read_json valid & corrupt, _write_json upload error
    jpath = tmp_path / "info.json"
    jpath.write_text('{"a": 1}', encoding="utf-8")
    assert ibkr_helper._read_json(jpath) == {"a": 1}
    jpath.write_text("{bad", encoding="utf-8")
    assert ibkr_helper._read_json(jpath) == {}
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: SimpleNamespace(
        ensure_local_file=Mock(side_effect=RuntimeError("ens")),
        on_local_update=Mock(side_effect=RuntimeError("upd")),
    ))
    ibkr_helper._write_json(jpath, {"b": 2})

    # _fetch_contract_info None & non-dict (7446, 7450)
    monkeypatch.setattr(ibkr_helper, "queue_request", Mock(side_effect=[None, ["not-dict"]]))
    assert ibkr_helper._fetch_contract_info(123) == {}
    assert ibkr_helper._fetch_contract_info(123) == {}

    # _maybe_apply_future_contract_metadata: non-future, _resolve_conid error, bad mult/tick, read-only setattr errors (7458-7511)
    ibkr_helper._maybe_apply_future_contract_metadata(asset=aapl, exchange="SMART")
    fut = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20))
    monkeypatch.setattr(ibkr_helper, "_resolve_conid", Mock(side_effect=RuntimeError("conid fail")))
    ibkr_helper._maybe_apply_future_contract_metadata(asset=fut, exchange="CME")

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 99001)
    monkeypatch.setattr(ibkr_helper, "_fetch_contract_info", lambda cid: {"multiplier": "bad", "minTick": "bad"})
    ibkr_helper._maybe_apply_future_contract_metadata(asset=fut, exchange="CME")

    class _ReadOnlyFuture:
        asset_type = Asset.AssetType.FUTURE
        symbol = "MES"
        expiration = date(2025, 6, 20)

        def __setattr__(self, name, value):
            raise RuntimeError("read only")

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kw: 99002)
    monkeypatch.setattr(ibkr_helper, "_fetch_contract_info", lambda cid: {"multiplier": "50", "minTick": "0.25"})
    ibkr_helper._maybe_apply_future_contract_metadata(asset=_ReadOnlyFuture(), exchange="CME")

    # _conid_key crypto default venue (7545) & non-date expiration fallback (7550-7551)
    ck = ibkr_helper._conid_key(SimpleNamespace(asset_type="crypto", symbol="BTC", expiration="2025-Q3"), None, None)
    assert ck.exchange == "ZEROHASH" and ck.expiration == "2025-Q3"

    # _to_utc non-pytz tzinfo fallback (7586-7588)
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_DEFAULT_PYTZ", timezone.utc)
    dt_utc = ibkr_helper._to_utc(datetime(2025, 6, 2, 12, 0))
    assert dt_utc == datetime(2025, 6, 2, 12, 0, tzinfo=timezone.utc)
