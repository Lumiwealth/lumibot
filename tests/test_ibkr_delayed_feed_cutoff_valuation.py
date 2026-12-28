"""Regression tests for IBKR delayed-feed cutoff alignment and futures end-of-run valuation.

Reproduces the live Dec 28, 2026 16:03:50 ET crash where an intraday IBKR futures backtest
ending "today" moved ``datetime_end`` to a sub-minute cutoff (``15:43:50.229139 ET``) inside an
unfinished minute bar. On the final tick, valuing an open dated ``MES`` future either hit
``when >= max_ts + 1 min`` (when ``15:43`` was not published yet) or failed ``Data.check_data``
(``15:43:50 > 15:43:00`` with ``strict_end_check=True``), returning ``None`` during open CME
hours and failing the entire backtest via ``record_missing_valuation``.
"""

from __future__ import annotations

import datetime as dt
from datetime import date, timedelta, timezone

import pandas as pd
import pytest
import pytz

import lumibot.tools.ibkr_helper as ibkr_helper
from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
from lumibot.entities import Asset, Data
from lumibot.tools.ibkr_history_health import (
    ibkr_history_health_snapshot,
    reset_ibkr_history_health_for_testing,
)

NY = pytz.timezone("America/New_York")


def _minute_frame(
    start_et: dt.datetime,
    end_et: dt.datetime,
    *,
    freq: str = "1min",
    open_base: float = 6100.25,
    close_offset: float = 5.5,
) -> pd.DataFrame:
    idx = pd.date_range(start=start_et, end=end_et, freq=freq, tz=NY)
    opens = [open_base + i * 0.25 for i in range(len(idx))]
    closes = [o + close_offset for o in opens]
    frame = pd.DataFrame(
        {
            "open": opens,
            "high": [c + 0.5 for c in closes],
            "low": [o - 0.5 for o in opens],
            "close": closes,
            "volume": [100.0] * len(idx),
        },
        index=idx,
    )
    frame.index = frame.index.tz_convert("UTC")
    return frame


def _slice_provider(frames_by_key):
    """Return a fake ``ibkr_helper.get_price_data`` serving slices up to requested window."""

    def get_price_data(*, asset, timestep, start_dt, end_dt, **_kwargs):
        key = (getattr(asset, "symbol", None), str(getattr(asset, "asset_type", "")), str(timestep))
        frame = frames_by_key.get(key)
        if frame is None:
            key_fallback = (getattr(asset, "symbol", None), str(timestep))
            frame = frames_by_key.get(key_fallback)
        if frame is None or frame.empty:
            return pd.DataFrame()
        start = pd.Timestamp(start_dt).tz_convert("UTC")
        end = pd.Timestamp(end_dt).tz_convert("UTC")
        return frame.loc[(frame.index >= start) & (frame.index <= end)].copy()

    return get_price_data


def _install_minute_data(source, asset, frame: pd.DataFrame, *, routed: bool):
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    data = Data(asset, frame.copy(), timestep="minute", quote=usd)
    data.strict_end_check = True
    data.repair_times_and_fill(data.df.index)
    prefetch_start = frame.index.min().to_pydatetime() - timedelta(days=10)
    if routed:
        key, legacy_key = source._build_dataset_keys(asset, usd, "minute")
        source._data_store[key] = data
        source._data_store[legacy_key] = data
        adapter = source._registry._adapters["ibkr"]
        adapter._fully_loaded_series.add(key)
        adapter._prefetch_start_by_series[key] = prefetch_start
    else:
        key, legacy_key = source._build_dataset_keys(asset, usd, "minute", source.exchange)
        source._data_store[key] = data
        source._data_store[legacy_key] = data
        source._fully_loaded_series.add(key)
        source._prefetch_start_by_series[key] = prefetch_start
    return data


@pytest.fixture(autouse=True)
def _block_live_ibkr_network(monkeypatch):
    """Ensure every test in this module is strictly offline."""

    def _unexpected_call(**kwargs):
        raise AssertionError(f"Unexpected live ibkr_helper.get_price_data call: {kwargs}")

    monkeypatch.setattr(ibkr_helper, "get_price_data", _unexpected_call)


def test_routed_mes_dec28_160350_cutoff_floors_to_completed_minute_and_values_open_future(monkeypatch):
    """Exact Dec 28, 2026 16:03:50.229139 ET prod reproduction (MES 5m + dated MES valuation)."""
    reset_ibkr_history_health_for_testing()
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    cutoff_utc = asof_utc - ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY
    expected_safe_end_et = NY.localize(dt.datetime(2026, 12, 28, 15, 42, 0))

    mes_cont = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    mes_dated = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))

    # 5m bars exist up to 15:40 ET; 1m bars exist up to 15:42 ET (15:43 forming/unpublished).
    bars_5m = _minute_frame(
        dt.datetime(2026, 12, 28, 9, 30),
        dt.datetime(2026, 12, 28, 15, 40),
        freq="5min",
        open_base=6100.0,
    )
    bars_1m = _minute_frame(
        dt.datetime(2026, 12, 28, 9, 30),
        dt.datetime(2026, 12, 28, 15, 42),
        freq="1min",
        open_base=6100.25,
    )

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)
    monkeypatch.setattr(
        ibkr_helper,
        "get_price_data",
        _slice_provider(
            {
                ("MES", "5minute"): bars_5m,
                ("MES", "minute"): bars_1m,
            }
        ),
    )

    start = NY.localize(dt.datetime(2026, 12, 28, 14, 0))
    source = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source.load_data()
    source._update_datetime(start)

    # First strategy bar prefetch sets feed_cutoff_end and floors datetime_end cleanly.
    hist = source.get_historical_prices(mes_cont, 10, "5minute")
    assert hist is not None and len(hist.df) == 10
    assert source.feed_cutoff_end == cutoff_utc
    assert source.datetime_end.second == 0
    assert source.datetime_end.microsecond == 0
    assert pd.Timestamp(source.datetime_end) <= pd.Timestamp(expected_safe_end_et)

    # Advance to the final backtest tick and value the open dated MES position.
    source._update_datetime(source.datetime_end)
    price = source.get_last_price(mes_dated)
    assert price is not None and price > 0
    snapshot = source.get_price_snapshot(mes_dated)
    assert snapshot is not None and snapshot["price"] == price
    assert ibkr_history_health_snapshot()["required_failures"] == []


def test_routed_futures_valuation_subminute_residue_inside_last_bar_returns_bar_open_no_lookahead(monkeypatch):
    """Fix A: max_ts < when < max_ts + 1 min must read open of max_ts, not raise or return None."""
    reset_ibkr_history_health_for_testing()
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_now_utc",
        lambda: dt.datetime(2026, 12, 29, 0, 0, tzinfo=timezone.utc),
    )
    mes_dated = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))
    bars_1m = _minute_frame(
        dt.datetime(2026, 12, 28, 15, 35),
        dt.datetime(2026, 12, 28, 15, 43),
        freq="1min",
        open_base=6100.0,
        close_offset=9.75,
    )
    expected_open = float(bars_1m.iloc[-1]["open"])
    forming_close = float(bars_1m.iloc[-1]["close"])

    start = NY.localize(dt.datetime(2026, 12, 28, 15, 35))
    when_subminute = NY.localize(dt.datetime(2026, 12, 28, 15, 43, 50, 229139))
    source = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=when_subminute + timedelta(minutes=1),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source.load_data()
    source.datetime_end = when_subminute
    source.feed_cutoff_end = None
    _install_minute_data(source, mes_dated, bars_1m, routed=True)
    source._update_datetime(when_subminute)

    price = source.get_last_price(mes_dated)
    assert price == pytest.approx(expected_open)
    assert price != pytest.approx(forming_close)


def test_routed_futures_valuation_delayed_feed_edge_uses_latest_published_bar(monkeypatch):
    """Fix B: when at live delayed-feed edge and latest 1m bar lags 1-10m, value at max_ts."""
    reset_ibkr_history_health_for_testing()
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_now_utc",
        lambda: dt.datetime(2026, 12, 29, 0, 0, tzinfo=timezone.utc),
    )
    mes_dated = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))
    bars_1m = _minute_frame(
        dt.datetime(2026, 12, 28, 15, 30),
        dt.datetime(2026, 12, 28, 15, 42),
        freq="1min",
        open_base=6110.0,
    )
    expected_mark = float(bars_1m.iloc[-1]["open"])

    start = NY.localize(dt.datetime(2026, 12, 28, 15, 30))
    cutoff_et = NY.localize(dt.datetime(2026, 12, 28, 15, 43, 50, 229139))
    source = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=cutoff_et + timedelta(minutes=1),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source.load_data()
    source.datetime_end = cutoff_et
    source.feed_cutoff_end = cutoff_et.astimezone(timezone.utc)
    _install_minute_data(source, mes_dated, bars_1m, routed=True)
    source._update_datetime(cutoff_et)

    price = source.get_last_price(mes_dated)
    assert price == pytest.approx(expected_mark)
    assert ibkr_history_health_snapshot()["required_failures"] == []


def test_routed_delayed_feed_lagging_3min_clamps_datetime_end_and_marks_fully_loaded(monkeypatch):
    """When IBKR delayed feed trails the nominal 20m cutoff by 2-4m, clamp datetime_end to last bar."""
    reset_ibkr_history_health_for_testing()
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    mes_dated = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))
    # Nominal safe_end is 15:42:00 ET, but IBKR only published up to 15:39:00 ET (3m lag).
    bars_1m = _minute_frame(
        dt.datetime(2026, 12, 28, 14, 0),
        dt.datetime(2026, 12, 28, 15, 39),
        freq="1min",
        open_base=6120.0,
    )
    expected_clamped_end = NY.localize(dt.datetime(2026, 12, 28, 15, 39, 0))

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)
    monkeypatch.setattr(ibkr_helper, "get_price_data", _slice_provider({("MES", "minute"): bars_1m}))

    start = NY.localize(dt.datetime(2026, 12, 28, 14, 30))
    source = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source.load_data()
    source._update_datetime(start)

    hist = source.get_historical_prices(mes_dated, 5, "minute")
    assert hist is not None and len(hist.df) == 5
    assert source.datetime_end == expected_clamped_end
    assert source.datetime_end.tzinfo == start.tzinfo

    # Valuation at the clamped end succeeds cleanly with zero missing-valuation records.
    source._update_datetime(source.datetime_end)
    price = source.get_last_price(mes_dated)
    assert price == pytest.approx(float(bars_1m.iloc[-1]["open"]))
    assert ibkr_history_health_snapshot()["required_failures"] == []


def test_routed_stock_intraday_ending_today_floors_and_clamps_datetime_end(monkeypatch):
    """Intraday stock IBKR backtest ending today floors to completed minute and clamps small tail lag."""
    reset_ibkr_history_health_for_testing()
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    cutoff_utc = asof_utc - ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY
    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)

    bars_1m_full = _minute_frame(
        dt.datetime(2026, 12, 28, 9, 30),
        dt.datetime(2026, 12, 28, 15, 42),
        freq="1min",
        open_base=245.0,
    )
    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)
    monkeypatch.setattr(ibkr_helper, "get_price_data", _slice_provider({("AAPL", "minute"): bars_1m_full}))

    start = NY.localize(dt.datetime(2026, 12, 28, 10, 0))
    source = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
        config={"backtesting_data_routing": {"default": "ibkr"}},
    )
    source.load_data()
    source._update_datetime(start)
    source.get_historical_prices(aapl, 5, "minute")

    assert source.feed_cutoff_end == cutoff_utc
    assert source.datetime_end == NY.localize(dt.datetime(2026, 12, 28, 15, 42, 0))
    assert source.datetime_end.second == 0 and source.datetime_end.microsecond == 0

    # Now test a 4-minute delayed tail lag on intraday stock prefetch -> clamps to 15:38:00 ET.
    bars_1m_lagged = _minute_frame(
        dt.datetime(2026, 12, 28, 9, 30),
        dt.datetime(2026, 12, 28, 15, 38),
        freq="1min",
        open_base=245.0,
    )
    monkeypatch.setattr(ibkr_helper, "get_price_data", _slice_provider({("AAPL", "minute"): bars_1m_lagged}))
    source_lagged = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
        config={"backtesting_data_routing": {"default": "ibkr"}},
    )
    source_lagged.load_data()
    source_lagged._update_datetime(start)
    source_lagged.get_historical_prices(aapl, 5, "minute")
    assert source_lagged.datetime_end == NY.localize(dt.datetime(2026, 12, 28, 15, 38, 0))


def test_routed_historical_and_midrun_gaps_still_return_none_and_fail_loudly():
    """Negative controls: historical gaps, mid-run holes, and multi-hour outages MUST stay None."""
    reset_ibkr_history_health_for_testing()
    mes_dated = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))

    # 1) Pure historical run (feed_cutoff_end is None) with 5m gap during open CME hours.
    hist_bars = _minute_frame(
        dt.datetime(2025, 1, 8, 13, 30),
        dt.datetime(2025, 1, 8, 13, 55),
        freq="1min",
        open_base=5950.0,
    )
    start_hist = NY.localize(dt.datetime(2025, 1, 8, 13, 30))
    gap_when = NY.localize(dt.datetime(2025, 1, 8, 14, 0))
    source_hist = RoutedBacktestingPandas(
        datetime_start=start_hist,
        datetime_end=NY.localize(dt.datetime(2025, 1, 8, 15, 0)),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source_hist.load_data()
    source_hist.feed_cutoff_end = None
    _install_minute_data(source_hist, mes_dated, hist_bars, routed=True)
    source_hist._update_datetime(gap_when)

    assert source_hist.get_last_price(mes_dated) is None
    source_hist.record_missing_valuation(mes_dated)
    failures = ibkr_history_health_snapshot()["required_failures"]
    assert len(failures) == 1
    assert failures[0]["timestep"] == "valuation"
    assert failures[0]["symbol"] == "MES"

    # 2) Live-cutoff run (feed_cutoff_end set) with MID-RUN gap days before cutoff.
    mes_dec = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))
    midrun_bars = _minute_frame(
        dt.datetime(2026, 12, 22, 13, 30),
        dt.datetime(2026, 12, 22, 13, 55),
        freq="1min",
        open_base=6050.0,
    )
    source_mid = RoutedBacktestingPandas(
        datetime_start=NY.localize(dt.datetime(2026, 12, 22, 13, 30)),
        datetime_end=NY.localize(dt.datetime(2026, 12, 28, 15, 42)),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source_mid.load_data()
    source_mid.feed_cutoff_end = NY.localize(dt.datetime(2026, 12, 28, 15, 43, 50)).astimezone(timezone.utc)
    _install_minute_data(source_mid, mes_dec, midrun_bars, routed=True)
    source_mid._update_datetime(NY.localize(dt.datetime(2026, 12, 22, 14, 0)))
    assert source_mid.get_last_price(mes_dec) is None

    # 3) Live-cutoff run with large (>10m) outage at the end must NOT swallow the outage.
    outage_bars = _minute_frame(
        dt.datetime(2026, 12, 28, 13, 0),
        dt.datetime(2026, 12, 28, 15, 15),
        freq="1min",
        open_base=6100.0,
    )
    source_outage = RoutedBacktestingPandas(
        datetime_start=NY.localize(dt.datetime(2026, 12, 28, 13, 0)),
        datetime_end=NY.localize(dt.datetime(2026, 12, 28, 15, 42)),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source_outage.load_data()
    source_outage.feed_cutoff_end = NY.localize(dt.datetime(2026, 12, 28, 15, 43, 50)).astimezone(timezone.utc)
    _install_minute_data(source_outage, mes_dec, outage_bars, routed=True)
    source_outage._update_datetime(NY.localize(dt.datetime(2026, 12, 28, 15, 42)))
    assert source_outage.get_last_price(mes_dec) is None


def test_routed_large_outage_does_not_clamp_datetime_end(monkeypatch):
    """A genuine multi-hour data outage near the end must NOT clamp router.datetime_end."""
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    mes_dated = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))
    # 2+ hours missing before 15:42 ET.
    outage_bars = _minute_frame(
        dt.datetime(2026, 12, 28, 10, 0),
        dt.datetime(2026, 12, 28, 13, 30),
        freq="1min",
        open_base=6100.0,
    )
    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)
    monkeypatch.setattr(ibkr_helper, "get_price_data", _slice_provider({("MES", "minute"): outage_bars}))

    start = NY.localize(dt.datetime(2026, 12, 28, 10, 30))
    source = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source.load_data()
    source._update_datetime(start)
    source.get_historical_prices(mes_dated, 5, "minute")

    # Floored to 15:42:00 ET by cutoff, but NOT clamped back to 13:30:00 ET.
    assert source.datetime_end == NY.localize(dt.datetime(2026, 12, 28, 15, 42, 0))


def test_routed_daily_bars_and_expiry_bounded_future_do_not_clamp_datetime_end(monkeypatch):
    """Daily futures prefetches and expiry-bounded dated contracts must never clamp datetime_end."""
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    expected_safe_end = NY.localize(dt.datetime(2026, 12, 28, 15, 42, 0))

    mes_cont = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    mes_expiring = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 27))

    bars_1m = _minute_frame(
        dt.datetime(2026, 12, 28, 14, 0),
        dt.datetime(2026, 12, 28, 15, 42),
        freq="1min",
        open_base=6100.0,
    )
    # Daily bar is timestamped at midnight/earlier on Dec 28 (within 2 days of datetime_end).
    bars_1d = _minute_frame(
        dt.datetime(2026, 12, 18, 0, 0),
        dt.datetime(2026, 12, 28, 0, 0),
        freq="1D",
        open_base=6080.0,
    )
    # Expired contract's last bar ended on Dec 27 (requested_end clamped to Dec 28 00:00 < 15:42).
    bars_expiring = _minute_frame(
        dt.datetime(2026, 12, 26, 18, 0),
        dt.datetime(2026, 12, 27, 23, 55),
        freq="1min",
        open_base=6090.0,
    )

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)
    monkeypatch.setattr(
        ibkr_helper,
        "get_price_data",
        _slice_provider(
            {
                ("MES", "cont_future", "minute"): bars_1m,
                ("MES", "cont_future", "day"): bars_1d,
                ("MES", "future", "minute"): bars_expiring,
            }
        ),
    )

    start = NY.localize(dt.datetime(2026, 12, 28, 14, 30))
    source = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    source.load_data()
    source._update_datetime(start)

    source.get_historical_prices(mes_cont, 5, "minute")
    assert source.datetime_end == expected_safe_end

    # Fetching daily bars and an earlier-expiring contract must keep datetime_end at 15:42:00 ET.
    source.get_historical_prices(mes_cont, 5, "day")
    assert source.datetime_end == expected_safe_end
    source.get_historical_prices(mes_expiring, 5, "minute")
    assert source.datetime_end == expected_safe_end


def test_direct_ibkr_futures_subminute_and_delayed_cutoff_parity(monkeypatch):
    """Direct InteractiveBrokersRESTBacktesting has the same sub-minute & delayed-cutoff safety."""
    reset_ibkr_history_health_for_testing()
    monkeypatch.setattr(
        ibkr_helper,
        "_ibkr_history_now_utc",
        lambda: dt.datetime(2026, 12, 29, 0, 0, tzinfo=timezone.utc),
    )
    mes_dated = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))

    # 1) Sub-minute residue inside last minute bar [15:43:00, 15:44:00) -> returns bar open (no look-ahead).
    bars_1m = _minute_frame(
        dt.datetime(2026, 12, 28, 15, 35),
        dt.datetime(2026, 12, 28, 15, 43),
        freq="1min",
        open_base=6105.0,
        close_offset=7.5,
    )
    expected_open = float(bars_1m.iloc[-1]["open"])
    forming_close = float(bars_1m.iloc[-1]["close"])
    when_subminute = NY.localize(dt.datetime(2026, 12, 28, 15, 43, 50, 229139))

    direct = InteractiveBrokersRESTBacktesting(
        datetime_start=NY.localize(dt.datetime(2026, 12, 28, 15, 35)),
        datetime_end=when_subminute + timedelta(minutes=1),
        exchange="CME",
    )
    direct.datetime_end = when_subminute
    _install_minute_data(direct, mes_dated, bars_1m, routed=False)
    direct._update_datetime(when_subminute)

    price = direct.get_last_price(mes_dated)
    assert price == pytest.approx(expected_open)
    assert price != pytest.approx(forming_close)

    # 2) Direct IBKR delayed-feed cutoff floors to completed minute & clamps small delayed tail.
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    cutoff_utc = asof_utc - ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY
    lagged_bars = _minute_frame(
        dt.datetime(2026, 12, 28, 14, 0),
        dt.datetime(2026, 12, 28, 15, 39),
        freq="1min",
        open_base=6125.0,
    )
    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)
    monkeypatch.setattr(ibkr_helper, "get_price_data", _slice_provider({("MES", "minute"): lagged_bars}))

    direct_live = InteractiveBrokersRESTBacktesting(
        datetime_start=NY.localize(dt.datetime(2026, 12, 28, 14, 30)),
        datetime_end=asof_et,
        exchange="CME",
    )
    direct_live._update_datetime(NY.localize(dt.datetime(2026, 12, 28, 14, 30)))
    hist = direct_live.get_historical_prices(mes_dated, 5, "minute")
    assert hist is not None and len(hist.df) == 5
    assert direct_live.feed_cutoff_end == cutoff_utc
    assert direct_live.datetime_end == NY.localize(dt.datetime(2026, 12, 28, 15, 39, 0))

    direct_live._update_datetime(direct_live.datetime_end)
    assert direct_live.get_last_price(mes_dated) == pytest.approx(float(lagged_bars.iloc[-1]["open"]))
    assert ibkr_history_health_snapshot()["required_failures"] == []

    # 3) Negative control on direct IBKR: historical open-session gap still returns None.
    direct_gap = InteractiveBrokersRESTBacktesting(
        datetime_start=NY.localize(dt.datetime(2025, 1, 8, 13, 30)),
        datetime_end=NY.localize(dt.datetime(2025, 1, 8, 15, 0)),
        exchange="CME",
    )
    mes_hist = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
    hist_bars = _minute_frame(
        dt.datetime(2025, 1, 8, 13, 30),
        dt.datetime(2025, 1, 8, 13, 55),
        freq="1min",
        open_base=5950.0,
    )
    _install_minute_data(direct_gap, mes_hist, hist_bars, routed=False)
    direct_gap._update_datetime(NY.localize(dt.datetime(2025, 1, 8, 14, 0)))
    assert direct_gap.get_last_price(mes_hist) is None


@pytest.mark.parametrize("order", [("A", "B"), ("B", "A")])
def test_routed_and_direct_tail_clamp_measures_against_fixed_feed_endpoint(monkeypatch, order):
    """CodeRabbit Major #1: tail lag must be measured against the fixed safe feed endpoint,
    so A=15:33 (9m lag <= 10m) and B=15:24 (18m lag > 10m) produce 15:33 in BOTH lookup orders."""
    reset_ibkr_history_health_for_testing()
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)

    frames = {
        "A": _minute_frame(dt.datetime(2026, 12, 28, 14, 0), dt.datetime(2026, 12, 28, 15, 33), freq="1min"),
        "B": _minute_frame(dt.datetime(2026, 12, 28, 14, 0), dt.datetime(2026, 12, 28, 15, 24), freq="1min"),
    }
    expected_end = NY.localize(dt.datetime(2026, 12, 28, 15, 33, 0))
    start = NY.localize(dt.datetime(2026, 12, 28, 14, 30))

    # Routed path
    routed = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
        config={"backtesting_data_routing": {"default": "ibkr"}},
    )
    routed.load_data()
    adapter = routed._registry._adapters["ibkr"]
    adapter._end_at_feed_cutoff(Asset("A", asset_type=Asset.AssetType.STOCK), "minute")
    for sym in order:
        adapter._clamp_end_to_delayed_tail(
            frames[sym], "minute", asset=Asset(sym, asset_type=Asset.AssetType.STOCK)
        )
    assert routed.datetime_end == expected_end

    # Direct IBKR path
    direct = InteractiveBrokersRESTBacktesting(
        datetime_start=start,
        datetime_end=asof_et,
        exchange="SMART",
    )
    direct._end_at_feed_cutoff(Asset("A", asset_type=Asset.AssetType.STOCK), "minute")
    for sym in order:
        direct._clamp_end_to_delayed_tail(
            frames[sym], "minute", asset=Asset(sym, asset_type=Asset.AssetType.STOCK)
        )
    assert direct.datetime_end == expected_end


def test_end_at_feed_cutoff_never_publishes_inverted_bounds(monkeypatch):
    """CodeRabbit Minor #2: if safe_end <= datetime_start, never invert datetime_end < datetime_start."""
    reset_ibkr_history_health_for_testing()
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)

    # safe_end = 15:42:00 ET, while start = 15:42:30 ET (> safe_end)
    start = NY.localize(dt.datetime(2026, 12, 28, 15, 42, 30))
    asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

    routed = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    routed.load_data()
    routed._registry._adapters["ibkr"]._end_at_feed_cutoff(asset, "5minute")
    assert routed.datetime_end >= routed.datetime_start
    assert routed.datetime_end == start
    failures = ibkr_history_health_snapshot()["required_failures"]
    assert any(f.get("reason") == "delayed_history_window_unavailable" for f in failures)

    reset_ibkr_history_health_for_testing()
    direct = InteractiveBrokersRESTBacktesting(
        datetime_start=start,
        datetime_end=asof_et,
        exchange="CME",
    )
    direct._end_at_feed_cutoff(asset, "5minute")
    assert direct.datetime_end >= direct.datetime_start
    assert direct.datetime_end == start
    failures_direct = ibkr_history_health_snapshot()["required_failures"]
    assert any(f.get("reason") == "delayed_history_window_unavailable" for f in failures_direct)


def test_future_end_date_next_year_2027_clamps_cleanly_across_datasource_ibkr_and_alpaca(monkeypatch):
    """Setting backtesting_end in the future (e.g. 2027-12-31) must floor sub-minute residue
    in DataSourceBacktesting and respect Alpaca's 16-minute and IBKR's 20-minute delayed feeds."""
    from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting
    from lumibot.strategies._strategy import _Strategy

    reset_ibkr_history_health_for_testing()
    start_dt = NY.localize(dt.datetime(2026, 12, 14, 9, 30))
    future_end = NY.localize(dt.datetime(2027, 12, 31, 16, 0))
    _, clamped_now = _Strategy.verify_backtest_inputs(start_dt, future_end)

    # 1) RoutedBacktestingPandas (inherits DataSourceBacktesting) strips sub-minute residue immediately.
    routed = RoutedBacktestingPandas(
        datetime_start=start_dt,
        datetime_end=clamped_now,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    assert routed.datetime_end.second == 0
    assert routed.datetime_end.microsecond == 0
    assert routed.datetime_end < clamped_now

    # 2) AlpacaBacktesting (full_window=True, minute) clamps a future/live end before the 16-min delay.
    alpaca = AlpacaBacktesting(
        datetime_start=start_dt,
        datetime_end=clamped_now,
        config={"API_KEY": "test-key", "API_SECRET": "test-secret"},
        timestep="minute",
        full_window=True,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    expected_upper = (
        dt.datetime.now(timezone.utc) - timedelta(minutes=AlpacaBacktesting.ALPACA_RECENT_OPRA_DELAY_MINUTES)
    )
    assert alpaca.datetime_end.second == 0
    assert alpaca.datetime_end.microsecond == 0
    assert alpaca.datetime_end.astimezone(timezone.utc) <= expected_upper
    assert alpaca.datetime_end > alpaca.datetime_start


@pytest.mark.parametrize("order", [("A", "B"), ("B", "A")])
def test_delayed_tail_prefetch_uses_fixed_safe_end_with_provider_trimming_both_orders(monkeypatch, order):
    """Fetching 5m stock A (ends 15:40) and 1m stock B (ends 15:39) with provider trimming
    must yield 15:39:00 ET in BOTH lookup orders for both routed and direct IBKR sources."""
    reset_ibkr_history_health_for_testing()
    asof_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_utc = asof_et.astimezone(timezone.utc)
    expected_end = NY.localize(dt.datetime(2026, 12, 28, 15, 39, 0))
    start = NY.localize(dt.datetime(2026, 12, 28, 10, 0))

    bars_a_5m = _minute_frame(
        dt.datetime(2026, 12, 28, 9, 30),
        dt.datetime(2026, 12, 28, 15, 40),
        freq="5min",
        open_base=100.0,
    )
    bars_b_1m = _minute_frame(
        dt.datetime(2026, 12, 28, 9, 30),
        dt.datetime(2026, 12, 28, 15, 39),
        freq="1min",
        open_base=200.0,
    )

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_utc)
    monkeypatch.setattr(
        ibkr_helper,
        "get_price_data",
        _slice_provider(
            {
                ("AAA", "5minute"): bars_a_5m,
                ("BBB", "minute"): bars_b_1m,
            }
        ),
    )

    assets = {
        "A": (Asset("AAA", asset_type=Asset.AssetType.STOCK), "5minute"),
        "B": (Asset("BBB", asset_type=Asset.AssetType.STOCK), "minute"),
    }

    # Routed IBKR path
    routed = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=asof_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
        config={"backtesting_data_routing": {"default": "ibkr"}},
    )
    routed.load_data()
    routed._update_datetime(start)
    for key in order:
        asset, ts = assets[key]
        hist = routed.get_historical_prices(asset, 5, ts)
        assert hist is not None and len(hist.df) == 5
    assert routed.datetime_end == expected_end

    # Direct IBKR path
    direct = InteractiveBrokersRESTBacktesting(
        datetime_start=start,
        datetime_end=asof_et,
        exchange="SMART",
    )
    direct._update_datetime(start)
    for key in order:
        asset, ts = assets[key]
        hist = direct.get_historical_prices(asset, 5, ts)
        assert hist is not None and len(hist.df) == 5
    assert direct.datetime_end == expected_end


@pytest.mark.parametrize("order", [("A", "B"), ("B", "A")])
def test_contract_bound_exclusion_independent_of_mutable_run_end_both_orders(monkeypatch, order):
    """Expiry- and roll-bounded dated futures must remain excluded from tail clamping even after
    another asset lowers datetime_end below the contract bound, in both lookup orders."""
    from lumibot.tools import futures_roll

    reset_ibkr_history_health_for_testing()

    # 1) Expiry-bounded dated future across both Routed and Direct IBKR:
    #    asof = 2026-12-28 00:29:50 ET -> safe_end = 2026-12-28 00:08:00 ET
    #    Asset A (continuous ES) ends at 23:59 (9m lag <= 10m -> clamps run end to 23:59)
    #    Dated future B (MES exp 2026-12-27 -> expiry bound 2026-12-28 00:00 < 00:08) ends at 23:58 (10m lag)
    asof_exp_et = NY.localize(dt.datetime(2026, 12, 28, 0, 29, 50, 123456))
    asof_exp_utc = asof_exp_et.astimezone(timezone.utc)
    start_exp = NY.localize(dt.datetime(2026, 12, 27, 20, 0))
    expected_exp_end = NY.localize(dt.datetime(2026, 12, 27, 23, 59, 0))

    es_cont = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    mes_exp = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 27))
    bars_es = _minute_frame(dt.datetime(2026, 12, 27, 18, 0), dt.datetime(2026, 12, 27, 23, 59), freq="1min")
    bars_mes_exp = _minute_frame(dt.datetime(2026, 12, 27, 18, 0), dt.datetime(2026, 12, 27, 23, 58), freq="1min")

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_exp_utc)
    monkeypatch.setattr(
        ibkr_helper,
        "get_price_data",
        _slice_provider(
            {
                ("ES", "cont_future", "minute"): bars_es,
                ("MES", "future", "minute"): bars_mes_exp,
            }
        ),
    )

    exp_assets = {"A": es_cont, "B": mes_exp}

    routed = RoutedBacktestingPandas(
        datetime_start=start_exp,
        datetime_end=asof_exp_et,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    routed.load_data()
    routed._update_datetime(start_exp)
    for key in order:
        routed.get_historical_prices(exp_assets[key], 5, "minute")
    assert routed.datetime_end == expected_exp_end

    direct_exp = InteractiveBrokersRESTBacktesting(
        datetime_start=start_exp,
        datetime_end=asof_exp_et,
        exchange="CME",
    )
    direct_exp._update_datetime(start_exp)
    for key in order:
        direct_exp.get_historical_prices(exp_assets[key], 5, "minute")
    assert direct_exp.datetime_end == expected_exp_end

    # 2) Roll-bounded dated future on Direct IBKR:
    #    safe_end = 15:42, stock A ends at 15:33, dated future B has roll bound 15:34 and tail 15:32.
    asof_roll_et = NY.localize(dt.datetime(2026, 12, 28, 16, 3, 50, 229139))
    asof_roll_utc = asof_roll_et.astimezone(timezone.utc)
    start_roll = NY.localize(dt.datetime(2026, 12, 28, 14, 0))
    expected_roll_end = NY.localize(dt.datetime(2026, 12, 28, 15, 33, 0))
    roll_dt_et = NY.localize(dt.datetime(2026, 12, 28, 15, 34, 0))

    stock_a = Asset("AAA", asset_type=Asset.AssetType.STOCK)
    mes_roll = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19))
    bars_a = _minute_frame(dt.datetime(2026, 12, 28, 9, 30), dt.datetime(2026, 12, 28, 15, 33), freq="1min")
    bars_b = _minute_frame(dt.datetime(2026, 12, 28, 9, 30), dt.datetime(2026, 12, 28, 15, 32), freq="1min")

    monkeypatch.setattr(ibkr_helper, "_ibkr_history_now_utc", lambda: asof_roll_utc)
    monkeypatch.setattr(futures_roll, "contract_roll_date", lambda _sym, _exp: roll_dt_et)
    monkeypatch.setattr(
        ibkr_helper,
        "get_price_data",
        _slice_provider(
            {
                ("AAA", "stock", "minute"): bars_a,
                ("MES", "future", "minute"): bars_b,
            }
        ),
    )

    direct_roll = InteractiveBrokersRESTBacktesting(
        datetime_start=start_roll,
        datetime_end=asof_roll_et,
        exchange="CME",
    )
    direct_roll.mark_continuous_future_root("MES")
    direct_roll._update_datetime(start_roll)
    roll_assets = {"A": stock_a, "B": mes_roll}
    for key in order:
        direct_roll.get_historical_prices(roll_assets[key], 5, "minute")
    assert direct_roll.datetime_end == expected_roll_end


def test_datasource_backtesting_flooring_preserves_short_subminute_window_and_never_inverts():
    """CodeRabbit Minor: short sub-minute runs (e.g. 10:00:30 -> 10:01:45) must not invert bounds."""
    # Short valid window where flooring would invert (10:01:45 -> 10:00:00 < 10:00:30):
    # keep the legacy 1-minute subtraction (10:00:45 > 10:00:30).
    short_start = NY.localize(dt.datetime(2026, 12, 28, 10, 0, 30))
    short_end = NY.localize(dt.datetime(2026, 12, 28, 10, 1, 45))
    src_short = RoutedBacktestingPandas(
        datetime_start=short_start,
        datetime_end=short_end,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    assert src_short.datetime_end == NY.localize(dt.datetime(2026, 12, 28, 10, 0, 45))
    assert src_short.datetime_end > src_short.datetime_start

    # Sub-1-minute window: never invert datetime_end < datetime_start, and direct clock updates
    # with progress reporting enabled must not raise ZeroDivisionError.
    tiny_start = NY.localize(dt.datetime(2026, 12, 28, 10, 0, 30))
    tiny_end = NY.localize(dt.datetime(2026, 12, 28, 10, 0, 45))
    src_tiny = RoutedBacktestingPandas(
        datetime_start=tiny_start,
        datetime_end=tiny_end,
        show_progress_bar=True,
        log_backtest_progress_to_file=False,
    )
    assert src_tiny.datetime_end == tiny_start
    assert src_tiny.datetime_end >= src_tiny.datetime_start
    src_tiny._update_datetime(tiny_start)

    # Also verify print_progress_bar directly on collapsed datetime and numeric ranges.
    import io

    from lumibot.tools.helpers import print_progress_bar

    buf = io.StringIO()
    print_progress_bar(tiny_start, tiny_start, tiny_start, dt.datetime.now(), file=buf)
    assert "100.00%" in buf.getvalue()
    buf_before = io.StringIO()
    print_progress_bar(tiny_start - timedelta(seconds=5), tiny_start, tiny_start, dt.datetime.now(), file=buf_before)
    assert "0.00%" in buf_before.getvalue()
    buf_num = io.StringIO()
    print_progress_bar(5, 5, 5, dt.datetime.now(), file=buf_num)
    assert "100.00%" in buf_num.getvalue()

    # Multi-minute window with sub-minute residue still floors cleanly to the completed minute.
    normal_start = NY.localize(dt.datetime(2026, 12, 28, 10, 0, 0))
    normal_end = NY.localize(dt.datetime(2026, 12, 28, 10, 15, 45, 500000))
    src_normal = RoutedBacktestingPandas(
        datetime_start=normal_start,
        datetime_end=normal_end,
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    assert src_normal.datetime_end == NY.localize(dt.datetime(2026, 12, 28, 10, 14, 0))
    assert src_normal.datetime_end.second == 0
    assert src_normal.datetime_end.microsecond == 0
