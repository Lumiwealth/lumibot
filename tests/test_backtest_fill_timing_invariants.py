"""Fill timing and data visibility invariants for offline backtests.

LumiBot's fill contract (docsrc/backtesting.how_orders_fill.rst, "How backtest orders fill"):
an order fills at the next available price AFTER the order time, never at a price from before
it. A market order fills at the open of the first bar that opens at or after the order time.
An order placed after the session close fills at the next session's open.

And the data contract (RULE #1, docs/BACKTESTING_ARCHITECTURE.md): a strategy never reads a
price field of a bar that has not ended yet.

These tests run every offline data source we can build from in-memory bars (PandasData,
ThetaData pandas, routed sources on a non-IBKR route, routed public crypto) for stocks and
crypto on minute, hour and day bars. Perpetual daily fills and reads are covered by
tests/test_routed_binance_bulk.py (Binance and public routes). Option fills keep their own
tests (tests/backtest/test_backtesting_broker_processing.py, option fill price sources).

Known exceptions that predate 4.6.107 are listed as strict xfails with the reason, so they are
documented, not silently accepted, and a fix makes them fail loudly here.
"""

import logging
import tempfile
from datetime import datetime

import numpy as np
import pandas as pd
import pytest

from lumibot.backtesting import PandasDataBacktesting
from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
from lumibot.backtesting.thetadata_backtesting_pandas import ThetaDataBacktestingPandas
from lumibot.entities import Asset, Data
from lumibot.strategies import Strategy

NY = "America/New_York"
USD = Asset("USD", "forex")
BAR = {"minute": pd.Timedelta(minutes=1), "hour": pd.Timedelta(hours=1), "day": pd.Timedelta(days=1)}


@pytest.fixture(autouse=True)
def _offline(monkeypatch):
    import lumibot.tools.thetadata_helper as thetadata_helper

    monkeypatch.setenv("LUMIBOT_SHARED_BARS", "false")
    monkeypatch.setattr(ThetaDataBacktestingPandas, "kill_processes_by_name", lambda *_a, **_k: None)
    monkeypatch.setattr(ThetaDataBacktestingPandas, "_update_pandas_data", lambda *_a, **_k: None)
    monkeypatch.setattr(thetadata_helper, "reset_theta_terminal_tracking", lambda *_a, **_k: None)


def _index(kind, step):
    if kind == "247":
        freq = {"minute": "1min", "hour": "1h", "day": "1D"}[step]
        start, end = ("2026-04-01", "2026-07-15") if step == "day" else ("2026-06-01", "2026-06-04")
        return pd.date_range(start, end, freq=freq, tz="UTC", inclusive="left")
    days = pd.bdate_range("2026-04-01", "2026-07-15") if step == "day" else pd.bdate_range("2026-06-01", "2026-06-05")
    if step == "day":
        # Daily stock rows labeled at the New York date (midnight); the bar opens at 09:30.
        return pd.DatetimeIndex([pd.Timestamp(d).tz_localize(NY) for d in days])
    freq = {"minute": "1min", "hour": "1h"}[step]
    out = []
    for d in days:
        session_open = pd.Timestamp(d).tz_localize(NY) + pd.Timedelta(hours=9, minutes=30)
        out.extend(pd.date_range(session_open, session_open + pd.Timedelta(hours=6, minutes=30), freq=freq, inclusive="left"))
    return pd.DatetimeIndex(out)


def _bars(index, seed=11):
    rng = np.random.default_rng(seed)
    n = len(index)
    opens = np.round(100 + np.arange(n) * 0.01 + rng.normal(0, 0.3, n), 4)  # every open is distinct
    closes = np.round(opens + rng.normal(0, 0.3, n), 4)
    return pd.DataFrame({"open": opens, "high": np.maximum(opens, closes) + 0.5,
                         "low": np.minimum(opens, closes) - 0.5, "close": closes, "volume": 1e4}, index=index)


def _source(name):
    if name == "pandas":
        return PandasDataBacktesting
    if name == "theta":
        return ThetaDataBacktestingPandas
    route = name.split("_", 1)[1]

    class Routed(RoutedBacktestingPandas):
        def __init__(self, *args, **kwargs):
            kwargs["config"] = {"backtesting_data_routing": {k: route for k in ("default", "stock", "crypto", "crypto_future")}}
            super().__init__(*args, **kwargs)

    return Routed


ASSETS = {"stock": (Asset("SPY"), "stock"), "crypto": (Asset("BTC", "crypto"), "247")}


def _run(source, asset_name, step, *, submit_on=(3, 9, 15), start_offset=None, length=None, market=None, sleeptime=None):
    """Run a fixed-schedule market-order backtest and record order times, fills and every
    newest bar the strategy could read."""
    asset, kind = ASSETS[asset_name]
    index = _index(kind, step)
    frame = _bars(index)
    data = Data(asset, frame, timestep=step, quote=USD)
    rec = {"orders": {}, "fills": [], "reads": []}

    class Schedule(Strategy):
        def initialize(self):
            self.set_market(market or ("24/7" if kind == "247" else "NYSE"))
            self.sleeptime = sleeptime or {"minute": "1M", "hour": "60M", "day": "1D"}[step]
            self.placed = False
            self.k = 0

        def on_trading_iteration(self):
            self.k += 1
            now = pd.Timestamp(self.get_datetime())
            bars = self.get_historical_prices(asset, 3, step, quote=USD)
            if bars is not None and bars.df is not None and not bars.df.empty:
                rec["reads"].append((now, pd.Timestamp(bars.df.index[-1])))
            due = (not self.placed and submit_on(now)) if callable(submit_on) else self.k in submit_on
            if due:
                self.placed = True
                order = self.create_order(asset, 1, "buy", quote=USD)
                rec["orders"][order.identifier] = now
                self.submit_order(order)

        def on_filled_order(self, position, order, price, quantity, multiplier):
            rec["fills"].append((order.identifier, pd.Timestamp(self.get_datetime()), float(price)))

    start = index[0] + (start_offset if start_offset is not None else (pd.Timedelta(days=40) if step == "day" else pd.Timedelta(days=1)))
    end = start + (length if length is not None else (pd.Timedelta(days=30) if step == "day" else pd.Timedelta(days=2) if step == "hour" else pd.Timedelta(hours=8)))
    logging.disable(logging.WARNING)
    try:
        Schedule.backtest(
            _source(source), start.to_pydatetime(), end.to_pydatetime(), pandas_data=[data], budget=1e6,
            benchmark_asset=None, risk_free_rate=0, analyze_backtest=False, show_plot=False, show_tearsheet=False,
            save_tearsheet=False, show_indicators=False, save_logfile=False, save_stats_file=False,
            logdir=tempfile.mkdtemp(), quote_asset=USD, show_progress_bar=False,
        )
    finally:
        logging.disable(logging.NOTSET)
    return frame, rec, kind


def _bar_open_times(frame, kind, step):
    # A daily stock row is labeled at its New York date; its first price is the 09:30 open.
    if kind == "stock" and step == "day":
        return frame.index + pd.Timedelta(hours=9, minutes=30)
    return frame.index


MATRIX = [(src, a, step) for src in ("pandas", "theta", "routed_alpaca", "routed_public")
          for a in ASSETS for step in ("minute", "hour", "day")
          if not (src == "routed_public" and a != "crypto")]


@pytest.mark.parametrize("mid_bar", [False, True], ids=["order_at_bar_open", "order_inside_bar"])
@pytest.mark.parametrize("source,asset_name,step", MATRIX)
def test_market_order_fills_at_the_next_bar_open_at_or_after_the_order(source, asset_name, step, mid_bar):
    # order_inside_bar: a 24/7 daily strategy that wakes at 00:00 New York (04:00 UTC), four
    # hours into the UTC day. The open of that day is a price from BEFORE the order, so the
    # order must fill at the next day's open.
    if mid_bar and not (ASSETS[asset_name][1] == "247" and step == "day"):
        pytest.skip("only a 24/7 daily bar starts at a different time than the strategy wakes")
    offset = pd.Timedelta(days=40, hours=4) if mid_bar else None
    frame, rec, kind = _run(source, asset_name, step, start_offset=offset)
    assert rec["orders"], "no order was placed"
    assert len(rec["fills"]) == len(rec["orders"]), rec
    opens_at = _bar_open_times(frame, kind, step)
    for order_id, fill_time, price in rec["fills"]:
        order_time = rec["orders"][order_id]
        # (a) never before the order time.
        assert fill_time >= order_time, (str(order_time), str(fill_time))
        # (b) the open of the first bar that opens at or after the order time.
        first = int(np.argmax(opens_at >= order_time))
        assert opens_at[first] >= order_time
        assert price == pytest.approx(float(frame["open"].iloc[first])), (
            source, asset_name, step, str(order_time), price, str(opens_at[first]))
        # Never a price from an earlier bar.
        earlier = frame["open"].iloc[:first]
        assert not np.isclose(earlier.to_numpy(), price).any() or float(frame["open"].iloc[first]) == price


@pytest.mark.parametrize("source", ["theta", "routed_alpaca"])
def test_daily_order_placed_while_the_market_is_closed_fills_at_the_next_session_open(source):
    """(c) On daily bars a market order placed on a Saturday fills at Monday's open, never at
    Friday's prices. (Plain PandasData does not run the strategy on days without bars.)"""
    saturday = lambda now: now.dayofweek == 5  # noqa: E731
    frame, rec, kind = _run(source, "stock", "day", submit_on=saturday, market="24/7")
    assert rec["orders"] and rec["fills"], rec
    order_id, fill_time, price = rec["fills"][0]
    order_time = rec["orders"][order_id]
    monday = (order_time + pd.Timedelta(days=2)).normalize()
    assert fill_time >= order_time
    assert price == pytest.approx(float(frame.loc[monday, "open"])), (str(order_time), str(fill_time), price)


@pytest.mark.xfail(strict=True, reason=(
    "Pre-4.6.107 behavior, reported Nov 28 2026, not changed in 4.6.108: on minute bars an order "
    "placed after the last bar of the session (17:00, stock or futures data with a gap) fills at once "
    "at the open of the last bar before the order (15:59), a price from before the order. The "
    "contract (and docs/BACKTESTING_SESSION_GAPS_AND_DATA_GAPS.md) says the next open after the gap."))
@pytest.mark.parametrize("source", ["pandas", "theta", "routed_alpaca"])
def test_minute_order_placed_after_the_close_fills_at_the_next_session_open(source):
    after_close = lambda now: now.hour >= 17 and now.day == 2  # noqa: E731
    frame, rec, kind = _run(source, "stock", "minute", submit_on=after_close, market="24/7", sleeptime="30M",
                            start_offset=pd.Timedelta(days=1), length=pd.Timedelta(days=2))
    assert rec["orders"] and rec["fills"], rec
    order_id, fill_time, price = rec["fills"][0]
    next_open = pd.Timestamp("2026-06-03 09:30", tz=NY)
    assert price == pytest.approx(float(frame.loc[next_open, "open"])), (str(fill_time), price)


@pytest.mark.xfail(strict=True, reason=(
    "Pre-4.6.107 behavior, reported Nov 28 2026, not changed in 4.6.108: with daily stock bars an "
    "order placed at 12:00 fills at that day's 09:30 open, a price from before the order. The "
    "contract says the next price after the order: with only open and close, the close."))
@pytest.mark.parametrize("source", ["theta", "routed_alpaca"])
def test_daily_stock_order_placed_at_noon_fills_at_the_close_not_the_open(source):
    noon = lambda now: now.hour == 12 and now.dayofweek < 5  # noqa: E731
    frame, rec, kind = _run(source, "stock", "day", submit_on=noon, market="24/7", sleeptime="60M",
                            length=pd.Timedelta(days=3))
    assert rec["orders"] and rec["fills"], rec
    order_id, fill_time, price = rec["fills"][0]
    day = rec["orders"][order_id].normalize()
    assert price == pytest.approx(float(frame.loc[day, "close"])), (str(fill_time), price)


VISIBILITY =[(src, a, step) for (src, a, step) in MATRIX]
# Strategy reads of daily rows labeled at the START of their day. Pre-4.6.107 behavior kept on
# purpose for these sources (non-crypto unchanged; plain PandasData and Theta crypto unchanged):
# the newest row can be the day still forming. Routed crypto sources drop it since 4.6.107.
KNOWN_DAILY_EXCEPTIONS = {
    ("pandas", "stock", "day"), ("pandas", "crypto", "day"), ("theta", "stock", "day"),
    ("theta", "crypto", "day"), ("routed_alpaca", "stock", "day"),
}


@pytest.mark.parametrize("source,asset_name,step", [
    pytest.param(*case, marks=pytest.mark.xfail(
        strict=True, reason="pre-4.6.107 behavior kept: a start-labeled daily row is visible while its day is forming"))
    if case in KNOWN_DAILY_EXCEPTIONS else case
    for case in VISIBILITY
])
def test_strategy_never_reads_a_bar_that_has_not_ended(source, asset_name, step):
    """(d) Every bar the strategy reads ended at or before the strategy clock."""
    frame, rec, kind = _run(source, asset_name, step)
    assert rec["reads"]
    for now, newest_label in rec["reads"]:
        assert newest_label + BAR[step] <= now, (source, asset_name, step, str(now), str(newest_label))
