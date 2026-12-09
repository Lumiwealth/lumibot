"""TDD regression tests for vertical option spread no-arbitrage guards across all fill and valuation paths.

Covers:
1. SMART_LIMIT multileg pricing & fills when mixing a same-bar real leg with an estimated leg
   (sibling IV calibration + no-arbitrage bounds).
2. SMART_LIMIT multileg pricing & fills when two real prints inside a volatile bar invert strikes
   or exceed strike width (synchronized Black-Scholes harmonization).
3. _fill_multileg_children_at_market_open rejecting stale/midnight option bars instead of filling
   from df["open"].iloc[-1], plus sibling IV calibration & no-arbitrage harmonization.
4. _fill_package_at_net_limit harmonizing real-vs-real and mixed-source vertical-spread violations.
5. option_marks_for_valuation harmonizing mixed-source and real-vs-real vertical-spread inversions
   while leaving valid real same-bar marks untouched.
6. BacktestingBroker.get_quote() refusing to fabricate fresh synthetic bid/ask quotes from stale
   (prior-bar or midnight daily trade-only) raw_quote.price values.
"""

from datetime import date, datetime
from types import SimpleNamespace

import pandas as pd
import pytest
import pytz

from lumibot.backtesting.backtesting_broker import BacktestingBroker
from lumibot.entities import Asset, Bars, Order, Quote, SmartLimitConfig


NY = pytz.timezone("America/New_York")


class _FakeTradeOnlySource:
    IS_BACKTESTING_DATA_SOURCE = True
    SOURCE = "ALPACA"
    _timestep = "minute"
    market = "NYSE"
    tzinfo = NY

    def __init__(self, now_dt, frames, raw_quotes=None, timestep="minute"):
        self._datetime = now_dt
        self._frames = frames
        self._raw_quotes = raw_quotes or {}
        self._timestep = timestep
        self._data_store = {}

    def get_datetime(self):
        return self._datetime

    def quotes_have_bid_ask(self, asset=None):
        return False

    def get_quote(self, asset, quote=None, exchange=None):
        return self._raw_quotes.get(asset)

    def get_last_price(self, asset, quote=None, exchange=None):
        df = self._frames.get(asset)
        if df is None or df.empty:
            return None
        sub = df[df.index <= self._datetime]
        if sub.empty:
            return None
        return float(sub["close"].iloc[-1])

    def get_historical_prices(self, asset, length, timestep=None, timeshift=None, quote=None, **kwargs):
        df = self._frames.get(asset)
        if df is None or df.empty:
            return None
        sub = df[df.index <= self._datetime].tail(length)
        if sub.empty:
            return None
        return Bars(sub.copy(), self.SOURCE, asset)

    def get_chains(self, asset):
        return {}


def _make_broker(ds):
    broker = BacktestingBroker(data_source=ds)
    broker._datetime = ds._datetime
    return broker


def _spy_put_assets():
    spy = Asset("SPY", asset_type="stock")
    put_558 = Asset("SPY", asset_type="option", expiration=date(2025, 4, 25), strike=558.0, right="put")
    put_553 = Asset("SPY", asset_type="option", expiration=date(2025, 4, 25), strike=553.0, right="put")
    return spy, put_558, put_553


def test_smart_limit_multileg_calibrates_estimated_leg_and_prevents_spread_inversion():
    """SMART_LIMIT multileg close on a put credit spread where 558P prints $32.65 on the current
    bar and 553P is estimated from a stale lower-spot / higher-IV prior bar must calibrate 553P
    from 558P's current-bar IV so net spread debit stays within [0, $5.00]."""
    spy, put_558, put_553 = _spy_put_assets()
    now = NY.localize(datetime(2025, 4, 9, 13, 28))
    prev = NY.localize(datetime(2025, 4, 8, 15, 59))

    frames = {
        spy: pd.DataFrame(
            {"open": [496.0, 535.0], "high": [497.0, 536.0], "low": [495.0, 534.0], "close": [496.0, 535.0], "volume": [10000, 10000]},
            index=pd.DatetimeIndex([prev, now]),
        ),
        # 558P prints right now at $32.65 (at SPY=535 -> IV ~42%)
        put_558: pd.DataFrame(
            {"open": [32.65], "high": [32.65], "low": [32.65], "close": [32.65], "volume": [5]},
            index=pd.DatetimeIndex([now]),
        ),
        # 553P last printed yesterday at huge IV ($82.00 when SPY=496 -> IV ~180% -> estimates >$55 at SPY=535!)
        put_553: pd.DataFrame(
            {"open": [82.00], "high": [82.00], "low": [82.00], "close": [82.00], "volume": [2]},
            index=pd.DatetimeIndex([prev]),
        ),
    }
    ds = _FakeTradeOnlySource(now, frames)
    broker = _make_broker(ds)

    leg_558 = Order("s", put_558, 10, Order.OrderSide.BUY_TO_CLOSE)
    leg_553 = Order("s", put_553, 10, Order.OrderSide.SELL_TO_CLOSE)
    parent = Order(
        "s",
        Asset("SPY", asset_type="multileg"),
        10,
        Order.OrderSide.BUY,
        order_class=Order.OrderClass.MULTILEG,
        child_orders=[leg_558, leg_553],
        order_type=Order.OrderType.SMART_LIMIT,
        smart_limit=SmartLimitConfig(),
    )
    strategy = SimpleNamespace(name="s", log_message=lambda *a, **k: None)

    net_fill, cancel = broker._smart_limit_backtest_price(parent, strategy, None, None, None)
    assert cancel is False
    assert net_fill is not None
    assert 0.0 <= net_fill <= 5.05, f"Closing debit on a $5 put spread must be in [0, $5], got {net_fill:.2f}"

    filled = {}
    broker._execute_filled_order = lambda order, price, filled_quantity, strategy: filled.__setitem__(float(order.asset.strike), float(price))
    assert broker._fill_multileg_smart_limit_children(parent, strategy, net_fill) is True
    assert filled[558.0] >= filled[553.0], f"558P ({filled[558.0]}) must be >= 553P ({filled[553.0]})"
    assert filled[558.0] - filled[553.0] <= 5.05, f"Spread debit cannot exceed $5 width: {filled[558.0] - filled[553.0]:.2f}"


def test_smart_limit_multileg_harmonizes_real_vs_real_volatile_bar_inversion():
    """Even when BOTH legs printed real trades inside the same volatile minute bar at opposite
    ends of a fast underlying swing (558P=$32.65 vs 553P=$57.43), SMART_LIMIT pricing & fills
    must harmonize to arbitrage-free prices with 0 <= P(558) - P(553) <= $5.00."""
    spy, put_558, put_553 = _spy_put_assets()
    now = NY.localize(datetime(2025, 4, 9, 13, 28))

    frames = {
        spy: pd.DataFrame(
            {"open": [535.0], "high": [540.0], "low": [520.0], "close": [535.0], "volume": [50000]},
            index=pd.DatetimeIndex([now]),
        ),
        put_558: pd.DataFrame(
            {"open": [32.65], "high": [32.65], "low": [32.65], "close": [32.65], "volume": [3]},
            index=pd.DatetimeIndex([now]),
        ),
        put_553: pd.DataFrame(
            {"open": [57.43], "high": [57.43], "low": [57.43], "close": [57.43], "volume": [2]},
            index=pd.DatetimeIndex([now]),
        ),
    }
    ds = _FakeTradeOnlySource(now, frames)
    broker = _make_broker(ds)

    leg_558 = Order("s", put_558, 10, Order.OrderSide.BUY_TO_CLOSE)
    leg_553 = Order("s", put_553, 10, Order.OrderSide.SELL_TO_CLOSE)
    parent = Order(
        "s",
        Asset("SPY", asset_type="multileg"),
        10,
        Order.OrderSide.BUY,
        order_class=Order.OrderClass.MULTILEG,
        child_orders=[leg_558, leg_553],
        order_type=Order.OrderType.SMART_LIMIT,
        smart_limit=SmartLimitConfig(),
    )
    strategy = SimpleNamespace(name="s", log_message=lambda *a, **k: None)

    net_fill, cancel = broker._smart_limit_backtest_price(parent, strategy, None, None, None)
    assert cancel is False
    assert net_fill is not None
    assert 0.0 <= net_fill <= 5.05, f"Volatile-bar SMART_LIMIT debit must be in [0, $5], got {net_fill:.2f}"

    filled = {}
    broker._execute_filled_order = lambda order, price, filled_quantity, strategy: filled.__setitem__(float(order.asset.strike), float(price))
    assert broker._fill_multileg_smart_limit_children(parent, strategy, net_fill) is True
    assert filled[558.0] >= filled[553.0]
    assert filled[558.0] - filled[553.0] <= 5.05


def test_smart_limit_multileg_opening_credit_spread_cannot_exceed_strike_width():
    """An opening SELL SMART_LIMIT put credit spread where 558P=$57.43 and 553P=$32.65 would
    otherwise produce a positive +$24.78 net credit (> $5.00 width) and fill directly.
    Harmonization must keep opening credit inside [0, $5.00]."""
    spy, put_558, put_553 = _spy_put_assets()
    now = NY.localize(datetime(2025, 4, 9, 13, 28))

    frames = {
        spy: pd.DataFrame(
            {"open": [535.0], "high": [540.0], "low": [520.0], "close": [535.0], "volume": [50000]},
            index=pd.DatetimeIndex([now]),
        ),
        put_558: pd.DataFrame(
            {"open": [57.43], "high": [57.43], "low": [57.43], "close": [57.43], "volume": [3]},
            index=pd.DatetimeIndex([now]),
        ),
        put_553: pd.DataFrame(
            {"open": [32.65], "high": [32.65], "low": [32.65], "close": [32.65], "volume": [2]},
            index=pd.DatetimeIndex([now]),
        ),
    }
    ds = _FakeTradeOnlySource(now, frames)
    broker = _make_broker(ds)

    leg_558 = Order("s", put_558, 10, Order.OrderSide.SELL_TO_OPEN)
    leg_553 = Order("s", put_553, 10, Order.OrderSide.BUY_TO_OPEN)
    parent = Order(
        "s",
        Asset("SPY", asset_type="multileg"),
        10,
        Order.OrderSide.SELL,
        order_class=Order.OrderClass.MULTILEG,
        child_orders=[leg_558, leg_553],
        order_type=Order.OrderType.SMART_LIMIT,
        smart_limit=SmartLimitConfig(),
    )
    strategy = SimpleNamespace(name="s", log_message=lambda *a, **k: None)

    net_fill, cancel = broker._smart_limit_backtest_price(parent, strategy, None, None, None)
    assert cancel is False
    assert net_fill is not None
    assert 0.0 <= net_fill <= 5.05, f"Opening credit on $5 spread cannot exceed $5.00, got {net_fill:.2f}"

    filled = {}
    broker._execute_filled_order = lambda order, price, filled_quantity, strategy: filled.__setitem__(float(order.asset.strike), float(price))
    assert broker._fill_multileg_smart_limit_children(parent, strategy, net_fill) is True
    assert 0.0 <= filled[558.0] - filled[553.0] <= 5.05


def test_market_open_multileg_fallback_rejects_stale_option_bar_and_harmonizes():
    """_fill_multileg_children_at_market_open must NOT blindly fill an option leg from a prior
    bar's df['open'].iloc[-1] when that bar does not match self.datetime; it must route through
    _option_fill_price_at_bar and apply sibling calibration + vertical-spread harmonization."""
    spy, put_558, put_553 = _spy_put_assets()
    now = NY.localize(datetime(2025, 4, 9, 13, 28))
    prev = NY.localize(datetime(2025, 4, 7, 14, 0))

    frames = {
        spy: pd.DataFrame(
            {"open": [496.0, 535.0], "high": [497.0, 536.0], "low": [495.0, 534.0], "close": [496.0, 535.0], "volume": [10000, 10000]},
            index=pd.DatetimeIndex([prev, now]),
        ),
        put_558: pd.DataFrame(
            {"open": [32.65], "high": [32.65], "low": [32.65], "close": [32.65], "volume": [5]},
            index=pd.DatetimeIndex([now]),
        ),
        # 553P only has a 2-day-old bar at $57.43 (stale!)
        put_553: pd.DataFrame(
            {"open": [57.43], "high": [57.43], "low": [57.43], "close": [57.43], "volume": [1]},
            index=pd.DatetimeIndex([prev]),
        ),
    }
    ds = _FakeTradeOnlySource(now, frames)
    broker = _make_broker(ds)

    leg_558 = Order("s", put_558, 10, Order.OrderSide.BUY_TO_CLOSE)
    leg_553 = Order("s", put_553, 10, Order.OrderSide.SELL_TO_CLOSE)
    parent = Order(
        "s",
        Asset("SPY", asset_type="multileg"),
        10,
        Order.OrderSide.BUY,
        order_class=Order.OrderClass.MULTILEG,
        child_orders=[leg_558, leg_553],
        smart_limit=SmartLimitConfig(),
    )

    filled = {}
    broker._execute_filled_order = lambda order, price, filled_quantity, strategy: filled.__setitem__(float(order.asset.strike), float(price))
    assert broker._fill_multileg_children_at_market_open(parent, strategy=SimpleNamespace(name="s")) is True
    assert abs(filled[553.0] - 57.43) > 5.0, f"553P filled from stale 2-day-old bar open: {filled[553.0]}"
    assert filled[558.0] >= filled[553.0], f"558P ({filled[558.0]}) must be >= 553P ({filled[553.0]})"
    assert filled[558.0] - filled[553.0] <= 5.05, f"Spread width cannot exceed $5: {filled[558.0] - filled[553.0]:.2f}"


def test_package_net_limit_harmonizes_real_vs_real_vertical_spread_inversion():
    """_fill_package_at_net_limit must enforce vertical-spread no-arbitrage bounds even when
    BOTH legs have same-minute real trade bars whose prints inverted during a volatile minute."""
    spy, put_558, put_553 = _spy_put_assets()
    now = NY.localize(datetime(2025, 4, 9, 13, 28))

    frames = {
        spy: pd.DataFrame(
            {"open": [535.0], "high": [540.0], "low": [520.0], "close": [535.0], "volume": [50000]},
            index=pd.DatetimeIndex([now]),
        ),
        put_558: pd.DataFrame(
            {"open": [32.65], "high": [32.65], "low": [32.65], "close": [32.65], "volume": [3]},
            index=pd.DatetimeIndex([now]),
        ),
        put_553: pd.DataFrame(
            {"open": [57.43], "high": [57.43], "low": [57.43], "close": [57.43], "volume": [2]},
            index=pd.DatetimeIndex([now]),
        ),
    }
    ds = _FakeTradeOnlySource(now, frames)
    broker = _make_broker(ds)

    leg_558 = Order("s", put_558, 10, Order.OrderSide.BUY_TO_CLOSE)
    leg_553 = Order("s", put_553, 10, Order.OrderSide.SELL_TO_CLOSE)
    parent = Order("s", spy, 10, Order.OrderSide.BUY, order_class=Order.OrderClass.MULTILEG, child_orders=[leg_558, leg_553])

    filled = {}
    broker._execute_filled_order = lambda order, price, filled_quantity, strategy: filled.__setitem__(float(order.asset.strike), float(price))
    assert broker._fill_package_at_net_limit(parent, strategy=SimpleNamespace(name="s")) is True
    assert filled[558.0] >= filled[553.0], f"558P ({filled[558.0]}) must be >= 553P ({filled[553.0]})"
    assert filled[558.0] - filled[553.0] <= 5.05, f"Spread debit cannot exceed $5 width: {filled[558.0] - filled[553.0]:.2f}"


def test_option_marks_for_valuation_harmonizes_mixed_and_real_vs_real_inversions_only():
    """option_marks_for_valuation must prevent impossible MTM drawdowns when:
    (a) one leg has a real same-minute bar and its vertical sibling is estimated with inverted price, OR
    (b) both legs have real same-minute bars that inverted during a volatile minute.
    When both legs have valid arbitrage-consistent real bars, it must return {} untouched."""
    spy, put_558, put_553 = _spy_put_assets()
    now = NY.localize(datetime(2025, 4, 9, 13, 28))
    prev = NY.localize(datetime(2025, 4, 8, 15, 59))

    # Case A: Mixed (558P real=$32.65, 553P estimated from stale extreme IV >$50)
    frames_mixed = {
        spy: pd.DataFrame(
            {"open": [496.0, 535.0], "high": [497.0, 536.0], "low": [495.0, 534.0], "close": [496.0, 535.0], "volume": [10000, 10000]},
            index=pd.DatetimeIndex([prev, now]),
        ),
        put_558: pd.DataFrame(
            {"open": [32.65], "high": [32.65], "low": [32.65], "close": [32.65], "volume": [5]},
            index=pd.DatetimeIndex([now]),
        ),
        put_553: pd.DataFrame(
            {"open": [82.00], "high": [82.00], "low": [82.00], "close": [82.00], "volume": [2]},
            index=pd.DatetimeIndex([prev]),
        ),
    }
    broker_mixed = _make_broker(_FakeTradeOnlySource(now, frames_mixed))
    marks_mixed = broker_mixed.option_marks_for_valuation([put_558, put_553], quote=None)
    p558 = marks_mixed.get(put_558, 32.65)
    p553 = marks_mixed[put_553]
    assert p558 >= p553, f"Mixed valuation inverted: 558P={p558:.2f} < 553P={p553:.2f}"
    assert p558 - p553 <= 5.05, f"Mixed valuation exceeded $5 width: {p558 - p553:.2f}"

    # Case B: Real-vs-real volatile minute inversion (558P=$32.65 vs 553P=$57.43)
    frames_real_inv = {
        spy: pd.DataFrame(
            {"open": [535.0], "high": [540.0], "low": [520.0], "close": [535.0], "volume": [50000]},
            index=pd.DatetimeIndex([now]),
        ),
        put_558: pd.DataFrame(
            {"open": [32.65], "high": [32.65], "low": [32.65], "close": [32.65], "volume": [3]},
            index=pd.DatetimeIndex([now]),
        ),
        put_553: pd.DataFrame(
            {"open": [57.43], "high": [57.43], "low": [57.43], "close": [57.43], "volume": [2]},
            index=pd.DatetimeIndex([now]),
        ),
    }
    broker_real_inv = _make_broker(_FakeTradeOnlySource(now, frames_real_inv))
    marks_real_inv = broker_real_inv.option_marks_for_valuation([put_558, put_553], quote=None)
    assert put_558 in marks_real_inv and put_553 in marks_real_inv, (
        f"Expected synchronized override marks for inverted real-vs-real spread, got {marks_real_inv}"
    )
    assert marks_real_inv[put_558] >= marks_real_inv[put_553]
    assert marks_real_inv[put_558] - marks_real_inv[put_553] <= 5.05

    # Case C: Valid real-vs-real same-minute bars (558P=$35.00, 553P=$31.50 -> diff=$3.50 <= $5.00)
    frames_valid = {
        spy: frames_real_inv[spy],
        put_558: pd.DataFrame(
            {"open": [35.00], "high": [35.00], "low": [35.00], "close": [35.00], "volume": [3]},
            index=pd.DatetimeIndex([now]),
        ),
        put_553: pd.DataFrame(
            {"open": [31.50], "high": [31.50], "low": [31.50], "close": [31.50], "volume": [2]},
            index=pd.DatetimeIndex([now]),
        ),
    }
    broker_valid = _make_broker(_FakeTradeOnlySource(now, frames_valid))
    assert broker_valid.option_marks_for_valuation([put_558, put_553], quote=None) == {}


def test_get_quote_does_not_synthesize_fresh_nbbo_from_stale_raw_trade_quote():
    """When neither a current-bar trade nor a synchronized estimate exists on a trade-only option
    feed, get_quote() must NOT wrap a days-stale raw_quote.price into a fresh synthetic bid/ask
    quote stamped at now_dt."""
    spy, _put_558, put_553 = _spy_put_assets()
    now = NY.localize(datetime(2025, 4, 9, 13, 28))
    stale_ts = NY.localize(datetime(2025, 4, 7, 14, 0))

    stale_raw = Quote(
        asset=put_553,
        price=57.43,
        bid=None,
        ask=None,
        timestamp=stale_ts,
        raw_data={"source": "alpaca_trade_bars"},
    )
    ds = _FakeTradeOnlySource(now, frames={}, raw_quotes={put_553: stale_raw})
    broker = _make_broker(ds)

    q = broker.get_quote(put_553)
    assert q is not None
    assert q.bid is None and q.ask is None, f"Stale raw_quote must not get fabricated bid/ask: {q}"
    assert not (isinstance(q.raw_data, dict) and q.raw_data.get("synthetic_quote") is True)
    assert q.timestamp == stale_ts
