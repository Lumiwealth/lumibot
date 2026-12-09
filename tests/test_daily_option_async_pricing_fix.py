"""Regression tests for daily option bar async pricing, off-session IV corruption, and spread fill parity.

Root causes covered:
1. StrategyExecutor auto-primed AlpacaBacktesting._timestep = "day" for sleeptime="1D"
   option strategies. Alpaca daily option bars are midnight-stamped 6.5-hour aggregates
   whose open/close occur at arbitrary intraday minutes (e.g., 553P open at 11:15 AM
   $57.43 vs 558P open at 1:28 PM $32.65 -> phantom +$24.78 credit on a $5-wide spread,
   and Apr 8 558P 1:31 PM $56.42 vs 553P 9:33 AM $33.83 -> artificial drawdown spike).
2. Even when timestep="day" is set explicitly on a trade-only option feed, midnight-stamped
   daily bars have no intraday print timestamp and must not be used as synchronous fills
   or valuation marks.
3. Off-session / pre-market option prints (e.g., 07:37 AM EST when regular-hours underlying
   bars are 40 hours old across a holiday) backed out bogus IV against a stale underlying bar.
4. Multi-leg option package fills mixing one same-bar real print with one estimated leg could
   invert strikes if the estimated leg used a stale IV instead of the same-bar sibling's IV.
"""

from datetime import date, datetime
from types import SimpleNamespace

import pandas as pd
import pytest
import pytz

import lumibot.backtesting.alpaca_backtesting as ab
from lumibot.backtesting.backtesting_broker import BacktestingBroker
from lumibot.entities import Asset, Bars, Order
from lumibot.strategies import Strategy
from tests.test_alpaca_backtesting_multitimeframe_unit import (
    _NY_TZ,
    _FakeOptionClient,
    _FakeStockClient,
    _FakeTradingClient,
    _bars,
)


def _make_stock_minute_bars(day_specs):
    """Build synthetic SPY minute bars for [(day_str, open_px, close_px), ...]."""
    rows = []
    for day_str, open_px, close_px in day_specs:
        start = pd.Timestamp(f"{day_str} 09:30", tz="America/New_York").tz_convert("UTC")
        for minute_offset in range(0, 391):
            ts = start + pd.Timedelta(minutes=minute_offset)
            frac = minute_offset / 390.0
            px = open_px + (close_px - open_px) * frac
            rows.append((ts, px, px + 0.1, px - 0.1, px, 10000))
    return _bars("SPY", rows)


def _contract_page(symbol, exp_str, strikes):
    contracts = []
    for strike in strikes:
        for right in ("call", "put"):
            contracts.append(
                SimpleNamespace(
                    symbol=f"{symbol}{exp_str.replace('-', '')[2:]}{right[0].upper()}{int(strike * 1000):08d}",
                    underlying_symbol=symbol,
                    expiration_date=date.fromisoformat(exp_str),
                    strike_price=float(strike),
                    type=right,
                )
            )
    return {"active": [contracts], "inactive": [[]]}


def test_auto_primed_daily_option_strategy_upgrades_alpaca_to_minute_bars(
    monkeypatch, tmp_path, disable_datasource_override
):
    """A sleeptime='1D' option strategy on AlpacaBacktesting must upgrade auto-primed
    _timestep='day' to 'minute' when options are accessed, avoiding midnight daily bar
    lookahead and asynchronous leg fills."""
    monkeypatch.setattr(ab, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    spy_bars = _make_stock_minute_bars([
        ("2025-04-07", 500.0, 505.0),
        ("2025-04-08", 522.0, 496.0),
        ("2025-04-09", 495.0, 545.0),
        ("2025-04-10", 535.0, 525.0),
    ])
    # Exact Apr 8-9 async pattern:
    # Apr 8: 553P traded at 9:33 AM ($33.83) & 16:00 ($56.88); 558P only at 13:31 ($56.42)
    # Apr 9: 553P first traded at 11:15 AM ($57.43); 558P first traded at 13:28 PM ($32.65)
    opt_558 = _bars("SPY250425P00558000", [
        ("2025-04-07T14:00:00Z", 60.0, 60.0, 60.0, 60.0, 5),
        ("2025-04-08T17:31:00Z", 56.42, 56.42, 56.42, 56.42, 1),
        ("2025-04-09T17:28:00Z", 32.65, 32.65, 32.65, 32.65, 1),
    ])
    opt_553 = _bars("SPY250425P00553000", [
        ("2025-04-07T14:00:00Z", 55.2, 55.2, 55.2, 55.2, 5),
        ("2025-04-08T13:33:00Z", 33.83, 33.83, 33.83, 33.83, 1),
        ("2025-04-08T19:59:00Z", 56.88, 56.88, 56.88, 56.88, 1),
        ("2025-04-09T15:15:00Z", 57.43, 57.43, 57.43, 57.43, 1),
    ])
    option_bars = {"SPY250425P00558000": opt_558.data["SPY250425P00558000"],
                   "SPY250425P00553000": opt_553.data["SPY250425P00553000"]}
    option_bars = SimpleNamespace(data=option_bars, df=pd.concat([opt_558.df, opt_553.df]))

    class OfflineAutoAlpaca(ab.AlpacaBacktesting):
        def __init__(self, *a, **k):
            # Simulate environment_mode where timestep is NOT explicit
            k.pop("timestep", None)
            super().__init__(*a, **k)
            self._timestep = "minute"
            self._timestep_explicit = False
            self._stock_client = _FakeStockClient(spy_bars)
            self._option_client = _FakeOptionClient(option_bars)
            self._trading_client = _FakeTradingClient(_contract_page("SPY", "2025-04-25", [553.0, 558.0]))
            self._sleep = lambda s: None

    put_558 = Asset("SPY", asset_type="option", expiration=date(2025, 4, 25), strike=558.0, right="put")
    put_553 = Asset("SPY", asset_type="option", expiration=date(2025, 4, 25), strike=553.0, right="put")

    class DailyPutSpread(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.vars.opened = False
            self.vars.closed = False
            self.vars.observed_timesteps = []

        def on_trading_iteration(self):
            now = self.get_datetime()
            if not self.vars.opened and now.date() == date(2025, 4, 7):
                self.get_chains(Asset("SPY"))
                self.vars.observed_timesteps.append(self.broker.data_source._timestep)
                self.submit_orders([
                    self.create_order(put_558, 10, Order.OrderSide.SELL_TO_OPEN),
                    self.create_order(put_553, 10, Order.OrderSide.BUY_TO_OPEN),
                ], is_multileg=True)
                self.vars.opened = True
            elif self.vars.opened and not self.vars.closed and now.date() == date(2025, 4, 9):
                self.submit_orders([
                    self.create_order(put_558, 10, Order.OrderSide.BUY_TO_CLOSE),
                    self.create_order(put_553, 10, Order.OrderSide.SELL_TO_CLOSE),
                ], is_multileg=True)
                self.vars.closed = True

    _res, strat = DailyPutSpread.run_backtest(
        OfflineAutoAlpaca,
        backtesting_start=_NY_TZ.localize(datetime(2025, 4, 7)),
        backtesting_end=_NY_TZ.localize(datetime(2025, 4, 10)),
        benchmark_asset=None, analyze_backtest=False, show_plot=False,
        save_tearsheet=False, show_tearsheet=False, show_progress_bar=False,
        budget=100_000, market="NYSE", full_window=True,
        config={"API_KEY": "k", "API_SECRET": "s", "PAPER": True},
    )

    assert strat.vars.observed_timesteps == ["minute"], (
        f"Expected auto-primed daily AlpacaBacktesting to upgrade to minute when options are accessed, got {strat.vars.observed_timesteps}"
    )
    fills = {
        (o.side, float(o.asset.strike)): float(o.avg_fill_price)
        for o in strat.broker._filled_orders.get_list()
        if o.asset.asset_type == "option"
    }
    close_558 = fills[(Order.OrderSide.BUY_TO_CLOSE, 558.0)]
    close_553 = fills[(Order.OrderSide.SELL_TO_CLOSE, 553.0)]
    assert close_558 >= close_553, f"Higher strike put must be >= lower strike put: 558P={close_558}, 553P={close_553}"
    assert close_558 - close_553 <= 5.05, f"Spread debit cannot exceed $5 width: {close_558 - close_553}"
    # Must NOT have leaked the 1:28 PM $32.65 or 11:15 AM $57.43 daily opens
    assert abs(close_558 - 32.65) > 1.0
    assert abs(close_553 - 57.43) > 1.0


def test_explicit_daily_trade_only_option_bars_do_not_fill_or_mark_midnight_bars_as_synchronous():
    """On a trade-only option source (quotes_have_bid_ask=False) with explicit timestep='day',
    midnight-stamped daily option bars have no intraday print timestamp. _leg_bar_open_now
    must not treat them as synchronous fills, and option_marks_for_valuation must estimate
    held legs synchronously at the underlying price instead of keeping inverted daily closes."""
    tz = pytz.timezone("America/New_York")
    put_558 = Asset("SPY", asset_type="option", expiration=date(2025, 4, 25), strike=558.0, right="put")
    put_553 = Asset("SPY", asset_type="option", expiration=date(2025, 4, 25), strike=553.0, right="put")
    spy = Asset("SPY", asset_type="stock")

    # Midnight-stamped daily bars reproducing Apr 7-9 async inversion
    idx = pd.DatetimeIndex([
        pd.Timestamp("2025-04-07 00:00", tz=tz),
        pd.Timestamp("2025-04-08 00:00", tz=tz),
        pd.Timestamp("2025-04-09 00:00", tz=tz),
    ])
    frames = {
        spy: pd.DataFrame({"open": [500.0, 522.0, 495.0], "high": [508.0, 525.0, 548.0],
                           "low": [490.0, 494.0, 492.0], "close": [505.0, 496.0, 545.0], "volume": [1e6]*3}, index=idx),
        put_558: pd.DataFrame({"open": [75.0, 56.42, 32.65], "high": [75.0, 56.42, 32.65],
                               "low": [48.95, 56.42, 24.34], "close": [62.49, 56.42, 24.34], "volume": [21, 1, 5]}, index=idx),
        put_553: pd.DataFrame({"open": [63.32, 33.83, 57.43], "high": [70.64, 63.0, 57.43],
                               "low": [46.26, 32.58, 22.5], "close": [46.26, 56.88, 22.5], "volume": [15, 10, 6]}, index=idx),
    }

    class FakeDailyTradeOnlySource:
        IS_BACKTESTING_DATA_SOURCE = True
        SOURCE = "ALPACA"
        _timestep = "day"
        market = "NYSE"
        tzinfo = tz
        _data_store = {}

        def __init__(self, dt):
            self._datetime = dt

        def get_datetime(self):
            return self._datetime

        def quotes_have_bid_ask(self, asset=None):
            return False

        def get_quote(self, asset, quote=None, exchange=None):
            return None

        def get_last_price(self, asset, quote=None, exchange=None):
            df = frames[asset]
            sub = df[df.index.date <= self._datetime.date()]
            if self._datetime.hour >= 16:
                return float(sub["close"].iloc[-1])
            return float(sub["open"].iloc[-1])

        def get_historical_prices(self, asset, length, timestep=None, timeshift=None, quote=None, **kwargs):
            df = frames[asset]
            sub = df[df.index.date <= self._datetime.date()].tail(length)
            return Bars(sub.copy(), self.SOURCE, asset)

        def get_chains(self, asset):
            return {}

    ds = FakeDailyTradeOnlySource(tz.localize(datetime(2025, 4, 9, 9, 30)))
    broker = BacktestingBroker(data_source=ds)
    broker._datetime = ds._datetime

    o558 = Order("s", put_558, 10, Order.OrderSide.BUY_TO_CLOSE)
    o553 = Order("s", put_553, 10, Order.OrderSide.SELL_TO_CLOSE)

    assert broker._leg_bar_open_now(o558) is None
    assert broker._leg_bar_open_now(o553) is None

    p558, src558 = broker._option_fill_price_at_bar(o558)
    p553, src553 = broker._option_fill_price_at_bar(o553)
    assert src558 == "estimated" and src553 == "estimated"
    assert p558 > p553, f"558P ({p558}) must exceed 553P ({p553})"
    assert p558 - p553 <= 5.05, f"Spread width cannot exceed $5: {p558 - p553}"

    # Also check EOD valuation on Apr 8 16:00 (where daily closes were inverted: 558P=56.42 < 553P=56.88)
    ds._datetime = tz.localize(datetime(2025, 4, 8, 16, 0))
    broker._datetime = ds._datetime
    marks = broker.option_marks_for_valuation([put_558, put_553], quote=None)
    assert put_558 in marks and put_553 in marks, f"Expected both legs estimated synchronously, got {marks}"
    assert marks[put_558] > marks[put_553]
    assert marks[put_558] - marks[put_553] <= 5.05


def test_off_session_option_print_does_not_corrupt_iv_estimate_with_stale_underlying():
    """An off-session/pre-market option print (e.g., 07:37 AM EST after Thanksgiving) whose
    nearest prior underlying bar is hours/days earlier must not be paired with that stale
    underlying close to back out implied volatility."""
    tz = pytz.timezone("America/New_York")
    put_711 = Asset("SPY", asset_type="option", expiration=date(2026, 12, 18), strike=711.0, right="put")
    spy = Asset("SPY", asset_type="stock")

    spy_idx = pd.DatetimeIndex([
        pd.Timestamp("2026-11-25 15:52", tz=tz),
        pd.Timestamp("2026-11-25 16:00", tz=tz),
        pd.Timestamp("2026-11-27 09:30", tz=tz),
    ])
    spy_df = pd.DataFrame({
        "open": [712.0, 712.5, 725.86],
        "high": [712.5, 713.0, 726.1],
        "low": [711.5, 712.0, 724.7],
        "close": [712.0, 712.5, 725.2],
        "volume": [10000, 10000, 10000],
    }, index=spy_idx)

    # 15:52 regular-session print ($14.90 at SPY=712 -> IV ~22%)
    # 07:37 pre-market print ($9.89 when SPY already gapped up premarket, NOT at 712.5!)
    opt_idx = pd.DatetimeIndex([
        pd.Timestamp("2026-11-25 15:52", tz=tz),
        pd.Timestamp("2026-11-27 07:37", tz=tz),
    ])
    opt_df = pd.DataFrame({
        "open": [14.90, 9.89],
        "high": [14.90, 9.89],
        "low": [14.90, 9.89],
        "close": [14.90, 9.89],
        "volume": [1, 43],
    }, index=opt_idx)

    class FakeMinuteSource:
        IS_BACKTESTING_DATA_SOURCE = True
        SOURCE = "ALPACA"
        _timestep = "minute"
        market = "NYSE"
        tzinfo = tz
        _data_store = {}
        _datetime = tz.localize(datetime(2026, 11, 27, 9, 30))

        def get_datetime(self):
            return self._datetime

        def quotes_have_bid_ask(self, asset=None):
            return False

        def get_quote(self, asset, quote=None, exchange=None):
            return None

        def get_historical_prices(self, asset, length, timestep=None, timeshift=None, quote=None, **kwargs):
            df = spy_df if asset == spy else opt_df
            sub = df[df.index <= self._datetime].tail(length)
            return Bars(sub.copy(), self.SOURCE, asset)

        def get_chains(self, asset):
            return {}

    ds = FakeMinuteSource()
    broker = BacktestingBroker(data_source=ds)
    broker._datetime = ds._datetime

    est = broker._estimate_option_price_now(Order("s", put_711, 1, Order.OrderSide.BUY_TO_CLOSE))
    assert est is not None
    # Using regular-session 15:52 ($14.90 at SPY=712) gives ~$9-$10 at SPY=725.86;
    # pairing 07:37 ($9.89) with Nov 25 close (712.5) gave a corrupted ~$5.5-$6.5!
    assert est > 8.5, f"Expected synchronous regular-session IV estimate > $8.50, got {est:.2f} (corrupted by stale premarket pairing!)"


def test_multileg_package_fill_calibrates_estimated_leg_from_same_bar_real_sibling_leg():
    """When one leg of a same-expiry option spread prints a real trade on the current bar
    and the other leg is estimated, the estimated leg must calibrate off the same-bar real
    sibling's IV so strikes cannot invert."""
    tz = pytz.timezone("America/New_York")
    put_711 = Asset("SPY", asset_type="option", expiration=date(2026, 12, 18), strike=711.0, right="put")
    put_706 = Asset("SPY", asset_type="option", expiration=date(2026, 12, 18), strike=706.0, right="put")
    spy = Asset("SPY", asset_type="stock")

    spy_idx = pd.DatetimeIndex([
        pd.Timestamp("2026-11-25 15:52", tz=tz),
        pd.Timestamp("2026-11-27 09:30", tz=tz),
    ])
    spy_df = pd.DataFrame({
        "open": [725.0, 725.86], "high": [725.0, 726.0], "low": [725.0, 725.0],
        "close": [725.0, 725.2], "volume": [10000, 10000],
    }, index=spy_idx)

    # 711P last printed 2 days ago at much lower vol ($6.50 when SPY=725 -> IV ~14%)
    # 706P printed RIGHT NOW at 9:30 AM at $9.69 (SPY=725.86 -> IV ~24%)
    p711_df = pd.DataFrame({
        "open": [6.50], "high": [6.50], "low": [6.50], "close": [6.50], "volume": [5],
    }, index=pd.DatetimeIndex([pd.Timestamp("2026-11-25 15:52", tz=tz)]))
    p706_df = pd.DataFrame({
        "open": [9.69], "high": [9.70], "low": [9.69], "close": [9.70], "volume": [4],
    }, index=pd.DatetimeIndex([pd.Timestamp("2026-11-27 09:30", tz=tz)]))

    class FakeSource:
        IS_BACKTESTING_DATA_SOURCE = True
        SOURCE = "ALPACA"
        _timestep = "minute"
        market = "NYSE"
        tzinfo = tz
        _data_store = {}
        _datetime = tz.localize(datetime(2026, 11, 27, 9, 30))

        def get_datetime(self):
            return self._datetime

        def quotes_have_bid_ask(self, asset=None):
            return False

        def get_quote(self, asset, quote=None, exchange=None):
            return None

        def get_historical_prices(self, asset, length, timestep=None, timeshift=None, quote=None, **kwargs):
            df = spy_df if asset == spy else (p711_df if asset == put_711 else p706_df)
            sub = df[df.index <= self._datetime].tail(length)
            return Bars(sub.copy(), self.SOURCE, asset)

        def get_chains(self, asset):
            return {}

    ds = FakeSource()
    broker = BacktestingBroker(data_source=ds)
    broker._datetime = ds._datetime

    leg_711 = Order("s", put_711, 10, Order.OrderSide.BUY_TO_CLOSE)
    leg_706 = Order("s", put_706, 10, Order.OrderSide.SELL_TO_CLOSE)
    parent = Order("s", spy, 10, Order.OrderSide.BUY, order_class=Order.OrderClass.MULTILEG, child_orders=[leg_711, leg_706])

    filled_prices = {}
    broker._execute_filled_order = lambda order, price, filled_quantity, strategy: filled_prices.__setitem__(float(order.asset.strike), float(price))

    assert broker._fill_package_at_net_limit(parent, strategy=SimpleNamespace(name="s")) is True
    assert filled_prices[706.0] == pytest.approx(9.69)
    assert filled_prices[711.0] > filled_prices[706.0], (
        f"711P ({filled_prices[711.0]}) must exceed 706P ({filled_prices[706.0]}) when 706P printed on this bar"
    )
    assert filled_prices[711.0] - filled_prices[706.0] <= 5.05


def test_stock_only_daily_strategy_stays_on_day_timestep(monkeypatch, tmp_path, disable_datasource_override):
    """Stock-only daily strategies on AlpacaBacktesting must keep auto-primed _timestep='day'."""
    monkeypatch.setattr(ab, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    spy_bars = _make_stock_minute_bars([
        ("2025-04-07", 500.0, 505.0),
        ("2025-04-08", 506.0, 510.0),
        ("2025-04-09", 511.0, 515.0),
    ])

    class OfflineStockAlpaca(ab.AlpacaBacktesting):
        def __init__(self, *a, **k):
            k.pop("timestep", None)
            super().__init__(*a, **k)
            self._timestep = "minute"
            self._timestep_explicit = False
            self._stock_client = _FakeStockClient(spy_bars)
            self._sleep = lambda s: None

    class DailyStockOnly(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.vars.timesteps = []

        def on_trading_iteration(self):
            self.get_last_price(Asset("SPY"))
            self.vars.timesteps.append(self.broker.data_source._timestep)

    _res, strat = DailyStockOnly.run_backtest(
        OfflineStockAlpaca,
        backtesting_start=_NY_TZ.localize(datetime(2025, 4, 7)),
        backtesting_end=_NY_TZ.localize(datetime(2025, 4, 10)),
        benchmark_asset=None, analyze_backtest=False, show_plot=False,
        save_tearsheet=False, show_tearsheet=False, show_progress_bar=False,
        budget=100_000, market="NYSE", full_window=True,
        config={"API_KEY": "k", "API_SECRET": "s", "PAPER": True},
    )
    assert strat.vars.timesteps and all(t == "day" for t in strat.vars.timesteps)

