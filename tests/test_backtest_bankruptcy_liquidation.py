"""TDD regression tests for backtest account bankruptcy liquidation.

Verifies that when a backtest account's net equity (portfolio_value) drops to <= $0:
1. Open orders are canceled, open positions are forcibly liquidated, account equity & cash
   are floored at $0.00 (-100.00%), and trading halts (no "zombie bankrupt" recovery to
   positive returns after dipping below -100%).
2. Both daily (`_process_pandas_daily_data`) and intraday (`_run_backtesting_loop`) loops
   enforce the same liquidation guard.
3. Normal margin borrowing (cash < 0 while portfolio_value > 0) is completely unaffected.
4. Strategies can explicitly opt out via liquidate_on_bankruptcy = False.
5. Return/drawdown/CAGR stats stay finite and exact (-100.00% return, 100.00% max drawdown,
   -100.00% CAGR) when equity reaches $0.00.
"""

from datetime import datetime

import pandas as pd
import pytest
import pytz

from lumibot.backtesting import PandasDataBacktesting
from lumibot.entities import Asset, Data, Order
from lumibot.strategies import Strategy
from lumibot.tools.indicators import (
    cagr,
    cash_flow_adjusted_returns,
    max_drawdown,
    total_return,
)

NY = pytz.timezone("America/New_York")


def _make_daily_stock_data(symbol: str, rows: list[tuple[str, float, float, float, float]]) -> dict:
    asset = Asset(symbol, asset_type=Asset.AssetType.STOCK)
    idx = pd.DatetimeIndex([NY.localize(datetime.strptime(d, "%Y-%m-%d")) for d, *_ in rows])
    df = pd.DataFrame(
        {
            "open": [o for _, o, _, _, _ in rows],
            "high": [h for _, _, h, _, _ in rows],
            "low": [l for _, _, _, l, _ in rows],
            "close": [c for _, _, _, _, c in rows],
            "volume": [1_000_000] * len(rows),
        },
        index=idx,
    )
    return {asset: Data(asset, df, timestep="day")}


def _make_minute_stock_data(symbol: str, rows: list[tuple[str, float, float, float, float]]) -> dict:
    asset = Asset(symbol, asset_type=Asset.AssetType.STOCK)
    idx = pd.DatetimeIndex([NY.localize(datetime.strptime(ts, "%Y-%m-%d %H:%M")) for ts, *_ in rows])
    df = pd.DataFrame(
        {
            "open": [o for _, o, _, _, _ in rows],
            "high": [h for _, _, h, _, _ in rows],
            "low": [l for _, _, _, l, _ in rows],
            "close": [c for _, _, _, _, c in rows],
            "volume": [100_000] * len(rows),
        },
        index=idx,
    )
    return {asset: Data(asset, df, timestep="minute")}


def test_backtest_liquidates_and_halts_on_bankruptcy_instead_of_zombie_recovery(disable_datasource_override):
    """A short position that wipes out 100%+ of account equity on Apr 8 must trigger forced
    liquidation, floor equity at $0.00 (-100%), cancel pending orders, and halt trading so
    an Apr 9-11 reversal cannot resurrect a bankrupt account into a winning backtest."""
    # Apr 4: submit short 1,500 shares + resting limit order
    # Apr 7: short fills @ $100 ($150k notional on $100k account -> cash=$250k, pv=$100k)
    # Apr 8: stock jumps to $180 -> pv = $250k - 1,500*$180 = -$20,000 (-120%!) -> BANKRUPT!
    # Apr 9-11: stock crashes to $50/$40/$35 -> WITHOUT bankruptcy liquidation, account would
    #           "recover" to $250k - 1,500*$35 = +$197,500 (+97.5% fake profit!).
    pandas_data = _make_daily_stock_data(
        "MEME",
        [
            ("2025-04-04", 100.0, 101.0, 99.0, 100.0),
            ("2025-04-07", 100.0, 102.0, 99.0, 100.0),
            ("2025-04-08", 180.0, 185.0, 175.0, 180.0),
            ("2025-04-09", 50.0, 52.0, 48.0, 50.0),
            ("2025-04-10", 40.0, 42.0, 38.0, 40.0),
            ("2025-04-11", 35.0, 36.0, 34.0, 35.0),
        ],
    )

    class RecklessShort(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.vars.iteration_dates = []
            self.vars.shorted = False

        def on_trading_iteration(self):
            now = self.get_datetime().date()
            self.vars.iteration_dates.append(now)
            if not self.vars.shorted:
                self.submit_order(self.create_order(Asset("MEME"), 1500, Order.OrderSide.SELL))
                self.submit_order(
                    self.create_order(Asset("MEME"), 100, Order.OrderSide.BUY, limit_price=10.0)
                )
                self.vars.shorted = True

    res, strat = RecklessShort.run_backtest(
        PandasDataBacktesting,
        backtesting_start=NY.localize(datetime(2025, 4, 4)),
        backtesting_end=NY.localize(datetime(2025, 4, 11)),
        pandas_data=pandas_data,
        benchmark_asset=None,
        analyze_backtest=True,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_progress_bar=False,
        budget=100_000,
    )

    assert getattr(strat, "_is_bankrupt", False) is True
    assert strat.portfolio_value == pytest.approx(0.0, abs=1e-6)
    assert strat.cash == pytest.approx(0.0, abs=1e-6)
    non_cash_positions = [p for p in strat.get_positions() if p.asset != strat.quote_asset and p.quantity != 0]
    assert non_cash_positions == [], f"Expected all positions liquidated, still holding {non_cash_positions}"
    active_orders = [o for o in strat.get_orders() if o.is_active()]
    assert active_orders == [], f"Expected all active orders canceled, still active: {active_orders}"
    # Must NOT have run iterations on Apr 8 (bankrupt bar) or Apr 9, 10, 11!
    assert all(d <= datetime(2025, 4, 8).date() for d in strat.vars.iteration_dates), (
        f"Strategy kept trading after bankruptcy: {strat.vars.iteration_dates}"
    )
    assert datetime(2025, 4, 9).date() not in strat.vars.iteration_dates
    # Stats must never dip below $0 and must finish at -100% return / 100% max drawdown
    assert strat.stats is not None and not strat.stats.empty
    assert float(strat.stats["portfolio_value"].min()) >= 0.0
    assert float(strat.stats["portfolio_value"].iloc[-1]) == pytest.approx(0.0, abs=1e-6)
    assert res["total_return"] == pytest.approx(-1.0, abs=1e-6)
    assert res["max_drawdown"]["drawdown"] == pytest.approx(1.0, abs=1e-6)


def test_intraday_minute_backtest_liquidates_and_halts_on_bankruptcy(disable_datasource_override):
    """Intraday backtests (`_run_backtesting_loop`) must also liquidate and halt on <= $0 equity."""
    rows = [
        ("2025-04-08 09:30", 100.0, 101.0, 99.0, 100.0),
        ("2025-04-08 09:31", 100.0, 101.0, 99.0, 100.0),
        ("2025-04-08 09:32", 100.0, 101.0, 99.0, 100.0),
        ("2025-04-08 09:33", 180.0, 185.0, 178.0, 180.0),  # -$20,000 equity -> BANKRUPT!
        ("2025-04-08 09:34", 45.0, 46.0, 44.0, 45.0),
        ("2025-04-08 09:35", 40.0, 41.0, 39.0, 40.0),
        ("2025-04-08 09:36", 35.0, 36.0, 34.0, 35.0),
        ("2025-04-08 09:37", 30.0, 31.0, 29.0, 30.0),
    ]
    pandas_data = _make_minute_stock_data("MEME", rows)

    class IntradayShort(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.minutes_before_closing = 0
            self.vars.times = []
            self.vars.shorted = False

        def on_trading_iteration(self):
            self.vars.times.append(self.get_datetime())
            if not self.vars.shorted:
                self.submit_order(self.create_order(Asset("MEME"), 1500, Order.OrderSide.SELL))
                self.vars.shorted = True

    res, strat = IntradayShort.run_backtest(
        PandasDataBacktesting,
        backtesting_start=NY.localize(datetime(2025, 4, 8, 9, 30)),
        backtesting_end=NY.localize(datetime(2025, 4, 8, 9, 37)),
        pandas_data=pandas_data,
        timestep="minute",
        benchmark_asset=None,
        analyze_backtest=True,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_progress_bar=False,
        budget=100_000,
    )

    assert getattr(strat, "_is_bankrupt", False) is True
    assert strat.portfolio_value == pytest.approx(0.0, abs=1e-6)
    assert strat.cash == pytest.approx(0.0, abs=1e-6)
    non_cash_positions = [p for p in strat.get_positions() if p.asset != strat.quote_asset and p.quantity != 0]
    assert non_cash_positions == []
    # Must halt at/before 09:33 and NEVER run the 09:34+ recovery bars
    assert all(ts <= NY.localize(datetime(2025, 4, 8, 9, 33)) for ts in strat.vars.times), (
        f"Intraday strategy kept trading after bankruptcy: {strat.vars.times}"
    )
    assert float(strat.stats["portfolio_value"].min()) >= 0.0
    assert res["total_return"] == pytest.approx(-1.0, abs=1e-6)
    assert res["max_drawdown"]["drawdown"] == pytest.approx(1.0, abs=1e-6)


def test_normal_margin_negative_cash_with_positive_equity_keeps_running(disable_datasource_override):
    """Normal margin buying (cash < 0 while portfolio_value > 0) must NOT trigger bankruptcy."""
    pandas_data = _make_daily_stock_data(
        "SPY",
        [
            ("2025-04-04", 100.0, 101.0, 99.0, 100.0),
            ("2025-04-07", 100.0, 101.0, 99.0, 100.0),
            ("2025-04-08", 105.0, 106.0, 104.0, 105.0),
            ("2025-04-09", 110.0, 111.0, 109.0, 110.0),
            ("2025-04-10", 115.0, 116.0, 114.0, 115.0),
        ],
    )

    class MarginBuyer(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.vars.bought = False
            self.vars.iterations = 0

        def on_trading_iteration(self):
            self.vars.iterations += 1
            if not self.vars.bought:
                # $150k buy on $100k account -> cash=-$50k, equity=+$100k (healthy margin!)
                self.submit_order(self.create_order(Asset("SPY"), 1500, Order.OrderSide.BUY))
                self.vars.bought = True

    res, strat = MarginBuyer.run_backtest(
        PandasDataBacktesting,
        backtesting_start=NY.localize(datetime(2025, 4, 4)),
        backtesting_end=NY.localize(datetime(2025, 4, 10)),
        pandas_data=pandas_data,
        benchmark_asset=None,
        analyze_backtest=True,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_progress_bar=False,
        budget=100_000,
    )

    assert getattr(strat, "_is_bankrupt", False) is False
    assert strat.cash < 0.0
    assert strat.portfolio_value > 110_000.0
    assert strat.vars.iterations >= 4
    assert res["total_return"] > 0.10


def test_bankruptcy_guard_can_be_explicitly_disabled(disable_datasource_override):
    """Strategies setting liquidate_on_bankruptcy = False preserve legacy unbounded debt."""
    pandas_data = _make_daily_stock_data(
        "MEME",
        [
            ("2025-04-04", 100.0, 101.0, 99.0, 100.0),
            ("2025-04-07", 100.0, 102.0, 99.0, 100.0),
            ("2025-04-08", 180.0, 185.0, 175.0, 180.0),
            ("2025-04-09", 50.0, 52.0, 48.0, 50.0),
            ("2025-04-10", 40.0, 42.0, 38.0, 40.0),
        ],
    )

    class OptOutShort(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.liquidate_on_bankruptcy = False
            self.vars.shorted = False
            self.vars.iterations = 0

        def on_trading_iteration(self):
            self.vars.iterations += 1
            if not self.vars.shorted:
                self.submit_order(self.create_order(Asset("MEME"), 1500, Order.OrderSide.SELL))
                self.vars.shorted = True

    _res, strat = OptOutShort.run_backtest(
        PandasDataBacktesting,
        backtesting_start=NY.localize(datetime(2025, 4, 4)),
        backtesting_end=NY.localize(datetime(2025, 4, 10)),
        pandas_data=pandas_data,
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_progress_bar=False,
        budget=100_000,
    )

    assert getattr(strat, "_is_bankrupt", False) is False
    assert strat.vars.iterations >= 4
    # Without liquidation, the bankrupt account zombie-recovers above $150k on Apr 10.
    assert strat.portfolio_value > 150_000.0


def test_indicators_handle_terminal_zero_equity_without_nan_or_over_100pct_drawdown():
    """Portfolio series hitting $0.00 (and staying at $0.00) must produce finite returns,
    exact -100% total_return, exact 100% max_drawdown, and exact -100% CAGR."""
    idx = pd.DatetimeIndex(
        [
            pd.Timestamp("2025-04-07 16:00", tz=NY),
            pd.Timestamp("2025-04-08 16:00", tz=NY),
            pd.Timestamp("2025-04-09 16:00", tz=NY),
            pd.Timestamp("2025-04-10 16:00", tz=NY),
        ]
    )
    pv = pd.Series([100_000.0, 50_000.0, 0.0, 0.0], index=idx)
    ret = cash_flow_adjusted_returns(pv)
    assert not ret.iloc[1:].isna().any(), f"Unexpected NaN returns after zero equity: {ret}"
    assert ret.iloc[2] == pytest.approx(-1.0)
    assert ret.iloc[3] == pytest.approx(0.0)

    df = pd.DataFrame({"portfolio_value": pv, "return": ret}, index=idx)
    assert total_return(df) == pytest.approx(-1.0)
    assert max_drawdown(df)["drawdown"] == pytest.approx(1.0)
    assert cagr(df) == pytest.approx(-1.0)
