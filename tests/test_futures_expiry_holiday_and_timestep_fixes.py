"""Regression tests for dated futures expiry settlement, CME early-close holidays,
and IBKR short timestep / DatetimeIndex+None safety.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace

import pandas as pd
import pytest
import pytz

from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
from lumibot.backtesting.backtesting_broker import get_futures_margin_requirement
from lumibot.entities import Asset, Bars, Data, Order, Position
from lumibot.strategies import Strategy
from lumibot.tools import ibkr_helper

NY = pytz.timezone("America/New_York")


def _minute_frame(rows: list[tuple[datetime, float]]) -> pd.DataFrame:
    index = pd.DatetimeIndex([ts for ts, _ in rows])
    closes = [float(price) for _, price in rows]
    return pd.DataFrame(
        {
            "open": closes,
            "high": closes,
            "low": closes,
            "close": closes,
            "volume": [100] * len(rows),
        },
        index=index,
    )


def _make_stub_strategy(broker: BacktestingBroker, initial_cash: float = 50_000.0):
    class _StubStrategy:
        name = "FuturesExpiryTestStrategy"
        _name = "FuturesExpiryTestStrategy"
        minutes_before_closing = 5
        buy_trading_fees = []
        sell_trading_fees = []
        _quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)

        def __init__(self):
            self.cash = float(initial_cash)
            self._cash = float(initial_cash)
            self._last_known_prices = {}
            self._portfolio_value_cache_key = "cached"
            self.logged = []

        def get_cash(self):
            return self.cash

        def _set_cash_position(self, value):
            self.cash = float(value)
            self._cash = float(value)

        def log_message(self, msg, color=None):
            self.logged.append(str(msg))

        def create_order(self, asset, quantity, side, **kwargs):
            return Order(self.name, asset, quantity, side, **kwargs)

    return _StubStrategy()


class _MinimalDataSource:
    IS_BACKTESTING_DATA_SOURCE = True
    SOURCE = "PANDAS"
    _timestep = "minute"
    datetime_start = NY.localize(datetime(2026, 9, 17, 18, 0))
    datetime_end = NY.localize(datetime(2026, 9, 25, 17, 0))

    def __init__(self, now: datetime, prices: dict, data_store: dict | None = None, source: str = "PANDAS"):
        self._datetime = now
        self._prices = prices
        self._data_store = data_store or {}
        self.SOURCE = source
        self.missing_valuations = []

    def get_datetime(self):
        return self._datetime

    def get_last_price(self, asset, quote=None, exchange=None, **kwargs):
        return self._prices.get((asset, self._datetime.date()), self._prices.get(asset))

    def get_historical_prices(self, asset, length, timestep="minute", timeshift=None, quote=None, **kwargs):
        for key, data in self._data_store.items():
            key_asset = key[0] if isinstance(key, tuple) else key
            if key_asset == asset:
                end = self._datetime - timeshift if timeshift else self._datetime
                df = data.df[data.df.index <= end]
                if df.empty:
                    return None
                return Bars(df.tail(length), self.SOURCE, asset)
        return None

    def record_missing_valuation(self, asset):
        self.missing_valuations.append((asset, self._datetime))

    def get_timestep(self):
        return self._timestep

    def get_trading_days_pandas(self):
        return pd.DataFrame()


# ---------------------------------------------------------------------------
# Crash A: Expired dated futures settlement
# ---------------------------------------------------------------------------


def test_expired_dated_future_long_position_settles_with_pnl_and_cancels_orders():
    """An open long dated future held into expiry settles at the last real price on/before
    expiration, releases margin + realized P&L with multiplier, cancels working orders, and
    leaves zero open positions afterward.
    """
    contract = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    bars_df = _minute_frame(
        [
            (NY.localize(datetime(2026, 9, 18, 9, 28)), 20480.0),
            (NY.localize(datetime(2026, 9, 18, 9, 29)), 20500.0),
        ]
    )
    data_obj = Data(contract, bars_df, timestep="minute")
    ds = _MinimalDataSource(
        now=NY.localize(datetime(2026, 9, 18, 17, 0)),
        prices={},  # No current 17:00 bar because contract stopped trading at 09:30 ET
        data_store={(contract, Asset("USD", "forex"), "minute"): data_obj},
    )
    broker = BacktestingBroker(data_source=ds)
    broker.get_time_to_close = lambda: 0.0
    strategy = _make_stub_strategy(broker, initial_cash=50_000.0)

    # Open +2 MNQ at 20,000.00 through the broker's futures ledger.
    entry_order = strategy.create_order(contract, 2, Order.OrderSide.BUY)
    broker._process_futures_fill(strategy, entry_order, 20_000.0, 2.0)
    margin = get_futures_margin_requirement(contract)
    assert strategy.cash == pytest.approx(50_000.0 - 2.0 * margin)

    pos = Position(strategy.name, contract, Decimal("2"), orders=[entry_order], avg_fill_price=20_000.0)
    broker._filled_positions.append(pos)

    # Working exit limit order that never reached 22,000.00 before expiry.
    working_exit = strategy.create_order(contract, 2, Order.OrderSide.SELL, limit_price=22_000.0)
    working_exit.status = Order.OrderStatus.OPEN
    broker._new_orders.append(working_exit)

    broker.process_expired_option_contracts(strategy)

    # Position must be closed and removed so post-expiry valuation never fires.
    remaining = broker.get_tracked_position(strategy.name, contract)
    assert remaining is None or float(remaining.quantity) == 0.0

    # Working exit order must be canceled.
    assert not working_exit.is_active()

    # Cash must equal initial + realized PnL = 50,000 + (20,500 - 20,000) * 2 * 2 = 52,000.
    assert strategy.cash == pytest.approx(52_000.0)

    # Futures lot ledger must be completely cleared.
    ledger_key = broker._get_futures_ledger_key(strategy, contract)
    assert not broker._futures_lot_ledgers.get(ledger_key)

    # Settlement lifecycle order must be recorded as CASH_SETTLED at 20,500.00.
    settled_orders = [
        o for o in broker._filled_orders.get_list()
        if getattr(o, "asset", None) == contract and getattr(o, "status", None) == broker.CASH_SETTLED
    ]
    assert len(settled_orders) == 1
    assert float(settled_orders[0].get_fill_price()) == pytest.approx(20_500.0)


def test_expired_dated_future_short_position_settles_without_lookahead_past_expiry():
    """A short dated future already past its expiration date settles using ONLY real bars
    on/before expiration (never looking ahead to post-expiry timestamps) even when
    get_time_to_close() returns None.
    """
    contract = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=50)
    bars_df = _minute_frame(
        [
            (NY.localize(datetime(2026, 9, 18, 9, 28)), 5560.0),
            (NY.localize(datetime(2026, 9, 18, 9, 29)), 5550.0),
            # Deliberate post-expiry synthetic row that must NEVER be used for settlement.
            (NY.localize(datetime(2026, 9, 19, 10, 0)), 9999.0),
        ]
    )
    data_obj = Data(contract, bars_df, timestep="minute")
    ds = _MinimalDataSource(
        now=NY.localize(datetime(2026, 9, 20, 18, 0)),
        prices={},
        data_store={(contract, Asset("USD", "forex"), "minute"): data_obj},
    )
    broker = BacktestingBroker(data_source=ds)
    # Already past expiry during closed/weekend clock: get_time_to_close() is None.
    broker.get_time_to_close = lambda: None
    strategy = _make_stub_strategy(broker, initial_cash=100_000.0)

    entry_order = strategy.create_order(contract, 1, Order.OrderSide.SELL)
    broker._process_futures_fill(strategy, entry_order, 5600.0, 1.0)
    pos = Position(strategy.name, contract, Decimal("-1"), orders=[entry_order], avg_fill_price=5600.0)
    broker._filled_positions.append(pos)

    broker.process_expired_option_contracts(strategy)

    remaining = broker.get_tracked_position(strategy.name, contract)
    assert remaining is None or float(remaining.quantity) == 0.0
    # Short 1 ES from 5600 settled at 5550 -> +(5600 - 5550) * 1 * 50 = +$2,500.00.
    assert strategy.cash == pytest.approx(102_500.0)
    assert not broker._futures_lot_ledgers.get(broker._get_futures_ledger_key(strategy, contract))


def test_working_order_on_expired_dated_future_without_position_is_canceled():
    """An unfilled working order on a dated futures contract must be canceled once the
    contract expires even if no position was ever opened.
    """
    contract = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    ds = _MinimalDataSource(now=NY.localize(datetime(2026, 9, 18, 17, 0)), prices={})
    broker = BacktestingBroker(data_source=ds)
    broker.get_time_to_close = lambda: 0.0
    strategy = _make_stub_strategy(broker)

    unfilled = strategy.create_order(contract, 1, Order.OrderSide.BUY, limit_price=15_000.0)
    unfilled.status = Order.OrderStatus.OPEN
    broker._new_orders.append(unfilled)

    broker.process_expired_option_contracts(strategy)
    assert not unfilled.is_active()


def test_expired_dated_future_settles_on_non_pandas_source_and_leaves_cont_future_open():
    """Dated futures settle on every backtesting data source (not just SOURCE == 'PANDAS'),
    while undated CONT_FUTURE positions stay open untouched.
    """
    dated = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    cont = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=2)
    bars_df = _minute_frame([(NY.localize(datetime(2026, 9, 18, 9, 29)), 20_100.0)])
    ds = _MinimalDataSource(
        now=NY.localize(datetime(2026, 9, 21, 10, 0)),
        prices={},
        data_store={(dated, Asset("USD", "forex"), "minute"): Data(dated, bars_df, timestep="minute")},
        source="IBKR",
    )
    broker = BacktestingBroker(data_source=ds)
    broker.get_time_to_close = lambda: 3600.0
    strategy = _make_stub_strategy(broker, initial_cash=50_000.0)

    e1 = strategy.create_order(dated, 1, Order.OrderSide.BUY)
    broker._process_futures_fill(strategy, e1, 20_000.0, 1.0)
    broker._filled_positions.append(Position(strategy.name, dated, Decimal("1"), orders=[e1], avg_fill_price=20_000.0))

    e2 = strategy.create_order(cont, 1, Order.OrderSide.BUY)
    broker._process_futures_fill(strategy, e2, 20_000.0, 1.0)
    broker._filled_positions.append(Position(strategy.name, cont, Decimal("1"), orders=[e2], avg_fill_price=20_000.0))

    broker.process_expired_option_contracts(strategy)

    rem_dated = broker.get_tracked_position(strategy.name, dated)
    rem_cont = broker.get_tracked_position(strategy.name, cont)
    assert rem_dated is None or float(rem_dated.quantity) == 0.0
    assert rem_cont is not None and float(rem_cont.quantity) == 1.0
    # Cash = 50_000 - margin (continuous leg still locked) + 200 realized from 20,000 -> 20,100 settlement.
    margin = get_futures_margin_requirement(dated)
    assert strategy.cash == pytest.approx(50_000.0 - margin + 200.0)


def test_futures_settlement_fallback_excludes_incomplete_bar_spanning_cutoff():
    """Loaded-series settlement fallback must require bar completion (bar_start + delta <= cutoff)
    so an in-progress bar spanning the settlement cutoff never leaks a future close.
    """
    dated = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    bars_df = _minute_frame([
        (NY.localize(datetime(2026, 9, 18, 9, 0)), 20_050.0),   # 1h bar closes at 10:00 <= 10:15 (causal)
        (NY.localize(datetime(2026, 9, 18, 10, 0)), 20_999.0),  # 1h bar closes at 11:00 > 10:15 (future!)
    ])
    data_obj = Data(dated, bars_df, timestep="minute")
    data_obj._native_timestep_quantity = 1
    data_obj._native_timestep_unit = "hour"
    # Sim clock is 10:15 ET on expiration day; get_last_price returns None so fallback scans _data_store.
    ds = _MinimalDataSource(
        now=NY.localize(datetime(2026, 9, 18, 10, 15)),
        prices={},
        data_store={(dated, Asset("USD", "forex"), "1hour"): data_obj},
        source="IBKR",
    )
    broker = BacktestingBroker(data_source=ds)
    strategy = _make_stub_strategy(broker)
    pos = Position(strategy.name, dated, Decimal("1"), avg_fill_price=20_000.0)
    price = broker._get_futures_settlement_price(dated, pos, strategy)
    assert price == pytest.approx(20_050.0)


def test_futures_settlement_fallback_infers_five_minute_bar_completion_without_native_metadata():
    """A 5-minute Pandas Data series supplied with timestep='minute' (no private adapter metadata)
    must infer 5-minute bar completion from index spacing and exclude an unfinished 10:00 bar at 10:02.
    """
    dated = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    bars_df = _minute_frame([
        (NY.localize(datetime(2026, 9, 18, 9, 50)), 20_010.0),
        (NY.localize(datetime(2026, 9, 18, 9, 55)), 20_040.0),  # 5m bar closes at 10:00 <= 10:02
        (NY.localize(datetime(2026, 9, 18, 10, 0)), 20_999.0),  # 5m bar closes at 10:05 > 10:02 (future!)
    ])
    data_obj = Data(dated, bars_df, timestep="minute")
    ds = _MinimalDataSource(
        now=NY.localize(datetime(2026, 9, 18, 10, 2)),
        prices={},
        data_store={(dated, Asset("USD", "forex"), "minute"): data_obj},
        source="PANDAS",
    )
    broker = BacktestingBroker(data_source=ds)
    strategy = _make_stub_strategy(broker)
    pos = Position(strategy.name, dated, Decimal("1"), avg_fill_price=20_000.0)
    price = broker._get_futures_settlement_price(dated, pos, strategy)
    assert price == pytest.approx(20_040.0)


def test_futures_settlement_rolls_back_cash_and_ledger_if_position_not_closed():
    """If CASH_SETTLED dispatch does not close the tracked position, settle_expired_futures_contract
    must restore cash and FIFO lots and return False so retries never double-book P&L or margin.
    """
    dated = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    bars_df = _minute_frame([(NY.localize(datetime(2026, 9, 18, 9, 29)), 20_100.0)])
    ds = _MinimalDataSource(
        now=NY.localize(datetime(2026, 9, 21, 10, 0)),
        prices={},
        data_store={(dated, Asset("USD", "forex"), "minute"): Data(dated, bars_df, timestep="minute")},
        source="IBKR",
    )
    broker = BacktestingBroker(data_source=ds)
    strategy = _make_stub_strategy(broker, initial_cash=50_000.0)
    entry = strategy.create_order(dated, 1, Order.OrderSide.BUY)
    broker._process_futures_fill(strategy, entry, 20_000.0, 1.0)
    pos = Position(strategy.name, dated, Decimal("1"), orders=[entry], avg_fill_price=20_000.0)
    broker._filled_positions.append(pos)

    cash_before = strategy.get_cash()
    key = broker._get_futures_ledger_key(strategy, dated)
    ledger_before = [dict(lot) for lot in broker._futures_lot_ledgers[key]]

    # Simulate a stopping stream that drops CASH_SETTLED delivery without closing the position.
    broker.stream.dispatch = lambda *_a, **_k: None
    ok = broker.settle_expired_futures_contract(pos, strategy)
    assert ok is False
    assert strategy.get_cash() == pytest.approx(cash_before)
    assert broker._futures_lot_ledgers[key] == ledger_before


def test_futures_settlement_refreshes_roll_bounded_ibkr_history_before_settling():
    """Holding a mid-run roll-bounded IBKR dated future silently through expiry must refresh
    post-roll bars instead of settling at the stale roll-date close.
    """
    from unittest.mock import patch
    from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
    from lumibot.tools import futures_roll

    start = NY.localize(datetime(2025, 1, 2, 9, 30))
    end = NY.localize(datetime(2025, 4, 1, 16, 0))
    dated = Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21), multiplier=20)
    roll_dt = futures_roll.contract_roll_date("NQ", date(2025, 3, 21))
    assert roll_dt is not None

    def fake_get_price_data(*, start_dt, end_dt, **_kw):
        end_ny = pd.Timestamp(end_dt).tz_convert("America/New_York")
        roll_ny = pd.Timestamp(roll_dt).tz_convert("America/New_York")
        rows = [(NY.localize(datetime(2025, 2, 10, 9, 59)), 20_000.0)]
        rows.append((roll_ny.to_pydatetime() - pd.Timedelta(minutes=1), 20_100.0))
        if end_ny.date() >= date(2025, 3, 21):
            rows.append((NY.localize(datetime(2025, 3, 21, 9, 29)), 21_500.0))
        return _minute_frame(rows)

    ds = InteractiveBrokersRESTBacktesting(datetime_start=start, datetime_end=end, exchange="CME")
    broker = BacktestingBroker(data_source=ds)
    strategy = _make_stub_strategy(broker, initial_cash=100_000.0)
    pos = Position(strategy.name, dated, Decimal("1"), avg_fill_price=20_000.0)

    with patch("lumibot.tools.ibkr_helper.get_price_data", side_effect=fake_get_price_data):
        # Load mid-run before roll -> clamped to roll_dt (20,100.0 is last cached bar).
        ds._update_datetime(NY.localize(datetime(2025, 2, 10, 10, 0)))
        assert ds.get_historical_prices(dated, 1, "minute") is not None
        # Jump directly to expiry day afternoon with zero post-roll bar calls: settlement must
        # refresh past roll_dt and observe the real expiry close (21,500.0), NOT stale 20,100.0!
        ds._update_datetime(NY.localize(datetime(2025, 3, 21, 15, 0)))
        price_on_expiry = broker._get_futures_settlement_price(dated, pos, strategy)
        assert price_on_expiry == pytest.approx(21_500.0)


def test_futures_settlement_sparse_24h_overnight_gap_keeps_completed_expiry_print():
    """Overnight 24h gaps between sparse minute observations must NOT be inferred as 24h bars
    (matching Data._intraday_bar_state session-gap exclusion).
    """
    dated = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    bars_df = _minute_frame([
        (NY.localize(datetime(2026, 9, 17, 9, 29)), 20_480.0),
        (NY.localize(datetime(2026, 9, 18, 9, 29)), 20_500.0),
    ])
    ds = _MinimalDataSource(
        now=NY.localize(datetime(2026, 9, 18, 17, 0)),
        prices={},
        data_store={(dated, Asset("USD", "forex"), "minute"): Data(dated, bars_df, timestep="minute")},
        source="PANDAS",
    )
    broker = BacktestingBroker(data_source=ds)
    strategy = _make_stub_strategy(broker)
    pos = Position(strategy.name, dated, Decimal("2"), avg_fill_price=20_000.0)
    price = broker._get_futures_settlement_price(dated, pos, strategy)
    assert price == pytest.approx(20_500.0)


def test_ibkr_failed_post_roll_refresh_keeps_endpoint_and_does_not_return_stale_pre_roll_price():
    """If post-roll refresh fails or returns empty, IBKR get_last_price/get_quote/history must
    preserve `_prefetch_end_by_series` and return None instead of serving the stale pre-roll close.
    """
    from unittest.mock import patch
    from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
    from lumibot.tools import futures_roll

    start = NY.localize(datetime(2025, 1, 2, 9, 30))
    end = NY.localize(datetime(2025, 4, 1, 16, 0))
    dated = Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21), multiplier=20)
    roll_dt = futures_roll.contract_roll_date("NQ", date(2025, 3, 21))
    assert roll_dt is not None

    fail_post_roll = {"enabled": False}

    def fake_get_price_data(*, start_dt, end_dt, **_kw):
        if fail_post_roll["enabled"]:
            return pd.DataFrame()
        s = pd.Timestamp(start_dt).tz_convert("America/New_York").floor("min")
        e = pd.Timestamp(end_dt).tz_convert("America/New_York").floor("min")
        idx = pd.date_range(s, e, freq="1min")
        return pd.DataFrame(
            {"open": 20_100.0, "high": 20_105.0, "low": 20_095.0, "close": 20_100.0, "volume": 100},
            index=idx,
        )

    ds = InteractiveBrokersRESTBacktesting(datetime_start=start, datetime_end=end, exchange="CME")
    with patch("lumibot.tools.ibkr_helper.get_price_data", side_effect=fake_get_price_data):
        ds._update_datetime(NY.localize(datetime(2025, 2, 10, 10, 0)))
        assert ds.get_historical_prices(dated, 1, "minute") is not None
        assert len(ds._prefetch_end_by_series) == 1

        fail_post_roll["enabled"] = True
        ds._update_datetime(NY.localize(datetime(2025, 3, 21, 15, 0)))
        assert ds.get_last_price(dated) is None
        assert ds.get_quote(dated).price is None
        assert ds.get_historical_prices(dated, 1, "minute") is None
        assert len(ds._prefetch_end_by_series) == 1


def test_end_to_end_us_futures_backtest_settles_dated_future_across_expiry_without_missing_valuation(
    disable_datasource_override,
):
    """Full Strategy.run_backtest holding a dated future across its expiration date settles
    at expiry and runs cleanly on subsequent trading days with zero missing-valuation calls.
    """
    expiring_contract = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=2)
    next_contract = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 18), multiplier=2)

    # Hourly bars for expiring contract end at Friday 2026-09-18 09:00 ET (no bars after expiry).
    exp_times = pd.date_range("2026-09-17 18:00", "2026-09-18 09:00", freq="1h", tz=NY)
    exp_df = pd.DataFrame(
        {
            "open": [20_000.0 + i * 10.0 for i in range(len(exp_times))],
            "high": [20_010.0 + i * 10.0 for i in range(len(exp_times))],
            "low": [19_990.0 + i * 10.0 for i in range(len(exp_times))],
            "close": [20_005.0 + i * 10.0 for i in range(len(exp_times))],
            "volume": [500] * len(exp_times),
        },
        index=exp_times,
    )
    # Next contract keeps trading through Tuesday 2026-09-22 so simulation clock advances cleanly.
    next_times = pd.date_range("2026-09-17 18:00", "2026-09-22 16:00", freq="1h", tz=NY)
    next_df = pd.DataFrame(
        {
            "open": [20_200.0] * len(next_times),
            "high": [20_210.0] * len(next_times),
            "low": [20_190.0] * len(next_times),
            "close": [20_200.0] * len(next_times),
            "volume": [500] * len(next_times),
        },
        index=next_times,
    )

    missing_events = []

    class _TrackedPandasBacktesting(PandasDataBacktesting):
        def record_missing_valuation(self, asset):
            missing_events.append((asset, self.get_datetime()))

    class _HoldPastExpiry(Strategy):
        def initialize(self):
            self.set_market("us_futures")
            self.sleeptime = "4H"
            self.vars.entered = False
            self.vars.post_expiry_positions = None

        def on_trading_iteration(self):
            now = self.get_datetime()
            if not self.vars.entered and now.date() <= date(2026, 9, 18):
                self.submit_order(self.create_order(expiring_contract, 1, Order.OrderSide.BUY))
                self.vars.entered = True
            if now.date() >= date(2026, 9, 21) and self.vars.post_expiry_positions is None:
                self.vars.post_expiry_positions = [
                    (p.asset, float(p.quantity))
                    for p in self.get_positions()
                    if p.asset.asset_type == Asset.AssetType.FUTURE
                ]

    pandas_data = {
        expiring_contract: Data(expiring_contract, exp_df, timestep="minute"),
        next_contract: Data(next_contract, next_df, timestep="minute"),
    }
    _results, strategy = _HoldPastExpiry.run_backtest(
        _TrackedPandasBacktesting,
        backtesting_start=NY.localize(datetime(2026, 9, 17, 18, 0)),
        backtesting_end=NY.localize(datetime(2026, 9, 22, 16, 0)),
        pandas_data=pandas_data,
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_progress_bar=False,
        budget=50_000,
    )

    assert strategy.vars.entered is True
    assert strategy.vars.post_expiry_positions == []
    post_expiry_missing = [
        (asset, ts) for asset, ts in missing_events
        if asset == expiring_contract and ts.date() > date(2026, 9, 18)
    ]
    assert post_expiry_missing == []


# ---------------------------------------------------------------------------
# Crash B: CME Equity-Index National Day of Mourning early closes
# ---------------------------------------------------------------------------


def test_closed_futures_mark_2025_01_09_national_day_of_mourning_early_close():
    """On 2025-01-09 (Jimmy Carter National Day of Mourning), CME equity index futures
    halted early at 09:30 ET until 18:00 ET. Valuation at 10:00 ET must return the last
    pre-close mark (09:29 ET) rather than None.
    """
    frame = _minute_frame(
        [
            (NY.localize(datetime(2025, 1, 9, 9, 28)), 21340.00),
            (NY.localize(datetime(2025, 1, 9, 9, 29)), 21345.25),
        ]
    )
    mark = ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2025, 1, 9, 10, 0)),
        symbol="MNQ",
    )
    assert mark == pytest.approx(21345.25)


@pytest.mark.parametrize("symbol", ["ES", "MES", "NQ", "MNQ", "RTY", "M2K", "YM", "MYM", "EMD", "NKD"])
@pytest.mark.parametrize("hour,minute", [(9, 30), (10, 0), (14, 0), (17, 59)])
def test_closed_futures_mark_2025_01_09_all_cme_equity_index_roots(symbol, hour, minute):
    frame = _minute_frame([(NY.localize(datetime(2025, 1, 9, 9, 29)), 5950.5)])
    mark = ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2025, 1, 9, hour, minute)),
        symbol=symbol,
    )
    assert mark == pytest.approx(5950.5)


def test_closed_futures_mark_2025_01_09_reopen_and_grace_boundary():
    frame = _minute_frame([(NY.localize(datetime(2025, 1, 9, 9, 29)), 21345.25)])
    # At 18:00 ET reopen without grace, the session is open again so missing data stays None.
    assert ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2025, 1, 9, 18, 0)),
        symbol="MNQ",
    ) is None
    # Within quiet reopen grace (18:10 ET), last real mark is accepted.
    assert ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2025, 1, 9, 18, 10)),
        symbol="MNQ",
        reopen_grace=ibkr_helper.QUIET_REOPEN_GRACE,
    ) == pytest.approx(21345.25)
    # Past quiet reopen grace (18:20 ET), missing bar is a real gap and returns None.
    assert ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2025, 1, 9, 18, 20)),
        symbol="MNQ",
        reopen_grace=ibkr_helper.QUIET_REOPEN_GRACE,
    ) is None


def test_closed_futures_mark_2025_01_09_before_early_close_stays_missing():
    """Before 09:30 ET on 2025-01-09, CME equity index futures were open; a gap at 09:00 ET
    must NOT be masked as a closed market.
    """
    frame = _minute_frame([(NY.localize(datetime(2025, 1, 9, 8, 30)), 21300.0)])
    assert ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2025, 1, 9, 9, 0)),
        symbol="MNQ",
    ) is None


@pytest.mark.parametrize("symbol", ["CL", "GC"])
def test_closed_futures_mark_2025_01_09_non_equity_futures_not_marked_closed(symbol):
    """Energy and metals futures remained open during normal hours on 2025-01-09."""
    frame = _minute_frame([(NY.localize(datetime(2025, 1, 9, 9, 29)), 74.25)])
    assert ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2025, 1, 9, 10, 0)),
        symbol=symbol,
    ) is None


def test_closed_futures_mark_2018_12_05_national_day_of_mourning_early_close():
    """2018-12-05 (George H.W. Bush National Day of Mourning) also halted CME equity index
    futures at 09:30 ET until 18:00 ET.
    """
    frame = _minute_frame([(NY.localize(datetime(2018, 12, 5, 9, 29)), 2700.25)])
    assert ibkr_helper.closed_futures_mark(
        frame,
        timestep="minute",
        when=NY.localize(datetime(2018, 12, 5, 10, 0)),
        symbol="ES",
    ) == pytest.approx(2700.25)


def test_ibkr_futures_minute_gap_finder_ignores_2025_01_09_mourning_halt():
    """The minute gap repair finder must not classify 2025-01-09 09:30-18:00 ET as a missing gap."""
    frame = _minute_frame(
        [
            (NY.localize(datetime(2025, 1, 9, 9, 28)), 21340.0),
            (NY.localize(datetime(2025, 1, 9, 9, 29)), 21345.0),
            (NY.localize(datetime(2025, 1, 9, 18, 0)), 21350.0),
            (NY.localize(datetime(2025, 1, 9, 18, 1)), 21352.0),
        ]
    )
    gaps = ibkr_helper._futures_minute_interior_gaps(
        frame,
        symbol="MNQ",
        start_dt=NY.localize(datetime(2025, 1, 9, 9, 0)),
        end_dt=NY.localize(datetime(2025, 1, 9, 19, 0)),
    )
    assert gaps == []


# ---------------------------------------------------------------------------
# Crash C: IBKR short timestep aliases & DatetimeIndex + None duration guard
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("4h", ("4h", 14400, "4hour")),
        ("4H", ("4h", 14400, "4hour")),
        ("2h", ("2h", 7200, "2hour")),
        ("8h", ("8h", 28800, "8hour")),
        ("4hr", ("4h", 14400, "4hour")),
        ("4hrs", ("4h", 14400, "4hour")),
        ("5m", ("5min", 300, "5minute")),
        ("15m", ("15min", 900, "15minute")),
        ("30m", ("30min", 1800, "30minute")),
        ("60m", ("1h", 3600, "hour")),
        ("60M", ("1h", 3600, "hour")),
        ("2d", ("2d", 172800, "2day")),
    ],
)
def test_ibkr_timestep_accepts_short_hour_minute_day_aliases(raw, expected):
    """Short timestep aliases (4h/4H/15m/60M/2d) must resolve cleanly on IBKR so strategies
    can request native multi-hour/minute bars directly without brittle manual resampling.
    """
    assert ibkr_helper._timestep_to_ibkr_bar(raw) == expected


def test_ibkr_timestep_still_rejects_unknown_units():
    with pytest.raises(ValueError, match="Unsupported IBKR timestep"):
        ibkr_helper._timestep_to_ibkr_bar("3fortnights")
    with pytest.raises(ValueError, match="Unsupported IBKR timestep"):
        ibkr_helper._timestep_to_ibkr_bar("0h")


def test_perpetual_mark_and_convert_guard_none_timestep_duration():
    """If a custom DataSource subclass returns None for duration from
    convert_timestep_str_to_timedelta, get_perpetual_mark and PerpetualAccount.convert
    must fall back cleanly instead of raising TypeError('DatetimeArray' + 'NoneType').
    """
    from lumibot.backtesting.perpetuals import PerpetualAccount
    from lumibot.data_sources.data_source_backtesting import DataSourceBacktesting

    ts1 = pd.Timestamp("2026-01-05 00:00:00+00:00")
    ts2 = pd.Timestamp("2026-01-05 01:00:00+00:00")
    bars_df = pd.DataFrame(
        {
            "open": [100.0, 102.0],
            "high": [103.0, 104.0],
            "low": [99.0, 101.0],
            "close": [101.0, 103.5],
            "volume": [10, 12],
        },
        index=pd.DatetimeIndex([ts1, ts2]),
    )
    asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO_FUTURE)
    bars = Bars(bars_df, "STUB", asset)

    class _NoneDurationDataSource(DataSourceBacktesting):
        def __init__(self):
            self._timestep = "hour"
            self._now = ts2 + pd.Timedelta(hours=2)
            self.funding_rates = None
            self.mark_prices = None
            self.perpetual_risk = None
            self.history_calls = 0

        def get_datetime(self):
            return self._now

        def get_last_price(self, asset, quote=None, exchange=None, **kwargs):
            return 103.5

        def get_historical_prices(self, asset, length, timestep="hour", timeshift=None, quote=None, **kwargs):
            self.history_calls += 1
            return bars

        def get_chains(self, asset, quote=None):
            return {}

        def convert_timestep_str_to_timedelta(self, timestep):
            return (None, "hour")

    ds = _NoneDurationDataSource()
    at = ts2 + pd.Timedelta(hours=1)
    mark, is_explicit = ds.get_perpetual_mark(asset, at)
    assert mark == pytest.approx(103.5)
    assert is_explicit is False

    spec = SimpleNamespace(base="BTC", quote="USDT", _price=lambda p: Decimal(str(p)))
    broker = SimpleNamespace(
        data_source=ds,
        logger=SimpleNamespace(warning=lambda *a, **k: None),
        get_contract_spec=lambda a: spec,
    )
    perp = PerpetualAccount(broker)
    converted = perp.convert(Decimal("2"), "ETH", "USDT", asset, Decimal("100"), at=at)
    assert converted == Decimal("2") * Decimal("103.5")
    assert ds.history_calls >= 2
