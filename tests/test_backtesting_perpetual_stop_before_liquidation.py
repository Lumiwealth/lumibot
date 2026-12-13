"""Resting protective stops on perpetual positions must execute before liquidation when hit first.

On a real perpetual futures exchange:
- When a resting protective stop (e.g., a 1% buy-to-close stop at $61,100.56 on a 10x short
  entered at $60,495) lies strictly inside the solvent region before the liquidation price
  (~$66,213) and the bar opens before liquidation, price crosses the stop first and closes
  the position with a small controlled loss instead of wiping out the account via liquidation.
- Conversely, if there is no protective stop, or the stop is set at/beyond the liquidation
  price, or the market gaps open at/past the liquidation price, liquidation still triggers
  accurately.
"""

from __future__ import annotations

from decimal import Decimal

import pandas as pd
import pytest

from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
from lumibot.entities import Asset, ContractSpec, Data, Order, TradingFee
from tests.test_backtesting_multileg_unit import _StubStrategy


def _make_perpetual_env(
    bars: list[tuple[float, float, float, float]],
    *,
    mark_prices: list[tuple[int, float]] | None = None,
    funding_rates: list[tuple[int, float, float]] | None = None,
    budget: float = 1210.0,
    leverage: int = 10,
    maintenance_margin_rate: float = 0.005,
    liquidation_fee_rate: float = 0.002,
    taker_fee: float = 0.0,
    freq: str = "1h",
):
    spec = ContractSpec("BTC", "USDT", "USDT", 1, False, "base")
    asset = Asset("BTC/USDT:USDT", "crypto_future", leverage=leverage, contract_spec=spec)
    quote = Asset("USDT", "crypto")
    dates = pd.date_range("2026-01-01 00:00", periods=len(bars), freq=freq, tz="UTC")
    df = pd.DataFrame(
        {
            "open": [b[0] for b in bars],
            "high": [b[1] for b in bars],
            "low": [b[2] for b in bars],
            "close": [b[3] for b in bars],
            "volume": [1000.0] * len(bars),
        },
        index=dates,
    )
    data = Data(asset, df, quote=quote, timestep="minute")
    source = PandasDataBacktesting(
        datetime_start=dates[0],
        datetime_end=dates[-1],
        pandas_data=[data],
        show_progress_bar=False,
    )
    source.load_data()
    source.perpetual_risk = {
        asset: {
            "maintenance_margin_rate": maintenance_margin_rate,
            "liquidation_fee_rate": liquidation_fee_rate,
        }
    }
    source.funding_rates = {
        asset: [
            {
                "timestamp": int(dates[idx].timestamp() * 1000),
                "fundingRate": rate,
                "markPrice": mark,
            }
            for idx, rate, mark in (funding_rates or [])
        ]
    }
    if mark_prices is not None:
        source.mark_prices = {
            asset: [
                {
                    "timestamp": int(dates[idx].timestamp() * 1000),
                    "markPrice": mark,
                }
                for idx, mark in mark_prices
            ]
        }
    broker = BacktestingBroker(source)
    fees = [TradingFee(percent_fee=str(taker_fee))] if taker_fee else []
    strategy = _StubStrategy(
        broker=broker,
        quote_asset=quote,
        budget=budget,
        analyze_backtest=False,
        buy_trading_fees=fees,
        sell_trading_fees=fees,
    )
    return strategy, broker, asset, dates


def _fill(strategy, broker, asset, quantity, side, price, **kwargs):
    order = strategy.create_order(asset, Decimal(str(quantity)), side, **kwargs)
    broker._process_new_order(order)
    broker._execute_filled_order(order, price, Decimal(str(quantity)), strategy)
    return order


def _submit_resting(strategy, broker, order):
    broker.submit_order(order)
    return order


def test_short_protective_stop_fills_before_liquidation_on_adverse_bar():
    """10x short at $60,495 with resting 1% buy stop at $61,100.56 must stop out, not liquidate."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),   # bar 0: entry
        (60500.0, 67500.0, 60400.0, 66843.30),  # bar 1: crosses $61,100.56 stop then reaches $66,843.30
        (66843.30, 67000.0, 66500.0, 66900.0),  # bar 2
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 66843.30), (2, 66900.0)],
        budget=1250.0,
        leverage=10,
        taker_fee=0.0005,
    )
    try:
        # Enter 0.2 BTC short ($12,099 notional at 10x on $1,250 collateral).
        entry = _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        assert entry.is_filled(), f"Entry should fill, error={getattr(entry, 'error_message', None)}"
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=61100.56,
            reduce_only=True,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert liquidations == [], f"Stop should prevent liquidation, got: {liquidations}"
        assert stop.is_filled(), f"Expected resting protective stop to fill, status={stop.status}"
        assert stop.get_fill_price() == pytest.approx(61100.56, abs=1e-6)
        assert broker.get_tracked_position(strategy.name, asset) is None

        # Entry fee: 0.2 * 60495 * 0.0005 = 6.0495
        # Stop loss: 0.2 * (61100.56 - 60495) = 121.112
        # Exit fee:  0.2 * 61100.56 * 0.0005 = 6.110056
        expected_cash = 1250.0 - 6.0495 - 121.112 - 6.110056
        assert strategy.cash == pytest.approx(expected_cash, rel=1e-6)
        assert strategy.cash > 1100.0
    finally:
        broker.cleanup_streams()


def test_long_protective_stop_fills_before_liquidation_on_adverse_bar():
    """10x long at $60,495 with resting 1% sell stop at $59,890.05 must stop out, not liquidate."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60400.0),   # bar 0: entry
        (60400.0, 60500.0, 53000.0, 54000.0),   # bar 1: crosses $59,890.05 stop then reaches $54,000
        (54000.0, 54500.0, 53500.0, 54000.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 54000.0), (2, 54000.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "buy", 60495.0)
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "sell",
            order_type=Order.OrderType.STOP,
            stop_price=59890.05,
            reduce_only=True,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        assert [e for e in broker.perpetual_events if e["type"] == "liquidation"] == []
        assert stop.is_filled()
        assert stop.get_fill_price() == pytest.approx(59890.05, abs=1e-6)
        assert broker.get_tracked_position(strategy.name, asset) is None
        assert strategy.cash == pytest.approx(1210.0 - 0.2 * (60495.0 - 59890.05), rel=1e-6)
    finally:
        broker.cleanup_streams()


def test_short_gap_open_past_liquidation_still_liquidates_and_cancels_stop():
    """If the bar gaps open strictly past the liquidation price, liquidation must win."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (68000.0, 69000.0, 67500.0, 68500.0),  # gap open at $68,000 >= liq price (~$66,213)
        (68500.0, 69000.0, 68000.0, 68500.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 68000.0), (2, 68500.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=61100.56,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert len(liquidations) == 1
        assert not stop.is_filled()
        assert stop.status == Order.OrderStatus.CANCELED
        assert broker.get_tracked_position(strategy.name, asset) is None

        # Next bar must not reopen a ghost long from the canceled stop.
        broker.data_source._update_datetime(dates[2])
        broker.process_pending_orders(strategy)
        assert broker.get_tracked_position(strategy.name, asset) is None
    finally:
        broker.cleanup_streams()


def test_long_gap_open_past_liquidation_still_liquidates_and_cancels_stop():
    """Long gap-down open past liquidation must liquidate and cancel the resting stop."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60400.0),
        (52000.0, 52500.0, 51500.0, 52000.0),  # gap open at $52,000 <= liq price (~$54,719)
        (52000.0, 52500.0, 51500.0, 52000.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 52000.0), (2, 52000.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "buy", 60495.0)
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "sell",
            order_type=Order.OrderType.STOP,
            stop_price=59890.05,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert len(liquidations) == 1
        assert not stop.is_filled()
        assert stop.status == Order.OrderStatus.CANCELED
        assert broker.get_tracked_position(strategy.name, asset) is None
    finally:
        broker.cleanup_streams()


def test_stop_placed_beyond_liquidation_price_still_liquidates():
    """A stop placed past the liquidation price cannot save the position."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (60500.0, 68000.0, 60400.0, 67500.0),
        (67500.0, 68000.0, 67000.0, 67500.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 67500.0), (2, 67500.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        # Liquidation price is ~$66,213; stop at $67,000 is beyond liquidation.
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=67000.0,
            reduce_only=True,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert len(liquidations) == 1
        assert not stop.is_filled()
        assert stop.status == Order.OrderStatus.CANCELED
        assert broker.get_tracked_position(strategy.name, asset) is None
    finally:
        broker.cleanup_streams()


def test_no_protective_stop_control_still_liquidates():
    """Without a resting protective stop, liquidation still triggers identically."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (60500.0, 67500.0, 60400.0, 66843.30),
        (66843.30, 67000.0, 66500.0, 66900.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 66843.30), (2, 66900.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert len(liquidations) == 1
        assert broker.get_tracked_position(strategy.name, asset) is None
    finally:
        broker.cleanup_streams()


def test_funding_still_applies_when_protective_stop_prevents_liquidation():
    """Funding due at bar boundary is still applied when the resting stop fills before liquidation."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (60500.0, 67500.0, 60400.0, 66843.30),
        (66843.30, 67000.0, 66500.0, 66900.0),
    ]
    # Positive funding rate on a short -> short RECEIVES funding: +0.2 * 60500 * 0.001 = +12.10 USDT
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 66843.30), (2, 66900.0)],
        funding_rates=[(1, 0.001, 60500.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=61100.56,
            reduce_only=True,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        funding = [e for e in broker.perpetual_events if e["type"] == "funding"]
        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert len(funding) == 1
        assert liquidations == []
        assert stop.is_filled()
        expected_cash = 1210.0 + 12.10 - 0.2 * (61100.56 - 60495.0)
        assert strategy.cash == pytest.approx(expected_cash, rel=1e-6)
    finally:
        broker.cleanup_streams()


def test_standalone_intrabar_limit_target_yields_to_liquidation_on_whipsaw_bar():
    """On an ambiguous whipsaw bar with no stop, an intrabar limit target must not beat liquidation."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (60500.0, 67500.0, 58500.0, 66843.30),  # touches both 59,000 TP and 66,843.30 liq
        (66843.30, 67000.0, 66500.0, 66900.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 66843.30), (2, 66900.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        tp = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.LIMIT,
            limit_price=59000.0,
            reduce_only=True,
        )
        _submit_resting(strategy, broker, tp)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert len(liquidations) == 1
        assert not tp.is_filled()
        assert tp.is_canceled()
    finally:
        broker.cleanup_streams()


def test_partial_protective_stop_reduces_first_and_reevaluates_remaining_margin():
    """A partial protective stop closes its slice first, and liquidation rechecks the remaining size."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (60500.0, 67500.0, 60400.0, 66843.30),
        (66843.30, 67000.0, 66500.0, 66900.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 66843.30), (2, 66900.0)],
        budget=1210.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        # Close half (0.1 BTC) at $61,100.56 -> remaining 0.1 BTC has $1,149.44 wallet backing
        # and only -$634.83 unrealized loss at $66,843.30, well above $33.42 maintenance.
        partial_stop = strategy.create_order(
            asset,
            Decimal("0.1"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=61100.56,
            reduce_only=True,
        )
        _submit_resting(strategy, broker, partial_stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        assert partial_stop.is_filled()
        assert [e for e in broker.perpetual_events if e["type"] == "liquidation"] == []
        pos = broker.get_tracked_position(strategy.name, asset)
        assert pos is not None and float(pos.quantity) == pytest.approx(-0.1, abs=1e-9)
    finally:
        broker.cleanup_streams()


def test_isolated_hedge_stop_protects_short_while_unprotected_long_liquidates():
    """Isolated hedge legs evaluate protective stops and liquidations independently per leg."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (60500.0, 67500.0, 53000.0, 66843.30),
        (66843.30, 67000.0, 66500.0, 66900.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 66843.30), (2, 66900.0)],
        budget=5000.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0, position_side="short", custom_params={"marginMode": "isolated"})
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=61100.56,
            position_side="short",
            reduce_only=True,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        assert stop.is_filled()
        assert [e for e in broker.perpetual_events if e["type"] == "liquidation"] == []
        assert broker.get_tracked_position(strategy.name, asset, position_side="short") is None
    finally:
        broker.cleanup_streams()


def test_isolated_gap_open_cancels_non_reduce_only_stop_without_opening_ghost_reverse():
    """With ample wallet cash outside isolated margin, a stop losing to gap liquidation is canceled."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (68000.0, 69000.0, 67500.0, 68500.0),  # gap open past isolated short liq (~$66,213)
        (68500.0, 69000.0, 68000.0, 68500.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 68000.0), (2, 68500.0)],
        budget=5000.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0, custom_params={"marginMode": "isolated"})
        # Deliberately NOT reduce_only: if not canceled on liquidation, ample $3,790 free cash
        # would let this buy stop open an unintended reverse long at $68,000.
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=61100.56,
        )
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert len(liquidations) == 1
        assert not stop.is_filled()
        assert stop.status == Order.OrderStatus.CANCELED
        assert broker.get_tracked_position(strategy.name, asset) is None

        broker.data_source._update_datetime(dates[2])
        broker.process_pending_orders(strategy)
        assert broker.get_tracked_position(strategy.name, asset) is None
    finally:
        broker.cleanup_streams()


def test_oco_stop_and_take_profit_fills_stop_cancels_target_and_avoids_liquidation():
    """OCO children on a bar crossing both stop and liquidation fill the stop and cancel the TP."""
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),
        (60500.0, 67500.0, 58500.0, 66843.30),  # touches TP, stop, and liquidation
        (66843.30, 67000.0, 66500.0, 66900.0),
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60495.0), (1, 66843.30), (2, 66900.0)],
        budget=1250.0,
        leverage=10,
    )
    try:
        _fill(strategy, broker, asset, "0.2", "sell", 60495.0)
        tp = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.LIMIT,
            limit_price=59000.0,
            reduce_only=True,
        )
        stop = strategy.create_order(
            asset,
            Decimal("0.2"),
            "buy",
            order_type=Order.OrderType.STOP,
            stop_price=61100.56,
            reduce_only=True,
        )
        tp.dependent_order = stop
        stop.dependent_order = tp
        _submit_resting(strategy, broker, tp)
        _submit_resting(strategy, broker, stop)

        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        assert [e for e in broker.perpetual_events if e["type"] == "liquidation"] == []
        assert stop.is_filled()
        assert stop.get_fill_price() == pytest.approx(61100.56, abs=1e-6)
        assert tp.status == Order.OrderStatus.CANCELED
        assert broker.get_tracked_position(strategy.name, asset) is None
    finally:
        broker.cleanup_streams()


class _ShortWithProtectiveStop(_StubStrategy):
    def initialize(self, asset, quantity, stop_price):
        self.asset = asset
        self.quantity = quantity
        self.stop_price = stop_price
        self.sleeptime = "1H"
        self.set_market("24/7")
        self.entered = False
        self.fills = []

    def on_trading_iteration(self):
        if not self.entered:
            self.entered = True
            entry = self.create_order(
                self.asset,
                Decimal(str(self.quantity)),
                "sell",
                order_type=Order.OrderType.MARKET,
            )
            self.submit_order(entry)
            stop = self.create_order(
                self.asset,
                Decimal(str(self.quantity)),
                "buy",
                order_type=Order.OrderType.STOP,
                stop_price=self.stop_price,
                reduce_only=True,
            )
            self.submit_order(stop)

    def on_filled_order(self, position, order, price, quantity, multiplier):
        self.fills.append((str(order.side), str(order.order_type), float(quantity), float(price), getattr(order, "_price_source", None)))


def test_end_to_end_backtest_short_with_protective_stop_avoids_liquidation():
    """Full run_backtest integration: 10x short with resting 1% stop exits at stop, not liquidation."""
    spec = ContractSpec("BTC", "USDT", "USDT", 1, False, "base")
    asset = Asset("BTC/USDT:USDT", "crypto_future", leverage=10, contract_spec=spec)
    quote = Asset("USDT", "crypto")
    dates = pd.date_range("2026-01-01 00:00", periods=5, freq="1h", tz="UTC")
    bars = [
        (60495.0, 60600.0, 60400.0, 60500.0),   # 00:00 entry fills at 60,495
        (60500.0, 67500.0, 60400.0, 66843.30),  # 01:00 crosses 61,100.56 stop & hits 66,843.30 mark
        (66843.30, 67000.0, 66500.0, 66900.0),  # 02:00
        (66900.0, 67100.0, 66700.0, 67000.0),   # 03:00
        (67000.0, 67200.0, 66800.0, 67100.0),   # 04:00
    ]
    df = pd.DataFrame(
        {
            "open": [b[0] for b in bars],
            "high": [b[1] for b in bars],
            "low": [b[2] for b in bars],
            "close": [b[3] for b in bars],
            "volume": [1000.0] * len(bars),
        },
        index=dates,
    )
    data = Data(asset, df, quote=quote, timestep="minute")
    mark_prices = {
        asset: [
            {"timestamp": dates[0], "markPrice": 60495.0},
            {"timestamp": dates[1], "markPrice": 66843.30},
            {"timestamp": dates[2], "markPrice": 66900.0},
            {"timestamp": dates[3], "markPrice": 67000.0},
            {"timestamp": dates[4], "markPrice": 67100.0},
        ]
    }
    _, strategy = _ShortWithProtectiveStop.run_backtest(
        PandasDataBacktesting,
        dates[0],
        dates[-1],
        quote_asset=quote,
        budget=1210.0,
        pandas_data=[data],
        mark_prices=mark_prices,
        funding_rates={asset: []},
        perpetual_risk={asset: {"maintenance_margin_rate": 0.005, "liquidation_fee_rate": 0.002}},
        parameters={"asset": asset, "quantity": "0.2", "stop_price": 61100.56},
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        show_tearsheet=False,
        show_indicators=False,
        show_progress_bar=False,
        save_logfile=False,
        save_stats_file=False,
    )
    liquidations = [e for e in strategy.broker.perpetual_events if e["type"] == "liquidation"]
    assert liquidations == []
    assert len(strategy.fills) == 2
    assert strategy.fills[0][3] == pytest.approx(60495.0, abs=1e-6)
    assert strategy.fills[1][3] == pytest.approx(61100.56, abs=1e-6)
    assert strategy.cash == pytest.approx(1210.0 - 0.2 * (61100.56 - 60495.0), rel=1e-6)
