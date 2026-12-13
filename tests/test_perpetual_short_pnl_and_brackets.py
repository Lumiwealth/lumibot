"""TDD regressions for short perpetual P&L accounting, hedged bracket stop-before-liquidation, and short crypto quote cash."""

from __future__ import annotations

from decimal import Decimal

import pandas as pd
import pytest

from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
from lumibot.entities import Asset, ContractSpec, Data, Order, TradingFee
from tests.test_backtesting_multileg_unit import _StubStrategy
from tests.test_backtesting_perpetual_stop_before_liquidation import _make_perpetual_env


def test_short_hedged_perpetual_bracket_stop_executes_before_liquidation_with_exact_pnl():
    """A hedged short BRACKET order must propagate position_side/reduce_only to children so SL beats liquidation."""
    bars = [
        (60000.0, 60200.0, 59900.0, 60000.0),   # bar 0: entry fills at 60,000
        (60000.0, 67500.0, 59800.0, 66800.0),   # bar 1: crosses 60,600 SL and 66,800 liquidation
        (66800.0, 67000.0, 66500.0, 66900.0),   # bar 2
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 60000.0), (1, 66800.0), (2, 66900.0)],
        budget=1250.0,
        leverage=10,
        taker_fee=0.0005,
    )
    try:
        bracket = strategy.create_order(
            asset,
            Decimal("0.2"),
            "sell",
            order_type=Order.OrderType.MARKET,
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=58000.0,
            secondary_stop_price=60600.0,
            position_side="short",
        )
        # Child orders must inherit position_side="short" and reduce_only=True for crypto_future
        assert len(bracket.child_orders) == 2
        for child in bracket.child_orders:
            assert child.position_side == "short"
            assert child.reduce_only is True

        broker.submit_order(bracket)
        broker.process_pending_orders(strategy)

        assert bracket.is_filled()
        pos = broker.get_tracked_position(strategy.name, asset, position_side="short")
        assert pos is not None and float(pos.quantity) == pytest.approx(-0.2)

        # Bar 1: protective stop at 60,600 triggers BEFORE liquidation at ~66,200
        broker.data_source._update_datetime(dates[1])
        broker.process_pending_orders(strategy)

        liquidations = [e for e in broker.perpetual_events if e["type"] == "liquidation"]
        assert liquidations == [], f"Hedged bracket SL should prevent liquidation, got: {liquidations}"
        stop_child = [c for c in bracket.child_orders if c.order_type == Order.OrderType.STOP][0]
        tp_child = [c for c in bracket.child_orders if c.order_type == Order.OrderType.LIMIT][0]
        assert stop_child.is_filled()
        assert stop_child.get_fill_price() == pytest.approx(60600.0, abs=1e-6)
        assert tp_child.is_canceled()
        assert broker.get_tracked_position(strategy.name, asset, position_side="short") is None

        # Exact cash accounting:
        # entry fee = 0.2 * 60000 * 0.0005 = 6.0
        # realized loss = -0.2 * (60600 - 60000) = -120.0
        # exit fee = 0.2 * 60600 * 0.0005 = 6.06
        expected_cash = 1250.0 - 6.0 - 120.0 - 6.06
        assert strategy.cash == pytest.approx(expected_cash, rel=1e-6)
    finally:
        broker.cleanup_streams()


def test_short_perpetual_unrealized_and_realized_pnl_are_exact_across_adverse_and_favorable_moves():
    """Verify short perp unrealized equity, partial close realized PnL, and final stop/profit PnL."""
    bars = [
        (50000.0, 50100.0, 49900.0, 50000.0),   # bar 0: short 1.0 BTC @ 50,000
        (51000.0, 51100.0, 50900.0, 51000.0),   # bar 1: adverse move (+1,000 -> -1,000 unrealized)
        (48000.0, 48100.0, 47900.0, 48000.0),   # bar 2: favorable move (-2,000 -> +2,000 unrealized)
        (49000.0, 49100.0, 48900.0, 49000.0),   # bar 3: close remainder
    ]
    strategy, broker, asset, dates = _make_perpetual_env(
        bars,
        mark_prices=[(0, 50000.0), (1, 51000.0), (2, 48000.0), (3, 49000.0)],
        budget=10000.0,
        leverage=10,
        taker_fee=0.0,
    )
    try:
        entry = strategy.create_order(asset, Decimal("1.0"), "sell", order_type=Order.OrderType.MARKET)
        broker._process_new_order(entry)
        broker._execute_filled_order(entry, 50000.0, Decimal("1.0"), strategy)
        assert strategy.cash == pytest.approx(10000.0)

        # Bar 1: price rises to 51,000 -> short loses 1,000 unrealized (equity = 9,000, cash stays 10,000)
        broker.data_source._update_datetime(dates[1])
        pos = broker.get_tracked_position(strategy.name, asset)
        assert float(broker._perpetuals.unrealized(strategy, pos, 51000.0)) == pytest.approx(-1000.0)
        assert strategy._update_portfolio_value() == pytest.approx(9000.0)

        # Partial close 0.4 BTC at 51,000 -> realizes -400 loss immediately, remaining 0.6 short has -600 unrealized
        partial_close = strategy.create_order(asset, Decimal("0.4"), "buy_to_cover", reduce_only=True)
        broker._process_new_order(partial_close)
        broker._execute_filled_order(partial_close, 51000.0, Decimal("0.4"), strategy)
        assert strategy.cash == pytest.approx(9600.0)
        pos = broker.get_tracked_position(strategy.name, asset)
        assert float(pos.quantity) == pytest.approx(-0.6)
        assert strategy._update_portfolio_value() == pytest.approx(9000.0)

        # Bar 2: price drops to 48,000 -> remaining 0.6 short gains +1,200 unrealized (equity = 9,600 + 1,200 = 10,800)
        broker.data_source._update_datetime(dates[2])
        assert strategy._update_portfolio_value() == pytest.approx(10800.0)

        # Bar 3: close remaining 0.6 BTC at 49,000 -> realizes +600 profit (final cash & equity = 10,200)
        broker.data_source._update_datetime(dates[3])
        final_close = strategy.create_order(asset, Decimal("0.6"), "buy_to_close", reduce_only=True)
        broker._process_new_order(final_close)
        broker._execute_filled_order(final_close, 49000.0, Decimal("0.6"), strategy)
        assert broker.get_tracked_position(strategy.name, asset) is None
        assert strategy.cash == pytest.approx(10200.0)
        assert strategy._update_portfolio_value() == pytest.approx(10200.0)
    finally:
        broker.cleanup_streams()


def test_short_crypto_quote_closing_with_buy_to_close_or_buy_to_cover_subtracts_quote_not_adds():
    """Closing a losing short crypto trade with buy_to_close/buy_to_cover must debit quote cash, never add notional."""
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usdt = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    dates = pd.date_range("2026-01-01 00:00", periods=3, freq="1h", tz="UTC")
    df = pd.DataFrame(
        {
            "open": [59600.0, 60000.0, 60000.0],
            "high": [59700.0, 60200.0, 60100.0],
            "low": [59500.0, 59900.0, 59900.0],
            "close": [59600.0, 60000.0, 60000.0],
            "volume": [1000.0, 1000.0, 1000.0],
        },
        index=dates,
    )
    data = Data(btc, df, quote=usdt, timestep="minute")
    source = PandasDataBacktesting(
        datetime_start=dates[0],
        datetime_end=dates[-1],
        pandas_data={(btc, usdt): data},
        show_progress_bar=False,
    )
    source.load_data()
    broker = BacktestingBroker(source)
    strategy = _StubStrategy(
        broker=broker,
        quote_asset=usdt,
        budget=100000.0,
        analyze_backtest=False,
    )
    try:
        # Open short 50 BTC @ $59,600 (sell -> +$2,980,000 USDT)
        open_short = strategy.create_order(btc, Decimal("50"), Order.OrderSide.SELL, quote=usdt)
        broker._process_new_order(open_short)
        broker._execute_filled_order(open_short, 59600.0, Decimal("50"), strategy)

        # Close losing short 50 BTC @ $60,000 via BUY_TO_CLOSE (same side BRACKET child orders generate!)
        close_short = strategy.create_order(btc, Decimal("50"), Order.OrderSide.BUY_TO_CLOSE, quote=usdt)
        broker._process_new_order(close_short)
        broker._execute_filled_order(close_short, 60000.0, Decimal("50"), strategy)

        # Realized loss is -50 * (60000 - 59600) = -$20,000 -> final USDT must be $80,000, NOT +$6,080,000!
        usdt_pos = broker.get_tracked_position(strategy.name, usdt)
        assert usdt_pos is not None
        assert float(usdt_pos.quantity) == pytest.approx(80000.0, abs=1e-4)
        assert float(usdt_pos.quantity) < 100000.0
    finally:
        broker.cleanup_streams()
