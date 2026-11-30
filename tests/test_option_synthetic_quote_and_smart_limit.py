"""TDD tests for calibrated synthetic option bid/ask quotes and SMART_LIMIT on trade-only feeds."""
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from lumibot.backtesting import BacktestingBroker
from lumibot.entities import Asset, Order, Quote, SmartLimitConfig
from lumibot.tools.option_price_estimate import estimate_option_half_spread, synthetic_option_bid_ask

NY = ZoneInfo("America/New_York")


def test_estimate_option_half_spread_calibrated_and_monotonic():
    # Liquid ETF (SPY) has tighter spread than single stock (IREN) at same mid & DTE
    spy_half = estimate_option_half_spread(mid=5.0, dte_days=14.0, symbol="SPY")
    stock_half = estimate_option_half_spread(mid=5.0, dte_days=14.0, symbol="IREN")
    assert 0.01 <= spy_half <= 0.10
    assert stock_half > spy_half

    # Longer DTE widens single-stock spread; higher price widens dollar half-spread
    short_dte = estimate_option_half_spread(mid=5.0, dte_days=2.0, symbol="IREN")
    long_dte = estimate_option_half_spread(mid=5.0, dte_days=45.0, symbol="IREN")
    assert long_dte > short_dte

    cheap = estimate_option_half_spread(mid=0.50, dte_days=14.0, symbol="SPY")
    expensive = estimate_option_half_spread(mid=20.0, dte_days=14.0, symbol="SPY")
    assert expensive > cheap


def test_synthetic_option_bid_ask_preserves_mid_with_zero_penalty():
    bid, ask = synthetic_option_bid_ask(mid=4.20, dte_days=10.0, symbol="SPY")
    assert bid >= 0.01
    assert bid < 4.20 < ask
    # Centered on mid (0% artificial penalty): midpoint within 1 option tick of input mid
    assert abs(0.5 * (bid + ask) - 4.20) <= 0.05

    # Penny-priced cheap option still has valid positive bid < ask
    bid_low, ask_low = synthetic_option_bid_ask(mid=0.05, dte_days=1.0, symbol="SPY")
    assert bid_low >= 0.01
    assert bid_low < ask_low


def test_backtesting_broker_get_quote_synthesizes_bid_ask_and_live_mid_for_trade_only_options():
    broker = object.__new__(BacktestingBroker)
    now = datetime(2026, 5, 1, 10, 30, tzinfo=NY)

    option = Asset(
        symbol="SPY",
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2026, 5, 15),
        strike=520.0,
        right=Asset.OptionRight.CALL,
    )
    # Trade-only feed (like Alpaca): bid=None, ask=None, and stale last price $3.00
    stale_quote = Quote(
        asset=option,
        price=3.00,
        bid=None,
        ask=None,
        timestamp=now,
        raw_data={"source": "alpaca_trade_bars"},
    )
    broker.data_source = SimpleNamespace(
        get_datetime=lambda: now,
        get_quote=lambda a, q=None, exchange=None: stale_quote,
    )
    # No real bar on this minute; underlying-updated smile/BS estimator marks this option at $4.10
    broker._leg_bar_open_now = lambda probe: None
    broker._estimate_option_price_now = lambda probe: 4.10
    broker._option_years_to_expiry = lambda a, dt: 14.0 / 365.0

    q = broker.get_quote(option)
    assert q.price == pytest.approx(4.10, abs=1e-6)
    assert q.bid is not None and q.ask is not None
    assert 0.01 <= q.bid < q.price < q.ask
    assert q.raw_data["synthetic_quote"] is True
    assert q.raw_data["price_source"] == "estimated"


def test_backtesting_broker_get_quote_keeps_real_bid_ask_untouched():
    broker = object.__new__(BacktestingBroker)
    now = datetime(2026, 5, 1, 10, 30, tzinfo=NY)

    option = Asset(
        symbol="SPY",
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2026, 5, 15),
        strike=520.0,
        right=Asset.OptionRight.CALL,
    )
    real_quote = Quote(
        asset=option,
        price=4.15,
        bid=4.12,
        ask=4.18,
        timestamp=now,
        raw_data={"source": "real_nbbo"},
    )
    broker.data_source = SimpleNamespace(
        get_datetime=lambda: now,
        get_quote=lambda a, q=None, exchange=None: real_quote,
    )
    broker._estimate_option_price_now = Mock(side_effect=AssertionError("should not estimate when real bid/ask exists"))

    q = broker.get_quote(option)
    assert q is real_quote
    assert q.bid == 4.12 and q.ask == 4.18


def test_smart_limit_single_leg_and_multileg_options_use_synthetic_quote_without_downgrading():
    broker = object.__new__(BacktestingBroker)
    now = datetime(2026, 5, 1, 10, 30, tzinfo=NY)
    broker._audit_enabled = lambda: False
    broker._get_strategy_slippage_amount = lambda s, o: 0.0

    opt_long = Asset(
        symbol="SPY",
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2026, 5, 15),
        strike=520.0,
        right=Asset.OptionRight.CALL,
    )
    opt_short = Asset(
        symbol="SPY",
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2026, 5, 15),
        strike=525.0,
        right=Asset.OptionRight.CALL,
    )
    prices = {520.0: 4.10, 525.0: 1.90}

    broker.data_source = SimpleNamespace(
        get_datetime=lambda: now,
        get_quote=lambda a, q=None, exchange=None: Quote(
            asset=a, price=3.00, bid=None, ask=None, timestamp=now, raw_data={"source": "alpaca_trade_bars"}
        ),
    )
    broker._leg_bar_open_now = lambda probe: None
    broker._estimate_option_price_now = lambda probe: prices[float(probe.asset.strike)]
    broker._option_years_to_expiry = lambda a, dt: 14.0 / 365.0

    logs = []
    strategy = SimpleNamespace(log_message=lambda msg, color=None: logs.append(msg))

    # 1. Single-leg SMART_LIMIT
    order = Order(
        "strat",
        opt_long,
        1,
        "buy_to_open",
        order_type=Order.OrderType.SMART_LIMIT,
        smart_limit=SmartLimitConfig(),
    )
    fill_price, cancel = broker._smart_limit_backtest_price(order, strategy, 4.10, 4.15, 4.05)
    assert cancel is False
    assert fill_price is not None
    assert abs(fill_price - 4.10) <= 0.05
    assert getattr(order, "_price_source", None) == "estimated_smart_limit"

    # 2. Multi-leg vertical debit spread SMART_LIMIT (net mid = 4.10 - 1.90 = 2.20)
    leg1 = Order("strat", opt_long, 1, "buy_to_open")
    leg2 = Order("strat", opt_short, 1, "sell_to_open")
    parent = Order(
        "strat",
        Asset("SPY", asset_type="multileg"),
        1,
        "buy",
        order_class=Order.OrderClass.MULTILEG,
        child_orders=[leg1, leg2],
        order_type=Order.OrderType.SMART_LIMIT,
        smart_limit=SmartLimitConfig(),
    )
    net_fill, net_cancel = broker._smart_limit_backtest_price(parent, strategy, None, None, None)
    assert net_cancel is False
    assert net_fill is not None
    assert abs(net_fill - 2.20) <= 0.05
    assert getattr(parent, "_price_source", None) == "smart_limit"
    assert not any("downgrading to market" in m for m in logs)


def test_strategy_get_quote_routes_backtest_options_through_broker_and_uses_raw_trade_bar_price():
    """Strategy.get_quote(option) on trade-only Alpaca bars must return calibrated synthetic bid/ask."""
    from datetime import timezone

    from lumibot.strategies.strategy import Strategy

    opt = Asset("SPY", asset_type="option", expiration=date(2025, 3, 21), strike=600.0, right="call")
    now = datetime(2025, 2, 10, 16, 0, tzinfo=timezone.utc)
    raw_trade_quote = Quote(
        asset=opt,
        price=14.42,
        bid=None,
        ask=None,
        timestamp=now,
        raw_data={"source": "alpaca_trade_bars"},
    )
    broker = BacktestingBroker.__new__(BacktestingBroker)
    broker.IS_BACKTESTING_BROKER = True
    broker.option_source = None
    broker.data_source = SimpleNamespace(
        get_datetime=lambda: now,
        get_quote=lambda asset, quote=None, exchange=None: raw_trade_quote,
    )
    broker._leg_bar_open_now = lambda probe: None
    broker._estimate_option_price_now = lambda probe: None
    broker._option_years_to_expiry = lambda a, dt: 39.0 / 365.0

    strat = object.__new__(Strategy)
    strat.broker = broker
    strat._sanitize_user_asset = lambda a: a
    strat.log_message = lambda *a, **k: None

    q = strat.get_quote(opt)
    assert q is not None
    assert q.bid is not None and q.ask is not None
    assert 0 < q.bid < q.price < q.ask
    assert q.price == pytest.approx(14.42)
    assert q.raw_data["synthetic_quote"] is True
    assert q.raw_data["price_source"] == "trade_bar"
