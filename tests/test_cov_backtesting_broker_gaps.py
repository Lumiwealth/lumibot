"""Offline regression cases for the backtesting execution and settlement paths."""

from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace as NS
from unittest.mock import Mock, call

import numpy as np
import pandas as pd
import pytest

from lumibot.backtesting import backtesting_broker as engine
from lumibot.entities import Asset, Order, Position, SmartLimitConfig

NOW = pd.Timestamp("2025-01-06 10:00", tz="America/New_York")
DAY = timedelta(days=1)
STOCK = Asset("XYZ")
USD = Asset("USD", asset_type="forex")
OT = Order.OrderType
OC = Order.OrderClass


def option(right="CALL", days=1, strike=100, underlying=STOCK):
    return Asset(
        underlying.symbol,
        asset_type="option",
        expiration=(NOW + days * DAY).date(),
        right=right,
        strike=strike,
        underlying_asset=underlying,
    )


def order(asset=STOCK, side="buy", **kwargs):
    return Order("test", asset, 1, side, date_created=NOW, quote=USD, **kwargs)


@pytest.fixture
def broker():
    source = NS(
        IS_BACKTESTING_DATA_SOURCE=True,
        SOURCE="PANDAS",
        _timestep="minute",
        get_datetime=Mock(return_value=NOW),
        datetime_start=NOW - DAY,
        datetime_end=NOW + DAY,
    )
    b = engine.BacktestingBroker(source, connect_stream=False)
    b.stream = NS(dispatch=Mock(), stop=Mock())
    b._backtest_audit_enabled = False
    return b


@pytest.fixture
def strategy():
    return NS(
        name="test",
        _name="test",
        parameters={},
        minutes_before_closing=5,
        buy_trading_fees=[],
        sell_trading_fees=[],
        get_cash=Mock(return_value=10000),
        _set_cash_position=Mock(),
        log_message=Mock(),
        quote_asset=USD,
    )


def test_calendar_cache_reset_across_overnight_session(broker, monkeypatch):
    broker.initialize_market_calendars(None)
    broker._build_daily_sessions()
    start, end = NOW - DAY, NOW + DAY
    broker._trading_days = pd.DataFrame({"market_open": [start, NOW]}, index=[NOW, end])
    assert broker._is_market_open_dict(start)
    broker._build_daily_sessions()
    assert len(broker._daily_sessions[NOW.date()]) == 2
    broker._market_open_cache.clear()
    assert broker._get_market_open_for_close(end) == NOW
    assert broker._get_market_open_for_close(start) is None
    assert broker._contiguous_session_time(NOW, 0) == 86400
    broker.data_source.get_datetime.return_value = start + timedelta(hours=1)
    monkeypatch.setattr(engine.logger, "isEnabledFor", lambda level: True)
    assert broker._get_next_trading_day() == broker._get_next_trading_day() == NOW
    assert broker.get_time_to_open() == 0
    broker.data_source.get_datetime.return_value = NOW + timedelta(hours=1)
    assert broker.get_time_to_open() == 0


def test_clock_buffers_and_end_of_data(broker, monkeypatch):
    monkeypatch.setattr(engine.logger, "isEnabledFor", lambda level: True)
    broker.process_pending_orders = Mock()
    broker._update_datetime = Mock()
    broker.initialize_market_calendars(pd.DataFrame({"market_open": [NOW], "market_close": [NOW + DAY]}))
    broker._trading_market_open_values = None
    broker.data_source.get_datetime.return_value = NOW - timedelta(minutes=10)
    broker._await_market_to_open(timedelta=2)
    broker._await_market_to_open(timedelta=15)
    broker._update_datetime.assert_called_once()
    broker.option_source = NS(datetime_end=NOW + DAY * 2)
    broker.data_source.get_datetime.return_value = NOW + DAY
    broker._await_market_to_open()
    broker._mark_end_of_trading_days(NOW)
    assert broker.option_source.datetime_end == NOW + DAY


def test_reject_live_data_and_empty_submissions(broker):
    with pytest.raises(ValueError, match="backtesting data_source"):
        engine.BacktestingBroker(NS(IS_BACKTESTING_DATA_SOURCE=False), connect_stream=False)
    with pytest.raises(ValueError, match="null order"):
        broker._submit_order(None)
    assert broker._submit_orders([]) == []
    broker.stream.dispatch.assert_not_called()


@pytest.mark.parametrize(
    "kind, prices, expected",
    [
        (None, {"stop_price": 90}, [OT.STOP]),
        (None, {"stop_price": 90, "stop_limit_price": 89}, [OT.STOP_LIMIT]),
        (None, {"stop_price": 90, "trail_percent": 0.01}, [OT.TRAIL]),
        (OC.OCO, {"stop_price": 90, "limit_price": 110}, [OT.STOP, OT.LIMIT]),
        (OC.BRACKET, {"secondary_stop_price": 90, "secondary_limit_price": 110}, [OT.STOP, OT.LIMIT]),
        (OC.OTO, {"secondary_stop_price": 90, "secondary_stop_limit_price": 89}, [OT.STOP_LIMIT]),
        (OC.OTO, {"secondary_stop_price": 90, "secondary_trail_price": 2}, [OT.TRAIL]),
        (OC.OTO, {"secondary_limit_price": 110}, [OT.LIMIT]),
    ],
)
def test_expand_legacy_orders_without_children(broker, kind, prices, expected):
    parent = order(side="sell" if kind == OC.OCO else "buy")
    parent.order_class = kind
    for field, value in prices.items():
        setattr(parent, field, value)
    children = [o for o in broker._flatten_order(parent) if o is not parent]
    assert [o.order_type for o in children] == expected
    if kind is not None:
        assert all(o.is_sell_order() for o in children)
    if len(children) == 2:
        assert children[0].dependent_order is children[1]
        assert children[1].dependent_order is children[0]


def test_cancel_nested_exits_once_in_stream_thread(broker, monkeypatch):
    parent = order(order_class=OC.BRACKET, secondary_limit_price=120, secondary_stop_price=90)
    first, second = parent.child_orders
    assert broker._flatten_order(parent) == [parent, first, second]
    second.status = Order.OrderStatus.FILLED
    parent.child_orders.append(first)
    excluded = order(side="sell")
    broker.get_active_tracked_orders = Mock(return_value=[order(), parent, first, excluded, order(Asset("ABC"))])
    broker._process_trade_event = Mock()
    monkeypatch.setattr(engine.threading.current_thread(), "name", "broker_" + broker.name)
    broker._cancel_open_orders_for_asset(None, STOCK)
    broker._cancel_open_orders_for_asset("test", STOCK, {excluded.identifier}, cancel_sides={first.side})
    assert broker._process_trade_event.call_args_list == [
        call(parent, broker.CANCELED_ORDER),
        call(first, broker.CANCELED_ORDER),
    ]
    broker.stream.dispatch.assert_not_called()


def test_change_credit_limit_and_cancel_only_working_children(broker):
    package = order(limit_price=2)
    package._package_net_limit = -2
    broker._modify_order(package, limit_price=1.5)
    assert package._package_net_limit == -1.5
    active, filled = order(), order()
    filled.status = "fill"
    package.child_orders = [active, None, filled]
    broker.cancel_order(package)
    assert [c.kwargs["order"] for c in broker.stream.dispatch.call_args_list] == [package, package, active]


def test_pull_position_netting_and_order_lookup(broker):
    first, second = order(), order(side="sell")
    broker._filled_positions = [
        Position("test", STOCK, 4, orders=[first]),
        Position("other", STOCK, -2, orders=[second]),
        Position("test", USD, 25),
    ]
    net = broker._pull_broker_position(STOCK)
    assert net.quantity == 2 and net.orders == [first, second]
    assert broker._parse_broker_position(net, "net").strategy == "net"
    broker._new_orders.append(first)
    # The legacy pull API expects an external broker ID on the tracked order.
    first.id = "abc"
    assert broker._pull_broker_order("abc") is first
    assert broker._pull_broker_order("missing") is None
    broker.get_all_orders = Mock(return_value=[first])
    assert broker._pull_broker_all_orders() == [first]
    broker._unprocessed_orders = None
    broker.get_tracked_orders = Mock(return_value=None)
    assert broker.get_active_tracked_orders("test") == []


def test_underlying_selection_prefers_index_over_stock(broker, strategy):
    index = Asset("XYZ", asset_type="index")
    universe = [option(), USD, STOCK]
    strategy.vars = NS(_vars_dict={"universe": universe})
    infer = broker._infer_underlying_asset_from_strategy
    assert infer(strategy, "xyz") is STOCK
    universe.append(Asset("XYZ"))
    assert infer(strategy, "xyz") is STOCK
    universe.append(index)
    assert infer(strategy, "xyz") is index
    strategy.vars.all = Mock(side_effect=RuntimeError)
    assert infer(strategy, 42) is None


@pytest.mark.parametrize("latest, error", [(None, ValueError), (RuntimeError("missing"), RuntimeError)])
def test_fail_closed_when_settlement_has_no_valid_price(broker, strategy, latest, error):
    broker.get_last_price = Mock(side_effect=[latest])
    strategy.get_historical_prices = Mock(side_effect=LookupError)
    with pytest.raises(error):
        broker._get_underlying_price_for_settlement(STOCK, strategy)
    strategy._set_cash_position.assert_not_called()


@pytest.mark.parametrize("enabled, expected", [("OFF", False), (" yes ", True), ("", False), (1, True)])
def test_assignment_settings_are_normalized(broker, strategy, enabled, expected):
    strategy.parameters["option_early_assignment_enabled"] = enabled
    assert broker._resolve_early_assignment_config(strategy) == (expected, 1, 0.05)


@pytest.mark.parametrize("price", [RuntimeError(), None, "missing", 0, float("nan")])
def test_assignment_rejects_missing_premium(broker, price):
    broker.get_last_price = Mock(side_effect=[price])
    assert broker._get_option_market_price_for_assignment(option()) is None


def test_early_assignment_only_once_in_closing_window(broker, strategy):
    strategy.parameters["option_early_assignment_enabled"] = "on"
    strategy.create_order = lambda asset, qty, side: Order("test", asset, qty, side)
    del broker._option_early_assignment_last_eval
    broker.data_source.get_datetime.return_value = None
    broker.process_early_assignment_contracts(strategy)
    broker.data_source.get_datetime.return_value = NOW
    broker.get_time_to_close = Mock(side_effect=[None, 301, 300, 0])
    index = Asset("SPX", asset_type="index")
    eligible = option()
    unpriced = option(strike=101)
    broker.get_last_price = Mock(side_effect=lambda a: 105 if a in (STOCK, index) else None if a == unpriced else 5.01)
    positions = [
        NS(asset=a, quantity=-1)
        for a in (
            STOCK,
            NS(asset_type="option", expiration=None),
            option(days=0),
            option(days=3),
            option(underlying=index),
            option("PUT"),
            unpriced,
            eligible,
        )
    ]
    positions.append(Position("test", option(), 1))
    broker.get_tracked_positions = Mock(return_value=positions)
    broker._execute_filled_order = Mock()
    for _ in range(4):
        broker.process_early_assignment_contracts(strategy)
    broker.get_tracked_positions.assert_called_once_with("test")
    broker.stream.dispatch.assert_called_once()
    assert broker.stream.dispatch.call_args.args == (broker.ASSIGNED,)
    assert broker.stream.dispatch.call_args.kwargs["order"].asset is eligible
    delivery = broker._execute_filled_order.call_args.kwargs
    assert delivery["order"].is_sell_order() and delivery["filled_quantity"] == 100
    assert delivery["price"] == 100


@pytest.mark.parametrize("shares, physical", [(None, False), (99, False), (100, True)])
def test_long_put_delivery_requires_full_shares(broker, strategy, shares, physical):
    strategy.create_order = lambda asset, qty, side: Order("test", asset, qty, side)
    strategy.get_cash.return_value = None
    broker.get_last_price = Mock(return_value=96)
    broker.get_tracked_position = Mock(return_value=None if shares is None else Position("test", STOCK, shares))
    broker._execute_filled_order = Mock()
    assert not broker._can_support_long_exercise(strategy, STOCK, option(), 1)
    broker.settle_expired_option_contract(Position("test", option("PUT", 0), 1), strategy)
    if physical:
        assert broker.stream.dispatch.call_args.args == (broker.EXERCISED,)
        assert broker._execute_filled_order.call_args.kwargs["order"].is_sell_order()
        strategy._set_cash_position.assert_not_called()
    else:
        assert broker.stream.dispatch.call_args.args == (broker.CASH_SETTLED,)
        strategy._set_cash_position.assert_called_once_with(400)
        broker._execute_filled_order.assert_not_called()


def test_reject_invalid_option_settlement_without_side_effects(broker, strategy):
    stock = Position("test", STOCK, 1)
    broker.settle_expired_option_contract(stock, strategy)
    broker.settle_expired_option_contract(Position("test", option(), 0), strategy)
    broker.cash_settle_options_contract(stock, strategy)
    broker.IS_BACKTESTING_BROKER = False
    broker.cash_settle_options_contract(Position("test", option(), 1), strategy)
    broker.stream.dispatch.assert_not_called()
    strategy._set_cash_position.assert_not_called()


def test_expired_leg_cancels_package_inline_even_if_logging_fails(broker, strategy, monkeypatch):
    parent, expired, done = order(), order(option(days=-1)), order(option())
    done.status = "fill"
    parent.child_orders = [expired, done]
    broker.get_active_tracked_orders = Mock(side_effect=[RuntimeError, [parent, expired, done]])
    broker._process_trade_event = Mock()
    strategy.log_message.side_effect = RuntimeError
    monkeypatch.setattr(engine.threading.current_thread(), "name", "broker_" + broker.name)
    for _ in range(2):
        broker._cancel_working_orders_on_expired_options(strategy, 10, 60)
    assert "expired" in expired.error_message == parent.error_message
    assert broker._process_trade_event.call_args_list == [
        call(parent, broker.CANCELED_ORDER),
        call(expired, broker.CANCELED_ORDER),
    ]


@pytest.mark.parametrize(
    "value, invalid",
    [
        (0, True),
        (np.float32("nan"), True),
        (Decimal("sNaN"), True),
        (Decimal("2"), False),
        (pd.NA, True),
        ("0", True),
        ("1", False),
    ],
)
def test_non_native_prices(broker, value, invalid):
    assert bool(broker._is_invalid_price(value)) is invalid


def test_bad_bar_and_trigger_prices_never_execute(broker):
    for bad in (None, np.nan, pd.NA):
        assert broker.limit_order(bad, "buy", 100, 110, 90) is None
        assert broker.stop_order(bad, "sell", 100, 110, 90) is None
    assert broker.limit_order(100, "buy", 0, 110, 90) is None
    assert not broker._limit_fills_at_open(order(), None)


def test_execution_bucket_timestamps_and_bad_metadata(broker, monkeypatch):
    naive = NOW.tz_localize(None)
    matches = broker._execution_bar_matches_datetime
    for missing in ("not a date", pd.NaT):
        assert not matches(missing, NOW, "minute")
        assert broker._coerce_order_datetime(missing) is None
    assert matches(NOW, naive, "minute")
    assert matches(NOW, NOW + timedelta(minutes=4), "5 minute")
    assert not matches(NOW, NOW + timedelta(seconds=1), "invalid")
    assert broker._timestamps_same_order_date(NOW, naive, None)
    crypto = order(Asset("BTC", asset_type="crypto"))
    assert broker._timestamps_same_order_date(naive, naive, crypto)
    assert not broker._timestamps_same_order_date(NOW, NOW + timedelta(hours=10), crypto)
    monkeypatch.setattr(engine, "safe_tz_localize", Mock(side_effect=ValueError))
    assert matches(naive, NOW, "minute")
    assert broker._timestamps_same_date(naive, NOW)
    data = NS(_native_timestep_quantity="bad", _native_timestep_unit="minute")
    assert broker._execution_timestep_for_data_obj(data, "hour") == "hour"
    broker.data_source._timestep = "invalid"
    assert broker._requires_current_execution_bar(order(), "invalid", "CCXT")


@pytest.mark.parametrize(
    "tif, age, after_open, expected",
    [
        ("cls", 1, True, (None, True)),
        ("opg", 1, False, (None, True)),
        ("opg", 0, True, (None, True)),
        ("opg", 0, False, (99, False)),
    ],
)
def test_auction_rejects_past_bars_and_missed_open(broker, tif, age, after_open, expected):
    o = order(time_in_force=tif)
    if not after_open:
        o._date_created = NOW - DAY
    broker._trading_days = pd.DataFrame(
        {"market_open": [NOW - timedelta(minutes=30)]}, index=[NOW + timedelta(hours=6)]
    )
    broker.data_source.get_datetime.return_value = NOW.tz_localize(None)
    assert (
        broker._resolve_market_order_auction_fill(
            o, open_price=99, close_price=102, bar_dt=NOW - age * DAY, fill_timestep="day"
        )
        == expected
    )


def test_missing_calendar_and_clock_auction_fallbacks(broker):
    resolve = broker._resolve_market_order_auction_fill
    kwargs = dict(open_price=99, close_price=102, bar_dt=NOW, fill_timestep="minute")
    broker.get_time_to_close = Mock(side_effect=LookupError)
    assert resolve(order(time_in_force="cls"), **kwargs) == (102, False)
    assert resolve(order(time_in_force="opg"), **kwargs) == (99, False)
    assert not broker._order_time_in_force_elapsed(order())
    broker.data_source.get_datetime.return_value = None
    assert resolve(order(time_in_force="opg"), **kwargs) == (99, False)
    assert not broker._order_time_in_force_elapsed(order())
    assert not broker._order_time_in_force_elapsed(None)


def test_missing_data_expiry_and_immediate_orders(broker, strategy):
    strategy.log_message.side_effect = RuntimeError
    broker.cancel_order = Mock()
    broker.data_source.get_datetime.return_value = NOW.tz_localize(None)
    gtd = order(time_in_force="gtd")
    assert not broker._order_time_in_force_elapsed(gtd)
    gtd.good_till_date = NOW
    ioc, fok = order(time_in_force="ioc"), order(time_in_force="fok")
    for o in [gtd, ioc, order(time_in_force="gtc")]:
        assert broker._handle_unavailable_execution_data(o, "gap", strategy)
    assert broker._cancel_unfilled_immediate_time_in_force(fok, "gap", strategy)
    ioc.status = "canceled"
    assert broker._handle_unavailable_execution_data(ioc, "gap")
    assert not broker._handle_unavailable_execution_data(None, "gap")
    assert not broker._defer_market_order_with_unavailable_execution_data(None, "gap")
    assert not broker._cancel_unfilled_immediate_time_in_force(None, "gap")
    assert broker.cancel_order.call_args_list == [call(gtd), call(ioc), call(fok)]


def test_leg_expiry_protects_partially_filled_package(broker, strategy):
    leg, sibling, parent = order(), order(), order()
    leg._package_limit_managed_by_parent = True
    leg._date_created = NOW - DAY
    parent.child_orders = [leg, sibling]
    cancel = broker._cancel_package_if_leg_time_in_force_elapsed
    assert not cancel(leg)
    leg.parent_identifier = parent.identifier
    broker.get_tracked_order = Mock(side_effect=[None, parent, parent])
    assert not cancel(leg)
    sibling.status = "fill"
    assert not cancel(leg)
    parent.child_orders = [leg]
    strategy.log_message.side_effect = RuntimeError
    broker.cancel_order = Mock()
    assert cancel(leg, strategy)
    broker.cancel_order.assert_called_once_with(parent)
    assert "elapsed" in leg.error_message == parent.error_message


def test_daily_bar_open_is_unavailable_before_session(broker):
    assert broker._daily_stock_execution_state(order(), NOW) == "forming"
    broker._trading_days = pd.DataFrame(
        {"market_open": [NOW - DAY, NOW + timedelta(minutes=1)]}, index=[NOW - DAY, NOW + timedelta(hours=1)]
    )
    assert broker._daily_stock_execution_state(order(), NOW) == "unavailable"
    assert broker._quote_source_timestamp(NS(ask_time=NOW)) == NOW


def quote(bid=99, ask=101, **kwargs):
    return NS(bid=bid, ask=ask, quote_time=NOW, **kwargs)


def test_submit_audit_preserves_original_snapshots_and_serializes_safely(broker):
    broker._backtest_audit_enabled = True
    broker.get_quote = Mock(return_value=quote(snapshot=quote(98, 102)))
    broker.data_source.get_quote = Mock(return_value=quote(97, 103))
    o = order(option(), limit_price=3)
    assert broker._submit_order(o) is o
    audit = o._audit
    assert audit["submit.time"] == NOW.isoformat()
    assert audit["submit.asset.strike"] == 100
    for name in ("asset_quote", "underlying_quote"):
        assert audit[f"submit.{name}.bid"] == 99
        assert audit[f"submit.{name}.snapshot.ask"] == 102
        assert audit[f"submit.{name}.snapshot_only.ask"] == 103
    circular = {}
    circular["self"] = circular
    broker._audit_merge(o, {None: 1, "submit.time": "new", "bad": circular, "levels": [1, 2]})
    assert audit["submit.time"] == NOW.isoformat() and "None" not in audit
    assert audit["levels"] == "[1, 2]" and audit["bad"] == str(circular)
    fields = broker._audit_quote_fields("q", NS(bid=0, timestamp="raw", raw_data=circular))
    assert fields == {"q.timestamp": "raw", "q.raw_json": "<unserializable>"}
    assert broker._audit_quote_fields("q", None) == {}


def test_audit_quote_errors_are_isolated_from_order_flow(broker):
    broker._backtest_audit_enabled = True
    broker.get_quote = Mock(side_effect=RuntimeError("no feed"))
    o = order(option())
    fields = broker._audit_submit_fields(o)
    assert fields["submit.asset_quote_error"] == fields["submit.underlying_quote_error"] == "no feed"
    assert broker._audit_underlying_quote_fields(o)["underlying.quote_error"] == "no feed"
    broker.get_quote = Mock(return_value=quote())
    broker.data_source.get_quote = Mock(side_effect=TypeError)
    broker.data_source.get_datetime.side_effect = RuntimeError
    fields = broker._audit_submit_fields(o)
    assert "submit.time" not in fields
    assert fields["submit.underlying_quote.bid"] == 99
    assert "submit.underlying_quote.snapshot_only.bid" not in fields


@pytest.mark.parametrize("broken", [False, True])
def test_oco_audits_children_independently(broker, broken):
    broker._backtest_audit_enabled = True
    parent = order(side="sell", order_class=OC.OCO, limit_price=110, stop_price=90)
    broker.get_quote = Mock(return_value=quote())
    if broken:
        broker._audit_submit_fields = Mock(side_effect=ValueError)
    broker._submit_order(parent)
    assert [c.args[0] for c in broker.stream.dispatch.call_args_list] == [
        broker.PLACEHOLDER_ORDER,
        broker.NEW_ORDER,
        broker.NEW_ORDER,
    ]
    for leg in parent.child_orders:
        assert leg.parent_identifier == parent.identifier
        if not broken:
            assert leg._audit["submit.asset_quote.bid"] == 99


@pytest.mark.parametrize(
    "side, kind, trigger, limit, expected",
    [
        ("buy", OT.LIMIT, None, 100, 100),
        ("sell", OT.LIMIT, None, 99, 99),
        ("sell", OT.LIMIT, None, 100, 100),
        ("sell", OT.LIMIT, None, 102, None),
        ("buy", OT.STOP, 100, None, 101),
        ("sell", OT.STOP, 100, None, 99),
        ("sell", OT.STOP, 98, None, None),
        ("sell", OT.STOP, None, None, None),
        ("buy", OT.STOP_LIMIT, 100, 102, 101),
        ("buy", OT.STOP_LIMIT, 100, 100, 100),
        ("buy", OT.STOP_LIMIT, 102, 105, None),
        ("buy", OT.STOP_LIMIT, 100, 98, None),
        ("sell", OT.STOP_LIMIT, 100, 98, 99),
        ("sell", OT.STOP_LIMIT, 100, 100, 100),
        ("sell", OT.STOP_LIMIT, 100, 102, None),
        ("sell", OT.STOP_LIMIT, 98, 95, None),
        ("sell", OT.STOP_LIMIT, 100, None, None),
        ("sell", OT.STOP_LIMIT, 0, 98, None),
        ("sell", OT.STOP_LIMIT, 100, np.nan, None),
    ],
)
def test_quote_fallback_triggers_and_price_improvement(broker, strategy, side, kind, trigger, limit, expected):
    broker._backtest_audit_enabled = True
    broker.get_quote = Mock(return_value=quote())
    o = order(side=side)
    o.order_type, o.stop_price, o.limit_price = kind, trigger, limit
    strategy.max_spread_pct = 0.05
    assert broker._try_fill_with_quote(o, strategy) == expected
    if expected is not None:
        assert o._audit["fill.price"] == expected
        assert o._audit["fill.crossed"] == (expected != 100)
    if kind == OT.STOP_LIMIT and trigger == 100 and limit in (98, 102):
        assert o.price_triggered


def test_triggered_stop_limit_rests_and_respects_passive_spread(broker, strategy):
    broker.get_quote = Mock(side_effect=[quote(), quote(97, 100), quote(97, 98)])
    o = order(stop_price=100, stop_limit_price=98, order_type=OT.STOP_LIMIT)
    strategy.max_spread_buy_pct = "bad"
    strategy.parameters["max_spread_pct"] = 0.01
    assert broker._try_fill_with_quote(o, strategy) is None
    assert o.price_triggered
    assert broker._try_fill_with_quote(o, strategy) is None
    assert "spread" in strategy.log_message.call_args.args[0]
    assert broker._try_fill_with_quote(o, strategy) == 98
    strategy.parameters["max_spread_pct"] = None
    assert broker._get_spread_limit(strategy, "max_spread_pct") is None


def test_quote_guards_and_daily_option_snapshot(broker, strategy):
    broker.get_quote = Mock(return_value=None)
    assert broker._try_fill_with_quote(order(), strategy, 1, 2, 1) is None
    assert broker._try_fill_with_quote(order(smart_limit=SmartLimitConfig()), strategy) is None
    assert broker._try_fill_with_quote(order(), strategy) is None
    broker.data_source._timestep = "day"
    broker._is_thetadata_source = lambda: True
    broker.data_source.get_quote = Mock(return_value=quote(1, 2))
    o = order(option(), limit_price=3)
    assert broker._try_fill_with_quote(o, strategy) == 2
    broker.data_source.get_quote.assert_called_once_with(o.asset, quote=USD, exchange=None, snapshot_only=True)


def test_trailing_quote_needs_valid_reference_and_updated_stop(broker, strategy):
    o = order(trail_price=3)
    broker.get_quote = Mock(side_effect=[quote(None, 100), quote(), quote()])
    o.update_trail_stop_price = Mock(side_effect=[ValueError, None])
    for _ in range(3):
        assert broker._try_fill_with_quote(o, strategy) is None
    assert o.update_trail_stop_price.call_count == 2


def test_linked_exit_stop_limit_and_trailing_precedence(broker):
    target = order(side="sell", limit_price=110)
    stop = order(side="sell", order_type=OT.STOP_LIMIT, stop_price=95, stop_limit_price=94)
    target.dependent_order, stop.dependent_order = stop, target
    check = broker._linked_exit_fill_price
    assert check(target, 100, 112, 90, want_limit=True) is None
    assert check(stop, 100, 112, 90, want_limit=True) == 110
    assert check(target, 100, 112, 96, want_limit=False) is None
    assert check(target, 100, 112, 90, want_limit=False) == 95
    stop.price_triggered = True
    assert check(target, 100, 112, 90, want_limit=False) == 100
    stop.order_type = OT.TRAIL
    stop._trail_stop_price = 97
    assert check(target, 100, 112, 90, want_limit=False) == 97
    stop.order_type = OT.MARKET
    assert check(target, 100, 112, 90, want_limit=False) is None


def spread_order():
    parent = order(side="sell", smart_limit=SmartLimitConfig())
    parent.order_class = OC.MULTILEG
    parent.child_orders = [order(option(), side="sell"), order(option(strike=105))]
    return parent


def test_credit_spread_prices_and_leg_audit(broker, strategy):
    broker._backtest_audit_enabled = True
    broker._execute_filled_order = Mock()
    spread = spread_order()
    strategy.sell_trading_slippages = [NS(amount=0.01), "0.01", "bad"]
    broker.get_quote = Mock(
        side_effect=lambda a, **kw: quote() if a == STOCK else quote(4, 4.2) if a.strike == 100 else quote(1, 1.2)
    )
    net, cancel = broker._smart_limit_backtest_price(spread, strategy, None, None, None)
    assert net == pytest.approx(2.98) and not cancel
    assert spread._audit["fill.model"] == "smart_limit_net"
    assert broker._fill_multileg_smart_limit_children(spread, strategy, net)
    prices = [c.kwargs["price"] for c in broker._execute_filled_order.call_args_list]
    assert prices == pytest.approx([4.09, 1.11])
    for leg in spread.child_orders:
        assert leg._audit["parent.net_fill_price"] == net
        assert leg._audit["underlying_quote.bid"] == 99


def test_smart_limit_timeout_and_missing_quotes(broker, strategy, monkeypatch):
    broker._backtest_audit_enabled = True
    broker.get_quote = Mock(side_effect=LookupError)
    broker._execute_filled_order = Mock()
    compute = broker._smart_limit_backtest_price
    assert compute(order(), strategy, 3, 4, 2) == (None, False)
    assert broker._get_strategy_slippage_amount(None, order()) == 0
    assert not broker._fill_multileg_smart_limit_children(order(), strategy, 3)
    spread = spread_order()
    for o in (spread, order(smart_limit=SmartLimitConfig())):
        assert compute(o, strategy, 3, 4, 2) == (3, False)
        assert o._audit["fill.model"] == "smart_limit_missing_quote"
    assert not broker._fill_multileg_smart_limit_children(spread, strategy, 3)
    broker._execute_filled_order.assert_not_called()
    spread._smart_limit_state = {"created_at": 1.0}
    monkeypatch.setattr(engine, "time", NS(monotonic=lambda: 9000))
    assert compute(spread, strategy, 3, 4, 2) == (None, True)


def bars(dt=NOW, **prices):
    return NS(df=pd.DataFrame([prices], index=[dt]), empty=False)


def test_multileg_daily_open_refreshes_stale_bar_before_execution(broker, strategy):
    broker._backtest_audit_enabled = True
    broker._execute_filled_order = Mock()
    broker.get_quote = Mock(return_value=quote())
    broker.data_source._timestep = "day"
    broker.data_source.get_historical_prices = Mock(side_effect=[bars(NOW - DAY, open=200), bars(open=4), bars(open=1)])
    spread = spread_order()
    assert broker._fill_multileg_children_at_market_open(spread, strategy)
    assert [c.kwargs["timeshift"] for c in broker.data_source.get_historical_prices.call_args_list] == [0, -1, 0]
    assert [leg._audit["bar.open"] for leg in spread.child_orders] == [4, 1]


def test_multileg_missing_second_price_cannot_leave_partial_fill(broker, strategy):
    broker.data_source.get_historical_prices = Mock(side_effect=[NS(df={"open": [3]}), LookupError, bars(close=5)])
    broker._execute_filled_order = Mock()
    parent = order()
    assert not broker._fill_multileg_children_at_market_open(parent, strategy)
    parent.child_orders = [order(), order(Asset("ABC"))]
    assert not broker._fill_multileg_children_at_market_open(parent, strategy)
    assert not broker._fill_multileg_children_at_market_open(parent, strategy)
    broker._execute_filled_order.assert_not_called()


@pytest.fixture
def execution(broker):
    """Record completed fills synchronously, without a stream worker."""

    def record(order, price, filled_quantity, strategy):
        order.add_transaction(price, filled_quantity)
        order.status = Order.OrderStatus.FILLED

    broker._execute_filled_order = Mock(side_effect=record)
    broker._backtest_audit_enabled = True
    broker.get_quote = Mock(return_value=None)
    broker.data_source.get_historical_prices = Mock(return_value=None)
    return broker


def frame(*timestamps):
    return NS(
        df=pd.DataFrame(
            dict(open=np.arange(len(timestamps)) + 100.0, high=112.0, low=90.0, close=103.0, volume=50),
            index=timestamps,
        ),
        empty=False,
    )


@pytest.mark.parametrize("hybrid", [False, True])
def test_prefetch_cleanup_and_failure_do_not_interrupt_orders(execution, strategy, hybrid, monkeypatch):
    import asyncio

    b = execution
    prefetch = Mock()
    if hybrid:
        b.hybrid_prefetcher = prefetch
        loop = Mock()
        loop.is_running.return_value = False
        monkeypatch.setattr(asyncio, "get_event_loop", lambda: loop)
    else:
        b.prefetcher = prefetch
    b._last_cache_clear = NOW - 2 * DAY
    b.get_quote.return_value = quote()
    skipped = order()
    skipped.dependent_order_filled = True
    oco = order(order_class=OC.OCO, limit_price=110, stop_price=90)
    assert b._flatten_order(oco) == oco.child_orders
    foreign = order(Asset("EUR", asset_type="forex"))
    b._process_pending_orders_list(strategy, [skipped, oco, foreign])
    assert b._last_cache_clear == NOW
    if hybrid:
        prefetch.cleanup.assert_called_once_with(max_age_hours=48)
        loop.run_until_complete.assert_called_once_with(prefetch.prefetch_parallel.return_value)
        prefetch.record_access.side_effect = RuntimeError
    else:
        prefetch.clear_old_cache.assert_called_once_with(NOW, max_age_days=3)
        prefetch.schedule_prefetch.side_effect = RuntimeError
    second = order(side="sell")
    b._process_pending_orders_list(strategy, [second])
    assert b._execute_filled_order.call_count == 2
    assert foreign._audit["fill.price"] == 101
    assert second._audit["fill.price"] == 99


class ThetaDataBacktestingPandas(NS):
    """Named for the broker's provider-specific snapshot dispatch."""


@pytest.mark.parametrize("snapshot", [quote(99, 101), TypeError(), LookupError()])
def test_option_snapshot_fills_only_with_usable_bid_and_ask(execution, strategy, snapshot):
    b = execution
    b.data_source = ThetaDataBacktestingPandas(**vars(b.data_source), get_quote=Mock(side_effect=[snapshot]))
    b.get_quote.return_value = quote(0, np.nan)
    o = order(option(), side="sell", limit_price=100)
    strategy.max_spread_sell_pct = 0.03
    b._process_pending_orders_list(strategy, [o])
    b.data_source.get_quote.assert_called_once_with(o.asset, quote=USD, snapshot_only=True)
    if isinstance(snapshot, Exception):
        b._execute_filled_order.assert_not_called()
        assert o.is_active()
    else:
        assert o._audit["asset_quote.snapshot_only_used"]
        assert o._audit["fill.price"] == 100 and o._audit["spread.pct"] == 0.02


def test_wide_spread_ioc_cancels_without_reading_bar(execution, strategy):
    strategy.max_spread_pct = 0.01
    execution.get_quote.return_value = quote()
    o = order(limit_price=100, time_in_force="ioc")
    execution._process_pending_orders_list(strategy, [o])
    execution.data_source.get_historical_prices.assert_not_called()
    execution._execute_filled_order.assert_not_called()
    assert execution.stream.dispatch.call_args.args == (execution.CANCELED_ORDER,)


@pytest.mark.parametrize("side, limit, expected", [("buy", None, 101), ("buy", 102, 101), ("sell", 98, 99)])
def test_quote_becoming_available_on_second_read(execution, strategy, side, limit, expected):
    execution.get_quote.side_effect = [None, quote()]
    o = order(side=side, limit_price=limit)
    execution._process_pending_orders_list(strategy, [o])
    assert o.get_fill_price() == expected
    assert o._audit["fill.price"] == expected
    execution.data_source.get_historical_prices.assert_not_called()


def test_no_bar_stop_and_smart_quotes_and_timeout(execution, strategy):
    stop = order(stop_price=100)
    smart = order(smart_limit=SmartLimitConfig())
    expired = order(smart_limit=SmartLimitConfig(), time_in_force="gtc")
    expired._date_created = NOW - DAY
    execution.get_quote.return_value = quote()
    execution._process_pending_orders_list(strategy, [stop, smart, expired])
    assert stop.get_fill_price() == 101 and smart.get_fill_price() == 100
    assert expired._smart_limit_state["timed_out_warned"]
    execution.stream.dispatch.assert_called_once_with(execution.CANCELED_ORDER, wait_until_complete=True, order=expired)


@pytest.mark.parametrize(
    "source, missing",
    [
        ("PANDAS", False),
        ("PANDAS", True),
        ("ALPACA", False),
        ("ALPACA", True),
    ],
)
def test_pending_spread_parent_summarizes_executed_legs(execution, strategy, source, missing):
    b = execution
    b.data_source.SOURCE = source
    parent = spread_order()
    if not missing:
        b.get_quote.side_effect = lambda asset, **kw: (
            quote(4, 4.2) if asset == parent.child_orders[0].asset else quote(1, 1.2)
        )
    b.data_source.get_historical_prices.side_effect = lambda asset, **kw: bars(
        open=4 if asset == parent.child_orders[0].asset else 1, high=5, low=1, close=2, volume=10
    )
    b._process_pending_orders_list(strategy, [parent])
    assert all(leg.is_filled() for leg in parent.child_orders)
    assert parent._audit["fill.model"] == "smart_limit_parent"
    assert parent._audit["fill.price"] == -3
    assert b.stream.dispatch.call_args.kwargs["price"] == -3
    assert b._execute_filled_order.call_count == 2
    parent.smart_limit = None
    b._process_pending_orders_list(strategy, [parent])
    assert parent._audit["fill.model"] == "multileg_parent_placeholder"


def test_array_cache_reuses_same_frame_for_triggered_stop_limit(execution, strategy):
    b = execution
    b._exec_ohlcv_cache = dict.fromkeys(range(513))
    b.data_source.get_historical_prices.return_value = frame(
        *pd.date_range(NOW - timedelta(minutes=3), periods=6, freq="min")
    )
    pending = order(stop_price=120, stop_limit_price=104, order_type=OT.STOP_LIMIT)
    pending.price_triggered = True
    b.get_quote.side_effect = LookupError
    b._process_pending_orders_list(strategy, [pending, order()])
    assert len(b._exec_ohlcv_cache) == 1
    assert [c.kwargs["price"] for c in b._execute_filled_order.call_args_list] == [103, 103]
    assert pending._audit["bar.datetime"] == NOW.isoformat()


@pytest.mark.parametrize(
    "offsets, expected",
    [
        ([10], None),
        ([11, 10], None),
        ([1, -1], 100),
        ([-1, -2, 0], 102),
        ([-3000, -3001], None),
    ],
)
def test_nonmonotone_and_out_of_range_frames(execution, strategy, offsets, expected):
    execution.is_market_open = Mock(return_value=True)
    execution.data_source.get_historical_prices.return_value = frame(*(NOW + timedelta(minutes=n) for n in offsets))
    execution.get_quote.side_effect = LookupError
    orders = [order(), order(limit_price=120)]
    execution._process_pending_orders_list(strategy, orders)
    if expected is None:
        execution._execute_filled_order.assert_not_called()
        assert all(o.is_active() for o in orders)
    else:
        assert [o.get_fill_price() for o in orders] == [expected, expected]


@pytest.mark.parametrize("stop_kind", [OT.STOP, OT.STOP_LIMIT, OT.TRAIL])
def test_marketable_target_at_open_preempts_later_stop(execution, strategy, stop_kind):
    execution.data_source.get_historical_prices.return_value = frame(NOW)
    target = order(side="sell", limit_price=99)
    stop = order(side="sell", stop_price=95)
    stop.order_type = stop_kind
    stop.limit_price = 94
    stop.trail_price = 5
    stop._trail_stop_price = 95
    stop.dependent_order, target.dependent_order = target, stop
    execution._process_pending_orders_list(strategy, [stop, target])
    assert stop.is_active() and not stop.price_triggered
    assert target.get_fill_price() == 100


@pytest.mark.parametrize(
    "source, timestep, offset, expected",
    [
        ("DATABENTO_POLARS", "minute", 0, 100),
        ("PANDAS", "minute", 0, 100),
        ("PANDAS", "day", -1, 101),
        ("PANDAS", "day", 0, 100),
    ],
)
def test_polars_execution_frame_selection(execution, strategy, source, timestep, offset, expected):
    import polars as pl

    def polars_bar(dt, opening):
        return NS(
            empty=False,
            df=pl.DataFrame(
                {
                    "datetime": [dt.to_pydatetime()],
                    "open": [opening],
                    "high": [105],
                    "low": [95],
                    "close": [101],
                    "volume": [10],
                }
            ),
        )

    execution.data_source.SOURCE = source
    execution.data_source._timestep = timestep
    execution.data_source.get_historical_prices.side_effect = [
        polars_bar(NOW + DAY * offset, 100),
        polars_bar(NOW, 101),
    ]
    o = order()
    execution._process_pending_orders_list(strategy, [o])
    assert o.get_fill_price() == expected


def test_unknown_execution_type_is_rejected(execution, strategy):
    execution.data_source.get_historical_prices.return_value = frame(NOW)
    o = order()
    o.order_type = "unsupported"
    with pytest.raises(ValueError, match="not implemented"):
        execution._process_pending_orders_list(strategy, [o])
    execution._execute_filled_order.assert_not_called()


def test_dividend_entitlement_and_split_cancel_carried_orders_once(broker, strategy):
    from threading import RLock

    from lumibot.strategies._strategy import _Strategy

    strategy.broker = broker
    strategy.is_backtesting = True
    strategy._executor = NS(lock=RLock())
    strategy._quote_asset = USD
    strategy.logger = Mock()
    strategy.get_datetime = broker.data_source.get_datetime
    cash = Position("test", USD, 100)
    holding = Position("test", STOCK, 8, avg_fill_price=90)
    broker._filled_positions.append(holding)
    broker._filled_positions.append(cash)
    strategy._get_cash_position = lambda: cash
    strategy._set_cash_position.side_effect = lambda amount: setattr(cash, "quantity", amount)
    strategy.get_yesterday_dividends = Mock(return_value={STOCK: 0.25})
    strategy._record_backtest_cash_event = _Strategy._record_backtest_cash_event.__get__(strategy)
    broker.record_cash_event = Mock(wraps=broker.record_cash_event)
    for _ in range(2):
        assert _Strategy._update_cash_with_dividends(strategy) == 102
    broker.record_cash_event.assert_called_once()
    event = broker.record_cash_event.call_args.args[0]
    assert event.amount == 2 and event.event_type == "dividend"
    assert not event.is_external_cash_flow
    carried, fresh = order(limit_price=80), order(limit_price=40)
    carried._date_created = NOW - DAY
    broker._new_orders.append(carried)
    broker._new_orders.append(fresh)
    broker.data_source.get_yesterday_stock_splits = Mock(return_value={STOCK: 2})
    assert _Strategy._update_positions_with_splits(strategy) == 1
    assert _Strategy._update_positions_with_splits(strategy) == 0
    assert holding.quantity == 16 and holding.avg_fill_price == 45
    assert cash.quantity == 102
    broker.stream.dispatch.assert_called_once_with(broker.CANCELED_ORDER, wait_until_complete=True, order=carried)


def test_future_margin_release_and_fifo_reversal(broker, strategy):
    asset = Asset("ES2025", "future", multiplier=50, expiration=NOW.date())
    strategy.cash = 30000
    strategy._set_cash_position.side_effect = lambda value: setattr(strategy, "cash", value)
    margin = engine.get_futures_margin_requirement(Asset("ES", "future", expiration=NOW.date()))
    broker._process_futures_fill(strategy, order(asset), 5000, 1)
    assert strategy.cash == 30000 - margin
    broker._process_futures_fill(strategy, order(asset, "sell"), 5002, 2)
    assert strategy.cash == 30100 - margin
    broker._process_futures_fill(strategy, order(asset), 5001, 1)
    assert strategy.cash == 30150 and not broker._futures_lot_ledgers
    assert broker._realize_futures_pnl([], 1, 5000, 50) == 0
    broker._process_crypto_quote(order(asset), 1, 5000)
    assert not broker._filled_positions


def test_expired_future_cancels_even_when_strategy_logging_fails(broker, strategy):
    strategy.log_message.side_effect = RuntimeError
    broker.data_source.get_datetime.return_value = NOW.tz_localize(None)
    expired = order(Asset("ES", "future", expiration=(NOW - DAY).date()))
    expired.asset.expiration = NOW - DAY
    assert broker._cancel_order_on_expired_contract(expired, "no quote", strategy)
    assert not broker._cancel_order_on_expired_contract(order(Asset("ES", "future")), "no quote")
    broker.stream.dispatch.assert_called_once_with(broker.CANCELED_ORDER, wait_until_complete=True, order=expired)


def test_crypto_usd_fill_debits_cash_once_including_fee(broker, strategy):
    strategy.cash = 1000
    broker.data_source.calculate_backtest_trade_cost = Mock(return_value=0.5)
    o = order(Asset("BTC", "crypto"))
    broker._execute_filled_order(o, 200, 1, strategy)
    broker._process_crypto_quote(o, 1, 200)
    strategy._set_cash_position.assert_called_once_with(799.5)
    assert not broker._filled_positions


def test_prediction_price_bounds_and_collateral_precede_cash_changes(broker, strategy):
    yes = Asset("EVENT", "prediction_contract", outcome="yes")
    no = Asset("EVENT", "prediction_contract", outcome="no")
    broker.data_source.get_prediction_contract_opposite = lambda asset: no if asset == yes else yes
    strategy.cash = 0
    o = order(yes, "sell")
    for price, message in [(1.01, "between 0 and 1"), (0.75, "Insufficient cash collateral")]:
        with pytest.raises(ValueError, match=message):
            broker._execute_filled_order(o, price, 1, strategy)
    strategy._set_cash_position.assert_not_called()
    broker.stream.dispatch.assert_not_called()
    broker._process_crypto_quote(o, 1, 0.75)
    assert not broker._filled_positions
    # A sale beyond the held YES quantity increases the complementary NO position.
    broker._filled_positions.append(Position("test", yes, -1))
    other = Position("test", no, 2, avg_fill_price=0.4)
    broker._filled_positions.append(other)
    result = broker._normalize_prediction_net_position(o, 0.75, None)
    assert result.quantity == 0
    assert other.quantity == 3 and other.avg_fill_price == pytest.approx(0.35)


def test_prediction_settlement_reaches_broker_when_no_orders_are_pending(broker, strategy):
    from lumibot.backtesting.kalshi_backtesting import KalshiBacktesting

    source = broker.data_source
    source.quote_asset = USD
    source._market_metadata = {"EVENT": {"settlement_ts": NOW, "result": "no"}}
    source.process_backtest_lifecycle = KalshiBacktesting.process_backtest_lifecycle.__get__(source)
    strategy.cash = 20
    strategy._record_backtest_cash_event = Mock()
    no = Asset("EVENT", "prediction_contract", outcome="no")
    broker._filled_positions.append(Position("test", no, 4))
    broker._process_trade_event = Mock()
    broker.process_pending_orders(strategy)
    strategy._set_cash_position.assert_called_once_with(24)
    assert strategy._record_backtest_cash_event.call_args.kwargs["amount"] == 4
    assert broker._process_trade_event.call_args.args[1] == broker.CASH_SETTLED
    assert broker._process_trade_event.call_args.kwargs["price"] == 1


def test_underfunded_perpetual_is_rejected_before_committing_lots(broker, strategy):
    from lumibot.entities import ContractSpec

    asset = Asset("BTC/USD:USD", "crypto_future", leverage=2, contract_spec=ContractSpec("BTC", "USD", "USD", 1))
    strategy.cash = 49
    broker._process_trade_event = Mock()
    o = order(asset)
    broker._execute_filled_order(o, 100, 1, strategy)
    assert broker._process_trade_event.call_args.args == (o, broker.ERROR_ORDER)
    assert "Insufficient USD collateral" in str(broker._process_trade_event.call_args.kwargs["error"])
    assert not broker._perpetuals.lots
    strategy._set_cash_position.assert_not_called()
    broker.stream.dispatch.assert_not_called()


@pytest.mark.parametrize("route", ["provider", "fast", "quote", "limit", "retry", "stop", "smart"])
def test_liquidation_beats_insolvent_exit_before_new_exposure(execution, strategy, route):
    b = execution
    asset = Asset("BTC/USD:USD", "crypto_future")
    params = {
        "limit": {"limit_price": 95},
        "stop": {"stop_price": 100},
        "smart": {"smart_limit": SmartLimitConfig()},
    }.get(route, {})
    closing = order(asset, "sell", **params)
    entering = order()
    b._new_orders.append(entering)
    b._new_orders.append(closing)
    account = b._perpetuals
    key = account.key(strategy, closing)
    account.lots[key] = [{"quantity": Decimal(1)}]
    account._pending_liquidation_times[strategy.name] = [NOW]
    account.process_events = Mock()
    account._breaching_positions = Mock(return_value=([(key,)], {}))
    account.is_solvent_at_price = Mock(return_value=False)
    events = []
    account.process_liquidations = Mock(side_effect=lambda *a, **kw: events.append("liquidation"))
    b._execute_filled_order.side_effect = lambda order, price, filled_quantity, strategy: events.append(order)
    b.get_quote.return_value = quote()
    if route == "provider":
        b.data_source.get_backtest_fill_price = lambda o: 99
    elif route == "fast":
        b._backtest_audit_enabled = False
        b._fast_get_bid_ask_for_fill = Mock(return_value=(99, 101))
    elif route == "retry":
        b.get_quote.side_effect = [None, quote(), quote()]
    b.process_pending_orders(strategy)
    assert events == ["liquidation", entering]
    account.process_liquidations.assert_called_once_with(strategy, canceled_on_liquidation=[closing])
    assert not b._defer_perpetual_liquidation and b._yielded_to_liquidation is None


def test_reference_history_reduces_lookback_and_excludes_padding_and_future(broker):
    naive = NOW.tz_localize(None)
    df = pd.DataFrame(
        {"close": [10, 20, 30, 40], "bar_is_observed": [True, False, np.nan, True]},
        index=pd.date_range(end=naive + DAY, periods=4),
    )
    fetch = Mock(side_effect=[ValueError("only 4 available"), ValueError("only unknown available"), NS(df=df)])
    broker.data_source.get_historical_prices = fetch
    args = (STOCK, USD, 2, "day", naive - 3 * DAY)
    result = broker._read_underlying_reference_bars(*args)
    assert result.close.tolist() == [10, 30]
    assert result.index[-1] == NOW
    assert broker._read_underlying_reference_bars(*args) is result
    assert [c.kwargs["length"] for c in fetch.call_args_list] == [9, 5, 3]
    assert df.index.tz is None


def test_reference_history_negative_cache_expires_on_clock_change(broker):
    broker.data_source.get_datetime.return_value = NOW.tz_localize(None)
    fetch = Mock(side_effect=[ValueError("no data"), RuntimeError, bars(close=100)])
    broker.data_source.get_historical_prices = fetch
    args = (STOCK, USD, 1, "minute", NOW - DAY)
    assert broker._read_underlying_reference_bars(*args) is None
    assert broker._read_underlying_reference_bars(*args) is None
    assert fetch.call_count == 1
    broker.data_source.get_datetime.return_value += timedelta(minutes=1)
    assert broker._read_underlying_reference_bars(*args) is None
    assert broker._read_underlying_reference_bars(STOCK, USD, 1, "minute").close.tolist() == [100]


def test_vector_timestamp_matching_agrees_with_scalar_for_naive_bars(broker):
    naive = NOW.tz_localize(None)
    index = pd.date_range(naive, periods=3, freq="30s")
    assert not broker._bars_match_now([]).size
    for now in [NOW, naive]:
        broker.data_source.get_datetime.return_value = now
        assert broker._bars_match_now(index).tolist() == [broker._bar_matches_now(ts) for ts in index]
    assert broker._current_broker_datetime_ns() is None
    assert broker._bars_match_now(index).tolist() == [True, True, False]


def columns(**series):
    return {name: NS(dataline=np.array(data)) for name, data in series.items()}


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_trail_follows_only_preceding_observed_bars(broker, side):
    o = order(side=side, trail_percent=0.05)
    lines = columns(open=[100, 100, 100], high=[101, 120, 106], low=[99, 75, 94], bar_is_observed=[1, 0, 1])
    work = []
    assert broker._between_run_first_fill_bar(o, lines, 0, 3, False, work) == 2
    assert work[0][2].tolist() == [True, False, True]
    assert o.get_current_trail_stop_price() is None
    o.trail_percent = None
    assert broker._between_run_first_fill_bar(o, lines, 0, 3, False, []) is None


def test_between_run_search_skips_incomplete_orders_and_padded_quotes(broker):
    lines = columns(open=[100, 100], high=[101, 101], low=[99, 99], bid=[97, 97], ask=[98, 98])

    def first(o):
        return broker._between_run_first_fill_bar(o, lines, 0, 2, False, [])

    o = order(limit_price=98)
    assert first(o) == 0
    lines.update(columns(bar_is_observed=[0, 1]))
    assert first(o) == 1
    o.limit_price = None
    assert first(o) is None
    o.order_type = OT.STOP
    assert first(o) is None
    assert first(order()) is None
    o._package_limit_managed_by_parent = True
    assert not broker._between_run_order_is_checked(o)
    o.status = "canceled"
    assert not broker._between_run_order_is_checked(o)
    lines.update(columns(low=["bad", "value"]))
    assert first(order(limit_price=98)) is None


def test_between_run_series_cache_handles_unavailable_data(broker):
    source = broker.data_source
    source.find_asset_in_data_store = Mock(side_effect=[LookupError, "key"])
    source._data_store = {"key": NS(timestep="minute", datalines={})}
    broker._between_run_series_keys = dict.fromkeys(range(4097))
    assert broker._between_run_bar_arrays(order()) is None
    assert len(broker._between_run_series_keys) == 1
    assert broker._between_run_bar_arrays(order()) is None
    source._timestep = "day"
    assert broker._between_run_bar_arrays(order()) is None
    assert source.find_asset_in_data_store.call_count == 2


def test_clock_skips_closed_market_and_bounds_both_sources(broker, strategy):
    source = broker.data_source
    source._update_datetime = Mock(side_effect=lambda dt, **kwargs: setattr(source.get_datetime, "return_value", dt))
    broker.option_source = NS(_update_datetime=Mock())
    broker._check_resting_orders_between_runs = True
    broker._new_orders.append(order(limit_price=99))
    broker._next_between_run_event = Mock(side_effect=[NOW + timedelta(minutes=1), NOW + timedelta(minutes=2), None])
    broker.is_market_open = Mock(side_effect=[False, True])
    broker.process_pending_orders = Mock()
    broker._advance_checking_resting_orders(3 * DAY, strategy)
    broker.process_pending_orders.assert_called_once_with(strategy=strategy)
    assert broker.datetime == source.datetime_end
    assert broker.option_source._update_datetime.call_args.args == (source.datetime_end,)
    broker._advance_checking_resting_orders(0, strategy)
    assert broker.option_source._update_datetime.call_count == 3


class InteractiveBrokersRESTBacktesting(NS):
    """Exercise the named provider's local data-store path without a connection."""


def test_fast_crypto_at_midnight_uses_daily_series_and_validates_index(broker):
    now = NOW.normalize()
    btc = Asset("BTC", "crypto")
    source = InteractiveBrokersRESTBacktesting(**vars(broker.data_source))
    broker.data_source = source
    data = NS(
        datalines=columns(bid=[98.987], ask=[99.999]),
        datetime_start=None,
        datetime_end=(now + DAY).tz_localize(None),
        get_iter_count=Mock(side_effect=[-1, 0, 1, 0]),
        _timestamp_for_iter_count=Mock(side_effect=[LookupError, now, now]),
        _intraday_state_at=lambda *_: "closed",
    )
    source._data_store = {(btc, USD, "day", "AUTO"): data}
    get = broker._fast_get_bid_ask_for_fill
    source.get_datetime.return_value = None
    assert get(btc, USD) == (None, None)
    source.get_datetime.return_value = now
    assert get(btc, USD) == (None, None)
    data.datetime_start = "bad"
    assert get(btc, USD) == (None, None)
    data.datetime_start = now.tz_localize(None)
    for _ in range(3):
        assert get(btc, USD) == (None, None)
    assert get(btc, USD) == (98.99, 100.0)


def test_native_fill_routing_filters_quotes_and_bad_metadata(broker):
    source = broker.data_source
    source._provider_spec_for_asset = Mock(side_effect=[LookupError, NS(provider="IBKR"), NS(provider="IBKR")])
    source.PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = True
    assert broker._resolve_provider_key_for_asset(None) is None
    assert broker._resolve_provider_key_for_asset(STOCK) is None
    assert not broker._should_use_native_day_stock_index_fill(None)
    assert broker._loaded_order_fill_timesteps(None) == []
    source._data_store = {(STOCK, Asset("EUR", "forex"), "minute"): NS(), (STOCK, USD, "day"): NS()}
    assert broker._loaded_order_fill_timesteps(NS(asset=None)) == []
    assert broker._resolve_order_fill_timestep(order(), "minute") == "day"
    source._data_store = {(STOCK, USD, "invalid"): NS()}
    assert broker._resolve_order_fill_timestep(order(), "invalid") == "invalid"
    source._data_store = {(STOCK, USD, "minute"): NS(timestep="invalid")}
    assert broker._loaded_order_fill_timesteps(order()) == ["minute"]


def test_synchronous_event_handlers_log_failures_and_continue(broker, monkeypatch):
    broker.stream = engine.CustomStream()
    broker._register_stream_events()
    broker._process_trade_event = Mock(side_effect=RuntimeError("handler failed"))
    log = Mock()
    monkeypatch.setattr(engine.logger, "error", log)
    o = order(option())
    for event in (
        broker.NEW_ORDER,
        broker.PLACEHOLDER_ORDER,
        broker.CANCELED_ORDER,
        broker.MODIFIED_ORDER,
        broker.FILLED_ORDER,
        broker.CASH_SETTLED,
        broker.EXERCISED,
        broker.ASSIGNED,
        broker.EXPIRED_OPTION,
    ):
        payload = {}
        if event == broker.MODIFIED_ORDER:
            payload = {"price": 2}
        elif event not in (broker.NEW_ORDER, broker.PLACEHOLDER_ORDER, broker.CANCELED_ORDER):
            payload = {"price": 2, "filled_quantity": 1}
        broker.stream.dispatch(event, wait_until_complete=True, order=o, **payload)
        assert broker._process_trade_event.call_args.args == (o, event)
        assert "handler failed" in log.call_args.args[0]
    assert log.call_count == 9
    broker._process_trade_event.side_effect = None
    broker.stream.dispatch(broker.NEW_ORDER, wait_until_complete=True, order=o)
    assert log.call_count == 9
    broker._process_trade_event.assert_called_with(o, broker.NEW_ORDER)
