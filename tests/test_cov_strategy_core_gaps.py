from __future__ import annotations

import datetime
import json
import logging
import threading
import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from lumibot.entities import Asset, Bars, Order, Position, Quote, SmartLimitConfig, SmartLimitPreset
from lumibot.strategies import strategy as strat_mod
from lumibot.strategies.strategy import Strategy


def _make_logger():
    logger = logging.getLogger(f"test_strat_cov_{id(object())}")
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    logger.propagate = False
    return logger


def _make_bare_strategy(is_backtesting=True):
    s = Strategy.__new__(Strategy)
    s._name = "CovStrat"
    s._is_backtesting = is_backtesting
    s._executor_instance = SimpleNamespace(lock=threading.RLock())
    s.logger = _make_logger()
    s._quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    s._benchmark_asset = Asset("SPY")
    s._initial_budget = 100000.0
    s._portfolio_value = 100000.0
    s._risk_free_rate = 0.04
    s._minutes_before_closing = 5
    s._minutes_before_opening = 60
    s._minutes_after_closing = 15
    s._sleeptime = "1M"
    s._analysis = {"cagr": 0.1}
    s.parameters = {}
    s._parameters = {}
    s.starting_positions = {}
    s._starting_positions = {}
    s._last_on_trading_iteration_datetime = datetime.datetime(2025, 1, 2, 15, 0)
    s._chart_markers_list = []
    s._chart_lines_list = []
    s._chart_ohlc_list = []
    s._logged_get_historical_prices_assets = set()
    s._last_price_cache = {}
    s._last_price_cache_dt = None
    s._positions_cache = {}
    s._backtest_data_observations = {}
    s._backtesting_start = datetime.datetime(2025, 1, 2)
    s._backtesting_end = datetime.datetime(2025, 1, 10)
    s._stats = pd.DataFrame(
        {
            "datetime": [pd.Timestamp("2025-01-02")],
            "portfolio_value": [100000.0],
            "cash": [100000.0],
        }
    )
    s._stats_list = []
    s._cash_position = Position("CovStrat", s._quote_asset, Decimal("100000"))

    ds = SimpleNamespace(
        SOURCE="PANDAS",
        auto_adjust=True,
        tzinfo=ZoneInfo("America/New_York"),
        get_datetime=MagicMock(return_value=datetime.datetime(2025, 1, 2, 15, 0, tzinfo=datetime.timezone.utc)),
        get_bars=MagicMock(return_value={"AAPL": "bars1"}),
        get_timestep=MagicMock(return_value="minute"),
        get_timestamp=MagicMock(return_value=1735828800.0),
        get_round_minute=MagicMock(return_value=datetime.datetime(2025, 1, 2, 10, 0)),
        get_last_minute=MagicMock(return_value=datetime.datetime(2025, 1, 2, 15, 59)),
        get_round_day=MagicMock(return_value=datetime.datetime(2025, 1, 2, 0, 0)),
        get_last_day=MagicMock(return_value=datetime.datetime(2025, 1, 31, 0, 0)),
        get_datetime_range=MagicMock(return_value=(datetime.datetime(2025, 1, 1), datetime.datetime(2025, 1, 2))),
        localize_datetime=MagicMock(side_effect=lambda dt: dt),
        to_default_timezone=MagicMock(side_effect=lambda dt: dt),
        load_pandas=MagicMock(),
        get_yesterday_dividend=MagicMock(return_value=0.5),
        get_yesterday_dividends=MagicMock(return_value={}),
        get_yesterday_stock_split=MagicMock(return_value=2.0),
        get_yesterday_stock_splits=MagicMock(return_value={}),
        get_historical_prices=MagicMock(return_value=None),
        record_runtime_milestone=MagicMock(),
        get_runtime_timings=MagicMock(return_value={"init": 0.1}),
    )
    s.broker = SimpleNamespace(
        name="alpaca",
        IS_BACKTESTING_BROKER=is_backtesting,
        market="NASDAQ",
        datetime=datetime.datetime(2025, 1, 2, 15, 0, tzinfo=datetime.timezone.utc),
        data_source=ds,
        option_source=None,
        _filled_positions=SimpleNamespace(get_list=MagicMock(return_value=[s._cash_position])),
        get_tracked_position=MagicMock(return_value=s._cash_position),
        get_tracked_positions=MagicMock(return_value=[s._cash_position]),
        get_tracked_assets=MagicMock(return_value=[Asset("AAPL")]),
        get_asset_potential_total=MagicMock(return_value=10.0),
        get_contract_details=MagicMock(return_value={"conid": 123}),
        get_tracked_order=MagicMock(return_value=None),
        get_tracked_orders=MagicMock(return_value=[]),
        get_active_tracked_orders=MagicMock(return_value=[]),
        export_trade_events_to_csv=MagicMock(),
        _trade_event_log_df=pd.DataFrame(),
        submit_order=MagicMock(side_effect=lambda o, **kw: o),
        submit_orders=MagicMock(side_effect=lambda os_, **kw: os_),
        cancel_order=MagicMock(),
        cancel_orders=MagicMock(return_value=[]),
        modify_order=MagicMock(),
        close_position=MagicMock(return_value=None),
        wait_for_order_registration=MagicMock(side_effect=lambda o: o),
        wait_for_orders_registration=MagicMock(side_effect=lambda os_: os_),
        get_quantity_for_notional=MagicMock(return_value=5.0),
        get_last_price=MagicMock(return_value=100.0),
        get_last_prices=MagicMock(side_effect=lambda assets, **kw: {a: 100.0 for a in assets}),
        _get_tick=MagicMock(return_value=101.0),
        get_chain=MagicMock(return_value={"Chains": {}}),
        get_expiration=MagicMock(return_value=["2025-01-17"]),
        get_multiplier=MagicMock(return_value=100),
        get_strikes=MagicMock(return_value=[100.0, 105.0]),
        _start_realtime_bars=MagicMock(),
        _get_realtime_bars=MagicMock(return_value=None),
        _cancel_realtime_bars=MagicMock(),
        sync_positions=MagicMock(),
        sleep=MagicMock(),
        process_pending_orders=MagicMock(),
        _update_datetime=MagicMock(),
        _drop_account_snapshot=MagicMock(),
    )
    return s


# ===========================================================================
# PART 1: lumibot/strategies/strategy.py gaps
# ===========================================================================

def test_strategy_module_level_helpers():
    # _data_source_serves_timestep_natively with uninspectable callable
    class BadSigCallable:
        __signature__ = "not-a-signature"

        def __call__(self, ts):
            return ts == "1M"

    ds = SimpleNamespace(supports_native_timestep=BadSigCallable())
    assert strat_mod._data_source_serves_timestep_natively(ds, "1M", include_after_hours=True) is True

    # _position_class & _trader_class (including fallback when Trader not in globals)
    assert strat_mod._position_class() is Position
    orig_trader = strat_mod.__dict__.pop("Trader", None)
    try:
        t_cls = strat_mod._trader_class()
        assert t_cls.__name__ == "Trader"
    finally:
        if orig_trader is not None:
            strat_mod.__dict__["Trader"] = orig_trader

    # __getattr__ lazy module attribute lookup
    orig_pos = strat_mod.__dict__.pop("Position", None)
    try:
        assert strat_mod.__getattr__("Position") is Position
    finally:
        if orig_pos is not None:
            strat_mod.__dict__["Position"] = orig_pos
    with pytest.raises(AttributeError):
        strat_mod.__getattr__("DefinitelyNotExportedXYZ")

    # _order_is_final exception path
    bad_order = SimpleNamespace(is_active=MagicMock(side_effect=RuntimeError("boom")))
    assert strat_mod._order_is_final(bad_order) is False


def test_strategy_properties_log_message_and_basic_accessors():
    s = _make_bare_strategy(is_backtesting=True)

    assert s.last_on_trading_iteration_datetime == datetime.datetime(2025, 1, 2, 15, 0)
    s.minutes_before_opening = 30
    assert s.minutes_before_opening == 30
    s.minutes_after_closing = 20
    assert s.minutes_after_closing == 20
    assert s.analysis == {"cagr": 0.1}

    # cash with Decimal quantity -> float
    s.update_broker_balances = MagicMock()
    s._get_cash_position = MagicMock(return_value=Position("CovStrat", s.quote_asset, Decimal("1234.5")))
    assert s.cash == pytest.approx(1234.5)
    assert s.unspent_money == pytest.approx(1234.5)

    # risk_free_rate with naive broker.datetime -> hits d0_naive + timedelta(hours=12)
    s._risk_free_rate = None
    s.broker.datetime = datetime.datetime(2025, 1, 2, 15, 0)  # naive
    with patch("lumibot.tools.yahoo_helper.YahooHelper.get_risk_free_rate", return_value=0.045):
        rfr = s.risk_free_rate
    assert rfr == pytest.approx(0.045)

    # log_message with broadcast=True and unsupported color
    s.send_discord_message = MagicMock()
    s.log_message("hello", color="chartreuse_not_real", broadcast=True)
    s.send_discord_message.assert_called_once_with("hello")

    # create_order infers SMART_LIMIT when smart_limit passed and order_type/type omitted
    cfg = SmartLimitConfig(preset=SmartLimitPreset.NORMAL)
    o = s.create_order(Asset("AAPL"), 1, "buy", smart_limit=cfg)
    assert o.order_type == Order.OrderType.SMART_LIMIT


def test_strategy_sleep_selling_order_markets_and_deprecated_wrappers():
    # 1. Backtesting sleep with non-floatable sleeptime + TypeError on process_pending_orders(strategy=self)
    s = _make_bare_strategy(is_backtesting=True)
    called_positional = []

    def pos_only(strat):
        called_positional.append(strat)

    s.broker.process_pending_orders = pos_only
    s._apply_pending_backtest_trade_events = MagicMock()
    s.sleep("not-a-float")
    assert len(called_positional) == 2

    # 2. Live sleep calls time.sleep and broker.sleep
    s_live = _make_bare_strategy(is_backtesting=False)
    with patch.object(strat_mod.time, "sleep") as mock_sleep:
        s_live.sleep(0.1)
    mock_sleep.assert_called_once_with(0.1)
    s_live.broker.sleep.assert_called_once_with(0.1)

    # 3. get_selling_order for non-quote asset AND quote asset
    pos_aapl = Position("CovStrat", Asset("AAPL"), Decimal("5"))
    sell_ord = s.get_selling_order(pos_aapl)
    assert sell_ord is not None and sell_ord.side == Order.OrderSide.SELL
    assert s.get_selling_order(Position("CovStrat", s.quote_asset, Decimal("100"))) is None

    # 4. set_market invalid market & broker is None
    with pytest.raises(ValueError, match="Valid market entries"):
        s.set_market("INVALID_MKT_XYZ")
    s_nobroker = _make_bare_strategy(is_backtesting=True)
    s_nobroker.broker = None
    with pytest.raises(ValueError, match="No broker is set"):
        s_nobroker.set_market("NASDAQ")

    # 5. await_market_to_open / await_market_to_close with 24/7 market -> None
    s.broker.market = "24/7"
    assert s.await_market_to_open() is None
    assert s.await_market_to_close() is None

    # 6. Deprecated wrappers & simple broker delegations
    s.get_position = MagicMock(return_value=pos_aapl)
    s.get_tracked_position("AAPL")
    s.get_position.assert_called_once_with("AAPL")

    s.get_positions = MagicMock(return_value=[pos_aapl])
    assert s.get_tracked_positions() == [pos_aapl]

    s.get_order = MagicMock(return_value="ord-1")
    assert s.get_tracked_order("id1") == "ord-1"

    s.get_orders = MagicMock(return_value=["ord-1"])
    assert s.get_tracked_orders() == ["ord-1"]

    assert s._get_contract_details("AAPL") == {"conid": 123}
    assert s.get_tracked_assets() == [Asset("AAPL")]
    assert s.get_asset_potential_total("AAPL") == 10.0
    assert s.get_historical_bot_stats().index.name == "datetime"
    assert s.wait_for_order_registration("o1") == "o1"
    assert s.wait_for_orders_registration(["o1"]) == ["o1"]
    assert s.get_quantity_for_notional(Asset("ES", asset_type=Asset.AssetType.FUTURE), 50000.0) == 5.0
    assert s.get_tick("AAPL") == 101.0


def test_strategy_positions_cash_adjustments_and_order_filters():
    s = _make_bare_strategy(is_backtesting=False)

    # get_position invalid asset type -> logs error & returns None
    assert s.get_position(12345) is None

    # get_position for CONT_FUTURE with TWO IB-style FUTURE positions (hits L1503 & L1523-L1525)
    fut_asset1 = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=datetime.date(2025, 3, 21))
    fut_asset2 = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=datetime.date(2025, 6, 20))
    fut_pos1 = Position("CovStrat", fut_asset1, Decimal("2"))
    fut_pos2 = Position("CovStrat", fut_asset2, Decimal("1"))
    s.broker.get_tracked_position = MagicMock(return_value=None)
    s.broker.get_tracked_positions = MagicMock(return_value=[fut_pos1, fut_pos2])
    s._refresh_live_positions = MagicMock()
    cont_fut = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    matched = s.get_position(cont_fut)
    assert matched in (fut_pos1, fut_pos2)

    # deposit_cash / withdraw_cash invalid amounts
    for bad in ("abc", None, -10, 0, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="finite positive number"):
            s.deposit_cash(bad)
        with pytest.raises(ValueError, match="finite positive number"):
            s.withdraw_cash(bad)

    # _refresh_account_before_order_action: drops snapshot, clears _positions_cache, handles exception
    s.broker._account_skipped_since_read = True
    s._positions_cache["k"] = "v"
    s.update_broker_balances = MagicMock()
    s._refresh_account_before_order_action()
    s.broker._drop_account_snapshot.assert_called_once()
    assert s._positions_cache == {}

    s.broker._account_skipped_since_read = True
    s.broker.sync_positions = MagicMock(side_effect=RuntimeError("sync boom"))
    s._refresh_account_before_order_action()  # logs warning, does not raise

    # _normalize_order_statuses non-iterable -> TypeError
    with pytest.raises(TypeError, match="statuses must be"):
        Strategy._normalize_order_statuses(123)

    # _order_matches_statuses invalid status -> False
    bad_status_ord = SimpleNamespace(status="NOT_A_REAL_STATUS")
    assert Strategy._order_matches_statuses(bad_status_ord, {Order.OrderStatus.OPEN}) is False

    # _attach_order_journal with None -> returns cleanly
    Strategy._attach_order_journal(None, {"action_id": "a1"})

    # _record_order_action_outcome exception logged safely
    s.memory = SimpleNamespace(record_order_action_outcome=MagicMock(side_effect=RuntimeError("db fail")))
    s._record_order_action_outcome({"action_id": "a1"}, status="failed")


def test_strategy_submit_order_smart_limit_and_multileg_gaps():
    s = _make_bare_strategy(is_backtesting=False)
    s._validate_order = MagicMock(return_value=False)

    # 1. List order where _validate_order returns False -> returns None
    opt1 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 1, 17), strike=150.0, right="CALL")
    opt2 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 1, 17), strike=155.0, right="CALL")
    o1 = Order("CovStrat", opt1, 1, Order.OrderSide.BUY, order_type=Order.OrderType.SMART_LIMIT)
    o2 = Order("CovStrat", opt2, 1, Order.OrderSide.SELL, order_type=Order.OrderType.SMART_LIMIT)
    assert s._submit_order_impl([o1, o2]) is None

    # 2. Multiple independent non-option SMART_LIMIT orders -> submits each via _submit_order_impl
    s._validate_order = MagicMock(return_value=True)
    eq1 = Order("CovStrat", Asset("AAPL"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.SMART_LIMIT, smart_limit=SmartLimitConfig(preset=SmartLimitPreset.FAST))
    eq2 = Order("CovStrat", Asset("MSFT"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.SMART_LIMIT, smart_limit=SmartLimitConfig(preset=SmartLimitPreset.PATIENT))
    s.get_quote = MagicMock(return_value=Quote(asset=Asset("AAPL"), bid=10.0, ask=10.2))
    res_ind = s._submit_order_impl([eq1, eq2])
    assert len(res_ind) == 2

    # 3. Multi-leg option SMART_LIMIT with no smart_limit config -> default config created; also mismatch warning
    o1.smart_limit = None
    o2.smart_limit = None
    s._submit_multileg_smart_limit_orders = MagicMock(return_value=[o1, o2])
    s._submit_order_impl([o1, o2])
    s._submit_multileg_smart_limit_orders.assert_called_once()

    o1.smart_limit = SmartLimitConfig(preset=SmartLimitPreset.FAST)
    o2.smart_limit = SmartLimitConfig(preset=SmartLimitPreset.PATIENT)
    s._submit_order_impl([o1, o2])

    # 4. Multi-leg LIMIT with missing quotes -> infers debit/credit/even from signed price + invalid price
    l1 = Order("CovStrat", opt1, 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=2.0)
    l2 = Order("CovStrat", opt2, 1, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=1.0)
    s._infer_multileg_type_and_mid = MagicMock(return_value=None)
    s.broker.submit_orders = MagicMock(return_value=[l1, l2])
    s._submit_order_impl([l1, l2], order_type="limit", price=-1.5)
    assert s.broker.submit_orders.call_args.kwargs["order_type"] == "credit"
    assert s.broker.submit_orders.call_args.kwargs["price"] == 1.5

    # Invalid raw_price string -> hits both except blocks cleanly
    s._submit_order_impl([l1, l2], order_type="limit", price="bad_price")

    # 5. Single SMART_LIMIT order with smart_limit=None -> default created; quote fetch fails -> downgrade to market
    sl_ord = Order("CovStrat", Asset("AAPL"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.SMART_LIMIT)
    sl_ord.smart_limit = None
    s.get_quote = MagicMock(side_effect=RuntimeError("quote err"))
    s.broker.submit_order = MagicMock(side_effect=lambda o, **kw: o)
    downgraded = s._submit_order_impl(sl_ord)
    assert downgraded.order_type == Order.OrderType.MARKET

    # 6. Single MULTILEG SMART_LIMIT order with child_orders -> routes to _submit_multileg_smart_limit
    ml_parent = Order("CovStrat", opt1, 1, Order.OrderSide.BUY, order_type=Order.OrderType.SMART_LIMIT, smart_limit=SmartLimitConfig())
    ml_parent.order_class = Order.OrderClass.MULTILEG
    ml_parent.child_orders = [o1, o2]
    s._submit_multileg_smart_limit_orders = MagicMock(return_value=ml_parent)
    assert s._submit_order_impl(ml_parent) is ml_parent

    # 7. _compute_multileg_net_best_fastest empty + quote exception -> None; _infer_multileg_type_and_mid -> None
    s2 = _make_bare_strategy(is_backtesting=False)
    assert s2._compute_multileg_net_best_fastest([]) is None
    s2.get_quote = MagicMock(side_effect=RuntimeError("no quote"))
    assert s2._compute_multileg_net_best_fastest([o1, o2]) is None
    assert s2._infer_multileg_type_and_mid([o1, o2]) is None

    # 8. _submit_multileg_smart_limit_orders: backtesting shortcut
    s_bt = _make_bare_strategy(is_backtesting=True)
    s_bt._submit_multileg_smart_limit_orders([o1, o2], SmartLimitConfig())
    assert s_bt.broker.submit_orders.call_args.kwargs["is_multileg"] is True

    # 9. _submit_multileg_smart_limit_orders: live tradier even + first submit fails -> retries as limit
    s_tr = _make_bare_strategy(is_backtesting=False)
    s_tr.broker.name = "tradier"
    s_tr.get_quote = MagicMock(return_value=Quote(asset=opt1, bid=2.0, ask=2.0))
    parent_ret = Order("CovStrat", opt1, 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT)
    calls = {"n": 0}

    def submit_side(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("type rejected")
        return [parent_ret]

    s_tr.broker.submit_orders = MagicMock(side_effect=submit_side)
    submitted = s_tr._submit_multileg_smart_limit_orders([o1, o2], SmartLimitConfig())
    assert submitted == [parent_ret]
    assert parent_ret.order_type == Order.OrderType.SMART_LIMIT
    assert parent_ret.limit_price == 0.0


def test_strategy_cancel_modify_and_close_positions():
    s = _make_bare_strategy(is_backtesting=False)
    s._refresh_account_before_order_action = MagicMock()

    # cancel_order synchronous refusal restores previous status
    o = Order("CovStrat", Asset("AAPL"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=100.0)
    o.identifier = "ord-1"
    o.status = Order.OrderStatus.OPEN
    s.broker.cancel_order = MagicMock(side_effect=RuntimeError("refused"))
    with pytest.raises(RuntimeError, match="refused"):
        s.cancel_order(o)
    assert o.status == Order.OrderStatus.OPEN

    # cancel_orders empty -> []
    assert s.cancel_orders([]) == []

    # cancel_open_orders when get_orders raises -> handles gracefully
    s.get_orders = MagicMock(side_effect=RuntimeError("enum fail"))
    s.cancel_open_orders()

    # modify_order: inactive returns None, missing identifier raises ValueError, stop_price updated
    o_closed = Order("CovStrat", Asset("AAPL"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT)
    o_closed.status = Order.OrderStatus.FILLED
    assert s.modify_order(o_closed, limit_price=105.0) is None

    o_noid = Order("CovStrat", Asset("AAPL"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT)
    o_noid.status = Order.OrderStatus.OPEN
    o_noid.identifier = None
    with pytest.raises(ValueError, match="Order identifier is not set"):
        s.modify_order(o_noid, limit_price=105.0)

    o_ok = Order("CovStrat", Asset("AAPL"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.STOP, stop_price=95.0)
    o_ok.status = Order.OrderStatus.OPEN
    o_ok.identifier = "ok-1"
    s.modify_order(o_ok, stop_price=96.0)
    assert o_ok.stop_price == 96.0

    # close_position when get_position raises & broker returns None + close_positions
    s.get_position = MagicMock(side_effect=RuntimeError("pos err"))
    s.broker.close_position = MagicMock(return_value=None)
    assert s.close_position("AAPL") is None
    assert s.close_positions(["AAPL", "MSFT"]) == [None, None]


def test_strategy_last_price_quotes_and_sleeptime_helpers():
    s = _make_bare_strategy(is_backtesting=True)

    # get_last_price invalid asset / invalid type
    assert s.get_last_price(None) is None
    assert s.get_last_price(12345) is None

    # get_last_price forward-fill retry with tz localization both ways + exception fallback
    s.sleeptime = "1D"
    s._should_use_daily_last_price = MagicMock(return_value=True)
    s._supports_daily_last_price_optimization = MagicMock(return_value=True)
    # Case A: df index tz-aware, sim_dt naive
    df_tz = pd.DataFrame(
        {"close": [150.0]},
        index=pd.DatetimeIndex([pd.Timestamp("2025-01-01", tz="UTC")]),
    )
    s.broker.datetime = datetime.datetime(2025, 1, 2, 0, 0)  # naive
    s.get_historical_prices = MagicMock(side_effect=[None, SimpleNamespace(df=df_tz)])
    assert s.get_last_price(Asset("AAPL")) == pytest.approx(150.0)

    # Case B: df index naive, sim_dt tz-aware
    s._last_price_cache.clear()
    df_naive = pd.DataFrame({"close": [155.0]}, index=pd.DatetimeIndex([pd.Timestamp("2025-01-01")]))
    s.broker.datetime = datetime.datetime(2025, 1, 2, 0, 0, tzinfo=datetime.timezone.utc)
    s.get_historical_prices = MagicMock(side_effect=[None, SimpleNamespace(df=df_naive)])
    assert s.get_last_price(Asset("MSFT")) == pytest.approx(155.0)

    # Case C: forward-fill raises -> falls back to broker.get_last_price
    s._last_price_cache.clear()
    s.get_historical_prices = MagicMock(side_effect=[None, SimpleNamespace(df=SimpleNamespace(empty=False, index="bad"))])
    s.broker.get_last_price = MagicMock(return_value=160.0)
    assert s.get_last_price(Asset("GOOG")) == pytest.approx(160.0)

    # Case D: first get_historical_prices raises -> falls back to broker.get_last_price
    s._last_price_cache.clear()
    s.get_historical_prices = MagicMock(side_effect=RuntimeError("hist err"))
    assert s.get_last_price(Asset("NVDA")) == pytest.approx(160.0)

    # _record_backtest_runtime_milestone exception swallowed
    s.broker.data_source.record_runtime_milestone = MagicMock(side_effect=RuntimeError("ms err"))
    s._record_backtest_runtime_milestone("x")

    # _supports_daily_last_price_optimization when data_source is None
    s_nods = _make_bare_strategy(is_backtesting=True)
    s_nods.broker.data_source = None
    assert s_nods._supports_daily_last_price_optimization() is False

    # _should_use_daily_last_price with None asset and live mode
    assert s_nods._should_use_daily_last_price(None) is False
    s_live = _make_bare_strategy(is_backtesting=False)
    assert s_live._should_use_daily_last_price(Asset("AAPL")) is False

    # _get_sleeptime_seconds numeric, empty string, invalid string, S suffix, non-str/num
    for sleep_val, expected in [(5, 300.0), ("   ", None), ("bad!!", None), ("30S", 30.0), (object(), None)]:
        s._sleeptime = sleep_val
        s._sleeptime_seconds_cache_input = None
        assert s._get_sleeptime_seconds() == expected

    # _report_assets_without_data with exceptions on knows/provider_for
    s._backtest_data_observations = {Asset("ZZZ"): {"found": False, "first": None}}
    s.broker.data_source = SimpleNamespace(
        _is_known_missing_symbol=MagicMock(side_effect=RuntimeError("err")),
        provider_for=MagicMock(side_effect=RuntimeError("err2")),
    )
    s.get_datetime = MagicMock(return_value=datetime.datetime(2025, 1, 2))
    s._report_assets_without_data()


def test_strategy_get_quotes_get_last_prices_and_option_helpers():
    s = _make_bare_strategy(is_backtesting=True)
    aapl = Asset("AAPL")
    opt1 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 1, 17), strike=150.0, right="CALL")
    opt2 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 1, 17), strike=155.0, right="CALL")
    opt3 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 2, 21), strike=160.0, right="CALL")

    # 1. Native get_quotes omits requested asset -> raises ValueError
    s.broker.data_source.get_quotes = MagicMock(return_value={})
    with pytest.raises(ValueError, match="omitted requested asset"):
        s.get_quotes([aapl])

    # 2. Fallback prefetch_option_bars with get_datetime failing (until=None) and 3 TypeError fallback signatures
    delattr(s.broker.data_source, "get_quotes")
    s.get_datetime = MagicMock(side_effect=RuntimeError("no dt"))
    s.get_quote = MagicMock(side_effect=lambda a, **kw: Quote(asset=a, bid=1.0, ask=2.0))

    # Signature 1: only accepts (assets,)
    seen_calls = []

    def prefetch_pos_only(opts):
        seen_calls.append(("pos_only", len(opts)))

    s.broker.data_source.prefetch_option_bars = prefetch_pos_only
    res = s.get_quotes([aapl, opt1, opt2, opt3])
    assert len(res) == 4
    assert ("pos_only", 2) in seen_calls

    # Signature 2: accepts (assets, until=...) with until non-None
    s.get_datetime = MagicMock(return_value=datetime.datetime(2025, 1, 2))

    def prefetch_until_only(opts, until=None):
        seen_calls.append(("until_only", until))

    s.broker.data_source.prefetch_option_bars = prefetch_until_only
    s.get_quotes([opt1, opt2])
    assert any(tag == "until_only" for tag, _ in seen_calls)

    # Signature 3: accepts (assets, quote=...) with until=None
    s.get_datetime = MagicMock(side_effect=RuntimeError("no dt"))

    def prefetch_quote_only(opts, quote=None):
        seen_calls.append(("quote_only", quote))

    s.broker.data_source.prefetch_option_bars = prefetch_quote_only
    s.get_quotes([opt1, opt2])
    assert any(tag == "quote_only" for tag, _ in seen_calls)

    # get_last_prices with strings AND with Asset objects
    assert s.get_last_prices(["AAPL", "MSFT"]) == {"AAPL": 100.0, "MSFT": 100.0}
    assert s.get_last_prices([aapl]) == {aapl: 100.0}

    # options_expiry_to_datetime_date: YYYYMMDD string & invalid type
    assert s.options_expiry_to_datetime_date("20250117") == datetime.date(2025, 1, 17)
    with pytest.raises(TypeError, match="expiry must be"):
        s.options_expiry_to_datetime_date(12345)

    # get_next_trading_day
    nxt = s.get_next_trading_day("2025-01-02", exchange="NYSE")
    assert isinstance(nxt, datetime.date) and nxt > datetime.date(2025, 1, 2)

    # Chain/expiration/multiplier/strikes delegations
    assert s.get_chain({}) == {"Chains": {}}
    assert s.get_expiration({}) == ["2025-01-17"]
    assert s.get_multiplier({}) == 100
    assert s.get_strikes("AAPL") == [100.0, 105.0]

    # get_option_expiration_after_date with tz-aware input + holiday expiration fallback (Good Friday 2025-04-18)
    s.broker.data_source.tzinfo = ZoneInfo("America/New_York")
    exp = s.get_option_expiration_after_date(datetime.datetime(2025, 4, 1, 10, 0, tzinfo=datetime.timezone.utc))
    assert exp == datetime.date(2025, 4, 17)  # Thursday before Good Friday

    # get_greeks on non-option -> returns None
    assert s.get_greeks(Asset("AAPL")) is None


def test_strategy_timezone_datasource_delegations_and_chart_methods():
    s = _make_bare_strategy(is_backtesting=True)

    # timezone property all branches: None, .key (ZoneInfo), tzname fallback, exception fallback
    s.broker.data_source.tzinfo = None
    assert isinstance(s.timezone, str)
    s.broker.data_source.tzinfo = ZoneInfo("America/Chicago")
    assert s.timezone == "America/Chicago"

    class TzNameOnly:
        def tzname(self, dt):
            return "EST"

    s.broker.data_source.tzinfo = TzNameOnly()
    assert s.timezone == "EST"

    class BrokenTz:
        def tzname(self, dt):
            raise RuntimeError("bad tz")

    s.broker.data_source.tzinfo = BrokenTz()
    assert isinstance(s.timezone, str)

    # Data source delegation wrappers
    assert s.get_timestamp() == 1735828800.0
    assert s.get_round_minute() == datetime.datetime(2025, 1, 2, 10, 0)
    assert s.get_last_minute() == datetime.datetime(2025, 1, 2, 15, 59)
    assert s.get_round_day() == datetime.datetime(2025, 1, 2, 0, 0)
    assert s.get_last_day() == datetime.datetime(2025, 1, 31, 0, 0)
    assert len(s.get_datetime_range(5)) == 2
    dt0 = datetime.datetime(2025, 1, 2, 10, 0)
    assert s.localize_datetime(dt0) == dt0
    assert s.to_default_timezone(dt0) == dt0
    s.load_pandas("AAPL", pd.DataFrame())
    s.broker.data_source.load_pandas.assert_called_once()

    # _normalize_plot_color: whitespace-only, hex color, is_color_like raising
    assert s._normalize_plot_color("   ", default="blue", context="line") == "blue"
    assert s._normalize_plot_color("#FF00AA", default="blue", context="line") == "#ff00aa"
    with patch("matplotlib.colors.is_color_like", side_effect=RuntimeError("mpl err")):
        assert s._normalize_plot_color("red", default="blue", context="line") == "blue"

    # add_marker validation errors + default portfolio_value + non-positive size
    with pytest.raises(ValueError):
        s.add_marker(123)
    with pytest.raises(ValueError):
        s.add_marker("m", symbol=123)
    with pytest.raises(ValueError):
        s.add_marker("m", value="bad")
    with pytest.raises(ValueError):
        s.add_marker("m", color=123)
    with pytest.raises(ValueError):
        s.add_marker("m", size="big")
    with pytest.raises(ValueError):
        s.add_marker("m", dt="2025-01-01")

    s.get_datetime = MagicMock(return_value=datetime.datetime(2025, 1, 2, 10, 0))
    # value=None -> uses portfolio_value; size <= 0 -> ignored
    s.add_marker("m1", value=None, size=-5)
    assert len(s._chart_markers_list) == 1
    # portfolio_value=None -> _coerce_finite returns None -> skipped
    s._portfolio_value = None
    s.add_marker("m2", value=None)
    assert len(s._chart_markers_list) == 1
    # portfolio_value="bad" -> _coerce_finite ValueError -> skipped
    s._portfolio_value = "not-a-num"
    s.add_marker("m3", value=None)
    assert len(s._chart_markers_list) == 1
    s._portfolio_value = 100000.0

    # add_line validation errors + non-positive width
    with pytest.raises(ValueError):
        s.add_line(123, 1.0)
    with pytest.raises(ValueError):
        s.add_line("l", "bad")
    with pytest.raises(ValueError):
        s.add_line("l", 1.0, color=123)
    with pytest.raises(ValueError):
        s.add_line("l", 1.0, style=123)
    with pytest.raises(ValueError):
        s.add_line("l", 1.0, width="bad")
    with pytest.raises(ValueError):
        s.add_line("l", 1.0, dt="2025-01-01")
    s.add_line("l1", 10.0, width=0)
    assert len(s._chart_lines_list) == 1

    # add_ohlc validation errors + get_ohlc_df
    with pytest.raises(ValueError):
        s.add_ohlc(123, 1, 2, 0.5, 1.5)
    with pytest.raises(ValueError):
        s.add_ohlc("c", "bad", 2, 0.5, 1.5)
    with pytest.raises(ValueError):
        s.add_ohlc("c", 1, 2, 0.5, 1.5, color=123)
    with pytest.raises(ValueError):
        s.add_ohlc("c", 1, 2, 0.5, 1.5, detail_text=123)
    with pytest.raises(ValueError):
        s.add_ohlc("c", 1, 2, 0.5, 1.5, dt="2025-01-01")
    with pytest.raises(TypeError):
        s.add_ohlc("c", 1, 2, 0.5, 1.5, asset="SPY")
    s.add_ohlc("c", 1.0, 2.0, 0.5, 1.5)
    assert len(s.get_ohlc_df()) == 1


def test_strategy_write_backtest_settings_and_historical_prices_gaps(tmp_path):
    s = _make_bare_strategy(is_backtesting=True)
    s._backtest_profiling_enabled = True
    s._backtest_profiling_tool = "yappi"
    s._backtest_profiling_format = "pstat"
    s._backtest_profiling_clock = "wall"
    s._backtest_profiling_artifact = "prof.pstat"
    s._backtest_time_seconds = None
    s._backtest_time_start_monotonic = "bad_float"  # triggers except at L5082
    s.__dict__["agents"] = SimpleNamespace(health_snapshot=MagicMock(return_value={"ok": True}))

    settings_path = tmp_path / "sub" / "settings.json"
    with (
        patch("lumibot.tools.backtest_cache.get_backtest_cache", side_effect=RuntimeError("cache err")),
        patch("lumibot.tools.data_downloader_queue_client.queue_telemetry_snapshot", side_effect=RuntimeError("q err")),
        patch("lumibot.tools.ibkr_history_health.ibkr_history_health_snapshot", side_effect=RuntimeError("h err")),
    ):
        s.write_backtest_settings(str(settings_path))
    data = json.loads(settings_path.read_text())
    assert data["profiling_enabled"] is True
    assert data["agent_health"] == {"ok": True}

    # Also hit agent_health exception branch
    s.__dict__["agents"] = SimpleNamespace(health_snapshot=MagicMock(side_effect=RuntimeError("agent err")))
    s.write_backtest_settings(str(settings_path))

    # get_historical_prices arg validation & deprecation paths
    with pytest.raises(TypeError, match="at most 1 extra positional"):
        s.get_historical_prices("AAPL", 5, "minute", None, None, True, None, True, False)
    with pytest.raises(TypeError, match="multiple values"):
        s.get_historical_prices("AAPL", 5, "minute", None, None, True, None, True, return_polars=True)
    with pytest.raises(ValueError, match="Unknown internal history requirement"):
        s.get_historical_prices("AAPL", 5, _history_requirement="bogus")
    with pytest.raises(TypeError, match="unexpected keyword"):
        s.get_historical_prices("AAPL", 5, totally_unknown_kw=1)
    with pytest.raises(ValueError, match="Invalid length parameter"):
        s.get_historical_prices("AAPL", "not_int")

    # Castable string length + empty timestep -> falls back to ds.get_timestep() + return_polars deprecation warning
    idx = pd.date_range("2025-01-02 09:30", periods=10, freq="1min")
    df_bars = pd.DataFrame(
        {
            "open": [100.0] * 10,
            "high": [101.0] * 10,
            "low": [99.0] * 10,
            "close": [100.5] * 10,
            "volume": [1000] * 10,
        },
        index=idx,
    )

    class CustomDS:
        SOURCE = "PANDAS"
        get_timestep = lambda self: "minute"
        get_datetime = lambda self, adjust_for_delay=False: datetime.datetime(2025, 1, 2, 15, 0)

        def get_historical_prices(self, asset, length, timestep=None, **kw):
            return Bars(df_bars.copy(), "PANDAS", asset)

    s.broker.data_source = CustomDS()
    with pytest.warns(DeprecationWarning):
        bars_out = s.get_historical_prices("AAPL", "3", "", None, None, True, None, False)
    assert bars_out is not None

    # Resampling happens in live mode (is_backtesting=False)
    s_live = _make_bare_strategy(is_backtesting=False)
    s_live.broker.data_source = CustomDS()

    # Resampling with polars (success, PolarsResampleError fallback, generic Exception fallback)
    # + pandas resampling for minute, day, non-DatetimeIndex, >length truncation, and resample failure
    from lumibot.tools.polars_utils import PolarsResampleError

    fake_polars_df = SimpleNamespace(is_empty=lambda: False, to_pandas=lambda: df_bars.copy())
    with patch("lumibot.tools.polars_utils.resample_polars_ohlc", return_value=fake_polars_df):
        with pytest.warns(DeprecationWarning):
            b1 = s_live.get_historical_prices("AAPL", 2, "5 minutes", return_polars=True)
        assert b1._df is fake_polars_df or len(b1.df) > 0

    with patch("lumibot.tools.polars_utils.resample_polars_ohlc", side_effect=PolarsResampleError("unsupported")):
        with pytest.warns(DeprecationWarning):
            b2 = s_live.get_historical_prices("AAPL", 1, "5 minutes", return_polars=True)
        assert len(b2.df) == 1  # truncated to length=1

    with patch("lumibot.tools.polars_utils.resample_polars_ohlc", side_effect=RuntimeError("boom")):
        with pytest.warns(DeprecationWarning):
            b3 = s_live.get_historical_prices("AAPL", 2, "2 days", return_polars=True)
        assert b3 is not None

    # Non-DatetimeIndex + resample failure (missing volume column)
    df_str_idx = df_bars.drop(columns=["volume"]).copy()
    df_str_idx.index = [str(ts) for ts in df_str_idx.index]
    s_live.broker.data_source.get_historical_prices = lambda asset, length, timestep=None, **kw: Bars(df_str_idx.copy(), "PANDAS", asset)
    b4 = s_live.get_historical_prices("AAPL", 2, "5 minutes")
    assert b4 is not None

    # Uninspectable ds_type.get_historical_prices -> supports_return_polars=False branch
    class UninspectableDS:
        SOURCE = "PANDAS"
        get_historical_prices = MagicMock(return_value=Bars(df_bars.copy(), "PANDAS", Asset("AAPL")))
        get_datetime = lambda self, adjust_for_delay=False: datetime.datetime(2025, 1, 2, 15, 0)

        def get_timestep(self):
            return "minute"

    UninspectableDS.get_historical_prices.__signature__ = "bad"
    s.broker.data_source = UninspectableDS()
    s._get_hist_supports_return_polars_by_ds_type = {}
    assert s.get_historical_prices("AAPL", 2, "minute") is not None


def test_strategy_bars_realtime_dividends_splits_params_and_lifecycle_stubs():
    s = _make_bare_strategy(is_backtesting=True)

    # Deprecated get_bars (second definition on Strategy wraps get_historical_prices_for_assets)
    s.get_historical_prices_for_assets = MagicMock(return_value={"AAPL": "bars1"})
    assert s.get_bars(["AAPL"], 5) == {"AAPL": "bars1"}

    # Realtime bars
    s.start_realtime_bars(Asset("AAPL"), keep_bars=10)
    s.broker._start_realtime_bars.assert_called_once()
    s.broker._get_realtime_bars = MagicMock(return_value=None)
    assert s.get_realtime_bars(Asset("AAPL")) is None
    s.broker._get_realtime_bars = MagicMock(return_value=[{"datetime": pd.Timestamp("2025-01-02"), "close": 100.0}])
    rt_df = s.get_realtime_bars(Asset("AAPL"))
    assert rt_df.index.name == "datetime"
    s.cancel_realtime_bars(Asset("AAPL"))
    s.broker._cancel_realtime_bars.assert_called_once()

    # Dividends & splits (with and without broker/data_source)
    assert s.get_yesterday_dividend("AAPL") == 0.5
    assert s.get_yesterday_stock_split("AAPL") == 2.0
    assert s.get_yesterday_stock_splits(["AAPL"]) == {}
    s.broker.data_source = None
    assert s.get_yesterday_dividends(["AAPL"]) is None
    assert s.get_yesterday_stock_split("AAPL") is None
    assert s.get_yesterday_stock_splits(["AAPL"]) is None

    # Parameters helpers
    s.update_parameters({"a": 1})
    assert s.get_parameters()["a"] == 1
    assert s.set_parameters(None) is None
    assert s.set_parameters({"b": 2})["b"] == 2
    assert s.set_parameter_defaults(None) is None
    assert s.set_parameter_defaults({"a": 999, "c": 3}) == {"a": 1, "b": 2, "c": 3}

    # Base lifecycle method stubs
    assert s.initialize() is None
    assert s.on_trading_iteration() is None
    assert s.on_closed_market_iteration() is None
    assert s.trace_stats({}, {}) == {}
    assert s.tearsheet_custom_metrics(pd.DataFrame(), pd.Series(dtype=float), pd.Series(dtype=float), pd.Series(dtype=float), pd.DataFrame(), 0.04) == {}
    assert s.on_new_order(None) is None
    assert s.on_canceled_order(None) is None
    assert s.on_partially_filled_order(None, None, 1.0, 1, 1) is None
    assert s.on_parameters_updated({}) is None


# ===========================================================================
# PART 2: lumibot/strategies/_strategy.py gaps
# ===========================================================================

from collections import deque
import polars as pl
from sqlalchemy.exc import OperationalError

from lumibot.entities import CashEvent
from lumibot.strategies import _strategy as _strat_mod
from lumibot.strategies._strategy import _LazyStrategyComponent, _Strategy, Vars


def test_underscore_strategy_module_helpers_lazy_component_and_encoder(monkeypatch):
    # _env_bool
    monkeypatch.delenv("LUMIBOT_TEST_BOOL_X", raising=False)
    assert _strat_mod._env_bool("LUMIBOT_TEST_BOOL_X", default=True) is True
    monkeypatch.setenv("LUMIBOT_TEST_BOOL_X", "yes")
    assert _strat_mod._env_bool("LUMIBOT_TEST_BOOL_X", default=False) is True
    monkeypatch.setenv("LUMIBOT_TEST_BOOL_X", "false")
    assert _strat_mod._env_bool("LUMIBOT_TEST_BOOL_X", default=True) is False

    # _db_connection_str_from_env
    monkeypatch.delenv("ACCOUNT_HISTORY_DB_CONNECTION_STR", raising=False)
    monkeypatch.setenv("DB_CONNECTION_STR", "sqlite:///fallback.db")
    assert _strat_mod._db_connection_str_from_env() == "sqlite:///fallback.db"
    monkeypatch.setenv("ACCOUNT_HISTORY_DB_CONNECTION_STR", "sqlite:///acct.db")
    assert _strat_mod._db_connection_str_from_env() == "sqlite:///acct.db"

    # get_strategy_logger, _default_trader_class fallback, __getattr__, create_engine
    assert _strat_mod.get_strategy_logger(__name__, "cov_test") is not None
    orig_t = _strat_mod.__dict__.pop("Trader", None)
    try:
        assert _strat_mod._default_trader_class().__name__ == "Trader"
    finally:
        if orig_t is not None:
            _strat_mod.__dict__["Trader"] = orig_t

    orig_ce = _strat_mod.__dict__.pop("CashEvent", None)
    try:
        assert _strat_mod.__getattr__("CashEvent") is CashEvent
    finally:
        if orig_ce is not None:
            _strat_mod.__dict__["CashEvent"] = orig_ce
    with pytest.raises(AttributeError):
        _strat_mod.__getattr__("NopeDoesNotExistXYZ")

    eng = _strat_mod.create_engine("sqlite:///:memory:")
    eng.dispose()

    # _unpriced_lookup_state when setattr fails on strategy + _record_unpriced_lookup with logger=None
    class ReadOnlyStrat:
        __slots__ = ("broker",)

        def __init__(self):
            self.broker = SimpleNamespace(datetime=datetime.datetime(2025, 1, 2))

    ro = ReadOnlyStrat()
    assert _strat_mod._unpriced_lookup_state(ro) == (None, None)
    s_nolog = SimpleNamespace(logger=None, broker=SimpleNamespace(datetime=datetime.datetime(2025, 1, 2)))
    fake_cache = SimpleNamespace(mark_unpriced=MagicMock(return_value=True))
    _strat_mod._record_unpriced_lookup(
        s_nolog, fake_cache, datetime.datetime(2025, 1, 2), Asset("AAPL"), SimpleNamespace(SOURCE="TEST"), RuntimeError("no px")
    )

    # _LazyStrategyComponent dunder methods
    class DictHolder(dict):
        pass

    holder = DictHolder({"a": 1})
    comp = _LazyStrategyComponent(lambda: holder)
    comp["b"] = 2
    assert "b" in comp
    assert list(comp) == ["a", "b"]
    assert len(comp) == 2
    assert bool(comp) is True
    assert "keys" in dir(comp)
    comp.extra_attr = 99
    assert holder.extra_attr == 99
    del comp.extra_attr
    assert not hasattr(holder, "extra_attr")
    del comp._instance
    with pytest.raises(AttributeError):
        object.__getattribute__(comp, "_instance")

    # _get_strategy_parameters under deferred mode
    monkeypatch.setattr(_strat_mod, "_DEFER_CREDENTIALS_ON_IMPORT", True)
    monkeypatch.delenv("LUMIBOT_STRATEGY_PARAMETERS", raising=False)
    monkeypatch.delenv("BACKTESTING_PARAMETERS", raising=False)
    assert _strat_mod._get_strategy_parameters() is None
    monkeypatch.setenv("BACKTESTING_PARAMETERS", "   ")
    assert _strat_mod._get_strategy_parameters() is None
    monkeypatch.setenv("LUMIBOT_STRATEGY_PARAMETERS", "{not json")
    assert _strat_mod._get_strategy_parameters() is None
    monkeypatch.setenv("LUMIBOT_STRATEGY_PARAMETERS", '["not-a-dict"]')
    assert _strat_mod._get_strategy_parameters() is None
    monkeypatch.setenv("LUMIBOT_STRATEGY_PARAMETERS", '{"x": 7}')
    assert _strat_mod._get_strategy_parameters() == {"x": 7}

    # SafeJSONEncoder with to_dict, date, datetime, Decimal, set
    class HasToDict:
        def to_dict(self):
            return {"k": "v"}

    enc = _strat_mod.SafeJSONEncoder()
    assert enc.default(HasToDict()) == {"k": "v"}
    assert enc.default(datetime.date(2025, 1, 2)) == "2025-01-02"
    assert enc.default(datetime.datetime(2025, 1, 2, 10, 0)).startswith("2025-01-02")
    assert enc.default(Decimal("12.5")) == 12.5
    assert sorted(enc.default({1, 2})) == [1, 2]

    # _normalize_backtest_datetime(None)
    assert _Strategy._normalize_backtest_datetime(None) is None


def test_underscore_strategy_init_env_branches_executor_and_deepcopy(monkeypatch):
    from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting

    idx = pd.date_range("2025-01-02", periods=3, freq="1D", tz="America/New_York")
    df = pd.DataFrame({"open": [10, 11, 12], "high": [11, 12, 13], "low": [9, 10, 11], "close": [10.5, 11.5, 12.5], "volume": [100, 100, 100]}, index=idx)
    from lumibot.entities import Data

    asset = Asset("AAPL")
    ds = PandasDataBacktesting(
        datetime_start=datetime.datetime(2025, 1, 2),
        datetime_end=datetime.datetime(2025, 1, 4),
        pandas_data={asset: Data(asset, df, timestep="day")},
        show_progress_bar=False,
    )
    broker = BacktestingBroker(data_source=ds)
    if hasattr(broker, "quote_assets"):
        delattr(broker, "quote_assets")

    monkeypatch.setattr(_strat_mod, "STRATEGY_NAME", "EnvStratName")
    monkeypatch.setattr(_strat_mod, "MARKET", "NASDAQ")
    monkeypatch.setenv("BACKTESTING_BUDGET", "2m")

    class DummyStrat(Strategy):
        pass

    strat = DummyStrat(
        broker=broker,
        account_history_db_connection_str="sqlite:///:memory:",
        lumiwealth_api_key="lw-key-1",
        strategy_id="custom-id-1",
        starting_positions={Asset("USD", asset_type=Asset.AssetType.FOREX): 500},
        parameters={"cash_financing": {"enabled": True, "account_mode": "margin", "credit_rate_annual": 0.03, "debit_rate_annual": 0.05}},
    )
    assert strat._name == "EnvStratName"
    assert strat.strategy_id == "custom-id-1"
    assert strat.lumiwealth_api_key == "lw-key-1"
    assert strat.initial_budget == 2_000_000.0

    # Test 'b' suffix, invalid budget (<=0 and non-numeric), and db_connection_str branch
    for bad_budget in ("1b", "-5", "not-a-budget"):
        monkeypatch.setenv("BACKTESTING_BUDGET", bad_budget)
        st2 = DummyStrat(broker=broker, db_connection_str="sqlite:///:memory:", name="S2")
        assert st2.db_connection_str == "sqlite:///:memory:"

    # _should_defer_executor_build & lazy executor property
    strat._is_backtesting = False
    monkeypatch.setattr(_strat_mod, "_DEFER_CREDENTIALS_ON_IMPORT", True)
    strat.broker = SimpleNamespace(stream=None, _orders_thread=None, IS_BACKTESTING_BROKER=False, _add_subscriber=MagicMock())
    assert strat._should_defer_executor_build() is True
    strat.broker.stream = object()
    assert strat._should_defer_executor_build() is False

    strat._executor_instance = None
    strat._build_executor = MagicMock(return_value="built_exec")
    assert strat._executor == "built_exec"

    # _apply_pending_backtest_trade_events when not backtesting or executor is None
    strat._is_backtesting = False
    strat._apply_pending_backtest_trade_events()
    strat._is_backtesting = True
    strat._executor_instance = None
    strat._apply_pending_backtest_trade_events()

    # __deepcopy__ on strategy instance
    import copy

    s_cp = _make_bare_strategy(is_backtesting=True)
    s_cp._executor_instance = None
    cp = copy.deepcopy(s_cp)
    assert cp is not s_cp


def test_underscore_strategy_cash_financing_and_sanitize_asset():
    s = _make_bare_strategy(is_backtesting=True)
    s._cash_financing_enabled = True
    s._cash_financing_account_mode = "cash"
    s._cash_financing_day_count_basis = 360
    s._cash_financing_missing_rate_policy = "error"
    s._cash_financing_credit_rate_annual = None
    s._cash_financing_debit_rate_annual = None
    s._cash_financing_last_valid_credit_rate_annual = None
    s._cash_financing_last_valid_debit_rate_annual = None
    s._cash_financing_last_accrual_date = None

    # _coerce_cash_rate
    assert _Strategy._coerce_cash_rate(None, "rate") is None
    for bad in ("abc", -0.1, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            _Strategy._coerce_cash_rate(bad, "rate")

    # _configure_cash_financing validation errors
    with pytest.raises(ValueError, match="account_mode"):
        s._configure_cash_financing(account_mode="bogus")
    with pytest.raises(ValueError, match="day_count_basis"):
        s._configure_cash_financing(day_count_basis="bad")
    with pytest.raises(ValueError, match="day_count_basis"):
        s._configure_cash_financing(day_count_basis=0)
    with pytest.raises(ValueError, match="missing_rate_policy"):
        s._configure_cash_financing(missing_rate_policy="bogus")

    # _resolve_cash_financing_rate invalid side & missing rate
    with pytest.raises(ValueError, match="Unknown financing side"):
        s._resolve_cash_financing_rate(side="other")
    with pytest.raises(ValueError, match="Missing credit financing rate"):
        s._resolve_cash_financing_rate(side="credit")

    # _apply_cash_adjustment errors
    s_live = _make_bare_strategy(is_backtesting=False)
    with pytest.raises(RuntimeError, match="only supported in backtesting"):
        s_live._apply_cash_adjustment(delta_cash=10.0, reason="r", kind="deposit")
    with pytest.raises(ValueError, match="finite number"):
        s._apply_cash_adjustment(delta_cash="bad", reason="r", kind="deposit")
    with pytest.raises(ValueError, match="finite number"):
        s._apply_cash_adjustment(delta_cash=float("inf"), reason="r", kind="deposit")

    # _record_backtest_cash_event early returns & exception path
    s_live._record_backtest_cash_event(amount=10.0, event_type="deposit")
    s._record_backtest_cash_event(amount="bad", event_type="deposit")
    s.get_datetime = MagicMock(return_value=None)
    s._record_backtest_cash_event(amount=10.0, event_type="deposit")
    s.get_datetime = MagicMock(return_value=datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc))
    with patch("lumibot.strategies._strategy._cash_event_class", side_effect=RuntimeError("boom")):
        s._record_backtest_cash_event(amount=10.0, event_type="deposit")

    # _apply_daily_cash_financing_if_needed branches
    s.get_datetime = MagicMock(return_value=None)
    s._apply_daily_cash_financing_if_needed()
    s.get_datetime = MagicMock(return_value=datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc))
    s._cash_financing_last_accrual_date = datetime.date(2025, 1, 2)
    s._apply_daily_cash_financing_if_needed()  # same day
    s._cash_financing_last_accrual_date = datetime.date(2025, 1, 5)
    s._apply_daily_cash_financing_if_needed()  # backwards day
    s._cash_financing_last_accrual_date = None
    s._get_cash_position = MagicMock(return_value=Position("CovStrat", s.quote_asset, Decimal("-100")))
    s.update_broker_balances = MagicMock()
    with pytest.raises(ValueError, match="Negative cash is not permitted"):
        s._apply_daily_cash_financing_if_needed()

    # _sanitize_user_asset: tuple, cache > 256 eviction, non-CCXT error, CCXT error
    tup = (Asset("BTC", asset_type=Asset.AssetType.CRYPTO), Asset("USD", asset_type=Asset.AssetType.FOREX))
    assert s._sanitize_user_asset(tup) == tup
    s._sanitized_string_asset_cache = {f"SYM{i}": Asset(f"SYM{i}") for i in range(260)}
    res_sym = s._sanitize_user_asset("NEWONE")
    assert res_sym.symbol == "NEWONE"
    assert len(s._sanitized_string_asset_cache) == 1
    with pytest.raises(ValueError, match="symbol string or an asset object"):
        s._sanitize_user_asset(12345)
    s.broker.data_source.SOURCE = "CCXT"
    with pytest.raises(ValueError, match="ETH/BTC"):
        s._sanitize_user_asset(12345)


def test_underscore_strategy_valuation_snapshot_and_split_helpers(monkeypatch):
    s = _make_bare_strategy(is_backtesting=True)
    opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 1, 17), strike=150.0, right="CALL")

    # _pick_thetadata_option_mark_price all branches
    assert s._pick_thetadata_option_mark_price(opt, None) is None
    assert s._pick_thetadata_option_mark_price(opt, {"bid": 1.0, "ask": 2.0}) == 1.5
    assert s._pick_thetadata_option_mark_price(opt, {"bid": 1.2, "ask": "bad"}) == 1.2
    assert s._pick_thetadata_option_mark_price(opt, {"bid": -1.0, "ask": 2.4}) == 2.4
    assert s._pick_thetadata_option_mark_price(opt, {"bid": float("nan"), "ask": 0, "close": 3.0}) == 3.0
    s.broker.datetime = datetime.datetime(2025, 1, 17, 16, 0, tzinfo=datetime.timezone.utc)
    assert s._pick_thetadata_option_mark_price(opt, {"bid": None, "ask": None, "close": None}) == 0.0
    s.broker.datetime = datetime.datetime(2025, 1, 10, 16, 0, tzinfo=datetime.timezone.utc)
    assert s._pick_thetadata_option_mark_price(opt, {"bid": None, "ask": None, "close": None}) is None
    # date comparison exception swallowed
    s.broker.datetime = SimpleNamespace(date=MagicMock(side_effect=RuntimeError("bad dt")))
    assert s._pick_thetadata_option_mark_price(opt, {"bid": None}) is None
    s.broker.datetime = datetime.datetime(2025, 1, 10, 16, 0, tzinfo=datetime.timezone.utc)

    # _pick_snapshot_price: broker.datetime=None, bid_fresh only, ask_fresh only
    now_dt = datetime.datetime(2025, 1, 10, 15, 0, tzinfo=datetime.timezone.utc)
    old_dt = datetime.datetime(2025, 1, 10, 12, 0, tzinfo=datetime.timezone.utc)
    s.broker.datetime = None
    assert s._pick_snapshot_price(Asset("AAPL"), {"close": 50.0}) == 50.0
    s.broker.datetime = now_dt
    assert s._pick_snapshot_price(Asset("AAPL"), {"bid": 10.0, "last_bid_time": now_dt, "last_trade_time": old_dt}) == 10.0
    assert s._pick_snapshot_price(Asset("AAPL"), {"ask": 11.0, "last_ask_time": now_dt, "last_trade_time": old_dt}) == 11.0

    # _coerce_snapshot_price & _normalize_snapshot_datetime & _snapshot_stale_threshold_seconds
    assert _Strategy._coerce_snapshot_price("not_num") is None
    assert _Strategy._coerce_snapshot_price(float("nan")) is None
    assert s._normalize_snapshot_datetime(pd.Timestamp("2025-01-02 10:00")) is not None
    assert s._normalize_snapshot_datetime("2025-01-02 10:00") is not None
    assert s._normalize_snapshot_datetime("not-a-date") is None
    assert s._normalize_snapshot_datetime(12345) is None
    monkeypatch.setenv("THETADATA_MTM_STALE_SECONDS", "bad_int")
    assert _Strategy._snapshot_stale_threshold_seconds() == 120

    # _is_buy_side & _is_sell_side
    assert _Strategy._is_buy_side(None) is False
    assert _Strategy._is_buy_side(Order.OrderSide.BUY) is True
    assert _Strategy._is_buy_side("buy_to_cover") is True
    assert _Strategy._is_sell_side(None) is False
    assert _Strategy._is_sell_side(Order.OrderSide.SELL) is True
    assert _Strategy._is_sell_side("sell_short") is True

    # _get_price_from_source: None source, snapshot error fallback, ThetaData quote mark branches
    assert s._get_price_from_source(None, Asset("AAPL")) is None
    bad_snap_src = SimpleNamespace(
        SOURCE="PANDAS",
        get_price_snapshot=MagicMock(side_effect=RuntimeError("snap err")),
        get_last_price=MagicMock(return_value=42.0),
    )
    assert s._get_price_from_source(bad_snap_src, Asset("AAPL")) == 42.0

    # ThetaData option mark path via _get_price_from_source
    from lumibot.backtesting import ThetaDataBacktestingPandas

    td_src = ThetaDataBacktestingPandas.__new__(ThetaDataBacktestingPandas)
    td_src.SOURCE = "THETADATA"
    s._get_sleeptime_seconds = MagicMock(side_effect=RuntimeError("bad sleep"))
    # bid only -> returns bid; ask only -> returns ask; None quote -> returns None
    for q_obj, expected in [
        (SimpleNamespace(bid=2.5, ask=0.0, price=None), 2.5),
        (SimpleNamespace(bid=0.0, ask=3.5, price=None), 3.5),
        (None, None),
    ]:
        td_src.get_quote = MagicMock(return_value=q_obj)
        assert s._get_price_from_source(td_src, opt) == expected

    # ThetaData daily cadence with intraday fallback & get_quote exception
    s._get_sleeptime_seconds = MagicMock(return_value=86400.0)
    td_src.get_quote = MagicMock(side_effect=[SimpleNamespace(bid=1.0, ask=2.0, price=1.5), SimpleNamespace(bid=1.2, ask=1.8, price=1.5)])
    assert s._get_price_from_source(td_src, opt) == pytest.approx(1.5)
    td_src.get_quote = MagicMock(side_effect=RuntimeError("td quote err"))
    assert s._get_price_from_source(td_src, opt) is None

    # _update_portfolio_value with naive broker.datetime, bad sleeptime, option estimator error,
    # non-floatable price, quote_asset position, and tuple unpriced position warning
    import threading

    s2 = _make_bare_strategy(is_backtesting=True)
    s2._executor_instance = SimpleNamespace(lock=threading.RLock())
    s2.broker.datetime = datetime.datetime(2025, 1, 10, 14, 0)  # naive
    s2._get_sleeptime_seconds = MagicMock(side_effect=RuntimeError("err"))
    s2.broker.data_source._estimate_option_mark_prices = MagicMock(side_effect=RuntimeError("est err"))
    pos_quote = Position("CovStrat", s2._quote_asset, Decimal("100"))
    pos_opt = Position("CovStrat", opt, Decimal("1"))
    pos_pair = SimpleNamespace(asset=(Asset("ETH", asset_type=Asset.AssetType.CRYPTO), s2._quote_asset), quantity=Decimal("1"))
    pos_raw_pair = SimpleNamespace(asset=("RAW", "USD"), quantity=Decimal("1"))
    s2.get_positions = MagicMock(return_value=[pos_quote, pos_opt, pos_pair, pos_raw_pair])
    s2._get_cash_position = MagicMock(return_value=pos_quote)
    s2.update_broker_balances = MagicMock()
    s2._get_price_from_source = MagicMock(side_effect=["not_a_float", None, None])
    s2._last_known_prices = {}
    val = s2._update_portfolio_value()
    assert isinstance(val, float)

    # _update_cash when cash property returns None -> defaults to 0.0
    s3 = _make_bare_strategy(is_backtesting=True)
    s3._executor_instance = SimpleNamespace(lock=threading.RLock())
    s3._set_cash_position = MagicMock()
    with patch.object(Strategy, "cash", new_callable=lambda: property(lambda self: None)):
        s3._update_cash("buy", 1, 10.0, 1)
    s3._set_cash_position.assert_called_once()

    # _update_positions_with_splits edge cases
    s4 = _make_bare_strategy(is_backtesting=True)
    s4.get_datetime = MagicMock(return_value=datetime.datetime(2025, 1, 10))
    # data_source has no get_yesterday_stock_splits -> returns 0
    delattr(s4.broker.data_source, "get_yesterday_stock_splits")
    s4.broker.get_tracked_positions = MagicMock(return_value=[Position("CovStrat", Asset("AAPL"), Decimal("10"))])
    assert s4._update_positions_with_splits() == 0

    # get_yesterday_stock_splits raises -> returns 0
    s4.broker.data_source.get_yesterday_stock_splits = MagicMock(side_effect=RuntimeError("split err"))
    assert s4._update_positions_with_splits() == 0

    # should_apply_stock_splits_to_positions raises + bad quantity + bad avg_fill_price
    pos_err_mode = Position("CovStrat", Asset("AAPL"), Decimal("10"))
    pos_bad_qty = SimpleNamespace(asset=Asset("GOOG"), quantity="bad_qty", avg_fill_price=None)
    pos_bad_avg = Position("CovStrat", Asset("MSFT"), Decimal("10"), avg_fill_price="bad_avg")
    s4.broker.get_tracked_positions = MagicMock(return_value=[pos_err_mode, pos_bad_qty, pos_bad_avg])
    s4.broker.data_source.get_yesterday_stock_splits = MagicMock(
        return_value={Asset("AAPL"): 2.0, Asset("GOOG"): 2.0, Asset("MSFT"): 2.0}
    )
    s4.broker.data_source.should_apply_stock_splits_to_positions = MagicMock(
        side_effect=[RuntimeError("mode err"), True, True]
    )
    applied = s4._update_positions_with_splits()
    assert applied == 1

    # _finalize_agent_artifacts swallows exception
    s4.__dict__["agents"] = SimpleNamespace(_instance=SimpleNamespace(finalize=MagicMock(side_effect=RuntimeError("fin err"))))
    s4._finalize_agent_artifacts()


def test_underscore_strategy_load_benchmark_returns_all_sources():
    from lumibot.backtesting import PolygonDataBacktesting, RoutedBacktestingPandas

    idx = pd.date_range("2025-01-02", periods=3, freq="1D", tz="America/New_York")
    df_pd = pd.DataFrame({"close": [100.0, 102.0, 104.0], "return": [np.nan, 0.02, 0.0196]}, index=idx)
    df_pl = pl.DataFrame({"datetime": idx.to_pydatetime().tolist(), "close": [100.0, 102.0, 104.0]})

    # 1. PolygonDataBacktesting (pandas + polars, str + daily)
    s = _make_bare_strategy(is_backtesting=True)
    poly_ds = PolygonDataBacktesting.__new__(PolygonDataBacktesting)
    poly_ds.SOURCE = "POLYGON"
    poly_ds.get_historical_prices_between_dates = MagicMock(return_value=SimpleNamespace(df=df_pd.copy()))
    s.broker.data_source = poly_ds
    s._benchmark_asset = "SPY"
    s._sleeptime = "1D"
    s._load_benchmark_returns()
    assert "symbol_cumprod" in s._benchmark_returns_df.columns

    poly_ds.get_historical_prices_between_dates = MagicMock(return_value=SimpleNamespace(df=df_pl.clone()))
    s._load_benchmark_returns()
    assert "symbol_cumprod" in s._benchmark_returns_df.columns

    # 2. CCXT (str with "/" and str without "/", daily)
    s.broker.data_source = SimpleNamespace(
        SOURCE="CCXT",
        get_historical_prices_between_dates=MagicMock(return_value=SimpleNamespace(df=df_pd.copy())),
    )
    for bmark in ("BTC/USDT", "BTC"):
        s._benchmark_asset = bmark
        s._load_benchmark_returns()
        assert "symbol_cumprod" in s._benchmark_returns_df.columns

    # 3. InteractiveBrokersREST: str equity (success & error), stock Asset (error), crypto pair (None, empty, valid)
    ib_ds = SimpleNamespace(
        SOURCE="InteractiveBrokersREST",
        get_historical_prices_between_dates=MagicMock(return_value=SimpleNamespace(df=df_pd.copy())),
    )
    s.broker.data_source = ib_ds
    s._benchmark_asset = "SPY"
    with patch.object(_strat_mod, "get_symbol_returns", return_value=df_pd.copy()):
        s._load_benchmark_returns()
    assert s._benchmark_returns_df is not None

    with patch.object(_strat_mod, "get_symbol_returns", side_effect=RuntimeError("yf down")):
        s._load_benchmark_returns()
    assert s._benchmark_returns_df is None

    s._benchmark_asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    with patch.object(_strat_mod, "get_symbol_returns", side_effect=RuntimeError("yf down")):
        s._load_benchmark_returns()
    assert s._benchmark_returns_df is None

    s._benchmark_asset = "BTC/USD"
    ib_ds.get_historical_prices_between_dates = MagicMock(return_value=None)
    s._load_benchmark_returns()
    assert s._benchmark_returns_df is None

    ib_ds.get_historical_prices_between_dates = MagicMock(return_value=SimpleNamespace(df=pd.DataFrame()))
    s._load_benchmark_returns()
    assert s._benchmark_returns_df is None

    ib_ds.get_historical_prices_between_dates = MagicMock(return_value=SimpleNamespace(df=df_pd.copy()))
    s._load_benchmark_returns()
    assert "symbol_cumprod" in s._benchmark_returns_df.columns

    # 4. RoutedBacktestingPandas: str fallback, crypto pair, crypto-only Yahoo empty/error, bars exception, empty df
    r_ds = RoutedBacktestingPandas.__new__(RoutedBacktestingPandas)
    r_ds.SOURCE = "ROUTED"
    r_ds.get_historical_prices_between_dates = MagicMock(side_effect=RuntimeError("router err"))
    s.broker.data_source = r_ds
    s._benchmark_asset = "SPY"
    with patch.object(_strat_mod, "get_symbol_returns", side_effect=RuntimeError("yf fail")):
        s._load_benchmark_returns()
    assert s._benchmark_returns_df is None

    s._benchmark_asset = "BTC/USD"
    r_ds.get_historical_prices_between_dates = MagicMock(return_value=SimpleNamespace(df=pd.DataFrame()))
    s._load_benchmark_returns()
    assert s._benchmark_returns_df is None

    # Crypto-only strategy with stock benchmark -> Yahoo empty/exception
    s._is_crypto_only_backtest = MagicMock(return_value=True)
    s._benchmark_asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    with patch.object(_strat_mod, "get_symbol_returns", side_effect=RuntimeError("yf err")):
        s._load_benchmark_returns()
    assert s._benchmark_returns_df is None
    s._is_crypto_only_backtest = MagicMock(return_value=False)

    # 5. Default Yahoo fallback with Asset and tuple
    s.broker.data_source = SimpleNamespace(SOURCE="YAHOO")
    with patch.object(_strat_mod, "get_symbol_returns", return_value=df_pd.copy()) as mock_gsr:
        s._benchmark_asset = Asset("QQQ")
        s._load_benchmark_returns()
        s._benchmark_asset = (Asset("BTC", asset_type=Asset.AssetType.CRYPTO), Asset("USD", asset_type=Asset.AssetType.FOREX))
        s._load_benchmark_returns()
    assert mock_gsr.call_count == 2


def test_underscore_strategy_tearsheet_returns_and_run_backtest_validation(monkeypatch, tmp_path):
    s = _make_bare_strategy(is_backtesting=True)

    # _extract_returns_series: value_col fallback, missing column -> empty, tz error swallowed
    df_val = pd.DataFrame({"portfolio_value": [100.0, 110.0]}, index=pd.date_range("2025-01-02", periods=2))
    ser = _Strategy._extract_returns_series(df_val, returns_col="return", value_col="portfolio_value")
    assert len(ser) == 1 and ser.iloc[0] == pytest.approx(0.1)
    assert _Strategy._extract_returns_series(pd.DataFrame({"other": [1]}), returns_col="return", value_col="pv").empty

    # _build_drawdown_inputs exception path
    with patch("quantstats_lumi.stats.drawdown_details", side_effect=RuntimeError("qs err")):
        dd, details = _Strategy._build_drawdown_inputs(ser)
    assert details.empty

    # _collect_custom_tearsheet_metrics: non-callable, raises, returns None
    s.tearsheet_custom_metrics = None
    assert s._collect_custom_tearsheet_metrics() == {}

    class CustomHookStrat(Strategy):
        def tearsheet_custom_metrics(self, *args, **kwargs):
            raise RuntimeError("hook err")

    s_hook = CustomHookStrat.__new__(CustomHookStrat)
    s_hook._name = "Hook"
    s_hook.logger = _make_logger()
    s_hook._stats = pd.DataFrame({"portfolio_value": [100.0, 105.0], "return": [0.0, 0.05]}, index=pd.date_range("2025-01-02", periods=2))
    s_hook._strategy_returns_df = s_hook._stats
    s_hook._benchmark_returns_df = None
    s_hook._risk_free_rate = 0.04
    assert s_hook._collect_custom_tearsheet_metrics() == {}

    class NoneHookStrat(Strategy):
        def tearsheet_custom_metrics(self, *args, **kwargs):
            return None

    s_none = NoneHookStrat.__new__(NoneHookStrat)
    s_none._name = "NoneHook"
    s_none.logger = _make_logger()
    s_none._stats = s_hook._stats
    s_none._strategy_returns_df = s_hook._stats
    s_none._benchmark_returns_df = None
    s_none._risk_free_rate = 0.04
    assert s_none._collect_custom_tearsheet_metrics() == {}

    # tearsheet: missing returns warning, show_tearsheet=True + option_source + monotonic start_ts
    s._strategy_returns_df = None
    s.tearsheet(show_tearsheet=True, save_tearsheet=False)

    s._strategy_returns_df = s_hook._stats
    s._benchmark_returns_df = None
    s.broker.option_source = SimpleNamespace()
    s._backtest_time_seconds = None
    s._backtest_time_start_monotonic = time.monotonic() - 1.0
    s.tearsheet_custom_metrics = Strategy.tearsheet_custom_metrics.__get__(s, Strategy)
    with patch.object(_strat_mod, "create_tearsheet") as mock_ct, patch(
        "lumibot.tools.indicators.create_tearsheet", mock_ct
    ):
        s.tearsheet(show_tearsheet=False, save_tearsheet=True, tearsheet_file=str(tmp_path / "ts.html"))
    mock_ct.assert_called_once()

    # verify_backtest_inputs errors
    with pytest.raises(ValueError, match="backtesting_start"):
        Strategy.verify_backtest_inputs("2025-01-01", datetime.datetime(2025, 1, 5))
    with pytest.raises(ValueError, match="backtesting_end"):
        Strategy.verify_backtest_inputs(datetime.datetime(2025, 1, 1), "2025-01-05")
    with pytest.raises(ValueError, match="must be after"):
        Strategy.verify_backtest_inputs(datetime.datetime(2025, 1, 5), datetime.datetime(2025, 1, 1))

    # run_backtest validation branches (100% offline, never actually executes network)
    import lumibot.credentials as creds_mod

    monkeypatch.setenv("BACKTESTING_DATA_SOURCE", "none")
    monkeypatch.delenv("BACKTESTING_START", raising=False)
    monkeypatch.delenv("BACKTESTING_END", raising=False)
    monkeypatch.setattr(_strat_mod, "BACKTESTING_DATA_SOURCE", None)
    monkeypatch.setattr(_strat_mod, "BACKTESTING_START", None)
    monkeypatch.setattr(_strat_mod, "BACKTESTING_END", None)
    monkeypatch.setattr(creds_mod, "BACKTESTING_DATA_SOURCE", None)
    monkeypatch.setattr(creds_mod, "BACKTESTING_START", None)
    monkeypatch.setattr(creds_mod, "BACKTESTING_END", None)
    with pytest.raises(ValueError, match="No backtesting data source provided"):
        Strategy.run_backtest(datasource_class=None)

    class PolygonDataBacktesting:
        pass

    monkeypatch.delenv("POLYGON_API_KEY", raising=False)
    monkeypatch.setattr(creds_mod, "POLYGON_API_KEY", None, raising=False)
    monkeypatch.setattr(_strat_mod, "POLYGON_API_KEY", None, raising=False)
    with pytest.raises(ValueError, match="POLYGON_API_KEY"):
        Strategy.run_backtest(
            datasource_class=PolygonDataBacktesting,
            backtesting_start=datetime.datetime(2025, 1, 2),
            backtesting_end=datetime.datetime(2025, 1, 5),
        )

    class ThetaDataBacktesting:
        pass

    monkeypatch.delenv("THETADATA_USERNAME", raising=False)
    monkeypatch.delenv("THETADATA_PASSWORD", raising=False)
    monkeypatch.setattr(
        creds_mod,
        "THETADATA_CONFIG",
        {"THETADATA_USERNAME": None, "THETADATA_PASSWORD": None},
        raising=False,
    )
    monkeypatch.setattr(
        _strat_mod,
        "THETADATA_CONFIG",
        {"THETADATA_USERNAME": None, "THETADATA_PASSWORD": None},
        raising=False,
    )
    with pytest.raises(ValueError, match="thetadata_username"):
        Strategy.run_backtest(
            datasource_class=ThetaDataBacktesting,
            backtesting_start=datetime.datetime(2025, 1, 2),
            backtesting_end=datetime.datetime(2025, 1, 5),
        )

    class DummyStockDS:
        pass

    # AttributeError on bad start/end returns None
    monkeypatch.setenv("SAVE_LOGFILE", "true")
    monkeypatch.setenv("BACKTESTING_QUIET_LOGS", "true")
    with patch.object(Strategy, "_normalize_backtest_datetime", side_effect=AttributeError("no tzinfo")):
        assert (
            Strategy.run_backtest(
                datasource_class=DummyStockDS,
                backtesting_start=12345,
                backtesting_end=67890,
            )
            is None
        )

    # IS_BACKTESTABLE = False returns None (fixed risk_free_rate keeps test 100% offline)
    class NonBacktestable(Strategy):
        IS_BACKTESTABLE = False

    monkeypatch.setenv("SAVE_LOGFILE", "false")
    assert (
        NonBacktestable.run_backtest(
            datasource_class=DummyStockDS,
            backtesting_start=datetime.datetime(2025, 1, 2),
            backtesting_end=datetime.datetime(2025, 1, 5),
            logdir=str(tmp_path),
            risk_free_rate=0.0,
        )
        is None
    )

    # backtest_analysis with errors on record_runtime_milestone & bad start_ts
    s._backtest_time_start_monotonic = "bad"
    s.broker.data_source.record_runtime_milestone = MagicMock(side_effect=RuntimeError("ms err"))
    s.broker.data_source.flush_runtime_timings = MagicMock(side_effect=RuntimeError("fl err"))
    s.write_backtest_settings = MagicMock()
    s.plot_returns_vs_benchmark = MagicMock()
    s.plot_indicators = MagicMock()
    s.tearsheet = MagicMock(return_value=pd.DataFrame({"cagr": [0.1]}))
    s._stats = pd.DataFrame({"datetime": [pd.Timestamp("2025-01-02")], "portfolio_value": [100.0]})
    with patch.object(_strat_mod, "plot_indicators"):
        res = s.backtest_analysis(logdir=str(tmp_path), show_plot=False, show_tearsheet=False, show_indicators=False)
    assert isinstance(res, pd.DataFrame)


def test_underscore_strategy_cash_events_notifications_and_discord():
    s = _make_bare_strategy(is_backtesting=False)

    # _remember_sent_cash_event_id: empty, missing sets, capacity eviction
    _Strategy._remember_sent_cash_event_id(s, "")
    _Strategy._remember_sent_cash_event_id(s, "e1")
    s._cash_event_sent_ids = set()
    s._cash_event_sent_id_order = deque()
    s._cash_event_dedupe_capacity = 2
    _Strategy._remember_sent_cash_event_id(s, "e1")
    _Strategy._remember_sent_cash_event_id(s, "e2")
    _Strategy._remember_sent_cash_event_id(s, "e3")
    assert "e1" not in s._cash_event_sent_ids and "e3" in s._cash_event_sent_ids

    # _collect_cash_events_for_cloud: invalid CashEventSync + non-CashEvent skip + duplicate skip
    s._cash_event_pending_for_cloud = []
    s.broker.get_cash_events = MagicMock(return_value=[])
    s.broker.get_cash_event_sync = MagicMock(return_value="invalid_not_sync")
    assert _Strategy._collect_cash_events_for_cloud(s) == []
    assert s._cash_event_fetch_failed is True

    ev1 = CashEvent(
        broker_name="alpaca",
        event_id="e3",
        event_type="deposit",
        amount=100.0,
        currency="USD",
        occurred_at=datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc),
    )
    delattr(s.broker, "get_cash_event_sync")
    s.broker.get_cash_events = MagicMock(return_value=["not_an_event", ev1])
    s._cash_event_sync_for_cloud = None
    s._cash_event_last_poll_at = None
    assert _Strategy._collect_cash_events_for_cloud(s) == []  # e3 already in sent_ids

    # _mark_cash_events_sent with events lacking event_id
    _Strategy._mark_cash_events_sent(s, [SimpleNamespace(event_id=None)])

    # send_account_snapshot_to_cloud: no-progress returns False & restores previous producer kind
    s._cash_event_producer_kind = "custom_kind"
    s._cash_event_pending_for_cloud = [ev1]
    s._cash_event_fetch_failed = False
    with patch.object(_Strategy, "send_update_to_cloud", return_value=True):
        assert s.send_account_snapshot_to_cloud(max_batches=3) is False
    assert s._cash_event_producer_kind == "custom_kind"

    # Notification wrappers (notify with message=None, email & slack delegations)
    notif = SimpleNamespace(
        notify=MagicMock(return_value="ok"),
        send_email=MagicMock(return_value="e_ok"),
        list_sent_emails=MagicMock(return_value=[]),
        get_sent_email=MagicMock(return_value={}),
        list_received_emails=MagicMock(return_value=[]),
        get_received_email=MagicMock(return_value={}),
        get_email_status=MagicMock(return_value="sent"),
        list_received_email_attachments=MagicMock(return_value=[]),
        get_received_email_attachment=MagicMock(return_value=b""),
        send_slack_message=MagicMock(return_value="s_ok"),
        list_slack_messages=MagicMock(return_value=[]),
        list_slack_channels=MagicMock(return_value=[]),
        get_slack_message=MagicMock(return_value={}),
        list_slack_thread=MagicMock(return_value=[]),
    )
    s.__dict__["notifications"] = notif
    assert s.notify("Just a message") == "ok"
    assert s.send_email(to="a@b.com", subject="Subj", text="Body") == "e_ok"
    assert s.list_sent_emails() == []
    assert s.get_sent_email("1") == {}
    assert s.list_received_emails() == []
    assert s.get_received_email("1") == {}
    assert s.get_email_status("1") == "sent"
    assert s.list_received_email_attachments("1") == []
    assert s.get_received_email_attachment("1", "a1") == b""
    assert s.send_slack_message("hi") == "s_ok"
    assert s.list_slack_messages() == []
    assert s.list_slack_channels() == []
    assert s.get_slack_message("ts1") == {}
    assert s.list_slack_thread("ts1") == []

    # Discord helpers: missing db_connection_str -> False; missing last_account_summary_dt init;
    # send_spark_chart_to_discord empty df; send_result_text_to_discord non-numeric pv/cash;
    # send_account_summary_to_discord early return
    assert s.should_send_account_summary_to_discord() is False
    s.db_connection_str = "sqlite:///:memory:"
    s.discord_webhook_url = "https://discord.example/hook"
    s.discord_account_summary_footer = ""
    s.should_send_summary_to_discord = False
    assert s.should_send_account_summary_to_discord() is False
    s.should_send_summary_to_discord = True
    with patch.object(_strat_mod.time, "sleep"):
        assert s.should_send_account_summary_to_discord() is True
    s.send_spark_chart_to_discord(pd.DataFrame(), 100.0, datetime.datetime(2025, 1, 2))
    s.should_send_account_summary_to_discord = MagicMock(return_value=False)
    s.send_account_summary_to_discord()

    # send_result_text_to_discord with bad float portfolio_value & cash
    s._positions = []
    s.hide_positions = False
    s.hide_trades = False
    s.get_positions = MagicMock(return_value=[])
    s.send_discord_message = MagicMock()
    s.send_result_text_to_discord("ok", "bad_pv", "bad_cash")


def test_underscore_strategy_db_persistence_scheduled_state_and_returns(monkeypatch, tmp_path):
    # Use a real file-backed sqlite DB in tmp_path so multiple connections share tables!
    db_url = f"sqlite:///{tmp_path / 'cov_strat.db'}"
    s = _make_bare_strategy(is_backtesting=False)
    s.db_connection_str = db_url
    s.backup_table_name = "strat_vars_backup"
    s.should_backup_variables_to_database = True
    s._last_backup_state = None
    s.vars = Vars()
    s.vars.set("count", 42)
    s.vars.set("dt_z", "2025-01-02T15:30:00Z")
    s.vars.set("bad_dt", "2025-99-99T99:99:99Z")
    s.vars.set("bad_date", "2025-99-99")
    s._checkpoint_order_ownership = MagicMock()
    s._restore_order_ownership = MagicMock()

    # 1. get_stats_from_database: creates table, then reuses engine (SELECT 1)
    df1 = s.get_stats_from_database("stats_tbl", retries=2, delay=0)
    assert len(df1) == 1
    df2 = s.get_stats_from_database("stats_tbl", retries=2, delay=0)
    assert len(df2) == 1

    # 2. get_stats_from_database & to_sql OperationalError retry + exhaustion
    op_err = OperationalError("stmt", {}, Exception("db locked"))
    with patch.object(_strat_mod.time, "sleep"), patch("pandas.read_sql_table", side_effect=op_err):
        with pytest.raises(OperationalError):
            s.get_stats_from_database("stats_tbl", retries=2, delay=0)

    bad_df = SimpleNamespace(to_sql=MagicMock(side_effect=op_err))
    with patch.object(_strat_mod.time, "sleep"):
        with pytest.raises(OperationalError):
            s.to_sql(bad_df, "stats_tbl", retries=2, delay=0)

    # 3. backup_variables_to_db: creates table & saves, then unchanged skip, then empty vars
    s.db_engine.dispose()
    s.db_engine = None
    s.backup_variables_to_db()
    s.backup_variables_to_db()  # unchanged -> early return
    s.vars = Vars()
    s._last_backup_state = "force-diff"
    s.backup_variables_to_db()  # empty vars -> "No variables to back up"

    # 4. load_variables_from_db: disabled, missing table, empty table, and full restore with ISO date coercion
    s_off = _make_bare_strategy(is_backtesting=False)
    s_off.should_backup_variables_to_database = False
    s_off.load_variables_from_db()

    s_notbl = _make_bare_strategy(is_backtesting=False)
    s_notbl.db_connection_str = db_url
    s_notbl.backup_table_name = "does_not_exist_tbl"
    s_notbl.should_backup_variables_to_database = True
    s_notbl.vars = Vars()
    s_notbl.load_variables_from_db()

    s_empty = _make_bare_strategy(is_backtesting=False)
    s_empty._name = "OtherStrategyNoRows"
    s_empty.db_connection_str = db_url
    s_empty.backup_table_name = "strat_vars_backup"
    s_empty.should_backup_variables_to_database = True
    s_empty.vars = Vars()
    s_empty.load_variables_from_db()

    s_load = _make_bare_strategy(is_backtesting=False)
    s_load.db_connection_str = db_url
    s_load.backup_table_name = "strat_vars_backup"
    s_load.should_backup_variables_to_database = True
    s_load.vars = Vars()
    s_load._restore_order_ownership = MagicMock()
    s_load.load_variables_from_db()
    assert isinstance(s_load.vars.get("dt_z"), datetime.datetime)
    assert s_load.vars.get("bad_dt") == "2025-99-99T99:99:99Z"
    assert s_load.vars.get("bad_date") == "2025-99-99"

    # Cleanup SQLAlchemy engines
    for obj in (s, s_notbl, s_empty, s_load):
        if getattr(obj, "db_engine", None) is not None:
            obj.db_engine.dispose()

    # 5. _deserialize_variables_from_backup non-dict raises ValueError
    with pytest.raises(ValueError, match="JSON object"):
        _Strategy._deserialize_variables_from_backup("[1, 2, 3]")

    # 6. Scheduled state file load & backup gaps
    monkeypatch.delenv("LUMIBOT_SCHEDULED_STATE_FILE", raising=False)
    s._load_variables_from_scheduled_state_file()
    s._backup_variables_to_scheduled_state_file()

    state_file = tmp_path / "sched_state.json"
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(state_file))
    # Legacy backup FileExistsError mismatch
    orig_json = json.dumps({"a": Asset("AAPL").to_dict()})
    state_file.write_text(orig_json, encoding="utf-8")
    import hashlib

    digest = hashlib.sha256(orig_json.encode("utf-8")).hexdigest()
    bak_file = tmp_path / f"sched_state.json.legacy-{digest}.bak"
    bak_file.write_text("MISMATCHED BYTES", encoding="utf-8")
    s_sched = _make_bare_strategy(is_backtesting=False)
    s_sched.vars = Vars()
    s_sched.vars.set("a", Asset("AAPL"))
    s_sched._scheduled_state_loaded_once = False
    with pytest.raises(ValueError, match="does not match original bytes"):
        s_sched._load_variables_from_scheduled_state_file()

    # _backup_variables_to_scheduled_state_file: _agent_runtime_state delete fallback, RuntimeError retry, os.replace cleanup
    s_sched.vars = Vars()
    s_sched.vars.set("_agent_runtime_state", {"stale": 1})
    s_sched.vars.set("x", 1)
    s_sched._last_backup_state = None
    ser_calls = {"n": 0}
    orig_ser = s_sched._serialize_variables_for_backup

    def flaky_ser(payload):
        ser_calls["n"] += 1
        if ser_calls["n"] == 1:
            raise RuntimeError("dictionary changed size during iteration")
        return orig_ser(payload)

    s_sched._serialize_variables_for_backup = flaky_ser
    s_sched._backup_variables_to_scheduled_state_file()
    assert ser_calls["n"] == 2

    # os.replace fails -> unlinks temp file and re-raises
    s_sched._last_backup_state = "diff"
    with patch("os.replace", side_effect=OSError("disk full")):
        with pytest.raises(OSError, match="disk full"):
            s_sched._backup_variables_to_scheduled_state_file()

    # 7. calculate_returns: naive datetime localize & not enough data
    s_ret = _make_bare_strategy(is_backtesting=False)
    s_ret.strategy_id = "CovStrat"
    s_ret._get_cash_position = MagicMock(return_value=Position("CovStrat", s_ret.quote_asset, Decimal("100")))
    s_ret.update_broker_balances = MagicMock()
    s_ret.to_sql = MagicMock()
    naive_stats = pd.DataFrame(
        {
            "id": ["1"],
            "strategy_id": ["CovStrat"],
            "datetime": [datetime.datetime(2025, 1, 2, 10, 0)],
            "portfolio_value": [100.0],
            "cash": [100.0],
        }
    )
    s_ret.get_stats_from_database = MagicMock(return_value=naive_stats)
    res_ret, out_df = s_ret.calculate_returns()
    assert out_df["datetime"].dt.tz is not None
    assert "24 hour Return" in res_ret

    # 8. _Strategy.cash property directly (Decimal and None)
    s_cash = _Strategy.__new__(_Strategy)
    s_cash._quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
    s_cash.update_broker_balances = MagicMock()
    s_cash.get_position = MagicMock(return_value=Position("S", s_cash._quote_asset, Decimal("77.5")))
    assert _Strategy.cash.fget(s_cash) == pytest.approx(77.5)
    s_cash.get_position = MagicMock(return_value=None)
    assert _Strategy.cash.fget(s_cash) == 0.0
