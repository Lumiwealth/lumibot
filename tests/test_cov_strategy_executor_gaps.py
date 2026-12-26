from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from functools import wraps
from queue import Empty, Queue
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from lumibot.entities import Asset, Order, SmartLimitConfig, SmartLimitPreset
from lumibot.strategies import strategy_executor as se_mod
from lumibot.strategies.strategy_executor import StrategyExecutor


def _make_logger(level=logging.DEBUG):
    logger = logging.getLogger(f"test_exec_cov_{id(object())}")
    logger.setLevel(level)
    logger.handlers.clear()
    logger.propagate = False
    return logger


def _make_bare_executor(is_backtesting=False):
    ex = StrategyExecutor.__new__(StrategyExecutor)
    ex.stop_event = threading.Event()
    ex.check_queue_stop_event = threading.Event()
    ex._queue_wakeup = threading.Event()
    ex._event_drain_lock = threading.RLock()
    ex._smart_limit_lock = threading.RLock()
    ex._smart_limit_pending_replacements = {}
    ex._graceful_exit_lock = threading.RLock()
    ex._in_trading_iteration = False
    ex._live_iteration_callbacks_ready = True
    ex._run_once_requested = False
    ex._exiting = False
    ex._market_closed_logged = False
    ex._log_iteration_heartbeat = True
    ex._capture_locals = False
    ex.cron_count = 0
    ex.cron_count_target = 1
    ex.exception = None
    ex.result = {}
    ex.scheduler = None
    ex._scheduler_job_executor = None
    ex._scheduled_timing = None
    ex._market_type_cache = {}
    ex.queue = Queue()
    ex.priority_queue = Queue()

    logger = _make_logger(logging.DEBUG)
    ex.strategy = SimpleNamespace(
        name="TestStrat",
        _name="TestStrat",
        is_backtesting=is_backtesting,
        logger=logger,
        log_message=MagicMock(),
        quote_asset=Asset("USD", asset_type=Asset.AssetType.FOREX),
        cash=1000.0,
        portfolio_value=5000.0,
        _initial_budget=5000.0,
        _first_iteration=False,
        _analysis={},
        parameters={},
        sleeptime="1M",
        minutes_before_closing=5,
        _set_cash_position=MagicMock(),
        _update_cash=MagicMock(),
        _dump_stats=MagicMock(),
        get_positions=MagicMock(return_value=[]),
        get_quote=MagicMock(),
        send_update_to_cloud=MagicMock(),
        send_account_summary_to_discord=MagicMock(),
        await_market_to_open=MagicMock(),
        await_market_to_close=MagicMock(),
        load_variables_from_db=MagicMock(),
        backup_variables_to_db=MagicMock(),
        _update_cash_with_dividends=MagicMock(),
        get_datetime=MagicMock(return_value=datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc)),
        broker=None,
    )
    ex.broker = SimpleNamespace(
        name="alpaca",
        IS_BACKTESTING_BROKER=is_backtesting,
        market="NASDAQ",
        datetime=datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc),
        _first_iteration=False,
        _orders_queue=Queue(),
        _held_trades=[],
        _hold_trade_events=False,
        polling_interval=1,
        connect_stream=True,
        order_event_state="connected",
        data_source=None,
        option_source=None,
        should_continue=MagicMock(return_value=True),
        is_market_open=MagicMock(return_value=True),
        get_time_to_close=MagicMock(return_value=3600),
        set_strategy_name=MagicMock(),
        initialize_market_calendars=MagicMock(),
        get_tracked_orders=MagicMock(return_value=[]),
        cancel_order=MagicMock(),
        modify_order=MagicMock(),
        submit_order=MagicMock(),
        submit_orders=MagicMock(),
        sync_positions=MagicMock(),
        sync_orders=MagicMock(),
        process_held_trades=MagicMock(),
        _invalidate_order_caches=MagicMock(),
        _get_balances_at_broker=MagicMock(return_value=(1000.0, 4000.0, 5000.0)),
        _update_datetime=MagicMock(),
        process_pending_orders=MagicMock(),
        _record_fill_callback_entry=MagicMock(),
    )
    ex.strategy.broker = ex.broker
    return ex


# ---------------------------------------------------------------------------
# Module-level helper functions
# ---------------------------------------------------------------------------

def test_module_helpers_int_env_argspec_and_callable_positional_args(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TEST_INT_ENV", "42")
    assert se_mod._int_env("LUMIBOT_TEST_INT_ENV", 7) == 42
    monkeypatch.setenv("LUMIBOT_TEST_INT_ENV", "bad_int")
    assert se_mod._int_env("LUMIBOT_TEST_INT_ENV", 7) == 7

    def sample(a, b=1):
        return a + b

    spec = se_mod._getfullargspec(sample)
    assert spec.args == ["a", "b"]
    assert se_mod._callable_positional_arg_names(sample) == ("a", "b")

    @wraps(sample)
    def wrapped(*args, **kwargs):
        return sample(*args, **kwargs)

    assert se_mod._callable_positional_arg_names(wrapped) is None
    assert se_mod._callable_positional_arg_names(object()) is None


# ---------------------------------------------------------------------------
# Scheduled helpers, market precheck, calendars, continuous market detection
# ---------------------------------------------------------------------------

def test_scheduled_helpers_and_precheck():
    ex = _make_bare_executor(is_backtesting=False)
    assert ex._scheduled_iso(None) is None
    naive_dt = datetime(2025, 1, 2, 14, 30, 0)
    assert ex._scheduled_iso(naive_dt) == "2025-01-02T14:30:00Z"

    # _scheduled_write_timing both None and non-None
    ex._scheduled_write_timing()
    timing_mock = MagicMock()
    ex._scheduled_timing = timing_mock
    ex._scheduled_write_timing()
    timing_mock.write.assert_called_once()

    # _run_once_active_orders fallback to get_tracked_orders
    active_ord = SimpleNamespace(is_active=lambda: True, order_type=Order.OrderType.LIMIT, smart_limit=None, status="open")
    inactive_ord = SimpleNamespace(is_active=lambda: False, order_type=Order.OrderType.LIMIT, smart_limit=None, status="filled")
    ex.broker.get_tracked_orders = MagicMock(return_value=[active_ord, inactive_ord])
    assert ex._run_once_active_orders() == [active_ord]

    # _scheduled_pending_work with queued callbacks
    ex.priority_queue.put(("filled", {}))
    pending = ex._scheduled_pending_work()
    assert pending["order_callbacks"] == 1

    # _block_broker_order_mutations restores existing attribute on instance __dict__
    orig_submit = MagicMock()
    ex.broker.submit_order = orig_submit
    with ex._block_broker_order_mutations():
        with pytest.raises(RuntimeError):
            ex.broker.submit_order()
    assert ex.broker.submit_order is orig_submit

    # _scheduled_regular_equity_market_open_precheck
    ex.broker.name = "alpaca"
    assert ex._scheduled_regular_equity_market_open_precheck("CRYPTO") is None
    # Weekend -> False
    ex._scheduled_now_utc = lambda: datetime(2025, 1, 4, 15, 0, tzinfo=timezone.utc)  # Saturday
    assert ex._scheduled_regular_equity_market_open_precheck("NASDAQ") is False
    # Weekday open window (15:00 UTC) -> None
    ex._scheduled_now_utc = lambda: datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc)
    assert ex._scheduled_regular_equity_market_open_precheck("NASDAQ") is None
    # Weekday outside bounds -> False
    ex._scheduled_now_utc = lambda: datetime(2025, 1, 2, 22, 0, tzinfo=timezone.utc)
    assert ex._scheduled_regular_equity_market_open_precheck("NASDAQ") is False
    # Exception path -> None
    ex._scheduled_now_utc = MagicMock(side_effect=RuntimeError("clock err"))
    assert ex._scheduled_regular_equity_market_open_precheck("NASDAQ") is None


def test_initialize_live_market_calendars_naive_now_utc():
    ex = _make_bare_executor(is_backtesting=False)
    fake_days = pd.DataFrame({"market_open": [], "market_close": []})
    with patch.object(se_mod, "get_trading_days", return_value=fake_days) as mock_gtd:
        ex._initialize_live_market_calendars("NASDAQ", now_utc=datetime(2025, 1, 2, 15, 0))
    mock_gtd.assert_called_once()
    ex.broker.initialize_market_calendars.assert_called_once_with(fake_days)


def test_is_continuous_market_empty_single_row_and_exception():
    ex = _make_bare_executor(is_backtesting=False)

    # Empty schedule -> False
    fake_cal_empty = SimpleNamespace(schedule=lambda start_date, end_date: pd.DataFrame())
    with patch("pandas_market_calendars.get_calendar", return_value=fake_cal_empty):
        assert ex._is_continuous_market("TEST_EMPTY") is False
        assert ex._market_type_cache["TEST_EMPTY"] is False

    # Single-row schedule (>=20h duration, len(schedule) == 1 -> gap_hours = 0) -> True
    one_row = pd.DataFrame(
        {
            "market_open": [pd.Timestamp("2025-01-02 00:00:00", tz="UTC")],
            "market_close": [pd.Timestamp("2025-01-02 23:00:00", tz="UTC")],
        }
    )
    fake_cal_one = SimpleNamespace(schedule=lambda start_date, end_date: one_row)
    with patch("pandas_market_calendars.get_calendar", return_value=fake_cal_one):
        assert ex._is_continuous_market("TEST_ONE_ROW") is True

    # Exception in get_calendar -> warning logged and False returned
    with patch("pandas_market_calendars.get_calendar", side_effect=RuntimeError("bad cal")):
        assert ex._is_continuous_market("TEST_ERR") is False
        assert ex._market_type_cache["TEST_ERR"] is False


# ---------------------------------------------------------------------------
# check_queue, safe_sleep, _build_backtest_progress_payload
# ---------------------------------------------------------------------------

def test_check_queue_handles_empty_and_smart_limit_exception():
    ex = _make_bare_executor(is_backtesting=False)

    def raise_empty():
        raise Empty()

    def raise_smart():
        ex.check_queue_stop_event.set()
        raise RuntimeError("smart err")

    ex.process_queue = raise_empty
    ex._process_smart_limit_orders = raise_smart
    ex._queue_wakeup = MagicMock()
    ex.check_queue()
    ex._queue_wakeup.wait.assert_called_once()
    ex._queue_wakeup.clear.assert_called_once()


def test_safe_sleep_backtesting_without_advance_and_live():
    # Backtesting broker without _advance_datetime_with_fills -> falls back to _update_datetime
    ex_bt = _make_bare_executor(is_backtesting=True)
    ex_bt._build_backtest_progress_payload = MagicMock(return_value={"cash": 100.0})
    ex_bt.safe_sleep(60)
    ex_bt.broker._update_datetime.assert_called_once_with(60, cash=100.0)

    # Live broker -> time.sleep
    ex_live = _make_bare_executor(is_backtesting=False)
    with patch.object(se_mod.time, "sleep") as mock_sleep:
        ex_live.safe_sleep(0.25)
    mock_sleep.assert_called_once_with(0.25)


def test_build_backtest_progress_payload_branches():
    ex = _make_bare_executor(is_backtesting=True)

    # 1. data_source is None -> {}
    ex.broker.data_source = None
    assert ex._build_backtest_progress_payload() == {}

    # 2. throttle check with _last_logging_time recent (not capturing snapshot)
    ex.broker.data_source = SimpleNamespace(
        _show_progress_bar=False,
        log_backtest_progress_to_file=True,
        _last_logging_time=datetime.now(),
    )
    payload = ex._build_backtest_progress_payload()
    assert "positions" not in payload

    # 3. _last_logging_time raises exception -> should_capture_snapshot falls back to True
    class BadTime:
        def __rsub__(self, other):
            raise TypeError("bad sub")

    good_pos = SimpleNamespace(to_minimal_dict=lambda: {"symbol": "SPY", "qty": 1})
    bad_pos = SimpleNamespace(to_minimal_dict=MagicMock(side_effect=RuntimeError("bad pos")))
    active_ord = SimpleNamespace(is_active=lambda: True, to_minimal_dict=lambda: {"id": "o1"})
    inactive_ord = SimpleNamespace(is_active=lambda: False, to_minimal_dict=lambda: {"id": "o2"})

    ex.strategy.get_positions = MagicMock(return_value=[good_pos, bad_pos])
    ex.broker.data_source = SimpleNamespace(
        _show_progress_bar=False,
        log_backtest_progress_to_file=True,
        _last_logging_time=BadTime(),
    )
    # get_active_tracked_orders raises -> falls back to get_tracked_orders
    ex.broker.get_active_tracked_orders = MagicMock(side_effect=RuntimeError("boom"))
    ex.broker.get_tracked_orders = MagicMock(return_value=[active_ord, inactive_ord])

    payload = ex._build_backtest_progress_payload()
    assert payload["positions"] == [{"symbol": "SPY", "qty": 1}]
    assert payload["orders"] == [{"id": "o1"}]

    # 4. get_active_tracked_orders succeeds directly with empty list -> orders=None
    ex.broker.get_active_tracked_orders = MagicMock(return_value=[])
    ex.broker.data_source._last_logging_time = datetime.now() - timedelta(seconds=10)
    payload2 = ex._build_backtest_progress_payload()
    assert payload2["orders"] is None


# ---------------------------------------------------------------------------
# sync_broker, _index_orders_by_identifier, _get_all_order_identifiers
# ---------------------------------------------------------------------------

def test_sync_broker_idle_skip_queue_drain_and_rate_limit_fallbacks():
    # 1. Idle read skip
    ex = _make_bare_executor(is_backtesting=False)
    ex.broker.idle_read_skip_age = MagicMock(return_value=1.5)
    ex.sync_broker()
    ex.broker.sync_positions.assert_not_called()

    # 2. Orders queue non-empty drains + 429 rate limit with cached balances
    ex = _make_bare_executor(is_backtesting=False)
    ex.broker._orders_queue.put("ord1")

    def fake_sleep(_sec):
        if not ex.broker._orders_queue.empty():
            ex.broker._orders_queue.get()

    rate_err = RuntimeError("429 Rate Limit exceeded")
    rate_err.status_code = 429
    ex.broker._get_balances_at_broker = MagicMock(side_effect=rate_err)
    ex.broker._cached_balances = (250.0, 750.0, 1000.0)
    with patch.object(se_mod.time, "sleep", side_effect=fake_sleep):
        ex.sync_broker()
    ex.strategy._set_cash_position.assert_called_once_with(250.0)
    assert ex.strategy.portfolio_value == 1000.0
    ex.broker.sync_positions.assert_called_once()
    ex.broker.sync_orders.assert_called_once()

    # 3. 429 rate limit with NO cached balances -> retries and stops after max retries
    ex2 = _make_bare_executor(is_backtesting=False)
    ex2.broker._get_balances_at_broker = MagicMock(side_effect=rate_err)
    ex2.broker._cached_balances = None
    ex2.sync_broker()
    assert ex2.broker._get_balances_at_broker.call_count == 4


def test_index_orders_and_get_all_order_identifiers():
    o1 = SimpleNamespace(identifier="dup", child_orders=[])
    o2 = SimpleNamespace(identifier="dup", child_orders=[])
    o3 = SimpleNamespace(identifier="dup", child_orders=[])
    indexed = StrategyExecutor._index_orders_by_identifier([o1, o2, o3])
    assert indexed["dup"] == [o1, o2, o3]

    child = SimpleNamespace(identifier="c1")
    parent = SimpleNamespace(identifier="p1", child_orders=[child])
    ids = StrategyExecutor._get_all_order_identifiers([None, parent])
    assert ids == {"p1", "c1"}


# ---------------------------------------------------------------------------
# process_event
# ---------------------------------------------------------------------------

def test_process_event_all_branches():
    ex = _make_bare_executor(is_backtesting=False)
    ex._on_new_order = MagicMock()
    ex._on_canceled_order = MagicMock()
    ex._on_filled_order = MagicMock()
    ex._on_partially_filled_order = MagicMock()
    ex._on_error_order = MagicMock()

    # 1. Skip first iteration event with DEBUG enabled
    ex._live_iteration_callbacks_ready = False
    ex.strategy._first_iteration = True
    ex.process_event(ex.NEW_ORDER, {"order": "o1"}, skip_first_iteration_events=True)
    ex._on_new_order.assert_not_called()

    # 2. NEW_ORDER & CANCELED_ORDER
    ex._live_iteration_callbacks_ready = True
    ex.strategy._first_iteration = False
    ex.process_event(ex.NEW_ORDER, {"order": "o1"})
    ex._on_new_order.assert_called_once_with(order="o1")

    ex.process_event(ex.CANCELED_ORDER, {"order": "o2"})
    ex._on_canceled_order.assert_called_once_with(order="o2")

    # 3. FILLED_ORDER with parent order having invalid order_class string (ValueError branch)
    parent_bad_cls = SimpleNamespace(
        is_parent=lambda: True,
        order_class="INVALID_CLASS",
        asset=Asset("AAPL"),
    )
    ex.process_event(
        ex.FILLED_ORDER,
        {"position": None, "order": parent_bad_cls, "price": 100.0, "quantity": 1, "multiplier": 1},
    )
    ex.strategy._update_cash.assert_not_called()
    ex._on_filled_order.assert_called_once()

    # 4. PARTIALLY_FILLED_ORDER with parent order having invalid order_class string (ValueError + update_cash=False)
    ex.process_event(
        ex.PARTIALLY_FILLED_ORDER,
        {"position": None, "order": parent_bad_cls, "price": 100.0, "quantity": 1, "multiplier": 1},
    )
    ex.strategy._update_cash.assert_not_called()
    ex._on_partially_filled_order.assert_called_once()

    # 5. ERROR_ORDER
    ex.process_event(ex.ERROR_ORDER, {"order": "o3", "error": "rejected"})
    ex._on_error_order.assert_called_once_with(order="o3", error="rejected")

    # 6. Unknown event
    ex.process_event("UNKNOWN_EVENT", {"foo": "bar"})


# ---------------------------------------------------------------------------
# SMART_LIMIT refresh, replacement, and processing
# ---------------------------------------------------------------------------

def _make_smart_order(identifier="ord-1", side=Order.OrderSide.BUY, qty=10, limit_price=10.0, multileg=False):
    cfg = SmartLimitConfig(preset=SmartLimitPreset.FAST, step_seconds=5, final_hold_seconds=10)
    asset = Asset("AAPL")
    order = Order(
        strategy="TestStrat",
        asset=asset,
        quantity=qty,
        side=side,
        order_type=Order.OrderType.SMART_LIMIT,
        limit_price=limit_price,
        smart_limit=cfg,
    )
    order.identifier = identifier
    order.status = Order.OrderStatus.OPEN
    if multileg:
        order.order_class = Order.OrderClass.MULTILEG
        leg1 = Order("TestStrat", Asset("AAPL"), qty, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=5.0)
        leg2 = Order("TestStrat", Asset("MSFT"), qty, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=3.0)
        leg1.identifier = f"{identifier}-L1"
        leg2.identifier = f"{identifier}-L2"
        order.child_orders = [leg1, leg2]
    return order


def test_refresh_smart_limit_order_cycle_and_child_parent_id_update():
    ex = _make_bare_executor(is_backtesting=False)

    # 1. Cycle in replaced_by -> hits while-else `return False`
    o_cycle = _make_smart_order("id-1")
    obs_cycle = SimpleNamespace(identifier="id-1", status=Order.OrderStatus.REPLACED, replaced_by="id-1")
    ex.broker._pull_order = MagicMock(return_value=obs_cycle)
    ex.broker._apply_direct_order_observation = MagicMock()
    assert ex._refresh_smart_limit_order(o_cycle) is False

    # 2. Valid replacement chain updates order.identifier AND child.parent_identifier
    o_multi = _make_smart_order("id-a", multileg=True)
    obs1 = SimpleNamespace(identifier="id-a", status=Order.OrderStatus.REPLACED, replaced_by="id-b")
    obs2 = SimpleNamespace(identifier="id-b", status=Order.OrderStatus.OPEN, replaced_by=None)
    ex.broker._pull_order = MagicMock(side_effect=[obs1, obs2])
    assert ex._refresh_smart_limit_order(o_multi) is True
    assert o_multi.identifier == "id-b"
    assert all(c.parent_identifier == "id-b" for c in o_multi.child_orders)


def test_advance_smart_limit_replacement_edge_branches():
    ex = _make_bare_executor(is_backtesting=False)
    now = 1000.0

    # 1. cancel_order raises exception and order not closed -> logs and returns
    o1 = _make_smart_order("r1")
    o1._smart_limit_state = {"created_at": now - 10, "steps": 3, "step_seconds": 10, "final_hold_seconds": 20}
    ex.broker.cancel_order = MagicMock(side_effect=RuntimeError("cancel boom"))
    ex._refresh_smart_limit_order = MagicMock(return_value=False)
    intent1 = {"order": o1, "price": 10.5, "order_type": None, "multileg": False}
    ex._smart_limit_pending_replacements[id(o1)] = intent1
    ex._advance_smart_limit_replacement(intent1, now)
    assert id(o1) in ex._smart_limit_pending_replacements

    # 2. Order closed & canceled, but not confirmed (pull_order exists and refresh returns False) -> returns early
    o2 = _make_smart_order("r2")
    o2._smart_limit_state = {"created_at": now - 10, "steps": 3, "step_seconds": 10, "final_hold_seconds": 20}
    o2.status = Order.OrderStatus.CANCELED
    o2._closed_event.set()
    ex.broker._pull_order = MagicMock(return_value=None)
    ex._refresh_smart_limit_order = MagicMock(return_value=False)
    intent2 = {"order": o2, "price": 10.5, "order_type": None, "multileg": False}
    ex._smart_limit_pending_replacements[id(o2)] = intent2
    ex._advance_smart_limit_replacement(intent2, now)
    assert id(o2) in ex._smart_limit_pending_replacements

    # 3. Past deadline -> pops pending intent and returns
    o3 = _make_smart_order("r3")
    o3._smart_limit_state = {"created_at": now - 500, "steps": 2, "step_seconds": 5, "final_hold_seconds": 10}
    o3.status = Order.OrderStatus.CANCELED
    o3._closed_event.set()
    ex._refresh_smart_limit_order = MagicMock(return_value=True)
    intent3 = {"order": o3, "price": 10.5, "order_type": None, "multileg": False}
    ex._smart_limit_pending_replacements[id(o3)] = intent3
    ex._advance_smart_limit_replacement(intent3, now)
    assert id(o3) not in ex._smart_limit_pending_replacements

    # 4. Multileg asymmetric child fill -> returns without submitting
    o4 = _make_smart_order("r4", qty=10, multileg=True)
    o4._smart_limit_state = {"created_at": now - 5, "steps": 3, "step_seconds": 10, "final_hold_seconds": 20}
    o4.status = Order.OrderStatus.CANCELED
    o4._closed_event.set()
    o4.child_orders[0].filled_quantity = 5  # asymmetric!
    intent4 = {"order": o4, "price": 2.0, "order_type": "debit", "multileg": True}
    ex._smart_limit_pending_replacements[id(o4)] = intent4
    ex._advance_smart_limit_replacement(intent4, now)
    ex.broker.submit_orders.assert_not_called()

    # 5. Multileg submit_orders returns None -> hits `if replacement is None: return`
    o5 = _make_smart_order("r5", qty=10, multileg=True)
    o5._smart_limit_state = {"created_at": now - 5, "steps": 3, "step_seconds": 10, "final_hold_seconds": 20}
    o5.status = Order.OrderStatus.CANCELED
    o5._closed_event.set()
    ex.broker.submit_orders = MagicMock(return_value=None)
    intent5 = {"order": o5, "price": 2.0, "order_type": "debit", "multileg": True}
    ex._smart_limit_pending_replacements[id(o5)] = intent5
    ex._advance_smart_limit_replacement(intent5, now)
    assert intent5["submission_attempted"] is True


def test_process_smart_limit_orders_backtesting_and_locked_branches():
    # Backtesting broker immediately returns
    ex_bt = _make_bare_executor(is_backtesting=True)
    ex_bt._process_smart_limit_orders_locked = MagicMock()
    ex_bt._process_smart_limit_orders()
    ex_bt._process_smart_limit_orders_locked.assert_not_called()

    ex = _make_bare_executor(is_backtesting=False)
    ex._refresh_smart_limit_order = MagicMock(return_value=True)
    now = time.monotonic()

    # 1. cancel_requested with interval elapsed -> refreshes
    o_cr = _make_smart_order("cr")
    o_cr._smart_limit_state = {"cancel_requested": True, "cancel_refresh_at": now - 10}

    # 2. Corrupt state: steps=0 (<=0), step_seconds="bad" (ValueError -> except branch)
    o_bad1 = _make_smart_order("b1")
    o_bad1._smart_limit_state = {"created_at": now, "step_index": 0, "steps": 0, "step_seconds": 5, "final_hold_seconds": 10}
    o_bad2 = _make_smart_order("b2")
    o_bad2._smart_limit_state = {"created_at": now, "step_index": 0, "steps": "nan", "step_seconds": "nan", "final_hold_seconds": 10}

    # 3. modify_uncertain: refresh returns False -> continue
    o_mu1 = _make_smart_order("mu1")
    o_mu1._smart_limit_state = {
        "created_at": now - 100, "step_index": 0, "steps": 2, "step_seconds": 5, "final_hold_seconds": 5,
        "modify_uncertain": True, "modify_refresh_at": now - 10,
    }

    # 4. modify_uncertain: status is pending_replace -> continue
    o_mu2 = _make_smart_order("mu2")
    o_mu2.status = Order.OrderStatus.OPEN
    o_mu2._smart_limit_state = {
        "created_at": now - 100, "step_index": 0, "steps": 2, "step_seconds": 5, "final_hold_seconds": 5,
        "modify_uncertain": True, "modify_refresh_at": now - 10,
    }

    # 5. modify_uncertain past deadline -> pops modify_uncertain & proceeds to cancel
    o_mu3 = _make_smart_order("mu3")
    o_mu3._smart_limit_state = {
        "created_at": now - 100, "step_index": 0, "steps": 2, "step_seconds": 5, "final_hold_seconds": 5,
        "modify_uncertain": True, "modify_refresh_at": now - 10,
    }

    # 6. cancel_failures >= 3 -> continues without canceling again
    o_cf = _make_smart_order("cf")
    o_cf._smart_limit_state = {
        "created_at": now - 100, "step_index": 1, "steps": 2, "step_seconds": 5, "final_hold_seconds": 5,
        "cancel_failures": 3, "cancel_retry_at": now - 10,
    }

    def refresh_side(o):
        if o is o_mu1:
            return False
        if o is o_mu2:
            o.status = "pending_replace"
            return True
        return True

    ex._refresh_smart_limit_order = MagicMock(side_effect=refresh_side)
    ex.broker.get_active_tracked_orders = MagicMock(return_value=[o_cr, o_bad1, o_bad2, o_mu1, o_mu2, o_mu3, o_cf])
    ex._process_smart_limit_orders()
    assert o_bad1._smart_limit_state["steps"] >= 1
    assert o_bad2._smart_limit_state["steps"] >= 1
    assert "modify_uncertain" not in o_mu3._smart_limit_state
    ex.broker.cancel_order.assert_called_once_with(o_mu3)


def test_process_smart_limit_multileg_and_single_leg_skip_and_modify():
    ex = _make_bare_executor(is_backtesting=False)
    now = time.monotonic()

    # Multileg 1: current_type is None -> set to target_type; target_price matches limit_price -> continue
    ml_same = _make_smart_order("ml1", qty=1, limit_price=3.0, multileg=True)
    ml_same._smart_limit_state = {"created_at": now - 8, "step_index": 0, "steps": 3, "step_seconds": 5, "final_hold_seconds": 10}

    # Multileg 2: target_type == "even" and current_type == "even" -> continue
    ml_even = _make_smart_order("ml2", qty=1, limit_price=0.0, multileg=True)
    ml_even._smart_limit_state = {
        "created_at": now - 8, "step_index": 0, "steps": 3, "step_seconds": 5, "final_hold_seconds": 10,
        "multileg_order_type": "even",
    }

    # Multileg 3: modify_order succeeds -> updates limit_price and continues
    ml_mod = _make_smart_order("ml3", qty=1, limit_price=1.0, multileg=True)
    ml_mod._smart_limit_state = {
        "created_at": now - 8, "step_index": 0, "steps": 3, "step_seconds": 5, "final_hold_seconds": 10,
        "multileg_order_type": "debit",
    }

    # Multileg 4: Tradier even -> target_price=None, current_type="debit" -> replace; and current_type="even" -> continue
    ml_tradier = _make_smart_order("ml4", qty=1, limit_price=0.5, multileg=True)
    ml_tradier._smart_limit_state = {
        "created_at": now - 8, "step_index": 0, "steps": 3, "step_seconds": 5, "final_hold_seconds": 10,
        "multileg_order_type": "debit",
    }

    # Single leg: target_price == order.limit_price -> continue
    sl_same = _make_smart_order("sl1", qty=1, limit_price=10.75)
    sl_same._smart_limit_state = {"created_at": now - 8, "step_index": 0, "steps": 3, "step_seconds": 5, "final_hold_seconds": 10}

    def fake_quote(asset, quote=None, exchange=None):
        if asset.symbol == "AAPL":
            return SimpleNamespace(bid=10.0, ask=11.0)
        return SimpleNamespace(bid=7.5, ask=8.5)

    ex.strategy.get_quote = MagicMock(side_effect=fake_quote)
    ex.broker.get_active_tracked_orders = MagicMock(return_value=[ml_same, ml_mod, sl_same])
    ex._process_smart_limit_orders()
    assert ml_same._smart_limit_state["multileg_order_type"] == "debit"
    ex.broker.modify_order.assert_called_once()
    assert ml_mod.limit_price == pytest.approx(3.0)

    # Even multileg test (buy bid=5/ask=5, sell bid=5/ask=5 -> net 0 -> even)
    ex2 = _make_bare_executor(is_backtesting=False)
    ex2.strategy.get_quote = MagicMock(return_value=SimpleNamespace(bid=5.0, ask=5.0))
    ex2.broker.get_active_tracked_orders = MagicMock(return_value=[ml_even])
    ex2._process_smart_limit_orders()
    ex2.broker.modify_order.assert_not_called()

    # Multileg target_price is None with current_type == target_type ("even" skipped above; test debit with target_price forced None via Tradier)
    ex3 = _make_bare_executor(is_backtesting=False)
    ex3.broker.name = "tradier"
    ex3.strategy.get_quote = MagicMock(return_value=SimpleNamespace(bid=5.0, ask=5.0))
    ex3._advance_smart_limit_replacement = MagicMock()
    ex3.broker.get_active_tracked_orders = MagicMock(return_value=[ml_tradier])
    ex3._process_smart_limit_orders()
    assert id(ml_tradier) in ex3._smart_limit_pending_replacements


# ---------------------------------------------------------------------------
# stop, _trace_stats, _record_backtest_milestone, _initialize, priority drains, prefetch
# ---------------------------------------------------------------------------

def test_stop_trace_stats_milestone_and_initialize_fallbacks():
    ex = _make_bare_executor(is_backtesting=True)
    ex._on_abrupt_closing = MagicMock()
    ex.stop()
    assert ex.stop_event.is_set()
    ex._on_abrupt_closing.assert_called_once()

    # _trace_stats resilient when to_minimal_dict and float(quantity) raise
    bad_asset = SimpleNamespace(to_minimal_dict=MagicMock(side_effect=RuntimeError("no dict")))
    bad_pos = SimpleNamespace(asset=bad_asset, quantity="not_a_number")
    ex.strategy.get_positions = MagicMock(return_value=[bad_pos])
    ex.strategy.get_portfolio_value = MagicMock(return_value=100.0)
    ex.strategy.trace_stats = MagicMock(return_value={"custom": 1})
    ex.strategy._append_row = MagicMock()
    ex.strategy._update_portfolio_value = MagicMock(return_value=100.0)
    ex.strategy._format_stats_row = None
    ex._trace_stats(context={"a": 1}, snapshot_before={"portfolio_value": 100.0})
    ex.strategy._append_row.assert_called_once()

    # _record_backtest_milestone swallows exceptions
    ex.broker.data_source = SimpleNamespace(record_runtime_milestone=MagicMock(side_effect=RuntimeError("fail")))
    ex._record_backtest_milestone("init_done")

    # _initialize with callable object (no __code__ -> _getfullargspec fallback) + bad data_source
    class InitCallable:
        called_with = None

        def __call__(self, foo=1):
            self.called_with = foo

    init_obj = InitCallable()
    ex.strategy.initialize = init_obj
    ex.strategy.parameters = {"foo": 99}
    ex.strategy.sleeptime = "1D"

    # Make setattr fail on data_source to hit L1507-L1508
    class ReadOnlyDS:
        @property
        def _effective_day_mode(self):
            return False

        @_effective_day_mode.setter
        def _effective_day_mode(self, _v):
            raise RuntimeError("readonly")

    ex.broker.data_source = ReadOnlyDS()
    ex.stop_event.clear()
    ex._initialize()
    assert init_obj.called_with == 99


def test_priority_drain_empty_and_prefetch_live_quotes():
    ex = _make_bare_executor(is_backtesting=False)

    # _prefetch_live_quotes calls prefetch and logs warning on error
    good_src = SimpleNamespace(prefetch_quotes=MagicMock())
    bad_src = SimpleNamespace(prefetch_quotes=MagicMock(side_effect=RuntimeError("net err")))
    ex.broker.data_source = good_src
    ex.broker.option_source = bad_src
    ex._prefetch_live_quotes()
    good_src.prefetch_quotes.assert_called_once()

    # _run_live_trading_iteration_with_priority_drains hits Empty in worker wait loop
    drain_seen = threading.Event()

    def slow_body():
        drain_seen.wait(timeout=2.0)

    pq_calls = {"n": 0}

    def pq_side():
        pq_calls["n"] += 1
        if pq_calls["n"] == 2:
            drain_seen.set()
            raise Empty()

    ex.process_queue = MagicMock(side_effect=pq_side)
    ex._process_smart_limit_orders = MagicMock()
    try:
        with patch.object(se_mod, "_PRIORITY_DRAIN_INTERVAL_SECONDS", 0.005):
            ex._run_live_trading_iteration_with_priority_drains(slow_body)
    finally:
        drain_seen.set()
    assert pq_calls["n"] >= 2


# ---------------------------------------------------------------------------
# _on_trading_iteration_body, gracefully_exit, _on_filled_order, _on_error_order
# ---------------------------------------------------------------------------

def test_on_trading_iteration_body_live_tz_speed_overrun_heartbeat_and_run_once_error():
    ex = _make_bare_executor(is_backtesting=False)
    ex._on_trading_iteration_callable = MagicMock()
    ex.strategy.on_trading_iteration = ex._on_trading_iteration_callable
    ex.strategy._update_portfolio_value = MagicMock()
    ex.strategy._log_cash_position = MagicMock()
    ex.strategy._log_positions = MagicMock()
    ex.strategy._first_iteration = False
    speed_rec = SimpleNamespace(iteration=MagicMock(), maybe_emit=MagicMock())
    ex.broker._speed_summary = MagicMock(return_value=speed_rec)
    ex.sync_broker = MagicMock()
    ex.process_queue = MagicMock()
    ex._prefetch_live_quotes = MagicMock()
    ex._run_live_trading_iteration_with_priority_drains = lambda fn: fn()
    ex.get_next_ap_scheduler_run_time = MagicMock(return_value=datetime(2025, 1, 2, 15, 5, tzinfo=timezone.utc))

    class AwareDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc)

    # 1. Aware start_dt/end_dt + next_run_time + overrun warning + speed recorder
    with patch.object(se_mod, "datetime", AwareDatetime), patch.object(se_mod, "_ITERATION_OVERRUN_WARN_SECONDS", -1.0):
        ex._on_trading_iteration_body()
    speed_rec.iteration.assert_called_once()
    speed_rec.maybe_emit.assert_called_once()

    # 2. Naive end_dt with next_run_time
    ex.cron_count = 0
    ex._on_trading_iteration_body()

    # 3. Aware end_dt with next_run_time = None
    ex.cron_count = 0
    ex.get_next_ap_scheduler_run_time = MagicMock(return_value=None)
    with patch.object(se_mod, "datetime", AwareDatetime):
        ex._on_trading_iteration_body()

    # 4. Exception during _run_once_requested re-raises and sets self.exception
    ex.cron_count = 0
    ex._run_once_requested = True
    ex._on_trading_iteration_callable = MagicMock(side_effect=ValueError("iter boom"))
    with pytest.raises(ValueError, match="iter boom"):
        ex._on_trading_iteration_body()
    assert isinstance(ex.exception, ValueError)


def test_gracefully_exit_scheduler_shutdown_error():
    ex = _make_bare_executor(is_backtesting=True)
    bad_sched = SimpleNamespace(running=True, shutdown=MagicMock(side_effect=RuntimeError("sched boom")))
    ex.scheduler = bad_sched
    ex.strategy._analysis = {}
    ex._on_strategy_end = MagicMock()
    ex.gracefully_exit()
    assert ex.scheduler is None
    ex.strategy._dump_stats.assert_called_once()


def test_on_filled_order_and_on_error_order_gaps():
    # 1. Foreign order skipped with INFO enabled
    ex = _make_bare_executor(is_backtesting=False)
    ex._owns_order_event = MagicMock(return_value=False)
    foreign = SimpleNamespace(identifier="f1", strategy="Other", tag="t", asset=Asset("AAPL"))
    ex._on_filled_order(None, foreign, 100.0, 1, 1)

    # 2. Backtesting _filled_order_callback invoked
    ex_bt = _make_bare_executor(is_backtesting=True)
    ex_bt._owns_order_event = MagicMock(return_value=True)
    cb = MagicMock()
    ex_bt.strategy._filled_order_callback = cb
    ex_bt.strategy.on_filled_order = MagicMock()
    o_bt = _make_smart_order("bt1")
    ex_bt._on_filled_order(None, o_bt, 10.0, 2, 1)
    cb.assert_called_once()

    # 3. Live order: un-floatable portfolio_value + multileg with asset=None & child_orders
    ex_live = _make_bare_executor(is_backtesting=False)
    ex_live._owns_order_event = MagicMock(return_value=True)
    ex_live.strategy.on_filled_order = MagicMock()
    ex_live.strategy.send_message_to_discord = MagicMock()
    ex_live.strategy.portfolio_value = "bad_float"
    ex_live._persist_variables_after_order_event = MagicMock()
    ml_order = _make_smart_order("ml-fill", multileg=True)
    ml_order.asset = None
    ex_live._on_filled_order(None, ml_order, 2.5, 1, 1)
    ex_live.strategy.on_filled_order.assert_called_once()

    # 4. _on_error_order with no user handler -> logs error
    ex_live._owns_order_event = MagicMock(return_value=True)
    ex_live.strategy.on_error_order = None
    ex_live._on_error_order(ml_order, RuntimeError("bad order"))


# ---------------------------------------------------------------------------
# _seconds_to_sleeptime_count, _advance_to_next_trading_day, _strategy_sleep,
# _process_pandas_daily_data, _should_continue_trading_loop, _calculate_should_we_stop
# ---------------------------------------------------------------------------

def test_timing_loop_and_sleep_helpers():
    ex = _make_bare_executor(is_backtesting=False)

    with pytest.raises(ValueError, match="The unit must be"):
        StrategyExecutor._seconds_to_sleeptime_count(60, "X")

    # _advance_to_next_trading_day: live -> True
    assert ex._advance_to_next_trading_day() is True

    # backtesting: should_continue False -> False
    ex.strategy.is_backtesting = True
    ex.broker.should_continue = MagicMock(return_value=False)
    assert ex._advance_to_next_trading_day() is False

    # backtesting: await_market_to_open raises -> False
    ex.broker.should_continue = MagicMock(return_value=True)
    ex.broker.data_source = SimpleNamespace(datetime_end=datetime(2025, 1, 10, tzinfo=timezone.utc))
    ex.strategy.await_market_to_open = MagicMock(side_effect=RuntimeError("no more days"))
    assert ex._advance_to_next_trading_day() is False

    # _strategy_sleep: time_to_close=None + live market closed -> False
    ex_live = _make_bare_executor(is_backtesting=False)
    ex_live.broker.get_time_to_close = MagicMock(return_value=None)
    ex_live.broker.market = "NASDAQ"
    ex_live._is_continuous_market = MagicMock(return_value=False)
    assert ex_live._strategy_sleep() is False

    # _strategy_sleep: should_continue=False -> False
    ex_live.stop_event.set()
    assert ex_live._strategy_sleep() is False

    # _process_pandas_daily_data: no future dates -> sets stop_event and returns
    ex_pd = _make_bare_executor(is_backtesting=True)
    dates = pd.DatetimeIndex([pd.Timestamp("2025-01-02")])
    ex_pd.broker.data_source = SimpleNamespace(_date_index=dates, _iter_count=None)
    ex_pd.broker.datetime = pd.Timestamp("2025-01-05")
    ex_pd._process_pandas_daily_data()
    assert ex_pd.stop_event.is_set()

    # _should_continue_trading_loop all False branches + True
    ex_loop = _make_bare_executor(is_backtesting=False)
    assert ex_loop._should_continue_trading_loop([], False, False) is False
    ex_loop.broker.should_continue = MagicMock(return_value=False)
    assert ex_loop._should_continue_trading_loop(["j1"], False, False) is False
    ex_loop.broker.should_continue = MagicMock(return_value=True)
    ex_loop.stop_event.set()
    assert ex_loop._should_continue_trading_loop(["j1"], False, False) is False
    ex_loop.stop_event.clear()
    assert ex_loop._should_continue_trading_loop(["j1"], False, True) is False
    assert ex_loop._should_continue_trading_loop(["j1"], True, True) is True

    # _calculate_should_we_stop when time_to_close is None -> False
    ex_loop.broker.get_time_to_close = MagicMock(return_value=None)
    assert ex_loop._calculate_should_we_stop() is False

    # get_next_ap_scheduler_run_time with non-BackgroundScheduler -> None
    ex_loop.scheduler = object()
    assert ex_loop.get_next_ap_scheduler_run_time() is None

    # _run_live_once raises for backtesting
    ex_bt = _make_bare_executor(is_backtesting=True)
    with pytest.raises(RuntimeError, match="only supported for live"):
        ex_bt._run_live_once()


# ---------------------------------------------------------------------------
# _run_trading_session & run()
# ---------------------------------------------------------------------------

def test_run_trading_session_branches():
    # 1. Live non-continuous setup fails with stop_event=None -> calls time.sleep(1)
    ex1 = _make_bare_executor(is_backtesting=False)
    ex1._is_continuous_market = MagicMock(return_value=False)
    ex1._is_pandas_daily_data_source = MagicMock(return_value=False)
    ex1._setup_market_session = MagicMock(return_value=False)
    ex1.stop_event = None
    with patch.object(se_mod.time, "sleep") as mock_sleep:
        ex1._run_trading_session()
    mock_sleep.assert_called_once_with(1)

    # 2. Live continuous: existing alive check_queue_thread cleanup, cloud update error,
    #    scheduler=None recreate, then _should_continue_trading_loop returns False -> breaks
    ex2 = _make_bare_executor(is_backtesting=False)
    ex2._is_continuous_market = MagicMock(return_value=True)
    ex2._is_pandas_daily_data_source = MagicMock(return_value=False)
    ex2._calculate_should_we_stop = MagicMock(return_value=False)
    ex2.strategy.send_update_to_cloud = MagicMock(side_effect=RuntimeError("cloud down"))
    ex2.get_next_ap_scheduler_run_time = MagicMock(return_value=None)

    fake_old_thread = SimpleNamespace(is_alive=lambda: True, join=MagicMock())
    ex2.check_queue_thread = fake_old_thread

    fake_sched = SimpleNamespace(get_jobs=MagicMock(return_value=[]))
    setup_calls = {"n": 0}

    def fake_setup_sched():
        setup_calls["n"] += 1
        # First call leaves scheduler None so loop hits recreate path; second sets fake_sched
        ex2.scheduler = None if setup_calls["n"] == 1 else fake_sched

    ex2._setup_live_trading_scheduler = fake_setup_sched
    ex2.check_queue = lambda: None  # immediate exit thread
    ex2.stop_event = threading.Event()
    # After breaking loop with empty jobs, mark stop_event so it returns cleanly without await_market_to_close
    orig_should = ex2._should_continue_trading_loop

    def stop_on_check(jobs, is_cont, stop_flag):
        res = orig_should(jobs, is_cont, stop_flag)
        ex2.stop_event.set()
        return res

    ex2._should_continue_trading_loop = stop_on_check
    ex2._run_trading_session()
    fake_old_thread.join.assert_called_once()
    assert setup_calls["n"] == 2
    ex2.check_queue_thread.join(timeout=2.0)

    # 3. Backtesting end-of-window comparison raises exception -> swallowed and falls through to await_market_to_close
    ex3 = _make_bare_executor(is_backtesting=True)
    ex3._is_continuous_market = MagicMock(return_value=True)
    ex3._is_pandas_daily_data_source = MagicMock(return_value=False)
    ex3._run_backtesting_loop = MagicMock()
    ex3._before_market_closes = MagicMock()
    ex3._after_market_closes = MagicMock()
    ex3.broker.data_source = SimpleNamespace(datetime_end="not-comparable")
    ex3._run_trading_session()
    ex3.strategy.await_market_to_close.assert_called()
    ex3._after_market_closes.assert_called_once()


def test_run_calendar_fallback_crash_handling_and_loop_exits():
    # 1. Backtesting calendar fallback when start/end missing AND continuous market break
    ex1 = _make_bare_executor(is_backtesting=True)
    ex1._initialize = MagicMock()
    ex1._is_continuous_market = MagicMock(return_value=True)
    ex1._is_pandas_daily_data_source = MagicMock(return_value=False)
    ex1._run_trading_session = MagicMock()
    ex1._on_strategy_end = MagicMock()
    with patch.object(se_mod, "get_trading_days", return_value=pd.DataFrame()) as mock_gtd:
        assert ex1.run() is True
    mock_gtd.assert_called_once_with("NASDAQ")
    ex1._run_trading_session.assert_called_once()

    # 2. Backtesting calendar exception fallback + pandas daily stop_event break
    ex2 = _make_bare_executor(is_backtesting=True)
    ex2._initialize = MagicMock()
    ex2._is_continuous_market = MagicMock(return_value=False)
    ex2._is_pandas_daily_data_source = MagicMock(return_value=True)
    ex2.broker.datetime_start = "bad_start"
    ex2.broker.datetime_end = "bad_end"
    ex2._on_strategy_end = MagicMock()

    def session_sets_stop():
        ex2.stop_event.set()

    ex2._run_trading_session = session_sets_stop
    with patch.object(se_mod, "get_trading_days", return_value=pd.DataFrame()):
        assert ex2.run() is True

    # 3. Live crash inside _run_trading_session where _on_bot_crash ALSO raises & stop_event is None -> sleeps 1s then exits
    ex3 = _make_bare_executor(is_backtesting=False)
    ex3._initialize = MagicMock()
    ex3._initialize_live_market_calendars = MagicMock()
    ex3._is_continuous_market = MagicMock(return_value=True)
    ex3._is_pandas_daily_data_source = MagicMock(return_value=False)
    ex3._on_strategy_end = MagicMock()
    ex3.stop_event = None
    calls = {"n": 0}

    def crashing_session():
        calls["n"] += 1
        raise RuntimeError("session crash")

    def crashing_hook(_e):
        ex3.broker.should_continue = MagicMock(return_value=False)
        raise RuntimeError("hook crash")

    ex3._run_trading_session = crashing_session
    ex3._on_bot_crash = crashing_hook
    # Need should_continue property to work when stop_event is None
    ex3.stop_event = None
    with patch.object(StrategyExecutor, "should_continue", new_callable=lambda: property(lambda self: True)):
        with patch.object(se_mod.time, "sleep") as mock_sleep:
            assert ex3.run() is True
    mock_sleep.assert_called_once_with(1)

    # 4. Outer exception in run() (from _initialize) where _on_bot_crash ALSO raises -> returns False
    ex4 = _make_bare_executor(is_backtesting=True)
    ex4._initialize = MagicMock(side_effect=RuntimeError("init boom"))
    ex4._on_bot_crash = MagicMock(side_effect=RuntimeError("outer hook boom"))
    assert ex4.run() is False
    assert isinstance(ex4.exception, RuntimeError)
