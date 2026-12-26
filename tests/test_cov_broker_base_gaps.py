"""Targeted offline unit tests closing base Broker coverage gaps in lumibot/brokers/broker.py."""

from __future__ import annotations

import datetime as dt
import queue
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

import lumibot.brokers.broker as broker_mod
from lumibot.brokers.broker import (
    ORDER_NATIVE,
    ORDER_SIMULATED,
    ORDER_UNKNOWN,
    ORDER_UNSUPPORTED,
    Broker,
    LumibotBrokerAPIError,
    OrderSupport,
)
from lumibot.entities import Asset, CashEvent, Order, Position
from lumibot.trading_builtins import SafeList


@pytest.fixture(autouse=True)
def _block_network(monkeypatch):
    def _reject(*_args, **_kwargs):
        raise AssertionError("Offline broker unit tests must not perform network I/O")

    monkeypatch.setattr("httpx.Client.send", _reject)
    monkeypatch.setattr("requests.sessions.Session.send", _reject)
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
    monkeypatch.setenv("LUMIBOT_DISABLE_DOTENV", "1")


class DummyDataSource:
    def __init__(self, now=None):
        self._now = now or dt.datetime(2025, 6, 15, 14, 30, tzinfo=dt.timezone.utc)
        self._datetime = self._now
        self._chain_constraints = {}
        self.chains_response = {}
        self.strikes_response = [90.0, 100.0, 110.0]
        self.greeks_query_response = None
        self.greeks_calc_response = {"delta": 0.5}
        self.last_price_value = 123.45
        self.last_prices_value = {"AAPL": 123.45}

    def get_datetime(self):
        return self._now

    def get_chains(self, asset):
        return self.chains_response

    def get_strikes(self, asset):
        return list(self.strikes_response)

    def query_greeks(self, asset):
        return self.greeks_query_response

    def calculate_greeks(self, asset, asset_price, underlying_price, risk_free_rate):
        return self.greeks_calc_response

    def get_last_price(self, asset, quote=None, exchange=None):
        return self.last_price_value

    def get_last_prices(self, assets, quote=None, exchange=None):
        return self.last_prices_value


class DummyBroker(Broker):
    NAME = "DummyBroker"

    def __init__(self, *, is_backtesting=False, data_source=None, option_source=None, config=None, cleanup_config=None, connect_stream=False, start_orders_thread=False):
        self.IS_BACKTESTING_BROKER = is_backtesting
        self.submitted = []
        self.canceled = []
        self.modified = []
        self.pulled_orders = []
        self.pulled_order_by_id = {}
        self.pulled_positions = []
        self.parsed_orders_fn = None
        self.stream_obj = None
        super().__init__(
            name=self.NAME,
            connect_stream=connect_stream,
            data_source=data_source or DummyDataSource(),
            option_source=option_source,
            config=config,
            cleanup_config=cleanup_config,
            start_orders_thread=start_orders_thread,
        )

    def cancel_order(self, order):
        self.canceled.append(order)

    def _modify_order(self, order, limit_price=None, stop_price=None, quantity=None):
        self.modified.append((order, limit_price, stop_price, quantity))

    def _submit_order(self, order):
        if not order.identifier:
            order.identifier = f"ord-{len(self.submitted) + 1}"
        order.status = Order.OrderStatus.NEW
        self.submitted.append(order)
        return order

    def _get_balances_at_broker(self, quote_asset, strategy):
        return (10000.0, 0.0, 10000.0)

    def get_historical_account_value(self):
        return {}

    def _get_stream_object(self):
        return self.stream_obj

    def _register_stream_events(self):
        self._registered_stream = True

    def _run_stream(self):
        self._ran_stream = True

    def _pull_positions(self, strategy):
        return list(self.pulled_positions)

    def _pull_position(self, strategy, asset):
        for p in self.pulled_positions:
            if p.asset == asset:
                return p
        return None

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        if self.parsed_orders_fn is not None:
            return self.parsed_orders_fn(response, strategy_name, strategy_object)
        if isinstance(response, Order):
            return response
        if isinstance(response, dict) and response.get("id"):
            return Order(
                strategy_name,
                Asset(response.get("symbol", "AAPL")),
                response.get("qty", 1),
                response.get("side", "buy"),
                identifier=response["id"],
            )
        return None

    def _pull_broker_order(self, identifier):
        val = self.pulled_order_by_id.get(identifier)
        if isinstance(val, Exception):
            raise val
        return val

    def _pull_broker_all_orders(self):
        return list(self.pulled_orders)


class DummySubscriber:
    NEW_ORDER = "new"
    CANCELED_ORDER = "canceled"
    PARTIALLY_FILLED_ORDER = "partial_fill"
    FILLED_ORDER = "fill"
    ERROR_ORDER = "error"

    def __init__(self, name="strat", strategy=None, quote_asset=None):
        self.name = name
        self.strategy = strategy
        self.quote_asset = quote_asset
        self.events = []

    def add_event(self, event_type, payload):
        self.events.append((event_type, payload))


# ---------------------------------------------------------------------------
# 1. Lazy exports, OrderSupport, abstract base stubs
# ---------------------------------------------------------------------------


def test_lazy_exports_and_order_support():
    quote_cls = broker_mod._quote_class()
    assert quote_cls.__name__ == "Quote"
    # Remove cached global if already populated to exercise __getattr__
    broker_mod.__dict__.pop("Quote", None)
    assert broker_mod.__getattr__("Quote") is quote_cls
    with pytest.raises(AttributeError):
        broker_mod.__getattr__("DefinitelyNotAnExport")

    sup_native = OrderSupport(ORDER_NATIVE, "native")
    sup_sim = OrderSupport(ORDER_SIMULATED, "sim")
    sup_unsup = OrderSupport(ORDER_UNSUPPORTED, "no")
    sup_unk = OrderSupport(ORDER_UNKNOWN, "?")
    assert sup_native.native is True
    assert sup_native.simulated is False
    assert sup_native.supported is True
    assert sup_sim.simulated is True
    assert sup_sim.supported is True
    assert sup_unsup.supported is False
    assert sup_unk.supported is None
    assert "OrderSupport(" in repr(sup_native)


def test_broker_abstract_base_method_bodies():
    b = DummyBroker()
    asset = Asset("AAPL")
    order = Order("strat", asset, 1, "buy")
    assert Broker.cancel_order(b, order) is None
    assert Broker._modify_order(b, order) is None
    assert Broker._submit_order(b, order) is None
    assert Broker._get_balances_at_broker(b, Asset("USD", asset_type="forex"), "strat") is None
    assert Broker.get_historical_account_value(b) is None
    assert Broker._get_stream_object(b) is None
    assert Broker._register_stream_events(b) is None
    assert Broker._run_stream(b) is None
    assert Broker._pull_positions(b, "strat") is None
    assert Broker._pull_position(b, "strat", asset) is None
    assert Broker._parse_broker_order(b, {}, "strat") is None
    assert Broker._pull_broker_order(b, "id") is None
    assert Broker._pull_broker_all_orders(b) is None


# ---------------------------------------------------------------------------
# 2. Cash events, corporate action events, __init__ market inference
# ---------------------------------------------------------------------------


def test_record_cash_and_corporate_action_events(monkeypatch):
    b = DummyBroker()
    ce = CashEvent(
        event_id="ce-1",
        broker_name="dummy",
        broker_event_id="b-1",
        event_type="deposit",
        amount=100.0,
        currency="USD",
        occurred_at=dt.datetime(2025, 1, 2, tzinfo=dt.timezone.utc),
    )

    # Disabled log skips recording
    b._trade_event_log_enabled = False
    b.record_cash_event(ce)
    b.record_corporate_action_event(action_type="split", asset=Asset("AAPL"))
    assert len(b._trade_event_log_rows) == 0

    # Re-enable and validate error on non-CashEvent
    b._trade_event_log_enabled = True
    with pytest.raises(ValueError, match="cash_event must be a CashEvent"):
        b.record_cash_event("not-a-cash-event")  # type: ignore[arg-type]

    # Audit env fallback when _backtest_audit_enabled is None
    monkeypatch.setenv("LUMIBOT_BACKTEST_AUDIT", "true")
    b._backtest_audit_enabled = None
    b.record_cash_event(ce, strategy="s1", exchange="NYSE", reason="funding")
    assert isinstance(b._trade_event_log_rows[-1], dict)
    assert b._trade_event_log_rows[-1]["event_kind"] == "cash_event"

    # Corporate action: occurred_at=None using data_source.get_datetime() when _datetime is None
    b.data_source._datetime = None
    b.record_corporate_action_event(
        action_type="split",
        asset=Asset("AAPL"),
        strategy="s1",
        ratio=None,
        quantity_before=None,
        quantity_after=None,
        occurred_at=None,
    )
    row_dict = b._trade_event_log_rows[-1]
    assert isinstance(row_dict, dict)
    assert row_dict["cash_event_raw_subtype"] is None

    # Corporate action: fallback to datetime.now(timezone.utc) when data_source is None and non-audit tuple mode
    b._backtest_audit_enabled = False
    b.data_source = None
    b.record_corporate_action_event(
        action_type="split",
        asset=Asset("AAPL"),
        strategy="s1",
        ratio=2.0,
        quantity_before=10.0,
        quantity_after=20.0,
        occurred_at=None,
    )
    assert isinstance(b._trade_event_log_rows[-1], tuple)


def test_init_market_inference_ccxt_and_exception():
    class CcxtData(DummyDataSource):
        pass

    b_ccxt = DummyBroker(data_source=CcxtData())
    assert b_ccxt.market == "24/7"

    # Trigger exception inside auto-market inference try block
    class BadClassNameMeta(type):
        @property
        def __name__(cls):
            raise RuntimeError("boom")

    class BrokenNameDS(DummyDataSource, metaclass=BadClassNameMeta):
        pass

    b_err = DummyBroker(data_source=BrokenNameDS())
    assert b_err.market == "NASDAQ"


# ---------------------------------------------------------------------------
# 3. Order health, telemetry snapshot, runtime telemetry, calendars, config
# ---------------------------------------------------------------------------


def test_order_health_telemetry_and_runtime_telemetry(monkeypatch):
    b = DummyBroker(is_backtesting=False)
    o = Order("strat", Asset("AAPL"), 10, "buy", identifier="ord-1")
    o.status = Order.OrderStatus.NEW
    b._new_orders.append(o)

    # _record_order_feed(False) with active order triggers contradiction
    b._record_order_feed(False)
    snap = b._get_order_health().snapshot()
    assert snap["contradictions"]["order_feed_disconnected_with_open_orders"] == 1

    # _record_foreign_callback on live vs backtest
    b._record_foreign_callback()
    assert b._get_order_health().snapshot()["contradictions"]["unowned_order_callback"] == 1
    b_bt = DummyBroker(is_backtesting=True)
    b_bt._record_foreign_callback()
    b_bt._record_fill_callback_entry()

    # _record_fill_proof: cumulative > order.quantity AND canceled+0 reported+qty>0
    o.add_transaction(100.0, 12.0)
    o.raw_order_status = "canceled"
    o._broker_reported_filled_quantity = 0
    b._record_fill_proof(o, 1.0)
    contradictions = b._get_order_health().snapshot()["contradictions"]
    assert contradictions["filled_above_order_quantity"] == 1
    assert contradictions["canceled_zero_broker_filled_with_execution"] == 1

    # Exception branches inside health helpers
    b.logger = SimpleNamespace(warning=MagicMock(side_effect=RuntimeError("log fail")))
    b._order_contradiction("x")
    b._get_order_health = MagicMock(side_effect=RuntimeError("health fail"))
    b._record_order_feed(False)
    b._record_foreign_callback()
    b._record_fill_callback_entry()
    b._record_fill_proof(o, 1.0)

    # _enable_order_status_times when lumibot.entities.order is not in sys.modules
    import sys

    saved = sys.modules.pop("lumibot.entities.order", None)
    try:
        Broker._enable_order_status_times()
    finally:
        if saved is not None:
            sys.modules["lumibot.entities.order"] = saved

    # _telemetry_snapshot: normal + live order_health + bad attrs + broken len()
    b2 = DummyBroker(is_backtesting=False)
    b2._get_order_health()
    b2._telemetry_polls_total = 7
    b2._telemetry_events_dispatched_total = "not-an-int"
    snap2 = b2._telemetry_snapshot()
    assert snap2["orders_new"] == 0
    assert snap2["polls_total"] == 7
    assert "events_dispatched_total" not in snap2
    assert "order_health" in snap2

    b2_bt = DummyBroker(is_backtesting=True)
    assert "order_health" not in b2_bt._telemetry_snapshot()

    class BrokenLen:
        def __len__(self):
            raise RuntimeError("broken len")

    b2._unprocessed_orders = BrokenLen()
    b2._filled_positions = BrokenLen()
    b2._trade_event_log_rows = BrokenLen()
    snap_broken = b2._telemetry_snapshot()
    assert "orders_unprocessed" not in snap_broken
    assert "positions_tracked" not in snap_broken
    assert "trade_events_rows" not in snap_broken

    # _start_runtime_telemetry: enabled=False, enabled=True, and exception
    import lumibot.tools.runtime_telemetry as rt_mod

    monkeypatch.setenv("LUMIBOT_TELEMETRY", "true")
    monkeypatch.setattr(rt_mod.RuntimeTelemetryConfig, "from_env", classmethod(lambda cls, **kw: SimpleNamespace(enabled=False)))
    b3 = DummyBroker(is_backtesting=False)
    assert b3._runtime_telemetry is None

    started = []

    class FakeEmitter:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def start(self):
            started.append(True)

        def join(self, timeout=None):
            pass

    monkeypatch.setattr(rt_mod.RuntimeTelemetryConfig, "from_env", classmethod(lambda cls, **kw: SimpleNamespace(enabled=True)))
    monkeypatch.setattr(rt_mod, "RuntimeTelemetryEmitter", FakeEmitter)
    b4 = DummyBroker(is_backtesting=False)
    assert len(started) == 1
    assert isinstance(b4._runtime_telemetry, FakeEmitter)

    monkeypatch.setattr(rt_mod.RuntimeTelemetryConfig, "from_env", classmethod(lambda cls, **kw: (_ for _ in ()).throw(RuntimeError("boom"))))
    b5 = DummyBroker(is_backtesting=False)
    assert b5._runtime_telemetry is None


def test_initialize_calendars_and_update_attributes_from_config():
    b = DummyBroker()
    b.initialize_market_calendars(None)
    assert b._trading_days is None

    # DataFrame without market_close triggers fallback
    df_bad = pd.DataFrame({"other": [1, 2]})
    b.initialize_market_calendars(df_bad)
    assert b._trading_days is df_bad

    # _update_attributes_from_config with dict and subscriptable non-dict object
    b.is_paper = False
    b.custom_flag = None
    b._update_attributes_from_config({"IS_PAPER": True, "CUSTOM_FLAG": "yes", "UNKNOWN_KEY": 99})
    assert b.is_paper is True
    assert b.custom_flag == "yes"

    class SubscriptableConfig:
        def __init__(self):
            self.PAPER_MODE = False
            self.CUSTOM_FLAG = "from-obj"
            self.IGNORED = 1

        def __getitem__(self, key):
            return getattr(self, key)

    b._update_attributes_from_config(SubscriptableConfig())
    assert b.is_paper is False
    assert b.custom_flag == "from-obj"


# ---------------------------------------------------------------------------
# 4. Cleanup config, tracking list cleanup (backtest + live), streams & __del__
# ---------------------------------------------------------------------------


def test_cleanup_config_and_tracking_list_backtest_and_live():
    # Empty dict cleanup_config
    b_empty = DummyBroker(cleanup_config={})
    assert b_empty._cleanup_config["enabled"] is True

    # Custom policy name + no retention_policies branch
    b_no_ret = DummyBroker(cleanup_config={"enabled": False})
    assert b_no_ret._cleanup_config["enabled"] is False
    b_no_ret._cleanup_old_tracking_data()  # early return when disabled

    b_custom = DummyBroker(
        is_backtesting=True,
        cleanup_config={
            "enabled": True,
            "cleanup_interval_iterations": 1,
            "retention_policies": {
                "nonexistent_bucket": {"max_count": 1},
                "filled_orders": {"max_age_days": 5, "max_count": 3, "min_keep": 1},
            },
        },
    )
    now = dt.datetime(2025, 6, 15, tzinfo=dt.timezone.utc)
    b_custom.data_source._now = now

    # Backtesting short-circuit when under max_count & fresh
    fresh_order = Order("s", Asset("AAPL"), 1, "buy", identifier="f1")
    fresh_order.broker_update_date = now - dt.timedelta(days=1)
    fresh_order2 = Order("s", Asset("AAPL"), 1, "buy", identifier="f2")
    fresh_order2.broker_update_date = now
    b_custom._filled_orders.append(fresh_order)
    b_custom._filled_orders.append(fresh_order2)
    assert b_custom._cleanup_tracking_list(
        b_custom._filled_orders, {"max_age_days": 5, "max_count": 5, "min_keep": 1}, now
    ) == 0

    # Backtesting short-circuit when max_age_days is None and under max_count
    assert b_custom._cleanup_tracking_list(
        b_custom._filled_orders, {"max_age_days": None, "max_count": 5, "min_keep": 1}, now
    ) == 0

    # Backtesting short-circuit exception in _get_item_timestamp falls through to age + count trim
    old_order = Order("s", Asset("AAPL"), 1, "buy", identifier="old1")
    old_order.broker_update_date = now - dt.timedelta(days=20)
    bad_ts_item = SimpleNamespace(broker_update_date=None, broker_create_date=None, _date_created=None)
    sl = SafeList(None)
    sl.append(old_order)
    sl.append(bad_ts_item)
    sl.append(fresh_order)
    sl.append(fresh_order2)
    # Also test _get_item_timestamp raising on one item
    orig_ts = b_custom._get_item_timestamp

    def _flaky_ts(item):
        if item is bad_ts_item:
            raise RuntimeError("ts fail")
        return orig_ts(item)

    b_custom._get_item_timestamp = _flaky_ts
    removed = b_custom._cleanup_tracking_list(sl, {"max_age_days": 5, "max_count": 2, "min_keep": 1}, now)
    assert removed >= 2

    # Also trigger exception on oldest_ts check while item_count <= max_count
    sl_small = SafeList(None)
    sl_small.append(bad_ts_item)
    sl_small.append(fresh_order)
    assert b_custom._cleanup_tracking_list(sl_small, {"max_age_days": 5, "max_count": 5, "min_keep": 1}, now) == 0

    # Fallback timestamp and None timestamp in _is_item_too_old
    b_live = DummyBroker(is_backtesting=False)
    b_live.data_source._now = now
    plain_obj = SimpleNamespace()
    assert b_live._get_item_timestamp(plain_obj) == now
    b_live._get_item_timestamp = lambda _item: None
    assert b_live._is_item_too_old(plain_obj, now, 5) is False

    # Live _cleanup_tracking_list ValueError on remove
    class FailingRemoveList(SafeList):
        def remove(self, value, key=None):
            raise ValueError("already gone")

    b_live2 = DummyBroker(is_backtesting=False)
    fl = FailingRemoveList(None)
    for idx in range(3):
        item = SimpleNamespace(broker_update_date=now - dt.timedelta(days=10 + idx))
        fl.append(item)
    assert b_live2._cleanup_tracking_list(fl, {"max_age_days": 5, "max_count": 1, "min_keep": 1}, now) == 2

    # _trigger_periodic_cleanup, force_cleanup, _perform_cleanup error paths
    b_live2._cleanup_config["cleanup_interval_iterations"] = 1
    b_live2._cleanup_old_tracking_data = MagicMock(side_effect=RuntimeError("cleanup boom"))
    b_live2._trigger_periodic_cleanup()
    b_live2.force_cleanup()
    b_live2._perform_cleanup()

    # _perform_cleanup happy path
    b_live2._cleanup_old_tracking_data = MagicMock()
    b_live2._perform_cleanup()
    b_live2._cleanup_old_tracking_data.assert_called_once()


def test_cleanup_streams_and_del():
    b = DummyBroker(is_backtesting=False)
    b._get_order_health().feed(True)
    b._order_health.snapshot = MagicMock(side_effect=RuntimeError("snap fail"))
    b.stream = SimpleNamespace(stop=MagicMock(side_effect=RuntimeError("stop fail")))
    b._orders_queue.put("item1")
    b._orders_thread = SimpleNamespace(join=MagicMock(side_effect=RuntimeError("join fail")))
    b._runtime_telemetry = SimpleNamespace(join=MagicMock(side_effect=RuntimeError("rt join fail")))

    b.cleanup_streams()
    assert b._orders_queue.empty()

    # Broken queue.empty()
    b._orders_queue = SimpleNamespace(empty=MagicMock(side_effect=RuntimeError("q fail")))
    b.cleanup_streams()

    # __del__ suppresses errors
    b.cleanup_streams = MagicMock(side_effect=RuntimeError("del fail"))
    b.__del__()


# ---------------------------------------------------------------------------
# 5. Sync positions, idle read skip, order tree, reconciliation, direct refresh
# ---------------------------------------------------------------------------


def test_sync_positions_idle_read_and_order_reconciliation(monkeypatch):
    b = DummyBroker(is_backtesting=False)
    asset = Asset("AAPL")
    existing = Position("strat", asset, 10)
    existing.position_side = "long"
    b._filled_positions.append(existing)
    broker_pos = Position("other", asset, 15)
    broker_pos.position_side = "long"
    b.pulled_positions = [broker_pos]
    b.sync_positions("strat")
    # Existing position already had strategy == "strat", branch skips reassign
    assert existing.strategy == "strat"
    assert existing.quantity == 15

    # _note_unresolved_submit with order=None
    b.STAMPS_GOOD_READS = True
    b._note_unresolved_submit(order=None)
    assert b._unresolved_submit_until > 0

    # _idle_sync_max_age env parsing
    monkeypatch.delenv("LUMIBOT_IDLE_SYNC_MAX_AGE", raising=False)
    assert Broker._idle_sync_max_age() == 30.0
    monkeypatch.setenv("LUMIBOT_IDLE_SYNC_MAX_AGE", "invalid")
    assert Broker._idle_sync_max_age() == 30.0
    monkeypatch.setenv("LUMIBOT_IDLE_SYNC_MAX_AGE", "0")
    assert Broker._idle_sync_max_age() == 0.0
    monkeypatch.setenv("LUMIBOT_IDLE_SYNC_MAX_AGE", "15")
    assert Broker._idle_sync_max_age() == 15.0

    # idle_read_skip_age edge branches
    b_bt = DummyBroker(is_backtesting=True)
    assert b_bt.idle_read_skip_age("strat") is None

    b._unresolved_submit_until = 0.0
    b._note_orders_list_ok(b._order_activity_epoch)
    b._note_account_read_ok(b._order_activity_epoch)
    b._held_trades = [("dummy",)]
    assert b.idle_read_skip_age("strat") is None
    b._held_trades = []
    b._orders_queue.put("pending")
    assert b.idle_read_skip_age("strat") is None
    b._orders_queue.get_nowait()

    b.get_tracked_orders = MagicMock(side_effect=RuntimeError("boom"))
    assert b.idle_read_skip_age("strat") is None

    # _fresh_read_before_order_action exception handling
    b._idle_served_since_read = True
    b.sync_orders = MagicMock(side_effect=RuntimeError("sync fail"))
    b._fresh_read_before_order_action("strat")
    assert b._idle_served_since_read is False

    # _iter_order_tree deduplicates and skips None; _get_all_order_identifiers works
    o1 = Order("strat", asset, 1, "buy", identifier="id-1")
    child = Order("strat", asset, 1, "sell", identifier="id-2")
    o1.child_orders = [child, None, o1]
    assert list(Broker._iter_order_tree([None, o1, o1])) == [o1, child]
    assert Broker._get_all_order_identifiers([o1]) == {"id-1", "id-2"}

    # _reconcile_cumulative_execution when _confirmed_fill_pending is already True
    o_pend = Order("strat", asset, 5, "buy", identifier="pend-1")
    o_pend._confirmed_fill_pending = True
    assert b._reconcile_cumulative_execution(o_pend, 5, 100.0, terminal=True) is True


def test_process_broker_synced_order_and_refresh_missing():
    b = DummyBroker(is_backtesting=False)
    asset = Asset("AAPL")
    ml_asset = Asset("AAPL", asset_type="multileg")

    # Multileg incoming with same asset (branch 1580->1583) and filled execution on tracked order (1607-1609)
    tracked = Order("strat", ml_asset, 2, "buy", identifier="ml-1", order_class=Order.OrderClass.MULTILEG)
    tracked.status = Order.OrderStatus.NEW
    b._new_orders.append(tracked)
    incoming = Order("strat", ml_asset, 2, "buy", identifier="ml-1", order_class=Order.OrderClass.MULTILEG)
    incoming.status = Order.OrderStatus.FILLED
    incoming.filled_quantity = 2
    incoming.avg_fill_price = 1.5
    b._process_broker_synced_order(incoming)
    assert tracked.is_filled()

    # Fallback `else` branch in _process_broker_synced_order: already in _filled_orders and already in _unprocessed_orders
    already_filled = Order("strat", asset, 1, "buy", identifier="af-1")
    already_filled.status = Order.OrderStatus.FILLED
    b._filled_orders.append(already_filled)
    # Trigger else branch by using OrderStatus.UNKNOWN (not active, not filled/canceled/error) -> already in _unprocessed_orders
    unproc = Order("strat", asset, 1, "buy", identifier="unproc-1")
    unproc.status = Order.OrderStatus.UNKNOWN
    b._unprocessed_orders.append(unproc)
    b._process_broker_synced_order(unproc)
    assert len([x for x in b._unprocessed_orders.get_list() if x.identifier == "unproc-1"]) == 1

    # Also hit 1647->exit (status not equal to FILLED enum directly, is_active False, is_filled True, already in _filled_orders)
    already_filled_alias = Order("strat", asset, 1, "buy", identifier="afa-1")
    already_filled_alias.status = "fill"
    b._filled_orders.append(already_filled_alias)
    b._process_broker_synced_order(already_filled_alias)

    # _refresh_missing_active_order_from_broker: no identifier, parse raises, parse returns None
    no_id = Order("strat", asset, 1, "buy")
    no_id.identifier = None
    assert b._refresh_missing_active_order_from_broker(no_id, "strat") is False

    o_err = Order("strat", asset, 1, "buy", identifier="parse-err")
    b.pulled_order_by_id["parse-err"] = {"id": "parse-err"}
    b.parsed_orders_fn = lambda *_a: (_ for _ in ()).throw(RuntimeError("bad payload"))
    assert b._refresh_missing_active_order_from_broker(o_err, "strat") is False

    b.parsed_orders_fn = lambda *_a: None
    assert b._refresh_missing_active_order_from_broker(o_err, "strat") is False

    # _apply_direct_order_observation when previously_closed and already filled -> _clean_order_trackers
    closed_filled = Order("strat", asset, 1, "buy", identifier="cf-1")
    closed_filled.status = Order.OrderStatus.FILLED
    closed_filled.set_filled()
    closed_filled.add_transaction(100.0, 1.0)
    b._new_orders.append(closed_filled)
    matched = Order("strat", asset, 1, "buy", identifier="cf-1")
    matched.status = Order.OrderStatus.FILLED
    matched.filled_quantity = 1
    matched.avg_fill_price = 100.0
    b._apply_direct_order_observation(closed_filled, matched)
    assert closed_filled in b._filled_orders.get_list()
    assert closed_filled not in b._new_orders.get_list()


# ---------------------------------------------------------------------------
# 6. Contract spec, prices, identifiers, chains, greeks, strikes, _wait_for_orders
# ---------------------------------------------------------------------------


def test_contract_spec_prices_identifiers_and_option_helpers(monkeypatch):
    opt_src = DummyDataSource()
    opt_src.last_price_value = 4.25
    b = DummyBroker(option_source=opt_src)
    opt_asset = Asset("AAPL", asset_type="option", expiration=dt.date(2025, 12, 19), strike=150.0, right="CALL")
    stock_asset = Asset("AAPL")

    # get_contract_spec: non-Asset with data_source.get_contract_spec + missing getter raises
    fake_spec = SimpleNamespace(multiplier=10)
    b.data_source.get_contract_spec = lambda a, q: fake_spec
    assert b.get_contract_spec(SimpleNamespace(symbol="ES")) is fake_spec
    del b.data_source.get_contract_spec
    with pytest.raises(ValueError, match="Derivative contract terms are unavailable"):
        b.get_contract_spec(stock_asset)

    # get_last_price uses option_source for option; get_last_prices delegates
    assert b.get_last_price(opt_asset) == 4.25
    assert b.get_last_prices([stock_asset]) == {"AAPL": 123.45}

    # identifiers_equal with None
    assert Broker.identifiers_equal(None, "123") is False
    assert Broker.identifiers_equal("123", None) is False

    # get_chain, get_multiplier, get_expiration, get_strikes
    chains = {
        "SMART": {
            "Multiplier": 100,
            "Chains": {
                "CALL": {"2025-12-19": [140.0, 150.0]},
                "PUT": {"2025-12-19": [130.0, 140.0], "2026-01-16": [125.0]},
            },
        }
    }
    smart = b.get_chain(chains, "SMART")
    assert b.get_chain(smart, "CBOE") is smart
    assert b.get_multiplier(chains, "SMART") == 100
    assert b.get_expiration(smart) == ["2025-12-19", "2026-01-16"]

    opt_str_exp = SimpleNamespace(asset_type="option", right="CALL", expiration="2025-12-19")
    assert b.get_strikes(opt_str_exp, chains=smart) == [140.0, 150.0]
    assert b.get_strikes(stock_asset, chains=smart) == [125.0, 130.0, 140.0, 150.0]
    assert b.get_strikes(stock_asset, chains=None) == [90.0, 100.0, 110.0]

    # get_greeks with query_greeks=True (hit & fallback)
    b.data_source.greeks_query_response = {"delta": 0.42}
    assert b.get_greeks(opt_asset, 2.0, 150.0, 0.05, query_greeks=True) == {"delta": 0.42}
    b.data_source.greeks_query_response = None
    assert b.get_greeks(opt_asset, 2.0, 150.0, 0.05, query_greeks=True) == {"delta": 0.5}


def test_get_chains_backtest_cache_splits_and_lazy_strikes(monkeypatch):
    import lumibot.tools.thetadata_helper as td_helper

    # 1) Standard backtesting broker: constraints json failure + future split normalizer
    b = DummyBroker(is_backtesting=True)
    b.data_source._now = dt.datetime(2024, 1, 10, tzinfo=dt.timezone.utc)
    b.data_source._chain_constraints = {"min_dte": 1}
    b.data_source.chains_response = {
        "Multiplier": 100,
        "Exchange": "SMART",
        "Chains": {"CALL": {"2024-02-16": [100.0, 200.0]}, "PUT": {}},
        "_chain_cache_version": 2,
    }
    orig_dumps = broker_mod._json_dumps
    monkeypatch.setattr(broker_mod, "_json_dumps", MagicMock(side_effect=TypeError("unserializable")))

    splits_df = pd.DataFrame({"event_date": ["2024-06-10"], "ratio": [10.0]})
    monkeypatch.setattr(td_helper, "_get_theta_splits", lambda *_a, **_kw: splits_df)
    monkeypatch.setattr(td_helper, "get_price_data", lambda **_kw: pd.DataFrame({"close": [50.0]}))

    stock = Asset("NVDA", asset_type="stock")
    res = b.get_chains(stock)
    assert res["Chains"]["CALL"]["2024-02-16"] == [100.0, 200.0]
    # Cache hit on second call
    assert b.get_chains(stock) is res

    # Restore _json_dumps and exercise lazy strike loader (_load_strikes + _select_normalized_strike)
    monkeypatch.setattr(broker_mod, "_json_dumps", orig_dumps)

    class FlippingBacktestBroker(DummyBroker):
        def __init__(self, *args, **kwargs):
            self._bt_checks = 0
            super().__init__(*args, is_backtesting=False, **kwargs)

        @property
        def IS_BACKTESTING_BROKER(self):
            # True for cache setup & outer ThetaData guard; False at enable_lazy_strikes gate
            self._bt_checks += 1
            return self._bt_checks <= 2

        @IS_BACKTESTING_BROKER.setter
        def IS_BACKTESTING_BROKER(self, _val):
            pass

    b_lazy = FlippingBacktestBroker()
    b_lazy.data_source._now = dt.datetime(2024, 1, 10, tzinfo=dt.timezone.utc)
    b_lazy.data_source.chains_response = {
        "Multiplier": 100,
        "Exchange": "SMART",
        "Chains": {"CALL": {"2024-02-16": []}, "PUT": {}},
        "_chain_cache_version": 2,
    }
    captured_loaders = []
    from lumibot.entities.chains import Chains

    orig_enable = Chains.enable_lazy_strikes

    def _spy_enable(self, loader):
        captured_loaders.append(loader)
        return orig_enable(self, loader)

    monkeypatch.setattr(Chains, "enable_lazy_strikes", _spy_enable)
    monkeypatch.setattr(td_helper, "get_strikes", lambda sym, exp: [500.0, 50.0, 0.0, None])

    b_lazy._bt_checks = 0
    b_lazy.get_chains(Asset("NVDA", asset_type="stock"))
    assert len(captured_loaders) == 1
    loader = captured_loaders[0]
    # Valid date with split normalizer (500/10=50 closer to 50 than 500; 0 triggers ValueError in log -> adjusted)
    normalized = loader("2024-02-16")
    assert 50.0 in normalized and 0.0 in normalized
    # Invalid date returns []
    assert loader("not-a-date") == []

    # SPX symbol routing (third Friday -> SPX, otherwise SPXW) and get_strikes exception -> []
    b_spx = FlippingBacktestBroker()
    b_spx.data_source._now = dt.datetime(2024, 1, 10, tzinfo=dt.timezone.utc)
    b_spx.data_source.chains_response = {
        "Multiplier": 100,
        "Exchange": "SMART",
        "Chains": {"CALL": {"2024-02-16": []}, "PUT": {}},
        "_chain_cache_version": 2,
    }
    captured_loaders.clear()
    seen_symbols = []

    def _spx_strikes(sym, exp):
        seen_symbols.append(sym)
        if exp.day == 15:
            raise RuntimeError("theta timeout")
        return [4800.0, 4900.0]

    monkeypatch.setattr(td_helper, "get_strikes", _spx_strikes)
    b_spx._bt_checks = 0
    b_spx.get_chains(Asset("SPX", asset_type="index"))
    spx_loader = captured_loaders[0]
    assert spx_loader("2024-02-16") == [4800.0, 4900.0]  # 3rd Friday
    assert spx_loader("2024-02-14") == [4800.0, 4900.0]  # non-3rd Friday -> SPXW
    assert spx_loader("2024-02-15") == []  # exception path
    assert seen_symbols == ["SPX", "SPXW", "SPXW"]

    # Reference price missing -> _select_normalized_strike returns adjusted directly; get_price_data exception path
    b_noref = FlippingBacktestBroker()
    b_noref.data_source._now = dt.datetime(2024, 1, 10, tzinfo=dt.timezone.utc)
    b_noref.data_source.chains_response = {
        "Multiplier": 100,
        "Exchange": "SMART",
        "Chains": {"CALL": {"2024-02-16": []}, "PUT": {}},
        "_chain_cache_version": 2,
    }
    captured_loaders.clear()
    monkeypatch.setattr(td_helper, "get_price_data", lambda **_kw: (_ for _ in ()).throw(RuntimeError("no price")))
    monkeypatch.setattr(td_helper, "get_strikes", lambda sym, exp: [1000.0])
    b_noref._bt_checks = 0
    b_noref.get_chains(Asset("NVDA", asset_type="stock"))
    assert captured_loaders[0]("2024-02-16") == [100.0]

    # Empty chains triggers warning + cache write exception swallowed
    class ReadOnlyCache:
        def get(self, _k):
            return None

        def __setitem__(self, _k, _v):
            raise TypeError("read-only cache")

    b_empty = DummyBroker(is_backtesting=True)
    b_empty.data_source.get_datetime = MagicMock(side_effect=RuntimeError("no dt"))
    b_empty.data_source.chains_response = {}
    b_empty._chains_cache_date = None
    b_empty._chains_cache = ReadOnlyCache()
    assert not b_empty.get_chains(Asset("AAPL"))


def test_wait_for_orders_and_initial_positions_and_clean_trackers():
    b = DummyBroker(is_backtesting=False)
    o_single = Order("strat", Asset("AAPL"), 1, "buy")
    o_single.was_transmitted = lambda: True
    o_none = Order("strat", Asset("MSFT"), 1, "buy")
    o_batch = Order("strat", Asset("GOOG"), 1, "buy")
    o_batch.was_transmitted = lambda: True
    o_err = Order("strat", Asset("TSLA"), 1, "buy")

    orig_submit = b._submit_order

    def _custom_submit(order):
        if order is o_none:
            return None
        if order is o_err:
            raise RuntimeError("submit boom")
        return orig_submit(order)

    b._submit_order = _custom_submit
    b._submit_orders = lambda batch: [orig_submit(x) for x in batch]
    b._flatten_order = lambda o: [o]

    class ScriptedQueue:
        def __init__(self, steps):
            self._steps = list(steps)
            self.done_count = 0

        def get(self, timeout=None):
            step = self._steps.pop(0)
            if callable(step):
                return step()
            return step

        def task_done(self):
            self.done_count += 1

    def _raise_empty():
        raise queue.Empty()

    def _raise_get_err():
        raise RuntimeError("get error")

    def _stop_and_raise_get():
        b._stop_event.set()
        raise RuntimeError("stopping get")

    b._orders_queue = ScriptedQueue([
        _raise_empty,
        _raise_get_err,
        o_single,
        o_none,
        [o_batch],
        o_err,
        _stop_and_raise_get,
    ])
    b._wait_for_orders()
    assert o_single in b._unprocessed_orders.get_list()
    assert o_batch in b._unprocessed_orders.get_list()
    assert b._orders_queue.done_count == 4

    # Break inside submit error handler when _stop_event is set
    b._stop_event.clear()

    def _stop_during_submit(order):
        b._stop_event.set()
        raise RuntimeError("stop mid submit")

    b._submit_order = _stop_during_submit
    b._orders_queue = ScriptedQueue([o_err])
    b._wait_for_orders()

    # _set_initial_positions skips 0 qty and keeps non-zero
    b.pulled_positions = [Position("strat", Asset("AAPL"), 0.0), Position("strat", Asset("MSFT"), 5.0)]
    b._set_initial_positions("strat")
    assert len(b._filled_positions.get_list()) == 1

    # _clean_order_trackers routes inactive/unknown order to _unprocessed_orders
    o_unsub = Order("strat", Asset("AAPL"), 1, "buy", identifier="unsub-1")
    o_unsub.status = Order.OrderStatus.UNKNOWN
    survivor = b._clean_order_trackers(o_unsub)
    assert survivor in b._unprocessed_orders.get_list()


# ---------------------------------------------------------------------------
# 7. Option lifecycle, crypto quote, clock & market hours
# ---------------------------------------------------------------------------


def test_option_lifecycle_backtest_and_crypto_quote():
    b = DummyBroker(is_backtesting=True)
    opt = Asset("AAPL", asset_type="option", expiration=dt.date(2025, 12, 19), strike=150.0, right="CALL")
    order = Order("strat", opt, 1, "sell", identifier="exp-1")

    # Position is None branch
    b._process_option_lifecycle_event(order, None, None, b.EXPIRED_OPTION, "Expired")

    # Position present with failing add_order(order, qty), quantity==0, failing remove and failing cancel
    pos = Position("strat", opt, 0)
    calls = []

    def _add_order(o, qty=None):
        calls.append(qty)
        if qty is not None:
            raise TypeError("bad qty")

    pos.add_order = _add_order
    b._filled_positions.append(pos)
    b._filled_positions.remove = MagicMock(side_effect=RuntimeError("rm fail"))
    b._cancel_open_orders_for_asset = MagicMock(side_effect=RuntimeError("cancel fail"))
    b._process_option_lifecycle_event(order, 0.0, 1.0, b.CASH_SETTLED, "Cash Settled")
    assert calls == [Decimal("1.0"), None]

    # _process_crypto_quote with price=None + limit_price set, and price=None + limit_price=None
    btc = Asset("BTC", asset_type="crypto")
    usd = Asset("USD", asset_type="crypto")
    o_lim = Order("strat", btc, Decimal("2"), "buy", quote=usd, limit_price=Decimal("50000"), identifier="c-1")
    b._process_crypto_quote(o_lim, Decimal("2"), None)
    quote_pos = b.get_tracked_position("strat", usd)
    assert quote_pos is not None and quote_pos.quantity == Decimal("-100000")

    o_nolim = Order("strat", btc, Decimal("2"), "buy", quote=usd, identifier="c-2")
    b._process_crypto_quote(o_nolim, Decimal("2"), None)
    assert quote_pos.quantity == Decimal("-100000")


def test_clock_market_hours_continuous_and_awaits(monkeypatch):
    b = DummyBroker(is_backtesting=False)
    # utc_to_local naive datetime
    naive = dt.datetime(2025, 6, 15, 12, 0)
    assert b.utc_to_local(naive).tzinfo is not None

    # should_continue and sleep
    slept = []
    monkeypatch.setattr("time.sleep", lambda s: slept.append(s))
    assert b.should_continue() is True
    b.sleep(0.5)
    assert slept == [0.5]

    # market_hours: cache eviction (>= 16 entries) and bad date timestamp fallback
    fake_sched = pd.DataFrame(
        {
            "market_open": [pd.Timestamp("2025-06-16 13:30:00+00:00"), pd.Timestamp("2025-06-17 13:30:00+00:00")],
            "market_close": [pd.Timestamp("2025-06-16 20:00:00+00:00"), pd.Timestamp("2025-06-17 20:00:00+00:00")],
        }
    )

    class FakeCal:
        def __init__(self, sched):
            self._sched = sched

        def schedule(self, start_date, end_date):
            return self._sched

    mcal_stub = SimpleNamespace(get_calendar=lambda _m: FakeCal(fake_sched))
    monkeypatch.setattr(broker_mod, "mcal", mcal_stub)
    b._market_hours_schedule_cache = {("NASDAQ", i): fake_sched for i in range(16)}
    res_close = b.market_hours(date=dt.datetime(2025, 6, 16, tzinfo=dt.timezone.utc), close=True, next=False)
    assert res_close == pd.Timestamp("2025-06-16 20:00:00+00:00")
    assert len(b._market_hours_schedule_cache) == 1

    # Cache-day error + attribute set error
    class FakeDate:
        def __add__(self, _other):
            return dt.datetime(2025, 6, 23, tzinfo=dt.timezone.utc)

    res_open = b.market_hours(date=FakeDate(), close=False, next=True)
    assert res_open == pd.Timestamp("2025-06-17 13:30:00+00:00")

    # _is_market_open_from_initialized_calendar edge branches
    b._trading_days = None
    assert b._is_market_open_from_initialized_calendar() is None

    # Use raw Python naive datetimes inside an object DataFrame with a None row and `market_close` column present
    df_cal = pd.DataFrame(
        {
            "market_open": [None, dt.datetime(2025, 6, 16, 13, 30)],
            "market_close": [None, dt.datetime(2025, 6, 16, 20, 0)],
        },
        dtype=object,
    )
    b._trading_days = df_cal
    assert b._is_market_open_from_initialized_calendar(now_utc=dt.datetime(2025, 6, 16, 15, 0)) is True
    assert b._is_market_open_from_initialized_calendar(now_utc=dt.datetime(2025, 6, 16, 10, 0)) is False
    # Date outside calendar range returns None
    assert b._is_market_open_from_initialized_calendar(now_utc=dt.datetime(2025, 6, 20, 15, 0)) is None

    # Exception path in _is_market_open_from_initialized_calendar
    b._trading_days = SimpleNamespace(empty=False, columns=("market_close",), itertuples=MagicMock(side_effect=RuntimeError("boom")))
    assert b._is_market_open_from_initialized_calendar() is None

    # _session_close_time: empty, None row, cache attr failure, outer exception
    b._trading_days = None
    assert b._session_close_time() is None
    b._trading_days = df_cal
    assert b._session_close_time(now_utc=dt.datetime(2025, 6, 16, 15, 0)) is not None

    class NoCacheAttrBroker(DummyBroker):
        def __setattr__(self, name, value):
            if name in ("_session_bounds_cache", "_market_hours_schedule_cache"):
                raise AttributeError("readonly")
            super().__setattr__(name, value)

    b_nc = NoCacheAttrBroker()
    b_nc._trading_days = df_cal
    assert b_nc._session_close_time(now_utc=dt.datetime(2025, 6, 16, 15, 0)) is not None
    assert b_nc.market_hours(date=dt.datetime(2025, 6, 16, tzinfo=dt.timezone.utc)) == pd.Timestamp("2025-06-16 20:00:00+00:00")

    b._trading_days = SimpleNamespace(empty=False, columns=("market_close",), itertuples=MagicMock(side_effect=RuntimeError("boom")))
    assert b._session_close_time() is None
    b._trading_days = None

    # _is_continuous_market: 24/7, cache hit, empty schedule, 1-row schedule, exception
    assert b._is_continuous_market("24/7") is True
    assert b._is_continuous_market("24/7") is True  # cache hit

    mcal_stub.get_calendar = lambda _m: FakeCal(pd.DataFrame())
    assert b._is_continuous_market("EMPTY_MKT") is False

    one_row = pd.DataFrame(
        {
            "market_open": [pd.Timestamp("2025-01-13 00:00:00+00:00")],
            "market_close": [pd.Timestamp("2025-01-13 23:00:00+00:00")],
        }
    )
    mcal_stub.get_calendar = lambda _m: FakeCal(one_row)
    assert b._is_continuous_market("ONE_ROW_MKT") is True

    mcal_stub.get_calendar = MagicMock(side_effect=RuntimeError("unknown cal"))
    assert b._is_continuous_market("BROKEN_MKT") is False

    # is_market_open branches: 24/7, continuous, today open, tomorrow open, exceptions -> False
    b.market = "24/7"
    assert b.is_market_open() is True
    b.market = "ONE_ROW_MKT"
    assert b.is_market_open() is True

    b.market = "NASDAQ"
    b._market_type_cache["NASDAQ"] = False
    now_utc = dt.datetime.now(dt.timezone.utc)
    # Today open
    b.market_hours = lambda close=True, next=False: (now_utc + dt.timedelta(hours=1)) if close else (now_utc - dt.timedelta(hours=1))
    assert b.is_market_open() is True

    # Today raises, tomorrow open
    def _tomorrow_open(close=True, next=False):
        if not next:
            raise RuntimeError("no today")
        return (now_utc + dt.timedelta(hours=1)) if close else (now_utc - dt.timedelta(hours=1))

    b.market_hours = _tomorrow_open
    assert b.is_market_open() is True

    # Both raise -> False
    b.market_hours = MagicMock(side_effect=RuntimeError("no session"))
    assert b.is_market_open() is False

    # get_time_to_open when open -> 0
    b.market_hours = lambda close=True, next=False: (now_utc + dt.timedelta(hours=1)) if close else (now_utc - dt.timedelta(hours=1))
    assert b.get_time_to_open() == 0

    # _await_market_to_open and _await_market_to_close (both open & closed, with timedelta)
    slept.clear()
    b.is_market_open = lambda: True
    b._await_market_to_open()
    assert slept == []
    b.get_time_to_close = lambda: 600
    b._await_market_to_close(timedelta=5)
    assert slept == [300]

    slept.clear()
    b.is_market_open = lambda: False
    b._await_market_to_close()
    assert slept == []
    b.get_time_to_open = lambda: 600
    b._await_market_to_open(timedelta=5)
    assert slept == [300]

    # _same_position with None
    assert Broker._same_position(None, Position("s", Asset("AAPL"), 1)) is False
    assert Broker._same_position(Position("s", Asset("AAPL"), 1), None) is False


# ---------------------------------------------------------------------------
# 8. Bucket indexes, checkpoints, potential total, _parse_broker_orders
# ---------------------------------------------------------------------------


def test_bucket_indexes_checkpoints_potential_total_and_parse_orders():
    b = DummyBroker(is_backtesting=False)
    asset = Asset("AAPL")

    # _lookup_order_in_bucket: live mutated identifier + append-only with None id + rebuild with dup/None
    o1 = Order("s", asset, 1, "buy", identifier="orig-1")
    b._filled_orders.append(o1)
    assert b._lookup_order_in_bucket(b._filled_orders, "orig-1") is o1
    o1.identifier = "mutated-1"
    assert b._lookup_order_in_bucket(b._filled_orders, "orig-1") is None
    assert b._lookup_order_in_bucket(b._filled_orders, "mutated-1") is o1

    # Append-only growth with None id and live mutated id
    o_none_id = Order("s", asset, 1, "buy")
    o_none_id.identifier = None
    o_dup = Order("s", asset, 1, "buy", identifier="mutated-1")
    b._filled_orders.append(o_none_id)
    b._filled_orders.append(o_dup)
    o1.identifier = "mutated-2"
    assert b._lookup_order_in_bucket(b._filled_orders, "mutated-1") is o_dup

    # _sync_bucket_filter_index when trimmed_count advances with appended == 0
    sl = SafeList(None)
    for i in range(35):
        sl.append(Order("s", asset, 1, "buy", identifier=f"idx-{i}"))
    b._sync_bucket_filter_index(sl)
    sl.trim_to_last(33)
    by_s, by_a, by_sa = b._sync_bucket_filter_index(sl)
    assert len(by_s["s"][1]) == 33

    # _checkpoint_bool, _checkpoint_identity_fingerprint, _order_checkpoint_account_identity
    assert Broker._checkpoint_bool(None, default=True) is True
    assert Broker._checkpoint_bool(True) is True
    assert Broker._checkpoint_bool("yes") is True
    assert Broker._checkpoint_bool("off") is False
    assert Broker._checkpoint_bool("unknown", default=True) is True
    assert Broker._checkpoint_bool(1) is True
    assert Broker._checkpoint_identity_fingerprint("ns", None, "  ") is None
    b.account_number = "ACCT-1"
    assert b._order_checkpoint_account_identity() == "ACCT-1"

    # export_order_state: None child and cyclic child order + restore_order_state skipping already-tracked
    parent = Order("s", asset, 1, "buy", identifier="p-cyc")
    parent._status = "rejected"
    parent.child_orders = [None, parent]
    b._filled_orders.append(parent)
    state = b.export_order_state("s")
    assert "p-cyc" not in {o["identifier"] for o in state["orders"]}

    # restore_order_state skips order already tracked
    o_active = Order("s", asset, 1, "buy", identifier="keep-1")
    o_active.status = Order.OrderStatus.NEW
    b._new_orders.append(o_active)
    b.order_ownership_id = "own-1"
    ckpt = b.export_order_state("s")
    b.restore_order_state(ckpt, "s")
    assert b.get_tracked_order("keep-1") is o_active

    # get_active_tracked_orders skips inactive order sitting in _new_orders
    o_stale = Order("s", asset, 1, "buy", identifier="stale-1")
    o_stale.status = Order.OrderStatus.CANCELED
    b._new_orders.append(o_stale)
    assert o_stale not in b.get_active_tracked_orders("s")

    # get_tracked_assets & get_asset_potential_total
    b._filled_positions.append(Position("s", asset, Decimal("10.50")))
    o_partial = Order("s", asset, 3, "buy", identifier="part-1")
    o_partial.status = Order.OrderStatus.PARTIALLY_FILLED
    b._partially_filled_orders.append(o_partial)
    assert asset in b.get_tracked_assets("s")
    total = b.get_asset_potential_total("s", asset)
    assert total == 11.5  # 10.50 + 1 (NEW) -> Decimal converted to float or float sum
    assert b.get_asset_potential_total("s", asset) == 11.5  # cache hit

    # Decimal position quantity (note: broker.Decimal is lazy_class, so type(quantity) == Decimal is False)
    asset2 = Asset("MSFT")
    b._filled_positions.append(SimpleNamespace(strategy="s", asset=asset2, quantity=Decimal("1.25"), position_side=None, position_id=None))
    assert b.get_asset_potential_total("s", asset2) == Decimal("1.25")
    asset3 = Asset("GOOG")
    b._filled_positions.append(SimpleNamespace(strategy="s", asset=asset3, quantity=Decimal("1.123456"), position_side=None, position_id=None))
    assert b.get_asset_potential_total("s", asset3) == Decimal("1.123456")

    # _parse_broker_orders: None input + dict with "leg" list (including one None leg)
    assert b._parse_broker_orders(None, "s") == []
    parsed = b._parse_broker_orders(
        [
            {"id": None},
            {
                "id": "parent-leg",
                "symbol": "AAPL",
                "leg": [{"id": "leg-1", "symbol": "AAPL"}, {"id": None}],
            },
        ],
        "s",
    )
    assert len(parsed) == 1
    assert len(parsed[0].child_orders) == 1
    assert parsed[0].child_orders[0].parent_identifier == "parent-leg"


# ---------------------------------------------------------------------------
# 9. Capabilities, supports_order, ownership, submit/cancel/close, trade events
# ---------------------------------------------------------------------------


def test_capabilities_supports_order_and_ownership():
    class SimOnlyBroker(DummyBroker):
        ORDER_SUPPORT = {
            "market": ORDER_SIMULATED,
            "limit": ORDER_UNSUPPORTED,
            "stop": ORDER_UNSUPPORTED,
            "stop_limit": ORDER_UNSUPPORTED,
            "trailing_stop": ORDER_UNSUPPORTED,
            "bracket": ORDER_NATIVE,
            "advanced_entry_types": {"limit"},
        }
        ORDER_SUPPORT_BY_ASSET = {
            "bad_non_dict": "ignored",
            "crypto": {
                "market": ORDER_UNSUPPORTED,
                "limit": ORDER_UNSUPPORTED,
                "stop": ORDER_UNSUPPORTED,
                "stop_limit": ORDER_UNSUPPORTED,
                "trailing_stop": ORDER_UNSUPPORTED,
            },
        }

    caps = SimOnlyBroker.order_capabilities(execution_mode="strategy")
    assert caps["features"]["market"]["status"] == ORDER_SIMULATED
    assert "simulates" in caps["features"]["market"]["reason"]
    assert caps["features"]["smart_limit"]["status"] == ORDER_UNSUPPORTED
    assert caps["features"]["simple"]["status"] == ORDER_SIMULATED
    assert caps["byAsset"]["crypto"]["features"]["simple"]["status"] == ORDER_UNSUPPORTED
    assert "bad_non_dict" not in caps["byAsset"]

    b = SimOnlyBroker()
    sup = b.supports_order(order_type="market", order_class="bracket")
    assert sup.mode == ORDER_UNSUPPORTED
    assert "entry on a bracket order is not supported" in sup.reason

    # _mark_local_order_ownership edge cases
    Broker._mark_local_order_ownership(None)

    class ImmutableObj:
        __slots__ = ("child_orders",)

        def __init__(self):
            self.child_orders = [None]

    Broker._mark_local_order_ownership(ImmutableObj())

    # _refuse_unsupported_order swallows _process_trade_event error
    b._process_trade_event = MagicMock(side_effect=RuntimeError("evt fail"))
    o_bad = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=10.0)
    assert b._refuse_unsupported_order(o_bad) is True

    # submit_order: None raises, immutable order skips _submit_cleanly_refused error
    b2 = DummyBroker()
    with pytest.raises(ValueError, match="null order"):
        b2.submit_order(None)

    class ReadOnlyFlagOrder(Order):
        def __setattr__(self, name, value):
            if name == "_submit_cleanly_refused":
                raise AttributeError("readonly")
            super().__setattr__(name, value)

    o_ro = ReadOnlyFlagOrder("s", Asset("AAPL"), 1, "buy")
    assert b2.submit_order(o_ro) is o_ro


def test_resolve_option_order_intent_and_submit_orders_and_cancel_orders(monkeypatch):
    b = DummyBroker()
    opt = Asset("AAPL", asset_type="option", expiration=dt.date(2025, 12, 19), strike=150.0, right="CALL")

    # Unsupported side on option raises ValueError
    o_short = Order("s", opt, 1, Order.OrderSide.SELL_SHORT)
    with pytest.raises(ValueError, match="Unsupported option order side"):
        b.resolve_option_order_intent(o_short)

    # Tracked long position + active orders: invalid side, non-close side, OCO parent group
    b._filled_positions.append(Position("s", opt, 5))
    o_invalid_side = Order("s", opt, 1, "buy", identifier="inv-side")
    o_invalid_side.side = "totally-invalid"
    o_invalid_side.status = Order.OrderStatus.NEW
    o_buy_open = Order("s", opt, 2, Order.OrderSide.BUY_TO_OPEN, identifier="open-1")
    o_buy_open.status = Order.OrderStatus.NEW
    o_oco_1 = Order("s", opt, 3, Order.OrderSide.SELL_TO_CLOSE, identifier="oco-1")
    o_oco_1.order_class = Order.OrderClass.OCO
    o_oco_1.parent_identifier = "p-oco"
    o_oco_1.status = Order.OrderStatus.NEW
    o_oco_2 = Order("s", opt, 3, Order.OrderSide.SELL_TO_CLOSE, identifier="oco-2")
    o_oco_2.order_class = Order.OrderClass.OCO
    o_oco_2.parent_identifier = "p-oco"
    o_oco_2.status = Order.OrderStatus.NEW
    for o in (o_invalid_side, o_buy_open, o_oco_1, o_oco_2):
        b._new_orders.append(o)

    # Mutually exclusive OCO group reserves max(3, 3) = 3, leaving 2 closable
    o_close_ok = Order("s", opt, 2, Order.OrderSide.SELL_TO_CLOSE)
    assert b.resolve_option_order_intent(o_close_ok) is o_close_ok
    o_close_too_many = Order("s", opt, 3, Order.OrderSide.SELL_TO_CLOSE)
    with pytest.raises(ValueError, match="exceeds remaining closable quantity"):
        b.resolve_option_order_intent(o_close_too_many)

    # submit_orders: null order raises; custom _submit_orders returning list & single item
    with pytest.raises(ValueError, match="null order"):
        b.submit_orders([None])

    o_a = Order("s", Asset("AAPL"), 1, "buy")
    o_b = Order("s", Asset("MSFT"), 1, "buy")
    b._submit_orders = lambda orders, **kw: list(orders)
    assert len(b.submit_orders([o_a, o_b])) == 2
    b._submit_orders = lambda orders, **kw: orders[0]
    assert b.submit_orders([o_a]) is o_a

    # wait_for_order_* on live broker
    o_w = Order("s", Asset("AAPL"), 1, "buy")
    o_w.wait_to_be_registered = MagicMock()
    o_w.wait_to_be_closed = MagicMock()
    b.wait_for_order_registration(o_w)
    b.wait_for_order_execution(o_w)
    b.wait_for_orders_registration([o_w])
    b.wait_for_orders_execution([o_w])
    assert o_w.wait_to_be_registered.call_count == 2
    assert o_w.wait_to_be_closed.call_count == 2

    # cancel_orders: empty, multiple errors with LumibotBrokerAPIError, multiple errors without
    assert b.cancel_orders([]) == []

    def _fail_api(order):
        if order.identifier == "e1":
            raise LumibotBrokerAPIError("api boom")
        raise ValueError("other boom")

    b.cancel_order = _fail_api
    e1 = Order("s", Asset("AAPL"), 1, "buy", identifier="e1")
    e2 = Order("s", Asset("MSFT"), 1, "buy", identifier="e2")
    with pytest.raises(LumibotBrokerAPIError, match="Failed to cancel 2 of 2"):
        b.cancel_orders([e1, e2])

    b.cancel_order = lambda _o: (_ for _ in ()).throw(ValueError("plain boom"))
    with pytest.raises(RuntimeError, match="Failed to cancel 2 of 2"):
        b.cancel_orders([e1, e2])

    # wait_orders_clear timeout returning 0, then sell_all with 0-qty position
    monkeypatch.setattr("time.sleep", lambda _s: None)
    b._new_orders.append(Order("s_wait", Asset("AAPL"), 1, "buy", identifier="w-1"))
    assert b.wait_orders_clear("s_wait", max_loop=2) == 0

    b._filled_positions.append(Position("s_wait", Asset("AAPL"), 0))
    b.cancel_open_orders = MagicMock()
    b.submit_orders = MagicMock()
    b.sell_all("s_wait")
    b.submit_orders.assert_called_once()


def test_close_position_tags_ownership_subscribers_and_trade_events(monkeypatch, tmp_path):
    b = DummyBroker(is_backtesting=False)
    asset = Asset("AAPL")

    # _create_position_closing_order returning None when quantity==0 and get_selling_order returns None
    pos0 = Position("s", asset, 0)
    pos0.get_selling_order = lambda quote_asset=None: None
    assert b._create_position_closing_order(pos0) is None

    # close_position validation errors
    with pytest.raises(ValueError, match="fraction must be greater than 0"):
        b.close_position("s", asset, fraction=Decimal("0"))
    with pytest.raises(ValueError, match="fraction must be greater than 0"):
        b.close_position("s", asset, fraction=1.5)

    # close_position with no tracked position -> None
    assert b.close_position("s", asset) is None

    # close_position when _create_position_closing_order returns None -> None
    pos1 = Position("s", asset, Decimal("10"))
    b._filled_positions.append(pos1)
    orig_create = b._create_position_closing_order
    b._create_position_closing_order = lambda *_a, **_kw: None
    assert b.close_position("s", asset) is None

    # close_position fractional with Decimal quantity
    b._create_position_closing_order = orig_create
    closed_order = b.close_position("s", asset, fraction=Decimal("0.5"))
    assert closed_order is not None and closed_order.quantity == Decimal("5.0")

    # Tag & underlying helpers
    assert Broker.normalize_broker_strategy_tag(None) == ""
    assert Broker.normalize_broker_strategy_tag("   ") == ""
    assert Broker.option_underlying_symbol(None) is None
    assert Broker.fills_match_underlying(asset, None) is False
    assert Broker.fills_match_underlying(asset, [""]) is False

    # Ownership helpers with no local_name vs single subscriber fallback
    o_own = Order("only-strat", asset, 1, "buy", identifier="own-x")
    assert b.order_belongs_to_local_strategy(o_own) is False
    assert b.order_is_foreign_to_local_strategy(o_own) is False

    sub = DummySubscriber(name="only-strat")
    b._add_subscriber(sub)
    assert b._resolve_subscriber("") is sub
    assert b.order_is_foreign_to_local_strategy(o_own) is True
    b._new_orders.append(o_own)
    assert b.order_belongs_to_local_strategy(o_own) is True

    # _on_new_order and _on_canceled_order when accessing subscriber.strategy raises
    class ExplodingSub(DummySubscriber):
        def __init__(self, name="strat"):
            self.name = name
            self.quote_asset = None
            self.events = []

        @property
        def strategy(self):
            raise RuntimeError("no strategy attr")

    b_sub = DummyBroker(is_backtesting=True)
    esub = ExplodingSub(name="boom-strat")
    b_sub._add_subscriber(esub)
    o_cb = Order("boom-strat", asset, 1, "buy", identifier="cb-1")
    b_sub._on_new_order(o_cb)
    b_sub._on_canceled_order(o_cb)
    assert len(esub.events) == 2

    # _trade_event_log_df disabled getter & setter with max_rows=None
    b_bt = DummyBroker(is_backtesting=True)
    b_bt._trade_event_log_df = None
    assert b_bt._trade_event_log_df.empty
    b_bt._trade_event_log_df = pd.DataFrame({"a": [1]})
    assert isinstance(b_bt._trade_event_log_rows, list)

    # _process_trade_event: _speed_summary().fill_seen exception swallowed + backtesting None branches
    b_live = DummyBroker(is_backtesting=False)
    b_live._add_subscriber(DummySubscriber(name="s"))
    o_fill = Order("s", asset, 1, "buy", identifier="f-speed")
    b_live._new_orders.append(o_fill)
    b_live._speed_summary = lambda: SimpleNamespace(fill_seen=MagicMock(side_effect=RuntimeError("speed fail")))
    b_live._process_trade_event(o_fill, b_live.FILLED_ORDER, price=10.0, filled_quantity=1.0)

    # Backtesting _process_trade_event branches where _process_* returns None / subscriber missing
    b_bt2 = DummyBroker(is_backtesting=True)
    o_bt = Order("no-sub", asset, 1, "buy", identifier="bt-1")
    b_bt2._process_new_order = lambda _o: None
    b_bt2._process_trade_event(o_bt, b_bt2.NEW_ORDER)
    b_bt2._process_canceled_order = lambda _o: None
    b_bt2._process_trade_event(o_bt, b_bt2.CANCELED_ORDER)
    b_bt2._process_error_order = lambda _o, _e: None
    b_bt2._process_trade_event(o_bt, b_bt2.ERROR_ORDER, error="err")
    b_bt2._process_error_order = lambda o, _e: o  # order truthy, subscriber None
    b_bt2._process_trade_event(o_bt, b_bt2.ERROR_ORDER, error="err")
    b_bt2._process_partially_filled_order = lambda o, p, q: (o, None)
    b_bt2._process_trade_event(o_bt, b_bt2.PARTIALLY_FILLED_ORDER, price=10.0, filled_quantity=1.0)
    b_bt2._process_filled_order = lambda o, p, q: None
    b_bt2._process_trade_event(o_bt, b_bt2.FILLED_ORDER, price=10.0, filled_quantity=1.0)

    # Live _process_trade_event branches where _process_* returns None or subscriber is None
    b_live2 = DummyBroker(is_backtesting=False)
    o_lv = Order("no-sub", asset, 1, "buy", identifier="lv-1")
    b_live2._process_new_order = lambda _o: None
    b_live2._process_trade_event(o_lv, b_live2.NEW_ORDER)
    b_live2._process_canceled_order = lambda _o: None
    b_live2._process_trade_event(o_lv, b_live2.CANCELED_ORDER)
    b_live2._process_partially_filled_order = lambda o, p, q: (o, None)
    b_live2._process_trade_event(o_lv, b_live2.PARTIALLY_FILLED_ORDER, price=10.0, filled_quantity=1.0)
    b_live2._process_filled_order = lambda o, p, q: None
    b_live2._process_trade_event(o_lv, b_live2.FILLED_ORDER, price=10.0, filled_quantity=1.0)

    # _record_trade_event_row: audit_enabled=True with decision_journal (dict already) & failing delattr(_audit)
    class StickyAuditOrder(Order):
        def __delattr__(self, name):
            if name == "_audit":
                raise AttributeError("cannot delete")
            super().__delattr__(name)

    b_bt2._backtest_audit_enabled = True
    o_aud = StickyAuditOrder("s", asset, 1, "buy", identifier="aud-1")
    o_aud.decision_journal = {"action_id": "act-1", "decision_id": "dec-1"}
    o_aud._audit = {"bid": 9.9}
    b_bt2._record_trade_event_row(o_aud, 10.0, 1.0)
    assert b_bt2._trade_event_log_rows[-1]["audit.bid"] == 9.9
    assert b_bt2._trade_event_log_rows[-1]["decision.action_id"] == "act-1"

    # _launch_stream: backtesting skips wait; live hits timeout immediately via fake clock
    b_bt2._launch_stream()
    assert b_bt2._registered_stream is True

    b_stream = DummyBroker(is_backtesting=False)
    tick = {"t": 0.0}

    def _advancing_time():
        tick["t"] += 20.0
        return tick["t"]

    monkeypatch.setattr("time.time", _advancing_time)
    monkeypatch.setattr("time.sleep", lambda _s: None)
    b_stream._launch_stream()
    assert b_stream._is_stream_subscribed is False

    # export_trade_events_to_csv when _trade_event_log_df property returns None
    class NoneLogDfBroker(DummyBroker):
        @property
        def _trade_event_log_df(self):
            return None

    b_exp = NoneLogDfBroker()
    csv_path = tmp_path / "events.csv"
    b_exp.export_trade_events_to_csv(str(csv_path))
    assert csv_path.exists()
