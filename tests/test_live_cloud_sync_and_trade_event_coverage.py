"""Deep live-only coverage for cloud telemetry, broker sync, trade-event routing, and lifecycle timing.

Exercises the second ring of live-only LumiBot methods that backtests skip:
- ``_Strategy._send_update_to_cloud`` and ``update_broker_balances``
- ``Broker.sync_positions``, ``Broker.sync_orders``, ``Broker._process_trade_event``,
  and ``Broker._process_option_lifecycle_event`` (both live and backtest paths)
- ``StrategyExecutor._handle_lifecycle_methods``, ``_send_startup_cloud_update``,
  ``_publish_run_once_final_cloud_state``, ``sync_broker`` edge cases,
  ``_wake_iteration_after_fill``, ``_on_error_order``, and ``gracefully_exit``
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import pytz
import requests

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.entities import Asset, Order, Position
from lumibot.strategies._strategy import _Strategy
from lumibot.strategies.strategy_executor import StrategyExecutor


class _FakeCloudAndSyncBroker(Broker):
    NAME = "FakeLiveSyncBroker"
    IS_BACKTESTING_BROKER = False

    def __init__(self, *, balances=(5_000.0, 5_000.0, 10_000.0), positions=None, orders=None):
        fake_ds = SimpleNamespace(
            SOURCE="FAKE",
            market="NASDAQ",
            is_backtesting=False,
            IS_BACKTESTING_DATA_SOURCE=False,
            get_datetime=lambda: datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc),
        )
        super().__init__(
            name="FakeLiveSyncBroker",
            connect_stream=False,
            data_source=fake_ds,
            start_orders_thread=False,
        )
        self.logger = logging.getLogger("test_live_cloud_sync_broker")
        self._strategy_name = "CloudSyncStrategy"
        self.market = "NASDAQ"
        self._trade_event_log_enabled = False
        self._balances = balances
        self._fixture_positions = list(positions or [])
        self._fixture_orders = list(orders or [])
        self._market_open_dt = None
        self._market_close_dt = None
        self._foreign_callback_count = 0
        self._fill_proof_calls = []
        self._fill_callback_entries = 0
        self._refreshed_missing = []

    def _get_balances_at_broker(self, quote_asset, strategy):
        return self._balances

    def _pull_positions(self, strategy):
        return list(self._fixture_positions)

    def _pull_orders(self, strategy):
        return list(self._fixture_orders)

    def _pull_all_orders(self, strategy_name, strategy):
        return list(self._fixture_orders)

    def _parse_broker_position(self, broker_position, strategy, orders=None):
        return broker_position

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        return response

    def _pull_position(self, strategy, asset):
        return None

    def _pull_order(self, identifier, strategy):
        return None

    def _pull_broker_order(self, identifier):
        return None

    def _pull_broker_all_orders(self):
        return []

    def _modify_order(self, order, limit_price=None, stop_price=None):
        return order

    def get_historical_account_value(self):
        return {}

    def _submit_order(self, order):
        return order

    def cancel_order(self, order):
        return None

    def _get_stream_object(self):
        return None

    def _register_stream_events(self):
        return None

    def _run_stream(self):
        return None

    def market_open_time(self):
        return self._market_open_dt

    def market_close_time(self):
        return self._market_close_dt

    def _record_foreign_callback(self):
        self._foreign_callback_count += 1

    def _record_fill_proof(self, order, quantity):
        self._fill_proof_calls.append((order, quantity))

    def _record_fill_callback_entry(self):
        self._fill_callback_entries += 1

    def _speed_summary(self):
        return MagicMock()


class _CloudSyncStrategy:
    def __init__(self, broker: _FakeCloudAndSyncBroker | None = None):
        self.name = "CloudSyncStrategy"
        self._name = self.name
        self.strategy_id = "cloud-sync-strategy"
        self.is_backtesting = False
        self._first_iteration = False
        self.broker = broker or _FakeCloudAndSyncBroker()
        self.quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
        self._quote_asset = self.quote_asset
        self._cash = 5_000.0
        self.cash = 5_000.0
        self._position_value = 5_000.0
        self._portfolio_value = 10_000.0
        self.portfolio_value = 10_000.0
        self.lumiwealth_api_key = "test-listener-key"
        self._logged_missing_lumiwealth_api_key = False
        self.logger = logging.getLogger("test_live_cloud_sync_strategy")
        self.minutes_before_closing = 5
        self.minutes_before_opening = 10
        self.minutes_after_closing = 5
        self._now = datetime(2026, 6, 15, 16, 10, tzinfo=pytz.timezone("America/New_York"))
        self._positions: list = []
        self._orders: list = []
        self.lifecycle_calls: list[str] = []
        self.hide_trades = False
        self.wake_iteration_on_fill = False
        self.wake_iteration_on_partial_fill = False

    def get_datetime(self):
        return self._now

    def get_cash(self):
        return self._cash

    def get_positions(self):
        return list(self._positions)

    def get_orders(self):
        return list(self._orders)

    def _set_cash_position(self, value):
        self._cash = value

    def _update_portfolio_value(self):
        return self._portfolio_value

    def _append_row(self, row):
        return None

    def _copy_dict(self):
        return {}

    def get_asset_potential_total(self, asset):
        return 0.0

    def update_broker_balances(self, force_update=True):
        return _Strategy.update_broker_balances(self, force_update=force_update)

    def send_update_to_cloud(self):
        return _Strategy.send_update_to_cloud(self)

    def send_discord_message(self, *args, **kwargs):
        return None

    def log_message(self, *args, **kwargs):
        return None

    def before_market_opens(self):
        self.lifecycle_calls.append("before_market_opens")

    def before_market_closes(self):
        self.lifecycle_calls.append("before_market_closes")

    def after_market_closes(self):
        self.lifecycle_calls.append("after_market_closes")

    def on_trading_iteration(self):
        return None

    def on_filled_order(self, *args, **kwargs):
        return None

    def on_partially_filled_order(self, *args, **kwargs):
        return None

    def on_canceled_order(self, *args, **kwargs):
        return None

    def on_new_order(self, *args, **kwargs):
        return None

    def on_error_order(self, *args, **kwargs):
        return None

    def backup_variables_to_db(self):
        return None


# ===========================================================================
# 1. Bug #9: Broker.sync_positions with None entries from _pull_positions
# ===========================================================================


def test_sync_positions_handles_none_entries_stale_pruning_and_inflight_fills():
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    aapl = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    existing_spy = Position("", spy, 10, avg_fill_price=500.0)
    stale_aapl = Position("CloudSyncStrategy", aapl, 5, avg_fill_price=200.0)
    updated_spy = Position("CloudSyncStrategy", spy, 12, avg_fill_price=505.0)

    # Broker returns [None, updated_spy]; stale_aapl is no longer at broker.
    # Previously crashed in the stale-pruning loop with AttributeError on None.asset!
    broker = _FakeCloudAndSyncBroker(positions=[None, updated_spy])
    broker._filled_positions.append(existing_spy)
    broker._filled_positions.append(stale_aapl)

    strategy = _CloudSyncStrategy(broker=broker)
    broker.sync_positions(strategy)

    remaining = broker._filled_positions.get_list()
    assert len(remaining) == 1
    assert remaining[0].asset == spy
    assert remaining[0].quantity == 12
    assert remaining[0].strategy == "CloudSyncStrategy"

    # Out-of-order stale snapshot must not overwrite a newer applied snapshot
    broker._positions_snapshot_applied = 999
    broker._fixture_positions = []
    broker.sync_positions(strategy)
    assert len(broker._filled_positions.get_list()) == 1


# ===========================================================================
# 2. Bug #10: Broker.sync_orders timezone-aware UTC age calculation & edge cases
# ===========================================================================


def test_sync_orders_computes_utc_aware_order_age_correctly_and_reconciles_missing_orders():
    broker = _FakeCloudAndSyncBroker(orders=[])
    strategy = _CloudSyncStrategy(broker=broker)

    # Order created 60 seconds ago in timezone-aware UTC (well past the 10-second grace period).
    # Previously `datetime.now() - created_at.replace(tzinfo=None)` yielded -5 hours on US-Eastern
    # machines, falsely treating the order as < 10s old and skipping reconciliation for 5 hours!
    old_utc_order = Order(strategy.name, Asset("SPY"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
    old_utc_order.identifier = "ord-old-utc"
    old_utc_order.status = broker.NEW_ORDER
    old_utc_order.created_at = datetime.now(timezone.utc) - timedelta(seconds=60)
    broker._new_orders.append(old_utc_order)

    # Brand-new order created 2 seconds ago in UTC MUST still be protected by the 10s grace window.
    fresh_utc_order = Order(strategy.name, Asset("AAPL"), 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=200.0)
    fresh_utc_order.identifier = "ord-fresh-utc"
    fresh_utc_order.status = broker.NEW_ORDER
    fresh_utc_order.created_at = datetime.now(timezone.utc) - timedelta(seconds=2)
    broker._new_orders.append(fresh_utc_order)

    # Already-synced order must skip auto-cancel.
    synced_order = Order(strategy.name, Asset("MSFT"), 1, Order.OrderSide.BUY)
    synced_order.identifier = "ord-synced"
    synced_order.status = broker.NEW_ORDER
    synced_order._synced_from_broker = True
    broker._new_orders.append(synced_order)

    refreshed_ids = []

    def _fake_refresh(order_lumi, strategy_name, **kwargs):
        refreshed_ids.append(order_lumi.identifier)
        return True

    broker._refresh_missing_active_order_from_broker = _fake_refresh
    broker.sync_orders(strategy)

    assert "ord-old-utc" in refreshed_ids
    assert "ord-fresh-utc" not in refreshed_ids
    assert "ord-synced" not in refreshed_ids


def test_sync_orders_handles_duplicate_local_ids_and_observation_errors():
    broker = _FakeCloudAndSyncBroker()
    strategy = _CloudSyncStrategy(broker=broker)

    dup1 = Order(strategy.name, Asset("SPY"), 1, Order.OrderSide.BUY)
    dup1.identifier = "dup-id"
    dup2 = Order(strategy.name, Asset("SPY"), 1, Order.OrderSide.BUY)
    dup2.identifier = "dup-id"
    broker._new_orders.append(dup1)
    broker._unprocessed_orders.append(dup2)

    incoming = Order(strategy.name, Asset("SPY"), 1, Order.OrderSide.BUY)
    incoming.identifier = "dup-id"
    broker._fixture_orders = [incoming]
    broker._apply_direct_order_observation = MagicMock(side_effect=ValueError("bad broker payload"))

    with pytest.raises(ValueError, match="Broker order synchronization is incomplete"):
        broker.sync_orders(strategy)

    # Backtesting broker short-circuits immediately
    broker.IS_BACKTESTING_BROKER = True
    broker.sync_orders(strategy)


# ===========================================================================
# 3. Bug #11: Broker._process_trade_event live routing, aliases, foreign errors
# ===========================================================================


def test_process_trade_event_live_handles_all_event_types_aliases_and_foreign_error_filtering():
    broker = _FakeCloudAndSyncBroker()
    strategy = _CloudSyncStrategy(broker=broker)
    executor = StrategyExecutor(strategy)
    broker._subscribers.append(executor)
    broker._get_subscriber = lambda name: executor

    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2027, 6, 18), strike=500.0, right="call")

    # 1) Live fill alias "filled" with missing price must raise ValueError (not bypass validation)
    o_bad = Order(strategy.name, spy, 1, Order.OrderSide.BUY)
    o_bad.identifier = "evt-bad-alias"
    with pytest.raises(ValueError, match="price and filled_quantity"):
        broker._process_trade_event(o_bad, "filled", price=None, filled_quantity=1)

    # 2) Non-numeric object price must raise ValueError (not raw TypeError)
    with pytest.raises(ValueError, match="price must be"):
        broker._process_trade_event(o_bad, broker.FILLED_ORDER, price={"bad": 1}, filled_quantity=1)

    with pytest.raises(ValueError, match="filled_quantity must be"):
        broker._process_trade_event(o_bad, broker.FILLED_ORDER, price=100.0, filled_quantity={"bad": 1})

    # 3) Foreign ERROR_ORDER on a shared live account must NOT be delivered to local subscriber,
    #    including unknown orders whose parser defaulted order.strategy to the local strategy name.
    foreign_err = Order("OtherStrategy", spy, 1, Order.OrderSide.BUY)
    foreign_err.identifier = "evt-foreign-err"
    added_events = []
    executor.add_event = lambda ev, payload: added_events.append((ev, payload))
    broker._process_trade_event(foreign_err, broker.ERROR_ORDER, error="insufficient buying power")
    assert added_events == []
    assert broker._foreign_callback_count == 1
    assert broker.get_tracked_order(foreign_err.identifier) is None

    # Unknown untracked order with matching local strategy name and no tag (e.g. broad account poll)
    # must still be rejected BEFORE _process_error_order can append it to _error_orders.
    untracked_same_name_err = Order(strategy.name, spy, 1, Order.OrderSide.BUY)
    untracked_same_name_err.identifier = "evt-untracked-same-name-err"
    broker._process_trade_event(untracked_same_name_err, broker.ERROR_ORDER, error="other bot rejected")
    assert added_events == []
    assert broker._foreign_callback_count == 2
    assert broker.get_tracked_order(untracked_same_name_err.identifier) is None

    # 3b) Locally submitted order with a custom user tag (different from strategy name) that is
    #     immediately refused before tracking MUST retain local provenance and deliver ERROR_ORDER.
    broker.ORDER_SUPPORT = {"market": "native", "trailing_stop": "unsupported"}
    refused_tagged_order = Order(
        strategy.name,
        spy,
        1,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.TRAIL,
        trail_percent=2.0,
        tag="entry",
    )
    broker.submit_order(refused_tagged_order)
    assert refused_tagged_order.status == broker.ERROR_ORDER
    assert broker._foreign_callback_count == 2
    assert any(ev == executor.ERROR_ORDER and payload["order"] is refused_tagged_order for ev, payload in added_events)

    # Also test direct _refuse_unsupported_order with custom tag (without going through submit_order)
    direct_refused_order = Order(
        strategy.name,
        spy,
        1,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.TRAIL,
        trail_percent=2.0,
        tag="custom-leg",
    )
    assert broker._refuse_unsupported_order(direct_refused_order) is True
    assert direct_refused_order.status == broker.ERROR_ORDER
    assert broker._foreign_callback_count == 2
    assert any(ev == executor.ERROR_ORDER and payload["order"] is direct_refused_order for ev, payload in added_events)
    broker.ORDER_SUPPORT = None

    # Also test Public._refuse_unsupported_order with custom tag on an unsupported futures order
    from lumibot.brokers.public import Public

    broker._NO_FUTURES_REASON = Public._NO_FUTURES_REASON
    public_future = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 6, 18))
    public_refused = Order(strategy.name, public_future, 1, Order.OrderSide.BUY, tag="entry")
    assert Public._refuse_unsupported_order(broker, public_refused) is True
    assert public_refused.status == broker.ERROR_ORDER
    assert broker._foreign_callback_count == 2
    assert any(ev == executor.ERROR_ORDER and payload["order"] is public_refused for ev, payload in added_events)

    # 4) Local ERROR_ORDER, NEW, PLACEHOLDER, MODIFIED, CANCELED, PARTIAL, FILLED, option lifecycle, unknown
    local_order = Order(strategy.name, spy, 2, Order.OrderSide.BUY)
    local_order.identifier = "evt-local-1"
    broker._mark_local_order_ownership(local_order)
    broker._process_trade_event(local_order, broker.NEW_ORDER)
    broker._process_trade_event(local_order, broker.PLACEHOLDER_ORDER)
    broker._process_trade_event(local_order, broker.MODIFIED_ORDER)
    broker._process_trade_event(local_order, broker.PARTIALLY_FILLED_ORDER, price=Decimal("500.0"), filled_quantity=Decimal("1"))
    broker._process_trade_event(local_order, broker.FILLED_ORDER, price=501, filled_quantity=1)
    broker._process_trade_event(local_order, broker.CANCELED_ORDER)
    broker._process_trade_event(local_order, broker.ERROR_ORDER, error="rejected")
    broker._process_trade_event(local_order, "unrecognized_event_type")

    opt_order = Order(strategy.name, opt, 1, Order.OrderSide.SELL)
    opt_order.identifier = "evt-opt-1"
    broker._process_trade_event(opt_order, broker.CASH_SETTLED, price=0.0, filled_quantity=1)
    broker._process_trade_event(opt_order, broker.ASSIGNED, price=0.0, filled_quantity=1)
    broker._process_trade_event(opt_order, broker.EXERCISED, price=0.0, filled_quantity=1)
    broker._process_trade_event(opt_order, broker.EXPIRED_OPTION, price=0.0, filled_quantity=1)

    # 5) Held non-fill trade event when _hold_trade_events is True
    broker._hold_trade_events = True
    broker._process_trade_event(local_order, broker.NEW_ORDER)
    assert len(broker._held_trades) == 1
    broker._hold_trade_events = False

    event_types = [ev for ev, _ in added_events]
    assert executor.ERROR_ORDER in event_types
    assert executor.PARTIALLY_FILLED_ORDER in event_types
    assert executor.FILLED_ORDER in event_types


def test_process_option_lifecycle_event_backtesting_removes_zero_qty_position():
    broker = _FakeCloudAndSyncBroker()
    broker.IS_BACKTESTING_BROKER = True
    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2027, 6, 18), strike=500.0, right="call")
    pos = Position("CloudSyncStrategy", opt, 2, avg_fill_price=10.0)
    broker._filled_positions.append(pos)
    broker._cancel_open_orders_for_asset = MagicMock()

    settle = Order("CloudSyncStrategy", opt, 2, Order.OrderSide.SELL)
    settle.identifier = "bt-settle-1"
    broker._process_cash_settlement(settle, price=0.0, quantity=2)

    assert pos.quantity == 0
    assert pos not in broker._filled_positions.get_list()
    broker._cancel_open_orders_for_asset.assert_called_once()


# ===========================================================================
# 4. Bug #12: _Strategy._send_update_to_cloud NaN/Inf sanitization, None safety, HTTP errors
# ===========================================================================


def test_send_update_to_cloud_sanitizes_infinity_and_survives_malformed_positions_and_http_errors():
    broker = _FakeCloudAndSyncBroker(balances=(2_000.0, 8_000.0, 10_000.0))
    strategy = _CloudSyncStrategy(broker=broker)

    # Position whose dict contains NaN and +/-Infinity plus a None entry in positions/orders
    class _WeirdPos:
        quantity = 2
        # Deliberately omit .symbol to prove debug logging never drops the entire positions snapshot!

        def to_dict(self):
            return {"qty": 2, "unrealized_pl": float("inf"), "delta": float("-inf"), "gamma": float("nan")}

    class _GoodOrder:
        def to_dict(self):
            return {
                "id": "o1",
                "limit_price": float("inf"),
                "custom_params": {"bounds": (float("inf"), float("-inf"), float("nan"), 1.5)},
            }

    strategy._positions = [_WeirdPos(), None]
    strategy._orders = [_GoodOrder(), None]

    captured_payloads = []

    def _fake_post(url, headers=None, data=None, timeout=None):
        captured_payloads.append(data)
        return SimpleNamespace(status_code=200)

    with patch("lumibot.strategies._strategy.requests.post", side_effect=_fake_post):
        assert _Strategy.send_update_to_cloud(strategy) is True

    assert len(captured_payloads) == 1
    raw_json = captured_payloads[0]
    # Standard strict JSON must not contain bare Infinity or NaN tokens!
    assert "Infinity" not in raw_json
    assert "NaN" not in raw_json
    parsed = json.loads(raw_json)
    assert parsed["positions_snapshot_status"] == "verified"
    assert len(parsed["positions"]) == 1
    assert parsed["positions"][0]["unrealized_pl"] is None
    assert parsed["positions"][0]["delta"] is None
    assert parsed["positions"][0]["gamma"] is None
    assert len(parsed["orders"]) == 1
    assert parsed["orders"][0]["limit_price"] is None
    assert parsed["orders"][0]["custom_params"]["bounds"] == [None, None, None, 1.5]

    # Deeply nested tuples (500 levels) with a non-finite leaf must sanitize iteratively without RecursionError
    deep_tuple = (float("inf"),)
    for _ in range(500):
        deep_tuple = (deep_tuple,)

    class _DeepTupleOrder:
        def to_dict(self):
            return {"id": "o-deep", "custom_params": {"nested": deep_tuple}}

    captured_deep = []
    strategy._orders = [_DeepTupleOrder()]
    with patch(
        "lumibot.strategies._strategy.requests.post",
        side_effect=lambda url, headers=None, data=None, timeout=None: (
            captured_deep.append(data),
            SimpleNamespace(status_code=200),
        )[1],
    ):
        assert _Strategy.send_update_to_cloud(strategy) is True
    assert len(captured_deep) == 1
    assert "Infinity" not in captured_deep[0]

    # Circular reference inside custom_params must be caught cleanly inside the delivery handler (return False)
    cyclic = []
    cyclic.append(cyclic)

    class _CyclicOrder:
        def to_dict(self):
            return {"id": "o-cycle", "custom_params": {"loop": cyclic}}

    strategy._orders = [_CyclicOrder()]
    assert _Strategy.send_update_to_cloud(strategy) is False
    strategy._orders = [_GoodOrder(), None]

    # Exercise all HTTP error codes and transport exceptions cleanly
    for side_effect in [
        SimpleNamespace(status_code=401),
        SimpleNamespace(status_code=400),
        SimpleNamespace(status_code=413),
        SimpleNamespace(status_code=503),
        requests.exceptions.ConnectionError("conn"),
        requests.exceptions.Timeout("timeout"),
        requests.exceptions.RequestException("req"),
        RuntimeError("unexpected"),
    ]:
        with patch(
            "lumibot.strategies._strategy.requests.post",
            side_effect=side_effect if isinstance(side_effect, Exception) else None,
            return_value=None if isinstance(side_effect, Exception) else side_effect,
        ):
            assert _Strategy.send_update_to_cloud(strategy) is False

    # Missing API key logs once and returns None; backtesting returns None
    strategy.lumiwealth_api_key = ""
    assert _Strategy.send_update_to_cloud(strategy) is None

    # Restore API key and verify every pre-POST failure branch fails cleanly returning False
    strategy.lumiwealth_api_key = "test-listener-key"

    # 1) update_broker_balances raises
    strategy.update_broker_balances = MagicMock(side_effect=RuntimeError("balance refresh boom"))
    assert _Strategy.send_update_to_cloud(strategy) is False

    # 2) update_broker_balances returns False (unverified balances)
    strategy.update_broker_balances = MagicMock(return_value=False)
    assert _Strategy.send_update_to_cloud(strategy) is False

    # 3) Non-numeric or non-finite portfolio_value / cash fails verified snapshot check
    strategy.update_broker_balances = MagicMock(return_value=True)
    strategy._portfolio_value = float("nan")
    assert _Strategy.send_update_to_cloud(strategy) is False
    strategy._portfolio_value = "not-a-number"
    assert _Strategy.send_update_to_cloud(strategy) is False
    strategy._portfolio_value = 10_000.0

    # 4) sync_positions raises -> positions omitted as unverified, still posts verified balances
    broker.sync_positions = MagicMock(side_effect=RuntimeError("pos sync boom"))
    with patch("lumibot.strategies._strategy.requests.post", return_value=SimpleNamespace(status_code=200)):
        assert _Strategy.send_update_to_cloud(strategy) is True

    # 5) get_orders raises -> returns False without posting
    strategy.get_orders = MagicMock(side_effect=RuntimeError("orders boom"))
    assert _Strategy.send_update_to_cloud(strategy) is False

    # 6) Backtesting short-circuits immediately
    strategy.is_backtesting = True
    assert _Strategy.send_update_to_cloud(strategy) is None


def test_process_trade_event_backtesting_parity_across_all_event_types():
    """Exercises all 11 event branches on the backtesting fast-path for live/backtest parity."""
    broker = _FakeCloudAndSyncBroker()
    broker.IS_BACKTESTING_BROKER = True
    strategy = _CloudSyncStrategy(broker=broker)
    executor = StrategyExecutor(strategy)
    broker._subscribers.append(executor)
    broker._get_subscriber = lambda name: executor
    added_events = []
    executor.add_event = lambda ev, payload: added_events.append((ev, payload))

    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2027, 6, 18), strike=500.0, right="call")
    order = Order(strategy.name, spy, 2, Order.OrderSide.BUY)
    order.identifier = "bt-evt-1"

    broker._process_trade_event(order, broker.NEW_ORDER)
    broker._process_trade_event(order, broker.PLACEHOLDER_ORDER)
    broker._process_trade_event(order, broker.MODIFIED_ORDER)
    broker._process_trade_event(order, broker.PARTIALLY_FILLED_ORDER, price=500.0, filled_quantity=1.0)
    broker._process_trade_event(order, broker.FILLED_ORDER, price=501.0, filled_quantity=1.0)
    broker._process_trade_event(order, broker.CANCELED_ORDER)
    broker._process_trade_event(order, broker.ERROR_ORDER, error="sim error")
    broker._process_trade_event(order, "unknown_bt_event")

    opt_order = Order(strategy.name, opt, 1, Order.OrderSide.SELL)
    opt_order.identifier = "bt-opt-1"
    broker._process_trade_event(opt_order, broker.CASH_SETTLED, price=0.0, filled_quantity=1.0)
    broker._process_trade_event(opt_order, broker.ASSIGNED, price=0.0, filled_quantity=1.0)
    broker._process_trade_event(opt_order, broker.EXERCISED, price=0.0, filled_quantity=1.0)
    broker._process_trade_event(opt_order, broker.EXPIRED_OPTION, price=0.0, filled_quantity=1.0)

    ev_names = [ev for ev, _ in added_events]
    assert executor.ERROR_ORDER in ev_names
    assert executor.PARTIALLY_FILLED_ORDER in ev_names
    assert executor.FILLED_ORDER in ev_names


def test_backtesting_guards_and_executor_noop_edge_cases():
    broker = _FakeCloudAndSyncBroker()
    strategy = _CloudSyncStrategy(broker=broker)
    strategy.is_backtesting = True
    assert _Strategy.send_discord_message(strategy, "ignored") is None
    assert _Strategy.send_spark_chart_to_discord(strategy, pd.DataFrame(), 10_000.0, pd.Timestamp.now()) is None
    assert _Strategy.send_result_text_to_discord(strategy, "", 10_000.0, 5_000.0) is None
    assert _Strategy.send_account_summary_to_discord(strategy) is None
    assert _Strategy.calculate_returns(strategy) is None

    # sync_broker short-circuits when IS_BACKTESTING_BROKER is True
    broker.IS_BACKTESTING_BROKER = True
    executor = StrategyExecutor(strategy)
    executor.sync_broker()


def test_update_broker_balances_handles_incomplete_none_exception_and_throttle():
    broker = _FakeCloudAndSyncBroker(balances=(None, 0.0, 10_000.0))
    strategy = _CloudSyncStrategy(broker=broker)

    # Incomplete tuple returns False without overwriting cached balances
    assert _Strategy.update_broker_balances(strategy, force_update=True) is False
    assert strategy._cash == 5_000.0

    # Broker raising returns False
    broker._get_balances_at_broker = MagicMock(side_effect=RuntimeError("broker down"))
    assert _Strategy.update_broker_balances(strategy, force_update=True) is False

    # Broker returning None returns False
    broker._get_balances_at_broker = MagicMock(return_value=None)
    assert _Strategy.update_broker_balances(strategy, force_update=True) is False

    # Valid tuple updates balances and throttles immediate force_update=False call
    broker._get_balances_at_broker = MagicMock(return_value=(3_000.0, 7_000.0, 10_000.0))
    assert _Strategy.update_broker_balances(strategy, force_update=True) is True
    assert strategy._cash == 3_000.0
    _Strategy.update_broker_balances(strategy, force_update=False)
    assert broker._get_balances_at_broker.call_count == 1

    # Backtesting returns True immediately
    strategy.is_backtesting = True
    assert _Strategy.update_broker_balances(strategy, force_update=True) is True


# ===========================================================================
# 5. Bug #13: StrategyExecutor._handle_lifecycle_methods with None market hours
# ===========================================================================


def test_handle_lifecycle_methods_tolerates_none_market_hours_and_fires_each_hook_once():
    broker = _FakeCloudAndSyncBroker()
    strategy = _CloudSyncStrategy(broker=broker)
    executor = StrategyExecutor(strategy)

    # 24/7 crypto or holiday calendar returning None for open/close times must NOT crash!
    broker._market_open_dt = None
    broker._market_close_dt = None
    executor._handle_lifecycle_methods()
    assert strategy.lifecycle_calls == []

    # Normal market day fires before_market_opens, before_market_closes, after_market_closes once each
    ny = pytz.timezone("America/New_York")
    broker._market_open_dt = ny.localize(datetime(2026, 6, 15, 9, 30))
    broker._market_close_dt = ny.localize(datetime(2026, 6, 15, 16, 0))

    strategy._now = ny.localize(datetime(2026, 6, 15, 9, 25))
    executor._handle_lifecycle_methods()
    executor._handle_lifecycle_methods()  # idempotent same day

    strategy._now = ny.localize(datetime(2026, 6, 15, 15, 56))
    executor._handle_lifecycle_methods()

    strategy._now = ny.localize(datetime(2026, 6, 15, 16, 6))
    executor._handle_lifecycle_methods()

    assert strategy.lifecycle_calls == [
        "before_market_opens",
        "before_market_closes",
        "after_market_closes",
    ]


def test_startup_and_final_cloud_update_and_remaining_executor_guards():
    broker = _FakeCloudAndSyncBroker()
    strategy = _CloudSyncStrategy(broker=broker)
    executor = StrategyExecutor(strategy)

    # _send_startup_cloud_update succeeds and sets _last_updated_cloud
    strategy.send_update_to_cloud = MagicMock(return_value=True)
    executor._send_startup_cloud_update()
    assert hasattr(executor, "_last_updated_cloud")

    # _send_startup_cloud_update catches exceptions cleanly
    strategy.send_update_to_cloud = MagicMock(side_effect=RuntimeError("startup cloud error"))
    executor._send_startup_cloud_update()

    # _send_startup_cloud_update no-ops in backtesting
    strategy.is_backtesting = True
    strategy.send_update_to_cloud = MagicMock()
    executor._send_startup_cloud_update()
    assert strategy.send_update_to_cloud.call_count == 0
    strategy.is_backtesting = False

    # _publish_run_once_final_cloud_state returns False when send_update_to_cloud is non-callable
    strategy.send_update_to_cloud = None
    assert executor._publish_run_once_final_cloud_state() is False

    # _on_error_order isolates error inside 1-arg fallback handler
    strategy.on_error_order = MagicMock(side_effect=[TypeError("takes 1 arg"), RuntimeError("handler boom")])
    executor._on_error_order(Order(strategy.name, Asset("SPY"), 1, Order.OrderSide.BUY), "err")

    # _wake_iteration_after_fill handles missing job and scheduler exception cleanly
    strategy.wake_iteration_on_fill = True
    fake_sched = MagicMock()
    fake_sched.running = True
    fake_sched.get_job.return_value = None
    executor.scheduler = fake_sched
    executor._last_fill_wake = -1e9
    executor._wake_iteration_after_fill(partial=False)

    fake_sched.get_job.side_effect = RuntimeError("scheduler error")
    executor._last_fill_wake = -1e9
    executor._wake_iteration_after_fill(partial=False)

    # sync_broker exhausts retries when _get_balances_at_broker consistently returns None
    broker._get_balances_at_broker = MagicMock(return_value=None)
    executor.sync_broker()
    assert broker._get_balances_at_broker.call_count >= 2


def test_tagged_multileg_package_rejection_preserves_local_error_callback_on_public_and_webull():
    """Locally submitted multileg packages with custom Order.tag must retain local ownership on refusal."""
    from lumibot.brokers.public import Public, PublicAPIError
    from lumibot.brokers.webull import Webull

    exp = date(2027, 6, 18)
    long_call = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=exp, strike=500.0, right="call")
    short_call = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=exp, strike=520.0, right="call")

    def _make_legs(strategy_name: str):
        return [
            Order(strategy_name, long_call, 1, Order.OrderSide.BUY_TO_OPEN, tag="entry"),
            Order(strategy_name, short_call, 1, Order.OrderSide.SELL_TO_OPEN, tag="entry"),
        ]

    # 1) Public.com multileg package with custom tag="entry" definitely rejected by venue
    import threading

    pub = Public.__new__(Public)
    Broker.__init__(
        pub,
        name="Public",
        connect_stream=False,
        data_source=SimpleNamespace(
            SOURCE="PUBLIC",
            market="NASDAQ",
            is_backtesting=False,
            get_datetime=lambda: datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc),
        ),
        start_orders_thread=False,
    )
    pub.logger = logging.getLogger("test_public_multileg_err")
    pub._strategy_name = "CloudSyncStrategy"
    pub._account_id = "acct-pub-1"
    pub._selected_account = lambda: "acct-pub-1"
    pub._foreign_callback_count = 0
    pub._record_foreign_callback = lambda: setattr(pub, "_foreign_callback_count", pub._foreign_callback_count + 1)
    pub._client_lock = threading.Lock()
    pub._client = SimpleNamespace(
        place_multileg_order=MagicMock(
            side_effect=PublicAPIError("place_multileg_order", detail="rejected", uncertain=False)
        )
    )
    pub_events = []
    pub_sub = SimpleNamespace(
        name="CloudSyncStrategy",
        ERROR_ORDER=pub.ERROR_ORDER,
        add_event=lambda ev, payload: pub_events.append((ev, payload)),
    )
    pub._subscribers.append(pub_sub)

    pub_result = pub.submit_orders(_make_legs("CloudSyncStrategy"), is_multileg=True, order_type="debit", price=1.5)
    assert len(pub_result) == 1
    assert pub_result[0].status == pub.ERROR_ORDER
    assert getattr(pub_result[0], "_local_order_ownership", False) is True
    assert pub._foreign_callback_count == 0
    assert any(ev == pub.ERROR_ORDER and payload["order"] is pub_result[0] for ev, payload in pub_events)

    # 2) Webull multileg package with custom tag="entry" definitely rejected by venue
    wb = Webull.__new__(Webull)
    Broker.__init__(
        wb,
        name="Webull",
        connect_stream=False,
        data_source=SimpleNamespace(
            SOURCE="WEBULL",
            market="NASDAQ",
            is_backtesting=False,
            get_datetime=lambda: datetime(2026, 6, 15, 15, 0, tzinfo=timezone.utc),
        ),
        start_orders_thread=False,
    )
    wb.logger = logging.getLogger("test_webull_multileg_err")
    wb._strategy_name = "CloudSyncStrategy"
    wb._selected_account = lambda: "acct-wb-1"
    wb._foreign_callback_count = 0
    wb._record_foreign_callback = lambda: setattr(wb, "_foreign_callback_count", wb._foreign_callback_count + 1)
    wb._client_lock = threading.Lock()
    wb_resp = requests.Response()
    wb_resp.status_code = 400
    wb_resp._content = b'{"error_code": "ORDER_REJECTED"}'
    wb._client = SimpleNamespace(
        order_v3=SimpleNamespace(
            place_order=MagicMock(return_value=wb_resp)
        )
    )
    wb_events = []
    wb_sub = SimpleNamespace(
        name="CloudSyncStrategy",
        ERROR_ORDER=wb.ERROR_ORDER,
        add_event=lambda ev, payload: wb_events.append((ev, payload)),
    )
    wb._subscribers.append(wb_sub)

    wb_result = wb.submit_orders(_make_legs("CloudSyncStrategy"), is_multileg=True, order_type="debit", price=1.5)
    assert len(wb_result) == 1
    assert wb_result[0].status == wb.ERROR_ORDER
    assert getattr(wb_result[0], "_local_order_ownership", False) is True
    assert wb._foreign_callback_count == 0
    assert any(ev == wb.ERROR_ORDER and payload["order"] is wb_result[0] for ev, payload in wb_events)
