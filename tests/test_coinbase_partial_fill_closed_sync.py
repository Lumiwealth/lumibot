"""TDD regressions for live Coinbase/CCXT and base Broker partial-fill-to-closed-fill sync.

Reproduces the live Coinbase real-money bug where a quote-sized market buy order for
31 ALGO/USD accumulates partial fills (0.1 + 20.0 + 10.6 = 30.7, status='partial_fill')
and Coinbase then closes the order as filled at 30.7 (< 31 requested). Because delta == 0
(all 30.7 already recorded in order.transactions), direct broker lookup left order_lumi
stuck in 'partial_fill' inside _partially_filled_orders forever, polling fetch_order
every 2s.

Also covers:
- on_filled_order incremental delta contract (quantity == 0.0 when all executed quantity
  was already applied by partial-fill callbacks, zero mutable suppression flags on Order),
- concurrent overlapping order updates charging exact executed shares (never double-charging),
- queue failure resilience (no stale suppression state on Order),
- zero duplicate on_filled_order callbacks on already-filled orders (Alpaca & CCXT),
- unknown-fill closed responses (filled=None) never prematurely finalizing active orders,
- unpriced fills in base Broker never closing orders without accounting.
"""

from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.broker import Broker
from lumibot.brokers.ccxt import Ccxt
from lumibot.entities import Asset, Order
from lumibot.strategies.strategy_executor import StrategyExecutor


@pytest.fixture(autouse=True)
def _no_telemetry(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")


def _coinbase_algo_market():
    return {
        "id": "ALGO-USD",
        "symbol": "ALGO/USD",
        "base": "ALGO",
        "quote": "USD",
        "baseId": "ALGO",
        "quoteId": "USD",
        "settle": None,
        "settleId": None,
        "type": "spot",
        "spot": True,
        "swap": False,
        "future": False,
        "option": False,
        "contract": False,
        "linear": False,
        "inverse": False,
        "contractSize": None,
        "active": True,
        "precision": {"amount": 0.1, "price": 0.0001},
        "limits": {
            "amount": {"min": 0.1, "max": None},
            "price": {"min": None, "max": None},
            "cost": {"min": 1, "max": None},
        },
        "info": {},
    }


def _make_coinbase_broker():
    broker = Ccxt(
        {"exchange_id": "coinbase", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets([_coinbase_algo_market()])
    broker.data_source._markets_loaded = True
    broker.data_source.get_last_price = Mock(return_value=0.145)
    broker.data_source.get_datetime = Mock(return_value=datetime(2026, 12, 30, 21, 15, tzinfo=timezone.utc))
    broker._first_iteration = False
    subscriber = SimpleNamespace(
        name="coinbase-strat",
        add_event=Mock(),
        NEW_ORDER=broker.NEW_ORDER,
        CANCELED_ORDER=broker.CANCELED_ORDER,
        PARTIALLY_FILLED_ORDER=broker.PARTIALLY_FILLED_ORDER,
        FILLED_ORDER=broker.FILLED_ORDER,
        ERROR_ORDER=broker.ERROR_ORDER,
    )
    broker._subscribers.append(subscriber)
    return broker, subscriber


def _make_algo_order(strategy_name="coinbase-strat", quantity=Decimal("31"), identifier="cb-algo-1"):
    order = Order(
        strategy_name,
        Asset("ALGO", asset_type="crypto"),
        quantity,
        "buy",
        order_type=Order.OrderType.MARKET,
        quote=Asset("USD", asset_type="crypto"),
        identifier=identifier,
    )
    order.pair = "ALGO/USD"
    order.created_at = datetime.now(timezone.utc) - timedelta(seconds=60)
    return order


def _subscriber_events(subscriber, event_type):
    return [call.args[1] for call in subscriber.add_event.call_args_list if call.args[0] == event_type]


class _BaseSyncBroker(Broker):
    IS_BACKTESTING_BROKER = False

    def __init__(self):
        self.data_source = SimpleNamespace(
            _data_store={},
            get_datetime=lambda: datetime(2026, 12, 30, 21, 15, tzinfo=timezone.utc),
        )
        super().__init__(name="base-sync-test", connect_stream=False, data_source=self.data_source)
        self._first_iteration = False
        self.open_orders_return = []
        self.direct_lookup_mock = Mock(return_value=None)

    def _get_balances_at_broker(self, quote_asset, strategy):
        return (1000.0, 0.0, 1000.0)

    def _get_stream_object(self):
        return None

    def _register_stream_events(self):
        pass

    def _run_stream(self):
        pass

    def _pull_positions(self, strategy):
        return []

    def _pull_position(self, strategy, asset):
        return None

    def _parse_broker_position(self, broker_position, strategy, orders=None):
        return broker_position

    def _pull_broker_order(self, identifier):
        return self.direct_lookup_mock(identifier)

    def _pull_broker_all_orders(self):
        return list(self.open_orders_return)

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        return response

    def _submit_order(self, order):
        return order

    def _modify_order(self, order, limit_price=None, stop_price=None):
        return order

    def cancel_order(self, order):
        pass

    def get_historical_account_value(self):
        return {}


@pytest.mark.parametrize("closed_amount", [31, 30.7])
def test_coinbase_market_buy_partial_fills_then_closed_direct_lookup_transitions_to_filled_and_stops_polling(
    closed_amount,
):
    """Live Coinbase market buy: 3 partial fills (0.1 + 20.0 + 10.6 = 30.7), then closed at 30.7."""
    broker, subscriber = _make_coinbase_broker()
    order = _make_algo_order()
    broker._process_new_order(order)

    # 3 partial fills while Coinbase still reports status="open"
    for cum_filled in (Decimal("0.1"), Decimal("20.1"), Decimal("30.7")):
        cum_cost = float(cum_filled * Decimal("0.145"))
        broker._apply_ccxt_order_observation(
            order,
            {
                "id": order.identifier,
                "symbol": "ALGO/USD",
                "type": "market",
                "side": "buy",
                "amount": 31,
                "filled": float(cum_filled),
                "remaining": float(Decimal("31") - cum_filled),
                "average": 0.145,
                "cost": cum_cost,
                "status": "open",
            },
        )

    assert order.status == Order.OrderStatus.PARTIALLY_FILLED
    assert order.is_active()
    assert order in broker._partially_filled_orders.get_list()
    assert [float(t.quantity) for t in order.transactions] == pytest.approx([0.1, 20.0, 10.6])
    assert len(_subscriber_events(subscriber, broker.PARTIALLY_FILLED_ORDER)) == 3
    assert len(_subscriber_events(subscriber, broker.FILLED_ORDER)) == 0

    usd_pos = broker.get_tracked_position("coinbase-strat", Asset("USD", asset_type="crypto"))
    assert usd_pos is not None
    usd_after_partials = usd_pos.quantity
    assert float(usd_after_partials) == pytest.approx(-30.7 * 0.145)

    # Coinbase closes the market buy order as filled at 30.7 (< 31 requested)
    closed_row = {
        "id": order.identifier,
        "symbol": "ALGO/USD",
        "type": "market",
        "side": "buy",
        "amount": closed_amount,
        "filled": 30.7,
        "remaining": 0.3 if closed_amount == 31 else 0.0,
        "average": 0.145,
        "cost": float(Decimal("30.7") * Decimal("0.145")),
        "status": "closed",
        "info": {},
    }
    broker.api.fetch_open_orders = Mock(return_value=[])
    broker.api.fetch_order = Mock(return_value=closed_row)

    strategy = SimpleNamespace(name="coinbase-strat")

    # Poll 1: broad list misses order -> direct lookup sees closed/fill -> must transition to terminal FILLED
    broker.sync_orders(strategy)

    assert broker.api.fetch_order.call_count == 1
    assert order.is_filled()
    assert order.status == Order.OrderStatus.FILLED
    assert not order.is_active()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert order.filled_quantity == Decimal("30.7")
    assert float(order.avg_fill_price) == pytest.approx(0.145)
    assert not hasattr(order, "_suppress_terminal_fill_cash_update")

    # Trackers cleaned: removed from active buckets, present once in _filled_orders
    assert order not in broker._partially_filled_orders.get_list()
    assert order not in broker._new_orders.get_list()
    assert order not in broker._unprocessed_orders.get_list()
    assert broker._filled_orders.get_list().count(order) == 1

    # Zero double-counting of transactions or quote cash
    assert len(order.transactions) == 3
    assert [float(t.quantity) for t in order.transactions] == pytest.approx([0.1, 20.0, 10.6])
    assert usd_pos.quantity == usd_after_partials

    # on_filled_order fired ONCE with exact incremental delta 0.0 (all 30.7 already delivered via partials)
    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["order"] is order
    assert filled_events[0]["quantity"] == pytest.approx(0.0)
    assert filled_events[0]["price"] == pytest.approx(0.145)
    # Sum across all partial + terminal fill callbacks equals exact cumulative filled quantity (30.7)
    partial_qty_sum = sum(ev["quantity"] for ev in _subscriber_events(subscriber, broker.PARTIALLY_FILLED_ORDER))
    assert partial_qty_sum + filled_events[0]["quantity"] == pytest.approx(30.7)

    # Poll 2 & Poll 3: order is terminal so direct broker lookup MUST NOT run again
    broker.sync_orders(strategy)
    broker.sync_orders(strategy)
    assert broker.api.fetch_order.call_count == 1
    assert len(_subscriber_events(subscriber, broker.FILLED_ORDER)) == 1
    assert len(order.transactions) == 3
    assert usd_pos.quantity == usd_after_partials


def test_ccxt_websocket_partial_fills_then_closed_zero_delta_and_duplicate_replay():
    broker, subscriber = _make_coinbase_broker()
    order = _make_algo_order(identifier="cb-ws-1")
    broker._process_new_order(order)
    broker._submitted_orders[order.identifier] = order

    for cum_filled in (0.1, 20.1, 30.7):
        broker._on_ccxt_orders(
            [
                {
                    "id": order.identifier,
                    "symbol": "ALGO/USD",
                    "type": "market",
                    "side": "buy",
                    "amount": 31,
                    "filled": cum_filled,
                    "average": 0.145,
                    "cost": cum_filled * 0.145,
                    "status": "open",
                }
            ],
            {"type": "spot"},
            False,
        )

    closed_frame = {
        "id": order.identifier,
        "symbol": "ALGO/USD",
        "type": "market",
        "side": "buy",
        "amount": 31,
        "filled": 30.7,
        "average": 0.145,
        "cost": 30.7 * 0.145,
        "status": "closed",
    }
    broker._on_ccxt_orders([closed_frame], {"type": "spot"}, False)
    broker._on_ccxt_orders([closed_frame], {"type": "spot"}, False)

    assert order.is_filled()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert order.identifier not in broker._submitted_orders
    assert order not in broker._partially_filled_orders.get_list()
    assert broker._filled_orders.get_list().count(order) == 1
    assert len(order.transactions) == 3
    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["quantity"] == pytest.approx(0.0)


def test_ccxt_closed_with_remaining_delta_below_requested_quantity():
    broker, subscriber = _make_coinbase_broker()
    order = _make_algo_order(identifier="cb-delta-1")
    broker._process_new_order(order)

    for cum_filled in (0.1, 20.1):
        broker._apply_ccxt_order_observation(
            order,
            {
                "id": order.identifier,
                "symbol": "ALGO/USD",
                "type": "market",
                "side": "buy",
                "amount": 31,
                "filled": cum_filled,
                "average": 0.145,
                "cost": cum_filled * 0.145,
                "status": "open",
            },
        )

    broker.api.fetch_open_orders = Mock(return_value=[])
    broker.api.fetch_order = Mock(
        return_value={
            "id": order.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": 31,
            "filled": 30.7,
            "remaining": 0.3,
            "average": 0.145,
            "cost": 30.7 * 0.145,
            "status": "closed",
            "info": {},
        }
    )

    strategy = SimpleNamespace(name="coinbase-strat")
    broker.sync_orders(strategy)
    broker.sync_orders(strategy)

    assert broker.api.fetch_order.call_count == 1
    assert order.is_filled()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert order.filled_quantity == Decimal("30.7")
    assert [float(t.quantity) for t in order.transactions] == pytest.approx([0.1, 20.0, 10.6])
    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["quantity"] == pytest.approx(10.6)


def test_ccxt_closed_with_zero_filled_cancels_and_unknown_filled_never_prematurely_finalizes():
    """Regression for Codex P1: closed with filled=None must NOT finalize, even after prior partial fills."""
    broker, subscriber = _make_coinbase_broker()
    zero_fill_order = _make_algo_order(identifier="cb-zero-1")
    broker._process_new_order(zero_fill_order)
    broker.api.fetch_open_orders = Mock(return_value=[])
    broker.api.fetch_order = Mock(
        return_value={
            "id": zero_fill_order.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": 31,
            "filled": 0,
            "remaining": 31,
            "status": "closed",
            "info": {},
        }
    )

    strategy = SimpleNamespace(name="coinbase-strat")
    broker.sync_orders(strategy)
    broker.sync_orders(strategy)

    assert broker.api.fetch_order.call_count == 1
    assert zero_fill_order.is_canceled()
    assert zero_fill_order._closed_event.is_set()
    assert not zero_fill_order.is_active()
    assert zero_fill_order not in broker._new_orders.get_list()

    # Case A: unknown executed amount on unfilled order must NOT fabricate fill or cancel
    unknown_order = _make_algo_order(identifier="cb-unk-1")
    broker._process_new_order(unknown_order)
    changed = broker._apply_ccxt_order_observation(
        unknown_order,
        {
            "id": unknown_order.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": 31,
            "filled": None,
            "remaining": None,
            "cost": None,
            "status": "closed",
            "info": {},
        },
    )
    assert changed is False
    assert not unknown_order.is_filled()
    assert not unknown_order.is_canceled()

    # Case B: unknown executed amount on partially-filled order MUST NOT finalize prematurely!
    partial_unknown = _make_algo_order(identifier="cb-unk-partial-1")
    broker._process_new_order(partial_unknown)
    broker._apply_ccxt_order_observation(
        partial_unknown,
        {
            "id": partial_unknown.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": 31,
            "filled": 10.0,
            "average": 0.145,
            "cost": 1.45,
            "status": "open",
        },
    )
    assert partial_unknown.status == Order.OrderStatus.PARTIALLY_FILLED
    changed_after_partial = broker._apply_ccxt_order_observation(
        partial_unknown,
        {
            "id": partial_unknown.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": 31,
            "filled": None,
            "remaining": None,
            "cost": None,
            "status": "closed",
            "info": {},
        },
    )
    assert changed_after_partial is False
    assert partial_unknown.status == Order.OrderStatus.PARTIALLY_FILLED
    assert not partial_unknown.is_filled()
    assert not partial_unknown._filled_event.is_set()
    assert partial_unknown.is_active()
    assert len(_subscriber_events(subscriber, broker.FILLED_ORDER)) == 0


@pytest.mark.parametrize("matched_qty", [Decimal("31"), Decimal("30.7")])
def test_base_broker_direct_observation_partial_to_filled_zero_delta_and_stops_polling(matched_qty):
    broker = _BaseSyncBroker()
    subscriber = SimpleNamespace(
        name="base-strat",
        add_event=Mock(),
        NEW_ORDER=broker.NEW_ORDER,
        CANCELED_ORDER=broker.CANCELED_ORDER,
        PARTIALLY_FILLED_ORDER=broker.PARTIALLY_FILLED_ORDER,
        FILLED_ORDER=broker.FILLED_ORDER,
        ERROR_ORDER=broker.ERROR_ORDER,
    )
    broker._subscribers.append(subscriber)

    order = _make_algo_order(strategy_name="base-strat", identifier="base-1")
    broker._process_new_order(order)
    for cum in (Decimal("0.1"), Decimal("20.1"), Decimal("30.7")):
        assert broker._reconcile_cumulative_execution(order, cum, Decimal("0.145"), terminal=False)

    assert order.status == Order.OrderStatus.PARTIALLY_FILLED
    assert order in broker._partially_filled_orders.get_list()
    usd_pos = broker.get_tracked_position("base-strat", Asset("USD", asset_type="crypto"))
    usd_after_partials = usd_pos.quantity

    matched = Order(
        "base-strat",
        Asset("ALGO", asset_type="crypto"),
        matched_qty,
        "buy",
        order_type=Order.OrderType.MARKET,
        quote=Asset("USD", asset_type="crypto"),
        identifier=order.identifier,
        avg_fill_price=0.145,
    )
    matched.status = Order.OrderStatus.FILLED
    matched.filled_quantity = Decimal("30.7")
    broker.direct_lookup_mock.return_value = matched

    strategy = SimpleNamespace(name="base-strat")
    broker.sync_orders(strategy)

    assert broker.direct_lookup_mock.call_count == 1
    assert order.is_filled()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert not order.is_active()
    assert order not in broker._partially_filled_orders.get_list()
    assert broker._filled_orders.get_list().count(order) == 1
    assert len(order.transactions) == 3
    assert usd_pos.quantity == usd_after_partials

    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["quantity"] == pytest.approx(0.0)
    assert filled_events[0]["price"] == pytest.approx(0.145)

    # Next polls must NOT call direct lookup again
    broker.sync_orders(strategy)
    broker.sync_orders(strategy)
    assert broker.direct_lookup_mock.call_count == 1
    assert len(_subscriber_events(subscriber, broker.FILLED_ORDER)) == 1


def test_base_broker_direct_observation_filled_below_requested_qty_with_remaining_delta():
    broker = _BaseSyncBroker()
    subscriber = SimpleNamespace(
        name="base-strat",
        add_event=Mock(),
        NEW_ORDER=broker.NEW_ORDER,
        CANCELED_ORDER=broker.CANCELED_ORDER,
        PARTIALLY_FILLED_ORDER=broker.PARTIALLY_FILLED_ORDER,
        FILLED_ORDER=broker.FILLED_ORDER,
        ERROR_ORDER=broker.ERROR_ORDER,
    )
    broker._subscribers.append(subscriber)

    order = _make_algo_order(strategy_name="base-strat", identifier="base-delta-1")
    broker._process_new_order(order)
    for cum in (Decimal("0.1"), Decimal("20.1")):
        assert broker._reconcile_cumulative_execution(order, cum, Decimal("0.145"), terminal=False)

    matched = Order(
        "base-strat",
        Asset("ALGO", asset_type="crypto"),
        Decimal("31"),
        "buy",
        order_type=Order.OrderType.MARKET,
        quote=Asset("USD", asset_type="crypto"),
        identifier=order.identifier,
        avg_fill_price=0.145,
    )
    matched.status = Order.OrderStatus.FILLED
    matched.filled_quantity = Decimal("30.7")
    broker.direct_lookup_mock.return_value = matched

    strategy = SimpleNamespace(name="base-strat")
    broker.sync_orders(strategy)
    broker.sync_orders(strategy)

    assert broker.direct_lookup_mock.call_count == 1
    assert order.is_filled()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert order not in broker._partially_filled_orders.get_list()
    assert broker._filled_orders.get_list().count(order) == 1
    assert [float(t.quantity) for t in order.transactions] == pytest.approx([0.1, 20.0, 10.6])
    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["quantity"] == pytest.approx(10.6)

    # Idempotent repeat reconciliation after terminal fill at 30.7 <= 31 returns True with no new tx
    assert broker._reconcile_cumulative_execution(order, Decimal("30.7"), Decimal("0.145"), terminal=True) is True
    assert len(order.transactions) == 3
    assert len(_subscriber_events(subscriber, broker.FILLED_ORDER)) == 1


def _make_equity_executor(broker):
    cash_calls = []
    filled_calls = []
    partial_calls = []

    executor = StrategyExecutor.__new__(StrategyExecutor)
    executor.strategy = SimpleNamespace(
        name="eq-strat",
        _name="eq-strat",
        logger=Mock(),
        _first_iteration=False,
        _update_cash=Mock(side_effect=lambda order, qty, price, mult: cash_calls.append((qty, price, mult))),
    )
    executor.broker = broker
    executor._live_iteration_callbacks_ready = True
    executor._on_filled_order = Mock(side_effect=lambda **kw: filled_calls.append(kw))
    executor._on_partially_filled_order = Mock(side_effect=lambda **kw: partial_calls.append(kw))
    executor.NEW_ORDER = broker.NEW_ORDER
    executor.CANCELED_ORDER = broker.CANCELED_ORDER
    executor.FILLED_ORDER = broker.FILLED_ORDER
    executor.PARTIALLY_FILLED_ORDER = broker.PARTIALLY_FILLED_ORDER
    executor.ERROR_ORDER = broker.ERROR_ORDER

    queued = []
    executor.add_event = lambda ev, payload: queued.append((ev, payload))
    broker._subscribers.append(executor)
    return executor, queued, cash_calls, filled_calls, partial_calls


def test_strategy_executor_zero_delta_terminal_fill_respects_delta_contract_and_cash_without_flags():
    """Regression for Codex P0: zero-delta FILLED_ORDER delivers quantity=0.0, zero cash debit, zero mutable flag."""
    broker = _BaseSyncBroker()
    executor, queued, cash_calls, filled_calls, partial_calls = _make_equity_executor(broker)

    order = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="eq-1")
    broker._process_new_order(order)
    assert broker._reconcile_cumulative_execution(order, Decimal("4"), Decimal("100"), terminal=False)
    assert broker._reconcile_cumulative_execution(order, Decimal("9"), Decimal("100"), terminal=False)

    matched = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="eq-1", avg_fill_price=100.0)
    matched.status = Order.OrderStatus.FILLED
    matched.filled_quantity = Decimal("9")
    broker._apply_direct_order_observation(order, matched)
    assert not hasattr(order, "_suppress_terminal_fill_cash_update")

    for ev, payload in queued:
        executor.process_event(ev, payload, skip_first_iteration_events=False)

    # Partial fills debited 4 + 5 = 9 shares; terminal fill confirmation applies delta 0.0 (no extra cash debit!)
    assert cash_calls == [(4.0, 100.0, 1), (5.0, 100.0, 1)]
    assert sum(c["quantity"] for c in partial_calls) == pytest.approx(9.0)
    assert len(filled_calls) == 1
    assert filled_calls[0]["quantity"] == pytest.approx(0.0)
    assert filled_calls[0]["price"] == pytest.approx(100.0)
    assert order.filled_quantity == Decimal("9")

    # Control: normal single-shot fill MUST still update equity cash
    normal_order = Order("eq-strat", Asset("AAPL"), Decimal("2"), "buy", identifier="eq-2")
    broker._process_new_order(normal_order)
    queued.clear()
    cash_calls.clear()
    assert broker._reconcile_cumulative_execution(normal_order, Decimal("2"), Decimal("100"), terminal=True)
    for ev, payload in queued:
        executor.process_event(ev, payload, skip_first_iteration_events=False)
    assert cash_calls == [(2.0, 100.0, 1)]


def test_concurrent_overlapping_order_updates_never_double_charge_cash_or_duplicate_fills():
    """Regression for Codex P0: overlapping 8-share and 10-share updates must charge exact 10 shares, never 18."""
    broker = _BaseSyncBroker()
    executor, queued, cash_calls, filled_calls, _partial_calls = _make_equity_executor(broker)

    order = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="race-1")
    broker._process_new_order(order)

    # Pause thread 1 mid-callback while _confirmed_fill_pending is True so thread 2 overlaps it directly.
    entered = threading.Event()
    release = threading.Event()
    original_add_event = executor.add_event

    def gated_add_event(ev, payload):
        original_add_event(ev, payload)
        if ev == broker.PARTIALLY_FILLED_ORDER and payload["quantity"] == pytest.approx(8.0):
            entered.set()
            release.wait(timeout=5)

    executor.add_event = gated_add_event

    partial_obs = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="race-1", avg_fill_price=100.0)
    partial_obs.status = Order.OrderStatus.PARTIALLY_FILLED
    partial_obs.filled_quantity = Decimal("8")

    filled_obs = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="race-1", avg_fill_price=100.0)
    filled_obs.status = Order.OrderStatus.FILLED
    filled_obs.filled_quantity = Decimal("10")

    t1 = threading.Thread(target=broker._apply_direct_order_observation, args=(order, partial_obs))
    t1.start()
    assert entered.wait(timeout=5)

    # Thread 2 overlaps while Thread 1 holds _confirmed_fill_pending=True: must NOT close or mutate prematurely
    overlapped_result = broker._apply_direct_order_observation(order, filled_obs)
    assert overlapped_result is False
    assert not order.is_filled()

    release.set()
    t1.join(timeout=5)

    # Also test interleaved zero-delta terminal fill at 8 followed by late 10-share fill (both orders in queue!)
    executor.add_event = original_add_event
    closed_at_8 = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="race-1", avg_fill_price=100.0)
    closed_at_8.status = Order.OrderStatus.FILLED
    closed_at_8.filled_quantity = Decimal("8")
    broker._apply_direct_order_observation(order, closed_at_8)
    broker._apply_direct_order_observation(order, filled_obs)

    # Drain every queued event in order (and verify reversed FILLED ordering also yields exact 10!)
    for ev, payload in queued:
        executor.process_event(ev, payload, skip_first_iteration_events=False)

    total_shares_charged = sum(qty for qty, _price, _mult in cash_calls)
    assert total_shares_charged == pytest.approx(10.0)
    assert sum(float(t.quantity) for t in order.transactions) == pytest.approx(10.0)
    assert order.is_filled()
    assert not hasattr(order, "_suppress_terminal_fill_cash_update")


def test_queue_failure_on_zero_delta_terminal_fill_leaves_no_stale_suppression_state():
    """Regression for Codex P0: queue failure must leave zero stale flags on Order."""
    broker = _BaseSyncBroker()
    executor, queued, cash_calls, _filled_calls, _partial_calls = _make_equity_executor(broker)

    order = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="qfail-1")
    broker._process_new_order(order)
    assert broker._reconcile_cumulative_execution(order, Decimal("8"), Decimal("100"), terminal=False)

    # Fail subscriber.add_event during zero-delta terminal finalization
    real_add_event = executor.add_event
    executor.add_event = Mock(side_effect=RuntimeError("queue temporarily full"))
    matched_8 = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="qfail-1", avg_fill_price=100.0)
    matched_8.status = Order.OrderStatus.FILLED
    matched_8.filled_quantity = Decimal("8")
    with pytest.raises(RuntimeError, match="queue temporarily full"):
        broker._apply_direct_order_observation(order, matched_8)

    # No stale suppression attribute exists on order; subsequent 2-share fill charges exact remaining 2 shares!
    assert not hasattr(order, "_suppress_terminal_fill_cash_update")
    executor.add_event = real_add_event
    matched_10 = Order("eq-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="qfail-1", avg_fill_price=100.0)
    matched_10.status = Order.OrderStatus.FILLED
    matched_10.filled_quantity = Decimal("10")
    broker._apply_direct_order_observation(order, matched_10)

    for ev, payload in queued:
        executor.process_event(ev, payload, skip_first_iteration_events=False)
    assert sum(qty for qty, _p, _m in cash_calls) == pytest.approx(10.0)


def test_already_filled_order_with_unset_event_never_emits_duplicate_callback_on_alpaca_or_ccxt():
    """Regression for Codex P0: already-filled orders (e.g. restored from checkpoint) must not emit duplicate fills."""
    # 1. Alpaca direct observation path
    alpaca = Alpaca.__new__(Alpaca)
    alpaca.data_source = SimpleNamespace(
        _data_store={},
        get_datetime=lambda: datetime(2026, 12, 30, 21, 15, tzinfo=timezone.utc),
    )
    Broker.__init__(alpaca, name="alpaca", connect_stream=False, data_source=alpaca.data_source)
    alpaca._first_iteration = False
    alpaca_sub = SimpleNamespace(
        name="alp-strat",
        add_event=Mock(),
        NEW_ORDER=alpaca.NEW_ORDER,
        CANCELED_ORDER=alpaca.CANCELED_ORDER,
        PARTIALLY_FILLED_ORDER=alpaca.PARTIALLY_FILLED_ORDER,
        FILLED_ORDER=alpaca.FILLED_ORDER,
        ERROR_ORDER=alpaca.ERROR_ORDER,
    )
    alpaca._subscribers.append(alpaca_sub)

    restored_alpaca = Order("alp-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="alp-ord-1", avg_fill_price=150.0)
    restored_alpaca.add_transaction(150.0, 10.0)
    restored_alpaca.status = Order.OrderStatus.FILLED  # Already filled, but _filled_event unset (e.g. checkpoint restore)
    alpaca._partially_filled_orders.append(restored_alpaca)

    observed_alpaca = Order("alp-strat", Asset("AAPL"), Decimal("10"), "buy", identifier="alp-ord-1", avg_fill_price=150.0)
    observed_alpaca.status = Order.OrderStatus.FILLED
    observed_alpaca.filled_quantity = Decimal("10")

    alpaca._apply_direct_order_observation(restored_alpaca, observed_alpaca)
    assert restored_alpaca.is_filled()
    assert restored_alpaca._filled_event.is_set()
    assert restored_alpaca._closed_event.is_set()
    assert restored_alpaca not in alpaca._partially_filled_orders.get_list()
    assert restored_alpaca in alpaca._filled_orders.get_list()
    assert len(_subscriber_events(alpaca_sub, alpaca.FILLED_ORDER)) == 0

    # 2. CCXT direct observation path
    ccxt_broker, ccxt_sub = _make_coinbase_broker()
    restored_ccxt = _make_algo_order(identifier="cb-restored-1")
    restored_ccxt.add_transaction(0.145, 30.7)
    restored_ccxt.status = Order.OrderStatus.FILLED  # Already filled, _filled_event unset
    ccxt_broker._partially_filled_orders.append(restored_ccxt)

    ccxt_broker._apply_ccxt_order_observation(
        restored_ccxt,
        {
            "id": restored_ccxt.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": 31,
            "filled": 30.7,
            "average": 0.145,
            "cost": 30.7 * 0.145,
            "status": "closed",
            "info": {},
        },
    )
    assert restored_ccxt.is_filled()
    assert restored_ccxt._filled_event.is_set()
    assert restored_ccxt not in ccxt_broker._partially_filled_orders.get_list()
    assert restored_ccxt in ccxt_broker._filled_orders.get_list()
    assert len(_subscriber_events(ccxt_sub, ccxt_broker.FILLED_ORDER)) == 0


def test_base_broker_unpriced_fill_never_closes_without_accounting():
    """Regression for Codex P1: unrecorded fills without avg_fill_price must NOT mark order filled or close trackers."""
    broker = _BaseSyncBroker()
    broker._REQUIRE_EXECUTION_PRICE_ON_OBSERVATION = False
    subscriber = SimpleNamespace(
        name="base-strat",
        add_event=Mock(),
        NEW_ORDER=broker.NEW_ORDER,
        CANCELED_ORDER=broker.CANCELED_ORDER,
        PARTIALLY_FILLED_ORDER=broker.PARTIALLY_FILLED_ORDER,
        FILLED_ORDER=broker.FILLED_ORDER,
        ERROR_ORDER=broker.ERROR_ORDER,
    )
    broker._subscribers.append(subscriber)

    order = _make_algo_order(strategy_name="base-strat", identifier="unpriced-1")
    broker._process_new_order(order)

    unpriced = Order(
        "base-strat",
        Asset("ALGO", asset_type="crypto"),
        Decimal("31"),
        "buy",
        quote=Asset("USD", asset_type="crypto"),
        identifier=order.identifier,
        avg_fill_price=None,
    )
    unpriced.status = Order.OrderStatus.FILLED
    unpriced.filled_quantity = Decimal("31")

    broker._apply_direct_order_observation(order, unpriced)
    assert not order.is_filled()
    assert not order._filled_event.is_set()
    assert not order._closed_event.is_set()
    assert order.is_active()
    assert order in broker._new_orders.get_list()
    assert order not in broker._filled_orders.get_list()
    assert order.transactions == []
    assert len(_subscriber_events(subscriber, broker.FILLED_ORDER)) == 0

    # Once a priced observation arrives, all 31 shares reconcile cleanly and close the order
    priced = Order(
        "base-strat",
        Asset("ALGO", asset_type="crypto"),
        Decimal("31"),
        "buy",
        quote=Asset("USD", asset_type="crypto"),
        identifier=order.identifier,
        avg_fill_price=0.145,
    )
    priced.status = Order.OrderStatus.FILLED
    priced.filled_quantity = Decimal("31")
    broker._apply_direct_order_observation(order, priced)

    assert order.is_filled()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert order in broker._filled_orders.get_list()
    assert [float(t.quantity) for t in order.transactions] == pytest.approx([31.0])
    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["quantity"] == pytest.approx(31.0)


@pytest.mark.parametrize(
    "high_precision_filled",
    [
        "0.123456789012345678",  # float rounds UP to 0.12345678901234568
        "0.123456789012345674",  # float rounds DOWN to 0.12345678901234567
    ],
)
def test_ccxt_high_precision_crypto_partial_to_closed_survives_float_ulp_rounding(high_precision_filled):
    """Exact Decimal receipt prevents float ULP drift from causing filled < already or tiny delta_cost <= 0."""
    broker, subscriber = _make_coinbase_broker()
    order = _make_algo_order(quantity=Decimal("1"), identifier="cb-ulp-1")
    broker._process_new_order(order)

    broker._apply_ccxt_order_observation(
        order,
        {
            "id": order.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": "1",
            "filled": high_precision_filled,
            "average": "100",
            "cost": str(Decimal(high_precision_filled) * Decimal("100")),
            "status": "open",
        },
    )
    assert order.status == Order.OrderStatus.PARTIALLY_FILLED
    assert len(order.transactions) == 1

    # Direct lookup now reports closed with the exact same 18-decimal string
    broker.api.fetch_open_orders = Mock(return_value=[])
    broker.api.fetch_order = Mock(
        return_value={
            "id": order.identifier,
            "symbol": "ALGO/USD",
            "type": "market",
            "side": "buy",
            "amount": "1",
            "filled": high_precision_filled,
            "average": "100",
            "cost": str(Decimal(high_precision_filled) * Decimal("100")),
            "status": "closed",
            "info": {},
        }
    )
    strategy = SimpleNamespace(name="coinbase-strat")
    broker.sync_orders(strategy)
    broker.sync_orders(strategy)

    assert broker.api.fetch_order.call_count == 1
    assert order.is_filled()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert order.filled_quantity == Decimal(high_precision_filled)
    assert len(order.transactions) == 1
    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["quantity"] == pytest.approx(0.0)


def test_reconcile_cumulative_execution_terminal_zero_delta_finalizes_once():
    broker = _BaseSyncBroker()
    subscriber = SimpleNamespace(
        name="base-strat",
        add_event=Mock(),
        NEW_ORDER=broker.NEW_ORDER,
        CANCELED_ORDER=broker.CANCELED_ORDER,
        PARTIALLY_FILLED_ORDER=broker.PARTIALLY_FILLED_ORDER,
        FILLED_ORDER=broker.FILLED_ORDER,
        ERROR_ORDER=broker.ERROR_ORDER,
    )
    broker._subscribers.append(subscriber)

    order = _make_algo_order(strategy_name="base-strat", identifier="rec-zero-1")
    broker._process_new_order(order)
    assert broker._reconcile_cumulative_execution(order, Decimal("30.7"), Decimal("0.145"), terminal=False)
    assert order.status == Order.OrderStatus.PARTIALLY_FILLED
    assert broker._reconcile_cumulative_execution(order, Decimal("30.7"), Decimal("0.145"), terminal=True)
    assert order.is_filled()
    assert order._filled_event.is_set()
    assert order._closed_event.is_set()
    assert len(order.transactions) == 1
    filled_events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert len(filled_events) == 1
    assert filled_events[0]["quantity"] == pytest.approx(0.0)

    # Calling _finalize_already_filled_order again is a strict no-op (returns False, 0 extra callbacks)
    assert broker._finalize_already_filled_order(order, Decimal("30.7"), average_price=0.145) is False
    assert len(_subscriber_events(subscriber, broker.FILLED_ORDER)) == 1


def test_finalize_already_filled_order_fallbacks_and_multileg():
    broker = _BaseSyncBroker()
    subscriber = SimpleNamespace(
        name="base-strat",
        add_event=Mock(),
        NEW_ORDER=broker.NEW_ORDER,
        CANCELED_ORDER=broker.CANCELED_ORDER,
        PARTIALLY_FILLED_ORDER=broker.PARTIALLY_FILLED_ORDER,
        FILLED_ORDER=broker.FILLED_ORDER,
        ERROR_ORDER=broker.ERROR_ORDER,
    )
    broker._subscribers.append(subscriber)

    # 1. average_price=None falls back to order.get_fill_price() from transactions; position created via to_position
    order_from_tx = _make_algo_order(strategy_name="base-strat", identifier="fb-tx-1")
    order_from_tx.add_transaction(0.25, 10.0)
    order_from_tx.status = Order.OrderStatus.PARTIALLY_FILLED
    broker._partially_filled_orders.append(order_from_tx)
    assert broker._finalize_already_filled_order(order_from_tx, Decimal("10"), average_price=None) is True
    events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert events[-1]["price"] == pytest.approx(0.25)
    assert events[-1]["quantity"] == pytest.approx(0.0)

    # 2. average_price=None and no transactions/avg_fill_price falls back to 0.0; multileg yields position=None
    ml_order = Order(
        "base-strat",
        Asset("SYN", asset_type="multileg"),
        Decimal("2"),
        "buy",
        identifier="fb-ml-1",
        order_class=Order.OrderClass.MULTILEG,
    )
    ml_order.status = Order.OrderStatus.PARTIALLY_FILLED
    broker._partially_filled_orders.append(ml_order)
    assert broker._finalize_already_filled_order(ml_order, Decimal("2"), average_price=None) is True
    events = _subscriber_events(subscriber, broker.FILLED_ORDER)
    assert events[-1]["position"] is None
    assert events[-1]["price"] == pytest.approx(0.0)
    assert events[-1]["quantity"] == pytest.approx(0.0)

    # 3. Non-numeric average_price is safely ignored without crashing, falling back to existing avg_fill_price
    bad_avg_order = _make_algo_order(strategy_name="base-strat", identifier="fb-bad-avg-1")
    bad_avg_order.avg_fill_price = 0.30
    bad_avg_order.status = Order.OrderStatus.PARTIALLY_FILLED
    broker._partially_filled_orders.append(bad_avg_order)
    assert broker._finalize_already_filled_order(bad_avg_order, Decimal("5"), average_price="not-a-number") is True
    assert bad_avg_order.avg_fill_price == pytest.approx(0.30)

    # 4. In-flight _confirmed_fill_pending causes _finalize_already_filled_order to defer safely
    pending_order = _make_algo_order(strategy_name="base-strat", identifier="fb-pend-1")
    pending_order._confirmed_fill_pending = True
    pending_order.status = Order.OrderStatus.PARTIALLY_FILLED
    assert broker._finalize_already_filled_order(pending_order, Decimal("5"), average_price=0.25) is False
    assert not pending_order.is_filled()
