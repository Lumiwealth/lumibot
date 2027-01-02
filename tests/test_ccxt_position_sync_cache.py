"""TDD regressions for live CCXT position-sync burst caching and real-money safety invariants.

Reproduces the multi-pair live CCXT scan storm where calling ``self.get_position(asset)``
repeatedly inside one trading iteration defaulted to ``ttl_seconds=0.0`` and fired hundreds
of redundant ``fetch_balance()`` REST calls per iteration.

Also proves every real-money freshness invariant:
* 200 sequential ``get_position()`` calls in one iteration execute 1 ``_fetch_balance()`` call;
* ``sync_broker()`` + 200 ``get_position()`` calls in a full live iteration execute 1 ``fetch_balance()`` call;
* ``submit_order()``, ``cancel_order()``, ``modify_order()``, fill callbacks, and stream
  balance/order pushes immediately invalidate cached positions so the next read hits the broker;
* explicit ``max_age=0`` and ``broker_refresh_ttl_seconds=0`` always force a fresh broker read;
* advancing past the freshness TTL or starting a new trading iteration always reads fresh;
* ``LUMIBOT_LIVE_POSITION_CACHE_TTL=0`` disables caching completely;
* concurrent fills arriving while a position sync is in flight prevent caching stale state;
* failed reads never poison the cache;
* ``get_cash()`` and ``get_portfolio_value()`` always read fresh balances;
* live ``SpeedSummary`` counts real CCXT REST requests accurately.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock

import ccxt
import pytest

import lumibot.brokers.broker as broker_module
import lumibot.brokers.ccxt as ccxt_module
import lumibot.strategies.strategy_executor as executor_module
from lumibot.brokers.ccxt import Ccxt
from lumibot.entities import Asset, Order
from lumibot.strategies.strategy import Strategy


class _Clock:
    def __init__(self, start: float = 10_000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
    monkeypatch.delenv("LUMIBOT_LIVE_POSITION_CACHE_TTL", raising=False)
    monkeypatch.delenv("CCXT_BALANCE_SNAPSHOT_SECONDS", raising=False)


@pytest.fixture
def clock(monkeypatch):
    fake = _Clock()
    monkeypatch.setattr(broker_module.time, "monotonic", fake)
    monkeypatch.setattr(ccxt_module.time, "monotonic", fake)
    monkeypatch.setattr(executor_module.time, "monotonic", fake)
    return fake


def _spot_market(base: str, quote: str = "USD") -> dict:
    return {
        "id": f"{base}-{quote}",
        "symbol": f"{base}/{quote}",
        "base": base,
        "quote": quote,
        "baseId": base,
        "quoteId": quote,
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
        "precision": {"amount": 0.0001, "price": 0.01},
        "limits": {
            "amount": {"min": 0.0001, "max": None},
            "price": {"min": None, "max": None},
            "cost": {"min": 1.0, "max": None},
        },
        "info": {},
    }


class _ScannerStrategy(Strategy):
    def initialize(self, parameters=None):
        self.sleeptime = "1M"
        self.scanned = []
        self.scan_symbols = (parameters or {}).get("scan_symbols", ["BTC", "ETH"])

    def on_trading_iteration(self):
        self.scanned = [self.get_position(Asset(sym, asset_type="crypto")) for sym in self.scan_symbols]


def _make_live_ccxt_strategy(
    exchange_id: str = "coinbase",
    symbols: list[str] | None = None,
    initial_balances: dict[str, dict[str, float]] | None = None,
):
    symbols = symbols or ["BTC", "ETH", "SOL"]
    broker = Ccxt(
        {"exchange_id": exchange_id, "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets([_spot_market(sym, "USD") for sym in symbols])
    broker.data_source._markets_loaded = True
    broker.data_source.get_last_price = Mock(return_value=100.0)
    broker.data_source.get_last_prices = Mock(return_value={})
    broker.data_source.get_datetime = Mock(return_value=datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc))

    state = {
        "balances": deepcopy(
            initial_balances
            if initial_balances is not None
            else {
                "USD": {"total": 10_000.0, "free": 10_000.0, "used": 0.0},
                "BTC": {"total": 0.5, "free": 0.5, "used": 0.0},
            }
        )
    }

    def fake_fetch_balance(params=None):
        rows = deepcopy(state["balances"])
        return {
            "total": {k: v["total"] for k, v in rows.items()},
            "free": {k: v["free"] for k, v in rows.items()},
            "used": {k: v["used"] for k, v in rows.items()},
            "info": {},
        }

    broker.api.fetch_balance = Mock(side_effect=fake_fetch_balance)
    broker.api.fetch_ticker = Mock(return_value={"last": 100.0})
    broker.api.fetch_tickers = Mock(
        side_effect=lambda syms=None, params=None: {s: {"symbol": s, "last": 100.0} for s in (syms or [])}
    )
    broker.api.fetch_open_orders = Mock(return_value=[])
    broker.api.create_order = Mock(
        side_effect=lambda sym, typ, side, amt, price=None, params=None: {
            "id": "ccxt-ord-1",
            "symbol": sym,
            "type": typ,
            "side": side,
            "amount": float(amt),
            "filled": 0.0,
            "remaining": float(amt),
            "price": float(price) if price is not None else 100.0,
            "status": "open",
            "info": {},
        }
    )
    broker.api.cancel_order = Mock(return_value={"id": "ccxt-ord-1", "status": "canceled"})
    broker.api.edit_order = Mock(
        return_value={
            "id": "ccxt-ord-1",
            "symbol": "BTC/USD",
            "type": "limit",
            "side": "buy",
            "amount": 0.1,
            "filled": 0.0,
            "remaining": 0.1,
            "price": 99.0,
            "status": "open",
            "info": {},
        }
    )

    strategy = _ScannerStrategy(
        broker=broker,
        data_source=broker.data_source,
        budget=10_000.0,
        quote_asset=Asset("USD", asset_type="crypto"),
        analyze_backtest=False,
        parameters={"scan_symbols": symbols},
        synchronize_broker_on_start=False,
    )
    strategy.scan_symbols = list(symbols)
    strategy.scanned = []
    strategy._first_iteration = False
    broker._first_iteration = False
    return strategy, broker, state


def test_200_sequential_get_position_calls_in_one_iteration_make_one_fetch_balance(clock):
    symbols = [f"COIN{i}" for i in range(200)]
    strategy, broker, _state = _make_live_ccxt_strategy(
        symbols=symbols,
        initial_balances={
            "USD": {"total": 10_000.0, "free": 10_000.0, "used": 0.0},
            "COIN0": {"total": 2.5, "free": 2.5, "used": 0.0},
            "COIN199": {"total": 7.0, "free": 7.0, "used": 0.0},
        },
    )

    fetch_balance_calls = 0
    orig_fetch_balance = broker._fetch_balance

    def counting_fetch_balance():
        nonlocal fetch_balance_calls
        fetch_balance_calls += 1
        return orig_fetch_balance()

    broker._fetch_balance = counting_fetch_balance

    results = [strategy.get_position(Asset(sym, asset_type="crypto")) for sym in symbols]
    # Also verify get_positions() shares the same fresh in-iteration sync.
    all_positions = strategy.get_positions()

    assert fetch_balance_calls == 1
    assert broker.api.fetch_balance.call_count == 1
    assert results[0] is not None and float(results[0].quantity) == pytest.approx(2.5)
    assert results[1] is None
    assert results[199] is not None and float(results[199].quantity) == pytest.approx(7.0)
    assert {p.asset.symbol for p in all_positions} == {"COIN0", "COIN199"}


def test_full_trading_iteration_sync_broker_plus_200_get_position_calls_uses_one_fetch_balance(clock):
    symbols = [f"PAIR{i}" for i in range(200)]
    strategy, broker, state = _make_live_ccxt_strategy(
        symbols=symbols,
        initial_balances={
            "USD": {"total": 5_000.0, "free": 5_000.0, "used": 0.0},
            "PAIR42": {"total": 3.25, "free": 3.25, "used": 0.0},
        },
    )
    executor = strategy._executor
    executor._log_iteration_heartbeat = False
    executor.cron_count = 0
    executor.cron_count_target = 1
    strategy.send_account_summary_to_discord = Mock()
    strategy.load_variables_from_db = Mock()
    strategy.backup_variables_to_db = Mock()

    # Iteration 1: sync_broker() + 200 get_position() calls inside on_trading_iteration() -> 1 REST call total.
    executor._on_trading_iteration()
    assert broker.api.fetch_balance.call_count == 1
    assert strategy.scanned[42] is not None
    assert float(strategy.scanned[42].quantity) == pytest.approx(3.25)

    # Iteration 2 starting only 0.1s later (inside 5s TTL): new iteration MUST read fresh!
    clock.now += 0.1
    state["balances"]["PAIR42"]["total"] = 9.5
    state["balances"]["PAIR42"]["free"] = 9.5
    executor.cron_count = 0
    executor._on_trading_iteration()
    assert broker.api.fetch_balance.call_count == 2
    assert float(strategy.scanned[42].quantity) == pytest.approx(9.5)


def test_submit_order_immediately_invalidates_position_cache(clock):
    strategy, broker, state = _make_live_ccxt_strategy()

    pos1 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert float(pos1.quantity) == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == 1
    strategy.get_position(Asset("ETH", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    # Submitting an order invalidates immediately even within 0.01s.
    order = strategy.create_order(
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("100.00"),
        quote=Asset("USD", asset_type="crypto"),
    )
    strategy.submit_order(order)

    clock.now += 0.01
    state["balances"]["BTC"]["total"] = 0.6
    state["balances"]["BTC"]["free"] = 0.6

    pos2 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos2.quantity) == pytest.approx(0.6)


def test_cancel_order_immediately_invalidates_position_cache(clock):
    strategy, broker, state = _make_live_ccxt_strategy()

    order = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("100.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ccxt-ord-1",
    )
    order.pair = "BTC/USD"
    order.status = Order.OrderStatus.OPEN
    broker._new_orders.append(order)

    strategy.get_position(Asset("BTC", asset_type="crypto"))
    strategy.get_position(Asset("ETH", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    # Direct broker.cancel_order() invalidates immediately.
    broker.cancel_order(order)
    clock.now += 0.01
    state["balances"]["BTC"]["total"] = 0.75
    state["balances"]["BTC"]["free"] = 0.75

    pos = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos.quantity) == pytest.approx(0.75)

    # Strategy.cancel_order() also invalidates immediately.
    order2 = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("100.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ccxt-ord-2",
    )
    order2.pair = "BTC/USD"
    order2.status = Order.OrderStatus.OPEN
    broker._new_orders.append(order2)
    broker.api.cancel_order = Mock(return_value={"id": "ccxt-ord-2", "status": "canceled"})

    strategy.cancel_order(order2)
    state["balances"]["BTC"]["total"] = 0.8
    state["balances"]["BTC"]["free"] = 0.8
    pos2 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 3
    assert float(pos2.quantity) == pytest.approx(0.8)


def test_modify_order_immediately_invalidates_position_cache(clock):
    strategy, broker, state = _make_live_ccxt_strategy()
    broker.api.has["editOrder"] = True

    order = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("100.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ccxt-ord-1",
    )
    order.pair = "BTC/USD"
    order.status = Order.OrderStatus.OPEN
    broker._new_orders.append(order)

    strategy.get_position(Asset("BTC", asset_type="crypto"))
    strategy.get_position(Asset("ETH", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    broker.modify_order(order, limit_price=Decimal("99.00"))
    state["balances"]["BTC"]["total"] = 0.55
    state["balances"]["BTC"]["free"] = 0.55

    pos = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos.quantity) == pytest.approx(0.55)


def test_fill_callback_and_stream_events_immediately_invalidate_position_cache(clock):
    strategy, broker, state = _make_live_ccxt_strategy()

    order = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.2"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.MARKET,
        quote=Asset("USD", asset_type="crypto"),
        identifier="fill-ord-1",
    )
    order.pair = "BTC/USD"
    broker._process_new_order(order)

    # Warm the cache and prove reuse before any fill/stream event.
    strategy.get_position(Asset("BTC", asset_type="crypto"))
    strategy.get_position(Asset("ETH", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    # 1. Fill observation via _apply_ccxt_order_observation -> _process_trade_event.
    broker._apply_ccxt_order_observation(
        order,
        {
            "id": "fill-ord-1",
            "symbol": "BTC/USD",
            "type": "market",
            "side": "buy",
            "amount": 0.2,
            "filled": 0.2,
            "remaining": 0.0,
            "average": 100.0,
            "cost": 20.0,
            "status": "closed",
        },
    )
    state["balances"]["BTC"]["total"] = 0.7
    state["balances"]["BTC"]["free"] = 0.7
    pos = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos.quantity) == pytest.approx(0.7)

    # 2. Stream balance push invalidates immediately.
    broker._on_ccxt_balance({"total": {"BTC": 0.9}})
    state["balances"]["BTC"]["total"] = 0.9
    state["balances"]["BTC"]["free"] = 0.9
    pos2 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 3
    assert float(pos2.quantity) == pytest.approx(0.9)

    # 3. Stream incremental order push (even external/untracked order) invalidates immediately.
    broker._on_ccxt_orders(
        [{"id": "external-ord-99", "symbol": "BTC/USD", "status": "closed", "filled": 0.1}],
        {"type": "spot"},
        snapshot=False,
    )
    state["balances"]["BTC"]["total"] = 1.0
    state["balances"]["BTC"]["free"] = 1.0
    pos3 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 4
    assert float(pos3.quantity) == pytest.approx(1.0)


def test_explicit_max_age_zero_and_zero_ttl_always_force_fresh_read(clock):
    strategy, broker, state = _make_live_ccxt_strategy()

    pos1 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert float(pos1.quantity) == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == 1

    # Default call inside window reuses cached snapshot.
    strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    # Explicit max_age=0 ALWAYS hits broker.
    state["balances"]["BTC"]["total"] = 1.25
    state["balances"]["BTC"]["free"] = 1.25
    pos2 = strategy.get_position(Asset("BTC", asset_type="crypto"), max_age=0)
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos2.quantity) == pytest.approx(1.25)

    # Explicit get_positions(max_age=0) ALWAYS hits broker.
    state["balances"]["BTC"]["total"] = 1.5
    state["balances"]["BTC"]["free"] = 1.5
    positions = strategy.get_positions(max_age=0)
    assert broker.api.fetch_balance.call_count == 3
    assert float(positions[0].quantity) == pytest.approx(1.5)

    # Explicit broker_refresh_ttl_seconds=0 ALWAYS hits broker.
    state["balances"]["BTC"]["total"] = 2.0
    state["balances"]["BTC"]["free"] = 2.0
    pos3 = strategy.get_position(Asset("BTC", asset_type="crypto"), broker_refresh_ttl_seconds=0)
    assert broker.api.fetch_balance.call_count == 4
    assert float(pos3.quantity) == pytest.approx(2.0)


def test_advancing_past_ttl_or_starting_new_iteration_reads_fresh(clock):
    strategy, broker, state = _make_live_ccxt_strategy()

    strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    # Still within 5s window -> cached.
    clock.now += 4.9
    strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    # Past 5s window -> fresh read!
    clock.now += 0.2
    state["balances"]["BTC"]["total"] = 1.1
    state["balances"]["BTC"]["free"] = 1.1
    pos = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos.quantity) == pytest.approx(1.1)

    # New iteration boundary -> fresh read even 0.05s later!
    clock.now += 0.05
    broker._begin_live_trading_iteration()
    state["balances"]["BTC"]["total"] = 1.3
    state["balances"]["BTC"]["free"] = 1.3
    pos2 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 3
    assert float(pos2.quantity) == pytest.approx(1.3)


def test_env_zero_disables_position_and_balance_caching(clock, monkeypatch):
    monkeypatch.setenv("LUMIBOT_LIVE_POSITION_CACHE_TTL", "0")
    strategy, broker, _state = _make_live_ccxt_strategy()

    for _ in range(5):
        strategy.get_position(Asset("BTC", asset_type="crypto"))

    assert broker.api.fetch_balance.call_count == 5


def test_activity_during_in_flight_position_sync_is_not_cached(clock):
    strategy, broker, state = _make_live_ccxt_strategy()
    original_fetch = broker.api.fetch_balance.side_effect
    calls = {"n": 0}

    def fetch_with_midflight_activity(params=None):
        calls["n"] += 1
        result = original_fetch(params)
        if calls["n"] == 1:
            # Simulate an order/fill landing while the HTTP read was in flight.
            broker._note_order_activity()
            state["balances"]["BTC"]["total"] = 2.25
            state["balances"]["BTC"]["free"] = 2.25
        return result

    broker.api.fetch_balance = Mock(side_effect=fetch_with_midflight_activity)

    pos1 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert float(pos1.quantity) == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == 1

    # Because activity happened while call 1 was in flight, call 1 MUST NOT be cached.
    pos2 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos2.quantity) == pytest.approx(2.25)


def test_failed_fetch_balance_does_not_poison_position_cache(clock):
    strategy, broker, _state = _make_live_ccxt_strategy()
    original_fetch = broker.api.fetch_balance.side_effect
    attempts = {"n": 0}

    def flaky(params=None):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise ccxt.RateLimitExceeded("429 Too Many Requests")
        return original_fetch(params)

    broker.api.fetch_balance = Mock(side_effect=flaky)

    with pytest.raises(ccxt.RateLimitExceeded):
        strategy.get_position(Asset("BTC", asset_type="crypto"))

    pos = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert float(pos.quantity) == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == 2


def test_get_cash_and_get_portfolio_value_always_read_fresh_after_get_position(clock):
    strategy, broker, state = _make_live_ccxt_strategy()

    strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 1

    # External deposit arrives immediately after get_position.
    state["balances"]["USD"]["total"] = 12_500.0
    state["balances"]["USD"]["free"] = 12_500.0

    assert strategy.get_cash() == pytest.approx(12_500.0)
    assert broker.api.fetch_balance.call_count == 2

    state["balances"]["USD"]["total"] = 13_000.0
    state["balances"]["USD"]["free"] = 13_000.0
    assert strategy.get_portfolio_value() == pytest.approx(13_050.0)
    assert broker.api.fetch_balance.call_count == 3


def test_speed_summary_records_real_ccxt_account_and_order_requests(clock):
    symbols = [f"TOK{i}" for i in range(50)]
    strategy, broker, _state = _make_live_ccxt_strategy(symbols=symbols)

    for sym in symbols:
        strategy.get_position(Asset(sym, asset_type="crypto"))

    snap = broker._speed_summary().snapshot()
    assert snap["requests"]["total"] == 1
    assert "account" in snap["requests"]["per_minute"]
    assert snap["requests"]["per_minute"]["account"] > 0


def test_sync_broker_fill_discovered_in_sync_orders_invalidates_positions_for_iteration(clock):
    """If sync_orders() inside sync_broker() discovers a fill after sync_positions(), the
    very first get_position() in on_trading_iteration() MUST re-read fresh from the broker."""
    strategy, broker, state = _make_live_ccxt_strategy(symbols=["BTC", "ETH"])
    order = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.5"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.MARKET,
        quote=Asset("USD", asset_type="crypto"),
        identifier="filled-during-sync-1",
    )
    order.pair = "BTC/USD"
    order.created_at = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    broker._process_new_order(order)

    # Direct lookup discovers the order filled while broad open-orders list is empty.
    broker.api.fetch_open_orders = Mock(return_value=[])
    broker.api.fetch_order = Mock(
        return_value={
            "id": "filled-during-sync-1",
            "symbol": "BTC/USD",
            "type": "market",
            "side": "buy",
            "amount": 0.5,
            "filled": 0.5,
            "remaining": 0.0,
            "average": 100.0,
            "cost": 50.0,
            "status": "closed",
            "info": {},
        }
    )

    executor = strategy._executor
    executor._log_iteration_heartbeat = False
    executor.cron_count = 0
    executor.cron_count_target = 1
    strategy.send_account_summary_to_discord = Mock()
    strategy.load_variables_from_db = Mock()
    strategy.backup_variables_to_db = Mock()

    # Before sync_broker finishes, update balance to reflect the fill that sync_orders discovers.
    orig_return = broker.api.fetch_order.return_value

    def fetch_order_and_update_balance(*args, **kwargs):
        state["balances"]["BTC"]["total"] = 1.0
        state["balances"]["BTC"]["free"] = 1.0
        return orig_return

    broker.api.fetch_order = Mock(side_effect=fetch_order_and_update_balance)

    executor._on_trading_iteration()
    # Call 1 = sync_broker() balance+positions; sync_orders() saw the fill & invalidated cache;
    # Call 2 = first get_position() in on_trading_iteration() fetched fresh post-fill balance;
    # second get_position() in on_trading_iteration() reused Call 2!
    assert broker.api.fetch_balance.call_count == 2
    assert strategy.scanned[0] is not None
    assert float(strategy.scanned[0].quantity) == pytest.approx(1.0)


def test_positions_property_and_include_cash_positions_reuse_burst_cache(clock):
    strategy, broker, _state = _make_live_ccxt_strategy(symbols=["BTC", "ETH"])

    p1 = strategy.positions
    p2 = strategy.get_positions(include_cash_positions=True)
    p3 = strategy.get_position(Asset("BTC", asset_type="crypto"))

    assert broker.api.fetch_balance.call_count == 1
    assert [p.asset.symbol for p in p1] == ["BTC"]
    assert {p.asset.symbol for p in p2} >= {"BTC"}
    assert p3 is not None and float(p3.quantity) == pytest.approx(0.5)


def test_derivative_exchange_burst_caches_both_fetch_balance_and_fetch_positions(clock):
    broker = Ccxt(
        {"exchange_id": "okx", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    swap_markets = [
        {
            "id": f"SYM{i}-USDT-SWAP",
            "symbol": f"SYM{i}/USDT:USDT",
            "base": f"SYM{i}",
            "quote": "USDT",
            "baseId": f"SYM{i}",
            "quoteId": "USDT",
            "settle": "USDT",
            "settleId": "USDT",
            "type": "swap",
            "spot": False,
            "swap": True,
            "future": False,
            "option": False,
            "contract": True,
            "linear": True,
            "inverse": False,
            "contractSize": 1,
            "active": True,
            "precision": {"amount": 0.01, "price": 0.01},
            "limits": {"amount": {"min": 0.01, "max": None}, "price": {"min": None, "max": None}, "cost": {"min": None, "max": None}},
            "info": {},
        }
        for i in range(50)
    ]
    broker.api.set_markets(swap_markets)
    broker.data_source._markets_loaded = True
    broker.api.has["fetchPositions"] = True
    broker.api.fetch_balance = Mock(return_value={"total": {"USDT": 5000.0}, "free": {"USDT": 5000.0}, "used": {"USDT": 0.0}})
    broker.api.fetch_positions = Mock(
        return_value=[{"symbol": "SYM0/USDT:USDT", "contracts": 2.0, "side": "long", "entryPrice": 50.0, "markPrice": 55.0, "unrealizedPnl": 10.0}]
    )

    strategy = _ScannerStrategy(
        broker=broker,
        data_source=broker.data_source,
        budget=5000.0,
        quote_asset=Asset("USDT", asset_type="crypto"),
        analyze_backtest=False,
        synchronize_broker_on_start=False,
    )
    strategy._first_iteration = False
    broker._first_iteration = False

    results = [strategy.get_position(Asset(f"SYM{i}/USDT:USDT", asset_type="crypto_future")) for i in range(50)]
    assert broker.api.fetch_balance.call_count == 1
    assert broker.api.fetch_positions.call_count == 1
    assert results[0] is not None and float(results[0].quantity) == pytest.approx(2.0)
    assert results[1] is None


@pytest.mark.parametrize("raw_ttl,expected_calls", [("2.5", 1), ("-1", 3), ("nan", 3), ("invalid", 1)])
def test_live_position_cache_ttl_env_parsing(clock, monkeypatch, raw_ttl, expected_calls):
    monkeypatch.setenv("LUMIBOT_LIVE_POSITION_CACHE_TTL", raw_ttl)
    strategy, broker, _state = _make_live_ccxt_strategy()

    for _ in range(3):
        strategy.get_position(Asset("BTC", asset_type="crypto"))
        clock.now += 0.2

    assert broker.api.fetch_balance.call_count == expected_calls


@pytest.mark.parametrize("event_kind", ["balance_push", "external_order_push"])
def test_midflight_stream_invalidation_during_refresh_positions_prevents_stale_cache(clock, event_kind):
    """If _on_ccxt_balance() or _on_ccxt_orders() fires while sync_positions() is in flight,
    the stale response MUST NOT populate _live_positions_refresh_at."""
    strategy, broker, state = _make_live_ccxt_strategy()
    original_fetch = broker.api.fetch_balance.side_effect
    calls = {"n": 0}
    updated_qty = 9.9 if event_kind == "balance_push" else 7.7

    def fetch_with_midflight_stream(params=None):
        calls["n"] += 1
        result = original_fetch(params)
        if calls["n"] == 1:
            state["balances"]["BTC"]["total"] = updated_qty
            state["balances"]["BTC"]["free"] = updated_qty
            if event_kind == "balance_push":
                broker._on_ccxt_balance({"total": {"BTC": updated_qty}})
            else:
                broker._on_ccxt_orders(
                    [{"id": "ext-midflight-1", "symbol": "BTC/USD", "status": "closed", "filled": updated_qty}],
                    {"type": "spot"},
                    snapshot=False,
                )
        return result

    broker.api.fetch_balance = Mock(side_effect=fetch_with_midflight_stream)

    pos1 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert float(pos1.quantity) == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == 1

    # Next get_position() MUST NOT hit stale cached 0.5; must re-read updated_qty from broker.
    pos2 = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert broker.api.fetch_balance.call_count == 2
    assert float(pos2.quantity) == pytest.approx(updated_qty)


@pytest.mark.parametrize("event_kind", ["balance_push", "external_order_push"])
def test_midflight_stream_invalidation_during_sync_broker_prevents_stale_iteration_cache(clock, event_kind):
    """If _on_ccxt_balance() or _on_ccxt_orders() fires while sync_broker()'s sync_positions()
    is in flight, on_trading_iteration() MUST re-read fresh positions instead of reusing stale sync."""
    strategy, broker, state = _make_live_ccxt_strategy(symbols=["BTC", "ETH"])
    original_sync_positions = broker.sync_positions
    updated_qty = 9.9 if event_kind == "balance_push" else 7.7
    fired = {"done": False}

    def sync_positions_with_midflight_event(strat):
        result = original_sync_positions(strat)
        if not fired["done"]:
            fired["done"] = True
            state["balances"]["BTC"]["total"] = updated_qty
            state["balances"]["BTC"]["free"] = updated_qty
            if event_kind == "balance_push":
                broker._on_ccxt_balance({"total": {"BTC": updated_qty}})
            else:
                broker._on_ccxt_orders(
                    [{"id": "ext-sync-1", "symbol": "BTC/USD", "status": "closed", "filled": updated_qty}],
                    {"type": "spot"},
                    snapshot=False,
                )
        return result

    broker.sync_positions = sync_positions_with_midflight_event

    executor = strategy._executor
    executor._log_iteration_heartbeat = False
    executor.cron_count = 0
    executor.cron_count_target = 1
    strategy.send_account_summary_to_discord = Mock()
    strategy.load_variables_from_db = Mock()
    strategy.backup_variables_to_db = Mock()

    executor._on_trading_iteration()

    # Call 1 = sync_broker balance+positions; midflight stream invalidated;
    # Call 2 = first get_position() in on_trading_iteration() fetched fresh updated_qty;
    # second get_position() reused Call 2.
    assert broker.api.fetch_balance.call_count == 2
    assert strategy.scanned[0] is not None
    assert float(strategy.scanned[0].quantity) == pytest.approx(updated_qty)


def test_mutating_fetch_balance_dict_cannot_corrupt_balance_snapshot(clock):
    """Callers mutating dicts returned by _fetch_balance() must never corrupt _balance_snapshot."""
    _strategy, broker, _state = _make_live_ccxt_strategy()

    bal1 = broker._fetch_balance()
    assert bal1["total"]["BTC"] == pytest.approx(0.5)
    bal1["total"]["BTC"] = 99_999.0
    bal1["total"]["INJECTED"] = 123.45

    bal2 = broker._fetch_balance()
    assert broker.api.fetch_balance.call_count == 1
    assert bal2["total"]["BTC"] == pytest.approx(0.5)
    assert "INJECTED" not in bal2["total"]

    # Mutating a cache-hit copy also cannot corrupt subsequent cache hits.
    bal2["total"]["BTC"] = -42.0
    bal3 = broker._fetch_balance()
    assert broker.api.fetch_balance.call_count == 1
    assert bal3["total"]["BTC"] == pytest.approx(0.5)


