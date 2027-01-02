"""TDD regressions for CCXT read-only transient retry and live order-list burst caching.

Covers two production issues:
1. Transient read-only network/timeout errors (RequestTimeout, NetworkError, DDoSProtection,
   ExchangeNotAvailable) on CCXT account/open-order reads previously bubbled straight out and
   crashed live trading processes. Bounded retries recover transparently while NEVER retrying
   mutating calls (create_order, cancel_order, edit_order) or non-transient auth/order errors.
2. Multi-pair live CCXT strategies calling ``self.get_orders()`` repeatedly inside a single
   iteration defaulted to ``ttl_seconds=0.0``, triggering hundreds of redundant open-order REST
   bursts per iteration. Opt-in activity-epoch-, iteration-, and cache-invalidation-epoch-guarded
   live order burst caching collapses an iteration's repeated broad ``get_orders()`` calls into
   a single exchange read while preserving every real-money freshness invariant.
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
from lumibot.tools.speed_summary import SpeedSummary


class _Clock:
    def __init__(self, start: float = 20_000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
    monkeypatch.delenv("LUMIBOT_LIVE_POSITION_CACHE_TTL", raising=False)
    monkeypatch.delenv("LUMIBOT_LIVE_ORDER_CACHE_TTL", raising=False)
    monkeypatch.delenv("CCXT_BALANCE_SNAPSHOT_SECONDS", raising=False)
    monkeypatch.delenv("LUMIBOT_CCXT_READ_MAX_RETRIES", raising=False)
    monkeypatch.delenv("LUMIBOT_CCXT_READ_RETRY_BACKOFF_SECONDS", raising=False)


@pytest.fixture
def clock(monkeypatch):
    fake = _Clock()
    monkeypatch.setattr(broker_module.time, "monotonic", fake)
    monkeypatch.setattr(ccxt_module.time, "monotonic", fake)
    monkeypatch.setattr(executor_module.time, "monotonic", fake)
    return fake


@pytest.fixture
def recorded_sleeps(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr(ccxt_module.time, "sleep", lambda seconds: sleeps.append(float(seconds)))
    return sleeps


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


def _contract_market(base: str, quote: str = "USD", settle: str = "USD", market_type: str = "swap") -> dict:
    return {
        "id": f"{base}-{quote}-{market_type.upper()}",
        "symbol": f"{base}/{quote}:{settle}",
        "base": base,
        "quote": quote,
        "baseId": base,
        "quoteId": quote,
        "settle": settle,
        "settleId": settle,
        "type": market_type,
        "spot": False,
        "swap": market_type == "swap",
        "future": market_type == "future",
        "option": market_type == "option",
        "contract": True,
        "linear": True,
        "inverse": False,
        "contractSize": 1,
        "active": True,
        "precision": {"amount": 0.001, "price": 0.01},
        "limits": {
            "amount": {"min": 0.001, "max": None},
            "price": {"min": None, "max": None},
            "cost": {"min": None, "max": None},
        },
        "info": {"type": "PerpetualV2"},
    }


def _open_order_row(order_id: str = "ord-open-1", symbol: str = "BTC/USD", price: float = 95_000.0) -> dict:
    return {
        "id": order_id,
        "symbol": symbol,
        "type": "limit",
        "side": "buy",
        "amount": 0.1,
        "filled": 0.0,
        "remaining": 0.1,
        "price": price,
        "status": "open",
        "info": {},
    }


class _OrderPollingStrategy(Strategy):
    def initialize(self, parameters=None):
        self.sleeptime = "1M"
        self.poll_count = (parameters or {}).get("poll_count", 200)
        self.observed_order_batches = []

    def on_trading_iteration(self):
        self.observed_order_batches = [self.get_orders() for _ in range(self.poll_count)]


def _make_live_ccxt_strategy(
    *,
    exchange_id: str = "coinbase",
    symbols: list[str] | None = None,
    include_derivatives: bool = False,
    open_orders: list[dict] | None = None,
    poll_count: int = 200,
    clock: _Clock | None = None,
):
    symbols = symbols or ["BTC", "ETH", "SOL"]
    broker = Ccxt(
        {"exchange_id": exchange_id, "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    if clock is not None:
        broker._speed_summary_recorder = SpeedSummary(clock=clock)
    markets = [_spot_market(sym, "USD") for sym in symbols]
    if include_derivatives:
        markets.append(_contract_market("BTC", "USD", "USD", "swap"))
        markets.append(_contract_market("ETH", "USD", "USD", "future"))
    broker.api.set_markets(markets)
    broker.data_source._markets_loaded = True
    broker.data_source.get_last_price = Mock(return_value=100.0)
    broker.data_source.get_last_prices = Mock(return_value={})
    broker.data_source.get_datetime = Mock(return_value=datetime(2027, 1, 2, 12, 0, tzinfo=timezone.utc))

    state = {
        "balances": {
            "USD": {"total": 10_000.0, "free": 10_000.0, "used": 0.0},
            "BTC": {"total": 0.5, "free": 0.5, "used": 0.0},
        },
        "open_orders": deepcopy(open_orders if open_orders is not None else [_open_order_row()]),
    }

    def fake_fetch_balance(params=None):
        rows = deepcopy(state["balances"])
        return {
            "total": {k: v["total"] for k, v in rows.items()},
            "free": {k: v["free"] for k, v in rows.items()},
            "used": {k: v["used"] for k, v in rows.items()},
            "info": {},
        }

    def fake_fetch_open_orders(symbol=None, since=None, limit=None, params=None):
        req_type = (params or {}).get("type")
        result = []
        for row in deepcopy(state["open_orders"]):
            if symbol is not None and row.get("symbol") != symbol:
                continue
            if req_type == "swap" and ":USD" not in str(row.get("symbol")):
                continue
            if req_type == "future" and ":USD" not in str(row.get("symbol")):
                continue
            result.append(row)
        return result

    broker.api.fetch_balance = Mock(side_effect=fake_fetch_balance)
    broker.api.fetch_open_orders = Mock(side_effect=fake_fetch_open_orders)
    broker.api.fetch_ticker = Mock(return_value={"last": 100.0})
    broker.api.fetch_tickers = Mock(
        side_effect=lambda syms=None, params=None: {s: {"symbol": s, "last": 100.0} for s in (syms or [])}
    )
    broker.api.create_order = Mock(
        side_effect=lambda sym, typ, side, amt, price=None, params=None: {
            "id": "ccxt-ord-new",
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
    broker.api.cancel_order = Mock(return_value={"id": "ord-open-1", "status": "canceled"})
    broker.api.edit_order = Mock(
        return_value={
            "id": "ord-open-1",
            "symbol": "BTC/USD",
            "type": "limit",
            "side": "buy",
            "amount": 0.2,
            "filled": 0.0,
            "remaining": 0.2,
            "price": 94_000.0,
            "status": "open",
            "info": {},
        }
    )

    strategy = _OrderPollingStrategy(
        broker=broker,
        data_source=broker.data_source,
        budget=10_000.0,
        quote_asset=Asset("USD", asset_type="crypto"),
        analyze_backtest=False,
        parameters={"poll_count": poll_count},
        synchronize_broker_on_start=False,
    )
    strategy.poll_count = poll_count
    strategy._first_iteration = False
    broker._first_iteration = False
    return strategy, broker, state


# =============================================================================
# Fix #1: Bounded transient retry on read-only CCXT fetches
# =============================================================================


@pytest.mark.parametrize(
    "exc_cls",
    [
        ccxt.RequestTimeout,
        ccxt.NetworkError,
        ccxt.DDoSProtection,
        ccxt.ExchangeNotAvailable,
        ccxt.RateLimitExceeded,
    ],
)
@pytest.mark.parametrize("fail_count", [1, 2])
def test_fetch_balance_recovers_from_transient_errors_and_counts_every_attempt(
    clock, recorded_sleeps, exc_cls, fail_count
):
    _strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    orig_fetch = broker.api.fetch_balance.side_effect
    calls = {"n": 0}

    def flaky_balance(params=None):
        calls["n"] += 1
        if calls["n"] <= fail_count:
            raise exc_cls(f"synthetic transient failure #{calls['n']}")
        return orig_fetch(params)

    broker.api.fetch_balance = Mock(side_effect=flaky_balance)

    result = broker._fetch_balance()

    assert result["total"]["BTC"] == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == fail_count + 1
    assert recorded_sleeps == [0.5, 1.5][:fail_count]
    clock.now += 60.0
    snap = broker._speed_summary().snapshot()
    assert snap["requests"]["total"] == fail_count + 1
    assert snap["requests"]["per_minute"]["account"] == pytest.approx(float(fail_count + 1))


def test_fetch_balance_reraises_after_exhausting_retries_without_poisoning_cache(clock, recorded_sleeps):
    _strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    orig_fetch = broker.api.fetch_balance.side_effect
    calls = {"n": 0}

    def flaky_balance(params=None):
        calls["n"] += 1
        if calls["n"] <= 3:
            raise ccxt.RequestTimeout(f"timeout #{calls['n']}")
        return orig_fetch(params)

    broker.api.fetch_balance = Mock(side_effect=flaky_balance)

    with pytest.raises(ccxt.RequestTimeout, match="timeout #3"):
        broker._fetch_balance()

    assert broker.api.fetch_balance.call_count == 3
    assert recorded_sleeps == [0.5, 1.5]

    # Next call must still succeed and not be blocked by any poisoned snapshot.
    result = broker._fetch_balance()
    assert result["total"]["BTC"] == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == 4
    clock.now += 60.0
    assert broker._speed_summary().snapshot()["requests"]["total"] == 4


@pytest.mark.parametrize(
    "exc",
    [
        ccxt.AuthenticationError("invalid api key"),
        ccxt.PermissionDenied("forbidden"),
        ccxt.AccountNotEnabled("account disabled"),
        ccxt.InvalidOrder("invalid order"),
        ccxt.BadRequest("bad request"),
        ccxt.BadSymbol("unknown symbol"),
        ValueError("malformed payload"),
        RuntimeError("unexpected local error"),
    ],
)
def test_fetch_balance_never_retries_non_transient_errors(clock, recorded_sleeps, exc):
    _strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    broker.api.fetch_balance = Mock(side_effect=exc)

    with pytest.raises(type(exc)):
        broker._fetch_balance()

    assert broker.api.fetch_balance.call_count == 1
    assert recorded_sleeps == []
    clock.now += 60.0
    assert broker._speed_summary().snapshot()["requests"]["total"] == 1


def test_fetch_balance_retry_passes_fresh_params_copy_each_attempt(clock, recorded_sleeps):
    _strategy, broker, _state = _make_live_ccxt_strategy(exchange_id="phemex", clock=clock)
    seen_params = []

    def mutating_balance(params=None):
        seen_params.append(dict(params or {}))
        if params is not None:
            params["mutated_by_ccxt"] = True
        if len(seen_params) == 1:
            raise ccxt.RequestTimeout("timeout after params mutation")
        return {"total": {"USDT": 100.0}, "free": {"USDT": 100.0}, "used": {"USDT": 0.0}, "info": {}}

    broker.api.fetch_balance = Mock(side_effect=mutating_balance)

    result = broker._fetch_balance()
    assert result["total"]["USDT"] == pytest.approx(100.0)
    assert seen_params == [{"type": "spot"}, {"type": "spot"}]


def test_live_get_position_survives_transient_request_timeout(clock, recorded_sleeps):
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    orig_fetch = broker.api.fetch_balance.side_effect
    calls = {"n": 0}

    def flaky_coinbase_balance(params=None):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ccxt.RequestTimeout("coinbase GET https://api.coinbase.com/v2/accounts?limit=250")
        return orig_fetch(params)

    broker.api.fetch_balance = Mock(side_effect=flaky_coinbase_balance)

    pos = strategy.get_position(Asset("BTC", asset_type="crypto"))
    assert pos is not None
    assert float(pos.quantity) == pytest.approx(0.5)
    assert broker.api.fetch_balance.call_count == 2
    assert recorded_sleeps == [0.5]


def test_phemex_contract_accounts_retries_transient_errors_and_skips_non_transient(clock, recorded_sleeps):
    broker = Ccxt(
        {"exchange_id": "phemex", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker._speed_summary_recorder = SpeedSummary(clock=clock)
    broker.api.set_markets([_contract_market("BTC", "USDT", "USDT", "swap")])
    broker.api.currencies = {"USDT": {"id": "USDT", "code": "USDT", "valueScale": 8}}
    broker.data_source._markets_loaded = True

    calls = {"n": 0}

    def flaky_phemex(request):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise ccxt.NetworkError(f"socket reset #{calls['n']}")
        return {
            "data": {
                "account": {"accountBalanceRv": "2000", "totalUsedBalanceRv": "100"},
                "positions": [],
            }
        }

    broker.api.privateGetGAccountsAccountPositions = Mock(side_effect=flaky_phemex)
    result = broker._phemex_contract_accounts()
    assert result["balances"]["USDT"]["total"] == Decimal("2000")
    assert calls["n"] == 3
    assert recorded_sleeps == [0.5, 1.5]

    # Non-transient AuthenticationError must never be retried.
    broker._drop_account_snapshot()
    recorded_sleeps.clear()
    broker.api.privateGetGAccountsAccountPositions = Mock(side_effect=ccxt.AuthenticationError("bad key"))
    with pytest.raises(ccxt.AuthenticationError):
        broker._phemex_contract_accounts()
    assert broker.api.privateGetGAccountsAccountPositions.call_count == 1
    assert recorded_sleeps == []


@pytest.mark.parametrize("exc_cls", [ccxt.RequestTimeout, ccxt.NetworkError, ccxt.ExchangeNotAvailable])
def test_fetch_open_orders_with_optional_trigger_retries_transient_errors(clock, recorded_sleeps, exc_cls):
    _strategy, broker, _state = _make_live_ccxt_strategy(exchange_id="okx", clock=clock)
    calls = {"primary": 0, "trigger": 0}

    def flaky_open_orders(symbol=None, since=None, limit=None, params=None):
        is_trigger = bool((params or {}).get("trigger"))
        if is_trigger:
            calls["trigger"] += 1
            if calls["trigger"] == 1:
                raise exc_cls("transient trigger timeout")
            return [_open_order_row("ord-trigger-1", "BTC/USD", 91_000.0)]
        calls["primary"] += 1
        if calls["primary"] <= 2:
            raise exc_cls("transient primary timeout")
        return [_open_order_row("ord-primary-1", "BTC/USD", 95_000.0)]

    broker.api.fetch_open_orders = Mock(side_effect=flaky_open_orders)

    rows = broker._fetch_open_orders_with_optional_trigger(None, {})
    assert [row["id"] for row in rows] == ["ord-primary-1", "ord-trigger-1"]
    assert calls == {"primary": 3, "trigger": 2}
    assert recorded_sleeps == [0.5, 1.5, 0.5]
    clock.now += 60.0
    snap = broker._speed_summary().snapshot()
    assert snap["requests"]["total"] == 5
    assert snap["requests"]["per_minute"]["order"] == pytest.approx(5.0)


@pytest.mark.parametrize(
    "exc",
    [
        ccxt.AuthenticationError("invalid auth"),
        ccxt.PermissionDenied("denied"),
        ccxt.InvalidOrder("invalid"),
        ccxt.BadRequest("bad"),
    ],
)
def test_fetch_open_orders_with_optional_trigger_never_retries_non_transient_errors(clock, recorded_sleeps, exc):
    _strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    broker.api.fetch_open_orders = Mock(side_effect=exc)

    with pytest.raises(type(exc)):
        broker._fetch_open_orders_with_optional_trigger(None, {})

    assert broker.api.fetch_open_orders.call_count == 1
    assert recorded_sleeps == []


def test_mutating_ccxt_calls_are_never_retried_on_transient_errors(clock, recorded_sleeps):
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    broker.api.has["editOrder"] = True

    # 1. create_order MUST NOT retry on RequestTimeout.
    broker.api.create_order = Mock(side_effect=ccxt.RequestTimeout("timeout after submit"))
    order = strategy.create_order(
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("95000.00"),
        quote=Asset("USD", asset_type="crypto"),
    )
    broker._submit_order(order)
    assert broker.api.create_order.call_count == 1
    assert order.status == "unknown"

    # 2. cancel_order MUST NOT retry on NetworkError.
    open_order = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("95000.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ord-open-1",
    )
    open_order.pair = "BTC/USD"
    open_order.status = Order.OrderStatus.OPEN
    broker.api.cancel_order = Mock(side_effect=ccxt.NetworkError("reset during cancel"))
    with pytest.raises(ccxt.NetworkError):
        broker.cancel_order(open_order)
    assert broker.api.cancel_order.call_count == 1

    # 3. edit_order MUST NOT retry on RequestTimeout.
    broker.api.edit_order = Mock(side_effect=ccxt.RequestTimeout("timeout during edit"))
    with pytest.raises(ccxt.RequestTimeout):
        broker._modify_order(open_order, limit_price=Decimal("94000.00"))
    assert broker.api.edit_order.call_count == 1
    assert recorded_sleeps == []


# =============================================================================
# Fix #2: Live CCXT order-list burst cache & freshness invariants
# =============================================================================


def test_200_sequential_get_orders_calls_in_one_iteration_make_one_exchange_burst(clock):
    strategy, broker, _state = _make_live_ccxt_strategy(
        include_derivatives=True,
        open_orders=[
            _open_order_row("spot-1", "BTC/USD", 95_000.0),
            _open_order_row("swap-1", "BTC/USD:USD", 96_000.0),
        ],
        clock=clock,
    )

    pull_calls = 0
    orig_pull = broker._pull_broker_all_orders

    def counting_pull():
        nonlocal pull_calls
        pull_calls += 1
        return orig_pull()

    broker._pull_broker_all_orders = counting_pull

    for i in range(200):
        if i % 3 == 0:
            orders = strategy.get_orders()
        elif i % 3 == 1:
            orders = strategy.get_orders(statuses=Order.ACTIVE_STATUSES)
        else:
            orders = strategy.get_orders(statuses="open")
        assert {o.identifier for o in orders} == {"spot-1", "swap-1"}

    # Only ONE _pull_broker_all_orders burst (spot + swap + future = 3 REST calls, NOT 600!).
    assert pull_calls == 1
    assert broker.api.fetch_open_orders.call_count == 3


def test_full_trading_iteration_sync_broker_plus_200_get_orders_uses_one_burst_and_next_iteration_reads_fresh(clock):
    strategy, broker, state = _make_live_ccxt_strategy(
        open_orders=[_open_order_row("ord-1", "BTC/USD", 95_000.0)],
        poll_count=200,
        clock=clock,
    )
    executor = strategy._executor
    executor._log_iteration_heartbeat = False
    executor.cron_count = 0
    executor.cron_count_target = 1
    strategy.send_account_summary_to_discord = Mock()
    strategy.load_variables_from_db = Mock()
    strategy.backup_variables_to_db = Mock()

    # Iteration 1: sync_broker() + 200 get_orders() calls -> 1 fetch_open_orders call total.
    executor._on_trading_iteration()
    assert broker.api.fetch_open_orders.call_count == 1
    assert len(strategy.observed_order_batches) == 200
    assert [o.identifier for o in strategy.observed_order_batches[-1]] == ["ord-1"]

    # Iteration 2 starting 0.1s later (inside 5s TTL): new iteration MUST read fresh.
    clock.now += 0.1
    state["open_orders"].append(_open_order_row("ord-2", "ETH/USD", 3_000.0))
    executor.cron_count = 0
    executor._on_trading_iteration()
    assert broker.api.fetch_open_orders.call_count == 2
    assert {o.identifier for o in strategy.observed_order_batches[0]} == {"ord-1", "ord-2"}


def test_explicit_max_age_zero_and_zero_ttl_always_bypass_order_burst_cache(clock):
    strategy, broker, state = _make_live_ccxt_strategy(
        open_orders=[_open_order_row("ord-1", "BTC/USD", 95_000.0)],
        clock=clock,
    )

    strategy.get_orders()
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    # max_age=0 ALWAYS hits broker.
    state["open_orders"].append(_open_order_row("ord-2", "ETH/USD", 3_000.0))
    orders = strategy.get_orders(max_age=0)
    assert broker.api.fetch_open_orders.call_count == 2
    assert {o.identifier for o in orders} == {"ord-1", "ord-2"}

    # max_age=0 also beats an explicit positive broker_refresh_ttl_seconds=60.
    strategy.get_orders(broker_refresh_ttl_seconds=60, max_age=0)
    assert broker.api.fetch_open_orders.call_count == 3

    # Explicit broker_refresh_ttl_seconds=0 ALWAYS hits broker.
    strategy.get_orders(broker_refresh_ttl_seconds=0)
    assert broker.api.fetch_open_orders.call_count == 4

    # Direct broker.refresh_orders(strategy, ttl_seconds=0) ALWAYS hits broker.
    broker.refresh_orders(strategy, ttl_seconds=0)
    assert broker.api.fetch_open_orders.call_count == 5

    # Tight positive max_age=0.2 respects caller's freshness cap even inside 5.0s default TTL.
    clock.now += 0.3
    strategy.get_orders(max_age=0.2)
    assert broker.api.fetch_open_orders.call_count == 6


def test_targeted_identifiers_and_get_order_bypass_burst_cache_unless_final(clock):
    strategy, broker, _state = _make_live_ccxt_strategy(
        open_orders=[_open_order_row("ord-open-1", "BTC/USD", 95_000.0)],
        clock=clock,
    )
    filled = Order(
        strategy.name,
        Asset("ETH", asset_type="crypto"),
        Decimal("1.0"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("3000.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ord-filled-1",
        status=Order.OrderStatus.FILLED,
    )
    broker._filled_orders.append(filled)

    # Warm broad burst cache.
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    # Targeted non-final identifier lookup MUST bypass burst cache.
    found = strategy.get_orders(identifiers=["ord-open-1"])
    assert [o.identifier for o in found] == ["ord-open-1"]
    assert broker.api.fetch_open_orders.call_count == 2

    # Targeted single get_order() for non-final order MUST bypass burst cache.
    single = strategy.get_order("ord-open-1")
    assert single is not None and single.identifier == "ord-open-1"
    assert broker.api.fetch_open_orders.call_count == 3

    # Targeted already-filled order skips broker read unless max_age=0.
    assert strategy.get_orders(identifiers=["ord-filled-1"]) == [filled]
    assert broker.api.fetch_open_orders.call_count == 3
    assert strategy.get_orders(identifiers=["ord-filled-1"], max_age=0) == [filled]
    assert broker.api.fetch_open_orders.call_count == 4

    # Empty identifiers=[] behaves like unscoped broad get_orders() and uses burst cache.
    strategy.get_orders(identifiers=[])
    assert broker.api.fetch_open_orders.call_count == 4


def test_submit_cancel_and_modify_immediately_invalidate_order_burst_cache(clock):
    strategy, broker, state = _make_live_ccxt_strategy(
        open_orders=[_open_order_row("ord-open-1", "BTC/USD", 95_000.0)],
        clock=clock,
    )
    broker.api.has["editOrder"] = True

    # Warm cache.
    orders = strategy.get_orders()
    assert len(orders) == 1
    assert broker.api.fetch_open_orders.call_count == 1
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    # 1. submit_order invalidates immediately.
    new_order = strategy.create_order(
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("94000.00"),
        quote=Asset("USD", asset_type="crypto"),
    )
    strategy.submit_order(new_order)
    clock.now += 0.01
    state["open_orders"].append(_open_order_row("ccxt-ord-new", "BTC/USD", 94_000.0))
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 2

    # 2. cancel_order (direct broker and strategy) invalidates immediately.
    tracked = broker.get_tracked_order("ord-open-1")
    tracked.pair = "BTC/USD"
    broker.cancel_order(tracked)
    clock.now += 0.01
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 3

    tracked_new = broker.get_tracked_order("ccxt-ord-new")
    tracked_new.pair = "BTC/USD"
    broker.api.cancel_order = Mock(return_value={"id": "ccxt-ord-new", "status": "canceled"})
    strategy.cancel_order(tracked_new)
    clock.now += 0.01
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 4

    # 3. modify_order invalidates immediately.
    modifiable = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("93000.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ord-mod-1",
    )
    modifiable.pair = "BTC/USD"
    modifiable.status = Order.OrderStatus.OPEN
    broker._new_orders.append(modifiable)
    broker.api.edit_order = Mock(return_value=_open_order_row("ord-mod-1", "BTC/USD", 92_500.0))
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 4

    broker.modify_order(modifiable, limit_price=Decimal("92500.00"))
    clock.now += 0.01
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 5


@pytest.mark.parametrize("ws_kind", ["order_delta", "order_snapshot", "balance_push"])
def test_ws_events_immediately_invalidate_order_burst_cache(clock, ws_kind):
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)

    strategy.get_orders()
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    if ws_kind == "order_delta":
        broker._on_ccxt_orders([_open_order_row("ws-ord-1", "ETH/USD", 3_100.0)], {"type": "spot"}, snapshot=False)
    elif ws_kind == "order_snapshot":
        broker._on_ccxt_orders([], {"type": "spot"}, snapshot=True)
    else:
        broker._on_ccxt_balance({"total": {"BTC": 0.75}})

    clock.now += 0.01
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 2


@pytest.mark.parametrize("event_kind", ["ws_order_push", "ws_balance_push", "order_activity"])
def test_midflight_invalidation_during_refresh_orders_prevents_stale_cache(clock, event_kind):
    strategy, broker, state = _make_live_ccxt_strategy(
        open_orders=[_open_order_row("ord-1", "BTC/USD", 95_000.0)],
        clock=clock,
    )
    orig_fetch = broker.api.fetch_open_orders.side_effect
    calls = {"n": 0}

    def fetch_with_midflight_event(symbol=None, since=None, limit=None, params=None):
        calls["n"] += 1
        rows = orig_fetch(symbol=symbol, since=since, limit=limit, params=params)
        if calls["n"] == 1:
            state["open_orders"].append(_open_order_row("ord-midflight", "ETH/USD", 3_200.0))
            if event_kind == "ws_order_push":
                broker._on_ccxt_orders(
                    [_open_order_row("ord-midflight", "ETH/USD", 3_200.0)],
                    {"type": "spot"},
                    snapshot=False,
                )
            elif event_kind == "ws_balance_push":
                broker._on_ccxt_balance({"total": {"BTC": 0.6}})
            else:
                broker._note_order_activity()
        return rows

    broker.api.fetch_open_orders = Mock(side_effect=fetch_with_midflight_event)

    # First read returns pre-event list, but MUST NOT stamp cache because event fired mid-flight.
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    # Immediate next read MUST hit broker fresh and pick up ord-midflight.
    orders2 = strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 2
    assert {o.identifier for o in orders2} >= {"ord-1", "ord-midflight"}

    # Third read (with no mid-flight event) reuses the clean second snapshot.
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 2


def test_midflight_ws_invalidation_during_sync_broker_prevents_stale_iteration_order_cache(clock):
    strategy, broker, state = _make_live_ccxt_strategy(
        open_orders=[_open_order_row("ord-1", "BTC/USD", 95_000.0)],
        poll_count=5,
        clock=clock,
    )
    orig_sync_orders = broker.sync_orders
    fired = {"done": False}

    def sync_orders_with_midflight_ws(strat):
        result = orig_sync_orders(strat)
        if not fired["done"]:
            fired["done"] = True
            state["open_orders"].append(_open_order_row("ord-ws-sync", "ETH/USD", 3_300.0))
            broker._on_ccxt_orders(
                [_open_order_row("ord-ws-sync", "ETH/USD", 3_300.0)],
                {"type": "spot"},
                snapshot=False,
            )
        return result

    broker.sync_orders = sync_orders_with_midflight_ws

    executor = strategy._executor
    executor._log_iteration_heartbeat = False
    executor.cron_count = 0
    executor.cron_count_target = 1
    strategy.send_account_summary_to_discord = Mock()
    strategy.load_variables_from_db = Mock()
    strategy.backup_variables_to_db = Mock()

    executor._on_trading_iteration()
    # Call 1 = sync_broker(); mid-flight WS invalidated it;
    # Call 2 = first get_orders() inside on_trading_iteration() fetched fresh;
    # remaining 4 get_orders() calls reused Call 2.
    assert broker.api.fetch_open_orders.call_count == 2
    assert {o.identifier for o in strategy.observed_order_batches[0]} >= {"ord-1", "ord-ws-sync"}


@pytest.mark.parametrize("raw_ttl,expected_calls", [("0", 3), ("-1", 3), ("nan", 3), ("2.5", 1), ("invalid", 1)])
def test_live_order_cache_ttl_env_override_and_global_disable(clock, monkeypatch, raw_ttl, expected_calls):
    monkeypatch.setenv("LUMIBOT_LIVE_ORDER_CACHE_TTL", raw_ttl)
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)

    for _ in range(3):
        strategy.get_orders()
        clock.now += 0.2

    assert broker.api.fetch_open_orders.call_count == expected_calls


def test_order_burst_cache_expires_after_ttl(clock):
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)

    strategy.get_orders()
    clock.now += 4.9
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    clock.now += 0.2  # 5.1s elapsed > 5.0s default TTL
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 2


def test_set_order_read_markets_and_closed_window_invalidate_order_burst_cache(clock):
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)

    broker.set_order_read_markets(["BTC/USD"])
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    # Expanding scope to another market or full account must invalidate cached order list.
    broker.set_order_read_markets(None)
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 2

    broker.set_closed_order_read_window(7)
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 3


def test_failed_order_sync_does_not_poison_order_cache(clock, recorded_sleeps):
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    orig_fetch = broker.api.fetch_open_orders.side_effect
    calls = {"n": 0}

    def flaky_open_orders(symbol=None, since=None, limit=None, params=None):
        calls["n"] += 1
        if calls["n"] <= 3:
            raise ccxt.RequestTimeout(f"timeout #{calls['n']}")
        return orig_fetch(symbol=symbol, since=since, limit=limit, params=params)

    broker.api.fetch_open_orders = Mock(side_effect=flaky_open_orders)

    with pytest.raises(ccxt.RequestTimeout):
        strategy.get_orders()

    orders = strategy.get_orders()
    assert [o.identifier for o in orders] == ["ord-open-1"]
    assert broker.api.fetch_open_orders.call_count == 4


def test_failed_forced_order_refresh_clears_prior_warm_order_cache(clock, recorded_sleeps):
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)
    orig_fetch = broker.api.fetch_open_orders.side_effect

    # Warm cache cleanly.
    strategy.get_orders()
    assert broker.api.fetch_open_orders.call_count == 1

    # Forced refresh fails after exhausting retries; must clear prior warm entry.
    broker.api.fetch_open_orders = Mock(side_effect=ccxt.RequestTimeout("exchange unreachable"))
    with pytest.raises(ccxt.RequestTimeout):
        strategy.get_orders(max_age=0)
    assert broker.api.fetch_open_orders.call_count == 3

    # Next broad get_orders() inside original 5s window MUST NOT serve stale pre-failure cache.
    broker.api.fetch_open_orders = Mock(side_effect=orig_fetch)
    clock.now += 0.1
    orders = strategy.get_orders()
    assert [o.identifier for o in orders] == ["ord-open-1"]
    assert broker.api.fetch_open_orders.call_count == 1


def test_read_retry_env_overrides_control_max_retries_and_backoff(clock, recorded_sleeps, monkeypatch):
    _strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)

    # Zero retries via env -> fails immediately on attempt 1 with zero sleeps.
    monkeypatch.setenv("LUMIBOT_CCXT_READ_MAX_RETRIES", "0")
    broker.api.fetch_balance = Mock(side_effect=ccxt.RequestTimeout("timeout"))
    with pytest.raises(ccxt.RequestTimeout):
        broker._fetch_balance()
    assert broker.api.fetch_balance.call_count == 1
    assert recorded_sleeps == []

    # Custom backoff schedule via env -> honored exactly.
    monkeypatch.setenv("LUMIBOT_CCXT_READ_MAX_RETRIES", "2")
    monkeypatch.setenv("LUMIBOT_CCXT_READ_RETRY_BACKOFF_SECONDS", "0.1,0.25")
    calls = {"n": 0}

    def flaky_balance(params=None):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise ccxt.NetworkError("reset")
        return {"total": {"USD": 100.0}, "free": {"USD": 100.0}, "used": {"USD": 0.0}, "info": {}}

    broker.api.fetch_balance = Mock(side_effect=flaky_balance)
    res = broker._fetch_balance()
    assert res["total"]["USD"] == pytest.approx(100.0)
    assert recorded_sleeps == [0.1, 0.25]


def test_derivative_positions_read_recovers_from_transient_timeout(clock, recorded_sleeps):
    _strategy, broker, _state = _make_live_ccxt_strategy(
        exchange_id="okx",
        include_derivatives=True,
        clock=clock,
    )
    calls = {"n": 0}

    def flaky_positions(params=None):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ccxt.RequestTimeout("transient derivative positions timeout")
        if (params or {}).get("type") == "swap":
            return [{"symbol": "BTC/USD:USD", "contracts": 2.0}]
        return []

    broker.api.fetch_positions = Mock(side_effect=flaky_positions)
    positions = broker._fetch_derivative_positions()
    assert len(positions) == 1
    assert positions[0]["symbol"] == "BTC/USD:USD"
    # Call 1 (swap fail) + Call 2 (swap retry ok) + Call 3 (future ok) = 3 attempts.
    assert broker.api.fetch_positions.call_count == 3
    assert recorded_sleeps == [0.5]


def test_non_opted_in_broker_keeps_zero_default_order_cache_ttl(clock):
    from tests.test_strategy_live_order_accessors import _order, _strategy

    strategy, broker = _strategy()
    broker.broker_orders = [_order(strategy.name, "open-1", Order.OrderStatus.OPEN)]

    assert broker.DEFAULT_LIVE_ORDER_CACHE_TTL_SECONDS == 0.0
    strategy.get_orders()
    strategy.get_orders()
    assert broker.order_pull_count == 2


def test_ws_on_ccxt_orders_invalidates_after_stream_orders_update_under_lock(clock):
    """_on_ccxt_orders must update _stream_orders BEFORE bumping _live_order_cache_epoch
    under self._lock, and must still invalidate on partial-frame exceptions."""
    strategy, broker, _state = _make_live_ccxt_strategy(clock=clock)

    seen_in_stream_at_invalidation = []
    orig_invalidate = broker._invalidate_live_order_cache

    def spy_invalidate():
        seen_in_stream_at_invalidation.append("ws-ordered-1" in broker._stream_orders)
        orig_invalidate()

    broker._invalidate_live_order_cache = spy_invalidate

    broker._on_ccxt_orders(
        [_open_order_row("ws-ordered-1", "BTC/USD", 95_000.0)],
        {"type": "spot"},
        snapshot=False,
    )
    assert seen_in_stream_at_invalidation == [True]

    # Even if an exception aborts mid-frame, finally: must still invalidate both caches.
    tracked = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("95000.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ws-boom-1",
    )
    tracked.pair = "BTC/USD"
    tracked.status = Order.OrderStatus.OPEN
    broker._new_orders.append(tracked)
    broker._apply_ccxt_order_observation = Mock(side_effect=RuntimeError("bad observation"))

    order_epoch_before = getattr(broker, "_live_order_cache_epoch", 0)
    pos_epoch_before = getattr(broker, "_live_position_cache_epoch", 0)
    with pytest.raises(RuntimeError, match="bad observation"):
        broker._on_ccxt_orders(
            [_open_order_row("ws-boom-1", "BTC/USD", 95_000.0)],
            {"type": "spot"},
            snapshot=False,
        )
    assert getattr(broker, "_live_order_cache_epoch", 0) == order_epoch_before + 1
    assert getattr(broker, "_live_position_cache_epoch", 0) == pos_epoch_before + 1


def test_incomplete_trigger_open_order_scan_is_not_cached(clock, recorded_sleeps):
    """When an optional conditional/trigger open-order query fails transiently and is caught,
    the partial scan must NOT be cached so the next get_orders() retries fresh."""
    strategy, broker, _state = _make_live_ccxt_strategy(exchange_id="okx", clock=clock)
    calls = {"primary": 0, "trigger": 0}

    def flaky_okx_open_orders(symbol=None, since=None, limit=None, params=None):
        if (params or {}).get("trigger"):
            calls["trigger"] += 1
            if calls["trigger"] <= 3:
                raise ccxt.RequestTimeout("trigger endpoint timeout")
            return [_open_order_row("ord-trigger-recovered", "BTC/USD", 91_000.0)]
        calls["primary"] += 1
        return [_open_order_row("ord-primary-1", "BTC/USD", 95_000.0)]

    broker.api.fetch_open_orders = Mock(side_effect=flaky_okx_open_orders)

    # First call: primary succeeds, trigger exhausts retries and is caught -> must NOT cache.
    orders1 = strategy.get_orders()
    assert [o.identifier for o in orders1] == ["ord-primary-1"]
    assert calls == {"primary": 1, "trigger": 3}

    # Immediate second call inside 5s TTL MUST re-query and recover the trigger order.
    clock.now += 0.1
    orders2 = strategy.get_orders()
    assert {o.identifier for o in orders2} == {"ord-primary-1", "ord-trigger-recovered"}
    assert calls == {"primary": 2, "trigger": 4}

    # Third call (after complete scan succeeded) reuses the clean cache.
    clock.now += 0.1
    orders3 = strategy.get_orders()
    assert {o.identifier for o in orders3} == {"ord-primary-1", "ord-trigger-recovered"}
    assert calls == {"primary": 2, "trigger": 4}


def test_incomplete_derivative_open_order_scan_is_not_cached_while_not_supported_still_caches(
    clock, recorded_sleeps
):
    """A transient failure on an extra derivative open-order query must prevent caching the
    partial scan, while permanent NotSupported/PermissionDenied must not disable burst caching."""
    strategy, broker, _state = _make_live_ccxt_strategy(
        include_derivatives=True,
        open_orders=[
            _open_order_row("spot-1", "BTC/USD", 95_000.0),
            _open_order_row("swap-1", "BTC/USD:USD", 96_000.0),
        ],
        clock=clock,
    )
    swap_calls = {"n": 0}

    def flaky_deriv_open_orders(symbol=None, since=None, limit=None, params=None):
        req_type = (params or {}).get("type")
        if req_type == "swap":
            swap_calls["n"] += 1
            if swap_calls["n"] <= 3:
                raise ccxt.NetworkError("transient swap timeout")
            return [_open_order_row("swap-1", "BTC/USD:USD", 96_000.0)]
        if req_type == "future":
            raise ccxt.NotSupported("future open orders unsupported on this account")
        return [_open_order_row("spot-1", "BTC/USD", 95_000.0)]

    broker.api.fetch_open_orders = Mock(side_effect=flaky_deriv_open_orders)

    # First call: swap fails transiently -> partial scan must NOT be cached.
    orders1 = strategy.get_orders()
    assert [o.identifier for o in orders1] == ["spot-1"]
    assert swap_calls["n"] == 3

    # Immediate second call inside 5s TTL MUST re-query and recover swap-1.
    clock.now += 0.1
    orders2 = strategy.get_orders()
    assert {o.identifier for o in orders2} == {"spot-1", "swap-1"}
    assert swap_calls["n"] == 4

    # Third call: future raises permanent NotSupported only, so the clean burst cache IS reused.
    clock.now += 0.1
    orders3 = strategy.get_orders()
    assert {o.identifier for o in orders3} == {"spot-1", "swap-1"}
    assert swap_calls["n"] == 4


def test_incomplete_missing_order_direct_reconciliation_is_not_cached(clock):
    """When sync_orders() catches a failed direct lookup for an active order missing from
    the broad open-order list, neither refresh_orders() nor sync_broker() may stamp the
    incomplete reconciliation into the order burst cache."""
    strategy, broker, _state = _make_live_ccxt_strategy(open_orders=[], clock=clock)
    broker.api.has["fetchOrder"] = True

    missing_order = Order(
        strategy.name,
        Asset("BTC", asset_type="crypto"),
        Decimal("0.1"),
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("95000.00"),
        quote=Asset("USD", asset_type="crypto"),
        identifier="ord-missing-1",
    )
    missing_order.pair = "BTC/USD"
    missing_order.status = Order.OrderStatus.OPEN
    missing_order.created_at = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    broker._new_orders.append(missing_order)

    fetch_order_calls = {"n": 0}

    def flaky_fetch_order(identifier, pair, params=None):
        fetch_order_calls["n"] += 1
        if fetch_order_calls["n"] == 1:
            raise ccxt.RequestTimeout("direct fetch_order timeout")
        return {
            "id": identifier,
            "symbol": pair,
            "type": "limit",
            "side": "buy",
            "amount": 0.1,
            "filled": 0.1,
            "remaining": 0.0,
            "average": 95_000.0,
            "cost": 9_500.0,
            "status": "closed",
            "info": {},
        }

    broker.api.fetch_order = Mock(side_effect=flaky_fetch_order)

    # First get_orders(): broad list misses ord-missing-1, direct lookup fails transiently ->
    # order stays active and cache MUST NOT be stamped.
    orders1 = strategy.get_orders(statuses=Order.ACTIVE_STATUSES)
    assert [o.identifier for o in orders1] == ["ord-missing-1"]
    assert fetch_order_calls["n"] == 1
    assert broker.api.fetch_open_orders.call_count == 1

    # Immediate next get_orders() inside 5s TTL MUST re-read fresh and reconcile the fill.
    clock.now += 0.1
    orders2 = strategy.get_orders(statuses=Order.ACTIVE_STATUSES)
    assert orders2 == []
    assert missing_order.is_filled()
    assert fetch_order_calls["n"] == 2
    assert broker.api.fetch_open_orders.call_count == 2


