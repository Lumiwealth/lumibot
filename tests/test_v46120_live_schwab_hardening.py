"""Regression tests for live strategy, broker, and Schwab reliability hardening (v4.6.120).

Covers all 10 platform bugs plus concurrent state serialization and empty-chain caching:
1. Live startup dividend storm skipped (_update_cash_with_dividends + SchwabData.get_yesterday_dividends).
2. Live crash-to-zombie prevention (on_trading_iteration crash -> gracefully_exit stops loop without await_market_to_close).
3. Order.status preserves Order.OrderStatus StrEnum members (e.g. .name == 'FILLED') while remaining str/JSON compatible.
4. Broker.cancel_orders() cancels all remaining orders and surfaces exceptions instead of swallowing them.
5. Schwab CANCELLING stuck-WORKING escape hatch reverts to NEW/PARTIALLY_FILLED after staleness window.
6. Schwab full-qty PARTIALLY_FILLED -> FILLED dispatches on_filled_order exactly once without duplicate transactions.
7. Schwab cancel_order HTTP 400/409 reconciles EXPIRED and REJECTED terminal snapshots cleanly.
8. Schwab EXPIRED snapshots retain Order.OrderStatus.EXPIRED instead of being overwritten to ERROR.
9. Schwab _pull_broker_all_orders() guards non-list JSON (dict/None) and returns [].
10. SchwabData get_quote/get_last_price/get_last_prices guard NaN/Inf values to None.
11. Scheduled state backup tolerates concurrent in-place set/dict mutation from order callbacks.
12. SchwabData.get_chains() returns falsy empty Chains({}) and avoids 900s caching when maps are missing/empty.

Zero network calls, zero paid AI spend, neutral synthetic symbols only.
"""

from __future__ import annotations

import datetime as dt
import json
import threading
import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.brokers.schwab import Schwab
from lumibot.data_sources.schwab_data import SchwabData
from lumibot.entities import Asset, Chains, Order, Position
from lumibot.strategies.strategy import Strategy
from lumibot.strategies.strategy_executor import StrategyExecutor
from lumibot.traders import Trader


@pytest.fixture(autouse=True)
def _block_network(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("SCHWAB_CANCEL_DIAGNOSTICS", "false")

    def _reject(*_args, **_kwargs):
        raise AssertionError("External network is forbidden in unit tests")

    monkeypatch.setattr("httpx.Client.send", _reject)
    monkeypatch.setattr("requests.sessions.Session.send", _reject)


class _FakeResponse:
    def __init__(self, status_code: int = 200, payload=None, text: str = "", headers=None):
        self.status_code = status_code
        self._payload = payload
        self.text = text or (json.dumps(payload) if isinstance(payload, (dict, list)) else "")
        self.headers = headers or {}

    def json(self):
        return self._payload


class _FakeOptionsEnums:
    class StrikeRange:
        NTM = "NTM"
        ALL = "ALL"

    class ContractType:
        ALL = "ALL"

    class Strategy:
        SINGLE = "SINGLE"


def _make_schwab_data(client=None) -> SchwabData:
    sd = SchwabData(client=client, auto_create_client=False)
    sd._schwab_now = lambda: time.monotonic()
    return sd


def _make_schwab_broker(client=None) -> Schwab:
    sd = _make_schwab_data(client=client)
    broker = Schwab.__new__(Schwab)
    Broker.__init__(broker, name="schwab", data_source=sd, connect_stream=False)
    broker.client = client
    broker.hash_value = "SYNTH_ACCOUNT_HASH"
    broker.account_number = "00000001"
    broker.schwab_authorization_error = False
    broker._broker_fully_ready = True
    broker._schwab_order_transition_lock = threading.RLock()
    broker._schwab_observed_fill_quantities = {}
    broker._schwab_terminal_observations = set()
    broker._schwab_pace = lambda *a, **kw: None
    broker._fresh_read_before_order_action = lambda *a, **kw: None
    broker._note_order_activity = lambda *a, **kw: None
    broker._drop_account_snapshot = lambda *a, **kw: None
    broker._get_order_health = lambda: SimpleNamespace(cancel_response=lambda s: None)
    broker._last_order_activity_at = None
    broker._order_sync_in_flight = False
    broker.max_workers = 4
    return broker


def _opt_asset(symbol="LWA", exp="2026-12-18", strike=100.0, right="call") -> Asset:
    return Asset(
        symbol=symbol,
        asset_type=Asset.AssetType.OPTION,
        expiration=dt.date.fromisoformat(exp),
        strike=strike,
        right=right,
    )


def _schwab_order_payload(
    order_id: str,
    status: str = "WORKING",
    qty: float = 2.0,
    filled_qty: float = 0.0,
    fill_price: float | None = None,
    limit_price: float = 5.0,
) -> dict:
    payload = {
        "orderId": order_id,
        "status": status,
        "orderType": "LIMIT",
        "price": limit_price,
        "duration": "DAY",
        "quantity": qty,
        "filledQuantity": filled_qty,
        "orderStrategyType": "SINGLE",
        "enteredTime": "2026-12-07T14:30:00+0000",
        "orderLegCollection": [
            {
                "legId": 1,
                "orderLegType": "OPTION",
                "instruction": "BUY_TO_OPEN",
                "quantity": qty,
                "instrument": {
                    "assetType": "OPTION",
                    "symbol": "LWA   261218C00100000",
                    "underlyingSymbol": "LWA",
                    "putCall": "CALL",
                    "strikePrice": 100.0,
                    "expirationDate": "2026-12-18T00:00:00+0000",
                },
            }
        ],
    }
    if filled_qty > 0 and fill_price is not None:
        payload["orderActivityCollection"] = [
            {
                "activityType": "EXECUTION",
                "executionType": "FILL",
                "quantity": filled_qty,
                "executionLegs": [
                    {
                        "legId": 1,
                        "quantity": filled_qty,
                        "price": fill_price,
                    }
                ],
            }
        ]
    return payload


# ---------------------------------------------------------------------------
# Bug 1: Startup Schwab dividend rate-limit storm
# ---------------------------------------------------------------------------


def test_bug1_live_strategy_skips_dividend_historical_price_storm_on_startup():
    client = MagicMock()
    client.get_price_history_every_day.side_effect = AssertionError(
        "Live Schwab startup must not call historical prices for dividend lookups"
    )
    broker = _make_schwab_broker(client=client)

    class _DummyLiveStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"

        def on_trading_iteration(self):
            pass

    strat = _DummyLiveStrat(broker=broker, name="LiveDivTest")
    strat.is_backtesting = False
    strat._executor = StrategyExecutor(strat)
    # Seed 50 stock positions like a multi-holding live Schwab account.
    for i in range(50):
        broker._filled_positions.append(Position(strat.name, Asset(f"SYM{i:03d}"), Decimal("10")))

    strat._update_cash_with_dividends()
    assert client.get_price_history_every_day.call_count == 0

    # Even a direct call on SchwabData.get_yesterday_dividends must make 0 HTTP calls.
    divs = broker.data_source.get_yesterday_dividends([Asset("SYM001"), Asset("SYM002")])
    assert dict(divs) == {}
    assert client.get_price_history_every_day.call_count == 0


# ---------------------------------------------------------------------------
# Bug 2: Crash-to-zombie "Sleeping until the market closes"
# ---------------------------------------------------------------------------


class _FakeLiveBroker(Broker):
    IS_BACKTESTING_BROKER = False

    def __init__(self):
        ds = SimpleNamespace(
            get_last_price=lambda *a, **kw: 100.0,
            get_last_prices=lambda *a, **kw: {},
            get_yesterday_dividends=lambda *a, **kw: {},
            get_datetime=lambda *a, **kw: dt.datetime(2026, 12, 7, 15, 0, tzinfo=dt.timezone.utc),
        )
        super().__init__(name="fake_live", connect_stream=False, data_source=ds)
        self.market = "NYSE"
        self.await_close_calls = 0
        self.closed = False

    def is_market_open(self):
        return True

    def should_continue(self):
        return True

    def get_time_to_close(self):
        return 14_400

    def get_time_to_open(self):
        return 0

    def market_open_time(self):
        return dt.datetime(2026, 12, 7, 14, 30, tzinfo=dt.timezone.utc)

    def market_close_time(self):
        return dt.datetime(2026, 12, 7, 21, 0, tzinfo=dt.timezone.utc)

    def _await_market_to_open(self, timedelta=None, strategy=None):
        return None

    def _await_market_to_close(self, timedelta=None, strategy=None):
        self.await_close_calls += 1
        # Do not block forever on RED baseline: record the zombie call and stop.
        if strategy is not None and getattr(strategy, "_executor", None) is not None:
            strategy._executor.stop_event.set()
        return None

    def _close_connection(self):
        time.sleep(0.05)
        self.closed = True

    def cancel_order(self, order):
        pass

    def _modify_order(self, order, limit_price=None, stop_price=None):
        pass

    def _submit_order(self, order):
        return order

    def _get_balances_at_broker(self, quote_asset, strategy):
        return 100_000.0, {}, 100_000.0

    def get_historical_account_value(self):
        return {}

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

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        return None

    def _pull_broker_order(self, identifier):
        return None

    def _pull_broker_all_orders(self):
        return []


def test_bug2_live_crash_exits_cleanly_without_sleeping_until_market_close():
    broker = _FakeLiveBroker()
    crash_callbacks = []

    class _CrashingLiveStrategy(Strategy):
        def initialize(self):
            self.sleeptime = "1S"
            self.force_start_immediately = True

        def on_trading_iteration(self):
            raise RuntimeError("boom_in_live_iteration")

        def on_bot_crash(self, error):
            crash_callbacks.append(str(error))

    strat = _CrashingLiveStrategy(broker=broker, name="CrashExitTest")
    strat.is_backtesting = False
    strat.send_update_to_cloud = lambda: True
    strat.send_account_summary_to_discord = lambda: None
    vars_backed_up = []

    def _slow_backup():
        time.sleep(0.05)
        vars_backed_up.append(True)

    strat.backup_variables_to_db = _slow_backup
    strat.load_variables_from_db = lambda: None

    trader = Trader(logfile="", backtest=False)
    trader.add_strategy(strat)

    start = time.monotonic()
    raised = []

    def _run():
        try:
            trader.run_all(show_plot=False, show_tearsheet=False, show_indicators=False, save_tearsheet=False)
        except BaseException as exc:
            raised.append(exc)

    runner = threading.Thread(target=_run, daemon=True)
    runner.start()
    runner.join(timeout=4.0)
    if runner.is_alive():
        strat._executor.stop_event.set()
        runner.join(timeout=2.0)
        pytest.fail("Zombie bug: crashed live strategy remained alive instead of exiting cleanly")
    elapsed = time.monotonic() - start

    assert elapsed < 4.0, f"Crashed live strategy stalled for {elapsed:.2f}s"
    assert broker.await_close_calls == 0, "Zombie bug: crashed live strategy entered await_market_to_close()"
    assert broker.closed is True
    assert vars_backed_up == [True]
    assert crash_callbacks == ["boom_in_live_iteration"]
    assert strat._executor.stop_event.is_set()
    assert isinstance(strat._executor.exception, RuntimeError)
    assert len(raised) == 1 and isinstance(raised[0], RuntimeError) and "boom_in_live_iteration" in str(raised[0])


# ---------------------------------------------------------------------------
# Bug 3: Order.status preserves Order.OrderStatus StrEnum members
# ---------------------------------------------------------------------------


def test_bug3_order_status_preserves_enum_member_and_str_json_compat():
    broker = _make_schwab_broker()
    order = Order("TestStrat", _opt_asset(), 2, Order.OrderSide.BUY_TO_OPEN, identifier="ENUM-1", limit_price=5.0)
    assert isinstance(order.status, Order.OrderStatus)
    assert order.status.name == "UNPROCESSED"
    assert order.status == "unprocessed"

    order.status = Broker.NEW_ORDER
    assert isinstance(order.status, Order.OrderStatus)
    assert order.status.name == "NEW"
    assert order.status == "new"

    broker._new_orders.append(order)
    obs = broker._parse_broker_order(
        _schwab_order_payload("ENUM-1", status="FILLED", qty=2, filled_qty=2, fill_price=5.0),
        "TestStrat",
    )
    broker._process_schwab_order_snapshot(obs)

    assert isinstance(order.status, Order.OrderStatus)
    assert order.status is Order.OrderStatus.FILLED
    assert order.status.name == "FILLED"
    assert order.status == "fill"
    assert order.status == Broker.FILLED_ORDER
    assert str(order.status) == "fill"
    assert f"{order.status}" == "fill"
    assert order.is_filled() is True
    assert json.loads(json.dumps({"status": order.status}))["status"] == "fill"
    assert json.loads(json.dumps(order.to_dict()))["status"] == "fill"


# ---------------------------------------------------------------------------
# Bug 4: broker.cancel_orders() surfaces exceptions while still canceling others
# ---------------------------------------------------------------------------


def test_bug4_cancel_orders_cancels_remaining_and_raises_failures():
    attempted = []

    def _cancel(order_id, account_hash):
        attempted.append(order_id)
        if order_id == "FAIL-1":
            return _FakeResponse(500, {"error": "broker_500"})
        return _FakeResponse(200, {})

    client = MagicMock()
    client.cancel_order.side_effect = _cancel
    broker = _make_schwab_broker(client=client)

    o_fail = Order("TestStrat", _opt_asset(), 1, Order.OrderSide.BUY_TO_OPEN, identifier="FAIL-1", limit_price=5.0)
    o_ok = Order("TestStrat", _opt_asset(), 1, Order.OrderSide.BUY_TO_OPEN, identifier="OK-2", limit_price=5.0)
    o_fail.status = Order.OrderStatus.NEW
    o_ok.status = Order.OrderStatus.NEW
    broker._new_orders.append(o_fail)
    broker._new_orders.append(o_ok)

    with pytest.raises(LumibotBrokerAPIError, match="HTTP 500"):
        broker.cancel_open_orders("TestStrat")

    assert set(attempted) == {"FAIL-1", "OK-2"}
    assert o_ok.status == Order.OrderStatus.CANCELLING
    assert o_fail.status == Order.OrderStatus.NEW


# ---------------------------------------------------------------------------
# Bug 5: OPEN -> CANCELLING -> broker still WORKING staleness escape hatch
# ---------------------------------------------------------------------------


def test_bug5_cancelling_stuck_working_reverts_to_new_after_staleness():
    client = MagicMock()
    client.cancel_order.return_value = _FakeResponse(200, {})
    broker = _make_schwab_broker(client=client)

    order = Order("TestStrat", _opt_asset(), 2, Order.OrderSide.BUY_TO_OPEN, identifier="STUCK-1", limit_price=5.0)
    order.status = Order.OrderStatus.NEW
    broker._new_orders.append(order)

    broker.cancel_order(order)
    assert order.status == Order.OrderStatus.CANCELLING

    # Single stale WORKING poll immediately after cancel must NOT regress prematurely.
    obs1 = broker._parse_broker_order(_schwab_order_payload("STUCK-1", status="WORKING", qty=2), "TestStrat")
    broker._process_schwab_order_snapshot(obs1)
    assert order.status == Order.OrderStatus.CANCELLING

    # Repeated WORKING polls (cancel ignored by broker) must revert status to NEW so callers can retry.
    for _ in range(5):
        obs = broker._parse_broker_order(_schwab_order_payload("STUCK-1", status="WORKING", qty=2), "TestStrat")
        broker._process_schwab_order_snapshot(obs)

    assert order.status == Order.OrderStatus.NEW
    assert order.is_active()


# ---------------------------------------------------------------------------
# Bug 6: Full-qty PARTIALLY_FILLED -> FILLED fires on_filled_order once
# ---------------------------------------------------------------------------


def test_bug6_full_qty_partially_filled_then_filled_dispatches_on_filled_once():
    broker = _make_schwab_broker()

    class _RecordingStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.partial_events = []
            self.filled_events = []

        def on_trading_iteration(self):
            pass

        def on_partially_filled_order(self, position, order, price, quantity, multiplier):
            self.partial_events.append((order.identifier, float(quantity), float(price)))

        def on_filled_order(self, position, order, price, quantity, multiplier):
            self.filled_events.append((order.identifier, float(quantity), float(price)))

    strat = _RecordingStrat(broker=broker, name="FullPartialStrat")
    strat.is_backtesting = False
    strat.initialize()
    executor = StrategyExecutor(strat)
    strat._executor = executor
    broker._subscribers = [executor]
    # Mark first iteration complete so priority callbacks are delivered.
    strat._first_iteration = False
    broker._first_iteration = False

    order = Order(strat.name, _opt_asset(), 2, Order.OrderSide.BUY_TO_OPEN, identifier="PF-FULL-1", limit_price=5.0)
    order.status = Order.OrderStatus.NEW
    broker._new_orders.append(order)

    obs_pf = broker._parse_broker_order(
        _schwab_order_payload("PF-FULL-1", status="PARTIALLY_FILLED", qty=2, filled_qty=2, fill_price=5.0),
        strat.name,
    )
    broker._process_schwab_order_snapshot(obs_pf)
    executor.process_queue()
    assert len(strat.partial_events) == 1
    assert len(strat.filled_events) == 0

    obs_f = broker._parse_broker_order(
        _schwab_order_payload("PF-FULL-1", status="FILLED", qty=2, filled_qty=2, fill_price=5.0),
        strat.name,
    )
    broker._process_schwab_order_snapshot(obs_f)
    # Duplicate FILLED poll must NEVER fire a second on_filled_order!
    broker._process_schwab_order_snapshot(obs_f)
    executor.process_queue()

    assert order.is_filled()
    assert order.status is Order.OrderStatus.FILLED
    assert order in broker._filled_orders
    assert order not in broker._partially_filled_orders
    assert sum(float(tx.quantity) for tx in order.transactions) == 2.0
    assert len(strat.filled_events) == 1
    assert strat.filled_events[0] == ("PF-FULL-1", 2.0, 5.0)


# ---------------------------------------------------------------------------
# Bug 7 & Bug 8: HTTP 400/409 cancel on EXPIRED/REJECTED + EXPIRED status kept
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_status", "expected_status"),
    [
        ("EXPIRED", Order.OrderStatus.EXPIRED),
        ("REJECTED", Order.OrderStatus.ERROR),
    ],
)
@pytest.mark.parametrize("http_code", [400, 409])
def test_bug7_and_bug8_cancel_400_409_reconciles_expired_and_rejected_and_preserves_expired(
    raw_status, expected_status, http_code
):
    oid = f"CXL-{http_code}-{raw_status}"
    client = MagicMock()
    client.cancel_order.return_value = _FakeResponse(http_code, {"message": f"Order already {raw_status}"})
    client.get_order.return_value = _FakeResponse(200, _schwab_order_payload(oid, status=raw_status, qty=2))
    broker = _make_schwab_broker(client=client)

    order = Order("TestStrat", _opt_asset(), 2, Order.OrderSide.BUY_TO_OPEN, identifier=oid, limit_price=5.0)
    order.status = Order.OrderStatus.NEW
    broker._new_orders.append(order)

    broker.cancel_order(order)

    assert order.status is expected_status
    assert order not in broker._new_orders
    assert order in broker._error_orders


# ---------------------------------------------------------------------------
# Bug 9: _pull_broker_all_orders() guards non-list JSON
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("payload", [{"fault": "unexpected"}, None, "corrupt"])
def test_bug9_pull_broker_all_orders_guards_non_list_json(payload):
    client = MagicMock()
    client.get_orders_for_account.return_value = _FakeResponse(200, payload)
    broker = _make_schwab_broker(client=client)

    result = broker._pull_broker_all_orders()
    assert result == []
    assert isinstance(result, list)


# ---------------------------------------------------------------------------
# Bug 10: get_quote / get_last_price / get_last_prices guard NaN / Inf
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_val",
    [float("nan"), "NaN", float("inf"), float("-inf"), "Infinity", "-Infinity"],
)
def test_bug10_quote_and_last_price_guard_non_finite_values(bad_val):
    client = MagicMock()
    client.get_quotes.return_value = _FakeResponse(
        200,
        {
            "LWA": {
                "symbol": "LWA",
                "quote": {
                    "lastPrice": bad_val,
                    "bidPrice": bad_val,
                    "askPrice": bad_val,
                    "netChange": bad_val,
                },
            }
        },
    )
    sd = _make_schwab_data(client=client)
    asset = Asset("LWA")

    quote = sd.get_quote(asset)
    assert quote is not None
    assert quote.price is None
    assert quote.bid is None
    assert quote.ask is None
    assert quote.change is None
    assert quote.mid_price is None

    sd._quote_state()[1].clear()
    assert sd.get_last_price(asset) is None

    sd._quote_state()[1].clear()
    prices = sd.get_last_prices([asset])
    assert prices[asset] is None


# ---------------------------------------------------------------------------
# Bonus Gap A: Concurrent self.vars mutation during scheduled state backup
# ---------------------------------------------------------------------------


def test_bonus_concurrent_vars_mutation_during_backup_produces_zero_errors(tmp_path, monkeypatch):
    state_file = str(tmp_path / "state.json")
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", state_file)
    monkeypatch.setenv("LUMIBOT_PERSISTENT_STATE_ENABLED", "true")

    broker = _make_schwab_broker()

    class _ConcStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.vars.hedged = set()
            self.vars.stamps = {}

        def on_trading_iteration(self):
            pass

    strat = _ConcStrat(broker=broker, name="ConcStrat")
    strat.is_backtesting = False
    strat.initialize()
    strat.load_variables_from_db()

    backup_errors = []
    orig_err = strat.logger.error

    def _capture_err(msg, *args, **kwargs):
        backup_errors.append(str(msg))
        return orig_err(msg, *args, **kwargs)

    strat.logger.error = _capture_err

    def _mutator():
        for i in range(200):
            strat.vars.hedged.add(f"ORD-{i}")
            strat.vars.stamps[f"ORD-{i}"] = dt.datetime(2026, 12, 7, 14, 30, tzinfo=dt.timezone.utc)

    def _saver():
        for i in range(200):
            strat.vars.tick = i
            strat.backup_variables_to_db()

    t1 = threading.Thread(target=_mutator)
    t2 = threading.Thread(target=_saver)
    t1.start()
    t2.start()
    t1.join(timeout=15)
    t2.join(timeout=15)

    assert backup_errors == [], f"Unexpected concurrent backup errors: {backup_errors[:3]}"
    strat.backup_variables_to_db()
    assert len(strat.vars.hedged) == 200


# ---------------------------------------------------------------------------
# Bonus Gap B: Empty/missing callExpDateMap & putExpDateMap -> falsy & uncached
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "payload",
    [
        {"status": "SUCCESS"},
        {"status": "SUCCESS", "callExpDateMap": {}, "putExpDateMap": {}},
        {"status": "SUCCESS", "callExpDateMap": None, "putExpDateMap": None},
    ],
)
def test_bonus_empty_chains_response_is_falsy_and_not_cached(payload):
    client = MagicMock()
    client.Options = _FakeOptionsEnums
    client.get_option_chain.return_value = _FakeResponse(200, payload)
    sd = _make_schwab_data(client=client)

    ch = sd.get_chains(Asset("LWA"))
    assert isinstance(ch, Chains)
    assert bool(ch) is False
    assert ch == {}
    assert ch.calls() == {}
    assert ch.puts() == {}
    assert not getattr(sd, "_chains_cache", {})
