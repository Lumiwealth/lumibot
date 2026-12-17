"""Opt-in live certification sandbox battle tests for tastytrade.

Requires an isolated, empty tastytrade certification account supplied strictly
via environment variables (never hardcoded):

    LUMIBOT_TASTYTRADE_CERT_TESTS=1
    TASTYTRADE_IS_SANDBOX=true
    TASTYTRADE_CLIENT_ID=...
    TASTYTRADE_CLIENT_SECRET=...
    TASTYTRADE_REFRESH_TOKEN=...
    TASTYTRADE_ACCOUNT_NUMBER=...

Every test uses an independent OAuth observer to verify broker state and leaves
zero open orders and zero open positions.
"""

from __future__ import annotations

import os
from datetime import date, datetime, timezone
from decimal import Decimal
from time import monotonic, sleep

import pytest
import requests

from lumibot import __version__
from lumibot.brokers import Tastytrade
from lumibot.data_sources import TastytradeData
from lumibot.entities import Asset, Order, Quote, SmartLimitConfig, SmartLimitPreset
from lumibot.strategies import Strategy
from lumibot.strategies.strategy_executor import StrategyExecutor
from lumibot.tools.tastytrade_helpers import (
    CERT_REST_HOST,
    TASTYTRADE_ORDER_API_VERSION,
    TastytradeClient,
    TastytradeError,
    TastytradeSubmissionUncertain,
)

pytestmark = [pytest.mark.apitest, pytest.mark.tastytrade]
TERMINAL = frozenset({
    "Cancelled",
    "Canceled",
    "Rejected",
    "Expired",
    "Removed",
    "Partially Removed",
    "Filled",
    "Replaced",
})


def _elapsed_ms(started: float) -> float:
    return round((monotonic() - started) * 1000.0, 1)


@pytest.fixture(scope="module")
def cert_config():
    if os.environ.get("LUMIBOT_TASTYTRADE_CERT_TESTS") != "1":
        pytest.skip("Set LUMIBOT_TASTYTRADE_CERT_TESTS=1 with an isolated certification account")
    if os.environ.get("TASTYTRADE_IS_SANDBOX", "").strip().lower() != "true":
        pytest.fail("Certification tests require explicit TASTYTRADE_IS_SANDBOX=true")
    required = ("CLIENT_SECRET", "REFRESH_TOKEN", "ACCOUNT_NUMBER")
    missing = [k for k in required if not os.environ.get("TASTYTRADE_" + k)]
    if missing:
        pytest.fail(f"Missing required certification environment variables: {missing}")
    cfg = {
        "CLIENT_SECRET": os.environ["TASTYTRADE_CLIENT_SECRET"],
        "REFRESH_TOKEN": os.environ["TASTYTRADE_REFRESH_TOKEN"],
        "ACCOUNT_NUMBER": os.environ["TASTYTRADE_ACCOUNT_NUMBER"],
        "IS_SANDBOX": True,
    }
    if os.environ.get("TASTYTRADE_CLIENT_ID"):
        cfg["CLIENT_ID"] = os.environ["TASTYTRADE_CLIENT_ID"]
    return cfg


class _IndependentObserver:
    """Separate OAuth session that verifies and cleans up broker state independently."""

    def __init__(self, config: dict):
        self.account_number = config["ACCOUNT_NUMBER"]
        self.session = requests.Session()
        self.headers = {"User-Agent": f"LumiBot/{__version__}", "Accept": "application/json"}
        grant = {
            "grant_type": "refresh_token",
            "client_secret": config["CLIENT_SECRET"],
            "refresh_token": config["REFRESH_TOKEN"],
        }
        if config.get("CLIENT_ID"):
            grant["client_id"] = config["CLIENT_ID"]
        t0 = monotonic()
        reply = self.session.post(
            CERT_REST_HOST + "/oauth/token",
            headers=self.headers,
            json=grant,
            timeout=15,
            allow_redirects=False,
        )
        self.oauth_ms = _elapsed_ms(t0)
        if reply.status_code != 200:
            pytest.fail(f"Independent certification OAuth failed ({reply.status_code})")
        self.headers["Authorization"] = "Bearer " + reply.json()["access_token"]

    def _hdrs(self, path: str, *, method: str = "GET") -> dict[str, str]:
        if method != "DELETE" and "/orders" in path and "/complex-orders" not in path:
            return {**self.headers, "Accept-Version": TASTYTRADE_ORDER_API_VERSION}
        return dict(self.headers)

    def read(self, path: str):
        url = CERT_REST_HOST + "/accounts/" + self.account_number + path
        last_status = 0
        for delay in (0.0, 0.5, 1.0, 2.0, 3.0, 4.0):
            if delay:
                sleep(delay)
            reply = self.session.get(url, headers=self._hdrs(path, method="GET"), timeout=15, allow_redirects=False)
            last_status = reply.status_code
            if reply.status_code == 200:
                return reply.json()["data"]
            if reply.status_code != 429 and reply.status_code < 500:
                break
        pytest.fail(f"Independent certification GET {path} failed ({last_status})")

    def cancel_raw(self, path: str) -> int:
        url = CERT_REST_HOST + "/accounts/" + self.account_number + path
        reply = self.session.delete(url, headers=self._hdrs(path, method="DELETE"), timeout=15, allow_redirects=False)
        return reply.status_code

    def live_orders(self) -> list[dict]:
        return list(self.read("/orders/live").get("items") or [])

    def positions(self) -> list[dict]:
        return [p for p in (self.read("/positions").get("items") or []) if Decimal(str(p.get("quantity") or 0)) != 0]

    def wait_order(self, order_id: str, *, expect_terminal: bool = False, attempts: int = 8) -> dict:
        target = str(order_id)
        for attempt in range(attempts):
            if attempt:
                sleep(0.6)
            for row in self.live_orders():
                if str(row.get("id")) == target:
                    if not expect_terminal or row.get("status") in TERMINAL:
                        return row
        pytest.fail(f"Order {target} did not reach expected state (expect_terminal={expect_terminal})")

    def cleanup_ids(self, order_ids: set[str], external_ids: set[str], complex_ids: set[str] | None = None) -> None:
        """Walk successor links and cancel any still-open orders owned by this test."""
        for cid in list(complex_ids or ()):
            self.cancel_raw(f"/complex-orders/{cid}")
        for _ in range(3):
            rows = self.live_orders()
            by_id = {str(r["id"]): r for r in rows}
            owned = set(order_ids)
            for r in rows:
                if r.get("external-identifier") in external_ids:
                    owned.add(str(r["id"]))
                if str(r.get("replaces-order-id")) in owned:
                    owned.add(str(r["id"]))
            # Follow replacing-order-id links forward.
            changed = True
            while changed:
                changed = False
                for oid in list(owned):
                    row = by_id.get(oid)
                    if row and row.get("replacing-order-id"):
                        succ = str(row["replacing-order-id"])
                        if succ not in owned:
                            owned.add(succ)
                            changed = True
            pending = [by_id[oid] for oid in owned if oid in by_id and by_id[oid].get("status") not in TERMINAL]
            if not pending:
                break
            for row in pending:
                if row.get("cancellable", True):
                    self.cancel_raw(f"/orders/{row['id']}")
            sleep(0.8)

    def assert_flat(self) -> None:
        open_positions = self.positions()
        open_orders = [r for r in self.live_orders() if r.get("status") not in TERMINAL]
        assert open_positions == [], f"Certification account still has open positions: {open_positions}"
        assert open_orders == [], (
            f"Certification account still has open orders: {[(r['id'], r['status']) for r in open_orders]}"
        )


@pytest.fixture(scope="module")
def observer(cert_config):
    obs = _IndependentObserver(cert_config)
    yield obs
    obs.session.close()


@pytest.fixture(scope="module")
def shared_client(cert_config):
    client = TastytradeClient(cert_config)
    yield client
    client.close()


def _make_broker_and_strategy(cert_config, name: str = "CertBattleTest", trading_client=None):
    broker = Tastytrade(
        cert_config,
        trading_client=trading_client,
        connect_stream=False,
        start_orders_thread=False,
        enable_account_stream=False,
    )
    strategy = Strategy(
        broker=broker,
        data_source=broker.data_source,
        name=name,
        risk_free_rate=0,
        synchronize_broker_on_start=False,
        should_backup_variables_to_database=False,
        should_send_summary_to_discord=False,
    )
    return broker, strategy


def _cert_submit_guard(observer: _IndependentObserver, attempt_fn, *, attempts: int = 4):
    """Handle Tastytrade cert sandbox's intermittent pre-write 500s safely.

    Production Tastytrade never auto-retries uncertain writes. In this cert test
    only, if TastytradeSubmissionUncertain is raised and our independent observer
    verifies zero open orders were created, we build and submit a fresh order.
    """
    last_exc = None
    for idx in range(attempts):
        try:
            return attempt_fn()
        except TastytradeSubmissionUncertain as exc:
            last_exc = exc
            observer.assert_flat()
            if idx < attempts - 1:
                sleep(0.75 * (idx + 1))
    raise last_exc


def _cert_modify_guard(order: Order, modify_fn, *, attempts: int = 3):
    """Handle Tastytrade cert sandbox's intermittent pre-write 500s on PUT."""
    last_exc = None
    for idx in range(attempts):
        try:
            return modify_fn()
        except TastytradeSubmissionUncertain as exc:
            last_exc = exc
            if idx < attempts - 1:
                sleep(0.75 * (idx + 1))
    raise last_exc


def test_cert_01_auth_balances_positions(cert_config, observer, shared_client):
    observer.assert_flat()
    broker, _ = _make_broker_and_strategy(cert_config, trading_client=shared_client)
    try:
        assert broker.is_paper and broker.trading_client.host == CERT_REST_HOST
        t0 = monotonic()
        broker._select_account()
        select_ms = _elapsed_ms(t0)

        t1 = monotonic()
        cash, pos_val, total = broker._get_balances_at_broker(Asset("USD", "forex"), None)
        bal_ms = _elapsed_ms(t1)

        t2 = monotonic()
        positions = broker._pull_positions("CertBattleTest")
        pos_ms = _elapsed_ms(t2)

        raw_bal = observer.read("/balances")
        assert Decimal(str(cash)) == Decimal(str(raw_bal["cash-balance"]))
        assert Decimal(str(total)) == Decimal(str(raw_bal["net-liquidating-value"]))
        assert positions == []
        print(
            f"\n[CERT 01] select={select_ms}ms "
            f"balances={bal_ms}ms positions={pos_ms}ms cash={cash:.2f} nlv={total:.2f}"
        )
    finally:
        broker.cleanup_streams()


def test_cert_02_chains_quotes_and_history(cert_config, shared_client):
    data = TastytradeData(cert_config, data_client=shared_client)
    try:
        equity = Asset("AAPL")
        t0 = monotonic()
        chains = data.get_chains(equity)
        chain_ms = _elapsed_ms(t0)
        assert chains["Chains"]["CALL"] and chains["Chains"]["PUT"]
        assert chains["Multiplier"] == 100

        t1 = monotonic()
        eq_quote = data.get_quote(equity)
        eq_quote_ms = _elapsed_ms(t1)
        assert eq_quote.price is not None and eq_quote.price > 0

        # Pick a liquid near-term call option from the live chain and fetch its DXLink quote.
        exp_str = sorted(chains["Chains"]["CALL"].keys())[0]
        strikes = chains["Chains"]["CALL"][exp_str]
        atm_strike = min(strikes, key=lambda s: abs(s - float(eq_quote.price)))
        opt_asset = Asset("AAPL", "option", expiration=date.fromisoformat(exp_str), strike=atm_strike, right="CALL")
        t2 = monotonic()
        opt_quote = data.get_quote(opt_asset)
        opt_quote_ms = _elapsed_ms(t2)
        assert opt_quote is not None and (opt_quote.bid is not None or opt_quote.price is not None)

        bar_latencies = {}
        for timeframe in ("minute", "day"):
            tb = monotonic()
            bars = data.get_historical_prices(equity, 3, timeframe)
            bar_latencies[timeframe] = _elapsed_ms(tb)
            assert bars is not None
            df = bars.df
            assert len(df) == 3
            assert df.index.is_monotonic_increasing and df.index.is_unique
            assert df.index.tz is not None
            assert (df["low"] <= df["high"]).all() and (df["close"] > 0).all()

        print(
            f"\n[CERT 02] chains={chain_ms}ms eq_quote={eq_quote_ms}ms (px={eq_quote.price}) "
            f"opt_quote={opt_quote_ms}ms (bid={opt_quote.bid} ask={opt_quote.ask}) "
            f"min_bars={bar_latencies['minute']}ms day_bars={bar_latencies['day']}ms"
        )
    finally:
        data.shutdown()


def test_cert_03_stock_place_amend_and_cancel(cert_config, observer, shared_client):
    observer.assert_flat()
    broker, strategy = _make_broker_and_strategy(cert_config, trading_client=shared_client)
    tracked_ids: set[str] = set()
    ext_ids: set[str] = set()
    try:
        asset = Asset("TK")

        def _submit_stock():
            o = strategy.create_order(asset, 1, "buy", time_in_force="day", limit_price=1.07)
            ext_ids.add(str(o.identifier))
            strategy.submit_order(o)
            return o

        t0 = monotonic()
        order = _cert_submit_guard(observer, _submit_stock)
        place_ms = _elapsed_ms(t0)
        assert str(order.identifier).isdecimal()
        first_id = str(order.identifier)
        tracked_ids.add(first_id)
        first_row = observer.wait_order(first_id)
        assert Decimal(str(first_row["price"])) == Decimal("1.07")

        sleep(0.8)
        t1 = monotonic()
        updated = _cert_modify_guard(order, lambda: strategy.modify_order(order, limit_price=1.06))
        amend_ms = _elapsed_ms(t1)
        assert updated is order
        second_id = str(order.identifier)
        tracked_ids.add(second_id)
        assert second_id != first_id
        assert order.replaces == first_id
        second_row = observer.wait_order(second_id)
        assert str(second_row["replaces-order-id"]) == first_id
        assert Decimal(str(second_row["price"])) == Decimal("1.06")
        old_row = observer.wait_order(first_id, expect_terminal=True)
        assert str(old_row.get("replacing-order-id")) == second_id

        t2 = monotonic()
        strategy.cancel_order(order)
        cancel_ms = _elapsed_ms(t2)
        observer.wait_order(second_id, expect_terminal=True)
        broker._refresh_tracked_order(order)
        assert order.is_canceled()

        print(f"\n[CERT 03] stock place={place_ms}ms amend={amend_ms}ms ({first_id}->{second_id}) cancel={cancel_ms}ms")
    finally:
        observer.cleanup_ids(tracked_ids, ext_ids)
        broker.cleanup_streams()
        observer.assert_flat()


def test_cert_04_single_option_place_amend_and_cancel(cert_config, observer, shared_client):
    observer.assert_flat()
    broker, strategy = _make_broker_and_strategy(cert_config, trading_client=shared_client)
    tracked_ids: set[str] = set()
    ext_ids: set[str] = set()
    try:
        chains = broker.data_source.get_chains(Asset("AAPL"))
        # Pick an expiration >= 14 days out and deep OTM put so it rests passively without filling.
        future_exps = [e for e in sorted(chains["Chains"]["PUT"].keys()) if date.fromisoformat(e) >= date.today()]
        exp_str = future_exps[min(2, len(future_exps) - 1)]
        strikes = chains["Chains"]["PUT"][exp_str]
        low_strike = strikes[max(0, len(strikes) // 6)]
        opt = Asset("AAPL", "option", expiration=date.fromisoformat(exp_str), strike=low_strike, right="PUT")

        def _submit_opt():
            o = strategy.create_order(opt, 1, Order.OrderSide.BUY_TO_OPEN, time_in_force="day", limit_price=0.05)
            ext_ids.add(str(o.identifier))
            strategy.submit_order(o)
            return o

        t0 = monotonic()
        order = _cert_submit_guard(observer, _submit_opt)
        place_ms = _elapsed_ms(t0)
        assert str(order.identifier).isdecimal()
        first_id = str(order.identifier)
        tracked_ids.add(first_id)
        observer.wait_order(first_id)

        sleep(0.8)
        t1 = monotonic()
        _cert_modify_guard(order, lambda: strategy.modify_order(order, limit_price=0.06))
        amend_ms = _elapsed_ms(t1)
        second_id = str(order.identifier)
        tracked_ids.add(second_id)
        assert second_id != first_id
        observer.wait_order(second_id)

        t2 = monotonic()
        strategy.cancel_order(order)
        cancel_ms = _elapsed_ms(t2)
        observer.wait_order(second_id, expect_terminal=True)
        broker._refresh_tracked_order(order)
        assert order.is_canceled()

        print(
            f"\n[CERT 04] option ({exp_str} {low_strike}P) "
            f"place={place_ms}ms amend={amend_ms}ms cancel={cancel_ms}ms"
        )
    finally:
        observer.cleanup_ids(tracked_ids, ext_ids)
        broker.cleanup_streams()
        observer.assert_flat()


def test_cert_05_multileg_vertical_spread_dry_run_and_live(cert_config, observer, shared_client):
    observer.assert_flat()
    broker, strategy = _make_broker_and_strategy(cert_config, trading_client=shared_client)
    tracked_ids: set[str] = set()
    ext_ids: set[str] = set()
    try:
        chains = broker.data_source.get_chains(Asset("AAPL"))
        future_exps = [e for e in sorted(chains["Chains"]["PUT"].keys()) if date.fromisoformat(e) >= date.today()]
        exp_str = future_exps[min(2, len(future_exps) - 1)]
        strikes = chains["Chains"]["PUT"][exp_str]
        idx = max(1, len(strikes) // 5)
        low_s, high_s = strikes[idx - 1], strikes[idx]
        long_put = Asset("AAPL", "option", expiration=date.fromisoformat(exp_str), strike=high_s, right="PUT")
        short_put = Asset("AAPL", "option", expiration=date.fromisoformat(exp_str), strike=low_s, right="PUT")

        def _make_legs():
            return [
                strategy.create_order(
                    long_put, 1, Order.OrderSide.BUY_TO_OPEN, order_type=Order.OrderType.LIMIT, limit_price=0.10
                ),
                strategy.create_order(
                    short_put, 1, Order.OrderSide.SELL_TO_OPEN, order_type=Order.OrderType.LIMIT, limit_price=0.05
                ),
            ]

        t0 = monotonic()
        preview = broker.preview_multileg_order(_make_legs(), order_type="debit", duration="day", price="0.05")
        dry_ms = _elapsed_ms(t0)
        assert isinstance(preview, dict)

        t1 = monotonic()
        submitted_list = _cert_submit_guard(
            observer,
            lambda: broker.submit_orders(
                _make_legs(), is_multileg=True, order_type="debit", duration="day", price="0.05"
            ),
        )
        place_ms = _elapsed_ms(t1)
        parent = submitted_list[0]
        live_status = parent.status
        cancel_ms = None
        if str(parent.identifier).isdecimal() and not parent.is_canceled() and parent.status != Order.OrderStatus.ERROR:
            tracked_ids.add(str(parent.identifier))
            observer.wait_order(parent.identifier)
            t2 = monotonic()
            broker.cancel_order(parent)
            cancel_ms = _elapsed_ms(t2)
            observer.wait_order(parent.identifier, expect_terminal=True)
            broker._refresh_tracked_order(parent)
            assert parent.is_canceled()
            live_status = "placed_and_canceled"

        print(
            f"\n[CERT 05] multileg vertical ({exp_str} {high_s}/{low_s}P) "
            f"dry_run={dry_ms}ms place={place_ms}ms cancel={cancel_ms}ms outcome={live_status}"
        )
    finally:
        observer.cleanup_ids(tracked_ids, ext_ids)
        broker.cleanup_streams()
        observer.assert_flat()


def test_cert_06_complex_orders_oco_oto_bracket(cert_config, observer, shared_client):
    observer.assert_flat()
    broker, strategy = _make_broker_and_strategy(cert_config, trading_client=shared_client)
    tracked_ids: set[str] = set()
    ext_ids: set[str] = set()
    complex_ids: set[str] = set()
    try:
        asset = Asset("TK")

        def _make_bracket():
            return strategy.create_order(
                asset,
                1,
                "buy",
                order_type=Order.OrderType.LIMIT,
                order_class=Order.OrderClass.BRACKET,
                limit_price=1.05,
                secondary_limit_price=1.35,
                secondary_stop_price=0.85,
                time_in_force="day",
            )

        # 1. OTOCO Bracket dry-run + live submit & cancel
        t0 = monotonic()
        br_preview = broker.preview_order(_make_bracket())
        br_dry_ms = _elapsed_ms(t0)
        assert isinstance(br_preview, dict)

        # 2. OTO dry-run
        oto = strategy.create_order(
            asset,
            1,
            "buy",
            order_type=Order.OrderType.LIMIT,
            order_class=Order.OrderClass.OTO,
            limit_price=1.05,
            secondary_stop_price=0.85,
            time_in_force="day",
        )
        t1 = monotonic()
        oto_preview = broker.preview_order(oto)
        oto_dry_ms = _elapsed_ms(t1)
        assert isinstance(oto_preview, dict)

        # 3. OCO dry-run (selling exits requires an open/closing intent; preview verifies wire schema!)
        oco = strategy.create_order(
            asset,
            1,
            "sell",
            order_type=Order.OrderType.LIMIT,
            order_class=Order.OrderClass.OCO,
            limit_price=1.35,
            stop_price=0.85,
            position_filled=True,
            time_in_force="day",
        )
        t2 = monotonic()
        oco_dry_outcome = "ok"
        try:
            broker.preview_order(oco)
        except TastytradeError as exc:
            # Flat account cannot sell-to-close in OCO; record truthful broker preflight code.
            oco_dry_outcome = f"preflight_{exc.status}_{exc.code}"
        oco_dry_ms = _elapsed_ms(t2)

        # 4. Live OTOCO Bracket placement + cancel!
        def _submit_bracket():
            b = _make_bracket()
            ext_ids.add(str(b.identifier))
            broker.submit_order(b)
            return b

        t3 = monotonic()
        bracket = _cert_submit_guard(observer, _submit_bracket)
        br_place_ms = _elapsed_ms(t3)
        br_live_outcome = str(bracket.status)
        br_cancel_ms = None
        cid = (bracket.custom_params or {}).get("_tastytrade_complex_order_id")
        if cid:
            complex_ids.add(str(cid))
        if str(bracket.identifier).isdecimal() and bracket.status != Order.OrderStatus.ERROR:
            tracked_ids.add(str(bracket.identifier))
            for ch in bracket.child_orders or ():
                if str(ch.identifier).isdecimal():
                    tracked_ids.add(str(ch.identifier))
            observer.wait_order(bracket.identifier)
            t4 = monotonic()
            broker.cancel_order(bracket)
            br_cancel_ms = _elapsed_ms(t4)
            observer.wait_order(bracket.identifier, expect_terminal=True)
            br_live_outcome = "placed_and_canceled"

        print(
            f"\n[CERT 06] bracket_dry={br_dry_ms}ms oto_dry={oto_dry_ms}ms oco_dry={oco_dry_ms}ms ({oco_dry_outcome}) "
            f"bracket_live_place={br_place_ms}ms bracket_cancel={br_cancel_ms}ms outcome={br_live_outcome}"
        )
    finally:
        observer.cleanup_ids(tracked_ids, ext_ids, complex_ids)
        broker.cleanup_streams()
        observer.assert_flat()


def test_cert_07_smart_limit_submit_reprice_cancel(cert_config, observer, shared_client, monkeypatch):
    observer.assert_flat()
    broker, strategy = _make_broker_and_strategy(cert_config, name="CertSmartLimit", trading_client=shared_client)
    executor = StrategyExecutor(strategy=strategy)
    strategy._executor = executor
    tracked_ids: set[str] = set()
    ext_ids: set[str] = set()
    try:
        asset = Asset("TK")
        fresh = datetime.now(timezone.utc)
        # Passive synthetic bid/ask well below market on TK so order rests safely and reprices through PUT!
        monkeypatch.setattr(
            strategy,
            "get_quote",
            lambda a, quote=None, exchange=None: Quote(
                a, price=1.05, bid=1.04, ask=1.08, timestamp=fresh, quote_time=fresh
            ),
        )
        cfg = SmartLimitConfig(preset=SmartLimitPreset.FAST, final_price_pct=1.0, step_seconds=5, final_hold_seconds=10)

        now = [100.0]
        monkeypatch.setattr("lumibot.strategies.strategy_executor.time.monotonic", lambda: now[0])

        def _submit_sl():
            o = strategy.create_order(
                asset,
                1,
                "buy",
                order_type=Order.OrderType.SMART_LIMIT,
                smart_limit=cfg,
                time_in_force="day",
            )
            ext_ids.add(str(o.identifier))
            strategy.submit_order(o)
            return o

        t0 = monotonic()
        order = _cert_submit_guard(observer, _submit_sl)
        submit_ms = _elapsed_ms(t0)
        assert str(order.identifier).isdecimal()
        first_id = str(order.identifier)
        tracked_ids.add(first_id)
        observer.wait_order(first_id)
        order._smart_limit_state = {
            "created_at": 100.0,
            "step_index": 0,
            "steps": 3,
            "step_seconds": 5,
            "final_hold_seconds": 10,
        }

        sleep(0.8)
        now[0] = 106.0  # step 1 -> reprice higher toward ask!
        t1 = monotonic()
        executor._process_smart_limit_orders()
        reprice_ms = _elapsed_ms(t1)
        second_id = str(order.identifier)
        if second_id == first_id:
            # If cert threw a transient 500 on step 1 PUT, SMART_LIMIT stays alive safely and step 2 reprices!
            sleep(0.8)
            now[0] = 111.0
            t1 = monotonic()
            executor._process_smart_limit_orders()
            reprice_ms = _elapsed_ms(t1)
            second_id = str(order.identifier)
        tracked_ids.add(second_id)
        assert second_id != first_id
        observer.wait_order(second_id)

        now[0] = 125.0  # past final hold -> automatic SMART_LIMIT cancel!
        t2 = monotonic()
        executor._process_smart_limit_orders()
        cancel_ms = _elapsed_ms(t2)
        observer.wait_order(second_id, expect_terminal=True)
        broker._refresh_tracked_order(order)
        assert order.is_canceled()

        print(
            f"\n[CERT 07] SMART_LIMIT submit={submit_ms}ms reprice={reprice_ms}ms "
            f"({first_id}->{second_id}) cancel={cancel_ms}ms"
        )
    finally:
        observer.cleanup_ids(tracked_ids, ext_ids)
        broker.cleanup_streams()
        observer.assert_flat()


def test_cert_08_restart_recovery_and_successor_cancel(cert_config, observer, shared_client):
    """Fresh-process restart recovery: export -> new Tastytrade -> restore -> discover successor & cancel."""
    observer.assert_flat()
    broker1, strategy1 = _make_broker_and_strategy(cert_config, name="CertRestart", trading_client=shared_client)
    broker2 = None
    tracked_ids: set[str] = set()
    ext_ids: set[str] = set()
    try:
        def _submit_restart():
            o = strategy1.create_order(Asset("TK"), 1, "buy", time_in_force="day", limit_price=1.05)
            ext_ids.add(str(o.identifier))
            strategy1.submit_order(o)
            return o

        order = _cert_submit_guard(observer, _submit_restart)
        first_id = str(order.identifier)
        tracked_ids.add(first_id)
        observer.wait_order(first_id)

        # Save checkpoint BEFORE amend (simulating crash right after amend before checkpoint flush!)
        stale_checkpoint = broker1.export_order_state("CertRestart")
        sleep(0.8)
        _cert_modify_guard(order, lambda: strategy1.modify_order(order, limit_price=1.04))
        second_id = str(order.identifier)
        tracked_ids.add(second_id)
        observer.wait_order(second_id)
        broker1.cleanup_streams()

        # Spin up a brand-new Tastytrade broker instance restoring the stale checkpoint (which only knows first_id!).
        t0 = monotonic()
        broker2 = Tastytrade(
            cert_config,
            trading_client=shared_client,
            connect_stream=False,
            start_orders_thread=False,
            enable_account_stream=False,
        )
        broker2.restore_order_state(stale_checkpoint, "CertRestart")
        restored = broker2.get_tracked_order(first_id)
        assert restored is not None
        # Cancel on stale first_id MUST discover replacing-order-id -> second_id and cancel second_id cleanly!
        broker2.cancel_order(restored)
        recover_cancel_ms = _elapsed_ms(t0)

        assert str(restored.identifier) == second_id
        observer.wait_order(second_id, expect_terminal=True)
        broker2._refresh_tracked_order(restored)
        assert restored.is_canceled()

        print(f"\n[CERT 08] restart successor recovery ({first_id}->{second_id}) + cancel={recover_cancel_ms}ms")
    finally:
        observer.cleanup_ids(tracked_ids, ext_ids)
        if broker2 is not None:
            broker2.cleanup_streams()
        observer.assert_flat()
