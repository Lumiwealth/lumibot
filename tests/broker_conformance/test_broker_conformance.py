"""Parametrized cross-broker conformance tests covering the 9 core LumiBot broker invariants.

Every broker registered in ``tests/broker_conformance/adapters/__init__.py`` is
verified against the exact same offline contract:

1. ``order_capabilities()`` / ``ORDER_SUPPORT`` declaration consistency.
2. Account balances & positions normalization (finite values, proper short sign).
3. Order submission lifecycle (simple types + compound/multileg where supported).
4. Order cancel & modify/replace handling (terminal idempotency + replacement ID tracking).
5. Partial fill & incremental fill accounting without double-counting.
6. Uncertain write / timeout / retry safety (no silent duplicate submission).
7. Foreign-order / multi-bot isolation (callbacks and sync safety).
8. Auth / session error classification & token refresh boundary.
9. Backtest isolation invariant (zero broker transport calls when backtesting).
"""

from __future__ import annotations

import json
import math
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from lumibot.backtesting.backtesting_broker import BacktestingBroker
from lumibot.brokers.broker import (
    ORDER_NATIVE,
    ORDER_SIMULATED,
    ORDER_UNSUPPORTED,
    LumibotBrokerAPIError,
    OrderSubmissionUncertain,
)
from lumibot.entities import Asset, Order, Position
from tests.broker_conformance.expectations import ALPACA, EXPECTED, WEBULL, check_capabilities
from tests.broker_conformance.contract import (
    BrokerConformanceAdapter,
    ConformanceContext,
    drain_broker_stream,
)

# ---------------------------------------------------------------------------
# Invariant 1: order_capabilities() & declaration consistency
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("execution_mode", ["strategy", "single_trade"])
def test_01_order_capabilities_declaration_is_pure_explicit_and_consistent(
    broker_adapter: BrokerConformanceAdapter,
    execution_mode: str,
):
    broker_cls = broker_adapter.broker_cls
    assert broker_cls.ORDER_SUPPORT is not None, (
        f"{broker_cls.__name__} must declare ORDER_SUPPORT so order_capabilities() never leaks 'unknown'"
    )

    caps = broker_cls.order_capabilities(execution_mode=execution_mode)
    check_capabilities(caps, EXPECTED[broker_adapter.name], execution_mode)
    if broker_adapter.name == "alpaca":
        assert set(caps["byAsset"]) == set(ALPACA)
        for asset, expected in ALPACA.items():
            check_capabilities(caps["byAsset"][asset], expected, execution_mode)
    if broker_adapter.name == "webull":
        assert set(caps["byAsset"]) == set(WEBULL)
        for asset, expected in WEBULL.items():
            check_capabilities(caps["byAsset"][asset], expected, execution_mode)
    # Must serialize cleanly without instantiating the broker or touching network.
    assert json.loads(json.dumps(caps)) == caps
    assert caps["broker"] == broker_cls.__name__
    assert caps["executionMode"] == execution_mode
    assert isinstance(caps["atomicMultileg"], bool)
    assert len(caps["orderTypes"]) >= 1

    for feature, info in caps["features"].items():
        assert info["status"] in {ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED}, (
            f"{broker_cls.__name__}.{feature} must not be {info['status']!r}"
        )
        if execution_mode == "single_trade" and info["status"] == ORDER_SIMULATED:
            assert info["supportedInMode"] is False
            assert feature not in caps["orderTypes"]
            assert feature not in caps["orderClasses"]
        if info["status"] == ORDER_UNSUPPORTED:
            assert info["supportedInMode"] is False
            assert feature not in caps["orderTypes"]
            assert feature not in caps["orderClasses"]
            assert info.get("reason"), f"{broker_cls.__name__}.{feature} unsupported entry must explain why"


def test_01_unsupported_order_is_refused_without_sending_wire_request(
    broker_ctx: ConformanceContext,
):
    unsupported = broker_ctx.adapter.make_unsupported_order()
    if unsupported is None:
        pytest.skip(f"{broker_ctx.adapter.name} declares no unsupported test order")

    before_calls = broker_ctx.adapter.count_submission_calls(broker_ctx)
    raised = False
    result = None
    try:
        result = broker_ctx.broker.submit_order(unsupported)
    except (ValueError, LumibotBrokerAPIError, NotImplementedError):
        raised = True

    after_calls = broker_ctx.adapter.count_submission_calls(broker_ctx)
    assert after_calls == before_calls, (
        f"{broker_ctx.adapter.name} sent a wire order despite unsupported order shape"
    )
    if not raised:
        assert result is not None
        assert str(result.status).lower() in {"error", "rejected"}
        err = str(getattr(result, "error_message", None) or getattr(result, "_error", "") or "")
        assert err, f"{broker_ctx.adapter.name} refused order without setting an error message"


# ---------------------------------------------------------------------------
# Invariant 2: Account balances & positions normalization
# ---------------------------------------------------------------------------


def test_02_balances_normalization_returns_finite_numeric_tuple(
    broker_ctx: ConformanceContext,
):
    broker_ctx.adapter.seed_balances_and_positions(
        broker_ctx,
        cash=15000.50,
        long_qty=10,
        short_qty=4 if broker_ctx.adapter.supports_short_positions else None,
    )
    result = broker_ctx.broker._get_balances_at_broker(broker_ctx.adapter.quote_asset, None)
    assert isinstance(result, tuple) and len(result) == 3
    cash, positions_value, portfolio_value = result
    for label, value in (
        ("cash", cash),
        ("positions_value", positions_value),
        ("portfolio_value", portfolio_value),
    ):
        assert isinstance(value, (int, float, Decimal)), f"{label} must be numeric, got {type(value)}"
        numeric = float(value)
        assert math.isfinite(numeric), f"{label} must be finite, got {value!r}"
    assert float(cash) == pytest.approx(15000.50, rel=1e-4)


def test_02_positions_normalization_and_short_sign(
    broker_ctx: ConformanceContext,
):
    short_qty = 4 if broker_ctx.adapter.supports_short_positions else None
    broker_ctx.adapter.seed_balances_and_positions(
        broker_ctx,
        cash=15000.50,
        long_qty=10,
        short_qty=short_qty,
    )
    positions = broker_ctx.broker._pull_positions(broker_ctx.strategy_name)
    assert len(positions) >= 1
    for pos in positions:
        assert isinstance(pos, Position)
        assert isinstance(pos.asset, Asset)
        assert pos.asset.symbol
        qty = float(pos.quantity)
        assert math.isfinite(qty) and qty != 0.0

    longs = [p for p in positions if float(p.quantity) > 0]
    assert len(longs) == 1
    assert float(longs[0].quantity) == pytest.approx(10.0)

    if broker_ctx.adapter.supports_short_positions:
        shorts = [p for p in positions if float(p.quantity) < 0]
        assert len(shorts) == 1, f"{broker_ctx.adapter.name} must represent short positions with negative quantity"
        assert float(shorts[0].quantity) == pytest.approx(-4.0)


# ---------------------------------------------------------------------------
# Invariant 3: Order submission lifecycle (simple + compound + multileg)
# ---------------------------------------------------------------------------


def test_03_submit_supported_simple_order_types(broker_ctx: ConformanceContext):
    caps = broker_ctx.adapter.broker_cls.order_capabilities(execution_mode="single_trade")
    type_specs = {
        "market": {},
        "trailing_stop": {"trail_price": 1.0},
        "limit": {"limit_price": 100.50},
        "stop": {"stop_price": 95.50},
        "stop_limit": {"stop_price": 95.50, "stop_limit_price": 95.00},
    }
    tested = 0
    for order_type, price_kwargs in type_specs.items():
        if order_type not in EXPECTED[broker_ctx.adapter.name][0]:
            continue
        order = broker_ctx.adapter.make_order(order_type, side="buy", quantity=2, **price_kwargs)
        before = broker_ctx.adapter.count_submission_calls(broker_ctx)
        submitted = broker_ctx.broker.submit_order(order)
        drain_broker_stream(broker_ctx.broker)
        after = broker_ctx.adapter.count_submission_calls(broker_ctx)

        assert after == before + 1, f"{broker_ctx.adapter.name} did not send {order_type} order to wire"
        assert submitted is not None
        assert submitted.identifier not in (None, ""), f"{broker_ctx.adapter.name} missing identifier on {order_type}"
        assert str(submitted.status).lower() not in {"error", "rejected", "unknown"}
        tracked = broker_ctx.broker.get_tracked_order(submitted.identifier)
        assert tracked is not None, (
            f"{broker_ctx.adapter.name} did not track submitted {order_type} order id={submitted.identifier!r}"
        )
        tested += 1

    assert tested == len(EXPECTED[broker_ctx.adapter.name][0])


def test_03_submit_supported_compound_and_multileg_orders(broker_ctx: ConformanceContext):
    caps = broker_ctx.adapter.broker_cls.order_capabilities(execution_mode="single_trade")
    tested_any = False

    if "bracket" in caps["orderClasses"]:
        bracket = broker_ctx.adapter.make_order(
            Order.OrderType.LIMIT,
            side="buy",
            quantity=1,
            order_class=Order.OrderClass.BRACKET,
            limit_price=100.0,
            secondary_limit_price=110.0,
            secondary_stop_price=95.0,
        )
        before = broker_ctx.adapter.count_submission_calls(broker_ctx)
        result = broker_ctx.broker.submit_order(bracket)
        drain_broker_stream(broker_ctx.broker)
        assert broker_ctx.adapter.count_submission_calls(broker_ctx) == before + 1
        assert result is not None and result.identifier not in (None, "")
        assert str(result.status).lower() not in {"error", "rejected"}
        tested_any = True

    if "oto" in EXPECTED[broker_ctx.adapter.name][1]:
        oto = broker_ctx.adapter.make_order(
            Order.OrderType.LIMIT, side="buy", quantity=1, order_class=Order.OrderClass.OTO,
            limit_price=100.0, secondary_stop_price=95.0,
        )
        before = broker_ctx.adapter.count_submission_calls(broker_ctx)
        result = broker_ctx.broker.submit_order(oto)
        drain_broker_stream(broker_ctx.broker)
        assert broker_ctx.adapter.count_submission_calls(broker_ctx) == before + 1
        assert result is not None and result.identifier and len(result.child_orders) == 1
        assert str(result.status).lower() not in {"error", "rejected"}
        tested_any = True

    if "oco" in caps["orderClasses"]:
        oco = broker_ctx.adapter.make_order(
            Order.OrderType.LIMIT,
            side="sell",
            quantity=1,
            order_class=Order.OrderClass.OCO,
            limit_price=110.0,
            stop_price=95.0,
        )
        before = broker_ctx.adapter.count_submission_calls(broker_ctx)
        result = broker_ctx.broker.submit_order(oco)
        drain_broker_stream(broker_ctx.broker)
        assert broker_ctx.adapter.count_submission_calls(broker_ctx) == before + 1
        assert result is not None and result.identifier not in (None, "")
        assert str(result.status).lower() not in {"error", "rejected"}
        tested_any = True

    if caps["atomicMultileg"]:
        ml = broker_ctx.adapter.make_multileg_orders()
        assert ml is not None, f"{broker_ctx.adapter.name} declares atomicMultileg=True but adapter provided no fixture"
        legs, ml_kwargs = ml
        before = broker_ctx.adapter.count_submission_calls(broker_ctx)
        result = broker_ctx.broker.submit_orders(legs, **ml_kwargs)
        drain_broker_stream(broker_ctx.broker)
        assert broker_ctx.adapter.count_submission_calls(broker_ctx) == before + 1
        parent = result[0] if isinstance(result, list) else result
        assert parent is not None and parent.identifier not in (None, "")
        assert str(parent.status).lower() not in {"error", "rejected"}
        tested_any = True

    if not tested_any:
        assert caps["orderClasses"] == ["simple"] and not caps["atomicMultileg"]


# ---------------------------------------------------------------------------
# Invariant 4: Cancel & replace/amend handling
# ---------------------------------------------------------------------------


def test_04_cancel_order_contacts_broker_and_handles_already_terminal(
    broker_ctx: ConformanceContext,
):
    limit_order = broker_ctx.adapter.make_order(Order.OrderType.LIMIT, side="buy", quantity=2, limit_price=99.50)
    submitted = broker_ctx.broker.submit_order(limit_order)
    drain_broker_stream(broker_ctx.broker)

    # Normal cancel contacts broker once.
    before_cancel = broker_ctx.adapter.count_cancel_calls(broker_ctx)
    broker_ctx.broker.cancel_order(submitted)
    drain_broker_stream(broker_ctx.broker)
    assert broker_ctx.adapter.count_cancel_calls(broker_ctx) == before_cancel + 1

    # Canceling a second order whose local status looks CANCELLING/CANCELED must STILL
    # contact the broker (never silently no-op on local status).
    second = broker_ctx.adapter.make_order(Order.OrderType.LIMIT, side="buy", quantity=2, limit_price=98.50)
    submitted_second = broker_ctx.broker.submit_order(second)
    drain_broker_stream(broker_ctx.broker)
    submitted_second.status = Order.OrderStatus.CANCELLING
    broker_ctx.adapter.setup_already_terminal_cancel(broker_ctx, submitted_second, terminal_status="canceled")
    before_second = broker_ctx.adapter.count_cancel_calls(broker_ctx)
    try:
        broker_ctx.broker.cancel_order(submitted_second)
    except LumibotBrokerAPIError:
        # Brokers that surface HTTP 400 on already-terminal cancels (e.g. Schwab) are still valid,
        # provided they actually sent the cancel request to the broker.
        pass
    drain_broker_stream(broker_ctx.broker)
    assert broker_ctx.adapter.count_cancel_calls(broker_ctx) == before_second + 1


def test_04_modify_order_and_replacement_id_tracking(broker_ctx: ConformanceContext):
    is_prediction = broker_ctx.adapter.primary_asset().asset_type == Asset.AssetType.PREDICTION_CONTRACT
    init_price = 0.45 if is_prediction else 100.0
    updated_price = 0.48 if is_prediction else 101.25
    limit_order = broker_ctx.adapter.make_order(Order.OrderType.LIMIT, side="buy", quantity=2, limit_price=init_price)
    submitted = broker_ctx.broker.submit_order(limit_order)
    drain_broker_stream(broker_ctx.broker)
    original_id = submitted.identifier

    if not broker_ctx.adapter.supports_modify:
        try:
            res = broker_ctx.broker.modify_order(submitted, limit_price=updated_price)
        except NotImplementedError:
            return
        assert res is None
        assert submitted.identifier == original_id
        return

    new_id = "00000000-0000-0000-0000-000000099999" if broker_ctx.adapter.name == "alpaca" else "replaced-order-id-1"
    broker_ctx.adapter.setup_replace_response(
        broker_ctx,
        submitted,
        new_limit_price=updated_price,
        new_identifier=new_id,
    )
    before_mod = broker_ctx.adapter.count_modify_calls(broker_ctx)
    broker_ctx.broker.modify_order(submitted, limit_price=updated_price)
    drain_broker_stream(broker_ctx.broker)
    assert broker_ctx.adapter.count_modify_calls(broker_ctx) == before_mod + 1

    if broker_ctx.adapter.supports_new_id_replace:
        assert str(submitted.identifier) == str(new_id), (
            f"{broker_ctx.adapter.name} must update order.identifier when broker issues a replacement ID"
        )
        assert broker_ctx.broker.get_tracked_order(submitted.identifier) is not None


# ---------------------------------------------------------------------------
# Invariant 5: Partial fill & incremental fill accounting
# ---------------------------------------------------------------------------


def test_05_partial_and_full_fill_reconciliation_no_double_counting(
    broker_ctx: ConformanceContext,
):
    is_prediction = broker_ctx.adapter.primary_asset().asset_type == Asset.AssetType.PREDICTION_CONTRACT
    first_price = 0.40 if is_prediction else 100.0
    final_avg = 0.43 if is_prediction else 103.0
    expected_second_delta_price = 0.45 if is_prediction else 105.0
    limit_price = 0.50 if is_prediction else 110.0

    order = broker_ctx.adapter.make_order(
        Order.OrderType.LIMIT,
        side="buy",
        quantity=10,
        limit_price=limit_price,
    )
    submitted = broker_ctx.broker.submit_order(order)
    drain_broker_stream(broker_ctx.broker)
    broker_ctx.recorder.drain_events()

    # Observe partial fill of 4 TWICE — duplicate poll must NOT double-count!
    broker_ctx.adapter.observe_fill_update(
        broker_ctx, submitted, status="partial_fill", cumulative_qty=4, avg_fill_price=first_price
    )
    broker_ctx.adapter.observe_fill_update(
        broker_ctx, submitted, status="partial_fill", cumulative_qty=4, avg_fill_price=first_price
    )
    assert len(submitted.transactions) == 1
    assert sum(float(t.quantity) for t in submitted.transactions) == pytest.approx(4.0)
    assert float(submitted.transactions[0].price) == pytest.approx(first_price, rel=1e-4)

    # Advance to full fill of 10 (remaining 6 @ expected_second_delta_price -> avg final_avg) TWICE!
    broker_ctx.adapter.observe_fill_update(
        broker_ctx, submitted, status="fill", cumulative_qty=10, avg_fill_price=final_avg
    )
    broker_ctx.adapter.observe_fill_update(
        broker_ctx, submitted, status="fill", cumulative_qty=10, avg_fill_price=final_avg
    )
    assert submitted.is_filled()
    assert len(submitted.transactions) == 2
    assert sum(float(t.quantity) for t in submitted.transactions) == pytest.approx(10.0)
    assert float(submitted.transactions[1].quantity) == pytest.approx(6.0)
    assert float(submitted.transactions[1].price) == pytest.approx(expected_second_delta_price, rel=1e-3)


# ---------------------------------------------------------------------------
# Invariant 6: Uncertain write / timeout / retry safety
# ---------------------------------------------------------------------------


def test_06_ambiguous_timeout_on_submit_never_duplicates_order(
    broker_ctx: ConformanceContext,
):
    order = broker_ctx.adapter.make_order(Order.OrderType.LIMIT, side="buy", quantity=1, limit_price=99.0)
    broker_ctx.adapter.inject_ambiguous_submit_timeout(broker_ctx)
    before = broker_ctx.adapter.count_submission_calls(broker_ctx)

    raised: Exception | None = None
    result = None
    try:
        result = broker_ctx.broker.submit_order(order)
    except (TimeoutError, OrderSubmissionUncertain, LumibotBrokerAPIError) as exc:
        raised = exc

    after = broker_ctx.adapter.count_submission_calls(broker_ctx)
    assert after == before + 1, (
        f"{broker_ctx.adapter.name} retried an uncertain submit ({after - before} wire attempts); "
        "ambiguous writes must NEVER silently resubmit"
    )
    if raised is None:
        # Adapters that swallow a submit timeout must never pretend success with a fabricated ID:
        # they must either return None (recording unresolved submit for reconciliation) or an
        # errored/unknown Order whose uncertainty is explicitly recorded.
        if result is None:
            assert getattr(broker_ctx.broker, "_unresolved_submit_until", 0.0) > 0.0, (
                f"{broker_ctx.adapter.name} returned None on submit timeout without recording unresolved submit"
            )
        else:
            status_lower = str(result.status).lower()
            outcome = getattr(result, "submission_outcome", None)
            is_uncertain_state = (
                status_lower == "unknown"
                or (isinstance(outcome, dict) and outcome.get("broker_state_certainty") == "unknown")
            )
            assert (
                status_lower in {"error", "rejected"}
                or isinstance(getattr(result, "_error", None), Exception)
                or (
                    is_uncertain_state
                    and bool(getattr(result, "error_message", None) or getattr(result, "error", None))
                )
            )
    else:
        assert isinstance(raised, (TimeoutError, OrderSubmissionUncertain, LumibotBrokerAPIError))


# ---------------------------------------------------------------------------
# Invariant 7: Foreign-order / multi-bot isolation
# ---------------------------------------------------------------------------


def test_07_foreign_order_cannot_leak_strategy_callbacks_or_crash_sync(
    broker_ctx: ConformanceContext,
):
    own = broker_ctx.adapter.make_order(Order.OrderType.LIMIT, side="buy", quantity=1, limit_price=99.0)
    submitted_own = broker_ctx.broker.submit_order(own)
    drain_broker_stream(broker_ctx.broker)
    broker_ctx.recorder.drain_events()

    foreign = broker_ctx.adapter.inject_foreign_order_observation(
        broker_ctx,
        foreign_id="foreign-bot-order-999",
        foreign_strategy="other-bot-strategy",
    )

    # 1. Direct broker callback defense-in-depth must drop foreign fills/cancels.
    broker_ctx.broker._on_filled_order(None, foreign, 100.0, 5, 1)
    broker_ctx.broker._on_partially_filled_order(None, foreign, 100.0, 2, 1)
    broker_ctx.broker._on_canceled_order(foreign)
    leaked = [
        (ev, payload)
        for ev, payload in broker_ctx.recorder.drain_events()
        if str(getattr(payload.get("order"), "identifier", "")) == str(foreign.identifier)
    ]
    assert leaked == [], f"{broker_ctx.adapter.name} leaked foreign order callbacks: {leaked}"

    # 2. Broad order sync must not crash and must preserve our own tracked order.
    broker_ctx.broker.sync_orders(broker_ctx.strategy_name)
    drain_broker_stream(broker_ctx.broker)
    assert broker_ctx.broker.get_tracked_order(submitted_own.identifier) is not None


# ---------------------------------------------------------------------------
# Invariant 8: Auth / session error classification & token refresh boundary
# ---------------------------------------------------------------------------


def test_08_invalid_credentials_fail_loudly_never_mock_balances(
    broker_adapter: BrokerConformanceAdapter,
    monkeypatch,
):
    broker_adapter.assert_invalid_auth_fails_loudly(monkeypatch)


# ---------------------------------------------------------------------------
# Invariant 9: Backtest isolation invariant
# ---------------------------------------------------------------------------


def test_09_backtest_mode_never_leaks_live_broker_transport_calls(
    broker_ctx: ConformanceContext,
):
    # (a) When a broker instance is flagged IS_BACKTESTING_BROKER=True, base Broker
    # live sync/refresh gates must perform zero transport calls.
    broker_ctx.broker.IS_BACKTESTING_BROKER = True
    before = broker_ctx.adapter.count_total_transport_calls(broker_ctx)
    broker_ctx.broker.sync_orders(broker_ctx.strategy_name)
    broker_ctx.broker.refresh_orders(broker_ctx.strategy_name)
    broker_ctx.broker.refresh_positions(broker_ctx.strategy_name)
    after = broker_ctx.adapter.count_total_transport_calls(broker_ctx)
    assert after == before, (
        f"{broker_ctx.adapter.name} leaked {after - before} wire call(s) while IS_BACKTESTING_BROKER=True"
    )

    # (b) Real BacktestingBroker always isolates execution from live broker transports.
    mock_ds = MagicMock()
    mock_ds.SOURCE = "PANDAS"
    mock_ds.is_backtesting_mode = True
    bt_broker = BacktestingBroker(data_source=mock_ds)
    assert bt_broker.IS_BACKTESTING_BROKER is True
    assert bt_broker.is_backtesting_broker() is True
    assert broker_ctx.adapter.count_total_transport_calls(broker_ctx) == before


def test_adapter_inventory_matches_independent_expectations():
    from tests.broker_conformance.adapters import REGISTERED_ADAPTERS

    assert sorted(a.name for a in REGISTERED_ADAPTERS) == sorted(EXPECTED)


def test_ccxt_archetype_specific_invariants(monkeypatch):
    """Verify archetype-specific CCXT invariants (demo trading, fetchClosedOrders fallback, restricted side)."""
    from tests.broker_conformance.adapters import REGISTERED_ADAPTERS

    by_name = {a.name: a for a in REGISTERED_ADAPTERS}

    # 1. BinanceUSDM sandbox archetype activates enable_demo_trading(True) instead of deprecated sandbox mode
    demo_ctx = by_name["ccxt_demo_usdm"].create_context(monkeypatch)
    try:
        assert demo_ctx.broker.api.options.get("enableDemoTrading") is True
        assert not getattr(demo_ctx.broker.api, "isSandboxModeEnabled", False)
    finally:
        by_name["ccxt_demo_usdm"].cleanup(demo_ctx)

    # 2. Restricted-side archetype rejects invalid side cleanly without fabricating an order ID
    restricted_ctx = by_name["ccxt_restricted_side"].create_context(monkeypatch)
    try:
        bad_side_order = by_name["ccxt_restricted_side"].make_order(
            Order.OrderType.LIMIT, side="sell_short", quantity=1, limit_price=100.0
        )
        res = restricted_ctx.broker.submit_order(bad_side_order)
        assert str(res.status).lower() in {"error", "rejected"}
    finally:
        by_name["ccxt_restricted_side"].cleanup(restricted_ctx)

    # 3. No-fetchClosedOrders archetype falls back cleanly to fetchOrders when reading recent closed orders
    fallback_ctx = by_name["ccxt_no_closed_fallback"].create_context(monkeypatch)
    try:
        fallback_ctx.transport.orders["closed-fb-1"] = {
            "id": "closed-fb-1",
            "symbol": "BTC/USDT",
            "type": "limit",
            "side": "buy",
            "amount": 1.0,
            "filled": 1.0,
            "remaining": 0.0,
            "price": 100.0,
            "average": 100.0,
            "cost": 100.0,
            "status": "closed",
            "timestamp": 1763600000000,
            "info": {},
        }
        fallback_ctx.broker.set_order_read_markets(["BTC/USDT"])
        fallback_ctx.broker.set_closed_order_read_window(7)
        pulled = fallback_ctx.broker._pull_all_orders(fallback_ctx.strategy_name, None)
        assert [o.identifier for o in pulled] == ["closed-fb-1"]
        assert pulled[0].status == "fill"
    finally:
        by_name["ccxt_no_closed_fallback"].cleanup(fallback_ctx)


def test_shared_strategy_replay_has_fills_and_no_broker_io():
    """Exercise the actual strategy loop with the transport guard still armed."""
    import pandas as pd
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Data
    from lumibot.strategies import Strategy

    asset, usd = Asset("TEST"), Asset("USD", "forex")
    times = pd.date_range("2026-01-06 10:00", periods=12, freq="min", tz="America/New_York")
    bars = pd.DataFrame(dict(open=10., low=9., high=11., close=10., volume=100), index=times)

    class RoundTrip(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.legs = []

        def on_trading_iteration(self):
            if not self.legs or (len(self.legs) == 1 and self.legs[0].is_filled()):
                order = self.create_order(asset, 1, "buy" if not self.legs else "sell", quote=usd)
                self.submit_order(order)
                self.legs.append(order)

    _, strategy = RoundTrip.run_backtest(
        PandasDataBacktesting, times[1].to_pydatetime(), times[-1].to_pydatetime(),
        pandas_data={(asset, usd): Data(asset, bars, timestep="minute", quote=usd)},
        budget=1000, benchmark_asset=None, risk_free_rate=0, analyze_backtest=False,
        save_stats_file=False, save_tearsheet=False, show_plot=False, show_progress_bar=False,
        show_tearsheet=False,
    )
    assert isinstance(strategy.broker, BacktestingBroker)
    assert len(strategy.legs) == 2
    assert all(o.is_filled() and o.avg_fill_price == 10 for o in strategy.legs)
    assert strategy.get_cash() == 1000
