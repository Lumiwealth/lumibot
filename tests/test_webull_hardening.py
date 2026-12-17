"""Webull order lifecycle, SMART_LIMIT and option market data regressions."""
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lumibot.brokers import Webull
from lumibot.data_sources import WebullData
from lumibot.entities import Asset, Chains, Order, Quote, SmartLimitConfig, SmartLimitPreset
from lumibot.strategies import Strategy
from lumibot.tools.webull_helpers import WebullAPIError


def _reply(data, status_code=200):
    return SimpleNamespace(status_code=status_code, json=lambda: data, raise_for_status=lambda: None)


def _detail(client_id, **updates):
    return {
        "combo_type": "NORMAL",
        "client_order_id": client_id,
        "orders": [
            {
                "client_order_id": client_id,
                "order_id": "broker-order-1",
                "symbol": "SPY",
                "instrument_type": "EQUITY",
                "side": "BUY",
                "total_quantity": "1",
                "order_type": "LIMIT",
                "time_in_force": "DAY",
                "status": "WORKING",
                "limit_price": "721.10",
                "filled_quantity": "0",
                **updates,
            }
        ],
    }


def _http_error(status_code, error_code=None):
    class FakeWebullSdkError(RuntimeError):
        def get_http_status(self):
            return status_code

        def get_error_code(self):
            return error_code

    return FakeWebullSdkError(f"HTTP {status_code} {error_code}")


@pytest.fixture
def venue():
    client = Mock()
    client.account_v2.get_account_list.return_value = _reply([{"account_id": "sandbox-test"}])
    client.order_v3.place_order.side_effect = lambda account, rows, **kwargs: _reply(
        {"client_order_id": rows[0]["client_order_id"], "order_id": "broker-order-1"}
    )
    client.order_v3.cancel_order.return_value = _reply({})
    return client


@pytest.fixture
def broker(venue):
    return Webull(
        {"ACCOUNT_ID": "sandbox-test"},
        trading_client=venue,
        connect_stream=False,
        start_orders_thread=False,
    )


# ---------------------------------------------------------------------------
# 1. Webull.cancel_order() HTTP 417/400/409 terminal reconciliation
# ---------------------------------------------------------------------------


def test_cancel_order_reconciles_fill_on_webull_417_cannot_cancel(broker, venue):
    placed = broker.submit_order(
        Order("strat", Asset("SPY"), 1, "buy", limit_price=721.10, order_type="limit", time_in_force="day")
    )
    venue.order_v3.cancel_order.side_effect = _http_error(417, "OPENAPI_ORDER_CAN_NOT_BE_CANCEL")
    venue.order_v3.get_order_detail.return_value = _reply(
        _detail(placed.identifier, status="FILLED", filled_quantity="1", filled_price="721.13")
    )

    result = broker.cancel_order(placed)

    assert result is None
    assert placed.is_filled()
    assert placed.status == Order.OrderStatus.FILLED
    assert float(placed.avg_fill_price) == pytest.approx(721.13)
    assert len(placed.transactions) == 1
    assert Decimal(str(placed.transactions[0].quantity)) == Decimal("1")


@pytest.mark.parametrize(
    "wire_status,expected_status",
    [
        ("CANCELLED", Order.OrderStatus.CANCELED),
        ("EXPIRED", Order.OrderStatus.EXPIRED),
        ("REJECTED", Order.OrderStatus.ERROR),
    ],
)
def test_cancel_order_reconciles_terminal_states_on_417(broker, venue, wire_status, expected_status):
    placed = broker.submit_order(
        Order("strat", Asset("SPY"), 1, "buy", limit_price=700.00, order_type="limit", time_in_force="day")
    )
    venue.order_v3.cancel_order.side_effect = _http_error(417, "OPENAPI_ORDER_CAN_NOT_BE_CANCEL")
    venue.order_v3.get_order_detail.return_value = _reply(_detail(placed.identifier, status=wire_status))

    assert broker.cancel_order(placed) is None
    assert placed.status == expected_status


def test_cancel_order_reraises_417_when_order_is_still_working(broker, venue):
    placed = broker.submit_order(
        Order("strat", Asset("SPY"), 1, "buy", limit_price=700.00, order_type="limit", time_in_force="day")
    )
    venue.order_v3.cancel_order.side_effect = _http_error(417, "OPENAPI_ORDER_CAN_NOT_BE_CANCEL")
    venue.order_v3.get_order_detail.return_value = _reply(_detail(placed.identifier, status="WORKING"))

    with pytest.raises(WebullAPIError, match="417"):
        broker.cancel_order(placed)
    assert placed.is_active()


def test_cancel_order_uses_client_identifier_for_long_id(broker, venue):
    long_id = "custom-order-identifier-longer-than-thirty-two-bytes-123456"
    o = Order("strat", Asset("SPY"), 1, "buy", limit_price=700.00, order_type="limit", identifier=long_id)
    broker.cancel_order(o)
    called_account, called_id = venue.order_v3.cancel_order.call_args.args
    assert called_account == "sandbox-test"
    assert len(called_id) <= 32
    assert called_id != long_id


# ---------------------------------------------------------------------------
# 2. WebullData.get_chains() TTL cache, defensive copy, post-4pm drop, empty
#    falsy Chains({}), _option_symbols pre-pop, mixed multiplier, strike window
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def chain_clock(monkeypatch):
    # Keep provider samples deterministic when the real wall clock passes expiry.
    monkeypatch.setattr(WebullData, "_new_york_clock",
                        lambda self: datetime(2026, 12, 8, 15, tzinfo=timezone.utc), raising=False)


def _sample_contracts():
    return [
        {
            "symbol": "SPY261208C00720000",
            "expiration_date": "2026-12-08",
            "option_type": "CALL",
            "strike_price": "720",
            "multiplier": "100",
        },
        {
            "symbol": "SPY261208P00720000",
            "expiration_date": "2026-12-08",
            "option_type": "PUT",
            "strike_price": "720",
            "multiplier": "100",
        },
        {
            "symbol": "SPY261211C00725000",
            "expiration_date": "2026-12-11",
            "option_type": "CALL",
            "strike_price": "725",
            "multiplier": "100",
        },
    ]


def test_webull_get_chains_caches_defensively_and_prepopulates_option_symbols(monkeypatch):
    client = Mock()
    client.market_data.get_snapshot.return_value = _reply([])
    client.instrument.list_option_contracts.return_value = _reply({"data": _sample_contracts()})
    source = WebullData({"PAPER": True}, data_client=client)
    monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "900")
    source._new_york_clock = lambda: datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)

    first = source.get_chains(Asset("SPY"))
    assert isinstance(first, Chains)
    assert bool(first) is True
    assert first["Multiplier"] == 100
    assert type(first["Multiplier"]) is int
    assert client.instrument.list_option_contracts.call_count == 1

    # Mutate returned chain; cached copy must remain untouched
    first["Chains"]["CALL"]["2026-12-08"].append(9999.0)
    second = source.get_chains(Asset("SPY"))
    assert client.instrument.list_option_contracts.call_count == 1
    assert 9999.0 not in second["Chains"]["CALL"]["2026-12-08"]

    # option_symbol must hit the pre-populated cache with ZERO extra HTTP calls!
    opt = Asset("SPY", asset_type="option", expiration=date(2026, 12, 8), strike=720.0, right="CALL")
    assert source.option_symbol(opt) == "SPY261208C00720000"
    assert client.instrument.list_option_contracts.call_count == 1


def test_webull_get_chains_drops_ended_expirations_after_4pm_ny(monkeypatch):
    from zoneinfo import ZoneInfo

    client = Mock()
    client.market_data.get_snapshot.return_value = _reply([])
    client.instrument.list_option_contracts.return_value = _reply({"data": _sample_contracts()})
    source = WebullData({"PAPER": True}, data_client=client)
    monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "900")
    ny = ZoneInfo("America/New_York")

    source._new_york_clock = lambda: datetime(2026, 12, 8, 10, 30, tzinfo=ny)
    morning = source.get_chains(Asset("SPY"))
    assert "2026-12-08" in morning["Chains"]["CALL"]
    assert "2026-12-11" in morning["Chains"]["CALL"]

    source._new_york_clock = lambda: datetime(2026, 12, 8, 16, 5, tzinfo=ny)
    assert '2026-12-08' in source.get_chains(Asset('SPY'))['Chains']['CALL']
    source._new_york_clock = lambda: datetime(2026, 12, 8, 16, 15, tzinfo=ny)
    after_close = source.get_chains(Asset("SPY"))
    assert "2026-12-08" not in after_close["Chains"]["CALL"]
    assert "2026-12-11" in after_close["Chains"]["CALL"]
    assert client.instrument.list_option_contracts.call_count == 1


def test_webull_get_chains_empty_is_falsy_and_uncached(monkeypatch):
    client = Mock()
    client.market_data.get_snapshot.return_value = _reply([])
    client.instrument.list_option_contracts.side_effect = [
        _reply({"data": []}),
        _reply({"data": _sample_contracts()}),
    ]
    source = WebullData({"PAPER": True}, data_client=client)
    monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "900")

    empty = source.get_chains(Asset("SPY"))
    assert isinstance(empty, Chains)
    assert not empty
    populated = source.get_chains(Asset("SPY"))
    assert bool(populated) is True
    assert client.instrument.list_option_contracts.call_count == 2


def test_webull_get_chains_tolerates_adjusted_nonstandard_multiplier_rows():
    client = Mock()
    client.market_data.get_snapshot.return_value = _reply([])
    rows = [
        *_sample_contracts(),
        {
            "symbol": "SPY1261208C00720000",
            "expiration_date": "2026-12-08",
            "option_type": "CALL",
            "strike_price": "720",
            "multiplier": "10",
        },
    ]
    client.instrument.list_option_contracts.return_value = _reply({"data": rows})
    source = WebullData({"PAPER": True}, data_client=client)

    chains = source.get_chains(Asset("SPY"))
    assert chains["Multiplier"] == 100
    assert type(chains["Multiplier"]) is int
    assert chains["Chains"]["CALL"]["2026-12-08"] == [720.0]


def test_webull_get_chains_applies_near_spot_strike_window_when_spot_available(monkeypatch):
    client = Mock()
    client.market_data.get_snapshot.return_value = _reply(
        [{"symbol": "SPY", "price": "720.00", "bid": "719.95", "ask": "720.05", "last_trade_time": "2026-12-08T15:00:00Z"}]
    )
    client.instrument.list_option_contracts.return_value = _reply({"data": _sample_contracts()})
    source = WebullData({"PAPER": True}, data_client=client)
    monkeypatch.setenv("LUMIBOT_WEBULL_CHAINS_STRIKE_WINDOW_PCT", "0.2")

    chains = source.get_chains(Asset("SPY"))
    assert bool(chains) is True
    call_kwargs = client.instrument.list_option_contracts.call_args.kwargs
    assert float(call_kwargs["strike_price_gte"]) == pytest.approx(576.0)
    assert float(call_kwargs["strike_price_lte"]) == pytest.approx(864.0)


# ---------------------------------------------------------------------------
# 3. WebullData.get_yesterday_dividends() fast no-op (zero live HTTP calls)
# ---------------------------------------------------------------------------


def test_webull_get_yesterday_dividends_returns_empty_without_http():
    client = Mock()
    source = WebullData({"PAPER": True}, data_client=client)
    divs = source.get_yesterday_dividends([Asset("SPY"), Asset("QQQ")])
    assert dict(divs) == {}
    client.market_data.get_batch_history_bar.assert_not_called()


# ---------------------------------------------------------------------------
# 4. WebullData._quote_from_snapshot() filters non-finite NaN/Inf fields
# ---------------------------------------------------------------------------


def test_webull_quote_filters_nan_and_inf_optional_fields():
    client = Mock()
    client.market_data.get_snapshot.return_value = _reply(
        [
            {
                "symbol": "SPY",
                "price": "721.14",
                "bid": "721.02",
                "ask": "721.11",
                "volume": "NaN",
                "bid_size": "Infinity",
                "ask_size": "-Infinity",
                "last_trade_time": "2026-12-07T21:00:00Z",
            }
        ]
    )
    source = WebullData({"PAPER": True}, data_client=client)
    q = source.get_quote(Asset("SPY"))
    assert q.price == pytest.approx(721.14)
    assert q.bid == pytest.approx(721.02)
    assert q.ask == pytest.approx(721.11)
    assert q.volume is None
    assert q.bid_size is None
    assert q.ask_size is None


# ---------------------------------------------------------------------------
# 5. SMART_LIMIT extended-hours safety: never downgrade ALL/NIGHT to MARKET
# ---------------------------------------------------------------------------


def test_smart_limit_extended_hours_uses_last_price_instead_of_forbidden_market_downgrade(broker, venue, monkeypatch):
    strategy = Strategy(
        broker=broker,
        name="strat",
        risk_free_rate=0,
        synchronize_broker_on_start=False,
        should_backup_variables_to_database=False,
        should_send_summary_to_discord=False,
    )
    monkeypatch.setattr(
        strategy,
        "get_quote",
        lambda asset, quote=None, exchange=None: Quote(asset, price=721.14, bid=None, ask=None),
    )
    order = strategy.create_order(
        Asset("SPY"),
        1,
        "buy",
        order_type=Order.OrderType.SMART_LIMIT,
        smart_limit=SmartLimitConfig(preset=SmartLimitPreset.FAST),
        custom_params={"support_trading_session": "ALL"},
    )
    strategy.submit_order(order)
    _, rows = venue.order_v3.place_order.call_args.args
    assert rows[0]["order_type"] == "LIMIT"
    assert rows[0]["limit_price"] == "721.14"
    assert rows[0]["support_trading_session"] == "ALL"


def test_smart_limit_extended_hours_refuses_market_downgrade_when_quote_raises(broker, venue, monkeypatch):
    strategy = Strategy(
        broker=broker,
        name="strat",
        risk_free_rate=0,
        synchronize_broker_on_start=False,
        should_backup_variables_to_database=False,
        should_send_summary_to_discord=False,
    )
    monkeypatch.setattr(
        strategy,
        "get_quote",
        lambda asset, quote=None, exchange=None: (_ for _ in ()).throw(RuntimeError("quote timeout")),
    )
    order = strategy.create_order(
        Asset("SPY"),
        1,
        "buy",
        order_type=Order.OrderType.SMART_LIMIT,
        smart_limit=SmartLimitConfig(preset=SmartLimitPreset.FAST),
        custom_params={"support_trading_session": "NIGHT"},
    )
    result = strategy.submit_order(order)
    assert result.status == Order.OrderStatus.ERROR
    venue.order_v3.place_order.assert_not_called()


def test_webull_get_chains_strike_window_zero_fetches_unbounded_universe(monkeypatch):
    client = Mock()
    client.market_data.get_snapshot.return_value = _reply(
        [{"symbol": "SPY", "price": "720.00", "last_trade_time": "2026-12-08T15:00:00Z"}]
    )
    client.instrument.list_option_contracts.return_value = _reply({"data": _sample_contracts()})
    source = WebullData({"PAPER": True}, data_client=client)
    monkeypatch.setenv("LUMIBOT_WEBULL_CHAINS_STRIKE_WINDOW_PCT", "0")

    chains = source.get_chains(Asset("SPY"))
    assert bool(chains) is True
    call_kwargs = client.instrument.list_option_contracts.call_args.kwargs
    assert "strike_price_gte" not in call_kwargs
    assert "strike_price_lte" not in call_kwargs


@pytest.mark.parametrize("http_status", [400, 409])
def test_cancel_order_reconciles_fill_on_400_and_409(broker, venue, http_status):
    placed = broker.submit_order(
        Order("strat", Asset("SPY"), 1, "buy", limit_price=721.10, order_type="limit", time_in_force="day")
    )
    venue.order_v3.cancel_order.side_effect = _http_error(http_status, "ORDER_ALREADY_FILLED")
    venue.order_v3.get_order_detail.return_value = _reply(
        _detail(placed.identifier, status="FILLED", filled_quantity="1", filled_price="721.10")
    )
    assert broker.cancel_order(placed) is None
    assert placed.is_filled()


# ---------------------------------------------------------------------------
# 6. SMART_LIMIT final-hold cancel storm backoff + streamless fill refresh
#    (caught live during 9:35 AM ET regular-hours SPY option QA!)
# ---------------------------------------------------------------------------


def test_smart_limit_cancel_failure_refreshes_and_backs_off_without_spinning(broker, venue, monkeypatch):
    from lumibot.strategies.strategy_executor import StrategyExecutor

    strategy = Strategy(
        broker=broker,
        name="strat",
        risk_free_rate=0,
        synchronize_broker_on_start=False,
        should_backup_variables_to_database=False,
        should_send_summary_to_discord=False,
    )
    executor = StrategyExecutor(strategy)

    order = Order(
        "strat",
        Asset("SPY"),
        1,
        "buy",
        order_type=Order.OrderType.LIMIT,
        limit_price=721.10,
        time_in_force="day",
    )
    broker.submit_order(order)
    order.order_type = Order.OrderType.SMART_LIMIT
    order.smart_limit = SmartLimitConfig(preset=SmartLimitPreset.FAST, step_seconds=5, final_hold_seconds=10)
    # Expired past final hold already
    order._smart_limit_state = {
        "created_at": 0.0,
        "step_index": 2,
        "steps": 3,
        "step_seconds": 5,
        "final_hold_seconds": 10,
    }

    # Case A: cancel raises 429 while order is still WORKING -> must back off instead of tight-spinning!
    broker.polling_interval = 5
    venue.order_v3.cancel_order.side_effect = _http_error(429, "TOO_MANY_REQUESTS")
    venue.order_v3.get_order_detail.return_value = _reply(_detail(order.identifier, status="WORKING"))

    now = [100.0]
    monkeypatch.setattr("lumibot.strategies.strategy_executor.time.monotonic", lambda: now[0])

    # Rapid 100ms ticks over 1 second must NOT spam cancel_order!
    for step in range(10):
        now[0] = 100.0 + step * 0.1
        executor._process_smart_limit_orders()

    assert venue.order_v3.cancel_order.call_count == 1

    # Case B: after backoff elapses, cancel raises 417 while broker detail shows FILLED ->
    # SMART_LIMIT refreshes immediately and transitions order to FILLED with zero further retries!
    now[0] = 110.0
    venue.order_v3.cancel_order.side_effect = _http_error(417, "OPENAPI_ORDER_CAN_NOT_BE_CANCEL")
    venue.order_v3.get_order_detail.return_value = _reply(
        _detail(order.identifier, status="FILLED", filled_quantity="1", filled_price="721.13")
    )
    executor._process_smart_limit_orders()
    assert order.is_filled()
    calls_after_fill = venue.order_v3.cancel_order.call_count
    now[0] = 200.0
    executor._process_smart_limit_orders()
    assert venue.order_v3.cancel_order.call_count == calls_after_fill


def test_smart_limit_refreshes_fill_status_when_stream_disabled(broker, venue, monkeypatch):
    from lumibot.strategies.strategy_executor import StrategyExecutor

    strategy = Strategy(
        broker=broker,
        name="strat",
        risk_free_rate=0,
        synchronize_broker_on_start=False,
        should_backup_variables_to_database=False,
        should_send_summary_to_discord=False,
    )
    executor = StrategyExecutor(strategy)
    broker.polling_interval = 5
    broker.order_event_state = "disabled"

    order = Order(
        "strat",
        Asset("SPY"),
        1,
        "buy",
        order_type=Order.OrderType.LIMIT,
        limit_price=721.10,
        time_in_force="day",
    )
    broker.submit_order(order)
    order.order_type = Order.OrderType.SMART_LIMIT
    order.smart_limit = SmartLimitConfig(preset=SmartLimitPreset.FAST, step_seconds=5, final_hold_seconds=30)
    order._smart_limit_state = {
        "created_at": 100.0,
        "step_index": 2,
        "steps": 3,
        "step_seconds": 5,
        "final_hold_seconds": 30,
    }

    # Still within final_hold (t=116s < 140s), order already filled on broker while stream is disabled
    venue.order_v3.get_order_detail.return_value = _reply(
        _detail(order.identifier, status="FILLED", filled_quantity="1", filled_price="721.10")
    )
    monkeypatch.setattr("lumibot.strategies.strategy_executor.time.monotonic", lambda: 116.0)
    executor._process_smart_limit_orders()

    assert order.is_filled()
    venue.order_v3.cancel_order.assert_not_called()


# ---------------------------------------------------------------------------
# 7. Terminal order cancel safety: never corrupt ERROR/FILLED to CANCELLING
# ---------------------------------------------------------------------------


def test_strategy_cancel_order_never_corrupts_rejected_error_order_to_cancelling(broker, venue):
    strategy = Strategy(
        broker=broker,
        name="strat",
        risk_free_rate=0,
        synchronize_broker_on_start=False,
        should_backup_variables_to_database=False,
        should_send_summary_to_discord=False,
    )
    venue.order_v3.place_order.side_effect = None
    venue.order_v3.place_order.return_value = _reply(
        {"error_code": "OPENAPI_OPTION_LEVEL_BELOW_STRATEGY_MIN_REQUIREMENT"}
    )
    rejected = strategy.create_order(
        Asset("SPY", asset_type="option", expiration=date(2026, 12, 18), strike=723.0, right="CALL"),
        1,
        "buy_to_open",
        order_type=Order.OrderType.LIMIT,
        limit_price=1.00,
    )
    strategy.submit_order(rejected)
    assert rejected.status == Order.OrderStatus.ERROR

    strategy.cancel_order(rejected)
    assert rejected.status == Order.OrderStatus.ERROR
    venue.order_v3.cancel_order.assert_not_called()




@pytest.mark.parametrize("fields", [
    {"bid": 3, "ask": 2}, {"bid": float("nan"), "ask": 2}, {"price": float("inf")},
    {"bid": 1, "ask": 2, "quote_time": datetime(2001, 1, 1, tzinfo=timezone.utc)},
    {"price": 1, "timestamp": datetime(2001, 1, 1, tzinfo=timezone.utc)},
])
def test_extended_smart_limit_invalid_market_never_writes(broker, venue, monkeypatch, fields):
    strategy = Strategy(broker=broker, name="bounds", risk_free_rate=0, synchronize_broker_on_start=False,
                        should_backup_variables_to_database=False, should_send_summary_to_discord=False)
    asset = Asset("SPY")
    monkeypatch.setattr(strategy, "get_quote", lambda *args, **kwargs: Quote(asset, **fields))
    order = strategy.create_order(asset, 1, "buy", order_type=Order.OrderType.SMART_LIMIT,
                                  smart_limit=SmartLimitConfig(preset=SmartLimitPreset.FAST),
                                  custom_params={"support_trading_session": "NIGHT"})
    strategy.submit_order(order)
    assert order.status == Order.OrderStatus.ERROR
    venue.order_v3.place_order.assert_not_called()


def test_quote_without_trade_time_cannot_seed_extended_limit():
    from lumibot.tools.smart_limit_utils import usable_extended_quote
    now = datetime.now(timezone.utc).isoformat()
    snapshot = {"quote_time": now, "price": "123"}
    quote = WebullData._quote_from_snapshot(Asset("SPY"), snapshot)
    assert not usable_extended_quote(quote, last_only=True)
    snapshot["last_trade_time"] = now
    assert usable_extended_quote(WebullData._quote_from_snapshot(Asset("SPY"), snapshot), last_only=True)


def test_explicit_strike_window_requires_reference(monkeypatch):
    source = WebullData({"PAPER": True}, data_client=Mock())
    monkeypatch.setattr(source, "get_quote", Mock(side_effect=ValueError("unavailable")))
    monkeypatch.setattr(source, "option_contracts", Mock(return_value=[]))
    with pytest.raises(ValueError, match="strike window"):
        source.get_chains(Asset("SPY"), strike_window_pct=0.1)
    source.option_contracts.assert_not_called()


def test_working_exit_survives_parent_fill_and_is_cancelable(broker, venue):
    strategy = Strategy(broker=broker, name="strat", risk_free_rate=0,
                        synchronize_broker_on_start=False, should_backup_variables_to_database=False)
    parent = Order("strat", Asset("SPY"), 1, "buy", limit_price=700)
    child = Order("strat", Asset("SPY"), 1, "sell", stop_price=680)
    parent.order_class = Order.OrderClass.BRACKET
    parent.child_orders = [child]
    parent.status = Order.OrderStatus.FILLED
    child.status = Order.OrderStatus.NEW
    strategy.cancel_order(parent)
    venue.order_v3.cancel_order.assert_called_once_with("sandbox-test", child.identifier)
    assert parent.is_filled() and child.status == Order.OrderStatus.CANCELLING


def test_explicit_cancel_recovery_after_refusal(broker, venue):
    order = Order("strat", Asset("SPY"), 1, "buy", limit_price=700)
    venue.order_v3.cancel_order.side_effect = [_http_error(429, "TOO_MANY_REQUESTS"), _reply({})]
    with pytest.raises(WebullAPIError):
        broker.cancel_order(order)
    assert venue.order_v3.cancel_order.call_count == 1
    broker.cancel_order(order)
    assert venue.order_v3.cancel_order.call_count == 2


def test_explicit_adapter_cancel_with_provider_id_despite_local_error(broker, venue):
    order = Order("strat", Asset("SPY"), 1, "buy", limit_price=700)
    order.update_raw({"order_id": "provider-id"})
    order.status = Order.OrderStatus.ERROR
    broker.cancel_order(order)
    venue.order_v3.cancel_order.assert_called_once()


def test_webull_cancel_order_retries_on_pending_submit_417(broker, venue, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_a, **_k: None)
    order = Order("strat", Asset("AAPL"), 1, "buy", limit_price=250)
    venue.order_v3.cancel_order.side_effect = [
        _http_error(417, "OPENAPI_ORDER_CAN_NOT_BE_CANCEL_FOR_PENDING_SUBMIT"),
        _http_error(417, "OPENAPI_ORDER_CAN_NOT_BE_CANCEL_FOR_PENDING_REPLACE"),
        _reply({"client_order_id": order.identifier}),
    ]
    venue.order_v3.get_order_detail.return_value = _reply({
        "client_order_id": order.identifier,
        "orders": [{
            "client_order_id": order.identifier,
            "symbol": "AAPL",
            "instrument_type": "EQUITY",
            "side": "BUY",
            "order_type": "LIMIT",
            "total_quantity": "1",
            "filled_quantity": "0",
            "limit_price": "250.00",
            "time_in_force": "GTC",
            "status": "PENDING_SUBMIT",
        }],
    })
    res = broker.cancel_order(order)
    assert venue.order_v3.cancel_order.call_count == 3
    assert res["client_order_id"] == order.identifier


def test_webull_modify_order_retries_only_on_pending_submit_417(broker, venue, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_a, **_k: None)
    order = Order("strat", Asset("AAPL"), 1, "buy", limit_price=250)
    venue.order_v3.replace_order.side_effect = [
        _http_error(417, "OPENAPI_ORDER_CAN_NOT_BE_REPLACE_FOR_PENDING_SUBMIT"),
        _reply({"client_order_id": order.identifier}),
    ]
    venue.order_v3.get_order_detail.return_value = _reply({
        "client_order_id": order.identifier,
        "orders": [{
            "client_order_id": order.identifier,
            "symbol": "AAPL",
            "instrument_type": "EQUITY",
            "side": "BUY",
            "order_type": "LIMIT",
            "total_quantity": "1",
            "filled_quantity": "0",
            "limit_price": "250.00",
            "time_in_force": "GTC",
            "status": "PENDING_SUBMIT",
        }],
    })
    res = broker._modify_order(order, limit_price=251)
    assert venue.order_v3.replace_order.call_count == 2
    assert res["client_order_id"] == order.identifier

    # Negative check: uncertain 500 error must NEVER retry replace_order.
    venue.order_v3.replace_order.reset_mock()
    venue.order_v3.replace_order.side_effect = _http_error(500, "INTERNAL_SERVER_ERROR")
    with pytest.raises(WebullAPIError):
        broker._modify_order(order, limit_price=252)
    assert venue.order_v3.replace_order.call_count == 1


def test_webull_get_chains_strike_window_reuses_warm_cache_across_live_ticks():
    client = Mock()
    prices = iter(["716.33", "716.41", "740.00"])
    client.market_data.get_snapshot.side_effect = lambda *a, **k: _reply(
        [{"symbol": "SPY", "price": next(prices), "bid": "716.30", "ask": "716.36", "last_trade_time": "2026-12-17T18:00:00Z"}]
    )
    client.instrument.list_option_contracts.return_value = _reply({"data": _sample_contracts()})
    source = WebullData({"PAPER": True}, data_client=client)

    first = source.get_chains(Asset("SPY"), strike_window_pct=0.05)
    second = source.get_chains(Asset("SPY"), strike_window_pct=0.05)
    assert bool(first) and bool(second)
    assert client.instrument.list_option_contracts.call_count == 1

    # A large move (>2% / >25% of window) must cleanly refresh.
    third = source.get_chains(Asset("SPY"), strike_window_pct=0.05)
    assert bool(third)
    assert client.instrument.list_option_contracts.call_count == 2
