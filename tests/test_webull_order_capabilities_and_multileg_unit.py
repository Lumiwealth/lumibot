"""Targeted offline unit tests for Webull order_capabilities, multi-leg validation, and asset boundaries."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lumibot.brokers.broker import ORDER_NATIVE, ORDER_SIMULATED
from lumibot.brokers.webull import Webull
from lumibot.entities import Asset, Order


def _reply(data):
    return SimpleNamespace(json=lambda: data, raise_for_status=lambda: None)


@pytest.fixture
def webull_broker():
    client = Mock()
    client.account_v2.get_account_list.return_value = _reply([{"account_id": "acc-1", "account_class": "EQUITY"}])
    client.order_v3.place_order.side_effect = lambda account, rows, **kwargs: _reply(
        {"client_order_id": rows[0]["client_order_id"], "order_id": "wb-1"}
    )
    broker = Webull(
        {"ACCOUNT_ID": "acc-1", "PAPER": True},
        trading_client=client,
        connect_stream=False,
        start_orders_thread=False,
    )
    try:
        yield broker, client
    finally:
        broker.cleanup_streams()


def test_webull_order_capabilities_strategy_vs_single_trade():
    single = Webull.order_capabilities(execution_mode="single_trade")
    strategy = Webull.order_capabilities(execution_mode="strategy")

    assert single["broker"] == "Webull"
    assert single["atomicMultileg"] is True
    assert single["orderTypes"] == ["market", "limit", "stop", "stop_limit", "trailing_stop"]
    assert set(single["orderClasses"]) == {"simple", "bracket", "oco", "oto", "multileg"}
    assert "smart_limit" not in single["orderTypes"]
    assert "smart_limit" in strategy["orderTypes"]
    assert strategy["features"]["smart_limit"]["status"] == ORDER_SIMULATED
    assert single["features"]["multileg"]["status"] == ORDER_NATIVE


@pytest.mark.parametrize(
    "leg_specs,expected_shape",
    [
        (
            [("CALL", 100, date(2027, 1, 15), "buy_to_open"), ("CALL", 105, date(2027, 1, 15), "sell_to_open")],
            "VERTICAL",
        ),
        (
            [("CALL", 100, date(2027, 1, 15), "sell_to_open"), ("CALL", 100, date(2027, 2, 19), "buy_to_open")],
            "CALENDAR",
        ),
        (
            [("CALL", 100, date(2027, 1, 15), "buy_to_open"), ("PUT", 100, date(2027, 1, 15), "buy_to_open")],
            "STRADDLE",
        ),
        (
            [("CALL", 105, date(2027, 1, 15), "buy_to_open"), ("PUT", 95, date(2027, 1, 15), "buy_to_open")],
            "STRANGLE",
        ),
    ],
)
def test_webull_infers_two_leg_option_package_shapes(webull_broker, leg_specs, expected_shape):
    broker, client = webull_broker
    legs = [
        Order(
            "opt_strat",
            Asset("SPY", asset_type="option", right=right, strike=strike, expiration=expiry),
            1,
            side=side,
            order_type="market",
        )
        for right, strike, expiry, side in leg_specs
    ]

    result = broker.submit_orders(legs, is_multileg=True, order_type="debit", duration="day", price="1.75")

    assert len(result) == 1
    row = client.order_v3.place_order.call_args.args[1][0]
    assert row["option_strategy"] == expected_shape
    assert row["limit_price"] == "1.75"
    assert row["side"] == "BUY"


def test_webull_multileg_rejects_mismatched_underlyings_and_missing_strategy_for_4leg(webull_broker):
    broker, client = webull_broker
    expiry = date(2027, 1, 15)

    mismatched = [
        Order("opt_strat", Asset("SPY", "option", right="CALL", strike=500, expiration=expiry), 1, "buy_to_open"),
        Order("opt_strat", Asset("QQQ", "option", right="CALL", strike=400, expiration=expiry), 1, "sell_to_open"),
    ]
    with pytest.raises(ValueError, match="one shared underlying"):
        broker.submit_orders(mismatched, is_multileg=True, order_type="debit", price="1.00")

    four_legs = [
        Order("opt_strat", Asset("SPY", "option", right="PUT", strike=480, expiration=expiry), 1, "buy_to_open"),
        Order("opt_strat", Asset("SPY", "option", right="PUT", strike=490, expiration=expiry), 1, "sell_to_open"),
        Order("opt_strat", Asset("SPY", "option", right="CALL", strike=510, expiration=expiry), 1, "sell_to_open"),
        Order("opt_strat", Asset("SPY", "option", right="CALL", strike=520, expiration=expiry), 1, "buy_to_open"),
    ]
    with pytest.raises(ValueError, match="option_strategy"):
        broker.submit_orders(four_legs, is_multileg=True, order_type="credit", price="1.25")

    client.order_v3.place_order.assert_not_called()


def test_webull_multileg_even_allows_zero_price_and_rejects_zero_limit(webull_broker):
    broker, client = webull_broker
    expiry = date(2027, 1, 15)
    legs = [
        Order("opt_strat", Asset("SPY", "option", right="CALL", strike=500, expiration=expiry), 1, "buy_to_open"),
        Order("opt_strat", Asset("SPY", "option", right="CALL", strike=505, expiration=expiry), 1, "sell_to_open"),
    ]

    with pytest.raises(ValueError, match="explicit net limit"):
        broker.submit_orders(legs, is_multileg=True, order_type="limit", price=0)
    client.order_v3.place_order.assert_not_called()

    result = broker.submit_orders(legs, is_multileg=True, order_type="even", duration="day", price=None)
    assert len(result) == 1
    row = client.order_v3.place_order.call_args.args[1][0]
    assert row["limit_price"] == "0"


def test_webull_rejects_undated_future_and_missing_crypto_quote_and_crypto_modify(webull_broker):
    broker, client = webull_broker

    undated_future = Order("s", Asset("MES", asset_type="future"), 1, "buy", order_type="market", time_in_force="day")
    with pytest.raises(ValueError, match="dated Webull futures symbol"):
        broker.submit_order(undated_future)

    crypto_no_quote = Order(
        "s",
        Asset("BTC", asset_type="crypto"),
        0.01,
        "buy",
        quote=Asset("USD", "forex"),
        order_type="market",
        time_in_force="ioc",
    )
    crypto_no_quote.quote = None
    with pytest.raises(ValueError, match="quote currency"):
        broker.submit_order(crypto_no_quote)

    crypto_bad_tif = Order(
        "s",
        Asset("BTC", asset_type="crypto"),
        0.01,
        "buy",
        quote=Asset("USD", "forex"),
        order_type="market",
        time_in_force="day",
    )
    with pytest.raises(ValueError, match="duration is not supported"):
        broker.submit_order(crypto_bad_tif)

    client.order_v3.place_order.assert_not_called()

    crypto_order = Order(
        "s",
        Asset("BTC", asset_type="crypto"),
        0.01,
        "buy",
        quote=Asset("USD", "forex"),
        order_type="limit",
        limit_price=50000.0,
        time_in_force="gtc",
    )
    with pytest.raises(ValueError, match="native crypto replacement"):
        broker.modify_order(crypto_order, limit_price=49500.0)
    client.order_v3.replace_order.assert_not_called()
