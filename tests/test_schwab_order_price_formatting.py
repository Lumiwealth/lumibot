"""Regression tests for exact string price formatting in Schwab order builders.

Verifies that LumiBot formats limit and stop prices via Decimal half-up rounding
before passing them to schwab-py builders, preventing:
1. schwab.orders.generic.truncate_float() UserWarning spam on every limit order.
2. IEEE-754 sub-penny truncation (e.g. float 0.69 -> "0.6899" rejected by Schwab
   for option orders, or 2.30 -> "2.29" shaving 1 cent off limit prices).
"""

from __future__ import annotations

import json
import warnings
from datetime import date
from decimal import Decimal
from threading import RLock
from types import SimpleNamespace

import httpx
import pytest
from schwab.client import Client

from lumibot.brokers.schwab import Schwab
from lumibot.entities import Asset, Order
from lumibot.trading_builtins import SafeList


@pytest.fixture
def schwab_transport():
    requests = []
    events = []

    def handle(request):
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json={"orderId": "orig-1"})
        return httpx.Response(
            201,
            headers={"Location": "https://api.schwabapi.com/trader/v1/accounts/synthetic/orders/order-999"},
            text="",
        )

    with httpx.Client(transport=httpx.MockTransport(handle)) as session:
        broker = Schwab.__new__(Schwab)
        broker.name = "Schwab"
        broker.schwab_authorization_error = False
        broker.client = Client("synthetic", session)
        broker.hash_value = "synthetic"
        broker.max_workers = 1
        broker.stream = SimpleNamespace(dispatch=lambda event, **payload: events.append((event, payload)))
        broker._lock = RLock()
        for bucket in (
            "_unprocessed_orders",
            "_new_orders",
            "_partially_filled_orders",
            "_filled_orders",
            "_error_orders",
            "_canceled_orders",
        ):
            setattr(broker, bucket, SafeList(broker._lock))
        yield broker, requests, events


def _option_asset(symbol: str = "AAPL", strike: float = 22.0, right: str = "CALL") -> Asset:
    return Asset(
        symbol=symbol,
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2027, 1, 15),
        strike=strike,
        right=right,
    )


def _assert_no_schwab_float_warnings(caught_warnings):
    schwab_float_warnings = [
        w for w in caught_warnings
        if issubclass(w.category, UserWarning)
        and (
            "passing floats to set_price" in str(w.message)
            or "schwab/orders/generic.py" in str(getattr(w, "filename", ""))
        )
    ]
    assert schwab_float_warnings == [], (
        f"Unexpected schwab-py float deprecation warning(s): "
        f"{[str(w.message) for w in schwab_float_warnings]}"
    )


@pytest.mark.parametrize(
    ("raw_price", "asset_type", "expected"),
    [
        # Option prices always format to exact 2-decimal penny increments (ROUND_HALF_UP)
        (0.69, Asset.AssetType.OPTION, "0.69"),
        (0.05, Asset.AssetType.OPTION, "0.05"),
        (1.27, Asset.AssetType.OPTION, "1.27"),
        (5.50, Asset.AssetType.OPTION, "5.50"),
        (6.98, Asset.AssetType.OPTION, "6.98"),
        (1.15, Asset.AssetType.OPTION, "1.15"),
        (2.30, Asset.AssetType.OPTION, "2.30"),
        (4.10, Asset.AssetType.OPTION, "4.10"),
        (0.29, Asset.AssetType.OPTION, "0.29"),
        (0.69 * 0.7, Asset.AssetType.OPTION, "0.48"),
        (0.695, Asset.AssetType.OPTION, "0.70"),
        (Decimal("0.69"), Asset.AssetType.OPTION, "0.69"),
        ("0.69", Asset.AssetType.OPTION, "0.69"),
        # Equities >= $1.00 format to 2 decimals
        (20.59, Asset.AssetType.STOCK, "20.59"),
        (19.5, Asset.AssetType.STOCK, "19.50"),
        (5.0, Asset.AssetType.STOCK, "5.00"),
        (1.00, Asset.AssetType.STOCK, "1.00"),
        (1.005, Asset.AssetType.STOCK, "1.01"),
        (1.1 + 2.2, Asset.AssetType.STOCK, "3.30"),
        # Sub-dollar equities (< $1.00) format to 4 decimals (SEC Rule 612)
        (0.4321, Asset.AssetType.STOCK, "0.4321"),
        (0.43215, Asset.AssetType.STOCK, "0.4322"),
        (0.69, Asset.AssetType.STOCK, "0.6900"),
        # Sub-dollar equity rounding up to $1.00 switches cleanly to 2 decimals
        (0.99999, Asset.AssetType.STOCK, "1.00"),
    ],
)
def test_format_order_price_exact_decimal_rules(raw_price, asset_type, expected):
    result = Schwab._format_order_price(raw_price, asset_type=asset_type)
    assert isinstance(result, str)
    assert result == expected


@pytest.mark.parametrize("bad_price", [None, True, False, float("nan"), float("inf"), float("-inf"), "abc"])
def test_format_order_price_rejects_invalid_values(bad_price):
    with pytest.raises(ValueError):
        Schwab._format_order_price(bad_price, asset_type=Asset.AssetType.OPTION)


@pytest.mark.parametrize(
    ("raw_price", "expected_price"),
    [
        (0.69, "0.69"),
        (0.05, "0.05"),
        (1.27, "1.27"),
        (5.50, "5.50"),
        (6.98, "6.98"),
        (1.15, "1.15"),
        (2.30, "2.30"),
        (4.10, "4.10"),
    ],
)
@pytest.mark.parametrize(
    "side",
    [
        Order.OrderSide.BUY_TO_OPEN,
        Order.OrderSide.SELL_TO_OPEN,
        Order.OrderSide.BUY_TO_CLOSE,
        Order.OrderSide.SELL_TO_CLOSE,
    ],
)
def test_option_limit_submit_exact_string_price_and_zero_warnings(schwab_transport, raw_price, expected_price, side):
    broker, requests, _ = schwab_transport
    order = Order(
        "synthetic",
        _option_asset(),
        1,
        side,
        order_type=Order.OrderType.LIMIT,
        limit_price=raw_price,
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        submitted = broker._submit_order(order)

    _assert_no_schwab_float_warnings(caught)
    assert submitted is order
    payload = json.loads(requests[-1].content)
    assert isinstance(payload["price"], str)
    assert payload["price"] == expected_price


@pytest.mark.parametrize(
    ("raw_price", "expected_price"),
    [
        (20.59, "20.59"),
        (2.30, "2.30"),
        (0.4321, "0.4321"),
    ],
)
@pytest.mark.parametrize(
    "side",
    [
        Order.OrderSide.BUY,
        Order.OrderSide.SELL,
        Order.OrderSide.SELL_SHORT,
        Order.OrderSide.BUY_TO_COVER,
    ],
)
def test_stock_limit_submit_exact_string_price_and_zero_warnings(schwab_transport, raw_price, expected_price, side):
    broker, requests, _ = schwab_transport
    order = Order(
        "synthetic",
        Asset("SPY"),
        10,
        side,
        order_type=Order.OrderType.LIMIT,
        limit_price=raw_price,
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        submitted = broker._submit_order(order)

    _assert_no_schwab_float_warnings(caught)
    assert submitted is order
    payload = json.loads(requests[-1].content)
    assert isinstance(payload["price"], str)
    assert payload["price"] == expected_price


def test_stop_and_stop_limit_orders_format_stop_and_limit_prices_without_warnings(schwab_transport):
    broker, requests, _ = schwab_transport

    # Stock stop-limit >= $1
    stock_sl = Order(
        "synthetic",
        Asset("SPY"),
        5,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.STOP_LIMIT,
        stop_price=20.59,
        stop_limit_price=20.15,
    )
    # Sub-dollar stock stop-limit < $1
    penny_sl = Order(
        "synthetic",
        Asset("XYZ"),
        100,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.STOP_LIMIT,
        stop_price=0.4321,
        stop_limit_price=0.4215,
    )
    # Option stop-limit with IEEE-754 sensitive prices
    opt_sl = Order(
        "synthetic",
        _option_asset(),
        1,
        Order.OrderSide.SELL_TO_CLOSE,
        order_type=Order.OrderType.STOP_LIMIT,
        stop_price=0.69,
        stop_limit_price=0.57,
    )
    # Option plain stop with noisy float arithmetic
    opt_stop = Order(
        "synthetic",
        _option_asset(),
        1,
        Order.OrderSide.SELL_TO_CLOSE,
        order_type=Order.OrderType.STOP,
        stop_price=0.69 * 0.7,
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert broker._submit_order(stock_sl) is stock_sl
        assert broker._submit_order(penny_sl) is penny_sl
        assert broker._submit_order(opt_sl) is opt_sl
        assert broker._submit_order(opt_stop) is opt_stop

    _assert_no_schwab_float_warnings(caught)
    payloads = [json.loads(req.content) for req in requests]

    assert payloads[0]["orderType"] == "STOP_LIMIT"
    assert payloads[0]["stopPrice"] == "20.59"
    assert payloads[0]["price"] == "20.15"

    assert payloads[1]["orderType"] == "STOP_LIMIT"
    assert payloads[1]["stopPrice"] == "0.4321"
    assert payloads[1]["price"] == "0.4215"

    assert payloads[2]["orderType"] == "STOP_LIMIT"
    assert payloads[2]["stopPrice"] == "0.69"
    assert payloads[2]["price"] == "0.57"

    assert payloads[3]["orderType"] == "STOP"
    assert payloads[3]["stopPrice"] == "0.48"


def test_modify_order_replacement_formats_option_and_stock_prices_without_warnings(schwab_transport):
    broker, requests, _ = schwab_transport

    opt_order = Order(
        "synthetic",
        _option_asset(),
        1,
        Order.OrderSide.BUY_TO_OPEN,
        order_type=Order.OrderType.LIMIT,
        limit_price=0.75,
        identifier="orig-opt-1",
    )
    stock_sl = Order(
        "synthetic",
        Asset("AAPL"),
        5,
        Order.OrderSide.SELL,
        order_type=Order.OrderType.STOP_LIMIT,
        stop_price=21.10,
        stop_limit_price=20.90,
        identifier="orig-sl-1",
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        broker._modify_order(opt_order, limit_price=0.69)
        broker._modify_order(stock_sl, limit_price=20.59, stop_price=20.80)

    _assert_no_schwab_float_warnings(caught)
    put_payloads = [json.loads(req.content) for req in requests if req.method == "PUT"]
    assert len(put_payloads) == 2

    assert put_payloads[0]["price"] == "0.69"
    assert isinstance(put_payloads[0]["price"], str)

    assert put_payloads[1]["orderType"] == "STOP_LIMIT"
    assert put_payloads[1]["price"] == "20.59"
    assert put_payloads[1]["stopPrice"] == "20.80"


def test_bracket_order_formats_parent_and_child_prices_without_warnings(schwab_transport):
    broker, requests, _ = schwab_transport
    bracket = Order(
        "synthetic",
        Asset("AAPL"),
        2,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=20.59,
        order_class=Order.OrderClass.BRACKET,
        secondary_limit_price=22.30,
        secondary_stop_price=19.5,
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        submitted = broker._submit_order(bracket)

    _assert_no_schwab_float_warnings(caught)
    assert submitted is bracket
    payload = json.loads(requests[-1].content)
    assert payload["price"] == "20.59"
    oco = payload["childOrderStrategies"][0]
    assert oco["childOrderStrategies"][0]["price"] == "22.30"
    assert oco["childOrderStrategies"][1]["stopPrice"] == "19.50"
