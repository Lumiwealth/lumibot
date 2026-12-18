"""Comprehensive offline unit tests for Tastytrade broker, data source, events, and credentials."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lumibot.brokers import Tastytrade
from lumibot.brokers.broker import OrderSubmissionUncertain
from lumibot.brokers.tastytrade_events import TastytradeAccountEvents
from lumibot.data_sources import TastytradeData
from lumibot.entities import Asset, Chains, Order
from lumibot.strategies import Strategy
from lumibot.tools.tastytrade_helpers import (
    CERT_REST_HOST,
    LIVE_REST_HOST,
    TASTYTRADE_ORDER_API_VERSION,
    TastytradeClient,
    TastytradeError,
    TastytradeSubmissionUncertain,
    asset_for,
    format_occ_option_symbol,
)

CONFIG = {"ACCOUNT_NUMBER": "5WT-SYNTHETIC", "IS_SANDBOX": True}


def _configured(client, **kwargs):
    return Tastytrade(
        CONFIG,
        trading_client=client,
        connect_stream=False,
        start_orders_thread=False,
        enable_account_stream=False,
        **kwargs,
    )


def _equity_row(**fields):
    return {
        "id": 51,
        "account-number": "5WT-SYNTHETIC",
        "time-in-force": "Day",
        "status": "Live",
        "order-type": "Limit",
        "price": "1.07",
        "price-effect": "Debit",
        "legs": [
            {
                "symbol": "TK",
                "instrument-type": "Equity",
                "action": "Buy to Open",
                "quantity": 1,
                "remaining-quantity": 1,
                "fills": [],
            }
        ],
        **fields,
    }


# ---------------------------------------------------------------------------
# 1. OAuth client, headers, zero-secret hygiene, and GET-only retry policy
# ---------------------------------------------------------------------------


def test_certification_never_defaults_to_real_money_and_repr_hides_secrets():
    client = TastytradeClient({"CLIENT_SECRET": "super-secret-xyz", "REFRESH_TOKEN": "refresh-tok-abc"})
    assert client.sandbox is True
    assert client.host == CERT_REST_HOST
    assert "super-secret-xyz" not in repr(client)
    assert "refresh-tok-abc" not in repr(client)

    live_client = TastytradeClient({
        "CLIENT_SECRET": "s",
        "REFRESH_TOKEN": "r",
        "IS_SANDBOX": False,
    })
    assert live_client.sandbox is False
    assert live_client.host == LIVE_REST_HOST

    with pytest.raises(ValueError, match="IS_SANDBOX"):
        TastytradeClient({"CLIENT_SECRET": "s", "REFRESH_TOKEN": "r", "IS_SANDBOX": "maybe"})


@pytest.mark.parametrize("method,expected_calls", [("GET", 4), ("POST", 1), ("PUT", 1), ("DELETE", 1)])
def test_rate_limit_retries_get_only_never_writes(monkeypatch, method, expected_calls):
    client = TastytradeClient({"CLIENT_SECRET": "fake", "REFRESH_TOKEN": "fake"})
    monkeypatch.setattr(client, "access_token", lambda **_: "sentinel")
    monkeypatch.setattr("lumibot.tools.tastytrade_helpers.time.sleep", lambda _: None)
    fault = Mock(side_effect=TastytradeError(429, "rate-limit", uncertain=True))
    monkeypatch.setattr(client, "_send", fault)

    with pytest.raises(TastytradeError) as exc_info:
        client.request(method, "/accounts/5WT/orders")
    assert exc_info.value.status == 429
    assert fault.call_count == expected_calls


def test_dry_run_preview_retries_transient_500_while_live_complex_post_never_retries(monkeypatch):
    client = TastytradeClient({"CLIENT_SECRET": "fake", "REFRESH_TOKEN": "fake"})
    monkeypatch.setattr(client, "access_token", lambda **_: "sentinel")
    monkeypatch.setattr("lumibot.tools.tastytrade_helpers.time.sleep", lambda _: None)

    preview_calls = 0

    def fake_preview(method, path, headers, body, params=None):
        nonlocal preview_calls
        preview_calls += 1
        if preview_calls == 1:
            raise TastytradeError(500, "transient", uncertain=True)
        return {"data": {"ok": True}}

    monkeypatch.setattr(client, "_send", fake_preview)
    assert client.request("POST", "/accounts/5WT/complex-orders/dry-run", {"type": "OTOCO"}) == {"ok": True}
    assert preview_calls == 2

    live_fault = Mock(side_effect=TastytradeError(500, "transient", uncertain=True))
    monkeypatch.setattr(client, "_send", live_fault)
    with pytest.raises(TastytradeError):
        client.request("POST", "/accounts/5WT/complex-orders", {"type": "OTOCO"})
    assert live_fault.call_count == 1


def test_oauth_token_refresh_retries_429_and_succeeds(monkeypatch):
    client = TastytradeClient({"CLIENT_SECRET": "fake", "REFRESH_TOKEN": "fake"})
    monkeypatch.setattr("lumibot.tools.tastytrade_helpers.time.sleep", lambda _: None)
    calls = 0

    def fake_send(method, path, headers, body, params=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TastytradeError(429, "rate-limit", uncertain=True)
        return {"access_token": "tok-fresh", "expires_in": 900}

    monkeypatch.setattr(client, "_send", fake_send)
    assert client.access_token() == "tok-fresh"
    assert calls == 2


def test_cancel_discovered_successor_retries_transient_500(monkeypatch):
    broker = _configured(object())
    order = broker._parse_broker_order(_equity_row(id=51), "strat")
    broker._process_new_order(order)
    monkeypatch.setattr("lumibot.brokers.tastytrade.time.sleep", lambda _: None)

    row_51 = _equity_row(id=51, status="Replaced", **{"replacing-order-id": 52})
    row_52_live = _equity_row(id=52, status="Live", **{"replaces-order-id": 51})
    row_52_canceled = _equity_row(id=52, status="Cancelled", **{"replaces-order-id": 51})
    calls = []

    def fake_request(method, path, body=None, params=None):
        calls.append((method, path))
        if method == "DELETE" and path == "/orders/51":
            raise TastytradeError(500, "err", uncertain=True)
        if method == "GET" and path == "/orders/51":
            return row_51
        if method == "GET" and path == "/orders/52":
            return row_52_live
        if method == "DELETE" and path == "/orders/52":
            if calls.count(("DELETE", "/orders/52")) == 1:
                raise TastytradeError(500, "transient", uncertain=True)
            return {"order": row_52_canceled}
        raise AssertionError(f"Unexpected call: {method} {path}")

    monkeypatch.setattr(broker, "_request", fake_request)
    res = broker.cancel_order(order)
    assert res == {"order": row_52_canceled}
    assert order.identifier == "52"
    assert calls.count(("DELETE", "/orders/52")) == 2


def test_order_routes_attach_accept_version_header_and_401_refreshes_get_once(monkeypatch):
    client = TastytradeClient({"CLIENT_SECRET": "fake", "REFRESH_TOKEN": "fake"})
    tokens = iter(["tok-1", "tok-2"])
    monkeypatch.setattr(client, "access_token", lambda **_: next(tokens))

    seen_headers = []

    def fake_send(method, path, headers, body, params=None):
        seen_headers.append(dict(headers))
        if len(seen_headers) == 1:
            raise TastytradeError(401, "expired")
        return {"data": {"items": []}}

    monkeypatch.setattr(client, "_send", fake_send)
    result = client.request("GET", "/accounts/5WT/orders/live")
    assert result == {"items": []}
    assert len(seen_headers) == 2
    assert seen_headers[0]["Accept-Version"] == TASTYTRADE_ORDER_API_VERSION
    assert seen_headers[0]["Authorization"] == "Bearer tok-1"
    assert seen_headers[1]["Authorization"] == "Bearer tok-2"


def test_accept_version_omitted_for_delete_and_complex_orders(monkeypatch):
    client = TastytradeClient({"CLIENT_SECRET": "fake", "REFRESH_TOKEN": "fake"})
    monkeypatch.setattr(client, "access_token", lambda **_: "tok-1")

    seen = []

    def fake_send(method, path, headers, body, params=None):
        seen.append((method, path, dict(headers)))
        return {"data": {}}

    monkeypatch.setattr(client, "_send", fake_send)
    client.request("POST", "/accounts/5WT/orders", {"order-type": "Limit"})
    client.request("PUT", "/accounts/5WT/orders/101", {"price": "1.05"})
    client.request("DELETE", "/accounts/5WT/orders/101")
    client.request("POST", "/accounts/5WT/complex-orders", {"type": "OTOCO"})
    client.request("DELETE", "/accounts/5WT/complex-orders/900")

    assert seen[0][2].get("Accept-Version") == TASTYTRADE_ORDER_API_VERSION
    assert seen[1][2].get("Accept-Version") == TASTYTRADE_ORDER_API_VERSION
    assert "Accept-Version" not in seen[2][2]
    assert "Accept-Version" not in seen[3][2]
    assert "Accept-Version" not in seen[4][2]


def test_client_request_paginated_collects_all_pages(monkeypatch):
    client = TastytradeClient({"CLIENT_SECRET": "fake", "REFRESH_TOKEN": "fake"})
    pages = [
        {"data": {"items": [{"id": 1}]}, "pagination": {"page-offset": 0, "total-pages": 2}},
        {"data": {"items": [{"id": 2}]}, "pagination": {"page-offset": 1, "total-pages": 2}},
    ]
    monkeypatch.setattr(client, "request_envelope", Mock(side_effect=pages))
    assert client.request_paginated("/accounts/5WT/orders") == [{"id": 1}, {"id": 2}]


# ---------------------------------------------------------------------------
# 2. Instrument mapping (including futures options, index options, crypto visibility)
# ---------------------------------------------------------------------------


def test_asset_for_maps_equity_index_option_future_future_option_crypto_and_unknown():
    assert asset_for({"symbol": "AAPL", "instrument-type": "Equity"}) == Asset("AAPL", "stock")
    assert asset_for({"symbol": "SPX", "instrument-type": "Index"}) == Asset("SPX", "index")

    # Weekly index option SPXW normalizes to canonical SPX root.
    spxw = asset_for({"symbol": "SPXW  270115P06000000", "instrument-type": "Equity Option", "multiplier": 100})
    assert spxw == Asset("SPX", "option", expiration=date(2027, 1, 15), strike=6000.0, right="PUT", multiplier=100)
    assert format_occ_option_symbol(
        Asset("SPX", "option", expiration=date(2027, 1, 15), strike=6000.0, right="PUT")
    ) == "SPX   270115P06000000"
    assert format_occ_option_symbol(
        Asset("SPX", "option", expiration=date(2027, 1, 14), strike=6000.0, right="PUT")
    ) == "SPXW  270114P06000000"

    fut = asset_for({"symbol": "/ESH7", "instrument-type": "Future", "multiplier": 50, "expires-at": "2027-03-19"})
    assert fut == Asset("ESH7", "future", expiration=date(2027, 3, 19), multiplier=50)

    # Two futures options on different futures months MUST stay distinct dict keys!
    fopt_mar = asset_for({"symbol": "./ESH7 EW3G7 270219C6000", "instrument-type": "Future Option", "multiplier": 50})
    fopt_jun = asset_for({"symbol": "./ESM7 EW3G7 270219C6000", "instrument-type": "Future Option", "multiplier": 50})
    assert fopt_mar != fopt_jun
    assert len({fopt_mar: "mar", fopt_jun: "jun"}) == 2
    assert fopt_mar.underlying_asset.expiration != fopt_jun.underlying_asset.expiration

    # Crypto and unknown holdings stay visible in positions without crashing or becoming stock.
    crypto = asset_for({"symbol": "BTC/USD", "instrument-type": "Cryptocurrency"})
    assert crypto == Asset("BTC", "crypto")
    unk = asset_for({"symbol": "US912828", "instrument-type": "Fixed Income Security"})
    assert unk.asset_type == Asset.AssetType.UNKNOWN


# ---------------------------------------------------------------------------
# 3. Account selection, order building, capabilities, and multi-leg / complex orders
# ---------------------------------------------------------------------------


def test_wrong_account_never_submits_or_tracks():
    request = Mock(return_value={"items": [{"account": {"account-number": "OTHER"}}]})
    broker = _configured(SimpleNamespace(request=request))
    with pytest.raises(ValueError, match="unavailable"):
        broker._submit_order(Order("test", Asset("TK"), 1, "buy", limit_price=1.07))
    assert not broker.get_all_orders()
    request.assert_called_once_with("GET", "/customers/me/accounts")
    with pytest.raises(ValueError, match="Wrong"):
        broker._parse_broker_order(_equity_row(**{"account-number": "OTHER"}), "test")


def test_order_execution_prices_are_cumulative():
    broker = _configured(object())
    result = broker._parse_broker_order(
        {
            "id": 17,
            "time-in-force": "Day",
            "status": "Filled",
            "order-type": "Limit",
            "price": "105",
            "price-effect": "Debit",
            "legs": [
                {
                    "symbol": "ABC",
                    "instrument-type": "Equity",
                    "action": "Buy to Open",
                    "quantity": 5,
                    "remaining-quantity": 0,
                    "fills": [
                        {"quantity": 2, "fill-price": "100"},
                        {"quantity": 3, "fill-price": "105"},
                    ],
                }
            ],
        },
        "probe",
    )
    assert result.is_filled()
    assert result.filled_quantity == 5
    assert result.avg_fill_price == pytest.approx(103.0)


def test_explicit_gtc_market_refused_while_strategy_default_gtc_becomes_day():
    broker = _configured(object())
    explicit = Order("test", Asset("ABC"), 1, "buy", time_in_force="gtc")
    with pytest.raises(ValueError, match="GTC"):
        broker._build_order(explicit)

    strategy = Strategy(
        broker=broker,
        name="test",
        risk_free_rate=0,
        synchronize_broker_on_start=False,
        should_backup_variables_to_database=False,
        should_send_summary_to_discord=False,
    )
    limit_order = strategy.create_order(Asset("ABC"), 1, "buy", limit_price=1.05)
    body = broker._build_order(limit_order)
    assert body["price"] == "1.05" and body["time-in-force"] == "GTC"
    market_order = strategy.create_order(Asset("ABC"), 1, "buy")
    assert broker._build_order(market_order)["time-in-force"] == "Day"


@pytest.mark.parametrize("kind,limit", [("Stop", None), ("Stop Limit", 32.15)])
def test_stop_limit_trigger_is_distinct_from_price(kind, limit):
    broker = _configured(object())
    o = Order("test", Asset("ABC"), 1, "buy", stop_price=32, stop_limit_price=limit)
    body = broker._build_order(o)
    assert body["order-type"] == kind
    assert Decimal(body["stop-trigger"]) == Decimal("32")
    assert body.get("price") == (str(limit) if limit else None)


def test_future_order_uses_buy_sell_action_and_leading_slash_symbol():
    broker = _configured(object())
    fut = Asset("ESH7", asset_type=Asset.AssetType.FUTURE, expiration=date(2027, 3, 19), multiplier=50)
    buy_ord = Order("test", fut, 1, "buy", limit_price=6000.0)
    sell_ord = Order("test", fut, 1, "sell", limit_price=6010.0)
    buy_body = broker._build_order(buy_ord)
    sell_body = broker._build_order(sell_ord)
    assert buy_body["legs"][0] == {
        "instrument-type": "Future",
        "symbol": "/ESH7",
        "quantity": 1,
        "action": "Buy",
    }
    assert sell_body["legs"][0]["action"] == "Sell"


def test_crypto_and_trailing_stop_refused_with_zero_wire_calls():
    request = Mock()
    broker = _configured(SimpleNamespace(request=request))

    crypto_order = Order(
        "test",
        Asset("BTC", asset_type=Asset.AssetType.CRYPTO),
        1,
        "buy",
        quote=Asset("USD", "forex"),
        limit_price=50000.0,
    )
    res_crypto = broker.submit_order(crypto_order)
    assert res_crypto.status == Order.OrderStatus.ERROR
    assert "20260629" in str(getattr(res_crypto, "_error", ""))

    trail_order = Order("test", Asset("SPY"), 1, "sell", order_type=Order.OrderType.TRAIL, trail_price=2.0)
    res_trail = broker.submit_order(trail_order)
    assert res_trail.status == Order.OrderStatus.ERROR
    request.assert_not_called()


def test_native_oco_oto_and_bracket_wire_payloads_and_preview():
    request = Mock(return_value={"complex-order": {"id": 900}})
    broker = _configured(SimpleNamespace(request=request))
    broker._verified = True

    bracket = Order(
        "test",
        Asset("SPY"),
        2,
        "buy",
        order_type=Order.OrderType.LIMIT,
        order_class=Order.OrderClass.BRACKET,
        limit_price=100.10,
        secondary_limit_price=107.25,
        secondary_stop_price=94.05,
        secondary_stop_limit_price=93.00,
    )
    body = broker._build_complex_order(bracket)
    assert body["type"] == "OTOCO"
    assert "external-identifier" not in body["trigger-order"]
    assert (body["trigger-order"]["price"], body["trigger-order"]["price-effect"]) == ("100.1", "Debit")
    tp, sl = body["orders"]
    assert (tp["order-type"], tp["price"], tp["price-effect"]) == ("Limit", "107.25", "Credit")
    assert (sl["order-type"], sl["stop-trigger"], sl["price"], sl["price-effect"]) == (
        "Stop Limit",
        "94.05",
        "93.0",
        "Credit",
    )

    broker.preview_order(bracket)
    assert request.call_args.args[:2] == ("POST", "/accounts/5WT-SYNTHETIC/complex-orders/dry-run")

    oto = Order(
        "test",
        Asset("SPY"),
        1,
        "buy",
        order_type=Order.OrderType.LIMIT,
        order_class=Order.OrderClass.OTO,
        limit_price=100.0,
        secondary_stop_price=95.0,
    )
    oto_body = broker._build_complex_order(oto)
    assert oto_body["type"] == "OTO" and len(oto_body["orders"]) == 1
    assert "external-identifier" not in oto_body["trigger-order"]

    oco = Order(
        "test",
        Asset("SPY"),
        1,
        "sell",
        order_type=Order.OrderType.LIMIT,
        order_class=Order.OrderClass.OCO,
        limit_price=110.0,
        stop_price=95.0,
        position_filled=True,
    )
    oco_body = broker._build_complex_order(oco)
    assert oco_body["type"] == "OCO" and len(oco_body["orders"]) == 2


@pytest.mark.parametrize(
    "order_type,price,expected_price,expected_effect",
    [
        ("debit", "0.45", "0.45", "Debit"),
        ("credit", "0.45", "0.45", "Credit"),
        ("limit", "0.45", "0.45", "Debit"),
        ("limit", "-0.45", "0.45", "Credit"),
        ("even", "0", "0", "Debit"),
    ],
)
def test_multileg_spread_debit_credit_sign_convention_and_validation(
    order_type, price, expected_price, expected_effect
):
    nested = {
        "items": [
            {
                "root-symbol": "XYZ",
                "shares-per-contract": 100,
                "expirations": [
                    {
                        "expiration-date": "2027-01-15",
                        "strikes": [
                            {
                                "strike-price": "100",
                                "call": "XYZ   270115C00100000",
                                "call-streamer-symbol": ".XYZ270115C100",
                            },
                            {
                                "strike-price": "105",
                                "call": "XYZ   270115C00105000",
                                "call-streamer-symbol": ".XYZ270115C105",
                            },
                        ],
                    }
                ],
            }
        ]
    }
    broker = _configured(SimpleNamespace(request=lambda *a, **k: nested))
    expiry = date(2027, 1, 15)
    legs = [
        Order(
            "t", Asset("XYZ", "option", expiration=expiry, strike=100, right="CALL"), 2, Order.OrderSide.BUY_TO_OPEN
        ),
        Order(
            "t", Asset("XYZ", "option", expiration=expiry, strike=105, right="CALL"), 2, Order.OrderSide.SELL_TO_OPEN
        ),
    ]
    parent, body = broker._build_multileg_order(legs, order_type=order_type, duration="day", price=price)
    assert parent.order_class == Order.OrderClass.MULTILEG
    assert parent.quantity == 2
    assert body["price"] == expected_price
    assert body["price-effect"] == expected_effect
    assert [leg["symbol"] for leg in body["legs"]] == ["XYZ   270115C00100000", "XYZ   270115C00105000"]
    assert [leg["quantity"] for leg in body["legs"]] == [2, 2]

    with pytest.raises(ValueError, match="market spreads are unsupported"):
        broker._build_multileg_order(legs, order_type="market", duration="day", price=None)

    with pytest.raises(ValueError, match="distinct leg symbols"):
        broker._build_multileg_order([legs[0], legs[0]], order_type="debit", duration="day", price="0.50")


# ---------------------------------------------------------------------------
# 4. Replacement-ID tracking, lost-PUT recovery, and cancel successor recovery
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["direct", "ambiguous", "unconfirmed"])
def test_replace_identity_updates_in_place_and_never_replays_put(monkeypatch, mode):
    broker = _configured(object())
    original = broker._parse_broker_order(_equity_row(), "test")
    broker._process_new_order(original)

    row = _equity_row(id=52, price="1.06", **{"replaces-order-id": 51})
    failure = TastytradeError(500, "server-error", uncertain=True)
    replies = {
        "direct": [{"order": row}],
        "ambiguous": [failure, {"id": 51, "replacing-order-id": 52, "status": "Replaced"}, row],
        "unconfirmed": [failure, _equity_row(), {"items": []}],
    }
    request = Mock(side_effect=replies[mode])
    monkeypatch.setattr(broker, "_request", request)

    if mode == "unconfirmed":
        with pytest.raises(OrderSubmissionUncertain):
            broker.modify_order(original, limit_price=1.06)
        assert original.is_active()
        assert original.identifier == "51"
    else:
        updated = broker.modify_order(original, limit_price=1.06)
        assert updated is original
        assert original.identifier == "52"
        assert original.replaces == "51"
        assert original.limit_price == 1.06
        assert broker.get_tracked_order("52") is original
    assert [call.args[0] for call in request.call_args_list].count("PUT") == 1


def test_modify_rejects_quantity_change_without_wire_call(monkeypatch):
    broker = _configured(object())
    original = broker._parse_broker_order(_equity_row(), "test")
    request = Mock()
    monkeypatch.setattr(broker, "_request", request)
    with pytest.raises(ValueError, match="quantity"):
        broker.modify_order(original, limit_price=1.06, quantity=5)
    request.assert_not_called()


def test_fresh_process_restart_discovers_successor_and_cancels_once(monkeypatch):
    """Reproduces Astra's certification incident: restart holds old ID 51, broker replaced it with 52."""
    broker1 = _configured(object())
    orig = broker1._parse_broker_order(_equity_row(id=51), "strat")
    broker1._process_new_order(orig)
    checkpoint = broker1.export_order_state("strat")

    # Fresh process restores order with old ID 51 while broker already replaced 51 -> 52!
    broker2 = _configured(object())
    broker2.restore_order_state(checkpoint, "strat")
    restored = broker2.get_tracked_order("51")
    assert restored is not None

    row_51 = _equity_row(id=51, status="Replaced", **{"replacing-order-id": 52})
    row_52 = _equity_row(id=52, status="Live", price="1.06", **{"replaces-order-id": 51})
    row_52_canceled = _equity_row(id=52, status="Cancelled", price="1.06", **{"replaces-order-id": 51})

    calls = []

    def fake_request(method, path, body=None, params=None):
        calls.append((method, path))
        if method == "DELETE" and path == "/orders/51":
            raise TastytradeError(500, "internal-server-error", uncertain=True)
        if method == "GET" and path == "/orders/51":
            return row_51
        if method == "GET" and path == "/orders/52":
            return row_52 if ("DELETE", "/orders/52") not in calls else row_52_canceled
        if method == "DELETE" and path == "/orders/52":
            return {"order": row_52_canceled}
        raise AssertionError(f"Unexpected call: {method} {path}")

    monkeypatch.setattr(broker2, "_request", fake_request)
    broker2.cancel_order(restored)

    assert restored.identifier == "52"
    assert restored.replaces == "51"
    assert ("DELETE", "/orders/52") in calls
    assert calls.count(("DELETE", "/orders/52")) == 1

    # Re-polling confirms terminal cancellation cleanly.
    broker2._refresh_tracked_order(restored)
    assert restored.is_canceled()


def test_cancel_order_reconciles_already_filled_without_corrupting_status(monkeypatch):
    broker = _configured(object())
    order = broker._parse_broker_order(_equity_row(id=70), "strat")
    broker._process_new_order(order)

    filled_row = _equity_row(
        id=70,
        status="Filled",
        legs=[
            {
                "symbol": "TK",
                "instrument-type": "Equity",
                "action": "Buy to Open",
                "quantity": 1,
                "remaining-quantity": 0,
                "fills": [{"quantity": 1, "fill-price": "1.07"}],
            }
        ],
    )

    def fake_request(method, path, body=None, params=None):
        if method == "DELETE":
            raise TastytradeError(422, "order-already-filled")
        return filled_row

    monkeypatch.setattr(broker, "_request", fake_request)
    assert broker.cancel_order(order) is None
    assert order.is_filled()
    assert float(order.avg_fill_price) == pytest.approx(1.07)


def test_pull_broker_order_falls_back_to_orders_live_on_500(monkeypatch):
    broker = _configured(object())
    live_row = _equity_row(id=88, status="Live")

    def fake_request(method, path, body=None, params=None):
        if method == "GET" and path == "/orders/88":
            raise TastytradeError(500, "internal-server-error", uncertain=True)
        if method == "GET" and path == "/orders/live":
            return {"items": [live_row]}
        raise AssertionError(f"Unexpected call: {method} {path}")

    monkeypatch.setattr(broker, "_request", fake_request)
    assert broker._pull_broker_order("88") == live_row


def test_cancel_order_retries_idempotent_delete_on_transient_500_when_open(monkeypatch):
    broker = _configured(object())
    order = broker._parse_broker_order(_equity_row(id=77), "strat")
    broker._process_new_order(order)
    monkeypatch.setattr("lumibot.brokers.tastytrade.time.sleep", lambda _: None)

    calls = []
    live_row = _equity_row(id=77, status="Live")
    canceled_row = _equity_row(id=77, status="Cancelled")

    def fake_request(method, path, body=None, params=None):
        calls.append((method, path))
        if method == "DELETE" and path == "/orders/77":
            if calls.count(("DELETE", "/orders/77")) == 1:
                raise TastytradeError(500, "transient", uncertain=True)
            return {"order": canceled_row}
        if method == "GET" and path == "/orders/77":
            return live_row
        raise AssertionError(f"Unexpected call: {method} {path}")

    monkeypatch.setattr(broker, "_request", fake_request)
    res = broker.cancel_order(order)
    assert res == {"order": canceled_row}
    assert calls.count(("DELETE", "/orders/77")) == 2


def test_lost_post_ack_is_recovered_by_external_identifier():
    o = Order("test", Asset("TK"), 1, "buy", limit_price=1.07)
    match = _equity_row(**{"external-identifier": o.identifier})
    request = Mock(
        side_effect=[
            {"items": [{"account": {"account-number": "5WT-SYNTHETIC"}}]},
            TastytradeError(0, "transport-error", uncertain=True),
            {"items": []},
            {"items": [match]},
            match,
        ]
    )
    broker = _configured(SimpleNamespace(request=request))
    with pytest.raises(TastytradeSubmissionUncertain):
        broker._submit_order(o)
    broker._poll_tracked_orders()
    broker._poll_tracked_orders()
    assert o.identifier == "51"
    assert len(broker.get_all_orders()) == 1
    assert [call.args[0] for call in request.call_args_list] == ["GET", "POST", "GET", "GET", "GET"]


# ---------------------------------------------------------------------------
# 5. TastytradeData chains, quote sanitization, and zero-lookahead candles
# ---------------------------------------------------------------------------


def test_data_chains_cache_defensively_and_include_index_weeklies(monkeypatch):
    nested = {
        "items": [
            {
                "root-symbol": "SPX",
                "shares-per-contract": 100,
                "expirations": [
                    {
                        "expiration-date": "2027-01-15",
                        "strikes": [
                            {
                                "strike-price": "6000",
                                "call": "SPX   270115C06000000",
                                "call-streamer-symbol": ".SPX270115C6000",
                            }
                        ],
                    }
                ],
            },
            {
                "root-symbol": "SPXW",
                "shares-per-contract": 100,
                "expirations": [
                    {
                        "expiration-date": "2027-01-14",
                        "strikes": [
                            {
                                "strike-price": "6000",
                                "call": "SPXW  270114C06000000",
                                "call-streamer-symbol": ".SPXW270114C6000",
                            }
                        ],
                    }
                ],
            },
        ]
    }
    req = Mock(return_value=nested)
    monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "900")
    source = TastytradeData({}, data_client=SimpleNamespace(request=req))

    first = source.get_chains(Asset("SPX", "index"))
    assert isinstance(first, Chains)
    assert first["Multiplier"] == 100
    assert "2027-01-15" in first["Chains"]["CALL"]
    assert "2027-01-14" in first["Chains"]["CALL"]

    # Mutate returned copy; cache must remain intact and symbol() needs zero extra calls.
    first["Chains"]["CALL"]["2027-01-15"].append(9999.0)
    second = source.get_chains(Asset("SPX", "index"))
    assert 9999.0 not in second["Chains"]["CALL"]["2027-01-15"]
    weekly_opt = Asset("SPX", "option", expiration=date(2027, 1, 14), strike=6000, right="CALL")
    assert source.symbol(weekly_opt) == "SPXW  270114C06000000"
    assert source.symbol(weekly_opt, for_feed=True) == ".SPXW270114C6000"
    assert req.call_count == 1
    assert source.get_yesterday_dividends([Asset("SPY")]) == {}


def test_quote_sanitizes_nan_inf_and_supports_illiquid_quote_without_trade(monkeypatch):
    source = TastytradeData({}, data_client=object())
    source._feed = (9e9, {"level": "Delayed"})
    now_ms = int(datetime(2026, 12, 13, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)

    monkeypatch.setattr(
        source,
        "_events",
        lambda _: [
            {
                "eventType": "Quote",
                "bidPrice": "10.00",
                "askPrice": "10.50",
                "bidSize": "Infinity",
                "askSize": "NaN",
                "bidTime": now_ms,
                "askTime": now_ms,
            }
        ],
    )
    q = source.get_quote(Asset("SPY"))
    assert q.bid == pytest.approx(10.0)
    assert q.ask == pytest.approx(10.5)
    assert q.price == pytest.approx(10.25)
    assert q.bid_size is None
    assert q.ask_size is None
    assert q.quote_time == datetime(2026, 12, 13, 15, 0, tzinfo=timezone.utc)


def test_history_drops_incomplete_minute_removed_flags_and_orders_bars(monkeypatch):
    now = datetime(2026, 1, 5, 15, 30, 25, tzinfo=timezone.utc)
    source = TastytradeData({}, data_client=object())
    monkeypatch.setattr(source, "get_datetime", lambda: now)
    rows = [
        {
            "time": (now.timestamp() - 25 - n * 60) * 1000,
            "open": n + 10,
            "high": n + 11,
            "low": n + 9,
            "close": n + 10,
            "volume": 100,
        }
        for n in [0, 1, 2, 3]
    ]
    rows.append(
        {
            "time": (now.timestamp() - 25 - 120) * 1000,
            "open": 99,
            "high": 99,
            "low": 99,
            "close": 99,
            "volume": 1,
            "eventFlags": 2,
        }
    )
    monkeypatch.setattr(source, "_events", lambda _: rows)
    df = source.get_historical_prices(Asset("ABC"), 2).df
    assert list(df["close"]) == [12.0, 11.0]
    assert df.index.is_monotonic_increasing


# ---------------------------------------------------------------------------
# 6. Account WebSocket events + credentials wiring
# ---------------------------------------------------------------------------


def test_account_events_sends_bearer_connect_and_filters_by_account():
    sent = []
    incoming = iter([
        json.dumps({"action": "connect", "status": "ok"}),
        json.dumps({"type": "Order", "data": {"id": "51", "account-number": "5WT-SYNTHETIC"}}),
        json.dumps({"type": "Order", "data": {"id": "99", "account-number": "OTHER-ACCT"}}),
    ])

    class FakeWS:
        def send(self, payload):
            sent.append(json.loads(payload))

        def recv(self, timeout=1.0):
            try:
                return next(incoming)
            except StopIteration:
                events.close()
                return ""

        def close(self):
            pass

    observed = []
    states = []
    events = TastytradeAccountEvents(
        "wss://streamer.cert.tastyworks.com",
        "5WT-SYNTHETIC",
        lambda: "tok-abc",
        connect_fn=lambda *a, **k: FakeWS(),
    )
    events.run(observed.append, states.append)

    assert sent[0]["action"] == "connect"
    assert sent[0]["auth-token"] == "Bearer tok-abc"
    assert sent[0]["value"] == ["5WT-SYNTHETIC"]
    assert "acknowledged" in states
    assert len(observed) == 1
    assert observed[0]["data"]["id"] == "51"


def test_credentials_selects_tastytrade_broker_and_shared_data_source(monkeypatch):
    from lumibot import credentials

    monkeypatch.setattr(credentials, "trading_broker_name", "tastytrade")
    monkeypatch.setattr(credentials, "data_source_name", None)
    monkeypatch.setenv("TASTYTRADE_ACCOUNT_NUMBER", "5WT-CRED")
    monkeypatch.setenv("TASTYTRADE_CLIENT_SECRET", "fake-sec")
    monkeypatch.setenv("TASTYTRADE_REFRESH_TOKEN", "fake-ref")
    monkeypatch.setenv("TASTYTRADE_IS_SANDBOX", "true")
    monkeypatch.setenv("LUMIBOT_CONNECT_STREAM", "false")
    monkeypatch.setenv("LUMIBOT_START_ORDERS_THREAD", "false")

    broker, ds = credentials._build_default_live_credentials()
    try:
        assert isinstance(broker, Tastytrade)
        assert broker.account_number == "5WT-CRED"
        assert broker.is_paper is True
        assert ds is broker.data_source
    finally:
        if broker is not None:
            broker.cleanup_streams()

    # Standalone DATA_SOURCE=tastytrade with no broker constructs TastytradeData without requiring ACCOUNT_NUMBER.
    monkeypatch.setattr(credentials, "trading_broker_name", None)
    monkeypatch.setattr(credentials, "data_source_name", "tastytrade")
    monkeypatch.delenv("TASTYTRADE_ACCOUNT_NUMBER", raising=False)
    monkeypatch.setitem(credentials.ALPACA_CONFIG, "API_KEY", None)
    monkeypatch.setitem(credentials.ALPACA_CONFIG, "OAUTH_TOKEN", None)
    monkeypatch.setitem(credentials.TRADIER_CONFIG, "ACCESS_TOKEN", None)
    monkeypatch.setitem(credentials.INTERACTIVE_BROKERS_CONFIG, "CLIENT_ID", None)
    monkeypatch.setitem(credentials.INTERACTIVE_BROKERS_REST_CONFIG, "IB_USERNAME", None)
    monkeypatch.setitem(credentials.TRADOVATE_CONFIG, "USERNAME", None)
    monkeypatch.setitem(credentials.SCHWAB_CONFIG, "SCHWAB_ACCOUNT_NUMBER", None)
    monkeypatch.setitem(credentials.COINBASE_CONFIG, "apiKey", None)
    monkeypatch.setitem(credentials.KRAKEN_CONFIG, "apiKey", None)
    monkeypatch.setitem(credentials.WEEX_CONFIG, "apiKey", None)
    monkeypatch.setitem(credentials.BITUNIX_CONFIG, "API_KEY", None)
    monkeypatch.setattr(credentials, "get_available_projectx_firms", lambda: [])
    broker2, ds2 = credentials._build_default_live_credentials()
    assert broker2 is None
    assert isinstance(ds2, TastytradeData)
    ds2.shutdown()


def test_cancel_order_retries_bounded_when_422_cannot_update_in_flight_order(monkeypatch):
    monkeypatch.setattr("lumibot.brokers.tastytrade.time.sleep", lambda *_a, **_k: None)
    delete_calls = {"n": 0}
    get_calls = {"n": 0}

    def _request(method, path, body=None, params=None):
        if method == "GET" and path == "/customers/me/accounts":
            return {"items": [{"account": {"account-number": "5WT-SYNTHETIC"}}]}
        if method == "DELETE" and path == "/accounts/5WT-SYNTHETIC/orders/4101":
            delete_calls["n"] += 1
            if delete_calls["n"] <= 2:
                raise TastytradeError(422, "cannot_update_order", uncertain=False)
            return {"id": "4101", "status": "Cancelled"}
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/4101":
            get_calls["n"] += 1
            return _equity_row(
                id="4101",
                status="Routed" if get_calls["n"] <= 2 else "Live",
                cancellable=get_calls["n"] > 2,
            )
        raise AssertionError(f"Unexpected {method} {path}")

    client = Mock(
        sandbox=True,
        request=Mock(side_effect=_request),
        request_paginated=Mock(return_value=[{"account": {"account-number": "5WT-SYNTHETIC", "is-closed": False}}]),
    )
    broker = _configured(client)
    order = Order("strat", Asset("TK"), 1, "buy", limit_price=1.07)
    order.identifier = "4101"

    res = broker.cancel_order(order)
    assert delete_calls["n"] == 3
    assert res["status"] == "Cancelled"


def test_modify_order_retries_only_on_deterministic_422_in_flight_never_on_5xx(monkeypatch):
    monkeypatch.setattr("lumibot.brokers.tastytrade.time.sleep", lambda *_a, **_k: None)
    put_calls = {"n": 0}
    get_calls = {"n": 0}
    put_500_calls = {"n": 0}

    def _request(method, path, body=None, params=None):
        if method == "GET" and path == "/customers/me/accounts":
            return {"items": [{"account": {"account-number": "5WT-SYNTHETIC"}}]}
        if method == "PUT" and path == "/accounts/5WT-SYNTHETIC/orders/4201":
            put_calls["n"] += 1
            if put_calls["n"] == 1:
                raise TastytradeError(422, "cannot_update_order", uncertain=False)
            return {"order": _equity_row(id="4202", **{"replaces-order-id": "4201"}, price="1.08")}
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/4201":
            get_calls["n"] += 1
            return _equity_row(
                id="4201",
                status="Received" if get_calls["n"] == 1 else "Live",
                editable=get_calls["n"] > 1,
            )
        if method == "PUT" and path == "/accounts/5WT-SYNTHETIC/orders/4202":
            put_500_calls["n"] += 1
            raise TastytradeError(500, "internal_error", uncertain=True)
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/4202":
            return _equity_row(id="4202", status="Live")
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/live":
            return {"items": []}
        raise AssertionError(f"Unexpected {method} {path}")

    client = Mock(
        sandbox=True,
        request=Mock(side_effect=_request),
        request_paginated=Mock(return_value=[{"account": {"account-number": "5WT-SYNTHETIC", "is-closed": False}}]),
    )
    broker = _configured(client)
    order = Order("strat", Asset("TK"), 1, "buy", limit_price=1.07)
    order.identifier = "4201"
    broker._process_new_order(order)

    broker._modify_order(order, limit_price=1.08)
    assert put_calls["n"] == 2
    assert str(order.identifier) == "4202"

    # Negative check: uncertain 500 on PUT must NEVER retry PUT (reconciles via GET only).
    with pytest.raises(TastytradeSubmissionUncertain):
        broker._modify_order(order, limit_price=1.09)
    assert put_500_calls["n"] == 1


def test_cancel_order_does_not_claim_canceled_on_unresolved_replaced_successor(monkeypatch):
    monkeypatch.setattr("lumibot.brokers.tastytrade.time.sleep", lambda *_a, **_k: None)

    def _request(method, path, body=None, params=None):
        if method == "DELETE" and path == "/accounts/5WT-SYNTHETIC/orders/5101":
            raise TastytradeError(422, "cannot_update_order", uncertain=False)
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/5101":
            return _equity_row(id="5101", status="Replaced", **{"replacing-order-id": "5102"})
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/5102":
            raise TastytradeError(404, "not_found", uncertain=False)
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/live":
            return {"items": []}
        raise AssertionError(f"Unexpected {method} {path}")

    client = Mock(
        sandbox=True,
        request=Mock(side_effect=_request),
        request_paginated=Mock(return_value=[{"account": {"account-number": "5WT-SYNTHETIC", "is-closed": False}}]),
    )
    broker = _configured(client)
    order = Order("strat", Asset("TK"), 1, "buy", limit_price=1.07)
    order.identifier = "5101"

    with pytest.raises(TastytradeError):
        broker.cancel_order(order)


def test_refresh_tracked_order_discards_stale_poll_after_concurrent_replace():
    def _request(method, path, body=None, params=None):
        if method == "GET" and path == "/accounts/5WT-SYNTHETIC/orders/6101":
            # Simulate concurrent modify committing 6101 -> 6102 while poll is in flight.
            order.identifier = "6102"
            return _equity_row(id="6101", status="Live")
        raise AssertionError(f"Unexpected {method} {path}")

    client = Mock(
        sandbox=True,
        request=Mock(side_effect=_request),
        request_paginated=Mock(return_value=[{"account": {"account-number": "5WT-SYNTHETIC", "is-closed": False}}]),
    )
    broker = _configured(client)
    order = Order("strat", Asset("TK"), 1, "buy", limit_price=1.07)
    order.identifier = "6101"

    assert broker._refresh_tracked_order(order) is False
    assert str(order.identifier) == "6102"


def test_tastytrade_account_events_default_connector_configures_quiet_ws_logger(monkeypatch):
    import sys
    from types import ModuleType

    captured = {}

    class FakeWS:
        def send(self, msg):
            events.close()

        def recv(self, timeout=None):
            raise TimeoutError()

        def close(self):
            pass

    def fake_connect(url, **kwargs):
        captured["url"] = url
        captured["kwargs"] = kwargs
        return FakeWS()

    ws_sync_client = ModuleType("websockets.sync.client")
    ws_sync_client.connect = fake_connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "websockets.sync.client", ws_sync_client)

    events = TastytradeAccountEvents(
        "wss://streamer.cert.tastyworks.com",
        "5WT-SYNTHETIC",
        lambda: "tok-abc",
    )
    events.run(lambda _msg: None, lambda _state: None)

    assert captured["url"] == "wss://streamer.cert.tastyworks.com"
    assert "logger" in captured["kwargs"]
    assert captured["kwargs"]["logger"].level >= 30  # logging.WARNING
