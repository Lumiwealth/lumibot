"""TDD regression suite for Bitunix, CCXT/Mode Trade, Alpaca, and Tradier reliability fixes.

All broker wire tests exercise the real client/broker serialization paths with ONLY
the low-level HTTP session / transport mocked so parameter-name, signature, and
payload regressions cannot hide behind high-level mocks.
"""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
import requests
from lumiwealth_tradier.base import TradierApiError

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.bitunix import Bitunix
from lumibot.brokers.broker import LumibotBrokerAPIError
from lumibot.brokers.ccxt import Ccxt
from lumibot.brokers.tradier import Tradier
from lumibot.data_sources.bitunix_data import BitunixData
from lumibot.entities import Asset, Order
from lumibot.tools.bitunix_helpers import BitUnixClient


def _json_response(payload: dict, status_code: int = 200) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.raise_for_status.return_value = None
    resp.json.return_value = payload
    return resp


def _expected_bitunix_sign(
    client_id: str,
    signing_tag: str,
    nonce: str,
    timestamp: str,
    params: dict | None,
    body_str: str,
) -> str:
    qp = "".join(f"{k}{params[k]}" for k in sorted(params)) if params else ""
    digest = hashlib.sha256((nonce + timestamp + client_id + qp + body_str).encode("utf-8")).hexdigest()
    return hashlib.sha256((digest + signing_tag).encode("utf-8")).hexdigest()


def _make_wired_bitunix_broker(handler):
    """Build a real Bitunix broker + real BitUnixClient with ONLY client.session.request mocked."""
    client = BitUnixClient(api_key="test-key", secret_key="test-secret")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.request.side_effect = handler
    client.session = mock_session

    with patch("lumibot.brokers.bitunix._get_bitunix_client_class", return_value=lambda **_: client):
        broker = Bitunix(
            {"API_KEY": "test-key", "API_SECRET": "test-secret", "TRADING_MODE": "FUTURES"},
            connect_stream=False,
        )
    return broker, client, mock_session


# ---------------------------------------------------------------------------
# 1. Bitunix P0 wire & execution tests (real BitUnixClient, mock session.request only)
# ---------------------------------------------------------------------------


def test_bitunix_client_uses_pooled_requests_session_and_parses_json_once():
    client = BitUnixClient(api_key="k", secret_key="s")
    assert isinstance(client.session, requests.Session)
    assert client.session is client.session  # reused across calls

    resp = _json_response({"code": 0, "data": {"available": "100.0"}})
    with patch.object(client.session, "request", return_value=resp) as mock_req:
        result = client.get_account("USDT")

    assert result == {"code": 0, "data": {"available": "100.0"}}
    mock_req.assert_called_once()
    assert resp.json.call_count == 1


def test_bitunix_client_sign_matches_exact_transmitted_empty_dict_body():
    client = BitUnixClient(api_key="pub-key-1", secret_key="sec-key-2")
    captured = {}

    def fake_request(method, url, headers=None, params=None, data=None, timeout=None):
        captured.update(method=method, url=url, headers=headers, params=params, data=data)
        return _json_response({"code": 0, "data": {"cancelled": 0}})

    with patch.object(client.session, "request", side_effect=fake_request):
        client.cancel_all_orders()

    assert captured["data"] == "{}"
    expected = _expected_bitunix_sign(
        client_id="pub-key-1",
        signing_tag="sec-key-2",
        nonce=captured["headers"]["nonce"],
        timestamp=captured["headers"]["timestamp"],
        params={},
        body_str=captured["data"],
    )
    assert captured["headers"]["sign"] == expected


def test_bitunix_client_cancel_order_sends_openapi_object_list_and_raises_on_failure_list():
    client = BitUnixClient(api_key="k", secret_key="s")
    sent_bodies = []

    def fake_request(method, url, headers=None, params=None, data=None, timeout=None):
        body = json.loads(data)
        sent_bodies.append((url, body))
        if body["orderList"][0]["orderId"] == "fail-1":
            return _json_response(
                {
                    "code": 0,
                    "data": {
                        "successList": [],
                        "failureList": [{"orderId": "fail-1", "errorCode": "20004", "errorMsg": "Order not found"}],
                    },
                }
            )
        return _json_response(
            {
                "code": 0,
                "data": {"successList": [{"orderId": "ok-1"}], "failureList": []},
            }
        )

    with patch.object(client.session, "request", side_effect=fake_request):
        resp = client.cancel_order("BTCUSDT", "ok-1")
        assert resp["code"] == 0
        assert sent_bodies[-1][1] == {"symbol": "BTCUSDT", "orderList": [{"orderId": "ok-1"}]}

        with pytest.raises(RuntimeError, match="fail-1"):
            client.cancel_order(symbol="BTCUSDT", order_id="fail-1")


def test_bitunix_client_cancel_orders_sends_openapi_object_list():
    client = BitUnixClient(api_key="k", secret_key="s")
    captured = {}

    def fake_request(method, url, headers=None, params=None, data=None, timeout=None):
        captured["body"] = json.loads(data)
        return _json_response({"code": 0, "data": {"successList": [], "failureList": []}})

    with patch.object(client.session, "request", side_effect=fake_request):
        client.cancel_orders("BTCUSDT", ["ord-1", "ord-2"])

    assert captured["body"] == {
        "symbol": "BTCUSDT",
        "orderList": [{"orderId": "ord-1"}, {"orderId": "ord-2"}],
    }


def test_bitunix_broker_modify_order_runs_real_client_with_qty_and_quantization():
    calls = []

    def handler(method, url, headers=None, params=None, data=None, timeout=None):
        calls.append((method, url, params, json.loads(data) if data else None))
        if url.endswith("/trading_pairs"):
            return _json_response(
                {
                    "code": 0,
                    "data": [
                        {
                            "symbol": "BTCUSDT",
                            "base": "BTC",
                            "quote": "USDT",
                            "basePrecision": 3,
                            "quotePrecision": 1,
                            "minTradeVolume": "0.001",
                            "maxLeverage": 125,
                        }
                    ],
                }
            )
        if url.endswith("/modify_order"):
            return _json_response({"code": 0, "data": {"orderId": "ord-42"}})
        raise AssertionError(f"Unexpected call {method} {url}")

    broker, _, _ = _make_wired_bitunix_broker(handler)
    order = Order(
        "strat",
        Asset("BTC/USDT:USDT", Asset.AssetType.CRYPTO_FUTURE),
        Decimal("0.010"),
        side="buy",
        order_type=Order.OrderType.LIMIT,
        limit_price=Decimal("60000.0"),
        identifier="ord-42",
    )

    updated = broker._modify_order(order, limit_price=Decimal("61234.59"), quantity=Decimal("0.0259"))

    assert updated is order
    modify_call = next(c for c in calls if c[1].endswith("/modify_order"))
    body = modify_call[3]
    assert body["orderId"] == "ord-42"
    assert body["symbol"] == "BTCUSDT"
    assert body["qty"] == "0.025"
    assert "quantity" not in body
    assert body["price"] == "61234.5"
    assert order.quantity == Decimal("0.025")
    assert order.limit_price == Decimal("61234.5")


def test_bitunix_broker_cancel_order_propagates_failure_list_and_does_not_emit_canceled():
    def handler(method, url, headers=None, params=None, data=None, timeout=None):
        if url.endswith("/cancel_orders"):
            body = json.loads(data)
            assert body == {"symbol": "BTCUSDT", "orderList": [{"orderId": "ord-99"}]}
            return _json_response(
                {
                    "code": 0,
                    "data": {
                        "successList": [],
                        "failureList": [{"orderId": "ord-99", "errorCode": "20004", "errorMsg": "Already filled"}],
                    },
                }
            )
        raise AssertionError(f"Unexpected call {method} {url}")

    broker, _, _ = _make_wired_bitunix_broker(handler)
    events = []
    broker._process_trade_event = lambda o, ev, **kw: events.append((ev, kw))
    order = Order("strat", Asset("BTC/USDT", Asset.AssetType.CRYPTO_FUTURE), Decimal("0.01"), identifier="ord-99")

    with pytest.raises(LumibotBrokerAPIError):
        broker.cancel_order(order)

    assert not any(ev == broker.CANCELED_ORDER for ev, _ in events)


def test_bitunix_submit_skips_1x_leverage_reset_caches_position_mode_and_honors_client_id():
    calls = []

    def handler(method, url, headers=None, params=None, data=None, timeout=None):
        calls.append((method, url, params, json.loads(data) if data else None))
        if url.endswith("/trading_pairs"):
            return _json_response(
                {
                    "code": 0,
                    "data": [
                        {
                            "symbol": "BTCUSDT",
                            "base": "BTC",
                            "quote": "USDT",
                            "basePrecision": 4,
                            "quotePrecision": 1,
                            "minTradeVolume": "0.001",
                            "maxLeverage": 200,
                            "minTradeAmount": "5",
                        }
                    ],
                }
            )
        if url.endswith("/position_mode"):
            return _json_response({"code": 0, "data": {"positionMode": "HEDGE"}})
        if url.endswith("/get_pending_positions"):
            return _json_response(
                {
                    "code": 0,
                    "data": [
                        {
                            "symbol": "BTCUSDT",
                            "side": "LONG",
                            "qty": "0.02",
                            "avgOpenPrice": "60000",
                            "positionMode": "HEDGE",
                            "positionId": "pos-long-1",
                        }
                    ],
                }
            )
        if url.endswith("/change_leverage"):
            raise AssertionError("change_leverage must NOT be called for default 1x or reduce_only orders!")
        if url.endswith("/place_order"):
            return _json_response({"code": 0, "data": {"orderId": f"ord-{len(calls)}"}})
        raise AssertionError(f"Unexpected call {method} {url}")

    broker, _, _ = _make_wired_bitunix_broker(handler)
    broker._process_trade_event = MagicMock()

    # 1. Default 1x asset opening order: normalized symbol, custom client_order_id, NO change_leverage
    open_order = Order(
        "strat",
        Asset("BTC/USDT:USDT", Asset.AssetType.CRYPTO_FUTURE),  # default leverage=1
        Decimal("0.01"),
        side="buy",
        custom_params={"client_order_id": "cid-open-1"},
    )
    res_open = broker._submit_order(open_order)
    assert res_open.status == Order.OrderStatus.SUBMITTED

    # 2. Reduce-only close order in HEDGE mode (even with leverage=10 on asset):
    #    sends tradeSide="CLOSE" + positionId, NO change_leverage, reuses cached position_mode, honors order.tag
    close_order = Order(
        "strat",
        Asset("BTC-USDT", Asset.AssetType.CRYPTO_FUTURE, leverage=10),
        Decimal("0.01"),
        side="sell",
        tag="tag-close-2",
    )
    close_order.reduce_only = True
    res_close = broker._submit_order(close_order)
    assert res_close.status == Order.OrderStatus.SUBMITTED

    place_bodies = [c[3] for c in calls if c[1].endswith("/place_order")]
    assert place_bodies[0]["symbol"] == "BTCUSDT"
    assert place_bodies[0]["clientId"] == "cid-open-1"
    assert place_bodies[1]["symbol"] == "BTCUSDT"
    assert place_bodies[1]["tradeSide"] == "CLOSE"
    assert place_bodies[1]["positionId"] == "pos-long-1"
    assert place_bodies[1]["clientId"] == "tag-close-2"

    # position_mode was read only ONCE and cached for the session
    mode_calls = [c for c in calls if c[1].endswith("/position_mode")]
    assert len(mode_calls) == 1

    # get_order_size_rules returns min_quantity, quantity_step, min_notional, max_leverage
    rules = broker.get_order_size_rules(Asset("BTC/USDT", Asset.AssetType.CRYPTO_FUTURE))
    assert rules["min_quantity"] == Decimal("0.001")
    assert rules["quantity_step"] == Decimal("0.0001")
    assert rules["min_notional"] == Decimal("5")
    assert rules["max_leverage"] == 200


def test_bitunix_submit_network_timeout_marks_order_unknown_for_reconciliation():
    def handler(method, url, headers=None, params=None, data=None, timeout=None):
        if url.endswith("/trading_pairs"):
            return _json_response(
                {
                    "code": 0,
                    "data": [{"symbol": "BTCUSDT", "basePrecision": 4, "quotePrecision": 1, "minTradeVolume": "0.001"}],
                }
            )
        if url.endswith("/position_mode"):
            return _json_response({"code": 0, "data": {"positionMode": "HEDGE"}})
        if url.endswith("/place_order"):
            raise requests.Timeout("read timed out")
        raise AssertionError(f"Unexpected call {method} {url}")

    broker, _, _ = _make_wired_bitunix_broker(handler)
    order = Order("strat", Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE), Decimal("0.01"), side="buy")

    result = broker._submit_order(order)

    assert result.status == Order.OrderStatus.UNKNOWN
    assert "Timeout" in str(result.error_message)
    assert order in broker._unprocessed_orders


def test_bitunix_parse_order_guards_decimal_or_empty_leverage_and_helpers_work():
    def handler(method, url, headers=None, params=None, data=None, timeout=None):
        if url.endswith("/get_history_orders"):
            assert params.get("symbol") == "BTCUSDT"
            return _json_response({"code": 0, "data": {"orderList": [{"orderId": "hist-1", "symbol": "BTCUSDT"}]}})
        if url.endswith("/tpsl/get_pending_orders"):
            assert params.get("symbol") == "BTCUSDT"
            return _json_response({"code": 0, "data": [{"id": "tpsl-1", "symbol": "BTCUSDT"}]})
        raise AssertionError(f"Unexpected call {method} {url}")

    broker, _, _ = _make_wired_bitunix_broker(handler)

    for raw_lev, expected_lev in [(None, 1), ("", 1), ("10.0", 10), ("20", 20), ("bad", 1)]:
        parsed = broker._parse_broker_order(
            {
                "orderId": "o-1",
                "symbol": "BTCUSDT",
                "status": "NEW",
                "side": "BUY",
                "orderType": "LIMIT",
                "qty": "0.01",
                "tradeQty": "0",
                "price": "60000",
                "leverage": raw_lev,
            },
            "strat",
        )
        assert parsed is not None
        assert parsed.asset.leverage == expected_lev

    assert broker.get_history_orders(symbol="BTC/USDT") == [{"orderId": "hist-1", "symbol": "BTCUSDT"}]
    assert broker.get_pending_tpsl_orders(symbol="BTC/USDT:USDT") == [{"id": "tpsl-1", "symbol": "BTCUSDT"}]


@pytest.mark.parametrize(
    "transient_errors, expected_sleeps",
    [
        (
            [
                requests.exceptions.SSLError("EOF occurred in violation of protocol"),
                requests.exceptions.ConnectionError("remote end closed connection"),
            ],
            [0.2, 0.5],
        ),
        (
            [requests.exceptions.Timeout("read timed out")],
            [0.2],
        ),
        (
            [ConnectionError("connection reset by peer"), TimeoutError("socket timed out")],
            [0.2, 0.5],
        ),
    ],
)
def test_bitunix_client_get_retries_transient_transport_errors_with_fresh_session_and_signature(
    transient_errors, expected_sleeps
):
    client = BitUnixClient(api_key="pub-key-retry", secret_key="sec-key-retry")
    real_session_cls = requests.Session
    created_sessions = []
    attempt_headers = []
    timestamps = iter(["1700000000001", "1700000000002", "1700000000003"])
    outcomes = iter(
        [
            *transient_errors,
            _json_response({"code": 0, "data": [{"symbol": "BTCUSDT", "qty": "0.1", "side": "LONG"}]}),
        ]
    )

    def make_session():
        sess = MagicMock(spec=real_session_cls)
        created_sessions.append(sess)

        def _req(method, url, headers=None, params=None, data=None, timeout=None):
            attempt_headers.append(dict(headers or {}))
            outcome = next(outcomes)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        sess.request.side_effect = _req
        return sess

    with (
        patch("requests.Session", side_effect=make_session),
        patch("lumibot.tools.bitunix_helpers.time.sleep") as mock_sleep,
        patch.object(client, "_timestamp", side_effect=lambda: next(timestamps)),
    ):
        result = client.get_positions()

    expected_attempts = len(transient_errors) + 1
    assert result == {"code": 0, "data": [{"symbol": "BTCUSDT", "qty": "0.1", "side": "LONG"}]}
    assert len(created_sessions) == expected_attempts
    assert len(attempt_headers) == expected_attempts

    # Every failed session must be closed and replaced by a brand-new Session instance.
    for failed_sess in created_sessions[:-1]:
        failed_sess.close.assert_called_once()
    created_sessions[-1].close.assert_not_called()
    assert client.session is created_sessions[-1]

    # Each retry must re-sign with a fresh nonce and timestamp.
    nonces = [h["nonce"] for h in attempt_headers]
    ts_values = [h["timestamp"] for h in attempt_headers]
    assert len(set(nonces)) == expected_attempts
    assert len(set(ts_values)) == expected_attempts
    for hdr in attempt_headers:
        expected_sig = _expected_bitunix_sign(
            client_id="pub-key-retry",
            signing_tag="sec-key-retry",
            nonce=hdr["nonce"],
            timestamp=hdr["timestamp"],
            params={},
            body_str="",
        )
        assert hdr["sign"] == expected_sig

    assert [c.args[0] for c in mock_sleep.call_args_list] == expected_sleeps


def test_bitunix_client_get_stops_after_max_retries_on_persistent_ssl_error():
    client = BitUnixClient(api_key="pub-key-fail", secret_key="sec-key-fail")
    real_session_cls = requests.Session
    created_sessions = []

    def make_session():
        sess = MagicMock(spec=real_session_cls)
        sess.request.side_effect = requests.exceptions.SSLError("TLS handshake failed")
        created_sessions.append(sess)
        return sess

    with (
        patch("requests.Session", side_effect=make_session),
        patch("lumibot.tools.bitunix_helpers.time.sleep") as mock_sleep,
    ):
        with pytest.raises(requests.exceptions.SSLError, match="TLS handshake failed"):
            client.get_positions()

    # Initial attempt + 2 retries = 3 bounded attempts total; final stale session is also cleared.
    assert len(created_sessions) == 3
    for sess in created_sessions:
        sess.request.assert_called_once()
        sess.close.assert_called_once()
    assert getattr(client, "_session", None) is None
    assert [c.args[0] for c in mock_sleep.call_args_list] == [0.2, 0.5]


@pytest.mark.parametrize(
    "transport_error",
    [
        requests.exceptions.SSLError("ssl write failed"),
        requests.exceptions.ConnectionError("connection dropped"),
        requests.exceptions.Timeout("read timed out"),
        ConnectionError("os connection reset"),
        TimeoutError("os timeout"),
    ],
)
def test_bitunix_client_post_never_retries_on_transport_errors(transport_error):
    client = BitUnixClient(api_key="pub-key-post", secret_key="sec-key-post")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.request.side_effect = transport_error
    client.session = mock_session

    with patch("lumibot.tools.bitunix_helpers.time.sleep") as mock_sleep:
        with pytest.raises(type(transport_error)):
            client.place_order(symbol="BTCUSDT", side="BUY", orderType="MARKET", qty="0.01")

    assert mock_session.request.call_count == 1
    mock_sleep.assert_not_called()

    # Non-GET mutating verbs (PUT/DELETE) must also never retry.
    mock_session.request.reset_mock()
    for method in ("PUT", "DELETE"):
        with patch("lumibot.tools.bitunix_helpers.time.sleep") as mock_sleep:
            with pytest.raises(type(transport_error)):
                client._request(method, "/api/v1/futures/trade/place_order", json_body={"symbol": "BTCUSDT"})
        mock_sleep.assert_not_called()
    assert mock_session.request.call_count == 2


def test_bitunix_client_get_retry_backoffs_are_configurable():
    client = BitUnixClient(
        api_key="pub-key-cfg",
        secret_key="sec-key-cfg",
    )
    client.get_retry_backoffs = (0.05, 0.1)
    real_session_cls = requests.Session
    outcomes = iter(
        [
            requests.exceptions.SSLError("eof"),
            _json_response({"code": 0, "data": []}),
        ]
    )

    def make_session():
        sess = MagicMock(spec=real_session_cls)

        def _req(*args, **kwargs):
            outcome = next(outcomes)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        sess.request.side_effect = _req
        return sess

    with (
        patch("requests.Session", side_effect=make_session),
        patch("lumibot.tools.bitunix_helpers.time.sleep") as mock_sleep,
    ):
        assert client.get_positions() == {"code": 0, "data": []}

    assert [c.args[0] for c in mock_sleep.call_args_list] == [0.05]


def test_bitunix_submit_order_ssl_error_does_not_retry_and_marks_order_unknown():
    place_calls = []

    def handler(method, url, headers=None, params=None, data=None, timeout=None):
        if url.endswith("/trading_pairs"):
            return _json_response(
                {
                    "code": 0,
                    "data": [{"symbol": "BTCUSDT", "basePrecision": 4, "quotePrecision": 1, "minTradeVolume": "0.001"}],
                }
            )
        if url.endswith("/position_mode"):
            return _json_response({"code": 0, "data": {"positionMode": "HEDGE"}})
        if url.endswith("/place_order"):
            place_calls.append(json.loads(data))
            raise requests.exceptions.SSLError("TLS record layer failure")
        raise AssertionError(f"Unexpected call {method} {url}")

    broker, _, _ = _make_wired_bitunix_broker(handler)
    order = Order("strat", Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE), Decimal("0.01"), side="buy")

    with patch("lumibot.tools.bitunix_helpers.time.sleep") as mock_sleep:
        result = broker._submit_order(order)

    assert len(place_calls) == 1
    mock_sleep.assert_not_called()
    assert result.status == Order.OrderStatus.UNKNOWN
    assert "SSLError" in str(result.error_message)
    assert order in broker._unprocessed_orders


def test_bitunix_parse_broker_order_avg_fill_price_guards_zero_and_uses_fallbacks():
    broker, _, _ = _make_wired_bitunix_broker(lambda *a, **kw: _json_response({"code": 0, "data": []}))

    def _base(**overrides):
        row = {
            "orderId": "ord-avg-1",
            "symbol": "BTCUSDT",
            "status": "FILLED",
            "side": "BUY",
            "orderType": "MARKET",
            "qty": "0.5",
            "tradeQty": "0.5",
            "leverage": "5",
        }
        row.update(overrides)
        return row

    # Zero / non-positive / non-finite avgPrice must NEVER become Decimal("0") or poison tracking.
    for row in (
        _base(status="NEW", orderType="LIMIT", tradeQty="0", price="60000", avgPrice="0"),
        _base(status="NEW", orderType="LIMIT", tradeQty="0", price="60000", avgPrice="0.0000"),
        _base(status="NEW", orderType="LIMIT", tradeQty="0", price="60000", avgPrice=0),
        _base(status="CANCELED", orderType="LIMIT", tradeQty="0", price="60000", avgPrice="0"),
        _base(status="CANCELED", orderType="LIMIT", tradeQty="0.5", price="60000", avgPrice="0"),
        _base(status="FILLED", orderType="LIMIT", tradeQty="0", price="60000", avgPrice="0"),
        _base(status="FILLED", orderType="MARKET", tradeQty="0.5", price="0", avgPrice="0"),
        _base(status="FILLED", orderType="MARKET", tradeQty="0.5", price="0.00", avgPrice="0.00"),
        _base(status="FILLED", orderType="MARKET", tradeQty="0.5", price="NaN", avgPrice="-100"),
        _base(status="FILLED", orderType="MARKET", tradeQty="0.5", avgPrice="Infinity"),
    ):
        parsed = broker._parse_broker_order(row, "strat")
        assert parsed is not None
        assert parsed.avg_fill_price is None, f"Expected None for row={row}, got {parsed.avg_fill_price!r}"

    # Positive avgPrice wins over all fallbacks.
    parsed = broker._parse_broker_order(
        _base(avgPrice="64100.25", avgFillPrice="64000", dealPrice="63900", quoteQty="31000", price="63800"),
        "strat",
    )
    assert parsed.avg_fill_price == Decimal("64100.25")

    # Fallback order when avgPrice is zero/missing: avgFillPrice -> dealPrice -> quoteQty/dealAmount/tradeAmount -> price.
    parsed = broker._parse_broker_order(_base(avgPrice="0", avgFillPrice="64200.50", dealPrice="64100"), "strat")
    assert parsed.avg_fill_price == Decimal("64200.50")

    parsed = broker._parse_broker_order(_base(avgPrice="0.00", avgFillPrice="0", dealPrice="64300.75"), "strat")
    assert parsed.avg_fill_price == Decimal("64300.75")

    # Derived from quoteQty / tradeQty (takes precedence over limit price when filled with improvement).
    parsed = broker._parse_broker_order(
        _base(orderType="LIMIT", avgPrice="0", quoteQty="32250.00", price="64000"),
        "strat",
    )
    assert parsed.avg_fill_price == Decimal("64500.00")

    # Derived from dealAmount / tradeQty on PARTIALLY_FILLED.
    parsed = broker._parse_broker_order(
        _base(status="PARTIALLY_FILLED", qty="1.0", tradeQty="0.25", avgPrice="", dealAmount="16125"),
        "strat",
    )
    assert parsed.avg_fill_price == Decimal("64500")

    # Derived from tradeAmount / tradeQty on FILLED.
    parsed = broker._parse_broker_order(
        _base(qty="2", tradeQty="2", avgPrice=None, tradeAmount="129200"),
        "strat",
    )
    assert parsed.avg_fill_price == Decimal("64600")

    # Fallback to positive price when filled/partially filled and no avg/notional fields exist.
    parsed = broker._parse_broker_order(
        _base(status="FILLED", orderType="LIMIT", avgPrice="0", price="64700.10"),
        "strat",
    )
    assert Decimal(str(parsed.avg_fill_price)) == Decimal("64700.10")

    parsed = broker._parse_broker_order(
        _base(status="PARTIALLY_FILLED", orderType="LIMIT", qty="1.0", tradeQty="0.25", avgPrice="0", price="64800.20"),
        "strat",
    )
    assert Decimal(str(parsed.avg_fill_price)) == Decimal("64800.20")

    # Zero avgPrice on a subsequent poll update must NOT clobber an already tracked fill price.
    tracked = Order("strat", Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE), Decimal("1.0"), side="buy", identifier="ord-keep")
    tracked.avg_fill_price = 64500.5
    broker._strategy_name = "strat"
    broker.sync_positions = MagicMock()
    broker._process_new_order(tracked)
    broker._pull_broker_all_orders = lambda: [
        _base(orderId="ord-keep", status="NEW", orderType="LIMIT", qty="1.0", tradeQty="0", price="64500", avgPrice="0")
    ]
    broker.do_polling()
    assert tracked.avg_fill_price == 64500.5


def test_bitunix_data_get_last_price_and_get_quote_normalize_crypto_future_symbols():
    seen_calls = []

    def handler(method, url, headers=None, params=None, data=None, timeout=None):
        seen_calls.append((url, dict(params or {})))
        if url.endswith("/funding_rate"):
            assert params["symbol"] == "BTCUSDT"
            return _json_response({"code": 0, "data": {"markPrice": "64250.5"}})
        if url.endswith("/tickers"):
            assert params["symbols"] == "BTCUSDT"
            return _json_response(
                {
                    "code": 0,
                    "data": [
                        {
                            "symbol": "BTCUSDT",
                            "lastPrice": "64255.0",
                            "markPrice": "64250.5",
                            "baseVol": "1234.5",
                        }
                    ],
                }
            )
        if url.endswith("/depth"):
            assert params["symbol"] == "BTCUSDT"
            return _json_response(
                {
                    "code": 0,
                    "data": {"bids": [["64254.0", "1.5"]], "asks": [["64256.0", "2.0"]]},
                }
            )
        raise AssertionError(f"Unexpected call {method} {url} {params}")

    ds = BitunixData({"API_KEY": "k", "API_SECRET": "s"})
    assert isinstance(ds.client.session, requests.Session)
    with patch.object(ds.client.session, "request", side_effect=handler):
        for asset in (
            Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE),
            Asset("BTC/USDT:USDT", Asset.AssetType.CRYPTO_FUTURE),
            Asset("BTC-USDT", Asset.AssetType.FUTURE),
        ):
            price = ds.get_last_price(asset)
            assert price == pytest.approx(64250.5)

        quote = ds.get_quote(Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE))
        assert quote.price == pytest.approx(64255.0)
        assert quote.bid == pytest.approx(64254.0)
        assert quote.ask == pytest.approx(64256.0)

    assert all("BTCUSDTUSDT" not in str(params) for _, params in seen_calls)


# ---------------------------------------------------------------------------
# 2. CCXT sizing, USD stablecoin valuation, Mode Trade algo, leverage cache
# ---------------------------------------------------------------------------


def _make_ccxt_broker(exchange_id: str, markets: list[dict]) -> Ccxt:
    broker = Ccxt(
        {"exchange_id": exchange_id, "apiKey": "k", "secret": "s", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets(markets)
    broker.data_source._markets_loaded = True
    return broker


def _modetrade_btc_perp_market() -> dict:
    return {
        "id": "PERP_BTC_USDC",
        "symbol": "BTC/USDC:USDC",
        "base": "BTC",
        "quote": "USDC",
        "baseId": "BTC",
        "quoteId": "USDC",
        "settle": "USDC",
        "settleId": "USDC",
        "type": "swap",
        "spot": False,
        "swap": True,
        "future": False,
        "option": False,
        "contract": True,
        "linear": True,
        "inverse": False,
        "contractSize": 1.0,
        "active": True,
        "precision": {"amount": 0.0001, "price": 0.1},
        "limits": {
            "amount": {"min": 0.0001, "max": 100.0},
            "price": {"min": 0.1, "max": 1000000.0},
            "cost": {"min": 10.0, "max": None},
            "leverage": {"min": 1, "max": 50},
        },
        "info": {},
    }


def test_ccxt_get_order_size_rules_includes_min_notional():
    broker = _make_ccxt_broker("modetrade", [_modetrade_btc_perp_market()])
    rules = broker.get_order_size_rules(Asset("BTC/USDC:USDC", asset_type="crypto_future"))
    assert rules["min_quantity"] == Decimal("0.0001")
    assert rules["quantity_step"] == Decimal("0.0001")
    assert rules["min_notional"] == Decimal("10.0")


@pytest.mark.parametrize("stable", ["USDC", "USDT", "DAI", "FDUSD", "USDP", "TUSD", "PYUSD"])
def test_ccxt_currency_value_values_usd_stablecoins_1_to_1_when_no_pair_exists(stable):
    broker = _make_ccxt_broker("modetrade", [_modetrade_btc_perp_market()])
    broker.api.fetch_ticker = MagicMock(side_effect=AssertionError("should not fetch ticker when no market exists"))

    value = broker._currency_value(stable, Decimal("250.75"), Asset("USD", "forex"))
    assert value == Decimal("250.75")

    broker._fetch_balance = MagicMock(return_value={"total": {stable: 250.75}, "free": {stable: 250.75}, "used": {stable: 0}})
    cash, pos_val, equity = broker._get_balances_at_broker(Asset("USD", "forex"), None)
    assert equity == pytest.approx(250.75)
    assert pos_val == pytest.approx(250.75)


def test_ccxt_modetrade_stop_algo_order_lifecycle_and_trigger_params():
    broker = _make_ccxt_broker("modetrade", [_modetrade_btc_perp_market()])
    broker.api.set_leverage = MagicMock(return_value={})
    broker.api.has = dict(broker.api.has, fetchOrder=True, editOrder=True)

    # 1. Submit stop order: CCXT modetrade parse_order returns id=None with snake_case info
    broker.api.create_order = MagicMock(
        return_value={
            "id": None,
            "symbol": "BTC/USDC:USDC",
            "type": "market",
            "side": "sell",
            "amount": 0.01,
            "filled": 0.0,
            "remaining": 0.01,
            "price": None,
            "triggerPrice": None,
            "status": None,
            "info": {
                "algo_order_id": 778899,
                "trigger_price": "58500.5",
                "algo_status": "NEW",
                "root_algo_status": "NEW",
                "quantity": "0.01",
            },
        }
    )

    asset = Asset("BTC/USDC:USDC", asset_type="crypto_future", leverage=5)
    stop_order = Order("strat", asset, Decimal("0.01"), side="sell", order_type="stop", stop_price=Decimal("58500.5"))
    submitted = broker._submit_order(stop_order)

    assert submitted.identifier == "778899"
    assert str(submitted.status).lower() in ("open", "new", "submitted")

    # 2. _pull_broker_order passes params={"trigger": True} and normalizes snake_case info
    broker.api.fetch_order = MagicMock(
        return_value={
            "id": None,
            "symbol": "BTC/USDC:USDC",
            "type": "market",
            "side": "sell",
            "amount": 0.01,
            "filled": 0.0,
            "status": None,
            "info": {
                "algo_order_id": "778899",
                "trigger_price": "58500.5",
                "root_algo_status": "NEW",
            },
        }
    )
    pulled = broker._pull_broker_order("778899")
    assert pulled["id"] == "778899"
    assert str(pulled["triggerPrice"]) == "58500.5"
    assert pulled["status"] == "open"
    assert broker.api.fetch_order.call_args.kwargs["params"]["trigger"] is True

    # 3. _modify_order passes trigger=True and trigger_price for Mode Trade stop orders
    broker.api.edit_order = MagicMock(
        return_value={
            "id": None,
            "symbol": "BTC/USDC:USDC",
            "status": None,
            "info": {"algo_order_id": "778899", "status": "EDIT_SENT"},
        }
    )
    broker._modify_order(submitted, stop_price=Decimal("59000.0"))
    edit_params = broker.api.edit_order.call_args.kwargs["params"]
    assert edit_params["trigger"] is True
    assert edit_params["trigger_price"] == "59000"
    assert submitted.stop_price == Decimal("59000")

    # 4. cancel_order passes params={"trigger": True}
    broker.api.cancel_order = MagicMock(
        return_value={
            "id": None,
            "symbol": "BTC/USDC:USDC",
            "status": None,
            "info": {"algo_order_id": "778899", "algo_status": "CANCELLED"},
        }
    )
    broker.cancel_order(submitted)
    assert broker.api.cancel_order.call_args.kwargs["params"]["trigger"] is True
    assert submitted.is_canceled()


def test_ccxt_leverage_cache_eliminates_duplicate_set_leverage_across_explicit_and_submit():
    broker = _make_ccxt_broker("modetrade", [_modetrade_btc_perp_market()])
    broker.api.set_leverage = MagicMock(return_value={})
    broker.api.create_order = MagicMock(
        return_value={"id": "ord-1", "symbol": "BTC/USDC:USDC", "status": "open", "filled": 0.0, "amount": 0.01}
    )

    asset = Asset("BTC/USDC:USDC", asset_type="crypto_future", leverage=5)
    broker.set_leverage(5, asset)
    broker._submit_order(Order("strat", asset, Decimal("0.01"), side="buy"))
    close = Order("strat", Asset("BTC/USDC:USDC", asset_type="crypto_future", leverage=10), Decimal("0.01"), side="sell")
    close.reduce_only = True
    broker._submit_order(close)

    # Explicit set_leverage(5) populated _applied_leverage so _submit_order skipped a second call,
    # and reduce_only close never touched set_leverage either.
    broker.api.set_leverage.assert_called_once_with(5, "BTC/USDC:USDC", {})


# ---------------------------------------------------------------------------
# 3. Alpaca replace-order successor orderId propagation
# ---------------------------------------------------------------------------


def test_alpaca_modify_order_propagates_string_replacement_id_and_preserves_old_id():
    broker = Alpaca.__new__(Alpaca)
    broker.name = "Alpaca"
    broker.api = MagicMock()
    broker._unprocessed_orders = []
    broker._new_orders = []
    broker._invalidate_order_caches = MagicMock()

    old_uuid = UUID(int=1001)
    new_uuid = UUID(int=2002)
    broker.api.get_order_by_id.return_value = SimpleNamespace(id=old_uuid, status="new", limit_price="100.00")
    broker.api.replace_order_by_id.return_value = SimpleNamespace(id=new_uuid, status="new", qty="3", limit_price="101.25")

    order = Order("strat", Asset("SPY"), 3, side="buy", limit_price=100.0)
    order.set_identifier(str(old_uuid))

    result = broker._modify_order(order, limit_price=101.25)

    assert result is order
    assert isinstance(order.identifier, str)
    assert order.identifier == str(new_uuid)
    assert order.custom_params["replaced_order_id"] == str(old_uuid)
    broker._invalidate_order_caches.assert_called_once()


# ---------------------------------------------------------------------------
# 4. Tradier unprocessed / empty broker ID guard
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_outcome",
    [
        {"id": None, "status": "error", "reason": "Insufficient funds"},
        {"status": "ok"},  # missing id key
        {"errors": {"error": "Order rejected by sandbox"}},
        None,
        TradierApiError("Error: 400 - Invalid buying power"),
        KeyError("order"),
    ],
)
def test_tradier_submit_order_marks_error_never_unprocessed_on_error_or_missing_id(bad_outcome):
    broker = Tradier(account_number="VA000001", access_token="synthetic-token", paper=True, connect_stream=False)
    if isinstance(bad_outcome, Exception):
        broker.tradier.orders.order = MagicMock(side_effect=bad_outcome)
    else:
        broker.tradier.orders.order = MagicMock(return_value=bad_outcome)

    order = Order("strat", Asset("SPY"), 1, side="buy", order_type=Order.OrderType.MARKET)
    original_local_id = order.identifier

    result = broker._submit_order(order)

    assert result is order
    assert order.status == Order.OrderStatus.ERROR
    assert order.status != Order.OrderStatus.UNPROCESSED
    assert order.error_message or getattr(order, "_error", None)
    assert order.identifier == original_local_id  # never overwritten with None
