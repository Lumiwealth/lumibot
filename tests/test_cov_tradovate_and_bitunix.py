"""Offline broker tests. Exercise order conversion and reconciliation with synthetic REST replies."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
import requests

from lumibot.brokers import bitunix as bx
from lumibot.brokers import tradovate as tv
from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.data_sources.bitunix_data import BitunixData
from lumibot.entities import Asset, Order
from lumibot.tools import bitunix_helpers as helpers


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    for method in ("_start_orders_thread", "_start_runtime_telemetry", "_launch_stream"):
        monkeypatch.setattr(Broker, method, Mock())
    monkeypatch.setattr(requests.sessions.Session, "request", lambda *a, **kw: pytest.fail("Unexpected HTTP"))


def response(data=None, status=200):
    reply = requests.Response()
    reply.status_code = status
    reply._content = json.dumps(data).encode()
    return reply


TV_CONFIG = dict(USERNAME="user", DEDICATED_PASSWORD="test", CID="123", SECRET="secret")


@pytest.fixture
def trad(monkeypatch):
    http = Mock(side_effect=lambda **kw: pytest.fail(f"Unexpected endpoint {kw['url']}"))
    monkeypatch.setattr(tv, "requests", SimpleNamespace(request=http, exceptions=requests.exceptions))
    monkeypatch.setattr(tv, "time", SimpleNamespace(time=Mock(return_value=10000), sleep=Mock()))
    broker = tv.Tradovate(TV_CONFIG.copy())
    broker._tradovate_connected = True
    broker.account_id, broker.account_spec = 17, "test"
    broker.trading_token, broker.token_acquired_time = "token", 10000
    broker._contract_cache[3] = {"name": "MESZ6"}
    return broker


def test_tradovate_login_renewal_and_market_data_limits(trad):
    with pytest.raises(tv.TradovateAPIError, match="USERNAME"):
        tv.Tradovate()
    tokens = dict(accessToken="access", mdAccessToken="market", hasMarketData=True)
    tv.requests.request.side_effect = [
        response(tokens),
        response([dict(name="sim", id=42)]),
        response([dict(id=13)]),
        response(dict(accessToken="updated", mdAccessToken="updated-md")),
        response({}),
    ]
    broker = tv.Tradovate(dict(TV_CONFIG, CONNECT_ON_INIT=True), connect_stream=False)
    assert (broker.user_id, broker.account_spec, broker.has_market_data) == (13, "sim", True)
    assert broker._order_checkpoint_account_identity() == {"environment": "paper", "account_id": "42"}
    source = broker.data_source
    assert source._get_headers(with_content_type=True) == broker._get_headers(with_content_type=True)
    assert source._get_headers(False) == broker._get_headers(False) == {"Accept": "application/json"}
    assert source.get_chains("MES") == {}
    assert source.get_historical_prices("MES", 2) is source.get_last_price("MES") is None
    broker.check_token_expiry()
    assert tv.requests.request.call_count == 3
    tv.time.time.return_value += 4500
    broker.check_token_expiry()
    assert source.market_token == "updated-md"
    assert source._get_headers()["Authorization"] == "Bearer updated"
    tv.time.time.return_value += 4500
    with pytest.raises(tv.TradovateAPIError, match="missing"):
        broker.check_token_expiry()
    assert broker._pull_position(None, "MES") is None
    assert broker._modify_order("1") is None
    assert broker.get_historical_account_value() == {}


def test_tradovate_login_failure_releases_lock(trad):
    for reply, code in [
        (response({"errorText": "Denied"}), 401),
        (response({"p-captcha": True, "p-time": 1}), 429),
        (response(status=503), 503),
    ]:
        broker = tv.Tradovate(dict(TV_CONFIG, IS_PAPER=False))
        tv.requests.request.side_effect = [reply, reply]
        assert broker._order_checkpoint_account_identity() is None
        with pytest.raises(tv.TradovateAPIError) as caught:
            broker._get_headers()
        assert caught.value.status_code == code
        assert not broker._tradovate_connecting and not broker._tradovate_connected


def test_tradovate_lookup_failures_and_backoff(trad, monkeypatch):
    for method in ["_get_account_info", "_get_user_info"]:
        tv.time.sleep.reset_mock()
        tv.requests.request.side_effect = [response([]), response(status=403)] + [response(status=429)] * 5
        for code in (None, 403, 429):
            with pytest.raises(tv.TradovateAPIError) as caught:
                getattr(trad, method)("token")
            assert caught.value.status_code == code
        assert tv.time.sleep.call_args_list == [call(10), call(20), call(40), call(80)]
    # The local limiter discards stale requests before applying jitter.
    tv.time.sleep.reset_mock()
    trad._request_times.clear()
    trad._rate_limit_per_minute = 1
    trad._request_times.extend([9900, 9995])
    tv.time.time.side_effect = [10000, 10056]
    monkeypatch.setattr("random.uniform", lambda *_: 0.1)
    trad._throttle_rest()
    tv.time.sleep.assert_called_once_with(55.1)
    assert list(trad._request_times) == [10056]


def test_tradovate_balance_cache_survives_rate_limit(trad):
    tv.requests.request.side_effect = [
        response(status=401),
        response(dict(totalCashValue=150, netLiq=125)),
    ] + [response(status=429)] * 5
    for now in (10000, 10001, 10100, 10101):
        tv.time.time.return_value = now
        assert trad._get_balances_at_broker(None, None) == (150, -25, 125)
    assert tv.requests.request.call_count == 7
    assert trad._balance_backoff_until == 10400
    assert tv.requests.request.call_args.kwargs["json"] == {"accountId": 17}
    # After losing the snapshot, a rate limit must surface instead of inventing zero cash.
    trad._cached_balances = None
    tv.requests.request.side_effect = [response(status=429)] * 5 + [response({})]
    for code in (429, None):
        with pytest.raises(tv.TradovateAPIError) as caught:
            trad._get_balances_at_broker(None, None)
        assert caught.value.status_code == code


def test_tradovate_contracts_and_positions(trad):
    positions = [{}, {"contractId": 7}, {"contractId": 8, "netPrice": 6000.5, "netPos": -2}]
    tv.requests.request.side_effect = [response(positions), response(status=404), response({"name": "ESZ6"})]
    (pos,) = trad._pull_positions("algo")
    assert (pos.asset.symbol, pos.asset.asset_type, pos.quantity, pos.avg_fill_price) == (
        "ESZ6",
        "future",
        -2,
        6000.5,
    )
    assert trad._get_contract_details(8)["name"] == "ESZ6"
    assert tv.requests.request.call_count == 3
    assert trad._resolve_tradovate_futures_symbol(Asset("ES.Z2026", "future")) == "ESZ6"
    assert trad._resolve_tradovate_futures_symbol(Asset("SPY")) == "SPY"
    assert trad._format_tradovate_contract("es") == "ES"
    assert trad._format_tradovate_contract("") == ""


def test_tradovate_http_errors_preserve_cause(trad):
    for method, args in [
        ("_pull_positions", ("algo",)),
        ("_pull_broker_all_orders", ()),
        ("_pull_broker_order", ("1",)),
        ("cancel_order", ("abc",)),
    ]:
        tv.requests.request.side_effect = [response("unavailable", 503)]
        with pytest.raises(tv.TradovateAPIError) as caught:
            getattr(trad, method)(*args)
        assert caught.value.status_code == 503
        assert isinstance(caught.value.original_exception, requests.HTTPError)


def tv_order(number=1, status="Working", **fields):
    return dict(id=number, contractId=3, action="Sell", orderQty=3, ordStatus=status, **fields)


def test_tradovate_parse_and_reconnect(trad):
    raw = tv_order(status="Filled", timestamp=1700000000000, avgPx=5210.5, cumQty=3)
    tv.requests.request.side_effect = [response(raw), response([tv_order(status="Pending")])]
    order = trad._pull_broker_order("1")
    assert order.is_filled() and order.filled_quantity == 3 and order.avg_fill_price == 5210.5
    parse = trad._parse_tradovate_timestamp
    assert order.filled_at == parse(1700000000) == parse("2023-11-14T22:13:20Z")
    assert parse(order.filled_at.replace(tzinfo=None)) == parse(order.filled_at)
    assert parse("   ") is parse({}) is None
    assert trad._parse_broker_order(tv_order(timestamp="bad"), "algo") is None
    assert trad._parse_broker_order(tv_order(status="Expired"), "algo").status == Order.OrderStatus.EXPIRED
    (reopened,) = trad._pull_all_orders("algo", None)
    assert reopened.is_active() and not trad._first_iteration


def test_tradovate_execution_ledger(trad):
    trad._fill_bootstrap_cutoff = datetime(2024, 1, 1, tzinfo=timezone.utc)
    fill = dict(orderId=1, id=4, qty=1, price=100)
    rows = [
        fill,
        fill,
        dict(fill, id=5, qty=2, price=103, timestamp="2024-01-02"),
        dict(fill, id=6, timestamp="bad"),
        dict(fill, id=7, timestamp="2023-01-01Z"),
        dict(fill, id=8, qty=0),
        dict(fill, id=9, price="nan"),
        dict(fill, id=10, qty="bad"),
        dict(fill, id=None),
        dict(fill, orderId=2),
    ]
    tv.requests.request.side_effect = [
        response(rows),
        response([]),
        response([]),
        response({}),
        response(status=503),
    ]
    assert trad._fetch_recent_fill_details("1") == (102, 3)
    order = trad._parse_broker_order(tv_order(status="Filled"), "algo")
    assert trad._extract_fill_details({"filledPrice": "nan", "filledQty": 2}, order) == (None, None)
    assert trad._extract_fill_details({"orderQty": 3}, order) == (102, 3)
    for key in (None, 2, 3):
        assert trad._fetch_recent_fill_details(key) == (None, None)


def test_tradovate_poll_routes_discovered_orders_through_stream(trad):
    trad.stream = trad._get_stream_object()
    trad.stream._run = Mock()
    trad._register_stream_events()
    trad._run_stream()
    trad.stream._run.assert_called_once()
    trad.sync_positions = Mock()
    trad._process_trade_event = Mock()
    rows = [
        tv_order(),
        tv_order(2, "Filled", avgFillPrice=12),
        tv_order(3, "PartialFill", avgFillPrice=10, filledQuantity=1),
        tv_order(4, "Cancelled"),
        tv_order(5, "Rejected", failureText="denied"),
        tv_order(6, "Expired"),
        {},
    ]
    tv.requests.request.side_effect = [response(rows), response([]), response(status=503)]
    trad.stream._process_queue_event(trad.POLL_EVENT, {})
    assert trad._active_broker_identifiers == {"1"}
    while not trad.stream._queue.empty():
        trad.stream._process_queue_event(*trad.stream._queue.get_nowait())
    events = trad._process_trade_event.call_args_list
    assert [event.args[1] for event in events] == [
        trad.NEW_ORDER,
        trad.FILLED_ORDER,
        trad.PARTIALLY_FILLED_ORDER,
        trad.CANCELED_ORDER,
        trad.ERROR_ORDER,
    ]
    assert events[1].kwargs["filled_quantity"] == 3
    assert events[2].kwargs["price"] == 10
    assert events[-1].kwargs["error"] == "denied"
    trad.do_polling()
    assert trad._active_broker_identifiers == {"1"}
    # A failed callback should leave the polling stream available for the next update.
    trad._process_trade_event.side_effect = [RuntimeError("subscriber"), None]
    for _ in range(2):
        trad.stream._process_queue_event(trad.NEW_ORDER, {"order": events[0].args[0]})
    assert trad._process_trade_event.call_count == 7


def test_tradovate_existing_and_missing_orders(trad):
    stored = [trad._parse_broker_order(tv_order(i), "algo") for i in range(1, 8)]
    trad.get_all_orders = Mock(return_value=stored)
    trad.stream, trad.sync_positions, trad._reconcile_cumulative_execution = Mock(), Mock(), Mock()
    rows = [
        tv_order(1, "Filled", avgFillPrice=12),
        tv_order(2, "Canceled"),
        tv_order(3, "Rejected", failureReason="risk"),
        tv_order(4, orderType="StopLimit", price=9, stopPrice=10),
    ]
    tv.requests.request.side_effect = [
        response(rows),
        response([]),
        response([dict(orderId=6, id=12, price=10, qty=3)]),
        response([dict(orderId=7, id=13, price=11, qty=1)]),
    ]
    trad.do_polling()
    # A repeated terminal observation must not be applied to an already settled order.
    stored[0].status = Order.OrderStatus.FILLED
    stored[0].add_transaction(12, 3)
    trad.get_all_orders.return_value = [stored[0]]
    tv.requests.request.side_effect = [response(rows[:1])]
    trad.do_polling()
    assert (stored[3].limit_price, stored[3].stop_price) == (9, 10)
    assert trad._reconcile_cumulative_execution.call_args_list == [
        call(stored[0], 3, 12, terminal=True, raw=rows[0]),
        call(stored[6], 1, 11, terminal=False),
    ]
    trad.stream.dispatch.assert_has_calls(
        [
            call(trad.CANCELED_ORDER, order=stored[1]),
            call(trad.ERROR_ORDER, order=stored[2], error_msg="risk"),
            call(trad.CANCELED_ORDER, order=stored[4]),
            call(trad.FILLED_ORDER, order=stored[5], price=10, filled_quantity=3),
        ],
        any_order=True,
    )


def test_tradovate_cancel_prunes_stale_orders(trad):
    active, stale = [trad._parse_broker_order(tv_order(i), "algo") for i in (1, 2)]
    tv.requests.request.side_effect = [
        response([{}, tv_order(), tv_order(2, "Filled")]),
        response(),
        response(),
    ]
    trad.cancel_orders = Mock()
    trad.cancel_open_orders("algo", [])
    trad.cancel_open_orders("algo", [active, stale])
    trad.cancel_orders.assert_called_once_with([active])
    assert stale.is_canceled()
    trad.stream = Mock()
    trad.cancel_order(active)
    trad.stream.dispatch.assert_called_once_with(trad.CANCELED_ORDER, order=active)
    trad.cancel_order("123")
    assert tv.requests.request.call_args.kwargs["json"]["orderId"] == 123
    with pytest.raises(ValueError):
        trad.cancel_order(None)
    trad._mark_order_inactive_locally(active, trad.FILLED_ORDER)
    assert active.is_filled()


def test_tradovate_submission(trad):
    for kind, prices in [
        ("Market", {}),
        ("Limit", dict(price=102)),
        ("Stop", dict(stopPrice=101)),
        ("StopLimit", dict(price=102, stopPrice=101)),
    ]:
        order = trad._parse_broker_order(tv_order(orderType=kind, **prices), "algo")
        trad._process_trade_event = Mock()
        tv.requests.request.side_effect = [response({"order": {"id": 77}})]
        assert trad._submit_order(order) is order
        assert order.identifier == "77" and order.status == Order.OrderStatus.SUBMITTED
        assert tv.requests.request.call_args.kwargs["json"] == dict(
            accountSpec="test",
            accountId=17,
            action="Sell",
            symbol="MESZ6",
            orderQty=3,
            orderType=kind,
            isAutomated=True,
            **prices,
        )
        trad._process_trade_event.assert_called_once_with(order, trad.NEW_ORDER)


def test_tradovate_submission_rejections(trad):
    tv.requests.request.side_effect = [
        response({"failureText": "Access is denied"}),
        response({"failureReason": "UnknownReason"}),
        response(status=403),
    ]
    asset = Asset("MES", "cont_future")
    asset.resolve_continuous_futures_contract = Mock(return_value="MESZ6")
    for _ in range(3):
        order = trad._submit_order(Order("algo", asset, 1, "buy"))
        assert order.status == Order.OrderStatus.ERROR
        assert tv.requests.request.call_args.kwargs["json"]["symbol"] == "MESZ6"
    asset.resolve_continuous_futures_contract.assert_called_with(year_digits=1)
    for field in ("trading_token", "account_spec"):
        setattr(trad, field, None)
        assert trad._submit_order(Order("algo", asset, 1, "buy")).status == Order.OrderStatus.ERROR
    for field, value in (("child_orders", [order]), ("order_type", Order.OrderType.TRAIL)):
        unsupported = Order("algo", asset, 1, "buy")
        setattr(unsupported, field, value)
        assert trad._submit_order(unsupported).status == Order.OrderStatus.ERROR
    assert tv.requests.request.call_count == 3


SYMBOL = "BTCUSDT"
KEYS = {"API_KEY": "sample-key", "API_SECRET": "test-secret"}


def success(data):
    return {"code": 0, "data": data}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(helpers, "time", SimpleNamespace(time=lambda: 1000.5, sleep=Mock()))
    monkeypatch.setattr(helpers, "os", SimpleNamespace(urandom=lambda size: bytes(size)))
    client = helpers.BitUnixClient("key", "secret", timeout=3)
    client.session = Mock()
    client.session.request.return_value = response(success({}))
    return client


def test_bitunix_retry_rebuilds_session_only_for_reads(client, monkeypatch):
    first = client.session
    first.request.side_effect = requests.Timeout()
    replacement = Mock()
    replacement.request.return_value = response(success({"available": "25"}))
    monkeypatch.setattr(requests, "Session", Mock(return_value=replacement))
    assert client.get_account()["data"]["available"] == "25"
    first.close.assert_called_once()
    assert replacement.mount.call_count == 2
    helpers.time.sleep.assert_called_once_with(client.get_retry_backoffs[0])
    client._reset_session(first)
    assert client.session is replacement
    client.get_retry_backoffs = ()
    replacement.request.side_effect = requests.ConnectionError()
    with pytest.raises(requests.ConnectionError):
        client.get_positions()
    replacement.close.assert_called_once()
    with pytest.raises(requests.ConnectionError):
        client.close_all_position(SYMBOL)
    assert replacement.request.call_count == 3


def test_bitunix_signed_request_body_and_amendment(client):
    client.place_order(
        SYMBOL,
        "SELL",
        "LIMIT",
        1e-7,
        120,
        80,
        100,
        "ref",
        position_mode="ONE_WAY",
        positionId="abc",
        reduceOnly=True,
    )
    wire = client.session.request.call_args.kwargs
    assert json.loads(wire["data"]) == dict(
        symbol=SYMBOL,
        side="SELL",
        orderType="LIMIT",
        qty="0.0000001",
        tpPrice="120",
        slPrice="80",
        price="100",
        clientId="ref",
        reduceOnly=True,
    )
    assert wire["headers"]["timestamp"] == "1000500"
    assert wire["headers"]["nonce"] == "00" * 16
    # The signature must cover the exact bytes sent, including the decimal formatting.
    message = "00" * 16 + "1000500" + "key" + wire["data"]
    digest = hashlib.sha256(message.encode()).hexdigest()
    assert wire["headers"]["sign"] == hashlib.sha256((digest + "secret").encode()).hexdigest()
    assert client._sign({"b": 2, "a": 1}, None, "n", "t") == client._sign({"a": 1, "b": 2}, None, "n", "t")
    client.place_order(SYMBOL, "BUY", "MARKET", 2)
    assert json.loads(client.session.request.call_args.kwargs["data"])["tradeSide"] == "OPEN"
    with pytest.raises(ValueError, match="Conflicting"):
        client.modify_order(1, SYMBOL, qty=2, quantity=3)
    client.modify_order(1, SYMBOL, qty=2, quantity="2.0", price=1e-5)
    assert json.loads(client.session.request.call_args.kwargs["data"]) == {
        "orderId": "1",
        "symbol": SYMBOL,
        "qty": "2.0",
        "price": "0.00001",
    }


def test_bitunix_cancel_filters_unrelated_failures(client):
    request = client.session.request
    request.side_effect = [
        response(success({"failureList": [{"orderId": "other"}]})),
        response(success({"failureList": [{"orderId": 2}]})),
        response(success({"failureList": ["1"]})),
        response({"code": 8}),
    ]
    assert client.cancel_order(SimpleNamespace(identifier=1, asset=Asset(SYMBOL)))["code"] == 0
    assert json.loads(request.call_args.kwargs["data"]) == {"symbol": SYMBOL, "orderList": [{"orderId": "1"}]}
    with pytest.raises(RuntimeError, match="rejected"):
        client.cancel_orders(SYMBOL, [1, 2])
    with pytest.raises(RuntimeError, match="rejected"):
        client.cancel_order(SYMBOL, 1)
    with pytest.raises(RuntimeError, match="failed"):
        client.cancel_order(order_id="1", symbol=SYMBOL)
    for kwargs in ({"symbol": SYMBOL}, {"order_id": 1}):
        with pytest.raises(ValueError):
            client.cancel_order(**kwargs)
    for args in (("", [1]), (SYMBOL, [])):
        with pytest.raises(ValueError):
            client.cancel_orders(*args)


HISTORY = dict(symbol=SYMBOL, startTime=1, endTime=2, skip=0, limit=10)
ORDER_FILTER = dict(HISTORY, orderId="o", clientId="c", status="NEW")


QUERY_PARAMETERS = [
    ("get_account", (), "account", {"marginCoin": "USDT"}),
    ("get_positions", (), "position/get_pending_positions", {}),
    ("get_position_mode", (), "account/position_mode", {}),
    (
        "get_leverage_and_margin_mode",
        (SYMBOL,),
        "account/get_leverage_margin_mode",
        dict(symbol=SYMBOL, marginCoin="USDT"),
    ),
    ("get_depth", (SYMBOL, "5"), "market/depth", dict(symbol=SYMBOL, limit="5")),
    (
        "get_kline",
        (SYMBOL, "1m", 1, 2, 5, "MARK"),
        "market/kline",
        dict(symbol=SYMBOL, interval="1m", startTime=1, endTime=2, limit=5, type="MARK"),
    ),
    ("get_tickers", (SYMBOL,), "market/tickers", dict(symbols=SYMBOL)),
    ("get_trading_pairs", (SYMBOL,), "market/trading_pairs", dict(symbols=SYMBOL)),
    ("get_position_tiers", (SYMBOL,), "position/get_position_tiers", dict(symbol=SYMBOL)),
    (
        "get_history_positions",
        (SYMBOL, "p", 1, 2, 0, 10),
        "position/get_history_positions",
        dict(HISTORY, positionId="p"),
    ),
    (
        "get_history_trades",
        (SYMBOL, "o", "p", 1, 2, 0, 10),
        "trade/get_history_trades",
        dict(HISTORY, orderId="o", positionId="p"),
    ),
    (
        "get_history_orders",
        (SYMBOL, "o", "c", "NEW", "LIMIT", 1, 2, 0, 10),
        "trade/get_history_orders",
        dict(ORDER_FILTER, type="LIMIT"),
    ),
    ("get_pending_orders", (SYMBOL, "o", "c", "NEW", 1, 2, 0, 10), "trade/get_pending_orders", ORDER_FILTER),
    ("get_order_detail", ("o", "c"), "trade/get_order_detail", dict(orderId="o", clientId="c")),
    (
        "get_pending_positions",
        (SYMBOL, "p"),
        "position/get_pending_positions",
        dict(symbol=SYMBOL, positionId="p"),
    ),
    (
        "get_pending_tpsl_orders",
        (SYMBOL, "p", "BUY", 0, 10),
        "tpsl/get_pending_orders",
        dict(symbol=SYMBOL, positionId="p", side="BUY", skip=0, limit=10),
    ),
    *[
        ("get_" + name, (SYMBOL,), "market/" + name, dict(symbol=SYMBOL))
        for name in ("funding_rate", "index_price", "mark_price", "open_interest")
    ],
]


ACTION_PAYLOADS = [
    (
        "adjust_position_margin",
        (SYMBOL, "5", "USDT", "LONG", "p"),
        dict(symbol=SYMBOL, amount="5", marginCoin="USDT", side="LONG", positionId="p"),
    ),
    ("change_leverage", (SYMBOL, 3), dict(symbol=SYMBOL, leverage=3, marginCoin="USDT")),
    ("change_margin_mode", (SYMBOL, "CROSS"), dict(symbol=SYMBOL, marginMode="CROSS", marginCoin="USDT")),
    ("change_position_mode", ("HEDGE",), dict(positionMode="HEDGE")),
    ("batch_order", ([{"qty": "3"}],), dict(orders=[{"qty": "3"}])),
    ("cancel_all_orders", (), {}),
    ("close_all_position", (SYMBOL,), dict(symbol=SYMBOL)),
    ("flash_close_position", ("p", "BUY"), dict(positionId="p", side="BUY")),
]


def test_bitunix_endpoint_parameters(client):
    for method, args, endpoint, params in QUERY_PARAMETERS:
        fetch = getattr(client, method)
        assert fetch(*args) == success({})
        wire = client.session.request.call_args.kwargs
        assert wire["url"] == client.BASE_URL + "/api/v1/futures/" + endpoint
        assert (wire["method"], wire["timeout"], wire["params"]) == ("GET", 3, params)
        if method.startswith(("get_history", "get_pending", "get_order_detail")):
            fetch()
            assert client.session.request.call_args.kwargs["params"] == {}

    for method, args, body in ACTION_PAYLOADS:
        getattr(client, method)(*args)
        wire = client.session.request.call_args.kwargs
        assert wire["method"] == "POST" and wire["url"].endswith("/" + method)
        assert json.loads(wire["data"]) == body


@pytest.fixture
def market():
    source = BitunixData(SimpleNamespace(**KEYS))
    source.client = Mock(spec=helpers.BitUnixClient)
    source.get_datetime = Mock(return_value=datetime(2024, 1, 1, tzinfo=timezone.utc))
    return source


def test_bitunix_symbols_and_quotes(market):
    for config in ({}, SimpleNamespace()):
        with pytest.raises(ValueError, match="API_KEY"):
            BitunixData(config)
    assert market.session is market.client.session
    assert market._spot_pair_symbol("btc-usdt", "USDT") == SYMBOL
    assert market._normalize_futures_symbol("btc", "usdt") == SYMBOL
    assert market._normalize_futures_symbol("btc/usdt:usdt", "usdt") == SYMBOL
    assert market.get_chains("BTC", exchange="test") == {"Multiplier": 1, "Exchange": "test", "Chains": {}}
    ticker = dict(symbol=SYMBOL, lastPrice="99", bid="97", ask="101", baseVol="400")
    market.client.get_tickers.side_effect = [
        success([{"symbol": "ETHUSDT"}, ticker]),
        success({"last": "88"}),
        TimeoutError(),
        success([]),
    ]
    market.client.get_depth.side_effect = [
        success({"bids": [["98", "2"]], "asks": [["100", "3"]]}),
        success({}),
        TimeoutError(),
        None,
    ]
    market.client.get_funding_rate.side_effect = [
        success({"markPrice": "77", "lastPrice": "60"}),
        success({"lastPrice": "76"}),
        None,
        ValueError(),
    ]
    quote = market.get_quote(("btc", "usdt"))
    assert (quote.price, quote.bid, quote.ask, quote.bid_size, quote.ask_size, quote.volume) == (
        99,
        98,
        100,
        2,
        3,
        400,
    )
    market.client.get_depth.assert_called_once_with(SYMBOL, limit="1")
    assert market.get_quote("btc").price == 88
    assert market.get_quote(Asset(SYMBOL, "crypto_future")).price == 77
    assert market.get_quote("btc").price == 76
    assert market.get_last_price("btc") is market.get_last_price("btc") is None


def test_bitunix_intervals_and_incomplete_windows(market):
    for label, interval in zip(
        ["1 minute", "3min", "5 minute", "15m", "30", "1 hour", "2hour", "4h", "D"],
        ["1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "1d"],
    ):
        assert market._parse_source_timestep(label) == interval
        assert market.supports_native_timestep(interval)
    assert not market.supports_native_timestep("week")
    with pytest.raises(ValueError, match="interval"):
        market.get_historical_prices("btc", 1, "week")

    market.client.get_kline.return_value = {"code": 8}
    with pytest.raises(ValueError, match="no 1m bars"):
        market.get_historical_prices("btc", 2, "1m")
    assert market.client.get_kline.call_count == 4
    market.client.get_kline.return_value = success(
        [{"time": int(market.get_datetime().timestamp() * 1000), "close": "5"}]
    )
    with pytest.raises(ValueError, match="only 1 of 2"):
        market.get_historical_prices("btc", 2, "1m")
    market.client.get_kline.side_effect = TimeoutError()
    assert market.get_historical_prices("btc", 1, "1m") is None


def test_bitunix_candles_paginate_keep_latest_revision_and_trim(market):
    end = int(market.get_datetime().timestamp() * 1000) - 60000

    def bar(offset, price):
        return dict(t=end - offset * 60000, o="9", h="12", l="7", c=str(price), baseVol="5")

    market.client.get_kline.side_effect = [success([bar(2, 8), bar(1, 9)]), success([bar(0, 11), bar(1, 10)])]
    bars = market.get_historical_prices("BTC", 2, "minute", timeshift=1)
    assert bars.df.close.tolist() == [10, 11]
    assert bars.df.volume.tolist() == [5, 5]
    assert bars.df.index.is_monotonic_increasing and bars.df.index.is_unique
    assert market.client_symbols == {SYMBOL}
    assert market.client.get_kline.call_args.kwargs["start_time"] == end - 60000
    assert market.client.get_kline.call_args.kwargs["end_time"] == end + 1
    market.client.get_kline.side_effect = [success([{"time": end, "close": "15"}])]
    sparse = market.get_historical_prices(Asset(SYMBOL, "crypto_future"), 1, timeshift=timedelta(minutes=1))
    assert sparse.df.close.iloc[0] == 15 and sparse.df.volume.iloc[0] == 0


PAIR = dict(
    symbol=SYMBOL,
    base="BTC",
    quote="USDT",
    basePrecision=3,
    quotePrecision=2,
    minTradeVolume="0.002",
    minNotional="5",
    maxLeverage="50.0",
)
LONG = dict(symbol=SYMBOL, positionId="L", side="LONG", qty="2", avgOpenPrice="100", positionMode="HEDGE")
SHORT = dict(LONG, positionId="S", side="SHORT", qty="1", avgOpenPrice="110")


def perpetual():
    return Asset(SYMBOL, Asset.AssetType.CRYPTO_FUTURE)


@pytest.fixture
def bit(monkeypatch):
    monkeypatch.setattr(bx, "time", SimpleNamespace(time=lambda: 1000))
    broker = bx.Bitunix(KEYS, connect_stream=False)
    api = Mock(spec=helpers.BitUnixClient)
    api.get_trading_pairs.return_value = success([PAIR])
    api.get_positions.return_value = success([LONG, SHORT])
    api.get_position_mode.return_value = success({"positionMode": "HEDGE"})
    api.place_order.return_value = success({"orderId": "test"})
    broker.api = api
    broker._process_trade_event = Mock()
    return broker


def test_bitunix_account_and_clock(bit):
    with pytest.raises(ValueError, match="API_KEY"):
        bx.Bitunix({})
    broker = bx.Bitunix(dict(KEYS, ACCOUNT_NUMBER=123), connect_stream=False)
    assert broker._order_checkpoint_account_identity()["account_id"] == "123"
    assert broker.data_source.client is broker.api
    key_identity = bx.Bitunix(KEYS, connect_stream=False)._order_checkpoint_account_identity()
    assert key_identity["key_fingerprint"] == bit._checkpoint_key_fingerprint
    assert bit._order_checkpoint_account_identity()["key_fingerprint"] == bit._checkpoint_key_fingerprint
    bit._checkpoint_key_fingerprint = None
    assert bit._order_checkpoint_account_identity() is None
    assert bit.get_quote_asset().symbol == "USDT"
    assert bit.quote_assets == {bit.get_quote_asset()}
    assert bit.is_market_open() and bit.get_timestamp() == 1000
    assert bit.get_time_to_open() == 0 and bit.get_time_to_close() == float("inf")
    assert bit.get_historical_account_value() == {}
    assert bit._parse_source_timestep("hour") == "1h"
    assert bit._parse_source_timestep("unknown") == "1m"


def test_bitunix_contract_rules_cache_only_valid_responses(bit):
    assert bit._normalize_symbol(None) == ""
    spec = bit.get_contract_spec("btc/usdt:usdt")
    assert (spec.base, spec.quote, spec.settle, spec.quantity_unit) == ("BTC", "USDT", "USDT", "base")
    rules = bit.get_order_size_rules(perpetual())
    assert rules == dict(
        min_quantity=Decimal(".002"),
        quantity_step=Decimal(".001"),
        price_step=Decimal(".01"),
        min_notional=5,
        max_leverage=50,
        quantity_unit="base",
        contract_size=None,
    )
    assert bit.get_order_size_rules("BTC-USDT") == rules
    assert bit.api.get_trading_pairs.call_count == 2
    bit.api.get_trading_pairs.side_effect = [None, success([])]
    for _ in range(2):
        with pytest.raises(LumibotBrokerAPIError, match="metadata"):
            bit.get_contract_spec(SYMBOL)
    bit._trading_pair_rules.clear()
    bit.api.get_trading_pairs.side_effect = [
        None,
        success([dict(PAIR, basePrecision=-1)]),
        success([dict(PAIR, minTradeVolume="0")]),
        success([dict(PAIR, maxLeverage="bad", minTradeAmount="0")]),
    ]
    for _ in range(3):
        with pytest.raises(LumibotBrokerAPIError, match="rules"):
            bit.get_order_size_rules(SYMBOL)
    rules = bit.get_order_size_rules(SYMBOL)
    assert rules["min_notional"] is rules["max_leverage"] is None


def test_bitunix_equity_and_position_snapshots(bit):
    bit.api.get_account.return_value = success(
        dict(available="80", frozen="5", margin="15", crossUnrealizedPNL="-6", isolationUnrealizedPNL="1")
    )
    assert bit._get_balances_at_broker(None, "algo") == (80, 310, 95)
    with pytest.raises(ValueError, match="Multiple positions"):
        bit._pull_position("algo", perpetual())


@pytest.mark.xfail(
    strict=True,
    reason="Known Bitunix defect: _get_balances_at_broker returns fabricated zero balances instead of raising when get_account returns None.",
)
def test_bitunix_balances_fail_loudly_when_account_unavailable(bit):
    bit.api.get_account.return_value = None
    with pytest.raises(LumibotBrokerAPIError):
        bit._get_balances_at_broker(None, "algo")


def test_bitunix_position_lookup_and_damaged_snapshots(bit):
    short = bit._pull_position("algo", perpetual(), position_side="SHORT", position_id="S")
    assert (short.quantity, short.avg_fill_price) == (-1, 110)
    assert bit._pull_position("algo", perpetual(), position_id="missing") is None
    assert bit._get_close_position_id(SYMBOL, "LONG") == "L"
    bit.api.get_positions.return_value = success([dict(LONG, positionMode="ONE_WAY"), dict(SHORT, qty=0)])
    (position,) = bit._pull_positions("algo")
    assert position.position_side is None and position.quantity == 2
    # A damaged snapshot must raise even if the first row looked valid.
    for payload in [
        None,
        success({}),
        success([None]),
        success([{}]),
        success([dict(LONG, side="bad")]),
        success([dict(LONG, qty="NaN")]),
        success([LONG, LONG]),
        success([dict(LONG, avgOpenPrice="invalid")]),
    ]:
        bit.api.get_positions.return_value = payload
        with pytest.raises(LumibotBrokerAPIError):
            bit._pull_positions("algo")


def test_bitunix_close_fraction_each_hedge_leg(bit):
    bit.sync_positions(SimpleNamespace(name="algo"))
    bit.submit_order = Mock(side_effect=lambda order: order)
    closed = bit.close_position("algo", perpetual(), fraction=0.5)
    assert {(o.position_id, o.side, o.quantity, o.reduce_only) for o in closed} == {
        ("L", "sell", 1, True),
        ("S", "buy", 0.5, True),
    }
    assert bit.close_position("algo", perpetual(), position_id="other") is None
    with pytest.raises(ValueError, match="fraction"):
        bit.close_position("algo", perpetual(), fraction=2, position_id="S")
    bit.api.flash_close_position.side_effect = [success({}), None]
    bit.api.get_positions.return_value = success([LONG, SHORT, dict(LONG, symbol="SOLUSDT", positionId=None)])
    bit.sell_all("algo", cancel_open_orders=False)
    assert bit.api.flash_close_position.call_args_list == [
        call(position_id="L", side="SELL"),
        call(position_id="S", side="BUY"),
    ]


def test_bitunix_submit_bracket_quantizes_prices_and_leverage(bit):
    order = Order(
        "algo",
        perpetual(),
        1.2349,
        "buy",
        limit_price=100.129,
        secondary_limit_price=110.567,
        secondary_stop_price=90.349,
        secondary_stop_limit_price=90.123,
        order_class=Order.OrderClass.BRACKET,
        custom_params={"leverage": 4, "clientId": "ref"},
    )
    bit.api.change_leverage.return_value = success({})
    assert bit._submit_order(order) is order
    bit.api.place_order.assert_called_once_with(
        symbol=SYMBOL,
        orderType="LIMIT",
        side="BUY",
        tradeSide="OPEN",
        position_mode="HEDGE",
        qty="1.234",
        price="100.12",
        clientId="ref",
        take_profit_price="110.56",
        stop_loss_price="90.34",
        slOrderPrice="90.12",
        slOrderType="LIMIT",
    )
    assert order.position_side == "long" and order.identifier == "test"
    assert order.status == Order.OrderStatus.SUBMITTED and bit.current_leverage[SYMBOL] == 4
    bit._process_trade_event.assert_called_once_with(order, bit.NEW_ORDER)
    with pytest.raises(NotImplementedError):
        bit._submit_orders([order])


def test_bitunix_hedged_and_one_way_closes(bit):
    order = Order("algo", perpetual(), 1, "sell", position_side="long", position_id="L")
    bit._submit_orders([order])
    payload = bit.api.place_order.call_args.kwargs
    assert payload["reduceOnly"] and payload["tradeSide"] == "CLOSE"
    assert (payload["side"], payload["positionId"]) == ("BUY", "L")
    assert bit._read_position_mode() == "HEDGE"
    bit.api.get_position_mode.assert_called_once()
    bit.api.change_position_mode.side_effect = [None, success({})]
    with pytest.raises(LumibotBrokerAPIError):
        bit.set_position_mode(True)
    bit.set_position_mode(False)
    bit.api.get_position_mode.return_value = {"code": 9}
    bit.api.get_positions.return_value = success([dict(SHORT, positionMode="ONE_WAY")])
    close = bit._submit_order(Order("algo", perpetual(), 1, "buy", reduce_only=True))
    assert close.position_id == "S" and close.position_side is None
    payload = bit.api.place_order.call_args.kwargs
    assert payload["side"] == "BUY" and "positionId" not in payload and payload["position_mode"] == "ONE_WAY"
    bit.api.get_positions.side_effect = [None, success([]), success([dict(SHORT, positionMode=None)])]
    for reduce_only in (True, True, True, False):
        rejected = bit._submit_order(Order("algo", perpetual(), 1, "buy", reduce_only=reduce_only))
        assert rejected.status == Order.OrderStatus.ERROR
    assert bit.api.place_order.call_count == 2


def test_bitunix_rejections_and_uncertain_submissions(bit):
    orders = [
        Order("algo", Asset("ABC"), 1, "buy"),
        Order("algo", perpetual(), 0.001, "sell"),
        Order("algo", perpetual(), 1, "sell", limit_price=0.001),
        Order("algo", perpetual(), 1, "buy", stop_price=50),
    ]
    for attr, value in [
        ("order_class", Order.OrderClass.OCO),
        ("secondary_stop_limit_price", 5),
        ("secondary_trail_percent", 0.1),
        ("secondary_stop_price", 0.001),
    ]:
        order = Order("algo", perpetual(), 1, "buy")
        setattr(order, attr, value)
        orders.append(order)
    for invalid in orders:
        assert bit._submit_order(invalid).status == Order.OrderStatus.ERROR
    for child in (
        Order("algo", perpetual(), 1, "sell", trail_price=5),
        Order("algo", perpetual(), 1, "sell"),
    ):
        entry = Order("algo", perpetual(), 1, "buy", order_class="oto", child_orders=[child])
        assert bit._submit_order(entry).status == Order.OrderStatus.ERROR
    stop = Order("algo", perpetual(), 1, "sell", stop_price=80)
    assert bit._attached_exits(
        Order("algo", perpetual(), 1, "buy", order_class="oto", child_orders=[stop])
    ) == (None, 80, None)
    bit.api.place_order.assert_not_called()
    # Once a request has been sent, a timeout leaves its outcome unknown.
    bit.stream = Mock()
    bit.api.place_order.side_effect = [{"code": 9, "msg": "rejected"}, success({}), requests.Timeout()]
    bit.api.change_leverage.side_effect = [None, ValueError(), None]
    for status in (Order.OrderStatus.ERROR, Order.OrderStatus.ERROR, Order.OrderStatus.UNKNOWN):
        order = Order("algo", perpetual(), 2, "sell", custom_params={"client_order_id": "abc", "leverage": 2})
        assert bit._submit_order(order).status == status
    assert order.submission_outcome == {"broker_state_certainty": "unknown", "client_order_id": "abc"}
    assert order in bit._unprocessed_orders
    assert bit.stream.dispatch.call_count == 2 and bit.api.place_order.call_count == 3


def test_bitunix_amend_and_cancel_require_acknowledgment(bit):
    order = Order("algo", perpetual(), 1, "buy", limit_price=100, identifier="1")
    bit.api.modify_order.side_effect = [success({}), None, TimeoutError()]
    bit._modify_order(order, limit_price=90.129, quantity=2.1239)
    bit.api.modify_order.assert_called_once_with(order_id="1", symbol=SYMBOL, price="90.12", qty="2.123")
    with pytest.raises(ValueError):
        bit._modify_order(order, limit_price=10, price=11)
    for changes in [
        dict(stop_price=20),
        dict(price=0.001),
        dict(quantity=0.001),
        dict(quantity=3),
        dict(price=55),
    ]:
        with pytest.raises(LumibotBrokerAPIError):
            bit._modify_order(order, **changes)
    assert float(order.limit_price) == 90.12 and float(order.quantity) == 2.123
    order.identifier = None
    with pytest.raises(LumibotBrokerAPIError, match="order ID"):
        bit._modify_order(order, price=88)
    order.identifier = "1"
    bit.api.cancel_order.side_effect = [
        TimeoutError(),
        None,
        success({"failureList": ["1"]}),
        success({"failureList": [{"orderId": 1}]}),
        success({"failureList": ["2"]}),
    ]
    for _ in range(4):
        with pytest.raises(LumibotBrokerAPIError):
            bit.cancel_order(order)
        assert bit._process_trade_event.call_args.args == (order, bit.ERROR_ORDER)
    assert bit.cancel_order(order)["code"] == 0
    bit._process_trade_event.assert_called_with(order, bit.CANCELED_ORDER)
    bit.api.cancel_order.assert_called_with(order_id="1", symbol=SYMBOL)
    order.identifier = None
    assert bit.cancel_order(order) is None


def bx_order(oid="1", status="NEW", **changes):
    row = dict(symbol=SYMBOL, orderId=oid, status=status, orderType="MARKET", side="BUY", qty="3")
    return {**row, **changes}


def test_bitunix_query_and_parse_hedge_orders(bit):
    row = bx_order()
    bit.api.get_order_detail.side_effect = [success(row), None, TimeoutError()]
    assert [bit._pull_broker_order("1") for _ in range(3)] == [row, None, None]
    for method, endpoint, key in [
        (bit.get_history_orders, bit.api.get_history_orders, "list"),
        (bit.get_pending_tpsl_orders, bit.api.get_pending_tpsl_orders, "tpslList"),
        (bit._pull_broker_all_orders, bit.api.get_pending_orders, "orderList"),
    ]:
        endpoint.side_effect = [success([row]), success({key: [row]}), None, TimeoutError()]
        assert [method("btc/usdt") for _ in range(4)] == [[row], [row], [], []]
        endpoint.assert_called_with(symbol=SYMBOL)

    row = bx_order(
        status="PARTIALLY_FILLED_",
        tradeSide="CLOSE",
        positionId=8,
        orderType="LIMIT",
        price="111",
        tradeQty="2",
        quoteQty="205",
        avgPrice="NaN",
        avgFillPrice="bad",
        dealPrice=False,
        time=1700000000000,
        leverage="3.0",
    )
    order = bit._parse_broker_order(row, "algo")
    assert order.status == Order.OrderStatus.PARTIALLY_FILLED
    assert (order.position_side, order.position_id, order.side, order.reduce_only) == (
        "long",
        "8",
        "sell",
        True,
    )
    assert (order.limit_price, order.avg_fill_price, order.filled_quantity) == (111, 102.5, 2)
    assert order.asset.leverage == 3 and order.broker_create_date.timestamp() == 1700000000
    filled = bit._parse_broker_order(
        bx_order(status="FILLED", tradeQty="3", price="99", leverage="bad"), "algo"
    )
    assert filled.avg_fill_price == 99 and filled.asset.leverage == 1
    for status, expected in {
        "PENDING_CANCEL": Order.OrderStatus.CANCELLING,
        "REJECTED": Order.OrderStatus.ERROR,
        "unexpected": Order.OrderStatus.UNKNOWN,
    }.items():
        assert bit._map_status_from_bitunix(status) == expected
    assert bit._parse_broker_order(bx_order(qty="bad"), "algo") is None
    assert bit._parse_broker_order({}, "algo") is None


def test_bitunix_poll_reconciles_fills_and_checks_disappearing_orders(bit):
    stored = [bit._parse_broker_order(bx_order(str(i)), "algo") for i in range(1, 6)]
    rows = [
        bx_order("1", "CANCELED", tradeQty=1, avgPrice="99"),
        bx_order("2", "REJECTED", msg="risk"),
        bx_order("3", "FILLED", tradeQty=3, avgPrice="101"),
        bx_order("4", "EXPIRED"),
        bx_order("6", "PARTIALLY_FILLED", tradeQty=1, avgPrice="100"),
        bx_order("7"),
        {},
    ]
    bit.api.get_pending_orders.return_value = success(rows)
    bit.sync_positions = Mock()
    bit.get_all_orders = bit.get_tracked_orders = Mock(return_value=stored)
    bit._refresh_missing_active_order_from_broker = Mock()
    bit._reconcile_cumulative_execution = Mock()
    bit._process_new_order = Mock(side_effect=lambda o: o)
    bit._process_broker_synced_order = Mock()
    bit.stream = bit._get_stream_object()
    bit.stream._run = Mock()
    bit._register_stream_events()
    bit._run_stream()
    bit.stream._run.assert_called_once()
    bit.stream._process_queue_event(bit.POLL_EVENT, {})
    assert bit._process_broker_synced_order.call_args.args[0].identifier == "7"
    bit._refresh_missing_active_order_from_broker.assert_called_once_with(
        stored[4], bit._strategy_name, broker_order_count=len(rows)
    )
    reconcile = bit._reconcile_cumulative_execution
    reconcile.assert_any_call(stored[0], 1, 99, raw=rows[0])
    reconcile.assert_any_call(stored[2], 3, 101, terminal=True, raw=rows[2])
    assert reconcile.call_args.kwargs["terminal"] is False
    assert stored[3].status == Order.OrderStatus.EXPIRED
    while not bit.stream._queue.empty():
        bit.stream._process_queue_event(*bit.stream._queue.get_nowait())
    assert stored[1].status == Order.OrderStatus.ERROR
    bit._process_trade_event.assert_any_call(stored[0], bit.CANCELED_ORDER)
    bit.stream._process_queue_event(bit.NEW_ORDER, dict(order=stored[2]))
    bit.stream._process_queue_event(bit.FILLED_ORDER, dict(order=stored[2], price=101, filled_quantity=3))
    bit._process_trade_event.assert_called_with(stored[2], bit.FILLED_ORDER, price=101, filled_quantity=3)


def test_bitunix_direct_fill_observation_is_idempotent(bit):
    order = bit._parse_broker_order(bx_order(), "algo")
    observed = bit._parse_broker_order(bx_order(status="FILLED", tradeQty="3", avgPrice="101"), "algo")
    bit._apply_direct_order_observation(order, observed)
    count = bit._process_trade_event.call_count
    bit._apply_direct_order_observation(order, observed)
    assert count == bit._process_trade_event.call_count == 1
    assert bit._process_trade_event.call_args.kwargs["price"] == 101


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="Bitunix uses the first ticker even if it belongs to a different symbol",
)
def test_bitunix_unrelated_ticker_is_not_used_as_quote(market):
    market.client.get_tickers.return_value = success([dict(symbol="ETHUSDT", lastPrice="25")])
    market.client.get_depth.return_value = success({})
    market.client.get_funding_rate.return_value = success({"markPrice": "101"})
    assert market.get_quote("BTC").price == 101


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="Tradovate retries a 401 with the same token before its scheduled renewal",
)
def test_tradovate_unauthorized_request_refreshes_unexpired_token(trad):
    attempts = []

    def route(url, headers, **kwargs):
        if url.endswith("/auth/accesstokenrequest"):
            return response(dict(accessToken="replacement", mdAccessToken="md"))
        if not url.endswith("/cashBalance/getcashbalancesnapshot"):
            pytest.fail(f"Unexpected endpoint {url}")
        attempts.append(headers["Authorization"])
        if len(attempts) == 1:
            return response(status=401)
        return response(dict(totalCashValue=80, netLiq=100))

    tv.requests.request.side_effect = route
    assert trad._get_balances_at_broker(None, None) == (80, 20, 100)
    assert attempts == ["Bearer token", "Bearer replacement"]
