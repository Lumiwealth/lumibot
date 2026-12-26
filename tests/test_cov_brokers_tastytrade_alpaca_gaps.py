"""Coverage gap tests for Tastytrade and Alpaca brokers, events, and helpers."""

from __future__ import annotations

import json
import sys
import threading
import types
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

import lumibot.brokers.alpaca as alpaca_mod
from lumibot.brokers.alpaca import Alpaca, _LazyAlpacaDataSource
from lumibot.brokers.tastytrade import Tastytrade, _id, _is_in_flight_row
from lumibot.brokers.tastytrade_events import TastytradeAccountEvents
from lumibot.data_sources.exceptions import InvalidBars
from lumibot.entities import Asset, Order
from lumibot.tools import alpaca_history
from lumibot.tools.alpaca_helpers import sanitize_base_and_quote_asset
from lumibot.tools.tastytrade_helpers import (
    TastytradeClient,
    TastytradeError,
    TastytradeSubmissionUncertain,
    _extract_error_code,
    _future_expiration_from_symbol,
    _parse_date,
    _retry_after_seconds,
    asset_for,
    format_occ_option_symbol,
    normalize_future_symbol,
    parse_tastytrade_option_symbol,
    parse_timestamp,
    positive,
    require_number,
    sandbox_mode,
)


# ---------------------------------------------------------------------------
# Shared Helpers
# ---------------------------------------------------------------------------


def _make_tastytrade_broker(*, account="5WT00001", sandbox=True, client=None, enable_stream=True):
    if client is None:
        client = MagicMock()
        client.sandbox = sandbox
        client.streamer_url = "wss://streamer.cert.tastyworks.com"
        client.access_token.return_value = "tok-123"
        client.request_paginated.return_value = [
            {"account": {"account-number": account, "is-closed": False}}
        ]
    data_source = MagicMock()
    data_source.symbol.side_effect = lambda a: (
        f"{a.symbol:<6}{a.expiration:%y%m%d}{str(a.right)[0].upper()}{int(Decimal(str(a.strike)) * 1000):08d}"
        if a.asset_type == Asset.AssetType.OPTION
        else (f"/{a.symbol}" if a.asset_type == Asset.AssetType.FUTURE else a.symbol)
    )
    broker = Tastytrade(
        {"ACCOUNT_NUMBER": account, "IS_SANDBOX": sandbox, "REFRESH_TOKEN": "r", "CLIENT_SECRET": "s"},
        data_source=data_source,
        connect_stream=False,
        trading_client=client,
        start_orders_thread=False,
        enable_account_stream=enable_stream,
    )
    broker._contracts = data_source
    return broker, client


def _make_alpaca_broker(*, config=None, trading_client=None, data_source=None):
    cfg = config if config is not None else {"API_KEY": "ak", "API_SECRET": "as", "PAPER": True}
    api = trading_client if trading_client is not None else MagicMock()
    ds = data_source if data_source is not None else MagicMock()
    broker = Alpaca(
        cfg,
        connect_stream=False,
        data_source=ds,
        start_orders_thread=False,
        trading_client=api,
    )
    return broker, api, ds


def _tt_order_row(
    oid="1001",
    *,
    account="5WT00001",
    status="Live",
    order_type="Limit",
    price="100.00",
    stop_trigger=None,
    tif="Day",
    symbol="AAPL",
    instrument_type="Equity",
    action="Buy to Open",
    qty="10",
    fills=None,
    extra=None,
):
    row = {
        "id": oid,
        "account-number": account,
        "status": status,
        "order-type": order_type,
        "time-in-force": tif,
        "legs": [
            {
                "instrument-type": instrument_type,
                "symbol": symbol,
                "action": action,
                "quantity": qty,
                "fills": fills or [],
            }
        ],
    }
    if price is not None:
        row["price"] = price
    if stop_trigger is not None:
        row["stop-trigger"] = stop_trigger
    if extra:
        row.update(extra)
    return row


# ===========================================================================
# 1. lumibot/brokers/tastytrade_events.py
# ===========================================================================


class TestTastytradeAccountEventsGaps:
    def test_heartbeat_timeout_invalid_json_wrong_account_and_auth_fail(self, monkeypatch):
        states = []
        observations = []
        sent = []

        # Advance monotonic time so heartbeat triggers on 2nd iteration
        clock_vals = iter([100.0, 100.5, 103.5, 104.0, 104.1, 104.2, 104.3, 104.4, 104.5])
        monkeypatch.setattr("lumibot.brokers.tastytrade_events.time.monotonic", lambda: next(clock_vals, 200.0))

        class FakeWS:
            def __init__(self, script):
                self._script = list(script)
                self.closed = False

            def send(self, msg):
                sent.append(json.loads(msg))

            def recv(self, timeout=1.0):
                item = self._script.pop(0)
                if isinstance(item, Exception):
                    raise item
                return item

            def close(self):
                self.closed = True
                raise RuntimeError("close-err")

        conn_idx = {"n": 0}
        scripts = [
            [
                TimeoutError(),
                "{bad-json",
                json.dumps([1, 2]),
                json.dumps({"action": "connect", "status": "ok"}),
                json.dumps({"type": "Order", "data": {"account-number": "OTHER", "id": "1"}}),
                json.dumps({"type": "Order", "data": {"account-number": "ACC1", "id": "2"}}),
                "",  # empty closes inner loop -> recovering
            ],
            [
                json.dumps({"action": "connect", "status": "error"}),
            ],
        ]

        def connect_fn(url, **kw):
            ws = FakeWS(scripts[conn_idx["n"]])
            conn_idx["n"] += 1
            return ws

        ev = TastytradeAccountEvents(
            "wss://test", "ACC1", lambda: "Bearer tok", heartbeat_seconds=2.0, connect_fn=connect_fn
        )
        monkeypatch.setattr(ev._stop, "wait", lambda delay: False)
        ev.run(observations.append, states.append)

        assert any(m["action"] == "heartbeat" for m in sent)
        assert observations == [{"type": "Order", "data": {"account-number": "ACC1", "id": "2"}}]
        assert states == ["connecting", "acknowledged", "recovering", "connecting", "authentication_failed"]

    def test_stop_before_connect_exception_and_close_paths(self, monkeypatch):
        # 1. Stop set before connect inside lock
        states = []
        ev = TastytradeAccountEvents("wss://test", "ACC1", lambda: "tok", connect_fn=MagicMock())

        def on_state(st):
            states.append(st)
            if st == "connecting":
                ev.close()

        ev.run(lambda p: None, on_state)
        assert states == ["connecting", "stopped"]

        # 2. Exception during recv when stop is set vs close() throwing
        class BoomWS:
            def send(self, msg):
                pass

            def recv(self, timeout=1.0):
                ev2.close()
                raise RuntimeError("ws-broken")

            def close(self):
                raise RuntimeError("close-boom")

        ev2 = TastytradeAccountEvents("wss://test", "ACC1", lambda: "tok", connect_fn=lambda url, **kw: BoomWS())
        ev2.run(lambda p: None, lambda s: None)

        # 3. Default connect_fn=None uses websockets.sync.client.connect
        import websockets.sync.client as ws_sync_client

        def fake_connect(url, **kwargs):
            ev3._stop.set()
            raise RuntimeError("stop-now")

        monkeypatch.setattr(ws_sync_client, "connect", fake_connect)
        ev3 = TastytradeAccountEvents("wss://test", "ACC1", lambda: "tok", connect_fn=None)
        ev3.run(lambda p: None, lambda s: None)
        ev3.close()


# ===========================================================================
# 2. lumibot/tools/tastytrade_helpers.py
# ===========================================================================


class TestTastytradeHelpersGaps:
    def test_parsers_and_validators(self):
        assert sandbox_mode(None) is True
        assert sandbox_mode("0") is False
        with pytest.raises(ValueError, match="IS_SANDBOX"):
            sandbox_mode("invalid")

        with pytest.raises(ValueError):
            require_number(True, "x")
        with pytest.raises(ValueError):
            require_number("abc", "x")
        with pytest.raises(ValueError):
            require_number("NaN", "x")
        with pytest.raises(ValueError):
            positive(0, "x")

        # parse_timestamp all branches
        naive = datetime(2026, 1, 2, 3, 4)
        assert parse_timestamp(naive).tzinfo == timezone.utc
        assert parse_timestamp(datetime(2026, 1, 2, tzinfo=timezone.utc)).year == 2026
        assert parse_timestamp(-5) is None
        assert parse_timestamp(float("inf")) is None
        assert parse_timestamp(1_700_000_000).year == 2023
        assert parse_timestamp(1_700_000_000_000).year == 2023
        assert parse_timestamp("   ") is None
        assert parse_timestamp("2026-01-02T03:04:05Z").tzinfo == timezone.utc
        assert parse_timestamp("2026-01-02T03:04:05").tzinfo == timezone.utc
        assert parse_timestamp("not-a-date") is None

        # _retry_after_seconds
        assert _retry_after_seconds(types.SimpleNamespace(headers={})) is None
        assert _retry_after_seconds(types.SimpleNamespace(headers={"Retry-After": "12"})) == 8.0
        assert _retry_after_seconds(types.SimpleNamespace(headers={"Retry-After": "abc"})) is None
        assert _retry_after_seconds(types.SimpleNamespace(headers={"Retry-After": "-1"})) is None

        # _extract_error_code
        assert _extract_error_code({"error": {"code": "preflight_check_failure", "errors": [{"code": "insufficient_funds"}]}}) == "insufficient_funds"
        assert _extract_error_code({"error": {"errors": [{"code": "margin_call"}]}}) == "margin_call"
        assert _extract_error_code({"error": {"code": "bad code with spaces!!"}}) == "request-failed"

    def test_client_transport_retries_and_pagination(self, monkeypatch):
        monkeypatch.setattr("lumibot.tools.tastytrade_helpers.time.sleep", lambda s: None)

        with pytest.raises(ValueError, match="CLIENT_SECRET"):
            TastytradeClient({"REFRESH_TOKEN": "", "CLIENT_SECRET": ""})

        client = TastytradeClient({"REFRESH_TOKEN": "r", "CLIENT_SECRET": "s", "CLIENT_ID": "cid", "IS_SANDBOX": False})
        assert "live" in repr(client)
        assert client._grant["client_id"] == "cid"

        # close when no session vs active session
        client.close()
        mock_sess = MagicMock()
        client._connections.session = mock_sess
        client.close()
        mock_sess.close.assert_called_once()

        # _send: RequestException, 429 + invalid JSON, non-dict JSON, error envelope
        sess = MagicMock()
        client._connections.session = sess

        sess.request.side_effect = requests.ConnectionError("down")
        with pytest.raises(TastytradeError) as exc_info:
            client._send("GET", "/x", {}, None)
        assert exc_info.value.code == "transport-error" and exc_info.value.uncertain

        bad_json_resp = MagicMock(status_code=429, headers={"Retry-After": "2"}, content=b"not-json")
        bad_json_resp.json.side_effect = ValueError("bad")
        sess.request.side_effect = None
        sess.request.return_value = bad_json_resp
        with pytest.raises(TastytradeError) as exc_info:
            client._send("GET", "/x", {}, None)
        assert exc_info.value.code == "invalid-response"
        assert client._last_retry_after == 2.0

        list_resp = MagicMock(status_code=200, headers={}, content=b"[]")
        list_resp.json.return_value = []
        sess.request.return_value = list_resp
        with pytest.raises(TastytradeError) as exc_info:
            client._send("GET", "/x", {}, None)
        assert exc_info.value.code == "invalid-envelope"

        err_resp = MagicMock(status_code=422, headers={}, content=b"{}")
        err_resp.json.return_value = {"error": {"code": "invalid_order"}}
        sess.request.return_value = err_resp
        with pytest.raises(TastytradeError) as exc_info:
            client._send("GET", "/x", {}, None)
        assert exc_info.value.code == "invalid_order"

        # access_token: retry on 503 then missing access_token -> 401
        send_calls = {"n": 0}

        def fake_send(method, path, headers, body, params=None):
            send_calls["n"] += 1
            if send_calls["n"] == 1:
                raise TastytradeError(503, "unavailable", uncertain=True)
            return {}

        with patch.object(client, "_send", side_effect=fake_send):
            with pytest.raises(TastytradeError) as exc_info:
                client.access_token(force_refresh=True)
            assert exc_info.value.code == "missing-access-token"

        # request_envelope: 401 refresh on GET, 503 retry, 400 non-retry
        client._access = "tok1"
        client._expires = 1e18
        env_calls = {"n": 0}

        def fake_env_send(method, path, headers, body, params=None):
            env_calls["n"] += 1
            if env_calls["n"] == 1:
                raise TastytradeError(401, "unauthorized")
            if env_calls["n"] == 2:
                raise TastytradeError(503, "busy", uncertain=True)
            return {"data": {"ok": True}}

        with patch.object(client, "_send", side_effect=fake_env_send), \
             patch.object(client, "access_token", side_effect=["tok1", "tok2"]):
            assert client.request("GET", "/accounts/1/orders") == {"ok": True}

        with patch.object(client, "_send", side_effect=TastytradeError(400, "bad_req")), \
             patch.object(client, "access_token", return_value="tok2"):
            with pytest.raises(TastytradeError) as exc_info:
                client.request_envelope("GET", "/accounts/1/balances")
            assert exc_info.value.status == 400

        # request_paginated: list on page 0, invalid response, missing pagination, max_pages exhausted
        with patch.object(client, "request_envelope", return_value={"data": [{"a": 1}]}):
            assert client.request_paginated("/p") == [{"a": 1}]
        with patch.object(client, "request_envelope", return_value={"data": {"not_items": 1}}):
            with pytest.raises(TastytradeError, match="invalid-paginated-response"):
                client.request_paginated("/p")
        with patch.object(client, "request_envelope", return_value={"data": {"items": [{"x": 1}]}}):
            assert client.request_paginated("/p") == [{"x": 1}]
        with patch.object(
            client, "request_envelope",
            return_value={"data": {"items": [{"x": 1}]}, "pagination": {"total-pages": 5}},
        ):
            assert len(client.request_paginated("/p", max_pages=2)) == 2

    def test_symbol_and_asset_for_helpers(self):
        # format_occ_option_symbol validations
        bad_opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION)
        with pytest.raises(ValueError, match="requires expiration"):
            format_occ_option_symbol(bad_opt)
        long_root = Asset("TOOLONGROOT", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=100, right="CALL")
        with pytest.raises(ValueError, match="root length"):
            format_occ_option_symbol(long_root)
        bad_right = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=100, right="CALL")
        bad_right.right = "X"
        with pytest.raises(ValueError, match="option right"):
            format_occ_option_symbol(bad_right)

        with pytest.raises(ValueError, match="cannot be empty"):
            normalize_future_symbol("  ")
        assert normalize_future_symbol("ESZ6") == "/ESZ6"

        # _parse_date
        assert _parse_date(None) is None
        assert _parse_date(datetime(2026, 5, 1, 10, 0)) == date(2026, 5, 1)
        assert _parse_date(date(2026, 5, 1)) == date(2026, 5, 1)
        assert _parse_date("bad-date") is None

        # _future_expiration_from_symbol
        assert _future_expiration_from_symbol("NO_MATCH", {}) is None
        assert _future_expiration_from_symbol("/ESZ26", {}).year == 2026
        assert _future_expiration_from_symbol("/ESZ0", {}).year >= date.today().year - 1

        # parse_tastytrade_option_symbol
        with pytest.raises(ValueError):
            parse_tastytrade_option_symbol("SHORT")
        with pytest.raises(ValueError):
            parse_tastytrade_option_symbol("AAPL  261218X00150000")
        opt = parse_tastytrade_option_symbol("SPXW  261218C05000000", multiplier="100.5", underlying_symbol="SPX")
        assert opt.multiplier == 100.5

        # asset_for
        with pytest.raises(ValueError, match="missing symbol"):
            asset_for({"instrument-type": "Equity", "symbol": ""})
        assert asset_for({"instrument-type": "Index", "symbol": "SPX"}).asset_type == Asset.AssetType.INDEX
        fopt = asset_for(
            {
                "instrument-type": "Future Option",
                "symbol": "CUSTOM_FOPT",
                "underlying-symbol": "/ESZ26",
                "expiration-date": "2026-12-18",
                "strike-price": "5500",
                "option-type": "C",
                "multiplier": "50.5",
            }
        )
        assert fopt.asset_type == Asset.AssetType.OPTION and fopt.multiplier == 50.5
        unk_fopt = asset_for({"instrument-type": "Future Option", "symbol": "BAD_FOPT"})
        assert unk_fopt.asset_type == Asset.AssetType.UNKNOWN
        assert asset_for({"instrument-type": "Bond", "symbol": "UST10"}).asset_type == Asset.AssetType.UNKNOWN


# ===========================================================================
# 3. lumibot/brokers/tastytrade.py
# ===========================================================================


class TestTastytradeBrokerGaps:
    def test_helpers_init_lineage_account_balances_and_positions(self):
        assert _is_in_flight_row(None, action="cancel") is False
        assert _is_in_flight_row({"status": "Filled"}, action="cancel") is False
        assert _is_in_flight_row({"status": "Routed"}, action="cancel") is True
        assert _is_in_flight_row({"status": "Live", "cancellable": False}, action="cancel") is True
        assert _is_in_flight_row({"status": "Live", "editable": False}, action="modify") is True
        assert _is_in_flight_row({"status": "Live"}, action="modify") is False
        with pytest.raises(ValueError, match="numeric"):
            _id("abc")

        # sandbox mismatch
        mismatch_client = MagicMock(sandbox=False)
        with pytest.raises(ValueError, match="environment mismatch"):
            Tastytrade({"ACCOUNT_NUMBER": "A1", "IS_SANDBOX": True}, data_source=MagicMock(), connect_stream=False, trading_client=mismatch_client, start_orders_thread=False)

        broker, client = _make_tastytrade_broker()

        # export / restore lineage + cycle-safe _resolve_active_id
        parent = Order("s", Asset("AAPL"), 1, "buy", identifier="200")
        parent.custom_params = {"_tastytrade_replaced_ids": ["198"]}
        parent.replaces = "199"
        child = Order("s", Asset("AAPL"), 1, "sell", identifier="201")
        parent.child_orders = [child]
        broker._new_orders.append(parent)
        broker._replaced_to_active["199"] = "200"
        exported = broker.export_order_state("s")
        assert exported["replacement_lineage"]["199"] == "200"

        broker._replaced_to_active.clear()
        broker.restore_order_state(exported, "s")
        assert broker._resolve_active_id("198") == "200"
        assert broker._resolve_active_id("199") == "200"
        # Cycle guard
        broker._replaced_to_active["c1"] = "c2"
        broker._replaced_to_active["c2"] = "c1"
        assert broker._resolve_active_id("c1") in ("c1", "c2")

        # _select_account without request_paginated + invalid rows
        non_pag_client = types.SimpleNamespace(
            sandbox=True,
            request=MagicMock(return_value={"items": "bad"}),
        )
        b2, _ = _make_tastytrade_broker(client=non_pag_client)
        with pytest.raises(ValueError, match="unavailable"):
            b2._select_account()

        # _request with params & get_trading_status & currency mismatch & historical account value
        client.request.return_value = {"margin": True}
        assert broker._request("GET", "/x", params={"a": 1}) == {"margin": True}
        assert broker.get_trading_status() == {"margin": True}

        client.request.return_value = {"currency": "EUR", "cash-balance": "100", "net-liquidating-value": "100"}
        with pytest.raises(ValueError, match="Unexpected tastytrade currency"):
            broker._get_balances_at_broker(Asset("USD", "forex"), "s")

        with pytest.raises(NotImplementedError):
            broker.get_historical_account_value()

        # _pull_positions: non-paginated fallback, non-list error, zero qty skip, bad direction, _pull_position
        non_pag_client.request.side_effect = [
            {"items": [{"account": {"account-number": "5WT00001", "is-closed": False}}]},
            "not-a-list",
        ]
        with pytest.raises(TastytradeError, match="invalid-positions-response"):
            b2._pull_positions("s")

        client.request_paginated.return_value = [
            {"instrument-type": "Equity", "symbol": "AAPL", "quantity": "0", "quantity-direction": "Long"},
            {"instrument-type": "Equity", "symbol": "MSFT", "quantity": "5", "quantity-direction": "Long"},
        ]
        pos = broker._pull_position("s", Asset("MSFT"))
        assert pos is not None and pos.quantity == Decimal(5)

        client.request_paginated.return_value = [
            {"instrument-type": "Equity", "symbol": "MSFT", "quantity": "5", "quantity-direction": "Sideways"}
        ]
        with pytest.raises(ValueError, match="quantity-direction"):
            broker._pull_positions("s")

    def test_leg_build_order_complex_and_multileg_validations(self):
        broker, client = _make_tastytrade_broker()

        # _leg: Future Option, unsupported asset, fractional qty, future sell & invalid side, option missing intent
        fut_u = Asset("ESZ26", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 18))
        fopt = Asset("ESZ26", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=5500, right="CALL", underlying_asset=fut_u)
        assert broker._leg(Order("s", fopt, 1, "buy_to_open"))["instrument-type"] == "Future Option"

        with pytest.raises(ValueError, match="Expected an equity"):
            broker._leg(Order("s", Asset("EUR", "forex"), 1, "buy"))
        with pytest.raises(ValueError, match="whole units"):
            broker._leg(Order("s", Asset("AAPL"), Decimal("1.5"), "buy"))

        assert broker._leg(Order("s", fut_u, 1, "sell"))["action"] == "Sell"
        bad_fut = Order("s", fut_u, 1, "buy")
        bad_fut.side = "mystery"
        with pytest.raises(ValueError, match="future order side"):
            broker._leg(bad_fut)

        opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=150, right="CALL")
        with pytest.raises(ValueError, match="opening or closing intent"):
            broker._leg(Order("s", opt, 1, "buy"))

        # _resolve_duration & _build_order validations
        with pytest.raises(ValueError, match="GTC market"):
            broker._build_order(Order("s", Asset("AAPL"), 1, "buy", order_type="market", time_in_force="gtc"))
        with pytest.raises(ValueError, match="Unsupported tastytrade duration"):
            broker._build_order(Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100, time_in_force="fok"))
        bad_type = Order("s", Asset("AAPL"), 1, "buy", order_type="trailing_stop", trail_percent=2)
        with pytest.raises(ValueError, match="Unsupported tastytrade order type"):
            broker._build_order(bad_type)
        with pytest.raises(ValueError, match="GTD needs"):
            broker._build_order(Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100, time_in_force="gtd"))

        gtd_body = broker._build_order(
            Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100, time_in_force="gtd", good_till_date="2026-12-30")
        )
        assert gtd_body["gtc-date"] == "2026-12-30"

        # _ensure_complex_children & _build_complex_order (OCO, OTO, BRACKET from prices)
        oco = Order("s", Asset("AAPL"), 1, "sell", order_class="oco", limit_price=200, stop_price=180, stop_limit_price=179)
        oco.child_orders = []
        oco_body = broker._build_complex_order(oco)
        assert oco_body["type"] == "OCO" and len(oco_body["orders"]) == 2

        br = Order(
            "s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=190,
            order_class="bracket", secondary_limit_price=210, secondary_stop_price=180, secondary_stop_limit_price=179,
        )
        br.child_orders = []
        br_body = broker._build_complex_order(br)
        assert br_body["type"] == "OTOCO" and len(br_body["orders"]) == 2

        # Complex validation errors
        bad_oco = Order("s", Asset("AAPL"), 1, "sell", order_class="oco", limit_price=200, stop_price=180)
        bad_oco.child_orders = [Order("s", Asset("AAPL"), 1, "sell", order_type="limit", limit_price=200)]
        with pytest.raises(ValueError, match="exactly 2"):
            broker._build_complex_order(bad_oco)

        bad_oto = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=190, order_class="oto", secondary_limit_price=200)
        bad_oto.child_orders = [
            Order("s", Asset("AAPL"), 1, "sell", order_type="limit", limit_price=200),
            Order("s", Asset("AAPL"), 1, "sell", order_type="stop", stop_price=180),
        ]
        with pytest.raises(ValueError, match="1 contingent"):
            broker._build_complex_order(bad_oto)

        bad_br = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=190, order_class="bracket", secondary_limit_price=200, secondary_stop_price=180)
        bad_br.child_orders = [Order("s", Asset("AAPL"), 1, "sell", order_type="limit", limit_price=200)]
        with pytest.raises(ValueError, match="2, 4, or 6"):
            broker._build_complex_order(bad_br)

        bad_cls = Order("s", Asset("AAPL"), 1, "buy")
        bad_cls.order_class = "weird"
        with pytest.raises(ValueError, match="Unsupported tastytrade complex"):
            broker._build_complex_order(bad_cls)

        # _build_multileg_order validations & variants
        opt2 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=155, right="CALL")
        l1 = Order("s", opt, 1, "buy_to_open")
        l2 = Order("s", opt2, 1, "sell_to_open")
        with pytest.raises(ValueError, match="2 to 4 legs"):
            broker._build_multileg_order([l1])
        with pytest.raises(ValueError, match="distinct leg symbols"):
            broker._build_multileg_order([l1, Order("s", opt, 1, "sell_to_open")], order_type="debit", price=1.0)
        with pytest.raises(ValueError, match="market spreads are unsupported"):
            broker._build_multileg_order([l1, l2], order_type="market")
        with pytest.raises(ValueError, match="debit multi-leg"):
            broker._build_multileg_order([l1, l2], order_type="debit", price=0)
        with pytest.raises(ValueError, match="credit multi-leg"):
            broker._build_multileg_order([l1, l2], order_type="credit", price=None)
        with pytest.raises(ValueError, match="credit multi-leg"):
            broker._build_multileg_order([l1, l2], order_type="credit", price=0)
        with pytest.raises(ValueError, match="limit multi-leg"):
            broker._build_multileg_order([l1, l2], order_type="limit", price=None)
        with pytest.raises(ValueError, match="Unsupported tastytrade multi-leg"):
            broker._build_multileg_order([l1, l2], order_type="weird", price=1.0)
        with pytest.raises(ValueError, match="Unsupported tastytrade duration"):
            broker._build_multileg_order([l1, l2], order_type="even", duration="fok")

        p_even, b_even = broker._build_multileg_order([l1, l2], order_type="even", external_identifier="ext-even")
        assert p_even.identifier == "ext-even" and b_even["price"] == "0"
        p_cred, b_cred = broker._build_multileg_order([l1, l2], order_type="limit", price="-1.5")
        assert b_cred["price-effect"] == "Credit"

        # preview_order (complex & simple) and preview_multileg_order
        client.request.return_value = {"order": {"id": "dry"}}
        broker.preview_order(br)
        broker.preview_order(Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100))
        broker.preview_multileg_order([l1, l2], order_type="debit", price=1.5)

        # _submit_orders non-multileg & empty multileg
        assert broker._submit_orders([], is_multileg=True) == []
        single = Order("s", Asset("AAPL"), 1, "buy")
        with patch.object(broker, "submit_order", return_value=single) as mock_sub:
            assert broker._submit_orders([single], is_multileg=False) == [single]
            mock_sub.assert_called_once()

    def test_place_modify_cancel_pull_parse_and_stream_gaps(self, monkeypatch):
        monkeypatch.setattr("lumibot.brokers.tastytrade.time.sleep", lambda s: None)
        broker, client = _make_tastytrade_broker()

        # _place already tracked, deterministic error, uncertain recovered & unrecovered
        o_dup = Order("s", Asset("AAPL"), 1, "buy", identifier="dup-1")
        broker._new_orders.append(o_dup)
        with pytest.raises(ValueError, match="already tracked"):
            broker._place(o_dup, {"external-identifier": "dup-1", "time-in-force": "Day"})

        o_det = Order("s", Asset("AAPL"), 1, "buy", identifier="det-1")
        client.request.side_effect = TastytradeError(422, "invalid_order", uncertain=False)
        res_det = broker._place(o_det, {"external-identifier": "det-1", "time-in-force": "Day"})
        assert res_det.status == Order.OrderStatus.ERROR

        o_rec = Order("s", Asset("AAPL"), 1, "buy", identifier="rec-1")
        client.request.side_effect = TastytradeError(503, "down", uncertain=True)
        with patch.object(
            broker, "_pull_broker_all_orders",
            return_value=[{"id": "5555", "external-identifier": "rec-1", "status": "Live"}],
        ):
            res_rec = broker._place(o_rec, {"external-identifier": "rec-1", "time-in-force": "Day"})
            assert res_rec.identifier == "5555"

        o_unc = Order("s", Asset("AAPL"), 1, "buy", identifier="unc-1")
        with patch.object(broker, "_pull_broker_all_orders", return_value=[]):
            with pytest.raises(TastytradeSubmissionUncertain):
                broker._place(o_unc, {"external-identifier": "unc-1", "time-in-force": "Day"})

        # _place_complex: already tracked, deterministic error, leg count mismatch -> uncertain
        oco = Order("s", Asset("AAPL"), 1, "sell", order_class="oco", limit_price=200, stop_price=180, identifier="c-dup")
        broker._new_orders.append(oco)
        with pytest.raises(ValueError, match="already tracked"):
            broker._place_complex(oco, {"type": "OCO", "orders": []})

        oco_det = Order("s", Asset("AAPL"), 1, "sell", order_class="oco", limit_price=200, stop_price=180, identifier="c-det")
        client.request.side_effect = TastytradeError(422, "bad", uncertain=False)
        res_c = broker._place_complex(oco_det, {"type": "OCO", "orders": []})
        assert res_c.status == Order.OrderStatus.ERROR

        oco_bad_legs = Order("s", Asset("AAPL"), 1, "sell", order_class="oco", limit_price=200, stop_price=180, identifier="c-bad")
        client.request.side_effect = None
        client.request.return_value = {"complex-order": {"id": "700", "orders": [{"id": "701"}]}}
        with pytest.raises(TastytradeSubmissionUncertain):
            broker._place_complex(oco_bad_legs, {"type": "OCO", "orders": []})

        # _build_replacement_body multileg + simple errors
        opt1 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=150, right="CALL")
        opt2 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=155, right="CALL")
        ml = Order(
            "s", Asset("AAPL", asset_type="multileg"), 1, "sell", order_type="limit", order_class="multileg",
            child_orders=[Order("s", opt1, 1, "sell_to_open"), Order("s", opt2, 1, "buy_to_open")],
            limit_price=1.5, identifier="800",
        )
        with pytest.raises(ValueError, match="net limit_price only"):
            broker._build_replacement_body(ml, limit_price=1.5, stop_price=1.0)
        ml_body = broker._build_replacement_body(ml, limit_price=1.75)
        assert ml_body["price-effect"] == "Credit"

        with pytest.raises(ValueError, match="no limit price"):
            broker._build_replacement_body(Order("s", Asset("AAPL"), 1, "buy", order_type="stop", stop_price=100), limit_price=99)
        with pytest.raises(ValueError, match="no stop trigger"):
            broker._build_replacement_body(Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100), stop_price=95)

        # _follow_replacement_chain cycle & non-dict break
        with patch.object(broker, "_pull_broker_order", return_value=None):
            assert broker._follow_replacement_chain({"id": "1", "replacing-order-id": "2"})["id"] == "1"
        with patch.object(broker, "_pull_broker_order", return_value={"id": "1", "replacing-order-id": "1"}):
            assert broker._follow_replacement_chain({"id": "1", "replacing-order-id": "1"})["id"] == "1"

        # _modify_order validations, 422 retry, terminal reconcile, uncertain PUT recovery & lineage mismatch
        lim_ord = Order("s", Asset("AAPL"), 10, "buy", order_type="limit", limit_price=100, identifier="900")
        with pytest.raises(ValueError, match="changing quantity"):
            broker._modify_order(lim_ord, limit_price=101, quantity=5)
        with pytest.raises(ValueError, match="requires limit_price or stop_price"):
            broker._modify_order(lim_ord)

        # 422 in-flight retry -> succeeds on 2nd attempt
        put_calls = {"n": 0}

        def fake_req(method, path, body=None, params=None):
            put_calls["n"] += 1
            if put_calls["n"] == 1:
                raise TastytradeError(422, "cannot_update_order", uncertain=False)
            return {"order": _tt_order_row("901", price="101.00", extra={"replaces-order-id": "900"})}

        with patch.object(broker, "_request", side_effect=fake_req), \
             patch.object(broker, "_pull_broker_order", return_value={"id": "900", "status": "Routed"}):
            broker._modify_order(lim_ord, limit_price=101.0)
            assert lim_ord.identifier == "901"

        # 422 terminal reconcile
        lim2 = Order("s", Asset("AAPL"), 10, "buy", order_type="limit", limit_price=100, identifier="910")
        broker._new_orders.append(lim2)
        with patch.object(broker, "_request", side_effect=TastytradeError(422, "cannot_update_order")), \
             patch.object(broker, "_pull_broker_order", return_value=_tt_order_row("910", status="Cancelled")):
            with pytest.raises(TastytradeError):
                broker._modify_order(lim2, limit_price=102.0)

        # Uncertain PUT recovered via replacing-order-id vs lineage mismatch
        lim3 = Order("s", Asset("AAPL"), 10, "buy", order_type="limit", limit_price=100, identifier="920")
        with patch.object(broker, "_request", side_effect=TastytradeError(503, "timeout", uncertain=True)), \
             patch.object(
                 broker, "_pull_broker_order",
                 side_effect=[{"id": "920", "replacing-order-id": "921"}, _tt_order_row("921", price="103.00", extra={"replaces-order-id": "999"})],
             ):
            with pytest.raises(TastytradeSubmissionUncertain):
                broker._modify_order(lim3, limit_price=103.0)

        # cancel_order: complex OCO retry, pending guard, successor adoption, terminal reconcile, 422 & 5xx retry
        oco_c = Order("s", Asset("AAPL"), 1, "sell", order_class="oco", limit_price=200, stop_price=180, identifier="930", custom_params={"_tastytrade_complex_order_id": "930"})
        with patch.object(broker, "_request", side_effect=TastytradeError(503, "down", uncertain=True)):
            with pytest.raises(TastytradeError):
                broker.cancel_order(oco_c)

        c_ord = Order("s", Asset("AAPL"), 10, "buy", order_type="limit", limit_price=100, identifier="940")
        broker._cancel_pending.add("940")
        assert broker.cancel_order(c_ord) is None
        broker._cancel_pending.discard("940")

        # Cancel follows replacement chain to live successor then cancels successor
        del_calls = []

        def fake_del(method, path, body=None, params=None):
            del_calls.append(path)
            if path == "/orders/940":
                raise TastytradeError(422, "cannot_update_order")
            return {"ok": True}

        with patch.object(broker, "_request", side_effect=fake_del), \
             patch.object(
                 broker, "_pull_broker_order",
                 side_effect=[
                     _tt_order_row("940", status="Replaced", extra={"replacing-order-id": "941"}),
                     _tt_order_row("941", status="Live"),
                 ],
             ):
            assert broker.cancel_order(c_ord) == {"ok": True}
            assert c_ord.identifier == "941"

        # Cancel reconciles terminal order & retries 422 / 5xx
        c_term = Order("s", Asset("AAPL"), 10, "buy", order_type="limit", limit_price=100, identifier="950")
        broker._new_orders.append(c_term)
        with patch.object(broker, "_request", side_effect=TastytradeError(422, "order_not_cancellable")), \
             patch.object(broker, "_pull_broker_order", return_value=_tt_order_row("950", status="Cancelled")):
            assert broker.cancel_order(c_term) is None

        # _pull_broker_order 500 fallback, 404 None, external-id lookup & ambiguity
        with patch.object(broker, "_request", side_effect=TastytradeError(404, "not_found")), \
             patch.object(broker, "_pull_broker_all_orders", return_value=[]):
            assert broker._pull_broker_order("9999") is None

        with patch.object(broker, "_request", side_effect=TastytradeError(500, "err")), \
             patch.object(broker, "_pull_broker_all_orders", return_value=[{"id": "9999"}]):
            assert broker._pull_broker_order("9999") == {"id": "9999"}

        with patch.object(
            broker, "_pull_broker_all_orders",
            return_value=[{"id": "1", "external-identifier": "ext-dup"}, {"id": "2", "external-identifier": "ext-dup"}],
        ):
            with pytest.raises(ValueError, match="Ambiguous"):
                broker._pull_broker_order("ext-dup")

        # _pull_broker_all_orders with closed window & deduping
        broker.set_closed_order_read_window(5)
        client.request.side_effect = None
        client.request.return_value = {"items": [{"id": "1"}]}
        client.request_paginated.return_value = [{"id": "1"}, {"id": "2"}]
        assert len(broker._pull_broker_all_orders()) == 2
        broker.set_closed_order_read_window(None)

        # _parse_broker_order: single-leg errors & multileg parsing (with fills, partial fill, incomplete fill)
        assert broker._parse_broker_order("bad", "s") is None
        with pytest.raises(ValueError, match="Wrong tastytrade account"):
            broker._parse_broker_order({"account-number": "WRONG", "legs": [{}]}, "s")
        assert broker._parse_broker_order({"account-number": "5WT00001", "legs": []}, "s") is None
        with pytest.raises(ValueError, match="order-type"):
            broker._parse_broker_order(_tt_order_row("1", order_type="Weird"), "s")
        with pytest.raises(ValueError, match="order action"):
            broker._parse_broker_order(_tt_order_row("1", action="UnknownAction"), "s")
        with pytest.raises(ValueError, match="Incomplete tastytrade execution detail"):
            broker._parse_broker_order(_tt_order_row("1", status="Filled", fills=[]), "s")

        gtd_parsed = broker._parse_broker_order(
            _tt_order_row(
                "10", status="Live", order_type="Stop Limit", price="99.00", stop_trigger="100.00",
                tif="GTD", symbol="/ESZ26", instrument_type="Future", action="Buy", qty="2",
                fills=[{"quantity": "1", "fill-price": "99.5"}],
                extra={"gtc-date": "2026-12-30", "replaces-order-id": "9", "replacing-order-id": "11"},
            ),
            "s",
        )
        assert gtd_parsed.status == "partial_fill" and gtd_parsed.replaces == "9" and gtd_parsed.replaced_by == "11"

        ml_row = {
            "id": "5001",
            "account-number": "5WT00001",
            "status": "Live",
            "order-type": "Limit",
            "time-in-force": "Day",
            "price": "1.25",
            "price-effect": "Credit",
            "underlying-symbol": "AAPL",
            "legs": [
                {
                    "instrument-type": "Equity Option",
                    "symbol": "AAPL  261218C00150000",
                    "action": "Sell to Open",
                    "quantity": "2",
                    "fills": [{"quantity": "1", "fill-price": "3.00"}],
                },
                {
                    "instrument-type": "Equity Option",
                    "symbol": "AAPL  261218C00155000",
                    "action": "Buy to Open",
                    "quantity": "2",
                    "fills": [{"quantity": "1", "fill-price": "1.75"}],
                },
            ],
        }
        ml_parsed = broker._parse_broker_order(ml_row, "s")
        assert ml_parsed.order_class == Order.OrderClass.MULTILEG
        assert ml_parsed.status == "partial_fill"
        assert ml_parsed.avg_fill_price == pytest.approx(1.25)

        ml_unfilled = {**ml_row, "status": "Filled", "legs": [{**lg, "fills": []} for lg in ml_row["legs"]]}
        with pytest.raises(ValueError, match="Incomplete tastytrade execution detail"):
            broker._parse_broker_order(ml_unfilled, "s")

        # _local_orders_for_strategy_sync, _iter_executable_order_tree, _refresh_tracked_order
        assert list(broker._iter_executable_order_tree([ml_parsed, gtd_parsed])) == [ml_parsed, gtd_parsed]
        assert isinstance(broker._local_orders_for_strategy_sync("s"), list)

        # _refresh_tracked_order external-id recovery & mismatch & None
        ext_ord = Order("s", Asset("AAPL"), 10, "buy", order_type="limit", limit_price=100, identifier="ext-abc")
        ext_ord.custom_params = {"_tastytrade_external_identifier": "ext-abc"}
        broker._unprocessed_orders.append(ext_ord)
        with patch.object(broker, "_pull_broker_order", return_value=None):
            assert broker._refresh_tracked_order(ext_ord) is False
        with patch.object(broker, "_pull_broker_order", return_value=_tt_order_row("6001", extra={"external-identifier": "wrong"})):
            with pytest.raises(ValueError, match="Unexpected tastytrade order identity"):
                broker._refresh_tracked_order(ext_ord)
        with patch.object(broker, "_pull_broker_order", return_value=_tt_order_row("6001", extra={"external-identifier": "ext-abc"})):
            broker._refresh_tracked_order(ext_ord)
            assert ext_ord.identifier == "6001"

        # Stream / poll / events / cleanup
        broker.stream = broker._get_stream_object()
        broker._register_stream_events()
        with patch.object(broker, "_refresh_tracked_order", side_effect=TastytradeError(500, "err")):
            broker._poll_signaled_order("6001")
            broker._poll_tracked_orders()

        with patch.object(broker.stream, "dispatch") as mock_disp:
            broker._on_account_event("not-dict")
            broker._on_account_event({"type": "Order", "data": {"account-number": "OTHER", "id": "6001"}})
            broker._on_account_event(
                {
                    "type": "ComplexOrder",
                    "data": {"account-number": "5WT00001", "trigger-order": {"id": "6001"}, "orders": [{"id": "9999"}]},
                }
            )
            mock_disp.assert_called_with("tastytrade_order_observed", order_id="6001")

        broker._set_event_state("acknowledged")
        assert broker.order_event_state == "acknowledged"

        broker._enable_account_stream = False
        broker._start_account_events()
        assert broker.order_event_state == "polling"

        broker._enable_account_stream = True
        with patch("lumibot.brokers.tastytrade_events.TastytradeAccountEvents") as mock_ev_cls:
            broker._start_account_events()
            mock_ev_cls.return_value.run.assert_called_once()

        with patch.object(broker, "_select_account", side_effect=TastytradeError(500, "err")):
            broker._start_account_events()
            assert broker.order_event_state == "polling"

        with patch.object(broker, "_stream_established"), \
             patch.object(broker, "_start_account_events"), \
             patch.object(broker.stream, "_run"):
            broker._run_stream()
            if broker._events_thread:
                broker._events_thread.join(timeout=2)

        broker._events = MagicMock()
        broker._owns_client = True
        broker._contracts = MagicMock()
        broker._external_data_source = None
        blocker = threading.Event()
        broker._events_thread = threading.Thread(target=lambda: blocker.wait(0.02), daemon=True)
        broker._events_thread.start()
        broker.cleanup_streams()
        broker._events.close.assert_called_once()
        broker._contracts.shutdown.assert_called_once()
        client.close.assert_called_once()

    def test_tastytrade_extra_branches(self, monkeypatch):
        monkeypatch.setattr("lumibot.brokers.tastytrade.time.sleep", lambda s: None)
        broker, client = _make_tastytrade_broker()

        # _resolve_duration: defaulted GTC market -> Day
        mkt = Order("s", Asset("AAPL"), 1, "buy", order_type="market", time_in_force="gtc")
        mkt.time_in_force_defaulted = True
        assert broker._resolve_duration(mkt, "Market") == "Day"

        # _build_multileg_order: debit price=None
        opt1 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=150, right="CALL")
        opt2 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=155, right="CALL")
        with pytest.raises(ValueError, match="debit multi-leg"):
            broker._build_multileg_order(
                [Order("s", opt1, 1, "buy_to_open"), Order("s", opt2, 1, "sell_to_open")],
                order_type="debit", price=None,
            )

        # _build_replacement_body with stop_price & _apply_replacement_identity with stop/stop_limit/children
        sl = Order("s", Asset("AAPL"), 1, "sell", order_type="stop_limit", stop_price=95, stop_limit_price=94, identifier="300")
        sl_body = broker._build_replacement_body(sl, limit_price=93, stop_price=94)
        assert sl_body["stop-trigger"] == "94"
        child = Order("s", Asset("AAPL"), 1, "sell", identifier="301")
        sl.child_orders = [child]
        obs_sl = Order("s", Asset("AAPL"), 1, "sell", order_type="stop_limit", stop_price=94, stop_limit_price=93, identifier="302")
        obs_sl.broker_status = "Live"
        broker._apply_replacement_identity(sl, "300", {"id": "302", "external-identifier": "e302"}, obs_sl)
        assert child.parent_identifier == "302" and sl.stop_price == 94 and sl.stop_limit_price == 93

        # _modify_order: 422 where _pull_broker_order raises; uncertain PUT recovered via _pull_broker_all_orders + observed=None
        lim = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100, identifier="310")
        with patch.object(broker, "_request", side_effect=TastytradeError(422, "cannot_update_order")), \
             patch.object(broker, "_pull_broker_order", side_effect=RuntimeError("pull-fail")):
            with pytest.raises(TastytradeError):
                broker._modify_order(lim, limit_price=101)

        with patch.object(broker, "_request", side_effect=TastytradeError(503, "timeout", uncertain=True)), \
             patch.object(broker, "_pull_broker_order", return_value={"id": "310"}), \
             patch.object(broker, "_pull_broker_all_orders", return_value=[_tt_order_row("311", extra={"replaces-order-id": "310"})]), \
             patch.object(broker, "_parse_broker_order", return_value=None):
            with pytest.raises(TastytradeSubmissionUncertain):
                broker._modify_order(lim, limit_price=101)

        # cancel_order: OTO complex error breaks to /orders; terminal successor; 422 in-flight retry + 5xx retry
        oto = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100, order_class="oto", secondary_limit_price=110, identifier="320", custom_params={"_tastytrade_complex_order_id": "320"})
        req_calls = []

        def fake_oto_del(method, path, body=None, params=None):
            req_calls.append(path)
            if path.startswith("/complex-orders/"):
                raise TastytradeError(404, "not_found", uncertain=False)
            return {"ok": True}

        with patch.object(broker, "_request", side_effect=fake_oto_del):
            assert broker.cancel_order(oto) == {"ok": True}
            assert "/orders/320" in req_calls

        c_succ = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100, identifier="330")
        broker._new_orders.append(c_succ)
        with patch.object(broker, "_request", side_effect=TastytradeError(422, "cannot_update_order")), \
             patch.object(
                 broker, "_pull_broker_order",
                 side_effect=[
                     _tt_order_row("330", status="Replaced", extra={"replacing-order-id": "331"}),
                     _tt_order_row("331", status="Cancelled"),
                 ],
             ):
            assert broker.cancel_order(c_succ) is None

        # cancel_order: pull raises -> 422 in-flight retry -> 5xx retry -> succeeds
        retry_ord = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=100, identifier="340")
        attempt = {"n": 0}

        def fake_retry_del(method, path, body=None, params=None):
            attempt["n"] += 1
            if attempt["n"] == 1:
                raise TastytradeError(422, "cannot_update_order")
            if attempt["n"] == 2:
                raise TastytradeError(503, "busy", uncertain=True)
            return {"ok": True}

        with patch.object(broker, "_request", side_effect=fake_retry_del), \
             patch.object(broker, "_pull_broker_order", side_effect=TastytradeError(500, "err")):
            assert broker.cancel_order(retry_ord) == {"ok": True}

        # _pull_broker_order 500 not found in live re-raises; _pull_broker_all_orders non-paginated closed orders
        with patch.object(broker, "_request", side_effect=TastytradeError(500, "err")), \
             patch.object(broker, "_pull_broker_all_orders", return_value=[]):
            with pytest.raises(TastytradeError):
                broker._pull_broker_order("350")

        non_pag = types.SimpleNamespace(
            sandbox=True,
            request=MagicMock(side_effect=[{"items": [{"id": "1"}]}, {"items": [{"id": "2"}]}]),
        )
        b_np, _ = _make_tastytrade_broker(client=non_pag)
        b_np._verified = True
        b_np.set_closed_order_read_window(3)
        assert len(b_np._pull_broker_all_orders()) == 2

        # _refresh_tracked_order observed None; _poll_tracked_orders empty; _on_account_event Order; _start_account_events missing streamer; _run_stream disabled
        with patch.object(broker, "_pull_broker_order", return_value={"id": "340"}), \
             patch.object(broker, "_parse_broker_order", return_value=None):
            assert broker._refresh_tracked_order(retry_ord) is False

        b_np.stream = b_np._get_stream_object()
        b_np._poll_tracked_orders()
        b_np._new_orders.append(retry_ord)
        with patch.object(b_np.stream, "dispatch") as md:
            b_np._on_account_event({"type": "Order", "data": {"account-number": "5WT00001", "id": "340"}})
            md.assert_called_once_with("tastytrade_order_observed", order_id="340")

        b_np._start_account_events()
        assert b_np.order_event_state == "polling"

        b_np._enable_account_stream = False
        with patch.object(b_np, "_stream_established"), patch.object(b_np.stream, "_run"):
            b_np._run_stream()
            assert b_np.order_event_state == "polling"


# ===========================================================================
# 4. lumibot/tools/alpaca_helpers.py
# ===========================================================================


class TestAlpacaHelpersGaps:
    def test_crypto_pair_and_type_errors(self):
        base, quote = sanitize_base_and_quote_asset("BTC/USD")
        assert base.symbol == "BTC" and base.asset_type == Asset.AssetType.CRYPTO
        assert quote.symbol == "USD" and quote.asset_type == Asset.AssetType.FOREX

        with pytest.raises(TypeError, match="base_asset"):
            sanitize_base_and_quote_asset(123)
        with pytest.raises(TypeError, match="quote_asset"):
            sanitize_base_and_quote_asset("AAPL", quote_asset=456)


# ===========================================================================
# 5. lumibot/tools/alpaca_history.py
# ===========================================================================


class TestAlpacaHistoryGaps:
    def test_frame_asset_class_legacy_scopes_and_option_bundle_paths(self, monkeypatch):
        # _frame multi-symbol without MultiIndex -> InvalidBars
        single_df = pd.DataFrame({"open": [1.0], "high": [1.0], "low": [1.0], "close": [1.0], "volume": [10]})
        with pytest.raises(InvalidBars, match="multi-symbol"):
            alpaca_history._frame(types.SimpleNamespace(df=single_df), ["AAPL", "MSFT"])

        # _request_asset_class unknown
        assert alpaca_history._request_asset_class(object()) is None

        # _legacy_scopes: oauth without identity -> (), no creds -> ()
        assert alpaca_history._legacy_scopes(types.SimpleNamespace(_oauth_token="tok")) == ()
        assert alpaca_history._legacy_scopes(types.SimpleNamespace()) == ()

        # _fetch_alpaca_bars option bundle hits (confirmed_empty + telemetry exception) & opportunistic write
        class OptionBarsRequest:
            def __init__(self, syms, start, end):
                self.symbol_or_symbols = syms
                self.start = start
                self.end = end
                self.timeframe = types.SimpleNamespace(amount=1, unit="Day")
                self.limit = None
                self.sort = None
                self.adjustment = None
                self.feed = None
                self.asof = None
                self.currency = None

            def model_copy(self, update):
                return OptionBarsRequest(update["symbol_or_symbols"], update["start"], update["end"])

        client = types.SimpleNamespace(_api_key="k", _oauth_token=None)
        start = datetime(2024, 1, 2, tzinfo=timezone.utc)
        end = datetime(2024, 1, 5, tzinfo=timezone.utc)
        req = OptionBarsRequest(["AAPL240119C00150000", "AAPL240119C00155000", "BAD_SYM"], start, end)

        idx = pd.DatetimeIndex([pd.Timestamp("2024-01-03", tz="UTC")], name="timestamp")
        bar_df = pd.DataFrame({"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [10]}, index=idx)

        # Case 1: read_bundle_symbols returns confirmed_empty & record_cache raises
        with patch("lumibot.tools.option_bar_bundle.read_bundle_symbols", return_value=({}, {"AAPL240119C00150000"})), \
             patch("lumibot.tools.backtest_telemetry.record_cache", side_effect=RuntimeError("boom")), \
             patch("lumibot.tools.shared_bar_cache.read_bars_many", side_effect=lambda series, *a, **kw: {s: bar_df for s in series}), \
             patch("lumibot.tools.option_bar_bundle._get_remote_cache", return_value=types.SimpleNamespace(mode="readwrite")), \
             patch("lumibot.tools.option_bar_bundle.write_bundle", side_effect=RuntimeError("write-fail")):
            res = alpaca_history.fetch_alpaca_bars(
                client, req, lambda r: types.SimpleNamespace(df=bar_df),
                now=datetime(2026, 1, 1, tzinfo=timezone.utc),
                empty_ok=lambda s: True,
            )
            assert not res.df.empty

        # Case 2: opportunistic write with 1 non-empty + 1 empty_ok -> calls write_bundle
        req2 = OptionBarsRequest(["AAPL240119C00150000", "AAPL240119C00155000"], start, end)
        empty_df = pd.DataFrame(columns=["open", "high", "low", "close", "volume"])

        def fake_read_many(series, *a, **kw):
            return {series[0]: bar_df, series[1]: empty_df}

        with patch("lumibot.tools.option_bar_bundle.read_bundle_symbols", return_value=({}, set())), \
             patch("lumibot.tools.shared_bar_cache.read_bars_many", side_effect=fake_read_many), \
             patch("lumibot.tools.option_bar_bundle._get_remote_cache", return_value=None), \
             patch("lumibot.tools.option_bar_bundle.write_bundle") as mock_wb:
            alpaca_history.fetch_alpaca_bars(
                client, req2, lambda r: types.SimpleNamespace(df=bar_df),
                now=datetime(2026, 1, 1, tzinfo=timezone.utc),
                empty_ok=lambda s: True,
            )
            mock_wb.assert_called_once()


# ===========================================================================
# 6. lumibot/brokers/alpaca.py
# ===========================================================================


class TestAlpacaBrokerGaps:
    def test_module_helpers_and_lazy_data_source(self, monkeypatch):
        monkeypatch.setenv("LUMIBOT_CONNECT_STREAM", "true")
        monkeypatch.setenv("LUMIBOT_START_ORDERS_THREAD", "false")
        assert alpaca_mod._connect_stream_on_init_default() is True
        assert alpaca_mod._start_orders_thread_on_init_default() is False
        monkeypatch.delenv("LUMIBOT_CONNECT_STREAM")
        monkeypatch.delenv("LUMIBOT_START_ORDERS_THREAD")

        obj_cfg = types.SimpleNamespace(API_KEY="k", API_SECRET="s", PAPER=True)
        assert alpaca_mod._config_value(obj_cfg, "API_KEY") == "k"
        assert alpaca_mod._format_exc()
        assert alpaca_mod.__getattr__("Quote").__name__ == "Quote"
        with pytest.raises(AttributeError):
            alpaca_mod.__getattr__("NoSuchSymbol")

        # _LazyAlpacaDataSource full lifecycle
        fake_ds = MagicMock()
        fake_ds.custom_attr = 42
        lazy = _LazyAlpacaDataSource({"API_KEY": "k", "API_SECRET": "s"})
        assert repr(lazy) == "<lazy AlpacaData>"
        assert lazy.shutdown() is None
        lazy.foo = "bar"
        assert "foo" in dir(lazy)
        del lazy.foo
        lazy.pending_x = 99
        # __class__ when alpaca_data not in sys.modules vs in sys.modules
        with patch.dict(sys.modules, {}, clear=False):
            saved = sys.modules.pop("lumibot.data_sources.alpaca_data", None)
            try:
                assert lazy.__class__ is alpaca_mod._DEFERRED_ALPACA_DATA_CLASS
            finally:
                if saved is not None:
                    sys.modules["lumibot.data_sources.alpaca_data"] = saved

        with patch("lumibot.data_sources.AlpacaData", return_value=fake_ds):
            assert lazy.custom_attr == 42
            assert lazy.__class__ is fake_ds.__class__
            assert "custom_attr" in dir(lazy) or isinstance(dir(lazy), list)
            lazy.after_load = 1
            del lazy.after_load
            assert repr(lazy) == repr(fake_ds)
            lazy.shutdown()
            fake_ds.shutdown.assert_called_once()

    def test_init_auth_errors_clock_positions_and_order_parsing(self, monkeypatch):
        # Non-dict config & scheduled lazy data source
        monkeypatch.setenv("LUMIBOT_SCHEDULED_EXECUTION", "true")
        obj_cfg = types.SimpleNamespace(API_KEY="k", API_SECRET="s", PAPER=True, POLLING_INTERVAL=3.0)
        b_lazy = Alpaca(obj_cfg, trading_client=MagicMock())
        assert isinstance(b_lazy.data_source, _LazyAlpacaDataSource)
        assert b_lazy.polling_interval == 3.0
        monkeypatch.delenv("LUMIBOT_SCHEDULED_EXECUTION")

        # del broker.api and _create_trading_client 401/403 formatting
        broker, api, ds = _make_alpaca_broker()
        del broker.api
        assert broker._api is None
        broker._injected_trading_client = None
        broker.oauth_token = "tok"
        broker.api_key = ""
        broker.api_secret = ""
        with patch.object(alpaca_mod, "TradingClient", side_effect=RuntimeError("401 Unauthorized")):
            with pytest.raises(ValueError, match="OAuth token"):
                broker._create_trading_client()
        broker.oauth_token = ""
        broker.api_key = "k"
        broker.api_secret = "s"
        with patch.object(alpaca_mod, "TradingClient", side_effect=RuntimeError("403 authentication error")):
            with pytest.raises(ValueError, match="403 Forbidden"):
                broker._create_trading_client()
        with patch.object(alpaca_mod, "TradingClient", side_effect=RuntimeError("other error")):
            with pytest.raises(RuntimeError, match="other error"):
                broker._create_trading_client()
        broker.api = api

        # _order_checkpoint_account_identity with dict & empty id
        api.get_account.return_value = {}
        assert broker._order_checkpoint_account_identity() is None
        api.get_account.return_value = {"account_number": "PA123"}
        assert broker._order_checkpoint_account_identity() == {"account_id": "PA123", "environment": "paper"}

        # Clock & market open & await close
        now = datetime(2026, 12, 26, 15, 0, tzinfo=timezone.utc)
        api.get_clock.return_value = types.SimpleNamespace(
            timestamp=now,
            is_open=True,
            next_open=now + timedelta(hours=1),
            next_close=now + timedelta(minutes=30),
        )
        assert broker.get_timestamp() == now.timestamp()
        assert broker.get_time_to_open() == 3600.0
        assert broker.get_time_to_close() == 1800.0

        broker.market = "24/7"
        assert broker.is_market_open() is True
        broker.market = None
        assert broker.is_market_open() is True
        broker.market = "NYSE"
        with patch.object(broker, "_is_market_open_from_initialized_calendar", return_value=None), \
             patch.object(broker, "market_hours", return_value=now), \
             patch.object(alpaca_mod.mcal, "get_calendar") as mock_cal:
            mock_cal.return_value.schedule.return_value = pd.DataFrame()
            assert broker.is_market_open() is False

        with patch.object(broker, "_sleep_unless_stopped") as mock_sleep:
            broker._await_market_to_close(timedelta=40)  # <= 0 early exit
            mock_sleep.assert_not_called()
            broker._await_market_to_close(timedelta=5)
            mock_sleep.assert_called_once()

        # Positions & map_asset_type
        crypto_pos = types.SimpleNamespace(
            asset_class="crypto", symbol="BTCUSD", qty="1", avg_entry_price="bad",
            unrealized_pl="10", current_price="50000", side="long", market_value="50000",
        )
        p_c = broker._parse_broker_position(crypto_pos, "s")
        assert p_c.asset.asset_type == Asset.AssetType.CRYPTO and p_c.avg_fill_price is None

        opt_pos = types.SimpleNamespace(
            asset_class="us_option", symbol="AAPL261218C00150000", qty="2", avg_entry_price="2.5",
            unrealized_pl=None, current_price=None, side="short", market_value=None,
        )
        p_o = broker._parse_broker_position(opt_pos, "s")
        assert p_o.asset.asset_type == Asset.AssetType.OPTION
        api.get_position.return_value = opt_pos
        assert broker._pull_position("s", p_o.asset).asset == p_o.asset

        with pytest.raises(ValueError, match="ASSET_TYPE_MAP"):
            broker.map_asset_type("bonds")

        # _parse_broker_order edge branches
        leg_obj = types.SimpleNamespace(
            id="leg1", symbol="AAPL", asset_class="us_equity", qty="1", side="sell",
            type="limit", limit_price="200", order_class="simple", time_in_force="day", status="new",
        )
        parent_obj = types.SimpleNamespace(
            id="p1", symbol=None, asset_class=None, qty="1", side="buy",
            type="limit", limit_price="190", order_class="oto", time_in_force="day", status="new",
            legs=[leg_obj],
        )
        parsed_oto = broker._parse_broker_order(parent_obj, "s")
        assert parsed_oto.order_class == Order.OrderClass.OTO

        # OTO with >1 children -> BRACKET, 0 children -> SIMPLE; OCO with 0 children -> SIMPLE; missing symbol -> ValueError
        parent_oto2 = types.SimpleNamespace(**{**parent_obj.__dict__, "legs": [leg_obj, leg_obj]})
        assert broker._parse_broker_order(parent_oto2, "s").order_class == Order.OrderClass.BRACKET
        parent_oto0 = types.SimpleNamespace(**{**parent_obj.__dict__, "symbol": "AAPL", "asset_class": "us_equity", "legs": []})
        assert broker._parse_broker_order(parent_oto0, "s").order_class == Order.OrderClass.SIMPLE
        parent_oco0 = types.SimpleNamespace(**{**parent_oto0.__dict__, "order_class": "oco"})
        assert broker._parse_broker_order(parent_oco0, "s").order_class == Order.OrderClass.SIMPLE
        with pytest.raises(ValueError, match="symbol is missing"):
            broker._parse_broker_order(types.SimpleNamespace(id="x", symbol=None, legs=[]), "s")

        # _pull_broker_all_orders pagination stall & _flatten_order
        o_page = [types.SimpleNamespace(id=f"id{i}", submitted_at=now) for i in range(500)]
        api.get_orders.side_effect = [[], o_page, o_page]
        with pytest.raises(ValueError, match="did not advance"):
            broker._pull_broker_all_orders()
        api.get_orders.side_effect = None

        flat_ord = Order("s", Asset("AAPL"), 1, "buy")
        flat_ord._raw = types.SimpleNamespace(legs=[leg_obj])
        assert len(broker._flatten_order(flat_ord)) == 2

    def test_submit_recovery_conform_cancel_and_modify_gaps(self):
        broker, api, _ = _make_alpaca_broker()

        # _submit_orders empty
        assert broker._submit_orders([]) is None

        # _submit_multileg_order: stock leg, invalid leg side, even, conflicting client_order_id
        opt1 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=150, right="CALL")
        opt2 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=155, right="CALL")
        bad_leg = Order("s", opt1, 1, "buy")
        with patch.object(broker, "resolve_option_order_intent"):
            with pytest.raises(ValueError, match="explicit position intent"):
                broker._submit_multileg_order([bad_leg, Order("s", opt2, 1, "sell_to_open")], order_type="debit", price=1.0)

        l1 = Order("s", opt1, 1, "buy_to_open", custom_params={"client_order_id": "cid-1"})
        l2 = Order("s", opt2, 1, "sell_to_open", custom_params={"client_order_id": "cid-2"})
        with pytest.raises(ValueError, match="Conflicting client_order_id"):
            broker._submit_multileg_order([l1, l2], order_type="debit", price=1.0)

        api.submit_order.return_value = types.SimpleNamespace(id="mleg-1", status="accepted")
        l1.custom_params = {}
        l2.custom_params = {}
        m_even = broker._submit_multileg_order([l1, l2], order_type="even", price=0.0)
        assert m_even.limit_price == 0.0

        # Recovery helper edge branches
        assert broker._decimals_equal("bad", "1") is False
        assert broker._recovered_legs_match_intent([], [{}], 1) is False
        rec_leg = {"symbol": "AAPL", "side": "buy", "qty": "not-dec"}
        assert broker._recovered_legs_match_intent([rec_leg], [{"symbol": "AAPL", "side": "buy", "ratio_qty": 1}], 1) is False

        rec_ord = types.SimpleNamespace(
            id="r1", client_order_id="c1", symbol="MSFT", side="buy", qty="10",
            order_class="simple", order_type="limit", limit_price="100", legs=[],
        )
        assert broker._recovered_order_matches_intent(rec_ord, "c1", expected_symbol="AAPL") is False
        assert broker._recovered_order_matches_intent(rec_ord, "c1", expected_side="sell") is False
        assert broker._recovered_order_matches_intent(rec_ord, "c1", expected_qty="5") is False
        assert broker._recovered_order_matches_intent(rec_ord, "c1", expected_order_class="mleg") is False
        assert broker._recovered_order_matches_intent(rec_ord, "c1", expected_order_type="market") is False
        assert broker._recovered_order_matches_intent(rec_ord, "c1", expected_limit_price="99") is False
        assert broker._recover_submitted_order_by_client_id("") is None
        api.get_order_by_client_id.side_effect = RuntimeError("fail")
        assert broker._recover_submitted_order_by_client_id("c1") is None
        api.get_order_by_client_id.side_effect = None
        api.get_order_by_client_id.return_value = None
        assert broker._recover_submitted_order_by_client_id("c1") is None

        # _submit_order edge branches
        # 1. Crypto IOC + 9 decimals
        api.submit_order.return_value = types.SimpleNamespace(id="cr1", status="accepted")
        cr = Order("s", Asset("BTC", "crypto"), 1, "buy", order_type="limit", limit_price=50000.123456789, time_in_force="ioc", quote=Asset("USD", "forex"))
        broker._submit_order(cr)
        assert cr.time_in_force == "ioc"

        # 2. Invalid bracket entry & trailing leg & stop-limit missing prices
        bad_br = Order("s", Asset("AAPL"), 1, "buy", order_type="stop", stop_price=100, order_class="bracket", secondary_limit_price=110, secondary_stop_price=95)
        with pytest.raises(ValueError, match="not supported by Alpaca"):
            broker._submit_order(bad_br)

        tr_child = Order("s", Asset("AAPL"), 1, "sell", order_type="trailing_stop", trail_percent=2)
        br_tr = Order("s", Asset("AAPL"), 1, "buy", order_type="market", order_class="bracket", child_orders=[tr_child])
        with pytest.raises(ValueError, match="trailing stop leg"):
            broker._submit_order(br_tr)

        sl_bad = Order("s", Asset("AAPL"), 1, "sell", order_type="stop_limit", stop_price=100, stop_limit_price=99)
        sl_bad.stop_limit_price = None
        with pytest.raises(ValueError, match="require both stop and limit"):
            broker._submit_order(sl_bad)

        # 3. OCO without child_orders (top-level prices) & stock stop/stop_limit conforming (>2 decimals)
        oco_top = Order("s", Asset("AAPL"), 1, "sell", order_class="oco", limit_price=110, stop_price=95, stop_limit_price=94)
        oco_top.child_orders = []
        broker._submit_order(oco_top)

        sl_conform = Order("s", Asset("AAPL"), 1, "sell", order_type="stop_limit", stop_price=95.123, stop_limit_price=94.567)
        broker._submit_order(sl_conform)
        assert sl_conform.stop_price == 95.12 and sl_conform.stop_limit_price == 94.57

        # 4. Specific error logging branches
        for msg in (
            "stop price must not be greater than base price / 1.001",
            "sub-penny increment does not fulfill minimum pricing criteria",
            "stop limit orders require both stop and limit price",
        ):
            api.submit_order.side_effect = RuntimeError(msg)
            with pytest.raises(RuntimeError):
                broker._submit_order(Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=0.55555))
        api.submit_order.side_effect = None

        # _conform_order < 1.0 >4 decimals
        penny = Order("s", Asset("AAPL"), 1, "buy", order_type="limit", limit_price=0.123456)
        broker._conform_order(penny)
        assert penny.limit_price == 0.1235

        # cancel_order 422 paths
        from alpaca.common.exceptions import APIError

        err_422 = APIError('{"message": "not cancelable"}', http_error=types.SimpleNamespace(response=types.SimpleNamespace(status_code=422)))
        api.cancel_order_by_id.side_effect = err_422
        co = Order("s", Asset("AAPL"), 1, "buy", identifier="c-422")

        with patch.object(broker, "_pull_broker_order", side_effect=RuntimeError("pull-err")):
            with pytest.raises(APIError):
                broker.cancel_order(co)
        with patch.object(broker, "_pull_broker_order", return_value=types.SimpleNamespace(id="other", status="canceled")):
            with pytest.raises(APIError):
                broker.cancel_order(co)
        with patch.object(broker, "_pull_broker_order", return_value=types.SimpleNamespace(id="c-422", status="canceled")), \
             patch.object(broker, "_process_trade_event") as mock_ev:
            broker.cancel_order(co)
            mock_ev.assert_called_once()
        with patch.object(broker, "_pull_broker_order", return_value=types.SimpleNamespace(id="c-422", status="new")):
            with pytest.raises(APIError):
                broker.cancel_order(co)
        with patch.object(broker, "_pull_broker_order", return_value=types.SimpleNamespace(id="c-422", status="filled")), \
             patch.object(broker, "_reconcile_confirmed_fill", return_value=False):
            with pytest.raises(APIError):
                broker.cancel_order(co)

        assert broker._reconcile_confirmed_fill(co, types.SimpleNamespace(id="other")) is False

        # _modify_order edge branches
        no_id = Order("s", Asset("AAPL"), 1, "buy")
        no_id.identifier = None
        with pytest.raises(ValueError, match="identifier is missing"):
            broker._modify_order(no_id, limit_price=10)
        m_ord = Order("s", Asset("AAPL"), 5, "buy", order_type="limit", limit_price=100, identifier="m-1")
        with pytest.raises(ValueError, match="must be positive"):
            broker._modify_order(m_ord, quantity=0)
        with pytest.raises(ValueError, match="whole-number"):
            broker._modify_order(m_ord, quantity=1.5)

        api.get_order_by_id.side_effect = RuntimeError("fetch-err")
        assert broker._modify_order(m_ord, limit_price=101) is None

        api.get_order_by_id.side_effect = None
        api.get_order_by_id.return_value = types.SimpleNamespace(id="wrong", status="filled")
        with pytest.raises(ValueError, match="does not match"):
            broker._modify_order(m_ord, limit_price=101)

        api.get_order_by_id.return_value = types.SimpleNamespace(id="m-1", status="filled")
        with patch.object(broker, "_parse_broker_order", return_value=None):
            with pytest.raises(ValueError, match="Cannot reconcile"):
                broker._modify_order(m_ord, limit_price=101)

        # Multileg credit/debit/prior_limit & accepted-status skip & other error
        api.get_order_by_id.return_value = types.SimpleNamespace(id="m-1", status="new", limit_price="-2.5")
        assert broker._modify_order(m_ord) is None  # no update_kwargs

        ml_m = Order("s", Asset("AAPL", "multileg"), 1, "buy", order_type="limit", order_class="multileg", identifier="m-1")
        ml_m._smart_limit_state = {"multileg_order_type": "credit"}
        api.replace_order_by_id.side_effect = RuntimeError("cannot replace order in accepted status")
        assert broker._modify_order(ml_m, limit_price=2.0) is None
        ml_m._smart_limit_state = {"multileg_order_type": "debit"}
        api.replace_order_by_id.side_effect = RuntimeError("other-replace-err")
        with pytest.raises(RuntimeError, match="other-replace-err"):
            broker._modify_order(ml_m, limit_price=2.0)
        ml_m._smart_limit_state = {}
        api.replace_order_by_id.side_effect = None
        api.replace_order_by_id.return_value = {"id": "m-2"}
        broker._modify_order(ml_m, limit_price=2.25, stop_price=1.0, quantity=2)
        assert ml_m.identifier == "m-2"

    def test_portfolio_history_cash_events_and_streams_gaps(self):
        broker, api, ds = _make_alpaca_broker()

        # _fetch_portfolio_history legacy signature
        def legacy_hist(period=None, timeframe=None, extended_hours=None):
            return {"timestamp": [1_700_000_000], "equity": [1000.0], "profit_loss": [10.0], "profit_loss_pct": [0.01]}

        api.get_portfolio_history = legacy_hist
        hist = broker.get_historical_account_value()
        assert len(hist["day"]) == 1

        # _portfolio_history_to_dataframe edge cases
        assert broker._portfolio_history_to_dataframe(None).empty
        df_in = pd.DataFrame({"equity": [1.0]})
        assert broker._portfolio_history_to_dataframe(df_in) is df_in
        assert broker._portfolio_history_to_dataframe(types.SimpleNamespace(df=df_in)) is df_in
        assert broker._portfolio_history_to_dataframe({"timestamp": []}).empty
        assert broker._portfolio_history_to_dataframe({"timestamp": [None, True, "bad", float("inf")]}).empty
        df_partial = broker._portfolio_history_to_dataframe({"timestamp": [1_700_000_000], "equity": None})
        assert len(df_partial) == 1

        # Cash event mapping, coercion & pagination
        for raw, amt, exp in [
            ("CSD", 100, ("deposit", True)),
            ("CSW", -50, ("withdrawal", True)),
            ("ACATC", 10, ("deposit", True)),
            ("ACATC", -10, ("withdrawal", True)),
            ("DIV", 5, ("dividend", False)),
            ("WH", -1, ("tax", False)),
            ("FEE", -2, ("fee", False)),
            ("INT", 3, ("interest", False)),
            ("JNLC", 20, ("deposit", True)),
            ("JNLS", 0, ("journal", False)),
            ("SPLIT", 0, ("adjustment", False)),
            ("UNKNOWN_TYPE", 1, ("other_cash", False)),
        ]:
            assert Alpaca._map_cash_event_type(raw, amt) == exp

        class BadDump:
            def model_dump(self):
                raise RuntimeError("no")

            def dict(self):
                return {"activity_type": "CSD", "net_amount": "10", "date": "2026-01-01"}

        assert Alpaca._coerce_activity_dict(BadDump())["activity_type"] == "CSD"
        assert Alpaca._coerce_activity_dict(types.SimpleNamespace(activity_type="DIV"))["activity_type"] == "DIV"
        assert Alpaca._coerce_activity_dict(123) is None

        assert Alpaca._coerce_activity_page("str") == []
        assert len(Alpaca._coerce_activity_page({"activities": [{"activity_type": "CSD"}]})) == 1
        assert len(Alpaca._coerce_activity_page({"activity_type": "CSD"})) == 1
        assert len(Alpaca._coerce_activity_page({"a": {"activity_type": "CSD"}})) == 1
        assert Alpaca._normalize_activity_to_cash_event(123) is None
        assert Alpaca._normalize_activity_to_cash_event({"activity_type": "FILL"}) is None

        api.get.side_effect = [
            [{"id": "e1", "activity_type": "CSD", "net_amount": "100", "date": "2026-01-02"}],
            [{"id": "e2", "activity_type": "CSD", "net_amount": "50", "date": "2026-01-01"}],
            [],
            [],
            [],
        ]
        events = broker.get_cash_events(since=datetime(2026, 1, 1, tzinfo=timezone.utc), limit=1)
        assert len(events) == 1

        api.get.side_effect = RuntimeError("api-down")
        with pytest.raises(RuntimeError, match="api-down"):
            broker.get_cash_events()
        api.get.side_effect = None

        # _get_stream_object (TradingStream & ValueError)
        broker._use_polling = False
        with patch.object(alpaca_mod, "TradingStream") as mock_ts:
            broker._get_stream_object()
            mock_ts.assert_called_once()
        broker.api_key = ""
        broker.api_secret = ""
        with pytest.raises(ValueError, match="Either OAuth token or API key"):
            broker._get_stream_object()

        # _register_stream_events polling callbacks (all 5 + exception paths)
        broker._use_polling = True
        broker.stream = broker._get_stream_object()
        broker._register_stream_events()
        mapping = broker.stream._actions_mapping

        with patch.object(broker, "do_polling") as mock_poll:
            mapping[broker.stream.POLL_EVENT]()
            mock_poll.assert_called_once()

        o_ev = Order("s", Asset("AAPL"), 1, "buy", status="open", identifier="ev1")
        o_ev.child_orders = [Order("s", Asset("AAPL"), 1, "sell", status="open", identifier="ev2")]
        with patch.object(broker, "_process_trade_event") as mock_pte:
            assert mapping[broker.NEW_ORDER](o_ev) is True
            assert mapping[broker.FILLED_ORDER](o_ev, 100.0, 1) is True
            mapping[broker.CANCELED_ORDER](o_ev)
            mapping[broker.ERROR_ORDER](o_ev, "boom")
            assert mock_pte.call_count >= 5

        with patch.object(broker, "_process_trade_event", side_effect=RuntimeError("boom")):
            mapping[broker.NEW_ORDER](o_ev)
            mapping[broker.FILLED_ORDER](o_ev, 100.0, 1)
            mapping[broker.CANCELED_ORDER](o_ev)
            mapping[broker.ERROR_ORDER](o_ev, "boom")

        # do_polling paths: invalid order, ValueError observation, missing order lookup (found / 404 / err), 401, 429, generic
        tracked = Order("s", Asset("AAPL"), 1, "buy", status="open", identifier="miss-1")
        broker._new_orders.append(tracked)
        broker._strategies = {"s": types.SimpleNamespace(name="s")}
        with patch.object(broker, "sync_positions"), \
             patch.object(broker, "_pull_broker_all_orders", return_value=[types.SimpleNamespace(id="bad-1")]), \
             patch.object(broker, "_parse_broker_order", side_effect=[None, tracked]):
            api.get_order_by_id.return_value = types.SimpleNamespace(id="miss-1", status="canceled")
            with patch.object(broker, "_apply_direct_order_observation"):
                broker.do_polling()

        with patch.object(broker, "sync_positions"), \
             patch.object(broker, "_pull_broker_all_orders", return_value=[]):
            api.get_order_by_id.side_effect = RuntimeError("404 not found")
            broker.do_polling()
            api.get_order_by_id.side_effect = RuntimeError("network timeout")
            broker.do_polling()

        broker.oauth_token = "tok"
        with patch.object(broker, "sync_positions", side_effect=RuntimeError("401 unauthorized")):
            with pytest.raises(ValueError, match="OAuth token"):
                broker.do_polling()
        broker.oauth_token = ""
        with patch.object(broker, "sync_positions", side_effect=RuntimeError("403 authentication")):
            with pytest.raises(ValueError, match="403 Forbidden"):
                broker.do_polling()
        with patch.object(broker, "sync_positions", side_effect=RuntimeError("rate limit 429")):
            broker.do_polling()
        with patch.object(broker, "sync_positions", side_effect=RuntimeError("misc error")):
            broker.do_polling()

        # _run_stream: polling error + WebSocket loop (_trade_update + Exception + KeyboardInterrupt)
        with patch.object(broker, "_stream_established"), \
             patch.object(broker.stream, "_run", side_effect=RuntimeError("poll-err")):
            broker._run_stream()

        broker._use_polling = False
        ws_stream = MagicMock()
        captured = {}

        def fake_sub(cb):
            captured["cb"] = cb

        run_calls = {"n": 0}

        async def fake_ws_run():
            run_calls["n"] += 1
            if run_calls["n"] == 1:
                # Exercise _trade_update for untracked, tracked, and ValueError
                await captured["cb"](types.SimpleNamespace(order=types.SimpleNamespace(id="unknown"), event="fill", price=10, qty=1))
                await captured["cb"](types.SimpleNamespace(order=types.SimpleNamespace(id="miss-1", filled_avg_price=101.0), event="fill", price=101.0, qty=1))
                with patch.object(broker, "_process_trade_event", side_effect=ValueError("bad")):
                    await captured["cb"](types.SimpleNamespace(order=types.SimpleNamespace(id="miss-1"), event="fill", price=101.0, qty=1))
                raise RuntimeError("ws-drop")
            raise KeyboardInterrupt()

        async def fake_ws_close(renew):
            return None

        ws_stream.subscribe_trade_updates.side_effect = fake_sub
        ws_stream.run.side_effect = fake_ws_run
        ws_stream.close.side_effect = fake_ws_close
        broker.stream = ws_stream
        with patch.object(broker, "_stream_established"), \
             patch.object(broker, "_process_trade_event"):
            broker._run_stream()

        # get_quote
        broker.get_quote(Asset("AAPL"))
        ds.get_quote.assert_called_once()
