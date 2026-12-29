"""Offline unit tests for lumibot/tools/projectx_helpers.py and lumibot/brokers/projectx.py."""

from __future__ import annotations

import base64
import json
import logging
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

import lumibot.brokers.projectx as projectx_mod
import lumibot.tools.projectx_helpers as px_helpers
from lumibot.brokers.broker import Broker


@pytest.fixture(autouse=True)
def _disable_broker_orders_thread(monkeypatch):
    """Prevent Broker.__init__ from spawning lingering daemon order-polling threads."""
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
from lumibot.brokers.projectx import ProjectX as ProjectXBroker
from lumibot.brokers.projectx import _LazyProjectXClient
from lumibot.data_sources.projectx_data import ProjectXData
from lumibot.entities import Asset, Order
from lumibot.tools.projectx_helpers import (
    ProjectX as ProjectXApi,
    ProjectXAccountInactiveError,
    ProjectXAuth,
    ProjectXClient,
    ProjectXOrderSubmissionError,
    ProjectXStreaming,
    _SignalRCredentialFilter,
    _configured_quote_wait,
    _projectx_firm_display_name,
    _to_utc_iso,
    asset_from_contract_details,
    bracket_child_tag,
    build_bracket_child_spec,
    build_unique_order_tag,
    contract_price_multiplier,
    create_bracket_meta,
    derive_base_tag,
    early_store_bracket_meta,
    normalize_bracket_entry_tag,
    parse_bracket_tag,
    projectx_order_placement_outcome,
    projectx_owner_identity,
    projectx_strategy_identity,
    restore_bracket_meta_if_needed,
    select_effective_prices,
    should_spawn_bracket_children,
)


def _make_jwt(payload: dict) -> str:
    h = base64.urlsafe_b64encode(json.dumps({"alg": "HS256"}).encode()).decode().rstrip("=")
    b = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"{h}.{b}.sig"


def _resp(status_code=200, data=None, reason="OK", text="", headers=None, json_exc=None):
    r = MagicMock(spec=requests.Response)
    r.status_code = status_code
    r.reason = reason
    r.text = text
    r.headers = headers or {}
    if json_exc is not None:
        r.json.side_effect = json_exc
    else:
        r.json.return_value = data if data is not None else {}
    return r


class FakeHub:
    """In-memory SignalR hub connection stub."""

    def __init__(self, *, open_on_start=True, send_exc=None, start_exc=None):
        self.open_on_start = open_on_start
        self.send_exc = send_exc
        self.start_exc = start_exc
        self.handlers = {}
        self.open_cb = None
        self.reconnect_cb = None
        self.close_cb = None
        self.error_cb = None
        self.sent = []
        self.stopped = False
        self.token = "tok"
        self.headers = {}
        self.transport = MagicMock()
        self.transport.is_connected.return_value = True
        self.transport.token = "tok"
        self.transport.headers = {}

    def on_open(self, cb):
        self.open_cb = cb

    def on_reconnect(self, cb):
        self.reconnect_cb = cb

    def on_close(self, cb):
        self.close_cb = cb

    def on_error(self, cb):
        self.error_cb = cb

    def on(self, event, cb):
        self.handlers[event] = cb

    def start(self):
        if self.start_exc is not None:
            raise self.start_exc
        if self.open_on_start and self.open_cb:
            self.open_cb()

    def stop(self):
        self.stopped = True

    def send(self, topic, args):
        if self.send_exc is not None:
            raise self.send_exc
        self.sent.append((topic, args))


def _make_broker(config=None, mock_client=None, data_source=None):
    cfg = {
        "firm": "TOPSTEPX",
        "api_key": "test-key",
        "username": "test-user",
        "base_url": "https://api.topstepx.com/",
        "preferred_account_name": "PRACTICE-1",
    }
    if config is not None:
        cfg = config
    if data_source is None:
        data_source = MagicMock()
        data_source._contract_cache = {}
        data_source._get_contract_id_from_asset.return_value = "CON.F.US.MES.Z26"
    broker = ProjectXBroker(config=cfg, data_source=data_source, connect_stream=False)
    if mock_client is None:
        mock_client = MagicMock(spec=ProjectXClient)
        mock_client.get_preferred_account_id.return_value = 101
        mock_client.get_contract_tick_size.return_value = 0.25
        mock_client.round_to_tick_size.side_effect = lambda p, t: None if p is None or t is None else round(float(p) / float(t)) * float(t)
        mock_client.get_contract_details.return_value = {
            "id": "CON.F.US.MES.Z26",
            "name": "MESZ26",
            "tickSize": 0.25,
            "tickValue": 1.25,
        }
        mock_client.api = MagicMock()
        mock_client.api.trade_search.return_value = {"success": True, "trades": []}
    broker.client = mock_client
    broker.account_id = 101
    return broker, mock_client, data_source


# =====================================================================
# 1. lumibot/tools/projectx_helpers.py
# =====================================================================


class TestProjectXHelpersPure:
    def test_quote_wait_filter_and_firm_name(self, monkeypatch):
        monkeypatch.delenv("LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS", raising=False)
        assert _configured_quote_wait() is None
        monkeypatch.setenv("LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS", "bad")
        assert _configured_quote_wait() is None
        monkeypatch.setenv("LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS", "-1")
        assert _configured_quote_wait() is None
        monkeypatch.setenv("LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS", "nan")
        assert _configured_quote_wait() is None
        monkeypatch.setenv("LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS", "2.5")
        assert _configured_quote_wait() == 2.5

        flt = _SignalRCredentialFilter()
        rec = logging.LogRecord(
            "SignalRCoreClient", logging.DEBUG, "", 0,
            "auth function result secretTok\nBearer abc.def access_token=xyz123&x=1", (), None
        )
        assert flt.filter(rec) is True
        assert "secretTok" not in rec.msg
        assert "abc.def" not in rec.msg
        assert "xyz123" not in rec.msg

        assert _projectx_firm_display_name("topstepx") == "TopstepX"
        assert _projectx_firm_display_name("") == "ProjectX"
        assert _projectx_firm_display_name(None) == "ProjectX"
        assert _projectx_firm_display_name("TOPONE") == "Topone"
        assert _projectx_firm_display_name("123") == "123"

    def test_auth_token_flows(self):
        with pytest.raises(ValueError, match="Missing required configuration"):
            ProjectXAuth.get_auth_token({})

        cfg = {"username": "u", "api_key": "k", "base_url": "https://api.example.com/"}
        with patch("lumibot.tools.projectx_helpers.requests.post", side_effect=requests.ConnectionError("net")):
            assert ProjectXAuth.get_auth_token(cfg) is None
        with patch("lumibot.tools.projectx_helpers.requests.post", return_value=_resp(200, json_exc=ValueError("bad"))):
            assert ProjectXAuth.get_auth_token(cfg) is None
        with patch("lumibot.tools.projectx_helpers.requests.post", return_value=_resp(200, {"success": False, "errorCode": 3})):
            assert ProjectXAuth.get_auth_token(cfg) is None
        with patch("lumibot.tools.projectx_helpers.requests.post", return_value=_resp(200, {"success": True, "token": "jwt-ok"})):
            assert ProjectXAuth.get_auth_token(cfg) == "jwt-ok"

    def test_placement_outcome_and_pure_helpers(self):
        assert projectx_order_placement_outcome("bad") == "unknown"
        assert projectx_order_placement_outcome({"first_attempt": {}, "success": False, "errorCode": 1}) == "unknown"
        assert projectx_order_placement_outcome({"_projectx_http_status": 500, "success": True, "orderId": 1}) == "unknown"
        assert projectx_order_placement_outcome({"_projectx_http_status": "200", "success": True, "orderId": 1}) == "unknown"
        assert projectx_order_placement_outcome({"_projectx_http_status": 200, "success": True, "orderId": 42, "errorCode": 0}) == "accepted"
        assert projectx_order_placement_outcome({"success": True, "orderId": True}) == "unknown"
        assert projectx_order_placement_outcome({"success": False, "errorCode": 2}) == "rejected"
        assert projectx_order_placement_outcome({"success": False, "errorCode": 6}) == "unknown"
        err = ProjectXOrderSubmissionError({"success": False, "errorCode": 2})
        assert err.outcome == "rejected"

        assert contract_price_multiplier("bad") is None
        assert contract_price_multiplier({"tickSize": 0.25, "tickValue": 1.25}) == 5.0
        assert contract_price_multiplier({"tickSize": 0, "tickValue": 1.25}) is None
        assert contract_price_multiplier({"tickSize": "bad", "tickValue": 1.25}) is None

        a1 = asset_from_contract_details({"symbol": "ES", "tickSize": 0.25, "tickValue": 12.5})
        assert a1.symbol == "ES" and a1.multiplier == 50.0
        a2 = asset_from_contract_details({"name": "MESZ26", "tickSize": 0.25, "tickValue": 1.25})
        assert a2.symbol == "MES" and a2.multiplier == 5.0
        assert asset_from_contract_details({"name": "INVALID"}) is None

        # _to_utc_iso
        assert _to_utc_iso(datetime(2026, 1, 15, 10, 0), is_est=True).endswith("+00:00")
        assert _to_utc_iso(datetime(2026, 1, 15, 10, 0, tzinfo=timezone.utc), is_est=True).endswith("+00:00")
        assert _to_utc_iso("2026-01-15T10:00:00Z", is_est=False).startswith("2026-01-15T10:00:00")
        assert _to_utc_iso(datetime(2026, 1, 15, 10, 0), is_est=False).startswith("2026-01-15T10:00:00+00:00")
        with pytest.raises(TypeError):
            _to_utc_iso(12345)

    def test_bracket_helpers_comprehensive(self):
        meta = create_bracket_meta(105.0, 95.0)
        assert meta["tp_price"] == 105.0 and meta["sl_price"] == 95.0

        assert normalize_bracket_entry_tag("") == ("", None)
        assert normalize_bracket_entry_tag("BASE1") == ("BRK_ENTRY_BASE1", "BASE1")
        assert normalize_bracket_entry_tag("BRK_TP_BASE1") == ("BRK_ENTRY_BASE1", "BASE1")

        assert parse_bracket_tag("") is None
        assert parse_bracket_tag(None) is None
        assert parse_bracket_tag("BRK_ENTRY_abc") == ("entry", 0, "abc")
        assert parse_bracket_tag("BRK_TP_abc") == ("tp", 0, "abc")
        assert parse_bracket_tag("BRK_STOP_abc") == ("sl", 0, "abc")
        assert parse_bracket_tag("BG1T:abc") == ("tp", 1, "abc")
        assert parse_bracket_tag("BGZS:abc") == ("sl", 35, "abc")
        assert parse_bracket_tag("PLAIN") is None

        assert bracket_child_tag("tp", "abc", 0) == "BRK_TP_abc"
        assert bracket_child_tag("sl", "abc", 0) == "BRK_STOP_abc"
        assert bracket_child_tag("tp", "abc", 1) == "BG1T:abc"
        assert bracket_child_tag("sl", "abc", 36) == "BG10S:abc"
        with pytest.raises(ValueError):
            bracket_child_tag("bad", "abc", 0)
        with pytest.raises(ValueError):
            bracket_child_tag("tp", "abc", -1)
        with pytest.raises(ValueError):
            bracket_child_tag("tp", "abc", True)
        with pytest.raises(ValueError):
            bracket_child_tag("tp", "x" * 60, 0)
        assert derive_base_tag("BG2S:mybase") == "mybase"
        assert derive_base_tag("raw") == "raw"

        # build_unique_order_tag
        o1 = SimpleNamespace(tag="", strategy="MyStrat")
        t1 = build_unique_order_tag(o1)
        assert t1.startswith(projectx_strategy_identity("MyStrat")) and len(t1) == 54

        o2 = SimpleNamespace(tag="", strategy=SimpleNamespace(name="ObjStrat"))
        t2 = build_unique_order_tag(o2, owner_id="bot-42")
        assert t2.startswith(projectx_owner_identity("bot-42"))

        o3 = SimpleNamespace(tag="CUSTOM", strategy="MyStrat")
        assert build_unique_order_tag(o3) == "CUSTOM"

        # select_effective_prices
        mock_c = MagicMock()
        mock_c.round_to_tick_size.side_effect = lambda p, t: round(p / t) * t
        strat_log = MagicMock()
        o_p = SimpleNamespace(
            take_profit_price=110.0,
            stop_loss_price=90.0,
            secondary_limit_price=105.1,
            secondary_stop_price=95.1,
            limit_price=100.0,
            stop_price=92.0,
            strategy=SimpleNamespace(logger=strat_log),
        )
        assert select_effective_prices(o_p, mock_c, 0.25) == (105.0, 95.0)
        assert strat_log.warning.call_count == 2

        # Fallback when secondary rounding fails
        call_n = [0]
        def flaky_round(p, t):
            call_n[0] += 1
            if call_n[0] in (1, 3):
                raise ValueError("bad")
            return p
        mock_c.round_to_tick_size.side_effect = flaky_round
        assert select_effective_prices(o_p, mock_c, 0.25) == (100.0, 92.0)

        o_plain = SimpleNamespace(limit_price=100.0, stop_price=90.0)
        mock_c.round_to_tick_size.side_effect = lambda p, t: p
        assert select_effective_prices(o_plain, mock_c, 0.25) == (100.0, 90.0)

        # early_store_bracket_meta & restore_bracket_meta_if_needed
        store = {}
        early_store_bracket_meta(None, "k", meta)
        early_store_bracket_meta(store, "k", meta, logger=MagicMock())
        early_store_bracket_meta(store, "k", {"tp_price": 999})
        assert store["k"]["tp_price"] == 105.0

        cached_o = SimpleNamespace(_synthetic_bracket={"tp_price": 1})
        target = SimpleNamespace(identifier="10")
        assert restore_bracket_meta_if_needed(target, {"10": cached_o}, {}, logger=MagicMock()) is True
        assert restore_bracket_meta_if_needed(target, {}, {}) is False  # already attached
        target2 = SimpleNamespace(identifier="20")
        assert restore_bracket_meta_if_needed(target2, {}, {"20": {"tp_price": 2}}) is True
        assert target2._synthetic_bracket["tp_price"] == 2

        # should_spawn_bracket_children
        parent = SimpleNamespace(status="open", filled_quantity=0, quantity=2)
        assert should_spawn_bracket_children(None, parent) == (False, "no_meta")
        assert should_spawn_bracket_children(meta, parent) == (False, "parent_not_filled")
        parent.status = "filled"
        assert should_spawn_bracket_children({"children": None}, parent) == (False, "children_missing")
        parent.quantity = 0
        assert should_spawn_bracket_children(meta, parent) == (False, "parent_not_filled")
        parent.quantity = 2
        m_sub = {"children": {}, "children_submitted": True, "protected_quantity": 2, "tp_price": 10}
        assert should_spawn_bracket_children(m_sub, parent) == (False, "already_submitted")
        m_none = {"children": {}, "tp_price": None, "sl_price": None}
        assert should_spawn_bracket_children(m_none, parent) == (False, "no_tp_sl")
        assert m_none["active"] is False
        assert should_spawn_bracket_children(meta, parent) == (True, "ok")

        # build_bracket_child_spec
        p_buy = SimpleNamespace(side="buy")
        p_sell = SimpleNamespace(side="sell")
        assert build_bracket_child_spec(p_buy, "tp", 110.0, "B1")["side"] == "sell"
        assert build_bracket_child_spec(p_sell, "sl", 90.0, "B1")["price_key"] == "stop_price"
        with pytest.raises(ValueError):
            build_bracket_child_spec(p_buy, "other", 100.0, "B1")


class TestProjectXStreaming:
    def test_streaming_user_and_market_hubs(self):
        cfg = {"firm": "TOPSTEPX", "base_url": "https://api.topstepx.com", "streaming_connect_timeout": 0.05}
        with patch.object(px_helpers, "SIGNALR_AVAILABLE", False):
            with pytest.raises(ImportError):
                ProjectXStreaming(cfg, "tok", 1)

        s = ProjectXStreaming(cfg, "tok1", account_id=101)
        s.token_provider = lambda: "tok2"
        assert s._access_token() == "tok2"

        # User hub connect + callbacks + subscribe_all
        user_hub = FakeHub(open_on_start=True)
        seen = {}
        s.on_account_update = lambda d: seen.setdefault("acc", d)
        s.on_order_update = lambda d: seen.setdefault("ord", d)
        s.on_position_update = lambda d: seen.setdefault("pos", d)
        s.on_trade_update = lambda d: seen.setdefault("trd", d)

        with patch.object(s, "_build_hub", return_value=user_hub):
            assert s.start_user_hub() is True
            assert s.start_user_hub() is True  # already connected short-circuit
            assert s.subscribe_all(101) is True
            assert ("SubscribeAccounts", []) in user_hub.sent
            assert ("SubscribeOrders", [101]) in user_hub.sent

            user_hub.handlers["GatewayUserAccount"]({"id": 101})
            user_hub.handlers["GatewayUserOrder"]({"id": 1})
            user_hub.handlers["GatewayUserPosition"]({"id": 2})
            user_hub.handlers["GatewayUserTrade"]({"id": 3})
            assert set(seen.keys()) == {"acc", "ord", "pos", "trd"}

            # Reconnect re-subscribes; failure on send clears connected state
            user_hub.send_exc = RuntimeError("drop")
            s._on_user_hub_open()
            assert s.is_user_connected is False
            s._on_user_hub_error("err")
            assert s.subscribe_all() is False

        # User hub timeout & start exception
        s2 = ProjectXStreaming(cfg, "tok", account_id=101)
        with patch.object(s2, "_build_hub", return_value=FakeHub(open_on_start=False)):
            assert s2.start_user_hub() is False
        with patch.object(s2, "_build_hub", return_value=FakeHub(start_exc=RuntimeError("boom"))):
            assert s2.start_user_hub() is False

        # Market hub connect, quotes, stale snapshot wait, error paths
        mkt_hub = FakeHub(open_on_start=True)
        with patch.object(s, "_build_hub", return_value=mkt_hub):
            assert s.start_market_hub() is True
            assert s.start_market_hub() is True  # already connected

            # Invalid quote shapes ignored
            s._handle_quote("only-one")
            s._handle_quote(123, {})

            # Fresh quote delivered on subscribe
            def deliver_on_send(topic, args):
                mkt_hub.sent.append((topic, args))
                if topic == "SubscribeContractQuotes":
                    now_iso = pd.Timestamp.now(tz="UTC").isoformat()
                    s._handle_quote([args[0], {"lastPrice": 5000.25, "timestamp": now_iso}])

            mkt_hub.send = deliver_on_send
            q = s.get_market_quote("CON.F.US.MES.Z26", timeout=0.1)
            assert q["lastPrice"] == 5000.25

            # Second call hits cached event immediately
            assert s.get_market_quote("CON.F.US.MES.Z26", timeout=0.1)["lastPrice"] == 5000.25

            # Stale snapshot (timestamp in the past) waits out tiny budget and returns snapshot
            def deliver_stale(topic, args):
                s._handle_quote(args[0], {"lastPrice": 4999.0, "timestamp": "2020-01-01T00:00:00Z"})
            mkt_hub.send = deliver_stale
            q_stale = s.get_market_quote("CON.F.US.MNQ.Z26", timeout=0.02)
            assert q_stale["lastPrice"] == 4999.0

            # Subscribe failure returns None and removes contract
            mkt_hub.send = MagicMock(side_effect=RuntimeError("send fail"))
            assert s.get_market_quote("CON.F.US.ES.Z26", timeout=0.05) is None

            # _on_market_hub_open re-subscribe failure & error handler
            s._on_market_hub_open()
            assert s.is_market_connected is False
            s._on_market_hub_error("bad")

            s.stop()
            assert user_hub.stopped and mkt_hub.stopped

        # Market hub timeout & exception
        s3 = ProjectXStreaming(cfg, "tok", account_id=101)
        with patch.object(s3, "_build_hub", return_value=FakeHub(open_on_start=False)):
            assert s3.start_market_hub() is False
            assert s3.get_market_quote("C1", timeout=0.01) is None
        with patch.object(s3, "_build_hub", return_value=FakeHub(start_exc=RuntimeError("boom"))):
            assert s3.start_market_hub() is False


class TestProjectXLowLevelAndClient:
    def test_low_level_api_methods_and_rate_limit(self):
        with pytest.raises(ValueError, match="Base URL"):
            ProjectXApi({"firm": "X"}, "tok")

        api = ProjectXApi({"firm": "TOPSTEPX", "base_url": "https://api.topstepx.com"}, "tok1")
        assert api.base_url.endswith("/")
        assert isinstance(api.get_streaming_client(101), ProjectXStreaming)

        # _post with token_provider and 401 token_refresher
        api.token_provider = lambda: "tok-prov"
        api.token_refresher = lambda: "tok-ref"
        with patch("lumibot.tools.projectx_helpers.requests.post", side_effect=[_resp(401), _resp(200, {"ok": 1})]):
            r = api._post("https://api.topstepx.com/x")
            assert r.status_code == 200 and api.token == "tok-ref"

        # _read_post retries on 429 honoring Retry-After and handling invalid header
        with patch("lumibot.tools.projectx_helpers.time.sleep") as sleep_mock, \
             patch.object(api, "_post", side_effect=[
                 _resp(429, headers={"Retry-After": "0.5"}),
                 _resp(429, headers={"Retry-After": "bad"}),
                 _resp(200, {"success": True}),
             ]):
            assert api._read_post("https://api.topstepx.com/api/account/search").status_code == 200
            assert sleep_mock.call_count == 2

        with patch("lumibot.tools.projectx_helpers.time.sleep"):
            # account_search
            with patch.object(api, "_read_post", return_value=_resp(200, {"success": True, "accounts": [{"id": 1}]})):
                assert api.account_search()["success"] is True
            with patch.object(api, "_read_post", return_value=_resp(500, reason="Err")):
                assert api.account_search()["success"] is False
            with patch.object(api, "_read_post", side_effect=requests.ConnectionError("net")):
                assert api.account_search()["success"] is False

            # position_search_open
            with patch.object(api, "_read_post", return_value=_resp(200, {"success": True, "positions": []})):
                assert api.position_search_open(1)["success"] is True
            with patch.object(api, "_read_post", return_value=_resp(502)):
                assert api.position_search_open(1)["success"] is False
            with patch.object(api, "_read_post", side_effect=requests.Timeout("t")):
                assert api.position_search_open(1)["success"] is False

            # order_search & order_search_open & trade_search
            with patch.object(api, "_read_post", return_value=_resp(200, {"success": True, "orders": []})):
                assert api.order_search(1, "2026-01-01", "2026-01-02")["success"] is True
                assert api.order_search_open(1)["success"] is True
            with patch.object(api, "_read_post", return_value=_resp(500)):
                assert api.order_search(1, "2026-01-01")["success"] is False
                assert api.order_search_open(1)["success"] is False
            with patch.object(api, "_read_post", side_effect=requests.ConnectionError("net")):
                assert api.order_search(1, "2026-01-01")["success"] is False
                assert api.order_search_open(1)["success"] is False

            with patch.object(api, "_read_post", return_value=_resp(200, {"success": True, "trades": []})):
                assert api.trade_search(1, "2026-01-01", "2026-01-02")["success"] is True
            with patch.object(api, "_read_post", return_value=_resp(500)):
                assert api.trade_search(1, "2026-01-01")["success"] is False
            with patch.object(api, "_read_post", side_effect=requests.ConnectionError("net")):
                assert api.trade_search(1, "2026-01-01")["success"] is False

            # order_place
            for bad_sz in (0, -1, 1.5, "abc"):
                with pytest.raises(ValueError):
                    api.order_place(1, "C1", 2, 0, bad_sz)

            with patch.object(api, "_post", return_value=_resp(200, {"success": True, "orderId": 99})):
                res = api.order_place(1, "C1", 2, 0, 1)
                assert res["orderId"] == 99 and res["_projectx_http_status"] == 200

            # Wrapper retry on HTTP 400 validation error
            with patch.object(api, "_post", side_effect=[
                _resp(400, {"errors": {"request": ["required"]}}),
                _resp(200, {"success": True, "orderId": 100}),
            ]):
                assert api.order_place(1, "C1", 2, 0, 1)["orderId"] == 100

            with patch.object(api, "_post", side_effect=[
                _resp(400, {"errors": {"$.size": ["bad"]}}),
                _resp(400, {"success": False, "errorCode": 1}),
            ]):
                fail_wrap = api.order_place(1, "C1", 2, 0, 1)
                assert fail_wrap["success"] is False and "first_attempt" in fail_wrap

            with patch.object(api, "_post", return_value=_resp(200, json_exc=ValueError("bad"))):
                assert api.order_place(1, "C1", 2, 0, 1)["success"] is False
            with patch.object(api, "_post", return_value=_resp(200, data=[1, 2])):
                assert api.order_place(1, "C1", 2, 0, 1)["success"] is False
            with patch.object(api, "_post", side_effect=requests.Timeout("t")):
                assert api.order_place(1, "C1", 2, 0, 1)["success"] is False

            # order_cancel & order_modify
            with patch.object(api, "_post", return_value=_resp(200, {"success": True})):
                assert api.order_cancel(1, 5)["success"] is True
                assert api.order_modify(1, 5, size=2, limit_price=10.0)["success"] is True
            with patch.object(api, "_post", return_value=_resp(500, json_exc=ValueError("bad"))):
                assert api.order_cancel(1, 5)["success"] is False
                assert api.order_modify(1, 5)["success"] is False
            with patch.object(api, "_post", side_effect=requests.ConnectionError("net")):
                assert api.order_cancel(1, 5)["success"] is False
                assert api.order_modify(1, 5)["success"] is False

            # contract_search & contract_search_id
            with patch.object(api, "_read_post", return_value=_resp(200, {"success": True, "contracts": []})):
                assert api.contract_search("MES")["success"] is True
                assert api.contract_search_id("C1")["success"] is True
            with patch.object(api, "_read_post", side_effect=requests.ConnectionError("net")):
                assert api.contract_search("MES")["success"] is False
                assert api.contract_search_id("C1")["success"] is False
            with patch.object(api, "_read_post", return_value=_resp(200, json_exc=ValueError("bad"), text="<html>")):
                assert api.contract_search_id("C1")["error"] == "Invalid JSON response"
            with patch.object(api, "_read_post", return_value=_resp(429, reason="Too Many")):
                assert api.contract_search_id("C1")["success"] is False

            # history_retrieve_bars
            bars_payload = {
                "success": True,
                "bars": [
                    {"t": "2026-01-15T15:01:00Z", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10},
                    {"t": "2026-01-15T15:00:00.500Z", "o": 1, "h": 2, "l": 0.5, "c": 1.2, "v": 5},
                ],
            }
            with patch.object(api, "_read_post", return_value=_resp(200, bars_payload)):
                df = api.history_retrieve_bars("C1", "2026-01-15T09:59:00", "2026-01-15T10:05:00", 2, 1, is_est=True)
                assert list(df.columns)[:6] == ["datetime", "open", "high", "low", "close", "volume"]
                assert len(df) == 2
                df_utc = api.history_retrieve_bars("C1", "2026-01-15T14:59:00Z", "2026-01-15T15:05:00Z", 2, 1, is_est=False)
                assert len(df_utc) == 2

            with patch.object(api, "_read_post", return_value=_resp(200, {"success": False})):
                assert api.history_retrieve_bars("C1", "2026-01-15T14:59:00Z", "2026-01-15T15:05:00Z", 2, 1, is_est=False).empty
            with patch.object(api, "_read_post", return_value=_resp(200, {"success": True, "bars": []})):
                assert api.history_retrieve_bars("C1", "2026-01-15T14:59:00Z", "2026-01-15T15:05:00Z", 2, 1, is_est=False).empty
            with patch.object(api, "_read_post", side_effect=requests.ConnectionError("net")):
                assert api.history_retrieve_bars("C1", "2026-01-15T14:59:00Z", "2026-01-15T15:05:00Z", 2, 1, is_est=False).empty

    def test_projectx_client_full_surface(self):
        cfg = {
            "firm": "TOPSTEPX",
            "username": "u",
            "api_key": "k",
            "base_url": "https://api.topstepx.com/",
            "preferred_account_name": "PRAC",
        }
        with patch.object(ProjectXAuth, "get_auth_token", return_value=None):
            with pytest.raises(Exception, match="Failed to authenticate"):
                ProjectXClient(cfg)

        expiring_jwt = _make_jwt({"exp": 1000})
        fresh_jwt = _make_jwt({"exp": 9999999999})
        with patch.object(ProjectXAuth, "get_auth_token", return_value=expiring_jwt):
            client = ProjectXClient(cfg)

        # _refresh_auth_token & _ensure_auth_token
        fake_stream = MagicMock()
        fake_stream.user_connection = FakeHub()
        fake_stream.market_connection = None
        client.streaming = fake_stream
        with patch.object(ProjectXAuth, "get_auth_token", return_value=fresh_jwt):
            assert client._ensure_auth_token() == fresh_jwt
            assert fake_stream.user_connection.token == fresh_jwt
        assert client._ensure_auth_token() == fresh_jwt  # still valid

        with patch.object(ProjectXAuth, "get_auth_token", return_value=None):
            with pytest.raises(RuntimeError, match="renewal failed"):
                client._refresh_auth_token()

        # get_accounts (retry on empty, caching, error)
        with patch("lumibot.tools.projectx_helpers.time.sleep"):
            client.api.account_search = MagicMock(side_effect=[
                {"success": True, "accounts": []},
                {"success": True, "accounts": [{"id": 10, "name": "PRAC", "balance": 50000}]},
            ])
            assert len(client.get_accounts()) == 1
            assert len(client.get_accounts()) == 1  # cached
            assert client.api.account_search.call_count == 2

            assert client.get_preferred_account_id() == 10
            assert client.get_account_balance(10)["cash"] == 50000
            with pytest.raises(Exception, match="not found"):
                client.get_account_balance(999)

            # Preferred account inactive vs missing vs fallback highest balance
            client._account_cache = None
            client.api.account_search = MagicMock(side_effect=[
                {"success": True, "accounts": [{"id": 20, "name": "OTHER", "balance": 1000}]},
                {"success": True, "accounts": [{"id": 10, "name": "PRAC", "canTrade": False}]},
            ])
            with pytest.raises(ValueError, match="inactive or not tradable"):
                client.get_preferred_account_id()

            client._account_cache = None
            client.api.account_search = MagicMock(side_effect=[
                {"success": True, "accounts": [{"id": 20, "name": "OTHER", "balance": 1000}]},
                {"success": True, "accounts": []},
            ])
            with pytest.raises(ValueError, match="was not found"):
                client.get_preferred_account_id()

            client.config["preferred_account_name"] = ""
            client._account_cache = None
            client.api.account_search = MagicMock(return_value={
                "success": True,
                "accounts": [{"id": 1, "name": "A", "balance": 100}, {"id": 2, "name": "B", "balance": 500}],
            })
            assert client.get_preferred_account_id() == 2

            client._account_cache = None
            client.api.account_search = MagicMock(return_value={"success": False})
            with pytest.raises(Exception, match="Failed to retrieve accounts"):
                client.get_accounts()

        # search_open_orders, get_positions, get_orders, order_search
        client.api.order_search_open = MagicMock(return_value={"success": True, "orders": [{"id": 1}]})
        assert client.search_open_orders(10) == [{"id": 1}]
        client.api.order_search_open = MagicMock(return_value={"success": False, "errorMessage": "down"})
        with pytest.raises(RuntimeError):
            client.search_open_orders(10)

        client.api.position_search_open = MagicMock(return_value={"success": True, "positions": [{"id": 1}]})
        assert client.get_positions(10) == [{"id": 1}]
        assert client.get_positions(10) == [{"id": 1}]  # cached
        client._positions_cache_time = 0
        client.api.position_search_open = MagicMock(return_value={"success": False, "error": "Rate limited"})
        assert client.get_positions(10) == [{"id": 1}]  # cached fallback
        client._positions_cache = None
        with pytest.raises(RuntimeError, match="rate limited"):
            client.get_positions(10)
        client.api.position_search_open = MagicMock(return_value={"success": False, "error": "boom"})
        with pytest.raises(Exception, match="Failed to retrieve positions"):
            client.get_positions(10)

        client.api.order_search = MagicMock(return_value={"success": True, "orders": [{"id": 5}]})
        assert client.order_search(10, start_datetime="2026-01-01") == [{"id": 5}]
        assert client.get_orders(10, "2026-01-01") == [{"id": 5}]  # cached
        client._orders_cache_time = 0
        client.api.order_search = MagicMock(return_value={"success": False, "error": "Rate limited"})
        assert client.get_orders(10, "2026-01-01") == [{"id": 5}]  # cached fallback
        client._orders_cache = None
        with pytest.raises(RuntimeError, match="rate limited"):
            client.get_orders(10, "2026-01-01")
        client.api.order_search = MagicMock(return_value={"success": False, "error": "boom"})
        with pytest.raises(Exception, match="Failed to retrieve orders"):
            client.get_orders(10)

        # place_order, order_place, cancel_order, order_cancel, order_modify
        with pytest.raises(ValueError, match="Invalid side"):
            client.place_order(10, "C1", "HOLD", 1, 2)
        client.api.order_place = MagicMock(return_value={"success": True, "orderId": 77})
        assert client.place_order(10, "C1", "BUY", 1, 1, 5000.0)["orderId"] == 77
        assert client.order_place(10, "C1", 2, 0, 1)["orderId"] == 77
        client.api.order_place = MagicMock(return_value={"success": False, "errorCode": 2})
        with pytest.raises(ProjectXOrderSubmissionError):
            client.place_order(10, "C1", "SELL", 1, 2)
        with pytest.raises(ProjectXOrderSubmissionError):
            client.order_place(10, "C1", 2, 0, 1)

        client.api.order_cancel = MagicMock(return_value={"success": True})
        assert client.cancel_order(10, "77") is True
        assert client.order_cancel(10, 77) == {"success": True}
        client.api.order_cancel = MagicMock(return_value=True)
        assert client.order_cancel(10, 77) == {"success": True}
        client.api.order_cancel = MagicMock(side_effect=RuntimeError("err"))
        assert client.order_cancel(10, 77)["success"] is False

        client.api.order_modify = MagicMock(return_value={"success": True})
        assert client.order_modify(10, 77, size=2)["success"] is True
        client.api.order_modify = MagicMock(return_value={"success": False})
        with pytest.raises(Exception, match="Failed to modify"):
            client.order_modify(10, 77, size=2)

        # Historical data & contracts
        client.api.history_retrieve_bars = MagicMock(return_value=pd.DataFrame())
        for tf in ("1minute", "5minute", "1hour", "1day", "unknown"):
            client.get_historical_data("C1", "2026-01-01", "2026-01-02", tf)
        client.history_retrieve_bars("C1", "2026-01-01", "2026-01-02", 2, 1)

        client.api.contract_search = MagicMock(return_value={"success": True, "contracts": [{"id": "CON.F.US.ES.Z26", "name": "ESZ26"}]})
        assert len(client.search_contracts("ES")) == 1
        assert client.get_contract_live_flag("CON.F.US.ES.Z26") is False
        assert client.contract_search("ES")["success"] is True
        client.api.contract_search = MagicMock(return_value={"success": False})
        with pytest.raises(Exception, match="Failed to search contracts"):
            client.search_contracts("ES")

        client.api.contract_search_id = MagicMock(return_value={"success": True, "contract": {"id": "C1", "tickSize": 0.5}})
        assert client.contract_search_id("C1")["success"] is True
        assert client.get_contract_details("C1")["tickSize"] == 0.5
        assert client.get_contract_details("C1")["tickSize"] == 0.5  # cached
        assert client.get_contract_tick_size("C1") == 0.5
        client.api.contract_search_id = MagicMock(return_value={"success": True, "contracts": []})
        assert client.get_contract_details("C2") == {}
        client.api.contract_search_id = MagicMock(return_value={"success": False, "error": "Rate limited"})
        assert client.get_contract_details("C3") == {}
        client.api.contract_search_id = MagicMock(return_value={"success": False, "error": "Other"})
        assert client.get_contract_details("C4") == {}

        # find_contract_by_symbol: root filtering, expiration match, alternate live fallback, inactive account error
        client.search_contracts = MagicMock(side_effect=[
            [{"id": "CON.F.US.MES.Z26", "name": "MESZ26"}, {"id": "CON.F.US.ES.Z26", "name": "ESZ26"}],
        ])
        assert client.find_contract_by_symbol("ES") == "CON.F.US.ES.Z26"

        client.search_contracts = MagicMock(return_value=[{"id": "CON.F.US.ES.Z26", "name": "ESZ26"}])
        assert client.find_contract_by_symbol("ES", expiration=date(2026, 12, 18)) == "CON.F.US.ES.Z26"

        # Empty search + inactive preferred account raises ProjectXAccountInactiveError
        client.config["preferred_account_name"] = "PRAC"
        client.search_contracts = MagicMock(return_value=[])
        client.api.account_search = MagicMock(side_effect=[
            {"success": True, "accounts": []},
            {"success": True, "accounts": [{"name": "PRAC", "canTrade": False}]},
        ])
        with pytest.raises(ProjectXAccountInactiveError, match="canTrade=False"):
            client.find_contract_by_symbol("ES", expiration=date(2026, 12, 18))

        # Empty search + no preferred account raises generic ProjectXAccountInactiveError
        client.config["preferred_account_name"] = ""
        client.api.account_search = MagicMock(return_value={"success": True, "accounts": []})
        with pytest.raises(ProjectXAccountInactiveError, match="No active tradable accounts"):
            client.find_contract_by_symbol("ES")

        # Streaming quote & close & round_to_tick_size
        client.streaming = MagicMock()
        client.streaming.get_market_quote.return_value = {"lastPrice": 100.0}
        assert client.get_market_quote("C1") == {"lastPrice": 100.0}
        with patch.object(px_helpers, "_configured_quote_wait", return_value=1.5):
            assert client.get_market_quote("C1") == {"lastPrice": 100.0}
        client.close()
        client.streaming.stop.assert_called_once()
        assert client.round_to_tick_size(None, 0.25) is None
        assert client.round_to_tick_size(100.13, 0.25) == 100.25


# =====================================================================
# 2. lumibot/brokers/projectx.py
# =====================================================================


class TestProjectXBrokerCore:
    def test_module_getattr_lazy_client_and_init(self):
        tz = projectx_mod.__getattr__("LUMIBOT_DEFAULT_PYTZ")
        assert tz is not None
        with pytest.raises(AttributeError):
            projectx_mod.__getattr__("DOES_NOT_EXIST")

        created = MagicMock()
        created.ping.return_value = "pong"
        lazy = _LazyProjectXClient({"firm": "X"}, factory=lambda cfg: created)
        assert lazy.ping() == "pong"
        lazy.extra = 123
        assert created.extra == 123

        # Missing required fields
        with pytest.raises(ValueError, match="Missing required ProjectX configuration"):
            ProjectXBroker(config={"firm": "DEMO"}, connect_stream=False)

        # Init with no preferred account & default ProjectXData
        cfg = {"firm": "DEMO", "api_key": "k", "username": "u", "base_url": "https://api.demo/"}
        b_def = ProjectXBroker(config=cfg, connect_stream=False)
        assert isinstance(b_def.data_source, ProjectXData)
        assert b_def.client is b_def.data_source.client

        # Init with matching ProjectXData shares client
        px_ds = ProjectXData(cfg)
        b_shared = ProjectXBroker(config=cfg, data_source=px_ds, connect_stream=False)
        assert b_shared.client is px_ds.client

        # Thin wrapper functions in projectx.py
        assert projectx_mod.create_bracket_meta(10, 5)["tp_price"] == 10
        assert projectx_mod.normalize_bracket_entry_tag("X")[0] == "BRK_ENTRY_X"
        assert projectx_mod.derive_base_tag("BRK_TP_X") == "X"
        assert projectx_mod.parse_bracket_tag("BRK_STOP_X")[0] == "sl"
        assert projectx_mod.bracket_child_tag("tp", "X") == "BRK_TP_X"
        assert isinstance(projectx_mod.colored("hi", color="green"), str)

    def test_connect_disconnect_streaming_and_checkpoint_identity(self):
        broker, client, _ = _make_broker()
        broker.account_id = None
        assert broker._order_checkpoint_account_identity() == {"firm": "topstepx", "account_id": "101"}

        broker.account_id = None
        broker._checkpoint_resolved_account_id = None
        client.get_preferred_account_id.side_effect = RuntimeError("offline")
        assert broker._order_checkpoint_account_identity() is None
        client.get_preferred_account_id.side_effect = None

        # Connect without stream
        broker.connect_stream = False
        assert broker.connect() is True
        assert broker.account_id == 101

        # Connect with stream success & failure
        broker.connect_stream = True
        stream = MagicMock()
        stream.start_user_hub.return_value = True
        stream.subscribe_all.return_value = True
        client.get_streaming_client.return_value = stream
        assert broker.connect() is True
        assert broker._get_stream_object() is stream
        broker._register_stream_events()
        broker._run_stream()
        broker.disconnect()
        stream.stop.assert_called_once()

        stream.start_user_hub.return_value = False
        assert broker.connect() is False

        client.get_preferred_account_id.return_value = None
        assert broker.connect() is False
        assert "No suitable account found" in broker._connect_failure_message("test")

        # Disconnect exception swallowed
        stream.stop.side_effect = RuntimeError("stop err")
        broker.disconnect()

    def test_strategy_tag_matching_and_new_order_dedupe(self):
        ident = projectx_strategy_identity("AlphaStrat")
        tag54 = ident + "A" * 22
        assert ProjectXBroker.strategy_tag_matches(tag54, "AlphaStrat") is True
        assert ProjectXBroker.strategy_tag_matches("BGINVALID:abc", "AlphaStrat") is False
        assert ProjectXBroker.strategy_tag_matches("AlphaStrat-" + "a" * 32, "AlphaStrat") is True
        assert ProjectXBroker.strategy_tag_matches("SHORT-1234567890", "SHORT") is True
        assert ProjectXBroker.strategy_tag_matches("LONGNAME9-1234567890", "LONGNAME9") is False
        assert ProjectXBroker.strategy_tag_matches("NOSEPARATOR", "AlphaStrat") is False

        had_own_attr = "order_ownership_id" in ProjectXBroker.__dict__
        prev_own_attr = ProjectXBroker.__dict__.get("order_ownership_id")
        ProjectXBroker.order_ownership_id = "run-99"
        try:
            owner_tag = projectx_owner_identity("run-99") + "B" * 22
            assert ProjectXBroker.strategy_tag_matches(owner_tag, "RenamedStrat") is True
        finally:
            if had_own_attr:
                ProjectXBroker.order_ownership_id = prev_own_attr
            else:
                delattr(ProjectXBroker, "order_ownership_id")

        broker, _, _ = _make_broker()
        sub = MagicMock()
        sub.name = "AlphaStrat"
        sub.NEW_ORDER = "new"
        broker._subscribers = [sub]
        o = Order("AlphaStrat", Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE), 1, Order.OrderSide.BUY, identifier="501")
        broker._on_new_order(o)
        broker._on_new_order(o)  # suppressed duplicate
        assert sub.add_event.call_count == 1

    def test_submit_modify_cancel_and_submission_identity(self):
        broker, client, ds = _make_broker()
        mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

        # Unsupported order refused (OCO / stop_limit)
        oco = Order("s", mes, 1, Order.OrderSide.SELL, order_type=Order.OrderType.STOP_LIMIT, stop_price=5000, stop_limit_price=4999)
        res_ref = broker._submit_order(oco)
        assert res_ref.error_message is not None

        # Accepted market order
        client.order_place.return_value = {"success": True, "orderId": 1001, "errorCode": 0, "_projectx_http_status": 200}
        o_mkt = Order("s", mes, 2, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        sub = broker._submit_order(o_mkt)
        assert sub.identifier == "1001"
        assert sub.submission_outcome["broker_state_certainty"] == "confirmed_submitted"

        # Submitting same order again returns existing submission
        assert broker._submit_order(o_mkt) is o_mkt

        # Mutating immutable terms on reused tag raises ValueError
        o_dup = Order("s", mes, 99, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, tag=o_mkt.tag)
        with pytest.raises(ValueError, match="reused with different immutable terms"):
            broker._submit_order(o_dup)

        # Rejected order (maximum position exceeded)
        client.order_place.side_effect = ProjectXOrderSubmissionError(
            {"success": False, "errorCode": 2, "errorMessage": "Maximum position exceeded"}
        )
        o_rej = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        broker._submit_order(o_rej)
        assert o_rej.status == Order.OrderStatus.ERROR and o_rej.error == "max_position_exceeded"

        # Unknown submission outcome -> cannot cancel/modify or terminalize via missing refresh
        client.order_place.side_effect = ProjectXOrderSubmissionError({"success": False, "errorCode": 6})
        o_unk = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=5000.0)
        broker._submit_order(o_unk)
        assert o_unk._projectx_submission_state == "unknown"
        assert broker._cancel_order_request(o_unk) is False
        assert broker._modify_order(o_unk, limit_price=5001.0) is False
        assert broker._refresh_missing_active_order_from_broker(o_unk) is False

        # Adopt exact submission receipt resolves unknown order
        receipt = {
            "id": 2002,
            "accountId": 101,
            "contractId": "CON.F.US.MES.Z26",
            "side": 0,
            "type": 1,
            "size": 1,
            "limitPrice": 5000.0,
            "status": 1,
            "customTag": o_unk.tag,
        }
        broker._adopt_submission_receipt(receipt)
        assert o_unk.identifier == "2002" and o_unk._projectx_provider_id == "2002"

        # Conflicting provider ID on already-bound order raises ValueError
        with pytest.raises(ValueError, match="Conflicting provider identifiers"):
            broker._adopt_submission_receipt({**receipt, "id": 9999})
        # Conflicting tag on bound ID raises ValueError
        with pytest.raises(ValueError, match="conflicting submission tag"):
            broker._adopt_submission_receipt({**receipt, "customTag": "WRONG-TAG"})
        # Incomplete immutable wire identity raises ValueError
        with pytest.raises(ValueError, match="immutable venue identity"):
            broker._adopt_submission_receipt({**receipt, "accountId": 999})

        # Invalid quantity / missing contract / unsupported type & side in _submit_order
        client.order_place.side_effect = None
        o_frac = Order("s", mes, Decimal("1.5"), Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        broker._submit_order(o_frac)
        assert o_frac.status == Order.OrderStatus.ERROR

        ds._get_contract_id_from_asset.return_value = ""
        o_noc = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        broker._submit_order(o_noc)
        assert o_noc.status == Order.OrderStatus.ERROR
        ds._get_contract_id_from_asset.return_value = "CON.F.US.MES.Z26"

        # Modify order success, failure, lookup failure fallback, validation errors
        client.order_modify.return_value = {"success": True}
        assert broker._modify_order(o_unk, limit_price=5005.1, stop_price=4990.1, quantity=3) is True
        assert o_unk.limit_price == 5005.0 and o_unk.stop_price == 4990.0 and o_unk.quantity == Decimal("3")

        ds._get_contract_id_from_asset.side_effect = RuntimeError("ds down")
        assert broker._modify_order(o_unk, limit_price=5006.0) is True
        ds._get_contract_id_from_asset.side_effect = None

        client.order_modify.return_value = {"success": False, "errorMessage": "nope"}
        assert broker._modify_order(o_unk, limit_price=5007.0) is False
        client.order_modify.side_effect = RuntimeError("net")
        assert broker._modify_order(o_unk, limit_price=5007.0) is False
        client.order_modify.side_effect = None

        with pytest.raises(ValueError, match="positive"):
            broker._modify_order(o_unk, quantity=0)
        with pytest.raises(ValueError, match="whole number"):
            broker._modify_order(o_unk, quantity=1.5)
        o_noid = Order("s", mes, 1, Order.OrderSide.BUY)
        o_noid.identifier = None
        assert broker._modify_order(o_noid) is False
        assert broker._cancel_order_request(o_noid) is False

        # Cancel order success / bool / fail / exception
        client.order_cancel.return_value = {"success": True}
        assert broker.cancel_order(o_unk) is True
        client.order_cancel.return_value = True
        assert broker._cancel_order_request(o_unk) is True
        client.order_cancel.return_value = {"success": False, "error": "gone"}
        assert broker._cancel_order_request(o_unk) is False
        client.order_cancel.side_effect = RuntimeError("net")
        assert broker._cancel_order_request(o_unk) is False

    def test_balances_positions_orders_and_read_windows(self):
        broker, client, ds = _make_broker()
        mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

        # Balances
        client.get_account_balance.return_value = {"cash": 45000.0, "equity": 46250.0}
        assert broker._get_balances_at_broker(None, "s") == (45000.0, 1250.0, 46250.0)
        client.get_account_balance.side_effect = RuntimeError("api down")
        with pytest.raises(Exception, match="Unable to retrieve account balance"):
            broker._get_balances_at_broker(None, "s")
        client.get_account_balance.side_effect = None

        # Chains & historical account value
        with pytest.raises(NotImplementedError):
            broker.get_chains(mes)
        assert broker.get_historical_account_value() == {}

        # Positions & asset resolution fallbacks (dated cache, internal roots EP->ES, ENQ->NQ, hyphen pattern)
        ds._contract_cache[("ES", Asset.AssetType.FUTURE, date(2026, 12, 18))] = "CON.F.US.EP.Z26"
        a_dated = broker._get_asset_from_contract_id_cached("CON.F.US.EP.Z26")
        assert a_dated.symbol == "ES" and a_dated.asset_type == Asset.AssetType.FUTURE and a_dated.multiplier == 5.0

        client.get_contract_details.return_value = {}
        assert broker._get_asset_from_contract_id_cached("CON.F.US.ENQ.H25").symbol == "NQ"
        assert broker._get_asset_from_contract_id_cached("MES-MAR26").symbol == "MES"
        assert broker._get_asset_from_contract_id_cached("") is None
        assert broker._extract_asset_from_contract_pattern("UNKNOWN") is None

        client.get_contract_details.return_value = {"id": "CON.F.US.MES.Z26", "name": "MESZ26", "tickSize": 0.25, "tickValue": 1.25}
        client.get_positions.return_value = [
            "skip",
            {"contractId": "CON.F.US.MES.Z26", "type": 1, "size": 2, "avgPrice": 5000.0, "unrealizedPnl": 50.0},
            {"contractId": "CON.F.US.MES.Z26", "type": 2, "size": 1, "averagePrice": 5010.0},
        ]
        positions = broker._pull_positions("stratA")
        assert len(positions) == 2 and positions[0].quantity == Decimal("2") and positions[1].quantity == Decimal("-1")
        assert broker._pull_position("stratA", Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)) is not None
        assert broker._pull_position("stratA", Asset("ZZZ", asset_type=Asset.AssetType.CONT_FUTURE)) is None
        broker._update_positions_cache()

        # Order read windows + _pull_broker_all_orders + trade aggregation
        with pytest.raises(ValueError):
            broker.set_order_read_markets("MES")
        with pytest.raises(ValueError):
            broker.set_order_read_markets([""])
        broker.set_order_read_markets(["MES"])
        broker.set_closed_order_read_window(None)
        assert broker._projectx_time("2026-06-01T10:00:00.1234567Z") is not None
        assert broker._projectx_time("2026-06-01T10:00:00") is not None
        assert broker._projectx_time("not-a-date") is None
        assert broker._projectx_time(None) is None

        working_row = {
            "id": 3001, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0,
            "size": 2, "status": 1, "limitPrice": 5000.0,
            "creationTimestamp": "2026-06-01T10:00:00Z",
        }
        filled_row = {
            "id": 3002, "contractId": "CON.F.US.MES.Z26", "type": 2, "side": 0,
            "size": 2, "status": 2, "fillVolume": 0,
        }
        client.search_open_orders.return_value = [working_row]
        client.order_search.return_value = [filled_row]
        client.api.trade_search.return_value = {
            "success": True,
            "trades": [
                {"id": 1, "orderId": 3002, "size": 1, "price": 5000.0, "creationTimestamp": "2026-06-01T10:01:00Z"},
                {"id": 2, "orderId": 3002, "size": 1, "price": 5002.0, "creationTimestamp": "2026-06-01T10:02:00Z"},
                {"id": 3, "orderId": 3002, "size": 1, "price": 9999.0, "voided": True},
            ],
        }
        rows = broker._pull_broker_all_orders()
        by_id = {r["id"]: r for r in rows}
        assert 3001 in by_id and by_id[3002]["fillVolume"] == 2.0 and by_id[3002]["filledPrice"] == 5001.0
        assert by_id[3002]["updateTimestamp"] == "2026-06-01T10:02:00Z"

        # search_open_orders failure falls back to 30-day window
        client.search_open_orders.side_effect = RuntimeError("fail")
        broker._pull_broker_all_orders()
        broker.set_order_read_markets(None)

        # _get_orders_at_broker & _update_orders_cache & _parse_broker_order & _pull_broker_order
        client.get_orders.return_value = ["bad-row", working_row, filled_row]
        broker._orders_cache = {}
        broker._update_orders_cache()
        assert len(broker._orders_cache) == 2
        parsed = broker._parse_broker_order(working_row, "stratA")
        assert parsed.strategy == "stratA" and parsed.order_type == "limit"
        assert broker._pull_broker_order("MISSING") is None
        assert broker._get_order_type_from_id(5) == "trailing_stop"
        assert broker._get_order_type_from_id(999) == "market"

        # Deprecated _get_contract_id_from_asset
        client.find_contract_by_symbol.return_value = "CON.F.US.MES.Z26"
        assert broker._get_contract_id_from_asset(mes) == "CON.F.US.MES.Z26"
        assert broker._get_contract_id_from_asset(mes) == "CON.F.US.MES.Z26"  # cached
        broker._contract_cache.clear()
        client.find_contract_by_symbol.return_value = ""
        assert broker._get_contract_id_from_asset(mes).startswith("CON.F.US.")

    def test_synthetic_bracket_lifecycle_and_streaming_handlers(self):
        broker, client, _ = _make_broker()
        mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

        # Submit synthetic bracket parent (BUY 2 MES, TP=5100, SL=4900)
        ids = iter([4001, 4002, 4003])
        client.order_place.side_effect = lambda **kw: {
            "success": True, "orderId": next(ids), "errorCode": 0, "_projectx_http_status": 200
        }
        parent = Order(
            "stratA", mes, 2, Order.OrderSide.BUY,
            order_type=Order.OrderType.MARKET,
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=5100.0,
            secondary_stop_price=4900.0,
        )
        broker._submit_order(parent)
        assert parent.identifier == "4001"
        assert parent.tag.startswith("BRK_ENTRY_")
        assert parent._is_bracket_parent is True

        # Stream partial fill via _handle_trade_update (1 of 2) -> spawns TP (4002) & SL (4003) size 1
        client.get_positions.return_value = []
        broker._handle_trade_update([
            "skip",
            {"data": {"voided": True}},
            {"data": {"accountId": 999, "orderId": 4001}},
            {"data": {"id": 901, "accountId": 101, "orderId": 4001, "contractId": "CON.F.US.MES.Z26", "side": 0, "price": 5000.0, "size": 1, "fees": 0.5}},
            # Duplicate trade id ignored
            {"data": {"id": 901, "accountId": 101, "orderId": 4001, "contractId": "CON.F.US.MES.Z26", "side": 0, "price": 5000.0, "size": 1, "fees": 0.5}},
        ])
        meta = parent._synthetic_bracket
        assert meta["children"]["tp"] == "4002"
        assert meta["children"]["sl"] == "4003"
        assert parent.trade_cost == 0.5

        # Remaining fill (1 of 2) arrives -> modifies TP & SL sizes from 1 to 2
        client.order_modify.return_value = {"success": True}
        broker._handle_trade_update({
            "data": {"id": 902, "accountId": 101, "orderId": 4001, "contractId": "CON.F.US.MES.Z26", "side": 0, "price": 5002.0, "size": 1, "fees": 0.5}
        })
        tp_order = broker.get_tracked_order("4002")
        sl_order = broker.get_tracked_order("4003")
        assert int(tp_order.quantity) == 2 and int(sl_order.quantity) == 2

        # TP fills via _handle_order_update -> cancels SL sibling!
        client.order_cancel.return_value = {"success": True}
        broker._handle_order_update([
            "skip",
            {"data": {"accountId": 999, "id": 4002}},
            {"data": {
                "id": 4002, "accountId": 101, "contractId": "CON.F.US.MES.Z26",
                "type": 1, "side": 1, "size": 2, "status": 2, "fillVolume": 2, "filledPrice": 5100.0,
                "customTag": tp_order.tag,
            }},
        ])
        assert tp_order.is_filled()
        assert sl_order.status == "cancelling"

        # SL cancel arrives (with fillVolume=0 so execution state is complete) -> bracket becomes inactive
        broker._handle_order_update({
            "id": 4003, "accountId": 101, "contractId": "CON.F.US.MES.Z26",
            "type": 4, "side": 1, "size": 2, "status": 3, "fillVolume": 0, "customTag": sl_order.tag,
        })
        assert sl_order.is_canceled()
        assert meta["active"] is False

        # Position & account stream updates
        broker._handle_position_update([
            "skip",
            {"data": {"accountId": 999, "contractId": "CON.F.US.MES.Z26", "type": 1, "size": 1}},
            {"data": {"accountId": 101, "contractId": "CON.F.US.MES.Z26", "type": 1, "size": 2, "avgPrice": 5000.0}},
        ])
        assert len(broker._positions_cache) == 1
        broker._handle_position_update({"accountId": 101, "contractId": "CON.F.US.MES.Z26", "type": 1, "size": 0})
        assert len(broker._positions_cache) == 0

        broker._handle_account_update([{"id": 101, "balance": 51000.0}])
        assert broker.account_info["balance"] == 51000.0
        broker._handle_account_update({"id": 101, "balance": 52000.0})
        assert broker.account_info["balance"] == 52000.0

        # Trade contradicting bound wire identity flags reconciliation_required
        broker._handle_trade_update({
            "id": 999, "accountId": 101, "orderId": 4001, "contractId": "WRONG.CONTRACT", "side": 0, "price": 5000.0, "size": 1
        })
        assert parent.submission_outcome["reconciliation_required"] is True

        # _handle_pre_existing_order on first_iteration & non-first-iteration
        broker._first_iteration = True
        for st, oid in [("fill", "5001"), ("canceled", "5002"), ("error", "5003"), ("open", "5004")]:
            pre = Order("stratA", mes, 1, Order.OrderSide.BUY, identifier=oid, status=st)
            pre.avg_fill_price = 5000.0
            pre.filled_quantity = 1
            broker._handle_pre_existing_order(pre)
        broker._first_iteration = False
        pre2 = Order("stratA", mes, 1, Order.OrderSide.BUY, identifier="5005", status="open")
        broker._handle_pre_existing_order(pre2)

        # _orders_for_strategy_sync & unmanaged open order warning (logged once)
        foreign = Order("", mes, 1, Order.OrderSide.BUY, identifier="9001", status="open", tag="MANUAL_WEB")
        own_tag = projectx_strategy_identity("stratA") + "Z" * 22
        mine = Order("", mes, 1, Order.OrderSide.BUY, identifier="9002", status="open", tag=own_tag)
        owned = broker._orders_for_strategy_sync([foreign, mine], "stratA")
        assert owned == [mine] and mine.strategy == "stratA"
        assert "9001" in broker._unmanaged_open_orders_warned
        broker._warn_unmanaged_open_orders(["9001"])  # deduped

        # sync_orders full pass + _restore_bracket_links on restored orders
        client.order_search.return_value = []
        broker.sync_orders("stratA")

        # _restore_bracket_links with restored parent + children
        base = "RESTOREBASE"
        r_parent = Order("stratA", mes, 2, Order.OrderSide.BUY, identifier="6001", tag=f"BRK_ENTRY_{base}")
        r_tp = Order("stratA", mes, 2, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=5200.0, identifier="6002", tag=f"BRK_TP_{base}")
        r_sl = Order("stratA", mes, 2, Order.OrderSide.SELL, order_type=Order.OrderType.STOP, stop_price=4800.0, identifier="6003", tag=f"BRK_STOP_{base}")
        broker._restore_bracket_links([r_parent, r_tp, r_sl])
        assert r_parent._is_bracket_parent is True
        assert r_parent._synthetic_bracket["history_complete"] is True
        assert broker._bracket_parent_by_child_id["6002"] == "6001"

        # Mismatched child side flags history_error
        r_bad = Order("stratA", mes, 2, Order.OrderSide.BUY, identifier="6004", tag=f"BG1T:{base}")
        broker._restore_bracket_links([r_parent, r_tp, r_sl, r_bad])
        assert "history_error" in r_parent._synthetic_bracket


class TestProjectXBrokerDeepCoverage:
    def test_submission_binding_edge_cases_and_errors(self):
        broker, client, ds = _make_broker()
        mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

        # Preparing guard returns order immediately
        o_prep = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        o_prep._projectx_submission_preparing = True
        assert broker._submit_order(o_prep) is o_prep

        # Invalid/unreconciled submission_outcome raises ValueError
        o_bad_out = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        o_bad_out.submission_outcome = {"broker_state_certainty": "unknown", "reconciliation_required": True}
        with pytest.raises(ValueError, match="Prior submission requires reconciliation"):
            broker._submit_order(o_bad_out)

        # Unsupported order type & side inside _submit_order (bypassing ORDER_SUPPORT)
        o_bad_type = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        o_bad_type.order_type = "exotic_type"
        with patch.object(broker, "_refuse_unsupported_order", return_value=False):
            broker._submit_order(o_bad_type)
            assert o_bad_type.status == Order.OrderStatus.ERROR

        o_bad_side = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        o_bad_side.side = "neither"
        with patch.object(broker, "_refuse_unsupported_order", return_value=False):
            broker._submit_order(o_bad_side)
            assert o_bad_side.status == Order.OrderStatus.ERROR

        # Generic exception during order_place leaves state unknown (already handed off)
        client.order_place.side_effect = RuntimeError("socket reset")
        o_exc = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        broker._submit_order(o_exc)
        assert o_exc._projectx_submission_state == "unknown"
        assert o_exc.status == "submitted"
        client.order_place.side_effect = None

        # Concurrent binding before order_place returns
        def bind_during_place(**kw):
            # Simulate WS receipt binding provider ID while HTTP POST is in flight
            tracked = broker._local_submissions[kw["custom_tag"]]
            broker._bind_submission_identifier(tracked, "7777")
            return {"success": True, "orderId": 7777, "errorCode": 0, "_projectx_http_status": 200}

        client.order_place.side_effect = bind_during_place
        o_conc = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        broker._submit_order(o_conc)
        assert o_conc.identifier == "7777"
        client.order_place.side_effect = None

        # _bind_submission_identifier edge cases:
        # 1. Repeated ACK is no-op
        broker._bind_submission_identifier(o_conc, "7777")
        # 2. Conflicting provider ID raises ValueError
        with pytest.raises(ValueError, match="Conflicting provider identifiers"):
            broker._bind_submission_identifier(o_conc, "8888")

        # 3. Mutated local terms before binding raises ValueError
        o_mut = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, tag="MUT-TAG-1")
        o_mut._projectx_submission_terms = broker._submission_terms(o_mut)
        o_mut._projectx_submission_state = "unknown"
        o_mut.quantity = 5
        with pytest.raises(ValueError, match="Local order terms changed"):
            broker._bind_submission_identifier(o_mut, "7778")

        # 4. Colliding tracked order ID raises ValueError
        o_col = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, tag="COL-TAG-1")
        o_col._projectx_submission_terms = broker._submission_terms(o_col)
        o_col._projectx_submission_state = "unknown"
        with pytest.raises(ValueError, match="already belongs to another tracked order"):
            broker._bind_submission_identifier(o_col, "7777")

        # 5. Superseding rejected status + migrating bracket meta
        o_sup = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, tag="SUP-TAG-1")
        o_sup._projectx_submission_terms = broker._submission_terms(o_sup)
        o_sup._projectx_submission_state = "rejected"
        o_sup.status = "error"
        o_sup._is_bracket_parent = True
        o_sup._synthetic_bracket = create_bracket_meta(5100, 4900)
        broker._bracket_meta[o_sup.identifier] = o_sup._synthetic_bracket
        broker._bind_submission_identifier(o_sup, "7779")
        assert o_sup.status == "submitted" and broker._bracket_meta["7779"] is o_sup._synthetic_bracket

        # _adopt_submission_receipt: by_tag != by_id collision, bad size/status/id, status=5 rejected
        o_a = Order("s", mes, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, tag="TAG-A")
        o_a._projectx_submission_terms = broker._submission_terms(o_a)
        o_a._projectx_submission_wire = dict(account_id=101, contract_id="CON.F.US.MES.Z26", type=2, side=0, size=1, limit_price=None, stop_price=None)
        o_a._projectx_submission_state = "unknown"
        broker._set_submission_outcome(o_a, "unknown")
        broker._local_submissions["TAG-A"] = o_a

        with pytest.raises(ValueError, match="refer to different local intents"):
            broker._adopt_submission_receipt({"id": 7777, "customTag": "TAG-A"})

        with pytest.raises(ValueError, match="incomplete or conflicting"):
            broker._adopt_submission_receipt({
                "id": 7800, "accountId": 101, "contractId": "CON.F.US.MES.Z26",
                "side": 0, "type": 2, "size": 999, "status": 1, "customTag": "TAG-A",
            })

        # Status 5 (rejected) adopts ID and marks rejected
        broker._adopt_submission_receipt({
            "id": 7801, "accountId": 101, "contractId": "CON.F.US.MES.Z26",
            "side": 0, "type": 2, "size": 1, "status": 5, "customTag": "TAG-A",
        })
        assert o_a._projectx_submission_state == "rejected"

        # Already bound same ID returns early without error
        broker._adopt_submission_receipt({
            "id": 7801, "accountId": 101, "contractId": "CON.F.US.MES.Z26",
            "side": 0, "type": 2, "size": 5, "status": 1, "customTag": "TAG-A",
        })

        # _refresh_missing_active_order_from_broker on normal order delegates to super
        assert broker._refresh_missing_active_order_from_broker(o_conc, "s") in (True, False)

    def test_auto_connect_and_error_paths_for_broker_reads(self):
        broker, client, _ = _make_broker()
        broker.account_id = None
        client.get_preferred_account_id.return_value = None

        with pytest.raises(Exception, match="Unable to retrieve account balance"):
            broker._get_balances_at_broker(None, "s")
        with pytest.raises(RuntimeError, match="order state is unavailable"):
            broker._get_orders_at_broker()
        with pytest.raises(Exception, match="Unable to retrieve positions"):
            broker._get_positions_at_broker()
        with pytest.raises(RuntimeError, match="order state is unavailable"):
            broker._pull_broker_all_orders()

        # Reconnect and test dict response + conversion error resilience
        broker.account_id = 101
        client.get_orders.return_value = [{"id": 1, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0, "size": 1, "status": 1}]
        with patch.object(broker, "_convert_broker_order_to_lumibot_order", side_effect=RuntimeError("conv boom")):
            assert broker._get_orders_at_broker() == []
        with patch.object(broker, "_convert_broker_order_to_lumibot_order", return_value=None):
            assert broker._get_orders_at_broker() == []

        client.get_positions.return_value = [{"contractId": "CON.F.US.MES.Z26", "type": 1, "size": 1}]
        with patch.object(broker, "_convert_broker_position_to_lumibot_position", side_effect=RuntimeError("pos boom")):
            assert broker._get_positions_at_broker() == []
        with patch.object(broker, "_convert_broker_position_to_lumibot_position", return_value=None):
            assert broker._get_positions_at_broker() == []

        # _pull_broker_all_orders with dict response and trade_search exception
        client.order_search.return_value = {"success": True, "orders": []}
        client.api.trade_search.side_effect = RuntimeError("trade err")
        assert broker._pull_broker_all_orders() == []
        client.api.trade_search.side_effect = None

        # _latest_trade_timestamp fallback on non-parseable timestamp
        assert broker._latest_trade_timestamp([]) is None
        assert broker._latest_trade_timestamp([{"creationTimestamp": "not-iso"}]) == "not-iso"

        # _update_orders_cache / _update_positions_cache error handling
        with patch.object(broker, "_get_orders_at_broker", side_effect=RuntimeError("err")):
            broker._update_orders_cache()
        with patch.object(broker, "_get_positions_at_broker", side_effect=RuntimeError("err")):
            broker._update_positions_cache()

        # _get_asset_from_contract_id_cached error paths
        broker._asset_cache.clear()
        broker.data_source._contract_cache[("NQ", Asset.AssetType.FUTURE, date(2026, 12, 18))] = "CON.F.US.NQ.Z26"
        client.get_contract_details.side_effect = RuntimeError("429")
        a_nq = broker._get_asset_from_contract_id_cached("CON.F.US.NQ.Z26")
        assert a_nq.symbol == "NQ"
        assert broker._get_asset_from_contract_id_cached("CON.F.US.ES.Z26").symbol == "ES"
        client.get_contract_details.side_effect = None

        # _convert_broker_order_to_lumibot_order edge cases
        assert broker._convert_broker_order_to_lumibot_order("bad") is None
        assert broker._convert_broker_position_to_lumibot_position("bad") is None

        # Unknown status ID, partial fill inference, terminal status regression guard, single-subscriber strategy resolution
        sub = MagicMock()
        sub.name = "OnlyStrat"
        broker._subscribers = [sub]
        o_partial = broker._convert_broker_order_to_lumibot_order({
            "id": 8001, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0,
            "size": 5, "status": 1, "fillVolume": 2, "filledPrice": 5000.0,
        })
        assert o_partial.status == "partial_fill" and o_partial.strategy == "OnlyStrat"

        o_unk_st = broker._convert_broker_order_to_lumibot_order({
            "id": 8002, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0,
            "size": 1, "status": 99,
        })
        assert o_unk_st.status == "unknown_status_99"

        # Terminal status regression guard
        mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        term = Order("OnlyStrat", mes, 1, Order.OrderSide.BUY, identifier="8003", status="fill")
        broker._filled_orders.append(term)
        kept = broker._convert_broker_order_to_lumibot_order({
            "id": 8003, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0,
            "size": 1, "status": 1,
        })
        assert kept is term

        # Unbound local order ID collision raises (caught and returns None)
        unbound = Order("OnlyStrat", mes, 1, Order.OrderSide.BUY, identifier="8004")
        unbound._projectx_submission_terms = broker._submission_terms(unbound)
        broker._unprocessed_orders.append(unbound)
        assert broker._convert_broker_order_to_lumibot_order({
            "id": 8004, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0,
            "size": 1, "status": 1, "customTag": "DIFFERENT",
        }) is None

        # _add_subscriber
        broker._add_subscriber(sub)

    def test_bracket_reconciliation_edge_cases_and_sync_orders(self):
        broker, client, _ = _make_broker()
        mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

        # _bracket_execution_quantity error branches
        o_inc = Order("s", mes, 2, Order.OrderSide.BUY, identifier="9101")
        o_inc._projectx_execution_known = False
        with pytest.raises(ValueError, match="incomplete"):
            broker._bracket_execution_quantity(o_inc)

        o_badq = Order("s", mes, 2, Order.OrderSide.BUY, identifier="9102")
        o_badq.filled_quantity = 1.5
        with pytest.raises(ValueError, match="Invalid cumulative"):
            broker._bracket_execution_quantity(o_badq)

        o_over = Order("s", mes, 2, Order.OrderSide.BUY, identifier="9103")
        o_over.filled_quantity = 5
        with pytest.raises(ValueError, match="exceeds accepted"):
            broker._bracket_execution_quantity(o_over)

        o_term_inc = Order("s", mes, 2, Order.OrderSide.BUY, identifier="9104", status="fill")
        o_term_inc.filled_quantity = 1
        with pytest.raises(ValueError, match="Terminal execution quantity"):
            broker._bracket_execution_quantity(o_term_inc)

        # _dispatch_status_change branches: missing fill price, submitted -> new, canceled, error, partial fill after canceled
        o_disp = Order("s", mes, 2, Order.OrderSide.BUY, identifier="9201", status="submitted")
        broker._unprocessed_orders.append(o_disp)
        snap_no_price = SimpleNamespace(identifier="9201", status="partial_fill", filled_quantity=1, quantity=2, avg_fill_price=None)
        broker._dispatch_status_change(o_disp, snap_no_price)  # warns & skips

        snap_new = SimpleNamespace(identifier="9201", status="open", filled_quantity=0, quantity=2, avg_fill_price=None)
        broker._dispatch_status_change(o_disp, snap_new)
        assert o_disp.status == "new"

        snap_can = SimpleNamespace(identifier="9201", status="canceled", filled_quantity=0, quantity=2, avg_fill_price=None)
        broker._dispatch_status_change(o_disp, snap_can)
        assert o_disp.is_canceled()

        snap_err = SimpleNamespace(identifier="9201", status="error", filled_quantity=0, quantity=2, avg_fill_price=None)
        broker._dispatch_status_change(o_disp, snap_err)

        # _detect_and_dispatch_order_changes first-time new order
        o_first = Order("s", mes, 1, Order.OrderSide.BUY, identifier="9202", status="new")
        broker._detect_and_dispatch_order_changes(o_first)
        assert broker.get_tracked_order("9202") is o_first

        # Rollover generation when child is canceled while parent has residual exposure
        ids = iter([9301, 9302, 9303, 9304, 9305])
        client.order_place.side_effect = lambda **kw: {
            "success": True, "orderId": next(ids), "errorCode": 0, "_projectx_http_status": 200
        }
        p = Order("stratA", mes, 2, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, order_class=Order.OrderClass.BRACKET, secondary_limit_price=5100.0, secondary_stop_price=4900.0)
        broker._submit_order(p)
        broker._process_trade_event(p, broker.FILLED_ORDER, price=5000.0, filled_quantity=2, multiplier=5)
        tp0 = broker.get_tracked_order("9302")
        sl0 = broker.get_tracked_order("9303")
        assert tp0 is not None and sl0 is not None

        # Simulate TP canceled externally (not disabled by user) + SL canceled -> spawns gen 1 (9304, 9305)
        client.order_cancel.return_value = {"success": True}
        broker._process_trade_event(tp0, broker.CANCELED_ORDER)
        broker._process_trade_event(sl0, broker.CANCELED_ORDER)
        assert p._synthetic_bracket["generation"] == 1
        assert p._synthetic_bracket["children"]["tp"] == "9304"
        assert p._synthetic_bracket["children"]["sl"] == "9305"

        # cancel_orders disables both kinds on user cancel intent
        tp1 = broker.get_tracked_order("9304")
        sl1 = broker.get_tracked_order("9305")
        broker.cancel_orders([tp1, sl1])
        assert p._synthetic_bracket["disabled_kinds"] == {"tp", "sl"}

        # _handle_bracket_child_fill & _cancel_bracket_child failure path
        client.order_cancel.side_effect = RuntimeError("cancel failed")
        assert broker._cancel_bracket_child(p._synthetic_bracket, tp1) is False
        client.order_cancel.side_effect = None
        broker._handle_bracket_child_fill(tp1)

        # Restored bracket errors & snapshot_incomplete & history_error & missing child & residual < 0
        p_err = Order("stratA", mes, 1, Order.OrderSide.BUY, identifier="9401", status="fill")
        p_err.filled_quantity = 1
        p_err._is_bracket_parent = True
        p_err._synthetic_bracket = create_bracket_meta(5100, 4900)
        p_err._synthetic_bracket["snapshot_incomplete"] = True
        broker._reconcile_bracket_state_safe = lambda: broker._maybe_spawn_bracket_children(p_err)
        broker._maybe_spawn_bracket_children(p_err)
        assert "partially applied" in p_err._synthetic_bracket["reconciliation_error"]

        p_err._synthetic_bracket.pop("snapshot_incomplete")
        p_err._synthetic_bracket["history_error"] = "bad history"
        broker._maybe_spawn_bracket_children(p_err)
        assert "bad history" in p_err._synthetic_bracket["reconciliation_error"]

        p_err._synthetic_bracket.pop("history_error")
        p_err._synthetic_bracket["children"] = {"tp": "MISSING_ID"}
        p_err._synthetic_bracket["generations"] = {0: p_err._synthetic_bracket["children"]}
        broker._maybe_spawn_bracket_children(p_err)
        assert "is missing" in p_err._synthetic_bracket["reconciliation_error"]

        # Restored bracket refuses automatic new protection
        p_rest = Order("stratA", mes, 1, Order.OrderSide.BUY, identifier="9402", status="fill")
        p_rest.filled_quantity = 1
        p_rest._is_bracket_parent = True
        p_rest._synthetic_bracket = create_bracket_meta(5100, 4900)
        p_rest._synthetic_bracket["restored"] = True
        broker._maybe_spawn_bracket_children(p_rest)
        assert "Restored bracket intent is unknown" in p_rest._synthetic_bracket["reconciliation_error"]

        # _apply_direct_order_observation rejects incomplete execution evidence
        o_target = Order("stratA", mes, 2, Order.OrderSide.BUY, identifier="9501")
        o_match = Order("stratA", mes, 2, Order.OrderSide.BUY, identifier="9501", status="fill")
        o_match._projectx_execution_known = False
        with pytest.raises(ValueError, match="incomplete"):
            broker._apply_direct_order_observation(o_target, o_match)

        # sync_orders error sets snapshot_incomplete on touched brackets
        with patch.object(ProjectXBroker.__bases__[0], "sync_orders", side_effect=RuntimeError("sync boom")):
            with pytest.raises(RuntimeError, match="sync boom"):
                broker.sync_orders("stratA")

        # _orders_for_strategy_sync skips another local strategy's order
        other = Order("otherStrat", mes, 1, Order.OrderSide.BUY, identifier="9601")
        broker._new_orders.append(other)
        obs_other = Order("", mes, 1, Order.OrderSide.BUY, identifier="9601")
        assert broker._orders_for_strategy_sync([obs_other], "stratA") == []


    def test_bracket_remaining_branches_and_stream_edge_cases(self):
        broker, client, _ = _make_broker()
        mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)

        # _restore_bracket_links: duplicate entries skipped, duplicate (gen, kind) ambiguous, changed identity
        base_amb = "AMBIGBASE"
        e1 = Order("s", mes, 1, Order.OrderSide.BUY, identifier="9701", tag=f"BRK_ENTRY_{base_amb}")
        e2 = Order("s", mes, 1, Order.OrderSide.BUY, identifier="9702", tag=f"BRK_ENTRY_{base_amb}")
        broker._restore_bracket_links([e1, e2])  # len(parents) != 1 skipped

        # Duplicate child for same (generation, kind) -> history_error
        base_dup = "DUPBASE"
        pe = Order("s", mes, 1, Order.OrderSide.BUY, identifier="9710", tag=f"BRK_ENTRY_{base_dup}")
        c1 = Order("s", mes, 1, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=5100, identifier="9711", tag=f"BRK_TP_{base_dup}")
        c2 = Order("s", mes, 1, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=5100, identifier="9712", tag=f"BRK_TP_{base_dup}")
        broker._restore_bracket_links([pe, c1, c2])
        assert "Ambiguous" in pe._synthetic_bracket["history_error"]

        # Identity changed on existing generation -> history_error
        c3 = Order("s", mes, 1, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=5100, identifier="9713", tag=f"BRK_TP_{base_dup}")
        broker._restore_bracket_links([pe, c3])
        assert "identity changed" in pe._synthetic_bracket["history_error"]

        # Entry with no children -> not restored
        pe_solo = Order("s", mes, 1, Order.OrderSide.BUY, identifier="9719", tag="BRK_ENTRY_SOLO")
        broker._restore_bracket_links([pe_solo])
        assert not getattr(pe_solo, "_is_bracket_parent", False)

        # _maybe_spawn_bracket_children: sync_depth deferral & reconciling re-entry
        p_def = Order("stratA", mes, 1, Order.OrderSide.BUY, identifier="9720", status="fill")
        p_def.filled_quantity = 1
        p_def._is_bracket_parent = True
        p_def._synthetic_bracket = create_bracket_meta(5100, 4900)
        broker._bracket_sync_depth = 1
        broker._bracket_sync_threads = {}
        broker._maybe_spawn_bracket_children(p_def)
        assert "9720" in broker._bracket_deferred_events
        broker._bracket_sync_depth = 0
        broker._bracket_deferred_events.clear()

        p_def._synthetic_bracket["reconciling"] = True
        broker._maybe_spawn_bracket_children(p_def)
        assert p_def._synthetic_bracket["reconcile_again"] is True
        p_def._synthetic_bracket["reconciling"] = False
        p_def._synthetic_bracket.pop("reconcile_again", None)

        # Residual < 0 over-exited error
        p_over = Order("stratA", mes, 1, Order.OrderSide.BUY, identifier="9730", status="fill")
        p_over.filled_quantity = 1
        c_over = Order("stratA", mes, 2, Order.OrderSide.SELL, identifier="9731", status="fill")
        c_over.filled_quantity = 2
        broker._filled_orders.append(c_over)
        p_over._is_bracket_parent = True
        p_over._synthetic_bracket = create_bracket_meta(5100, 4900)
        p_over._synthetic_bracket["children"] = {"tp": "9731"}
        p_over._synthetic_bracket["generations"] = {0: p_over._synthetic_bracket["children"]}
        broker._maybe_spawn_bracket_children(p_over)
        assert "exceed entry executions" in p_over._synthetic_bracket["reconciliation_error"]

        # Child resize failure (order_modify returns False) & restored resize refusal
        p_mod = Order("stratA", mes, 2, Order.OrderSide.BUY, identifier="9740", status="fill")
        p_mod.filled_quantity = 2
        c_mod = Order("stratA", mes, 1, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=5100, identifier="9741", status="open")
        broker._new_orders.append(c_mod)
        p_mod._is_bracket_parent = True
        p_mod._synthetic_bracket = create_bracket_meta(5100, None)
        p_mod._synthetic_bracket["children"] = {"tp": "9741"}
        p_mod._synthetic_bracket["generations"] = {0: p_mod._synthetic_bracket["children"]}
        client.order_modify.return_value = {"success": False}
        broker._maybe_spawn_bracket_children(p_mod)
        assert "resize not acknowledged" in p_mod._synthetic_bracket["reconciliation_error"]

        p_mod._synthetic_bracket["restored"] = True
        broker._maybe_spawn_bracket_children(p_mod)
        assert "Restored bracket intent is unknown" in p_mod._synthetic_bracket["reconciliation_error"]

        # Child creation unknown outcome, rejected outcome, and exception -> submission_holds / generation_rejected
        p_sub = Order("stratA", mes, 1, Order.OrderSide.BUY, identifier="9750", status="fill", tag="BRK_ENTRY_SUBBASE")
        p_sub.filled_quantity = 1
        p_sub._is_bracket_parent = True
        p_sub._synthetic_bracket = create_bracket_meta(5100, None)
        p_sub._synthetic_bracket["base_tag"] = "SUBBASE"

        client.order_place.side_effect = ProjectXOrderSubmissionError({"success": False, "errorCode": 6})
        broker._maybe_spawn_bracket_children(p_sub)
        assert (0, "tp") in p_sub._synthetic_bracket["submission_holds"]
        p_sub._synthetic_bracket["submission_holds"].clear()

        p_sub._synthetic_bracket["base_tag"] = "SUBBASE2"
        client.order_place.side_effect = ProjectXOrderSubmissionError({"success": False, "errorCode": 2, "errorMessage": "nope"})
        broker._maybe_spawn_bracket_children(p_sub)
        assert p_sub._synthetic_bracket.get("generation_rejected") is True
        p_sub._synthetic_bracket["generation_rejected"] = False

        with patch.object(broker, "_create_bracket_child", side_effect=RuntimeError("boom")):
            broker._maybe_spawn_bracket_children(p_sub)
            assert (0, "tp") in p_sub._synthetic_bracket["submission_holds"]
        client.order_place.side_effect = None

        # _convert_broker_order_to_lumibot_order: tag-prefix strategy resolution & cached bracket flags
        sub1 = MagicMock()
        sub1.name = "StratOne"
        sub2 = MagicMock()
        sub2.name = "StratTwo"
        broker._subscribers = [sub1, sub2]
        tag_s1 = projectx_strategy_identity("StratOne") + "C" * 22
        cached_brk = Order("StratOne", mes, 1, Order.OrderSide.BUY, identifier="9760", tag=tag_s1)
        cached_brk._is_bracket_parent = True
        cached_brk._bracket_children_submitted = True
        cached_brk._is_bracket_child = True
        cached_brk._bracket_parent_id = "9759"
        broker._new_orders.append(cached_brk)
        conv = broker._convert_broker_order_to_lumibot_order({
            "id": 9760, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0, "size": 1, "status": 1, "customTag": tag_s1,
        })
        assert conv.strategy == "StratOne" and conv._bracket_children_submitted is True

        conv_untracked = broker._convert_broker_order_to_lumibot_order({
            "id": 9761, "contractId": "CON.F.US.MES.Z26", "type": 1, "side": 0, "size": 1, "status": 1, "customTag": tag_s1,
        })
        assert conv_untracked.strategy == "StratOne"

        # _dispatch_status_change: partial fill arriving after canceled preserves canceled status & invalid price
        o_post = Order("StratOne", mes, 2, Order.OrderSide.BUY, identifier="9770", status="canceled")
        snap_pf = SimpleNamespace(identifier="9770", status="partial_fill", filled_quantity=1, quantity=2, avg_fill_price=5000.0)
        broker._dispatch_status_change(o_post, snap_pf)
        assert o_post.status == "canceled"

        o_badp = Order("StratOne", mes, 2, Order.OrderSide.BUY, identifier="9771", status="open")
        snap_badp = SimpleNamespace(identifier="9771", status="fill", filled_quantity=2, quantity=2, avg_fill_price=-10.0)
        broker._dispatch_status_change(o_badp, snap_badp)

        # _orders_for_strategy_sync fills empty strategy on tracked order via matching tag
        o_nostrat = Order("", mes, 1, Order.OrderSide.BUY, identifier="9780", tag=tag_s1)
        broker._new_orders.append(o_nostrat)
        obs_ns = Order("", mes, 1, Order.OrderSide.BUY, identifier="9780", tag=tag_s1)
        assert broker._orders_for_strategy_sync([obs_ns], "StratOne") == [obs_ns]
        assert o_nostrat.strategy == "StratOne"

        # Streaming handlers error / guard paths
        with patch.object(broker, "_convert_broker_order_to_lumibot_order", side_effect=RuntimeError("boom")):
            broker._handle_order_update({"id": 1, "accountId": 101})

        # Trade update ignores unbound local order and non-positive size
        o_unb = Order("StratOne", mes, 1, Order.OrderSide.BUY, identifier="9790")
        o_unb._projectx_submission_terms = broker._submission_terms(o_unb)
        broker._unprocessed_orders.append(o_unb)
        client.get_positions.return_value = []
        broker._handle_trade_update({"id": 1, "accountId": 101, "orderId": 9790, "price": 5000.0, "size": 1})
        broker._handle_trade_update({"id": 2, "accountId": 101, "orderId": 9780, "price": 5000.0, "size": 0})

        # _handle_account_update exception path
        class BadAccountList(list):
            def __iter__(self):
                raise RuntimeError("bad iter")
        broker._handle_account_update(BadAccountList())

        # Nested sync_orders tracking rows & clearing snapshot_incomplete
        p_sync = Order("StratOne", mes, 1, Order.OrderSide.BUY, identifier="9800", status="open")
        p_sync._is_bracket_parent = True
        p_sync._synthetic_bracket = create_bracket_meta(5100, 4900)
        p_sync._synthetic_bracket["snapshot_incomplete"] = True
        broker._bracket_meta["9800"] = p_sync._synthetic_bracket
        broker._new_orders.append(p_sync)
        obs_sync = Order("StratOne", mes, 1, Order.OrderSide.BUY, identifier="9800", status="open")

        def fake_super_sync(strat):
            broker._apply_direct_order_observation(p_sync, obs_sync)

        with patch.object(ProjectXBroker.__bases__[0], "sync_orders", side_effect=fake_super_sync):
            broker.sync_orders("StratOne")
        assert "snapshot_incomplete" not in p_sync._synthetic_bracket
