"""Targeted offline unit tests closing Schwab broker & request pacer coverage gaps."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import sys
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import lumibot.brokers.schwab as schwab_mod
import lumibot.brokers.schwab_request_pacer as pacer_mod
from lumibot.brokers.broker import LumibotBrokerAPIError
from lumibot.brokers.schwab import (
    Schwab,
    SchwabTokenPersistenceError,
    _apply_external_schwab_token_to_session,
    _get_stream_client_class,
    _install_schwab_unauthorized_refresh,
    _is_external_schwab_token_file_valid,
    _load_dotenv,
    _normalize_schwab_token_expiry_metadata,
    _schwab_error_reason,
    _schwab_token_issued_at_seconds,
    _start_schwab_proactive_token_refresh,
)
from lumibot.brokers.schwab_request_pacer import (
    DATA,
    SchwabRequestPacer,
    _setting,
    attach_pacer,
    pacer_for_client,
)
from lumibot.entities import Asset, Order, Position
from lumibot.trading_builtins import SafeList


@pytest.fixture(autouse=True)
def _block_network(monkeypatch):
    from lumibot.brokers.broker import Broker

    def _reject(*_args, **_kwargs):
        raise AssertionError("Offline Schwab unit tests must not perform network I/O")

    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
    monkeypatch.setattr("httpx.Client.send", _reject)
    monkeypatch.setattr("requests.sessions.Session.send", _reject)
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
    monkeypatch.setenv("LUMIBOT_DISABLE_DOTENV", "1")
    monkeypatch.delenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", raising=False)
    monkeypatch.delenv("SCHWAB_CANCEL_DIAGNOSTICS", raising=False)
    monkeypatch.delenv("SCHWAB_TOKEN", raising=False)
    monkeypatch.delenv("SCHWAB_TOKEN_PATH", raising=False)
    monkeypatch.delenv("SCHWAB_APP_KEY", raising=False)
    monkeypatch.delenv("SCHWAB_APP_SECRET", raising=False)
    monkeypatch.delenv("SCHWAB_BACKEND_CALLBACK_URL", raising=False)
    monkeypatch.delenv("SCHWAB_ACCOUNT_NUMBER", raising=False)


def _resp(status_code=200, json_data=None, text="", headers=None):
    r = SimpleNamespace(
        status_code=status_code,
        text=text,
        headers=headers or {},
    )
    if isinstance(json_data, Exception):
        r.json = MagicMock(side_effect=json_data)
    else:
        r.json = MagicMock(return_value=json_data)
    return r


def _make_bare_schwab(client=None, hash_value="HASH1234567890", account_number="12345678", ready=True, auth_err=False):
    broker = object.__new__(Schwab)
    broker.name = "Schwab"
    broker.IS_BACKTESTING_BROKER = False
    broker._lock = schwab_mod.threading.RLock()
    broker._schwab_order_transition_lock = schwab_mod.threading.RLock()
    broker._schwab_telemetry_salt = b"0123456789abcdef"
    broker._schwab_activity_wakeup = schwab_mod.threading.Event()
    broker._schwab_activity_stop = schwab_mod.threading.Event()
    broker._schwab_observed_fill_quantities = {}
    broker._schwab_terminal_observations = set()
    broker._unprocessed_orders = SafeList(broker._lock)
    broker._placeholder_orders = SafeList(broker._lock)
    broker._new_orders = SafeList(broker._lock)
    broker._canceled_orders = SafeList(broker._lock)
    broker._partially_filled_orders = SafeList(broker._lock)
    broker._filled_orders = SafeList(broker._lock)
    broker._error_orders = SafeList(broker._lock)
    broker._filled_positions = SafeList(broker._lock)
    broker._subscribers = SafeList(broker._lock)
    broker._tracked_orders_cache_key = None
    broker._tracked_orders_cache_value = []
    broker._tracked_orders_filter_cache = {}
    broker._active_tracked_orders_filter_cache = {}
    broker._tracked_positions_cache = {}
    broker._tracked_position_cache = {}
    broker._asset_potential_total_cache = {}
    broker._trade_event_log_enabled = True
    broker._trade_event_log_max_rows = 500
    broker._trade_event_log_rows = []
    broker._trade_event_log_df_cache = None
    broker._trade_event_log_columns = ()
    broker._hold_trade_events = False
    broker._held_trades = []
    broker._strategy_name = "strat"
    broker.quote_assets = set()
    broker.data_source = SimpleNamespace(get_datetime=lambda: dt.datetime(2025, 6, 15, tzinfo=dt.timezone.utc))
    broker.logger = schwab_mod.logger
    broker.client = client
    broker.hash_value = hash_value
    broker.account_number = account_number
    broker._broker_fully_ready = ready
    broker.schwab_authorization_error = auth_err
    broker._connect_stream = False
    broker._is_schwab_data_intended = False
    broker._schwab_pacing_config = {"SCHWAB_REQUESTS_PER_MINUTE": 0}
    broker.stream = None
    broker.stream_client = None
    broker._stop_event = schwab_mod.threading.Event()
    broker._cleanup_config = {"enabled": False, "cleanup_interval_iterations": 100, "retention_policies": {}}
    broker._iteration_counter = 0
    return broker


def _write_valid_token(path: Path, *, access_token="tok-1", refresh_token="ref-1", expires_in=1800, issued_at=None):
    token = {
        "access_token": access_token,
        "token_type": "Bearer",
        "scope": "api",
        "expires_in": expires_in,
        "issued_at": issued_at if issued_at is not None else int(schwab_mod.time.time() * 1000),
    }
    if refresh_token is not None:
        token["refresh_token"] = refresh_token
    payload = {"creation_timestamp": int(schwab_mod.time.time()), "token": token}
    path.write_text(json.dumps(payload), encoding="utf-8")
    return payload


# ---------------------------------------------------------------------------
# 1. schwab_request_pacer.py coverage gaps
# ---------------------------------------------------------------------------


def test_schwab_request_pacer_remaining_gaps(monkeypatch):
    # _setting with non-mapping config (AttributeError) and invalid cast (ValueError)
    monkeypatch.delenv("SCHWAB_REQUESTS_PER_MINUTE", raising=False)
    assert _setting(object(), "SCHWAB_REQUESTS_PER_MINUTE", 100.0, float) == 100.0
    assert _setting({"SCHWAB_REQUESTS_PER_MINUTE": "not-a-float"}, "SCHWAB_REQUESTS_PER_MINUTE", 100.0, float) == 100.0

    # Non-integer float requests_per_minute & order_reserved_per_minute (branch 116->114)
    pacer = SchwabRequestPacer(
        requests_per_minute=10.5,
        order_reserved_per_minute=2.5,
        clock=lambda: 100.0,
        sleep=lambda _s: None,
    )
    assert pacer.requests_per_minute == 10.5
    assert pacer.order_reserved_per_minute == 2.5

    # Listener raising in acquire() is swallowed
    pacer.listeners.append(MagicMock(side_effect=RuntimeError("listener boom")))
    pacer.acquire(DATA)

    # Slotted weakrefable client -> attach_pacer falls back to _FALLBACK, pacer_for_client finds it
    class SlottedWeakrefClient:
        __slots__ = ("__weakref__",)

    c1 = SlottedWeakrefClient()
    assert attach_pacer(c1, pacer) is pacer
    assert pacer_for_client(c1) is pacer

    # Fresh slotted weakrefable client -> pacer_for_client creates and stores in _FALLBACK
    c2 = SlottedWeakrefClient()
    p2 = pacer_for_client(c2, {"SCHWAB_REQUESTS_PER_MINUTE": 0})
    assert isinstance(p2, SchwabRequestPacer)
    assert pacer_for_client(c2) is p2

    # Unweakrefable built-in object() -> _FALLBACK.get and _FALLBACK[client]= both catch TypeError
    c_unweak = object()
    p_unweak = pacer_for_client(c_unweak, {"SCHWAB_REQUESTS_PER_MINUTE": 0})
    assert isinstance(p_unweak, SchwabRequestPacer)

    # Double-checked locking hit inside _FALLBACK_LOCK (line 267)
    class RaceClient:
        def __init__(self, target):
            self._reads = 0
            self._target = target

        def __getattr__(self, name):
            if name == pacer_mod._ATTR:
                self._reads += 1
                return None if self._reads == 1 else self._target
            raise AttributeError(name)

    rc = RaceClient(pacer)
    assert pacer_for_client(rc) is pacer


# ---------------------------------------------------------------------------
# 2. Schwab module-level helpers, proactive refresh, 401 refresh, redaction
# ---------------------------------------------------------------------------


def test_module_helpers_dotenv_stream_class_error_reason_and_token_utils(monkeypatch, tmp_path):
    # _load_dotenv when LUMIBOT_DISABLE_DOTENV is off
    import dotenv

    called = []
    monkeypatch.setenv("LUMIBOT_DISABLE_DOTENV", "false")
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: called.append(True) or True)
    assert _load_dotenv() is True
    assert called == [True]

    # _get_stream_client_class lazy load
    monkeypatch.setattr(schwab_mod, "StreamClient", None)
    cls = _get_stream_client_class()
    assert cls is not None

    # _schwab_error_reason with non-dict
    assert _schwab_error_reason("plain-text") == ""
    assert "detail1" in _schwab_error_reason({"message": "msg", "errors": [{"detail": "detail1"}, "raw2"]})

    # _is_external_schwab_token_file_valid: missing, non-dict token, corrupt JSON
    assert _is_external_schwab_token_file_valid(tmp_path / "missing.json") is False
    bad_tok = tmp_path / "bad_tok.json"
    bad_tok.write_text(json.dumps("not-a-dict"), encoding="utf-8")
    assert _is_external_schwab_token_file_valid(bad_tok) is False
    corrupt = tmp_path / "corrupt.json"
    corrupt.write_text("{broken json", encoding="utf-8")
    assert _is_external_schwab_token_file_valid(corrupt) is False

    # _schwab_token_issued_at_seconds & _normalize_schwab_token_expiry_metadata
    assert _schwab_token_issued_at_seconds(None) is None
    assert _schwab_token_issued_at_seconds("bad") is None
    assert _schwab_token_issued_at_seconds(1_700_000_000_000) == 1_700_000_000.0
    _normalize_schwab_token_expiry_metadata("not-a-dict")  # type: ignore[arg-type]
    t = {"issued_at": 1_700_000_000, "expires_in": "bad"}
    _normalize_schwab_token_expiry_metadata(t)
    assert "expires_at" not in t

    # _apply_external_schwab_token_to_session: non-dict, empty token, exploding _client setters
    sess = SimpleNamespace(token={}, _client=None)
    _apply_external_schwab_token_to_session(sess, "not-a-dict")  # type: ignore[arg-type]

    class ExplodingClient:
        @property
        def access_token(self):
            return None

        @access_token.setter
        def access_token(self, _v):
            raise RuntimeError("no access_token")

        @property
        def token_type(self):
            return None

        @token_type.setter
        def token_type(self, _v):
            raise RuntimeError("no token_type")

        @property
        def scope(self):
            return None

        @scope.setter
        def scope(self, _v):
            raise RuntimeError("no scope")

        @property
        def expires_at(self):
            return None

        @expires_at.setter
        def expires_at(self, _v):
            raise ValueError("no expires_at")

    sess2 = SimpleNamespace(token={}, _client=ExplodingClient())
    _apply_external_schwab_token_to_session(sess2, {})  # skips all 4 ifs
    _apply_external_schwab_token_to_session(
        sess2, {"access_token": "a", "token_type": "Bearer", "scope": "api", "expires_at": "bad"}
    )

    # Masking, rate limit without Retry-After, snapshot seconds invalid env, share budget, pace with None client, redaction
    assert Schwab._mask_account_number(None) == "<missing>"
    assert Schwab._mask_hash_value(None) == "<missing>"

    b = _make_bare_schwab(client=None)
    b._schwab_pace("order")  # client is None early return
    b._record_schwab_rate_limit(_resp(429, headers={}), "order_history")
    assert b._schwab_rate_limit_remaining("order_history") > 0

    monkeypatch.setenv("SCHWAB_ACCOUNT_SNAPSHOT_SECONDS", "not-a-float")
    assert b._account_snapshot_seconds() == 1.0

    # _share_request_budget_with_data_source with separate clients
    c_broker = SimpleNamespace()
    c_data = SimpleNamespace()
    b.client = c_broker
    b.data_source = SimpleNamespace(client=c_data)
    b._share_request_budget_with_data_source()
    assert pacer_for_client(c_data) is pacer_for_client(c_broker)

    # _redact_schwab_payload
    redacted = Schwab._redact_schwab_payload(
        {"accountNumber": "12345678", "hashValue": "ABCDEFGHIJKLMN", "nested": [{"account_hash": "short", "ok": 42}]}
    )
    assert redacted["accountNumber"] == "****5678"
    assert redacted["hashValue"] == "ABCDEF...KLMN"
    assert redacted["nested"][0]["account_hash"] == "<set>"
    assert redacted["nested"][0]["ok"] == 42


def test_proactive_and_unauthorized_token_refresh_edge_cases(monkeypatch):
    # Drive proactive refresher synchronously without background threads
    ran_targets = []

    class InlineThread:
        def __init__(self, target, name=None, daemon=None):
            self._target = target

        def start(self):
            ran_targets.append(self._target)

    monkeypatch.setattr(schwab_mod, "Thread", InlineThread)

    class OneShotEvent:
        def __init__(self):
            self._set = False
            self.waits = []

        def is_set(self):
            return self._set

        def set(self):
            self._set = True

        def wait(self, timeout=None):
            self.waits.append(timeout)
            self._set = True
            return True

    # 1) Invalid expires_at + missing refresh_token -> warning + retry wait
    ev1 = OneShotEvent()
    monkeypatch.setattr(schwab_mod.threading, "Event", lambda: ev1)
    sess = SimpleNamespace(auto_refresh_url="https://example.test/token", refresh_token=MagicMock(return_value={}))
    _start_schwab_proactive_token_refresh(sess, {"expires_at": "bad"}, {}, lambda _t: None)
    ran_targets.pop()()
    assert len(ev1.waits) == 1

    # 2) Refresh response missing access_token -> raises inside _refresh_once
    ev2 = OneShotEvent()
    monkeypatch.setattr(schwab_mod.threading, "Event", lambda: ev2)
    _start_schwab_proactive_token_refresh(sess, {"expires_at": 0, "refresh_token": "r1"}, {}, lambda _t: None)
    ran_targets.pop()()
    assert len(ev2.waits) == 1

    # 3) Future expiry -> waits for remaining - margin capped by poll seconds (lines 196-197)
    ev3 = OneShotEvent()
    monkeypatch.setattr(schwab_mod.threading, "Event", lambda: ev3)
    _start_schwab_proactive_token_refresh(
        sess, {"expires_at": schwab_mod.time.time() + 10000, "refresh_token": "r1"}, {}, lambda _t: None
    )
    ran_targets.pop()()
    assert ev3.waits == [schwab_mod._SCHWAB_PROACTIVE_REFRESH_POLL_SECONDS]

    # _install_schwab_unauthorized_refresh edge cases
    # a) non-callable request returns early
    _install_schwab_unauthorized_refresh(SimpleNamespace(), {}, {}, lambda _t: None)

    # b) Token already rotated by another thread during in-flight 401 -> retries once (line 232)
    tok = {"access_token": "old", "refresh_token": "ref"}
    calls = []

    def _req_rotated(*a, **kw):
        calls.append(tok["access_token"])
        if len(calls) == 1:
            tok["access_token"] = "rotated-by-other"
            return _resp(401)
        return _resp(200)

    s_rot = SimpleNamespace(request=_req_rotated, auto_refresh_url="https://x", refresh_token=MagicMock())
    _install_schwab_unauthorized_refresh(s_rot, tok, {}, lambda _t: None)
    assert s_rot.request("GET", "/").status_code == 200
    assert s_rot.refresh_token.call_count == 0

    # c) Missing refresh_token -> returns 401 without retry (lines 235, 258)
    s_noref = SimpleNamespace(request=lambda *a, **kw: _resp(401), auto_refresh_url="https://x", refresh_token=MagicMock())
    _install_schwab_unauthorized_refresh(s_noref, {"access_token": "a"}, {}, lambda _t: None)
    assert s_noref.request("GET", "/").status_code == 401

    # d) Refresh response missing access_token -> returns 401 (line 243)
    s_badref = SimpleNamespace(
        request=lambda *a, **kw: _resp(401),
        auto_refresh_url="https://x",
        refresh_token=MagicMock(return_value={"token_type": "Bearer"}),
    )
    _install_schwab_unauthorized_refresh(s_badref, {"access_token": "a", "refresh_token": "r"}, {}, lambda _t: None)
    assert s_badref.request("GET", "/").status_code == 401


# ---------------------------------------------------------------------------
# 3. Schwab.__init__ paths (data sources, validation, OAuth, external reload, discovery)
# ---------------------------------------------------------------------------


def test_schwab_init_validation_and_token_flows(monkeypatch, tmp_path):
    from lumibot.data_sources import SchwabData

    # Fake data source (non-SchwabData)
    class OtherDS:
        def get_datetime(self):
            return dt.datetime(2025, 6, 15, tzinfo=dt.timezone.utc)

    # Missing account number
    with pytest.raises(ValueError, match="SCHWAB_ACCOUNT_NUMBER"):
        Schwab(config={}, data_source=OtherDS(), connect_stream=False)

    # Missing app key (when default cleared)
    monkeypatch.setattr(schwab_mod, "LUMI_DEFAULT_APP_KEY", "")
    with pytest.raises(ValueError, match="SCHWAB_APP_KEY"):
        Schwab(config={"SCHWAB_ACCOUNT_NUMBER": "12345678"}, data_source=OtherDS(), connect_stream=False)
    monkeypatch.setattr(schwab_mod, "LUMI_DEFAULT_APP_KEY", "test-app-key")

    # Missing callback URL (when default cleared)
    monkeypatch.setattr(schwab_mod, "LUMI_DEFAULT_CALLBACK", "")
    with pytest.raises(ValueError, match="SCHWAB_BACKEND_CALLBACK_URL"):
        Schwab(config={"SCHWAB_ACCOUNT_NUMBER": "12345678"}, data_source=OtherDS(), connect_stream=False)
    monkeypatch.setattr(schwab_mod, "LUMI_DEFAULT_CALLBACK", "https://example.test/cb")

    # Default token_path in cwd + mkdir error + user auth flow failing
    monkeypatch.chdir(tmp_path)
    fake_helper = SimpleNamespace(
        _save_payload_str_to_token_file=MagicMock(),
        _is_token_valid_for_schwab_py=MagicMock(return_value=False),
        _ensure_token_metadata=MagicMock(),
        _initiate_schwab_auth_and_get_token_payload=MagicMock(return_value=False),
        _write_token_file=MagicMock(),
    )
    monkeypatch.setattr(schwab_mod, "_schwab_helper", lambda: fake_helper)
    orig_mkdir = Path.mkdir

    def _fail_mkdir(self, *a, **kw):
        if self == tmp_path / "cant_mk":
            raise PermissionError("no perms")
        return orig_mkdir(self, *a, **kw)

    monkeypatch.setattr(Path, "mkdir", _fail_mkdir)
    with pytest.raises(ConnectionError, match="token acquisition failed"):
        Schwab(
            config={"SCHWAB_ACCOUNT_NUMBER": "12345678"},
            data_source=SchwabData(auto_create_client=False),
            connect_stream=False,
        )

    # SCHWAB_TOKEN env var: fails validation, fails metadata validation, and raises exception
    tok_path = tmp_path / "cant_mk" / "tok.json"
    # auth succeeds but fails initial validation -> ConnectionError
    fake_helper._initiate_schwab_auth_and_get_token_payload.return_value = True
    fake_helper._is_token_valid_for_schwab_py.side_effect = [False, False]
    with pytest.raises(ConnectionError, match="missing or invalid even after successful authorization"):
        Schwab(
            config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN": "raw-tok", "SCHWAB_TOKEN_PATH": str(tok_path)},
            data_source=OtherDS(),
            connect_stream=False,
        )

    # SCHWAB_TOKEN passes 1st check, fails metadata check; auth passes 1st check, fails metadata check -> critical error
    fake_helper._is_token_valid_for_schwab_py.side_effect = [True, False, True, False]
    with pytest.raises(ConnectionError, match="Critical error"):
        Schwab(
            config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN": "raw-tok", "SCHWAB_TOKEN_PATH": str(tmp_path / "t2.json")},
            data_source=OtherDS(),
            connect_stream=False,
        )

    # SCHWAB_TOKEN raises inside _save_payload_str_to_token_file; existing token file invalid -> ConnectionError
    bad_existing = tmp_path / "existing.json"
    bad_existing.write_text("{}", encoding="utf-8")
    fake_helper._save_payload_str_to_token_file.side_effect = RuntimeError("bad env token")
    fake_helper._is_token_valid_for_schwab_py.side_effect = None
    fake_helper._is_token_valid_for_schwab_py.return_value = False
    with pytest.raises(ConnectionError, match="Unable to validate or persist saved Schwab token"):
        Schwab(
            config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN": "raw", "SCHWAB_TOKEN_PATH": str(bad_existing)},
            data_source=OtherDS(),
            connect_stream=False,
        )

    # Valid SCHWAB_TOKEN + auth flow success path (without existing file)
    valid_path = tmp_path / "valid_auth.json"
    _write_valid_token(valid_path)
    fake_helper._save_payload_str_to_token_file.side_effect = None
    fake_helper._is_token_valid_for_schwab_py.return_value = True
    fake_client_inst = SimpleNamespace(
        get_account_numbers=MagicMock(return_value=_resp(200, [{"accountNumber": "12345678", "hashValue": "HASH1234567890"}]))
    )
    monkeypatch.setattr(schwab_mod, "_get_client_class", lambda: (lambda **kw: fake_client_inst))
    # Prevent background thread creation
    monkeypatch.setattr(schwab_mod, "_start_schwab_proactive_token_refresh", MagicMock(side_effect=RuntimeError("no bg")))

    b_ok = Schwab(
        config={
            "SCHWAB_ACCOUNT_NUMBER": "5678",  # suffix match!
            "SCHWAB_TOKEN": "raw-ok",
            "SCHWAB_TOKEN_PATH": str(valid_path),
            "SCHWAB_APP_SECRET": "sec",
        },
        data_source=OtherDS(),
        connect_stream=False,
    )
    assert b_ok.account_number == "12345678"
    assert b_ok._broker_fully_ready is True
    b_ok.cleanup_streams()


def test_schwab_init_session_callbacks_external_reload_and_account_discovery(monkeypatch, tmp_path):
    class OtherDS:
        def get_datetime(self):
            return dt.datetime(2025, 6, 15, tzinfo=dt.timezone.utc)

    tok_path = tmp_path / "tok.json"
    _write_valid_token(tok_path, access_token="a1", refresh_token="r1")

    fake_helper = SimpleNamespace(
        _is_token_valid_for_schwab_py=MagicMock(return_value=True),
        _ensure_token_metadata=MagicMock(),
        _write_token_file=MagicMock(side_effect=lambda p, data: Path(p).write_text(json.dumps(data), encoding="utf-8")),
    )
    monkeypatch.setattr(schwab_mod, "_schwab_helper", lambda: fake_helper)

    captured = {}

    class FakeClient:
        def __init__(self, api_key, session, token_metadata):
            captured["session"] = session
            captured["token_metadata"] = token_metadata
            self._resp = captured.get("acct_resp", _resp(200, [{"accountNumber": "12345678", "hashValue": "HASH1234567890"}]))

        def get_account_numbers(self):
            if isinstance(self._resp, Exception):
                raise self._resp
            return self._resp

    monkeypatch.setattr(schwab_mod, "_get_client_class", lambda: FakeClient)
    monkeypatch.setattr(schwab_mod, "_start_schwab_proactive_token_refresh", lambda *a, **kw: schwab_mod.threading.Event())

    # 1) Normal mode with SCHWAB_APP_SECRET -> exercise _update_token and _refresh_token_hook
    b = Schwab(
        config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN_PATH": str(tok_path), "SCHWAB_APP_SECRET": "mysec"},
        data_source=OtherDS(),
        connect_stream=False,
    )
    updater = captured["token_metadata"].unwrapped_token_write_func
    # Non-dict -> SchwabTokenPersistenceError
    with pytest.raises(SchwabTokenPersistenceError):
        updater("not-a-dict")
    # Update without refresh_token preserves previous refresh_token
    updater({"access_token": "a2"})
    assert captured["token_metadata"].token["refresh_token"] == "r1"
    # Invoke registered refresh_token_request compliance hook
    hooks = captured["session"].compliance_hook["refresh_token_request"]
    url, headers, body = next(iter(hooks))("https://api.schwabapi.com/v1/oauth/token", {}, "x=1")
    assert headers["Authorization"].startswith("Basic ")
    b.cleanup_streams()

    # 2) External refresh mode: TokenExpiredError reload + 401 changed reload + reload failure + signature error
    class TokenExpiredError(Exception):
        pass

    tok_ext = tmp_path / "ext_tok.json"
    _write_valid_token(tok_ext, access_token="ext-1", refresh_token="should-strip")
    orig_oas_cls = __import__("requests_oauthlib", fromlist=["OAuth2Session"]).OAuth2Session
    req_responses = [TokenExpiredError("expired"), _resp(200), _resp(401), _resp(200)]

    class FakeOAS(orig_oas_cls):
        def request(self, *args, **kwargs):
            nxt = req_responses.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt

    monkeypatch.setattr("requests_oauthlib.OAuth2Session", FakeOAS)
    b_ext = Schwab(
        config={
            "SCHWAB_ACCOUNT_NUMBER": "12345678",
            "SCHWAB_TOKEN_PATH": str(tok_ext),
            "LUMIBOT_OAUTH_REFRESH_MODE": "external",
        },
        data_source=OtherDS(),
        connect_stream=False,
    )
    sess_ext = captured["session"]
    # First call hits TokenExpiredError -> reloads forced -> retries and gets 200
    assert sess_ext.request("GET", "https://api.schwabapi.com/test").status_code == 200
    # Change token file on disk so _reload_if_token_file_changed sees new signature during 401
    _write_valid_token(tok_ext, access_token="ext-2-longer-payload", refresh_token=None)
    # Wait: first check before request reloads, then 401 hits force=True reload!
    assert sess_ext.request("GET", "https://api.schwabapi.com/test").status_code == 200

    # Corrupt file triggers _load_token_file_for_session error path inside _reload_external_token_file
    tok_ext.write_text(json.dumps({"token": {}}), encoding="utf-8")
    req_responses.append(_resp(401))
    assert sess_ext.request("GET", "https://api.schwabapi.com/test").status_code == 401

    # Remove file triggers _token_file_signature error path
    tok_ext.unlink()
    req_responses.append(_resp(200))
    assert sess_ext.request("GET", "https://api.schwabapi.com/test").status_code == 200
    b_ext.cleanup_streams()

    # 3) Forced broker token refresh error branches (missing refresh_token, missing secret, refresh error, bad payload)
    monkeypatch.setenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", "true")
    tok_noref = tmp_path / "noref.json"
    _write_valid_token(tok_noref, access_token="a1", refresh_token=None)
    with pytest.raises(ConnectionError, match="Failed to initialize Schwab client"):
        Schwab(config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN_PATH": str(tok_noref)}, data_source=OtherDS(), connect_stream=False)

    # Has refresh_token, missing SCHWAB_APP_SECRET
    with pytest.raises(ConnectionError, match="Failed to initialize Schwab client"):
        Schwab(config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN_PATH": str(tok_path)}, data_source=OtherDS(), connect_stream=False)

    # Has secret, refresh_token raises
    class FailingRefreshOAS(orig_oas_cls):
        def refresh_token(self, *a, **kw):
            raise RuntimeError("oauth down")

    monkeypatch.setattr("requests_oauthlib.OAuth2Session", FailingRefreshOAS)
    with pytest.raises(ConnectionError, match="Failed to initialize Schwab client"):
        Schwab(
            config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN_PATH": str(tok_path), "SCHWAB_APP_SECRET": "sec"},
            data_source=OtherDS(),
            connect_stream=False,
        )

    # Has secret, refresh_token returns dict without access_token
    class EmptyRefreshOAS(orig_oas_cls):
        def refresh_token(self, *a, **kw):
            return {"token_type": "Bearer"}

    monkeypatch.setattr("requests_oauthlib.OAuth2Session", EmptyRefreshOAS)
    with pytest.raises(ConnectionError, match="Failed to initialize Schwab client"):
        Schwab(
            config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN_PATH": str(tok_path), "SCHWAB_APP_SECRET": "sec"},
            data_source=OtherDS(),
            connect_stream=False,
        )

    # Missing token key in JSON
    monkeypatch.delenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", raising=False)
    monkeypatch.setattr("requests_oauthlib.OAuth2Session", orig_oas_cls)
    bad_wrap = tmp_path / "bad_wrap.json"
    bad_wrap.write_text(json.dumps({"token": {}}), encoding="utf-8")
    with pytest.raises(ConnectionError, match="Failed to initialize Schwab client"):
        Schwab(config={"SCHWAB_ACCOUNT_NUMBER": "12345678", "SCHWAB_TOKEN_PATH": str(bad_wrap)}, data_source=OtherDS(), connect_stream=False)

    # 4) Account discovery error branches: non-list JSON, ambiguous suffix, unmatched, HTTP 500, exception
    for acct_num, acct_resp in [
        ("12345678", _resp(200, {"not": "a list"})),
        ("5678", _resp(200, [{"accountNumber": "11115678", "hashValue": "H1"}, {"accountNumber": "22225678", "hashValue": "H2"}])),
        ("99999999", _resp(200, [{"accountNumber": "11115678", "hashValue": "H1"}])),
        ("12345678", _resp(500, None)),
        ("12345678", RuntimeError("network fail")),
    ]:
        captured["acct_resp"] = acct_resp
        b_fail = Schwab(
            config={"SCHWAB_ACCOUNT_NUMBER": acct_num, "SCHWAB_TOKEN_PATH": str(tok_path)},
            data_source=OtherDS(),
            connect_stream=False,
        )
        assert b_fail.schwab_authorization_error is True
        b_fail.cleanup_streams()


# ---------------------------------------------------------------------------
# 4. Cash events, balances, positions, broker order pulls
# ---------------------------------------------------------------------------


def test_cash_events_and_unresolved_summary_gaps():
    # _normalize_transaction_to_cash_event validation gaps
    with pytest.raises(ValueError, match="category"):
        Schwab._normalize_transaction_to_cash_event({"type": 123})

    base_tx = {
        "type": "ACH_RECEIPT",
        "status": "VALID",
        "activityId": "1",
        "netAmount": 50.0,
        "time": "2025-06-15T12:00:00",  # missing timezone
        "transferItems": [{"instrument": {"assetType": "CURRENCY", "symbol": "CURRENCY_USD"}}],
    }
    with pytest.raises(ValueError, match="invalid amount or timestamp"):
        Schwab._normalize_transaction_to_cash_event(base_tx)

    bad_item_tx = dict(base_tx, time="2025-06-15T12:00:00+0000", transferItems=["not-a-dict"])
    with pytest.raises(ValueError, match="Invalid Schwab transfer item"):
        Schwab._normalize_transaction_to_cash_event(bad_item_tx)

    # _summarize_unresolved_transaction gaps
    assert Schwab._summarize_unresolved_transaction("raw") == "non_dict(str)"
    sig = Schwab._summarize_unresolved_transaction(
        {
            "type": "JOURNAL",
            "transferItems": [
                "bad",
                {"instrument": "bad"},
                {"instrument": {"assetType": "EQUITY"}},
                {"instrument": {"assetType": "EQUITY"}},
            ],
        }
    )
    assert "assets=EQUITY" in sig and "desc='<none>'" in sig

    # get_cash_event_sync invalid limit
    b = _make_bare_schwab(client=None, hash_value=None)
    with pytest.raises(ValueError, match="positive integer"):
        b.get_cash_event_sync(limit=0)

    # _read_cash_events validation gaps
    with pytest.raises(ConnectionError, match="unavailable"):
        b._read_cash_events()

    b.client = SimpleNamespace(get_transactions=MagicMock(return_value=_resp(200, [])))
    b.hash_value = "HASH1234567890"
    with pytest.raises(ValueError, match="explicit timezone"):
        b._read_cash_events(since=dt.datetime(2025, 6, 1))
    with pytest.raises(ValueError, match="after the request end"):
        b._read_cash_events(
            since=dt.datetime(2025, 6, 20, tzinfo=dt.timezone.utc),
            end=dt.datetime(2025, 6, 10, tzinfo=dt.timezone.utc),
        )
    # start == end exercises `if not windows: windows = [(start, end)]` (line 1391)
    same = dt.datetime(2025, 6, 10, tzinfo=dt.timezone.utc)
    assert b._read_cash_events(since=same, end=same) == ([], False)

    # Saturated 3000-row response exhausting requests_remaining (line 1409)
    def _saturated_until_small(_hash, start_date, end_date, **_kw):
        if (end_date - start_date).total_seconds() > 86400:
            return _resp(200, [{}] * 3000)
        return _resp(200, [])

    b.client.get_transactions = MagicMock(side_effect=_saturated_until_small)
    with pytest.raises(ValueError, match="could not be completely drained"):
        b._read_cash_events(
            since=dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc),
            end=dt.datetime(2025, 6, 1, tzinfo=dt.timezone.utc),
        )


def test_balances_assets_positions_and_broker_order_pulls():
    fake_account_fields = SimpleNamespace(Account=SimpleNamespace(Fields=SimpleNamespace(POSITIONS="positions")))
    b = _make_bare_schwab(client=fake_account_fields, ready=False)

    # Not ready -> None / []
    assert b._get_balances_at_broker(Asset("USD", asset_type="forex"), "s") is None
    assert b._pull_positions("s") == []
    assert b._pull_broker_all_orders() == []

    # Auth error -> None / []
    b._broker_fully_ready = True
    b.schwab_authorization_error = True
    assert b._get_balances_at_broker(Asset("USD", asset_type="forex"), "s") is None
    assert b._pull_positions("s") == []
    assert b._pull_position("s", Asset("AAPL")) is None
    assert b._pull_broker_all_orders() == []
    assert b._pull_broker_order("123") is None

    # Missing client/hash -> None / []
    b.schwab_authorization_error = False
    b.hash_value = None
    assert b._get_balances_at_broker(Asset("USD", asset_type="forex"), "s") is None
    assert b._pull_positions("s") == []
    assert b._pull_broker_all_orders() == []
    assert b._pull_broker_order("123") is None

    # Balances: CASH account & missing required fields -> None
    b.hash_value = "HASH1234567890"
    fake_account_fields.get_account = MagicMock(
        return_value=_resp(
            200,
            {"securitiesAccount": {"type": "CASH", "currentBalances": {"cashBalance": 500.0, "accountValue": 1200.0}}},
        )
    )
    assert b._get_balances_at_broker(Asset("USD", asset_type="forex"), "s") == (500.0, 700.0, 1200.0)

    b._drop_account_snapshot()
    fake_account_fields.get_account = MagicMock(
        return_value=_resp(200, {"securitiesAccount": {"type": "CASH", "currentBalances": {"cashBalance": None}}})
    )
    assert b._get_balances_at_broker(Asset("USD", asset_type="forex"), "s") is None
    assert Schwab._get_required_balance_float({"cashBalance": None}, "cashBalance") is None

    # _asset_from_schwab_instrument: missing symbol -> None; ETF/COLLECTIVE_INVESTMENT -> STOCK
    assert b._asset_from_schwab_instrument({}, "EQUITY", {}, context="test") is None
    etf = b._asset_from_schwab_instrument({"symbol": "SPY"}, "COLLECTIVE_INVESTMENT", {}, context="test")
    assert etf.asset_type == Asset.AssetType.STOCK

    # _pull_positions: strategy=None, missing symbol, invalid qty, zero qty, duplicate key merge, future & option match
    b._drop_account_snapshot()
    fake_account_fields.get_account = MagicMock(
        return_value=_resp(
            200,
            {
                "securitiesAccount": {
                    "positions": [
                        {"instrument": {"assetType": "EQUITY", "symbol": ""}, "longQuantity": 1},
                        {"instrument": {"assetType": "EQUITY", "symbol": "BADQ"}, "longQuantity": "nope"},
                        {"instrument": {"assetType": "EQUITY", "symbol": "ZERO"}, "longQuantity": 0, "shortQuantity": 0},
                        {"instrument": {"assetType": "EQUITY", "symbol": "AAPL"}, "longQuantity": 5, "averagePrice": 100.0, "longOpenProfitLoss": 10.0, "marketValue": 500.0},
                        {"instrument": {"assetType": "EQUITY", "symbol": "AAPL"}, "longQuantity": 3, "averagePrice": 110.0, "longOpenProfitLoss": 5.0, "marketValue": 330.0},
                        {"instrument": {"assetType": "OPTION", "symbol": "AAPL  251219C00150000"}, "longQuantity": 2, "averagePrice": 4.0},
                        {"instrument": {"assetType": "FUTURE", "symbol": "/ES"}, "longQuantity": 1, "averagePrice": 5000.0},
                    ]
                }
            },
        )
    )
    positions = b._pull_positions(None)
    assert b._last_positions_refresh_degraded is True
    aapl_pos = next(p for p in positions if p.asset.symbol == "AAPL" and p.asset.asset_type == Asset.AssetType.STOCK)
    assert aapl_pos.strategy == "Unknown"
    assert aapl_pos.quantity == 8.0
    assert aapl_pos.pnl == 15.0
    assert aapl_pos.market_value == 830.0

    # _pull_position matching stock, option, future, and miss
    assert b._pull_position("s", Asset("AAPL")) is not None
    assert b._pull_position("s", Asset("AAPL", asset_type="option", expiration=dt.date(2025, 12, 19), strike=150.0, right="CALL")) is not None
    assert b._pull_position("s", Asset("/ES", asset_type="future")) is not None
    assert b._pull_position("s", Asset("NOPE")) is None

    # _pull_positions non-200 and exception
    b._drop_account_snapshot()
    fake_account_fields.get_account = MagicMock(return_value=_resp(500, None))
    assert b._pull_positions("s") == []
    b._drop_account_snapshot()
    fake_account_fields.get_account = MagicMock(side_effect=RuntimeError("boom"))
    assert b._pull_positions("s") == []

    # _pull_broker_all_orders: rate-limited, 429, non-200, non-list JSON, exception
    b._record_schwab_rate_limit(_resp(429, headers={"Retry-After": "10"}), "order_history")
    assert b._pull_broker_all_orders() == []
    b._clear_schwab_rate_limit("order_history")

    fake_account_fields.get_orders_for_account = MagicMock(return_value=_resp(429, headers={"Retry-After": "5"}))
    assert b._pull_broker_all_orders() == []
    b._clear_schwab_rate_limit("order_history")

    fake_account_fields.get_orders_for_account = MagicMock(return_value=_resp(500))
    assert b._pull_broker_all_orders() == []

    fake_account_fields.get_orders_for_account = MagicMock(return_value=_resp(200, {"not": "list"}))
    assert b._pull_broker_all_orders() == []

    fake_account_fields.get_orders_for_account = MagicMock(side_effect=RuntimeError("orders fail"))
    assert b._pull_broker_all_orders() == []

    # _pull_broker_order: rate-limited, 429, non-200, exception
    b._record_schwab_rate_limit(_resp(429, headers={"Retry-After": "10"}), "order_read")
    assert b._pull_broker_order("1") is None
    b._clear_schwab_rate_limit("order_read")

    fake_account_fields.get_order = MagicMock(return_value=_resp(429, headers={"Retry-After": "5"}))
    assert b._pull_broker_order("1") is None
    b._clear_schwab_rate_limit("order_read")

    fake_account_fields.get_order = MagicMock(return_value=_resp(404))
    assert b._pull_broker_order("1") is None

    fake_account_fields.get_order = MagicMock(side_effect=RuntimeError("read fail"))
    assert b._pull_broker_order("1") is None


# ---------------------------------------------------------------------------
# 5. Order parsing, reattach, snapshot reducer
# ---------------------------------------------------------------------------


def test_order_parsing_reattach_and_snapshot_reducer_gaps():
    b = _make_bare_schwab()

    # _parse_broker_order: OCO with different assets -> falls back to active child; nested skipped -> None; malformed -> None
    oco_mismatch = {
        "orderId": "oco-m",
        "orderStrategyType": "OCO",
        "status": "WORKING",
        "childOrderStrategies": [
            {
                "orderId": "c1",
                "orderType": "LIMIT",
                "status": "WORKING",
                "price": 100.0,
                "orderLegCollection": [{"orderLegType": "EQUITY", "instruction": "SELL", "quantity": 1, "instrument": {"symbol": "AAPL"}}],
            },
            {
                "orderId": "c2",
                "orderType": "STOP",
                "status": "CANCELED",
                "stopPrice": 90.0,
                "orderLegCollection": [{"orderLegType": "EQUITY", "instruction": "SELL", "quantity": 1, "instrument": {"symbol": "MSFT"}}],
            },
        ],
    }
    parsed_mismatch = b._parse_broker_order(oco_mismatch, "strat")
    assert parsed_mismatch.identifier == "c1"

    # Nested childOrderStrategies that all fail parsing -> returns None
    nested_skip = {
        "orderId": "ns-1",
        "orderStrategyType": "OCO",
        "childOrderStrategies": [{"childOrderStrategies": [{"orderId": None}]}],
    }
    assert b._parse_broker_order(nested_skip, "strat") is None

    # Simple order returning [] -> warning + None; malformed response -> None
    assert b._parse_broker_order({"orderId": "empty-legs", "orderLegCollection": []}, "strat") is None
    assert b._parse_broker_order(None, "strat") is None  # type: ignore[arg-type]

    # _schwab_execution_summary edge cases
    summary = Schwab._schwab_execution_summary(
        {
            "orderActivityCollection": [
                {"activityType": "CANCEL", "executionLegs": [{"legId": 1, "quantity": 5, "price": 10}]},
                {"activityType": "EXECUTION", "executionType": "CANCELED", "executionLegs": [{"legId": 1, "quantity": 5, "price": 10}]},
                {
                    "activityType": "EXECUTION",
                    "executionType": "FILL",
                    "executionLegs": [
                        {"legId": 2, "quantity": 5, "price": 10},  # wrong leg
                        {"legId": 1, "quantity": "bad", "price": "bad"},  # invalid float
                    ],
                },
            ],
            "filledQuantity": "bad",
            "averagePrice": "bad",
        },
        leg_id=1,
        with_price_source=True,
    )
    assert summary == (0.0, None, True)

    # _schwab_instruction_to_side unknown
    assert b._schwab_instruction_to_side("WEIRD_SIDE") == Order.OrderSide.UNKNOWN

    # _parse_simple_order edge cases: bad timestamps, missing orderId, empty legs, missing symbol, bad qty, <=0 qty, None asset, outer exception
    res_bad_ts = b._parse_simple_order(
        {
            "orderId": "ts-1",
            "orderType": "LIMIT",
            "status": "WORKING",
            "enteredTime": "not-a-date",
            "closeTime": "also-bad",
            "orderLegCollection": [
                {"orderLegType": "EQUITY", "instruction": "BUY", "quantity": 1, "instrument": {}},  # no symbol
                {"orderLegType": "EQUITY", "instruction": "BUY", "quantity": "bad", "instrument": {"symbol": "AAPL"}},
                {"orderLegType": "EQUITY", "instruction": "BUY", "quantity": 0, "instrument": {"symbol": "AAPL"}},
                {"orderLegType": "EQUITY", "instruction": "BUY", "quantity": 2, "instrument": {"symbol": "AAPL"}},
            ],
        },
        "strat",
    )
    assert len(res_bad_ts) == 1 and res_bad_ts[0].broker_create_date is None

    # Asset returning None inside _parse_simple_order
    orig_asset_fn = b._asset_from_schwab_instrument
    b._asset_from_schwab_instrument = lambda *_a, **_kw: None
    assert (
        b._parse_simple_order(
            {"orderId": "na-1", "orderType": "MARKET", "status": "NEW", "orderLegCollection": [{"orderLegType": "EQUITY", "instruction": "BUY", "quantity": 1, "instrument": {"symbol": "AAPL"}}]},
            "strat",
        )
        == []
    )
    b._asset_from_schwab_instrument = orig_asset_fn
    assert b._parse_simple_order(None, "strat") == []  # type: ignore[arg-type]

    # _is_reattach_candidate rejection branches
    now_utc = dt.datetime(2025, 6, 15, 14, 0, tzinfo=dt.timezone.utc)
    local = Order("strat", Asset("AAPL"), 10, "buy", order_type="limit", limit_price=100.0, time_in_force="day")
    item = {"submitted_at": now_utc, "returned_at": now_utc + dt.timedelta(seconds=1)}

    def _mk_broker_ord(**kw):
        o = Order(
            "strat",
            kw.get("asset", Asset("AAPL")),
            kw.get("qty", 10),
            kw.get("side", "buy"),
            order_type=kw.get("otype", "limit"),
            limit_price=kw.get("lp", 100.0),
            stop_price=kw.get("sp", None),
            time_in_force=kw.get("tif", "day"),
            identifier="b-1",
        )
        o.status = kw.get("status", Order.OrderStatus.NEW)
        o.broker_create_date = kw.get("entered", now_utc)
        o.child_orders = kw.get("children", [])
        return o

    assert b._is_reattach_candidate(local, _mk_broker_ord(children=[Order("strat", Asset("AAPL"), 1, "sell")]), item) is False
    assert b._is_reattach_candidate(local, _mk_broker_ord(status=Order.OrderStatus.CANCELED), item) is False
    assert b._is_reattach_candidate(local, _mk_broker_ord(asset=Asset("MSFT")), item) is False
    assert b._is_reattach_candidate(local, _mk_broker_ord(qty=5), item) is False
    assert b._is_reattach_candidate(local, _mk_broker_ord(otype="market", lp=None), item) is False
    assert b._is_reattach_candidate(local, _mk_broker_ord(lp=101.0), item) is False
    assert b._is_reattach_candidate(local, _mk_broker_ord(tif="gtc"), item) is False
    assert b._is_reattach_candidate(local, _mk_broker_ord(entered=dt.datetime(2025, 6, 15, 14, 0)), item) is False  # naive
    assert b._is_reattach_candidate(local, SimpleNamespace(child_orders=None, is_active=MagicMock(side_effect=RuntimeError("x"))), item) is False

    # _reattach_unresolved_submits when pending list empties resets _unresolved_submit_until
    b._unresolved_submits = [{"order": local, "submitted_at": now_utc, "returned_at": now_utc, "until": 0.0, "warned": False}]
    assert b._reattach_unresolved_submits([]) == []

    # _process_schwab_order_snapshot: on_order_observation raises + _reduce_schwab_order_snapshot edge cases
    b.on_order_observation = MagicMock(side_effect=RuntimeError("obs fail"))
    o_noid = Order("strat", Asset("AAPL"), 1, "buy")
    o_noid.identifier = None
    b._process_schwab_order_snapshot(o_noid)

    # Missing attributes recreated on demand in _reduce_schwab_order_snapshot
    del b._schwab_observed_fill_quantities
    del b._schwab_terminal_observations
    tracked = Order("strat", Asset("AAPL"), 10, "buy", identifier="red-1")
    tracked.status = Order.OrderStatus.PARTIALLY_FILLED
    tracked.add_transaction(100.0, 10.0)
    b._partially_filled_orders.append(tracked)
    b._subscribers.append(
        SimpleNamespace(
            name="strat",
            FILLED_ORDER="fill",
            PARTIALLY_FILLED_ORDER="partial_fill",
            add_event=MagicMock(),
        )
    )

    # Observed FILLED where cumulative_filled is invalid string -> fallback to stored_order.quantity -> already recorded path!
    obs_filled = Order("strat", Asset("AAPL"), 10, "buy", identifier="red-1")
    obs_filled.status = Order.OrderStatus.FILLED
    obs_filled._schwab_cumulative_filled_quantity = "bad"
    obs_filled._schwab_average_fill_price = 100.0
    obs_filled._schwab_average_fill_price_reported = True
    b._reduce_schwab_order_snapshot(obs_filled)
    assert tracked.is_filled()

    # Multileg variant of already-recorded FILLED restoration (line 2834)
    tracked_ml = Order("strat", Asset("AAPL", asset_type="multileg"), 2, "buy", identifier="red-ml", order_class=Order.OrderClass.MULTILEG)
    tracked_ml.status = Order.OrderStatus.PARTIALLY_FILLED
    tracked_ml.add_transaction(1.5, 2.0)
    b._partially_filled_orders.append(tracked_ml)
    obs_ml = Order("strat", Asset("AAPL", asset_type="multileg"), 2, "buy", identifier="red-ml", order_class=Order.OrderClass.MULTILEG)
    obs_ml.status = Order.OrderStatus.FILLED
    obs_ml._schwab_cumulative_filled_quantity = 2.0
    obs_ml._schwab_average_fill_price = 1.5
    obs_ml._schwab_average_fill_price_reported = False
    b._reduce_schwab_order_snapshot(obs_ml)
    assert tracked_ml.is_filled()

    # Delta price Decimal InvalidOperation caught (lines 2890-2891)
    tracked_p = Order("strat", Asset("AAPL"), 10, "buy", identifier="red-p")
    tracked_p.status = Order.OrderStatus.PARTIALLY_FILLED
    tracked_p.add_transaction(100.0, 4.0)
    b._partially_filled_orders.append(tracked_p)
    b._schwab_observed_fill_quantities["red-p"] = 4.0
    obs_p = Order("strat", Asset("AAPL"), 10, "buy", identifier="red-p")
    obs_p.status = Order.OrderStatus.PARTIALLY_FILLED
    obs_p._schwab_cumulative_filled_quantity = 6.0
    obs_p._schwab_average_fill_price = "not-a-decimal"
    obs_p._schwab_average_fill_price_reported = True
    # _process_trade_event will reject non-float price unless we check it catches InvalidOperation;
    # set float-convertible fallback? Actually `price = "not-a-decimal"` reaches _process_trade_event after Decimal raises.
    # Use `tracked_p.transactions[0].price = "bad"` so Decimal fails while `price` stays float 105.0!
    tracked_p.transactions = [SimpleNamespace(quantity=4.0, price="bad")]
    obs_p._schwab_average_fill_price = 105.0
    b._reduce_schwab_order_snapshot(obs_p)
    assert tracked_p.filled_quantity == 6.0


# ---------------------------------------------------------------------------
# 6. _finish_initialization, streaming, reconciler, stream events, _launch_stream
# ---------------------------------------------------------------------------


def test_finish_initialization_and_stream_machinery(monkeypatch):
    from lumibot.data_sources import SchwabData

    # 1) _finish_initialization: StreamClient succeeds + SchwabData client assigned + _launch_stream called
    b = _make_bare_schwab(client=SimpleNamespace())
    b._connect_stream = True
    b._is_schwab_data_intended = True
    b.data_source = SchwabData(auto_create_client=False)
    monkeypatch.setattr(schwab_mod, "_get_stream_client_class", lambda: (lambda client, account_id: SimpleNamespace(c=client, a=account_id)))
    b._launch_stream = MagicMock()
    b._finish_initialization({}, b.data_source, "12345678", "HASH1234567890")
    assert b.data_source.client is b.client
    b._launch_stream.assert_called_once()

    # 2) SchwabData already had client set; StreamClient fails -> stream=None + auth error
    b2 = _make_bare_schwab(client=SimpleNamespace())
    b2._connect_stream = True
    b2._is_schwab_data_intended = True
    b2.data_source = SchwabData(auto_create_client=False)
    b2.data_source.client = b2.client
    monkeypatch.setattr(schwab_mod, "_get_stream_client_class", lambda: MagicMock(side_effect=RuntimeError("stream fail")))
    b2._finish_initialization({}, b2.data_source, "12345678", "HASH1234567890")
    assert b2.stream is None and b2.schwab_authorization_error is True

    # 3) _is_schwab_data_intended=True with client=None -> auth error
    b3 = _make_bare_schwab(client=None)
    b3._is_schwab_data_intended = True
    b3.data_source = SchwabData(auto_create_client=False)
    b3._finish_initialization({}, b3.data_source, "12345678", "HASH1234567890")
    assert b3.schwab_authorization_error is True

    # 4) _is_schwab_data_intended=True with non-SchwabData data_source -> mismatch warning
    b4 = _make_bare_schwab(client=SimpleNamespace())
    b4._is_schwab_data_intended = True
    b4.data_source = SimpleNamespace()
    b4._finish_initialization({}, b4.data_source, "12345678", "HASH1234567890")
    assert b4.schwab_authorization_error is True

    # _handle_schwab_account_activity malformed message & wakeup=None
    b._schwab_activity_wakeup = None
    b._handle_schwab_account_activity(None)

    # _reconcile_active_schwab_orders: missing id + _pull_broker_order returns None
    b._schwab_activity_wakeup = schwab_mod.threading.Event()
    o_noid = Order("strat", Asset("AAPL"), 1, "buy")
    o_noid.identifier = None
    o_noid.status = Order.OrderStatus.NEW
    o_miss = Order("strat", Asset("AAPL"), 1, "buy", identifier="miss-1")
    o_miss.status = Order.OrderStatus.NEW
    b._new_orders.append(o_noid)
    b._new_orders.append(o_miss)
    b._pull_broker_order = MagicMock(return_value=None)
    b._reconcile_active_schwab_orders()
    b._pull_broker_order.assert_called_once_with("miss-1")

    # _run_schwab_activity_reconciler: idle wait -> wakeup -> exception -> stop
    steps = {"n": 0}

    class FakeWakeup:
        def __init__(self):
            self._set = False

        def wait(self, _t):
            steps["n"] += 1
            if steps["n"] == 1:
                self._set = False  # hits `if not wakeup.is_set(): continue`
            elif steps["n"] == 2:
                self._set = True  # triggers _reconcile_active_schwab_orders
            else:
                b._schwab_activity_stop.set()

        def is_set(self):
            return self._set

        def clear(self):
            self._set = False

    b._schwab_activity_stop.clear()
    b._schwab_activity_wakeup = FakeWakeup()
    b._reconcile_active_schwab_orders = MagicMock(side_effect=RuntimeError("reconcile fail"))
    b._run_schwab_activity_reconciler()
    assert b._reconcile_active_schwab_orders.call_count == 1

    # _run_schwab_account_activity_stream: normal + exception when stop not set
    b._schwab_activity_stop.clear()
    monkeypatch.setattr(asyncio, "run", lambda coro: coro.close())
    b._run_schwab_account_activity_stream()

    def _boom_run(coro):
        coro.close()
        raise RuntimeError("loop boom")

    monkeypatch.setattr(asyncio, "run", _boom_run)
    b._run_schwab_account_activity_stream()

    # _register_stream_events: invoke all 5 handlers (success + error paths)
    actions = {}

    class FakeStream:
        def add_action(self, event_name):
            def _dec(fn):
                actions[event_name] = fn
                return fn

            return _dec

        def _run(self):
            self.ran = True

    b_st = _make_bare_schwab()
    b_st.stream = FakeStream()
    b_st._register_stream_events()

    # POLL_EVENT: syncs positions, skips unparseable order, skips foreign order, processes own order, then exception path
    own_order = Order("strat", Asset("AAPL"), 1, "buy", identifier="own-poll")
    own_order.status = Order.OrderStatus.NEW
    b_st._new_orders.append(own_order)
    b_st.sync_positions = MagicMock()
    b_st._pull_broker_all_orders = MagicMock(
        return_value=[
            {"orderId": None},  # unparseable
            {"orderId": "foreign-1", "orderType": "MARKET", "status": "WORKING", "orderLegCollection": [{"orderLegType": "EQUITY", "instruction": "BUY", "quantity": 1, "instrument": {"symbol": "AAPL"}}]},
            {"orderId": "own-poll", "orderType": "MARKET", "status": "WORKING", "orderLegCollection": [{"orderLegType": "EQUITY", "instruction": "BUY", "quantity": 1, "instrument": {"symbol": "AAPL"}}]},
        ]
    )
    b_st._process_schwab_order_snapshot = MagicMock()
    actions[b_st.POLL_EVENT]()
    assert b_st.sync_positions.call_count == 1
    assert b_st._process_schwab_order_snapshot.call_count == 1

    # Second poll within 30s skips sync_positions; exception caught
    b_st._pull_broker_all_orders = MagicMock(side_effect=RuntimeError("poll boom"))
    actions[b_st.POLL_EVENT]()

    # Fill / partial fill / cancel / error handlers (success & exception)
    b_st._process_trade_event = MagicMock()
    assert actions[b_st.FILLED_ORDER](own_order, 100.0, 1.0) is True
    assert actions[b_st.PARTIALLY_FILLED_ORDER](own_order, 100.0, 0.5) is True
    actions[b_st.CANCELED_ORDER](own_order)
    actions[b_st.ERROR_ORDER](own_order, "err msg")

    b_st._process_trade_event = MagicMock(side_effect=RuntimeError("evt boom"))
    assert actions[b_st.FILLED_ORDER](own_order, 100.0, 1.0) is None
    assert actions[b_st.PARTIALLY_FILLED_ORDER](own_order, 100.0, 0.5) is None
    actions[b_st.CANCELED_ORDER](own_order)
    actions[b_st.ERROR_ORDER](own_order, "err msg")

    # _stream_established clears _unprocessed_orders & syncs positions; _run_stream (None, ok, error)
    b_st._unprocessed_orders.append(Order("strat", Asset("AAPL"), 1, "buy", identifier="u1"))
    b_st._run_stream()
    assert b_st._initialized is True
    assert len(b_st._unprocessed_orders.get_list()) == 0
    assert b_st.stream.ran is True

    b_st.stream._run = MagicMock(side_effect=RuntimeError("stream crash"))
    b_st._run_stream()
    b_st.stream = None
    b_st._run_stream()

    # _launch_stream spawns 3 threads
    started_names = []

    class RecordingThread:
        def __init__(self, target, daemon=None, name=None):
            self.name = name

        def start(self):
            started_names.append(self.name)

    monkeypatch.setattr(schwab_mod, "Thread", RecordingThread)
    b_st.stream = FakeStream()
    b_st._launch_stream()
    assert len(started_names) == 3


# ---------------------------------------------------------------------------
# 7. Order builders, specs, _submit_order, _modify_order, cancel_order, sync_positions
# ---------------------------------------------------------------------------


def test_order_builders_stock_option_futures_and_specs(monkeypatch):
    b = _make_bare_schwab()
    stock = Asset("AAPL")
    opt_call = Asset("AAPL", asset_type="option", expiration=dt.date(2025, 12, 19), strike=150.0, right="CALL")
    opt_put = Asset("AAPL", asset_type="option", expiration=dt.date(2025, 12, 19), strike=150.0, right="PUT")
    fut = Asset("ES", asset_type="future")

    # _format_order_price edge cases
    with pytest.raises(ValueError):
        Schwab._format_order_price(True)
    with pytest.raises(ValueError):
        Schwab._format_order_price(float("nan"))
    assert Schwab._format_order_price("0.00001", asset_type="stock") == "0.00"
    assert Schwab._format_order_price("0.99999", asset_type="stock") == "1.00"

    # Stock builder: all sides & order types, missing prices, unsupported type/side, precision/quantity errors
    for side in (
        Order.OrderSide.BUY,
        Order.OrderSide.SELL,
        Order.OrderSide.SELL_SHORT,
        Order.OrderSide.BUY_TO_COVER,
        Order.OrderSide.SELL_TO_CLOSE,
        Order.OrderSide.BUY_TO_CLOSE,
    ):
        assert b._prepare_schwab_single_order_builder(Order("s", stock, 1, side, order_type="market")) is not None
        assert b._prepare_schwab_single_order_builder(Order("s", stock, 1, side, order_type="limit", limit_price=10.0)) is not None
        assert b._prepare_schwab_single_order_builder(Order("s", stock, 1, side, order_type="stop", stop_price=9.0)) is not None
        assert b._prepare_schwab_single_order_builder(Order("s", stock, 1, side, order_type="stop_limit", stop_price=9.0, stop_limit_price=8.5)) is not None

    # Stock missing limit_price, missing stop_price, unsupported order_type, unknown side, invalid qty
    o_nolim = Order("s", stock, 1, "buy", order_type="limit", limit_price=10.0)
    o_nolim.limit_price = None
    assert b._prepare_schwab_single_order_builder(o_nolim) is None

    o_sl_nolim = Order("s", stock, 1, "buy", order_type="stop_limit", stop_price=9.0, limit_price=8.5)
    o_sl_nolim.limit_price = None
    o_sl_nolim.stop_limit_price = None
    assert b._prepare_schwab_single_order_builder(o_sl_nolim) is None

    o_nostop = Order("s", stock, 1, "buy", order_type="stop", stop_price=9.0)
    o_nostop.stop_price = None
    assert b._prepare_schwab_single_order_builder(o_nostop) is None

    o_trail = Order("s", stock, 1, "buy", order_type="trailing_stop", trail_percent=1.0)
    assert b._prepare_schwab_single_order_builder(o_trail) is None

    o_bad_side = Order("s", stock, 1, "buy", order_type="market")
    o_bad_side.side = "UNKNOWN"
    assert b._prepare_schwab_single_order_builder(o_bad_side) is None

    o_zero = Order("s", stock, 1, "buy", order_type="market")
    o_zero.quantity = Decimal("0")
    with pytest.raises(ValueError, match="finite and positive"):
        b._prepare_schwab_single_order_builder(o_zero)

    # Stock builder set_order_type failure
    bad_builder = SimpleNamespace(set_order_type=MagicMock(side_effect=RuntimeError("bad set")))
    o_stop = Order("s", stock, 1, "buy", order_type="stop", stop_price=9.0)
    assert b._prepare_stock_order_builder(o_stop, lambda *a: bad_builder, *[MagicMock()] * 7) is None

    # Option builder: all 4 explicit sides + generic BUY/SELL x MARKET/LIMIT/STOP/STOP_LIMIT + errors
    for side in (
        Order.OrderSide.BUY_TO_OPEN,
        Order.OrderSide.BUY_TO_CLOSE,
        Order.OrderSide.SELL_TO_OPEN,
        Order.OrderSide.SELL_TO_CLOSE,
    ):
        assert b._prepare_schwab_single_order_builder(Order("s", opt_call, 1, side, order_type="market")) is not None
        assert b._prepare_schwab_single_order_builder(Order("s", opt_put, 1, side, order_type="limit", limit_price=2.0)) is not None
        assert b._prepare_schwab_single_order_builder(Order("s", opt_call, 1, side, order_type="stop", stop_price=1.5)) is not None
        assert b._prepare_schwab_single_order_builder(Order("s", opt_put, 1, side, order_type="stop_limit", stop_price=1.5, stop_limit_price=1.4)) is not None

    # Generic BUY resolves via resolve_option_order_intent
    assert b._prepare_schwab_single_order_builder(Order("s", opt_call, 1, "buy", order_type="market")) is not None

    # Option error paths: unsupported side, missing limit, missing stop, unsupported type, set_stop_price failure, outer exception
    o_opt_badside = Order("s", opt_call, 1, Order.OrderSide.BUY_TO_OPEN, order_type="market")
    o_opt_badside.side = "UNKNOWN"
    assert b._prepare_schwab_single_order_builder(o_opt_badside) is None

    o_opt_nolim = Order("s", opt_call, 1, Order.OrderSide.BUY_TO_OPEN, order_type="limit", limit_price=1.0)
    o_opt_nolim.limit_price = None
    assert b._prepare_schwab_single_order_builder(o_opt_nolim) is None

    o_opt_sl_nolim = Order("s", opt_call, 1, Order.OrderSide.BUY_TO_OPEN, order_type="stop_limit", stop_price=1.0, limit_price=1.0)
    o_opt_sl_nolim.limit_price = None
    o_opt_sl_nolim.stop_limit_price = None
    assert b._prepare_schwab_single_order_builder(o_opt_sl_nolim) is None

    o_opt_nostop = Order("s", opt_call, 1, Order.OrderSide.BUY_TO_OPEN, order_type="stop", stop_price=1.0)
    o_opt_nostop.stop_price = None
    assert b._prepare_schwab_single_order_builder(o_opt_nostop) is None

    o_opt_trail = Order("s", opt_call, 1, Order.OrderSide.BUY_TO_OPEN, order_type="trailing_stop", trail_percent=5.0)
    assert b._prepare_schwab_single_order_builder(o_opt_trail) is None

    # Option set_order_type raising + OptionSymbol raising
    o_opt_stop = Order("s", opt_call, 1, Order.OrderSide.BUY_TO_OPEN, order_type="stop", stop_price=1.0)
    from schwab.orders.options import OptionSymbol

    assert b._prepare_option_order_builder(o_opt_stop, lambda *a: bad_builder, *[MagicMock()] * 7, OptionSymbol) is None
    assert b._prepare_option_order_builder(o_opt_stop, *[MagicMock()] * 8, MagicMock(side_effect=RuntimeError("sym boom"))) is None

    # Futures builder: MARKET, LIMIT, STOP, STOP_LIMIT, unsupported type, exception
    assert b._prepare_schwab_single_order_builder(Order("s", fut, 1, "buy", order_type="market")) is not None
    assert b._prepare_schwab_single_order_builder(Order("s", fut, 1, "sell", order_type="limit", limit_price=5000.0)) is not None
    assert b._prepare_schwab_single_order_builder(Order("s", fut, 1, "buy", order_type="stop", stop_price=4900.0)) is not None
    assert b._prepare_schwab_single_order_builder(Order("s", fut, 1, "sell", order_type="stop_limit", stop_price=4900.0, stop_limit_price=4895.0)) is not None
    assert b._prepare_schwab_single_order_builder(Order("s", fut, 1, "buy", order_type="trailing_stop", trail_percent=1.0)) is None
    o_fut_bad = Order("s", fut, 1, "buy", order_type="limit", limit_price=5000.0)
    o_fut_bad.limit_price = None
    assert b._prepare_schwab_single_order_builder(o_fut_bad) is None

    # Unsupported asset type (forex)
    forex = Asset("EUR", asset_type="forex")
    assert b._prepare_schwab_single_order_builder(Order("s", forex, 1, "buy")) is None

    # OTO / OCO / BRACKET builders: wrong child counts + failing child builder
    o_oto_bad = Order("s", stock, 1, "buy")
    o_oto_bad.child_orders = []
    assert b._prepare_oto_order_builder(o_oto_bad) is None
    o_oto_bad.child_orders = [Order("s", forex, 1, "sell")]
    assert b._prepare_oto_order_builder(o_oto_bad) is None

    o_oco_bad = Order("s", stock, 1, "sell")
    o_oco_bad.child_orders = [Order("s", stock, 1, "sell")]
    assert b._prepare_oco_order_builder(o_oco_bad) is None
    o_oco_bad.child_orders = [Order("s", stock, 1, "sell"), Order("s", forex, 1, "sell")]
    assert b._prepare_oco_order_builder(o_oco_bad) is None

    o_brk_bad = Order("s", stock, 1, "buy")
    o_brk_bad.child_orders = [Order("s", stock, 1, "sell")]
    assert b._prepare_bracket_order_builder(o_brk_bad) is None
    o_brk_bad.child_orders = [Order("s", stock, 1, "sell"), Order("s", forex, 1, "sell")]
    assert b._prepare_bracket_order_builder(o_brk_bad) is None

    # _build_order_spec_from_builder: None, opg/cls (schwab-py Duration lacks ON_THE_OPEN/ON_THE_CLOSE -> caught & returns None), nested order_spec, build error
    assert b._build_order_spec_from_builder(None) is None
    bldr_ok = b._prepare_schwab_single_order_builder(Order("s", stock, 1, "buy", order_type="market"))
    assert b._build_order_spec_from_builder(bldr_ok, "opg") is None
    assert b._build_order_spec_from_builder(bldr_ok, "cls") is None
    wrapped_bldr = SimpleNamespace(
        set_duration=lambda _d: wrapped_bldr,
        set_session=lambda _s: wrapped_bldr,
        build=lambda: {"order_spec": {"ok": True}},
    )
    assert b._build_order_spec_from_builder(wrapped_bldr, "day") == {"ok": True}
    failing_bldr = SimpleNamespace(
        set_duration=lambda _d: failing_bldr,
        set_session=lambda _s: failing_bldr,
        build=MagicMock(side_effect=RuntimeError("build fail")),
    )
    assert b._build_order_spec_from_builder(failing_bldr, "day") is None

    # _prepare_option_order_spec with STOP_LIMIT, quantity, limit_price, stop_price, tag
    o_opt_sl = Order("s", opt_call, 1, Order.OrderSide.BUY_TO_OPEN, order_type="stop_limit", stop_price=1.5, stop_limit_price=1.4)
    spec_opt = b._prepare_option_order_spec(o_opt_sl, limit_price=1.6, stop_price=1.7, tag="t1", quantity=2)
    assert spec_opt is not None and o_opt_sl.quantity == 1

    # ImportError paths for all template importers
    with monkeypatch.context() as mp:
        mp.setitem(sys.modules, "schwab.orders.equities", None)
        mp.setitem(sys.modules, "schwab.orders.common", None)
        mp.setitem(sys.modules, "schwab.orders.options", None)
        assert b._prepare_schwab_single_order_builder(Order("s", stock, 1, "buy")) is None
        o_oto1 = Order("s", stock, 1, "buy")
        o_oto1.child_orders = [Order("s", stock, 1, "sell")]
        assert b._prepare_oto_order_builder(o_oto1) is None
        o_oco2 = Order("s", stock, 1, "sell")
        o_oco2.child_orders = [Order("s", stock, 1, "sell"), Order("s", stock, 1, "sell")]
        assert b._prepare_oco_order_builder(o_oco2) is None
        assert b._prepare_bracket_order_builder(o_oco2) is None
        assert b._schwab_session_for_order(Order("s", stock, 1, "buy")) is None
        assert b._build_order_spec_from_builder(bldr_ok, "day") is None
        assert b._prepare_stock_order_spec(Order("s", stock, 1, "buy")) is None
        assert b._prepare_option_order_spec(o_opt_sl) is None


def test_submit_modify_cancel_direct_read_and_sync_positions(monkeypatch):
    client = SimpleNamespace(
        place_order=MagicMock(return_value=_resp(201, headers={}, text="987654")),
        replace_order=MagicMock(return_value=_resp(201, headers={}, text="999888")),
        cancel_order=MagicMock(return_value=_resp(200)),
        get_order=MagicMock(return_value=_resp(200, {"status": "CANCELED", "orderType": "LIMIT"})),
    )
    b = _make_bare_schwab(client=client)
    stock = Asset("AAPL")

    # _submit_order: auth error, missing hash, unsupported advanced order, build_order_spec None, non-JSON error text, text order_id
    b.schwab_authorization_error = True
    assert b._submit_order(Order("s", stock, 1, "buy")) is None
    b.schwab_authorization_error = False
    b.hash_value = None
    assert b._submit_order(Order("s", stock, 1, "buy")) is None
    b.hash_value = "HASH1234567890"

    # Unsupported advanced order (custom is_advanced_order True, not OTO/OCO/BRACKET)
    o_ml = Order("s", stock, 1, "buy", order_class=Order.OrderClass.MULTILEG)
    o_ml.is_advanced_order = lambda: True
    assert b._submit_order(o_ml) is None

    # OTO / OCO / BRACKET routing in _submit_order + text order_id fallback
    o_oto = Order("s", stock, 1, "buy")
    o_oto.order_class = Order.OrderClass.OTO
    o_oto.child_orders = [Order("s", stock, 1, "sell", order_type="limit", limit_price=150.0)]
    res_oto = b._submit_order(o_oto)
    assert res_oto is o_oto and res_oto.identifier == "987654"

    o_oco = Order("s", stock, 1, "sell")
    o_oco.order_class = Order.OrderClass.OCO
    o_oco.child_orders = [
        Order("s", stock, 1, "sell", order_type="limit", limit_price=150.0),
        Order("s", stock, 1, "sell", order_type="stop", stop_price=90.0),
    ]
    assert b._submit_order(o_oco) is o_oco

    o_brk = Order("s", stock, 1, "buy")
    o_brk.order_class = Order.OrderClass.BRACKET
    o_brk.child_orders = [
        Order("s", stock, 1, "sell", order_type="limit", limit_price=150.0),
        Order("s", stock, 1, "sell", order_type="stop", stop_price=90.0),
    ]
    assert b._submit_order(o_brk) is o_brk

    # Non-JSON 400 error text
    client.place_order = MagicMock(return_value=_resp(400, text="plain error body"))
    assert b._submit_order(Order("s", stock, 1, "buy")) is None

    # _build_order_spec_from_builder returns None -> _submit_order returns None
    orig_build = b._build_order_spec_from_builder
    b._build_order_spec_from_builder = lambda *_a, **_kw: None
    assert b._submit_order(Order("s", stock, 1, "buy")) is None
    b._build_order_spec_from_builder = orig_build

    # _modify_order edge cases
    o_noid = Order("s", stock, 1, "buy")
    o_noid.identifier = None
    with pytest.raises(ValueError, match="identifier is not set"):
        b._modify_order(o_noid, limit_price=10.0)

    o_mod = Order("s", stock, 1, "buy", order_type="stop_limit", stop_price=9.0, stop_limit_price=8.5, identifier="m-1")
    with pytest.raises(ValueError, match="must be positive"):
        b._modify_order(o_mod, quantity=0)

    b.schwab_authorization_error = True
    with pytest.raises(LumibotBrokerAPIError, match="authorization failed"):
        b._modify_order(o_mod, limit_price=8.6)
    b.schwab_authorization_error = False

    b.hash_value = None
    with pytest.raises(LumibotBrokerAPIError, match="not initialized"):
        b._modify_order(o_mod, limit_price=8.6)
    b.hash_value = "HASH1234567890"

    # _pull_broker_order returns None
    b._pull_broker_order = MagicMock(return_value=None)
    with pytest.raises(LumibotBrokerAPIError, match="Unable to fetch"):
        b._modify_order(o_mod, limit_price=8.6)

    # _prepare_replacement_order_spec unsupported asset type (FUTURE)
    o_fut = Order("s", Asset("ES", asset_type="future"), 1, "buy", identifier="f-1")
    b._pull_broker_order = MagicMock(return_value={"orderId": "f-1"})
    with pytest.raises(ValueError, match="Failed to create replacement"):
        b._modify_order(o_fut, limit_price=5000.0)

    # Successful replace with 201 text response (no Location header) + STOP_LIMIT update
    b._pull_broker_order = MagicMock(return_value={"orderId": "m-1"})
    b._modify_order(o_mod, limit_price=8.6, stop_price=9.1, quantity=2)
    assert o_mod.identifier == "999888"
    assert o_mod.stop_limit_price == 8.6

    # Replace returning 201 with empty text and no Location -> missing new order ID
    client.replace_order = MagicMock(return_value=_resp(201, headers={}, text=""))
    with pytest.raises(LumibotBrokerAPIError, match="Failed to get new order ID"):
        b._modify_order(o_mod, limit_price=8.7)

    # Replace raising unexpected exception -> wrapped in LumibotBrokerAPIError
    client.replace_order = MagicMock(side_effect=RuntimeError("conn reset"))
    with pytest.raises(LumibotBrokerAPIError, match="Error modifying order"):
        b._modify_order(o_mod, limit_price=8.7)

    # get_historical_account_value stub
    assert b.get_historical_account_value() == {"hourly": None, "daily": None}

    # cancel_order edge cases
    with pytest.raises(ValueError, match="identifier is not set"):
        b.cancel_order(o_noid)
    b.schwab_authorization_error = True
    with pytest.raises(LumibotBrokerAPIError, match="authorization failed"):
        b.cancel_order(o_mod)
    b.schwab_authorization_error = False
    b.hash_value = None
    with pytest.raises(LumibotBrokerAPIError, match="not initialized"):
        b.cancel_order(o_mod)
    b.hash_value = "HASH1234567890"

    client.cancel_order = MagicMock(side_effect=RuntimeError("delete boom"))
    with pytest.raises(LumibotBrokerAPIError, match="Error canceling Schwab order"):
        b.cancel_order(o_mod)

    client.cancel_order = MagicMock(return_value=SimpleNamespace(text="weird"))
    with pytest.raises(LumibotBrokerAPIError, match="unexpected response"):
        b.cancel_order(o_mod)

    # cancel_order with SCHWAB_CANCEL_DIAGNOSTICS=true + failing order_health.cancel_response
    monkeypatch.setenv("SCHWAB_CANCEL_DIAGNOSTICS", "true")
    b._get_order_health = MagicMock(side_effect=RuntimeError("health err"))
    client.cancel_order = MagicMock(return_value=_resp(200))
    b.cancel_order(o_mod)
    assert o_mod.status == Order.OrderStatus.CANCELLING

    # _log_cancel_direct_read: client not capable, get_order raises, non-200, bad json, 200 ok
    b_diag = _make_bare_schwab(client=SimpleNamespace())
    b_diag._log_cancel_direct_read("1", "ctx")
    b_diag.client = SimpleNamespace(get_order=MagicMock(side_effect=RuntimeError("net err")))
    b_diag._log_cancel_direct_read("1", "ctx")
    b_diag.client = SimpleNamespace(get_order=MagicMock(return_value=_resp(500, text="server err")))
    b_diag._log_cancel_direct_read("1", "ctx")
    b_diag.client = SimpleNamespace(get_order=MagicMock(return_value=_resp(200, ValueError("bad json"))))
    b_diag._log_cancel_direct_read("1", "ctx")
    b_diag.client = SimpleNamespace(get_order=MagicMock(return_value=_resp(200, {"status": "CANCELED"})))
    b_diag._log_cancel_direct_read("1", "ctx")

    # _mark_order_tree_canceled recursively cancels children
    p_ord = Order("s", stock, 1, "buy", identifier="p-c")
    c_ord = Order("s", stock, 1, "sell", identifier="c-c")
    p_ord.child_orders = [c_ord]
    b._mark_order_tree_canceled(p_ord)
    assert p_ord.is_canceled() and c_ord.is_canceled()

    # sync_positions: not ready, auth error, normal add/update/remove, degraded skips remove
    b_sp = _make_bare_schwab(ready=False)
    b_sp.sync_positions(SimpleNamespace(name="s"))
    b_sp._broker_fully_ready = True
    b_sp.schwab_authorization_error = True
    b_sp.sync_positions(SimpleNamespace(name="s"))

    b_sp.schwab_authorization_error = False
    p_keep = Position("s", Asset("AAPL"), 5)
    p_stale = Position("s", Asset("MSFT"), 3)
    b_sp._filled_positions.append(p_keep)
    b_sp._filled_positions.append(p_stale)
    b_sp._pull_positions = MagicMock(return_value=[Position("s", Asset("AAPL"), 8), Position("s", Asset("GOOG"), 2)])
    b_sp._last_positions_refresh_degraded = False
    b_sp.sync_positions(SimpleNamespace(name="s"))
    syms = {p.asset.symbol: p.quantity for p in b_sp._filled_positions.get_list()}
    assert syms == {"AAPL": 8.0, "GOOG": 2.0}

    # Degraded refresh preserves missing positions
    b_sp._pull_positions = MagicMock(return_value=[Position("s", Asset("AAPL"), 9)])
    b_sp._last_positions_refresh_degraded = True
    b_sp.sync_positions(SimpleNamespace(name="s"))
    syms2 = {p.asset.symbol: p.quantity for p in b_sp._filled_positions.get_list()}
    assert syms2 == {"AAPL": 9.0, "GOOG": 2.0}
