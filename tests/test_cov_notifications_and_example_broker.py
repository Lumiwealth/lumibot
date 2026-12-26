"""Unit tests covering notification backends and ExampleBroker / ExampleBrokerData."""

from __future__ import annotations

import base64
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

from lumibot.brokers.example_broker import ExampleBroker
from lumibot.components.notifications.base import NotificationManager, NotificationResult
from lumibot.components.notifications.botspot import BotSpotNotificationProvider
from lumibot.components.notifications.resend import ResendNotificationProvider
from lumibot.components.notifications.slack import SlackNotificationProvider
from lumibot.components.notifications.telegram import TelegramNotificationProvider
from lumibot.data_sources.example_broker_data import ExampleBrokerData
from lumibot.entities import Asset, Order, Quote


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class _FakeVars:
    def __init__(self, initial: dict | None = None) -> None:
        self._data: dict = dict(initial or {})

    def get(self, key: str, default=None):
        return self._data.get(key, default)

    def set(self, key: str, value) -> None:
        self._data[key] = value


class _FakeStrategy:
    def __init__(
        self,
        *,
        is_backtesting: bool = False,
        parameters: dict | None = None,
        with_logger: bool = True,
        with_vars: bool = True,
    ) -> None:
        self.is_backtesting = is_backtesting
        self.parameters = parameters if parameters is not None else {}
        self.logger = MagicMock() if with_logger else None
        self.vars = _FakeVars() if with_vars else None


def _make_response(
    status_code: int = 200,
    json_data=None,
    content: bytes | None = None,
    headers: dict | None = None,
    json_error: Exception | None = None,
):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    if content is not None:
        resp.content = content
    elif json_data is not None:
        resp.content = json.dumps(json_data).encode("utf-8")
    else:
        resp.content = b""

    if json_error is not None:
        resp.json.side_effect = json_error
    else:
        resp.json.return_value = json_data if json_data is not None else {}

    if status_code >= 400:
        err = requests.HTTPError(f"HTTP {status_code}", response=resp)
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status.return_value = None
    return resp


# ---------------------------------------------------------------------------
# ExampleBrokerData & ExampleBroker
# ---------------------------------------------------------------------------


class TestExampleBrokerData:
    def test_defaults_and_stub_methods(self):
        ds = ExampleBrokerData(unused_option=True)
        assert ds.MIN_TIMESTEP == "minute"
        assert ds.SOURCE == "ExampleBroker"

        asset = Asset("AAPL")
        quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)

        assert ds.get_chains(asset, quote=quote_asset) == {}
        assert ds.get_historical_prices(asset, 10, timestep="minute", quote=quote_asset) is None
        assert ds.get_last_price(asset, quote=quote_asset, exchange="NASDAQ") == 0.0

        quote = ds.get_quote(asset, quote=quote_asset, exchange="NASDAQ")
        assert isinstance(quote, Quote)
        assert quote.asset == asset


class TestExampleBroker:
    @pytest.fixture(autouse=True)
    def _disable_orders_thread(self, monkeypatch):
        from lumibot.brokers.broker import Broker

        monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)

    def test_init_default_and_custom_data_source(self):
        broker = ExampleBroker()
        assert broker.name == "ExampleBroker"
        assert isinstance(broker.data_source, ExampleBrokerData)

        custom_ds = ExampleBrokerData()
        broker_custom = ExampleBroker(config={"API_KEY": "test"}, data_source=custom_ds)
        assert broker_custom.data_source is custom_ds

    def test_all_stub_methods_return_placeholders(self):
        broker = ExampleBroker(data_source=ExampleBrokerData())
        asset = Asset("SPY")
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
        order = Order("strat", asset, 10, "buy")
        strategy = SimpleNamespace(name="strat")

        assert broker._get_balances_at_broker(usd, strategy) == (0.0, 0.0, 0.0)
        assert broker._get_stream_object() is None
        assert broker._parse_broker_order({"id": "1"}, "strat", strategy) is None
        assert broker._pull_broker_all_orders() == []
        assert broker._pull_broker_order("order-123") is None
        assert broker._pull_position(strategy, asset) is None
        assert broker._pull_positions(strategy) == []
        assert broker._register_stream_events() is None
        assert broker._run_stream() is None
        assert broker._submit_order(order) is None
        assert broker.cancel_order(order) is None
        assert broker._modify_order(order, limit_price=100.0, stop_price=95.0) is None
        assert broker.get_historical_account_value() == {"hourly": None, "daily": None}


# ---------------------------------------------------------------------------
# NotificationManager (base.py)
# ---------------------------------------------------------------------------


class TestNotificationManager:
    def test_init_and_should_send_modes(self):
        live_default = NotificationManager(_FakeStrategy(is_backtesting=False))
        assert live_default.enabled is True
        assert live_default._should_send(None) is True
        assert live_default._should_send(False) is False
        assert live_default._should_send(True) is True

        live_disabled = NotificationManager(_FakeStrategy(is_backtesting=False), enabled=False)
        assert live_disabled.enabled is False
        assert live_disabled._should_send(None) is False
        assert live_disabled._should_send(True) is True

        bt_forced = NotificationManager(_FakeStrategy(is_backtesting=True), enabled=True)
        assert bt_forced.is_backtesting is True
        assert bt_forced.enabled is False
        assert bt_forced._should_send(None) is False
        assert bt_forced._should_send(True) is False

    def test_configure_providers_and_lookup(self):
        mgr = NotificationManager(_FakeStrategy())
        tg = mgr.configure_telegram(bot_token="tg-tok", chat_id="123", parse_mode="HTML")
        rs = mgr.configure_resend(api_key="rs-key", from_address="a@b.com")
        sl = mgr.configure_slack(bot_token="xoxb-1", default_channel="C1")
        bs = mgr.configure_botspot(url="https://mcp.example", token_env="CUSTOM_TOK", renew_url="https://renew")

        assert isinstance(tg, TelegramNotificationProvider)
        assert isinstance(rs, ResendNotificationProvider)
        assert isinstance(sl, SlackNotificationProvider)
        assert isinstance(bs, BotSpotNotificationProvider)
        assert mgr._provider("telegram") is tg
        assert mgr._provider("resend") is rs
        assert mgr._provider("slack") is sl
        assert mgr._provider("botspot") is bs
        assert mgr._provider("missing") is None

    def test_log_safe_communication_and_redaction(self):
        safe = NotificationManager._log_safe_communication(
            {
                "to": "alice@example.com",
                "subject": "Secret Subject",
                "text": "Account balance $1000",
                "html": None,
                "blocks": [{"type": "section"}],
                "attachments": [{"filename": "a.csv"}],
                "status": "accepted",
            }
        )
        assert safe["recipient_count"] == 1
        assert "recipients_sha256" in safe
        assert "alice@example.com" not in json.dumps(safe)
        assert safe["subject_length"] == len("Secret Subject")
        assert safe["text_length"] == len("Account balance $1000")
        assert "html_length" not in safe
        assert safe["block_count"] == 1
        assert safe["attachment_count"] == 1
        assert safe["status"] == "accepted"

        safe_non_list_blocks = NotificationManager._log_safe_communication(
            {
                "to": ["a@b.com", "c@d.com"],
                "blocks": {"type": "divider"},
                "attachments": None,
            }
        )
        assert safe_non_list_blocks["recipient_count"] == 2
        assert safe_non_list_blocks["block_count"] == 1
        assert safe_non_list_blocks["attachment_count"] == 0

        safe_none_blocks = NotificationManager._log_safe_communication({"to": None, "blocks": None})
        assert safe_none_blocks["recipient_count"] == 0
        assert "block_count" not in safe_none_blocks

    def test_record_communication_with_and_without_logger(self):
        strat_with = _FakeStrategy(with_logger=True)
        mgr_with = NotificationManager(strat_with)
        mgr_with._record_communication({"action": "send_email", "to": ["x@y.com"]})
        strat_with.logger.info.assert_called_once()

        strat_without = _FakeStrategy(with_logger=False)
        mgr_without = NotificationManager(strat_without)
        mgr_without._record_communication({"action": "send_email"})  # should not raise

    def test_fingerprint_value_and_attachment_evidence(self):
        class _Custom:
            def __str__(self):
                return "custom-obj"

        fp = NotificationManager._fingerprint_value(
            {
                "b": b"hello",
                "a": [1, True, 2.5, "txt", None, _Custom()],
                "t": ("x", "y"),
            }
        )
        assert fp["b"]["size_bytes"] == 5
        assert fp["a"][-1] == "custom-obj"
        assert fp["t"] == ["x", "y"]

        b64_data = base64.b64encode(b"binary-content").decode("ascii")
        evidence = NotificationManager._attachment_evidence(
            [
                {"filename": "valid_b64.bin", "content": b64_data},
                {"filename": "plain.txt", "content": "not!valid!base64!!!"},
                {"filename": "raw.bin", "content": b"abc"},
                {"filename": "art.pdf", "artifact": "s3://bucket/art.pdf"},
                {"filename": "empty.txt"},
            ]
        )
        assert evidence[0]["size_bytes"] == len(b"binary-content")
        assert evidence[1]["size_bytes"] == len("not!valid!base64!!!")
        assert evidence[2]["size_bytes"] == 3
        assert evidence[3]["artifact"] == "s3://bucket/art.pdf"
        assert evidence[4] == {"filename": "empty.txt"}

    def test_send_email_simulated_and_unconfigured(self):
        bt_strat = _FakeStrategy(is_backtesting=True)
        mgr = NotificationManager(bt_strat)
        res = mgr.send_email(
            to="user@example.com",
            subject="Daily Report",
            text="Hello",
            attachments=[{"filename": "r.txt", "content": b"ok"}],
            idempotency_key="k1",
        )
        assert res.ok is True
        assert res.skipped is True
        assert res.reason == "simulated_not_sent"
        assert res.payload["to"] == ["user@example.com"]

        live_mgr = NotificationManager(_FakeStrategy(is_backtesting=False))
        missing = live_mgr.send_email(to=["u@e.com"], subject="Sub", text="Body", provider="resend")
        assert missing.ok is False
        assert missing.skipped is True
        assert missing.reason == "resend provider not configured"

    def test_send_email_live_and_idempotency_paths(self):
        strat = _FakeStrategy(is_backtesting=False)
        mgr = NotificationManager(strat)
        fake_provider = MagicMock()
        fake_provider.provider = "resend"
        fake_provider.send_email.return_value = NotificationResult(
            ok=True,
            provider="resend",
            title="Daily",
            message="Body",
            payload={"id": "msg-1"},
        )
        mgr.providers.append(fake_provider)

        # Live send without idempotency_key
        r0 = mgr.send_email(to=["a@b.com"], subject="NoIdem", text="Body")
        assert r0.ok is True
        assert fake_provider.send_email.call_count == 1

        # First live send with idempotency key stores accepted state
        r1 = mgr.send_email(to=["a@b.com"], subject="Daily", text="Body", idempotency_key="idem-1")
        assert r1.ok is True
        assert r1.skipped is False
        assert fake_provider.send_email.call_count == 2

        # Exact replay returns idempotent_replay without hitting provider again
        r2 = mgr.send_email(to=["a@b.com"], subject="Daily", text="Body", idempotency_key="idem-1")
        assert r2.ok is True
        assert r2.skipped is True
        assert r2.reason == "idempotent_replay"
        assert r2.payload == {"id": "msg-1"}
        assert fake_provider.send_email.call_count == 2

        # Different content with same key returns idempotency_conflict
        r3 = mgr.send_email(to=["a@b.com"], subject="Daily", text="CHANGED", idempotency_key="idem-1")
        assert r3.ok is False
        assert r3.skipped is True
        assert "different email content" in (r3.reason or "")
        assert fake_provider.send_email.call_count == 2

        # Replay with no provider_message_id returns empty replay_payload
        _, state_key = mgr._idempotency_state("resend", "idem-1")
        strat.vars.set(state_key, {**strat.vars.get(state_key), "provider_message_id": None})
        r4 = mgr.send_email(to=["a@b.com"], subject="Daily", text="Body", idempotency_key="idem-1")
        assert r4.ok is True
        assert r4.payload == {}

        # Existing state with non-accepted status proceeds to send (using messageId key)
        strat.vars.set(state_key, {**strat.vars.get(state_key), "status": "failed"})
        fake_provider.send_email.return_value = NotificationResult(
            ok=True,
            provider="resend",
            title="Daily",
            message="Body",
            payload={"messageId": "msg-2"},
        )
        r5 = mgr.send_email(to=["a@b.com"], subject="Daily", text="Body", idempotency_key="idem-1")
        assert r5.ok is True
        assert fake_provider.send_email.call_count == 3
        assert strat.vars.get(state_key)["provider_message_id"] == "msg-2"

        # Failed live send without storing state
        fake_provider.send_email.return_value = NotificationResult(
            ok=False, provider="resend", title="Fail", message="Err", reason="boom"
        )
        r_fail = mgr.send_email(to=["a@b.com"], subject="Fail", text="Err", idempotency_key="idem-fail")
        assert r_fail.ok is False
        _, fail_key = mgr._idempotency_state("resend", "idem-fail")
        assert strat.vars.get(fail_key) is None

        # Without strategy.vars, idempotency still sends cleanly
        no_vars_mgr = NotificationManager(_FakeStrategy(with_vars=False))
        fake_provider.send_email.return_value = NotificationResult(
            ok=True, provider="resend", title="NoVars", message="Hi", payload={"id": "m3"}
        )
        no_vars_mgr.providers.append(fake_provider)
        r_nv = no_vars_mgr.send_email(to="a@b.com", subject="NoVars", text="Hi", idempotency_key="k-nv")
        assert r_nv.ok is True

    def test_reads_in_backtest_and_live(self):
        fixtures = {
            "resend.sent": {"data": [{"id": "e1"}]},
            "resend.sent.e1": {"id": "e1", "status": "delivered"},
            "resend.received": {"data": [{"id": "r1"}]},
            "resend.received.r1": {"id": "r1"},
            "resend.received.r1.attachments": {"data": [{"id": "att1"}]},
            "resend.received.r1.attachment.att1": {"id": "att1", "filename": "f.txt"},
            "slack.messages": {"messages": [{"ts": "1.0"}]},
            "slack.channels": {"channels": [{"id": "C1"}]},
            "slack.message.default.1.0": {"ts": "1.0", "text": "hi"},
            "slack.message.C2.2.0": {"ts": "2.0", "text": "yo"},
            "slack.thread.1.0": {"messages": [{"ts": "1.0"}]},
        }
        bt_mgr = NotificationManager(
            _FakeStrategy(is_backtesting=True, parameters={"communication_fixtures": fixtures})
        )
        assert bt_mgr.list_sent_emails() == fixtures["resend.sent"]
        assert bt_mgr.get_sent_email("e1") == fixtures["resend.sent.e1"]
        assert bt_mgr.get_email_status("e1") == fixtures["resend.sent.e1"]
        assert bt_mgr.list_received_emails() == fixtures["resend.received"]
        assert bt_mgr.get_received_email("r1") == fixtures["resend.received.r1"]
        assert bt_mgr.list_received_email_attachments("r1") == fixtures["resend.received.r1.attachments"]
        assert bt_mgr.get_received_email_attachment("r1", "att1") == fixtures["resend.received.r1.attachment.att1"]
        assert bt_mgr.list_slack_messages() == fixtures["slack.messages"]
        assert bt_mgr.list_slack_channels() == fixtures["slack.channels"]
        assert bt_mgr.get_slack_message("1.0") == fixtures["slack.message.default.1.0"]
        assert bt_mgr.get_slack_message("2.0", channel="C2") == fixtures["slack.message.C2.2.0"]
        assert bt_mgr.list_slack_thread("1.0") == fixtures["slack.thread.1.0"]

        # Missing fixture raises RuntimeError
        with pytest.raises(RuntimeError, match="Backtests require parameters"):
            bt_mgr.get_sent_email("missing-id")

        # Non-dict parameters also raises RuntimeError
        bad_param_mgr = NotificationManager(_FakeStrategy(is_backtesting=True, parameters="not-a-dict"))
        with pytest.raises(RuntimeError, match="Backtests require parameters"):
            bad_param_mgr.list_sent_emails()

        # Live read without configured provider raises RuntimeError
        live_mgr = NotificationManager(_FakeStrategy(is_backtesting=False))
        with pytest.raises(RuntimeError, match="resend provider not configured"):
            live_mgr.list_sent_emails()

        # Live read delegates to provider
        resend_mock = MagicMock()
        resend_mock.provider = "resend"
        resend_mock.list_sent.return_value = {"data": []}
        live_mgr.providers.append(resend_mock)
        assert live_mgr.list_sent_emails(limit=5) == {"data": []}
        resend_mock.list_sent.assert_called_once_with(limit=5)

    def test_send_slack_message_and_notify_fanout(self):
        bt_mgr = NotificationManager(_FakeStrategy(is_backtesting=True))
        sim = bt_mgr.send_slack_message("hello", channel="C1", thread_ts="1.0", blocks=[{"type": "section"}])
        assert sim["status"] == "simulated_not_sent"
        assert sim["channel"] == "C1"

        # notify while disabled / backtesting
        res_disabled = bt_mgr.notify("Title", "Body", severity="warning")
        assert len(res_disabled) == 1
        assert res_disabled[0].ok is True
        assert res_disabled[0].skipped is True
        assert res_disabled[0].reason == "notifications disabled"

        # Live without slack configured
        live_mgr = NotificationManager(_FakeStrategy(is_backtesting=False))
        with pytest.raises(RuntimeError, match="slack provider not configured"):
            live_mgr.send_slack_message("hello")

        # Live notify with no providers
        res_none = live_mgr.notify("Title", "Body")
        assert len(res_none) == 1
        assert res_none[0].ok is False
        assert res_none[0].reason == "no notification providers configured"

        # Live send_slack_message with configured slack provider
        slack_mock = MagicMock()
        slack_mock.provider = "slack"
        slack_mock.send_message.return_value = {"ok": True, "channel": "C9", "ts": "99.1"}
        slack_mock.notify.return_value = NotificationResult(ok=True, provider="slack", title="T", message="M")
        live_mgr.providers.append(slack_mock)

        sent = live_mgr.send_slack_message("alert", channel="C1")
        assert sent["ts"] == "99.1"
        slack_mock.send_message.assert_called_once_with("alert", channel="C1", thread_ts=None, blocks=None)

        # Live notify fanout across multiple providers
        tg_mock = MagicMock()
        tg_mock.provider = "telegram"
        tg_mock.notify.return_value = NotificationResult(ok=True, provider="telegram", title="T", message="M")
        live_mgr.providers.append(tg_mock)

        results = live_mgr.notify("T", "M", severity="error", extra="v")
        assert [r.provider for r in results] == ["slack", "telegram"]
        slack_mock.notify.assert_called_once_with(title="T", message="M", severity="error", extra="v")
        tg_mock.notify.assert_called_once_with(title="T", message="M", severity="error", extra="v")


# ---------------------------------------------------------------------------
# BotSpotNotificationProvider (botspot.py)
# ---------------------------------------------------------------------------


class TestBotSpotNotificationProvider:
    def test_init_and_server_validation(self, monkeypatch):
        monkeypatch.delenv("BOTSPOT_COMMUNICATIONS_MCP_URL", raising=False)
        monkeypatch.delenv("BOTSPOT_COMMUNICATIONS_MCP_TOKEN", raising=False)
        monkeypatch.delenv("BOTSPOT_COMMUNICATIONS_MCP_RENEW_URL", raising=False)

        provider = BotSpotNotificationProvider()
        with pytest.raises(ValueError, match="URL and token are required"):
            provider._server()

        monkeypatch.setenv("BOTSPOT_COMMUNICATIONS_MCP_URL", "https://mcp.botspot.trade")
        monkeypatch.setenv("BOTSPOT_COMMUNICATIONS_MCP_TOKEN", "tok-123")
        monkeypatch.setenv("BOTSPOT_COMMUNICATIONS_MCP_RENEW_URL", "https://mcp.botspot.trade/renew")

        p2 = BotSpotNotificationProvider()
        server = p2._server()
        assert server.name == "botspot_communications"
        assert server.url == "https://mcp.botspot.trade"
        assert server.auth_token_env == "BOTSPOT_COMMUNICATIONS_MCP_TOKEN"
        assert server.auth_token_refresh_url == "https://mcp.botspot.trade/renew"

    def test_structured_and_attachment_payload(self):
        assert BotSpotNotificationProvider._structured({"structuredContent": {"id": "1"}}) == {"id": "1"}
        with pytest.raises(RuntimeError, match="no structured content"):
            BotSpotNotificationProvider._structured({"structuredContent": "not-a-dict"})

        with pytest.raises(ValueError, match="filename is required"):
            BotSpotNotificationProvider._attachment_payload({"filename": "   ", "content": b"x"})

        with pytest.raises(ValueError, match="bytes or a string"):
            BotSpotNotificationProvider._attachment_payload({"filename": "a.txt", "content": 123})

        bytes_att = BotSpotNotificationProvider._attachment_payload(
            {"filename": "a.bin", "content": b"abc", "content_type": "text/plain"}
        )
        assert bytes_att == {
            "filename": "a.bin",
            "contentType": "text/plain",
            "contentBase64": base64.b64encode(b"abc").decode("ascii"),
        }

        valid_b64 = base64.b64encode(b"hello").decode("ascii")
        b64_att = BotSpotNotificationProvider._attachment_payload(
            {"filename": "b.bin", "content": valid_b64, "contentType": "application/pdf"}
        )
        assert b64_att["contentBase64"] == valid_b64
        assert b64_att["contentType"] == "application/pdf"

        plain_att = BotSpotNotificationProvider._attachment_payload(
            {"filename": "c.txt", "content": "plain text not base64!"}
        )
        assert plain_att["contentType"] == "application/octet-stream"
        assert base64.b64decode(plain_att["contentBase64"]) == b"plain text not base64!"

    def test_send_email_validation_success_and_failures(self, monkeypatch):
        monkeypatch.setenv("BOTSPOT_COMMUNICATIONS_MCP_TOKEN", "tok")
        provider = BotSpotNotificationProvider(url="https://mcp.botspot.trade")

        # Unsupported kwargs
        r_kw = provider.send_email(to=["a@b.com"], subject="S", text="T", idempotency_key="k1", cc="x@y.com")
        assert r_kw.ok is False and r_kw.skipped is True
        assert "unsupported BotSpot email field(s): cc" in (r_kw.reason or "")

        # Missing idempotency key
        r_no_idem = provider.send_email(to=["a@b.com"], subject="S", text="T")
        assert r_no_idem.ok is False and r_no_idem.skipped is True
        assert "idempotency key" in (r_no_idem.reason or "")

        # Success with attachments
        calls = []

        def fake_call(server, tool_name, arguments):
            calls.append((tool_name, arguments))
            if tool_name == "upload_email_attachment":
                return {"structuredContent": {"handle": "h-123"}}
            return {"structuredContent": {"id": "sent-1"}}

        monkeypatch.setattr("lumibot.components.notifications.botspot.call_mcp_tool", fake_call)
        r_ok = provider.send_email(
            to=["a@b.com"],
            subject="Report",
            text="Hi",
            html="<p>Hi</p>",
            attachments=[{"filename": "f.txt", "content": b"data"}],
            idempotency_key="idem-1",
        )
        assert r_ok.ok is True
        assert r_ok.payload == {"id": "sent-1"}
        assert calls[0][0] == "upload_email_attachment"
        assert calls[1][0] == "send_email"
        assert calls[1][1]["attachmentHandles"] == ["h-123"]

        # Upload missing handle -> RuntimeError caught
        monkeypatch.setattr(
            "lumibot.components.notifications.botspot.call_mcp_tool",
            lambda server, tool, args: {"structuredContent": {"handle": ""}},
        )
        r_bad_handle = provider.send_email(
            to=["a@b.com"],
            subject="Report",
            text="Hi",
            attachments=[{"filename": "f.txt", "content": b"data"}],
            idempotency_key="idem-2",
        )
        assert r_bad_handle.ok is False
        assert "RuntimeError" in (r_bad_handle.reason or "")

        # Missing token -> ValueError caught
        monkeypatch.delenv("BOTSPOT_COMMUNICATIONS_MCP_TOKEN", raising=False)
        r_no_tok = provider.send_email(to=["a@b.com"], subject="Report", text="Hi", idempotency_key="idem-3")
        assert r_no_tok.ok is False
        assert "ValueError" in (r_no_tok.reason or "")

    def test_notify_and_read_methods(self, monkeypatch):
        monkeypatch.setenv("BOTSPOT_COMMUNICATIONS_MCP_TOKEN", "tok")
        provider = BotSpotNotificationProvider(url="https://mcp.botspot.trade")

        # Missing recipient
        r_no_to = provider.notify(title="Hi", message="Body", severity="warning")
        assert r_no_to.ok is False and r_no_to.skipped is True
        assert r_no_to.reason == "email recipient is required"

        calls = []

        def fake_call(server, tool_name, arguments):
            calls.append((tool_name, arguments))
            return {"structuredContent": {"tool": tool_name, "args": arguments}}

        monkeypatch.setattr("lumibot.components.notifications.botspot.call_mcp_tool", fake_call)

        # notify with string `to`
        r_str = provider.notify(title="Hi", message="Body", to="a@b.com", idempotency_key="k1")
        assert r_str.ok is True
        assert calls[-1][1]["to"] == ["a@b.com"]

        # notify with list `to`
        r_list = provider.notify(title="Hi", message="Body", to=["a@b.com", "c@d.com"], idempotency_key="k2")
        assert r_list.ok is True
        assert calls[-1][1]["to"] == ["a@b.com", "c@d.com"]

        assert provider.list_sent(limit=10)["tool"] == "list_sent_emails"
        assert provider.get_sent("m1")["args"] == {"messageId": "m1"}
        assert provider.get_status("m2")["args"] == {"messageId": "m2"}


# ---------------------------------------------------------------------------
# ResendNotificationProvider (resend.py)
# ---------------------------------------------------------------------------


class TestResendNotificationProvider:
    def test_headers_and_retry_delay(self, monkeypatch):
        monkeypatch.delenv("RESEND_API_KEY", raising=False)
        monkeypatch.delenv("RESEND_FROM_EMAIL", raising=False)
        p = ResendNotificationProvider()
        with pytest.raises(ValueError, match="RESEND_API_KEY is required"):
            p._headers()

        p_ok = ResendNotificationProvider(api_key="rk_123", from_address="bot@example.com")
        assert p_ok._headers()["Authorization"] == "Bearer rk_123"

        assert ResendNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "1.5"})) == 1.5
        assert ResendNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "-5"})) == 0.0
        assert ResendNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "999"})) == 60.0
        assert ResendNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "bad"})) == 0.0
        assert ResendNotificationProvider._retry_delay(_make_response(headers={})) == 0.0

    def test_request_retry_semantics(self, monkeypatch):
        p = ResendNotificationProvider(api_key="rk_123", from_address="bot@example.com")
        sleeps = []
        monkeypatch.setattr("lumibot.components.notifications.resend.time.sleep", lambda s: sleeps.append(s))

        # GET retries once on 429 then succeeds
        get_responses = iter(
            [
                _make_response(429, headers={"Retry-After": "0.25"}),
                _make_response(200, json_data={"data": []}),
            ]
        )
        monkeypatch.setattr("lumibot.components.notifications.resend.requests.get", lambda *a, **kw: next(get_responses))
        resp = p._request("GET", "/emails")
        assert resp.status_code == 200
        assert sleeps == [0.25]

        # GET 500 twice returns second 500
        sleeps.clear()
        get_500 = iter([_make_response(500), _make_response(502)])
        monkeypatch.setattr("lumibot.components.notifications.resend.requests.get", lambda *a, **kw: next(get_500))
        resp_502 = p._request("GET", "/emails")
        assert resp_502.status_code == 502
        assert len(sleeps) == 1

        # POST without idempotency key does NOT retry on 500
        sleeps.clear()
        post_calls = []

        def fake_post(*a, **kw):
            post_calls.append(kw)
            return _make_response(500)

        monkeypatch.setattr("lumibot.components.notifications.resend.requests.post", fake_post)
        resp_no_retry = p._request("POST", "/emails", payload={"a": 1})
        assert resp_no_retry.status_code == 500
        assert len(post_calls) == 1
        assert sleeps == []

        # POST with idempotency key retries once on 503 and sends Idempotency-Key header
        post_calls.clear()
        post_seq = iter([_make_response(503, headers={"Retry-After": "0.1"}), _make_response(200, json_data={"id": "e1"})])

        def fake_post_retry(*a, **kw):
            post_calls.append(kw)
            return next(post_seq)

        monkeypatch.setattr("lumibot.components.notifications.resend.requests.post", fake_post_retry)
        resp_ok = p._request("POST", "/emails", payload={"a": 1}, idempotency_key="k-1")
        assert resp_ok.status_code == 200
        assert len(post_calls) == 2
        assert post_calls[0]["headers"]["Idempotency-Key"] == "k-1"
        assert sleeps == [0.1]

    def test_send_email_validation_success_and_errors(self, monkeypatch):
        monkeypatch.delenv("RESEND_API_KEY", raising=False)
        monkeypatch.delenv("RESEND_FROM_EMAIL", raising=False)

        # Missing credentials
        p_missing = ResendNotificationProvider()
        r1 = p_missing.send_email(to=["a@b.com"], subject="S", text="T")
        assert r1.ok is False and r1.skipped is True

        p = ResendNotificationProvider(api_key="rk_1", from_address="from@example.com")

        # Missing both text and html
        r2 = p.send_email(to=["a@b.com"], subject="S")
        assert r2.ok is False and r2.skipped is True
        assert "text or html" in (r2.reason or "")

        # Invalid idempotency key length (empty and >256)
        r3 = p.send_email(to=["a@b.com"], subject="S", text="T", idempotency_key="")
        assert r3.ok is False and r3.skipped is True
        r4 = p.send_email(to=["a@b.com"], subject="S", text="T", idempotency_key="x" * 257)
        assert r4.ok is False and r4.skipped is True

        # Reserved kwargs
        r5 = p.send_email(to=["a@b.com"], subject="S", text="T", **{"from": "evil@x.com"})
        assert r5.ok is False and r5.skipped is True
        assert "reserved Resend field" in (r5.reason or "")

        # Success with text, html, attachments, and extra kwargs
        captured = {}

        def fake_post(url, headers=None, json=None, timeout=None):
            captured["url"] = url
            captured["headers"] = headers
            captured["json"] = json
            return _make_response(200, json_data={"id": "em_1"})

        monkeypatch.setattr("lumibot.components.notifications.resend.requests.post", fake_post)
        r_ok = p.send_email(
            to=["a@b.com"],
            subject="Hello",
            text="Plain",
            html="<b>HTML</b>",
            attachments=[{"filename": "a.txt", "content": "YWJj"}],
            idempotency_key="k-ok",
            reply_to="r@b.com",
        )
        assert r_ok.ok is True
        assert r_ok.payload == {"id": "em_1"}
        assert captured["json"]["reply_to"] == "r@b.com"
        assert captured["json"]["attachments"] == [{"filename": "a.txt", "content": "YWJj"}]

        # Success with empty response body
        monkeypatch.setattr(
            "lumibot.components.notifications.resend.requests.post",
            lambda *a, **kw: _make_response(200, content=b""),
        )
        r_empty = p.send_email(to=["a@b.com"], subject="Hello", html="<p>Hi</p>")
        assert r_empty.ok is True
        assert r_empty.payload == {}

        # HTTP 400 error includes status code in reason
        monkeypatch.setattr(
            "lumibot.components.notifications.resend.requests.post",
            lambda *a, **kw: _make_response(400),
        )
        r_http = p.send_email(to=["a@b.com"], subject="Hello", text="T")
        assert r_http.ok is False
        assert r_http.reason == "resend request failed with status 400"

        # Network exception without response
        def raise_conn(*a, **kw):
            raise requests.ConnectionError("offline")

        monkeypatch.setattr("lumibot.components.notifications.resend.requests.post", raise_conn)
        r_net = p.send_email(to=["a@b.com"], subject="Hello", text="T")
        assert r_net.ok is False
        assert r_net.reason == "resend request failed"

    def test_notify_and_all_read_endpoints(self, monkeypatch):
        p = ResendNotificationProvider(api_key="rk_1", from_address="from@example.com")

        # notify missing `to`
        r_no_to = p.notify(title="Hi", message="Body")
        assert r_no_to.ok is False and r_no_to.skipped is True

        # notify string & list `to`
        monkeypatch.setattr(
            "lumibot.components.notifications.resend.requests.post",
            lambda *a, **kw: _make_response(200, json_data={"id": "em_2"}),
        )
        assert p.notify(title="Hi", message="Body", to="a@b.com").ok is True
        assert p.notify(title="Hi", message="Body", to=["a@b.com"]).ok is True

        # GET endpoints
        calls = []

        def fake_get(url, headers=None, params=None, timeout=None):
            calls.append((url, params))
            return _make_response(200, json_data={"url": url, "params": params})

        monkeypatch.setattr("lumibot.components.notifications.resend.requests.get", fake_get)
        assert p.list_sent(limit=10, after="a1")["params"] == {"limit": 10, "after": "a1"}
        assert p.get_sent("e1")["url"].endswith("/emails/e1")
        assert p.get_status("e1")["url"].endswith("/emails/e1")
        assert p.list_received(limit=5, before="b1")["params"] == {"limit": 5, "before": "b1"}
        assert p.get_received("r1")["url"].endswith("/emails/receiving/r1")
        assert p.list_received_attachments("r1")["url"].endswith("/emails/receiving/r1/attachments")
        assert p.get_received_attachment("r1", "att1")["url"].endswith("/emails/receiving/r1/attachments/att1")

        # Empty content on GET returns {}
        monkeypatch.setattr(
            "lumibot.components.notifications.resend.requests.get",
            lambda *a, **kw: _make_response(200, content=b""),
        )
        assert p.get_sent("e2") == {}


# ---------------------------------------------------------------------------
# SlackNotificationProvider (slack.py)
# ---------------------------------------------------------------------------


class TestSlackNotificationProvider:
    def test_headers_payload_and_retry_delay(self, monkeypatch):
        monkeypatch.delenv("SLACK_BOT_TOKEN", raising=False)
        monkeypatch.delenv("SLACK_CHANNEL_ID", raising=False)
        p = SlackNotificationProvider()
        with pytest.raises(ValueError, match="SLACK_BOT_TOKEN is required"):
            p._headers()

        p_ok = SlackNotificationProvider(bot_token="xoxb-1", default_channel="C1")
        assert p_ok._headers()["Authorization"] == "Bearer xoxb-1"

        assert SlackNotificationProvider._payload(_make_response(200, json_data={"ok": True, "ts": "1"})) == {
            "ok": True,
            "ts": "1",
        }
        with pytest.raises(ValueError, match="channel_not_found"):
            SlackNotificationProvider._payload(_make_response(200, json_data={"ok": False, "error": "channel_not_found"}))
        with pytest.raises(ValueError, match="slack request failed"):
            SlackNotificationProvider._payload(_make_response(200, content=b""))

        assert SlackNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "2"})) == 2.0
        assert SlackNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "-1"})) == 0.0
        assert SlackNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "120"})) == 60.0
        assert SlackNotificationProvider._retry_delay(_make_response(headers={"Retry-After": "nan_str"})) == 0.0

    def test_request_retry_send_and_read_methods(self, monkeypatch):
        p = SlackNotificationProvider(bot_token="xoxb-1", default_channel="C1")
        sleeps = []
        monkeypatch.setattr("lumibot.components.notifications.slack.time.sleep", lambda s: sleeps.append(s))

        # 429 retry on POST then success
        post_seq = iter(
            [
                _make_response(429, headers={"Retry-After": "0.5"}),
                _make_response(200, json_data={"ok": True, "channel": "C1", "ts": "10.1"}),
            ]
        )
        monkeypatch.setattr("lumibot.components.notifications.slack.requests.post", lambda *a, **kw: next(post_seq))
        res = p.send_message("hello", thread_ts="10.0", blocks=[{"type": "section"}])
        assert res["ts"] == "10.1"
        assert sleeps == [0.5]

        # 429 twice returns second 429 response
        sleeps.clear()
        get_429 = iter([_make_response(429, headers={"Retry-After": "0.1"}), _make_response(429)])
        monkeypatch.setattr("lumibot.components.notifications.slack.requests.get", lambda *a, **kw: next(get_429))
        r429 = p._request("GET", "conversations.list")
        assert r429.status_code == 429
        assert sleeps == [0.1]

        # Missing channel raises ValueError (clear inherited env var first)
        monkeypatch.delenv("SLACK_CHANNEL_ID", raising=False)
        p_no_ch = SlackNotificationProvider(bot_token="xoxb-1", default_channel=None)
        with pytest.raises(ValueError, match="Slack channel is required"):
            p_no_ch.send_message("hi")
        with pytest.raises(ValueError, match="Slack channel is required"):
            p_no_ch.list_messages()

        # list_messages, list_channels (with and without cursor), get_message, list_thread
        seen = []

        def fake_get(url, headers=None, params=None, timeout=None):
            seen.append((url, params))
            if url.endswith("conversations.history") and params.get("inclusive"):
                if params.get("oldest") == "1.0":
                    return _make_response(200, json_data={"ok": True, "messages": [{"ts": "1.0", "text": "found"}]})
                if params.get("oldest") == "2.0":
                    return _make_response(200, json_data={"ok": True, "messages": [{"ts": "9.9"}]})
                return _make_response(200, json_data={"ok": True, "messages": []})
            return _make_response(200, json_data={"ok": True, "params": params})

        monkeypatch.setattr("lumibot.components.notifications.slack.requests.get", fake_get)

        assert p.list_messages(limit=5, cursor="cur1", oldest="0", latest="9")["ok"] is True
        assert p.list_channels(limit=50)["params"] == {"limit": 50, "types": "public_channel,private_channel"}
        assert p.list_channels(limit=50, cursor="c2")["params"]["cursor"] == "c2"
        assert p.get_message("1.0") == {"ts": "1.0", "text": "found"}
        with pytest.raises(LookupError):
            p.get_message("2.0")
        with pytest.raises(LookupError):
            p.get_message("3.0")
        assert p.list_thread("1.0", limit=10, cursor="tc1")["ok"] is True

    def test_notify_success_and_failures(self, monkeypatch):
        p = SlackNotificationProvider(bot_token="xoxb-1", default_channel="C1")
        monkeypatch.setattr(
            "lumibot.components.notifications.slack.requests.post",
            lambda *a, **kw: _make_response(200, json_data={"ok": True, "ts": "1.1"}),
        )
        ok = p.notify(title="Trade", message="Filled", severity="info")
        assert ok.ok is True
        assert ok.payload["ts"] == "1.1"

        # Slack API error (ValueError)
        monkeypatch.setattr(
            "lumibot.components.notifications.slack.requests.post",
            lambda *a, **kw: _make_response(200, json_data={"ok": False, "error": "invalid_auth"}),
        )
        err_val = p.notify(title="Trade", message="Filled")
        assert err_val.ok is False
        assert "ValueError" in (err_val.reason or "")

        # Network error (RequestException)
        def raise_req(*a, **kw):
            raise requests.Timeout("timed out")

        monkeypatch.setattr("lumibot.components.notifications.slack.requests.post", raise_req)
        err_req = p.notify(title="Trade", message="Filled")
        assert err_req.ok is False
        assert "Timeout" in (err_req.reason or "")


# ---------------------------------------------------------------------------
# TelegramNotificationProvider (telegram.py)
# ---------------------------------------------------------------------------


class TestTelegramNotificationProvider:
    def test_missing_credentials_skips(self, monkeypatch):
        monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
        monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
        p = TelegramNotificationProvider()
        res = p.notify(title="Alert", message="Msg", severity="warning")
        assert res.ok is False
        assert res.skipped is True
        assert "TELEGRAM_BOT_TOKEN" in (res.reason or "")

    def test_notify_success_empty_and_invalid_json(self, monkeypatch):
        p = TelegramNotificationProvider(bot_token="123:abc", chat_id="999", parse_mode="Markdown")
        captured = {}

        def fake_post(url, json=None, timeout=None):
            captured["url"] = url
            captured["json"] = json
            return _make_response(200, json_data={"ok": True, "result": {"message_id": 42}})

        monkeypatch.setattr("lumibot.components.notifications.telegram.requests.post", fake_post)
        res = p.notify(title="Fill", message="Bought SPY", severity="info", disable_notification=True)
        assert res.ok is True
        assert res.payload["result"]["message_id"] == 42
        assert captured["url"] == "https://api.telegram.org/bot123:abc/sendMessage"
        assert captured["json"]["parse_mode"] == "Markdown"
        assert captured["json"]["disable_notification"] is True

        # Empty response content
        monkeypatch.setattr(
            "lumibot.components.notifications.telegram.requests.post",
            lambda *a, **kw: _make_response(200, content=b""),
        )
        p_plain = TelegramNotificationProvider(bot_token="123:abc", chat_id="999")
        res_empty = p_plain.notify(title="Fill", message="Done")
        assert res_empty.ok is True
        assert res_empty.payload == {}

        # Invalid JSON response
        monkeypatch.setattr(
            "lumibot.components.notifications.telegram.requests.post",
            lambda *a, **kw: _make_response(200, content=b"not-json", json_error=ValueError("bad json")),
        )
        res_bad_json = p_plain.notify(title="Fill", message="Done")
        assert res_bad_json.ok is True
        assert res_bad_json.payload == {}

    def test_notify_request_errors(self, monkeypatch):
        p = TelegramNotificationProvider(bot_token="123:abc", chat_id="999")

        # HTTP status error
        monkeypatch.setattr(
            "lumibot.components.notifications.telegram.requests.post",
            lambda *a, **kw: _make_response(429),
        )
        res_429 = p.notify(title="Fill", message="Rate limited")
        assert res_429.ok is False
        assert res_429.skipped is False
        assert res_429.reason == "telegram request failed with status 429"

        # Connection error without response
        def raise_conn(*a, **kw):
            raise requests.ConnectionError("no network")

        monkeypatch.setattr("lumibot.components.notifications.telegram.requests.post", raise_conn)
        res_conn = p.notify(title="Fill", message="Offline")
        assert res_conn.ok is False
        assert res_conn.reason == "telegram request failed"
