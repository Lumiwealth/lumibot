"""Coverage gap tests for Webull and Kalshi brokers, events, and helpers."""

from __future__ import annotations

import json
import os
import sys
import threading
import types
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519

from lumibot.brokers.kalshi import Kalshi, _parse_balances
from lumibot.brokers.webull import Webull, WebullPlacementUncertain
from lumibot.brokers.webull_events import WebullOrderEvents
from lumibot.entities import Asset, Order, Position
from lumibot.tools.kalshi_client import KalshiAPIError, KalshiClient, config_bool, decimal_value
from lumibot.tools.webull_helpers import (
    WebullAPIError,
    _format_api_error,
    _token_directory,
    make_client,
    paper_mode,
    positive_value,
    require_number,
)


# ---------------------------------------------------------------------------
# Helpers / fixtures
# ---------------------------------------------------------------------------


def _make_fake_webull_sdk(monkeypatch, *, init_error=None):
    """Install lightweight fake webull.* and grpc modules into sys.modules."""
    webull_pkg = types.ModuleType("webull")
    core_pkg = types.ModuleType("webull.core")
    core_client = types.ModuleType("webull.core.client")
    core_auth = types.ModuleType("webull.core.auth")
    core_algo = types.ModuleType("webull.core.auth.algorithm")
    data_pkg = types.ModuleType("webull.data")
    data_client = types.ModuleType("webull.data.data_client")
    trade_pkg = types.ModuleType("webull.trade")
    trade_client = types.ModuleType("webull.trade.trade_client")
    events_pkg = types.ModuleType("webull.trade.events")
    events_pb2 = types.ModuleType("webull.trade.events.events_pb2")
    events_pb2_grpc = types.ModuleType("webull.trade.events.events_pb2_grpc")
    sig_mod = types.ModuleType("webull.trade.events.signature_composer")

    class FakeApiClient:
        def __init__(self, key, secret, region, **kwargs):
            self.key = key
            self.secret = secret
            self.region = region
            self.kwargs = kwargs
            self.endpoints = {}
            self.token_dir = None

        def add_endpoint(self, region, host):
            self.endpoints[region] = host

        def set_token_dir(self, path):
            self.token_dir = path

        def set_logger(self, logger):
            self.logger = logger

        def set_stream_logger(self, **kwargs):
            self.stream_logger = kwargs

    class FakeTradeClient:
        def __init__(self, api):
            if init_error is not None:
                raise init_error
            self.api = api

    class FakeDataClient:
        def __init__(self, api):
            if init_error is not None:
                raise init_error
            self.api = api

    core_client.ApiClient = FakeApiClient
    trade_client.TradeClient = FakeTradeClient
    data_client.DataClient = FakeDataClient
    core_algo.sha_hmac256_new = object()

    events_pb2.SubscribeSuccess = 1
    events_pb2.AuthError = 2
    events_pb2.NumOfConnExceed = 3
    events_pb2.SubscribeExpired = 4
    events_pb2.SubscribeRequest = lambda **kw: types.SimpleNamespace(**kw)
    sig_mod.calc_signature = lambda key, secret, req, algo: ("sig", [("x-sig", "ok")])

    mods = {
        "webull": webull_pkg,
        "webull.core": core_pkg,
        "webull.core.client": core_client,
        "webull.core.auth": core_auth,
        "webull.core.auth.algorithm": core_algo,
        "webull.data": data_pkg,
        "webull.data.data_client": data_client,
        "webull.trade": trade_pkg,
        "webull.trade.trade_client": trade_client,
        "webull.trade.events": events_pkg,
        "webull.trade.events.events_pb2": events_pb2,
        "webull.trade.events.events_pb2_grpc": events_pb2_grpc,
        "webull.trade.events.signature_composer": sig_mod,
    }
    for name, mod in mods.items():
        monkeypatch.setitem(sys.modules, name, mod)
    return events_pb2, events_pb2_grpc


def _make_fake_grpc(monkeypatch, replies_factory):
    grpc_mod = types.ModuleType("grpc")

    class FakeStatusCode:
        UNAUTHENTICATED = "UNAUTHENTICATED"
        PERMISSION_DENIED = "PERMISSION_DENIED"
        UNAVAILABLE = "UNAVAILABLE"

    class FakeRpcError(Exception):
        def __init__(self, code):
            super().__init__(str(code))
            self._code = code

        def code(self):
            return self._code

    channels = []

    class FakeChannel:
        def __init__(self, target, creds):
            self.target = target
            self.creds = creds
            self.closed = False
            channels.append(self)

        def close(self):
            self.closed = True

    grpc_mod.StatusCode = FakeStatusCode
    grpc_mod.RpcError = FakeRpcError
    grpc_mod.ssl_channel_credentials = lambda: "creds"
    grpc_mod.secure_channel = lambda target, creds: FakeChannel(target, creds)

    class FakeStub:
        def __init__(self, channel):
            self.channel = channel

        def Subscribe(self, request, metadata=None):
            return replies_factory(self.channel, request, metadata)

    monkeypatch.setitem(sys.modules, "grpc", grpc_mod)
    return grpc_mod, FakeStub, channels


def _resp(payload, status_code=200):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = payload
    resp.raise_for_status.return_value = None
    return resp


def _make_webull_broker(
    *,
    account_id="ACC123",
    paper=True,
    data_source=None,
    account_class="CASH",
    trading_client=None,
):
    client = trading_client if trading_client is not None else MagicMock()
    if trading_client is None:
        client.account_v2.get_account_list.return_value = _resp(
            [{"account_id": account_id, "account_class": account_class}]
        )
    if data_source is None:
        data_source = MagicMock()
        data_source.futures_contract.return_value = {
            "last_trading_date": "2026-12-18",
            "size": "50",
        }
    broker = Webull(
        {"APP_KEY": "key", "APP_SECRET": "secret", "ACCOUNT_ID": account_id, "PAPER": paper},
        data_source=data_source,
        connect_stream=False,
        trading_client=client,
        start_orders_thread=False,
    )
    broker._webull_data = data_source
    return broker, client


def _ed25519_pem():
    key = ed25519.Ed25519PrivateKey.generate()
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


def _make_kalshi_broker(*, config=None, client=None, data_source=None):
    if client is None:
        client = MagicMock()
        client.base_url = "https://external-api.demo.kalshi.co"
        client.is_demo = True
        client.api_key_id = "key-123"
    broker = Kalshi(
        config=config or {},
        data_source=data_source,
        client=client,
        connect_stream=False,
    )
    broker._kalshi_data = MagicMock()
    broker._kalshi_data._validate_asset.return_value = None
    broker._kalshi_data._market.return_value = {
        "ticker": "KXTEST-1",
        "status": "active",
        "price_ranges": [{"start": "0.01", "end": "0.99", "step": "0.01"}],
    }
    return broker, client


# ===========================================================================
# 1. lumibot/brokers/webull_events.py
# ===========================================================================


class TestWebullOrderEvents:
    def test_events_targets_paper_and_live(self):
        paper_ev = WebullOrderEvents("k", "s", "acc", paper=True)
        live_ev = WebullOrderEvents("k", "s", "acc", paper=False)
        assert "sandbox" in paper_ev._target
        assert "sandbox" not in live_ev._target

    def test_events_subscribe_success_payloads_and_auth_error(self, monkeypatch):
        events_pb2, events_pb2_grpc = _make_fake_webull_sdk(monkeypatch)
        states = []
        observations = []

        def replies_factory(channel, request, metadata):
            return [
                types.SimpleNamespace(eventType=events_pb2.SubscribeSuccess, payload=""),
                types.SimpleNamespace(eventType=0, payload=json.dumps({"client_order_id": "o1"})),
                types.SimpleNamespace(eventType=0, payload="[1, 2, 3]"),
                types.SimpleNamespace(eventType=0, payload="{not-json"),
                types.SimpleNamespace(eventType=events_pb2.AuthError, payload=""),
            ]

        _, FakeStub, channels = _make_fake_grpc(monkeypatch, replies_factory)
        events_pb2_grpc.EventServiceStub = FakeStub

        ev = WebullOrderEvents("k", "s", "acc", paper=True)
        ev.run(observations.append, states.append)

        assert states == ["connecting", "acknowledged", "authentication_failed"]
        assert observations == [{"client_order_id": "o1"}]
        assert channels[0].closed is True

    def test_events_expired_recovers_then_stops_mid_stream(self, monkeypatch):
        events_pb2, events_pb2_grpc = _make_fake_webull_sdk(monkeypatch)
        states = []
        observations = []
        ev = WebullOrderEvents("k", "s", "acc", paper=False)
        attempt = {"n": 0}

        def replies_factory(channel, request, metadata):
            attempt["n"] += 1
            if attempt["n"] == 1:
                return [
                    types.SimpleNamespace(eventType=events_pb2.NumOfConnExceed, payload=""),
                ]

            def gen():
                yield types.SimpleNamespace(eventType=events_pb2.SubscribeSuccess, payload="")
                ev.close()
                yield types.SimpleNamespace(eventType=0, payload=json.dumps({"ignored": True}))

            return gen()

        _, FakeStub, channels = _make_fake_grpc(monkeypatch, replies_factory)
        events_pb2_grpc.EventServiceStub = FakeStub
        monkeypatch.setattr(ev._stop, "wait", lambda delay: False)

        ev.run(observations.append, states.append)

        assert states == ["connecting", "recovering", "connecting", "acknowledged", "stopped"]
        assert observations == []
        assert len(channels) == 2 and all(c.closed for c in channels)

    def test_events_rpc_errors_auth_and_transient(self, monkeypatch):
        events_pb2, events_pb2_grpc = _make_fake_webull_sdk(monkeypatch)
        states = []
        ev = WebullOrderEvents("k", "s", "acc", paper=True)
        attempt = {"n": 0}

        def replies_factory(channel, request, metadata):
            attempt["n"] += 1
            if attempt["n"] == 1:
                raise grpc_mod.RpcError(grpc_mod.StatusCode.UNAVAILABLE)
            raise grpc_mod.RpcError(grpc_mod.StatusCode.UNAUTHENTICATED)

        grpc_mod, FakeStub, _ = _make_fake_grpc(monkeypatch, replies_factory)
        events_pb2_grpc.EventServiceStub = FakeStub
        monkeypatch.setattr(ev._stop, "wait", lambda delay: False)

        ev.run(lambda p: None, states.append)
        assert states == ["connecting", "recovering", "connecting", "authentication_failed"]

    def test_events_stop_before_channel_and_close_with_none(self, monkeypatch):
        events_pb2, events_pb2_grpc = _make_fake_webull_sdk(monkeypatch)
        _, FakeStub, channels = _make_fake_grpc(monkeypatch, lambda *a: [])
        events_pb2_grpc.EventServiceStub = FakeStub

        ev = WebullOrderEvents("k", "s", "acc", paper=True)
        ev.close()  # _channel is None
        states = []

        # Trigger stop inside the loop right after on_state("connecting")
        ev2 = WebullOrderEvents("k", "s", "acc", paper=True)

        def on_state(s):
            states.append(s)
            if s == "connecting":
                ev2.close()

        ev2.run(lambda p: None, on_state)
        assert states == ["connecting", "stopped"]
        assert channels == []


# ===========================================================================
# 2. lumibot/tools/webull_helpers.py
# ===========================================================================


class TestWebullHelpersGaps:
    def test_make_client_import_error(self, monkeypatch):
        real_import = __import__

        def blocked_import(name, *args, **kwargs):
            if name.startswith("webull"):
                raise ImportError("no webull")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr("builtins.__import__", blocked_import)
        with pytest.raises(ImportError, match="webull"):
            make_client({"APP_KEY": "k", "APP_SECRET": "s"}, trading=True)

    def test_make_client_missing_credentials_and_init_error(self, monkeypatch, tmp_path):
        _make_fake_webull_sdk(monkeypatch)
        with pytest.raises(ValueError, match="APP_KEY"):
            make_client({"APP_KEY": "", "APP_SECRET": "s"}, trading=True)

        token_dir = tmp_path / "tok"
        token_dir.mkdir(mode=0o700)
        # Ensure parents under tmp_path don't fail the parent-dir permission check
        _make_fake_webull_sdk(monkeypatch, init_error=RuntimeError("boom"))
        with patch("lumibot.tools.webull_helpers._token_directory", return_value=token_dir):
            with pytest.raises(WebullAPIError, match="client initialization"):
                make_client(
                    {"APP_KEY": "k", "APP_SECRET": "s", "PAPER": False, "TOKEN_DIR": str(token_dir)},
                    trading=False,
                )

    def test_token_directory_security_validations(self, monkeypatch, tmp_path):
        # 1. Mode too permissive (0o755)
        bad_mode = tmp_path / "bad_mode"
        bad_mode.mkdir(mode=0o755)
        os.chmod(bad_mode, 0o755)
        with pytest.raises(ValueError, match="private directory"):
            _token_directory(str(bad_mode), True, "k")

        # 2. Wrong UID on directory
        good_dir = tmp_path / "good_dir"
        good_dir.mkdir(mode=0o700)
        os.chmod(good_dir, 0o700)
        monkeypatch.setattr(os, "getuid", lambda: -99999)
        with pytest.raises(ValueError, match="owned by the current user"):
            _token_directory(str(good_dir), True, "k")
        monkeypatch.undo()

        # 3. World-writable parent without sticky bit
        parent_dir = tmp_path / "parent_open"
        parent_dir.mkdir(mode=0o777)
        os.chmod(parent_dir, 0o777)
        child_dir = parent_dir / "priv"
        child_dir.mkdir(mode=0o700)
        os.chmod(child_dir, 0o700)
        with pytest.raises(ValueError, match="protected parent"):
            _token_directory(str(child_dir), True, "k")
        os.chmod(parent_dir, 0o700)

        # 4. Parent owned by another non-root user
        real_stat = Path.stat
        resolved_parent = parent_dir.resolve()

        def fake_stat(self_path, *args, **kwargs):
            st = real_stat(self_path, *args, **kwargs)
            if self_path == resolved_parent:
                return types.SimpleNamespace(st_mode=0o40700, st_uid=999999)
            return st

        monkeypatch.setattr(Path, "stat", fake_stat)
        with pytest.raises(ValueError, match="protected parent"):
            _token_directory(str(child_dir), True, "k")
        monkeypatch.undo()

        # 5. token.txt is a symlink (not regular file)
        tok_link = child_dir / "token.txt"
        target_file = tmp_path / "real.txt"
        target_file.write_text("x")
        tok_link.symlink_to(target_file)
        with pytest.raises(ValueError, match="private regular file"):
            _token_directory(str(child_dir), True, "k")
        tok_link.unlink()

        # 6. token.txt has hard link (st_nlink != 1)
        tok_file = child_dir / "token.txt"
        tok_file.write_text("x")
        hard_link = child_dir / "token_hard.txt"
        os.link(tok_file, hard_link)
        with pytest.raises(ValueError, match="private regular file"):
            _token_directory(str(child_dir), True, "k")

    def test_webull_helpers_misc_branches(self):
        assert paper_mode("no") is False
        with pytest.raises(ValueError):
            paper_mode("maybe")
        err = WebullAPIError("op", status=500, code="VALID_CODE")
        assert err.write_outcome_unknown is True
        err_resp = types.SimpleNamespace(response=types.SimpleNamespace(status_code=502))
        formatted = _format_api_error("op", err_resp)
        assert formatted.status == 502
        with pytest.raises(ValueError, match="finite"):
            require_number("nan", "price")
        with pytest.raises(ValueError, match="positive"):
            positive_value("0", "qty")


# ===========================================================================
# 3. lumibot/brokers/webull.py
# ===========================================================================


class TestWebullBrokerGaps:
    def test_trading_client_lazy_init(self, monkeypatch):
        fake_client = MagicMock()
        monkeypatch.setattr("lumibot.brokers.webull.make_client", lambda cfg, trading: fake_client)
        broker = Webull(
            {"APP_KEY": "k", "APP_SECRET": "s", "ACCOUNT_ID": "A1"},
            data_source=MagicMock(),
            connect_stream=False,
            trading_client=None,
            start_orders_thread=False,
        )
        assert broker.trading_client is fake_client

    def test_option_position_legs_validation_and_shapes(self):
        broker, _ = _make_webull_broker()

        def opt_leg(strike, right="CALL", exp="2026-12-18", mult="100", symbol="AAPL"):
            return {
                "instrument_type": "OPTION",
                "symbol": symbol,
                "option_expire_date": exp,
                "strike_price": str(strike),
                "option_type": right,
                "option_contract_multiplier": mult,
                "option_contract_deliverable": "100",
            }

        # Unrecognized shape
        with pytest.raises(ValueError, match="Unrecognized"):
            broker._option_position_legs({"symbol": "AAPL", "option_strategy": "CUSTOM", "legs": []}, Decimal(1))

        # Covered stock with inconsistent deliverables
        with pytest.raises(ValueError, match="deliverables"):
            broker._option_position_legs(
                {
                    "symbol": "AAPL",
                    "option_strategy": "COVERED_STOCK",
                    "legs": [
                        {"instrument_type": "EQUITY", "symbol": "AAPL"},
                        {**opt_leg(100), "option_contract_deliverable": "0"},
                    ],
                },
                Decimal(1),
            )

        # Calendar with same expiration -> error
        with pytest.raises(ValueError, match="Inconsistent contract terms"):
            broker._option_position_legs(
                {
                    "symbol": "AAPL",
                    "instrument_type": "OPTION",
                    "option_strategy": "CALENDAR",
                    "legs": [opt_leg(100, exp="2026-12-18"), opt_leg(100, exp="2026-12-18")],
                },
                Decimal(1),
            )

        # Straddle valid & invalid (different strikes)
        res = broker._option_position_legs(
            {
                "symbol": "AAPL",
                "instrument_type": "OPTION",
                "option_strategy": "STRADDLE",
                "legs": [opt_leg(100, right="CALL"), opt_leg(100, right="PUT")],
            },
            Decimal(2),
        )
        assert len(res) == 2 and all(q == Decimal(2) for _, q in res)

        with pytest.raises(ValueError, match="Inconsistent contract terms"):
            broker._option_position_legs(
                {
                    "symbol": "AAPL",
                    "instrument_type": "OPTION",
                    "option_strategy": "STRADDLE",
                    "legs": [opt_leg(100, right="CALL"), opt_leg(105, right="PUT")],
                },
                Decimal(1),
            )

        # Iron Condor invalid puts/calls count & invalid center/wings
        with pytest.raises(ValueError, match="Inconsistent contract terms"):
            broker._option_position_legs(
                {
                    "symbol": "AAPL",
                    "instrument_type": "OPTION",
                    "option_strategy": "IRON_CONDOR",
                    "legs": [opt_leg(90, "PUT"), opt_leg(95, "CALL"), opt_leg(100, "CALL"), opt_leg(105, "CALL")],
                },
                Decimal(-1),
            )
        with pytest.raises(ValueError, match="Inconsistent contract terms"):
            broker._option_position_legs(
                {
                    "symbol": "AAPL",
                    "instrument_type": "OPTION",
                    "option_strategy": "IRON_CONDOR",
                    "legs": [opt_leg(100, "PUT"), opt_leg(100, "PUT"), opt_leg(105, "CALL"), opt_leg(110, "CALL")],
                },
                Decimal(-1),
            )

        # Vertical with inconsistent strikes
        with pytest.raises(ValueError, match="Inconsistent contract terms"):
            broker._option_position_legs(
                {
                    "symbol": "AAPL",
                    "instrument_type": "OPTION",
                    "option_strategy": "VERTICAL",
                    "legs": [opt_leg(100, "CALL"), opt_leg(100, "CALL")],
                },
                Decimal(1),
            )

    def test_position_matching_pull_position_dated_future_and_read_asset(self):
        broker, client = _make_webull_broker()
        stock = Asset("AAPL")
        fut = Asset("ESZ6", asset_type="future", expiration=date(2026, 12, 18))
        assert broker._matches_position_asset(stock, fut) is False

        client.account_v2.get_account_position.return_value = _resp(
            [{"instrument_type": "EQUITY", "symbol": "AAPL", "quantity": "5"}]
        )
        pos = broker._pull_position("strat", stock)
        assert pos is not None and pos.quantity == Decimal(5)

        # _dated_future expiration mismatch
        with pytest.raises(ValueError, match="last trading date differs"):
            broker._dated_future(Asset("ESZ6", asset_type="future", expiration=date(2026, 12, 19)))

        # _read_asset with legs length != 1
        with pytest.raises(ValueError, match="exactly one provider leg"):
            broker._read_asset({"instrument_type": "OPTION", "symbol": "AAPL", "legs": [{}, {}]})

        # _read_asset with no legs key (falls back to [row])
        single_opt = broker._read_asset(
            {
                "instrument_type": "OPTION",
                "symbol": "AAPL",
                "option_expire_date": "2026-12-18",
                "strike_price": "150",
                "option_type": "CALL",
                "option_contract_multiplier": "100",
            }
        )
        assert single_opt.strike == 150.0

    def test_option_leg_and_order_row_validations(self):
        broker, _ = _make_webull_broker()

        # _option_leg unsupported asset type
        fut_order = Order("s", Asset("ESZ6", asset_type="future"), 1, "buy")
        with pytest.raises(ValueError, match="stock and option legs"):
            broker._option_leg(fut_order)

        # _option_leg option missing right/expiry
        bad_opt = Asset("AAPL", asset_type="option")
        bad_opt.right = None
        bad_opt.expiration = None
        with pytest.raises(ValueError, match="right and expiry"):
            broker._option_leg(Order("s", bad_opt, 1, "buy"))

        # accepts_cash_amount_order branches
        ev_asset = Asset("EVT1", asset_type="prediction_contract", outcome="yes")
        ev_cash = Order(
            "s", ev_asset, 0, "buy", order_type="limit", time_in_force="fok",
            custom_params={"total_cash_amount": "10", "event_trade_mode": "TRADE_IN_AMOUNT"},
        )
        assert broker.accepts_cash_amount_order(ev_cash) is True
        stk_cash = Order(
            "s", Asset("AAPL"), 0, "buy", order_type="market", time_in_force="day",
            custom_params={"total_cash_amount": "100"},
        )
        assert broker.accepts_cash_amount_order(stk_cash) is True

        # _order_row unsupported wire_type
        forex_order = Order("s", Asset("EUR", asset_type="forex"), 10, "buy")
        with pytest.raises(ValueError, match="supported, tradeable"):
            broker._order_row(forex_order)

        # invalid session
        with pytest.raises(ValueError, match="CORE, ALL or NIGHT"):
            broker._order_row(Order("s", Asset("AAPL"), 1, "buy", custom_params={"support_trading_session": "BAD"}))

        # invalid duration
        with pytest.raises(ValueError, match="duration is not supported"):
            broker._order_row(Order("s", Asset("AAPL"), 1, "buy", time_in_force="fok"))

        # future without digit
        with pytest.raises(ValueError, match="dated Webull futures symbol"):
            broker._order_row(Order("s", Asset("ES", asset_type="future"), 1, "buy"))

        # crypto without quote
        crypto_ord = Order(
            "s", Asset("BTC", asset_type="crypto"), 1, "buy", order_type="limit", limit_price=50000,
            quote=Asset("USD", asset_type="forex"),
        )
        crypto_ord.quote = None
        with pytest.raises(ValueError, match="quote currency"):
            broker._order_row(crypto_ord)

        # unrecognized side
        bad_side = Order("s", Asset("AAPL"), 1, "buy")
        bad_side.side = "mystery"
        with pytest.raises(ValueError, match="not recognize"):
            broker._order_row(bad_side)

        # option with leg_in_or_out & position_id
        opt_asset = Asset("AAPL", asset_type="option", expiration=date(2026, 12, 18), strike=150, right="CALL")
        opt_ord = Order(
            "s", opt_asset, 1, "buy_to_open", order_type="limit", limit_price=2.5,
            custom_params={"leg_in_or_out": "LEG_IN", "leg_in_strategy": "COVERED_STOCK"},
        )
        opt_ord.position_id = "POS1"
        row = broker._order_row(opt_ord)
        assert row["leg_in_or_out"] == "LEG_IN"
        assert row["position_id"] == "POS1"
        assert "position_intent" not in row

        # prediction_contract validations
        ev_mkt = Order("s", ev_asset, 1, "buy", order_type="market")
        with pytest.raises(ValueError, match="LIMIT order endpoint"):
            broker._order_row(ev_mkt)

        bad_outcome = Asset("EVT1", asset_type="prediction_contract", outcome="yes")
        bad_outcome.outcome = "maybe"
        with pytest.raises(ValueError, match="yes or no outcome"):
            broker._order_row(Order("s", bad_outcome, 1, "buy", order_type="limit", limit_price=0.5))

        with pytest.raises(ValueError, match="event trade mode must match"):
            broker._order_row(
                Order(
                    "s", ev_asset, 1, "buy", order_type="limit",
                    custom_params={"event_trade_mode": "TRADE_IN_AMOUNT"},
                )
            )

        with pytest.raises(ValueError, match="cannot enforce a limit price"):
            broker._order_row(
                Order(
                    "s", ev_asset, 1, "buy", order_type="limit", limit_price=0.5,
                    custom_params={"event_trade_mode": "TRADE_IN_CONTRACT"},
                )
            )

        # GTD missing good_till_date, naive datetime, aware datetime
        with pytest.raises(ValueError, match="require good_till_date"):
            broker._order_row(Order("s", ev_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="gtd"))

        naive_dt = datetime(2026, 12, 30, 12, 0)
        gtd_naive = broker._order_row(
            Order("s", ev_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="gtd", good_till_date=naive_dt)
        )
        assert gtd_naive["expire_date"] == "2026-12-30"

        aware_dt = datetime(2026, 12, 30, 23, 0, tzinfo=timezone(timedelta(hours=-5)))
        gtd_aware = broker._order_row(
            Order("s", ev_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="gtd", good_till_date=aware_dt)
        )
        assert gtd_aware["expire_date"] == "2026-12-31"

        # STOP_LIMIT and TRAIL (price & percent)
        sl_row = broker._order_row(
            Order("s", Asset("AAPL"), 1, "sell", order_type="stop_limit", stop_price=95, stop_limit_price=94)
        )
        assert sl_row["stop_price"] == "95" and sl_row["limit_price"] == "94"

        tr_price = broker._order_row(Order("s", Asset("AAPL"), 1, "sell", order_type="trailing_stop", trail_price=2.5))
        assert tr_price["trailing_type"] == "AMOUNT" and tr_price["trailing_stop_step"] == "2.5"

        tr_pct = broker._order_row(Order("s", Asset("AAPL"), 1, "sell", order_type="trailing_stop", trail_percent=3))
        assert tr_pct["trailing_type"] == "PERCENTAGE" and tr_pct["trailing_stop_step"] == "3"

    def test_submit_order_and_submit_orders_gaps(self):
        broker, client = _make_webull_broker()
        client.order_v3.place_order.return_value = _resp({"client_order_id": "ok1", "order_id": "WB1"})

        # Already tracked -> ValueError
        o1 = Order("s", Asset("AAPL"), 1, "buy", identifier="dup-1")
        broker._new_orders.append(o1)
        with pytest.raises(ValueError, match="already tracked"):
            broker._submit_order(o1)

        # Invalid group class for child_orders
        child = Order("s", Asset("AAPL"), 1, "sell", order_type="limit", limit_price=200)
        bad_group = Order("s", Asset("AAPL"), 1, "buy", order_class="multileg", child_orders=[child])
        with pytest.raises(ValueError, match="native multi-leg"):
            broker._submit_order(bad_group)

        # Linked order for unsupported asset (future)
        fut_child = Order("s", Asset("ESZ6", asset_type="future"), 1, "sell", order_type="limit", limit_price=5000)
        fut_parent = Order("s", Asset("ESZ6", asset_type="future"), 1, "buy", order_class="oto", child_orders=[fut_child])
        with pytest.raises(ValueError, match="no documented native linked order"):
            broker._submit_order(fut_parent)

        # Keyed OTO stock order (covers lines 501-508 combo_id & child key)
        oto_child = Order("s", Asset("AAPL"), 1, "sell", order_type="limit", limit_price=210)
        oto_parent = Order(
            "s", Asset("AAPL"), 1, "buy", order_class="oto", child_orders=[oto_child],
            custom_params={"client_order_id": "my-key-1"},
        )
        res = broker._submit_order(oto_parent)
        assert res.identifier == "my-key-1"

        # _submit_orders non-multileg & empty multileg
        assert broker._submit_orders([], is_multileg=True) == []
        single = Order("s", Asset("AAPL"), 1, "buy")
        with patch.object(broker, "submit_order", return_value=single) as mock_sub:
            assert broker._submit_orders([single], is_multileg=False) == [single]
            mock_sub.assert_called_once()

        # _submit_orders CALENDAR, STRADDLE, STRANGLE inference + even / negative limit / validation errors
        c1 = Asset("AAPL", asset_type="option", expiration=date(2026, 12, 18), strike=150, right="CALL")
        c2 = Asset("AAPL", asset_type="option", expiration=date(2027, 1, 15), strike=150, right="CALL")
        p1 = Asset("AAPL", asset_type="option", expiration=date(2026, 12, 18), strike=150, right="PUT")
        p2 = Asset("AAPL", asset_type="option", expiration=date(2026, 12, 18), strike=140, right="PUT")

        cal = broker._submit_orders(
            [Order("s", c1, 1, "sell_to_open"), Order("s", c2, 1, "buy_to_open")],
            is_multileg=True, order_type="even", client_order_id="cal-key",
        )
        assert len(cal) == 1

        straddle = broker._submit_orders(
            [Order("s", c1, 1, "buy_to_open"), Order("s", p1, 1, "buy_to_open")],
            is_multileg=True, order_type="limit", price=-1.25,
        )
        assert len(straddle) == 1

        strangle = broker._submit_orders(
            [Order("s", c1, 1, "buy_to_open"), Order("s", p2, 1, "buy_to_open")],
            is_multileg=True, order_type="debit", price=2.0,
        )
        assert len(strangle) == 1

        # Missing shape (3 legs without option_strategy)
        with pytest.raises(ValueError, match="option_strategy"):
            broker._submit_orders(
                [Order("s", c1, 1, "buy_to_open"), Order("s", p1, 1, "buy_to_open"), Order("s", p2, 1, "sell_to_open")],
                is_multileg=True, order_type="debit", price=1.0,
            )

        # Debit missing price
        with pytest.raises(ValueError, match="explicit net limit"):
            broker._submit_orders(
                [Order("s", c1, 1, "buy_to_open"), Order("s", p1, 1, "buy_to_open")],
                is_multileg=True, order_type="debit", price=None,
            )

        # Invalid order_type
        with pytest.raises(ValueError, match="debit/credit intent"):
            broker._submit_orders(
                [Order("s", c1, 1, "buy_to_open"), Order("s", p1, 1, "buy_to_open")],
                is_multileg=True, order_type="market", price=None,
            )

    def test_submit_rows_uncertain_and_cancel_modify_gaps(self, monkeypatch):
        broker, client = _make_webull_broker()
        monkeypatch.setattr("lumibot.brokers.webull.time.sleep", lambda s: None)

        # _submit_rows duplicate tracked check
        o_dup = Order("s", Asset("AAPL"), 1, "buy", identifier="tracked-1")
        broker._new_orders.append(o_dup)
        with pytest.raises(ValueError, match="already tracked"):
            broker._submit_rows(o_dup, [{"client_order_id": "tracked-1"}])

        # _submit_rows write_outcome_unknown where order status was already changed concurrently
        o_conc = Order("s", Asset("AAPL"), 1, "buy", identifier="conc-1")
        client.order_v3.place_order.side_effect = WebullAPIError("placement", status=503)

        def pull_and_mutate(ident, strat):
            o_conc.status = Order.OrderStatus.OPEN
            raise WebullAPIError("detail", status=503)

        with patch.object(broker, "_pull_order", side_effect=pull_and_mutate):
            res = broker._submit_rows(o_conc, [{"client_order_id": "conc-1"}])
            assert res is o_conc

        # _submit_rows write_outcome_unknown where _apply_direct_order_observation raises ValueError
        o_bad_obs = Order("s", Asset("AAPL"), 1, "buy", identifier="bad-obs-1")
        with patch.object(broker, "_pull_order", return_value=Order("s", Asset("AAPL"), 1, "buy", identifier="bad-obs-1")), \
             patch.object(broker, "_apply_direct_order_observation", side_effect=ValueError("bad")):
            with pytest.raises(WebullPlacementUncertain):
                broker._submit_rows(o_bad_obs, [{"client_order_id": "bad-obs-1"}])

        # cancel_order concurrent pending guard
        o_cancel = Order("s", Asset("AAPL"), 1, "buy", identifier="canc-1")
        o_cancel._webull_cancel_pending = "canc-1"
        assert broker.cancel_order(o_cancel) is None
        o_cancel._webull_cancel_pending = None

        class FakeSdkError(Exception):
            def __init__(self, status, code=None):
                self._status = status
                self._code = code

            def get_http_status(self):
                return self._status

            def get_error_code(self):
                return self._code

        # cancel_order retries on OPENAPI_ORDER_CAN_NOT_BE_CANCEL when observed is None (pull raises) then succeeds
        calls = {"n": 0}

        def fake_cancel(acc, cid):
            calls["n"] += 1
            if calls["n"] == 1:
                raise FakeSdkError(417, "OPENAPI_ORDER_CAN_NOT_BE_CANCEL")
            return _resp({"ok": True})

        client.order_v3.cancel_order.side_effect = fake_cancel
        with patch.object(broker, "_pull_order", side_effect=WebullAPIError("detail", status=404)):
            assert broker.cancel_order(o_cancel) == {"ok": True}

        # _modify_order validation errors & retry on 417 PENDING
        cash_ord = Order("s", Asset("AAPL"), 0, "buy", custom_params={"total_cash_amount": "50"})
        with pytest.raises(ValueError, match="cash-amount"):
            broker._modify_order(cash_ord, limit_price=100)

        crypto_ord = Order(
            "s", Asset("BTC", asset_type="crypto"), 1, "buy", order_type="limit", limit_price=50000,
            quote=Asset("USD", asset_type="forex"),
        )
        with pytest.raises(ValueError, match="native crypto replacement"):
            broker._modify_order(crypto_ord, limit_price=51000)

        std_ord = Order("s", Asset("AAPL"), 5, "buy", order_type="limit", limit_price=150, identifier="mod-1")
        std_ord.filled_quantity = Decimal(3)
        with pytest.raises(ValueError, match="exceed completed fills"):
            broker._modify_order(std_ord, quantity=3)

        # Retry on OPENAPI_ORDER_CAN_NOT_BE_REPLACE_FOR_PENDING -> terminal observed -> re-raises
        client.order_v3.replace_order.side_effect = FakeSdkError(
            417, "OPENAPI_ORDER_CAN_NOT_BE_REPLACE_FOR_PENDING"
        )
        filled_obs = Order("s", Asset("AAPL"), 5, "buy", status="fill", identifier="mod-1")
        with patch.object(broker, "_pull_order", return_value=filled_obs), \
             patch.object(broker, "_apply_direct_order_observation") as mock_apply:
            with pytest.raises(WebullAPIError):
                broker._modify_order(std_ord, limit_price=155)
            mock_apply.assert_called_once()

        # Retry on 417 PENDING when _pull_order fails -> sleeps & succeeds on 2nd try
        rep_calls = {"n": 0}

        def fake_replace(acc, rows):
            rep_calls["n"] += 1
            if rep_calls["n"] == 1:
                raise FakeSdkError(417, "OPENAPI_ORDER_CAN_NOT_BE_REPLACE_FOR_PENDING")
            return _resp({"ok": True})

        client.order_v3.replace_order.side_effect = fake_replace
        with patch.object(broker, "_pull_order", side_effect=WebullAPIError("detail", status=404)):
            assert broker._modify_order(std_ord, limit_price=155, stop_price=145, quantity=6) == {"ok": True}

    def test_option_replacement_and_pull_order_and_pages_gaps(self):
        broker, client = _make_webull_broker()
        opt_asset = Asset("AAPL", asset_type="option", expiration=date(2026, 12, 18), strike=150, right="CALL")
        opt_ord = Order("s", opt_asset, 2, "buy_to_open", order_type="limit", limit_price=2.0, identifier="opt-1")

        # Missing row
        with patch.object(broker, "_pull_broker_order", return_value=None):
            with pytest.raises(ValueError, match="did not return the option order"):
                broker._option_replacement(opt_ord, 2)

        # Invalid target quantity (<= filled or non-integral)
        with patch.object(
            broker, "_pull_broker_order",
            return_value={"orders": [{"client_order_id": "opt-1", "instrument_type": "OPTION", "total_quantity": "2", "filled_quantity": "2", "legs": []}]},
        ):
            with pytest.raises(ValueError, match="whole contracts"):
                broker._option_replacement(opt_ord, 2)

        # Duplicate / missing leg ID
        with patch.object(
            broker, "_pull_broker_order",
            return_value={
                "orders": [{
                    "client_order_id": "opt-1", "instrument_type": "OPTION", "total_quantity": "2",
                    "legs": [{"id": "L1", "quantity": "2"}, {"id": "L1", "quantity": "2"}],
                }]
            },
        ):
            with pytest.raises(ValueError, match="unique option leg ID"):
                broker._option_replacement(opt_ord, 4)

        # Non-integral scaled leg ratio
        with patch.object(
            broker, "_pull_broker_order",
            return_value={
                "orders": [{
                    "client_order_id": "opt-1", "instrument_type": "OPTION", "total_quantity": "2",
                    "legs": [{"id": "L1", "quantity": "1"}],
                }]
            },
        ):
            with pytest.raises(ValueError, match="whole-contract leg ratios"):
                broker._option_replacement(opt_ord, 3)

        # Empty legs
        with patch.object(
            broker, "_pull_broker_order",
            return_value={
                "orders": [{
                    "client_order_id": "opt-1", "instrument_type": "OPTION", "total_quantity": "2", "legs": [],
                }]
            },
        ):
            with pytest.raises(ValueError, match="any option leg IDs"):
                broker._option_replacement(opt_ord, 2)

        # _pull_broker_order non-dict, nested match, and None
        client.order_v3.get_order_detail.return_value = _resp(["not-a-dict"])
        assert broker._pull_broker_order("id1") is None
        client.order_v3.get_order_detail.return_value = _resp(
            {"client_order_id": "parent", "orders": [{"client_order_id": "child-1"}]}
        )
        matched = broker._pull_broker_order("child-1")
        assert matched["orders"] == [{"client_order_id": "child-1"}]
        assert broker._pull_broker_order("missing") is None

        # _order_pages repeated cursor
        page_fn = MagicMock(return_value=_resp({"data": [{"a": 1}], "pagination_key": "k1"}))
        with pytest.raises(WebullAPIError, match="repeated cursor"):
            list(broker._order_pages("open orders", page_fn, "ACC123"))

        # _matches_order_read_market crypto & _pull_broker_all_orders with closed window & missing group id
        broker.set_order_read_markets(["BTC/USD", "AAPL"])
        assert broker._matches_order_read_market({"instrument_type": "CRYPTO", "symbol": "BTCUSD", "currency": "USD"}) is True
        broker.set_closed_order_read_window(3)
        client.order_v3.list_order_open.return_value = _resp(
            {"data": [{"orders": [{"symbol": "AAPL", "client_order_id": "c1"}]}]}
        )
        client.order_v3.list_order_history.return_value = _resp(
            {"data": [{"orders": [{"symbol": "MSFT", "client_order_id": "c2"}]}]}
        )
        all_orders = broker._pull_broker_all_orders()
        assert len(all_orders) == 1

        # Missing group identity
        broker.set_order_read_markets(None)
        broker.set_closed_order_read_window(None)
        client.order_v3.list_order_open.return_value = _resp({"data": [{"orders": []}]})
        with pytest.raises(WebullAPIError, match="without an identity"):
            broker._pull_broker_all_orders()

        # _local_orders_for_strategy_sync & _iter_executable_order_tree
        ml = Order("s1", Asset("AAPL", asset_type="multileg"), 1, "buy", order_class="multileg", identifier="ml1")
        reg = Order("s1", Asset("AAPL"), 1, "buy", identifier="reg1")
        broker._new_orders.append(ml)
        broker._new_orders.append(reg)
        assert len(broker._local_orders_for_strategy_sync("s1")) >= 2
        assert list(broker._iter_executable_order_tree([ml, reg])) == [ml, reg]

    def test_parse_orders_polling_events_realtime_and_cleanup_gaps(self):
        broker, client = _make_webull_broker()

        # _parse_broker_order empty / missing status / missing root
        assert broker._parse_broker_order(None, "s") is None
        assert broker._parse_broker_order({"orders": [{"client_order_id": "1"}]}, "s") is None
        with pytest.raises(ValueError, match="parent cannot be matched"):
            broker._parse_broker_order(
                {
                    "client_order_id": "missing-parent",
                    "orders": [
                        {"client_order_id": "a", "status": "WORKING"},
                        {"client_order_id": "b", "status": "WORKING"},
                    ],
                },
                "s",
            )

        # _parse_order_row: bad trailing_type, GTD expire_date, AMOUNT with empty qty, naive timestamp
        with pytest.raises(ValueError, match="unrecognized trailing stop unit"):
            broker._parse_order_row(
                {
                    "client_order_id": "t1", "instrument_type": "EQUITY", "symbol": "AAPL",
                    "order_type": "TRAILING_STOP_LOSS", "side": "BUY", "status": "WORKING",
                    "trailing_stop_step": "1.5", "trailing_type": "WEIRD",
                    "total_quantity": "1", "time_in_force": "DAY",
                },
                "s",
            )

        parsed = broker._parse_order_row(
            {
                "client_order_id": "gtd1", "instrument_type": "EVENT", "symbol": "EVT1",
                "event_outcome": "YES", "order_type": "LIMIT", "side": "BUY", "status": "WORKING",
                "limit_price": "0.55", "entrust_type": "AMOUNT", "total_cash_amount": "10",
                "total_quantity": "", "time_in_force": "GTD", "expire_date": "2026-12-30",
                "place_time_at": "2026-12-25T10:00:00",
            },
            "s",
        )
        assert parsed.quantity == Decimal(0)
        assert parsed.good_till_date == datetime(2026, 12, 30, tzinfo=timezone.utc)
        assert parsed.broker_create_date.tzinfo == timezone.utc

        # _parse_option_package omitting instrument_type on mixed COVERED_STOCK legs
        pkg = broker._parse_option_package(
            {
                "client_order_id": "pkg1", "symbol": "AAPL", "option_strategy": "COVERED_STOCK",
                "total_quantity": "1", "side": "BUY", "order_type": "LIMIT", "limit_price": "148.5",
                "time_in_force": "DAY", "status": "WORKING",
                "legs": [
                    {"side": "BUY", "quantity": "100", "id": "L1"},
                    {
                        "side": "SELL", "quantity": "1", "id": "L2",
                        "option_type": "CALL", "strike_price": "155",
                        "option_expire_date": "2026-12-18", "option_contract_multiplier": "100",
                    },
                ],
            },
            "s",
        )
        assert len(pkg.child_orders) == 2
        assert pkg.child_orders[0].asset.asset_type == Asset.AssetType.STOCK
        assert pkg.child_orders[1].asset.asset_type == Asset.AssetType.OPTION

        # Stream / polling / events / realtime / cleanup
        broker.stream = broker._get_stream_object()
        broker._register_stream_events()

        # Empty poll
        broker._poll_tracked_orders()

        # Poll with tracked order + exception handling
        active_ord = Order("s", Asset("AAPL"), 1, "buy", status="open", identifier="poll-1")
        broker._new_orders.append(active_ord)
        with patch.object(broker, "_refresh_tracked_order", side_effect=WebullAPIError("detail", status=503)):
            broker._poll_tracked_orders()

        # _poll_signaled_order & _refresh_tracked_order returning False
        with patch.object(broker, "_pull_order", return_value=None):
            assert broker._refresh_tracked_order(active_ord) is False
            broker._poll_signaled_order("poll-1")
            broker._poll_signaled_order("unknown-id")

        # _on_order_observation wrong account vs matching tracked order
        with patch.object(broker.stream, "dispatch") as mock_dispatch:
            broker._on_order_observation({"account_id": "OTHER", "client_order_id": "poll-1"})
            mock_dispatch.assert_not_called()
            broker._on_order_observation({"account_id": "ACC123", "client_order_id": "poll-1"})
            mock_dispatch.assert_called_once_with("webull_order_observed", order_id="poll-1")

        # _set_event_state & _start_order_events (success + error -> polling)
        broker._set_event_state("acknowledged")
        assert broker.order_event_state == "acknowledged"

        with patch("lumibot.brokers.webull_events.WebullOrderEvents") as mock_ev_cls:
            broker._start_order_events()
            mock_ev_cls.return_value.run.assert_called_once()

        with patch.object(broker, "_selected_account", side_effect=WebullAPIError("acct", status=500)):
            broker._start_order_events()
            assert broker.order_event_state == "polling"

        # _run_stream
        with patch.object(broker, "_stream_established"), \
             patch.object(broker, "_start_order_events"), \
             patch.object(broker.stream, "_run") as mock_run:
            broker._run_stream()
            mock_run.assert_called_once()
            if broker._events_thread:
                broker._events_thread.join(timeout=2)

        # Realtime bars delegation
        aapl = Asset("AAPL")
        broker._start_realtime_bars(aapl, keep_bars=15)
        broker.data_source.start_realtime_bars.assert_called_once_with(aapl, 15)
        broker._get_realtime_bars(aapl)
        broker.data_source.get_realtime_bars.assert_called_once_with(aapl)
        broker._cancel_realtime_bars(aapl)
        broker.data_source.cancel_realtime_bars.assert_called_once_with(aapl)

        # cleanup_streams with owned _webull_data, _events, and live thread
        owned_data = MagicMock()
        broker._webull_data = owned_data
        broker._external_data_source = None
        broker._events = MagicMock()
        blocker = threading.Event()
        broker._events_thread = threading.Thread(target=lambda: blocker.wait(0.05), daemon=True)
        broker._events_thread.start()
        broker.cleanup_streams()
        owned_data.shutdown.assert_called_once()
        broker._events.close.assert_called_once()


# ===========================================================================
# 4. lumibot/tools/kalshi_client.py
# ===========================================================================


class TestKalshiClientGaps:
    def test_error_body_variants_and_non_dict_json_and_path_id(self):
        pem = _ed25519_pem()

        # Non-dict JSON error body, nested non-dict error field, and invalid JSON error body
        for body_text, status in [("[]", 400), ('{"error": "plain-str"}', 400), ("not-json", 500)]:
            def handler(request, text=body_text, code=status):
                return httpx.Response(code, content=text.encode())

            transport = httpx.MockTransport(handler)
            with KalshiClient(
                {"API_KEY_ID": "k", "PRIVATE_KEY": pem},
                http_client=httpx.Client(transport=transport),
                sleep=lambda _: None,
            ) as cli:
                with pytest.raises(KalshiAPIError):
                    cli.request("POST", "/portfolio/orders", json={})

        # 200 OK with non-dict JSON list
        transport_list = httpx.MockTransport(lambda req: httpx.Response(200, json=[1, 2, 3]))
        with KalshiClient(
            {"API_KEY_ID": "k", "PRIVATE_KEY": pem},
            http_client=httpx.Client(transport=transport_list),
        ) as cli:
            with pytest.raises(KalshiAPIError, match="invalid response object"):
                cli.request("GET", "/markets", authenticated=False)

        assert KalshiClient.path_id("a/b c") == "a%2Fb%20c"

    def test_unsupported_key_type_and_config_bool_and_decimal(self):
        ec_key = ec.generate_private_key(ec.SECP256R1())
        ec_pem = ec_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode()
        with pytest.raises(ValueError, match="Invalid Kalshi RSA or Ed25519"):
            KalshiClient({"API_KEY_ID": "k", "PRIVATE_KEY": ec_pem})
        assert config_bool("0", "FLAG") is False
        with pytest.raises(ValueError):
            config_bool("invalid", "FLAG")
        with pytest.raises(ValueError):
            decimal_value("inf", "price")


# ===========================================================================
# 5. lumibot/brokers/kalshi.py
# ===========================================================================


class TestKalshiBrokerGaps:
    def test_parse_balances_non_dict(self):
        with pytest.raises(KalshiAPIError, match="invalid balance response"):
            _parse_balances(["bad"])

    def test_order_checkpoint_account_identity_branches(self):
        # 1. non-bool is_demo with demo base_url + subaccount + exchange_index
        cli1 = types.SimpleNamespace(base_url="https://demo.kalshi.co/", is_demo=None, api_key_id="kid-1")
        b1, _ = _make_kalshi_broker(config={"SUBACCOUNT": 2, "EXCHANGE_INDEX": 0}, client=cli1)
        ident1 = b1._order_checkpoint_account_identity()
        assert ident1["environment"] == "demo"
        assert ident1["subaccount"] == "2"
        assert ident1["exchange_index"] == "0"

        # 2. no base_url and no is_demo and missing api_key_id -> None
        cli2 = types.SimpleNamespace(base_url="", is_demo=None, api_key_id="")
        b2, _ = _make_kalshi_broker(client=cli2)
        assert b2._order_checkpoint_account_identity() is None

        # 3. empty fingerprint -> None
        cli3 = types.SimpleNamespace(base_url="https://api.kalshi.com", is_demo=False, api_key_id="kid-3")
        b3, _ = _make_kalshi_broker(client=cli3)
        with patch.object(b3, "_checkpoint_identity_fingerprint", return_value=""):
            assert b3._order_checkpoint_account_identity() is None

    def test_register_stream_events_poll_action(self):
        broker, _ = _make_kalshi_broker()
        broker.stream = broker._get_stream_object()
        broker._register_stream_events()
        poll_fn = broker.stream._actions_mapping[broker.stream.POLL_EVENT]

        # No strategy name -> early return
        broker._strategy_name = None
        poll_fn()

        # With strategy name -> calls sync_orders & sync_positions; catches exceptions
        broker._strategy_name = "strat"
        with patch.object(broker, "sync_orders", side_effect=RuntimeError("net")) as m_ord, \
             patch.object(broker, "sync_positions") as m_pos:
            poll_fn()
            m_ord.assert_called_once_with("strat")
            m_pos.assert_called_once_with("strat")

    def test_route_and_order_payload_validation_gaps(self):
        broker, _ = _make_kalshi_broker(config={"EXCHANGE_INDEX": 1})
        yes_asset = Asset("KXTEST-1", "prediction_contract", outcome="yes")

        # _route conflict
        with pytest.raises(ValueError, match="different exchange_index"):
            broker._route({"exchange_index": 2})

        broker._account_params.clear()

        # order_class / child_orders
        br_ord = Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5)
        br_ord.order_class = Order.OrderClass.BRACKET
        with pytest.raises(ValueError, match="no native bracket"):
            broker._order_payload(br_ord)

        # non-limit/market
        with pytest.raises(ValueError, match="no native stop"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="stop", stop_price=0.5))

        # invalid side
        bad_side = Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5)
        bad_side.side = "sell_short"
        with pytest.raises(ValueError, match="normal buy/sell"):
            broker._order_payload(bad_side)

        # bad quantity
        with pytest.raises(ValueError, match="increments of 0.01"):
            broker._order_payload(Order("s", yes_asset, Decimal("0.005"), "buy", order_type="limit", limit_price=0.5))

        # closed market
        broker._kalshi_data._market.return_value = {"ticker": "KXTEST-1", "status": "closed", "price_ranges": []}
        with pytest.raises(ValueError, match="not open for trading"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5))

        # invalid price_ranges (step <= 0)
        broker._kalshi_data._market.return_value = {
            "ticker": "KXTEST-1", "status": "active",
            "price_ranges": [{"start": "0.50", "end": "0.10", "step": "0.01"}],
        }
        with pytest.raises(KalshiAPIError, match="invalid price range"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5))

        # empty price_ranges
        broker._kalshi_data._market.return_value = {"ticker": "KXTEST-1", "status": "active", "price_ranges": []}
        with pytest.raises(KalshiAPIError, match="missing its published price grid"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5))

        # MARKET with unexecutable price grid (band >= 1)
        broker._kalshi_data._market.return_value = {
            "ticker": "KXTEST-1", "status": "active",
            "price_ranges": [{"start": "1.00", "end": "2.00", "step": "0.10"}],
        }
        with pytest.raises(KalshiAPIError, match="no executable prediction-price grid"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="market"))

        # Restore normal grid
        broker._kalshi_data._market.return_value = {
            "ticker": "KXTEST-1", "status": "active",
            "price_ranges": [{"start": "0.01", "end": "0.99", "step": "0.01"}],
        }

        # limit price out of (0, 1)
        with pytest.raises(ValueError, match="between zero and one"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=1.0))

        # limit price off grid (0.015 on 0.01 step)
        with pytest.raises(ValueError, match="published price grid"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.015))

        # unsupported tif
        with pytest.raises(ValueError, match="time_in_force"):
            broker._order_payload(Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="opg"))

        # GTD with naive/past datetime
        with pytest.raises(ValueError, match="future timezone-aware"):
            broker._order_payload(
                Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="gtd", good_till_date=datetime.now())
            )

        # DAY expiration_time
        day_payload = broker._order_payload(
            Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="day")
        )
        assert "expiration_time" in day_payload

        # non-GTD with good_till_date
        future_dt = datetime.now(timezone.utc) + timedelta(hours=2)
        with pytest.raises(ValueError, match="good_till_date requires time_in_force='gtd'"):
            broker._order_payload(
                Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="gtc", good_till_date=future_dt)
            )

        # protected custom_params
        with pytest.raises(ValueError, match="cannot override"):
            broker._order_payload(
                Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5, custom_params={"ticker": "OTHER"})
            )

        # reduce_only without ioc
        with pytest.raises(ValueError, match="reduce_only requires"):
            broker._order_payload(
                Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5, time_in_force="gtc", reduce_only=True)
            )

        # bad client_order_id
        with pytest.raises(ValueError, match="non-empty string"):
            broker._order_payload(
                Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5, custom_params={"client_order_id": "   "})
            )

    def test_submit_refresh_modify_positions_and_display_gaps(self):
        broker, client = _make_kalshi_broker()
        yes_asset = Asset("KXTEST-1", "prediction_contract", outcome="yes")

        # _submit_order missing order_id in response -> UNKNOWN status & raises KalshiAPIError
        client.request.return_value = {}
        ord1 = Order("s", yes_asset, 1, "buy", order_type="limit", limit_price=0.5)
        with pytest.raises(KalshiAPIError, match="missing the order identifier"):
            broker._submit_order(ord1)
        assert ord1.status == Order.OrderStatus.UNKNOWN

        # _refresh_after_mutation logs warning on exception
        with patch.object(broker, "_pull_order", side_effect=RuntimeError("boom")):
            broker._refresh_after_mutation(ord1)

        # _modify_order validation errors
        with pytest.raises(ValueError, match="supports limit_price and quantity"):
            broker._modify_order(ord1, stop_price=0.4)

        untrans = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, identifier="m1")
        with patch.object(broker, "_pull_broker_order", return_value=None):
            with pytest.raises(KalshiAPIError, match="not found for modification"):
                broker._modify_order(untrans, limit_price=0.6)

        inactive = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status="fill", identifier="m2")
        inactive._transmitted = True
        inactive.custom_params = {"_kalshi": {"client_order_id": "cid-1"}}
        with patch.object(broker, "_pull_broker_order", return_value=None):
            with pytest.raises(ValueError, match="no longer active"):
                broker._modify_order(inactive, limit_price=0.6)

        active = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status="open", identifier="m3")
        active._transmitted = True
        active.custom_params = {"_kalshi": {"client_order_id": "cid-2", "fill_count": "2"}}
        with patch.object(broker, "_pull_broker_order", return_value=None):
            with pytest.raises(ValueError, match="less than the already filled"):
                broker._modify_order(active, quantity=1)

        # amend returns different order_id -> KalshiAPIError
        client.request.return_value = {"order_id": "different-id"}
        with patch.object(broker, "_pull_broker_order", return_value=None):
            with pytest.raises(KalshiAPIError, match="different order identifier"):
                broker._modify_order(active, limit_price=0.6)

        # _pull_positions skips zero quantity & _pull_position finds matching asset
        client.pages.return_value = iter(
            [
                {"ticker": "KXTEST-1", "position_fp": "0"},
                {"ticker": "KXTEST-1", "position_fp": "3", "market_exposure_dollars": "1.50"},
            ]
        )
        found = broker._pull_position("s", yes_asset)
        assert found is not None and found.quantity == Decimal(3)

        # get_trade_display_fields handles KalshiAPIError; _trade_display_row handles Order, zero volume, error, no avg_fill
        pos_no_avg = Position("s", yes_asset, Decimal(2), avg_fill_price=None)
        ord_disp = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5)
        broker._kalshi_data.search_markets.side_effect = KalshiAPIError("outage")
        assert broker.get_trade_display_fields([ord_disp]) == [{}]

        market = {"ticker": "KXTEST-1", "title": "Will it rain?", "yes_sub_title": "Yes", "volume_fp": "0"}
        assert broker._trade_display_row(ord_disp, market) == {"market_title": "Will it rain?", "market_subtitle": "Yes"}
        broker._kalshi_data._selected_price.return_value = 0.55
        assert "current_price" not in broker._trade_display_row(pos_no_avg, market)

        market["volume_fp"] = "10"
        broker._kalshi_data._selected_price.side_effect = ValueError("bad price")
        assert "current_price" not in broker._trade_display_row(pos_no_avg, market)

        broker._kalshi_data._selected_price.side_effect = None
        broker._kalshi_data._selected_price.return_value = 0.60
        row_no_avg = broker._trade_display_row(pos_no_avg, market)
        assert row_no_avg["current_price"] == 0.60 and "pnl" not in row_no_avg

    def test_book_side_client_id_pull_order_fills_and_snapshot_gaps(self):
        broker, client = _make_kalshi_broker(config={"SUBACCOUNT": 1})
        yes_asset = Asset("KXTEST-1", "prediction_contract", outcome="yes")

        # _book_side branches
        assert Kalshi._book_side({"outcome_side": "yes"}) == "bid"
        assert Kalshi._book_side({"outcome_side": "no"}) == "ask"
        assert Kalshi._book_side({"side": "yes", "action": "sell"}) == "ask"
        with pytest.raises(KalshiAPIError, match="unknown direction"):
            Kalshi._book_side({})

        # _client_order_intent & _client_order_owner branches
        assert Kalshi._client_order_intent("not-a-uuid") is None
        assert Kalshi._client_order_owner("not-a-uuid") is None
        raw_lbk1 = bytearray(uuid.uuid4().bytes)
        raw_lbk1[:4] = b"LBK1"
        raw_lbk1[4] = 3  # no + sell
        raw_lbk1[6] = (raw_lbk1[6] & 0x0F) | 0x80
        raw_lbk1[8] = (raw_lbk1[8] & 0x3F) | 0x80
        assert Kalshi._client_order_intent(str(uuid.UUID(bytes=bytes(raw_lbk1)))) == ("no", "sell")
        raw_other = bytearray(raw_lbk1)
        raw_other[:4] = b"XXXX"
        assert Kalshi._client_order_intent(str(uuid.UUID(bytes=bytes(raw_other)))) is None

        # _pull_broker_order: non-404 re-raised
        client.request.side_effect = KalshiAPIError("err", status_code=500)
        with pytest.raises(KalshiAPIError):
            broker._pull_broker_order("oid-1")

        # _pull_broker_order: 404 fallback to historical with tracked ticker + mismatched order_id + subaccount mismatch
        tracked = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, identifier="oid-404")
        broker._new_orders.append(tracked)
        client.request.side_effect = KalshiAPIError("missing", status_code=404)
        client.pages.return_value = iter([{"order_id": "oid-404", "subaccount_number": 99}])
        assert broker._pull_broker_order("oid-404") is None

        client.request.side_effect = None
        client.request.return_value = {"order": {"order_id": "wrong-id"}}
        with pytest.raises(KalshiAPIError, match="different order"):
            broker._pull_broker_order("oid-404")

        # _fill_totals: fallback to historical + validations
        base_row = {"order_id": "o1", "ticker": "KXTEST-1", "fill_count_fp": "2", "remaining_count_fp": "0", "status": "executed"}

        # historical fills merge + valid calc
        client.pages.side_effect = [
            iter([{"order_id": "o1", "ticker": "KXTEST-1", "fill_id": "f1", "count_fp": "1", "yes_price_dollars": "0.40", "fee_cost": "0.01"}]),
            iter([{"order_id": "o1", "ticker": "KXTEST-1", "fill_id": "f2", "count_fp": "1", "yes_price_dollars": "0.60", "fee_cost": "0.02"}]),
        ]
        cnt, notional, fees = broker._fill_totals(base_row, "yes")
        assert cnt == Decimal(2) and notional == Decimal("1.00") and fees == Decimal("0.03")

        # mismatched fill order_id
        client.pages.side_effect = [
            iter([{"order_id": "other", "ticker": "KXTEST-1", "fill_id": "f1", "count_fp": "2", "yes_price_dollars": "0.50"}]),
        ]
        with pytest.raises(KalshiAPIError, match="did not match"):
            broker._fill_totals(base_row, "yes")

        # missing fill_id/trade_id
        client.pages.side_effect = [
            iter([{"order_id": "o1", "ticker": "KXTEST-1", "count_fp": "2", "yes_price_dollars": "0.50"}]),
        ]
        with pytest.raises(KalshiAPIError, match="missing its identifier"):
            broker._fill_totals(base_row, "yes")

        # conflicting duplicate fills
        client.pages.side_effect = [
            iter([
                {"order_id": "o1", "ticker": "KXTEST-1", "fill_id": "f1", "count_fp": "1", "yes_price_dollars": "0.50"},
                {"order_id": "o1", "ticker": "KXTEST-1", "fill_id": "f1", "count_fp": "1", "yes_price_dollars": "0.60"},
            ]),
        ]
        with pytest.raises(KalshiAPIError, match="conflicting duplicate"):
            broker._fill_totals(base_row, "yes")

        # invalid fill quantity/price
        client.pages.side_effect = [
            iter([{"order_id": "o1", "ticker": "KXTEST-1", "fill_id": "f1", "count_fp": "2", "yes_price_dollars": "1.50"}]),
        ]
        with pytest.raises(KalshiAPIError, match="invalid fill"):
            broker._fill_totals(base_row, "yes")

        # count != expected
        client.pages.side_effect = [
            iter([{"order_id": "o1", "ticker": "KXTEST-1", "fill_id": "f1", "count_fp": "1", "yes_price_dollars": "0.50"}]),
            iter([]),
        ]
        with pytest.raises(KalshiAPIError, match="not yet consistent"):
            broker._fill_totals(base_row, "yes")
        client.pages.side_effect = None

        # _process_broker_synced_order with raw=None (checkpoint restored)
        restored = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status="filled", identifier="rest-1", avg_fill_price=0.5)
        restored.filled_quantity = Decimal(2)
        restored._raw = None
        broker._process_broker_synced_order(restored)
        assert restored.custom_params["_kalshi"]["fill_count"] == "2"

        # _apply_snapshot edge branches
        snap_ord = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status="open", identifier="snap-1")
        snap_ord.custom_params = {"_kalshi": {"minimum_snapshot_ts_ms": 2_000_000_000_000, "fill_count": "1"}}
        # Stale timestamp < floor -> ignored
        stale_row = {
            "order_id": "snap-1", "ticker": "KXTEST-1", "status": "resting", "book_side": "bid",
            "yes_price_dollars": "0.50", "fill_count_fp": "1", "remaining_count_fp": "1",
            "last_update_time": "2020-01-01T00:00:00Z",
        }
        assert broker._apply_snapshot(snap_ord, stale_row) is snap_ord

        # Unparseable timestamp proceeds; changed market identity raises
        bad_ts_diff_ticker = {**stale_row, "last_update_time": "not-a-ts", "ticker": "OTHER"}
        with pytest.raises(KalshiAPIError, match="changed market identity"):
            broker._apply_snapshot(snap_ord, bad_ts_diff_ticker)

        # filled < old_count -> early return
        regressed_row = {**stale_row, "last_update_time": "not-a-ts", "fill_count_fp": "0", "remaining_count_fp": "2"}
        assert broker._apply_snapshot(snap_ord, regressed_row) is snap_ord

        # Terminal order receiving active snapshot -> early return
        term_ord = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status="canceled", identifier="term-1")
        term_row = {**stale_row, "order_id": "term-1", "last_update_time": "2026-12-25T00:00:00Z"}
        assert broker._apply_snapshot(term_ord, term_row) is term_ord

        # PENDING_REPLACE + ERROR_ORDER + UNKNOWN status
        pr_ord = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status=Order.OrderStatus.PENDING_REPLACE, identifier="pr-1")
        broker._apply_snapshot(
            pr_ord,
            {**stale_row, "order_id": "pr-1", "status": "resting", "fill_count_fp": "0", "remaining_count_fp": "2", "last_update_time": "2026-12-25T00:00:00Z"},
        )
        assert pr_ord.status == Order.OrderStatus.NEW

        err_ord = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status="open", identifier="err-1")
        broker._unprocessed_orders.append(err_ord)
        broker._apply_snapshot(
            err_ord,
            {**stale_row, "order_id": "err-1", "status": "rejected", "fill_count_fp": "0", "remaining_count_fp": "2", "last_update_time": "2026-12-25T00:00:00Z"},
        )
        assert err_ord.custom_params["_kalshi"]["terminal_event"] == broker.ERROR_ORDER

        unk_ord = Order("s", yes_asset, 2, "buy", order_type="limit", limit_price=0.5, status="open", identifier="unk-1")
        broker._apply_snapshot(
            unk_ord,
            {**stale_row, "order_id": "unk-1", "status": "weird_state", "fill_count_fp": "0", "remaining_count_fp": "2", "last_update_time": "2026-12-25T00:00:00Z"},
        )
        assert unk_ord.status == Order.OrderStatus.UNKNOWN

        # _process_new_order ignores already-terminal order
        broker._canceled_orders.append(term_ord)
        assert broker._process_new_order(term_ord) is None

        # _pull_order branches: wrong strategy, missing broker order, untracked order
        assert broker._pull_order("oid-404", "different-strategy") is None
        with patch.object(broker, "_pull_broker_order", return_value=None):
            assert broker._pull_order("no-such", "s") is None

        untracked_row = {
            "order_id": "untracked-1", "ticker": "KXTEST-1", "status": "resting", "book_side": "bid",
            "yes_price_dollars": "0.50", "fill_count_fp": "0", "remaining_count_fp": "2",
        }
        with patch.object(broker, "_pull_broker_order", return_value=untracked_row):
            synced = broker._pull_order("untracked-1", "s")
            assert synced is not None and synced.identifier == "untracked-1"
