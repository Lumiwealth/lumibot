"""Targeted offline coverage tests for MetaMask tools: activity, auth, evm, fees,
journal, models, owner, provider, venue, and metamask_client.
"""

from __future__ import annotations

import base64
import datetime as dt
import json
import os
import sqlite3
import sys
import time
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests
from eth_account import Account

from lumibot.entities import Asset
from lumibot.tools.metamask.activity import _cash_event, cash_event_sync
from lumibot.tools.metamask.auth import ISSUER, TokenManager, _token_expiry
from lumibot.tools.metamask.evm import _TRANSFER, ZERO, EvmWallet
from lumibot.tools.metamask.fees import estimate_fees, integer, receipt_fees
from lumibot.tools.metamask.journal import Journal, sqlite_busy
from lumibot.tools.metamask.models import Binding, PerpChildIntent, PerpIntent, SwapIntent, TokenAsset, decimal
from lumibot.tools.metamask.owner import login, migrate_session
from lumibot.tools.metamask.provider import (
    HYPERLIQUID_SIGNING_CHAIN,
    Credentials,
    GuardPolicy,
    MetaMaskError,
    MetaMaskProvider,
)
from lumibot.tools.metamask.venue import (
    HyperliquidVenue,
    Market,
    _json_bytes,
    action_typed_data,
    canonical_symbol,
    ledger_identity,
    signature_parts,
)
from lumibot.tools.metamask_client import MetaMaskAPIError, MetaMaskClient, token_payload

WALLET = "0x" + "1" * 40
WALLET_2 = "0x" + "2" * 40
TOKEN = "0x" + "3" * 40
TARGET = "0x" + "4" * 40
TX_HASH = "0x" + "a" * 64
BLOCK_HASH = "0x" + "b" * 64
CLOID = "0x" + "c" * 32
SIGNER = Account.from_key("0x" + "07" * 32)
SIGNER_WALLET = SIGNER.address.lower()

SOURCE_ETH = {"symbol": "ETH", "chainId": 1, "address": "native", "decimals": 18}
DEST_USDC = {"symbol": "USDC", "chainId": 1, "address": TOKEN, "decimals": 6}


def _jwt(payload: dict[str, object]) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"RS256"}').decode().rstrip("=")
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"{header}.{body}.sig"


def _resp(status: int = 200, *, json_body=None, text: str = "", headers=None, json_error: bool = False):
    response = Mock(spec=requests.Response)
    response.status_code = status
    response.text = text
    response.headers = headers or {}
    if json_error:
        response.json.side_effect = ValueError("bad json")
    else:
        response.json.return_value = json_body
    return response


def _binding_dict(**overrides) -> dict[str, object]:
    base = {
        "id": "agent",
        "projectId": "proj-1",
        "wallet": WALLET,
        "network": "mainnet",
        "enabled": True,
        "expiresAt": int(time.time() * 1000) + 86_400_000,
        "policyDigest": "a" * 64,
        "markets": ["BTC"],
        "chains": [1],
        "assets": [SOURCE_ETH, DEST_USDC],
        "maxOrderUsd": "100",
        "maxDailyUsd": "500",
        "maxLeverage": 5,
        "maxSlippageBps": 50,
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# activity.py
# ---------------------------------------------------------------------------


class TestActivityGaps:
    def test_cash_event_rejects_negative_capital_amount(self):
        # Non-default-DEX funding coin raises ValueError (line 30)
        bad_funding = {
            "hash": TX_HASH,
            "time": 1_700_000_000_000,
            "delta": {"type": "funding", "usdc": "1", "coin": "xyz:BTC"},
        }
        with pytest.raises(ValueError, match="default-DEX USDC funding"):
            _cash_event(bad_funding, wallet=WALLET, network="testnet", ledger="userFunding")

        row = {
            "hash": TX_HASH,
            "time": 1_700_000_000_000,
            "delta": {"type": "deposit", "usdc": "-10"},
        }
        with pytest.raises(ValueError, match="nonnegative"):
            _cash_event(row, wallet=WALLET, network="testnet", ledger="userNonFundingLedgerUpdates")

    def test_cash_event_sync_rejects_future_or_pre_epoch_since(self):
        client = Mock()
        client.config = {"WALLET_ADDRESS": WALLET}
        client.network = "testnet"
        future = dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)
        with pytest.raises(ValueError, match="past, increasing"):
            cash_event_sync(client, "perp", since=future)
        pre_epoch = dt.datetime(1969, 12, 31, tzinfo=dt.timezone.utc)
        with pytest.raises(ValueError, match="past, increasing"):
            cash_event_sync(client, "perp", since=pre_epoch)


# ---------------------------------------------------------------------------
# fees.py
# ---------------------------------------------------------------------------


class TestFeesGaps:
    def test_integer_validation_errors(self):
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            integer(True)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            integer("0xzz")
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            integer("not-int")
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            integer(-5)
        assert integer("0x10") == 16
        assert integer("42") == 42

    def test_estimate_fees_malformed_code_and_oversized_nonce(self):
        tx = {
            "chainId": 10,
            "gasLimit": "0x5208",
            "maxFeePerGas": "0x10",
            "maxPriorityFeePerGas": "0x1",
            "to": TARGET,
            "value": "0x0",
            "data": "0x",
            "nonce": 2**64,
        }

        def bad_code_rpc(chain, method, params):
            return "0x10" if method == "eth_blockNumber" else "0x123"  # odd-length hex

        with pytest.raises(MetaMaskError, match="malformed"):
            estimate_fees(bad_code_rpc, tx)

        def op_rpc(chain, method, params):
            if method == "eth_blockNumber":
                return "0x10"
            if method == "eth_getCode":
                return "0x6000"
            return "0x" + "0" * 63 + "1"

        with pytest.raises(MetaMaskError, match="uint64"):
            estimate_fees(op_rpc, tx)

    def test_receipt_fees_missing_block_number_for_default_and_op_stack(self):
        receipt = {"gasUsed": "0x5208", "effectiveGasPrice": "0x10"}
        with pytest.raises(MetaMaskError, match="receipt block"):
            receipt_fees(Mock(), 1, receipt, model=None)
        with pytest.raises(MetaMaskError, match="Rollup fee reconciliation"):
            receipt_fees(Mock(), 10, receipt, model="op-stack")


# ---------------------------------------------------------------------------
# owner.py
# ---------------------------------------------------------------------------


class TestOwnerGaps:
    def test_login_existing_session_file_rejected(self, tmp_path):
        target = tmp_path / "existing.json"
        target.write_text("{}")
        with pytest.raises(ValueError, match="new session file"):
            login(target, browser=False)

    def test_login_happy_path_browser_and_explicit_project_and_bad_jwt(self, tmp_path, monkeypatch):
        opened = []
        monkeypatch.setattr("lumibot.tools.metamask.owner.webbrowser.open", lambda url: opened.append(url))
        token = _jwt({"sub": "proj-login", "jti": "jti-1"}) + ":refresh-tok"
        monkeypatch.setattr("lumibot.tools.metamask.owner.getpass", lambda prompt: token)
        monkeypatch.setattr(TokenManager, "verify_identity", lambda self, creds: None)

        dest1 = tmp_path / "s1" / "session.json"
        res1 = login(dest1, browser=True)
        assert res1 == {"SESSION_FILE": str(dest1), "PROJECT_ID": "proj-login"}
        assert len(opened) == 1
        assert dest1.exists()

        dest2 = tmp_path / "s2" / "session.json"
        res2 = login(dest2, project_id="explicit-proj", browser=False)
        assert res2["PROJECT_ID"] == "explicit-proj"
        assert len(opened) == 1

        monkeypatch.setattr("lumibot.tools.metamask.owner.getpass", lambda prompt: "not-a-jwt")
        with pytest.raises(MetaMaskError, match="AUTHENTICATION_REQUIRED"):
            login(tmp_path / "s3" / "session.json", browser=False)

    def test_migrate_session_validation_and_happy_path_and_errors(self, tmp_path, monkeypatch):
        src_dir = tmp_path / "legacy"
        src_dir.mkdir(mode=0o700)
        src = src_dir / "session.json"
        src.write_text("{}")
        os.chmod(src, 0o600)

        # Same path rejected
        with pytest.raises(ValueError, match="distinct path"):
            migrate_session(src, src)

        # Unsafe parent directory permissions
        bad_dir = tmp_path / "world"
        bad_dir.mkdir(mode=0o777)
        os.chmod(bad_dir, 0o777)
        bad_src = bad_dir / "session.json"
        bad_src.write_text("{}")
        try:
            with pytest.raises(MetaMaskError, match="UNSAFE_CREDENTIAL_DIRECTORY"):
                migrate_session(bad_src, tmp_path / "dest0.json")
        finally:
            os.chmod(bad_dir, 0o700)

        # Unsafe owner fence (symlink)
        fence_dir = tmp_path / "fenced"
        fence_dir.mkdir(mode=0o700)
        fence_src = fence_dir / "session.json"
        fence_src.write_text("{}")
        os.chmod(fence_src, 0o600)
        (fence_dir / "session.owner.sqlite").symlink_to(fence_src)
        with pytest.raises(MetaMaskError, match="UNSAFE_CREDENTIAL_FILE"):
            migrate_session(fence_src, tmp_path / "dest1.json")

        # Unsafe source file permissions (0o644 -> line 87)
        perm_dir = tmp_path / "perm"
        perm_dir.mkdir(mode=0o700)
        perm_src = perm_dir / "session.json"
        perm_src.write_text("{}")
        os.chmod(perm_src, 0o644)
        with pytest.raises(MetaMaskError, match="UNSAFE_CREDENTIAL_FILE"):
            migrate_session(perm_src, tmp_path / "dest_perm.json")

        # Oversized source file
        big_dir = tmp_path / "big"
        big_dir.mkdir(mode=0o700)
        big_src = big_dir / "session.json"
        big_src.write_text("x" * 1_000_005)
        os.chmod(big_src, 0o600)
        with pytest.raises(MetaMaskError, match="INVALID_SESSION_FILE"):
            migrate_session(big_src, tmp_path / "dest2.json")

        # Unsupported schemaVersion
        bad_ver_dir = tmp_path / "badver"
        bad_ver_dir.mkdir(mode=0o700)
        bad_ver = bad_ver_dir / "session.json"
        bad_ver.write_text(json.dumps({"schemaVersion": "2.0.0", "data": {}}))
        os.chmod(bad_ver, 0o600)
        with pytest.raises(MetaMaskError, match="INVALID_SESSION_FILE"):
            migrate_session(bad_ver, tmp_path / "dest3.json")

        # Non-JSON triggers BaseException cleanup path (lines 112-114)
        bad_json_dir = tmp_path / "badjson"
        bad_json_dir.mkdir(mode=0o700)
        bad_json = bad_json_dir / "session.json"
        bad_json.write_text("{not json")
        os.chmod(bad_json, 0o600)
        with pytest.raises(json.JSONDecodeError):
            migrate_session(bad_json, tmp_path / "dest4.json")

        # Happy path creating destination AND re-opening existing destination
        ok_dir = tmp_path / "ok"
        ok_dir.mkdir(mode=0o700)
        ok_src = ok_dir / "session.json"
        ok_src.write_text(
            json.dumps(
                {
                    "schemaVersion": "1.0.0",
                    "data": {
                        "projectId": "proj-mig",
                        "cliToken": "acc-mig",
                        "cliRefreshToken": "ref-mig",
                    },
                }
            )
        )
        os.chmod(ok_src, 0o600)
        dest_dir = tmp_path / "native"
        dest_dir.mkdir(mode=0o700)
        dest = dest_dir / "session.json"
        mgr = migrate_session(ok_src, dest)
        try:
            assert mgr().project_id == "proj-mig"
            assert mgr.legacy_owner is not None
        finally:
            mgr.close()

        # Re-open existing destination (hits destination.exists() branch)
        mgr2 = migrate_session(ok_src, dest)
        try:
            assert mgr2().project_id == "proj-mig"
        finally:
            mgr2.close()

        # Non-busy sqlite3.OperationalError re-raised (line 111)
        class FakeConn:
            def executescript(self, sql):
                raise sqlite3.OperationalError("disk I/O error")

            def close(self):
                pass

        monkeypatch.setattr("lumibot.tools.metamask.owner.sqlite3.connect", lambda *a, **kw: FakeConn())
        with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
            migrate_session(ok_src, tmp_path / "dest5.json")


# ---------------------------------------------------------------------------
# auth.py
# ---------------------------------------------------------------------------


class TestAuthGaps:
    def test_token_expiry_edge_cases(self):
        assert _token_expiry(_jwt({"exp": 1_800_000_000})) == 1_800_000_000.0
        assert _token_expiry(_jwt({"exp": True})) is None
        assert _token_expiry(_jwt({"exp": "not-number"})) is None
        assert _token_expiry("broken") is None

    def test_init_load_save_guards(self, tmp_path, monkeypatch):
        # Missing both credentials and path
        with pytest.raises(ValueError, match="Explicit MetaMask credentials"):
            TokenManager()

        # Unsafe parent dir permissions
        world = tmp_path / "world_auth"
        world.mkdir(mode=0o777)
        os.chmod(world, 0o777)
        try:
            with pytest.raises(MetaMaskError, match="UNSAFE_CREDENTIAL_DIRECTORY"):
                TokenManager(Credentials("p1", "tok"), path=world / "s.json")
        finally:
            os.chmod(world, 0o700)

        # Symlink lock file
        sdir = tmp_path / "symlink_lock"
        sdir.mkdir(mode=0o700)
        target = sdir / "dummy"
        target.write_text("x")
        (sdir / "s.json.lock").symlink_to(target)
        with pytest.raises(MetaMaskError, match="UNSAFE_CREDENTIAL_FILE"):
            TokenManager(Credentials("p1", "tok"), path=sdir / "s.json")

        # Existing session + new credentials rejected; missing session + no credentials rejected
        pdir = tmp_path / "ok_auth"
        pdir.mkdir(mode=0o700)
        spath = pdir / "session.json"
        with pytest.raises(ValueError, match="does not exist"):
            TokenManager(path=spath)
        mgr = TokenManager(Credentials("p1", "tok"), path=spath)
        mgr.close()
        with pytest.raises(ValueError, match="do not overwrite"):
            TokenManager(Credentials("p1", "tok"), path=spath)

        # _locked_file rejects world-readable lock file
        os.chmod(str(spath) + ".lock", 0o644)
        try:
            with pytest.raises(MetaMaskError, match="UNSAFE_CREDENTIAL_FILE"):
                TokenManager(path=spath)
        finally:
            os.chmod(str(spath) + ".lock", 0o600)

        # _load/_save no-op when path is None; _current when _credentials is None
        mem_session = Mock(spec=requests.Session)
        mem = TokenManager(Credentials("p1", "tok"), session=mem_session)
        assert mem._load() is None
        assert mem._save() is None
        mem._credentials = None
        assert mem._save() is None
        with pytest.raises(MetaMaskError, match="AUTHENTICATION_REQUIRED"):
            mem._current()
        mem.close()  # _owns_session is False -> does not close mem_session
        mem_session.close.assert_not_called()

        # Session file with group/other permissions rejected (line 119)
        os.chmod(spath, 0o644)
        try:
            with pytest.raises(MetaMaskError, match="UNSAFE_CREDENTIAL_FILE"):
                TokenManager(path=spath)
        finally:
            os.chmod(spath, 0o600)

        # Oversized session file
        os.chmod(spath, 0o600)
        spath.write_text("a" * 1_000_005)
        with pytest.raises(MetaMaskError, match="INVALID_SESSION_FILE"):
            TokenManager(path=spath)

        # Bad schema version
        spath.write_text(json.dumps({"version": 2, "refresh_pending": False}))
        with pytest.raises(MetaMaskError, match="INVALID_SESSION_FILE"):
            TokenManager(path=spath)

        # Valid version but invalid credentials fields
        spath.write_text(json.dumps({"version": 1, "refresh_pending": False, "project_id": "", "access_token": ""}))
        with pytest.raises(MetaMaskError, match="INVALID_SESSION_FILE"):
            TokenManager(path=spath)

        # _save cleans up temp file if os.replace fails
        spath2 = pdir / "session2.json"
        mgr2 = TokenManager(Credentials("p1", "tok"), path=spath2)
        monkeypatch.setattr(os, "replace", Mock(side_effect=OSError("boom")))
        with pytest.raises(OSError, match="boom"):
            mgr2._save()
        mgr2.close()

    def test_discover_refresh_and_verify_identity_error_paths(self, tmp_path):
        # Durable session required when refreshing in-memory credentials
        in_mem = TokenManager(Credentials("p1", "tok", "ref", expires_at=10.0), clock=lambda: 100.0)
        with pytest.raises(MetaMaskError, match="DURABLE_SESSION_REQUIRED"):
            in_mem()
        in_mem.close()

        # _discover errors + caching
        sess = Mock(spec=requests.Session)
        tm = TokenManager(Credentials("p1", "tok"), session=sess)

        sess.request.side_effect = requests.ConnectionError("down")
        with pytest.raises(MetaMaskError, match="AUTHENTICATION_UNAVAILABLE"):
            tm._discover()

        sess.request.side_effect = None
        sess.request.return_value = _resp(500)
        with pytest.raises(MetaMaskError, match="AUTHENTICATION_UNAVAILABLE"):
            tm._discover()

        sess.request.return_value = _resp(200, json_error=True)
        with pytest.raises(MetaMaskError, match="INVALID_AUTH_METADATA"):
            tm._discover()

        sess.request.return_value = _resp(
            200, json_body={"issuer": ISSUER, "token_endpoint": ISSUER + "/oauth/token"}
        )
        assert tm._discover() == ISSUER + "/oauth/token"
        # Cached metadata hits self._metadata is not None branch
        assert tm._discover() == ISSUER + "/oauth/token"
        assert sess.request.call_count == 4

        # Refresh error paths on durable session
        sdir = tmp_path / "refresh"
        sdir.mkdir(mode=0o700)
        for idx, refresh_resp in enumerate(
            [
                _resp(401, json_body={"error": "invalid_grant"}),
                _resp(200, json_body={"access_token": "", "token_type": "Basic"}),
                _resp(200, json_body={"access_token": "new-tok", "token_type": "Bearer", "refresh_token": ""}),
                _resp(200, json_body={"access_token": "new-tok", "token_type": "Bearer", "expires_in": True}),
                _resp(200, json_body={"access_token": "new-tok", "token_type": "Bearer", "expires_in": -5}),
            ]
        ):
            spath = sdir / f"s_{idx}.json"
            rsess = Mock(spec=requests.Session)
            rsess.request.side_effect = [
                _resp(200, json_body={"issuer": ISSUER, "token_endpoint": ISSUER + "/oauth/token"}),
                refresh_resp,
            ]
            mgr = TokenManager(
                Credentials("p1", "old-tok", "ref-1", expires_at=10.0),
                path=spath,
                session=rsess,
                clock=lambda: 100.0,
            )
            expected_code = "AUTHENTICATION_REQUIRED" if idx == 0 else "REFRESH_OUTCOME_UNKNOWN"
            with pytest.raises(MetaMaskError, match=expected_code):
                mgr()
            mgr.close()

        # verify_identity errors: bad sub/jti, non-200 introspect, inactive introspect, network error
        vsess = Mock(spec=requests.Session)
        vtm = TokenManager(Credentials("p1", "tok"), session=vsess)
        with pytest.raises(MetaMaskError, match="REFRESH_IDENTITY_UNVERIFIED"):
            vtm.verify_identity(Credentials("p1", _jwt({"sub": "wrong", "jti": "j1"})))
        with pytest.raises(MetaMaskError, match="REFRESH_IDENTITY_UNVERIFIED"):
            vtm.verify_identity(Credentials("p1", _jwt({"sub": "p1"})))

        good_jwt = _jwt({"sub": "p1", "jti": "j1"})
        vsess.request.return_value = _resp(500)
        with pytest.raises(MetaMaskError, match="REFRESH_IDENTITY_UNVERIFIED"):
            vtm.verify_identity(Credentials("p1", good_jwt))

        vsess.request.return_value = _resp(200, json_body={"active": False})
        with pytest.raises(MetaMaskError, match="REFRESH_IDENTITY_UNVERIFIED"):
            vtm.verify_identity(Credentials("p1", good_jwt))

        vsess.request.side_effect = requests.Timeout("slow")
        with pytest.raises(MetaMaskError, match="REFRESH_IDENTITY_UNVERIFIED"):
            vtm.verify_identity(Credentials("p1", good_jwt))


# ---------------------------------------------------------------------------
# models.py
# ---------------------------------------------------------------------------


class TestModelsGaps:
    def test_decimal_and_token_asset_validation(self):
        with pytest.raises(MetaMaskError, match="INVALID_AMOUNT"):
            decimal("not-a-decimal")
        with pytest.raises(MetaMaskError, match="INVALID_AMOUNT"):
            decimal(True)

        with pytest.raises(MetaMaskError, match="INVALID_ASSET"):
            TokenAsset.parse({"symbol": "", "chainId": 1, "address": "native", "decimals": 18})
        with pytest.raises(MetaMaskError, match="INVALID_ASSET"):
            TokenAsset.parse({"symbol": "ETH", "chainId": 1, "address": "native", "decimals": True})
        with pytest.raises(MetaMaskError, match="INVALID_ASSET"):
            TokenAsset.parse({"symbol": "ETH", "chainId": 1, "address": "native", "decimals": 37})

        eth = TokenAsset.parse(SOURCE_ETH)
        with pytest.raises(MetaMaskError, match="INVALID_AMOUNT"):
            eth.to_atomic(Decimal("-1"))
        with pytest.raises(MetaMaskError, match="INVALID_AMOUNT"):
            eth.to_atomic(Decimal(2**256))
        with pytest.raises(MetaMaskError, match="INVALID_AMOUNT"):
            eth.from_atomic(-1)
        with pytest.raises(MetaMaskError, match="INVALID_AMOUNT"):
            eth.from_atomic(2**256)

    def test_binding_validation_errors(self):
        for patch in [
            {"network": "devnet"},
            {"enabled": "yes"},
            {"policyDigest": "short"},
            {"policyDigest": "z" * 64},
            {"markets": "BTC"},
            {"markets": [""]},
            {"chains": []},
            {"assets": "bad"},
            {"maxLeverage": 51},
            {"maxSlippageBps": 501},
        ]:
            with pytest.raises(MetaMaskError, match="INVALID_BINDING"):
                Binding.parse(_binding_dict(**patch))

    def test_perp_child_intent_validation_and_stop_limit_roundtrip(self):
        base = {"id": "c1", "side": "sell", "quantity": "1", "orderType": "limit", "tpsl": "tp", "limitPrice": "100"}
        with pytest.raises(MetaMaskError, match="Unknown child"):
            PerpChildIntent.parse({**base, "extra": 1})
        with pytest.raises(MetaMaskError, match="Unsupported child"):
            PerpChildIntent.parse({**base, "side": "hold"})
        with pytest.raises(MetaMaskError, match="reduce-only"):
            PerpChildIntent.parse({**base, "reduceOnly": False})
        with pytest.raises(MetaMaskError, match="take-profit"):
            PerpChildIntent.parse({**base, "tpsl": "sl"})
        with pytest.raises(MetaMaskError, match="separate stopPrice"):
            PerpChildIntent.parse({**base, "stopPrice": "90"})
        with pytest.raises(MetaMaskError, match="cannot specify limitPrice"):
            PerpChildIntent.parse(
                {"id": "c1", "side": "sell", "quantity": "1", "orderType": "stop", "tpsl": "sl", "stopPrice": "90", "limitPrice": "89"}
            )
        sl_lim = PerpChildIntent.parse(
            {
                "id": "c-sl",
                "side": "sell",
                "quantity": "1",
                "orderType": "stop_limit",
                "tpsl": "sl",
                "stopPrice": "90",
                "limitPrice": "89",
            }
        )
        assert sl_lim.record()["stopPrice"] == "90"
        assert sl_lim.record()["limitPrice"] == "89"

    def test_perp_intent_and_swap_intent_validation(self):
        simple = {
            "kind": "perp",
            "id": "p1",
            "symbol": "BTC",
            "side": "buy",
            "quantity": "1",
            "orderType": "limit",
            "limitPrice": "100",
        }
        tp = {"id": "c-tp", "side": "sell", "quantity": "1", "orderType": "limit", "tpsl": "tp", "limitPrice": "120"}
        sl = {"id": "c-sl", "side": "sell", "quantity": "1", "orderType": "stop", "tpsl": "sl", "stopPrice": "80"}

        for bad in [
            {**simple, "kind": "spot"},
            {**simple, "unexpected": 1},
            {**simple, "symbol": ""},
            {**simple, "orderClass": "weird"},
            {**simple, "tif": "fok"},
            {**simple, "reduceOnly": "no"},
            {**simple, "children": "not-list"},
            {**simple, "children": [tp]},
            {**simple, "orderType": "stop", "stopPrice": "90", "limitPrice": None, "tif": "ioc"},
            {**simple, "orderType": "stop", "stopPrice": "90", "limitPrice": "91"},
            {**simple, "orderType": "stop", "stopPrice": "90", "limitPrice": None, "tpsl": "other"},
            {**simple, "orderType": "limit", "limitPrice": "100", "stopPrice": "90"},
            {**simple, "orderClass": "bracket", "children": []},
            {**simple, "orderClass": "bracket", "children": [{**tp, "id": "p1"}]},
            {**simple, "orderClass": "bracket", "children": [{**tp, "quantity": "2"}]},
            {**simple, "orderClass": "bracket", "children": [tp, {**tp, "id": "c-tp2"}]},
            {**simple, "orderClass": "bracket", "orderType": "stop", "stopPrice": "95", "children": [tp]},
            {**simple, "orderClass": "bracket", "stopPrice": "95", "children": [tp]},
            {**simple, "orderClass": "oto", "children": [tp, sl]},
            {**simple, "orderClass": "bracket", "children": [{**tp, "side": "buy"}]},
            {
                "kind": "perp",
                "id": "o1",
                "symbol": "BTC",
                "side": "sell",
                "quantity": "1",
                "orderType": "limit",
                "orderClass": "oco",
                "reduceOnly": True,
                "children": [tp],
            },
            {
                "kind": "perp",
                "id": "o1",
                "symbol": "BTC",
                "side": "sell",
                "quantity": "1",
                "orderType": "limit",
                "orderClass": "oco",
                "limitPrice": "100",
                "reduceOnly": True,
                "children": [tp, sl],
            },
            {
                "kind": "perp",
                "id": "o1",
                "symbol": "BTC",
                "side": "sell",
                "quantity": "1",
                "orderType": "limit",
                "orderClass": "oco",
                "reduceOnly": True,
                "children": [{**tp, "side": "buy"}, sl],
            },
            {
                "kind": "perp",
                "id": "o1",
                "symbol": "BTC",
                "side": "sell",
                "quantity": "1",
                "orderType": "limit",
                "orderClass": "oco",
                "reduceOnly": False,
                "children": [tp, sl],
            },
        ]:
            with pytest.raises(MetaMaskError, match="INVALID_INTENT"):
                PerpIntent.parse(bad)

        with pytest.raises(MetaMaskError, match="INVALID_INTENT"):
            SwapIntent.parse({"kind": "perp"})
        with pytest.raises(MetaMaskError, match="INVALID_PAIR"):
            SwapIntent.parse(
                {
                    "kind": "swap",
                    "id": "sw1",
                    "input": SOURCE_ETH,
                    "output": SOURCE_ETH,
                    "inputAmount": "1",
                    "slippageBps": 50,
                }
            )


# ---------------------------------------------------------------------------
# journal.py
# ---------------------------------------------------------------------------


class TestJournalGaps:
    def test_sqlite_busy_fallback_message_matching(self):
        class LegacyOpError(sqlite3.OperationalError):
            sqlite_errorcode = None

        assert sqlite_busy(LegacyOpError("database is locked")) is True
        assert sqlite_busy(LegacyOpError("database table is locked: foo")) is True
        assert sqlite_busy(LegacyOpError("no such table")) is False

    def test_journal_path_safety_and_init_failures(self, tmp_path, monkeypatch):
        real = tmp_path / "real.sqlite"
        real.write_text("")
        link = tmp_path / "link.sqlite"
        link.symlink_to(real)
        with pytest.raises(MetaMaskError, match="UNSAFE_STATE"):
            Journal(link)

        world = tmp_path / "world_j"
        world.mkdir(mode=0o777)
        os.chmod(world, 0o777)
        try:
            with pytest.raises(MetaMaskError, match="UNSAFE_STATE"):
                Journal(world / "j.sqlite")
        finally:
            os.chmod(world, 0o700)

        # Non-busy OperationalError on owner db re-raises (line 100)
        jdir = tmp_path / "fail_owner"
        jdir.mkdir(mode=0o700)

        class BadOwner:
            def executescript(self, sql):
                raise sqlite3.OperationalError("corrupt file")

            def close(self):
                pass

        def bad_owner_connect(path, *args, **kwargs):
            Path(path).touch()
            return BadOwner()

        monkeypatch.setattr("lumibot.tools.metamask.journal.sqlite3.connect", bad_owner_connect)
        with pytest.raises(sqlite3.OperationalError, match="corrupt file"):
            Journal(jdir / "j.sqlite")

        # Failure during main db init cleans up owner + db (lines 105-109)
        monkeypatch.undo()
        real_connect = sqlite3.connect
        calls = {"n": 0}

        class BadMain:
            def executescript(self, sql):
                raise RuntimeError("schema fail")

            def close(self):
                calls["closed_main"] = True

        def fake_connect(path, *args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return real_connect(path, *args, **kwargs)
            Path(path).touch()
            return BadMain()

        monkeypatch.setattr("lumibot.tools.metamask.journal.sqlite3.connect", fake_connect)
        with pytest.raises(RuntimeError, match="schema fail"):
            Journal(jdir / "j2.sqlite")
        assert calls.get("closed_main") is True

    def test_journal_bind_submission_save_reserve_ack_and_nonce_errors(self, tmp_path):
        jdir = tmp_path / "jops"
        jdir.mkdir(mode=0o700)
        journal = Journal(jdir / "broker.sqlite")
        try:
            with pytest.raises(MetaMaskError, match="INVALID_BINDING"):
                journal.bind(_binding_dict(network="bad"))
            with pytest.raises(MetaMaskError, match="INVALID_BINDING"):
                journal.bind(_binding_dict(expiresAt=True))

            b1 = _binding_dict()
            journal.bind(b1)
            # Duplicate wallet on another agent hits sqlite3.IntegrityError -> WALLET_ALREADY_BOUND
            with pytest.raises(MetaMaskError, match="WALLET_ALREADY_BOUND"):
                journal.bind(_binding_dict(id="agent-2"))

            with pytest.raises(MetaMaskError, match="NOT_FOUND"):
                journal.binding("no-such-agent")

            # submission revoked & policy changed
            revoked = _binding_dict(id="revoked-agent", wallet=WALLET_2, enabled=False)
            journal.bind(revoked)
            with pytest.raises(MetaMaskError, match="REVOKED"):
                with journal.submission("revoked-agent", revoked):
                    pass
            with pytest.raises(MetaMaskError, match="POLICY_CHANGED"):
                with journal.submission("agent", {**b1, "maxOrderUsd": "999"}):
                    pass

            # owner_operations reads all 3 tables
            journal.db.execute(
                "INSERT INTO policy_approvals VALUES (?,?,?)",
                ("pa-1", WALLET, json.dumps({"id": "pa-1"})),
            )
            journal.db.execute(
                "INSERT INTO native_funding VALUES (?,?,?,?)",
                ("agent", "nf-1", WALLET, json.dumps({"id": "nf-1"})),
            )
            journal.db.execute(
                "INSERT INTO collateral_transfers VALUES (?,?,?,?)",
                ("agent", "ct-1", WALLET, json.dumps({"id": "ct-1", "state": "confirmed"})),
            )
            owner_ops = journal.owner_operations("agent")
            assert owner_ops["policy_approvals"] == [{"id": "pa-1"}]
            assert owner_ops["native_funding"] == [{"id": "nf-1"}]
            assert owner_ops["collateral_transfers"] == [{"id": "ct-1", "state": "confirmed"}]

            # save validation errors
            now = int(time.time() * 1000)
            op = {
                "id": "op-1",
                "agent": "agent",
                "request": {"id": "op-1", "kind": "perp"},
                "createdAt": now - 90_000_000,
                "updatedAt": now - 90_000_000,
                "state": "filled",
                "reservedUsd": "10",
                "filledQuantity": "1",
                "fees": [],
                "hashes": [],
            }
            with pytest.raises(MetaMaskError, match="INVALID_STATE"):
                journal.save({**op, "state": "bogus"})
            with pytest.raises(MetaMaskError, match="INVALID_AMOUNT"):
                journal.save({**op, "feeAdjustedReservationUsd": "5"})
            journal.save(op)
            with pytest.raises(MetaMaskError, match="ID_CONFLICT"):
                journal.save({**op, "request": {"id": "op-1", "kind": "swap"}})
            with pytest.raises(MetaMaskError, match="RESERVATION_IMMUTABLE"):
                journal.save({**op, "reservedUsd": "20"})
            with pytest.raises(MetaMaskError, match="FILL_REGRESSION"):
                journal.save({**op, "filledQuantity": "0.5"})

            # replace_if_unchanged: missing op -> NOT_FOUND; unchanged false returns current; error rolls back
            with pytest.raises(MetaMaskError, match="NOT_FOUND"):
                journal.replace_if_unchanged({**op, "id": "missing"}, {**op, "id": "missing"})
            res = journal.replace_if_unchanged({**op, "state": "open"}, {**op, "state": "canceled"})
            assert res["state"] == "filled"
            with pytest.raises(MetaMaskError, match="INVALID_STATE"):
                journal.replace_if_unchanged(op, {**op, "state": "bogus"})

            # reserve: skips old filled op (>24h ago) & checks ORDER_LIMIT
            b_cur = journal.binding("agent")
            with pytest.raises(MetaMaskError, match="ORDER_LIMIT"):
                journal.reserve("agent", {"id": "op-big", "kind": "perp"}, "150", expected_binding=b_cur, now=now)

            # acknowledge_fee_overrun: NOT_FOUND, FEE_VALUATION_REQUIRED, and already-reviewed (budgetReviewRequired=False)
            with pytest.raises(MetaMaskError, match="NOT_FOUND"):
                journal.acknowledge_fee_overrun("agent", "no-op", {"a": 1})
            overrun = {"chainId": 1, "reservedAtomic": "10", "actualAtomic": "20"}
            op_over = {
                **op,
                "id": "op-over",
                "request": {"id": "op-over", "kind": "swap"},
                "budgetReviewRequired": True,
                "feeBudgetOverrun": overrun,
            }
            journal.save(op_over)
            with pytest.raises(MetaMaskError, match="FEE_VALUATION_REQUIRED"):
                journal.acknowledge_fee_overrun("agent", "op-over", overrun)

            op_rev = {
                **op,
                "id": "op-rev",
                "request": {"id": "op-rev", "kind": "swap"},
                "budgetReviewRequired": False,
                "feeBudgetOverrun": overrun,
                "feeAdjustedReservationUsd": "12",
            }
            journal.save(op_rev)
            assert journal.acknowledge_fee_overrun("agent", "op-rev", overrun)["budgetReviewRequired"] is False

            # next_nonce rollback on malformed persisted nonce
            journal.set_metadata("nonce", "not-an-int")
            with pytest.raises(ValueError):
                journal.next_nonce(now=now)
        finally:
            journal.close()


# ---------------------------------------------------------------------------
# provider.py
# ---------------------------------------------------------------------------


class TestProviderGaps:
    def test_credentials_validation_errors(self):
        with pytest.raises(ValueError, match="nonempty provider token"):
            Credentials("p1", "has space")
        with pytest.raises(ValueError, match="finite Unix seconds"):
            Credentials("p1", "tok", expires_at=float("inf"))

        for cfg in [
            {"PROJECT_ID": "p1", "ACCESS_TOKEN": "a", "CLI_TOKEN": "b"},
            {"PROJECT_ID": "p1"},
            {"PROJECT_ID": "p1", "CLI_TOKEN": "a:b:c:d:e"},
            {"PROJECT_ID": "p1", "CLI_TOKEN": "a:"},
            {"PROJECT_ID": "p1", "ACCESS_TOKEN": "a", "REFRESH_TOKEN": 123},
            {"PROJECT_ID": "p1", "ACCESS_TOKEN": "a", "EXPIRES_AT": True},
        ]:
            with pytest.raises(ValueError):
                Credentials.from_config(cfg)

        # CLI_TOKEN without colon (single piece)
        single = Credentials.from_config({"PROJECT_ID": "p1", "CLI_TOKEN": "just-access"})
        assert single.access_token == "just-access" and single.refresh_token is None

    def test_provider_credentials_response_policy_signatures_and_transactions(self):
        # Callable returning non-Credentials, project change, expired
        with pytest.raises(ValueError, match="must return Credentials"):
            MetaMaskProvider(lambda: "nope")

        state = {"creds": Credentials("p1", "tok")}
        sess = Mock(spec=requests.Session)
        prov = MetaMaskProvider(lambda: state["creds"], session=sess)

        state["creds"] = Credentials("p2", "tok")
        with pytest.raises(MetaMaskError, match="PROJECT_MISMATCH"):
            prov.credentials()

        state["creds"] = Credentials("p1", "tok", expires_at=1.0)
        with pytest.raises(MetaMaskError, match="AUTHENTICATION_REQUIRED"):
            prov.credentials()

        state["creds"] = Credentials("p1", "tok")

        # HTTP 404, 400 invalid JSON, 400 other code, 500, invalid JSON 200
        sess.request.return_value = _resp(404)
        with pytest.raises(MetaMaskError, match="NOT_FOUND"):
            prov._request("GET", "wallets")

        sess.request.return_value = _resp(400, json_error=True)
        with pytest.raises(MetaMaskError, match="PROVIDER_ERROR"):
            prov._request("GET", "wallets")

        sess.request.return_value = _resp(400, json_body={"code": "OTHER_BAD_REQUEST"})
        with pytest.raises(MetaMaskError, match="PROVIDER_ERROR"):
            prov._request("GET", "wallets")

        sess.request.return_value = _resp(200, json_error=True)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            prov._request("GET", "wallets")

        # wallets() missing list; verify_wallet non-evm namespace
        sess.request.return_value = _resp(200, json_body={"wallets": "not-list"})
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            prov.wallets()

        sess.request.return_value = _resp(
            200, json_body={"wallets": [{"address": WALLET, "type": "derived", "namespace": "solana"}]}
        )
        with pytest.raises(MetaMaskError, match="WALLET_MISMATCH"):
            prov.verify_wallet(WALLET)

        # policy invalid YAML and non-dict YAML
        mode_ok = _resp(200, json_body={"projectId": "p1", "walletAddress": WALLET, "mode": "safe"})
        sess.request.side_effect = [
            mode_ok,
            _resp(200, text="a: [unclosed", headers={"Content-Type": "text/yaml"}),
        ]
        with pytest.raises(MetaMaskError, match="INVALID_POLICY"):
            prov.policy(WALLET)

        sess.request.side_effect = [
            mode_ok,
            _resp(200, text="- item1\n- item2", headers={"Content-Type": "text/yaml"}),
        ]
        with pytest.raises(MetaMaskError, match="INVALID_POLICY"):
            prov.policy(WALLET)

        sess.request.side_effect = None

        # _signature_job edge cases
        base_job = {
            "requestId": "req-1",
            "walletAddress": WALLET,
            "method": "eth_signTypedData_v4",
            "origin": "metamask",
            "chainId": HYPERLIQUID_SIGNING_CHAIN,
        }
        with pytest.raises(MetaMaskError, match="INVALID_SIGNING_STATE"):
            MetaMaskProvider._signature_job({**base_job, "status": "MYSTERY"}, "req-1", WALLET, "testnet")
        with pytest.raises(MetaMaskError, match="INVALID_SIGNATURE"):
            MetaMaskProvider._signature_job(
                {**base_job, "status": "SIGNED", "signature": "0x1234"}, "req-1", WALLET, "testnet"
            )
        with pytest.raises(MetaMaskError, match="INVALID_SIGNING_STATE"):
            MetaMaskProvider._signature_job(
                {**base_job, "status": "SIGNING", "signature": "0x" + "1" * 130}, "req-1", WALLET, "testnet"
            )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            MetaMaskProvider._signature_job(
                {**base_job, "status": "FAILED", "failureCode": 123}, "req-1", WALLET, "testnet"
            )

        # submit_signature invalid network; signature invalid network/origin; approval()
        with pytest.raises(ValueError, match="NETWORK"):
            prov.submit_signature("req-1", WALLET, "devnet", {}, {})
        with pytest.raises(ValueError, match="NETWORK"):
            prov.signature("req-1", WALLET, "devnet")
        with pytest.raises(ValueError, match="origin"):
            prov.signature("req-1", WALLET, "testnet", origin="evil")

        sess.request.return_value = _resp(200, json_body={"status": "PENDING"})
        assert prov.approval("req-1") == {"status": "PENDING"}

        # _transaction_job edge cases
        tx = {
            "from": WALLET,
            "to": TARGET,
            "chainId": 1,
            "nonce": 0,
            "data": "0x1234",
            "value": "0x0",
            "gasLimit": "0x5208",
            "maxFeePerGas": "0x10",
            "maxPriorityFeePerGas": "0x1",
        }
        with pytest.raises(MetaMaskError, match="JOB_MISMATCH"):
            MetaMaskProvider._transaction_job({"requestId": "other", "status": "SIGNING"}, "req-1", tx)
        with pytest.raises(MetaMaskError, match="JOB_CONTEXT_MISMATCH"):
            MetaMaskProvider._transaction_job(
                {"requestId": "req-1", "status": "SIGNING", "tx": {**tx, "value": "not-hex"}}, "req-1", tx
            )
        with pytest.raises(MetaMaskError, match="INVALID_TRANSACTION_STATE"):
            MetaMaskProvider._transaction_job({"requestId": "req-1", "status": "BOGUS"}, "req-1", tx)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            MetaMaskProvider._transaction_job(
                {"requestId": "req-1", "status": "CONFIRMED", "txHash": "0xbad"}, "req-1", tx
            )

        # submit_transaction with quote_id & intent
        sess.request.return_value = _resp(200, json_body={"requestId": "req-1", "status": "AWAITING_MFA"})
        out = prov.submit_transaction("req-1", tx, quote_id="q-1", intent="Same-chain swap")
        assert out["status"] == "AWAITING_MFA"
        sent_body = sess.request.call_args.kwargs["json"]
        assert sent_body["bridgeQuoteId"] == "q-1" and sent_body["txIntent"] == "Same-chain swap"

        prov.close()  # _owns_session is False
        sess.close.assert_not_called()

        owned = MetaMaskProvider(Credentials("p1", "tok"))
        owned.close()  # _owns_session is True


# ---------------------------------------------------------------------------
# metamask_client.py
# ---------------------------------------------------------------------------


class TestMetaMaskClientGaps:
    def test_token_payload_and_network_validation(self):
        with pytest.raises(ValueError, match="chain_id"):
            token_payload(Asset("BTC", asset_type="crypto_future"))
        with pytest.raises(ValueError, match="NETWORK"):
            MetaMaskClient({"NETWORK": "local"})

    def test_venue_import_error_and_lazy_properties(self, tmp_path, monkeypatch):
        client = MetaMaskClient({"NETWORK": "testnet"})
        monkeypatch.setitem(sys.modules, "lumibot.tools.metamask.venue", None)
        with pytest.raises(ImportError, match="lumibot\\[metamask\\]"):
            _ = client.venue
        monkeypatch.undo()

        # Journal missing STATE_FILE -> ValueError
        with pytest.raises(ValueError, match="STATE_FILE"):
            _ = client.journal

        # Provider with LEGACY_SESSION_FILE validation error
        bad_mig = MetaMaskClient(
            {"NETWORK": "testnet", "LEGACY_SESSION_FILE": str(tmp_path / "l.json"), "ACCESS_TOKEN": "t", "PROJECT_ID": "p"}
        )
        with pytest.raises(ValueError, match="Legacy migration"):
            _ = bad_mig.provider

        # Provider with SESSION_FILE + PROJECT_MISMATCH
        sdir = tmp_path / "client_s"
        sdir.mkdir(mode=0o700)
        spath = sdir / "session.json"
        tm = TokenManager(Credentials("proj-real", "acc-1"), path=spath)
        tm.close()

        mismatch = MetaMaskClient({"NETWORK": "testnet", "SESSION_FILE": str(spath), "PROJECT_ID": "proj-other"})
        with pytest.raises(MetaMaskAPIError, match="PROJECT_MISMATCH"):
            _ = mismatch.provider

        # Provider with LEGACY_SESSION_FILE happy path
        leg_dir = tmp_path / "leg_client"
        leg_dir.mkdir(mode=0o700)
        leg_file = leg_dir / "legacy.json"
        leg_file.write_text(
            json.dumps(
                {
                    "schemaVersion": "1.0.0",
                    "data": {"projectId": "proj-leg", "cliToken": "acc-l", "cliRefreshToken": "ref-l"},
                }
            )
        )
        os.chmod(leg_file, 0o600)
        new_sess = sdir / "migrated.json"
        with MetaMaskClient(
            {
                "NETWORK": "testnet",
                "LEGACY_SESSION_FILE": str(leg_file),
                "SESSION_FILE": str(new_sess),
                "PROJECT_ID": "proj-leg",
                "STATE_FILE": str(sdir / "state.sqlite"),
            }
        ) as c_leg:
            assert c_leg.provider.credentials().project_id == "proj-leg"
            assert c_leg.journal is not None
            assert c_leg.venue.network == "testnet"

    def test_authorize_submit_orders_ack_evm_and_delegates(self, tmp_path):
        sdir = tmp_path / "client_full"
        sdir.mkdir(mode=0o700)
        cfg = {
            "NETWORK": "mainnet",
            "AGENT_ID": "agent",
            "WALLET_ADDRESS": WALLET,
            "STATE_FILE": str(sdir / "state.sqlite"),
        }
        client = MetaMaskClient(cfg)
        provider = Mock()
        provider.credentials.return_value = Credentials("proj-1", "tok")
        provider.verify_wallet.return_value = {"address": WALLET, "type": "derived"}
        provider.policy.return_value = GuardPolicy("policy", "a" * 64)
        client._provider = provider

        venue = Mock()
        venue.account.return_value = {"cash": "10", "equity": "10", "positionsValue": "0", "currency": "USDC", "positions": []}
        venue.market.return_value = Market("BTC", 0, 5, 40)
        venue.price.return_value = Decimal("50000")
        venue.prices.return_value = {"BTC": Decimal("50000")}
        venue.l2_book.return_value = {"symbol": "BTC", "bid": Decimal("49999"), "ask": Decimal("50001")}
        venue.candles.return_value = []
        venue.funding.return_value = []
        venue.ledger.return_value = []
        client._venue = venue

        # authorize identity mismatch
        with pytest.raises(MetaMaskAPIError, match="IDENTITY_MISMATCH"):
            client.authorize(_binding_dict(wallet=WALLET_2))

        # authorize policy changed
        with pytest.raises(MetaMaskAPIError, match="POLICY_CHANGED"):
            client.authorize(_binding_dict(policyDigest="b" * 64))

        # authorize happy path
        verified = client.authorize(_binding_dict())
        assert verified == {"agent": "agent", "wallet": WALLET, "network": "mainnet"}

        # owner_operations
        assert set(client.owner_operations()) == {"policy_approvals", "native_funding", "collateral_transfers"}

        # evm property lazy init
        evm_inst = client.evm
        assert isinstance(evm_inst, EvmWallet)

        # Replace evm with mock for clean delegation tests
        evm_mock = Mock()
        evm_mock.submit.return_value = {"id": "sw-1", "state": "filled"}
        evm_mock.order.return_value = {"id": "sw-1", "state": "filled"}
        evm_mock.account.return_value = {"cash": "0", "equity": "5", "positionsValue": "5", "currency": "USD", "positions": []}
        evm_mock.price.return_value = Decimal("2000")
        client._evm = evm_mock
        evm_inst.close()

        assert client.submit({"kind": "swap", "id": "sw-1"})["id"] == "sw-1"

        # get_order dispatches swap to evm.order
        client.journal.save(
            {
                "id": "sw-1",
                "agent": "agent",
                "request": {"kind": "swap", "id": "sw-1"},
                "createdAt": 1,
                "updatedAt": 1,
                "state": "filled",
                "reservedUsd": "10",
                "filledQuantity": "1",
                "fees": [],
                "hashes": [],
                "budgetReviewRequired": True,
                "feeBudgetOverrun": {"chainId": 1, "reservedAtomic": "1", "actualAtomic": "2"},
                "feeAdjustedReservationUsd": "11",
            }
        )
        assert client.get_order("sw-1")["id"] == "sw-1"

        # acknowledge_fee_overrun policy mismatch then happy path
        provider.policy.return_value = GuardPolicy("changed", "f" * 64)
        with pytest.raises(MetaMaskAPIError, match="POLICY_CHANGED"):
            client.acknowledge_fee_overrun("sw-1", {"chainId": 1, "reservedAtomic": "1", "actualAtomic": "2"})
        provider.policy.return_value = GuardPolicy("policy", "a" * 64)
        acked = client.acknowledge_fee_overrun("sw-1", {"chainId": 1, "reservedAtomic": "1", "actualAtomic": "2"})
        assert acked["budgetReviewRequired"] is False

        # account/market/price/prices/quote/token_price/candles/funding/cash_history delegates
        assert client.account("spot")["currency"] == "USD"
        assert client.account("perp")["currency"] == "USDC"
        assert client.market("BTC").symbol == "BTC"
        assert client.price("BTC") == Decimal("50000")
        assert client.prices(["BTC"], allow_missing=True) == {"BTC": Decimal("50000")}
        assert client.quote("BTC")["symbol"] == "BTC"
        assert client.token_price(SOURCE_ETH) == Decimal("2000")
        assert client.token_price(SOURCE_ETH, DEST_USDC) == Decimal("2000")
        assert client.candles("BTC", "1m", 0, 60_000) == []
        assert client.funding(0, 60_000, "BTC") == []
        assert set(client.cash_history(0, 60_000)) == {"userFunding", "userNonFundingLedgerUpdates"}
        client.close()


# ---------------------------------------------------------------------------
# venue.py
# ---------------------------------------------------------------------------


class TestVenueGaps:
    def test_module_helpers_edge_cases(self, monkeypatch):
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            ledger_identity({"hash": TX_HASH, "time": 1, "delta": {"type": ""}})
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            ledger_identity({"hash": TX_HASH, "time": 1, "delta": {"type": "deposit", "coin": ["bad"]}})

        with pytest.raises(ValueError, match="market symbol"):
            canonical_symbol("", ["BTC"])
        with pytest.raises(TypeError, match="Unsupported typed-data"):
            _json_bytes(object())
        with pytest.raises(ValueError, match="Explicit network"):
            action_typed_data({"type": "order"}, -1, "testnet")
        with pytest.raises(ValueError, match="Explicit network"):
            action_typed_data({"type": "order"}, True, "testnet")

        data = action_typed_data({"type": "updateLeverage", "asset": 0, "isCross": True, "leverage": 1}, 1, "testnet")
        with pytest.raises(MetaMaskError, match="INVALID_SIGNATURE"):
            signature_parts(data, "0xbad", SIGNER_WALLET)

        # Valid signature format but invalid recovery byte (mock recover_message to return SIGNER_WALLET)
        monkeypatch.setattr(Account, "recover_message", lambda *a, **kw: SIGNER_WALLET)
        bad_v_sig = "0x" + "11" * 64 + "25"  # 0x25 = 37 not in (27, 28)
        with pytest.raises(MetaMaskError, match="recovery identifier"):
            signature_parts(data, bad_v_sig, SIGNER_WALLET)

    def test_venue_init_post_market_and_prices_errors(self):
        with pytest.raises(ValueError, match="NETWORK"):
            HyperliquidVenue("devnet")

        sess = Mock(spec=requests.Session)
        venue = HyperliquidVenue("testnet", session=sess)

        # _post non-2xx & bad JSON for both mutation=False and mutation=True
        sess.request.return_value = _resp(503)
        with pytest.raises(MetaMaskError, match="VENUE_UNAVAILABLE"):
            venue._post("/info", {}, mutation=False)
        with pytest.raises(MetaMaskError, match="VENUE_OUTCOME_UNKNOWN"):
            venue._post("/exchange", {}, mutation=True)

        sess.request.return_value = _resp(200, json_error=True)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue._post("/info", {}, mutation=False)
        with pytest.raises(MetaMaskError, match="VENUE_OUTCOME_UNKNOWN"):
            venue._post("/exchange", {}, mutation=True)

        # market() validations & dex errors & cache eviction
        with pytest.raises(ValueError, match="market symbol"):
            venue.market("")

        sess.request.return_value = _resp(200, json_body="not-a-list")
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.market("xyz:BTC")

        sess.request.return_value = _resp(200, json_body=[None, {"name": "other"}])
        with pytest.raises(MetaMaskError, match="UNKNOWN_MARKET"):
            venue.market("xyz:BTC")

        sess.request.return_value = _resp(200, json_body=[None, {"name": "xyz"}, {"name": "XYZ"}])
        with pytest.raises(MetaMaskError, match="AMBIGUOUS_MARKET"):
            venue.market("xyz:BTC")

        sess.request.return_value = _resp(200, json_body={"universe": "bad"})
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.market("BTC")

        sess.request.return_value = _resp(200, json_body={"universe": [{"name": "BTC", "szDecimals": 9, "maxLeverage": 5}]})
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.market("BTC")

        sess.request.return_value = _resp(
            200,
            json_body={
                "universe": [
                    {"name": "BTC", "szDecimals": 5, "maxLeverage": 5},
                    {"name": "BTC", "szDecimals": 5, "maxLeverage": 5},
                ]
            },
        )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.market("BTC")

        sess.request.return_value = _resp(
            200, json_body={"universe": [{"name": "BTC", "szDecimals": 5, "maxLeverage": 5, "isDelisted": "no"}]}
        )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.market("BTC")

        # Cache eviction on refresh when expired
        venue._markets["OLD"] = Market("OLD", 0, 5, 10)
        venue._markets["xyz:KEEP"] = Market("xyz:KEEP", 110000, 5, 10)
        venue._market_times[""] = 0.0
        sess.request.return_value = _resp(200, json_body={"universe": [{"name": "BTC", "szDecimals": 5, "maxLeverage": 10}]})
        assert venue.market("BTC").symbol == "BTC"
        assert "OLD" not in venue._markets and "xyz:KEEP" in venue._markets

        # prices() edge cases
        assert venue.prices([]) == {}
        with pytest.raises(ValueError, match="market symbol"):
            venue.prices([""])

        # prices with unknown dex symbol: allow_missing=True skips, False raises
        sess.request.return_value = _resp(200, json_body=[None])
        assert venue.prices(["missingdex:COIN"], allow_missing=True) == {}
        with pytest.raises(MetaMaskError, match="UNKNOWN_MARKET"):
            venue.prices(["missingdex:COIN"], allow_missing=False)

        # prices invalid metaAndAssetCtxs shapes
        sess.request.return_value = _resp(200, json_body={"not": "list"})
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.prices(["BTC"])
        sess.request.return_value = _resp(200, json_body=[{"universe": [{"name": "BTC"}]}, []])
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.prices(["BTC"])
        sess.request.return_value = _resp(200, json_body=[{"universe": [{"name": "BTC"}]}, [{"markPx": "100"}]])
        assert venue.prices(["ETH"], allow_missing=True) == {}

        venue.close()  # _owns_session False
        owned_venue = HyperliquidVenue("testnet")
        owned_venue.close()  # _owns_session True

    def test_venue_l2_book_order_wire_and_grouped_errors(self):
        sess = Mock(spec=requests.Session)
        venue = HyperliquidVenue("testnet", session=sess)
        btc = Market("BTC", 0, 5, 40)
        venue._markets["BTC"] = btc
        venue._market_times[""] = time.monotonic()

        # l2_book malformed responses + empty book
        for bad_book in [
            {"coin": "ETH", "time": 1, "levels": [[], []]},
            {"coin": "BTC", "time": -1, "levels": [[], []]},
            {"coin": "BTC", "time": 1, "levels": [[]]},
            {"coin": "BTC", "time": 1, "levels": ["bad", []]},
            {"coin": "BTC", "time": 1, "levels": [[{"px": "100", "sz": "-1"}], []]},
        ]:
            sess.request.return_value = _resp(200, json_body=bad_book)
            with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
                venue.l2_book("BTC")

        sess.request.return_value = _resp(200, json_body={"coin": "BTC", "time": 100, "levels": [[], []]})
        book = venue.l2_book("BTC")
        assert book["bid"] is None and book["ask"] is None

        # _slippage_bound_price & _normalize_directional_price errors
        with pytest.raises(ValueError, match="Slippage"):
            venue._slippage_bound_price(Decimal("100"), "buy", 0, btc)
        with pytest.raises(ValueError, match="Slippage"):
            venue._slippage_bound_price(Decimal("100"), "buy", True, btc)
        tiny_mkt = Market("TINY", 1, 6, 10)  # 6 - 6 = 0 decimal places
        with pytest.raises(MetaMaskError, match="PRICE_PRECISION"):
            venue._slippage_bound_price(Decimal("0.1"), "buy", 50, tiny_mkt)
        with pytest.raises(MetaMaskError, match="PRICE_PRECISION"):
            venue._normalize_directional_price(Decimal("0.01"), "buy", tiny_mkt)

        # _build_order_wire validation errors
        common = dict(
            side="buy",
            quantity=Decimal("1"),
            kind="limit",
            limit=Decimal("100"),
            stop_price=None,
            tif="gtc",
            reduce_only=False,
            client_id=CLOID,
            slippage_bps=50,
        )
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue._build_order_wire(btc, **{**common, "side": "hold"})
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue._build_order_wire(btc, **{**common, "tif": "fok"})
        with pytest.raises(ValueError, match="client order ID"):
            venue._build_order_wire(btc, **{**common, "client_id": "bad"})
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue._build_order_wire(btc, **{**common, "kind": "stop", "stop_price": Decimal("90"), "tif": "ioc"})
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue._build_order_wire(btc, **{**common, "kind": "stop", "stop_price": Decimal("90"), "tpsl": "weird"})
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue._build_order_wire(btc, **{**common, "kind": "limit", "as_trigger": True, "tpsl": "sl"})
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue._build_order_wire(btc, **{**common, "kind": "market", "as_trigger": True, "tpsl": "sl"})

        # Delisted market in order_action & grouped_order_action
        venue._markets["DELIST"] = Market("DELIST", 2, 5, 10, delisted=True)
        with pytest.raises(MetaMaskError, match="MARKET_DELISTED"):
            venue.order_action("DELIST", "buy", Decimal("1"), "limit", Decimal("100"), "gtc", False, CLOID)
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue.grouped_order_action("BTC", [], "badGroup")
        with pytest.raises(MetaMaskError, match="UNSUPPORTED_ORDER"):
            venue.grouped_order_action("BTC", [], "normalTpsl")
        with pytest.raises(MetaMaskError, match="MARKET_DELISTED"):
            venue.grouped_order_action(
                "DELIST",
                [{"side": "buy", "quantity": Decimal("1"), "kind": "limit", "limit": Decimal("100"), "reduce_only": False, "client_id": CLOID}],
                "normalTpsl",
            )

    def test_venue_fees_leverage_account_candles_fills_funding_ledger(self):
        sess = Mock(spec=requests.Session)
        venue = HyperliquidVenue("testnet", session=sess)
        venue._markets["BTC"] = Market("BTC", 0, 5, 40)
        venue._market_times[""] = time.monotonic()

        # submit_action with expires_after (line 504) & fee_rate happy path (line 512)
        sess.request.return_value = _resp(200, json_body={"status": "ok"})
        assert venue.submit_action({"type": "order"}, 1, {"r": "0x1", "s": "0x2", "v": 27}, expires_after=999) == {"status": "ok"}
        sess.request.return_value = _resp(200, json_body={"userCrossRate": "0.0005", "userAddRate": "0.0002"})
        assert venue.fee_rate(WALLET) == Decimal("0.0005")

        # fee_rate > 0.01
        sess.request.return_value = _resp(200, json_body={"userCrossRate": "0.02", "userAddRate": "0.001"})
        with pytest.raises(MetaMaskError, match="FEE_RATE_UNSUPPORTED"):
            venue.fee_rate(WALLET)

        # leverage: happy, identity mismatch, bad mode
        sess.request.return_value = _resp(
            200, json_body={"user": WALLET, "coin": "BTC", "leverage": {"type": "cross", "value": 5}}
        )
        assert venue.leverage(WALLET, "BTC") == {"type": "cross", "value": 5}

        sess.request.return_value = _resp(
            200, json_body={"user": WALLET_2, "coin": "BTC", "leverage": {"type": "cross", "value": 5}}
        )
        with pytest.raises(MetaMaskError, match="ACCOUNT_IDENTITY_MISMATCH"):
            venue.leverage(WALLET, "BTC")

        sess.request.return_value = _resp(
            200, json_body={"user": WALLET, "coin": "BTC", "leverage": {"type": "weird", "value": 5}}
        )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.leverage(WALLET, "BTC")

        # account: unifiedAccount errors, default negative margin, missing assetPositions, positions parsing
        ch_ok = {
            "marginSummary": {"accountValue": "100", "totalMarginUsed": "10"},
            "withdrawable": "90",
            "assetPositions": [
                {"position": {"coin": "ETH", "szi": "0", "positionValue": "0", "unrealizedPnl": "0"}},
                {"position": {"coin": "BTC", "szi": "1.5", "positionValue": "75000", "unrealizedPnl": "500", "entryPx": "49500"}},
                {"position": {"coin": "SOL", "szi": "-2", "positionValue": "200", "unrealizedPnl": "-5"}},
            ],
        }
        sess.request.side_effect = [
            _resp(200, json_body="unifiedAccount"),
            _resp(200, json_body=ch_ok),
            _resp(200, json_body={"balances": "not-list"}),
        ]
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.account(WALLET)

        sess.request.side_effect = [
            _resp(200, json_body="unifiedAccount"),
            _resp(200, json_body=ch_ok),
            _resp(200, json_body={"balances": [{"coin": "USDC", "token": 99, "total": "100", "hold": "0"}]}),
        ]
        with pytest.raises(MetaMaskError, match="ACCOUNT_BALANCE_MISMATCH"):
            venue.account(WALLET)

        sess.request.side_effect = [
            _resp(200, json_body="unifiedAccount"),
            _resp(200, json_body=ch_ok),
            _resp(200, json_body={"balances": [{"coin": "USDC", "token": 0, "total": "100", "hold": "-1"}]}),
        ]
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.account(WALLET)

        # default mode negative totalMarginUsed
        sess.request.side_effect = [
            _resp(200, json_body="default"),
            _resp(
                200,
                json_body={
                    "marginSummary": {"accountValue": "100", "totalMarginUsed": "-5"},
                    "withdrawable": "90",
                    "assetPositions": [],
                },
            ),
        ]
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.account(WALLET)

        # default mode missing assetPositions
        sess.request.side_effect = [
            _resp(200, json_body="default"),
            _resp(
                200,
                json_body={
                    "marginSummary": {"accountValue": "100", "totalMarginUsed": "5"},
                    "withdrawable": "90",
                    "assetPositions": "bad",
                },
            ),
        ]
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.account(WALLET)

        # position missing coin
        sess.request.side_effect = [
            _resp(200, json_body="default"),
            _resp(
                200,
                json_body={
                    "marginSummary": {"accountValue": "100", "totalMarginUsed": "5"},
                    "withdrawable": "90",
                    "assetPositions": [{"position": {"coin": "", "szi": "1", "positionValue": "10", "unrealizedPnl": "0"}}],
                },
            ),
        ]
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.account(WALLET)

        # valid default account with positions (0-size skipped, with & without entryPx)
        sess.request.side_effect = [
            _resp(200, json_body="default"),
            _resp(200, json_body=ch_ok),
        ]
        acc = venue.account(WALLET)
        assert len(acc["positions"]) == 2
        assert acc["positions"][0]["entryPrice"] == "49500"
        assert "entryPrice" not in acc["positions"][1]

        # candles validation & edge cases
        sess.request.side_effect = None
        with pytest.raises(ValueError, match="candle bounds"):
            venue.candles("BTC", "bad", 0, 60_000)
        with pytest.raises(MetaMaskError, match="CANDLE_HISTORY_INCOMPLETE"):
            venue.candles("BTC", "1m", 0, 5001 * 60_000)

        sess.request.return_value = _resp(200, json_body="not-list")
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.candles("BTC", "1m", 0, 120_000)

        sess.request.return_value = _resp(
            200, json_body=[{"s": "ETH", "i": "1m", "t": 0, "T": 59999, "o": "1", "h": "2", "l": "1", "c": "1", "v": "1"}]
        )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.candles("BTC", "1m", 0, 120_000)

        # out-of-window candle skipped + valid 1M bar
        sess.request.return_value = _resp(
            200,
            json_body=[
                {"s": "BTC", "i": "1m", "t": 0, "T": 59999, "o": "1", "h": "2", "l": "1", "c": "1", "v": "1"},
                {"s": "BTC", "i": "1m", "t": 60_000, "T": 119_999, "o": "1", "h": "2", "l": "1", "c": "1", "v": "1"},
            ],
        )
        assert len(venue.candles("BTC", "1m", 60_000, 180_000)) == 1

        # invalid candle timestamp span (line 627)
        sess.request.return_value = _resp(
            200, json_body=[{"s": "BTC", "i": "1m", "t": 0, "T": 100, "o": "1", "h": "2", "l": "1", "c": "1", "v": "1"}]
        )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.candles("BTC", "1m", 0, 120_000)

        # inconsistent OHLC
        sess.request.return_value = _resp(
            200, json_body=[{"s": "BTC", "i": "1m", "t": 0, "T": 59999, "o": "5", "h": "2", "l": "1", "c": "3", "v": "1"}]
        )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.candles("BTC", "1m", 0, 120_000)

        # conflicting duplicate bar
        sess.request.return_value = _resp(
            200,
            json_body=[
                {"s": "BTC", "i": "1m", "t": 0, "T": 59999, "o": "1", "h": "2", "l": "1", "c": "1", "v": "1"},
                {"s": "BTC", "i": "1m", "t": 0, "T": 59999, "o": "1", "h": "3", "l": "1", "c": "1", "v": "1"},
            ],
        )
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.candles("BTC", "1m", 0, 120_000)

        # order_status
        sess.request.return_value = _resp(200, json_body={"status": "unknownOid"})
        assert venue.order_status(WALLET, 123) == {"status": "unknownOid"}

        # fills: bounds, non-list, bad item, conflicting duplicate tid, pagination & stuck page
        with pytest.raises(ValueError, match="Fill history"):
            venue.fills(WALLET, 100, 50)
        sess.request.return_value = _resp(200, json_body="bad")
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.fills(WALLET, 0, 100)
        sess.request.return_value = _resp(200, json_body=[{"time": 999, "tid": 1}])
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.fills(WALLET, 0, 100)
        sess.request.return_value = _resp(
            200, json_body=[{"time": 10, "tid": 1, "sz": "1"}, {"time": 10, "tid": 1, "sz": "2"}]
        )
        with pytest.raises(MetaMaskError, match="FILL_HISTORY_INCOMPLETE"):
            venue.fills(WALLET, 0, 100)

        # Pagination: 2000 rows advancing cursor then 1 row
        page1 = [{"time": 10 + (i // 1000), "tid": i} for i in range(2000)]
        page2 = [{"time": 11, "tid": 1999}, {"time": 12, "tid": 2000}]
        sess.request.side_effect = [_resp(200, json_body=page1), _resp(200, json_body=page2)]
        assert len(venue.fills(WALLET, 0, 100)) == 2001

        # Pagination stuck (all 2000 rows at cursor timestamp)
        stuck = [{"time": 10, "tid": i} for i in range(2000)]
        sess.request.side_effect = None
        sess.request.return_value = _resp(200, json_body=stuck)
        with pytest.raises(MetaMaskError, match="FILL_HISTORY_INCOMPLETE"):
            venue.fills(WALLET, 10, 100)

        # funding: no symbol filter, non-list, >= 500 rows
        sess.request.return_value = _resp(200, json_body=[{"delta": {"coin": "BTC"}}])
        assert len(venue.funding(WALLET, 0, 100)) == 1
        sess.request.return_value = _resp(200, json_body="bad")
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.funding(WALLET, 0, 100)
        sess.request.return_value = _resp(200, json_body=[{"delta": {"coin": "BTC"}}] * 500)
        with pytest.raises(MetaMaskError, match="FUNDING_HISTORY_INCOMPLETE"):
            venue.funding(WALLET, 0, 100)

        # ledger: bad kind/bounds, non-list
        with pytest.raises(ValueError, match="Ledger history"):
            venue.ledger(WALLET, "badKind", 0, 100)
        sess.request.return_value = _resp(200, json_body="bad")
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            venue.ledger(WALLET, "userFunding", 0, 100)


# ---------------------------------------------------------------------------
# evm.py
# ---------------------------------------------------------------------------


class TestEvmWalletGaps:
    @pytest.fixture
    def make_evm(self, tmp_path):
        created = []

        def _factory(*, network="mainnet", binding_overrides=None, rpc_urls=None, gas_limits=None, session=None):
            idx = len(created)
            jdir = tmp_path / f"evm_{idx}"
            jdir.mkdir(mode=0o700)
            journal = Journal(jdir / "broker.sqlite")
            journal.bind(_binding_dict(network=network, **(binding_overrides or {})))
            provider = Mock()
            provider.credentials.return_value = Credentials("proj-1", "access-tok")
            provider.policy.return_value = GuardPolicy("policy", "a" * 64)
            cfg = {
                "AGENT_ID": "agent",
                "NETWORK": network,
                "CHAIN_RPC_URLS": rpc_urls if rpc_urls is not None else {1: "https://rpc.example"},
                "GAS_LIMITS": gas_limits or {},
            }
            w = EvmWallet(journal, provider, cfg, session=session)
            created.append((w, journal))
            return w

        yield _factory
        for w, j in created:
            w.close()
            j.close()

    def test_binding_rpc_proxy_scope_balance_and_account(self, make_evm):
        sess = Mock(spec=requests.Session)
        w = make_evm(session=sess, rpc_urls={1: "https://rpc.example", 10: "http://evil.example", 42161: "http://localhost:8545"})

        # _binding network/project mismatch
        w.provider.credentials.return_value = Credentials("other-proj", "tok")
        with pytest.raises(MetaMaskError, match="IDENTITY_MISMATCH"):
            w._binding()
        w.provider.credentials.return_value = Credentials("proj-1", "tok")

        # _rpc: missing url, invalid scheme, RequestException, HTTP != 200, JSON-RPC error, chain mismatch, success
        with pytest.raises(MetaMaskError, match="RPC_REQUIRED"):
            w._rpc(999, "eth_blockNumber", [])
        with pytest.raises(MetaMaskError, match="INVALID_RPC"):
            w._rpc(10, "eth_blockNumber", [])

        sess.request.side_effect = requests.ConnectionError("net")
        with pytest.raises(MetaMaskError, match="RPC_UNAVAILABLE"):
            w._rpc(1, "eth_blockNumber", [])

        sess.request.side_effect = None
        sess.request.return_value = _resp(500)
        with pytest.raises(MetaMaskError, match="RPC_UNAVAILABLE"):
            w._rpc(1, "eth_blockNumber", [])

        sess.request.return_value = _resp(200, json_body={"jsonrpc": "2.0", "id": 1, "error": {"code": -32000}})
        with pytest.raises(MetaMaskError, match="RPC_ERROR"):
            w._rpc(1, "eth_blockNumber", [])

        sess.request.return_value = _resp(200, json_body={"jsonrpc": "2.0", "id": 1, "result": "0x2"})
        with pytest.raises(MetaMaskError, match="CHAIN_MISMATCH"):
            w._rpc(1, "eth_blockNumber", [])

        sess.request.side_effect = [
            _resp(200, json_body={"jsonrpc": "2.0", "id": 1, "result": hex(42161)}),
            _resp(200, json_body={"jsonrpc": "2.0", "id": 1, "result": "0x5"}),
        ]
        assert w._rpc(42161, "eth_blockNumber", []) == "0x5"

        # _proxy: RequestException, non-2xx, invalid JSON, success
        sess.request.side_effect = requests.Timeout("timeout")
        with pytest.raises(MetaMaskError, match="QUOTE_UNAVAILABLE"):
            w._proxy("/x", {})
        sess.request.side_effect = None
        sess.request.return_value = _resp(502)
        with pytest.raises(MetaMaskError, match="QUOTE_UNAVAILABLE"):
            w._proxy("/x", {})
        sess.request.return_value = _resp(200, json_error=True)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            w._proxy("/x", {})
        sess.request.return_value = _resp(200, json_body={"ok": True})
        assert w._proxy("/x", {}) == {"ok": True}

        # _scope denied
        binding, _ = w._binding()
        with pytest.raises(MetaMaskError, match="ASSET_DENIED"):
            w._scope(binding, TokenAsset("OTHER", 1, "0x" + "9" * 40, 18))

        # _balance: native decimals != 18, native ok, erc20 decimals mismatch, erc20 ok
        with pytest.raises(MetaMaskError, match="NATIVE_DECIMALS_UNSUPPORTED"):
            w._balance(WALLET, TokenAsset("ETH", 1, "native", 8))

        w._rpc = Mock(return_value=hex(2 * 10**18))
        assert w._balance(WALLET, TokenAsset.parse(SOURCE_ETH)) == Decimal("2")

        w._rpc = Mock(return_value="0x12")  # 18 != 6
        with pytest.raises(MetaMaskError, match="TOKEN_DECIMALS_MISMATCH"):
            w._balance(WALLET, TokenAsset.parse(DEST_USDC))

        w._rpc = Mock(side_effect=["0x6", hex(5_000_000)])
        assert w._balance(WALLET, TokenAsset.parse(DEST_USDC)) == Decimal("5")

        # account(): skips zero balance (ETH=0) and values non-zero (USDC=5)
        w._balance = Mock(side_effect=[Decimal("0"), Decimal("5")])
        w.price = Mock(return_value=Decimal("1"))
        acc = w.account()
        assert len(acc["positions"]) == 1 and acc["equity"] == "5"

        # close() when _owns_session is False
        w.close()
        sess.close.assert_not_called()

    def test_transaction_and_quote_validation_branches(self, make_evm):
        w = make_evm()
        binding, _ = w._binding()
        w._rpc = Mock(
            side_effect=lambda chain, method, params: {
                "eth_getBlockByNumber": {"baseFeePerGas": "0x1"},
                "eth_maxPriorityFeePerGas": "0x1",
                "eth_call": "0x0",
            }[method]
        )

        # _transaction errors
        with pytest.raises(MetaMaskError, match="QUOTE_MISMATCH"):
            w._transaction({"chainId": 2, "from": WALLET, "to": TARGET, "data": "0x"}, binding, 1)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            w._transaction({"chainId": 1, "from": WALLET, "to": TARGET, "data": "not-hex"}, binding, 1)
        with pytest.raises(MetaMaskError, match="GAS_LIMIT_REQUIRED"):
            w._transaction({"chainId": 1, "from": WALLET, "to": TARGET, "data": "0x"}, binding, 1)

        # _quote errors
        intent = SwapIntent.parse(
            {"kind": "swap", "id": "s1", "input": SOURCE_ETH, "output": DEST_USDC, "inputAmount": "0.001", "slippageBps": 50}
        )
        w._proxy = Mock(return_value=[])
        with pytest.raises(MetaMaskError, match="NO_ROUTE"):
            w._quote(binding, intent)

        base_row = {
            "quoteId": "q1",
            "quote": {
                "srcChainId": 1,
                "destChainId": 1,
                "srcAsset": {**SOURCE_ETH, "address": ZERO},
                "destAsset": DEST_USDC,
                "srcTokenAmount": str(10**15),
                "destTokenAmount": "1000000",
                "minDestTokenAmount": "995000",
                "walletAddress": WALLET,
                "destWalletAddress": WALLET,
                "feeData": {
                    "metabridge": {"asset": {**SOURCE_ETH, "address": ZERO}, "amount": "0"},
                    "txFee": {"asset": DEST_USDC, "amount": "100"},
                },
            },
            "trade": {"from": WALLET, "to": TARGET, "chainId": 1, "value": hex(10**15), "data": "0x1234", "gasLimit": 50000},
        }
        # Happy path with zero source fee + dest fee exercises lines 278->275 and 282
        w._proxy = Mock(return_value=[base_row])
        assert w._quote(binding, intent)["quoteId"] == "q1"

        # Exercise all rejection paths inside _quote loop
        erc_intent = SwapIntent.parse(
            {
                "kind": "swap",
                "id": "s2",
                "input": DEST_USDC,
                "output": SOURCE_ETH,
                "inputAmount": "1",
                "slippageBps": 50,
            }
        )
        bad_candidates = [
            {**base_row, "quote": {**base_row["quote"], "srcChainId": 10}},
            {**base_row, "quote": {**base_row["quote"], "gasIncluded": True}},
            {**base_row, "quote": {**base_row["quote"], "feeData": {"weirdFee": {"amount": "1"}}}},
            {**base_row, "quoteId": ""},
            {**base_row, "approval": {"to": TOKEN, "value": "0x0", "data": "0x095ea7b3" + "0" * 128}},  # native source
        ]
        w._proxy = Mock(return_value=bad_candidates)
        with pytest.raises(MetaMaskError, match="NO_VERIFIABLE_ROUTE"):
            w._quote(binding, intent)

        # ERC20 approval malformed selector & bad padding/low allowance
        erc_base = {
            "quoteId": "q2",
            "quote": {
                "srcChainId": 1,
                "destChainId": 1,
                "srcAsset": DEST_USDC,
                "destAsset": {**SOURCE_ETH, "address": ZERO},
                "srcTokenAmount": "1000000",
                "destTokenAmount": "1000000",
                "minDestTokenAmount": "995000",
                "feeData": {},
            },
            "trade": {"from": WALLET, "to": TARGET, "chainId": 1, "value": "0x0", "data": "0x1234", "gasLimit": 50000},
        }
        w._proxy = Mock(
            return_value=[
                {**erc_base, "approval": {"to": TOKEN, "value": "0x0", "data": "0xdeadbeef"}},
                {**erc_base, "approval": {"to": TOKEN, "value": "0x0", "data": "0x095ea7b3" + "1" * 24 + TARGET[2:] + format(1_000_000, "064x")}},
            ]
        )
        with pytest.raises(MetaMaskError, match="NO_VERIFIABLE_ROUTE"):
            w._quote(binding, erc_intent)

    def test_submit_receipt_advance_received_output_and_reconcile_completed_gaps(self, make_evm):
        # 1. Testnet swap rejected
        w_test = make_evm(network="testnet")
        req = {"kind": "swap", "id": "sw-1", "input": SOURCE_ETH, "output": DEST_USDC, "inputAmount": "0.001", "slippageBps": 50}
        with pytest.raises(MetaMaskError, match="SWAP_NETWORK_UNSUPPORTED"):
            w_test.submit(req)

        # 2. Mainnet submit guards: slippage limit, native output, missing native asset, insufficient balance, idempotency & ID conflict
        w = make_evm()
        with pytest.raises(MetaMaskError, match="SLIPPAGE_LIMIT"):
            w.submit({**req, "slippageBps": 100})
        with pytest.raises(MetaMaskError, match="NATIVE_OUTPUT_UNSUPPORTED"):
            w.submit({**req, "input": DEST_USDC, "output": SOURCE_ETH})

        w_no_native = make_evm(binding_overrides={"assets": [DEST_USDC, {"symbol": "DAI", "chainId": 1, "address": "0x" + "5" * 40, "decimals": 18}]})
        w_no_native._quote = Mock(return_value={"quoteId": "q", "trade": {}, "approvals": [], "minimumOutput": "1", "expiresAt": 9999999999999})
        with pytest.raises(MetaMaskError, match="ASSET_DENIED"):
            w_no_native.submit(
                {
                    "kind": "swap",
                    "id": "sw-nn",
                    "input": DEST_USDC,
                    "output": {"symbol": "DAI", "chainId": 1, "address": "0x" + "5" * 40, "decimals": 18},
                    "inputAmount": "1",
                    "slippageBps": 50,
                }
            )

        # Insufficient balance
        w._quote = Mock(
            return_value={
                "quoteId": "q1",
                "trade": {"from": WALLET, "to": TARGET, "chainId": 1, "value": hex(10**15), "data": "0x1234", "gasLimit": "0x5208", "maxFeePerGas": "0x10", "maxPriorityFeePerGas": "0x1"},
                "approvals": [],
                "minimumOutput": "100",
                "expiresAt": int(time.time() * 1000) + 60_000,
            }
        )
        w._rpc = Mock(side_effect=lambda c, m, p: "0x10" if m == "eth_blockNumber" else "0x")
        w.price = Mock(return_value=Decimal("2000"))
        w._balance = Mock(return_value=Decimal("0"))
        with pytest.raises(MetaMaskError, match="INSUFFICIENT_BALANCE"):
            w.submit(req)

        # Prior operation idempotency & ID conflict
        parsed = SwapIntent.parse(req)
        prior_op = {
            "id": "sw-prior",
            "agent": "agent",
            "request": SwapIntent.parse({**req, "id": "sw-prior"}).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "rejected",
            "reservedUsd": "5",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        w.journal.save(prior_op)
        assert w.submit({**req, "id": "sw-prior"})["state"] == "rejected"
        with pytest.raises(MetaMaskError, match="ID_CONFLICT"):
            w.submit({**req, "id": "sw-prior", "inputAmount": "0.002"})

        # order() unknown ID
        with pytest.raises(MetaMaskError, match="NOT_FOUND"):
            w.order("no-such-swap")

        # _advance when operation disappeared re-raises MetaMaskError
        w._advance_inner = Mock(side_effect=MetaMaskError("BOOM", "boom"))
        with pytest.raises(MetaMaskError, match="BOOM"):
            w._advance({"id": "ghost"})
        del w._advance_inner

        # _receipt edge cases: None receipt, mismatched blockNumber, finalized None
        expected_tx = {
            "from": WALLET,
            "to": TARGET,
            "chainId": 1,
            "data": "0x1234",
            "value": "0x0",
            "nonce": 0,
            "gasLimit": "0x5208",
            "maxFeePerGas": "0x10",
        }
        w._rpc = Mock(return_value=None)
        assert w._receipt(TX_HASH, expected_tx) is None

        # _receipt GAS_BUDGET_EXCEEDED (line 447) & mismatched blockNumber (line 451)
        w._rpc = Mock(
            side_effect=[
                {"transactionHash": TX_HASH, "blockHash": BLOCK_HASH, "blockNumber": "0xa"},
                {
                    "hash": TX_HASH,
                    "from": WALLET,
                    "to": TARGET,
                    "input": "0x1234",
                    "value": "0x0",
                    "chainId": "0x1",
                    "nonce": "0x0",
                    "gas": "0x99999",
                    "maxFeePerGas": "0x10",
                    "blockHash": BLOCK_HASH,
                    "blockNumber": "0xa",
                },
            ]
        )
        with pytest.raises(MetaMaskError, match="GAS_BUDGET_EXCEEDED"):
            w._receipt(TX_HASH, expected_tx)

        w._rpc = Mock(
            side_effect=[
                {"transactionHash": TX_HASH, "blockHash": BLOCK_HASH, "blockNumber": "0xa"},
                {
                    "hash": TX_HASH,
                    "from": WALLET,
                    "to": TARGET,
                    "input": "0x1234",
                    "value": "0x0",
                    "chainId": "0x1",
                    "nonce": "0x0",
                    "gas": "0x5208",
                    "maxFeePerGas": "0x10",
                    "blockHash": BLOCK_HASH,
                    "blockNumber": "0xb",
                },
            ]
        )
        with pytest.raises(MetaMaskError, match="TRANSACTION_MISMATCH"):
            w._receipt(TX_HASH, expected_tx)

        w._rpc = Mock(
            side_effect=[
                {"transactionHash": TX_HASH, "blockHash": BLOCK_HASH, "blockNumber": "0xa"},
                {
                    "hash": TX_HASH,
                    "from": WALLET,
                    "to": TARGET,
                    "input": "0x1234",
                    "value": "0x0",
                    "chainId": "0x1",
                    "nonce": "0x0",
                    "gas": "0x5208",
                    "maxFeePerGas": "0x10",
                    "blockHash": BLOCK_HASH,
                    "blockNumber": "0xa",
                },
                None,
            ]
        )
        assert w._receipt(TX_HASH, expected_tx) is None

        # _advance_inner: quote expired before simulation, simulation exceeds gas limit, expired inside submission,
        # DENIED status, provider.transaction error with txHash + _receipt error, fee overrun without nativeUsdPrice,
        # native destination after receipt.
        _, b_rec = w._binding()
        trade_tx = {
            "from": WALLET,
            "to": TARGET,
            "chainId": 1,
            "data": "0x1234",
            "value": hex(10**15),
            "gasLimit": "0x5208",
            "maxFeePerGas": "0x10",
            "maxPriorityFeePerGas": "0x1",
        }

        def _seed_swap(op_id: str, *, req_override=None, expires_at=None, include_native_usd=True, effect=None):
            r = SwapIntent.parse({**req, "id": op_id, **(req_override or {})}).record()
            op = {
                "id": op_id,
                "agent": "agent",
                "request": r,
                "createdAt": 1,
                "updatedAt": 1,
                "state": "prepared",
                "reservedUsd": "5",
                "filledQuantity": "0",
                "fees": [],
                "hashes": [],
            }
            w.journal.save(op)
            plan = {
                "quoteId": "q1",
                "trade": trade_tx,
                "approvals": [],
                "minimumOutput": "100",
                "expiresAt": expires_at if expires_at is not None else int(time.time() * 1000) + 60_000,
                "binding": b_rec,
                "wallet": WALLET,
                "projectId": "proj-1",
                "network": "mainnet",
                "ownerEpoch": w.epoch,
            }
            if include_native_usd:
                plan["nativeUsdPrice"] = "2000"
            w.journal.save_effect(op, "swap-plan", plan)
            if effect is not None:
                w.journal.save_effect(op, "swap-0", effect)
            return op

        # Quote expired before simulation (line 540)
        op_exp = _seed_swap("sw-exp", expires_at=1)
        res = w._advance(op_exp)
        assert res["state"] == "rejected" and res["lastErrorCode"] == "QUOTE_EXPIRED"

        # Gas simulation exceeds frozen ceiling (line 558)
        op_gas = _seed_swap("sw-gas")
        w._rpc = Mock(return_value="0x99999")
        res = w._advance(op_gas)
        assert res["state"] == "rejected" and "Simulation exceeds" in res["message"]

        # Quote expired inside submission context (line 600)
        op_exp2 = _seed_swap("sw-exp2", expires_at=int(time.time() * 1000) + 5000)

        def rpc_expire(chain, method, params):
            if method == "eth_estimateGas":
                return "0x5208"
            if method == "eth_getTransactionCount":
                return "0x0"
            if method == "eth_blockNumber":
                return "0x10"
            return "0x"

        w._rpc = Mock(side_effect=rpc_expire)
        real_sub = w.journal.submission

        def expiring_sub(*a, **kw):
            # Advance time past expiresAt when entering submission lock
            plan = w.journal.effect("agent", "sw-exp2", "swap-plan")
            w.journal.db.execute(
                "UPDATE native_effects SET data=? WHERE agent='agent' AND operation='sw-exp2' AND step='swap-plan'",
                (json.dumps({**plan, "expiresAt": 1}),),
            )
            return real_sub(*a, **kw)

        # Even simpler: patch time.time so first check passes and second check expires!
        times = iter([1.0, 1.0, 1.0, 100.0, 100.0, 100.0])
        op_exp3 = _seed_swap("sw-exp3", expires_at=50_000)
        import lumibot.tools.metamask.evm as evm_mod

        orig_time = evm_mod.time.time
        evm_mod.time.time = lambda: next(times, 100.0)
        try:
            res = w._advance(op_exp3)
            assert res["state"] == "rejected" and res["lastErrorCode"] == "QUOTE_EXPIRED"
        finally:
            evm_mod.time.time = orig_time

        # Existing effect: DENIED status -> rejected (line 631)
        op_den = _seed_swap(
            "sw-den",
            effect={"requestId": "r-den", "transaction": {**trade_tx, "nonce": 0}, "state": "requested"},
        )
        w.provider.transaction.return_value = {"requestId": "r-den", "status": "DENIED"}
        assert w._advance(op_den)["state"] == "rejected"

        # Legacy swap with no swap-plan (line 493)
        op_noplan = {
            "id": "sw-noplan",
            "agent": "agent",
            "request": SwapIntent.parse({**req, "id": "sw-noplan"}).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "unknown",
            "reservedUsd": "5",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        w.journal.save(op_noplan)
        assert w._advance(op_noplan)["state"] == "unknown"

        # Existing effect without txHash when provider.transaction raises -> returns operation unchanged (line 623)
        op_nohash_err = _seed_swap(
            "sw-nohash-err",
            effect={"requestId": "r-nh", "transaction": {**trade_tx, "nonce": 0}, "state": "requested"},
        )
        w.provider.transaction.side_effect = MetaMaskError("PROVIDER_UNAVAILABLE", "down")
        assert w._advance(op_nohash_err)["id"] == "sw-nohash-err"

        # Existing effect with txHash: provider.transaction raises -> falls back to effect["state"]; _receipt raises -> unknown (lines 623, 644-645)
        op_rec_err = _seed_swap(
            "sw-rec-err",
            effect={"requestId": "r-err", "transaction": {**trade_tx, "nonce": 0}, "state": "BROADCASTED", "txHash": TX_HASH},
        )
        w.provider.transaction.side_effect = MetaMaskError("PROVIDER_UNAVAILABLE", "down")
        w._receipt = Mock(side_effect=MetaMaskError("REORG_PENDING", "reorg"))
        res = w._advance(op_rec_err)
        assert res["state"] == "unknown" and res["lastErrorCode"] == "REORG_PENDING"
        w.provider.transaction.side_effect = None

        # Fee overrun without nativeUsdPrice + native destination after receipt (lines 668->676, 695)
        native_req = {
            "kind": "swap",
            "id": "sw-nat-out",
            "input": DEST_USDC,
            "output": SOURCE_ETH,
            "inputAmount": "1",
            "slippageBps": 50,
        }
        op_nat = _seed_swap(
            "sw-nat-out",
            req_override=native_req,
            include_native_usd=False,
            effect={"requestId": "r-nat", "transaction": {**trade_tx, "nonce": 0}, "state": "CONFIRMED", "txHash": TX_HASH},
        )
        w.provider.transaction.return_value = {"requestId": "r-nat", "status": "CONFIRMED", "txHash": TX_HASH}
        w._receipt = Mock(
            return_value={
                "status": "0x1",
                "blockNumber": "0xa",
                "gasUsed": "0x99999",
                "effectiveGasPrice": "0x100",
                "logs": [],
            }
        )
        w._rpc = Mock(return_value="0x")
        res = w._advance(op_nat)
        assert res["state"] == "unknown" and res["budgetReviewRequired"] is True
        assert "feeAdjustedReservationUsd" not in res
        del w._receipt

        # _received_output: non-list logs, non-matching log, outbound transfer subtracts, unrelated transfer skipped
        dest_asset = TokenAsset.parse(DEST_USDC)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            EvmWallet._received_output({"logs": "bad"}, dest_asset, WALLET)
        wallet_topic = "0x" + WALLET[2:].rjust(64, "0")
        other_topic = "0x" + WALLET_2[2:].rjust(64, "0")
        net = EvmWallet._received_output(
            {
                "logs": [
                    {"address": TARGET, "topics": [_TRANSFER, other_topic, wallet_topic], "data": "0x64"},  # wrong token
                    {"address": TOKEN, "topics": [_TRANSFER, other_topic, wallet_topic], "data": "0x64"},  # +100
                    {"address": TOKEN, "topics": [_TRANSFER, wallet_topic, other_topic], "data": "0x14"},  # -20
                    {"address": TOKEN, "topics": [_TRANSFER, other_topic, other_topic], "data": "0x05"},  # unrelated
                ]
            },
            dest_asset,
            WALLET,
        )
        assert net == 80

        # _reconcile_completed error branches: malformed binding (ValueError), bad feeEstimates len, bad effect txHash
        op_bad = {
            "id": "sw-comp-bad",
            "agent": "agent",
            "request": SwapIntent.parse({**req, "id": "sw-comp-bad"}).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "filled",
            "reservedUsd": "5",
            "filledQuantity": "1",
            "fees": [],
            "hashes": [TX_HASH],
        }
        w.journal.save(op_bad)

        # ValueError inside parse -> SETTLEMENT_UNRESOLVED (lines 745-746)
        orig_parse = SwapIntent.parse
        try:
            SwapIntent.parse = Mock(side_effect=ValueError("bad"))
            with pytest.raises(MetaMaskError, match="SETTLEMENT_UNRESOLVED"):
                w._reconcile_completed(op_bad)
        finally:
            SwapIntent.parse = orig_parse

        # _reconcile_completed plan wallet mismatch (line 767)
        op_bad_w = {**op_bad, "id": "sw-comp-badw", "request": SwapIntent.parse({**req, "id": "sw-comp-badw"}).record()}
        w.journal.save(op_bad_w)
        w.journal.save_effect(
            op_bad_w,
            "swap-plan",
            {"approvals": [], "trade": trade_tx, "wallet": WALLET_2, "network": "mainnet", "minimumOutput": "100"},
        )
        with pytest.raises(MetaMaskError, match="SETTLEMENT_UNRESOLVED"):
            w._reconcile_completed(op_bad_w)

        # feeEstimates wrong length (line 772)
        w.journal.save_effect(
            op_bad,
            "swap-plan",
            {
                "approvals": [],
                "trade": trade_tx,
                "wallet": WALLET,
                "network": "mainnet",
                "minimumOutput": "100",
                "feeEstimates": [{}, {}],
            },
        )
        with pytest.raises(MetaMaskError, match="SETTLEMENT_UNRESOLVED"):
            w._reconcile_completed(op_bad)

        # effect txHash missing/bad (line 772)
        op_bad2 = {**op_bad, "id": "sw-comp-bad2", "request": SwapIntent.parse({**req, "id": "sw-comp-bad2"}).record()}
        w.journal.save(op_bad2)
        w.journal.save_effect(
            op_bad2,
            "swap-plan",
            {"approvals": [], "trade": trade_tx, "wallet": WALLET, "network": "mainnet", "minimumOutput": "100"},
        )
        w.journal.save_effect(op_bad2, "swap-0", {"transaction": trade_tx, "txHash": "0xbad"})
        with pytest.raises(MetaMaskError, match="SETTLEMENT_UNRESOLVED"):
            w._reconcile_completed(op_bad2)
