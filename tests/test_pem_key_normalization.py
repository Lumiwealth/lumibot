"""Unit tests for linear-time PEM private/public key normalization across CCXT and Kalshi consumers."""

from __future__ import annotations

import inspect
import json
import time

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa

from lumibot.data_sources.ccxt_data import CcxtData
from lumibot.tools.ccxt_exchange_catalog import build_ccxt_config_from_env
from lumibot.tools.kalshi_client import KalshiClient
from lumibot.tools.pem_utils import is_valid_pem_document, normalize_pem_key

EC_PEM_BEGIN = " ".join(["-----BEGIN", "EC PRIVATE KEY-----"])
EC_PEM_END = " ".join(["-----END", "EC PRIVATE KEY-----"])
RSA_PEM_END = " ".join(["-----END", "RSA PRIVATE KEY-----"])
SYNTHETIC_HEX_KEY = "0x" + ("0123456789abcdef" * 2)


def _ec_pem() -> str:
    key = ec.generate_private_key(ec.SECP256R1())
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    ).decode("utf-8")


def _rsa_pem() -> str:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("utf-8")


def _ed25519_pem() -> str:
    key = ed25519.Ed25519PrivateKey.generate()
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("utf-8")


def _variants(canonical_pem: str) -> list[tuple[str, str]]:
    single_lf = canonical_pem.replace("\n", "\\n")
    double_lf = canonical_pem.replace("\n", "\\\\n")
    double_crlf = canonical_pem.replace("\n", "\\\\r\\\\n")
    quad_lf = canonical_pem.replace("\n", "\\\\\\\\n")
    return [
        ("canonical", canonical_pem),
        ("single_lf", single_lf),
        ("double_lf", double_lf),
        ("double_crlf_quoted", f'"{double_crlf}"'),
        ("escaped_quoted_double_lf", f'\\"{double_lf}\\"'),
        ("double_escaped_quoted_quad_lf", f'\\\\"{quad_lf}\\\\"'),
        ("double_json_dumps", json.dumps(json.dumps(canonical_pem))),
        ("triple_json_dumps", json.dumps(json.dumps(json.dumps(canonical_pem)))),
        ("raw_crlf", canonical_pem.replace("\n", "\r\n")),
        ("lingering_backslash_lf", canonical_pem.replace("\n", "\\\n")),
    ]


@pytest.mark.parametrize("factory", [_ec_pem, _rsa_pem, _ed25519_pem])
def test_normalize_pem_key_handles_single_double_and_nested_escaped_pems(factory):
    canonical = factory()
    for name, encoded in _variants(canonical):
        normalized = normalize_pem_key(encoded)
        assert normalized == canonical, f"variant {name} failed"
        assert "\\" not in normalized
        assert "\r" not in normalized
        assert "\x00" not in normalized
        serialization.load_pem_private_key(normalized.encode("utf-8"), password=None)


def test_build_ccxt_config_from_env_and_ccxt_data_normalize_double_escaped_coinbase_pem():
    ec_pem = _ec_pem()
    double_escaped = ec_pem.replace("\n", "\\\\n")
    double_json = json.dumps(json.dumps(ec_pem))

    env = {
        "COINBASE_API_KEY_NAME": "organizations/test-org/apiKeys/test-key",
        "COINBASE_PRIVATE_KEY": double_escaped,
    }
    cfg = build_ccxt_config_from_env("coinbase", environ=env)
    assert cfg["secret"] == ec_pem
    serialization.load_pem_private_key(cfg["secret"].encode("utf-8"), password=None)

    # Non-PEM CCXT API secrets and hex keys stay untouched
    okx_cfg = build_ccxt_config_from_env(
        "okx",
        environ={"OKX_API_KEY": "k", "OKX_API_SECRET": "raw\\nsecret-unchanged", "OKX_PRIVATE_KEY": SYNTHETIC_HEX_KEY},
    )
    assert okx_cfg["secret"] == "raw\\nsecret-unchanged"
    assert okx_cfg["privateKey"] == SYNTHETIC_HEX_KEY

    # Direct CcxtData dict config also normalizes double-JSON-escaped Coinbase PEM
    ds = CcxtData({"exchange_id": "coinbase", "apiKey": "k", "secret": double_json, "sandbox": False})
    assert ds.api.secret == ec_pem


@pytest.mark.parametrize("factory", [_rsa_pem, _ed25519_pem])
def test_kalshi_client_accepts_single_and_double_escaped_pems(factory):
    canonical = factory()
    for name, encoded in _variants(canonical):
        client = KalshiClient({"API_KEY_ID": "test-kid", "PRIVATE_KEY": encoded, "IS_DEMO": True})
        assert client._private_key is not None, f"KalshiClient rejected {name}"
        headers = client.auth_headers("GET", "/trade-api/v2/portfolio/balance")
        assert headers["KALSHI-ACCESS-KEY"] == "test-kid"
        assert headers["KALSHI-ACCESS-SIGNATURE"]


@pytest.mark.parametrize(
    "raw_value",
    [
        SYNTHETIC_HEX_KEY,
        "plain\\nsecret",
        f"{EC_PEM_BEGIN}\\nnot-base64!!!\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nA=\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\n====\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQUJD====\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nA===\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQUJ===\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQU=D\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQU==QUJD\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQUJD\\n\\nREVG\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQUJD REVG\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQUJD\\u0000\\n{EC_PEM_END}",
        f'"{EC_PEM_BEGIN}\\nQUJD\\u0000\\n{EC_PEM_END}"',
        f"{EC_PEM_BEGIN}\nQUJD\x00REVG\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN}\\nQUJD\\n{RSA_PEM_END}",
        f"{EC_PEM_BEGIN}\\n{EC_PEM_END}",
        f"{EC_PEM_BEGIN.replace(' ', '  ', 1)}\\nQUJD\\n{EC_PEM_END.replace(' ', '  ', 1)}",
        None,
        12345,
    ],
)
def test_normalize_pem_key_never_mutates_invalid_non_pem_or_nul_values(raw_value):
    assert normalize_pem_key(raw_value) == raw_value
    if isinstance(raw_value, str):
        assert is_valid_pem_document(raw_value) is False


@pytest.mark.parametrize("payload_len", [30_000, 50_000])
def test_normalize_pem_key_linear_time_under_20ms_on_large_adversarial_inputs(payload_len):
    backslashes = "\\" * (payload_len // 2)
    adversarial = f'{backslashes}"{EC_PEM_BEGIN}\\n' + ("A" * (payload_len // 2)) + f"\\n{EC_PEM_END}"
    start = time.perf_counter()
    result = normalize_pem_key(adversarial)
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    assert result == adversarial
    assert elapsed_ms < 20.0, f"normalize_pem_key took {elapsed_ms:.2f}ms on {len(adversarial)}B input"


def test_ccxt_stream_normalizes_direct_and_env_double_escaped_coinbase_pem_and_signs_ws_jwt(monkeypatch):
    """Regression for Codex P1 (ccxt_stream.py:183): direct/env double-escaped Coinbase secrets sign WS JWT cleanly."""
    import base64
    import importlib
    from types import SimpleNamespace

    import lumibot.credentials as credentials_mod
    from lumibot.brokers.ccxt import Ccxt
    from lumibot.trading_builtins.ccxt_stream import CcxtStream

    ec_pem = _ec_pem()
    rsa_pem = _rsa_pem()
    double_escaped_ec = ec_pem.replace("\n", "\\\\n")
    double_escaped_rsa = rsa_pem.replace("\n", "\\\\n")
    api_key = "organizations/test-org/apiKeys/test-key"

    def _assert_valid_coinbase_ws_jwt(ws_auth):
        assert isinstance(ws_auth, dict)
        jwt_token = ws_auth.get("jwt")
        assert isinstance(jwt_token, str) and jwt_token.count(".") == 2
        header_b64 = jwt_token.split(".")[0]
        padded = header_b64 + "=" * (-len(header_b64) % 4)
        header = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        assert header.get("alg") == "ES256"
        assert header.get("kid") == api_key

    def _call_coinbase_ws_auth(ws_client):
        params = list(inspect.signature(ws_client.create_ws_auth).parameters.values())
        if len(params) >= 2:
            second = params[1]
            ann = second.annotation
            ann_str = "" if ann is inspect.Parameter.empty else str(ann).lower()
            is_list_param = "list" in ann_str or "sequence" in ann_str or "strings" in ann_str
            is_str_param = not is_list_param and (
                ann is str or "str" in ann_str or second.name in ("productId", "product_id", "symbol")
            )
            arg2 = "BTC-USD" if is_str_param else ["BTC-USD"]
            try:
                return ws_client.create_ws_auth("user", arg2)
            except TypeError:
                return ws_client.create_ws_auth("user", ["BTC-USD"] if isinstance(arg2, str) else "BTC-USD")
        if len(params) == 1:
            return ws_client.create_ws_auth("user")
        return ws_client.create_ws_auth()

    # 1. Direct CcxtStream constructor with double-escaped Coinbase PEM
    api = SimpleNamespace(id="coinbase", markets={}, currencies={})
    stream = CcxtStream(
        api,
        {
            "exchange_id": "coinbase",
            "apiKey": api_key,
            "secret": double_escaped_ec,
            "sandbox": False,
        },
    )
    assert stream.config["secret"] == ec_pem
    client = stream._get_client()
    assert client.secret == ec_pem
    _assert_valid_coinbase_ws_jwt(_call_coinbase_ws_auth(client))

    # 2. Direct Ccxt broker constructor -> _get_stream_object() -> _get_client() -> create_ws_auth()
    broker = Ccxt(
        {
            "exchange_id": "coinbase",
            "apiKey": api_key,
            "secret": double_escaped_ec,
            "sandbox": False,
        },
        connect_stream=False,
        start_orders_thread=False,
    )
    assert broker._config["secret"] == ec_pem
    broker_stream = broker._get_stream_object()
    broker_ws_client = broker_stream._get_client()
    assert broker_ws_client.secret == ec_pem
    _assert_valid_coinbase_ws_jwt(_call_coinbase_ws_auth(broker_ws_client))

    # 3. Env-derived Coinbase credentials -> CcxtStream -> create_ws_auth()
    env_cfg = build_ccxt_config_from_env(
        "coinbase",
        environ={
            "COINBASE_API_KEY_NAME": api_key,
            "COINBASE_PRIVATE_KEY": double_escaped_ec,
        },
    )
    env_stream = CcxtStream(api, {**env_cfg, "sandbox": False})
    env_client = env_stream._get_client()
    assert env_client.secret == ec_pem
    _assert_valid_coinbase_ws_jwt(_call_coinbase_ws_auth(env_client))

    # 4. lumibot.credentials module COINBASE_CONFIG & KALSHI_CONFIG normalize double-escaped env PEMs
    monkeypatch.setenv("COINBASE_API_KEY_NAME", api_key)
    monkeypatch.setenv("COINBASE_PRIVATE_KEY", double_escaped_ec)
    monkeypatch.setenv("KALSHI_PRIVATE_KEY", double_escaped_rsa)
    try:
        reloaded = importlib.reload(credentials_mod)
        assert reloaded.COINBASE_CONFIG["secret"] == ec_pem
        assert reloaded.KALSHI_CONFIG["PRIVATE_KEY"] == rsa_pem
    finally:
        monkeypatch.undo()
        importlib.reload(credentials_mod)


@pytest.mark.parametrize("factory", [_rsa_pem, _ed25519_pem])
def test_kalshi_client_preserves_literal_newline_fallback_for_legacy_preamble_pem(factory):
    """Regression for CodeRabbit Finding 4 (kalshi_client.py:118): legacy PEM with Bag Attributes preamble
    escaped with literal \\n still loads when normalize_pem_key leaves it unchanged."""
    canonical = factory()
    legacy_with_preamble = f"Bag Attributes\n    friendlyName: kalshi\n{canonical}"
    escaped_legacy = legacy_with_preamble.replace("\n", "\\n")

    assert normalize_pem_key(escaped_legacy) == escaped_legacy

    client = KalshiClient({"API_KEY_ID": "test-kid", "PRIVATE_KEY": escaped_legacy, "IS_DEMO": True})
    assert client._private_key is not None
    headers = client.auth_headers("GET", "/trade-api/v2/portfolio/balance")
    assert headers["KALSHI-ACCESS-KEY"] == "test-kid"
    assert headers["KALSHI-ACCESS-SIGNATURE"]
