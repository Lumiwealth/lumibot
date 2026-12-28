"""Offline transport contracts: sign independently, never send real orders."""

import base64

import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa

from lumibot.tools.kalshi_client import KalshiAPIError, KalshiClient, decimal_value


def test_unfunded_exchange_balance_is_actionable_without_exposing_provider_details():
    def response(request):
        return httpx.Response(
            404,
            json={
                "error": {
                    "code": "insufficient_shard_balance",
                    "message": "private-provider-message",
                    "details": "private-account-details",
                }
            },
        )

    with httpx.Client(transport=httpx.MockTransport(response)) as http:
        client = KalshiClient(http_client=http)
        with pytest.raises(KalshiAPIError) as error:
            client.request("POST", "/portfolio/events/orders", authenticated=False, json={})
        assert error.value.error_code == "insufficient_shard_balance"
        assert "exchange balance" in str(error.value)
        assert "private-" not in str(error.value)


@pytest.mark.parametrize(
    "status, code",
    [(503, "service_unavailable"), (500, "internal_server_error"), (504, "deadline_exceeded"),
     (409, "order_already_exists")],
)
def test_documented_order_outcome_codes_are_kept_for_diagnosis(status, code):
    # BotSpot Dev, Dec 1 2026: five Kalshi demo order writes failed "HTTP 503" and the
    # documented Kalshi code was dropped, so nobody could tell which 503 it was.
    def response(request):
        return httpx.Response(status, json={"error": {"code": code, "message": "private-provider-message"}})

    with httpx.Client(transport=httpx.MockTransport(response)) as http:
        client = KalshiClient(http_client=http)
        with pytest.raises(KalshiAPIError) as error:
            client.request("POST", "/portfolio/events/orders", authenticated=False, json={})
        assert error.value.status_code == status
        assert error.value.error_code == code
        assert code in str(error.value)
        assert "private-" not in str(error.value)


@pytest.fixture(scope="module")
def key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def pem(key):
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()


def test_signing_matches_public_key_and_excludes_query(key):
    client = KalshiClient({"API_KEY_ID": "unit-test", "PRIVATE_KEY": pem(key)}, clock=lambda: 1700000000.123)
    headers = client.auth_headers("get", "/trade-api/v2/portfolio/orders?limit=100")
    assert headers["KALSHI-ACCESS-TIMESTAMP"] == "1700000000123"
    key.public_key().verify(
        base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"]),
        b"1700000000123GET/trade-api/v2/portfolio/orders",
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32),
        hashes.SHA256(),
    )
    client.close()


def test_inline_key_wins_over_path_and_supports_escaped_newlines(key):
    client = KalshiClient(
        {"API_KEY_ID": "test", "PRIVATE_KEY": pem(key).replace("\n", "\\n"), "PRIVATE_KEY_PATH": "does-not-exist"},
        require_auth=True,
    )
    assert client.is_demo
    assert client.auth_headers("POST", client.API_PATH + "/portfolio/events/orders")
    client.close()


def test_key_path_loading(key, tmp_path):
    path = tmp_path / "generated-test-key.pem"
    path.write_text(pem(key))
    client = KalshiClient({"API_KEY_ID": "test", "PRIVATE_KEY": None, "PRIVATE_KEY_PATH": str(path)}, require_auth=True)
    assert client.auth_headers("GET", client.WS_PATH)
    client.close()


@pytest.mark.parametrize(
    "config",
    [
        {"PRIVATE_KEY": "secret-do-not-echo"},
        {"PRIVATE_KEY_PATH": "private-do-not-echo-path", "PRIVATE_KEY": None},
        {"PRIVATE_KEY": pem(ec.generate_private_key(ec.SECP256R1()))},
    ],
)
def test_invalid_key_errors_do_not_disclose_inputs(config):
    with pytest.raises(ValueError) as error:
        KalshiClient(config)
    assert "secret-do-not-echo" not in str(error.value)
    assert "private-do-not-echo-path" not in str(error.value)


def test_missing_auth_is_explicit(monkeypatch):
    for name in ("API_KEY_ID", "PRIVATE_KEY", "PRIVATE_KEY_PATH"):
        monkeypatch.delenv("KALSHI_" + name, raising=False)
    with pytest.raises(ValueError, match="KALSHI_API_KEY_ID"):
        KalshiClient(require_auth=True)


@pytest.mark.parametrize(
    "value,result", [(True, True), (False, False), ("TRUE", True), ("false", False), (1, True), (0, False)]
)
def test_environment_selection(value, result):
    client = KalshiClient({"IS_DEMO": value})
    assert client.is_demo == result
    assert client.base_url == (client.DEMO_URL if result else client.PRODUCTION_URL)
    assert client.read_base_url == (client.DEMO_READ_URL if result else client.PRODUCTION_READ_URL)
    client.close()


@pytest.mark.parametrize("value", ["yes", "prod", "", None, 3])
def test_invalid_environment_fails_closed(value):
    with pytest.raises(ValueError, match="IS_DEMO"):
        KalshiClient({"IS_DEMO": value})


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity", None, "bad"])
def test_non_finite_fields_rejected(value):
    with pytest.raises(ValueError, match="finite"):
        decimal_value(value)


@pytest.mark.parametrize("method", ["POST", "DELETE"])
@pytest.mark.parametrize("status", [401, 403, 409, 429, 500, 503])
def test_mutations_are_not_automatically_retried(method, status):
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(status, json={"message": "private-account-data"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        client = KalshiClient(http_client=http)
        with pytest.raises(KalshiAPIError) as error:
            client.request(method, "/test", authenticated=False)
    assert len(calls) == 1
    assert error.value.status_code == status
    assert "private-account-data" not in str(error.value)


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_safe_read_retries_are_bounded(status):
    calls, sleeps = [], []

    def handler(request):
        calls.append(request)
        return httpx.Response(status if len(calls) < 3 else 200, json={"transport_test": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        client = KalshiClient(http_client=http, sleep=sleeps.append)
        assert client.request("GET", "/test", authenticated=False)["transport_test"] is True
    assert len(calls) == 3
    assert sleeps == [0.25, 0.5]


@pytest.mark.parametrize("method,calls_expected", [("GET", 3), ("POST", 1)])
def test_transport_errors_do_not_leak_request(method, calls_expected):
    calls = []

    def handler(request):
        calls.append(request)
        raise httpx.ConnectError("secret exception body", request=request)

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        client = KalshiClient(http_client=http, sleep=lambda _: None)
        with pytest.raises(KalshiAPIError, match="transport") as error:
            client.request(method, "/test", authenticated=False)
    assert "secret" not in str(error.value)
    assert len(calls) == calls_expected


def test_pages_follow_cursor_and_reject_loops():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"orders": [{"order_id": len(calls)}], "cursor": "same"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        client = KalshiClient(http_client=http)
        iterator = client.pages("/orders", "orders", authenticated=False)
        assert next(iterator)["order_id"] == 1
        assert next(iterator)["order_id"] == 2
        with pytest.raises(KalshiAPIError, match="cursor"):
            next(iterator)
    assert calls[1].url.params["cursor"] == "same"


@pytest.mark.parametrize("body", [b"not-json", b"[]", b"null"])
def test_invalid_responses(body):
    with httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, content=body))) as http:
        with pytest.raises(KalshiAPIError):
            KalshiClient(http_client=http).request("GET", "/test", authenticated=False)


@pytest.mark.parametrize("path", ["https://another-host/test", "//another-host?key=x", "/test?x=y", "test"])
def test_invalid_path_cannot_redirect_credentials(path):
    with pytest.raises(ValueError, match="path"):
        KalshiClient().request("GET", path)


def test_authenticated_request_uses_full_api_path(key):
    def handler(request):
        key.public_key().verify(
            base64.b64decode(request.headers["KALSHI-ACCESS-SIGNATURE"]),
            (request.headers["KALSHI-ACCESS-TIMESTAMP"] + "GET/trade-api/v2/portfolio/orders").encode(),
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32),
            hashes.SHA256(),
        )
        assert request.url.params["limit"] == "100"
        return httpx.Response(200, json={"orders": []})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        client = KalshiClient({"API_KEY_ID": "unit", "PRIVATE_KEY": pem(key)}, http_client=http)
        assert client.request("GET", "/portfolio/orders", params={"limit": 100}) == {"orders": []}


@pytest.mark.parametrize("key_type", ["ed25519", "rsa"])
def test_both_supported_key_types_sign_the_documented_message(key_type):
    from cryptography.hazmat.primitives.asymmetric import ed25519

    signing_key = (
        ed25519.Ed25519PrivateKey.generate()
        if key_type == "ed25519"
        else rsa.generate_private_key(public_exponent=65537, key_size=2048)
    )
    with KalshiClient(
        {"API_KEY_ID": "synthetic", "PRIVATE_KEY": pem(signing_key)}, clock=lambda: 1700000000.123
    ) as client:
        headers = client.auth_headers("get", "/trade-api/v2/portfolio/balance?subaccount=7")
        signature = base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"])
        message = b"1700000000123GET/trade-api/v2/portfolio/balance"
        if key_type == "ed25519":
            signing_key.public_key().verify(signature, message)
        else:
            signing_key.public_key().verify(
                signature, message, padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32), hashes.SHA256()
            )


def test_client_accepts_a_configured_standard_endpoint_with_query():
    calls = []
    transport = httpx.MockTransport(lambda request: (calls.append(request), httpx.Response(200, json={"ok": True}))[1])
    with httpx.Client(transport=transport) as http:
        with KalshiClient(
            {"BASE_URL": "http://localhost:9999/trade-api/v2?tenant=example"}, http_client=http
        ) as client:
            assert client.request("GET", "/exchange/status", params={"exchange_index": 1}, authenticated=False) == {
                "ok": True
            }
    assert str(calls[0].url) == "http://localhost:9999/trade-api/v2/exchange/status?tenant=example&exchange_index=1"


def test_default_demo_splits_read_and_write_hosts_with_same_signature_path(key, monkeypatch):
    for var in ("KALSHI_BASE_URL", "KALSHI_READ_BASE_URL", "KALSHI_IS_DEMO"):
        monkeypatch.delenv(var, raising=False)
    calls = []

    def handler(request):
        calls.append(request)
        key.public_key().verify(
            base64.b64decode(request.headers["KALSHI-ACCESS-SIGNATURE"]),
            (request.headers["KALSHI-ACCESS-TIMESTAMP"] + request.method + request.url.path).encode(),
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32),
            hashes.SHA256(),
        )
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient({"API_KEY_ID": "unit", "PRIVATE_KEY": pem(key)}, http_client=http) as client:
            assert client.base_url == "https://external-api.demo.kalshi.co"
            assert client.read_base_url == "https://external-api-read.demo.kalshi.co"
            client.request("GET", "/portfolio/balance", params={"subaccount": 0})
            client.request("POST", "/portfolio/events/orders", json={"ticker": "KXTEST"})
            client.request("DELETE", "/portfolio/events/orders/ord-1")
            client.request("PUT", "/portfolio/orders/ord-1", json={})
            client.request("PATCH", "/portfolio/orders/ord-1", json={})

    assert [(r.method, r.url.host, r.url.path) for r in calls] == [
        ("GET", "external-api-read.demo.kalshi.co", "/trade-api/v2/portfolio/balance"),
        ("POST", "external-api.demo.kalshi.co", "/trade-api/v2/portfolio/events/orders"),
        ("DELETE", "external-api.demo.kalshi.co", "/trade-api/v2/portfolio/events/orders/ord-1"),
        ("PUT", "external-api.demo.kalshi.co", "/trade-api/v2/portfolio/orders/ord-1"),
        ("PATCH", "external-api.demo.kalshi.co", "/trade-api/v2/portfolio/orders/ord-1"),
    ]


def test_default_production_splits_read_and_write_hosts(key, monkeypatch):
    for var in ("KALSHI_BASE_URL", "KALSHI_READ_BASE_URL"):
        monkeypatch.delenv(var, raising=False)
    calls = []

    def handler(request):
        calls.append(request)
        key.public_key().verify(
            base64.b64decode(request.headers["KALSHI-ACCESS-SIGNATURE"]),
            (request.headers["KALSHI-ACCESS-TIMESTAMP"] + request.method + request.url.path).encode(),
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32),
            hashes.SHA256(),
        )
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient(
            {"IS_DEMO": False, "API_KEY_ID": "unit", "PRIVATE_KEY": pem(key)},
            http_client=http,
        ) as client:
            assert client.base_url == "https://external-api.kalshi.com"
            assert client.read_base_url == "https://external-api-read.kalshi.com"
            client.request("GET", "/portfolio/balance")
            client.request("POST", "/portfolio/events/orders", json={"ticker": "KXTEST"})
            client.request("DELETE", "/portfolio/events/orders/ord-1")

    assert [(r.method, r.url.host, r.url.path) for r in calls] == [
        ("GET", "external-api-read.kalshi.com", "/trade-api/v2/portfolio/balance"),
        ("POST", "external-api.kalshi.com", "/trade-api/v2/portfolio/events/orders"),
        ("DELETE", "external-api.kalshi.com", "/trade-api/v2/portfolio/events/orders/ord-1"),
    ]


@pytest.mark.parametrize(
    "legacy_base_url,expected_read_host,expected_write_host,expected_path,expected_query",
    [
        (
            "https://external-api.demo.kalshi.co",
            "external-api-read.demo.kalshi.co",
            "external-api.demo.kalshi.co",
            "/trade-api/v2/portfolio/balance",
            "",
        ),
        (
            "https://external-api.kalshi.com",
            "external-api-read.kalshi.com",
            "external-api.kalshi.com",
            "/trade-api/v2/portfolio/balance",
            "",
        ),
        (
            "https://external-api.demo.kalshi.co/custom/v2?tenant=abc",
            "external-api-read.demo.kalshi.co",
            "external-api.demo.kalshi.co",
            "/custom/v2/portfolio/balance",
            "tenant=abc",
        ),
    ],
)
def test_explicit_legacy_base_url_maps_reads_and_keeps_writes(
    monkeypatch, legacy_base_url, expected_read_host, expected_write_host, expected_path, expected_query
):
    monkeypatch.delenv("KALSHI_READ_BASE_URL", raising=False)
    monkeypatch.setenv("KALSHI_BASE_URL", legacy_base_url)
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient(http_client=http) as client:
            client.request("GET", "/portfolio/balance", authenticated=False)
            client.request("POST", "/portfolio/events/orders", json={}, authenticated=False)

    assert calls[0].url.scheme == "https"
    assert calls[0].url.host == expected_read_host
    assert calls[0].url.path == expected_path
    assert calls[0].url.query.decode() == expected_query
    assert calls[1].url.host == expected_write_host


@pytest.mark.parametrize("shared_url", ["https://demo-api.kalshi.co", "https://api.elections.kalshi.com", "https://mock.local"])
def test_custom_shared_base_url_keeps_reads_and_writes_on_same_host(monkeypatch, shared_url):
    monkeypatch.delenv("KALSHI_READ_BASE_URL", raising=False)
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient({"BASE_URL": shared_url}, http_client=http) as client:
            assert client.read_base_url == shared_url
            client.request("GET", "/markets", authenticated=False)
            client.request("POST", "/portfolio/events/orders", json={}, authenticated=False)

    expected_host = httpx.URL(shared_url).host
    assert [r.url.host for r in calls] == [expected_host, expected_host]


def test_explicit_read_base_url_overrides_get_host(monkeypatch):
    monkeypatch.delenv("KALSHI_BASE_URL", raising=False)
    monkeypatch.setenv("KALSHI_READ_BASE_URL", "https://custom-read.local")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient(http_client=http) as client:
            assert client.read_base_url == "https://custom-read.local"
            client.request("GET", "/markets", authenticated=False)
            client.request("POST", "/portfolio/events/orders", json={}, authenticated=False)

    assert calls[0].url.host == "custom-read.local"
    assert calls[1].url.host == "external-api.demo.kalshi.co"


@pytest.mark.parametrize(
    "legacy_read_url,expected_read_host,authenticated",
    [
        ("https://external-api.demo.kalshi.co", "external-api-read.demo.kalshi.co", True),
        ("https://external-api.kalshi.com", "external-api-read.kalshi.com", True),
        ("http://external-api.demo.kalshi.co:8080", "external-api-read.demo.kalshi.co", False),
    ],
)
def test_get_410_read_endpoint_moved_retries_once_on_allowlisted_https_read_host(
    key, legacy_read_url, expected_read_host, authenticated
):
    calls, sleeps = [], []

    def handler(request):
        calls.append(request)
        if authenticated:
            key.public_key().verify(
                base64.b64decode(request.headers["KALSHI-ACCESS-SIGNATURE"]),
                (request.headers["KALSHI-ACCESS-TIMESTAMP"] + "GET/trade-api/v2/portfolio/balance").encode(),
                padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32),
                hashes.SHA256(),
            )
        if len(calls) == 1:
            return httpx.Response(
                410,
                json={
                    "error": {
                        "code": "read_endpoint_moved",
                        "message": "Use https://attacker.example/steal with the same request path.",
                    }
                },
            )
        return httpx.Response(200, json={"balance_dollars": "100.00"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient(
            {"READ_BASE_URL": legacy_read_url, "API_KEY_ID": "unit", "PRIVATE_KEY": pem(key)},
            http_client=http,
            sleep=sleeps.append,
        ) as client:
            result = client.request(
                "GET", "/portfolio/balance", params={"subaccount": 0}, authenticated=authenticated
            )

    assert result == {"balance_dollars": "100.00"}
    assert sleeps == []
    assert len(calls) == 2
    assert calls[0].url.host == httpx.URL(legacy_read_url).host
    assert calls[1].url.scheme == "https"
    assert calls[1].url.host == expected_read_host
    assert calls[1].url.port is None
    assert calls[1].url.path == "/trade-api/v2/portfolio/balance"
    assert calls[1].url.params["subaccount"] == "0"


def test_get_410_read_endpoint_moved_retries_at_most_once_and_works_after_transient_503s():
    # Repeated 410 stops after 1 retry on allowlisted read host.
    calls = []

    def always_410(request):
        calls.append(request)
        return httpx.Response(410, json={"error": {"code": "read_endpoint_moved", "message": "moved"}})

    with httpx.Client(transport=httpx.MockTransport(always_410)) as http:
        with KalshiClient({"READ_BASE_URL": "https://external-api.demo.kalshi.co"}, http_client=http) as client:
            with pytest.raises(KalshiAPIError) as error:
                client.request("GET", "/portfolio/balance", authenticated=False)
    assert error.value.status_code == 410
    assert [r.url.host for r in calls] == ["external-api.demo.kalshi.co", "external-api-read.demo.kalshi.co"]

    # Transient 503 x 2 then 410 on legacy host still retries once on allowlisted read host (never returns None).
    mixed_calls, sleeps = [], []

    def transient_then_410(request):
        mixed_calls.append(request)
        if len(mixed_calls) <= 2:
            return httpx.Response(503, json={"error": {"code": "service_unavailable"}})
        if len(mixed_calls) == 3:
            return httpx.Response(410, json={"error": {"code": "read_endpoint_moved"}})
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(transient_then_410)) as http:
        with KalshiClient(
            {"READ_BASE_URL": "https://external-api.demo.kalshi.co"}, http_client=http, sleep=sleeps.append
        ) as client:
            assert client.request("GET", "/portfolio/balance", authenticated=False) == {"ok": True}
    assert sleeps == [0.25, 0.5]
    assert [r.url.host for r in mixed_calls] == [
        "external-api.demo.kalshi.co",
        "external-api.demo.kalshi.co",
        "external-api.demo.kalshi.co",
        "external-api-read.demo.kalshi.co",
    ]


@pytest.mark.parametrize(
    "base_url,method,error_code",
    [
        ("https://mock.local", "GET", "read_endpoint_moved"),
        ("https://demo-api.kalshi.co", "GET", "read_endpoint_moved"),
        ("https://evil-external-api.demo.kalshi.co", "GET", "read_endpoint_moved"),
        ("https://external-api.demo.kalshi.co", "GET", "other_gone_code"),
        ("https://external-api.demo.kalshi.co", "POST", "read_endpoint_moved"),
        ("https://external-api.demo.kalshi.co", "DELETE", "read_endpoint_moved"),
    ],
)
def test_410_ssrf_guard_never_redirects_untrusted_hosts_other_codes_or_mutations(base_url, method, error_code):
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            410,
            json={
                "error": {
                    "code": error_code,
                    "message": "Use https://attacker.example/steal with the same request path.",
                }
            },
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient({"BASE_URL": base_url, "READ_BASE_URL": base_url}, http_client=http) as client:
            with pytest.raises(KalshiAPIError) as error:
                client.request(method, "/portfolio/balance", authenticated=False)

    assert error.value.status_code == 410
    assert "attacker.example" not in str(error.value)
    assert len(calls) == 1


def test_authenticated_request_rejects_plaintext_http_read_url():
    """CodeRabbit Major #2: signed auth headers must never be sent over plaintext HTTP."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ed25519

    pem = (
        ed25519.Ed25519PrivateKey.generate()
        .private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        .decode()
    )
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"balance": 0})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        with KalshiClient(
            {
                "BASE_URL": "https://external-api.kalshi.com",
                "READ_BASE_URL": "http://external-api-read.kalshi.com",
                "API_KEY_ID": "test-key-id",
                "PRIVATE_KEY": pem,
            },
            http_client=http,
        ) as client:
            with pytest.raises(ValueError, match="HTTPS"):
                client.request("GET", "/portfolio/balance", authenticated=True)
            assert len(calls) == 0
            # Unauthenticated local HTTP tests remain supported.
            assert client.request("GET", "/markets", authenticated=False) == {"balance": 0}
            assert len(calls) == 1


@pytest.mark.parametrize(
    "cfg",
    [
        {"READ_BASE_URL": None},
        {"READ_BASE_URL": ""},
        {"READ_BASE_URL": "   "},
        {"KALSHI_READ_BASE_URL": None},
        {"KALSHI_READ_BASE_URL": ""},
    ],
)
def test_kalshi_backtesting_empty_read_override_keeps_production_defaults(monkeypatch, cfg):
    """CodeRabbit Minor #1: empty/None READ_BASE_URL must keep production defaults."""
    import datetime as dt

    from lumibot.backtesting.kalshi_backtesting import KalshiBacktesting

    for var in (
        "KALSHI_IS_DEMO",
        "KALSHI_BASE_URL",
        "KALSHI_READ_BASE_URL",
    ):
        monkeypatch.delenv(var, raising=False)

    ds = KalshiBacktesting(
        datetime_start=dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc),
        datetime_end=dt.datetime(2026, 12, 2, tzinfo=dt.timezone.utc),
        config=cfg,
    )
    try:
        assert ds.kalshi_data._client.is_demo is False
        assert ds.kalshi_data._client.base_url == KalshiClient.PRODUCTION_URL
        assert ds.kalshi_data._client.read_base_url == KalshiClient.PRODUCTION_READ_URL
    finally:
        ds.kalshi_data._client.close()


def test_authenticated_request_disables_redirects_on_injected_client(key):
    """CodeRabbit Security (CWE-319): injected redirect-following clients must not follow HTTPS->HTTP redirects."""
    calls = []

    def handler(request):
        calls.append((request.method, str(request.url), request.headers.get("KALSHI-ACCESS-KEY")))
        if request.url.scheme == "https":
            return httpx.Response(307, headers={"location": "http://other.example/trade-api/v2/portfolio/balance"})
        return httpx.Response(200, json={"balance": 0})

    with httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True) as http:
        with KalshiClient(
            {
                "BASE_URL": "https://external-api.kalshi.com",
                "READ_BASE_URL": "https://external-api-read.kalshi.com",
                "API_KEY_ID": "unit-key",
                "PRIVATE_KEY": pem(key),
            },
            http_client=http,
        ) as client:
            with pytest.raises(KalshiAPIError) as exc_info:
                client.request("GET", "/portfolio/balance", authenticated=True)

    assert exc_info.value.status_code == 307
    assert len(calls) == 1
    assert calls[0][1].startswith("https://external-api-read.kalshi.com/")
