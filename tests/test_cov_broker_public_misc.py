"""Offline unit tests for oauth_refresh_mode, trade_event_priority, public_helpers, and Public broker."""

from __future__ import annotations

import base64
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
import requests

from lumibot.brokers.oauth_refresh_mode import (
    OAUTH_REFRESH_MODE_AUTO,
    OAUTH_REFRESH_MODE_ENV,
    OAUTH_REFRESH_MODE_EXTERNAL,
    get_oauth_refresh_mode,
    is_external_oauth_refresh_mode,
)
from lumibot.brokers.public import (
    Public,
    PublicOrderUncertain,
    _is_truthy_paper,
)
from lumibot.brokers.trade_event_priority import (
    PRIORITY_FILL_EVENTS,
    should_hold_trade_event_for_sync,
)
from lumibot.data_sources import PublicData
from lumibot.entities import Asset, Order
from lumibot.tools.public_helpers import (
    MAX_RETRY_AFTER_SECONDS,
    PublicAPIError,
    PublicClient,
    _decode_jwt_exp,
    _extract_error_code,
    _parse_retry_after,
    _sanitize_error_code,
    asset_to_public_instrument,
    ensure_uuid,
    format_decimal,
    format_osi_option_symbol,
    normalize_crypto_symbol,
    optional_finite_float,
    parse_iso_timestamp,
    parse_osi_option_symbol,
    positive_decimal_str,
    public_instrument_to_asset,
    redact_secrets,
    require_decimal,
    signed_decimal_str,
)


def _make_jwt(payload: dict) -> str:
    header = base64.urlsafe_b64encode(json.dumps({"alg": "HS256"}).encode()).decode().rstrip("=")
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"{header}.{body}.sigpart123"


def _mock_response(status_code: int = 200, json_data=None, content: bytes | None = None, headers=None, json_exc=None):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    if json_exc is not None:
        resp.json.side_effect = json_exc
        resp.content = b"not-json" if content is None else content
    elif json_data is not None:
        resp.json.return_value = json_data
        resp.content = json.dumps(json_data).encode() if content is None else content
    else:
        resp.json.return_value = {}
        resp.content = b"" if content is None else content
    return resp


def _make_public_broker(client=None, config=None, data_source=None):
    if client is None:
        client = MagicMock(spec=PublicClient)
        client.get_accounts.return_value = [{"accountId": "ACCT-1", "accountType": "BROKERAGE"}]
    cfg = {"API_SECRET": "super-secret-value-1234", "ACCOUNT_ID": "ACCT-1"}
    if config is not None:
        cfg = config
    broker = Public(
        cfg,
        data_source=data_source,
        connect_stream=False,
        client=client,
        start_orders_thread=False,
    )
    return broker, client


# =====================================================================
# 1. oauth_refresh_mode.py
# =====================================================================


class TestOAuthRefreshMode:
    def test_defaults_and_config_override(self, monkeypatch):
        monkeypatch.delenv(OAUTH_REFRESH_MODE_ENV, raising=False)
        assert get_oauth_refresh_mode() == OAUTH_REFRESH_MODE_AUTO
        assert is_external_oauth_refresh_mode() is False

        monkeypatch.setenv(OAUTH_REFRESH_MODE_ENV, "external")
        assert get_oauth_refresh_mode() == OAUTH_REFRESH_MODE_EXTERNAL
        assert is_external_oauth_refresh_mode() is True
        assert get_oauth_refresh_mode("not-a-dict") == OAUTH_REFRESH_MODE_EXTERNAL

        assert get_oauth_refresh_mode({OAUTH_REFRESH_MODE_ENV: " AUTO "}) == OAUTH_REFRESH_MODE_AUTO
        assert is_external_oauth_refresh_mode({OAUTH_REFRESH_MODE_ENV: "auto"}) is False

        assert get_oauth_refresh_mode({OAUTH_REFRESH_MODE_ENV: "External"}) == OAUTH_REFRESH_MODE_EXTERNAL
        assert get_oauth_refresh_mode({OAUTH_REFRESH_MODE_ENV: None}) == OAUTH_REFRESH_MODE_EXTERNAL

    def test_empty_value_defaults_to_auto_and_invalid_raises(self, monkeypatch):
        monkeypatch.setenv(OAUTH_REFRESH_MODE_ENV, "")
        assert get_oauth_refresh_mode() == OAUTH_REFRESH_MODE_AUTO

        with pytest.raises(ValueError, match="LUMIBOT_OAUTH_REFRESH_MODE"):
            get_oauth_refresh_mode({OAUTH_REFRESH_MODE_ENV: "manual"})


# =====================================================================
# 2. trade_event_priority.py
# =====================================================================


class TestTradeEventPriority:
    def test_priority_rules(self):
        assert "fill" in PRIORITY_FILL_EVENTS
        assert "partial_fill" in PRIORITY_FILL_EVENTS

        assert should_hold_trade_event_for_sync(
            hold_trade_events=False, is_backtesting=False, type_event="new"
        ) is False
        assert should_hold_trade_event_for_sync(
            hold_trade_events=True, is_backtesting=True, type_event="new"
        ) is False
        assert should_hold_trade_event_for_sync(
            hold_trade_events=True, is_backtesting=False, type_event="fill"
        ) is False
        assert should_hold_trade_event_for_sync(
            hold_trade_events=True, is_backtesting=False, type_event="partial_fill"
        ) is False
        assert should_hold_trade_event_for_sync(
            hold_trade_events=True, is_backtesting=False, type_event="new"
        ) is True
        assert should_hold_trade_event_for_sync(
            hold_trade_events=True, is_backtesting=False, type_event="canceled"
        ) is True


# =====================================================================
# 3. public_helpers.py
# =====================================================================


class TestPublicHelpersUtilities:
    def test_redact_secrets_and_error_codes(self):
        assert redact_secrets("") == ""
        jwt = _make_jwt({"exp": 9999999999})
        raw = f'Bearer mytok123 {jwt} "secret": "abcde" password=xyz123 customSecret99 tiny'
        redacted = redact_secrets(raw, secrets=("customSecret99", "abc", ""))
        assert "mytok123" not in redacted
        assert jwt not in redacted
        assert "abcde" not in redacted
        assert "xyz123" not in redacted
        assert "customSecret99" not in redacted
        assert "tiny" in redacted
        assert "[REDACTED]" in redacted
        assert "[REDACTED_JWT]" in redacted

        assert _sanitize_error_code(None) is None
        assert _sanitize_error_code("ERR_123-a.b") == "ERR_123-a.b"
        assert _sanitize_error_code("bad code with spaces") is None
        assert _sanitize_error_code("") is None

    def test_public_api_error_semantics(self):
        err_500 = PublicAPIError("order", status=500, code="SRV_ERR", detail="Bearer secret1234", secrets=("secret1234",))
        assert err_500.uncertain is True
        assert err_500.write_outcome_unknown is True
        assert "500" in str(err_500) and "SRV_ERR" in str(err_500)
        assert "secret1234" not in str(err_500)

        err_400 = PublicAPIError("order", status=400, code="BAD_REQ")
        assert err_400.uncertain is False

        err_408 = PublicAPIError("order", status=408)
        assert err_408.uncertain is True

        err_429 = PublicAPIError("order", status=429)
        assert err_429.uncertain is True

        err_none = PublicAPIError("order", status="not-int")
        assert err_none.status is None
        assert err_none.uncertain is True

        err_explicit = PublicAPIError("order", status=500, uncertain=False)
        assert err_explicit.uncertain is False

    def test_decimal_and_float_helpers(self):
        assert require_decimal("12.3400", "price") == Decimal("12.3400")
        assert format_decimal(Decimal("12.3400")) == "12.34"
        assert format_decimal(Decimal("100.00")) == "100"
        assert format_decimal(Decimal("-0.0")) == "0"
        assert format_decimal(Decimal("0.000001")) == "0.000001"

        for bad in (None, True, False, "", "   ", "abc", "NaN", "Infinity"):
            with pytest.raises(ValueError):
                require_decimal(bad, "f")

        assert positive_decimal_str("10.50", "qty") == "10.5"
        with pytest.raises(ValueError):
            positive_decimal_str(0, "qty")
        with pytest.raises(ValueError):
            positive_decimal_str("-1", "qty")

        assert signed_decimal_str("-2.50", "credit") == "-2.5"
        assert signed_decimal_str("0", "zero") == "0"

        assert optional_finite_float("3.14") == 3.14
        assert optional_finite_float(None) is None
        assert optional_finite_float(True) is None
        assert optional_finite_float("  ") is None
        assert optional_finite_float("bad") is None
        assert optional_finite_float("NaN") is None
        assert optional_finite_float("Infinity") is None

    def test_ensure_uuid(self):
        u1 = ensure_uuid(None)
        UUID(u1)
        u2 = ensure_uuid("   ")
        UUID(u2)
        assert u1 != u2

        raw_hex = "12345678123456781234567812345678"
        assert ensure_uuid(raw_hex) == "12345678-1234-5678-1234-567812345678"

        det1 = ensure_uuid("my-custom-key")
        det2 = ensure_uuid("my-custom-key")
        assert det1 == det2
        assert UUID(det1).version == 5

    def test_crypto_and_option_and_instrument_mapping(self):
        assert normalize_crypto_symbol("btc") == "BTC-USD"
        assert normalize_crypto_symbol("eth/usdc") == "ETH-USDC"
        assert normalize_crypto_symbol(Asset("SOL", asset_type=Asset.AssetType.CRYPTO), quote=Asset("USD", asset_type=Asset.AssetType.FOREX)) == "SOL-USD"
        assert normalize_crypto_symbol("BTC-USD", quote="USD") == "BTC-USD"

        with pytest.raises(ValueError):
            normalize_crypto_symbol("   ")
        with pytest.raises(ValueError):
            normalize_crypto_symbol("BTC-")
        with pytest.raises(ValueError):
            normalize_crypto_symbol("BTC-USD", quote="EUR")

        opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=250.5, right="CALL")
        assert format_osi_option_symbol(opt) == "AAPL261218C00250500"

        opt_dt = SimpleNamespace(asset_type=Asset.AssetType.OPTION, symbol="SPY", expiration=datetime(2026, 6, 19, 16, 0), strike=500, right="P")
        assert format_osi_option_symbol(opt_dt) == "SPY260619P00500000"

        opt_str = SimpleNamespace(asset_type=Asset.AssetType.OPTION, symbol="QQQ", expiration="2026-07-17", strike="400", right="PUT")
        assert format_osi_option_symbol(opt_str) == "QQQ260717P00400000"

        with pytest.raises(ValueError):
            format_osi_option_symbol(Asset("AAPL"))
        with pytest.raises(ValueError):
            format_osi_option_symbol(SimpleNamespace(asset_type=Asset.AssetType.OPTION, symbol="", expiration=date(2026, 1, 1), strike=10, right="CALL"))
        with pytest.raises(ValueError):
            format_osi_option_symbol(SimpleNamespace(asset_type=Asset.AssetType.OPTION, symbol="AAPL", expiration=12345, strike=10, right="CALL"))
        with pytest.raises(ValueError):
            format_osi_option_symbol(SimpleNamespace(asset_type=Asset.AssetType.OPTION, symbol="AAPL", expiration=date(2026, 1, 1), strike=10, right="X"))
        with pytest.raises(ValueError):
            format_osi_option_symbol(SimpleNamespace(asset_type=Asset.AssetType.OPTION, symbol="AAPL", expiration=date(2026, 1, 1), strike=0, right="CALL"))
        with pytest.raises(ValueError):
            format_osi_option_symbol(SimpleNamespace(asset_type=Asset.AssetType.OPTION, symbol="AAPL", expiration=date(2026, 1, 1), strike=1000000, right="CALL"))

        assert parse_osi_option_symbol("AAPL  261218C00250500") == ("AAPL", date(2026, 12, 18), "CALL", 250.5)
        assert parse_osi_option_symbol("SPY260619P00500000") == ("SPY", date(2026, 6, 19), "PUT", 500.0)
        with pytest.raises(ValueError):
            parse_osi_option_symbol("BAD_SYMBOL")

        assert asset_to_public_instrument("aapl") == {"symbol": "AAPL", "type": "EQUITY"}
        assert asset_to_public_instrument(opt) == {"symbol": "AAPL261218C00250500", "type": "OPTION"}
        assert asset_to_public_instrument(Asset("BTC", asset_type=Asset.AssetType.CRYPTO)) == {"symbol": "BTC-USD", "type": "CRYPTO"}
        assert asset_to_public_instrument(Asset("SPX", asset_type=Asset.AssetType.INDEX)) == {"symbol": "SPX", "type": "INDEX"}

        with pytest.raises(ValueError):
            asset_to_public_instrument(SimpleNamespace(asset_type=Asset.AssetType.STOCK, symbol=""))
        with pytest.raises(ValueError):
            asset_to_public_instrument(SimpleNamespace(asset_type=Asset.AssetType.INDEX, symbol=""))
        with pytest.raises(ValueError):
            asset_to_public_instrument(Asset("ES", asset_type=Asset.AssetType.FUTURE))
        with pytest.raises(ValueError):
            asset_to_public_instrument(Asset("EUR", asset_type=Asset.AssetType.FOREX))

        a_eq, q_eq = public_instrument_to_asset({"symbol": "AAPL", "type": "EQUITY"})
        assert a_eq.symbol == "AAPL" and a_eq.asset_type == Asset.AssetType.STOCK and q_eq is None
        a_opt, _ = public_instrument_to_asset({"symbol": "AAPL261218C00250000", "type": "OPTION"})
        assert a_opt.asset_type == Asset.AssetType.OPTION and a_opt.strike == 250.0
        a_c1, q_c1 = public_instrument_to_asset({"symbol": "BTC-USD", "type": "CRYPTO"})
        assert a_c1.symbol == "BTC" and q_c1.symbol == "USD"
        a_c2, q_c2 = public_instrument_to_asset({"symbol": "ETH/USDC", "type": "CRYPTO"})
        assert a_c2.symbol == "ETH" and q_c2.symbol == "USDC"
        a_c3, q_c3 = public_instrument_to_asset({"symbol": "BTCUSD", "type": "CRYPTO"})
        assert a_c3.symbol == "BTC" and q_c3.symbol == "USD"
        a_c4, q_c4 = public_instrument_to_asset({"symbol": "SOL", "type": "CRYPTO"})
        assert a_c4.symbol == "SOL" and q_c4.symbol == "USD"
        a_idx, _ = public_instrument_to_asset({"symbol": "SPX", "type": "INDEX"})
        assert a_idx.asset_type == Asset.AssetType.INDEX
        a_ml, _ = public_instrument_to_asset({"symbol": "AAPL_SPREAD", "type": "MULTI_LEG_INSTRUMENT"})
        assert a_ml.asset_type == Asset.AssetType.MULTILEG

        for bad_inst in ("not-dict", {"type": "EQUITY"}, {"symbol": "X", "type": "BOND"}):
            with pytest.raises(ValueError):
                public_instrument_to_asset(bad_inst)

    def test_internal_jwt_retry_error_and_timestamp_parsers(self):
        good_jwt = _make_jwt({"exp": 1900000000})
        assert _decode_jwt_exp(good_jwt) == 1900000000.0
        assert _decode_jwt_exp("not.a.valid.jwt.token") is None
        assert _decode_jwt_exp("a.!!!.c") is None
        assert _decode_jwt_exp(_make_jwt({"exp": -5})) is None
        arr_jwt = "h." + base64.urlsafe_b64encode(b"[1,2]").decode().rstrip("=") + ".s"
        assert _decode_jwt_exp(arr_jwt) is None

        assert _parse_retry_after(None) is None
        assert _parse_retry_after("2.5") == 2.5
        assert _parse_retry_after("999") == MAX_RETRY_AFTER_SECONDS
        assert _parse_retry_after("-1") is None
        assert _parse_retry_after("nan") is None
        assert _parse_retry_after("abc") is None

        assert _extract_error_code(_mock_response(400, json_exc=ValueError("bad"))) is None
        assert _extract_error_code(_mock_response(400, json_data=[1, 2])) is None
        assert _extract_error_code(_mock_response(400, json_data={"errorCode": "E_42"})) == "E_42"
        assert _extract_error_code(_mock_response(400, json_data={"code": "bad code!"})) is None

        assert parse_iso_timestamp(None) is None
        assert parse_iso_timestamp("") is None
        assert parse_iso_timestamp("   ") is None
        assert parse_iso_timestamp("not-a-date") is None
        dt_naive = datetime(2026, 1, 2, 12, 0, 0)
        assert parse_iso_timestamp(dt_naive) == dt_naive.replace(tzinfo=timezone.utc)
        dt_aware = datetime(2026, 1, 2, 12, 0, 0, tzinfo=timezone(timedelta(hours=-5)))
        assert parse_iso_timestamp(dt_aware).hour == 17
        assert parse_iso_timestamp(1700000000).year == 2023
        assert parse_iso_timestamp(1700000000000).year == 2023
        assert parse_iso_timestamp("1700000000").year == 2023
        assert parse_iso_timestamp("1700000000000").year == 2023
        assert parse_iso_timestamp("2026-05-01T10:00:00Z") == datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)
        assert parse_iso_timestamp("2026-05-01T10:00:00") == datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)


class TestPublicClient:
    def test_init_validation_and_close(self):
        with pytest.raises(ValueError, match="PUBLIC_API_SECRET"):
            PublicClient()
        with pytest.raises(ValueError, match="validityInMinutes"):
            PublicClient("sec", validity_minutes=4)
        with pytest.raises(ValueError, match="validityInMinutes"):
            PublicClient("sec", validity_minutes=1441)
        with pytest.raises(ValueError, match="HTTPS"):
            PublicClient("sec", base_url="http://api.public.com")

        c_own = PublicClient("secret1234", access_token="static1234")
        assert "secret1234" in c_own._secrets()
        assert "static1234" in c_own._secrets()
        c_own.close()

        ext_sess = MagicMock(spec=requests.Session)
        c_ext = PublicClient(access_token="static-only", session=ext_sess)
        c_ext.close()
        ext_sess.close.assert_not_called()

    def test_token_exchange_caching_and_errors(self):
        sess = MagicMock(spec=requests.Session)
        now_mono = [100.0]
        now_wall = [1000.0]
        jwt_tok = _make_jwt({"exp": 1300})  # 300s remaining (< 15*60)

        sess.request.return_value = _mock_response(200, {"accessToken": jwt_tok})
        client = PublicClient(
            "my-secret-key",
            session=sess,
            clock=lambda: now_mono[0],
            wall_clock=lambda: now_wall[0],
            sleep_fn=lambda _: None,
        )
        t1 = client.get_access_token()
        t2 = client.get_access_token()
        assert t1 == jwt_tok == t2
        assert sess.request.call_count == 1

        # Concurrent refresh short-circuit when failed_token != current token
        assert client.get_access_token(force_refresh=True, failed_token="older-token") == jwt_tok
        assert sess.request.call_count == 1

        # Static-token-only client
        static_client = PublicClient(access_token="static-tok", session=sess)
        assert static_client.get_access_token() == "static-tok"
        with pytest.raises(PublicAPIError) as exc_info:
            static_client.get_access_token(force_refresh=True)
        assert exc_info.value.status == 401

        # Exchange error paths
        sess.request.side_effect = requests.ConnectionError("down")
        with pytest.raises(PublicAPIError) as exc_info:
            client.get_access_token(force_refresh=True)
        assert exc_info.value.code == "TRANSPORT_ERROR"

        sess.request.side_effect = None
        sess.request.return_value = _mock_response(403, {"code": "FORBIDDEN"})
        with pytest.raises(PublicAPIError) as exc_info:
            client.get_access_token(force_refresh=True)
        assert exc_info.value.status == 403

        sess.request.return_value = _mock_response(200, json_exc=ValueError("bad"))
        with pytest.raises(PublicAPIError) as exc_info:
            client.get_access_token(force_refresh=True)
        assert exc_info.value.code == "INVALID_JSON"

        sess.request.return_value = _mock_response(200, {"accessToken": "  "})
        with pytest.raises(PublicAPIError) as exc_info:
            client.get_access_token(force_refresh=True)
        assert exc_info.value.code == "MISSING_ACCESS_TOKEN"

    def test_request_retry_matrix_and_write_safety(self):
        sess = MagicMock(spec=requests.Session)
        sleeps = []
        client = PublicClient(
            "secret-xyz",
            session=sess,
            max_get_retries=2,
            backoff_base=0.1,
            sleep_fn=sleeps.append,
        )
        client._access_token = "tok1"
        client._token_expires_at = float("inf")

        # GET retries on Timeout, ConnectionError, 429 (with Retry-After), 500
        sess.request.side_effect = [
            requests.Timeout("t1"),
            _mock_response(429, {"code": "RATE"}, headers={"Retry-After": "1.5"}),
            _mock_response(200, {"ok": True}),
        ]
        assert client.request("GET", "/test") == {"ok": True}
        assert sleeps == [0.1, 1.5]

        # GET exhausts retries on RequestException
        sess.request.side_effect = [
            requests.ConnectionError("c1"),
            requests.ConnectionError("c2"),
            requests.ConnectionError("c3"),
        ]
        with pytest.raises(PublicAPIError) as exc:
            client.request("GET", "/test")
        assert exc.value.code == "TRANSPORT_ERROR"
        assert exc.value.uncertain is False

        # GET exhausts retries on Timeout
        sess.request.side_effect = [requests.Timeout(), requests.Timeout(), requests.Timeout()]
        with pytest.raises(PublicAPIError) as exc:
            client.request("GET", "/test")
        assert exc.value.code == "TIMEOUT"
        assert exc.value.uncertain is False

        # GET 401 refreshes token once and succeeds
        sess.request.side_effect = [
            _mock_response(401, {"code": "EXPIRED"}),
            _mock_response(200, {"accessToken": "tok2"}),
            _mock_response(200, {"refreshed": True}),
        ]
        assert client.request("GET", "/test") == {"refreshed": True}
        assert client._access_token == "tok2"

        # POST 401 with retry_on_401=False clears token and raises uncertain=False
        sess.request.side_effect = [_mock_response(401, {"code": "UNAUTH"})]
        with pytest.raises(PublicAPIError) as exc:
            client.request("POST", "/order", json_body={"x": 1}, retry_on_401=False)
        assert exc.value.status == 401
        assert exc.value.uncertain is False
        assert client._access_token is None

        # Restore token and verify POST NEVER retries on 500/429/408/Timeout/ConnectionError
        client._access_token = "tok3"
        client._token_expires_at = float("inf")
        for side_eff, expected_status in [
            (_mock_response(503, {"code": "UPSTREAM"}), 503),
            (_mock_response(408, {"code": "REQ_TIMEOUT"}), 408),
            (requests.Timeout("t"), None),
            (requests.ConnectionError("c"), None),
        ]:
            sess.request.reset_mock()
            sess.request.side_effect = [side_eff]
            with pytest.raises(PublicAPIError) as exc:
                client.request("POST", "/order", json_body={"a": 1})
            assert sess.request.call_count == 1
            assert exc.value.uncertain is True
            assert exc.value.status == expected_status

        # 204 / empty content & invalid JSON on 200
        sess.request.side_effect = [_mock_response(204, content=b"")]
        assert client.request("DELETE", "/order/1") == {}

        sess.request.side_effect = [_mock_response(200, json_exc=ValueError("bad json"))]
        with pytest.raises(PublicAPIError) as exc:
            client.request("POST", "/order", json_body={"a": 1})
        assert exc.value.code == "INVALID_JSON"
        assert exc.value.uncertain is True

    def test_endpoint_wrappers(self):
        client = PublicClient(access_token="tok")
        with patch.object(client, "request") as req:
            req.return_value = [{"accountId": "1"}]
            assert client.get_accounts() == [{"accountId": "1"}]
            req.return_value = {"accounts": [{"accountId": "2"}]}
            assert client.get_accounts() == [{"accountId": "2"}]
            req.return_value = {"unexpected": True}
            with pytest.raises(PublicAPIError):
                client.get_accounts()

            req.return_value = {"equity": []}
            assert client.get_portfolio("A/1") == {"equity": []}
            req.return_value = []
            with pytest.raises(PublicAPIError):
                client.get_portfolio("A1")

            req.return_value = {"transactions": [1]}
            assert client.get_history("A1", limit=10, cursor=None) == {"transactions": [1]}
            req.return_value = [1, 2]
            assert client.get_history("A1") == {"transactions": [1, 2]}

            req.return_value = {"ok": True}
            assert client.preflight_single_leg("A1", {"a": 1}) == {"ok": True}
            assert client.preflight_multi_leg("A1", {"a": 1}) == {"ok": True}
            assert client.place_order("A1", {"a": 1}) == {"ok": True}
            assert client.place_multileg_order("A1", {"a": 1}) == {"ok": True}
            assert client.replace_order("A1", {"a": 1}) == {"ok": True}
            assert client.cancel_order("A1", "O1") == {"ok": True}
            assert client.get_order("A1", "O1") == {"ok": True}
            req.return_value = []
            assert client.get_order("A1", "O1") == {}

            req.return_value = [{"orderId": "1"}]
            assert client.search_orders("A1") == [{"orderId": "1"}]
            req.return_value = {"orders": [{"orderId": "2"}]}
            assert client.search_orders("A1", {"status": "OPEN"}) == [{"orderId": "2"}]
            req.return_value = "other"
            assert client.search_orders("A1") == []

            req.return_value = [{"last": 100}]
            assert client.get_quotes("A1", [{"symbol": "AAPL", "type": "EQUITY"}]) == [{"last": 100}]
            req.return_value = {"quotes": [{"last": 101}]}
            assert client.get_quotes("A1", []) == [{"last": 101}]
            req.return_value = {}
            assert client.get_quotes("A1", []) == []

            req.return_value = ["2026-12-18", ""]
            assert client.get_option_expirations("A1", {"symbol": "AAPL", "type": "EQUITY"}) == ["2026-12-18"]
            req.return_value = {"expirations": ["2026-12-19"]}
            assert client.get_option_expirations("A1", {"symbol": "AAPL", "type": "EQUITY"}) == ["2026-12-19"]
            req.return_value = {}
            assert client.get_option_expirations("A1", {"symbol": "AAPL", "type": "EQUITY"}) == []

            req.return_value = {"calls": []}
            assert client.get_option_chain("A1", {"symbol": "AAPL", "type": "EQUITY"}, "2026-12-18") == {"calls": []}
            req.return_value = []
            assert client.get_option_chain("A1", {"symbol": "AAPL", "type": "EQUITY"}, "2026-12-18") == {}

            req.return_value = {"bars": []}
            assert client.get_bars("EQUITY", "AAPL", "DAY", "ONE_MINUTE", foo=1, bar=None) == {"bars": []}
            req.return_value = []
            assert client.get_bars("EQUITY", "AAPL", "DAY", "ONE_MINUTE") == {}


# =====================================================================
# 4. lumibot/brokers/public.py
# =====================================================================


class TestPublicBrokerCore:
    def test_truthy_paper_and_init_errors(self):
        assert _is_truthy_paper(None) is False
        assert _is_truthy_paper(False) is False
        assert _is_truthy_paper("0") is False
        assert _is_truthy_paper("no") is False
        assert _is_truthy_paper("") is False
        assert _is_truthy_paper(True) is True
        assert _is_truthy_paper("yes") is True
        assert _is_truthy_paper("1") is True
        with pytest.raises(ValueError, match="PUBLIC_PAPER"):
            _is_truthy_paper("maybe")

        with pytest.raises(ValueError, match="paper trading sandbox"):
            Public({"API_SECRET": "sec", "PAPER": True}, connect_stream=False, start_orders_thread=False)

        with pytest.raises(ValueError, match="PUBLIC_API_SECRET"):
            Public({}, connect_stream=False, start_orders_thread=False)

        # Lazy client creation & sharing with PublicData
        pd_src = PublicData({"API_SECRET": "sec1234", "ACCOUNT_ID": "A1"})
        broker = Public(
            {"API_SECRET": "sec1234", "ACCOUNT_ID": "A1"},
            data_source=pd_src,
            connect_stream=False,
            start_orders_thread=False,
        )
        assert broker._public_data is pd_src
        c = broker.client
        assert isinstance(c, PublicClient)
        assert pd_src._client is c
        broker.cleanup_streams()

    def test_account_selection_and_checkpoint_identity(self):
        broker, client = _make_public_broker(config={"API_SECRET": "sec"})
        assert broker._order_checkpoint_account_identity() == {"account_id": "ACCT-1", "environment": "live"}
        # Second call uses verified cache
        assert broker._selected_account() == "ACCT-1"
        assert client.get_accounts.call_count == 1

        # Failure resolving identity returns None
        broker2, client2 = _make_public_broker(config={"API_SECRET": "sec"})
        client2.get_accounts.side_effect = PublicAPIError("acct", status=500)
        assert broker2._order_checkpoint_account_identity() is None

        # Empty accounts
        broker3, client3 = _make_public_broker(config={"API_SECRET": "sec"})
        client3.get_accounts.return_value = []
        with pytest.raises(ValueError, match="No Public.com trading account"):
            broker3._selected_account()

        # Multiple accounts without explicit ACCOUNT_ID
        broker4, client4 = _make_public_broker(config={"API_SECRET": "sec"})
        client4.get_accounts.return_value = [{"accountId": "A1"}, {"accountId": "A2"}]
        with pytest.raises(ValueError, match="Multiple Public.com accounts"):
            broker4._selected_account()

        # Configured account not found
        broker5, client5 = _make_public_broker(config={"API_SECRET": "sec", "ACCOUNT_ID": "MISSING"})
        client5.get_accounts.return_value = [{"accountId": "A1"}]
        with pytest.raises(ValueError, match="was not found"):
            broker5._selected_account()

    def test_balances_snapshot_and_positions(self):
        broker, client = _make_public_broker()

        # List equity payload
        client.get_portfolio.return_value = {
            "equity": [
                "skip-me",
                {"type": "CASH", "value": "1000.50"},
                {"type": "STOCK", "value": "2500.25"},
            ],
            "buyingPower": {
                "buyingPower": "4000.00",
                "cashOnlyBuyingPower": "1000.50",
                "optionsBuyingPower": "1000.50",
            },
        }
        cash, pos_val, total = broker._get_balances_at_broker(Asset("USD", asset_type=Asset.AssetType.FOREX), "strat")
        assert (cash, pos_val, total) == (1000.5, 2500.25, 3500.75)

        snap = broker.get_balance_snapshot()
        assert snap["buying_power"] == 4000.0
        assert broker.get_buying_power() == 4000.0

        with pytest.raises(ValueError, match="USD only"):
            Public._extract_balances({}, quote_asset=Asset("EUR", asset_type=Asset.AssetType.FOREX))

        # Dict equity variants
        assert Public._extract_balances({"equity": {"cash": "100", "positionsValue": "200", "totalEquity": "300"}}) == (100.0, 200.0, 300.0)
        assert Public._extract_balances({"equity": {"cash": "100", "portfolioValue": "200", "totalAccountValue": "300"}}) == (100.0, 200.0, 300.0)
        assert Public._extract_balances({"equity": {"cash": "100", "portfolioValue": "300", "totalEquity": "300"}}) == (100.0, 200.0, 300.0)
        assert Public._extract_balances({"equity": {"cash": "100", "totalEquity": "250"}}) == (100.0, 150.0, 250.0)
        assert Public._extract_balances({"equity": {"cash": "100", "portfolioValue": "150"}}) == (100.0, 150.0, 250.0)
        assert Public._extract_balances({"totalAccountValue": "100", "equity": [{"type": "CASH", "value": "100"}]}) == (100.0, 0.0, 100.0)
        with pytest.raises(ValueError, match="missing required cash/equity"):
            Public._extract_balances({"equity": {}})

        with pytest.raises(NotImplementedError):
            broker.get_historical_account_value()

        # Positions
        client.get_portfolio.return_value = {
            "positions": [
                "not-a-dict",
                {"quantity": "0", "instrument": {"symbol": "ZERO", "type": "EQUITY"}},
                {"quantity": "10", "side": "LONG", "instrument": {"symbol": "AAPL", "type": "EQUITY"}},
                {"quantity": "5", "side": "SHORT", "symbol": "TSLA", "instrumentType": "EQUITY"},
            ]
        }
        positions = broker._pull_positions("my_strat")
        by_sym = {p.asset.symbol: p.quantity for p in positions}
        assert by_sym == {"AAPL": Decimal("10"), "TSLA": Decimal("-5")}
        assert broker._pull_position("my_strat", Asset("AAPL")).quantity == Decimal("10")
        assert broker._pull_position("my_strat", Asset("MSFT")) is None

    def test_refuse_unsupported_and_payload_builders(self):
        broker, _ = _make_public_broker()
        fut_order = Order("s", Asset("ES", asset_type=Asset.AssetType.FUTURE), 1, Order.OrderSide.BUY)
        assert broker._refuse_unsupported_order(fut_order) is True
        assert fut_order.error_message is not None
        assert broker._refuse_unsupported_order(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY)) is False

        # Expiration builder
        now_ref = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
        o_day = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="day")
        assert Public._build_expiration(o_day) == {"timeInForce": "DAY"}
        o_gtc = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtc")
        assert Public._build_expiration(o_gtc) == {"timeInForce": "GTC"}

        o_gtd_dt = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtd", good_till_date=datetime(2026, 6, 10, 12, 0))
        assert Public._build_expiration(o_gtd_dt, now_utc=now_ref)["timeInForce"] == "GTD"
        o_gtd_date = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtd", good_till_date=date(2026, 6, 10))
        assert Public._build_expiration(o_gtd_date, now_utc=now_ref)["expirationTime"].endswith("23:59:59Z")
        o_gtd_str = Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtd", custom_params={"expirationTime": "2026-06-15T20:00:00Z"})
        assert Public._build_expiration(o_gtd_str, now_utc=now_ref)["expirationTime"] == "2026-06-15T20:00:00Z"

        with pytest.raises(ValueError, match="unsupported time_in_force"):
            Public._build_expiration(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="ioc"))
        with pytest.raises(ValueError, match="require good_till_date"):
            Public._build_expiration(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtd"))
        with pytest.raises(ValueError, match="valid ISO-8601"):
            Public._build_expiration(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtd", custom_params={"expirationTime": "bad"}))
        with pytest.raises(ValueError, match="90 days"):
            Public._build_expiration(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtd", good_till_date=now_ref + timedelta(days=91)), now_utc=now_ref)

        # Equity session builder
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
        assert Public._build_equity_session(Order("s", Asset("BTC", asset_type=Asset.AssetType.CRYPTO), 1, Order.OrderSide.BUY, quote=usd), is_contingent=False, quantity_dec=Decimal("1"), is_cash_amount=False) is None
        with pytest.raises(ValueError, match="equityMarketSession"):
            Public._build_equity_session(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, custom_params={"session": "NOPE"}), is_contingent=False, quantity_dec=Decimal("1"), is_cash_amount=False)
        with pytest.raises(ValueError, match="CORE session"):
            Public._build_equity_session(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, custom_params={"session": "EXTENDED"}), is_contingent=True, quantity_dec=Decimal("1"), is_cash_amount=False)
        with pytest.raises(ValueError, match="DAY time_in_force"):
            Public._build_equity_session(Order("s", Asset("AAPL"), 1, Order.OrderSide.BUY, time_in_force="gtc", custom_params={"session": "EXTENDED"}), is_contingent=False, quantity_dec=Decimal("1"), is_cash_amount=False)
        with pytest.raises(ValueError, match="whole-share"):
            Public._build_equity_session(Order("s", Asset("AAPL"), Decimal("1.5"), Order.OrderSide.BUY, custom_params={"session": "EXTENDED"}), is_contingent=False, quantity_dec=Decimal("1.5"), is_cash_amount=False)
        assert Public._build_equity_session(Order("s", Asset("AAPL"), 2, Order.OrderSide.BUY, custom_params={"session": "TWENTY_FOUR_HOURS"}), is_contingent=False, quantity_dec=Decimal("2"), is_cash_amount=False) == "TWENTY_FOUR_HOURS"

        # Trailing stop spec
        assert Public._build_trailing_stop_spec(trail_price=2.5, trail_percent=None, limit_offset=0.5) == {"type": "AMOUNT", "value": "2.5", "limitOffset": "0.5"}
        assert Public._build_trailing_stop_spec(trail_price=None, trail_percent=0.05, limit_offset=0.01) == {"type": "PERCENTAGE", "value": "0.05", "limitOffset": "0.01"}
        with pytest.raises(ValueError):
            Public._build_trailing_stop_spec(trail_price=1, trail_percent=0.05)
        with pytest.raises(ValueError):
            Public._build_trailing_stop_spec(trail_price=None, trail_percent=None)
        with pytest.raises(ValueError):
            Public._build_trailing_stop_spec(trail_price=None, trail_percent=1.5)
        with pytest.raises(ValueError):
            Public._build_trailing_stop_spec(trail_price=1, trail_percent=None, limit_offset=0)
        with pytest.raises(ValueError):
            Public._build_trailing_stop_spec(trail_price=None, trail_percent=0.05, limit_offset=1.0)

    def test_build_single_order_payload_all_variants(self):
        broker, _ = _make_public_broker()
        aapl = Asset("AAPL")
        opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=200, right="CALL")
        btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

        # Cash amount order
        o_cash = Order("s", aapl, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, custom_params={"amount": "100"})
        p_cash = broker._build_single_order_payload(o_cash)
        assert p_cash["amount"] == "100" and "quantity" not in p_cash

        # Trailing stop + limitOffset -> TRAILING_STOP_LIMIT
        o_trail = Order("s", aapl, 5, Order.OrderSide.SELL, order_type=Order.OrderType.TRAIL, trail_price=2.0, custom_params={"limitOffset": "0.5"})
        p_trail = broker._build_single_order_payload(o_trail)
        assert p_trail["orderType"] == "TRAILING_STOP_LIMIT"
        assert p_trail["trailingStop"]["limitOffset"] == "0.5"

        # Stop & Stop-Limit
        o_stop = Order("s", aapl, 5, Order.OrderSide.SELL, order_type=Order.OrderType.STOP, stop_price=150)
        assert broker._build_single_order_payload(o_stop)["stopPrice"] == "150"
        o_sl = Order("s", aapl, 5, Order.OrderSide.SELL, order_type=Order.OrderType.STOP_LIMIT, stop_price=150, stop_limit_price=149)
        p_sl = broker._build_single_order_payload(o_sl)
        assert p_sl["stopPrice"] == "150" and p_sl["limitPrice"] == "149"

        # Option with buy_to_open
        o_opt = Order("s", opt, 2, Order.OrderSide.BUY_TO_OPEN, order_type=Order.OrderType.LIMIT, limit_price=3.5)
        p_opt = broker._build_single_order_payload(o_opt)
        assert p_opt["openCloseIndicator"] == "OPEN" and p_opt["instrument"]["type"] == "OPTION"

        # BRACKET (with trailing stopLoss)
        o_brk = Order(
            "s", aapl, 10, Order.OrderSide.BUY,
            order_type=Order.OrderType.LIMIT, limit_price=180,
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=200, secondary_trail_percent=0.05,
        )
        p_brk = broker._build_single_order_payload(o_brk)
        assert p_brk["orderClass"] == "BRACKET"
        assert p_brk["takeProfit"] == {"limitPrice": "200"}
        assert p_brk["stopLoss"]["trailingStop"]["type"] == "PERCENTAGE"

        # OTO (stopLoss only, and takeProfit only)
        o_oto_sl = Order("s", aapl, 10, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, order_class=Order.OrderClass.OTO, secondary_stop_price=170, secondary_stop_limit_price=169)
        p_oto = broker._build_single_order_payload(o_oto_sl)
        assert p_oto["orderClass"] == "OTO" and p_oto["stopLoss"] == {"stopPrice": "170", "limitPrice": "169"}

        o_oto_tp = Order("s", aapl, 10, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET, order_class=Order.OrderClass.OTO, secondary_limit_price=210)
        assert broker._build_single_order_payload(o_oto_tp)["takeProfit"] == {"limitPrice": "210"}

        # OCO
        o_oco = Order("s", aapl, 10, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=210, stop_price=170, order_class=Order.OrderClass.OCO)
        p_oco = broker._build_single_order_payload(o_oco)
        assert p_oco["orderClass"] == "OCO" and p_oco["limitPrice"] == "210" and p_oco["stopLoss"] == {"stopPrice": "170"}

        # Error branches
        for bad_order in [
            Order("s", Asset("ES", asset_type=Asset.AssetType.FUTURE), 1, Order.OrderSide.BUY),
            Order("s", btc, 1, Order.OrderSide.BUY, quote=usd, order_class=Order.OrderClass.BRACKET, secondary_limit_price=2, secondary_stop_price=1),
            Order("s", opt, 1, Order.OrderSide.BUY_TO_OPEN, order_type=Order.OrderType.MARKET, custom_params={"amount": "100"}),
            Order("s", aapl, Decimal("1.5"), Order.OrderSide.BUY, order_class=Order.OrderClass.BRACKET, secondary_limit_price=2, secondary_stop_price=1),
            Order("s", opt, Decimal("1.5"), Order.OrderSide.BUY_TO_OPEN),
            Order("s", opt, 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=1.0),
            Order("s", btc, 1, Order.OrderSide.SELL, quote=usd, order_type=Order.OrderType.TRAIL, trail_price=10),
        ]:
            with pytest.raises(ValueError):
                broker._build_single_order_payload(bad_order)

        # Bad side / type / contingent entry type / missing OCO limit / missing BRACKET TP / missing OTO legs / option trailing stopLoss
        bad_side = Order("s", aapl, 1, Order.OrderSide.BUY)
        bad_side.side = "sideways"
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_side)

        bad_type = Order("s", aapl, 1, Order.OrderSide.BUY)
        bad_type.order_type = "exotic"
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_type)

        bad_qty = Order("s", aapl, 1, Order.OrderSide.BUY)
        bad_qty.quantity = 0
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_qty)

        bad_oco_type = Order("s", aapl, 1, Order.OrderSide.SELL, order_type=Order.OrderType.STOP, stop_price=100)
        bad_oco_type.order_class = Order.OrderClass.OCO
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_oco_type)

        bad_oco_lim = Order("s", aapl, 1, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT)
        bad_oco_lim.order_class = Order.OrderClass.OCO
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_oco_lim)

        bad_cont_entry = Order("s", aapl, 1, Order.OrderSide.BUY, order_type=Order.OrderType.STOP, stop_price=100)
        bad_cont_entry.order_class = Order.OrderClass.OTO
        bad_cont_entry.secondary_limit_price = 120
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_cont_entry)

        bad_brk_tp = Order("s", aapl, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        bad_brk_tp.order_class = Order.OrderClass.BRACKET
        bad_brk_tp.secondary_stop_price = 90
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_brk_tp)

        bad_oto_empty = Order("s", aapl, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
        bad_oto_empty.order_class = Order.OrderClass.OTO
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_oto_empty)

        bad_opt_trail = Order("s", opt, 1, Order.OrderSide.BUY_TO_OPEN, order_type=Order.OrderType.LIMIT, limit_price=5.0)
        bad_opt_trail.order_class = Order.OrderClass.OTO
        bad_opt_trail.secondary_trail_price = 1.0
        with pytest.raises(ValueError):
            broker._build_single_order_payload(bad_opt_trail)


class TestPublicBrokerOrderLifecycle:
    def test_submit_order_success_duplicate_and_errors(self):
        broker, client = _make_public_broker()
        aapl = Asset("AAPL")

        # Bracket with child orders & receipt metadata mapping
        tp_child = Order("s", aapl, 10, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=220)
        sl_child = Order("s", aapl, 10, Order.OrderSide.SELL, order_type=Order.OrderType.STOP, stop_price=180)
        brk = Order(
            "s", aapl, 10, Order.OrderSide.BUY,
            order_type=Order.OrderType.LIMIT, limit_price=200,
            order_class=Order.OrderClass.BRACKET,
            child_orders=[tp_child, sl_child],
            custom_params={"client_order_id": "brk-1"},
        )
        client.place_order.return_value = {
            "orderId": "11111111-1111-1111-1111-111111111111",
            "bracketId": "BRK-99",
            "takeProfitOrderId": "TP-1",
            "stopLossOrderId": "SL-1",
            "childOrders": [
                {"orderId": "TP-2", "orderType": "LIMIT"},
                {"orderId": "SL-2", "orderType": "STOP"},
            ],
        }
        submitted = broker._submit_order(brk)
        assert submitted.identifier == "11111111-1111-1111-1111-111111111111"
        assert tp_child.identifier == "TP-2"
        assert sl_child.identifier == "SL-2"
        assert broker.get_tracked_order("TP-2") is tp_child

        # Duplicate orderId raises ValueError
        dup = Order("s", aapl, 1, Order.OrderSide.BUY, identifier="11111111-1111-1111-1111-111111111111")
        with pytest.raises(ValueError, match="already tracked"):
            broker._submit_order(dup)

        # Definite rejection (uncertain=False)
        client.place_order.side_effect = PublicAPIError("order placement", status=400, code="INSUFFICIENT_FUNDS", uncertain=False)
        rej = Order("s", aapl, 1, Order.OrderSide.BUY)
        res = broker._submit_order(rej)
        assert res.error_message is not None

        # Non-dict receipt handling
        client.place_order.side_effect = None
        client.place_order.return_value = "ok-non-dict"
        o_nd = Order("s", aapl, 1, Order.OrderSide.BUY)
        assert broker._submit_order(o_nd) is o_nd

        # Uncertain write recovered via readback
        client.place_order.side_effect = PublicAPIError("order placement", status=504, code="GATEWAY_TIMEOUT", uncertain=True)
        o_rec = Order("s", aapl, 2, Order.OrderSide.BUY, identifier="22222222-2222-2222-2222-222222222222")
        client.get_order.return_value = {
            "orderId": "22222222-2222-2222-2222-222222222222",
            "instrument": {"symbol": "AAPL", "type": "EQUITY"},
            "orderSide": "BUY",
            "orderType": "MARKET",
            "quantity": "2",
            "status": "OPEN",
        }
        res_rec = broker._submit_order(o_rec)
        assert res_rec.identifier == "22222222-2222-2222-2222-222222222222"

        # Uncertain write with failed readback raises PublicOrderUncertain
        client.place_order.side_effect = TimeoutError("timed out")
        client.get_order.side_effect = PublicAPIError("order detail", status=404, uncertain=False)
        client.get_portfolio.return_value = {"orders": []}
        client.search_orders.return_value = []
        o_unc = Order("s", aapl, 2, Order.OrderSide.BUY, identifier="33333333-3333-3333-3333-333333333333")
        with pytest.raises(PublicOrderUncertain):
            broker._submit_order(o_unc)
        assert o_unc.status == Order.OrderStatus.SUBMITTED

    def test_submit_multileg_orders(self):
        broker, client = _make_public_broker()
        opt1 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=200, right="CALL")
        opt2 = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=210, right="CALL")
        eq = Asset("AAPL")

        # is_multileg=False delegates to submit_order
        client.place_order.return_value = {"orderId": "44444444-4444-4444-4444-444444444444"}
        single = Order("s", eq, 1, Order.OrderSide.BUY)
        out = broker._submit_orders([single], is_multileg=False)
        assert len(out) == 1
        assert broker._submit_orders([], is_multileg=True) == []

        # Valid debit spread
        l1 = Order("s", opt1, 2, Order.OrderSide.BUY_TO_OPEN)
        l2 = Order("s", opt2, 2, Order.OrderSide.SELL_TO_OPEN)
        client.place_multileg_order.return_value = {"orderId": "55555555-5555-5555-5555-555555555555"}
        ml_out = broker._submit_orders([l1, l2], is_multileg=True, order_type="debit", price=3.5)
        assert len(ml_out) == 1
        assert ml_out[0].order_class == Order.OrderClass.MULTILEG
        assert ml_out[0].limit_price == 3.5

        # Valid credit covered call (option + equity)
        l_eq = Order("s", eq, 100, Order.OrderSide.BUY, custom_params={"openCloseIndicator": "OPEN"})
        l_call = Order("s", opt2, 1, Order.OrderSide.SELL_TO_OPEN)
        client.place_multileg_order.return_value = {"orderId": "66666666-6666-6666-6666-666666666666"}
        ml_credit = broker._submit_orders([l_eq, l_call], is_multileg=True, order_type="credit", price=2.0)
        assert ml_credit[0].side == Order.OrderSide.SELL
        assert ml_credit[0].limit_price == -2.0

        # Validation failures
        with pytest.raises(ValueError, match="2 and 6 legs"):
            broker._submit_orders([l1], is_multileg=True, price=1.0)
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
        with pytest.raises(ValueError, match="option and equity"):
            broker._submit_orders([l1, Order("s", Asset("BTC", asset_type=Asset.AssetType.CRYPTO), 1, Order.OrderSide.BUY, quote=usd)], is_multileg=True, price=1.0)
        with pytest.raises(ValueError, match="at least one option leg"):
            broker._submit_orders([l_eq, Order("s", eq, 100, Order.OrderSide.SELL)], is_multileg=True, price=1.0)
        with pytest.raises(ValueError, match="at most one equity leg"):
            broker._submit_orders([l1, l_eq, Order("s", eq, 100, Order.OrderSide.SELL)], is_multileg=True, price=1.0)
        with pytest.raises(ValueError, match="single underlying"):
            broker._submit_orders([l1, Order("s", Asset("MSFT", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 12, 18), strike=200, right="CALL"), 1, Order.OrderSide.SELL_TO_OPEN)], is_multileg=True, price=1.0)
        with pytest.raises(ValueError, match="MARKET is unsupported"):
            broker._submit_orders([l1, l2], is_multileg=True, order_type="market", price=1.0)
        with pytest.raises(ValueError, match="LIMIT"):
            broker._submit_orders([l1, l2], is_multileg=True, order_type="stop", price=1.0)
        with pytest.raises(ValueError, match="explicit net limit price"):
            broker._submit_orders([l1, l2], is_multileg=True, order_type="limit", price=None)
        with pytest.raises(ValueError, match="positive limit price"):
            broker._submit_orders([l1, l2], is_multileg=True, order_type="debit", price=0)
        with pytest.raises(ValueError, match="non-zero limit price"):
            broker._submit_orders([l1, l2], is_multileg=True, order_type="credit", price=0)

    def test_modify_and_cancel_order(self):
        broker, client = _make_public_broker()
        aapl = Asset("AAPL")

        # LIMIT replace with new orderId returned
        o_lim = Order("s", aapl, 10, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=150, identifier="O-1")
        client.replace_order.return_value = {"orderId": "O-2"}
        broker._modify_order(o_lim, limit_price=155, quantity=12)
        assert o_lim.identifier == "O-2" and o_lim.replaces == "O-1" and o_lim.limit_price == 155.0 and o_lim.quantity == 12.0

        # STOP and STOP_LIMIT replace
        o_stop = Order("s", aapl, 5, Order.OrderSide.SELL, order_type=Order.OrderType.STOP, stop_price=140, identifier="O-3")
        client.replace_order.return_value = {"orderId": "O-3"}
        broker._modify_order(o_stop, stop_price=138)
        assert o_stop.stop_price == 138.0

        o_sl = Order("s", aapl, 5, Order.OrderSide.SELL, order_type=Order.OrderType.STOP_LIMIT, stop_price=140, stop_limit_price=139, identifier="O-4")
        broker._modify_order(o_sl, limit_price=137, stop_price=138)
        assert o_sl.stop_limit_price == 137.0 and o_sl.stop_price == 138.0

        # Uncertain replace error -> PublicOrderUncertain
        client.replace_order.side_effect = PublicAPIError("replace", status=503, uncertain=True)
        with pytest.raises(PublicOrderUncertain):
            broker._modify_order(o_stop, stop_price=135)
        client.replace_order.side_effect = PublicAPIError("replace", status=400, uncertain=False)
        with pytest.raises(PublicAPIError):
            broker._modify_order(o_stop, stop_price=135)
        client.replace_order.side_effect = None

        # Modify validation errors
        with pytest.raises(ValueError, match="cash-amount"):
            broker._modify_order(Order("s", aapl, 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=10, custom_params={"amount": "10"}))
        with pytest.raises(ValueError, match="equity, option, and crypto"):
            broker._modify_order(Order("s", Asset("SPX", asset_type=Asset.AssetType.INDEX), 1, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=10))
        brk_entry = Order("s", aapl, 5, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=10, order_class=Order.OrderClass.BRACKET, secondary_limit_price=12, secondary_stop_price=8, identifier="B-1")
        with pytest.raises(ValueError, match="bracket or OTO entry"):
            broker._modify_order(brk_entry, limit_price=11)
        closing_leg = Order("s", aapl, 5, Order.OrderSide.SELL, order_type=Order.OrderType.LIMIT, limit_price=12, identifier="C-1")
        closing_leg.parent_identifier = "B-1"
        with pytest.raises(ValueError, match="retain original quantity"):
            broker._modify_order(closing_leg, limit_price=13, quantity=4)
        with pytest.raises(ValueError, match="must be positive"):
            broker._modify_order(o_stop, quantity=0)
        o_stop.filled_quantity = 5
        with pytest.raises(ValueError, match="exceed completed fills"):
            broker._modify_order(o_stop, quantity=5)
        o_stop.filled_quantity = 0
        with pytest.raises(ValueError, match="cannot replace"):
            broker._modify_order(Order("s", aapl, 1, Order.OrderSide.BUY, order_type=Order.OrderType.MARKET))
        with pytest.raises(ValueError, match="trailing stop"):
            broker._modify_order(Order("s", aapl, 1, Order.OrderSide.SELL, order_type=Order.OrderType.TRAIL, trail_price=1.0))

        # Cancel order: normal + concurrent fill readback
        o_can = Order("s", aapl, 5, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=100, identifier="CAN-1")
        broker._process_new_order(o_can)
        client.cancel_order.return_value = {}
        client.get_order.return_value = {
            "orderId": "CAN-1",
            "instrument": {"symbol": "AAPL", "type": "EQUITY"},
            "orderSide": "BUY",
            "orderType": "LIMIT",
            "quantity": "5",
            "status": "CANCELLED",
        }
        broker.cancel_order(o_can)
        assert o_can.is_canceled()

        # Re-entrant cancel short-circuit
        o_can._public_cancel_pending = "CAN-1"
        assert broker.cancel_order(o_can) is None
        o_can._public_cancel_pending = None

        # Cancel returns 409 because already filled -> readback reconciles cleanly
        o_can2 = Order("s", aapl, 5, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=100, identifier="CAN-2")
        broker._process_new_order(o_can2)
        client.cancel_order.side_effect = PublicAPIError("cancel", status=409, uncertain=False)
        client.get_order.return_value = {
            "orderId": "CAN-2",
            "instrument": {"symbol": "AAPL", "type": "EQUITY"},
            "orderSide": "BUY",
            "orderType": "LIMIT",
            "quantity": "5",
            "filledQuantity": "5",
            "averagePrice": "100.0",
            "status": "FILLED",
        }
        broker.cancel_order(o_can2)
        assert o_can2.is_filled()

        # Cancel 404 with no readback re-raises
        client.cancel_order.side_effect = PublicAPIError("cancel", status=404, uncertain=False)
        client.get_order.side_effect = PublicAPIError("get", status=404, uncertain=False)
        client.get_portfolio.return_value = {"orders": []}
        client.search_orders.return_value = []
        o_can3 = Order("s", aapl, 1, Order.OrderSide.BUY, identifier="CAN-3")
        with pytest.raises(PublicAPIError):
            broker.cancel_order(o_can3)

    def test_pull_orders_fallbacks_parsing_and_aged_gtd_sync(self):
        broker, client = _make_public_broker()

        # Fallback 1: 404 on get_order -> found in portfolio orders
        client.get_order.side_effect = PublicAPIError("detail", status=404, uncertain=False)
        client.get_portfolio.return_value = {"orders": [{"orderId": "P-1", "status": "OPEN"}]}
        assert broker._pull_broker_order("P-1")["orderId"] == "P-1"

        # Fallback 2: not in portfolio -> found in search_orders
        client.get_portfolio.side_effect = PublicAPIError("port", status=500)
        client.search_orders.return_value = [{"orderId": "S-1", "status": "FILLED"}]
        assert broker._pull_broker_order("S-1")["orderId"] == "S-1"

        # Fallback 2 also errors -> returns None
        client.search_orders.side_effect = PublicAPIError("search", status=500)
        assert broker._pull_broker_order("NOPE") is None

        # Non-404 on get_order re-raises
        client.get_order.side_effect = PublicAPIError("detail", status=500)
        with pytest.raises(PublicAPIError):
            broker._pull_broker_order("ERR")

        # _pull_broker_all_orders merges versions & survives search failure
        client.get_portfolio.side_effect = None
        client.get_portfolio.return_value = {
            "orders": [{"orderId": "M-1", "version": 1, "status": "OPEN"}]
        }
        client.search_orders.side_effect = None
        client.search_orders.return_value = [
            {"orderId": "M-1", "version": 3, "status": "FILLED"},
            {"orderId": "M-2", "version": 1, "status": "CANCELLED"},
            "bad-row",
        ]
        all_rows = {r["orderId"]: r for r in broker._pull_broker_all_orders()}
        assert all_rows["M-1"]["version"] == 3 and "M-2" in all_rows

        client.search_orders.side_effect = PublicAPIError("search", status=500)
        assert len(broker._pull_broker_all_orders()) == 1

        # Parsing variants
        assert broker._parse_broker_order("bad", "s") is None
        assert broker._parse_broker_order({}, "s") is None

        opt_row = {
            "orderId": "OPT-1",
            "instrument": {"symbol": "AAPL261218C00250000", "type": "OPTION"},
            "orderSide": "BUY",
            "openCloseIndicator": "OPEN",
            "orderType": "STOP_LIMIT",
            "stopPrice": "5.0",
            "limitPrice": "5.2",
            "quantity": "2",
            "filledQuantity": "1",
            "averagePrice": "5.1",
            "status": "PARTIALLY_FILLED",
            "expiration": {"timeInForce": "GTD", "expirationTime": "2026-12-18T21:00:00Z"},
            "bracketId": "PARENT-1",
            "rejectReason": "none",
            "createdAt": "2026-06-01T10:00:00Z",
            "updatedAt": "2026-06-01T10:05:00Z",
            "orderClass": "BRACKET",
            "equityMarketSession": "REGULAR",
            "amount": "500",
            "fees": "0.65",
        }
        parsed_opt = broker._parse_broker_order(opt_row, "s")
        assert parsed_opt.side == Order.OrderSide.BUY_TO_OPEN
        assert parsed_opt.order_type == Order.OrderType.STOP_LIMIT
        assert parsed_opt.stop_price == 5.0 and parsed_opt.stop_limit_price == 5.2
        assert parsed_opt.parent_identifier == "PARENT-1"
        assert parsed_opt.custom_params["equityMarketSession"] == "CORE"
        assert parsed_opt.order_class == Order.OrderClass.BRACKET

        trail_amt = broker._parse_broker_order({
            "orderId": "TR-1",
            "symbol": "AAPL",
            "orderSide": "SELL",
            "orderType": "TRAILING_STOP",
            "trailingStop": {"type": "AMOUNT", "value": "2.5"},
            "quantity": "3",
            "status": "OPEN",
        }, "s")
        assert trail_amt.trail_price == 2.5

        trail_pct = broker._parse_broker_order({
            "orderId": "TR-2",
            "instrument": {"symbol": "AAPL", "type": "EQUITY"},
            "orderSide": "SELL",
            "orderType": "TRAILING_STOP_LIMIT",
            "trailingStop": {"type": "PERCENTAGE", "value": "0.05"},
            "quantity": "3",
            "status": "OPEN",
        }, "s")
        assert trail_pct.trail_percent == 0.05

        stop_row = broker._parse_broker_order({
            "orderId": "ST-1",
            "instrument": {"symbol": "AAPL", "type": "EQUITY"},
            "orderSide": "SELL",
            "orderType": "STOP",
            "stopPrice": "120",
            "quantity": "1",
            "status": "OPEN",
        }, "s")
        assert stop_row.stop_price == 120.0

        # Multileg parsing
        ml_row = {
            "orderId": "ML-1",
            "orderType": "LIMIT",
            "quantity": "2",
            "limitPrice": "-1.5",
            "status": "OPEN",
            "legs": [
                "skip",
                {"instrument": {"symbol": "AAPL261218C00200000", "type": "OPTION"}, "side": "SELL", "openCloseIndicator": "OPEN", "ratioQuantity": 1},
                {"instrument": {"symbol": "AAPL", "type": "EQUITY"}, "side": "BUY", "ratioQuantity": 100},
            ],
        }
        parsed_ml = broker._parse_broker_order(ml_row, "s")
        assert parsed_ml.order_class == Order.OrderClass.MULTILEG
        assert parsed_ml.side == Order.OrderSide.SELL
        assert len(parsed_ml.child_orders) == 2
        assert list(broker._iter_executable_order_tree([parsed_ml])) == [parsed_ml]
        assert list(broker._iter_executable_order_tree([stop_row])) == [stop_row]

        # Strategy isolation & aged GTD order protection in sync_orders
        aged = Order("stratA", Asset("AAPL"), 5, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=100, time_in_force="gtd", identifier="AGED-1")
        aged.broker_create_date = datetime.now(timezone.utc) - timedelta(days=45)
        broker._process_new_order(aged)
        aged2 = Order("stratA", Asset("MSFT"), 5, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=100, time_in_force="gtd", identifier="AGED-2")
        aged2.broker_create_date = datetime.now(timezone.utc) - timedelta(days=45)
        aged2._synced_from_broker = False
        broker._process_new_order(aged2)

        foreign = Order("other", Asset("AAPL"), 1, Order.OrderSide.BUY, identifier="FOREIGN-1")
        assert broker._orders_for_strategy_sync([aged, foreign], "stratA") == [aged]

        client.get_portfolio.return_value = {"orders": []}
        client.search_orders.return_value = []
        broker.sync_orders("stratA")
        assert "AGED-1" in broker._unreconciled_aged_orders
        assert aged.is_active()
        assert aged2._synced_from_broker is False

        # Backtesting short-circuit
        broker.IS_BACKTESTING_BROKER = True
        broker.sync_orders("stratA")
        broker.IS_BACKTESTING_BROKER = False

    def test_realtime_updates_trade_busts_and_polling_stream(self):
        broker, client = _make_public_broker()
        aapl = Asset("AAPL")
        order = Order("stratA", aapl, 10, Order.OrderSide.BUY, order_type=Order.OrderType.LIMIT, limit_price=150, identifier="RT-1")
        broker._process_new_order(order)

        # Invalid/untracked handle_order_update
        assert broker.handle_order_update("bad") is None
        assert broker.handle_order_update({}) is None
        assert broker.handle_order_update({"orderId": "UNKNOWN", "version": 1}) is None

        # Versioned updates: apply v2, ignore stale v1
        res_v2 = broker.handle_order_update({
            "data": {
                "orderId": "RT-1",
                "version": 2,
                "status": "FILLED",
                "filledQuantity": "10",
                "averagePrice": "150.0",
            }
        })
        assert res_v2 is order and order.is_filled()
        res_v1 = broker.handle_order_update({"orderId": "RT-1", "version": 1, "status": "OPEN"})
        assert res_v1 is order and order.is_filled()

        # Trade event errors
        with pytest.raises(ValueError, match="must be a dict"):
            broker.handle_trade_event("bad")
        with pytest.raises(ValueError, match="missing tradeId"):
            broker.handle_trade_event({})

        # Normal trade event
        t_exec = broker.handle_trade_event({"tradeId": "T-1", "orderId": "RT-1", "quantity": "4", "price": "150.0", "status": "EXECUTED"})
        assert t_exec["busted"] is False

        # Trade bust: partial reversal (4 of 10) -> reverts FILLED to PARTIALLY_FILLED, NOT CANCELED
        client.get_portfolio.return_value = {"positions": []}
        client.get_order.return_value = {
            "orderId": "RT-1",
            "instrument": {"symbol": "AAPL", "type": "EQUITY"},
            "orderSide": "BUY",
            "orderType": "LIMIT",
            "quantity": "10",
            "filledQuantity": "6",
            "averagePrice": "150.0",
            "status": "PARTIALLY_FILLED",
        }
        bust1 = broker.handle_trade_event({"data": {"tradeId": "T-1", "status": "CANCELLED"}})
        assert bust1["reversed_quantity"] == 4.0
        assert bust1["reconciled"] is True
        assert not order.is_canceled()

        # Idempotent duplicate bust
        bust_dup = broker.handle_trade_event({"tradeId": "T-1", "status": "CANCELLED"})
        assert bust_dup["already_reconciled"] is True

        # Second bust reversing remaining 6 shares -> OPEN, with REST error deferred
        order.status = Order.OrderStatus.FILLED
        order._filled_event.set()
        order._closed_event.set()
        broker._filled_orders.append(order)
        client.get_portfolio.side_effect = PublicAPIError("port", status=503)
        bust2 = broker.handle_trade_event({"tradeId": "T-2", "orderId": "RT-1", "quantity": "6", "price": "150.0", "status": "BUSTED"})
        assert bust2["reversed_quantity"] == 6.0
        assert bust2["reconciled"] is False
        assert order.status == Order.OrderStatus.OPEN

        # Trade bust with orderId=None
        bust3 = broker.handle_trade_event({"tradeId": "T-3", "quantity": "1", "status": "CANCELLED"}, reconcile_positions=False)
        assert bust3["orderId"] is None

        # PollingStream lifecycle & _poll_tracked_orders
        stream = broker._get_stream_object()
        broker.stream = stream
        broker._register_stream_events()
        with patch.object(stream, "_run") as run_mock:
            broker._run_stream()
            run_mock.assert_called_once()

        # Poll active orders & handle error
        client.get_order.side_effect = PublicAPIError("poll", status=503)
        broker._poll_tracked_orders()
        assert broker._poll_offset >= 1

        client.get_order.side_effect = None
        client.get_order.return_value = {
            "orderId": "RT-1",
            "instrument": {"symbol": "AAPL", "type": "EQUITY"},
            "orderSide": "BUY",
            "orderType": "LIMIT",
            "quantity": "10",
            "status": "OPEN",
        }
        assert broker._refresh_tracked_order(order) in (True, False)
        client.get_order.return_value = {}
        client.get_portfolio.side_effect = None
        client.get_portfolio.return_value = {"orders": []}
        client.search_orders.return_value = []
        assert broker._refresh_tracked_order(order) is False

        broker.IS_BACKTESTING_BROKER = True
        broker._poll_tracked_orders()
        broker.IS_BACKTESTING_BROKER = False

        broker.cleanup_streams()
