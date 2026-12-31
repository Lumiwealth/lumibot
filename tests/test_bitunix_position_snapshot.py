"""Position refresh must not turn an unreadable broker snapshot into flat state."""

import unicodedata
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event, current_thread
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from lumibot.brokers.bitunix import Bitunix, _format_bitunix_snapshot_error
from lumibot.brokers.broker import LumibotBrokerAPIError
from lumibot.entities import Asset, Position
from lumibot.strategies import Strategy
from lumibot.tools.bitunix_helpers import BitUnixClient


def row(symbol="BTCUSDT", qty="0.5", side="SHORT", **overrides):
    return {"symbol": symbol, "qty": qty, "side": side, "avgOpenPrice": "51000", **overrides}


@pytest.fixture
def broker():
    # Real client and broker; intercept transport so no account or order is touched.
    client = BitUnixClient(api_key="test_api_key", secret_key="test_api_secret")
    client._request = MagicMock()
    with patch("lumibot.brokers.bitunix.BitUnixClient", return_value=client), patch(
        "lumibot.brokers.bitunix.BitunixData"
    ) as data:
        data.return_value.client_symbols = set()
        result = Bitunix({"API_KEY": "test_api_key", "API_SECRET": "test_api_secret"}, connect_stream=False)
    result._filled_positions.append(
        Position("test_strategy", Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE), Decimal("-0.25"))
    )
    result._filled_positions.append(
        Position("test_strategy", Asset("ETHUSDT", Asset.AssetType.CRYPTO_FUTURE), Decimal("2"))
    )
    return result


@pytest.mark.parametrize(
    "response",
    [
        None,
        {},
        {"code": 10001, "data": []},
        {"code": 0},
        {"code": 0, "data": None},
        {"code": 0, "data": {}},
        {"code": 0, "data": [row(), None]},
        {"code": 0, "data": [row(), row("ETHUSDT", qty="invalid")]},
        {"code": 0, "data": [row(), row("ETHUSDT", qty="NaN")]},
        {"code": 0, "data": [row(), row("ETHUSDT", qty="Infinity")]},
        {"code": 0, "data": [row(), row("ETHUSDT", side="unknown")]},
        {"code": 0, "data": [row(), row(symbol="")]},
        {"code": 0, "data": [row(), {"symbol": "ETHUSDT", "side": "LONG"}]},
        {"code": 0, "data": [row(), row("ETHUSDT", avgOpenPrice="NaN")]},
        # A long and a short leg on one symbol is a valid HEDGE-mode snapshot
        # since generic position identity (4.6.25); see test_bitunix_hedge_legs.
        # Two rows for the SAME side with no distinct positionId stay ambiguous.
        {"code": 0, "data": [row(side="LONG"), row(side="LONG")]},
        {"code": 0, "data": [row(side="SHORT", positionId="leg-1"), row(side="SHORT", positionId="leg-1")]},
    ],
)
def test_failed_snapshot_preserves_all_positions_and_refresh_retry(broker, response):
    before = [(p.asset, p.quantity) for p in broker._filled_positions.get_list()]
    revision = broker._filled_positions.revision
    broker.api._request.return_value = response
    error = None
    try:
        broker.refresh_positions(SimpleNamespace(name="test_strategy"), ttl_seconds=60)
    except LumibotBrokerAPIError as exc:
        error = exc
    assert [(p.asset, p.quantity) for p in broker._filled_positions.get_list()] == before
    assert broker._filled_positions.revision == revision
    assert error is not None

    # Failed reads must not populate the success throttle or suppress recovery.
    broker.api._request.return_value = {"code": 0, "data": [row()]}
    broker.refresh_positions(SimpleNamespace(name="test_strategy"), ttl_seconds=60)
    assert len(broker._filled_positions.get_list()) == 1
    assert broker._filled_positions.get_list()[0].quantity == Decimal("-0.5")
    assert broker.api._request.call_count == 2


def test_transport_failure_preserves_positions(broker):
    before = [(p.asset, p.quantity) for p in broker._filled_positions.get_list()]
    revision = broker._filled_positions.revision
    broker.api._request.side_effect = TimeoutError("unavailable")
    with pytest.raises(LumibotBrokerAPIError):
        broker.sync_positions(SimpleNamespace(name="test_strategy"))
    assert [(p.asset, p.quantity) for p in broker._filled_positions.get_list()] == before
    assert broker._filled_positions.revision == revision


def test_successful_empty_snapshot_removes_stale_positions(broker):
    cash = Position("test_strategy", broker.get_quote_asset(), Decimal("1000"))
    broker._filled_positions.append(cash)
    broker.api._request.return_value = {"code": 0, "data": []}
    broker.sync_positions(SimpleNamespace(name="test_strategy"))
    assert broker._filled_positions.get_list() == [cash]


@pytest.mark.parametrize("side, expected", [("LONG", "0.5"), ("BUY", "0.5"), ("SHORT", "-0.5"), ("SELL", "-0.5")])
def test_valid_snapshot_preserves_side_and_zero_quantity_contract(broker, side, expected):
    broker.api._request.return_value = {"code": 0, "data": [row(side=side), row("ETHUSDT", qty="0")]}
    broker.sync_positions(None)
    positions = broker._filled_positions.get_list()
    assert len(positions) == 1
    assert positions[0].quantity == Decimal(expected)
    assert positions[0].avg_fill_price == Decimal("51000")
    broker.api._request.assert_called_once_with(method="GET", endpoint="/api/v1/futures/position/get_pending_positions")


def test_public_strategy_position_read_fails_then_recovers(broker):
    strategy = object.__new__(Strategy)
    strategy._name = "test_strategy"
    strategy.broker = broker
    asset = broker._filled_positions.get_list()[0].asset
    broker.api._request.return_value = {"code": 10001}
    with pytest.raises(LumibotBrokerAPIError):
        strategy.get_position(asset)
    assert broker.get_tracked_position(strategy.name, asset).quantity == Decimal("-0.25")

    broker.api._request.return_value = {"code": 0, "data": [row()]}
    assert strategy.get_position(asset).quantity == Decimal("-0.5")


def test_polling_cycle_reports_failure_and_next_cycle_recovers(broker, caplog):
    broker.stream = broker._get_stream_object()
    broker._register_stream_events()
    before = [(p.asset, p.quantity) for p in broker._filled_positions.get_list()]
    broker.api._request.return_value = {"code": 10001}
    broker.stream._poll()
    assert "Bitunix position snapshot request failed" in caplog.text
    assert [(p.asset, p.quantity) for p in broker._filled_positions.get_list()] == before

    broker.api._request.side_effect = [{"code": 0, "data": []}, {"code": 0, "data": {"orderList": []}}]
    broker.stream._poll()
    assert broker._filled_positions.get_list() == []


def test_direct_position_read_accepts_strategy_name(broker):
    broker.api._request.return_value = {"code": 0, "data": [row()]}
    asset = broker._filled_positions.get_list()[0].asset
    position = broker._pull_position("test_strategy", asset)
    assert position.strategy == "test_strategy"
    assert position.quantity == Decimal("-0.5")


@pytest.mark.parametrize("zero_first", [True, False])
def test_zero_quantity_row_does_not_make_active_position_ambiguous(broker, zero_first):
    rows = [row(qty="0", side="LONG"), row(side="SHORT")]
    broker.api._request.return_value = {"code": 0, "data": rows if zero_first else rows[::-1]}
    broker.sync_positions(None)
    positions = broker._filled_positions.get_list()
    assert len(positions) == 1
    assert positions[0].quantity == Decimal("-0.5")


@pytest.mark.parametrize(
    "older_rows, newer_response, expected_quantity",
    [
        ([], {"code": 0, "data": [row(qty="1.5")]}, "-1.5"),
        ([row(qty="0.75")], {"code": 0, "data": [row(qty="1.5")]}, "-1.5"),
        ([row(qty="0.75")], {"code": 0, "data": []}, None),
        ([row(qty="0.75")], {"code": 10001}, "-0.75"),
        ([], {"code": 10001}, None),
    ],
    ids=["stale-delete", "stale-quantity", "stale-resurrection", "newer-fails", "newer-fails-empty"],
)
def test_older_refresh_preserves_newer_success_but_survives_newer_failure(
    broker, older_rows, newer_response, expected_quantity
):
    """A slow poll must not overwrite a newer successful accessor refresh."""
    old_read_started = Event()
    release_old_read = Event()
    old_thread_name = []

    def transport(**kwargs):
        """Hold only the older request so the public accessor can finish first."""
        if current_thread().name in old_thread_name:
            old_read_started.set()
            assert release_old_read.wait(5), "test failed to release older read"
            return {"code": 0, "data": older_rows}
        return newer_response

    def old_refresh():
        """Identify the background polling thread before starting its read."""
        old_thread_name.append(current_thread().name)
        broker.sync_positions(None)

    broker.api._request.side_effect = transport
    with ThreadPoolExecutor(max_workers=1) as pool:
        older = pool.submit(old_refresh)
        try:
            assert old_read_started.wait(5), "older refresh did not start"
            strategy = object.__new__(Strategy)
            strategy._name = "test_strategy"
            strategy.broker = broker
            asset = Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE)
            if newer_response["code"] != 0:
                with pytest.raises(LumibotBrokerAPIError):
                    strategy.get_position(asset)
            else:
                strategy.get_position(asset)
            revision_after_newer = broker._filled_positions.revision
        finally:
            release_old_read.set()
        older.result(timeout=5)

    remaining = broker.get_tracked_position("test_strategy", Asset("BTCUSDT", Asset.AssetType.CRYPTO_FUTURE))
    if expected_quantity is None:
        assert remaining is None
    else:
        assert remaining.quantity == Decimal(expected_quantity)
    if newer_response["code"] == 0:
        assert broker._filled_positions.revision == revision_after_newer


@pytest.mark.parametrize(
    "response, expected_message",
    [
        (
            {"code": 10002, "msg": "IP address not whitelisted"},
            "Bitunix position snapshot request failed (code 10002: IP address not whitelisted)",
        ),
        (
            {"code": "10001", "message": "Invalid API signature"},
            "Bitunix position snapshot request failed (code 10001: Invalid API signature)",
        ),
        (
            {"code": 10001, "msg": "  \t\r\n ", "message": "API key expired"},
            "Bitunix position snapshot request failed (code 10001: API key expired)",
        ),
        (
            {"code": 10001, "msg": "Primary message", "message": "Secondary message"},
            "Bitunix position snapshot request failed (code 10001: Primary message)",
        ),
        (
            {"code": 10001, "data": []},
            "Bitunix position snapshot request failed (code 10001)",
        ),
        (
            {"msg": "Unauthorized request"},
            "Bitunix position snapshot request failed (Unauthorized request)",
        ),
        (
            {"message": "Rate limit exceeded"},
            "Bitunix position snapshot request failed (Rate limit exceeded)",
        ),
        (
            {},
            "Bitunix position snapshot request failed",
        ),
        (
            {"code": None, "msg": "   \n\t  "},
            "Bitunix position snapshot request failed",
        ),
        (
            {"code": True, "msg": {"nested": "secret"}},
            "Bitunix position snapshot request failed",
        ),
        (
            {"code": ["bad"], "message": ["also", "bad"]},
            "Bitunix position snapshot request failed",
        ),
        (
            None,
            "Bitunix position snapshot request failed",
        ),
        (
            "unexpected string response",
            "Bitunix position snapshot request failed",
        ),
        (
            ["unexpected", "list"],
            "Bitunix position snapshot request failed",
        ),
    ],
    ids=[
        "code-and-msg",
        "code-and-message-fallback",
        "blank-msg-falls-back-to-message",
        "prefers-msg-over-message",
        "code-only",
        "msg-only",
        "message-only",
        "empty-dict",
        "none-and-whitespace",
        "non-scalar-bool-and-dict",
        "non-scalar-lists",
        "none-response",
        "string-response",
        "list-response",
    ],
)
def test_failed_snapshot_error_includes_compact_code_and_message_details(broker, response, expected_message):
    broker.api._request.return_value = response
    with pytest.raises(LumibotBrokerAPIError) as caught:
        broker._pull_positions("test_strategy")
    assert str(caught.value) == expected_message


def test_failed_snapshot_error_strips_control_chars_truncates_and_never_leaks_extra_keys(broker):
    long_msg = "Auth failed:\r\n\t\x00\x1f\x7f\x85" + ("A" * 240)
    broker.api._request.return_value = {
        "code": "ERR_" + ("9" * 60),
        "msg": long_msg,
        "apiKey": "SENSITIVE_API_KEY_VALUE",
        "secret": "SENSITIVE_SECRET_VALUE",
        "token": "SENSITIVE_BEARER_TOKEN",
        "data": {"private_field": "SENSITIVE_DATA_PAYLOAD"},
    }
    with pytest.raises(LumibotBrokerAPIError) as caught:
        broker._pull_positions("test_strategy")
    error_text = str(caught.value)
    assert error_text.startswith("Bitunix position snapshot request failed (code ")
    assert error_text.endswith("...)")
    assert "\r" not in error_text
    assert "\n" not in error_text
    assert "\t" not in error_text
    assert "\x00" not in error_text
    assert "\x1f" not in error_text
    assert "\x7f" not in error_text
    assert "\x85" not in error_text
    # Ensure msg detail portion is bounded to <= 160 chars and code portion to <= 32 chars.
    inner = error_text.removeprefix("Bitunix position snapshot request failed (code ").removesuffix(")")
    code_part, msg_part = inner.split(": ", 1)
    assert len(code_part) <= 32
    assert code_part.endswith("...")
    assert len(msg_part) <= 160
    assert msg_part.endswith("...")
    assert "Auth failed:" in msg_part
    for secret in (
        "SENSITIVE_API_KEY_VALUE",
        "SENSITIVE_SECRET_VALUE",
        "SENSITIVE_BEARER_TOKEN",
        "SENSITIVE_DATA_PAYLOAD",
        "apiKey",
        "private_field",
    ):
        assert secret not in error_text


def test_polling_cycle_logs_formatted_code_and_message_detail(broker, caplog):
    broker.stream = broker._get_stream_object()
    broker._register_stream_events()
    broker.api._request.return_value = {"code": 10002, "msg": "IP address not whitelisted"}
    broker.stream._poll()
    assert "Bitunix position snapshot request failed (code 10002: IP address not whitelisted)" in caplog.text


def test_failed_snapshot_error_strips_unicode_bidi_and_format_controls_in_error_and_logs(broker, caplog):
    bidi_controls = (
        "\u202a",
        "\u202b",
        "\u202c",
        "\u202d",
        "\u202e",
        "\u2066",
        "\u2067",
        "\u2068",
        "\u2069",
        "\u200e",
        "\u200f",
        "\u200b",
        "\ufeff",
    )
    hidden_secret = "synth" + "_hidden_" + "9f8e7d6c"
    spoofed_msg = (
        "\ufeff\u202eInvalid\u200f API\u2066 key\u2069 "
        f"api\u200bKey={hidden_secret} \u202a\u202b\u202c\u202d\u2067\u2068\u200e"
    )
    spoofed_code = "\ufeff100\u202e07\u200f"
    broker.api._request.return_value = {"code": spoofed_code, "msg": spoofed_msg}

    with pytest.raises(LumibotBrokerAPIError) as caught:
        broker._pull_positions("test_strategy")
    error_text = str(caught.value)
    assert "code 10007:" in error_text
    assert "Invalid API key" in error_text
    assert "[redacted]" in error_text
    assert hidden_secret not in error_text
    for ch in bidi_controls:
        assert ch not in error_text

    # Also verify the polling loop log output never retains bidi controls or secrets.
    caplog.clear()
    broker.stream = broker._get_stream_object()
    broker._register_stream_events()
    broker.stream._poll()
    assert "Bitunix position snapshot request failed (code 10007:" in caplog.text
    assert hidden_secret not in caplog.text
    for ch in bidi_controls:
        assert ch not in caplog.text


def test_failed_snapshot_error_scrubs_inline_secrets_in_msg_message_and_polling_logs(broker, caplog):
    synth_api_key = "synth" + "_ak_" + "482910"
    synth_secret = "synth" + "_sec_" + "771299"
    synth_sig = "synth" + "_sig_" + "aa11bb22"
    synth_sign = "synth" + "_sgn_" + "cc33dd44"
    synth_bearer = "synth" + "_brr_" + "ee55ff66"
    synth_basic = "synth" + "_bsc_" + "99887766"
    synth_pass = "synth" + "_pwd_" + "55443322"
    synth_phrase = "synth" + "_phr_" + "11223344"
    synth_cookie = "synth" + "_ck_" + "66778899"
    synth_hex = "a1b2c3d4" * 4  # 32-char synthetic hex token
    synth_b64 = "Ab12Cd34Ef56Gh78Ij90Kl12Mn34=="  # 30-char synthetic base64-like token
    synth_jwt = "eyJ" + "hbGciOiJIUzI1NiJ9." + "eyJzdWIiOiIxMjM0In0." + "SflKxwRJSMeKKF2QT4fwpMeJf36"

    cases = [
        (
            {"code": 10007, "msg": f"Rejected apiKey={synth_api_key} secret={synth_secret}"},
            [synth_api_key, synth_secret],
        ),
        ({"code": 10007, "msg": f"Bad signature={synth_sig} sign: {synth_sign}"}, [synth_sig, synth_sign]),
        ({"code": 10007, "msg": f"Authorization: Bearer {synth_bearer}"}, [synth_bearer]),
        ({"code": 10007, "msg": f"Bearer {synth_bearer} expired"}, [synth_bearer]),
        ({"code": 10007, "msg": f"Authorization: Basic {synth_basic}"}, [synth_basic]),
        ({"code": 10007, "msg": f"password={synth_pass} passphrase: {synth_phrase}"}, [synth_pass, synth_phrase]),
        ({"code": 10007, "msg": f"Cookie: sid={synth_cookie}; mode=strict"}, [synth_cookie]),
        ({"code": 10007, "message": f"Invalid key {synth_hex} on request"}, [synth_hex]),
        ({"code": 10007, "message": f"Token {synth_b64} rejected"}, [synth_b64]),
        ({"code": 10007, "message": f"JWT {synth_jwt} failed"}, [synth_jwt]),
        ({"code": f"api_key={synth_api_key}", "msg": "Unauthorized"}, [synth_api_key]),
    ]

    broker.stream = broker._get_stream_object()
    broker._register_stream_events()

    for payload, forbidden_secrets in cases:
        broker.api._request.return_value = payload
        with pytest.raises(LumibotBrokerAPIError) as caught:
            broker._pull_positions("test_strategy")
        error_text = str(caught.value)
        assert "[redacted]" in error_text, (payload, error_text)
        for secret in forbidden_secrets:
            assert secret not in error_text, (secret, error_text)

        caplog.clear()
        broker.stream._poll()
        assert "[redacted]" in caplog.text, (payload, caplog.text)
        for secret in forbidden_secrets:
            assert secret not in caplog.text, (secret, caplog.text)


@pytest.mark.parametrize(
    "payload, expected",
    [
        (
            {"code": 10007, "msg": "Invalid API key"},
            "Bitunix position snapshot request failed (code 10007: Invalid API key)",
        ),
        (
            {"code": 10002, "msg": "IP not in whitelist"},
            "Bitunix position snapshot request failed (code 10002: IP not in whitelist)",
        ),
        (
            {"code": 10001, "message": "Invalid API signature"},
            "Bitunix position snapshot request failed (code 10001: Invalid API signature)",
        ),
    ],
)
def test_normal_bitunix_error_codes_and_safe_messages_remain_crisp_and_readable(broker, payload, expected):
    broker.api._request.return_value = payload
    with pytest.raises(LumibotBrokerAPIError) as caught:
        broker._pull_positions("test_strategy")
    assert str(caught.value) == expected


@pytest.mark.parametrize(
    "prefix",
    [
        "apiKey=", "api_key: ", "API key: ", "access token: ", "secret=", "Bearer ",
        "Basic ", "token=", "signature=", "API-SECRET: ", "secret key: ", "apiKey is ",
        "auth-token was ", "refreshToken = ", "client_secret: ", "passphrase is ",
        "Authorization: Bearer ", "secretKey was ", "api secret : ", "accessToken is ",
        "Basic: ", "auth token: ", "client secret was ", "refresh token: ",
    ],
)
def test_snapshot_credential_labels_are_redacted_in_formatter_and_poll(broker, caplog, prefix):
    _assert_snapshot_redaction(broker, caplog, prefix, "MockOnlyValue")


@pytest.mark.parametrize(
    "token",
    [
        "cWFHqsTBmwYXLvaJKPPzdRARzCpf",
        "xK3pqrsTuvwxYzabCdef",
        "T0hqd2Z/QUJlYys+WDQ=",
        "a1b2c3d4" * 4,
        "deadbeef" * 4,
    ],
)
def test_snapshot_bare_credentials_are_redacted_in_formatter_and_poll(broker, caplog, token):
    _assert_snapshot_redaction(broker, caplog, "", token)


@pytest.mark.parametrize(
    "raw_msg,secret",
    [
        ('Rejected apiKey=["MockOnlyValue"]', "MockOnlyValue"),
        ('Rejected api_key=["abc]SECRET2", "x"]', "SECRET2"),
        ('Rejected {\\"secret\\":\\"MockOnlyValue\\"}', "MockOnlyValue"),
        ('Rejected secret="hunter2pass\\', "hunter2pass"),
        ("Rejected password='hunter2pass\\", "hunter2pass"),
        ('Rejected password="abc\\"MockOnlyValue"', "MockOnlyValue"),
        ("Rejected secret='abc\\'MockOnlyValue'", "MockOnlyValue"),
        ('Rejected apiKey=["UnclosedSecretValue', "UnclosedSecretValue"),
    ],
)
def test_snapshot_bracketed_and_escaped_quoted_credentials_are_redacted(broker, caplog, raw_msg, secret):
    response = {"code": 10007, "msg": raw_msg}
    formatted = _format_bitunix_snapshot_error(response)
    assert secret not in formatted
    assert "[redacted]" in formatted


def test_snapshot_redaction_stays_linear_on_long_backslash_run():
    import time

    t0 = time.monotonic()
    formatted = _format_bitunix_snapshot_error({"code": 10007, "msg": "secret=" + ("\\" * 500_000)})
    assert (time.monotonic() - t0) < 2.0
    assert "[redacted]" in formatted


def _assert_snapshot_redaction(broker, caplog, prefix, token):
    response = {"code": 10007, "msg": f"Rejected {prefix}{token}"}
    broker.api._request.return_value = response
    broker.stream = broker._get_stream_object()
    broker._register_stream_events()
    broker.stream._poll()
    formatted = _format_bitunix_snapshot_error(response)
    assert "code 10007: Rejected " in formatted
    assert formatted in caplog.text
    assert token not in caplog.text
    assert "[redacted]" in formatted


@pytest.mark.parametrize(
    "message",
    [
        "InvalidParameter",
        "Insufficient balance",
        "managed_account_scope_denied",
        "InsufficientMarginBalance",
        "API key is invalid",
        "Invalid API key, IP not in whitelist",
    ],
)
def test_snapshot_keeps_readable_exchange_diagnostics(message):
    response = {"code": "10\u202e00\ud8007", "msg": f"\u2066{message}\u2069\r\n\t"}
    text = _format_bitunix_snapshot_error(response)
    assert not any(unicodedata.category(ch) in ("Cf", "Cs", "Cc") for ch in text)
    assert text == f"Bitunix position snapshot request failed (code 10007: {message})"
