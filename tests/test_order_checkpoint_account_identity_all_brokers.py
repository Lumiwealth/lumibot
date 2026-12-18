"""Regression tests for stable, non-secret order checkpoint account identities across all live brokers.

Every live broker adapter should provide a deterministic, JSON-serializable account
identity from ``_order_checkpoint_account_identity()`` so ``Strategy._restore_order_ownership()``
can automatically restore saved order checkpoints across restarts without logging
``Order checkpoint not restored automatically: no stable account identity`` and without
ever persisting raw API keys, secrets, tokens, or private keys into checkpoint JSON.
"""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.bitunix import Bitunix
from lumibot.brokers.broker import Broker
from lumibot.brokers.ccxt import Ccxt
from lumibot.brokers.interactive_brokers import InteractiveBrokers
from lumibot.brokers.interactive_brokers_rest import InteractiveBrokersREST
from lumibot.brokers.kalshi import Kalshi
from lumibot.brokers.metamask import MetaMask
from lumibot.brokers.polymarket import Polymarket
from lumibot.brokers.projectx import ProjectX
from lumibot.brokers.schwab import Schwab
from lumibot.brokers.tradier import Tradier
from lumibot.brokers.tradovate import Tradovate
from lumibot.data_sources.alpaca_data import AlpacaData
from lumibot.data_sources.bitunix_data import BitunixData
from lumibot.data_sources.polymarket_data import PolymarketData
from lumibot.entities import Asset, Order
from lumibot.strategies import Strategy
from lumibot.strategies._strategy import Vars
from lumibot.tools.bitunix_helpers import BitUnixClient
from lumibot.tools.kalshi_client import KalshiClient
from tests.broker_conformance.adapters import REGISTERED_ADAPTERS


@pytest.fixture(autouse=True)
def _block_network(monkeypatch):
    def _reject(*args, **kwargs):
        raise AssertionError("Account identity checkpoint tests must not perform network I/O")

    monkeypatch.setattr("httpx.Client.send", _reject)
    monkeypatch.setattr("requests.sessions.Session.send", _reject)


def _assert_no_raw_secrets(payload: dict | str, forbidden_values: list[str]) -> None:
    serialized = payload if isinstance(payload, str) else json.dumps(payload, sort_keys=True)
    for value in forbidden_values:
        assert value, "test setup error: forbidden secret value must be non-empty"
        assert value not in serialized, f"Raw credential material leaked into order checkpoint JSON: {value!r}"


def _make_strategy(broker: Broker, name: str = "checkpoint-strat", saved_state: str | dict | None = None) -> Strategy:
    strategy = object.__new__(Strategy)
    strategy._name = name
    strategy.vars = Vars()
    strategy.broker = broker
    strategy.logger = logging.getLogger("test.order_checkpoint_identity")
    if saved_state is not None:
        encoded = saved_state if isinstance(saved_state, str) else json.dumps(saved_state)
        strategy.vars.set("_lumibot_order_state", encoded)
    return strategy


def _seed_active_order(
    broker: Broker,
    strategy_name: str,
    asset: Asset,
    order_id: str,
    *,
    quote: Asset | None = None,
) -> Order:
    if quote is None and getattr(asset, "asset_type", None) == Asset.AssetType.CRYPTO:
        quote = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    order = Order(
        strategy_name,
        asset,
        1,
        Order.OrderSide.BUY,
        quote=quote,
        order_type=Order.OrderType.LIMIT,
        limit_price=10.0,
        identifier=order_id,
    )
    order.status = Order.OrderStatus.OPEN
    broker._new_orders.append(order)
    return order


def _roundtrip_strategy_checkpoint(
    first_broker: Broker,
    second_broker: Broker,
    asset: Asset,
    caplog: pytest.LogCaptureFixture,
    *,
    strategy_name: str = "checkpoint-strat",
    order_id: str = "ord-roundtrip-1",
    forbidden_secrets: list[str] | None = None,
) -> dict:
    _seed_active_order(first_broker, strategy_name, asset, order_id)
    first_strategy = _make_strategy(first_broker, name=strategy_name)
    first_strategy._checkpoint_order_ownership()

    raw_saved = first_strategy.vars.all().get("_lumibot_order_state")
    assert isinstance(raw_saved, str)
    if forbidden_secrets:
        _assert_no_raw_secrets(raw_saved, forbidden_secrets)

    parsed = json.loads(raw_saved)
    assert parsed["account"] is not None

    with caplog.at_level(logging.WARNING, logger="test.order_checkpoint_identity"):
        second_strategy = _make_strategy(second_broker, name=strategy_name, saved_state=raw_saved)
        second_strategy._restore_order_ownership()

    assert not any(
        "no stable account identity" in rec.getMessage().lower() for rec in caplog.records
    ), f"Unexpected missing account identity warning: {[r.getMessage() for r in caplog.records]}"
    assert not any(
        "order checkpoint not restored" in rec.getMessage().lower() for rec in caplog.records
    ), f"Unexpected restore failure warning: {[r.getMessage() for r in caplog.records]}"
    assert second_broker.get_tracked_order(order_id) is not None
    return parsed


# ---------------------------------------------------------------------------
# 1. Bitunix
# ---------------------------------------------------------------------------


def _make_bitunix(monkeypatch, api_key: str, signing_value: str, **extra_config) -> Bitunix:
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    cfg = {"API_KEY": api_key, "API_SECRET": signing_value, "TRADING_MODE": "FUTURES", **extra_config}
    client = BitUnixClient(api_key=api_key, secret_key=signing_value)
    monkeypatch.setattr("lumibot.brokers.bitunix._get_bitunix_client_class", lambda: (lambda **_: client))
    monkeypatch.setattr("lumibot.data_sources.bitunix_data._get_bitunix_client_class", lambda: (lambda *_a, **_k: client))
    ds = BitunixData(cfg)
    return Bitunix(cfg, connect_stream=False, data_source=ds)


def test_bitunix_stable_identity_roundtrip_isolation_and_no_secret_leak(monkeypatch, caplog):
    key_a = "bitunix-pub-identifier-alpha-918273"
    sign_a = "bitunix-signing-material-alpha-645342"
    key_b = "bitunix-pub-identifier-beta-554433"
    sign_b = "bitunix-signing-material-beta-221100"

    b1 = _make_bitunix(monkeypatch, key_a, sign_a)
    b2 = _make_bitunix(monkeypatch, key_a, sign_a)
    b_other = _make_bitunix(monkeypatch, key_b, sign_b)

    ident1 = b1._order_checkpoint_account_identity()
    assert isinstance(ident1, dict)
    assert ident1 == b2._order_checkpoint_account_identity()
    assert ident1 != b_other._order_checkpoint_account_identity()
    assert ident1["trading_mode"] == "FUTURES"
    assert isinstance(ident1["key_fingerprint"], str) and len(ident1["key_fingerprint"]) == 32

    asset = Asset("BTCUSDT", asset_type=Asset.AssetType.CRYPTO_FUTURE)
    state = _roundtrip_strategy_checkpoint(
        b1, b2, asset, caplog, order_id="bitunix-ord-1", forbidden_secrets=[key_a, sign_a]
    )

    with pytest.raises(ValueError, match="different account"):
        b_other.restore_order_state(state, "checkpoint-strat")

    # Different endpoint URL must not share checkpoint identity even for the same key.
    b_alt_url = _make_bitunix(monkeypatch, key_a, sign_a)
    b_alt_url.api.BASE_URL = "https://testnet-fapi.bitunix.test"
    with pytest.raises(ValueError, match="different account"):
        b_alt_url.restore_order_state(state, "checkpoint-strat")


def test_bitunix_prefers_explicit_account_id_when_configured(monkeypatch):
    key = "bitunix-pub-identifier-explicit-778899"
    sign = "bitunix-signing-material-explicit-112233"
    b = _make_bitunix(monkeypatch, key, sign, ACCOUNT_ID="BU-ACCT-42")
    ident = b._order_checkpoint_account_identity()
    assert ident == {
        "account_id": "BU-ACCT-42",
        "trading_mode": "FUTURES",
        "base_url": "https://fapi.bitunix.com",
    }
    _assert_no_raw_secrets(ident, [key, sign])


# ---------------------------------------------------------------------------
# 2. Tradier
# ---------------------------------------------------------------------------


def _make_tradier(monkeypatch, account_number: str, token: str, paper: bool | str) -> Tradier:
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    fake_tradier_client = MagicMock()
    monkeypatch.setattr("lumibot.brokers.tradier._get_tradier_class", lambda: (lambda *a, **k: fake_tradier_client))
    fake_ds = MagicMock()
    fake_ds.tradier = fake_tradier_client
    return Tradier(
        config={"ACCOUNT_NUMBER": account_number, "ACCESS_TOKEN": token, "PAPER": paper},
        data_source=fake_ds,
        connect_stream=False,
    )


def test_tradier_stable_identity_roundtrip_and_paper_live_isolation(monkeypatch, caplog):
    token = "tradier-bearer-token-9988776655"
    t1 = _make_tradier(monkeypatch, "VA00001234", token, True)
    t2 = _make_tradier(monkeypatch, "VA00001234", "tradier-refreshed-token-112233", True)
    t_live = _make_tradier(monkeypatch, "VA00001234", token, False)
    t_live_str = _make_tradier(monkeypatch, "VA00001234", token, "false")
    t_other = _make_tradier(monkeypatch, "VA00009999", token, True)

    assert t1._order_checkpoint_account_identity() == {"account_number": "VA00001234", "environment": "paper"}
    assert t2._order_checkpoint_account_identity() == t1._order_checkpoint_account_identity()
    assert t_live._order_checkpoint_account_identity() == {"account_number": "VA00001234", "environment": "live"}
    assert t_live_str._order_checkpoint_account_identity() == {"account_number": "VA00001234", "environment": "live"}

    state = _roundtrip_strategy_checkpoint(
        t1,
        t2,
        Asset("SPY", asset_type=Asset.AssetType.STOCK),
        caplog,
        order_id="tradier-ord-1",
        forbidden_secrets=[token],
    )
    with pytest.raises(ValueError, match="different account"):
        t_live.restore_order_state(state, "checkpoint-strat")
    with pytest.raises(ValueError, match="different account"):
        t_other.restore_order_state(state, "checkpoint-strat")


# ---------------------------------------------------------------------------
# 3. Kalshi
# ---------------------------------------------------------------------------


def _make_kalshi(
    monkeypatch,
    *,
    api_key_id: str | None,
    is_demo: bool = True,
    base_url: str | None = None,
    subaccount=None,
    exchange_index=None,
) -> Kalshi:
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    client = SimpleNamespace(
        api_key_id=api_key_id,
        is_demo=is_demo,
        base_url=base_url or (KalshiClient.DEMO_URL if is_demo else KalshiClient.PRODUCTION_URL),
        close=lambda: None,
    )
    cfg = {}
    if subaccount is not None:
        cfg["SUBACCOUNT"] = subaccount
    if exchange_index is not None:
        cfg["EXCHANGE_INDEX"] = exchange_index
    return Kalshi(config=cfg, client=client, connect_stream=False)


def test_kalshi_stable_identity_subaccount_zero_isolation_and_no_secret_leak(monkeypatch, caplog):
    key_a = "kalshi-key-uuid-1111-2222-3333"
    key_b = "kalshi-key-uuid-4444-5555-6666"

    k1 = _make_kalshi(monkeypatch, api_key_id=key_a, is_demo=True, subaccount=0, exchange_index=0)
    k2 = _make_kalshi(monkeypatch, api_key_id=key_a, is_demo=True, subaccount=0, exchange_index=0)
    k_sub1 = _make_kalshi(monkeypatch, api_key_id=key_a, is_demo=True, subaccount=1, exchange_index=0)
    k_nosub = _make_kalshi(monkeypatch, api_key_id=key_a, is_demo=True)
    k_live = _make_kalshi(monkeypatch, api_key_id=key_a, is_demo=False, subaccount=0, exchange_index=0)
    k_other = _make_kalshi(monkeypatch, api_key_id=key_b, is_demo=True, subaccount=0, exchange_index=0)
    k_unauth = _make_kalshi(monkeypatch, api_key_id=None, is_demo=True)

    ident = k1._order_checkpoint_account_identity()
    assert isinstance(ident, dict)
    assert ident["environment"] == "demo"
    assert ident["subaccount"] == "0"
    assert ident["exchange_index"] == "0"
    assert isinstance(ident["key_fingerprint"], str) and len(ident["key_fingerprint"]) == 32
    assert k_unauth._order_checkpoint_account_identity() is None

    asset = Asset("KXTEST-26DEC-T50", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    state = _roundtrip_strategy_checkpoint(
        k1, k2, asset, caplog, order_id="kalshi-ord-1", forbidden_secrets=[key_a]
    )
    for incompatible in (k_sub1, k_nosub, k_live, k_other):
        with pytest.raises(ValueError, match="different account"):
            incompatible.restore_order_state(state, "checkpoint-strat")

    # Verify restored Kalshi orders without _raw preserve saved _kalshi fill checkpoints.
    k_pf1 = _make_kalshi(monkeypatch, api_key_id=key_a, is_demo=True, subaccount=0, exchange_index=0)
    k_pf2 = _make_kalshi(monkeypatch, api_key_id=key_a, is_demo=True, subaccount=0, exchange_index=0)
    pf_order = Order(
        "checkpoint-strat",
        asset,
        5,
        Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=0.45,
        identifier="kalshi-pf-1",
        custom_params={"_kalshi": {"client_order_id": "cid-pf-1", "fill_count": "2", "fill_notional": "0.90"}},
    )
    pf_order.status = Order.OrderStatus.PARTIALLY_FILLED
    k_pf1._partially_filled_orders.append(pf_order)
    pf_state = json.loads(json.dumps(k_pf1.export_order_state("checkpoint-strat")))
    k_pf2.restore_order_state(pf_state, "checkpoint-strat")
    restored = k_pf2.get_tracked_order("kalshi-pf-1")
    assert restored is not None
    assert restored.status == Order.OrderStatus.PARTIALLY_FILLED
    assert restored.custom_params["_kalshi"] == {
        "client_order_id": "cid-pf-1",
        "fill_count": "2",
        "fill_notional": "0.90",
    }


# ---------------------------------------------------------------------------
# 4. CCXT
# ---------------------------------------------------------------------------


def _make_ccxt(monkeypatch, config: dict) -> Ccxt:
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    return Ccxt(config, connect_stream=False, start_orders_thread=False)


def test_ccxt_stable_identity_roundtrip_modes_and_no_secret_leak(monkeypatch, caplog):
    api_key_a = "ccxt-pub-key-alpha-909090"
    sign_a = "ccxt-signing-alpha-808080"
    passphrase_a = "ccxt-passphrase-alpha-707070"
    api_key_b = "ccxt-pub-key-beta-606060"

    c1 = _make_ccxt(
        monkeypatch,
        {
            "exchange_id": "okx",
            "apiKey": api_key_a,
            "secret": sign_a,
            "password": passphrase_a,
            "sandbox": True,
            "subaccount": "desk-a",
        },
    )
    c2 = _make_ccxt(
        monkeypatch,
        {
            "exchange_id": "okx",
            "apiKey": api_key_a,
            "secret": sign_a,
            "password": passphrase_a,
            "sandbox": True,
            "subaccount": "desk-a",
        },
    )
    c_live = _make_ccxt(
        monkeypatch,
        {
            "exchange_id": "okx",
            "apiKey": api_key_a,
            "secret": sign_a,
            "password": passphrase_a,
            "sandbox": False,
            "subaccount": "desk-a",
        },
    )
    c_other_sub = _make_ccxt(
        monkeypatch,
        {
            "exchange_id": "okx",
            "apiKey": api_key_a,
            "secret": sign_a,
            "password": passphrase_a,
            "sandbox": True,
            "subaccount": "desk-b",
        },
    )
    c_other_key = _make_ccxt(
        monkeypatch,
        {
            "exchange_id": "okx",
            "apiKey": api_key_b,
            "secret": sign_a,
            "password": passphrase_a,
            "sandbox": True,
            "subaccount": "desk-a",
        },
    )
    c_other_exchange = _make_ccxt(
        monkeypatch,
        {
            "exchange_id": "bybit",
            "apiKey": api_key_a,
            "secret": sign_a,
            "sandbox": True,
            "subaccount": "desk-a",
        },
    )
    c_public = _make_ccxt(monkeypatch, {"exchange_id": "kraken", "sandbox": False})
    c_wallet = _make_ccxt(
        monkeypatch,
        {"exchange_id": "hyperliquid", "walletAddress": "0xAbCdEf0123456789", "sandbox": False},
    )
    c_explicit = _make_ccxt(
        monkeypatch,
        {
            "exchange_id": "kraken",
            "apiKey": api_key_a,
            "secret": sign_a,
            "account_id": "KRK-ACCT-1",
            "sandbox": False,
        },
    )

    ident = c1._order_checkpoint_account_identity()
    assert ident["exchange_id"] == "okx"
    assert ident["environment"] == "sandbox"
    assert ident["subaccount"] == "desk-a"
    assert isinstance(ident["key_fingerprint"], str) and len(ident["key_fingerprint"]) == 32
    assert c_public._order_checkpoint_account_identity() is None
    assert c_wallet._order_checkpoint_account_identity() == {
        "exchange_id": "hyperliquid",
        "environment": "live",
        "wallet_address": "0xabcdef0123456789",
    }
    assert c_explicit._order_checkpoint_account_identity() == {
        "exchange_id": "kraken",
        "environment": "live",
        "account_id": "KRK-ACCT-1",
    }

    state = _roundtrip_strategy_checkpoint(
        c1,
        c2,
        Asset("BTC", asset_type=Asset.AssetType.CRYPTO),
        caplog,
        order_id="ccxt-ord-1",
        forbidden_secrets=[api_key_a, sign_a, passphrase_a],
    )
    for incompatible in (c_live, c_other_sub, c_other_key, c_other_exchange):
        with pytest.raises(ValueError, match="different account"):
            incompatible.restore_order_state(state, "checkpoint-strat")


# ---------------------------------------------------------------------------
# 5. Alpaca (dict + object responses, no secret leak)
# ---------------------------------------------------------------------------


def test_alpaca_dict_and_object_account_identity_with_no_secret_leak(caplog):
    from alpaca.data.historical import (
        CryptoHistoricalDataClient,
        OptionHistoricalDataClient,
        StockHistoricalDataClient,
    )
    from alpaca.trading.client import TradingClient

    def _make_alpaca(account_payload, *, paper: bool = True, oauth_token: str | None = None):
        trading = MagicMock(spec=TradingClient)
        trading.get_account.return_value = account_payload
        cfg = {"PAPER": paper}
        if oauth_token:
            cfg["OAUTH_TOKEN"] = oauth_token
        else:
            cfg["API_KEY"] = "alpaca-pub-key-12345"
            cfg["API_SECRET"] = "alpaca-signing-67890"
        data = AlpacaData(
            cfg,
            stock_client=MagicMock(spec=StockHistoricalDataClient),
            crypto_client=MagicMock(spec=CryptoHistoricalDataClient),
            option_client=MagicMock(spec=OptionHistoricalDataClient),
        )
        return Alpaca(cfg, trading_client=trading, data_source=data, connect_stream=False, start_orders_thread=False)

    acct_dict = {"id": "alpaca-acct-uuid-1", "account_number": "PA0001"}
    acct_obj = SimpleNamespace(id="alpaca-acct-uuid-1", account_number="PA0001")
    a1 = _make_alpaca(acct_dict, paper=True, oauth_token="alpaca-oauth-bearer-xyz")
    a2 = _make_alpaca(acct_obj, paper=True)
    a_live = _make_alpaca(acct_obj, paper=False)

    assert a1._order_checkpoint_account_identity() == {"account_id": "alpaca-acct-uuid-1", "environment": "paper"}
    assert a1._order_checkpoint_account_identity() == a2._order_checkpoint_account_identity()

    state = _roundtrip_strategy_checkpoint(
        a1,
        a2,
        Asset("AAPL", asset_type=Asset.AssetType.STOCK),
        caplog,
        order_id="alpaca-ord-1",
        forbidden_secrets=["alpaca-oauth-bearer-xyz", "alpaca-pub-key-12345", "alpaca-signing-67890"],
    )
    with pytest.raises(ValueError, match="different account"):
        a_live.restore_order_state(state, "checkpoint-strat")


# ---------------------------------------------------------------------------
# 6. ProjectX
# ---------------------------------------------------------------------------


def test_projectx_stable_identity_lazy_lookup_caching_and_no_secret_leak(monkeypatch, caplog):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)

    def _make_px(firm: str, account_id, *, pre_set: bool = False):
        client = MagicMock()
        client.get_preferred_account_id.return_value = account_id
        ds = MagicMock()
        monkeypatch.setattr("lumibot.brokers.projectx.ProjectXClient", lambda cfg: client)
        broker = ProjectX(
            config={
                "firm": firm,
                "api_key": "px-pub-key-112233",
                "username": "px-user-alpha",
                "base_url": "https://api.demo.projectx.test",
                "preferred_account_name": "PRACTICE-1",
            },
            data_source=ds,
            connect_stream=False,
        )
        if pre_set:
            broker.account_id = account_id
        return broker, client

    p1, c1 = _make_px("topstepx", 900123, pre_set=False)
    p2, c2 = _make_px("topstepx", 900123, pre_set=True)
    p_other_firm, _ = _make_px("demo", 900123, pre_set=True)
    p_other_acct, _ = _make_px("topstepx", 900999, pre_set=True)

    assert p1._order_checkpoint_account_identity() == {"firm": "topstepx", "account_id": "900123"}
    assert p1._order_checkpoint_account_identity() == {"firm": "topstepx", "account_id": "900123"}
    c1.get_preferred_account_id.assert_called_once_with()
    assert c2.get_preferred_account_id.call_count == 0

    state = _roundtrip_strategy_checkpoint(
        p1,
        p2,
        Asset("MES", asset_type=Asset.AssetType.FUTURE),
        caplog,
        order_id="px-ord-1",
        forbidden_secrets=["px-pub-key-112233", "px-user-alpha"],
    )
    with pytest.raises(ValueError, match="different broker"):
        p_other_firm.restore_order_state(state, "checkpoint-strat")
    with pytest.raises(ValueError, match="different account"):
        p_other_acct.restore_order_state(state, "checkpoint-strat")

    # Transient lookup failure returns None and retries later.
    p_fail, c_fail = _make_px("topstepx", None, pre_set=False)
    c_fail.get_preferred_account_id.side_effect = RuntimeError("gateway offline")
    assert p_fail._order_checkpoint_account_identity() is None
    c_fail.get_preferred_account_id.side_effect = None
    c_fail.get_preferred_account_id.return_value = 900123
    assert p_fail._order_checkpoint_account_identity() == {"firm": "topstepx", "account_id": "900123"}


# ---------------------------------------------------------------------------
# 7. Tradovate
# ---------------------------------------------------------------------------


def test_tradovate_stable_identity_and_demo_live_isolation(monkeypatch, caplog):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)

    def _make_tv(account_id: int | None, *, is_paper: bool = True, fail_connect: bool = False):
        cfg = {
            "USERNAME": "tv-user-alpha",
            "DEDICATED_PASSWORD": "tv-pass-value-9988",
            "CID": "101",
            "SECRET": "tv-client-sign-7766",
            "IS_PAPER": is_paper,
            "CONNECT_ON_INIT": False,
        }
        broker = Tradovate(config=cfg, data_source=MagicMock(), connect_stream=False)

        def _fake_connect():
            if fail_connect:
                raise RuntimeError("auth temporarily unavailable")
            broker.account_id = account_id
            broker.account_spec = f"SPEC-{account_id}"
            broker.trading_token = "tv-live-bearer-5544"
            broker._tradovate_connected = True

        broker._ensure_connected = _fake_connect
        if account_id is not None and not fail_connect:
            broker.account_id = account_id
        return broker

    tv1 = _make_tv(12345, is_paper=True)
    tv2 = _make_tv(12345, is_paper=True)
    tv2.account_id = None  # force lazy _ensure_connected() path
    tv_live = _make_tv(12345, is_paper=False)
    tv_other = _make_tv(67890, is_paper=True)
    tv_fail = _make_tv(None, is_paper=True, fail_connect=True)

    assert tv1._order_checkpoint_account_identity() == {"account_id": "12345", "environment": "paper"}
    assert tv2._order_checkpoint_account_identity() == {"account_id": "12345", "environment": "paper"}
    assert tv_live._order_checkpoint_account_identity() == {"account_id": "12345", "environment": "live"}
    assert tv_fail._order_checkpoint_account_identity() is None

    state = _roundtrip_strategy_checkpoint(
        tv1,
        tv2,
        Asset("MESZ6", asset_type=Asset.AssetType.FUTURE),
        caplog,
        order_id="tv-ord-1",
        forbidden_secrets=["tv-pass-value-9988", "tv-client-sign-7766", "tv-live-bearer-5544"],
    )
    for incompatible in (tv_live, tv_other):
        with pytest.raises(ValueError, match="different account"):
            incompatible.restore_order_state(state, "checkpoint-strat")


# ---------------------------------------------------------------------------
# 8. InteractiveBrokersREST & InteractiveBrokers (TWS)
# ---------------------------------------------------------------------------


def test_interactive_brokers_rest_stable_identity_and_isolation(monkeypatch, caplog):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)

    def _make_ibkr_rest(account_id: str | None, *, fetch_returns: str | None = None):
        ds = SimpleNamespace(account_id=account_id)

        def _fetch():
            if fetch_returns is None:
                raise RuntimeError("portal unavailable")
            ds.account_id = fetch_returns

        ds.fetch_account_id = _fetch
        return InteractiveBrokersREST(config={}, data_source=ds, connect_stream=False)

    ib1 = _make_ibkr_rest("DU4299039")
    ib2 = _make_ibkr_rest(None, fetch_returns="DU4299039")
    ib_other = _make_ibkr_rest("U9999999")
    ib_fail = _make_ibkr_rest(None, fetch_returns=None)

    assert ib1._order_checkpoint_account_identity() == {"account_id": "DU4299039"}
    assert ib2._order_checkpoint_account_identity() == {"account_id": "DU4299039"}
    assert ib_fail._order_checkpoint_account_identity() is None

    state = _roundtrip_strategy_checkpoint(
        ib1, ib2, Asset("SPY", asset_type=Asset.AssetType.STOCK), caplog, order_id="ibrest-ord-1"
    )
    with pytest.raises(ValueError, match="different account"):
        ib_other.restore_order_state(state, "checkpoint-strat")


def test_interactive_brokers_tws_stable_identity(monkeypatch):
    b_sub = object.__new__(InteractiveBrokers)
    b_sub.subaccount = "DU111222"
    b_sub.socket_port = 7497
    assert b_sub._order_checkpoint_account_identity() == {"account_id": "DU111222", "socket_port": 7497}

    b_single = object.__new__(InteractiveBrokers)
    b_single.subaccount = None
    b_single.socket_port = 7496
    b_single.ib = SimpleNamespace(accounts=[{"Account": "U777888"}, {"Account": "U777888"}])
    assert b_single._order_checkpoint_account_identity() == {"account_id": "U777888", "socket_port": 7496}

    b_multi = object.__new__(InteractiveBrokers)
    b_multi.subaccount = None
    b_multi.socket_port = 7496
    b_multi.ib = SimpleNamespace(accounts=[{"Account": "U1"}, {"Account": "U2"}])
    assert b_multi._order_checkpoint_account_identity() is None


# ---------------------------------------------------------------------------
# 9. MetaMask
# ---------------------------------------------------------------------------


def test_metamask_stable_identity_and_no_secret_leak(monkeypatch, caplog):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)

    def _make_mm(cfg: dict):
        return MetaMask(config=cfg, data_source=MagicMock(), connect_stream=False)

    token = "mm-access-token-secret-424242"
    m1 = _make_mm(
        {
            "NETWORK": "testnet",
            "MODE": "perp",
            "WALLET_ADDRESS": "0xAbCdEf0123456789000000000000000000000001",
            "AGENT_ID": "agent-1",
            "ACCESS_TOKEN": token,
        }
    )
    m2 = _make_mm(
        {
            "NETWORK": "testnet",
            "MODE": "perp",
            "WALLET_ADDRESS": "0xabcdef0123456789000000000000000000000001",
            "AGENT_ID": "agent-1",
        }
    )
    m_main = _make_mm(
        {
            "NETWORK": "mainnet",
            "MODE": "perp",
            "WALLET_ADDRESS": "0xabcdef0123456789000000000000000000000001",
            "AGENT_ID": "agent-1",
        }
    )
    m_readonly = _make_mm({"NETWORK": "testnet", "MODE": "perp"})

    assert m1._order_checkpoint_account_identity() == {
        "wallet_address": "0xabcdef0123456789000000000000000000000001",
        "network": "testnet",
        "mode": "perp",
        "agent_id": "agent-1",
    }
    assert m_readonly._order_checkpoint_account_identity() is None

    state = _roundtrip_strategy_checkpoint(
        m1,
        m2,
        Asset("ETH", asset_type=Asset.AssetType.CRYPTO_FUTURE),
        caplog,
        order_id="mm-ord-1",
        forbidden_secrets=[token],
    )
    with pytest.raises(ValueError, match="different account"):
        m_main.restore_order_state(state, "checkpoint-strat")


# ---------------------------------------------------------------------------
# 10. Polymarket
# ---------------------------------------------------------------------------


def test_polymarket_stable_identity_wallet_and_key_fallback_no_secret_leak(monkeypatch, caplog):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)

    def _make_pm(cfg: dict):
        ds = PolymarketData(client=MagicMock())
        return Polymarket(
            cfg,
            data_source=ds,
            secure_client=MagicMock(),
            data_api_client=MagicMock(),
            connect_stream=False,
            use_websocket=False,
        )

    priv_key = "0x" + "ab" * 32
    clob_key = "pm-clob-api-key-999111"
    clob_sign = "pm-clob-signing-888222"
    clob_pass = "pm-clob-passphrase-777333"

    pm1 = _make_pm(
        {
            "WALLET_ADDRESS": "0xDeAdBeEf00000000000000000000000000000001",
            "PRIVATE_KEY": priv_key,
            "CLOB_API_KEY": clob_key,
            "CLOB_API_SECRET": clob_sign,
            "CLOB_API_PASSPHRASE": clob_pass,
        }
    )
    pm2 = _make_pm({"WALLET_ADDRESS": "0xdeadbeef00000000000000000000000000000001"})
    pm_other = _make_pm({"WALLET_ADDRESS": "0xdeadbeef00000000000000000000000000000002"})
    pm_key_only = _make_pm(
        {
            "CLOB_API_KEY": clob_key,
            "CLOB_API_SECRET": clob_sign,
            "CLOB_API_PASSPHRASE": clob_pass,
        }
    )
    pm_empty = _make_pm({})

    assert pm1._order_checkpoint_account_identity() == {
        "wallet_address": "0xdeadbeef00000000000000000000000000000001",
        "chain_id": "137",
        "clob_url": PolymarketData.CLOB_URL.rstrip("/"),
    }
    key_ident = pm_key_only._order_checkpoint_account_identity()
    assert isinstance(key_ident, dict)
    assert isinstance(key_ident["key_fingerprint"], str) and len(key_ident["key_fingerprint"]) == 32
    _assert_no_raw_secrets(key_ident, [clob_key, clob_sign, clob_pass])
    assert pm_empty._order_checkpoint_account_identity() is None

    state = _roundtrip_strategy_checkpoint(
        pm1,
        pm2,
        Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT),
        caplog,
        order_id="pm-ord-1",
        forbidden_secrets=[priv_key, clob_key, clob_sign, clob_pass],
    )
    with pytest.raises(ValueError, match="different account"):
        pm_other.restore_order_state(state, "checkpoint-strat")


# ---------------------------------------------------------------------------
# 11. Schwab (sanity verification of existing contract + no secret leak)
# ---------------------------------------------------------------------------


def test_schwab_stable_identity_account_number_and_hash_value():
    s_num = object.__new__(Schwab)
    s_num.account_number = "12345678"
    s_num.hash_value = "hash-value-alpha"
    assert s_num._order_checkpoint_account_identity() == "12345678"

    s_hash = object.__new__(Schwab)
    s_hash.account_number = None
    s_hash.hash_value = "hash-value-beta"
    assert s_hash._order_checkpoint_account_identity() == "hash-value-beta"


# ---------------------------------------------------------------------------
# 12. All 16 registered conformance broker adapters
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("adapter", REGISTERED_ADAPTERS, ids=lambda a: a.name)
def test_every_conformance_broker_provides_stable_json_checkpoint_identity(adapter, monkeypatch):
    ctx = adapter.create_context(monkeypatch)
    try:
        identity = ctx.broker._order_checkpoint_account_identity()
        assert identity is not None, f"{adapter.name} returned None from _order_checkpoint_account_identity()"
        # Must be JSON-serializable and deterministic across calls.
        encoded = json.dumps(identity, sort_keys=True)
        assert json.loads(encoded) == identity
        assert ctx.broker._order_checkpoint_account_identity() == identity

        # Exporting a non-empty active order and restoring on a fresh broker instance must succeed.
        oid = f"conformance-restart-{adapter.name}"
        _seed_active_order(
            ctx.broker,
            ctx.strategy_name,
            adapter.primary_asset(),
            oid,
            quote=getattr(adapter, "quote_asset", None),
        )
        state = ctx.broker.export_order_state(ctx.strategy_name)
        assert state["account"] == identity
        assert len(state["orders"]) == 1
        encoded_state = json.dumps(state)

        fresh_ctx = adapter.create_context(monkeypatch)
        try:
            fresh_ctx.broker.restore_order_state(json.loads(encoded_state), fresh_ctx.strategy_name)
            assert fresh_ctx.broker.get_tracked_order(oid) is not None
        finally:
            adapter.cleanup(fresh_ctx)
    finally:
        adapter.cleanup(ctx)
