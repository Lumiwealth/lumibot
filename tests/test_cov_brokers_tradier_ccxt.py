from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import ccxt
import duckdb
import pandas as pd
import pytest
import requests

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError, ORDER_NATIVE, ORDER_UNSUPPORTED


@pytest.fixture(autouse=True)
def _disable_broker_orders_thread(monkeypatch):
    """Prevent Broker.__init__ from spawning lingering threads or using inherited Tradier OAuth env."""
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
    for env_key in (
        "TRADIER_TOKEN",
        "TRADIER_TOKEN_PATH",
        "TRADIER_ACCESS_TOKEN",
        "TRADIER_ACCOUNT_NUMBER",
        "TRADIER_REFRESH_TOKEN",
        "TRADIER_CLIENT_ID",
        "TRADIER_CLIENT_SECRET",
        "BOTSPOT_FORCE_BROKER_TOKEN_REFRESH",
        "LUMIBOT_OAUTH_REFRESH_MODE",
    ):
        monkeypatch.delenv(env_key, raising=False)
from lumibot.brokers.ccxt import Ccxt, _slim_ccxt_order_row, colored as ccxt_colored
from lumibot.brokers.tradier import (
    Tradier,
    TradierTokenPersistenceError,
    TradierTransientBrokerReadError,
    _botspot_force_broker_token_refresh,
    _create_options_symbol,
    _tradier_option_asset,
    colored as tradier_colored,
)
from lumibot.data_sources.ccxt_data import CcxtData
from lumibot.entities import Asset, Order, Position
from lumibot.tools import ccxt_data_store, ccxt_exchange_catalog, ccxt_partner_ids, ccxt_phemex


# =============================================================================
# 1. lumibot/tools/ccxt_phemex.py
# =============================================================================


class TestCcxtPhemex:
    def test_normalize_market_and_markets(self):
        phemex_api = SimpleNamespace(
            id="phemex",
            markets={
                "BTC/USDC:USDC": {
                    "base": "BTC",
                    "contractSize": None,
                    "info": {"type": "PerpetualV2", "contractUnderlyingAssets": "BTC"},
                },
                "ETH/USDT:USDT": {
                    "base": "ETH",
                    "contractSize": 0.01,
                    "info": {"type": "PerpetualV2", "contractUnderlyingAssets": "ETH"},
                },
                "SOL/USDC:USDC": {
                    "base": "SOL",
                    "contractSize": None,
                    "info": {"type": "PerpetualV2", "contractUnderlyingAssets": "OTHER"},
                },
                "XRP/USD:XRP": {
                    "base": "XRP",
                    "contractSize": None,
                    "info": None,
                },
            },
        )
        ccxt_phemex.normalize_markets(phemex_api)
        assert phemex_api.markets["BTC/USDC:USDC"]["contractSize"] == 1.0
        assert phemex_api.markets["ETH/USDT:USDT"]["contractSize"] == 0.01
        assert phemex_api.markets["SOL/USDC:USDC"]["contractSize"] is None
        assert phemex_api.markets["XRP/USD:XRP"]["contractSize"] is None

        other_api = SimpleNamespace(
            id="binance",
            markets={
                "BTC/USDC:USDC": {
                    "base": "BTC",
                    "contractSize": None,
                    "info": {"type": "PerpetualV2", "contractUnderlyingAssets": "BTC"},
                }
            },
        )
        ccxt_phemex.normalize_markets(other_api)
        assert other_api.markets["BTC/USDC:USDC"]["contractSize"] is None

    def test_funding_interval_seconds(self):
        assert ccxt_phemex.funding_interval_seconds({}) is None
        assert ccxt_phemex.funding_interval_seconds({"info": {"fundingInterval": 0}}) is None
        assert ccxt_phemex.funding_interval_seconds({"info": {"fundingInterval": -4}}) is None
        assert ccxt_phemex.funding_interval_seconds(
            {"info": {"type": "Perpetual", "fundingInterval": 8}}
        ) == 8 * 3600
        assert ccxt_phemex.funding_interval_seconds(
            {"info": {"type": "Perpetual", "fundingInterval": 28800}}
        ) == 28800.0
        assert ccxt_phemex.funding_interval_seconds(
            {"info": {"type": "PerpetualV2", "fundingInterval": 8}}
        ) == 8.0
        assert ccxt_phemex.funding_interval_seconds(
            {"info": {"type": "PerpetualV2", "fundingInterval": 28800}}
        ) == 28800.0

    def test_fetch_ohlcv_and_mark_ohlcv(self):
        non_phemex = MagicMock()
        non_phemex.id = "binance"
        non_phemex.has = {"fetchMarkOHLCV": True}
        non_phemex.fetch_ohlcv.return_value = [[1000, 1, 2, 0.5, 1.5, 10]]
        non_phemex.fetch_mark_ohlcv.return_value = [[1000, 1, 1, 1, 1, 0]]

        assert ccxt_phemex.fetch_ohlcv(non_phemex, "BTC/USDT", "1m", since=1000, limit=5) == [
            [1000, 1, 2, 0.5, 1.5, 10]
        ]
        assert ccxt_phemex.fetch_mark_ohlcv(non_phemex, "BTC/USDT", "1m", since=1000, limit=5) == [
            [1000, 1, 1, 1, 1, 0]
        ]

        non_phemex.has = {"fetchMarkOHLCV": False}
        assert ccxt_phemex.fetch_mark_ohlcv(non_phemex, "BTC/USDT") is None

        phemex = MagicMock()
        phemex.id = "phemex"
        phemex.timeframes = {"1m": 60}
        phemex.seconds.return_value = 200000
        phemex.parse_timeframe.return_value = 60
        phemex.fetch_ohlcv.return_value = [["no-since"]]
        phemex.market.return_value = {
            "id": "BTCUSDT",
            "base": "BTC",
            "contractSize": None,
            "info": {"type": "PerpetualV2", "contractUnderlyingAssets": "BTC", "markSymbol": ".MBTC"},
        }
        phemex.publicGetMdV2KlineList.return_value = {"data": {"rows": [[1, 2, 3, 4, 5, 6]]}}
        phemex.parse_ohlcvs.return_value = [[1000, 10, 11, 9, 10.5, 100]]

        # since=None delegates to api.fetch_ohlcv
        assert ccxt_phemex.fetch_ohlcv(phemex, "BTC/USDT:USDT", "1m", since=None) == [["no-since"]]

        # with explicit until
        out = ccxt_phemex.fetch_ohlcv(
            phemex, "BTC/USDT:USDT", "1m", since=100000 * 1000, limit=10, params={"until": 100600 * 1000}
        )
        assert out == [[1000, 10, 11, 9, 10.5, 100]]
        req = phemex.publicGetMdV2KlineList.call_args[0][0]
        assert req["symbol"] == "BTCUSDT"
        assert req["from"] == 100000
        assert req["to"] == 100600

        # without until, capped by api.seconds()
        ccxt_phemex.fetch_ohlcv(phemex, "BTC/USDT:USDT", "1m", since=199900 * 1000, limit=100)
        req2 = phemex.publicGetMdV2KlineList.call_args[0][0]
        assert req2["to"] == 200000

        # fetch_mark_ohlcv with markSymbol
        out_mark = ccxt_phemex.fetch_mark_ohlcv(phemex, "BTC/USDT:USDT", "1m", since=100000 * 1000, limit=5)
        assert out_mark == [[1000, 10, 11, 9, 10.5, 100]]
        assert phemex.publicGetMdV2KlineList.call_args[0][0]["symbol"] == ".MBTC"

        # fetch_mark_ohlcv without markSymbol
        phemex.market.return_value = {"id": "BTCUSDT", "base": "BTC", "info": {}}
        assert ccxt_phemex.fetch_mark_ohlcv(phemex, "BTC/USDT:USDT", "1m", since=100000 * 1000) is None


# =============================================================================
# 2. lumibot/tools/ccxt_partner_ids.py
# =============================================================================


class FakeSignExchange:
    def __init__(self, exchange_id: str, options=None, headers=None, async_methods=False):
        self.id = exchange_id
        self.options = options
        self.headers = headers
        self.sign_calls = []
        if async_methods:
            async def _approve(*args, **kwargs):
                return "real_async_approve"

            async def _set_ref(*args, **kwargs):
                return "real_async_ref"

            self.handle_builder_fee_approval = _approve
            self.set_ref = _set_ref
        else:
            self.handle_builder_fee_approval = lambda *a, **kw: "real_approve"
            self.set_ref = lambda *a, **kw: "real_ref"

    def sign(self, path, api="public", method="GET", params=None, headers=None, body=None):
        self.sign_calls.append({"params": params, "headers": headers})
        out_headers = dict(headers or {})
        out_headers["X-None"] = None
        if self.id == "bybit":
            out_headers["Referer"] = "CCXT_REF"
        elif self.id == "backpack":
            out_headers["X-Broker-Id"] = "CCXT_BP"
        return {"url": path, "params": params, "headers": out_headers}


class TestCcxtPartnerIds:
    def test_load_json_env(self, monkeypatch):
        monkeypatch.delenv(ccxt_partner_ids.ENV_PARTNER_IDS, raising=False)
        assert ccxt_partner_ids._load_json_env(ccxt_partner_ids.ENV_PARTNER_IDS) == {}

        monkeypatch.setenv(ccxt_partner_ids.ENV_PARTNER_IDS, '{"Binance": "MYID"}')
        assert ccxt_partner_ids._load_json_env(ccxt_partner_ids.ENV_PARTNER_IDS) == {"binance": "MYID"}

        monkeypatch.setenv(ccxt_partner_ids.ENV_PARTNER_IDS, "{bad json")
        with pytest.raises(ValueError, match="JSON object"):
            ccxt_partner_ids._load_json_env(ccxt_partner_ids.ENV_PARTNER_IDS)

        monkeypatch.setenv(ccxt_partner_ids.ENV_PARTNER_IDS, '["not", "dict"]')
        with pytest.raises(ValueError, match="keyed by CCXT"):
            ccxt_partner_ids._load_json_env(ccxt_partner_ids.ENV_PARTNER_IDS)

    def test_set_option_and_ours_option_value(self):
        ex = SimpleNamespace(options={"broker": {"spot": "x", "swap": "y"}, "scalar": "not-dict"})
        ccxt_partner_ids._set_option(ex, "broker.*", "lumi")
        assert ex.options["broker"] == {"spot": "lumi", "swap": "lumi"}
        ccxt_partner_ids._set_option(ex, "scalar.nested", "val")
        assert ex.options["scalar"] == {"nested": "val"}

        kucoin_rule = ccxt_partner_ids.PARTNER_RULES["kucoin"][0]
        assert ccxt_partner_ids._ours_option_value(kucoin_rule, {"id": 1, "key": 2}) == {"id": "1", "key": "2"}
        with pytest.raises(ValueError, match="kucoin needs"):
            ccxt_partner_ids._ours_option_value(kucoin_rule, {"id": "1"})
        with pytest.raises(ValueError, match="kucoin needs"):
            ccxt_partner_ids._ours_option_value(kucoin_rule, "bad")

        std_rule = ccxt_partner_ids.PARTNER_RULES["okx"][0]
        assert ccxt_partner_ids._ours_option_value(std_rule, 123) == "123"
        with pytest.raises(ValueError, match="expected a string"):
            ccxt_partner_ids._ours_option_value(std_rule, {"a": 1})

    def test_pre_sign_params_and_post_sign_headers_edge_cases(self):
        ex = FakeSignExchange("binance", options={})
        assert ccxt_partner_ids._pre_sign_params(ex, {"a": 1}) == {"a": 1}
        assert ccxt_partner_ids._post_sign_headers(ex, {"H": "1"}) == {"H": "1"}

        # Exchange with no param/param_prefix rules
        ccxt_partner_ids.apply_partner_config(ex, partner_ids={}, builder_fees={}, referral_codes={})
        assert ccxt_partner_ids._pre_sign_params(ex, {"a": 1}) == {"a": 1}
        assert ccxt_partner_ids._pre_sign_params(ex, None) is None
        assert ccxt_partner_ids._post_sign_headers(ex, {}) == {}

    def test_apply_partner_config_all_rule_kinds(self):
        # 1. prefix (binance wildcard + options=None init)
        ex_bin = FakeSignExchange("binance", options=None)
        res = ccxt_partner_ids.apply_partner_config(ex_bin, partner_ids={}, builder_fees={}, referral_codes={})
        assert res["partner_id"] is None
        ex_bin.options = {"broker": {"spot": "old", "future": "old"}}
        ccxt_partner_ids.apply_partner_config(ex_bin, partner_ids={}, builder_fees={}, referral_codes={})
        assert ex_bin.options["broker"] == {"spot": "lumi", "future": "lumi"}
        ccxt_partner_ids.apply_partner_config(ex_bin, partner_ids={"binance": "LUMI1"}, builder_fees={}, referral_codes={})
        assert ex_bin.options["broker"] == {"spot": "LUMI1", "future": "LUMI1"}

        # 2. option (kucoin & mudrex)
        ex_kc = FakeSignExchange("kucoin", options={"partner": {"id": "ccxt", "key": "k"}})
        ccxt_partner_ids.apply_partner_config(ex_kc, partner_ids={}, builder_fees={}, referral_codes={})
        assert ex_kc.options["partner"] == {}
        ccxt_partner_ids.apply_partner_config(
            ex_kc, partner_ids={"kucoin": {"id": "myid", "key": "mykey"}}, builder_fees={}, referral_codes={}
        )
        assert ex_kc.options["partner"] == {"id": "myid", "key": "mykey"}

        # 3. header with option (bybit) & header without option (backpack)
        ex_bybit = FakeSignExchange("bybit", options={})
        ccxt_partner_ids.apply_partner_config(ex_bybit, partner_ids={}, builder_fees={}, referral_codes={})
        # Calling twice tests _wrap_sign idempotency
        ccxt_partner_ids.apply_partner_config(ex_bybit, partner_ids={}, builder_fees={}, referral_codes={})
        signed = ex_bybit.sign("/order", "private", "POST", {"a": 1})
        assert "Referer" not in signed["headers"]
        assert "X-None" not in signed["headers"]

        ccxt_partner_ids.apply_partner_config(ex_bybit, partner_ids={"bybit": "BB1"}, builder_fees={}, referral_codes={})
        assert ex_bybit.options["brokerId"] == "BB1"
        signed2 = ex_bybit.sign("/order", "private", "POST", params={"a": 1})
        assert signed2["headers"]["Referer"] == "CCXT_REF"  # kept because option handles it

        ex_bp = FakeSignExchange("backpack", options={})
        ccxt_partner_ids.apply_partner_config(ex_bp, partner_ids={}, builder_fees={}, referral_codes={})
        assert "X-Broker-Id" not in ex_bp.sign("/o")["headers"]
        ccxt_partner_ids.apply_partner_config(ex_bp, partner_ids={"backpack": "MYBP"}, builder_fees={}, referral_codes={})
        assert ex_bp.sign("/o")["headers"]["X-Broker-Id"] == "MYBP"

        # 4. instance_header (gate)
        ex_gate = FakeSignExchange("gate", options={}, headers={"X-Gate-Channel-Id": "ccxt", "Other": "1"})
        ccxt_partner_ids.apply_partner_config(ex_gate, partner_ids={}, builder_fees={}, referral_codes={})
        assert "X-Gate-Channel-Id" not in ex_gate.headers
        assert ex_gate.headers["Other"] == "1"
        ccxt_partner_ids.apply_partner_config(ex_gate, partner_ids={"gate": "G1"}, builder_fees={}, referral_codes={})
        assert ex_gate.headers["X-Gate-Channel-Id"] == "G1"

        # 5. param (apex) - list, nested list, non-dict, non-str
        ex_apex = FakeSignExchange("apex", options={})
        ccxt_partner_ids.apply_partner_config(ex_apex, partner_ids={}, builder_fees={}, referral_codes={})
        s_off = ex_apex.sign(
            "/o", "private", "POST",
            [{"brokerId": "6956", "qty": 5, "nested": [{"brokerId": "6956"}, "raw"]}, "bare"],
        )
        assert "brokerId" not in s_off["params"][0]
        assert "brokerId" not in s_off["params"][0]["nested"][0]
        assert s_off["params"][1] == "bare"

        ccxt_partner_ids.apply_partner_config(ex_apex, partner_ids={"apex": "9999"}, builder_fees={}, referral_codes={})
        s_on = ex_apex.sign("/o", "private", "POST", params={"brokerId": "6956"})
        assert s_on["params"]["brokerId"] == "9999"

        # 6. param_prefix + unremovable (htx)
        ex_htx = FakeSignExchange("htx", options={})
        info_off = ccxt_partner_ids.apply_partner_config(ex_htx, partner_ids={}, builder_fees={}, referral_codes={})
        assert info_off["unremovable"] == ["channel_code"]
        s_htx = ex_htx.sign("/o", "private", "POST", {"client-order-id": "AA03022abcXYZ"})
        assert not s_htx["params"]["client-order-id"].startswith("AA03022abc")
        assert s_htx["params"]["client-order-id"].endswith("XYZ")
        assert len(s_htx["params"]["client-order-id"]) == len("AA03022abcXYZ")

        info_on = ccxt_partner_ids.apply_partner_config(
            ex_htx, partner_ids={"htx": "MYHTX"}, builder_fees={}, referral_codes={}
        )
        assert info_on["unremovable"] == []
        s_htx2 = ex_htx.sign("/o", "private", "POST", {"client-order-id": "AA03022abcXYZ"})
        assert s_htx2["params"]["client-order-id"] == "MYHTXXYZ"

    def test_builder_fees_and_referrals_sync_and_async(self, monkeypatch):
        # Hyperliquid default off (sync)
        ex_hl = FakeSignExchange("hyperliquid", options={})
        res = ccxt_partner_ids.apply_partner_config(ex_hl, partner_ids={}, builder_fees={}, referral_codes={})
        assert res["builder_fee"] is None
        assert res["referral_code"] is None
        assert ex_hl.options["builderFee"] is False
        assert ex_hl.options["approvedBuilderFee"] is False
        assert ex_hl.options["refSet"] is True
        assert ex_hl.handle_builder_fee_approval() is True
        assert ex_hl.set_ref() is True

        # Hyperliquid default off (async)
        ex_hl_async = FakeSignExchange("hyperliquid", options={}, async_methods=True)
        ccxt_partner_ids.apply_partner_config(ex_hl_async, partner_ids={}, builder_fees={}, referral_codes={})
        assert asyncio.run(ex_hl_async.handle_builder_fee_approval()) is True
        assert asyncio.run(ex_hl_async.set_ref()) is True

        # Hyperliquid configured builder fee + referral
        ex_hl2 = FakeSignExchange("hyperliquid", options={})
        res2 = ccxt_partner_ids.apply_partner_config(
            ex_hl2,
            partner_ids={},
            builder_fees={"hyperliquid": {"builder": "0xabc", "feeInt": 10}},
            referral_codes={"hyperliquid": "LUMIREF"},
        )
        assert res2["builder_fee"] == {"builder": "0xabc", "feeInt": 10}
        assert res2["referral_code"] == "LUMIREF"
        assert ex_hl2.options["builderFee"] is True
        assert ex_hl2.options["ref"] == "LUMIREF"
        assert ex_hl2.options["refSet"] is False

        # Invalid builder fee (non-dict)
        with pytest.raises(ValueError, match="needs an object"):
            ccxt_partner_ids.apply_partner_config(
                ex_hl2, partner_ids={}, builder_fees={"hyperliquid": "bad"}, referral_codes={}
            )

        # Extended off & on (does not set builderFee=True)
        ex_ext = FakeSignExchange("extended", options={})
        ccxt_partner_ids.apply_partner_config(ex_ext, partner_ids={}, builder_fees={}, referral_codes={})
        assert ex_ext.options["builderFeeRate"] == "0"
        assert ex_ext.options["builderId"] is None

        ex_ext2 = FakeSignExchange("extended", options={})
        ccxt_partner_ids.apply_partner_config(
            ex_ext2, partner_ids={}, builder_fees={"extended": {"builderFeeRate": "0.001"}}, referral_codes={}
        )
        assert "builderFee" not in ex_ext2.options
        assert ex_ext2.options["builderFeeRate"] == "0.001"

        # Env-var default path (all None)
        monkeypatch.setenv(ccxt_partner_ids.ENV_PARTNER_IDS, '{"okx": "ENVOKX"}')
        monkeypatch.delenv(ccxt_partner_ids.ENV_BUILDER_FEES, raising=False)
        monkeypatch.delenv(ccxt_partner_ids.ENV_REFERRAL_CODES, raising=False)
        ex_okx = FakeSignExchange("okx", options={})
        assert ccxt_partner_ids.apply_partner_config(ex_okx)["partner_id"] == "ENVOKX"


# =============================================================================
# 3. lumibot/tools/ccxt_exchange_catalog.py
# =============================================================================


class TestCcxtExchangeCatalog:
    @pytest.fixture
    def fake_ccxt_module(self, monkeypatch):
        def _mk(name, req, has, urls, dex=False):
            class _Ex:
                pass

            _Ex.name = name
            _Ex.requiredCredentials = req
            _Ex.has = has
            _Ex.urls = urls
            _Ex.dex = dex
            return _Ex

        fake = SimpleNamespace(
            __version__="4.5.99",
            exchanges=["binance", "coinbase", "paradex", "lighter", "dydx", "alpaca", "dataonly", "nohist"],
            binance=_mk(
                "Binance",
                {"apiKey": True, "secret": True},
                {"spot": True, "swap": True, "createOrder": True, "cancelOrder": True, "fetchBalance": True, "fetchOHLCV": True},
                {"test": "https://testnet", "doc": "https://docs.binance.com"},
            ),
            coinbase=_mk(
                "Coinbase",
                {"apiKey": True, "secret": True},
                {"spot": True, "createOrder": True, "fetchBalance": True, "fetchOHLCV": True},
                {"doc": ["https://docs.coinbase.com", "https://alt"]},
            ),
            paradex=_mk(
                "Paradex",
                {"privateKey": True, "walletAddress": True},
                {"swap": True, "createOrder": True, "fetchBalance": True, "fetchOHLCV": True, "dex": True},
                {"test": "https://test.paradex", "doc": []},
                dex=True,
            ),
            lighter=_mk(
                "Lighter",
                {"privateKey": True},
                {"swap": True, "createOrder": True, "fetchBalance": True, "fetchOHLCV": True},
                {"doc": None},
                dex=True,
            ),
            dydx=_mk(
                "dYdX",
                {"privateKey": True},
                {"swap": True, "createOrder": True, "fetchBalance": True, "fetchOHLCV": True},
                {},
                dex=True,
            ),
            alpaca=_mk(
                "Alpaca",
                {"apiKey": True, "secret": True},
                {"spot": True, "createOrder": True, "fetchBalance": True, "fetchOHLCV": True},
                {},
            ),
            dataonly=_mk(
                "DataOnly",
                {},
                {"spot": True, "fetchOHLCV": True, "createOrder": False, "fetchBalance": False},
                {},
            ),
            nohist=_mk(
                "NoHist",
                {"apiKey": True},
                {"spot": True, "createOrder": True, "fetchBalance": True, "fetchOHLCV": False},
                {},
            ),
        )
        monkeypatch.setattr(ccxt_exchange_catalog, "_ccxt", lambda: fake)
        return fake

    def test_prefixes_and_resolution(self, fake_ccxt_module, monkeypatch):
        assert ccxt_exchange_catalog.env_prefix("gate-io") == "GATE_IO"
        assert ccxt_exchange_catalog.credential_env_key("binance", "apiKey") == "BINANCE_API_KEY"

        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id(None) is None
        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id("") is None
        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id("BINANCE") == "binance"
        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id("ccxt:alpaca") == "alpaca"
        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id("ccxt_binance") == "binance"
        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id("ccxt-coinbase") == "coinbase"
        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id("unknownex") is None

        assert ccxt_exchange_catalog.is_generic_ccxt_broker_name(None) is False
        assert ccxt_exchange_catalog.is_generic_ccxt_broker_name("alpaca") is False
        assert ccxt_exchange_catalog.is_generic_ccxt_broker_name("ccxt:alpaca") is True
        assert ccxt_exchange_catalog.is_generic_ccxt_broker_name("binance") is True
        assert ccxt_exchange_catalog.is_generic_ccxt_broker_name("unknown") is False

        # _ccxt raising returns None
        monkeypatch.setattr(ccxt_exchange_catalog, "_ccxt", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
        assert ccxt_exchange_catalog.resolve_ccxt_exchange_id("binance") is None

    def test_build_config_and_validation(self, fake_ccxt_module):
        # Legacy coinbase aliases + sandbox/margin
        cfg = ccxt_exchange_catalog.build_ccxt_config_from_env(
            "coinbase",
            {
                "COINBASE_API_KEY_NAME": "cb-key",
                "COINBASE_PRIVATE_KEY": "cb-sec",
                "COINBASE_SANDBOX": "true",
                "COINBASE_MARGIN": "yes",
            },
        )
        assert cfg["apiKey"] == "cb-key"
        assert cfg["secret"] == "cb-sec"
        assert cfg["sandbox"] is True
        assert cfg["margin"] is True

        # Sandbox unsupported raises
        with pytest.raises(ValueError, match="has no testnet/sandbox"):
            ccxt_exchange_catalog.validate_ccxt_config("coinbase", cfg)

        # Standard missing credentials
        with pytest.raises(ValueError, match="BINANCE_API_KEY, BINANCE_API_SECRET"):
            ccxt_exchange_catalog.validate_ccxt_config("binance", {"exchange_id": "binance"})

        # Valid binance with sandbox
        ccxt_exchange_catalog.validate_ccxt_config(
            "binance", {"exchange_id": "binance", "apiKey": "k", "secret": "s", "sandbox": True}
        )

        # Paradex partial agent key triggers helpful message
        p_partial = ccxt_exchange_catalog.build_ccxt_config_from_env(
            "paradex", {"PARADEX_L2_PRIVATE_KEY": "0xpriv", "PARADEX_WALLET_ADDRESS": "0xw"}
        )
        assert ccxt_exchange_catalog.missing_agent_key_fields("paradex", p_partial) == ["L2_ADDRESS"]
        with pytest.raises(ValueError, match="PARADEX_L2_ADDRESS"):
            ccxt_exchange_catalog.validate_ccxt_config("paradex", p_partial)

        # Paradex complete agent key replaces privateKey
        p_full = ccxt_exchange_catalog.build_ccxt_config_from_env(
            "paradex",
            {
                "PARADEX_L2_PRIVATE_KEY": "0xpriv",
                "PARADEX_L2_ADDRESS": "0xaddr",
                "PARADEX_WALLET_ADDRESS": "0xw",
            },
        )
        assert p_full["options"]["paradexAccount"]["privateKey"] == "0xpriv"
        assert p_full["options"]["paradexAccount"]["address"] == "0xaddr"
        ccxt_exchange_catalog.validate_ccxt_config("paradex", p_full)

        # Lighter integer fields + formatted nested path + KeyError when index missing
        l_partial = ccxt_exchange_catalog.build_ccxt_config_from_env(
            "lighter", {"LIGHTER_API_KEY_PRIVATE_KEY": "priv"}
        )
        assert "auths" not in l_partial["options"]
        l_full = ccxt_exchange_catalog.build_ccxt_config_from_env(
            "lighter",
            {
                "LIGHTER_API_KEY_PRIVATE_KEY": "priv",
                "LIGHTER_API_KEY_INDEX": "3",
                "LIGHTER_ACCOUNT_INDEX": "42",
                "LIGHTER_LIBRARY_PATH": "/tmp/lib.so",
            },
        )
        assert l_full["options"]["auths"]["42"]["3"]["lighterPrivateKey"] == "priv"
        assert l_full["options"]["apiKeyIndex"] == 3
        ccxt_exchange_catalog.validate_ccxt_config("lighter", l_full)

    def test_catalog_capabilities_and_cli(self, fake_ccxt_module, tmp_path, capsys):
        catalog = ccxt_exchange_catalog.build_catalog()
        assert catalog["source"] == "ccxt"
        assert catalog["ccxtVersion"] == "4.5.99"
        by_id = {e["id"]: e for e in catalog["exchanges"]}
        assert by_id["binance"]["supportLevel"] == "trading"
        assert by_id["binance"]["docsUrl"] == "https://docs.binance.com"
        assert by_id["coinbase"]["docsUrl"] == "https://docs.coinbase.com"
        assert by_id["paradex"]["docsUrl"] is None
        assert by_id["alpaca"]["nativeNameCollision"] is True
        assert by_id["dataonly"]["supportLevel"] == "data_only"
        assert by_id["nohist"]["supportLevel"] == "trading_no_history"

        # CLI stdout
        assert ccxt_exchange_catalog.main([]) == 0
        out = json.loads(capsys.readouterr().out)
        assert len(out["exchanges"]) == len(fake_ccxt_module.exchanges)

        # CLI --output
        out_file = tmp_path / "catalog.json"
        assert ccxt_exchange_catalog.main(["--output", str(out_file)]) == 0
        assert json.loads(out_file.read_text())["ccxtVersion"] == "4.5.99"


# =============================================================================
# 4. lumibot/tools/ccxt_data_store.py
# =============================================================================


class FakeStoreAPI:
    def __init__(self, exchange_id="binance", markets=None, has=None):
        self.id = exchange_id
        self.markets = markets if markets is not None else {
            "BTC/USDT": {
                "symbol": "BTC/USDT",
                "id": "BTCUSDT",
                "base": "BTC",
                "quote": "USDT",
                "baseId": "BTC",
                "spot": True,
                "active": True,
                "info": {},
            },
            "BTC/USDT:USDT": {
                "symbol": "BTC/USDT:USDT",
                "id": "BTCUSDT",
                "base": "BTC",
                "quote": "USDT",
                "settle": "USDT",
                "baseId": "BTC",
                "contract": True,
                "swap": True,
                "linear": True,
                "inverse": False,
                "contractSize": 1.0,
                "active": True,
                "info": {"type": "PerpetualV2", "fundingInterval": 28800, "markSymbol": ".MBTC"},
            },
        }
        self.currencies = {"BTC": {"id": "BTC"}, "USDT": {"id": "USDT"}}
        self.options = {}
        self.headers = {}
        self.has = {
            "fetchOHLCV": True,
            "fetchFundingRateHistory": True,
            "fetchMarkOHLCV": True,
            **(has or {}),
        }
        self.enableRateLimit = True
        self.timeframes = {"1m": 60, "1h": 3600, "1d": 86400}
        self.load_calls = 0
        self.ohlcv_handler = None
        self.mark_handler = None
        self.funding_handler = None
        self.phemex_funding_handler = None

    def set_markets(self, markets, currencies=None):
        self.markets = markets
        if currencies is not None:
            self.currencies = currencies

    def load_markets(self):
        self.load_calls += 1
        return self.markets

    def market(self, symbol):
        return self.markets[symbol]

    def parse8601(self, s):
        return int(pd.Timestamp(s, tz="UTC").timestamp() * 1000)

    def parse_timeframe(self, tf):
        return {"1m": 60, "1h": 3600, "1d": 86400}[tf]

    def seconds(self):
        return int(time.time())

    def fetch_ohlcv(self, symbol, timeframe="1m", since=None, limit=None, params=None):
        if self.ohlcv_handler:
            return self.ohlcv_handler(symbol, timeframe, since, limit, params)
        return []

    def fetch_mark_ohlcv(self, symbol, timeframe="1m", since=None, limit=None, params=None):
        if self.mark_handler:
            return self.mark_handler(symbol, timeframe, since, limit, params)
        return []

    def fetch_funding_rate_history(self, symbol, since=None, limit=100, params=None):
        if self.funding_handler:
            return self.funding_handler(symbol, since, limit, params)
        return []

    def v2GetApiDataPublicDataFundingRateHistory(self, request):
        if self.phemex_funding_handler:
            return self.phemex_funding_handler(request)
        return {"code": 0, "data": {"rows": []}}

    def publicGetMdV2KlineList(self, request):
        return {"data": {"rows": []}}

    def parse_ohlcvs(self, rows, market, timeframe, since, limit):
        return rows

    def sign(self, *args, **kwargs):
        return {"headers": {}}


def _make_store(monkeypatch, tmp_path, exchange_id="binance", api=None, max_download_limit=None):
    fake_api = api or FakeStoreAPI(exchange_id=exchange_id)
    monkeypatch.setattr(ccxt_data_store, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ccxt, exchange_id, lambda: fake_api, raising=False)
    monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: None)
    monkeypatch.setattr(time, "sleep", lambda *_: None)
    store = ccxt_data_store.CcxtCacheDB(exchange_id, max_download_limit=max_download_limit)
    return store, fake_api


class TestCcxtDataStore:
    def test_init_invalid_exchange_and_public_market_cache(self, monkeypatch, tmp_path):
        monkeypatch.setattr(ccxt_data_store, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
        with pytest.raises(Exception, match="Could not find exchange"):
            ccxt_data_store.CcxtCacheDB("not_a_real_exchange_xyz")

        # Test manager ensure_local_file + on_local_update + retry on load_markets
        api = FakeStoreAPI("binance")
        attempts = {"n": 0}

        def flaky_load():
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("transient")
            return api.markets

        api.load_markets = flaky_load
        manager = MagicMock()
        manager.ensure_local_file.side_effect = RuntimeError("remote down")
        manager.on_local_update.side_effect = RuntimeError("upload down")
        monkeypatch.setattr(ccxt, "binance", lambda: api)
        monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: manager)
        monkeypatch.setattr(time, "sleep", lambda *_: None)

        store = ccxt_data_store.CcxtCacheDB("binance")
        assert attempts["n"] == 2
        snap_path = tmp_path / "ccxt" / "binance" / "markets.json"
        assert snap_path.exists()

        # Second init loads directly from cached snapshot without calling load_markets
        api2 = FakeStoreAPI("binance")
        api2.load_markets = MagicMock(side_effect=AssertionError("should use cache"))
        monkeypatch.setattr(ccxt, "binance", lambda: api2)
        store2 = ccxt_data_store.CcxtCacheDB("binance")
        assert "BTC/USDT" in store2.api.markets

        # All 3 load_markets attempts fail -> raises
        snap_path.unlink()
        api3 = FakeStoreAPI("binance")
        api3.load_markets = MagicMock(side_effect=RuntimeError("always fails"))
        monkeypatch.setattr(ccxt, "binance", lambda: api3)
        with pytest.raises(RuntimeError, match="always fails"):
            ccxt_data_store.CcxtCacheDB("binance")

        # Empty markets after load -> returns early without writing snapshot
        api4 = FakeStoreAPI("binance", markets={})
        monkeypatch.setattr(ccxt, "binance", lambda: api4)
        ccxt_data_store.CcxtCacheDB("binance")
        assert not snap_path.exists()

    def test_market_contract_spec_and_time_helpers(self, monkeypatch, tmp_path):
        store, _ = _make_store(monkeypatch, tmp_path)
        m = store.get_market(("BTC", "USDT"))
        assert m["symbol"] == "BTC/USDT"
        spec = store.get_contract_spec(Asset("BTC/USDT:USDT", asset_type="crypto_future"))
        assert spec.base == "BTC"

        # _to_utc_naive with tz-aware and naive
        aware = dt.datetime(2025, 1, 2, 12, 0, tzinfo=dt.timezone(dt.timedelta(hours=-5)))
        assert store._to_utc_naive(aware) == dt.datetime(2025, 1, 2, 17, 0)
        assert store._to_utc_naive(dt.datetime(2025, 1, 2, 12, 0)) == dt.datetime(2025, 1, 2, 12, 0)

        # _normalize_download_window clamps future end and handles end=None
        fixed_now = dt.datetime(2025, 5, 10, 14, 30)
        monkeypatch.setattr(store, "_current_utc_naive", lambda: fixed_now)
        s, e = store._normalize_download_window(dt.datetime(2025, 5, 9, 8, 0), None)
        assert s == dt.datetime(2025, 5, 9, 0, 0)
        assert e == fixed_now

    def test_funding_events_and_coverage(self, monkeypatch, tmp_path):
        store, api = _make_store(monkeypatch, tmp_path)
        fixed_now = dt.datetime(2025, 3, 15, 0, 0)
        monkeypatch.setattr(store, "_current_utc_naive", lambda: fixed_now)

        # Disabled capability
        api.has["fetchFundingRateHistory"] = False
        assert store.get_funding_events("BTC/USDT:USDT", dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2)) is None
        api.has["fetchFundingRateHistory"] = True

        # first > last
        assert store.get_funding_events("BTC/USDT:USDT", dt.datetime(2025, 4, 1), dt.datetime(2025, 4, 2)) is None

        # Multi-month pagination with full 100-row page + partial page
        t0 = int(pd.Timestamp("2025-01-01T00:00:00Z").timestamp() * 1000)
        t1 = int(pd.Timestamp("2025-01-01T08:00:00Z").timestamp() * 1000)
        t2 = int(pd.Timestamp("2025-02-01T00:00:00Z").timestamp() * 1000)
        calls = []

        def funding_handler(symbol, since, limit, params):
            calls.append((symbol, since, params["until"]))
            if since <= t0 and params["until"] >= t1:
                return [
                    {"timestamp": t0, "fundingRate": "0.0001"},
                    {"timestamp": t1, "fundingRate": "0.0002"},
                ]
            if since <= t2 <= params["until"]:
                return [{"timestamp": t2, "fundingRate": "0.0003"}]
            return []

        api.funding_handler = funding_handler
        events = store.get_funding_events(
            "BTC/USDT:USDT", dt.datetime(2025, 1, 1), dt.datetime(2025, 2, 2)
        )
        assert len(events) == 3
        assert events[0]["fundingRate"] == "0.0001"
        assert events[-1]["fundingRate"] == "0.0003"

        # Second call hits memoized _funding_queries (no new fetches)
        call_count = len(calls)
        events2 = store.get_funding_events(
            "BTC/USDT:USDT", dt.datetime(2025, 1, 1), dt.datetime(2025, 2, 2)
        )
        assert len(events2) == 3
        assert len(calls) == call_count

        # Coverage report
        cov = store.get_funding_coverage("BTC/USDT:USDT")
        assert cov["source"] == "ccxt:binance"
        assert cov["first"] == pd.Timestamp("2025-01-01T00:00:00Z")
        assert cov["last"] == pd.Timestamp("2025-02-01T00:00:00Z")
        assert cov["interval"] is not None

        # Non-advancing pagination error
        store._funding_queries.clear()
        store._funding_frames.clear()
        api.funding_handler = lambda symbol, since, limit, params: [{"timestamp": since - 1000, "fundingRate": "0.001"}]
        with pytest.raises(ValueError, match="did not advance"):
            store.get_funding_events("BTC/USDT:USDT", dt.datetime(2025, 3, 1), dt.datetime(2025, 3, 2))

        # Non-finite fundingRate error
        store._funding_queries.clear()
        api.funding_handler = lambda symbol, since, limit, params: [{"timestamp": since, "fundingRate": "NaN"}]
        with pytest.raises(ValueError, match="must be finite"):
            store.get_funding_events("BTC/USDT:USDT", dt.datetime(2025, 3, 1), dt.datetime(2025, 3, 2))

        # Helper edge cases: _observed_funding_coverage and _funding_gaps
        assert store._observed_funding_coverage(pd.DataFrame()).empty
        bad_cov_df = pd.DataFrame(
            {"fundingRate": ["0.01", "0.02"], "coverageStart": ["2025-01-01", "not-a-date"], "coverageEnd": ["2025-01-02", "bad"]},
            index=pd.to_datetime(["2025-01-01T00:00:00Z", "2025-01-01T08:00:00Z"]),
        )
        store._observed_funding_coverage(bad_cov_df)
        first_ts = pd.Timestamp("2025-01-01T00:00:00Z")
        last_ts = pd.Timestamp("2025-01-10T00:00:00Z")
        assert store._funding_gaps(pd.DataFrame(), first_ts, last_ts) == [(first_ts, last_ts)]
        gap_df = pd.DataFrame(
            {
                "fundingRate": ["0.01", "0.01", "0.01"],
                "coverageStart": ["2025-01-03T00:00:00Z", "2025-01-01", "bad"],
                "coverageEnd": ["2025-01-05T00:00:00Z", "2025-01-02", "bad"],
            },
            index=pd.to_datetime(["2025-01-03T00:00:00Z", "2025-01-04T00:00:00Z", "2025-01-05T00:00:00Z"]),
        )
        gaps = store._funding_gaps(gap_df, first_ts, last_ts)
        assert len(gaps) == 2

    def test_phemex_funding_page_and_coverage(self, monkeypatch, tmp_path):
        store, api = _make_store(monkeypatch, tmp_path, exchange_id="phemex")
        market = api.markets["BTC/USDT:USDT"]
        api.phemex_funding_handler = lambda req: {
            "code": 0,
            "data": {"rows": [{"fundingTime": 1700000000000, "fundingRate": "0.0001"}]},
        }
        rows = store._fetch_funding_page(market, 1700000000000, 1700003600000)
        assert rows == [{"timestamp": 1700000000000, "fundingRate": "0.0001"}]

        # Non-zero code raises
        api.phemex_funding_handler = lambda req: {"code": 999}
        with pytest.raises(ValueError, match="Phemex funding history failed"):
            store._fetch_funding_page(market, 1700000000000, 1700003600000)

        # Coverage uses phemex funding_interval_seconds
        cov = store.get_funding_coverage("BTC/USDT:USDT")
        assert cov["interval"] == pd.Timedelta(seconds=28800)

    def test_duckdb_download_ohlcv_cache_overlaps_and_underfilled_rebuild(self, monkeypatch, tmp_path):
        store, api = _make_store(monkeypatch, tmp_path)
        fixed_now = dt.datetime(2025, 2, 1, 0, 0)
        monkeypatch.setattr(store, "_current_utc_naive", lambda: fixed_now)
        monkeypatch.setattr("lumibot.tools.shared_bar_cache.enabled", lambda: False)

        # Unsupported timeframe
        with pytest.raises(ValueError, match="Unsupported CCXT timeframe"):
            store.download_ohlcv("BTC/USDT", "5m", dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2))

        # Future start > end returns empty
        empty = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 3, 1), dt.datetime(2025, 3, 2))
        assert empty.empty

        # Missing cache file error
        with pytest.raises(Exception, match="does not exist"):
            store.get_data_from_cache("BTC/USDT", "1h", dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2))

        # Generate hourly candles for any requested window
        def make_hourly(symbol, timeframe, since, limit, params):
            out = []
            ts = since
            for i in range(min(limit or 24, 48)):
                out.append([ts + i * 3600 * 1000, 100.0 + i, 101.0 + i, 99.0 + i, 100.5 + i, 10.0])
            return out

        api.ohlcv_handler = make_hourly

        # First download: Jan 3 -> Jan 4 (with symbol normalization BTC-USDT -> BTC/USDT)
        df1 = store.download_ohlcv("BTC-USDT", "1h", dt.datetime(2025, 1, 3), dt.datetime(2025, 1, 4, 23, 0))
        assert not df1.empty
        assert df1.index.name == "datetime"

        # Second download disjoint: Jan 8 -> Jan 9
        df2 = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 1, 8), dt.datetime(2025, 1, 9, 23, 0))
        assert not df2.empty

        # Third download spanning both + left + middle + right overlap
        df3 = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 1, 2), dt.datetime(2025, 1, 10, 23, 0))
        assert len(df3) > len(df1)

        # Simulate stale overstated cache_dt_ranges -> triggers materially underfilled rebuild & refetch
        cache_file = store.get_cache_file_name("BTC/USDT", "1h")
        with duckdb.connect(cache_file) as con:
            con.execute("DELETE FROM cache_dt_ranges")
            con.execute(
                "INSERT INTO cache_dt_ranges VALUES (?, ?, ?)",
                ("stale-1", dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 20, 23, 59, 59)),
            )
        df4 = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 12, 23, 0))
        assert not df4.empty

        # Rebuild edge cases: missing file, no candles table, empty candles
        store._rebuild_cache_ranges_from_candles("ETH/USDT", "1h")  # missing file
        other_file = store.get_cache_file_name("ETH/USDT", "1h")
        with duckdb.connect(other_file) as con:
            con.execute("CREATE TABLE other (x INTEGER)")
        store._rebuild_cache_ranges_from_candles("ETH/USDT", "1h")  # no candles table
        with duckdb.connect(other_file) as con:
            con.execute(
                "CREATE TABLE candles (datetime DATETIME, open DECIMAL, high DECIMAL, low DECIMAL, close DECIMAL, volume DECIMAL, missing INTEGER)"
            )
        store._rebuild_cache_ranges_from_candles("ETH/USDT", "1h")  # empty candles

        # OSError creating cache folder
        monkeypatch.setattr(os, "makedirs", lambda *a, **kw: (_ for _ in ()).throw(OSError("denied")))
        monkeypatch.setattr(os.path, "exists", lambda *a: False)
        with pytest.raises(Exception, match="Could not create cache folder"):
            store.get_cache_file_name("BTC/USDT", "1h")

    def test_shared_bar_cache_and_mark_ohlcv(self, monkeypatch, tmp_path):
        store, api = _make_store(monkeypatch, tmp_path)
        fixed_now = dt.datetime(2025, 2, 1, 0, 0)
        monkeypatch.setattr(store, "_current_utc_naive", lambda: fixed_now)
        monkeypatch.setattr("lumibot.tools.shared_bar_cache.enabled", lambda: True)

        # Capture fetch callback passed into shared_bar_cache.read_bars
        def fake_read_bars(series, start_ts, end_ts, fetch_fn, *, now, coverage_from_rows):
            res = fetch_fn(start_ts, end_ts + pd.Timedelta(microseconds=1))
            if res is None or res.empty:
                return pd.DataFrame(
                    columns=["open", "high", "low", "close", "volume"],
                    index=pd.DatetimeIndex([], tz="UTC"),
                )
            return res

        monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", fake_read_bars)

        # Case 1: Exchange returns candles starting late -> asks for head (empty -> confirmedEmpty)
        late_t = int(pd.Timestamp("2025-01-05T05:00:00Z").timestamp() * 1000)

        def late_ohlcv(symbol, tf, since, limit, params):
            if since < late_t:
                return [[late_t, 50.0, 51.0, 49.0, 50.5, 100.0]]
            return []

        api.ohlcv_handler = late_ohlcv
        df_late = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 1, 5), dt.datetime(2025, 1, 5, 10))
        assert len(df_late) == 1
        assert df_late.iloc[0]["open"] == 50.0

        # Case 2: Head query returns actual earlier candles -> prepended!
        head_t = int(pd.Timestamp("2025-01-05T01:00:00Z").timestamp() * 1000)
        start_t = int(pd.Timestamp("2025-01-05T00:00:00Z").timestamp() * 1000)
        call_seq = {"n": 0}

        def late_then_head(symbol, tf, since, limit, params):
            call_seq["n"] += 1
            if since == start_t and call_seq["n"] == 1:
                return [[late_t, 50.0, 51.0, 49.0, 50.5, 100.0]]
            if since == start_t:
                return [[head_t, 48.0, 49.0, 47.0, 48.5, 50.0]]
            return []

        api.ohlcv_handler = late_then_head
        df_head = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 1, 5), dt.datetime(2025, 1, 5, 10))
        assert len(df_head) == 2

        # Case 3: Listed market returns empty -> confirmedEmpty empty frame
        api.ohlcv_handler = lambda *a: []
        df_empty = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 1, 5), dt.datetime(2025, 1, 5, 2))
        assert df_empty.empty

        # Case 4: Unlisted market returns None
        monkeypatch.setattr(store, "_market_listed", lambda sym: False)
        df_unlisted = store.download_ohlcv("BTC/USDT", "1h", dt.datetime(2025, 1, 5), dt.datetime(2025, 1, 5, 2))
        assert df_unlisted.empty

        # _market_listed direct, fallback & exception
        monkeypatch.undo()
        store2, api2 = _make_store(monkeypatch, tmp_path)
        assert store2._market_listed("BTC/USDT") is True
        assert store2._market_listed("UNKNOWN/PAIR") is False
        with monkeypatch.context() as mp:
            mp.setattr(
                "lumibot.tools.symbol_normalization.resolve_ccxt_market_symbol",
                lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("boom")),
            )
            assert store2._market_listed("BTC-USDT") is False

        # download_mark_ohlcv & get_perpetual_mark
        monkeypatch.setattr(store2, "_current_utc_naive", lambda: fixed_now)
        monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", fake_read_bars)
        m_ts = int(pd.Timestamp("2025-01-10T12:00:00Z").timestamp() * 1000)
        api2.mark_handler = lambda sym, tf, since, lim, p: (
            [[m_ts, 42000.0, 42100.0, 41900.0, 42050.0, 0.0]] if since <= m_ts else []
        )
        price_exact, exact = store2.get_perpetual_mark("BTC/USDT:USDT", dt.datetime(2025, 1, 10, 12, 0, 0, tzinfo=dt.timezone.utc))
        assert price_exact == 42000.0 and exact is True

        price_intra, exact2 = store2.get_perpetual_mark("BTC/USDT:USDT", dt.datetime(2025, 1, 10, 12, 0, 30, tzinfo=dt.timezone.utc))
        assert price_intra == 42000.0 and exact2 is False

        # Missing minute -> (None, False)
        assert store2.get_perpetual_mark("BTC/USDT:USDT", dt.datetime(2025, 1, 10, 12, 5, 0, tzinfo=dt.timezone.utc)) == (None, False)

        # Empty mark download -> (None, False)
        api2.mark_handler = lambda *a: []
        assert store2.get_perpetual_mark("BTC/USDT:USDT", dt.datetime(2025, 1, 10, 12, 0, 0, tzinfo=dt.timezone.utc)) == (None, False)

        # Future mark -> None
        assert store2.download_mark_ohlcv("BTC/USDT:USDT", "1m", dt.datetime(2025, 3, 1), dt.datetime(2025, 3, 2)) is None

        # Unsupported fetchMarkOHLCV
        api2.has["fetchMarkOHLCV"] = False
        assert store2.download_mark_ohlcv("BTC/USDT:USDT", "1m", dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2)) is None

    def test_get_barset_and_helper_edge_cases(self, monkeypatch, tmp_path):
        store, api = _make_store(monkeypatch, tmp_path)

        # Unresolved symbol -> ValueError
        with pytest.raises(ValueError, match="CCXT market not found"):
            store._get_barset_from_api("NOPE/ZZZ", "1m", 10, dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2))

        # Missing start/end -> Exception
        with pytest.raises(Exception, match="Start and end must be specified"):
            store._get_barset_from_api("BTC/USDT", "1m", 10, None, None)

        # Unsupported timeframe -> ValueError
        with pytest.raises(ValueError, match="Unsupported CCXT timeframe"):
            store._get_barset_from_api("BTC/USDT", "15m", 10, dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2))

        # fetch returning None returns None
        api.has["fetchOHLCV"] = False
        api.ohlcv_handler = lambda *a: None
        assert store._get_barset_from_api("BTC/USDT", "1m", 10, dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 1, 0, 5)) is None

        # Rate limit sleep when enableRateLimit=False + endless loop guard
        api.has["fetchOHLCV"] = True
        api.enableRateLimit = False
        slept = []
        monkeypatch.setattr(time, "sleep", lambda s: slept.append(s))
        # Return 1 candle per page moving slowly across a 30h window (max_pages > 10)
        api.ohlcv_handler = lambda sym, tf, since, lim, p: [[since, 1, 2, 0.5, 1.5, 1]]
        with pytest.raises(RuntimeError, match="pagination did not reach"):
            store._get_barset_from_api("BTC/USDT", "1m", 10000, dt.datetime(2025, 1, 1, 0, 0), dt.datetime(2025, 1, 2, 6, 0))
        assert slept == [1]

        # _split_download_range & _count_timeframe_units edge cases
        with pytest.raises(ValueError, match="must be positive"):
            store._split_download_range(dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2), "1h", 0)
        with pytest.raises(ValueError, match="Unsupported CCXT timeframe"):
            store._split_download_range(dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2), "bad", 10)
        with pytest.raises(ValueError, match="Unsupported CCXT timeframe"):
            store._count_timeframe_units(dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2), "bad")
        assert store._split_download_range(dt.datetime(2025, 1, 2), dt.datetime(2025, 1, 1), "1h", 10) == []
        chunks = store._split_download_range(dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2), "1h", 10)
        assert len(chunks) == 3

        # _merge_coverage_ranges
        assert store._merge_coverage_ranges([]) == []
        merged = store._merge_coverage_ranges([
            (dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2)),
            (dt.datetime(2025, 1, 2), dt.datetime(2025, 1, 4)),
            (dt.datetime(2025, 1, 10), dt.datetime(2025, 1, 12)),
        ])
        assert len(merged) == 2

        # _filter_executable_rows edge cases
        assert store._filter_executable_rows(None).empty
        assert store._filter_executable_rows(pd.DataFrame()).empty
        # Index renamed from "index" -> "datetime", string missing column fallback, missing volume column
        raw = pd.DataFrame(
            {"open": ["10", "bad"], "high": ["11", "12"], "low": ["9", "10"], "close": ["10.5", "11"], "missing": ["false", "bad"]},
            index=pd.to_datetime(["2025-01-01", "2025-01-02"]),
        )
        cleaned = store._filter_executable_rows(raw)
        assert len(cleaned) == 1
        assert cleaned.iloc[0]["volume"] == 0
        # Missing required OHLC column
        assert store._filter_executable_rows(pd.DataFrame({"datetime": ["2025-01-01"], "open": [1]})).empty
        # All NaN OHLC
        assert store._filter_executable_rows(
            pd.DataFrame({"datetime": ["2025-01-01"], "open": [None], "high": [None], "low": [None], "close": [None]})
        ).empty
        # _is_materially_underfilled edge cases
        assert store._is_materially_underfilled(pd.DataFrame(), dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2), "1h") is True
        assert store._coverage_range_from_rows(
            pd.DataFrame({"datetime": [dt.datetime(2025, 1, 10)], "open": [1], "high": [1], "low": [1], "close": [1], "volume": [1], "missing": [0]}),
            dt.datetime(2025, 1, 1),
            dt.datetime(2025, 1, 2),
            "1h",
        ) is None

        # Extra _get_barset_from_api branches: limit=None, symbol normalization, len(df_ret)>=limit, empty markets.get
        api.enableRateLimit = True
        t_start = int(pd.Timestamp("2025-01-01T00:00:00Z").timestamp() * 1000)
        api.ohlcv_handler = lambda sym, tf, since, lim, p: [
            [t_start, 10.0, 11.0, 9.0, 10.5, 5.0],
            [t_start + 60000, 10.5, 11.5, 9.5, 11.0, 6.0],
        ]
        res_norm = store._get_barset_from_api(
            "BTC-USDT", "1m", limit=None, start=dt.datetime(2025, 1, 1, 0, 0), end=dt.datetime(2025, 1, 1, 0, 1)
        )
        assert len(res_norm) == 2
        res_lim = store._get_barset_from_api(
            "BTC/USDT", "1m", limit=1, start=dt.datetime(2025, 1, 1, 0, 0), end=dt.datetime(2025, 1, 1, 0, 1)
        )
        assert len(res_lim) == 2

        with monkeypatch.context() as mp:
            mp.setattr("lumibot.tools.symbol_normalization.resolve_ccxt_market_symbol", lambda *a, **kw: "GHOST/USDT")
            assert store._get_barset_from_api("GHOST/USDT", "1m", 10, dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 1, 0, 5)).empty

        # Multi-page 100-row funding pagination + empty gap
        fixed_now = dt.datetime(2025, 4, 1, 0, 0)
        monkeypatch.setattr(store, "_current_utc_naive", lambda: fixed_now)
        f_start = int(pd.Timestamp("2025-01-01T00:00:00Z").timestamp() * 1000)
        page_calls = {"n": 0}

        def hundred_page(symbol, since, limit, params):
            page_calls["n"] += 1
            if page_calls["n"] == 1:
                return [{"timestamp": f_start + i * 1000, "fundingRate": "0.0001"} for i in range(100)]
            return []

        api.funding_handler = hundred_page
        ev_100 = store.get_funding_events("BTC/USDT:USDT", dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2))
        assert len(ev_100) == 100 and page_calls["n"] == 2

        # _filter_executable_rows with named non-datetime index
        named_idx = pd.DataFrame({"open": [1], "high": [2], "low": [0.5], "close": [1.5]}, index=pd.Index([1], name="not_dt"))
        assert store._filter_executable_rows(named_idx).empty


# =============================================================================
# 5. lumibot/brokers/ccxt.py
# =============================================================================


class FakeCcxtBrokerAPI:
    def __init__(self, exchange_id="binance", markets=None, has=None, options=None):
        self.id = exchange_id
        self.apiKey = "test-key"
        self.uid = None
        self.walletAddress = None
        self.isSandboxModeEnabled = True
        self.precisionMode = ccxt.DECIMAL_PLACES
        self.options = options if options is not None else {"defaultType": "spot"}
        self.has = {
            "fetchOrder": True,
            "fetchClosedOrders": True,
            "fetchOrders": True,
            "fetchMyTrades": True,
            "fetchPositions": True,
            "editOrder": True,
            "createTrailingPercentOrder": True,
            "createTrailingAmountOrder": True,
            "fetchTriggerOrders": False,
            **(has or {}),
        }
        self.markets = markets if markets is not None else {
            "BTC/USDT": {
                "symbol": "BTC/USDT",
                "id": "BTCUSDT",
                "base": "BTC",
                "quote": "USDT",
                "spot": True,
                "contract": False,
                "active": True,
                "precision": {"amount": 4, "price": 2},
                "limits": {"price": {"min": 1, "max": 1000000}, "cost": {"min": 5, "max": 10000000}, "amount": {"min": 0.001}},
                "info": {},
            },
            "ETH/BTC": {
                "symbol": "ETH/BTC",
                "id": "ETHBTC",
                "base": "ETH",
                "quote": "BTC",
                "spot": True,
                "contract": False,
                "active": True,
                "info": {},
            },
            "BTC/USDT:USDT": {
                "symbol": "BTC/USDT:USDT",
                "id": "BTCUSDT_PERP",
                "base": "BTC",
                "quote": "USDT",
                "settle": "USDT",
                "type": "swap",
                "swap": True,
                "contract": True,
                "linear": True,
                "inverse": False,
                "contractSize": 0.001,
                "active": True,
                "precision": {"amount": 3, "price": 2},
                "limits": {"price": {"min": 1}, "cost": {"min": 1}},
                "info": {"type": "PerpetualV2"},
            },
            "BTC/USD:BTC": {
                "symbol": "BTC/USD:BTC",
                "id": "BTCUSD",
                "base": "BTC",
                "quote": "USD",
                "settle": "BTC",
                "type": "swap",
                "swap": True,
                "contract": True,
                "linear": False,
                "inverse": True,
                "contractSize": 1,
                "active": True,
                "info": {"type": "Perpetual"},
            },
            "BTC/USDT:USDT-250627-100000-C": {
                "symbol": "BTC/USDT:USDT-250627-100000-C",
                "id": "BTC-250627-100000-C",
                "base": "BTC",
                "quote": "USDT",
                "settle": "USDT",
                "type": "option",
                "option": True,
                "contract": True,
                "expiry": int(dt.datetime(2025, 6, 27, tzinfo=dt.timezone.utc).timestamp() * 1000),
                "strike": 100000.0,
                "optionType": "call",
                "contractSize": 1,
                "active": True,
                "info": {},
            },
            "SOL/USDT:USDT-250627": {
                "symbol": "SOL/USDT:USDT-250627",
                "id": "SOL_FUT",
                "base": "SOL",
                "quote": "USDT",
                "settle": "USDT",
                "type": "future",
                "future": True,
                "contract": True,
                "contractSize": 1,
                "active": True,
                "info": {},
            },
        }
        self.currencies = {
            "BTC": {"id": "BTC", "precision": 8, "valueScale": 8},
            "ETH": {"id": "ETH", "precision": 6, "valueScale": 8},
            "USDT": {"id": "USDT", "precision": 2, "valueScale": 8},
            "SOL": {"id": "SOL", "precision": 4, "valueScale": 8},
        }
        self.fetch_balance = MagicMock(return_value={"total": {"USDT": 1000.0, "BTC": 0.5}, "free": {"USDT": 1000.0, "BTC": 0.4}, "used": {"USDT": 0.0, "BTC": 0.1}})
        self.fetch_ticker = MagicMock(side_effect=lambda sym: {"BTC/USDT": {"last": 50000.0}, "ETH/BTC": {"last": 0.05}, "SOL/USDT:USDT-250627": {"last": 100.0}}.get(sym, {"last": None}))
        self.fetch_positions = MagicMock(return_value=[])
        self.fetch_open_orders = MagicMock(return_value=[])
        self.fetch_closed_orders = MagicMock(return_value=[])
        self.fetch_orders = MagicMock(return_value=[])
        self.fetch_my_trades = MagicMock(return_value=[])
        self.fetch_order = MagicMock(return_value={"id": "o1", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 1, "price": 50000, "status": "open"})
        self.create_order = MagicMock(return_value={"id": "ord-1", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 0.1, "price": 50000, "status": "open", "filled": 0})
        self.cancel_order = MagicMock(return_value={"id": "ord-1", "symbol": "BTC/USDT", "status": "canceled"})
        self.edit_order = MagicMock(return_value={"id": "ord-1", "symbol": "BTC/USDT", "status": "open", "price": 49000, "amount": 0.2})
        self.set_leverage = MagicMock(return_value={"ok": True})
        self.set_margin_mode = MagicMock(return_value={"ok": True})
        self.set_position_mode = MagicMock(return_value={"ok": True})
        self.fetch_funding_rate = MagicMock(return_value={"fundingRate": 0.0001})
        self.privatePutGPositionsSwitchPosModeSync = MagicMock(return_value={"code": 0})
        self.privateGetGAccountsAccountPositions = MagicMock(return_value={"data": {"account": {"accountBalanceRv": "500", "totalUsedBalanceRv": "100"}, "positions": []}})
        self.privateGetAccountsAccountPositions = MagicMock(return_value={"data": {"account": {"accountBalanceEv": "200000000", "totalUsedBalanceEv": "50000000"}, "positions": []}})
        self.parse_position = MagicMock(side_effect=lambda raw, contract: raw)

    def currency(self, code):
        return self.currencies[code]

    def amount_to_precision(self, pair, amount):
        return str(Decimal(str(amount)))

    def price_to_precision(self, pair, price):
        return str(Decimal(str(price)))

    def microseconds(self):
        return 1700000000_000000


def _make_ccxt_broker(exchange_id="binance", config=None, api=None, has=None, options=None):
    fake_api = api or FakeCcxtBrokerAPI(exchange_id=exchange_id, has=has, options=options)
    ds = CcxtData.__new__(CcxtData)
    ds.api = fake_api
    ds.config = config or {"exchange_id": exchange_id, "apiKey": "k", "sandbox": True}
    ds.name = "ccxt"
    ds._stream = None
    ds._tzinfo = dt.timezone.utc
    ds._ensure_markets_loaded = MagicMock()
    ds.get_last_price = MagicMock(return_value=50000.0)
    ds.get_datetime = MagicMock(return_value=dt.datetime.now(dt.timezone.utc))

    def _get_market(asset, quote=None):
        from lumibot.tools.symbol_normalization import resolve_ccxt_instrument_market

        return resolve_ccxt_instrument_market(fake_api.markets, asset, quote, exchange_id=exchange_id)

    ds.get_market = _get_market
    broker = Ccxt(
        config=ds.config,
        data_source=ds,
        connect_stream=False,
    )
    return broker, fake_api, ds


class TestCcxtBroker:
    def test_init_errors_and_checkpoint_identity(self):
        assert ccxt_colored("hi", "green")
        assert _slim_ccxt_order_row({"id": "1", "info": {"posSide": "Long", "hugeBlob": "x"}})["info"] == {"posSide": "Long"}

        with pytest.raises(ValueError, match="must be of type"):
            Ccxt(config={"exchange_id": "binance"}, data_source="not-a-ds", connect_stream=False)

        broker, api, _ = _make_ccxt_broker(
            config={"exchange_id": "binance", "sandbox": False, "subaccount": "sub1", "account_id": "ACC1"}
        )
        ident = broker._order_checkpoint_account_identity()
        assert ident == {"exchange_id": "binance", "environment": "live", "subaccount": "sub1", "account_id": "ACC1"}

        # walletAddress path
        broker2, api2, _ = _make_ccxt_broker(config={"exchange_id": "hyperliquid", "walletAddress": "0xABC"})
        ident2 = broker2._order_checkpoint_account_identity()
        assert ident2["wallet_address"] == "0xabc"
        assert ident2["environment"] == "sandbox"

        # apiKey + uid fingerprint path
        broker3, api3, _ = _make_ccxt_broker(config={"exchange_id": "okx", "apiKey": "k1", "uid": "u1"})
        ident3 = broker3._order_checkpoint_account_identity()
        assert "key_fingerprint" in ident3

        # Missing key/wallet/account -> None
        broker4, api4, _ = _make_ccxt_broker(config={"exchange_id": "okx"})
        api4.apiKey = None
        assert broker4._order_checkpoint_account_identity() is None

        # Missing exchange_id -> None
        broker4.config = {}
        broker4.data_source.config = {}
        api4.id = ""
        assert broker4._order_checkpoint_account_identity() is None

    def test_assets_order_size_rules_position_side_and_clock(self):
        broker, api, _ = _make_ccxt_broker()
        spot = broker.get_asset("BTC/USDT")
        assert spot.asset_type == "crypto" and spot.symbol == "BTC"
        fut = broker.get_asset("BTC/USDT:USDT")
        assert fut.asset_type == "crypto_future" and fut.multiplier == 0.001
        opt = broker.get_asset("BTC/USDT:USDT-250627-100000-C")
        assert opt.asset_type == "option" and opt.strike == 100000 and opt.right == "CALL"

        # DECIMAL_PLACES vs TICK_SIZE
        rules = broker.get_order_size_rules("BTC/USDT")
        assert rules["min_quantity"] == Decimal("0.001")
        assert rules["quantity_step"] == Decimal("0.0001")
        assert rules["min_notional"] == Decimal("5")
        assert rules["quantity_unit"] == "base"

        api.precisionMode = ccxt.TICK_SIZE
        api.markets["BTC/USDT:USDT"]["precision"]["amount"] = 0.001
        rules_c = broker.get_order_size_rules("BTC/USDT:USDT")
        assert rules_c["min_quantity"] == Decimal("0.001")
        assert rules_c["quantity_unit"] == "contracts"
        assert rules_c["contract_size"] == Decimal("0.001")

        # _position_side variations
        assert Ccxt._position_side({"positionSide": "LONG"}) == "long"
        assert Ccxt._position_side({"info": {"posSide": "short"}}) == "short"
        assert Ccxt._position_side({"info": {"holdSide": "Long"}}) == "long"
        assert Ccxt._position_side({"info": {"positionIdx": 1}}) == "long"
        assert Ccxt._position_side({"info": {"posSide": "2"}}) == "short"
        assert Ccxt._position_side({"hedged": True, "side": "short"}) == "short"
        assert Ccxt._position_side({"hedged": True, "side": "buy"}) is None

        # Clock & margin
        assert broker.get_timestamp() == 1700000000.0
        assert broker.is_market_open() is True
        assert broker.get_time_to_open() is None
        assert broker.get_time_to_close() is None
        assert broker.get_historical_account_value() == {"hourly": None, "daily": None}

        # Leverage / margin / funding / position_mode
        assert broker.set_leverage(5, "BTC/USDT:USDT") == {"ok": True}
        assert broker.set_leverage(5, "BTC/USDT:USDT") is None  # cached
        assert broker.set_leverage(5, "BTC/USDT:USDT", params={"marginMode": "cross"}) == {"ok": True}
        assert broker.set_margin_mode("isolated", "BTC/USDT:USDT") == {"ok": True}
        assert broker.fetch_funding_rate("BTC/USDT:USDT") == {"fundingRate": 0.0001}
        assert broker.set_position_mode(True, "BTC/USDT:USDT") == {"ok": True}

    def test_phemex_contract_accounts_balances_and_derivatives(self):
        broker, api, _ = _make_ccxt_broker(exchange_id="phemex")
        assert broker.set_position_mode(True, "BTC/USDT:USDT") == {"code": 0}
        assert api.privatePutGPositionsSwitchPosModeSync.called

        api.privateGetGAccountsAccountPositions.return_value = {
            "data": {
                "account": {"accountBalanceRv": "500", "totalUsedBalanceRv": "100"},
                "positions": [{"symbol": "BTC/USDT:USDT", "contracts": 2, "side": "long", "entryPrice": 50000, "markPrice": 51000, "unrealizedPnl": 20}],
            }
        }
        api.privateGetAccountsAccountPositions.return_value = {
            "data": {
                "account": {"accountBalanceEv": "200000000", "totalUsedBalanceEv": "50000000"},
                "positions": [],
            }
        }
        cash, pos_val, equity = broker._get_balances_at_broker(Asset("USDT", asset_type="crypto"), SimpleNamespace(name="s"))
        assert cash == pytest.approx(1500.0)
        assert pos_val > 0
        assert equity == pytest.approx(cash + pos_val)

        # Cached within 1s
        res_cached = broker._phemex_contract_accounts()
        assert "USDT" in res_cached["balances"]

        # Phemex 39108 wallet not supported skips currency
        broker._contract_accounts_cache = None
        api.privateGetAccountsAccountPositions.side_effect = ccxt.ExchangeError('phemex {"code": 39108, "msg": "Currency not supported."}')
        res_skip = broker._phemex_contract_accounts()
        assert "BTC" not in res_skip["balances"]
        assert "USDT" in res_skip["balances"]

        # Non-39108 ExchangeError re-raises
        broker._contract_accounts_cache = None
        api.privateGetAccountsAccountPositions.side_effect = ccxt.ExchangeError("bad error")
        with pytest.raises(ccxt.ExchangeError):
            broker._phemex_contract_accounts()

        # Missing account balance key raises ValueError
        broker._contract_accounts_cache = None
        api.privateGetAccountsAccountPositions.side_effect = None
        api.privateGetAccountsAccountPositions.return_value = {"data": {"account": {}, "positions": []}}
        with pytest.raises(ValueError, match="omitted"):
            broker._phemex_contract_accounts()

        # Missing unrealizedPnl on open position raises ValueError
        broker._contract_accounts_cache = None
        api.privateGetAccountsAccountPositions.return_value = {
            "data": {"account": {"accountBalanceEv": "0", "totalUsedBalanceEv": "0"}, "positions": []}
        }
        api.privateGetGAccountsAccountPositions.return_value = {
            "data": {
                "account": {"accountBalanceRv": "500", "totalUsedBalanceRv": "100"},
                "positions": [{"symbol": "BTC/USDT:USDT", "contracts": 2, "unrealizedPnl": None}],
            }
        }
        with pytest.raises(ValueError, match="omitted unrealized PnL"):
            broker._get_balances_at_broker(Asset("USDT", asset_type="crypto"), SimpleNamespace(name="s"))

    def test_currency_valuation_and_positions(self):
        broker, api, _ = _make_ccxt_broker(config={"exchange_id": "binance", "margin": True})
        assert broker.is_margin_enabled() is True
        broker._fetch_balance()
        assert api.fetch_balance.call_args[0][0] == {"type": "margin"}

        # Balance rows edge cases: legacy per-currency, missing free/used derived, zero skipped
        rows = list(Ccxt._balance_rows({
            "total": {"BTC": 1, "ZERO": 0},
            "free": {"BTC": 0.6},
            "ETH": {"total": 2, "used": 0.5},
        }))
        by_cur = {r["currency"]: r for r in rows}
        assert by_cur["BTC"]["used"] == Decimal("0.4")
        assert by_cur["ETH"]["free"] == Decimal("1.5")
        assert "ZERO" not in by_cur

        # Multi-hop spot BFS: ETH -> BTC -> USDT
        assert broker._currency_value("ETH", Decimal("2"), Asset("USDT", asset_type="crypto")) == Decimal("5000.00")
        # Inverse direct pair: USDT -> BTC via BTC/USDT inverted
        assert broker._currency_value("USDT", Decimal("50000"), Asset("BTC", asset_type="crypto")) == Decimal("1")
        # Contract BFS fallback: SOL -> USDT via SOL/USDT:USDT-250627
        assert broker._currency_value("SOL", Decimal("2"), Asset("USDT", asset_type="crypto")) == Decimal("200.0")
        # USD stablecoin 1:1 fallback (when no USD market path exists)
        saved_inv = api.markets.pop("BTC/USD:BTC")
        assert broker._currency_value("USDC", Decimal("10"), Asset("USD", asset_type="forex")) == Decimal("10")
        assert broker._currency_value("USD", Decimal("10"), Asset("USDT", asset_type="crypto")) == Decimal("10")
        api.markets["BTC/USD:BTC"] = saved_inv
        # Unknown currency returns 0
        assert broker._currency_value("NOPE", Decimal("5"), Asset("USDT", asset_type="crypto")) == Decimal("0")

        # Zero ticker price raises ValueError
        api.fetch_ticker = MagicMock(return_value={"last": 0})
        with pytest.raises(ValueError, match="No usable CCXT valuation price"):
            broker._currency_value("BTC", Decimal("1"), Asset("USDT", asset_type="crypto"))

        # _fetch_derivative_positions non-phemex: secondary failure warns and continues; primary failure raises
        def pos_side(params=None):
            if params["type"] == "swap":
                return [{"symbol": "BTC/USDT:USDT", "contracts": 3, "side": "short", "entryPrice": 50000, "markPrice": 49000, "unrealizedPnl": 3, "id": "p1"}]
            raise RuntimeError("futures unavailable")

        api.fetch_positions.side_effect = pos_side
        strat = SimpleNamespace(name="S1", quote_asset=Asset("USDT", asset_type="crypto"))
        positions = broker._pull_positions(strat)
        assert any(p.asset.asset_type == "crypto_future" and p.quantity == Decimal("-3") for p in positions)
        assert any(p.asset.symbol == "BTC" for p in positions)

        # Single position pull & ambiguous multiple positions
        pos = broker._pull_position(strat, Asset("BTC/USDT:USDT", asset_type="crypto_future"))
        assert pos is not None and pos.quantity == Decimal("-3")

        api.fetch_positions.side_effect = lambda params=None: (
            [
                {"symbol": "BTC/USDT:USDT", "contracts": 1, "side": "long", "positionSide": "long", "id": "p1"},
                {"symbol": "BTC/USDT:USDT", "contracts": 2, "side": "short", "positionSide": "short", "id": "p2"},
            ]
            if params["type"] == "swap"
            else []
        )
        with pytest.raises(ValueError, match="Multiple positions"):
            broker._pull_broker_position(Asset("BTC/USDT:USDT", asset_type="crypto_future"))
        assert broker._pull_broker_position(Asset("BTC/USDT:USDT", asset_type="crypto_future"), position_side="short")["id"] == "p2"

        # Primary fetch_positions failure raises
        api.fetch_positions.side_effect = RuntimeError("swap fail")
        with pytest.raises(RuntimeError, match="swap fail"):
            broker._fetch_derivative_positions()

        # SIGNIFICANT_DIGITS precision mode
        api.precisionMode = ccxt.SIGNIFICANT_DIGITS
        spot_pos = broker._parse_broker_position({"currency": "BTC", "total": 1, "free": 1, "used": 0}, "S1")
        assert spot_pos.asset.precision is None

    def test_order_normalization_parsing_status_and_trades(self):
        broker, api, _ = _make_ccxt_broker()
        assert Ccxt._normalize_ccxt_order_response("not-dict") == "not-dict"
        raw = {
            "id": None,
            "symbol": "BTC/USDT",
            "side": "buy",
            "type": "limit",
            "price": 49000,
            "status": None,
            "amount": None,
            "filled": None,
            "average": None,
            "info": {
                "algo_order_id": "alg-77",
                "trigger_price": 49500,
                "algo_status": "FILLED",
                "quantity": 0.5,
                "total_executed_quantity": 0.5,
                "average_executed_price": 49100,
                "reduceOnly": True,
            },
            "timestamp": 1700000000000,
            "lastTradeTimestamp": 1700000005000,
        }
        parsed = broker._parse_broker_order(raw, "S1")
        assert parsed.identifier == "alg-77"
        assert parsed.order_type == "stop_limit"
        assert parsed.status == "fill"
        assert parsed.filled_quantity == Decimal("0.5")
        assert parsed.avg_fill_price == 49100
        assert parsed.reduce_only is True

        # _is_trigger_order variations
        assert Ccxt._is_trigger_order(None) is False
        assert Ccxt._is_trigger_order(SimpleNamespace(order_type="stop")) is True
        assert Ccxt._is_trigger_order(SimpleNamespace(order_type="limit", stop_price=10)) is True
        assert Ccxt._is_trigger_order(SimpleNamespace(order_type="limit", stop_price=None, custom_params={"trigger": True})) is True
        assert Ccxt._is_trigger_order(SimpleNamespace(order_type="limit", stop_price=None, custom_params={}, _raw={"triggerPrice": 5})) is True
        assert Ccxt._is_trigger_order(SimpleNamespace(order_type="limit", stop_price=None, custom_params={}, _raw={"info": {"algo_type": "STOP"}})) is True
        assert Ccxt._is_trigger_order(SimpleNamespace(order_type="market", stop_price=None, custom_params={}, _raw={})) is False

        # _infer_closed_filled & _unified_order_status
        assert Ccxt._unified_order_status({"status": "closed", "remaining": 0, "amount": 2}) == "fill"
        assert Ccxt._unified_order_status({"status": "closed", "cost": 100, "price": 50}) == "fill"
        assert Ccxt._unified_order_status({"status": "closed", "cost": 100, "price": 50, "amount": 2}) == "fill"
        assert Ccxt._unified_order_status({"status": "closed", "filled": 0}) == "canceled"
        assert Ccxt._unified_order_status({"status": "closed"}) == "closed"
        assert Ccxt._unified_order_status({"status": None}) == "new"

        # _trades_to_closed_order_rows
        rows = Ccxt._trades_to_closed_order_rows([
            "skip-me",
            {"id": None, "order": None},
            {"order": "o1", "symbol": "BTC/USDT", "side": "buy", "amount": 1, "price": 100, "timestamp": 2000, "fee": {"cost": 0.1}},
            {"order": "o1", "symbol": "BTC/USDT", "side": "buy", "amount": 3, "price": 120, "timestamp": 1000, "cost": 360},
        ])
        assert len(rows) == 1
        assert rows[0]["filled"] == 4.0
        assert rows[0]["average"] == pytest.approx(115.0)
        assert rows[0]["timestamp"] == 1000
        assert rows[0]["lastTradeTimestamp"] == 2000

    def test_pull_orders_scoped_trigger_fallback_and_phemex_stream(self):
        broker, api, _ = _make_ccxt_broker(exchange_id="okx")
        api.fetch_open_orders.side_effect = [
            [{"id": "o1", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 1, "price": 50000, "status": "open"}],
            [{"id": "o2", "symbol": "BTC/USDT", "side": "sell", "type": "market", "amount": 1, "triggerPrice": 48000, "status": "open"}],
            RuntimeError("swap fail"),
            RuntimeError("future fail"),
            RuntimeError("option fail"),
        ]
        orders = broker._pull_broker_all_orders()
        assert {o["id"] for o in orders} == {"o1", "o2"}

        # Scoped order read markets (exact + base expansion + unknown raises + reset None)
        broker.set_order_read_markets(["BTC/USDT", "SOL"])
        assert "BTC/USDT" in broker._order_read_markets
        assert "SOL/USDT:USDT-250627" in broker._order_read_markets
        with pytest.raises(ValueError, match="has no market"):
            broker.set_order_read_markets(["UNKNOWN_COIN"])

        # Closed order fallbacks: fetchClosedOrders -> fetchOrders -> fetchMyTrades -> []
        broker.set_closed_order_read_window(7)
        api.fetch_closed_orders.return_value = [{"id": "c1", "symbol": "BTC/USDT", "side": "buy", "amount": 1, "filled": 1, "price": 50000, "status": "closed"}]
        assert len(broker._recent_closed_order_rows()) >= 1

        api.has["fetchClosedOrders"] = False
        api.fetch_orders.return_value = [{"id": "c2", "status": "closed"}, {"id": "open1", "status": "open"}]
        assert [r["id"] for r in broker._fetch_closed_orders_with_fallback("BTC/USDT")] == ["c2"]

        api.has["fetchOrders"] = False
        api.fetch_my_trades.return_value = [{"order": "t1", "symbol": "BTC/USDT", "side": "buy", "amount": 1, "price": 100}]
        assert [r["id"] for r in broker._fetch_closed_orders_with_fallback()] == ["t1"]

        api.has["fetchMyTrades"] = False
        assert broker._fetch_closed_orders_with_fallback() == []

        # _pull_all_orders dedupes open + recent closed
        broker.set_order_read_markets(["BTC/USDT"])
        api.has["fetchClosedOrders"] = True
        api.fetch_open_orders.side_effect = None
        api.fetch_open_orders.return_value = [{"id": "o1", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 1, "price": 50000, "status": "open"}]
        api.fetch_closed_orders.return_value = [
            {"id": "o1", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 1, "price": 50000, "status": "open"},
            {"id": "c1", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 1, "filled": 1, "price": 50000, "status": "closed"},
        ]
        all_parsed = broker._pull_all_orders("S1", None)
        assert {o.identifier for o in all_parsed} == {"o1", "c1"}

        # Binance rate-limit sleep & KuCoin margin param
        bin_broker, bin_api, _ = _make_ccxt_broker(exchange_id="binance")
        bin_broker.sleep = MagicMock()
        bin_broker.fetch_open_orders_last_request_time = dt.datetime.now()
        bin_broker._pull_broker_all_orders()
        assert bin_broker.sleep.called

        kc_broker, kc_api, _ = _make_ccxt_broker(exchange_id="kucoin", config={"exchange_id": "kucoin", "margin": True})
        kc_broker._pull_broker_closed_orders()
        assert kc_api.fetch_closed_orders.call_args[1]["params"]["tradeType"] == "MARGIN_TRADE"

        # Phemex missing symbol handling + bootstrap + stream disconnect
        ph_broker, ph_api, _ = _make_ccxt_broker(exchange_id="phemex")
        assert Ccxt._is_phemex_missing_symbol_error(Exception('{"code":10500,"msg":"Failed to find symbol"}')) is True
        assert Ccxt._is_phemex_missing_symbol_error(ccxt.BadSymbol("bad")) is True
        assert Ccxt._is_phemex_missing_symbol_error(RuntimeError("other")) is False

        # Multi-symbol skips 10500; all fail raises first
        ph_api.fetch_open_orders.side_effect = [
            ccxt.BadSymbol("delisted"),
            [{"id": "p1", "symbol": "BTC/USDT", "status": "open"}],
        ]
        assert len(ph_broker._fetch_phemex_open_orders(["BAD/USDT", "BTC/USDT"])) == 1
        ph_api.fetch_open_orders.side_effect = [ccxt.BadSymbol("a"), ccxt.BadSymbol("b")]
        with pytest.raises(ccxt.BadSymbol):
            ph_broker._fetch_phemex_open_orders(["A", "B"])

        # Phemex stream bootstrap + disconnect
        ph_broker.stream = MagicMock()
        ph_api.fetch_open_orders.side_effect = lambda sym: (
            [{"id": f"ps-{sym}", "symbol": sym, "status": "open", "side": "buy", "amount": 1}]
            if sym in ("BTC/USDT", "BTC/USDT:USDT", "BTC/USD:BTC")
            else []
        )
        stream_rows = ph_broker._pull_broker_all_orders()
        assert len(stream_rows) == 3
        assert ph_broker._orders_bootstrapped is True
        ph_broker._on_ccxt_stream_disconnect()
        assert ph_broker._orders_bootstrapped is False

        # Phemex _pull_broker_order unknown raises ValueError
        with pytest.raises(ValueError, match="requires a known order market"):
            ph_broker._pull_broker_order("unknown-id")
        # Known in _stream_orders returns cached
        assert ph_broker._pull_broker_order("ps-BTC/USDT")["id"] == "ps-BTC/USDT"

    def test_submit_modify_cancel_and_observations(self):
        broker, api, _ = _make_ccxt_broker(exchange_id="modetrade")
        # supports_order for trailing stop
        assert broker.supports_order(order_type="trailing_stop").mode == ORDER_NATIVE
        api.has["createTrailingPercentOrder"] = False
        api.has["createTrailingAmountOrder"] = False
        assert broker.supports_order(order_type="trailing_stop").mode == ORDER_UNSUPPORTED
        assert broker.supports_order(order_type="market").mode == ORDER_NATIVE

        # Unsupported order class & invalid qty & unsupported trailing
        usdt = Asset("USDT", asset_type="crypto")
        bad_cls = Order(
            "S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy",
            order_class="bracket", secondary_limit_price=Decimal("60000"), secondary_stop_price=Decimal("40000"),
            quote=usdt,
        )
        assert broker._submit_order(bad_cls).status == "error"
        bad_qty = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("0"), "buy", quote=usdt)
        assert broker._submit_order(bad_qty).status == "error"
        bad_trail = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", order_type="trailing_stop", trail_percent=1.0, quote=usdt)
        assert broker._submit_order(bad_trail).status == "error"

        # Valid trailing percent & amount
        api.has["createTrailingPercentOrder"] = True
        api.has["createTrailingAmountOrder"] = True
        t_ord = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("0.1"), "buy", order_type="trailing_stop", trail_percent=2.0, quote=Asset("USDT", asset_type="crypto"))
        broker._submit_order(t_ord)
        assert api.create_order.call_args[1]["params"]["trailingPercent"] == "2.0"

        # Limit order price/cost bounds violation
        low_ord = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("0.00001"), "buy", limit_price=Decimal("10"), quote=Asset("USDT", asset_type="crypto"))
        assert broker._submit_order(low_ord).status == "error"

        # Contract order with leverage, position_side, reduce_only, stop_price, createMarketBuyOrderRequiresPrice
        api.options["createMarketBuyOrderRequiresPrice"] = True
        fut_asset = Asset("BTC/USDT:USDT", asset_type="crypto_future", leverage=5)
        f_ord = Order(
            "S1", fut_asset, Decimal("1"), "sell", order_type="stop_limit",
            limit_price=Decimal("50000"), stop_price=Decimal("50500"),
            time_in_force="gtc", position_side="long", quote=Asset("USDT", asset_type="crypto"),
        )
        api.create_order.return_value = {"id": "f1", "symbol": "BTC/USDT:USDT", "side": "sell", "type": "limit", "amount": 1, "price": 50000, "status": "open", "filled": 0}
        broker._submit_order(f_ord)
        assert f_ord.identifier == "f1"
        assert api.create_order.call_args[1]["params"]["reduceOnly"] is True

        # Response missing id -> status unknown
        api.create_order.return_value = {"id": None, "status": "open"}
        u_ord = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("0.1"), "buy", quote=Asset("USDT", asset_type="crypto"))
        broker._submit_order(u_ord)
        assert u_ord.status == "unknown"

        # NetworkError after submission_started -> status unknown
        api.create_order.side_effect = ccxt.NetworkError("timeout")
        n_ord = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("0.1"), "buy", quote=Asset("USDT", asset_type="crypto"))
        broker._submit_order(n_ord)
        assert n_ord.status == "unknown"
        api.create_order.side_effect = None

        # Modify order (modetrade trigger + editOrder False + invalid qty + inactive)
        broker._modify_order(f_ord, limit_price=Decimal("49900"), stop_price=Decimal("50400"), quantity=Decimal("2"))
        assert f_ord.limit_price == Decimal("49900")
        assert f_ord.stop_price == Decimal("50400")
        assert f_ord.quantity == Decimal("2")
        assert api.edit_order.call_args[1]["params"]["trigger"] is True

        with pytest.raises(ValueError, match="must be positive"):
            broker._modify_order(f_ord, quantity=0)
        api.has["editOrder"] = False
        with pytest.raises(NotImplementedError):
            broker._modify_order(f_ord, limit_price=Decimal("49800"))

        # Cancel order (modetrade trigger) & cancel_open_orders
        api.cancel_order.return_value = {"id": "f1", "status": "canceled"}
        broker.cancel_order(f_ord)
        assert f_ord.is_canceled()
        assert broker._modify_order(f_ord, limit_price=Decimal("100")) is None  # inactive

        # Phemex 20004 position mode retry
        ph_broker, ph_api, _ = _make_ccxt_broker(exchange_id="phemex")
        p_ord = Order("S1", Asset("BTC/USDT:USDT", asset_type="crypto_future"), Decimal("1"), "buy", identifier="pm1")
        ph_api.cancel_order.side_effect = [
            ccxt.ExchangeError('{"code": 20004, "msg": "TE_ERR_INCONSISTENT_POS_MODE"}'),
            {"id": "pm1", "status": "canceled"},
        ]
        ph_broker.cancel_order(p_ord)
        assert p_ord.position_side == "long"

        # Reverse retry (Long -> Merged)
        p_ord2 = Order("S1", Asset("BTC/USDT:USDT", asset_type="crypto_future"), Decimal("1"), "buy", identifier="pm2", position_side="long")
        ph_api.cancel_order.side_effect = [
            ccxt.ExchangeError("TE_ERR_INCONSISTENT_POS_MODE"),
            {"id": "pm2", "status": "canceled"},
        ]
        ph_broker.cancel_order(p_ord2)
        assert p_ord2.position_side is None

        # Observations: partial fill, full fill (normal + inverse), fees (cumFeeRv + cumFeeEv), expired, rejected
        obs_ord = Order("S1", Asset("BTC/USDT:USDT", asset_type="crypto_future", multiplier=0.001), Decimal("2"), "buy", identifier="ob1")
        obs_ord.pair = "BTC/USDT:USDT"
        ph_broker._apply_ccxt_order_observation(obs_ord, {"id": "ob1", "status": "open", "filled": 1, "cost": 0, "average": 50000, "info": {"cumFeeRv": "0.05", "feeCurrency": "USDT"}})
        assert obs_ord.status == "partial_fill"
        assert obs_ord.fees == [{"currency": "USDT", "cost": 0.05}]

        ph_broker._apply_ccxt_order_observation(obs_ord, {"id": "ob1", "status": "closed", "filled": 2, "cost": 102, "average": 51000, "info": {"cumFeeEv": "1000000", "feeCurrency": "USDT"}})
        assert obs_ord.is_filled()
        # Regression ignored
        assert ph_broker._apply_ccxt_order_observation(obs_ord, {"id": "ob1", "status": "open", "filled": 1}) is False

        # Inverse contract fill + missing cost error + bad delta cost error
        inv_ord = Order("S1", Asset("BTC/USD:BTC", asset_type="crypto_future", multiplier=1), Decimal("100"), "buy", identifier="inv1")
        inv_ord.pair = "BTC/USD:BTC"
        with pytest.raises(ValueError, match="omitted price"):
            ph_broker._apply_ccxt_order_observation(inv_ord, {"id": "inv1", "status": "closed", "filled": 100})
        ph_broker._apply_ccxt_order_observation(inv_ord, {"id": "inv1", "status": "closed", "filled": 100, "average": 50000})
        assert inv_ord.is_filled()

        # Expired & rejected & _on_ccxt_orders & _on_ccxt_balance & _flatten_order
        exp_ord = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", identifier="ex1", quote=usdt)
        ph_broker._apply_ccxt_order_observation(exp_ord, {"id": "ex1", "status": "expired", "filled": 0})
        assert exp_ord.status == Order.OrderStatus.EXPIRED
        assert ph_broker._flatten_order(exp_ord) == []

        rej_ord = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", identifier="rj1", quote=usdt)
        ph_broker._apply_ccxt_order_observation(rej_ord, {"id": "rj1", "status": "rejected", "error": "nope"})
        assert rej_ord.status == "error"

        # _on_ccxt_orders matching clientOrderId, snapshot clearing, terminal pruning > 1000
        pend = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", quote=usdt)
        ph_broker._pending_client_orders["cli-9"] = pend
        ph_broker._on_ccxt_orders([{"id": None}, {"id": "ws1", "clientOrderId": "cli-9", "status": "open", "filled": 0}], {"type": "spot"}, snapshot=True)
        assert pend.identifier == "ws1"
        ph_broker._on_ccxt_balance({"USDT": 100})
        assert ph_broker._contract_accounts_cache is None

    def test_extra_ccxt_branches_streams_leverage_and_cancel_open(self, monkeypatch):
        usdt = Asset("USDT", asset_type="crypto")

        # 1. Default data_source creation in Ccxt.__init__ (mocking CcxtData.__init__)
        fake_api = FakeCcxtBrokerAPI("binance")

        def _fake_ccxt_data_init(self, config, max_workers=20, chunk_size=100, **kwargs):
            self.api = fake_api
            self.config = config
            self.name = "ccxt"
            self._stream = None
            self._tzinfo = dt.timezone.utc
            self._ensure_markets_loaded = MagicMock()

        with monkeypatch.context() as mp:
            mp.setattr(CcxtData, "__init__", _fake_ccxt_data_init)
            b_def = Ccxt(config={"exchange_id": "binance"}, data_source=None, connect_stream=False)
            assert b_def.api is fake_api

        # 2. _pull_broker_positions when has["fetchPositions"] is None (class-level override vs base Exchange)
        class OverrideFetchPositionsAPI(FakeCcxtBrokerAPI):
            def fetch_positions(self, params=None):
                self._fp_called = True
                return []

        ov_api = OverrideFetchPositionsAPI("okx")
        del ov_api.fetch_positions  # expose class-level method to type(api) check
        ov_api.has["fetchPositions"] = None
        broker, api, ds = _make_ccxt_broker("okx", api=ov_api)
        broker._pull_broker_positions()
        assert getattr(ov_api, "_fp_called", False) is True

        # 3. _pull_broker_order: tracked order via fetch_order (modetrade trigger) & generic fallback
        mt_broker, mt_api, _ = _make_ccxt_broker("modetrade")
        tr_ord = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", order_type="stop", stop_price=Decimal("40000"), identifier="mt-1", quote=usdt)
        mt_broker._submitted_orders["mt-1"] = tr_ord
        mt_broker._pull_broker_order("mt-1")
        assert mt_api.fetch_order.call_args[1]["params"]["trigger"] is True

        mt_api.has["fetchOrder"] = False
        mt_api.fetch_open_orders.return_value = [{"id": "mt-open", "status": "open"}]
        mt_api.fetch_closed_orders.return_value = [{"id": "mt-closed", "status": "closed"}]
        assert mt_broker._pull_broker_order("mt-closed")["id"] == "mt-closed"

        # 4. Scoped generic open orders, trigger failure caught, closed order error caught, set_order_read_markets(None)
        mt_broker.set_order_read_markets(["BTC/USDT:USDT"])
        mt_broker.set_closed_order_read_window(3)
        mt_api.fetch_closed_orders.side_effect = RuntimeError("hist err")
        assert mt_broker._recent_closed_order_rows() == []
        mt_api.fetch_open_orders.side_effect = [[{"id": "o1"}], RuntimeError("trigger err")]
        mt_api.has["fetchTriggerOrders"] = True
        assert len(mt_broker._pull_broker_all_orders()) == 1
        mt_broker.set_order_read_markets(None)
        assert mt_broker._order_read_markets is None

        # 5. Phemex scoped read, no-stream read, bootstrap error clearing buffer, generic stream subscribe
        ph_broker, ph_api, _ = _make_ccxt_broker("phemex")
        ph_broker.set_order_read_markets(["BTC/USDT"])
        ph_api.fetch_open_orders.return_value = [{"id": "ph-1", "symbol": "BTC/USDT", "status": "open"}]
        assert len(ph_broker._pull_broker_all_orders()) == 1
        ph_broker.set_order_read_markets(None)
        ph_broker.stream = None
        assert len(ph_broker._pull_broker_all_orders()) >= 1

        ph_api.fetch_open_orders.side_effect = RuntimeError("boot fail")
        with pytest.raises(RuntimeError, match="boot fail"):
            ph_broker._bootstrap_phemex_orders()
        assert ph_broker._rest_order_buffer is None

        # Generic stream subscribe when stream & apiKey set + kucoin margin open orders
        kc_broker, kc_api, _ = _make_ccxt_broker("kucoin", config={"exchange_id": "kucoin", "margin": True})
        kc_broker.stream = MagicMock()
        kc_broker._pull_broker_all_orders()
        assert kc_broker.stream.subscribe.called
        assert kc_api.fetch_open_orders.call_args[1]["params"]["tradeType"] == "MARGIN_TRADE"

        # 6. _submit_order: trailing_price, get_market ValueError, okx posSide, phemex native TIF, queued stream order, post-accept error
        okx_broker, okx_api, okx_ds = _make_ccxt_broker("okx")
        o_trail_amt = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("0.1"), "buy", order_type="trailing_stop", trail_price=Decimal("50"), quote=usdt)
        okx_broker._submit_order(o_trail_amt)
        assert okx_api.create_order.call_args[1]["params"]["trailingAmount"] == "50"

        o_bad_mkt = Order("S1", Asset("NOPE", asset_type="crypto"), Decimal("1"), "buy", quote=usdt)
        assert okx_broker._submit_order(o_bad_mkt).status == "error"

        o_okx_hedged = Order("S1", Asset("BTC/USDT:USDT", asset_type="crypto_future", leverage=3), Decimal("1"), "buy", position_side="long", quote=usdt)
        okx_api.create_order.return_value = {"id": "okx-1", "symbol": "BTC/USDT:USDT", "status": "open", "filled": 0}
        okx_broker._stream_orders["okx-1"] = {"id": "okx-1", "symbol": "BTC/USDT:USDT", "status": "canceled", "filled": 0}
        okx_broker._submit_order(o_okx_hedged)
        assert okx_api.create_order.call_args[1]["params"]["posSide"] == "long"
        assert o_okx_hedged.is_canceled()

        # _apply_asset_leverage branches: reduce_only, leverage<=1, cached, error caught
        okx_broker._apply_asset_leverage(Asset("BTC/USDT:USDT", asset_type="crypto_future", leverage=3), "BTC/USDT:USDT", reduce_only=True)
        okx_broker._apply_asset_leverage(Asset("BTC/USDT:USDT", asset_type="crypto_future", leverage=1), "BTC/USDT:USDT")
        okx_broker._apply_asset_leverage(Asset("BTC/USDT:USDT", asset_type="crypto_future", leverage=3), "BTC/USDT:USDT")  # cached
        okx_api.set_leverage.side_effect = RuntimeError("lev fail")
        okx_broker._apply_asset_leverage(Asset("BTC/USDT:USDT", asset_type="crypto_future", leverage=10), "BTC/USDT:USDT")

        # create_order_args: market buy requires price -> None raises ValueError
        okx_api.options["createMarketBuyOrderRequiresPrice"] = True
        okx_ds.get_last_price.return_value = None
        m_buy = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", quote=usdt)
        with pytest.raises(ValueError, match="price is required"):
            okx_broker.create_order_args(m_buy)

        # Accepted order whose observation raises preserves accepted raw & marks unknown
        okx_api.options["createMarketBuyOrderRequiresPrice"] = False
        okx_api.create_order.return_value = {"id": "bad-obs", "status": "closed", "filled": 1}  # missing cost/price raises
        o_acc_err = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", quote=usdt)
        okx_broker._submit_order(o_acc_err)
        assert o_acc_err.error_message and "Accepted order observation" in o_acc_err.error_message

        # _position_request_params for phemex, okx, other & cancel_open_orders
        assert okx_broker._position_request_params(o_okx_hedged) == {"posSide": "long"}
        assert ph_broker._position_request_params(o_okx_hedged) == {"posSide": "Long"}
        assert mt_broker._position_request_params(o_okx_hedged) == {}
        o_act = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", identifier="act-1", status="open", quote=usdt)
        okx_api.cancel_order.return_value = {"id": "act-1", "status": "canceled"}
        okx_broker.cancel_open_orders(SimpleNamespace(name="S1"), orders=[o_act])
        assert o_act.is_canceled()

        # Stream lifecycle helpers + wait wrappers + _apply_direct_order_observation
        okx_broker.wait_for_orders_registration = MagicMock(return_value="reg")
        okx_broker.wait_for_orders_execution = MagicMock(return_value="exec")
        assert okx_broker.wait_for_order_registrations([]) == "reg"
        assert okx_broker.wait_for_order_executions([]) == "exec"
        stream_obj = okx_broker._get_stream_object()
        assert stream_obj is okx_ds._stream
        okx_broker.stream = MagicMock()
        okx_broker._launch_stream()
        okx_broker._run_stream()
        assert okx_broker.stream.start.called

        # _on_ccxt_orders: buffering, stale open after closed, filled regression, terminal cache cap > 1000
        okx_broker._rest_order_buffer = []
        closed_local = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", identifier="cl-1", quote=usdt)
        closed_local._closed_event.set()
        okx_broker._submitted_orders["cl-1"] = closed_local
        okx_broker._stream_orders["reg-1"] = {"id": "reg-1", "status": "open", "filled": 5}
        okx_broker._on_ccxt_orders(
            [{"id": "cl-1", "status": "open"}, {"id": "reg-1", "status": "open", "filled": 2}],
            {"type": "spot"},
        )
        assert len(okx_broker._rest_order_buffer) == 1
        assert okx_broker._stream_orders["reg-1"]["filled"] == 5
        okx_broker._rest_order_buffer = None

        # Exceed 1000 terminal entries
        bulk = [{"id": f"term-{i}", "status": "canceled"} for i in range(1005)]
        okx_broker._on_ccxt_orders(bulk, {"type": "spot"})
        assert len(okx_broker._stream_orders) <= 1002

        # _apply_ccxt_order_observation: delta_cost <= 0 raises, direct observation wrapper, open while unprocessed
        bad_dc = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("2"), "buy", identifier="dc-1", quote=usdt)
        okx_broker._apply_ccxt_order_observation(bad_dc, {"id": "dc-1", "status": "open", "filled": 1, "cost": 100})
        with pytest.raises(ValueError, match="invalid cumulative cost"):
            okx_broker._apply_ccxt_order_observation(bad_dc, {"id": "dc-1", "status": "closed", "filled": 2, "cost": 50})

        unp = Order("S1", Asset("BTC", asset_type="crypto"), Decimal("1"), "buy", identifier="unp-1", status="unprocessed", quote=usdt)
        unp._new_event.set()
        matched = SimpleNamespace(_raw={"id": "unp-1", "status": "open", "filled": 0})
        assert okx_broker._apply_direct_order_observation(unp, matched) is True


# =============================================================================
# 6. lumibot/brokers/tradier.py
# =============================================================================


class FakeTradierComponent:
    def __init__(self):
        self.AUTH_TOKEN = "initial-token"
        self.REQUESTS_HEADERS = {"Authorization": "Bearer initial-token"}
        self.request = MagicMock(return_value={})


class FakeTradierClient:
    def __init__(self):
        self.AUTH_TOKEN = "initial-token"
        self.account = FakeTradierComponent()
        self.account.ACCOUNT_HISTORY_ENDPOINT = "v1/accounts/VA123/history"
        self.account.date2str = lambda d: d.isoformat() if d is not None else None
        self.account.get_account_balance = MagicMock(
            return_value=pd.DataFrame([{"total_equity": 10000.0, "total_cash": 4000.0}])
        )
        self.account.get_positions = MagicMock(return_value=pd.DataFrame())

        self.orders = FakeTradierComponent()
        self.orders.order = MagicMock(return_value={"id": 101, "status": "ok"})
        self.orders.order_option = MagicMock(return_value={"id": 102, "status": "ok"})
        self.orders.advanced_order = MagicMock(return_value={"id": 103, "status": "ok"})
        self.orders.multileg_order = MagicMock(return_value={"id": 104, "status": "ok"})
        self.orders.cancel = MagicMock(return_value={"id": 101, "status": "ok"})
        self.orders.modify = MagicMock(return_value={"id": 101, "status": "ok"})
        self.orders.get_order = MagicMock(return_value=pd.DataFrame([{"id": 101, "status": "open", "price": 10.123}]))
        self.orders.get_orders = MagicMock(return_value=pd.DataFrame())

        self.market = FakeTradierComponent()


def _make_tradier_broker(monkeypatch, *, config=None, access_token="tok-1234567890", account_number="VA123", paper=True):
    fake_client = FakeTradierClient()
    fake_ds = SimpleNamespace(
        api_key=access_token,
        tradier=FakeTradierClient(),
        SOURCE="TRADIER",
        name="tradier",
        get_datetime=lambda: dt.datetime.now(dt.timezone.utc),
    )
    monkeypatch.setattr("lumibot.brokers.tradier._get_tradier_class", lambda: (lambda acc, tok, p: fake_client))
    if config is not None:
        broker = Tradier(config=config, connect_stream=False, data_source=fake_ds)
    else:
        broker = Tradier(
            account_number=account_number,
            access_token=access_token,
            paper=paper,
            connect_stream=False,
            data_source=fake_ds,
        )
    return broker, fake_client, fake_ds


class TestTradierBroker:
    def test_module_helpers_and_oauth_utils(self, monkeypatch, tmp_path):
        assert tradier_colored("ok", "green")
        opt = _tradier_option_asset("SPXW250620C05500000")
        assert opt.symbol == "SPX" and opt.asset_type == Asset.AssetType.OPTION
        occ = _create_options_symbol("AAPL", dt.date(2025, 6, 20), "CALL", 200)
        assert occ.startswith("AAPL")

        monkeypatch.setenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", "true")
        assert _botspot_force_broker_token_refresh() is True
        monkeypatch.delenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", raising=False)
        assert _botspot_force_broker_token_refresh() is False

        # Base64url encode/decode
        with pytest.raises(ValueError):
            Tradier._decode_base64url_json("")
        encoded = Tradier._encode_base64url_json({"access_token": "abc", "expires_in": 3600})
        assert Tradier._decode_base64url_json(encoded)["access_token"] == "abc"

        # Token file loading (direct, wrapped, invalid)
        f1 = tmp_path / "t1.json"
        f1.write_text(json.dumps({"token": {"access_token": "tok1", "refresh_token": "ref1"}}))
        assert Tradier._load_token_json_from_path(f1)["access_token"] == "tok1"
        f2 = tmp_path / "t2.json"
        f2.write_text(json.dumps(["bad"]))
        with pytest.raises(ValueError, match="JSON object"):
            Tradier._load_token_json_from_path(f2)

        # Strip external secrets & atomic write
        stripped = Tradier._strip_external_oauth_token({"access_token": "a", "refresh_token": "r", "id_token": "i"})
        assert stripped == {"access_token": "a"}
        out_f = tmp_path / "sub" / "tok.json"
        Tradier._write_json_file_atomic(out_f, {"k": "v"})
        assert json.loads(out_f.read_text()) == {"k": "v"}

        # Auth & transient error detectors
        assert Tradier._is_auth_error(RuntimeError("Error: 401 - unauthorized")) is True
        assert Tradier._is_auth_error(RuntimeError("401 unauthorized")) is True
        assert Tradier._is_auth_error(RuntimeError("too many 401 error responses")) is True
        assert Tradier._is_auth_error(RuntimeError("500 internal")) is False
        assert Tradier._is_transient_broker_read_error(RuntimeError("status code: 503")) is True
        assert Tradier._is_transient_broker_read_error(RuntimeError("Internal Server Error")) is True
        assert Tradier._is_transient_broker_read_error(RuntimeError("400 bad request")) is False

    def test_init_validation_and_oauth_refresh_flows(self, monkeypatch, tmp_path):
        # Both config and explicit keys
        with pytest.raises(Exception, match="provided both"):
            Tradier(config={"ACCESS_TOKEN": "a", "ACCOUNT_NUMBER": "1", "PAPER": True}, access_token="a")
        with pytest.raises(Exception, match="ACCESS_TOKEN"):
            Tradier(config={"ACCOUNT_NUMBER": "1", "PAPER": True})
        with pytest.raises(Exception, match="ACCOUNT_NUMBER"):
            Tradier(config={"ACCESS_TOKEN": "a", "PAPER": True})
        with pytest.raises(Exception, match="PAPER"):
            Tradier(config={"ACCESS_TOKEN": "a", "ACCOUNT_NUMBER": "1"})
        with pytest.raises(Exception, match="Please provide a config"):
            Tradier()

        # OAuth auto mode: refresh on 401 & proactive refresh & rotation persistence
        tok_path = tmp_path / "tradier_token.json"
        rot_path = tmp_path / "rotation.json"
        expired_issued = int((time.time() - 7200) * 1000)
        tok_path.write_text(json.dumps({
            "access_token": "old-tok",
            "refresh_token": "ref-1",
            "issued_at": expired_issued,
            "expires_in": 3600,
        }))
        monkeypatch.setenv("TRADIER_OAUTH_CLIENT_ID", "cid")
        monkeypatch.setenv("TRADIER_OAUTH_CLIENT_SECRET", "csec")
        monkeypatch.setenv("BOTSPOT_TRADIER_TOKEN_ROTATION_PATH", str(rot_path))
        monkeypatch.setenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", "1")

        fake_resp = MagicMock(ok=True)
        fake_resp.json.return_value = {"access_token": "new-tok", "refresh_token": "ref-2", "expires_in": 7200}
        monkeypatch.setattr(requests, "post", lambda *a, **kw: fake_resp)

        broker, client, ds = _make_tradier_broker(
            monkeypatch,
            config={
                "ACCESS_TOKEN": None,
                "ACCOUNT_NUMBER": "VA123",
                "PAPER": True,
                "TRADIER_TOKEN_PATH": str(tok_path),
            },
        )
        assert broker._tradier_access_token == "new-tok"
        assert client.account.REQUESTS_HEADERS["Authorization"] == "Bearer new-tok"
        assert json.loads(rot_path.read_text())["TRADIER_ACCESS_TOKEN"] == "new-tok"
        assert broker._order_checkpoint_account_identity() == {"account_number": "VA123", "environment": "paper"}

        # Test wrapped 401 retry on component.request
        calls = {"n": 0}
        orig_inner = MagicMock(side_effect=[RuntimeError("Error: 401 - expired"), {"ok": True}])
        comp = FakeTradierComponent()
        comp.request = orig_inner
        broker.tradier.market = comp
        broker._install_oauth_refresh_hooks()
        assert comp.request() == {"ok": True}
        assert orig_inner.call_count == 2

        # External refresh mode: strips refresh token and reloads when file changes
        monkeypatch.delenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", raising=False)
        monkeypatch.delenv("BOTSPOT_TRADIER_TOKEN_ROTATION_PATH", raising=False)
        ext_path = tmp_path / "ext_tok.json"
        ext_path.write_text(json.dumps({"access_token": "ext-1", "refresh_token": "secret-r"}))
        broker_ext, client_ext, _ = _make_tradier_broker(
            monkeypatch,
            config={
                "ACCESS_TOKEN": "ext-1",
                "ACCOUNT_NUMBER": "VA999",
                "PAPER": False,
                "TRADIER_TOKEN_PATH": str(ext_path),
                "LUMIBOT_OAUTH_REFRESH_MODE": "external",
            },
        )
        assert broker_ext._oauth_refresh_token is None
        assert broker_ext._refresh_oauth_token(force=True) is False
        assert broker_ext._order_checkpoint_account_identity() == {"account_number": "VA999", "environment": "live"}

        # Touch/update external file and trigger reload on 401
        ext_path.write_text(json.dumps({"access_token": "ext-2-updated-longer"}))
        assert broker_ext._reload_oauth_token_from_path_if_changed() is True
        assert broker_ext._tradier_access_token == "ext-2-updated-longer"

        # Refresh failure branches (non-ok, non-JSON, missing access_token, exception)
        monkeypatch.setattr(requests, "post", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("net")))
        assert broker._refresh_oauth_token(force=True) is False
        monkeypatch.setattr(requests, "post", lambda *a, **kw: MagicMock(ok=False, status_code=400, text="bad"))
        assert broker._refresh_oauth_token(force=True) is False
        bad_json_resp = MagicMock(ok=True)
        bad_json_resp.json.side_effect = ValueError("not json")
        monkeypatch.setattr(requests, "post", lambda *a, **kw: bad_json_resp)
        assert broker._refresh_oauth_token(force=True) is False
        no_tok_resp = MagicMock(ok=True)
        no_tok_resp.json.return_value = {"expires_in": 100}
        monkeypatch.setattr(requests, "post", lambda *a, **kw: no_tok_resp)
        assert broker._refresh_oauth_token(force=True) is False

        # Persistence error raises TradierTokenPersistenceError
        monkeypatch.setattr(Tradier, "_write_json_file_atomic", staticmethod(lambda *a, **kw: (_ for _ in ()).throw(OSError("ro"))))
        with pytest.raises(TradierTokenPersistenceError):
            broker._persist_oauth_rotation({}, "tok", "ref")

    def test_order_submission_modify_cancel_and_multileg(self, monkeypatch):
        from lumiwealth_tradier.base import TradierApiError

        broker, client, _ = _make_tradier_broker(monkeypatch)

        # Cancel & modify validation + API error wrapping
        no_id = Order("S1", Asset("AAPL"), 1, "buy")
        no_id.identifier = None
        with pytest.raises(ValueError, match="identifier is not set"):
            broker.cancel_order(no_id)
        with pytest.raises(ValueError, match="identifier is not set"):
            broker._modify_order(no_id, limit_price=100)

        o_ok = Order("S1", Asset("AAPL"), 5, "buy", identifier=500)
        broker.cancel_order(o_ok)
        assert client.orders.cancel.called
        broker._modify_order(o_ok, limit_price=150.0, quantity=5)
        assert client.orders.modify.called

        with pytest.raises(ValueError, match="must be positive"):
            broker._modify_order(o_ok, quantity=0)
        with pytest.raises(ValueError, match="does not support modifying order quantity"):
            broker._modify_order(o_ok, quantity=10)

        client.orders.cancel.side_effect = TradierApiError("bad cancel")
        with pytest.raises(LumibotBrokerAPIError):
            broker.cancel_order(o_ok)
        client.orders.modify.side_effect = TradierApiError("bad mod")
        with pytest.raises(LumibotBrokerAPIError):
            broker._modify_order(o_ok, limit_price=151.0)

        # _submit_order: trailing stop refused (parent & child)
        trail = Order("S1", Asset("AAPL"), 1, "buy", order_type=Order.OrderType.TRAIL)
        assert broker._submit_order(trail).status == "error"

        # Simple stock order (stop_limit uses stop_limit_price + tag sanitization)
        stk = Order("my_strat!", Asset("AAPL"), 10, "buy_to_open", order_type=Order.OrderType.STOP_LIMIT, stop_price=100, stop_limit_price=101)
        res_stk = broker._submit_order(stk)
        assert res_stk.identifier == 101
        assert client.orders.order.call_args[1]["tag"] == "my-strat-"

        # Simple option order + unsupported asset
        opt_asset = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=dt.date(2025, 6, 20), strike=200, right="CALL")
        opt_ord = Order("S1", opt_asset, 2, "buy_to_open", order_type="limit", limit_price=5.0)
        assert broker._submit_order(opt_ord).identifier == 102

        crypto_ord = Order("S1", Asset("BTC", asset_type="crypto"), 1, "buy", quote=Asset("USD", asset_type="forex"))
        assert broker._submit_order(crypto_ord).status == "error"

        # Advanced orders: BRACKET (otoco), OTO, OCO
        child_tp = Order("S1", Asset("AAPL"), 10, "sell", order_type="limit", limit_price=120.0)
        child_sl = Order("S1", Asset("AAPL"), 10, "sell", order_type="stop", stop_price=90.0)
        bracket = Order("S1", Asset("AAPL"), 10, "buy", order_type="market", order_class=Order.OrderClass.BRACKET, child_orders=[child_tp, child_sl])
        assert broker._submit_order(bracket).identifier == 103
        assert client.orders.advanced_order.call_args[1]["order_class"] == "otoco"
        assert len(client.orders.advanced_order.call_args[1]["legs"]) == 3

        oco = Order("S1", Asset("AAPL"), 10, "sell", order_class=Order.OrderClass.OCO, child_orders=[child_tp, child_sl])
        assert broker._submit_order(oco).identifier == 103
        assert len(client.orders.advanced_order.call_args[1]["legs"]) == 2

        # Validation of error responses & TradierApiError
        assert Tradier._validate_tradier_order_response("bad") is not None
        assert Tradier._validate_tradier_order_response({"errors": {"error": ["e1", "e2"]}}) is not None
        assert Tradier._validate_tradier_order_response({"status": "rejected", "reason": "no funds"}) is not None
        assert Tradier._validate_tradier_order_response({"id": "null"}) is not None
        client.orders.order.side_effect = TradierApiError("rejected")
        assert broker._submit_order(Order("S1", Asset("AAPL"), 1, "buy")).status == "error"
        client.orders.order.side_effect = None

        # _submit_orders & _submit_multileg_order
        assert broker._submit_orders([]) is None
        leg1 = Order("S_1", opt_asset, 1, "buy_to_open")
        leg2 = Order("S_1", Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=dt.date(2025, 6, 20), strike=210, right="CALL"), 1, "sell_to_open")
        parents = broker._submit_orders([leg1, leg2], is_multileg=True, order_type="debit", duration="day", price=2.5)
        assert len(parents) == 1 and parents[0].identifier == 104
        assert leg1.parent_identifier == 104

        # Multileg validation errors
        with pytest.raises(ValueError, match="Invalid order type"):
            broker._submit_multileg_order([leg1], order_type="bad")
        with pytest.raises(ValueError, match="Invalid duration"):
            broker._submit_multileg_order([leg1], duration="bad")
        with pytest.raises(ValueError, match="Price is required"):
            broker._submit_multileg_order([leg1], order_type="credit", price=None)
        leg_other = Order("S1", Asset("MSFT", asset_type=Asset.AssetType.OPTION, expiration=dt.date(2025, 6, 20), strike=400, right="CALL"), 1, "buy_to_open")
        with pytest.raises(ValueError, match="same symbol"):
            broker._submit_multileg_order([leg1, leg_other])

    def test_balances_history_and_cash_events(self, monkeypatch):
        from lumiwealth_tradier.base import TradierApiError

        broker, client, _ = _make_tradier_broker(monkeypatch)
        cash, pos_v, port_v = broker._get_balances_at_broker(Asset("USD", asset_type="forex"), None)
        assert (cash, pos_v, port_v) == (4000.0, 6000.0, 10000.0)

        # Balance error handling: 401 masked, 401 blank, other TradierApiError, generic Exception
        client.account.get_account_balance.side_effect = TradierApiError("Error: 401")
        with pytest.raises(ValueError, match="are invalid"):
            broker._get_balances_at_broker(Asset("USD", asset_type="forex"), None)
        broker._tradier_access_token = ""
        with pytest.raises(ValueError, match="are blank"):
            broker._get_balances_at_broker(Asset("USD", asset_type="forex"), None)
        broker._tradier_access_token = "tok-1234567890"
        client.account.get_account_balance.side_effect = TradierApiError("Error: 500")
        with pytest.raises(TradierApiError):
            broker._get_balances_at_broker(Asset("USD", asset_type="forex"), None)
        client.account.get_account_balance.side_effect = RuntimeError("weird")
        assert broker._get_balances_at_broker(Asset("USD", asset_type="forex"), None) is None

        # get_historical_account_value
        client.account.request.return_value = {
            "historical_balances": {"balances": [{"date": "2025-01-02", "value": 10500.5}, {"date": "2025-01-01", "value": 10000.0}]}
        }
        hist = broker.get_historical_account_value()
        assert list(hist["day"]["equity"]) == [10000.0, 10500.5]

        client.account.request.return_value = {"historical_balances": {"balances": "null"}}
        assert broker.get_historical_account_value()["day"].empty

        client.account.request.return_value = {"historical_balances": {"balances": "bad"}}
        with pytest.raises(ValueError, match="invalid balance history"):
            broker.get_historical_account_value()
        client.account.request.return_value = {"historical_balances": {"balances": [{"date": "bad", "value": 1}]}}
        with pytest.raises(ValueError, match="invalid account balance date"):
            broker.get_historical_account_value()
        client.account.request.return_value = {"historical_balances": {"balances": [{"date": "2025-01-01", "value": float("nan")}]}}
        with pytest.raises(ValueError, match="invalid account balance value"):
            broker.get_historical_account_value()

        # Cash event classification & get_cash_events via account.request
        assert Tradier._map_cash_event_type("ach", 500.0, "ACH deposit") == ("deposit", True)
        assert Tradier._map_cash_event_type("wire", -200.0, "Wire out") == ("withdrawal", True)
        assert Tradier._map_cash_event_type("journal", 100.0, "Journal to account X") == ("deposit", True)
        assert Tradier._map_cash_event_type("journal", 100.0, "Internal journal") == ("journal", False)
        assert Tradier._map_cash_event_type("transfer", -50.0, "Annual IRA fee") == ("fee", False)
        assert Tradier._map_cash_event_type("transfer", -50.0, "Mark to market") == ("adjustment", False)
        assert Tradier._map_cash_event_type("transfer", 250.0, "Cash transfer in") == ("deposit", True)
        assert Tradier._map_cash_event_type("dividend", 12.5, "AAPL div") == ("dividend", False)
        assert Tradier._map_cash_event_type("interest", 1.2, "Interest") == ("interest", False)
        assert Tradier._map_cash_event_type("fee", -2.0, "Commission") == ("fee", False)
        assert Tradier._map_cash_event_type("tax", -3.0, "Withholding tax") == ("tax", False)
        assert Tradier._map_cash_event_type("adjustment", 5.0, "Adj") == ("adjustment", False)
        assert Tradier._map_cash_event_type("mystery", 1.0, None) == ("other_cash", False)

        # Payload normalization edge cases
        assert Tradier._normalize_history_payload_to_df("bad").empty
        assert Tradier._normalize_history_payload_to_df({"history": "null"}).empty
        assert Tradier._normalize_history_payload_to_df({"history": {"event": "null"}}).empty
        assert len(Tradier._normalize_history_payload_to_df({"history": {"event": {"type": "ach", "amount": 10}}})) == 1

        def history_req(endpoint, params):
            if params["type"] == "ach":
                return {
                    "history": {
                        "event": [
                            {"id": "e1", "type": "ach", "amount": 1000, "date": "2025-01-05T10:00:00Z", "ach": {"description": "Deposit"}},
                            {"id": "e2", "type": "ach", "amount": 0, "date": "2025-01-05T10:00:00Z"},
                            {"id": "e3", "type": "trade", "amount": -50, "date": "2025-01-05T10:00:00Z"},
                        ]
                    }
                }
            return {"history": "null"}

        client.account.request = MagicMock(side_effect=history_req)
        events = broker.get_cash_events(since=dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc), limit=50)
        assert len(events) == 1 and events[0].event_type == "deposit"

        # Fallback account.get_history without request attr (including "string indices" TypeError)
        client.account.request = None
        client.account.get_history = lambda start_date=None, end_date=None, limit=100, activity_type=None, page=1: (
            (_ for _ in ()).throw(TypeError("string indices must be integers"))
            if activity_type == "ach"
            else pd.DataFrame()
        )
        assert broker.get_cash_events(limit=10) == []

    def test_positions_order_parsing_polling_and_stream_handlers(self, monkeypatch):
        from lumiwealth_tradier.base import TradierApiError

        broker, client, _ = _make_tradier_broker(monkeypatch)
        # Positions covering stock, option, future, cont_future, crypto, unknown asset type, bad option, missing symbol
        client.account.get_positions.return_value = pd.DataFrame([
            {"symbol": "AAPL", "quantity": 10, "asset_type": "equity"},
            {"symbol": "SPXW250620C05500000", "quantity": 1, "asset_type": "option"},
            {"symbol": "BADOPT", "quantity": 1, "asset_type": "option"},
            {"symbol": "/ES", "quantity": 2, "asset_type": "future"},
            {"symbol": "BTC", "quantity": 0.5, "asset_type": "crypto"},
            {"symbol": "WEIRD", "quantity": 1, "asset_type": "warrant"},
            {"symbol": None, "quantity": 1, "asset_type": "equity"},
        ])
        pos_list = broker._pull_positions("S1")
        assert len(pos_list) == 6
        assert broker._pull_position("S1", Asset("AAPL")).quantity == 10
        assert broker._pull_position("S1", Asset("NOTFOUND")) is None

        # Transient 503 preserves snapshot; generic error returns []; 401 raises ValueError
        broker._filled_positions.append(Position("S1", Asset("AAPL"), 10))
        client.account.get_positions.side_effect = RuntimeError("status code: 503")
        assert len(broker._pull_positions(None)) == 1
        client.account.get_positions.side_effect = RuntimeError("other error")
        assert broker._pull_positions(SimpleNamespace(name="S2")) == []
        client.account.get_positions.side_effect = TradierApiError("403 Forbidden")
        with pytest.raises(ValueError, match="are invalid"):
            broker._pull_positions("S1")
        client.account.get_positions.side_effect = None
        client.account.get_positions.return_value = pd.DataFrame()

        # Order parsing: simple, otoco bracket, oco, multileg, parse failure
        otoco_raw = {
            "id": 200,
            "class": "otoco",
            "status": "open",
            "create_date": "2025-01-01T10:00:00Z",
            "transaction_date": "2025-01-01T10:01:00Z",
            "avg_fill_price": 0.0,
            "leg": [
                {"id": 201, "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 10, "duration": "day", "status": "filled", "create_date": "2025-01-01T10:00:00Z", "avg_fill_price": 150.0, "exec_quantity": 10},
                {"id": 202, "symbol": "AAPL", "side": "sell", "type": "limit", "price": 165.0, "quantity": 10, "duration": "gtc", "status": "open", "create_date": "2025-01-01T10:00:00Z"},
                {"id": 203, "symbol": "AAPL", "side": "sell", "type": "stop", "stop_price": 140.0, "quantity": 10, "duration": "gtc", "status": "open", "create_date": "2025-01-01T10:00:00Z"},
            ],
        }
        parsed_bracket = broker._parse_broker_order_dict(otoco_raw, "S1")
        assert parsed_bracket.order_class == Order.OrderClass.BRACKET
        assert len(parsed_bracket.child_orders) == 2
        assert parsed_bracket.avg_fill_price is None  # 0.0 stripped on non-filled

        oco_raw = {
            "id": 300,
            "class": "oco",
            "status": "open",
            "create_date": "2025-01-01T10:00:00Z",
            "leg": [
                {"id": 301, "symbol": "AAPL", "side": "sell", "type": "limit", "price": 170.0, "quantity": 5, "duration": "gtc", "status": "open", "create_date": "2025-01-01T10:00:00Z"},
                {"id": 302, "symbol": "AAPL", "side": "sell", "type": "stop", "stop_price": 130.0, "quantity": 5, "duration": "gtc", "status": "open", "create_date": "2025-01-01T10:00:00Z"},
            ],
        }
        parsed_oco = broker._parse_broker_order_dict(oco_raw, "S1")
        assert parsed_oco.order_class == Order.OrderClass.OCO
        assert len(parsed_oco.child_orders) == 2

        with pytest.raises(KeyError):
            broker._parse_broker_order_dict({"class": "equity"}, "S1")

        # Side/class/type helpers & _clean_order_records
        assert Tradier._tradier_type2lumi("debit") == "limit"
        assert Tradier._tradier_class2lumi("combo") == Order.OrderClass.MULTILEG
        assert Tradier._tradier_class2lumi("unknown_cls") is None
        assert Tradier._tradier_side2lumi("buy_to_cover") == Order.OrderSide.BUY_TO_COVER
        assert Tradier._tradier_side2lumi("custom_buy") == Order.OrderSide.BUY
        assert Tradier._tradier_side2lumi("custom_sell") == Order.OrderSide.SELL
        with pytest.raises(ValueError):
            Tradier._tradier_side2lumi("invalid")
        assert Tradier._tradier_side2lumi(None) is None

        rec = Tradier._clean_order_records(pd.DataFrame([{"id": 1, "price": 10.129, "nan_val": float("nan")}]))
        assert rec == [{"id": 1, "price": 10.13, "nan_val": None}]
        assert Tradier._clean_order_records("not-a-df") == []

        # _pull_broker_order & _pull_broker_all_orders transient error
        assert broker._pull_broker_order(101)["price"] == 10.12
        client.orders.get_orders.side_effect = RuntimeError("status code: 502")
        with pytest.raises(TradierTransientBrokerReadError):
            broker._pull_broker_all_orders()
        broker.do_polling()  # catches TradierTransientBrokerReadError cleanly
        client.orders.get_orders.side_effect = RuntimeError("other")
        assert broker._pull_broker_all_orders() == []
        client.orders.get_orders.side_effect = None

        # do_polling full lifecycle: foreign tag skip, first_iteration closed skip, repair strategy, fill/cancel/error, missing active refresh
        sub = MagicMock()
        sub.name = "LocalStrat"
        broker._subscribers = [sub]
        broker._strategy_name = "LocalStrat"
        broker._first_iteration = True
        tracked_cancel = Order("", Asset("AAPL"), 5, "buy", identifier=401, status="open", tag="LocalStrat")
        tracked_err = Order("LocalStrat", Asset("AAPL"), 5, "buy", identifier=402, status="open")
        tracked_fill = Order("LocalStrat", Asset("AAPL"), 5, "buy", identifier=403, status="open")
        tracked_missing = Order("LocalStrat", Asset("AAPL"), 5, "buy", identifier=499, status="open")
        for o in (tracked_cancel, tracked_err, tracked_fill, tracked_missing):
            broker._new_orders.append(o)

        broker._refresh_missing_active_order_from_broker = MagicMock()
        client.orders.get_orders.return_value = pd.DataFrame([
            # Foreign tagged order -> skipped
            {"id": 900, "class": "equity", "symbol": "MSFT", "side": "buy", "type": "market", "quantity": 1, "duration": "day", "status": "open", "tag": "OtherStrat", "create_date": "2025-01-01T10:00:00Z"},
            # Historical closed order on first_iteration -> skipped
            {"id": 901, "class": "equity", "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 1, "duration": "day", "status": "filled", "avg_fill_price": 150.0, "create_date": "2025-01-01T10:00:00Z"},
            # Tracked order -> canceled (and repairs strategy from tag)
            {"id": 401, "class": "equity", "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 5, "duration": "day", "status": "canceled", "tag": "LocalStrat", "create_date": "2025-01-01T10:00:00Z"},
            # Tracked order -> rejected/error
            {"id": 402, "class": "equity", "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 5, "duration": "day", "status": "rejected", "reason_description": "insufficient funds", "create_date": "2025-01-01T10:00:00Z"},
            # Tracked order -> filled with avg_fill_price
            {"id": 403, "class": "equity", "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 5, "duration": "day", "status": "filled", "avg_fill_price": 155.0, "exec_quantity": 5, "create_date": "2025-01-01T10:00:00Z"},
        ])
        broker.do_polling()
        assert broker._first_iteration is False
        assert tracked_cancel.strategy == "LocalStrat"
        assert broker._refresh_missing_active_order_from_broker.called

        # Stream object, actions & _run_stream error wrapping
        broker.stream = broker._get_stream_object()
        broker._register_stream_events()
        broker._process_trade_event = MagicMock()
        actions = broker.stream._actions_mapping
        actions[broker.NEW_ORDER](tracked_cancel)
        actions[broker.FILLED_ORDER](tracked_fill, 155.0, 5)
        actions[broker.CANCELED_ORDER](tracked_cancel)
        actions[broker.CASH_SETTLED](tracked_fill, 155.0, 5)
        err_parent = Order("LocalStrat", Asset("AAPL"), 1, "buy", status="open", child_orders=[Order("LocalStrat", Asset("AAPL"), 1, "sell", status="open")])
        actions[broker.ERROR_ORDER](err_parent, "boom")
        assert err_parent.child_orders[0].status == "error"

        # _run_stream 401 handling
        broker.stream._run = MagicMock(side_effect=TradierApiError("Error: 401"))
        with pytest.raises(ValueError, match="are invalid"):
            broker._run_stream()
        broker._tradier_access_token = ""
        with pytest.raises(ValueError, match="are blank"):
            broker._run_stream()
        assert broker._flatten_order(tracked_cancel) == [tracked_cancel]

    def test_extra_tradier_branches_oauth_cash_polling_and_streams(self, monkeypatch, tmp_path):
        from lumiwealth_tradier.base import TradierApiError

        # 1. OAuth helper edge cases & init with TRADIER_TOKEN / bad path / forced refresh failure / default TradierData
        broker, client, ds = _make_tradier_broker(monkeypatch)
        broker._filled_positions = None
        assert broker._current_lumibot_positions_snapshot() == []
        broker._filled_positions = SimpleNamespace(get_list=MagicMock(side_effect=RuntimeError("boom")))
        assert broker._current_lumibot_positions_snapshot() == []

        assert broker._oauth_token_needs_refresh() is False
        assert broker._oauth_token_file_signature() is None
        assert broker._apply_oauth_token_json("not-dict") is False
        assert broker._apply_oauth_token_json({}) is False
        assert broker._apply_oauth_token_json({"access_token": "tok", "issued_at": "bad", "expires_in": "bad"}) is True
        assert broker._reload_oauth_token_from_path_if_changed() is False
        broker._apply_access_token("")
        broker._apply_access_token(None)

        # Atomic write error cleans up temp file
        bad_dir = tmp_path / "as_file"
        bad_dir.write_text("file")
        with pytest.raises(OSError):
            Tradier._write_json_file_atomic(bad_dir / "nested.json", {"a": 1})

        # _refresh_oauth_token edge cases: disabled, missing refresh_token, missing client_id/secret
        broker._oauth_token_payload_b64 = None
        assert broker._refresh_oauth_token(force=True) is False
        broker._oauth_token_payload_b64 = "abc"
        broker._oauth_refresh_lock = None
        broker._oauth_refresh_token = None
        assert broker._refresh_oauth_token(force=True) is False
        broker._oauth_refresh_token = "ref"
        broker._oauth_client_id = None
        assert broker._refresh_oauth_token(force=True) is False

        # _install_oauth_refresh_hooks: external 401 reload retry, non-401 re-raise, auto 401 refresh fail re-raise
        ext_f = tmp_path / "ext_retry.json"
        ext_f.write_text(json.dumps({"access_token": "v1"}))
        broker._oauth_refresh_mode = "external"
        broker._oauth_token_path = str(ext_f)
        broker._oauth_token_path_signature = broker._oauth_token_file_signature()
        comp = FakeTradierComponent()

        def flaky_ext():
            if not hasattr(flaky_ext, "called"):
                flaky_ext.called = True
                ext_f.write_text(json.dumps({"access_token": "v2-reloaded-longer"}))
                raise RuntimeError("Error: 401 - expired")
            return {"reloaded": True}

        comp.request = flaky_ext
        broker.tradier.account = comp
        broker._install_oauth_refresh_hooks()
        assert comp.request() == {"reloaded": True}

        # Non-401 error propagates without reload
        comp2 = FakeTradierComponent()
        comp2.request = MagicMock(side_effect=RuntimeError("500 server"))
        broker.tradier.orders = comp2
        broker._install_oauth_refresh_hooks()
        with pytest.raises(RuntimeError, match="500 server"):
            comp2.request()

        # Init with corrupt TRADIER_TOKEN + missing TRADIER_TOKEN_PATH + forced refresh fail
        monkeypatch.setenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", "1")
        monkeypatch.delenv("TRADIER_OAUTH_CLIENT_ID", raising=False)
        monkeypatch.delenv("TRADIER_OAUTH_CLIENT_SECRET", raising=False)
        valid_b64 = Tradier._encode_base64url_json({"access_token": "b64-tok", "issued_at": "bad"})
        with pytest.raises(RuntimeError, match="Forced OAuth token refresh failed"):
            _make_tradier_broker(
                monkeypatch,
                config={
                    "ACCESS_TOKEN": None,
                    "ACCOUNT_NUMBER": "VA1",
                    "PAPER": True,
                    "TRADIER_TOKEN": valid_b64,
                    "TRADIER_TOKEN_PATH": str(tmp_path / "does_not_exist.json"),
                },
            )
        monkeypatch.delenv("BOTSPOT_FORCE_BROKER_TOKEN_REFRESH", raising=False)

        # Init with corrupt TRADIER_TOKEN (warns & falls back to ACCESS_TOKEN) & default data_source=None
        fake_td_inst = SimpleNamespace(api_key="tok", tradier=FakeTradierClient(), SOURCE="TRADIER", name="tradier")
        monkeypatch.setattr("lumibot.brokers.tradier._get_tradier_class", lambda: (lambda a, t, p: FakeTradierClient()))
        monkeypatch.setattr("lumibot.data_sources.tradier_data.TradierData", lambda **kw: fake_td_inst)
        b_def = Tradier(
            config={"ACCESS_TOKEN": "tok", "ACCOUNT_NUMBER": "VA2", "PAPER": True, "TRADIER_TOKEN": "!!!bad!!!"},
            connect_stream=False,
        )
        assert b_def.data_source is fake_td_inst

        # Blank account_number checkpoint identity -> None; _safe_stream_dispatch error caught
        b_def._tradier_account_number = ""
        assert b_def._order_checkpoint_account_identity() is None
        b_def.stream = SimpleNamespace(dispatch=MagicMock(side_effect=RuntimeError("disp err")))
        b_def._safe_stream_dispatch("ev")

        # 2. Order submission extra branches: non-multileg _submit_orders, option invalid side, advanced child asset=None, bad multileg response
        b2, c2, _ = _make_tradier_broker(monkeypatch)
        res_list = b2._submit_orders([Order("S1", Asset("AAPL"), 1, "buy")], is_multileg=False)
        assert len(res_list) == 1

        c2.orders.multileg_order.return_value = {"errors": "bad legs"}
        opt_a = Asset("AAPL", asset_type="option", expiration=dt.date(2025, 6, 20), strike=200, right="CALL")
        with pytest.raises(LumibotBrokerAPIError):
            b2._submit_multileg_order([Order("S1", opt_a, 1, "buy_to_open")])

        # Advanced order with child.asset = None returns None
        bad_child = Order("S1", Asset("AAPL"), 1, "sell", order_type="limit", limit_price=120)
        bad_child.asset = None
        adv_bad = Order("S1", Asset("AAPL"), 1, "buy", order_class=Order.OrderClass.OTO, child_orders=[bad_child])
        assert b2._submit_order(adv_bad) is None

        # Option order with invalid side fails cleanly
        bad_opt = Order("S1", opt_a, 1, "buy_to_open")
        bad_opt.side = "sell_short"
        assert b2._submit_order(bad_opt).status == "error"

        # _lumi_side2tradier stock extended sides & option BUY intent resolution
        assert b2._lumi_side2tradier(Order("S1", Asset("AAPL"), 1, "sell_to_close")) == "sell"
        assert b2._lumi_side2tradier(Order("S1", Asset("AAPL"), 1, "buy_to_cover")) == "buy_to_cover"
        assert b2._lumi_side2tradier(Order("S1", Asset("AAPL"), 1, "sell_short")) == "sell_short"
        opt_buy = Order("S1", opt_a, 1, "buy")
        b2.resolve_option_order_intent = MagicMock(side_effect=lambda o: setattr(o, "side", "buy_to_open"))
        assert b2._lumi_side2tradier(opt_buy) == "buy_to_open"

        # _submit_order invalid response dict & ValueError
        c2.orders.order.return_value = {"status": "error", "message": "bad"}
        assert b2._submit_order(Order("S1", Asset("AAPL"), 1, "buy")).status == "error"
        c2.orders.order.side_effect = ValueError("bad payload")
        assert b2._submit_order(Order("S1", Asset("AAPL"), 1, "buy")).status == "error"
        c2.orders.order.side_effect = None

        # 3. Cash event & asset helpers edge cases
        assert Tradier._extract_history_amount({}) == 0.0
        assert Tradier._extract_history_description({"symbol": "AAPL"}, "dividend") == "AAPL"
        assert Tradier._extract_history_description({}, "dividend") is None
        assert Tradier._extract_history_symbol({"symbol": "AAPL"}, "dividend") == "AAPL"
        assert Tradier._extract_history_quantity({"quantity": 5}, "dividend") == "5"
        assert Tradier._override_cash_event_type_from_description("") is None
        assert Tradier._normalize_history_row_to_cash_event("bad") is None

        # _get_tradier_history_page request error & non-matching TypeError in get_history
        c2.account.request = MagicMock(side_effect=RuntimeError("api err"))
        with pytest.raises(RuntimeError, match="api err"):
            b2._get_tradier_history_page(start_date=None, end_date=None, limit=10, page=1, activity_type="ach", supports_page=True)
        c2.account.request = None
        c2.account.get_history = lambda start_date=None, end_date=None, limit=100, activity_type=None: (
            (_ for _ in ()).throw(TypeError("other type err"))
        )
        with pytest.raises(TypeError, match="other type err"):
            b2.get_cash_events(limit=10)
        c2.account.get_history = lambda start_date=None, end_date=None, limit=100, activity_type=None: {"history": "null"}
        assert b2.get_cash_events(limit=10) == []

        # _pull_positions 401 blank & 500 TradierApiError re-raise
        c2.account.get_positions.side_effect = TradierApiError("401 Unauthorized")
        b2._tradier_access_token = ""
        with pytest.raises(ValueError, match="are blank"):
            b2._pull_positions("S1")
        b2._tradier_access_token = "tok-1234567890"
        c2.account.get_positions.side_effect = TradierApiError("500 Internal")
        with pytest.raises(TradierApiError):
            b2._pull_positions("S1")
        c2.account.get_positions.side_effect = None
        c2.account.get_positions.return_value = pd.DataFrame()

        # _asset_from_tradier_row option_symbol (valid & degraded), cont_future, index, _select_tradier_bracket_entry_leg
        assert b2._asset_from_tradier_row({}, option_symbol="AAPL250620C00200000").asset_type == Asset.AssetType.OPTION
        with monkeypatch.context() as mp:
            mp.setattr("lumibot.brokers.tradier._tradier_option_asset", lambda sym: (_ for _ in ()).throw(ValueError("bad occ")))
            assert b2._asset_from_tradier_row({}, option_symbol="BAD_OCC").broker_parse_degraded is True
            assert b2._asset_from_tradier_row({"asset_type": "option"}, symbol="BAD_OCC").broker_parse_degraded is True
        assert b2._asset_from_tradier_row({"asset_type": "index"}, symbol="SPX").asset_type == Asset.AssetType.INDEX
        assert b2._asset_from_tradier_row({"asset_type": "cont_future"}, symbol="ES").asset_type == Asset.AssetType.CONT_FUTURE
        assert Tradier._select_tradier_bracket_entry_leg([]) == {}
        assert Tradier._select_tradier_bracket_entry_leg([{"type": "limit", "id": 1}]) == {"type": "limit", "id": 1}
        assert Tradier._is_missing_broker_value({"a": 1}) is False

        # 4. do_polling extra transitions: sole subscriber untagged repair, submitted/open, partial_fill, OCO fill from child, unknown status
        sub2 = MagicMock()
        sub2.name = "SoleStrat"
        b2._subscribers = [sub2]
        b2._strategy_name = None
        b2._first_iteration = False
        b2.stream = b2._get_stream_object()
        b2._register_stream_events()

        o_untag = Order("", Asset("AAPL"), 5, "buy", identifier=601, status="unprocessed")
        o_part = Order("SoleStrat", Asset("AAPL"), 5, "buy", identifier=602, status="open")
        o_oco_child = Order("SoleStrat", Asset("AAPL"), 5, "sell", identifier=604, order_type="limit", limit_price=180.0, status="filled", avg_fill_price=180.0)
        o_oco_child2 = Order("SoleStrat", Asset("AAPL"), 5, "sell", identifier=606, order_type="stop", stop_price=140.0, status="canceled")
        o_oco = Order("SoleStrat", Asset("AAPL"), 5, "sell", identifier=603, status="open", order_class=Order.OrderClass.OCO, child_orders=[o_oco_child, o_oco_child2])
        o_exp = Order("SoleStrat", Asset("AAPL"), 5, "buy", identifier=605, status="open")
        for o in (o_untag, o_part, o_oco, o_oco_child, o_exp):
            b2._new_orders.append(o)

        c2.orders.get_orders.return_value = pd.DataFrame([
            {"id": 601, "class": "equity", "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 5, "duration": "day", "status": "open", "create_date": "2025-01-01T10:00:00Z"},
            {"id": 602, "class": "equity", "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 5, "duration": "day", "status": "partially_filled", "create_date": "2025-01-01T10:00:00Z"},
            {
                "id": 603, "class": "oco", "status": "filled", "avg_fill_price": None, "create_date": "2025-01-01T10:00:00Z",
                "leg": [
                    {"id": 604, "symbol": "AAPL", "side": "sell", "type": "limit", "price": 180.0, "quantity": 5, "duration": "gtc", "status": "filled", "avg_fill_price": 180.0, "exec_quantity": 5, "create_date": "2025-01-01T10:00:00Z"},
                    {"id": 606, "symbol": "AAPL", "side": "sell", "type": "stop", "stop_price": 140.0, "quantity": 5, "duration": "gtc", "status": "canceled", "create_date": "2025-01-01T10:00:00Z"},
                ],
            },
            {"id": 605, "class": "equity", "symbol": "AAPL", "side": "buy", "type": "market", "quantity": 5, "duration": "day", "status": "expired", "create_date": "2025-01-01T10:00:00Z"},
        ])
        b2.do_polling()
        assert o_untag.strategy == "SoleStrat"
        assert o_part.status == "partial_fill"
        assert 604 in b2._get_broker_id_from_raw_orders(c2.orders.get_orders.return_value.to_dict("records"))

        # Stream handler exception paths + POLL_EVENT
        b2.do_polling = MagicMock()
        b2._process_trade_event = MagicMock(side_effect=RuntimeError("handler err"))
        acts = b2.stream._actions_mapping
        acts[b2.POLL_EVENT]()
        assert b2.do_polling.called
        acts[b2.NEW_ORDER](o_untag)
        acts[b2.FILLED_ORDER](o_untag, 100.0, 5)
        acts[b2.CANCELED_ORDER](o_untag)
        acts[b2.CASH_SETTLED](o_untag, 100.0, 5)
        acts[b2.ERROR_ORDER](Order("SoleStrat", Asset("AAPL"), 1, "buy", status="open"), "err")
