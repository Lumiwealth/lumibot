"""Transient SSL/connection retry tests for AlpacaData option chains and snapshots."""

from __future__ import annotations

import datetime as dt
import ssl
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import requests

from lumibot.data_sources.alpaca_data import AlpacaData
from lumibot.entities import Asset


def _make_alpaca_data(provided_clients=(None, None, None)):
    ds = object.__new__(AlpacaData)
    ds.api_key = "test-key"
    ds.api_secret = "test-secret"
    ds.oauth_token = None
    ds._provided_clients = provided_clients
    ds._stock_client, ds._crypto_client, ds._option_client = provided_clients
    ds._is_oauth = False
    return ds


def test_get_chains_retries_on_ssl_eof_and_resets_option_client():
    ds = _make_alpaca_data()
    attempts = []
    created_clients = []

    class FlakyOptionClient:
        def __init__(self, *args, **kwargs):
            created_clients.append(self)

        def get_option_chain(self, req):
            attempts.append((req.underlying_symbol, self))
            if len(attempts) == 1:
                raise requests.exceptions.SSLError(
                    ssl.SSLEOFError("EOF occurred in violation of protocol (_ssl.c:1016)")
                )
            return {"AAPL260116P00200000": SimpleNamespace()}

    with (
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", FlakyOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        chains = ds.get_chains(Asset("AAPL", Asset.AssetType.STOCK))

    assert len(attempts) == 2
    assert len(created_clients) == 2
    assert created_clients[0] is not created_clients[1]
    assert attempts[0][1] is not attempts[1][1]
    assert "2026-01-16" in chains["Chains"]["PUT"]
    assert 200.0 in chains["Chains"]["PUT"]["2026-01-16"]
    assert sleep_mock.call_count == 1


def test_get_option_chain_snapshot_retries_on_connection_reset():
    ds = _make_alpaca_data()
    calls = {"n": 0}

    class FlakyOptionClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_option_chain(self, req):
            calls["n"] += 1
            if calls["n"] == 1:
                raise requests.exceptions.ConnectionError("RemoteDisconnected")
            return {
                "AAPL260116P00200000": SimpleNamespace(
                    latest_quote=SimpleNamespace(bid_price=2.5, ask_price=2.7, bid_size=10, ask_size=12),
                    latest_trade=SimpleNamespace(price=2.6, size=1),
                    greeks=SimpleNamespace(delta=-0.25, gamma=0.02, theta=-0.05, vega=0.1, rho=-0.01),
                    implied_volatility=0.32,
                )
            }

    with (
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", FlakyOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        df = ds.get_chain_full_info(
            Asset("AAPL", Asset.AssetType.STOCK),
            expiry=dt.date(2026, 1, 16),
            strike_min=190.0,
            strike_max=210.0,
        )

    assert calls["n"] == 2
    assert len(df) == 1
    assert df.iloc[0]["strike"] == 200.0
    assert df.iloc[0]["greeks.delta"] == -0.25
    assert sleep_mock.call_count == 1


def test_get_greeks_retries_on_ssl_eof():
    ds = _make_alpaca_data()
    calls = {"n": 0}

    class FlakyOptionClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_option_snapshot(self, req):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ssl.SSLEOFError("UNEXPECTED_EOF_WHILE_READING")
            return {
                "AAPL260116P00200000": SimpleNamespace(
                    greeks=SimpleNamespace(delta=-0.3, gamma=0.01, theta=-0.04, vega=0.12, rho=-0.02)
                )
            }

    option_asset = Asset(
        "AAPL",
        Asset.AssetType.OPTION,
        expiration=dt.date(2026, 1, 16),
        strike=200.0,
        right="PUT",
    )
    with (
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", FlakyOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        greeks = ds.query_greeks(option_asset)

    assert calls["n"] == 2
    assert greeks["delta"] == -0.3
    assert sleep_mock.call_count == 1


def test_option_chain_snapshot_does_not_retry_non_transient_errors():
    ds = _make_alpaca_data()
    calls = {"n": 0}

    class AuthFailOptionClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_option_chain(self, req):
            calls["n"] += 1
            raise ValueError("401 unauthorized")

    with (
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", AuthFailOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        with pytest.raises(ValueError, match="401 unauthorized"):
            ds.get_chain_full_info(
                Asset("AAPL", Asset.AssetType.STOCK),
                expiry=dt.date(2026, 1, 16),
            )

    assert calls["n"] == 1
    assert sleep_mock.call_count == 0


def test_option_chain_does_not_retry_certificate_verification_errors():
    ds = _make_alpaca_data()
    calls = {"n": 0}

    class CertFailOptionClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_option_chain(self, req):
            calls["n"] += 1
            raise requests.exceptions.SSLError(
                ssl.SSLCertVerificationError(1, "[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed")
            )

    with (
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", CertFailOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        with pytest.raises(requests.exceptions.SSLError):
            ds.get_chain_full_info(
                Asset("AAPL", Asset.AssetType.STOCK),
                expiry=dt.date(2026, 1, 16),
            )

    assert calls["n"] == 1
    assert sleep_mock.call_count == 0


def test_injected_stock_client_still_rebuilds_option_client_while_injected_option_client_is_preserved():
    # Stock-only injection: option client is adapter-owned and must be rebuilt on SSL EOF.
    ds_stock_only = _make_alpaca_data(provided_clients=(MagicMock(), None, None))
    rebuilt_clients = []

    class FlakyOptionClient:
        def __init__(self, *args, **kwargs):
            rebuilt_clients.append(self)

        def get_option_chain(self, req):
            if len(rebuilt_clients) == 1:
                raise ssl.SSLEOFError("EOF occurred in violation of protocol")
            return {"AAPL260116P00200000": SimpleNamespace()}

    with (
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", FlakyOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep"),
    ):
        ds_stock_only.get_chains(Asset("AAPL", Asset.AssetType.STOCK))

    assert len(rebuilt_clients) == 2
    assert rebuilt_clients[0] is not rebuilt_clients[1]

    # Explicit option-client injection: retry must keep the caller's injected option client.
    injected_option_client = MagicMock()
    injected_option_client.get_option_chain.side_effect = [
        ssl.SSLEOFError("EOF occurred in violation of protocol"),
        {"AAPL260116P00200000": SimpleNamespace()},
    ]
    ds_injected_opt = _make_alpaca_data(provided_clients=(None, None, injected_option_client))
    with patch("lumibot.data_sources.alpaca_data.time.sleep"):
        chains = ds_injected_opt.get_chains(Asset("AAPL", Asset.AssetType.STOCK))

    assert ds_injected_opt._option_client is injected_option_client
    assert injected_option_client.get_option_chain.call_count == 2
    assert "2026-01-16" in chains["Chains"]["PUT"]
