"""Transient TLS/timeout retry, default HTTP timeout, and thread-safety tests for AlpacaData."""

from __future__ import annotations

import datetime as dt
import ssl
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

from lumibot.data_sources.alpaca_data import (
    DEFAULT_ALPACA_HTTP_TIMEOUT,
    AlpacaData,
    _is_transient_transport_error,
)
from lumibot.entities import Asset


def _make_alpaca_data(provided_clients=(None, None, None)):
    ds = AlpacaData(
        {"API_KEY": "test-key", "API_SECRET": "test-secret"},
        stock_client=provided_clients[0],
        crypto_client=provided_clients[1],
        option_client=provided_clients[2],
    )
    return ds


def test_get_quote_stock_retries_on_ssl_eof_and_rebuilds_closed_session():
    ds = _make_alpaca_data()
    created_clients = []
    closed_sessions = []

    class FakeSession:
        def __init__(self, idx):
            self.idx = idx

        def request(self, method, url, **kwargs):
            return None

        def close(self):
            closed_sessions.append(self.idx)

    class FlakyStockClient:
        def __init__(self, *args, **kwargs):
            self._session = FakeSession(len(created_clients))
            created_clients.append(self)

        def get_stock_latest_quote(self, req):
            if len(created_clients) == 1:
                raise requests.exceptions.SSLError(
                    ssl.SSLEOFError(
                        8,
                        "[SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred in violation of protocol (_ssl.c:1035)",
                    )
                )
            return {
                "PINS": SimpleNamespace(
                    bid_price=30.0,
                    ask_price=30.2,
                    timestamp=dt.datetime(2026, 12, 21, 15, 0, tzinfo=dt.timezone.utc),
                    exchange="V",
                )
            }

    with (
        patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", FlakyStockClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        quote = ds.get_quote(Asset("PINS", Asset.AssetType.STOCK))

    assert len(created_clients) == 2
    assert created_clients[0] is not created_clients[1]
    assert closed_sessions == [0]
    assert quote.bid == 30.0
    assert quote.ask == 30.2
    assert quote.price == pytest.approx(30.1)
    assert sleep_mock.call_count == 1


def test_get_quote_crypto_and_option_retry_on_timeout_and_eof():
    ds = _make_alpaca_data()
    crypto_attempts = {"n": 0}
    option_attempts = {"n": 0}

    class FlakyCryptoClient:
        def __init__(self, *args, **kwargs):
            self._session = SimpleNamespace(close=lambda: None)

        def get_crypto_latest_quote(self, req):
            crypto_attempts["n"] += 1
            if crypto_attempts["n"] == 1:
                raise requests.exceptions.ReadTimeout("HTTPSConnectionPool: Read timed out.")
            return {
                "BTC/USD": SimpleNamespace(
                    bid_price=95000.0,
                    ask_price=95010.0,
                    timestamp=dt.datetime(2026, 12, 21, 15, 0, tzinfo=dt.timezone.utc),
                    exchange="CBSE",
                )
            }

    class FlakyOptionClient:
        def __init__(self, *args, **kwargs):
            self._session = SimpleNamespace(close=lambda: None)

        def get_option_latest_quote(self, req):
            option_attempts["n"] += 1
            if option_attempts["n"] == 1:
                raise ssl.SSLEOFError("EOF occurred in violation of protocol")
            return {
                "SPY261218P00500000": SimpleNamespace(
                    bid_price=2.0,
                    ask_price=2.2,
                    bid_size=10.0,
                    ask_size=12.0,
                    timestamp=dt.datetime(2026, 12, 21, 15, 0, tzinfo=dt.timezone.utc),
                    ask_exchange="C",
                    conditions=" ",
                )
            }

    with (
        patch("lumibot.data_sources.alpaca_data.CryptoHistoricalDataClient", FlakyCryptoClient),
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", FlakyOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        crypto_q = ds.get_quote(Asset("BTC", Asset.AssetType.CRYPTO))
        opt_q = ds.get_quote(
            Asset("SPY", Asset.AssetType.OPTION, expiration=dt.date(2026, 12, 18), strike=500.0, right="PUT")
        )

    assert crypto_attempts["n"] == 2
    assert option_attempts["n"] == 2
    assert crypto_q.price == pytest.approx(95005.0)
    assert opt_q.bid == 2.0
    assert opt_q.ask == 2.2
    assert sleep_mock.call_count == 2


def test_get_quotes_batch_options_retries_on_ssl_eof():
    ds = _make_alpaca_data()
    attempts = {"n": 0}

    class FlakyOptionClient:
        def __init__(self, *args, **kwargs):
            self._session = SimpleNamespace(close=lambda: None)

        def get_option_latest_quote(self, req):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise requests.exceptions.SSLError(ssl.SSLEOFError("UNEXPECTED_EOF_WHILE_READING"))
            return {
                "SPY261218P00500000": SimpleNamespace(
                    bid_price=1.5,
                    ask_price=1.7,
                    bid_size=5.0,
                    ask_size=6.0,
                    timestamp=dt.datetime(2026, 12, 21, 15, 0, tzinfo=dt.timezone.utc),
                    ask_exchange="C",
                    conditions=" ",
                )
            }

    opt = Asset("SPY", Asset.AssetType.OPTION, expiration=dt.date(2026, 12, 18), strike=500.0, right="PUT")
    with (
        patch("lumibot.data_sources.alpaca_data.OptionHistoricalDataClient", FlakyOptionClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        quotes = ds.get_quotes([opt])

    assert attempts["n"] == 2
    assert quotes[opt].bid == 1.5
    assert sleep_mock.call_count == 1


def test_get_quote_stock_fails_fast_on_auth_and_cert_errors():
    ds = _make_alpaca_data()
    calls = {"n": 0}

    class CertFailStockClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_stock_latest_quote(self, req):
            calls["n"] += 1
            raise requests.exceptions.SSLError(
                ssl.SSLCertVerificationError(1, "[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed")
            )

    with (
        patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", CertFailStockClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        with pytest.raises(requests.exceptions.SSLError):
            ds.get_quote(Asset("AAPL", Asset.AssetType.STOCK))

    assert calls["n"] == 1
    assert sleep_mock.call_count == 0


def test_get_bars_and_historical_prices_retry_on_stock_ssl_eof():
    ds = _make_alpaca_data()
    attempts = {"n": 0}
    ts = pd.Timestamp("2026-12-18 00:00:00", tz="UTC")
    sample_df = pd.DataFrame(
        {"open": [100.0], "high": [101.0], "low": [99.0], "close": [100.5], "volume": [1000]},
        index=pd.MultiIndex.from_tuples([("AAPL", ts)], names=["symbol", "timestamp"]),
    )

    class FlakyStockClient:
        def __init__(self, *args, **kwargs):
            self._session = SimpleNamespace(close=lambda: None)

        def get_stock_bars(self, req):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise ssl.SSLEOFError("UNEXPECTED_EOF_WHILE_READING")
            return SimpleNamespace(df=sample_df)

    with (
        patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", FlakyStockClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        bars = ds.get_historical_prices(Asset("AAPL", Asset.AssetType.STOCK), length=1, timestep="day")

    assert attempts["n"] == 2
    assert bars is not None
    assert len(bars.df) == 1
    assert float(bars.df["close"].iloc[-1]) == pytest.approx(100.5)
    assert sleep_mock.call_count == 1


def test_adapter_owned_clients_apply_default_http_timeout_without_overriding_explicit_timeout(monkeypatch):
    monkeypatch.delenv("ALPACA_HTTP_TIMEOUT_SECONDS", raising=False)
    ds = _make_alpaca_data()
    recorded_kwargs = []

    class FakeSession:
        def request(self, method, url, **kwargs):
            recorded_kwargs.append(dict(kwargs))
            return "ok"

    class FakeStockClient:
        def __init__(self, *args, **kwargs):
            self._session = FakeSession()

    with patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", FakeStockClient):
        client = ds._get_stock_client()
        client._session.request("GET", "https://data.alpaca.markets/v2/stocks/quotes/latest")
        client._session.request("GET", "https://data.alpaca.markets/v2/stocks/quotes/latest", timeout=5.0)

    assert recorded_kwargs[0]["timeout"] == DEFAULT_ALPACA_HTTP_TIMEOUT
    assert recorded_kwargs[1]["timeout"] == 5.0


def test_worker_threads_get_isolated_adapter_clients_while_injected_clients_stay_shared():
    ds = _make_alpaca_data()
    seen_clients = {}
    barrier = threading.Barrier(2)

    class ThreadStockClient:
        def __init__(self, *args, **kwargs):
            self._session = SimpleNamespace(close=lambda: None)

    def worker(name):
        client_a = ds._get_stock_client()
        barrier.wait(timeout=5)
        client_b = ds._get_stock_client()
        assert client_a is client_b
        seen_clients[name] = client_a

    with patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", ThreadStockClient):
        owner_client = ds._get_stock_client()
        t1 = threading.Thread(target=worker, args=("t1",))
        t2 = threading.Thread(target=worker, args=("t2",))
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)

    assert len(seen_clients) == 2
    assert seen_clients["t1"] is not seen_clients["t2"]
    assert seen_clients["t1"] is not owner_client
    assert seen_clients["t2"] is not owner_client

    # Explicitly injected stock client must stay shared and untouched across threads.
    injected = MagicMock()
    ds_injected = _make_alpaca_data(provided_clients=(injected, None, None))
    thread_results = []

    def injected_worker():
        thread_results.append(ds_injected._get_stock_client())

    t3 = threading.Thread(target=injected_worker)
    t3.start()
    t3.join(timeout=5)
    assert thread_results == [injected]


def test_transient_transport_classifier_recognizes_timeout_and_eof_markers():
    assert _is_transient_transport_error(requests.exceptions.ReadTimeout("Read timed out"))
    assert _is_transient_transport_error(requests.exceptions.ReadTimeout())
    assert _is_transient_transport_error(requests.exceptions.ConnectTimeout())
    assert _is_transient_transport_error(
        requests.exceptions.SSLError(ssl.SSLEOFError("EOF occurred in violation of protocol"))
    )
    assert not _is_transient_transport_error(
        requests.exceptions.SSLError(ssl.SSLCertVerificationError(1, "certificate verify failed"))
    )
    assert not _is_transient_transport_error(requests.exceptions.SSLError("generic ssl handshake error"))


def test_worker_thread_retry_resets_only_failing_worker_client():
    ds = _make_alpaca_data()
    closed = []
    worker_clients = {}
    attempts = {"t1": 0}

    class FakeSession:
        def __init__(self, label):
            self.label = label

        def close(self):
            closed.append(self.label)

    class ThreadStockClient:
        def __init__(self, *args, **kwargs):
            self._session = FakeSession(threading.current_thread().name)

        def get_stock_latest_quote(self, req):
            tname = threading.current_thread().name
            if tname == "t1":
                attempts["t1"] += 1
                if attempts["t1"] == 1:
                    raise ssl.SSLEOFError("UNEXPECTED_EOF_WHILE_READING")
            return {
                "MSFT": SimpleNamespace(
                    bid_price=410.0,
                    ask_price=410.5,
                    timestamp=dt.datetime(2026, 12, 21, 15, 0, tzinfo=dt.timezone.utc),
                    exchange="V",
                )
            }

    def run_worker():
        tname = threading.current_thread().name
        q = ds.get_quote(Asset("MSFT", Asset.AssetType.STOCK))
        assert q.bid == 410.0
        worker_clients[tname] = ds._get_stock_client()

    with (
        patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", ThreadStockClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep"),
    ):
        owner_before = ds._get_stock_client()
        t1 = threading.Thread(target=run_worker, name="t1")
        t2 = threading.Thread(target=run_worker, name="t2")
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)
        owner_after = ds._get_stock_client()

    assert attempts["t1"] == 2
    assert owner_before is owner_after
    assert worker_clients["t1"] is not worker_clients["t2"]
    assert worker_clients["t1"] is not owner_after
    assert closed == ["t1"]


def test_get_bars_retries_on_ssl_eof_and_propagates_invalid_bars_without_retry():
    from lumibot.data_sources.exceptions import InvalidBars

    ds = _make_alpaca_data()
    ts = pd.Timestamp("2026-12-18 00:00:00", tz="UTC")
    sample_df = pd.DataFrame(
        {"open": [50.0], "high": [51.0], "low": [49.0], "close": [50.5], "volume": [500]},
        index=pd.MultiIndex.from_tuples([("NVDA", ts)], names=["symbol", "timestamp"]),
    )
    attempts = {"n": 0}

    class FlakyBatchClient:
        def __init__(self, *args, **kwargs):
            self._session = SimpleNamespace(close=lambda: None)

        def get_stock_bars(self, req):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise ssl.SSLEOFError("EOF occurred in violation of protocol")
            return SimpleNamespace(df=sample_df)

    with (
        patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", FlakyBatchClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        bars_map = ds.get_bars([Asset("NVDA", Asset.AssetType.STOCK)], length=1, timestep="day")

    assert attempts["n"] == 2
    assert sleep_mock.call_count == 1
    assert len(bars_map) == 1

    # InvalidBars must fail fast without retrying.
    invalid_attempts = {"n": 0}

    class InvalidBatchClient:
        def __init__(self, *args, **kwargs):
            self._session = SimpleNamespace(close=lambda: None)

        def get_stock_bars(self, req):
            invalid_attempts["n"] += 1
            raise InvalidBars("corrupt bar")

    ds_invalid = _make_alpaca_data()
    with (
        patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", InvalidBatchClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock2,
    ):
        with pytest.raises(InvalidBars):
            ds_invalid.get_bars([Asset("NVDA", Asset.AssetType.STOCK)], length=1, timestep="day")

    assert invalid_attempts["n"] == 1
    assert sleep_mock2.call_count == 0


def test_get_bars_propagates_client_construction_errors():
    ds = _make_alpaca_data()

    class BrokenStockClient:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("broken stock client init")

    with (
        patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", BrokenStockClient),
        patch("lumibot.data_sources.alpaca_data.time.sleep") as sleep_mock,
    ):
        with pytest.raises(RuntimeError, match="broken stock client init"):
            ds.get_bars([Asset("AAPL", Asset.AssetType.STOCK)], length=1, timestep="day")

    assert sleep_mock.call_count == 0


def test_reset_auth_failure_closes_worker_adapter_sessions_without_touching_injected():
    ds = _make_alpaca_data()
    closed = []

    class TrackedClient:
        def __init__(self, *args, **kwargs):
            label = threading.current_thread().name
            self._session = SimpleNamespace(close=lambda lbl=label: closed.append(lbl))

    with patch("lumibot.data_sources.alpaca_data.StockHistoricalDataClient", TrackedClient):
        ds._get_stock_client()
        t1 = threading.Thread(target=ds._get_stock_client, name="worker-reauth")
        t1.start()
        t1.join(timeout=5)
        ds.reset_auth_failure()

    assert "worker-reauth" in closed
    assert len(closed) == 2

    injected = MagicMock()
    injected._session = MagicMock()
    ds_injected = _make_alpaca_data(provided_clients=(injected, None, None))
    ds_injected.reset_auth_failure()
    injected._session.close.assert_not_called()


