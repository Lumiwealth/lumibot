"""Comprehensive offline unit tests for Webull, Tastytrade, and Public.com data sources."""

from __future__ import annotations

import json
import math
import sys
import types
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from zoneinfo import ZoneInfo

from lumibot.data_sources.public_data import (
    PublicData,
    _extract_session_bars,
    _select_bars_period,
)
from lumibot.data_sources.tastytrade_data import (
    TastytradeData,
    _chains_cache_ttl,
    _finite,
    _non_negative_finite,
    _positive_finite,
    _snapshot,
)
from lumibot.data_sources.webull_data import WebullData, _timestamp
from lumibot.data_sources.webull_stream import WebullMarketStream
from lumibot.entities import Asset, AssetsMapping, Bars, Chains, Quote
from lumibot.tools.tastytrade_helpers import TastytradeError
from lumibot.tools.webull_helpers import LIVE_HOST, WebullAPIError

NY_TZ = ZoneInfo("America/New_York")


def _json_response(payload, status_code=200):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = payload
    resp.raise_for_status.return_value = None
    return resp


def _make_webull_client():
    client = MagicMock()
    client.instrument = MagicMock()
    client.market_data = MagicMock()
    client.option_market_data = MagicMock()
    client.crypto_market_data = MagicMock()
    client.futures_market_data = MagicMock()
    return client


# =============================================================================
# 1. WebullData tests (lumibot/data_sources/webull_data.py)
# =============================================================================


class TestWebullDataHelpersAndConfig:
    def test_timestamp_variants(self):
        assert _timestamp(None) is None
        assert _timestamp("") is None
        ts_ms = _timestamp("1700000000000")
        assert ts_ms == pd.Timestamp(1700000000000, unit="ms", tz="UTC")
        ts_iso = _timestamp("2025-06-15T14:30:00Z")
        assert ts_iso == pd.Timestamp("2025-06-15T14:30:00Z")

    def test_env_float_parsing(self, monkeypatch):
        monkeypatch.delenv("TEST_WB_FLOAT", raising=False)
        assert WebullData._env_float("TEST_WB_FLOAT", 42.5) == 42.5
        monkeypatch.setenv("TEST_WB_FLOAT", "   ")
        assert WebullData._env_float("TEST_WB_FLOAT", 10.0) == 10.0
        monkeypatch.setenv("TEST_WB_FLOAT", "12.75")
        assert WebullData._env_float("TEST_WB_FLOAT", 10.0) == 12.75
        monkeypatch.setenv("TEST_WB_FLOAT", "nan")
        assert WebullData._env_float("TEST_WB_FLOAT", 9.0) == 9.0
        monkeypatch.setenv("TEST_WB_FLOAT", "inf")
        assert WebullData._env_float("TEST_WB_FLOAT", 9.0) == 9.0
        monkeypatch.setenv("TEST_WB_FLOAT", "not-a-float")
        assert WebullData._env_float("TEST_WB_FLOAT", 7.0) == 7.0

    def test_new_york_now_and_cache_clock(self):
        ds = WebullData({"PAPER": True}, data_client=_make_webull_client())
        assert isinstance(ds._cache_clock(), float)
        default_now = ds._new_york_now()
        assert default_now.tzinfo == NY_TZ

        # Aware clock converted to NY
        ds._new_york_clock = lambda: datetime(2026, 6, 10, 15, 0, tzinfo=timezone.utc)
        assert ds._new_york_now() == datetime(2026, 6, 10, 11, 0, tzinfo=NY_TZ)

        # Naive clock localized to NY
        ds._new_york_clock = lambda: datetime(2026, 6, 10, 11, 0)
        assert ds._new_york_now() == datetime(2026, 6, 10, 11, 0, tzinfo=NY_TZ)

    def test_expiration_close_sessions_and_empty(self):
        WebullData._expiration_close.cache_clear()
        close_ts = pd.Timestamp("2026-06-12 16:00:00-04:00")
        cal_open = MagicMock()
        cal_open.schedule.return_value = pd.DataFrame({"market_close": [close_ts]})
        cal_closed = MagicMock()
        cal_closed.schedule.return_value = pd.DataFrame()

        with patch("pandas_market_calendars.get_calendar", side_effect=[cal_open, cal_closed]):
            assert WebullData._expiration_close("2026-06-12", "CBOE_Equity_Options") == close_ts
            assert WebullData._expiration_close("2026-06-14", "CBOE_Equity_Options") is None
        WebullData._expiration_close.cache_clear()

    def test_lazy_client_and_dividends_and_stock_symbol(self):
        sentinel = _make_webull_client()
        with patch("lumibot.data_sources.webull_data.make_client", return_value=sentinel) as mc:
            ds = WebullData({"APP_KEY": "k", "APP_SECRET": "s", "PAPER": False})
            assert ds.is_paper is False
            assert ds.client is sentinel
            assert ds.client is sentinel
            mc.assert_called_once()

        assert ds.get_yesterday_dividends([Asset("AAPL")]) == AssetsMapping({})
        assert WebullData._stock_symbol("AAPL") == Asset("AAPL")
        with pytest.raises(ValueError, match="US stocks and ETFs"):
            WebullData._stock_symbol(Asset("BTC", asset_type=Asset.AssetType.CRYPTO))

    def test_optional_finite_float_edge_cases(self):
        assert WebullData._optional_finite_float("123.45", "price") == 123.45
        assert WebullData._optional_finite_float("NaN", "price") is None
        assert WebullData._optional_finite_float("Infinity", "price") is None
        # Huge finite Decimal overflows float to inf -> None
        assert WebullData._optional_finite_float("1e400", "price") is None
        with pytest.raises(ValueError, match="valid price"):
            WebullData._optional_finite_float("bad", "price")


class TestWebullDataRealtimeAndLifecycle:
    def test_realtime_instrument_mapping(self):
        stock = Asset("AAPL")
        fut = Asset("ESZ26", asset_type=Asset.AssetType.FUTURE)
        crypto = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

        assert WebullData._realtime_instrument(stock) == ("AAPL", "US_STOCK")
        assert WebullData._realtime_instrument(fut) == ("ESZ26", "US_FUTURES")
        assert WebullData._realtime_instrument((crypto, usd)) == ("BTCUSD", "US_CRYPTO")
        # Tuple whose base is STOCK falls through to stock branch
        assert WebullData._realtime_instrument((stock, usd)) == ("AAPL", "US_STOCK")
        with pytest.raises(ValueError, match="realtime bars"):
            WebullData._realtime_instrument(usd)

    def test_realtime_bars_start_get_cancel_shutdown(self):
        ds = WebullData({"PAPER": True}, data_client=_make_webull_client())
        stock = Asset("AAPL")
        assert ds.get_realtime_bars(stock) is None
        # Cancel when no stream exists is a safe no-op
        ds.cancel_realtime_bars(stock)
        # Shutdown when no stream exists
        ds.shutdown()

        fake_stream = MagicMock()
        fake_stream.bars.return_value = [{"close": 200.0}]
        fake_stream.cancel.side_effect = [False, True]

        with patch("lumibot.data_sources.webull_stream.WebullMarketStream", return_value=fake_stream) as cls:
            ds.start_realtime_bars(stock, keep_bars=15)
            ds.start_realtime_bars(Asset("MSFT"), keep_bars=20)
            cls.assert_called_once_with(ds._config, paper=True)
            assert fake_stream.start.call_count == 2
            assert ds.get_realtime_bars(stock) == [{"close": 200.0}]

            # First cancel returns False -> stream stays open
            ds.cancel_realtime_bars(stock)
            assert ds._market_stream is fake_stream
            fake_stream.close.assert_not_called()

            # Second cancel returns True -> closes and clears stream
            ds.cancel_realtime_bars(Asset("MSFT"))
            assert ds._market_stream is None
            fake_stream.close.assert_called_once()

            # Start again then call shutdown
            ds.start_realtime_bars(stock)
            ds.shutdown()
            assert fake_stream.close.call_count == 2


class TestWebullDataOptionsAndChains:
    def test_option_contracts_pagination_and_cursor_loop(self):
        client = _make_webull_client()
        client.instrument.list_option_contracts.side_effect = [
            _json_response({"data": [{"symbol": "A1"}], "pagination_key": "c1"}),
            _json_response({"data": [{"symbol": "A2"}], "pagination_key": None}),
        ]
        ds = WebullData({"PAPER": True}, data_client=client)
        rows = ds.option_contracts(Asset("AAPL"))
        assert [r["symbol"] for r in rows] == ["A1", "A2"]

        # Repeated pagination cursor raises WebullAPIError
        client.instrument.list_option_contracts.side_effect = [
            _json_response({"data": [{"symbol": "A1"}], "pagination_key": "loop"}),
            _json_response({"data": [{"symbol": "A2"}], "pagination_key": "loop"}),
        ]
        with pytest.raises(WebullAPIError, match="repeated cursor"):
            ds.option_contracts(Asset("AAPL"))

    def test_option_symbol_lookup_cache_and_errors(self):
        client = _make_webull_client()
        ds = WebullData({"PAPER": True}, data_client=client)

        with pytest.raises(ValueError, match="expiry, strike and right"):
            ds.option_symbol(Asset("AAPL", asset_type=Asset.AssetType.OPTION, strike=150.0))

        opt = Asset(
            "AAPL",
            asset_type=Asset.AssetType.OPTION,
            expiration=date(2026, 7, 17),
            strike=150.0,
            right="call",
            multiplier=100,
        )
        client.instrument.list_option_contracts.return_value = _json_response(
            {
                "data": [
                    {
                        "symbol": "AAPL260717C00150000",
                        "expiration_date": "2026-07-17",
                        "option_type": "CALL",
                        "strike_price": "150.0",
                    },
                    {
                        "symbol": "AAPL260717P00150000",
                        "expiration_date": "2026-07-17",
                        "option_type": "PUT",
                        "strike_price": "150.0",
                    },
                ]
            }
        )
        assert ds.option_symbol(opt) == "AAPL260717C00150000"
        # Second call served from cache
        assert ds.option_symbol(opt) == "AAPL260717C00150000"
        assert client.instrument.list_option_contracts.call_count == 1

        # Zero matches raises ValueError
        opt_missing = Asset(
            "AAPL",
            asset_type=Asset.AssetType.OPTION,
            expiration=date(2026, 8, 21),
            strike=200.0,
            right="PUT",
        )
        client.instrument.list_option_contracts.return_value = _json_response({"data": []})
        with pytest.raises(ValueError, match="exactly one matching"):
            ds.option_symbol(opt_missing)

    def test_chain_copy_filtering_today_expiry_and_deep_copy(self):
        ds = WebullData(
            {"PAPER": True, "OPTION_CALENDARS": {"CUSTOM": "CBOE_Equity_Options"}},
            data_client=_make_webull_client(),
        )
        ds._new_york_clock = lambda: datetime(2026, 6, 12, 16, 10, tzinfo=NY_TZ)
        assert ds._chain_copy(Chains({}), "SPY") == Chains({})

        # Mock _expiration_close: SPY closes at 16:15 (still open at 16:10), AAPL closes at 16:00 (expired)
        def fake_close(day, cal):
            if cal == "CBOE_Index_Options":
                return datetime(2026, 6, 12, 16, 15, tzinfo=NY_TZ)
            return datetime(2026, 6, 12, 16, 0, tzinfo=NY_TZ)

        raw = Chains(
            {
                "Multiplier": 100,
                "Exchange": "SMART",
                "Chains": {
                    "CALL": {
                        "2026-06-11": [500.0],  # past -> dropped
                        "2026-06-12": [505.0],  # today
                        "2026-06-19": [510.0],  # future
                        "2026-06-26": [],  # empty -> dropped
                    },
                    "PUT": {},
                },
            }
        )
        with patch.object(WebullData, "_expiration_close", side_effect=fake_close):
            spy_copy = ds._chain_copy(raw, "SPY")
            assert "2026-06-11" not in spy_copy["Chains"]["CALL"]
            assert "2026-06-12" in spy_copy["Chains"]["CALL"]
            assert "2026-06-19" in spy_copy["Chains"]["CALL"]
            assert "2026-06-26" not in spy_copy["Chains"]["CALL"]
            # Mutating copy does not mutate original
            spy_copy["Chains"]["CALL"]["2026-06-19"].append(999.0)
            assert raw["Chains"]["CALL"]["2026-06-19"] == [510.0]

            aapl_copy = ds._chain_copy(raw, "AAPL")
            assert "2026-06-12" not in aapl_copy["Chains"]["CALL"]
            assert "2026-06-19" in aapl_copy["Chains"]["CALL"]

            # All expired -> empty Chains({})
            only_expired = Chains({"Multiplier": 100, "Chains": {"CALL": {"2026-06-11": [100.0]}}})
            assert ds._chain_copy(only_expired, "AAPL") == Chains({})

    def test_get_chains_filters_caching_window_multipliers_and_errors(self, monkeypatch):
        client = _make_webull_client()
        ds = WebullData({"PAPER": True}, data_client=client)
        ds._new_york_clock = lambda: datetime(2026, 6, 10, 10, 0, tzinfo=NY_TZ)
        now = [1000.0]
        ds._cache_clock = lambda: now[0]
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "60")

        # Invalid strike_window_pct
        with pytest.raises(ValueError, match="finite and nonnegative"):
            ds.get_chains("AAPL", strike_window_pct=-0.1)
        with pytest.raises(ValueError, match="finite and nonnegative"):
            ds.get_chains("AAPL", strike_window_pct=float("inf"))

        # Empty rows
        client.instrument.list_option_contracts.return_value = _json_response({"data": []})
        assert ds.get_chains("AAPL", start_date="2026-06-12", end_date="2026-06-26", option_type="call",
                             strike_price_gte=100, strike_price_lte=200) == Chains({})

        # All malformed rows skipped -> empty
        client.instrument.list_option_contracts.return_value = _json_response(
            {"data": [{"option_type": "INVALID", "expiration_date": "2026-06-19", "strike_price": "100", "multiplier": "100"}]}
        )
        assert ds.get_chains("AAPL") == Chains({})

        # Mixed multipliers including 100 -> warns and keeps 100; non-symbol row allowed
        client.instrument.list_option_contracts.return_value = _json_response(
            {
                "data": [
                    {"symbol": "AAPL260619C00150000", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "150", "multiplier": "100"},
                    {"option_type": "PUT", "expiration_date": "2026-06-19", "strike_price": "140", "multiplier": "100"},
                    {"symbol": "AAPL1_ADJ", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "155", "multiplier": "50"},
                ]
            }
        )
        chains = ds.get_chains("AAPL")
        assert chains["Multiplier"] == 100
        assert chains["Chains"]["CALL"]["2026-06-19"] == [150.0]
        assert chains["Chains"]["PUT"]["2026-06-19"] == [140.0]

        # Exact cache hit within TTL
        client.instrument.list_option_contracts.reset_mock()
        chains2 = ds.get_chains(Asset("AAPL"))
        assert chains2["Chains"]["CALL"]["2026-06-19"] == [150.0]
        client.instrument.list_option_contracts.assert_not_called()

        # ttl == 0 bypasses cache read and write
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "0")
        chains_nocache = ds.get_chains(Asset("AAPL"))
        assert chains_nocache["Chains"]["CALL"]["2026-06-19"] == [150.0]
        assert client.instrument.list_option_contracts.call_count == 1
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "60")

        # Mixed multipliers without 100 -> ValueError
        now[0] = 2000.0
        client.instrument.list_option_contracts.return_value = _json_response(
            {
                "data": [
                    {"symbol": "X1", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "10", "multiplier": "10"},
                    {"symbol": "X2", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "20", "multiplier": "50"},
                ]
            }
        )
        with pytest.raises(ValueError, match="mixed option contract multipliers"):
            ds.get_chains("AAPL")

        # Ambiguous symbols for same series -> ValueError
        client.instrument.list_option_contracts.return_value = _json_response(
            {
                "data": [
                    {"symbol": "SYM_A", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "150", "multiplier": "100"},
                    {"symbol": "SYM_B", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "150", "multiplier": "100"},
                ]
            }
        )
        with pytest.raises(ValueError, match="Ambiguous Webull option symbols"):
            ds.get_chains("AAPL")

        # Fractional single multiplier
        client.instrument.list_option_contracts.return_value = _json_response(
            {
                "data": [
                    {"symbol": "FRAC1", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "150", "multiplier": "10.5"},
                ]
            }
        )
        frac_chains = ds.get_chains("FRAC")
        assert frac_chains["Multiplier"] == 10.5

    def test_get_chains_strike_window_and_cache_eviction(self, monkeypatch):
        client = _make_webull_client()
        ds = WebullData({"PAPER": True}, data_client=client)
        ds._new_york_clock = lambda: datetime(2026, 6, 10, 10, 0, tzinfo=NY_TZ)
        now = [100.0]
        ds._cache_clock = lambda: now[0]
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "60")

        # Explicit strike_window_pct when quote fails raises ValueError
        with patch.object(ds, "get_quote", side_effect=RuntimeError("no quote")):
            with pytest.raises(ValueError, match="positive reference price"):
                ds.get_chains("AAPL", strike_window_pct=0.1)

        # Env strike_window_pct when quote returns None proceeds without bounds
        monkeypatch.setenv("LUMIBOT_WEBULL_CHAINS_STRIKE_WINDOW_PCT", "0.1")
        client.instrument.list_option_contracts.return_value = _json_response(
            {"data": [{"symbol": "AAPL_C", "option_type": "CALL", "expiration_date": "2026-06-19", "strike_price": "100", "multiplier": "100"}]}
        )
        with patch.object(ds, "get_quote", return_value=Quote(Asset("AAPL"), price=None)):
            res = ds.get_chains("AAPL")
            assert res["Chains"]["CALL"]["2026-06-19"] == [100.0]
        monkeypatch.delenv("LUMIBOT_WEBULL_CHAINS_STRIKE_WINDOW_PCT")

        # Window cache hit within drift, miss on large drift
        client.instrument.list_option_contracts.reset_mock()
        with patch.object(ds, "get_quote", return_value=Quote(Asset("MSFT"), price=400.0)):
            c1 = ds.get_chains("MSFT", strike_window_pct=0.10)
            assert c1["Chains"]["CALL"]["2026-06-19"] == [100.0]
            assert client.instrument.list_option_contracts.call_count == 1
        # Small spot move (400 -> 402, 0.5% <= 2% max_drift): hits _window_chains_cache
        with patch.object(ds, "get_quote", return_value=Quote(Asset("MSFT"), price=402.0)):
            c2 = ds.get_chains("MSFT", strike_window_pct=0.10)
            assert c2["Chains"]["CALL"]["2026-06-19"] == [100.0]
            assert client.instrument.list_option_contracts.call_count == 1
        # Large spot move (400 -> 450, 12.5% > 2%): misses window cache and re-fetches
        with patch.object(ds, "get_quote", return_value=Quote(Asset("MSFT"), price=450.0)):
            ds.get_chains("MSFT", strike_window_pct=0.10)
            assert client.instrument.list_option_contracts.call_count == 2

        # Cache eviction beyond 128 entries for both caches
        dummy = Chains({"Multiplier": 100, "Chains": {"CALL": {"2026-06-19": [100.0]}}})
        for i in range(130):
            ds._chains_cache[(f"S{i}", ())] = (1.0, dummy)
            ds._window_chains_cache[(f"S{i}", None, None, None, 0.1)] = (1.0, 100.0, dummy)
        with patch.object(ds, "get_quote", return_value=Quote(Asset("NVDA"), price=120.0)):
            ds.get_chains("NVDA", strike_window_pct=0.10)
        assert len(ds._chains_cache) <= 128
        assert len(ds._window_chains_cache) <= 128


class TestWebullDataQuotesFuturesAndBars:
    def test_futures_contract_and_snapshot_fallback(self):
        client = _make_webull_client()
        ds = WebullData({"PAPER": True}, data_client=client)

        client.instrument.get_futures_instrument.return_value = _json_response(
            [{"symbol": "ESZ26", "code": "ES"}]
        )
        assert ds.futures_contract("esz26") == {"symbol": "ESZ26", "code": "ES"}
        # Second call cached
        assert ds.futures_contract("ESZ26") == {"symbol": "ESZ26", "code": "ES"}
        assert client.instrument.get_futures_instrument.call_count == 1

        client.instrument.get_futures_instrument.return_value = _json_response([{"symbol": "OTHER"}])
        with pytest.raises(ValueError, match="exact dated futures contract"):
            ds.futures_contract("NQZ26")

        # MAIN alias: 1 row vs != 1 row
        client.futures_market_data.get_futures_snapshot.return_value = _json_response(
            [{"symbol": "ESZ26", "price": "5500", "quote_time": "1700000000000"}]
        )
        assert ds._futures_snapshot("ESMAIN")["symbol"] == "ESZ26"
        client.futures_market_data.get_futures_snapshot.return_value = _json_response([])
        assert ds._futures_snapshot("ESMAIN") is None

        # 417 ILLEGAL_PARAMETER fallback via code+"main"
        err_417 = MagicMock()
        err_417.get_http_status = lambda: 417
        err_417.get_error_code = lambda: "ILLEGAL_PARAMETER"
        client.futures_market_data.get_futures_snapshot.side_effect = [
            err_417,
            _json_response([{"symbol": "ESZ26", "price": "5510", "quote_time": "1700000000000"}]),
        ]
        # read_json converts raised exception into WebullAPIError
        def fail_417(*args, **kwargs):
            exc = RuntimeError("417")
            exc.get_http_status = lambda: 417
            exc.get_error_code = lambda: "ILLEGAL_PARAMETER"
            raise exc

        client.futures_market_data.get_futures_snapshot.side_effect = [
            fail_417,
        ]
        # Use side_effect function to handle both calls cleanly
        calls = {"n": 0}
        def fut_snap_side_effect(sym, cat):
            calls["n"] += 1
            if calls["n"] == 1:
                exc = RuntimeError("417")
                exc.get_http_status = lambda: 417
                exc.get_error_code = lambda: "ILLEGAL_PARAMETER"
                raise exc
            return _json_response([{"symbol": "ESZ26", "price": "5510", "quote_time": "1700000000000"}])

        client.futures_market_data.get_futures_snapshot.side_effect = fut_snap_side_effect
        snap = ds._futures_snapshot("ESZ26")
        assert snap["price"] == "5510"

        # Non-417 WebullAPIError re-raises
        def fail_500(sym, cat):
            exc = RuntimeError("500")
            exc.get_http_status = lambda: 500
            exc.get_error_code = lambda: "SERVER_ERROR"
            raise exc

        client.futures_market_data.get_futures_snapshot.side_effect = fail_500
        with pytest.raises(WebullAPIError):
            ds._futures_snapshot("ESZ26")

    def test_get_quote_all_asset_types_and_errors(self):
        client = _make_webull_client()
        ds = WebullData({"PAPER": True}, data_client=client)

        # Stock (string asset)
        client.market_data.get_snapshot.return_value = _json_response(
            [
                {
                    "symbol": "AAPL",
                    "price": "195.50",
                    "bid": "195.40",
                    "ask": "195.60",
                    "bid_size": "10",
                    "ask_size": "20",
                    "volume": "NaN",
                    "quote_time": "1700000000000",
                    "last_trade_time": "1700000001000",
                }
            ]
        )
        q = ds.get_quote("AAPL")
        assert q.price == 195.50
        assert q.bid == 195.40
        assert q.volume is None
        assert ds.get_last_price("AAPL") == 195.50

        # Crypto missing quote currency -> ValueError
        btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
        with pytest.raises(ValueError, match="explicit quote currency"):
            ds.get_quote(btc)

        client.crypto_market_data.get_crypto_snapshot.return_value = _json_response(
            [{"symbol": "BTCUSD", "price": "68000", "quote_time": "1700000000000"}]
        )
        assert ds.get_quote(btc, quote=usd).price == 68000.0

        # Future / Cont future
        client.futures_market_data.get_futures_snapshot.return_value = _json_response(
            [{"symbol": "ESZ26", "price": "5600", "quote_time": "1700000000000"}]
        )
        fut = Asset("ESZ26", asset_type=Asset.AssetType.FUTURE)
        assert ds.get_quote(fut).price == 5600.0

        # Option
        opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 7, 17), strike=150.0, right="CALL")
        ds._option_symbols[("AAPL", "2026-07-17", "CALL", Decimal("150.0"), Decimal("100"))] = "AAPL260717C00150000"
        client.option_market_data.get_option_snapshot.return_value = _json_response(
            [{"symbol": "AAPL260717C00150000", "price": "5.25", "quote_time": "1700000000000"}]
        )
        assert ds.get_quote(opt).price == 5.25

        # Unsupported asset type
        with pytest.raises(ValueError, match="unavailable"):
            ds.get_quote(usd)

        # Missing row / missing timestamp
        with pytest.raises(ValueError, match="did not return a snapshot"):
            WebullData._quote_from_snapshot(Asset("AAPL"), None)
        with pytest.raises(ValueError, match="snapshot timestamp"):
            WebullData._quote_from_snapshot(Asset("AAPL"), {"symbol": "AAPL", "price": "10"})

    def test_daily_range_equity_option_crypto_and_errors(self):
        client = _make_webull_client()
        ds = WebullData({"PAPER": True}, data_client=client)

        # Empty response -> None
        client.market_data.get_batch_history_bar.return_value = _json_response({"result": []})
        assert ds.get_equity_daily_range("AAPL", "2026-01-02", "2026-01-05") is None

        # Equity daily bars (dict envelope + omitted volume preserved as NaN)
        d1 = int(pd.Timestamp("2026-01-02 09:30:00", tz="America/New_York").timestamp() * 1000)
        d2 = int(pd.Timestamp("2026-01-05 09:30:00", tz="America/New_York").timestamp() * 1000)
        client.market_data.get_batch_history_bar.return_value = _json_response(
            {
                "result": [
                    {
                        "symbol": "AAPL",
                        "result": [
                            {"time": str(d1), "open": "100", "high": "105", "low": "99", "close": "104"},
                            {"time": str(d2), "open": "104", "high": "106", "low": "103", "close": "105", "volume": "5000"},
                        ],
                    }
                ]
            }
        )
        sched = pd.DataFrame(
            {
                "market_close": [
                    pd.Timestamp("2026-01-02 16:00:00", tz="America/New_York"),
                    pd.Timestamp("2026-01-05 16:00:00", tz="America/New_York"),
                ]
            },
            index=pd.DatetimeIndex(["2026-01-02", "2026-01-05"]),
        )
        with patch("lumibot.tools.helpers.get_trading_days", return_value=sched):
            df = ds.get_equity_daily_range("AAPL", "2026-01-02", "2026-01-05")
        assert len(df) == 2
        assert math.isnan(df.iloc[0]["volume"])
        assert df.iloc[1]["close"] == 105.0

        # Crypto daily bars (list envelope, continuous=True shifts index +1 day)
        client.crypto_market_data.get_crypto_history_bar.return_value = _json_response(
            [
                {
                    "symbol": "BTCUSD",
                    "result": [
                        {"time": str(d1), "open": "60000", "high": "61000", "low": "59000", "close": "60500", "volume": "12"},
                    ],
                }
            ]
        )
        cdf = ds.get_crypto_daily_range("BTCUSD", pd.Timestamp("2026-01-02", tz="UTC"), pd.Timestamp("2026-01-05", tz="UTC"))
        assert len(cdf) == 1
        assert cdf.iloc[0]["close"] == 60500.0

        # Option daily bars pagination when len(page) >= count, and stalled cursor error
        # Construct 200 rows for continuous=True to trigger len(page) >= count branch
        base_ts = pd.Timestamp("2026-01-10 00:00:00", tz="America/New_York")
        page_200 = [
            {"time": str(int((base_ts - timedelta(days=i)).timestamp() * 1000)), "open": "1", "high": "2", "low": "1", "close": "2", "volume": "1"}
            for i in range(200)
        ]
        client.crypto_market_data.get_crypto_history_bar.side_effect = [
            _json_response([{"symbol": "BTCUSD", "result": page_200}]),
            _json_response([{"symbol": "BTCUSD", "result": []}]),
        ]
        cdf2 = ds.get_crypto_daily_range("BTCUSD", "2025-06-01", "2026-01-10")
        assert len(cdf2) == 200

        # Stalled cursor (oldest >= cursor) raises WebullAPIError
        future_ts = int(pd.Timestamp("2030-01-01", tz="UTC").timestamp() * 1000)
        stalled_page = [{"time": str(future_ts), "open": "1", "high": "2", "low": "1", "close": "2"}] * 200
        client.crypto_market_data.get_crypto_history_bar.side_effect = [
            _json_response([{"symbol": "BTCUSD", "result": stalled_page}])
        ]
        with pytest.raises(WebullAPIError, match="cursor did not advance"):
            ds.get_crypto_daily_range("BTCUSD", "2026-01-01", "2026-01-05")

        # Option daily wrapper
        client.option_market_data.get_option_history_bars.return_value = _json_response([])
        assert ds.get_option_daily_range("AAPL260717C00150000", "2026-01-02", "2026-01-05") is None

    def test_get_historical_prices_and_minute_range(self):
        client = _make_webull_client()
        ds = WebullData({"PAPER": True}, data_client=client)
        now = pd.Timestamp("2026-06-10 15:00:00", tz="America/New_York")
        ds.get_datetime = lambda: now

        # Validation errors
        with pytest.raises(ValueError, match="minute and daily"):
            ds.get_historical_prices("AAPL", 5, timestep="hour")
        with pytest.raises(ValueError, match="positive bar count"):
            ds.get_historical_prices("AAPL", 0, timestep="day")
        with pytest.raises(ValueError, match="explicit quote currency"):
            ds.get_historical_prices(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), 5, timestep="day")

        # Daily stock, option, crypto paths
        daily_df = pd.DataFrame(
            {"open": [100.0, 101.0], "high": [102.0, 103.0], "low": [99.0, 100.0], "close": [101.0, 102.0], "volume": [10.0, 20.0]},
            index=pd.DatetimeIndex([now - timedelta(days=2), now - timedelta(days=1)], name="datetime"),
        )
        with patch.object(ds, "get_equity_daily_range", return_value=daily_df):
            bars = ds.get_historical_prices("AAPL", 1, timestep="day")
            assert isinstance(bars, Bars)
            assert len(bars.df) == 1
        with patch.object(ds, "get_equity_daily_range", return_value=None):
            assert ds.get_historical_prices("AAPL", 1, timestep="day") is None
        # All rows > end -> returns None
        future_df = daily_df.copy()
        future_df.index = pd.DatetimeIndex([now + timedelta(days=1), now + timedelta(days=2)], name="datetime")
        with patch.object(ds, "get_equity_daily_range", return_value=future_df):
            assert ds.get_historical_prices("AAPL", 1, timestep="day") is None

        # Crypto daily & Option daily
        usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
        with patch.object(ds, "get_crypto_daily_range", return_value=daily_df):
            cbars = ds.get_historical_prices(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), 2, timestep="day", quote=usd)
            assert len(cbars.df) == 2

        opt = Asset("AAPL", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 7, 17), strike=150.0, right="CALL")
        ds._option_symbols[("AAPL", "2026-07-17", "CALL", Decimal("150.0"), Decimal("100"))] = "AAPL260717C00150000"
        with patch.object(ds, "get_option_daily_range", return_value=daily_df):
            obars = ds.get_historical_prices(opt, 2, timestep="day")
            assert len(obars.df) == 2

        # get_minute_range validation
        with pytest.raises(ValueError, match="timezone-aware"):
            ds.get_minute_range("AAPL", datetime(2026, 6, 10, 9, 30), datetime(2026, 6, 10, 10, 0))
        with pytest.raises(ValueError, match="timezone-aware"):
            ds.get_minute_range("AAPL", now, now - timedelta(minutes=5))

        # Minute bars: stock, future, option, crypto, unsupported, errors
        t1 = int((now - timedelta(minutes=3)).timestamp() * 1000)
        t2 = int((now - timedelta(minutes=2)).timestamp() * 1000)
        t_inc = int(now.timestamp() * 1000)  # incomplete (index + 1min > end) -> excluded!
        client.market_data.get_batch_history_bar.return_value = _json_response(
            {
                "result": [
                    {
                        "symbol": "AAPL",
                        "result": [
                            {"time": str(t1), "open": "10", "high": "11", "low": "9", "close": "10.5", "volume": "5"},
                            {"time": str(t2), "open": "10.5", "high": "12", "low": "10", "close": "11.5", "volume": "8"},
                            {"time": str(t_inc), "open": "11.5", "high": "12", "low": "11", "close": "12", "volume": "1"},
                        ],
                    }
                ]
            }
        )
        mbars = ds.get_historical_prices("AAPL", 2, timestep="minute", include_after_hours=False)
        assert isinstance(mbars, Bars)
        assert len(mbars.df) == 2

        # Future minute bars + range with empty chunk advancing cursor
        t_early = int((now - timedelta(minutes=1250)).timestamp() * 1000)
        client.futures_market_data.get_futures_history_bars.side_effect = [
            _json_response([]),
            _json_response([{"symbol": "ESZ26", "result": [{"time": str(t_early), "open": "5000", "high": "5001", "low": "4999", "close": "5000.5", "volume": "2"}]}]),
            _json_response([]),
        ]
        # Span > 1200 min to force 2 windows where first is empty
        fut_df = ds.get_minute_range(
            Asset("ESZ26", asset_type=Asset.AssetType.FUTURE),
            now - timedelta(minutes=1300),
            now,
        )
        assert fut_df is not None and len(fut_df) == 1

        # Option minute bars
        client.option_market_data.get_option_history_bars.return_value = _json_response(
            [{"symbol": "AAPL260717C00150000", "result": [{"time": str(t1), "open": "1", "high": "2", "low": "1", "close": "1.5", "volume": "3"}]}]
        )
        assert ds.get_historical_prices(opt, 1, timestep="minute") is not None

        # Crypto minute bars: missing quote -> ValueError; oldest > cursor breaks cleanly -> None
        with pytest.raises(ValueError, match="explicit quote currency"):
            ds.get_historical_prices(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), 1, timestep="minute")

        future_ms = int((now + timedelta(hours=1)).timestamp() * 1000)
        client.crypto_market_data.get_crypto_history_bar.return_value = _json_response(
            [{"symbol": "BTCUSD", "result": [{"time": str(future_ms), "open": "1", "high": "2", "low": "1", "close": "2", "volume": "1"}]}]
        )
        assert ds.get_historical_prices(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), 1, timestep="minute", quote=usd) is None

        # Stock oldest > cursor raises ValueError
        client.market_data.get_batch_history_bar.return_value = _json_response(
            [{"symbol": "AAPL", "result": [{"time": str(future_ms), "open": "1", "high": "2", "low": "1", "close": "2", "volume": "1"}]}]
        )
        with pytest.raises(ValueError, match="did not advance"):
            ds.get_historical_prices("AAPL", 1, timestep="minute")

        # Bar missing timestamp raises ValueError
        client.market_data.get_batch_history_bar.return_value = _json_response(
            [{"symbol": "AAPL", "result": [{"time": None, "open": "1", "high": "2", "low": "1", "close": "2", "volume": "1"}]}]
        )
        with pytest.raises(ValueError, match="without a timestamp"):
            ds.get_historical_prices("AAPL", 1, timestep="minute")

        # Empty rows with start=None breaks and returns None
        client.market_data.get_batch_history_bar.return_value = _json_response([])
        assert ds.get_historical_prices("AAPL", 1, timestep="minute") is None

        # Unsupported asset type in minute bars
        with pytest.raises(ValueError, match="equity, listed option, future or spot crypto"):
            ds.get_historical_prices(usd, 1, timestep="minute")


# =============================================================================
# 2. WebullMarketStream tests (lumibot/data_sources/webull_stream.py)
# =============================================================================


class TestWebullMarketStream:
    def _make_tick(self, symbol, ts_iso, price, volume):
        basic = MagicMock()
        basic.get_symbol.return_value = symbol
        basic.get_timestamp_as_utc.return_value = ts_iso
        tick = MagicMock()
        tick.get_price.return_value = price
        tick.get_volume.return_value = volume
        tick.get_basic.return_value = basic
        return tick

    def test_start_validation_refcount_and_live_subscribe(self):
        stream = WebullMarketStream({"APP_KEY": "k", "APP_SECRET": "s"}, paper=True)
        with pytest.raises(ValueError, match="keep_bars must be positive"):
            stream.start("AAPL", "US_STOCK", 0)

        # Prevent real thread execution by pre-populating _thread
        stream._thread = MagicMock()
        stream.state = "connecting"
        stream.start("AAPL", "US_STOCK", 10)
        # Re-subscribing bumps consumer refcount and keeps max(keep_bars)
        stream.start("AAPL", "US_STOCK", 25)
        assert stream._subscriptions[("US_STOCK", "AAPL")]["consumers"] == 2
        assert stream._subscriptions[("US_STOCK", "AAPL")]["keep"] == 25

        # Subscribe while connected succeeds
        stream._client = MagicMock()
        stream.state = "connected"
        stream.start("MSFT", "US_STOCK", 5)
        stream._client.subscribe.assert_called_once_with(["MSFT"], "US_STOCK", ["TICK"])

        # Subscribe failure rolls back subscription and raises RuntimeError
        stream._client.subscribe.side_effect = RuntimeError("boom")
        with pytest.raises(RuntimeError, match="rejected the market trade subscription"):
            stream.start("TSLA", "US_STOCK", 5)
        assert ("US_STOCK", "TSLA") not in stream._subscriptions

        # Closed stream rejects start
        stream._stop.set()
        with pytest.raises(RuntimeError, match="is closed"):
            stream.start("NVDA", "US_STOCK", 5)

    def test_subscribe_denied_splitting_and_on_connect_batching(self):
        stream = WebullMarketStream({"APP_KEY": "k", "APP_SECRET": "s"}, paper=True)
        stream._thread = MagicMock()
        client = MagicMock()

        # Register 22 symbols so _on_connect exercises 20-symbol batching
        symbols = [f"SYM{i}" for i in range(22)]
        for s in symbols:
            stream._subscriptions[("US_STOCK", s)] = {"consumers": 1, "keep": 5, "bars": {"stale": {}}}

        def sub_side_effect(syms, cat, types_):
            if "SYM1" in syms:
                exc = RuntimeError("denied")
                exc.get_error_code = lambda: "MARKET_DATA_NOT_SUBSCRIBED"
                raise exc

        client.subscribe.side_effect = sub_side_effect
        stream._subscriptions[("US_STOCK", "ALREADY_DENIED")] = {"consumers": 1, "keep": 5, "bars": {}, "denied": True}
        stream._on_connect(client, None, "sid-1")
        assert stream.state == "connected"
        assert stream._subscriptions[("US_STOCK", "SYM1")].get("denied") is True
        assert stream._subscriptions[("US_STOCK", "SYM0")]["bars"] == {}
        # Cancel an already-denied subscription skips unsubscribe
        assert stream.cancel("ALREADY_DENIED", "US_STOCK") is False
        client.unsubscribe.assert_not_called()

        # Denied symbol raises WebullAPIError on bars()
        with pytest.raises(WebullAPIError):
            stream.bars("SYM1", "US_STOCK")
        assert stream.bars("SYM0", "US_STOCK") is None
        assert stream.bars("UNKNOWN", "US_STOCK") is None

        # _on_subscribe transitions connected -> subscribed, leaves receiving alone
        stream._on_subscribe(client, None, "sid-1")
        assert stream.state == "subscribed"
        stream.state = "receiving"
        stream._on_subscribe(client, None, "sid-1")
        assert stream.state == "receiving"

        # _on_connect while stopped disconnects immediately
        stream._stop.set()
        stream._on_connect(client, None, "sid-2")
        client.disconnect.assert_called_once()

    def test_on_message_and_record_tick_vwap_eviction_and_out_of_order(self):
        stream = WebullMarketStream({"APP_KEY": "k", "APP_SECRET": "s"}, paper=True)
        stream._subscriptions[("US_STOCK", "AAPL")] = {"consumers": 1, "keep": 2, "bars": {}}
        stream._subscriptions[("US_STOCK", "DENIED")] = {"consumers": 1, "keep": 2, "bars": {}, "denied": True}

        # Ignored messages
        stream._on_message(None, "snapshot", self._make_tick("AAPL", "2026-06-10T14:00:01Z", "100", "5"))
        no_vol = MagicMock(spec=[])
        stream._on_message(None, "tick", no_vol)
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:01Z", "bad", "5"))
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:01Z", "0", "5"))
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:01Z", "100", "-1"))
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:01Z", "inf", "5"))
        assert stream.bars("AAPL", "US_STOCK") is None

        # Valid ticks in same 5s bucket -> aggregate OHLCV and VWAP
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:01Z", "100.0", "10"))
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:04Z", "102.0", "30"))
        assert stream.state == "receiving"
        # Out-of-order older tick ignored
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T13:59:50Z", "90.0", "5"))
        # Denied symbol ignored
        stream._on_message(None, "tick", self._make_tick("DENIED", "2026-06-10T14:00:04Z", "50.0", "5"))

        # Two newer buckets trigger eviction (keep=2)
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:06Z", "103.0", "10"))
        stream._on_message(None, "tick", self._make_tick("AAPL", "2026-06-10T14:00:11Z", "104.0", "10"))
        bars = stream.bars("AAPL", "US_STOCK")
        assert len(bars) == 2
        assert bars[0]["close"] == 103.0
        assert bars[1]["vwap"] == pytest.approx(104.0)

    def test_cancel_refcount_unsubscribe_errors_and_close(self):
        stream = WebullMarketStream({"APP_KEY": "k", "APP_SECRET": "s"}, paper=True)
        # Cancel missing when empty -> True
        assert stream.cancel("AAPL", "US_STOCK") is True

        stream._client = MagicMock()
        stream.state = "subscribed"
        stream._subscriptions[("US_STOCK", "AAPL")] = {"consumers": 2, "keep": 5, "bars": {}}
        stream._subscriptions[("US_STOCK", "MSFT")] = {"consumers": 1, "keep": 5, "bars": {}}

        # Cancel unknown while others exist -> False
        assert stream.cancel("NVDA", "US_STOCK") is False
        # Decrement consumer count from 2 -> 1
        assert stream.cancel("AAPL", "US_STOCK") is False
        assert stream._subscriptions[("US_STOCK", "AAPL")]["consumers"] == 1

        # Unsubscribe error when >1 subscription raises RuntimeError
        stream._client.unsubscribe.side_effect = RuntimeError("net fail")
        with pytest.raises(RuntimeError, match="unsubscribe failed"):
            stream.cancel("AAPL", "US_STOCK")

        # Succeed on AAPL, then fail on last consumer MSFT (swallowed!)
        stream._client.unsubscribe.side_effect = [None, RuntimeError("already closed")]
        assert stream.cancel("AAPL", "US_STOCK") is False
        assert stream.cancel("MSFT", "US_STOCK") is True
        assert not stream._subscriptions

    def test_run_loop_connect_recover_and_stop(self):
        fake_retry_mod = types.ModuleType("webull.core.retry.retry_policy")
        fake_retry_mod.NO_RETRY_POLICY = object()

        created_clients = []

        class FakeStreamingClient:
            def __init__(self, key, secret, region, session_id, **kwargs):
                self.kwargs = kwargs
                self.token_dir = None
                self.disconnected = False
                created_clients.append(self)

            def set_token_dir(self, d):
                self.token_dir = d

            def connect_and_loop_forever(self, logger_enable=False):
                if len(created_clients) == 1:
                    raise RuntimeError("signed transport failure")
                # On second iteration, trigger stop
                stream._stop.set()

            def disconnect(self):
                self.disconnected = True

        fake_stream_mod = types.ModuleType("webull.data.data_streaming_client")
        fake_stream_mod.DataStreamingClient = FakeStreamingClient

        modules = {
            "webull": types.ModuleType("webull"),
            "webull.core": types.ModuleType("webull.core"),
            "webull.core.retry": types.ModuleType("webull.core.retry"),
            "webull.core.retry.retry_policy": fake_retry_mod,
            "webull.data": types.ModuleType("webull.data"),
            "webull.data.data_streaming_client": fake_stream_mod,
        }
        stream = WebullMarketStream({"APP_KEY": "k", "APP_SECRET": "s", "TOKEN_DIR": "/tmp/t"}, paper=False)
        # Make stop.wait return immediately without sleeping
        real_wait = stream._stop.wait
        stream._stop.wait = lambda timeout=None: real_wait(0)

        with patch.dict(sys.modules, modules):
            stream.start("AAPL", "US_STOCK", 5)
            stream._thread.join(timeout=3)
            stream.close()

        assert len(created_clients) == 2
        assert created_clients[0].kwargs["http_host"] == LIVE_HOST
        assert created_clients[0].kwargs["mqtt_host"] == "data-api.webull.com"
        assert stream.state == "stopped"

        # Verify paper hosts and stop toggled between loop check and lock acquisition
        created_clients.clear()
        paper_stream = WebullMarketStream({"APP_KEY": "k", "APP_SECRET": "s"}, paper=True)
        stop_calls = iter([False, True])
        paper_stream._stop = MagicMock()
        paper_stream._stop.is_set.side_effect = lambda: next(stop_calls, True)
        with patch.dict(sys.modules, modules):
            paper_stream._run()
        assert created_clients == []
        paper_stream._client = MagicMock()
        paper_stream.close()
        paper_stream._client.disconnect.assert_called_once()


# =============================================================================
# 3. TastytradeData tests (lumibot/data_sources/tastytrade_data.py)
# =============================================================================


class _FakeWebSocket:
    def __init__(self, responses):
        self._responses = list(responses)
        self.sent = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def send(self, data):
        self.sent.append(json.loads(data))

    def recv(self, timeout=None):
        if not self._responses:
            raise TimeoutError("no more messages")
        nxt = self._responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        return json.dumps(nxt)


class TestTastytradeHelpersAndSnapshot:
    def test_numeric_and_ttl_helpers(self, monkeypatch):
        assert _finite(None) is None
        assert _finite(True) is None
        assert _finite("abc") is None
        assert _finite(float("nan")) is None
        assert _finite(-3.5) == -3.5
        assert _non_negative_finite(-1) is None
        assert _non_negative_finite(0) == 0.0
        assert _positive_finite(0) is None
        assert _positive_finite(2.5) == 2.5

        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "120")
        assert _chains_cache_ttl() == 120.0
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "-10")
        assert _chains_cache_ttl() == 0.0
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "bad")
        assert _chains_cache_ttl() == 900.0

    def test_snapshot_url_validation_protocol_and_errors(self):
        with pytest.raises(ValueError, match="Unexpected tastytrade quote feed host"):
            _snapshot({"dxlink-url": "http://bad.dxfeed.com", "token": "t"}, [])
        with pytest.raises(ValueError, match="Unexpected tastytrade quote feed host"):
            _snapshot({"dxlink-url": "wss://evil.example.com", "token": "t"}, [])

        creds = {"dxlink-url": "wss://tasty-openapi-ws.dxfeed.com/realtime", "token": "tok"}

        # Full quote+trade pair with KEEPALIVE, unknown frame, AUTH_STATE, CHANNEL_OPENED, non-dict & unrelated events
        ws = _FakeWebSocket(
            [
                {"type": "KEEPALIVE"},
                {"type": "FEED_CONFIG"},
                {"type": "AUTH_STATE", "state": "UNAUTHORIZED"},
                {"type": "AUTH_STATE", "state": "AUTHORIZED"},
                {"type": "CHANNEL_OPENED"},
                {
                    "type": "FEED_DATA",
                    "data": [
                        "ignored-str",
                        {"eventType": "Greeks", "delta": 0.5},
                        {"eventType": "Quote", "bidPrice": 100.0, "askPrice": 100.2},
                        {"eventType": "Trade", "price": 100.1},
                    ],
                },
            ]
        )
        with patch("websockets.sync.client.connect", return_value=ws):
            rows = _snapshot(creds, [{"type": "Trade", "symbol": "AAPL"}, {"type": "Quote", "symbol": "AAPL"}])
        assert len(rows) == 2
        assert any(m["type"] == "KEEPALIVE" for m in ws.sent)
        assert any(m["type"] == "AUTH" and m["token"] == "tok" for m in ws.sent)

        # Quote+Trade partial result gracefully returns on TimeoutError after Quote arrives
        ws_partial = _FakeWebSocket(
            [
                {"type": "AUTH_STATE", "state": "AUTHORIZED"},
                {"type": "CHANNEL_OPENED"},
                {"type": "FEED_DATA", "data": [{"eventType": "Quote", "bidPrice": 5.0, "askPrice": 5.2}]},
                TimeoutError(),
            ]
        )
        with patch("websockets.sync.client.connect", return_value=ws_partial):
            rows = _snapshot(creds, [{"type": "Trade", "symbol": "OPT"}, {"type": "Quote", "symbol": "OPT"}])
        assert len(rows) == 1 and rows[0]["eventType"] == "Quote"

        # Quote+Trade partial result when remaining <= 0 returns partial result
        ws_rem = _FakeWebSocket(
            [
                {"type": "AUTH_STATE", "state": "AUTHORIZED"},
                {"type": "CHANNEL_OPENED"},
                {"type": "FEED_DATA", "data": [{"eventType": "Quote", "bidPrice": 5.0, "askPrice": 5.2}]},
            ]
        )
        t_seq = iter([100.0, 100.1, 100.2, 100.3, 100.4, 200.0])
        with patch("websockets.sync.client.connect", return_value=ws_rem), \
             patch("lumibot.data_sources.tastytrade_data.monotonic", side_effect=lambda: next(t_seq)):
            rows = _snapshot(creds, [{"type": "Trade", "symbol": "OPT"}, {"type": "Quote", "symbol": "OPT"}], timeout_seconds=5.0)
        assert len(rows) == 1

        # Candle snapshot completes on eventFlags & (8 | 16)
        ws_candle = _FakeWebSocket(
            [
                {"type": "AUTH_STATE", "state": "AUTHORIZED"},
                {"type": "CHANNEL_OPENED"},
                {
                    "type": "FEED_DATA",
                    "data": [
                        {"eventType": "Candle", "close": 10.0, "eventFlags": 0},
                        {"eventType": "Candle", "close": 11.0, "eventFlags": 8},
                    ],
                },
            ]
        )
        with patch("websockets.sync.client.connect", return_value=ws_candle):
            candles = _snapshot(creds, [{"type": "Candle", "symbol": "AAPL{=d}", "fromTime": 0}])
        assert len(candles) == 2

        # ERROR message raises TastytradeError
        ws_err = _FakeWebSocket([{"type": "ERROR", "message": "bad"}])
        with patch("websockets.sync.client.connect", return_value=ws_err):
            with pytest.raises(TastytradeError, match="dxlink-snapshot-failed"):
                _snapshot(creds, [{"type": "Trade", "symbol": "AAPL"}])

        # Second UNAUTHORIZED raises 401 dxlink-auth-failed
        ws_unauth = _FakeWebSocket(
            [
                {"type": "AUTH_STATE", "state": "UNAUTHORIZED"},
                {"type": "AUTH_STATE", "state": "UNAUTHORIZED"},
            ]
        )
        with patch("websockets.sync.client.connect", return_value=ws_unauth):
            with pytest.raises(TastytradeError, match="dxlink-auth-failed"):
                _snapshot(creds, [{"type": "Trade", "symbol": "AAPL"}])

        # Empty timeout raises uncertain TastytradeError
        ws_to = _FakeWebSocket([TimeoutError()])
        with patch("websockets.sync.client.connect", return_value=ws_to):
            with pytest.raises(TastytradeError, match="dxlink-snapshot-timeout"):
                _snapshot(creds, [{"type": "Trade", "symbol": "AAPL"}])

        # Immediate remaining <= 0 with empty result raises timeout
        ws_expired = _FakeWebSocket([])
        with patch("websockets.sync.client.connect", return_value=ws_expired):
            with pytest.raises(TastytradeError, match="dxlink-snapshot-timeout"):
                _snapshot(creds, [{"type": "Trade", "symbol": "AAPL"}], timeout_seconds=-1.0)


class TestTastytradeDataMethods:
    def test_init_owned_client_and_shutdown(self):
        fake_client = MagicMock()
        with patch("lumibot.data_sources.tastytrade_data.TastytradeClient", return_value=fake_client):
            ds = TastytradeData({"CLIENT_SECRET": "s", "REFRESH_TOKEN": "r"})
            ds._feed = (999999.0, {"token": "t"})
            ds.shutdown()
            assert ds._feed is None
            fake_client.close.assert_called_once()

        ext_client = MagicMock()
        ds_ext = TastytradeData({}, data_client=ext_client)
        ds_ext.shutdown()
        ext_client.close.assert_not_called()
        assert ds_ext.get_yesterday_dividends([Asset("AAPL")]) == {}

    def test_equity_and_index_chains_and_symbol_resolution(self, monkeypatch):
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "300")
        client = MagicMock()
        ds = TastytradeData({}, data_client=client)

        # SPX includes both SPX and SPXW roots, ignores unrelated root, handles malformed entries
        client.request.return_value = {
            "items": [
                {"root-symbol": "OTHER", "shares-per-contract": 100, "expirations": []},
                {
                    "root-symbol": "SPX",
                    "shares-per-contract": 100,
                    "expirations": [
                        {"expiration-date": None, "strikes": []},
                        {
                            "expiration-date": "2026-06-19",
                            "strikes": [
                                {"strike-price": "bad"},
                                {
                                    "strike-price": "5500.0",
                                    "call": "SPX   260619C05500000",
                                    "call-streamer-symbol": ".SPX260619C5500",
                                    "put": "SPX   260619P05500000",
                                },
                            ],
                        },
                    ],
                },
                {
                    "root-symbol": "SPXW",
                    "shares-per-contract": 100,
                    "expirations": [
                        {
                            "expiration-date": "2026-06-12",
                            "strikes": [
                                {
                                    "strike-price": "5510.0",
                                    "call": "SPXW  260612C05510000",
                                    "call-streamer-symbol": ".SPXW260612C5510",
                                }
                            ],
                        }
                    ],
                },
            ]
        }
        chains = ds.get_chains(Asset("SPX", asset_type=Asset.AssetType.INDEX))
        assert chains["Multiplier"] == 100
        assert chains["Chains"]["CALL"]["2026-06-19"] == [5500.0]
        assert chains["Chains"]["CALL"]["2026-06-12"] == [5510.0]
        assert chains["Chains"]["PUT"]["2026-06-19"] == [5500.0]
        assert client.request.call_count == 1

        # Cached hit does not re-request
        chains_cached = ds.get_chains(Asset("SPX", asset_type=Asset.AssetType.INDEX))
        assert client.request.call_count == 1
        chains_cached["Chains"]["CALL"]["2026-06-19"].append(9999.0)
        assert ds.get_chains(Asset("SPX", asset_type=Asset.AssetType.INDEX))["Chains"]["CALL"]["2026-06-19"] == [5500.0]

        # Option symbol resolution (cached + streamer symbol)
        opt = Asset("SPX", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 6, 19), strike=5500.0, right="CALL")
        assert ds.symbol(opt, for_feed=False) == "SPX   260619C05500000"
        assert ds.symbol(opt, for_feed=True) == ".SPX260619C5500"

        # Mixed multipliers raises ValueError
        client.request.return_value = {
            "items": [
                {"root-symbol": "AAPL", "shares-per-contract": 100, "expirations": []},
                {"root-symbol": "AAPL", "shares-per-contract": 10, "expirations": []},
            ]
        }
        with pytest.raises(ValueError, match="Mixed option deliverables"):
            ds.get_chains(Asset("AAPL"), force_refresh=True)

        # Non-list items returns empty chains (not cached), and missing shares-per-contract
        client.request.return_value = {
            "items": [
                {
                    "root-symbol": "NOSPC",
                    "expirations": [
                        {"expiration-date": "2026-06-19", "strikes": [{"strike-price": "50", "call": "NOSPC_C"}]}
                    ],
                }
            ]
        }
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "0")
        nospc = ds.get_chains(Asset("NOSPC"))
        assert nospc["Multiplier"] is None
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "300")

        client.request.return_value = {"items": None}
        empty = ds.get_chains(Asset("EMPTY"))
        assert empty["Chains"] == {"CALL": {}, "PUT": {}}

        # Missing option series after refresh raises ValueError
        missing_opt = Asset("EMPTY", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 6, 19), strike=100.0, right="CALL")
        with pytest.raises(ValueError, match="missing from tastytrade chain"):
            ds.symbol(missing_opt)

    def test_futures_and_futures_option_chains_and_symbol_resolution(self, monkeypatch):
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "300")
        client = MagicMock()
        ds = TastytradeData({}, data_client=client)

        # Direct dated future with digits
        dated_fut = Asset("ESZ26", asset_type=Asset.AssetType.FUTURE)
        assert ds.symbol(dated_fut) == "/ESZ26"

        # Product lookup for FUTURE with expiration and CONT_FUTURE active month
        client.request.return_value = {
            "items": [
                {"symbol": "/ESU26", "streamer-symbol": "/ESU26:XCME", "expiration-date": "2026-09-18", "is-tradeable": True, "active-month": True},
                {"symbol": "/ESZ26", "streamer-symbol": "/ESZ26:XCME", "expiration-date": "2026-12-18", "is-tradeable": True, "active-month": False},
            ]
        }
        fut_by_exp = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 18))
        assert ds.symbol(fut_by_exp, for_feed=False) == "/ESZ26"
        assert ds.symbol(fut_by_exp, for_feed=True) == "/ESZ26:XCME"

        cont_fut = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
        assert ds.symbol(cont_fut, for_feed=True) == "/ESU26:XCME"
        # Cached _futures_contracts avoids second REST call
        assert client.request.call_count == 1

        # Fallback when active-month is False, pick is-tradeable; and unmatched expiration falls through to active
        client.request.return_value = {
            "items": [
                {"symbol": "/CLQ26", "expiration-date": "2026-07-20", "is-tradeable": False, "active-month": False},
                {"symbol": "/CLU26", "expiration-date": "2026-08-20", "is-tradeable": True, "active-month": False},
            ]
        }
        assert ds.symbol(Asset("CL", asset_type=Asset.AssetType.FUTURE, expiration=date(2099, 1, 1))) == "/CLU26"

        # Active row without symbol falls through to continuous fallback
        client.request.return_value = {"items": [{"is-tradeable": True, "active-month": True}]}
        assert ds.symbol(Asset("GC", asset_type=Asset.AssetType.CONT_FUTURE)).startswith("/GC")

        # API error fallback: CONT_FUTURE resolves locally, plain FUTURE raises ValueError
        client.request.side_effect = RuntimeError("timeout")
        nq_cont = Asset("NQ", asset_type=Asset.AssetType.CONT_FUTURE)
        assert ds.symbol(nq_cont).startswith("/NQ")
        with pytest.raises(ValueError, match="Unable to resolve dated tastytrade futures"):
            ds.symbol(Asset("NQ", asset_type=Asset.AssetType.FUTURE))

        # Futures option chains & futures option symbol resolution
        client.request.side_effect = None
        client.request.return_value = {
            "option-chains": [
                {
                    "expirations": [
                        {"expiration-date": None, "strikes": []},
                        {
                            "expiration-date": "2026-09-18",
                            "underlying-symbol": "/ESU26",
                            "underlying-expiration-date": "2026-09-18",
                            "strikes": [
                                {"strike-price": "bad"},
                                {
                                    "strike-price": "5600",
                                    "call": "./ESU26 EW3U6 260918C5600",
                                    "call-streamer-symbol": "./EW3U26C5600:XCME",
                                },
                            ],
                        },
                        {
                            "expiration-date": "2026-12-18",
                            "underlying-symbol": "/ESZ26",
                            "underlying-expiration-date": "2026-12-18",
                            "strikes": [{"strike-price": "5700", "put": "./ESZ26 EW3Z6 261218P5700"}],
                        },
                        {
                            "expiration-date": "2026-09-18",
                            "strikes": [{"strike-price": "5650", "call": "./ES_NO_META"}],
                        },
                    ]
                }
            ]
        }
        es_under = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18))
        fchains = ds.get_chains(es_under)
        assert fchains["Exchange"] == "CME"
        assert fchains["Chains"]["CALL"]["2026-09-18"] == [5600.0, 5650.0]
        assert "2026-12-18" not in fchains["Chains"]["PUT"]

        # Futures option chains with ttl == 0 skips caching
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "0")
        assert ds.get_chains(es_under, force_refresh=True)["Chains"]["CALL"]["2026-09-18"] == [5600.0, 5650.0]
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "300")

        fopt = Asset(
            "ES",
            asset_type=Asset.AssetType.OPTION,
            expiration=date(2026, 9, 18),
            strike=5600.0,
            right="CALL",
            underlying_asset=es_under,
        )
        assert ds.symbol(fopt, for_feed=False) == "./ESU26 EW3U6 260918C5600"
        assert ds.symbol(fopt, for_feed=True) == "./EW3U26C5600:XCME"

        # Futures option cache miss triggers force_refresh; still missing raises ValueError
        fopt_missing = Asset(
            "ES",
            asset_type=Asset.AssetType.OPTION,
            expiration=date(2026, 9, 18),
            strike=9999.0,
            right="CALL",
            underlying_asset=Asset("ESU26", asset_type=Asset.AssetType.FUTURE),
        )
        client.request.return_value = {"items": []}  # fallback key path
        with pytest.raises(ValueError, match="Futures option series missing"):
            ds.symbol(fopt_missing)

        # Unsupported asset types & incomplete options
        assert ds.symbol(Asset("AAPL")) == "AAPL"
        with pytest.raises(ValueError, match="Expected an equity"):
            ds.symbol(Asset("BTC", asset_type=Asset.AssetType.CRYPTO))
        with pytest.raises(ValueError, match="requires expiration, strike, and right"):
            ds.symbol(Asset("AAPL", asset_type=Asset.AssetType.OPTION, strike=100.0))

    def test_events_quotes_last_price_and_historical_prices(self):
        client = MagicMock()
        future_exp = (datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat()
        client.request.return_value = {
            "dxlink-url": "wss://feed.dxfeed.com/realtime",
            "token": "feed-tok",
            "expires-at": future_exp,
            "level": "api",
        }
        ds = TastytradeData({}, data_client=client)

        # Quote with Trade + Quote
        snap_rows = [
            {"eventType": "Trade", "price": 210.5, "dayVolume": 10000, "time": 1700000005000},
            {"eventType": "Quote", "bidPrice": 210.4, "askPrice": 210.6, "bidSize": 5, "askSize": 7,
             "bidTime": 1700000006000, "askTime": 1700000004000},
        ]
        with patch("lumibot.data_sources.tastytrade_data._snapshot", return_value=snap_rows):
            q = ds.get_quote(Asset("AAPL"))
            assert q.price == 210.5
            assert q.bid == 210.4 and q.ask == 210.6
            assert q.volume == 10000.0
            assert q.raw_data == {"level": "api", "streamer_symbol": "AAPL"}
            # Feed token cached on second call
            assert ds.get_last_price(Asset("AAPL")) == 210.5
            assert client.request.call_count == 1

        # Quote without Trade -> midpoint fallback
        with patch("lumibot.data_sources.tastytrade_data._snapshot", return_value=[
            {"eventType": "Quote", "bidPrice": 10.0, "askPrice": 10.4}
        ]):
            q_mid = ds.get_quote(Asset("AAPL"))
            assert q_mid.price == pytest.approx(10.2)

        # get_last_price edge branches (None quote, zero price with valid bid/ask, no valid prices)
        with patch.object(ds, "get_quote", return_value=None):
            assert ds.get_last_price(Asset("AAPL")) is None
        with patch.object(ds, "get_quote", return_value=Quote(Asset("AAPL"), price=0.0, bid=4.0, ask=6.0)):
            assert ds.get_last_price(Asset("AAPL")) == 5.0
        with patch.object(ds, "get_quote", return_value=Quote(Asset("AAPL"), price=None, bid=None, ask=None)):
            assert ds.get_last_price(Asset("AAPL")) is None

        # _snapshot failure invalidates _feed and re-raises
        with patch("lumibot.data_sources.tastytrade_data._snapshot", side_effect=RuntimeError("ws down")):
            with pytest.raises(RuntimeError, match="ws down"):
                ds.get_quote(Asset("AAPL"))
        assert ds._feed is None

        # Historical prices: invalid timestep / length
        with pytest.raises(ValueError, match="supported timestep"):
            ds.get_historical_prices(Asset("AAPL"), 5, timestep="2h")
        with pytest.raises(ValueError, match="supported timestep"):
            ds.get_historical_prices(Asset("AAPL"), 0, timestep="minute")

        # Historical prices: naive datetime, timeshift, include_after_hours=False, REMOVE_EVENT, look-ahead, bad OHLC
        client.request.return_value = {"dxlink-url": "wss://feed.dxfeed.com/realtime", "token": "t2"}
        end_naive = datetime(2026, 6, 10, 15, 0)
        ds.get_datetime = lambda: end_naive
        t_ok1 = int(datetime(2026, 6, 10, 14, 50, tzinfo=timezone.utc).timestamp() * 1000)
        t_ok2 = int(datetime(2026, 6, 10, 14, 52, tzinfo=timezone.utc).timestamp() * 1000)
        t_future = int(datetime(2026, 6, 10, 14, 58, tzinfo=timezone.utc).timestamp() * 1000)  # with 5min timeshift end=14:55 -> lookahead!
        candle_rows = [
            "not-a-dict",
            {"eventType": "Candle", "eventFlags": 2, "time": t_ok1, "open": 1, "high": 2, "low": 1, "close": 2},
            {"eventType": "Candle", "time": None, "open": 1, "high": 2, "low": 1, "close": 2},
            {"eventType": "Candle", "time": t_future, "open": 1, "high": 2, "low": 1, "close": 2},
            {"eventType": "Candle", "time": t_ok1, "open": -1, "high": 2, "low": 1, "close": 2},
            {"eventType": "Candle", "time": t_ok1, "open": 100, "high": 102, "low": 99, "close": 101},
            {"eventType": "Candle", "time": t_ok2, "open": 101, "high": 103, "low": 100, "close": 102, "volume": 50},
        ]
        captured = {}
        def fake_snap(creds, subs):
            captured["subs"] = subs
            return candle_rows

        with patch("lumibot.data_sources.tastytrade_data._snapshot", side_effect=fake_snap):
            bars = ds.get_historical_prices(
                Asset("AAPL"), 5, timestep="minute", timeshift=timedelta(minutes=5), include_after_hours=False
            )
        assert captured["subs"][0]["symbol"] == "AAPL{=m,tho=true}"
        assert isinstance(bars, Bars)
        assert len(bars.df) == 2
        assert bars.df.iloc[0]["volume"] == 0.0
        assert bars.df.iloc[1]["close"] == 102.0

        # Aware datetime + daily + empty candles -> None
        ds.get_datetime = lambda: datetime(2026, 6, 10, 15, 0, tzinfo=NY_TZ)
        with patch("lumibot.data_sources.tastytrade_data._snapshot", return_value=[]):
            assert ds.get_historical_prices(Asset("AAPL"), 5, timestep="day", include_after_hours=False) is None


# =============================================================================
# 4. PublicData tests (lumibot/data_sources/public_data.py)
# =============================================================================


class TestPublicDataHelpersAndAccount:
    def test_select_bars_period_all_buckets(self):
        # Daily buckets
        assert _select_bars_period(1, pd.Timedelta(days=1)) == "WEEK"
        assert _select_bars_period(10, pd.Timedelta(days=1)) == "MONTH"
        assert _select_bars_period(40, pd.Timedelta(days=1)) == "QUARTER"
        assert _select_bars_period(90, pd.Timedelta(days=1)) == "HALF_YEAR"
        assert _select_bars_period(200, pd.Timedelta(days=1)) == "YEAR"
        assert _select_bars_period(500, pd.Timedelta(days=1)) == "FIVE_YEARS"
        assert _select_bars_period(2000, pd.Timedelta(days=1)) == "TEN_YEARS"

        # Intraday buckets
        assert _select_bars_period(10, pd.Timedelta(minutes=1)) == "DAY"
        assert _select_bars_period(100, pd.Timedelta(minutes=15)) == "WEEK"
        assert _select_bars_period(400, pd.Timedelta(minutes=15)) == "MONTH"
        assert _select_bars_period(1500, pd.Timedelta(minutes=15)) == "QUARTER"
        assert _select_bars_period(5000, pd.Timedelta(minutes=15)) == "YEAR"

    def test_extract_session_bars_sessions_fallbacks_and_filters(self):
        # Session structure with nested dict & filtering of synthetic/incomplete/leadingFill
        payload = {
            "preMarket": [{"open": 1, "leadingFill": True}, {"open": 2}],
            "regularMarket": {
                "bars": [
                    {"open": 3},
                    {"open": 4, "isLeadingFill": True},
                    {"open": 5, "synthetic": True},
                    {"open": 6, "isSynthetic": True},
                    {"open": 7, "isIncomplete": True},
                    {"open": 8, "incomplete": True},
                    {"open": 9, "complete": False},
                    {"open": 10, "barType": "LEADING_FILL"},
                ]
            },
            "postMarket": "unexpected-type",
        }
        all_sessions = _extract_session_bars(payload, include_after_hours=True)
        assert [b["open"] for b in all_sessions] == [2, 3]
        reg_only = _extract_session_bars(payload, include_after_hours=False)
        assert [b["open"] for b in reg_only] == [3]

        # Fallback keys when no session structure + dict without nested list
        fb = _extract_session_bars({"candles": [{"open": 11}, "bad"]}, include_after_hours=True)
        assert fb == [{"open": 11}]
        assert _extract_session_bars({"regularMarket": {"other": 123}}, include_after_hours=False) == []
        assert _extract_session_bars({}, include_after_hours=True) == []

    def test_client_lazy_init_account_resolution_env_clock_and_shutdown(self, monkeypatch):
        fake_client = MagicMock()
        with patch("lumibot.data_sources.public_data.PublicClient", return_value=fake_client) as pc:
            ds = PublicData({"PUBLIC_API_SECRET": "sec", "PUBLIC_VALIDITY_MINUTES": 30})
            assert ds.client is fake_client
            pc.assert_called_once()

        # Single account discovered and cached
        fake_client.get_accounts.return_value = [{"accountId": "acct-1"}]
        assert ds._resolve_account_id() == "acct-1"
        assert ds._resolve_account_id() == "acct-1"
        assert fake_client.get_accounts.call_count == 1

        # Zero accounts -> ValueError
        ds_empty = PublicData({}, client=fake_client)
        fake_client.get_accounts.return_value = []
        with pytest.raises(ValueError, match="No Public.com trading account"):
            ds_empty._resolve_account_id()

        # Multiple accounts -> ValueError
        fake_client.get_accounts.return_value = [{"accountId": "a1"}, {"accountId": "a2"}]
        with pytest.raises(ValueError, match="Multiple Public.com accounts"):
            ds_empty._resolve_account_id()

        # _env_float, _cache_clock, _new_york_now, dividends, shutdown
        monkeypatch.delenv("TEST_PUB_F", raising=False)
        assert PublicData._env_float("TEST_PUB_F", 15.0) == 15.0
        monkeypatch.setenv("TEST_PUB_F", " ")
        assert PublicData._env_float("TEST_PUB_F", 15.0) == 15.0
        monkeypatch.setenv("TEST_PUB_F", "25.5")
        assert PublicData._env_float("TEST_PUB_F", 15.0) == 25.5
        monkeypatch.setenv("TEST_PUB_F", "inf")
        assert PublicData._env_float("TEST_PUB_F", 15.0) == 15.0
        monkeypatch.setenv("TEST_PUB_F", "bad")
        assert PublicData._env_float("TEST_PUB_F", 15.0) == 15.0

        assert isinstance(ds._cache_clock(), float)
        assert ds._new_york_now().tzinfo == NY_TZ
        ds._new_york_clock = lambda: datetime(2026, 6, 10, 14, 0, tzinfo=timezone.utc)
        assert ds._new_york_now() == datetime(2026, 6, 10, 10, 0, tzinfo=NY_TZ)
        ds._new_york_clock = lambda: datetime(2026, 6, 10, 10, 0)
        assert ds._new_york_now() == datetime(2026, 6, 10, 10, 0, tzinfo=NY_TZ)

        assert ds.get_yesterday_dividends([Asset("AAPL")]) == AssetsMapping({})
        ds.shutdown()
        fake_client.close.assert_called_once()
        PublicData({}, client=None).shutdown()


class TestPublicDataQuotesChainsAndHistory:
    def test_quotes_and_last_price(self):
        client = MagicMock()
        ds = PublicData({"ACCOUNT_ID": "acct-1"}, client=client)

        with pytest.raises(ValueError, match="quote object"):
            PublicData._quote_from_payload(Asset("AAPL"), "bad")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="did not succeed"):
            PublicData._quote_from_payload(Asset("AAPL"), {"outcome": "ERROR"})

        # Negative bid/ask/price sanitized to None
        q_neg = PublicData._quote_from_payload(Asset("AAPL"), {"outcome": "SUCCESS", "last": "-1", "bid": "-2", "ask": "-3"})
        assert q_neg.price is None and q_neg.bid is None and q_neg.ask is None and q_neg.mid_price is None

        # Valid quote via get_quote + get_last_price (with non-matching row skipped first)
        client.get_quotes.return_value = [
            "ignored",
            {"instrument": {"symbol": "OTHER", "type": "EQUITY"}, "last": "1.0"},
            {
                "instrument": {"symbol": "AAPL", "type": "EQUITY"},
                "outcome": "DELAYED",
                "last": "180.25",
                "bid": "180.20",
                "ask": "180.30",
                "bidSize": "10",
                "askSize": "12",
                "volume": "50000",
                "lastTimestamp": "2026-06-10T14:30:00Z",
                "bidTimestamp": "2026-06-10T14:29:59Z",
                "askTimestamp": "2026-06-10T14:29:58Z",
            },
        ]
        q = ds.get_quote("AAPL")
        assert q.price == 180.25 and q.mid_price == pytest.approx(180.25)
        assert ds.get_quote(Asset("AAPL")).price == 180.25
        assert ds.get_last_price("AAPL") == 180.25

        # Missing last falls back to mid_price; missing both returns None
        client.get_quotes.return_value = [{"symbol": "AAPL", "bid": "10.0", "ask": "10.5"}]
        assert ds.get_last_price("AAPL") == pytest.approx(10.25)
        client.get_quotes.return_value = [{"symbol": "AAPL"}]
        assert ds.get_last_price("AAPL") is None

        # Symbol not in response raises ValueError
        client.get_quotes.return_value = [{"symbol": "MSFT", "price": "400"}]
        with pytest.raises(ValueError, match="did not return a quote"):
            ds.get_quote("AAPL")

    def test_chains_extraction_caching_multipliers_and_errors(self, monkeypatch):
        client = MagicMock()
        ds = PublicData({"ACCOUNT_ID": "acct-1"}, client=client)
        ds._new_york_clock = lambda: datetime(2026, 6, 10, 10, 0, tzinfo=NY_TZ)
        now = [100.0]
        ds._cache_clock = lambda: now[0]
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "60")

        # Empty _copy_chains & expired entries stripped
        assert ds._copy_chains(Chains({})) == Chains({})
        expired_only = Chains({"Multiplier": 100, "Chains": {"CALL": {"2026-06-01": [100.0]}, "PUT": {"2026-06-19": []}}})
        assert ds._copy_chains(expired_only) == Chains({})

        # Unsupported underlying type
        with pytest.raises(ValueError, match="equity or index underlying"):
            ds.get_chains(Asset("BTC", asset_type=Asset.AssetType.CRYPTO))

        # No future expirations -> Chains({})
        client.get_option_expirations.return_value = ["2026-06-01"]
        assert ds.get_chains("AAPL") == Chains({})

        # Extract entries: calls/puts list, OSI parsing, fallback options list, invalid entries skipped
        entries = PublicData._extract_chain_entries(
            {
                "calls": [
                    "non-dict",
                    {"instrument": {"symbol": "AAPL260619C00150000"}},
                    {"symbol": "BAD_OSI", "strike": "155", "multiplier": "bad"},
                    {"symbol": "BAD_OSI", "strike": "-5", "multiplier": "100"},
                    {"symbol": "BAD_OSI", "strike": "160", "multiplier": "0"},
                ],
                "puts": [
                    "non-dict-put",
                    {"instrument": {"symbol": "AAPL260619P00145000"}, "strike": "145", "multiplier": "100"},
                ],
            },
            "2026-06-19",
        )
        assert len(entries) == 2
        assert PublicData._extract_chain_entries({"options": "not-a-list"}, "2026-06-19") == []
        assert PublicData._extract_chain_entries({}, "2026-06-19") == []

        entries_opts = PublicData._extract_chain_entries(
            {
                "options": [
                    "bad",
                    {"optionType": "C", "strikePrice": "100", "expirationDate": "2026-06-19"},
                    {"right": "P", "strike": "95", "expiration": "2026-06-19"},
                    {"right": "UNKNOWN", "strike": "90"},
                ]
            },
            "2026-06-19",
        )
        assert len(entries_opts) == 2

        # Full get_chains with max_expirations, mixed multipliers (keeping 100), and caching
        client.get_option_expirations.return_value = ["2026-06-01", "2026-06-19", "2026-06-26"]
        client.get_option_chain.return_value = {
            "calls": [
                {"instrument": {"symbol": "AAPL260619C00150000"}, "multiplier": "100"},
                {"instrument": {"symbol": "AAPL260619C00155000"}, "multiplier": "50"},
            ],
            "puts": [],
        }
        c = ds.get_chains("AAPL", max_expirations=1)
        assert c["Multiplier"] == 100
        assert c["Chains"]["CALL"]["2026-06-19"] == [150.0]
        assert client.get_option_chain.call_count == 1

        # Cache hit within TTL
        c_hit = ds.get_chains("AAPL", max_expirations=1)
        assert c_hit["Chains"]["CALL"]["2026-06-19"] == [150.0]
        assert client.get_option_chain.call_count == 1

        # ttl == 0 bypasses cache read & write
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "0")
        c_nocache = ds.get_chains("AAPL", max_expirations=1)
        assert c_nocache["Chains"]["CALL"]["2026-06-19"] == [150.0]
        assert client.get_option_chain.call_count == 2
        monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "60")

        # Explicit expiration_date with empty parsed rows -> Chains({})
        client.get_option_chain.return_value = {"calls": []}
        assert ds.get_chains("MSFT", expiration_date="2026-06-19") == Chains({})

        # Mixed multipliers without 100 -> ValueError
        client.get_option_chain.return_value = {
            "calls": [
                {"instrument": {"symbol": "AAPL260619C00150000"}, "multiplier": "10"},
                {"instrument": {"symbol": "AAPL260619C00155000"}, "multiplier": "50"},
            ]
        }
        with pytest.raises(ValueError, match="mixed option contract multipliers"):
            ds.get_chains("NVDA", expiration_date="2026-06-19")

        # Fractional multiplier & cache eviction > 128
        for i in range(130):
            ds._chains_cache[(f"SYM{i}", "", None)] = (1.0, c)
        client.get_option_chain.return_value = {
            "calls": [{"instrument": {"symbol": "AAPL260619C00150000"}, "multiplier": "12.5"}]
        }
        c_frac = ds.get_chains("AMD", expiration_date="2026-06-19")
        assert c_frac["Multiplier"] == 12.5
        assert len(ds._chains_cache) <= 128

    def test_get_historical_prices_all_paths(self):
        client = MagicMock()
        ds = PublicData({"ACCOUNT_ID": "acct-1"}, client=client)
        ds.get_datetime = lambda: datetime(2026, 6, 10, 15, 0)  # naive

        # Validation errors
        with pytest.raises(ValueError, match="positive integer length"):
            ds.get_historical_prices("AAPL", 0, timestep="minute")
        with pytest.raises(ValueError, match="unsupported timestep"):
            ds.get_historical_prices("AAPL", 5, timestep="2h")

        # Empty bars -> None
        client.get_bars.return_value = {"regularMarket": []}
        assert ds.get_historical_prices("AAPL", 5, timestep="minute", include_after_hours=False, ipo_date="2020-01-01") is None
        _, kwargs = client.get_bars.call_args
        assert kwargs["tradingSessionToggle"] == "REGULAR_HOURS"
        assert kwargs["ipoDate"] == "2020-01-01"

        # Bars with look-ahead exclusion (explicit endTime & bar_ts+delta), bad timestamps, missing OHLC, missing volume
        ds.get_datetime = lambda: datetime(2026, 6, 10, 15, 0, tzinfo=timezone.utc)
        client.get_bars.return_value = {
            "regularMarket": [
                {"timestamp": "bad", "open": "1", "high": "2", "low": "1", "close": "2"},
                # Bar ending at 15:01 > cutoff 15:00 -> excluded (look-ahead!)
                {"timestamp": "2026-06-10T14:59:30Z", "endTime": "2026-06-10T15:01:00Z", "open": "1", "high": "2", "low": "1", "close": "2"},
                # Missing close -> excluded
                {"timestamp": "2026-06-10T14:55:00Z", "open": "1", "high": "2", "low": "1"},
                # Valid bars (with duplicate timestamp keeping last, missing volume -> 0.0)
                {"timestamp": "2026-06-10T14:55:00Z", "open": "10", "high": "12", "low": "9", "close": "11"},
                {"timestamp": "2026-06-10T14:55:00Z", "open": "10", "high": "12", "low": "9", "close": "11.5"},
                {"startTime": "2026-06-10T14:56:00Z", "open": "11.5", "high": "13", "low": "11", "close": "12.5", "volume": "250"},
            ]
        }
        bars = ds.get_historical_prices("AAPL", 5, timestep="minute", include_after_hours=True)
        assert isinstance(bars, Bars)
        assert len(bars.df) == 2
        assert bars.df.iloc[0]["close"] == 11.5
        assert bars.df.iloc[0]["volume"] == 0.0
        assert bars.df.iloc[1]["volume"] == 250.0

        # Crypto (no tradingSessionToggle) and all rows filtered out by timeshift -> None
        bars_shifted = ds.get_historical_prices(
            Asset("BTC", asset_type=Asset.AssetType.CRYPTO),
            5,
            timestep="5m",
            timeshift=timedelta(hours=1),
            quote=Asset("USD", asset_type=Asset.AssetType.FOREX),
            period="DAY",
        )
        assert bars_shifted is None
        _, kwargs = client.get_bars.call_args
        assert "tradingSessionToggle" not in kwargs
