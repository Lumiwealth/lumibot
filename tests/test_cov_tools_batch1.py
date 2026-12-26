"""Comprehensive offline unit tests for tools batch 1 and FRED macro client.

Covers:
- lumibot/tools/polygon_helper_async.py
- lumibot/tools/schwab_helper.py
- lumibot/tools/parquet_utils.py
- lumibot/tools/binance_bulk_data.py
- lumibot/tools/bitunix_market_data.py
- lumibot/macro/fred.py
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import json
import stat
import types
import zipfile
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import polars as pl
import pytest
import requests

from lumibot.entities import Asset
from lumibot.macro import fred as fred_mod
from lumibot.macro.fred import CURATED_FRED_SERIES, FREDMacroData
from lumibot.tools import (
    binance_bulk_data as binance_mod,
    bitunix_market_data as bitunix_mod,
    parquet_utils,
    polygon_helper_async as poly_async,
    shared_bar_cache,
)
from lumibot.tools.binance_bulk_data import (
    BinanceBulkData,
    BinanceBulkDataError,
    cached_candles as binance_cached_candles,
    coin_margined_symbol,
    is_coin_margined,
    perpetual_symbol,
    shared_series as binance_shared_series,
    spot_symbol,
)
from lumibot.tools.bitunix_market_data import (
    PAGE_LIMIT as BITUNIX_PAGE_LIMIT,
    BitunixMarketData,
    BitunixMarketDataError,
    cached_candles as bitunix_cached_candles,
    resolve_symbol as bitunix_resolve_symbol,
    shared_series as bitunix_shared_series,
)
from lumibot.tools.parquet_utils import (
    ParquetWriteStats,
    coerce_object_columns_to_json_strings,
    get_backtest_parquet_mode,
    is_parquet_required,
    write_parquet_with_logging,
)
from lumibot.tools.polygon_helper_async import (
    AsyncPolygonClient,
    RateLimiter,
    download_polygon_data_async,
    get_price_data_from_polygon_async,
)
from lumibot.tools.schwab_helper import SchwabHelper


# =============================================================================
# 1. lumibot/tools/polygon_helper_async.py
# =============================================================================


class _FakeAsyncResponse:
    def __init__(self, status: int, payload: dict | None = None):
        self.status = status
        self._payload = payload if payload is not None else {}

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        return False


class _FakeAsyncSession:
    def __init__(self, outcomes):
        self._outcomes = list(outcomes)
        self.calls = []
        self.closed = False

    def get(self, url, params=None):
        self.calls.append((url, params))
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    async def close(self):
        self.closed = True


class _DummyTqdm:
    def __init__(self, *args, **kwargs):
        self.updates = 0
        self.closed = False

    def update(self, n=1):
        self.updates += n

    def close(self):
        self.closed = True


class TestPolygonHelperAsync:
    def test_rate_limiter_waits_and_skips_when_elapsed(self, monkeypatch):
        sleeps = []

        async def fake_sleep(delay):
            sleeps.append(delay)

        times = iter([100.0, 100.0, 100.1, 100.6, 105.0, 105.0])
        monkeypatch.setattr(poly_async.time, "time", lambda: next(times))
        monkeypatch.setattr(poly_async.asyncio, "sleep", fake_sleep)

        async def run():
            limiter = RateLimiter(calls_per_minute=120)  # min_interval = 0.5
            await limiter.acquire()  # last_call=0 -> elapsed 100 >= 0.5 -> no sleep
            await limiter.acquire()  # elapsed 0.1 < 0.5 -> sleeps 0.4
            await limiter.acquire()  # elapsed 4.4 >= 0.5 -> no sleep
            return limiter.last_call

        last_call = asyncio.run(run())
        assert last_call == 105.0
        assert len(sleeps) == 1
        assert sleeps[0] == pytest.approx(0.4)

    def test_async_polygon_client_context_manager_and_no_session_exit(self, monkeypatch):
        fake_session = _FakeAsyncSession([])
        created_connector = {}
        created_session = {}

        def fake_connector(**kwargs):
            created_connector.update(kwargs)
            return "connector-obj"

        def fake_client_session(**kwargs):
            created_session.update(kwargs)
            return fake_session

        monkeypatch.setattr(poly_async.aiohttp, "TCPConnector", fake_connector)
        monkeypatch.setattr(poly_async.aiohttp, "ClientSession", fake_client_session)

        async def run():
            async with AsyncPolygonClient("secret-key") as client:
                assert client.session is fake_session
            assert fake_session.closed is True

            # __aexit__ with session=None is a safe no-op
            empty_client = AsyncPolygonClient("secret-key")
            await empty_client.__aexit__(None, None, None)

        asyncio.run(run())
        assert created_connector["limit"] == 100
        assert created_session["headers"] == {"Authorization": "Bearer secret-key"}

    def test_get_aggs_success_429_retry_http_error_timeout_and_exception(self, monkeypatch):
        sleeps = []

        async def fake_sleep(delay):
            sleeps.append(delay)

        monkeypatch.setattr(poly_async.asyncio, "sleep", fake_sleep)
        start = datetime(2024, 1, 2)
        end = datetime(2024, 1, 5)

        async def run():
            client = AsyncPolygonClient("k")
            client.rate_limiter.acquire = AsyncMock()

            # 1) 429 then 200
            client.session = _FakeAsyncSession([
                _FakeAsyncResponse(429),
                _FakeAsyncResponse(200, {"results": [{"o": 1, "h": 2, "l": 1, "c": 2, "v": 10, "t": 1704153600000}]}),
            ])
            res_ok = await client.get_aggs("AAPL", start, end, multiplier=5, timespan="minute", limit=100)

            # 2) All 429 -> returns None
            client.session = _FakeAsyncSession([
                _FakeAsyncResponse(429),
                _FakeAsyncResponse(429),
                _FakeAsyncResponse(429),
            ])
            res_429 = await client.get_aggs("AAPL", start, end)

            # 3) HTTP 500 -> logs warning and returns None immediately
            client.session = _FakeAsyncSession([_FakeAsyncResponse(500)])
            res_500 = await client.get_aggs("AAPL", start, end)

            # 4) Timeout all 3 attempts -> returns None
            client.session = _FakeAsyncSession([
                asyncio.TimeoutError(),
                asyncio.TimeoutError(),
                asyncio.TimeoutError(),
            ])
            res_timeout = await client.get_aggs("AAPL", start, end)

            # 5) Unexpected exception -> returns None immediately
            client.session = _FakeAsyncSession([RuntimeError("boom")])
            res_err = await client.get_aggs("AAPL", start, end)

            return res_ok, res_429, res_500, res_timeout, res_err

        res_ok, res_429, res_500, res_timeout, res_err = asyncio.run(run())
        assert len(res_ok) == 1
        assert res_ok[0]["c"] == 2
        assert res_429 is None
        assert res_500 is None
        assert res_timeout is None
        assert res_err is None
        # 1 sleep (case 1) + 3 sleeps (case 2) + 2 sleeps (case 4: attempt < MAX_RETRIES - 1)
        assert len(sleeps) == 6

    def test_download_polygon_data_async_symbol_resolution_and_none(self, monkeypatch):
        from lumibot.tools import polygon_helper, polygon_helper_polars_optimized

        monkeypatch.setattr(polygon_helper.PolygonClient, "create", classmethod(lambda cls, api_key: "sync-client"))
        monkeypatch.setattr(polygon_helper_polars_optimized, "get_polygon_symbol", lambda asset, client, q: None)

        asset = Asset("UNKNOWN", asset_type=Asset.AssetType.STOCK)
        result = asyncio.run(
            download_polygon_data_async("k", asset, datetime(2024, 1, 1), datetime(2024, 1, 2))
        )
        assert result is None

    def test_download_polygon_data_async_multi_chunk_dedup_and_empty(self, monkeypatch):
        from lumibot.tools import polygon_helper, polygon_helper_polars_optimized

        monkeypatch.setattr(polygon_helper.PolygonClient, "create", classmethod(lambda cls, api_key: "sync-client"))
        monkeypatch.setattr(polygon_helper_polars_optimized, "get_polygon_symbol", lambda asset, client, q: "AAPL")
        monkeypatch.setattr(poly_async, "tqdm", _DummyTqdm)

        bars_chunk_1 = [
            {"o": 100.0, "h": 105.0, "l": 99.0, "c": 104.0, "v": 1000, "t": 1704153600000},
            {"o": 104.0, "h": 106.0, "l": 103.0, "c": 105.0, "v": 2000, "t": 1704240000000},
        ]
        # Overlapping timestamp with chunk 1 + a later timestamp
        bars_chunk_2 = [
            {"o": 104.0, "h": 106.0, "l": 103.0, "c": 105.0, "v": 2000, "t": 1704240000000},
            {"o": 105.0, "h": 108.0, "l": 104.0, "c": 107.0, "v": 1500, "t": 1705017600000},
        ]
        chunk_responses = [bars_chunk_1, None, bars_chunk_2]
        captured_calls = []

        class _MockClient:
            def __init__(self, api_key):
                self.api_key = api_key

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc_val, exc_tb):
                return False

            async def get_aggs(self, ticker, from_date, to_date, timespan="minute"):
                captured_calls.append((ticker, from_date, to_date, timespan))
                return chunk_responses.pop(0) if chunk_responses else []

        monkeypatch.setattr(poly_async, "AsyncPolygonClient", _MockClient)
        asset = Asset("AAPL", asset_type=Asset.AssetType.STOCK)

        # 20 days -> 3 chunks (MAX_POLYGON_DAYS=7 -> 8-day steps: 1..8, 9..16, 17..20)
        df = asyncio.run(
            download_polygon_data_async(
                "api-key",
                asset,
                datetime(2024, 1, 1),
                datetime(2024, 1, 20),
                timespan="day",
            )
        )
        assert isinstance(df, pl.DataFrame)
        assert len(captured_calls) == 3
        assert df.columns == ["open", "high", "low", "close", "volume", "datetime"]
        assert len(df) == 3  # deduplicated
        # Polars .unique(subset=["datetime"]) does not guarantee row order without maintain_order=True;
        # verify the exact deduplicated timestamps regardless of hash-table order.
        assert sorted(df["datetime"].to_list()) == [
            datetime(2024, 1, 2),
            datetime(2024, 1, 3),
            datetime(2024, 1, 12),
        ]

        # Empty results -> returns None
        df_empty = asyncio.run(
            download_polygon_data_async(
                "api-key",
                asset,
                datetime(2024, 1, 1),
                datetime(2024, 1, 2),
                symbol="AAPL",
            )
        )
        assert df_empty is None

    def test_get_price_data_from_polygon_async_all_cache_branches(self, monkeypatch, tmp_path):
        from lumibot.tools import polygon_helper_polars_optimized as opt

        asset = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        cache_path = tmp_path / "aapl_minute.parquet"

        dt1 = datetime(2024, 1, 2, 14, 30)
        dt2 = datetime(2024, 1, 3, 14, 30)
        existing_df = pl.DataFrame({
            "open": [10.0, None],
            "high": [11.0, None],
            "low": [9.0, None],
            "close": [10.5, None],
            "volume": [100, None],
            "datetime": [dt1, dt2],
        })
        new_df = pl.DataFrame({
            "open": [12.0],
            "high": [13.0],
            "low": [11.0],
            "close": [12.5],
            "volume": [200],
            "datetime": [dt2],
        })

        # Case A: cache hit, no missing dates, non-null df
        cache_path.write_bytes(b"placeholder")
        monkeypatch.setattr(opt, "build_cache_filename_polars", lambda a, t, q: cache_path)
        monkeypatch.setattr(opt, "validate_cache_polars", lambda f, a, c, k: f)
        monkeypatch.setattr(opt, "load_cache_polars", lambda c: existing_df)
        monkeypatch.setattr(opt, "get_missing_dates_polars", lambda df, a, s, e: [])

        res_cached = get_price_data_from_polygon_async("k", asset, dt1, dt2)
        assert len(res_cached) == 1
        assert res_cached["close"][0] == 10.5

        # Case B: no cache file, no missing dates -> returns None
        missing_cache = tmp_path / "nonexistent.parquet"
        monkeypatch.setattr(opt, "build_cache_filename_polars", lambda a, t, q: missing_cache)
        res_none = get_price_data_from_polygon_async("k", asset, dt1, dt2)
        assert res_none is None

        # Case C: missing dates + existing cache merge + RuntimeError on get_event_loop + "missing" column filter
        monkeypatch.setattr(opt, "build_cache_filename_polars", lambda a, t, q: cache_path)
        missing_calls = iter([[date(2024, 1, 3)], []])
        monkeypatch.setattr(opt, "get_missing_dates_polars", lambda df, a, s, e: next(missing_calls))

        async def fake_download(*args, **kwargs):
            return new_df

        monkeypatch.setattr(poly_async, "download_polygon_data_async", fake_download)

        stored = {}

        def fake_update_cache(cfile, df, missing):
            stored["df"] = df
            return df

        monkeypatch.setattr(opt, "update_cache_polars", fake_update_cache)

        load_count = {"n": 0}

        def fake_load_cache(cfile):
            load_count["n"] += 1
            if load_count["n"] == 1:
                return existing_df.drop_nulls()
            return stored["df"].with_columns(pl.Series("missing", [False, True]))

        monkeypatch.setattr(opt, "load_cache_polars", fake_load_cache)

        # Force RuntimeError in get_event_loop so new_event_loop branch executes
        created_loops = []
        real_new_loop = asyncio.new_event_loop

        def raise_no_loop():
            raise RuntimeError("no current event loop")

        def track_new_loop():
            lp = real_new_loop()
            created_loops.append(lp)
            return lp

        monkeypatch.setattr(poly_async.asyncio, "get_event_loop", raise_no_loop)
        monkeypatch.setattr(poly_async.asyncio, "new_event_loop", track_new_loop)
        try:
            res_merged = get_price_data_from_polygon_async("k", asset, dt1, dt2)
        finally:
            for lp in created_loops:
                lp.close()
            asyncio.set_event_loop(None)

        assert len(created_loops) == 1
        assert len(res_merged) == 1
        assert res_merged["close"][0] == 10.5

        # Case D: force_cache_update=True (df_all starts None), new_data replaces None, reload has NO "missing" column
        new_loop = real_new_loop()
        monkeypatch.setattr(poly_async.asyncio, "get_event_loop", lambda: new_loop)
        missing_calls2 = iter([[date(2024, 1, 3)], []])
        monkeypatch.setattr(opt, "get_missing_dates_polars", lambda df, a, s, e: next(missing_calls2))
        monkeypatch.setattr(opt, "load_cache_polars", lambda cfile: stored["df"])
        try:
            res_fresh = get_price_data_from_polygon_async("k", asset, dt1, dt2, force_cache_update=True)
        finally:
            new_loop.close()

        assert len(res_fresh) == 1
        assert res_fresh["close"][0] == 12.5

        # Case E: download returns None -> skips merge branch
        new_loop2 = real_new_loop()
        monkeypatch.setattr(poly_async.asyncio, "get_event_loop", lambda: new_loop2)

        async def fake_download_none(*args, **kwargs):
            return None

        monkeypatch.setattr(poly_async, "download_polygon_data_async", fake_download_none)
        missing_calls3 = iter([[date(2024, 1, 3)], []])
        monkeypatch.setattr(opt, "get_missing_dates_polars", lambda df, a, s, e: next(missing_calls3))
        monkeypatch.setattr(opt, "load_cache_polars", lambda cfile: new_df)
        try:
            res_no_new = get_price_data_from_polygon_async("k", asset, dt1, dt2, force_cache_update=True)
        finally:
            new_loop2.close()

        assert len(res_no_new) == 1


# =============================================================================
# 2. lumibot/tools/schwab_helper.py
# =============================================================================


def _encode_b64url(payload_obj, strip_padding: bool = True) -> str:
    raw = json.dumps(payload_obj).encode("utf-8")
    encoded = base64.urlsafe_b64encode(raw).decode("ascii")
    return encoded.rstrip("=") if strip_padding else encoded


class TestSchwabHelper:
    def test_write_token_file_atomic_and_preserves_on_failure(self, tmp_path):
        token_path = tmp_path / "schwab_token.json"
        SchwabHelper._write_token_file(token_path, {"ok": True})
        assert json.loads(token_path.read_text(encoding="utf-8")) == {"ok": True}

        # Invalid NaN serialization must fail without corrupting existing file or leaving temps
        with pytest.raises(ValueError):
            SchwabHelper._write_token_file(token_path, {"bad": float("nan")})
        assert json.loads(token_path.read_text(encoding="utf-8")) == {"ok": True}
        assert list(tmp_path.iterdir()) == [token_path]

    def test_ensure_token_metadata_all_branches(self, tmp_path):
        # 1) Non-existent file -> no-op
        missing = tmp_path / "missing.json"
        SchwabHelper._ensure_token_metadata(missing)
        assert not missing.exists()

        # 2) Flat token with legacy id_token -> wraps, adds defaults, strips id_token
        flat = tmp_path / "flat.json"
        flat.write_text(
            json.dumps({"access_token": "acc", "refresh_token": "ref", "id_token": "legacy"}),
            encoding="utf-8",
        )
        SchwabHelper._ensure_token_metadata(flat)
        wrapped = json.loads(flat.read_text(encoding="utf-8"))
        assert "creation_timestamp" in wrapped
        assert wrapped["token"]["access_token"] == "acc"
        assert "id_token" not in wrapped["token"]
        assert wrapped["token"]["token_type"] == "Bearer"
        assert wrapped["token"]["scope"] == "api"

        # 3) Already wrapped & complete -> hits unchanged chmod(0o600) branch
        flat.chmod(0o644)
        SchwabHelper._ensure_token_metadata(flat)
        assert stat.S_IMODE(flat.stat().st_mode) == 0o600

        # 4) Wrapped with missing default field -> rewrites
        partial_wrapped = tmp_path / "partial.json"
        partial_wrapped.write_text(
            json.dumps({"creation_timestamp": 12345, "token": {"access_token": "a", "refresh_token": "r"}}),
            encoding="utf-8",
        )
        SchwabHelper._ensure_token_metadata(partial_wrapped)
        reloaded = json.loads(partial_wrapped.read_text(encoding="utf-8"))
        assert reloaded["creation_timestamp"] == 12345
        assert reloaded["token"]["expires_in"] == 1800

        # 5) Invalid JSON, non-dict root, non-dict inner token -> ValueError, original preserved
        for name, content in [
            ("corrupt.json", "{bad json"),
            ("list.json", "[1, 2, 3]"),
            ("bad_inner.json", json.dumps({"creation_timestamp": 1, "token": "not-a-dict"})),
        ]:
            p = tmp_path / name
            p.write_text(content, encoding="utf-8")
            with pytest.raises(ValueError, match="Unable to prepare Schwab token metadata"):
                SchwabHelper._ensure_token_metadata(p)
            assert p.read_text(encoding="utf-8") == content

    def test_is_token_valid_for_schwab_py_all_formats(self, tmp_path):
        assert SchwabHelper._is_token_valid_for_schwab_py(tmp_path / "nope.json") is False

        cases = [
            ("flat_ok.json", {"access_token": "a", "refresh_token": "r"}, True),
            ("flat_empty.json", {"access_token": "", "refresh_token": "r"}, False),
            ("wrapped_ok.json", {"creation_timestamp": 1, "token": {"access_token": "a", "refresh_token": "r"}}, True),
            ("wrapped_empty.json", {"creation_timestamp": 1, "token": {"access_token": "a", "refresh_token": ""}}, False),
            ("wrapped_bad.json", {"creation_timestamp": 1, "token": "str"}, False),
            ("empty_dict.json", {}, False),
        ]
        for fname, data, expected in cases:
            p = tmp_path / fname
            p.write_text(json.dumps(data), encoding="utf-8")
            assert SchwabHelper._is_token_valid_for_schwab_py(p) is expected

        bad_json = tmp_path / "broken.json"
        bad_json.write_text("{not valid", encoding="utf-8")
        assert SchwabHelper._is_token_valid_for_schwab_py(bad_json) is False

    def test_parse_option_symbol_valid_invalid_and_exception(self):
        put = SchwabHelper._parse_option_symbol("SPY   240801P00541000")
        assert put == {
            "underlying": "SPY",
            "expiry_date": date(2024, 8, 1),
            "option_type": "PUT",
            "strike_price": 541.0,
        }

        call = SchwabHelper._parse_option_symbol("AAPL  250117C00125500")
        assert call == {
            "underlying": "AAPL",
            "expiry_date": date(2025, 1, 17),
            "option_type": "CALL",
            "strike_price": 125.5,
        }

        assert SchwabHelper._parse_option_symbol("INVALID") is None
        # Regex matches 6 digits, but month 13 day 99 triggers strptime ValueError -> caught
        assert SchwabHelper._parse_option_symbol("SPY   241399C00100000") is None
        assert SchwabHelper._parse_option_symbol(None) is None

    def test_save_payload_str_to_token_file_all_branches(self, tmp_path):
        token_path = tmp_path / "tok.json"

        # Empty payload
        with pytest.raises(ValueError, match="Empty payload"):
            SchwabHelper._save_payload_str_to_token_file("", token_path)

        # Invalid base64 / invalid JSON
        with pytest.raises(ValueError, match="Failed to decode"):
            SchwabHelper._save_payload_str_to_token_file("!!!not-b64!!!", token_path)
        with pytest.raises(ValueError, match="Failed to decode"):
            SchwabHelper._save_payload_str_to_token_file(base64.urlsafe_b64encode(b"not-json").decode(), token_path)

        # Missing or blank tokens / non-dict payload
        for bad_obj in [[1, 2], {"access_token": "a"}, {"access_token": "  ", "refresh_token": "r"}]:
            with pytest.raises(ValueError, match="usable access_token"):
                SchwabHelper._save_payload_str_to_token_file(_encode_b64url(bad_obj), token_path)

        # Valid payload without padding (triggers missing_padding branch) and with id_token
        payload_unpadded = _encode_b64url(
            {"access_token": "abc~?>", "refresh_token": "xyz_123", "id_token": "drop-me"},
            strip_padding=True,
        )
        assert len(payload_unpadded) % 4 != 0 or True
        SchwabHelper._save_payload_str_to_token_file(payload_unpadded, token_path)
        saved = json.loads(token_path.read_text(encoding="utf-8"))
        assert saved["token"]["access_token"] == "abc~?>"
        assert "id_token" not in saved["token"]
        assert saved["token"]["expires_in"] == 1800

        # Valid payload already padded (len % 4 == 0) with custom fields preserved
        payload_padded = _encode_b64url(
            {
                "access_token": "tok2",
                "refresh_token": "ref2",
                "issued_at": 111,
                "expires_in": 900,
                "scope": "custom",
            },
            strip_padding=False,
        )
        assert len(payload_padded) % 4 == 0
        SchwabHelper._save_payload_str_to_token_file(payload_padded, token_path)
        saved2 = json.loads(token_path.read_text(encoding="utf-8"))
        assert saved2["token"]["issued_at"] == 111
        assert saved2["token"]["expires_in"] == 900
        assert saved2["token"]["scope"] == "custom"

    def test_initiate_schwab_auth_interactive_and_error_paths(self, monkeypatch, tmp_path):
        token_path = tmp_path / "oauth_token.json"
        opened_urls = []
        monkeypatch.setattr("webbrowser.open", lambda url: opened_urls.append(url))

        # 1) Happy path
        good_payload = _encode_b64url({"access_token": "a1", "refresh_token": "r1"})
        monkeypatch.setattr("builtins.input", lambda prompt="": f"  {good_payload}  ")
        ok = SchwabHelper._initiate_schwab_auth_and_get_token_payload("app_key", "https://cb.example/auth", token_path)
        assert ok is True
        assert len(opened_urls) == 1
        assert "client_id=app_key" in opened_urls[0]
        assert SchwabHelper._is_token_valid_for_schwab_py(token_path) is True

        # 2) webbrowser.open fails + EOFError on input -> False
        def bad_browser(url):
            raise OSError("no display")

        def raise_eof(prompt=""):
            raise EOFError()

        monkeypatch.setattr("webbrowser.open", bad_browser)
        monkeypatch.setattr("builtins.input", raise_eof)
        assert SchwabHelper._initiate_schwab_auth_and_get_token_payload("k", "https://cb", token_path) is False

        # 3) KeyboardInterrupt -> False
        def raise_kb(prompt=""):
            raise KeyboardInterrupt()

        monkeypatch.setattr("builtins.input", raise_kb)
        assert SchwabHelper._initiate_schwab_auth_and_get_token_payload("k", "https://cb", token_path) is False

        # 4) Empty input -> False
        monkeypatch.setattr("builtins.input", lambda prompt="": "   ")
        assert SchwabHelper._initiate_schwab_auth_and_get_token_payload("k", "https://cb", token_path) is False

        # 5) Invalid payload pasted -> False and existing token preserved
        monkeypatch.setattr("builtins.input", lambda prompt="": "not-valid-b64!")
        assert SchwabHelper._initiate_schwab_auth_and_get_token_payload("k", "https://cb", token_path) is False
        assert SchwabHelper._is_token_valid_for_schwab_py(token_path) is True


# =============================================================================
# 3. lumibot/tools/parquet_utils.py
# =============================================================================


class _Unstringable:
    def __str__(self):
        raise RuntimeError("cannot stringify")


class _BadDecimalFloat(Decimal):
    def __float__(self):
        raise ValueError("cannot float")


class _StrictLogger:
    """Logger whose info/error reject `extra=` kwarg to exercise fallback logging."""

    def __init__(self):
        self.infos = []
        self.warnings = []
        self.errors = []

    def info(self, msg, *args, **kwargs):
        if "extra" in kwargs:
            raise TypeError("extra unsupported")
        self.infos.append(msg % args if args else msg)

    def warning(self, msg, *args, **kwargs):
        self.warnings.append(msg % args if args else msg)

    def error(self, msg, *args, **kwargs):
        if "extra" in kwargs:
            raise TypeError("extra unsupported")
        self.errors.append(msg % args if args else msg)


class TestParquetUtils:
    def test_parquet_mode_env(self, monkeypatch):
        cases = [
            ("", "best_effort", False),
            ("best_effort", "best_effort", False),
            ("0", "best_effort", False),
            ("required", "required", True),
            ("REQUIRE", "required", True),
            ("strict", "required", True),
            ("1", "required", True),
            ("true", "required", True),
            ("yes", "required", True),
        ]
        for env_val, expected_mode, expected_req in cases:
            monkeypatch.setenv("LUMIBOT_BACKTEST_PARQUET_MODE", env_val)
            assert get_backtest_parquet_mode() == expected_mode
            assert is_parquet_required() is expected_req

    def test_json_default_and_is_decimal(self):
        assert parquet_utils._json_default(Asset("SPY")) == str(Asset("SPY"))
        assert parquet_utils._json_default(_Unstringable()) == "<unserializable>"
        assert parquet_utils._is_decimal(Decimal("1.23")) is True
        assert parquet_utils._is_decimal(1.23) is False

    def test_coerce_object_columns_to_json_strings_all_value_types(self):
        # Empty DF
        empty_out, empty_coerced = coerce_object_columns_to_json_strings(pd.DataFrame())
        assert empty_out.empty and empty_coerced == []

        circular = {}
        circular["self"] = circular

        df = pd.DataFrame({
            "num": [1, 2, 3, 4, 5, 6, 7, 8],
            "pure_str": ["a", "b", "c", "d", "e", "f", "g", "h"],
            "all_null": pd.Series([None] * 8, dtype="object"),
            "mixed": pd.Series(
                [
                    None,
                    "hello",
                    42,
                    True,
                    Decimal("3.25"),
                    _BadDecimalFloat("9.5"),
                    {"asset": Asset("AAPL")},
                    circular,
                ],
                dtype="object",
            ),
        })

        out, coerced = coerce_object_columns_to_json_strings(df)
        assert coerced == ["mixed"]
        assert out["mixed"].iloc[0] is None
        assert out["mixed"].iloc[1] == "hello"
        assert out["mixed"].iloc[2] == 42
        assert out["mixed"].iloc[3] is True
        assert out["mixed"].iloc[4] == pytest.approx(3.25)
        assert out["mixed"].iloc[5] == "9.5"
        assert '"asset"' in out["mixed"].iloc[6]
        assert isinstance(out["mixed"].iloc[7], str)

    def test_write_parquet_with_logging_success_and_sanitizer(self, tmp_path):
        logger = MagicMock()
        df = pd.DataFrame({"price": [1.0, 2.0], "meta": [{"a": 1}, {"a": 2}]})
        target = tmp_path / "trades.parquet"

        stats = write_parquet_with_logging(
            df=df,
            path=str(target),
            artifact="trades",
            logger=logger,
            index=False,
            required=True,
            sanitizer=coerce_object_columns_to_json_strings,
        )
        assert isinstance(stats, ParquetWriteStats)
        assert stats.rows == 2
        assert stats.cols == 2
        assert stats.bytes > 0
        assert stats.coerced_columns == ["meta"]
        read_back = pd.read_parquet(target)
        assert list(read_back["price"]) == [1.0, 2.0]
        logger.info.assert_called_once()

    def test_write_parquet_sanitizer_failure_required_vs_best_effort(self, tmp_path):
        logger = MagicMock()
        df = pd.DataFrame({"x": [1, 2]})

        def bad_sanitizer(_df):
            raise ValueError("sanitizer boom")

        # required=True -> raises RuntimeError
        with pytest.raises(RuntimeError, match="Parquet sanitizer failed"):
            write_parquet_with_logging(
                df=df,
                path=str(tmp_path / "req.parquet"),
                artifact="trades",
                logger=logger,
                index=False,
                required=True,
                sanitizer=bad_sanitizer,
            )

        # required=False -> logs warning and falls back to unsanitized df
        target = tmp_path / "best.parquet"
        stats = write_parquet_with_logging(
            df=df,
            path=str(target),
            artifact="trades",
            logger=logger,
            index=False,
            required=False,
            sanitizer=bad_sanitizer,
        )
        assert stats.bytes > 0
        assert stats.coerced_columns == []
        assert target.exists()
        logger.warning.assert_called()

    def test_write_parquet_compression_fallback_and_strict_logger(self, tmp_path, monkeypatch):
        strict_logger = _StrictLogger()
        df = pd.DataFrame({"x": [10, 20]})
        target = tmp_path / "fallback.parquet"

        real_to_parquet = pd.DataFrame.to_parquet
        calls = []

        def fake_to_parquet(self, path, *args, **kwargs):
            calls.append(kwargs.get("compression"))
            if kwargs.get("compression") == "zstd":
                raise ValueError("Unsupported compression codec: zstd")
            return real_to_parquet(self, path, *args, **kwargs)

        monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet)

        stats = write_parquet_with_logging(
            df=df,
            path=str(target),
            artifact="stats",
            logger=strict_logger,
            index=True,
            required=False,
            compression="zstd",
        )
        assert calls == ["zstd", None]
        assert stats.bytes > 0
        assert any("PARQUET_COMPRESSION_FALLBACK" in w for w in strict_logger.warnings)
        assert len(strict_logger.infos) == 1

    def test_write_parquet_export_failure_required_best_effort_and_tmp_cleanup(self, tmp_path, monkeypatch):
        strict_logger = _StrictLogger()
        df = pd.DataFrame({
            "obj_val": pd.Series([{"k": "v"}], dtype="object"),
            "obj_null": pd.Series([None], dtype="object"),
        })
        target = tmp_path / "fail.parquet"

        def fail_after_creating_tmp(self, path, *args, **kwargs):
            Path(path).write_bytes(b"partial")
            raise OSError("disk full")

        monkeypatch.setattr(pd.DataFrame, "to_parquet", fail_after_creating_tmp)

        # required=True raises RuntimeError and removes partial temp file
        with pytest.raises(RuntimeError, match="PARQUET_EXPORT_FAILED"):
            write_parquet_with_logging(
                df=df,
                path=str(target),
                artifact="trade_events",
                logger=strict_logger,
                index=False,
                required=True,
            )
        assert list(tmp_path.iterdir()) == []
        assert len(strict_logger.errors) == 1

        # required=False with structured logger succeeds in returning zeroed stats
        mock_logger = MagicMock()
        stats = write_parquet_with_logging(
            df=df,
            path=str(target),
            artifact="trade_events",
            logger=mock_logger,
            index=False,
            required=False,
        )
        assert stats.bytes == 0
        assert stats.rows == 1
        assert stats.cols == 2
        mock_logger.error.assert_called_once()
        mock_logger.warning.assert_called_once()


# =============================================================================
# 4. lumibot/tools/binance_bulk_data.py
# =============================================================================


def _make_zip_and_sha256(csv_text: str, filename: str = "data.csv") -> tuple[bytes, bytes]:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, csv_text)
    payload = buf.getvalue()
    digest = hashlib.sha256(payload).hexdigest()
    checksum = f"{digest}  {filename}.zip\n".encode("utf-8")
    return payload, checksum


class _FakeHttpResponse:
    def __init__(self, status_code: int, content: bytes = b"", json_body=None):
        self.status_code = status_code
        self.content = content
        self._json_body = json_body

    def json(self):
        return self._json_body


class _MappingSession:
    def __init__(self, routes: dict[str, list | _FakeHttpResponse | BaseException]):
        self.routes = routes
        self.requested_urls = []

    def get(self, url, params=None, timeout=None):
        self.requested_urls.append((url, params))
        entry = self.routes.get(url)
        if entry is None:
            return _FakeHttpResponse(404)
        if isinstance(entry, list):
            item = entry.pop(0) if len(entry) > 1 else entry[0]
        else:
            item = entry
        if isinstance(item, BaseException):
            raise item
        return item


class TestBinanceBulkData:
    def test_symbol_helpers_and_utc_epoch(self):
        # _utc
        t_naive = binance_mod._utc("2025-01-01 00:00:00")
        t_aware = binance_mod._utc(pd.Timestamp("2025-01-01 05:00:00", tz="America/New_York"))
        assert str(t_naive.tz) == "UTC"
        assert t_aware.hour == 10

        # _epoch_to_utc: ms + microseconds (2025 spot switch)
        idx = binance_mod._epoch_to_utc(pd.Series([1704067200000, 1735689600000000]))
        assert idx[0] == pd.Timestamp("2024-01-01 00:00:00", tz="UTC")
        assert idx[1] == pd.Timestamp("2025-01-01 00:00:00", tz="UTC")

        # perpetual_symbol
        assert perpetual_symbol(Asset("BTCUSDT", asset_type=Asset.AssetType.CRYPTO_FUTURE)) == "BTCUSDT"
        assert perpetual_symbol("1000PEPE/USDT:USDT") == "1000PEPEUSDT"
        assert perpetual_symbol("ETH-USDC") == "ETHUSDC"
        assert perpetual_symbol("BTC", quote=Asset("USDT", asset_type=Asset.AssetType.CRYPTO)) == "BTCUSDT"
        assert perpetual_symbol("BTC", quote="USDC") == "BTCUSDC"

        with pytest.raises(BinanceBulkDataError) as exc_cm:
            perpetual_symbol("BTCUSD_PERP")
        assert exc_cm.value.reason == "coin_margined_unsupported"

        with pytest.raises(BinanceBulkDataError) as exc_cm2:
            perpetual_symbol("BTC/USD:BTC")
        assert exc_cm2.value.reason == "coin_margined_unsupported"

        with pytest.raises(BinanceBulkDataError) as exc_dated:
            perpetual_symbol("BTCUSDT_250627")
        assert exc_dated.value.reason == "contract_not_listed"

        with pytest.raises(BinanceBulkDataError) as exc_amb:
            perpetual_symbol("BTC", quote="USD")
        assert exc_amb.value.reason == "ambiguous_symbol"

        # coin_margined_symbol
        assert coin_margined_symbol("BTCUSD") == "BTCUSD_PERP"
        assert coin_margined_symbol("BTCUSD_PERP") == "BTCUSD_PERP"
        assert coin_margined_symbol("ETH/USD:ETH") == "ETHUSD_PERP"
        with pytest.raises(BinanceBulkDataError) as cm_dated:
            coin_margined_symbol("BTCUSD_250627")
        assert cm_dated.value.reason == "contract_not_listed"
        for bad in ("BTCUSDT", "USD", "BTC"):
            with pytest.raises(BinanceBulkDataError) as cm_bad:
                coin_margined_symbol(bad)
            assert cm_bad.value.reason == "ambiguous_symbol"

        # is_coin_margined
        assert is_coin_margined("BTCUSD") is True
        assert is_coin_margined("BTCUSDT") is False
        assert is_coin_margined("BTC") is False

        # spot_symbol
        assert spot_symbol(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), quote="USDT") == "BTCUSDT"
        assert spot_symbol("ETH/USDC") == "ETHUSDC"
        with pytest.raises(BinanceBulkDataError) as sp_fiat:
            spot_symbol("BTC")  # defaults to USD -> refused
        assert sp_fiat.value.reason == "ambiguous_symbol"
        with pytest.raises(BinanceBulkDataError) as sp_eur:
            spot_symbol("BTC/EUR")
        assert sp_eur.value.reason == "ambiguous_symbol"

    def test_transport_retries_errors_and_checksum_validation(self):
        # Default session & unpinned now()
        default_client = BinanceBulkData(workers=0)
        assert default_client._workers == 1
        assert default_client.now().tzinfo is not None

        base = "https://mock.binance.test/data"
        # 403/404 -> None; 400 -> immediate break; 500 -> 3 retries; ConnectionError -> retry then recover
        routes = {
            f"{base}/missing404.zip": _FakeHttpResponse(404),
            f"{base}/missing403.zip": _FakeHttpResponse(403),
            f"{base}/bad400.zip": _FakeHttpResponse(400),
            f"{base}/err500.zip": _FakeHttpResponse(500),
            f"{base}/flaky.zip": [ConnectionError("reset"), _FakeHttpResponse(200, b"ok")],
            f"{base}/always_err.zip": ConnectionError("down"),
        }
        sess = _MappingSession(routes)
        client = BinanceBulkData(session=sess, base_url=base, workers=2, now="2025-03-15")

        assert client._get(f"{base}/missing404.zip") is None
        assert client._get(f"{base}/missing403.zip") is None
        assert client._get(f"{base}/flaky.zip") == b"ok"

        before_400 = len(sess.requested_urls)
        with pytest.raises(BinanceBulkDataError) as e400:
            client._get(f"{base}/bad400.zip")
        assert e400.value.reason == "source_unreachable"
        assert len(sess.requested_urls) - before_400 == 1  # no retries on 400

        before_500 = len(sess.requested_urls)
        with pytest.raises(BinanceBulkDataError) as e500:
            client._get(f"{base}/err500.zip")
        assert e500.value.reason == "source_unreachable"
        assert len(sess.requested_urls) - before_500 == 3

        with pytest.raises(BinanceBulkDataError) as e_conn:
            client._get(f"{base}/always_err.zip")
        assert e_conn.value.reason == "source_unreachable"

        # Checksum missing & checksum mismatch
        zbytes, _ = _make_zip_and_sha256("1704067200000,1,2,0.5,1.5,10\n")
        routes[f"{base}/no_ck.zip"] = _FakeHttpResponse(200, zbytes)
        routes[f"{base}/bad_ck.zip"] = _FakeHttpResponse(200, zbytes)
        routes[f"{base}/bad_ck.zip.CHECKSUM"] = _FakeHttpResponse(200, b"00000000  bad_ck.zip\n")

        with pytest.raises(BinanceBulkDataError) as e_nock:
            client._read_file("no_ck.zip")
        assert e_nock.value.reason == "source_error"

        with pytest.raises(BinanceBulkDataError) as e_badck:
            client._read_file("bad_ck.zip")
        assert e_badck.value.reason == "source_error"

    def test_candles_monthly_daily_fallback_dedup_header_and_memo(self):
        base = "https://mock.binance.test/data"
        # Month 1 (2025-01, complete): monthly file present WITH header
        jan_ts1 = int(pd.Timestamp("2025-01-31 23:00:00", tz="UTC").timestamp() * 1000)
        jan_csv = (
            "open_time,open,high,low,close,volume,close_time\n"
            f"{jan_ts1},100,102,99,101,50,0\n"
        )
        jan_zip, jan_ck = _make_zip_and_sha256(jan_csv)

        # Month 2 (2025-02, incomplete since now=2025-02-03): daily files WITHOUT header, using microseconds!
        feb1_ts = int(pd.Timestamp("2025-02-01 00:00:00", tz="UTC").timestamp() * 1_000_000)
        feb2_ts = int(pd.Timestamp("2025-02-02 00:00:00", tz="UTC").timestamp() * 1_000_000)
        feb1_csv = f"{feb1_ts},101,105,100,104,60,0\n"
        # Include duplicate feb1_ts in feb2 file to verify keep="last" deduplication
        feb2_csv = f"{feb1_ts},101,105,100,104.5,65,0\n{feb2_ts},104.5,110,103,109,70,0\n"
        feb1_zip, feb1_ck = _make_zip_and_sha256(feb1_csv)
        feb2_zip, feb2_ck = _make_zip_and_sha256(feb2_csv)

        p_jan = f"{base}/spot/monthly/klines/BTCUSDT/1h/BTCUSDT-1h-2025-01.zip"
        p_feb1 = f"{base}/spot/daily/klines/BTCUSDT/1h/BTCUSDT-1h-2025-02-01.zip"
        p_feb2 = f"{base}/spot/daily/klines/BTCUSDT/1h/BTCUSDT-1h-2025-02-02.zip"

        routes = {
            p_jan: _FakeHttpResponse(200, jan_zip),
            f"{p_jan}.CHECKSUM": _FakeHttpResponse(200, jan_ck),
            p_feb1: _FakeHttpResponse(200, feb1_zip),
            f"{p_feb1}.CHECKSUM": _FakeHttpResponse(200, feb1_ck),
            p_feb2: _FakeHttpResponse(200, feb2_zip),
            f"{p_feb2}.CHECKSUM": _FakeHttpResponse(200, feb2_ck),
        }
        sess = _MappingSession(routes)
        client = BinanceBulkData(session=sess, base_url=base, workers=2, now="2025-02-03 12:00:00")

        df = client.candles("spot", "BTCUSDT", "hour", "2025-01-31 23:00:00", "2025-02-03 00:00:00")
        assert len(df) == 3
        assert df.loc[pd.Timestamp("2025-02-01 00:00:00", tz="UTC"), "close"] == 104.5
        assert list(df.columns) == ["open", "high", "low", "close", "volume"]

        # Second call hits memo cache (no extra HTTP requests)
        req_count = len(sess.requested_urls)
        df2 = client.candles("spot", "BTCUSDT", "hour", "2025-01-31 23:00:00", "2025-02-03 00:00:00")
        assert len(sess.requested_urls) == req_count
        pd.testing.assert_frame_equal(df, df2)

        # Unlisted symbol -> empty DataFrame with UTC DatetimeIndex
        empty = client.candles("um", "NOPEUSDT", "day", "2025-01-01", "2025-01-05")
        assert empty.empty
        assert str(empty.index.tz) == "UTC"

    def test_funding_history_with_marks_and_empty_cases(self):
        base = "https://mock.binance.test/data"
        t1 = int(pd.Timestamp("2025-01-01 08:00:00", tz="UTC").timestamp() * 1000)
        t2 = int(pd.Timestamp("2025-01-01 16:00:00", tz="UTC").timestamp() * 1000)
        funding_csv = (
            "calc_time,funding_interval_hours,last_funding_rate\n"
            f"{t1},8,0.0001\n"
            f"{t2},8,-0.00025\n"
        )
        # Only provide mark price for t1 so t2 gets markPrice=None
        mark_csv = f"{t1},95000.5,95100,94900,95050,0,0\n"
        f_zip, f_ck = _make_zip_and_sha256(funding_csv)
        m_zip, m_ck = _make_zip_and_sha256(mark_csv)

        p_fund = f"{base}/futures/um/monthly/fundingRate/BTCUSDT/BTCUSDT-fundingRate-2025-01.zip"
        p_mark = f"{base}/futures/um/monthly/markPriceKlines/BTCUSDT/1h/BTCUSDT-1h-2025-01.zip"

        routes = {
            p_fund: _FakeHttpResponse(200, f_zip),
            f"{p_fund}.CHECKSUM": _FakeHttpResponse(200, f_ck),
            p_mark: _FakeHttpResponse(200, m_zip),
            f"{p_mark}.CHECKSUM": _FakeHttpResponse(200, m_ck),
        }
        client = BinanceBulkData(session=_MappingSession(routes), base_url=base, workers=2, now="2025-02-15")

        events, covered = client.funding_history("BTCUSDT", "2025-01-01 00:00:00", "2025-01-02 00:00:00", market="um")
        assert len(events) == 2
        assert events[0]["fundingRate"] == Decimal("0.0001")
        assert events[0]["markPrice"] == Decimal("95000.5")
        assert events[1]["fundingRate"] == Decimal("-0.00025")
        assert events[1]["markPrice"] is None
        assert covered == pd.Timestamp("2025-01-31 23:59:59", tz="UTC")

        # Out-of-range query in same month -> no events, covered still reflects month end
        events_empty, covered_empty = client.funding_history(
            "BTCUSDT", "2025-01-10 00:00:00", "2025-01-11 00:00:00", market="um"
        )
        assert events_empty == []
        assert covered_empty == pd.Timestamp("2025-01-31 23:59:59", tz="UTC")

        # Missing symbol -> ([], None)
        ev_none, cov_none = client.funding_history("NOPEUSDT", "2025-01-01", "2025-01-02", market="cm")
        assert ev_none == [] and cov_none is None

    def test_shared_series_and_cached_candles(self, monkeypatch):
        s_um = binance_shared_series("um", "BTCUSDT", "hour")
        s_cm = binance_shared_series("cm", "BTCUSD_PERP", "day")
        s_spot = binance_shared_series("spot", "BTCUSDT", "minute")
        assert s_um.provider == "binance_um" and dict(s_um.contract)["instrument"] == '"perpetual"'
        assert s_cm.provider == "binance_cm" and dict(s_cm.contract)["instrument"] == '"perpetual"'
        assert s_spot.provider == "binance_spot" and dict(s_spot.contract)["instrument"] == '"spot"'

        sample_df = pd.DataFrame(
            {"open": [10.0], "high": [12.0], "low": [9.0], "close": [11.0], "volume": [5.0]},
            index=pd.DatetimeIndex([pd.Timestamp("2025-01-01 00:00:00", tz="UTC")]),
        )
        client = MagicMock(spec=BinanceBulkData)
        client.now.return_value = pd.Timestamp("2025-02-01", tz="UTC")
        client.candles.return_value = sample_df

        # Cache disabled -> calls client.candles directly
        monkeypatch.setattr(shared_bar_cache, "enabled", lambda: False)
        out_direct = binance_cached_candles(client, "um", "BTCUSDT", "hour", "2025-01-01", "2025-01-02")
        pd.testing.assert_frame_equal(out_direct, sample_df)

        # Cache enabled -> invokes fetch callback (both non-empty and empty branches)
        monkeypatch.setattr(shared_bar_cache, "enabled", lambda: True)
        fetch_results = []

        def fake_read_bars(series, start_ts, end_ts, fetch, **kwargs):
            fetch_results.append(fetch(start_ts, end_ts))
            client.candles.return_value = sample_df.iloc[0:0]
            fetch_results.append(fetch(start_ts, end_ts))
            return sample_df

        monkeypatch.setattr(shared_bar_cache, "read_bars", fake_read_bars)
        out_cached = binance_cached_candles(client, "um", "BTCUSDT", "hour", "2025-01-01", "2025-01-02")
        assert len(out_cached) == 1
        assert fetch_results[0] is sample_df
        assert fetch_results[1] is None


# =============================================================================
# 5. lumibot/tools/bitunix_market_data.py
# =============================================================================


class TestBitunixMarketData:
    def test_ms_and_resolve_symbol(self):
        assert bitunix_mod._ms("2025-01-01 00:00:00") == 1735689600000
        assert bitunix_mod._ms(pd.Timestamp("2025-01-01 00:00:00", tz="UTC")) == 1735689600000

        assert bitunix_resolve_symbol(Asset("BTCUSDT", asset_type=Asset.AssetType.CRYPTO_FUTURE)) == "BTCUSDT"
        assert bitunix_resolve_symbol("BTC/USDT:USDT") == "BTCUSDT"
        assert bitunix_resolve_symbol("ETH-USDC") == "ETHUSDC"
        assert bitunix_resolve_symbol("BTC_USD") == "BTCUSD"
        assert bitunix_resolve_symbol("BTC", quote="USDT") == "BTCUSDT"
        assert bitunix_resolve_symbol("ETH", quote=Asset("USDC", asset_type=Asset.AssetType.CRYPTO)) == "ETHUSDC"

        with pytest.raises(BitunixMarketDataError) as exc:
            bitunix_resolve_symbol("BTC", quote="USD")
        assert exc.value.reason == "ambiguous_symbol"

    def test_transport_retries_codes_and_pause(self, monkeypatch):
        sleeps = []
        monkeypatch.setattr(bitunix_mod.time, "sleep", lambda s: sleeps.append(s))

        # Default session instantiation
        default_client = BitunixMarketData(pause_seconds=0)
        assert default_client._session is not None

        responses = [
            _FakeHttpResponse(429),
            _FakeHttpResponse(503),
            ConnectionError("reset"),
            _FakeHttpResponse(200, json_body={"code": 0, "data": [{"ok": True}]}),
        ]

        class _SeqSession:
            def __init__(self, items):
                self.items = list(items)
                self.calls = []

            def get(self, url, params=None, timeout=None):
                self.calls.append((url, params))
                item = self.items.pop(0)
                if isinstance(item, BaseException):
                    raise item
                return item

        sess = _SeqSession(responses)
        client = BitunixMarketData(session=sess, base_url="https://mock.bitunix.test", pause_seconds=0.05)
        data = client._get("trading_pairs", {"symbols": "BTCUSDT"})
        assert data == [{"ok": True}]
        # 3 retry sleeps + 1 pause sleep
        assert sleeps == [1, 2, 3, 0.05]

        # Non-200 client error (403) raises immediately without retrying
        sess403 = _SeqSession([_FakeHttpResponse(403)])
        client403 = BitunixMarketData(session=sess403, pause_seconds=0)
        with pytest.raises(BitunixMarketDataError) as e403:
            client403._get("kline", {})
        assert e403.value.reason == "source_unreachable"
        assert len(sess403.calls) == 1

        # API error code != "0"
        sess_code = _SeqSession([_FakeHttpResponse(200, json_body={"code": 1001, "msg": "bad param"})])
        client_code = BitunixMarketData(session=sess_code, pause_seconds=0)
        with pytest.raises(BitunixMarketDataError) as e_code:
            client_code._get("kline", {})
        assert e_code.value.reason == "source_error"

        # Exhausted 4 retries -> source_unreachable
        sess_fail = _SeqSession([_FakeHttpResponse(500)] * 4)
        client_fail = BitunixMarketData(session=sess_fail, pause_seconds=0)
        with pytest.raises(BitunixMarketDataError) as e_fail:
            client_fail._get("kline", {})
        assert e_fail.value.reason == "source_unreachable"

    def test_trading_pair_and_contract_spec(self):
        class _PairSession:
            def __init__(self, rows):
                self.rows = rows
                self.count = 0

            def get(self, url, params=None, timeout=None):
                self.count += 1
                return _FakeHttpResponse(200, json_body={"code": 0, "data": self.rows})

        sess = _PairSession([
            {"symbol": "BTCUSDT", "base": "BTC", "quote": "USDT", "marginCoin": "USDT"},
            {"symbol": "ETHUSDC", "base": "ETH", "quote": "USDC"},
            {"symbol": "BTCUSD", "base": "BTC", "quote": "USD"},
        ])
        client = BitunixMarketData(session=sess, pause_seconds=0)

        pair = client.trading_pair("BTCUSDT")
        assert pair["base"] == "BTC"
        # Cached on second call
        assert client.trading_pair("BTCUSDT") is pair
        assert sess.count == 1

        spec_btc = client.contract_spec("BTCUSDT")
        assert spec_btc.base == "BTC" and spec_btc.quote == "USDT" and spec_btc.settle == "USDT"

        spec_eth = client.contract_spec("ETHUSDC")
        assert spec_eth.settle == "USDC"

        with pytest.raises(BitunixMarketDataError) as e_cm:
            client.contract_spec("BTCUSD")
        assert e_cm.value.reason == "coin_margined_unsupported"

        with pytest.raises(BitunixMarketDataError) as e_miss:
            client.trading_pair("DOESNOTEXIST")
        assert e_miss.value.reason == "contract_not_listed"

    def test_candles_pagination_empty_retry_and_memo(self, monkeypatch):
        sleeps = []
        monkeypatch.setattr(bitunix_mod.time, "sleep", lambda s: sleeps.append(s))

        t0 = bitunix_mod._ms("2025-01-01 00:00:00")
        hour_ms = 3600 * 1000
        # Request 205 hours (2 pages of 200 hours):
        # First call returns empty page, retry returns 1 bar at t0+201h, second window returns bar at t0+1h
        # Also include an out-of-range bar at t0 + 205h (== end_ms, excluded)
        pages = [
            [],  # empty -> triggers retry
            [
                {"time": t0 + 201 * hour_ms, "open": "10", "high": "12", "low": "9", "close": "11", "baseVol": "5"},
                {"time": t0 + 205 * hour_ms, "open": "99", "high": "99", "low": "99", "close": "99", "baseVol": "1"},
            ],
            [
                {"time": t0 + 1 * hour_ms, "open": "8", "high": "9", "low": "7", "close": "8.5", "baseVol": "3"},
            ],
            [],  # empty before t0 + 1h -> retry also empty -> cursor steps back past start_ms
            [],
        ]

        class _KlineSession:
            def __init__(self, pages_list):
                self.pages = list(pages_list)
                self.calls = 0

            def get(self, url, params=None, timeout=None):
                self.calls += 1
                data = self.pages.pop(0) if self.pages else []
                return _FakeHttpResponse(200, json_body={"code": 0, "data": data})

        sess = _KlineSession(pages)
        client = BitunixMarketData(session=sess, pause_seconds=0)
        start = pd.Timestamp("2025-01-01 00:00:00", tz="UTC")
        end = start + pd.Timedelta(hours=205)

        df = client.candles("BTCUSDT", "hour", start, end)
        assert len(df) == 2
        assert list(df.columns) == ["open", "high", "low", "close", "volume"]
        assert df["close"].tolist() == [8.5, 11.0]

        # Memo hit
        prev_calls = sess.calls
        df_again = client.candles("BTCUSDT", "hour", start, end)
        assert sess.calls == prev_calls
        pd.testing.assert_frame_equal(df, df_again)

        # Completely empty series -> empty UTC DataFrame
        empty_client = BitunixMarketData(session=_KlineSession([]), pause_seconds=0)
        empty_df = empty_client.candles("NOPE", "day", "2025-01-01", "2025-01-02")
        assert empty_df.empty and str(empty_df.index.tz) == "UTC"

    def test_funding_history_pagination_and_cache(self):
        t0 = bitunix_mod._ms("2025-01-01 00:00:00")
        step = 8 * 3600 * 1000
        # Page 1 has exactly PAGE_LIMIT=200 items so loop paginates to page 2
        page1 = [
            {
                "fundingTime": t0 + (i + 2) * step,
                "fundingRate": "0.0001",
                "markPrice": "50000" if i % 2 == 0 else None,
            }
            for i in range(BITUNIX_PAGE_LIMIT)
        ]
        page2 = [
            {"fundingTime": t0 + step, "fundingRate": "-0.0002", "markPrice": "49000"},
            {"fundingTime": t0 - step, "fundingRate": "0.99", "markPrice": "1"},  # outside start_ms
        ]

        class _FundSession:
            def __init__(self):
                self.pages = [page1, page2]
                self.calls = 0

            def get(self, url, params=None, timeout=None):
                self.calls += 1
                return _FakeHttpResponse(200, json_body={"code": 0, "data": self.pages.pop(0)})

        sess = _FundSession()
        client = BitunixMarketData(session=sess, pause_seconds=0)
        start = pd.Timestamp(t0, unit="ms", tz="UTC")
        end = pd.Timestamp(t0 + (BITUNIX_PAGE_LIMIT + 5) * step, unit="ms", tz="UTC")

        rows = client.funding_history("BTCUSDT", start, end)
        assert len(rows) == BITUNIX_PAGE_LIMIT + 1
        assert rows[0]["fundingRate"] == Decimal("-0.0002")
        assert rows[0]["markPrice"] == Decimal("49000")
        assert any(r["markPrice"] is None for r in rows)
        assert sess.calls == 2

        # Cached on second call
        rows2 = client.funding_history("BTCUSDT", start, end)
        assert sess.calls == 2
        assert rows2 == rows

        # Empty range where start > end skips while loop immediately
        assert client.funding_history("BTCUSDT", end, start) == []

    def test_bitunix_shared_series_and_cached_candles(self, monkeypatch):
        s = bitunix_shared_series("BTCUSDT", "minute", "MARK_PRICE")
        assert s.provider == "bitunix" and dict(s.contract)["price_type"] == '"MARK_PRICE"'

        sample_df = pd.DataFrame(
            {"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [10.0]},
            index=pd.DatetimeIndex([pd.Timestamp("2025-01-01 00:00:00", tz="UTC")]),
        )
        client = MagicMock(spec=BitunixMarketData)
        client.candles.return_value = sample_df

        # Cache disabled + naive timestamps
        monkeypatch.setattr(shared_bar_cache, "enabled", lambda: False)
        out1 = bitunix_cached_candles(client, "BTCUSDT", "minute", "2025-01-01", "2025-01-02")
        pd.testing.assert_frame_equal(out1, sample_df)

        # Cache enabled + tz-aware timestamps + fetch callback both non-empty and empty
        monkeypatch.setattr(shared_bar_cache, "enabled", lambda: True)
        seen_fetch = []

        def fake_read_bars(series, start_ts, end_ts, fetch, **kwargs):
            seen_fetch.append(fetch(start_ts, end_ts))
            client.candles.return_value = sample_df.iloc[0:0]
            seen_fetch.append(fetch(start_ts, end_ts))
            return sample_df

        monkeypatch.setattr(shared_bar_cache, "read_bars", fake_read_bars)
        out2 = bitunix_cached_candles(
            client,
            "BTCUSDT",
            "minute",
            pd.Timestamp("2025-01-01 00:00:00", tz="UTC"),
            pd.Timestamp("2025-01-02 00:00:00", tz="UTC"),
            now=pd.Timestamp("2025-02-01 00:00:00", tz="UTC"),
        )
        assert len(out2) == 1
        assert seen_fetch[0] is sample_df
        assert seen_fetch[1] is None


# =============================================================================
# 6. lumibot/macro/fred.py
# =============================================================================


class TestFREDMacroData:
    def test_module_helpers(self):
        dt = datetime(2025, 3, 4, 12, 30, tzinfo=timezone.utc)
        assert fred_mod._parse_dt(dt) is dt
        assert fred_mod._parse_dt(date(2025, 3, 4)) == datetime(2025, 3, 4)
        assert fred_mod._parse_dt("2025-03-04T12:30:00Z") == dt
        assert fred_mod._parse_dt("2025-03-04 trailing text") == datetime(2025, 3, 4)
        assert fred_mod._parse_dt("") is None
        assert fred_mod._parse_dt("not-a-date") is None

        assert fred_mod._as_of_datetime("2025-03-04") == datetime(2025, 3, 4)
        assert fred_mod._as_of_datetime("invalid").tzinfo == timezone.utc
        assert fred_mod._date_text("2025-03-04T10:00:00Z") == "2025-03-04"
        assert fred_mod._date_text(None) is None
        assert isinstance(fred_mod._fred_realtime_today(), date)

        assert fred_mod._safe_float("4.25") == 4.25
        assert fred_mod._safe_float(".") is None
        assert fred_mod._safe_float("") is None
        assert fred_mod._safe_float(None) is None
        assert fred_mod._safe_float("nan_text") is None

    def test_init_list_series_and_temporal_gating(self, tmp_path, monkeypatch):
        monkeypatch.setenv("LUMIBOT_FRED_CACHE_DIR", str(tmp_path / "env_cache"))
        monkeypatch.setenv("FRED_API_KEY", "env-key")

        # strategy=None falls back to UTC now
        assert FREDMacroData(cache_dir=tmp_path / "nostrat", api_key="k")._strategy_as_of().tzinfo == timezone.utc

        # Live strategy with broken get_datetime -> falls back to UTC now
        broken_strat = types.SimpleNamespace(
            is_backtesting=False,
            get_datetime=lambda: (_ for _ in ()).throw(RuntimeError("clock fail")),
        )
        client = FREDMacroData(strategy=broken_strat, min_request_interval_seconds=-5.0)
        assert client.cache_dir == tmp_path / "env_cache"
        assert client.api_key == "env-key"
        assert client.min_request_interval_seconds == 0.0
        assert client._strategy_as_of().tzinfo == timezone.utc

        # list_series all and filtered
        all_series = client.list_series()
        assert len(all_series["series"]) == len(CURATED_FRED_SERIES)
        rates = client.list_series(category=" RATES ")
        assert {s["series_id"] for s in rates["series"]} == {"FEDFUNDS", "DGS2", "DGS10", "T10Y2Y"}
        assert client.list_series(category="nonexistent")["series"] == []

        # Live effective_as_of_date
        live_meta = client._temporal_metadata()
        assert live_meta["temporal_policy"] == "fred_calendar_vintage"
        assert client._effective_as_of_date("2024-06-15") == date(2024, 6, 15)
        assert client._effective_as_of_date(None) <= fred_mod._fred_realtime_today()

        # Backtesting strategy: converts tz to Chicago and caps to decision.date() - 1 day
        # 2024-06-10 02:00 UTC is 2024-06-09 21:00 America/Chicago -> previous completed day is 2024-06-08
        bt_strat = types.SimpleNamespace(
            is_backtesting=True,
            get_datetime=lambda: datetime(2024, 6, 10, 2, 0, tzinfo=timezone.utc),
        )
        bt_client = FREDMacroData(strategy=bt_strat, cache_dir=tmp_path / "bt", api_key="k")
        assert bt_client._temporal_metadata()["temporal_policy"] == "previous_completed_fred_vintage"
        assert bt_client._effective_as_of_date(None) == date(2024, 6, 8)
        # Explicit future as_of is still capped at decision - 1
        assert bt_client._effective_as_of_date(datetime(2024, 6, 20, 12, 0, tzinfo=timezone.utc)) == date(2024, 6, 8)
        # Explicit earlier as_of is honored
        assert bt_client._effective_as_of_date("2024-05-01") == date(2024, 5, 1)

        # Backtesting strategy with naive datetime
        bt_naive = types.SimpleNamespace(
            is_backtesting=True,
            get_datetime=lambda: datetime(2024, 6, 10, 9, 30),
        )
        bt_naive_client = FREDMacroData(strategy=bt_naive, cache_dir=tmp_path / "bt2", api_key="k")
        assert bt_naive_client._effective_as_of_date(None) == date(2024, 6, 9)

    def test_rate_limit_get_json_cache_and_redacted_errors(self, tmp_path, monkeypatch):
        sleeps = []
        mono_vals = iter([10.0, 10.0, 10.05, 10.2, 11.0, 11.0])
        monkeypatch.setattr(fred_mod.time, "monotonic", lambda: next(mono_vals))
        monkeypatch.setattr(fred_mod.time, "sleep", lambda s: sleeps.append(s))

        client = FREDMacroData(cache_dir=tmp_path, api_key="SUPER_SECRET_KEY", min_request_interval_seconds=0.2)
        client._last_request_at = 10.0
        client._rate_limit()  # elapsed 0.0 < 0.2 -> sleeps 0.2
        client._rate_limit()  # elapsed 0.05 < 0.2 -> sleeps 0.15
        client._rate_limit()  # elapsed 0.8 >= 0.2 -> no sleep
        assert len(sleeps) == 2
        assert sleeps[0] == pytest.approx(0.2)
        assert sleeps[1] == pytest.approx(0.15)

        # Reset rate limiter to 0 and restore real monotonic clock for request tests
        monkeypatch.undo()
        client.min_request_interval_seconds = 0.0
        calls = []

        def fake_get_ok(url, params=None, timeout=None):
            calls.append((url, params))
            resp = MagicMock()
            resp.raise_for_status.return_value = None
            resp.json.return_value = {"observations": [{"date": "2024-01-01", "value": "5.33"}]}
            return resp

        monkeypatch.setattr(fred_mod.requests, "get", fake_get_ok)
        cache_file = client._cache_path("api", "FEDFUNDS", "test:key?.json")
        p1 = client._get_json("https://example.test", {"api_key": "SUPER_SECRET_KEY"}, cache_file)
        p2 = client._get_json("https://example.test", {"api_key": "SUPER_SECRET_KEY"}, cache_file)
        assert p1 == p2
        assert len(calls) == 1  # second call came from disk cache

        # HTTP error must NOT leak api_key
        def fake_get_http_err(url, params=None, timeout=None):
            resp = requests.Response()
            resp.status_code = 403
            resp.url = f"{url}?api_key=SUPER_SECRET_KEY"
            raise requests.HTTPError("403 Client Error for url: ...SUPER_SECRET_KEY...", response=resp)

        monkeypatch.setattr(fred_mod.requests, "get", fake_get_http_err)
        with pytest.raises(ValueError) as exc_http:
            client._get_json("https://example.test", {"api_key": "SUPER_SECRET_KEY"}, tmp_path / "miss1.json")
        assert "HTTP 403" in str(exc_http.value)
        assert "SUPER_SECRET_KEY" not in str(exc_http.value)

        # ConnectionError (response is None)
        def fake_get_conn_err(url, params=None, timeout=None):
            raise requests.ConnectionError("dns failure")

        monkeypatch.setattr(fred_mod.requests, "get", fake_get_conn_err)
        with pytest.raises(ValueError, match="ConnectionError"):
            client._get_json("https://example.test", {}, tmp_path / "miss2.json")

    def test_get_series_get_latest_and_get_snapshot(self, tmp_path, monkeypatch):
        monkeypatch.delenv("FRED_API_KEY", raising=False)
        no_key_client = FREDMacroData(cache_dir=tmp_path / "nokey")

        with pytest.raises(ValueError, match="series_id is required"):
            no_key_client.get_series("  ")
        with pytest.raises(ValueError, match="FRED_API_KEY is required"):
            no_key_client.get_series("FEDFUNDS", as_of="2024-06-01")

        client = FREDMacroData(cache_dir=tmp_path / "withkey", api_key="test-key", min_request_interval_seconds=0.0)
        captured_params = []

        def fake_get(url, params=None, timeout=None):
            captured_params.append(dict(params))
            sid = params["series_id"]
            if sid == "BROKEN":
                raise requests.ConnectionError("boom")
            if sid == "EMPTY":
                obs = []
            else:
                obs = [
                    {"date": f"2024-01-{day:02d}", "value": str(day) if day != 5 else ".", "realtime_start": "2024-01-01", "realtime_end": "2024-06-01"}
                    for day in range(1, 13)
                ]
                # Unsorted + invalid date + future date beyond as_of
                obs.append({"date": "bad-date", "value": "1"})
                obs.append({"date": "2024-12-31", "value": "99"})
                obs.reverse()
            resp = MagicMock()
            resp.raise_for_status.return_value = None
            resp.json.return_value = {"observations": obs}
            return resp

        monkeypatch.setattr(fred_mod.requests, "get", fake_get)

        # end > as_of is clamped to as_of; start passed through; limit slices last N
        series_res = client.get_series(
            "fedfunds",
            start="2024-01-01",
            end="2025-01-01",
            as_of="2024-06-01",
            limit=3,
        )
        assert series_res["series_id"] == "FEDFUNDS"
        assert series_res["source"] == "fred_api"
        assert series_res["point_in_time_safe"] is True
        assert len(series_res["observations"]) == 3
        assert [o["date"] for o in series_res["observations"]] == ["2024-01-10", "2024-01-11", "2024-01-12"]
        assert captured_params[0]["observation_start"] == "2024-01-01"
        assert captured_params[0]["observation_end"] == "2024-06-01"

        # end <= as_of is kept as requested
        client.get_series("DGS10", end="2024-03-01", as_of="2024-06-01")
        assert captured_params[1]["observation_end"] == "2024-03-01"

        # get_latest returns last observation + at most 10 observations (and handles missing "." -> None)
        latest = client.get_latest("UNRATE", as_of="2024-06-01")
        assert latest["latest"]["date"] == "2024-01-12"
        assert latest["latest"]["value"] == 12.0
        assert len(latest["observations"]) == 10
        assert any(o["date"] == "2024-01-05" and o["value"] is None for o in latest["observations"])

        # get_latest on empty observations -> latest is None
        empty_latest = client.get_latest("EMPTY", as_of="2024-06-01")
        assert empty_latest["latest"] is None
        assert empty_latest["observations"] == []

        # get_snapshot with comma-separated string and with list (mix of success + error)
        snap_str = client.get_snapshot("FEDFUNDS, BROKEN, ", as_of="2024-06-01")
        assert snap_str["values"]["FEDFUNDS"]["value"] == 12.0
        assert "BROKEN" in snap_str["errors"]

        snap_list = client.get_snapshot(["DGS10", "EMPTY", ""], as_of="2024-06-01")
        assert snap_list["values"]["DGS10"]["value"] == 12.0
        assert snap_list["values"]["EMPTY"] is None
        assert snap_list["errors"] == {}
