"""Offline unit tests for venue data sources (Group A):
- ccxt_data.py
- ccxt_backtesting_data.py
- tradier_data.py
- schwab_data.py
- polymarket_data.py
"""

from __future__ import annotations

import datetime as dt
import json
import sys
import types
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import ccxt
import numpy as np
import pandas as pd
import pytest
import pytz

from lumibot.data_sources import ccxt_data as ccxt_mod
from lumibot.data_sources import schwab_data as schwab_mod
from lumibot.data_sources import tradier_data as tradier_mod
from lumibot.data_sources.ccxt_backtesting_data import CcxtBacktestingData
from lumibot.data_sources.ccxt_data import (
    CcxtData,
    _candle_page_sizes,
    configure_ccxt_sandbox_mode,
    slim_ccxt_market_info,
    slim_ccxt_markets,
)
from lumibot.data_sources.polymarket_data import PolymarketData
from lumibot.data_sources.schwab_data import (
    SchwabData,
    _schwab_market_symbol,
    _schwab_option_symbol,
)
from lumibot.data_sources.tradier_data import TradierAPIError, TradierData
from lumibot.entities import Asset, AssetsMapping, Bars, Quote


# ---------------------------------------------------------------------------
# Shared test helpers
# ---------------------------------------------------------------------------

def _direct_read_bars(series, start, end, fetch, **kwargs):
    s = pd.Timestamp(start)
    e = pd.Timestamp(end)
    s = s.tz_localize("UTC") if s.tzinfo is None else s.tz_convert("UTC")
    e = e.tz_localize("UTC") if e.tzinfo is None else e.tz_convert("UTC")
    df = fetch(s, e)
    if df is None:
        return pd.DataFrame()
    return df


def _make_ohlcv_df(n=5, start="2025-01-02 10:00", freq="1min", tz="UTC"):
    idx = pd.date_range(start=start, periods=n, freq=freq, tz=tz)
    return pd.DataFrame(
        {
            "open": [100.0 + i for i in range(n)],
            "high": [101.0 + i for i in range(n)],
            "low": [99.0 + i for i in range(n)],
            "close": [100.5 + i for i in range(n)],
            "volume": [1000.0 + i * 10 for i in range(n)],
        },
        index=idx,
    )


class _DummyResponse:
    def __init__(self, status_code=200, payload=None, text="", headers=None):
        self.status_code = status_code
        self._payload = payload
        self.text = text or (json.dumps(payload) if payload is not None else "")
        self.headers = headers or {}

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


# ===========================================================================
# 1. ccxt_data.py
# ===========================================================================

class _FakeCcxtExchange:
    def __init__(self, config):
        self.config = dict(config)
        self.id = str(config.get("exchange_id", "fakeex"))
        self.enableRateLimit = False
        self.isSandboxModeEnabled = False
        self.sandbox_calls = []
        self.demo_calls = []
        self.urls = {"demo": "https://demo.example"} if self.id in ("binance", "binanceusdm") else {}
        self.has = {"fetchOHLCV": True}
        self.timeframes = {"1m": "1m", "1h": "1h", "1d": "1d"}
        self.features = {"spot": {"fetchOHLCV": {"limit": 500}}}
        self.markets = {
            "BTC/USDT": {
                "symbol": "BTC/USDT",
                "base": "BTC",
                "quote": "USDT",
                "spot": True,
                "type": "spot",
                "info": {"symbol": "BTCUSDT", "bloated_unused": "x" * 20},
            },
            "BTC/USD:USD": {
                "symbol": "BTC/USD:USD",
                "base": "BTC",
                "quote": "USD",
                "settle": "USD",
                "swap": True,
                "type": "swap",
                "linear": False,
                "info": {},
            },
        }
        self.load_markets_count = 0
        self.load_markets_error = None
        self.ticker_data = {"last": 50000.0, "bid": 49990.0, "ask": 50010.0, "baseVolume": 12.5, "timestamp": 1700000000000}
        self.book_data = {"bids": [[49995.0, 2.0]], "asks": [[50005.0, 1.5]], "timestamp": 1700000001000}
        self.trades_data = [{"price": 50000.0, "amount": 0.1}]
        self.ohlcv_data = [[1700000000000, 100.0, 105.0, 99.0, 102.0, 10.0]]

    def set_sandbox_mode(self, flag):
        self.isSandboxModeEnabled = bool(flag)
        self.sandbox_calls.append(bool(flag))

    def enable_demo_trading(self, flag):
        self.demo_calls.append(bool(flag))

    def load_markets(self):
        self.load_markets_count += 1
        if self.load_markets_error:
            raise self.load_markets_error
        return self.markets

    def fetch_ticker(self, symbol):
        return dict(self.ticker_data)

    def fetch_order_book(self, symbol, **kwargs):
        return dict(self.book_data)

    def fetch_trades(self, symbol, **kwargs):
        return list(self.trades_data)

    def fetch_ohlcv(self, symbol, **kwargs):
        return list(self.ohlcv_data)


def test_ccxt_helpers_sandbox_slim_and_page_sizes():
    # configure_ccxt_sandbox_mode: Binance demo path with and without prior sandbox enabled
    api = _FakeCcxtExchange({"exchange_id": "binance"})
    api.isSandboxModeEnabled = True
    configure_ccxt_sandbox_mode(api, True)
    assert api.sandbox_calls == [False]
    assert api.demo_calls == [True]

    api2 = _FakeCcxtExchange({"exchange_id": "binance"})
    configure_ccxt_sandbox_mode(api2, True)
    assert api2.sandbox_calls == []
    assert api2.demo_calls == [True]

    api3 = _FakeCcxtExchange({"exchange_id": "kraken"})
    configure_ccxt_sandbox_mode(api3, False)
    assert api3.sandbox_calls == [False]

    # slim_ccxt_market_info & slim_ccxt_markets
    assert slim_ccxt_market_info("not-a-dict") == "not-a-dict"
    assert slim_ccxt_market_info({"symbol": "A/B", "info": {}}) == {"symbol": "A/B", "info": {}}
    slimmed = slim_ccxt_market_info({"symbol": "A/B", "info": {"symbol": "AB", "junk": 123, "tickSize": "0.01"}})
    assert slimmed["info"] == {"symbol": "AB", "tickSize": "0.01"}
    assert slim_ccxt_markets(None) == {}
    assert slim_ccxt_markets({"A/B": {"symbol": "A/B", "info": {"status": "TRADING", "drop": 1}}})["A/B"]["info"] == {"status": "TRADING"}

    # _candle_page_sizes branches
    # 1) direct features[type].fetchOHLCV.limit
    a1 = SimpleNamespace(features={"spot": {"fetchOHLCV": {"limit": 150}}})
    assert _candle_page_sizes(a1, {"type": "spot"}) == [150, 100, 50, 10]
    # 2) nested subType linear/inverse
    a2 = SimpleNamespace(features={"swap": {"inverse": {"fetchOHLCV": {"limit": 250}}}})
    assert _candle_page_sizes(a2, {"type": "swap", "linear": False}) == [250, 200, 100, 50, 10]
    a3 = SimpleNamespace(features={"swap": {"custom": {"fetchOHLCV": {"limit": 1000}}}})
    assert _candle_page_sizes(a3, {"type": "swap", "subType": "custom"})[0] == 300
    # 3) bad features -> fallback
    a4 = SimpleNamespace(features={"spot": {"fetchOHLCV": {"limit": "bad"}}})
    assert _candle_page_sizes(a4, {"type": "spot"}) == [300, 1000, 500, 200, 100, 50, 10]


def test_ccxt_data_init_markets_options_and_live_reads(monkeypatch):
    monkeypatch.setattr(ccxt, "fakeex", _FakeCcxtExchange, raising=False)
    monkeypatch.setattr(ccxt, "binance", _FakeCcxtExchange, raising=False)
    monkeypatch.setattr("lumibot.tools.ccxt_partner_ids.apply_partner_config", lambda api: None)

    # Unknown exchange raises
    with pytest.raises(Exception, match="Could not find exchange"):
        CcxtData({"exchange_id": "definitely_nonexistent_ex_xyz"})

    # Binance sandbox flips init_config sandbox=False before exchange_class
    ds_bin = CcxtData({"exchange_id": "binance", "sandbox": True})
    assert ds_bin.api.config["sandbox"] is False
    assert ds_bin.api.demo_calls == [True]
    assert ds_bin.api.enableRateLimit is True

    # Format datetime
    assert "2025-01-02" in CcxtData._format_datetime(dt.datetime(2025, 1, 2, 3, 4))

    ds = CcxtData({"exchange_id": "fakeex", "sandbox": False})
    assert ds.supports_native_timestep("hour") is True
    assert ds.supports_native_timestep("minute") is True
    assert ds.supports_native_timestep("5 minutes") is False
    assert ds.supports_native_timestep("second") is False
    assert ds.supports_native_timestep("") is False

    # _ensure_markets_loaded + slimming + double-call short-circuit
    ds._ensure_markets_loaded()
    assert ds.api.load_markets_count == 1
    assert "bloated_unused" not in ds.api.markets["BTC/USDT"]["info"]
    ds._ensure_markets_loaded()
    assert ds.api.load_markets_count == 1

    # load_markets failure
    ds_fail = CcxtData({"exchange_id": "fakeex"})
    ds_fail.api.load_markets_error = RuntimeError("down")
    with pytest.raises(RuntimeError, match="down"):
        ds_fail._ensure_markets_loaded()

    # get_chains not implemented
    with pytest.raises(NotImplementedError):
        ds.get_chains(Asset("BTC", "crypto"))

    # Option market resolution
    exp_date = dt.date(2025, 6, 27)
    exp_ms = int(dt.datetime(2025, 6, 27, 8, 0, tzinfo=dt.timezone.utc).timestamp() * 1000)
    ds.api.markets.update({
        "BTC-27JUN25-50000-C-USDT": {
            "symbol": "BTC-27JUN25-50000-C-USDT",
            "base": "BTC",
            "quote": "USDT",
            "settle": "USDT",
            "option": True,
            "optionType": "call",
            "strike": 50000,
            "expiry": exp_ms,
        },
        "BTC-27JUN25-50000-C-USD": {
            "symbol": "BTC-27JUN25-50000-C-USD",
            "base": "BTC",
            "quote": "USD",
            "settle": "USD",
            "option": True,
            "optionType": "call",
            "strike": 50000,
            "expiry": exp_ms,
        },
        "BTC-WRONG-STRIKE": {
            "symbol": "BTC-WRONG-STRIKE",
            "base": "BTC",
            "option": True,
            "optionType": "call",
            "strike": 60000,
            "expiry": exp_ms,
        },
        "BTC-WRONG-RIGHT": {
            "symbol": "BTC-WRONG-RIGHT",
            "base": "BTC",
            "option": True,
            "optionType": "put",
            "strike": 50000,
            "expiry": exp_ms,
        },
        "BTC-WRONG-EXP": {
            "symbol": "BTC-WRONG-EXP",
            "base": "BTC",
            "option": True,
            "optionType": "call",
            "strike": 50000,
            "expiry": None,
        },
    })
    opt = Asset("BTC", asset_type="option", expiration=exp_date, strike=50000, right="CALL")
    # Ambiguous without quote
    with pytest.raises(ValueError, match="Multiple CCXT option markets"):
        ds.get_market(opt)
    # Narrowed with quote
    m = ds.get_market(opt, quote=Asset("USDT", "crypto"))
    assert m["symbol"] == "BTC-27JUN25-50000-C-USDT"
    # No candidate
    opt_missing = Asset("BTC", asset_type="option", expiration=exp_date, strike=99999, right="CALL")
    with pytest.raises(ValueError, match="No CCXT option market"):
        ds.get_market(opt_missing)
    # Missing required option fields
    bad_opt = SimpleNamespace(asset_type="option", symbol="BTC", right="", expiration=None, strike=None)
    with pytest.raises(ValueError, match="needs expiration"):
        ds.get_market(bad_opt)

    # Live reads (REST and stream + stream fallback)
    btc = Asset("BTC", "crypto")
    usdt = Asset("USDT", "crypto")
    assert ds.get_last_price(btc, quote=usdt) == 50000.0
    assert ds.get_order_book(btc, quote=usdt, limit=5)["bids"] == [[49995.0, 2.0]]
    assert ds.get_trades(btc, quote=usdt, since=100, limit=2) == [{"price": 50000.0, "amount": 0.1}]
    assert ds.get_live_candles(btc, quote=usdt, timeframe="1m", limit=1) == ds.api.ohlcv_data

    q = ds.get_quote(btc, quote=usdt)
    assert isinstance(q, Quote)
    assert q.bid == 49995.0 and q.ask == 50005.0 and q.bid_size == 2.0 and q.timestamp is not None

    # Empty book fallback + None timestamps
    ds.api.book_data = {"bids": [], "asks": [], "timestamp": None}
    ds.api.ticker_data = {"last": 50000.0, "bid": 49900.0, "ask": 50100.0, "baseVolume": 5.0, "timestamp": None}
    q2 = ds.get_quote(btc, quote=usdt)
    assert q2.bid == 49900.0 and q2.ask == 50100.0 and q2.bid_size is None

    # Stream success and fallback on TimeoutError / NetworkError / NotSupported
    ds._stream = SimpleNamespace(snapshot=lambda method, symbol, **kw: {"last": 51234.0})
    assert ds.get_last_price(btc, quote=usdt) == 51234.0
    for err in (TimeoutError("t"), ccxt.NetworkError("n"), ccxt.NotSupported("ns")):
        ds._stream = SimpleNamespace(snapshot=MagicMock(side_effect=err))
        assert ds.get_last_price(btc, quote=usdt) == 50000.0


def test_ccxt_data_bars_and_pagination(monkeypatch):
    monkeypatch.setattr(ccxt, "fakeex", _FakeCcxtExchange, raising=False)
    monkeypatch.setattr("lumibot.tools.ccxt_partner_ids.apply_partner_config", lambda api: None)
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)
    monkeypatch.setattr(ccxt_mod.time, "sleep", lambda s: None)

    ds = CcxtData({"exchange_id": "fakeex", "sandbox": False})
    btc = Asset("BTC", "crypto")
    usdt = Asset("USDT", "crypto")

    # Exchange without fetchOHLCV
    ds.api.has["fetchOHLCV"] = False
    with pytest.raises(NotImplementedError, match="does not provide historical"):
        ds.get_barset_from_api(ds.api, "BTC/USDT", "1m", limit=5)
    ds.api.has["fetchOHLCV"] = True

    # Nonexistent market returns None
    assert ds.get_barset_from_api(ds.api, "NOPE/USDT", "1m", limit=5) is None

    # BadRequest steps down page size, then succeeds across pages
    end_ts = pd.Timestamp("2025-01-05 12:00:00", tz="UTC")
    base_ms = int((end_ts - pd.Timedelta(minutes=15)).timestamp() * 1000)
    calls = {"n": 0}

    def fake_fetch_ohlcv(api, symbol, freq, since=None, limit=None, params=None):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ccxt.BadRequest("too many")
        # Return 1 candle per call so pagination advances and triggers rate limit sleep check
        step_idx = calls["n"] - 2
        ts = since
        if ts > int(end_ts.timestamp() * 1000):
            return []
        return [[ts, 100.0 + step_idx, 101.0 + step_idx, 99.0 + step_idx, 100.5 + step_idx, 5.0]]

    monkeypatch.setattr("lumibot.tools.ccxt_phemex.fetch_ohlcv", fake_fetch_ohlcv)
    df = ds.get_barset_from_api(ds.api, "BTC/USDT", "1m", limit=12, end=dt.datetime(2025, 1, 5, 12, 0))
    assert len(df) == 12
    assert df.index.name == "datetime"

    # Sandbox (non-public series) + default limit & end + tuple asset + timeshift + exchange warning
    ds_sb = CcxtData({"exchange_id": "fakeex", "sandbox": True})
    monkeypatch.setattr(
        "lumibot.tools.ccxt_phemex.fetch_ohlcv",
        lambda api, symbol, freq, since=None, limit=None, params=None: [
            [since + i * 60_000, 10.0, 11.0, 9.0, 10.5, 1.0] for i in range(limit)
        ],
    )
    bars = ds_sb.get_historical_prices(
        btc, 5, timestep="", timeshift=dt.timedelta(minutes=5), quote=usdt, exchange="ignored"
    )
    assert isinstance(bars, Bars) and len(bars.df) == 5

    # Tuple asset via _pull_source_bars + non-native timestep fallback
    res = ds_sb._pull_source_bars([(btc, usdt)], 3, timestep="minute")
    assert len(res[(btc, usdt)]) == 3

    # String asset & float/None response branches in get_historical_prices
    monkeypatch.setattr(ds_sb, "_pull_source_symbol_bars", lambda *a, **k: 123.45)
    assert ds_sb.get_historical_prices("BTC", 3) == 123.45
    monkeypatch.setattr(ds_sb, "_pull_source_symbol_bars", lambda *a, **k: None)
    assert ds_sb.get_historical_prices("BTC", 3) is None

    # BadRequest exhausting all page sizes re-raises
    monkeypatch.setattr(
        "lumibot.tools.ccxt_phemex.fetch_ohlcv",
        MagicMock(side_effect=ccxt.BadRequest("always bad")),
    )
    with pytest.raises(ccxt.BadRequest):
        ds.get_barset_from_api(ds.api, "BTC/USDT", "1m", limit=2, end=end_ts)

    # Empty candles raises ValueError
    monkeypatch.setattr("lumibot.tools.ccxt_phemex.fetch_ohlcv", lambda *a, **k: [])
    with pytest.raises(ValueError, match="returned no 1m bars"):
        ds.get_barset_from_api(ds.api, "BTC/USDT", "1m", limit=2, end=end_ts)

    # Fewer bars than requested raises ValueError
    monkeypatch.setattr(
        "lumibot.tools.ccxt_phemex.fetch_ohlcv",
        lambda api, symbol, freq, since=None, limit=None, params=None: [
            [int(end_ts.timestamp() * 1000) - 60_000, 10.0, 11.0, 9.0, 10.5, 1.0]
        ],
    )
    with pytest.raises(ValueError, match="returned only 1 of 5"):
        ds.get_barset_from_api(ds.api, "BTC/USDT", "1m", limit=5, end=end_ts)


# ===========================================================================
# 2. ccxt_backtesting_data.py
# ===========================================================================

class _FakeCcxtCacheDB:
    def __init__(self, exchange_id, max_download_limit=None):
        self.exchange_id = exchange_id
        self.max_download_limit = max_download_limit
        self.download_calls = []
        self.download_result = None
        self.funding_rows = None
        self.mark_result = (None, False)

    def get_market(self, asset, quote=None):
        return {"symbol": f"{asset.symbol}/USDT:USDT"}

    def get_contract_spec(self, asset, quote=None):
        return {"base": asset.symbol, "quote": "USDT"}

    def get_funding_events(self, asset, start, end):
        return self.funding_rows

    def get_perpetual_mark(self, asset, at):
        return self.mark_result

    def get_funding_coverage(self, asset):
        return {"covered": True}

    def download_ohlcv(self, symbol, timeframe, start_dt, end_dt):
        self.download_calls.append((symbol, timeframe, start_dt, end_dt))
        if callable(self.download_result):
            return self.download_result(symbol, timeframe, start_dt, end_dt)
        return None if self.download_result is None else self.download_result.copy()


def test_ccxt_backtesting_data_full_coverage(monkeypatch):
    monkeypatch.setattr("lumibot.data_sources.ccxt_backtesting_data.CcxtCacheDB", _FakeCcxtCacheDB)

    start = dt.datetime(2025, 1, 1, 0, 0, tzinfo=pytz.UTC)
    end = dt.datetime(2025, 1, 10, 0, 0, tzinfo=pytz.UTC)
    ds = CcxtBacktestingData(start, end, exchange_id="bybit", max_data_download_limit=500, auto_adjust=True)
    assert ds.name == "bybit"
    assert ds.cache_db.max_download_limit == 500
    assert ds.auto_adjust is True

    btc = Asset("BTC", "crypto")
    usdt = Asset("USDT", "crypto")
    perp = Asset("BTC", "crypto_future")

    assert ds.get_market(perp)["symbol"] == "BTC/USDT:USDT"
    assert ds.get_contract_spec(perp)["base"] == "BTC"
    assert ds.get_funding_coverage(perp) == {"covered": True}

    # _history_symbol variations
    assert ds._history_symbol((btc, usdt)) == "BTC/USDT"
    assert ds._history_symbol(btc, "USDT") == "BTC/USDT"
    assert ds._history_symbol(perp, usdt) == "BTC/USDT:USDT"

    # _to_utc_timezone naive & aware
    naive = dt.datetime(2025, 1, 2, 12, 0)
    aware = pytz.timezone("America/New_York").localize(naive)
    assert ds._to_utc_timezone(naive).tzinfo == pytz.utc
    assert ds._to_utc_timezone(aware).tzinfo == pytz.utc

    # Funding events: None, rows filtered, and supplied override
    assert ds.get_funding_events(perp, start, end) is None
    t1 = dt.datetime(2025, 1, 2, 0, 0, tzinfo=pytz.UTC)
    t2 = dt.datetime(2025, 1, 5, 0, 0, tzinfo=pytz.UTC)
    ds.cache_db.funding_rows = [{"timestamp": t1, "rate": 0.0001}, {"timestamp": t2, "rate": 0.0002}]
    filtered = ds.get_funding_events(perp, dt.datetime(2025, 1, 1, tzinfo=pytz.UTC), dt.datetime(2025, 1, 3, tzinfo=pytz.UTC))
    assert len(filtered) == 1 and filtered[0]["rate"] == 0.0001

    monkeypatch.setattr("lumibot.data_sources.DataSourceBacktesting.get_funding_events", lambda self, a, s, e: [{"supplied": True}])
    assert ds.get_funding_events(perp, start, end) == [{"supplied": True}]

    # get_perpetual_mark: cache hit vs fallback to super
    ds.cache_db.mark_result = (Decimal("50000"), True)
    assert ds.get_perpetual_mark(perp, t1) == (Decimal("50000"), True)
    ds.cache_db.mark_result = (None, False)
    monkeypatch.setattr("lumibot.data_sources.DataSourceBacktesting.get_perpetual_mark", lambda self, a, at: (Decimal("49999"), False))
    assert ds.get_perpetual_mark(perp, t1) == (Decimal("49999"), False)

    # Empty download returns None
    ds.cache_db.download_result = pd.DataFrame()
    ds._datetime = dt.datetime(2025, 1, 5, 12, 0, tzinfo=pytz.UTC)
    assert ds.get_historical_prices((btc, usdt), 5, timestep="day", exchange="ignored") is None
    assert ds.get_historical_prices_between_dates((btc, usdt), timestep="day", start_date=start, end_date=end) is None

    # Populate OHLCV with naive UTC index (as CcxtCacheDB returns)
    def make_naive_df(symbol, tf, s, e):
        freq = {"1d": "1D", "1h": "1h", "1m": "1min"}[tf]
        idx = pd.date_range("2025-01-01 00:00", periods=10, freq=freq)
        return pd.DataFrame(
            {"open": [10.0 + i for i in range(10)], "high": [11.0 + i for i in range(10)],
             "low": [9.0 + i for i in range(10)], "close": [10.5 + i for i in range(10)], "volume": [100.0] * 10},
            index=idx,
        )

    ds.cache_db.download_result = make_naive_df
    ds._datetime = dt.datetime(2025, 1, 8, 0, 0, tzinfo=pytz.UTC)

    # Day, hour, minute bars + cache hit + timeshift + length=None
    b_day = ds.get_historical_prices((btc, usdt), 3, timestep="day")
    assert isinstance(b_day, Bars) and len(b_day.df) == 3
    # Second call hits _data_store cache
    prev_calls = len(ds.cache_db.download_calls)
    df_all = ds._pull_source_symbol_bars((btc, usdt), length=None, timestep="day", timeshift=dt.timedelta(days=1))
    assert len(ds.cache_db.download_calls) == prev_calls and len(df_all) > 0

    b_hour = ds.get_historical_prices((btc, usdt), 2, timestep="hour")
    assert isinstance(b_hour, Bars) and len(b_hour.df) == 2

    b_min = ds.get_historical_prices("BTC", 2, timestep="", quote=usdt)
    assert isinstance(b_min, Bars) and len(b_min.df) == 2

    # get_historical_prices_between_dates
    b_between = ds.get_historical_prices_between_dates((btc, usdt), timestep="day", start_date=start, end_date=end)
    assert isinstance(b_between, Bars) and len(b_between.df) == 10

    # get_last_price: normal, np.int64, dict-like df, float, None/empty
    assert ds.get_last_price((btc, usdt), timestep="day") is not None
    assert ds.get_last_price((btc, usdt)) is not None

    monkeypatch.setattr(ds, "get_historical_prices", lambda *a, **k: 42.5)
    assert ds.get_last_price((btc, usdt)) == 42.5
    monkeypatch.setattr(ds, "get_historical_prices", lambda *a, **k: None)
    assert ds.get_last_price((btc, usdt)) is None
    monkeypatch.setattr(ds, "get_historical_prices", lambda *a, **k: SimpleNamespace(df=pd.DataFrame()))
    assert ds.get_last_price((btc, usdt)) is None
    monkeypatch.setattr(
        ds, "get_historical_prices",
        lambda *a, **k: SimpleNamespace(df=pd.DataFrame({"close": [np.int64(77)]})),
    )
    assert ds.get_last_price((btc, usdt)) == Decimal(77)
    class _NoIlocFrame:
        empty = False

        def __getitem__(self, key):
            return [88.5]

    monkeypatch.setattr(
        ds, "get_historical_prices",
        lambda *a, **k: SimpleNamespace(df=_NoIlocFrame()),
    )
    assert ds.get_last_price((btc, usdt)) == 88.5

    # float response pass-through in get_historical_prices
    monkeypatch.undo()
    monkeypatch.setattr(ds, "_pull_source_symbol_bars", lambda *a, **k: 99.0)
    assert ds.get_historical_prices((btc, usdt), 1, timestep="day") == 99.0

    # get_chains and get_strikes
    with pytest.raises(NotImplementedError):
        ds.get_chains(btc)
    with pytest.raises(NotImplementedError):
        ds.get_strikes(btc)


# ===========================================================================
# 3. tradier_data.py
# ===========================================================================

class _FakeTradierMarket:
    def __init__(self):
        self.expirations_calls = []
        self.expirations_df = pd.DataFrame()
        self.option_chains_df = pd.DataFrame()
        self.timesales_df = pd.DataFrame()
        self.historical_df = pd.DataFrame()
        self.last_price_val = 150.0
        self.last_price_err = None
        self.quotes_df = pd.DataFrame()

    def get_option_expirations(self, symbol, include_all_roots=False):
        self.expirations_calls.append((symbol, include_all_roots))
        return self.expirations_df

    def get_option_chains(self, symbol, expiry, greeks=True):
        return self.option_chains_df

    def get_timesales(self, symbol, **kwargs):
        return self.timesales_df

    def get_historical_quotes(self, symbol, **kwargs):
        return self.historical_df

    def get_last_price(self, symbol):
        if self.last_price_err:
            raise self.last_price_err
        return self.last_price_val

    def get_quotes(self, symbols):
        return self.quotes_df


class _FakeTradierSDK:
    def __init__(self, account_number, access_token, paper):
        self.account_number = account_number
        self.access_token = access_token
        self.paper = paper
        self.market = _FakeTradierMarket()


def test_tradier_data_full_coverage(monkeypatch):
    monkeypatch.setattr("lumiwealth_tradier.Tradier", _FakeTradierSDK)
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)

    assert issubclass(TradierAPIError, Exception)

    ds = TradierData("ACC1", "TOK1", paper=True, max_workers=99, delay=5, remove_incomplete_current_bar=True)
    assert ds.max_workers == 50
    assert ds._paper is True

    ds_live = TradierData("ACC2", "TOK2", paper=False, tzinfo=pytz.UTC)
    assert ds_live.tzinfo == pytz.UTC

    # _sanitize_base_and_quote_asset
    aapl = Asset("AAPL", "stock")
    usd = Asset("USD", "forex")
    assert ds._sanitize_base_and_quote_asset((aapl, usd), None) == (aapl, usd)
    assert ds._sanitize_base_and_quote_asset(aapl, usd) == (aapl, usd)
    with pytest.raises(NotImplementedError):
        ds._sanitize_base_and_quote_asset("AAPL", None)

    # get_chains: empty raises LookupError
    with pytest.raises(LookupError):
        ds.get_chains(aapl)

    # get_chains: stock & index weekly root + unsortable strikes branches
    ds.tradier.market.expirations_df = pd.DataFrame({
        "date": [pd.Timestamp("2025-06-20"), pd.Timestamp("2025-06-27"), pd.Timestamp("2025-07-03")],
        "contract_size": [100, 100, 100],
        "strikes": [[200, 190], ["b", "a"], [1, "x"]],
    })
    ch_stock = ds.get_chains(aapl)
    assert ch_stock["Multiplier"] == 100
    assert ch_stock["Chains"]["CALL"]["2025-06-20"] == [190.0, 200.0]
    assert ch_stock["Chains"]["PUT"]["2025-06-27"] == ["a", "b"]
    assert ds.tradier.market.expirations_calls[-1] == ("AAPL", False)

    ch_spx = ds.get_chains(Asset("SPX", "index"))
    assert ds.tradier.market.expirations_calls[-1] == ("SPX", True)
    assert ch_spx["Multiplier"] == 100

    # get_chain_full_info with strike_min & strike_max
    ds.tradier.market.option_chains_df = pd.DataFrame({"strike": [100.0, 150.0, 200.0], "greeks.delta": [0.8, 0.5, 0.2]})
    full = ds.get_chain_full_info(aapl, "2025-06-20", strike_min=120.0, strike_max=180.0)
    assert list(full["strike"]) == [150.0]

    # get_historical_prices: minute (timesales), day (historical_quotes), option, timeshift error, empty, exception
    opt = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150.0, right="CALL")
    now_ny = dt.datetime.now(ds.tzinfo)
    ts_idx = pd.date_range(end=now_ny - dt.timedelta(minutes=2), periods=6, freq="1min")
    ds.tradier.market.timesales_df = pd.DataFrame(
        {"open": [10.0] * 6, "high": [11.0] * 6, "low": [9.0] * 6, "close": [10.5] * 6, "volume": [100] * 6, "time": [0] * 6},
        index=ts_idx,
    )
    bars_min = ds.get_historical_prices(aapl, 3, timestep="minute", timeshift=dt.timedelta(minutes=1), include_after_hours=False)
    assert isinstance(bars_min, Bars) and len(bars_min.df) == 3

    # Daily bars with naive date index & remove_incomplete_current_bar
    d_idx = pd.date_range(end=now_ny.date(), periods=5, freq="1D")
    ds.tradier.market.historical_df = pd.DataFrame(
        {"open": [10.0] * 5, "high": [11.0] * 5, "low": [9.0] * 5, "close": [10.5] * 5, "volume": [100] * 5, "timestamp": [0] * 5},
        index=d_idx,
    )
    bars_day = ds.get_historical_prices(opt, 3, timestep="day")
    assert isinstance(bars_day, Bars) and len(bars_day.df) == 3

    # timeshift TypeError
    with pytest.raises(TypeError, match="timeshift must be a timedelta"):
        ds.get_historical_prices(aapl, 3, timestep="day", timeshift=5)

    # Empty df -> None
    ds.tradier.market.timesales_df = pd.DataFrame()
    assert ds.get_historical_prices(aapl, 3, timestep="minute") is None

    # Exception in read_bars -> None
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", MagicMock(side_effect=RuntimeError("boom")))
    assert ds.get_historical_prices(aapl, 3, timestep="minute") is None

    # get_last_price: stock, option, index, error
    assert ds.get_last_price(aapl) == 150.0
    assert ds.get_last_price(opt) == 150.0
    assert ds.get_last_price(Asset("SPX", "index")) == 150.0
    ds.tradier.market.last_price_err = RuntimeError("fail")
    assert ds.get_last_price(aapl) is None
    ds.tradier.market.last_price_err = None

    # get_quote: empty & populated (stock and option)
    ds.tradier.market.quotes_df = pd.DataFrame()
    q_empty = ds.get_quote(aapl)
    assert isinstance(q_empty, Quote) and q_empty.price is None

    ds.tradier.market.quotes_df = pd.DataFrame([{
        "last": 151.0, "bid": 150.9, "ask": 151.1, "volume": 5000,
        "bidsize": 10, "asksize": 20, "change": 1.0, "change_percentage": 0.66,
    }])
    q_opt = ds.get_quote(opt)
    assert q_opt.price == 151.0 and q_opt.bid == 150.9 and q_opt.ask == 151.1

    # query_greeks: empty match, normal delta, CALL delta==0 BS fallback (date, str, datetime)
    occ = tradier_mod._create_options_symbol("AAPL", opt.expiration, "CALL", 150.0)
    ds.tradier.market.option_chains_df = pd.DataFrame({"symbol": ["OTHER"], "greeks.delta": [0.5]})
    assert ds.query_greeks(opt) == {}

    ds.tradier.market.option_chains_df = pd.DataFrame({"symbol": [occ], "greeks.delta": [0.42], "greeks.mid_iv": [0.25]})
    assert ds.query_greeks(opt)["delta"] == 0.42

    # CALL delta==0 fallback via Black-Scholes
    ds.tradier.market.option_chains_df = pd.DataFrame({"symbol": [occ], "greeks.delta": [0.0], "greeks.mid_iv": [0.30]})
    ds.tradier.market.last_price_val = 140.0
    fake_bs = SimpleNamespace(BS=lambda args, volatility: SimpleNamespace(callDelta=0.0123))
    monkeypatch.setattr(tradier_mod, "_black_scholes", lambda: fake_bs)
    assert ds.query_greeks(opt)["delta"] == pytest.approx(0.0123)

    # Also cover invalid delta string, invalid iv string, and underlying_price exception + str/datetime expiration
    ds.tradier.market.option_chains_df = pd.DataFrame({"symbol": [occ], "greeks.delta": ["bad"], "greeks.mid_iv": ["bad"]})
    assert ds.query_greeks(opt)["delta"] == "bad"

    ds.tradier.market.option_chains_df = pd.DataFrame({"symbol": [occ], "greeks.delta": [0.0], "greeks.ask_iv": [0.30]})
    monkeypatch.setattr(ds, "get_last_price", MagicMock(side_effect=RuntimeError("no price")))
    assert ds.query_greeks(opt)["delta"] == 0.0

    monkeypatch.setattr(ds, "get_last_price", lambda a: 140.0)
    opt_str_exp = SimpleNamespace(symbol="AAPL", expiration="2025-06-20", right="CALL", strike=150.0)
    monkeypatch.setattr(tradier_mod, "_create_options_symbol", lambda *a, **k: occ)
    assert ds.query_greeks(opt_str_exp)["delta"] == pytest.approx(0.0123)
    opt_dt_exp = SimpleNamespace(symbol="AAPL", expiration=dt.datetime(2025, 6, 20, 12, 0), right="CALL", strike=150.0)
    assert ds.query_greeks(opt_dt_exp)["delta"] == pytest.approx(0.0123)


# ===========================================================================
# 4. schwab_data.py
# ===========================================================================

class _FakeSchwabClient:
    class Options:
        class ContractType:
            ALL = "ALL"

        class Strategy:
            SINGLE = "SINGLE"

        class StrikeRange:
            NTM = "NTM"
            ALL = "ALL"

    class PriceHistory:
        class FrequencyType:
            MINUTE = "minute"
            DAILY = "daily"
            WEEKLY = "weekly"
            MONTHLY = "monthly"

        @staticmethod
        def Frequency(n):
            return f"FREQ_{n}"

    def __init__(self):
        self.chain_responses = []
        self.quote_responses = []
        self.history_responses = []
        self.chain_calls = []
        self.quote_calls = []

    def get_option_chain(self, **kwargs):
        self.chain_calls.append(kwargs)
        resp = self.chain_responses.pop(0)
        if isinstance(resp, Exception):
            raise resp
        return resp

    def get_quotes(self, symbols):
        self.quote_calls.append(list(symbols))
        resp = self.quote_responses.pop(0)
        if isinstance(resp, Exception):
            raise resp
        return resp

    def get_price_history(self, **kwargs):
        resp = self.history_responses.pop(0)
        if isinstance(resp, Exception):
            raise resp
        return resp

    def get_price_history_every_day(self, symbol, **kwargs):
        resp = self.history_responses.pop(0)
        if isinstance(resp, Exception):
            raise resp
        return resp


def test_schwab_module_helpers_and_client_creation(monkeypatch, tmp_path):
    assert schwab_mod.LUMIBOT_DEFAULT_PYTZ.zone == "America/New_York"
    with pytest.raises(AttributeError):
        _ = schwab_mod.NONEXISTENT_ATTR_XYZ

    opt = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=2.3, right="CALL")
    assert _schwab_option_symbol(opt) == "AAPL  250620C00002300"
    opt_p = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150.0, right="PUT")
    assert _schwab_option_symbol(opt_p) == "AAPL  250620P00150000"

    assert _schwab_market_symbol(Asset("BTC", "crypto")) is None
    assert _schwab_market_symbol(opt) == "AAPL  250620C00002300"
    assert _schwab_market_symbol(Asset("ES", "future")) == "/ES"
    assert _schwab_market_symbol(Asset("/NQ", "future")) == "/NQ"
    assert _schwab_market_symbol(Asset("AAPL", "stock")) == "AAPL"

    # Missing creds -> None
    for k in ("SCHWAB_API_KEY", "SCHWAB_SECRET", "SCHWAB_ACCOUNT_NUMBER"):
        monkeypatch.delenv(k, raising=False)
    assert SchwabData.create_schwab_client() is None

    # auto_create_client=False -> client=None
    ds_none = SchwabData(auto_create_client=False)
    assert ds_none.client is None
    ds_none.set_client("c")
    assert ds_none.client == "c"

    # auto_create_client=True with env + SCHWAB_TOKEN_PATH
    token_file = tmp_path / "tok" / "schwab_token.json"
    monkeypatch.setenv("SCHWAB_API_KEY", "k")
    monkeypatch.setenv("SCHWAB_SECRET", "s")
    monkeypatch.setenv("SCHWAB_ACCOUNT_NUMBER", "123")
    monkeypatch.setenv("SCHWAB_TOKEN_PATH", str(token_file))
    fake_schwab_auth = types.ModuleType("schwab.auth")
    fake_schwab_auth.easy_client = lambda k, s, cb, p: SimpleNamespace(k=k, path=p)
    monkeypatch.setitem(sys.modules, "schwab.auth", fake_schwab_auth)
    ds_created = SchwabData()
    assert ds_created.client.k == "k" and ds_created.client.path == str(token_file)

    # Default token path (cwd) & error path
    monkeypatch.delenv("SCHWAB_TOKEN_PATH", raising=False)
    fake_schwab_auth.easy_client = MagicMock(side_effect=RuntimeError("auth fail"))
    assert SchwabData.create_schwab_client("k", "s", "1") is None


def test_schwab_chains_and_full_info(monkeypatch):
    client = _FakeSchwabClient()
    ds = SchwabData(client=client)
    ds._request_pacer().acquire = lambda kind="data": None
    aapl = Asset("AAPL", "stock")

    # Test _get_chains_uncached with client=None
    ds_empty = SchwabData(auto_create_client=False)
    assert ds_empty.get_chains(aapl) == {}

    # Cache enabled: first call fetches, second hits cache and drops expired/ended after 4pm NY
    monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "900")
    ds._new_york_clock = lambda: dt.datetime(2025, 6, 20, 16, 5, tzinfo=schwab_mod._default_pytz())
    client.chain_responses.append(_DummyResponse(200, {
        "status": "SUCCESS",
        "callExpDateMap": {
            "2025-06-19:0": {"140.0": [{}]},
            "2025-06-20:0": {"150.0": [{}]},
            "2025-06-27:7": {"155.0": [{}], "150.0": [{}]},
        },
        "putExpDateMap": {
            "2025-06-27:7": {"150.0": [{}]},
            "bad_strikes": "not-a-dict",
        },
    }))
    c1 = ds.get_chains(aapl)
    assert c1["Chains"]["CALL"]["2025-06-27"] == [150.0, 155.0]
    # Mutating returned copy must not affect cached copy
    c1["Chains"]["CALL"]["2025-06-27"].append(999.0)
    c2 = ds.get_chains(aapl)
    assert len(client.chain_calls) == 1
    assert "2025-06-19" not in c2["Chains"]["CALL"]
    assert "2025-06-20" not in c2["Chains"]["CALL"]
    assert c2["Chains"]["CALL"]["2025-06-27"] == [150.0, 155.0]

    # _chain_copy edge cases: plain dict, custom subclass raising, drop_ended error
    assert ds._chain_copy({"Chains": {"CALL": "not-dict"}}, drop_ended=True) == {"Chains": {"CALL": "not-dict"}}
    ds._new_york_clock = MagicMock(side_effect=RuntimeError("clock fail"))
    assert ds._chain_copy({"Chains": {"CALL": {"2025-06-27": [100.0]}}}, drop_ended=True)["Chains"]["CALL"]["2025-06-27"] == [100.0]

    class _BadSub(dict):
        def __init__(self, *a, **k):
            if a and isinstance(a[0], dict):
                raise RuntimeError("no")
            super().__init__(*a, **k)

    sub = _BadSub()
    sub["k"] = 1
    assert isinstance(ds._chain_copy(sub, drop_ended=False), dict)

    # Disable cache -> hits _get_chains_uncached directly: retry NTM -> ALL
    monkeypatch.setenv("LUMIBOT_CHAINS_CACHE_SECONDS", "0")
    client.chain_responses.extend([
        _DummyResponse(200, {"status": "SUCCESS", "callExpDateMap": {}, "putExpDateMap": {}}),
        {"status": "SUCCESS", "callExpDateMap": {"2025-07-03:10": {"160.0": [{}]}}, "putExpDateMap": "bad",
         "underlying": {"multiplier": 100, "exchange": "NASDAQ"}},
    ])
    c3 = ds.get_chains(aapl)
    assert c3["Chains"]["CALL"]["2025-07-03"] == [160.0]

    # Retry with ALL returns None / empty
    client.chain_responses.extend([
        _DummyResponse(200, {"status": "SUCCESS", "callExpDateMap": {}, "putExpDateMap": {}}),
        _DummyResponse(500, {}),
    ])
    assert ds.get_chains(aapl) == {}
    client.chain_responses.extend([
        _DummyResponse(200, {"status": "SUCCESS", "callExpDateMap": {}, "putExpDateMap": {}}),
        _DummyResponse(200, {"status": "SUCCESS", "callExpDateMap": {}, "putExpDateMap": {}}),
    ])
    assert ds.get_chains(aapl) == {}

    # Alternate StrikeRange attribute names & errors
    for attr_name in ("NEAR_THE_MONEY", "ATM", "AT_THE_MONEY", "SNK", "STRIKES_NEAR_MARKET", "ALL"):
        sr = type("SR", (), {attr_name: attr_name, "ALL": "ALL"})
        client.Options = type("Opt", (), {
            "ContractType": _FakeSchwabClient.Options.ContractType,
            "Strategy": _FakeSchwabClient.Options.Strategy,
            "StrikeRange": sr,
        })
        client.chain_responses.append(_DummyResponse(500, {}))
        assert ds.get_chains(aapl) == {}

    # Missing StrikeRange attribute triggers warning and still runs
    client.Options = type("Opt", (), {
        "ContractType": _FakeSchwabClient.Options.ContractType,
        "Strategy": _FakeSchwabClient.Options.Strategy,
    })
    client.chain_responses.append(None)
    assert ds.get_chains(aapl) == {}
    client.chain_responses.append(_DummyResponse(200, {"status": "FAILED", "error": "bad"}))
    assert ds.get_chains(aapl) == {}
    client.chain_responses.append(RuntimeError("network"))
    assert ds.get_chains(aapl) == {}

    # Restore Options
    client.Options = _FakeSchwabClient.Options

    # get_chain_full_info
    with pytest.raises(TypeError):
        ds.get_chain_full_info(aapl, 12345)
    with pytest.raises(ConnectionError):
        ds_empty.get_chain_full_info(aapl, "2025-06-20")
    with pytest.raises(ValueError, match="strike_min"):
        ds.get_chain_full_info(aapl, dt.datetime(2025, 6, 20), strike_min=200, strike_max=100)

    client.chain_responses.append(_DummyResponse(500, {}))
    with pytest.raises(ConnectionError):
        ds.get_chain_full_info(aapl, "2025-06-20")

    client.chain_responses.append(_DummyResponse(200, ["not-a-dict"]))
    with pytest.raises(ValueError, match="Invalid Schwab full option chain"):
        ds.get_chain_full_info(aapl, "2025-06-20")

    client.chain_responses.append(_DummyResponse(200, {"status": "ERROR", "error": "nope"}))
    with pytest.raises(ConnectionError, match="reported failure"):
        ds.get_chain_full_info(aapl, "2025-06-20")

    for bad_payload in (
        {"status": "SUCCESS", "callExpDateMap": "bad"},
        {"status": "SUCCESS", "callExpDateMap": {"2025-06-20:5": "bad"}},
        {"status": "SUCCESS", "callExpDateMap": {"2025-06-20:5": {"150.0": "bad"}}},
        {"status": "SUCCESS", "callExpDateMap": {"2025-06-20:5": {"150.0": ["bad"]}}},
    ):
        client.chain_responses.append(_DummyResponse(200, bad_payload))
        with pytest.raises(ValueError):
            ds.get_chain_full_info(aapl, dt.date(2025, 6, 20))

    client.chain_responses.append(_DummyResponse(200, {
        "status": "SUCCESS",
        "isDelayed": False,
        "callExpDateMap": {
            "2025-06-27:10": {"150.0": [{"symbol": "SKIP", "strikePrice": 150.0}]},
            "2025-06-20:3": {
                "100.0": [{"symbol": "LOW", "strikePrice": 100.0}],
                "200.0": [{"symbol": "HIGH", "strikePrice": 200.0}],
                "150.0": [
                    {"symbol": "", "strikePrice": 150.0},
                    {
                        "symbol": "AAPL  250620C00150000", "strikePrice": 150.0,
                        "last": 5.0, "bid": 4.9, "ask": 5.1, "delta": 0.5, "gamma": -999,
                        "quoteTimeInLong": 1700000000000, "tradeTimeInLong": 1700000001000,
                    },
                ],
            },
        },
        "putExpDateMap": {},
    }))
    df_full = ds.get_chain_full_info(aapl, "2025-06-20", strike_min=120.0, strike_max=180.0)
    assert len(df_full) == 1
    assert df_full.iloc[0]["greeks.delta"] == 0.5
    assert pd.isna(df_full.iloc[0]["greeks.gamma"])

    client.chain_responses.append(_DummyResponse(200, {"status": "SUCCESS", "callExpDateMap": {}, "putExpDateMap": {}}))
    assert ds.get_chain_full_info(aapl, "2025-06-20").empty


def test_schwab_history_quotes_cache_prefetch_and_rate_limit(monkeypatch):

    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)
    client = _FakeSchwabClient()
    ds = SchwabData(client=client)
    ds._request_pacer().acquire = lambda kind="data": None
    aapl = Asset("AAPL", "stock")

    # convert_timestep_str_to_timedelta
    assert ds.convert_timestep_str_to_timedelta("5minute") == (dt.timedelta(minutes=5), "minute")
    assert ds.convert_timestep_str_to_timedelta("2hour") == (dt.timedelta(hours=2), "hour")
    assert ds.convert_timestep_str_to_timedelta("1day") == (dt.timedelta(days=1), "day")
    assert ds.convert_timestep_str_to_timedelta("1week") == (dt.timedelta(weeks=1), "week")
    assert ds.convert_timestep_str_to_timedelta("2month") == (dt.timedelta(days=60), "month")
    monkeypatch.setattr(schwab_mod, "_parse_timestep_qty_and_unit", lambda s: (3, "decade"))
    assert ds.convert_timestep_str_to_timedelta("3decade") == (dt.timedelta(days=3), "day")
    monkeypatch.undo()
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)

    # get_historical_prices rejections
    assert SchwabData(auto_create_client=False).get_historical_prices(aapl, 5) is None
    assert ds.get_historical_prices(Asset("ES", "future"), 5) is None
    assert ds.get_historical_prices(Asset("BTC", "crypto"), 5) is None
    assert ds.get_historical_prices(Asset("", "stock"), 5) is None
    assert ds.get_historical_prices(aapl, 5, timestep="second") is None

    # Candles for day, minute (standard & non-standard), hour, week, month
    candles = [
        {"datetime": 1700000000000, "open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "volume": 100},
        {"datetime": 1700000060000, "open": 10.5, "high": 11.5, "low": 10.0, "close": 11.0, "volume": 120},
    ]
    for ts_arg in ("day", "minute", "7minute", "hour", "week", "month"):
        client.history_responses.append(_DummyResponse(200, {"candles": candles}))
        bars = ds.get_historical_prices(aapl, 2, timestep=ts_arg, timeshift=dt.timedelta(minutes=1) if ts_arg != "day" else None)
        assert isinstance(bars, Bars) and len(bars.df) == 2

    # Trading days exception fallback + unknown timestep fallback + Frequency enum raising
    monkeypatch.setattr(schwab_mod, "_get_trading_days", MagicMock(side_effect=RuntimeError("cal err")))
    client.history_responses.append(_DummyResponse(200, {"candles": candles}))
    assert ds.get_historical_prices(aapl, 2, timestep="day") is not None

    monkeypatch.setattr(schwab_mod, "_parse_timestep_qty_and_unit", lambda s: (1, "decade"))
    orig_freq = client.PriceHistory.Frequency
    client.PriceHistory.Frequency = MagicMock(side_effect=ValueError("no enum"))
    client.history_responses.append(_DummyResponse(200, {"candles": candles}))
    assert ds.get_historical_prices(aapl, 2, timestep="1decade") is not None
    client.PriceHistory.Frequency = orig_freq
    monkeypatch.undo()
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)

    # Dict response (no status_code), missing cols, empty candles, HTTP error, missing candles key
    client.history_responses.append({"candles": [{"datetime": 1700000000000, "close": 10.0}]})
    assert ds.get_historical_prices(aapl, 1, timestep="minute") is not None
    client.history_responses.append(_DummyResponse(200, {"candles": []}))
    assert ds.get_historical_prices(aapl, 1, timestep="minute") is None
    client.history_responses.append(_DummyResponse(500, {}, text="err"))
    assert ds.get_historical_prices(aapl, 1, timestep="minute") is None
    client.history_responses.append(_DummyResponse(200, {"no_candles": True}))
    assert ds.get_historical_prices(aapl, 1, timestep="minute") is None

    # Dividends
    assert isinstance(ds.get_yesterday_dividends([aapl]), AssetsMapping)

    # Helpers: finite float/size, epoch ms, greeks, env seconds
    assert SchwabData._finite_float_or_none(None) is None
    assert SchwabData._finite_float_or_none(True) is None
    assert SchwabData._finite_float_or_none("bad") is None
    assert SchwabData._finite_float_or_none(float("inf")) is None
    assert SchwabData._finite_float_or_none("12.5") == 12.5
    assert SchwabData._finite_size_or_none(None) is None
    assert SchwabData._finite_size_or_none(False) is None
    assert SchwabData._finite_size_or_none(10) == 10
    assert SchwabData._finite_size_or_none("bad") is None
    assert SchwabData._finite_size_or_none(float("nan")) is None
    assert SchwabData._finite_size_or_none(10.0) == 10.0
    assert ds.convert_epoch_ms_to_datetime(0) is None
    assert ds.convert_epoch_ms_to_datetime("bad") is None
    assert ds.convert_epoch_ms_to_datetime(1700000000000).tzinfo == dt.timezone.utc
    assert SchwabData._extract_quote_greeks({"delta": 0.5, "gamma": -999, "volatility": 25.0}) == {"delta": 0.5, "implied_volatility": 25.0}
    assert SchwabData._extract_quote_greeks({"delta": -999, "volatility": -1.0}) is None
    monkeypatch.setenv("TEST_ENV_SEC", "bad")
    assert SchwabData._env_seconds("TEST_ENV_SEC", 5.0) == 5.0
    monkeypatch.setenv("TEST_ENV_SEC", "-2")
    assert SchwabData._env_seconds("TEST_ENV_SEC", 5.0) == 0.0

    # Quotes, quote cache, stats logging, prefetch, rate limit 429
    clock = {"t": 100.0}
    ds._cache_clock = lambda: clock["t"]
    ds._schwab_now = lambda: clock["t"]
    monkeypatch.setenv("LUMIBOT_QUOTE_MAX_AGE", "2.0")

    client.quote_responses.append(_DummyResponse(200, {
        "AAPL": {
            "symbol": "AAPL",
            "quote": {
                "lastPrice": 180.0, "bidPrice": 179.9, "askPrice": 180.1,
                "totalVolume": 1000, "bidSize": 5, "askSize": 6,
                "netChange": 1.0, "netPercentChangeInDouble": 0.55,
                "quoteTime": 1700000000000, "delta": 0.5,
            },
        },
        "EMPTY": {},
    }))
    msft = Asset("MSFT", "stock")
    empty_a = Asset("EMPTY", "stock")
    qmap = ds.get_quotes([aapl, msft, empty_a])
    assert qmap[aapl].price == 180.0 and qmap[aapl].raw_data["greeks"]["delta"] == 0.5
    assert qmap[msft] is None and qmap[empty_a] is None

    # Second call within max_age serves AAPL from cache, fetches only MSFT
    clock["t"] = 100.5
    client.quote_responses.append(_DummyResponse(200, {"MSFT": {"symbol": "MSFT", "quote": {"lastPrice": 400.0}}}))
    qmap2 = ds.get_quotes([aapl, msft])
    assert qmap2[aapl].cache_age_seconds == pytest.approx(0.5)
    assert qmap2[msft].price == 400.0

    # Trigger 60s stats log
    clock["t"] = 170.0
    ds._note_quote_stats([0.1], 1)

    # prefetch_quotes (multi-worker & failure drops batch)
    monkeypatch.setenv("LUMIBOT_QUOTE_PREFETCH_BATCH", "1")
    monkeypatch.setenv("LUMIBOT_QUOTE_PREFETCH_WORKERS", "2")
    client.quote_responses.extend([
        _DummyResponse(200, {"AAPL": {"symbol": "AAPL", "quote": {"lastPrice": 181.0}}}),
        _DummyResponse(500, {}),
    ])
    assert ds.prefetch_quotes() >= 1

    # Single-worker prefetch & stale wanted eviction & disabled prefetch
    monkeypatch.setenv("LUMIBOT_QUOTE_PREFETCH_WORKERS", "1")
    clock["t"] = 600.0  # > 300s evicts stale wanted entries -> returns 0
    assert ds.prefetch_quotes() == 0
    assert SchwabData(auto_create_client=False).prefetch_quotes() == 0

    # get_last_price & get_last_prices & get_quote (valid, None, exception)
    assert SchwabData(auto_create_client=False).get_last_price(aapl) is None
    clock["t"] = 610.0
    client.quote_responses.append(_DummyResponse(200, {"AAPL": {"symbol": "AAPL", "quote": {"lastPrice": 182.5}}}))
    assert ds.get_last_price(aapl) == 182.5
    clock["t"] = 620.0
    client.quote_responses.append(_DummyResponse(200, {"AAPL": {"symbol": "AAPL", "quote": {"lastPrice": None}}}))
    assert ds.get_last_price(aapl) is None
    monkeypatch.setattr(ds, "get_quote", MagicMock(side_effect=RuntimeError("boom")))
    assert ds.get_last_price(aapl) is None
    monkeypatch.undo()
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)
    monkeypatch.setenv("LUMIBOT_QUOTE_MAX_AGE", "2.0")

    lp_empty = ds.get_last_prices([])
    assert dict(lp_empty) == {}
    lp_crypto = ds.get_last_prices([Asset("BTC", "crypto")])
    assert lp_crypto[Asset("BTC", "crypto")] is None

    clock["t"] = 205.0
    client.quote_responses.append(_DummyResponse(200, {"AAPL": {"symbol": "AAPL", "quote": {"lastPrice": 183.0}}}))
    lp = ds.get_last_prices([aapl, Asset("BTC", "crypto")])
    assert lp[aapl] == 183.0 and lp[Asset("BTC", "crypto")] is None

    # 429 triggers RateLimitedError and get_last_prices / get_quote return None safely
    clock["t"] = 210.0
    client.quote_responses.append(_DummyResponse(429, {}, headers={"Retry-After": "10"}))
    assert ds.get_quote(aapl) is None
    assert ds.get_last_prices([aapl])[aapl] is None

    # Advance past cooldown and test _fetch_quotes_uncached error branches
    clock["t"] = 300.0
    assert ds.get_quotes([]) == {}
    assert ds._fetch_quotes_uncached([]) == {}
    with pytest.raises(ValueError, match="does not support"):
        ds.get_quotes([Asset("BTC", "crypto")])
    with pytest.raises(ConnectionError):
        SchwabData(auto_create_client=False)._fetch_quotes_uncached([aapl])

    for bad_resp, exc_cls in (
        (_DummyResponse(500, {}), ConnectionError),
        (_DummyResponse(200, ["list"]), ValueError),
        (_DummyResponse(200, {"aapl": {}, "AAPL": {}}), ValueError),
        (_DummyResponse(200, {"AAPL": "bad"}), ValueError),
        (_DummyResponse(200, {"AAPL": {"symbol": "WRONG", "quote": {}}}), ValueError),
        (_DummyResponse(200, {"AAPL": {"symbol": "AAPL", "quote": "bad"}}), ValueError),
    ):
        client.quote_responses.append(bad_resp)
        with pytest.raises(exc_cls):
            ds._fetch_quotes_uncached([aapl])

    # Uncached path when LUMIBOT_QUOTE_MAX_AGE=0
    monkeypatch.setenv("LUMIBOT_QUOTE_MAX_AGE", "0")
    client.quote_responses.append(_DummyResponse(200, {"AAPL": {"symbol": "AAPL", "quote": {"lastPrice": 185.0}}}))
    assert ds.get_quotes([aapl])[aapl].price == 185.0


# ===========================================================================
# 5. polymarket_data.py
# ===========================================================================

class _FakeHttpClient:
    def __init__(self, routes):
        self.routes = routes
        self.calls = []
        self.closed = False

    def get(self, url, params=None):
        self.calls.append((url, params))
        handler = self.routes[url]
        val = handler(params) if callable(handler) else handler
        if isinstance(val, Exception):
            raise val
        return val

    def close(self):
        self.closed = True


def test_polymarket_data_full_coverage():
    token_yes = "1001"
    token_no = "1002"
    cond_id = "0x1234567890abcdef"
    market_raw = {
        "id": "m1",
        "slug": "btc-100k",
        "conditionId": cond_id,
        "question": "Will BTC hit 100k?",
        "description": "Resolves YES if >= 100k",
        "resolutionSource": "CoinGecko",
        "endDateIso": "2025-12-31T00:00:00Z",
        "outcomes": '["Yes", "No"]',
        "clobTokenIds": json.dumps([token_yes, token_no]),
        "orderPriceMinTickSize": "0.01",
        "orderMinSize": "5",
        "closed": False,
        "active": True,
    }

    routes = {
        "https://clob.polymarket.com/prices-history": lambda p: {
            "history": [
                {"t": 1700000000, "p": "0.55", "v": 10},
                {"t": 1700000060, "p": "0.60", "volume": 20},
                {"t": None, "p": "0.50"},
            ]
        },
        "https://clob.polymarket.com/last-trade-price": {"price": "0.61"},
        "https://clob.polymarket.com/book": {
            "bids": [{"price": "0.59", "size": "100"}, ["0.58", "50"], ["bad"]],
            "asks": [{"price": "0.61", "size": "80"}, {"price": "0.62", "size": "120"}],
        },
        "https://clob.polymarket.com/spread": {"spread": "0.02"},
        "https://clob.polymarket.com/midpoint": {"mid": "0.60"},
        "https://clob.polymarket.com/tick-size": {"tick_size": "0.01"},
        "https://gamma-api.polymarket.com/public-search": {
            "markets": [market_raw],
            "events": [{"slug": "ev-1", "title": "Crypto", "markets": [dict(market_raw, id="m2")]}],
        },
        "https://gamma-api.polymarket.com/markets": lambda p: [market_raw],
        "https://gamma-api.polymarket.com/events/slug/ev-1": {"id": "e1", "slug": "ev-1"},
        "https://gamma-api.polymarket.com/events/e1": {"id": "e1"},
        "https://gamma-api.polymarket.com/markets/m1": market_raw,
        "https://gamma-api.polymarket.com/markets/slug/btc-100k": market_raw,
        f"https://gamma-api.polymarket.com/markets/token/{token_yes}": market_raw,
        "https://data-api.polymarket.com/trades": {"trades": [{"price": "0.6", "size": "10"}]},
        "https://data-api.polymarket.com/oi": [{"value": "12345.5"}],
        "https://data-api.polymarket.com/holders": {"holders": [{"address": "0xabc"}]},
    }
    http = _FakeHttpClient(routes)
    ds = PolymarketData(client=http)
    assert ds.get_chains(Asset(token_yes, Asset.AssetType.PREDICTION_CONTRACT)) == {}

    # resolve_market & resolve_contract
    m_url = ds.resolve_market(url="https://polymarket.com/event/btc-100k/")
    assert m_url["outcomes"] == ["Yes", "No"]
    assert ds.resolve_market(market_id="m1")["id"] == "m1"
    assert ds.resolve_market(condition_id=cond_id)["conditionId"] == cond_id
    with pytest.raises(ValueError):
        ds.resolve_market()

    yes_asset = ds.resolve_contract(m_url, outcome="yes")
    assert yes_asset.symbol == token_yes and yes_asset.polymarket_outcome == "yes"
    tok_asset = ds.resolve_contract(m_url, token_id=token_no)
    assert tok_asset.symbol == token_no
    with pytest.raises(ValueError):
        ds.resolve_contract(m_url)
    with pytest.raises(ValueError):
        ds.resolve_contract(m_url, outcome="maybe")
    with pytest.raises(ValueError):
        ds.resolve_contract({"outcomes": ["Yes", "No"], "clobTokenIds": [token_yes]}, outcome="No")

    # Wrong asset type rejected
    with pytest.raises(ValueError, match="prediction_contract"):
        ds.get_last_price(Asset("AAPL", "stock"))

    # Historical prices: 1m with timeshift, 1h with start/end, empty, unsupported timestep
    b1 = ds.get_historical_prices(yes_asset, length=1, timestep="minute", timeshift=dt.timedelta(minutes=5))
    assert isinstance(b1, Bars) and len(b1.df) == 1
    b2 = ds.get_historical_prices(
        yes_asset, length=5, timestep="1h",
        start=dt.datetime(2025, 1, 1, 0, 0),
        end=dt.datetime(2025, 1, 2, 0, 0, tzinfo=dt.timezone.utc),
    )
    assert len(b2.df) == 2
    with pytest.raises(ValueError, match="Unsupported Polymarket"):
        ds.get_historical_prices(yes_asset, length=5, timestep="5m")

    routes["https://clob.polymarket.com/prices-history"] = []
    b_empty = ds.get_historical_prices(yes_asset, length=5, timestep="day")
    assert b_empty.df.empty

    # Quotes, last price (API, cache fallback, quote fallback), spread, midpoint
    q = ds.get_quote(yes_asset)
    assert q.bid == 0.59 and q.ask == 0.61 and q.price == pytest.approx(0.60)
    assert ds.get_last_price(yes_asset) == 0.61

    routes["https://clob.polymarket.com/last-trade-price"] = RuntimeError("clob err")
    assert ds.get_last_price(yes_asset) == pytest.approx(0.60)  # cached quote price
    ds._quote_cache.clear()
    assert ds.get_last_price(yes_asset) == pytest.approx(0.60)  # fallback to get_quote

    # Empty book uses cached price
    routes["https://clob.polymarket.com/book"] = {"bids": [], "asks": []}
    q_cached = ds.get_quote(yes_asset)
    assert q_cached.price == pytest.approx(0.60) and q_cached.bid is None
    routes["https://clob.polymarket.com/book"] = ["not-a-dict"]
    with pytest.raises(ValueError, match="not an object"):
        ds.get_order_book(yes_asset)
    routes["https://clob.polymarket.com/book"] = {
        "bids": [{"price": "0.59", "size": "100"}, {"price": "0.50", "size": "50"}],
        "asks": [{"price": "0.61", "size": "80"}, {"price": "0.65", "size": "20"}],
    }

    assert ds.get_spread(yes_asset) == 0.02
    assert ds.get_midpoint(yes_asset) == 0.60
    routes["https://clob.polymarket.com/spread"] = RuntimeError("e")
    routes["https://clob.polymarket.com/midpoint"] = RuntimeError("e")
    assert ds.get_spread(yes_asset) == pytest.approx(0.02)
    assert ds.get_midpoint(yes_asset) == pytest.approx(0.60)

    # search_markets, get_event, metadata, rules, close, source, min_order_size
    assert len(ds.search_markets(query="btc", limit=5)) == 2
    assert len(ds.search_markets(limit=5, active=True)) == 1
    assert ds.get_event(slug="ev-1")["id"] == "e1"
    assert ds.get_event(event_slug="ev-1")["id"] == "e1"
    assert ds.get_event(event_id="e1")["id"] == "e1"
    assert ds.get_event(id="e1")["id"] == "e1"
    with pytest.raises(ValueError):
        ds.get_event()

    assert ds.get_market_metadata(market_raw)["id"] == "m1"
    assert ds.get_market_metadata(yes_asset)["id"] == "m1"
    bare_asset = Asset(token_yes, Asset.AssetType.PREDICTION_CONTRACT)
    assert ds.get_market_metadata(bare_asset)["id"] == "m1"
    assert ds.get_market_metadata("btc-100k")["id"] == "m1"
    assert ds.get_market_close(yes_asset).year == 2025
    assert ds.get_resolution_source(yes_asset) == "CoinGecko"
    assert ds.get_min_order_size(yes_asset) == Decimal("5")

    # Resolution status & settlement price
    assert ds.get_settlement_price(yes_asset) is None  # open
    resolved_mkt = dict(market_raw, closed=True, umaResolutionStatus="resolved", tokens=[{"winner": True, "outcome": "Yes"}])
    assert ds.get_resolution_status(resolved_mkt)["winner"] == "Yes"
    assert ds.get_settlement_price(yes_asset, market=resolved_mkt) == 1.0
    no_asset = ds.resolve_contract(resolved_mkt, outcome="No")
    assert ds.get_settlement_price(no_asset, market=resolved_mkt) == 0.0
    # Without polymarket_outcome -> resolve via clobTokenIds index
    assert ds.get_settlement_price(bare_asset, market=resolved_mkt) == 1.0
    assert ds.get_settlement_price(Asset("9999", Asset.AssetType.PREDICTION_CONTRACT), market=resolved_mkt) is None
    # Winner via outcomeIndex and missing winner
    idx_mkt = dict(market_raw, closed=True, tokens=[{"isWinner": "true", "outcomeIndex": 1}])
    assert ds.get_resolution_status(idx_mkt)["winner"] == "No"
    no_winner_mkt = dict(market_raw, closed=True, tokens=["bad", {"winner": True, "outcomeIndex": "bad"}])
    assert ds.get_settlement_price(bare_asset, market=no_winner_mkt) is None

    # Data API: trades, OI, holders
    assert len(ds.get_recent_trades(yes_asset)) == 1
    assert ds.get_open_interest(yes_asset) == 12345.5
    assert ds.get_open_interest() == [{"value": "12345.5"}]
    routes["https://data-api.polymarket.com/oi"] = []
    assert ds.get_open_interest(yes_asset) is None
    assert len(ds.get_holders(yes_asset)) == 1
    assert len(ds.get_holders(bare_asset)) == 1
    assert len(ds.get_holders(cond_id)) == 1

    # tick_size cache + error
    assert ds.get_tick_size(yes_asset) == Decimal("0.01")
    assert ds.get_tick_size(yes_asset) == Decimal("0.01")  # cached
    routes["https://clob.polymarket.com/tick-size"] = RuntimeError("fail")
    assert ds.get_tick_size(token_no) is None

    # calculate_market_price: buy & sell, full & partial & empty
    est_buy = ds.calculate_market_price(yes_asset, "buy", "50")
    assert est_buy["fully_satisfied"] is True and est_buy["avg_price_estimate"] > 0.61
    est_buy_zero = ds.calculate_market_price(yes_asset, "buy", "0")
    assert est_buy_zero["filled_shares_estimate"] == 0.0
    est_sell = ds.calculate_market_price(yes_asset, "sell", "120")
    assert est_sell["fully_satisfied"] is True and est_sell["filled_shares_estimate"] == 120.0

    # apply_market_event: list, price_changes, best_bid_ask, tick_size_change, missing token
    ds.apply_market_event([
        {"event_type": "best_bid_ask", "asset_id": token_yes, "best_bid": "0.55", "best_ask": "0.65", "price": "0.60"},
        {"price_changes": [{"asset_id": token_yes, "price": "0.62"}], "market": cond_id, "timestamp": 1700000000},
        {"event_type": "tick_size_change", "asset_id": token_no, "tick_size": "0.001"},
        {"event_type": "book"},
    ])
    assert ds._quote_cache[token_yes].price == 0.62
    assert ds._tick_size_cache[token_no] == Decimal("0.001")

    # Misc static/class helpers
    assert PolymarketData._normalize_market({"outcomes": "{bad json"})["outcomes"] == "{bad json"
    assert PolymarketData._listify(None) == []
    assert PolymarketData._listify((1, 2)) == [1, 2]
    assert PolymarketData._listify({"k": 1}) == [{"k": 1}]
    assert PolymarketData._listify(42) == [42]

    class _PydV2:
        def model_dump(self, mode=None):
            return {"a": 1}

    class _PydV1:
        def dict(self):
            return {"b": 2}

    class _PlainObj:
        def __init__(self):
            self.x = 3
            self._priv = 4

    assert PolymarketData._model_to_dict(_PydV2()) == {"a": 1}
    assert PolymarketData._model_to_dict(_PydV1()) == {"b": 2}
    assert PolymarketData._model_to_dict(_PlainObj()) == {"x": 3}
    assert PolymarketData._first_present("not-dict", "a") is None
    assert PolymarketData._safe_token_id(Asset("AAPL", "stock")) is None
    assert PolymarketData._clean_params({"a": [1, 2], "b": None}) == {"a": "1,2"}
    assert PolymarketData._optional_bool(None) is None
    assert PolymarketData._optional_bool(True) is True
    assert PolymarketData._optional_bool("yes") is True
    with pytest.raises(ValueError, match="Invalid Polymarket decimal"):
        PolymarketData._decimal("not-a-num")
    assert PolymarketData._parse_timestamp(1700000000000).year == 2023

    # _request_json with Response object & shutdown
    routes["https://clob.polymarket.com/ping"] = _DummyResponse(200, {"ok": True})
    assert ds._request_json(ds.clob_url, "/ping") == {"ok": True}
    ds.shutdown()
    assert http.closed is False  # injected client is not closed

    ds_owned = PolymarketData()
    ds_owned._client = http
    ds_owned._owns_client = True
    ds_owned.shutdown()
    assert http.closed is True
