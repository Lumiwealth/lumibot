"""Offline unit tests for venue data sources (Group B):
- kalshi_data.py
- projectx_data.py
- metamask_data.py
- alpaca_data.py
- interactive_brokers_rest_data.py
"""

from __future__ import annotations

import datetime as dt
import json
import ssl
import threading
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import pytz
import requests

from lumibot.data_sources import alpaca_data as alpaca_mod
from lumibot.data_sources import interactive_brokers_rest_data as ibkr_mod
from lumibot.data_sources import projectx_data as projectx_mod
from lumibot.data_sources.alpaca_data import (
    AlpacaData,
    _alpaca_hour_amount,
    _apply_default_http_timeout,
    _ClientConstructionError,
    _close_client_session,
    _drop_incomplete_bars,
    _history_days_needed,
    _intraday_bar_minutes,
    _is_new_york_timezone,
    _is_transient_transport_error,
    _regular_market_hours_mask,
    _resolve_alpaca_http_timeout,
)
from lumibot.data_sources.exceptions import InvalidBars, UnsupportedAsset
from lumibot.data_sources.interactive_brokers_rest_data import (
    InteractiveBrokersRESTData,
    _as_bool,
    _positive_float,
    _rest_api_base_url,
)
from lumibot.data_sources.kalshi_data import KalshiData
from lumibot.data_sources.metamask_data import (
    MetaMaskData,
    _PairAssetsMapping,
    _shift_calendar_months,
)
from lumibot.data_sources.projectx_data import ProjectXData, _LazyProjectXClient
from lumibot.entities import Asset, Bars, ContractSpec, Quote
from lumibot.tools.ibkr_secdef import IbkrFuturesExchangeAmbiguousError
from lumibot.tools.kalshi_client import KalshiAPIError
from lumibot.tools.projectx_helpers import ProjectXAccountInactiveError


def _direct_read_bars(series, start, end, fetch, **kwargs):
    s = pd.Timestamp(start)
    e = pd.Timestamp(end)
    s = s.tz_localize("UTC") if s.tzinfo is None else s.tz_convert("UTC")
    e = e.tz_localize("UTC") if e.tzinfo is None else e.tz_convert("UTC")
    df = fetch(s, e)
    if df is None:
        return pd.DataFrame()
    return df


# ===========================================================================
# 6. kalshi_data.py
# ===========================================================================

class _FakeKalshiClient:
    def __init__(self, routes=None, pages_routes=None):
        self.routes = routes or {}
        self.pages_routes = pages_routes or {}
        self.calls = []
        self.closed = False

    def request(self, method, path, params=None, authenticated=False):
        self.calls.append((method, path, params))
        handler = self.routes.get(path)
        if handler is None:
            raise KalshiAPIError(f"404 {path}", status_code=404)
        val = handler(params) if callable(handler) else handler
        if isinstance(val, Exception):
            raise val
        return val

    def pages(self, path, key, params=None, authenticated=False):
        self.calls.append(("PAGES", path, params))
        handler = self.pages_routes.get(path)
        if handler is None:
            return iter([])
        val = handler(params) if callable(handler) else handler
        return iter(val)

    def close(self):
        self.closed = True


def test_kalshi_data_full_coverage(monkeypatch):
    # Init with owned client via monkeypatched KalshiClient
    owned_fake = _FakeKalshiClient()
    monkeypatch.setattr("lumibot.data_sources.kalshi_data.KalshiClient", MagicMock(return_value=owned_fake))
    ds_owned = KalshiData()
    ds_owned.shutdown()
    assert owned_fake.closed is True

    # Restore KalshiClient.path_id on real class
    monkeypatch.undo()

    yes_asset = Asset("KXBTC-100K", "prediction_contract", outcome="yes")
    no_asset = Asset("KXBTC-100K", "prediction_contract", outcome="no")
    usd = Asset("USD", "forex")

    market_row = {
        "ticker": "KXBTC-100K",
        "event_ticker": "EV-BTC",
        "series_ticker": "SER-BTC",
        "title": "Will BTC hit 100k?",
        "last_price_dollars": "0.62",
        "rules_primary": "Primary rule",
        "rules_secondary": "Secondary rule",
        "close_time": "2025-12-31T23:59:00Z",
        "expiration_time": "2026-01-01T00:00:00Z",
        "expected_expiration_time": "2026-01-01T00:00:00Z",
        "open_time": "2025-01-01T00:00:00Z",
        "price_ranges": [{"min": "0.01", "max": "0.99"}],
    }

    routes = {
        "/markets/KXBTC-100K": {"market": market_row},
        "/historical/markets/KXARCH": {"market": dict(market_row, ticker="KXARCH")},
        "/markets/KXBAD": {"market": {"ticker": "WRONG"}},
        "/markets/KX500": KalshiAPIError("server err", status_code=500),
        "/series": {
            "series": [
                {"ticker": "SER-BTC", "title": "Bitcoin Price", "volume_fp": "5000", "category": "Crypto", "tags": ["btc"], "settlement_sources": ["CF"]},
                {"ticker": "SER-ETH", "title": "Bitcoin and Eth", "volume_fp": "100", "category": "Crypto"},
            ]
        },
        "/series/SER-BTC": {"series": {"ticker": "SER-BTC", "settlement_sources": ["CF"], "contract_terms_url": "https://k/terms", "contract_url": "https://k/c"}},
        "/events/EV-BTC": {"event": {"event_ticker": "EV-BTC", "series_ticker": "SER-BTC", "markets": [market_row]}},
        "/events/EV-ARCH": {"event": {"event_ticker": "EV-ARCH", "markets": []}},
        "/historical/markets": {"markets": [dict(market_row, ticker="KXARCH")]},
        "/markets/KXBTC-100K/orderbook": {
            "orderbook_fp": {
                "yes_dollars": [["0.60", "50"], ["0.58", "0"]],
                "no_dollars": [["0.38", "40"]],
            }
        },
    }

    def pages_markets(params):
        st = (params or {}).get("series_ticker")
        if st == "SER-BTC":
            return [market_row, market_row]  # duplicate ticker tested
        if st == "SER-ETH":
            return [dict(market_row, ticker="KXETH-5K", title="ETH 5k")]
        return [market_row, dict(market_row, ticker="KXOTHER", title="Unrelated")]

    client = _FakeKalshiClient(routes=routes, pages_routes={"/markets": pages_markets})
    ds = KalshiData(config={"CLIENT": client})
    assert ds.get_chains(yes_asset) == {}

    # get_market_metadata: dict, Asset, live, 404->archived, 500 raises, invalid raises, missing ticker raises
    assert ds.get_market_metadata({"ticker": "KX1"})["outcomes"] == ["yes", "no"]
    with pytest.raises(KalshiAPIError):
        ds.get_market_metadata({"ticker": ""})
    assert ds.get_market_metadata(yes_asset)["ticker"] == "KXBTC-100K"
    assert ds.get_market_metadata(ticker="KXARCH")["ticker"] == "KXARCH"
    with pytest.raises(KalshiAPIError):
        ds.get_market_metadata("KXBAD")
    with pytest.raises(KalshiAPIError):
        ds.get_market_metadata("KX500")
    with pytest.raises(ValueError):
        ds.get_market_metadata()

    # search_markets: validation, limit=0, topic search (series + cache hit), scoped search
    with pytest.raises(ValueError):
        ds.search_markets(limit=-1)
    with pytest.raises(ValueError):
        ds.search_markets(limit=True)
    assert ds.search_markets(limit=0) == []
    with pytest.raises(ValueError):
        ds.search_markets(query=123)

    found = ds.search_markets(query="bitcoin", limit=2, category="Crypto", tags=["btc"])
    assert [m["ticker"] for m in found] == ["KXBTC-100K", "KXETH-5K"]
    assert found[0]["category"] == "Crypto"
    # Second call hits _series_cache
    found_cached = ds.search_markets(query="bitcoin", limit=1, category="Crypto", tags="btc")
    assert len(found_cached) == 1

    # Bad series payload
    ds._series_cache.clear()
    routes["/series"] = {"series": [{"ticker": ""}]}
    with pytest.raises(KalshiAPIError):
        ds.search_markets(query="bitcoin")
    routes["/series"] = {"series": []}

    # Scoped search filters by query terms
    scoped = ds.search_markets(query="100k", series_ticker="SER-OTHER", limit=5)
    assert [m["ticker"] for m in scoped] == ["KXBTC-100K"]

    # get_event: live, archived fallback, archived error swallowed, validation, invalid payloads
    ev = ds.get_event("EV-BTC")
    assert ev["event_ticker"] == "EV-BTC" and len(ev["markets"]) == 1
    ev_arch = ds.get_event(slug="EV-ARCH")
    assert len(ev_arch["markets"]) == 1
    routes["/historical/markets"] = KalshiAPIError("err", status_code=500)
    assert ds.get_event("EV-ARCH")["markets"] == []
    with pytest.raises(ValueError):
        ds.get_event()
    routes["/events/EV-BAD"] = {"event": {"event_ticker": "WRONG"}}
    with pytest.raises(KalshiAPIError):
        ds.get_event("EV-BAD")
    routes["/events/EV-BADM"] = {"event": {"event_ticker": "EV-BADM", "markets": "not-list"}}
    with pytest.raises(KalshiAPIError):
        ds.get_event("EV-BADM")

    # get_market_rules: success & invalid series
    rules = ds.get_market_rules(yes_asset)
    assert "Primary rule" in rules["description"] and rules["contract_terms_url"] == "https://k/terms"
    routes["/series/SER-BTC"] = {"series": {"ticker": "WRONG"}}
    with pytest.raises(KalshiAPIError):
        ds.get_market_rules(yes_asset)
    routes["/series/SER-BTC"] = {"series": {"ticker": "SER-BTC"}}

    # Asset validation, last price, quotes (YES & NO)
    with pytest.raises(ValueError):
        ds.get_last_price(Asset("AAPL", "stock"))
    with pytest.raises(ValueError):
        ds.get_last_price(Asset("KXBTC-100K", "prediction_contract"))
    with pytest.raises(ValueError):
        ds.get_last_price(yes_asset, quote=Asset("EUR", "forex"))

    assert ds.get_last_price(yes_asset, quote=usd) == pytest.approx(0.62)
    assert ds.get_last_price(no_asset) == pytest.approx(0.38)
    assert KalshiData._selected_price({}, "yes") is None
    with pytest.raises(KalshiAPIError):
        KalshiData._selected_price({"last_price_dollars": "1.5"}, "yes")

    q_yes = ds.get_quote(yes_asset)
    assert q_yes.bid == pytest.approx(0.60) and q_yes.ask == pytest.approx(0.62)
    q_no = ds.get_quote(no_asset)
    assert q_no.bid == pytest.approx(0.38) and q_no.ask == pytest.approx(0.40)

    # Orderbook error branches
    for bad_book in (
        {"orderbook_fp": "bad"},
        {"orderbook_fp": {"yes_dollars": "bad", "no_dollars": []}},
        {"orderbook_fp": {"yes_dollars": [["0.5"]], "no_dollars": []}},
        {"orderbook_fp": {"yes_dollars": [["1.5", "10"]], "no_dollars": []}},
        {"orderbook_fp": {"yes_dollars": [["0.5", "-1"]], "no_dollars": []}},
    ):
        routes["/markets/KXBTC-100K/orderbook"] = bad_book
        with pytest.raises(KalshiAPIError):
            ds.get_quote(yes_asset)

    # Historical prices: 1m, 5m resample, NO complement, timeshift int & timedelta, length=None, empty, archived fallback
    base_ts = int(pd.Timestamp("2025-01-02 10:00:00", tz="UTC").timestamp())
    candles_1m = [
        {
            "end_period_ts": base_ts + i * 60,
            "price": {"open_dollars": "0.50", "high_dollars": "0.60", "low_dollars": "0.40", "close_dollars": "0.55"},
            "yes_bid": {"close_dollars": "0.54"},
            "yes_ask": {"close_dollars": "0.56"},
            "volume_fp": "10",
            "open_interest_fp": "100",
        }
        for i in range(6)
    ]
    # Add an out-of-range candle to exercise skip branch
    candles_1m.append({"end_period_ts": base_ts - 999999, "price": {"close_dollars": "0.5"}})

    routes["/markets/candlesticks"] = {"markets": [{"market_ticker": "KXBTC-100K", "candlesticks": candles_1m}]}
    end_t = pd.Timestamp("2025-01-02 10:05:00", tz="UTC")
    bars_yes = ds.get_historical_prices(yes_asset, length=3, timestep="minute", end=end_t)
    assert isinstance(bars_yes, Bars) and len(bars_yes.df) == 3 and bars_yes.df.attrs["bar_timestamp"] == "end"

    bars_no = ds.get_historical_prices(no_asset, length=2, timestep="5 minutes", end=end_t, timeshift=0)
    assert len(bars_no.df) >= 1
    assert bars_no.df["close"].iloc[-1] == pytest.approx(0.45)

    bars_td = ds.get_historical_prices(yes_asset, length=None, timestep="day", start="2025-01-02 00:00:00", end=end_t, timeshift=dt.timedelta(0))
    assert isinstance(bars_td, Bars)

    # length=None without start uses open_time from metadata
    ds._HISTORY_WINDOW = 2
    bars_open = ds.get_historical_prices(
        yes_asset, length=None, timestep="day", end=pd.Timestamp("2025-01-02 00:00:00", tz="UTC")
    )
    assert isinstance(bars_open, Bars)
    ds._HISTORY_WINDOW = 4999

    # Validation errors on length & timestep & candle values
    with pytest.raises(ValueError):
        ds.get_historical_prices(yes_asset, length=0)
    with pytest.raises(ValueError):
        ds.get_historical_prices(yes_asset, length=True)
    with pytest.raises(ValueError):
        ds.get_historical_prices(yes_asset, length=1, timestep="second")
    with pytest.raises(KalshiAPIError):
        KalshiData._candle_number({"open": "2.0"}, "open")
    with pytest.raises(KalshiAPIError):
        KalshiData._candle_count({"volume": "-5"}, "volume")
    assert KalshiData._candle_count({}, "volume") is None

    # _candlesticks branches: empty live -> archived; archived 404 with empty live -> []; errors
    routes["/markets/candlesticks"] = {"markets": [{"market_ticker": "KXBTC-100K", "candlesticks": []}]}
    routes["/historical/markets/KXBTC-100K/candlesticks"] = {"ticker": "KXBTC-100K", "candlesticks": candles_1m[:1]}
    assert len(ds._candlesticks("KXBTC-100K", base_ts, base_ts + 60, 1)) == 1

    routes["/historical/markets/KXBTC-100K/candlesticks"] = KalshiAPIError("not found", status_code=404)
    assert ds._candlesticks("KXBTC-100K", base_ts, base_ts + 60, 1) == []

    # Empty records produces empty UTC dataframe
    bars_empty = ds.get_historical_prices(yes_asset, length=2, timestep="minute", end=end_t)
    assert bars_empty.df.empty

    routes["/historical/markets/KXBTC-100K/candlesticks"] = {"ticker": "WRONG", "candlesticks": []}
    with pytest.raises(KalshiAPIError):
        ds._candlesticks("KXBTC-100K", base_ts, base_ts + 60, 1)

    routes["/markets/candlesticks"] = {"markets": "bad"}
    with pytest.raises(KalshiAPIError):
        ds._candlesticks("KXBTC-100K", base_ts, base_ts + 60, 1)

    routes["/markets/candlesticks"] = {"markets": [{"market_ticker": "KXBTC-100K", "candlesticks": "bad"}]}
    with pytest.raises(KalshiAPIError):
        ds._candlesticks("KXBTC-100K", base_ts, base_ts + 60, 1)

    routes["/markets/candlesticks"] = KalshiAPIError("500", status_code=500)
    with pytest.raises(KalshiAPIError):
        ds._candlesticks("KXBTC-100K", base_ts, base_ts + 60, 1)

    routes["/markets/candlesticks"] = KalshiAPIError("404", status_code=404)
    routes["/historical/markets/KXBTC-100K/candlesticks"] = KalshiAPIError("500", status_code=500)
    with pytest.raises(KalshiAPIError):
        ds._candlesticks("KXBTC-100K", base_ts, base_ts + 60, 1)

    ds.shutdown()
    assert client.closed is False  # injected client not closed


# ===========================================================================
# 7. projectx_data.py
# ===========================================================================

class _FakeProjectXClient:
    def __init__(self, config):
        self.config = config
        self.live_flags = {}
        self.contracts = {"ES": "CON.ES.Z25"}
        self.market_quote = {"lastPrice": 5000.25, "bestBid": 5000.0, "bestAsk": 5000.5, "volume": 100, "timestamp": "2025-01-02T15:00:00Z"}
        self.history_frames = []
        self.contract_details_map = {"CON.ES.Z25": {"tickSize": 0.25, "tickValue": 12.5}}
        self.search_id_resp = {"success": True, "contract": {"id": "CON.ES.Z25"}}
        self.search_resp = {"success": True, "contracts": [{"id": "CON.ES.Z25"}]}

    def get_contract_live_flag(self, cid):
        return self.live_flags.get(cid)

    def find_contract_by_symbol(self, symbol, expiration=None):
        val = self.contracts.get(symbol)
        if isinstance(val, Exception):
            raise val
        return val

    def get_contract_details(self, cid):
        return self.contract_details_map.get(cid)

    def get_market_quote(self, cid):
        if isinstance(self.market_quote, Exception):
            raise self.market_quote
        return self.market_quote

    def history_retrieve_bars(self, **kwargs):
        if not self.history_frames:
            return pd.DataFrame()
        frame = self.history_frames.pop(0)
        if isinstance(frame, Exception):
            raise frame
        return frame

    def contract_search_id(self, cid):
        if isinstance(self.search_id_resp, Exception):
            raise self.search_id_resp
        return self.search_id_resp

    def contract_search(self, text):
        if isinstance(self.search_resp, Exception):
            raise self.search_resp
        return self.search_resp


def test_projectx_data_full_coverage(monkeypatch):
    assert projectx_mod.LUMIBOT_DEFAULT_PYTZ.zone == "America/New_York"
    with pytest.raises(AttributeError):
        _ = projectx_mod.NO_SUCH_ATTR_XYZ

    # _LazyProjectXClient
    lazy = _LazyProjectXClient({"a": 1}, factory=lambda cfg: SimpleNamespace(x=cfg["a"]))
    assert lazy.x == 1
    lazy.y = 2
    assert lazy.y == 2

    # Missing config fields raises ValueError
    with pytest.raises(ValueError, match="Missing required ProjectX configuration"):
        ProjectXData({"firm": "TOPSTEP"})

    # config=None reads get_projectx_config
    cfg = {"firm": "TOPSTEP", "api_key": "k", "username": "u", "base_url": "https://px.test", "live": True}
    monkeypatch.setattr("lumibot.credentials.get_projectx_config", lambda: cfg)
    monkeypatch.setattr(projectx_mod, "ProjectXClient", _FakeProjectXClient)
    ds = ProjectXData()
    assert ds.firm == "TOPSTEP"

    es = Asset("ES", Asset.AssetType.CONT_FUTURE)
    es_exp = Asset("ES", Asset.AssetType.FUTURE, expiration=dt.date(2025, 12, 19))
    unknown = Asset("NOPE", Asset.AssetType.FUTURE)

    # _contract_live_flag: getter bool, cache hit, config fallback
    ds.client.live_flags["CON.ES.Z25"] = False
    assert ds._contract_live_flag("CON.ES.Z25") is False
    assert ds._contract_live_flag("CON.ES.Z25") is False  # cached
    assert ds._contract_live_flag("OTHER") is True  # config["live"]

    # get_last_price: streaming quote, fallback to history, empty history, missing close, error, unknown contract
    assert ds.get_last_price(es) == 5000.25
    assert es.multiplier == 50  # 12.5 / 0.25 applied via _apply_contract_multiplier
    assert ds.get_last_price(unknown) is None

    ds.client.market_quote = RuntimeError("stream down")
    ds.client.history_frames.append(pd.DataFrame({"close": [4999.5]}))
    assert ds.get_last_price(es) == 4999.5
    ds.client.history_frames.append(pd.DataFrame())
    assert ds.get_last_price(es) is None
    ds.client.history_frames.append(pd.DataFrame({"open": [1.0]}))
    assert ds.get_last_price(es) is None
    ds.client.history_frames.append(RuntimeError("hist err"))
    assert ds.get_last_price(es) is None

    # get_quote: live valid timestamp, bad timestamp, fallback to history
    ds.client.market_quote = {"lastPrice": 5001.0, "bestBid": 5000.75, "bestAsk": 5001.25, "volume": 50, "timestamp": "2025-01-02T15:00:00Z"}
    q1 = ds.get_quote(es)
    assert q1.price == 5001.0 and q1.bid == 5000.75 and q1.timestamp is not None

    ds.client.market_quote = {"lastPrice": 5001.0, "timestamp": "not-a-ts"}
    q2 = ds.get_quote(es)
    assert q2.timestamp is None

    ds.client.market_quote = RuntimeError("no stream")
    ds.client.history_frames.append(pd.DataFrame({"close": [5002.0]}))
    q3 = ds.get_quote(es)
    assert q3.price == 5002.0 and q3.timestamp is None and q3.raw_data["live"] is False

    # _parse_timespan
    assert ds._parse_timespan("minute") == (2, 1)
    assert ds._parse_timespan("5minute") == (2, 5)
    assert ds._parse_timespan("15m") == (2, 15)
    assert ds._parse_timespan("1s") == (1, 1)
    assert ds._parse_timespan("4h") == (3, 4)
    assert ds._parse_timespan("badspan") == (None, None)
    assert ds._parse_timespan(None) == (None, None)

    # _normalize_history: DatetimeIndex, date+time cols, t col, missing col raises
    df_dt_col = pd.DataFrame({
        "date": ["2025-01-02", "2025-01-02"],
        "time": ["10:00:00", "10:01:00"],
        "open": [1.0, 2.0], "high": [2.0, 3.0], "low": [0.5, 1.5], "close": [1.5, 2.5], "volume": [10, 20],
    })
    norm1 = ProjectXData._normalize_history(df_dt_col)
    assert isinstance(norm1.index, pd.DatetimeIndex) and len(norm1) == 2

    df_idx = norm1.copy()
    norm2 = ProjectXData._normalize_history(df_idx)
    assert len(norm2) == 2

    with pytest.raises(ValueError, match="no timestamps"):
        ProjectXData._normalize_history(pd.DataFrame({"close": [1.0]}))

    # _fetch_bars, get_bars, get_historical_prices, get_yesterday_dividend, get_chains
    assert ds.get_yesterday_dividend(es) == 0.0
    with pytest.raises(NotImplementedError):
        ds.get_chains(es)

    bars_df = pd.DataFrame({
        "datetime": pd.date_range("2025-01-02 10:00", periods=5, freq="1min", tz="UTC"),
        "open": [10.0] * 5, "high": [11.0] * 5, "low": [9.0] * 5, "close": [10.5] * 5, "volume": [100] * 5,
    })
    ds.client.history_frames.append(bars_df)
    b_cont = ds.get_bars(es, 3, timestep="minute", timeshift=dt.timedelta(minutes=1))
    assert isinstance(b_cont, Bars) and len(b_cont.df) == 3

    ds.client.history_frames.append(bars_df)
    b_hist = ds.get_historical_prices(es_exp, 2, timestep="1m", timeshift=2)
    assert isinstance(b_hist, Bars) and len(b_hist.df) == 2

    # List assets delegates to super().get_bars
    ds.client.history_frames.append(bars_df)
    b_list = ds.get_bars([es], 2, timestep="minute")
    assert isinstance(b_list, dict) and es in b_list

    # Error / empty branches in _fetch_bars & get_historical_prices
    assert ds._fetch_bars(unknown, 2) is None
    assert ds._fetch_bars(es, 2, timestep="bogus") is None
    ds.client.history_frames.append(pd.DataFrame())
    assert ds._fetch_bars(es, 2) is None
    ds.client.history_frames.append(RuntimeError("boom"))
    assert ds._fetch_bars(es, 2) is None

    # ProjectXAccountInactiveError propagates through _get_contract_id, _fetch_bars, get_bars, get_historical_prices
    inactive_asset = Asset("INACT", Asset.AssetType.CONT_FUTURE)
    ds.client.contracts["INACT"] = ProjectXAccountInactiveError("inactive")
    with pytest.raises(ProjectXAccountInactiveError):
        ds.get_bars(inactive_asset, 2)
    with pytest.raises(ProjectXAccountInactiveError):
        ds.get_historical_prices(inactive_asset, 2)

    ds.client.contracts["ERR"] = RuntimeError("lookup err")
    assert ds._get_contract_id_from_asset(Asset("ERR", Asset.AssetType.FUTURE)) is None

    # get_contract_details & search_contracts
    assert ds.get_contract_details(es) == {"id": "CON.ES.Z25"}
    assert ds.get_contract_details(unknown) == {}
    ds.client.search_id_resp = {"success": False}
    assert ds.get_contract_details(es) == {}
    ds.client.search_id_resp = RuntimeError("fail")
    assert ds.get_contract_details(es) == {}

    assert ds.search_contracts("ES") == [{"id": "CON.ES.Z25"}]
    ds.client.search_resp = {"success": False}
    assert ds.search_contracts("ES") == []
    ds.client.search_resp = RuntimeError("fail")
    assert ds.search_contracts("ES") == []

    # get_bars_from_datetime: multi-page backwards pagination, non-advancing error, empty, invalid timespan
    assert ds.get_bars_from_datetime(unknown, dt.datetime(2025, 1, 2, 10, 0), dt.datetime(2025, 1, 2, 10, 5)) is None
    with pytest.raises(ValueError, match="Unsupported ProjectX timespan"):
        ds.get_bars_from_datetime(es, dt.datetime(2025, 1, 2, 10, 0), dt.datetime(2025, 1, 2, 10, 5), timespan="bad")

    ds.HISTORY_PAGE_SIZE = 2
    p1 = pd.DataFrame({
        "datetime": pd.date_range("2025-01-02 15:02", periods=2, freq="1min", tz="UTC"),
        "open": [10.0, 11.0], "high": [11.0, 12.0], "low": [9.0, 10.0], "close": [10.5, 11.5], "volume": [10, 20],
    })
    p2 = pd.DataFrame({
        "datetime": pd.date_range("2025-01-02 15:01", periods=1, freq="1min", tz="UTC"),
        "open": [9.0], "high": [10.0], "low": [8.0], "close": [9.5], "volume": [5],
    })
    ds.client.history_frames.extend([p1, p2])
    paged = ds.get_bars_from_datetime(
        es, dt.datetime(2025, 1, 2, 10, 0), dt.datetime(2025, 1, 2, 10, 5), timespan="minute"
    )
    assert isinstance(paged, Bars) and len(paged.df) == 3

    # Empty pages -> None
    assert ds.get_bars_from_datetime(es, dt.datetime(2025, 1, 2, 10, 0), dt.datetime(2025, 1, 2, 10, 5)) is None

    # Out-of-window frame raises pagination did not advance
    bad_page = pd.DataFrame({
        "datetime": pd.date_range("2020-01-01 00:00", periods=1, freq="1min", tz="UTC"),
        "open": [1.0], "high": [1.0], "low": [1.0], "close": [1.0], "volume": [1],
    })
    ds.client.history_frames.append(bad_page)
    with pytest.raises(ValueError, match="did not advance"):
        ds.get_bars_from_datetime(es, dt.datetime(2025, 1, 2, 10, 0), dt.datetime(2025, 1, 2, 10, 5))


# ===========================================================================
# 8. metamask_data.py
# ===========================================================================

class _FakeMetaMaskClient:
    def __init__(self):
        self.quote_resp = {"bid": "3000.0", "ask": "3002.0", "bidSize": "5", "askSize": "4", "time": 1700000000000}

    def market(self, symbol):
        return SimpleNamespace(symbol=symbol)

    def price(self, symbol):
        return Decimal("3001.0")

    def prices(self, symbols, allow_missing=True):
        return {s: Decimal("3001.0") for s in symbols}

    def token_price(self, asset_payload, quote_payload=None):
        return Decimal("1.0")

    def quote(self, symbol):
        return dict(self.quote_resp)

    def candles(self, symbol, interval, start_ms, end_ms):
        return [
            [end_ms - 120_000, "100", "105", "99", "102", "10"],
            [end_ms - 60_000, "102", "106", "101", "104", "12"],
        ]


def test_metamask_data_full_coverage():
    eth_perp = Asset("ETH", "crypto_future")
    eth_spot = Asset("ETH", "crypto")
    eth_spot.chain_id = 1
    eth_spot.token_address = "0x0000000000000000000000000000000000000001"
    eth_spot.decimals = 18
    btc_spot = Asset("BTC", "crypto")
    usdc = Asset("USDC", "crypto")
    usdc.chain_id = 1
    usdc.token_address = "0x0000000000000000000000000000000000000002"
    usdc.decimals = 6
    usdt = Asset("USDT", "crypto")
    aapl = Asset("AAPL", "stock")

    # _PairAssetsMapping with unique and duplicate tuple base symbols + plain Asset
    m = _PairAssetsMapping({(eth_spot, usdc): 1, (eth_spot, usdt): 2, (btc_spot, usdc): 3, aapl: 4})
    assert m[(eth_spot, usdc)] == 1
    assert m["BTC"] == 3
    assert m["AAPL"] == 4

    # _shift_calendar_months: normal, month-end clamp, underflow
    assert _shift_calendar_months(dt.datetime(2025, 3, 31, tzinfo=dt.timezone.utc), 1).day == 28
    with pytest.raises(ValueError, match="exceeds valid calendar date range"):
        _shift_calendar_months(dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc), 2025 * 12)

    client = _FakeMetaMaskClient()
    ds = MetaMaskData(client=client)

    # Intervals & supports_native_timestep
    assert ds.supports_native_timestep("minute") is True
    assert ds.supports_native_timestep("1M") is True
    assert ds.supports_native_timestep("4 hours") is True
    assert ds.supports_native_timestep("7 minutes") is False

    # get_contract_spec
    spec = ds.get_contract_spec((eth_perp, usdc))
    assert isinstance(spec, ContractSpec) and spec.base == "ETH" and spec.quote == "USDC"
    with pytest.raises(ValueError):
        ds.get_contract_spec(eth_spot)
    with pytest.raises(ValueError):
        ds.get_contract_spec(eth_perp, quote=usdt)

    # get_last_price
    assert ds.get_last_price((eth_perp, usdc)) == Decimal("3001.0")
    assert ds.get_last_price(eth_spot, quote=usdc) == Decimal("1.0")
    with pytest.raises(ValueError):
        ds.get_last_price(eth_perp, quote=usdt)
    with pytest.raises(ValueError):
        ds.get_last_price(aapl)

    # get_last_prices
    prices = ds.get_last_prices([(eth_perp, usdc), eth_spot])
    assert isinstance(prices, _PairAssetsMapping)
    assert prices[(eth_perp, usdc)] == Decimal("3001.0")
    assert prices[eth_spot] == Decimal("1.0")
    with pytest.raises(ValueError):
        ds.get_last_prices([(eth_perp, usdt)])

    # get_quote: perp with bid/ask + timestamp, perp missing ask + non-int timestamp, spot, unsupported
    q1 = ds.get_quote((eth_perp, usdc))
    assert q1.price == 3001.0 and q1.bid == 3000.0 and q1.ask == 3002.0
    client.quote_resp = {"bid": "3000.0", "ask": None, "time": True}
    q2 = ds.get_quote(eth_perp)
    assert q2.price == 3001.0 and q2.ask is None
    with pytest.raises(ValueError):
        ds.get_quote(eth_perp, quote=usdt)
    q_spot = ds.get_quote(eth_spot)
    assert q_spot.price == 1.0
    with pytest.raises(ValueError):
        ds.get_quote(aapl)

    # get_historical_prices: normal, timedelta shift, int shift, 1M shift, 1M huge lookback clamp, errors
    b1 = ds.get_historical_prices((eth_perp, usdc), 2, timestep="minute")
    assert isinstance(b1, Bars) and len(b1.df) == 2
    assert len(ds.get_historical_prices(eth_perp, 1, timestep="minute", timeshift=dt.timedelta(minutes=5)).df) == 1
    assert len(ds.get_historical_prices(eth_perp, 1, timestep="minute", timeshift=2).df) == 1
    assert len(ds.get_historical_prices(eth_perp, 1, timestep="1M", timeshift=1).df) == 1
    assert len(ds.get_historical_prices(eth_perp, 5000, timestep="1M").df) == 2

    with pytest.raises(NotImplementedError):
        ds.get_historical_prices(eth_spot, 5)
    with pytest.raises(ValueError):
        ds.get_historical_prices(eth_perp, 5, quote=usdt)
    with pytest.raises(ValueError):
        ds.get_historical_prices(eth_perp, 0)
    with pytest.raises(ValueError):
        ds.get_historical_prices(eth_perp, True)
    with pytest.raises(ValueError):
        ds.get_historical_prices(eth_perp, 5, timeshift="bad")
    with pytest.raises(NotImplementedError):
        ds.get_chains(eth_perp)


# ===========================================================================
# 9. alpaca_data.py
# ===========================================================================

def test_alpaca_module_helpers(monkeypatch):
    # _resolve_alpaca_http_timeout
    monkeypatch.delenv("ALPACA_HTTP_TIMEOUT_SECONDS", raising=False)
    assert _resolve_alpaca_http_timeout() == (10.0, 30.0)
    monkeypatch.setenv("ALPACA_HTTP_TIMEOUT_SECONDS", "5")
    assert _resolve_alpaca_http_timeout() == (5.0, 5.0)
    monkeypatch.setenv("ALPACA_HTTP_TIMEOUT_SECONDS", "bad")
    assert _resolve_alpaca_http_timeout() == (10.0, 30.0)

    # _apply_default_http_timeout & _close_client_session
    seen_timeouts = []
    sess = SimpleNamespace(
        request=lambda m, u, *a, **k: seen_timeouts.append(k.get("timeout")),
        close=MagicMock(),
    )
    cli = SimpleNamespace(_session=sess)
    _apply_default_http_timeout(cli, timeout=(2.0, 4.0))
    _apply_default_http_timeout(cli, timeout=(9.0, 9.0))  # already wrapped
    cli._session.request("GET", "https://example.com")
    cli._session.request("GET", "https://example.com", timeout=1.0)
    assert seen_timeouts == [(2.0, 4.0), 1.0]

    # Read-only session swallows setattr error cleanly
    class _ReadOnlySess:
        def request(self, *a, **k):
            pass

        def __setattr__(self, k, v):
            raise AttributeError("read-only")

    _apply_default_http_timeout(SimpleNamespace(_session=_ReadOnlySess()))

    _close_client_session(cli)
    sess.close.assert_called_once()
    _close_client_session(None)
    _close_client_session(SimpleNamespace(_session=SimpleNamespace(close=MagicMock(side_effect=RuntimeError("x")))))

    # _is_transient_transport_error (including .reason and .args nesting)
    assert _is_transient_transport_error(_ClientConstructionError("x")) is False
    assert _is_transient_transport_error(ssl.SSLCertVerificationError("cert")) is False
    outer = RuntimeError("wrapped")
    outer.__cause__ = RuntimeError("certificate verify failed")
    assert _is_transient_transport_error(outer) is False
    with_reason = RuntimeError("outer")
    with_reason.reason = TimeoutError("timed out")
    assert _is_transient_transport_error(with_reason) is True
    with_arg_exc = RuntimeError(ConnectionResetError("reset"), "extra")
    assert _is_transient_transport_error(with_arg_exc) is True
    assert _is_transient_transport_error(ssl.SSLEOFError("eof")) is True
    assert _is_transient_transport_error(ConnectionResetError("reset")) is True
    assert _is_transient_transport_error(requests.exceptions.ConnectionError("conn")) is True
    assert _is_transient_transport_error(requests.exceptions.SSLError("generic ssl")) is False
    assert _is_transient_transport_error(requests.exceptions.SSLError("unexpected_eof_while_reading")) is True
    assert _is_transient_transport_error(ValueError("bad value")) is False

    # Timestep / market hours / drop incomplete bars helpers
    assert _is_new_york_timezone(pytz.timezone("America/New_York")) is True
    assert _is_new_york_timezone(pytz.UTC) is False
    idx = pd.DatetimeIndex([
        pd.Timestamp("2025-01-02 09:00", tz="America/New_York"),
        pd.Timestamp("2025-01-02 09:30", tz="America/New_York"),
        pd.Timestamp("2025-01-02 15:59", tz="America/New_York"),
        pd.Timestamp("2025-01-02 16:00", tz="America/New_York"),
    ])
    assert list(_regular_market_hours_mask(idx)) == [False, True, True, False]
    assert _alpaca_hour_amount("60min") == 1
    assert _alpaca_hour_amount("4 hours") == 4
    assert _alpaca_hour_amount("24 hours") is None
    assert _alpaca_hour_amount("invalid") is None
    assert _intraday_bar_minutes("5min") == 5
    assert _intraday_bar_minutes("2h") == 120
    assert _intraday_bar_minutes("day") is None
    assert _intraday_bar_minutes("invalid") is None
    assert _history_days_needed("5min", 100, 2) >= 3

    df_bars = pd.DataFrame({"close": [1, 2, 3, 4]}, index=idx)
    now_ny = dt.datetime(2025, 1, 2, 15, 59, 30, tzinfo=pytz.timezone("America/New_York"))
    assert len(_drop_incomplete_bars(df_bars, "minute", now_ny)) == 2
    assert len(_drop_incomplete_bars(df_bars, "15 minutes", now_ny)) == 2
    assert len(_drop_incomplete_bars(df_bars, "day", now_ny)) == 0


def test_alpaca_init_clients_threads_auth_and_retries(monkeypatch):
    monkeypatch.setattr(alpaca_mod.time, "sleep", lambda s: None)

    # Init error cases
    with pytest.raises(ValueError, match="API_SECRET"):
        AlpacaData({"API_KEY": "k"})
    with pytest.raises(ValueError, match="API_SECRET"):
        AlpacaData(SimpleNamespace(API_KEY="k"))
    with pytest.raises(ValueError, match="Either OAuth token"):
        AlpacaData({})

    # Dict OAuth + ENDPOINT warning + PAPER/VERSION
    ds_oauth = AlpacaData({"OAUTH_TOKEN": "tok", "ENDPOINT": "https://old", "PAPER": False, "VERSION": "v2"})
    assert ds_oauth.oauth_token == "tok" and ds_oauth.is_paper is False and ds_oauth.version == "v2"

    # Object config with API_KEY + API_SECRET + PAPER + VERSION
    obj_cfg = SimpleNamespace(API_KEY="k", API_SECRET="s", PAPER=False, VERSION="v3")
    ds_obj = AlpacaData(obj_cfg)
    assert ds_obj.api_key == "k" and ds_obj.is_paper is False and ds_obj.version == "v3"
    ds_obj_oauth = AlpacaData(SimpleNamespace(OAUTH_TOKEN="ot"))
    assert ds_obj_oauth.oauth_token == "ot"

    # Timestep parsing & supports_native_timestep
    assert ds_obj.supports_native_timestep("hour") is True
    assert ds_obj.supports_native_timestep("hour", include_after_hours=False) is False
    assert ds_obj.supports_native_timestep("minute") is False
    assert ds_obj._parse_source_timestep("5Min", reverse=False) == "5 minutes"
    assert ds_obj._parse_source_timestep("3 minutes", reverse=True).amount == 3
    assert ds_obj._parse_source_timestep("3 hours", reverse=True).amount == 3
    assert ds_obj._parse_source_timestep("day", reverse=True).amount == 1
    assert "2025-01-02" in AlpacaData._format_datetime(dt.datetime(2025, 1, 2))
    assert AlpacaData._default_quote_asset().symbol == "USD"

    # _handle_auth_error: API key, OAuth, non-auth
    with pytest.raises(ValueError, match="Authentication failed"):
        ds_obj._handle_auth_error(RuntimeError("401 unauthorized"), "test")
    assert ds_obj._auth_failed is True
    ds_obj.reset_auth_failure()
    assert ds_obj._auth_failed is False

    with pytest.raises(ValueError, match="Authentication failed"):
        ds_oauth._handle_auth_error(RuntimeError("invalid token"), "test")

    with pytest.raises(RuntimeError, match="timeout"):
        ds_obj._handle_auth_error(RuntimeError("timeout"), "test")

    # Lazy client creation, worker-thread isolation, reset, and reauth clear
    created = []

    class _FakeCli:
        def __init__(self, *a, **k):
            self._session = SimpleNamespace(request=lambda *x, **y: None, close=MagicMock())
            created.append(self)

    monkeypatch.setattr(alpaca_mod, "StockHistoricalDataClient", _FakeCli)
    monkeypatch.setattr(alpaca_mod, "CryptoHistoricalDataClient", _FakeCli)
    monkeypatch.setattr(alpaca_mod, "OptionHistoricalDataClient", _FakeCli)

    c_main = ds_obj._get_stock_client()
    assert ds_obj._get_stock_client() is c_main
    ds_obj._get_crypto_client()
    ds_obj._get_option_client()
    ds_oauth._get_stock_client()
    ds_oauth._get_crypto_client()
    ds_oauth._get_option_client()

    # Worker thread gets isolated client, resets, and refreshes after generation bump
    worker_clients = []

    def worker():
        w1 = ds_obj._get_stock_client()
        w2 = ds_obj._get_stock_client()
        assert w1 is w2 and w1 is not c_main
        ds_obj._client_generation += 1
        w_gen = ds_obj._get_stock_client()
        assert w_gen is not w1
        ds_obj._reset_adapter_client("stock")
        w3 = ds_obj._get_stock_client()
        assert w3 is not w_gen
        worker_clients.append(w3)

    t = threading.Thread(target=worker)
    t.start()
    t.join()
    assert len(worker_clients) == 1

    # Direct monkeypatch on owner slot is respected on worker threads & skipped by reset
    patched_cli = _FakeCli()
    ds_obj._stock_client = patched_cli
    ds_obj._reset_adapter_client("stock")
    assert ds_obj._stock_client is patched_cli
    saw_patched = []
    t2 = threading.Thread(target=lambda: saw_patched.append(ds_obj._get_stock_client()))
    t2.start()
    t2.join()
    assert saw_patched == [patched_cli]

    ds_obj._clear_adapter_clients_for_reauth()

    # Injected client skipped by reset
    ds_inj = AlpacaData({}, stock_client=patched_cli)
    ds_inj._reset_adapter_client("stock")
    assert ds_inj._stock_client is patched_cli

    # Client construction non-auth errors re-raise without setting _auth_failed
    monkeypatch.setattr(alpaca_mod, "StockHistoricalDataClient", MagicMock(side_effect=RuntimeError("network blip")))
    monkeypatch.setattr(alpaca_mod, "CryptoHistoricalDataClient", MagicMock(side_effect=RuntimeError("network blip")))
    monkeypatch.setattr(alpaca_mod, "OptionHistoricalDataClient", MagicMock(side_effect=RuntimeError("network blip")))
    ds_net = AlpacaData({"API_KEY": "k", "API_SECRET": "s"})
    with pytest.raises(RuntimeError, match="network blip"):
        ds_net._get_stock_client()
    with pytest.raises(RuntimeError, match="network blip"):
        ds_net._get_crypto_client()
    with pytest.raises(RuntimeError, match="network blip"):
        ds_net._get_option_client()

    # Retry logic: transient retries then succeeds; non-transient raises immediately; exhausted raises
    attempts = {"n": 0}

    def flaky():
        attempts["n"] += 1
        if attempts["n"] < 2:
            raise ssl.SSLEOFError("eof")
        return "ok"

    assert ds_obj._call_option_client_with_retry("op", flaky) == "ok"
    assert attempts["n"] == 2
    with pytest.raises(ValueError):
        ds_obj._call_client_with_retry("stock", "op", MagicMock(side_effect=ValueError("fatal")))
    with pytest.raises(ssl.SSLEOFError):
        ds_obj._call_client_with_retry("stock", "op", MagicMock(side_effect=ssl.SSLEOFError("eof")), max_attempts=2)

    # Client construction auth error branches
    monkeypatch.setattr(alpaca_mod, "StockHistoricalDataClient", MagicMock(side_effect=RuntimeError("401 unauthorized")))
    monkeypatch.setattr(alpaca_mod, "CryptoHistoricalDataClient", MagicMock(side_effect=RuntimeError("401 unauthorized")))
    monkeypatch.setattr(alpaca_mod, "OptionHistoricalDataClient", MagicMock(side_effect=RuntimeError("401 unauthorized")))
    ds_err = AlpacaData({"API_KEY": "k", "API_SECRET": "s"})
    with pytest.raises(ValueError, match="Authentication failed"):
        ds_err._get_stock_client()
    with pytest.raises(ValueError, match="Authentication failed"):
        ds_err._get_crypto_client()
    with pytest.raises(ValueError, match="Authentication failed"):
        ds_err._get_option_client()


def test_alpaca_chains_bars_quotes_and_greeks(monkeypatch):
    stock_cli = MagicMock()
    crypto_cli = MagicMock()
    option_cli = MagicMock()
    ds = AlpacaData(
        {},
        stock_client=stock_cli,
        crypto_client=crypto_cli,
        option_client=option_cli,
        remove_incomplete_current_bar=True,
    )

    aapl = Asset("AAPL", "stock")
    btc = Asset("BTC", "crypto")
    usd = Asset("USD", "forex")
    opt = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150.0, right="CALL")
    fut = Asset("ES", "future")

    # UnsupportedAsset
    with pytest.raises(UnsupportedAsset):
        ds.get_historical_prices(fut, 5)
    with pytest.raises(UnsupportedAsset):
        ds.get_bars([fut], 5)

    # Option helpers
    assert AlpacaData._option_chain_snapshots("bad") == {}
    assert AlpacaData._option_chain_snapshots({"snapshots": {"A": 1}}) == {"A": 1}
    assert AlpacaData._parse_option_symbol("AAPL250620C00150000", "AAPL") == (dt.date(2025, 6, 20), "CALL", 150.0)
    assert AlpacaData._parse_option_symbol("AAPL250620P00150000", "AAPL") == (dt.date(2025, 6, 20), "PUT", 150.0)
    assert AlpacaData._parse_option_symbol("MSFT250620C00150000", "AAPL") is None
    assert AlpacaData._parse_option_symbol("AAPLshort", "AAPL") is None
    assert AlpacaData._parse_option_symbol("AAPL250620X00150000", "AAPL") is None
    assert AlpacaData._parse_option_symbol("AAPL999999C00150000", "AAPL") is None

    # get_chains: success, empty, auth error, non-auth error, previously _auth_failed
    ds._auth_failed = True
    option_cli.get_option_chain.return_value = {
        "option_chains": {
            "AAPL250620C00155000": {},
            "AAPL250620C00150000": {},
            "AAPL250620P00150000": {},
            "AAPLshort": {},
            "AAPL250620X00150000": {},
            "AAPL250620Cbad": {},
        }
    }
    ch = ds.get_chains(aapl)
    assert ch["Chains"]["CALL"]["2025-06-20"] == [150.0, 155.0]
    assert ch["Chains"]["PUT"]["2025-06-20"] == [150.0]

    option_cli.get_option_chain.return_value = {}
    assert ds.get_chains(aapl) == {"Chains": {"PUT": {}, "CALL": {}}}

    option_cli.get_option_chain.side_effect = RuntimeError("invalid api key")
    with pytest.raises(ValueError, match="Authentication failed"):
        ds.get_chains(aapl)
    option_cli.get_option_chain.side_effect = RuntimeError("rate limit")
    with pytest.raises(RuntimeError, match="rate limit"):
        ds.get_chains(aapl)
    option_cli.get_option_chain.side_effect = None

    # get_chain_full_info
    with pytest.raises(TypeError):
        ds.get_chain_full_info(aapl, 12345)
    option_cli.get_option_chain.return_value = {
        "AAPL250620C00150000": {
            "latest_quote": {"bid_price": 4.0, "ask_price": 4.4, "bid_size": 10, "ask_size": 12},
            "latest_trade": {"price": 0.0, "size": 2},
            "implied_volatility": 0.25,
            "greeks": {"delta": 0.5, "gamma": 0.02, "theta": -0.05, "vega": 0.1, "rho": 0.01},
        },
        "AAPL250620C00200000": {"latest_quote": {"bid_price": 1.0, "ask_price": 1.2}},
        "AAPL250627C00150000": {},
        "BAD": {},
    }
    full_df = ds.get_chain_full_info(aapl, dt.datetime(2025, 6, 20), strike_min=100.0, strike_max=180.0)
    assert len(full_df) == 1
    assert full_df.iloc[0]["last"] == pytest.approx(4.2)
    assert full_df.iloc[0]["greeks.delta"] == 0.5
    assert len(ds.get_chain_full_info(aapl, "2025-06-20", strike_max=180.0)) == 1
    assert len(ds.get_chain_full_info(aapl, dt.date(2025, 6, 20), strike_max=180.0)) == 1

    # get_bars (multi-symbol stocks, options, crypto; MultiIndex & single index; errors)
    assert ds.get_bars([], 5) == {}
    now_ny = dt.datetime.now(ds.tzinfo)
    t_idx = pd.date_range(end=now_ny - dt.timedelta(days=1), periods=4, freq="1min")
    t_idx = t_idx.map(lambda x: x.replace(hour=11))

    def make_multi(sym):
        mi = pd.MultiIndex.from_arrays([[sym] * 4, t_idx], names=["symbol", "timestamp"])
        return SimpleNamespace(df=pd.DataFrame(
            {"open": [10.0] * 4, "high": [11.0] * 4, "low": [9.0] * 4, "close": [10.5] * 4, "volume": [100] * 4},
            index=mi,
        ))

    occ = AlpacaData._latest_quote_option_symbol(opt)

    def fake_shared_bars(client, request, method):
        return method(request)

    monkeypatch.setattr(alpaca_mod, "_shared_alpaca_bars", fake_shared_bars)
    stock_cli.get_stock_bars.return_value = make_multi("AAPL")
    option_cli.get_option_bars.return_value = make_multi(occ)
    crypto_cli.get_crypto_bars.return_value = make_multi("BTC/USD")

    res = ds.get_bars(
        [aapl, "AAPL", opt, (btc, usd), 999],
        length=2,
        timestep="minute",
        timeshift=dt.timedelta(minutes=1),
        include_after_hours=False,
    )
    assert aapl in res and opt in res and btc in res
    assert len(res[aapl].df) == 2

    # Single-index fallback & None df & InvalidBars & generic exception
    single_df = pd.DataFrame(
        {"open": [10.0, 11.0], "high": [11.0, 12.0], "low": [9.0, 10.0], "close": [10.5, 11.5], "volume": [10, 20]},
        index=pd.date_range("2025-01-02 10:00", periods=2, freq="1D"),
    )
    stock_cli.get_stock_bars.return_value = SimpleNamespace(df=single_df)
    option_cli.get_option_bars.return_value = SimpleNamespace(df=single_df)
    crypto_cli.get_crypto_bars.return_value = SimpleNamespace(df=single_df)
    res_single = ds.get_bars([aapl, opt, btc], length=2, timestep="day")
    assert aapl in res_single and opt in res_single and btc in res_single

    with pytest.raises(TypeError):
        ds.get_bars([aapl], 2, timeshift=5)

    stock_cli.get_stock_bars.return_value = SimpleNamespace(df=None)
    option_cli.get_option_bars.return_value = SimpleNamespace(df=None)
    crypto_cli.get_crypto_bars.return_value = SimpleNamespace(df=None)
    assert ds.get_bars([aapl, opt, btc], 2) == {}

    stock_cli.get_stock_bars.side_effect = RuntimeError("fail")
    option_cli.get_option_bars.side_effect = RuntimeError("fail")
    crypto_cli.get_crypto_bars.side_effect = RuntimeError("fail")
    assert ds.get_bars([aapl, opt, btc], 2) == {}

    stock_cli.get_stock_bars.side_effect = InvalidBars("bad")
    with pytest.raises(InvalidBars):
        ds.get_bars([aapl], 2)
    option_cli.get_option_bars.side_effect = InvalidBars("bad")
    with pytest.raises(InvalidBars):
        ds.get_bars([opt], 2)
    crypto_cli.get_crypto_bars.side_effect = InvalidBars("bad")
    with pytest.raises(InvalidBars):
        ds.get_bars([btc], 2)
    stock_cli.get_stock_bars.side_effect = None
    option_cli.get_option_bars.side_effect = None
    crypto_cli.get_crypto_bars.side_effect = None

    # _ClientConstructionError unwraps and re-raises for stock/option/crypto batches
    ds_ctor_fail = AlpacaData({"API_KEY": "k", "API_SECRET": "s"})
    monkeypatch.setattr(ds_ctor_fail, "_get_stock_client", MagicMock(side_effect=ValueError("bad stock init")))
    monkeypatch.setattr(ds_ctor_fail, "_get_option_client", MagicMock(side_effect=ValueError("bad opt init")))
    monkeypatch.setattr(ds_ctor_fail, "_get_crypto_client", MagicMock(side_effect=ValueError("bad crypto init")))
    with pytest.raises(ValueError, match="bad stock init"):
        ds_ctor_fail.get_bars([aapl], 2)
    with pytest.raises(ValueError, match="bad opt init"):
        ds_ctor_fail.get_bars([opt], 2)
    with pytest.raises(ValueError, match="bad crypto init"):
        ds_ctor_fail.get_bars([btc], 2)

    # get_historical_prices: stock, option, crypto, empty, error, InvalidBars, timeshift TypeError
    stock_cli.get_stock_bars.return_value = make_multi("AAPL")
    option_cli.get_option_bars.return_value = make_multi(occ)
    crypto_cli.get_crypto_bars.return_value = make_multi("BTC/USD")

    assert ds.get_historical_prices(aapl, 2, timestep="", exchange="NYSE", include_after_hours=False) is not None
    assert ds.get_historical_prices(opt, 2, timestep="minute", timeshift=dt.timedelta(minutes=1)) is not None
    assert ds.get_historical_prices(btc, 2, timestep="day", quote=usd) is not None
    with pytest.raises(TypeError):
        ds.get_historical_prices(aapl, 2, timeshift=5)

    stock_cli.get_stock_bars.return_value = SimpleNamespace(df=pd.DataFrame())
    assert ds.get_historical_prices(aapl, 2) is None
    stock_cli.get_stock_bars.side_effect = RuntimeError("err")
    assert ds.get_historical_prices(aapl, 2) is None
    stock_cli.get_stock_bars.side_effect = InvalidBars("bad")
    with pytest.raises(InvalidBars):
        ds.get_historical_prices(aapl, 2)
    stock_cli.get_stock_bars.side_effect = None

    # get_quote, get_quotes, get_last_price
    q_stock_raw = SimpleNamespace(bid_price=150.0, ask_price=150.2, timestamp=now_ny, exchange="V")
    q_crypto_raw = SimpleNamespace(bid_price=50000.0, ask_price=50010.0, timestamp=now_ny, exchange="CBSE")
    q_opt_raw = SimpleNamespace(bid_price=4.0, ask_price=4.2, bid_size=5, ask_size=6, timestamp=now_ny, ask_exchange="CBOE", conditions=[])
    stock_cli.get_stock_latest_quote.return_value = {"AAPL": q_stock_raw}
    crypto_cli.get_crypto_latest_quote.return_value = {"BTC/USD": q_crypto_raw}
    option_cli.get_option_latest_quote.return_value = {occ: q_opt_raw}

    ds._auth_failed = True
    qs = ds.get_quote(aapl)
    assert qs.price == pytest.approx(150.1)
    qc = ds.get_quote(btc, quote=usd)
    assert qc.price == pytest.approx(50005.0)
    qo = ds.get_quote(opt)
    assert qo.price == pytest.approx(4.1)

    opt2 = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=155.0, right="CALL")
    q_batch = ds.get_quotes([opt, opt2, aapl])
    assert q_batch[opt].price == pytest.approx(4.1)
    assert q_batch[opt2] is None
    assert q_batch[aapl].price == pytest.approx(150.1)

    assert ds.get_last_price(aapl) == pytest.approx(150.1)
    stock_cli.get_stock_latest_quote.return_value = {"AAPL": SimpleNamespace(bid_price=150.0, ask_price=0.0)}
    assert ds.get_last_price(aapl) == 150.0
    stock_cli.get_stock_latest_quote.return_value = {"AAPL": SimpleNamespace(bid_price=0.0, ask_price=151.0)}
    assert ds.get_last_price(aapl) == 151.0
    stock_cli.get_stock_latest_quote.return_value = {"AAPL": SimpleNamespace(bid_price=0.0, ask_price=0.0)}
    assert ds.get_last_price(aapl) is None

    # query_greeks
    assert ds.query_greeks(aapl) == {}
    greeks_ns = SimpleNamespace(delta=0.5, gamma=0.02, theta=-0.03, vega=0.1, rho=0.01)
    option_cli.get_option_snapshot.return_value = {occ: SimpleNamespace(greeks=greeks_ns)}
    assert ds.query_greeks(opt)["delta"] == 0.5
    option_cli.get_option_snapshot.return_value = {}
    assert ds.query_greeks(opt) == {}
    option_cli.get_option_snapshot.side_effect = RuntimeError("fail")
    assert ds.query_greeks(opt) == {}


# ===========================================================================
# 10. interactive_brokers_rest_data.py
# ===========================================================================

class _FakeGateway:
    def __init__(self, base_url="https://localhost:5000/v1/api"):
        self.base_url = base_url
        self.started = 0
        self.stopped = 0

    def start(self):
        self.started += 1

    def stop(self):
        self.stopped += 1


class _FakeReqResp:
    def __init__(self, status_code=200, payload=None, text=None):
        self.status_code = status_code
        self._payload = payload
        if text is not None:
            self.text = text
        elif payload is not None:
            self.text = json.dumps(payload)
        else:
            self.text = ""

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


class _FakeHttp:
    def __init__(self):
        self.get_handlers = {}
        self.post_handlers = {}
        self.delete_handlers = {}

    def _dispatch(self, table, url, kwargs):
        for prefix, handler in table.items():
            if prefix in url:
                val = handler(url, kwargs) if callable(handler) else handler
                if isinstance(val, Exception):
                    raise val
                return val
        return _FakeReqResp(200, {})

    def get(self, url, **kwargs):
        return self._dispatch(self.get_handlers, url, kwargs)

    def post(self, url, **kwargs):
        return self._dispatch(self.post_handlers, url, kwargs)

    def delete(self, url, **kwargs):
        return self._dispatch(self.delete_handlers, url, kwargs)


def test_ibkr_module_helpers_and_init(monkeypatch):
    assert ibkr_mod.LUMIBOT_DEFAULT_PYTZ.zone == "America/New_York"
    with pytest.raises(AttributeError):
        _ = ibkr_mod.NO_ATTR_XYZ

    assert _as_bool(None, default=True) is True
    assert _as_bool(True) is True
    assert _as_bool("yes") is True
    assert _as_bool("off") is False
    with pytest.raises(ValueError):
        _as_bool("maybe")

    assert _positive_float(None, name="X", default=5) == 5.0
    assert _positive_float("2.5", name="X", default=5) == 2.5
    with pytest.raises(ValueError):
        _positive_float("bad", name="X", default=5)
    with pytest.raises(ValueError):
        _positive_float(0, name="X", default=5)

    assert _rest_api_base_url("https://host:5000") == "https://host:5000/v1/api"
    assert _rest_api_base_url("https://host:5000/v1/api/") == "https://host:5000/v1/api"
    with pytest.raises(ValueError):
        _rest_api_base_url("")

    # Invalid port
    with pytest.raises(ValueError, match="IB_GATEWAY_PORT"):
        InteractiveBrokersRESTData({"GATEWAY_PORT": "bad"}, gateway=_FakeGateway())

    # Start polls auth once, fetches account_id, suppresses warnings; stop stops gateway
    http = _FakeHttp()
    auth_calls = {"n": 0}

    def auth_handler(url, kw):
        auth_calls["n"] += 1
        return _FakeReqResp(200, {"error": "wait"} if auth_calls["n"] == 1 else {"accounts": ["U1"]})

    http.get_handlers["/iserver/accounts"] = auth_handler
    http.get_handlers["/portfolio/accounts"] = _FakeReqResp(200, [{"id": "U12345"}])
    http.post_handlers["/iserver/questions/suppress"] = _FakeReqResp(200, {"ok": True})

    gw = _FakeGateway("https://remote.example:5000/v1/api")
    clock = {"t": 0.0}
    ds = InteractiveBrokersRESTData(
        {"API_URL": "https://remote.example:5000"},
        gateway=gw,
        http_client=http,
        sleep_fn=lambda s: clock.__setitem__("t", clock["t"] + s),
        monotonic_fn=lambda: clock["t"],
    )
    assert ds.account_id == "U12345" and ds.verify_ssl is True
    ds.stop()
    assert gw.stopped == 1

    # Auth timeout stops gateway and raises TimeoutError
    http_fail = _FakeHttp()
    http_fail.get_handlers["/iserver/accounts"] = _FakeReqResp(200, {"error": "no"})
    gw2 = _FakeGateway()
    t_now = {"v": 0.0}
    with pytest.raises(TimeoutError):
        InteractiveBrokersRESTData(
            {"AUTH_TIMEOUT": "1", "AUTH_POLL_INTERVAL": "1"},
            gateway=gw2,
            http_client=http_fail,
            sleep_fn=lambda s: t_now.__setitem__("v", t_now["v"] + s),
            monotonic_fn=lambda: t_now["v"],
        )
    assert gw2.stopped == 1

    # Missing account id in /portfolio/accounts raises RuntimeError
    http_no_acc = _FakeHttp()
    http_no_acc.get_handlers["/iserver/accounts"] = _FakeReqResp(200, {"ok": True})
    http_no_acc.get_handlers["/portfolio/accounts"] = _FakeReqResp(200, [])
    with pytest.raises(RuntimeError, match="account identifier"):
        InteractiveBrokersRESTData({}, gateway=_FakeGateway(), http_client=http_no_acc, sleep_fn=lambda s: None)

    # Gateway construction branches: API_URL, RUNNING_ON_SERVER, IBeamGateway
    class _FakeIBeamGateway(_FakeGateway):
        def __init__(self, **kw):
            super().__init__("https://localhost:5000/v1/api")

    fake_gw_mod = SimpleNamespace(
        DEFAULT_IBEAM_HOST_PORT=5000,
        DEFAULT_IBEAM_TAG="latest",
        ExternalIbkrGateway=lambda url: _FakeGateway(url),
        IBeamGateway=_FakeIBeamGateway,
    )
    monkeypatch.setattr(ibkr_mod, "_ibkr_gateway_module", lambda: fake_gw_mod)
    monkeypatch.setattr(ibkr_mod, "_conf_yaml_text", lambda: "conf")
    http_ok = _FakeHttp()
    http_ok.get_handlers["/iserver/accounts"] = _FakeReqResp(200, {"ok": True})
    http_ok.post_handlers["/iserver/questions/suppress"] = _FakeReqResp(200, {})
    ds_url = InteractiveBrokersRESTData({"API_URL": "https://api.example", "IB_ACCOUNT_ID": "U1", "VERIFY_SSL": "false"}, http_client=http_ok, sleep_fn=lambda s: None)
    assert ds_url.verify_ssl is False
    ds_srv = InteractiveBrokersRESTData({"RUNNING_ON_SERVER": "true", "IB_ACCOUNT_ID": "U1"}, http_client=http_ok, sleep_fn=lambda s: None)
    assert ds_srv.verify_ssl is False
    ds_ibeam = InteractiveBrokersRESTData({"IB_ACCOUNT_ID": "U1"}, http_client=http_ok, sleep_fn=lambda s: None)
    assert ds_ibeam.base_url == "https://localhost:5000/v1/api"


def test_ibkr_http_errors_orders_chains_history_and_quotes(monkeypatch):
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)
    monkeypatch.setattr(ibkr_mod.time, "sleep", lambda s: None)

    http = _FakeHttp()
    http.get_handlers["/iserver/accounts"] = _FakeReqResp(200, {"ok": True})
    http.get_handlers["/portfolio/accounts"] = _FakeReqResp(200, [{"id": "U1"}])
    http.post_handlers["/iserver/questions/suppress"] = _FakeReqResp(200, {})
    ds = InteractiveBrokersRESTData({"IB_ACCOUNT_ID": "U1"}, gateway=_FakeGateway(), http_client=http, sleep_fn=lambda s: None)

    assert ds.ping_iserver() is True
    assert ds.ping_portfolio() is True

    # handle_http_errors all branches
    assert ds.handle_http_errors(_FakeReqResp(200, ValueError("bad"), text="bad"), False, 0, "d", True)[3] == {}
    assert ds.handle_http_errors(_FakeReqResp(200, None, text=""), True, 0, "d", True)[3] == {}
    assert ds.handle_http_errors(_FakeReqResp(200, {"error": "xcredserv comm failed during getEvents due to Connection refused"}), False, 0, "d", True)[0] is True
    assert ds.handle_http_errors(_FakeReqResp(200, {"error": "Please query /accounts first"}), True, 1, "d", True)[0] is True
    assert ds.handle_http_errors(_FakeReqResp(200, {"message": "There was an error processing the request. Please try again."}), False, 0, "d", True)[0] is True
    assert ds.handle_http_errors(_FakeReqResp(200, {"error": "No bridge"}), False, 0, "d", True)[0] is True
    assert ds.handle_http_errors(_FakeReqResp(429, {}), False, 0, "d", True)[0] is True
    assert ds.handle_http_errors(_FakeReqResp(503, {}), False, 0, "d", True)[0] is True
    assert ds.handle_http_errors(_FakeReqResp(410, {}), False, 0, "d", True)[0] is True
    assert ds.handle_http_errors(_FakeReqResp(500, {"error": "boom"}), False, 0, "d", True)[2] is True
    assert ds.handle_http_errors(_FakeReqResp(400, {"error": "bad"}), False, 1, "d", False)[2] is True
    assert ds.handle_http_errors(_FakeReqResp(302, {}), False, 0, "d", True)[0] is False

    # Order confirmation flow in handle_http_errors
    http.post_handlers["/iserver/reply/r1"] = _FakeReqResp(200, [{"order_id": "O1"}])
    conf_resp = _FakeReqResp(200, [{"id": "r1", "message": ["Are you sure you want to submit this order?"]}])
    retrying, _, _, ret = ds.handle_http_errors(conf_resp, False, 0, "order", True)
    assert retrying is False and ret == [{"order_id": "O1"}]

    # get/post/delete RequestException + 401 + max_retries
    http.get_handlers["/err401"] = _FakeReqResp(401, {})
    assert ds.get_from_endpoint(f"{ds.base_url}/err401") is None
    http.get_handlers["/exc"] = requests.exceptions.ConnectionError("net")
    assert ds.get_from_endpoint(f"{ds.base_url}/exc", max_retries=1) is None
    http.post_handlers["/exc"] = requests.exceptions.ConnectionError("net")
    assert ds.post_to_endpoint(f"{ds.base_url}/exc", {}, max_retries=1) is None
    http.delete_handlers["/exc"] = requests.exceptions.ConnectionError("net")
    assert ds.delete_to_endpoint(f"{ds.base_url}/exc", max_retries=1) is None

    # Contract details, rules, balances, positions, orders
    http.get_handlers["/iserver/contract/10/info-and-rules"] = _FakeReqResp(200, {"rules": True})
    assert ds.get_contract_rules(10) == {"rules": True}
    http.get_handlers["/iserver/contract/10/info-and-rules"] = _FakeReqResp(200, {"error": "no"})
    assert ds.get_contract_rules(10) is None
    http.get_handlers["/iserver/contract/10/info"] = _FakeReqResp(200, {"con_id": 10})
    assert ds.get_contract_details(10) == {"con_id": 10}

    http.get_handlers["/portfolio/U1/ledger"] = _FakeReqResp(200, {"USD": {"cashbalance": 1000}})
    assert "USD" in ds.get_account_balances()
    http.get_handlers["/portfolio/U1/ledger"] = _FakeReqResp(200, {"error": "no"})
    assert ds.get_account_balances() is None

    http.get_handlers["/portfolio/U1/positions"] = _FakeReqResp(200, [{"conid": 10}])
    assert len(ds.get_positions()) == 1
    http.get_handlers["/portfolio/U1/positions"] = _FakeReqResp(200, {"error": "no"})
    assert ds.get_positions() is None

    http.get_handlers["/iserver/account/orders"] = _FakeReqResp(200, {
        "orders": [
            {"orderId": 1, "status": "Submitted", "totalSize": 10},
            {"orderId": 2, "status": "Filled", "totalSize": 0},
        ]
    })
    assert len(ds.get_open_orders()) == 1
    assert len(ds.get_broker_all_orders()) == 1
    http.get_handlers["/iserver/account/orders"] = _FakeReqResp(200, {})
    assert ds.get_broker_all_orders() == []

    http.get_handlers["/iserver/account/order/status/1"] = _FakeReqResp(200, {"order_status": "Submitted"})
    assert ds.get_order_info(1)["order_status"] == "Submitted"

    assert ds.execute_order(None) is None
    http.post_handlers["/iserver/account/U1/orders"] = _FakeReqResp(200, [{"order_id": "O9"}])
    assert ds.execute_order({"a": 1}) == [{"order_id": "O9"}]
    for resp_val in ({"error": "e"}, {"message": "m"}, {"other": 1}, None):
        http.post_handlers["/iserver/account/U1/orders"] = _FakeReqResp(200, resp_val) if resp_val is not None else _FakeReqResp(400, {})
        ds.execute_order({"a": 1})

    http.delete_handlers["/iserver/account/U1/order/O9"] = _FakeReqResp(200, {"msg": "canceled"})
    ds.delete_order(SimpleNamespace(identifier="O9"))
    http.delete_handlers["/iserver/account/U1/order/O9"] = _FakeReqResp(400, {})
    ds.delete_order(SimpleNamespace(identifier="O9"))

    # get_chains
    aapl = Asset("AAPL", "stock")
    http.get_handlers["/iserver/secdef/search?symbol=AAPL"] = _FakeReqResp(200, [{
        "conid": "265598",
        "sections": [{"secType": "OPT", "months": "JUN25", "exchange": "SMART"}],
    }])
    http.get_handlers["/iserver/secdef/strikes"] = _FakeReqResp(200, {"call": [150.0], "put": [145.0]})
    http.get_handlers["/iserver/secdef/info"] = _FakeReqResp(200, [{"maturityDate": "20250620", "conid": 999}])
    ch = ds.get_chains(aapl)
    assert ch["Chains"]["CALL"]["2025-06-20"] == [150.0] and ch["Chains"]["PUT"]["2025-06-20"] == [145.0]

    # get_chains error paths
    http.get_handlers["/iserver/secdef/info"] = _FakeReqResp(200, [])
    assert ds.get_chains(aapl) == {}
    http.get_handlers["/iserver/secdef/search?symbol=AAPL"] = _FakeReqResp(200, [{"conid": "1", "sections": []}])
    assert ds.get_chains(aapl) == {}
    http.get_handlers["/iserver/secdef/search?symbol=AAPL"] = _FakeReqResp(200, [{"conid": "1"}])
    assert ds.get_chains(aapl) == {}
    http.get_handlers["/iserver/secdef/search?symbol=AAPL"] = _FakeReqResp(200, [])
    assert ds.get_chains(aapl) == {}

    # Restore AAPL search & info for conid + history + quotes
    http.get_handlers["/iserver/secdef/search?symbol=AAPL"] = _FakeReqResp(200, [{
        "conid": "265598",
        "sections": [{"secType": "OPT", "exchange": "SMART"}],
    }])
    http.get_handlers["/iserver/secdef/info"] = _FakeReqResp(200, [{"maturityDate": "20250620", "conid": 777}])

    assert ds.get_conid_from_asset(aapl) == 265598
    opt = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150.0, right="CALL")
    assert ds.get_conid_from_asset(opt) == 777
    opt_miss = Asset("AAPL", "option", expiration=dt.date(2025, 7, 18), strike=150.0, right="CALL")
    assert ds.get_conid_from_asset(opt_miss) is None

    # Futures conid resolution: continuous, specific, ambiguous exchange, errors
    es_cont = Asset("ES", Asset.AssetType.CONT_FUTURE)
    es_spec = Asset("ES", Asset.AssetType.FUTURE, expiration=dt.date(2025, 6, 20))
    http.get_handlers["/iserver/secdef/search?symbol=ES&secType=FUT"] = _FakeReqResp(200, [{
        "conid": "11004968",
        "sections": [{"secType": "FUT", "exchange": "CME"}],
    }])
    http.get_handlers["/trsrv/futures"] = _FakeReqResp(200, {
        "ES": [{"conid": 555, "expirationDate": 20250620}, {"conid": 666, "expirationDate": 20250919}]
    })
    assert ds.get_conid_from_asset(es_cont) == 555
    assert ds.get_conid_from_asset(es_cont) == 555  # cached exchange
    assert ds.get_conid_from_asset(es_spec) == 777
    assert ds._get_futures_conid(aapl) is None

    with pytest.raises(ValueError, match="non-empty symbol"):
        ds._resolve_futures_exchange("")

    # _get_earliest_future_conid errors
    http.get_handlers["/trsrv/futures"] = _FakeReqResp(500, {}, text="err")
    assert ds._get_earliest_future_conid("ES", "CME") is None
    http.get_handlers["/trsrv/futures"] = _FakeReqResp(200, {"ES": []})
    assert ds._get_earliest_future_conid("ES", "CME") is None
    http.get_handlers["/trsrv/futures"] = RuntimeError("net")
    assert ds._get_earliest_future_conid("ES", "CME") is None

    # _get_specific_future_conid ambiguous exchange error
    monkeypatch.setattr(ibkr_mod, "select_futures_exchange_from_secdef_search_payload", MagicMock(side_effect=IbkrFuturesExchangeAmbiguousError("ambig")))
    assert ds._get_specific_future_conid(es_spec, exchange="CME") == 777
    with pytest.raises(ValueError, match="Ambiguous IBKR FUT"):
        ds._get_specific_future_conid(es_spec, exchange=None)
    monkeypatch.undo()
    monkeypatch.setattr("lumibot.tools.shared_bar_cache.read_bars", _direct_read_bars)
    monkeypatch.setattr(ibkr_mod.time, "sleep", lambda s: None)

    # Historical prices across all timesteps + futures + errors
    http.get_handlers["/trsrv/futures"] = _FakeReqResp(200, {"ES": [{"conid": 555, "expirationDate": 20250620}]})
    http.get_handlers["/iserver/marketdata/history"] = _FakeReqResp(200, {
        "data": [{"t": 1700000000000, "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.5, "v": 1000}]
    })
    for ts_arg in ("", "minute", "5 minute", "hour", "day", "week", "month", "year"):
        bars = ds.get_historical_prices("AAPL", 2, timestep=ts_arg, timeshift=dt.timedelta(minutes=1) if ts_arg == "minute" else None)
        assert isinstance(bars, Bars) and len(bars.df) == 1

    # Futures history (continuous & exchange param)
    es_no_exp = Asset("ES", Asset.AssetType.FUTURE)
    assert len(ds.get_historical_prices(es_no_exp, 2, timestep="day").df) == 1

    # Unsupported timestep, error response, empty data
    assert ds.get_historical_prices(aapl, 2, timestep="fortnight").df.empty
    http.get_handlers["/iserver/marketdata/history"] = _FakeReqResp(200, {"error": "bad"})
    assert ds.get_historical_prices(aapl, 2, timestep="day").df.empty
    http.get_handlers["/iserver/marketdata/history"] = _FakeReqResp(200, {"data": []})
    assert ds.get_historical_prices(aapl, 2, timestep="day").df.empty

    # get_market_snapshot, get_last_price, query_greeks, get_quote
    snap_calls = {"n": 0}

    def snap_handler(url, kw):
        snap_calls["n"] += 1
        if snap_calls["n"] == 1:
            return _FakeReqResp(200, [{}])  # missing field triggers retry
        return _FakeReqResp(200, [{
            "31": "C 150.5", "84": "-1", "86": "-1", "88": "10", "85": "20",
            "7308": "0.5", "7309": "0.02", "7310": "-0.01", "7311": "0.1",
        }])

    http.get_handlers["/iserver/marketdata/snapshot"] = snap_handler
    q = ds.get_quote(aapl)
    assert isinstance(q, Quote) and q.price == 150.5 and q.bid is None and q.ask is None

    http.get_handlers["/iserver/marketdata/snapshot"] = _FakeReqResp(200, [{"31": "C151.0", "84": "150.9", "86": "151.1"}])
    assert ds.get_last_price(aapl) == 151.0
    q2 = ds.get_quote(aapl)
    assert q2.bid == 150.9 and q2.ask == 151.1

    http.get_handlers["/iserver/marketdata/snapshot"] = _FakeReqResp(200, [{"7308": "0.5", "7309": "0.02", "7310": "-0.01", "7311": "0.1"}])
    assert ds.query_greeks(opt)["delta"] == 0.5

    # Missing conId -> None / {}
    http.get_handlers["/iserver/secdef/search?symbol=MISSING"] = _FakeReqResp(200, [])
    miss = Asset("MISSING", "stock")
    assert ds.get_last_price(miss) is None
    assert ds.get_last_price(Asset("MISSING", "option", expiration=dt.date(2025, 6, 20), strike=10, right="CALL")) is None
    assert ds.get_quote(miss) is None
    assert ds.query_greeks(miss) == {}
