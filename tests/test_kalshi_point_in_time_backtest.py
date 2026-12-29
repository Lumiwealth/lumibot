"""TDD regression tests for KalshiBacktesting point-in-time discovery, metadata, and agent rendering."""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import pytest

from lumibot.backtesting.kalshi_backtesting import KalshiBacktesting
from lumibot.components.agents.builtins import _asset_to_dict, _prediction_quote_for_outcome
from lumibot.components.agents.runtime import build_compact_state_snapshot
from lumibot.data_sources.kalshi_data import KalshiData
from lumibot.entities import Asset, Data
from lumibot.tools.kalshi_client import KalshiClient


class _HistoricalFakeKalshiClient:
    """Deterministic Kalshi REST fixture with past-settled, active-at-now, future-opened, and archived markets."""

    def __init__(self):
        self.calls: list[tuple[str, str, dict]] = []
        self.series = [
            {
                "ticker": "KXFEDDECISION",
                "title": "Fed meeting",
                "category": "Economics",
                "tags": ["Fed", "FOMC"],
                "volume_fp": "668000000.00",
            }
        ]
        # Markets returned by /markets for status="settled" vs status="open"
        self.settled_markets = [
            {
                "ticker": "KXFEDDECISION-26OCT-H0",
                "event_ticker": "KXFEDDECISION-26OCT",
                "series_ticker": "KXFEDDECISION",
                "title": "Will the Fed maintain rates in October 2026?",
                "status": "finalized",
                "open_time": "2025-09-29T14:00:00Z",
                "close_time": "2026-10-28T17:59:00Z",
                "settlement_ts": "2026-10-28T18:06:30Z",
                "result": "yes",
                "settlement_value_dollars": "1.0000",
                "updated_time": "2026-10-28T18:06:30Z",
                "occurrence_datetime": "2026-10-28T17:50:40Z",
                "last_price_dollars": "0.99",
                "yes_bid_dollars": "0.98",
                "yes_ask_dollars": "0.99",
                "volume_fp": "11381225.69",
                "rules_primary": "Resolves YES if FOMC maintains target range.",
            },
            {
                "ticker": "KXFEDDECISION-26OCT-H25",
                "event_ticker": "KXFEDDECISION-26OCT",
                "series_ticker": "KXFEDDECISION",
                "title": "Will the Fed hike 25bps in October 2026?",
                "status": "finalized",
                "open_time": "2025-09-29T14:00:00Z",
                "close_time": "2026-10-28T17:59:00Z",
                "settlement_ts": "2026-10-28T18:06:30Z",
                "result": "no",
                "settlement_value_dollars": "0.0000",
                "last_price_dollars": "0.01",
                "volume_fp": "7901854.18",
            },
            {
                # Already closed BEFORE simulated now (2026-10-15)
                "ticker": "KXFEDDECISION-26SEP-H0",
                "event_ticker": "KXFEDDECISION-26SEP",
                "series_ticker": "KXFEDDECISION",
                "title": "Will the Fed maintain rates in September 2026?",
                "status": "finalized",
                "open_time": "2025-09-29T14:00:00Z",
                "close_time": "2026-09-16T17:59:00Z",
                "settlement_ts": "2026-09-16T18:08:08Z",
                "result": "no",
                "settlement_value_dollars": "0.0000",
                "volume_fp": "48286115.02",
            },
        ]
        self.open_markets = [
            {
                # Future market that did NOT exist yet on 2026-10-15!
                "ticker": "KXFEDDECISION-26DEC-FUTURE",
                "event_ticker": "KXFEDDECISION-26DEC",
                "series_ticker": "KXFEDDECISION",
                "title": "Future Fed market opened after simulated clock",
                "status": "active",
                "open_time": "2026-10-29T14:00:00Z",
                "close_time": "2026-12-16T17:59:00Z",
                "yes_ask_dollars": "0.55",
            },
            {
                # Far-dated active market that DID exist on 2026-10-15
                "ticker": "KXFEDDECISION-27MAR-H0",
                "event_ticker": "KXFEDDECISION-27MAR",
                "series_ticker": "KXFEDDECISION",
                "title": "Will the Fed maintain rates in March 2027?",
                "status": "active",
                "open_time": "2025-10-02T14:00:00Z",
                "close_time": "2027-03-17T17:59:00Z",
                "yes_ask_dollars": "0.40",
            },
        ]
        self.archived_markets = [
            {
                "ticker": "KXFEDDECISION-26SEP-ARCHIVED",
                "event_ticker": "KXFEDDECISION-26SEP",
                "series_ticker": "KXFEDDECISION",
                "title": "Archived Sept 2026 Fed contract",
                "status": "finalized",
                "open_time": "2025-09-29T14:00:00Z",
                "close_time": "2026-09-16T17:59:00Z",
                "settlement_ts": "2026-09-16T18:08:08Z",
                "result": "yes",
                "settlement_value_dollars": "1.0000",
            }
        ]
        self.all_by_ticker = {
            row["ticker"]: row
            for row in (self.settled_markets + self.open_markets + self.archived_markets)
        }

    def request(self, method: str, path: str, *, params=None, authenticated: bool = False):
        self.calls.append((method, path, dict(params or {})))
        if path == "/series":
            return {"series": list(self.series)}
        if path == "/historical/markets":
            ev = (params or {}).get("event_ticker")
            st = (params or {}).get("series_ticker")
            rows = [
                dict(r)
                for r in self.archived_markets
                if (not ev or r.get("event_ticker") == ev) and (not st or r.get("series_ticker") == st)
            ]
            return {"markets": rows}
        if path == "/events/KXFEDDECISION-26SEP":
            return {
                "event": {
                    "event_ticker": "KXFEDDECISION-26SEP",
                    "series_ticker": "KXFEDDECISION",
                    "title": "Fed Decision September 2026",
                    "markets": [],
                }
            }
        if path == "/events/KXFEDDECISION-26DEC":
            return {
                "event": {
                    "event_ticker": "KXFEDDECISION-26DEC",
                    "series_ticker": "KXFEDDECISION",
                    "title": "Fed Decision December 2026",
                    "markets": [dict(self.open_markets[0])],
                }
            }
        if path.startswith("/markets/"):
            ticker = path.split("/", 2)[2]
            if ticker in self.all_by_ticker:
                return {"market": dict(self.all_by_ticker[ticker])}
            from lumibot.tools.kalshi_client import KalshiAPIError

            raise KalshiAPIError("Not found", status_code=404)
        raise AssertionError(f"Unexpected request: {method} {path} {params}")

    def pages(self, path: str, key: str, *, params=None, authenticated: bool = False):
        self.calls.append(("GET_PAGES", path, dict(params or {})))
        if path == "/markets":
            status = (params or {}).get("status")
            min_close_ts = (params or {}).get("min_close_ts")
            max_close_ts = (params or {}).get("max_close_ts")
            pool = self.settled_markets if status == "settled" else self.open_markets
            for row in pool:
                if row.get("close_time"):
                    close_ts = int(pd.Timestamp(row["close_time"]).timestamp())
                    if min_close_ts is not None and close_ts < int(min_close_ts):
                        continue
                    if max_close_ts is not None and close_ts > int(max_close_ts):
                        continue
                yield dict(row)


def test_kalshi_backtesting_defaults_to_public_production_url_even_when_demo_env_set(monkeypatch):
    monkeypatch.setenv("KALSHI_IS_DEMO", "true")
    monkeypatch.setenv("KALSHI_API_KEY_ID", "demo-key-should-be-ignored")
    monkeypatch.setenv("KALSHI_READ_BASE_URL", "https://external-api-read.demo.kalshi.co")
    ds = KalshiBacktesting(
        datetime(2026, 10, 1, tzinfo=timezone.utc),
        datetime(2026, 10, 31, tzinfo=timezone.utc),
        timestep="hour",
        show_progress_bar=False,
    )
    try:
        assert ds.kalshi_data._client.is_demo is False
        assert ds.kalshi_data._client.base_url == KalshiClient.PRODUCTION_URL
        assert ds.kalshi_data._client.read_base_url == KalshiClient.PRODUCTION_READ_URL
    finally:
        ds.shutdown()


def test_kalshi_backtesting_honors_explicit_demo_config(monkeypatch):
    monkeypatch.delenv("KALSHI_BASE_URL", raising=False)
    monkeypatch.delenv("KALSHI_READ_BASE_URL", raising=False)
    ds = KalshiBacktesting(
        datetime(2026, 10, 1, tzinfo=timezone.utc),
        datetime(2026, 10, 31, tzinfo=timezone.utc),
        config={"IS_DEMO": True},
        timestep="hour",
        show_progress_bar=False,
    )
    try:
        assert ds.kalshi_data._client.is_demo is True
        assert ds.kalshi_data._client.base_url == KalshiClient.DEMO_URL
        assert ds.kalshi_data._client.read_base_url == KalshiClient.DEMO_READ_URL
    finally:
        ds.shutdown()


def test_point_in_time_search_discovers_historical_open_markets_without_future_leaks():
    client = _HistoricalFakeKalshiClient()
    ds = KalshiBacktesting(
        datetime(2026, 10, 1, tzinfo=timezone.utc),
        datetime(2026, 11, 1, tzinfo=timezone.utc),
        kalshi_data=KalshiData(client=client),
        timestep="hour",
        show_progress_bar=False,
    )
    ds._update_datetime(datetime(2026, 10, 15, 14, 0, tzinfo=timezone.utc))

    rows = ds.search_markets(query="Fed", status="open", limit=10)
    tickers = [r["ticker"] for r in rows]

    # Must include the Oct 2026 markets that were OPEN on Oct 15 (even though settled by Dec!)
    assert "KXFEDDECISION-26OCT-H0" in tickers
    assert "KXFEDDECISION-26OCT-H25" in tickers
    # Must EXCLUDE future market opened on Oct 29 (zero look-ahead!)
    assert "KXFEDDECISION-26DEC-FUTURE" not in tickers
    # Must EXCLUDE Sept 2026 market already closed before Oct 15!
    assert "KXFEDDECISION-26SEP-H0" not in tickers
    # Near-term Oct 2026 markets must rank ahead of far-dated 2027 markets
    assert tickers.index("KXFEDDECISION-26OCT-H0") < tickers.index("KXFEDDECISION-27MAR-H0")
    # Future result/settlement/prices must be completely redacted
    for row in rows:
        assert row["status"] == "active"
        assert "result" not in row
        assert "settlement_value_dollars" not in row
        assert "yes_ask_dollars" not in row
        assert "volume_fp" not in row

    # Repeated search on next hour must hit cache (zero additional HTTP calls)
    calls_before = len(client.calls)
    ds._update_datetime(datetime(2026, 10, 15, 15, 0, tzinfo=timezone.utc))
    rows_cached = ds.search_markets(query="Fed", status="open", limit=10)
    assert [r["ticker"] for r in rows_cached] == tickers
    assert len(client.calls) == calls_before
    # Settled query must bound max_close_ts so newest-first pagination doesn't crowd out backtest-window markets
    settled_calls = [p for m, path, p in client.calls if path == "/markets" and p.get("status") == "settled"]
    assert settled_calls and all("max_close_ts" in p for p in settled_calls)


def test_get_market_metadata_fetches_uncached_ticker_and_blocks_future_or_missing():
    client = _HistoricalFakeKalshiClient()
    ds = KalshiBacktesting(
        datetime(2026, 10, 1, tzinfo=timezone.utc),
        datetime(2026, 11, 1, tzinfo=timezone.utc),
        kalshi_data=KalshiData(client=client),
        timestep="hour",
        show_progress_bar=False,
    )
    ds._update_datetime(datetime(2026, 10, 15, 14, 0, tzinfo=timezone.utc))

    # Dynamic fetch for uncached active historical ticker returns real metadata (redacted)
    meta = ds.get_market_metadata("KXFEDDECISION-26OCT-H0")
    assert meta["ticker"] == "KXFEDDECISION-26OCT-H0"
    assert "October 2026" in meta["title"]
    assert meta["status"] == "active"
    assert "result" not in meta
    assert "settlement_value_dollars" not in meta
    assert "updated_time" not in meta
    assert "occurrence_datetime" not in meta

    # Future market opened after simulated now returns empty dict {} (no leak)
    future_meta = ds.get_market_metadata("KXFEDDECISION-26DEC-FUTURE")
    assert future_meta == {}

    # Missing ticker returns empty dict {} (NOT {"status": "active"})
    missing_meta = ds.get_market_metadata("NONEXISTENT-TICKER")
    assert missing_meta == {}


def test_get_event_backfills_archived_markets_and_redacts_future_in_backtest():
    client = _HistoricalFakeKalshiClient()
    kd = KalshiData(client=client)
    ev = kd.get_event("KXFEDDECISION-26SEP")
    assert [m["ticker"] for m in ev["markets"]] == ["KXFEDDECISION-26SEP-ARCHIVED"]

    ds = KalshiBacktesting(
        datetime(2026, 10, 1, tzinfo=timezone.utc),
        datetime(2026, 11, 1, tzinfo=timezone.utc),
        kalshi_data=kd,
        timestep="hour",
        show_progress_bar=False,
    )
    ds._update_datetime(datetime(2026, 10, 15, 14, 0, tzinfo=timezone.utc))
    future_ev = ds.get_event("KXFEDDECISION-26DEC")
    assert future_ev["markets"] == []


def test_prediction_quote_asset_json_clean_and_turn1_snapshot_shows_outcome():
    idx = pd.DatetimeIndex([datetime(2026, 10, 15, 14, 0, tzinfo=timezone.utc)])
    yes_asset = Asset("KXFEDDECISION-26OCT-H0", Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    df = pd.DataFrame(
        {"open": [0.73], "high": [0.74], "low": [0.72], "close": [0.73], "bid": [0.72], "ask": [0.74], "volume": [100.0]},
        index=idx,
    )
    ds = KalshiBacktesting(
        datetime(2026, 10, 15, 13, 0, tzinfo=timezone.utc),
        datetime(2026, 10, 15, 16, 0, tzinfo=timezone.utc),
        pandas_data=[Data(yes_asset, df, timestep="hour", quote=Asset("USD", "forex"))],
        market_metadata={"KXFEDDECISION-26OCT-H0": {"ticker": "KXFEDDECISION-26OCT-H0"}},
        timestep="hour",
        show_progress_bar=False,
    )
    ds._update_datetime(datetime(2026, 10, 15, 14, 0, tzinfo=timezone.utc))

    class _DummyStrat:
        def get_quote(self, asset, quote=None):
            return ds.get_quote(asset, quote=quote)

    q = _prediction_quote_for_outcome(_DummyStrat(), ds, "KXFEDDECISION-26OCT-H0", "yes")
    assert q["asset"] == {"symbol": "KXFEDDECISION-26OCT-H0", "type": "prediction_contract", "outcome": "yes"}

    snapshot = build_compact_state_snapshot(
        {
            "mode": "backtesting",
            "current_datetime": "2026-10-15T14:00:00Z",
            "account": {"cash": 992.47, "portfolio_value": 999.67},
            "account_snapshot": {
                "account_complete": True,
                "positions_complete": True,
                "open_orders_complete": True,
                "positions_total": 1,
                "positions_included": 1,
                "open_orders_total": 1,
                "open_orders_included": 1,
            },
            "positions": [
                {
                    "asset": {"symbol": "KXFEDDECISION-26OCT-H0", "type": "prediction_contract", "outcome": "no"},
                    "quantity": 10.0,
                    "current_price": 0.28,
                    "market_value": 2.8,
                }
            ],
            "open_orders": [
                {
                    "asset": {"symbol": "KXCPI-26OCT-T0.2", "type": "prediction_contract", "outcome": "yes"},
                    "side": "buy",
                    "quantity": 15.0,
                    "order_type": "limit",
                    "limit_price": 0.55,
                }
            ],
        }
    )
    assert "KXFEDDECISION-26OCT-H0(NO):10@0.28" in snapshot
    assert "KXCPI-26OCT-T0.2(YES)" in snapshot
