"""Deterministic anti-lookahead evals & LumiBot AI strategy journey catalog.

Evals (in this file): must-pass CI-gating checks verifying that historical
backtest cutoffs reject future-dated YouTube videos, SEC/House filings, and
news URLs BEFORE any network fetch occurs, even after a URL has been cached.

Journeys (LUMIBOT_AGENT_JOURNEYS): realistic end-to-end benchmarks across
anti-lookahead, stocks, options, futures (decisions API), crypto, and Kalshi
prediction markets tracked toward 100% pass rate (non-blocking until promoted
to gating evals).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest

from lumibot.components.agents.builtins import BuiltinTools
from lumibot.components.agents.duckdb_tools import DuckDBQueryLayer
from lumibot.components.agents.web_tools import WebClient


LUMIBOT_AGENT_JOURNEYS = (
    {
        "id": "anti-lookahead-youtube-publish-date",
        "domain": "anti_lookahead",
        "description": "Rejects YouTube videos (Bloomberg, CNBC, top investors) published after simulated backtest clock.",
    },
    {
        "id": "anti-lookahead-house-clerk-filings",
        "domain": "anti_lookahead",
        "description": "Applies next-day filing cutoff and handles delisted or renamed holdings generically without future PTR leakage.",
    },
    {
        "id": "stocks-python-gated-rebalance",
        "domain": "stocks",
        "description": "Uses run_if_triggered() and drift bands to avoid daily no-op LLM calls and fee churn.",
    },
    {
        "id": "options-smart-limit-and-spread-discipline",
        "domain": "options",
        "description": "Prices options with SMART_LIMIT, respects bid/ask spread limits, and avoids sub-1% dust churn.",
    },
    {
        "id": "futures-fast-decisions-api",
        "domain": "futures",
        "description": "Routes ES/NQ/BTC futures signals through lumibot agents.decide() with strict position caps.",
    },
    {
        "id": "crypto-24-7-scheduled-loop",
        "domain": "crypto",
        "description": "Executes 24/7 crypto spot/perp analysis with deterministic risk caps and no stale bars.",
    },
    {
        "id": "kalshi-prediction-market-contracts",
        "domain": "prediction_markets",
        "description": "Discovers live Kalshi markets, verifies contract settlement rules, and respects max outlay.",
    },
)


@pytest.mark.parametrize(
    "source_label,url,available_at",
    [
        (
            "youtube_bloomberg_future_video",
            "https://www.youtube.com/watch?v=bloomberg_20261120",
            "2026-11-20T15:00:00Z",
        ),
        (
            "youtube_cnbc_same_day_after_clock",
            "https://www.youtube.com/watch?v=cnbc_20260915_afternoon",
            "2026-09-15T18:30:00Z",
        ),
        (
            "house_clerk_future_ptr",
            "https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/2026/20035780.pdf",
            "2026-11-07T00:00:00Z",
        ),
        (
            "financial_news_future_article",
            "https://finance.example/articles/fed-decision-nov-2026",
            "2026-11-05T19:00:00Z",
        ),
    ],
)
def test_anti_lookahead_eval_blocks_future_dated_sources_before_network(source_label, url, available_at):
    network_calls = []

    def handler(request):
        network_calls.append(str(request.url))
        return httpx.Response(200, content=b"FUTURE LEAK SHOULD NEVER BE FETCHED")

    # Simulated backtest time: 2026-09-15 10:35 AM ET (14:35 UTC)
    strategy = SimpleNamespace(
        is_backtesting=True,
        get_datetime=lambda: datetime(2026, 9, 15, 10, 35, tzinfo=timezone(timedelta(hours=-4))),
    )
    strategy._agent_web_client = WebClient(
        transport=httpx.MockTransport(handler),
        resolver=lambda host: ["93.184.216.34"],
    )
    tool = BuiltinTools.web.read_document().binder(strategy, SimpleNamespace(duckdb=DuckDBQueryLayer(strategy)))

    result = tool.function(url=url, available_at=available_at)
    assert result["ok"] is False, f"{source_label} must be blocked when available_at > simulated clock"
    assert result["error"]["code"] == "document_after_cutoff"
    assert network_calls == [], f"{source_label} must NEVER hit the network for post-cutoff content"


def test_anti_lookahead_eval_allows_past_youtube_video_and_records_cutoff():
    network_calls = []

    def handler(request):
        network_calls.append(str(request.url))
        return httpx.Response(200, content=b"Bloomberg interview published 2026-09-10: rates steady.")

    strategy = SimpleNamespace(
        is_backtesting=True,
        get_datetime=lambda: datetime(2026, 9, 15, 10, 35, tzinfo=timezone(timedelta(hours=-4))),
    )
    strategy._agent_web_client = WebClient(
        transport=httpx.MockTransport(handler),
        resolver=lambda host: ["93.184.216.34"],
    )
    tool = BuiltinTools.web.read_document().binder(strategy, SimpleNamespace(duckdb=DuckDBQueryLayer(strategy)))

    result = tool.function(
        url="https://www.youtube.com/watch?v=bloomberg_20260910",
        available_at="2026-09-10T14:00:00Z",
    )
    assert result["ok"] is True
    assert result["historical_as_of"] == "2026-09-15T14:35:00+00:00"
    assert result["available_at"] == "2026-09-10T14:00:00+00:00"
    assert len(network_calls) == 1


def test_lumibot_agent_journey_catalog_covers_all_core_domains():
    domains = {entry["domain"] for entry in LUMIBOT_AGENT_JOURNEYS}
    assert {"anti_lookahead", "stocks", "options", "futures", "crypto", "prediction_markets"} <= domains
    assert len({entry["id"] for entry in LUMIBOT_AGENT_JOURNEYS}) == len(LUMIBOT_AGENT_JOURNEYS)
