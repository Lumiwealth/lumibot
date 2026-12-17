"""Deterministic TDD tests for LumiBot's generic per-tool circuit breaker.

Protects backtests and live agent runs from wasting turns retrying broken,
404, or rate-limited external/research tools across any provider or strategy,
while NEVER blocking order or account mutation tools.
"""

from __future__ import annotations

from urllib.parse import urlparse

import pytest

from lumibot.components.agents.runtime import _wrap_tool_callable
from lumibot.components.agents.schemas import BoundTool


def test_generic_circuit_breaker_trips_after_two_consecutive_failures_on_readonly_tool():
    attempts = {"count": 0}

    def flaky_search(query: str) -> dict:
        attempts["count"] += 1
        raise RuntimeError("HTTP 429 Too Many Requests: rate limit exceeded")

    tool = BoundTool(
        name="custom_web_search",
        description="Search the web.",
        function=flaky_search,
    )
    tool_context: dict = {"tool_calls": []}
    wrapped = _wrap_tool_callable(tool, tool_context)

    first = wrapped(query="NVDA earnings")
    assert first["tool_error"] is True
    assert first.get("circuit_breaker_open") is not True
    assert attempts["count"] == 1

    second = wrapped(query="NVDA guidance")
    assert second["tool_error"] is True
    assert attempts["count"] == 2

    # Third call must short-circuit in 0ms without invoking the underlying tool again.
    third = wrapped(query="NVDA outlook")
    assert third["tool_error"] is True
    assert third.get("circuit_breaker_open") is True
    assert "do not retry" in str(third.get("error", "")).lower()
    assert attempts["count"] == 2


def test_url_tool_404_trips_only_that_broken_url_and_preserves_other_hosts():
    attempts: list[str] = []

    def fetch_doc(url: str) -> dict:
        attempts.append(url)
        if urlparse(url).hostname == "broken.example.com":
            raise RuntimeError("HTTP 404 Not Found")
        return {"ok": True, "url": url, "text": "healthy content"}

    tool = BoundTool(
        name="read_document",
        description="Read a document from URL.",
        function=fetch_doc,
    )
    tool_context: dict = {"tool_calls": []}
    wrapped = _wrap_tool_callable(tool, tool_context)

    bad1 = wrapped(url="https://broken.example.com/missing.csv")
    assert bad1["tool_error"] is True
    assert len(attempts) == 1

    # Retrying the exact same 404 URL must immediately short-circuit.
    bad2 = wrapped(url="https://broken.example.com/missing.csv")
    assert bad2["tool_error"] is True
    assert bad2.get("circuit_breaker_open") is True
    assert len(attempts) == 1

    # A healthy URL on another host must still execute normally.
    good = wrapped(url="https://healthy.example.org/report.pdf")
    assert good["ok"] is True
    assert good["text"] == "healthy content"
    assert len(attempts) == 2


def test_circuit_breaker_never_blocks_trading_or_account_tools():
    attempts = {"count": 0}

    def order_submit(symbol: str) -> dict:
        attempts["count"] += 1
        raise ValueError("temporary validation rejection")

    tool = BoundTool(
        name="orders_submit_order",
        description="Submit an order.",
        function=order_submit,
    )
    tool_context: dict = {"tool_calls": []}
    wrapped = _wrap_tool_callable(tool, tool_context)

    for _ in range(4):
        res = wrapped(symbol="SPY")
        assert res["tool_error"] is True
        assert res.get("circuit_breaker_open") is not True
    assert attempts["count"] == 4


def test_circuit_breaker_resets_consecutive_count_after_success():
    outcomes = [
        RuntimeError("HTTP 503 Service Unavailable"),
        {"ok": True, "items": [1, 2]},
        RuntimeError("HTTP 503 Service Unavailable"),
        {"ok": True, "items": [3]},
    ]
    attempts = {"count": 0}

    def intermittent_api(symbol: str) -> dict:
        idx = attempts["count"]
        attempts["count"] += 1
        val = outcomes[idx]
        if isinstance(val, Exception):
            raise val
        return val

    tool = BoundTool(
        name="custom_news_feed",
        description="Fetch news.",
        function=intermittent_api,
    )
    tool_context: dict = {"tool_calls": []}
    wrapped = _wrap_tool_callable(tool, tool_context)

    assert wrapped(symbol="AAPL")["tool_error"] is True
    assert wrapped(symbol="MSFT")["ok"] is True
    assert wrapped(symbol="GOOG")["tool_error"] is True
    assert wrapped(symbol="AMZN")["ok"] is True
    assert attempts["count"] == 4
