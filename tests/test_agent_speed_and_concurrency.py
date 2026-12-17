"""Regression tests for AI agent backtest speedups, skill compression, omitted task_prompt, and tool concurrency."""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from lumibot.components.agents.manager import AgentManager
from lumibot.components.agents.runtime import GoogleADKRuntime, RuntimeRequest
from lumibot.components.agents.schemas import AgentRunResult, BoundTool, ToolDefinition
from lumibot.components.agents.skills import builtin_skill_directories


class _ThreadSafeVars(dict):
    def set(self, key, value):
        self[key] = value


def _make_strategy(tmp_path, *, dt=None, cash=100_000.0):
    dt = dt or datetime(2025, 3, 10, 14, 0, tzinfo=timezone.utc)
    return SimpleNamespace(
        _name="SpeedTestStrategy",
        is_backtesting=True,
        cash=cash,
        portfolio_value=cash,
        parameters={},
        vars=_ThreadSafeVars(),
        broker=SimpleNamespace(datetime=dt, market="NYSE"),
        get_datetime=lambda: dt,
        get_positions=lambda: [],
        get_orders=lambda: [],
        get_cash=lambda: cash,
        get_portfolio_value=lambda: cash,
        log_message=lambda msg, color=None: None,
    )


class _CaptureRuntime:
    def __init__(self):
        self.calls = 0
        self.requests: list[RuntimeRequest] = []

    def run(self, request: RuntimeRequest) -> AgentRunResult:
        self.calls += 1
        self.requests.append(request)
        return AgentRunResult(
            summary=f"run-{self.calls}",
            model=request.model,
            events=[],
            payload={"call_index": self.calls},
        )


def test_builtin_skills_total_size_is_compressed_significantly():
    """Original 4 built-in skills totaled 92,759 bytes; compressed versions must save >= 40%."""
    skill_sizes = {
        path.name: (path / "SKILL.md").stat().st_size for path in builtin_skill_directories()
    }
    total_bytes = sum(skill_sizes.values())
    assert total_bytes <= 55_000, f"Expected compressed built-in skills <= 55,000 bytes, got {total_bytes}: {skill_sizes}"
    assert skill_sizes["options-trading"] <= 24_000
    assert skill_sizes["web-documents"] <= 15_500
    assert skill_sizes["stock-trading"] <= 9_500
    assert skill_sizes["research-data"] <= 7_500


def test_agent_run_without_task_prompt_uses_context_cleanly_and_hits_replay_cache(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("LUMIBOT_AGENT_REPLAY_CACHE", "1")
    dt = datetime(2025, 3, 10, 14, 0, tzinfo=timezone.utc)

    strat = _make_strategy(tmp_path, dt=dt)
    rt = _CaptureRuntime()
    mgr = AgentManager(strat)
    agent = mgr.create(
        name="standing_analyst",
        system_prompt="Standing instruction: buy SPY only when rsi < 30 and trend is up.",
        model="gemini-4-neon",
        allow_trading=False,
        include_builtin_tools=False,
        include_builtin_skills=False,
        replay_scope="research",
        _runtime=rt,
    )

    # First call: context only, no task_prompt
    res1 = agent.run(context={"symbol": "SPY", "rsi": 28.5, "trend": "up"})
    assert rt.calls == 1
    assert res1.cache_hit is False
    assert rt.requests[0].task_prompt is None

    # Verify _build_user_text stays concise when task_prompt is omitted (or whitespace)
    user_text = GoogleADKRuntime()._build_user_text(rt.requests[0])
    assert "User Context JSON:" in user_text
    assert '"rsi": 28.5' in user_text
    assert "Do not call every available data category by default" in user_text
    # Should NOT inject the old verbose multi-sentence boilerplate
    assert "Do your normal job for the current market state" not in user_text

    # Second call with identical context + whitespace task_prompt should normalize & hit cache
    res2 = agent.run(task_prompt="   ", context={"symbol": "SPY", "rsi": 28.5, "trend": "up"})
    assert rt.calls == 1
    assert res2.cache_hit is True
    assert res2.summary == res1.summary

    # run_if_triggered with omitted task_prompt works cleanly and hits replay cache
    res3 = agent.run_if_triggered(True, context={"symbol": "SPY", "rsi": 28.5, "trend": "up"})
    assert rt.calls == 1
    assert res3.cache_hit is True
    assert res3.payload["gate_triggered"] is True

    # run_batch with context-only dict items works cleanly
    batch_results = mgr.run_batch(
        "standing_analyst",
        [{"context": {"symbol": "SPY", "rsi": 28.5, "trend": "up"}}],
        max_concurrency=2,
    )
    assert len(batch_results) == 1
    assert batch_results[0].cache_hit is True

    # run_together with 2-tuple (name, context_dict) works cleanly
    together = mgr.run_together([("standing_analyst", {"symbol": "SPY", "rsi": 28.5, "trend": "up"})])
    assert together["standing_analyst"].cache_hit is True


def test_parallel_readonly_tools_execute_concurrently_while_mutating_tools_serialize(tmp_path, monkeypatch):
    """Read-only tools run concurrently via ADK's tool thread pool without coarse locking,
    preserving deterministic trace order, while stateful/self.vars tools stay serialized."""
    from google.adk.models.base_llm import BaseLlm
    from google.adk.models.llm_response import LlmResponse
    from google.genai import types as genai_types

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("LUMIBOT_AGENT_REPLAY_CACHE", "0")

    strat = _make_strategy(tmp_path)
    mgr = AgentManager(strat)

    state_lock = threading.Lock()
    ro_in_flight = 0
    ro_max_in_flight = 0
    ro_first_start: float | None = None
    ro_last_end: float | None = None
    mut_in_flight = 0
    mut_max_in_flight = 0

    def _bind_readonly(name: str):
        def _binder(_strategy, _manager):
            def fn(ticker: str) -> dict:
                nonlocal ro_in_flight, ro_max_in_flight, ro_first_start, ro_last_end
                with state_lock:
                    if ro_first_start is None:
                        ro_first_start = time.perf_counter()
                    ro_in_flight += 1
                    ro_max_in_flight = max(ro_max_in_flight, ro_in_flight)
                try:
                    time.sleep(0.08)
                    return {"ok": True, "tool": name, "ticker": ticker}
                finally:
                    with state_lock:
                        ro_in_flight -= 1
                        ro_last_end = time.perf_counter()

            return BoundTool(
                name=name,
                description=f"Read-only tool {name}",
                function=fn,
                source="builtin",
                metadata={"read_only": True, "concurrent_safe": True},
            )

        return ToolDefinition(name=name, description=f"Read-only tool {name}", binder=_binder)

    def _bind_mutating(name: str):
        def _binder(strategy, _manager):
            def fn(key: str, value: int) -> dict:
                nonlocal mut_in_flight, mut_max_in_flight
                with state_lock:
                    mut_in_flight += 1
                    mut_max_in_flight = max(mut_max_in_flight, mut_in_flight)
                try:
                    time.sleep(0.04)
                    # Non-atomic read-modify-write on strategy.vars: safe only if serialized!
                    prev = list(strategy.vars.get("log", []))
                    prev.append((key, value))
                    strategy.vars.set("log", prev)
                    return {"ok": True, "key": key, "value": value}
                finally:
                    with state_lock:
                        mut_in_flight -= 1

            return BoundTool(
                name=name,
                description=f"Stateful tool {name}",
                function=fn,
                source="custom",
                metadata={},
            )

        return ToolDefinition(name=name, description=f"Stateful tool {name}", binder=_binder)

    # Custom BaseLlm that emits 4 read-only calls in turn 1, 3 stateful calls in turn 2, then final text.
    class _ParallelScriptedLlm(BaseLlm):
        turn: int = 0

        async def generate_content_async(self, llm_request, stream: bool = False):
            self.turn += 1
            if self.turn == 1:
                parts = [
                    genai_types.Part.from_function_call(
                        name="market_quote",
                        args={"ticker": sym, "agent_purpose": f"Fetch quote for {sym}"},
                    )
                    for sym in ("AAPL", "MSFT", "NVDA", "AMZN")
                ]
                yield LlmResponse(content=genai_types.Content(role="model", parts=parts))
            elif self.turn == 2:
                parts = [
                    genai_types.Part.from_function_call(
                        name="record_var",
                        args={"key": f"k{i}", "value": i, "agent_purpose": f"Record state {i}"},
                    )
                    for i in range(3)
                ]
                yield LlmResponse(content=genai_types.Content(role="model", parts=parts))
            else:
                yield LlmResponse(
                    content=genai_types.Content(
                        role="model",
                        parts=[genai_types.Part.from_text(text="All parallel reads and serialized writes complete.")],
                    )
                )

    runtime = GoogleADKRuntime()
    monkeypatch.setattr(
        "lumibot.components.agents.runtime._resolve_model_for_adk",
        lambda *_a, **_kw: _ParallelScriptedLlm(model="scripted-parallel"),
    )

    agent = mgr.create(
        name="concurrent_agent",
        system_prompt="Test concurrent reads and serialized writes.",
        model="gemini-4-neon",
        tools=[_bind_readonly("market_quote"), _bind_mutating("record_var")],
        include_builtin_tools=False,
        include_builtin_skills=False,
        _runtime=runtime,
    )

    t0 = time.perf_counter()
    result = agent.run(context={"check": "concurrency"})
    elapsed = time.perf_counter() - t0

    assert result.summary == "All parallel reads and serialized writes complete."
    # Read-only calls MUST overlap concurrently!
    assert ro_max_in_flight >= 2, f"Expected parallel read-only tool overlap >= 2, got {ro_max_in_flight}"
    # Mutating / self.vars tool MUST stay strictly serialized!
    assert mut_max_in_flight == 1, f"Expected stateful tool max_in_flight == 1, got {mut_max_in_flight}"
    # Zero lost updates on strategy.vars!
    assert len(strat.vars["log"]) == 3
    # Deterministic trace ordering: tool_results for turn 1 must match exact emitted ticker order!
    quote_results = [ev.payload for ev in result.tool_results if ev.tool_name == "market_quote"]
    assert [r["ticker"] for r in quote_results] == ["AAPL", "MSFT", "NVDA", "AMZN"]
    # Serial 4x0.08s = 0.32s; concurrent 4-way execution should finish in ~0.08s (well under 0.22s)
    assert ro_first_start is not None and ro_last_end is not None
    ro_elapsed = ro_last_end - ro_first_start
    assert ro_elapsed < 0.22, f"Expected parallel read-only speedup (<0.22s vs 0.32s serial), took {ro_elapsed:.3f}s"


def test_market_historical_prices_serializes_only_when_table_name_is_set(tmp_path):
    """market_historical_prices is concurrent-safe for reads, but serializes when writing a DuckDB table."""
    strat = _make_strategy(tmp_path)
    mgr = AgentManager(strat)

    observed_locks: list[bool] = []

    def fake_hist(symbol: str, table_name: str | None = None):
        # Check whether _shared_state_lock is currently held by this thread (via non-blocking acquire from another thread)
        held_by_caller = False

        def probe():
            nonlocal held_by_caller
            acquired = mgr._shared_state_lock.acquire(blocking=False)
            if acquired:
                mgr._shared_state_lock.release()
                held_by_caller = False
            else:
                held_by_caller = True

        t = threading.Thread(target=probe)
        t.start()
        t.join()
        observed_locks.append(held_by_caller)
        return {"ok": True, "symbol": symbol, "table_name": table_name}

    bound = BoundTool(
        name="market_historical_prices",
        description="Get history",
        function=fake_hist,
        source="builtin",
        metadata={"concurrent_safe": True},
    )
    wrapped = mgr._with_shared_state_lock(bound)
    wrapped.function(symbol="AAPL")
    wrapped.function(symbol="AAPL", table_name="aapl_bars")

    assert observed_locks == [False, True]
