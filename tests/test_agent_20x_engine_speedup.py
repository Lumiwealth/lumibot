"""TDD test suite for the LumiBot AI Backtest 20x Engine Speedup.

Covers:
1. Parallel tool-call execution (bounded ThreadPoolExecutor, deterministic order,
   race-free order serialization, mixed read/write wave barriers, batch indicators).
2. Automatic compact Turn-1 State Snapshot injection (<= 400 tokens, benchmark price,
   authoritative completeness guidance, post-wait backtest snapshot).
3. Turn-1 input token reduction to <= 4,500 tokens (scoped stock trader), schema
   compaction, options-group scoping for orders_submit_multileg, scoped skill catalog,
   ChatGPT prompt_cache_key forwarding, compact order responses.
4. Persistent disk Point-in-Time Tool Cache (PITToolCache) with strict as_of /
   sim_date_bucket isolation (zero look-ahead), live bypass, error/mutation bypass,
   and read_document disk persistence.
5. ai_model_arena.py typo fix (anthropic/claude-opus-5-5).
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import tiktoken
from google.adk.models.base_llm import BaseLlm
from google.adk.models.lite_llm import _function_declaration_to_tool_param
from google.adk.models.llm_response import LlmResponse
from google.adk.runners import InMemoryRunner
from google.genai import types as genai_types

from lumibot.components.agents.manager import AgentManager
from lumibot.components.agents.runtime import (
    GoogleADKRuntime,
    RuntimeRequest,
    _agent_toolset_with_purpose,
    _function_tools_with_name_aliases,
    _resolve_model_for_adk,
)
from lumibot.components.agents.schemas import BoundTool, ToolDefinition

ENC_O200K = tiktoken.get_encoding("o200k_base")


class _Vars(dict):
    def set(self, key: str, value: Any) -> None:
        self[key] = value


class _BenchStrategy:
    name = "SpeedupTestStrategy"
    is_backtesting = True
    market = "NASDAQ"

    def __init__(self, *, dt: datetime | None = None, cash: float = 100_000.0, positions: list[Any] | None = None):
        self._dt = dt or datetime(2025, 1, 2, 14, 30, tzinfo=timezone.utc)
        self._cash = cash
        self._portfolio_value = cash
        self._positions = positions or []
        self._orders: list[Any] = []
        self.parameters: dict[str, Any] = {}
        self.vars = _Vars()
        self.broker = SimpleNamespace(
            datetime=self._dt,
            market="NASDAQ",
            is_market_open=lambda: True,
            get_time_to_open=lambda: 0.0,
            get_time_to_close=lambda: 23400.0,
        )
        self.data_source = None
        self.benchmark_asset = SimpleNamespace(symbol="SPY", asset_type="stock")

    def get_datetime(self) -> datetime:
        return self._dt

    def get_cash(self) -> float:
        return self._cash

    def get_portfolio_value(self) -> float:
        return self._portfolio_value

    def get_positions(self, include_cash_positions: bool = True) -> list[Any]:
        return list(self._positions)

    def get_orders(self) -> list[Any]:
        return list(self._orders)

    def get_last_price(self, asset: Any, quote: Any = None, exchange: Any = None) -> float | None:
        sym = str(getattr(asset, "symbol", asset) or "").upper()
        if sym == "SPY":
            return 589.12
        return 100.0

    def log_message(self, *args: Any, **kwargs: Any) -> None:
        return None


class _CapturingLlm(BaseLlm):
    model: str = "capturing-mock"
    captured_request: Any = None

    async def generate_content_async(self, llm_request: Any, stream: bool = False):
        self.captured_request = llm_request
        yield LlmResponse(
            content=genai_types.Content(
                role="model",
                parts=[genai_types.Part(text="RESULT: captured.")],
            )
        )


# ---------------------------------------------------------------------------
# 1. Parallel Tool-Call Execution + Race-Free Order Serialization
# ---------------------------------------------------------------------------


def test_parallel_tool_executor_runs_readonly_batch_concurrently_and_preserves_order():
    from lumibot.components.agents.tool_executor import ParallelToolExecutor, ToolBatchCall

    lock = threading.Lock()
    in_flight = 0
    max_in_flight = 0

    def slow_read(idx: int) -> dict[str, Any]:
        nonlocal in_flight, max_in_flight
        with lock:
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
        try:
            time.sleep(0.06)
            return {"idx": idx, "ok": True}
        finally:
            with lock:
                in_flight -= 1

    executor = ParallelToolExecutor(max_workers=6)
    calls = [
        ToolBatchCall(name="market_quote", fn=slow_read, kwargs={"idx": i}, concurrent_safe=True)
        for i in range(6)
    ]
    t0 = time.perf_counter()
    results = executor.execute_batch(calls)
    elapsed = time.perf_counter() - t0

    assert [r["idx"] for r in results] == [0, 1, 2, 3, 4, 5]
    assert max_in_flight >= 3, f"Expected >= 3 concurrent read-only tools, got {max_in_flight}"
    assert elapsed < 0.22, f"Expected parallel batch < 0.22s (vs 0.36s serial), took {elapsed:.3f}s"


def test_parallel_tool_executor_serializes_order_mutations_and_enforces_wave_barrier():
    from lumibot.components.agents.tool_executor import ParallelToolExecutor, ToolBatchCall

    state_lock = threading.Lock()
    cash = 1000.0
    mut_in_flight = 0
    mut_max_in_flight = 0
    timeline: list[tuple[str, float]] = []

    def read_cash(tag: str) -> dict[str, Any]:
        time.sleep(0.03)
        snap = cash
        with state_lock:
            timeline.append((f"read:{tag}", snap))
        return {"tag": tag, "cash": snap}

    def submit_order(amount: float) -> dict[str, Any]:
        nonlocal cash, mut_in_flight, mut_max_in_flight
        with state_lock:
            mut_in_flight += 1
            mut_max_in_flight = max(mut_max_in_flight, mut_in_flight)
        try:
            current = cash
            time.sleep(0.03)
            cash = current - amount
            with state_lock:
                timeline.append((f"order:{amount}", cash))
            return {"ok": True, "cash_after": cash}
        finally:
            with state_lock:
                mut_in_flight -= 1

    executor = ParallelToolExecutor(max_workers=4)
    calls = [
        ToolBatchCall(name="market_quote", fn=read_cash, kwargs={"tag": "before_1"}, concurrent_safe=True),
        ToolBatchCall(name="market_quote", fn=read_cash, kwargs={"tag": "before_2"}, concurrent_safe=True),
        ToolBatchCall(name="orders_submit_order", fn=submit_order, kwargs={"amount": 250.0}, concurrent_safe=False),
        ToolBatchCall(name="orders_submit_order", fn=submit_order, kwargs={"amount": 150.0}, concurrent_safe=False),
        ToolBatchCall(name="account_portfolio", fn=read_cash, kwargs={"tag": "after_1"}, concurrent_safe=True),
        ToolBatchCall(name="account_positions", fn=read_cash, kwargs={"tag": "after_2"}, concurrent_safe=True),
    ]
    results = executor.execute_batch(calls)

    assert mut_max_in_flight == 1, f"Order mutations MUST serialize, got max_in_flight={mut_max_in_flight}"
    assert cash == pytest.approx(600.0)
    # Deterministic ordering & strict wave barrier: pre-reads see 1000, post-reads see 600!
    assert results[0] == {"tag": "before_1", "cash": 1000.0}
    assert results[1] == {"tag": "before_2", "cash": 1000.0}
    assert results[2] == {"ok": True, "cash_after": 750.0}
    assert results[3] == {"ok": True, "cash_after": 600.0}
    assert results[4] == {"tag": "after_1", "cash": 600.0}
    assert results[5] == {"tag": "after_2", "cash": 600.0}


def test_agent_manager_concurrency_policy_covers_docs_and_risk_while_serializing_orders():
    strat = _BenchStrategy()
    mgr = AgentManager(strat)
    handle = mgr.create(name="trader", allow_trading=True, allow_network=True)
    by_name = {t.name: t for t in handle._ensure_bound_tools()}

    for ro_name in ("lumibot_docs_search", "risk_calculate_stock_quantity", "market_quotes", "web_search"):
        assert mgr._is_concurrent_safe_tool(by_name[ro_name]) is True, f"{ro_name} should be concurrent-safe"

    for ser_name in (
        "orders_submit_order",
        "orders_submit_orders",
        "orders_submit_multileg",
        "orders_cancel_order",
        "orders_modify_order",
        "orders_wait_for_terminal",
    ):
        assert mgr._is_concurrent_safe_tool(by_name[ser_name]) is False, f"{ser_name} must stay serialized"


def test_get_indicators_batch_executes_concurrently_and_preserves_order():
    from lumibot.components.agents.builtins import BuiltinTools

    lock = threading.Lock()
    in_flight = 0
    max_in_flight = 0

    class _SlowIndicators:
        def calculate(self, asset, name, **kwargs):
            nonlocal in_flight, max_in_flight
            with lock:
                in_flight += 1
                max_in_flight = max(max_in_flight, in_flight)
            try:
                time.sleep(0.06)
                return {"indicator": name, "value": 42.0}
            finally:
                with lock:
                    in_flight -= 1

    strat = _BenchStrategy()
    strat.indicators = _SlowIndicators()
    mgr = AgentManager(strat)
    tool = BuiltinTools.indicators.get_indicators().binder(strat, mgr)

    t0 = time.perf_counter()
    res = tool.function(symbol="AAPL", indicators=["rsi", "sma", "ema", "atr"])
    elapsed = time.perf_counter() - t0

    assert res["ok"] is True
    assert [r["indicator"] for r in res["results"]] == ["rsi", "sma", "ema", "atr"]
    assert max_in_flight >= 2, f"Expected parallel indicator execution, got max_in_flight={max_in_flight}"
    assert elapsed < 0.19, f"Expected parallel indicators < 0.19s (vs 0.24s serial), took {elapsed:.3f}s"


# ---------------------------------------------------------------------------
# 2. Automatic Compact Turn-1 State Snapshot Injection (<= 400 tokens)
# ---------------------------------------------------------------------------


def test_turn1_state_snapshot_header_is_compact_under_400_tokens_with_benchmark_and_50_positions():
    positions = [
        SimpleNamespace(
            asset=SimpleNamespace(symbol=f"SYM{i:02d}", asset_type="stock"),
            quantity=10 + i,
            current_price=100.0 + i,
            market_value=(10 + i) * (100.0 + i),
        )
        for i in range(50)
    ]
    strat = _BenchStrategy(cash=12_345.67, positions=positions)
    strat._portfolio_value = 185_000.00
    mgr = AgentManager(strat)
    handle = mgr.create(
        name="trader",
        system_prompt="Rebalance stocks.",
        allow_trading=True,
        allow_network=False,
        exclude_tool_groups=("options", "attention", "fundamentals", "macro", "news"),
    )
    rc = handle._runtime_context()
    assert rc.get("benchmark") == {"symbol": "SPY", "price": 589.12}

    rt = GoogleADKRuntime()
    req = RuntimeRequest(
        agent_name="trader",
        model="chatgpt/gpt-6-luna",
        system_prompt=handle._compose_system_prompt(rc),
        task_prompt=None,
        context={"target_weights": {"NVDA": 0.3}},
        runtime_context=rc,
        memory_state=None,
        memory_notes=[],
        bound_tools=handle._ensure_bound_tools(),
    )
    user_text = rt._build_user_text(req)
    assert user_text.startswith("Turn-1 State Snapshot"), "Turn-1 State Snapshot header must appear first"
    snapshot_section = user_text.split("\n\n", 1)[0]
    snapshot_tokens = len(ENC_O200K.encode(snapshot_section))
    assert snapshot_tokens <= 400, f"Turn-1 State Snapshot exceeded 400 tokens: {snapshot_tokens} tokens"
    assert "$12,345.67" in snapshot_section
    assert "$185,000.00" in snapshot_section
    assert "SPY" in snapshot_section and "589.12" in snapshot_section
    assert "do not re-fetch" in snapshot_section.lower()


def test_orders_wait_for_terminal_in_backtest_embeds_post_fill_account_snapshot():
    from lumibot.components.agents.builtins import BuiltinTools

    strat = _BenchStrategy(cash=75_000.0)
    strat._portfolio_value = 100_000.0
    filled_order = SimpleNamespace(
        identifier="bt_1",
        asset=SimpleNamespace(symbol="AAPL", asset_type="stock"),
        quantity=100.0,
        side="buy",
        order_type="market",
        status="fill",
        time_in_force="day",
        avg_fill_price=250.0,
        is_filled=lambda: True,
        is_canceled=lambda: False,
        is_active=lambda: False,
    )
    strat._positions = [
        SimpleNamespace(asset=SimpleNamespace(symbol="AAPL", asset_type="stock"), quantity=100.0, current_price=250.0),
        SimpleNamespace(asset=SimpleNamespace(symbol="USD", asset_type="forex"), quantity=75_000.0),
    ]
    strat._orders = [filled_order]
    strat.get_order = lambda oid: filled_order if oid == "bt_1" else None
    mgr = AgentManager(strat)
    tool = BuiltinTools.orders.wait_for_terminal().binder(strat, mgr)

    res = tool.function(identifier="bt_1", timeout_seconds=5, poll_interval_seconds=1)
    assert res["all_filled"] is True
    assert "account_snapshot" in res
    snap = res["account_snapshot"]
    assert snap["cash"] == 75_000.0
    assert snap["portfolio_value"] == 100_000.0
    assert snap["positions_complete"] is True
    assert snap["open_orders_complete"] is True
    assert any(p["asset"]["symbol"] == "AAPL" for p in snap["positions"])


# ---------------------------------------------------------------------------
# 3. Turn-1 Input Tokens <= 4,500 + Schema & Prompt Compaction
# ---------------------------------------------------------------------------


def test_scoped_stock_trader_turn1_input_tokens_at_or_below_4500():
    """Real end-to-end ADK Turn-1 payload (system + skills + user + ALL tool schemas) <= 4,500 o200k tokens."""
    strat = _BenchStrategy()
    mgr = AgentManager(strat)
    handle = mgr.create(
        name="portfolio_trader",
        system_prompt=(
            "You manage a US stock portfolio that mirrors target_weights in User Context JSON. "
            "Reconcile holdings, sell removed names first, then buy missing/underweight targets. "
            "Finish with RESULT: <summary>."
        ),
        model="chatgpt/gpt-6-luna",
        reasoning_effort="medium",
        allow_trading=True,
        allow_network=False,
        include_builtin_skills=True,
        exclude_tool_groups=("options", "attention", "fundamentals", "macro", "news"),
    )
    rc = handle._runtime_context()
    effective_prompt = handle._compose_system_prompt(rc)
    bound_tools = handle._ensure_bound_tools()

    # orders_submit_multileg MUST be excluded when options group is excluded!
    assert "orders_submit_multileg" not in {t.name for t in bound_tools}

    rt = GoogleADKRuntime()
    LlmAgentType, InMemoryRunnerType, genai_types_mod, function_tool_type = rt._ensure_adk()
    req = RuntimeRequest(
        agent_name=handle.name,
        model="chatgpt/gpt-6-luna",
        system_prompt=effective_prompt,
        task_prompt=None,
        context={"filing_id": "2024-ANNUAL-BASELINE", "target_weights": {"NVDA": 0.25, "AAPL": 0.25, "MSFT": 0.25, "GOOGL": 0.20}},
        runtime_context=rc,
        memory_state=handle._memory_state(rc),
        memory_notes=handle._memory_prompt_notes(),
        bound_tools=bound_tools,
        include_builtin_skills=True,
    )

    active_ctx: dict[str, Any] = {"agent_name": handle.name, "tool_calls": []}
    tools = _function_tools_with_name_aliases(function_tool_type, req.bound_tools, active_ctx)
    skill_toolset = rt._build_skill_toolset_for_request(req)
    if skill_toolset is not None:
        tools.append(_agent_toolset_with_purpose(skill_toolset, active_ctx))

    capturer = _CapturingLlm()
    agent = LlmAgentType(
        name=req.agent_name,
        model=capturer,
        instruction=rt._instruction_for(req),
        tools=tools,
    )

    async def _run():
        runner = InMemoryRunnerType(agent=agent, app_name="tok-check")
        await runner.session_service.create_session(app_name="tok-check", user_id="u", session_id="s")
        user_text = rt._build_user_text(req)
        async for _ in runner.run_async(
            user_id="u",
            session_id="s",
            new_message=genai_types_mod.Content(role="user", parts=[genai_types_mod.Part(text=user_text)]),
        ):
            pass
        return user_text

    user_text = asyncio.run(_run())
    llm_req = capturer.captured_request
    assert llm_req is not None

    sys_inst = llm_req.config.system_instruction if llm_req.config else ""
    if not isinstance(sys_inst, str):
        sys_inst = json.dumps(sys_inst.model_dump(mode="json"))

    declarations = []
    if llm_req.config and llm_req.config.tools:
        for t in llm_req.config.tools:
            for decl in (t.function_declarations or []):
                declarations.append(decl)

    tool_params = [_function_declaration_to_tool_param(decl) for decl in declarations]
    tools_json = json.dumps(tool_params, sort_keys=True)

    sys_tok = len(ENC_O200K.encode(sys_inst))
    user_tok = len(ENC_O200K.encode(user_text))
    tools_tok = len(ENC_O200K.encode(tools_json))
    total_tok = sys_tok + user_tok + tools_tok

    assert total_tok <= 4_500, (
        f"Scoped stock trader Turn-1 input tokens MUST be <= 4,500; got {total_tok:,} "
        f"(sys={sys_tok:,}, user={user_tok:,}, tools={tools_tok:,} across {len(declarations)} tools)"
    )


def test_chatgpt_plan_llm_receives_prompt_cache_key_for_multiturn_prefix_caching(tmp_path, monkeypatch):
    from lumibot.components.agents import chatgpt_auth as auth

    profile = tmp_path / "run.json"
    monkeypatch.setenv("LUMIBOT_CHATGPT_PROFILE_PATH", str(profile))
    auth.save_private(
        profile,
        {
            "credential_kind": "run",
            "run_id": "synthetic-prompt-cache-test",
            "status": "connected",
            "scopes": [auth.PLAN_SCOPE],
            "access_token": "synthetic-run-token",
            "expires_at": time.time() + 600,
            "model": "gpt-6-luna",
            "limits": {"calls": 2, "input_tokens": 3_000_000, "output_tokens": 300_000},
        },
    )
    model = _resolve_model_for_adk(
        "chatgpt/gpt-6-luna",
        prompt_cache_key="lumibot:trader:abc123",
        reasoning_effort="medium",
    )
    assert model._kwargs.get("prompt_cache_key") == "lumibot:trader:abc123"


def test_orders_submit_orders_teaches_single_top_level_reason_and_compacts_order_response():
    from lumibot.components.agents.builtins import BuiltinTools

    strat = _BenchStrategy()
    mgr = AgentManager(strat)
    tool = BuiltinTools.orders.submit_orders().binder(strat, mgr)
    assert "omit per-item reason" in tool.description.lower() or "applies to all orders" in tool.description.lower()


# ---------------------------------------------------------------------------
# 4. Persistent Disk Point-in-Time Tool Cache (PITToolCache)
# ---------------------------------------------------------------------------


def test_pit_tool_cache_persists_across_instances_and_isolates_sim_dates_strictly(tmp_path):
    from lumibot.components.agents.pit_tool_cache import PITToolCache

    db_path = tmp_path / "pit_tool_cache.sqlite3"
    cache1 = PITToolCache(db_path=db_path)

    payload = {"ok": True, "query": "NVDA earnings", "results": [{"title": "Q4", "published_at": "2025-01-14T12:00:00Z"}]}
    stored = cache1.put(
        tool_name="web_search",
        args=(),
        kwargs={"query": "NVDA earnings", "max_results": 5},
        sim_date_bucket="2025-01-15",
        result=payload,
        as_of=datetime(2025, 1, 15, 14, 30, tzinfo=timezone.utc),
    )
    assert stored is True

    # Reload from fresh instance on disk -> MUST HIT for same sim_date_bucket!
    cache2 = PITToolCache(db_path=db_path)
    hit = cache2.get(
        tool_name="web_search",
        args=(),
        kwargs={"max_results": 5, "query": "NVDA earnings"},  # different key order -> canonical match!
        sim_date_bucket="2025-01-15",
    )
    assert hit == payload

    # Earlier sim_date_bucket MUST MISS (ZERO look-ahead!)
    earlier = cache2.get(
        tool_name="web_search",
        args=(),
        kwargs={"query": "NVDA earnings", "max_results": 5},
        sim_date_bucket="2025-01-14",
    )
    assert earlier is None

    # Later sim_date_bucket MUST MISS (fresh observation!)
    later = cache2.get(
        tool_name="web_search",
        args=(),
        kwargs={"query": "NVDA earnings", "max_results": 5},
        sim_date_bucket="2025-01-16",
    )
    assert later is None


def test_pit_tool_cache_rejects_future_timestamps_and_errors(tmp_path):
    from lumibot.components.agents.pit_tool_cache import PITToolCache

    cache = PITToolCache(db_path=tmp_path / "pit.sqlite3")
    as_of = datetime(2025, 1, 15, 14, 30, tzinfo=timezone.utc)

    # Rejects payload containing timestamp after as_of
    future_payload = {"ok": True, "published_at": "2025-01-20T12:00:00Z", "text": "future"}
    assert cache.put(
        tool_name="web_search",
        args=(),
        kwargs={"query": "future"},
        sim_date_bucket="2025-01-15",
        result=future_payload,
        as_of=as_of,
    ) is False

    # Rejects error payloads
    err_payload = {"ok": False, "tool_error": True, "error": "timeout"}
    assert cache.put(
        tool_name="web_search",
        args=(),
        kwargs={"query": "err"},
        sim_date_bucket="2025-01-15",
        result=err_payload,
        as_of=as_of,
    ) is False


def test_pit_tool_cache_integrates_with_agent_manager_across_runs_and_skips_live_and_post(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("LUMIBOT_AGENT_PIT_TOOL_CACHE", "1")
    monkeypatch.setenv("LUMIBOT_AGENT_TOOL_CACHE", "1")

    call_counts = {"web_search": 0, "http_get": 0, "http_post": 0}

    def fake_web_search(query: str) -> dict[str, Any]:
        call_counts["web_search"] += 1
        return {"ok": True, "query": query, "results": [{"title": "Hit"}]}

    def fake_http_request(method: str, url: str, credential_profile: str | None = None) -> dict[str, Any]:
        if method.upper() == "GET":
            call_counts["http_get"] += 1
        else:
            call_counts["http_post"] += 1
        return {"ok": True, "method": method, "url": url}

    dt = datetime(2025, 2, 10, 14, 30, tzinfo=timezone.utc)

    # First backtest run populates disk PITToolCache
    strat1 = _BenchStrategy(dt=dt)
    mgr1 = AgentManager(strat1)
    ws1 = mgr1._with_tool_result_cache(BoundTool("web_search", "search", fake_web_search))
    http1 = mgr1._with_tool_result_cache(BoundTool("http_request", "http", fake_http_request))

    r1 = ws1.function(query="fed minutes")
    assert r1["results"] == [{"title": "Hit"}]
    assert call_counts["web_search"] == 1

    g1 = http1.function(method="GET", url="https://example.com/report.json")
    assert g1["ok"] is True
    assert call_counts["http_get"] == 1

    # POST must NEVER be cached
    http1.function(method="POST", url="https://example.com/submit")
    http1.function(method="POST", url="https://example.com/submit")
    assert call_counts["http_post"] == 2

    # Second brand-new AgentManager (cold process simulation) on SAME sim date hits disk!
    strat2 = _BenchStrategy(dt=dt)
    mgr2 = AgentManager(strat2)
    ws2 = mgr2._with_tool_result_cache(BoundTool("web_search", "search", fake_web_search))
    http2 = mgr2._with_tool_result_cache(BoundTool("http_request", "http", fake_http_request))

    r2 = ws2.function(query="fed minutes")
    assert r2["results"] == [{"title": "Hit"}]
    assert call_counts["web_search"] == 1, "Second AgentManager on same sim_date must hit disk PITToolCache"

    g2 = http2.function(method="GET", url="https://example.com/report.json")
    assert g2["ok"] is True
    assert call_counts["http_get"] == 1, "GET http_request on same sim_date must hit disk PITToolCache"

    # Credentialed GET must NOT hit disk cache
    http2.function(method="GET", url="https://example.com/report.json", credential_profile="private_key")
    assert call_counts["http_get"] == 2

    # Live mode (is_backtesting=False) must NEVER read or write disk PITToolCache!
    strat_live = _BenchStrategy(dt=dt)
    strat_live.is_backtesting = False
    mgr_live = AgentManager(strat_live)
    ws_live = mgr_live._with_tool_result_cache(BoundTool("web_search", "search", fake_web_search))
    ws_live.function(query="fed minutes")
    assert call_counts["web_search"] == 2, "Live mode must bypass disk PITToolCache"


def test_read_document_uses_disk_pit_cache_in_backtests_and_preserves_cutoff(tmp_path, monkeypatch):
    from lumibot.components.agents.builtins import BuiltinTools
    from lumibot.components.agents.web_tools import WebClient

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("LUMIBOT_AGENT_PIT_TOOL_CACHE", "1")

    http_hits = 0

    def handler(request):
        nonlocal http_hits
        http_hits += 1
        return httpx.Response(200, content=b"<html><body>Annual report: NVDA 30%</body></html>", headers={"content-type": "text/html"})

    dt = datetime(2025, 2, 10, 14, 30, tzinfo=timezone.utc)

    # First fresh strategy fetches over HTTP and saves to disk PITToolCache
    strat1 = _BenchStrategy(dt=dt)
    strat1._agent_web_client = WebClient(transport=httpx.MockTransport(handler), resolver=lambda _h: ["93.184.216.34"])
    mgr1 = AgentManager(strat1)
    rd1 = BuiltinTools.web.read_document().binder(strat1, mgr1)
    res1 = rd1.function(url="https://reports.example.com/2025-q1.html")
    assert res1["ok"] is True
    assert "NVDA 30%" in res1["text"]
    assert http_hits == 1

    # Brand-new strategy & AgentManager on same sim date hits disk cache with 0 HTTP calls!
    strat2 = _BenchStrategy(dt=dt)
    strat2._agent_web_client = WebClient(transport=httpx.MockTransport(handler), resolver=lambda _h: ["93.184.216.34"])
    mgr2 = AgentManager(strat2)
    rd2 = BuiltinTools.web.read_document().binder(strat2, mgr2)
    res2 = rd2.function(url="https://reports.example.com/2025-q1.html")
    assert res2["ok"] is True
    assert "NVDA 30%" in res2["text"]
    assert res2["cache_hit"] is True
    assert http_hits == 1

    # Future available_at cutoff MUST STILL be rejected before reading cache or network!
    res_future = rd2.function(
        url="https://reports.example.com/2025-q1.html",
        available_at="2025-03-01T00:00:00Z",
    )
    assert res_future["ok"] is False
    assert res_future["error"]["code"] == "document_after_cutoff"


# ---------------------------------------------------------------------------
# 5. Model Arena Typo Fix
# ---------------------------------------------------------------------------


def test_ai_model_arena_uses_valid_claude_opus_5_5_hyphen_slug():
    from lumibot.example_strategies import ai_model_arena

    assert "anthropic/claude-opus-5-5" in ai_model_arena.ARENA_MODELS
    assert "anthropic/claude-opus-5.5" not in ai_model_arena.ARENA_MODELS
    source = Path(ai_model_arena.__file__).read_text(encoding="utf-8")
    assert "claude-opus-5.5" not in source


def test_replay_cached_side_effects_flushes_pending_backtest_fills_on_wait_for_terminal():
    from lumibot.components.agents.schemas import AgentRunResult, AgentTraceEvent

    timeline: list[str] = []

    strat = _BenchStrategy()
    strat.broker.process_pending_orders = lambda strategy=None: timeline.append("flush_pending")
    strat._apply_pending_backtest_trade_events = lambda: timeline.append("apply_events")

    def fake_submit(symbol: str) -> dict[str, Any]:
        timeline.append(f"submit:{symbol}")
        return {"ok": True, "symbol": symbol}

    submit_tool = ToolDefinition(
        name="orders_submit_order",
        description="submit",
        binder=lambda s, m: BoundTool(
            name="orders_submit_order",
            description="submit",
            function=fake_submit,
            metadata={"replay_on_cache": True},
        ),
    )

    mgr = AgentManager(strat)
    handle = mgr.create(name="trader", tools=[submit_tool], include_builtin_tools=False, include_builtin_skills=False)
    cached_result = AgentRunResult(
        summary="Rebalanced.",
        model="chatgpt/gpt-6-luna",
        cache_hit=True,
        cache_key="k1",
        events=[
            AgentTraceEvent(kind="tool_call", tool_name="orders_submit_order", payload={"symbol": "NVDA"}),
            AgentTraceEvent(kind="tool_call", tool_name="orders_wait_for_terminal", payload={"identifier": "bt_1"}),
            AgentTraceEvent(kind="tool_call", tool_name="orders_submit_order", payload={"symbol": "GOOGL"}),
            AgentTraceEvent(kind="tool_call", tool_name="orders_wait_for_terminal", payload={"identifier": "bt_2"}),
        ],
    )
    handle._replay_cached_side_effects(cached_result)
    assert timeline == [
        "submit:NVDA",
        "flush_pending",
        "apply_events",
        "submit:GOOGL",
        "flush_pending",
        "apply_events",
    ]
