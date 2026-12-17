"""Regression tests for Turn-1 token/schema compaction, tool-group scoping, and per-tool response bounding."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from google.adk.models.lite_llm import _function_declaration_to_tool_param
from google.adk.tools.function_tool import FunctionTool

from lumibot.components.agents.manager import (
    BROWSER_TOOL_NAMES,
    NETWORK_TOOL_NAMES,
    AgentManager,
)
from lumibot.components.agents.runtime import (
    DEFAULT_MAX_TOOL_RESULT_CHARS,
    GoogleADKRuntime,
    RuntimeRequest,
    _bound_tool_result_payload,
    _compact_json_schema,
    _function_tools_with_name_aliases,
    _wrap_agent_tool_callable,
)
from lumibot.components.agents.schemas import BoundTool
from lumibot.components.agents.skills import load_builtin_skills


class _Vars(dict):
    def set(self, key, value):
        self[key] = value


class _Strategy:
    name = "CompactTokenTestStrategy"
    is_backtesting = True
    market = "NASDAQ"
    parameters = {}

    def __init__(self) -> None:
        self.vars = _Vars()
        self.broker = None
        self.data_source = None

    def get_datetime(self):
        return datetime(2026, 3, 15, 14, 30, tzinfo=timezone.utc)

    def get_cash(self):
        return 100_000.0

    def get_portfolio_value(self):
        return 100_000.0

    def get_positions(self, include_cash_positions: bool = True):
        return []

    def get_orders(self):
        return []

    def log_message(self, *args, **kwargs):
        return None


def test_compact_json_schema_flattens_nullable_unions_and_preserves_title_property():
    raw = {
        "title": "notify_userParams",
        "type": "object",
        "required": ["title", "message", "agent_purpose"],
        "properties": {
            "title": {"title": "Title", "type": "string"},
            "message": {"title": "Message", "type": "string"},
            "limit_price": {
                "title": "Limit Price",
                "anyOf": [{"type": "number"}, {"type": "null"}],
                "default": None,
            },
            "asset_type": {
                "title": "Asset Type",
                "type": "string",
                "enum": ["stock", "option"],
                "default": "stock",
            },
            "symbols": {
                "title": "Symbols",
                "anyOf": [
                    {"type": "array", "items": {"type": "string"}},
                    {"type": "string"},
                    {"type": "null"},
                ],
                "default": None,
            },
            "agent_purpose": {"title": "Agent Purpose", "type": "string"},
        },
    }
    compacted = _compact_json_schema(raw)

    assert "title" not in compacted
    # A property literally named "title" MUST be preserved!
    assert compacted["properties"]["title"] == {"type": "string"}
    assert compacted["properties"]["limit_price"] == {"type": "number"}
    assert compacted["properties"]["asset_type"] == {
        "type": "string",
        "enum": ["stock", "option"],
        "default": "stock",
    }
    assert compacted["properties"]["symbols"] == {
        "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}]
    }
    assert compacted["required"] == ["title", "message", "agent_purpose"]


def test_turn1_tool_declarations_and_instructions_stay_compact():
    strategy = _Strategy()
    handle = AgentManager(strategy).create(
        name="trader",
        system_prompt="Manage a stock portfolio.",
        allow_trading=True,
        allow_network=True,
    )
    bound_tools = handle._ensure_bound_tools()
    function_tools = _function_tools_with_name_aliases(FunctionTool, bound_tools, {})
    tool_params = [_function_declaration_to_tool_param(ft._get_declaration()) for ft in function_tools]
    serialized = json.dumps(tool_params, sort_keys=True)

    # Before our compaction, 67 built-in tools (allow_network=True) exceeded 105,000 chars.
    assert len(serialized) < 55_000, f"Tool declarations regressed to {len(serialized):,} chars"
    # The repeated 226-char per-tool agent_purpose paragraph must not be duplicated on every tool.
    assert "Agent-only argument agent_purpose:" not in serialized

    # The shared agent_purpose contract is still declared once in runtime instructions.
    rt = GoogleADKRuntime()
    req = RuntimeRequest(
        agent_name="trader",
        model="openai/gpt-6-luna",
        system_prompt="Manage a stock portfolio.",
        task_prompt=None,
        context=None,
        runtime_context=handle._runtime_context(),
        memory_state=None,
        memory_notes=[],
        bound_tools=bound_tools,
    )
    inst = rt._instruction_for(req)
    assert "agent_purpose" in inst
    assert "Available tools:" in inst


def test_allow_browser_false_omits_browser_tools_while_keeping_web_tools():
    agent = AgentManager(_Strategy()).create(
        name="web_researcher",
        allow_trading=False,
        allow_network=True,
        allow_browser=False,
    )
    tool_names = {tool.name for tool in agent._ensure_bound_tools()}

    assert agent.allow_network is True
    assert agent.allow_browser is False
    assert {"http_request", "read_document", "rss_fetch", "web_search"}.issubset(tool_names)
    assert not (tool_names & BROWSER_TOOL_NAMES)


def test_allow_network_true_default_still_includes_browser_tools():
    agent = AgentManager(_Strategy()).create(
        name="full_network",
        allow_trading=False,
        allow_network=True,
    )
    tool_names = {tool.name for tool in agent._ensure_bound_tools()}

    assert agent.allow_browser is True
    assert NETWORK_TOOL_NAMES.issubset(tool_names)


def test_exclude_tool_groups_removes_irrelevant_heavy_groups_and_keeps_explicit_tools():
    def custom_helper(query: str) -> dict:
        return {"ok": True, "query": query}

    agent = AgentManager(_Strategy()).create(
        name="equity_trader",
        allow_trading=True,
        allow_network=True,
        allow_browser=False,
        exclude_tool_groups=("options", "attention", "fundamentals"),
        tools=[custom_helper],
    )
    tool_names = {tool.name for tool in agent._ensure_bound_tools()}

    assert "custom_helper" in tool_names
    assert "orders_submit_order" in tool_names
    assert "market_quotes" in tool_names
    assert "read_document" in tool_names
    assert not any(name.startswith("options_") for name in tool_names)
    assert not any(name.startswith("attention_") for name in tool_names)
    assert not any(name.startswith("browser_") for name in tool_names)
    assert "get_income_statement" not in tool_names
    assert "get_filings" not in tool_names


def test_exclude_tool_groups_rejects_unknown_group_name():
    with pytest.raises(ValueError, match="Unknown exclude_tool_groups"):
        AgentManager(_Strategy()).create(
            name="bad_groups",
            exclude_tool_groups=("nonexistent_group",),
        )


def test_bound_tool_result_leaves_normal_and_exempt_payloads_untouched():
    small_rows = {"ok": True, "rows": [{"id": i, "v": i * 2} for i in range(100)]}
    assert _bound_tool_result_payload("duckdb_query", small_rows) is small_rows

    huge_skill = {"ok": True, "instructions": "S" * 120_000}
    assert _bound_tool_result_payload("load_skill", huge_skill) is huge_skill

    huge_positions = {"ok": True, "positions": [{"symbol": f"S{i}", "qty": i} for i in range(4_000)]}
    assert _bound_tool_result_payload("account_positions", huge_positions) is huge_positions


def test_bound_tool_result_truncates_oversized_historical_bars_with_duckdb_hint():
    huge_bars = {
        "ok": True,
        "datetime": "2026-03-15T14:30:00+00:00",
        "symbols_available": [f"SYM{i}" for i in range(60)],
        "symbols_missing": [],
        "bars_by_symbol": {
            f"SYM{i}": [
                {
                    "datetime": f"2026-01-{(day % 28) + 1:02d}T16:00:00-05:00",
                    "open": 100.0 + day,
                    "high": 102.0 + day,
                    "low": 99.0 + day,
                    "close": 101.0 + day,
                    "volume": 1_000_000 + day,
                }
                for day in range(80)
            ]
            for i in range(60)
        },
    }
    raw_len = len(json.dumps(huge_bars))
    assert raw_len > 400_000

    bounded = _bound_tool_result_payload("market_historical_prices", huge_bars)
    bounded_json = json.dumps(bounded, ensure_ascii=False, default=str)

    assert bounded["lumibot_response_truncated"] is True
    assert bounded["original_chars"] == raw_len
    assert len(bounded_json) <= DEFAULT_MAX_TOOL_RESULT_CHARS
    assert bounded["ok"] is True
    assert "table_name" in bounded["truncation_hint"]
    assert "duckdb_query" in bounded["truncation_hint"]


def test_bound_tool_result_preserves_head_and_tail_on_oversized_lists_and_text():
    oversized_text = {"ok": True, "url": "https://example.com/report", "body": "HEAD_MARKER " + ("A" * 200_000) + " TAIL_MARKER"}
    bounded_text = _bound_tool_result_payload("http_request", oversized_text, max_chars=8_000)
    assert bounded_text["lumibot_response_truncated"] is True
    assert len(json.dumps(bounded_text)) <= 8_000
    assert "HEAD_MARKER" in bounded_text["body"]
    assert "TAIL_MARKER" in bounded_text["body"]

    oversized_list = {"ok": True, "rows": [{"idx": i, "note": "row-payload-" + ("x" * 200)} for i in range(400)]}
    bounded_list = _bound_tool_result_payload("duckdb_query", oversized_list, max_chars=8_000)
    assert bounded_list["lumibot_response_truncated"] is True
    assert len(json.dumps(bounded_list)) <= 8_000
    assert bounded_list["rows"][0]["idx"] == 0
    assert bounded_list["rows"][-1]["idx"] == 399
    assert any(isinstance(row, dict) and "_lumibot_omitted_items" in row for row in bounded_list["rows"])


def test_wrap_agent_tool_callable_enforces_response_bounding_after_coverage_tracking():
    def giant_quotes():
        return {
            "quotes": [
                {"available": True, "asset": {"symbol": f"T{i}", "asset_type": "stock"}, "blob": "Z" * 1_500}
                for i in range(60)
            ]
        }

    tool = BoundTool(name="market_quotes", description="Giant quotes", function=giant_quotes)
    ctx: dict = {"tool_calls": []}
    result = _wrap_agent_tool_callable(tool, ctx)(agent_purpose="Read current portfolio quotes for sizing.")

    assert result["lumibot_response_truncated"] is True
    assert len(json.dumps(result)) <= DEFAULT_MAX_TOOL_RESULT_CHARS
    # Coverage recorded all 60 assets BEFORE response bounding compacted the payload!
    assert len(ctx["tool_calls"][-1]["market_coverage"]) == 60


def test_fast_ai_strategies_skill_teaches_pure_python_gate_first_without_provider_mixing():
    skill = next(s for s in load_builtin_skills() if s.name == "fast-ai-strategies")
    text = skill.instructions
    assert "Pure-Python Pre-LLM Gate" in text
    assert "zero provider mixing" in text
    assert "run_if_triggered" in text
    assert "self.agents.decide()" in text
    assert "allow_browser=False" in text
    assert "exclude_tool_groups" in text


def test_runtime_context_compacts_recent_orders_and_recent_trades():
    strategy = _Strategy()
    order = SimpleNamespace(
        identifier="bt_1",
        asset=SimpleNamespace(symbol="AAPL", asset_type="stock"),
        quantity=100,
        side="buy",
        order_type="market",
        status="fill",
        avg_fill_price=248.93,
        decision_journal={
            "decision_id": "decision_abc123",
            "action_id": "action_xyz",
            "reason_preview": "Verbose multi-paragraph order essay " * 40,
        },
    )
    strategy.get_orders = lambda: [order]
    strategy.broker = SimpleNamespace(
        _trade_event_log_columns=[
            "time",
            "symbol",
            "side",
            "status",
            "asset.expiration",
            "asset.strike",
            "decision.decision_id",
            "decision.reason_sha256",
            "decision.action_id",
        ],
        _trade_event_log_rows=[
            [
                datetime(2025, 1, 2, 14, 30, tzinfo=timezone.utc),
                "AAPL",
                "buy",
                "fill",
                None,
                None,
                "decision_abc123",
                "deadbeef" * 8,
                "action_xyz",
            ]
        ],
    )

    handle = AgentManager(strategy).create(name="trader", allow_trading=True)
    rc = handle._runtime_context()

    assert len(rc["recent_orders"]) == 1
    assert "decision_journal" not in rc["recent_orders"][0]
    assert rc["recent_orders"][0]["decision_id"] == "decision_abc123"

    assert len(rc["recent_trades"]) == 1
    trade = rc["recent_trades"][0]
    assert trade["symbol"] == "AAPL"
    assert trade["decision.decision_id"] == "decision_abc123"
    assert "asset.expiration" not in trade
    assert "asset.strike" not in trade
    assert "decision.reason_sha256" not in trade
    assert "decision.action_id" not in trade


def test_replay_cache_key_ignores_ephemeral_decision_uuids_across_replayed_runs(tmp_path, monkeypatch):
    from lumibot.components.agents.replay_cache import AgentReplayCache

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    cache = AgentReplayCache()
    strategy = _Strategy()
    handle = AgentManager(strategy).create(name="trader", allow_trading=True)
    rc1 = handle._runtime_context()
    rc1["recent_orders"] = [
        {"identifier": "bt_1", "symbol": "AAPL", "quantity": 99.0, "status": "fill", "decision_id": "decision_run1_aaa"}
    ]
    rc1["recent_trades"] = [
        {"identifier": "bt_1", "symbol": "AAPL", "status": "fill", "decision.decision_id": "decision_run1_aaa"}
    ]
    rc2 = handle._runtime_context()
    rc2["recent_orders"] = [
        {"identifier": "bt_1", "symbol": "AAPL", "quantity": 99.0, "status": "fill", "decision_id": "decision_run2_bbb"}
    ]
    rc2["recent_trades"] = [
        {"identifier": "bt_1", "symbol": "AAPL", "status": "fill", "decision.decision_id": "decision_run2_bbb"}
    ]

    p1 = handle._cache_payload(
        task_prompt=None,
        context={"filing_id": "PTR-2"},
        model="chatgpt/gpt-6-luna",
        runtime_context=rc1,
        memory_state={},
        effective_system_prompt="sys",
        base_system_prompt="base",
        builtin_skill_fingerprint="fp",
        reasoning_effort="medium",
    )
    p2 = handle._cache_payload(
        task_prompt=None,
        context={"filing_id": "PTR-2"},
        model="chatgpt/gpt-6-luna",
        runtime_context=rc2,
        memory_state={},
        effective_system_prompt="sys",
        base_system_prompt="base",
        builtin_skill_fingerprint="fp",
        reasoning_effort="medium",
    )

    assert cache.compute_key(p1) == cache.compute_key(p2)

    # Real economic changes (like a different filled quantity) MUST still bust the cache key.
    rc2["recent_orders"][0]["quantity"] = 50.0
    p3 = handle._cache_payload(
        task_prompt=None,
        context={"filing_id": "PTR-2"},
        model="chatgpt/gpt-6-luna",
        runtime_context=rc2,
        memory_state={},
        effective_system_prompt="sys",
        base_system_prompt="base",
        builtin_skill_fingerprint="fp",
        reasoning_effort="medium",
    )
    assert cache.compute_key(p1) != cache.compute_key(p3)


def test_orders_wait_for_terminal_replays_on_cache_so_sell_then_buy_fills_stay_deterministic():
    strategy = _Strategy()
    manager = AgentManager(strategy)
    handle = manager.create(
        name="rebalance_trader",
        system_prompt="Rebalance portfolio.",
        default_model="chatgpt/gpt-6-luna",
    )
    bound_tools = {tool.name: tool for tool in handle._ensure_bound_tools()}
    assert "orders_wait_for_terminal" in bound_tools
    assert bound_tools["orders_wait_for_terminal"].metadata.get("replay_on_cache") is True



