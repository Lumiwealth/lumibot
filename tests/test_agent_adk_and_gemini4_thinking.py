"""Tests for google-adk >= 2.15.1 compatibility and Gemini 3/4/future ThinkingConfig."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from lumibot.components.agents.runtime import (
    GoogleADKRuntime,
    _is_openai_gpt6_model,
    _model_context_limit_tokens,
)


class _FakeThinkingConfig:
    def __init__(self, *, include_thoughts: bool = False):
        self.include_thoughts = include_thoughts


def test_setup_requires_google_adk_2_15_1_or_newer():
    setup_text = (Path(__file__).resolve().parents[1] / "setup.py").read_text(encoding="utf-8")
    assert "google-adk[extensions]>=2.15.1,<3.0.0" in setup_text


@pytest.mark.parametrize(
    "model",
    [
        "gemini-3.1-pro-preview",
        "gemini-3.5-flash",
        "gemini-4-neon",
        "gemini-4-argon",
        "gemini-4.0-pro",
        "google/gemini-4-neon",
        "models/gemini-4-argon",
        "gemini-5-flash",
    ],
)
def test_thinking_planner_enabled_for_gemini_3_4_and_future_models(model):
    genai_types = SimpleNamespace(ThinkingConfig=_FakeThinkingConfig)
    planner = GoogleADKRuntime._maybe_build_gemini_thinking_planner(model, genai_types)
    assert planner is not None, f"Expected BuiltInPlanner for {model!r}"
    assert planner.thinking_config.include_thoughts is True


@pytest.mark.parametrize(
    "model",
    [
        "openai/gpt-6-luna",
        "anthropic/claude-opus-4-6",
        "gemini-2.0-flash",
        "gemini-2.5-flash",
        "gemini-1.5-pro",
        "gemini-decision-1",
        "google/gemini-decision-1",
        "models/gemini-decision-1",
        "gemini-embedding-001",
        "",
        None,
    ],
)
def test_thinking_planner_disabled_for_non_thinking_or_non_gemini_models(model):
    genai_types = SimpleNamespace(ThinkingConfig=_FakeThinkingConfig)
    planner = GoogleADKRuntime._maybe_build_gemini_thinking_planner(model, genai_types)
    assert planner is None, f"Expected None planner for {model!r}"


def test_gemini_4_context_limit_is_registered():
    assert _model_context_limit_tokens("gemini-4-neon") == 1_048_576
    assert _model_context_limit_tokens("gemini-4-argon") == 1_048_576
    assert _model_context_limit_tokens("google/gemini-4-argon") == 1_048_576
    assert _model_context_limit_tokens("models/gemini-4-argon") == 1_048_576


def test_future_model_prefixes_resolve_context_limits_and_providers(monkeypatch):
    from lumibot.components.agents.managed_gateway import _provider_for_model

    monkeypatch.delenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", raising=False)

    # GPT-6 minor releases (gpt-6.2-sol, gpt-6.1-sol, chatgpt/gpt-6.2-sol)
    assert _model_context_limit_tokens("gpt-6.2-sol") == 922_000
    assert _model_context_limit_tokens("openai/gpt-6.2-sol") == 922_000
    assert _model_context_limit_tokens("chatgpt/gpt-6.2-sol") == 922_000
    assert _is_openai_gpt6_model("openai/gpt-6.2-sol") is True
    assert _is_openai_gpt6_model("gpt-6.2-sol") is True
    assert _is_openai_gpt6_model("openai/gpt-60") is False
    assert _model_context_limit_tokens("openai/gpt-60") == 1_000_000

    # Grok-4 minor releases (grok-4.7, xai/grok-4.7, grok-4-fast)
    assert _model_context_limit_tokens("grok-4.7") == 2_000_000
    assert _model_context_limit_tokens("xai/grok-4.7") == 2_000_000
    assert _model_context_limit_tokens("grok-4-fast") == 2_000_000
    assert _model_context_limit_tokens("xai/grok-40") == 1_000_000

    # Gemini-4 and Claude-5 future ids
    assert _model_context_limit_tokens("google/gemini-4-argon") == 1_048_576
    assert _model_context_limit_tokens("anthropic/claude-opus-5-5") == 200_000

    # Managed gateway provider routing for future model names
    assert _provider_for_model("gpt-6.2-sol") == "openai"
    assert _provider_for_model("grok-4.7") == "xai"
    assert _provider_for_model("google/gemini-4-argon") == "google"
    assert _provider_for_model("anthropic/claude-opus-5-5") == "anthropic"


def test_installed_google_adk_exposes_thread_pool_and_builtin_planner():
    from google.adk.agents.run_config import RunConfig, ToolThreadPoolConfig
    from google.adk.planners import BuiltInPlanner

    cfg = RunConfig(max_llm_calls=10, tool_thread_pool_config=ToolThreadPoolConfig(max_workers=4))
    assert cfg.tool_thread_pool_config.max_workers == 4
    assert BuiltInPlanner is not None


def test_market_quote_payload_strips_future_wall_clock_timestamp_in_backtest():
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from lumibot.components.agents.builtins import _market_quote_payload
    from lumibot.entities import Asset, Quote

    sim_dt = datetime(2026, 10, 19, 9, 30, tzinfo=timezone.utc)
    future_wall = datetime(2026, 11, 30, 17, 10, tzinfo=timezone.utc)
    asset = Asset("SPY", Asset.AssetType.STOCK)
    empty_quote = Quote(asset=asset, timestamp=future_wall)
    strategy = SimpleNamespace(is_backtesting=True, get_datetime=lambda: sim_dt)

    payload = _market_quote_payload(strategy, asset, None, None, empty_quote)
    assert payload["available"] is False
    assert payload["timestamp"] is None
    assert payload["datetime"] == sim_dt.isoformat()


def test_managed_gateway_preserves_anthropic_128k_and_clamps_above_200k(monkeypatch):
    import asyncio
    from types import SimpleNamespace
    from google.genai import types
    from lumibot.components.agents.managed_gateway import BotSpotManagedLlm

    seen = {}

    def fake_resolved_inference(self, payload):
        seen.clear()
        seen.update(payload)
        return {
            "model": "claude-opus-5-5",
            "parts": [{"type": "text", "text": "ok"}],
            "usage": {"inputTokens": 10, "outputTokens": 2},
        }

    monkeypatch.setattr(BotSpotManagedLlm, "_resolved_inference", fake_resolved_inference)
    llm = BotSpotManagedLlm(model="anthropic/claude-opus-5-5", reasoning_effort="medium", gateway_url="https://api.botspot.trade/ai-gateway", access_token="test-token")

    async def _run(max_output_tokens):
        req = SimpleNamespace(
            config=SimpleNamespace(max_output_tokens=max_output_tokens, temperature=None, system_instruction="hi", tools=[]),
            contents=[types.Content(role="user", parts=[types.Part(text="hello")])],
            previous_interaction_id=None,
        )
        return [resp async for resp in llm.generate_content_async(req)]

    resps_128k = asyncio.run(_run(128_000))
    assert len(resps_128k) == 1
    assert seen["maxOutputTokens"] == 128_000

    resps_250k = asyncio.run(_run(250_000))
    assert len(resps_250k) == 1
    assert seen["maxOutputTokens"] == 200_000
