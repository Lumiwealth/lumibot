import os
import sys
import types
import asyncio
from uuid import UUID

import pytest

from lumibot.components.agents.runtime import (
    GoogleADKRuntime,
    RuntimeRequest,
    _aggregate_usage_metadata,
    _resolve_model_for_adk,
    _strip_thought_parts_from_litellm_request,
    _sync_together_api_key_alias,
    _sync_xai_api_key_alias,
    _classify_agent_error,
    _model_context_limit_tokens,
    _model_context_string_limit_chars,
    _tool_name_space_aliases,
    _function_tools_with_name_aliases,
    _is_provider_safe_function_name,
    _normalize_tool_name_typo,
    _wrap_tool_callable,
)
from lumibot.components.agents.schemas import BoundTool
from lumibot.components.agents.managed_gateway import BotSpotManagedLlm, managed_gateway_available_for


def test_grok_api_key_alias_populates_xai_api_key(monkeypatch):
    monkeypatch.delenv("XAI_API_KEY", raising=False)
    monkeypatch.setenv("GROK_API_KEY", "grok-test-key")

    _sync_xai_api_key_alias()

    assert os.environ["XAI_API_KEY"] == "grok-test-key"


def test_xai_api_key_wins_over_grok_alias(monkeypatch):
    monkeypatch.setenv("XAI_API_KEY", "xai-test-key")
    monkeypatch.setenv("GROK_API_KEY", "grok-test-key")

    _sync_xai_api_key_alias()

    assert os.environ["XAI_API_KEY"] == "xai-test-key"


def test_native_gemini_model_does_not_mutate_google_api_key(monkeypatch):
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    monkeypatch.setenv("GEMINI_API_KEY", "gemini-test-key")

    resolved = _resolve_model_for_adk("gemini-3.1-flash-lite-preview")

    assert resolved == "gemini-3.1-flash-lite-preview"
    assert "GOOGLE_API_KEY" not in os.environ


def test_managed_family_never_falls_back_to_direct_provider_or_ignores_byok(monkeypatch):
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "managed-token")
    monkeypatch.setenv("GEMINI_API_KEY", "personal-test-key")
    # Changed 2026-12-12: with a personal key a family name resolves to the
    # newest model of the family the provider lists (model_families) and goes
    # to the provider directly; it still never falls back to the managed gateway.
    from lumibot.components.agents import model_families

    monkeypatch.setattr(
        model_families, "_default_fetch", lambda url, headers: {"models": [{"name": "models/gemini-4-neon"}]}
    )
    assert _resolve_model_for_adk("google/gemini-neon") == "gemini-4-neon"
    monkeypatch.delenv("GEMINI_API_KEY")
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    assert isinstance(_resolve_model_for_adk("google/gemini-neon"), BotSpotManagedLlm)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_TOKEN")
    assert not isinstance(_resolve_model_for_adk("google/gemini-neon"), BotSpotManagedLlm)


@pytest.mark.parametrize(
    ("model", "key_name"),
    [
        ("gemini-3.1-flash-lite", "GEMINI_API_KEY"),
        ("openai/gpt-5.6-luna", "OPENAI_API_KEY"),
        ("anthropic/claude-sonnet-5", "ANTHROPIC_API_KEY"),
        ("xai/grok-4.5", "XAI_API_KEY"),
    ],
)
def test_byok_always_wins_over_managed_gateway(monkeypatch, model, key_name):
    for name in (
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "XAI_API_KEY",
        "GROK_API_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(key_name, "customer-key")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "managed-token")

    assert not managed_gateway_available_for(model)
    result = _resolve_model_for_adk(model)
    assert not isinstance(result, BotSpotManagedLlm)


def test_missing_byok_uses_managed_gateway_without_exposing_token(monkeypatch):
    for name in (
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "XAI_API_KEY",
        "GROK_API_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "managed-token")

    result = _resolve_model_for_adk("gemini-3.1-flash-lite")

    assert isinstance(result, BotSpotManagedLlm)
    assert "managed-token" not in repr(result)


@pytest.mark.parametrize(
    "configured,expected", [(0, None), (12.5, 12.5)], ids=["disabled", "finite"]
)
def test_managed_gateway_honors_model_request_timeout(monkeypatch, configured, expected):
    """The runtime's timeout must reach the real default HTTP transport."""
    from lumibot.components.agents import managed_gateway

    for name in ("GEMINI_API_KEY", "GOOGLE_API_KEY", "OPENAI_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "managed-test-token")
    observed = []

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return b'{"parts":[{"type":"text","text":"Done."}]}'

    def open_response(_request, *, timeout):
        observed.append(timeout)
        return Response()

    monkeypatch.setattr(managed_gateway.urllib.request, "urlopen", open_response)
    model = _resolve_model_for_adk(
        "openai/gpt-5.4-mini", model_request_timeout_seconds=configured
    )

    async def collect():
        return [response async for response in model.generate_content_async(
            types.SimpleNamespace(config=None, contents=[])
        )]

    responses = asyncio.run(collect())
    assert responses[0].content.parts[0].text == "Done."
    assert observed == [expected]


def test_invalid_byok_cannot_fall_back_to_managed_gateway(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "invalid-customer-key")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "managed-token")

    assert not managed_gateway_available_for("openai/gpt-5.6-luna")


def test_together_api_key_alias_populates_litellm_key(monkeypatch):
    monkeypatch.delenv("TOGETHERAI_API_KEY", raising=False)
    monkeypatch.setenv("TOGETHER_API_KEY", "together-test-key")

    _sync_together_api_key_alias()

    assert os.environ["TOGETHERAI_API_KEY"] == "together-test-key"


def test_together_litellm_key_populates_sdk_key(monkeypatch):
    monkeypatch.delenv("TOGETHER_API_KEY", raising=False)
    monkeypatch.setenv("TOGETHERAI_API_KEY", "togetherai-test-key")

    _sync_together_api_key_alias()

    assert os.environ["TOGETHER_API_KEY"] == "togetherai-test-key"


def test_together_litellm_key_wins_over_sdk_alias(monkeypatch):
    monkeypatch.setenv("TOGETHER_API_KEY", "together-test-key")
    monkeypatch.setenv("TOGETHERAI_API_KEY", "togetherai-test-key")

    _sync_together_api_key_alias()

    assert os.environ["TOGETHERAI_API_KEY"] == "togetherai-test-key"
    assert os.environ["TOGETHER_API_KEY"] == "together-test-key"


def test_model_context_registry_has_conservative_default(monkeypatch):
    monkeypatch.delenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", raising=False)
    monkeypatch.delenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_STRING_LIMIT_CHARS", raising=False)

    assert _model_context_limit_tokens("unknown-provider/future-model") == 1_000_000
    assert _model_context_string_limit_chars("unknown-provider/future-model") == 20_000


def test_model_context_registry_uses_known_provider_overrides(monkeypatch):
    monkeypatch.delenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", raising=False)

    assert _model_context_limit_tokens("gemini-3.1-flash-lite") == 1_048_576
    assert _model_context_limit_tokens("openai/gpt-4.1-mini") == 1_047_576
    assert _model_context_limit_tokens("openai/gpt-6-luna") == 922_000
    assert _model_context_limit_tokens("anthropic/claude-sonnet-4-6") == 200_000
    assert _model_context_limit_tokens("xai/grok-4.20-0309-reasoning") == 2_000_000


def test_model_context_registry_default_can_be_overridden(monkeypatch):
    monkeypatch.setenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", "750000")
    monkeypatch.setenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_STRING_LIMIT_CHARS", "12000")

    assert _model_context_limit_tokens("unknown-provider/future-model") == 750_000
    assert _model_context_string_limit_chars("unknown-provider/future-model") == 12_000
    assert _model_context_limit_tokens("gemini-3.1-flash-lite") == 1_048_576


def test_wrapped_tool_does_not_block_repeated_calls():
    calls = {"count": 0}

    def sample_tool():
        calls["count"] += 1
        return {"value": calls["count"]}

    tool = BoundTool(name="sample_tool", description="sample", function=sample_tool)
    wrapped = _wrap_tool_callable(tool)

    assert wrapped()["value"] == 1
    assert wrapped()["value"] == 2
    assert calls["count"] == 2


def test_tool_name_space_aliases_cover_common_llm_typos():
    aliases = _tool_name_space_aliases("options_find_expiration")
    assert "options_find_ expiration" in aliases
    assert "options_ find_expiration" in aliases


def test_normalize_tool_name_typo_collapses_space_after_underscore():
    assert _normalize_tool_name_typo("options_find_ expiration") == "options_find_expiration"
    assert _normalize_tool_name_typo("options_ find_expiration") == "options_find_expiration"
    assert _is_provider_safe_function_name("options_find_expiration")
    assert not _is_provider_safe_function_name("options_find_ expiration")


def test_function_tools_register_only_provider_safe_canonical_names():
    """Gemini rejects function_declarations names that contain spaces (400)."""

    def sample_tool(symbol: str = "SPY"):
        return {"symbol": symbol}

    bound = BoundTool(name="options_find_expiration", description="find expiration", function=sample_tool)

    class FakeFunctionTool:
        def __init__(self, fn):
            self.fn = fn
            self.name = fn.__name__

    tools = _function_tools_with_name_aliases(FakeFunctionTool, [bound], None)
    names = {tool.name for tool in tools}
    assert names == {"options_find_expiration"}
    assert "options_find_ expiration" not in names
    assert tools[0].fn(symbol="QQQ", agent_purpose="Verify the selected underlying's listed expiration.")["symbol"] == "QQQ"


def test_wrapped_tool_coerces_uuid_payloads_before_provider_serialization():
    order_id = UUID("65616ce1-92f4-4634-af48-a88c296bc0e9")

    def sample_tool():
        return {
            "order": {
                "identifier": order_id,
                "nested": [order_id],
            }
        }

    tool = BoundTool(name="sample_tool", description="sample", function=sample_tool)
    wrapped = _wrap_tool_callable(tool)
    result = wrapped()

    assert result["order"]["identifier"] == str(order_id)
    assert result["order"]["nested"] == [str(order_id)]


def test_json_serialization_errors_are_not_retried_as_transient():
    assert _classify_agent_error(TypeError("Object of type UUID is not JSON serializable")) == "config"


def test_mutating_order_tools_disable_whole_run_retries_by_default(monkeypatch):
    monkeypatch.delenv("LUMIBOT_AGENT_MAX_RUN_ATTEMPTS", raising=False)
    request = RuntimeRequest(
        agent_name="pm",
        model="gemini-3.5-flash",
        system_prompt="trade",
        task_prompt="",
        context=None,
        runtime_context={"mode": "live"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[
            BoundTool(name="orders_submit_order", description="submit", function=lambda: {"ok": True}),
        ],
    )

    assert GoogleADKRuntime._max_attempts_for_request(request) == 1


def test_aggregate_usage_metadata_sums_multiple_provider_events():
    usage = _aggregate_usage_metadata(
        [
            {"prompt_token_count": 5571, "candidates_token_count": 482, "total_token_count": 6053},
            {
                "prompt_token_count": 14145,
                "candidates_token_count": 237,
                "total_token_count": 14382,
                "cached_content_token_count": 5760,
            },
            {
                "prompt_token_count": 16323,
                "candidates_token_count": 93,
                "total_token_count": 16416,
                "cached_content_token_count": 13952,
            },
        ]
    )

    assert usage["prompt_token_count"] == 36039
    assert usage["candidates_token_count"] == 812
    assert usage["total_token_count"] == 36851
    assert usage["cached_content_token_count"] == 19712
    assert usage["aggregated_usage_event_count"] == 3


def test_openai_model_forwards_prompt_cache_key_and_24h_retention(monkeypatch):
    created: dict[str, object] = {}

    class FakeLiteLlm:
        def __init__(self, **kwargs):
            created.update(kwargs)

    fake_module = types.ModuleType("google.adk.models.lite_llm")
    fake_module.LiteLlm = FakeLiteLlm
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_module)

    result = _resolve_model_for_adk("openai/gpt-5.4-mini", prompt_cache_key="stable-prefix-key")

    assert isinstance(result, FakeLiteLlm)
    assert created["model"] == "openai/gpt-5.4-mini"
    assert created["prompt_cache_key"] == "stable-prefix-key"
    assert created["prompt_cache_retention"] == "24h"


def test_gpt6_luna_forwards_reasoning_effort_and_routes_to_responses_api(monkeypatch):
    import litellm

    created: dict[str, object] = {}

    class FakeLiteLlm:
        def __init__(self, **kwargs):
            created.update(kwargs)

    fake_module = types.ModuleType("google.adk.models.lite_llm")
    fake_module.LiteLlm = FakeLiteLlm
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_module)

    result = _resolve_model_for_adk(
        "openai/gpt-6-luna", prompt_cache_key="stable-prefix-key", reasoning_effort="high"
    )

    assert isinstance(result, FakeLiteLlm)
    assert created["model"] == "openai/gpt-6-luna"
    assert created["reasoning_effort"] == "high"
    assert "reasoning_effort" in created["allowed_openai_params"]
    info = litellm.get_model_info("openai/gpt-6-luna")
    assert info["mode"] == "responses"
    assert info["supports_function_calling"] is True
    assert info["input_cost_per_token"] == 0.10e-6
    assert info["output_cost_per_token"] == 0.50e-6


def test_reasoning_effort_is_not_forwarded_when_unset(monkeypatch):
    created: dict[str, object] = {}

    class FakeLiteLlm:
        def __init__(self, **kwargs):
            created.update(kwargs)

    fake_module = types.ModuleType("google.adk.models.lite_llm")
    fake_module.LiteLlm = FakeLiteLlm
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_module)

    _resolve_model_for_adk("openai/gpt-5.4-mini")

    assert "reasoning_effort" not in created


def test_litellm_model_forwards_model_request_timeout(monkeypatch):
    created: dict[str, object] = {}

    class FakeLiteLlm:
        def __init__(self, **kwargs):
            created.update(kwargs)

    fake_module = types.ModuleType("google.adk.models.lite_llm")
    fake_module.LiteLlm = FakeLiteLlm
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_module)

    result = _resolve_model_for_adk(
        "openai/gpt-5.4-mini",
        prompt_cache_key="stable-prefix-key",
        model_request_timeout_seconds=12.5,
    )

    assert isinstance(result, FakeLiteLlm)
    assert created["model"] == "openai/gpt-5.4-mini"
    assert created["timeout"] == 12.5
    assert created["prompt_cache_key"] == "stable-prefix-key"


def test_xai_model_forwards_grok_conversation_cache_header(monkeypatch):
    created: dict[str, object] = {}

    class FakeLiteLlm:
        def __init__(self, **kwargs):
            created.update(kwargs)

    fake_module = types.ModuleType("google.adk.models.lite_llm")
    fake_module.LiteLlm = FakeLiteLlm
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_module)

    result = _resolve_model_for_adk("xai/grok-4.20-0309-reasoning", prompt_cache_key="stable-prefix-key")

    assert isinstance(result, FakeLiteLlm)
    assert created["model"] == "xai/grok-4.20-0309-reasoning"
    assert created["headers"] == {"x-grok-conv-id": "stable-prefix-key"}


def test_new_provider_models_route_through_litellm(monkeypatch):
    created: list[dict[str, object]] = []

    class FakeLiteLlm:
        def __init__(self, **kwargs):
            self.kwargs = dict(kwargs)
            created.append(self.kwargs)

    fake_module = types.ModuleType("google.adk.models.lite_llm")
    fake_module.LiteLlm = FakeLiteLlm
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_module)
    monkeypatch.setenv("TOGETHER_API_KEY", "together-test-key")
    monkeypatch.delenv("TOGETHERAI_API_KEY", raising=False)

    models = [
        "deepseek/deepseek-v4-flash",
        "deepseek/deepseek-v4-pro",
        "together_ai/deepseek-ai/DeepSeek-V4-Pro",
        "together_ai/moonshotai/Kimi-K2.6",
        "cerebras/gpt-oss-120b",
        "cerebras/zai-glm-4.7",
    ]

    results = [_resolve_model_for_adk(model, prompt_cache_key="stable-prefix-key") for model in models]

    assert all(isinstance(result, FakeLiteLlm) for result in results)
    assert [kwargs["model"] for kwargs in created] == models
    assert os.environ["TOGETHERAI_API_KEY"] == "together-test-key"
    assert all("prompt_cache_key" not in kwargs for kwargs in created)


def test_cerebras_model_uses_reasoning_content_sanitizing_wrapper(monkeypatch):
    class FakeLiteLlm:
        def __init__(self, **kwargs):
            self.kwargs = dict(kwargs)

    fake_module = types.ModuleType("google.adk.models.lite_llm")
    fake_module.LiteLlm = FakeLiteLlm
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_module)

    result = _resolve_model_for_adk("cerebras/gpt-oss-120b")

    assert isinstance(result, FakeLiteLlm)
    assert result.__class__ is not FakeLiteLlm
    assert result.kwargs["model"] == "cerebras/gpt-oss-120b"


def test_strip_thought_parts_from_litellm_request_preserves_normal_parts():
    class Part:
        def __init__(self, text: str, thought: bool = False):
            self.text = text
            self.thought = thought

    class Content:
        def __init__(self, role: str, parts: list[Part]):
            self.role = role
            self.parts = parts

        def model_copy(self, update):
            return Content(self.role, update["parts"])

    request = types.SimpleNamespace(
        contents=[
            Content("model", [Part("private reasoning", thought=True), Part("visible answer")]),
            Content("user", [Part("question")]),
        ]
    )

    _strip_thought_parts_from_litellm_request(request)

    assert [[part.text for part in content.parts] for content in request.contents] == [["visible answer"], ["question"]]


def test_runtime_prompt_only_names_available_tools():
    runtime = GoogleADKRuntime()
    bound_tools = [
        BoundTool(
            name="account_positions",
            description="Positions",
            function=lambda: {},
        ),
        BoundTool(
            name="get_indicator",
            description="Indicator",
            function=lambda: {},
        ),
    ]
    request = RuntimeRequest(
        agent_name="researcher",
        model="deepseek/deepseek-v4-flash",
        system_prompt="System prompt",
        task_prompt=None,
        context=None,
        runtime_context=None,
        memory_state={"open_theses": [{"symbol": "TQQQ", "text": "Momentum holds."}]},
        memory_notes=[],
        bound_tools=bound_tools,
    )

    instruction = runtime._instruction_for(request)
    user_text = runtime._build_user_text(request)

    assert "account_positions, get_indicator" in instruction
    assert "Available Tools JSON" in user_text
    assert "Lumibot Memory State JSON" in user_text
    assert "Momentum holds." in user_text
    assert "list_fred_series" not in user_text
    assert "alpaca_news" not in user_text
    assert "Specifically, include calls" not in user_text
    assert "Do not call every available data category by default" in user_text


def test_runtime_enforces_agent_run_timeout(monkeypatch):
    runtime = GoogleADKRuntime()

    async def never_finishes(_request):
        await asyncio.sleep(10)

    monkeypatch.setattr(runtime, "_run_async", never_finishes)
    monkeypatch.setenv("LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS", "0.01")
    monkeypatch.setenv("LUMIBOT_AGENT_MAX_RUN_ATTEMPTS", "1")

    request = RuntimeRequest(
        agent_name="researcher",
        model="gemini-3.5-flash",
        system_prompt="System prompt",
        task_prompt="Do work",
        context=None,
        runtime_context={"mode": "backtesting"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[],
    )

    with pytest.raises(TimeoutError, match="Agent run exceeded 0.01s timeout"):
        runtime.run(request)


def test_runtime_default_agent_run_timeout_is_30_minutes(monkeypatch):
    monkeypatch.delenv("LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS", raising=False)
    request = RuntimeRequest(
        agent_name="researcher",
        model="gemini-3.5-flash",
        system_prompt="System prompt",
        task_prompt="Do work",
        context=None,
        runtime_context={"mode": "backtesting"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[],
    )

    assert GoogleADKRuntime._run_timeout_seconds_for_request(request) == 1800.0


def test_runtime_default_model_request_timeout_is_10_minutes(monkeypatch):
    monkeypatch.delenv("LUMIBOT_AGENT_MODEL_REQUEST_TIMEOUT_SECONDS", raising=False)
    request = RuntimeRequest(
        agent_name="researcher",
        model="gemini-3.5-flash",
        system_prompt="System prompt",
        task_prompt="Do work",
        context=None,
        runtime_context={"mode": "backtesting"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[],
    )

    assert GoogleADKRuntime._model_request_timeout_seconds_for_request(request) == 600.0


def test_runtime_model_request_timeout_can_be_configured_on_request():
    request = RuntimeRequest(
        agent_name="researcher",
        model="gemini-3.5-flash",
        system_prompt="System prompt",
        task_prompt="Do work",
        context=None,
        runtime_context={"mode": "backtesting"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[],
        model_request_timeout_seconds=42,
    )

    assert GoogleADKRuntime._model_request_timeout_seconds_for_request(request) == 42.0


def test_gemini_generate_content_config_sets_http_timeout_in_milliseconds(monkeypatch):
    monkeypatch.delenv("LUMIBOT_AGENT_MODEL_REQUEST_TIMEOUT_SECONDS", raising=False)
    from google.genai import types as genai_types

    request = RuntimeRequest(
        agent_name="researcher",
        model="gemini-3.5-flash",
        system_prompt="System prompt",
        task_prompt="Do work",
        context=None,
        runtime_context={"mode": "backtesting"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[],
        model_request_timeout_seconds=12.25,
    )

    config_kwargs = GoogleADKRuntime._generate_content_config_kwargs_for_request(request, genai_types)

    assert config_kwargs["http_options"].timeout == 12250
    assert genai_types.GenerateContentConfig(**config_kwargs).http_options.timeout == 12250


def test_gemini_native_path_uses_plain_model_id_for_implicit_or_adk_context_cache():
    # Gemini stays on ADK's native path. Provider prompt-cache routing kwargs are
    # only for LiteLLM providers; Gemini implicit caching and ADK explicit
    # ContextCacheConfig are configured outside the LiteLLM wrapper.
    assert _resolve_model_for_adk("gemini-3.1-pro-preview", prompt_cache_key="stable-prefix-key") == "gemini-3.1-pro-preview"


# Customer investigation (2026-10-06): every agent call sent max_output_tokens=65535
# whatever the model, so a strategy on openai/gpt-4o (16,384 output tokens max)
# asked for four times what the model can produce. Rob (2026-10-07): do not set an
# output length by default; let the model answer as long as it needs. Send one only
# when the provider requires it (Anthropic requires max_tokens), and then use that
# model's real limit. A customer may still set one; it is capped at the real limit.
def _output_token_request(model: str, max_output_tokens: int | None = None) -> RuntimeRequest:
    return RuntimeRequest(
        agent_name="researcher",
        model=model,
        system_prompt="System prompt",
        task_prompt="Do work",
        context=None,
        runtime_context={"mode": "backtesting"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[],
        max_output_tokens=max_output_tokens,
    )


@pytest.mark.parametrize("model", ["openai/gpt-4o", "openai/gpt-6-luna", "gemini-3.5-flash", "xai/grok-4"])
def test_no_output_length_is_sent_by_default(model):
    from google.genai import types as genai_types

    config = GoogleADKRuntime._generate_content_config_kwargs_for_request(
        _output_token_request(model), genai_types
    )

    assert "max_output_tokens" not in config


def test_anthropic_default_uses_the_model_real_output_limit():
    from google.genai import types as genai_types

    config = GoogleADKRuntime._generate_content_config_kwargs_for_request(
        _output_token_request("anthropic/claude-sonnet-4-5"), genai_types
    )

    # Anthropic requires max_tokens; send the model's real limit, not a small default.
    assert config["max_output_tokens"] == 64_000


def test_explicit_max_output_tokens_is_capped_at_the_model_output_limit():
    from google.genai import types as genai_types

    config = GoogleADKRuntime._generate_content_config_kwargs_for_request(
        _output_token_request("openai/gpt-4o", max_output_tokens=100_000), genai_types
    )

    assert config["max_output_tokens"] == 16_384


def test_explicit_max_output_tokens_below_the_limit_is_sent_unchanged():
    from google.genai import types as genai_types

    config = GoogleADKRuntime._generate_content_config_kwargs_for_request(
        _output_token_request("gemini-3.5-flash", max_output_tokens=2_000), genai_types
    )

    assert config["max_output_tokens"] == 2_000


@pytest.mark.parametrize("model", ["chatgpt/gpt-6-luna"])
def test_chatgpt_model_metadata_uses_local_limits_without_provider_login(monkeypatch, model):
    from lumibot.components.agents import runtime

    monkeypatch.setattr(runtime, "_MODEL_OUTPUT_LIMIT_CACHE", {})
    looked_up = []

    def metadata_lookup(name):
        looked_up.append(name)
        raise ValueError("Unknown model metadata")

    monkeypatch.setattr("litellm.get_model_info", metadata_lookup)
    limit = runtime._model_max_output_tokens(model)

    assert limit == runtime._OPENAI_GPT6_MODEL_INFO[model.split("/", 1)[1]]["max_output_tokens"]
    assert looked_up == []


@pytest.mark.parametrize("model", ["chatgpt/unknown-model", "chatgpt/gpt-6-sol"])
def test_chatgpt_unknown_model_metadata_normalizes_provider_without_inventing_limit(monkeypatch, model):
    from lumibot.components.agents import runtime

    monkeypatch.setattr(runtime, "_MODEL_OUTPUT_LIMIT_CACHE", {})
    looked_up = []

    def metadata_lookup(name):
        looked_up.append(name)
        raise ValueError("Unknown model metadata")

    monkeypatch.setattr("litellm.get_model_info", metadata_lookup)

    # Models absent from the local limit table must keep unknown limits honest.
    assert runtime._model_max_output_tokens(model) is None
    assert looked_up == ["openai/" + model.split("/", 1)[1]]


@pytest.mark.parametrize("model", ["openai/unknown-model", "gemini/unknown-model"])
def test_model_metadata_preserves_other_provider_identifiers(monkeypatch, model):
    from lumibot.components.agents import runtime

    monkeypatch.setattr(runtime, "_MODEL_OUTPUT_LIMIT_CACHE", {})
    looked_up = []

    def metadata_lookup(name):
        looked_up.append(name)
        raise ValueError("Unknown model metadata")

    monkeypatch.setattr("litellm.get_model_info", metadata_lookup)

    assert runtime._model_max_output_tokens(model) is None
    assert looked_up == [model]
