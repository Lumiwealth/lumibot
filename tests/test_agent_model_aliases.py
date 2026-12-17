"""Model families, aliases and retired model names.

Why this exists: providers retire model names every few months. A bot that
names "gemini-3-pro-preview" or "claude-opus-4-6" stops working the day the
provider removes it. These tests cover the three ways LumiBot keeps such a bot
running or tells its owner exactly what to change:

1. A managed AI gateway may resolve a name to a different current model. The
   strategy accepts whatever model the gateway resolves instead of checking it
   against a list that goes stale.
2. With the user's own provider key, a family alias ("gemini-pro",
   "claude-opus", "gpt") resolves to the current model id from one small,
   overridable table.
3. When a provider rejects a retired model name, the error names the model and
   the fix.
"""

from __future__ import annotations

import asyncio
import json
import logging
import types as python_types

import pytest
from google.genai import types

from lumibot.components.agents import model_aliases
from lumibot.components.agents.managed_gateway import BotSpotManagedLlm, ManagedAiGatewayError


def _request():
    return python_types.SimpleNamespace(
        config=types.GenerateContentConfig(system_instruction="Follow the rules", max_output_tokens=64),
        contents=[types.Content(role="user", parts=[types.Part(text="Analyze SPY")])],
    )


def _run_calls(model, count=1):
    async def run():
        for _ in range(count):
            _ = [item async for item in model.generate_content_async(_request())]

    asyncio.run(run())


def _text(**extra):
    return {"parts": [{"type": "text", "text": "done"}], **extra}


# --- 1. Gateway-resolved models are accepted, recorded and logged once ---------------------


@pytest.mark.parametrize(
    ("family", "resolved"),
    [
        ("google/gemini-neon", "gemini-4-neon"),
        ("anthropic/haiku", "claude-haiku-5-5"),
        ("google/gemini-some-future-family", "gemini-9-future"),
    ],
)
def test_gateway_family_unknown_to_lumibot_is_accepted_and_pinned(family, resolved):
    calls = []

    def post(url, token, payload):
        calls.append(payload["model"])
        return 200, _text(resolvedModel=resolved)

    model = BotSpotManagedLlm(model=family, gateway_url="https://gateway.example.test",
                             access_token="fixture", post=post)
    _run_calls(model, 2)
    assert calls == [family, resolved]
    assert model.resolved_model == resolved


def test_retired_exact_model_substitution_is_accepted_recorded_and_logged_once(caplog):
    substitution = {
        "requestedModel": "gemini-3-pro-preview",
        "resolvedModel": "gemini-4-argon",
        "family": "google/gemini-pro",
        "reason": "retired",
    }
    calls = []

    def post(url, token, payload):
        calls.append(payload["model"])
        return 200, _text(model="gemini-4-argon", modelSubstitution=substitution)

    model = BotSpotManagedLlm(model="gemini-3-pro-preview", gateway_url="https://gateway.example.test",
                             access_token="fixture", post=post)
    with caplog.at_level(logging.WARNING, logger="lumibot.components.agents.managed_gateway"):
        _run_calls(model, 3)
    # A substitution is re-resolved on every call, never pinned by the client.
    assert calls == ["gemini-3-pro-preview"] * 3
    assert model.model_substitution == substitution
    notes = [r for r in caplog.records if "gemini-3-pro-preview" in r.getMessage()]
    assert len(notes) == 1
    assert "gemini-4-argon" in notes[0].getMessage()


def test_pinned_model_later_substituted_by_gateway_keeps_running():
    bodies = iter([
        _text(resolvedModel="gemini-4-argon"),
        _text(modelSubstitution={"requestedModel": "gemini-4-argon", "resolvedModel": "gemini-5-argon",
                                 "family": "google/gemini-pro", "reason": "retired"}),
    ])
    model = BotSpotManagedLlm(model="google/gemini-pro", gateway_url="https://gateway.example.test",
                             access_token="fixture", post=lambda *_: (200, next(bodies)))
    _run_calls(model, 2)
    assert model.model_substitution["resolvedModel"] == "gemini-5-argon"


def test_gateway_moving_a_family_to_a_new_model_mid_run_is_accepted(caplog):
    resolutions = iter(["gemini-4-argon", "gemini-5-argon"])
    model = BotSpotManagedLlm(model="google/gemini-pro", gateway_url="https://gateway.example.test",
                             access_token="fixture",
                             post=lambda *_: (200, _text(resolvedModel=next(resolutions))))
    with caplog.at_level(logging.WARNING, logger="lumibot.components.agents.managed_gateway"):
        _run_calls(model, 2)
    assert model.resolved_model == "gemini-5-argon"
    assert any("gemini-5-argon" in r.getMessage() for r in caplog.records)


@pytest.mark.parametrize("resolved", ["openai/gpt-6-luna", "claude-opus-5-5", "google/gemini-pro", 123, ""])
def test_gateway_resolution_from_another_provider_or_malformed_is_still_rejected(resolved):
    model = BotSpotManagedLlm(model="gemini-4-argon", gateway_url="https://gateway.example.test",
                             access_token="fixture", post=lambda *_: (200, _text(resolvedModel=resolved)))
    with pytest.raises(ManagedAiGatewayError, match="model resolution"):
        _run_calls(model)


# --- 2. Family aliases for the user's own provider key ------------------------------------


@pytest.fixture(autouse=True)
def _clean_alias_overrides(monkeypatch):
    monkeypatch.delenv("LUMIBOT_MODEL_ALIASES", raising=False)
    model_aliases.set_model_aliases(None)
    yield
    model_aliases.set_model_aliases(None)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("gemini-pro", "gemini-4-argon"),
        ("google/gemini-pro", "gemini-4-argon"),
        ("gemini", "gemini-4-argon"),
        ("gemini-flash", "gemini-3.8-flash"),
        ("google/gemini-neon", "gemini-4-neon"),
        ("claude-opus", "anthropic/claude-opus-5-5"),
        ("anthropic/opus", "anthropic/claude-opus-5-5"),
        ("Anthropic/Claude-Opus", "anthropic/claude-opus-5-5"),
        ("claude", "anthropic/claude-sonnet-5-5"),
        ("anthropic/haiku", "anthropic/claude-haiku-5-5"),
        ("gpt", "openai/gpt-6-luna"),
        ("openai/gpt", "openai/gpt-6-luna"),
        ("grok", "xai/grok-4.7"),
    ],
)
def test_family_alias_resolves_to_current_model_id(name, expected):
    assert model_aliases.resolve_model_alias(name) == expected


@pytest.mark.parametrize("exact", ["gemini-4-argon", "anthropic/claude-opus-4-6", "openai/gpt-6-luna",
                                   "chatgpt/gpt-6-luna", "cerebras/llama-4", "my-custom-model"])
def test_exact_model_ids_are_never_rewritten(exact):
    assert model_aliases.resolve_model_alias(exact) == exact
    assert not model_aliases.is_model_alias(exact)


def test_user_can_override_an_alias_with_env_json(monkeypatch):
    monkeypatch.setenv("LUMIBOT_MODEL_ALIASES", json.dumps({"claude-opus": "anthropic/claude-opus-6-0",
                                                            "my-fast": "gemini-3.8-flash"}))
    assert model_aliases.resolve_model_alias("claude-opus") == "anthropic/claude-opus-6-0"
    assert model_aliases.resolve_model_alias("anthropic/opus") == "anthropic/claude-opus-5-5"
    assert model_aliases.resolve_model_alias("my-fast") == "gemini-3.8-flash"


def test_user_can_override_an_alias_in_code():
    model_aliases.set_model_aliases({"gemini-pro": "gemini-5-argon"})
    assert model_aliases.resolve_model_alias("google/gemini-pro") == "gemini-5-argon"


def test_bad_override_json_fails_loudly(monkeypatch):
    monkeypatch.setenv("LUMIBOT_MODEL_ALIASES", "not json")
    with pytest.raises(ValueError, match="LUMIBOT_MODEL_ALIASES"):
        model_aliases.resolve_model_alias("gpt")


def test_alias_provider_is_known_for_bare_aliases():
    from lumibot.components.agents.managed_gateway import _provider_for_model

    assert _provider_for_model("gpt") == "openai"
    assert _provider_for_model("claude-opus") == "anthropic"
    assert _provider_for_model("grok") == "xai"


def _clear_keys(monkeypatch):
    for name in ("GEMINI_API_KEY", "GOOGLE_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "XAI_API_KEY",
                 "GROK_API_KEY", "LUMIBOT_AI_GATEWAY_URL", "LUMIBOT_AI_GATEWAY_TOKEN"):
        monkeypatch.delenv(name, raising=False)


def test_own_gemini_key_sends_current_model_id_not_the_alias(monkeypatch):
    from lumibot.components.agents.runtime import _resolve_model_for_adk

    _clear_keys(monkeypatch)
    monkeypatch.setenv("GEMINI_API_KEY", "fixture-key")
    assert _resolve_model_for_adk("gemini-pro") == "gemini-4-argon"
    assert _resolve_model_for_adk("google/gemini-pro") == "gemini-4-argon"


def test_own_anthropic_key_routes_family_name_to_exact_model(monkeypatch):
    from lumibot.components.agents.runtime import _resolve_model_for_adk

    _clear_keys(monkeypatch)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fixture-key")
    resolved = _resolve_model_for_adk("anthropic/opus")
    assert getattr(resolved, "model", None) == "anthropic/claude-opus-5-5"


def test_managed_gateway_receives_provider_qualified_alias(monkeypatch):
    from lumibot.components.agents.runtime import _resolve_model_for_adk

    _clear_keys(monkeypatch)
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "fixture")
    resolved = _resolve_model_for_adk("gpt")
    assert isinstance(resolved, BotSpotManagedLlm)
    assert resolved.model == "openai/gpt"


# --- 3. A retired model name gives an error that names the fix ---------------------------


class NotFoundError(Exception):
    status_code = 404


def test_provider_rejecting_a_retired_model_names_the_model_and_the_fix(monkeypatch):
    from lumibot.components.agents.runtime import AgentModelUnavailableError, GoogleADKRuntime, RuntimeRequest

    async def fail(self, request):
        raise NotFoundError("models/gemini-3-pro-preview is not found for API version v1beta")

    monkeypatch.setattr(GoogleADKRuntime, "_run_async", fail)
    runtime = GoogleADKRuntime.__new__(GoogleADKRuntime)
    request = RuntimeRequest.__new__(RuntimeRequest)
    request.model = "gemini-3-pro-preview"
    monkeypatch.setattr(GoogleADKRuntime, "_max_attempts_for_request", lambda self, r: 1)
    monkeypatch.setattr(GoogleADKRuntime, "_run_timeout_seconds_for_request", lambda self, r: None)
    with pytest.raises(AgentModelUnavailableError) as exc_info:
        runtime.run(request)
    message = str(exc_info.value)
    assert "gemini-3-pro-preview" in message
    assert "gemini-pro" in message
    assert exc_info.value.code == "model_unavailable"
    assert isinstance(exc_info.value.__cause__, NotFoundError)


def test_model_unavailable_is_not_retried():
    from lumibot.components.agents.runtime import AgentModelUnavailableError, _classify_agent_error

    assert _classify_agent_error(AgentModelUnavailableError("x", model="m")) == "config"


def test_model_aliases_are_documented_and_findable():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    page = (root / "docsrc" / "agents_models.rst").read_text(encoding="utf-8")
    for alias in model_aliases.DEFAULT_MODEL_ALIASES["google"]:
        assert f"``{alias}``" in page
    assert "LUMIBOT_MODEL_ALIASES" in page and "AgentModelUnavailableError" in page
    assert "agents_models" in (root / "docsrc" / "agents.rst").read_text(encoding="utf-8")
    assert "agents_models.html" in (root / "llms.txt").read_text(encoding="utf-8")
    assert "LUMIBOT_MODEL_ALIASES" in (root / "docsrc" / "environment_variables.rst").read_text(encoding="utf-8")


def test_other_not_found_errors_are_left_alone():
    from lumibot.components.agents.runtime import _model_unavailable_error

    assert _model_unavailable_error("gemini-4-argon", NotFoundError("tool endpoint /quotes not found")) is None
    assert _model_unavailable_error("gemini-4-argon", ValueError("model gemini-4-argon not found")) is None
