"""Model families: a strategy names a family and always runs its newest model.

Why this exists: providers ship a new model id for every version and retire old
ones. A bot that names "gpt-6.2-astra" or "claude-fable-5-1" should keep running
the newest Astra or Fable without anyone editing it, and a wrong name should stop
with one clear sentence. There is no built-in model table: the newest model comes
from the provider's own free models list.

1. With your own provider key, LumiBot reads the provider's model list and picks
   the newest model of the named family.
2. With a managed AI gateway, the name is sent as written and the gateway
   resolves it; LumiBot accepts any exact id from the same provider.
3. When a provider rejects a retired model name, the error names the family to use.
"""

from __future__ import annotations

import asyncio
import logging
import types as python_types

import pytest
from google.genai import types

from lumibot.components.agents import model_families
from lumibot.components.agents.managed_gateway import BotSpotManagedLlm, ManagedAiGatewayError

# What the providers' free list endpoints return (shapes from their docs).
OPENAI_LIST = {"data": [{"id": "gpt-6-luna"}, {"id": "gpt-6.2-astra"}, {"id": "gpt-6.3-astra"},
                        {"id": "gpt-6.2-sol"}, {"id": "gpt-6.3-astra-mini"}]}
ANTHROPIC_LIST = {"data": [{"id": "claude-fable-5-2"}, {"id": "claude-fable-5-1"},
                           {"id": "claude-opus-5-5"}, {"id": "claude-opus-5"}]}
GOOGLE_LIST = {"models": [{"name": "models/gemini-4-neon"}, {"name": "models/gemini-4-carbon"},
                          {"name": "models/gemini-3.8-flash"}, {"name": "models/gemini-3.5-flash-lite"},
                          {"name": "models/gemini-flash-latest"}]}
LISTS = {"openai": OPENAI_LIST, "anthropic": ANTHROPIC_LIST, "google": GOOGLE_LIST,
         "xai": {"data": [{"id": "grok-4.6"}, {"id": "grok-4.7"}]}}


def _lists(provider):
    return model_families.parse_model_list(LISTS[provider])


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    model_families.clear_model_list_cache()
    model_families.set_model_family_renames(None)
    monkeypatch.delenv("LUMIBOT_MODEL_FAMILY_RENAMES", raising=False)
    yield
    model_families.clear_model_list_cache()
    model_families.set_model_family_renames(None)


# --- 1. Own key: newest model of the family from the provider list -------------------------


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("openai/astra", "openai/gpt-6.3-astra"),
        ("openai/gpt-6.2-astra", "openai/gpt-6.3-astra"),  # a version never pins you
        ("gpt-6-astra", "openai/gpt-6.3-astra"),
        ("openai/luna", "openai/gpt-6-luna"),
        ("anthropic/fable", "anthropic/claude-fable-5-2"),
        ("claude-fable-5-1", "anthropic/claude-fable-5-2"),
        ("anthropic/opus", "anthropic/claude-opus-5-5"),
        ("gemini-neon", "gemini-4-neon"),
        ("google/gemini-flash", "gemini-3.8-flash"),
        ("gemini-flash-lite", "gemini-3.5-flash-lite"),
        ("gemini-4-argon", "gemini-4-carbon"),  # Google: Argon routes to Carbon
        ("grok", "xai/grok-4.7"),
        ("xai/grok-4.5", "xai/grok-4.7"),
    ],
)
def test_family_or_version_resolves_to_newest_listed_model(name, expected):
    assert model_families.resolve_model_family(name, list_models=_lists) == expected


@pytest.mark.parametrize("name", ["openai/soul", "gemini-pro", "anthropic/claude", "openai/gpt"])
def test_unknown_family_stops_with_a_clear_error(name):
    with pytest.raises(model_families.ModelNotFoundError, match=f"Model {name} does not exist. Change the model name."):
        model_families.resolve_model_family(name, list_models=_lists)


def test_unreadable_list_sends_the_name_unchanged():
    assert model_families.resolve_model_family("openai/gpt-6.2-astra", list_models=lambda p: None) == (
        "openai/gpt-6.2-astra"
    )


def test_unknown_provider_is_left_alone():
    assert model_families.resolve_model_family("together_ai/meta-llama-4", list_models=_lists) == (
        "together_ai/meta-llama-4"
    )


def test_renames_can_be_added_without_a_release(monkeypatch):
    monkeypatch.setenv("LUMIBOT_MODEL_FAMILY_RENAMES", '{"google": {"pro": "carbon"}}')
    assert model_families.resolve_model_family("gemini-pro", list_models=_lists) == "gemini-4-carbon"
    monkeypatch.delenv("LUMIBOT_MODEL_FAMILY_RENAMES")
    model_families.set_model_family_renames({"openai": {"soul": "astra"}})
    assert model_families.resolve_model_family("openai/soul", list_models=_lists) == "openai/gpt-6.3-astra"


def test_bad_rename_json_fails_loudly(monkeypatch):
    monkeypatch.setenv("LUMIBOT_MODEL_FAMILY_RENAMES", "not json")
    with pytest.raises(ValueError, match="LUMIBOT_MODEL_FAMILY_RENAMES"):
        model_families.resolve_model_family("openai/astra", list_models=_lists)


def test_versions_compare_as_numbers():
    assert model_families.newest_in_family("openai", "astra", ["gpt-6.9-astra", "gpt-6.10-astra"]) == "gpt-6.10-astra"
    assert model_families.newest_in_family("anthropic", "opus", ["claude-opus-5", "claude-opus-5-5"]) == "claude-opus-5-5"


def test_provider_list_is_read_once_a_day_and_survives_a_failure(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "fixture-key")
    calls = []
    state = {"fail": False}

    def fetch(url, headers):
        calls.append((url, headers))
        if state["fail"]:
            raise OSError("down")
        return OPENAI_LIST

    first = model_families.list_provider_models("openai", fetch=fetch, now=0)
    assert "gpt-6.3-astra" in first
    assert calls[0][0] == "https://api.openai.com/v1/models"
    assert calls[0][1]["Authorization"] == "Bearer fixture-key"
    assert model_families.list_provider_models("openai", fetch=fetch, now=60) == first
    assert len(calls) == 1
    state["fail"] = True
    later = model_families.MODEL_LIST_TTL_SECONDS + 1
    assert model_families.list_provider_models("openai", fetch=fetch, now=later) == first
    assert len(calls) == 2


def test_no_key_means_no_list(monkeypatch):
    for name in ("OPENAI_API_KEY",):
        monkeypatch.delenv(name, raising=False)
    assert model_families.list_provider_models("openai", fetch=lambda *a: OPENAI_LIST) is None


def test_family_display_names():
    assert model_families.family_display_name("google", "neon") == "Gemini Neon"
    assert model_families.family_display_name("openai", "astra") == "Astra"
    assert model_families.family_display_name("anthropic", "fable") == "Claude Fable"


# --- Runtime wiring -----------------------------------------------------------------------


def _clear_keys(monkeypatch):
    for name in ("GEMINI_API_KEY", "GOOGLE_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "XAI_API_KEY",
                 "GROK_API_KEY", "LUMIBOT_AI_GATEWAY_URL", "LUMIBOT_AI_GATEWAY_TOKEN"):
        monkeypatch.delenv(name, raising=False)


def test_own_gemini_key_runs_newest_model_of_the_family(monkeypatch):
    from lumibot.components.agents.runtime import _resolve_model_for_adk

    _clear_keys(monkeypatch)
    monkeypatch.setenv("GEMINI_API_KEY", "fixture-key")
    monkeypatch.setattr(model_families, "_default_fetch", lambda url, headers: GOOGLE_LIST)
    assert _resolve_model_for_adk("gemini-neon") == "gemini-4-neon"
    assert _resolve_model_for_adk("google/gemini-4-argon") == "gemini-4-carbon"


def test_own_anthropic_key_routes_family_name_to_newest_model(monkeypatch):
    from lumibot.components.agents.runtime import _resolve_model_for_adk

    _clear_keys(monkeypatch)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fixture-key")
    monkeypatch.setattr(model_families, "_default_fetch", lambda url, headers: ANTHROPIC_LIST)
    resolved = _resolve_model_for_adk("anthropic/fable")
    assert getattr(resolved, "model", None) == "anthropic/claude-fable-5-2"


def test_managed_gateway_receives_the_name_as_written(monkeypatch):
    from lumibot.components.agents.runtime import _resolve_model_for_adk

    _clear_keys(monkeypatch)
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "fixture")
    resolved = _resolve_model_for_adk("openai/astra")
    assert isinstance(resolved, BotSpotManagedLlm)
    assert resolved.model == "openai/astra"


# --- 2. Managed gateway resolutions ------------------------------------------------------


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


def test_gateway_moving_a_family_to_a_newer_model_is_accepted(caplog):
    resolutions = iter(["gpt-6.2-astra", "gpt-6.3-astra"])
    model = BotSpotManagedLlm(model="openai/astra", gateway_url="https://gateway.example.test",
                             access_token="fixture",
                             post=lambda *_: (200, _text(resolvedModel=next(resolutions))))
    with caplog.at_level(logging.WARNING, logger="lumibot.components.agents.managed_gateway"):
        _run_calls(model, 2)
    assert model.resolved_model == "gpt-6.3-astra"


@pytest.mark.parametrize("resolved", ["openai/gpt-6-luna", "claude-opus-5-5", "google/gemini-neon", 123, ""])
def test_gateway_resolution_from_another_provider_or_malformed_is_rejected(resolved):
    model = BotSpotManagedLlm(model="gemini-neon", gateway_url="https://gateway.example.test",
                             access_token="fixture", post=lambda *_: (200, _text(resolvedModel=resolved)))
    with pytest.raises(ManagedAiGatewayError, match="model resolution"):
        _run_calls(model)


# --- 3. A retired model name gives an error that names the family -----------------------


class NotFoundError(Exception):
    status_code = 404


def test_provider_rejecting_a_retired_model_names_the_model_and_the_family(monkeypatch):
    from lumibot.components.agents.runtime import AgentModelUnavailableError, GoogleADKRuntime, RuntimeRequest

    async def fail(self, request):
        raise NotFoundError("models/gemini-3-flash-preview is not found for API version v1beta")

    monkeypatch.setattr(GoogleADKRuntime, "_run_async", fail)
    runtime = GoogleADKRuntime.__new__(GoogleADKRuntime)
    request = RuntimeRequest.__new__(RuntimeRequest)
    request.model = "gemini-3-flash-preview"
    monkeypatch.setattr(GoogleADKRuntime, "_max_attempts_for_request", lambda self, r: 1)
    monkeypatch.setattr(GoogleADKRuntime, "_run_timeout_seconds_for_request", lambda self, r: None)
    with pytest.raises(AgentModelUnavailableError) as exc_info:
        runtime.run(request)
    message = str(exc_info.value)
    assert "gemini-3-flash-preview" in message
    assert "gemini-flash-preview" in message
    assert exc_info.value.code == "model_unavailable"
    assert isinstance(exc_info.value.__cause__, NotFoundError)


def test_model_families_are_documented_and_findable():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    page = (root / "docsrc" / "agents_models.rst").read_text(encoding="utf-8")
    assert "LUMIBOT_MODEL_FAMILY_RENAMES" in page and "AgentModelUnavailableError" in page
    assert "does not exist. Change the model name." in page
    assert "agents_models" in (root / "docsrc" / "agents.rst").read_text(encoding="utf-8")
    assert "agents_models.html" in (root / "llms.txt").read_text(encoding="utf-8")
    assert "LUMIBOT_MODEL_FAMILY_RENAMES" in (root / "docsrc" / "environment_variables.rst").read_text(
        encoding="utf-8"
    )
