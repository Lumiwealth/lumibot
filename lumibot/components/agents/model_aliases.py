"""Stable model names that outlive provider model retirements.

Providers retire model ids every few months. A strategy can name a family
alias such as ``"gemini-pro"``, ``"claude-opus"`` or ``"gpt"`` instead of a
dated id, and LumiBot resolves it to the family's current model.

* With your own provider key, the alias is resolved here, from the table below,
  to an exact provider model id before the request is sent.
* With a managed AI gateway, the provider-qualified alias (for example
  ``"openai/gpt"``) is sent as is and the gateway resolves it.

Override any entry, or add your own names, with the ``LUMIBOT_MODEL_ALIASES``
environment variable (a JSON object of ``{"alias": "exact-model-id"}``) or with
:func:`set_model_aliases`. An override always wins and is sent as the exact id,
also through a managed gateway.

Exact model ids are never rewritten: only names in this table are aliases.
"""

from __future__ import annotations

import json
import os
from typing import Mapping

# provider -> {alias name: current exact model id as the provider route expects it}.
# Native Gemini ids are bare ("gemini-4-argon"); other providers carry their
# LiteLLM prefix. Keep this table small and current: update an entry when a
# provider releases a newer model in the same family.
DEFAULT_MODEL_ALIASES: Mapping[str, Mapping[str, str]] = {
    "google": {
        "gemini": "gemini-4-argon",
        "gemini-pro": "gemini-4-argon",
        "gemini-hydrogen": "gemini-4-hydrogen",
        "gemini-neon": "gemini-4-neon",
        "gemini-carbon": "gemini-4-carbon",
        "gemini-flash": "gemini-3.8-flash",
        "gemini-flash-lite": "gemini-3.5-flash-lite",
    },
    "anthropic": {
        "claude": "anthropic/claude-sonnet-5-5",
        "claude-sonnet": "anthropic/claude-sonnet-5-5",
        "sonnet": "anthropic/claude-sonnet-5-5",
        "claude-opus": "anthropic/claude-opus-5-5",
        "opus": "anthropic/claude-opus-5-5",
        "claude-haiku": "anthropic/claude-haiku-5-5",
        "haiku": "anthropic/claude-haiku-5-5",
        "claude-fable": "anthropic/claude-fable-5-1",
        "fable": "anthropic/claude-fable-5-1",
    },
    "openai": {
        "gpt": "openai/gpt-6-luna",
        "luna": "openai/gpt-6-luna",
        "terra": "openai/gpt-6.1-terra",
        "sol": "openai/gpt-6.2-sol",
        "astra": "openai/gpt-6.2-astra",
    },
    "xai": {
        "grok": "xai/grok-4.7",
    },
}

_PROVIDER_PREFIXES = {"google": "google", "gemini": "google", "anthropic": "anthropic",
                      "openai": "openai", "xai": "xai"}
_code_overrides: dict[str, str] | None = None


def set_model_aliases(overrides: Mapping[str, str] | None) -> None:
    """Replace the in-code alias overrides. ``None`` clears them."""

    global _code_overrides
    _code_overrides = None if overrides is None else {str(k).strip().lower(): str(v).strip()
                                                      for k, v in overrides.items()}


def _overrides() -> dict[str, str]:
    merged: dict[str, str] = {}
    raw = str(os.environ.get("LUMIBOT_MODEL_ALIASES") or "").strip()
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("LUMIBOT_MODEL_ALIASES must be a JSON object of alias -> model id.") from exc
        if not isinstance(parsed, dict) or not all(isinstance(v, str) and v.strip() for v in parsed.values()):
            raise ValueError("LUMIBOT_MODEL_ALIASES must be a JSON object of alias -> model id.")
        merged.update({str(k).strip().lower(): v.strip() for k, v in parsed.items()})
    if _code_overrides:
        merged.update(_code_overrides)
    return merged


def _split(model: str) -> tuple[str | None, str]:
    lower = model.strip().lower()
    if "/" in lower:
        prefix, _, name = lower.partition("/")
        provider = _PROVIDER_PREFIXES.get(prefix)
        if provider is None:
            return None, lower
        return provider, name.removeprefix("models/")
    return None, lower.removeprefix("models/")


def _default_lookup(model: str) -> tuple[str, str] | None:
    """Return (provider, alias name) when ``model`` is a default alias."""

    provider, name = _split(model)
    if provider is not None:
        return (provider, name) if name in DEFAULT_MODEL_ALIASES.get(provider, {}) else None
    if "/" in name:
        return None
    for candidate, table in DEFAULT_MODEL_ALIASES.items():
        if name in table:
            return candidate, name
    return None


def _override_for(model: str) -> str | None:
    overrides = _overrides()
    if not overrides:
        return None
    lower = model.strip().lower()
    if lower in overrides:
        return overrides[lower]
    provider, name = _split(model)
    if provider is None and "/" not in lower:
        return None
    # "google/gemini-pro" also matches an override written as "gemini-pro".
    return overrides.get(name) if provider is not None else None


def is_model_alias(model: object) -> bool:
    """True when ``model`` is a family alias or a user-defined alias."""

    if not isinstance(model, str) or not model.strip():
        return False
    return _override_for(model) is not None or _default_lookup(model) is not None


def alias_provider(model: object) -> str | None:
    """The provider a default alias belongs to, e.g. ``"gpt"`` -> ``"openai"``."""

    if not isinstance(model, str):
        return None
    found = _default_lookup(model)
    return found[0] if found else None


def resolve_model_alias(model: str) -> str:
    """Return the current exact model id for an alias, or ``model`` unchanged."""

    if not isinstance(model, str):
        return model
    override = _override_for(model)
    if override is not None:
        return override
    found = _default_lookup(model)
    if found is None:
        return model
    provider, name = found
    return DEFAULT_MODEL_ALIASES[provider][name]


def managed_model_name(model: str) -> str:
    """Name to send to a managed gateway.

    A default alias is sent provider-qualified ("gpt" -> "openai/gpt") so the
    gateway can resolve it to the family's current model. A user override is
    sent as its exact target. Anything else is sent unchanged.
    """

    if not isinstance(model, str):
        return model
    override = _override_for(model)
    if override is not None:
        return override
    found = _default_lookup(model)
    if found is None:
        return model
    provider, name = found
    return f"{provider}/{name}"


def suggested_alias_for(model: str) -> str | None:
    """A family alias that covers a (possibly retired) model id, for error messages."""

    lower = str(model or "").strip().lower().split("/")[-1]
    tokens = [t for t in lower.replace(".", "-").replace("_", "-").split("-") if t]
    best: tuple[int, str] | None = None
    for provider, table in DEFAULT_MODEL_ALIASES.items():
        vendor = {"google": "gemini", "anthropic": "claude", "openai": "gpt", "xai": "grok"}[provider]
        if vendor not in tokens:
            continue
        for name in table:
            words = [w for w in name.split("-") if w != vendor]
            if not words:
                score, candidate = 0, name
            elif all(w in tokens for w in words):
                score, candidate = len(words), name
            else:
                continue
            if not name.startswith(vendor):
                continue
            if best is None or score > best[0]:
                best = (score, candidate)
    return best[1] if best else None
