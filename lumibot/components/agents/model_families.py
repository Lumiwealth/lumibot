"""Model families: a strategy names a family and always runs its newest model.

Providers ship a new model id for every version ("gpt-6.2-astra", then
"gpt-6.3-astra") and retire old ones. A strategy can name the family instead
("openai/astra", "anthropic/fable", "gemini-neon", "grok") or any version of it.
Either way LumiBot runs the newest model of that family the provider lists.

How a family is read from a name: drop the version numbers and the vendor word
(``gemini``, ``gpt``, ``claude``). ``gpt-6.2-astra`` is ``astra``,
``claude-fable-5-1`` is ``fable``, ``gemini-4-neon`` is ``neon``.

* With your own provider key, LumiBot reads the provider's free models-list
  endpoint (cached for a day) and picks the newest model of the family. If the
  family does not exist there, the bot stops with a clear error. If the list
  cannot be read, the name is sent unchanged.
* With a managed AI gateway, the name is sent as written and the gateway
  resolves it with the same rules.

There is no built-in model table. The only table is a tiny rename map for
families a provider has renamed; you can extend it with
``LUMIBOT_MODEL_FAMILY_RENAMES`` or :func:`set_model_family_renames`.
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.request
from typing import Callable, Mapping

#: Old family -> new family, per provider. Only renames a provider documented.
#: Google: "Gemini 4 Argon is deprecated and routes to gemini-4-carbon".
DEFAULT_FAMILY_RENAMES: Mapping[str, Mapping[str, str]] = {
    "google": {"argon": "carbon"},
}

MODEL_LIST_TTL_SECONDS = 24 * 60 * 60

_PREFIXES = {
    "google": "google",
    "gemini": "google",
    "openai": "openai",
    "anthropic": "anthropic",
    "xai": "xai",
}
_VENDOR_WORDS = {"google": "gemini", "openai": "gpt", "anthropic": "claude", "xai": ""}
_VENDOR_DISPLAY = {"google": "Gemini", "openai": "", "anthropic": "Claude", "xai": ""}
_KEY_NAMES = {
    "google": ("GEMINI_API_KEY", "GOOGLE_API_KEY"),
    "openai": ("OPENAI_API_KEY",),
    "anthropic": ("ANTHROPIC_API_KEY",),
    "xai": ("XAI_API_KEY", "GROK_API_KEY"),
}

_code_renames: dict[str, dict[str, str]] | None = None
_list_cache: dict[str, tuple[float, list[str]]] = {}
_list_lock = threading.Lock()


class ModelNotFoundError(ValueError):
    """The named model family does not exist at the provider."""

    code = "model_not_found"

    def __init__(self, model: str) -> None:
        super().__init__(f"Model {model} does not exist. Change the model name.")
        self.model = model


def set_model_family_renames(renames: Mapping[str, Mapping[str, str]] | None) -> None:
    """Add renames in code, e.g. ``{"google": {"pro": "carbon"}}``. ``None`` clears them."""

    global _code_renames
    _code_renames = None if renames is None else {
        str(p).strip().lower(): {str(k).strip().lower(): str(v).strip().lower() for k, v in m.items()}
        for p, m in renames.items()
    }


def _renames(provider: str) -> dict[str, str]:
    merged = dict(DEFAULT_FAMILY_RENAMES.get(provider, {}))
    raw = str(os.environ.get("LUMIBOT_MODEL_FAMILY_RENAMES") or "").strip()
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(
                'LUMIBOT_MODEL_FAMILY_RENAMES must be JSON like {"google": {"pro": "carbon"}}.'
            ) from exc
        if not isinstance(parsed, dict) or not all(isinstance(v, dict) for v in parsed.values()):
            raise ValueError(
                'LUMIBOT_MODEL_FAMILY_RENAMES must be JSON like {"google": {"pro": "carbon"}}.'
            )
        merged.update({str(k).lower(): str(v).lower() for k, v in parsed.get(provider, {}).items()})
    if _code_renames:
        merged.update(_code_renames.get(provider, {}))
    return merged


def provider_for_model(model: object) -> str | None:
    """The provider a model name belongs to, from its prefix or vendor word."""

    if not isinstance(model, str) or not model.strip():
        return None
    lower = model.strip().lower()
    if "/" in lower:
        return _PREFIXES.get(lower.partition("/")[0])
    if lower.startswith(("gemini-", "models/gemini")) or lower == "gemini":
        return "google"
    if lower.startswith(("gpt-", "chatgpt-", "o1", "o3", "o4")):
        return "openai"
    if lower.startswith("claude-"):
        return "anthropic"
    if lower.startswith("grok"):
        return "xai"
    return None


def _bare(model: str) -> str:
    lower = model.strip().lower()
    if "/" in lower and _PREFIXES.get(lower.partition("/")[0]):
        lower = lower.partition("/")[2]
    return lower.removeprefix("models/")


def _tokens(model: str) -> list[str]:
    return [t for t in re.split(r"[^a-z0-9]+", _bare(model)) if t]


def model_family(provider: str, model: str) -> str:
    """Family of a model name: no version numbers, no vendor word. ``""`` when none."""

    vendor = _VENDOR_WORDS.get(provider, "")
    return "-".join(t for t in _tokens(model) if not t.isdigit() and t != vendor)


def _version(model: str) -> list[int]:
    return [int(t) for t in _tokens(model) if t.isdigit()]


def newest_in_family(provider: str, family: str, models: list[str]) -> str | None:
    """Newest model of ``family`` among ``models``, comparing version numbers."""

    matches = [m for m in models if model_family(provider, m) == family]
    if not matches:
        return None
    return max(matches, key=_version)


def family_display_name(provider: str, family: str) -> str:
    """``neon`` -> ``Gemini Neon``, ``astra`` -> ``Astra``, ``fable`` -> ``Claude Fable``."""

    words = "-".join(w.capitalize() for w in family.split("-"))
    vendor = _VENDOR_DISPLAY.get(provider, "")
    return f"{vendor} {words}" if vendor else words


def _list_request(provider: str) -> tuple[str, dict[str, str]] | None:
    key = next((os.environ[n].strip() for n in _KEY_NAMES.get(provider, ()) if os.environ.get(n, "").strip()), None)
    if not key:
        return None
    if provider == "google":
        return ("https://generativelanguage.googleapis.com/v1beta/models?pageSize=1000", {"x-goog-api-key": key})
    if provider == "openai":
        return ("https://api.openai.com/v1/models", {"Authorization": f"Bearer {key}"})
    if provider == "anthropic":
        return ("https://api.anthropic.com/v1/models?limit=1000", {"x-api-key": key, "anthropic-version": "2023-06-01"})
    if provider == "xai":
        return ("https://api.x.ai/v1/models", {"Authorization": f"Bearer {key}"})
    return None


def parse_model_list(body: object) -> list[str]:
    """Model ids from a provider list response (``data[].id`` or Google ``models[].name``)."""

    if not isinstance(body, dict):
        return []
    ids: list[str] = []
    for row in body.get("data") or []:
        if isinstance(row, dict) and isinstance(row.get("id"), str):
            ids.append(row["id"])
    for row in body.get("models") or []:
        if isinstance(row, dict) and isinstance(row.get("name"), str):
            ids.append(row["name"].removeprefix("models/"))
    return ids


def _default_fetch(url: str, headers: dict[str, str]) -> object:
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=15) as response:  # noqa: S310 - fixed https URLs
        return json.loads(response.read().decode("utf-8"))


def list_provider_models(
    provider: str,
    *,
    fetch: Callable[[str, dict[str, str]], object] | None = None,
    now: float | None = None,
) -> list[str] | None:
    """Model ids the provider lists for your key, cached for a day. ``None`` if unreadable."""

    current = time.time() if now is None else now
    with _list_lock:
        cached = _list_cache.get(provider)
        if cached and cached[0] > current:
            return cached[1]
    request = _list_request(provider)
    if request is None:
        return cached[1] if cached else None
    try:
        ids = parse_model_list((fetch or _default_fetch)(*request))
    except Exception:  # noqa: BLE001 - a list failure must not stop the bot; the name is sent as written
        return cached[1] if cached else None
    if not ids:
        return cached[1] if cached else None
    with _list_lock:
        _list_cache[provider] = (current + MODEL_LIST_TTL_SECONDS, ids)
    return ids


def clear_model_list_cache() -> None:
    with _list_lock:
        _list_cache.clear()


def resolve_model_family(
    model: str,
    *,
    list_models: Callable[[str], list[str] | None] = list_provider_models,
) -> str:
    """Exact model id to call with your own key: the newest model of the named family.

    Names of providers LumiBot does not know (``together_ai/...``) are returned
    unchanged. Native Gemini ids are bare; other providers keep their prefix.
    """

    if not isinstance(model, str):
        return model
    provider = provider_for_model(model)
    if provider is None:
        return model
    named = model_family(provider, model)
    family = _renames(provider).get(named, named)
    available = list_models(provider)
    if available is None:
        return model
    newest = newest_in_family(provider, family, available) if family else None
    if newest is None:
        raise ModelNotFoundError(model.strip())
    return newest if provider == "google" else f"{provider}/{newest}"


def family_hint(model: str) -> str | None:
    """The family name to suggest for a model id, e.g. ``openai/astra``."""

    provider = provider_for_model(model)
    if provider is None:
        return None
    family = model_family(provider, model)
    if not family:
        return None
    return f"gemini-{family}" if provider == "google" else f"{provider}/{family}"
