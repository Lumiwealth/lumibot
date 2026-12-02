"""Fast structured Decision-Model adapters for OpenAI (/v1/decisions) and Google Gemini (/v1beta/decisions).

Decision models evaluate shared multimodal evidence (text, structured JSON, images)
against typed predicate, choice, and score questions in a single forward pass with
zero output tokens, plus deterministic AgentReplayCache support for sub-millisecond
backtest replay.
"""

from __future__ import annotations

import base64
import json
import mimetypes
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from .replay_cache import AgentReplayCache, _normalize_json

DEFAULT_OPENAI_DECISIONS_BASE_URL = "https://api.openai.com"
DEFAULT_GEMINI_DECISIONS_BASE_URL = "https://generativelanguage.googleapis.com"
DEFAULT_NACE_DECISIONS_BASE_URL = "https://console.nace.ai"
DEFAULT_CHATGPT_RESPONSES_URL = "https://api.openai.com/v1/responses"

_SHARED_HTTP_CLIENT: httpx.Client | None = None
_SHARED_HTTP_CLIENT_LOCK = threading.Lock()


def _get_shared_http_client() -> httpx.Client:
    """Return a thread-safe persistent keep-alive HTTP client to avoid repeated TLS handshakes."""
    global _SHARED_HTTP_CLIENT
    with _SHARED_HTTP_CLIENT_LOCK:
        if _SHARED_HTTP_CLIENT is None or _SHARED_HTTP_CLIENT.is_closed:
            _SHARED_HTTP_CLIENT = httpx.Client(
                limits=httpx.Limits(max_keepalive_connections=16, max_connections=32),
            )
        return _SHARED_HTTP_CLIENT


@dataclass(frozen=True)
class DecisionAnswer:
    """Typed answer for a single decision question."""

    name: str
    type: str  # "predicate" | "choice" | "score" | "refusal"
    value: Any = None
    probability: float | None = None
    choice: Any = None
    score: float | None = None
    probabilities: dict[str, float] = field(default_factory=dict)
    confidence: float | None = None
    refused: bool = False
    refusal_reason: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "type": self.type,
            "value": self.value,
            "probability": self.probability,
            "choice": self.choice,
            "score": self.score,
            "probabilities": dict(self.probabilities),
            "confidence": self.confidence,
            "refused": self.refused,
            "refusal_reason": self.refusal_reason,
            "raw": dict(self.raw),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DecisionAnswer":
        return cls(
            name=str(data["name"]),
            type=str(data["type"]),
            value=data.get("value"),
            probability=float(data["probability"]) if data.get("probability") is not None else None,
            choice=data.get("choice"),
            score=float(data["score"]) if data.get("score") is not None else None,
            probabilities={str(k): float(v) for k, v in (data.get("probabilities") or {}).items()},
            confidence=float(data["confidence"]) if data.get("confidence") is not None else None,
            refused=bool(data.get("refused", False)),
            refusal_reason=data.get("refusal_reason"),
            raw=dict(data.get("raw") or {}),
        )


_UNSET: Any = object()


@dataclass
class DecisionResult:
    """Typed response from a fast decision-model call."""

    model: str
    provider: str
    answers: dict[str, DecisionAnswer]
    usage: dict[str, Any] | None = None
    cache_hit: bool = False
    cache_key: str | None = None
    latency_ms: int | None = None
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def has_refusal(self) -> bool:
        """True if any answer in this decision result was refused by the provider."""
        return any(ans.refused or ans.type == "refusal" for ans in self.answers.values())

    def __getitem__(self, name: str) -> DecisionAnswer:
        return self.answers[name]

    def get(self, name: str, default: Any = None) -> DecisionAnswer | Any:
        return self.answers.get(name, default)

    def probability(self, name: str, default: Any = _UNSET) -> Any:
        ans = self.answers.get(name)
        if ans is None:
            if default is not _UNSET:
                return default
            raise KeyError(name)
        if ans.probability is None:
            if default is not _UNSET:
                return default
            raise ValueError(f"Decision answer {name!r} (type={ans.type!r}) does not carry a predicate probability.")
        return ans.probability

    def choice(self, name: str, default: Any = _UNSET) -> Any:
        ans = self.answers.get(name)
        if ans is None:
            if default is not _UNSET:
                return default
            raise KeyError(name)
        if ans.type != "choice":
            if default is not _UNSET:
                return default
            raise ValueError(f"Decision answer {name!r} (type={ans.type!r}) is not a choice answer.")
        return ans.choice

    def score(self, name: str, default: Any = _UNSET) -> Any:
        ans = self.answers.get(name)
        if ans is None:
            if default is not _UNSET:
                return default
            raise KeyError(name)
        if ans.score is None:
            if default is not _UNSET:
                return default
            raise ValueError(f"Decision answer {name!r} (type={ans.type!r}) does not carry a score.")
        return ans.score

    def to_dict(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "provider": self.provider,
            "answers": {name: answer.to_dict() for name, answer in self.answers.items()},
            "usage": dict(self.usage) if isinstance(self.usage, dict) else self.usage,
            "cache_hit": self.cache_hit,
            "cache_key": self.cache_key,
            "latency_ms": self.latency_ms,
            "raw": dict(self.raw),
        }

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        cache_hit: bool | None = None,
        cache_key: str | None = None,
        latency_ms: int | None = None,
    ) -> "DecisionResult":
        raw_answers = data.get("answers") or {}
        answers = {str(name): DecisionAnswer.from_dict(item) for name, item in raw_answers.items()}
        return cls(
            model=str(data["model"]),
            provider=str(data["provider"]),
            answers=answers,
            usage=data.get("usage"),
            cache_hit=bool(data.get("cache_hit", False)) if cache_hit is None else cache_hit,
            cache_key=data.get("cache_key") if cache_key is None else cache_key,
            latency_ms=data.get("latency_ms") if latency_ms is None else latency_ms,
            raw=dict(data.get("raw") or {}),
        )


def _detect_decision_provider(model: str) -> tuple[str, str]:
    raw = str(model or "").strip()
    if not raw:
        raise ValueError(
            "Decision model name must be non-empty (e.g. 'gpt-6-luna', 'chatgpt/gpt-6-luna', or 'gemini-decision-1')."
        )
    lower = raw.lower()
    if lower.startswith("chatgpt/"):
        return "chatgpt", raw.split("/", 1)[1]
    if lower.startswith("openai/"):
        return "openai", raw.split("/", 1)[1]
    if lower.startswith("google/"):
        return "google", raw.split("/", 1)[1]
    if lower.startswith("nace/"):
        return "nace", raw.split("/", 1)[1]
    if lower.startswith("models/gemini-"):
        return "google", raw[len("models/"):]
    if lower.startswith("gemini-"):
        return "google", raw
    if lower.startswith("gpt-"):
        return "openai", raw
    raise ValueError(
        f"Unsupported decision model {model!r}. Expected an OpenAI decision model (e.g. 'gpt-6-luna'), "
        "a ChatGPT subscription model (e.g. 'chatgpt/gpt-6-luna'), "
        "a Google Gemini decision model (e.g. 'gemini-decision-1'), "
        "or a Nace Drex model (e.g. 'nace/drex-max-finance')."
    )


def _normalize_image_spec(image: Any) -> dict[str, str]:
    if isinstance(image, Path):
        mime, _ = mimetypes.guess_type(str(image))
        mime = mime or "image/png"
        b64 = base64.b64encode(image.read_bytes()).decode("ascii")
        return {"mime_type": mime, "data_base64": b64, "image_url": f"data:{mime};base64,{b64}"}
    if isinstance(image, (bytes, bytearray)):
        mime = "image/png"
        b64 = base64.b64encode(bytes(image)).decode("ascii")
        return {"mime_type": mime, "data_base64": b64, "image_url": f"data:{mime};base64,{b64}"}
    if isinstance(image, dict):
        if "image_url" in image:
            url = str(image["image_url"])
            return _normalize_image_spec(url)
        if "bytes" in image or "image_bytes" in image:
            raw_bytes = image.get("bytes", image.get("image_bytes"))
            mime = str(image.get("mime_type") or "image/png")
            b64 = base64.b64encode(bytes(raw_bytes)).decode("ascii")
            return {"mime_type": mime, "data_base64": b64, "image_url": f"data:{mime};base64,{b64}"}
        if "path" in image or "image_path" in image:
            return _normalize_image_spec(Path(str(image.get("path", image.get("image_path")))))
    if isinstance(image, str):
        text = image.strip()
        if text.startswith("data:") and ";base64," in text:
            header, b64 = text.split(";base64,", 1)
            mime = header[len("data:"):] or "image/png"
            return {"mime_type": mime, "data_base64": b64, "image_url": text}
        return {"image_url": text}
    raise ValueError(f"Unsupported image evidence specification: {type(image).__name__}")


def _normalize_evidence(evidence: Any) -> dict[str, Any]:
    """Normalize arbitrary evidence (str, JSON dict/list, multimodal dict, parts, or messages)."""
    if isinstance(evidence, str):
        return {"kind": "text", "text": evidence}
    if isinstance(evidence, list):
        if evidence and all(isinstance(item, dict) and "role" in item for item in evidence):
            return {"kind": "messages", "messages": _normalize_json(evidence)}
        if evidence and all(isinstance(item, dict) and item.get("type") in {"input_text", "input_json", "input_image"} for item in evidence):
            parts = []
            for part in evidence:
                ptype = part["type"]
                if ptype == "input_text":
                    parts.append({"type": "input_text", "text": str(part.get("text", ""))})
                elif ptype == "input_json":
                    parts.append({"type": "input_json", "data": _normalize_json(part.get("data"))})
                elif ptype == "input_image":
                    img = _normalize_image_spec(part)
                    parts.append({"type": "input_image", **img})
            return {"kind": "parts", "parts": parts}
        return {"kind": "json", "data": _normalize_json(evidence)}
    if isinstance(evidence, dict):
        multimodal_keys = {"text", "json", "images", "image"}
        if evidence and set(evidence.keys()).issubset(multimodal_keys) and (
            "images" in evidence or "image" in evidence or ("text" in evidence and "json" in evidence)
        ):
            parts = []
            if evidence.get("text") is not None:
                parts.append({"type": "input_text", "text": str(evidence["text"])})
            if evidence.get("json") is not None:
                parts.append({"type": "input_json", "data": _normalize_json(evidence["json"])})
            images = []
            if evidence.get("image") is not None:
                images.append(evidence["image"])
            if evidence.get("images") is not None:
                images.extend(list(evidence["images"]))
            for img in images:
                parts.append({"type": "input_image", **_normalize_image_spec(img)})
            return {"kind": "parts", "parts": parts}
        return {"kind": "json", "data": _normalize_json(evidence)}
    return {"kind": "text", "text": str(evidence)}


def _normalize_question_type(raw_type: str) -> str:
    lower = str(raw_type or "").strip().lower()
    if lower in {"predicate", "noul", "boolean", "bool", "yes_no", "yesno"}:
        return "predicate"
    if lower == "choice":
        return "choice"
    if lower == "score":
        return "score"
    raise ValueError(f"Unsupported decision question type {raw_type!r}. Expected 'predicate', 'choice', or 'score'.")


def _normalize_questions(questions: list[dict[str, Any]] | dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    if isinstance(questions, dict):
        for name, spec in questions.items():
            if not isinstance(spec, dict):
                raise ValueError(f"Decision question {name!r} must be a dict.")
            merged = dict(spec)
            merged.setdefault("name", str(name))
            items.append(merged)
    elif isinstance(questions, list):
        items = [dict(q) for q in questions]
    else:
        raise ValueError("questions must be a non-empty list of dicts or dict[name, spec].")

    if not items:
        raise ValueError("At least one decision question is required.")

    normalized: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for idx, spec in enumerate(items):
        name = str(spec.get("name") or f"q_{idx}").strip()
        if not name or name in seen_names:
            raise ValueError(f"Decision questions must have unique non-empty names (problem at {name!r}).")
        seen_names.add(name)
        qtype = _normalize_question_type(spec.get("type", ""))
        instructions = spec.get("instructions") or spec.get("prompt")
        if not instructions:
            raise ValueError(f"Decision question {name!r} requires non-empty 'instructions'.")

        entry: dict[str, Any] = {
            "name": name,
            "type": qtype,
            "instructions": _normalize_json(instructions),
        }
        if qtype == "choice":
            raw_choices = spec.get("choices") if spec.get("choices") is not None else spec.get("criteria")
            choices: list[dict[str, Any]] = []
            if isinstance(raw_choices, dict):
                for val, desc in raw_choices.items():
                    choices.append({"value": str(val), "description": str(desc or val)})
            elif isinstance(raw_choices, list):
                for item in raw_choices:
                    if isinstance(item, dict):
                        val = item["value"]
                        choice_row: dict[str, Any] = {"value": val}
                        if item.get("description") is not None:
                            choice_row["description"] = str(item["description"])
                        choices.append(choice_row)
                    else:
                        choices.append({"value": str(item), "description": str(item)})
            if len(choices) < 2:
                raise ValueError(f"Choice question {name!r} requires at least 2 choices.")
            entry["choices"] = choices
        elif qtype == "score":
            raw_levels = (
                spec.get("levels")
                if spec.get("levels") is not None
                else (spec.get("criteria") if spec.get("criteria") is not None else spec.get("legend"))
            )
            levels: list[dict[str, Any]] = []
            if isinstance(raw_levels, dict):
                for key, label in sorted(raw_levels.items(), key=lambda kv: int(kv[0]) if str(kv[0]).isdigit() else str(kv[0])):
                    levels.append({"label": str(label), "description": str(label)})
            elif isinstance(raw_levels, list):
                for item in raw_levels:
                    if isinstance(item, dict):
                        level_row: dict[str, Any] = {"label": str(item["label"])}
                        if item.get("description") is not None:
                            level_row["description"] = str(item["description"])
                        levels.append(level_row)
                    else:
                        levels.append({"label": str(item), "description": str(item)})
            if len(levels) < 2:
                raise ValueError(f"Score question {name!r} requires at least 2 ordered levels.")
            entry["levels"] = levels
        normalized.append(entry)
    return normalized


def _build_openai_request(
    model: str,
    normalized_evidence: dict[str, Any],
    normalized_questions: list[dict[str, Any]],
    *,
    prompt_cache_key: str | None = None,
) -> dict[str, Any]:
    kind = normalized_evidence["kind"]
    if kind == "text":
        wire_input: Any = normalized_evidence["text"]
    elif kind == "json":
        wire_input = [
            {
                "role": "user",
                "content": [{"type": "input_json", "data": normalized_evidence["data"]}],
            }
        ]
    elif kind == "messages":
        wire_input = normalized_evidence["messages"]
    else:
        content: list[dict[str, Any]] = []
        for part in normalized_evidence["parts"]:
            ptype = part["type"]
            if ptype == "input_text":
                content.append({"type": "input_text", "text": part["text"]})
            elif ptype == "input_json":
                content.append({"type": "input_json", "data": part["data"]})
            elif ptype == "input_image":
                content.append({"type": "input_image", "image_url": part["image_url"]})
        wire_input = [{"role": "user", "content": content}]

    wire_questions: list[dict[str, Any]] = []
    for q in normalized_questions:
        item: dict[str, Any] = {
            "type": q["type"],
            "name": q["name"],
            "instructions": q["instructions"],
        }
        if q["type"] == "choice":
            item["choices"] = q["choices"]
        elif q["type"] == "score":
            item["levels"] = q["levels"]
        wire_questions.append(item)

    body: dict[str, Any] = {
        "model": model,
        "input": wire_input,
        "questions": wire_questions,
    }
    if prompt_cache_key:
        body["prompt_cache_key"] = prompt_cache_key
    return body


def _parse_openai_response(model: str, payload: dict[str, Any]) -> DecisionResult:
    answers: dict[str, DecisionAnswer] = {}
    for item in payload.get("answers") or []:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "")
        atype = str(item.get("type") or "")
        if atype == "refusal":
            answers[name] = DecisionAnswer(
                name=name,
                type="refusal",
                value=None,
                refused=True,
                refusal_reason=str(item.get("refusal") or item.get("reason") or "refused"),
                raw=dict(item),
            )
        elif atype == "predicate":
            prob = float(item["probability"])
            answers[name] = DecisionAnswer(
                name=name,
                type="predicate",
                value=prob >= 0.5,
                probability=prob,
                confidence=float(item["confidence"]) if item.get("confidence") is not None else max(prob, 1.0 - prob),
                raw=dict(item),
            )
        elif atype == "choice":
            probs: dict[str, float] = {}
            raw_probs = item.get("probabilities") or []
            if isinstance(raw_probs, list):
                for row in raw_probs:
                    if isinstance(row, dict) and "value" in row and "probability" in row:
                        probs[str(row["value"])] = float(row["probability"])
            elif isinstance(raw_probs, dict):
                probs = {str(k): float(v) for k, v in raw_probs.items()}
            selected = item.get("choice")
            answers[name] = DecisionAnswer(
                name=name,
                type="choice",
                value=selected,
                choice=selected,
                probabilities=probs,
                confidence=float(item["confidence"]) if item.get("confidence") is not None else None,
                raw=dict(item),
            )
        elif atype == "score":
            probs = {}
            raw_probs = item.get("probabilities") or []
            if isinstance(raw_probs, list):
                for row in raw_probs:
                    if isinstance(row, dict) and "probability" in row:
                        key = str(row.get("label") if row.get("label") is not None else row.get("value"))
                        probs[key] = float(row["probability"])
            elif isinstance(raw_probs, dict):
                probs = {str(k): float(v) for k, v in raw_probs.items()}
            score_val = float(item["score"])
            answers[name] = DecisionAnswer(
                name=name,
                type="score",
                value=score_val,
                score=score_val,
                probabilities=probs,
                confidence=float(item["confidence"]) if item.get("confidence") is not None else None,
                raw=dict(item),
            )
    return DecisionResult(
        model=model,
        provider="openai",
        answers=answers,
        usage=payload.get("usage") if isinstance(payload.get("usage"), dict) else None,
        raw=dict(payload),
    )


def _build_gemini_request(
    model: str,
    normalized_evidence: dict[str, Any],
    normalized_questions: list[dict[str, Any]],
) -> dict[str, Any]:
    import json as _json

    kind = normalized_evidence["kind"]
    if kind == "text":
        wire_input: Any = normalized_evidence["text"]
    elif kind == "json":
        wire_input = _json.dumps(normalized_evidence["data"], sort_keys=True, separators=(",", ":"))
    elif kind == "messages":
        wire_input = _json.dumps(normalized_evidence["messages"], sort_keys=True)
    else:
        parts: list[Any] = []
        for part in normalized_evidence["parts"]:
            ptype = part["type"]
            if ptype == "input_text":
                parts.append({"type": "text", "text": part["text"]})
            elif ptype == "input_json":
                parts.append(
                    {
                        "type": "text",
                        "text": _json.dumps(part["data"], sort_keys=True, separators=(",", ":")),
                    }
                )
            elif ptype == "input_image":
                if part.get("data_base64"):
                    parts.append(
                        {
                            "type": "image",
                            "data": part["data_base64"],
                            "mime_type": part.get("mime_type") or "image/png",
                        }
                    )
                else:
                    parts.append({"type": "image", "uri": part["image_url"]})
        wire_input = parts

    wire_questions: dict[str, Any] = {}
    for q in normalized_questions:
        name = q["name"]
        instructions = q["instructions"]
        if isinstance(instructions, list):
            instructions = " ".join(
                str(p.get("text", "")) for p in instructions if isinstance(p, dict) and p.get("text")
            ).strip()
        if q["type"] == "predicate":
            wire_questions[name] = {
                "type": "noul",
                "instructions": instructions,
            }
        elif q["type"] == "choice":
            criteria = {
                str(c["value"]): str(c.get("description") or c["value"])
                for c in q["choices"]
            }
            wire_questions[name] = {
                "type": "choice",
                "instructions": instructions,
                "criteria": criteria,
            }
        elif q["type"] == "score":
            # Google /v1beta/decisions expects an ordered `criteria` list on score requests;
            # `legend` is only returned in the response payload.
            criteria_list = [
                str(level.get("description") or level.get("label") or idx)
                for idx, level in enumerate(q["levels"])
            ]
            wire_questions[name] = {
                "type": "score",
                "instructions": instructions,
                "criteria": criteria_list,
            }

    wire_model = model if model.startswith("models/") else f"models/{model}"
    return {
        "model": wire_model,
        "input": wire_input,
        "questions": wire_questions,
    }


def _parse_gemini_response(model: str, payload: dict[str, Any]) -> DecisionResult:
    answers: dict[str, DecisionAnswer] = {}
    raw_answers = payload.get("answers") or {}
    if isinstance(raw_answers, dict):
        items = list(raw_answers.items())
    elif isinstance(raw_answers, list):
        items = [(str(row.get("name") or idx), row) for idx, row in enumerate(raw_answers) if isinstance(row, dict)]
    else:
        items = []

    for name, item in items:
        if not isinstance(item, dict):
            continue
        atype = str(item.get("type") or "").strip().lower()
        if atype in {"noul", "predicate"}:
            prob_raw = item.get("noul") if item.get("noul") is not None else item.get("probability")
            prob = float(prob_raw)
            answers[name] = DecisionAnswer(
                name=name,
                type="predicate",
                value=prob >= 0.5,
                probability=prob,
                confidence=float(item["confidence"]) if item.get("confidence") is not None else max(prob, 1.0 - prob),
                raw=dict(item),
            )
        elif atype == "choice":
            selected = item.get("choice")
            raw_probs = item.get("probabilities") or {}
            probs = {str(k): float(v) for k, v in raw_probs.items()} if isinstance(raw_probs, dict) else {}
            answers[name] = DecisionAnswer(
                name=name,
                type="choice",
                value=selected,
                choice=selected,
                probabilities=probs,
                confidence=float(item["confidence"]) if item.get("confidence") is not None else None,
                raw=dict(item),
            )
        elif atype == "score":
            score_val = float(item["score"])
            raw_probs = item.get("probabilities") or {}
            legend = item.get("legend")
            probs: dict[str, float] = {}
            if isinstance(raw_probs, dict):
                for k, v in raw_probs.items():
                    if isinstance(legend, dict):
                        label = str(legend.get(str(k), k))
                    elif isinstance(legend, list) and str(k).isdigit() and int(str(k)) < len(legend):
                        label = str(legend[int(str(k))])
                    else:
                        label = str(k)
                    probs[label] = float(v)
            elif isinstance(raw_probs, list):
                for idx, entry in enumerate(raw_probs):
                    if isinstance(entry, dict) and "probability" in entry:
                        key = str(entry.get("label") if entry.get("label") is not None else entry.get("value", idx))
                        probs[key] = float(entry["probability"])
                    else:
                        if isinstance(legend, dict):
                            label = str(legend.get(str(idx), idx))
                        elif isinstance(legend, list) and idx < len(legend):
                            label = str(legend[idx])
                        else:
                            label = str(idx)
                        probs[label] = float(entry)
            answers[name] = DecisionAnswer(
                name=name,
                type="score",
                value=score_val,
                score=score_val,
                probabilities=probs,
                confidence=float(item["confidence"]) if item.get("confidence") is not None else None,
                raw=dict(item),
            )
        elif atype == "refusal":
            answers[name] = DecisionAnswer(
                name=name,
                type="refusal",
                value=None,
                refused=True,
                refusal_reason=str(item.get("refusal") or item.get("reason") or "refused"),
                raw=dict(item),
            )

    raw_usage = payload.get("usage")
    usage: dict[str, Any] | None = None
    if isinstance(raw_usage, dict):
        usage = dict(raw_usage)
        in_tok = usage.get("total_input_tokens", usage.get("input_tokens", usage.get("inputTokens")))
        out_tok = usage.get("total_output_tokens", usage.get("output_tokens", usage.get("outputTokens")))
        tot_tok = usage.get("total_tokens", usage.get("totalTokens"))
        if in_tok is not None:
            usage.setdefault("total_input_tokens", int(in_tok))
        if out_tok is not None:
            usage.setdefault("total_output_tokens", int(out_tok))
        elif in_tok is not None and tot_tok is not None:
            usage.setdefault("total_output_tokens", max(int(tot_tok) - int(in_tok), 0))
        if tot_tok is not None:
            usage.setdefault("total_tokens", int(tot_tok))
        elif in_tok is not None and usage.get("total_output_tokens") is not None:
            usage.setdefault("total_tokens", int(in_tok) + int(usage["total_output_tokens"]))

    return DecisionResult(
        model=model,
        provider="google",
        answers=answers,
        usage=usage,
        raw=dict(payload),
    )


def _build_chatgpt_decision_request(
    model: str,
    normalized_evidence: dict[str, Any],
    normalized_questions: list[dict[str, Any]],
) -> dict[str, Any]:
    kind = normalized_evidence["kind"]
    if kind == "text":
        wire_input: list[dict[str, Any]] = [{"role": "user", "content": normalized_evidence["text"]}]
    elif kind == "json":
        wire_input = [
            {
                "role": "user",
                "content": json.dumps(normalized_evidence["data"], sort_keys=True, separators=(",", ":")),
            }
        ]
    elif kind == "messages":
        wire_input = list(normalized_evidence["messages"])
    else:
        content: list[dict[str, Any]] = []
        for part in normalized_evidence["parts"]:
            ptype = part["type"]
            if ptype == "input_text":
                content.append({"type": "input_text", "text": part["text"]})
            elif ptype == "input_json":
                content.append(
                    {
                        "type": "input_text",
                        "text": json.dumps(part["data"], sort_keys=True, separators=(",", ":")),
                    }
                )
            elif ptype == "input_image":
                content.append({"type": "input_image", "image_url": part["image_url"]})
        wire_input = [{"role": "user", "content": content}]

    properties: dict[str, Any] = {}
    required: list[str] = []
    q_lines: list[str] = [
        "Evaluate the user evidence and answer every typed decision question strictly matching the JSON schema.",
        "Return calibrated probabilities/confidences in [0.0, 1.0]. Do not include extra commentary.",
    ]
    for q in normalized_questions:
        name = q["name"]
        required.append(name)
        qtype = q["type"]
        instr = q["instructions"]
        if isinstance(instr, list):
            instr = " ".join(str(p.get("text", "")) for p in instr if isinstance(p, dict) and p.get("text")).strip()
        if qtype == "predicate":
            properties[name] = {
                "type": "object",
                "properties": {"probability": {"type": "number"}},
                "required": ["probability"],
                "additionalProperties": False,
            }
            q_lines.append(f"- {name} (predicate, probability in [0,1]): {instr}")
        elif qtype == "choice":
            choice_vals = [str(c["value"]) for c in q["choices"]]
            choice_desc = ", ".join(
                f"{c['value']} ({c['description']})" if c.get("description") and c["description"] != c["value"] else str(c["value"])
                for c in q["choices"]
            )
            properties[name] = {
                "type": "object",
                "properties": {
                    "choice": {"type": "string", "enum": choice_vals},
                    "confidence": {"type": "number"},
                },
                "required": ["choice", "confidence"],
                "additionalProperties": False,
            }
            q_lines.append(f"- {name} (choice in [{choice_desc}], confidence in [0,1]): {instr}")
        elif qtype == "score":
            levels = q["levels"]
            max_idx = max(len(levels) - 1, 1)
            level_desc = ", ".join(f"{idx}={lvl.get('label', idx)}" for idx, lvl in enumerate(levels))
            properties[name] = {
                "type": "object",
                "properties": {
                    "score": {"type": "number"},
                    "confidence": {"type": "number"},
                },
                "required": ["score", "confidence"],
                "additionalProperties": False,
            }
            q_lines.append(f"- {name} (score in [0,{max_idx}] where {level_desc}, confidence in [0,1]): {instr}")

    schema = {
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": False,
    }
    return {
        "model": model,
        "stream": True,
        "store": False,
        "reasoning": {"effort": "none"},
        "instructions": "\n".join(q_lines),
        "input": wire_input,
        "text": {
            "format": {
                "type": "json_schema",
                "name": "lumibot_decision",
                "strict": True,
                "schema": schema,
            }
        },
    }


def _parse_first_json_object(text: str) -> Any:
    """Parse the first JSON object from model output, tolerating code fences or trailing text."""
    cleaned = str(text or "").strip()
    if cleaned.startswith("```"):
        lines = cleaned.splitlines()
        if len(lines) >= 2 and lines[-1].strip() == "```":
            cleaned = "\n".join(lines[1:-1]).strip()
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        start = cleaned.find("{")
        if start == -1:
            raise
        obj, _ = json.JSONDecoder().raw_decode(cleaned, start)
        return obj


def _parse_chatgpt_decision_response(
    model: str,
    normalized_questions: list[dict[str, Any]],
    answer_obj: dict[str, Any],
    usage: dict[str, Any] | None,
    raw_payload: dict[str, Any],
) -> DecisionResult:
    answers: dict[str, DecisionAnswer] = {}
    for q in normalized_questions:
        name = q["name"]
        qtype = q["type"]
        item = answer_obj.get(name)
        if not isinstance(item, dict):
            continue
        if qtype == "predicate":
            prob = min(max(float(item.get("probability", 0.5)), 0.0), 1.0)
            answers[name] = DecisionAnswer(
                name=name,
                type="predicate",
                value=prob >= 0.5,
                probability=prob,
                confidence=max(prob, 1.0 - prob),
                raw=dict(item),
            )
        elif qtype == "choice":
            selected = item.get("choice")
            conf = min(max(float(item.get("confidence", 0.5)), 0.0), 1.0)
            choice_vals = [str(c["value"]) for c in q["choices"]]
            rem = max(0.0, 1.0 - conf)
            other_count = max(len(choice_vals) - 1, 1)
            probs = {
                val: (conf if str(selected) == val else round(rem / other_count, 6))
                for val in choice_vals
            }
            answers[name] = DecisionAnswer(
                name=name,
                type="choice",
                value=selected,
                choice=selected,
                probabilities=probs,
                confidence=conf,
                raw=dict(item),
            )
        elif qtype == "score":
            max_score = float(max(len(q["levels"]) - 1, 1))
            score_val = min(max(float(item.get("score", 0.0)), 0.0), max_score)
            conf = min(max(float(item.get("confidence", 0.5)), 0.0), 1.0)
            answers[name] = DecisionAnswer(
                name=name,
                type="score",
                value=score_val,
                score=score_val,
                confidence=conf,
                raw=dict(item),
            )
    return DecisionResult(
        model=model,
        provider="chatgpt",
        answers=answers,
        usage=usage if isinstance(usage, dict) else None,
        raw=raw_payload,
    )


def _execute_chatgpt_decision(
    *,
    clean_model: str,
    normalized_evidence: dict[str, Any],
    normalized_questions: list[dict[str, Any]],
    base_url: str | None,
    timeout_seconds: float,
    http_transport: httpx.BaseTransport | None,
) -> DecisionResult:
    from . import chatgpt_auth

    body = _build_chatgpt_decision_request(clean_model, normalized_evidence, normalized_questions)
    resolved_url = (base_url or DEFAULT_CHATGPT_RESPONSES_URL).rstrip("/")
    if not resolved_url.endswith("/responses"):
        resolved_url = f"{resolved_url}/responses"

    profile = chatgpt_auth.profile_path()
    tried_profiles: set[str] = set()
    if chatgpt_auth.is_cooling(profile):
        alt = chatgpt_auth.next_connected_profile(profile)
        if alt is not None:
            profile = alt

    retry_transport_errors = 0
    while True:
        tried_profiles.add(str(profile))
        token = chatgpt_auth.access_token(profile)
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        req_timeout = httpx.Timeout(connect=10.0, read=timeout_seconds, write=10.0, pool=10.0)
        owned_client = httpx.Client(transport=http_transport, timeout=req_timeout) if http_transport is not None else None
        client = owned_client if owned_client is not None else _get_shared_http_client()
        try:
            with client.stream("POST", resolved_url, headers=headers, json=body, timeout=req_timeout) as response:
                if response.status_code >= 400:
                    raw_err = response.read().decode("utf-8", errors="replace")
                    err_code = ""
                    try:
                        parsed_err = json.loads(raw_err)
                        err_code = str((parsed_err.get("error") or {}).get("code") or parsed_err.get("code") or "")
                    except ValueError:
                        pass
                    if response.status_code == 429 or err_code in chatgpt_auth.USAGE_LIMIT_CODES:
                        chatgpt_auth.mark_exhausted(profile)
                        alt = chatgpt_auth.next_connected_profile(profile)
                        if alt is not None and str(alt) not in tried_profiles:
                            profile = alt
                            continue
                    raise RuntimeError(
                        f"chatgpt Decisions request failed with HTTP {response.status_code}: {raw_err[:500]}"
                    )

                final_text_parts: list[str] = []
                completed_response: dict[str, Any] = {}
                content_type = str(response.headers.get("content-type") or "").lower()
                if "application/json" in content_type:
                    raw_body = response.read().decode("utf-8")
                    completed_response = json.loads(raw_body)
                    for item in completed_response.get("output") or []:
                        if isinstance(item, dict) and item.get("type") == "message":
                            for part in item.get("content") or []:
                                if isinstance(part, dict) and part.get("text"):
                                    final_text_parts.append(str(part["text"]))
                else:
                    for line in response.iter_lines():
                        if not line.startswith("data:"):
                            continue
                        data_str = line[5:].strip()
                        if not data_str or data_str == "[DONE]":
                            continue
                        event = json.loads(data_str)
                        etype = event.get("type")
                        if etype in {"error", "response.failed", "response.incomplete"}:
                            err_obj = event.get("error") or (event.get("response") or {}).get("error") or {}
                            code = str(err_obj.get("code") or event.get("code") or "unknown")
                            if code in chatgpt_auth.USAGE_LIMIT_CODES:
                                chatgpt_auth.mark_exhausted(profile)
                                alt = chatgpt_auth.next_connected_profile(profile)
                                if alt is not None and str(alt) not in tried_profiles:
                                    profile = alt
                                    completed_response = {"_retry": True}
                                    break
                            raise RuntimeError(f"chatgpt Decisions stream failed ({code}): {str(err_obj)[:300]}")
                        elif etype == "response.output_text.delta":
                            delta = event.get("delta")
                            if isinstance(delta, str):
                                final_text_parts.append(delta)
                        elif etype == "response.completed":
                            completed_response = event.get("response") or {}
                            if not final_text_parts:
                                for item in completed_response.get("output") or []:
                                    if isinstance(item, dict) and item.get("type") == "message":
                                        for part in item.get("content") or []:
                                            if isinstance(part, dict) and part.get("text"):
                                                final_text_parts.append(str(part["text"]))
                if completed_response.get("_retry"):
                    continue
        except (httpx.RemoteProtocolError, httpx.ReadTimeout, httpx.ConnectError):
            if retry_transport_errors < 1:
                retry_transport_errors += 1
                continue
            raise
        finally:
            if owned_client is not None:
                owned_client.close()

        text_out = "".join(final_text_parts).strip()
        if not text_out:
            raise RuntimeError("chatgpt Decisions request completed with empty output text.")
        answer_obj = _parse_first_json_object(text_out)
        if not isinstance(answer_obj, dict):
            raise RuntimeError(f"chatgpt Decisions expected JSON object output, got {type(answer_obj).__name__}.")
        usage = completed_response.get("usage") if isinstance(completed_response, dict) else None
        return _parse_chatgpt_decision_response(
            clean_model,
            normalized_questions,
            answer_obj,
            usage,
            completed_response if isinstance(completed_response, dict) else {"text": text_out},
        )


def execute_decision(
    *,
    model: str,
    evidence: Any,
    questions: list[dict[str, Any]] | dict[str, dict[str, Any]],
    replay_cache: AgentReplayCache | None = None,
    use_cache: bool = False,
    replay_scope: str | None = None,
    api_key: str | None = None,
    base_url: str | None = None,
    prompt_cache_key: str | None = None,
    timeout_seconds: float = 15.0,
    http_transport: httpx.BaseTransport | None = None,
    cache_lock: Any | None = None,
) -> DecisionResult:
    """Execute a typed decision request against OpenAI or Gemini with optional replay caching."""
    provider, clean_model = _detect_decision_provider(model)
    normalized_evidence = _normalize_evidence(evidence)
    normalized_questions = _normalize_questions(questions)

    cache_key: str | None = None
    if use_cache and replay_cache is not None:
        cache_payload: dict[str, Any] = {
            "kind": "agent_decision",
            "version": 1,
            "provider": provider,
            "model": clean_model,
            "evidence": normalized_evidence,
            "questions": normalized_questions,
        }
        if replay_scope:
            cache_payload["replay_scope"] = replay_scope
        cache_key = replay_cache.compute_key(cache_payload)
        if cache_lock is not None:
            with cache_lock:
                cached = replay_cache.load(cache_key)
        else:
            cached = replay_cache.load(cache_key)
        if isinstance(cached, dict) and isinstance(cached.get("answers"), dict):
            return DecisionResult.from_dict(cached, cache_hit=True, cache_key=cache_key, latency_ms=0)

    t0 = time.perf_counter()
    if provider == "chatgpt":
        result = _execute_chatgpt_decision(
            clean_model=clean_model,
            normalized_evidence=normalized_evidence,
            normalized_questions=normalized_questions,
            base_url=base_url,
            timeout_seconds=timeout_seconds,
            http_transport=http_transport,
        )
        result.latency_ms = max(int((time.perf_counter() - t0) * 1000), 0)
        result.cache_hit = False
        result.cache_key = cache_key
        if use_cache and replay_cache is not None and cache_key is not None:
            serialized = result.to_dict()
            if cache_lock is not None:
                with cache_lock:
                    replay_cache.save(cache_key, serialized)
            else:
                replay_cache.save(cache_key, serialized)
        return result

    # Hosted runtimes receive LUMIBOT_AI_GATEWAY_* (the same names agents[...].run
    # reads in managed_gateway.py). BOTSPOT_AI_GATEWAY_* stays as a legacy alias.
    managed_gateway_url = str(
        os.environ.get("LUMIBOT_AI_GATEWAY_URL") or os.environ.get("BOTSPOT_AI_GATEWAY_URL") or ""
    ).strip().rstrip("/")
    managed_gateway_token = str(
        os.environ.get("LUMIBOT_AI_GATEWAY_TOKEN") or os.environ.get("BOTSPOT_AI_GATEWAY_TOKEN") or ""
    ).strip()
    use_managed_gateway = False
    has_byok_key = bool(api_key) or (
        bool(os.environ.get("OPENAI_API_KEY"))
        if provider == "openai"
        else bool(os.environ.get("GOOGLE_API_KEY") or os.environ.get("GEMINI_API_KEY"))
    )

    if provider != "nace" and not has_byok_key and not base_url and managed_gateway_url and managed_gateway_token:
        use_managed_gateway = True
        import uuid as _uuid

        url = (
            managed_gateway_url
            if managed_gateway_url.endswith("/v1/decisions")
            else f"{managed_gateway_url}/v1/decisions"
        )
        headers = {
            "Authorization": f"Bearer {managed_gateway_token}",
            "Content-Type": "application/json",
        }
        provider_body = (
            _build_openai_request(
                clean_model,
                normalized_evidence,
                normalized_questions,
                prompt_cache_key=prompt_cache_key,
            )
            if provider == "openai"
            else _build_gemini_request(clean_model, normalized_evidence, normalized_questions)
        )
        body = {
            "requestId": str(_uuid.uuid4()),
            "provider": provider,
            "model": clean_model,
            "serviceTier": "default",
            "input": provider_body.get("input", normalized_evidence),
            "questions": provider_body.get("questions", normalized_questions),
        }
    elif provider == "openai":
        resolved_key = api_key or os.environ.get("OPENAI_API_KEY")
        if not resolved_key:
            raise RuntimeError(
                "OpenAI Decisions API requires OPENAI_API_KEY (or explicit api_key). "
                "Create a key at https://platform.openai.com/api-keys, then set OPENAI_API_KEY in your .env file "
                "or pass api_key=. Setup guide: https://lumibot.lumiwealth.com/agents_decisions.html"
            )
        resolved_base = (base_url or os.environ.get("OPENAI_BASE_URL") or DEFAULT_OPENAI_DECISIONS_BASE_URL).rstrip("/")
        url = resolved_base if resolved_base.endswith("/v1/decisions") else f"{resolved_base}/v1/decisions"
        headers = {
            "Authorization": f"Bearer {resolved_key}",
            "Content-Type": "application/json",
        }
        body = _build_openai_request(
            clean_model,
            normalized_evidence,
            normalized_questions,
            prompt_cache_key=prompt_cache_key,
        )
    elif provider == "nace":
        from lumibot import __version__

        resolved_key = api_key or os.environ.get("NACE_API_KEY")
        if not resolved_key:
            raise RuntimeError("Nace Drex Decisions API requires NACE_API_KEY (or explicit api_key).")
        resolved_base = (base_url or DEFAULT_NACE_DECISIONS_BASE_URL).rstrip("/")
        url = resolved_base if resolved_base.endswith("/v1/decisions") else f"{resolved_base}/v1/decisions"
        headers = {
            "Authorization": f"Bearer {resolved_key}",
            "Content-Type": "application/json",
            "X-Nace-Client": f"lumibot/{__version__}",
            "User-Agent": f"lumibot/{__version__}",
        }
        body = _build_openai_request(clean_model, normalized_evidence, normalized_questions)
    else:
        resolved_key = api_key or os.environ.get("GOOGLE_API_KEY") or os.environ.get("GEMINI_API_KEY")
        if not resolved_key:
            raise RuntimeError(
                "Google Gemini Decisions API requires GOOGLE_API_KEY or GEMINI_API_KEY (or explicit api_key)."
            )
        resolved_base = (base_url or DEFAULT_GEMINI_DECISIONS_BASE_URL).rstrip("/")
        url = resolved_base if resolved_base.endswith("/v1beta/decisions") else f"{resolved_base}/v1beta/decisions"
        headers = {
            "x-goog-api-key": resolved_key,
            "Content-Type": "application/json",
        }
        body = _build_gemini_request(clean_model, normalized_evidence, normalized_questions)

    def _send(target_url: str, send_headers: dict[str, str], send_body: dict[str, Any]) -> httpx.Response:
        if http_transport is not None:
            with httpx.Client(timeout=timeout_seconds, transport=http_transport) as transport_client:
                return transport_client.post(target_url, headers=send_headers, json=send_body)
        return _get_shared_http_client().post(target_url, headers=send_headers, json=send_body, timeout=timeout_seconds)

    response = _send(url, headers, body)
    if use_managed_gateway and response.status_code == 401:
        # Managed tokens are short-lived; renew once, exactly like the agent run path.
        gateway_root = url[: -len("/v1/decisions")]
        renew = _send(f"{gateway_root}/v1/grants/renew", headers, {})
        fresh_token = ""
        if renew.status_code == 200:
            try:
                fresh_token = str((renew.json() or {}).get("accessToken") or "").strip()
            except ValueError:
                fresh_token = ""
        if fresh_token:
            os.environ["LUMIBOT_AI_GATEWAY_TOKEN"] = fresh_token
            headers = {**headers, "Authorization": f"Bearer {fresh_token}"}
            response = _send(url, headers, body)

    if response.status_code >= 400:
        detail = response.text[:500]
        raise RuntimeError(
            f"{provider} Decisions API request failed with HTTP {response.status_code}: {detail}"
        )

    payload = response.json()
    result = _parse_gemini_response(clean_model, payload) if provider == "google" else _parse_openai_response(clean_model, payload)
    result.provider = provider
    result.latency_ms = max(int((time.perf_counter() - t0) * 1000), 0)
    result.cache_hit = False
    result.cache_key = cache_key

    if use_cache and replay_cache is not None and cache_key is not None:
        serialized = result.to_dict()
        if cache_lock is not None:
            with cache_lock:
                replay_cache.save(cache_key, serialized)
        else:
            replay_cache.save(cache_key, serialized)

    return result
