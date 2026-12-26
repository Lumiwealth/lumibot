"""Offline deterministic coverage tests for agents/decisions.py and agents/runtime.py gaps."""

from __future__ import annotations

import asyncio
import base64
import enum
import json
import sys
import threading
import types
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

import httpx
import pytest

from lumibot.components.agents import decisions as dec_mod
from lumibot.components.agents import runtime as rt_mod
from lumibot.components.agents.decisions import (
    DecisionAnswer,
    DecisionResult,
    _build_chatgpt_decision_request,
    _build_gemini_request,
    _build_openai_request,
    _detect_decision_provider,
    _execute_chatgpt_decision,
    _get_shared_http_client,
    _normalize_evidence,
    _normalize_image_spec,
    _normalize_question_type,
    _normalize_questions,
    _parse_chatgpt_decision_response,
    _parse_first_json_object,
    _parse_gemini_response,
    _parse_openai_response,
    execute_decision,
)
from lumibot.components.agents.replay_cache import AgentReplayCache
from lumibot.components.agents.runtime import (
    BoundTool,
    GoogleADKRuntime,
    MCPServer,
    RemoteMCPToolError,
    RuntimeRequest,
    StubAgentRuntime,
    ToolJournalError,
    build_compact_state_snapshot,
)


# ============================================================================
# PART 1: decisions.py gaps
# ============================================================================


def test_decisions_shared_http_client_lifecycle():
    old = dec_mod._SHARED_HTTP_CLIENT
    try:
        dec_mod._SHARED_HTTP_CLIENT = None
        c1 = _get_shared_http_client()
        c2 = _get_shared_http_client()
        assert c1 is c2
        c1.close()
        c3 = _get_shared_http_client()
        assert c3 is not c1
        assert not c3.is_closed
        c3.close()
    finally:
        dec_mod._SHARED_HTTP_CLIENT = old


def test_decision_result_accessors_and_defaults():
    res = DecisionResult(
        model="gpt-6-luna",
        provider="openai",
        answers={
            "p": DecisionAnswer(name="p", type="predicate", value=True, probability=0.8),
            "c": DecisionAnswer(name="c", type="choice", value="buy", choice="buy"),
            "s": DecisionAnswer(name="s", type="score", value=2.0, score=2.0),
            "r": DecisionAnswer(name="r", type="refusal", refused=True, refusal_reason="policy"),
        },
    )
    assert res.get("p") is res.answers["p"]
    assert res.get("missing", "fallback") == "fallback"
    assert res.has_refusal is True

    # probability()
    assert res.probability("p") == pytest.approx(0.8)
    assert res.probability("missing", 0.5) == 0.5
    with pytest.raises(KeyError):
        res.probability("missing")
    assert res.probability("c", -1.0) == -1.0
    with pytest.raises(ValueError, match="predicate probability"):
        res.probability("c")

    # choice()
    assert res.choice("c") == "buy"
    assert res.choice("missing", "hold") == "hold"
    with pytest.raises(KeyError):
        res.choice("missing")
    assert res.choice("p", "hold") == "hold"
    with pytest.raises(ValueError, match="not a choice answer"):
        res.choice("p")

    # score()
    assert res.score("s") == pytest.approx(2.0)
    assert res.score("missing", 0.0) == 0.0
    with pytest.raises(KeyError):
        res.score("missing")
    assert res.score("p", 0.0) == 0.0
    with pytest.raises(ValueError, match="carry a score"):
        res.score("p")


def test_detect_decision_provider_all_branches():
    with pytest.raises(ValueError, match="non-empty"):
        _detect_decision_provider("   ")
    assert _detect_decision_provider("chatgpt/gpt-6-luna") == ("chatgpt", "gpt-6-luna")
    assert _detect_decision_provider("openai/gpt-6-luna") == ("openai", "gpt-6-luna")
    assert _detect_decision_provider("google/gemini-decision-1") == ("google", "gemini-decision-1")
    assert _detect_decision_provider("models/gemini-decision-1") == ("google", "gemini-decision-1")
    assert _detect_decision_provider("gemini-decision-1") == ("google", "gemini-decision-1")
    assert _detect_decision_provider("gpt-6-luna") == ("openai", "gpt-6-luna")
    with pytest.raises(ValueError, match="Unsupported decision model"):
        _detect_decision_provider("anthropic/claude-opus")


def test_normalize_image_spec_all_variants(tmp_path: Path):
    img_png = tmp_path / "chart.png"
    img_png.write_bytes(b"\x89PNG\r\n")
    img_unknown = tmp_path / "chart.unknownext"
    img_unknown.write_bytes(b"RAW")

    spec_path = _normalize_image_spec(img_png)
    assert spec_path["mime_type"] == "image/png"
    assert spec_path["data_base64"] == base64.b64encode(b"\x89PNG\r\n").decode("ascii")
    assert spec_path["image_url"].startswith("data:image/png;base64,")

    spec_unknown = _normalize_image_spec(img_unknown)
    assert spec_unknown["mime_type"] == "image/png"

    spec_bytes = _normalize_image_spec(bytearray(b"abc"))
    assert spec_bytes["mime_type"] == "image/png"
    assert spec_bytes["data_base64"] == base64.b64encode(b"abc").decode("ascii")

    spec_dict_url = _normalize_image_spec({"image_url": "https://example.com/a.png"})
    assert spec_dict_url == {"image_url": "https://example.com/a.png"}

    spec_dict_bytes = _normalize_image_spec({"image_bytes": b"xyz", "mime_type": "image/jpeg"})
    assert spec_dict_bytes["mime_type"] == "image/jpeg"

    spec_dict_path = _normalize_image_spec({"image_path": str(img_png)})
    assert spec_dict_path["mime_type"] == "image/png"

    spec_data_uri = _normalize_image_spec("data:image/webp;base64,QUJD")
    assert spec_data_uri == {"mime_type": "image/webp", "data_base64": "QUJD", "image_url": "data:image/webp;base64,QUJD"}

    spec_data_uri_empty_mime = _normalize_image_spec("data:;base64,QUJD")
    assert spec_data_uri_empty_mime["mime_type"] == "image/png"

    with pytest.raises(ValueError, match="Unsupported image evidence"):
        _normalize_image_spec({"unrelated": 1})
    with pytest.raises(ValueError, match="Unsupported image evidence"):
        _normalize_image_spec(12345)


def test_normalize_evidence_all_variants():
    assert _normalize_evidence("hello") == {"kind": "text", "text": "hello"}
    msgs = [{"role": "user", "content": "hi"}]
    assert _normalize_evidence(msgs) == {"kind": "messages", "messages": msgs}

    parts_in = [
        {"type": "input_text", "text": "alpha"},
        {"type": "input_json", "data": {"k": 1}},
        {"type": "input_image", "image_url": "https://example.com/i.png"},
    ]
    norm_parts = _normalize_evidence(parts_in)
    assert norm_parts["kind"] == "parts"
    assert len(norm_parts["parts"]) == 3

    assert _normalize_evidence([1, 2, 3]) == {"kind": "json", "data": [1, 2, 3]}

    mm = _normalize_evidence({"text": "t", "json": {"a": 1}, "image": b"123", "images": ["https://x/y.png"]})
    assert mm["kind"] == "parts"
    assert [p["type"] for p in mm["parts"]] == ["input_text", "input_json", "input_image", "input_image"]

    mm_only_img = _normalize_evidence({"image": "https://x/z.png"})
    assert mm_only_img["kind"] == "parts"
    assert len(mm_only_img["parts"]) == 1

    assert _normalize_evidence({"symbol": "SPY", "price": 500}) == {"kind": "json", "data": {"symbol": "SPY", "price": 500}}
    assert _normalize_evidence(42) == {"kind": "text", "text": "42"}


def test_normalize_questions_validation_and_shapes():
    with pytest.raises(ValueError, match="Unsupported decision question type"):
        _normalize_question_type("invalid")

    with pytest.raises(ValueError, match="must be a dict"):
        _normalize_questions({"q1": "not-a-dict"})  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="non-empty list"):
        _normalize_questions("bad")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="At least one"):
        _normalize_questions([])

    with pytest.raises(ValueError, match="unique non-empty names"):
        _normalize_questions([
            {"name": "dup", "type": "predicate", "instructions": "a"},
            {"name": "dup", "type": "predicate", "instructions": "b"},
        ])

    with pytest.raises(ValueError, match="requires non-empty 'instructions'"):
        _normalize_questions([{"name": "q", "type": "predicate"}])

    with pytest.raises(ValueError, match="at least 2 choices"):
        _normalize_questions([{"name": "c", "type": "choice", "instructions": "pick", "choices": ["only_one"]}])

    with pytest.raises(ValueError, match="at least 2 ordered levels"):
        _normalize_questions([{"name": "s", "type": "score", "instructions": "rate", "levels": ["only_one"]}])

    qs = _normalize_questions(
        {
            "c_dict": {
                "type": "choice",
                "prompt": "pick one",
                "criteria": {"a": "desc A", "b": ""},
            },
            "c_list": {
                "type": "choice",
                "instructions": "pick list",
                "choices": [{"value": "x"}, {"value": "y", "description": "why"}, "z"],
            },
            "s_dict": {
                "type": "score",
                "instructions": "score dict",
                "legend": {"1": "med", "0": "low", "2": "high"},
            },
            "s_list": {
                "type": "score",
                "instructions": "score list",
                "levels": [{"label": "bad"}, {"label": "good", "description": "very good"}, "great"],
            },
        }
    )
    assert len(qs) == 4
    assert qs[0]["choices"] == [{"value": "a", "description": "desc A"}, {"value": "b", "description": "b"}]
    assert qs[1]["choices"][0] == {"value": "x"}
    assert qs[1]["choices"][2] == {"value": "z", "description": "z"}
    assert [lvl["label"] for lvl in qs[2]["levels"]] == ["low", "med", "high"]
    assert qs[3]["levels"][0] == {"label": "bad"}
    assert qs[3]["levels"][1] == {"label": "good", "description": "very good"}


def test_openai_gemini_chatgpt_request_and_response_parsers():
    # _build_openai_request with messages & json & parts
    qs = _normalize_questions([
        {"name": "p", "type": "predicate", "instructions": [{"type": "text", "text": "Is bullish?"}]},
        {"name": "c", "type": "choice", "instructions": "Pick", "choices": [{"value": "buy"}, {"value": "sell", "description": "Exit"}]},
        {"name": "s", "type": "score", "instructions": "Rate", "levels": ["low", "high"]},
    ])
    req_msg = _build_openai_request("gpt-6-luna", _normalize_evidence([{"role": "user", "content": "hi"}]), qs)
    assert req_msg["input"] == [{"role": "user", "content": "hi"}]
    req_json = _build_openai_request("gpt-6-luna", _normalize_evidence({"a": 1}), qs)
    assert req_json["input"][0]["content"][0]["type"] == "input_json"

    # _parse_openai_response edge branches
    parsed_oai = _parse_openai_response(
        "gpt-6-luna",
        {
            "answers": [
                "not-a-dict",
                {"type": "refusal", "name": "r", "reason": "blocked"},
                {"type": "choice", "name": "c", "choice": "buy", "probabilities": {"buy": 0.9, "sell": 0.1}},
                {"type": "score", "name": "s", "score": 1.0, "probabilities": {"low": 0.2, "high": 0.8}},
                {"type": "score", "name": "s2", "score": 0.5, "probabilities": [{"value": 0, "probability": 0.5}]},
                {"type": "unknown", "name": "u"},
            ],
            "usage": "not-a-dict",
        },
    )
    assert parsed_oai["r"].refused is True and parsed_oai["r"].refusal_reason == "blocked"
    assert parsed_oai["c"].probabilities == {"buy": 0.9, "sell": 0.1}
    assert parsed_oai["s"].probabilities == {"low": 0.2, "high": 0.8}
    assert parsed_oai["s2"].probabilities == {"0": 0.5}
    assert parsed_oai.usage is None

    # _build_gemini_request with json, messages, parts (base64 & uri)
    gem_json = _build_gemini_request("gemini-decision-1", _normalize_evidence({"a": 1}), qs)
    assert gem_json["input"] == '{"a":1}'
    assert gem_json["questions"]["p"]["instructions"] == "Is bullish?"
    gem_msgs = _build_gemini_request("models/gemini-decision-1", _normalize_evidence([{"role": "user", "content": "m"}]), qs)
    assert gem_msgs["model"] == "models/gemini-decision-1"
    assert '"role"' in gem_msgs["input"]
    gem_parts = _build_gemini_request(
        "gemini-decision-1",
        _normalize_evidence({"text": "hi", "json": {"x": 2}, "images": [b"imgbytes", "https://example.com/a.png"]}),
        qs,
    )
    assert [p["type"] for p in gem_parts["input"]] == ["text", "text", "image", "image"]
    assert "data" in gem_parts["input"][2] and "uri" in gem_parts["input"][3]

    # _parse_gemini_response: list answers, dict/list legends, refusal, usage variants
    parsed_gem_list = _parse_gemini_response(
        "gemini-decision-1",
        {
            "answers": [
                "skip-me",
                {"name": "p", "type": "predicate", "probability": 0.65},
                {"name": "c", "type": "choice", "choice": "buy", "probabilities": "not-dict"},
                {"name": "s_dict_leg", "type": "score", "score": 1.0, "probabilities": {"0": 0.3, "1": 0.7}, "legend": {"0": "lo", "1": "hi"}},
                {"name": "s_list_leg", "type": "score", "score": 1.0, "probabilities": {"0": 0.4, "1": 0.6}, "legend": ["lo", "hi"]},
                {"name": "s_no_leg", "type": "score", "score": 0.5, "probabilities": {"a": 0.5}},
                {"name": "s_arr_dict", "type": "score", "score": 1.0, "probabilities": [{"label": "lo", "probability": 0.2}, {"value": 1, "probability": 0.8}]},
                {"name": "s_arr_dleg", "type": "score", "score": 1.0, "probabilities": [0.2, 0.8], "legend": {"0": "zero", "1": "one"}},
                {"name": "s_arr_lleg", "type": "score", "score": 1.0, "probabilities": [0.1, 0.9], "legend": ["zero", "one"]},
                {"name": "s_arr_noleg", "type": "score", "score": 1.0, "probabilities": [0.5, 0.5]},
                {"name": "ref", "type": "refusal", "refusal": "safety"},
                {"name": "other", "type": "weird"},
            ],
            "usage": {"inputTokens": 100, "totalTokens": 120},
        },
    )
    assert parsed_gem_list["p"].probability == pytest.approx(0.65)
    assert parsed_gem_list["c"].probabilities == {}
    assert parsed_gem_list["s_dict_leg"].probabilities == {"lo": 0.3, "hi": 0.7}
    assert parsed_gem_list["s_list_leg"].probabilities == {"lo": 0.4, "hi": 0.6}
    assert parsed_gem_list["s_no_leg"].probabilities == {"a": 0.5}
    assert parsed_gem_list["s_arr_dict"].probabilities == {"lo": 0.2, "1": 0.8}
    assert parsed_gem_list["s_arr_dleg"].probabilities == {"zero": 0.2, "one": 0.8}
    assert parsed_gem_list["s_arr_lleg"].probabilities == {"zero": 0.1, "one": 0.9}
    assert parsed_gem_list["s_arr_noleg"].probabilities == {"0": 0.5, "1": 0.5}
    assert parsed_gem_list["ref"].refused is True
    assert parsed_gem_list.usage["total_input_tokens"] == 100
    assert parsed_gem_list.usage["total_output_tokens"] == 20
    assert parsed_gem_list.usage["total_tokens"] == 120

    # _parse_gemini_response: invalid answers type & non-dict dict item & derived total_tokens
    parsed_gem_bad = _parse_gemini_response(
        "gemini-decision-1",
        {"answers": "bad", "usage": {"input_tokens": 50, "output_tokens": 5}},
    )
    assert parsed_gem_bad.answers == {}
    assert parsed_gem_bad.usage["total_tokens"] == 55

    parsed_gem_dict_skip = _parse_gemini_response("gemini-decision-1", {"answers": {"a": "not-a-dict"}})
    assert parsed_gem_dict_skip.answers == {}

    # _build_chatgpt_decision_request for all evidence kinds
    cg_json = _build_chatgpt_decision_request("gpt-6-luna", _normalize_evidence({"k": 1}), qs)
    assert cg_json["input"][0]["content"] == '{"k":1}'
    cg_msgs = _build_chatgpt_decision_request("gpt-6-luna", _normalize_evidence([{"role": "user", "content": "hi"}]), qs)
    assert cg_msgs["input"] == [{"role": "user", "content": "hi"}]
    cg_parts = _build_chatgpt_decision_request(
        "gpt-6-luna",
        _normalize_evidence({"text": "t", "json": {"x": 1}, "image": "https://example.com/p.png"}),
        qs,
    )
    assert [p["type"] for p in cg_parts["input"][0]["content"]] == ["input_text", "input_text", "input_image"]

    # _parse_first_json_object
    assert _parse_first_json_object('```json\n{"a": 1}\n```') == {"a": 1}
    assert _parse_first_json_object('Here is the JSON: {"b": 2} trailing') == {"b": 2}
    with pytest.raises(json.JSONDecodeError):
        _parse_first_json_object("no json braces here")

    # _parse_chatgpt_decision_response skips non-dict answer entries
    cg_res = _parse_chatgpt_decision_response(
        "gpt-6-luna",
        qs,
        {"p": "not-a-dict", "c": {"choice": "buy", "confidence": 0.9}, "s": {"score": 5.0, "confidence": 0.8}},
        None,
        {},
    )
    assert "p" not in cg_res.answers
    assert cg_res["s"].score == pytest.approx(1.0)  # clamped to max_score=1.0


def test_execute_chatgpt_decision_paths(monkeypatch, tmp_path: Path):
    from lumibot.components.agents import chatgpt_auth

    p1 = tmp_path / "p1.json"
    p2 = tmp_path / "p2.json"
    qs = _normalize_questions([{"name": "ok", "type": "predicate", "instructions": "Ok?"}])
    ev = _normalize_evidence("check")

    # 1. Cooling profile switches to alt; SSE completed fallback without deltas; base_url without /responses
    monkeypatch.setattr(chatgpt_auth, "profile_path", lambda: p1)
    monkeypatch.setattr(chatgpt_auth, "is_cooling", lambda p: p == p1)
    monkeypatch.setattr(chatgpt_auth, "next_connected_profile", lambda p: p2 if p == p1 else None)
    monkeypatch.setattr(chatgpt_auth, "access_token", lambda p: f"tok-{p.stem}")
    exhausted: list[Path] = []
    monkeypatch.setattr(chatgpt_auth, "mark_exhausted", lambda p: exhausted.append(p))

    def sse_completed_handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://custom.local/v1/responses"
        assert request.headers["authorization"] == "Bearer tok-p2"
        sse = (
            "event: ping\n"
            "data: \n"
            'data: {"type":"response.completed","response":{"output":[{"type":"message","content":[{"text":"{\\"ok\\":{\\"probability\\":0.77}}"}]}],"usage":{"input_tokens":10}}}\n'
            "data: [DONE]\n"
        )
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=sse.encode())

    res = _execute_chatgpt_decision(
        clean_model="gpt-6-luna",
        normalized_evidence=ev,
        normalized_questions=qs,
        base_url="https://custom.local/v1",
        timeout_seconds=5.0,
        http_transport=httpx.MockTransport(sse_completed_handler),
    )
    assert res.probability("ok") == pytest.approx(0.77)

    # 2. HTTP 429 rotates profile -> application/json response succeeds
    monkeypatch.setattr(chatgpt_auth, "is_cooling", lambda p: False)
    calls = {"n": 0}

    def rotate_429_then_json(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, json={"error": {"code": "rate_limit_exceeded"}})
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"output": [{"type": "message", "content": [{"text": '{"ok":{"probability":0.6}}'}]}]},
        )

    res2 = _execute_chatgpt_decision(
        clean_model="gpt-6-luna",
        normalized_evidence=ev,
        normalized_questions=qs,
        base_url=None,
        timeout_seconds=5.0,
        http_transport=httpx.MockTransport(rotate_429_then_json),
    )
    assert res2.probability("ok") == pytest.approx(0.6)
    assert p1 in exhausted

    # 3. Non-JSON HTTP 500 error raises RuntimeError
    def err_500(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, content=b"internal crash")

    with pytest.raises(RuntimeError, match="HTTP 500"):
        _execute_chatgpt_decision(
            clean_model="gpt-6-luna",
            normalized_evidence=ev,
            normalized_questions=qs,
            base_url=None,
            timeout_seconds=5.0,
            http_transport=httpx.MockTransport(err_500),
        )

    # 4. SSE stream usage-limit error rotates profile -> then delta succeeds
    usage_code = next(iter(chatgpt_auth.USAGE_LIMIT_CODES))
    calls["n"] = 0

    def sse_usage_limit_then_delta(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            sse = f'data: {{"type":"response.failed","response":{{"error":{{"code":"{usage_code}"}}}}}}\n'
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=sse.encode())
        sse = (
            'data: {"type":"response.output_text.delta","delta":"{\\"ok\\":{\\"probability\\":0.91}}"}\n'
            'data: {"type":"response.completed","response":{"usage":{"input_tokens":5}}}\n'
        )
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=sse.encode())

    res3 = _execute_chatgpt_decision(
        clean_model="gpt-6-luna",
        normalized_evidence=ev,
        normalized_questions=qs,
        base_url=None,
        timeout_seconds=5.0,
        http_transport=httpx.MockTransport(sse_usage_limit_then_delta),
    )
    assert res3.probability("ok") == pytest.approx(0.91)

    # 5. SSE stream non-retryable error raises RuntimeError
    def sse_fatal(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=b'data: {"type":"error","error":{"code":"bad_request","message":"oops"}}\n',
        )

    with pytest.raises(RuntimeError, match="stream failed"):
        _execute_chatgpt_decision(
            clean_model="gpt-6-luna",
            normalized_evidence=ev,
            normalized_questions=qs,
            base_url=None,
            timeout_seconds=5.0,
            http_transport=httpx.MockTransport(sse_fatal),
        )

    # 6. Transport error retries once then succeeds; two transport errors raise
    calls["n"] = 0

    def flaky_transport(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ReadTimeout("timeout")
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"output": [{"type": "message", "content": [{"text": '{"ok":{"probability":0.55}}'}]}]},
        )

    res4 = _execute_chatgpt_decision(
        clean_model="gpt-6-luna",
        normalized_evidence=ev,
        normalized_questions=qs,
        base_url=None,
        timeout_seconds=5.0,
        http_transport=httpx.MockTransport(flaky_transport),
    )
    assert res4.probability("ok") == pytest.approx(0.55)

    def always_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    with pytest.raises(httpx.ConnectError):
        _execute_chatgpt_decision(
            clean_model="gpt-6-luna",
            normalized_evidence=ev,
            normalized_questions=qs,
            base_url=None,
            timeout_seconds=5.0,
            http_transport=httpx.MockTransport(always_timeout),
        )

    # 7. Empty output text & non-dict JSON output
    def empty_out(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": "application/json"}, json={"output": []})

    with pytest.raises(RuntimeError, match="empty output text"):
        _execute_chatgpt_decision(
            clean_model="gpt-6-luna",
            normalized_evidence=ev,
            normalized_questions=qs,
            base_url=None,
            timeout_seconds=5.0,
            http_transport=httpx.MockTransport(empty_out),
        )

    def list_out(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"output": [{"type": "message", "content": [{"text": "[1, 2, 3]"}]}]},
        )

    with pytest.raises(RuntimeError, match="expected JSON object"):
        _execute_chatgpt_decision(
            clean_model="gpt-6-luna",
            normalized_evidence=ev,
            normalized_questions=qs,
            base_url=None,
            timeout_seconds=5.0,
            http_transport=httpx.MockTransport(list_out),
        )


def test_execute_decision_cache_lock_gateway_renewal_and_errors(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "rc"))
    cache = AgentReplayCache()
    lock = threading.Lock()
    qs = [{"name": "ok", "type": "predicate", "instructions": "Ok?"}]

    # Missing keys
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_TOKEN", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_TOKEN", raising=False)

    with pytest.raises(RuntimeError, match="GOOGLE_API_KEY"):
        execute_decision(model="gemini-decision-1", evidence="hi", questions=qs)

    # ChatGPT execute_decision with cache + cache_lock (miss then hit)
    from lumibot.components.agents import chatgpt_auth

    p1 = tmp_path / "p1.json"
    monkeypatch.setattr(chatgpt_auth, "profile_path", lambda: p1)
    monkeypatch.setattr(chatgpt_auth, "is_cooling", lambda p: False)
    monkeypatch.setattr(chatgpt_auth, "access_token", lambda p: "tok")

    def cg_ok(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"output": [{"type": "message", "content": [{"text": '{"ok":{"probability":0.88}}'}]}]},
        )

    r1 = execute_decision(
        model="chatgpt/gpt-6-luna",
        evidence="ev",
        questions=qs,
        replay_cache=cache,
        use_cache=True,
        replay_scope="scope1",
        cache_lock=lock,
        http_transport=httpx.MockTransport(cg_ok),
    )
    assert r1.cache_hit is False
    r2 = execute_decision(
        model="chatgpt/gpt-6-luna",
        evidence="ev",
        questions=qs,
        replay_cache=cache,
        use_cache=True,
        replay_scope="scope1",
        cache_lock=lock,
        http_transport=httpx.MockTransport(cg_ok),
    )
    assert r2.cache_hit is True

    # ChatGPT execute_decision without cache_lock
    r3 = execute_decision(
        model="chatgpt/gpt-6-luna",
        evidence="ev2",
        questions=qs,
        replay_cache=cache,
        use_cache=True,
        http_transport=httpx.MockTransport(cg_ok),
    )
    assert r3.cache_hit is False

    # Managed gateway 401 -> renew returns invalid JSON -> fails with HTTP 401
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gw.local")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "old-tok")

    def gw_bad_renew(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/v1/grants/renew"):
            return httpx.Response(200, content=b"not-json")
        return httpx.Response(401, content=b"expired")

    with pytest.raises(RuntimeError, match="HTTP 401"):
        execute_decision(
            model="gpt-6-luna",
            evidence="ev",
            questions=qs,
            http_transport=httpx.MockTransport(gw_bad_renew),
        )

    # Default shared client path (http_transport=None) + cache_lock save
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_TOKEN", raising=False)
    fake_client = httpx.Client(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                json={"answers": [{"type": "predicate", "name": "ok", "probability": 0.72}]},
            )
        )
    )
    monkeypatch.setattr(dec_mod, "_get_shared_http_client", lambda: fake_client)
    try:
        r_shared = execute_decision(
            model="gpt-6-luna",
            evidence="ev_shared",
            questions=qs,
            api_key="test-key",
            replay_cache=cache,
            use_cache=True,
            cache_lock=lock,
        )
        assert r_shared.probability("ok") == pytest.approx(0.72)
    finally:
        fake_client.close()


# ============================================================================
# PART 2: runtime.py gaps
# ============================================================================


def test_runtime_tool_names_audit_and_circuit_breaker():
    assert rt_mod._tool_function_name("!!!") == "tool"
    assert rt_mod._tool_function_name("123abc") == "tool_123abc"
    assert rt_mod._is_circuit_breaker_eligible("") is False
    assert rt_mod._is_circuit_breaker_eligible("submit_order") is False
    assert rt_mod._is_circuit_breaker_eligible("orders_submit_order") is False
    assert rt_mod._is_circuit_breaker_eligible("web_search") is True

    # _extract_tool_error_message
    assert rt_mod._extract_tool_error_message("not-dict") == ""
    assert rt_mod._extract_tool_error_message({"error": {"message": "boom"}}) == "boom"
    assert rt_mod._extract_tool_error_message({"error": {"code": "E404"}}) == "E404"
    assert rt_mod._extract_tool_error_message({"error": "plain"}) == "plain"
    assert rt_mod._extract_tool_error_message({"error": 123}) == ""

    # _write_private_tool_audit with coroutine & sync error
    async def async_cb(rec):
        return rec

    with pytest.raises(ToolJournalError, match="before invocation"):
        rt_mod._write_private_tool_audit({"tool_journal_callback": async_cb}, {"a": 1}, before=True)

    class _AwaitableObj:
        def __await__(self):
            yield

    with pytest.raises(ToolJournalError, match="after invocation"):
        rt_mod._write_private_tool_audit({"tool_journal_callback": lambda r: _AwaitableObj()}, {"a": 1}, before=False)

    # _start_agent_tool_audit non-list tool_calls
    with pytest.raises(ValueError, match="unavailable"):
        rt_mod._start_agent_tool_audit("t", {}, (), "check", {"tool_calls": "bad"})


def test_runtime_truncation_compaction_and_bound_payload():
    assert "DuckDB" in rt_mod._truncation_hint_for_tool("market_historical_prices")
    assert "include_strikes=False" in rt_mod._truncation_hint_for_tool("options_get_chain")
    assert "WHERE" in rt_mod._truncation_hint_for_tool("duckdb_query")
    assert "start/max_chars" in rt_mod._truncation_hint_for_tool("read_document")
    assert "smaller limit" in rt_mod._truncation_hint_for_tool("web_search")
    assert "narrower slice" in rt_mod._truncation_hint_for_tool("custom_tool")

    # _compact_value_for_tool_budget deep nesting + wide nested dict + non-json object
    class _Opaque:
        pass

    opaque = _Opaque()
    assert rt_mod._compact_value_for_tool_budget(opaque, max_string_chars=50, max_list_items=4, max_dict_keys=4) is opaque

    deep_short = {"a": {"b": {"c": {"d": {"e": {"x": 1}}}}}}
    comp_short = rt_mod._compact_value_for_tool_budget(deep_short, max_string_chars=50, max_list_items=4, max_dict_keys=4)
    assert comp_short["a"]["b"]["c"]["d"]["e"] == {"x": 1}

    deep_long = {"a": {"b": {"c": {"d": {"e": {"x": "Z" * 200}}}}}}
    comp_long = rt_mod._compact_value_for_tool_budget(deep_long, max_string_chars=60, max_list_items=4, max_dict_keys=4)
    assert isinstance(comp_long["a"]["b"]["c"]["d"]["e"], str)

    wide_nested = {"top": {f"k{i}": i for i in range(12)}}
    comp_wide = rt_mod._compact_value_for_tool_budget(wide_nested, max_string_chars=100, max_list_items=4, max_dict_keys=4)
    assert comp_wide["top"]["_lumibot_omitted_keys_count"] == 8

    # _bound_tool_result_payload exempt, non-positive budget, non-serializable, oversized list, hard-bounded dict
    assert rt_mod._bound_tool_result_payload("account_positions", {"big": "x" * 1000}, max_chars=100) == {"big": "x" * 1000}
    assert rt_mod._bound_tool_result_payload("web_search", {"a": 1}, max_chars=0) == {"a": 1}

    class _BadStr:
        def __str__(self):
            raise RuntimeError("cannot str")

    bad_obj = _BadStr()
    assert rt_mod._bound_tool_result_payload("web_search", bad_obj, max_chars=50) is bad_obj

    big_list = ["row_" + ("x" * 200) for _ in range(50)]
    bounded_list = rt_mod._bound_tool_result_payload("web_search", big_list, max_chars=2000)
    assert bounded_list["lumibot_response_truncated"] is True
    assert "data" in bounded_list

    # Extreme dict with many keys so all progressive passes still exceed tiny max_chars -> hard summary
    huge_dict = {f"key_{i:03d}": "V" * 400 for i in range(60)}
    huge_dict["status"] = "ok"
    huge_dict["count"] = 60
    bounded_hard = rt_mod._bound_tool_result_payload("custom_tool", huge_dict, max_chars=600)
    assert bounded_hard["lumibot_response_truncated"] is True
    assert bounded_hard["status"] == "ok"
    assert bounded_hard["count"] == 60
    assert "preview" in bounded_hard
    assert "top_level_keys" in bounded_hard


def test_runtime_wrap_tool_callable_breaker_audit_and_post_wait():
    # Circuit breaker open with _purpose + journal finish error
    journal_calls: list[dict] = []
    fail_second = {"fail": False}

    def journal_cb(rec: dict) -> None:
        journal_calls.append(rec)
        if fail_second["fail"] and rec.get("status") != "started":
            raise RuntimeError("disk full")

    def flaky_fetch(url: str = ""):
        raise RuntimeError("404 not found")

    bt = BoundTool(name="http_request", description="fetch", function=flaky_fetch)
    ctx: dict = {"tool_journal_callback": journal_cb, "tool_calls": []}
    wrapped = rt_mod._wrap_tool_callable(bt, ctx, _purpose="fetch data")

    r1 = wrapped(url="https://example.com/missing")
    assert r1["tool_error"] is True
    # 404 on URL immediately opens breaker; next call hits open breaker WITH _purpose
    r2 = wrapped(url="https://example.com/missing")
    assert r2["circuit_breaker_open"] is True

    # Open breaker + journal failure on finish returns tool_error payload
    fail_second["fail"] = True
    r3 = wrapped(url="https://example.com/missing")
    assert r3["tool_error"] is True

    # Normal call + journal failure on finish returns tool_error payload
    bt_ok = BoundTool(name="web_search", description="s", function=lambda q="": {"ok": True})
    w_ok = rt_mod._wrap_tool_callable(bt_ok, ctx, _purpose="search")
    r4 = w_ok(q="spy")
    assert r4["tool_error"] is True

    # orders_wait_for_terminal sets post_wait_account_complete
    ctx2: dict = {"tool_calls": []}
    bt_wait = BoundTool(
        name="orders_wait_for_terminal",
        description="wait",
        function=lambda: {"ok": True, "account_snapshot": {"complete": True}},
    )
    w_wait = rt_mod._wrap_tool_callable(bt_wait, ctx2)
    w_wait()
    assert ctx2["tool_calls"][-1]["post_wait_account_complete"] is True


def test_runtime_agent_purpose_toolset_and_schema_pruning():
    # AgentPurposeToolset fallback when _list_skills raises & get_auth_config/close
    class _FakeToolset:
        def _list_skills(self):
            raise RuntimeError("skill err")

        async def get_tools(self, readonly_context=None):
            return []

        async def get_tools_with_prefix(self, readonly_context=None):
            return []

        async def process_llm_request(self, *, tool_context, llm_request):
            llm_request.called = True

        def get_auth_config(self):
            return {"auth": "none"}

        async def close(self):
            self.closed = True

    ft = _FakeToolset()
    wrapped_ts = rt_mod._agent_toolset_with_purpose(ft, {"tool_calls": []})
    req = SimpleNamespace(called=False, append_instructions=lambda x: None)
    asyncio.run(wrapped_ts.process_llm_request(tool_context=None, llm_request=req))
    assert req.called is True
    assert wrapped_ts.get_auth_config() == {"auth": "none"}
    asyncio.run(wrapped_ts.close())
    assert ft.closed is True

    # _is_provider_safe_function_name & _normalize_tool_name_typo
    assert rt_mod._is_provider_safe_function_name("") is False
    assert rt_mod._is_provider_safe_function_name("bad name") is False
    assert rt_mod._is_provider_safe_function_name("a" * 129) is False
    assert rt_mod._normalize_tool_name_typo("   ") == ""
    assert rt_mod._normalize_tool_name_typo("options_find_ expiration") == "options_find_expiration"

    # _compact_json_schema edge cases
    assert rt_mod._compact_json_schema("not-dict") == "not-dict"
    compacted = rt_mod._compact_json_schema(
        {
            "title": "DropMe",
            "default": None,
            "$defs": {"Sub": {"title": "SubTitle", "type": "string"}},
            "additionalProperties": {"title": "AP", "type": "integer"},
            "oneOf": [{"type": "string"}, {"type": "integer"}, {"type": "null"}],
        }
    )
    assert "title" not in compacted
    assert "$defs" in compacted and "title" not in compacted["$defs"]["Sub"]
    assert len(compacted["oneOf"]) == 2

    # _prune_tool_declaration_schema edge cases
    assert rt_mod._prune_tool_declaration_schema("x", "not-dict") == "not-dict"  # type: ignore[arg-type]
    assert rt_mod._prune_tool_declaration_schema("x", {"type": "object"}) == {"type": "object"}

    pruned_pos = rt_mod._prune_tool_declaration_schema(
        "account_positions",
        {
            "type": "object",
            "properties": {
                "symbol": {"type": "string"},
                "asset_type": {"type": "string"},
                "expiration": {"type": "string"},
            },
        },
        strip_option_params=True,
    )
    assert "asset_type" not in pruned_pos["properties"]
    assert "expiration" not in pruned_pos["properties"]

    pruned_ord = rt_mod._prune_tool_declaration_schema(
        "orders_submit_order",
        {
            "type": "object",
            "properties": {
                "symbol": {"type": "string"},
                "time_in_force": {"type": "string", "enum": ["day", "gtc"]},
                "order_type": {"type": "string", "enum": ["market", "limit"]},
                "side": {"type": "string", "enum": ["buy", "sell", "buy_to_open", "sell_to_close"]},
            },
        },
        strip_option_params=True,
    )
    assert "enum" not in pruned_ord["properties"]["time_in_force"]
    assert pruned_ord["properties"]["side"]["enum"] == ["buy", "sell"]

    # _build_compact_function_tool edge cases
    class _NoDeclTool:
        def __init__(self, fn):
            self.fn = fn

    t_no_decl = rt_mod._build_compact_function_tool(_NoDeclTool, lambda: None)
    assert isinstance(t_no_decl, _NoDeclTool)

    class _NoneDeclTool:
        def __init__(self, fn):
            self.fn = fn

        def _get_declaration(self):
            return None

    t_none_decl = rt_mod._build_compact_function_tool(_NoneDeclTool, lambda: None)
    assert t_none_decl._get_declaration() is None

    class _FrozenDeclTool:
        __slots__ = ("fn",)

        def __init__(self, fn):
            self.fn = fn

        def _get_declaration(self):
            return None

    t_frozen = rt_mod._build_compact_function_tool(_FrozenDeclTool, lambda: None)
    assert isinstance(t_frozen, _FrozenDeclTool)


def test_runtime_json_safe_structured_content_tool_text_and_events():
    class _Color(enum.Enum):
        RED = "red"

    class _WithDump:
        def model_dump(self, mode="json"):
            return {"dumped": True}

    class _WithBadItems:
        def items(self):
            raise RuntimeError("no items")

    class _WithGoodItems:
        def items(self):
            return [("a", 1)]

    class _WithFloat:
        __slots__ = ("_v",)

        def __init__(self, v):
            self._v = v

        def __float__(self):
            if self._v == "err":
                raise ValueError("nope")
            return float(self._v)

    class _PlainObj:
        __slots__ = ()

        def __str__(self):
            return "plain-str"

    u = UUID("12345678-1234-5678-1234-567812345678")
    assert rt_mod._json_safe_value(u) == str(u)
    assert rt_mod._json_safe_value(_Color.RED) == "red"
    assert rt_mod._json_safe_value((1, 2)) == [1, 2]
    assert rt_mod._json_safe_value(_WithDump()) == {"dumped": True}
    assert rt_mod._json_safe_value(_WithGoodItems()) == {"a": 1}
    assert rt_mod._json_safe_value(_WithFloat(3.5)) == 3.5
    assert rt_mod._json_safe_value(_WithFloat(float("nan"))) is None
    assert isinstance(rt_mod._json_safe_value(_WithFloat("err")), str)
    assert rt_mod._json_safe_value(_PlainObj()) == "plain-str"
    assert rt_mod._json_safe_value(date(2026, 1, 2)) == "2026-01-02"

    assert rt_mod._to_serializable_dict(None) is None
    assert rt_mod._to_serializable_dict({"k": 1}) == {"k": 1}
    assert rt_mod._to_serializable_dict(_WithBadItems()) is None
    assert rt_mod._to_serializable_dict(_WithGoodItems()) == {"a": 1}
    assert rt_mod._to_serializable_dict(SimpleNamespace(x=1)) == {"x": 1}
    assert rt_mod._to_serializable_dict(_PlainObj()) is None

    # _extract_structured_content
    assert rt_mod._extract_structured_content({"structuredContent": {"a": 1}}) == {"a": 1}
    assert rt_mod._extract_structured_content({"content": [{"text": "not-json"}, {"text": "[1,2]"}, {"text": '{"ok":1}'}]}) == {"ok": 1}
    assert rt_mod._extract_structured_content({"plain": 2}) == {"plain": 2}
    assert rt_mod._extract_structured_content(SimpleNamespace(structured_content={"s": 3})) == {"s": 3}
    assert rt_mod._extract_structured_content(SimpleNamespace(structured_content=None)) == {"value": SimpleNamespace(structured_content=None)}

    # _extract_tool_text
    assert rt_mod._extract_tool_text(None) == []
    assert rt_mod._extract_tool_text({"contents": [" hi ", {"text": "yo"}, SimpleNamespace(text="obj"), {"text": "   "}]}) == ["hi", "yo", "obj"]
    assert rt_mod._extract_tool_text(SimpleNamespace(content=[])) == []

    # _normalize_event
    fake_event = SimpleNamespace(
        content=SimpleNamespace(
            parts=[
                SimpleNamespace(thought=True, text="  deep thought "),
                SimpleNamespace(thought=True, text="   "),
                SimpleNamespace(thought=False, text="final answer", function_call=None, function_response=None),
                SimpleNamespace(
                    thought=False,
                    text=None,
                    function_call=SimpleNamespace(name="get_quote", id="c1", args=None, arguments={"symbol": "SPY"}),
                    function_response=None,
                ),
                SimpleNamespace(
                    thought=False,
                    text=None,
                    function_call=None,
                    function_response=SimpleNamespace(
                        name="get_quote",
                        id="c1",
                        response={"content": [{"text": "quote text"}], "structuredContent": {"price": 500}},
                    ),
                ),
            ]
        ),
        usage_metadata=SimpleNamespace(input_tokens=10, output_tokens=5),
    )
    norm = rt_mod._normalize_event(fake_event)
    kinds = [e.kind for e in norm]
    assert "thinking" in kinds
    assert "tool_call" in kinds
    assert "tool_result" in kinds
    assert "usage" in kinds
    assert any(e.kind == "text" and e.tool_name == "get_quote" for e in norm)


def test_runtime_error_classification_retry_after_and_litellm_config(monkeypatch):
    # Timeout parsers
    assert rt_mod._coerce_positive_timeout_seconds("bad") is None
    assert rt_mod._coerce_positive_timeout_seconds(-5) is None
    assert rt_mod._parse_timeout_seconds(None) == (False, None)
    assert rt_mod._parse_timeout_seconds("bad") == (False, None)
    assert rt_mod._parse_timeout_seconds("0") == (True, None)
    assert rt_mod._parse_timeout_seconds("12.5") == (True, 12.5)

    # _classify_agent_error across all branches
    def _exc(name="Exception", msg="err", **attrs):
        cls = type(name, (Exception,), {})
        e = cls(msg)
        for k, v in attrs.items():
            setattr(e, k, v)
        return e

    assert rt_mod._classify_agent_error(_exc(code="provider_quota_exhausted")) == "billing"
    assert rt_mod._classify_agent_error(_exc(code="subscription_sharing_usage_limit_exceeded")) == "billing"
    assert rt_mod._classify_agent_error(_exc(code="eval_call_limit_exceeded")) == "config"
    assert rt_mod._classify_agent_error(_exc(code="protocol_integrity_error")) == "config"
    assert rt_mod._classify_agent_error(_exc(code="provider_auth_failed")) == "auth"
    assert rt_mod._classify_agent_error(_exc(code="invalid_request")) == "config"
    assert rt_mod._classify_agent_error(_exc(name="BillingError")) == "billing"
    assert rt_mod._classify_agent_error(_exc(status_code=402)) == "billing"
    assert rt_mod._classify_agent_error(_exc(status_code=401)) == "auth"
    assert rt_mod._classify_agent_error(_exc(status_code=404)) == "config"
    assert rt_mod._classify_agent_error(_exc(status_code=422)) == "config"
    assert rt_mod._classify_agent_error(_exc(status_code=429)) == "transient"
    assert rt_mod._classify_agent_error(_exc(status_code=503)) == "transient"
    assert rt_mod._classify_agent_error(_exc(code="server_error")) == "transient"
    assert rt_mod._classify_agent_error(_exc(name="CustomUnauthorizedThing")) == "auth"
    assert rt_mod._classify_agent_error(_exc(name="CustomContextWindowFailure")) == "config"
    assert rt_mod._classify_agent_error(_exc(msg="bad api key supplied")) == "auth"
    assert rt_mod._classify_agent_error(_exc(msg="model not found in region")) == "config"
    assert rt_mod._classify_agent_error(_exc(msg="exceeded context window")) == "config"
    assert rt_mod._classify_agent_error(_exc(msg="Object is not JSON serializable")) == "config"
    assert rt_mod._classify_agent_error(_exc(msg="mystery blip")) == "unknown"

    # _is_rate_limit_error
    assert rt_mod._is_rate_limit_error(_exc(code="provider_rate_limited")) is True
    assert rt_mod._is_rate_limit_error(_exc(msg="resource_exhausted")) is True

    # _retry_after_seconds
    e_ms = _exc(response=SimpleNamespace(headers={"retry-after-ms": "2500"}))
    assert rt_mod._retry_after_seconds(e_ms) == pytest.approx(2.5)

    class _BadHeaders:
        def get(self, k):
            raise RuntimeError("boom")

    e_bad_hdr = _exc(response=SimpleNamespace(headers=_BadHeaders()))
    assert rt_mod._retry_after_seconds(e_bad_hdr) is None

    e_date = _exc(retry_after="Wed, 21 Oct 2099 07:28:00 GMT")
    assert rt_mod._retry_after_seconds(e_date) > 0

    e_date_naive = _exc(retry_after="Wed, 21 Oct 2099 07:28:00")
    assert rt_mod._retry_after_seconds(e_date_naive) > 0

    e_bad_date = _exc(retry_after="not-a-date")
    assert rt_mod._retry_after_seconds(e_bad_date) is None

    assert rt_mod._retry_after_seconds(_exc(msg="Please try again in 500 ms")) == pytest.approx(0.5)
    assert rt_mod._retry_after_seconds(_exc(msg="retry after 4.5 seconds")) == pytest.approx(4.5)
    assert rt_mod._retry_after_seconds(_exc(msg='retry_delay: "3.2s"')) == pytest.approx(3.2)

    # _configure_litellm_quietly (ImportError & attribute-set error paths)
    orig_flag = rt_mod._LITELLM_CONFIGURED
    try:
        rt_mod._LITELLM_CONFIGURED = False
        real_import = __import__

        def fail_litellm(name, *a, **kw):
            if name == "litellm":
                raise ImportError("no litellm")
            return real_import(name, *a, **kw)

        with patch("builtins.__import__", side_effect=fail_litellm):
            rt_mod._configure_litellm_quietly()
        assert rt_mod._LITELLM_CONFIGURED is True

        rt_mod._LITELLM_CONFIGURED = False

        class _ReadOnlyLiteLLM:
            def __setattr__(self, k, v):
                raise RuntimeError("readonly")

        monkeypatch.setitem(sys.modules, "litellm", _ReadOnlyLiteLLM())
        rt_mod._configure_litellm_quietly()
        assert rt_mod._LITELLM_CONFIGURED is True
    finally:
        rt_mod._LITELLM_CONFIGURED = orig_flag


def test_runtime_model_limits_pruning_and_thought_stripping(monkeypatch):
    monkeypatch.setenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", "not-an-int")
    assert rt_mod._positive_int_env("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", 1234) == 1234
    monkeypatch.setenv("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", "-5")
    assert rt_mod._positive_int_env("LUMIBOT_AGENT_DEFAULT_CONTEXT_LIMIT_TOKENS", 1234) == 1234

    assert rt_mod._model_context_limit_entry(None) is None
    assert rt_mod._model_context_limit_entry("   ") is None
    assert rt_mod._model_context_limit_tokens(None) is None
    assert rt_mod._model_context_string_limit_chars(None) is None
    assert rt_mod._model_max_output_tokens("") is None
    assert rt_mod._model_requires_max_output_tokens(123) is False
    # _model_max_output_tokens when litellm raises (patch sys.modules["litellm"] before any lookup so
    # importing real litellm does not execute load_dotenv() and pollute os.environ on dev machines)
    rt_mod._MODEL_OUTPUT_LIMIT_CACHE.pop("gemini-99-fake-test", None)
    rt_mod._MODEL_OUTPUT_LIMIT_CACHE.pop("openai/unknown-test-model-xyz", None)
    fake_ll = types.ModuleType("litellm")
    fake_ll.get_model_info = lambda c: (_ for _ in ()).throw(RuntimeError("not found"))  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "litellm", fake_ll)
    assert rt_mod._effective_max_output_tokens("openai/unknown-test-model-xyz", "bad") is None
    assert rt_mod._model_max_output_tokens("gemini-99-fake-test") is None
    rt_mod._MODEL_OUTPUT_LIMIT_CACHE.pop("gemini-99-fake-test", None)
    rt_mod._MODEL_OUTPUT_LIMIT_CACHE.pop("openai/unknown-test-model-xyz", None)

    # _truncate_preserving_edges short max_chars notice fallback
    short = rt_mod._truncate_preserving_edges("A" * 500, 40, label="x")
    assert "Pruned" in short

    # _prune_large_context_strings across str/dict/list/scalar
    pruned_val, count = rt_mod._prune_large_context_strings(
        {"a": "X" * 100, "b": ["Y" * 100, "ok", 5]},
        max_string_chars=50,
    )
    assert count == 2
    assert pruned_val["b"][1] == "ok" and pruned_val["b"][2] == 5

    # _serialized_content_length fallback on exception
    class _BadDump:
        def model_dump(self, mode="json"):
            raise RuntimeError("boom")

    assert rt_mod._serialized_content_length(_BadDump()) > 0
    assert rt_mod._function_response_payload_length(SimpleNamespace()) == 0
    assert rt_mod._function_response_payload_is_pruned(SimpleNamespace()) is False
    assert rt_mod._function_response_payload_is_pruned(SimpleNamespace(function_response=SimpleNamespace(response="str"))) is False
    assert rt_mod._replace_function_response_payload(SimpleNamespace(), "msg") is False

    # _replace_function_response_payload failing assignment
    class _ReadOnlyFR:
        response = {"data": "X" * 1000}

        def __setattr__(self, k, v):
            raise RuntimeError("immutable")

    assert rt_mod._replace_function_response_payload(SimpleNamespace(function_response=_ReadOnlyFR()), "msg") is False

    # _copy_content_without_thought_parts (no parts, no thoughts, model_copy, ctor, fallback mutation)
    c_empty = SimpleNamespace(parts=[])
    assert rt_mod._copy_content_without_thought_parts(c_empty) == (c_empty, False)

    c_no_thought = SimpleNamespace(parts=[SimpleNamespace(thought=False, text="ok")])
    assert rt_mod._copy_content_without_thought_parts(c_no_thought) == (c_no_thought, False)

    class _ModelCopyContent:
        def __init__(self, parts):
            self.parts = parts

        def model_copy(self, update):
            return _ModelCopyContent(update["parts"])

    c_mc = _ModelCopyContent([SimpleNamespace(thought=True), SimpleNamespace(thought=False)])
    c_mc_clean, changed = rt_mod._copy_content_without_thought_parts(c_mc)
    assert changed is True and len(c_mc_clean.parts) == 1

    class _CtorContent:
        def __init__(self, role=None, parts=None):
            self.role = role
            self.parts = parts

    c_ctor = _CtorContent(role="model", parts=[SimpleNamespace(thought=True), SimpleNamespace(thought=False)])
    c_ctor_clean, changed2 = rt_mod._copy_content_without_thought_parts(c_ctor)
    assert changed2 is True and len(c_ctor_clean.parts) == 1

    class _NoCtorContent:
        def __init__(self, required_positional, parts):
            self.parts = parts

    c_mut = _NoCtorContent(1, [SimpleNamespace(thought=True), SimpleNamespace(thought=False)])
    c_mut_clean, changed3 = rt_mod._copy_content_without_thought_parts(c_mut)
    assert changed3 is True and c_mut_clean is c_mut and len(c_mut.parts) == 1


def test_runtime_resolve_model_cerebras_and_snapshot_compaction(monkeypatch):
    # _resolve_model_for_adk edge cases
    sentinel = object()
    assert rt_mod._resolve_model_for_adk(sentinel) is sentinel
    with pytest.raises(ValueError, match="chatgpt/<slug>"):
        rt_mod._resolve_model_for_adk("chatgpt/bad/slug")

    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_TOKEN", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_TOKEN", raising=False)
    monkeypatch.setenv("TOGETHER_API_KEY", "tog-key")
    monkeypatch.delenv("TOGETHERAI_API_KEY", raising=False)

    # CerebrasLiteLlm strips thought parts before calling super().generate_content_async
    fake_lite_mod = types.ModuleType("google.adk.models.lite_llm")

    class _FakeLiteLlm:
        def __init__(self, model, **kwargs):
            self.model = model
            self.kwargs = kwargs

        async def generate_content_async(self, llm_request, stream=False):
            yield {"contents_len": len(llm_request.contents[0].parts)}

    fake_lite_mod.LiteLlm = _FakeLiteLlm  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google.adk.models.lite_llm", fake_lite_mod)

    tog_model = rt_mod._resolve_model_for_adk("together_ai/meta-llama-3")
    assert tog_model.model == "together_ai/meta-llama-3"
    assert rt_mod.os.environ.get("TOGETHERAI_API_KEY") == "tog-key"

    cerebras_model = rt_mod._resolve_model_for_adk("cerebras/llama-3", disable_provider_retries=True)
    assert cerebras_model.kwargs["num_retries"] == 0
    llm_req = SimpleNamespace(
        contents=[SimpleNamespace(role="model", parts=[SimpleNamespace(thought=True), SimpleNamespace(thought=False, text="hi")])]
    )

    async def _collect():
        return [x async for x in cerebras_model.generate_content_async(llm_req)]

    out = asyncio.run(_collect())
    assert out == [{"contents_len": 1}]

    # _fmt_money & _fmt_qty edge cases
    assert rt_mod._fmt_money(True) == "n/a"
    assert rt_mod._fmt_money("not-num") == "not-num"
    assert rt_mod._fmt_money(float("inf")) == "n/a"
    assert rt_mod._fmt_qty(None) == "?"
    assert rt_mod._fmt_qty("bad") == "bad"
    assert rt_mod._fmt_qty(float("nan")) == "?"
    assert rt_mod._fmt_qty(5.0) == "5"
    assert rt_mod._fmt_qty(1.25) == "1.25"

    # build_compact_state_snapshot full branch coverage
    assert build_compact_state_snapshot(None) == ""
    rc = {
        "agent_name": "a1",
        "mode": "live",
        "current_datetime": "2026-12-26T10:00:00Z",
        "timezone": "America/New_York",
        "market": "NYSE",
        "market_clock": {"is_open": True, "seconds_to_close": 3600},
        "account": {"cash": 10000.0, "portfolio_value": 50000.0},
        "benchmark": {"symbol": "SPY"},  # no price
        "account_snapshot": {
            "account_complete": True,
            "positions_complete": False,
            "open_orders_complete": True,
            "positions_total": 15,
            "positions_included": 12,
            "positions_omitted": 3,
            "open_orders_total": 8,
            "open_orders_included": 7,
            "open_orders_omitted": 1,
        },
        "positions": [
            "skip-non-dict",
            {"asset": {"symbol": "USD", "asset_type": "cash"}, "quantity": 10000},
            {"asset": {"symbol": "POLY1", "outcome": "YES"}, "quantity": "bad", "current_price": "bad", "market_value": "bad"},
            *[
                {"asset": {"symbol": f"SYM{i}"}, "quantity": 10 + i, "current_price": 100.0}
                for i in range(11)
            ],
        ],
        "open_orders": [
            "skip-non-dict",
            *[
                {
                    "asset": {"symbol": f"ORD{i}", "outcome": "NO" if i == 0 else ""},
                    "side": "buy",
                    "quantity": 2,
                    "status": "open",
                    "decision_journal": {"secret": 1},
                    "decision_provenance": {"secret": 2},
                }
                for i in range(7)
            ],
        ],
        "recent_orders": [
            "skip",
            {"identifier": "o1", "asset": {"symbol": "AAPL"}, "side": "buy", "quantity": 1, "status": "filled", "avg_fill_price": 200.0},
            {"identifier": "o2", "symbol": "MSFT", "side": "sell", "quantity": 2, "status": "filled"},
            {"identifier": "o3", "symbol": "GOOG", "side": "buy", "quantity": 3, "status": "filled"},
            {"identifier": "o4", "symbol": "NVDA", "side": "buy", "quantity": 4, "status": "filled"},
        ],
        "recent_trades": [
            "skip",
            {"time": "t1", "symbol": "AAPL", "side": "buy", "filled_quantity": 1, "price": 200.0, "status": "fill"},
            {},
            {"time": "t2", "symbol": "MSFT", "side": "sell", "filled_quantity": 2, "price": 400.0, "status": "fill"},
        ],
        "strategy_rules": {"document": {"rules": [{"id": "r1"}]}},
    }
    snap_text = build_compact_state_snapshot(rc, max_tokens=80)
    assert snap_text.endswith("...")
    snap_full = build_compact_state_snapshot(rc, max_tokens=2000)
    assert "benchmark=SPY" in snap_full
    assert "ORD0(NO)" in snap_full
    assert "(+5 more)" in snap_full
    assert "(+4 more)" in snap_full

    # _compact_runtime_context_for_prompt
    assert rt_mod._compact_runtime_context_for_prompt("not-dict") == "not-dict"  # type: ignore[arg-type]
    c_no_snap = rt_mod._compact_runtime_context_for_prompt(rc, snapshot_included=False)
    assert c_no_snap["agent_name"] == "a1"
    assert c_no_snap["market_clock"]["is_open"] is True
    assert "decision_journal" not in c_no_snap["open_orders"][0]
    assert len(c_no_snap["recent_orders"]) == 3
    assert len(c_no_snap["recent_trades"]) == 2
    assert "strategy_rules" in c_no_snap

    c_with_snap = rt_mod._compact_runtime_context_for_prompt(rc, snapshot_included=True)
    assert "agent_name" not in c_with_snap
    assert "account_snapshot" in c_with_snap


def test_runtime_google_adk_helpers_and_run_async(monkeypatch):
    # _maybe_build_gemini_thinking_planner edge branches
    assert GoogleADKRuntime._maybe_build_gemini_thinking_planner(123, SimpleNamespace()) is None
    assert GoogleADKRuntime._maybe_build_gemini_thinking_planner("gemini-decision-1", SimpleNamespace()) is None
    assert GoogleADKRuntime._maybe_build_gemini_thinking_planner("gemini-2.5-flash", SimpleNamespace()) is None
    assert GoogleADKRuntime._maybe_build_gemini_thinking_planner("gemini-3-flash", SimpleNamespace()) is None

    fake_types = SimpleNamespace(ThinkingConfig=lambda include_thoughts=True: {"t": include_thoughts})
    with patch("importlib.import_module", side_effect=ImportError("no planners")):
        assert GoogleADKRuntime._maybe_build_gemini_thinking_planner("google/gemini-3-pro", fake_types) is None

    with patch("importlib.import_module", return_value=SimpleNamespace()):
        assert GoogleADKRuntime._maybe_build_gemini_thinking_planner("models/gemini-3-pro", fake_types) is None

    def bad_planner(**kw):
        raise RuntimeError("boom")

    with patch("importlib.import_module", return_value=SimpleNamespace(BuiltInPlanner=bad_planner)):
        assert GoogleADKRuntime._maybe_build_gemini_thinking_planner("gemini-4-pro", fake_types) is None

    # _before_model_context_pruning_callback
    rt = GoogleADKRuntime()
    req_small = RuntimeRequest(
        agent_name="a",
        model="anthropic/claude-sonnet",
        system_prompt="sys",
        task_prompt=None,
        context={"big": "Z" * 25000},
        runtime_context=None,
        memory_state={"k": "v"},
        memory_notes=[{"note": "M" * 15000}],
        bound_tools=[BoundTool(name="account_positions", description="d", function=lambda: {})],
    )
    cb = rt._before_model_context_pruning_callback(req_small)
    assert cb is not None
    assert cb(None, SimpleNamespace(contents="not-list")) is None
    # Trigger pruning via positional args
    big_parts = [
        SimpleNamespace(function_response=SimpleNamespace(response={"big": "A" * 200_000}))
        for _ in range(6)
    ]
    llm_req_big = SimpleNamespace(contents=[SimpleNamespace(parts=big_parts)])
    assert cb(None, llm_req_big) is None
    assert any(
        isinstance(p.function_response.response, dict) and p.function_response.response.get("lumibot_context_pruned")
        for p in big_parts
    )

    # _build_user_text covers memory_state, pruned memory_notes, empty task_prompt, pruned context
    user_text = rt._build_user_text(req_small)
    assert "Lumibot Memory State JSON:" in user_text
    assert "oversized memory string" in user_text
    assert "Follow your system instructions" in user_text
    assert "oversized context string" in user_text

    # _build_skill_toolset_for_request infers exclusions for standard equity tools
    ts = GoogleADKRuntime._build_skill_toolset_for_request(req_small)
    assert ts is not None

    # _unknown_tool_error_callback
    assert GoogleADKRuntime._unknown_tool_error_callback(error=RuntimeError("other")) is None
    err_res = GoogleADKRuntime._unknown_tool_error_callback(
        tool=SimpleNamespace(name="ghost_tool"),
        error=ValueError("Tool 'ghost_tool' not found. Available tools: a, b\nextra"),
    )
    assert err_res["unknown_tool"] is True and "a, b" in err_res["error"]["message"]

    # Env var timeouts & max attempts
    monkeypatch.setenv("LUMIBOT_AGENT_MODEL_REQUEST_TIMEOUT_SECONDS", "45")
    assert GoogleADKRuntime._model_request_timeout_seconds_for_request(req_small) == 45.0
    monkeypatch.setenv("LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS", "90")
    assert GoogleADKRuntime._run_timeout_seconds_for_request(req_small) == 90.0
    monkeypatch.setenv("LUMIBOT_AGENT_MAX_RUN_ATTEMPTS", "not-int")
    req_bt = RuntimeRequest(
        agent_name="a",
        model="gemini-3-flash",
        system_prompt="sys",
        task_prompt="go",
        context=None,
        runtime_context={"mode": "backtesting"},
        memory_state=None,
        memory_notes=[],
        bound_tools=[BoundTool(name="web_search", description="w", function=lambda: {})],
    )
    assert GoogleADKRuntime._max_attempts_for_request(req_bt) == 2
    monkeypatch.delenv("LUMIBOT_AGENT_MAX_RUN_ATTEMPTS", raising=False)
    monkeypatch.delenv("LUMIBOT_AGENT_MODEL_REQUEST_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS", raising=False)

    # _run_async with mocked ADK classes
    class _FakeSessionService:
        async def create_session(self, **kwargs):
            return None

    class _FakeRunner:
        def __init__(self, agent, app_name):
            self.agent = agent
            self.app_name = app_name
            self.session_service = _FakeSessionService()

        async def run_async(self, **kwargs):
            yield SimpleNamespace(
                content=SimpleNamespace(
                    parts=[
                        SimpleNamespace(
                            thought=False,
                            text=None,
                            function_call=SimpleNamespace(name="web_ search", id="1", args={"q": "x"}),
                            function_response=None,
                        ),
                        SimpleNamespace(thought=False, text="Done!", function_call=None, function_response=None),
                    ]
                ),
                usage_metadata={"input_tokens": 11, "output_tokens": 4},
            )

    class _FakeLlmAgent:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    class _FakeFunctionTool:
        def __init__(self, fn):
            self.fn = fn

    fake_genai_types = SimpleNamespace(
        GenerateContentConfig=lambda **kw: kw,
        Content=lambda role, parts: SimpleNamespace(role=role, parts=parts),
        Part=lambda text: SimpleNamespace(text=text),
        HttpOptions=lambda **kw: SimpleNamespace(**kw),
        HttpRetryOptions=lambda **kw: SimpleNamespace(**kw),
    )

    class _FakeRunConfig:
        def __init__(self, max_llm_calls, **extra):
            if "tool_thread_pool_config" in extra:
                raise TypeError("unsupported arg")
            self.max_llm_calls = max_llm_calls

    fake_run_cfg_mod = SimpleNamespace(
        RunConfig=_FakeRunConfig,
        ToolThreadPoolConfig=lambda max_workers: SimpleNamespace(max_workers=max_workers),
    )

    rt._llm_agent_type = _FakeLlmAgent
    rt._runner_type = _FakeRunner
    rt._genai_types = fake_genai_types
    rt._function_tool_type = _FakeFunctionTool

    req_run = RuntimeRequest(
        agent_name="test_agent",
        model="gemini-2.5-flash",
        system_prompt="sys",
        task_prompt="go",
        context=None,
        runtime_context=None,
        memory_state=None,
        memory_notes=[],
        bound_tools=[BoundTool(name="web_search", description="w", function=lambda q="": {"ok": True})],
        include_builtin_skills=False,
        run_timeout_seconds=0,  # exercises timeout_seconds is None path in run()
    )
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_TOKEN", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_TOKEN", raising=False)

    orig_import_module = rt_mod.importlib.import_module

    def fake_import_module(name, *a, **kw):
        if name == "google.adk.agents.run_config":
            return fake_run_cfg_mod
        return orig_import_module(name, *a, **kw)

    with patch.object(rt_mod.importlib, "import_module", side_effect=fake_import_module):
        res = rt.run(req_run)
    assert res.summary == "Done!"
    assert any(e.kind == "tool_call" and e.tool_name == "web_search" for e in res.events)

    # run() retry with Retry-After and KeyboardInterrupt passthrough
    class _RateLimitErr(Exception):
        status_code = 429
        retry_after = 0.01

    attempt_counter = {"n": 0}

    async def flaky_run_async(req):
        attempt_counter["n"] += 1
        if attempt_counter["n"] == 1:
            raise _RateLimitErr("rate limit")
        return res

    monkeypatch.setattr(rt, "_run_async", flaky_run_async)
    monkeypatch.setattr("time.sleep", lambda s: None)
    assert rt.run(req_run) is res
    assert attempt_counter["n"] == 2

    async def kb_interrupt(req):
        raise KeyboardInterrupt()

    monkeypatch.setattr(rt, "_run_async", kb_interrupt)
    with pytest.raises(KeyboardInterrupt):
        rt.run(req_run)


def test_stub_agent_runtime_all_branches():
    # 1. Scripted events
    stub1 = StubAgentRuntime(
        scripted_events=[
            {"kind": "thinking", "text": "hmm"},
            {"kind": "text", "text": "scripted done"},
        ]
    )
    req1 = RuntimeRequest(
        agent_name="s",
        model="stub",
        system_prompt="sys",
        task_prompt="do",
        context=None,
        runtime_context=None,
        memory_state=None,
        memory_notes=[],
        bound_tools=[],
    )
    r1 = stub1.run(req1)
    assert r1.summary == "scripted done"

    # 2. Unscripted with context + callable tool returning non-dict
    stub2 = StubAgentRuntime()
    req2 = RuntimeRequest(
        agent_name="s",
        model="stub",
        system_prompt="sys",
        task_prompt="do",
        context={"sym": "SPY"},
        runtime_context={"account_snapshot": {"complete": True}},
        memory_state=None,
        memory_notes=[],
        bound_tools=[BoundTool(name="ping", description="p", function=lambda: "pong")],
    )
    r2 = stub2.run(req2)
    assert any(e.kind == "thinking" for e in r2.events)
    assert any(e.kind == "tool_result" and e.payload == {"value": "pong"} for e in r2.events)

    # 3. Unscripted with non-callable tool function
    req3 = RuntimeRequest(
        agent_name="s",
        model="stub",
        system_prompt="sys",
        task_prompt="do",
        context=None,
        runtime_context=None,
        memory_state=None,
        memory_notes=[],
        bound_tools=[BoundTool(name="noop", description="p", function=None)],  # type: ignore[arg-type]
    )
    r3 = stub2.run(req3)
    assert any(e.kind == "tool_result" and e.payload == {"value": None} for e in r3.events)


def test_runtime_mcp_errors_secrets_auth_refresh_and_legacy_http(monkeypatch):
    # RemoteMCPToolError parsing & redaction
    err1 = RemoteMCPToolError(
        "my_tool",
        {"content": [{"text": json.dumps({"errorCode": "bad secret_code", "message": "leaked tok123\x00here"})}]},
        secret_values=["tok123"],
    )
    assert err1.code == "remote_mcp_tool_error"
    assert "[REDACTED]" in err1.message
    assert "tok123" not in err1.message

    err2 = RemoteMCPToolError(
        "my_tool",
        {"content": [{"text": "plain text error tok999"}]},
        secret_values=["tok999"],
    )
    assert "[REDACTED]" in err2.message

    err3 = RemoteMCPToolError(
        "my_tool",
        {"structuredContent": {"code": "MY_SECRET_CODE", "message": "oops"}},
        secret_values=["MY_SECRET"],
    )
    assert err3.code == "remote_mcp_tool_error"

    # _mcp_error_secret_values
    srv = MCPServer(
        name="s",
        url="https://mcp.local/rpc",
        exposed_tools=["good_tool"],
        headers={"Authorization": "Bearer hdr_secret", "X-Api-Key": "k_secret"},
        env={"MY_TOKEN": "env_secret", "SAFE_VAR": "public"},
        auth_token_env="TEST_MCP_TOK",
        auth_token_refresh_url="https://mcp.local/refresh",
    )
    monkeypatch.setenv("TEST_MCP_TOK", "tok_initial")
    secrets = rt_mod._mcp_error_secret_values(srv)
    assert "tok_initial" in secrets and "k_secret" in secrets and "env_secret" in secrets
    assert "public" not in secrets

    # _single_mcp_exception_leaf & _is_mcp_auth_failure (Python 3.10 compatible BaseExceptionGroup)
    try:
        from builtins import BaseExceptionGroup as _BaseExceptionGroup  # type: ignore[attr-defined]
    except ImportError:
        from exceptiongroup import BaseExceptionGroup as _BaseExceptionGroup

    eg_single = _BaseExceptionGroup("g", [RemoteMCPToolError("t", {"structuredContent": {"code": "E", "message": "m"}})])
    assert isinstance(rt_mod._single_mcp_exception_leaf(eg_single), RemoteMCPToolError)
    eg_multi = _BaseExceptionGroup("g", [RuntimeError("a"), RuntimeError("b")])
    assert rt_mod._single_mcp_exception_leaf(eg_multi) is None

    assert rt_mod._is_mcp_auth_failure(RuntimeError("HTTP 401 Unauthorized")) is True
    assert rt_mod._is_mcp_auth_failure(RuntimeError("connect to 127.0.0.1:4010 failed")) is False
    e_resp = RuntimeError("fail")
    e_resp.response = SimpleNamespace(status_code=401)  # type: ignore[attr-defined]
    assert rt_mod._is_mcp_auth_failure(e_resp) is True

    # _refresh_mcp_auth_token branches
    srv_no_refresh = MCPServer(name="s", url="https://mcp.local/rpc", exposed_tools=["good_tool"])
    assert asyncio.run(rt_mod._refresh_mcp_auth_token(srv_no_refresh, "prev")) is False
    assert asyncio.run(rt_mod._refresh_mcp_auth_token(srv, "different_prev")) is True

    monkeypatch.delenv("TEST_MCP_TOK", raising=False)
    assert asyncio.run(rt_mod._refresh_mcp_auth_token(srv, None)) is False

    # _refresh_mcp_auth_token invalid response vs valid response (mocked AsyncClient)
    monkeypatch.setenv("TEST_MCP_TOK", "old_tok")

    _real_async_client = httpx.AsyncClient

    def _make_async_client_cls(handler):
        class _PatchedAsyncClient(_real_async_client):
            def __init__(self, *a, **kw):
                kw["transport"] = httpx.MockTransport(handler)
                super().__init__(*a, **kw)

        return _PatchedAsyncClient

    monkeypatch.setattr(httpx, "AsyncClient", _make_async_client_cls(lambda r: httpx.Response(200, json={"accessToken": ""})))
    with pytest.raises(RuntimeError, match="invalid token renewal"):
        asyncio.run(rt_mod._refresh_mcp_auth_token(srv, "old_tok"))

    # _legacy_http_call_tool: 401 refresh retry, JSON-RPC error, non-dict result, isError=True
    state = {"calls": 0}

    def legacy_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/refresh":
            return httpx.Response(200, json={"accessToken": "new_tok"})
        state["calls"] += 1
        if state["calls"] == 1:
            return httpx.Response(401, json={"error": "expired"})
        body = json.loads(req.content.decode())
        name = body["params"]["name"]
        if name == "rpc_err":
            return httpx.Response(200, json={"error": {"code": -1, "message": "rpc fail"}})
        if name == "bad_res":
            return httpx.Response(200, json={"result": ["not", "a", "dict"]})
        if name == "is_err":
            return httpx.Response(200, json={"result": {"isError": True, "structuredContent": {"code": "X", "message": "bad"}}})
        return httpx.Response(200, json={"result": {"ok": True}})

    monkeypatch.setattr(httpx, "AsyncClient", _make_async_client_cls(legacy_handler))
    out = asyncio.run(rt_mod._legacy_http_call_tool(srv, "good_tool", {"a": 1}))
    assert out == {"ok": True}
    assert rt_mod.os.environ["TEST_MCP_TOK"] == "new_tok"

    with pytest.raises(RuntimeError, match="rpc_err failed"):
        asyncio.run(rt_mod._legacy_http_call_tool(srv, "rpc_err", {}))
    with pytest.raises(RuntimeError, match="unexpected payload"):
        asyncio.run(rt_mod._legacy_http_call_tool(srv, "bad_res", {}))
    with pytest.raises(RemoteMCPToolError):
        asyncio.run(rt_mod._legacy_http_call_tool(srv, "is_err", {}))

    # _jsonable
    assert rt_mod._jsonable({"a": [1, None, "x", True]}) == {"a": [1, None, "x", True]}

    # _with_mcp_session unwraps single RemoteMCPToolError & re-raises multi-exception group
    async def raise_eg_remote(s, cb):
        raise _BaseExceptionGroup("g", [RemoteMCPToolError("t", {"structuredContent": {"code": "E", "message": "m"}})])

    monkeypatch.setattr(rt_mod, "_with_mcp_session_once", raise_eg_remote)
    with pytest.raises(RemoteMCPToolError):
        asyncio.run(rt_mod._with_mcp_session(srv, lambda s: None))

    async def raise_eg_multi(s, cb):
        raise _BaseExceptionGroup("g", [RuntimeError("a"), RuntimeError("b")])

    monkeypatch.setattr(rt_mod, "_with_mcp_session_once", raise_eg_multi)
    with pytest.raises(_BaseExceptionGroup):
        asyncio.run(rt_mod._with_mcp_session(srv, lambda s: None))
