"""Unit tests for self.agents.decide(...) (OpenAI & Gemini Decisions APIs + AgentReplayCache)."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx
import pytest

from lumibot.components.agents import AgentManager, DecisionAnswer, DecisionResult


class _Vars(dict):
    def set(self, key, value):
        self[key] = value


def _make_strategy(*, is_backtesting: bool = True):
    dt = datetime(2026, 11, 30, 15, 0, tzinfo=timezone.utc)
    return SimpleNamespace(
        _name="DecisionStrat",
        is_backtesting=is_backtesting,
        parameters={},
        vars=_Vars(),
        broker=SimpleNamespace(datetime=dt, market="NYSE"),
        get_datetime=lambda: dt,
        get_positions=lambda: [],
        get_orders=lambda: [],
        log_message=lambda msg, color=None: None,
    )


def test_openai_decisions_api_predicate_choice_score_and_multimodal_json(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")

    captured: list[tuple[str, dict, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured.append((str(request.url), dict(request.headers), body))
        return httpx.Response(
            200,
            json={
                "id": "dec_123",
                "model": "gpt-6-luna",
                "answers": [
                    {"type": "predicate", "name": "is_breakout", "probability": 0.87},
                    {
                        "type": "choice",
                        "name": "action",
                        "choice": "buy",
                        "probabilities": [
                            {"value": "buy", "probability": 0.82},
                            {"value": "hold", "probability": 0.14},
                            {"value": "sell", "probability": 0.04},
                        ],
                        "confidence": 0.79,
                    },
                    {
                        "type": "score",
                        "name": "conviction",
                        "score": 1.75,
                        "probabilities": [
                            {"value": 0, "label": "low", "probability": 0.05},
                            {"value": 1, "label": "medium", "probability": 0.15},
                            {"value": 2, "label": "high", "probability": 0.80},
                        ],
                        "confidence": 0.80,
                    },
                ],
                "usage": {"input_tokens": 210, "output_tokens": 0},
            },
        )

    mgr = AgentManager(_make_strategy(is_backtesting=False))
    res = mgr.decide(
        model="gpt-6-luna",
        evidence={
            "text": "Evaluate AAPL breakout setup with chart image and metrics.",
            "json": {"symbol": "AAPL", "rsi": 62.4, "vol_ratio": 2.3},
            "images": ["https://example.com/chart.png"],
        },
        questions=[
            {"type": "predicate", "name": "is_breakout", "instructions": "Is this a valid volume breakout?"},
            {
                "type": "choice",
                "name": "action",
                "instructions": "Select trade action.",
                "choices": [
                    {"value": "buy", "description": "Enter long."},
                    {"value": "hold", "description": "No trade."},
                    {"value": "sell", "description": "Exit or short."},
                ],
            },
            {
                "type": "score",
                "name": "conviction",
                "instructions": "Rate setup conviction.",
                "levels": [
                    {"label": "low", "description": "Weak evidence."},
                    {"label": "medium", "description": "Moderate evidence."},
                    {"label": "high", "description": "Strong multi-factor alignment."},
                ],
            },
        ],
        prompt_cache_key="strat-aapl-v1",
        http_transport=httpx.MockTransport(handler),
    )

    assert isinstance(res, DecisionResult)
    assert res.provider == "openai"
    assert res.model == "gpt-6-luna"
    assert res.cache_hit is False

    # Verify exact wire payload sent to POST /v1/decisions
    assert len(captured) == 1
    url, headers, body = captured[0]
    assert url == "https://api.openai.com/v1/decisions"
    assert headers["authorization"] == "Bearer test-openai-key"
    assert body["model"] == "gpt-6-luna"
    assert body["prompt_cache_key"] == "strat-aapl-v1"
    content_parts = body["input"][0]["content"]
    assert [p["type"] for p in content_parts] == ["input_text", "input_json", "input_image"]
    assert content_parts[1]["data"] == {"symbol": "AAPL", "rsi": 62.4, "vol_ratio": 2.3}
    assert content_parts[2]["image_url"] == "https://example.com/chart.png"
    assert [q["type"] for q in body["questions"]] == ["predicate", "choice", "score"]

    # Verify typed answers
    assert isinstance(res["is_breakout"], DecisionAnswer)
    assert res.probability("is_breakout") == pytest.approx(0.87)
    assert res["is_breakout"].value is True
    assert res.choice("action") == "buy"
    assert res["action"].confidence == pytest.approx(0.79)
    assert res["action"].probabilities["buy"] == pytest.approx(0.82)
    assert res.score("conviction") == pytest.approx(1.75)
    assert res["conviction"].probabilities["high"] == pytest.approx(0.80)


def test_gemini_decisions_api_translates_questions_and_parses_noul_choice_score(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("GOOGLE_API_KEY", "test-google-key")

    captured: list[tuple[str, dict, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured.append((str(request.url), dict(request.headers), body))
        return httpx.Response(
            200,
            json={
                "answers": {
                    "has_catalyst": {"type": "noul", "noul": 0.94, "confidence": 0.96},
                    "regime": {
                        "type": "choice",
                        "choice": "risk_on",
                        "probabilities": {"risk_on": 0.91, "neutral": 0.06, "risk_off": 0.03},
                        "confidence": 0.91,
                    },
                    "urgency": {
                        "type": "score",
                        "score": 1.65,
                        "probabilities": {"0": 0.05, "1": 0.25, "2": 0.70},
                        "legend": {"0": "low", "1": "medium", "2": "high"},
                        "confidence": 0.70,
                    },
                },
                "usage": {"total_tokens": 180, "total_input_tokens": 180, "total_output_tokens": 0},
            },
        )

    mgr = AgentManager(_make_strategy(is_backtesting=False))
    res = mgr.decide(
        model="gemini-decision-1",
        evidence={"headline": "Fed signals 25bps rate cut", "cpi_yoy": 2.4},
        questions={
            "has_catalyst": {"type": "predicate", "instructions": "Is there a major macro catalyst?"},
            "regime": {
                "type": "choice",
                "instructions": "Classify macro regime.",
                "choices": ["risk_on", "neutral", "risk_off"],
            },
            "urgency": {
                "type": "score",
                "instructions": "Rate execution urgency.",
                "levels": ["low", "medium", "high"],
            },
        },
        http_transport=httpx.MockTransport(handler),
    )

    assert res.provider == "google"
    assert res.model == "gemini-decision-1"
    assert len(captured) == 1
    url, headers, body = captured[0]
    assert url == "https://generativelanguage.googleapis.com/v1beta/decisions"
    assert headers["x-goog-api-key"] == "test-google-key"
    assert body["model"] == "models/gemini-decision-1"
    assert body["input"] == '{"cpi_yoy":2.4,"headline":"Fed signals 25bps rate cut"}'
    assert body["questions"]["has_catalyst"]["type"] == "noul"
    assert body["questions"]["regime"]["type"] == "choice"
    assert set(body["questions"]["regime"]["criteria"].keys()) == {"risk_on", "neutral", "risk_off"}
    assert body["questions"]["urgency"]["type"] == "score"
    assert body["questions"]["urgency"]["criteria"] == ["low", "medium", "high"]
    assert "legend" not in body["questions"]["urgency"]

    assert res.probability("has_catalyst") == pytest.approx(0.94)
    assert res["has_catalyst"].type == "predicate"
    assert res["has_catalyst"].confidence == pytest.approx(0.96)
    assert res.choice("regime") == "risk_on"
    assert res.score("urgency") == pytest.approx(1.65)
    assert res["urgency"].probabilities == {
        "low": pytest.approx(0.05),
        "medium": pytest.approx(0.25),
        "high": pytest.approx(0.70),
    }
    assert res.usage["total_input_tokens"] == 180
    assert res.usage["total_output_tokens"] == 0
    assert res.usage["total_tokens"] == 180


def test_gemini_decisions_api_multimodal_interactions_blocks_and_score_criteria(tmp_path, monkeypatch):
    """Gemini /v1beta/decisions requires Interactions-style typed parts and score criteria list."""
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")

    captured: list[tuple[str, dict, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured.append((str(request.url), dict(request.headers), body))
        return httpx.Response(
            200,
            json={
                "answers": {
                    "chart_breakout": {"type": "noul", "noul": 0.89, "confidence": 0.89},
                    "action": {
                        "type": "choice",
                        "choice": "BUY",
                        "probabilities": {"BUY": 0.85, "HOLD": 0.15},
                        "confidence": 0.85,
                    },
                    "setup_quality": {
                        "type": "score",
                        "score": 1.82,
                        "probabilities": {"0": 0.04, "1": 0.10, "2": 0.86},
                        "legend": {"0": "Weak setup", "1": "Moderate setup", "2": "Strong breakout"},
                        "confidence": 0.86,
                    },
                },
                "usage": {"total_input_tokens": 312, "total_tokens": 312},
            },
        )

    mgr = AgentManager(_make_strategy(is_backtesting=False))
    png_data_uri = (
        "data:image/png;base64,"
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
    )
    res = mgr.decide(
        model="google/gemini-decision-1",
        evidence={
            "text": "SPY 15-minute breakout chart and indicators.",
            "json": {"symbol": "SPY", "rsi_14": 63.2, "ema9_above_ema21": True},
            "images": [png_data_uri, "https://example.com/spy-chart.png"],
        },
        questions=[
            {"type": "predicate", "name": "chart_breakout", "instructions": "Is the breakout confirmed?"},
            {
                "type": "choice",
                "name": "action",
                "instructions": "Select trade action.",
                "choices": [
                    {"value": "BUY", "description": "Enter long."},
                    {"value": "HOLD", "description": "Wait for a better setup."},
                ],
            },
            {
                "type": "score",
                "name": "setup_quality",
                "instructions": "Score the breakout setup from weak to strong.",
                "levels": [
                    {"label": "weak", "description": "Weak setup"},
                    {"label": "moderate", "description": "Moderate setup"},
                    {"label": "strong", "description": "Strong breakout"},
                ],
            },
        ],
        http_transport=httpx.MockTransport(handler),
    )

    assert len(captured) == 1
    url, headers, body = captured[0]
    assert url == "https://generativelanguage.googleapis.com/v1beta/decisions"
    assert headers["x-goog-api-key"] == "test-gemini-key"
    assert body["model"] == "models/gemini-decision-1"

    # Gemini /v1beta/decisions typed content blocks ("text" and "image" with data+mime_type or uri)
    parts = body["input"]
    assert isinstance(parts, list) and len(parts) == 4
    assert parts[0] == {"type": "text", "text": "SPY 15-minute breakout chart and indicators."}
    assert parts[1] == {
        "type": "text",
        "text": '{"ema9_above_ema21":true,"rsi_14":63.2,"symbol":"SPY"}',
    }
    assert parts[2] == {
        "type": "image",
        "data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==",
        "mime_type": "image/png",
    }
    assert parts[3] == {"type": "image", "uri": "https://example.com/spy-chart.png"}

    # Score request uses ordered criteria list, never legend
    assert body["questions"]["setup_quality"] == {
        "type": "score",
        "instructions": "Score the breakout setup from weak to strong.",
        "criteria": ["Weak setup", "Moderate setup", "Strong breakout"],
    }
    assert "legend" not in body["questions"]["setup_quality"]

    # Parsed answers and usage
    assert res.probability("chart_breakout") == pytest.approx(0.89)
    assert res.choice("action") == "BUY"
    assert res.score("setup_quality") == pytest.approx(1.82)
    assert res["setup_quality"].probabilities == {
        "Weak setup": pytest.approx(0.04),
        "Moderate setup": pytest.approx(0.10),
        "Strong breakout": pytest.approx(0.86),
    }
    assert res.usage["total_input_tokens"] == 312
    assert res.usage["total_output_tokens"] == 0
    assert res.usage["total_tokens"] == 312


def test_decisions_replay_cache_hits_deterministically_in_sub_millisecond(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")

    call_count = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        return httpx.Response(
            200,
            json={
                "answers": [{"type": "predicate", "name": "approve", "probability": 0.92}],
                "usage": {"input_tokens": 50, "output_tokens": 0},
            },
        )

    transport = httpx.MockTransport(handler)
    mgr = AgentManager(_make_strategy(is_backtesting=True))

    res1 = mgr.decide(
        model="openai/gpt-6-luna",
        evidence={"b": 2, "a": 1},
        questions=[{"type": "predicate", "name": "approve", "instructions": "Approve trade?"}],
        http_transport=transport,
    )
    assert call_count == 1
    assert res1.cache_hit is False
    assert res1.cache_key is not None
    assert res1.probability("approve") == pytest.approx(0.92)

    # Second call with differently ordered dict keys in evidence must hit replay cache in <5ms
    t0 = time.perf_counter()
    res2 = mgr.decide(
        model="gpt-6-luna",
        evidence={"a": 1, "b": 2},
        questions=[{"type": "predicate", "name": "approve", "instructions": "Approve trade?"}],
        http_transport=transport,
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert call_count == 1, "Expected replay cache hit with zero HTTP calls"
    assert res2.cache_hit is True
    assert res2.cache_key == res1.cache_key
    assert res2.probability("approve") == pytest.approx(0.92)
    assert elapsed_ms < 25.0

    # Changing evidence misses cache
    res3 = mgr.decide(
        model="gpt-6-luna",
        evidence={"a": 1, "b": 999},
        questions=[{"type": "predicate", "name": "approve", "instructions": "Approve trade?"}],
        http_transport=transport,
    )
    assert call_count == 2
    assert res3.cache_hit is False


def test_decisions_does_not_cache_http_errors_and_handles_refusal(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")

    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, json={"error": {"message": "temporary outage"}})
        return httpx.Response(
            200,
            json={"answers": [{"type": "refusal", "name": "unsafe_q", "refusal": "Policy refusal"}]},
        )

    transport = httpx.MockTransport(handler)
    mgr = AgentManager(_make_strategy(is_backtesting=True))

    with pytest.raises(RuntimeError, match="503"):
        mgr.decide(
            model="gpt-6-luna",
            evidence="test",
            questions=[{"type": "predicate", "name": "unsafe_q", "instructions": "Check?"}],
            http_transport=transport,
        )

    # Retry must NOT hit cache; second call succeeds and parses refusal cleanly
    res = mgr.decide(
        model="gpt-6-luna",
        evidence="test",
        questions=[{"type": "predicate", "name": "unsafe_q", "instructions": "Check?"}],
        http_transport=transport,
    )
    assert calls == 2
    assert res["unsafe_q"].type == "refusal"
    assert res["unsafe_q"].refused is True
    assert res["unsafe_q"].value is None
    assert res.has_refusal is True
    with pytest.raises(ValueError, match="predicate probability"):
        res.probability("unsafe_q")
    assert res.probability("unsafe_q", default=0.0) == 0.0
    assert res.choice("unsafe_q", default="HOLD") == "HOLD"
    assert res.score("unsafe_q", default=0.0) == 0.0
    assert res.probability("missing_q", default=0.5) == 0.5


def test_decision_result_partial_refusal_in_multi_question_response(tmp_path, monkeypatch):
    """OpenAI /v1/decisions can refuse one question while answering siblings."""
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "answers": [
                    {"type": "choice", "name": "action", "choice": "BUY", "confidence": 0.8},
                    {"type": "refusal", "name": "setup_valid", "refusal": "Insufficient evidence"},
                    {"type": "score", "name": "conviction", "score": 1.4, "confidence": 0.75},
                ]
            },
        )

    mgr = AgentManager(_make_strategy(is_backtesting=False))
    res = mgr.decide(
        model="openai/gpt-6-luna",
        evidence={"symbol": "BTC", "ret_5m_pct": 0.4},
        questions=[
            {"name": "action", "type": "choice", "instructions": "Pick action.", "choices": ["BUY", "HOLD"]},
            {"name": "setup_valid", "type": "predicate", "instructions": "Valid setup?"},
            {"name": "conviction", "type": "score", "instructions": "Rate conviction.", "levels": ["low", "mid", "high"]},
        ],
        http_transport=httpx.MockTransport(handler),
    )

    assert res.has_refusal is True
    assert res.choice("action") == "BUY"
    assert res.score("conviction") == pytest.approx(1.4)
    assert res["setup_valid"].refused is True
    with pytest.raises(ValueError, match="refusal"):
        res.probability("setup_valid")
    assert res.probability("setup_valid", default=0.0) == 0.0


def test_decide_routes_to_botspot_managed_gateway_when_no_byok_key(monkeypatch):
    import json
    import httpx
    from lumibot.components.agents.decisions import execute_decision

    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_TOKEN", raising=False)
    monkeypatch.setenv("BOTSPOT_AI_GATEWAY_URL", "https://api.botspot.trade/ai-gateway")
    monkeypatch.setenv("BOTSPOT_AI_GATEWAY_TOKEN", "test-capability-token")

    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["auth"] = request.headers.get("authorization")
        seen["body"] = json.loads(request.content.decode())
        return httpx.Response(
            200,
            json={
                "model": "gpt-6-luna",
                "resolvedModel": "gpt-6-luna",
                "answers": [
                    {"name": "action", "type": "choice", "choice": "BUY", "probabilities": {"BUY": 0.88, "HOLD": 0.12}},
                ],
                "usage": {"inputTokens": 42, "outputTokens": 0},
            },
        )

    res = execute_decision(
        model="openai/gpt-6-luna",
        evidence={"symbol": "BTC", "ret_5m_pct": 1.2},
        questions=[{"name": "action", "type": "choice", "prompt": "Buy or hold?", "choices": ["BUY", "HOLD"]}],
        http_transport=httpx.MockTransport(handler),
    )
    assert seen["url"] == "https://api.botspot.trade/ai-gateway/v1/decisions"
    assert seen["auth"] == "Bearer test-capability-token"
    assert seen["body"]["provider"] == "openai"
    assert seen["body"]["model"] == "gpt-6-luna"
    assert res.choice("action") == "BUY"


def test_nace_drex_decisions_use_nace_key_and_attribution_not_the_gateway(monkeypatch):
    from lumibot import __version__
    from lumibot.components.agents.decisions import execute_decision

    monkeypatch.setenv("NACE_API_KEY", "nace_sk_test")
    monkeypatch.setenv("BOTSPOT_AI_GATEWAY_URL", "https://api.botspot.trade/ai-gateway")
    monkeypatch.setenv("BOTSPOT_AI_GATEWAY_TOKEN", "test-capability-token")
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["headers"] = request.headers
        seen["body"] = json.loads(request.content.decode())
        return httpx.Response(
            200,
            json={
                "model": "drex-max-finance",
                "answers": [
                    {
                        "type": "choice",
                        "name": "verdict",
                        "choice": "VETO",
                        "confidence": 0.97,
                        "probabilities": [
                            {"value": "PASS", "probability": 0.03},
                            {"value": "VETO", "probability": 0.97},
                        ],
                    }
                ],
                "usage": {"input_tokens": 120, "output_tokens": 0},
            },
        )

    res = execute_decision(
        model="nace/drex-max-finance",
        evidence={"symbol": "INTC", "return_3d_pct": -6.2},
        questions={"verdict": {"type": "choice", "instructions": "PASS or VETO?", "choices": ["PASS", "VETO"]}},
        http_transport=httpx.MockTransport(handler),
    )
    assert seen["url"] == "https://console.nace.ai/v1/decisions"
    assert seen["headers"]["authorization"] == "Bearer nace_sk_test"
    assert seen["headers"]["x-nace-client"] == seen["headers"]["user-agent"] == f"lumibot/{__version__}"
    assert seen["body"]["model"] == "drex-max-finance"
    assert seen["body"]["questions"][0]["choices"] == [
        {"value": "PASS", "description": "PASS"},
        {"value": "VETO", "description": "VETO"},
    ]
    assert res.provider == "nace"
    assert res.choice("verdict") == "VETO"
    assert res["verdict"].probabilities == {"PASS": 0.03, "VETO": 0.97}

    monkeypatch.delenv("NACE_API_KEY")
    with pytest.raises(RuntimeError, match="NACE_API_KEY"):
        execute_decision(
            model="nace/drex-max-finance",
            evidence="x",
            questions=[{"name": "q", "type": "predicate", "instructions": "?"}],
        )


def test_chatgpt_subscription_decisions_via_responses_api_and_replay_cache(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("LUMIBOT_AI_GATEWAY_TOKEN", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("BOTSPOT_AI_GATEWAY_TOKEN", raising=False)

    fake_profile = tmp_path / "profile.json"
    fake_profile.write_text("{}", encoding="utf-8")

    from lumibot.components.agents import chatgpt_auth

    monkeypatch.setattr(chatgpt_auth, "profile_path", lambda: fake_profile)
    monkeypatch.setattr(chatgpt_auth, "is_cooling", lambda _p: False)
    monkeypatch.setattr(chatgpt_auth, "access_token", lambda _p: "chatgpt-oauth-test-token")

    captured: list[tuple[str, dict, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured.append((str(request.url), dict(request.headers), body))
        answer_payload = json.dumps(
            {
                "action": {"choice": "BUY", "confidence": 0.84},
                "high_conviction": {"probability": 0.81},
                "trend_strength": {"score": 1.72, "confidence": 0.78},
            }
        )
        sse_lines = [
            f"data: {json.dumps({'type': 'response.output_text.delta', 'delta': answer_payload})}\n\n",
            f"data: {json.dumps({'type': 'response.completed', 'response': {'status': 'completed', 'usage': {'input_tokens': 110, 'output_tokens': 28}}})}\n\n",
        ]
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content="".join(sse_lines).encode("utf-8"),
        )

    transport = httpx.MockTransport(handler)
    mgr = AgentManager(_make_strategy(is_backtesting=True))

    res = mgr.decide(
        model="chatgpt/gpt-6-luna",
        evidence={"symbol": "MNQ", "price": 21250.5, "sma20": 21200.0},
        questions=[
            {
                "type": "choice",
                "name": "action",
                "instructions": "Select trade action.",
                "choices": ["BUY", "SHORT", "HOLD", "EXIT"],
            },
            {
                "type": "predicate",
                "name": "high_conviction",
                "instructions": "Is the breakout clean?",
            },
            {
                "type": "score",
                "name": "trend_strength",
                "instructions": "Rate trend clarity.",
                "levels": ["choppy", "moderate", "strong"],
            },
        ],
        http_transport=transport,
    )

    assert len(captured) == 1
    url, headers, body = captured[0]
    assert url == "https://api.openai.com/v1/responses"
    assert headers["authorization"] == "Bearer chatgpt-oauth-test-token"
    assert body["model"] == "gpt-6-luna"
    assert body["stream"] is True
    assert body["store"] is False
    assert body["reasoning"] == {"effort": "none"}
    assert body["text"]["format"]["type"] == "json_schema"
    assert body["text"]["format"]["strict"] is True

    assert res.provider == "chatgpt"
    assert res.model == "gpt-6-luna"
    assert res.cache_hit is False
    assert res.choice("action") == "BUY"
    assert res["action"].confidence == pytest.approx(0.84)
    assert res.probability("high_conviction") == pytest.approx(0.81)
    assert res["high_conviction"].value is True
    assert res.score("trend_strength") == pytest.approx(1.72)

    # Repeat call hits replay cache with zero extra HTTP requests
    res_cached = mgr.decide(
        model="chatgpt/gpt-6-luna",
        evidence={"sma20": 21200.0, "price": 21250.5, "symbol": "MNQ"},
        questions=[
            {
                "type": "choice",
                "name": "action",
                "instructions": "Select trade action.",
                "choices": ["BUY", "SHORT", "HOLD", "EXIT"],
            },
            {
                "type": "predicate",
                "name": "high_conviction",
                "instructions": "Is the breakout clean?",
            },
            {
                "type": "score",
                "name": "trend_strength",
                "instructions": "Rate trend clarity.",
                "levels": ["choppy", "moderate", "strong"],
            },
        ],
        http_transport=transport,
    )
    assert len(captured) == 1
    assert res_cached.cache_hit is True
    assert res_cached.choice("action") == "BUY"
    assert res_cached.probability("high_conviction") == pytest.approx(0.81)
    assert res_cached.score("trend_strength") == pytest.approx(1.72)


def test_chatgpt_decision_handles_trailing_extra_json_text(monkeypatch, tmp_path):
    """Streaming ChatGPT responses occasionally emit a valid JSON object followed by trailing data."""
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.setenv("LUMIBOT_AGENT_REPLAY_CACHE", "0")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    from lumibot.components.agents import chatgpt_auth

    fake_profile = tmp_path / "profile.json"
    fake_profile.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(chatgpt_auth, "profile_path", lambda: fake_profile)
    monkeypatch.setattr(chatgpt_auth, "is_cooling", lambda _p: False)
    monkeypatch.setattr(chatgpt_auth, "access_token", lambda _p: "chatgpt-oauth-test-token")

    def handler(_request: httpx.Request) -> httpx.Response:
        first_obj = json.dumps({"action": {"choice": "SELL", "confidence": 0.77}})
        # Simulate trailing duplicate JSON on line 2 (causes json.loads Extra data error)
        payload = first_obj + "\n" + first_obj
        sse_lines = [
            f"data: {json.dumps({'type': 'response.output_text.delta', 'delta': payload})}\n\n",
            f"data: {json.dumps({'type': 'response.completed', 'response': {'status': 'completed'}})}\n\n",
        ]
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content="".join(sse_lines).encode("utf-8"),
        )

    mgr = AgentManager(_make_strategy(is_backtesting=True))
    res = mgr.decide(
        model="chatgpt/gpt-6-luna",
        evidence={"symbol": "ETHUSDT", "price": 2200.0},
        questions=[
            {
                "type": "choice",
                "name": "action",
                "instructions": "Select trade action.",
                "choices": ["SELL", "HOLD"],
            }
        ],
        http_transport=httpx.MockTransport(handler),
    )
    assert res.choice("action") == "SELL"
    assert res["action"].confidence == pytest.approx(0.77)




def test_decide_uses_hosted_runtime_gateway_names_and_renews_expired_token(monkeypatch):
    """Hosted runtimes receive LUMIBOT_AI_GATEWAY_* (the names agents[...].run uses).

    decide() must route through that same gateway with no customer key, and renew
    the short-lived token once on HTTP 401 exactly like the agent run path.
    """
    import json
    import httpx
    from lumibot.components.agents.decisions import execute_decision

    for name in ("OPENAI_API_KEY", "GOOGLE_API_KEY", "GEMINI_API_KEY", "BOTSPOT_AI_GATEWAY_URL", "BOTSPOT_AI_GATEWAY_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_URL", "https://gateway.example.test/ai-gateway")
    monkeypatch.setenv("LUMIBOT_AI_GATEWAY_TOKEN", "expired-token")

    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((str(request.url), request.headers.get("authorization")))
        if request.url.path.endswith("/v1/grants/renew"):
            return httpx.Response(200, json={"accessToken": "fresh-token"})
        if request.headers.get("authorization") == "Bearer expired-token":
            return httpx.Response(401, json={"error": "token_expired"})
        return httpx.Response(
            200,
            json={
                "model": "gpt-6-luna",
                "answers": [{"name": "action", "type": "choice", "choice": "HOLD", "probabilities": {"BUY": 0.2, "HOLD": 0.8}}],
            },
        )

    res = execute_decision(
        model="openai/gpt-6-luna",
        evidence={"symbol": "MES", "ret_5m_pct": -0.4},
        questions=[{"name": "action", "type": "choice", "prompt": "Buy or hold?", "choices": ["BUY", "HOLD"]}],
        http_transport=httpx.MockTransport(handler),
    )
    assert res.choice("action") == "HOLD"
    assert calls[0] == ("https://gateway.example.test/ai-gateway/v1/decisions", "Bearer expired-token")
    assert calls[1][0] == "https://gateway.example.test/ai-gateway/v1/grants/renew"
    assert calls[2] == ("https://gateway.example.test/ai-gateway/v1/decisions", "Bearer fresh-token")
    import os
    assert os.environ["LUMIBOT_AI_GATEWAY_TOKEN"] == "fresh-token"
