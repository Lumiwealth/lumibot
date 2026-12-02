"""A live agent call that cannot complete records a structured run outcome.

Why: a scheduled live bot whose model id was not available kept "succeeding"
every run while making no decision. Live runs must keep going (they never
crash on an agent error), but the run outcome a host reads must say the
decision did not complete, why, and which model was asked. Transient provider
errors keep today's retry/skip handling; backtests keep crashing loud.
"""

import json
from datetime import datetime, timezone

import pytest

from lumibot.components.agents import AgentManager
from lumibot.components.agents.managed_gateway import ManagedAiGatewayError
from lumibot.components.agents.runtime import GoogleADKRuntime


class InternalServerError(Exception):
    pass


class Variables(dict):
    def set(self, key, value):
        self[key] = value


class Strategy:
    def __init__(self, *, is_backtesting: bool):
        self.is_backtesting = is_backtesting
        self.parameters = {}
        self.vars = Variables()
        self.messages = []

    def get_datetime(self):
        return datetime(2026, 12, 1, 14, 31, tzinfo=timezone.utc)

    def log_message(self, message, **kwargs):
        self.messages.append(message)


@pytest.fixture(autouse=True)
def isolated_runtime(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("BOTSPOT_RUN_ID", "run-live-1")
    monkeypatch.setenv("LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS", "0")
    monkeypatch.setenv("LUMIBOT_AGENT_MAX_RUN_ATTEMPTS", "1")
    monkeypatch.setattr("time.sleep", lambda _: None)


def _run(monkeypatch, exc, *, is_backtesting=False, model="example-model-1"):
    runtime = GoogleADKRuntime()

    async def fails(request):
        raise exc

    monkeypatch.setattr(runtime, "_run_async", fails)
    strategy = Strategy(is_backtesting=is_backtesting)
    handle = AgentManager(strategy).create(
        name="trader", allow_trading=True, default_model=model, _runtime=runtime
    )
    return handle.run(task_prompt="Decide today's trade.")


def _summary_rows(tmp_path):
    rows = []
    for path in tmp_path.rglob("agent_run_summaries.jsonl"):
        rows.extend(json.loads(line) for line in path.read_text().splitlines() if line.strip())
    return rows


def _gateway_error(message, status_code, code):
    return ManagedAiGatewayError(message, status_code=status_code, code=code)


@pytest.mark.parametrize(
    "exc,category",
    [
        (_gateway_error("The requested AI model is not available.", 400, "invalid_request"), "config"),
        (_gateway_error("Provider rejected the credentials.", 401, "provider_auth_failed"), "auth"),
        (_gateway_error("Provider quota exhausted.", 402, "provider_quota_exhausted"), "billing"),
    ],
)
def test_live_permanent_failure_records_reason_and_model(monkeypatch, tmp_path, exc, category):
    result = _run(monkeypatch, exc)  # live never raises

    outcome = result.payload["execution_outcome"]
    assert outcome["decision_completed"] is False
    assert outcome["requiredness"] == "decision_critical"
    assert outcome["error_category"] == category
    assert outcome["model"] == "example-model-1"
    assert outcome["error_class"] == "ManagedAiGatewayError"
    assert outcome["error_message"] == str(exc)

    rows = _summary_rows(tmp_path)
    assert rows, "the run outcome file must be written"
    written = rows[-1]["execution_outcome"]
    assert written["model"] == "example-model-1"
    assert written["error_message"] == str(exc)
    assert written["error_category"] == category
    assert rows[-1]["run_id"] == "run-live-1"


def test_live_transient_failure_stays_retryable_and_unchanged(monkeypatch, tmp_path):
    result = _run(monkeypatch, InternalServerError("DNS transport failed"))

    outcome = result.payload["execution_outcome"]
    assert outcome["decision_completed"] is False
    assert outcome["error_category"] in {"transient", "unknown"}
    assert outcome["retryability"] == "retryable"


def test_backtest_permanent_failure_still_raises(monkeypatch, tmp_path):
    exc = ManagedAiGatewayError("The requested AI model is not available.", status_code=400, code="invalid_request")
    with pytest.raises(ManagedAiGatewayError):
        _run(monkeypatch, exc, is_backtesting=True)


def test_error_message_is_bounded(monkeypatch, tmp_path):
    exc = ManagedAiGatewayError("x" * 5000, status_code=400, code="invalid_request")
    outcome = _run(monkeypatch, exc).payload["execution_outcome"]
    assert len(outcome["error_message"]) <= 300
