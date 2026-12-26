from datetime import datetime, timezone
from types import SimpleNamespace
import time

import pytest

from lumibot.components.agents.manager import AgentManager
from lumibot.components.agents.schemas import AgentRunResult


class _FakeRuntime:
    def __init__(self, delay: float = 0.0):
        self.calls = 0
        self.delay = delay

    def run(self, request):
        self.calls += 1
        if self.delay:
            time.sleep(self.delay)
        return AgentRunResult(
            summary=f"memo-{self.calls}:{request.task_prompt}",
            model=request.model,
            events=[],
            payload={"call_index": self.calls},
        )


class _FakeVars(dict):
    def set(self, key, value):
        self[key] = value


def _make_fake_strategy(tmp_path, *, dt=None, cash=100_000.0):
    dt = dt or datetime(2025, 3, 10, 10, 0, tzinfo=timezone.utc)
    strat = SimpleNamespace(
        _name="TestAIStrat",
        is_backtesting=True,
        cash=cash,
        portfolio_value=cash,
        parameters={},
        vars=_FakeVars(),
        broker=SimpleNamespace(datetime=dt, market="NYSE"),
        get_datetime=lambda: dt,
        get_positions=lambda: [],
        log_message=lambda msg, color=None: None,
    )
    return strat


def test_replay_scope_research_reuses_cache_across_risk_and_memory_changes(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("LUMIBOT_AGENT_REPLAY_CACHE", "1")
    dt = datetime(2025, 3, 10, 10, 0, tzinfo=timezone.utc)

    # First run with cash=$100k and initial memory note
    strat1 = _make_fake_strategy(tmp_path, dt=dt, cash=100_000.0)
    rt1 = _FakeRuntime()
    mgr1 = AgentManager(strat1)
    agent1 = mgr1.create(
        name="researcher",
        system_prompt="Analyze macro regime and earnings catalysts.",
        model="gemini-2.5-flash",
        allow_trading=False,
        include_builtin_tools=False,
        include_builtin_skills=False,
        replay_scope="research",
        _runtime=rt1,
    )
    res1 = agent1.run(task_prompt="Assess AAPL", context={"ticker": "AAPL"})
    assert rt1.calls == 1
    assert res1.cache_hit is False

    # Second run: trader changed cash/portfolio sizing, memory notes, and stop-loss params,
    # while keeping the same research prompt, ticker context, model, and simulated timestamp.
    strat2 = _make_fake_strategy(tmp_path, dt=dt, cash=250_000.0)
    strat2.parameters = {"stop_loss_pct": 0.03, "position_size": 0.25}
    rt2 = _FakeRuntime()
    mgr2 = AgentManager(strat2)
    agent2 = mgr2.create(
        name="researcher",
        system_prompt="Analyze macro regime and earnings catalysts.",
        model="gemini-2.5-flash",
        allow_trading=False,
        include_builtin_tools=False,
        include_builtin_skills=False,
        replay_scope="research",
        _runtime=rt2,
    )
    res2 = agent2.run(task_prompt="Assess AAPL", context={"ticker": "AAPL"})
    assert rt2.calls == 0, "Research replay_scope should hit cache despite risk/portfolio/param changes"
    assert res2.cache_hit is True
    assert res2.summary == res1.summary


def test_run_if_triggered_skips_model_when_gate_false_and_runs_when_true(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _make_fake_strategy(tmp_path)
    rt = _FakeRuntime()
    mgr = AgentManager(strat)
    agent = mgr.create(
        name="analyst",
        system_prompt="Decide trade.",
        model="gemini-2.5-flash",
        include_builtin_tools=False,
        include_builtin_skills=False,
        _runtime=rt,
    )

    skipped = agent.run_if_triggered(
        False,
        task_prompt="Should we buy SPY?",
        skip_reason="rsi_not_oversold",
    )
    assert rt.calls == 0
    assert skipped.payload["gate_triggered"] is False
    assert skipped.payload["skip_reason"] == "rsi_not_oversold"

    ran = agent.run_if_triggered(
        lambda: True,
        task_prompt="Should we buy SPY?",
    )
    assert rt.calls == 1
    assert ran.payload["gate_triggered"] is True
    assert "Should we buy SPY?" in ran.summary


def test_run_batch_executes_bounded_parallel_in_input_order(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("LUMIBOT_AGENT_REPLAY_CACHE", "0")
    strat = _make_fake_strategy(tmp_path)
    # Use 0.12s per task (serial >= 0.48s) so 4-way parallel execution stays well
    # below the threshold even under --cov-branch tracing on 2-vCPU CI runners.
    rt = _FakeRuntime(delay=0.12)
    mgr = AgentManager(strat)
    mgr.create(
        name="scanner",
        system_prompt="Scan ticker.",
        model="gemini-2.5-flash",
        allow_trading=False,
        include_builtin_tools=False,
        include_builtin_skills=False,
        _runtime=rt,
    )

    items = [
        ("Analyze AAPL", {"ticker": "AAPL"}),
        ("Analyze MSFT", {"ticker": "MSFT"}),
        ("Analyze NVDA", {"ticker": "NVDA"}),
        ("Analyze AMZN", {"ticker": "AMZN"}),
    ]
    t0 = time.perf_counter()
    results = mgr.run_batch("scanner", items, max_concurrency=4)
    elapsed = time.perf_counter() - t0

    assert len(results) == 4
    assert [r.summary.split(":", 1)[1] for r in results] == [
        "Analyze AAPL",
        "Analyze MSFT",
        "Analyze NVDA",
        "Analyze AMZN",
    ]
    # Serial would take >= 0.48s; 4-way parallel should finish well under 0.36s.
    assert elapsed < 0.36, f"Expected parallel speedup, took {elapsed:.3f}s"
