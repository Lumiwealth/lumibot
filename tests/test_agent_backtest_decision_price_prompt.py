"""Backtest agents may decide on the last completed bar and must not treat missing research as a veto.

Why this exists: in production AI-strategy backtests on daily bars, trading agents
held cash on every decision because they read the last completed bar's price as a
"prior-session mark, not an executable quote", and because news/macro research
tools returned nothing. In a backtest the latest completed bar is the current
market, and a submitted order fills at the next available price after
submission, exactly like a broker. These checks cover both prompt paths (full and
capability-scoped) and confirm the backtest-only wording does not leak into live
mode. Fill timing and fill price code are not touched by this rule.
"""

import pytest

from lumibot.components.agents.manager import AgentManager
from lumibot.components.agents.skills import builtin_skill_directories
from tests.test_agent_tool_permissions import _Strategy


def _prompt(*, backtesting: bool, scoped: bool) -> str:
    strategy = _Strategy()
    strategy.is_backtesting = backtesting
    kwargs = {"exclude_tool_groups": ["options"]} if scoped else {}
    agent = AgentManager(strategy).create(name="agent", allow_trading=True, **kwargs)
    return " ".join(agent._base_system_prompt(agent._runtime_context()).split())


@pytest.mark.parametrize("scoped", [False, True])
def test_backtest_prompt_states_decision_price_and_next_price_fill(scoped):
    prompt = _prompt(backtesting=True, scoped=scoped)
    assert "latest completed bar is the current market" in prompt
    assert "fills at the next available price after submission" in prompt
    assert "Missing or failed research is a disclosed limitation, not by itself a reason to hold" in prompt


@pytest.mark.parametrize("scoped", [False, True])
def test_live_prompt_has_no_backtest_decision_price_rule(scoped):
    prompt = _prompt(backtesting=False, scoped=scoped)
    assert "latest completed bar is the current market" not in prompt


def test_stock_skill_allows_last_completed_bar_as_backtest_decision_price():
    skill = next(path for path in builtin_skill_directories() if path.name == "stock-trading")
    text = " ".join((skill / "SKILL.md").read_text(encoding="utf-8").split())
    assert "In a backtest the latest completed bar's close is the decision price" in text
    assert "fills at the next available price after submission" in text
