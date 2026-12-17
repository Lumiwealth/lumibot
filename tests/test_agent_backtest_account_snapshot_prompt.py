"""Account-snapshot guidance differs between a frozen backtest clock and live trading.

Live trading keeps its fill-freshness safety: orders can fill asynchronously, so the
injected snapshot can be stale and option orders and hold decisions require fresh
account reads in the run.

A backtest freezes the simulated clock while the agent runs, so nothing can fill or
change before the agent's own order mutation. Re-reading a complete snapshot with
account_portfolio, account_positions and orders_open_orders in that case only adds
model turns. The backtest prompt must therefore tell the agent to rely on a complete
snapshot and to refresh only after an order mutation or when the snapshot omits rows.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from lumibot.components.agents import AgentManager


class _Vars:
    pass


class _Strategy:
    parameters = {}

    def __init__(self, *, backtesting: bool):
        self.is_backtesting = backtesting
        self.vars = _Vars()

    def get_datetime(self):
        return datetime(2026, 1, 2, tzinfo=timezone.utc)

    def log_message(self, *args, **kwargs):
        return None


def _prompt(*, backtesting: bool, account_snapshot: dict | None = None) -> str:
    agent = AgentManager(_Strategy(backtesting=backtesting)).create(name="trader", allow_trading=True)
    context = agent._runtime_context()
    if account_snapshot is not None:
        context = dict(context)
        context["account_snapshot"] = {**context["account_snapshot"], **account_snapshot}
    return " ".join(agent._base_system_prompt(context).split())


LIVE_FILL_FRESHNESS_RULES = (
    "A complete current injected snapshot satisfies the initial account and open-order checks for non-option orders",
    "Before an option order, call account_portfolio, account_positions, and orders_open_orders in this run even when the snapshot is complete",
    "Before relying on an existing position or pending order, call account_positions and orders_open_orders in this run; the injected snapshot can be stale about fills",
    "Before placing any trade, use tools to check current positions, available cash, and portfolio value.",
)


@pytest.mark.parametrize("rule", LIVE_FILL_FRESHNESS_RULES)
def test_live_prompt_keeps_fill_freshness_safety(rule):
    assert rule in _prompt(backtesting=False)


def test_live_prompt_does_not_receive_backtest_snapshot_reliance():
    prompt = _prompt(backtesting=False)
    assert "frozen" not in prompt
    assert "rely on it directly" not in prompt


@pytest.mark.parametrize("rule", LIVE_FILL_FRESHNESS_RULES)
def test_backtest_prompt_drops_live_only_refresh_requirements(rule):
    # These live rules contradict a complete snapshot on a frozen clock and
    # cost three extra tool turns per backtest agent run.
    assert rule not in _prompt(backtesting=True)


def test_backtest_prompt_relies_on_a_complete_snapshot_for_every_initial_account_check():
    prompt = _prompt(backtesting=True)
    assert "The backtest clock is frozen while you run" in prompt
    assert "nothing can fill or change before your own order mutation" in prompt
    assert (
        "rely on it directly for initial cash, portfolio value, positions (including options and other "
        "derivatives) and open orders" in prompt
    )
    assert "for stock, option and multi-leg orders and for hold or no-duplicate decisions" in prompt


def test_backtest_prompt_names_exactly_when_account_tools_are_still_required():
    prompt = _prompt(backtesting=True)
    assert (
        "Call account_portfolio, account_positions or orders_open_orders only after an order mutation in this run, "
        "or when the snapshot is incomplete, positions_omitted > 0 or open_orders_omitted > 0" in prompt
    )
    # The post-mutation refresh is unchanged in both modes.
    assert (
        "After any order mutation, Lumibot requires fresh complete account_positions and orders_open_orders "
        "pagination plus account_portfolio before another order." in prompt
    )


def test_backtest_prompt_keeps_auditable_account_evidence_and_hold_reasons():
    prompt = _prompt(backtesting=True)
    assert "In your final decision, name the account state you relied on before any order" in prompt
    assert "treat any upstream research or handoff packet as unverified evidence" in prompt
    assert (
        "When you decide not to order, name the existing position or pending order that already covers the "
        "decision, or the missing condition that blocks it" in prompt
    )
    assert "cite the snapshot row you relied on" in prompt


def test_backtest_prompt_still_requires_pagination_when_the_snapshot_omits_rows():
    prompt = _prompt(backtesting=True, account_snapshot={"positions_omitted": 3, "open_orders_omitted": 2})
    assert "3 positions are omitted from the injected snapshot; they still exist." in prompt
    assert "2 open orders are omitted from the injected snapshot; they still exist." in prompt
    assert "positions_omitted > 0 or open_orders_omitted > 0" in prompt
