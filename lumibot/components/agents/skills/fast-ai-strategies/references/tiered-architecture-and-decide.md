# Tiered Architecture and Fast Decision Gating

## Tier 1: Pure Python Pre-Filter

- Run deterministic checks in `on_trading_iteration()` before touching any LLM:
  - Bar-cadence alignment (`sleeptime="1D"`, `"4H"`, `"1H"` -- never `"1M"` for slow signals).
  - Indicator / breakout / drift-band / regime predicates computed over completed bars.
  - Cooldown, max-positions, cash-reserve, and session-open checks.
- Pass the boolean trigger into `agent.run_if_triggered(triggered, context=compact_context)` so quiet iterations cost zero tokens and record `gate_triggered=False`.
- Omit redundant boilerplate `task_prompt` text when standing instructions live in `system_prompt`; pass only compact structured `context` so prompt prefixes stay cacheable.

## Tier 2: Optional Cross-Provider `self.agents.decide()` Gate

- Use `self.agents.decide(evidence=..., questions=[...], model=...)` for fast, bounded structured routing:
  - **Predicate:** probability threshold (for example `is_breakout.probability >= 0.70`).
  - **Choice:** discrete action (`buy`, `sell`, `hold`, `close`).
  - **Score:** bounded conviction scale used to filter or scale sizing within hard caps.
- **Cross-provider funneling:** a strategy may run `self.agents.decide()` on a fast, low-cost model (for example `openai/gpt-6-luna` or a fast Gemini model) and wake a deeper reasoning trader agent (for example Opus, Sol, or Neon) ONLY when the Tier 2 gate passes. This delivers large speedups without weakening reasoning on actual trade days.
- **Fail closed:** if `decide()` returns a refusal, missing answer, error, or sub-threshold probability/score, take zero trade action and do not wake Tier 3.
- **Replay cache:** keep `AgentReplayCache` enabled in backtests so identical evidence + questions replay deterministically at zero cost.

## Tier 3: Full Reasoning Agent on Active Events Only

- Wake the full tool-using agent only on active days/events (rebalance triggers, new filings, confirmed technical setups, risk events).
- Use batch read tools (`market_quotes`, `market_last_prices`, `get_indicators`) and let read-only tool calls execute in parallel rather than serial symbol loops.
- For multi-agent teams, separate read-only research (`allow_trading=False`, `replay_scope="research"`) from execution (`allow_trading=True`) and run independent research tasks via `run_together()` / `run_batch()`.
- In backtests, rely directly on a complete injected `account_snapshot` for initial account/position/open-order checks; reread account tools only after an order mutation or when rows were omitted.
