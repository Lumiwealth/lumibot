---
name: fast-ai-strategies
description: Use when building, optimizing, or operating AI trading strategies for high speed and low cost using pure-Python pre-LLM gating (zero provider mixing), optional self.agents.decide() gates, scoped tool groups, and strict anti-lookahead discipline.
---

# Fast AI Strategies

Load this skill before designing or running hybrid AI trading workflows so strategies stay fast, affordable, and point-in-time across every provider (Claude, Gemini, Grok, OpenAI). Load only the reference file you need.

## Speed-First Architecture (Pure-Python Gate First)

1. **Tier 1 (Default & Universal -- Pure-Python Pre-LLM Gate, zero LLM cost, zero provider mixing):** compute deterministic triggers in Python before waking any LLM (new filings/news/videos, indicators, drift bands, regime shifts, cooldowns, session windows). Gate the agent with `agent.run_if_triggered(condition, ...)` and match `self.sleeptime` to the signal bar cadence so quiet bars cost zero tokens. Works identically for 100% of models with zero provider mixing.
2. **Tier 2 (Optional `self.agents.decide()` Gate):** only when a quick qualitative check helps before full reasoning, call `self.agents.decide()` with bounded predicates, choices, or scores. Works on the same model/provider (no mixing required) or optionally a faster secondary model. Always fail closed on refusal, low confidence, or error.
3. **Tier 3 (Full Reasoning Agent on Active Events Only):** wake the ADK agent only when Tier 1 (and optional Tier 2) fires. Keep strong reasoning effort; cut latency and tokens via `allow_browser=False`, `exclude_tool_groups=(...)`, batched reads, complete backtest `account_snapshot` reuse, and `AgentReplayCache`.

## Hard Rules

- **No no-op LLM wakes:** if Python already knows no new event/signal/drift occurred, return without calling any LLM.
- **Deterministic risk rails:** enforce position caps, leverage, notional bounds, and tick alignment in code and tool checks.
- **Strict backtest anti-lookahead:** treat the simulated clock as a hard wall across bars, indicators, filings, news, videos, and custom APIs; undated sources remain allowed with a disclosed estimate; live trading has no date gates.
- **Reuse complete backtest snapshots:** rely directly on a complete injected `account_snapshot`; reread account tools only after an order mutation or omitted rows.

## References

| Load | When |
| --- | --- |
| `references/tiered-architecture-and-decide.md` | Pure-Python `run_if_triggered` gating, tool scoping, optional `self.agents.decide()`, batching, and replay caching. |
| `references/anti-lookahead-and-external-data.md` | Point-in-time rules for bars, filings, YouTube/news, custom APIs, browser tools, and live vs. backtest boundaries. |
