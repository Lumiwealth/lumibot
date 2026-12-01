---
name: fast-ai-strategies
description: Use when building, optimizing, or operating AI trading strategies for high speed and low cost using a 3-tier funnel (pure Python pre-filter, optional fast cross-provider self.agents.decide() gate, and full reasoning agent only on active events) with strict anti-lookahead discipline.
---

# Fast AI Strategies

Load this skill before designing or running hybrid AI trading workflows so strategies stay fast, affordable, and strictly point-in-time. It routes to deep references; load only the one you need.

## The 3-Tier Fast AI Funnel

1. **Tier 1 (Pure Python Pre-Filter -- zero LLM cost):** compute indicators, drift bands, volatility/regime checks, session windows, and position caps deterministically in Python first. Gate the agent with `agent.run_if_triggered(condition, ...)` and match `self.sleeptime` to the signal bar cadence so quiet bars never wake an LLM.
2. **Tier 2 (Optional Fast `self.agents.decide()` Gate):** when a qualitative check helps before full tool-using reasoning, call `self.agents.decide()` with bounded predicates, choices, or scores. You may mix providers intentionally (for example a fast OpenAI or Gemini decision gate before waking a stronger reasoning model for final execution). Always fail closed (no trade) on refusal, low confidence, or error.
3. **Tier 3 (Full Reasoning Agent Only on Active Days):** wake the full ADK reasoning agent only when Tiers 1 and 2 fire. Keep strong reasoning quality instead of blindly downgrading reasoning effort; get speed by eliminating no-op wakes, batching quotes/indicators, reusing complete backtest `account_snapshot` state, and keeping `AgentReplayCache` enabled.

## Hard Rules

- **No no-op LLM wakes:** if Python already knows cash, drift, indicators, or cooldowns prevent a trade, return without calling the model.
- **Deterministic risk rails:** enforce position caps, leverage limits, notional bounds, and tick alignment in code and tool checks, never prose alone.
- **Strict anti-lookahead in backtests:** treat the simulated clock as a hard wall across bars, indicators, macro/SEC vintages, filings, news, YouTube videos, custom APIs, and prediction markets. Never open a source known to be public after the clock; undated sources stay allowed with a disclosed estimate; live trading has no date gates.
- **Reuse complete backtest snapshots:** on a frozen backtest clock, rely directly on a complete injected `account_snapshot`; reread account tools only after an order mutation or omitted rows.

## References

| Load | When |
| --- | --- |
| `references/tiered-architecture-and-decide.md` | Tier 1 `run_if_triggered`, Tier 2 cross-provider `self.agents.decide()` gates, Tier 3 batching and replay caching. |
| `references/anti-lookahead-and-external-data.md` | Point-in-time rules for bars, filings, YouTube/news, custom user APIs, browser tools, and live vs. backtest boundaries. |
