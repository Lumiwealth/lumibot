# Pure-Python Pre-LLM Gating, Tool Scoping & Optional `decide()`

## Tier 1: Pure-Python Pre-LLM Gate (Primary Lever -- Works for 100% of Models)

Do NOT require users on Claude, Gemini, Grok, or OpenAI to mix providers just to make a strategy fast. A pure-Python gate in `on_trading_iteration()` delivers the biggest speedup (often 5x to 30x fewer LLM calls) with **zero provider mixing** and **zero LLM cost** on quiet bars:

- **Event / filing / media gating:** check in Python whether any new disclosure, SEC filing, news item, or video became public since the last processed watermark (strictly `<= current_datetime` in backtests). If nothing new appeared and portfolio drift is within threshold, skip waking the researcher and trader completely.
- **Quantitative / regime gating:** compute completed-bar indicators (RSI, SMA/EMA, ATR, breakout highs/lows, volatility regime), drift bands (> 2pp from target weights), cash reserves, cooldowns, and session windows deterministically in Python before calling any LLM.
- **Bar-cadence alignment:** set `self.sleeptime` to the strategy's real signal cadence (`"1D"`, `"4H"`, `"1H"` -- never `"1M"` for daily/4H logic).
- **Use `agent.run_if_triggered(...)`:** pass the boolean trigger (or zero-arg predicate callable) and a compact `context` dict so quiet bars return immediately with zero tokens and `result.payload["gate_triggered"] == False`.
- **Keep prompt prefixes cacheable:** put standing rules in `system_prompt` and pass only compact changing state in `context` (omitting redundant boilerplate `task_prompt` when standing instructions suffice).

```python
has_new_event = self._has_new_event_since(self.vars.get("last_event_id"))
needs_rebalance = self._max_weight_drift() > 0.02 or not self.get_positions()
res = self.agents["trader"].run_if_triggered(
    has_new_event or needs_rebalance,
    context={"as_of": self.get_datetime().isoformat(), "trigger": "new_event" if has_new_event else "drift"},
    skip_reason="no_new_event_or_drift",
)
```

## Tool-Group Scoping & Context-Size Discipline

- **Omit unused heavy tool groups:** on `self.agents.create(...)`, pass `allow_browser=False` when an agent only uses `read_document` / `http_request` / `web_search` (drops 11 `browser_*` declarations), and pass `exclude_tool_groups=(...)` (valid groups: `"attention"`, `"browser"`, `"docs"`, `"duckdb"`, `"fundamentals"`, `"indicators"`, `"macro"`, `"memory"`, `"news"`, `"notifications"`, `"options"`, `"prediction"`, `"web"`) to drop irrelevant schemas on Turn 1.
- **Load large multi-symbol histories into DuckDB:** pass `table_name=...` to `market_historical_prices` and query aggregates via `duckdb_query` instead of dumping raw OHLCV JSON into context.
- **Batch reads & parallel execution:** prefer `market_quotes`, `market_last_prices`, and `get_indicators` over per-symbol loops; read-only built-in tools execute concurrently.

## Tier 2: Optional Qualitative `self.agents.decide()` Gate

Use `self.agents.decide(evidence=..., questions=[...], model=...)` ONLY when a quick qualitative check (such as classifying a headline or checking a discretionary setup) helps before waking a full tool-using reasoning agent:

- **Same-provider OR optional cross-provider:** `decide()` works with the strategy's own model/provider (zero provider mixing) or, when a user explicitly wants it, a faster model before waking a deeper reasoning agent.
- **Bounded outputs:** use `Predicate` (probability threshold, e.g. `>= 0.70`), `Choice` (discrete action `buy`/`sell`/`hold`/`close`), or `Score` (bounded conviction scale).
- **Fail closed:** on refusal, missing answer, error, or sub-threshold probability/score, take zero trade action and do not wake Tier 3.
- **Replay cache:** keep `AgentReplayCache` enabled in backtests so identical evidence + questions replay deterministically at zero cost.

## Tier 3: Full Reasoning Agent on Active Events Only

- Wake the full ADK reasoning agent only when Tier 1 (and optional Tier 2) fires. Keep strong reasoning effort on active trade days instead of blindly degrading reasoning quality.
- For multi-agent teams, separate read-only research (`allow_trading=False`, `replay_scope="research"`) from execution (`allow_trading=True`) and run independent research tasks via `run_together()` / `run_batch()`.
- In backtests, rely directly on a complete injected `account_snapshot` for initial account/position/open-order checks; reread account tools only after an order mutation or when rows were omitted.
