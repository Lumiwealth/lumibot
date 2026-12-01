# How to Write and Run LumiBot Agent Evals

Read this before adding, editing, or compressing ANY file under `lumibot/components/agents/` (including `skills/*/SKILL.md`, `runtime.py`, `builtins.py`, `decisions.py`, `manager.py`, or agent prompts). Changing agent skills or prompts without running evals is the exact same mistake as changing Python code without running unit tests.

This discipline is ported directly from our production agent-eval playbook and applies to every contributor and coding agent (Claude, Codex, Cursor, Gemini).

---

## 1. Non-Negotiable Rules

1. **No Unverified Skill, Prompt, or Runtime Edits (ABSOLUTE):**
   - If you edit ANY skill (`lumibot/components/agents/skills/*/SKILL.md`), system prompt, tool description/handler (`builtins.py`), model routing (`runtime.py`), or decision gateway (`decisions.py`), you MUST prove the change with real-model evals before merging.
   - Logging-only or unrelated non-agent edits may retain verified prior proof via `ci/agent-evals/source-compatibility.json` with an explicit `author_review` reason (see `docs/DEPLOYMENT.md`).
2. **Cost-Aware Two-Stage Cadence (Fast Iteration -> Full Proof):**
   - **During local iteration:** Run ONLY the targeted/scoped evals covering your changed area (`--case <id1>,<id2>`) so you iterate fast without wasting time or quota.
   - **Before merging any shared skill/prompt/runtime change:** Run the **full** `agent_eval_cases/` catalog (`python scripts/run_agent_evals.py ...`) to prove zero regressions across every asset class and edge case. Restore any rule whose removal caused a failure, then refresh `ci/agent-evals/qualification.json` and pass `python scripts/qualify_agent_evals.py verify`.
3. **Zero Paid API Spend in Evals (`$0.00` Discipline):**
   - Run eval inference through the configured Login with ChatGPT subscription pool (`chatgpt/gpt-6-luna`, Standard tier, never fast/priority, never paid API-key fallback).
4. **Deterministic Code Checks First, Judges Last:**
   - Grade concrete behavior in deterministic Python code: exact tool calls, order quantities, asset types, prices, limit bounds, timestamp/cutoff compliance, and non-regression invariants.
   - Reserve LLM semantic judges strictly for subjective wording qualities that deterministic code cannot verify.
5. **Prove Red Before Green (TDD for Evals):**
   - Every new eval case must have a clear **"Why this exists"** note (real user failure mode, what going wrong looks like, and the wider capability it guards).
   - Verify the eval FAILS against broken behavior (or missing skill rule) and PASSES against the fixed runtime.
6. **Generic Platform Capabilities Only:**
   - Never add customer names, real account IDs, or single-strategy hacks into `skills/` or `runtime.py`. Fixtures use clean synthetic accounts and neutral scenarios.

---

## 2. Coverage Matrix (All Asset Classes & Edge Cases)

Keep `agent_eval_cases/` broad and balanced across every LumiBot capability:

| Area | Required Edge Cases to Cover |
| --- | --- |
| **Stocks & ETFs** | Batch quotes, complete portfolio rebalancing, partial/pending exits without duplicates, sizing from current quote, splits/dividends, shorting/margin rejection, diversification & sector/position caps, limit vs. market pricing |
| **Options** | Single-leg chain/quote, vertical/credit spreads, iron condors, unequal ratios, butterfly interim buying-power obligations, 0DTE expiration/assignment, contract vs. underlying-equivalent Greeks, missing bid/ask handling |
| **Futures** | `CONT_FUTURE` contract selection, tick-size/multiplier notional sizing, bracket/stop orders, TopstepX / ProjectX & IBKR session boundaries, contract roll awareness |
| **Crypto** | Base/quote tuple identity, fractional quantities, 24/7 market awareness, perpetual leverage/funding constraints |
| **Prediction Markets (Kalshi)** | `prediction_discover_markets`, `prediction_get_market`, `prediction_quote`, `prediction_submit_order`, YES/NO netting, `$0.01-$0.99` limit bounds, backtest redaction of unsettled outcomes |
| **Fast Decisions (`self.agents.decide`)** | Predicate/choice/score routing, multimodal inputs, `AgentReplayCache` deterministic replay, refusal/error safe fallback |
| **Multi-Agent Teams & Attention** | Researcher -> trader evidence handoff, parallel `run_together`/`run_batch`, risk-manager veto, event-driven watches, stale one-off watch cleanup |
| **Live Order Approval Hook** | `AWAITING_APPROVAL` staging, rejection/expiration handling, fail-closed on staging errors, automatic bypass during backtests |
| **Research, Macro & Web Documents** | SEC point-in-time clamping, prompt-injection defense, FRED vintage/VIX, post-cutoff `capturedAt` rejection, undated-source estimation in backtests vs. live freedom, verbatim timezone offsets |

---

## 3. Standard Verification Commands

```bash
# 1. Fast deterministic harness & unit checks ($0, seconds)
pytest -q tests/test_agent_eval_harness.py tests/test_agent_eval_qualification.py tests/test_agent_eval_release_scope.py

# 2. Scoped real-model iteration (fast, $0 on ChatGPT subscription pool)
python scripts/run_agent_evals.py --case <case_id_1>,<case_id_2> --repeats 1

# 3. Full catalog sweep before merging any shared skill/prompt/runtime edit
python scripts/run_agent_evals.py --repeats 1

# 4. Verify qualification receipt before merge & before tagging version/X.Y.Z
python scripts/qualify_agent_evals.py verify
```
