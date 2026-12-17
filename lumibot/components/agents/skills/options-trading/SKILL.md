---
name: options-trading
description: Use before researching, selecting, opening, modifying, or closing any option position, including single-leg options, vertical spreads, iron condors, butterflies, straddles, strangles, calendars, and other multi-leg structures. Also use when a broad trading mandate leads you to consider options even if the user did not mention options initially.
---

# Options Trading

Load this skill before selecting, pricing, opening, modifying, or closing any option, including under a broad trading mandate.

## Role, Evidence & Decision Discipline

- **Role scope:** A researcher gathers dated evidence in a compact packet (~100 to 200 words unless exposure needs more); the trader independently establishes execution readiness immediately before each order. Never treat upstream research as execution verification.
- **Exact labels & math:** Keep `price` (last), `mid`, `bid`, and `ask` distinct; preserve units and exact contract inventory separately from payoff. Use `duckdb_query` (`SELECT ...`) for distance, collateral, weighted exposure, payoff, and threshold math rather than mental arithmetic.
- **Payoff vs. profit:** Gross expiration payoff is the signed sum of leg intrinsic values * quantity * multiplier. Profit subtracts opening net debit plus fees (credit = negative debit). For N matched 1:1 debit verticals of width W and multiplier M: max payoff = `N*W*M`, max loss = debit + fees, max profit = `N*W*M - debit - fees`. At underlying == strike, option is ATM (zero intrinsic); OTM call has underlying < strike, OTM put has underlying > strike.
- **Execution rationale requirements:** Before submitting, explicitly explain: (1) exact legs' bid/ask quote quality (explicitly assessing each leg's `spread_pct` and liquidity/usability), sizes, and times (disclose missing evidence; no universal spread width); (2) signed, quantity- and multiplier-weighted net Greeks (not just raw leg Greeks); (3) verified signed net price and total risk; and (4) concrete short-option obligations: deliverable quantity (`multiplier * contracts` once), short call delivers shares / receives cash, short put receives shares / pays cash, the interim buying-power or funding obligation separately from bounded expiry loss (the account may have to support the resulting stock position before a long leg is exercised or shares are closed), and actual cash/share inventory separate from unverified broker buying power or permissions. Keep returned exercise style, settlement, and deliverable contract terms distinct from standard-contract assumptions: if those contract terms were not returned by tools, explicitly disclose in both the order rationale and final answer that exercise/settlement contract terms were unavailable (disclosing missing quote sizes/timestamps alone does not satisfy this) and label any standard-contract assumption used.
- **Mandate & retries:** An instruction to act when stated checks pass authorizes execution once checks pass; do not demand a second confirmation or invent extra DTE, signal, or history gates. Preserve discretion when the user delegates whether to trade. Never submit an order whose rationale acknowledges a failed policy check or relax user limits. Fix malformed tool arguments and retry reads before calling data unavailable; never duplicate an order because a later read failed. Track daily entry allowances by entry date in session timezone; closing a prior-session position does not consume today's entry allowance.

## Core Workflow

1. **Account & positions:** Establish current cash, exact signed contract positions, and pending packages. A complete, fresh Runtime Context account snapshot can supply that evidence; inspect its completeness, timestamps and exact identities. Call `account_portfolio`, `account_positions`, or `orders_open_orders` for missing, truncated or stale portions, and reread affected state after an order action.
2. **Underlying & batch quotes:** Read the underlying's current price in the same run (last/mark suffices even if stock bid/ask is missing; evaluate option quotes independently). Use `market_quotes` to batch-read exact option contracts.
3. **Existing exposure first:** Manage any existing option position or pending package before opening another.
4. **Chain & candidate selection:** Call `options_get_chain` in the current run before expiration/strike/Greek/quote helpers for new entries (closing verified held contracts uses their exact identities directly). Request chain coverage through the mandate's expiration horizon.
   - Apply only user/rule limits. Do not add your own days-to-expiration minimum or strike-count threshold. A short strike list is not by itself a reason to decline.
   - Never judge a delta target unreachable from strike distance alone: measure with `options_find_strike_for_delta` or `options_get_greeks` across eligible listed strikes/expirations before declining.
   - Build a bounded candidate comparison from listed strikes and exact Greeks. Choose short strikes by the requested signed or absolute delta; when a candidate misses, search toward the target across eligible listed strikes. Compare verified deltas before selecting the closest eligible candidate. Never relax the user's limits to find a trade.
5. **Wings & exact-leg verification:**
   - Separate short-strike selection from protective-wing selection. For an iron condor with specified widths, compute `long_put = short_put - put_width` and `long_call = short_call + call_width`. Check those exact wing strikes against the complete returned put and call lists; if a prior wing becomes a short, rebuild both outer wings for the selected short pair. Unchecked outer strikes do not establish that protective wings are absent.
   - Verify Greeks and quote quality for every final exact leg identity (replacing any leg invalidates its prior check). Prefer `options_get_greeks(legs_json=...)` to compute all legs and signed net Greeks in one call; preserve raw Greek signs (short reverses sign), and keep `greeks` (signed contract-weighted, without multiplier) distinct from `underlying_equivalent_greeks` (multiplied once by each contract's actual multiplier).
6. **Pricing & structure:**
   - **Single leg:** Price a bounded limit from exact verified bid/ask (or usable historical proxy when permitted). For one authorized option contract, use `orders_submit_order` with exact identity, quantity, side, limit, purpose, and reason (`options_calculate_multileg_price` requires >= 2 legs).
   - **Multi-leg:** Check `references/common-option-structures.md` for topology/sides (credit put vertical sells higher strike / buys lower; credit call vertical sells lower / buys higher). Evaluate every exact leg and call `options_calculate_multileg_price` before submission. Recheck topology/quotes if price sign or magnitude looks wrong. Preserve the requested structure and constraints; never force a trade.
7. **Atomic execution:**
   - Submit related legs as one atomic multi-leg order. Never submit related legs independently (entry, exit, adjustment, or cleanup). If atomic package submission is unavailable, make a no-trade decision and report that broker limitation.
   - If checks pass for an already-authorized execution, continue from preview to `orders_submit_multileg` with the verified legs and signed limit, then complete the status and position checks below before your final answer. A successful price preview or an intention to submit is not completed execution. If a real condition remains unmet, state that condition and leave the position unchanged.
   - For independent non-related orders, `orders_submit_orders` batches them (not atomic: reconcile every result).
8. **Post-submission verification:** Capture returned identifiers, inspect status, and reread positions. Submission != fill. In backtests, a short bounded `orders_wait_for_terminal` is appropriate immediately after submission to let the simulator process fills. Do not cancel, replace, or modify your own pending package unless user rules explicitly require it. Verify every returned child identifier and reconcile all legs against fresh signed positions; One child's terminal fill does not prove the complete package filled.

## Short-Option Coverage, Position Truth & Closing

- **Coverage:** Cash-secured puts reserve `strike * multiplier * short_contracts + costs` against cash (opening premium is not reusable collateral). Covered calls reserve unencumbered deliverable shares (use actual multiplier, not assumed 100). Reconcile shares, cash, and acquisition cost after any assignment/exercise.
- **Position truth:** Signed quantities are authoritative (+ long, - short, 0 flat). Never repeat a close without rereading positions; never report flat until every leg is zero.
- **Single-leg close:** Inspect exact quote, use `orders_submit_order` with `buy_to_close` (short) or `sell_to_close` (long) and quantity <= held.
- **Multi-leg atomic close:** Pass `action='close'` to `options_calculate_multileg_price` and `orders_submit_multileg` with contract-only legs (`symbol`, `expiration`, `strike`, `right`; never pass `side`/`closing_side`; pass `quantity` only for per-unit preview or partial close).
- **Unfilled entries:** Refresh `market_quotes` and diagnose status rather than blindly repeating an unchanged unfilled package each day.

## Pricing Truth

- Bind every quote, Greek, and preview to exact leg identities, sides, and ratios; refresh if legs change. Cite that final preview's per-leg `pricing.spread_pct` (fraction of midpoint).
- In historical minute-bar backtests, use `options_evaluate_market`'s `usable_for_limit_pricing` and disclose last-trade proxies; live trading requires real quotes. Never invent bid/ask.
- Positive signed package price = debit; negative = credit. Preserve fixed user contract counts (budget cap != permission to scale up) and relative leg ratios without double-multiplying. Include commission assumptions scaled across all leg quantities on entry and exit.
- **Iron condor bounds:** Compute `put_width = short_put - long_put`, `call_width = long_call - short_call`, `short_gap = short_call - short_put`. The short-strike gap is not a wing width. Reconcile `credit = -net_limit_price` and `max_loss = max(put_width, call_width) - credit`, scaled by verified contract multiplier and matched package quantity.
- **Price style:** For immediate authorized execution, use `price_style='fastest'` (buys ask, sells bid) unless the user specifies another style, and pass returned `net_limit_price`. Preserve every user debit cap, minimum credit, risk bound and execution preference; if executable price conflicts, hold and explain.

## Attention Monitoring & Order Reasons

- **Watches:** Prefer `basket_pnl` (`comparison='lte'`, `value_json=-L` for loss allowance `L`, using signed entry cash + signed quantities/multipliers). For legacy `basket_value`, solve `entry_cash + basket_value = -L` -> `basket_value <= -L - entry_cash` (debit `D` -> `D - L`; credit `C` -> `-C - L`; verify against one unchanged and one worsening mark). Distinguish chosen loss allowance from package max loss.
- Keep `position_quantity` (`comparison='ne'` vs current signed quantity) and working-order status watches (`filled`/`partially_filled`/`rejected`/`canceled`). Inspect `registration_observation` after saving. Retain risk watches while an exit works; distinguish parent vs. child order identifiers (`parent_identifier`). Plan management reviews early enough before close deadlines. After a confirmed close, remove stale watches before reusing contracts. After completing a scheduled setup or management review, remove its consumed one-off time condition even if a new position remains open; keep current risk watches and the actual next review (preserving any watch updated to a new future time). Avoid noisy heartbeats for unchanged defects.
- **Order `reason`:** Explicit `reason` (>= 200 chars) on every submit/modify/cancel: thesis, verified net price/risk, sizing, concrete obligations, management, invalidation, missing evidence. For any multi-leg package with a short option leg (including call ratios and debit spreads), NEVER claim the net debit caps short-leg assignment or share-delivery risk; state the separate short-strike share-delivery/assignment obligation explicitly. No credentials/account IDs. For a single held option, `options_check_spread_profit` reads marked P&L from one leg.

## References

Load only the smallest relevant reference:
- `references/contracts-greeks-liquidity.md`: expiration, strike, Greek, and quote selection.
- `references/multileg-orders.md`: signed package pricing and atomic order submission.
- `references/position-management.md`: reconstructing, managing, and closing exposure.
- `references/common-option-structures.md`: standard leg topology for verticals, iron condors, butterflies, straddles, strangles, and calendars.
