---
name: prediction-markets
description: Use before discovering, pricing, buying, selling, or managing prediction-market contracts (for example Kalshi YES/NO event contracts), including settlement-rule checks and outlay caps.
---

# Prediction Markets

Load this skill before any prediction-market decision. Use the built-in `prediction_*` tools. It routes to deep references; load only the one you need.

## Hard Rules

- **Settlement rules first:** read the contract's settlement rules (for example `rules_primary`) with `prediction_get_market` before any order. Buy only the outcome whose rules match the thesis; a contract that resolves on a different event, threshold or date is a mismatch and gets zero orders.
- **Prices are probabilities:** each contract pays 1.00 USD if its outcome resolves true and 0 otherwise. Limit prices must be strictly between 0.00 and 1.00 USD. Cost = price x contracts; maximum loss on a buy = that cost.
- **Whole contracts within the cap:** contracts = floor(outlay cap / execution price). Verify `contracts * price <= cap` with a calculation tool. Respect every user price ceiling; if the ask is above it, skip the entry.
- **Liquidity:** read the quote and orderbook depth. Skip contracts with no ask, a very wide spread, or depth too thin for the intended size, and say why.
- **No conflicting legs:** to reduce an existing YES position, sell YES (`outcome="yes"`, `side="sell"`); do not buy NO against it. The same applies in reverse for NO.
- **Backtests:** never infer, guess or cite a settlement outcome that would be known only after the simulated time. Trade only on open quotes and rules visible at the strategy clock.
- **Verify:** after submitting, check order status (in backtests a bounded `orders_wait_for_terminal`) and positions before answering.

## Workflow

1. `prediction_discover_markets` to find candidates; `prediction_get_market` for rules, quotes and orderbook.
2. Match rules to the thesis; check price ceiling and liquidity.
3. Size whole contracts within the outlay cap.
4. `prediction_submit_order` with ticker, outcome, side, quantity, limit price and reason; verify fill and position.

## References

| Load | When |
| --- | --- |
| `references/contracts-rules-and-pricing.md` | Contract anatomy, settlement-rule reading, implied probability, edge and fee math. |
| `references/execution-and-portfolio.md` | Orderbook depth, YES/NO netting, exits before settlement, backtest outcome redaction. |
