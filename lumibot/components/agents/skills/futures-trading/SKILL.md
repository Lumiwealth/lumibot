---
name: futures-trading
description: Use before researching, sizing, opening, rolling, flattening, or managing a regulated futures position (CME index, energy, metals, rates, micro contracts, TopstepX or IBKR futures), including continuous-contract (cont_future) routing.
---

# Futures Trading

Load this skill before any futures decision, including under a broad mandate. It routes to deep references; load only the one you need.

## Hard Rules

- **Identity:** keep the exact typed instrument on every quote, history, indicator and order call: `symbol` plus `asset_type`. Prefer `cont_future` so LumiBot resolves the liquid active contract; use `future` with an explicit expiration only when the user names a fixed contract. Never route a futures symbol as `stock`.
- **Multiplier first:** gross notional = price x contract multiplier x contracts. Use the verified multiplier from the instrument, the broker or the user (never assume equity math). Contracts are whole numbers.
- **Tick alignment:** align every limit and stop price to the contract's tick size. A misaligned price is rejected or silently rounded.
- **Caps:** size to the largest whole contract count whose gross notional and margin stay within every user cap and available funds. If one contract breaches a cap, make a no-trade decision.
- **Sessions:** respect the venue's session and daily maintenance break; never submit a new order while the market is in a break. Use `market_clock` and the strategy clock, not equity hours.
- **Flatten exactly:** an exit sells or buys exactly the held signed quantity. Never overshoot into a reversed position unless the user authorized a reversal.
- **Evidence:** read the current quote before sizing, completed bars for signals (`market_historical_prices`, `get_indicator(s)` with the same identity), and account state per the base prompt's snapshot rules.

## Workflow

1. Confirm identity, multiplier, tick size and session state.
2. Evaluate the signal on completed bars only.
3. Size with tool-verified arithmetic; write down the decisive condition.
4. Submit one tick-aligned order with an explicit reason; verify the returned identifier, fill and final position.

## References

| Load | When |
| --- | --- |
| `references/contract-specs-and-sizing.md` | Multipliers, ticks, notional and margin math, micro vs. full-size contracts. |
| `references/sessions-rolls-and-risk.md` | Session hours, maintenance breaks, contract rolls, protective exits, prop-firm (TopstepX) limits. |
