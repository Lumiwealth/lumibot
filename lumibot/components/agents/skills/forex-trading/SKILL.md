---
name: forex-trading
description: Use before researching, sizing, opening, or closing a currency-pair (forex) or spot metal position, including pip value, lot size, leverage, and 24/5 session decisions.
---

# Forex Trading

Load this skill before any forex or spot-metal decision. It routes to deep references; load only the one you need.

## Hard Rules

- **Pair identity:** a forex pair is base/quote (EUR/USD means USD per 1 EUR). Pass `asset_type="forex"` and the quote symbol on every quote, history, indicator and order call. A currency used as the account's cash asset is not a tradable pair position.
- **Units and lots:** quantity is in base-currency units unless the broker defines lots. Standard lot = 100,000 units, mini = 10,000, micro = 1,000. Confirm the broker's unit before sizing.
- **Pip math:** a pip is 0.0001 for most pairs and 0.01 for JPY-quoted pairs. Pip value (in quote currency) = units x pip size; convert to account currency when they differ.
- **Leverage cap:** notional in account currency / equity must stay within the user's and broker's leverage limits. Never size from margin alone.
- **Sessions:** spot forex trades 24 hours a day, five days a week (Sunday evening to Friday afternoon US Eastern). Do not submit orders during the weekend closure; expect wider spreads at the daily rollover and around major releases.
- **Execution price:** buys at the valid ask, sells at the valid bid. Report the spread in pips when it matters.
- **Capability check:** forex support depends on the broker. If the registered order tools or broker do not support the pair, make a no-trade decision and say so; never route a currency pair as a stock.

## Workflow

1. Confirm pair identity, units, pip size and the account currency.
2. Evaluate the signal on completed bars with the same identity.
3. Size from risk: units = risk amount / (stop distance in pips x pip value per unit), then check the leverage cap.
4. Submit one order with an explicit reason; verify fill and position.

## References

| Load | When |
| --- | --- |
| `references/pairs-pips-and-sizing.md` | Quote conventions, pip values, cross-currency conversion, lot sizing, leverage. |
| `references/sessions-carry-and-risk.md` | Session overlaps, rollover and swap (carry), event risk, weekend gaps, backtest notes. |
