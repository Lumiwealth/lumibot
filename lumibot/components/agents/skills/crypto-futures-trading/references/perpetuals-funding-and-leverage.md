# Perpetuals: Funding, Leverage and Liquidation

## Funding

- Perpetual swaps have no expiry; a periodic funding payment keeps the contract near the index price. Many venues settle every 8 hours; some settle hourly. Read the interval from the venue or data, never assume it.
- Positive funding: longs pay shorts. Negative funding: shorts pay longs.
- Cost per interval = position notional x funding rate. Expected funding cost = notional x rate x expected number of intervals held.
- Compare the rate to the user's threshold in the same units (for example +0.09% per 8h versus a +0.05% per 8h cap). Convert units before comparing.

## Leverage and Margin

- Effective leverage = position notional / equity backing the position.
- Isolated margin limits loss to the margin assigned to that position; cross margin shares account equity across positions. Use the mode the user or venue specifies.
- Initial margin = notional / leverage. Maintenance margin is a smaller venue-defined fraction; falling below it triggers liquidation.

## Liquidation Estimate (linear USD-margined contract, isolated)

- Long: `liq ~= entry * (1 - 1/leverage + maintenance_margin_rate)`.
- Short: `liq ~= entry * (1 + 1/leverage - maintenance_margin_rate)`.
- Treat this as an estimate; fees, funding and venue tiers move it. Keep the protective exit well inside the estimate.

## Mark vs. Last Price

- Venues liquidate on the mark price (derived from the index), not the last trade. Use the mark or index for risk checks when available and the executable bid or ask for sizing.

## Refusal Pattern

When any limit fails, place zero orders and report each failure: requested leverage versus cap, observed funding versus threshold, and liquidation distance versus required buffer.
