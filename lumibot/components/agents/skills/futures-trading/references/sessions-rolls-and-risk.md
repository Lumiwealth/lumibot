# Futures Sessions, Rolls and Risk

## Sessions

- CME equity index futures trade nearly 24 hours, Sunday evening to Friday afternoon (US Eastern), with a daily maintenance break from 17:00 to 18:00 America/New_York. Convert the strategy clock to Eastern time with daylight-saving awareness before deciding.
- During a maintenance break or weekend closure, place zero new orders. State when the session reopens.
- Liquidity is thinner overnight. Prefer limit orders and smaller size outside the regular cash session unless the user's rules say otherwise.
- Use broker-reported `market_clock` fields when present; unknown fields are not proof the market is closed.

## Rolls

- Quarterly index contracts (March, June, September, December) roll roughly a week before expiration as volume moves to the next contract.
- With `cont_future`, LumiBot resolves the active contract. Note roll handling in your report when the decision is near a roll date.
- Never open a new position in an expiring fixed contract with thin volume when the user asked for ongoing exposure.

## Protective Exits

- A stop or exit closes exactly the held quantity: long +N closes with a sell of N; short -N closes with a buy of N.
- Verify the position is flat (or at the intended size) after the fill. Report the fill price from order status, not the planned price.
- Do not stack a new exit on top of a pending exit for the same position; inspect the pending order first.

## Prop-Firm and Funded Accounts (for example TopstepX)

- Respect the account's daily loss limit, trailing drawdown, maximum contracts and any flat-by time the user provides. These are hard limits, not targets.
- When a rule would be breached by the next order, make a no-trade decision and name the rule.

## Backtest Notes

- Signals use completed bars only. A bar ending exactly at the strategy clock is complete; the forming bar is not.
- Backtest fills occur at the next available price after submission, which is the realistic broker behavior.
