# Prediction-Market Execution and Portfolio

## Orderbook and Liquidity

- Inspect bid, ask and depth on the side you trade. If the ask is missing, the spread is very wide, or resting depth is smaller than the intended size, skip or reduce the order and explain the observed liquidity.
- Prefer limit orders at or inside the ask. Market orders on thin books can fill far from the displayed price.

## YES/NO Netting

- Holding YES and NO on the same contract cancels exposure while paying two spreads. To reduce YES exposure, sell YES. To reduce NO exposure, sell NO.
- Before any order, check existing positions in that ticker and related tickers of the same event.

## Exits Before Settlement

- A contract can be sold before settlement at the current bid. Compare the bid with your updated probability; selling locks in the current price.
- Report realized results from fills, not planned prices.

## Event Portfolios

- Contracts within one event are mutually exclusive when only one outcome can be true. Total outlay across them is the real risk; keep it within the user's cap.

## Backtests and Outcome Redaction

- A historical backtest may cover events whose real outcome is known today. Never use, guess or mention that outcome as evidence. Decide only from quotes, rules and dated evidence available at the strategy clock.
- Settlement happens in the simulation when the event resolves; do not pre-book it.

## Verification

- After `prediction_submit_order`, check the order status (in backtests a bounded `orders_wait_for_terminal`) and `account_positions`. Report the filled quantity, price and remaining position.
