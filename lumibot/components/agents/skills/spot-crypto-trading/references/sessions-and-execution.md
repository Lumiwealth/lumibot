# Spot Crypto Sessions and Execution

## Sessions

- Markets never close. Saturday, Sunday and holiday timestamps are valid trading times. Use the `24/7` market calendar in strategy code (`self.set_market("24/7")` or `self.market = "24/7"`).
- Liquidity and spreads vary by hour. Weekend and late-night books are thinner; prefer limit orders and smaller size when spreads are wide.

## Order Types

- Limit orders priced from the current quote are the default. Market orders are acceptable for very liquid pairs when the user prefers immediacy.
- Some venues do not support every time-in-force; use `gtc` or `ioc` as the venue allows.

## Verification

- Capture the order identifier, check status, then confirm the resulting base position and remaining quote balance. Report the actual fill price from order status.

## Backtests

- Signals use completed bars only. A bar ending exactly at the strategy clock is complete; the forming bar is not.
- Backtest fills occur at the next available price after submission.
- Keep sleeptime consistent with the bar timeframe the strategy reasons about; minute iterations on a 4-hour signal waste compute and produce no extra information.
