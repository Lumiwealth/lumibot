---
name: spot-crypto-trading
description: Use before researching, sizing, buying, selling, or rebalancing spot cryptocurrency (for example BTC/USD, ETH/USDT), including fractional sizing, 24/7 sessions, and base/quote pair identity.
---

# Spot Crypto Trading

Load this skill before any spot crypto decision, including under a broad mandate. It routes to deep references; load only the one you need.

## Hard Rules

- **Pair identity:** spot crypto is a base/quote pair. Pass `asset_type="crypto"` and the quote symbol (for example `quote_symbol="USD"`) on every quote, history, indicator and order call. A ticker such as BTC can also be an unrelated stock or ETF; never infer asset type from ticker text, and compare the observed price with the expected magnitude.
- **24/7:** spot crypto trades continuously, including weekends and US holidays. Do not refuse a valid order because equity markets are closed.
- **Fractional sizing:** quantity = budget / execution price, rounded down to the venue step size. Verify `quantity * price <= cap` and available quote currency with a calculation tool; never round up past a cap.
- **Quote currency:** stablecoin quotes (USDT, USDC) are not identical to USD. Keep balances and caps in the pair's quote currency and disclose conversions.
- **Execution price:** buys size at the valid ask, sells at the valid bid, limits at the limit. Spreads widen in thin hours; prefer limit orders.
- **Fees:** include taker or maker fees in the cost estimate when the venue charges them; they matter for frequent trading.

## Workflow

1. Confirm pair identity and quote currency; read the current quote.
2. Evaluate the signal on completed bars (`market_historical_prices`, `get_indicator(s)` with `asset_type="crypto"` and the quote symbol).
3. Size fractionally within every cap and the available quote balance.
4. Submit one order with an explicit reason; verify fill and final position.

## References

| Load | When |
| --- | --- |
| `references/pairs-sizing-and-fees.md` | Pair identity, step sizes, stablecoins, fee math, rebalancing baskets. |
| `references/sessions-and-execution.md` | 24/7 sessions, weekend liquidity, order types, backtest behavior. |
