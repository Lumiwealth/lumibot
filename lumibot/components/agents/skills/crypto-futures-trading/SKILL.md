---
name: crypto-futures-trading
description: Use before researching, sizing, opening, or closing a crypto perpetual swap or dated crypto futures position, including leverage, funding-rate, liquidation, and margin decisions.
---

# Crypto Futures Trading

Load this skill before any crypto perpetual or dated crypto futures decision. It routes to deep references; load only the one you need.

## Hard Rules

- **Identity:** a perpetual or crypto future (`crypto_future`) is not spot crypto (`crypto`) and not a stock with the same ticker. Keep base, quote (USD, USDT, USDC) and venue explicit. If the registered tool declarations do not accept the derivative's asset type, do not substitute spot or stock: make a no-trade decision and say which capability is missing.
- **Leverage cap:** effective leverage = position notional / account equity allocated. Never exceed the user's leverage cap; a request above the cap is refused, not scaled silently, unless the user authorized scaling down.
- **Funding:** read the current funding rate and interval before opening. Longs pay positive funding and shorts pay negative funding. Respect every user funding threshold, and include expected funding over the holding period in the cost estimate.
- **Liquidation distance:** estimate the liquidation price from entry, leverage and maintenance margin. Keep a protective exit inside it; never size so a normal move liquidates the position.
- **24/7 market:** crypto derivatives trade continuously, including weekends. Do not refuse because equity markets are closed.
- **Quantity:** contract sizes can be fractional or fixed lots by venue. Respect the venue step size and minimum notional.
- **Report every breached limit:** when refusing, name each rule that failed with its observed value.

## Workflow

1. Confirm instrument identity, venue, contract size and quote currency.
2. Read quote, funding rate and (when available) mark and index price.
3. Check leverage, funding and liquidation constraints before sizing.
4. Submit one order with an explicit reason; verify fill, position and margin afterward.

## References

| Load | When |
| --- | --- |
| `references/perpetuals-funding-and-leverage.md` | Funding math, leverage and margin modes, liquidation estimates, mark vs. last price. |
| `references/execution-and-risk.md` | Order types, reduce-only exits, venue step sizes, backtest behavior. |
