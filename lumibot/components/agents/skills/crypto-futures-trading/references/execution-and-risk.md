# Crypto Futures Execution and Risk

## Orders

- Prefer limit orders priced from the current executable quote. Market orders on thin books can slip far past the mark.
- Exits that should only shrink exposure should be reduce-only when the venue supports it, so a late fill cannot flip the position.
- Respect venue quantity step, minimum notional and price tick. Round quantities down to the step; never round up past a cap.

## Position Management

- Track entry, size, leverage, margin, unrealized P&L and accrued funding together.
- A stop that would trigger beyond the estimated liquidation price does not protect the position; move it inside or reduce size.
- Do not add to a losing leveraged position to lower the average price unless the user's rules explicitly allow it.

## Strategy Code Notes

- In strategy code a perpetual uses `Asset(symbol, Asset.AssetType.CRYPTO_FUTURE)` with an explicit quote asset. Spot uses `Asset.AssetType.CRYPTO`. Never mix them in one position's orders.
- LumiBot backtests value open perpetual positions from unrealized P&L rather than full notional.
- Backtest fills occur at the next available price after submission. Use completed bars only for signals.

## Fast Decision Pattern

For latency-sensitive perpetual strategies, compute indicators in Python first and call `self.agents.decide()` only when the pre-filter fires (see the `fast-ai-strategies` skill). Keep leverage, funding and liquidation checks in deterministic code, not in the model's judgment.
