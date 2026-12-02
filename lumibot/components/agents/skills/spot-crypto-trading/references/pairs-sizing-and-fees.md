# Spot Crypto Pairs, Sizing and Fees

## Pair Identity

- A spot pair is `(base, quote)`, for example BTC quoted in USD. In tool calls: `symbol="BTC"`, `asset_type="crypto"`, `quote_symbol="USD"`.
- In strategy code: `Asset("BTC", Asset.AssetType.CRYPTO)` with `quote=Asset("USD", Asset.AssetType.FOREX)` (or the stablecoin the venue uses) on data and order calls.
- Sanity-check magnitude: a spot BTC price near tens of thousands of dollars and a same-ticker equity near ten dollars are different instruments.

## Fractional Sizing

1. `raw_qty = cap / ask` (buys) or the held quantity being sold.
2. Round down to the venue step (for example 0.0001 BTC). Never round up.
3. Verify `qty * ask <= cap` and `qty * ask + fees <= available quote balance` with a calculation tool.
4. Respect venue minimum notional; if the rounded quantity is below it, make a no-trade decision.

## Stablecoins

- USDT and USDC usually trade near 1.00 USD but can deviate. When the user's cap is in USD and the pair is quoted in a stablecoin, state the conversion assumption.

## Fees

- `fee = notional * fee_rate`. Round-trip cost = buy fee + sell fee + spread. A trade's expected edge should clearly exceed this round-trip cost.

## Baskets and Rebalancing

- Plan the full target inventory first: target notional per pair from the capital basis and weights. Sell overweight pairs before buying underweight ones when cash is required.
- Use one order per pair; verify each identifier and refresh balances after mutations.
