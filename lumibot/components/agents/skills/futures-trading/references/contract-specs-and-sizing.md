# Futures Contract Specs and Sizing

## Identity

- `cont_future` is a continuous series: LumiBot maps it to the currently active, liquid contract for data and orders. Use it for ongoing strategies and near roll dates.
- `future` is one fixed contract and needs its expiration. Use it only when the user names that contract; an expired or thin fixed contract is not a substitute for the active one.
- Keep the same `symbol`, `asset_type` (and `exchange` when supplied) across `market_quote`, `market_historical_prices`, `get_indicator(s)` and the order tool. A mismatch is a different instrument.

## Common US Index Contracts (verify against the instrument or broker before relying on them)

| Symbol | Contract | Multiplier ($ per point) | Tick | Tick value |
| --- | --- | ---: | ---: | ---: |
| ES | E-mini S&P 500 | 50 | 0.25 | $12.50 |
| MES | Micro E-mini S&P 500 | 5 | 0.25 | $1.25 |
| NQ | E-mini Nasdaq-100 | 20 | 0.25 | $5.00 |
| MNQ | Micro E-mini Nasdaq-100 | 2 | 0.25 | $0.50 |
| YM | E-mini Dow | 5 | 1.00 | $5.00 |
| RTY | E-mini Russell 2000 | 50 | 0.10 | $5.00 |

Energy, metals, rates and agricultural contracts have their own multipliers and ticks; read them from the instrument, broker or user instead of extrapolating from this table.

## Sizing Procedure

1. Read the current quote. Buys size at the valid ask, sells at the valid bid, explicit limits at that limit.
2. `notional_per_contract = price * multiplier`.
3. `contracts = floor(cap / notional_per_contract)`; also bound by margin and any max-contract rule.
4. Check `contracts * notional_per_contract <= cap` with a calculation tool. Show the next contract would breach the cap when that explains the size.
5. If `contracts == 0`, make a no-trade decision and state the cap and per-contract notional.

## Margin

- Brokers hold initial margin per contract, not the full notional. LumiBot backtests deduct margin from cash on entry and add margin plus unrealized P&L back in portfolio value, so cash alone understates equity while a position is open.
- Never treat margin as the risk cap. The user's notional or loss cap governs; margin only bounds feasibility.

## Tick Alignment

`aligned = round(price / tick) * tick` for marketable limits; round buys up and sells down only when the user asks for marketable fills. Report the aligned price you submitted.
