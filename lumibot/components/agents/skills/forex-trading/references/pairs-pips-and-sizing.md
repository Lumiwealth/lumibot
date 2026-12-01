# Forex Pairs, Pips and Sizing

## Quote Conventions

- `BASE/QUOTE = price` means one unit of BASE costs `price` units of QUOTE. Buying EUR/USD is long EUR and short USD.
- Majors: EUR/USD, GBP/USD, USD/JPY, USD/CHF, AUD/USD, USD/CAD, NZD/USD. Spot metals such as XAU/USD follow the same base/quote logic with their own contract units.

## Pip Values

| Pair type | Pip size | Pip value per 100,000 units |
| --- | ---: | --- |
| Most pairs (EUR/USD) | 0.0001 | 10 units of the quote currency |
| JPY-quoted (USD/JPY) | 0.01 | 1,000 JPY |

Convert pip value to the account currency at the current rate: for a USD account trading USD/JPY, `pip_value_usd = 1,000 JPY / USDJPY`.

## Risk-Based Sizing

1. Risk amount = account equity x risk fraction (or the user's fixed dollar risk).
2. Stop distance in pips from the strategy's invalidation level.
3. `units = risk_amount / (stop_pips * pip_value_per_unit_in_account_currency)`.
4. Round down to the broker's unit or lot step.
5. Check leverage: `units * price_in_account_currency / equity <= leverage_cap`.
6. Verify each step with a calculation tool and report the numbers.

## Cross-Currency Accounts

When neither currency in the pair is the account currency (for example EUR/GBP in a USD account), convert P&L and pip value through the current quote-to-account rate and state the rate used.
