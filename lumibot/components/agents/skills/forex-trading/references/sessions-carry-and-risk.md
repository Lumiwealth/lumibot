# Forex Sessions, Carry and Risk

## Sessions (US Eastern, approximate)

| Session | Hours |
| --- | --- |
| Sydney | 17:00 to 02:00 |
| Tokyo | 19:00 to 04:00 |
| London | 03:00 to 12:00 |
| New York | 08:00 to 17:00 |

- The London and New York overlap (08:00 to 12:00) is usually the most liquid window for USD and EUR pairs.
- The market closes from Friday 17:00 to Sunday 17:00 Eastern. Prices can gap at the Sunday open; a stop does not guarantee its price across a gap.
- Spreads widen at the 17:00 Eastern daily rollover and around scheduled releases (rate decisions, payrolls, inflation).

## Rollover and Carry

- Positions held through the daily rollover earn or pay swap based on the interest-rate differential between the two currencies. Include swap in multi-day cost estimates when the broker reports it.

## Event Risk

- Check for scheduled macro releases relevant to either currency before entering near the event. A user rule to avoid events is a hard constraint.

## Backtests

- Signals use completed bars only. The forming bar is not complete.
- Backtest fills occur at the next available price after submission. Weekend timestamps produce no bars; do not treat their absence as missing data.
- Use the pair's exact identity in strategy code: `Asset(base, asset_type="forex")` with the quote currency as the order and data quote.
