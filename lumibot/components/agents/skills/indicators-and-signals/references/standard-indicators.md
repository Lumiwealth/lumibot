# Standard Technical Indicators

## Built-In Tools

- Use `get_indicator` for a single indicator reading and `get_indicators` to evaluate multiple indicators or symbols in one batch call.
- In strategy code, use `self.indicators` (backed by the same completed-bar history) or compute deterministic vectorized series over `get_historical_prices(...)`.
- Always pass the exact instrument identity (`symbol`, `asset_type`, and `quote_symbol` for crypto/forex) plus the exact `timeframe` and parameters specified by the strategy.

## Common Indicators and Minimum Warm-Up Bars

| Indicator | Typical Parameters | Minimum Completed Bars | Notes |
| --- | --- | ---: | --- |
| SMA | `length=20` or `200` | `length` | Equal-weighted mean of completed closes. |
| EMA | `length=12`, `26`, `50` | `>= 3 * length` | Recursive smoothing; short windows skew early values. |
| RSI | `length=14` | `>= 3 * length` (42+) | Wilder smoothing; report exact reading vs threshold (e.g., `< 30` oversold, `> 70` overbought). |
| MACD | `fast=12, slow=26, signal=9` | `>= slow + signal + 30` (65+) | Distinguish MACD line, signal line, and histogram (`macd - signal`); check both current and previous completed bar for crossovers. |
| ATR | `length=14` | `>= 3 * length` (42+) | True range uses prior close; express stop distance in exact ATR multiples. |
| Bollinger Bands | `length=20, std=2.0` | `length` | Report lower, middle (SMA), upper band, and completed close together. |
| VWAP | Intraday session reset | Regular-session completed bars | Resets at session open; exclude pre-market unless rules explicitly include it. |

## Crossovers and Multi-Bar Predicates

- A crossover ("EMA 12 crossed above EMA 26" or "MACD crossed above signal") requires comparing the **latest completed bar** against the **immediately preceding completed bar** (`prev_fast <= prev_slow and curr_fast > curr_slow`). Checking only the latest bar proves alignment, not a fresh crossover.
- Never pair `MAX(close)` with `MAX(datetime)` in SQL: order by bar timestamp descending and select the exact completed row.

## Reporting Standard

- Cite the tool used, indicator name, parameters, timeframe, exact completed bar timestamp, and returned numeric value(s) verbatim before stating the trade decision.
