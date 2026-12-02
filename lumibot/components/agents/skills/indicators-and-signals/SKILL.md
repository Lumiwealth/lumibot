---
name: indicators-and-signals
description: Use before computing technical indicators (RSI, MACD, SMA, EMA, ATR, Bollinger Bands, VWAP, Stochastic, ADX) or designing custom Python/DuckDB trading signals so every value is tool-verified and free of lookahead.
---

# Indicators and Signals

Load this skill before computing technical indicators, evaluating indicator rules, or building custom signal logic in Python or SQL. It routes to deep references; load only the one you need.

## Hard Rules

- **Tools, never mental math:** compute standard indicators with `get_indicator` or `get_indicators` (or `self.indicators.*` in strategy code) and custom calculations with `duckdb_query` or deterministic Python. Never eyeball or hand-calculate an SMA, EMA, RSI, MACD, or ATR from raw bar rows.
- **Completed bars only:** every indicator and signal must use bars whose interval end is at or before the runtime clock (`bar_end <= clock`). Never read the forming bar's high, low, or close, and never query the next candle's open.
- **Exact identity and timeframe:** pass the exact `symbol`, `asset_type` (and `quote_symbol` / `exchange` when applicable), and timeframe that the strategy rules specify. A daily RSI is not interchangeable with a 5-minute RSI.
- **Warm-up sufficiency:** recursive indicators (EMA, RSI, MACD, ATR) need enough prior completed bars to stabilize. If history is too short to form a valid reading, report insufficient history and do not fabricate a signal.
- **Batch universes:** use `get_indicators` across multiple symbols or indicators in one call instead of looping one call per symbol.
- **Separate signal from execution:** evaluate the indicator rule on completed bars first, then size and price the order from the current executable quote.
- **Match cadence to signal:** in strategy code, set `sleeptime` to the signal bar cadence (for example `"1D"` for daily, `"4H"` for 4-hour) instead of polling every minute.

## Workflow

1. Confirm exact instrument identity, timeframe, indicator parameters, and required warm-up length.
2. Call `get_indicator` / `get_indicators` (or load completed bars with `market_historical_prices` and compute custom metrics in `duckdb_query`).
3. Quote the exact returned value, parameter set, and completed bar timestamp; write down whether the rule predicate is true or false.
4. If the signal triggers, hand off to the matching asset-class skill for current-quote sizing and order execution.

## References

| Load | When |
| --- | --- |
| `references/standard-indicators.md` | RSI, MACD, SMA, EMA, ATR, Bollinger Bands, VWAP parameters, warm-up lengths, and batch calls. |
| `references/custom-indicators-and-no-lookahead.md` | Custom Python/DuckDB indicators, completed-bar boundaries, cadence alignment, and avoiding lookahead. |
