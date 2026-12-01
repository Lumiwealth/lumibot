# Custom Indicators and Zero-Lookahead Discipline

## Completed-Bar Boundary Rule

- A bar with start timestamp `bar_start` and duration `D` is completed when `bar_start + D <= current_clock`.
- A bar ending exactly at `current_clock` is completed and usable.
- The currently forming bar (`bar_start <= current_clock < bar_start + D`) is incomplete: never use its high, low, close, or volume in an indicator or crossover predicate.
- Never query a future bar's open (such as `frame.loc[frame.index == next_open_time]`). Submit orders on the completed signal bar boundary and let LumiBot fill at the next available price.

## Building Custom Indicators Safely

- **In agent runs (`duckdb_query`):** load completed history via `market_historical_prices(..., table_name=...)`, filter strictly to completed bars (`bar_end <= clock`), and compute rolling z-scores, Donchian channels, Keltner channels, relative strength ratios, or custom oscillators with SQL window functions (`OVER (ORDER BY datetime ROWS BETWEEN ... PRECEDING AND CURRENT ROW)`). Never use `FOLLOWING` window frames!
- **In Python strategies:**
  - Keep custom indicator functions pure and vectorized over `bars.df` (NumPy/pandas), using only backward-looking rolling windows (`rolling(n)`, `ewm(...)`, `.shift(1)`).
  - Never call `.shift(-1)`, centered rolling windows (`center=True`), or full-series `mean()`/`std()`/`min()`/`max()` over a dataframe that extends past the current simulated bar.
  - Validate that returned series are non-empty and finite (`math.isfinite`) before evaluating trade triggers or latching per-bar state (`self.vars.last_processed_bar`).

## Bar-Cadence Hygiene

- Match `self.sleeptime` to the strategy's signal timeframe (for example `"1D"` for daily indicators, `"4H"` for 4-hour bars, `"15M"` for 15-minute bars).
- Polling `sleeptime="1M"` for a daily or 4-hour indicator wastes thousands of iterations and inflates logs without adding signal information.
- When an hourly or periodic bot checks intraday setups, evaluate completed bars formed since the previous evaluation rather than demanding the trigger occur in the final minute.

## Separating Signal Pricing From Execution Pricing

- Indicator values decide **whether** a setup is active.
- Execution sizing and limit prices come from the **current executable quote** (`market_quote` / `get_quote`), never from the historical indicator bar's close.
