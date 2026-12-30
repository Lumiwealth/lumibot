# BACKTESTING_ARCHITECTURE.md - LumiBot Backtesting Architecture

## 🚨🚨🚨 RULE #1: NEVER FABRICATE DATA. MISSING > FAKE. 🚨🚨🚨

**Fabricated / synthesized / "placeholder-filled" price or volume data is STRICTLY FORBIDDEN in every backtesting code path.**

- If real data is unavailable, **return empty / skip the day / fail loud**. Never invent bars, never carry-forward a previous value, never return a constant "default" (e.g. VIX=14.2) to keep the strategy running.
- A strategy that runs on **fake data produces fake PnL**. Fake PnL shown to a customer is a reputational and **legal liability** — treat this as a lawsuit-grade issue, not a convenience.
- "Missing data" is an acceptable outcome. "Fake data" is not.
- Any placeholder rows that exist internally for cache bookkeeping (e.g. to remember "we tried this day and there was nothing") MUST be filtered out before bars are returned to the strategy, AND the caller must be informed via `placeholder_covered` / empty frames / explicit warnings.
- If you see code that synthesizes, interpolates, forward-fills, or defaults missing market data to keep a strategy from crashing — **remove it**. The correct behavior is to surface the absence upward so the strategy can make an honest decision (skip, warn, or abort).
- This applies to **every provider path**: IBKR, ThetaData, Polygon, Yahoo, DataBento, custom. No exceptions.

**Enforcement:** any PR that introduces synthetic/fabricated/default-filled market data without explicit user approval must be rejected in code review. Tests that mask missing data with "reasonable defaults" are anti-tests — replace them with assertions that missing data propagates correctly.

## Overview

### Broker history clock contract

Provider epoch values denote UTC instants. Parse with an explicit unit and UTC
before converting to the strategy timezone; localizing an epoch-derived naive
index to New York shifts the instant. Schwab history now follows its existing
quote-time parser's UTC contract. CCXT history keeps UTC-aware candles and
normalizes aware endpoints to UTC before building exchange requests or slicing.
Its legacy naive endpoints retain their UTC meaning. Neither repair changes
candle-open versus candle-completion semantics.

### Native CCXT perpetual routing

`_CcxtRoutingAdapter` resolves the requested provider contract before fetching
candles. Its contract, funding and mark hooks delegate to `CcxtCacheDB`, the same
owner used by `CcxtBacktestingData`; it does not create a second provider client
implementation or convert perpetuals into spot instruments. The existing Phemex
compatibility helper owns bounded history, scaled price parsing and metadata-named
mark requests. Funding's existing V2 compatibility is shared rather than copied.
The existing ``run_backtest(exchange_id=...)`` keyword survives an environment
override selecting automatic ``public`` routes. The router resolves it as a CCXT
venue for public crypto requests; an explicit provider map still wins and absent
hints retain the existing defaults. No new Asset identity field is introduced.

`PerpetualDataUnavailable` scopes its explanation to the selected source. Binance
USD-M rejection does not imply that native inverse history is unavailable from
all venues. The diagnostic names the existing automatic-public `exchange_id`
selection path and explicit-provider-map precedence without changing either.
Its reason, source, original symbol, alternatives and optional request-tail
payload stay intact; it neither promises venue coverage nor substitutes contracts.

Trade bars retain their existing shared `BarSeries` identity. Mark bars use that
same store with a distinct data kind; public metadata and sparse monthly funding
events reuse `BacktestCacheManager` and `ParquetSeriesCache`. Keys describe only
exchange, full instrument identity, data kind and time. Settlement suffixes and
different exchanges cannot collide; no account, user or strategy enters a key.
Funding query coverage is limited to successful provider answers and actual time.
An empty or failed answer does not establish fabricated zero-rate settlements.
The routed adapter prefetches the run's funding window through that owner, then
filters each requested event interval before returning rows. Both direct and
routed sources expose the same observed funding bounds to the existing engine's
partial-history disclosures; prefetch does not charge a future settlement early.

At an exact funding minute, a historical mark uses that minute's opening value,
not its future closing value. Missing marks stay unavailable rather than being
reported as exact stale or traded prices. Current market metadata has a one-hour
cache lifetime and is not historical contract-specification evidence. The normal
cache warmer can invoke the same cache owner's metadata, trade, mark and funding
operations independently; SDK code creates no scheduler or recurring job.

The adapter audit also checked Alpaca (SDK aware index), Tradier (local wall
times and date-only sessions), IBKR socket (UTC seconds intraday; local daily
session labels), IBKR REST (UTC milliseconds), Bitunix (UTC milliseconds),
ProjectX (UTC response timestamps), and Polymarket (UTC timestamps). Those
formats must not receive a blanket local-time or UTC relabeling. Regression
checks in `tests/test_broker_history_timestamps.py` cover epoch preservation,
offset-equivalent cutoffs, DST boundaries, and Tradier's distinct local contract;
the existing adapter suites retain their own format coverage. These are offline
transport fixtures, not live provider integration proof. Snapshot cadence is
outside this contract and is unchanged.

Backtest quotes retain the stored `last_bid_time` and `last_ask_time` as
`Quote.bid_time` and `Quote.ask_time`. Pandas and Polars data objects pass those
columns through; ThetaData cached, snapshot-only, and daily paths use the same
timestamp normalization. This preserves stale timestamps and their original
timezone semantics rather than replacing them with the simulation clock.
Absent, invalid, or numeric timestamps without an explicit unit remain `None`.
Missing quote sides carry their source times only with their forward-filled
values. A fresh side without a source time remains unknown, including when
that fresh value is later carried across missing rows.
`Quote.quote_time` is not inferred from separate bid/ask events. Parquet-backed
and adapter regressions live in `tests/test_backtest_quote_source_times.py`.

Intraday bar-completion checks consume nanosecond timestamps. `DataPolars`
normalizes its native nanosecond, microsecond, or millisecond index before the
shared state calculation used by history, last-price, and quote reads. A bar
becomes visible when its full interval has elapsed, including across session
gaps; a forming bar's close must not become its current price.
Explicit native cadence metadata (`_native_timestep_quantity` and
`_native_timestep_unit`) takes precedence over inferred spacing and the nominal
timestep, even on sparse samples with no intraday spacing (for example, sparse
native five-minute bars stored under `timestep="minute"` use a five-minute
interval). When native cadence metadata is absent, cadence inference excludes
overnight date boundaries and falls back to the nominal minute or hour interval
when no intraday spacing is available. Regression coverage exercises each
Polars resolution alongside the pandas path in
`tests/test_data_get_bars_day_includes_latest_completed_bar.py`.

Corporate actions are timestamped events. When `Data` or `DataPolars` aligns
history to a shared index, `dividend` and `stock_splits` are matched to the
deduplicated input by exact timestamp, before dataline construction and any
derived-return calculation. An inserted row or an original null event becomes
zero; a recorded action retains its amount or ratio. The existing first-row
policy applies to duplicate timestamps. An off-grid price observation may
supply a mark under existing fill rules, while its action is retained only if
its recorded timestamp appears in the requested index.

A nonzero action between the first and last retained timestamps triggers one
warning per data object if its timestamp has no matching row. The message names
the asset and affected columns so callers can check their timestamps and index.
The check follows deduplication and does not warn about actions outside this
window or zero/null events. It does not move events or change aligned values.

For example, a $1 dividend and a 2:1 split recorded on Monday remain Monday
events when another asset adds Tuesday to the shared calendar. Tuesday carries
zero dividend and zero split, even if its price mark comes from Monday.
`tests/test_data_corporate_action_preservation.py` covers both backends,
datalines, derived returns, public historical bars, and supported daily action reads.

Technical indicator calculations restrict input to strategy-time history before
computing, rather than trimming a result calculated over future bars. See
[indicator temporal safety](indicator-temporal-safety.md) for the regression,
cache contract and the separate adapter bar-completion qualification boundary.

LumiBot is a trading and backtesting framework. This document focuses on the **backtesting architecture**, specifically how data flows from external sources (Yahoo, ThetaData, IBKR Client Portal REST, Polygon) into the backtesting engine.

**CORE PRINCIPLE: Backtesting must mimic live broker behavior.**

**Accuracy (gold standard):** if we can replay a period that was traded live and reproduce the broker’s realized behavior (fills + PnL) within defined tolerances (tick size, fees model).

### Accuracy validation ladder (Tier 3 is the real gold standard)

- **Tier 1 (regression):** vendor parity / stored artifact baselines (e.g., DataBento-era runs) to detect drift.
- **Tier 2 (audit):** manual reviews around known hard edges (session gaps, holidays/early closes, rolls, rounding).
- **Tier 3 (gold):** **live replay baseline** — replay an interval that was traded live and reproduce broker fills + realized PnL within tolerances.

**Speed:** warm-cache runs are queue-free and complete in bounded wall time, with evidence (request counts, cache hit rate, iterations/sec, and wall-time split: data wait vs compute vs artifacts).

**Resilience:** simulation completion must not be masked by post-processing failures (stats/tearsheets/plots). When post-processing fails, the run should still produce as many artifacts as possible and classify the failure (simulation vs postprocess vs upload), so operators can trust the trade stream even when reporting breaks.

If the backtest execution model (data semantics, fill model, order handling, fees, pricing) diverges meaningfully from how real brokers behave, the backtest is not trustworthy.

We optimize for:
1) **Accuracy / realism first** (broker-like behavior; no hidden optimism or lookahead leaks)
2) **Speed second** (make it fast *without changing semantics*)

## Related Docs

- Handoffs: `docs/handoffs/`
- Investigations: `docs/investigations/`
- Performance + parity + startup: `docs/BACKTESTING_PERFORMANCE.md`
- Latest session handoff (IBKR speed + resilience): `docs/handoffs/2026-01-26_IBKR_SPEED_RESILIENCE_MASTER_HANDOFF.md`

## Directory Structure

```
lumibot/
├── backtesting/           # Backtesting data source implementations
│   ├── backtesting_broker.py        # Core BacktestingBroker class
│   ├── yahoo_backtesting.py         # Yahoo Finance adapter
│   ├── thetadata_backtesting_pandas.py  # ThetaData adapter
│   ├── interactive_brokers_rest_backtesting.py # IBKR (Client Portal REST) adapter
│   ├── routed_backtesting.py        # Multi-provider router (Theta + IBKR)
│   ├── polygon_backtesting.py       # Polygon.io adapter
│   └── pandas_backtesting.py        # Base class for pandas-based sources
│
├── data_sources/          # Base data source classes
│   ├── data_source.py               # Abstract DataSource base
│   ├── data_source_backtesting.py   # DataSourceBacktesting base
│   ├── yahoo_data.py                # Yahoo data fetching
│   ├── pandas_data.py               # Pandas data handling
│   └── polars_data.py               # Polars data handling
│
├── tools/                 # Helper modules for data fetching
│   ├── thetadata_helper.py          # ThetaData API & caching (IMPORTANT)
│   ├── ibkr_helper.py               # IBKR API (via downloader) & caching
│   ├── yahoo_helper.py              # Yahoo Finance API
│   ├── polygon_helper.py            # Polygon.io API & caching
│   └── backtest_cache.py            # S3/local cache management
│
├── strategies/            # Strategy execution
│   ├── strategy.py                  # Main Strategy class
│   └── _strategy.py                 # Internal strategy logic
│
└── entities/              # Data structures
    ├── asset.py                     # Asset class
    ├── bars.py                      # OHLCV bars
    ├── data.py                      # Pandas-based Data class (ThetaData, Yahoo, Polygon)
    ├── data_polars.py               # Polars-based DataPolars class (Databento ONLY)
    └── order.py                     # Order handling
```

## Data Flow for Backtesting

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           Strategy.backtest()                            │
│                    (lumibot/strategies/_strategy.py)                     │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    Data Source Selection (line ~1466)                    │
│                                                                          │
│  BACKTESTING_DATA_SOURCE env var OVERRIDES explicit datasource_class    │
│                                                                          │
│  Options: yahoo, thetadata, ibkr, router, polygon, alpaca, ccxt, databento │
│  Set to "none" to use explicit class from code                          │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
           ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
           │    Yahoo     │ │  ThetaData   │ │    IBKR      │ │   Polygon    │
           │  Backtesting │ │  Backtesting │ │  Backtesting │ │  Backtesting │
           └──────────────┘ └──────────────┘ └──────────────┘ └──────────────┘
                    │               │               │               │
                    ▼               ▼               ▼               ▼
           ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
           │ YahooHelper  │ │ thetadata_   │ │  ibkr_helper │ │  polygon_    │
           │              │ │   helper     │ │              │ │   helper     │
           └──────────────┘ └──────────────┘ └──────────────┘ └──────────────┘
                    │               │               │
                    ▼               ▼               ▼
           ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
           │  yfinance    │ │    Data      │ │ Polygon API  │
           │   library    │ │  Downloader  │ │              │
           └──────────────┘ └──────────────┘ └──────────────┘
                                    │
                                    ▼
                           ┌──────────────┐
                           │  S3 Cache    │
                           │  (optional)  │
                           └──────────────┘
```

## Execution Model and Concurrency Boundaries

Single-backtest execution is intentionally **serial**.

- A backtest currently runs **one strategy per `Trader`**. Backtesting multiple strategies in one shared run is rejected rather than silently interleaving them.
- The core execution model is a path-dependent loop:
  1. execute `on_trading_iteration()`
  2. process pending orders / fills
  3. advance the simulated clock
- This ordering is correctness-critical because cash, positions, OCO/bracket/multileg dependencies, option lifecycle tasks, and mark-to-market all depend on the prior state.

Partial execution tracking uses the same pending snapshot for ordinary processing
and between-run discovery: unprocessed, new and partially filled orders belonging
to the strategy, deduplicated by object identity. A custom fill model's requested
execution quantity is capped at the transaction ledger's remaining quantity.
The final chunk produces a filled event, with quantity-based fees charged on that
chunk and the order's average price weighted across all executions. Custom fill
price hooks still opt out of between-run discovery. Native regression coverage:
`tests/backtest/test_partial_order_continuation.py`.

This has an important performance implication:

- **Do not assume that “more threads” inside one backtest will preserve behavior.**
- Generic matrix/vector-style acceleration is not a natural fit for arbitrary LumiBot strategies because strategies are free-form Python with mutable state and broker-like callbacks.

Where parallelism **does** fit today:

- provider/data hydration (parallel chunk downloads, async prefetch, multi-asset bar fanout),
- independent backtest runs (parameter sweeps, window sweeps, strategy comparisons),
- and some bounded batching opportunities inside one run (for example grouped price lookups).

Runtime strategy parameters are also mode-neutral. BotSpot and other runners
pass one JSON object through ``LUMIBOT_STRATEGY_PARAMETERS``; LumiBot merges it
over class and constructor defaults in both backtests and live execution. This
keeps each run internally serial while allowing independent parameter sets to
run in parallel at the process/container layer. ``BACKTESTING_PARAMETERS`` is
only a deprecated compatibility alias for verified older runners and must not
be used by new integrations.

Completed runs also write ``logs/data_provenance.json``. The artifact records
the versioned selection policy plus the adapter, vendor, exchange, symbol,
feed, and resolution actually observed where the datasource can report those
facts. Its schema is allowlisted so credentials, tokens, and signed URLs cannot
enter the artifact.

Practical guidance:

- If you need “10 backtests at once,” prefer **process/container-level concurrency for independent runs**.
- If one backtest is slow, first determine whether the dominant cost is:
  - data hydration,
  - compute inside the serial loop,
  - or artifact generation.

See also:

- `docs/BACKTESTING_PERFORMANCE.md`
- `docs/investigations/2026-03-28_BACKTEST_PARALLELISM_ASSESSMENT.md`

## Key Components

### 1. BacktestingBroker (`backtesting/backtesting_broker.py`)

The core broker for simulating trades during backtests:
- Manages simulated positions, orders, and cash
- Tracks market sessions and trading calendars
- Handles futures margin requirements
- Requires a `DataSourceBacktesting` instance

### 2. Data Source Hierarchy

```
DataSource (ABC)
    └── DataSourceBacktesting (ABC)
            ├── PandasData                        # Uses entities/data.py (Data class)
            │   ├── PolygonDataBacktesting
            │   └── ThetaDataBacktestingPandas
            ├── YahooData
            │   └── YahooDataBacktesting
            └── PolarsData                        # Uses entities/data_polars.py (DataPolars class)
                └── DatabentoBacktestingPolars
```

### Entity Classes: Pandas vs Polars

**IMPORTANT:** The `Data` class (pandas-based) and `DataPolars` class (polars-based) are NOT interchangeable.

| Entity Class | File | Used By | Description |
|--------------|------|---------|-------------|
| `Data` | `entities/data.py` | ThetaData, Yahoo, Polygon, Alpaca, CCXT | Pandas-based OHLCV storage with bid/ask support |
| `DataPolars` | `entities/data_polars.py` | Databento ONLY | Polars-based OHLCV storage (optimized for Databento's format) |

**Why the distinction:**
- Databento provides data in a format optimized for polars
- Most other sources (ThetaData, Yahoo, Polygon) use pandas DataFrames
- The two entity classes have similar interfaces but different internal implementations
- **DO NOT** modify `data_polars.py` when fixing ThetaData issues

**Key Methods Both Provide:**
- `get_last_price(dt)` - Get the last *trade-based* price at datetime (close/open from bars; never bid/ask)
- `get_price_snapshot(dt)` - Get OHLC + bid/ask snapshot (used for mark/MTM and quote-based fills)
- `get_iter_count(dt)` - Get iteration index for datetime

### 3. Yahoo Finance (`yahoo_backtesting.py` → `yahoo_data.py` → `yahoo_helper.py`)

**Flow:**
1. `YahooDataBacktesting` inherits from `YahooData`
2. `YahooData` uses `YahooHelper` to fetch data via `yfinance` library
3. Data is **already split-adjusted** by Yahoo
4. No additional split processing needed

**Key Function:** `YahooHelper.get_historical_prices()`

### 4. ThetaData (`thetadata_backtesting_pandas.py` → `thetadata_helper.py`)

**Flow:**
1. `ThetaDataBacktestingPandas` inherits from `PandasData`
2. Calls `thetadata_helper.get_price_data()` to fetch data
3. Data comes from either:
   - a **local ThetaTerminal** (default / public), or
   - the internal **Data Downloader** service (when `DATADOWNLOADER_BASE_URL` is set).
4. Uses S3 cache for performance (when enabled)

**Key Functions:**
- `get_price_data()` - Main entry point (line 1248)
- `_apply_corporate_actions_to_frame()` - Handles splits (line 1018)

### ThetaData Data Downloader (remote service)

This is an **internal/proprietary** service that can proxy ThetaData requests and provide queuing/concurrency controls.

- Selection rule:
  - If `DATADOWNLOADER_BASE_URL` is set, LumiBot routes ThetaData through the downloader queue and **must not** manage
    any local ThetaTerminal process (single-session constraint).
  - Otherwise, LumiBot auto-manages a local ThetaTerminal.

- Base URL (internal): `http://localhost:8080` (local) or `https://<your-downloader-host>:8080` (remote)
- Avoid hard-coded downloader IPs (they can change on redeploy)
- Local downloader code checkout: `Documents/Development/botspot_data_downloader`

Infrastructure notes (read-only):
- DNS is typically controlled via AWS Route53; when investigating, use AWS CLI **read-only** commands to inspect record sets (do not mutate).

## Pricing Semantics (CRITICAL)

LumiBot intentionally separates *trade-based* pricing from *quote/mark* pricing:

- **`get_last_price()` = last traded price only**
  - Backtests: bar-derived last trade (usually `close`, or `open` before bar completion for intraday).
  - Never uses `bid`, `ask`, or `mid` as a fallback.
  - Options can be stale for long periods (no prints); that is realistic.

- **`get_quote()` / snapshots = bid/ask/mark**
  - Quotes can exist even when there are no trades (especially for options).
  - Quote-derived mark pricing (mid) is the correct input for:
    - mark-to-market portfolio valuation, and
    - quote-based fills in illiquid markets (ThetaData backtests only).

This is essential to ensure ThetaData backtests behave like live brokers: brokers return stale last trades, and only quote endpoints provide NBBO/mark.

For stock market orders in a daily-cadence strategy, already loaded matching
intraday bars supply the execution price at the simulated time. This selection
does not download minute history or change completed daily research bars. If the
current execution bar is missing, the order remains working rather than filling
from an older bar or daily quote. Daily-only sources retain their daily fill
model; limit/stop orders, other asset classes and live brokers retain their
existing selection rules.

### Resting orders between strategy runs (4.6.64)

`StrategyExecutor.safe_sleep` (and `BacktestingBroker._await_market_to_close`) advance the
clock through `BacktestingBroker._advance_checking_resting_orders`. When the jump passes
loaded intraday bars and the strategy has resting orders (limit, stop, stop-limit, trail,
including bracket/OTO/OCO children):

1. `_next_between_run_event` finds, per order, the first bar strictly between "now" and
   the target on which the order can fill. This is array work on the `Data` object the
   engine fills that order from (`find_asset_in_data_store` with the order fill timestep):
   two `searchsorted` calls and one comparison per order. No data is requested.
2. The clock moves to the earliest such bar and `process_pending_orders` runs there. All
   fill rules (gap opens, both-touched bars, quotes, option fill-bar pricing) stay in that
   one function; the vector conditions only decide where to look and may flag a bar the
   full rules decline.
3. The executor drains its queue (`on_filled_order` sees the fill at fill time). Orders
   that appeared during that pass are processed once on the next bar.
4. Repeat until no bar is left, then land on the target as before.

Invariants: the bar at "now" belongs to the run that just finished and the bar at the
target to the next run, so a strategy that runs on every bar sees no extra pass. Trailing
stops are ratcheted over skipped bars. Bars outside the session and calendar padding rows
(`bar_is_observed` false) never fill. Sources without a pandas `Data` store (Alpaca, CCXT,
Yahoo), day-timestep fills, `SMART_LIMIT`, net-limit packages and `Strategy.sleep()` keep
the old run-time-only check. `_check_resting_orders_between_runs = False` on the broker
restores the old behavior for A/B measurements (tests use it; it is not a user setting).

Tests: `tests/test_backtesting_resting_orders_between_runs.py`; operation-count benchmark:
`tests/backtest/test_resting_orders_between_runs_speed.py`.

### SMART_LIMIT Backtest Fills

- SMART_LIMIT fills use **mid ± slippage** when bid/ask is available (mid + slippage for buys, mid - slippage for sells).
- If bid/ask is missing, SMART_LIMIT **downgrades to market** (next-bar open) and logs a warning.
- Inside-spread fills are allowed because they occur regularly in live markets.

## Backtesting Portfolio Valuation (Mark-to-Market)

During backtests, portfolio value is recalculated in strategy code (not fetched from a broker):

- Primary location: `lumibot/strategies/_strategy.py`
  - `_update_portfolio_value()` iterates tracked positions and calls `_get_price_from_source()` per asset.
  - `_get_price_from_source()` prefers a **snapshot** when the data source supports it (faster and richer than `get_last_price()`).

Option legs are valued for one moment (all providers, since 4.6.76):
- After the per-asset prices are read, `_update_portfolio_value()` asks `BacktestingBroker.option_marks_for_valuation()` which held option contracts have **no real quote or trade on the valuation bar**. Those get a model estimate for now (underlying price now, volatility implied by the contract's own last real trade); contracts with a real price on the bar keep it. This stops one leg being valued from this bar and another from hours or a day earlier.
- Daily bars: today's bar is a real mark only once the session has closed (a day's open has no time of day). Before the open today's bar is never read.
- Counted in `data_provenance.json` as `optionValuationMarks` (`real`, `estimated`). Valuation only: no bar, trade or fill is created.
- Cost: one short bar lookup per held contract per valuation bar (cached per day on daily bars); the implied volatility is recomputed only when the contract prints a new trade.
- Tests: `tests/backtest/test_option_legs_marked_at_one_time.py`.

For ThetaData option backtests specifically:
- The MTM path prefers **quote-derived mark** (mid) when bid/ask are available (broker-like option MTM).
- If bid/ask are unavailable, it falls back to **last trade** (trade-only).
- If no current price is available, the backtester may **forward-fill the last known price** for that asset to avoid valuing an illiquid option at 0.
  - This forward-fill behavior can create a “boxy” equity curve (flat stretches then jumps) if the option cannot be priced on many days.
  - To diagnose, run with `BACKTESTING_QUIET_LOGS=false` and look for forward-fill warnings, and confirm option day EOD frames contain actionable bid/ask.

## ThetaData Option MTM “Sawtooth” Failure Mode (FIXED - Dec 2025)

**Symptom:** the backtest equity curve “sawtooths” (sharp down/up flips day-to-day), typically when holding options.

This is almost always **mark-to-market pricing instability**, where the same option position is sometimes priced correctly and sometimes effectively priced at/near 0 (or forced into a bad fallback path). The result looks like the portfolio is repeatedly losing and regaining a large portion of value even though the underlying didn’t move that much.

### Primary root cause (ThetaData day cadence)

For ThetaData daily option pricing, we rely heavily on **EOD NBBO bid/ask** columns (quotes can exist even when there are no prints).

One major failure mode is in the data normalization/repair path:
- `Data.repair_times_and_fill()` (in `lumibot/entities/data.py`) historically treated quote columns like OHLC and could incorrectly clear or mis-fill `bid`/`ask` across session gaps.
- Once `bid`/`ask` are missing for some bars, option MTM becomes intermittently “unpriceable”.

### Secondary root cause: ThetaData option EOD gaps (quotes exist, EOD missing)

ThetaData can return “no data” / placeholder responses for some option **EOD/day history** requests even when the same contract has
actionable **intraday quote history** (NBBO bid/ask).

In daily-cadence strategies, if MTM pricing relies exclusively on the EOD/day history path, the strategy can become unable to
value or exit an option position and may log:

- “Skipping valuation … because no price was available …”

This can produce flat or misleading equity curves and tearsheets, even if the strategy logic is correct.

**Fix direction (implemented):**
- For ThetaData option backtests, daily cadence now falls back to an **intraday snapshot quote mark** (`snapshot_only=True`) when the
  day/EOD quote path has no actionable bid/ask mark.

Investigation write-up:
- `docs/investigations/2026-01-06_THETADATA_OPTION_EOD_GAPS_DAILY_MTM.md`

### Fixes that prevent the sawtooth

These fixes keep MTM stable without changing strategy logic:

1. **Preserve daily option quote columns across session gaps**
   - File: `lumibot/entities/data.py`
   - Behavior: daily quote columns (`bid`, `ask`, etc.) survive the repair/fill process instead of being cleared.
   - Regression test: `tests/test_data_repair_times_and_fill_daily_quotes.py`

2. **Option MTM prefers quote-derived mark and avoids “bad zeros”**
   - File: `lumibot/strategies/_strategy.py`
   - Behavior (ThetaData options): prefer mid from bid/ask when actionable; ignore bid/ask zeros; if still unpriceable, return `None` so the backtester forward-fills rather than flipping to 0; do not fall back to a stale last-trade in a way that creates discontinuities.
   - Regression test: `tests/test_thetadata_option_mtm_prefers_quote_mark.py`

### How to confirm it’s fixed (quick analysis)

From the backtest `*_stats.csv`:
- Slice one row per trading day (typically the `16:00:00` America/New_York row).
- Compute daily returns.
- The sawtooth shows up as **many** days with very large absolute moves (e.g., ≥20%), often alternating sign on adjacent days.

## Validation Backtests (Acceptance Suite)

These are **manual acceptance backtests** run from the Strategy Library (do not edit the demo strategies). They validate the full data → pricing → order simulation pipeline, not just unit tests.

Artifacts are written to:
- `/Users/robertgrzesik/Documents/Development/Strategy Library/logs/`

These same demo scripts are also executed in GitHub CI as normal `pytest` tests (copies live under
`tests/backtest/acceptance_strategies/` and are run by `tests/backtest/test_acceptance_backtests_ci.py`).

CI uses the same env-var model as local/prod backtests (ThetaData via the remote Data Downloader + S3 cache enabled),
but enforces one additional invariant: the dev S3 cache is expected to already be warm for the canonical windows.
So any downloader/queue usage during the CI acceptance suite is treated as a cache regression and fails the test.

### 1) Deep Dip Calls (GOOG; file name says AAPL)

- Demo file: `Strategy Library/Demos/AAPL Deep Dip Calls (Copy 4).py`
- Required window: `2020-01-01 → 2025-12-01`
- Checks:
  - At least **3** option-entry buys across the 2020 / 2022 / early-2025 dip windows.
  - No catastrophic portfolio-value “split cliff” around the GOOG split (mid-July 2022).
  - Trades/indicators/tearsheet artifacts exist.

### 2) Alpha Picks LEAPS (Call Debit Spreads)

- Demo file: `Strategy Library/Demos/Leaps Buy Hold (Alpha Picks).py`
- Required short window: `2025-10-01 → 2025-10-15`
  - Checks: UBER/CLS/MFC each opens a spread with **both legs filled**.
- Optional 1-year window (debugging + confidence): `2025-01-01 → 2025-12-01`
  - Checks: STRL/APP may skip for strategy-logic reasons (DTE constraint / budget cap / no valid long-dated expiration), but should not fail due to missing-data regressions.

### 3) TQQQ SMA200 (ThetaData vs Yahoo)

- Demo file: `Strategy Library/Demos/TQQQ 200-Day MA.py`
- Window: `2013-01-01 → 2025-12-01`
- Checks:
  - ThetaData results should not be obviously inflated vs Yahoo.
  - Goal is “close-ish” parity (ThetaData can be slightly better/worse).

### 4) Backdoor Butterfly 0DTE (Index/Index Options Coverage)

- Demo file: `Strategy Library/Demos/Backdoor Butterfly 0 DTE (Copy).py`
- Window: `2025-01-01 → 2025-12-01`
- Checks:
  - Backtest completes without `[THETA][COVERAGE][TAIL_PLACEHOLDER]` aborts for SPX index data.
  - Artifacts exist.

### 5) MELI Deep Drawdown Calls (Legacy strategy; MTM + tearsheet sanity)

- Demo file: `Strategy Library/Demos/Meli Deep Drawdown Calls.py`
- Window: `2013-01-01 → 2025-12-18` (or through Dec 2025)
- Checks:
  - No option MTM sawtooth pattern during 2024 (see “Sawtooth” section above).
  - Tearsheets render and the strategy’s trade cadence looks plausible for the drawdown logic.

## Daily Bars: Timestamp Alignment (CRITICAL)

ThetaData’s EOD day data is keyed by trading date, but returned timestamps may not be aligned to the actual market session close.

**Failure mode (lookahead bias):**
- If “day” bars are timestamped at `00:00 UTC`, the bar becomes observable in New York time **before** the session, effectively leaking the full day OHLC.

**Fix direction (implemented for ThetaData day bars):**
- Align all ThetaData “day” frames to the **market close timestamp** (`16:00 America/New_York`, converted to UTC).
- Ensure the transform is idempotent and applies consistently on:
  - cache load,
  - cache hit return,
  - fresh EOD fetch results,
  - placeholder rows.

Primary location: `lumibot/tools/thetadata_helper.py` (day-index alignment helpers).

## Intraday Bars: Session-Close Coverage (CRITICAL)

ThetaData index/stock intraday (minute/hour) feeds are often **regular-session (RTH) bounded**.
For example, SPX index minute OHLC typically yields ~391 bars/day and ends at the trading session close (or early close).

**Failure mode (performance + correctness):**
- If the backtest “required end coverage” timestamp is interpreted literally as `23:59` (or `18:59` ET due to UTC-midnight transport),
  the cache can never be considered “complete” for an RTH-bounded feed.
- This can trigger an endless loop of:
  - `[THETA][CACHE][STALE] prefetch_complete but coverage insufficient` and
  - `Submitted to queue ... v3/index/history/ohlc ...`
  even on “warm” runs.

**Fix direction (implemented for ThetaData index intraday):**
- Define “coverage complete” for index intraday by the **last trading session close at or before** the end requirement
  (holiday/weekend/early-close safe), rather than requiring bars through an arbitrary end datetime.

See:
- `docs/investigations/2026-01-13_SPX_INTRADAY_STALE_LOOP_FIX.md`

## Requested Timestep Is Binding (CRITICAL)

A history request for `minute` (or `hour`, `second`) returns intraday bars or nothing. It never returns daily bars.

**Failure mode (fixed 2026-09-24, 4.6.1):**
- A strategy with `sleeptime="1D"` makes `StrategyExecutor` prime the data source with `_timestep="day"` so internal price and quote lookups stay on daily bars.
- `ThetaDataBacktestingPandas._pull_source_symbol_bars` (inherited by `RoutedBacktestingPandas`) also rewrote an explicit `get_historical_prices(asset, 1440, "minute")` into a day request. A routed IBKR SPCX backtest got 52 daily bars back for a minute request.

**Rule now:**
- Only an implicit request (`timestep=None`) follows the day cadence.
- An explicit intraday request is fetched as intraday. If the provider has no intraday bars, the result is empty.
- Internal lookups (`get_last_price`, `get_quote`, `get_price_snapshot`) may still align to day bars in daily runs; those are not history requests.

Tests: `tests/backtest/test_routed_backtesting_ibkr_prefetch.py` (`test_daily_sleeptime_*`) and `tests/test_thetadata_helper.py::test_minute_request_in_day_mode_never_returns_day_bars`.

## ThetaData Coverage Gap: NDX Underlying (CRITICAL)

ThetaData provides **NDX options** history, but does **not** provide the **NDX index underlying** (price/OHLC) history.
In practice, `v3/index/history/*` requests for `NDX` can return placeholder all-zero OHLC rows or `NO_DATA`.

**Failure mode:**
- Strategies that trade NDX options still require an underlying price series for:
  - signals / indicators,
  - moneyness checks,
  - strike selection heuristics,
  - portfolio valuation / cash settlement.
- When NDX underlying history is empty/placeholder-only, the backtest can repeatedly refetch and never progress.

**Platform fix (ThetaDataBacktesting only):**
- LumiBot proxies `Asset("NDX", asset_type=INDEX)` underlying bars/quotes via `QQQ` and scales into NDX “points” units.
- This keeps **NDX options** as the traded root while supplying a fast, usable underlying proxy.
- The proxy is **explicit**: logs include a `[THETA][INDEX_PROXY]` warning (once per run).
- **Invariant:** `Asset("NDX")` defaults to `stock` by design and is **not** treated as an index. Only explicit `asset_type=INDEX` triggers the proxy.

**Limitations / drift:**
- The scaling factor is a stable heuristic (ETF fees/dividend timing can cause slow drift over long horizons).
- If you need higher-fidelity calibration, add a daily factor calibration path derived from NDX options EOD (still Theta-only).

## ThetaData v3 Payload Variants (Downloader Mode)

When routed through the BotSpot Data Downloader, Theta v3 responses are not fully stable across terminal versions:
- **v2-style envelope:** `{"header":{"format":[...]}, "response":[[...], ...]}`
- **row-style:** `{"response":[{"timestamp": "...", ...}, ...]}` (no `header`)
- **nested option history:** `{"response":[{"contract": {...}, "data":[{...}, ...]}]}`

LumiBot normalizes these shapes in `lumibot/tools/thetadata_helper.py` so downstream history parsing:
- builds `DataFrame`s with explicit columns,
- produces a `datetime` index consistently, and
- avoids “NO_DATA”/472 loops caused by mis-parsed quote payloads (especially for NDX options backtests).

**Split Handling (FIXED - Nov 28, 2025)**

✅ **ThetaData split handling is now working correctly.**

The ThetaData Data Downloader returns **UNADJUSTED** prices (NOT split-adjusted like Yahoo).
The `_apply_corporate_actions_to_frame()` function applies split adjustments with idempotency protection.

**Root Cause (Fixed):**
- The function was being called 26+ times per backtest without any idempotency check
- Each call re-applied split adjustments, causing over-correction (81% CAGR vs expected 56%)

**Fix Applied:**
1. Added `_split_adjusted` column marker to track if data has been adjusted
2. Function now skips adjustment if marker is already present
3. Cache version bumped to v7 to invalidate stale data

**Test Results (After Split Fix):**
| Condition | CAGR | Worst Day | Status |
|-----------|------|-----------|--------|
| No adjustment | 7.5% | -64% | WRONG - unadjusted |
| Multiple adjustments (broken) | 81% | -95% | WRONG - over-adjusted |
| With idempotency fix | 55.07% | -18.69% | ✅ CORRECT |
| Yahoo baseline | 56% | -27% | ✅ CORRECT |

**Option Splits (ThetaData)**

ThetaData option history requires special handling around splits:

- Option chains are queried using strikes normalized to strategy inputs.
- Option OHLC and NBBO are normalized in the ThetaData data pipeline so that option series
  remain continuous across splits (matching split-adjusted underlier prices).
- **Backtesting must not apply option split events a second time** (no quantity/cost-basis adjustments
  in the broker layer when using ThetaData-normalized option series).

**Dividend Handling (ThetaData)**

LumiBot treats dividends as **cash events** in backtests.

- ThetaData returns **UNADJUSTED dividend amounts** (pre-split).
- Dividend amounts are **split-adjusted** so the per-share dividend matches the split-adjusted
  price series used in backtests (Yahoo-style share units).
- **ThetaData OHLC is NOT dividend-adjusted**. Dividend-adjusting prices *and* crediting cash dividends
  double-counts return and inflates CAGR.

**Issues Found & Fixed:**

1. **Multiple dividend application** - `_update_cash_with_dividends()` was called 3 times per day
   - Fix: Added `_dividends_applied_tracker` set in `_strategy.py` to track (date, symbol) combinations
   - Dividends now only applied once per day per asset

2. **Dividends not split-adjusted** - Raw ThetaData dividend amounts were used directly
   - Fix: `get_yesterday_dividends()` in `thetadata_backtesting_pandas.py` now fetches splits and divides dividend amounts by cumulative split factor
   - Example: $1.22 dividend from 2015 ÷ 6 (split factor) = $0.20 adjusted

**Test Results (After Dividend Fix):**
| Condition | CAGR | Best Day | Status |
|-----------|------|----------|--------|
| Dividends not adjusted | 51.71% | +24.4% | Inflated by raw dividends |
| With dividend split-adjustment | 47.92% | +18.43% | Baseline for cash-dividend model |
| Yahoo baseline | ~56% | ~30% | (Varies by window/settings) |

**REMAINING ISSUE: ThetaData Phantom Dividends**

ThetaData returns dividends on dates where Yahoo shows NONE:
- 2014-09-18: $0.41 (Yahoo: no dividend)
- 2015-07-02: $1.22 (Yahoo: no dividend)

Even after split adjustment, these phantom dividends affect results. Consider disabling ThetaData dividends entirely or cross-validating with Yahoo.

**Zero-Price Data Filtering (FIXED - Nov 28, 2025)**

ThetaData sometimes returns rows with all-zero OHLC values (e.g., Saturday 2019-06-08 for MELI). This caused `ZeroDivisionError` when strategies tried to calculate position sizes.

**Fix Applied:**
1. Zero-price filtering when loading from cache (`thetadata_helper.py` lines ~2501-2513)
2. Zero-price filtering when receiving new data (`thetadata_helper.py` lines ~2817-2829)
3. Cache is self-healing - bad data automatically filtered on load

**Filtering Logic:**
```python
# Filter rows where ALL OHLC values are zero
all_zero = (df["open"] == 0) & (df["high"] == 0) & (df["low"] == 0) & (df["close"] == 0)
df = df[~all_zero]
```

**Note:** Weekend filtering was intentionally NOT added because markets may trade on weekends in the future (crypto, futures). The issue is zero prices, not weekend dates.

### 5. Polygon (`polygon_backtesting.py` → `polygon_helper.py`)

**Flow:**
1. `PolygonDataBacktesting` inherits from `PandasData`
2. Calls `polygon_helper.get_price_data_from_polygon()` to fetch data
3. Uses local cache in `LUMIBOT_CACHE_FOLDER/polygon`
4. Handles split adjustments via `validate_cache()`

**Key Function:** `get_price_data_from_polygon()` (line 80)

### 6. Alpaca (`alpaca_backtesting.py`, bring your own key)

**Flow:**
1. `AlpacaBacktesting` inherits from `DataSourceBacktesting` and downloads one bar series per
   asset for the whole backtest window (stock, crypto and option clients), cached as CSV in
   `LUMIBOT_CACHE_FOLDER/alpaca`.
2. Stock and crypto minute/day bars are reindexed to the trading calendar and filled
   (legacy behavior, see the RULE #1 note below). Option bars are NOT: they are trade prints
   and stay sparse. Option cache keys end in `_TRADES` so older filled files are never reused.
3. `get_chains()` lists contracts from the Trading API (`status=inactive` plus `active`,
   paginated), for expirations from the simulated date through 90 days (or the
   `OptionsHelper` hint). Contracts are cached per (underlying, expiration month) in memory
   and as JSON in `LUMIBOT_CACHE_FOLDER/alpaca/option_chains/by_expiration_month`; each day's
   chain is filtered from those months. A month whose expirations have all passed is shared
   through the remote cache (key: provider, underlying, month; never a user or key).
   The listing is not point-in-time. Alpaca's contracts API has no listing or first-trade date,
   so a strike or expiration listed after the simulated date can appear in that day's chain.
   Chain membership is therefore not proof that a contract existed on that date. A
   point-in-time chain needs an authoritative availability date or a historical chain source;
   until one exists, item 4 limits the effect: a fill is priced from real trades at or before
   the fill bar, and a contract with no trade yet is estimated from the nearest traded strike
   and labeled `estimated`.
4. Option fill prices belong to the fill bar (`_option_fill_price_at_bar`): a real trade that
   printed in the current minute/day when there is one, otherwise a Black-Scholes estimate
   from the contract's most recent real trade (or the nearest strike's when it never traded),
   used as computed and marked `price_source=estimated`. When minute trade bars of at least
   five other contracts of the expiration are already in memory, the estimate uses a
   volatility smile fitted across them instead
   (`docs/investigations/2026-11-14_OPTION_ESTIMATE_CHAIN_SMILE.md`). A later print is never used as an
   earlier bar's price. Alpaca has no historical option quotes, so the quote source never
   applies here. See `docs/BROKER_ORDER_SEMANTICS.md`.
5. Environment mode (no `config`, which is how `BACKTESTING_DATA_SOURCE=alpaca` builds it in
   BotSpot): credentials from `ALPACA_*` variables, minute bars by default (daily-cadence
   strategies are still primed to day bars), and the run goes through `backtesting_end`. An
   explicit config keeps the legacy daily default and the stop three sessions early.
6. History versus execution (2026-09-23). Alpaca labels bars with their start time and daily
   bars at midnight. `_newest_bar_position()` decides the newest bar `get_historical_prices()`
   returns: with `remove_incomplete_current_bar` only bars whose label plus length is at or
   before the simulated time (daily: earlier dates), which is the `Data` contract IBKR,
   ThetaData and Polygon follow. It defaults to True in both environment and explicit-config
   mode (since 4.5.92; before that an explicit config defaulted to False). False is an opt-in:
   the forming bar is included with its final OHLCV, a lookahead of up to one bar. The 2025
   apitests that pin that lookback pass False explicitly. `get_last_price()` and the broker's Alpaca fill branch read the bar that
   starts now with `remove_incomplete_current_bar=False` and use its open, like the Pandas
   branch with `timeshift=-1`. When nothing has finished yet, history returns `None`.
7. History before `backtesting_start` (2026-09-23). `history_before_start` (True in environment
   mode, False with an explicit config) lets a history request that needs more finished bars
   than the loaded series holds fetch the real bars before it: `_reach_back_for_history()` sizes
   one segment from the market calendar (`_history_start_needed()`: sessions for `length` bars
   plus a quarter plus two, capped at 260 intraday and 2520 daily), `_history_segment()` fetches
   it once, caches it as `<key>_HISTORY.csv` (empty ones too) and never fills it; 1-minute stock
   bars keep the window's regular-session minutes. A reach already covered, or tried that day for
   the same request, never asks Alpaca again. `get_last_price()` and the broker fill lookup pass
   `_extend_history=False`. This mirrors how IBKR and ThetaData fetch history for the request.

**Limits:** option history from about February 2024; the contract listing has no as-of date
(small lookahead in listed strikes); no historical option bid/ask or vendor greeks; free-tier
rate limit about 200 requests per minute. Evidence and details:
`docs/investigations/2026-09-23_alpaca-options-backtesting-and-ibkr-4592-window-regression.md`.

RULE #1 note: the stock/crypto calendar fill in `_reindex_and_fill` predates this rule and is
covered by legacy tests. It is a known follow-up, not something to copy into new paths.

## Progress Logging and Download Status Tracking

### Progress CSV Output

During backtests, LumiBot writes real-time progress to `logs/progress.csv` for frontend display.

**CSV Columns:**
| Column | Description |
|--------|-------------|
| `timestamp` | Wall-clock time of update |
| `percent` | Backtest completion percentage (0-100) |
| `elapsed` | Time elapsed since start |
| `eta` | Estimated time remaining |
| `portfolio_value` | Current portfolio value |
| `simulation_date` | Current datetime in the simulation (YYYY-MM-DD HH:MM:SS) |
| `cash` | Current cash balance |
| `total_return_pct` | Running total return percentage |
| `positions_json` | JSON array of minimal position dicts |
| `orders_json` | JSON array of minimal order dicts |
| `download_status` | JSON object tracking data download progress |

### Minimal Serialization Methods

Entity classes provide `to_minimal_dict()` methods for lightweight progress logging:

**Asset.to_minimal_dict()**
```python
# Stock:
{"symbol": "AAPL", "type": "stock"}

# Option:
{"symbol": "AAPL", "type": "option", "strike": 150.0, "exp": "2024-12-20", "right": "CALL", "mult": 100}

# Future:
{"symbol": "ES", "type": "future", "exp": "2024-12-20", "mult": 50}
```

**Position.to_minimal_dict()**
```python
{"asset": {...}, "qty": 100, "val": 15000.00, "pnl": 500.00}
```

**Order.to_minimal_dict()**
```python
{"asset": {...}, "side": "buy", "qty": 100, "type": "market", "status": "filled"}
# Limit orders add: "limit": 150.0
# Stop orders add: "stop": 140.0
```

### Download Status Tracking (ThetaData)

ThetaData downloads can occur at any point during a backtest when data is needed. The download status tracking system provides visibility into these downloads.

**Location:** `lumibot/tools/thetadata_helper.py`

**Functions:**
- `get_download_status()` - Get current download state
- `set_download_status(asset, quote_asset, data_type, timespan, current, total)` - Update status
- `finalize_download_status()` / `clear_download_status()` - Mark inactive (finalize keeps the last `current/total` visible for UI polling)

**Download Status Format:**
```python
{
    "active": True,           # Whether download is in progress
    "asset": {...},           # Minimal asset dict being downloaded
    "quote": "USD",           # Quote asset symbol
    "data_type": "ohlc",      # Data type (ohlc, trades, quotes)
    "timespan": "minute",     # Timespan (minute, day, etc.)
    "progress": 50,           # Progress percentage (0-100)
    "current": 5,             # Completed request "pieces" for THIS asset operation
    "total": 10               # Total request "pieces" for THIS asset operation
}
```

**Semantics (important):**
- `current/total` are **not** “percent of the whole backtest downloaded”.
- They represent progress for the **single asset currently being hydrated** (e.g., one stock, or one option contract identified by symbol + strike + expiration + right).
- A “piece” is whatever deterministic request plan the data source uses for that asset (e.g., per-trading-day requests for intraday history, or per-date-window requests for EOD history).

**Extending to Other Data Sources:**

To add download status tracking to other data sources (Yahoo, Polygon, etc.):

1. Import the tracking functions:
   ```python
   from lumibot.tools.thetadata_helper import (
       get_download_status, set_download_status, clear_download_status
   )
   ```

## Backtest Performance Notes (Prod)

Minute-cadence option strategies can execute **~100k+ iterations** per backtest window. In production
(`Bot Manager` + CloudWatch/stdout logging), log volume is often the dominant performance bottleneck.

### Per-iteration heartbeat logs

The StrategyExecutor “heartbeat” logs (start/end of each iteration) are extremely noisy for backtests and are now
opt-in:

- `BACKTESTING_LOG_ITERATION_HEARTBEAT=true` enables per-iteration start/end logs
- Default during backtesting: disabled

2. Call `set_download_status()` during fetch operations with current progress

3. Call `clear_download_status()` when fetch completes (success or failure)

4. The status will automatically be included in the progress CSV

**Note:** The download status functions are thread-safe (use a lock internally), so they can be called from parallel download threads.

## Caching System

### S3 Cache (`tools/backtest_cache.py`)

Used primarily by ThetaData:
- Bucket: Configured via `LUMIBOT_CACHE_S3_BUCKET`
- Version: `LUMIBOT_CACHE_S3_VERSION` (bump to invalidate)
- Mode: `LUMIBOT_CACHE_MODE` (read, write, readwrite)

**Important:** If cache has corrupted data (e.g., from before a bug fix), bump the version number.

### Local Cache

Each data source has its own local cache:
- ThetaData: Parquet files in `~/Library/Caches/lumibot/`
- Polygon: Feather files in `LUMIBOT_CACHE_FOLDER/polygon/`
- IBKR: Parquet files in `LUMIBOT_CACHE_FOLDER/ibkr/`

## Environment Variables

### Data Source Selection
```bash
BACKTESTING_DATA_SOURCE=thetadata  # Options: yahoo, thetadata, ibkr, router, polygon, etc.
                                    # Set to "none" to use code-specified class
```

### IBKR Backtesting (Client Portal REST)

IBKR backtesting uses the shared Data Downloader and is cached locally (and optionally mirrored to S3) just like ThetaData.

Minute-session gap detection normalizes the cache index to nanoseconds before
comparing integer timestamps with session boundaries. `DatetimeIndex.asi8`
retains the index's resolution, including microseconds after a Parquet round
trip; it cannot be compared directly with `Timestamp.value` without this
normalization. The public history regression covers persisted caches at all
four supported resolutions and verifies that the missing session is fetched.
Calendar open/close arrays are normalized at their boundary for the same reason;
otherwise closed-interval checks can skip valid market hours on pandas 3.

- Single-provider: `BACKTESTING_DATA_SOURCE=ibkr`
- Multi-provider routing (Theta for stock/option/index; IBKR for futures/crypto):
  ```bash
  export BACKTESTING_DATA_SOURCE='{"default":"thetadata","stock":"thetadata","option":"thetadata","index":"thetadata","future":"ibkr","cont_future":"ibkr","crypto":"ibkr","crypto_future":"ibkr"}'
  ```
  - You can also route crypto to documented CCXT backtesting paths by using either:
    - `{"crypto":"ccxt"}` (auto-select exchange from existing env/credentials; defaults to Coinbase when no exchange credential/config is available), or
    - a supported CCXT backtesting exchange id directly, e.g. `{"crypto":"coinbase"}`.

For `Asset.AssetType.CRYPTO_FUTURE` on a spot-proxy route, routed backtesting fetches spot crypto history as the price source while storing bars against the original futures asset. Quote assets are preserved exactly. USDT contracts such as `BTCUSDT`, `ETHUSDT`, and `SOLUSDT` use `BTC/USDT`, `ETH/USDT`, and `SOL/USDT`; if the exact pair has no provider data, LumiBot treats that as missing data instead of silently falling back to USD. Native perpetual routes described above retain the actual contract's data and terms.

Spot-proxy routes have no contract terms or funding history. Since perpetual accounting (4.6.31) every order on them is rejected with "Derivative contract terms are unavailable", so such a backtest completes with zero trades. That default is intentionally unchanged.

**Real perpetual route (opt-in): `{"crypto_future":"bitunix"}`.** `_BitunixPerpetualRoutingAdapter` (`uses_spot_proxy = False`) reads Bitunix public futures market data through `lumibot/tools/bitunix_market_data.py`: perpetual candles (`/kline`, shared bar cache provider `bitunix`), contract terms (`/trading_pairs`, quantities in base coin) and settled funding with its settlement mark price (`/get_funding_rate_history`). The router exposes `get_contract_spec` and `get_funding_events` only for adapters that define them, so `PerpetualAccount` charges real funding. Invariants: no spot substitution, empty or blocked answers raise `PerpetualDataUnavailable` (a `RoutingProviderError` whose message ends with a `PERPETUAL_DATA_UNAVAILABLE {json}` line: `reason`, `source`, `asset_class`, `symbol`, `alternatives`) before trading, transient empty kline pages are retried and stepped past rather than ending the series (seen mid-2026 on 1-minute history), coin-margined (inverse) symbols raise before trading because Bitunix does not publish face value or margin coin, and a USD budget is never converted into USDT collateral (the order error says to set a USDT quote asset). Tests: `tests/test_routed_bitunix_perpetuals.py` (recorded responses in `tests/fixtures/bitunix_public_perpetual_market.json`). Reachability from US cloud (2026-11-13): Bitunix, OKX, Kraken Futures, Bitget, KuCoin Futures, Deribit, Hyperliquid and Binance bulk files answer; Binance futures REST returns 451 and Bybit returns 403.

Binance perpetual archive-tail failures additionally include `observed_request_tail`
on `PerpetualDataUnavailable` and in its existing machine-readable error line.
It records the exact simulation boundaries/timezone, fetch start including lookback,
first/last returned candle opens, bar width and final candle end-exclusive. Its
`scope="returned_request"` is deliberate: these observations neither establish
global archive availability nor prove an interior gap-free interval. Other
failure reasons omit the object. Callers can diagnose UTC/local-calendar boundary
differences without changing dates or switching a provider. The producer does not
choose a replacement window. Native coverage is in
`test_unpublished_tail_reports_request_bound_bar_facts` (minute/hour) and
`test_unpublished_tail_preserves_the_requested_timezone_and_dates`.

#### Crypto daily bars (important semantics)

CCXT OHLCV timestamps mark candle opens. Default research history and last-price
queries expose only candles whose full minute/hour/day interval has closed at
the simulated time (after any explicit timeshift). The broker execution path
uses an explicit one-interval offset to retrieve the current execution candle;
its existing timestamp checks still reject future bars and sparse-gap fills.
Do not share that execution offset with AI research: a current candle's eventual
high, low, close and volume are not known at its opening time. Coverage lives in
`tests/test_backtesting_ccxt_execution_semantics.py` and includes actual adapter
history plus broker execution against the same synthetic cached candles.

IBKR's `bar=1d` history for crypto is not a clean midnight-to-midnight 24/7 day series, and its timestamps can lag the
simulation clock used by daily-cadence strategies. To keep daily backtests stable (no “stale end of data” refresh loops),
LumiBot derives **crypto daily bars** from intraday history and aligns them to midnight day buckets in `LUMIBOT_DEFAULT_PYTZ`
(default: `America/New_York`).

**Note:** IBKR crypto history is often effectively **24/5** (weekends can be missing). For daily backtests, LumiBot
forward-fills short gaps (≤ 3 days) from the prior close so the daily clock can advance without “missing BTC day” churn.

### Backtest output artifacts (HTML/CSV)
```bash
SHOW_PLOT=True        # trades.html + trades.csv
SHOW_INDICATORS=True  # indicators.html + indicators.csv
SHOW_TEARSHEET=True   # tearsheet.html + tearsheet.csv + tearsheet_metrics.json
BACKTESTING_QUIET_LOGS=false  # useful when debugging (otherwise logs may be empty)
```

### ThetaData Configuration
```bash
THETADATA_USERNAME=xxx
THETADATA_PASSWORD=xxx
DATADOWNLOADER_BASE_URL=http://localhost:8080  # Data Downloader URL (set to your environment)
DATADOWNLOADER_API_KEY=xxx
DATADOWNLOADER_API_KEY_HEADER=X-Downloader-Key  # default header name used by downloader
DATADOWNLOADER_SKIP_LOCAL_START=true  # Don't start local ThetaTerminal
```

### S3 Cache Configuration
```bash
LUMIBOT_CACHE_BACKEND=s3
LUMIBOT_CACHE_S3_BUCKET=lumibot-cache-dev
LUMIBOT_CACHE_S3_VERSION=v5  # Bump to invalidate cache
LUMIBOT_CACHE_MODE=readwrite
```

## Important Rules

### ThetaData Rules (from AGENTS.md)

1. **NEVER run ThetaTerminal locally** - Only use the Data Downloader
2. **Use the downloader endpoint from your environment** - Set `DATADOWNLOADER_BASE_URL`
3. **Respect queue/backoff** - Handle `{"error":"queue_full"}` responses
4. **Long commands need safe-timeout** - Use `safe-timeout` wrapper

### Split Adjustment Rules

- **Yahoo**: Already split-adjusted, no action needed ✅
- **ThetaData Data Downloader**: Returns UNADJUSTED data - adjustment code applies splits ✅
  - Fixed Nov 28, 2025: Added idempotency check to prevent multiple adjustments
  - Results now match Yahoo within ~1-2%
- **Polygon**: Handles splits in `validate_cache()`

## Troubleshooting

### Backtest Results Don't Match Between Data Sources

1. Check `BACKTESTING_DATA_SOURCE` env var - it overrides code
2. Verify cache version is consistent across .env files
3. Look for impossible daily returns (e.g., -50%, +100%) indicating split issues
4. Compare raw price data for specific dates (especially around split dates)

### TQQQ Split Dates for Testing

| Date       | Ratio | Type          |
|------------|-------|---------------|
| 2017-01-12 | 2:1   | Forward split |
| 2018-05-24 | 3:1   | Forward split |
| 2021-01-21 | 2:1   | Forward split |
| 2022-01-13 | 1:2   | REVERSE split |
| 2025-11-20 | 2:1   | Forward split |

### Cache Issues

If seeing wrong prices:
1. Bump `LUMIBOT_CACHE_S3_VERSION`
2. Clear local cache: `rm -rf ~/Library/Caches/lumibot/`
3. Re-run backtest to fetch fresh data

## File Locations Summary

| Component | Location |
|-----------|----------|
| LumiBot library | `/Users/robertgrzesik/Documents/Development/lumivest_bot_server/strategies/lumibot/` |
| Strategy Library | `/Users/robertgrzesik/Documents/Development/Strategy Library/` |
| Demo strategies | `/Users/robertgrzesik/Documents/Development/Strategy Library/Demos/` |
| Log output | `/Users/robertgrzesik/Documents/Development/Strategy Library/logs/` |
| Local cache | `~/Library/Caches/lumibot/` |

## See Also

- `AGENTS.md` - Critical rules for ThetaData usage
- `CLAUDE.md` - AI assistant instructions
- `CHANGELOG.md` - Version history

## Tooling Notes (merge/debug workflows)

### GitHub CLI (`gh`)
Useful for reviewing PR conflicts/checks without opening the browser:
```bash
gh pr view 914
gh pr diff 914
gh pr checks 914
```
Avoid `gh pr checkout` because it invokes `git checkout` under the hood (banned in this workspace).

### AWS CLI (read-only)
For diagnosing downloader DNS issues (do not modify records):
```bash
aws route53 list-hosted-zones
aws route53 list-resource-record-sets --hosted-zone-id <ZONEID>
```

## Documentation Layout

- `docs/` = human/AI-authored markdown (architecture, investigations, handoffs, ops notes)
- `docsrc/` = Sphinx source for the public documentation site
- `generated-docs/` = local build output from `docsrc/` (gitignored)
- GitHub Pages should be built + deployed by GitHub Actions on pushes to `dev`

### Shared Alpaca historical bars

Live Alpaca reads and AlpacaBacktesting use `tools/alpaca_history.py` before any
simulation reindexing. Raw UTC OHLCV observations are stored as Parquet through
`ParquetSeriesCache` and the existing `BacktestCacheManager`, under
`alpaca/bars/<request-identity>/<symbol-identity>/<YYYY-MM>.parquet`. The manager
continues to own the S3 bucket, environment prefix, cache version, and credentials.
Backtest CSV files remain derived local simulation data; charts never read those
filled rows.

Only complete calendar-month provider requests older than one day are persisted.
A second overlapping request downloads only missing partitions. Sparse provider
bars remain sparse. Explicit limits/sort orders and unauthenticated clients use the
provider directly. Feed, adjustment, currency, cadence, asset class and as-of symbol
mapping are part of identity; who asked is not: every Alpaca connection shares one
cache. Bars cached per connection before that are still read (and then written
shared). No credentials are stored in paths or metadata. Historical partitions expire after
24 hours so corporate-action changes and provider corrections can be refreshed;
current months always read the provider. Explicit backtest refresh bypasses reuse.

Partition metadata records the original provider-fetch time and complete request
coverage. Invalid cache data triggers a real provider read. Invalid provider
OHLCV raises an error rather than fabricating prices. Local publication is atomic.
Each concurrent writer publishes a complete month, never a partial window.
`historyCache` dataframe attributes expose lookup, provider, and write timing
separately from cache hits and original fetch time.

### Polygon mixed-interval history

Polygon stores native datasets by asset, quote currency and bar interval. Daily
research and minute prices can therefore coexist without either replacing the
other. A daily request reuses its native dataset rather than expanding the
request into minute history. Compatible callers without an interval use the
finest loaded dataset. Daily-only history requests do not download minute bars.
Memory limits count an aliased dataset once and evict all of its keys together.

### Terminal simulation clock

`BacktestingBroker._update_datetime` caps normal clock advances at the configured
backtest end. At that terminal bound it retains the clock instead of applying
the ordinary non-advancing timestamp fallback. The executor does not begin a
new iteration there or advance to a later market close. Final lifecycle and
held-position valuation still run against the bounded terminal time. This
preserves actual data-integrity errors inside the requested window; it does not
extend stale-price tolerance or manufacture later quotes.
