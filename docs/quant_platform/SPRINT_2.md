# Market data infrastructure and strategy knowledge base
Read-only Alpaca Basic data, local observation storage and educational strategy metadata.

Last Updated: 2026-12-19
Status: Implemented; paper account and free-feed read checks passed
Audience: Platform developers and researchers

## Overview

Sprint 2 extends the validated foundation without changing LumiBot core, its
README, its release version or its agent runtime. Primary provider: Alpaca.
IBKR remains future work. Databento remains optional and no Databento key is
required. Order submission and the default-deny risk boundary remain disabled.
North Star remains reproducible offline validation with no unintended orders
or paid requests. Strategy entries are education/research metadata, not code.

## Adapter ownership and Basic plan

LumiBot already has Alpaca lifecycle, quote, historical-data and chain methods.
Its chain view primarily organizes expirations and strikes for framework use.
`quant_lab.data.providers.alpaca.AlpacaProvider` reuses the installed Alpaca SDK
request models and pagination while preserving richer research records. No
strategy lifecycle or execution functionality is duplicated.

[Alpaca's plan documentation](https://docs.alpaca.markets/us/docs/about-market-data-api)
identifies IEX as Basic equity coverage and indicative options as its free
options feed. The adapter always explicitly selects these feeds, with no paid
fallback. IEX last trades are single-exchange observations, not consolidated
quotes. The [chain endpoint](https://docs.alpaca.markets/us/reference/optionchain)
describes indicative quotes as modified and trades as delayed. These are not
real-time exchange NBBO quotes and cannot qualify realistic executable fills.

The adapter supports paper account equity, cash, buying power, options buying
power, blocking flags and options approval/trading levels; existing positions;
IEX underlying stock/ETF last trade; raw historical equity OHLCV; paginated
option-contract discovery; and current indicative chains with quote prices,
sizes, source timestamps, provided Greeks/IV and dated open interest metadata.
Account identifiers and credentials are not included in normalized snapshots.
Use `EquityInstrument.instrument_type='unknown'` unless stock/ETF identity has
been established from metadata; prices do not imply instrument subtype.

The [contracts endpoint](https://docs.alpaca.markets/us/reference/get-options-contracts)
defaults to a near-weekend expiry cutoff. The adapter passes an explicit expiry
range and follows all contract pages, rejecting repeated tokens or a 100-page
safety-limit breach rather than returning a silently truncated universe. The
SDK follows chain and bar pages automatically. Contracts without snapshots
remain present with missing-quote flags; snapshots without discovered contract
metadata are flagged as an incomplete join and not silently reinterpreted.

One shared read policy paces every HTTP page, uses 5-second connect/30-second
read timeouts, permits GET only, retries transient connection/read failures and
429/500/502/503/504 at most three attempts, honors Retry-After, and stops rather
than retrying earlier than a cooldown over 60 seconds. Authentication and
validation errors are not retried. The 0.35-second minimum request interval is
per adapter/process, not a distributed account-wide rate limiter. SDK retries
are disabled to prevent multiplied retries. This uses the pinned SDK's private
session attachment and is covered by a real-SDK/mocked-HTTP compatibility test;
requalify this boundary before upgrading alpaca-py beyond 0.45.x.

## Normalized records and limitations

`data/models.py` provides frozen, finite-number-validated Pydantic records for
equity identity, option contracts/metadata, underlying prices, candles, quotes,
chains, quality flags, accounts and positions. Provenance carries source, feed,
asset class, event time when available, receipt time and explicit nature labels
(indicative, delayed, exchange, historical, synthetic, metadata or account).
The asset taxonomy reserves futures, futures options, forex and crypto without
claiming this sprint implements those provider integrations.

Unknown fields remain null. The snapshot API does not provide daily option
volume, so this adapter does not invent it or substitute latest trade size.
Missing Greeks and IV remain null. Provider analytics have no independent
timestamp in the response and therefore `analytics_time` remains null with a
quality flag. Open interest carries its own provider date and is not assumed
current. No Greeks, IV or complete historical chains are calculated here.

Historical candles carry vendor event times **and current receipt times**.
Downloading today's history does not establish that corrected values were
known on the event date. The inherited `historical(DataRequest)` rejects a past
as-of that precedes receipt; use recorded observations for point-in-time
research. Direct `candles()` is available for explicit retrospective downloads.
Bars use raw adjustments and half-open `[start, end)` filtering. Declare
corporate-action policy in future backtests; raw series are not adjusted returns.

## Scanner and export

`ScanFilters` supports underlying, exact expiry, inclusive DTE and strike ranges,
call/put, ITM/ATM/OTM, signed delta, IV, minimum OI/volume, absolute or relative
bid-ask spread and maximum quote age. DTE is calendar days in America/New_York.
ATM is within 1% of underlying price by default; ITM/OTM use option right and
exclude that ATM band. Relative spread is `(ask-bid)/midpoint`. Delta filters
use signed delta, not absolute delta. IV is a fraction (0.20 means 20%).

Invalid, crossed, missing, zero-price, zero-size, stale or future quotes are
excluded with per-contract rejection reasons. Missing optional analytics only
exclude a row if a corresponding filter is active. Missing volume therefore
causes all rows to fail a minimum-volume filter on this adapter. Moneyness
requires a nonfuture underlying trade no older than 120 seconds by default.
The scanner rejects records not observed by its as-of timestamp. An empty
result is valid and carries rejection reasons; it is not an API-success proxy.

JSON export preserves the complete normalized chain and rejection map.
Parquet exports use a fixed flat schema, including empty results, and retain
the full normalized option record as JSON for Greeks, quality and metadata.
The flat fields are convenience columns, not a replacement for provenance.

Run an offline synthetic example (no keys, subscriptions or network):

```sh
.venv/bin/python -m quant_lab.data.scan_cli --demo --symbols SPY QQQ SLV GLD --output .cache/sprint2/chains.json
.venv/bin/python -m quant_lab.data.scan_cli --demo --symbols SPY --output .cache/sprint2/chains.parquet
```

Run a read-only scan with Alpaca paper credentials in an explicitly selected
local `.env` (no Databento/IBKR credentials needed):

```sh
.venv/bin/python -m quant_lab.data.scan_cli --env-file .env --symbols SPY --min-dte 7 --max-dte 45 --right call --min-delta 0.20 --max-delta 0.60 --max-spread 0.50 --max-quote-age 120 --output .cache/sprint2/spy.json
.venv/bin/python -m quant_lab.monitoring.connectivity alpaca --env-file .env
```

The existing connectivity command checks account options levels. For normalized
balances/positions, construct `AlpacaProvider(Settings.load(Path('.env')))`,
call `account()` and `positions()`, and close the provider in a `finally` block.
No broker order function is used. External reads require credentials; the
automated suite uses mocks. A separate read-only smoke check verified an active,
unblocked paper account with options approval and trading levels 3. This is not
qualification of any order package. A real SPY 2027-01-15 indicative chain read
normalized 664 contracts; no rows passed the default quote-quality filters
(622 stale quote records, 42 missing quotes, and overlapping zero-price/size
flags). No filters were loosened, and no order was submitted. Live data remains
only in ignored local cache; the tracked example is synthetic.

## Local storage and retention

`MarketStore` stores validated candles, prices and complete option chains in
DuckDB. Keys derive from normalized content without receipt time, so refetching
unchanged data does not create duplicates. Changed vendor values become separate
immutable revisions retaining their observation times. Query by kind, instrument
and event-date interval with an optional availability cutoff. Queries return all
qualifying revisions; consumers must explicitly select the latest revision
available at their research cutoff. Chains are indexed by underlying, candles
and prices by symbol. No account snapshots or credentials are persisted.

Every write requires an explicit retention interval. Expired rows are excluded
from reads and exports; `purge_expired()` removes them logically. This is not
secure erasure or a background lifecycle service: schedule local cleanup and
manage any Parquet exports yourself according to your license. Repeated writes
do not extend expiry. Local Parquet import revalidates payloads and preserves
expiry instead of renewing it. No automatic provider subscription or download
is triggered by cache reads. Use a single process/owner for a writable DuckDB.

Persistence is opt-in. Example, only after verifying your retention rights:

```sh
.venv/bin/python -m quant_lab.data.scan_cli --env-file .env --symbols SPY --db market_data/research.duckdb --retention-hours 24 --output market_data/spy.json
```

The CLI requires explicit retention between zero and 168 hours; this ceiling is
an application bound, not a data-license permission. Data remains local and
must not be redistributed without the applicable provider/exchange rights.
`market_data/`, `datasets/`, caches, databases and Parquet files are ignored.
Only synthetic fixture/example data is tracked. No PostgreSQL, Redis, Docker
service or frontend is introduced.

## Knowledge base and future research

`strategies/catalog.json` contains 20 educational definitions, validated by
`StrategyDefinition` and the exported `strategy.schema.json`. The full human
reference is [STRATEGIES.md](STRATEGIES.md). Every definition includes legs,
regime, exposure, research entry/exit considerations, expiries, contract
selection, payoff characteristics, Greeks, liquidity, assignment, portfolio
constraints, references and draft status. No backtests or profitability claims
are supplied. Long/short butterflies have three distinct legs and four option
contracts. LEAPS is explicitly a tenor category represented by a long call;
delta hedging is a dynamic policy with illustrative inventory.

Registry discovery filters regime, asset class, bias, volatility, leg count,
risk type, supported broker, status and execution eligibility. Broker candidates
are distinguished from execution-qualified brokers: all supported-broker lists
are empty until implementation and qualification. Draft entries cannot be made
executable by changing a metadata flag. Supporting references include OIC
strategy education and the Fidelity/Cboe long-diagonal guide. These sources
support mechanics, not evidence for a profitable trading rule.

```sh
.venv/bin/python -m quant_lab.strategies.registry
.venv/bin/python -m quant_lab.strategies.registry --schema
```

Research directories and `research/RESEARCH_TEMPLATE.json`, `records.py` and
`research.schema.json` define source URLs, publication/access dates, hypothesis,
methods, data versions, limitations and results. Unknown dates/results remain
null. See `quant_lab/research/README.md`. No patent-inspired model or AI agent
has been implemented.

## Updated structure and validation commands

```text
quant_lab/
  data/
    models.py                 normalized records and provenance
    providers/alpaca.py       read-only Basic-plan adapter
    providers/transport.py    pacing, timeouts and safe retries
    scanner.py                deterministic filters and diagnostics
    scan_cli.py               JSON/Parquet scan export and opt-in persistence
    examples.py               synthetic offline example
    storage/local.py          DuckDB revisions, TTL, Parquet round trips
  strategies/
    registry.py               schema validation and discovery
    catalog.json              20 draft definitions
    strategy.schema.json      exported schema
  research/
    records.py, research.schema.json, RESEARCH_TEMPLATE.json, README.md
    patents/, academic_papers/, experiments/, options_education/
    statistical_arbitrage/, volatility_forecasting/, options_pricing/
    portfolio_optimization/, regime_detection/, macro_cross_asset/
  tests/
    conftest.py               network block for all custom tests
    test_market_data.py        provider/scan/storage contracts
    test_registry.py           registry/research contracts
```

```sh
PYTHON_DOTENV_DISABLED=1 LUMIBOT_DISABLE_DOTENV=1 LUMIBOT_CACHE_FOLDER=.cache/lumibot .venv/bin/python -m pytest -c quant_lab/pyproject.toml quant_lab/tests
.venv/bin/ruff check --config quant_lab/pyproject.toml quant_lab scripts/build_strategy_catalog.py scripts/record_quant_environment.py scripts/initialize_quant_lab.py
.venv/bin/ruff format --check --config quant_lab/pyproject.toml quant_lab scripts/build_strategy_catalog.py scripts/record_quant_environment.py scripts/initialize_quant_lab.py
.venv/bin/python -m pip check
```

## Next sprint

Implement deterministic pricing-model interfaces and contract-selection tests
using synthetic or explicitly licensed data. Define risk inputs, package payoff
conventions, Greeks timestamp requirements and native multi-leg request tests
before enabling any paper execution. Indicative prices are suitable for plumbing
tests; realistic fill/backtest claims require appropriate licensed data and
explicit transaction-cost/assignment assumptions. Keep all current strategy
entries draft until separately implemented, tested and approved.
