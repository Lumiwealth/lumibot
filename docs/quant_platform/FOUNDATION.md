# Quantitative platform foundation
Paper-only research extensions for a pinned LumiBot checkout.

Last Updated: 2026-12-18
Status: Phase 1 baseline; extended by Sprint 2
Audience: Platform contributors

## Overview

Current data infrastructure, scanner, storage and draft strategy registry are
documented in [SPRINT_2.md](SPRINT_2.md). This page retains the Phase 1 baseline;
Sprint 2 uses Alpaca as primary and Databento as optional, and introduces no
executable strategies or order submission.

Phase 1 establishes imports, configuration, provider contracts and a disabled
execution boundary. No strategy, pricing model, dashboard or research agent is
implemented. North Star: reproducible offline validation with zero unintended
orders or paid data requests. Phase 1 objectives: all scoped tests pass, zero
dependency conflicts, secrets excluded, exact upstream and dependency records.

The repository root is the original LumiBot checkout. `lumibot/` is upstream;
`quant_lab/` is a separately installed package so upstream package discovery and
README remain intact. Upstream provenance is in `UPSTREAM.json`. Do not edit
upstream dependency declarations to trim required packages.

## Installation and editor

Use an existing compatible Apple Silicon Python (validated locally with 3.12.16).
The initial Python 3.11 resolver pulled an extra CrewAI chain; Python 3.12 avoids that upstream conditional dependency.
No system-wide installation is necessary.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-quant.txt
```

This workspace also contains a local Python 3.12.16 interpreter at
`.python/cpython-3.12.16-macos-aarch64-none/bin/python3.12` and an isolated uv
0.14.0 bootstrap at `.bootstrap-tools/bin/uv`. These directories are ignored.
The successful initial install used uv's pip resolver with the same
`requirements-quant.txt`; pip can consume the frozen requirements as well.
To recreate the environment here without a Python on PATH:

```sh
.python/cpython-3.12.16-macos-aarch64-none/bin/python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-quant.lock.txt
```

For a repeat environment on the same macOS arm64/Python minor version, use
`requirements-quant.lock.txt`, which pins the installed transitive distribution
versions and references both editable packages using relative paths. Restore the
exact upstream commit from `UPSTREAM.json` first. This freeze is a version lock,
not a cross-platform hash-verified artifact lock; regenerate and validate for a
different Python or OS. LumiBot brings several future-stack/AI packages as
mandatory transitive dependencies; no custom agents or services are started.

VS Code settings select `.venv` and custom tests. Install Microsoft's Python and
Astral's Ruff VS Code extensions if desired. `.vscode/settings.json` is shared;
other local editor files stay ignored.

## Structure and responsibilities

```text
lumibot/                     upstream framework (unchanged)
quant_lab/
  config/                    immutable settings and safety validation
  strategies/                directional, volatility, multi_leg, statistical_arbitrage
  models/                    pricing, volatility, forecasting, regime_detection
  research/                  patents, academic_papers, experiments
  data/
    providers/               neutral contracts and lazy SDK factories
    processing/              future normalization and point-in-time processing
    storage/                 future persistence; local/ is ignored
  execution/                 paper account factory; submission disabled
  risk/                      deterministic validation contract; default deny
  portfolio/                 future portfolio state/optimization
  backtests/                 future reproducible experiments
  agents/                    reserved; no agent runtime
  monitoring/                optional read-only connectivity command
  utils/
  tests/                     mocked offline foundation tests
  pyproject.toml             independent package, pytest and Ruff configuration
.env.example
.venv/                       ignored local environment
requirements-quant.txt       initial dependency intent
requirements-quant.lock.txt  validated installed versions
AGENTS.md                    persistent conventions plus upstream guidance
docs/quant_platform/         custom documentation and validation record
```

## Configuration and paper safety

Copy `.env.example` to a local `.env` and populate only the providers you use
with paper Alpaca credentials and a Databento key. Never commit or print keys.
`Settings.load(Path('.env'))` explicitly reads that file; process variables win.
`Settings.load()` reads only the process environment. Offline work permits absent
keys; selecting a provider validates its required credentials before SDK creation.

| Variable | Default | Validation |
| --- | --- | --- |
| TRADING_MODE | paper | only paper |
| ENABLE_LIVE_TRADING | false | must remain false |
| ALPACA_IS_PAPER | true | must remain true |
| ALPACA_API_KEY | empty | required for Alpaca |
| ALPACA_API_SECRET | empty | required for Alpaca |
| DATABENTO_API_KEY | empty | required for Databento |
| LOG_LEVEL | INFO | DEBUG, INFO, WARNING, ERROR, CRITICAL |

Boolean environment values accept only true/false (case-insensitive). Secrets
are omitted from settings representations. `TradingClient` construction fixes
`paper=True` without a configurable endpoint. No upstream broker/trader is
started by setup. These controls apply to `quant_lab`; users executing upstream
examples directly remain outside this application's boundary.

`PaperExecution.submit` always rejects. `DenyAllRiskValidator` always rejects.
Before enabling paper submission in a later phase, implement and test maximum
risk per trade, exposure, daily loss, buying power, reconciliation, duplicate
prevention, stale data, drawdown, emergency shutdown and rejection monitoring.
Risk decisions must bind to the exact immutable proposal and fresh snapshot;
an approved flag alone must never serve as reusable authorization. No AI bypass.

## Provider and broker investigation

Findings apply to the SHA in `UPSTREAM.json`, not an unpinned website snapshot.

LumiBot's `lumibot/brokers/alpaca.py` implements `_submit_multileg_order` and sends
one `order_class='mleg'` payload with leg ratios and explicit position intents.
`_submit_orders(..., is_multileg=True)` selects that path. Its default
`is_multileg=False` submits individual orders: future adapters must explicitly
select the native package path and reject unsupported combinations. Net credit
and debit price signs, ratio normalization, underlying consistency and account
approval require mock payload tests before enabling execution.

[Alpaca's Level 3 documentation](https://docs.alpaca.markets/us/docs/options-level-3-trading)
documents native combined orders. Target architecture includes credit/debit
verticals, iron condors, iron butterflies, calendars, diagonals, straddles and
strangles. This is a design target, not verified execution of every combination.
Validate contract type, expirations, leg limits, permissions and account buying
power per package; some product-specific restrictions apply (for example
[index option calendars](https://docs.alpaca.markets/us/docs/index-options)).
Never substitute separate-leg orders if a native request is rejected.

The canonical `DataBentoData` aliases `DataBentoDataPolars`. At this SHA it
validates futures assets, uses futures-focused symbol/dataset handling, and
`get_chains` returns an empty result with a warning. The pandas alternative is
also futures-focused. This does **not** imply Databento lacks options data.
[Databento's options guide](https://databento.com/docs/examples/options/options-with-underlying)
uses definitions to discover contracts; its
[volatility example](https://databento.com/docs/examples/options/estimating-implied-volatility)
computes implied volatility from input data. No verified calculated-Greeks or
complete historical-chain endpoint is assumed. A future separate options
adapter must reconstruct point-in-time chains from definitions, symbology,
expiry metadata and entitled quote/trade schemas, and compute analytics.

`MarketDataProvider` defines historical reads, explicit capability declarations
and an optional streaming boundary. `DataRequest` requires timezone-aware
start/end/as_of and rejects future ranges. `MarketRecord` distinguishes event
time from availability. Adapters must enforce response cutoffs, units and
per-symbol completeness; the types alone cannot prevent leakage. Capabilities
cover OHLCV, bid/ask quotes, trades, option chains, historical contracts, metadata
and streams. SDK factories prepare Alpaca stock/options clients and Databento
Historical; they do not fetch data and are not completed provider adapters.

## Tests and optional connectivity

```sh
PYTHON_DOTENV_DISABLED=1 LUMIBOT_DISABLE_DOTENV=1 LUMIBOT_CACHE_FOLDER=.cache/lumibot .venv/bin/python -m pytest -c quant_lab/pyproject.toml quant_lab/tests
.venv/bin/ruff check --config quant_lab/pyproject.toml quant_lab scripts/initialize_quant_lab.py
.venv/bin/ruff format --check --config quant_lab/pyproject.toml quant_lab scripts/initialize_quant_lab.py
.venv/bin/python -m pip check
```

The scope is the custom foundation; the entire upstream suite includes remote
services and is not a Phase 1 acceptance check. Automated tests mock SDKs and
block socket connections. Do not load local credentials during tests.

Optional explicit read-only checks, after adding your credentials:

```sh
.venv/bin/python -m quant_lab.monitoring.connectivity alpaca --env-file .env
.venv/bin/python -m quant_lab.monitoring.connectivity databento --env-file .env --dataset OPRA.PILLAR
```

The Alpaca check reads account status and options approval/trading levels.
Databento checks metadata catalog visibility and schemas. These metadata calls
do not prove download entitlements or options execution permission for a given
package. Dataset retrieval/entitlement qualification remains pending explicit
approval of any potential data cost. No streaming or timeseries call is made.
SDK errors are redacted by the CLI. Connectivity was not run with real keys.

## Git workflow and licensing

Work on `quant-platform`. `upstream` points to the official Lumiwealth repository;
`origin` must point to the user's LumiBot fork. Do not push upstream. Review
`git diff` and tests before committing. Fetch upstream changes explicitly and
merge them into the local branch, resolve conflicts in custom boundaries, rerun
validation, and update provenance only after qualification. Never overwrite
local work to synchronize. Fork creation is a remote action requiring approval.

The pinned checkout's `LICENSE` and `setup.py` identify GPL-3.0. Preserve notices
and license text. Distribution of covered modifications requires compliance with
GPL source and licensing obligations; review the bundled license before sharing
a modified distribution. Do not assume old MIT metadata applies to this checkout.
Market data licensing/redistribution rights are separate from software licensing.

## Adding models, strategies and future phases

Models belong in the matching `models/` subpackage: pure typed inputs/outputs,
no broker access, deterministic tests and documented assumptions. Research
notebooks/findings belong in `research/`; cite public papers/patents and record
publication dates. Do not copy proprietary implementations or infer freedom to
operate from public availability.

Strategies later belong in the relevant `strategies/` package and should extend
LumiBot's lifecycle. Separate signal generation from sizing, validation and
execution. Tests must use point-in-time datasets with explicit train/validation
boundaries. Record data versions, trading calendar, timezone, costs, bid/ask
spreads, slippage, fill assumptions and random seeds for each backtest.

Recommended Phase 2: implement one provider's normalized historical options
data adapter using a small explicitly approved dataset; qualify timestamps and
contract metadata offline; implement deterministic package risk controls and
mock-test the native Alpaca multi-leg payload before any paper orders. Only
after those gates add a simple reproducible backtest and paper-monitoring loop.

Future dependencies are intentionally deferred: QuantLib requires wheel/ABI
qualification; ARCH/LightGBM/scikit-learn/PyPortfolioOpt need Python/NumPy/SciPy
compatibility tests; DuckDB/Parquet need schema/data-version design. FastAPI,
React/Vite, PostgreSQL, Redis and Docker belong to later application phases.
Some are already upstream transitive requirements; none are configured as
application services here. Reassess official package metadata when each is used.
