# Sprint 2 validation record
Market data, scanner, storage, registry and paper-safety acceptance results.

Last Updated: 2026-12-19
Status: Passed offline validation and separate read-only provider smoke checks
Audience: Developers and reviewers

## Overview

Completed on the existing `quant-platform` branch, preserving the upstream
LumiBot SHA recorded in `UPSTREAM.json`. Framework modules, upstream dependency
declarations, README and agent runtime are unchanged. No executable strategies,
AI agents, IBKR integration, frontend, orders or paid feeds were introduced.

## Functionality and file inventory

The detailed architecture, updated directory tree and exact commands are in
[SPRINT_2.md](SPRINT_2.md). Major additions:

- `quant_lab/data/models.py`, `providers/alpaca.py`, `providers/transport.py`:
  validated normalization, paper account/positions, IEX history/prices, contract
  discovery and indicative chain snapshots; per-page safe-read handling.
- `data/scanner.py`, `scan_cli.py`, `examples.py`: parameterized contract filters,
  quality rejection diagnostics, JSON/Parquet export and synthetic examples.
- `data/storage/local.py`: DuckDB incremental observation/revision storage,
  duplicate prevention, instrument/date/as-of queries, expiry and Parquet import/export.
- `strategies/registry.py`, `catalog.json`, `strategy.schema.json`: 20 draft
  definitions and validated discovery. Full human reference: [STRATEGIES.md](STRATEGIES.md).
- `research/records.py`, `research.schema.json`, `RESEARCH_TEMPLATE.json`,
  `README.md` and topic directories: future evidence/provenance format only.
- `tests/conftest.py`, `test_market_data.py`, `test_registry.py`: offline network
  guard and new contract/normalization/storage/registry coverage.
- `scripts/build_strategy_catalog.py`: reproducible catalog/schema/docs generation.
- Existing SDK factories, package metadata, `requirements-quant.txt`, scaffold
  script, root/scoped `AGENTS.md`, foundation docs and custom Sphinx page updated.

## Dependency compatibility

| Component | Version |
| --- | --- |
| Python | 3.12.16, macOS arm64 |
| quant-platform-lab, editable | 0.2.0 |
| LumiBot, editable | 4.6.132 |
| alpaca-py | 0.45.0 |
| DuckDB | 2.0.1 |
| PyArrow | 26.0.1 |
| Pydantic | 2.14.4 |
| python-dotenv | 1.2.4 |
| pytest | 9.2.0 |
| Ruff | 0.17.8 |
| Databento, optional runtime provider | 0.93.0, already installed by upstream |

No new runtime libraries were installed: the required dependencies already
existed in `.venv`. Direct requirements now document their use; the custom
package was rebuilt/reinstalled offline. Databento is an optional extra in the
custom package; upstream still declares it as mandatory, which is preserved.
Full distribution versions remain in `requirements-quant.lock.txt`. The SDK
upper bound requires requalification before a 0.46 upgrade because the guarded
session attachment uses private SDK attributes.

## Automated checks

- **81 tests passed**, including all 29 original foundation tests, with no
  warnings in the final suite. Network connections are blocked in all custom tests.
- Mocked SDK contract checks verify paper endpoint routing, IEX/indicative feeds,
  chain/contract pagination, missing fields, OHLCV cutoffs, quotes and account
  normalization. Safe-read tests cover retry bounds, rate limits, cooldowns,
  timeout handling and authentication errors. No mocked order is submitted.
- Scanner tests cover strike/DTE/right/moneyness, delta/IV, OI/volume, absolute
  and relative spreads, missing/stale/future timestamps and invalid quotes.
- Storage tests cover immutable corrections, idempotent refetches, cutoff and
  retention queries, quality validation, duplicate prevention and Parquet round trips.
- Registry tests cover the complete 20-entry catalog, discovery, exported schema,
  duplicate IDs and rejection of executable/approved/broker-qualified metadata.
  Research records cannot assert validation without evidence artifacts.
- Ruff lint and format checks passed; `pip check` reported no broken requirements.
- Offline CLI demonstrations ran for SPY, QQQ, SLV and GLD; JSON/Parquet export
  and registry schema output succeeded. Empty exports retain a stable schema.
- The 0.2.0 wheel built offline. Imports from the actual wheel and packaged
  catalog/research schema assets were verified, rather than relying only on
  the editable source directory.
- Sphinx HTML build completed (exit 0), with an unrelated pre-existing orphan
  page warning for `ibkr_equity_cache_accuracy.rst`.
- `git diff --check` and ignored credential/data/artifact checks passed.

## Separate provider checks

Credentials became available during the sprint. Without displaying keys or
account identifiers, the existing read-only paper connectivity command verified:

- Account ACTIVE; trading not blocked.
- Options approved level 3; options trading level 3.

A separate invocation of the new scanner using free IEX/indicative feeds read
SPY contracts expiring 2027-01-15. It normalized **664 contracts**, with an
underlying IEX last trade present. With the unchanged default 120-second quote
age threshold, **zero contracts passed**: 622 stale and 42 missing quote
records, plus overlapping zero-price/zero-size flags on 133 records. This is
correct rejection behavior, not a successful tradable-opportunity claim. The
read establishes endpoint access and real response compatibility, not broker
execution qualification or real-time exchange quote availability.

The actual data stays in ignored `.cache/sprint2/`; it was not copied into
documentation or fixtures. No Databento requests, streaming subscriptions,
paid feeds or broker order submissions were made.

## Example, limitations and next work

[EXAMPLE_CHAIN.json](EXAMPLE_CHAIN.json) is a fully normalized **synthetic**
example. Its illustrative bid/ask/Greeks values are test inputs, not observed
prices, research findings or performance results. Daily volume is null.

Limitations: indicative quotes are modified, IEX is single-exchange coverage,
analytics may be absent and have no independent timestamps, OI can be dated,
daily option volume is not in chain snapshots, and historical corrected bars
do not prove historical availability. Local TTL is not an automatic licensing
or secure-erasure service. Separate processes need coordinated account-wide
request pacing. All strategy entries remain draft and execution-ineligible.

Next sprint: deterministic pricing/model contracts, synthetic validation and
native multi-leg proposal/payoff tests, followed by explicit risk and execution
qualification. Maintain paper-only safeguards and draft registry status until
the applicable implementations, tests and human approvals exist.
