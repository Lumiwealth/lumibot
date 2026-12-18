# Environment Variables (Engineering Notes)

This page documents environment variables used by LumiBot, with an emphasis on **backtesting** and **ThetaData / downloader / caching** behavior.

**Public docs (source of truth):** the Sphinx page at `docsrc/environment_variables.rst` must be updated whenever env var behavior changes.

## Rules

- **Never commit secrets.** Document variable *names*, accepted values, and semantics—never real API keys, tokens, passwords, or AWS secrets.
- **Env var changes require docs changes.** If you add/change an env var, update:
  - `docsrc/environment_variables.rst` (public docs), and
  - this file (engineering notes) when it helps contributors.

## Backtesting selection + dates

### `LUMIBOT_BENCHMARK_WAIT_SECONDS`
- Purpose: bounded wait for the end-of-backtest benchmark read (`_Strategy._dump_benchmark_stats`, worker thread `lumibot-benchmark`). Default 120 seconds; non-positive or non-numeric values use the default.
- On timeout, error or empty answer: `_benchmark_returns_df = None`, one warning, and `_analysis["benchmark_unavailable"] = {"benchmark", "reason"}`. A late thread answer is dropped. Tests: `tests/test_benchmark_never_blocks_backtest.py`.

### `LUMIBOT_CHATGPT_HOME` / `LUMIBOT_CHATGPT_PROFILE` / `LUMIBOT_CHATGPT_PROFILE_PATH`
- Purpose: Select the private directory, existing profile ID, or explicitly protected profile file for `chatgpt/<model>` agents and subscription-funded evaluations.
- Default directory: `~/.config/lumibot-chatgpt`; never source-control this directory.
- A running process pins its selected profile. Refresh rotation is serialized through a sibling file lock and saved atomically.
- These select the user's own supported SIWC registration, not Codex credentials or an API key. There is no API-funded eval fallback.
- For zero-credit execution, verify the separate ChatGPT Usage setting for connected-app credit fallback is disabled. OAuth funding alone cannot establish that setting.

### `ALPACA_NEWS_API_KEY` / `ALPACA_NEWS_API_SECRET`
- Purpose: Optional credentials for the built-in `alpaca_news` agent tool when there is no active Alpaca broker.
- Fallback: If these are unset and there is no active Alpaca broker, `alpaca_news` is not exposed to agents.
- Notes:
  - The tool date-gates requests to the strategy datetime during backtests.
  - Do not commit real key values.

### `LUMIBOT_CCXT_PARTNER_IDS` / `LUMIBOT_CCXT_BUILDER_FEES` / `LUMIBOT_CCXT_REFERRAL_CODES`
- Owner: `lumibot/tools/ccxt_partner_ids.py`, applied wherever LumiBot creates a CCXT client
  (`CcxtData`, `CcxtDataStore`, the CCXT Pro stream).
- Default: all empty. CCXT's own partner IDs, builder fees and Hyperliquid referrer are removed.
- JSON objects keyed by CCXT exchange id. Builder fees cost the user extra and are logged as a warning.
- `tests/test_ccxt_partner_ids.py` fails if a CCXT upgrade stops sending an ID we strip.
- CCXT re-adds its tag inside `sign` on HTX swaps, WOO X, WOOFi Pro and ModeTrade; those are reported as
  `unremovable` (needs a CCXT change that honours an explicit off value).

### DEX trading-only keys (`PARADEX_L2_*`, `LIGHTER_API_KEY_*`, `LIGHTER_ACCOUNT_INDEX`, `LIGHTER_LIBRARY_PATH`, `DYDX_MNEMONIC`)
- Owner: `AGENT_KEY_CREDENTIALS` in `lumibot/tools/ccxt_exchange_catalog.py`. When complete they replace
  `<EXCHANGE>_PRIVATE_KEY`; a partial set names what is missing.

### Polymarket CLOB broker variables
- Selectors:
  - `TRADING_BROKER=polymarket` or `TRADING_BROKER=polymarket_clob`
  - `DATA_SOURCE=polymarket` or `DATA_SOURCE=polymarket_clob` for public market data only.
- Local prototype secret storage: `.env.local` is loaded after `.env` unless `LUMIBOT_DISABLE_DOTENV_LOCAL=1`.
- Credential fields:
  - `POLYMARKET_PRIVATE_KEY`: wallet private key/session signer for CLOB signing (**secret**).
  - `POLYMARKET_OWNER_ADDRESS`: optional owner/signer address for Magic/proxy accounts. Used as a fallback for Data API position/value reads.
  - `POLYMARKET_WALLET_ADDRESS`: proxy wallet, deposit wallet, Safe, or other funder address passed to the CLOB client.
  - `POLYMARKET_SIGNATURE_TYPE`: CLOB signature type. `0` = EOA, `1` = existing Polymarket proxy/Magic wallet, `2` = Gnosis Safe, `3` = deposit wallet / `POLY_1271`. The broker defaults to `1` when owner and wallet differ, otherwise `3`; set it explicitly for live tests.
  - `POLYMARKET_CLOB_API_KEY`, `POLYMARKET_CLOB_API_SECRET`, `POLYMARKET_CLOB_API_PASSPHRASE`: optional CLOB L2 credentials (**secret**).
  - `POLYMARKET_API_CREDENTIALS_JSON`: optional JSON wrapper for CLOB credentials (**secret**).
  - `POLYMARKET_RELAYER_API_KEY`, `POLYMARKET_RELAYER_API_KEY_ADDRESS`: relayer credentials for wallet deployment/approval flows when required (**secret**).
  - `POLYMARKET_BUILDER_CODE`: optional attribution code.
  - `POLYMARKET_AUTO_APPROVE`: truthy to attempt CLOB collateral approval setup before live trading.
  - `POLYMARKET_MAX_MARKET_ORDER_NOTIONAL`: hard cap for market BUY dollar amount; defaults to `5`.
- Test gates:
  - `POLYMARKET_TEST_TOKEN_ID`: explicit token id for public/live smoke tests.
  - `POLYMARKET_LIVE_TRADING_ENABLED=true`: required before any live submit/cancel smoke test can run.
  - `POLYMARKET_TEST_MAX_NOTIONAL`: additional live-test cap; default path never exceeds `5`.
- Notes:
  - Do not auto-detect Polymarket from a private key. Use explicit `TRADING_BROKER=polymarket`.
  - Relayer keys are not the same as CLOB trading credentials.
  - CLOB collateral balances are returned in 6-decimal raw units by `get_balance_allowance`; LumiBot scales those into dollars.
  - Current local proof on 2026-07-02 can read balances, positions, open orders, trades, public data, public/private WebSockets, and live submit/cancel through LumiBot with the funded deposit wallet.
  - BUY orders need pUSD collateral approval. SELL orders need conditional-token approvals from the deposit wallet; use `scripts/polymarket_deposit_wallet_setup.py --approve-conditional`.
  - Direct smoke helper: `scripts/polymarket_smoke.py`. LumiBot smoke helper: `scripts/polymarket_lumibot_smoke.py`. They load `.env.local`, redact output, and only submit live orders when `POLYMARKET_LIVE_TRADING_ENABLED=true` plus notional caps are present.
  - Never commit or log raw Polymarket private keys or CLOB credentials.

### Live speed settings (Schwab)
- `LUMIBOT_SPEED_SUMMARY_SECONDS` (60, 0 off): `[SpeedSummary]` log interval, `lumibot/tools/speed_summary.py`.
- `LUMIBOT_IDLE_SYNC_MAX_AGE` (30, 0 off): oldest order-list/account read that may be reused while nothing can change. Rules in `Broker.idle_read_skip_age` (broker.py).
- `LUMIBOT_QUOTE_MAX_AGE` (1.0, 0 off), `LUMIBOT_QUOTE_PREFETCH_ITERATIONS` (2), `LUMIBOT_QUOTE_PREFETCH_BATCH` (250, max 500), `LUMIBOT_QUOTE_PREFETCH_WORKERS` (2): Schwab quote cache and per-iteration prefetch, `SchwabData.prefetch_quotes`.
- `LUMIBOT_CHAINS_CACHE_SECONDS` (900, 0 off): Schwab option chain cache, `SchwabData.get_chains`.
- `SCHWAB_REQUEST_BURST_SECONDS` (6): pacer burst; the per-minute setting holds over any 60 s.

### `LUMIBOT_DISABLE_DOTENV`
- Purpose: Disable automatic `.env` discovery and loading at startup.
- Values: truthy enables (`1`, `true`, `yes`); unset/`0` disables.
- Default: disabled.
- Why it matters:
  - LumiBot normally searches upward from the running script directory for the nearest `.env`, then from the current working directory if needed.
  - LumiBot no longer recursively scans every nested directory under the start path. This reduces startup latency and lowers the chance of loading an unrelated nested repo's `.env`.
  - In production/BotManager backtests we rely on injected environment variables, so `.env` discovery should be off with `LUMIBOT_DISABLE_DOTENV=1`.
- Where: `lumibot/credentials.py`

### `LUMIBOT_PREFETCH_RISK_FREE_RATE`
- Purpose: start the `^IRX` download (YahooHelper path, same pickle and remote cache) in a daemon thread at `run_backtest` start when no explicit `risk_free_rate` is given; `indicators.get_risk_free_rate` joins it first. Cold fetch is 7-10 s, of which 6 s are the two deliberate 2-5 s Yahoo rate-limit sleeps.
- Values: `0`/`false`/`no`/`off` disable; default on.
- Measured (Mac, 10-year daily, Yahoo cache without ^IRX, load 66-230): `_dump_stats` 8.5-10.9 s off, 2.7-4.7 s on; whole backtest call 16.4-20.0 s off, 10.8-12.3 s on; outputs identical.
- Where: `lumibot/tools/report_speedups.py`. Tests: `tests/test_risk_free_rate_prefetch.py`.

### `LUMIBOT_PREWARM_REPORT_IMPORTS` / `LUMIBOT_REPORT_DRAWDOWN_CACHE`
- Purpose: end-of-backtest report speed with identical numbers. Prewarm imports the report stack (QuantStats, scipy.stats, matplotlib) in a daemon thread at `run_backtest` start; the cache memoizes `quantstats_lumi.stats.drawdown_details` and `quantstats_lumi.utils.aggregate_returns` (when a period is given) per exact input for one `create_tearsheet` call and returns copies.
- Values: `0`/`false`/`no`/`off` disable; default on.
- Measured (Mac, 10-year daily backtest, load about 18): report phase 3.6 to 3.9 s before, 1.8 to 2.3 s after (load 30 to 40); tearsheet HTML (minus SVG timestamps/ids), tearsheet CSV, metrics JSON and stats.csv byte-identical.
- Where: `lumibot/tools/report_speedups.py`, `lumibot/tools/indicators.py::create_tearsheet`, `lumibot/strategies/_strategy.py::run_backtest`. Tests: `tests/test_tearsheet_report_speed.py`.

### `LUMIBOT_DISABLE_DOTENV_LOCAL`
- Purpose: Disable sibling `.env.local` loading after a discovered `.env`.
- Values: truthy enables (`1`, `true`, `yes`); unset/`0` disables.
- Default: disabled.
- Why it matters:
  - When dotenv loading is enabled and a `.env` file is found, LumiBot loads a sibling `.env.local` afterward with override behavior.
  - Local overrides are convenient for developer machines but should usually be disabled in production/runtime-secret contexts.
- Where: `lumibot/credentials.py`

### `LUMIBOT_LOG_LEVEL`
- Purpose: Control LumiBot startup logging before full logger setup.
- Values: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`.
- Default: `INFO`.
- Example: `LUMIBOT_LOG_LEVEL=ERROR python your_strategy.py` suppresses the import-time `LumiBot v... starting` message and skips import-time console logger setup.
- Where: `lumibot/__init__.py`, `lumibot/_lazy_imports.py`

### `IS_BACKTESTING`
- Purpose: Signals backtesting mode for certain code paths.
- Values: `True` / `False` (string).

### `BACKTESTING_START` / `BACKTESTING_END`
- Purpose: Default date range used by `Strategy.run_backtest()` / `Strategy.backtest()` when dates are not passed in code.
- Format: `YYYY-MM-DD`

### `BACKTESTING_BUDGET`
- Purpose: Override the starting cash used for backtests (initial portfolio cash).
- Format: Positive number. Accepted examples: `500`, `5000`, `5k`, `1_000_000`, `$10,000`.
- Notes:
  - When set, this value is preferred over any `budget=` passed in strategy code, so it can be controlled per-run via injected environment variables.
  - Default (when unset and no code budget is provided): `100000`.

### `BACKTESTING_DATA_SOURCE`
- Purpose: Selects the backtesting datasource **even if code passes an explicit `datasource_class`**.
- Values (case-insensitive):
  - `thetadata`, `yahoo`, `polygon`, `alpaca`, `ccxt`, `databento`, `schwab`, `tradier` (broker daily history, stocks and ETFs; `docs/BROKER_HISTORY_BACKTESTING.md`)
  - `polymarket` / `polymarket_clob` for Polymarket prediction-contract history
  - `ibkr` / `interactivebrokersrest` / `interactive_brokers_rest` (IBKR Client Portal REST via Data Downloader)
  - `router` (multi-provider routing; defaults to Theta for stock/option/index and IBKR for futures/crypto)
  - JSON mapping (multi-provider routing by asset type), e.g.:
    - `{"default":"thetadata","stock":"thetadata","option":"thetadata","index":"thetadata","future":"ibkr","cont_future":"ibkr","crypto":"ibkr","crypto_future":"ibkr"}`
    - `{"default":"alpaca","index":"ibkr"}`: Alpaca stays the engine (chains, option prices, fills); only the other listed asset types go to their provider. The routed source inherits ThetaData option chains, so `_strategy.py` never hands it an Alpaca-default map.
    - Provider values are case/whitespace/_/- insensitive. Supported values include:
      - `thetadata`, `ibkr`, `polygon`, `alpaca`
      - `polymarket` / `polymarket_clob` for prediction-contract assets
      - `ccxt` (auto-select exchange from existing env/credentials; defaults to Coinbase when no exchange credential/config is available)
      - supported CCXT backtesting exchange ids such as `coinbase`, `kraken`, `binance`, `kucoin`, `bitmex`, `bybit`, and `okx`
  - `none` to disable env override and rely on code.
- Crypto futures/perpetuals: `Asset.AssetType.CRYPTO_FUTURE` routes through `crypto_future` when present, otherwise `crypto`, then `default`. Spot proxy pricing preserves the requested quote asset exactly: `BTCUSDT`, `ETHUSDT`, and `SOLUSDT` request `BTC/USDT`, `ETH/USDT`, and `SOL/USDT`. If that exact pair has no provider data, the result is missing data; LumiBot must not silently substitute a USD proxy.
- Where: `lumibot/strategies/_strategy.py` datasource selection logic.

## Testing / CI guardrails (engineering-only)

### `LUMIBOT_ACCEPTANCE_TRIPWIRE`
- Purpose: **Acceptance backtests only** — when truthy, a Python startup hook (`tests/backtest/acceptance_tripwire/usercustomize.py`)
  aborts the subprocess the moment it attempts to call the remote Data Downloader.
- Values: truthy enables (`1`, `true`, `yes`); unset/`0` disables.
- Default: disabled outside the acceptance harness.
- Notes:
  - This is intentionally test-only behavior and must not change production LumiBot semantics.
  - CI uses this to enforce the “warm S3 cache invariant” for canonical acceptance windows.
  - Exit behavior: tripwire prints `[ACCEPTANCE][TRIPWIRE] …` and hard-exits the subprocess with code `86`.

## Live scheduled execution (BotSpot/BotManager)

- `LUMIBOT_SCHEDULED_EXECUTION`: internal BotManager flag. Truthy values (`1`, `true`, `yes`, `y`, `on`) make `Strategy.run_live()` run one live iteration and exit.
- `LUMIBOT_LAZY_CREDENTIALS`: defers default broker/data-source credential materialization during live startup when truthy. Defaults to enabled when `LUMIBOT_SCHEDULED_EXECUTION` is truthy.
- `LUMIBOT_CONNECT_STREAM`: overrides whether live brokers start their stream during broker construction. Truthy values enable stream startup; any other set value disables it. Defaults to disabled for scheduled execution and enabled otherwise.
- `LUMIBOT_START_ORDERS_THREAD`: overrides whether live brokers start their orders thread during broker construction. Truthy values enable the orders thread; any other set value disables it. Defaults to disabled for scheduled execution and enabled otherwise. Queue-based brokers that require the worker to submit orders, such as legacy Interactive Brokers, keep the worker enabled even when this flag is false.
- `LUMIBOT_SCHEDULED_TARGET_RUN_AT`: UTC ISO-8601 target time for exact scheduled runs. When present, LumiBot initializes the strategy/broker first, waits locally until this timestamp immediately before `on_trading_iteration()`, and skips the iteration if the drift budget is exceeded.
- `LUMIBOT_SCHEDULED_PRE_START_AT`: UTC ISO-8601 pre-start time used by BotManager telemetry to compare scheduler launch timing with the requested target.
- `LUMIBOT_SCHEDULED_TARGET_EVENT`: internal lifecycle selector for a scheduled task. `closed_market_prepare` runs `on_closed_market_iteration()` only while the market is closed and blocks supported broker order submission, cancellation, and modification APIs for that lifecycle.
- `LUMIBOT_SCHEDULED_MAX_TARGET_DRIFT_MS`: maximum allowed late drift in milliseconds for exact scheduled runs. Defaults to `1000`.
- `LUMIBOT_SCHEDULED_POST_ITERATION_SECONDS`: drain window after the one live iteration. During this window LumiBot continues processing broker/order queue events before exiting.
- `LUMIBOT_SCHEDULED_TIMING_FILE`: local JSON timing file written by LumiBot for BotManager bootstrap telemetry.
- `LUMIBOT_SCHEDULED_STATE_BACKEND`: external state backend prepared by BotManager: `s3`, `dynamodb`, or `none`. `none` disables scheduled `self.vars` file load/save.
- `LUMIBOT_SCHEDULED_STATE_FILE`: local JSON file managed by BotManager/bootstrap code to restore and persist `self.vars` for one scheduled live run. State is restored before scheduled lifecycle hooks.

## Live order approval (optional)

- `LUMIBOT_TRADE_APPROVAL_MODE`: `auto` (default, zero behavior change) or `require_approval`. When `require_approval` is set in live trading (never backtesting), `Strategy.submit_order` / `Strategy.submit_orders` stages orders via `lumibot/strategies/order_approval.py` before reaching the broker.
- `LUMIBOT_TRADE_APPROVAL_URL`: approval callback endpoint URL used by `HttpOrderApprovalHandler`.
- `LUMIBOT_TRADE_APPROVAL_TOKEN`: optional bearer token for `LUMIBOT_TRADE_APPROVAL_URL`.
- `LUMIBOT_TRADE_APPROVAL_API_KEY`: optional `x-api-key` header fallback when no bearer token is set.
- `LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS`: bounded maximum seconds to poll with backoff (`2s -> 3s -> 5s -> 10s`) before returning `Order.OrderStatus.AWAITING_APPROVAL` (default `600`; `0` stages without polling).

## BotSpot managed research

- `BOTSPOT_RESEARCH_MCP_URL`: optional BotSpot Research MCP endpoint.
- `BOTSPOT_RESEARCH_MCP_TOKEN`: secret BotSpot API key for an external connection, or a short-lived bearer capability bound to a hosted workload.
- `BOTSPOT_RESEARCH_MCP_RENEW_URL`: optional HTTPS renewal endpoint. Localhost is permitted for local development; otherwise its origin must match the MCP endpoint.
- `BOTSPOT_API_URL`: optional BotSpot API origin for `lumibot connect botspot` device login (default `https://api.botspot.trade`; `--api-url` overrides it). The research URL a server returns is used only when it is on that same origin. Servers without `/mcp-api-keys/device/code` (404/405/501) make the command fall back to the key page flow (`botspot_hint.DeviceLoginUnavailable`).
- URL and token attach the connection automatically to agents. External API keys do not need a renewal URL. BotSpot-hosted runtimes inject all three variables and renew the restricted workload capability automatically.
- Endpoints must use HTTPS, except HTTP on loopback for local development. Do not put credentials in the URL, query string or fragment. A supplied renewal endpoint must have the same origin as the MCP endpoint.
- Missing or incomplete configuration preserves ordinary LumiBot strategy and agent behavior and emits one deduplicated capability notice. The "not connected" notice (`lumibot/components/agents/botspot_hint.py`) shows at most once per process, never in CI, and carries a tracked link (`utm_campaign=mcp_nudge`).
- `LUMIBOT_NO_BOTSPOT_HINT`: set to `1` to hide that notice. `DO_NOT_TRACK=1` also hides it.
- `LUMIBOT_HIDE_BOTSPOT_TIP`: set to `1` to hide the one-time startup tip that `Trader.run_all` logs when no BotSpot connection is configured (`lumibot/components/agents/botspot_hint.py::show_startup_tip`). It shares the once-per-process claim with the agent hint, so a run shows at most one BotSpot message. It logs at INFO, one self-contained "BotSpot tip" line per fact (BotSpot's log viewer shows each line as its own row): what the MCP is, what it gives, how to connect, the guide link, how to hide it. Runs hosted on BotSpot (`BOTSPOT_DEPLOYMENT_ID` or `BOTSPOT_RUN_ID` set) get a variant about connecting an AI app to the BotSpot account, with no CLI command, and show it even when research variables are set. The same switches hide the other once-per-process tips from `botspot_hint.emit_tip` (backtest finished, live run started, live bot crash, missing LUMIWEALTH_API_KEY, no broker configured, unknown data source, Polygon rate limit) and the tearsheet HTML footer; BotSpot-pointing tips never show on hosted runs. Hosted means any of BOTSPOT_DEPLOYMENT_ID, BOTSPOT_RUN_ID, BOTSPOT_ARTIFACT_RUN_ID, DATADOWNLOADER_SKIP_LOCAL_START or BACKTEST_CACHE_LAMBDA is set (managed backtests always get DATADOWNLOADER_SKIP_LOCAL_START from the launcher). Elsewhere, connected means `BOTSPOT_RESEARCH_MCP_TOKEN`, `BOTSPOT_RESEARCH_MCP_RENEW_URL` or `BOTSPOT_API_KEY` is set. Hidden in CI too.
- `lumibot connect botspot` verifies a Research key and writes the URL and token to `.env` (mode 0600).

### `GITHUB_TOKEN` in release CI

- Used only by tagged release CI with repository `actions: read` permission to restore compatible agent-eval freshness evidence.
- The source workflow commit must be an ancestor of the exact tagged candidate. Newer, divergent, malformed, and expired artifacts are rejected.
- If no trustworthy artifact is available, no case is silently accepted as fresh; the release gate runs stale cases normally. Token values must never be logged or committed.

## Interactive Brokers REST gateway

- `IB_USERNAME` / `IB_PASSWORD`: individual Client Portal credentials used only by the local IBeam transport. Secrets; never log or commit them.
- `IB_ACCOUNT_ID`: optional account selection override.
- `IB_API_URL`: externally managed Client Portal or approved REST transport URL. May include `/v1/api`.
- `RUNNING_ON_SERVER=true`: use an externally managed localhost sidecar instead of starting Docker inside LumiBot.
- `IB_GATEWAY_PORT`: local/sidecar host port. Defaults to `4234`.
- `IB_GATEWAY_INSTANCE_ID`: non-secret local container identity. LumiBot generates a random value when unset.
- `IB_USE_PAPER_ACCOUNT`: IBeam paper-login toggle. Defaults to `true`.
- `IBEAM_DOCKER_TAG`: versioned IBeam release tag. Defaults to `0.5.12`; avoid `latest`.
- `IB_AUTH_TIMEOUT`: bounded gateway-authentication wait in seconds. Defaults to `300`.
- `IB_AUTH_POLL_INTERVAL`: authentication polling interval in seconds. Defaults to `5`.
- `IB_REQUEST_TIMEOUT`: REST request timeout in seconds. Defaults to `30`.
- `IB_VERIFY_SSL`: optional TLS verification override. Defaults off for localhost and on for non-local hosts.

IBeam is an unsupported third-party authentication wrapper and is suitable only for controlled individual/internal proof-of-concept use. Third-party products should use an IBKR-approved OAuth integration. See `docs/IBKR_REST_GATEWAY.md`.

## Backtest output + UX flags

### `SHOW_PLOT`, `SHOW_INDICATORS`, `SHOW_TEARSHEET`
- Purpose: Enables/disables artifact generation.
- Values: `True` / `False` (string).

### `LUMIBOT_BACKTEST_PARQUET_MODE`
- Purpose: Controls parquet export semantics for backtest artifacts (indicators/trades/stats/trade events).
- Values:
  - `best_effort` (default): parquet failures log warnings; CSV remains the compatibility layer.
  - `required`: parquet export failures raise and should fail the backtest (artifact contract mode).
- Notes:
  - This is intended for BotManager/BotSpot backtests where downstream tooling depends on Parquet for performance.
  - BotManager should set `LUMIBOT_BACKTEST_PARQUET_MODE=required` for production backtests.
- Where:
  - Mode parsing + sanitizers: `lumibot/tools/parquet_utils.py`
  - Stats parquet: `lumibot/strategies/_strategy.py`
  - Indicators/trades parquet: `lumibot/tools/indicators.py`
  - Trade events parquet: `lumibot/brokers/broker.py`

### `BACKTESTING_QUIET_LOGS`
- Purpose: Reduce log noise during backtests.
- Values: `true` / `false` (string).

### `BACKTESTING_SHOW_PROGRESS_BAR`
- Purpose: Enable progress bar updates.
- Values: `true` / `false` (string).

## Backtest progress file (BotSpot/BotManager UI)

### `LOG_BACKTEST_PROGRESS_TO_FILE`
- Purpose: When truthy, write `logs/progress.csv` during backtests so BotManager/BotSpot can show live progress.
- Values: truthy enables (`1`, `true`, `yes`); unset/`0` disables.
- Notes:
  - On startup, LumiBot writes an initial `progress.csv` row immediately to reduce “time-to-first-progress” latency for short backtests.
  - In BotManager, a background thread watches `/app/logs/*progress.csv` and uploads the most recent row to DynamoDB.
- Where: `lumibot/data_sources/data_source_backtesting.py`

### `BACKTESTING_PROGRESS_HEARTBEAT`
- Purpose: Enable periodic `progress.csv` updates while a ThetaData download is active (prevents the UI appearing stuck when simulation datetime is not advancing).
- Values: `true` / `false` (string).
- Default: enabled (`true`).
- Where: `lumibot/data_sources/data_source_backtesting.py`

### `BACKTESTING_PROGRESS_HEARTBEAT_SECONDS`
- Purpose: Heartbeat interval (seconds) for writing `progress.csv` while downloading.
- Values: float seconds (string).
- Default: `2.0`
- Where: `lumibot/data_sources/data_source_backtesting.py`

## Option fills (backtesting)

### `LUMIBOT_BACKTEST_OPTION_ESTIMATE_PENALTY_PCT`
- Purpose: Optional spread penalty (percent of price, minimum $0.01 when set above 0) applied to estimated option fills: buys pay more, sells receive less.
- Values: float percent; `0` means no penalty.
- Default: `0`. Estimates are used as computed and labeled `price_source=estimated`. For reference, a hide-and-estimate study on 2026-11-14 (SPY 1-minute options) measured a median estimate error of about 1% at the money and 2-3% for 5-15 delta wings.
- Where: `lumibot/backtesting/backtesting_broker.py` (`_option_fill_price_at_bar`, `_penalized_estimate`).

## Trade audit telemetry (NVDA/SPX accuracy audits)

### `LUMIBOT_BACKTEST_AUDIT`
- Purpose: Emit **per-fill audit telemetry** into the trades/event CSV as `audit.*` columns.
- Values: `1` enables (anything truthy); unset/`0` disables.
- Output:
  - `*_trade_events.csv` (full trade-event export) contains additional `audit.*` columns.
  - Includes quote/bid/ask snapshots (asset + underlying for options), bar OHLC, SMART_LIMIT inputs, and multileg linkage.
- Where:
  - Audit collection: `lumibot/backtesting/backtesting_broker.py`
  - Audit column emission: `lumibot/brokers/broker.py`
  - Trade-event file routing: `lumibot/strategies/_strategy.py` (exports `*_trade_events.csv`; the plotter writes a simplified `*_trades.csv` for UI/quick review).

## Profiling (parity + performance investigations)

### `BACKTESTING_PROFILE`
- Purpose: Enable profiling during backtests to attribute time (S3 IO vs compute vs artifacts).
- Values:
  - `yappi` (supported)
- Output: produces a `*_profile_yappi.csv` artifact alongside other backtest artifacts.
- Related tooling: `scripts/analyze_yappi_csv.py`

### `LUMIBOT_CACHE_MISS_DEBUG`
- Purpose: Opt-in diagnostic logging for IBKR history cache misses and every real network fetch. Emits `[CACHE_MISS]` (why the cache miss fired) and `[FETCH]` (with a short Python traceback of the caller) at WARNING level.
- Values: truthy enables (`1`, `true`); unset/`0` disables.
- Default: disabled (zero runtime cost when unset — gated before any work).
- When to use: diagnosing unexpected IBKR roundtrips in warm-cache backtests. Drove the root-cause find that produced the 2026-04-16 MES 3.89x speedup (IBKR returning empty 1-minute CONT_FUTURE history at 7s/chunk on every pass).
- Where: `lumibot/tools/ibkr_helper.py`

## Remote downloader (ThetaData via shared service) — internal/proprietary

This section describes the internal **Data Downloader** service used by LumiWealth/BotSpot deployments.
Open-source users typically should not set these variables.

Selection rule (ThetaData):
- If `DATADOWNLOADER_BASE_URL` is set, LumiBot routes ThetaData through the downloader queue and **must not** manage any
  local ThetaTerminal process (single-session constraint).
- Otherwise, LumiBot auto-manages a local ThetaTerminal and talks to it directly on `THETADATA_BASE_URL` / `127.0.0.1:25503`.

### `DATADOWNLOADER_BASE_URL`
- Purpose: Points LumiBot at the remote downloader service.
- Example (local): `http://localhost:8080`
- Example (remote): `https://<your-downloader-host>:8080`

### `DATADOWNLOADER_API_KEY` / `DATADOWNLOADER_API_KEY_HEADER`
- Purpose: Authentication for the downloader service.
- Values: **do not document actual values**; they must be supplied by the runtime environment.

### `DATADOWNLOADER_REQUEST_CLASS`
- Purpose: Optional label sent with every queued downloader request as `"request_class"` in the submit body, so a downloader can group or prioritize requests by kind of caller.
- Values: any short string (surrounding whitespace is trimmed). Unset or blank sends nothing and the submit body is unchanged.
- Default: unset.
- Where: `lumibot/tools/data_downloader_queue_client.py` (`_submit_request`).

### `DATADOWNLOADER_SKIP_LOCAL_START`
- Purpose: Prevents any local downloader/ThetaTerminal bootstrap logic from running (backtests must use the remote downloader in production workflows).

### `THETADATA_QUEUE_QUOTE_TIMEOUT`
- Purpose: Data Downloader wait timeout for `/history/quote` requests used in point-in-time option pricing.
- Values: seconds (float); set to `0` only if you intentionally want unbounded waits.
- Default: `300`.
- Notes: this is intentionally shorter than `THETADATA_QUEUE_HISTORY_TIMEOUT` so one stuck option quote fails visibly instead of making a backtest appear frozen for a full OHLC-history timeout window.

### `THETADATA_QUEUE_OPTION_OHLC_TIMEOUT`
- Purpose: Data Downloader wait timeout for `/option/history/ohlc` requests used by sparse option contract probes.
- Values: seconds (float); set to `0` only if you intentionally want unbounded waits.
- Default: `300`.
- Notes: stock/index history continues to use `THETADATA_QUEUE_HISTORY_TIMEOUT`; this only bounds option OHLC requests that can otherwise stall a backtest on one illiquid contract/day.

## ThetaData option chain building (performance)

These env vars are used by the ThetaData chain cache/builder in `lumibot/tools/thetadata_helper.py`.

### `THETADATA_CHAIN_DEFAULT_MAX_DAYS_OUT`
- Purpose: Bounds the default option-chain expiration window for equity underlyings to reduce strike-list fanout in cold caches/backtests.
- Values: integer days.
- Default: `730` (2 years).
- Notes: set to `0` to disable the default bound (fetch all expirations).

### `THETADATA_CHAIN_DEFAULT_MAX_DAYS_OUT_INDEX`
- Purpose: Same as `THETADATA_CHAIN_DEFAULT_MAX_DAYS_OUT`, but for index-like underlyings (SPX/NDX/VIX/etc) with dense expiration schedules.
- Values: integer days.
- Default: `180`.
- Notes: set to `0` to disable the default bound.

### `THETADATA_CHAIN_RECENT_FILE_TOLERANCE_DAYS`
- Purpose: Local chain cache file reuse window (equities) when no chain hints are in effect.
- Values: integer days.
- Default: `7`.

### `THETADATA_CHAIN_STRIKES_TIMEOUT`
- Purpose: Downloader wait timeout per strike-list request when building chains.
- Values: seconds (float).
- Default: `300`.

### `THETADATA_CHAIN_STRIKES_BATCH_SIZE`
- Purpose: Number of in-flight strike-list requests when building chains.
- Values: integer.
- Default: `0` (use queue client concurrency).

## ThetaData corporate action normalization (accuracy)

### `THETADATA_APPLY_CORPORATE_ACTIONS_INTRADAY`
- Purpose: Apply split/dividend adjustments to **intraday** frames (minute/second/hour) in backtests so:
  - intraday stock OHLC/quotes match **daily** split-adjusted prices, and
  - option-chain strike normalization (which uses split-adjusted daily reference prices) stays consistent.
- Values: truthy enables (`1`, `true`, `yes`); falsy disables (`0`, `false`).
- Default:
  - enabled when `IS_BACKTESTING` is truthy
  - disabled otherwise
- Pitfall: disabling can break options strike selection around splits (example: NVDA 2024-06-10 10:1 split).
- Where: `lumibot/tools/thetadata_helper.py` (`get_price_data`)

## Remote cache (S3)

### `LUMIBOT_CACHE_BACKEND` / `LUMIBOT_CACHE_MODE`
- Purpose: Enable remote cache mirroring.
- Common values:
  - `LUMIBOT_CACHE_BACKEND=s3`
  - `LUMIBOT_CACHE_MODE=readwrite` (or `readonly`)
- Tests: `tests/conftest.py` forces the remote cache off (backend `local`, mode `disabled`, bucket and keys blanked)
  and refuses to build a real S3 client, so no test can read or write a real bucket even when a local `.env`
  configures one. Tests that need a remote store inject a fake with `client_factory=`. A deliberate
  real-service integration run can opt out with `LUMIBOT_TEST_ALLOW_REAL_REMOTE_CACHE=1` (test runs only).
  Enforced by `tests/test_tests_never_touch_real_remote_store.py`.

### `LUMIBOT_CACHE_FOLDER`
- Purpose: Override the local cache folder (useful to simulate a fresh ECS task).
- Notes: This is read at import/startup time; changing it mid-run will not relocate already-created paths.

### `LUMIBOT_SHARED_BARS` / `LUMIBOT_SHARED_BARS_SCOPE` / `LUMIBOT_SHARED_BARS_SETTLE_MINUTES`
- Purpose: Control the broker-agnostic shared history cache (`lumibot/tools/shared_bar_cache.py`).
- `LUMIBOT_SHARED_BARS`: `true` (default) or `false`. The test suite sets `false` in `tests/conftest.py`;
  cache tests turn it back on and isolate their folder and remote store.
- `LUMIBOT_SHARED_BARS_SCOPE`: `credential` (default) or `provider`. Built-in adapters already share one
  cache per provider (and data tier) for every connection; `provider` additionally merges any custom
  scope a caller passes.
- `LUMIBOT_SHARED_BARS_SETTLE_MINUTES`: minutes after a bar ends before it is stored (default 15).
- `LUMIBOT_SHARED_BARS_UPLOAD_WORKERS`: background upload workers (default 8); one file's uploads stay in order on one worker.
- `LUMIBOT_SHARED_BARS_MEMORY_MB`: estimated megabytes of written partitions kept in memory (default 256), oldest dropped first.
  Separately, a partition this process already downloaded or wrote is read from local disk, not S3, when it covers the
  requested range; a coverage gap still falls through to S3.
- Design and invariants: `docs/SHARED_BAR_CACHE.md`.

### `LUMIBOT_CACHE_S3_BUCKET`, `LUMIBOT_CACHE_S3_PREFIX`, `LUMIBOT_CACHE_S3_REGION`
- Purpose: S3 target configuration.

### `LUMIBOT_CACHE_S3_VERSION`
- Purpose: Namespace/version the remote cache without deleting anything.
- Practical use: set a unique version to simulate a “cold S3” run safely.

### `LUMIBOT_CACHE_FALLBACK_S3_BUCKET`, `LUMIBOT_CACHE_FALLBACK_S3_PREFIX`, `LUMIBOT_CACHE_FALLBACK_S3_VERSION`, `LUMIBOT_CACHE_FALLBACK_MODE`
- Purpose: an optional second, **read-only** cache location. A cache read that misses the primary location (`LUMIBOT_CACHE_S3_*`) is retried at the same relative key in this one. Everything LumiBot downloads or computes is still written only to the primary location; the fallback is never written, overwritten or deleted.
- Defaults: the version is the primary version, and the mode is `readonly`. Set `LUMIBOT_CACHE_FALLBACK_MODE=off` to ignore the fallback settings (an isolated run).
- `LUMIBOT_CACHE_FALLBACK_MODE=prefer_larger`: when both locations hold the same key, the fallback copy is read if it is larger than the primary copy (a fuller copy of the same series, so the run does not download bars the fallback already has). Costs two size checks per key per run. Example: `LUMIBOT_CACHE_FALLBACK_MODE=prefer_larger`. Limits: size is the only test (no look inside the files); equal or smaller fallback copies and any failed size check keep the normal order; the fallback is still never written.
- Uses the same credentials and region as the primary location, so grant those credentials read-only access to the fallback location. If the fallback cannot be read (for example no permission), LumiBot logs one warning and carries on without it.
- Results: the run's cache telemetry has a `fallback_cache` layer, and the `[REMOTE_CACHE][SUMMARY]` line shows `fallback_hits` and `fallback_bytes`.

### `LUMIBOT_CACHE_S3_ACCESS_KEY_ID`, `LUMIBOT_CACHE_S3_SECRET_ACCESS_KEY`, `LUMIBOT_CACHE_S3_SESSION_TOKEN`
- Purpose: Credentials for S3 access when not using an instance/task role.
- Values: **never commit**.

For cache key layout and validation workflow, see `docs/remote_cache.md`.

## Portfolio listener

### `LISTENER_WRITE_URL`
- Purpose: Select the portfolio-listener write endpoint for live account updates.
- Values: An HTTPS URL controlled by the deployment environment.
- Default: `https://listener.lumiwealth.com/portfolio_events`.
- Custom or isolated deployments can set this endpoint explicitly; otherwise,
  runs rely on the default.

## Runtime telemetry (memory/health)

LumiBot can emit lightweight, vendor-neutral telemetry lines to stdout so you can debug OOMs in any environment
(Render, ECS, local Docker, etc.). Telemetry is **best-effort**: failures are swallowed and must never crash trading.

Each emission is a single JSON line prefixed with `LUMIBOT_TELEMETRY`.

### `LUMIBOT_TELEMETRY`
- Purpose: Enable/disable runtime telemetry emission.
- Values: truthy enables (`1`, `true`, `yes`); falsy disables (`0`, `false`).
- Default: enabled for live runs; disabled for backtests and pytest.

### `LUMIBOT_TELEMETRY_INTERVAL_SECONDS`
- Purpose: Base telemetry cadence.
- Values: seconds (float).
- Default: `300`.

### `LUMIBOT_TELEMETRY_DEEP`
- Purpose: Enable deep snapshot mode for diagnosing unknown memory sources.
- Values: truthy enables (`1`, `true`, `yes`); falsy disables.
- Default: disabled.
- Notes: Deep mode uses `tracemalloc` and only emits snapshots when memory is near OOM.

Notes:
- Burst mode (more frequent logs) turns on automatically above ~80% of container memory.
- Deep snapshots trigger above ~90% with a ~1 hour cooldown (these thresholds are fixed defaults today).

## AI agent fundamentals, memory, and notifications

BotSpot managed runtimes may inject `LUMIBOT_AI_GATEWAY_URL` and a short-lived
`LUMIBOT_AI_GATEWAY_TOKEN`. LumiBot uses these only when the selected Gemini,
OpenAI, Anthropic, or xAI model has no user-provided provider key. A BYOK key is
always authoritative, including when it is invalid, so provider failures never
silently consume BotSpot credits. The managed token renews through Node and is
bound to one deployment or backtest.

### `LUMIBOT_AI_GATEWAY_URL`
- Purpose: Base URL for the managed AI inference and capability-renewal gateway.
- Values: HTTPS URL supplied by the deployment runtime.
- Default: unset.
- Notes: Used only with a deployment-bound managed capability; it does not override BYOK.

### `LUMIBOT_AI_GATEWAY_TOKEN`
- Purpose: Short-lived deployment-bound capability for managed AI inference.
- Values: Opaque bearer token supplied and renewed by the deployment runtime.
- Default: unset.
- Notes: Never place a provider API key in this variable. A configured BYOK provider key remains authoritative.

### `LUMIBOT_MODEL_ALIASES`
- Purpose: Override or add AI model family aliases (`"gemini-pro"`, `"claude-opus"`, `"gpt"`).
- Values: JSON object of alias -> exact model id, e.g. `{"claude-opus": "anthropic/claude-opus-6-0"}`.
- Default: unset (built-in table in `lumibot/components/agents/model_aliases.py`).
- Notes: Overrides win over the built-in table and are sent as the exact id on every route. Malformed JSON raises. Public docs: `docsrc/agents_models.rst`.

### `LUMIBOT_SEC_USER_AGENT`
- Purpose: Contact-style SEC EDGAR user agent header.
- Values: Human-readable app/contact string.
- Default: LumiBot support contact.

### `LUMIBOT_SEC_CACHE_DIR`
- Purpose: Override the local SEC fundamentals and filing cache.
- Default: `~/.lumibot/cache/sec`.

### `LUMIBOT_SEC_METRICS_HISTORY`
- Purpose: Read stored daily fundamentals rows (`lumibot/fundamentals/metrics_history.py`) in `get_metrics_table` during backtests.
- Values: `1` (default) or `0` (emergency off).

### `FRED_API_KEY`
- Purpose: Required official FRED/ALFRED API key for macro data tools.
- Default: unset.
- Notes: Required for FRED macro data tools. Lumibot requests vintage observations with `realtime_start` and `realtime_end` for point-in-time backtests. Built-in FRED agent tools are not exposed during backtests without this key because Lumibot does not use revised public CSV fallbacks for macro data.

### `LUMIBOT_FRED_CACHE_DIR`
- Purpose: Override the local FRED macro data cache.
- Default: `~/.lumibot/cache/fred`.

### `LUMIBOT_MEMORY_DIR`
- Purpose: Override the local SQLite agent memory root.
- Default: `.lumibot/memory` under the current working directory.

### `LUMIBOT_AGENT_MEMORY_NOTE_MAX_CHARS`
- Purpose: Limit how much prior agent-run memory is injected back into the next agent prompt.
- Default: `2000`.
- Notes: Full run traces and artifacts are still written separately. This only compacts the lightweight runtime notes so repeated backtest iterations do not blow up the model context window.

### `LUMIBOT_AGENT_MAX_MODEL_CALLS`
- Purpose: Hard cap uncached agent model calls in a single strategy run.
- Default: unset.
- Notes: When set, Lumibot raises before making the next provider call once the cap is reached. This is intended for expensive AI backtests and smoke runs where accidental spend matters.

### `LUMIBOT_AGENT_MAX_RUN_ATTEMPTS`
- Purpose: Override the retry budget for a single agent model call.
- Default: `2` in backtests, `10` in live trading.
- Notes: Backtests default to a lower retry budget so a bad provider window does not multiply model spend across many simulated iterations.

### `TELEGRAM_BOT_TOKEN`
- Purpose: Telegram Bot API token for `self.notifications.configure_telegram()`.
- Values: Bot token from BotFather.

### `TELEGRAM_CHAT_ID`
- Purpose: Telegram chat/channel/user id for strategy notifications.
- Values: Telegram chat id.

## Schwab request pacing

- `SCHWAB_ORDER_POLL_SECONDS` (default 2, floor 1): order-status poll used while another program on the same Schwab login holds the one order stream (streamer code 12, or three sessions in a row shorter than 60 s). The stream is retried every 600 s (`Schwab._run_schwab_account_activity_async`).
- `SCHWAB_REQUESTS_PER_MINUTE` (default 100, `0` disables): per-process Schwab request budget, shared by the broker and data source through `lumibot/brokers/schwab_request_pacer.py`.
- `SCHWAB_ACCOUNT_SNAPSHOT_SECONDS` (default 1.0, `0` disables): one `get_account(POSITIONS)` answer shared by balances and positions within an iteration; dropped on every order/fill reconciliation, submit and cancel (`Schwab._account_with_positions`).
- `SCHWAB_ORDER_RESERVED_REQUESTS_PER_MINUTE` (default 20): headroom only order traffic may use.
- `SCHWAB_MARKET_DATA_MAX_WAIT_SECONDS` (default 2): market-data wait for budget before `RateLimitedError`.

## Quant platform extension

The independent `quant_lab` package requires `TRADING_MODE=paper`,
`ENABLE_LIVE_TRADING=false`, and `ALPACA_IS_PAPER=true`. Provider selection
requires `ALPACA_API_KEY`/`ALPACA_API_SECRET` or `DATABENTO_API_KEY`; offline
research permits missing keys. `LOG_LEVEL` defaults to `INFO`. Dotenv files
are explicit, and process variables take precedence. See
`quant_platform/FOUNDATION.md` for the full custom configuration contract.
