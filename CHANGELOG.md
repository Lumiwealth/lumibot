# Changelog

## 4.6.158 - Unreleased

## 4.6.157 - 2027-01-02

### Fixed
- **CCXT Read-Only Transient Retry & Live Order-List Burst Caching (`lumibot/brokers/broker.py`, `lumibot/brokers/ccxt.py`, `lumibot/strategies/strategy.py`, `lumibot/strategies/strategy_executor.py`):** Added bounded transient network/availability retries (`_call_ccxt_read_with_retry`: 2 retries / 3 total attempts with `0.5s`, `1.5s` exponential backoff, configurable via `LUMIBOT_CCXT_READ_MAX_RETRIES` and `LUMIBOT_CCXT_READ_RETRY_BACKOFF_SECONDS`) strictly on read-only CCXT account and open-order REST fetches (`_fetch_balance`, `_phemex_contract_accounts`, `_fetch_derivative_positions`, `_fetch_phemex_open_orders`, and `_fetch_open_orders_with_optional_trigger`) for `RequestTimeout`, `NetworkError`, `DDoSProtection`, and `ExchangeNotAvailable`, copying request `params` per attempt and counting every REST attempt in live `SpeedSummary` telemetry while never retrying mutating order calls (`create_order`, `cancel_order`, `edit_order`) or non-transient `ExchangeError` / authentication errors; added opt-in activity-epoch-, iteration-, and cache-invalidation-epoch-guarded live broad order-list burst caching on `Broker` (`DEFAULT_LIVE_ORDER_CACHE_TTL_SECONDS`, `LUMIBOT_LIVE_ORDER_CACHE_TTL` env override with `<= 0` global disable, `_invalidate_live_order_cache`, `_record_live_orders_refresh`, and mid-flight invalidation protection), opting `Ccxt` into a `5.0s` burst TTL (and stamping `sync_orders()` in `StrategyExecutor.sync_broker()`) while preserving `0.0s` defaults on non-opted-in brokers, Schwab `idle_read_skip_age`, derivative open-order scans, and immediate fresh reads on `max_age=0`, `broker_refresh_ttl_seconds=0`, targeted `identifiers`, `get_order()`, `refresh_orders(ttl_seconds=0)`, order mutations, WebSocket order/balance/disconnect events, scope changes, and new iterations.

## 4.6.156 - 2027-01-01

### Fixed
- **Live CCXT Position-Sync Burst Caching, Mid-Flight Invalidation & Request Telemetry (`lumibot/brokers/broker.py`, `lumibot/brokers/ccxt.py`, `lumibot/strategies/strategy.py`, `lumibot/strategies/strategy_executor.py`):** Added opt-in activity-epoch-, iteration-, and cache-invalidation-epoch-guarded live position refresh reuse on `Broker` (`DEFAULT_LIVE_POSITION_CACHE_TTL_SECONDS`, `LUMIBOT_LIVE_POSITION_CACHE_TTL` env override, `_begin_live_trading_iteration`, `_record_live_positions_refresh`, `_invalidate_live_position_cache`, and `_live_position_cache_epoch`) while keeping default `ttl=0.0` on non-opted-in brokers; opted `Ccxt` into a `5.0s` burst-reuse TTL and a deep-copied `1.0s` activity-guarded `_balance_snapshot` (`CCXT_BALANCE_SNAPSHOT_SECONDS`) shared across `sync_broker()` balance and position reads so multi-pair live scans calling `get_position()` / `get_positions()` across hundreds of assets no longer trigger hundreds of redundant `fetch_balance()` REST calls and continuous HTTP 429 rate-limit throttling; immediately invalidated cached positions and snapshots on every `submit_order`, `cancel_order`, `modify_order`, fill/trade event, `sync_orders` state change, WebSocket balance/order push, idle skip, or new trading iteration (preventing stale in-flight reads from poisoning the cache); always bypassed caches on explicit `max_age=0`, `broker_refresh_ttl_seconds=0`, `get_cash()`, `get_portfolio_value()`, or `LUMIBOT_LIVE_POSITION_CACHE_TTL=0`; and recorded real CCXT REST requests in live `SpeedSummary` telemetry so `requests.total` and `requests.per_minute` reflect actual exchange traffic.

## 4.6.155 - 2027-01-01

### Fixed
- **Sparse & Unlisted CCXT Crypto Pagination and Prefetch Speed (`lumibot/tools/ccxt_data_store.py`, `lumibot/backtesting/routed_backtesting.py`, `lumibot/backtesting/thetadata_backtesting_pandas.py`, `lumibot/backtesting/backtesting_broker.py`, `lumibot/entities/data.py`):** Advanced `next_start` by `page_span_ms` on bounded-window exchanges (`coinbase`, `coinbaseexchange`, `coinbaseadvanced`, `coinbaseinternational`, `phemex`) when `len(df) < loop_limit` so thinly traded pairs (such as `MINA/USD`) no longer exhaust `max_pages` and repeat full-window downloads per minute; tracked disjoint verified prefetch intervals per CCXT series so quiet leading/interior/trailing gaps reuse prefetched data without bridging unrequested gaps or relaxing unverified stale-cache checks; short-circuited unlisted CCXT pairs in `_download_ohlcv_shared` with an instance-local negative memo (never poisoning shared cache); and replaced the hardcoded `2026-01-01` date in `tests/test_schwab_cash_events.py` with a relative 30-day window.

## 4.6.154 - 2026-12-31

### Performance
- **Market Input Evidence Slice Fast-Path, Bounded Memory Spool & Prefix Eviction Fix (`lumibot/backtesting/market_input_evidence.py`, `lumibot/entities/data.py`, `lumibot/data_sources/pandas_data.py`, `lumibot/strategies/strategy.py`):** Added zero-DataFrame-slice `record_slice()` / `record_market_input_slice()` recording across both `Strategy.get_historical_prices()` and `self.indicators`, bounded in-memory spooling during `deferred_commits()` (auto-spilling to SQLite at `max_memory_spool_records` and streaming directly to CSV on finalize), weakref block-identity `_PLAIN_ARRAYS_CACHE` / `_SLICE_FRAME_META_CACHE`, pre-viewed bit-pattern overlap comparisons, incremental prefix SHA-256 maintenance on rolling-window appends, and fixed the `>4,096`-row `_SeenRows` prefix eviction bug when combining sliding-window history calls with full-history indicators, preserving 100% bit-identical CSVs, manifests, `frameSha256`, and `rowSha256`.
- **Zero-Slice Whole-Series Indicator Fast Path & Lightweight `IndicatorRow` (`lumibot/indicators/indicators.py`):** Added `_try_fast_whole_series_dispatch()`, cross-bar store context cursor advancement, lightweight array-backed `IndicatorRow._from_frame_row`, and cached timestep parsing while preserving all causality, quote/exchange disambiguation, prefetch freshness, and mutation/reload invariants.
- **Hot-Loop Broker, Futures Metadata, Entity & Executor Speedups (`lumibot/backtesting/backtesting_broker.py`, `lumibot/brokers/broker.py`, `lumibot/data_sources/pandas_data.py`, `lumibot/entities/asset.py`, `lumibot/entities/bars.py`, `lumibot/entities/order.py`, `lumibot/entities/position.py`, `lumibot/strategies/_strategy.py`, `lumibot/strategies/strategy_executor.py`):** Added revision-tracked O(1) `_sync_futures_contract_metadata()` fast-path, direct-dataline execution bar lookup and OHLCV-only quote skip in `BacktestingBroker._process_pending_orders_list()`, O(active) `Broker.cancel_open_orders()` preserving bracket-parent parity, fast `Asset.__eq__` / `Order.is_active()` / `Position.quantity` / `PandasData.find_asset_in_data_store()` lookups, and streamlined backtest `StrategyExecutor` iteration, queue-drain, dividend, and split checks.
- **Cold Startup, Deferred Report Prewarm & Tearsheet Speedups (`lumibot/strategies/_strategy.py`, `lumibot/strategies/strategy.py`, `lumibot/strategies/strategy_executor.py`, `lumibot/tools/report_speedups.py`, `lumibot/tools/indicators.py`, `lumibot/tools/shared_bar_cache.py`):** Deferred `lumibot.credentials` import when `IS_BACKTESTING` and `LUMIBOT_DISABLE_DOTENV` are set, deferred `request_report_prewarm()` until after `initialize()` with `wait_for_report_imports()` synchronization at every report/plot call site and a pure-Python `is_color_like()` fast path, switched interactive Matplotlib backends to headless `"Agg"` during tearsheet rendering when no figures are open, replaced `inspect.stack()` in `quantstats_lumi.utils._prepare_returns` with `sys._getframe(1)`, reused `quantstats_lumi.reports.metrics()` across `html()` and `metrics_json()`, and short-circuited empty `flush_shared_bar_writes()`.

### Fixed
- **Causal Intraday Execution, Source-Calendar Multi-Day & DST-Invariant OHLC Resampling, Wall-Clock Timeshifts & In-Place Mutation Cache Invalidation (`lumibot/backtesting/backtesting_broker.py`, `lumibot/entities/data.py`):** Enforced strictly causal missing-bar deferral for stocks, options, crypto, and futures (including regular-hours opens, simultaneous multi-asset fills, and mid-session gaps), filtered non-observed calendar-padded rows before resampling OHLCV candles with multi-empty-bucket lookback extension, anchored intraday and multi-day resamples consistently to the full feed origin across DST transitions and source calendars (excluding unclosed UTC daily bars and straddling offset-stamped intraday bars), aligned `timedelta` wall-clock timeshifts across row selection and completion cutoffs, and invalidated `_window_resample_cache` on in-place DataFrame edits under both pandas copy modes.
- **IBKR Continuous-Futures History Health, Unified Queue Signal Ranking, ThetaData HTTP 472 Compatibility & Currency-Isolated Conid Registry (`lumibot/tools/ibkr_helper.py`, `lumibot/tools/ibkr_history_health.py`, `lumibot/tools/data_downloader_queue_client.py`):** Classified confirmed expired leading continuous-futures roll prefixes separately from interior/trailing holes and provider outages, respected regular-hours (`include_after_hours=False`) session scope with zero unnecessary calendar scans, unified HTTP/queue signal priority (`429 > 5xx/408 > 401/403 > 404`) with scoped negation, structured RFC status-line prefix parsing, non-recursive bounded graph traversal, wrapper/inner positive-cache restriction enforcement (`deny`, `negative_only`, `explicit_no_data`), and preserved partner ThetaData HTTP 472 no-data compatibility and benign summary handling across terminal status and result polls, plus explicit currency propagation through roll selection, contract metadata, expired TWS lookup, legacy contaminated-registry quarantine, and per-key force-refresh epoch concurrency across memory, local `conids.json`, and remote registry publication.

## 4.6.153 - 2026-12-31

### Fixed
- **CCXT Multi-Asset Balance Valuation Batching, HTTP 429 Backoff & Bounded WebSocket Subscriptions (`lumibot/brokers/ccxt.py`, `lumibot/data_sources/ccxt_data.py`, `lumibot/trading_builtins/ccxt_stream.py`):** Batched multi-asset balance valuation via `fetch_tickers` (grouped by market type and chunked to 200 symbols) with a thread-safe 15-second valuation cache so accounts holding dozens or hundreds of crypto pairs no longer hammer per-symbol public ticker endpoints into HTTP 429 rate limits; added bounded exponential backoff retries on `RateLimitExceeded` for CCXT REST ticker reads; and bounded concurrent `CcxtStream` market-data subscriptions (`watch_ticker`, `watch_order_book`, `watch_trades`, `watch_ohlcv`) via bounded admission with immediate REST fallback (preserving private `watch_orders` / `watch_balance`) and staggered rate-limit reconnect backoff.
- **Bitunix Position Snapshot Diagnostics Redaction (`lumibot/brokers/bitunix.py`):** Redacted credentials, JWTs, auth schemes, and high-diversity tokens from bounded scalar position-snapshot error diagnostics.

## 4.6.152 - 2026-12-31

### Fixed
- **Live Order Fill Reconciliation, Per-Order Locking & Safe Rollback (`lumibot/brokers/broker.py`, `lumibot/brokers/alpaca.py`, `lumibot/brokers/ccxt.py`, `lumibot/strategies/strategy_executor.py`):** Serialized concurrent REST and WebSocket fill reconciliation per order using an instance-bound `RLock` (stable across mutable `order.identifier` replacements), finalized zero-delta and below-requested-quantity terminal fills cleanly with incremental `0.0` callback delta and atomic rollback (including cache invalidation on failure), prevented Alpaca WebSocket updates without a cumulative average price from distorting fill prices or double-recording late partial fills, and hardened CCXT closed-order fill inference without premature finalization.
- **Escaped & JSON-Quoted PEM Credential Normalization (`lumibot/tools/pem_utils.py`, `lumibot/credentials.py`, `lumibot/tools/ccxt_exchange_catalog.py`, `lumibot/data_sources/ccxt_data.py`, `lumibot/trading_builtins/ccxt_stream.py`, `lumibot/tools/kalshi_client.py`):** Added strict linear-time RFC 7468 PEM normalization (with strict Base64 padding validation and deferred startup imports) for single/multi-escaped `\n` and JSON-quoted `COINBASE_PRIVATE_KEY` and `KALSHI_PRIVATE_KEY` credentials while leaving malformed or non-PEM secrets untouched and preserving Kalshi's legacy preamble `\n` fallback.

## 4.6.151 - 2026-12-30

### Docs
- **Restore Above-the-Fold Free BotSpot MCP Callout (`README.md`, `README.<lang>.md`):** Restored the top-of-README `top_mcp_free` BotSpot MCP callout linking directly to `https://botspot.trade/agents` (Claude, Codex, and Antigravity first) and `#why-botspot-mcp` across `README.md` and all 8 localized `README.<lang>.md` summaries, deduplicated lower-card localized UTM tags to `readme_mcp_card_cta`, preserved the compact `$50` Weekly Competition link, and kept ThetaData (`BotSpot10`) prominently intact and #1 in market data providers. Added regression coverage in `tests/docs/test_readme_top_mcp_free.py` and `tests/docs/test_seo_and_destination_ab.py`.

## 4.6.149 - 2026-12-30

### Fixed
- **Continuous Futures Multiplier & `min_tick` Preservation Across Cache Hits and Order Fills (`lumibot/data_sources/pandas_data.py`, `lumibot/backtesting/interactive_brokers_rest_backtesting.py`, `lumibot/backtesting/routed_backtesting.py`, `lumibot/backtesting/backtesting_broker.py`):** Record resolved non-default futures `multiplier` and `min_tick` metadata on the data source and propagate it onto freshly recreated `Asset(..., CONT_FUTURE)` / `FUTURE` instances across all cache-hit lookup paths (`PandasData.find_asset_in_data_store`, `InteractiveBrokersRESTBacktesting` prefetch/fast-path/valuation/lookback extensions, `RoutedBacktestingPandas` `_DataFrameRoutingAdapter`/`_IbkrRoutingAdapter` fast-cover, prefetch, and range cache hits), `resolve_order_asset`, and `BacktestingBroker._submit_order` / `_process_futures_fill` without overwriting explicit caller-supplied non-default multipliers.

### Performance
- **AI Agent Sticky Loaded Skills & `preload_skills` (`lumibot/components/agents/manager.py`, `lumibot/components/agents/skills.py`):** Automatically remember trusted built-in/configured skills and reference files loaded during earlier bars of an `AgentHandle` (`sticky_skills=True`, bounded by deterministic skill/resource/character caps) and pin them into the static system-instruction prefix on subsequent bars (and optionally from Run 1 via `preload_skills`), keeping Run 1 unchanged while stabilizing `provider_prompt_cache_key` and eliminating redundant per-bar `load_skill` / `load_skill_resource` LLM round trips.
- **AI Agent Tool-Group Allowlist, Same-Bar History Fetch Reuse & Causal Indicator `tail` (`lumibot/components/agents/manager.py`, `lumibot/components/agents/builtins.py`, `lumibot/indicators/indicators.py`):** Added `include_tool_groups` allowlist scoping on `AgentManager.create(...)`, enabled same-timestamp backtest fetch reuse in `market_historical_prices` even when `table_name` is supplied (still registering each requested DuckDB table and never caching errored fetches), and added causal `tail` (`1..50`) support on `Indicators.calculate_tail`, `get_indicator`, and `get_indicators` so multi-bar/crossover checks complete in one tool call without lookahead.

## 4.6.148 - 2026-12-29

### Added
- **Alpaca Prediction Markets (Kalshi Event Contracts) Support (`lumibot/brokers/alpaca.py`, `lumibot/data_sources/alpaca_data.py`):** Added full broker and market-data support for Alpaca `event_contract` prediction markets:
  - Added `prediction_contract=["event_contract"]` to `Alpaca.ASSET_TYPE_MAP` and declared `prediction_contract` order capabilities (`limit` native; `market`, `stop`, `stop_limit`, `trailing_stop`, `bracket`, `oto`, `oco`, `multileg` unsupported).
  - Added direct raw REST order submission (`POST /v2/orders`) and replacement (`PATCH /v2/orders/{id}`) for `Asset.AssetType.PREDICTION_CONTRACT` with strict `event_outcome` (`"yes"`/`"no"`), whole-integer `qty`, 2-decimal `limit_price` in `[0.01, 0.99]`, allowed TIFs (`day`, `gtc`, `ioc`, `fok`, `gtd` with `expires_at`/`good_till_date`), idempotent `client_order_id` recovery, and `$0.01` IOC limit close orders.
  - Added seamless raw JSON REST fallbacks across `_pull_broker_positions`, `_pull_broker_position`, `_pull_broker_all_orders`, `_pull_broker_order`, `_modify_order`, `cancel_order`, and `do_polling` so mixed accounts holding `event_contract` alongside equities/options/crypto bypass `alpaca-py` Pydantic `AssetClass` validation errors cleanly.
  - Allowed `Asset.AssetType.PREDICTION_CONTRACT` in `AlpacaData`, added authenticated HTTPS REST helpers against `https://data.alpaca.markets/v1/event_contracts/*` (`categories`, `series`, `events`, `contracts`, `latest/quotes`, `latest/trades`, `latest/bars`, `bars`, `snapshots` with `exchange=kalshi`), accurate YES/NO quote, trade, and OHLC bar inversion, 24/7 calendar handling (skipping equity delay and NYSE calendar), and `search_markets`/`get_market_metadata`/`get_event`/`get_market_rules` matching `KalshiData`.

### Fixed
- **ThetaData Partner Documentation Restoration (`docsrc/faq.rst`, `llms.txt`, `docsrc/conf.py`):** Restored ThetaData and `BotSpot10` partner callouts across the FAQ, `llms.txt`, and Sphinx `llms_txt_summary`, and added regression coverage in `tests/test_perplexity_and_partner_docs.py`.

## 4.6.147 - 2026-12-28

### Fixed
- **AI Agent `get_indicators` Optional Request IDs & `requests_json` Schema (`lumibot/components/agents/builtins.py`):** Auto-generate deterministic, unique, bounded (`<= 128` char) string request IDs when an AI model omits `"id"` or passes `null` in `requests_json`, coerce integer request IDs to strings while still rejecting duplicate or invalid explicit IDs, fall back cleanly on `null` optional fields, and restore the compact `requests_json` item example in the `get_indicators` tool description (preventing Gemini and other models from tripping the per-tool circuit breaker).

## 4.6.146 - 2026-12-28

### Fixed
- **IBKR Delayed-Feed Cutoff Alignment, Cross-Provider Future End Clamping & Futures End-of-Run Valuation (`lumibot/backtesting/routed_backtesting.py`, `lumibot/backtesting/interactive_brokers_rest_backtesting.py`, `lumibot/data_sources/data_source_backtesting.py`, `lumibot/backtesting/alpaca_backtesting.py`):** Floor sub-minute future-clamped end dates cleanly in `DataSourceBacktesting`, clamp Alpaca full-window intraday backtests before Alpaca's 16-minute recent bar delay, floor IBKR `_end_at_feed_cutoff` to a completed minute boundary strictly before the forming cutoff minute without publishing inverted bounds, measure IBKR delayed-tail clamping against a fixed safe feed endpoint (order-independent), and guard futures `get_last_price` against sub-minute residue inside the latest bar (`[max_ts, max_ts + 1m)`) and narrow live delayed-feed tail lag without masking mid-run or historical missing-data gaps.
- **Kalshi REST Read Endpoint Split, HTTPS Auth Guard & Allowlisted HTTP 410 Retry (`lumibot/tools/kalshi_client.py`, `lumibot/backtesting/kalshi_backtesting.py`, `docs/KALSHI_ACCOUNT_CONNECTION.md`):** Route Kalshi REST `GET` reads to Kalshi's `-read` hosts (`external-api-read.demo.kalshi.co` / `external-api-read.kalshi.com`) while keeping writes on `external-api.*`, reject non-HTTPS URLs for authenticated requests, preserve production defaults when `READ_BASE_URL` overrides are empty/None, map explicit legacy `BASE_URL` values unless overridden, and retry `GET` HTTP `410` `read_endpoint_moved` once on the allowlisted HTTPS `-read` host.

## 4.6.145 - 2026-12-27

### Fixed
- **Dated Futures Expiration Settlement (`lumibot/backtesting/backtesting_broker.py`):** Cash-settle expired dated `FUTURE` positions at their final causal pre-expiry price, release locked margin and realize FIFO futures P&L with contract multiplier, cancel any remaining working orders on expired dated futures (with or without an open position), and trigger settlement across all backtesting data sources so expired dated contracts never stay open and trigger missing-valuation failures on subsequent dates.
- **CME Equity-Index National Day of Mourning Early Closes (`lumibot/tools/ibkr_helper.py`):** Clamp `"CME Globex Equity"` session closes to `09:30 ET` (`08:30 CT`) on U.S. National Days of Mourning (`2025-01-09` and `2018-12-05`) in `_futures_holiday_session_bounds` so `closed_futures_mark` and `_futures_minute_interior_gaps` recognize the `09:30 ET -> 18:00 ET` halt cleanly without flagging open-position valuations or false missing-data gaps.
- **IBKR Short Timestep Aliases & Timestep Duration Safety (`lumibot/tools/ibkr_helper.py`, `lumibot/data_sources/data_source_backtesting.py`, `lumibot/backtesting/perpetuals.py`):** Support short hour/minute/day aliases (`4h`, `4H`, `2h`, `8h`, `4hr`, `5m`, `15m`, `30m`, `60m`, `60M`, `2d`) in `_timestep_to_ibkr_bar` while rejecting zero/non-positive quantities, and fall back to `DataSource.convert_timestep_str_to_timedelta` when custom subclasses return `None` duration in perpetual mark/currency conversion helpers.

### Performance
- **Alpaca Options Speed & OOM Protection (`lumibot/backtesting/alpaca_backtesting.py`, `lumibot/backtesting/backtesting_broker.py`, `lumibot/tools/option_bar_bundle.py`, `lumibot/tools/alpaca_history.py`, `lumibot/tools/shared_bar_cache.py`):** Raised `OPTION_SCAN_DETECT_MISSES` to `3` to avoid false sibling-strike dumps on vertical spreads and condors, added `length=2` probing and 90-day chunked backfills for sparse minute options, added expired-option cache eviction (>5 days past expiry), converted `option_bar_bundle._MEMORY_CACHE` to a 64 MB byte-capped LRU, moved opportunistic bundle writes to an async uploader thread with `atexit` flush, and cut redundant remote cache 404 lookups with conditional `IfNoneMatch="*"` PUTs.
- **Universal Backtesting Hotpaths (`lumibot/tools/futures_roll.py`, `lumibot/backtesting/interactive_brokers_rest_backtesting.py`, `lumibot/data_sources/ccxt_backtesting_data.py`, `lumibot/tools/ccxt_data_store.py`, `lumibot/backtesting/routed_backtesting.py`, `lumibot/strategies/_strategy.py`, `lumibot/strategies/strategy_executor.py`, `lumibot/tools/indicators.py`, `lumibot/backtesting/market_input_evidence.py`):** Clamped IBKR dated-future prefetches to contract roll dates while `current_dt < roll_dt`, replaced O(N^2) CCXT bar slicing with O(log N) `searchsorted` + `.iloc`, bisected cached run-window funding events and prefetched perpetual mark candles, memoized once-per-day dividend/split checks and Alpaca trading times, cached unchanged `_trace_stats` position snapshots, vectorized `plot_indicators` hover formatting, and upgraded `MarketInputEvidence._SeenRows` to amortized in-place buffers.

## 4.6.144 - 2026-12-26

### Fixed
- **Interactive Brokers Legacy Broker (`lumibot/brokers/interactive_brokers.py`):** Fixed bracket exit legs copying parent entry prices instead of target/stop prices, fixed stop-only OTO orders sending a limit exit instead of a stop (`STP`), fixed account positions value duplicating net liquidation instead of `net_liquidation - cash`, fixed single-position lookup indexing a `list` as a DataFrame, and guarded `get_tick` timeout snapshots against `None` indexing.
- **Bitunix & Tradovate Brokers (`lumibot/brokers/bitunix.py`, `lumibot/data_sources/bitunix_data.py`, `lumibot/brokers/tradovate.py`):** Fail loudly with `LumibotBrokerAPIError` when Bitunix account balance queries return `None`/errors instead of fabricating zero balances; stop returning another symbol's ticker on Bitunix quotes; force token renewal on HTTP 401 in Tradovate instead of retrying with the rejected token.
- **Databento Backtesting & Helpers (`lumibot/data_sources/databento_data_pandas.py`, `lumibot/backtesting/databento_backtesting_polars.py`, `lumibot/backtesting/databento_backtesting_pandas.py`, `lumibot/tools/databento_helper.py`, `lumibot/tools/databento_helper_polars.py`):** Fixed look-ahead fallback returning future bars and local-vs-UTC 5-hour cutoff shift in `DataBentoDataPandas.get_historical_prices`, fixed `UnboundLocalError` on `reference_date=None` in `DataBentoClient.get_instrument_definition` and on pandas `Data` in `DataBentoDataBacktestingPolars._pull_source_symbol_bars`, fixed tuple-asset logging crashes in `get_last_price`, and restored UTC `DatetimeIndex` detection in Polars parquet cache loading and `range_result['end']` parsing.
- **Backtesting Broker & ThetaData (`lumibot/backtesting/backtesting_broker.py`, `lumibot/tools/thetadata_helper.py`, `lumibot/backtesting/thetadata_backtesting_pandas.py`):** Fixed futures margin root-symbol parsing (`ESH4` -> `ES`), fixed `_pull_broker_positions` (`SafeList.get_list()`) and `_pull_broker_order` (`order.identifier`), eliminated infinite retry loop on empty non-JSON HTTP 200 in `thetadata_helper.get_request`, fixed `_coerce_date` `datetime`/`date` precedence and date-only `_validate_cache_frame`, and fixed mis-indented non-option fast-reuse `else:` block in `ThetaDataBacktestingPandas`.
- **Core Data Sources, Strategy Engine, Indicators & Utilities (`lumibot/data_sources/data_source.py`, `lumibot/data_sources/pandas_data.py`, `lumibot/data_sources/yahoo_data.py`, `lumibot/tools/ibkr_helper.py`, `lumibot/strategies/_strategy.py`, `lumibot/_lazy_imports.py`, `lumibot/indicators/indicators.py`, `lumibot/tools/polygon_helper.py`, `lumibot/tools/black_scholes.py`, `lumibot/trading_builtins/safe_list.py`, `lumibot/entities/position.py`, `lumibot/tools/helpers.py`, `lumibot/tools/projectx_helpers.py`):** Fixed `DataSource.get_strikes` loop-variable shadowing dropping CALL strikes, `PandasData.get_last_price` returning non-numeric strings verbatim, `YahooData.get_historical_prices` passing invalid `asset_type='futures'`, `ibkr_helper._lookup_conid_future` picking malformed expiration dates over valid dates, `_Strategy.run_backtest` dict/None crashes and Discord summary logging `AttributeError`, `LazyLogger`/`LazyStrategyLogger` `deepcopy` recursion, `Indicators.calculate_window` naive-index `ValueError` ordering, `polygon_helper.get_trading_dates` `datetime.date` handling, `GK.putRhoF` init typo, `SafeList.remove_all` mutation during iteration, `Position.hold` deleter clearing `_available`, `ComparaisonMixin.__le__` inverted operator, and `_projectx_firm_display_name` mixed-case handling.
- **Converted All 14 Strict `xfail` Defect Regressions to Normal Passing Tests** and added dedicated regression coverage in `tests/test_cov_production_bugfixes_46144.py`.

## 4.6.143 - 2026-12-26

### Added
- **Comprehensive Library Test Coverage Expansion (`96.52%` combined line+branch coverage):** Added 53 deterministic, offline unit test suites (`1,348` new passing tests plus `7` strict `xfail` defect reproducers) covering every LumiBot subsystem, lifting full-suite combined line+branch coverage from `74.06%` to **`96.52%`** (`97.55%` line, `93.98%` branch) with every package directory at or above `94.5%`.
- **Automated Sharded CI Coverage Aggregation & Badge Publishing (`.github/workflows/cicd.yaml`, `scripts/generate_coverage_badge.py`, `setup.cfg`):** Restored per-shard coverage collection across all 6 unit shards and 4 backtest shards, added a `coverage` job that combines shards with `coverage combine`, enforces `fail_under = 90` in `setup.cfg`, and automatically publishes the updated flat SVG badge to the `badge` branch using a zero-dependency in-repo generator (replacing the retired external badge action).

### Fixed
- **Coverage Instrumentation Compatibility (`tests/backtest/test_agent_long_run_memory.py`):** Pause active `coverage.py` tracing strictly around the `tracemalloc` retention window so memory-leak assertions measure LumiBot allocations accurately under `pytest --cov`.
- **README Partner Link UTM Tracking (`README.md`, `README.*.md`):** Added distinct `utm_source`/`utm_medium`/`utm_campaign`/`utm_content` parameters to the `botspot.trade/partners/apply` and `botspot.trade/data-providers` links in `README.md` and synced localized README checksums.

## 4.6.142 - 2026-12-23

### Fixed
- **FLOSS/Fund Manifest Schema Compliance (`funding.json`):** Shortened `plans[adapters-and-evals].description` and `projects[lumibot].description` below the 500-character FLOSS/Fund directory limit so `https://lumibot.lumiwealth.com/funding.json` validates cleanly.

### Changed
- **Live Partner Referral Links (`docsrc/brokers.tradier.rst`, `docsrc/faq.rst`, `README.md`, `docsrc/index.rst`):** Replaced bare `tradier.com` links with the live LumiWealth Tradier partner URL (`https://trade.tradier.com/lumiwealth/`) with clear affiliate disclosure, added UTM tracking tags to EODHD partner links (`utm_source=github` / `utm_source=lumibot_docs`), and refreshed localized README entry-source checksums.

## 4.6.141 - 2026-12-23

### Changed
- **Zero-Friction Partner Onboarding & Market Data Placement (`README.md`, `docsrc/index.rst`, `docsrc/partner_connectors.rst`, `docsrc/PARTNERSHIPS.rst`, `docsrc/backtesting.thetadata.rst`):** Promoted **Become a Partner** to top-level navigation across LumiBot docs and GitHub README linking directly to the 30-second zero-CAPTCHA form at `https://botspot.trade/partners/apply` (no GitHub PR required), added a prominent **Recommended Market Data Providers** section below the Python quickstart (#1 ThetaData `BotSpot10`, MarketData.app, FMP, and EODHD), fixed `BotSpot10` RST backtick formatting on the ThetaData docs page, and synced all 8 localized README entry-source checksums.

## 4.6.140 - 2026-12-22

### Fixed
- **Alpaca Option Greeks Injected-Client Auth (`AlpacaData.query_greeks`):** Reuse `self._get_option_client()` inside `query_greeks()` instead of constructing a raw `OptionHistoricalDataClient(self.api_key, self.api_secret)`, so caller-injected option clients (such as managed paper connections without direct API keys) fetch Alpaca option Greeks cleanly instead of failing with `ValueError: You must supply a method of authentication`.

## 4.6.139 - 2026-12-21

### Added
- **Perplexity Integration Attribution Header (`PerplexityHelper`, PR #1416):** Send `"X-Pplx-Integration": "lumibot"` on `PerplexityHelper` requests so Perplexity can attribute LumiBot traffic.
- **Partner Connectors Guide (`docsrc/partner_connectors.rst`, `docsrc/index.rst`, `docsrc/brokers.rst`, `docsrc/PARTNERSHIPS.rst`):** Added a public onboarding guide for broker, market-data, and AI providers looking to contribute opt-in `extras_require` connectors and partner with LumiBot.
- **README Legal & Competition Disclosures (`README.md`, `README.*.md`, PR #1406):** Added competition Official Rules eligibility/sponsor notices, GNU GPL v3 license notice, and CFTC Rule 4.41 hypothetical performance disclosures across the English README and all 8 localized README translations while preserving active market-data partner links (ThetaData `BotSpot10`, MarketData.app, and EODHD) and refreshed entry-source hashes.

### Changed
- **ThetaData Partner Documentation & Polygon Partner Messages (`docsrc/backtesting.thetadata.rst`, `docsrc/index.rst`, `lumibot/backtesting/polygon_backtesting.py`, `lumibot/data_sources/polygon_data_polars.py`, `lumibot/tools/polygon_helper.py`):** Removed retired legacy-provider deprecation warnings from ThetaData docs, restored active ThetaData `BotSpot10` 10% first-order discount guidance, and removed retired unpaid Polygon `LUMI10` / `utm_campaign=lumi10` strings from Polygon runtime messages.
- **QuantStats Dependency Floor (`setup.py`, `requirements.txt`):** Bumped `quantstats-lumi>=1.1.7,<1.2.0` to align with the released `quantstats-lumi` 1.1.7 package.

### Fixed
- **ProjectX Live Contract Lookup Fallback & Account Diagnostics (`ProjectXData`, `ProjectXClient`, `lumibot/tools/projectx_helpers.py`, PR #1390):** Fall back from `live=False` to `live=True` contract lookup when the default feed returns empty, propagate cached per-contract `live` flags across `get_bars_from_datetime()` and `get_historical_data()`, raise `ProjectXAccountInactiveError` when an account is inactive or missing live data subscriptions, enforce finite `15.0s` HTTP timeouts on `account_search()` and `contract_search()`, sanitize account debug logs, and guard subclasses that omit `self.config`.
- **Public Documentation Search & Sidebar Navigation (`docsrc/_html/docs_nav_fix.js`, `docsrc/_html/custom.css`, `docsrc/conf.py`, PR #1214):** Hardened Sphinx Furo search result highlighting and sidebar anchor navigation.

## 4.6.138 - 2026-12-21

### Fixed
- **Tearsheet HTML Two-Decimal Total Return (`create_tearsheet`, `lumibot/tools/indicators.py`):** Refine QuantStats's whole-percent rounded `Total Return` (`"40%"` / `"2%"`) to two decimals (`"39.93%"` / `"1.67%"`) inside `tearsheet.html` (both the summary KPI tile and the metrics table row) using `_total_return_with_two_decimals`, keeping `tearsheet.html`, `tearsheet.csv`, and `tearsheet_metrics.json` in exact agreement.
- **Alpaca Stock/Option/Crypto Quote & Bars Transient SSL/Timeout Retry, Default HTTP Timeout, and Thread-Isolated Sessions (`AlpacaData`):** Extend bounded transient TLS/EOF/timeout retry (`SSLEOFError`, `UNEXPECTED_EOF_WHILE_READING`, `ReadTimeout`, `ConnectionError`, `RemoteDisconnected`) across all read-only Alpaca market-data paths (`get_quote()` for stocks, options, and crypto, `get_quotes()` batch options, `get_bars()`, `get_historical_prices()`, `get_chains()`, `get_chain_full_info()`, and `query_greeks()`) while failing fast on auth errors, `InvalidBars`, and permanent TLS certificate errors; apply a default `(10.0, 30.0)` HTTP timeout on adapter-owned `alpaca-py` sessions so half-open sockets do not stall indefinitely; and isolate adapter-owned sessions per worker thread with clean session closure on retry/reauth while preserving caller-injected clients.

## 4.6.137 - 2026-12-21

### Fixed
- **Schwab Option Quote Greeks Normalization (`SchwabData._quote_from_response`):** Expose finite Schwab option Greeks (`delta`, `gamma`, `theta`, `vega`, `rho`, and `implied_volatility` from `volatility`, filtering Schwab's `-999` sentinel values and never mutating caller payloads) on `Quote.raw_data["greeks"]` for both `get_quotes()` and `get_quote()` so callers and option-chain consumers reuse the Greeks Schwab already returns in its quote response instead of issuing redundant per-contract Greeks requests.
- **Thread-Safe Yahoo Pickle Cache & Live `^IRX` Risk-Free-Rate Caching (`YahooHelper`):** Guard Yahoo pickle memory/disk caches with a reentrant lock, write cache files atomically via temporary file + `os.replace()` so multi-threaded option scanners never hit `EOFError`/`FileNotFoundError` corruption, and add a thread-safe 15-minute TTL cache (with last-good fallback on transient empty responses) for live `get_risk_free_rate()` calls.
- **Alpaca Option Snapshot & Chain Transient SSL Retry (`AlpacaData`):** Add bounded retry with short backoff and fresh option client rebuild on transient TLS/connection EOF errors (`SSLEOFError`, `UNEXPECTED_EOF_WHILE_READING`, `ConnectionError`, `RemoteDisconnected`) across `get_chains()`, `get_chain_full_info()`, and `query_greeks()` while failing fast on non-transient/auth errors.

## 4.6.136 - 2026-12-20

### Fixed
- **Black-Scholes ITM Put IV Bounds, 0DTE Expiration Payoffs/Greeks & Safe Model Lookup (`lumibot/tools/black_scholes.py`):** Replaced undiscounted strike bounds with discounted European strike bounds (`K * exp(-rT)`) in `_implied_volatility_bs`, `implied_volatility_bs_many`, and `impliedVolatility` so ITM puts with positive risk-free rates no longer collapse to `IV=0.001%` / `Delta=-1.0`; fixed `if self.strikePrice == 0` / `else` control flow in `BS`, `GK`, and `Me` (`_price`, `_delta`, `_delta2`) so 0DTE and zero-vol payoffs/deltas are no longer overwritten by `0.5 * (S - K)`; returned finite `0.0` theta/gamma on expired/zero-vol options in `BS`, `GK`, and `Me`; and replaced `eval(className)` with an explicit allowlist lookup.
- **Alpaca Order Submission Idempotency & 504 Recovery (`Alpaca._submit_order`, `Alpaca._submit_multileg_order`):** Attach a unique `client_order_id` (<=48 chars; rejecting oversized caller IDs instead of truncating and storing generated IDs on the `Order` instance without mutating shared `custom_params`) before submitting single-leg and multi-leg orders so `alpaca-py` HTTP 504 retries cannot create duplicate live orders, and reconcile ambiguous submit errors (skipping definite 4xx client rejections and verifying broker order intent before attaching) via `get_order_by_client_id`.
- **Inverse Perpetual Base-Unit Average Entry Price (`PerpetualLedger.sync_position`, PR #1420):** Use arithmetic weighted mean for inverse perpetuals with `quantity_unit="base"` and harmonic mean only for `quantity_unit="contracts"` so `avg_fill_price` reconciles with `ContractSpec.pnl`.
- **SEC Point-In-Time Date-Only Filing Gating (`SECFundamentals`, PR #1209):** Apply next-calendar-day availability (`09:30 ET`) using consistent New York timezone conventions for naive `as_of` values across `get_filings`, `get_filing_document`, `_filter_submissions_as_of`, and `_filter_company_facts_as_of` to prevent same-day after-close lookahead.
- **Live Trading Session Crash & Early-Return Backoff (`StrategyExecutor.run`, `_run_trading_session`, PR #1177 / #1145):** Wait interruptibly on `stop_event.wait(1)` after live session exceptions and early `_setup_market_session` returns so persistent outages cannot spin the executor loop at 100% CPU.
- **Tearsheet Benchmark Column Label (`create_tearsheet`, PR #1014):** Rename the captured benchmark `Series` to `str(benchmark_asset)` instead of mutating a throwaway column accessor so QuantStats displays the actual symbol instead of `BENCHMARK`.
- **Yahoo `auto_adjust` OHLC Preservation & Batch Helper (`YahooHelper`, PR #1149 / #992):** Pass `auto_adjust` through to `yfinance`, separate adjusted vs. unadjusted caches, preserve modern `yfinance` adjusted OHLC columns in `format_df`, guard `None` frames in batch helpers, and remove the duplicate recursive `get_symbols_data` definition.
- **Legacy IB Gateway Tick Fallback & Order Duration Propagation (`InteractiveBrokers`, `Order`, `BacktestingBroker`, PR #1156 / #554 / #576):** Fix `IBWrapper.tickPrice` (`tickType == 9`) to check `self.price is None` (and ignore IB's `-1` unavailable-last sentinel) instead of `self.tick is None`, apply `time_in_force`/`good_till_date` (serializing aware and NY-localized naive deadlines with explicit `UTC` suffix) to every leg of legacy IB bracket/OTO/OCO/multileg orders, propagate parent `time_in_force`/`good_till_date` to auto-generated advanced child orders, and normalize naive `good_till_date` values before backtest GTD expiry checks.
- **Bars Indexing, Backtest Registration/Execution Waits, Broker Timezone, CCXT Margin & Discord Summary (PRs #962, #806, #785 / Issues #764, #247, #915, #788):** Use backend-safe last-row access (`.iloc[-1]` for pandas, `[-1]` for Polars) in `Bars.get_last_price`/`get_last_dividend`/`get_last_stock_split`, skip blocking `wait_for_order_registration`, `wait_for_orders_registration`, `wait_for_order_execution`, and `wait_for_orders_execution` waits on `BacktestingBroker`, pass UTC-aware `datetime.now(timezone.utc)` in `Broker.get_time_to_open`, use `api.id` and restrict `MARGIN_TRADE` to KuCoin in `Ccxt._pull_broker_all_orders`, allow 5-minute jitter on 24h Discord account summaries, deduplicate fast `StrEnum` in `lumibot.tools.types`, and bump `semver` in `integrations/metamask/package-lock.json` (PR #1409).
- **Alpaca Portfolio History (`Alpaca.get_historical_account_value`, `Alpaca.ACCOUNT_HISTORY_RESOLUTIONS`):** Migrated `get_historical_account_value()` from legacy `alpaca-trade-api` keyword arguments (`period=`, `timeframe=`, `extended_hours=`) and `.df` attribute access to `alpaca-py`'s `GetPortfolioHistoryRequest` and `PortfolioHistory` model, returning UTC-timezone-aware `DatetimeIndex` DataFrames (`equity`, `profit_loss`, `profit_loss_pct`) for `"minute"`, `"hour"`, and `"day"` resolutions while safely handling empty/`None`/raw-dict responses and preserving backward compatibility with legacy mocks.

## 4.6.135 - 2026-12-19

### Added
- **FLOSS/fund Funding Manifest (`funding.json`, `.well-known/funding-manifest-urls`, `docsrc/conf.py`):** Published a `funding.json` v1.0.0 schema-validated manifest and `.well-known/funding-manifest-urls` ownership proof at `https://lumibot.lumiwealth.com/funding.json` (consolidating PR #1166).
- **Recommended Market Data Providers in `README.md`:** Restored the ThetaData (`BotSpot10` 10% first-order discount) native backtesting callout and added disclosed partner links for MarketData.app and EODHD REST APIs, with refreshed localized README source hashes.

### Fixed
- **IBKR Multi-Venue Futures Exchange Parsing (`ibkr_secdef.select_futures_exchange_from_secdef_search_payload`, `ibkr_helper._resolve_futures_exchange`):** Split semicolon/comma-delimited exchange strings returned by IBKR `secdef/search` (such as `"CME;ICEUS"` for `6A`/`AUD` and `6B`/`GBP`) into individual venues before scoring, while rejecting stale cached multi-venue entries so preferred US venues (`CME`, `CBOT`, `COMEX`, `NYMEX`) resolve cleanly and ambiguous US ties still raise `IbkrFuturesExchangeAmbiguousError`.
- **IBKR CME Crypto Futures Root Aliases (`ibkr_helper.IBKR_FUTURES_ROOT_ALIASES`):** Mapped Globex symbols `"BTC"` -> `"BRR"` and `"ETH"` -> `"ETHUSDRR"` so full-size CME Bitcoin and Ether continuous/explicit futures resolve IBKR conids cleanly while keeping registry keys under the strategy's symbol.
- **Prior-Month & Holiday-Shifted Expired Futures TWS Lookup (`ibkr_helper._lookup_conid_future_tws`):** Extended exact-date (`YYYYMMDD`) TWS lookup to all prior-month-expiry roots (`NG`, `MNG`, `CL`, `MCL`, `HO`, `RB`, `MHG`) and added a strict fail-closed last-trade-month (`YYYYMM`) fallback when a holiday shifts the real last trade date by 1 to 3 days (e.g., Memorial Day shifting `CLM26` from `2026-05-20` to `2026-05-19`), ignoring only TWS's preceding-month delivery alias while rejecting ambiguous or unrelated contracts.
- **Nikkei 225 (`NKD`) Continuous Futures Roll Rule (`futures_roll.ROLL_RULES`):** Added the `second_friday` expiration anchor and CME quarterly roll rule for `NKD` so continuous Nikkei 225 series roll ahead of the second Friday expiry instead of falling back to third Friday and missing expiry sessions.
- **Agriculture & Livestock Futures Daily Holiday Coverage (`ibkr_helper._FUTURES_HOLIDAY_CALENDAR_BY_ROOT`, `_get_futures_daily_bars`):** Expanded product holiday calendars across Agriculture/Livestock (`ZC`, `ZS`, `ZW`, `ZL`, `ZM`, `HE`, `LE` -> `CME_Agriculture`), Treasuries (`ZB`, `ZN`, `ZF`, `ZT`, `TN`, `UB` -> `CME_Bond`), FX (`6E`, `6J`, `6A`, `6B`, `6C`, `6N`, `6S`, `6M` -> `CMEGlobex_FX`), Crypto (`BTC`, `ETH`, `MBT`, `MET`, `BRR`, `ETHUSDRR`), and `NKD`, filtering `CME_Agriculture`-closed US holidays (MLK Day, Presidents Day, Memorial Day, Juneteenth, July 4, Labor Day, Thanksgiving) out of daily expected sessions so complete agriculture/livestock series are no longer falsely marked `missing_futures_daily_sessions`.

## 4.6.134 - 2026-12-18

### Fixed
- **Live Position Sync Null-Safety (`Broker.sync_positions`, `Broker._same_position`):** Guarded `None` entries returned by `_pull_positions` inside the stale-position pruning loop and `_same_position`, fixing an `AttributeError: 'NoneType' object has no attribute 'asset'` crash whenever a live broker adapter yields an unparseable/`None` position alongside open positions.
- **Live Missing-Order Age Timezone Bug (`Broker.sync_orders`):** Fixed UTC-aware `order.created_at` age calculation that previously stripped `tzinfo` without converting to local time (causing missing live orders on US-Eastern/west-of-UTC hosts to appear negative-aged and skip broker reconciliation for up to 5 hours).
- **Live Trade-Event Validation & Foreign Error Isolation (`Broker._process_trade_event`, `Broker.submit_order`, `Public._refuse_unsupported_order`):** Extended `price`/`filled_quantity` validation to live broker status aliases (e.g., `"filled"`, `"partially_filled"`), caught `TypeError` alongside `ValueError` during `price` coercion, evaluated order ownership before tracking `ERROR_ORDER` events so unknown foreign rejections on shared live accounts never reach `on_error_order` or pollute `_error_orders`, and marked locally submitted/refused orders with local ownership so custom `Order.tag` values still receive refusal callbacks.
- **Live Cloud Telemetry Sanitization & Null-Safety (`_Strategy._send_update_to_cloud`):** Replaced all non-finite floats (`NaN`, `+inf`, `-inf`) recursively across dicts, lists, and tuples with JSON `null` so listeners never reject payloads with HTTP 400 on bare `Infinity`, guarded optional `pos.symbol` in debug logging so missing attributes never drop the positions snapshot, and skipped `None` order/position entries before `to_dict()`.
- **Live Lifecycle Hook `None` Market-Hours Safety (`StrategyExecutor._handle_lifecycle_methods`):** Guarded `None` return values from `broker.market_open_time()` and `broker.market_close_time()` (e.g., 24/7 crypto markets or holiday calendars) against `TypeError` on `timedelta` arithmetic.

### Added
- **Live Cloud Telemetry, Broker Sync & Trade-Event Coverage Suite (`tests/test_live_cloud_sync_and_trade_event_coverage.py`):** Added 11 deep live-path and live/backtest parity tests, raising statement coverage across 33 live-critical methods (`1,021` executable statements across `_strategy.py`, `strategy_executor.py`, and `broker.py`) to **94.5%** (`965/1,021`).

## 4.6.133 - 2026-12-18

### Fixed
- **Live Discord Messaging & Account Summary Resilience (`_Strategy.send_discord_message`, `send_spark_chart_to_discord`, `send_result_text_to_discord`, `send_account_summary_to_discord`, `calculate_returns`):**
  - Added a bounded `timeout=10` and exception isolation to `send_discord_message` and `send_account_summary_to_discord` so Discord transport failures or timeouts can never hang or crash a live trading iteration, while logging only the exception class name so webhook URLs/tokens are never exposed in logs.
  - Fixed `send_result_text_to_discord` `TypeError` crashes when live broker position quantities are `Decimal` or `portfolio_value` is `None`, and guarded `None` positions/assets.
  - Fixed `send_spark_chart_to_discord` `KeyError` (missing `"cash"` column), `IndexError` (empty frame after `dropna`), `ZeroDivisionError` (`portfolio_value_start == 0`), `TypeError` (`None`/`Decimal` portfolio values), and matplotlib figure memory leaks (`plt.close(fig)` in `finally`).
  - Fixed `calculate_returns` `ZeroDivisionError` on zero inception portfolio value (including fresh database tables initialized with `0.0`), `KeyError` on missing `"id"` column, and `TypeError` on `None`/`Decimal`/`NaN` balances across 24h, 7d, 30d, and since-inception windows.
- **Live `StrategyExecutor` Sync, Trigger, Cloud Telemetry & Exit Hardening (`sync_broker`, `calculate_strategy_trigger`, `gracefully_exit`, `_run_trading_session`):**
  - Fixed `sync_broker` `TypeError` when a live broker returns `None` for `cash_balance` or `portfolio_value` (preserving prior known balances and formatting `"N/A"` safely in debug logs).
  - Fixed `calculate_strategy_trigger` `ValueError` when market open time has `second >= 55` by applying `timedelta(seconds=5)` rollover before constructing `CronTrigger`.
  - Hardened `gracefully_exit` so broker disconnect errors never prevent `check_queue` thread shutdown or `backup_variables_to_db()`, and isolated periodic `send_update_to_cloud()` errors in the live main loop.
- **Live Broker Order & Option Lifecycle Null-Safety (`Broker._process_partially_filled_order`, `_process_option_lifecycle_event`, `_on_new_order`, `_on_canceled_order`):**
  - Guarded `order.asset` in `_process_partially_filled_order` (matching `_process_filled_order`) and `_process_option_lifecycle_event` (`CASH_SETTLED`, `ASSIGNED`, `EXERCISED`, `EXPIRED_OPTION`), and normalized `getattr(subscriber, "name", None)` in `_on_new_order` and `_on_canceled_order` (matching fill callbacks).

### Added
- **Live-Only Lifecycle & Event Coverage Test Suite (`tests/test_live_only_lifecycle_and_event_coverage.py`):** Added 31 unit tests exercising live-only (`IS_BACKTESTING_BROKER=False`) Discord reporting, `calculate_returns`, `sync_broker`, `calculate_strategy_trigger`, `gracefully_exit`, broker option lifecycle/partial/full fill processing, foreign-order isolation, and an all-order-class (`SIMPLE`, `MULTILEG`, `BRACKET`, `OCO`, `OTO`) event matrix, raising statement coverage across those 25 live-path methods from 41.1% to 89.9%.

## 4.6.132 - 2026-12-18

### Fixed
- **Live Multileg Fill Notification Crash (`StrategyExecutor._on_filled_order`):** Fixed an unhandled `AttributeError: 'NoneType' object has no attribute 'asset'` crash on live `Order.OrderClass.MULTILEG` fills where `Broker._process_filled_order` intentionally passes `position=None` because legs map to multiple positions. Live fill notifications now fall back cleanly to `order.asset` / multileg leg count, apply the option multiplier from option child legs when the multileg parent asset is the underlying stock, safely handle `None`/`Decimal` price, quantity, multiplier, and side values, and isolate notification formatting or Discord delivery errors so they can never crash a live strategy or skip `_filled_order_callback`.
- **Multileg `SMART_LIMIT` Submission Log (`OptionsHelper.execute_orders`):** Logged `"Submitting multileg SMART_LIMIT orders."` instead of `"Submitting orders without a limit price."` when orders already carry `smart_limit` without a `limit_type` argument.
- **Bitunix Transport Resilience & Fill-Price Parsing (`BitUnixClient._request`, `Bitunix._parse_broker_order`):** Bounded retries (up to 2 retries / 3 attempts with `0.2s`, `0.5s` backoff, stale TLS session reset, and fresh nonce/timestamp re-signing) for idempotent `GET` requests on transient `SSLError`, `ConnectionError`, and `Timeout` failures while strictly never retrying `POST`/mutating requests; guarded `_parse_broker_order` against `"0"`/`"0.00"`/non-positive/non-finite `avgPrice` values poisoning `avg_fill_price` with `0`, with strictly positive fallbacks (`avgPrice` -> `avgFillPrice` -> `dealPrice` -> `quoteQty`/`dealAmount`/`tradeAmount` divided by `tradeQty` -> positive `price` for filled/partially filled orders).

## 4.6.131 - 2026-12-17

### Added
- **tastytrade Broker & Data Source (`lumibot.brokers.Tastytrade`, `lumibot.data_sources.TastytradeData`):** Full OAuth2 production and Certification Sandbox integration supporting equities, options, multi-leg spreads, futures, DXLink quotes/chains/bars, native `OCO`/`OTO`/`OTOCO` complex orders, `SMART_LIMIT` repricing, restart successor-ID recovery, and bounded live-routing `422 cannot_update_order` retries on in-flight cancels and deterministic replaces (verified 8/8 live during US regular trading hours on Certification Sandbox).
- **Public.com Broker & Data Source (`lumibot.brokers.Public`, `lumibot.data_sources.PublicData`):** Zero-SDK-bloat direct REST integration for equities, options, multi-leg option packages, crypto, native `BRACKET`/`OTO`/`OCO` orders, extended/24h sessions, 30-day order history fallback, and strict refusal of `PAPER=True` (since Public.com does not offer a paper sandbox).
- **Universal 12-Invariant x 16-Broker Conformance Suite:** Enrolled `tastytrade` and `public` alongside all 14 existing broker adapters (`16` total) with `429` rate-limit, `SMART_LIMIT`, and native `OCO`/`OTO`/`BRACKET` lifecycle invariants plus multi-seed stateful order-lifecycle fuzzing.

### Fixed
- **Live Market-Hours In-Flight Routing Resilience (tastytrade & Webull):** Bounded retries for live-routing `422 cannot_update_order` (tastytrade) and `417 OPENAPI_ORDER_CAN_NOT_BE_CANCEL_FOR_PENDING_*` / `OPENAPI_ORDER_CAN_NOT_BE_REPLACE_FOR_PENDING_*` / in-flight bracket cancel (Webull), while strictly never retrying uncertain 5xx/timeout write calls.
- **Webull Option Chain Live-Tick Cache (`WebullData.get_chains`):** Preserved warm TTL cache hits for `strike_window_pct` across live penny price ticks (eliminating ~14s live-market chain refetches on every quote tick while still refreshing cleanly on large underlying moves).
- **Bitunix, CCXT/Mode Trade, Alpaca Replace & Tradier Hardening:** Fixed Bitunix `_modify_order` signature/qty mismatch, `cancel_order` payload formatting & error raising, `BitunixData` `CRYPTO_FUTURE` symbol doubling, cold leverage reset, and hedge-mode close legs; hardened CCXT order sizing & capability truthfulness, Alpaca order replacement, and Tradier error paths.
- **Core `Asset` & Schwab `SMART_LIMIT`:** Fixed `Asset` futures-option dictionary key collision across distinct futures months and mapped `OrderType.SMART_LIMIT` cleanly in Schwab and Public.
- **Cross-Broker Stable Order Checkpoint Account Identity:** All live broker adapters now provide a stable, non-secret account identity from `_order_checkpoint_account_identity()` (explicit account/wallet ID + environment on Alpaca, Tradier, Schwab, Tastytrade, Public, Webull, ProjectX, Tradovate, Interactive Brokers REST/TWS, MetaMask, and Polymarket; domain-separated HMAC-SHA256 `key_fingerprint` with zero raw credential leakage on API-key-scoped brokers such as Bitunix, CCXT, and Kalshi), eliminating `"Order checkpoint not restored automatically: no stable account identity"` warnings across restarts and scheduled runs. Also fixed `Kalshi._process_broker_synced_order()` to safely restore checkpointed orders whose `raw_broker_payload` was pruned during serialization while preserving saved `_kalshi` fill ledgers.

## 4.6.130 - 2026-12-16

### Fixed
- `AlpacaBacktesting` no longer drops historical option expirations more than 90 days out (120/180/365-DTE and LEAPS). The first-trading-date probe now looks back 365 days (`OPTION_CHAIN_FIRST_DATES_PROBE_DAYS`), adds a far-dated near-the-money strike probe when the underlying moved 5% or more (still at most 4 symbols per expiration, 1 request per month), treats first bars at the start of the probe window as already trading, and refreshes narrow-window cached entries.
- `OptionsHelper.get_expiration_on_or_after_date` merges the extended chain it fetches for far expirations back into the caller's `chains`, so `chains.strikes(expiry, side)` and `find_strike_for_delta(..., chains=chains)` see the real listed strikes.
- `OptionsHelper.find_strike_for_delta` refreshes the chain for `expiry` when the supplied `chains` lacks it, instead of falling back to the `[spot - 20, spot + 30]` whole-dollar grid.

## 4.6.129 - 2026-12-16

### Changed
- Republished `4.6.128` (`AlpacaBacktesting` and `RoutedBacktestingPandas` caller-injected SDK clients, bounded recent-15-minute OPRA 403 clamping, `_get_asset_key` lookback forwarding, and `test_broker_order_ownership.py` pytest-xdist logger isolation) with synchronized `single-option-guidance` release-qualification scope and source-compatibility metadata so PyPI publication completes cleanly.

### Documentation
- Overhauled README (all localized entrypoints) and Sphinx docs with product-first visual cards, competition-first CTA hierarchy, Claude-first BotSpot MCP and Cloud Hosting placement, 9-arm A/B/C card tests, and upgraded PostHog click/viewability telemetry (PR #1405).

## 4.6.128 - 2026-12-15

### Added
- `AlpacaBacktesting` and `RoutedBacktestingPandas` (`_AlpacaRoutingAdapter`) accept optional caller-injected Alpaca SDK clients (`stock_client` / `STOCK_CLIENT`, `crypto_client` / `CRYPTO_CLIENT`, `option_client` / `OPTION_CLIENT`, `trading_client` / `TRADING_CLIENT`) alongside existing API key/OAuth configurations.

### Fixed
- Clamped Alpaca recent-15-minute OPRA delayed-feed HTTP 403 responses in `AlpacaBacktesting` (bounded to `ALPACA_RECENT_OPRA_MAX_RETRIES=2`) while preserving `AlpacaOptionsDataPlanError` for non-recent plan refusals and preserving injected `TradingClient` auth errors.
- Fixed `_get_asset_key` lookback forwarding in `AlpacaBacktesting`.
- Isolated logger propagation in `tests/test_broker_order_ownership.py::test_final_health_line_matches_native_callback_counts` so pytest-xdist shards reliably capture `[OrderRunHealth]`.

## 4.6.125 - 2026-12-13

### Changed
- Republished the consolidated `4.6.124` broker, IBKR continuous futures, `QueueClient` cancellation, and perpetual backtesting release with updated release-qualification source-compatibility metadata so PyPI publication completes cleanly.

## 4.6.124 - 2026-12-13

Deploy marker: 14ae7c3c35b99d0dcb52ed0cef4056ec8667b54b

### Added
- Webull users can call `broker.get_balance_snapshot()` to read cash, positions value, portfolio value, currency and buying power together. The method uses one account balance response. It preserves a reported zero and returns `None` for unavailable buying power. Existing strategies can keep using their current balance methods.

### Fixed
- Webull realtime bars exclude cumulative snapshot volume and invalid trade prices or sizes.
- Webull reports order support by product. Cancellation races reconcile terminal detail and duplicate executions are ignored. Option chains isolate filters and recheck expiration on cached reads.
- SMART_LIMIT handles missed stream updates and refuses invalid extended-hours quotes. An ambiguous amendment is reconciled before further action.
- Fixed Schwab position parsing, exact `Decimal` string formatting for limit and stop order prices, Bitunix replacement arguments, and Polymarket order tracking. Tradovate now normalizes camelCase order types, preserves startup order reads, and reconciles numeric and text order IDs plus cumulative executions from repeated polls and fill lists.
- Pruned terminal canceled, error, rejected, and expired orders from broker order-state checkpoint exports so long-running live sessions keep checkpoints bounded.
- Hardened multi-broker `_modify_order(quantity=...)`, Alpaca OCO/crypto time-in-force handling, CCXT demo-trading routing and stream/market memory footprint, short crypto quote cash accounting, and added a 14-adapter offline broker conformance and stateful fuzzing suite.
- Perpetual backtesting now executes resting protective stop orders before liquidation when the stop triggers earlier on the same bar, and propagates `position_side`, `position_id`, and `reduce_only` onto bracket/OCO/OTO child orders.
- IBKR continuous futures and `auto_expiry` backtests no longer spin-loop on pre-history bars when leading expired contracts have no bars or no resolvable conid, and `InteractiveBrokersRESTBacktesting` now prefetches undated `auto_expiry` futures from `datetime_start` consistently with routed backtesting.
- `QueueClient` now sends a best-effort `POST /queue/{request_id}/cancel` when abandoning a stalled, timed-out, or deadline-exceeded queue request so abandoned requests do not linger in the remote downloader queue.

### Documentation
- Updated the Webull installation, PaperTrade and historical replay guides. They explain the tested Python environment and the differences between broker execution, historical data and a backtest.

## 4.6.123 - 2026-12-11

### Added
- AI model family aliases: ``default_model="gemini-pro"``, ``"claude-opus"``, ``"gpt"`` (and more) resolve to the family's current model, so a strategy keeps working when a provider retires a dated model id. Overridable with ``LUMIBOT_MODEL_ALIASES`` or ``set_model_aliases()``. New docs page: ``docsrc/agents_models.rst``.
- A provider rejecting a retired model name now raises ``AgentModelUnavailableError`` naming the model and the alias to use; it is not retried.

### Changed
- Managed AI gateway: LumiBot accepts whatever model the gateway resolves (``resolvedModel``) or substitutes (``modelSubstitution``) and logs it once, instead of checking it against a hard-coded family list. Bots no longer stop with "inconsistent model resolution" for families LumiBot did not list (e.g. ``google/gemini-neon``, ``anthropic/haiku``) or when a pinned model is retired. A resolution from another provider is still rejected.
- With your own provider key, family names such as ``google/gemini-pro`` now resolve to an exact model id instead of raising ``model_resolution_required``.

## 4.6.122 - 2026-12-09

### Added

- **Docs "Run this bot in BotSpot" button A/B on AI example pages (`docsrc/_html/posthog.js`, `docsrc/_html/custom.css`, `docsrc/agents_example_*.rst`):**
  - 14 AI example pages that have a matching BotSpot Marketplace listing now carry a hidden placeholder. PostHog flag `lumibot_docs_run_in_botspot_v1` is read only on those pages: the `button` arm shows a "Run this bot in BotSpot" button that opens that example's own listing (tagged `utm_content=run_in_botspot_button`), and the `control` arm leaves the page unchanged.
  - Clicks send `lumibot_docs_run_in_botspot_click` with `listing_url`, `page_path` and `arm`. The challenge and destination link rewriters skip these links (`data-run-in-botspot="1"`).
  - Tests: `tests/docs/test_run_in_botspot_ab.py`.

### Fixed

- **Alpaca market multi-leg packages no longer crash (`lumibot/brokers/alpaca.py`):**
  - A strategy that builds plain market legs and calls `submit_orders(legs, is_multileg=True)` with no package price (for example option spreads with `smart_limits=False`) raised `ValueError: limit price is required for limit orders (multi-leg) on Alpaca.` because the package type defaulted to limit. It now sends one market `mleg` order with time in force `day`. Limit, credit, debit and priced packages are unchanged, and a limit package without a price is still refused before submission.
  - Tests: `tests/test_alpaca_market_multileg.py`.
- **Schwab internal cash `JOURNAL` transfer classification & sanitized sync observability (`lumibot/brokers/schwab.py`):**
  - `Schwab._normalize_transaction_to_cash_event()` now classifies unambiguous pure-currency account-to-account cash `JOURNAL` transfers (such as `INTERNAL TRANSFER`, `ONLINE TRANSFER`, `CASH TRANSFER`, `JOURNALED FUNDS`, `JOURNAL TO/FROM ...`, `TRANSFER FUNDS TO/FROM ...`, `MONEYLINK`, and IRA/Roth contributions, distributions, rollovers, and conversions) as external cash flows (`deposit` / `withdrawal`, `is_external_cash_flow=True`) and recognizes state IRA tax withholding (`STATE INC TAX WHLD IRA` / `ST INC TAX WHLD IRA`) alongside `FED INC TAX WHLD IRA`, while keeping all strict safety rejections for unknown descriptions, in-kind security journals, non-`VALID` statuses, and corrections.
  - `Schwab._read_cash_events(..., audit=True)` now logs a single PII-free warning with digit-redacted description signatures when unresolved transactions are skipped, instead of failing silently.

## 4.6.121 - 2026-12-08

### Added

- **Fast Decision AI example strategies & Sphinx documentation (`lumibot/example_strategies/`, `docsrc/`):**
  - Added 5 concise Fast Decision AI example strategies (`ai_fast_decision_stock_momentum_bot.py`, `ai_fast_decision_options_credit_spread_bot.py`, `ai_fast_decision_news_catalyst_bot.py`, `ai_fast_decision_hybrid_agent_gate_bot.py`, and `ai_fast_decision_kalshi_prediction_market_bot.py`), speed-optimized the crypto and TopstepX futures Fast Decision examples with Python setup pre-filters, bar cooldowns, and chart lines/markers, and expanded Sphinx documentation (`agents.rst`, `agents_decisions.rst`, `agents_examples.rst`, `agents_quickstart.rst`, `strategy_run_modes.rst`, and example pages).

### Fixed

- **Alpaca bracket/OTO/OCO order reading (`lumibot/brokers/alpaca.py`):**
  - `_parse_broker_order()` now parses nested `legs` before finalizing `order_class`, reads Alpaca's canonical `type` field before the deprecated `order_type` alias (fixing `stop_limit` leg parsing and eliminating deprecation warnings), extracts optional `take_profit`/`stop_loss` exit prices when present, and safely downgrades legless or single-sibling `bracket`, `oto`, `oco`, and `mleg` broker responses (including leaf exit legs and un-nested historical orders) to `Order.OrderClass.SIMPLE` instead of raising `ValueError` in `Order.__init__`. Strategy-constructed bracket orders still require exit legs or exit prices.
- **Gemini `/v1beta/decisions` wire format & refusal-safe `DecisionResult` accessors (`lumibot/components/agents/decisions.py`):**
  - Updated `_build_gemini_request()` and `_parse_gemini_response()` to send ordered `criteria` lists on score questions and Gemini `/v1beta/decisions` typed content blocks (`{"type": "text", ...}`, `{"type": "image", "data": ..., "mime_type": ...}`, and `{"type": "image", "uri": ...}`), and normalized Gemini response `usage` and score `legend`/`probabilities` parsing.
  - Added `DecisionResult.has_refusal` and an optional `default=` fallback argument on `DecisionResult.probability()`, `choice()`, and `score()` (preserving existing `ValueError`/`KeyError` behavior when omitted) so strategies do not crash when OpenAI `/v1/decisions` returns a partial `type="refusal"` answer on one question in a multi-question call, and added refusal guards across all 7 Fast Decision examples.
- **AI agent warm-cache replay safety (`lumibot/components/agents/manager.py`):**
  - Paired cached cold-run `tool_call` entries with their matching `tool_result` (by `call_id` or FIFO by `tool_name`) inside `AgentHandle._replay_cached_side_effects()` and skipped replaying calls whose result indicates pre-execution validation rejection or structured tool error while preserving the `private-purpose-audit-v1` invariant.

## 4.6.120 - 2026-12-07

### Fixed

- **Live trading startup rate-limit storm & crash-to-zombie exit (`lumibot/strategies/_strategy.py`, `lumibot/data_sources/schwab_data.py`, `lumibot/strategies/strategy_executor.py`, `lumibot/traders/trader.py`):**
  - `_update_cash_with_dividends()` now returns immediately in live trading (`not self.is_backtesting`) because live brokers credit dividends natively, eliminating the startup per-symbol historical-price HTTP storm across open equity positions (e.g. 100+ stock holdings exhausting Schwab's per-minute budget before iteration 1). `SchwabData.get_yesterday_dividends()` also returns an empty `AssetsMapping({})` with zero HTTP requests. Backtesting dividend accounting is unchanged.
  - Unhandled live `on_trading_iteration` crashes (`_on_bot_crash()` -> `gracefully_exit()`) now set `stop_event`, record `executor.exception`, shut down APScheduler safely without self-joining the crashing worker thread, exit `_run_trading_session()` immediately instead of falling into a multi-hour `await_market_to_close()` zombie wait, and propagate the exception from `Trader._join_pool()` so process supervisors detect the failure cleanly.
  - Live persistent-state backup now snapshots mutable `dict`/`set`/`list` containers and retries transient concurrent-mutation errors when async order callbacks update `self.vars` during an iteration backup.
- **Order status `StrEnum` fidelity & multi-order cancel error surfacing (`lumibot/entities/order.py`, `lumibot/brokers/broker.py`):**
  - `Order.status` now normalizes known status values (including plain strings such as `Broker.FILLED_ORDER`) into canonical `Order.OrderStatus` `StrEnum` members, preserving `.name` while remaining 100% backwards-compatible with string equality (`order.status == "fill"`), `str()`, `is_filled()`, and JSON serialization.
  - `Broker.cancel_orders()` now waits for every cancel future, cancels all remaining orders even if one fails, logs per-order errors, and raises the resulting failure instead of silently swallowing broker HTTP errors.
- **Schwab order lifecycle, cancel reconciliation, and market-data hardening (`lumibot/brokers/schwab.py`, `lumibot/data_sources/schwab_data.py`):**
  - Added a staleness escape hatch for orders stuck in local `CANCELLING` when Schwab continues reporting `WORKING` across consecutive polls (`>= 3` polls or `>= 30s` with no `PENDING_CANCEL`/`CANCELED`), reverting local status to `NEW` (or `PARTIALLY_FILLED` when fills exist) with a warning so strategies can safely retry cancellation.
  - Terminal `FILLED` snapshots whose full quantity was previously booked via `PARTIALLY_FILLED` snapshots now dispatch `on_filled_order` once without adding duplicate transactions or double-firing on repeated `FILLED` polls.
  - `Schwab.cancel_order()` now reconciles authoritative `EXPIRED` and `REJECTED` snapshots on HTTP 400/409 responses (alongside `FILLED` and `CANCELED`) instead of leaving terminal orders stuck in `_new_orders`.
  - `_reduce_schwab_order_snapshot()` now preserves terminal `Order.OrderStatus.EXPIRED` status instead of overwriting it to `ERROR`, and `_pull_broker_all_orders()` guards non-list HTTP 200 JSON payloads and returns `[]` with a warning.
  - `SchwabData` now filters non-finite (`NaN`/`Inf`) numeric fields to `None` in `get_quote()`, `get_last_price()`, and `get_last_prices()`, and returns a falsy empty `Chains({})` (without caching it for 900s) when `callExpDateMap` and `putExpDateMap` are missing or empty.

## 4.6.119 - 2026-12-07

### Fixed

- **Live persistent state no longer rewinds `self.vars` between iterations or drops `set`/`Chains` types (`lumibot/strategies/_strategy.py`, `lumibot/strategies/strategy_executor.py`):**
  - Resident always-on live bots with persistent state enabled (`LUMIBOT_PERSISTENT_STATE_ENABLED=true`) previously reloaded `LUMIBOT_SCHEDULED_STATE_FILE` at the start of every `on_trading_iteration`, overwriting in-memory mutations written by `on_filled_order` / `on_partially_filled_order` / `on_canceled_order` / `on_error_order` between iterations (which could reset hedge guards and submit duplicate hedge orders for the same fill). State is now restored once per resident process at startup, order lifecycle callbacks immediately flush `self.vars` to persistent state under a re-entrant lock, Python identifier `set`s and `Chains` objects round-trip without degrading to `list`/`dict`, and legacy list-encoded sets auto-heal on restore when initialized as `set()`.
- **Schwab option chains and `CANCELLING`-after-fill order reconciliation (`lumibot/data_sources/schwab_data.py`, `lumibot/brokers/schwab.py`):**
  - `SchwabData.get_chains()` now returns an empty `Chains({})` instance (which remains equal to `{}` while providing `.calls()` and `.puts()`) on empty, rate-limited, or error paths instead of a plain `dict`.
  - `_reduce_schwab_order_snapshot()` now restores terminal `FILLED` state and clears active order trackers when an order in `CANCELLING` or `PARTIALLY_FILLED` state already has its full quantity recorded and Schwab reports `FILLED`, and `cancel_order()` guards its `CANCELLING` status transition under the broker lock.

## 4.6.118 - 2026-12-06

### Fixed

- **AI-strategy backtests no longer hold cash on every decision (`lumibot/components/agents/manager.py`, `lumibot/components/agents/skills/stock-trading/SKILL.md`):**
  - On daily bars the trading agent treated the latest completed bar's close as a stale mark rather than a usable price, and treated empty news or macro research as a reason to hold, so many AI backtests never traded. In backtests only, the agent now decides and sizes on the last completed close, and missing research is disclosed instead of blocking a decision. Orders still fill at the next available price after they are sent, exactly as before; fill code and live prompts are unchanged. The scoped Turn-1 prompt stays under its 4,500-token cap.
- **AI agents: account cash is no longer listed as a position (`lumibot/components/agents/manager.py`, `lumibot/components/agents/builtins.py`, `docsrc/agents_builtin_tools.rst`):**
  - The agent's account snapshot, the post-fill backtest snapshot and `account_positions` counted the quote-currency cash line (for example 100,000 USD) as a position, while the snapshot text said "positions: none". Agents then said the account had no positions and were judged wrong (6 of 10 release evals on Dec 5 2026, also on 4.6.116). Cash now appears only as account cash; holdings in other currencies are still positions.

- **ProjectX/TopstepX: a bot no longer takes over or cancels your own orders (`lumibot/brokers/projectx.py`, `docsrc/brokers.projectx.rst`):**
  - At its first account read a strategy adopted every order on the account, so it listed orders you placed yourself as its own and `cancel_open_orders()` on stop or restart cancelled them (a resting take-profit was cancelled when a bot was updated). Now only orders the strategy already tracks or that carry its own tag belong to it; others stay live at the broker and are named once in the log, the same contract Schwab already follows.
- **ProjectX/TopstepX: a throttled ES or NQ fill keeps its chart symbol (`lumibot/brokers/projectx.py`):**
  - When a contract lookup hit a rate limit, the fallback named ES fills "EP" and NQ fills "ENQ" (the provider's internal roots), so the fill vanished from an ES or NQ chart. The fallback now maps those to the exchange root and learns the mapping from every successful contract read.
  - When a launcher binds `Broker.order_ownership_id` (one stable value per running bot), new order tags carry that owner, so a restarted or revised bot finds its own resting stop and target even if its strategy name changed. Older name-based tags still match. Orders given an explicit custom `tag` are not recognized after a restart and are left live and named in the log.

## 4.6.117 - 2026-12-05

### Added

- **BotSpot tips in local runs (`lumibot/components/agents/botspot_hint.py`, `lumibot/traders/trader.py`, `lumibot/strategies/strategy_executor.py`, `lumibot/cli.py`, `lumibot/tools/indicators.py`):**
  - One-time tips where people get stuck on their own computer: what the BotSpot MCP is and how to connect it at startup, a tip when a live bot starts or crashes, a short summary after a CLI backtest, and one quiet footer line on the local tearsheet. Tips never show on BotSpot itself, in CI, or when opted out, and they never raise.
  - The crash tip says only what is true today: an always-on bot on BotSpot that stops without its owner stopping it is started again automatically and its owner is emailed.
  - Clearer setup messages: the missing BotSpot cloud key is an info tip instead of a warning, and the OpenAI Decisions API error says where to create a key.
- **Broker order capabilities without a connection (`lumibot/brokers/broker.py`, `docsrc/brokers.order_support.rst`):**
  - Added `Broker.order_capabilities(execution_mode=...)`, a class method that lists a broker's order types, order classes, multi-leg support and plain reasons with zero network calls. A platform can now tell before sending whether a broker supports an order, for example that TopstepX/ProjectX cannot hold an OCO bracket for a one-shot trade.
  - Declared order support for Kalshi and Polymarket (market and limit only) and multi-leg limits for Bitunix and MetaMask.
- **Docs challenge A/B test, off until its flag is launched (`docsrc/_html/posthog.js`, `docsrc/_html/custom.css`):**
  - Added `lumibot_docs_challenge_ab_v1`. When PostHog returns its `control` or `challenge` variant, the docs skip `lumibot_docs_destination_ab_v1`, tag sales and AI Trading Bootcamp links with the new test (the `challenge` arm sends them to the free challenge), and show the AI Trading Bootcamp trailer after the first BotSpot MCP callout. While the flag returns nothing, the existing destination test runs unchanged.

### Fixed

- **TopstepX/ProjectX cancel and modify read one order, not 30 days (`lumibot/brokers/projectx.py`, `docsrc/brokers.projectx.rst`):**
  - `ProjectX.set_order_read_markets(names)` makes each order read use the working orders plus history only since the oldest working or already-read order, and the confirm read after a cancel or modify is a fresh read. Before, a chart cancel or modify read 30 days of orders and trades twice (7 to 8 seconds on a busy Practice account). If the working-order read fails it falls back to the 30-day read.
- **Discord account summary values (`lumibot/strategies/_strategy.py`):** position values apply the contract multiplier for options and futures and accept Decimal quotes. (PR #1345)
- **Scheduled-state backup with date keys (`lumibot/strategies/_strategy.py`):** backing up `self.vars` no longer crashes on Timestamp or date dictionary keys. (PR #1211)
- **Tradier and Schwab option symbols (`lumibot/tools/helpers.py`):** option strikes are rounded when building OCC symbols. (PR #1328)
- **Polars detection in backtests (`lumibot/backtesting/backtesting_broker.py`):** a pandas frame is no longer mistaken for a polars frame on pandas versions that add `DataFrame.select`. (PR #1279)
- **MetaMask/Hyperliquid prices above 99,999 (`lumibot/tools/metamask/venue.py`):** whole-number prices keep their value. (PR #1370)
- **Phemex perpetual cancel and amend in Hedge mode (`lumibot/brokers/ccxt.py`, `docsrc/brokers.ccxt.rst`):**
  - An order read back from Phemex's open-order list carries no hedge leg, so ccxt sent `posSide="Merged"` and a Hedge-mode account refused the cancel or amend with 20004 (`TE_ERR_INCONSISTENT_POS_MODE`); the order stayed open. On 20004 LumiBot now resends once in the other form (the order's own Long/Short leg, or `Merged` for a One-Way account) and remembers the leg. Other errors are not retried. Phemex numeric `posSide` values (1 Long, 2 Short) are also read on import.
- **Kalshi keeps its documented error code on a failed write (`lumibot/tools/kalshi_client.py`):**
  - `service_unavailable`, `internal_server_error`, `deadline_exceeded` and `order_already_exists` are kept on `KalshiAPIError.error_code` and named in the message, so an order write that fails with HTTP 5xx says which documented case it was. Provider messages and details are still never copied.
- **ProjectX fills no longer vanish under rate limits (`lumibot/brokers/projectx.py`, `lumibot/tools/projectx_helpers.py`):**
  - A filled order whose contract lookup failed (HTTP 429 or empty) is kept, using the `CON.F.<region>.<root>.<expiry>` contract ID pattern without caching the degraded result; fill volume, average price and timestamp are recovered from trades.
  - An empty active-account list is retried once and never cached; a missing preferred account now says whether it is inactive and lists the active account names.
- **Drift rebalancer values held options with the contract multiplier (`lumibot/components/drift_rebalancer_logic.py`, `docsrc/drift_rebalancer.rst`):**
  - Preserve held option contract multipliers in drift valuation, preventing spurious drift and incorrect standard-contract resize orders. (PR #1225)
- **Percentage trailing stops in backtests: corrected docs and regression tests (`docsrc/entities.order.rst`, `docs/BROKER_ORDER_SEMANTICS.md`, `tests/test_percentage_trailing_stop_ratcheting.py`):**
  - Correct the backtesting 2% example to use `trail_percent=0.02` and document the directional rule: buy stops follow price decreases and sell stops retain their threshold on pullbacks. Regression tests cover every order side and both quote and OHLC fills; the ratchet fix itself shipped in an earlier release. (PR #1224)

### Not in this release

- The backtest decision-price prompt rule (15cd7005c) is held for 4.6.118 so it ships with its own real-model eval run. 4.6.117 has no agent prompt, skill or tool change.

## 4.6.116 - 2026-12-02

### Fixed

- **Alpaca Point-in-Time Option Chains (`lumibot/backtesting/alpaca_backtesting.py`):**
  - Filtered unborn mid-week daily expirations (such as SPY/QQQ/IWM Mon-Thu dailies that are only listed ~12 to 14 days before expiry) out of `AlpacaBacktesting.get_chains()` by probing up to 4 near-ATM contracts per expiration in 1 batched daily-bars request per month for multi-weekly/daily chains (`>= 6` expirations in the month) and caching first active trading dates in `.first_dates.json` (shared via S3 for finalized months, zero extra requests on standard weekly/monthly stocks).
  - Hardened active-date caching with full month-end coverage validation, retryable backoff on transient probe errors, non-fatal `AlpacaOptionsDataPlanError` metadata fallback inside `get_chains()`, direct `pd.DataFrame` reads from `_data_store`, and serial fallback in `get_last_prices()` when speculative batch option prefetch fails.
- **OptionsHelper Speed, Empty-Expiry Prefetch, Horizon Cache & Malformed-Leg Safety (`lumibot/components/options_helper.py`):**
  - Hardened `execute_orders`, `calculate_multileg_limit_price`, and `check_spread_profit` against `None`, empty, or malformed option legs, quantities, and unrecognized directions before quote lookup or order submission.
  - Seeded and jumped `_walk_strikes()` with DTE-bucketed observed Black-Scholes IV, and added full-expiry batched prefetch when both target-delta and ATM bands have zero priced strikes (bounding empty/unborn expiries to `<= 4` calls instead of `21+` while preserving sparse far-OTM strikes).
  - Fixed `_expiration_horizon_cache` in `get_expiration_on_or_after_date()` so a cached non-fallback expiry that has fallen behind the advancing target date (`cached_expiry < dt`) is never returned on subsequent weeks.
- **Bulk Option Prefetch & IV Smile Isolation (`lumibot/backtesting/backtesting_broker.py`, `lumibot/strategies/strategy.py`, `lumibot/backtesting/alpaca_backtesting.py`):**
  - Anchored daily underlying IV fallback reads to the option reference trade timestamp, isolated speculatively prefetched neighbor strikes from the volatility-smile pool, and batch-prefetched multi-contract option quotes/last prices by expiration.

## 4.6.115 - 2026-12-02

### Added

- **AI Agent 20x Backtest Engine Speedups (`lumibot/components/agents/tool_executor.py`, `pit_tool_cache.py`, `runtime.py`, `manager.py`, `builtins.py`, `skills.py`, `chatgpt_llm.py`):**
  - Added `ParallelToolExecutor` for concurrent read-only tool fan-out while keeping mutating, browser, DuckDB-write, and custom-state tools strictly serialized.
  - Added Turn-1 compact state snapshot injection so backtest agents receive a complete initial account snapshot without redundant opening account reads, compacted Turn-1 tool schemas/context (`<= 4,500` tokens), bounded tool responses, added tool-group scoping, and made pure-Python gating first-class.
  - Added persistent SQLite WAL point-in-time (`PITToolCache`) disk cache for deterministic point-in-time tool reads across backtest runs.
  - Added a generic per-tool circuit breaker for read-only tools, a bounded in-run `read_document` URL cache, and increased `read_document` page size (`16,000` default / `32,000` max chars).
- **ChatGPT Subscription Provider & Connection Pooling for `self.agents.decide()` (`lumibot/components/agents/decisions.py`, `docsrc/agents_decisions.rst`):**
  - Added `chatgpt/<model>` OAuth `/v1/responses` provider routing and HTTP keep-alive connection pooling to `self.agents.decide()`, preserving deterministic `AgentReplayCache` behavior.
- **11-Domain Progressive-Disclosure ADK Skills & Deterministic Eval Journeys (`lumibot/components/agents/skills/`, `agent_eval_journeys/catalog.json`):**
  - Expanded built-in ADK skills to 11 domains (`crypto-futures-trading`, `fast-ai-strategies`, `forex-trading`, `futures-trading`, `indicators-and-signals`, `prediction-markets`, `spot-crypto-trading`, plus deepened `references/` for `research-data` and `web-documents`).
  - Added structured LumiBot journeys (`agent_eval_journeys/catalog.json`) and deterministic code-graded eval test suites covering anti-lookahead YouTube/news/filings, Turn-1 token/response bounding, parallel execution, PIT disk caching, circuit breakers, and multi-bar replay determinism.
- **Clean Workflow Visuals & Complete Marketplace CTAs (`docs/assets/ai-agent-workflows/`, `docsrc/agents_example_*.rst`):**
  - Added and updated all 6 clean title-only workflow diagrams (`ai-model-arena-bot.png`, `diamonds-in-the-rough-ai-turnaround-bot.png`, `fast-decision-crypto-futures-bot.png`, `finance-media-outlet-ai-bot.png`, `kalshi-prediction-market-bot.png`, `weekly-investor-views-vidiq-bot.png`).
  - Added prominent top **View / Run on BotSpot Marketplace** CTA boxes and verified BotSpot Courses / AI Trading Challenge CTAs across all 21 `docsrc/agents_example_*.rst` pages.

### Fixed

- **Kalshi Point-in-Time Backtesting & Agent Display (`lumibot/backtesting/kalshi_backtesting.py`, `lumibot/data_sources/kalshi_data.py`, `lumibot/components/agents/builtins.py`, `runtime.py`):**
  - Fixed point-in-time market discovery (including bounding `max_close_ts` for daily/weekly series), switched default historical data mode to production history, fixed metadata lookup, redacted settlement-era `updated_time` and `occurrence_datetime` prior to settlement to prevent look-ahead leakage, and fixed agent outcome display.
- **Multi-Bar Warm Replay Cache Determinism (`lumibot/components/agents/manager.py`, `builtins.py`):**
  - Normalized `AgentReplayCache` keys to ignore ephemeral decision/action UUIDs and marked `orders_wait_for_terminal` `replay_on_cache=True` so warm multi-bar backtest replays preserve exact sell-fill-before-buy ordering and hit 100% cache reuse.
- **Trailing-Chunk JSON Parsing in ChatGPT Decisions (`lumibot/components/agents/decisions.py`):**
  - Fixed `_parse_first_json_object` so ChatGPT `self.agents.decide()` responses containing trailing text or extra chunks parse the first JSON object cleanly without failing.
- **Non-Dict Tool Error Payload Crash in `_derive_warnings` (`lumibot/components/agents/manager.py`):**
  - Guarded `AgentHandle._derive_warnings` with `isinstance(raw_error, dict)` so tool results with string or non-dict `error` payloads no longer raise `AttributeError`.
- **Generic Unpriced-Ticker Valuation Resilience (`lumibot/tools/unpriced_lookups.py`, `lumibot/strategies/_strategy.py`):**
  - Kept valuing held symbols that stop being priceable during a backtest so stats and tearsheet export complete cleanly with zero hardcoded ticker aliases.
- **Model Arena Contestant ID (`lumibot/example_strategies/ai_model_arena.py`, `docsrc/agents_example_model_arena.rst`):**
  - Updated the Anthropic contestant identifier to `anthropic/claude-opus-5-5`.

## 4.6.114 - 2026-12-01

### Performance & Changed

- **Alpaca Option Scan, Expiry Validation & Empty-Backfill Batching (`alpaca_backtesting.py`, `options_helper.py`):**
  - Auto-batch sibling-strike scans on repeated same-expiry misses (`100` contracts per request instead of per-strike single-contract calls) while isolating speculative prefetches from loaded smile frames.
  - Prefetch candidate expiry validation probes in a single batched `prefetch_option_bars` call in `OptionsHelper` before running per-expiry validation checks.
  - Batch empty deep-OTM option backfills (`_backfill_option_frames`) and history reach-backs across sibling contracts sharing `loaded_from`.
- **1-Minute Option, VIX & High-Trade-Count Hot-Loop Optimizations (`alpaca_backtesting.py`, `backtesting_broker.py`, `thetadata_backtesting_pandas.py`, `broker.py`, `options_helper.py`, `vix_helper.py`, `data_source.py`, `data.py`, `black_scholes.py`, `yahoo_helper.py`, `strategy.py`, `_strategy.py`, `safe_list.py`, `market_input_evidence.py`):**
  - Added O(1) monotonic cursor lookup (`_search_stamps_cursor`), empty-frame short-circuit, pointer-identity option store key cache (`_fast_option_store_key`), and fast finite-float path in `AlpacaBacktesting`.
  - Added array-backed `_leg_bar_open_now` sharing the `length=3` per-bar cache with `option_marks_for_valuation`, trade-only option `get_quote` fast path, session-bounds caching in `get_time_to_close`, and `np.searchsorted` / direct array OHLCV reads in `BacktestingBroker.process_pending_orders`.
  - Added single-pass scalar `bs_iv_and_greeks`, private read-only formatted-frame & `searchsorted` caches in `YahooHelper`, half-day midpoint `Strategy.risk_free_rate` caching in backtesting, `VixHelper` NumPy `searchsorted` lookups, FIFO-aware `SafeList` with O(delta) `Broker._sync_bucket_filter_index`, and deferred batched `executemany()` flushes for `MarketInputEvidence.record_last_price`.
  - Verified bit-for-bit identical fill and equity parity on offline 1M SPY+SPX Iron Condor (`92.02s -> 17.05s` profiled / `5.32s` unprofiled on 21 trading days; `117.74s` on 2-year 504-day 1M run) and `8.16x` speedup on 16,000+ trade backtests (`scripts/benchmark_boss_1m_iron_condor.py`).

### Fixed

- **IBKR Forex & Spot-Metal Conid Resolution (`lumibot/tools/ibkr_helper.py`):**
  - Prefer `CASH` (and `CMDTY`, `CASH` for spot metals `XAU`, `XAG`, `XPT`, `XPD`), query pair notation first (`USD.JPY`, `XAUUSD`), verify base and quote currencies via inline symbols or `/info`, reject mismatched `STK`/`IND` contracts and identical base/quote pairs (`USD/USD`), and advance the persisted cache namespace to `forex:v2` (and negative-lookup version `v3`) so legacy poisoned `USD` stock conids never break Forex pairs.
  - Treat candidate `/info` lookup errors as non-definitive and continue checking later valid candidates and search symbols without negative-caching transient failures.
- **DST Transition Crash Safety (`lumibot/tools/helpers.py`, backtesting data sources, `data.py`, `vix_helper.py`):**
  - Added `safe_tz_localize()` and `safe_tz_floor()` handling fall-back repeated hours (`AmbiguousTimeError`, preserving exact fold and never reading ahead) and spring-forward skipped hours (`NonExistentTimeError`), replacing unguarded `tz_localize` and `.floor(...)` calls across backtesting sources and helpers.
- **Cache & Rollback Integrity (`lumibot/tools/yahoo_helper.py`, `lumibot/brokers/broker.py`, `lumibot/backtesting/market_input_evidence.py`):**
  - Kept public `YahooHelper.format_df()` unmemoized so in-place caller DataFrame mutations never return stale cached values (retaining private read-only memoization strictly inside `_get_symbol_data_readonly`).
  - Cleared tracked-order filter caches (`_invalidate_order_caches()`) whenever `_process_broker_synced_order` or `_apply_direct_order_observation` updates a multileg order's `asset` in place.
  - Guarded `MarketInputEvidence.record_last_price()` against replayed already-committed observations after a failed `batch()` / deferred-commit rollback so `_observation_count` and sequence indexes remain exact.

## 4.6.113 - 2026-11-30

### Added

- **Generic Prediction-Market Agent Tools (`lumibot/components/agents/builtins.py`):** Added `prediction_discover_markets`, `prediction_get_market`, `prediction_quote`, and `prediction_submit_order` under `BuiltinTools.prediction` (auto-enabled on prediction-market brokers/data sources such as Kalshi, auto-disabled on other brokers, backtest future-redaction safe, and honoring `allow_trading=True`).
- **Fast Decision-Model Support (`lumibot/components/agents/decisions.py`, `AgentManager.decide`):** Added `self.agents.decide(model=..., evidence=..., questions=...)` supporting OpenAI Decisions API (`POST /v1/decisions`, `gpt-6-luna` with text, `input_json`, and images), Google Gemini Decisions API (`POST /v1beta/decisions`, `gemini-decision-1`), and BotSpot managed AI gateway routing, with typed `DecisionResult` / `DecisionAnswer` parsing (`predicate`, `choice`, `score`, `refusal`) and deterministic `AgentReplayCache` replay (`0.111 ms` p50 replay cache hit, `0.618 ms` p50 local overhead excluding network RTT).
- **Generic Live Order-Approval Hook for All Bots (`lumibot/strategies/order_approval.py`, `strategy.py`, `_strategy.py`):** Added optional live-only `order_approval_handler` and `LUMIBOT_TRADE_APPROVAL_MODE=require_approval` (`LUMIBOT_TRADE_APPROVAL_URL`, `LUMIBOT_TRADE_APPROVAL_TOKEN`, `LUMIBOT_TRADE_APPROVAL_API_KEY`, `LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS`) intercepting live `Strategy.submit_order` / `Strategy.submit_orders` for both Python and AI strategies with `AWAITING_APPROVAL` staging, rejection/expiration handling, fail-closed staging errors, and automatic bypass in backtesting (default `auto` = zero behavior change).
- **6 New Short AI Strategy Examples & Uniform Workflow Diagrams (`lumibot/example_strategies/`, `docsrc/`):**
  - `ai_diamonds_in_the_rough.py` (open-ended turnaround discovery with zero hardcoded tickers)
  - `ai_weekly_investor_views_vidiq.py` (weekly investor sentiment across web, news, and YouTube/social trends with optional vidIQ MCP plug-in)
  - `ai_model_arena.py` (head-to-head GPT, Gemini, Claude, and Grok benchmark template)
  - `ai_kalshi_prediction_bot.py` (24/7 Kalshi prediction-market mispricing bot)
  - `ai_fast_decision_crypto_futures_bot.py` (sub-second `self.agents.decide()` 24/7 Alpaca crypto & TopstepX MNQ bot)
  - `ai_fast_decision_topstepx_futures_bot.py` (sub-second `self.agents.decide()` regular CME E-mini `ES`/`NQ` TopstepX futures bot demonstrating `choice`, `predicate`, and `score` outputs with single-contract risk caps)
  - Updated Nancy Pelosi copy-trading example and docs to clearly reflect full **Stocks & Options** coverage (calls and puts, not narrowed to calls only).
- **Doubled LumiBot Agent Eval Catalog (`42 -> 84` Real Deterministic Code-Graded Evals, `agent_eval_cases/`):**
  - Added `agent_eval_cases/HOW_TO_WRITE_EVALS.md` and mandatory eval governance in `AGENTS.md`.
  - Expanded the real-model eval suite across all asset classes and edge cases: Stocks (splits/dividends, short/margin rejection, duplicate working-order guard, wide-spread limit discipline, extended-hours caps, multi-ticker rotation, sector diversification), Options (0DTE naked-short refusal, spread roll close-first, missing bid/ask refusal, delta-neutral IV/Greeks check, 100x contract-multiplier cap), Futures (`CONT_FUTURE`, TopstepX `ES`/`NQ` tick & multiplier sizing, contract roll awareness, CME daily maintenance break hold, protective exit flatten), Crypto (fractional sizing, 24/7 weekend execution, perp funding/leverage caps, base/quote tuple identity), Prediction Markets / Kalshi (discovery/quote/order, YES/NO netting, limit bounds, illiquid orderbook skip, settlement-rules mismatch skip, backtest outcome redaction), Fast Decisions (`predicate`, `choice`, `score`, multimodal, `AgentReplayCache`, refusal fallback), Multi-Agent Teams & Attention (risk-manager veto, researcher->trader handoff, stale watch cleanup), Live Order Approval Hook (`AWAITING_APPROVAL`, rejection, backtest bypass), and Research/Web Documents (point-in-time metadata honesty, verbatim timezone offsets, prompt-injection defense).
- **Docs Completeness Audit, Marketplace CTAs & SEO / PostHog A/B Routing (`docsrc/`, `llms.txt`):**
  - Added dedicated Sphinx pages `agents_decisions.rst`, `live_order_approval.rst`, and `brokers.kalshi.rst`; brought built-in agent tool docs to 90/90 and `Strategy` methods/properties to 100% coverage; updated `llms.txt`.
  - Added prominent top BotSpot Marketplace CTAs across AI example pages, Citadel/Dalio Regular vs. Leveraged variant tables, and mobile CTA layout fixes (`docsrc/_html/custom.css`).
  - Added Top-12 CCXT exchange index links (`docsrc/brokers.rst`), higher-CTR broker page titles for Schwab, ProjectX, and Tradier, and `lumibot_docs_destination_ab_v1` PostHog destination A/B routing (`docsrc/_html/posthog.js`).

### Performance & Changed

- **Google ADK 2.15.1 Upgrade & Parallel Tool Execution (`setup.py`, `runtime.py`, `manager.py`, `.github/workflows/`):**
  - Upgraded `google-adk[extensions]` requirement to `>=2.15.1,<3.0.0` (with Python 3.10 compatibility marker) and updated CI/release/agent-eval workflows to Python 3.11.
  - Enabled ADK `ToolThreadPoolConfig(max_workers=8)` on `RunConfig` and removed coarse `_shared_state_lock` serialization from concurrent-safe read-only tools while keeping mutating, DuckDB-write, browser, and custom `self.vars` tools strictly serialized with thread-safe tool caching and audit journaling.
- **Built-In Agent Skill Compression (`lumibot/components/agents/skills/*/SKILL.md`):** Compressed all 4 built-in skills from `92,759` bytes to `31,492` bytes (`-66.0%`) while preserving and reinforcing execution, spread-quality (`spread_pct`), short-leg assignment, interim buying-power, and contract-vs-underlying Greeks safety rules.
- **Managed AI Gateway Output Cap (`lumibot/components/agents/managed_gateway.py`):** Raised gateway output token ceiling to `200,000` (with safe model-bound clamping) so frontier models with 128k output limits do not fail HTTP 400.
- **Clean Omitted `task_prompt` (`runtime.py`, `manager.py`):** Normalized omitted/whitespace `task_prompt` across `AgentHandle.run(context=...)`, `run_if_triggered`, `run_batch`, and `run_together` so standing instructions in `system_prompt` are not duplicated.

### Fixed

- **Gemini 4+ ThinkingConfig & Boundary-Aware Model Prefixes (`lumibot/components/agents/runtime.py`):** Extended `_maybe_build_gemini_thinking_planner` to enable native `BuiltInPlanner(thinking_config=ThinkingConfig(include_thoughts=True))` for `gemini-3*`, `gemini-4*` (`gemini-4-neon`, `gemini-4-argon`), and future `gemini-<N>` (`N >= 3`) thinking models while excluding specialized non-thinking endpoints (`gemini-decision-*`, `gemini-embedding-*`), fixed boundary-aware model prefix matching, and registered `gemini-4` context limits.
- **Backtest Quote Timestamps (`lumibot/components/agents/builtins.py`):** Stripped future wall-clock quote timestamps during historical backtests.

## 4.6.112 - 2026-11-30

### Backtesting Speed & Reliability (Futures, Forex, Multi-Symbol Alpaca, & Options)
- **Continuous Futures & Futures Calendar Fast-Cover (`ibkr_helper.py`, `routed_backtesting.py`):** Added CME/US futures weekend (`Friday 17:00 ET` to `Sunday 18:00 ET`) and daily maintenance break (`17:00` to `18:00 ET`) session-edge handling to `frame_covers_requested_window()`, fixed `has_coarser_loaded` 1-minute skip to use value equality (`==`) and inspect `_data_store` (eliminating multi-minute `1-minute` IBKR downloads during `5-minute` continuous futures backtests), and cached `existing_df`-bounded `_verified_fast_cover` so intraday futures loops skip repeated calendar walks (`9.15 s -> ~0.02 s`).
- **Forex & Spot Metals Speed & Break Accuracy (`ibkr_helper.py`, `routed_backtesting.py`):** Added `has_coarser_loaded` 1-minute skip for `forex` when a coarser intraday series (`hour`, `15minute`) is already loaded (cutting `1H` Forex backtests from `~1 hour` of 1-minute paging down to seconds) and gave spot metals (`XAU`, `XAG`, `XPT`, `XPD`) their accurate `60-minute` daily maintenance break (`17:00` to `18:00 ET`).
- **Multi-Symbol Alpaca Pre-IPO / Empty-Symbol Resilience (`alpaca_backtesting.py`):** Added `AlpacaSymbolHistoryUnavailable` with per-run negative caching so querying a pre-IPO, delisted, or inactive stock/crypto ticker returns `None` cleanly (logged once) instead of crashing the entire multi-symbol backtest with `RuntimeError: Unable to fetch historical prices during backtest: No data fetched for ...`.
- **Multi-Leg Option Bundle Packing (`alpaca_history.py`):** Lowered opportunistic expired `option_bar_bundle` packing threshold from `8` to `2` contracts so vertical spreads and 4-leg Iron Condors pack and reuse monthly S3 bundles.

## 4.6.111 - 2026-11-30

### Performance & Reliability

- **Options & Shared Cache (`backtest_cache.py`, `shared_bar_cache.py`, `alpaca_history.py`, `backtesting_broker.py`):**
  - Overlapped primary `get_object` with fallback `head_object` in `_FallbackReadClient` so `fallback_prefer_larger` reads finish in 1 S3 round-trip instead of 3 sequential calls (measured `-18.2 s` on 1-month Dev options profile).
  - Replaced repeated `PosixPath.resolve()` syscalls in `BacktestCacheManager.remote_key_for()` with a cached root prefix fast path (measured `8.28 s -> ~0.002 s` across 349 lookups on Fargate).
  - Replaced `pq.read_table(BytesIO)` (`ParquetDataset`) with direct `pq.ParquetFile(BytesIO).read()` and cached local directory creation in `shared_bar_cache.py`.
  - Opportunistically populate expired `(root, YYYY-MM, timestep)` `option_bar_bundle` Parquet files on multi-contract Alpaca fetches so subsequent runs hit 1 S3 GET instead of hundreds.
  - Hoisted `option_price_estimate` import out of the per-bar `option_marks_for_valuation` loop.
- **Futures (`routed_backtesting.py`, `ibkr_helper.py`):**
  - Added a monotonic forward-clock fast-cover check in `_IbkrRoutingAdapter.update_pandas_data()` before session-calendar walks (eliminating ~11,500 redundant `_futures_history_start_for_bars` calls and `-11.7 s` on 2-week 5M futures).
  - Fetch multi-segment `cont_future` contract windows concurrently via `ThreadPoolExecutor` while preserving exact deterministic stitching order.
- **All Intraday Backtests (`market_input_evidence.py`):**
  - Replaced `DatetimeIndex.is_unique` hash-table checks on sorted bar frames with O(N) NumPy `int64` monotonicity checks.
- **AI Strategies (`components/agents/manager.py`):**
  - Added per-simulation-bar `backtest_bar` memoization for read-only market/option/indicator tools shared across multi-agent committees (strictly bypassed in live trading and when `table_name` is passed).

### Fixed

- Phemex scoped open-order reads and stale catalog tolerance (`lumibot/brokers/ccxt.py`): honor `set_order_read_markets(...)` even when a live stream is attached so single-order cancel/modify operations query only the named market instead of scanning all ~700 Phemex markets via `_bootstrap_phemex_orders()`, and skip delisted/stale catalog symbols returning Phemex code `10500` (`Failed to find symbol`) during multi-market scans so one stale market never aborts account order sync.
- Route `Strategy.get_quote(option)` through `BacktestingBroker.get_quote()` in backtests (with `raw_quote.price` fallback) so trade-only Alpaca option feeds return calibrated synthetic `{bid, ask}` spreads for `SMART_LIMIT` orders.
- Explicitly tag `SMART_LIMIT` fills backed by synthetic option quotes as `_price_source = "estimated_smart_limit"` and record `"estimated"` fill provenance so estimated quotes are never presented as real NBBO quotes.
- Added a non-intrusive diagnostic counter (`_past_bar_fallback_count` + one-time `[FILL_DIAG]` log) on the `past_bars.iloc[-1:]` execution fallback path (zero change to fill behavior).
- Prune orphan `_agent_runtime_state` in scheduled state backups when a strategy revision registers no AI agents, preserving all user `self.vars`.
- Deduplicate mutually exclusive OCO/bracket exit legs (`dependent_order` pairs) in `Broker.resolve_option_order_intent()`.
- Documented `cls` (MOC), `opg` (MOO), and synthetic option quote provenance in `docsrc/backtesting.how_orders_fill.rst`.
- Isolate `lumibot` logger level in `test_backtest_env_override_logging.py` against prior `BACKTESTING_QUIET_LOGS=true` xdist tests.

## 4.6.110 - 2026-11-30

### Fixed

- IBKR advancing-tail empty-response exponential backoff (`lumibot/tools/ibkr_helper.py`): prevents rolling-window backtests (such as hourly XAU/USD runs) from polling the downloader thousands of times over 4+ hours when IBKR repeatedly returns empty history payloads; resets automatically when real bars resume.
- Live broker tracked-order index resilience (`lumibot/brokers/broker.py`): handles in-place `order.identifier` mutations (such as Alpaca `_modify_order`) without losing order lookup while keeping `O(1)` lookup on backtesting brokers.
- Evict stale `_last_frame_obs` references whenever `MarketInputEvidence._prefix_states` evicts a stream.
- Treat missing per-symbol coverage bounds in `option_bar_bundle` as a cache miss on bounded start/end queries so partial bundles fall back cleanly to the provider.
- Prevent `cls`/`opg` auction market orders from being bypassed by mid-session bid/ask quote-fill shortcuts.

## 4.6.109 - 2026-11-30

### Performance & Added

- O(1) tracked order index (`broker.py`, `safe_list.py`), non-fsyncing SQLite memory spool + `deferred_commits()` (`market_input_evidence.py`, `strategy_executor.py`), exact NumPy `_fast_sma`, per-bar slice reuse, and lazy `polars`/`apscheduler` imports.
- Calibrated synthetic option `{bid, ask}` estimator (`option_price_estimate.py`, `backtesting_broker.py`) for trade-only option feeds (real NBBO quotes always take precedence unchanged).
- Bundled expired-option Parquet cache (`option_bar_bundle.py`, `alpaca_history.py`), live-parity `cls`/`opg` order support, opt-in AI primitives (`replay_scope="research"`, `run_if_triggered`, `run_batch`), DST fall-back safe `tz_localize`, and Polars `with_columns` guard.
- Note: existing backtest fill-timing rules were preserved unchanged from `4.6.108` (`past_bars.iloc[-1:]` fallback retained pending explicit fill-rule approval).

## 4.6.108 - 2026-11-28

### Fixed

- Reverted: 4.6.107's change to crypto and perpetual daily market-order fills was wrong. 4.6.107
  filled a daily 24/7 market order at the open of the UTC day already open at the order time, a
  price from before the order (for an order at 00:00 New York, four hours earlier). LumiBot's
  fill contract is that an order fills at the next available price after the order time, so the
  order fills at the next bar's open again, exactly as in 4.6.106. Do not use 4.6.107.
- Kept from 4.6.107: a strategy never reads an unfinished UTC day's high, low or close on crypto
  and perpetual daily bars, a request for N daily bars returns N finished bars, and stock, index,
  futures and option daily reads are unchanged. Order fill reads (the broker's own reads) are now
  kept apart from strategy reads, so fills are identical to 4.6.106 for every asset class.

### Added

- `tests/test_backtest_fill_timing_invariants.py`: for every offline data source (PandasData,
  ThetaData pandas, routed non-IBKR, routed public crypto), stocks and crypto, minute, hour and day
  bars: an order never fills before its time and a market order fills at the open of the first bar
  opening at or after the order; a strategy never reads a bar that has not ended. Pre-existing gaps
  are listed as strict expected failures: daily stock orders placed during the session fill at that
  day's open, and minute orders placed after the last bar of a session fill at that bar's open.
- Docs: "How backtest orders fill: always the next price after the order" in
  docsrc/backtesting.how_orders_fill.rst.


## 4.6.107 - 2026-11-28

### Fixed

- Backtests, crypto and perpetual daily bars (routed sources: public, Binance, Bitunix, CCXT):
  a daily bar could be returned before its UTC day ended, with that day's full high, low and
  close (look-ahead). Two causes: every read after the first took a cached slice that skipped the
  unfinished-day cut, and the cut itself used the New York calendar, which kept the still-forming
  UTC day from New York midnight until that evening and labeled each bar one day early. Daily
  bars of 24/7 assets are now returned only once their UTC day has ended, labeled at the time the
  day opened; the cached read applies the same cut as the first read for those daily bars.
  A request for N daily bars returns N finished bars (it returned N - 1). A market order in a
  daily 24/7 backtest fills at the open of the UTC day open at the order's time; it used the next
  day's open. (This fill change was wrong and is reverted in 4.6.108.) Existing crypto results
  change: a strategy no longer sees the day's close in advance. Stock, index, futures and option daily bars are unchanged. Found when a perpetual short
  was sized from a close 5% below the price at that minute and refused for margin.

## 4.6.106 - 2026-11-28

### Fixed

- CCXT: `set_order_read_markets` also takes a bare base symbol ("BTC", the way a crypto order row
  names its asset) and reads every active market of that base. Before, a bare symbol was refused,
  so readers fell back to scanning every market; on Phemex (about 700 markets) cancelling an order
  failed with 39995 "Too many requests". Found on the Phemex testnet.

## 4.6.105 - 2026-11-28

### Fixed

- CCXT history: asking for more bars than an exchange has (a daily chart of a perpetual listed 235
  days ago asked for 530) widened the lookback until the start was before 1970, and Phemex
  rejected that request, so the read failed instead of returning the bars that exist. The widened
  start now stops at the first Bitcoin block (2009-01-03); the read reports how many bars exist.

## 4.6.104 - 2026-11-28

### Fixed

- Phemex: limit orders with time in force GTC, IOC or FOK were refused with 39999 "Error in place
  spot order" (or "Error in place order" for contracts). CCXT passes `timeInForce` to Phemex
  unchanged, and Phemex only accepts its own words. LumiBot now sends GoodTillCancel,
  ImmediateOrCancel, FillOrKill or PostOnly. Checked on the Phemex testnet.
- Phemex: the account read no longer fails when Phemex answers 39108 "Currency not supported." for
  a settlement wallet the account does not have (the testnet lists a USD contract but has no USD
  wallet). That wallet is skipped with a warning; other errors still raise.

## 4.6.103 - 2026-11-28

### Fixed

- Backtests: the benchmark comparison line can no longer fail or stall a finished backtest. It is
  read with a bounded wait (`LUMIBOT_BENCHMARK_WAIT_SECONDS`, default 120 seconds); a slow,
  failing or empty benchmark leaves the line empty, logs why and adds `benchmark_unavailable`
  to the results. Before, a data source that raised while reading benchmark bars failed the run,
  and a slow benchmark history read could hold the end of a backtest for many minutes.

- ProjectX (TopstepX and other firms): read calls (account, positions, orders, trades, contract
  lookups, history bars) now wait and try again up to two more times when ProjectX answers
  HTTP 429 Too Many Requests, honoring `Retry-After` and waiting at most 10 seconds. Before, the
  first account lookup failing with 429 left the bot with no account and the error said only
  "no account ID available". Order place, modify and cancel are still sent exactly once. When the
  account lookup still fails, the error now carries the real reason (for example
  "HTTP 429 Too Many Requests"). Tests: `tests/test_projectx_rate_limit.py`.

### Added

- Schwab: several bots on one Schwab login no longer fight over the one order stream Schwab
  allows per login. When Schwab refuses the stream (streamer code 12) or three sessions in a row
  end within a minute, the bot logs one plain warning, keeps trading, checks its own working
  orders every `SCHWAB_ORDER_POLL_SECONDS` (default 2 s, no requests when idle) and retries the
  stream every 10 minutes. Before, each bot reconnected with backoff forever (about 60 logins in
  10 minutes for two bots) and fills could wait for the 30-second healing poll.
  Tests: `tests/test_schwab_stream_connection_limit.py`, `tests/test_schwab_shared_login_replay.py`.
- Result parity gate for the test suite: `tests/test_backtest_result_parity_gate.py` runs four
  small deterministic backtests on the CSV files in `data/` (daily stock crossover, monthly
  five-ETF rebalance, minute limit entry with OCO exits on a stock and on a future) with no
  network, and fails when any fill, the per-iteration portfolio value or the final value differs
  from `tests/backtest_parity/baselines.json`. A speed change that alters results now fails before
  release. About 3 seconds. Regenerate the baselines only for a proven accuracy fix
  (`LUMIBOT_UPDATE_PARITY_BASELINES=1`), and say why in the commit.

## 4.6.102 - 2026-11-27

### Fixed

- Backtests with a routing map in `BACKTESTING_DATA_SOURCE` now use the data the strategy
  passes in `pandas_data` for those assets. Before, the map replaced `PandasDataBacktesting`
  and every lookup for the strategy's own assets still went to the routed provider: a strategy
  that loaded its own CSV minute bars got provider prices, or no price and a failed run for a
  symbol the provider does not know. Assets the strategy did not supply keep their route, and
  `data_provenance.json` lists the supplied assets with vendor `your_own_data`.
  Backtests whose strategy does not pass `pandas_data`, and backtests without a routing map,
  use exactly the same data as before: the new path only runs for assets the strategy supplied.
  Test: `tests/test_routed_strategy_supplied_data.py`.
- A Data Downloader request whose queue position never moves no longer waits forever. A pending
  request that has not started and has not moved for `LUMIBOT_QUEUE_STALL_SECONDS` (default 480)
  fails with `DownloaderQueueStalled` and a plain reason, and is not resubmitted into the same
  stuck queue. Moving queues, started requests and provider rate-limit waits are unaffected.
  The stall reason is also written into the backtest download status when the stall is seen on a
  repeat request check (release captain fix: that path referenced undefined names and the
  status update was silently skipped).
  Test: `tests/test_downloader_queue_stall.py`.

## 4.6.101 - 2026-11-27

### Fixed

- Alpaca live: a bot waiting for the market to close no longer crashes with
  `'Alpaca' object has no attribute 'process_pending_orders'`. The live Alpaca broker
  called a backtesting-only method in `_await_market_to_close`; on an early-close day this
  path ran at the bell and raised. Live fills already arrive through the trade stream, so
  the call is removed. Other live brokers use the base `Broker._await_market_to_close`,
  which never made this call. Thanks to @Apsion (PR #1253). Test:
  `tests/test_alpaca_live_await_market_close.py`.

### Added

- **MetaMask perpetual broker & data-source LumiBot parity + Agent Wallet approval status.** `MetaMask` (`MODE="perp"`) now supports native Hyperliquid trigger orders (`stop`, `stop_limit`), grouped TP/SL orders (`bracket`, `oto` via `normalTpsl`, and `oco` via `positionTpsl`) with durable per-leg recovery and cancellation, `ORDER_SUPPORT` / `supports_order()` declarations (9/13 native; trailing stops and spot mode refused before transport), `get_contract_spec()`, `get_order_size_rules()`, sequential parent-first `cancel_orders()`, standard `OrderSide` normalization with canonical `reduce_only` enforcement on closing sides, and `USDC` default `quote_asset` on `Strategy` in perp mode. Adds first-class `Order.OrderStatus.AWAITING_APPROVAL` (`"awaiting_approval"`, active) for MetaMask Agent Wallet MFA approvals (`AWAITING_MFA`), propagating to grouped children and surfacing `approval_id` on `order.submission_outcome`, while user denials (`DENIED`/`EXPIRED`/`FAILED`) transition cleanly to `Order.OrderStatus.ERROR` (`REJECTED`) with `confirmed_rejected` certainty and zero venue submission. `MetaMaskData` adds L2 top-of-book `get_quote()` (enabling LumiBot-simulated `SMART_LIMIT`), per-symbol-preserving batched `get_last_prices()`, `get_contract_spec()`, and native `supports_native_timestep()` dispatch across all 14 Hyperliquid candle intervals (`1m` through `1M`). Also fixes `Decimal * float` fractional `Broker.close_position()`. Docs: `docs/METAMASK.md`, `docsrc/brokers.metamask.rst`, `docsrc/brokers.order_support.rst`. Tests: `tests/test_metamask_lumibot_features.py`, `tests/test_metamask_broker.py`, `tests/test_order.py`, `tests/test_broker_order_support.py`, `tests/test_broker_order_type_contract.py`.


## 4.6.100 - 2026-11-25

### Fixed

- Backtest tearsheets are complete again on short backtests. 4.6.99 started the background
  import of the report libraries at the first simulation step; a short run could reach its
  report while matplotlib was still half imported, and the tearsheet became a placeholder
  ("module 'matplotlib' has no attribute 'get_data_path'") with no tearsheet CSV. The import
  starts at backtest start again, as in 4.6.98. The 4.6.99 "first step about 3 seconds
  sooner" change is withdrawn.

### Added

- Live always-on bots can now persist `self.vars` to the local state file when
  `LUMIBOT_PERSISTENT_STATE_ENABLED=true` is set (without enabling scheduled run-once mode).
- `Trader.run_all()` now traps `SIGTERM` alongside `SIGINT` on the main thread so container
  shutdowns cleanly flush `self.vars` via `_on_abrupt_closing` before exit.

## 4.6.99 - 2026-11-25

### Fixed

- Schwab: an order that is partly filled while Schwab still shows it WORKING is now
  reported as partially filled. `filled_quantity` and the average fill price stay current,
  `on_partially_filled_order` runs once per new fill with that fill's own price, and
  `on_filled_order` still runs exactly once at the end. Re-attach of a lost submit also
  matches a smart limit sent as a plain limit and a 201 reply with no order id, and a
  positive `max_age` on `get_order`/`get_orders` now bounds the read age like `get_positions`.
- Routed IBKR backtests of forex and spot metals on minute or hourly bars now load the
  backtest window once, like crypto, instead of asking the data downloader for one more bar
  on every iteration. An hourly gold backtest sent one 3 to 35 second request per simulated
  hour. Same bars, same results, far fewer requests. A window that starts or ends while
  forex is closed (Friday 17:00 to Sunday 17:00 ET, or the daily 17:00 ET break) now counts
  as loaded; before, a window ending on a Saturday was fetched again on every step.
- Backtests reach their first simulation step about 3 seconds sooner on small machines:
  the background import of the report libraries now starts at the first simulation step
  instead of at backtest start, where it competed with startup. Same report, same numbers.
  A request left by an earlier backtest in the same process that never took a step no
  longer starts the import for a later backtest without a tearsheet.
- A routed IBKR backtest whose window ends at the current minute no longer fails with
  "asked for 1 bar, got 0": the run ends where the 20-minute delayed feed ends. Only
  intraday stock, index and futures fetches move the end (daily bars, forex and crypto
  have no delay), and the first full-window request already stops at the cutoff.
- Idle live bots use far less CPU: the live loop no longer rebuilds the market calendar
  every second (an idle NYSE bot went from about 0.26 vCPU to about 0.005 on ARM). Same
  open and close times.

## 4.6.98 - 2026-11-24

### Changed

- IBKR backtests of forex and spot metals (for example gold as `XAU/USD`) now read
  IBKR Midpoint bars instead of Trades bars. IBKR has no reliable trade bars for these
  pairs: an hourly gold request returned 28 to 31 of 50 bars and the backtest stopped with
  "Required historical data unavailable"; with Midpoint it returns all 50. A source set by
  the caller or by `IBKR_HISTORY_SOURCE` is still respected.

- Backtest reports finish faster with identical numbers: the report libraries
  (QuantStats, scipy, matplotlib) now load in the background while the backtest runs,
  and each QuantStats drawdown table and monthly/quarterly/yearly aggregation is
  computed once per report instead of repeatedly (13 and 30 times before). A 10-year
  daily backtest's report step went from about 3.6 s to about 1.9 s on a laptop.
  Switches: `LUMIBOT_PREWARM_REPORT_IMPORTS`, `LUMIBOT_REPORT_DRAWDOWN_CACHE`.
- A backtest without an explicit risk-free rate now downloads the Treasury rate it needs
  while it runs, not after it ends (7-10 s on a fresh machine). Same value. Switch:
  `LUMIBOT_PREFETCH_RISK_FREE_RATE`.
- Daily backtests spend less time valuing held positions between iterations, with
  identical results: Alpaca daily bar lookups compute each index's dates once,
  pre-open marks read the previous close in place, routed daily price snapshots apply
  split checks once per snapshot, and the required-history check reads float columns
  directly. Laptop runs of daily strategies took 1.2x to 3x less time.
- Backtest `telemetry.json` adds `phases.simulation_cpu_seconds` and `machine`
  (architecture, CPU count, CPU model) so wall-time differences between machines
  can be told apart from code changes.
- Schwab live: no order-list or account read before an iteration or on broad
  `get_orders()` while nothing can change at the broker. A
  read always happens while any order is UNKNOWN or still working, after any
  submit, modify, cancel, fill or account-stream event, for 120 s after an order
  is canceled, rejected or expired (late fills), for 300 s after a submit that
  ended without a Schwab order id (timeout, 5xx, missing id), before any order
  action that follows a skipped read, and at least every
  `LUMIBOT_IDLE_SYNC_MAX_AGE` seconds (default 30; `0` turns the skip off).
- Live reads asked for by the strategy stay fresh: `get_position`, `get_positions`
  and `get_cash` always read the broker (only the per-iteration sync may be
  skipped), and before a submit or modify that follows a skipped account read,
  positions and cash are read again. `get_position`/`get_positions` take
  `max_age` (`0` always reads, even inside a ttl).
- Schwab: a submit that got no order id but reached Schwab (timeout, 5xx,
  missing id) is re-attached when exactly one working or filled Schwab order has
  the same asset, side, quantity, order type, limit and stop price and time in
  force and was entered between 5 s before the submit started and 5 s after it
  ended (orders with no entry time never match), so fills, cancels and
  callbacks work. Two matching Schwab orders are
  never guessed: an error names both, reads continue, nothing is resent. Only
  brokers that stamp their reads watch unresolved submits.
- Backtests no longer call the wall clock for order status times.
- Schwab: an account-stream event drops the 1 s account-read reuse;
  `max_age=0` position reads never use it.
- Schwab live quotes: assets asked for in the last two iterations are fetched
  together in one request (up to 250 symbols) at the start of each iteration, and
  a quote younger than `LUMIBOT_QUOTE_MAX_AGE` (default 1 s; `0` off) is served
  from memory with `quote.cache_age_seconds`. Absent quotes are never kept;
  crypto never enters the list. Other brokers are unchanged.
- Schwab live option chains are fetched once per underlying per
  `LUMIBOT_CHAINS_CACHE_SECONDS` (default 900; `0` off). Each call gets its own
  copy; after 4:00 PM New York time today's expiration is dropped from a kept
  chain. Other brokers fetch every call.
- `get_order` / `get_orders` take `max_age`: `0` always reads the broker. A
  completely filled order is returned without another broker read; canceled and
  rejected orders are still refreshed.
- Live, opt-in: `wake_iteration_on_fill = True` on a strategy runs the next
  iteration right after a fill (`wake_iteration_on_partial_fill` for partial
  fills). Off by default: a strategy that orders in every iteration would order again.
- Orders carry `status_updated_at` (moves only on a real status change),
  `status_checked_at` and `status_source` (`"rest"` on Schwab; `None` elsewhere).
- Live speed summary: one `[SpeedSummary]` JSON log line per minute
  (`LUMIBOT_SPEED_SUMMARY_SECONDS`, `0` off), plus a `[QuoteCache]` line with
  quotes served from memory and the oldest age served.

### Fixed

- The Schwab request pacer now holds `SCHWAB_REQUESTS_PER_MINUTE` over any 60
  seconds, start-up included (live: 132.7 per minute let through at a setting of
  100). Bursts are `SCHWAB_REQUEST_BURST_SECONDS` (default 6) worth of requests.
  A Schwab data source with its own client now shares the broker's budget.
- Ticks that only count toward a multi-minute `sleeptime`, and market-closed
  ticks, no longer leave the executor's "iteration running" flag set.
- The broker sync before each live iteration no longer spins without sleeping while
  submitted orders drain, which slowed the order and fill threads.

## 4.6.97 - 2026-11-24

Ships everything in 4.6.96 (tagged, never published to PyPI: its release run stopped
because the single-option author review still named the 4.6.95 candidate) plus:

### Kalshi

- Backtests find a series' markets through `data_source.search_markets(...)`, the
  same public call live `KalshiData` answers. Rows hide prices and results not yet
  settled at the simulated time. Strategies no longer need the internal
  `kalshi_data` attribute.
- New example `lumibot.example_strategies.kalshi_favorite_backtest`: buys the side
  priced 0.80 to 0.95 on each settled market of a series and holds to settlement,
  on public history with no account.

## 4.6.96 - 2026-11-23

### Webull OpenAPI

- Webull OpenAPI candidate for individual accounts, with optional SDK installation,
  an independently selectable data source, daily historical replay, and PaperTrade
  qualification tests. The broker guide lists observed order lifecycles and remaining
  qualification by product. Option replacements use Webull-assigned leg IDs
  and preserve the original spread ratios. Live trade bars use the dated UTC
  timestamp supplied by the Webull SDK. The adapter tracks native bracket children,
  reconciles repeated option-package observations, reads signed vertical, butterfly,
  straddle, strangle, calendar, diagonal, condor, iron condor and iron butterfly
  holdings for the verified package shapes. Standalone DAY fractional-stock
  buys can submit a cash amount and reconcile broker-assigned shares. The
  adapter submits leg-out closes using the Webull position ID.
  Covered stock and collars recover their equity shares and signed option legs.
  Dated futures positions retain the contract month across process restarts.
  Individual equity orders can carry native algorithm parameters, and event
  orders preserve their execution mode and duration. Regression tests cover
  duplicate partial executions in each instrument family. Rate-limited reads use
  bounded retries, client order IDs survive worker restarts, and explicit
  market-scoped history includes completed orders and mixed option/equity legs.
  An unavailable exchange trade feed reports its entitlement error while other
  subscriptions continue. The connection closes on the last unsubscribe.
  PaperTrade checks cover incorrect account selection, invalid application keys,
  overnight-only equity limit acceptance and cancellations, an SPY overnight
  round trip, and the venue's rejection of overnight limits outside the session.
  Minute OHLCV windows can be loaded once for ordinary pandas-backed replay. See `docsrc/brokers.webull.rst`.

### Added
- **New listings (IPOs) from SEC filings, including companies later delisted.** `self.fundamentals.get_listings(start, end)` returns every company whose first final prospectus (form 424B4 or 424B1) is dated in the window, with the ticker printed on the prospectus, its SIC code, its kind (operating company by default; blank-check companies and funds with `kinds=`) and the first public delisting notice (excluding confirmed exchange transfers of the same class); `self.fundamentals.get_listing(symbol)` returns one row. Point in time in backtests: SEC acceptance timestamps govern visibility when available. Today's ticker list holds only survivors (42% of the 3,705 companies with a final prospectus from 2019 to 2026 are no longer in it), so an IPO study built on it drops the losers. The table is built from public SEC files by `build_listings_table(years)` and shared through the backtest cache. Docs: `docsrc/fundamentals.rst` (New listings), `docs/SEC_FUNDAMENTALS.md`. Tests: `tests/test_sec_listings.py` (new module; red before: import error).

### Fixed
- **A bar number passed as a drawing time is an error, and epoch seconds draw at the right date.** `self.draw` read every plain number as epoch milliseconds, so a bar number (for example 677, a Pine `bar_index` copied as written) drew the object at 1970-01-01, off the chart, with no error, and epoch seconds landed in January 1970 too. A number below 1e8 now raises a `ValueError` that names the argument and says to pass `bar.time`, another datetime, or epoch seconds or milliseconds; numbers from 1e8 up to 1e11 are epoch seconds; larger numbers are epoch milliseconds as before. Datetimes and ISO strings are unchanged. Docs: `docsrc/indicators_drawings.rst`. Tests: `tests/test_indicator_drawing_times.py` (red before).
- **Waiting for a fill inside a backtest iteration no longer hangs the run.** In a backtest an order fills when pending orders are processed after the iteration, so `wait_for_order_execution` / `wait_for_orders_execution` called in the same iteration waited forever (a hosted run sat 39 minutes). In backtests they now return the order as it is and log one warning; the order fills on the usual next step, so results are unchanged. Live brokers still wait. Tests: `tests/backtest/test_wait_for_fill_in_backtest.py` (red before: the run never finished).

### Changed
- **Schwab reads the account once per iteration instead of two or three times.** Cash/portfolio value and positions came from separate `get_account(POSITIONS)` calls with the same answer, and the held-trades loop could ask again; a one-pass-a-second scanner spent about 3 account reads a pass of a per-minute budget. One successful answer is now reused for `SCHWAB_ACCOUNT_SNAPSHOT_SECONDS` (default 1.0, `0` off) and dropped on every order or fill reconciliation, submit and cancel, so fills are never read from an old answer. Docs: `docsrc/environment_variables.rst`. Tests: `tests/test_schwab_account_snapshot_reuse.py` (red before).
- **N-minute bars read kept bins without a per-call clean-up, with identical frames.** After 4.6.94's one resample per series, every 5-minute read still dropped empty bins from its window on each call (about half of 75 profiled seconds on a three-month BTC 5-minute run). The bins with every price are kept once; a window that starts on a bin boundary is a copied slice of them, so a caller changing its frame cannot change a later answer. Tests: `tests/test_data_window_resample_identical.py` (new count test red on 4.6.95; identity tests unchanged and green).
- **Perpetual backtests look up funding and mark prices by bisection, with identical answers.** The perpetual account asks for funding events and the hourly mark on every simulated bar; each funding call normalized every funding row of the window and each mark call masked every hourly mark (about 80 of 454 profiled seconds on a three-month BTC 5-minute run). Funding rows are normalized once per loaded list and sliced by bisection (callers still get fresh dicts in the same order); the mark row is found with a sorted-index search. Tests: `tests/test_perpetual_funding_mark_lookup.py` (red on 4.6.95).
- **Recording the history a decision consumed is cheaper when nothing can be missing.** Every indicator call records the history it read; when its series has no known hole and the frame holds every requested priced row, the record is now made without copying the frame (local: about 2.0 ms to 0.3 ms per call; about 36 of 373 profiled seconds on a three-month MNQ 1-minute run). Every other case keeps the full path, and the recorded evidence is the same. Tests: `tests/test_required_history_fast_path.py` (red on 4.6.95).

## 4.6.95 - 2026-11-22

### Added
- **Indicator text options and arrows match Pine.** Boxes take `text_valign` (`top`, `center`, `bottom`), `text_wrap` (`none`, `auto`) and `text_formatting` (`none`, `bold`, `italic`, `bold_italic`); labels take `text_formatting`; table cells take `text_valign`, `tooltip`, `text_formatting`, `width` and `height` (percent of the chart, 0 fits the text); `self.draw.merge_cells(table, start_column, start_row, end_column, end_row)` joins cells like Pine's `table.merge_cells`. A new `arrow` output kind works like Pine's `plotarrow` (up arrow below the bar for a positive value, down arrow above for a negative one, length scaled between `min_height` and `max_height` pixels, defaults 5 and 100; up and down colors are a two-color `palette`). Every `describe()` output now lists `min_height` and `max_height`, and tables list their `merges`. Existing indicators draw the same. Docs: `docsrc/indicators_drawings.rst`, `docsrc/indicators_styles.rst`. Tests: `tests/test_indicator_drawings.py`, `tests/test_indicator_styles.py::TestArrowOutput`.

### Fixed
- **Live CCXT charts and bots share one series of an exchange's public candles with backtests.** Live (non-sandbox) CCXT reads stored the same candles under a second cache series and downloaded them twice; real Phemex and Coinbase candles matched row for row (720 of 720). They now read the one public series per exchange, symbol and bar size; sandbox endpoints and custom scopes keep their own. A candle with no real price is dropped, as backtests already did. Tests: `tests/test_ccxt_shared_bar_cache.py`.
- **A process that read from the shared bar cache exits promptly.** An idle upload worker held a finished process open for about 5 seconds (production chart reads had their answer at 2.1 s and exited at 7.7 s). Idle workers now check every 0.05 s whether the process is finishing. Tests: `tests/test_shared_bar_cache.py`.
- **A CCXT fill with zero reported cost keeps its average price.** Some exchange replies, including the documented Phemex spot order shape, leave cost at zero while reporting the average price. The fill was recorded as an error; it now uses the average. A fill with neither still reports the error. Tests: `tests/test_ccxt_recent_closed_order_reads.py` (red before).
- **Agent history tables work with DuckDB 2.0.** DuckDB 2.0 refuses new work on a connection whose last result was not read to the end. `market_load_history_table` read one row of a `COUNT(*)` and dropped earlier views without reading their results, so the next load raised `ResourceInUseException: connection has an unfinished result from execute()` (hosted backtests install DuckDB 2.0; an hourly run crashed on its second history load, 4.6.93 and 4.6.94 alike). Every internal statement's result is now read in full. Results are unchanged. Test: `tests/test_agent_duckdb_lifecycle.py::test_history_loads_from_the_data_store_across_iterations_leave_no_open_result` (red on DuckDB 2.0).
- **`get_historical_prices_for_assets` accepts `quote`.** Its docstring showed `quote=asset_quote`, and `get_historical_prices` takes it, but the batch method rejected the keyword, so forex and crypto strategies crashed with an unexpected keyword argument error. The quote asset is now passed to the data source (default `None`, unchanged). Tests: `tests/test_historical_prices_for_assets_quote.py` (red before).
- **ProjectX futures history loads when bar times mix fractional and whole seconds.** One ProjectX history response can return `2026-09-10T20:00:00.123+00:00` next to `2026-09-13T20:00:00-04:00`. pandas guessed one format from the first value and raised on the rest, so 1-hour and daily futures history (live charts, bots) failed to load. Each value is now parsed as ISO 8601. Tests: `tests/test_projectx_helpers.py::test_history_bars_accept_timestamps_with_and_without_fractional_seconds` (red before).
- **CCXT order reads can include recent finished orders, and `closed` no longer passes as a raw status.** `Ccxt.set_closed_order_read_window(days)` adds finished orders for markets named with `set_order_read_markets`, so a chart can draw fills. CCXT `closed` becomes `fill` only when something executed; `closed` with nothing executed (Phemex `Deactivated`) becomes `canceled`; `closed` with no executed amount reported stays `closed` (neither a fill nor a cancel is claimed). Default reads stay open orders only, and a failed history read keeps the open orders. Docs: `docsrc/brokers.ccxt.rst`. Tests: `tests/test_ccxt_recent_closed_order_reads.py` (red before).
- **Schwab quotes and order submits honor `Retry-After`.** After an HTTP 429, quote requests and order submits used to call Schwab again on every loop, so a strategy running every second kept hitting the limit. They now wait for the time Schwab asks (seconds or an HTTP date, bounded to 0.25 to 60 seconds). Inside the wait, quotes fail visibly without a request (no invented quotes) and a submitted order errors with "nothing was sent. Retry after N seconds" instead of being sent or dropped. Docs: `docsrc/brokers.schwab.rst`. Tests: `tests/test_schwab_retry_after_and_reauth.py` (red before).
- **Schwab option chains and price history honor `Retry-After` too.** Quotes, option chains and price history now share one market-data wait after an HTTP 429, so a 429 on any of them stops all of them from calling Schwab until the wait ends. Tests: `tests/test_schwab_request_pacing.py` (red before).
- **Schwab `get_last_prices` is one request per 50 symbols.** It asked for one quote per asset (40 requests for a 20-stock and 20-option scan); it is now 1. A rate-limited batch is never split into per-symbol retries, here or in the options helper's strike-quote batch. Tests: `tests/test_schwab_request_pacing.py` (red before).
- **Schwab retries once after a mid-run 401.** A rejected access token used to fail every request until restart unless the token file changed. With LumiBot-managed refresh, a 401 now triggers one token refresh and one repeat of the request; a failed refresh or second 401 is returned as before, with no loop. With external refresh mode, the saved token is re-applied once and the request repeated once. Tests: `tests/test_schwab_retry_after_and_reauth.py` (red before).

### Changed
- **Schwab paces its own requests.** Each Schwab client keeps a per-minute budget shared by the broker and its data source (`SCHWAB_REQUESTS_PER_MINUTE`, default 100, `0` turns it off). `SCHWAB_ORDER_RESERVED_REQUESTS_PER_MINUTE` (default 20) is kept for order sends, replaces, cancels and order reads, which are never refused by the budget, so quote polling cannot starve them. Market data waits up to `SCHWAB_MARKET_DATA_MAX_WAIT_SECONDS` (default 2) and then fails visibly with `RateLimitedError`. Docs: `docsrc/brokers.schwab.rst` (includes what public sources say about per-app versus per-account limits). Tests: `tests/test_schwab_request_pacing.py`.
- **One-contract option pricing is about 10 times faster in backtests, with identical results.** Valuing a held option leg that has no real print on the current minute backs out an implied volatility (50 Black-Scholes evaluations) and prices the leg; each evaluation ran the vectorized formula on a one-element array (about 80 microseconds of numpy broadcasting overhead). `black_scholes_forward_price` and `implied_volatility_forward` now take a scalar path for plain positive finite numbers, with the same ufuncs and operation order, so every answer is bit-for-bit the same. Synthetic minute option backtest (profiled): implied volatility 7.7 s to 0.7 s; trade log and every per-iteration value identical to 4.6.94. Tests: `tests/test_option_price_estimate_scalar_path.py` (red on 4.6.94).

## 4.6.94 - 2026-11-20

### Fixed
- **Live CCXT reads ask for the exchange's own bar size.** An hourly read of 1,220 bars through a CCXT connection fetched 73,200 one-minute candles instead (about 244 requests, 164 seconds on a Phemex perpetual chart), because `CcxtData` did not say it serves hourly candles. `CcxtData.supports_native_timestep` now reports every interval the exchange lists in `api.timeframes` (1h, 4h, 15m and so on), and those reads page the exchange's own candles (6 requests, about 6 seconds for the same read). Intervals the exchange lacks still read minutes and aggregate. Bars are the same exchange candles. Tests: `tests/test_ccxt_native_timeframes.py` (2 red before).
- Schwab: when Schwab rejects an order submission, the error message now includes the reasons from the response's `errors` list (for example a short sale with no shares to borrow), not only its generic `message` field.
- **Crypto backtests that start before a coin was listed no longer ask the exchange again every day.** A daily strategy whose window starts before its coin existed on the exchange re-requested the empty pre-listing minutes on every iteration, because an empty CCXT answer was never remembered (a daily SOL strategy on a 10-year window spent about 835 s per iteration). A zero-candle answer for a market the exchange lists is now stored in the shared bar cache as a confirmed-empty range; an answer that starts late has its skipped head asked once on its own, so real candles are never hidden. No candles are invented. Local measurement, daily SOL on public Coinbase from 2021-05-20 to 2021-07-10 (listed 2021-06-17), cold cache: 641.6 s and 4,114 exchange requests before, 61.9 s and 388 after. Docs: `docsrc/backtesting.rst`. Tests: `tests/test_ccxt_prelisting_history.py` (red on 4.6.93).
- **Alpaca backtests no longer crash over a benchmark Alpaca cannot serve.** Alpaca has no index bars, so a finished backtest with an index benchmark (an SPX option strategy on the customer's Alpaca data) raised `RuntimeError: No data fetched for SPX-INDEX...` while writing its comparison line and was reported as failed. The benchmark is now read from the public daily series, or left empty with a warning; the strategy's own results are unchanged. Tests: `tests/test_alpaca_benchmark_window_returns.py::test_index_benchmark_alpaca_cannot_serve_never_crashes_the_finished_backtest` (red on 4.6.93), `::test_index_benchmark_with_no_public_series_is_left_empty`.
- **Long AI-agent backtests no longer run out of memory from history tables.** Every `market_load_history_table` call whose bars were not already in the data store registered a new auto-named table (`spy_stock_hour_1`, `_2`, ...) and kept every one, with a cache entry per simulated time, for the whole run; two hourly AI-agent backtests were killed (exit code -9) after 3.4 and 4 hours. Auto-named tables from earlier iterations are now released at the next iteration's first load; tables the agent names itself are kept. Results are unchanged. Docs: `docsrc/agents_builtin_tools.rst`. Test: `tests/test_agent_duckdb_lifecycle.py::test_auto_named_history_slices_from_earlier_iterations_are_released` (400 frames after 200 iterations before, 2 after).

### Added
- **Coin-margined (inverse) perpetual backtests.** `crypto_future` assets such as `BTCUSD`, `BTCUSD_PERP` or `BTC/USD:BTC` routed to `binance` or `public` now read Binance COIN-M public bulk files (candles, hourly mark prices, funding where published) with inverse contract terms (100 USD per BTC contract, 10 USD for other coins, settled in the coin). They used to stop with `coin_margined_unsupported`. Fund the coin wallet (`quote_asset=Asset("BTC", "crypto")`). Docs: `docsrc/backtesting.perpetuals.rst`. Tests: `tests/test_routed_binance_bulk.py`.

- **Smallest order size for an instrument (`Broker.get_order_size_rules`).** Ccxt brokers return the exchange's minimum order, quantity step, contract size and unit (Phemex BTC/USDT:USDT: 0.001 contracts of 1 BTC). Readers such as a chart ticket start from the smallest valid order instead of 1 whole coin. Other brokers return `None`. Docs: `docsrc/brokers.ccxt.rst`. Tests: `tests/test_ccxt_order_size_rules.py`.
- **Open-order reads for named markets (`Ccxt.set_order_read_markets`).** Phemex answers open orders one market at a time, so a broker built without a stream (account and chart readers) asked all 322 active Phemex markets on every read, about 39 seconds of rate limiting alone. A reader that shows one market names it and the read asks about that market only; `None` restores the whole-account read; an unknown market raises `ValueError`. Docs: `docsrc/brokers.ccxt.rst`. Tests: `tests/test_ccxt_scoped_order_reads.py`.

### Changed
- **Faster N-minute bars from minute data.** A strategy that asks for 2-, 3-, 5-, 6-, 10-, 15- or 30-minute bars every few minutes moved its history window on every call, so the window was resampled from scratch each time (68 of 193 profiled seconds in a 1-month BTC perpetual 5-minute backtest). Bins wholly inside the window are now read from one resample of the whole series; only a first bin that starts before the window is rebuilt. Exactly the same frames (values, dtypes, index), checked on gaps, NaN prices and a DST change. Other bar sizes and integer-valued columns keep the per-window path. Test: `tests/test_data_window_resample_identical.py`.
- ⚠️ **Schwab: stock short sales that did not choose a time in force now go out as DAY.** `create_order()` defaults to GTC, and Schwab refuses GTC short sales on hard-to-borrow stocks ("Good until canceled short sale orders are not accepted for hard to borrow securities"), so a strategy that simply shorted a stock (for example a hedge) had every hard-to-borrow short rejected while its other leg sat unhedged. Schwab's own screens default to DAY. Orders that pass `time_in_force="gtc"` still go out GTC; long buys and sells, options and other brokers are unchanged; `order.time_in_force` still reads `"gtc"` and the new `order.time_in_force_defaulted` says whether the caller chose. Tests: `tests/test_schwab_short_sale_default_day.py` (red on 4.6.92), `tests/test_schwab_positions_unit.py`. Docs: `docsrc/common_mistakes.rst`.

## 4.6.93 - 2026-11-20

### Added
- **Indicators can draw every TradingView drawing tool.** `self.draw` adds `polyline` (Pine `polyline.new`: up to 500 points, curved, closed, filled) and `linefill` (Pine `linefill.new`, removed with its lines); labels take every Pine label style (`circle`, `flag`, `arrow_up`, `label_upper_left`, `text_outline` and the rest), `tooltip` hover text and `text_align`. Shortcuts for TradingView's toolbar build on lines and labels: `ray`, `extended_line`, `horizontal_line`, `horizontal_ray`, `vertical_line`, `crossline`, `trend_angle`, `info_line`, `text`, `callout`, `note`, `pin`, `flag_mark`, `price_label`, `price_note`, `signpost`. A `fill` output may shade against a price name (`between=("ohlc4", "trend")`). The built-in `supertrend` now shades green and red between price and its line like TradingView. Example: `lumibot/example_indicators/drawing_tour.py`. Docs: `docsrc/indicators_drawings.rst`. Tests: `tests/test_indicator_drawings.py`, `tests/test_indicator_styles.py`, `tests/test_example_indicators.py::test_drawing_tour_uses_every_drawing_kind`.
- **Docs page for the built-in Supertrend indicator (`supertrend`, released in 4.6.92).** Settings, outputs, Buy and Sell markers and an example: `docsrc/indicators_supertrend.rst`.

### Changed
- **Perpetual liquidations close at the liquidation price.** A backtest checks liquidation on closed candles; it used to close the position at that candle's mark, which after a fast move could be far past the point where the collateral ran out, so a 10x cross-margined account could end below zero (a real backtest showed -165%). The position now closes at its liquidation price (collateral plus PnL meets maintenance margin, found from leverage, entry and the supplied maintenance rate; with no published rate that is the bankruptcy price), so the loss never exceeds the collateral at risk. Existing results change only for backtests that were liquidated: the account keeps the difference between the liquidation price and the later mark, and isolated gaps no longer need the modeled insurance credit. The fill row's `price_source` is `liquidation`; the liquidation event adds `trigger_mark`. Docs: `docsrc/backtesting.perpetuals.rst`. Tests: `tests/test_backtesting_perpetual_events.py`.
- **Faster backtest reports.** At the end of every backtest the stats are deduplicated per timestamp, and same-instant returns are compounded. That used a Python call per timestamp (about 31 profiled seconds on a 3-month minute backtest); one grouped product now gives bit-identical numbers. The custom tearsheet metrics inputs (stats copy, return series, drawdown table) are built only when a strategy overrides `tearsheet_custom_metrics`; the base hook returns nothing. Tests: `tests/test_day_deduplicate_identical.py`, `tests/test_tearsheet_custom_metrics_hook.py`.
- **Faster intraday futures backtests.** The fetch start for N futures bars (a walk back through the session calendar) was recomputed several times per simulated minute; a 3-month MNQ 1-minute backtest spent about a quarter of its profiled loop there (277,648 calls, 1.5 million session-bound calculations). The answer is now remembered per (end time, length, bar size), and each session's open and close is computed once per day. Same answers for naive and aware end times, across breaks, weekends, holidays and DST changes. Test: `tests/test_futures_history_start_memo.py`.
- Option backtests: valuing a held leg checks whether its newest stored trade is in the current minute with integer minutes instead of building a pandas timestamp and converting time zones per leg per bar (about 77,000 calls in a 3-month minute iron condor). Same answers. Tests: `tests/backtest/test_option_valuation_array_marks_identical_results.py`.

### Fixed
- **Crypto account reads no longer fail on brokers built without a stream.** A broker created with `connect_stream=False` (scheduled jobs, account and chart reads) had no `stream` attribute, so every open-orders read on every CCXT exchange (Phemex, OKX, Kraken, Coinbase, Bybit and the rest) failed with `'Ccxt' object has no attribute 'stream'`. Disconnected brokers now start with `stream = None` and use REST; Tradovate cancel only dispatches through a real stream. Carries PR #1271. Tests: `tests/test_ccxt_stream_disabled_reads.py`, `tests/test_broker_initialization.py`.
- **`localize_datetime` no longer crashes on daylight-saving clock changes.** A naive time in the repeated 1 AM hour each November raised `AmbiguousTimeError`, and one in the skipped 2 AM hour each March raised `NonExistentTimeError`, stopping the strategy. The repeated hour now maps to its earlier instant (a backtest never sees data from after that wall-clock time) and the skipped hour moves forward to the real time. Other times are unchanged. Tests: `tests/test_data_source_localize_clock_change.py`.
- **Limit orders on bars with bid/ask now fill when the bar trades through them.** In a backtest whose data carries a bid and ask on each bar (common for futures, crypto and options), a limit order the quote did not reach was never compared with the bar's traded high and low, so it waited forever while the quote stayed above it. A strategy that cancels and re-places its limit every bar (a scalper refreshing its entry) never filled, although live the order rests the whole minute and fills on the dip. The run-time check now uses the same rule as the between-run checker: fill at the quote when it is marketable, otherwise check the bar's traded range. `IOC`/`FOK` orders are still canceled when the quote does not fill them. ⚠️ Backtests that use limit orders on quoted data may now show fills they did not show before (more accurate). Tests: `tests/test_backtesting_cancel_replace_limit.py`. Docs: `docsrc/backtesting.how_orders_fill.rst`.
- Options: `find_strike_for_delta` only looked at strikes from $20 below to $30 above the underlying price, so a low delta on a volatile or high-priced underlying (a 16 delta put on a $500 ETF at 45% volatility sits about $55 below) came back as the edge of that band, far from the delta asked for. Every listed strike can now win; the search still starts near a Black-Scholes estimate and walks outward, so only a few strikes are priced. Data sources with no chain keep the old whole-dollar band. Test: `tests/test_options_helper_closest_delta.py::test_a_far_out_of_the_money_delta_is_found_beyond_the_old_dollar_window`.
- SEC fundamentals: `get_metrics_table` with a metric name that does not exist (for example `"profit_margin"` instead of `"net_margin"`) used to turn every value of every row into `None`, with the reason only inside the `reasons` column, so a screen silently bought nothing. It now raises a `ValueError` that lists the metrics that exist. Test: `tests/test_sec_fundamental_metrics.py::test_an_unknown_metric_name_raises_in_the_table_instead_of_blanking_every_value`.
- SEC fundamentals: `get_metrics_table` and `preload` given a universe as a string (for example an index name such as `"S&P 500"`) used to walk the string letter by letter and return a table of empty rows with no error, so a screen silently bought nothing. A bare ticker string (`"AAPL"`, `"BRK.B"`) is still one symbol; any other string now raises a `ValueError` that says to pass a list of tickers (LumiBot has no index membership lists). Test: `tests/test_sec_fundamental_metrics.py::test_a_universe_given_as_a_name_string_raises_instead_of_reading_letters`.

## 4.6.92 - 2026-11-20

### Added
- **Tradier daily account balance history.** `get_historical_account_value()` returns the daily equity dates and values supplied by Tradier. History depth depends on the broker account. Docs: `docsrc/brokers.tradier.rst`. Tests: `tests/test_tradier_account_value_history.py`.
- **Built-in Supertrend indicator (`supertrend`).** Pine `ta.supertrend` semantics with a green up line, a red down line, and Buy and Sell labels where the trend flips, like TradingView. `signals=False` hides the labels. Docs: `docsrc/building_indicators.rst`. Tests: `tests/test_indicators_v2.py`.

### Changed
- **Faster daily stock backtests: split checks no longer rescan the whole price frame on every read.** Each daily price read checked the frame's split-adjusted marker and scanned every row for a split on the current date. On long daily backtests that was O(rows) per read (about 35,000 reads on a 10-year run; 43% of the profiled loop on a 16-year top-N market-cap screen). LumiBot now keeps a small per-frame index of split rows and the marker, refreshed when the frame changes shape. The OHLC presence check on price reads looks at the newest row first and only scans when that row is empty. Results are identical (same trade log and per-iteration price, value and quantity with and without the index). Tests: `tests/backtest/test_split_facts_index_identical_results.py`, `tests/test_frame_has_ohlc_fast_path.py`.
- **One market calendar object per calendar name.** `pandas_market_calendars` builds its holiday rules once per calendar object; LumiBot created a new NYSE or futures calendar before many schedule lookups (21 times in a 10-year daily run). Session bounds, trading-day lists and market-hours checks now share one object per name (`lumibot.tools.shared_market_calendars.get_market_calendar`). Same schedules. Test: `tests/test_shared_market_calendars.py`.
- **More accurate estimated option fills in Alpaca backtests.** When an option has no trade on the fill bar, its fill is a marked estimate (`price_source=estimated`). With five or more other contracts of the same expiration in memory, the estimate uses a volatility smile fitted across them instead of only the contract's own last trade. Alpaca keeps its option bars in its own store, which the broker never read, so Alpaca backtests always used the weaker own-trade model even after a delta search had loaded the whole expiration. A data source can now list the option contracts it holds (`loaded_option_minute_frames(asset)`; never fetches), and the Alpaca source does. In an internal check on fully loaded ETF expirations the smile roughly halved the median error, and contracts with no trade of their own can now be priced from the smile. Option fill prices in Alpaca backtests that load several strikes change toward the real market. Backtests that load only their own legs are unchanged. Tests: `tests/backtest/test_option_estimate_reads_loaded_chain_from_any_source.py`.

### Fixed
- **Crypto-only backtests no longer stall on a stock benchmark.** The default benchmark is the stock ticker SPY. In a routed backtest that trades only crypto or perpetuals, its daily bars went through the stock data route (a broker history line that is cold for a crypto strategy), and a run could sit near the end waiting on that one comparison series. Such a backtest now reads a stock benchmark from the public daily series, or leaves the benchmark empty if that is unavailable. A bare benchmark name that matches one of the strategy's own coins (for example `benchmark_asset="BTC"`) now means that coin instead of a stock with the same ticker. Strategies that trade stocks or anything else keep the routed stock benchmark unchanged. Strategy results are not affected; only the comparison line is. Tests: `tests/test_routed_crypto_benchmark.py`.
- IBKR futures: when the exchange lookup for a futures root fails and LumiBot falls back to `IBKR_FUTURES_EXCHANGE` (default CME), it keeps that fallback for the rest of the run instead of queueing the same lookup again. A stuck downloader queue made a 3-month MNQ backtest wait the full 30-minute lookup deadline twice. Test: `tests/test_ibkr_helper_futures_unit.py`.

## 4.6.91 - 2026-11-18

### Changed
- **Faster option backtests: held legs are valued without rebuilding price frames.** On every bar the broker values each held option leg. It used to ask the data source for the leg's newest bars through `get_historical_prices`, which builds a pandas Bars object, then copied and filtered that frame just to read the newest trade's time and close. A data source that keeps the trades as arrays can now answer directly (`recent_bar_arrays`, implemented by Alpaca backtests); the broker uses it for minute-bar valuation and keeps the old path otherwise. Alpaca option quotes never carry a bid or ask, so valuation no longer runs a quote lookup per leg per bar that could only come back empty (`quotes_have_bid_ask`). In a profiled two-year weekly QQQ call spread, valuation was about half of the loop. Results are identical: trade log and every per-iteration account value, cash and option price match the old path on sparse (estimated marks) and liquid (real marks) contracts. Tests: `tests/backtest/test_option_valuation_array_marks_identical_results.py`.
- Note on 4.6.90: its single-contract first-read change cut cached-file reads by 79% in that backtest, but the wall time of a warm 15-minute run did not change (the reads ran in parallel with the loop); a 1-minute run was 15% faster.

## 4.6.90 - 2026-11-18

### Changed
- **Faster Alpaca option backtests, warm or cold.** The first read of a single option contract (a nearest-strike leg, an order, a fill) loads its trades from the month a week before the simulated date instead of from the backtest start. In a two-year backtest each contract used to read one cached file per elapsed month, nearly all from before it was listed (3,648 files for a weekly QQQ call spread). Earlier trades still load when a lookup needs them, so results are identical. The option fill estimate also looks for the contract's last real trade in its newest 60 minute bars (5 daily bars) before asking for its full week of history, which gives the same trade and no longer forces that older history to load. Tests: `tests/test_alpaca_option_first_load_month.py`, `tests/backtest/test_alpaca_option_first_load_month_identical_results.py`, `tests/test_option_last_real_trade_staged_lookback.py`.
- Options: the log line for an option priced at its last trade (data sources with trade bars and no bid/ask, such as Alpaca option history) now says this is the normal backtest price. It used to say "last-price fallback ... missing bid/ask quotes", which AI agents reading the log reported to customers as a problem. Pricing is unchanged.
- SEC fundamentals: when stored daily fundamentals rows cover a backtest date, `get_metrics_table` uses only them. A company the table leaves out (no filing data or no reliable close) has no value instead of being priced live, so an S&P 500 market-cap screen no longer downloads price history for hundreds of companies. Dates no table covers are computed as before; `LUMIBOT_SEC_METRICS_HISTORY=0` turns stored tables off.

## 4.6.89 - 2026-11-18

### Fixed
- SEC fundamentals: a company that had filed nothing yet on the backtest date no longer loads price history for its price metrics (market cap, P/E, P/S, P/B are None either way). A market-cap screen over the S&P 500 starting in 2010 used to download prices for every company not yet filing in XBRL.

## 4.6.88 - 2026-11-18

Deploy marker: 0cb6049770ad30c03da8eb31c13772c95e855be7

### Added
- Stored daily fundamentals for fast screens: `lumibot.fundamentals.metrics_history.build_metrics_history` and `save_metrics_history` store every ready-made metric (market cap, P/E, revenue growth and the rest) per symbol per trading session, each row being `get_metrics` at that session's 16:00 New York close with that day's traded close. In a backtest, `get_metrics_table` reads a usable stored row instead of loading SEC files and price history for every candidate, so a "biggest companies" or P/E screen over many symbols needs prices only for the stocks it buys. A row is seen only after its session closed and is never used more than 7 days later; symbols, dates and metrics with no stored row are computed as before, and `prices=` still wins. Off switch for emergencies: `LUMIBOT_SEC_METRICS_HISTORY=0`. Tests: `tests/test_sec_metrics_history.py`.

### Fixed
- **Daily backtests no longer ask the data provider for future dates.** A daily window that ended tomorrow (a backtest ending today, or the padded window of a daily gap repair) sent a page dated in the future, which can only come back empty and first waited in the shared download queue (observed 18 to 98 seconds per request). Daily requests now end at the current time, and a window with no finished session is not requested. Bars returned are unchanged. Tests: `tests/test_ibkr_daily_edge_requests.py`.
- **An empty pre-listing window is asked once, not on every run.** A wholly past daily window before the first cached bar that comes back empty (or with no usable bars, not a temporary failure) is remembered in the shared cache for 7 days. Windows that ended less than 7 days ago are never remembered, so a later bar is never hidden. Markers are never returned as bars. Tests: `tests/test_ibkr_daily_edge_requests.py`.

### Changed
- **One asset without history no longer fails a multi-asset backtest (owner-approved).** When an asset has no bars on a date (not listed yet, delisted, unknown symbol, or the provider returned nothing) while other assets have data, the strategy gets no price for it there and cannot trade it, one WARNING names the asset, and `settings.json` `data_health.skipped_assets` lists it with its date range and reason. No price is invented. The run still fails when no asset had any data, and a temporary download failure still fails it. Previously a 60-symbol top-N backtest over 2020 to 2026 completed all 2,513 days and was then marked "Required historical data unavailable" because one symbol had not listed yet on the first day. Tests: `tests/test_backtest_skipped_assets.py`, `tests/test_backtest_unknown_symbol_health.py`.

## 4.6.87 - Unreleased

### Fixed
- **ProjectX (Topstep) brackets: a filled entry no longer looks active forever.** `create_order(..., order_class=BRACKET)` builds two local exit placeholders. ProjectX never sends them; it places its own take-profit and stop after the entry fills. The placeholders stayed "unprocessed", so the filled entry still reported `is_active()`, a strategy that cancels its own unfilled entries kept trying to cancel it, and every order sync looked the placeholders up at the broker (each live iteration took about 225 seconds). The placeholders are now dropped at submission, and the real exits carry `parent_identifier` set to the entry, so a strategy can link its exits to its entries. Tests: `tests/test_projectx_bracket_native_children.py`.
- **A repeated cancel event no longer tracks the same order twice.** Each extra cancel confirmation appended the order to the canceled list again, which logged "Multiple orders found in lumibot with the same identifier" every minute for a strategy that re-cancelled an order. Applies to every broker.
- **Routed backtests: option chains and intraday snapshot quotes now follow the `"option"` route.** The mixed data source inherited the ThetaData source's `get_chains()` and snapshot-quote path, so a map like `{"default":"ibkr","option":"alpaca"}` still asked ThetaData for chains and snapshot quotes, and option backtests failed at their first chain lookup when ThetaData was unavailable. Chains now come from the routed option provider (ThetaData, Alpaca or Polygon), and a provider without option chains raises an error naming it; there is no fallback to another provider. Maps that route options to ThetaData are unchanged.

## 4.6.86 - 2026-11-17

Deploy marker: 3e03a0560b5f958b99fef3913e7b619a66afbac0

### Fixed
- ⚠️ **Routed stock and index prices now move during the day in intraday backtests.** With a routing map that sends stocks or indexes to a non-Theta provider (for example `{"default":"alpaca","index":"ibkr"}`), `get_last_price()` and `get_quote()` were pinned to daily bars, so an intraday strategy read the previous session's close all day (an SPX 0DTE run read 7376.86, the prior close, at 10:00 and 15:45 on a day the index traded 7422 to 7577, and picked its strikes off that). Once a run steps intraday these lookups use intraday bars. Daily runs, and lookups before intraday cadence is seen, keep daily bars. If the provider returns no intraday bars, the daily close is used and a one-time `[ROUTED][INTRADAY_UNAVAILABLE]` warning says so. What changes in existing results: intraday option strategies with a routed stock or index underlying now see the real intraday underlying price, so strike selection, intraday rules and stock fills change toward the live result; the first such lookup per symbol loads that symbol's intraday history for the run window, which can add download time. Option expiry settlement already used the expiry day's closing index level and is unchanged.
- **Weekly index options use their weekly root (SPX -> SPXW, NDX -> NDXP, RUT -> RUTW, VIX -> VIXW).** An SPX option expiring on a non-monthly date got no price and no trades in Alpaca backtests, because Alpaca lists those contracts under SPXW. One shared rule (`lumibot/tools/index_option_roots.py`) now picks the root from the index and expiration for Alpaca backtesting, the Alpaca live broker and data source, and the Tradier and Schwab brokers and data sources. Monthly AM-settled contracts keep the index root (including the Thursday monthly when the third Friday is a holiday); XSP and an explicit SPXW are unchanged. What changes live: Tradier and Schwab order symbols change for weekly SPX/NDX/RUT/VIX options only. The Tradier and Schwab change is unit-tested only and has not yet been proven with a real order at either broker.
- **IBKR contract lookups: a stored "no such contract" answer no longer blocks a fixed lookup.** Misses carry a lookup version and expire; gateway or error answers are never stored as misses. A share class like BRK.B that failed before the 4.6.83 share-class fix now finds its contract.
- **Yahoo corporate-action lookups ask share classes with a dash (BRK.B -> BRK-B).** The dot form failed and was retried every simulated day, which made multi-year stock backtests with a share-class symbol take hours.
- **Working orders on expired option contracts are now canceled.** An option order that never filled (no prints for the contract, or a limit never reached) and had no position behind it stayed active forever with no fill, rejection or cancel. It is now canceled at expiry with the reason on the order (`[OPTION_EXPIRY][CANCEL]`); multi-leg packages are canceled whole.

### Performance
- **Alpaca option chains are cached per underlying and expiration month** (memory, disk and the shared cache) instead of per simulated day. Chains are unchanged; a 2-year synthetic run goes from 48 listing calls to under 30.
- **Faster option fills in backtests, same results.** The fill path read the same contract and underlying bars many times per bar (every leg of every waiting package, every estimate step). Each (contract, length) is now read once per bar and reused, and the "did this bar trade now" check runs over the whole window at once instead of row by row. On a synthetic run with two waiting packages the order-fill path made 661 history reads instead of 2,241; the trade log and every per-minute account value are byte-identical (`tests/backtest/test_option_fill_path_memo_identical_results.py`). Account valuation reads are unchanged.

## 4.6.85 - 2026-11-17

Deploy marker: 950105a5859b0e60b7ba0217eb88853c569bf2ee

### Fixed
- IBKR daily history: the 5-day minimum age before a session can be remembered as confirmed missing is now measured on the exchange calendar (New York) instead of the UTC date. After 7 PM New York the UTC date is a day ahead, so a session 4 days old could be marked one day early.

### Release note
- 4.6.84 was tagged but not published: its release tests hit that date boundary. 4.6.85 carries everything in 4.6.84 (including the live futures session fix) plus this fix.

## 4.6.84 - 2026-11-17

Deploy marker: 24d02fd89098ecb0b17118158b0822e5d05d1b6f

### Fixed
- Live futures bots: a live bot on a calendar whose sessions open the evening before their date (`us_futures`, for example ProjectX/TopstepX) no longer crash-loops when started after the 6 PM ET reopen. `get_time_to_close()` measured to today's calendar row, which had already closed while the market was open, so it went negative, and the executor then tried to move the clock with `_update_datetime`, which only backtesting brokers have (`'ProjectX' object has no attribute '_update_datetime'`). The bot never ran an iteration. Time to close and `market_close_time()` now use the session that is open now, and the clock nudge runs only for backtesting brokers. Backtests are unchanged.
- IBKR daily history: a session the provider answers around but has no bar for (it returns the days before and after) is now stored with the cached file as a confirmed-missing marker, never a price, and is not asked again for 30 days. Before, the answer was thrown away, so every backtest (and every parallel backtest) asked for the same old session again and waited for it. Sessions from the last 5 days are never marked, and a failed or empty request stores nothing.
- IBKR daily history: bars joined into one daily series must be on one price scale. When a fetched page and the cached bars (or two pages of one fetch) differ by a whole split factor on the same sessions, or in the one session where they meet, the fetch now fails visibly and nothing is merged or stored. Before, such a page was stored, so one file could hold years of prices at ten times the scale of the rest (seen after a 10-for-1 split), which made market cap ten times too large and booked a fake loss at the join. No price is ever changed by this check, and moves inside one provider page are not judged.
- IBKR history: while a backtest waits on a history request, its progress heartbeat now reports the download as active (symbol, bar size, queue position and estimated wait) instead of an empty `download_status`, so a run that waits on market data no longer looks frozen.
- IBKR daily history: after one gap repair request misses its queue deadline, later repairs in the same run do not wait for 120 seconds, so a busy data line costs a run one repair wait instead of one per symbol. The run continues with the bars it has and the repair is tried again later.

## 4.6.83 - 2026-11-17

Deploy marker: cd39397acd7998874a8ddaebe4b086a9f1702eb2

### Fixed
- IBKR: a stock share class written with a dot or a dash (for example `ABC.B` or `ABC-B`) now finds its contract. IBKR lists share classes with a space, so the lookup found nothing and the symbol had no price history.
- Backtests: a multi-leg `SMART_LIMIT` package on option data without bid and ask no longer waits until its timeout cancels it when one contract did not trade on the bar. The log already said the order was downgraded to market, but the market-style fallback needed a bar open for every leg, and it filled legs one after another, so an earlier leg could fill while a later one could not. The fallback now prices every leg first and fills the package whole or not at all. A leg with a bar still fills at that bar's open. An option leg without one is priced as a multi-leg market order prices it (a quote or trade on the current bar, else the model estimate) and is marked `estimated` in the trade log and price-source counts. Packages whose legs all had bars fill exactly as before. Documented in `docsrc/smart_limit.rst`.
- Total Return in `*_tearsheet.csv` and `*_tearsheet_metrics.json` keeps two decimals like every other row. It was written as a whole percent, so an account that went from 100,000 to 101,673 read as `2%` next to `CAGR 6.81%`. The figure is refined only when the compounded return of the same series rounds to the whole percent already shown; otherwise it is left as written. The HTML page is unchanged. Documented in `docsrc/backtesting.tearsheet_html.rst`.

### Added
- Read-only fallback cache: `LUMIBOT_CACHE_FALLBACK_MODE=prefer_larger` reads the fallback copy of a cache file when it is larger than the primary copy of the same key, so a cache that holds a short copy of a series borrows the fuller one instead of downloading the difference. Default behaviour (`readonly`: fallback only on a miss) is unchanged; the fallback is never written.

## 4.6.82 - 2026-11-17

Deploy marker: 920fefbdcd993495ed96ccb8772e98a84922ece4

### Changed
- Backtests that rank a large stock universe by SEC fundamentals every month are faster, with the same results. Measured on a warm hosted run (top 5 of 503 stocks by market cap, 10 years, Alpaca daily bars): 767 seconds, of which 229 in the first rebalance and about 2.7 per later rebalance. Four causes are removed here. (1) Every daily price lookup on Alpaca data converted the whole trading calendar to dates to find one session (about 1 ms per price, 503 prices per rebalance, and every position on every simulated day); the calendar is now indexed by date once. (2) Exact filing times were read from each company's whole submissions file (hundreds of kilobytes) one company after another inside the loop; they now come from a small per-company file (`sec/submissions_acceptance/`, same freshness rules) and a table loads the ones it needs together. (3) Share counts filed per share class were read from each filing's XBRL data (megabytes) on every backtest; the counts read from a filing are now kept per company (`sec/cover_share_counts/`) in the local and shared cache. (4) Each stock symbol's daily frame logged several pandas `SettingWithCopyWarning` lines while it was built, and every cached bar partition built a new empty frame before decoding. On a warm local cache the monthly table for 503 companies went from 0.69 to 0.33 seconds; the 13 tables compared are identical value for value. Documented in `docsrc/fundamentals.rst`.

### Fixed
- A backtest without a benchmark now gets its own performance numbers. With `benchmark_asset=None` (common for futures runs), or with a benchmark that had no prices for the tested window, the tearsheet step wrote a placeholder page and a metrics file saying `unavailable` / `insufficient_data`, although the strategy's daily returns were all there, so nothing downstream could read its Sharpe ratio, Sortino ratio or drawdown. The strategy's numbers are now written whenever its return series exists. A missing, non-overlapping or flat benchmark only leaves out the comparison, and `*_tearsheet_metrics.json` says so in `metadata.benchmark` (`status: unavailable`, `reason: no_benchmark`, `benchmark_does_not_cover_window` or `benchmark_is_flat`); benchmark returns are never invented. Runs with a covering benchmark are unchanged. Documented in `docsrc/backtesting.tearsheet_html.rst`.

## 4.6.81 - 2026-11-17

Deploy marker: 14cac31043f0bac29bf27547235cc5cc0f2bbefd

### Changed
- Backtests that read a built-in indicator on every bar are much faster. `self.indicators.supertrend(...)` (and 25 other built-in indicators) used to be recalculated over the whole history seen so far on every call: a three month backtest on 5 minute bars spent 85% of its simulation there (about 18,900 calculations over up to 10,000 bars each). In a backtest these indicators are now calculated once over the stored bar series and the row of the current bar is read. The row of a bar depends only on that bar and earlier ones, so the value is the same number and no later bar can reach it; `tests/test_indicators_call_cost.py` compares both paths bar by bar for every listed indicator, on a series read from its first bar and on a moving 10,000 bar window. Indicators that are not prefix-stable (for example `stoch`, `t3`), running totals and rolling sums on a moving window, custom functions, the first 500 bars and live trading keep the bar-by-bar calculation. Results do not change. Documented in `docsrc/indicators_backtesting.rst`.

## 4.6.80 - 2026-11-17

Deploy marker: ca0d6f57514998779f437a84bf428deb65770ae1

### Fixed
- Futures backtests on 5, 15 or 30 minute bars no longer wait on provider requests for closed sessions. The futures cache hole check added in 4.6.76 measured gaps with a one minute step on every intraday series, so on multi-minute bars each weekend and holiday close looked like a hole (the last 5 minute bar before the 17:00 ET close starts at 16:55) and was requested again in every backtest: a three month MNQ run on 5 minute bars sent 23 requests that could only come back empty before its first simulated bar, about 10 minutes of waiting. Gaps are now measured in bars of the series and need two hours of open exchange time, so closures are never requested; one minute series behave as before. A real hole the provider answers with no bars gets a dated note in the cache (never a price) so later backtests do not ask again for 24 hours; a failed request writes nothing and is retried. Documented in `docsrc/backtesting.ibkr.rst`.

## 4.6.79 - 2026-11-17

Deploy marker: 231864e2cc8492fa3de72c2f21d664e18fc98f0a

### Fixed
- Option backtests: an order for a deep in-the-money contract with no quote and no trade on its bar now fills at a labeled estimate instead of never filling. When the contract's last real trade was at or below its value with no volatility (it printed while the underlying was somewhere else in that bar), no volatility explains it and the estimate used to be skipped; the order, and every multi-leg package containing that leg, then stayed open until expiry (in a one-year monthly call ratio spread 4 of 10 expiry-day closes never filled, and one sold call was assigned into 100 short shares). The trade carried no time value, so the estimate is the contract's in-the-money value at the current underlying price, marked `price_source="estimated"` and counted in `optionFillPrices`. All legs of a package still fill on the same bar or not at all; a real quote or trade on the bar still wins; a print above anything a volatility can reach still gets no estimate. Documented in `docsrc/backtesting.how_orders_fill.rst`.

## 4.6.78 - 2026-11-17

Deploy marker: 2998bad9c2da92dd74c9f2df3b33225a6b2656b2

### Fixed
- `fundamentals`: one filing at the wrong scale (EPS a thousand times too large with the share count a thousand times too small) is no longer read as a stock split followed by its exact reversal. Share counts, EPS-based ratios and market cap for that company were `None` (or on the wrong share basis) for the months around the bad filing.

## 4.6.77 - 2026-11-17

Deploy marker: 587dec8f7c7e370f78bfd2717f6ca92816a4cb38

### Fixed
- `fundamentals.get_metrics` / `get_metrics_table`: market cap as of a past date is right or it is `None` with a reason. Ranking a 500-company universe by market cap in a ten-year backtest on adjusted prices put two mid-size companies first and left out the largest ones. Four causes: (1) a cover-page share count filed a thousand or a million times too large was used as filed; a filed count more than 50 times away from the company's other filed share counts is now skipped and the latest count that agrees is used. (2) Backtest prices adjusted for later splits and dividends, from a data source with no split history, were refused for every company that split later and otherwise used as if they had traded (about a third too low for a high-dividend stock ten years back); the price is now turned back into the price traded that day from the data source's as-traded closes. (3) An EPS restatement with no share count to compare was read as a stock split, which removed the company until the next filings. (4) A share-class ticker written with a dot, slash or space (`BRK.B`) was not found. Existing results change only toward the real numbers: P/E, P/S, P/B and market cap on adjusted backtest data now use the traded price. Documented in `docsrc/fundamentals.rst` ("The market cap rule").

### Added
- Backtest data sources can implement `get_backtest_as_traded_daily_closes(asset)` (and optionally `prefetch_backtest_as_traded_daily_closes(assets)`) to give the unadjusted close next to the close their backtest prices use. Alpaca backtests implement both with grouped requests for unadjusted daily bars (about 100 symbols per request, stored in the shared bar cache like every other bar).

## 4.6.76 - 2026-11-17

### Fixed
- Option backtests value every leg for the same moment. A held option contract was marked at its last trade, so one leg of a position could be valued at this bar's trade and another at a trade from hours or a day earlier while the underlying moved in between; the account value then swung for one row and came back (a call ratio spread read -56.6% and then +57.4% inside one day, with a 35-wide spread "worth" 62.71). Now a contract with a real quote or trade on the valuation bar keeps that real price, and any other contract is valued at a model estimate for that moment (the underlying's price now, volatility implied by the contract's own last real trade). On daily bars a day's first trade has no time of day, so the day's bar is used as a real mark only once the session has closed; before that the contract is estimated from earlier sessions, and today's bar is never read before the open. `data_provenance.json` counts the two kinds under `optionValuationMarks` (`real`, `estimated`). Valuation only: fills, trades and final cash are unchanged, so a closed position's profit is the same; account values between trades and the maximum drawdown can change. Documented in `docsrc/backtesting.how_orders_fill.rst`.
- Backtests: a position that has just been opened and has no market price yet is valued at its own fill price instead of being left out of the account value. Before, a new multi-leg option position could be valued with only some of its legs for one row (for example a spread opened before the open, when only one leg had a price), which showed a false one-row jump in account value and a wrong maximum drawdown. The fill price is used for valuation only and is replaced by the first real price. Positions with no known price at all are still skipped with a warning.
- Futures backtests value a position at the last real close during the quiet minutes after a market reopening instead of failing or using a stale mark, and multi-hour holes inside a cached dated-futures minute series are repaired through the normal history path (one refetch of the hole's own window).
- A strategy lookback longer than a symbol's history (200 daily bars on a newly listed ETF) no longer marks the Interactive Brokers backtest failed when the provider holds nothing before the first bar and the returned bars have no holes. `data_health.history_starts` states "History for X starts on DATE". Failed requests and holes still fail the run.
- Binance perpetual and spot backtests whose requested end is later than the last published bulk file (files arrive about a day late, so "backtest the last 3 months ending today" always reached past them) no longer fail with `PERPETUAL_DATA_UNAVAILABLE`. The run ends at the last published bar and the data provenance `notices` carry a `data_ends_before_requested_end` entry ("Data for SYMBOL ends on DATE ...") with the requested end. No bar after the last real one is filled or invented. A window that starts after the last published bar still stops with `no_data_for_window`. Documented in `docsrc/backtesting.perpetuals.rst`.

### Added
- Optional read-only fallback cache. Set `LUMIBOT_CACHE_FALLBACK_S3_BUCKET` (plus prefix and version if different) and a remote cache read that misses is retried in that second location; anything downloaded or computed is still written only to the primary cache, and the fallback is never written. `LUMIBOT_CACHE_FALLBACK_MODE=off` turns it off per run, and an unreadable fallback degrades to a normal cache miss. Cache telemetry and the run summary report fallback hits. Documented in `docs/REMOTE_CACHE.md` and `docs/ENV_VARS.md`.

## 4.6.75 - 2026-11-16

Version 4.6.74 was tagged but never published to PyPI (its release gate failed); everything below ships in 4.6.75.

Deploy marker: 2397fcc2f2b7f32b75b28902ca740d02c87b8511

### Fixed
- Interactive Brokers stock and ETF daily history now reads and fills the shared cache on a trading day. The corporate-action table (splits and dividends) used to be required through today's session, which its source cannot supply until after the close, so every run on a trading day fell back to a private, never-shared cache and downloaded each symbol's whole history again (about 2.5 minutes per stock). One session of lag is now accepted; the split list is part of the cache key, so a split on the missing day changes the key and the data is refetched. After a weekend or holiday the last closed session is still required, and two or more sessions behind stays unverified.
- An options backtest on Alpaca data that also reads an index (`BACKTESTING_DATA_SOURCE={"default":"alpaca","index":"ibkr"}`) gets its option chains, option prices and fills from Alpaca again. Such a map was handed to the routed source, which asked ThetaData for every chain and expiration. Alpaca now stays the engine and only the other listed asset types are read from their provider. Plain `alpaca` and every map with another default are unchanged.
- Native backtest partial executions continue through the remaining quantity without duplicate fills or fees. Final chunks finish the order and preserve its weighted fill price; canceled remainders and OCO protection stay respected.
- Perpetual data errors describe the selected provider's limits and explain existing native CCXT selection without suggesting a different contract or settlement currency. Routing, machine-readable reasons and successful data access are unchanged.

## 4.6.73 - 2026-11-15

Deploy marker: dadfd7128af4fd61a96de0d7869897c82160d560

### Added
- Backtest input observations retain literal last-price API results, their asset/quote identity, simulation time and unavailable reasons. History remains separate, repeated cached observations deduplicate, and scalar evidence has a 10 MiB payload budget with explicit incomplete-capture reporting. Checksums and cleanup apply without another data request or changes to trading behavior.

### Fixed
- Diagnostic capture counters now roll back with a failed batch commit, so a failed write does not consume the observation allowance or overstate exported row counts.
- Diagnostic completeness preserves earlier recording failures after storage recovers, and already-recorded scalar duplicates do not falsely report an observation-limit omission.
- Phemex funding coverage normalizes legacy hour counts and newer second counts, preventing false missing-funding warnings for an eight-hour interval. Funding payment timestamps, rates and cashflows are unchanged.

## 4.6.72 - 2026-11-15

### Added
- New documentation page, Draw Boxes, Lines, Labels and Tables from an Indicator, for the existing `self.draw` indicator drawing objects (Pine's `box.new`, `line.new`, `label.new`, `table.new`), with a working example and the 500-per-kind limit. No behavior change.

## 4.6.71 - 2026-11-15

Deploy marker: 0cd1aaa7f

### Fixed
- Perpetual archive-tail errors expose exact requested boundaries, timezone and observed candle endpoints in machine-readable detail. Callers can distinguish a UTC archive tail from their local calendar window without guessing provider coverage. Dates, data sources, fills and existing trading behavior are unchanged.

## 4.6.70 - 2026-11-15

Deploy marker: 78d0e837ae42fb72eb3d2f0169f8840fe3636b54

### Added
- Backtests can declare starting cash in a different currency through optional `budget_conversion` or `BACKTESTING_BUDGET_CONVERSION` JSON. The caller supplies the input and wallet currencies and a finite positive conversion rate, so USD, stablecoin, crypto and FX budgets initialize in the intended quote-wallet units. Optional rate provenance is retained in settings; approximate or later observations are disclosed without automatic provider lookup. Existing numeric budgets, defaults and live balances remain unchanged. See the Backtesting Function documentation for units, examples and limits.

## 4.6.69 - 2026-11-15

Deploy marker: 302404459a544927b8aa81b8b8abed3a4463cf5a

### Fixed
- Backtests no longer fail when an aware clock target uses a different timezone implementation from the broker, including a UTC end bound reached after a resting order fills. Timezone conversion preserves the same instant, fill timing and configured end of the backtest.

## 4.6.68 - 2026-11-15

Deploy marker: 8b457fdaca155f6a7d43766e954eda6a94cafc08

### Fixed
- Preserve an explicitly selected public CCXT exchange in automatically routed backtests, including native inverse and linear perpetual contracts. Existing automatic defaults and explicit provider maps remain compatible.
- Bound cached funding coverage by actual observed settlements; an empty minute no longer suppresses later funding events, and missing history remains disclosed.
- Preserve all observed funding rows when shared-cache writers overlap or publish from stale snapshots.

### Added
- Share public CCXT market metadata, sparse funding history and separately keyed historical mark candles across backtests, with native contract and settlement units. See the perpetual backtesting documentation for exchange selection and data limits.

## 4.6.67 - 2026-11-15

Deploy marker: ce795f880

### Fixed
- Binance spot and USD-M perpetual backtests retry missing archive tails when daily files become available. Previously an incomplete response could mark a longer range as cached, so subsequent runs never fetched the newly published candles. Existing rows and the shared cache identity are preserved; missing prices are still reported rather than filled or substituted.

### Added
- Full trade-event CSV/Parquet exports include optional `asset.contract_spec` JSON with authoritative derivative base, quote, settlement, face size, inverse flag and native quantity units. This makes inverse and linear contract exposure interpretable without changing order quantities or execution. Logging performs no provider metadata requests. Unavailable terms remain empty; existing columns retain their order and meaning.

## 4.6.66 - 2026-11-14

Deploy marker: b63710ac7df5df3c03a5f3d72befc067f090ec0a

### Fixed
- Futures backtests (Interactive Brokers route): a run was marked failed ("valuation bars, asked for 1 and got 0") when a position was still open after an exchange holiday halt or early close, for example the 1:00 PM ET equity index halt on Jul 3 and Labor Day. The closure check knew only weekends and the daily 5 to 6 PM ET break. Equity index, metals and energy futures now also use the exchange calendar, so the open position is valued at its last real close until the market reopens (valuation only: no bar, trade or fill is made). A gap inside a normal session is still reported as missing. Other products keep the old rule.
- Futures backtests: an order on a continuous equity index future (ES, MES, NQ, MNQ, RTY, M2K, YM, MYM) placed while the June 2026 contract was the front month never filled, so a strategy could silently skip about seven weeks. The order was bound to the third Friday (Jun 19 2026, an exchange holiday) while the listed contract stops trading on Jun 18. A contract's last trade day now moves to the prior exchange business day when the rule day is a holiday. Backtests that cover March to June 2026 change (trades that were missing now happen).
- Futures: continuous silver (`SI`) used January as a front month and stayed in a contract until mid delivery month, after first notice. It now uses Mar, May, Jul, Sep, Dec and rolls 7 business days before first notice, like gold. Backtests of continuous `SI` change (more accurate contract).

### Added
- Futures: roll rules for every commonly traded product. New: RTY, M2K, SIL, HG, MHG, PL, MNG, RB, HO, ZT, ZF, ZN, TN, ZB, UB, 6E, 6J, 6B, 6A, 6C, 6S, 6N, M6E, M6A, M6B, ZC, ZW, ZS, ZL, ZM, LE, HE, BTC, ETH, VX (months and last trade days from the exchange contract specifications, cited in `lumibot/tools/futures_roll.py`). Before, these fell to the default rule (Mar/Jun/Sep/Dec, roll on the 15th), which picked a thin or wrong contract month for metals, energy, grains, livestock and VIX, and could hold an FX contract past its last trade day. `futures_roll.contract_last_trade_date()` is new. An unknown symbol still uses the default and now logs one warning. Docs: `docsrc/futures.rst` ("How Continuous Futures Roll").
- Routed backtests (Interactive Brokers route): 5, 10, 15 and 30-minute stock and ETF bars are answered from the loaded 1-minute series when every requested bar, and the bar before the oldest one, is a finished bar of today's regular session and every minute in them traded. The answers are identical to the provider series (checked on made-up bars in tests and on local cache files: 12,112 returned bars, 0 different requests); any other request loads the provider series as before, because pre-market and after-hours bars are not equal to a rebuild. On by default; off with `BACKTESTING_INTRADAY_BARS_FROM_MINUTES=false`. Hourly bars and futures unchanged. Docs: `docsrc/backtesting.ibkr.rst`.
- Alpaca backtests: 5, 10, 15 and 30-minute stock bars are built from the cached 1-minute series instead of downloaded, when every requested bar is inside today's regular session (the bars are identical to Alpaca's: 8,448 of 8,448 measured, including a half day and a stressed week). Any other request downloads Alpaca's series as before, so results do not change. On by default; off with `intraday_bars_from_minutes=False` or `BACKTESTING_INTRADAY_BARS_FROM_MINUTES=false`. Futures are unchanged (single contracts measured identical, continuous futures not yet). Docs: `docsrc/backtesting.alpaca.rst`, `docs/investigations/2026-11-14_INTRADAY_BARS_FROM_MINUTE_BARS.md`.

## 4.6.65 - 2026-11-14

Deploy marker: 0ccb9dfbe80568fec6a2e7b8953de406c8ca0fe0

### Fixed
- Alpaca backtests: `get_historical_prices_for_assets` downloaded stock history one symbol per request. Stock bars not cached yet are now requested up to 100 symbols per request (the backtest window and history before the window), written to the same per-symbol cache files. 250 symbols: 250 requests down to 3. Bars, cache keys and errors are unchanged; a refused grouped request falls back to one request per symbol. Docs: `docsrc/backtesting.performance.rst` ("Faster scanners").
- Backtests: a grouped history call over hundreds of symbols re-serialized every history row for the market input evidence on every scan, because only 32 symbol streams were remembered (500 stocks x 200 daily bars: about 2.5 s per scan, down to about 0.24 s). Up to 4096 streams are remembered now (total remembered rows still capped) and a grouped call commits its records once. The recorded evidence is unchanged.
- Fundamentals: `shares_outstanding` and `market_cap` were `None` for companies with several share classes (for example Meta, Mastercard, Comcast, Nike), which file no single cover-page share count. Their basic weighted average share count of the latest filed period is now used; `periods` names the tag. Measured on 503 current S&P 500 members as of 2024-06-03: market cap for 481, up from 444.
- Fundamentals: `debt_to_equity` was `None` when a company files debt only together with lease obligations, files equity only including noncontrolling interest, or files its debt total only in the annual report (the latest balance sheet with both debt and equity is now used). Same measurement: 400 of 503, up from 268. Missing debt is still never treated as zero.

- Fundamentals: a ticker whose registrant changed (Alphabet/Google, Broadcom/Avago, Exxon Mobil, BlackRock, Disney) had no data before the change, because the SEC ticker map only knows today's registrant. Dates before the change now use the predecessor's filings (`lumibot/fundamentals/company_records.py`, with sources).
- Fundamentals: companies that file share counts only per class and no weighted average (Berkshire Hathaway, Visa, Constellation Brands) had no market cap. The per-class cover-page counts of the latest report are now added up into a whole-company count (Berkshire Class A counted as 1,500 Class B; other classes one for one). `get_metrics_table` gained a `cik` column so two tickers of one company (GOOGL and GOOG) can be de-duplicated.

### Changed
- Fundamentals: screens over many companies load much less data. Each company's facts are also saved as a compact file (only the facts the statements and metrics read, with filing dates) in the same local and remote cache (`sec/companyfacts_compact/`), and later runs read that first; the full SEC file is opened only for a fact outside that set. Values are unchanged (tested: identical tables from both paths). Measured for 503 companies: 1,655 MB and 14 s from full files on disk, 16 MB and 5 s from compact files; a new backtest machine with a remote cache reads 14 MB instead of 1,655 MB. Docs: "Fast screens over many companies" in `docsrc/fundamentals.rst`.

### Added
- Examples: `stock_top_market_cap.py` and `stock_revenue_growth_low_debt.py`, each covered by a full backtest on synthetic data (`tests/test_example_fundamental_screeners.py`). They use the existing `get_metrics_table` and plain pandas; docs: `docsrc/fundamentals.rst` ("Stock screener"). No library behavior changed.

## 4.6.64 - 2026-11-14

Deploy marker: 666e9485281a89f4ea032684bd21a824cc252f80

### Notes
- First published release of the 4.6.63 changes below. The `v4.6.63` tag exists but was never published to PyPI: the release workflow stopped on a test that depended on test order (see Fixed), so the version moved forward. Runtime code is identical to the `v4.6.63` tag.

### Fixed
- Tests: `tests/test_ai_option_example_entrypoints.py` no longer depends on test order. It patched a `lumibot.credentials` module object imported at collection time; when another test file in the same worker had re-imported that module, the example scripts read the fresh module and started live trading setup instead of the backtest path. It now patches the module the example will actually import.

## 4.6.63 - 2026-11-14 (tagged, not published)

Deploy marker: f9a29dc59da7d8855b6c44f1035449f1d2a54212

### Fixed
- ⚠️ Backtests: resting orders are checked on every loaded bar, also between two runs of the strategy. Stop, limit, stop-limit and trailing stop orders (including bracket, OTO and OCO exits) used to be checked only when the strategy ran (once per `sleeptime`), so a strategy that runs once a day or every 15 minutes on minute bars missed any stop or limit crossed between two runs unless the price was still past it at the next run (reproduced: daily strategy, stop at 90, a dip to 85 that recovered, the stop never filled). The fill rules are unchanged and now apply bar by bar: a stop fills at the stop price when the bar's range crosses it or at the open when the bar gaps through it, a limit fills at the limit or better, a trailing stop follows every bar's high or low, and for brackets and OCO the first exit touched wins (the stop when one bar touches both). `on_filled_order` runs at the time of the fill; an order placed from it is processed on the next bar. Only bars the backtest already loaded for that order are used; nothing extra is downloaded, and bars outside the market session do not fill resting orders. **Backtests of strategies that run less often than their bars and use stops, limits, trailing stops or brackets will change, and will usually look worse (more realistic).** Strategies that run on every bar, daily-bar strategies and market-order-only strategies are unchanged. Not covered yet (still checked only when the strategy runs): Alpaca, CCXT and Yahoo backtests, `SMART_LIMIT` orders, multi-leg packages with a net limit, and time skipped with `self.sleep()`. See "Resting orders are checked on every bar" in `docsrc/backtesting.how_orders_fill.rst`.
- ⚠️ Backtests: percent trailing stops (`trail_percent`) now only move in the favorable direction. A sell trailing stop used to follow the price down as well as up (so it almost never triggered), and a buy trailing stop never moved after it was first set. Trailing stops set with `trail_price` were already correct.

### Notes
- Speed: the between-run check finds the bars where an order can fill with array comparisons on the loaded bars and only then runs the ordinary fill code, so quiet bars cost nothing per bar. Engine benchmark, 12 months of 5-minute runs on minute bars (`tests/backtest/test_resting_orders_between_runs_speed.py`, same machine, back to back): market-order strategy 36.5 s without the check and 34.5 s with it (identical trades, zero extra broker passes); bracket strategy 71.0 s and 66.7 s (19,392 sleeps, 580 extra broker passes for 1,417 fills). The differences are run-to-run noise.

## 4.6.62 - 2026-11-14

Deploy marker: 52b0f8f80f4e970356b8aed5a1fe2a5d43802493

### Fixed
- Backtests are faster when bars carry metadata. pandas deep-copies `DataFrame.attrs` every time a column, row or slice is taken, and the routed and direct IBKR stock loaders keep the corporate-action ledger there (one entry per dividend or split), so every `get_historical_prices` and `get_last_price` call rebuilt that ledger many times (about 70% of simulation time in a profiled 12-month run). The loaders now share that metadata through read-only containers that are never copied (`lumibot.tools.frame_metadata.share_frame_attrs`). Content, equality and JSON output of `bars.df.attrs` are unchanged; the nested values are read-only (assign a new value to `df.attrs[key]` to replace one). Synthetic benchmark, 12 months of 5-minute stock bars with a 127-event ledger, 1,340 trades, identical trades and final value: 98.6 s before, 29.8 s after (`tests/backtest/test_routed_intraday_metadata_speed.py`).
- Routed backtests (`RoutedBacktestingPandas`) fill futures orders on contracts that expire inside the backtest window. A continuous future resolves to a dated contract for fills; the routed loader asked that contract for bars up to the end of the backtest, the provider pages history backward from the requested end, and a contract that had already expired by then returned nothing. The entry stayed pending and a 12-month ES 15-minute bracket strategy made zero trades. Requests for a dated contract now end at its last trading day (the rule the direct IBKR source already had), and a contract first used after a roll is loaded from a week before that moment, not from the start of the run. Covered for ES, MES, NQ, MNQ, GC, MGC and CL: bracket entry, stop and target fill on each contract across a roll (`tests/backtest/test_routed_future_bracket_fill_across_roll.py`).
- A backtest with no indicator data no longer builds an empty indicators chart. It used to import the charting library, build an empty figure and write a 4 MB page (about 7 s per hosted backtest). It now writes a small static `*_indicators.html` with the same title ("... (no indicator data)") plus the same empty `*_indicators.csv` and parquet. Backtests with any marker, line or OHLC series are unchanged.

### Notes
- Profile notes and what was left for later (cold-start imports, the per-request evidence recorder): `docs/investigations/2026-11-14_BAR_METADATA_DEEPCOPY_AND_STARTUP.md`.

## 4.6.61 - 2026-11-14

Deploy marker: c41ae51b3d3b7126025657195b8fc43dc6a55223

### Changed
- ⚠️ Backtests: estimated option fill prices (`price_source=estimated`, used only when a contract has no real quote and no real trade on its fill bar) are more accurate when the rest of the expiration is loaded. When minute trade bars of at least five other contracts of the same expiration that traded earlier in the session are already in memory, the volatility now comes from a smooth curve fitted across all of those recent trades (calls and puts separately, newer trades counting more) instead of only the contract's own last trade. For index options, in-the-money contracts are priced from the out-of-the-money side using the forward implied by calls and puts that traded at the same strike. Validated against historical quote data (691,306 contract-minutes, 64 days): for strikes from 5 delta to at the money the median error fell from 17.7 to 12.1 cents and the 90th percentile from 113.1 to 67.0 cents; the real half-spread in that sample was 10 cents. Nothing extra is downloaded, only trades before the fill bar are used, and no penalty is added. **Estimated fill prices change for options backtests that load many contracts of an expiration. Backtests that load only their own legs, daily-bar backtests, and every fill that has a real quote or trade are unchanged.** New module `lumibot.tools.option_price_estimate`. Method, numbers and limits: "How close are the estimates?" in `docsrc/backtesting.how_orders_fill.rst` and `docs/investigations/2026-11-14_OPTION_ESTIMATE_CHAIN_SMILE.md`.

## 4.6.60 - 2026-11-14

Deploy marker: b6a93499b87c216b714b3b99bca68f35d371baba

### Added
- `DATADOWNLOADER_REQUEST_CLASS`: optional label for Data Downloader requests. When set, every queued request carries it as `"request_class"` in the submit body so a downloader can group or prioritize requests by kind of caller. Unset or blank sends nothing and the submit body is unchanged. See `docsrc/environment_variables.rst`.

### Changed
- Contributor docs (`AGENTS.md`, `CLAUDE.md`): run tests with `PYTHON_DOTENV_DISABLED=1 LUMIBOT_DISABLE_DOTENV=1` when a local dotenv selects a remote data source.

### Fixed
- ⚠️ Backtests: a multi-leg option order (`submit_order([...], is_multileg=True)`, the default when every leg is an option) with market legs now fills as one package: every leg on the same bar, at the first bar where every leg has a price for that bar, or not at all. Before, each leg filled whenever its own contract next printed, so a sparse-option iron condor could open its legs days apart and hold naked short options in between. Closing packages follow the same rule. If a leg's time in force ends first, the whole package is canceled with the reason in `error_message`. Every option fill price in a backtest (single legs and packages) now belongs to the fill bar: a real quote on that bar, else a real trade on that bar, else a Black-Scholes estimate (underlying price on the bar, implied volatility from the contract's last real trade, or the nearest strike's). Estimated fills are used as computed (no penalty by default; the optional `LUMIBOT_BACKTEST_OPTION_ESTIMATE_PENALTY_PCT` setting, default 0, makes buys pay more and sells receive less), are marked `price_source=estimated` in the trades file and are counted in `data_provenance.json` under `optionFillPrices`. Before, single-leg option market orders could fill at an earlier bar's price. On sources with trade-only option history (for example Alpaca), an option order used to wait for the contract's next real trade and fill at that later price; it now fills on its own bar at a labeled estimate when the contract did not trade in that bar. **This changes results for existing options backtests that submit market multi-leg orders on thinly traded contracts.** Orders submitted one at a time are unchanged; the `submit_order` docs now say to submit spreads as one multi-leg order, and the `strangle.py` example does.
- Backtests: an option spread held to expiry with both legs in the money no longer leaves a stray stock position. Each leg used to settle alone: when the account could not pay for the long call's shares, the long leg was cash-settled while the short leg was still assigned, leaving 100 short shares per contract. In-the-money options on one underlying that deliver shares in both directions now all settle in cash at intrinsic value; options that deliver in one direction only keep exercise and assignment. See "Spreads held to expiry" in `docsrc/backtesting.how_orders_fill.rst`.

## 4.6.59 - 2026-11-14

Deploy marker: 37ce5bf80599cbbe8998ab9724f968071e2dce1b

### Fixed
- `get_orders(statuses=...)` accepts status strings, case-insensitively. `"open"`, `"active"` and `"working"` mean every still-working order (same as `Order.ACTIVE_STATUSES`); any `OrderStatus` value or name and common broker spellings (`"filled"`, `"cancelled"`, `"partially_filled"`, `"rejected"`) match that status. Unknown strings raise `ValueError` listing the valid ones. Before, any string raised `TypeError` and crashed the strategy.
- IBKR futures backtests no longer leave orders on a dated contract pending for the rest of the run. History for a dated contract was requested up to the run end; past the contract's expiration IBKR returns an empty page, so the contract's final weeks were never loaded and every fill check saw a stale bar (a CL hourly run across the October roll left 7 orders working with 1,419 pending checks). History now stops at the contract's last trading day. An order still working after its contract expires is canceled with a clear reason instead of waiting forever. Contract details are looked up once per contract per run, including failed lookups.
- IBKR history paging retries an older page that failed for a temporary reason (two more tries for that exact page, a few seconds apart) instead of stopping at once and leaving a gap for the whole run. If it still fails, the missing range is reported in `settings.json` history health as `older_history_page_unavailable` and is not requested again that run. One gap costs at most 3 provider requests.
- Alpaca options backtests on an account whose data plan lacks options history now stop with one clear message: "Your Alpaca data plan does not include options history", followed by Alpaca's own reason (new `AlpacaOptionsDataPlanError`). Before, the HTTP 403 surfaced as a generic "Failed to fetch data for <long cache key>" error. Only a 403 on the option bars request is treated this way; other errors, contract listing, stocks and crypto are unchanged. See `docsrc/backtesting.alpaca.rst`.

## 4.6.58 - 2026-11-13

Deploy marker: 5ff70f5e5057ea8f7ee32d62854291a64b7e92fc

### Added
- Routed backtests can read Binance's public bulk files (`data.binance.vision`, no API key) for crypto: set `"crypto_future": "binance"` and/or `"crypto": "binance"` in `BACKTESTING_DATA_SOURCE`. Perpetuals get USD-M candles, hourly mark prices and settled funding charged at the mark; spot gets Binance spot candles. Every zip is checked against its SHA-256 checksum. Complete months use monthly files and the current month daily files, downloaded in parallel through the shared bar cache (one cache for every user). A window past the last published day stops up front with `PERPETUAL_DATA_UNAVAILABLE` (`no_data_for_window`); funding not yet published (current month) is not charged and is listed under `notices` in the data provenance. Spot quotes are served exactly; a USD request under `binance` stops with a message naming the USDT pair instead of substituting it (USDT trades about 0.12% below USD). New route value `public` splits by quote with no API key or broker account: USD/EUR/GBP pairs from Coinbase public candles, USDT/USDC/FDUSD pairs and USD-M perpetuals from Binance bulk files. Data provenance names `priceSource`, `fundingSource` and the served symbol. Opt-in; no default route changes. The routing value `binance` previously reached Binance's live API through CCXT, which is blocked in some regions; it now uses the bulk files. See `docsrc/backtesting.perpetuals.rst`.

### Fixed
- In backtests, the stop or target of a bracket/OTO order now appears in the trade event log as `new` when it starts resting (the moment the entry fills). Before, it went to the order book with no event, so the trade log showed an entry with no protection until the stop filled or was canceled. Order behavior is unchanged.
- The saved `data_provenance.json` now keeps each route's `priceSource`, `servedSymbol`, `fundingSource` and `markSource`, and the `notices` list (for example funding not published yet). Before, the file writer kept a fixed list of fields and dropped them, so the saved file could not tell Coinbase USD candles from Binance USDT candles.
- Multi-column indicator rows (`IndicatorRow`, for example from `self.indicators.bbands`) accept both column spellings, `BBL_20_2.0` and `BBL_20_2_0`, through attribute, brackets, the new `get()` and `as_dict()` (whose keys are unchanged). Before, `as_dict().get("BBL_20_2_0")` returned `None` silently, so a strategy reading that spelling never traded. A key that really is missing now raises with the list of available keys, or for `get()` without a default returns `None` and logs that list.
- CCXT history downloads no longer pause an extra second every ten pages when CCXT's own rate limiter is on. A cold year of Coinbase 1-minute BTC/USD took 365 s and now takes about 200 s (the exchange's public limit); later runs read the shared bar cache in about 0.1 s.
- A local backtest no longer looks hung for minutes after the strategy ends when no Data Downloader is configured. With `DATADOWNLOADER_BASE_URL` unset and nothing on the default local address, a refused connection (for example the default SPY benchmark at the end of a crypto backtest) was retried for up to 15 minutes per request; it now fails at once with `DownloaderNotConfigured`. A configured downloader still retries through outages.

## 4.6.57 - 2026-11-13

Deploy marker: 7e46462269dff3742078c6c73a42b37be9137350

### Added
- `self.fundamentals.preload(symbols)` warms SEC fundamentals for a whole scanner universe in one call, downloading in parallel under the SEC's 10 requests per second limit and reporting symbols the SEC does not cover.
- Ready-made point-in-time fundamentals: `self.fundamentals.get_metric(symbol, name)`, `get_metrics(symbol)` and `get_metrics_table(symbols)` (a pandas table for scanners). TTM revenue, net income and diluted EPS, revenue growth year over year, gross and net margin, TTM free cash flow, debt to equity, current ratio, shares outstanding, book value per share, market cap, P/E, P/S and P/B, all from filings public at the backtest date. Missing inputs give None with a reason; nothing is estimated or carried forward. Price ratios use `price=` or the strategy's last price.
- `self.fundamentals.get_fact_history(symbol, tags)` returns every reported period of a fact with the value known at the backtest date, for growth and trailing-twelve-month calculations.
- `broker.supports_order(order)` (or `supports_order(order_type=..., order_class=..., asset_type=..., trailing_leg=..., stop_limit_leg=...)`) says whether a broker can place an order and how: `native` (the broker holds it, even while the strategy is stopped), `simulated` (LumiBot acts for you, only while the strategy runs), `unsupported` (refused, with the plain reason) or `unknown` (not declared). Each broker answers from one `ORDER_SUPPORT` declaration, which `submit_order`/`submit_orders` also use to refuse unsupported orders before anything is sent. A contract test checks every declaration against the broker's real request builder, and another checks the docs table against the declarations.
- `docsrc/brokers.order_support.rst` explains what simulated orders do when a strategy is not running continuously (ProjectX bracket exits and smart limit re-pricing), with tests for each restart case.
- A trailing stop can be the stop leg of a bracket or OTO order on its own: pass `secondary_trail_percent` or `secondary_trail_price` (a fixed `secondary_stop_price` is optional). Before, an OTO raised an error and a bracket silently built only its target. Backtests fill the trailing leg; brokers that cannot hold it refuse it.
- `docsrc/brokers.order_support.rst`: which broker can hold which order (stops, trailing stops, brackets, OTO, OCO), checked by `tests/test_broker_order_type_contract.py`.
- `docsrc/backtesting.how_orders_fill.rst`: how stops, gaps and bars that touch both exits are filled.

### Changed
- SEC statement calls are now in-memory lookups: each company's facts are parsed once per process into a table keyed by when each value became public. 180 statement calls (5 companies, 12 dates) went from about 25 s to 0.24 s on a warm cache.
- In backtests, raw SEC files are shared through LumiBot's remote backtest cache under provider keys (`sec/companyfacts/CIK...json`, `sec/submissions/...`, `sec/company_tickers.json`), so another backtest machine downloads nothing already fetched. A shared copy fetched before the backtest's end date is refreshed at most once a day.
- Default SEC request spacing is 0.11 s (was 0.2 s) and is shared across threads.
- ⚠️ Orders a broker cannot hold are now refused with a plain "not supported" error and nothing is sent, instead of being changed into a different order. Strategies that relied on the old behavior will see an error order:
  - Bitunix: standalone stop, stop-limit and trailing orders (were sent with no trigger price, or as market), and OCO. Use a bracket/OTO entry with `secondary_stop_price`.
  - Tradovate: trailing stops (were sent as market), and bracket, OTO and OCO orders (were sent as the bare entry with no exits).
  - Alpaca: a trailing leg on a bracket/OTO/OCO (was sent as a fixed stop) and a stop or stop-limit bracket entry (was sent as market).
  - Tradier: trailing stops and trailing legs (were sent without the trail).
  - CCXT: trailing stops on exchanges without CCXT trailing support (were sent without the trail).
  - Schwab: any order its builder cannot express (for example trailing stops) is now an error order with an error event, instead of staying unprocessed with only a log line.
  - Interactive Brokers (Client Portal): bracket, OTO and OCO orders (were sent as the bare entry with no exits).
  - ProjectX: OTO and OCO orders (the exit was dropped or merged into the entry), stop-limit legs on brackets (sent as a plain stop), and stop-limit or trailing orders now say "not supported" instead of "Unsupported order type".
- ⚠️ Backtests: when one bar reaches both a bracket/OCO target and its stop, the stop now fills (the target used to win, even when the bar opened below the stop). If the bar opens beyond the target, the target fills at the open. Results for tight brackets on coarse bars may be lower and more realistic.

### Fixed
- A filing made after the close was visible at that morning's open in backtests. Facts now become usable at the SEC acceptance time (next session's open if accepted after 4:00 PM New York), or at 9:30 AM the day after the filing date when no acceptance time is published.
- A later amendment of an older year (for example a 10-K/A) replaced the current SEC statement; statements now use the newest reporting period, and a restated value applies only once its filing is public (#1141).
- Statement fields are no longer filled from a prior-year comparative in the same filing when the current period is missing.
- P/E, P/S, P/B, market cap, diluted EPS, shares outstanding and book value per share stay on one share basis across stock splits. Filed EPS and share counts are converted to the share basis on the date asked for, and split-adjusted backtest prices are converted back to the price traded that day. Before this, a filing made before a split was paired with a post-split price (NVIDIA's P/E on 2024-06-12 came out 7.3 instead of 73.3) and a TTM could mix a pre-split 10-K with a post-split 10-Q. A split that cannot be dated gives None with a reason. New `SECFundamentals(split_history=...)` (Yahoo Finance by default, used only outside the backtest's own price data).
- A ticker the SEC now maps to a new registrant (for example a new holding company) with no filings before the date asked for gives one plain reason on every metric and a statement warning, naming the CIK and its first filing date, instead of a list of "not filed" reasons. SEC data does not link a new registrant to its predecessor, so none is guessed.
- The shared bar cache no longer downloads the same file from the remote cache (S3) again and again. It asked S3 before the local disk on every read and kept only 64 files in memory, so a cloud options backtest re-downloaded each contract's file 10 to 25 times (2,000 to 4,100 S3 requests for 35 to 80 contracts). A file this process already downloaded or wrote is now read from local disk whenever it covers the requested range; when it does not (for example today's still-open bars, which are never cached), S3 is asked exactly as before, so newer data from other processes is still found. In a 40-file, 20-read test the S3 requests dropped from 800 to 40. Every provider that uses the shared bar cache benefits.
- The shared bar cache's in-memory layer is limited by size instead of a count of 64 files. New `LUMIBOT_SHARED_BARS_MEMORY_MB` (default 256).
- Alpaca bracket and OTO limit entries are sent as limit orders (they were always sent as market).
- Bitunix stop-limit exits send `slOrderType=LIMIT` with `slOrderPrice`, and caller-built bracket/OTO child orders are read instead of dropped.
- Tradovate stop-limit orders send their limit price (`price`) along with `stopPrice`.
- A stop-limit written with `stop_limit_price` never filled in backtests and reached CCXT without its limit; one written with `limit_price` reached Alpaca, Tradier and Schwab without it. Both names now carry the value.
- Schwab stock brackets and OTO orders were never sent (their `sell_to_close` exit legs had no stock template). Exit legs now map to SELL / BUY_TO_COVER.
- CCXT sends trailing stops with CCXT's unified `trailingPercent`/`trailingAmount` where the exchange supports them.
- Interactive Brokers (Client Portal) limit and stop prices are rounded to the tick in decimal arithmetic. Float floor division moved exact prices down a tick (a 101.50 limit was sent as 101.49).
- Perpetual backtests no longer present missing funding history as zero funding. Where the source has no funding settlements for a held period (Bitunix history starts on 2024-03-04), the run logs it with a machine-readable `PERPETUAL_FUNDING_UNAVAILABLE {...}` line naming the dates covered and not covered, and the backtest analysis carries `perpetual_funding_unavailable` plus `perpetual_data_sources` (which source supplied prices and which supplied funding).
- `sleeptime` accepts the spelled-out forms bar sizes use: "15 minutes", "1 minute", "1 hour", "2 hours", "1 day", "30 seconds" (singular or plural, "mins"/"hrs" too). "15 minutes" used to crash the strategy with a bare `int()` error. "15M", "1H", "1D" and integer minutes are unchanged, and an unreadable value now raises an error listing valid examples.
- Tradovate login errors now carry an HTTP status on `TradovateAPIError.status_code`. Tradovate answers a refused username or password with HTTP 200 and an `errorText` body, so the error used to have no status and callers could not tell a bad saved credential from a crash without reading message text. A refused login now carries 401 and a login throttle (captcha) carries 429. Message text is unchanged.

## 4.6.56 - 2026-11-13

Deploy marker: 682904c2fccb666144fd1e29f8cf66c9d95f5f4d

### Added
- Indicator executors can offer whole-history computation. If the object an `IndicatorExecutor` prepares has `compute_history(bars_df)` returning one value per row per output, `self.indicators.get` calls it once per stream in backtests, caches it, reads the value at the current bar and recomputes only when the stored series changes. Live trading keeps feeding bars one at a time; objects without the method are unchanged.
- Routed backtests can read real crypto perpetual data from Bitunix's public market API (no API key): set `"crypto_future": "bitunix"` in `BACKTESTING_DATA_SOURCE`. Perpetual candles, contract terms and settled funding come from the exchange, so perpetual orders fill with leverage and margin and funding is charged at each real settlement. Opt-in only; existing routes are unchanged. Coin-margined (inverse) contracts and missing or unreachable data stop the backtest up front with a plain message instead of a silent zero-trade run. The message ends with a machine-readable `PERPETUAL_DATA_UNAVAILABLE {...}` line (reason code, source, symbol and the other `crypto_future` data sources) so tools can switch source and rerun. Paging keeps going past transient empty pages, so long minute-bar windows are not cut short. See `docsrc/backtesting.perpetuals.rst`.

### Changed
- Market data is cached once per provider for every connection. Alpaca, Schwab, Tradier and CCXT bars were cached per API key, OAuth account or broker account, so a second customer asking for the same bars downloaded them again. The cache key now holds only what changes the numbers (feed, adjustment, bar size, asset type, exchange, sandbox vs live), never who asked. Bars cached per connection before this are still read and copied to the shared key, so nothing is downloaded again. Alpaca option chains whose expirations have all passed are shared through the remote cache too.
- When a perpetual settles in a different coin than the backtest budget (for example a USDT contract with a USD budget), the rejected order now says to set the quote asset to the settlement coin. Results are unchanged.

### Fixed
- Intraday futures lookbacks in IBKR backtests now count trading bars, not wall-clock time. Asking for 63 fifteen-minute bars across the daily maintenance hour, a weekend or a holiday returns 63 real bars instead of 59 and is no longer reported as missing required data. A genuine provider shortfall is still reported.
- IBKR history requests for "60 minutes" (and 120, 180, 240 or 480 minutes) now ask IBKR for its legal hour bar sizes instead of "60min", which IBKR rejects permanently. Hourly strategies were silently getting zero bars. Hourly bars share one cache file however the timestep is written. A size IBKR has no bar for (for example 45 minutes) now fails with a clear error before any request, and a permanent bar-size rejection from IBKR is raised instead of being treated as missing data.
- Crude oil (CL, MCL) last trade dates are counted in CME business days, so months whose window holds Memorial Day, Juneteenth, Thanksgiving, MLK or Presidents Day no longer ask IBKR for a contract one day late (CLM26 now resolves to 2026-05-19). Checked against every recorded IBKR CL and MCL last trade date. When the contract registry holds two same-month entries, the one that is a real last trade date for a contract month is chosen; truly ambiguous entries still refuse.
- When the stock split lookup fails, IBKR stock bars are no longer written to the shared cache under a one-day "splits unknown" name that no later run reads. Those prices stay private to the run (still reused within it), and the data-health warning now says `split_actions_verified: false`.
- Hourly IBKR bars use one cache name however the timestep is written ("1 hour", "60 minutes"). Files cached earlier under the old `60minute` name are still read, and new writes go to the unified name.
- `Order.to_dict()` no longer recurses forever on bracket and OCO orders (the stop and target reference each other). Linked orders are written by identifier, any order graph serializes finitely, and restoring a live order checkpoint relinks the stop and target. Before this, a live bot holding a bracket could crash or skip its order checkpoint at every variable backup.
- Public docs no longer say spot-proxy perpetual routes use USD pairs or that perpetual backtesting is unfinished.

## 4.6.55 - 2026-11-13

Deploy marker: 54206e37387695440a5549b551892d0a400cde58

### Added
- Indicators can draw boxes, lines and labels anchored to bar times and prices (Pine's `box.new`, `line.new`, `label.new`, their `set_*` and `delete`), through `self.draw` in `step` and `indicator.drawings()`, plus corner tables (Pine's `table.new` and `table.cell`, nine at most). They follow forming-bar rollback, each kind keeps at most 500 objects (oldest dropped first), and `IndicatorRunner.snapshot()` carries them. Existing indicators are unchanged.

### Fixed
- Bound native Parquet decoding when combining agent trace records and close each part reader promptly. Long two-agent backtests keep every call and fill callback without decoding the complete trace into memory. Atomic replacement still preserves the previous complete file if a writer is killed.
- Preserve reconciliation and exact cancellation of accepted MetaMask perpetual orders when upgrading a legacy token registry, while retaining strict validation for new trades and token valuation.
- Deliver complete receipt-backed cash-history windows through existing report batches instead of truncating seven days of hourly funding to 100 events; retain limits for list-only brokers.
- Resolve MetaMask perpetual asset casing to unique native market identities across execution and market data, preserving journaled operation identity on retries.
- Use chain-specific native-token price identities and reject duplicate or unapproved-chain asset registrations before wallet valuation.
- Let bounded MetaMask allowance prerequisites settle under unchanged owner authority before refreshing the trade quote, retaining fee ceilings and restart replay protection.
- Project actual MetaMask perpetual fees and maker rebates into cumulative standard order costs without replaying executions or guessing currency conversions.
- Read MetaMask funding and capital ledgers through standard cash-history receipts, with scoped event identities and explicit incomplete, unavailable and unsupported states.
- Protect MetaMask qualification evidence from overwriting wallet recovery files, and check remaining journal budget for the resting-order test, entry and closing leg before signing.
- Keep qualification receipt I/O failures from bypassing owned residual cleanup or worker/resource settlement, while retaining failed verdicts and mandatory journal/financial guards.
- Restore native AI skill loading when a supported ADK tool has no optional behavior metadata; preserve that metadata when supplied without passing unsupported constructor arguments.
- Serialize broker-native UUID order IDs as text in saved order dictionaries, including parent IDs. Scheduled checkpoints no longer fail before saving strategy variables; the live order keeps its native ID and restart ownership checks remain intact.
- Require QuantStats Lumi 1.1.6 so small nonzero total returns remain visible in tear-sheet headings instead of rounding to zero.
- IBKR futures backtests no longer download a contract's history back to the start of the run when that contract is first used mid-run (the new contract after a roll). A 12-month MES run spent 30+ minutes per roll paging three months of back-month minute bars that the run never reads. The first read of an explicit contract now starts a week before the current simulation time (or at the run start, whichever is later); longer lookbacks still fetch their full window. Results are unchanged.
- Alpaca backtests connected through OAuth keep their shared bar cache when the access token is refreshed. The cache was keyed by the token itself, so every refresh started an empty cache and the next backtest downloaded and re-uploaded all its bars again. It is now keyed by the Alpaca account behind the token (one read-only account lookup per backtest); if that lookup fails the old token key is used. API-key connections are unchanged. Results are identical; only cache reuse changes.
- Polygon cached US stock, option and index coverage uses the New York trading date. Previous-evening rows after midnight UTC no longer suppress downloading the next session. Confirmed-empty dates remain checked, so unavailable sessions are not requested repeatedly. Crypto, forex and legacy cache-writer callers retain their existing date convention.
- IBKR crypto and futures backtests no longer stop with a KeyError when the quote bars have a timestamp the trade bars lack (thinly traded markets, hourly bars). Bid and ask are filled only for bars that exist; no bar is added.

### Documentation and evidence
- Publish native performance reports from audited local option-example runs and document automatic interactive charts and headless report saving.
- Preserve original native AI qualification without rerunning unrelated model cases for a provider-only repair.
- Keep public qualification and cost records free of private downstream service names.

### Backtesting and history
- A backtest that never got any price or bar for an asset it asked about (the provider does not know the symbol, or returned nothing for the whole run) now lists it in `data_health.required_failures` with the asset, the provider and a reason (`symbol_not_found` when the provider said it has no such symbol, otherwise `no_data_for_backtest`), and sets `required_complete` to false, so a host can mark the run failed instead of "completed with no trades". Option contracts are excluded (strike searches probe contracts that never traded), runs with data for every asset are unchanged, and no data is invented.
- Delta strike picks load stored option prices only for the strikes the search can reach (a band around its starting strike, widened before the search steps past it) instead of every candidate. Same strike, same prices. Warm 3-month SPY iron condor: a 10:00 entry went from 461 ms to 174 ms (median), simulation wall 38.1 s to 20.4 s, trades and stats identical.
- Fewer repeated steps per pick: the risk-free rate is looked up once per time instead of once per strike, stored option timestamps are not converted again, and already sorted shared-cache rows are not sorted again.

## 4.6.54 - 2026-11-11

Deploy marker: d802adfc087f895e272421f2b06de6cce5df875e

### Changed (live trading)
- Schwab restart without a launcher ownership id (standalone strategies): the strategy restores the open orders it placed from the checkpoint saved with its variables (same broker, account and strategy name), and their fills and cancellations reach its callbacks. In 4.6.53 nothing was restored without `broker.order_ownership_id`. Other open orders on the account (manual orders, other bots) are never adopted; LumiBot names them once in a warning, and they stay live at the broker. In 4.6.52 and earlier every open account order was adopted as the strategy's own, which could fire callbacks for orders it never placed.
- One-time gap when upgrading from 4.6.52 or earlier: orders opened before the upgrade have no checkpoint, so after the first restart they are named in that warning instead of being managed. Manage them at the broker. Two running instances with the same strategy name sharing one variable store remain unsupported.

### Backtesting and history
- The shared bar cache can remember a confirmed-empty answer: the provider answered successfully and completely with zero bars for a range that closed at least one day ago, for an instrument the provider lists. Alpaca options use it for listed contracts that never traded, so a warm 3-month iron condor made 0 option-bar requests instead of 63 (simulation 35.2 s to 30.8 s, results identical). Errors, timeouts, rate limits, truncated answers, unlisted contracts and recent days are never remembered. Markers hold no bars and are never returned as data; a marker for a range closed less than 30 days earlier is re-checked once after 7 days so a provider backfill appears. Other providers are unchanged unless they opt in.

### Agents
- Clearer agent tool descriptions, no tool behaviour change: listing option contracts does not show their Greeks or quotes, so the agent reads the exact contract before declining a listed strike; order-status watches take order identifiers and status names in separate inputs; the order-shaped profit check uses a positive quantity plus a side. Four affected real-model evals passed once each on the 4.6.54 candidate.

### Release evidence
- Verify separately published native qualification with its explicit receipt and case scope. Retain the original inference source and original receipt publication as distinct immutable commits; both digests and the reviewed candidate remain checked. This adds no model calls or trading changes.

### Fixed
- Preserve dividend and stock-split event timestamps when Pandas and Polars backtest data are aligned to a shared index. Inserted rows carry zero actions instead of repeating a prior event.
- Warn once per data object when alignment omits nonzero dividends or splits inside the retained time window.
- Reuse complete preloaded dividends in minute backtests and in daily data without split columns; future ex-dates are not lost when the first lookup builds its cache.
- Attaching observation provenance leaves the caller's original DataFrame unchanged.

## 4.6.53 - 2026-11-11

Deploy marker: a50c93e74f33bc994ca662744a76b7f49d1e1e01

### Backtesting and history
- Preserve original intraday trade timestamps through calendar alignment. Padded OHLC rows remain usable for marking but cannot create simulated fills; actual later observations and genuine bid/ask execution remain supported.
- Financial summaries retain trading costs and cash flows when several account snapshots share one timestamp. Returns compound in event order, the latest account snapshot survives consolidation, and drawdown includes losses from initial capital.
- Preserve the frequency of user-supplied bars when a daily strategy initializes. Minute observations remain minute observations, so a daily strategy runs once per session instead of once per loaded minute. Explicit provider cadence policies remain unchanged.
- Crypto backtests on public CCXT exchange candles reuse bars across runs through the shared bar cache (local file plus S3), keyed by exchange, symbol and bar size. Later runs fetch only ranges not yet cached; a repeat of a 3-day Coinbase BTC/USD minute window made 0 exchange requests instead of 15. Still-forming bars are never stored. With `LUMIBOT_SHARED_BARS=false` the local DuckDB cache is used as before.
- `self.indicators` calls in backtests no longer re-record the whole visible history as market-input evidence on every call. Rows a stream already recorded are reused (compared bit for bit first), so only new bars are serialized. A one-month, one-minute SPY/QQQ RSI strategy went from 36.5 to 4.5 ms per indicator call locally (custom indicators 35.5 to 4.1 ms); indicator values, trades, stats and the market-input evidence files are byte-identical.
- CCXT candle pages are de-duplicated by timestamp only. Two minutes with identical prices and volume are both real candles; one of them was dropped before. Shared-cache reads keep the exchange's full price and volume precision (the local DuckDB cache stores three decimals).
- Faster options backtests with identical results. Held option legs are priced from in-memory arrays, cache rows are validated with numpy, partitions are read with pyarrow, batched option answers are split in one pass and a prefetch logs one summary line instead of one line per contract. On a warm 3-month iron condor, simulation time fell from 50.8 s to 31.3 s; trades, stats and tearsheets match the previous code for option, stock and crypto strategies.
- A profiled backtest's yappi export folds all threads into one row per function and keeps the top 5,000 by total time, so the export no longer grows memory with every thread (160 MB to 2 MB on a 16-thread profile).
- Outside regular option hours, portfolio valuation reports positions valued at their last real mark in one warning per session instead of one per contract. Valuation only: no bar, trade or fill is created.
- Split oversized multi-asset history chunks across the data source's existing worker pool. Honor each call's lower worker limit with bounded submission, preserving per-asset results, quote identity and request pacing.
- Polygon history downloads skip chunks whose dates are all already cached, so warm reruns make far fewer requests (17 to 4 in the regression test).

### Added
- Live fill diagnostics include event quantity, cumulative quantity, the broker's reported filled count and the actual observation source. Contradictory counts, unowned callback attempts and feed loss with open orders produce warnings without suppressing trading. Existing runtime telemetry includes a bounded live-order health summary and emits a final summary on cleanup; unmeasured full-basket, hedge and cancellation-deadline fields remain explicitly unknown.
- Live runs log one `[OrderFillProof]` INFO line per fill, `[OrderContradiction]` warnings for contradictory broker counts and an `[OrderRunHealth]` summary at shutdown.
- A generic `Broker.on_order_observation` application hook exposes broker evidence without adding storage, credentials or infrastructure to the public library. Schwab invokes it on real REST observations; consumer failures do not stop order processing.

### Fixed
- New provider rows appended to aligned history keep their own source timestamps and observed status; prior calendar padding remains non-executable. This preserves futures marks after weekend history refresh.
- ProjectX restored order history receives its verified strategy attribution during synchronization, allowing a complete protective-generation ledger to clear an earlier incomplete-history hold without adopting another owner.
- Polygon quote reads warm current minute data before reading after daily research, so a cached daily close cannot stand in for an available current quote.
- Shared options guidance uses the ordinary one-order path for a single contract, preserves signed quantity adjustments, and distinguishes cash collateral from option-premium units. Profit-condition readback labels cash amounts and the selected threshold without changing saved conditions or dispatch.
- Schwab account-wide order reads no longer import another instance's or a manual order into local strategy state merely because its display name or tag matches. Submitted orders, explicitly checkpointed recovery and children of verified parent orders retain ownership, including arbitrary user order tags. Automatic recovery requires a bound instance and account identity. Normal variable backups preserve those order identities and already delivered fills, without replaying historical fill callbacks. Broad account inspection remains available.
- Polygon backtests no longer hand placeholder rows (dates the provider had no data for) to the strategy as real bars when every requested date is already cached.
- A failure while recording Schwab cancel timing no longer hides the broker's actual cancel result or error.
- Live order callbacks require a locally tracked identity. Schwab order reads preserve returned DAY/GTC/open/close duration metadata instead of replacing it with a default; explicit order durations and other brokers' account-history recovery remain supported.

### Changed
- Live order checkpoints are saved in strategy variables under `_lumibot_order_state`. After a restart they are restored automatically only when the application sets a stable `broker.order_ownership_id`; otherwise a warning is logged and orders open before the restart are not tracked again (before, Schwab re-tracked its own tagged open orders by name). Schwab accounts configured only by account hash use that hash for checkpoints. See docs/ORDER_OBSERVATIONS.md.
- Contributor instructions: committed merge-conflict markers removed from AGENTS.md.

## 4.6.52 - 2026-11-11

Deploy marker: e2675359fb53fb56c6bcc4e23aac79334e97ac2f

### Release tooling
- Keep historical qualification tests and SDK validation bound to their immutable original evidence when the current release receipt changes. Defer telemetry imports until their first use so class-only startup retains its existing dependency contract.
- Retain native model proof by an explicit author decision bound to the exact reviewed candidate and case list. The verifier preserves original source, receipt bytes and call evidence without demanding new inference for unrelated files or diagnostic counters.
- Reuse the original full repetitions in an immutable published native receipt when establishing later regression evidence. Preserve the original source, calls, usage and timestamps; reject invalidated, failed, funding-mismatched or SDK-mismatched proof. Parallel native fixtures now own separate Parquet export prefixes.
- Verify original stability together with the author-listed current regressions. Synchronous in-memory model fixtures retain their native evidence across changes to the unused threaded runner and provider cache; this does not qualify those components or historical backtests.

### Added
- Agent attention watches, quiet polling and event-driven team dispatch support inexpensive monitoring while the trading agent retains decisions and order ownership. Saved watches and pending order identities survive normal strategy state restoration.
- Slim AI examples for an overnight iron condor, bull call vertical and two-long/one-short call package, with explicit per-contract historical-backtest fees. Shared options guidance covers exact-leg quotes, signed Greeks, package units, liquidity, payoff interpretation, assignment and pending-exit protection.
- Agent tools expose batch quotes and independent order submissions alongside atomic multi-leg submissions.

### Added
- Backtest stocks and ETFs on the daily price history of your own broker connection: `BACKTESTING_DATA_SOURCE=schwab` or `tradier` (classes `SchwabHistoryBacktesting`, `TradierHistoryBacktesting`, both built on one generic `BrokerHistoryBacktesting` with per-broker adapters in `lumibot.tools.broker_history`). Each stock's daily bars are downloaded once per backtest through the shared bar cache of that connection, stamped at the 16:00 New York close like the Yahoo daily source, and served point-in-time. Limits fail loudly with the limit named: stocks and ETFs only, daily bars only for now (minute requests name the broker's depth), Schwab daily history from 1985, 120 requests per minute per broker with bounded waits on rate-limit refusals. Never switches source and never fills a missing day. Prices are split-adjusted only and cash dividends are not credited. Live parity with Yahoo across the NVDA 2024 split: same dates, closes within 0.39%. See docs/BROKER_HISTORY_BACKTESTING.md.

### Changed
- A filled multi-leg (combo) parent order now ends with a final row in the backtest trade-event files (`*_trade_events.csv/.parquet`, `*_trades.csv/.parquet`), with status `legs_filled` and no filled quantity. Before, the parent's only row was `new`, so views that show each order's last row (progress, order lists) showed every combo as pending forever. The legs keep their `fill` rows. `legs_filled` is not a fill status and the filled quantity is empty, so tools that count trades from these files (downstream counters use fill/filled/partially_filled/partial_fill statuses or a nonzero filled quantity) count the same trades as before; trades.html markers are unchanged (`legs_filled` is not a marker status).
- Faster trades.html on long minute backtests: the time axis is encoded once and shared by every line, instead of plotly copying a column of timestamps for each line. The file is the same apart from plotly's random element ids. On a 12-month one-minute put spread (98,000 points) building trades.html went from 4.5 s to 1.3 s locally, and the whole end-of-backtest analysis from 6.6 s to 3.3 s.
- First-run Interactive Brokers stock and index intraday downloads start their first page at the last session close when the requested window ends in closed time (usually midnight New York). Before, the first page ended at midnight, reached back only to about 07:20, and split the last session over two pages. The bars are the same; a one-month minute download takes one request fewer (24 to 23 on a local downloader stand-in, about 2 s on production's lane).
- Every backtest writes `<run>_telemetry.json` beside its other output files: wall seconds per phase (data setup, simulation, end-of-run reports, waiting for cache uploads), trading iterations with the slowest one and its simulated time, and per data source and asset class the provider requests, seconds waiting on the provider, rows, retries and rate-limit or backoff waits, plus reads, hits, misses, bytes and uploads for each cache layer (shared bar cache, its S3 side, the S3 backtest cache, Alpaca's files and option chains). Counts and seconds only: no hosts, buckets, keys, symbols or account data. Always on; about 0.4 microseconds per iteration and 0.5 microseconds per provider or cache event (about 40 ms on a 12-month minute run). Field names are stable (`schema: lumibot.backtest_telemetry/1`). See docs/BACKTEST_TELEMETRY.md and the Telemetry JSON page in the backtesting docs.
- Backtests log a `[SHARED_BARS][SUMMARY]` line next to `[REMOTE_CACHE][SUMMARY]` with the shared bar cache's own work: provider reads, S3 hits and misses, bytes, uploads and upload errors (again at exit if uploads were still pending). Alpaca, Schwab, Tradier, ccxt and Interactive Brokers live data use this cache, which reads and writes S3 itself, so the older summary showed `misses=0 uploads=0` for Alpaca runs while their repeats were served from S3.

### Fixed
- Schwab canceled/replaced execution activities no longer count their canceled quantities as fills. Genuine fill activities, per-leg fill prices, older responses without an execution subtype and fills preceding cancellation remain supported. A confirmed complete execution arriving with a cancel/error status delivers a full-fill callback instead of a partial-fill callback followed by cancellation.
- Preserve exact selected option leg quantities through ratio-weighted package pricing, simulated net-limit checks and supported broker submissions. Child cancellation reconciles the package parent without discarding filled exposure or working siblings.
- A non-trading researcher with a final answer can hand that answer and disclosed optional-tool errors to the trader; missing answers and actual provider failures remain visible failures.
- Routed (BotSpot Auto) Interactive Brokers stock and index minute and hour backtests load the same five-day buffer before the backtest start as the Interactive Brokers source. The prefetch began at the backtest start, and the lookback count assumes one bar per minute, so a short lookback at the first session open (for example 20 one-minute bars at 09:31) saw only that morning's pre-market prints for a thinly traded stock, and the run was marked failed with insufficient required history. A cold run now asks for a few more one-minute pages (21 to 23 on a one-month local stand-in run).
- Stock-trading guidance distinguishes quote request time from source observation time, preserves exact authorized limits and avoids treating a prior-session quote as current execution evidence.
- Daily-cadence stock limit orders use loaded current intraday execution data instead of stale daily quotes. Daily-only limits use the session open while forming and the completed OHLC range only at the known calendar close. Missing observations leave orders pending; cash, positions and fees follow actual fills. A native broker regression and real-model pending-order eval cover the failure.
- AI model-request timeouts now reach the managed model's HTTP transport. Disabling the request timeout no longer leaves an independent 120-second socket timeout; finite configured timeouts are preserved. Existing injected transports retain their three-argument interface.

## 4.6.51 - 2026-11-11

Deploy marker: cc6310f2cb08c2293652390df3c59a9e48019f9f

### Release tooling
- `scripts/qualify_agent_evals.py create` with a release scope builds the receipt for the listed cases and their own judge-calibration controls only, instead of requiring calibration of the whole catalog. A scoped receipt verifies only against exactly its listed cases; without a scope the whole catalog is still required.

### Changed
- **Trades and results change for strategies that pick strikes by delta, in backtests and in live trading.** `OptionsHelper.find_strike_for_delta` now returns the listed strike whose delta is closest to the requested delta. Before, the search tried a few strikes near an estimate and stopped once one was within 0.02 of the target, so it could return a strike up to about 0.12 delta away while a closer strike was listed. Candidates are the listed strikes from $20 below to $30 above the underlying that have a real price. The search starts at the strike nearest a Black-Scholes estimate and walks outward on each side until three priced strikes in a row are past the target and farther from it than the best so far; since delta falls as the strike rises, no strike beyond can be closer. On the week below this gave the same strike as checking every listed strike in all 780 picks. Ties go to the smaller absolute delta (further out of the money), then to the lower strike. Strikes with no price are skipped; no price or delta is ever estimated. Live trading and backtests use the same rule, so the same prices give the same strike. The pick is remembered for the current bar only, not for the rest of the day. Measured on one week of recorded SPY option prices, 780 picks (call 0.16, 0.30, 0.5; put -0.16, -0.30; every 15 minutes), 415 picks changed:

  | Distance from target delta | median | 90th percentile | worst |
  |---|---|---|---|
  | Before | 0.0133 | 0.1026 | 0.1180 |
  | After | 0.0049 | 0.0118 | 0.0252 |

  The new pick was never farther from the target than the old one. With the Black-Scholes speedup below, a delta pick takes about the same time as before (one-week minute run: 9.6 ms per pick before, 8.9 ms now). Example: a 0.30 call request on 2026-10-19 at 09:30 returned the 772 strike (delta 0.370); it now returns 775 (delta 0.275). A one-month SPY iron condor (2026-09-01 to 2026-09-29, 0.16 delta shorts) kept its 124 fills, with 87 of them at a different strike.

  Live calls per pick, measured read-only against Alpaca paper market data (SPY, same-day expiry, 2026-11-11 10:20 ET with the market open, three runs each; times vary with the API):

  | | put -0.16 | call 0.30 |
  |---|---|---|
  | Before (probe search) | 19 quote requests, 1.3-2.0 s, strike 748 or 749 (delta about -0.04 to -0.06) | 13 requests, 0.6-0.9 s, strike 758 |
  | After, data source with bulk quotes (Alpaca, Schwab) | 1 request, 0.38-0.41 s, strike 752 (delta -0.168) | 1 request, 0.04-0.13 s, strike 758 |
  | After, data source without bulk quotes | 16-20 requests, 1.5-1.8 s, strike 752 | 12-13 requests, 0.6-1.1 s, strike 757 or 758 |

  Strike 752 is the closest listed strike to -0.16 on those quotes (0.008 away; the old pick was about 0.12 away).
- Greeks are computed for the current minute's inputs instead of reusing a value from the same day, in backtests and in live trading (any data source that computes greeks locally). `DataSource.calculate_greeks` cached per day on prices rounded to cents, so a later minute (or a price within half a cent) got greeks computed for other inputs. On one week of recorded SPY option prices, 67 of 6,948 greeks values change, each to the value for its own inputs.

### Added
- `AlpacaData.get_quotes(assets)`: latest quotes for many assets, up to 100 option contracts per request, used by `Strategy.get_quotes` and by `OptionsHelper` delta picks in live trading. Each quote is the same `Quote` that `get_quote` builds; a contract with no quote maps to `None`. Request failures raise.

### Fixed
- A delta pick extends candidates it loaded on an earlier day together (one request per covered day and 100 contracts) instead of one shared-cache read per contract. One-month SPY iron condor, repeat run on a fresh container against a local S3 stand-in: 28.1 to 25.7 s at 50 ms per request (same at 30 ms); trades and portfolio values identical.
- Long Alpaca option backtests no longer slow down month after month. A delta pick loaded every candidate contract from the start of the backtest and every request ran to its end, so each pick read one shared-cache partition per elapsed month per contract (49 a pick in the first month, 97 by the third). Now option requests stop at the contract's expiry (no prints exist after it), and a pick loads candidates from the start of the month a week before the pick. Earlier prints are loaded for one contract only when a lookup needs them: a last price with no print in the loaded part, or a history request for more bars than the loaded part holds. Partly loaded contracts are never written to the per-window CSV cache. Three-month SPY iron condor (minute bars, local cache): warm simulation 49.4 to 44.3 s, partition decodes 9,945 to 5,963; trades, fills and every portfolio value identical, cold and warm. The saving grows with the run length.
- Half the S3 requests on a fresh cloud container for option backtests: the shared bar cache no longer looks up a `series.json` manifest for unadjusted series (options), which never write one. A one-month SPY iron condor against a local S3 stand-in (30 ms per request): repeat run 3,421 to 1,754 requests, simulation 24.9 to 22.6 s; cold run 5,106 to 3,439 GETs. Same 124 fills.
- Faster option chain snapshots and delta picks: `OptionsHelper` builds each option contract `Asset` once and reuses it (a warm 51-strike snapshot built about 115 of them). Warm snapshot 2.90 to 2.44 ms on one week of SPY minute data; results identical.
- Faster `get_historical_prices` in every backtest: the market input evidence recorder (which keeps every bar a strategy reads) now reads plain numeric columns as lists instead of building a pandas Series per column per call. Recorded rows and observations are identical (checked for numeric, object, bool, float32, nullable, duplicate-column and empty frames, and overlapping windows); nullable and other extension columns keep the old path. One week of SPY minute bars: 20 minute bars 0.59 to 0.43 ms per call, 5 daily bars 0.40 to 0.28 ms.
- Faster greeks in every backtest and live strategy: Black-Scholes now calls scipy's normal functions directly for single numbers (`ndtr` for the CDF, the same `exp` expression scipy uses for the PDF) instead of `scipy.stats.norm.cdf`/`.pdf`, which spent most of their time checking arguments. Results are bit-identical (22,000 inputs including infinities and NaN, and every greek of 1,600 random options). A greeks call went from 1.17 ms to 0.76 ms; a delta pick, which now prices every candidate strike, from 24 ms to 8.9 ms.

## 4.6.50 - 2026-11-11

Deploy marker: 77f2d47e3a73d9b848627c60fb9fa2d7d2cfef00

### Added
- `OptionsHelper.get_option_chain_snapshot(underlying_asset, expiry, right, strikes=None, underlying_price=None, chains=None)`: one row per strike with price, bid, ask, implied volatility and delta at the current time. Data sources with `prefetch_option_bars` load all strikes in one batch; each strike uses the same rules as `find_strike_for_delta` (1,992 strike rows on real SPY data matched strike-by-strike deltas exactly). Documented on the Options Helper page.
- `DataSource.calculate_greeks_many(assets, asset_prices, underlying_price, risk_free_rate)` and `black_scholes.implied_volatility_bs_many(...)`: implied volatility for many options in one array pass, bit-identical to the one-by-one solver (12,000 cases) and leaving the greeks cache exactly as one-by-one calls would. The chain snapshot uses it in backtests (about 20% faster per snapshot on real SPY data; identical rows). `find_strike_for_delta` does not use it: filling the per-day greeks cache for strikes a search never probes could change later cache hits, so the same strike cannot be guaranteed.

### Fixed
- Shared bar cache uploads no longer all fail once a backtest's main program returns. pandas' `to_parquet` converted columns on a `concurrent.futures` pool, which Python closes at interpreter shutdown ("RuntimeError: cannot schedule new futures after interpreter shutdown"), so every upload still queued at the end of a run failed and the cloud cache never received most of a run's bars. Partitions are now encoded on the uploader's own thread, with byte-identical files. Reproduced against a local S3 stand-in: before, uploads failed from the end of the run on; after, 0 failures and 591 objects stored for a one-week option run.
- A finished backtest no longer waits minutes for its cache uploads: uploads run on 8 workers (`LUMIBOT_SHARED_BARS_UPLOAD_WORKERS`), with one file's uploads kept in order on one worker. One-week option run against a local S3 stand-in with 50 ms per request: wait after the program ended 59.4 s to 5.9 s, uploads still queued at the end 458 to 22, same 591 objects stored.
- The first failed shared bar cache upload in a run now logs its traceback (later failures keep one line each), so the failing call is visible from a single log.
- **Results change for Alpaca option backtests that held contracts to expiry.** Expired options now settle in every backtesting data source, not only pandas-based ones (ThetaData, Polygon). On Alpaca (and IBKR REST) an expired contract used to stay in the portfolio forever at its last trade price, and orders on it stayed open, so a strategy that waits for no open option position never traded again. Now, the same as the pandas path: open orders on the contract are cancelled, an out-of-the-money option expires worthless, an in-the-money one is exercised, assigned or cash-settled from the underlying's real close; if the underlying has no real price the settlement fails loudly instead of guessing. Example (SPY wheel, daily, 2025-10-01 to 2025-12-31): before, one put sold and nothing after, 1% return; after, three puts sold, 2% return. Futures expiry handling is unchanged.
- Far fewer Alpaca requests in option backtests that pick strikes by delta. `OptionsHelper.find_strike_for_delta` asks the data source for all candidate strikes at once; `AlpacaBacktesting.prefetch_option_bars` loads up to 100 contracts per request and only up to the current backtest day, then loads the rest of a contract's window once, the first time it is read on a later day. Prices, trades and chosen strikes are unchanged (a one-month SPY iron condor: 297 trades and 7,880 stats rows identical). A cold one-week daily iron condor went from 163 to 51 Alpaca requests.
- Long AI-agent backtests no longer run out of memory. The agent detail recorder kept every row of every past agent call (prompts, tool results, model text) in memory and rewrote the whole `*_agent_detail.parquet` file after each call, so memory and write time grew with every call. A synthetic two-agent backtest of 480 calls grew by about 1,013 MB before and about 49 MB after; per-call time at the end of the run fell from about 362 ms to 92 ms. Each call's rows now go to a small part file, the main file is rebuilt from them at 1, 2, 4, 8, ... calls and when the run ends, and every call is still in the final file.
- Parquet artifacts are written to a temporary file and then swapped in, so a process killed mid-write keeps the previous complete file instead of leaving a truncated one ("No magic bytes found at end of file").

## 4.6.49 - 2026-11-11

Deploy marker: d4b9de7ecaf5d93cacb3eb680c90ce857c859fbc

### Added
- Indicator outputs can say how they look: `line_width`, `line_style` (solid, dashed, dotted), colors with opacity (`#RRGGBBAA`) and theme colors (`chart.fg`, `chart.bg`), a color per bar (`palette` with `color_by`, optionally `gradient`), `offset`, `display`, `precision`, `pane` and `track_price`. New kinds: `step`, `columns`, `circles`, `cross`, `shape` markers (12 shapes, 5 locations, 6 sizes, text), `fill` between outputs or levels, `background`, `bar_color` and `candle`. Levels take `dotted`, `color` and `line_width`. Per-bar values stay numbers; all styling travels in `describe()`. New page "Outputs and Styles" and four example indicators (`momentum_histogram`, `trailing_band`, `oscillator_zones`, `smoothed_candles`).
- Kalshi account reads can show market titles and the selected outcome's subtitle (one batched lookup), plus last-trade position value and unrealized P&L estimates against the broker cost basis. Markets with no trades or no metadata leave the estimates empty; holdings, outcome, quantity and cost basis stay visible.

### Fixed
- Download hourly history from Alpaca as hourly bars instead of sixty times as many minute bars, so a long hourly request can no longer exhaust a live bot's memory. Live data sources can declare native intervals through `supports_native_timestep`, optionally receiving `include_after_hours`. Alpaca intraday windows are sized from the bar length, and dropping the incomplete current bar keeps the hourly and multi-minute bars from today that have already closed.
- Cap the agent `market_historical_prices` and `market_load_history_table` tools at 5,000 bars per symbol per call. A larger request returns the most recent 5,000 bars and says so in the result instead of failing.
- Faster minute-level option backtests on Alpaca data: an option's last price is read straight from the stored trade bars instead of building a Bars object on every call, and option expiry text is parsed once instead of on every chain lookup. Prices and trades are unchanged.
- Faster option greeks and delta strike selection in every backtest: the risk free rate lookup no longer re-converts its date index on each call (about 9 ms saved per greeks call), and Black-Scholes implied volatility prices each bisection step without building an object and stops once the step no longer moves. Results are identical (12,000 cases checked against the original solver). A greeks call went from about 12 ms to 1.3 ms and a delta strike search from about 105 ms to 11 ms.
- Faster stock and crypto last price in every Alpaca backtest: `get_last_price` reads the current row of the stored bars instead of building a Bars object on every call (about 0.19 ms to 0.05 ms per call on a Mac). Daily session marks and intraday fill prices are unchanged.
- Every log line is printed once again. The `BACKTESTING_START`/`BACKTESTING_END` override warning and the broker event stream used the bare `logging` module, which on an unconfigured root logger calls `logging.basicConfig()` and adds a second console handler; from then on every LumiBot record also printed as `INFO:lumibot...`. They now log through the LumiBot logger, and the override warning still shows.
- `OptionsHelper` no longer repeats the same routine lines on every bar. In `find_next_valid_option`, `find_strike_for_delta`, `get_strike_deltas` and `evaluate_option_market`, the search and result lines ("Finding next valid option", "Target strike ... ->", "STRIKE SEARCH", "Search range", "Search strikes", "Trying strike", "BS estimate", "Exact match found", "RESULT: Closest strike", "Computing strike deltas", "Option market evaluation", "Using last-price fallback") are logged at INFO the first time and whenever the outcome changes, and at DEBUG otherwise. Errors, warnings, and evaluations that block a trade (spread too wide, no usable price) are still logged every time. A one-week minute run went from 1,586 to 63 log lines (strike search) and from 9,786 to 238 (delta search).
- A finished backtest no longer stays alive retrying failed shared bar cache uploads. After 10 failures in a row the remote store is given up for that run (local files are still written, results are unaffected), and the warning now includes the error message instead of only its type.

### Changed
- Release eval check: `scripts/qualify_agent_evals.py verify` now verifies an author-written scope file, `ci/agent-evals/release-scope.json`, when it exists: the case ids the release author listed (each with a reason) and current pass evidence for each, or an empty list with a stated reason. It no longer demands a fresh run of the whole case catalog whenever any runtime file changes. It still fails when a listed case has no current passing evidence. 4.6.49 lists no cases, with the reason recorded in the file.

## 4.6.48 - 2026-11-05

Deploy marker: 698b5b7645611a5d888e1ef869db877ef99afe4e

### Fixed
- Preserve decimal ProjectX protective-exit prices when rounding to contract ticks, and retain account positions and orders on the first ordinary strategy read.
- Initialize optional secondary price fields for explicitly typed market orders, preserving the same order shape as inferred market orders.
- Complete supported historical approximations from undated research sources with a disclosed publication-window estimate instead of treating a missing exact date as unavailable evidence.
- Commit indicator state only after calculation and output validation succeed, preserving retry correctness after an error.
- Load Kalshi prediction assets on their first normal backtest price, quote, history or fill request, preserving distinct outcomes and simulated-time bounds without requiring a separate preload list.
- Preserve a single verified publication timestamp and label transaction amounts, holding values and estimates at their individual report cells.
- Preserve verified published establishment evidence when private evaluation journals have expired, while retaining original provenance and requiring current-source regression inference and full repetitions for changed or unestablished cases.
- Restore lazy credential aliases after their qualification test so later broker and strategy tests do not inherit a synthetic data source.
- Create the default backtest output directory before exporting results, including first runs with custom report paths and file logging disabled.
- Preserve provider-resolved futures contract multipliers when a backtest strategy recreates an asset and reuses its cached ProjectX history.
- Record runtime broker and data-source parameters as connection metadata in backtest settings, without serializing their API keys, authenticated clients or tokens.

## 4.6.47 - 2026-11-05

Deploy marker: 97d41b56ff42bd0c200c3b2f1f98f395bf1c8dfc

### Added
- Kalshi native contract search, event metadata and settlement rules through the existing data-source interfaces, with distinct YES/NO assets and selected-environment routing.
- Optional total-quantity amendments through the normal broker, strategy and order-agent modification APIs while preserving price-only callers.

### Fixed
- Report whether an attention-condition removal actually changed owned state or was already absent, while preserving the existing echoed identifier.
- Preserve exact fractional Schwab equity quantities through replacements and advanced-order children.
- Retain deferred futures expiry identity across Asset serialization and saved-strategy recovery, including older saved dictionaries.
- Reuse the selected MetaMask client for data, and preserve native quote and fill-reconciliation recovery checks.
- Preserve the distinction between reported holding values, transaction amounts and estimates in financial research tables.
- Keep the last simulated clock when the next market opening is outside the backtest window, avoiding closed-day terminal valuation requests and trading-start callbacks after the end.
- Initialize the selected ProjectX account before the first REST-only order synchronization. Preserve an existing account selection and report connection failure before requesting orders.
- Keep backtest clocks and final lifecycle marks within their configured end, and make stored indicator bars visible only after their completed history boundary.
- Read derivative positions when a CCXT adapter implements its unified positions method but leaves the capability flag unspecified; preserve explicit unsupported declarations.
- Preserve Kalshi selected-outcome identity across process boundaries with provider-compatible UUID references, while retaining strategy ownership tags for normal fill callbacks.
- Keep acknowledged amendments from rolling back on older broker snapshots, expose pending modification/cancellation states, and read amended active size from fills plus remaining quantity rather than immutable creation size.
- Declare Kalshi candle end timestamps for downstream chart normalization and provide a sanitized actionable error for an unfunded exchange balance.
- Preserve exact option contracts when Alpaca labels individual package legs as multi-leg orders. Only the container with children is a package, so subsequent quote reads and SmartLimit closes retain each leg's expiry, strike, right and multiplier.
- Bind Alpaca API qualification to one dedicated trading/data connection and exercise normal broker reconciliation, including bounded partial-close continuation only after confirmed cancellation and an exact remaining-quantity read.

## 4.6.46 - 2026-11-03

### Fixed
- Wait through older initial ProjectX quote snapshots for genuine streaming updates within the existing quote timeout, including after reconnection. Preserve the original snapshot and its timestamp when the market is quiet.

## 4.6.45 - 2026-11-03

Deploy marker: 629c49a55c7166f5b119c9ef66f4f4f44919dd48

### Added
- Add a runnable MetaMask perpetual round-trip example using normal Strategy APIs and continuous Trader scheduling, exact executed-quantity reduce-only closes, durable order identities and same-name restart recovery.

### Fixed
- Preserve native started-iteration and failure timing for immediate scheduled invocations without inventing an exact clock target; ordinary non-scheduled execution is unchanged.
- Calibrate research grading against actual returned unit metadata without requiring invented response fields; retain real-answer and explicitly incorrect-unit controls. This changes qualification only, not research or trading behavior.
- Bind AI stock-basket sizing to each symbol's own observed execution price, reconcile affordable residual allocations, and distinguish final cash from calculated cash above a reserve, without changing broker adapters or user allocation rules.
- Reconcile Alpaca SDK terminal-status enums before repricing, including partial executions reported with cancellation, rather than attempting to replace an already completed order.
- Make SmartLimit cancel-and-replace wait for broker-confirmed cancellation, preserve executions and replace only the unfilled remainder with a fresh order identity. Scheduled workers refresh pending mutation outcomes when stream confirmation is delayed; ambiguous replacement/submission outcomes remain visible instead of authorizing duplicate orders.
- Accept broker-normalized Decimal limit prices during SmartLimit repricing and translate its internal wrapper to CCXT's native limit amendment while preserving spot units, derivative contract quantities, settlement and hedge-side parameters.
- Validate MetaMask perpetual account support before reservation and again before releasing approved actions; retain cancellation access after account-mode changes. Require RPC-finalized canonical swap receipts and revalidate older completed swaps read-only without losing fills, fees or reservations or replaying transactions.
- Prevent concurrent ProjectX submissions of the same order object from resetting an in-flight outcome; retain unknown certainty during preparation and confirm rejection only when preflight fails before handoff.
- Restore missing cancellation provenance on older native records only when intact persisted checkpoints prove no order release, preserving execution history and reconciliation or fee holds.
- Join MetaMask polling and order workers before closing the native client, including delayed stream startup and repeated close calls.
- Reconcile terminal IOC partial executions as actual fills with canceled unfilled remainder, retaining raw venue status and requiring matching intent, persisted action and fill history instead of assuming a `filled` label means full execution.
- Validate testnet partial-fill qualification against the identity-matched live order remainder, retain cleanup budget before signing, and accept explicitly reviewed daily-cap checks without changing wallet authority. Actual testnet expiry rejection has been verified without signatures or journal execution changes.
- Document all four submission-certainty values for MetaMask and separate local-cancellation recovery guidance from unrelated FAQ answers.
- Require positive native release provenance before local MetaMask cancellation; require a matching live observation before cancellation release, retain ambiguous legacy execution holds and distinguish confirmed unsubmitted orders from venue cancellations in generic tools.
- Retain locally sent ProjectX orders through uncertain acknowledgements, prevent duplicate handoffs for the same identity, and reconcile exact receipts into the original order. ProjectX and MetaMask order tools expose submission uncertainty without claiming acceptance or permitting a blind retry.
- ProjectX synthetic brackets protect cumulative residual entry exposure with distinct exit generations, preserve partial-exit quantities and explicit cancellation intent, and hold uncertain restored history instead of inventing new orders.

## 4.6.44 - 2026-11-02

### Fixed
- Keep individual stock and listed-unit purchases, exercises and new issuers in the example researcher's complete numeric portfolio ledger. Both agents still run each iteration and all investment logic stays in their prompts.
- Preserve generic real-model fixture proof when only literal policy text in unexecuted reference examples changes. Actual example behavior still requires separate execution evidence.
- Preserve complete test names in release shards, isolate installed-wheel validation from test-only dependencies, and include the canonical immutable-tag recovery and unit-worker cleanup repairs.

## 4.6.42 - 2026-11-01

### Added
- ProjectX historical backtesting through the existing PandasData and BacktestingBroker engine, with paginated provider bars, normal strategy entry points and preserved bar-completion semantics. Historical trade bars do not invent bid/ask quotes.
- AI agents can use native single and batch quotes, including exact option contracts, supplied source timestamps and multipliers. Shared trading guidance uses executable quote sides for immediate orders and current last prices when usable quote fields are unavailable.
- AI agents can submit explicit independent baskets through the existing `Strategy.submit_orders` method. Each row retains its explanation and actual broker result; partial or uncertain results require reconciliation before retrying. Atomic option packages keep their existing multi-leg tool.
- Release-gated portfolio behavior covers complete large and small baskets, funding sells before dependent buys, current-quote sizing, exact dated-row selection, and completing supported holdings when one is unavailable. Assertions reconcile native positions, fills, quantities and cash alongside a real-model judge.

### Changed
- Reconcile live MetaMask partial fills from current open-order remainders, retain late terminal execution deltas without reopening orders, and fence new spending while fill evidence disagrees. Share wallet observation reads, avoid unchanged historical status queries, and use a 10-second default polling interval.
- Harden native MetaMask signing-domain/network binding, final authority handoff, uncertain cancellation and leverage recovery, cumulative accessor fills, exact token arithmetic, reverted-gas budgets, and OP Stack L1/operator fee accounting. Preserve actual overrun charges pending explicit owner review. Native funded qualification remains in progress.
- Replace the retired Polygon SDK dependency with maintained Massive while retaining Polygon keys and endpoint behavior; require patched MetaMask HTTP and CA-store dependencies and reject unsafe session lock files.
- MetaMask now runs in Python through the normal LumiBot broker and data source. The optional Python extra replaces the required Node service, npm install and localhost transport. Browser sign-in and durable OAuth refresh use native Python.
- Breaking configuration change: replace MetaMask BROKER_URL/BROKER_TOKEN with an explicit native session, durable journal, agent and wallet identity. Preserve old journals and pending receipts; local limits and expiry never reset at startup. Native cancellation, signing checkpoints and fill recovery retain separate operation identities.
- Native same-chain ERC20-output swap code verifies bounded approvals and actual receipts. HIP3 writes, native-output swaps and unsupported fee/delegation variants remain explicit holds. Native funded swap qualification remains pending; previous JavaScript receipts do not qualify this replacement.

### Fixed
- Preserve source clock times and UTC offsets when agents report document availability. Requalified all 30 actor/judge cases, including five current trials of the repaired reporting case, and the complete 141-slot judge calibration. Established-case regression proof retains original source and usage identities.
- Preserve caller-supplied Community request identifiers across explicit post or reply retries, so a compatible server can return the original publication after an uncertain response without creating a duplicate. The client does not retry automatically.
- Restore accepted ProjectX protection through normal strategy startup and synchronization, cancel unused exits after offline fills without replaying executions, and retain cancellation intent after provider rejection. Partial protective fills reduce remaining exit sizes and later entry fills preserve the actual remaining exposure.
- Retry empty research windows against available older observations without relaxing the historical cutoff or claiming stale evidence is current.
- Live market-open and market-close waits wake when their strategy is stopped, including the Alpaca close override. Direct callers retain their normal wait interval.
- ProjectX acknowledgement and stream duplicates notify the strategy of a new order once.
- Preserve complete strategy ownership in unique ProjectX order tags and use the broker's ownership checks at both fill-delivery layers. Polling, partial fills and fills received before acknowledgement create protection through the same fill owner.
- Generated ProjectX entry and protective-order tags fit the provider's 64-character limit, including long or non-ASCII strategy names, while preserving exact strategy ownership.
- Restore ProjectX bracket metadata with LumiBot order identifiers and report accepted protective children accurately.
- Preserve protective-child links when a stream update wins the REST acknowledgement race, and cancel unused siblings when a child fills before those links finish registering.
- Honor declared custom trading-tool mutations when preventing whole-agent retries, including aliased tool names.
- Reconcile reported purchase cost from actual fills and fees while keeping current marked equity distinct from execution cost.
- Preserve observed agent tool events and usage when inference fails after order actions. Report attempted or unknown broker effects honestly and require reconciliation without replaying the attempt; retain deterministic broker grading for every failed evaluation.
- Classify typed retryable inference failures wrapped by LiteLLM as infrastructure errors when no actor decision completed. Preserve ordinary grading for completed decisions and tool failures, along with every prior attempt and usage reservation.
- Keep clean agent installations on the compatible LiteLLM 1.105 and MCP 1 SDK generations; LiteLLM 1.106 requires MCP 2 catalog types on its Responses path.
- Exercise usable, explicitly unqualified historical research in recorded agent tests while retaining known-future exclusions and visible provider failures.
- Grade historical research by its meaning and returned fields, with a retained real-answer control and a separate fabricated-answer control.
- ProjectX uses actual streamed bid/ask prices and source times, exact configured account selection, expiration-aware contract lookup, provider contract multipliers and the documented single-contract response. Reject fractional/invalid contract sizes instead of truncating or defaulting them.
- ProjectX reconciles partial executions and duplicate/reordered events through the shared cumulative-fill owner, preserves cancellation after partial fills, and restores accepted protective-order links after restart. Account read failures remain visible; older working orders are retained.
- ProjectX verifies stream connection/subscription success, renews rejected/expiring sessions, updates reconnect credentials and redacts SDK authentication diagnostics. Its SignalR dependency is installed with the package.
- Preserve parametrized test IDs containing spaces when CI launches collected test shards.
- Refresh exchange documentation from CCXT 4.5.91, including current market capabilities, contract examples and WEEX futures-only simulation. Retire the removed Aftermath, BitMart, BitMEX and CoinEx setup guides while preserving their URLs, historical guides and older installed-adapter behavior.
- Preserve numeric fields across wrapped document rows and filtered inventory audits. Real-model coverage distinguishes complete asset-value ranges from continuation lines, unrelated income fields and truly unavailable data.
- Simulated stock market orders use the execution bar at the simulated time when intraday data is already loaded, including strategies with daily cadence. Daily-only sources and limit/stop behavior retain their existing data path; this change does not force minute-data downloads.
- Keep Polygon daily research history and minute execution data in independent interval-aware entries. Repeated history/price reads reuse loaded data without replacing daily bars or downloading minute history for a daily request. Memory limits count each dataset once and retire every alias when it is evicted.

- Keep empty IBKR history-health reports scoped to IBKR data sources; preserve actual IBKR series, warnings and failures when another source is also used.
- Value CCXT wallets and settlement PnL through available exchange cross rates when the reporting currency has no direct pair. Prefer spot routes, keep contract reference prices distinct from option premiums, and retain direct/inverse conversion behavior.
- Preserve decimal units across fractional position creation, synchronization and fills, so matched closing quantities leave no artificial residual while genuine tiny positions remain intact.

## 4.6.39 - 2026-11-01

Deploy marker: `9a7df5f32220c56524446efe62f276f200e4364e`.

### Fixed
- Alpaca daily stock and option valuations use the session open until the actual close is available, including shortened sessions and premarket lookbacks. Daily crypto close availability remains aligned with its completed bar.
- Alpaca daily benchmarks cover the requested first-open through final-close window, retain dividends, and use the benchmark asset's calendar. Stock benchmarks omit synthetic weekend rows even when the strategy trades continuously.
- Preserve source-compatible native agent qualifications for the exact provider-only changes; changes to shared trading or research behavior still require fresh qualification.

## 4.6.37 - 2026-11-01

Deploy marker: `5eea4abaf6b659b2d9931c9189f3c1c8ece5170d`.

### Fixed
- Reconcile multi-leg package orders using finite signed net prices while preserving positive individual execution prices. Package containers retain cumulative callbacks without creating fictitious positions or charging cash independently of their legs.
- Read and normalize nested Alpaca option legs with complete contract metadata and parent links. Repeated and warm order synchronization retains each leg's execution receipt and enriches legacy package identities without replaying historical cash.

## 4.6.36 - 2026-11-01

### Fixed
- Isolate invalid cumulative order observations so healthy sibling orders and missing-order lookups still reconcile; report incomplete reads and always release held lifecycle notifications after failed synchronization.
- Preserve runtime-applied temporal bounds in public failed-tool evidence without exposing private provider diagnostics.
- Route executor restoration through the shared broker lifecycle owner; retain cumulative executions and replacement metadata on warm reads and same-status Alpaca partial/cancel polling without replaying startup cash. Delayed working observations cannot reopen terminal orders; newly confirmed executions remain recorded and complete fills win cancellation races.
- Verify each evidence-packet date window against its own request, including failed requests.
- Keep baseline ownership evidence and later updates distinct when describing a reconstructed result.
- Normalize typed SQL timestamp results to UTC instants while retaining source strings, naive market wall clocks, and configured SQL timezone semantics.
- Clarify final protective-leg evidence before option package pricing and keep missing provider retrieval timestamps distinct from the agent runtime clock.
- Put the per-document backtest eligibility check at the document-tool decision point, keeping diagnostic excluded rows out of linked reads while preserving live reads and disclosed undated-source approximations.
- Preserve decimal broker order quantities and validate fractional cumulative executions using consistent decimal units. Repeated high-precision snapshots retain their exact execution receipt without replaying rounding dust; real overfills remain invalid.

- Apply configured taker fees to trailing-stop executions, including the executed quantity of partial fills, consistently with ordinary market and stop orders.

## 4.6.35 - 2026-10-31

### Fixed
- Forward release of account reconciliation and lifecycle repairs with refreshed, source-bound real-model qualification. Version 4.6.34 package publication was blocked by its stale model receipt; its immutable tag is preserved.

## 4.6.34 - 2026-10-28

Deploy marker: `d326af579d52b2869152e4ee7ff775e0ec1685a3`.

### Fixed
- Reconcile broker-synchronized partial fills using observed cumulative execution deltas instead of full order size; share the reducer across Alpaca, Bitunix, IBKR REST and Tradier polling. Preserve partial executions on terminal transitions, pending cancellation/replacement, expiration reasons and provider sides; an incomplete order list does not prove cancellation.

### Added
- Update the scoped MetaMask vendor JSON-RPC client to Jayson 5, removing vulnerable stream-json while retaining the SDK's HTTP and browser request contracts. Default to script-free companion installs and refuse the unpatched optional bigint-buffer native addon at provider startup.
- MetaMask owner setup retains native testnet gas-funding intents and verifies exact transaction details, mined receipt status and two block confirmations. Funding history survives reloads, supports linking a missing hash and explicitly reviewing the same nonce with buffered fees, and distinguishes wallet rejection, chain reversion, mined replacement and unknown outcomes without automatically resending.
- MetaMask companion CI checks the supported Node 22.18 minimum and Node 24 with a clean install, formatting, tests, and browser bundling, without wallet credentials.
- MetaMask owner setup displays testnet spot/perps collateral and supports durable same-wallet spot-to-perps funding. Session reconnect preserves sign-in-method context and reports failed refresh or missing agent wallets.
- Optional MetaMask Agent Wallet broker beta: dedicated server-wallet bindings, scoped runtime tokens, Guard policy checks, durable order reservations and reconciliation, Hyperliquid perpetuals, exact-input onchain swap operations, and local MetaMask Connect setup. Crypto assets retain EVM chain and contract identity.
- MetaMask qualification supports persisted policy approvals, signature-boundary authority checks, IOC market quotes, explicit unsupported testnet swap routes, and connected broker checks. Funded open/close, multi-fill aggregation, restart recovery and cancellation have been exercised on Hyperliquid testnet; broader qualification remains in progress.

### Fixed
- MetaMask values USDC unified accounts from HyperCore's pooled spot collateral and holds, without reporting zero equity or adding PnL twice. Standard accounts retain their separate perps accounting; unsupported portfolio-margin modes fail explicitly.
- MetaMask owner setup can recover an uncertain perpetual submission by linking its exact venue order ID after validating wallet, request and submission time. Recovery reads real status and fills without signing or replaying an order; bot tokens cannot invoke it.
- MetaMask clean installs on Node 22/npm 10 include the legacy WebSocket optional UTF-8 validation peer that npm 11 omitted from its lockfile.
- MetaMask honors canonical reduce-only intent from shared close-position/sell-all actions and restores it from venue snapshots; custom parameters cannot turn a closing order into an opening order.
- MetaMask startup restores cumulative filled and partially filled order snapshots without adding total order quantity again; the adapter registers restored snapshots through its broker hook before shared executor synchronization.
- MetaMask vendor UUID 8/9 paths use patched CommonJS-compatible UUID 11.1.1. Real managed-wallet signing, browser bundling and vendor JSON-RPC request IDs were verified; unresolved upstream dependency advisories remain documented.
- MetaMask strategy startup restores terminal order history without duplicating tracked orders. Account synchronization no longer consumes fill deltas before the polling stream can deliver strategy callbacks.
- Backtest market-input capture streams deduplicated observations to a temporary disk spool instead of stopping at 4,096 reads or 50,000 unique rows. A bounded serialization cache limits memory independently of run length; exports stream their CSV and hashes, disclose actual capture failures, and remove the owned spool on completion or export failure. Optional explicit capture ceilings remain available without limiting trading. Input export also remains independent of unrelated provenance-export failures.
- The README and documentation homepage put the full coding-assistant connection section directly after the framework benefits. The AI-native example explains its separate BotSpot research connection, with project setup, automatic attachment and prompt instructions. All eight localized summaries follow the same structure and retain the existing superpowers illustration.
- Incomplete optional agent history, indicator and quote research returns visible, recoverable limitations without invalidating unrelated healthy execution. Direct strategy and portfolio-valuation data remain required.
- Timezone-aware FRED overrides use their Chicago calendar date. Historical requests use the previous completed Chicago calendar vintage and disclose date-only timing limits, preventing morning decisions from using the same day's closing values.
- Daily ranges preserve midnight source-calendar labels across timezone conversion, routed cache refresh and aggregation, retain the final available bar and exclude observations before the requested start. Routed daily benchmarks include the first open-to-close move and final close; incomplete coverage is reported instead of filled with invented flat returns.
- Invalid routed benchmark prices and missing open sessions use the existing benchmark fallback without aborting strategy completion. Daily requests include the start session even when a strategy starts intraday, and coverage checks both requested boundaries. Coverage distinguishes missing sessions from closures using the applicable calendar, preserving configured equity markets and continuous crypto sessions.
- News research can recover through available alternative sources and read article bodies. Shared document guidance preserves supported approximations, matched retained originals and unchanged baseline holdings. Index discovery includes eligible updates before selecting a baseline, and supplementary indexes add to the original source's updates.
- Real-model release cases cover news recovery and macro timing, with positive and negative judge calibration for original-version and approximate-source evidence.
- Research handoffs retain separate source-request windows and complete timestamp offsets. Option selection distinguishes listed contracts from the subset already inspected before reporting missing protective legs.
- Batch history discloses short-but-usable coverage through per-symbol counts and completeness metadata. Known invalid interior gaps remain visible recoverable limitations.
- Release checkout verification rejects changed source under an existing immutable version tag while permitting exact-source rechecks.
- Live Tradier sandbox reads are classified as API integrations, preserving their original assertions and keeping constructor/normalization/default checks in the portable gate.
- Documentation explains the optional BotSpot research connection before setup steps, with synchronized translated entry pages.

## 4.6.33 - 2026-10-27

### Added
- Indicator v2 (`lumibot.indicators.Indicator`): indicators that process one bar at a time with forming-bar rollback (state advances only on closed bars), `compute()` equal to the update loop, `snapshot()`/`restore()`, typed input/output/level schemas and `describe()` for chart UIs and AI agents. Built-ins follow TradingView Pine v6 math: `sma`, `ema`, `rsi`, `macd`, `bbands`, `atr`, `stoch`, `vwap`; every built-in update is O(1) per bar. New `lumibot.indicators.registry` (`get(key, version)`, `list()`, `create()`, `register()`, immutable versions), `IndicatorRunner` for running indicators outside a strategy through any data source's `get_historical_prices` with live `on_bar(bar, closed)`, and `self.indicators.get(key, asset, version=, **inputs)` inside strategies (streams new bars instead of recomputing history; existing `self.indicators` calls are unchanged). Docs: new "Building indicators" page.
- One shared candle builder, `lumibot.tools.candles`: `resample_ohlcv` (the batch resampler the Alpaca backtester, `get_historical_prices` multi-timeframe fallback, `Data.get_bars` and `DataPolars.get_bars` now all call, with parity tests pinning each to its former output), `build_candles` (candles cut on UTC boundaries), `CandleBuilder` (live forming candle that updates on every bar, wicks included, and locks when its bucket ends) and `choose_candle_source` (use the exchange's native timeframe when it has one, otherwise build from 1 minute bars). Polars resampling (`resample_polars_ohlc`, `Bars.aggregate_bars`) is unchanged.
- Indicator execution hook, `lumibot.indicators.execution`: `IndicatorExecutor`, `set_indicator_executor`, `use_indicator_executor`. Indicators run in-process by default; a host program can register an executor that runs indicator code elsewhere (for example another process). `IndicatorRunner` (new `executor=` argument) and `self.indicators.get(...)` route new instances through it. Indicator authors change nothing.
- Indicators documentation section (`docsrc/indicators*.rst`) with runnable, tested examples in `lumibot/example_indicators/`.

### Fixed
- ChatGPT-funded agents resolve model limits without starting LiteLLM's separate authentication flow. Inference retains the selected native ChatGPT connection, and unknown model limits remain unknown.
- Agent research preserves omitted period selectors during backtests. Requests that use only `asOf` no longer gain an unsupported `timeRange`; caller-supplied date ranges and the simulated-time ceiling remain bounded.
- ChatGPT plan agent tool calls keep their arguments when the provider sends them only in the final done events, without argument deltas. Those calls previously reached the agent with empty arguments and failed.
- Bitunix history: a spot request that names the whole pair (`BTCUSDT`, `BTC-USDT`, `BTC/USDT`) no longer asks the exchange for `BTCUSDTUSDT`, and LumiBot timestep names such as `"15 minutes"`, `"2 hours"` and `"1 day"` map to the matching Bitunix interval. An unknown timestep now raises instead of silently returning one-minute bars.
- CCXT history loads on exchanges that reject the default page size. The pager starts from the per-market-type maximum CCXT advertises, steps through common sizes when the exchange answers a request with `BadRequest`, and keeps the size that worked; other errors still raise. New `scripts/check_ccxt_history.py` checks public history on any or every CCXT exchange.

## 4.6.32 - 2026-10-27

### Fixed
- First-iteration live order notifications survive competing background and iteration queue drains. Queued startup events remain suppressed, foreign-order filtering remains active, and callbacks are serialized with reentrant queue handling. Priority callback tests use controlled events instead of elapsed-time acceptance targets.
- HTTP and dataframe test doubles patch their real modules so pytest restoration cannot remove shared methods or constructors. Entry pages keep the runnable AI example before the hero image and retain the execution explanation in every localized summary.
- The README and documentation homepage lead with native AI trading, backtesting and the same strategy across backtests and broker runs. Strategy choices link to their examples, BotSpot MCP has a short introduction and a separate setup section, and all eight localized README summaries are synchronized with a checked source fingerprint.
- IBKR stock contract lookup selects a candidate matching the requested quote currency instead of accepting the first stock search result. Existing mappings and historical price caches are not rewritten.

## 4.6.31 - 2026-10-27

### Added
- Perpetual contract terms retain exchange contract size, settlement currency and linear/inverse exposure through assets and positions. Backtesting uses those terms for collateral, realized PnL and explicit historical funding events, with provider-backed historical symbol discovery and documented data/fee approximations.
- Kalshi completed-candle backtesting reuses PandasData and BacktestingBroker with normal Strategy functions: selected-outcome netting/collateral, historical bid/ask execution, actual-time cash settlement, and configurable fee estimates. Real archived-data simulation and existing-provider regressions verified; depth, queues and full historical fee schedules remain explicit approximations.
- Kalshi historical Bars through normal single/plural data functions: current/archive routing, fixed-point schema normalization, selected NO OHLC/quotes, complete bounded windows and completed custom-interval aggregation. Populated current/archive reads verified in demo and the public production API.
- Kalshi selected YES/NO trading through normal Strategy order, position, quote and callback methods: metadata-driven routing/ticks, limit and marketable IOC orders, amend/cancel, REST polling, actual fill fees and cumulative reconciliation. Demo whole and fractional execution and netting verified; advanced product and live settlement qualification remains separate.
- Optional selected-outcome identity on the existing prediction-contract asset, retained through orders, positions and strategy backups. Existing token-ID assets keep their wire shape and identity. Prediction partial-fill averages retain sub-cent precision and zero position marks survive serialization.
- Kalshi account-read foundation: existing Broker/DataSource interfaces, shared native client, Ed25519 and RSA signing, demo/production configuration, scoped balances and public metadata. The account check uses normal Strategy cash/equity methods; funded-flat demo account values are verified. Current demo API `portfolio_value` excludes cash despite the older changelog description; total adds cash and holdings once.

### Fixed
- Agent replay identity includes dependency versions and callable implementations; explicit failed tool results no longer block fresh recovery, while compatible successful decisions remain reusable.
- Standard reduce-only orders retain their close-only intent in Kalshi trading and backtests. Completed Alpaca fills tolerate rounded broker averages without duplicate callbacks; failed funding-history downloads are not repeated on every simulated bar.
- Contract-metadata and missing-price failures use useful broker errors, and native qualification exports accept automatically replenished informational usage windows.
- Prediction-market guides and broker discovery include Kalshi, and documentation builds preserve authored API examples instead of replacing them with generated stubs.
- Kalshi orders accept the normal caller-supplied client order ID while retaining protected request fields, reconciliation checkpoints and no-replay submission behavior.
- Ordinary stock fill accounting does not access prediction-contract data resolution. Public order explanations keep account-relative sizing in their separate private decision summary.
- Agent qualification saves completed actor evidence before judging and resumes interrupted judges without replaying actors. Audit checks match the SDK's executed declared arguments while retaining raw requests and rejecting changed recognized arguments.
- Stock answers derive reported date windows from the selected rows, and undated-source research distinguishes an unknown exact date from a labeled contextual estimate.
- Documentation distinguishes Python, AI-native and hybrid strategies, shows editable AI prompts and a complete Python example, and gives coding-assistant connection its own section. The homepage and README link to detailed guides instead of repeating them.
- Documentation explains LumiBot and the AI strategy workflow before hosted setup, replaces duplicate client install badges with one setup-guide button, and keeps shared connection panels compact on desktop and mobile.
- Option tool descriptions distinguish quote evidence from Greeks and require both for every final opening leg, including protective wings. Agent eval judging follows explicit rubric requirements without adding an unstated SQL cutoff predicate; a recorded safe date-only selection protects that distinction alongside existing unsafe-source controls.
- Continuous strategies stop scheduler dispatch before joining running jobs, outside the scheduler's jobs lock. An iteration reading its next run can finish before broker cleanup, rather than deadlocking shutdown.
- Release history and pagination checks isolate both shared-cache modes, preserve provider-instant/cutoff assertions and verify actual sparse-history expansion without another synthetic client's cached bars.
- Phemex derivatives retain settlement wallet selection and early balance snapshots; missing optional wallet metadata no longer narrows supported account discovery.
- Phemex streamed account snapshots reconcile each settlement currency independently, retaining other collateral balances and open orders.
- Bitunix order submission honors the account's existing hedge or one-way mode instead of changing it implicitly. Explicit mode changes remain available; close sides and hedge-leg selectors follow the confirmed mode.
- Agent subscription usage remains informational and qualification awaits completed model/tool work instead of imposing response or turn deadlines.
- Alpaca polling delivers a confirmed fill even when account synchronization already copied its terminal status. Cumulative fills retain their unprocessed quantity and price, repeated observations do not duplicate callbacks, and SDK UUID identifiers match serialized identifiers.
- Historical research can produce disclosed date, quantity and valuation estimates without demanding an exhaustive archive. Instructions retain known-future exclusions, separate snapshot and transaction dates, and use explicit UTC values for mixed-offset source tables.
- Agent tools retain complete new results, including typed rows and error fields. Context-window pruning still removes older history only when the conversation is oversized.
- `lumibot connect botspot` handles odd server answers cleanly: a JSON "Not Found" from a server without code login still falls back to the key page, a 429 or 5xx while waiting for approval keeps polling instead of stopping, a non-object answer gives a clear error instead of a traceback, and a missing or invalid `interval`/`expires_in` uses the RFC 8628 defaults.

Deploy marker: `51f8a06601c8ff44d5d34a7d7128dd33c7926110`.

Qualification: 6,330 offline unit tests, 316 offline backtests and 719 affected documentation checks passed. Repaired-source native qualification verifies 105 actor trials and 92 judge controls on the pinned SDK tuple; the original provenance is retained. An isolated wheel install preserves selected YES/NO identity and standard reduce-only intent, with all 323 installed dependencies compatible.

## 4.6.30 - 2026-10-24

### Added
- `lumibot connect botspot` is one command with no copy and paste: it shows a short code and opens the BotSpot sign-in page (a free account is created if needed). Once the code is approved, BotSpot creates a key for you; the command checks it and writes `BOTSPOT_RESEARCH_MCP_URL` and `BOTSPOT_RESEARCH_MCP_TOKEN` to `.env`. The key is never printed. Standard OAuth 2.0 device login (RFC 8628: polling interval, `slow_down`, denied and expired codes). New flags `--api-url` (or the `BOTSPOT_API_URL` environment variable) and `--timeout`; `--token`, `--paste` and `--no-browser` keep working. A BotSpot server without code login falls back to the key page flow instead of failing.
- `lumibot init` writes an `AGENTS.md` next to `strategy.py` with short notes for AI coding assistants and one line about the free BotSpot MCP (`lumibot connect botspot` or https://mcp.botspot.trade/mcp). It is written only when missing and never overwritten, not even with `--force`.

## 4.6.29 - 2026-10-24

### Added
- Alpaca configuration accepts caller-owned SDK clients through `TRADING_CLIENT`, `STOCK_CLIENT`, `CRYPTO_CLIENT` and `OPTION_CLIENT`. Explicit constructor clients take precedence, and default data-source construction retains the configured clients.
- Docs: new page "Use LumiBot with Claude Code, Codex and Cursor" (`claude_code_codex_cursor.html`). It installs the free LumiBot trading skills (`Lumiwealth/lumibot-trading-skills`) with one command and connects the free BotSpot MCP. Linked from the home page, getting started, the AI agent guide and the sidebar.
- Docs: new comparison pages `lumibot_vs_freqtrade.html` and `lumibot_vs_backtrader.html`. The LEAN, OpenAlice and TradingAgents pages gain at-a-glance tables and dated sources (checked October 24, 2026). Every comparison page ends with the skills and BotSpot MCP call to action. All existing URLs are unchanged.
- Docs and README: one-click "Add to Cursor", "Add to VS Code" and "Add to Claude" buttons for the free BotSpot MCP, in the shared BotSpot MCP callout, at the top of the new page and on the README BotSpot MCP line. Claude has no documented pre-filled connector link, so its button opens Customize > Connectors and the text gives the address to paste.
- README: one line pointing Claude Code, Codex and Cursor users to the trading skills repository.
- `CITATION.cff`, a PyPI "Changelog" project URL and extra PyPI keywords (`ai-agents`, `agentic-trading`, `llm`, `ccxt`).
- Test: `tests/test_docs_coding_assistant_and_comparisons.py` fails if the new pages, their links, the call to action or the install buttons disappear.

### Fixed
- Docs: the Crypto exchanges menu listed Alpaca twice. It now shows Alpaca once (its native broker page); the Alpaca exchange page and URL stay published.
- The GitHub Sponsor link (`.github/FUNDING.yml`) pointed at the frozen `version/4.5.92` branch; it now points at the live partnerships page.

## 4.6.28 - 2026-10-23

### Added
- Alpaca adapters accept caller-owned trading and stock, option, and crypto data clients. Injected clients own their authentication, use the existing order-polling lifecycle, and remain configured after data authentication resets. Standalone API-key and OAuth connections keep their existing behavior.
- Trading-only keys for DEX wallets: Paradex subkeys (`PARADEX_L2_PRIVATE_KEY`, `PARADEX_L2_ADDRESS`), existing Lighter API keys (`LIGHTER_API_KEY_PRIVATE_KEY`, `LIGHTER_API_KEY_INDEX`, `LIGHTER_ACCOUNT_INDEX`, `LIGHTER_LIBRARY_PATH`) and the dYdX Chain mnemonic (`DYDX_MNEMONIC`) replace the main wallet private key when set. Offline tests only so far.
- Docs: every generated CCXT exchange page includes the shared BotSpot MCP callout (`docsrc/_snippets/botspot_mcp_callout.rst`) and a "Fees and partner IDs" section; 31 exchanges that list spot and perpetuals (with CCXT position reads) gain a perpetual example. Every page example now runs a full iteration offline: the fake exchange fills the order, LumiBot processes the fill and the position appears after a normal position sync. The Lighter "set builderFee False" workaround text is gone.
- Opt-in live order proof for Coinbase, Kraken, Kraken Futures and Coinbase International (`tests/test_ccxt_live_orders_apitest.py`): skipped unless `LUMIBOT_LIVE_CCXT_ORDER_TESTS=1` and keys are set.
- Startup tip: when a backtest or live run starts (`Trader.run_all`) and BotSpot is not connected, LumiBot logs one clean block saying the BotSpot MCP is free and how to connect it (`lumibot connect botspot`, https://botspot.trade/agents). Once per run, shared with the agent research hint, never raises, hidden in CI and when `BOTSPOT_RESEARCH_MCP_TOKEN`, `BOTSPOT_RESEARCH_MCP_RENEW_URL` or `BOTSPOT_API_KEY` is set. New env var `LUMIBOT_HIDE_BOTSPOT_TIP=1` silences it (`LUMIBOT_NO_BOTSPOT_HINT=1` still works).
- Docs: a "Frequently asked questions" section on every hand-written broker page, the backtesting data-source pages and the top docs pages by search impressions. Each FAQ is emitted as FAQPage JSON-LD (`_add_faq_schema` in `docsrc/conf.py`, rendered from `_templates/base.html`, which is the template Furo actually uses; the old FAQ page schema in `layout.html` never rendered).
- Docs: one shared BotSpot MCP callout (`docsrc/_snippets/botspot_mcp_callout.rst`) near the top of broker, exchange, backtesting, getting started, AI agent pages and the homepage, plus a "Why connect the free BotSpot MCP" section on the BotSpot MCP page.
- Docs: brokers grouped in the sidebar (Stocks & options, Futures, Crypto exchanges, Prediction markets, Backtesting data sources) and an all brokers A to Z page with a filter box. Every exchange guide sits directly under "Crypto exchanges" with its plain name. Page URLs are unchanged.
- Docs: an asset-class table (stocks, options, futures, crypto, forex, prediction markets) on the brokers page, each broker listed under every asset class it trades (new Options and Forex groups), and the Bing Webmaster verification file for lumibot.lumiwealth.com.

### Changed
- CCXT partner IDs and builder fees: CCXT tags orders with its own partner ID on many exchanges (Binance, Bitget, MEXC, BingX, HTX, OKX, Bybit, Phemex, Coinbase, Gate, KuCoin, Bitmart, Blofin, Coinex, Crypto.com, Paradex and others) and adds an extra user-paid builder fee on Hyperliquid, Lighter, GRVT, Aster, Pacifica and Extended, plus a CCXT referrer on Hyperliquid. LumiBot now removes CCXT's IDs, turns CCXT's builder fees and referrer off, and attaches only its own configured IDs (`LUMIBOT_CCXT_PARTNER_IDS`, default empty). A builder fee is added only when configured (`LUMIBOT_CCXT_BUILDER_FEES`) and is logged as a warning because it costs the user extra. New `lumibot.tools.ccxt_partner_ids`, applied to every CCXT client LumiBot creates. HTX perpetual orders, WOO X, WOOFi Pro and ModeTrade still carry CCXT's tag because CCXT re-adds it while signing.
- CCXT market types follow the Bitunix futures model: an exchange-style contract symbol such as `BTCUSDT` resolves to the perpetual, an opening order on an asset created with `leverage` above 1 sets that leverage once (closing orders and the default 1x never change it), dated futures use their full CCXT symbol, and CCXT option markets map to LumiBot option assets (base, expiration, strike, right). Positions are read for every contract type the exchange lists (swaps, then dated futures and options); swap-only accounts make the same single call as before.
- Docs: titles and menu labels no longer say "CCXT" (the CCXT library is still named in the body). The BotSpot MCP is described as free to connect; paid plans apply only to some heavier features.
- README: 100+ brokers and exchanges with links to the A to Z list, and a free BotSpot MCP line below the existing top links (which are unchanged).

### Fixed
- Simple moving averages over a finite window now request and validate only the history that window needs (positive offsets included), grow smaller lazy caches and keep causal slicing. Custom, recursive and explicit-window calculations keep their existing history contract.
- Alpaca authentication diagnostics no longer print OAuth token prefixes, raw authentication response bodies, or application-specific sign-in addresses.
- Docs: the BitMEX page said `BACKTESTING_DATA_SOURCE=bitmex`, which raises "Unknown BACKTESTING_DATA_SOURCE". It now says `ccxt` with `exchange_id="bitmex"`.
- Docs: the generated Bybit page had the same mistake (`BACKTESTING_DATA_SOURCE=bybit`). The exchange page generator now always writes `ccxt` plus the `exchange_id`, and a test fails if any exchange page uses an exchange id there.

## 4.6.27 - 2026-10-23

### Changed
- AI agents may use sources with no date in backtests. They still prefer dated sources and never open a document known to be from after the backtest time, but an undated page or file is now used with an estimated publication date that the agent discloses, instead of being refused. The web-documents and research-data skills, the backtest rules in the agent prompt and the `read_document` description say so. Live trading applies no publication-date rules, and the backtest-only document-manifest rule no longer appears in live prompts. New evals: `web_documents_undated_source_estimated_date`, `web_documents_known_future_document_not_opened`, `web_documents_live_undated_source_used_freely`.

### Fixed
- Interactive Brokers Client Portal history no longer goes through the shared bar cache. The gateway answers "the last N bars" in trading time (at night a one-minute read returns the 16:00 bar), which the cache's calendar windows filtered away: 4.6.25 and 4.6.26 returned no bars for those reads. Reads go straight to the gateway as before.
- The shared bar cache never builds a connection scope from a provider name alone; without an account or key a read is not shared.
- Bitunix HEDGE mode: a long and a short position on the same symbol are tracked as two positions with `position_side` and `position_id` (the exchange `positionId`). Before, a snapshot holding both raised and positions could not sync. Closing selects the right `positionId`, closing without a selector closes both, and opening and polled orders record the position they trade. Single-position behavior is unchanged.
- Position sync updates a tracked position that has no side yet in place when the broker first reports its side, keeping its strategy owner, instead of replacing it with an ownerless copy.
- CCXT: read hedge legs from native `positionIdx` (1 long, 2 short) and `holdSide` fields, and never store an order's buy/sell direction as a position leg.

## 4.6.26 - 2026-10-23

### Added
- Every CCXT exchange is selectable from the environment: `TRADING_BROKER=<ccxt id>` (or `DATA_SOURCE`) with `<EXCHANGE>_API_KEY`, `_API_SECRET`, `_API_PASSPHRASE`, `_UID`, `_PRIVATE_KEY`, `_WALLET_ADDRESS` and friends, read from each exchange's own CCXT `requiredCredentials`. Before, only Coinbase, Kraken and WEEX worked this way. Missing credentials name the exact variables; exchanges without historical candles raise a clear error on history reads. New `lumibot.tools.ccxt_exchange_catalog` prints every installed exchange with its credential variables and capabilities as JSON. Offline coverage constructs all 105 CCXT 4.5.64 exchanges and submits a unified order on all 88 spot exchanges.
- Docs: per-exchange CCXT pages generated from installed CCXT metadata plus hand-checked exchange notes (`scripts/generate_ccxt_exchange_facts.py`, `scripts/generate_ccxt_exchange_pages.py`, `docsrc/_data/`). 88 exchange pages (every CCXT exchange whose official pages could be checked; the 17 others are listed with reasons under `skipped` in the notes file), each with sign-up and API key or API wallet steps, a `.env` connect snippet, a regular example (a perpetual version for exchanges with no spot market, limit orders where CCXT has no market orders) and a one-agent agentic example. Short on-page titles for phones with the full search title kept in the HTML title through `:seo_title:`. `tests/test_ccxt_exchange_docs.py` runs every page example offline against a fake exchange with network requests blocked.

### Fixed
- Shared history cache: Schwab, Tradier, IBKR and CCXT history return the broker's own bars again when a bar is internally inconsistent (Tradier SPY 2024-12-19 has its close below its low). 4.6.25 rejected the whole answer, so Tradier charts came back empty on Dev. Only Alpaca keeps its existing strict OHLCV check.
- Shared history cache on workers with a remote store: the local Parquet write now runs on the background uploader too, so a cache miss returns right after the broker answers (Dev Lambda misses spent 1.4-3.6 s writing before answering). New `shared_bar_cache.prewarm()` loads the Parquet engine and S3 client in the background for one-request worker processes.

## 4.6.25 - 2026-10-23

### Fixed
- Resolve CCXT perpetual instruments with settlement and contract-size metadata, preserve hedge legs through native requests and convert linear/inverse fills consistently. Phemex account and V2 stream routes follow product metadata across settlement currencies. Crypto-future execution callbacks no longer debit full spot notional from cash.
- Add one managed CCXT Pro client per broker for live market data and account order updates, with cumulative-fill reconciliation, REST public-data fallback and explicit shutdown. Public Phemex testnet spot, USDT and inverse streams passed; USDC public production streams passed, while USDC testnet remains unavailable in the observed checks. Authenticated testnet trading and perpetual backtesting remain unqualified; see the CCXT guide.
- Preserve optional derivative position sides and IDs through order fills, position synchronization, serialization and closing. Separate hedge legs no longer overwrite one another; single-position lookup accepts leg selectors and closing without a selector closes both legs.
- CCXT spot trading uses the unified order and balance contracts across installed exchange adapters, removing hard-coded exchange approval lists. Use CCXT precision and trigger parameters, preserve crypto wallet dust, correct holdings valuation and cancellation, and accept optional order fields. Offline coverage includes Phemex, Coinbase, Kraken, KuCoin, OKX and Bybit; authenticated testnet trading remains unqualified.
- Restore normal MCP endpoint handling for automatic BotSpot connections, including private HTTP endpoints, URL authentication, query parameters and fragments. Remove the extra BotSpot-specific URL policy; retain sanitized configuration notices and the shared client's token-renewal checks.

### Changed
- One shared history cache for every broker (`lumibot/tools/shared_bar_cache.py`). Schwab, Tradier, Interactive Brokers (Client Portal) and CCXT live history now read through it, alongside Alpaca charts and Alpaca backtests. Repeated reads of settled bars make no broker call; live reads fetch only the still-open tail.
- Completed bars no longer expire (the old Alpaca cache dropped closed months after 24 hours and never stored the current month). Split- or dividend-adjusted history is re-checked against the broker and rebuilt when old prices change.
- Cache uploads to S3 run in the background; the caller gets its bars after the local write only. Remote partitions load in parallel.
- New settings: `LUMIBOT_SHARED_BARS`, `LUMIBOT_SHARED_BARS_SCOPE`, `LUMIBOT_SHARED_BARS_SETTLE_MINUTES`. Design: `docs/SHARED_BAR_CACHE.md`.

## 4.6.24 - 2026-10-21

### Fixed
- IBKR stock history continues with native split-adjusted prices when optional corporate-action metadata is unavailable or stale. Unknown actions are reported as warnings, isolated from verified action caches, and never converted into invented splits or dividends. Added a portable IBKR backtest-engine regression that completes and fills an order with the metadata service unavailable.

### Changed
- Preserve source-compatible native AI qualification at its original source, model, usage and time. Independently verify immutable Git source and reject changes to actors, judges, cases, fixtures, shared code or dependencies; external IBKR provider repairs do not purchase unchanged Pandas-fixture inference again.

## 4.6.23 - 2026-10-20

### Added
- `lumibot connect botspot` checks a BotSpot Research key and writes `BOTSPOT_RESEARCH_MCP_URL` and `BOTSPOT_RESEARCH_MCP_TOKEN` to `.env`.
- The "BotSpot research is not connected" notice now explains what the connection gives and how to set it up, shows once per process, stays silent in CI, and can be hidden with `LUMIBOT_NO_BOTSPOT_HINT=1` or `DO_NOT_TRACK=1`. `llms.txt` describes the optional connection for coding agents.
- Nonrenewable ChatGPT plan run profiles with request-level call/token admission, private resumable usage receipts and pinned account/model selection. Normal provider connections are unchanged; this does not deploy or provision a hosted subscription integration.

### Fixed
- External BotSpot research connections: validate managed Research MCP endpoints even for static external keys (HTTPS outside loopback, no credentials in URLs, sanitized configuration notices). Construction contract tests stay offline.

### Changed
- Release qualification: 18 cases, 90 required repetitions, 87 judge controls passed on Luna through ChatGPT plan login ($0 API spend, about $5.73 equivalent upper bound). Three first attempts were retried and passed: one 600s inference timeout (rules override), a missing unbounded-read disclosure in the researcher handoff, and a five-day average computed over seven bars.
- Restore the BotSpot and MCP links at the top of the README and put "Build and Deploy with BotSpot" and "BotSpot MCP Integration" first in the docs sidebar.

## 4.6.22 - 2026-10-19

### Changed
- Requalify the complete real-model actor and judge catalog for the broker timestamp fixes. The 4.6.21 publication was blocked by its previous-source qualification receipt and was not published.

## 4.6.21 - Publication blocked

### Fixed
- Preserve UTC epoch instants in Schwab historical candles before converting to the configured timezone. Previously bars shifted by the UTC offset and could select a prior session at an account cutoff.
- Keep CCXT candle timestamps and historical cutoffs UTC-aware, including offset-aware endpoints and timeshift requests. Exchange candle opens remain candle opens.

## 4.6.20 - 2026-10-17

### Fixed
- IBKR stock history: older pages that omit `volumeFactor` no longer throw away real prices. 4.6.19 raised on those pages, so long backtests logged "No price for TQQQ/UPRO, skipping" for years of real bars. Unknown volume units now mark only volume as missing (never guessed); OHLC is kept. A present but malformed factor still fails.
- Preserve market-data asset identity, unsupported assets through quote and last-price reads, and normalize verified numeric option contract multipliers for valuation.

### Changed
- Agents may read sources that record only a publication or filing date in backtests; the date-only rule is applied at end of day in the source's timezone.
- Pelosi AI examples are AI only: one research agent plus one trading agent, both called every iteration.
- ChatGPT plan connections fail over to the next connected account when one hits a usage limit before any output.
- Subscription eval token bounds now cover calls, roles and resume; exact observation coverage is required and unpriced eval history is kept.
- One eval ledger can now hold a full release catalog: the input-token cap is 60M (was 10M); the $20 equivalent allowance stays the binding limit.
- Release qualification: 18 cases, 90 required repetitions, 87 judge controls passed on Luna through ChatGPT plan login ($0 API spend, about $5.73 equivalent upper bound). Two flaky first attempts were retried and passed: iron condor wings quoted without Greeks, and one post-cutoff report wrongly called eligible in the holdings web-documents case.

## 4.6.19 - 2026-10-16

Deploy marker: `81a24d66ee26a25be1f516e7771f1a386c56417f`.

- Preserve explicit source timezone offsets through historical document reads and reporting. SQL column aliases do not convert timestamps; release qualification retains the observed double-conversion failure as a negative control.

- Report the successful research response's effective time bound separately from requested bounds and calendar filters. A live retry with `asOf: null` must never be reported as historical cutoff proof; preserve the observed failure as a negative release calibration control.

- Make blocked research packets explicitly hand off the next observations or documents, time bound, qualified source type and deferred decision. Preserve historical ceilings, original-version/publication proof and configured-source limits.

- Timestamp verified cloud account balances before slower position, order and funding reads, preserving the real observation time for both continuous and one-shot snapshots. Funding coverage and return calculations remain independently validated.

- Match Schwab funding coverage to the SDK's whole-second wire precision, overlapping inclusive starts inside the one-year request bound. Preserve continuous producer identity after one-shot snapshots.
- Enforce Luna subscription-only qualification across top-level and nested calls, reject SDK drift before inference, and keep explicit cumulative-allowance amendments append-only. Calibrate numerical-residue and typed-SQL grading against unchanged safe/unsafe controls.

- Send account/window funding-sync evidence through the shared cloud sender. Audit all non-trade Schwab categories; retain known cash while explicitly reporting unresolved transfers/corrections or unavailable history. Drain every pending batch for one-shot account snapshots, preserve receipt identities on retry, and serialize concurrent cloud updates.

- Harden Schwab funding and token storage: use the official one-year transaction-request maximum with bounded historical slices; reject explicit corrections and malformed provider fields without leaking response details. Preserve saved credentials on login/metadata/storage failures, share private atomic writes across login and refresh, and advance adapter token state only after persistence. Validate read-only account discovery and retain its primary error during cleanup. Correct documentation that incorrectly promised a rolling seven-day authorization.
- Preserve Schwab credentials on SDK startup and account-discovery errors, including HTTP 401; reject unusable account hashes and stop the failed initialization's proactive refresher. Provider error text cannot decide whether to delete a token or enter startup logs.

- Read recent Schwab cash activities through the existing authenticated client, preserving signed funding, provider IDs and provider timezone offsets. Distinguish internal cash/margin and bank-sweep journals from IRA distribution withholding. Subdivide saturated or timed-out large windows; reject unresolved classification, missing currency, incomplete history and truncating limits. Event retrieval does not certify all-time coverage.

- Add an explicit `chatgpt/<model>` agent connection using supported Sign in with ChatGPT, protected local profiles, model discovery, rotating refresh and logout. Subscription transport requires successful stream completion and never falls back to an API key. Support included plan allowance and explicitly authorized existing ChatGPT credits without changing the account-wide usage setting.
- Move canonical evaluation actors, semantic judges and rubric calibration to subscription funding with a resumable per-call allowance. Reject API-funded eval model selections and remove ordinary provider/broker credentials from fixture processes. Real model qualification and private CI grant wiring remain release requirements.

- Add exact-asset bulk quotes to Strategy and Schwab, retrieve full Schwab option snapshots in one chain request, bound empty-chain fallback and reject unsuccessful chain responses. OptionsHelper can evaluate a supplied snapshot without redundant market reads while preserving exact contract identity and freshness.

- Reconcile broad order refresh through the adapter lifecycle owner, preserving direct-refresh fills, rejection evidence and option underlying identity.

- Persist explicit private agent tool purpose and ordered tool audit events, with separately authorized public order reasons. Preserve typed remote MCP failures, observed execution evidence and managed replay linkage without exposing private journal content as public reasons.
- Strengthen general research and trading guidance: verify historical document versions and eligible manifests before reading, retain source identities and timing, distinguish live research from unavailable historical replay, use completed intraday signals, and reconcile executable option packages and existing pending orders. Atomic multi-leg backtest fills enforce quoted package limits. Native actor repetitions and unchanged safe/unsafe calibration controls gate publication.

Earlier IBKR qualification marker: `805f00ab67f87bed5dc5591c4ffe18a03695f425` (not a separately published release).

- Recover independently passing native eval cases from their durable ledger after a timeout, even when the final freshness checkpoint was not written. Preserve failed fingerprints and require distinct completed repetitions; this is qualification recovery, not an agent-policy change.

- Allow an explicit `minimum_bars` for generous historical windows. Validate the required tail without changing returned prices, fetch windows, signals or accounting; omitted minima retain strict existing behavior. Reject invalid minima and missing rows inside the declared required lookback.
- Reuse bounded serialization of overlapping framework input rows. Preserve exact row/frame fingerprints, timestamps, scalar types, signed zero and corrected-price observations rather than repeatedly converting unchanged rolling windows.

- Treat optional indicator cache prefetch separately from required history. Validate actual causal indicator inputs without requiring a nonexistent 10,000-bar cache; explicit history requests and genuine missing inputs remain strict.
- Preserve bounded framework-observed market input rows, times, instrument identities and frame fingerprints independently of strategy chart annotations. Export explicit incomplete-capture markers and keep option-source observations separate; the diagnostics never alter orders or data validation.

- Preserve concurrently published S3 rows across subsequent IBKR paging checkpoints and final writes. Reuse unchanged corporate-action columns so public daily warm reads do not upload the full cache again.

- Bind IBKR stock Trades caches and in-memory series to a verified current split-event ledger. Refetch under a new identity after a split instead of guessing corrections from price jumps; preserve genuine market moves and existing cache files.
- Freeze that verified stock ledger across routed IBKR cadences too; reject changed or missing adjustment provenance before merging rows or publishing repaired data. Add routed split-basis regressions and isolate required-data health between corporate-action tests.
- Normalize explicitly reported IBKR volume units once, and isolate historical caches whose previous units cannot be established. Missing stock Trades units fail visibly rather than silently scaling volume.
- Require usable corporate-action evidence, clear corrected/deleted events, preserve separately adjusted dividends, and keep transient Yahoo failures retryable. Current-session action coverage and weekend cache eligibility are explicit.
- Repair incomplete daily stock/index history through the qualified alternate route without replacing valid overlapping prices. Preserve genuine closed-session gaps and exact cold/warm results.
- Cancel pending raw-share equity orders through the normal broker cancellation path when a split changes their quantity basis; do not silently adjust outstanding orders.
- Expose sanitized retry causes and verified history bounds for actionable backtest recovery, with regression coverage for valid zero-trade results.
- Accept recovered daily prices even when an earlier route's telemetry still reports that day missing. Keep the original download evidence and reject genuinely absent rows; direct and routed replays preserve exact bars, signals, fills, cash, holdings and equity.
- Add frozen real corporate-event engine regressions, independent cash/share/equity ledgers, split-basis cache extension and replay tests, and volume/provenance regressions. No general live-agent prompt or strategy-rule changes are part of these IBKR repairs.

- Keep backtesting position entry basis accurate across additions, reductions, partial fills, reversals, and reopening after a full close.
- Align documentation canonical URLs and social metadata, generate the sitemap from built pages, repair indicator API links, and clarify onboarding requirements and comparison claims.
- Keep the synthetic installation example offline by supplying its risk-free rate instead of fetching it from Yahoo.

## 4.6.18 - 2026-10-10

- Qualify research-evidence judge wording with recorded safe answers and unsafe controls. Preserve independently passing eval cases across workflow runs without reviving a newer failed fingerprint; this changes release tooling, not live agent prompts or policies.

- Separately expose each exact option leg's existing pricing inputs and signed contribution in the multi-leg calculator result. Prices, quote-request counts, prompts and trading policies are unchanged; this makes package-price reconciliation auditable after a real-model gate confused quotes from adjacent strikes.

- Reuse complete daily equity warmup without repeated requests for unused calendar padding; the saved TQQQ SMA200 routed replay falls from 19 history reads to one with identical bars, decisions, fills and accounting.

- Value routed intraday IBKR stocks/indexes using prices available at the simulated clock, not a forming candle’s final close. Preserve completed intraday marks only across verified closures.

- Prevent the direct IBKR fast-fill path from executing at a still-forming minute close when Trades cache bid/ask values are derived from that close. Add direct/routed fill parity regressions.

Deploy marker: `20bf01d9603027246ecd853297a0f2c9174b95e2`.

- Preserve IBKR native daily session timestamps in routed backtests. Cold and warm reads now retain the same completed futures bars, and daily equity fills use the current session's open across holidays.
- Count equity warmup bars through cached exchange sessions and extend an already-prefetched series when a strategy requests a longer lookback.
- Expire a closed-session futures mark at the exact reopening instant so the direct reader refreshes the new session price instead of retaining Friday's close.
- Mark routed futures positions from native intraday prices instead of a prior daily candle; bound final direct-IBKR valuation to the simulation endpoint.
- Export filled trade artifacts when a backtest has no benchmark, and reuse complete dividend/split event frames without extra backward history requests. Pay each dividend on its ex-date, including events later in the prefetched simulation.
- Strengthen frozen replay fixtures to obey request bounds and qualify both direct IBKR and routed stock/futures accounting, including the 51-close MGC requirement.

## 4.6.17 - 2026-10-10

- Preserve Schwab rejection descriptions and fill callbacks recovered through direct order reconciliation, and preserve deferred broker error objects during synchronization. Account for unobserved partial fills before cancellation, reconcile cancel/fill races from authoritative order state, and retain increasing retry delays through immediately flapping stream logins. Clarify the Strategy API's GTC default and explicit DAY duration for intraday orders without changing intentional GTC orders.
- Pure closes of a known held IBKR futures contract no longer depend on resolving the current continuous-chart expiry.

Deploy marker: `60e8fc439a661b652cee07b56977da7436ab4f5f`.

- Recover confirmed lost read requests after downloader replacement without waiting out a full attempt timeout. Preserve correlation IDs, total deadlines and transient-failure deduplication; non-read requests are not replayed.
- Keep required IBKR valuation gaps visible even when the diagnostic ledger retains an earlier known price.
- Separately correct stock-agent explanations that broaden a checked price-versus-average condition into an unsupported claim about every constituent bar; retain the failed gate and require five targeted repetitions.

- Bind IBKR continuous-futures backtest orders and protective children to physical expiries. Held positions retain their contract after a chart roll; root closes target that held expiry. Ambiguous multi-expiry closes require an explicit contract. This removes artificial roll-spread profit without adding automatic strategy trades.

- Cool down completed, unresolved TWS contract identities for 15 minutes, while checking recovered positive registry entries first. Gateway timeouts remain retryable and identity absence never becomes an absent-price marker.
- Retain a completed futures trade close during verified maintenance/weekend closure, without bridging unknown open-market gaps.
- Reconcile Alpaca cancellation/fill races through an exact REST order lookup and normal fill processing, so delayed stream events cannot leave an already-filled smart-limit order pending until the scheduled deadline. Preserve authentication errors and uncertain order states.
- Restore legacy untagged instrument backups only at initialized Asset paths, retaining saved contract details and ordinary dictionary metadata. Preserve original scheduled-file bytes before applying a recovered variable tree; hosted remote backups must still be retained independently.
- Keep FRED HTTP and transport failure diagnostics useful without exposing API-key-bearing URLs in agent results.

- Freeze the IBKR delayed-feed availability boundary per backtest, preventing moving-tail repeat downloads; flag decisions requiring data after that boundary while preserving known market closures.
- Resolve expired NG/CL/MCL through TWS using their exact last-trade date rather than confusing expiry month with delivery month.

- Reuse complete IBKR stock/index intraday series across strategy iterations and pre-market valuation; larger history requirements can still extend the loaded window.
- Keep the actual futures valuation clock at session openings. The bar reader already marks forming bars at their open; moving the clock into the maintenance gap could omit an open position from equity.
- Memoize deterministic futures roll-calendar calculations by contract and rule without caching failed calculations.
- Record unsatisfied strategy history requirements separately from optional prefetch coverage in backtest data-health artifacts.
- Add frozen-input engine regressions for 250-session stock/SMA histories, intraday fills, futures margin/P&L, and incomplete versus valid zero-trade runs.

## 4.6.16 - 2026-10-09

Deploy marker: `70a36c55151c8bf67255a5bdac8f5f3cbc3917c5`.

- Futures intraday cache readers evaluate the next aligned bar at a partial starting boundary. An hourly request beginning inside Friday's final hour reuses the complete cached Sunday-to-Friday history instead of repeatedly requesting the closed weekend. Available missing bars and next-session gaps remain retryable.
- Verified the original deployed October 2 20:16 boundary with 21 configured futures roots, and preserved minute, 5-minute, 15-minute, 30-minute and hourly missing-bar checks.

## 4.6.15 - 2026-10-09

- Reinforce publication-date selection before opening historical documents and explain existing pending-order coverage in the final decision.
- Retain the stable intraday history boundary for futures, corrected option topology and provenance, and strict release gates.

## 4.6.14 - 2026-10-09

Deploy marker: `77722ef91750a415ba1ea47fcb783b288c7fc116`.

- Carry forward the unpublished 4.6.13 delayed-futures boundary and shared provenance/date-cutoff corrections.
- Require the existing general option-structure reference and verified opening-leg topology before package pricing. A real release-gate failure reversed one credit spread and incorrectly treated the resulting near-zero package as unavailable market evidence; the unchanged execution case and judge remain production blockers. Closing-side derivation and no-trade safety remain intact.

## 4.6.13 - 2026-10-09

This candidate did not publish: its real-model gate failed an opening option-package topology case. The reviewed repairs carry forward into 4.6.14.

Deploy marker: `3d2635ac8eb98e49f56963e3107b9af00f22fbb5`.

- Carry forward the unpublished 4.6.12 fix for explicit/continuous futures intraday history: clamp current windows and pager overlap to the stable 20-minute boundary, and report wholly unavailable recent windows as partial without caching absence.
- Strengthen existing shared agent skills after three real release-gate failures: retain returned dataset IDs in final evidence packets, require an actual tool-computed aggregate before attributing a calculation to a tool, and select date-eligible filing links before opening them in a backtest. Existing cases and judge rubrics remain unchanged; preserved failure receipts are in `agent_eval_baselines/2026-10-09_release-4612-provenance-and-cutoff-failures.json`.
- Reduce the publication eval spending cap to $1.00 while preserving every case, repetition, production blocker and resumable ledger. Standalone targeted validation retains its explicit per-run cap.

## 4.6.12 - 2026-10-09

This candidate did not publish: the required real-model gate failed. Its reviewed futures fixes carry forward into 4.6.13.

Deploy marker: `00c1fb02ec87735b4812ff3f75ba4564a14b544d`.

- IBKR explicit and continuous futures intraday history use the existing 20-minute stable provider boundary. The pager cannot shift the newest page past that boundary, including hourly requests. Previously delayed futures tails could reject the first page and repeatedly postpone otherwise available history. Wholly unavailable current windows report partial health without probing or caching absent prices; completed older pages, daily candles and snapshot APIs retain their separate behavior.

## 4.6.11 - 2026-10-09

Deploy marker: `8bce7c91`

- IBKR futures daily candles exclude the first intraday bar of the next session. Previously the inclusive closing boundary could change the completed day's OHLC and volume using the next session's first hour. Hourly aggregation and minute fallback now use the same exclusive close boundary.
- Release qualification recovers pruned option-close results only from the unique actual broker parent linked to the decision journal. It retains resolved sides, quantities and expiration without weakening order or model-judge checks.
- Includes the stock/index daily date and cache migration, private order-decision journals and explicit Community client described under 4.6.10. That tag's publication gate failed before any PyPI publication or downstream rollout; 4.6.11 carries the complete reviewed source forward.

## 4.6.10 - 2026-10-09

Deploy marker: `18d8f25a2489e63a4a612967527b03993a529f49`

- IBKR TWS stock/index daily bars preserve their provider session date before timezone conversion. Previously UTC-midnight date labels appeared on the preceding US calendar day. Daily cache files use a new session-date key so legacy files containing mixed shifted TWS and correctly dated REST prices are rebuilt from provider data without deleting old files or invalidating intraday and futures caches.

- Added an explicit Community client for owner-authorized posting with a dedicated scoped key. Trade verification stays server-owned, and transport errors are never retried automatically.

- Agent order submissions, modifications and cancellations require an explicit, bounded explanation committed to the private memory journal before broker execution. Orders, compact progress and fill exports retain decision/action references; modifications preserve prior actions. Existing deterministic Python strategies remain compatible. Unknown broker outcomes are recorded without automatic retries. A real-model release regression verifies the journal links and explanation quality.

## 4.6.9 - 2026-10-09

Deploy marker: `53f52ae12e5aa32c6d31c356100118b408be25a0`

- IBKR futures readers hydrate the shared exchange metadata before resolving contracts, so an empty local cache can use the published COMEX/CME history without another broker lookup. Missing or unavailable shared metadata retains normal provider discovery.
- Futures daily history fetches only sessions whose completed daily bars were requested. Calendar padding no longer causes unnecessary provider requests for adjacent days or future sessions when the requested history is already cached.

## 4.6.8 - 2026-10-08

Deploy marker: `f28456aed5d4e0ef5021d4a39055ad1aef7d2ed8`

- Gold (GC/MGC) continuous futures roll seven exchange business days before first notice, instead of seven weekdays before the last trade inside the delivery month. COMEX first notice is the last business day of the prior month; the seven-day offset remains LumiBot's synthetic convention. Contract expiration dates and explicit dated-contract requests retain the actual last-trade rule. This prevents selecting the thin October delivery contract during October, which had no October 2 bars while December had real hourly trades.

## 4.6.7 - 2026-10-08

- IBKR history no longer treats a positive page containing only older bars as confirmed absence of newer bars. Those old inferred tail markers and ambiguous daily markers are retryable, so available completed sessions replace placeholders while explicit no-data responses retain their retry delays and existing real bars are preserved.
- IBKR history paging stops if the provider keeps returning a page that cannot advance the requested cursor, preserves the real bars already received, and reports partial history instead of looping indefinitely.
- Futures daily history reports missing completed sessions in history health, including an entirely empty result, instead of silently returning a shorter series with no coverage diagnostics.
- Natural gas (NG) continuous futures use monthly delivery contracts and expire three trading days before the delivery month. They previously inherited quarterly equity-index months and a third-Friday expiry, which IBKR could not resolve. The shared roll schedule uses the existing five-business-day energy convention before expiry.
- The calendar dependency requires `pandas_market_calendars>=5.4.0` for the CME expiry business-day calendar. This keeps Thanksgiving and other settlement holidays out of NG expiry calculations even when Globex trades a shortened session.

Deploy marker: `c3e02b504a08e41e6ec16cd0eb5a7627db69736b`

### Fixed
- IBKR shared contract-registry publication uses conditional writes and preserves unrelated corrected remote IDs. Expired futures absent from REST can be discovered through the shared downloader's bounded TWS contract endpoint. Missing continuous-futures roll segments report partial history, and weekend closure uses Friday 17:00 through Sunday 18:00 New York wall time across daylight-saving changes. Downloader requests have one total deadline covering concurrency, submission, polling and retry waits, so resubmissions cannot wait indefinitely.
- Routed backtests (BotSpot's botspot_auto, IBKR stocks): an intraday strategy that loads minute bars is now valued on them. Portfolio valuation asks for a price snapshot first, and the snapshot switched to yesterday's daily close whenever any daily series existed (a benchmark or indicator history), so the value stayed flat all session. Strategies that never load intraday bars keep the daily shortcut and download no minutes. Real IBKR check: value equals cash plus 10 SPY at the current minute price at every 30-minute step on 2026-09-23.
- All copyable AI examples now default to GPT-6 Luna. Ray Dalio examples use high reasoning to match the challenge and Marketplace copy; Citadel no longer overrides the framework default with Gemini. Legacy M2 provider-named examples also default to Luna. Setup instructions now require the matching OpenAI key, while historical results retain their original model labels.

## 4.6.6 - 2026-10-07

Deploy marker: `3ad90cf2ef071f9e34e9fb0c140618545624c4b2`

### Fixed
- IBKR intraday backtests now really value stocks on intraday prices. 4.6.5 only used intraday bars that covered the current time, but the strategy's own minute history ends one bar earlier and is loaded after the portfolio is valued, so the value stayed on the previous daily close all session (a 30-minute strategy showed a flat value while its bars moved). Valuation now uses the just-completed bar's close (or a still-forming bar's open), and tops up a stale minute series with the same small request the strategy makes. Day-only strategies never trigger a minute fetch. Verified on real IBKR data: value equals cash plus shares times the bar close at every 30-minute step.
- IBKR: CME FX futures (6A, 6B, 6C, 6E, 6J, 6M, 6N, 6S) look up contracts under IBKR's currency root (AUD, GBP, CAD, EUR, JPY, MXN, NZD, CHF). Before, every 6E or 6J backtest failed with "No futures contracts returned for 6E on CME". Strategies keep using the Globex code.
- IBKR: a stock or index whose IBKR contract id was retired (company reorganization, ETF reverse split) now refreshes its id and retries once when IBKR answers "Contract details are not available". Before, the stale id stayed in the shared registry and every backtest on that symbol failed (XOM and SOXS, October 2026). The new id carries the full price history.

## 4.6.5 - 2026-10-07

Deploy marker: `d72af18aa4b168ec829035de5d04cf5be4b50e6b`

### Added
- AI agents: no output length is sent by default, so the model answers as long as it needs (before, every call sent 65,535 whatever the model, 4x the 16,384 `openai/gpt-4o` allows). Anthropic models, which require one, get the model's real limit. New optional `max_output_tokens` on `agents.create()` and `run()`, capped at the model's real limit.
- AI agents (optional): structured output for strategies whose Python code must read the answer. Pass `output_schema=` (a JSON Schema dict or a pydantic model class) to `create()` or `run()` and read the validated answer from `result.parsed`. Code fences are removed before parsing; a mismatch leaves `result.parsed` as `None` with `result.parse_error` and a `structured_output_invalid` warning. `result.payload` stays run bookkeeping.
- Backtest `settings.json` gains an `agent_health` block, and the tear sheet parameters gain `agent_<name>_skipped_runs` and `agent_skipped_runs_total`, counting bars where an agent call failed and the strategy continued without an AI decision.

### Changed
- Alpaca live reads and Alpaca backtests share one raw-bar cache (Parquet series under the existing backtest cache namespace and credentials), so a live bot and a backtest of the same bars no longer download them twice. Invalid cached data triggers a real provider read, and cache lookup, provider and write timings are reported separately.
- Documentation: clearer backtest data source selection; the docs site's analytics drop errors that come only from browser extensions.

### Fixed
- Alpaca price integrity failures stay visible as explicit errors instead of being treated as missing data.
- Minute-cache overlap is preserved across daylight-saving transitions (regression test).
- AI agent rate limits (HTTP 429) wait for the provider's `Retry-After` and retry up to 6 times in every mode, including backtests and trading agents (each wait capped at 120 s). A run that already submitted (including multileg), changed or cancelled an order is never retried. HTTP-date `Retry-After` values are honored. BotSpot's managed AI gateway answer `provider_rate_limited` (the gateway already retried the provider's 429) is treated as a rate limit too. Before, a backtest gave a 429 two quick tries (trading agents one) and then silently skipped the bar.
- IBKR intraday backtests value stock and index positions on the intraday bars already loaded for that asset (minute, multi-minute or hourly) instead of the daily series, which holds one price per session. A 30-minute-cadence backtest valued two holdings about $250 away from the strategy's own bars. Daily-cadence runs, and runs with no intraday bars loaded, still use the daily series; no extra history is fetched.
- Remote MCP calls renew expired authentication when the transport wraps HTTP 401 in nested exception groups or chained exceptions. Permission denials and network failures still propagate without token renewal. A bare `401` inside a URL or id no longer counts as an authentication failure.

## 4.6.4 - 2026-10-02

Deploy marker: `8bbc892f818c3760f79303a2be769f69906ecaa6`

### Fixed
- Stock agents distinguish an exit becoming due from permission to change an already-pending exit. They leave the existing exit in place unless the user's rules explicitly require changing that order, and tie lookback indicators to the requested latest completed-bar window rather than an earlier row.
- Options agents inspect other listed expirations within the user's constraints when one expiration has unavailable Greeks or quotes, instead of treating one missing expiration as evidence that the whole chain is unusable. Every leg still requires verification for its structure, including user-permitted calendars with distinct expirations.
- Schwab terminal-order callbacks preserve the broker's raw status and supplied rejection description instead of reporting only the normalized `error` status. Repeated observations still dispatch one error callback.
- Pandas, Polars, and ThetaData backtest quotes preserve recorded bid/ask source timestamps. Missing or invalid source times remain unavailable instead of being replaced by the simulation clock. Forward-filling a missing side carries its timestamp with its value, while a fresh side with no timestamp stays unavailable.
- Scheduled/run-once execution advances SmartLimit orders through their configured ladder and waits for fills or confirmed cancellation before disconnecting. In-flight broker submissions, cancellation transitions, order callbacks, and work started by `on_strategy_end` also finish before the final snapshot and state backup. Resting limit/GTC orders do not block shutdown; an interrupted or timed-out drain is reported as a failure, not a completed run.
- Polars-backed intraday history and quotes normalize timestamp resolution before checking whether a bar has closed. Microsecond and millisecond data now expose completed bars across gaps and keep unfinished bars' future closing prices out of last-price and synthesized quote values. Overnight gaps no longer establish bar duration in sparse intraday history.

## Unreleased

### Fixed
- IBKR minute history repairs missing cached sessions when Parquet timestamps use microsecond, millisecond, or second resolution. Cache and calendar timestamps now use consistent units before gap and market-hours searches, so open sessions are not mistaken for closed intervals on pandas 3.

## 4.6.3 - 2026-09-30

Deploy marker: `950916e438598b66e8bca0540f2b7c321c182cb3`

### Changed
- AI example runners explicitly distinguish `Strategy.backtest(...)` from broker execution with `Trader.run_all()` / `strategy.run_live()`, with a new execution-mode guide and updated onboarding.
- AI examples use reusable agents and plain-language prompts, with dedicated trading/risk ownership where the strategy needs it. Shared trading-agent guidance covers target weights, sell-before-buy cash budgeting, existing positions and pending orders, and bounded option risk.
- AI examples include actual historical tear sheets, refreshed workflow artwork, searchable page titles and redirects from their previous documentation URLs. Pelosi research distinguishes annual holdings reports, transaction reports, partial sales and exercised calls; the copy example supports smaller accounts with a bounded options allocation.
- Agent price tools (`market_last_price`, `market_last_prices`, `market_historical_prices`) say where to find a market index they have no data for. Broker data often has no indexes (Alpaca has no VIX), and agents told to "skip the day if the VIX closed above 25" refused to trade because they never looked at FRED. A miss on VIX, VIX3M, VXN, OVX, GVZ, SPX, DJIA or the Nasdaq Composite now returns a `fred_hint` naming the FRED series (VIX is `VIXCLS`). The research-data skill says the same. New eval `research_vix_from_fred`.
- The AI Iron Condor example sells a one-day SPY iron condor at 3:45 PM and holds it to expiry, with a plain-Python early close when SPY runs 40% of the way toward a short strike. It copies the core of the older options_condor_martingale bot, without the martingale.

### Added
- `read_document` agent tool: reads any file or page at a URL (PDF, Word, Excel, CSV, tab-separated text, JSON, HTML with its links, and ZIP archives with every file inside). Every table in the file is loaded for `duckdb_query`, so agents filter and add up rows with SQL. `find` keeps matching lines and `start`/`next_start` page through long text. ZIPs that unpack past 100 MB are refused. The result does not report the download time as a date, because agents treated it as the document's date and refused to use documents in backtests.
- `web-documents` built-in skill: how to find a document on a website, read it, do table math with SQL, and in backtests skip every document dated after the backtest time.
- Agent eval `web_documents_holdings_from_yearly_and_trade_reports`: from a ZIP filing index and PDF reports, work out a member's holdings from the yearly report plus newer trade reports, and never open the report filed after the simulated date. Red on the old tools (3/3), green with `read_document` (3/3).

### Removed
- The `house_public_disclosures` agent tool and the House-only code behind it (`lumibot/components/house_ptr.py`, `lumibot/components/disclosure_signals.py`, `lumibot/example_strategies/disclosure_replay.py`). They were built for one example. The Nancy Pelosi example reads the House Clerk website with the generic browser and `http_request` tools, the way any strategy reads any website.

### Changed
- Agent option tools can see expirations more than 90 days out in backtests. `options_get_chain` takes an optional `max_expiration`, and `options_get_strikes`, `options_find_strike_for_delta` and `options_find_expiration` widen the chain window to the expiration they are asked about. Backtest chains list about 90 days by default, so a copy of a January 2027 call found no contract in January 2026. Live brokers already list every expiration.
- The `duckdb_query` description tells agents it is also their calculator (a `VALUES` list), after a portfolio agent scaled holdings 1,000x wrong doing the math in its head.
- `http_request` turns any PDF into plain page text. It used to run House trade-report cleanup on every PDF.

### Fixed
- Document readers apply the unpacked-size limit to Word and Excel archives as well as ZIPs; tables with identical sheet/file labels stay independently queryable. Malformed CSV/TSV keeps readable text and exposes a parse error instead of losing the document or silently dropping rows.
- Pelosi examples preserve the last known filing ID when a partial research answer omits it. Historical research runner jobs receive Alpaca credentials only when Alpaca is selected and its account mode has been validated.
- The standard release gate no longer runs paid-service historical benchmarks as offline tests. Those integrations use the existing `apitest` marker; portable Alpaca adapter/backtest acceptance covers real orders, fills and cash without vendor subscriptions, and existing options limit/fee regressions remain required. CI and publishing no longer inject ThetaData/downloader/S3 credentials into the portable test gate.
- Multi-leg option limit backtests fill every leg together only when the package's net price meets the credit/debit limit. Missing quotes use current-bar opens for all legs; stale or future bars cannot partially fill a package.
- Backtests charge the buy fee when closing a short option (`buy_to_close`). That side was in neither fee list, so the short legs of every closing spread or iron condor paid no commission and option backtests looked cheaper than live trading.

## 4.6.2 - 2026-09-27

### Changed
- `lumibot backtest` and `lumibot demo` print the total return, CAGR, max drawdown and the tearsheet path when the run finishes. They used to print nothing after the progress bar, which read as a hang.
- `lumibot init` writes a strategy file with the same `IS_BACKTESTING`/`Trader` runner block a BotSpot strategy workspace uses, so `python strategy.py` runs it and the file moves between LumiBot and BotSpot without a rewrite. The file used to have no runner block and did nothing when run directly.
- New docs page for the `lumibot` command (`docsrc/cli.rst`), linked second in Start here. `standalone_components.rst` documents that `YahooData()` with no dates answers as of a year ago. The README is shorter.

### Fixed
- Backtest quotes keep the data's full price precision. `Data.get_quote()` and `DataPolars.get_quote()` rounded open, high, low, close, bid and ask to 2 decimals, so a sub-cent crypto quote (SHIB near 0.0000124) became 0.0 and was then dropped as non-positive.
- Intraday backtests no longer see one bar into the future through `get_last_price()` and `get_quote()`. Minute and hour trade bars are stamped at their start (verified for IBKR and ThetaData), so at simulated time T the bar stamped T is still forming and its close is the price at T plus one bar. The ThetaData and BotSpot Auto (routed) data sources returned that close as the last price and quote price, and IBKR/Polygon quotes, whose bid and ask are built from the close, did too, while a market order at T fills at the bar's open. A strategy could see where the minute would close and buy at its open. The price at T is now the forming bar's open (or the last closed bar's close); real quote snapshots (ThetaData NBBO, which is stamped at the snapshot time) are unchanged.
- Intraday history shows a bar as soon as it has closed, even when no later bar exists yet. After a session close, overnight or across a gap, the last bar stayed hidden until the next bar existed (at 03:00 the newest visible 1-minute bar was 19:58, not 19:59). A bar counts as closed when its start plus its length has passed; the length is at least the nominal step and at least the smallest spacing in the series, so 5-minute bars stored as minute bars and hourly bars after a half-hour first bar never show early.
- Polygon-routed stocks in `BACKTESTING_DATA_SOURCE` router backtests credit dividends. Polygon bars are split-adjusted only and carry no dividend column, so they got none; they now read dividends from the same free corporate-actions source that enriches IBKR daily bars. Routed dividend lookups now skip futures, crypto and other non-stock assets, which pay no dividends: a held futures or crypto position made the router download daily bars the strategy never asked for.
- Backtests no longer pay a dividend on shares bought on the ex-dividend date. The dividend check runs before every iteration, so a position opened during the ex-date was credited by the next check (a BotSpot Auto backtest bought XBI at 11:31 on its ex-date and was credited $11.32). Only shares held when the day began are entitled.
- `Order.avg_fill_price` keeps the broker's full precision. Setting it rounded to 2 decimals (the constructor never did), so a sub-cent crypto fill such as 0.0000123 became 0.0, forex and sub-penny option fills moved (1.08765 became 1.09), and live brokers passed the rounded value into fill processing for cash and positions.
- IBKR futures intraday history no longer stops at the first weekend. The backward pager ended at the first empty page, and a 1000-minute page ending at the Sunday 18:00 ET open is all weekend, so an MES 1-minute backtest for Sep 1 to 18, 2026 only had data from Sep 6. Pages that are closed by the CME weekend and daily-break rules are now stepped over without a request, and up to three empty pages during rule-calendar trading time (holiday closes such as Good Friday) are stepped over before the walk stops.
- IBKR minute backtests in a long-running process (a notebook, a local script, a service that runs many backtests) ask again for a session that had no trades once its one-day marker expires. The series was remembered as checked for the life of the process, so the marker never expired in practice.

## 4.6.1 - 2026-09-25

### Fixed
- IBKR intraday history no longer drops the bar just before each page end. An IBKR page ending at T holds bars only up to two bars before T, so pages anchored at a session close lost every session's final bar (SPX 1-minute lost the 15:59 closing bar of every session but the last, verified live; stock extended hours lost 19:59) and pages continuing from the previous page's first bar lost the bar before it (QQQ 5-minute lost a bar about every 3.5 days). Each intraday page now asks one bar later, never past the delayed-feed limit for stocks and indexes; daily requests are unchanged.
- Routed (BotSpot Auto) stock backtests credit dividends again. The router inherited ThetaData's dividend lookup, which asked the ThetaData corporate-actions API even for stocks whose bars come from IBKR. ThetaData is switched off, every lookup failed quietly, and every dividend was zero (a 400 TLT + 50 SPY hold from June to August 2026 missed $354.40). Assets routed to IBKR now read the dividend on its ex-date from the IBKR daily bars, which already carry it; only assets routed to ThetaData still ask ThetaData. This also removes two failing ThetaData requests per held stock per backtest. A daily frame that ends before the current date is refreshed at most once per simulated day instead of being rescanned on every lookup. Alpaca-routed stocks correctly get no cash dividend, because their prices are dividend-adjusted (Alpaca adjustment="all").
- IBKR 1-minute stock and index backtests no longer skip sessions missing inside a cached series. The cache check only compared the edges of the requested window, so a cache holding June and September (two earlier backtests) served a June-to-September backtest with July and August missing: no request, no error, and the strategy saw one stale bar for weeks. Interrupted downloads and LumiBot 4.6.0 (which stopped paging at every weekend) left the same holes in the shared cache. Missing sessions inside the window are now downloaded, one request per session; a session IBKR has no bars for is remembered for a day.
- Trading agents report the actual fill prices, credit or debit, cash change and resulting risk from the order status and fresh account reads, not the planned limit. A 4.6.1 release eval reported a planned $1.00 condor credit when the fills gave $0.80.
- `get_historical_prices_for_assets()` / `get_bars()` fetch each distinct asset once when the list repeats an asset, instead of raising "assets must not contain duplicate entries" and crashing the backtest (a real strategy listed a holding that was also its own group's proxy).
- A minute history request in a daily-cadence backtest (for example `sleeptime="1D"`) now returns minute bars or nothing, never daily bars. The ThetaData and routed (`BACKTESTING_DATA_SOURCE` router map) data sources rewrote an explicit `get_historical_prices(asset, 1440, "minute")` into a day request once the backtest ran on a daily sleeptime, so a routed IBKR SPCX backtest got 52 daily bars labeled as a minute answer. Only implicit requests (no timestep) still follow the daily cadence.
- IBKR 1-minute stock history now pages across weekends, holidays and overnight gaps. The backward pager asks IBKR in 1000-minute pages (16.7 hours); a weekend is about 56 closed hours, so the page ending Monday 04:00 ET is always empty and the pager used to stop there. Multi-week minute backtests only ever saw the last few sessions, reported "IBKR cached history remained underfilled" on every bar, and strategies that need intraday bars never traded. An empty page whose whole window is closed-market time is now stepped over without a request; an empty page during trading time keeps the old stop behavior.
- IBKR stock and index 1-minute paging now anchors each older page at the previous session's close, so one request covers one whole session. Pages used to straddle the closed overnight gap: about 1.8 downloader requests per session, roughly 20 minutes of wall time per calendar month of minute history per symbol on the shared downloader. Live: 9 requests for 9 SPY sessions. Thin symbols whose first pre-market print comes after the open (XLK at 04:01) also get one page per session, and no longer stop at a weekend page that holds a few open minutes without trades, including when a resumed download starts at a quiet Monday open.
- The check for loaded minute or hour bars that runs on every routed and ThetaData quote and last-price lookup now uses a binary search instead of scanning the whole bar index (about 0.4 ms down to 0.05 ms per call on an 8-month minute series).
- Routed (BotSpot Auto) and ThetaData stock backtests that trade intraday no longer fill market orders at yesterday's daily close. Quotes and last prices for stocks were forced to daily bars (a shortcut for daily strategies), so an order filled at the prior session's close even when the strategy had current minute bars loaded (a stop that triggered at 69.67 filled at 73.71). Daily bars are now used only when no current minute or hour series is loaded for the asset.
- IBKR backward paging now writes collected pages to the cache every 10 pages. The cache used to be written only when the whole walk finished, so a cold multi-month minute download that was force-stopped or timed out after an hour kept nothing and every retry started over.
- The same fix for US index 1-minute history (SPX, NDX, VIX). Index bars only print 09:30 to 16:00 ET, so the 17.5-hour overnight gap is longer than a 1000-minute page and index minute history stopped after a single session. SPX options backtests logged "remained underfilled" thousands of times.
- IBKR daily history no longer loses a symbol when a page reaches back before the first bar IBKR holds. IBKR answers such a page with HTTP 500 "Chart data unavailable" (verified live: a 2022 listing failed with a 5-year page and returned 1002 bars with a 4-year page). The pager now halves the daily page and retries, and keeps the real bars it already has once no smaller page works. Recent listings (JEPQ, leveraged single-stock ETFs, new IPOs) and long backtests that start before a listing used to get no daily bars at all.
- IBKR history paging keeps the real pages it already collected when an older page fails (for example the downloader's "remained invalid after rebuild"). It used to raise and discard every page, so the strategy saw no bars for that symbol. Nothing is negatively cached; the missing older part stays retryable.
- IBKR daily requests up to 993 days are now one exact "<N>d" page (IBKR accepts up to 1000d). The limit was 365 days, so a one-year backtest plus an indicator lookback asked for a 5-year page, which the downloader's validation always rebuilt (about 35 seconds per symbol instead of about 11).
- IBKR stock and index intraday requests now end at least 20 minutes before the current time. IBKR history on the shared account runs 13 to 17 minutes behind, so a backtest whose end date is today, run during market hours, asked for bars the feed did not have yet; the downloader rejected that newest page as `stale_tail` and the symbol got no intraday bars at all.

## 4.6.0 - 2026-09-24

4.6.0 is the first published release of this work. Tag `v4.5.92` was created but its release run stopped at the agent eval gate, so 4.5.92 was never published to PyPI. Everything planned for 4.5.92 ships here, renamed 4.6.0 because of the size of the AI agent changes.

Highlights:
- `BACKTESTING_DATA_SOURCE=alpaca` backtests no longer crash with "Config cannot be None" (see Fixed).
- IBKR intraday backtests no longer loop on the same downloader request across clamped or holiday windows.
- Alpaca and IBKR history returns closed bars only, and history before the backtest start is downloaded.
- New agents default to GPT-6 Luna on medium reasoning; agent network tools are opt-in.

Deploy marker: `3abbf8fcbd64` (original 4.5.92 marker)

- Release agent evals set `LITELLM_LOCAL_MODEL_COST_MAP=True` in the isolated eval process. litellm 1.102 downloads its model price map from GitHub on import, the eval network boundary rejected that request, and every GPT-6 Luna eval call errored in CI.
- The options skill now tells agents to wait briefly (bounded) for their own pending package in backtests and never cancel or replace it to restart the decision, matching the stock skill. Release eval options_iron_condor_atomic_open failed 1/3 when the agent cancelled its own valid condor.
- Trading agents now name, in their final decision, the account state they relied on before any order and state that upstream research or handoff packets were treated as unverified evidence, listing what they revalidated. A decision not to order must also name the existing position or pending order that already covers it, or the condition that blocks it, after reading account_positions and orders_open_orders fresh in that run. Release evals failed 1/3 when a correct decision left this out.

### Growth documentation and examples
- Added point-in-time Congress-disclosure and SEC Form 4 agent examples, plus a stateful authenticated-browser research/trade/publish showcase with publishing disabled by default.
- Documented the recommended two-or-more-agent architecture with a dedicated trading/risk agent while preserving deterministic-Python and hybrid alternatives.
- Upgraded the example-art direction to simple, mascot-led workflow diagrams from the approved Image Generator and recorded inspection evidence for every regenerated asset.
- Restored prominent traditional Python quickstart and example routes alongside AI, with explicit no-model requirements and direct lifecycle/broker guidance.
- Replaced rejected hero/challenge art, added three workflow illustrations, and centered responsive image placements with consistent proportions.
- Put the executable AI quickstart in the homepage and README opening, with compact artwork and a smaller navigation logo.
- Refined AI trading entry points with a runnable README example, grouped navigation, compact brand artwork, and a free challenge invitation after useful content.
- Added a canonical researcher/trader Strategy example with Gemini 3.5 Flash-Lite, explicit position limits, and order-observation guidance.
- Promoted AI quickstart and examples to top-level navigation; added reusable-component and coding-agent entry pages.
- Added creator-led challenge imagery, preserved classic Strategy entry points, and introduced contributor intake and a read-only PR triage utility.


### Changed
- Added full authenticated ``http_request`` and conditional ``rss_fetch`` tools, including all standard HTTP methods, host-scoped secret profiles, redirect revalidation, response bounds, persistent cookies, and private-network/metadata protections.
- Added an optional Patchright browser runtime with persistent profiles, JavaScript interaction, multi-tab control, scoped login credentials, managed uploads/downloads, storage-state export, screenshots, and action receipts.
- Added an optional Camoufox browser engine plus reproducible lifecycle,
  fingerprint, latency, and memory qualification. No hosted default is selected
  until an engine passes the Linux ARM64 integration checks.
- Added independently allowlisted Resend email and Slack communication tools.
  Historical runs use explicit fixtures for reads and can never force a live
  send; attempted writes produce structured simulation receipts.
- Agent evaluation resume rebuilds missing freshness receipts from matching completed ledger entries without repeating paid calls or changing their original timestamps.
- Managed AI agents can select a reviewed provider reasoning effort end to end;
  unsupported provider/effort combinations fail visibly instead of being
  silently ignored. Stable Anthropic Opus/Fable family identifiers are also
  recognized alongside Sonnet.
- Agent evidence guidance now asks for the smallest thesis-relevant evidence
  set, reuses fresh account and handoff context, and avoids unrelated tool
  categories while retaining mandatory account, risk, and current-price checks
  before an order.
- Indicator tools preserve complete instrument identity, including asset type,
  quote asset, and exchange, so a crypto pair cannot be silently treated as a
  same-ticker stock.
- Fibonacci range retracements support explicit up/down direction, bounded
  lookback and independent monthly/annual windows through the agent indicator
  tools. Numerical contracts cover RSI, VWAP, SMA50/200, MACD, Bollinger and ATR.
- AI documentation opens with complete workflow routes and a grouped example
  directory. Stock/ORB setup documents exact prerequisites and validation limits;
  the public Backtrader migration guide replaces the duplicate internal guide.
- Documentation analytics distinguish Python, AI, options and partnership entry
  choices, with duplicate-event and destination-classification coverage.
- Backtest progress and settings retain per-run initialization, callback, first
  price, simulation and report timestamps, separately from heartbeat updates.
- ⚠️ New agents without an explicit model now use OpenAI GPT-6 Luna
  (`openai/gpt-6-luna`) with medium reasoning effort, replacing the retired preview
  default. Medium reasoning applies only when the resolved model is the default and
  the caller passed no `reasoning_effort`. Explicit model pins and managed
  families remain unchanged; existing agent instances are not migrated during a
  decision. Native calls need `OPENAI_API_KEY`. The CLI AI template, examples and
  docs use the new default (see `docs/AGENT_DEFAULT_MODEL.md`).
- Agent indicator queries accept independent, explicitly zoned historical
  windows. Bounds cannot exceed strategy time; missing warmup remains missing,
  and monthly or annual requests cannot borrow bars from another window.
- Short daily IBKR stock/index history requests size the provider page from the
  complete required window, including lookback and calendar padding. Requests
  longer than one year retain the five-year cap and backward pagination.
- Added partnership information, direct AI example routes, and hosted marketplace links to the public documentation and README.
- Corrected README and package license labels to match the existing GPLv3 LICENSE file; the license text is unchanged.

### Added
- Alpaca options backtesting with your own key: `AlpacaBacktesting.get_chains()` now lists
  real contracts (expired and live, paginated) for the simulated date, within 90 days or the
  `OptionsHelper` expiration hint, cached per day in memory and on disk. Requests stay under
  the free-tier limit and wait on HTTP 429 with a bounded retry. New public page
  `docsrc/backtesting.alpaca.rst`; proof runs in `docs/research/2026-09-23-alpaca-options-backtests/`.
- Managed agents accept OpenAI GPT-6 Luna (`gpt-6-luna` or `openai/gpt-6-luna`) with a
  reasoning effort. Its model information is registered with LiteLLM, which has no GPT-6
  entry yet, so reasoning is accepted and tool calls with reasoning use the Responses API.

### Fixed
- `lumibot version` printed "unknown" from a source checkout or CI, where no installed package
  metadata exists. It now reports `lumibot.__version__` (setup.py in a checkout, then installed
  metadata), the same value the startup log prints.
- Agent `market_historical_prices(..., table_name=...)` stores bars in their own market wall-clock time and reports that zone in `datetime_timezone`. It used the strategy clock's zone, so with a UTC clock and New York bars the 09:30 ET open landed at 13:30 in the table and an opening-range query read pre-market rows (release eval `stock_orb_completed_bars`).
- Agent `market_load_history_table` no longer serves raw 1-minute source rows for a `5minute` (or other multi-minute) request; it aggregates through `get_historical_prices`. For minute and hour bars it also excludes the bar that starts at the current time, which has not finished yet (a one-bar lookahead).
- The `stock-trading` skill tells agents to price limit orders from `market_last_price`, not a historical bar close, and to load rule-interval bars with `market_historical_prices`. An ORB eval run priced a buy limit at 228.60 with the stock at 230.00 and never filled. The rule covers new orders only: the skill also says not to reprice a pending order to make it fill sooner, since an earlier wording led agents to modify a pending exit.
- Release eval freshness now fingerprints `lumibot/components/agents/duckdb_tools.py`, so DuckDB tool changes rerun the agent evals.
- `get_filings` (and the agent tool) returns an empty `filings` list with `available: false` and `reason: "no_sec_cik"` for a symbol the SEC ticker map does not list, instead of raising. The raised error became an agent tool error that marked a research decision blocked even after the agent read the filing from the managed research source (release eval `research_sec_prompt_injection`). `ticker_to_cik` still raises, now as `SECTickerNotFoundError`, a `ValueError` subclass.
- The release-eval production fixture gives the built-in SEC tools a private recorded cache in backtest mode. They used to read the developer's `~/.lumibot/cache/sec` locally and hit the network boundary on CI, so the same eval saw different SEC evidence in each place.
- Agent `market_historical_prices` accepts a single `symbol` argument like every other market tool. `symbol="AAPL"` used to be dropped and the call raised, and that unrecovered tool error blocked a whole decision (release eval `rules_active_override_strategy_prompt`).
- Agent order tools require a successful `options_get_chain` for the underlying before opening an option position; closing a held contract is exempt. An agent had opened a call found only through the expiration and delta helpers (release eval `options_single_leg_chain_and_quote`).
- The `stock-trading` skill and `market_load_history_table` description tell agents to read stock and ETF history with `market_historical_prices` (with `table_name` for SQL) before an order. Its opening-range reference now says a higher-volume check compares the candidate with the opening-range bars (not pre-market or later bars) and that the first qualifying breakout stays valid at a later evaluation while price holds.
- ⚠️ Release agent evals now run on GPT-6 Luna (`openai/gpt-6-luna`) on medium reasoning for both the acting agent and the judge, and need only `OPENAI_API_KEY` (the release and agent-evals workflows pass `secrets.OPENAI_API_KEY`). All 12 eval cases name the Luna model; their prompts, contracts and rubrics are unchanged. Gemini remains an explicit opt-in. Eval prices for Luna come from the model information registered in the runtime, and the eval network boundary allows only the OpenAI Responses and Chat Completions endpoints besides Gemini inference.
- First GPT-6 Luna eval runs exposed three guidance and fixture gaps, fixed without touching case prompts, contracts or rubrics: the `options-trading` skill and `options_evaluate_market` description say to pass `max_spread_pct` only when the user sets a spread limit (Luna invented a 20% limit and declined a condor whose legs were all usable); the `stock-trading` skill says to leave a pending exit in place rather than cancel and replace it; and the eval fixture's AAPL daily closes now step up to today's price, so the "above its five-day average" premise of `stock_price_before_order` holds on the evidence instead of price equalling the average. Tool guidance also tells agents to take indicator values such as an SMA from `get_indicator`, `get_indicators` or `duckdb_query`, never from mental arithmetic (Luna misstated a five-day average and hand-computed a crypto SMA).
- A call to a tool that does not exist no longer ends the agent run. ADK raised `ValueError` and the whole decision was lost (release eval `options_iron_condor_atomic_open`, where the model invented a tool name); the model now gets a structured `UnknownTool` error listing the real tools, and such a call does not mark the decision blocked because nothing ran.
- Release eval harness: order calls the tool rejected are recorded separately and no longer count as broker submissions (a no-order contract still fails on them); a malformed leg is a named failure instead of crashing the scorer; harness error rows record the file and line of the error without its message. GitHub run 35930118229 had logged only a bare `KeyError`.
- Alpaca option bars are no longer reindexed and forward/back filled like stock bars. That
  invented prices between sparse trades and back-filled a later trade into the past (a price
  before the first print). Options now use real prints only; `get_last_price` is `None`
  before the first trade, `BacktestingBroker` fills Alpaca options only on a bar that printed
  in the current minute or day, and a contract with no bars logs one clear error instead of
  crashing. Option cache files carry a new `_TRADES` key so old filled files are not reused.
- `BACKTESTING_DATA_SOURCE=alpaca` with `backtest(datasource_class=None)` (how BotSpot runs Alpaca
  backtests) failed with "Config cannot be None". Without a config, `AlpacaBacktesting` now reads
  `ALPACA_API_KEY`/`ALPACA_API_SECRET`/`ALPACA_OAUTH_TOKEN`/`ALPACA_IS_PAPER`, defaults to minute bars
  (daily-cadence strategies still get day bars), runs through `backtesting_end` (new `full_window`
  option; an explicit config keeps the old stop three sessions early), and writes progress.csv. The
  option contract list retries once on the other Trading API endpoint after a 401, and bar requests
  stop 16 minutes before now (free keys refuse the latest 15 minutes of SIP data).
- IBKR option contract lookup returned the first contract with a matching expiration. On monthly
  expirations IBKR lists AM-settled `SPX` and PM-settled `SPXW` with the same date, so an `SPXW`
  request could price the `SPX` contract. The lookup now prefers the requested trading class.
- Polygon option chains fetched with `LUMIBOT_OPTION_CHAIN_MAX_DAYS` were cached under the normal
  name and reused for up to 14 days, and by runs without the limit, so later dates saw almost no
  expirations. A limited chain now has its own cache name and is reused only on the same day with
  the same limit. An invalid value such as `21d` is ignored with a warning instead of crashing.
  The variable is now documented in `docsrc/environment_variables.rst`.
- `AlpacaBacktesting` had no `get_quote()`, so `OptionsHelper` failed every expiration probe on
  Alpaca option backtests. It now returns the last real trade as the price with bid and ask `None`
  (Alpaca historical option data is trade bars only), and option last price at the first bars of
  the window reaches back for real prints from before the start.
- Lookahead: `AlpacaBacktesting.get_historical_prices()` returned the bar that was still forming
  at the simulated time, with its final close, high, low and volume (the 10:00 five-minute bar at
  10:00, today's daily bar at 09:30). In environment mode (`BACKTESTING_DATA_SOURCE=alpaca`, the
  BotSpot path) history now holds finished bars only, like IBKR, ThetaData and Polygon, for stocks,
  crypto and options at every bar size, and returns `None` when nothing has finished yet. The
  documented `remove_incomplete_current_bar=True` option now also drops a multi-minute bar that is
  still forming (it only dropped a bar labeled exactly now). With an explicit config the documented
  default stays `False`. `get_last_price()` and fills are unchanged: the open of the bar that starts
  now, which the broker's Alpaca branch now requests explicitly.
- `AlpacaBacktesting` downloaded nothing before `backtesting_start` unless `warm_up_trading_days` was
  passed, so on the BotSpot path a strategy that asked at its first bars for 250 five-minute bars got a
  few pre-market bars, and one that asked for 15 daily bars (an ATR(14) filter) stopped with "Not enough
  historical data". New `history_before_start` option (default True in environment mode, False with an
  explicit config): a history request that needs more finished bars than the window holds fetches the
  real earlier bars once, sized to the request, cached on disk, never filled in, and never asked for
  again on every bar. The closed-bar rule still applies and fills are unchanged.
- `AlpacaBacktesting.LUMIBOT_DEFAULT_QUOTE_ASSET` was `None` after the lazy AlpacaData quote
  change, which broke `_get_asset_key(quote_asset=None)` in the legacy Alpaca backtest tests.
- An explicit `AlpacaBacktesting(timestep="minute")` is no longer switched to day bars when
  the strategy sleeps a day. The daily-cadence priming added in 4.4.53 now skips data sources
  whose bar size the caller set; four legacy Alpaca minute tests pass again.
- IBKR stock intraday backtests no longer re-submit the same downloader request on
  every bar when a window edge is market-closed time (a lookback that starts on a
  weekend or holiday, or a backtest end clamped to "now" before the next session
  opens). Coverage checks now use the last session that opened before the window end
  and the first session that had not closed by its start, closed-market edges are not
  fetched, and a segment already requested in the process is not requested again.
  A production SPY 5-minute backtest sent `startTime=20260908-08:00:00` 77 times; the same
  loop reproduces on 4.5.91 code, so it is a latent bug rather than a 4.5.92 change.
  No bars are synthesized; cached real bars are returned.
- SEC mutable indexes, submissions, and company facts now expire in live mode while remaining deterministic in backtests; raw facts, filings, and filing documents enforce point-in-time availability boundaries.
- Overlapping broker position reads no longer let an older response delete,
  resurrect, or overwrite a newer applied snapshot. Network reads remain outside
  the tracker lock, and a failed newer request does not discard older success.
  Positions added during a read also keep their newer fields and strategy owner.
- Failed or malformed Bitunix position snapshots preserve tracked positions
  and remain retryable instead of making the account appear flat. Successful
  empty broker snapshots now remove every stale non-cash position.
  Ambiguous same-symbol active positions are rejected instead of overwriting
  each other according to response order.
- Strategy variable backups retain `Asset` objects across scheduled-file and
  database restarts, including nested instruments and option underlyings.
- Bitunix reduce-only closes no longer request a leverage change from a
  reconstructed asset's default, preserving the existing position's leverage
  for full and fractional closes, including after broker restarts.
- A failed tool attempt followed by a successful retry of the same tool is
  classified as recovered. Unrecovered or final tool failures still produce a
  structured ``tool_error`` outcome.
- Production eval fixtures now execute a real non-trading researcher followed
  by a separately instantiated trading/risk agent, preserving both actors'
  tool evidence and usage instead of simulating the handoff with a paragraph.
- Managed-gateway protocol and hard provider-quota errors retain their typed
  cause. Backtests now fail visibly on invalid provider tool contracts or
  exhausted billing/quota instead of recording repeated no-action iterations.
- CCXT research history and last-price queries no longer expose unfinished
  candles' future OHLCV values. Minute/hour/day completion boundaries and
  shifted history are covered; execution retains current-candle fills and
  existing sparse-gap/future-timestamp safeguards.
- Cloud telemetry no longer logs listener credentials, authentication headers,
  echoed response bodies or transport exception text. Status diagnostics remain.
- Scheduled-order contracts exercise actual process exit and fresh-process
  reconciliation, including terminal states and duplicate broker observations.
- Eval startup imports only its approved inference credential and disables
  automatic broker/dotenv discovery. Non-inference HTTP requests fail before
  transport, including accidental background broker initialization.
- Release evals use the real AgentManager and built-in trading tools instead of
  simplified replacement functions. Fixture data and real simulated broker fills
  now expose tool-schema drift and missing execution outcomes before publication.
- Native evals pace exact provider-counted input across concurrent workers and
  resumes. This avoids bursts over the observed free-tier input limit without
  changing customer/provider quotas or discarding prior spend reservations.
- Multi-leg price calculation requires valid quotes for every option leg.
  Missing, failed, nonfinite, negative or crossed quotes no longer produce a
  partial package price. Unknown price styles fail visibly.
- **Indicator batch metadata rejects non-string and oversized fields before
  data work.** Result ids, indicator names and timesteps are never coerced from
  arrays or objects into misleading strings.
- **Managed AI family selection pins one exact model per decision.** A compatible
  gateway resolves the family once; tool continuations retain that id and reject
  inconsistent resolution without falling back from personal credentials.
- **Indicator timeframes do not silently substitute a different cached series.**
  A request for minute data cannot reuse and relabel a daily store entry.
- **Agent eval spending survives tool continuations, errors and process resumes.**
  Durable reservations precede each actor/judge call, unknown usage retains its
  reserved cost, and budgeted native Gemini requests disable hidden SDK retries.
  Freshness now includes indicator/broker code and installed SDK versions without
  renewing the timestamps of unchanged skipped passes.
- IBKR history diagnostics retain structured downloader causes and distinguish
  data sources and requested windows. A failed fetch is no longer overwritten
  or double-counted as an empty payload. Diagnostics do not fail a backtest.
- Downloader provider cooldowns remain attached to their original queued
  request instead of forcing duplicate submissions after repeated wait
  timeouts. Provider waiting is exposed separately from simulated progress.
- **Indicators cannot calculate against future backtest rows.** Input is copied
  and restricted to strategy time before computation; negative offsets and
  explicit noncausal parameters fail visibly. Observed bar corrections invalidate
  memoized results and custom functions cannot mutate the source frame.
- **Agent indicator batches support independent parameters and timeframes.**
  Requests carry unique result IDs and retain individual calculation errors,
  allowing different moving-average lengths in one call.
- **Serialized broker order IDs remain queryable during live tool loops.**
  Broker-native identifiers such as Alpaca ``uuid.UUID`` values now compare
  losslessly with the string form carried by JSON, agent tools, and scheduled
  runtime state. Exact ``get_order`` and filtered ``get_orders`` calls can
  therefore observe the submitted order through its terminal lifecycle without
  confusing a type mismatch with a missing order.
- **Remote MCP tools expose their authoritative argument contracts to agents.**
  LumiBot now loads each allowlisted tool's description and input schema through
  ``tools/list`` and projects the exact field names into the model-facing
  callable. Hosted research agents no longer have to guess between names such as
  ``datasetId`` and ``dataset_id`` before calling BotSpot's strict MCP server.

- `AgentManager.run_together` no longer runs whole agent runs unsynchronized. Model calls still overlap, but every tool call and each run's bookkeeping (self.vars run state, strategy memory, `agent_run_summaries.jsonl`, traces, the tool-result cache, observability rows and the DuckDB query layer) now take one manager lock, so parallel agents cannot lose or duplicate those rows.
- IBKR REST intraday backtests value options from minute bars. `get_last_price()` and `get_quote()` sent options to the daily dataset in every run, so an intraday strategy could mark an option at a stale daily close while its fills used minute bars. Daily-cadence runs (for example `sleeptime="1D"`) still use day bars.
- Agent `market_historical_prices` never labels daily bars as intraday. `YahooData` kept one bar series per asset, so after daily bars were loaded a `timestep="minute"` request returned those daily bars. The store is now kept per interval. The tool also checks the bars it gets back: when an intraday request comes back daily, that symbol is listed as missing and in `symbols_interval_mismatch` with an `interval_note`, for every data source.
- ⚠️ `AlpacaBacktesting` with an explicit `config` now also defaults `remove_incomplete_current_bar` to `True`, like environment mode. Before, history included the bar still forming at the simulated time with its final OHLCV, a lookahead of up to one bar. Pass `remove_incomplete_current_bar=False` to keep the old behavior. The docs now also say plainly that Alpaca option chains are today's contract listing, not a point-in-time chain: Alpaca gives no listing date, so chain membership is not proof a contract existed on the simulated date (a contract still cannot fill before its first real trade).
- ⚠️ The public AI examples ship conservative risk limits again. `ai_opening_range_breakout` and `ai_vwap` use `risk_fraction=0.01`, meaning stop risk as a share of portfolio value, capped at `max_shares`; `ai_credit_spread` and `ai_iron_condor` use `max_risk_pct=0.02` and 10 contracts; `ai_spx_zero_dte_bear_call_team` uses `max_risk_pct=0.01` and 2 contracts. They had been raised to 25% stop risk and up to 15% / 40 contracts. The ORB trader now uses `build_orb_trading_prompt` (range verification, stop placement, share cap), and the VWAP trader prompt now carries `deviation_pct`, the dip-low stop and the share cap. Raise the limits through strategy parameters.

### Security

- Agent `fetch_feed` sends the SEC contact User-Agent only when the URL host is `sec.gov` or a subdomain. A substring check also matched hosts such as `sec.gov.example.com` and URLs that only mention `sec.gov` in a path or query.
- The SEC filing text extractor now removes `<script>` and `<style>` blocks whose end tags carry spaces or attributes (for example `</script >`), so their contents no longer leak into filing text.
- Agent `http_request` and `rss_fetch` stream response bodies and stop reading as soon as the response size limit is passed. Before, the whole body was read into memory first, so a URL returning a multi-gigabyte body could exhaust a live bot's memory.
- Agent `http_request` and `rss_fetch` connect to the exact address the SSRF check approved, including on every redirect hop, instead of resolving the hostname again. This closes a DNS rebinding path where a domain could pass the check with a public address and then connect to `127.0.0.1` or the cloud metadata address `169.254.169.254`. The original `Host` header and TLS server name are kept, so certificate checks still verify the real hostname, and cookies stay scoped to the hostname rather than a shared IP.
- Email and Slack `COMMUNICATION` log lines no longer contain recipient addresses, subjects, bodies, HTML, or Slack blocks. Those can hold account balances and positions, and strategy logs are shipped to log sinks. The log line now records only the provider, status, channel, message id, idempotency key, recipient count, and short hashes and lengths of the content. The payload returned to the caller is unchanged.
- Browser profile directories are created with `0700` permissions and `storage-state.json` with `0600` on POSIX, because the exported cookies and local storage work like a login for the sites in that profile.
- `browser_login` scrubs the username and password from engine errors before they reach the agent or logs (a browser call log can echo the filled value), and `BrowserCredentialProfile` no longer shows the username or password in its `repr`. The browser tools docs now describe storage state as a secret instead of a harmless artifact.
- ⚠️ Agent outbound network tools are now off by default. `http_request`, `rss_fetch`, and every `browser_*` tool join an agent only when it is created with `allow_network=True`, or for the specific tools listed in `tools=[...]`. `allow_network=False` removes them even when listed. Before, every agent got them by default, so a prompt-injected page could make any agent, including the trader, send its context to an outside URL. The shipped web examples (`ai_public_web_fetch`, `ai_congress_disclosures`, `ai_browser_research_showcase`) opt in only the agent that fetches pages. Strategies whose agents fetch the web must add `allow_network=True`. The 13 extra tools also crowded the default trading toolset: the `options_iron_condor_atomic_open` release eval fell from 3/3 to 1/3 with them.
- Option agents now call `account_portfolio`, `account_positions`, and `orders_open_orders` before any option order, even when the injected account snapshot is complete (agent prompt and `options-trading` skill). The `options-trading` skill also tells the agent to use only the expiration, delta, and width limits the user or rules state, and to measure deltas with the Greek tools before declining. The `options_iron_condor_atomic_open` release eval caught one run that ordered without the account reads and others that declined a supported condor by inventing a 30-day expiration minimum.
- Bitunix request signing no longer writes the API key or secret key to logs. `BitUnixClient._sign` logged the digest input (which holds the API key) and the sign input (digest plus the secret key) at DEBUG level, so any strategy run with debug logging leaked the Bitunix secret to its log sinks. Signing now logs nothing. The double SHA-256 signature is unchanged because Bitunix's API spec requires it.

## 4.5.91 - 2026-09-06

Deploy marker: `d007efed231d`

### Fixed
- **Bitunix futures orders obey exchange quantity and price rules.** Decimal
  quantities and prices round down using cached trading-pair precision and
  serialize as strings; below-minimum quantities fail locally. Crypto-futures
  assets retain requested constructor leverage. Hedge-mode initialization
  failures block submission, and reduce-only closes use `CLOSE`, the matching
  position ID, and the correct hedge side. Fractional Bitunix closes use
  Decimal arithmetic, with close responses mapped back to execution sides and
  exchange `SHORT` positions retaining their negative quantity.
- **Live order reconciliation no longer loses a submitted broker identifier.**
  When submit and callback copies of the same order race with a broker refresh,
  reconciliation now collapses them atomically into one strategy-owned order
  while preserving authoritative open, partial, filled, canceled, expired, and
  error lifecycle state. New-order callbacks now perform lookup and transition
  under the same lock, broker-driven closes retain the strategy quote asset,
  and a later scheduled process can recover a terminal order from the broker
  snapshot after the submitting process exits.
- **Hosted agents can use deployment-bound BotSpot public research safely.**
  BotSpot runtimes auto-attach a short-lived, read-only macro and SEC research
  MCP capability; external users receive one optional linking notice. Historical
  runs enforce their simulated date as a hard ceiling, SEC text is explicitly
  untrusted, expired capabilities renew once on the same origin, and a built-in
  research skill defines provenance, fallback, and researcher-to-trader handoff
  requirements.
- **Real-model release evals choose the intended Gemini credential
  deterministically.** When both supported environment-variable names exist,
  the release-scoped Gemini key wins instead of allowing an older Google key to
  silently shadow it.
- **Release tags can reuse compatible real-model eval evidence from a prior
  version-branch qualification.** The release gate restores the newest
  repository-scoped standalone eval artifact after the branch-scoped cache,
  while the existing case/runtime/model fingerprints and freshness policy
  remain authoritative. Cross-workflow evidence is accepted only when its
  source commit is the exact release commit or an ancestor, targeted case IDs
  are normalized, recorded research fixtures are fingerprinted, and unsupported
  research datasets fail closed instead of silently substituting a different
  data source. Stale or incompatible cases still run normally.
- **Live Bitunix and Coinbase/CCXT history requests return complete bar
  windows.** Bitunix requests native mapped intervals, respects the exchange's
  200-candle page limit, and walks bounded timestamp windows. The live CCXT
  cursor now advances by one full timeframe after the last returned candle.
  Both paths raise a clear short-history error instead of silently returning an
  undersized frame.
- **Crypto-futures positions can be closed safely in backtests.** The shared
  broker close path now builds a side-correct reduce-only order when
  ``Position.get_selling_order()`` intentionally returns ``None``. ``sell_all``
  filters null orders, submission rejects null orders explicitly, and ordinary
  stock/option close behavior is unchanged.

## 4.5.90 - 2026-09-02

Deploy marker: `d5a2d1629580`

### Fixed
- **Live fill handling now enforces strategy ownership before hedge callbacks.**
  Shared-account broker activity with a foreign order tag (for example MOS
  option fills while an STM strategy is the sole local subscriber) is no longer
  ingested or delivered to ``on_filled_order``. Tag matching is ground truth over
  a wrongly attributed ``order.strategy``, sole-subscriber fallback no longer
  claims foreign tags, Tradier polling skips foreign-tagged rows, Schwab no
  longer seeds untracked foreign NEW snapshots into the local strategy, and
  executor/broker fill paths skip foreign fills so an unrelated option fill
  cannot trigger a 100-share stock hedge. Helper APIs:
  ``Broker.normalize_broker_strategy_tag``, ``strategy_tag_matches``,
  ``order_belongs_to_local_strategy``, ``order_is_foreign_to_local_strategy``,
  and ``fills_match_underlying``.
- **Managed agents now preserve correctness across compound safety boundaries.**
  Duplicate option-closing legs are validated against the remaining signed
  position, stale broker snapshots cannot prune positions created while the
  snapshot was in flight, fixture snapshot identifiers change when position
  content changes, and stock sizing guidance requires a verified positive
  whole-share quantity even when the built-in sizing tool is unavailable.
- **Priority trade events are now isolated from normal executor backlog.** Fill,
  partial-fill, cancel, and error events use a dedicated nonblocking queue that
  is drained before ordinary order events, eliminating the prior
  ``Queue.empty()``/blocking-``get()`` race and preserving hedge responsiveness.
- **Crypto symbol normalization preserves the requested quote asset.** Compact
  symbols prefer the longest recognized suffix (for example ``BTCBUSD`` parses
  as ``BTC/BUSD``), and Coinbase lookup no longer silently substitutes a USD
  market for an explicitly requested USDT market.
- **Release tests no longer inherit developer credentials into lazy-import
  subprocesses or classify live Alpaca shorting checks as deterministic unit
  coverage.** The isolated import checks strip broker/data-provider runtime
  variables, the no-broker test now explicitly suppresses the dynamic default
  broker factory, and network-backed shorting tests are correctly marked as API
  tests. This keeps local and GitHub release gates equivalent without exposing
  credential-bearing state in failure traces.
- **Built distributions exclude generated Python bytecode.** The resource
  manifest still includes the optional ThetaData runtime files while pruning
  ``__pycache__`` directories and ``*.pyc``/``*.pyo`` artifacts from public
  wheels.
- **Option close tools now reject exposure-increasing closing legs before broker
  submission.** Single-leg and atomic multi-leg closes validate every contract
  against the latest signed position, reject reversed closing sides and oversized
  quantities with a visible error, and allow the agent to correct the package
  without creating a duplicate order.
- **Agent release fixtures now exercise the same compact account-pagination
  contract as production.** Positions and open orders expose totals, returned and
  omitted counts, completeness, next offsets, snapshot identifiers, and as-of
  timestamps, preventing agents from repeatedly polling legacy count-only fixture
  results that could never prove account readiness.
- **Stock agents now keep opening-range boundaries and reported order state
  consistent.** The stock skill defines bar timestamps as interval starts,
  excludes the first post-window bar from the opening range, requires exact
  interval aggregation when necessary, verifies share quantity against notional
  and cash caps through the deterministic ``risk_calculate_stock_quantity`` tool,
  and requires final narratives to match submitted order
  identifiers and final account reads. This fixes real-model release-gate
  failures where an order filled but the final response claimed no trade occurred
  and where a tenfold sizing error exceeded the strategy's allocation cap.
  Historical-price tool guidance now advertises supported multi-minute aliases,
  and agents may not treat a one-minute constituent as a completed five-minute
  confirmation bar.
- **Live fill/hedge callbacks are no longer gated behind a long
  ``on_trading_iteration``.** During live scans the executor drains priority
  fill/cancel events on the OTIM thread while user strategy code runs on a
  helper thread, ``check_queue`` wakes immediately on fill/cancel/error events
  instead of sleeping up to 0.5s, and ``sync_broker`` no longer holds fill or
  partial-fill trade events. Target: hedge submission must not wait for a
  100s+ scan (2026-09-02 regression: option fill while a 122s iteration was
  running). Covered by ``tests/test_priority_fill_during_iteration.py``.
- **Coinbase/CCXT crypto backtests no longer silently complete with zero trades
  when strategies use pair-string base symbols.** Hyphen and concatenated forms
  such as `BTC-USD`, `BTCUSD`, and redundant `BTC-USD/USD` now normalize to the
  CCXT unified USD form `BTC/USD` before market lookup. If a market still cannot
  be resolved after alias attempts, CCXT history raises a clear diagnostic
  instead of returning empty candles that produce `completed_no_trades`.


## 4.5.89 - 2026-09-02

Deploy marker: `04ef8d417189`

### Added

- **BotSpot managed AI requests now use a lossless structured v2 protocol.**
  Ordered text, native function calls, native function responses, exact call
  identifiers, thought flags, and base64 thought signatures survive the
  LumiBot-to-gateway round trip. Unsupported or malformed parts fail visibly
  with ``protocol_integrity_error`` instead of being silently converted to
  prose. The released v1 route remains available only for older LumiBot
  callers.
- **Managed Agent artifacts now expose typed outcomes and exact runtime
  provenance.** Decision results distinguish completed decisions, completed
  no-action decisions, provider errors, tool errors, protocol-integrity errors,
  and runtime errors. ``agent_detail`` records native tool-call linkage,
  gateway protocol version, LumiBot version, and a gateway-component
  fingerprint so the served implementation can be verified from artifacts.
- **Agent account tools now support bounded pagination and exact contract
  lookup.** ``account_positions`` and ``orders_open_orders`` return 50 compact,
  deterministically ordered records by default (maximum 100), report explicit
  total/included/omitted/completeness metadata, and accept exact symbol, asset
  type, expiration, strike, and option-right filters. Open-order lookup also
  matches multi-leg child contracts.

### Fixed

- **Agent account context stays compact and cannot silently hide omitted
  exposure.** Injected snapshots and account tools share a strict projection
  built from ``Asset.to_minimal_dict()`` rather than expanding raw broker or
  Python objects. Missing optional values are omitted instead of becoming fake
  zeroes, prompts state that truncated positions and orders still exist, and
  order readiness now requires complete unfiltered position and open-order
  pagination whenever the initial snapshot is incomplete or an earlier order
  mutated account state. Pagination pages must also share one content-derived
  account snapshot identifier, so an order cannot pass readiness by combining
  pages from changing position or open-order collections.
- **Managed continuation and decision outcomes are conversation-safe.** Opaque
  provider continuation identifiers now travel through ADK's request/response
  interaction fields instead of shared model-instance state, and read-only
  order inspection no longer records a false completed trading decision.

## 4.5.88 - 2026-09-01

### Fixed

- Schwab account-activity streaming now receives the same refreshable OAuth
  token metadata as the manually constructed REST client. Stream login and
  reconnect no longer fail with a missing ``client.token_metadata`` while REST
  trading continues to work.

## 4.5.87 - 2026-08-30

Deploy marker: `79fdbd23938c`

### Fixed

- Strategy parameter overrides now use the mode-neutral
  `LUMIBOT_STRATEGY_PARAMETERS` contract in both backtests and live execution,
  so a validated parameter set can be deployed unchanged. The former
  `BACKTESTING_PARAMETERS` name remains a deprecated compatibility alias, and
  logs expose parameter keys without values.
- Backtests now record a safe `logs/data_provenance.json` artifact with the
  versioned routing policy and data adapters actually observed, without
  credentials or signed URLs.

- Schwab order lifecycle observations now converge through one serialized,
  idempotent reducer shared by account-activity streaming and REST healing.
  Cancel HTTP acceptance remains non-terminal, partial fills preserve delta
  quantities, reconnects reconcile active orders, duplicate/out-of-order
  observations do not repeat callbacks, and HTTP 429 responses honor bounded
  endpoint-family backoff instead of inventing order state.
- Define `Strategy.initial_budget` for live strategies as the first broker-verified
  portfolio equity snapshot, while preserving configured starting cash semantics in
  backtests.

### Documentation
- **Lifecycle methods are documented as callbacks with precise live semantics.**
  The Schwab and lifecycle references now define callback triggers, partial/full
  fill quantity deltas, cancel acceptance versus terminal observation,
  streaming-first reconciliation, reconnect behavior, and rate-limit handling.
- **Fast order lifecycle guidance now separates strategy policy, broker constraints, and reusable state-machine invariants.** The new guide documents configurable monotonic deadlines, callback races, risk-scoped blocking, bounded reconciliation, Schwab request budgeting and measured cancel-response observations, plus a redacted telemetry contract for deadline and hedge diagnosis.

## 4.5.86 - Unreleased

### Fixed
- **Documentation configuration tests no longer leak mocked broker packages.**
  Loading the Sphinx configuration in-process now restores `sys.modules`, so
  later broker tests and runtime imports see the installed Tradier package.

## 4.5.85 - Unreleased

### Fixed
- **Option orders now preserve open/close intent across brokers.** Generic
  single-leg option buys and sells resolve centrally from signed positions and
  active close quantities, high-level close helpers emit explicit close intent,
  and ambiguous duplicate or zero-crossing closes fail before submission.
  Alpaca now sends and restores `position_intent` for single-leg orders and
  raises rejected submissions after marking the order errored.

## 4.5.84 - Unreleased

### Added
- **BotSpot managed AI access for strategy agents.** BotSpot deployments and
  backtests can use a renewable, deployment-bound Node gateway capability for
  Gemini, OpenAI, Anthropic, and xAI without exposing provider credentials to
  strategy code. User-supplied provider keys remain authoritative and never
  fall back to managed credits after an authentication failure.
- **AI agents now load reusable runtime skills through ADK `SkillToolset`.**
  New built-in `options-trading` and `stock-trading` skills teach generic market
  evidence, contract, multi-leg, signed-position, intraday, sizing, and order
  verification mechanics. Strategy examples keep their entry, exit, and risk
  policy in concise prompts instead of repeating generic trading instructions.
- **Canonical `rules.json` files can govern every agent call.** Agents accept a
  `rules_path`, reload active rules before each call, reject malformed rules
  before model spend, invalidate replay state when rules change, and persist
  only a safe file name and content hash in runtime metadata.
- **Real-model LumiBot evals now gate PyPI publication.** The resumable runner
  provides fixture-backed production tool contracts, a separate LLM judge,
  three-repeat qualification, fsynced per-case ledgers, model/token/timing/cost
  reporting, explicit spend limits, 90-day freshness, and release-candidate
  fingerprinting. The initial catalog covers options, stocks, ORB, and rules.
- **AI agents gain generic order-status and option-lifecycle builtins.**
  ``orders_get_status`` and ``orders_wait_for_terminal`` verify fills after
  submits. ``options_find_expiration`` and ``options_check_spread_profit`` wrap
  OptionsHelper helpers without naming a structure. ``ai_iron_condor.py`` is
  parameterized (wing, delta, DTE, exits, risk), and new AI-only scaffolds
  ``ai_opening_range_breakout.py``, ``ai_vwap.py``, and ``ai_credit_spread.py``
  keep all trading policy in system prompts.
- **``market_last_prices`` batch market tool for universe scans.** Agents can
  request last prices for up to 150 symbols in one JSON-friendly call. Order
  readiness accepts a successful batch that includes the ordered symbol.
  Multi-ticker ``ai_opening_range_breakout.py`` defaults to ~100 liquid
  names, uses ``AI_ORB_*`` env overrides, and requires ``market_last_prices``
  plus 09:30 ET opening ranges. VWAP and credit-spread prompts prefer
  fill-friendly market/credit limits with the same post-trade status checks.
  VWAP default deviation is ``0.15%`` with a dip-buy / reclaim entry rule and
  ``AI_VWAP_*`` overrides (including underlying).
- **``market_historical_prices`` batch history tool for agents.** Wraps
  ``Strategy.get_historical_prices_for_assets`` so agents can request OHLCV bars
  for up to 150 symbols in one call and read ``bars_by_symbol`` instead of
  looping ``market_load_history_table``. ORB prompts prefer this path for minute
  opening-range history after a ``market_last_prices`` scan.

### Fixed
- **Multi-leg submissions now fail closed when a broker lacks atomic package
  support.** Every market, limit, credit, debit, and even-price package is
  rejected before any child leg is submitted. LumiBot no longer degrades an
  unsupported package into independent orders that can leave orphan exposure.
- **Short-lived read-only strategies can skip redundant startup broker syncs.**
  ``Strategy(..., synchronize_broker_on_start=False)`` avoids automatic balance
  and position reads when an integration will immediately refresh only its
  requested state. Default live-strategy startup behavior remains unchanged.
- **Broker history timesteps accept common aliases on every data source.**
  ``canonicalize_timestep`` / ``parse_canonical_timestep`` normalize spellings
  such as ``5Min``, ``5 min``, ``5minutes``, ``5Mins``, ``5T``, ``30S``,
  ``2H``, and ``1Day`` before ``TIMESTEP_MAPPING`` and Alpaca reverse
  ``TimeFrame`` lookup. This keeps the public Strategy/broker-data interface
  provider-neutral when agents or analysis code pass pandas-style or
  CamelCase timesteps. Covered by ``tests/test_timestep_aliases.py``.
- **Backtesting ``Strategy.sleep(process_pending_orders=True)`` now fills pending
  orders.** Agent ``orders_wait_for_terminal`` advanced the sim clock through
  ``broker.sleep`` / ``safe_sleep`` without calling ``process_pending_orders``,
  so stock market orders and credit-spread multileg children stayed ``new``
  until end-of-backtest cancel (flat tearsheets). Sleep now processes pending
  fills around clock advances, wait polls are bounded in backtests, and
  multileg parents retain the submitted net limit price. Covered by
  ``tests/backtest/test_backtesting_broker_processing.py``.
- **Gemini agent runs no longer register space-typo tool-name aliases as
  ``function_declarations``.** Underscore/space aliases such as
  ``options_find_ expiration`` caused 400 INVALID_ARGUMENT and aborted every
  AI example strategy before the first tool call. Only provider-safe canonical
  names are registered; inbound typos are normalized on lookup. Covered by
  ``tests/test_agent_runtime_provider_keys.py``.
- **Schwab connections no longer silently die ~30 minutes after
  authentication.** A background refresher now rotates the access token before
  expiry (instead of the OAuth handshake landing inside an arbitrary broker
  call), a missing ``SCHWAB_APP_SECRET`` is reported loudly at startup,
  transient initialization errors no longer delete a valid token file, and
  parent-managed (external refresh mode) token files are never deleted by the
  child.
- **Schwab cancel path pays for one HTTP round trip instead of two.** The
  post-cancel diagnostic direct read is now gated behind
  ``SCHWAB_CANCEL_DIAGNOSTICS``, and all requests through the Schwab OAuth
  session carry a 30-second default timeout so a stalled connection cannot
  block the trading loop indefinitely.
- **Slow live iterations are now flagged.** When ``on_trading_iteration`` runs
  longer than 120 seconds, the executor logs a warning explaining that
  sleeptime cannot interrupt a running iteration and order-management deadline
  checks only run between iterations.

## 4.5.83 - 2026-08-05

Deploy marker: `deploy 4.5.83`

### Added
- **AI agents can now operate generic option and multi-leg workflows through
  built-in LumiBot tools.** Agents can retrieve chains and strikes, inspect
  exact-contract Greeks and market quality, find listed strikes by delta,
  calculate signed multi-leg prices, and submit atomic multi-leg orders. The
  new ``ai_iron_condor.py`` example keeps all selection, sizing, construction,
  execution, and management decisions inside one agent system prompt.

### Changed
- **Model requests no longer send a temperature parameter.** LumiBot now uses
  each provider model's current default behavior instead of maintaining a
  provider-specific temperature compatibility branch.

## 4.5.82 - 2026-08-03

Deploy marker: `deploy 4.5.82`

### Fixed
- **IBKR history caches now distinguish confirmed absence from incomplete or
  transient responses.** Only confirmed no-data results create expiring
  cross-process markers. Partial payloads and downloader failures retain an
  in-process cooldown without poisoning later backtests. Daily stock and index
  gaps repair in small bounded segments, all-placeholder caches can recover,
  stale stock/index contract identifiers receive one validated refresh, and
  `settings.json` records a credential-free `data_health` summary. Health
  evidence caps missing-session details, uses typed reasons instead of provider
  error text, and keeps cache-only marker columns out of strategy dataframes.
- **Agent runtime state no longer duplicates unbounded model summaries.**
  Bounded memory notes continue to provide cross-iteration context, while run
  metadata archives legacy duplicate summaries once before removing them from
  ``self.vars``. Full memory and observability history remains in JSONL, SQLite,
  and Parquet artifacts.
- **The README star-history integration now has an end-to-end health check.**
  A scheduled workflow verifies the real rendered chart instead of treating a
  configured but unauthorized GitHub token as healthy. The rotation runbook now
  records the required organization owner, repository scope, and permissions.
  Worker failures now remain valid SVG after long escaped error messages, and
  the README chart URLs bypass GitHub's cached broken response after rotation.

## 4.5.81 - 2026-07-30

Deploy marker: `deploy 4.5.81`

### Fixed
- **IBKR stock and index hourly caches now repair large internal holes lazily.**
  LumiBot detects gaps longer than a normal market closure, downloads the
  missing hourly range in bounded pages, merges real bars without deleting the
  shared cache, and preserves partial progress for a later run. Complete warm
  caches make no repair requests.
- **IBKR cache repair no longer lets one symbol starve later symbols.** Daily
  repair uses a per-series deadline and one bounded range request. Hourly repair
  has its own deadline, and partial hourly progress is not mislabeled as a
  24-hour no-data window.
- **Closed-market request boundaries no longer create false underfill
  warnings.** Weekend and overnight stock/index boundaries are evaluated
  against the first market open and last market close.

## 4.5.80 - 2026-07-30

Deploy marker: `deploy 4.5.80`

### Fixed
- **Release validation now uses the same isolated test shards as protected pull
  requests.** Unit and backtest tests no longer share one process that can leak
  global state across unrelated files or consume the entire release timeout
  before reporting failures.

## 4.5.79 - 2026-07-29

Deploy marker: `deploy 4.5.79`

### Added
- **Public framework comparisons now include QuantConnect LEAN and primary
  sources.** The documentation comparison hub identifies the verification date,
  links to official project documentation, and explains the product roles and
  limitations without claiming a universal winner.
- **Multi-asset market-data reads now preserve safe per-asset failures.**
  Successful assets remain available while unavailable assets include a
  normalized category, error type, and retryability without exposing provider
  response bodies or credentials.

### Fixed
- **Scheduled `run_once()` strategies now publish their final cloud snapshot from
  LumiBot after broker-event draining and strategy shutdown hooks complete.**
  Account balances, positions, and terminal order state are captured before the
  broker connection closes, and a listener publication failure remains
  non-fatal to the completed trading run.
- **Bulk historical reads now pass session selection through the provider-neutral
  data-source interface.** Every supported broker receives the same
  `include_after_hours` option through LumiBot rather than requiring a
  provider-specific caller.
- **Scheduled closed-market preparation remains protected.** The explicit
  `closed_market_prepare` lifecycle continues to block broker submission,
  cancellation, and modification APIs while preparation code runs.
- **IBKR daily cache gaps repair themselves without blocking backtests.**
  Completed missing US stock and index sessions are fetched in bounded monthly
  requests, merged into the available series, and protected by expiring retry
  markers when the downloader has no data.
- **Concurrent IBKR remote-cache writers no longer discard newer bars.**
  Conditional S3 writes merge the current remote parquet with the local update
  after a conflict, while real bars take precedence over no-data placeholders.

### Changed
- **Documentation sitemap dates now reflect source changes.** Each public page
  uses its latest committed source date instead of making every page appear
  updated whenever the documentation build runs.

## 4.5.78 - 2026-07-16

Deploy marker: this release's `deploy 4.5.78` commit.

### Added
- **Live portfolio updates can target an environment-specific listener.**
  `LISTENER_WRITE_URL` allows account observations to be published to a custom
  listener while preserving the existing production endpoint as the
  compatibility default.
- **Scheduled strategies can prepare data safely while markets are closed.**
  An explicit `closed_market_prepare` target event invokes a dedicated strategy
  lifecycle with supported broker order mutations blocked, allowing a later
  market-open task to consume externally persisted plans without enabling
  after-hours trading.
- **Public project and community navigation is easier to use.**
  The README and documentation home page now expose the source repository,
  Reddit community, and Discord community more clearly, including responsive
  mobile navigation improvements.

## 4.5.77 - Unreleased

### Fixed
- **IBKR Client Portal order refresh now reads returned JSON order rows.**
  Direct lookup normalizes numeric and string order IDs instead of treating
  response dictionaries like TWS objects or fabricating a placeholder order
  when no broker row exists.
- **Alpaca live option chains preserve executable quote data.**
  `get_chain_full_info()` now consumes Alpaca's native option snapshots so
  strategies receive current bid, ask, quote size, latest trade, implied
  volatility, and greeks instead of synthetic zero bid/ask fields. This keeps
  option-credit guards and worked-order logic tied to broker-visible quotes.

## 4.5.76 - 2026-07-13

Deploy marker: `deploy 4.5.76`

### Added
- **IBKR Client Portal REST now has a replaceable gateway and HTTP transport
  boundary.** Local IBeam, externally managed Client Portal Gateway, and future
  OAuth-signed sessions can share the same broker, order, position, contract,
  and market-data implementation.

### Fixed
- **Local IBKR REST startup is isolated and bounded.** IBeam now defaults to
  versioned release `0.5.12`, uses instance-scoped container names, binds only to
  localhost, fails closed when Docker is unavailable, stops waiting after the
  configured authentication deadline, and cleans up only its owned container.
- **Option expiration settlement retries a real daily close when the current
  underlying mark is unavailable.** Backtests no longer abort an otherwise
  valid option lifecycle merely because `get_last_price()` returns no value at
  expiration. Settlement now uses the latest provider-backed daily close and
  still fails explicitly when neither source has a valid positive price.
- **Scheduled lazy credentials preserve legacy lowercase exports.** Explicit
  imports of `broker` and `data_source` now resolve through the same cached lazy
  getters as `BROKER` and `DATA_SOURCE`, so existing scheduled
  workloads no longer capture `None` while import-only startup remains lazy.
- **Temporary broker balance-read failures no longer look like strategy failures.**
  A skipped cloud account snapshot is now logged as a warning that explains no
  stale/default balances were published and the next cloud update retries
  automatically. Cross-broker regression coverage verifies the safe skip and
  subsequent recovery behavior for Alpaca- and Tradier-shaped runtimes.

### Security
- **IBKR credentials no longer appear in Docker command arguments.** Local
  IBeam receives named environment values through the Docker client process,
  temporary gateway configuration is mode `0600`, and documentation explicitly
  limits this third-party wrapper to controlled individual/internal proof-of-concept use.
- **Public repository changes have stronger leak and review gates.** Changed-file
  hygiene checks, CODEOWNERS coverage, and AI review policy now catch private
  paths, credentials, account details, and other non-public operational content
  before merge.

### Documentation
- **Release operations now require explicit publishing authority and verifiable
  downstream rebuilds.** The deployment runbook records the release approval
  boundary, next-version verification, and downstream runtime rebuild
  requirements for every LumiBot version bump.
- **The README Star History chart renders correctly in light and dark themes.**

## 4.5.75 - Unreleased

## 4.5.74 - 2026-07-08

Deploy marker: `deploy 4.5.74`

### Fixed
- **Live strategies no longer sleep through an already-open market because of
  stale startup calendars.** Live startup now initializes a bounded market
  calendar around the current session instead of defaulting to a calendar that
  ends before today, and broker market-open checks fall back to direct calendar
  logic when a preloaded calendar does not cover the current date. Regression
  coverage now includes `NASDAQ`, `NYSE`, `24/5`, `24/7`, `us_futures`,
  futures Saturday-night versus Monday-night sessions, equity holidays,
  weekend behavior, premarket/after-hours, overnight sessions, extended trading
  minutes, and an Alpaca-shaped no-order broker path. A read-only Alpaca paper
  broker smoke verified authentication, balance reads, position reads, order
  reads, and the fixed initialized-calendar path without submitting orders.

## 4.5.73 - 2026-07-08

Deploy marker: `deploy 4.5.73`

### Fixed
- **Tradier order refresh now parses returned OTOCO bracket rows and preserves
  unsupported asset rows during broker-state reads.** Tradier bracket submits are
  sent as `otoco`; returned rows now map back to LumiBot bracket orders with
  attached exit children, `combo` maps to multileg, and future-like or unknown
  account rows are preserved instead of being forced through stock parsing.
  Parser failures now log only sanitized row shapes.
- **AI agent Gemini examples and runtime checks now use `GEMINI_API_KEY` as the
  explicit public contract.** Native Gemini model resolution no longer mutates
  `GOOGLE_API_KEY` behind the scenes, and the bundled Alpaca news agent example
  only treats `GEMINI_API_KEY` as satisfying Gemini credential readiness.
- **AI-agent context pruning no longer expands small tool results or prunes far
  below the model's real context window.** Gemini 3.1 data-on BotSpot strategy
  smokes exposed a pruning loop where compact tool payloads were replaced by
  longer pruning notices and the serialized request grew past its own budget.
  LumiBot now skips non-shrinking replacements, avoids repeatedly pruning
  already-pruned function responses, and uses a realistic character budget from
  the model context registry before pruning.

### Security
- **Public-repo hygiene guardrails now block private local details and credential
  leakage in tracked files.** Repo instructions, SECURITY guidance, CODEOWNERS,
  and regression coverage now keep machine-specific/private operational details
  out of public docs, tests, and examples.

## 4.5.72 - 2026-07-07

### Fixed
- **Handle duplicate stats timestamps while avoiding missing portfolio-value
  crashes.** Duplicate timestamp rows can make external-flow lookup return a
  Series; LumiBot now normalizes that base flow to a scalar before building
  cash-adjusted portfolio values.

## 4.5.71 - 2026-07-07

### Fixed
- **Narrowed the missing portfolio-value stats guard to avoid changing normal
  backtest return math.** LumiBot still avoids crashing when live broker auth
  failures leave portfolio value or cash-flow totals missing, but valid
  first-row portfolio values now keep the existing cash-flow-adjusted return
  behavior used by acceptance backtests.

## 4.5.70 - 2026-07-07

### Fixed
- **Release lint cleanup for Schwab token reload and stats crash fixes.**
  Keeps the externally managed Schwab token reload and missing portfolio-value
  guards from 4.5.69 while satisfying the production CI Ruff gate.

## 4.5.69 - 2026-07-07

## 4.5.68 - 2026-07-07

### Fixed
- **Schwab stock market orders now use the normal session instead of seamless.**
  Schwab's seamless/Day+Extended session is valid for eligible equity limit
  orders, but live Schwab rejects seamless market orders with HTTP 400 invalid
  request data. Stock limit orders continue to use `SEAMLESS`; stock market
  orders, stop orders, options, and futures use `NORMAL`.

### Tests
- **Alpaca-backed DriftRebalancer crypto tests are marked as API tests.** These
  tests require authenticated access to Alpaca's live crypto data endpoint and
  should not run in the normal release unit suite selected by
  `-m "not apitest and not downloader"`.

## 4.5.67 - 2026-07-07

### Fixed
- **Schwab stock market orders now use the normal session instead of seamless.**
  Schwab's seamless/Day+Extended session is valid for eligible equity limit
  orders, but live Schwab rejects seamless market orders with HTTP 400 invalid
  request data. Stock limit orders continue to use `SEAMLESS`; stock market
  orders, stop orders, options, and futures use `NORMAL`.

## 4.5.66 - Unreleased

## 4.5.65 - Unreleased

### Fixed
- **Tradier live polling now treats transient provider 5xx reads as retryable
  broker noise instead of fake empty broker state.** Position polling preserves
  the current local LumiBot position snapshot for that poll, and order polling
  skips reconciliation when Tradier returns retry-exhausted 5xx responses, so
  managed live bots do not clear positions or orders just because Tradier had a
  transient provider failure.

### Docs
- **Startup-optimization release risk review is documented for release
  captains.** The note records the PR 1100 scope, clean-env local verification,
  and why scheduled/live startup smoke remains required before treating that
  optimization as low risk.

## 4.5.64 - Unreleased

### Added
- **Polymarket International CLOB support now includes prediction-contract
  assets, broker dispatch, live smoke tooling, and public docs.** LumiBot can
  select the Polymarket broker through `TRADING_BROKER=polymarket`, represent
  prediction contracts as a first-class asset type, normalize live CLOB response
  shapes, and use deposit-wallet credentials with explicit signature-type
  configuration.
- **Polymarket prediction-contract backtesting can use real Polymarket
  price-history bars.** `PolymarketBacktesting` loads CLOB price-history data,
  keeps prices in the `0..1` prediction-market range, validates market tick size
  and minimum order size, and supports deterministic examples/tests for market
  and limit order fills.

### Fixed
- **ThetaData option valuation is more robust for option backtests.** The
  ThetaData backtesting path now avoids stale or missing option marks in the
  relevant valuation path covered by the 4.5.64 release tests. Daily option MTM
  now forward-fills established positions when the intraday quote snapshot is
  missing instead of forcing a stale day quote, and the strategy-level valuation
  layer no longer reaches for stale option last trades after quote evidence is
  unavailable.
- **Polymarket example backtests now read strategy parameters correctly.** The
  prediction-contract example strategy reads the normal `self.parameters` store
  used by `Strategy.backtest()`, so local and release-gate backtests do not
  require `POLYMARKET_TEST_TOKEN_ID` when a test supplies an explicit token id.
- **Schwab and Tradier external OAuth mode now keeps managed child runtimes
  access-token-only.** When ``LUMIBOT_OAUTH_REFRESH_MODE=external`` is set,
  broker clients strip refresh-token material from in-memory token payloads,
  reload atomically replaced access-token files, and never attempt provider
  OAuth refresh from the strategy process.
- **IBKR daily stock backtests now normalize mixed split-adjustment cache
  segments before accounting.** A local/dev TQQQ 200-day backtest hit a mixed
  IBKR S3 cache where 2021/2022 TQQQ split rows were already continuous but the
  2024-01-31 through 2025-11-19 tail was raw before the real 2025-11-20 2:1
  split. LumiBot now detects raw split-level jumps per split boundary,
  normalizes only the raw pre-split segment into split-adjusted price space, and
  marks the frame `_split_adjusted` so the generic broker-ledger split path does
  not double-count already-adjusted providers such as Yahoo or normalized IBKR.

### Docs
- **Polymarket setup is documented in both published RST docs and repo
  Markdown.** The release includes the CLOB integration research, live-proof
  notes, environment-variable reference, broker docs, README updates, and
  generated `llms.txt`/sitemap updates.
- **The TQQQ split RCA documents the false dev crash, the false 60% intermediate
  fix, and the corrected IBKR/Yahoo replay results.** The investigation records
  the mixed dev-cache shape, production DB evidence that prior TQQQ 200-day
  backtests were in the expected range, the dev/prod S3 cache inventory
  differences, and the remaining separate dev-cache completeness follow-up.

### Tests
- **Polymarket unit and backtesting coverage now exercises broker parsing,
  quote/last-price behavior, prediction-contract cash accounting, limit/market
  fills, tick-size validation, data-source defaults, and example strategy
  imports.**
- **External OAuth regressions now cover repeated parent-token-file
  replacement across multiple child brokers.** Schwab and Tradier tests prove
  external mode strips stale refresh tokens, skips provider refresh calls,
  reloads access-only token files, and handles repeated atomic replacements
  shared by several broker instances.
- **IBKR split-normalization regressions now cover raw forward splits, reverse
  splits, already-adjusted rows, and the exact mixed TQQQ cache shape.** The
  suite also covers the `get_price_data()` cached daily stock path and a
  deterministic TQQQ daily backtest that buys before the 2025 split, holds
  through it without a false equity cliff, and sells the non-doubled adjusted
  quantity. The broader split suite also verifies regular and reverse
  position-ledger splits, idempotence, invalid ratios, non-stock positions,
  split-adjusted provider skips, Yahoo action handling, and daily backtest
  hold-through behavior.

## 4.5.63 - 2026-06-30

Deploy marker: `deploy 4.5.63`

### Added
- **Schwab and Tradier OAuth token files now support explicit external refresh mode.** Set
  `LUMIBOT_OAUTH_REFRESH_MODE=external` when a trusted parent process refreshes
  broker OAuth tokens and atomically replaces the provider token file. The default
  `auto` mode keeps self-hosted LumiBot behavior where LumiBot may call the broker
  OAuth refresh endpoint and write the refreshed provider token file itself.

### Fixed
- **Schwab stock order submissions and replacements now use the seamless
  session.** Stock order specs use Schwab's `SEAMLESS` session while non-stock
  orders continue to use the normal session defaults.

### Tests
- **OAuth refresh-mode tests now pin the managed-runtime contract.** Schwab and
  Tradier tests assert external mode skips forced provider refresh calls and
  reloads externally replaced token files, while invalid mode values fail loudly.
- **Schwab OAuth tests no longer initialize a real local broker during pytest
  collection.** Broker initialization imports are lazy in the test file and the
  Schwab forced-refresh persistence fixture is noninteractive.

## 4.5.62 - 2026-06-25

Deploy marker: `deploy 4.5.62`

### Fixed
- **NumPy 2.5 calendar warning spam is avoided by dependency bounds.** Fresh
  installs could resolve to `numpy==2.5.0`, `pandas==2.3.3`, and
  `pandas-market-calendars==5.4.0`, causing repeated market-calendar
  `DeprecationWarning` output whenever schedules were built. LumiBot now caps
  NumPy below 2.5 until the pandas 2.x calendar path is quiet with NumPy's new
  generic `timedelta64` deprecation.

### Tests
- **Dependency-bound regression coverage pins the NumPy 2.5 cap.** A focused
  test verifies both `setup.py` and `requirements.txt` keep the runtime NumPy
  upper bound that prevents the market-calendar warning flood.

## 4.5.61 - 2026-06-25

Deploy marker: `deploy 4.5.61`

### Fixed
- **Long Coinbase/CCXT minute backtests now split provider downloads under the
  cache limit.** BTC/USDT runs such as the perp scalper customer's March 8 through May 1 replay
  request 79,200 one-minute bars, which is larger than LumiBot's 50,000-bar
  per-download guard. The CCXT cache now splits those windows into safe chunks
  instead of failing before Coinbase can page through the historical data.

### Tests
- **CCXT cache regression coverage now pins the perp-scalper long-window failure
  shape.** Tests assert a March 8 through May 1 BTC/USDT one-minute request is
  downloaded as a 50,000-minute chunk plus a 29,200-minute chunk and merged into
  one cache coverage range.

## 4.5.60 - 2026-06-25

Deploy marker: `deploy 4.5.60`

### Fixed
- **Coinbase/CCXT crypto aggregate history now tolerates complete 5-minute
  bucket lag at the provider edge.** BTC/USDT strategies that request `5m`
  history can proceed when Coinbase minute candles are up to one additional
  completed aggregate bucket behind the simulated timestamp, while incomplete
  buckets are still excluded and larger stale gaps still fail.

### Tests
- **Perp-scalper BTC/USDT regression coverage now pins the 15-minute aggregate edge.**
  Data entity tests assert crypto `5m` history accepts a 15-minute provider-edge
  gap but still rejects gaps beyond that threshold.

## 4.5.59 - Unreleased

### Fixed
- **Coinbase/CCXT crypto backtests now tolerate small current-edge gaps for
  aggregated intraday history.** A strategy requesting `5m` BTC/USDT history no
  longer stops just because Coinbase's latest raw minute is 6-7 minutes behind
  the simulated timestamp, while incomplete aggregate buckets are still dropped
  and genuinely stale data still fails loudly.
- **Short crypto price-snapshot gaps no longer spam strategy errors.** Crypto
  mark-to-market snapshots can use a recent last traded minute at the current
  provider edge, but long gaps remain rejected so old prices cannot masquerade as
  current data.

### Tests
- **Data entity regressions cover the perp-scalper BTC/USDT production edge case.**
  Tests assert sparse Coinbase-style minute data can satisfy `5m` history at the
  current edge, excludes incomplete 5-minute bars, allows short BTC/USDT snapshot
  gaps, and still rejects multi-minute requests past the tolerance.

## 4.5.58 - 2026-06-25

Deploy marker: `deploy 4.5.58`

### Fixed
- **Routed Coinbase/CCXT crypto warmups now expand when later strategy requests
  need deeper history.** A short early BTC/USDT request can no longer mark the
  minute series as fully loaded and block a later `length=1300`, `timestep=5m`
  request from fetching the required warmup data.
- **Legacy Coinbase/CCXT cache metadata is repaired when it overstates real
  candle coverage.** Warm reads that find no scheduled download but materially
  underfilled candle rows rebuild `cache_dt_ranges` from executable candles and
  refetch the missing leading or trailing window once, preventing old production
  DuckDB metadata from hiding missing BTC/USDT rows.

### Docs
- **Crypto validation docs now record the 4.5.57 production follow-up.** The
  runbook explains the fully-loaded routed-cache issue, the legacy metadata
  repair, and the focused/broader test commands used before release.

### Tests
- **Routed Coinbase/CCXT regressions now cover deeper warmup expansion.** A test
  verifies a later `1300 x 5m` BTC/USDT request refetches from an earlier start
  after a shorter request already warmed the series.
- **CCXT cache regressions now cover legacy overstated range metadata.** A test
  seeds a DuckDB file whose `cache_dt_ranges` claims a full two-day window while
  candles contain only day one, then verifies LumiBot rebuilds metadata and
  fetches day two.

## 4.5.57 - 2026-06-25

Deploy marker: `4ca4a2d8`

### Fixed
- **Routed Coinbase/CCXT crypto history now preloads the full backtest window.**
  BTC/USDT, BTC/USD, and other exact crypto quote pairs are loaded once for the
  requested minute, hour, or day backtest window instead of refetching a moving
  slice at each simulated timestamp. This avoids the repeated current-edge
  `data unavailable` loop seen in production perp-scalper BTC/USDT validation while
  keeping strategy access time-bounded through `Data.get_bars(dt)`.
- **Full-window routed data loads now stop redundant retries.** Shared routed
  dataframe adapters honor full-window and empty-window markers before fetching
  again, so known-loaded or known-empty Coinbase windows do not hammer the
  provider every strategy step.

### Tests
- **Routed Coinbase/CCXT regressions cover exact-pair full-window loading.**
  Tests assert BTC/USDT routes to Coinbase as `BTC/USDT` with no USD fallback,
  preloads minute/hour/day windows through the full backtest end, and does not
  refetch the same full or empty window on the next simulated step.

## 4.5.56 - 2026-06-25

Deploy marker: `deploy 4.5.56`

### Fixed
- **Strict intraday history checks now understand aggregated minute buckets.**
  A routed Coinbase/CCXT request for `5m` BTC/USDT history can use the last
  real minute row inside the requested 5-minute bucket instead of treating the
  normal bucket boundary as stale data, while requests beyond the bucket still
  fail loudly instead of reusing old prices.
- **Resampled intraday bars no longer return incomplete current buckets.** When
  minute/hour data is aggregated into larger intraday bars, LumiBot now drops
  the partially formed current aggregate bucket so strategies do not trade on
  incomplete OHLC values.

### Tests
- **Data entity regressions cover the perp-scalper BTC/USDT 5-minute boundary.** Tests
  assert strict Coinbase-style minute data can satisfy a `5m` history request at
  the bucket boundary, does not include the partial current 5-minute candle, and
  still rejects requests beyond the allowed bucket tolerance.

## 4.5.55 - 2026-06-25

Deploy marker: `deploy 4.5.55`

### Fixed
- **Routed Coinbase/CCXT refreshes no longer keep stale legacy data aliases.**
  When a crypto dataset is refreshed during a routed backtest, LumiBot now
  updates the legacy `(asset, quote)` lookup alias and clears the PandasData
  lookup cache so later strategy history requests use the refreshed bars instead
  of a pre-refresh `Data` object that ended days earlier.

### Tests
- **Routed CCXT regression now covers stale in-memory BTC/USDT aliases.** The
  regression seeds a June 16 BTC/USDT dataset, refreshes June 23 data through
  the routed Coinbase path, and asserts `get_historical_prices()` returns the
  refreshed June 23 bar instead of the stale June 16 bar.

## 4.5.54 - 2026-06-24

Deploy marker: `deploy 4.5.54`

### Fixed
- **Coinbase/CCXT cache ranges now track actual returned candle coverage.**
  Partial provider responses no longer mark the full requested window as cached,
  so a BTC/USDT request that only receives bars through June 16 cannot hide a
  missing June 17 tail from later backtest reads.
- **Empty Coinbase/CCXT responses no longer create fake cache coverage.** Empty
  provider responses leave no executable rows and no coverage metadata, forcing
  future attempts to ask the provider again instead of trusting a phantom range.

### Docs
- **Crypto validation docs now record the post-deploy partial-coverage failure.**
  The runbook explains why cache metadata must be derived from real candles and
  cites the perp-scalper production validation backtest that exposed the issue.

### Tests
- **CCXT cache regressions now cover partial underfills.** Tests assert a
  partial June 16 response for a June 16-17 request does not certify June 17,
  and that a later June 17 read refetches and stores the missing tail.

## 4.5.53 - 2026-06-24

Deploy marker: `deploy 4.5.53`

### Fixed
- **Coinbase/CCXT same-day downloads no longer request future candles.** Crypto
  OHLCV cache downloads clamp current-UTC-day requests to the current time and
  return an empty frame for fully future windows, preventing Coinbase from
  rejecting active backtests with `start must not be in the future`.

### Tests
- **CCXT cache regressions now cover current-day and future-only windows.** Unit
  tests assert current-day downloads are clamped before calling the provider and
  fully future requests do not hit Coinbase.

## 4.5.52 - 2026-06-23

Deploy marker: `deploy 4.5.52`

### Fixed
- **Crypto buy-hold validation now uses full notional exposure.** The controlled
  `buy_hold` validation case explicitly passes `allocation=1.0` so its strategy
  line can be compared directly to the same-asset benchmark instead of looking
  like a half-sized BTC position.
- **Coinbase/CCXT crypto cache pagination now skips sparse empty pages.** Public
  Coinbase OHLCV downloads no longer treat the first empty page as end-of-history
  when later real candles exist inside the requested range, preventing cache
  metadata from claiming full BTC/USDT coverage while the actual candle table
  stops early.
- **Crypto validation now checks actual cache coverage, not just range metadata.**
  The validation runner fails incomplete candle coverage even if
  `cache_dt_ranges` says the requested window is covered.
- **IBKR intraday fills now require the current execution bar.** Direct IBKR and routed-IBKR quote, fast bid/ask, and OHLC fill paths reject minute/hour source rows that do not match the current simulated execution bucket, preventing sparse BTC cache objects from reusing older real rows as current fills.
- **Sparse market-order fills now respect order lifecycle timing.** Stale market
  fill candidates are canceled or left open according to time-in-force semantics
  instead of filling at the current simulation timestamp with a far-away source
  bar.
- **BotSpot snapshot runs can force Schwab and Tradier OAuth token refresh.** Schwab rewrites the existing token file on startup when requested, Tradier OAuth writes the existing BotSpot rotation handoff artifact, and Tradier API-token mode remains unchanged.
- **Tradier OAuth refresh now has a public durable token-file path.** `TRADIER_TOKEN_PATH` loads provider token JSON, writes refreshed token material back atomically, and fails loudly when refreshed token material cannot be persisted. Schwab refreshed-token writes now also fail loudly instead of hiding a failed token-file write.

### Docs
- **Crypto validation docs now call out buy-hold allocation semantics.** The
  note records the corrected BTC/USDT minute artifact where full-allocation
  buy-hold matches the BTC/USDT benchmark to rounding tolerance.
- **Crypto Coinbase validation now records long-run matrix evidence.** The
  validation note lists BTC/USDT minute/hour/day, ETH/USDT, SOL/USDT, and older
  BTC/USD artifact roots with fill-price, fill-time, cache-coverage, and warm
  cache results.
- **Perp-scalper BTC investigation now records the local execution-path guard.** The note separates the Crypto Plus data-availability issue from the LumiBot no-stale-fill invariant and lists local targeted test evidence.
- **Tradier docs now describe OAuth token-file durability.** The broker docs and environment-variable reference explain `TRADIER_TOKEN_PATH` separately from manual `TRADIER_ACCESS_TOKEN` usage.
- **TQQQ provider-diff investigations now document execution sensitivity.** The
  notes record the IBKR-first strategy direction, v22/v23 experiments, and
  regular-session helper evidence without changing released strategy behavior.

### Tests
- **Crypto validation runner tests now lock full-allocation buy-hold behavior.**
  The case-plan regression test ensures future buy-hold validation runs remain
  directly comparable with the same-asset benchmark.
- **Crypto CCXT regression tests now cover sparse empty-page pagination and order
  matrices.** Tests cover transient Coinbase market-load retries, sparse-page
  continuation, cache-coverage failure, and market/limit/stop/stop-limit,
  trailing, bracket, OCO, and OTO crypto execution prices.
- **Sparse IBKR crypto regressions now cover stale quote and fast-fill rejection.** Tests assert source-bar quote provenance, stale routed-IBKR quote-fill rejection, exact minute-bucket matching, and a corrected IBKR crypto OCO/OTO fixture that no longer relies on stale prior-minute data.
- **Broker OAuth refresh tests now cover durable write failures.** Tradier tests assert forced refresh updates `TRADIER_TOKEN_PATH` and fails if the file cannot be written; Schwab tests assert forced refresh fails if the refreshed token file cannot be written while preserving the old valid file.

## 4.5.50 - Unreleased

## 4.5.49 - Unreleased

### Fixed
- **Strict intraday data reads now reject stale bars inside sparse cache frames.** When strict end checking is enabled, minute/hour data must resolve to a recent bar near the simulated timestamp instead of walking back days or weeks to the previous real BTC row inside a broader cache object.
- **Malformed rebuilt IBKR history windows are terminal no-data windows.** If the Data Downloader exhausts the rebuild path and still returns a malformed IBKR history payload, LumiBot records the requested range as missing instead of repeatedly refetching the same invalid minute window.

### Docs
- **Perp-scalper BTC stale-fill investigation now documents the S3 cache and Data Downloader root cause.** The note records the bad production BTC cache object, the queued downloader proof that stale crypto tails were marked complete/cacheable, and the required cache quarantine path.

### Tests
- **Data entity tests now reproduce stale BTC bars inside sparse intraday frames.** Regression coverage asserts strict minute reads reject March BTC data when an April simulation timestamp is requested, while allowing recent bars inside the configured tolerance.

## 4.5.48 - 2026-06-12

Deploy marker: `pending`

### Fixed
- **Tradier OAuth token rotations now persist back to the broker config.** When a live Tradier request refreshes an expired access token, the broker updates the in-memory auth config so the next request uses the rotated token instead of repeatedly retrying with the stale token.
- **IBKR crypto quote fills now reject underfilled cache windows.** The fast quote-fill path validates that the simulated timestamp is inside the cached data object's actual coverage before reading bid/ask, preventing market orders from filling against out-of-window BTC quote rows when the downloader only returned later history.
- **Routed IBKR crypto prices and quotes now reject stale or future intraday frames.** BotSpot Auto crypto routing marks intraday IBKR data as strict, validates full-window coverage before marking crypto/futures series loaded, and prevents `get_last_price()` or `get_quote()` from treating out-of-window cached BTC rows as the current simulation price.

### Docs
- **Fast-scanner Schwab cancel evidence now records deployment and market-hours retest findings.** The investigation note separates the fixed broker cancel path from the remaining strategy-level customer risks around fills before cancel, rejected stock hedges, retry behavior, and Schwab option smart-limit support.

### Tests
- **Tradier OAuth refresh coverage now asserts rotated tokens are reused.** The regression tests verify refresh state is persisted after retry-layer 401 responses.
- **IBKR crypto backtesting coverage now reproduces an underfilled BTC cache window.** The regression test starts a backtest before the first available BTC minute row and asserts the fast quote-fill helper returns no bid/ask instead of fabricating a fill.
- **Routed IBKR coverage now tests stale-after-end and future-before-start frames.** Direct and routed regressions verify that `get_last_price()` and `get_quote()` return missing data instead of stale/future BTC values when an intraday cache frame does not cover the simulated timestamp.

## 4.5.47 - 2026-06-05

Deploy marker: `e51a0478`

### Fixed
- **Explicit broker cancel/modify calls no longer get suppressed by local order state.** Schwab and Tradier now send `cancel_order()` and `_modify_order()` requests to the broker even when Lumibot's local order status is already `CANCELLING`, filled, canceled, expired, or errored, preventing a strategy-side cancel-pending state from blocking the actual broker API call.
- **Rejected broker-status checks now have a compatibility alias.** `Order.OrderStatus.REJECTED` maps to Lumibot's existing `ERROR` status so generated strategies that check rejected outcomes do not crash while new strategy guidance moves toward `ERROR`.

### Tests
- **Schwab and Tradier regression tests now cover local terminal/cancel-pending states.** The targeted tests include the exact lifecycle where strategy code marks an order `CANCELLING` before broker cancel and assert the broker API is still called.

## 4.5.46 - Unreleased

### Added
- **Schwab cancels now emit order-level diagnostic telemetry.** `Schwab.cancel_order()` logs request metadata, Schwab response status and elapsed time, and a best-effort direct order read after cancel acceptance so support can distinguish missing cancel requests, broker rejection, delayed broker state, and strategy-loop lockups.

### Tests
- **Rob-owned Schwab live cancel diagnostics now cover fast-scanner-style fast option cancels.** Local smoke helpers can load the existing gitignored Schwab token and app metadata, submit a nonmarketable option order, cancel by exact order id, confirm broker state, and optionally compare broad order-list timing outside the hot path.

## 4.5.45 - Unreleased

### Added
- **AI agent model calls now have provider-level request timeouts.** Native Gemini requests pass a Google GenAI HTTP timeout and LiteLLM-backed providers pass a LiteLLM completion timeout, preventing one stalled model request from freezing a strategy for the full agent-run budget.
- **AI agent timeout settings are configurable from strategy code.** `self.agents.create(...)` and `agent.run(...)` now accept `model_request_timeout_seconds` and `run_timeout_seconds`, with documented defaults of 600 seconds per model request and 1800 seconds for the whole agent run.

### Fixed
- **Agent runtime traces now log the effective timeout settings and first ADK event latency.** This makes it clear whether a run is stuck waiting on the model provider or actively making progress through ADK/tool events.

## 4.5.44 - Unreleased

### Added
- **Exact BotManager scheduled runs now wait locally for `targetRunAt`.** Scheduled one-shot live runs can initialize early, wait immediately before `on_trading_iteration()`, write timing telemetry, skip late iterations that exceed the drift budget, and drain post-iteration broker events before exit.

### Fixed
- **Schwab advanced-order cancels now terminalize local child legs.** When Schwab accepts canceling an OTO, OCO, or bracket parent order, LumiBot marks the local parent and child orders canceled so strategy active-order guards do not keep seeing canceled advanced orders as active.
- **Scheduled timing setup now works with lightweight strategy stubs.** `StrategyExecutor` falls back to the module logger when a minimal strategy object has no `logger`, restoring existing unit/backtest test compatibility.

### Tests
- **Rob-owned Schwab live smoke now mirrors fast-scanner-style option cancel and broker-native hedge structures.** The smoke submits a TSLL option limit order, waits four seconds, cancels and verifies the canceled broker state, then submits/read/cancels OTO and bracket option structures against Schwab.

## 4.5.43 - 2026-06-01

Canceled release candidate. Do not deploy.

## 4.5.42 - 2026-06-01

Deploy marker: `deploy 4.5.42`

### Fixed
- **Tradier OAuth deployments now refresh after retry-layer 401 failures.** The Tradier broker catches retry-library errors such as `too many 401 error responses`, forces one OAuth refresh, and retries the broker read instead of failing before the refresh hook can run.

## 4.5.41 - 2026-05-30

Deploy marker: `deploy 4.5.41`

### Added
- **Schwab OTO trigger orders now support explicit parent/child orders.** `Order(order_class=Order.OrderClass.OTO, child_orders=[...])` can now represent a single cross-asset child order, such as an option entry that triggers a stock hedge order, without requiring synthetic secondary limit/stop fields.
- **Schwab OTO, OCO, and bracket submissions now build Schwab advanced-order specs.** The Schwab broker uses `schwab-py` trigger and one-cancels-other builders for single stock/ETF/options parent and child orders. Multi-leg option spreads remain intentionally unsupported until separately implemented and live-tested.
- **AI trading team examples now cover six distinct agent workflows.** Public docs and example files include bull/bear leveraged ETFs, bull/bear large-cap stocks, Ray Dalio-style idea meritocracy, Warren Buffett-style value, Bill Ackman-style concentrated investing, and Citadel-style sector pods with matching workflow diagrams.

### Fixed
- **Schwab trigger-order reads now preserve parent and child order structure.** Broker responses with `orderStrategyType=TRIGGER` parse back into an OTO parent with child orders instead of flattening the response to the first active child.
- **Schwab stop and stop-limit order builders now use the installed `schwab-py` builder API.** This fixes advanced orders with stop exits on current `schwab-py` versions where direct `order_spec` mutation is not available.
- **AI agent order submission now requires fresh account, position, and price context.** Trading agents must check cash, portfolio value, positions, and the ordered asset's last price before `orders_submit_order`; missing context returns a structured error instead of submitting an impossible order or silently resizing it.
- **Long AI agent runs no longer inherit ADK's 500-call default cap.** LumiBot now owns timeout/retry behavior for agent runs instead of letting Google ADK stop complex multi-tool runs with `LlmCallsLimitExceededError`.

### Tests
- **Advanced-order unit coverage now validates OTO, OCO, and bracket spec generation plus Schwab trigger-response parsing.** Live Schwab API smoke tests were also added to submit, read, and cancel nonmarketable OTO, OCO, and bracket orders when credentials are available and the market is closed.
- **Agent order-readiness tests cover missing account context, missing last price, valid submissions, and comma-separated symbol rejection.**

## 4.5.40 - 2026-05-29

Deploy marker: `deploy 4.5.40`

### Fixed
- **Schwab market-order reconciliation no longer leaves missing live hedge orders active forever.** Active local market orders missing from Schwab's broad order list now go through direct broker lookup like other active orders; if the broker still returns no order after the existing new-order grace window, Lumibot marks the local order `UNKNOWN` and non-active instead of letting it block future active-order checks.
- **Schwab simple stock and option order replacement now builds broker specs correctly.** `modify_order()` now reuses the same Schwab stock/option order builders used for new submissions instead of calling missing replacement helper methods, and it safely tracks previous order IDs when Schwab returns a replacement ID.
- **Known Schwab account-history rows are quieter.** Schwab `MUTUAL_FUND` position rows and `EXERCISE` order-history rows are preserved without noisy unknown-warning spam, while truly new/unknown asset and order types still warn and preserve raw broker data.

### Tests
- **Schwab live option replace smoke coverage now exercises the fast-scanner failure path.** The live API test submits a TSLL option limit order, reads it directly and from the active order list, replaces it through Schwab's order-replace endpoint, reads the replacement, cancels it, and confirms the canceled state.
- **Market-order broad-list miss regression coverage was added.** Unit tests cover active market orders missing from non-empty and empty broker order lists, including direct filled reconciliation and unresolved missing-order terminalization to non-active `UNKNOWN`.

## 4.5.39 - 2026-05-29

Canceled release candidate. Do not deploy.

## 4.5.38 - 2026-05-29

Deploy marker: 4.5.38 release commit (`Bump LumiBot to 4.5.38`)

## 4.5.37 - Unreleased

## 4.5.36 - Unreleased

## 4.5.35 - 2026-05-28

Deploy marker: 4.5.35 release commit (`deploy 4.5.35`)

### Fixed
- **Schwab order refresh now skips unsupported mutual-fund and bond order-history legs.** Schwab accounts with sweep-fund activity such as `MUTUAL_FUND` order legs no longer poison order parsing for supported stock, option, future, forex, and index orders.
- **Live order accessors now support active-order filtering with broker refresh.** Strategies can call `get_orders(statuses=Order.ACTIVE_STATUSES)` or `get_order(order_id)` to refresh live broker order state before making cancel/hedge decisions.
- **Broad broker order-list misses no longer create fake local cancels.** If an active local order is missing from a broad broker list, Lumibot now performs a direct broker lookup by order id before updating local state; if that lookup fails, the order remains active with a warning instead of being marked canceled locally.

### Docs
- **Live order and position refresh guidance documents active-order filters and broker reconciliation safety.** The new docs explain when generated/refined strategies should use `Order.ACTIVE_STATUSES` and how Lumibot handles incomplete broker order-list responses.

## 4.5.34 - 2026-05-26

Deploy marker: 4.5.34 release commit (`deploy 4.5.34`)

### Changed
- **AI Investment Committee agents now use explicit role-specific tool surfaces.** Strategies can opt out of automatically adding every built-in tool by passing `include_builtin_tools=False`, letting examples keep research, debate, and trading responsibilities separate.
- **The AI Investment Committee example now keeps Bull and Bear agents argumentative by default.** The Evidence Researcher gathers the bounded evidence pack, Bull and Bear reason over that handoff without reopening the tool loop, and the Portfolio Manager keeps only portfolio/order/price/memory/notification tools.

### Fixed
- **Schwab live order cancellation now calls the broker API.** `Schwab.cancel_order()` now sends the order ID and account hash to `schwab-py` instead of logging an unimplemented-method error, validates missing IDs/setup failures, and dispatches a cancel event after Schwab accepts the cancel.
- **Cached agent tools preserve their callable signatures.** Provider function declarations for cached read-only tools now retain required arguments, preventing missing-argument failures such as `get_fred_snapshot` without `series_ids` or `get_company_facts` without `symbol`.
- **AI order tool results are JSON-safe after broker side effects.** UUID-like order identifiers are serialized before reaching the provider runtime, preventing duplicate-order retry paths caused by post-submit JSON serialization errors.
- **Agent memory search includes append-only event history.** `search_memory` now finds prior thesis, decision, and lesson text even after the current memory projection changes status or text, keeping live observability searchable after updates and closes.
- **SEC normalized statements avoid mixing stale facts across filings.** Fundamental statement helpers now keep fields anchored to a coherent filing/period when possible, preventing old revenue or cash-flow facts from leaking into fresh analysis.
- **Backtest look-ahead warnings no longer flag future SEC proxy meeting dates as future data.** `get_filings` still gates filings by acceptance/filing availability, but a public filing's future `report_date` does not create a false warning.

### Operations
- **AI committee observability validation now has real Gemini artifact proof.** A one-day `gemini-3.5-flash` paid backtest completed end-to-end with four agent traces, role-level tool-call counts, raw trace artifacts, and `stats_agent_detail.parquet` for post-run inspection.
- **TQQQ SMA200 ThetaData acceptance baseline was refreshed for the canonical CI cache result.** The 4.5.34 GitHub Actions S3-backed acceptance run produced `858500` centipercent total return, replacing the stale older baseline while preserving the queue-free ThetaData contract.
- **MELI Deep Drawdown acceptance runtime cap now allows normal CI runner variance.** The metric contract is unchanged, but the runtime ceiling was raised from 600s to 660s after GitHub Actions missed the old cap by 3.6s.

## 4.5.32 - 2026-05-23

Deploy marker: 4.5.32 release commit (`deploy 4.5.32`)

### Changed
- **Lumibot README and docs now frame the agent examples as AI trading teams.** The public docs refresh the BotSpot CTAs, favicon/logo assets, and agent-flow visuals while keeping the existing examples and links intact.

### Fixed
- **Schwab position sync now skips unsupported mutual-fund and bond positions instead of crashing.** Accounts that contain asset classes LumiBot does not model can still sync supported stocks, ETFs, options, futures, and cash-like positions.
- **SEC normalized statements now pick the freshest fact across equivalent tags.** Revenue and similar mapped fields no longer get stuck on an older taxonomy tag when a newer filing reports the same field under another supported SEC company-facts tag.

## 4.5.31 - 2026-05-23

Deploy marker: 4.5.31 release commit (`deploy 4.5.31`)

### Changed
- **AI Investment Committee example now supports explicit cash parking.** The example keeps growth equities and defensive cash-parking ETFs separate, defaults cash-parking symbols to `SGOV`, `BIL`, and `SHV`, and asks the Portfolio Manager to consider short-duration Treasury/cash ETFs when no growth-equity candidate clears the risk/reward bar.

### Fixed
- **Live broker position sync now refreshes broker mark fields on existing positions.** When a broker refresh updates an already-tracked asset, Lumibot now copies current price, market value, P&L, side, and related broker fields instead of only updating quantity, preventing impossible BotSpot position snapshots such as hundreds of shares with a stale two-share market value.
- **Live FRED macro requests no longer use tomorrow's real-time date after UTC midnight.** Default FRED/ALFRED requests clamp the live as-of date to FRED's current Central-time date, preventing after-hours agents from receiving 400 errors while preserving explicit historical `as_of` backtest requests.

### Operations
- **AI committee benchmark notes now record the context-budget follow-up plan.** The investigation doc captures the recommended runtime input-budget layer, affected provider context limits, and the rerun sequence after context-failure review.

## 4.5.30 - Unreleased

### Changed
- **AI agent runs now default to a 30-minute timeout.** `LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS` still overrides the full ADK/model/tool-call timeout, and non-positive values still disable it, but the unset default is now 1800 seconds so slower multi-tool agents are not treated as failed after only five minutes.
- **Trading-enabled AI agent runs no longer retry the whole run by default when mutating order tools are available.** This prevents duplicate broker-side effects when a provider/runtime error happens after `orders_submit_order`, `orders_cancel_order`, or `orders_modify_order` has already executed. Read-only research agents keep the larger retry budget, and `LUMIBOT_AGENT_MAX_RUN_ATTEMPTS` can still explicitly override the default.

### Fixed
- **AI agent tool outputs now coerce UUIDs and other non-JSON scalars before they reach Google ADK/provider serialization.** Submitted order identifiers and similar broker payload fields are converted to JSON-safe values instead of causing `Object of type UUID is not JSON serializable` failures after an order side effect.

## 4.5.29 - 2026-05-20

Deploy marker: 4.5.29 release commit (`deploy 4.5.29`)

### Fixed
- **AI agent runtime no longer blocks tool calls with hidden runtime budgets.** The runtime-enforced tool-call budget introduced in 4.5.28 has been removed because it could block execution tools such as `orders_submit_order` and invalidate agent trading results.
- **AI agent tool results and committee handoffs are no longer silently token-truncated by the benchmark path.** Large handoffs/tool results now preserve the model-visible evidence instead of replacing it with middle-truncated excerpts.
- **AI benchmark usage accounting now aggregates raw traces across all committee roles.** The provider benchmark runner no longer relies on a last-writer detail artifact that undercounted multi-agent token usage and cost.
- **Multi-agent detail parquet files now include all agent rows for stats-file backtests.** Observability artifacts for committee-style strategies include every role instead of only the most recent writer.

### Changed
- **The AI Investment Committee example uses prompt guidance instead of numeric tool-call caps.** The example still asks agents to be concise and targeted, but it does not impose hidden research/follow-up/portfolio tool budgets.
- **The AI committee provider benchmark plan marks the enforced 4.5.28 results invalid for trading conclusions.** The investigation doc records why hidden tool-call and truncation controls polluted the prior 14-day and three-month results, and documents the safer one-model smoke-test plan for Cerebras, direct DeepSeek Flash, and Together after billing propagation.

## 4.5.28 - 2026-05-20

Deploy marker: 4.5.28 release commit (`deploy 4.5.28`)

### Fixed
- **Broker cash-event polling now requests full available history on first successful cloud poll.** Strategies no longer limit the first cloud cash-event fetch to the last seven days, so restarted BotSpot live bots can replay available broker deposit/withdrawal history into the listener.
- **Alpaca journal classifications now match the broker activity contract used for cash-flow adjustment.** `JNLC` cash journals are classified as external deposits/withdrawals by sign, while `JNLS` stock journals remain internal non-cash-flow activity.
- **Tradier transfer/journal classifications now distinguish external funding from internal bookkeeping.** ACH, wire, and check funding activity is treated as deposits/withdrawals, while fee, subscription, and transfer bookkeeping descriptions stay internal unless they match cash/account movement patterns.

### Operations
- **AI committee benchmark notes now record the enforced-qualifier and three-month launch results.** The benchmark plan documents the latest qualifier outcomes and launch artifacts for the provider-comparison work.

## 4.5.27 - 2026-05-20

Deploy marker: 4.5.27 release commit (`deploy 4.5.27`)

### Fixed
- **AI agent runs now have a hard wall-clock timeout.** `LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS` bounds the full ADK/model/tool call, defaulting to 300 seconds, so a live or backtest strategy skips a stalled agent iteration instead of hanging indefinitely inside a provider or built-in tool call.
- **Large AI agent tool results are now token-budgeted before re-entering model context.** Tool responses that would consume too much context are replaced with an explicit bounded excerpt and a truncation notice, preventing raw SEC/fundamental/news payloads from blowing up committee-style agent turns.

### Changed
- **AI agent tool-result budgeting is configurable.** `LUMIBOT_AGENT_TOOL_RESULT_MAX_TOKENS` overrides the default 4,000-token per-result budget for benchmark or large-context-provider runs.
- **The AI Investment Committee example now includes runtime-enforced tool-call discipline.** Research, follow-up, and portfolio-manager agents receive explicit tool-call budgets, and the runtime returns a budget-exceeded notice after the configured call count so benchmark runs measure targeted research instead of uncontrolled tool spraying.

### Operations
- **AI committee provider benchmark tooling was expanded.** The benchmark runner can set per-agent timeout overrides and emit fixed-budget provider reruns, and `scripts/summarize_ai_committee_provider_benchmarks.py` summarizes per-model `result.json` artifacts into compact JSON/Markdown reports.
- **AI committee benchmark documentation now records provider pricing sources, updated cost estimates, observed context-window failures, and the new tool-result/tool-call controls.**

## 4.5.26 - 2026-05-19

Deploy marker: 4.5.26 release commit (`deploy 4.5.26`)

### Operations
- **PyPI project storage was cleaned up for wheel-only releases.** Historical source distributions that had matching wheels were removed from PyPI so new LumiBot releases can publish again under the project storage quota. The package release remains wheel-only.
- **4.5.26 republishes the safe dotenv and lazy-startup release path after the 4.5.25 PyPI quota blocker.** This keeps the deployment path moving without force-moving the stale `v4.5.25` tag.
- **Google ADK is pinned below 2.0 for release stability.** CI exposed a `google-adk` 2.0 function-declaration schema change that drops the expected `parameters` object for the built-in indicator tool. LumiBot keeps the previously passing 1.x range until the 2.x schema contract is reviewed deliberately.

## 4.5.25 - 2026-05-15

Deploy marker: 4.5.25 release commit (`deploy 4.5.25`)

### Changed
- **Package namespace imports are now lazy-loaded.** Top-level namespaces such as `lumibot`, `lumibot.brokers`, `lumibot.data_sources`, `lumibot.entities`, `lumibot.tools`, and `lumibot.traders` defer heavy broker/data/tool imports until first use while preserving common star imports and legacy `entities.*` aliases.
- **Dotenv loading is now safer for runtime-secret deployments.** LumiBot searches upward for the nearest `.env` instead of recursively scanning nested directories, supports sibling `.env.local` overrides for local development, and supports `LUMIBOT_DISABLE_DOTENV` / `LUMIBOT_DISABLE_DOTENV_LOCAL` for injected-env production jobs.

### Fixed
- **CI Ruff checks now point at the current data downloader queue client path.**
- **IBKR REST stock/index conid lookup now filters secdef results by asset type.** Ambiguous tickers such as `MHO` no longer resolve to a futures contract when the strategy requested a stock, preventing false “Chart data unavailable” failures in AlphaPicks backtests.
- **Symbol parsing now uses a single conservative implementation.** `lumibot.tools.parse_symbol` and `lumibot.tools.helpers.parse_symbol` both normalize whitespace/case, require full OCC option-symbol matches, reject empty input, and parse OCC years as 2000-based.

## 4.5.24 - 2026-05-15

Deploy marker: 4.5.24 release commit (`deploy 4.5.24`)

### Fixed
- **IBKR REST backtests now negative-cache unresolvable stock/index conid lookups.** Symbols that IBKR cannot resolve, such as defunct AlphaPicks holdings, are treated as terminal no-data and persisted in the conid negative cache so long BotSpot backtests skip them deterministically instead of hammering secdef/history endpoints until the task times out.
- **PyPI releases now build wheel-only artifacts.** This avoids source-distribution uploads hitting PyPI project storage limits while preserving the artifact BotManager installs for backtest workers.

## 4.5.22 - Unreleased

### Fixed
- **ThetaData option backtests no longer exhaustively download minute quote/OHLC data during delta strike selection.** `OptionsHelper.find_strike_for_delta()` now uses the existing model-based strike selector for ThetaData-routed option backtests, including intraday-cadence strategies, and leaves real historical price validation to `find_next_valid_option()` / `evaluate_option_market()`. This prevents sparse option chains from spending minutes probing empty strikes before any trade is placed.

## 4.5.21 - Unreleased

## 4.5.20 - 2026-05-15

Deploy marker: 4.5.20 release commit (`deploy 4.5.20`)

### Fixed
- **Crypto futures and perpetual backtests can use spot crypto price history through routed backtesting.** `Asset.AssetType.CRYPTO_FUTURE` requests now route through explicit `crypto_future` provider settings, falling back to `crypto` when omitted, and USDT contracts such as `BTCUSDT`, `ETHUSDT`, and `SOLUSDT` can price from the matching USD spot proxy while preserving the original futures asset for strategy-facing orders and positions.
- **Routed backtesting now preserves day-level stock/index data in mixed option workflows.** Stock/index lookups that support option strategies avoid stale minute-frame fallbacks when daily bars are requested.

### Changed
- **Release docs now require prompt review for platform capability changes.** Deployment review includes a token-efficient BotSpot agent prompt/shared-example check alongside the existing documentation and visual asset gates.

## 4.5.19 - 2026-05-14

Deploy marker: 4.5.19 release commit (`deploy 4.5.19`)

### Fixed
- **Alpaca backtests now support multi-timeframe history requests such as `15min`.** `AlpacaBacktesting.get_historical_prices()` now requests native Alpaca minute/hour multiples where supported and only falls back to local aggregation for unsupported aliases such as multi-day bars, so strategy calls like `get_historical_prices(asset, 100, "15min")` match the public strategy API contract instead of failing validation.

### Changed
- **LumiBot release docs now include a Codex-safe remote-first release path for shared checkouts.** AI agents can avoid switching the canonical local checkout when unrelated dirty files are present while preserving the same version-branch, PR, tag, PyPI, and BotManager deployment invariants.

## 4.5.18 - 2026-05-14

Deploy marker: 4.5.18 release commit (`deploy 4.5.18`)

### Fixed
- **IBKR-routed stock/index lookups in option backtests now stay on native daily bars.** Implicit stock/index `get_last_price()` and `get_quote()` calls no longer fall through to IBKR minute history after an option backtest has observed intraday cadence.
- **ThetaData option OHLC downloader waits are now bounded separately.** One stuck sparse option contract/day no longer inherits the broad OHLC history timeout used for larger history downloads.

## 4.5.17 - 2026-05-14

Deploy marker: 4.5.17 release commit (`deploy 4.5.17`)

### Fixed
- **ThetaData quote-history requests now use a bounded quote-specific timeout.** Point-in-time option quote lookups no longer inherit the larger OHLC history timeout, so one stuck quote request fails visibly instead of making BotSpot option backtests appear frozen early in the run.

## 4.5.16 - 2026-05-14

Deploy marker: 4.5.16 release commit (`deploy 4.5.16`)

### Fixed
- **Routed daily stock/index backtests no longer satisfy day lookups from stale minute frames.** `RoutedBacktestingPandas` now pins stock/index day requests to native daily bars, and `ThetaDataBacktestingPandas.get_last_price()` / `get_quote()` preserve daily cadence instead of falling back through base `PandasData` lookups that can resolve May-only minute caches during April AlphaPicks option backtests.

## 4.5.15 - 2026-05-13

Deploy marker: 4.5.15 release commit (`deploy 4.5.15`)

### Fixed
- **IBKR REST daily stock/index price lookups now treat raw ticker strings as stock assets.** Strategies that call `get_last_price("MU")` or `get_quote("MU")` now use the same daily stock/index refresh path as `Asset("MU", "stock")`, preventing AlphaPicks option backtests from falling back to end-anchored IBKR `1min` data when the strategy passes string symbols.

## 4.5.14 - 2026-05-13

Deploy marker: 4.5.14 release commit (`deploy 4.5.14`)

### Fixed
- **IBKR REST daily stock/index backtests no longer fall back to minute data after a stale daily slice.** When daily stock/index data is already loaded but missing the current simulation timestamp, `get_last_price()` and `get_quote()` now refresh a bounded daily slice around the simulation date and return empty/None if that still fails. This prevents daily AlphaPicks option backtests from making unnecessary IBKR `1min` requests anchored near the backtest end date and then trying to use May-only data for April entries.

## 4.5.13 - 2026-05-13

Deploy marker: 4.5.13 release commit (`deploy 4.5.13`)

### Fixed
- **IBKR REST backtesting point-in-time option price lookups now fetch bounded minute slices around the simulation time.** `get_last_price()` and `get_quote()` no longer prefetch the full backtest window for point lookups, which avoids IBKR returning only a later tail segment and then mispricing earlier AlphaPicks option entries.

## 4.5.12 - 2026-05-13

Deploy marker: 4.5.12 release commit (`deploy 4.5.12`)

### Fixed
- **IBKR REST backtesting no longer treats underfilled minute history as full-window coverage.** If a full backtest-window prefetch returns only a later tail slice, `get_last_price()` / `get_quote()` now leave the series unmarked as fully loaded, fetch a bounded slice around the current simulation datetime, and retry. This fixes BotSpot option backtests where an Apr-09 Alpha Picks lookup was incorrectly attempted against a May-only minute cache and logged “outside data range.” Disjoint recovery slices are normalized before merging so timezone object differences cannot leave the stale slice in place.
- **ThetaData option quote caches now recover from stale provider-expiry placeholders.** Placeholder-only option quote caches now record the Theta provider expiration used for Friday/Saturday expiry mapping, and LumiBot refetches once when a legacy placeholder was written before the correct provider mapping was learned. This prevents a no-data placeholder from blocking later valid option quotes for symbols whose Theta history endpoint expects the exact Friday expiry.

## 4.5.11 - 2026-05-12

Deploy marker: 4.5.11 release commit (`deploy 4.5.11`)

### Added
- **Scheduled live execution can run one iteration and exit for BotManager scheduled runs.** When BotManager sets `LUMIBOT_SCHEDULED_EXECUTION`, LumiBot restores persisted `self.vars`, runs one live iteration, persists the updated state file, and exits cleanly.
- **AI agent strategies now support richer multi-agent workflows.** Added per-agent model selection, `allow_trading=False` tool restrictions for research-only agents, and an AI investment committee example that runs researcher, bull-case, bear-case, and portfolio-manager agents inside the normal `on_trading_iteration()` flow.
- **Built-in SEC fundamentals and filing tools for agents and strategies.** Added direct SEC EDGAR access with local caching, rate limiting, SEC user-agent support, company facts, normalized income statement / balance sheet / cash-flow helpers, filing lists, filing document retrieval, and keyword search over cached filings. Backtests gate filings by filed / accepted timestamps so agents do not see future disclosures.
- **Built-in FRED macro tools.** Added official FRED/ALFRED API helpers for series lookup, latest values, historical observations, and point-in-time snapshots using `realtime_start` / `realtime_end`. FRED data fetches require `FRED_API_KEY` and cache under the Lumibot cache directory.
- **Built-in technical-indicator tools for agents.** Agents can list indicators and request current-bar indicator values through the existing fast indicator subsystem, keeping backtests aligned with the simulated datetime.
- **Local AI-agent memory and notifications.** Added JSONL-backed memory tools for decisions, lessons, and thesis lifecycle tracking, plus a Telegram notification provider and `notify_user` tool with backtest notifications disabled unless explicitly enabled.
- **AI-agent smoke and verification tooling.** Added deterministic and real-model AI committee runners, built-in-tool integration coverage, SEC/FRED tests, notification/memory tests, and agent-tool permission tests.
- **New AI-agent documentation and branded visuals.** Added RST and Markdown docs for agent flows, built-in tools, SEC fundamentals, FRED macro data, memory, notifications, observability, and the investment committee example, plus Nano Banana / Spot-branded README and documentation diagrams.
- **Individual CCXT broker documentation pages.** Added separate docs pages for the CCXT brokers Lumibot supports directly, including Binance, BitMEX, Bybit, Coinbase, Kraken, KuCoin, OKX, and WEEX.

### Changed
- **README and public docs now position Lumibot as deterministic Python strategies plus AI-agent strategies on the same backtest / paper / live execution path.** The AI investment committee is presented as one example workflow, not the only possible agent structure.
- **Agent built-in tools are included by default when available.** Account, positions, open orders, history, docs search, indicators, SEC, FRED, memory, notifications, and order tools are available by default; `allow_trading=False` removes only mutating order tools.
- **Alpaca news tool availability now depends on credentials.** The built-in Alpaca news tool is hidden when no Alpaca credentials are configured and uses the standard Alpaca credential environment variables when present.
- **FRED no longer uses public CSV fallbacks.** Revised/no-key CSV access was removed from examples, docs, tests, and implementation; official FRED/ALFRED API access is the only supported macro-data fetch path.
- **AI-agent docs and deployment guidance now require high-quality generated visuals.** Lumibot/BotSpot/Lumiwealth final documentation visuals must use the approved GPT Image 2.5 Sunburst generator and the canonical Spot brand reference when a mascot is helpful.

### Fixed
- **BotSpot cloud account snapshots are marked verified before use.** This prevents unverified broker/account reads from being treated as trusted performance data.
- **AI committee example trades are constrained to reviewed symbols and risk limits.** The example no longer places trades outside the researcher/portfolio-manager scope.
- **Filing, macro, indicator, and news examples now document point-in-time behavior more explicitly.** Docs and prompts emphasize using the current strategy datetime during backtests.

## 4.5.10 - 2026-04-30

Deploy marker: 9e73736f (`deploy 4.5.10`)

### Fixed
- **Bitunix futures order cancellation now sends the exchange-required symbol with the order id.** `Bitunix.cancel_order()` now passes both `order_id` and `symbol` into the Bitunix REST client, and `BitUnixClient.cancel_order()` accepts either the broker's keyword shape or a Lumibot order object. This fixes cancellation failures caused by the client method expecting an order object while the broker passed only an identifier.

## 4.5.9 - 2026-04-30

Deploy marker: b0da6a50 (`deploy 4.5.9`)

### Fixed
- **IBKR continuous futures now tolerate IBKR-listed holiday expiration dates for the same contract month.** MNQ June 2026 (`MNQM26`) was computed from the synthetic equity-index anchor as `2026-06-19`, but IBKR lists the contract with `expirationDate/ltd=20260618`; the exact-date miss was then persisted in the negative conid cache and BotSpot backtests saw no MNQ bars. LumiBot now keeps the strict no-front-month-fallback invariant, but when IBKR returns exactly one contract in the requested `YYYYMM`, it resolves that conid, records both the listed date and computed-date alias, clears stale target negative-cache entries, and uses the IBKR-listed date for cont-future history fetches.

## 4.5.8 - 2026-04-29

Deploy marker: eefe772f (`deploy 4.5.8`)

### Fixed
- **Broker cash-event polling is hardened for real Alpaca and Tradier activity-history responses.** Alpaca cash-event polling now requests non-fill account-activity categories separately (`TRANS`, `DIV`, `MISC`) instead of paging through trade fills or letting dividend pages hide funding rows, safely handles wrapped/model/invalid activity rows, and was verified against real Alpaca live API-key/OAuth accounts with actual `CSD` deposits and `CSW` withdrawals. Tradier cash-event polling now parses the raw history response inside LumiBot so the published `lumiwealth_tradier` package's `"history": "null"` bug cannot emit live warnings like `string indices must be integers, not 'str'`; direct-request pagination, wrapper fallback, null-history payloads, the exact TypeError path, and real Tradier live transfer/wire/dividend history were verified.
- **Cash-event warnings now identify the broker and sanitized fetch context.** Strategy warnings now include the broker name/class, and Alpaca/Tradier broker adapters log sanitized activity type, page/limit, pagination, and raw-type counts so future production warnings can be diagnosed without exposing API keys.

## 4.5.7 - 2026-04-29

Deploy marker: c850cd66 (`deploy 4.5.7`)

### Fixed
- **AI agents no longer send unsupported `temperature=0` to LiteLLM-routed providers.** The ADK runtime had hardcoded `temperature=0.0` for every model. OpenAI GPT-5/reasoning-class models reject custom temperature values and only allow the provider default, causing backtests to fail before the first agent call. LumiBot now keeps explicit `temperature=0.0` only on the Gemini-native ADK path and omits temperature for OpenAI/xAI/Anthropic/etc. LiteLLM providers. Verified with a real `openai/gpt-5.4` agent call.
- **Tradier live cash-event polling no longer passes unsupported `page=` to `Account.get_history()`.** The installed `lumiwealth-tradier` client supports `start_date`, `end_date`, `limit`, `activity_type`, and `symbol`, but not `page`. LumiBot now detects whether the client supports pagination and falls back to a single bounded per-activity request when it does not, preventing live warnings like `Account.get_history() got an unexpected keyword argument 'page'` and allowing broker cash events to load.

## 4.5.6 - 2026-04-29

Deploy marker: 61b75f24 (`deploy 4.5.6`)

### Added
- **Canonical AI agent detail artifact is now Parquet-only and token-first.** AI agent backtests now write one canonical `*_agent_detail.parquet` artifact beside the normal backtest outputs. The file contains one `call_summary` row per AI call plus event rows for `thinking`, `text`, `tool_call`, `tool_result`, and `usage`, with exact prompt/context fields, model output text, tool args/results, event payload JSON, input/output/total tokens, thinking tokens, cached/uncached input tokens, cache-write tokens, tool-use prompt tokens, full-call latency, and first-event latency. Pricing is intentionally excluded; the artifact records raw token facts only.
- **Built-in BYOK Alpaca news tool for AI agents.** Added `BuiltinTools.news.alpaca_news()`, which uses the user's own `ALPACA_API_KEY`/`ALPACA_API_SECRET` or `APCA_API_KEY_ID`/`APCA_API_SECRET_KEY`, defaults the news `end` timestamp to the current simulated datetime during backtests, and returns normalized Alpaca news headlines/summaries/sources/URLs/symbols. Full content is opt-in with `include_content=True`.
- **Alpaca news proof script, example strategy, and live quality test.** Added `scripts/run_alpaca_news_ai_proof.py`, which runs a tiny real AI-agent backtest, forces the scan-first/full-article workflow, and verifies the resulting `*_agent_detail.parquet` contains `alpaca_news` tool calls, full article content, thinking rows when exposed by the model, and token/latency fields. Added `lumibot/example_strategies/agent_alpaca_news_builtin.py` as the recommended built-in-tool news example. Added opt-in `apitest` coverage that checks Alpaca/Benzinga historical relevance and real pagination on known broad-market event windows.
- **Real provider prompt-cache probe.** Added `scripts/run_agent_prompt_cache_probe.py`, which bypasses LumiBot's replay cache and sends repeated real provider calls with the same long static prefix. The probe prints input, cached input, uncached input, output, thinking, total token counts, first-event latency, and full-call latency so provider prompt caching can be verified before deployment.

### Changed
- **Alpaca news tool now supports scan-first / full-read workflow without hidden truncation.** `BuiltinTools.news.alpaca_news()` now defaults `limit=30`, supports `page_token`, returns `content_available_count` and `summary_available_count`, exposes `requested_end` / `effective_end` / `lookahead_clamped`, clamps future backtest `end` timestamps to the current simulated datetime, and returns the full article body when `include_content=True` unless `content_max_chars` is explicitly set. The tool description now teaches agents that Alpaca news is symbol/date-window retrieval rather than keyword search, recommends focused scans at `limit=10-20`, broad scans at `limit=30-50`, explains pagination, and lists broad-market/sector ETF proxies for less sparse historical news queries.
- **AI agent prompt layout is more provider-cache friendly.** Runtime-specific fields such as current datetime, timezone, positions, orders, task prompt, user context, and persistent memory now stay in dynamic user-context sections instead of the static system instruction prefix. This keeps the large base prompt and tool surface stable across bars so OpenAI/xAI/Gemini provider prompt caches can reuse more of the prefix during cold backtests and live trading.

### Fixed
- **AI agent prompt caching telemetry and routing keys.** Provider cache routing is now stable for OpenAI (`prompt_cache_key` + 24h retention) and xAI (`x-grok-conv-id`), and LumiBot normalizes cached-token fields from provider usage payloads into `cached_input_tokens` / `uncached_input_tokens` so backtests can prove whether provider prompt caching is actually being used.

## 4.5.5 - 2026-04-24

### Added
- **Anthropic Claude M2 Liquidity demo.** Added `lumibot/example_strategies/agent_m2_liquidity_anthropic.py`, matching the Gemini/OpenAI/Grok variants with `default_model="anthropic/claude-sonnet-4-6"` and `ANTHROPIC_API_KEY` setup instructions.

### Fixed
- **AI agent provider-key naming now matches product-facing env vars.** Gemini examples/docs/error guidance now use `GEMINI_API_KEY`, and Grok examples accept either `XAI_API_KEY` or `GROK_API_KEY`. LumiBot mirrors `GROK_API_KEY` into `XAI_API_KEY` for LiteLLM's xAI provider when the canonical xAI env var is absent. Added regression coverage in `tests/test_agent_runtime_provider_keys.py`.

## 4.5.4 - 2026-04-24

### Added
- **Multi-provider LLM support for AI agents via LiteLLM bridge.** Agents can now use any LLM provider LiteLLM supports (OpenAI GPT, xAI Grok, Anthropic Claude, Groq, Mistral, Cohere, and ~100 others) by passing a provider-prefixed `default_model` to `self.agents.create(...)`. Gemini ids still take Google ADK's native fast path; anything else is transparently wrapped via `google.adk.models.lite_llm.LiteLlm`. New `_resolve_model_for_adk()` helper in `lumibot/components/agents/runtime.py` does the routing. Added `litellm>=1.77.0` to `setup.py` install_requires. Replay cache already keyed on the model id (`manager.py:516`), so swapping providers on the same backtest produces fresh runs rather than stale cross-model replays. Three provider-specific M2 demo strategies mirror the existing Gemini demo with only the `default_model` + provider key changed: `lumibot/example_strategies/agent_m2_liquidity_openai.py` (openai/gpt-5.4-mini), `agent_m2_liquidity_grok.py` (xai/grok-4.20-0309-reasoning = Grok 4.2), and `agent_m2_liquidity_anthropic.py` (anthropic/claude-sonnet-4-6). Public docs updated in `docsrc/agents.rst`, `docsrc/agents_quickstart.rst`, and `docsrc/environment_variables.rst` to document supported providers and required env vars (`GEMINI_API_KEY` / `OPENAI_API_KEY` / `XAI_API_KEY` or `GROK_API_KEY` / `ANTHROPIC_API_KEY`). New unit tests `TestResolveModelForAdk` in `tests/test_agent_runtime_cache.py` cover Gemini passthrough (6 ids incl. case and whitespace variants), LiteLlm wrapping (OpenAI, xAI, Anthropic, Groq, Mistral prefixes), and non-string passthrough.
- **Automatic retry on transient provider errors for AI agents.** `GoogleADKRuntime.run()` now wraps the ADK runner in a 3-attempt retry loop with exponential backoff (2s/4s/8s). Catches transient failures (network blips, 429 rate limits, 500/503/529 server errors, brief timeouts) and retries silently; real configuration errors (auth failures, invalid model ids, context-length-exceeded) still fail fast via a non-retryable error classifier. For the LiteLLM path, `litellm.num_retries = 3` is also set so the LiteLLM layer gets its own provider-aware retry (HTTP-level, 429 Retry-After aware) inside each attempt. Production agents now survive normal cloud-provider hiccups without strategy-level error handling. LiteLLM also configured with `drop_params = True` (silently drops provider-unsupported params instead of raising; needed for xAI rejecting `max_completion_tokens`) and `suppress_debug_info = True` (mutes cosmetic "Provider List" banner for current-generation models not yet in LiteLLM's static cost registry like `gpt-5.4-*` and `grok-4.20-*`).
- **Discretionary Trader demo + multi-provider parallel runner.** New `lumibot/example_strategies/agent_discretionary.py` is the first max-discretion AI agent demo: one-sentence user prompt (`"Make as much money as you possibly can."`), no asset whitelist, shorts allowed, reads `AGENT_MODEL` env var so the same file runs against any supported provider (Gemini, OpenAI, xAI, Anthropic). Tools: FRED macro + Alpaca news (graceful-degrade if keys unset) + yfinance fundamentals snapshot (P/E, forward P/E, market cap, profit margins, earnings dates, analyst targets, short interest, 52W range, sector, industry) + all built-ins. Companion script `scripts/run_discretionary_3way.py` launches three providers in parallel with a memory watchdog (aborts all if combined RSS > 10 GB or any single process > 5 GB), per-provider log capture, and a summary JSON of tearsheet paths + metrics for post-run comparison. Docs updated in `docsrc/agents_canonical_demos.rst` with the full "5 demos" list (v1 discretionary + 4 existing constrained allocators).
- **AI agent error classifier + live-vs-backtest error-handling semantics (AI-agent-scoped only; zero changes to main Lumibot error handling).** New `_classify_agent_error` helper in `lumibot/components/agents/runtime.py` buckets every exception from an agent call into `auth` / `config` / `billing` / `transient` / `unknown`. Classification uses class name match (litellm/openai/anthropic/google-genai), HTTP status code when the provider SDK attaches one, and message-substring keywords (`insufficient_quota`, `credits`, `billing`, `payment`, `no credits`, `team doesn't have any credits`) so e.g. xAI's 403 "your team doesn't have any credits yet" is correctly bucketed as `billing` not `auth`. `GoogleADKRuntime.run()` now only retries `transient` + `unknown`; auth/config/billing errors propagate immediately instead of burning the 10-attempt 5-minute retry budget on errors that cannot self-heal. `AgentHandle.run()` wraps the runtime call with a classifier-aware safety net: in backtest mode, `auth`/`config`/`billing` re-raise loudly with a clean error banner that points at the env-var to fix and the provider billing URL (so users fix and re-run instead of getting a silent +0% tearsheet); in live mode, all categories log + skip the iteration so the bot never stops. Transient and unknown errors always skip gracefully in both modes. This is fully scoped inside `lumibot/components/agents/*` — the main `strategy_executor.py`, `_strategy.py`, broker/trader files, and `_on_bot_crash`/`gracefully_exit` behavior are unchanged. 22 new regression tests in `tests/test_agent_runtime_cache.py` (`TestClassifyAgentError`, `TestAgentHandleRunClassifiedErrorBehavior`) cover classifier buckets, backtest crash semantics, and live-never-crash invariants. Retry schedule retuned from 3 attempts × 14s budget (old) to 10 attempts × ~5-min budget with no single backoff exceeding 60s (`2, 3, 5, 10, 20, 30, 45, 60, 60, 60`). Rich error handling documentation added to `docsrc/agents.rst` in a new "Error Handling and Reliability" section.
- **AI agent model auto-populates into `strategy.parameters`.** Every call to `self.agents.create(name=..., default_model=...)` now auto-sets `strategy.parameters[f"agent_{name}_model"]` to the resolved model id, which surfaces in the tearsheet's "Parameters Used" panel. Multi-agent strategies get one key per agent. Zero per-strategy code changes required — works for any existing or future agent strategy. Three regression tests in `TestAgentManagerParametersAutoPopulate`.
- **AI token usage summary + detailed audit artifacts for backtests.** Every AI agent run now updates cumulative token totals directly in `strategy.parameters`, so the tearsheet's "Parameters Used" panel shows `agent_<name>_calls`, `agent_<name>_input_tokens`, `agent_<name>_output_tokens`, `agent_<name>_total_tokens`, `agent_<name>_thinking_tokens`, `agent_<name>_tool_calls`, `agent_<name>_cache_hits`, `agent_<name>_detail_csv`, and `agent_<name>_detail_parquet` automatically. In addition, LumiBot writes `*_agent_detail.csv` and `*_agent_detail.parquet` beside the normal backtest artifacts, following the existing CSV-compatible / Parquet-fast contract used by trades, stats, trade_events, and indicators. The detail artifact contains one row per model event (`thinking`, `text`, `tool_call`, `tool_result`, `usage`) with the effective prompt, task prompt, user context, runtime context, event text, flattened tool details, warnings, trace path, and token counts for the call. This is intentionally token-only: no pricing logic, no stale model-cost tables. Gemini requests thought summaries when the SDK supports them; other providers still record thinking token counts even if they do not expose thought text. Regression coverage added in `tests/test_agent_runtime_cache.py`.

## 4.5.3 - 2026-04-21

### Changed
- **Agent prompt now instructs strategies on risk and drawdown discipline.** New "RISK AND DRAWDOWN DISCIPLINE" block in `AgentHandle`'s base prompt (`lumibot/components/agents/manager.py`) tells generated strategies to optimize for risk-adjusted return, not headline return; explains recovery math (20% DD needs 25% gain, 50% needs 100%, 80% needs 400%); sizes positions by conviction + volatility, not just cash; cuts broken theses instead of averaging down; does not chase losses with more size; and thinks in Sharpe/Sortino/Calmar terms. Zero code-path changes; purely a behavioral shift in what agent-generated strategies do.

## 4.5.2 - 2026-04-21

### Added
- **WEEX broker support via CCXT.** New `WEEX_CONFIG` in `lumibot/credentials.py` wires WEEX (CCXT exchange id `weex`) into the broker auto-detect chain, the explicit-name branch (`TRADING_BROKER=weex`), and the data-source aliases (`DATA_SOURCE=weex`). WEEX requires three credentials (`WEEX_API_KEY`, `WEEX_API_SECRET`, `WEEX_API_PASSPHRASE`) and has no API sandbox, so `sandbox` is hard-wired to `False`. Added `"weex"` to the exchange-id whitelists in `lumibot/brokers/ccxt.py` (balance parsing at line 104 and open-orders routing at line 224) so the generic Ccxt broker accepts WEEX without raising `NotImplementedError`. Initial scope is **spot trading only**; WEEX's primary business is USDT-margined perpetual swap, but swap support is not wired into the shared Ccxt broker today. Note that WEEX's Terms of Use exclude US and Canadian residents, documented in `docsrc/brokers.ccxt.rst`. New unit test `test_initialize_weex_broker` in `tests/test_ccxt.py`.

### Changed
- **Docs: Coinbase section now documents CDP (Cloud Developer Platform) private-key auth.** `COINBASE_CONFIG` already supported PEM private keys via the `secret` field (CCXT auto-detects PEM vs HMAC), but the docs still described the legacy HMAC + passphrase flow. Updated `docsrc/brokers.ccxt.rst` to explain that `COINBASE_API_KEY_NAME` holds the org-qualified identifier from the CDP JSON and `COINBASE_PRIVATE_KEY` holds the full PEM block (multi-line, `-----BEGIN EC PRIVATE KEY-----` ... `-----END EC PRIVATE KEY-----`). `COINBASE_API_PASSPHRASE` is now documented as legacy-only.

### Fixed
- **`Data.iter_count()` with a microsecond-precision index returned incorrect cursor positions.** `_index_values_ns` assumed the pandas `DatetimeIndex` was nanosecond-precision, but pandas 2.x can build microsecond-precision indexes from ISO strings. Normalize to nanoseconds explicitly so the `np.searchsorted(index_ns, now_ns)` cursor math works regardless of pandas' chosen unit. Regression test in `tests/test_data_iter_count_microsecond_index.py`.

## 4.5.1 - 2026-04-20

### Fixed
- **`Strategy.get_last_price()` returned `None` at sim_time=00:00 on 24/7 markets, breaking strategy rebalance logic.** When a strategy's iteration fires at midnight (e.g. `MARKET="24/7"` plus daily sleeptime), the daily-shortcut's `length=1, timeshift=0` slice returns empty because no day bar exists exactly at sim_time=00:00. Without a retry the shortcut falls through to `broker.get_last_price`, which on the IBKR REST backtest path also fails at non-market-hours timestamps. Net result: strategies see `None` on every iteration and the rebalance path's `if last_price is None: continue` skip means no orders are ever placed. Reported by Rob on the 2026-04-19 local IBKR backtest: Alpha Picks ran for 31 simulated days at `Val: $100,000` with zero trades. Fix: when the length=1 slice comes back empty, retry `get_historical_prices(length=5, timestep="day")` and return the close of the last row with `index <= sim_time`. No guard, no rejection of other slices — this ONLY triggers when the length=1 result is honestly empty. Matches Rob's stated semantics: "if we have no bar at sim_time, the price hasn't changed since the last known bar." New regression test `test_forward_fill_returns_last_prior_bar_when_length1_empty` in `tests/test_get_last_price_sim_time_safety.py` covers the 24/7 midnight case.
- **Tearsheet cumulative-returns plot started the Strategy line below the Benchmark line at the left edge.** QuantStats computes cumulative returns as `(1 + returns).cumprod() - 1`, so the first plotted point equals the first day's return. When the strategy bought at open and closed with a small drawdown on day 1, the Strategy line began at e.g. `-4%` while the Benchmark's first `pct_change` was NaN→0 and started at `0%`. Rob reported this as a recurring visual artifact on Alpha Picks tearsheets (multiple sightings over months). Two-part fix: (1) `lumibot/tools/indicators.py::_prepare_tearsheet_returns` now prepends a day-0 anchor row (first_index − 1 day) with both returns = 0 whenever the first real row has a non-zero return; (2) pass `match_dates=False` to `qs.reports.html` at both call sites in `create_tearsheet`. Without the second part, QuantStats' `_match_dates` explicitly drops leading zero-return rows (`loc = max(returns.ne(0).idxmax(), benchmark.ne(0).idxmax())`, truncates both series to `loc:`) and deletes our anchor before it reaches the plot. With both parts, the Strategy and Benchmark lines share a common 0% starting point on the left edge. Regression test `test_tearsheet_prepends_anchor_when_first_day_has_non_zero_return` in `tests/test_tearsheet.py` pins the anchor prepend; the `match_dates=False` change is validated by visual tearsheet inspection.
- **IBKR helper: `get_price_data()` crashed with `'str' object has no attribute 'symbol'` when callers passed a bare symbol string instead of an `Asset`.** Observed in the 2026-04-19 local Alpha Picks IBKR backtest: upstream path leaked a string through, producing misleading log spam `"IBKR history fetch failed for None/USD timestep=minute ..."` that obscured the real bug during investigation. Fix: defensive coercion at the top of `lumibot/tools/ibkr_helper.py::get_price_data` — if `asset` is a string, wrap it in `Asset(symbol=asset)` before proceeding. One-line safety net at a system boundary; the log message becomes accurate (`IBKR history fetch failed for COP/USD ...`) and the rest of the pipeline works.

## 4.5.0 - 2026-04-19

> Note: the in-flight `4.4.63` work was never published to PyPI (no `v4.4.63`
> tag). Those entries are consolidated into this `4.5.0` release alongside
> the `Strategy.indicators` subsystem.

### Added
- **`Strategy.backtest()` now honours `BACKTESTING_START` / `BACKTESTING_END` env vars as overrides for hardcoded `backtesting_start`/`backtesting_end` args.** Strategies typically pin dates in their `if __name__ == "__main__":` block for local dev convenience. When the same code runs in a managed container (for example, a caller-configured backtest runner) the orchestrator sets these env vars from the caller's requested date range — previously those env vars did nothing, the hardcoded datetimes won, and MCP callers had no runtime control over the window. New precedence: env var (if present and parseable) > passed arg. Accepts ISO date (`YYYY-MM-DD`) or full ISO datetime; malformed values are logged and the passed arg is preserved (no silent fallback to the epoch or `now`). Unit tests in `tests/test_strategy_backtest_env_override.py` cover both shapes, empty-string handling, parse failures, and the no-env-set baseline.
- **`Strategy.indicators` subsystem.** New per-strategy indicator accessor that computes any indicator over the full bar series once, then hands back the value at the current bar in O(1) on every subsequent call. Eliminates the per-iteration `df.rolling(...).apply(...)` full-history recompute pattern that dominated wall-time on indicator-heavy strategies. Exposes the entire pandas-ta-classic surface (~130 indicators) via `self.indicators.<indicator>(asset, **kwargs)` passthrough plus `self.indicators.custom(name, fn, asset, **kwargs)` for user-defined indicators. Same API for backtest and live. See `docsrc/indicators.rst` for the full reference and migration guide.
- `LUMIBOT_CACHE_MISS_DEBUG` env var gates opt-in `[CACHE_MISS]` / `[FETCH]` warning traces in `ibkr_helper.py` for auditing why the cache layer decided to hit the network. Documented in `docs/ENV_VARS.md` and `docsrc/environment_variables.rst`.

### Changed
- **`Strategy.indicators`: per-bar lookup now O(log N) via `searchsorted`.** `_latest_scalar`/`_latest_row` no longer allocate a `.loc[:now]` slice on every call; they compute the integer position of the most-recent bar ≤ now with `Index.searchsorted(now, side="right") - 1` and `iloc` directly. Collapses the per-iteration cost of a memoized indicator from a full label-compare slice to a binary search + one integer index. Observed impact on `tqqq_median` benchmark (13-year daily): 54.71s → 5.59s end-to-end (**~9.8x faster per-iteration lookup** — the memoized compute was already one-shot; this fixes the hot-path indexing cost).
- **`Strategy.indicators`: cache keyed on full-history fingerprint.** `_dispatch` now tags each memoized result with `(len(df), df.index[-1])` and recomputes transparently when the underlying bar series grows (routed/live prefetch). Prevents stale indicator output when the data source extends the frame after the first call.
- **`Strategy.indicators`: prefetch-aware full-history fallback.** `_full_history` now tries `_data_store` first, then — if empty — calls `get_historical_prices(length=self._fallback_length)` purely to trigger the routed/live adapter's prefetch path, and re-reads the now-populated store. This makes the indicator subsystem work correctly on routed/IBKR backtests where `_data_store` is populated lazily on first access. `_fallback_length` reduced from 100_000 to 10_000 to avoid pandas ns-timestamp overflow (100k daily bars ≈ year 1573, below the pandas epoch).
- `lumibot/backtesting/routed_backtesting.py`: narrow short-circuit in `_IbkrRoutingAdapter.update_pandas_data` skips IBKR's 1-minute prefetch for `cont_future`/`future` quote-lookup calls when coarser non-day cadence (15-minute, 30-minute, hour, …) is already loaded. Affects `get_quote(asset)` default-timestep lookups during backtests. Observed impact on `mes_ema_15m` benchmark: 26.6s → 7.03s (**3.78x**) on warm cache; results byte-identical.
- `lumibot/data_sources/pandas_data.py`: module-level `_USD_FOREX = Asset("USD", "forex")` singleton reused by `find_asset_in_data_store()` to avoid constructing a fresh default-quote `Asset` on every call (~200K calls/backtest). Missing-asset warnings now gate to first-encounter per `(asset, timestep)` to avoid flooding 1-minute backtest logs with redundant warnings.

### Fixed
- **CRITICAL: `Strategy.get_last_price()` daily-cadence shortcut had a look-ahead read that returned future bars on IBKR / ThetaData / routed backtests.** The shortcut at `lumibot/strategies/_strategy.py::get_last_price` called `self.get_historical_prices(asset, length=2, timestep="day", timeshift=-1, ...)` and then took `float(bars.df["close"].iloc[-1])`. `Data.get_bars(length=2, timestep="day", timeshift=-1)` computes `end_row = iter_count + 2`, `start_row = iter_count` and returns rows `[iter_count, iter_count + 1]` — i.e. the bar AT sim-time AND the next bar after it — so `iloc[-1]` picked up the future bar. In a backtest the full history exists ahead of the sim clock, so when the underlying frame also contained bars past the backtest window (e.g. a shared S3 cache row stamped at wall-clock "today") the shortcut returned today's close for a 2022 sim-time. Observed incident 2026-04-17 on BotSpot Stock Alpha Picks (backtest `f2d9ca86`, window 2022-07-01 → 2022-08-01): `get_last_price(COP)` returned $97.43 (real-now close) instead of the 2022-07-01 close of $90.98, polluting position sizing across every symbol. Fill prices were unaffected (historical-bars fill path is separately sim-time-safe); only the `get_last_price` shortcut leaked. Fix: change the shortcut to `length=1` with no timeshift so `Data.get_bars` returns exactly the single bar at `iter_count` — guaranteed to be at or before sim_time regardless of what the frame contains past it. New regression coverage in `tests/test_get_last_price_sim_time_safety.py` (7 cases): polluted-frame reproduction replaying the exact Alpha Picks COP/NUE symptom, dense-frame sanity, sim-time-before-any-bar fall-through, and a whitebox guard on the `length=1, timeshift in (None, 0)` call signature so a future edit can't silently restore `length=2, timeshift=-1`. The existing `test_strategy_methods.py::test_get_last_price_prefers_day_bars_for_routed_backtesting_daily_cadence` test — which had been pinning the buggy `iloc[-1]` return of a two-row frame as "correct" — is rewritten to assert the correct sim-time-safe behaviour. Operationally, the shared IBKR daily stock/index S3 cache was wiped on dev + prod (stock/index day + minute; futures/crypto/option preserved per the `ibkr/future/` rule) to clear any lingering wall-clock-stamped rows that may have been written by earlier buggy code paths.
- **CRITICAL: IBKR stock/index daily pagination cap was too tight, producing flat-price backtests over multi-year windows.** `IBKR_STOCK_INDEX_DAILY_MAX_PERIOD` was hardcoded to `"180d"`, which made `_fetch_history_between_dates` request only ~125 bars per call against an endpoint that caps responses at 1000. In practice the backward-walking pagination loop completed in a single iteration: the initial fetch near real-now filled the cache with 180 days of recent data, and the coverage check for every subsequent simulation date declared that "real bars exist" and stopped re-fetching. The strategy then received today's prices for every historical simulation date, producing flat-VIX / flat-SPY / flat-RUT series across the entire backtest window. Observed incident: Peter Credit Spreads backtest `a83663bd-...` (2018-01-01 → 2026-04-16) had `VIX` constant at `14.2` for all 2,010 simulated days (`stddev=0`) and max drawdown of `-94%`. Production verification against IBKR Client Portal REST on 2026-04-17: `period=5y` returns the full 1000-bar cap (~4 trading years of daily data), `period=2y` returns 323 bars, `period=180d` returned only ~125 bars. Fix: raise `IBKR_STOCK_INDEX_DAILY_MAX_PERIOD` to `"5y"` so each call gets the maximum usable response and the backward-pagination loop covers 8-year windows in ~2 iterations per symbol/source. Regression tests in `tests/test_ibkr_helper_unit.py` lock the new value in place. End-to-end verified locally against Peter Credit Spreads: VIX now has 497 distinct values (9.15–82.69) over 2018-01 → 2020-06 with the March 2020 COVID spike to 82.69 captured correctly; strategy max drawdown collapses from `-94%` (broken) to `-5%` (working, regime filter actually firing).
- **Backtesting: persist placeholder markers for IBKR terminal pagination-empty responses.** `_fetch_history_between_dates` raises `"IBKR history pagination returned empty data before covering the requested window"` when IBKR serves partial-then-empty responses (common for entitlement/stitching gaps like CONT_FUTURE 1-minute Trades). The error was caught but `_is_terminal_no_data_error` did not match the message, so no placeholder marker was written and every backtest refetched the same ~23s empty-result call. Fix: extend `_is_terminal_no_data_error` in `lumibot/tools/ibkr_helper.py` to match the pagination-empty tokens, so `_record_missing_window` persists a `missing=True` marker and `_window_is_placeholder_covered` short-circuits on subsequent runs. Observed impact on `vband_mnq_mes_1m` benchmark: 55.8s → 2.94s (**18.98x**) on warm cache; all results byte-identical.
- **CRITICAL: IBKR backward pagination discarded all earlier chunks on a single empty mid-walk page, breaking CME futures backtests.** `_fetch_history_between_dates` walks backwards from `end_dt` in `period`-sized windows (default `1000min` for 1-min bars). CME futures markets have a weekly weekend close (Fri 4pm CT → Sun 5pm CT) and a nightly maintenance break (4–5pm CT); when a `1000min` window lands entirely in a no-trading range, IBKR correctly returns `{"data": []}` even though the surrounding bars are valid. A previous fix (`3c5cbb5c`, 2026-03-05 "ibkr: keep paged history chunks when later page is empty") changed the empty-page handler to `if chunks: break` so earlier chunks survived, but the WIP checkpoint `af8df88b` (2026-03-30, pre-4.4.57 branch reconcile) silently reverted it back to `raise RuntimeError("IBKR history pagination returned empty data before covering the requested window ...")`. The regression was then released on `version/4.4.57`+ and carried into `version/4.5.0`. Impact: every `get_historical_prices()` call for CME futures (MES/MNQ/ES/NQ/…) that needed to walk past a weekend would raise, and the resulting empty-frame return meant the strategy saw no bars for every subsequent iteration. Observed in `mes_ema_15m` benchmark on `version/4.5.0`: 209 pagination-empty errors in a single 6-month backtest, strategy unable to trade after bar 1, backtest runs to 40-min wall-clock cap without completing. Fix: restore the `if chunks: break` behaviour in both the `if not data:` and `if df.empty:` branches of the backward-pagination loop, exactly matching `3c5cbb5c`. New regression test `test_ibkr_fetch_history_keeps_chunks_when_mid_paging_page_is_empty` in `tests/test_ibkr_crypto_daily_series.py` forces three mocked history calls where call 3 returns empty, and asserts that the two prior chunks are returned (verified to raise `RuntimeError` without the fix, pass with it).

## 4.4.62 - 2026-04-15

### Fixed
- **CRITICAL: Flat-price fabrication bug in backtesting fills.** `BacktestingBroker._pandas_fill_path` previously picked `df_original.iloc[-1:]` when the "bars at or after self.datetime" filter came back empty, OR `df_original.iloc[0]` when the filter caught rows far in the future. Both paths could silently price every fill at a single bar's OPEN that had nothing to do with the simulation time, producing deterministic constant prices across multi-year backtests. Observed incident: BotSpot "Alpha Picks" backtest where 72 of 84 stocks froze at the OPEN of 2026-04-10 for every fill across 2022-2024. The fix rejects future bars outside a narrow window (2 days for daily, 2 hours for hourly, 5 minutes for minute), prefers the most recent bar at or before the simulation time, and refuses to fabricate a fill when no bar exists within a reasonable window of `self.datetime`. A second-layer `max_fill_distance` sanity check (7 days for daily, 1 day for intraday) hard-rejects any fill price derived from a bar too far from the simulation clock, cancelling the offending iteration rather than producing a garbage fill. Provider-agnostic; applies to every data source that flows through `PANDAS` / `InteractiveBrokersREST` fill paths (ThetaData, IBKR, Polygon, etc.).
- IBKR history loading now fails open by returning available real bars instead of synthesizing an empty dataset when the cache refresh leaves the requested window underfilled (commit `5de1362a`, April 14).
- Interactive Brokers REST backtesting data source now prefers an already-loaded daily stock/index series for `get_last_price`/`get_quote` before triggering a separate intraday minute fetch, which avoids unnecessary VIX/USD midpoint history requests during daily-cadence backtests (commit `5de1362a`, April 14).
- `Order.to_dict()` now emits `identifier` and `avg_fill_price` consistently so downstream consumers that rely on these fields on serialized orders no longer see missing keys after backtest-time fills (commit `e3cb48fe`, April 15).
- Release the IBKR downloader fail-closed hotfix from the corrected commit so CI and PyPI ship the same behavior validated locally (merged from dev).

### Changed
- README restructured for visitor conversion: Quick Start code block, competitor comparison table (LumiBot is the only open-source Python trading library with options support), supported brokers & data sources matrix, migration guide from Backtrader (merged from dev).
- PyPI metadata overhaul: added 20 search keywords and 12 classifiers (Financial, Investment, AI, Python 3.10-3.12) after being previously empty. Updated package description for search discoverability (merged from dev).
- Maintainer contact metadata updated and project URLs added for documentation, Discord, and BotSpot platform (merged from dev).

### Added
- `docs/MIGRATING_FROM_BACKTRADER.md`: concept mapping and side-by-side code examples for users switching from the now-unmaintained Backtrader library (merged from dev).
- Release readiness script now verifies that every referenced artifact file actually exists on disk (not just that `artifact_path` is non-empty), preventing stale pointer references from passing the deployment gate (commit `323b6488`, April 12).
- LumiBot matrix runner emits `lumibot_runner_state.json` checkpoint files during long runs so in-flight case state is inspectable during multi-hour acceptance runs (commit `6944e22c`, April 12).

## 4.4.61 - 2026-04-01

Release bookkeeping only. No functional code changes from 4.4.60.

## 4.4.60 - 2026-04-01

### Fixed
- Data Downloader queue client now uses a dedicated configurable connect-timeout budget instead of a hardcoded `5s`, which prevents IBKR/VIX history refreshes from failing closed on slow downloader connections.
- IBKR history loading now fails closed when a refresh leaves the requested window underfilled, so stale cached slices are no longer returned as if they were complete history.

## 4.4.58 - 2026-04-01

### Added
- `@agent_tool` decorator now auto-includes function source code in tool descriptions, giving AI agents full visibility into parameters, defaults, and implementation details without manual documentation.
- `AgentHandle` now always merges built-in tools with custom user tools (previously custom tools replaced built-ins).
- Four new canonical agent demo strategies: M2 Liquidity (FRED data), Macro Risk (Alpaca bars), Momentum Allocator (Alpaca bars + news), and News Sentiment (Alpaca news). These replace the previous stress-test examples with production-quality patterns.
- Version logged at startup (`LumiBot v{version} starting`) via `logger.info` for CloudWatch/backtest/live log visibility.
- Version included in backtest `settings.json` artifacts (`lumibot_version` field) for post-deploy verification.
- Auto-create next version branch job in release workflow to prevent team-blocking delays after a release.
- Post-deployment verification steps documented in `DEPLOYMENT.md`.

### Changed
- Improved lookahead-bias guardrails in agent system prompts: agents must now explicitly set end-date bounds on ALL temporal tool parameters, not just known ones.
- Major documentation refresh: agents quickstart, canonical demos, observability, FAQ, getting started page with agent framework introduction.

### Fixed
- `BACKTESTING_QUIET_LOGS` env var parsing was broken (comparing string to `None`); now correctly parses boolean-like strings (`true`, `1`, `yes`, `on`).
- Removed contradictory `set_console_log_level("ERROR")` call when `quiet_logs=False` in `trader.py`.
- IBKR pagination test assertions updated to match current behavior.
- `.gitignore` fix for deployment reliability.

## 4.4.57 - 2026-03-30

### Changed
- Bump `quantstats-lumi` dependency to `>=1.1.3,<1.2.0` so tearsheet consumers require the renamed `Worst 1-Month Return` row and the latest machine-readable contract.

### Fixed
- Backtest console print settings no longer get silently overwritten when `lumibot_logger` re-applies log levels during a backtest run. (PR #981 — @davidlatte)
- Tearsheet summary artifact compatibility with `quantstats-lumi` machine-readable metric contract (typed scalar values, no `%` string leakage in JSON scalar values).
- Removed the duplicate `cash_financing_rates()` strategy hook so cash financing now uses a single public interface centered on `set_cash_financing_rates(...)`.
- Backtest stats, plots, and tearsheet inputs now subtract external cashflows from returns, so deposits and withdrawals no longer distort `total_return`, CAGR, or other performance metrics.
- Backtest runners now honor caller-provided `plot_file_html` and `trades_file` paths instead of silently writing trade artifacts to the default `logs/` directory.

### Added
- Tradier stock shorting support: `sell_short` and `buy_to_cover` order sides now map correctly so short-selling equities works on Tradier. (PR #976 — @brettelliot)
- AI trading agent framework: `self.agents.create(...)` inside strategies with DuckDB query tools, agentic backtesting with replay cache, and external MCP server mounting. New modules under `lumibot/components/agents/`.
- End-to-end tearsheet custom-metrics proof coverage for real backtest runs that generate both `tearsheet.html` and `tearsheet_metrics.json`.
- Backtest cash-accounting coverage for `adjust_cash`, `deposit_cash`, `withdraw_cash`, and strategy-managed financing-rate updates.
- Normalized `cash_events` live payload support in LumiBot for Alpaca and Tradier, including stable event IDs, retry-safe pending emission, and bounded payload serialization.
- Period-delta cash columns in `stats.csv` (`cash_*_period`) for manual inspection of deposits, withdrawals, financing accruals, and cashflow-adjusted return math.
- Cash-event rows in `trades.csv` / parquet and cash-event markers in `trades.html`, including deposits, withdrawals, and financing credits/debits.

### Docs
- Expanded public documentation for `tearsheet_custom_metrics(...)`, including parameter structure, full examples, literal-scalar unit behavior, and release-order guidance for QuantStats/LumiBot metric changes.
- Added public documentation for strategy cash accounting, financing lifecycle usage, broker cash-event normalization, and broker-specific limitations for Alpaca and Tradier.

## 4.4.55 - 2026-03-15

### Added
- `BACKTESTING_PARAMETERS` environment variable support for parameter injection in backtest runs.
- Machine-readable `*_tearsheet_metrics.json` artifacts (summary-first) with placeholder output on insufficient/degenerate returns.
- New strategy lifecycle hook `tearsheet_custom_metrics(...)` for appending custom metrics to tearsheet HTML and JSON artifacts.
- Regression coverage for multi-timeframe day-timestep stock lookup and tearsheet metrics/custom-hook passthrough.

### Changed
- Backtest analysis and trader APIs now accept `tearsheet_metrics_file`; default output filename is `*_tearsheet_metrics.json`.
- QuantStats `metrics_json` generation now runs in `summary_only` mode and forwards custom metrics to both HTML and JSON outputs.
- Documentation updates for tearsheet metrics/lifecycle hooks and TradingFee guidance (`per_contract_fee` usage).

### Fixed
- Day-timestep asset lookup regression for multi-timeframe stock/index backtests (including minute->day fallback paths where appropriate).
- IBKR stale no-data cache reuse now forces refresh when requested windows extend beyond cached coverage.
- ProjectX order processing race-condition and tracking hardening merged from `dev`.

Deploy marker: `15e8e268` ("deploy 4.4.55")

## 4.4.54 - 2026-03-08

### Added
- `TradingFee` now supports `per_contract_fee` for broker-style option commissions charged per contract.
- Regression tests for `per_contract_fee` initialization and trade-cost calculations in backtesting.

### Changed
- `TradingFee` fee fields now coerce through `Decimal(str(...))` for stable decimal handling across float inputs.

### Fixed
- Backtesting trade-cost calculations now apply `per_contract_fee * quantity` for taker and maker fee paths (`market`, `stop`, `limit`, `stop_limit`, `smart_limit`).

## 4.4.53 - 2026-03-06

### Added
- Regression tests for daily-cadence datasource seeding in `StrategyExecutor`, routed `1D` timestep normalization, put-delta normalization/model-path strike selection, and IBKR equity corporate-action cache reuse.
- Regression tests for IBKR paged-history retention when later pages are empty, plus option valuation fallback coverage for off-session stale mark scenarios.

### Changed
- Daily-cadence backtests now seed datasource cadence to `day` during strategy initialization to avoid first-lookup minute prefetch blowups.
- `Strategy.get_last_price()` now consistently prefers daily bars for stock/index assets in daily backtest cadence, including routed IBKR stock/index paths.
- Routed backtesting now treats day-like timestep aliases (`1D`, `1day`, etc.) as daily cadence for non-Theta last-price/quote reads.
- ThetaData daily option fetches now prefetch forward in bounded chunks (capped by expiration/end) to reduce repeated downloader round-trips during long runs.
- Option helper strike selection now normalizes absolute delta inputs by option side and uses a fast model-based strike pick for Theta daily option backtests.
- IBKR equity corporate-action enrichment now uses Yahoo history with coverage hints (`last_needed_datetime`) and date-bucket cache keys for stable reuse.
- Backtest artifact export now always writes CSV/parquet outputs for trades/stats/indicators/trade-events regardless of `show_plot` mode.

### Fixed
- Guarded option MTM valuation against off-session stale marks that could cause transient portfolio-value drops in backtests.
- Fixed IBKR history pagination to preserve already-fetched chunks when a subsequent page returns empty.
- Refreshed acceptance baseline metrics for `aapl_deep_dip_calls` and `leaps_alpha_picks_short` to match current deterministic CI outputs.
- Updated `test_classic_60_40` drift-rebalancer expectations to the corrected daily-cadence fill quantities.

## 4.4.52 - 2026-03-03

### Added
- Regression tests for Yahoo corporate-actions helpers (`get_symbol_actions`, `get_symbols_actions`) and IBKR daily equity action enrichment.
- Regression test for routed IBKR daily stock prefetch to guarantee full lookback warmup coverage.

### Changed
- Production-readiness harness (`scripts/ibkr_theta_prod_readiness.py`) now defaults SPX stress windows to 3 months (`2025-01-01` through `2025-03-31`) with a longer timeout.
- Prod-like runner (`scripts/run_backtest_prodlike.py`) now supports `--perf-mode` for cleaner runtime benchmarking without plot/indicator/progress noise.
- Routed IBKR daily stock/index prefetch now uses the computed bar lookback window (`start_datetime`) instead of a short calendar cap from backtest start.
- Acceptance performance history records were refreshed for ongoing regression tracking.
- Deployment runbook now documents local-timeout fallback and explicit review of local-only commit ranges before release.

### Fixed
- Yahoo helper typo in corporate-actions paths (`get_symbol_actions` / `get_symbols_actions`) that prevented IBKR equity split/dividend enrichment from loading actions.
- Acceptance gate hardening: apply a bounded, case-scoped tolerance override for `ibkr_crypto_acceptance_btc_usd` metric jitter (CI/provider-data drift) to reduce false negatives.
- Router benchmark stats now prefer routed datasource bars for stock benchmarks and only fall back to Yahoo on router fetch failure (removes flaky Yahoo-first behavior in CI).

## 4.4.51 - 2026-02-26

### Added
- Option lifecycle event support in backtesting for option expiration outcomes: `assigned`, `exercised`, and `expired` (in addition to `cash_settled`).
- Regression coverage for equity/ETF physical settlement and index cash settlement paths at expiration.
- Opt-in early-assignment heuristic model for short ITM, physically-settled options (`strategy.parameters`: `option_early_assignment_enabled`, `option_early_assignment_max_dte_days`, `option_early_assignment_max_extrinsic`).

### Changed
- Options expiration behavior now follows broker-style settlement defaults:
  - Equity/ETF options settle physically at expiration (short ITM -> assignment, long ITM -> exercise when account constraints allow).
  - Index options settle to cash at intrinsic value.
- Trade artifacts now preserve option-expiration lifecycle statuses in `trades.csv` / `trades.parquet` and `trade_events` exports so downstream consumers can render assignment/exercise/cash-settlement explicitly.

### Fixed
- ThetaData daily options MTM: prefer snapshot quote marks over stale day marks, and allow forward-fill when snapshot data is unavailable.
- ThetaData backtesting: keep intraday index minute/hour fetch bounds aligned to the simulation timestamp instead of forcing full-window end coverage.
- Long ITM equity option expirations now avoid unrealistic forced delivery when account constraints are not met; these contracts expire unexercised in backtests.
- Acceptance baselines: refresh `aapl_deep_dip_calls` and `leaps_alpha_picks_short` metrics to match current option settlement behavior.

## 4.4.50 - 2026-02-19

### Changed
- Indicators HTML: improve subplot scaling so indicator panels render with sane proportions across mixed plots.
- Indicators export: make HTML export non-fatal so backtests still complete if HTML rendering fails.

### Fixed
- Acceptance baselines: refresh 0DTE backdoor baseline metrics and timing metadata to match current provider data revisions.
- Acceptance CI: allow a bounded queue-fill threshold for `spx_short_straddle_repro` while keeping strict queue-free checks for other ThetaData acceptance cases.

## 4.4.49 - 2026-02-10
### Added
- Backtesting artifacts: add `LUMIBOT_BACKTEST_PARQUET_MODE` with `required` contract mode (fail-fast on parquet export failures) and structured parquet export logs (rows/cols/bytes/duration, coerced columns).

### Changed
- Indicators: always emit `*_indicators.csv` + `*_indicators.parquet`, even when a strategy produced no markers/lines/OHLC (empty indicators = valid artifact).
- Trade events: always emit `*_trade_events.csv` + `*_trade_events.parquet` (empty events = valid artifact).

### Fixed
- Stats: stop embedding raw `Asset` objects in the `positions` stats snapshot; sanitize object-ish stats columns before parquet export to prevent `Conversion failed for column positions with type object`.

## 4.4.48 - 2026-02-10

### Added
- Backtesting artifacts: emit Parquet siblings for `*_indicators.csv`, `*_trades.csv`, `*_stats.csv`, and `*_trade_events.csv` (zstd + PyArrow). CSV remains the compatibility layer.

### Changed
- Tradier: support OAuth payload + access token refresh; add runtime notes for the refresh flow.
- Tests: mark DataBento backtest coverage as `apitest` so the default CI suite stays deterministic without vendor credentials.
- Docs: clarify auto-expiry futures behavior and IBKR crypto roots.

### Fixed
- Data: handle `timeshift=None` in Data bars.
- Futures (auto-expiry): make selection roll-aware and harden IBKR conid negative cache behavior.

## 4.4.47 - 2026-02-07
### Added
- Backtesting: support `BACKTESTING_BUDGET` environment override for strategy backtest cash/budget.

### Changed
- Downloader: rename the downloader queue client module from `thetadata_queue_client` to `data_downloader_queue_client` (provider-agnostic naming).

### Fixed
- IBKR: parse seconds-style timesteps (e.g. `20S`) for history requests where supported.
- IBKR crypto futures: harden continuous futures expiration selection in backtesting.
- Logging: avoid stale env-driven logger levels by re-applying Lumibot logging configuration on each `get_logger()` call (reduces test flakiness when env vars toggle).

## 4.4.46 - 2026-02-04

### Fixed
- Backtesting routing: when `futures`/`future` is configured, default `cont_future` to the same provider so `AssetType.CONT_FUTURE` does not fall back to `default`.
- Backtesting performance: default per-asset fetch throttling (`sleep_time`) to 0 for backtesting data sources (keeps live default throttling unchanged).
- Backtesting performance: bound `get_trading_days()` calendar initialization to the backtest date window to avoid building decades of unused schedules.

## 4.4.45 - 2026-01-30

### Fixed
- Release: include `lumibot/resources/ThetaTerminal.jar` in the PyPI wheel/sdist (required by BotManager and ThetaData setup).
- Backtesting: `BacktestingBroker.process_pending_orders()` now accepts both iterable order buckets and legacy buckets that expose `get_list()`.

## 4.4.44 - 2026-01-30

### Added
- Charting: `Strategy.add_ohlc()` and `Strategy.get_ohlc_df()` for exporting OHLC (candlestick) indicator series.
- Indicators: `plot_indicators()` now supports OHLC series in `*_indicators.html` and exports `type=ohlc` rows in `*_indicators.csv`.
- Docs: add seconds-level backtesting guidance and expand seconds-mode notes.

### Changed
- Charting: `Strategy.add_line()` now returns the appended dict (consistent with other chart helpers).
- Docs: recommend `add_ohlc()` for plotting price bars and `add_line()` for single-value indicators.

### Fixed
- Release: correct PyPI packaging so `lumibot==4.4.44` includes `Strategy.add_ohlc()` (the published `4.4.43` wheel was missing it).

## 4.4.43 - 2026-01-30

**NOTE:** The PyPI `lumibot==4.4.43` artifact was published from an older commit and does **not** include the changes
listed below. Upgrade to `lumibot==4.4.44`.

### Added
- Charting: `Strategy.add_ohlc()` and `Strategy.get_ohlc_df()` for exporting OHLC (candlestick) indicator series.
- Indicators: `plot_indicators()` now supports OHLC series in `*_indicators.html` and exports `type=ohlc` rows in `*_indicators.csv`.
- Docs: add seconds-level backtesting guidance and expand seconds-mode notes.

### Changed
- Charting: `Strategy.add_line()` now returns the appended dict (consistent with other chart helpers).
- Docs: recommend `add_ohlc()` for plotting price bars and `add_line()` for single-value indicators.

### Fixed
- Backtest executor safe-sleep overload now applies only in backtests and uses real sleep outside backtesting.

## 4.4.42 - 2026-01-30

**NOTE:** The PyPI `lumibot==4.4.42` artifact was published from an older commit and does **not** include the changes
listed below. Upgrade to `lumibot==4.4.43`.

### Added
- Charting: `Strategy.add_ohlc()` and `Strategy.get_ohlc_df()` for exporting OHLC (candlestick) indicator series.
- Indicators: `plot_indicators()` now supports OHLC series in `*_indicators.html` and exports `type=ohlc` rows in `*_indicators.csv`.
- Docs: add seconds-level backtesting guidance and expand seconds-mode notes.

### Changed
- Charting: `Strategy.add_line()` now returns the appended dict (consistent with other chart helpers).
- Docs: recommend `add_ohlc()` for plotting price bars and `add_line()` for single-value indicators.

### Fixed
- Backtest executor safe-sleep overload now applies only in backtests and uses real sleep outside backtesting.

## 4.4.41 - 2026-01-28

### Added
- Tests: add regression coverage for futures calendar spreads (same root symbol, different expirations) to prevent margin/PnL ledger collisions.
- Docs: add investigation notes for ThetaData stale-loop behavior and futures “ghost PnL” equity spikes.

### Changed
- Backtesting helpers: cache trading calendar schedules by year and slice to the requested window to reduce repeated schedule computations.
- ThetaData: avoid eager debug string building in hot paths unless debug logging is enabled.

### Fixed
- ThetaData backtesting: normalize legacy/externally-warmed `prefetch_complete` metadata before cache validation to prevent per-bar STALE/REFRESH thrash.
- ThetaData backtesting (day): treat `tail_missing_permanent=True` as satisfying end-coverage validation to prevent per-bar STALE→REFRESH loops on warm caches.
- Backtesting futures: include expiration in futures margin/PnL ledger keys so calendar spreads (same root, different expiries) don't incorrectly net margin/realized PnL, preventing “ghost PnL” equity spikes.

## 4.4.40 - 2026-01-27

### Added
- ThetaData backtesting: coverage-based `prefetch_complete` computation + tests to prevent per-bar STALE/REFRESH thrash when cached datasets are incomplete.

### Changed
- Yahoo helper: when S3 backtest cache is enabled, hydrate cached pickles before falling back to live Yahoo fetches; upload pickles to the cache on write.

### Fixed
- ThetaData EOD: enforce the provider's 365-day window limit per request and keep progress tracking consistent with chunked downloads.

## 4.4.39 - 2026-01-27

### Added

### Changed

### Fixed
- Backtesting router (IBKR futures/cont_future/crypto): prefetch full backtest window once per series and slice from memory to avoid per-iteration history fetches (major warm-cache speedup).
- Indicators: prevent `plot_indicators()` hovertext generation from crashing when `detail_text` is missing/NaN/NA (e.g., mixed indicator points with and without `detail_text`).

## 4.4.38 - 2026-01-26

### Added
- IBKR futures: automatic exchange resolution for futures and continuous futures (via downloader secdef search) with persisted root→exchange cache.
- IBKR futures: regression/unit coverage for exchange routing, per-call exchange overrides, and conid registry bulk updates.

### Changed
- Backtesting router: accept `futures`/`cont_futures` route-key aliases for convenience (maps to `future`/`cont_future`).

### Fixed
- IBKR futures: honor call-time `exchange=` overrides consistently for `get_historical_prices`, `get_last_price`, and `get_quote` (live + backtesting), and include exchange in cache keys to avoid cross-exchange contamination.
- IBKR futures conid registry: bulk-ingest `trsrv/futures` responses and harden S3 persistence with merge-before-upload retry to avoid lost updates under concurrent backtests.
- Continuous futures: add roll rules for COMEX micro gold (`MGC`) and NYMEX crude oil (`CL`/`MCL`) and fix monthly roll selection to avoid hanging on already-rolled contract months.

## 4.4.37 - 2026-01-24

Deploy marker: `174875a8` ("chore: start 4.4.37")

### Added

### Changed

### Fixed
- Backtesting: support `timestep="hour"` in pandas-backed history requests (`Data.get_bars()`), used by routed backtesting (e.g., IBKR futures/crypto).
- ThetaData backtesting: proxy missing NDX underlying/index bars/quotes via scaled `QQQ` so NDX options strategies have a usable underlying series.
- ThetaData (downloader): normalize v3 row-style and nested option-history payloads so option quotes/chains parse correctly and caches hydrate instead of looping.
- ThetaData: stop incorrectly scaling legitimate high strikes (e.g., NDX ~ 18,000) during chain-building; only de-scale clearly thousandths-encoded payloads.
- Backtesting progress: fix progress-bar throttling keying for non-terminal sinks (prevents intermittent missing output under test runners/log capture).
- Backtesting stats: fix `cagr()`/`volatility()` crash during end-of-run stats generation when returns index uses non-nanosecond datetime dtypes (e.g., `datetime64[us]`/`datetime64[s]`).

## 4.4.36 - 2026-01-24

### Changed
- IBKR futures backtesting: accelerate intraday resampling paths to avoid repeated per-iteration recomputation for timesteps like 5minute/15minute/30minute.

### Fixed
- ThetaData EOD: treat all-zero OHLC rows as missing placeholders to prevent one-day portfolio valuation cliffs.

## 4.4.35 - 2026-01-19

### Changed
- IBKR futures backtesting: cut downloader roundtrips by caching history windows across iterations and preferring native bar sizes (e.g., 15-min) when available.

## 4.4.34 - 2026-01-19

### Added
- IBKR futures: add acceptance backtest strategy covering market/limit/stop/stop-limit/trailing/smart-limit and OCO/OTO/bracket semantics.
- IBKR futures: add parity/apitest helpers + scripts to compare IBKR runs against stored DataBento artifact baselines.
- Docs: add IBKR futures backtesting notes and DataBento parity guidance.

### Changed
- IBKR futures backtesting: interpret `get_last_price(dt)` as the last completed bar close (avoid lookahead bias).
- Continuous futures (IBKR): stitch rolled segments with a 1-minute overlap and deterministic de-duplication.
- US futures gap handling (IBKR): replace flaky calendar logic with a simple rule-based “closed interval” detector to reduce repeated downloader fetches.

## 4.4.33 - 2026-01-12

### Fixed
- SMART_LIMIT (live): avoid scanning full tracked order history in the background loop by using the broker’s active-order fast path, preventing high RSS growth in accounts with large historical order lists.
- Backtesting (router): make dataset lookup timestep-aware so minute requests don’t accidentally resolve to daily Data objects, and routed crypto assets passed as `(base, quote)` work reliably.
- Backtesting (router): refactor multi-provider routing to a provider registry + adapters (no hard-coded branching), add `alpaca`/`ccxt` support, and allow CCXT exchange-id aliases like `coinbase`/`kraken` (case/sep-insensitive).
- IBKR (crypto): normalize daily timestep handling (`day`/`1d`/`1day`) so crypto daily bars consistently use the derived-daily path.
- ThetaData: prevent acceptance backtests from hitting the downloader queue by enforcing CI-only warm-cache guardrails consistently (local runs behave like GitHub CI).
- ThetaData: treat **session close** as “complete coverage” for index minute OHLC to avoid perpetual STALE→REFRESH loops when backtest end dates are represented as midnight.
- Backtest cache (S3): speed up warm-cache hydration by streaming small objects via `get_object` instead of `download_file` transfer manager overhead.

## 4.4.32 - 2026-01-10

### Added
- Runtime telemetry: lightweight memory/health JSON lines (`LUMIBOT_TELEMETRY ...`) for diagnosing OOMs in long-running live workers.
- Broker API smoke apitests: basic Alpaca and Tradier connectivity + order lifecycle checks (paper/live as available).

### Fixed
- Live (Tradier): treat `submitted/open/new` as equivalent to reduce repeated NEW events under polling; bound live trade-event history to avoid unbounded memory growth in long-running workers.
- Live (Tradier): avoid heavy DataFrame copy chains when cleaning orders; skip ingesting large historical *closed* order lists on the first poll to prevent startup memory spikes in accounts with long histories.

## 4.4.31 - 2026-01-09

Deploy marker: `d5c6b730` ("deploy 4.4.31")

### Added
- SMART_LIMIT: live matrix apitests + runner scripts; expanded unit coverage for edge cases.
- Investigations/docs: production endpoint breakdown notes and an expanded backtesting performance playbook.
- ThetaData: per-asset download progress reporting for option-chain strike scans (exposed via `download_status`).

### Changed
- Acceptance backtests now run in CI (no longer marked `apitest`); baselines were refreshed for LEAPS + MELI; CI caps were raised for long full-year strategies due to runner variability.
- CI policy: use pytest markers (not env vars) for opt-in/slow tests; some slow ThetaData backtest tests were made opt-in, then re-enabled once bounded.
- Backtests under pytest no longer auto-open HTML artifacts (plots/indicators/tearsheets) in a browser.
- Strategy collaboration workflow: clarified “shared version branch” conventions.

### Fixed
- ThetaData: reduced option-chain fanout and improved warm-cache parity (reuse chain cache under constraints; prefetch strikes only for head+tail expirations when unconstrained; bounded intraday chain defaults).
- ThetaData: improved intraday cache coverage and corrected daily option MTM behavior.
- Polygon: reduced split-cache rate limit thrash.
- SMART_LIMIT: hardened behavior for quote/stream failures.
- Backtesting progress: improved per-asset `download_status` for clearer “what is downloading” diagnostics.

### Removed
- ⚠️ Removed ThetaData chain default-horizon env vars (`THETADATA_CHAIN_DEFAULT_MAX_DAYS_OUT*`). Chain default horizons are now fixed and covered by tests.
- Removed the short-lived `LUMIBOT_DISABLE_UI` env var (use `SHOW_PLOT/SHOW_INDICATORS/SHOW_TEARSHEET` + pytest non-interactive behavior instead).

## 4.4.30 - 2026-01-06

Version bump marker: `76b31467` ("Docs/tests: normalize artifacts + bump version")

### Added
- Backtesting performance playbook and production/local parity notes.
- `LUMIBOT_DISABLE_DOTENV` to disable recursive `.env` scanning in prod-like runs.

### Fixed
- ThetaData: filtered intraday parquet loads to reduce memory footprint; daily option MTM fixes.

## 4.4.29 - 2026-01-06

Deploy marker: `b8c6a839` ("deploy 4.4.29")

### Fixed
- Prevent production backtests from OOM-like hard exits (`ERROR_CODE_CRASH`) when refreshing multi-year intraday ThetaData caches by avoiding deep copies during cache load/write and trimming non-option intraday frames in-memory.

## 4.4.28 - 2026-01-05

### Added
- Production backtest runner script (`scripts/run_backtest_prod.py`) plus investigation docs for NVDA/SPX accuracy, parity, and startup latency.

### Fixed
- ThetaData missing-day detection for intraday caches across UTC midnights (prevents “every other trading day missing” forward-fill storms).
- Backtesting: improved intraday fills and cache end handling; deterministic drift ordering for rebalances.

## 4.4.27 - 2026-01-05

### Fixed
- Reduced peak memory usage for ThetaData backtests and tear sheet generation to avoid OOM crashes in production.

## 4.4.26 - 2026-01-05

### Changed
- ThetaData: cache snapshot quotes per session and fetch full-session option quote snapshots to reduce downloader fanout.

### Fixed
- Clamp future backtest end dates instead of failing.

## 4.4.25 - 2026-01-04

Deploy marker: `b7f83088` ("Deploy 4.4.25")

### Added
- Public documentation page for environment variables (`docsrc/environment_variables.rst`) plus engineering notes (`docs/ENV_VARS.md`).
- Backtest audit telemetry can be preserved in a separate `*_trade_events.csv` artifact (see `LUMIBOT_BACKTEST_AUDIT`).
- Investigation docs for ThetaData corporate actions and performance.

### Changed
- ThetaData option chain defaults are now bounded to reduce cold-cache request fanout (configurable via `THETADATA_CHAIN_DEFAULT_MAX_DAYS_OUT*`).

### Fixed
- OptionsHelper delta-to-strike selection fast path to prevent per-strike quote storms (SPX Copy2/Copy3 slowness).
- Prevent backtest tear sheet generation from crashing on degenerate/flat returns (NVDA end-of-run failures).
- Reduce ThetaData corporate action request thrash via memoization/negative caching.
- Normalize ThetaData intraday bars for corporate actions in backtests so option strikes and underlying prices stay in the same split-adjusted space (NVDA split issues).
- Improve ThetaData snapshot quote selection near the session open to avoid missing NBBO due to end-of-minute timestamps.

## 4.3.6 - 2024-11-16

- Fixed ThetaData EOD corrections by fetching a real 09:30–09:31 minute window for each trading day, preventing zero-length requests and the resulting terminal hangs.
- Logged the active downloader base URL whenever remote mode is enabled to make it obvious in backtest logs which data path is being used.
- Added regression tests covering the custom session window override plus the fallback path when Theta rejects an invalid minute range.
