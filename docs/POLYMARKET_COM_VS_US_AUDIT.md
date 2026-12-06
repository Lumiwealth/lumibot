# Polymarket.com vs Polymarket.us Audit and Engineering Scope

> Audit of LumiBot's existing Polymarket.com CLOB adapter and engineering specification for supporting regulated Polymarket.us trading.

**Last Updated:** 2026-12-06
**Status:** Audit complete; Polymarket.us implementation scoped (not yet implemented)
**Audience:** LumiBot maintainers, broker-adapter engineers, and AI agents

---

## Overview

LumiBot currently ships `Polymarket` (`lumibot/brokers/polymarket.py`), `PolymarketData` (`lumibot/data_sources/polymarket_data.py`), and `PolymarketBacktesting` (`lumibot/backtesting/polymarket_backtesting.py`). These components target **Polymarket.com** (the international Polygon blockchain Central Limit Order Book).

**Polymarket.us** is a completely separate, CFTC-regulated Designated Contract Market (DCM) for US traders holding USD fiat balances. It uses different hosts, different cryptography (Ed25519 API keys instead of Ethereum EIP-712 wallets), a different asset identity model (`marketSlug` + directional `intent` instead of ERC-1155 CLOB `token_id`), a different Python SDK (`polymarket-us` instead of `py-clob-client-v2`), and supports native order modification and sandbox testing.

This document records:
1. Findings from our code audit of `Polymarket` and `PolymarketData` on `.com` (including bugs found and fixed during conformance certification).
2. Exact wire, auth, asset, and execution differences between `polymarket.com` and `polymarket.us`.
3. Recommended LumiBot engineering architecture for adding `PolymarketUS` cleanly without breaking `.com`.

---

## 1. Audit of Existing `polymarket.com` Implementation

### What Works Cleanly Today
- **Explicit capability declaration (`ORDER_SUPPORT`):** `market` and `limit` are `ORDER_NATIVE`; `stop`, `stop_limit`, `trailing_stop`, `bracket`, `oto`, `oco`, `trailing_leg`, `stop_limit_leg` are `ORDER_UNSUPPORTED` with clear user-facing reasons; `smart_limit` is `ORDER_SIMULATED` in strategy mode and excluded in `single_trade` mode.
- **Credential redaction:** `PolymarketCredentialStore.redacted_config()` redacts every key in `POLYMARKET_SECRET_KEYS` (both raw and `POLYMARKET_`-prefixed).
- **Market and contract discovery (`PolymarketData`):** `search_markets`, `get_event`, `resolve_market`, `resolve_contract`, `get_market_metadata`, `get_market_rules`, `get_resolution_status`, `get_order_book`, `get_quote`, `get_midpoint`, `get_spread`, `get_historical_prices`, `calculate_market_price`, and WebSocket quote/tick-size updates (`apply_market_event`) all pass deterministic unit tests.
- **Asymmetric BUY/SELL and safety guards:**
  - Market BUY requires `custom_params["amount"]` in USD notional and enforces `POLYMARKET_MAX_MARKET_ORDER_NOTIONAL` (default `$5`).
  - Market SELL uses shares and synchronizes conditional-token allowances (`AssetType.CONDITIONAL`).
  - Limit orders validate price alignment against `/tick-size` (`0.1`, `0.01`, `0.001`, `0.0001`), support `GTC`, `GTD` (requiring explicit expiration), `post_only`, and batch limit submission up to 15 orders.
  - Platform-specific errors (deposit-wallet/maker-address mismatch, insufficient balance/allowance, crossing post-only orders) are translated into actionable `LumibotBrokerAPIError` diagnostics.
- **Backtesting (`PolymarketBacktesting`):** Preserves sub-cent prediction prices in `(0, 1)`, validates tick size and min order size, honors market close, and settles resolved markets to `1.0` or `0.0`.

### Gaps Found and Fixed During This Audit (2026-12-06)
Running `Polymarket` through the new shared broker conformance suite (`tests/broker_conformance/`) uncovered three real defects on `.com`, all now fixed and covered by regression tests:

1. **Submitted orders were not registered in broker trackers (`lumibot/brokers/polymarket.py`):**
   - Previously, `_submit_market_order`, `_submit_limit_order`, and `_submit_batch_orders` returned a newly parsed `Order` without registering it in `_unprocessed_orders` / `_filled_orders` or setting `_local_order_ownership = True`. As a result, `broker.get_tracked_order(submitted.identifier)` returned `None`, and base `Broker._on_filled_order` ownership checks could classify locally submitted fills as foreign.
   - **Fix:** Added `_track_submitted_order()` to register submitted orders in the appropriate tracker bucket with `_local_order_ownership = True` while preserving immediate `FILLED` vs `OPEN` statuses.
2. **Partial-fill cumulative quantity (`size_matched`) was dropped in `_parse_broker_order` (`lumibot/brokers/polymarket.py`):**
   - Previously, `_parse_broker_order` only inspected `matched_size` when total `quantity` was missing and never populated `order.filled_quantity` from CLOB `size_matched` / `matched_size`. Consequently, `_apply_direct_order_observation()` could not reconcile incremental partial fills.
   - **Fix:** Populated `order.filled_quantity` from `size_matched` / `sizeMatched` / `matched_size` / `matchedSize` whenever present.
3. **Hardcoded Data API host in `_data_api_get` (`lumibot/brokers/polymarket.py`):**
   - Previously, `_data_api_get` hardcoded `https://data-api.polymarket.com/` instead of honoring `self.data_source.data_api_url` or `config["DATA_API_URL"]`.
   - **Fix:** Resolved the base URL from `self.data_source.data_api_url` / `config["DATA_API_URL"]` with fallback to `PolymarketData.DATA_API_URL`.

### Remaining `.com` Limitations to Keep Documented
- **No native order modification:** Polymarket.com CLOB requires cancel-replace (`_modify_order` raises `NotImplementedError`).
- **No fake-money paper trading environment:** Staging hosts are not treated as a full paper environment; backtesting (`PolymarketBacktesting`) and offline conformance fakes cover non-live testing.
- **Deposit-wallet onboarding friction:** Magic/proxy accounts require the deposit-wallet setup flow (`POLYMARKET_SIGNATURE_TYPE=3`, relayer/builder setup, ERC-20/ERC-1155 allowances) before live orders succeed.

---

## 2. Side-by-Side Technical Comparison: `polymarket.com` vs `polymarket.us`

| Dimension | `polymarket.com` (International CLOB) | `polymarket.us` (Regulated US DCM) |
| --- | --- | --- |
| **Regulatory & Collateral Model** | International decentralized CLOB on Polygon (chain ID `137`), ERC-20 `pUSD`/`USDC` + ERC-1155 conditional tokens | CFTC-regulated US Designated Contract Market (DCM), KYC-verified USD fiat accounts, no on-chain wallet or token allowances |
| **Public Market Data Base URL** | `https://gamma-api.polymarket.com` (discovery) + `https://clob.polymarket.com` (books, prices, ticks) + `https://data-api.polymarket.com` (positions, trades, OI) | `https://gateway.polymarket.us` (unauthenticated discovery, events, markets, order books, BBO, price history, settlements) |
| **Private Trading Base URL** | `https://clob.polymarket.com` | `https://api.polymarket.us` (authenticated orders, balances, portfolio positions) |
| **WebSocket Endpoints** | `wss://ws-subscriptions-clob.polymarket.com/ws/market` and `/ws/user` | `wss://api.polymarket.us/v1/ws/markets` and `wss://api.polymarket.us/v1/ws/private` |
| **Authentication Scheme** | Dual layer: L1 Ethereum wallet EIP-712 order signing (`POLYMARKET_PRIVATE_KEY`, `SIGNATURE_TYPE`) + L2 HMAC-SHA256 CLOB API key/secret/passphrase | Single API-key layer: Developer Portal Key ID (UUID) + Base64-encoded **Ed25519** private key (`polymarket.us/developer`) |
| **Request Signing Format** | EIP-712 typed-data signature embedded in each signed order + L2 HMAC headers | Per-request HTTP headers: `X-PM-Access-Key` (Key ID), `X-PM-Timestamp` (Unix epoch ms, 30s replay window), `X-PM-Signature` = `base64(ed25519_sign(timestamp_ms + HTTP_METHOD + request_path))` |
| **Official Python SDK** | `py-clob-client-v2` (`ClobClient`) | `polymarket-us` (`polymarket-us-python`: `PolymarketUS`, `AsyncPolymarketUS`) |
| **Contract / Asset Identity** | Per-outcome numeric ERC-1155 `token_id` (Yes and No are distinct token IDs with separate books) | Single `marketSlug` + explicit outcome/side `intent` (`ORDER_INTENT_BUY_LONG`, `ORDER_INTENT_SELL_LONG`, `ORDER_INTENT_BUY_SHORT`, `ORDER_INTENT_SELL_SHORT`) |
| **Order Payload Format** | Signed EIP-712 order (`token_id`, `price`, `size`/`amount`, `side`, `expiration`, `post_only`, `tick_size`, `neg_risk`) | JSON REST body (`POST /v1/orders` / v2 endpoints): `marketSlug`, `intent`, `type` (`ORDER_TYPE_LIMIT` / market), `price: {"value": "0.55", "currency": "USD"}`, integer `quantity`, `tif` (`TIME_IN_FORCE_GOOD_TILL_CANCEL`, etc.) |
| **Native Order Modify** | **No** (cancel-replace only) | **Yes** (`POST /v2/order/{orderId}/modify` / `orders.modify()` + `orders.modify_many()`) |
| **Batch Operations** | Batch limit post (up to 15) + multi-cancel | `orders.create_many()`, `orders.cancel_many()`, `orders.modify_many()` |
| **Balances & Positions Source** | On-chain/CLOB `get_balance_allowance` (6-decimal USDC scaling) + `data-api.polymarket.com/positions` | Direct authenticated fiat USD balances & positions from `api.polymarket.us` |
| **Sandbox / Paper Environment** | None officially supported as paper | Sandbox environment supported by `polymarket-us` SDK (subject to compliance/developer onboarding) |

---

## 3. Recommended Engineering Scope for `polymarket.us`

### Architectural Decision: Dedicated Sibling Adapter (`PolymarketUS`), Not a Mode Flag on `Polymarket`

Do **not** branch `lumibot/brokers/polymarket.py` with `if is_us:` conditionals. The two venues share zero authentication code, zero SDK dependencies, different base URLs, different asset identifiers (`token_id` vs `marketSlug` + `outcome`), different balance units (6-decimal ERC-20 vs USD fiat), and different order mutation capabilities (no modify vs native modify). Branching one class would risk breaking `.com` deposit-wallet/allowance behavior and violate single-responsibility boundaries.

Instead, build dedicated sibling modules sharing only small, pure prediction-contract utilities (such as `(0, 1)` price/tick validation):

1. **`lumibot/tools/polymarket_us_auth.py` (or direct `polymarket-us` SDK wrapper):**
   - Pure Ed25519 request signer (`X-PM-Access-Key`, `X-PM-Timestamp`, `X-PM-Signature`) supporting both direct `httpx` transport and injectable `polymarket-us` SDK client.
   - Explicit config & env vars:
     - `POLYMARKET_US_KEY_ID` (UUID)
     - `POLYMARKET_US_SECRET_KEY` (Base64 Ed25519 private key, redacted everywhere)
     - `POLYMARKET_US_ENVIRONMENT` (`"production"` or `"sandbox"`, default `"sandbox"` or explicit required flag)
   - Never reuse `POLYMARKET_PRIVATE_KEY` or Polygon wallet env vars.

2. **`lumibot/data_sources/polymarket_us_data.py` (`PolymarketUSData`):**
   - Targets `https://gateway.polymarket.us` (public read-only, zero keys required).
   - Resolves `Asset(symbol="<marketSlug>", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes" | "no")` (note `Asset` already supports `outcome` for prediction contracts, as used by Webull event contracts!).
   - Implements `search_markets`, `get_event`, `get_market_metadata`, `get_market_rules`, `get_resolution_status`, `get_order_book`, `get_quote`, `get_last_price`, `get_historical_prices`, and market WebSocket streaming (`wss://api.polymarket.us/v1/ws/markets`).

3. **`lumibot/brokers/polymarket_us.py` (`PolymarketUS`):**
   - `NAME = "PolymarketUS"`, selected via `TRADING_BROKER=polymarket_us`.
   - `ORDER_SUPPORT`: declare exact native capabilities verified against live sandbox docs (`market` / `limit` native; `stop` / `stop_limit` / `trailing_stop` / `bracket` / `oto` / `oco` unsupported unless verified natively on `api.polymarket.us`).
   - Maps `(order.side, order.asset.outcome)` cleanly to Polymarket US `intent`:
     - `BUY` + `outcome="yes"` -> `ORDER_INTENT_BUY_LONG`
     - `SELL` + `outcome="yes"` -> `ORDER_INTENT_SELL_LONG`
     - `BUY` + `outcome="no"` -> `ORDER_INTENT_BUY_SHORT`
     - `SELL` + `outcome="no"` -> `ORDER_INTENT_SELL_SHORT`
     - Refuse orders missing an explicit `"yes"` / `"no"` outcome before sending any request.
   - Formats `price` as `{"value": "<decimal_string>", "currency": "USD"}` aligned to market tick size, with integer contract quantities.
   - Implements native `_modify_order(order, limit_price=..., quantity=...)` against `POST /v2/order/{orderId}/modify` (and tracks any replacement ID if issued).
   - Implements private WebSocket (`wss://api.polymarket.us/v1/ws/private`) with HTTP polling fallback feeding `Broker._reconcile_cumulative_execution` and `Broker._apply_direct_order_observation`.
   - Implements `_order_checkpoint_account_identity()` scoped to key ID + environment (`sandbox` vs `production`).

4. **Testing & Certification Gate (Mandatory Before Shipping `PolymarketUS`):**
   - Register `PolymarketUSConformanceAdapter` in `tests/broker_conformance/adapters/__init__.py` and pass all 9 conformance invariants offline.
   - Add `tests/test_polymarket_us_auth_unit.py` verifying canonical Ed25519 signature vectors (`timestamp_ms + METHOD + path`), 30-second replay timestamp formatting, and strict secret redaction.
   - Add `tests/test_polymarket_us_broker_unit.py` & `tests/test_polymarket_us_data_unit.py` covering intent mapping, USD price formatting, native modify, partial-fill reconciliation, and error classification.
   - Add `@pytest.mark.apitest` sandbox smoke test (`tests/test_polymarket_us_apitest.py`) gated on `POLYMARKET_US_KEY_ID` + `POLYMARKET_US_SECRET_KEY` + `POLYMARKET_US_ENVIRONMENT=sandbox`.
   - Document `docsrc/brokers.polymarket_us.rst`, update `docsrc/brokers.prediction_markets.rst`, `docsrc/brokers.order_support.rst`, and `docsrc/environment_variables.rst`.

### Pre-Implementation Verification Prerequisite
Before writing `PolymarketUS` production code, verify two live sandbox details directly against `docs.polymarket.us` / sandbox responses (since Polymarket US has both `/v1` and `/v2` order routes in active evolution):
1. Exact canonical REST paths (`POST /v1/orders` vs `POST /v2/order`, cancel method/path, modify path) and whether `polymarket-us` PyPI package pins them cleanly.
2. Exact signature path rule when query strings are present (whether query parameters are included or excluded from the Ed25519 signed path string).
