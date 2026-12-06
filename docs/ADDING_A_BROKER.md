# Adding a Broker to LumiBot

> Canonical engineering architecture guide for implementing, testing, certifying, and documenting a new LumiBot broker adapter.

**Last Updated:** 2026-12-06
**Status:** Active canonical architecture standard
**Audience:** LumiBot contributors, broker-adapter engineers, and AI agents

---

## Overview

A LumiBot broker adapter is the sole owner of provider-specific trading API behavior: request construction, authentication, token lifecycle, precision/tick enforcement, order and fill normalization, position sign conventions, stream reconciliation, and provider error classification.

Public strategy code (`Strategy`, `Order`, `Position`, `Asset`) must remain completely provider-generic. Never leak venue-specific payloads, raw SDK exceptions, or downstream platform internals into LumiBot's public contracts.

Before a new broker adapter is considered complete, it MUST:

1. Subclass `lumibot.brokers.broker.Broker` cleanly and implement every required abstract method.
2. Declare an explicit, JSON-serializable `ORDER_SUPPORT` (and `ORDER_SUPPORT_BY_ASSET` where asset constraints differ) matching its real request builder.
3. Pass the entire shared offline conformance suite (`tests/broker_conformance/`) across all 9 invariants.
4. Ship dedicated offline unit tests covering venue-specific edge cases (options/multileg validation, rounding/precision, auth errors, partial fills, rate limits).
5. Include opt-in `@pytest.mark.apitest` paper/sandbox smoke coverage where a venue offers a safe non-production environment.
6. Document required configuration, environment variables, and order semantics in both `docs/` (engineering) and `docsrc/` (public Sphinx docs).

---

## 1. Repository Layout and Class Structure

Place each new broker in its dedicated module pair:

| Layer | Location | Responsibility |
| --- | --- | --- |
| Broker adapter | `lumibot/brokers/<broker>.py` | Orders, positions, balances, stream/polling reconciliation, `ORDER_SUPPORT` |
| Data source | `lumibot/data_sources/<broker>_data.py` | Quotes, bars/history, option chains, contract/market metadata |
| Low-level client / helpers (optional) | `lumibot/tools/<broker>_helpers.py` | Request signing, HTTP transport, retry/rate-limit policy, numeric parsers |
| Conformance adapter | `tests/broker_conformance/adapters/<broker>.py` | Realistic offline HTTP/SDK transport fake registered in `REGISTERED_ADAPTERS` |
| Unit tests | `tests/test_<broker>_*.py` | Offline unit and regression tests (zero live network) |
| Live/paper API smoke | `tests/test_<broker>_apitest.py` | `@pytest.mark.apitest` live/sandbox verification (off in normal CI) |
| Public docs | `docsrc/brokers.<broker>.rst` | User-facing setup, env vars, supported order types, FAQ |

### Minimal Broker Class Skeleton

```python
from __future__ import annotations

from lumibot.brokers.broker import (
    Broker,
    LumibotBrokerAPIError,
    ORDER_NATIVE,
    ORDER_UNSUPPORTED,
    OrderSubmissionUncertain,
)
from lumibot.entities import Asset, Order, Position
from lumibot.trading_builtins import PollingStream


class MyVenue(Broker):
    """LumiBot broker adapter for MyVenue."""

    NAME = "MyVenue"

    # Optional: require a verified execution price before closing an order locally
    # via _apply_direct_order_observation(). Recommended for all new brokers.
    _REQUIRE_EXECUTION_PRICE_ON_OBSERVATION = True

    ORDER_SUPPORT = {
        "market": ORDER_NATIVE,
        "limit": ORDER_NATIVE,
        "stop": ORDER_NATIVE,
        "stop_limit": ORDER_NATIVE,
        "trailing_stop": (
            ORDER_UNSUPPORTED,
            "Trailing stop orders are not supported by MyVenue. Use a stop or stop-limit order instead.",
        ),
        "bracket": ORDER_NATIVE,
        "oto": ORDER_NATIVE,
        "oco": ORDER_NATIVE,
        "trailing_leg": (
            ORDER_UNSUPPORTED,
            "Trailing stop legs are not supported by MyVenue.",
        ),
        "stop_limit_leg": ORDER_NATIVE,
    }

    def __init__(
        self,
        config: dict | None = None,
        data_source=None,
        connect_stream: bool = True,
        *,
        trading_client=None,
        start_orders_thread: bool = True,
        **kwargs,
    ):
        self._config = dict(config or {})
        self._validate_config()
        self._client = trading_client
        # Never perform network authentication in __init__ unless explicitly requested
        # (or allow injecting trading_client for deterministic offline tests).
        super().__init__(
            name=self.NAME,
            connect_stream=connect_stream,
            data_source=data_source or MyVenueData(self._config),
            config=self._config,
            start_orders_thread=start_orders_thread,
            **kwargs,
        )
```

### Required Abstract Methods on `Broker`

Every concrete `Broker` subclass MUST implement:

| Method | Contract |
| --- | --- |
| `_get_balances_at_broker(quote_asset, strategy)` | Return `(cash, positions_value, portfolio_value)` as finite numbers (`float`/`Decimal`). Never fabricate `0.0` on a failed read: raise `LumibotBrokerAPIError` or return `None` so cached values stay intact. |
| `_pull_positions(strategy)` | Return `list[Position]` normalized with `self._strategy_name_from_input(strategy)`. Short positions MUST carry negative quantity. Raise or flag degraded refresh on transport failure so stale-position pruning never wipes holdings. |
| `_pull_position(strategy, asset)` | Return matching `Position` or `None`. Match normalized asset identity cleanly (including dated futures / option contracts). |
| `_submit_order(order)` | Validate asset, precision, and order terms BEFORE sending. Assign `order.identifier`, register in broker trackers with `_local_order_ownership = True`, and return the `Order`. |
| `_submit_orders(orders, is_multileg=False, ...)` | Override ONLY if the venue supports true **atomic** multi-leg packages. If not overridden, base `Broker.submit_orders` fails closed with `NotImplementedError` on `is_multileg=True` (never fall back to legging in one leg at a time!). |
| `cancel_order(order)` | ALWAYS send the cancel request to the venue when `order.identifier` exists. NEVER no-op because local status is `CANCELLING`, `CANCELED`, or `FILLED`. |
| `_modify_order(order, limit_price=None, stop_price=None, *, quantity=None)` | Match `Broker.modify_order()`'s keyword signature (`limit_price`, `stop_price`, optional `quantity`). If the venue issues a new order ID on replace, update `order.identifier` (and record `previous_identifiers`). If unsupported, raise `NotImplementedError`. |
| `_pull_broker_all_orders()` | Return raw venue order payloads (paginating cursors defensively against repeated-cursor loops). |
| `_pull_broker_order(identifier)` | Fetch a single order by broker ID for exact-order reconciliation. |
| `_parse_broker_order(response, strategy_name, strategy_object=None)` | Normalize raw broker dict/model into a LumiBot `Order` with `identifier`, `status`, `order_type`, `side`, `quantity`, `filled_quantity`, `avg_fill_price`, `limit_price`/`stop_price`/`stop_limit_price`, `broker_create_date`, `broker_update_date`, and `order.update_raw(response)`. |
| `_get_stream_object()` | Return a `PollingStream(interval)` or `CustomStream` subclass. |
| `_register_stream_events()` | Wire `POLL_EVENT` and lifecycle handlers (`NEW_ORDER`, `FILLED_ORDER`, `PARTIALLY_FILLED_ORDER`, `CANCELED_ORDER`, `ERROR_ORDER`). |
| `_run_stream()` | Call `self._stream_established()` before blocking on `self.stream._run()`. |
| `get_historical_account_value()` | Return dated account equity DataFrames or raise `NotImplementedError` / return `{}` when unavailable. |
| `_order_checkpoint_account_identity()` | Return a stable dict identifying the account and environment (e.g., `{"account_id": ..., "environment": "paper" | "live"}`) so restart checkpoints can never cross accounts. |

---

## 2. Declaring `ORDER_SUPPORT` and `order_capabilities()`

LumiBot exposes pure, zero-network, JSON-serializable capabilities via `BrokerClass.order_capabilities(execution_mode="strategy" | "single_trade")`.

Rules for `ORDER_SUPPORT`:

1. **Always declare `ORDER_SUPPORT` explicitly.** Leaving `ORDER_SUPPORT = None` emits `"unknown"` for every order type and disables base-class fail-closed refusal in `Broker.submit_order()`.
2. **Every key must be explicit:** `market`, `limit`, `stop`, `stop_limit`, `trailing_stop`, `bracket`, `oto`, `oco`, `trailing_leg`, `stop_limit_leg`, plus optional `advanced_entry_types` (e.g. `{"market", "limit"}`).
3. **Use `(ORDER_UNSUPPORTED, "<plain actionable reason>")`** for unsupported features. The reason must say `"not supported"` and tell the user what to use instead.
4. **Distinguish `ORDER_NATIVE` vs `ORDER_SIMULATED`:**
   - `ORDER_NATIVE`: held on the venue even if the LumiBot process stops.
   - `ORDER_SIMULATED`: managed locally while the strategy runs (e.g. `smart_limit`, or locally simulated brackets on futures venues without native brackets). `single_trade` mode automatically excludes every `ORDER_SIMULATED` feature.
5. **Never silently downgrade:** If a user requests a `stop` or `trailing_stop` on a venue that only supports `market` and `limit`, `submit_order` MUST refuse it before any wire call is made.
6. **Asset-scoped overrides (`ORDER_SUPPORT_BY_ASSET`):** Use `ORDER_SUPPORT_BY_ASSET` when a broker supports a feature on one asset class (e.g., equities) but not another (e.g., crypto), and keep `_submit_order` aligned with the same rules.
7. **Register in `tests/test_broker_order_capabilities.py` and `docsrc/brokers.order_support.rst`** so code declarations and public documentation stay pinned in CI.

---

## 3. Authentication, Credential Hygiene, and Token Refresh

1. **Fail loudly on missing or invalid credentials.** Validate required config fields in `__init__` (raising `ValueError` or a broker-specific `LumibotBrokerAPIError` subclass) and never substitute fake/empty balances on `401`/`403`.
2. **Never log or serialize secrets.** Redact API keys, secrets, passphrases, private keys, access tokens, and refresh tokens from logs, debug dumps, and `repr()`. See `PolymarketCredentialStore.redacted_config()` and `BitUnixClient._sign` tests for reference patterns.
3. **Explicit env vars only.** Never rely on hidden SDK environment aliases. Document every required environment variable in `docsrc/environment_variables.rst` and `docsrc/brokers.<broker>.rst`.
4. **Support external OAuth refresh modes when applicable.** For OAuth brokers (e.g., Schwab, Tradier), support both local token refresh and external/managed refresh mode (`oauth_refresh_mode.py`) where the host environment owns token rotation and writes updated tokens atomically to disk.
5. **Classify `401`/`403` vs `429` vs `5xx` distinctly:**
   - `401`/`403`: Auth/session failure. Refresh token once if refreshable; otherwise surface an explicit auth error and stop retrying blindly.
   - `429`: Rate limit. Respect `Retry-After` or bounded exponential backoff on **read** endpoints ONLY. NEVER auto-retry rate-limited or timed-out **order placement** writes!
   - `5xx` / transient read errors: Preserve previously known positions/balances; do not prune holdings on a degraded read.

---

## 4. Order Lifecycle, Partial Fills, and Reconciliation

### Cumulative Execution Reducer (No Double-Counting)

Venues report cumulative filled quantity (`filled_qty`, `exec_quantity`, `tradeQty`, `size_matched`, `filledQuantity`) and cumulative average fill price across WebSocket pushes, REST polls, and cancel-race snapshots.

Always route fill reconciliation through the shared base-class owners:

- `self._reconcile_cumulative_execution(order, cumulative_quantity, average_price, terminal=..., raw=...)`
- `self._apply_direct_order_observation(order_lumi, parsed_broker_order)`

Why this matters:
- `order.transactions` is the authoritative processed-fill ledger; a matching status string alone is never proof that `on_filled_order` was delivered.
- Repeated identical snapshots (e.g., polling twice while `filled_qty=4`) become idempotent no-ops.
- Incremental deltas compute exact marginal fill prices: `(Q_new * P_avg_new - prior_value) / (Q_new - Q_prior)`.
- A partial fill followed by cancellation retains the executed shares and only cancels the remainder.
- Always release `self._lock` before invoking strategy subscriber callbacks to avoid deadlocks with `StrategyExecutor`.

### Cancel, Modify, and Replacement IDs

- **Cancel:** Always issue the venue cancel call when `order.identifier` is present, even if local status is `CANCELLING`, `CANCELED`, or `FILLED`. A broker preflight that skips cancel when local status is `CANCELLING` can strand live working orders on the exchange.
- **Cancel-vs-fill races:** A `422`/`400` cancel rejection does NOT prove the order filled or canceled. Perform a direct `_pull_broker_order(order.identifier)` read and feed it into `_apply_direct_order_observation` / `_reconcile_cumulative_execution`.
- **Modify/Replace:** Accept `(order, limit_price=None, stop_price=None, *, quantity=None)`. When the venue cancels-and-replaces under a new broker ID (e.g., Alpaca, Schwab), update `order.identifier = new_id`, append the old ID to `order.previous_identifiers`, update any child orders' `parent_identifier`, and keep `_local_order_ownership = True`.

### Uncertain Write / Timeout Safety

An HTTP timeout, connection reset, or malformed placement acknowledgement is an **uncertain write**, NOT a confirmed rejection.

- **NEVER automatically retry order submission** after a timeout or 5xx error. Retrying can silently double the customer's position.
- Prefer idempotent `client_order_id` keys where supported (e.g., Webull, Bitunix) so a single exact-order readback can verify whether the venue accepted the order.
- If readback still cannot confirm the outcome, keep the original order identity tracked and raise `OrderSubmissionUncertain` (or return `None` so `Broker.submit_order` records `_note_unresolved_submit` for aggressive reconciliation).

### Foreign-Order / Multi-Bot Isolation

Multiple strategies or manual trades often share one brokerage account.

- Account visibility is **NOT** strategy ownership.
- Override `_orders_for_strategy_sync(orders, strategy)` (as Schwab and Webull do) so broad account reads only reconcile orders owned by the local strategy (submitted locally or restored from a verified same-account checkpoint).
- Tag outgoing orders cleanly where supported, and never let `_on_filled_order` / `_on_partially_filled_order` / `_on_canceled_order` deliver unowned orders to strategy callbacks (enforced in base `Broker` via `order_is_foreign_to_local_strategy`).

---

## 5. Precision, Tick Sizes, and Contract Specifications

1. **Use `Decimal` with `ROUND_DOWN` for quantity and price quantization** when exchange rules specify `basePrecision`, `quotePrecision`, or `tick_size` (never binary `float` modulo arithmetic!).
2. **Cache venue trading-pair/contract rules cleanly, never cache failures.** If rule lookup fails, fail closed (raise `LumibotBrokerAPIError`) so the next call can retry rather than guessing precision or sending an invalid order.
3. **Update tracked `order.quantity` / `order.limit_price` to the exact executable quantized values** sent on the wire so full-fill checks do not leave a phantom fractional remainder.
4. **Enforce `minTradeVolume` / tick alignment locally before submission** so invalid sizes or off-tick prices fail fast with clear diagnostics.
5. **Implement `get_contract_spec(asset, quote=None)`** returning a `ContractSpec` for derivatives/crypto-futures venues so sizing helpers (`get_contract_exposure`, `get_quantity_for_notional`) work uniformly.
6. **Dated futures & options identity:** Preserve expiration, strike, right, multiplier, and delivery-month contract normalization consistently across submission, position reads, and order reads.

---

## 6. Mandatory Conformance Suite Registration

Every new broker MUST enroll in `tests/broker_conformance/` before merge.

### Step 1: Implement `BrokerConformanceAdapter`

Create `tests/broker_conformance/adapters/<broker>.py` implementing the `BrokerConformanceAdapter` protocol from `tests/broker_conformance/contract.py`:

- Wire a realistic in-memory fake transport matching the venue's **actual** wire schema (do NOT mock out the broker's own `_submit_order`, `_parse_broker_order`, `_get_balances_at_broker`, or `_pull_positions`).
- Keep it 100% offline (`tests/broker_conformance/conftest.py` blocks `requests`, `httpx`, and `urllib3` at the transport layer).

### Step 2: Register the Adapter

Add an instance to `REGISTERED_ADAPTERS` in `tests/broker_conformance/adapters/__init__.py`.

### Step 3: Verify All 9 Invariants Pass

Run:

```bash
PYTHON_DOTENV_DISABLED=1 LUMIBOT_DISABLE_DOTENV=1 python3 -m pytest tests/broker_conformance/ -v
```

The suite automatically certifies your broker across all 9 invariants:

1. `order_capabilities()` / `ORDER_SUPPORT` explicitness, JSON round-trip, and fail-closed unsupported refusal.
2. Balances and positions normalization (finite numbers, no `NaN`, negative sign for short positions).
3. Simple (`market`, `limit`, `stop`, `stop_limit`) plus compound (`bracket`, `oco`) and atomic `multileg` submission and tracking.
4. Cancel execution (including on locally `CANCELLING`/terminal orders) and modify/replace + new-ID tracking.
5. Partial fill and incremental fill reconciliation with idempotency under duplicate polling (zero double-counting).
6. Ambiguous submit timeout safety (at most 1 wire attempt, zero blind retries, no fabricated success).
7. Foreign-order / multi-bot isolation on callbacks and `sync_orders`.
8. Invalid/missing auth fails loudly and never fabricates balances.
9. Backtest isolation (`IS_BACKTESTING_BROKER=True` leaks zero broker transport calls).

---

## 7. Live / Paper `apitest` Requirements

Deterministic unit and conformance tests verify adapter logic, not third-party server behavior. When the venue provides a paper/sandbox environment (or guarded micro-notional live smoke), add `tests/test_<broker>_apitest.py` marked with `@pytest.mark.apitest`:

- Skip cleanly when credentials are unset (never hardcode keys or fail ordinary CI).
- Test read-only endpoints first (account balance, positions, open orders, quotes, historical bars).
- Test a bounded paper/sandbox round-trip: place a non-marketable limit order -> read back by ID -> modify (if supported) -> cancel -> confirm terminal state via readback.
- Enforce explicit live-trading opt-in flags and strict notional caps if no sandbox exists (see `tests/test_polymarket_apitest.py` and `tests/test_webull_paper_apitest.py`).

---

## 8. Anti-Patterns to Avoid

| Anti-Pattern | Why It Breaks Production | Correct Pattern |
| --- | --- | --- |
| Leaving `ORDER_SUPPORT = None` | `order_capabilities()` returns `"unknown"`, UI/callers cannot tell what works, and unsupported orders reach the venue or downgrade silently. | Declare full `ORDER_SUPPORT` matching your real request builder. |
| Auto-retrying `place_order` on timeout or `5xx` | Duplicates live orders when the first request actually executed on the venue. | Treat timeouts as `OrderSubmissionUncertain`; reconcile by client/broker ID without resubmitting. |
| Skipping `cancel_order` when local status is `CANCELLING` or `CANCELED` | Strands working orders on the exchange if local state drifted. | Always send the cancel request to the venue and let broker readback decide terminal status. |
| Returning `(0.0, 0.0, 0.0)` or `[]` silently on balance/position errors | Wipes tracked positions via stale-position pruning or convinces strategies the account is empty. | Raise `LumibotBrokerAPIError` (or return `None` for balances / mark degraded refresh). |
| Using `strategy.name` directly instead of `self._strategy_name_from_input(strategy)` | Crashes with `AttributeError` whenever a caller passes a `str` strategy name instead of a `Strategy` object. | Always normalize with `self._strategy_name_from_input(strategy)`. |
| Calling `self._modify_order(order, price=...)` instead of `(order, limit_price=None, stop_price=None)` | Crashes with `TypeError` when called via base `Broker.modify_order()`. | Match `Broker.modify_order`'s canonical parameter names (`limit_price`, `stop_price`, optional `quantity`). |
| Returning a newly parsed `Order` from `_submit_order` without registering it in broker trackers | `get_tracked_order()` returns `None` and `order_belongs_to_local_strategy()` rejects its own fill callbacks as foreign! | Register every submitted order in the tracker bucket and set `_local_order_ownership = True`. |
| Legging into multi-leg spreads one order at a time | Leaves naked short legs if one leg fills and another rejects or rests unfilled. | Only override `_submit_orders` for true atomic venue multi-leg endpoints; otherwise let base `Broker` fail closed. |
| Calling network endpoints in `__init__` without lazy init or client injection | Makes offline testing fragile and slows strategy startup. | Validate config eagerly, inject `trading_client` for tests, and connect lazily or cleanly via `_ensure_connected()`. |
| Treating a broad open-orders list miss as immediate cancellation | Transient incomplete venue lists falsely mark working orders canceled and trigger duplicate re-entries. | Perform a direct `_pull_broker_order(identifier)` lookup via `_refresh_missing_active_order_from_broker()` before terminalizing. |

---

## 9. Documentation and Review Checklist

Before opening a release PR for a new broker:

- [ ] `lumibot/brokers/<broker>.py` and `lumibot/data_sources/<broker>_data.py` implemented cleanly with zero secret leaks.
- [ ] `ORDER_SUPPORT` declared and tested in `tests/test_broker_order_capabilities.py`.
- [ ] Adapter registered in `tests/broker_conformance/adapters/__init__.py` and all 9 conformance invariants GREEN.
- [ ] Dedicated offline unit tests cover asset/option/futures/tick/precision/auth edge cases.
- [ ] `@pytest.mark.apitest` smoke tests added where applicable.
- [ ] `docsrc/brokers.<broker>.rst`, `docsrc/brokers.order_support.rst`, and `docsrc/environment_variables.rst` updated.
- [ ] `docs/BROKER_ORDER_SEMANTICS.md` updated with venue-specific session, order, and fill notes.
- [ ] `CHANGELOG.md` updated when releasing.
