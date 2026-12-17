"""Generic parallel tool-call execution engine with race-free mutation barriers.

When an LLM emits multiple tool calls in a single assistant turn (or when a
batch built-in tool fans out across symbols/indicators), read-only tools run
concurrently in a bounded ThreadPoolExecutor while order-submitting and
state-mutating tools stay strictly serialized behind a wave barrier.

Key guarantees:
- Deterministic result ordering: returned results always match exact input order.
- Context propagation: Python contextvars (including agent_tool_context) are
  copied into every worker thread.
- Race-free broker/cash accounting: mutating order tools never overlap with each
  other or with concurrent reads across a wave boundary.
"""

from __future__ import annotations

import contextvars
import os
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

DEFAULT_TOOL_MAX_WORKERS = 8
MAX_ALLOWED_TOOL_WORKERS = 16


def resolve_tool_max_workers(requested: int | None = None) -> int:
    """Resolve bounded worker count for parallel read-only tool execution."""
    raw: Any = requested
    if raw is None:
        raw = os.environ.get("LUMIBOT_AGENT_TOOL_MAX_WORKERS")
    if raw is None or str(raw).strip() == "":
        return DEFAULT_TOOL_MAX_WORKERS
    try:
        parsed = int(str(raw).strip())
    except (TypeError, ValueError):
        return DEFAULT_TOOL_MAX_WORKERS
    return max(1, min(parsed, MAX_ALLOWED_TOOL_WORKERS))


# Read-only tools that never mutate broker cash, orders, positions, DuckDB
# tables, or strategy.vars. Safe to overlap across worker threads.
CONCURRENT_READONLY_TOOLS: frozenset[str] = frozenset(
    {
        "market_last_price",
        "market_last_prices",
        "market_quote",
        "market_quotes",
        "market_historical_prices",
        "options_get_chain",
        "options_get_strikes",
        "options_get_greeks",
        "options_find_strike_for_delta",
        "options_find_expiration",
        "options_evaluate_market",
        "options_calculate_multileg_price",
        "options_check_spread_profit",
        "prediction_discover_markets",
        "prediction_get_market",
        "prediction_quote",
        "list_indicators",
        "get_indicator",
        "get_indicators",
        "alpaca_news",
        "get_income_statement",
        "get_balance_sheet",
        "get_cash_flow",
        "get_company_facts",
        "get_filings",
        "search_filing",
        "get_filing_document",
        "list_filing_sections",
        "get_filing_section",
        "list_fred_series",
        "get_fred_series",
        "get_fred_latest",
        "get_fred_snapshot",
        "lumibot_docs_search",
        "docs_search",
        "risk_calculate_stock_quantity",
        "http_request",
        "read_document",
        "rss_fetch",
        "web_search",
        "attention_list",
    }
)

# Order-submitting, broker-mutating, and simulation-clock-advancing tools that
# MUST execute strictly serialized to keep cash, buying power, fills, and
# position state 100% race-free.
ORDER_SERIALIZED_TOOLS: frozenset[str] = frozenset(
    {
        "orders_submit_order",
        "orders_submit_orders",
        "orders_submit_multileg",
        "orders_cancel_order",
        "orders_modify_order",
        "orders_wait_for_terminal",
        "prediction_submit_order",
    }
)


def is_tool_concurrent_safe(
    tool_name: str,
    *,
    source: str = "builtin",
    metadata: dict[str, Any] | None = None,
) -> bool:
    """Return True iff the tool may safely execute concurrently with other reads."""
    meta = metadata or {}
    if meta.get("mutates_trading") or meta.get("communication_write") or meta.get("mutates_external"):
        return False
    if tool_name in ORDER_SERIALIZED_TOOLS:
        return False
    if meta.get("concurrent_safe") is True:
        return True
    if meta.get("concurrent_safe") is False:
        return False
    if tool_name in CONCURRENT_READONLY_TOOLS:
        return True
    if source == "mcp":
        return True
    return False


@dataclass(frozen=True)
class ToolBatchCall:
    """One tool invocation inside a model-emitted or internal batch."""

    name: str
    fn: Callable[..., Any]
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    concurrent_safe: bool = False


class ParallelToolExecutor:
    """Execute read-only tool waves concurrently while serializing mutations.

    Consecutive ``concurrent_safe=True`` calls form a parallel wave executed on
    a bounded ThreadPoolExecutor (preserving input order and copying Python
    contextvars into each worker thread). Any ``concurrent_safe=False`` call
    acts as a strict barrier: preceding reads complete first, the mutating call
    runs exclusively on the caller thread, and subsequent reads only start after
    the mutation finishes.
    """

    def __init__(self, *, max_workers: int | None = None) -> None:
        self.max_workers = resolve_tool_max_workers(max_workers)

    @staticmethod
    def _invoke_with_context(call: ToolBatchCall, ctx: contextvars.Context) -> Any:
        return ctx.run(call.fn, *call.args, **call.kwargs)

    def _run_parallel_wave(self, wave: Sequence[ToolBatchCall]) -> list[Any]:
        if not wave:
            return []
        if len(wave) == 1 or self.max_workers <= 1:
            return [call.fn(*call.args, **call.kwargs) for call in wave]
        workers = min(self.max_workers, len(wave))
        contexts = [contextvars.copy_context() for _ in wave]
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="lumibot-tool") as pool:
            futures = [
                pool.submit(self._invoke_with_context, call, ctx)
                for call, ctx in zip(wave, contexts)
            ]
            return [future.result() for future in futures]

    def execute_batch(self, calls: Sequence[ToolBatchCall]) -> list[Any]:
        """Run ``calls`` with parallel read-only waves and serialized barriers."""
        if not calls:
            return []
        results: list[Any] = []
        pending_wave: list[ToolBatchCall] = []
        for call in calls:
            if call.concurrent_safe:
                pending_wave.append(call)
            else:
                if pending_wave:
                    results.extend(self._run_parallel_wave(pending_wave))
                    pending_wave = []
                results.append(call.fn(*call.args, **call.kwargs))
        if pending_wave:
            results.extend(self._run_parallel_wave(pending_wave))
        return results

    def map_readonly(self, fn: Callable[[Any], Any], items: Sequence[Any]) -> list[Any]:
        """Execute a pure/read-only function over ``items`` concurrently, preserving order."""
        if not items:
            return []
        if len(items) == 1 or self.max_workers <= 1:
            return [fn(item) for item in items]
        calls = [ToolBatchCall(name="batch_item", fn=fn, args=(item,), concurrent_safe=True) for item in items]
        return self._run_parallel_wave(calls)
