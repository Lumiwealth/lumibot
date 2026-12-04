---
name: stock-trading
description: Use before researching, selecting, opening, modifying, or closing a stock or ETF position, including discretionary investing, rotation, breakout, momentum, mean-reversion, opening-range breakout, and VWAP trading. Also use when a broad mandate leads you to consider stocks or ETFs even if the user did not name an asset class initially.
---

# Stock Trading

Load this skill before trading or selecting stocks/ETFs, including under a broad mandate.

## Core Workflow

1. **Account state:** Read portfolio value, cash, positions, and open orders (or use a complete, fresh Runtime Context snapshot).
2. **Quotes & history:**
   - Read `market_quote` before sizing (prefer `market_quotes` for baskets). Size immediate buys at valid ask, immediate sells at valid bid, explicit limits at that limit. If bid/ask is missing, a valid current `price` or fresh `market_last_price` / `market_last_prices` is a usable disclosed fallback; never substitute an old historical close. Keep `price` (last), `bid`, and `ask` labels distinct.
   - Check source observation time (`bar_timestamp` / native quote time) separately from response `timestamp`; do not call a prior-session daily quote current in live trading. In a backtest the latest completed bar's close is the decision price when no newer bar or quote exists: size from it; the order fills at the next available price after submission. Missing fresh pricing does not require refusing an explicitly authorized exact limit order.
   - Read recent history for serious candidates. Read that history with `market_historical_prices`, also for a single symbol; pass `table_name` to query it with `duckdb_query`. `market_load_history_table` does not replace it before a stock order.
   - Compute averages and indicators with a tool (`get_indicator`, `get_indicators`, or `duckdb_query`), never by mental arithmetic. Quote the tool's returned value and exact date span (never pair `MAX(close)` with `MAX(datetime)`; select the latest eligible row's close).
3. **Batch tools:** Use batch tools (`market_quotes`, `market_last_prices`, `get_indicators`) for a universe instead of single-symbol loops.
4. **Rules check:** Evaluate entry, exit, sizing, and frequency rules against current evidence. Write down the decisive condition and whether it is true before submitting. Do not invent signals or claim all bars met a condition without computing that exact predicate.
5. **Sizing:** Size from portfolio value, available cash, current price, volatility/stop distance, and risk rules. In a basket, copy each symbol's own selected price into its sizing call. For a notional cap, compute max notional and call `risk_calculate_stock_quantity`; use its returned whole-share quantity unchanged. Verify its notional is at or below both the cap and available cash before submission. Submit only when quantity > 0; otherwise make a no-trade decision.
6. **Submit:** Submit the selected order once. Price a limit order from the current quote or current last-price fallback, never from a historical bar's close. This is for a new order; it is never a reason to modify an order that is already pending (see step 8).
7. **Verify:** Capture the returned identifier, inspect that order, and reread positions/open orders. In backtests, a short bounded `orders_wait_for_terminal` after market-order submission lets the simulator process the fill.
8. **Pending orders:** If a related order is open, call `orders_get_status` on its identifier (listing open orders alone is insufficient). Do not submit duplicates. A pending exit already owns the exit: leave it in place. Modify or cancel and replace it only when the user's rules explicitly require changing an existing order.
9. **Reconcile & report:** Keep final evidence compact and exact (identify the specific completed bar's timestamp, close, volume). If an order tool returned a submitted identifier, never say that no order was entered; report exact observed status. Reconcile cash from confirmed fills and fees; portfolio value already includes cash plus marked positions (do not double-count cash or flag normal mark-to-fill differences as errors). Compute any P&L/equity comparison with a tool on the same basis or omit it.

## Complete Portfolio Work

- Build one compact full-inventory plan on the requested capital basis: investable capital = basis * investment fraction (or basis - reserve); each cap = investable capital * weight. Verify arithmetic with a tool. Keep unavailable names' allocations in cash alongside the reserve; do not renormalize without authorization.
- Do not silently trim affordable quantities. Prefer `orders_submit_orders` for jointly sized independent baskets (not atomic: verify funding sells before dependent buys; use `orders_submit_multileg` for atomic options). Refresh account state after mutations and continue immediately through every remaining feasible target; there is no default per-iteration trade cap.
- Before finishing, compare all targets against held + pending quantities at each symbol's current price; complete affordable residuals and explain each real blocker (missing price, unaffordable, broker failure) without forcing token trades or breaching caps.

## Research Depth & References

Match research depth to the strategy (discretionary: technical/news/macro/fundamentals; mechanical intraday: exact price/bar/volume/indicator evidence). Load only the smallest reference needed:
- `references/research-sizing-and-orders.md`: sizing, entries, exits, rotation, verification.
- `references/intraday-setups.md`: opening-range breakout and VWAP mechanics.

## Order Reasons & Final Account Report

- Supply an explicit `reason` (>= 200 chars; 600 to 2,500 when needed) before every submission, modification, or cancellation: thesis, dated evidence, sizing, risks, invalidation, missing evidence. No credentials or account IDs.
- When `public_reason` is requested: one short sentence (15 to 25 words, well under 280 UTF-8 bytes) with qualitative thesis and one material risk; keep sizing percentages, formulas, account value, and buying power in private `reason` only.
- Report final account cash verbatim (reserved cash is still part of cash). Only report excess cash if computed via a tool call after the final account read (`final_cash - requested_reserve`).
