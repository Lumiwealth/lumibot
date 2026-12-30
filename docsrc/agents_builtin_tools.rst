Agent Built-In Tools
====================

.. meta::
   :description: LumiBot agents are useful because they can inspect the same strategy state that your Python code can inspect.

LumiBot agents are useful because they can inspect the same strategy state that
your Python code can inspect. Built-in tools are added automatically when an
agent is created, so a strategy author does not need to manually wire common
market, account, research, memory, or notification tools.

The important design rule is simple:

- Research agents can inspect evidence.
- Trading agents can inspect evidence and mutate orders.
- Backtests expose only data available at the simulated strategy datetime.

Quick-Reference Tool Inventory
------------------------------

.. list-table:: Built-in agent tool categories
   :header-rows: 1
   :widths: 22 44 34

   * - Category
     - Key Tools
     - Permissions / Notes
   * - Account & Risk
     - ``account_portfolio``, ``account_positions``, ``risk_calculate_stock_quantity``
     - Read-only; always enabled
   * - Market Data & Screening
     - ``market_quote``, ``market_quotes``, ``market_last_price``, ``market_last_prices``, ``market_historical_prices``, ``market_load_history_table``, ``scan_bars``
     - Read-only; parallel-safe (except ``table_name`` DuckDB writes)
   * - Orders
     - ``orders_open_orders``, ``orders_get_status``, ``orders_wait_for_terminal``, ``orders_submit_order``, ``orders_submit_orders``, ``orders_submit_multileg``, ``orders_modify_order``, ``orders_cancel_order``
     - Mutating tools require ``allow_trading=True``
   * - Options
     - ``options_get_chain``, ``options_get_strikes``, ``options_get_greeks``, ``options_find_strike_for_delta``, ``options_find_expiration``, ``options_evaluate_market``, ``options_calculate_multileg_price``, ``options_check_spread_profit``
     - Read-only; parallel-safe
   * - Prediction Markets
     - ``prediction_discover_markets``, ``prediction_get_market``, ``prediction_quote``, ``prediction_submit_order``
     - Auto-exposed on prediction brokers (e.g. Kalshi); hidden elsewhere
   * - Technical Indicators
     - ``list_indicators``, ``get_indicator``, ``get_indicators``
     - Read-only; parallel-safe; current-bar or explicit historical window
   * - SEC Filings & Fundamentals
     - ``get_income_statement``, ``get_balance_sheet``, ``get_cash_flow``, ``get_company_facts``, ``get_filings``, ``search_filing``, ``get_filing_document``, ``list_filing_sections``, ``get_filing_section``
     - Free SEC EDGAR data; point-in-time gated by filing date
   * - Macro & News
     - ``list_fred_series``, ``get_fred_series``, ``get_fred_latest``, ``get_fred_snapshot``, ``alpaca_news``
     - FRED uses ``FRED_API_KEY``; Alpaca news uses Alpaca broker or news-only keys
   * - Web, Documents & Browser
     - ``web_search``, ``http_request``, ``read_document``, ``rss_fetch``, ``browser_*`` (11 stateful browser tools)
     - Outbound network & browser tools require ``allow_network=True``
   * - DuckDB & Docs
     - ``duckdb_query``, ``lumibot_docs_search``
     - Local SQL over loaded tables + local LumiBot documentation search
   * - Memory & Attention
     - ``remember``, ``search_memory``, ``remember_proposal``, ``remember_risk_note``, ``remember_decision``, ``remember_lesson``, ``open_thesis``, ``update_thesis``, ``close_thesis``, ``attention_watch``, ``attention_list``, ``attention_remove``
     - ``remember_decision`` requires ``allow_trading=True``
   * - Notifications, Email & Slack
     - ``notify_user``, ``send_email``, ``get_email_status``, ``list_sent_emails``, ``get_sent_email``, ``list_received_emails``, ``get_received_email``, ``list_received_email_attachments``, ``get_received_email_attachment``, ``send_slack_message``, ``list_slack_channels``, ``list_slack_messages``, ``list_slack_thread``, ``get_slack_message``
     - Email/Slack gated by ``allow_communication_reads`` and ``allow_communication_writes``

Parallel Read-Only Tool Execution
---------------------------------

Under Google ADK 2.15.1+, LumiBot configures ``ToolThreadPoolConfig(max_workers=8)``
so concurrent-safe read-only tools execute in parallel when the model issues
multiple tool calls in one turn (for example, quoting five symbols, checking
indicators, and reading SEC filings simultaneously).

- **Runs in parallel:** ``market_quote``, ``market_quotes``,
  ``market_last_price``, ``market_last_prices``, ``market_historical_prices``
  (pure reads without ``table_name``), ``options_*``,
  ``prediction_discover_markets``, ``prediction_get_market``,
  ``prediction_quote``, ``list_indicators``, ``get_indicator``,
  ``get_indicators``, ``alpaca_news``, SEC filing/fundamental tools, FRED tools,
  ``lumibot_docs_search``, ``http_request``, ``read_document``, ``rss_fetch``,
  ``web_search``, and read-only remote MCP tools.
- **Runs serialized under the shared-state lock:** order mutations
  (``orders_submit_*``, ``orders_modify_order``, ``orders_cancel_order``,
  ``prediction_submit_order``), communication writes (``send_email``,
  ``send_slack_message``), memory/attention mutations, and DuckDB table writes
  (``market_historical_prices(..., table_name=...)``).

Read-only tool responses are also cached per simulated bar during backtests
under a thread-safe lock so parallel agents querying the same symbol or
indicator on the same bar avoid duplicate broker calls.

Trading Permissions
-------------------

Use ``allow_trading=False`` for any agent that should research, summarize, or
review without changing broker state.

.. code-block:: python

   self.agents.create(
       name="researcher",
       model="openai/gpt-6-luna",
       allow_trading=False,
       system_prompt="Gather market data, indicators, news, filings, fundamentals, and macro context.",
   )

With ``allow_trading=False``, LumiBot removes tools that mutate orders and the
actual-decision memory write:

- submit order
- submit multi-leg order
- modify order
- cancel order
- remember decision

Read-only tools remain available. A research agent can still inspect cash,
positions, open orders, historical prices, indicators, news, SEC filings, FRED
macro data, memory, and notifications.

.. image:: ../docs/assets/ai_committee/docs_tool_permissions.png
   :alt: Lumibot agent tool permissions

Use ``allow_trading=True`` only for the final agent that is allowed to place or
change orders. In an AI trading team workflow, that is usually the portfolio
manager or trader agent.

.. _agents-network-permissions:

Network Permissions
-------------------

The outbound network tools (``http_request``, ``read_document``, ``rss_fetch``, and every
``browser_*`` tool) are off by default. Fetched pages are untrusted input, and
a network tool is the channel a prompt-injected page could use to send agent
context somewhere else. Keeping them out of the default set also keeps trading
agents focused on account and market tools.

Opt an agent in with ``allow_network=True``:

.. code-block:: python

   self.agents.create(
       name="page_researcher",
       model="openai/gpt-6-luna",
       allow_trading=False,
       allow_network=True,
       system_prompt="Use http_request to read the supplied public page. Do not submit orders.",
   )

Listing a network tool explicitly, for example
``tools=[BuiltinTools.web.http_request()]``, is also an opt-in, but only for
the tools you list. ``allow_network=False`` removes network tools even when
they are listed. Give network access to the research agent that fetches pages,
not to the trading agent.

Tool-Group Scoping, Preloaded/Sticky Skills & Response Size Bounding
--------------------------------------------------------------------

To reduce Turn-1 prompt tokens and per-bar round trips when an agent only needs
a subset of built-in capabilities, pass ``allow_browser=False`` (omits all 11
``browser_*`` tools even when ``allow_network=True``), ``exclude_tool_groups``,
or ``include_tool_groups`` on ``self.agents.create(...)``:

.. code-block:: python

   self.agents.create(
       name="equity_researcher",
       allow_trading=False,
       allow_network=True,
       allow_browser=False,
       exclude_tool_groups=("options", "attention", "fundamentals"),
       system_prompt="Read public filings and summarize equity changes.",
   )

   self.agents.create(
       name="fast_intraday_trader",
       allow_trading=True,
       include_tool_groups=("indicators", "duckdb"),
       preload_skills=("futures-trading",),
       sticky_skills=True,
       system_prompt="Trade MES on 5-minute EMA and Bollinger signals.",
   )

Supported optional tool-group names for both ``exclude_tool_groups`` and
``include_tool_groups`` are ``attention``, ``browser``, ``docs``, ``duckdb``,
``fundamentals``, ``indicators``, ``macro``, ``memory``, ``news``,
``notifications``, ``options``, ``prediction``, and ``web``. Core account,
market-data, and order tools (when ``allow_trading=True``) remain available
under ``include_tool_groups``; optional groups outside the allowlist are
excluded. Passing both ``include_tool_groups`` and ``exclude_tool_groups``
together (or passing an unknown group name) raises ``ValueError``. Explicit
custom ``tools=[...]`` are preserved unless blocked by ``allow_trading=False``,
``allow_network=False``, or ``allow_browser=False``.

For multi-bar strategies, ``sticky_skills`` (default ``True``) remembers
trusted built-in or ``skill_dirs`` skills and skill resources successfully
loaded on earlier runs of the same ``AgentHandle`` and pins them into the
static system-instruction prefix on Run 2+ so the model does not repeat
``load_skill`` or ``load_skill_resource`` calls on every bar. Run 1 stays
byte-identical unless ``preload_skills`` is passed explicitly. Pass
``preload_skills=(...)`` to pin specific known skills from Run 1 onward (built-in
skills named in ``preload_skills`` stay available even when
``include_tool_groups`` scopes out unrelated groups), or pass
``sticky_skills=False`` to disable automatic Run-2+ pinning. Pinning is bounded
to ``4`` sticky skills, ``4`` sticky resources, and ``24,000`` total characters:
explicit ``preload_skills`` must fit completely inside the ``24,000``-character
budget (exceeding it raises ``ValueError`` rather than truncating instructions),
and optional sticky skills or resources that do not fit completely in the
remaining budget are skipped rather than truncated.

At runtime, individual LLM-facing tool responses larger than ``48,000`` characters
are automatically compacted in structure-preserving passes (preserving top-level
metadata plus head/tail slices and an actionable narrowing hint) so a single raw
bars, chain, or document dump cannot overflow the model context window. Exact
account, order, and skill tools are exempt from response truncation.

Order Readiness
---------------

Agent order tools are intentionally broker-like: LumiBot either submits the
exact order requested or rejects it. It does not silently resize, clip, or
normalize a requested order into a different order.

Before ``orders_submit_order``, ``orders_submit_orders`` or ``orders_submit_multileg`` can submit an
order, the agent must inspect the required account, open-order, and price
context in the same agent run:

- ``account_portfolio`` for cash and portfolio value
- complete unfiltered ``account_positions`` pagination for current holdings
- complete unfiltered ``orders_open_orders`` pagination for active orders
- ``market_quote`` for the exact asset, or a usable ``market_quotes`` row;
  current ``market_last_price`` / ``market_last_prices`` remain supported fallbacks

If those checks are missing, the order tool returns an
``ORDER_READINESS_REQUIRED`` error to the agent instead of submitting the order.
This is not a universal margin model. LumiBot does not try to enforce one
broker/country/asset-class leverage rule across stocks, ETFs, options, futures,
forex, and crypto. The readiness gate only prevents blind trading; sizing
judgment remains with the strategy and agent. A fresh injected account snapshot
satisfies the initial account and open-order checks only when all of its
completeness flags are true. After an order mutation, the agent must refresh
the account and open-order context before submitting another order.

Option orders ask for more. The agent prompt and the built-in
``options-trading`` skill tell the agent to call ``account_portfolio``,
``account_positions``, and ``orders_open_orders`` in the run before any option
order, even when the injected snapshot is complete, because an option package
depends on exact signed contract positions and pending packages. The skill also
tells the agent to apply only the expiration, delta, and width limits the user
or active rules state, and to measure deltas with the Greek tools instead of
declining from strike distance alone. If one listed expiration has unavailable
Greeks or quotes, the agent checks other listed expirations allowed by those
constraints before declaring that data is unavailable. All legs are selected
and verified for the chosen structure. Use one expiration when the structure
requires it. Calendar legs may use distinct listed expirations only when the
user or active rules allow them, without relaxing those limits.

For stocks, a pending exit already owns that position change. A due exit
condition or a limit away from the current market does not authorize replacing
it. The agent changes an existing order only when the user's rules explicitly
require that change.
The final decision explains how the observed pending quantity already covers
the intended position change and why another order would duplicate it.
Lookback rules use the requested number of the latest completed bars. The
reported indicator and date window must match the selected tool result.

Opening an option position (``buy_to_open``, ``sell_to_open``, or a plain buy or
sell that does not reduce a held contract) also requires a successful
``options_get_chain`` for the underlying in the same run. Without it the order
tool returns ``ORDER_READINESS_REQUIRED``. Expiration and delta helpers only
return candidates; the chain shows what is listed. Closing a held contract does
not need the chain.

Market-price tools:

- ``market_quote`` calls ``Strategy.get_quote``; ``market_quotes`` calls
  ``Strategy.get_quotes`` and preserves native provider batching. Results include
  exact asset identity, last, bid, ask, midpoint, sizes and supplied timestamps.
  Missing fields remain null. Strategy time and quote construction time alone
  do not establish source freshness.
- Use ``symbols`` / ``symbols_json`` for a stock basket. Use ``assets_json`` for
  exact contracts, with ``symbol``, ``asset_type``, ``expiration``, ``strike``,
  ``right`` and optional ``quote_symbol`` / ``exchange``. Separate rows preserve
  contracts sharing an underlying. A failed provider group does not erase
  available results from independent groups.
- Immediate buys use the current ask, sells use the bid, and limit orders use
  their intended price. When quote sides are unavailable, use a usable current
  quote price or current last price. Options use the exact contract's quote and
  multiplier. Historical closes are research inputs, not current execution prices.
- ``market_last_price`` accepts one tradable symbol per call.
- ``market_last_prices`` accepts a JSON-friendly symbol list (``symbols`` or
  ``symbols_json``, cap 150) and returns last prices at the current runtime
  datetime plus available/missing symbol lists. Prefer this when scanning a
  provided universe.
- ``market_load_history_table`` still loads one symbol per call; load finalists
  after the batch scan.
- ``market_historical_prices`` and ``market_load_history_table`` fetch at most
  5,000 bars per symbol per call. A larger ``length`` returns the most recent
  5,000 bars with ``length_requested`` and a ``length_note`` saying so; use a
  coarser timestep (for example ``day`` instead of ``hour``) for a longer period.
- ``scan_bars`` screens a batch of symbols over historical bars (returns,
  volatility, momentum, and volume filters) so an agent can narrow candidates
  before loading full history tables.
- ``risk_calculate_stock_quantity(maximum_notional, price, available_cash=None)``
  computes an exact whole-share stock quantity bounded by both the target
  notional cap and available cash, preventing mental-math sizing errors.
- Broker price data often has no market indexes (Alpaca has no VIX). When a
  price tool has no data for an index such as VIX, VXN, OVX, GVZ, SPX or DJIA,
  its result includes a ``fred_hint`` naming the FRED series with the daily
  close (the VIX is ``VIXCLS``). ``get_fred_latest`` returns only what was
  published by the strategy date, so it is safe in backtests.

Market And Account State
------------------------

These tools let agents understand what the strategy already knows:

- current datetime
- cash and portfolio value
- positions
- open orders
- historical bars and market data
- account and broker context available to the strategy

These tools are read-only. They remain available even when
``allow_trading=False``.

Independent Order Baskets
-------------------------

``orders_submit_orders(orders_json=..., reason=...)`` exposes the existing
``Strategy.submit_orders`` method. The JSON array contains explicit order objects
with the same fields as ``orders_submit_order``. Each row may supply its own
``reason`` and ``public_reason``; the batch reason applies when a row omits one.
Every row is validated before submission, and explanations are journaled before
the broker call. The tool does not calculate targets or change requested sizes.

An independent basket is not atomic. Related option legs still use
``orders_submit_multileg``. Funding sells must finish before a dependent buy
batch. Each requested order and each native returned result remain visible;
acknowledgement does not establish a fill. After a partial return or exception,
reconcile all requested identifiers and actual holdings before retrying.

Portfolio completion means checking every target against actual holdings,
pending orders and remaining cash. Already-correct holdings need no duplicate
buy. Complete affordable supported constituents and report each specific
unavailable or infeasible holding rather than stopping after a partial basket.

Options And Multi-Leg Orders
----------------------------

LumiBot exposes generic options capabilities to every agent:

- ``options_get_chain``
- ``options_get_strikes``
- ``options_get_greeks``
- ``options_find_strike_for_delta``
- ``options_find_expiration``
- ``options_evaluate_market``
- ``options_calculate_multileg_price``
- ``options_check_spread_profit``

The tools retrieve data through the configured LumiBot broker or backtest data
source. They do not select a named options strategy or choose its legs. The
agent must select an available expiration, exact listed strikes, quantities,
and actions from the returned evidence.

``options_find_expiration`` finds a listed expiration on or after a target date
using ``min_days`` and/or ``target_date``. ``options_check_spread_profit``
estimates multi-leg P&L percentage from exact legs and the opening cash cost.

``orders_submit_multileg`` submits two or more exact option legs as one atomic
multi-leg order. Opening actions are ``buy_to_open`` and ``sell_to_open``.
Closing actions are ``buy_to_close`` and ``sell_to_close``. Signed net prices
are positive for debits and negative for credits.

If the active broker does not support atomic package submission, LumiBot
rejects the request before submitting any child leg. A multi-leg request never
falls back to independent orders.

After submission, agents can call ``orders_get_status`` or
``orders_wait_for_terminal`` to verify identifiers. Both return
``filled_quantity`` and ``remaining_quantity`` when backed by retained order
transactions, allowing a later partial fill to be distinguished from an older
canceled receipt at the same average price (missing history leaves the fields
absent, not zero). Never treat a submitted status as a full fill unless
``is_filled`` is true. Report partial execution from observed cumulative fill
quantities; cancellation does not erase prior fills.

To amend or cancel an active order when ``allow_trading=True``, agents can call:

- ``orders_modify_order``: amend a tracked order's ``limit_price``,
  ``stop_price``, or (where supported, such as Kalshi) ``quantity``, recording a
  required ``reason`` and optional ``public_reason``.
- ``orders_cancel_order``: cancel a tracked order by identifier with a required
  ``reason`` and optional ``public_reason``.

In live trading, all mutating order tools also honor the optional
:doc:`live_order_approval` hook when configured.

``account_positions`` and ``orders_open_orders`` return compact, deterministic
pages with 50 records by default and at most 100 per call. Every response
includes total, matched, returned, omitted, complete, and next-offset metadata.
When ``complete`` is false, omitted records still exist; continue through the
remaining unfiltered pages before treating the account view as complete.
Every page also carries a content-derived ``snapshot_id``. Full-account
readiness accepts a page sequence only when every page has the same identifier;
if positions or open orders change between calls, restart pagination at offset
zero.

Positions never include the account's own cash (the strategy's quote asset,
usually USD). Cash is reported as account cash in ``account_portfolio`` and the
agent's account snapshot. Holdings in other currencies are positions.

Both tools support exact symbol, asset type, expiration, strike, and option
right filters. This allows an agent to find a specific contract even when it
falls outside the first visible page. Open-order filters also inspect compact
multi-leg child contracts. A targeted lookup proves whether that contract is
present, while complete unfiltered pagination is still required for full
order-readiness.

Position entries include the exact compact asset identity, signed quantity,
closing side and quantity for options, and available average fill, current
price, market value, and P&L fields. Missing optional values are omitted rather
than represented as zero. The injected runtime snapshot uses the same compact
position and order representation as the tools, so inspecting the account does
not unexpectedly expand raw broker or internal Python objects into model
context.

Technical Indicators
--------------------

Indicator tools expose LumiBot's indicator system to agents:

- ``list_indicators``
- ``get_indicator``
- ``get_indicators``

In a backtest, known incomplete history needed by an indicator or a single-symbol
history tool produces a visible tool error rather than a calculated value or a
registered table. The agent can request an available interval, try another source
or asset, and explain the limitation. Batch indicator requests retain independent
results, so one failed candidate does not hide successful candidates. Failed
research requests remain recorded in data-health warnings and provider coverage
evidence; they do not by themselves invalidate otherwise complete execution.
Direct strategy history/indicator reads keep their required-data behavior, and
missing portfolio-valuation prices still invalidate the backtest. A successful
fallback never clears a previously recorded required-data failure.

Batch history preserves legitimate shorter data with ``symbols_incomplete`` and
``bar_counts_by_symbol``. Both raw and DuckDB-table summaries disclose the
shortfall; available rows do not certify the complete requested window. Known
invalid interior gaps are reported per symbol in ``symbols_data_errors`` rather
than registered as healthy history.

Indicator input is restricted to rows at or before strategy time, not just the
returned value. Noncausal parameters are rejected. Completion of a timestamped
bar follows the selected data source's contract; see :doc:`indicators`.

Use ``get_indicators`` with ``requests_json`` for independent parameters and
timeframes. Each of up to 50 requests needs a unique ``id`` and ``indicator``;
optional ``parameters`` is an object and ``timestep`` overrides the batch default::

    get_indicators(symbol="SPY", requests_json='[
      {"id":"sma50","indicator":"sma","parameters":{"length":50}},
      {"id":"sma200","indicator":"sma","parameters":{"length":200}},
      {"id":"minute_rsi","indicator":"rsi","timestep":"minute","parameters":{"length":14}}
    ]')

Results retain their request IDs. A failed calculation does not hide other
results; ``complete=false`` means at least one request failed. The original
``indicators=["rsi", "macd"]`` interface remains supported for default parameters.
Do not combine ``indicators`` and ``requests_json`` in one call.
Request ids, indicator names and timesteps must be nonempty strings of at most
128 characters. Malformed envelopes fail before data retrieval.

**Historical indicator windows:** ``get_indicator`` and each ``get_indicators``
request accept optional ``start`` and ``end`` ISO timestamps with timezone
offsets. Supply both together. The inclusive end cannot exceed strategy time.
Only bars inside the window are used, including warmup; an insufficient window
returns null, not a zero signal. For example, use separate result IDs and
January/February bounds for independent monthly calculations. Source adapters
retain ownership of bar completion.

SEC Fundamentals And Filings
----------------------------

SEC tools use public SEC EDGAR data directly and cache responses locally. They
do not require an API key.

All nine SEC tools declare point-in-time ``published_at_as_of`` gating:

- ``get_income_statement``
- ``get_balance_sheet``
- ``get_cash_flow``
- ``get_company_facts``
- ``get_filings``
- ``search_filing``
- ``get_filing_document``
- ``list_filing_sections`` (list standard items/sections in a filing by symbol and accession number)
- ``get_filing_section`` (read a specific section such as Item 1A Risk Factors or Item 7 MD&A with optional ``max_chars``)

``get_filings`` for a symbol the SEC ticker map does not list (ETFs, foreign listings, crypto, private names) returns an empty ``filings`` list with ``available: false`` and ``reason: "no_sec_cik"`` instead of an error. The absence is reported, never filled in.

Backtests gate filings by filed date or acceptance timestamp, so an agent cannot
read a filing before it existed. Use ``list_filing_sections`` / ``get_filing_section``
or ``search_filing`` before ``get_filing_document`` when the filing is large and
the agent only needs a specific section.

HTTP, Documents, And RSS
------------------------

These tools require the network opt-in described in `Network Permissions`_.

``http_request`` is the general outbound web/API tool. It supports ``GET``,
``HEAD``, ``OPTIONS``, ``POST``, ``PUT``, ``PATCH``, and ``DELETE`` with query
parameters, JSON, form, raw, and multipart bodies. Responses are structured and
size-bounded; binary bodies are base64 encoded. A strategy-level client retains
cookies across calls and validates the destination again after every redirect.

Authentication is supplied through named, host-scoped credential profiles
rather than placed in agent prompts. Profiles support bearer, basic, API-key,
custom-header, cookie, and client-certificate authentication. Secrets are
injected only for matching hosts and are not returned in tool output. The
default network policy blocks loopback, private, link-local, reserved, and
cloud-metadata destinations; a trusted internal host must be explicitly
allowlisted by the application that creates the client. This guard preserves
the full HTTP method set while preventing an untrusted page or prompt from
silently reaching internal infrastructure.

``read_document`` reads any file or page at a URL: PDF, Word (``.docx``),
Excel (``.xlsx``), CSV, tab-separated text, JSON, HTML, and ZIP archives (it
lists and reads every file inside). An HTML page comes back as text plus every
link on it, so an agent can find a report on a website and follow its link.
``find`` keeps only the lines that contain a word, and ``start`` with the
returned ``next_start`` pages through long text. Every table in the file (a
CSV, an Excel sheet, a table file inside a ZIP) is loaded for ``duckdb_query``,
so the agent filters and adds up rows with SQL instead of by hand. A ZIP that
unpacks to more than 100 MB is refused; the same limit applies to Word and Excel
archives. Tables with the same label receive distinct names so earlier reads
remain queryable. A malformed CSV/TSV retains its text and returns
``table_error`` instead of silently dropping rows. No tool is built for one website: the
:doc:`agents_example_nancy_pelosi_trading_bot` reads the House Clerk's yearly ZIP
index and PDF reports with ``read_document``. The ``web-documents`` skill tells
agents how, including the backtest rule: use each document's own date and skip
anything dated after the backtest time.

.. code-block:: python

   self.agents.create(
       name="researcher",
       allow_trading=False,
       allow_network=True,
       system_prompt="Read https://example.com/reports/2025.zip and total the amounts by ticker.",
   )

``rss_fetch`` reads RSS and Atom feeds through the same network and credential
policy. It normalizes feed metadata and entries and supports conditional
requests with ETag and Last-Modified validators.

``web_search(query, max_results=10, region="wt-wt", backend=None)`` searches the
open web without requiring an API key and returns titles, URLs, and snippets.
Use ``web_search`` to find relevant URLs, then read them with ``http_request``,
``read_document``, or the browser tools.

When a page requires JavaScript rendering, login flows, multiple tabs, or
stateful interaction, LumiBot provides eleven persistent browser tools
(gated by ``allow_network=True`` and ``pip install "lumibot[browser]"``):

- ``browser_session_open``, ``browser_session_close``, ``browser_session_recover``
- ``browser_navigate``, ``browser_observe``, ``browser_act``, ``browser_tabs``
- ``browser_extract``, ``browser_login``, ``browser_storage_state``, ``browser_screenshot``

See :doc:`agents_browser_tools` for setup, profile persistence, and domain-scoped
credential rules.

FRED Macro Data
---------------

FRED tools expose macroeconomic series to agents:

- ``list_fred_series``
- ``get_fred_series``
- ``get_fred_latest``
- ``get_fred_snapshot``

Set ``FRED_API_KEY`` so LumiBot can request FRED/ALFRED vintage observations
using realtime parameters. LumiBot's built-in FRED tools do not use public CSV
fallbacks; macro tool output should either come from the official API or fail
clearly.

News (``alpaca_news``)
----------------------

``alpaca_news`` retrieves historical and live Alpaca/Benzinga news filtered by
``symbols``, ``start``, ``end``, ``limit`` (up to 50), ``sort``,
``include_content``, ``exclude_contentless``, and ``page_token``. If the active
broker is Alpaca, LumiBot uses that broker connection. If the active broker is
not Alpaca, configure the news-only ``ALPACA_NEWS_API_KEY`` and
``ALPACA_NEWS_API_SECRET`` environment variables instead. Generic Alpaca broker
env vars are intentionally not used for news-only access, so news credentials do
not confuse broker selection for Tradier, IBKR, or other brokers. In backtests,
``alpaca_news`` clamps ``end`` to the strategy datetime and excludes future,
undated, or later-revised articles so the agent cannot read future headlines.

DuckDB And Documentation Search
-------------------------------

Agents can use ``duckdb_query`` for structured SQL analysis over loaded tables
instead of reasoning over raw bars inside the prompt. ``lumibot_docs_search(query, max_results=5)``
searches LumiBot's local documentation and returns matching snippets when the
agent needs framework or tool usage guidance.

History tables that ``market_load_history_table`` names automatically (for example
``spy_stock_hour_3``) hold the bars visible at one simulated time, so they last for
that iteration only: the next iteration's first load releases them. Pass
``table_name`` to keep a table by name across iterations (a later load with the same
name replaces it). Long backtests therefore keep a flat memory footprint.

Memory
------

Memory tools write local SQLite and Parquet artifacts so agent decisions remain
inspectable:

- ``remember``
- ``search_memory``
- ``remember_proposal``
- ``remember_risk_note``
- ``remember_decision`` (trading-capable agents only)
- ``remember_lesson``
- ``open_thesis``
- ``update_thesis``
- ``close_thesis``

Memory works in both backtests and live runs. In a backtest, memory is part of
the run artifact trail. In live trading, it can preserve context across
iterations and restarts when the same memory directory is reused.

Use ``remember_proposal`` for research ideas and ``remember_risk_note`` for
bear-case notes. Use ``remember_decision`` only for the final trading decision.
When ``orders_submit_order`` submits an order, Lumibot automatically records an
``order.submitted`` memory event. Memory events and retrievals include
``agent_name`` and ``model_call_id`` when they came from an agent tool call.

Notifications, Email, And Slack
-------------------------------

- **Notifications:** ``notify_user`` sends alerts through configured notification
  providers (such as Telegram). Backtests keep notifications disabled by default;
  opt in explicitly when testing notification behavior. See
  :doc:`agents_notifications`.
- **Email tools** (require explicit communication permissions via
  ``allow_communication_reads=True`` / ``allow_communication_writes=True``):

  - Write: ``send_email(to, subject, text, html, attachments, idempotency_key, provider)``
  - Read: ``get_email_status``, ``list_sent_emails``, ``get_sent_email``,
    ``list_received_emails``, ``get_received_email``,
    ``list_received_email_attachments``, ``get_received_email_attachment``

- **Slack tools** (gated by ``allow_communication_reads`` /
  ``allow_communication_writes``):

  - Write: ``send_slack_message(text, channel, thread_ts, blocks)``
  - Read: ``list_slack_channels``, ``list_slack_messages``, ``list_slack_thread``,
    ``get_slack_message``

Attention Watches (Event-Driven Wakeups)
----------------------------------------

Agents can register persistent read-only watch conditions so Python can poll
prices, orders, or schedules cheaply and wake an agent team only when a trigger
fires (via ``self.agents.attention.poll()``):

- ``attention_watch(watch_id, operation_id, metric, comparison, value_json, reason, asset_json=None, order_ids=None, legs_json=None, review_scope="management", entry_cash=None)``:
  save or update a read-only watch condition without placing an order.
  ``review_scope`` distinguishes ``"setup"`` (refresh research for an entry),
  ``"research"`` (fresh research for a follow-up decision), and ``"management"``
  (reuse still-relevant dated research).
- ``attention_list()``: inspect persisted attention watches and pending events.
- ``attention_remove(watch_id)``: remove an obsolete watch after confirming the
  underlying position or operation is finished.

Prediction-Market Tools
-----------------------

When a strategy uses a prediction-market broker or data source (such as
``Kalshi``, ``KalshiData``, or ``KalshiBacktesting``), LumiBot automatically
exposes four generic prediction-market tools via
``self.agents.builtin_tools.prediction`` (and hides them on non-prediction
brokers to avoid prompt bloat):

- ``prediction_discover_markets(query=None, limit=20, status="open", category=None, series_ticker=None, event_ticker=None, include_rules=False)``:
  search or list open prediction-market events and child contracts with
  settlement rules (redacting future prices and unsettled outcomes during
  backtests).
- ``prediction_get_market(ticker, include_rules=True, include_orderbook=True)``:
  inspect one contract's metadata, settlement rules, YES/NO quotes, and
  orderbook liquidity.
- ``prediction_quote(ticker, outcome="both")``: read current ``"yes"``,
  ``"no"``, or ``"both"`` bid, ask, mid, spread, last price, and sizes using
  ``Asset.AssetType.PREDICTION_CONTRACT``.
- ``prediction_submit_order(*, ticker, outcome, side, quantity, reason, order_type="limit", limit_price=None, time_in_force="gtc", public_reason=None)``:
  submit a limit or market YES/NO contract order (honors ``allow_trading=True``
  and live :doc:`live_order_approval`; excluded when ``allow_trading=False``).

See :doc:`brokers.kalshi` for Kalshi broker and backtesting setup.

Fast Decision Models (``self.agents.decide``)
---------------------------------------------

For low-latency classification, probability gating, and rubric scoring without
multi-turn tool loops, call ``self.agents.decide(model=..., evidence=..., questions=...)``
on ``AgentManager``:

- **OpenAI Decisions API** (``model="gpt-6-luna"`` or ``"openai/gpt-6-luna"``):
  calls ``POST /v1/decisions`` using ``OPENAI_API_KEY`` with text, ``input_json``,
  and image inputs.
- **Google Gemini Decisions API** (``model="gemini-decision-1"`` or
  ``"google/gemini-decision-1"``): calls ``POST /v1beta/decisions`` using
  ``GOOGLE_API_KEY`` or ``GEMINI_API_KEY`` in a single zero-output-token pass.
- Both adapters return a typed ``DecisionResult`` (``probability(name)``,
  ``choice(name)``, ``score(name)``) and integrate with ``AgentReplayCache`` for
  deterministic sub-millisecond backtest replay.

See :doc:`agents_decisions` for full signatures, multimodal evidence formats,
and runnable OpenAI and Gemini examples.

Point-In-Time Safety
--------------------

The built-in research tools are designed around backtest/live parity:

- indicators return current-bar values only
- SEC filings are gated by filed or accepted datetime
- FRED backtests use vintage observations when ``FRED_API_KEY`` is available
- news tools use the strategy datetime as the cutoff

Evidence packets retain each returned dataset ID beside its source, dates and
query window. Attribute an aggregate to a tool only after the tool returns
that aggregate; rows of individual prices are not a calculated average. When
selecting document links in a backtest, filter by publication date before
sorting or limiting the rows, then inspect the date before opening each link.
Establish this eligibility before reading the linked document; opening a document
known to be from after the backtest time, then discarding it, has already
crossed the time boundary.

Agents prefer dated sources in backtests, but a source with no date at all is
still usable: the agent estimates when it became public from its contents and
context (for example a report covering data through June 30 appeared after June
30), uses it only when that estimate is at or before the backtest time, and says
in its answer that the date is an estimate and why. It never invents a date or
presents an estimate as exact. Live trading applies no publication-date rules:
any current page or file can be read.

For opening option packages, verify the standard leg topology before pricing.
A reversed spread changes the structure; recheck buy/sell sides and strikes
when the calculated debit or credit contradicts the intended package. Closing
sides continue to come from actual signed positions.

.. image:: ../docs/assets/readme/lumibot_point_in_time_tools.png
   :alt: Lumibot point-in-time research tools

This lets agents research during a backtest without accidentally looking into
the future.

Managed model families
----------------------

With managed AI configured, a strategy may select a reviewed family such as
``google/gemini-pro``, ``google/gemini-flash``, ``google/gemini-flash-lite`` or
``openai/luna``. The gateway resolves that family to one exact model on the
first request. LumiBot keeps that model for the entire decision, including
native tool continuations. Later decisions may use a newly reviewed mapping.
For reproducible historical experiments, use an exact model id instead.

Family names require a compatible managed gateway. They are not aliases to
send directly to a provider. BYOK execution continues to require an exact
provider model id; LumiBot does not ignore personal keys or switch billing
routes when authentication fails.

Recoverable Research and Historical News
----------------------------------------

Agent history, indicator and quote reads return a visible limitation when a
candidate lacks data; batch quotes retain available symbols. Execution and
portfolio valuation still require valid data, and an earlier required failure
is never erased by a later research read.

A failed feed or page can be followed by another available feed, publisher
archive or web source. Agents read article bodies before claiming article
research. Historical ``read_document`` results distinguish publication dates
from verification of retrieved versions: without retained-original evidence,
research remains usable with an explicit later-edits limitation. Known future
versions stay excluded. Real-model release cases cover source recovery and
conservative macro vintages, with semantic judges and calibration controls.

An empty observation window does not establish that a dataset is unavailable.
For latest-available research, agents can widen or omit a lower date bound they
chose themselves while preserving the historical ceiling and any user-required
date range. Older observations retain their actual dates and limitations.

For a requested portfolio allocation, compare calculated quantities with actual
fills and finish affordable residuals within the original caps and cash reserve.
Conservative initial execution does not make an affordable missing share a rounding
constraint. Completion evaluations permit verified top-ups while rejecting excess
exposure, round trips, unrelated trades and unobserved fills; they do not impose an
order count absent from the user's task.

``orders_get_status`` and ``orders_wait_for_terminal`` include ``filled_quantity``
and ``remaining_quantity`` when backed by retained order transactions. These fields
allow a later partial fill to be distinguished from an older canceled receipt at the
same average price. Missing history leaves the fields absent, not zero.

Release Eval Cost Ledger
------------------------

The source release eval runner uses a durable, per-model-call spending ledger.
Actor calls, judge calls and continuations reserve their maximum cost before
inference. Missing usage after a failure retains its reservation across resumes;
it is not counted as a free call. This opt-in release-test policy does not alter
ordinary strategy execution or impose a new provider account limit.

Freshness remains 90 days for compatible evidence. Runtime, indicator, broker
and installed SDK changes invalidate the relevant shared fingerprint. See the
repository's ``docs/AGENT_EVALS.md`` for the ledger and resume contract.
