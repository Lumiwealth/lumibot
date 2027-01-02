:seo_title: Charles Schwab API Trading Bot in Python: Stocks, Options & AI Agents (LumiBot)

Charles Schwab API Trading Bot in Python (LumiBot)
==================================================

.. meta::
   :description: Automate Charles Schwab stocks and options in Python with LumiBot. Step-by-step Trader API OAuth setup, .env credentials, runnable code, and AI agent guides.

LumiBot integrates directly with Charles Schwab's *Trader* API for US equities, ETFs, and single-leg options (see the official `Charles Schwab Developer Portal <https://developer.schwab.com/>`__). Everything you need is built in; no external wrapper is required.

.. admonition:: Quick facts
   :class: note

   * **Supported markets:** US stocks, ETFs, and single-leg options (market, limit, stop, stop-limit; experimental OTO/OCO/bracket orders). Multi-leg option spreads, futures orders, and spot crypto are not supported.
   * **Authentication:** Schwab Developer Portal OAuth 2.0 app (access tokens refresh automatically every ~25 minutes; refresh tokens require a quick browser re-login every 7 days).
   * **Backtesting vs. live:** Schwab's Trader API is live-only (no native paper mode); test strategies with :doc:`LumiBot backtesting <backtesting>` or BotSpot's separate free simulated paper account before deploying live on Schwab.
   * **Quick jumps:** :ref:`Prerequisites <schwab-prerequisites>`, :ref:`Environment variables <schwab-environment>`, :ref:`First-time OAuth login <schwab-first-login>`, :ref:`Token life-cycle <schwab-token-lifecycle>`, :ref:`Example Strategy <schwab-example-strategy>`.

.. admonition:: Connect AI, Claude, or ChatGPT to Charles Schwab (BotSpot Guides)
   :class: tip

   Want to connect Schwab to AI assistants or run LumiBot strategies 24/7 in the cloud with automatic OAuth token handling, live order tracking, alerts, and an instant kill switch? Follow the matching step-by-step BotSpot guides:

   * `Connect AI to Charles Schwab Guide <https://botspot.trade/guides/connect-ai-to-charles-schwab?utm_source=documentation&utm_medium=schwab&utm_campaign=lumibot&utm_content=schwab_ai_guide>`_
   * `Connect Claude to Charles Schwab Guide <https://botspot.trade/guides/connect-claude-to-charles-schwab?utm_source=documentation&utm_medium=schwab&utm_campaign=lumibot&utm_content=schwab_claude_guide>`_
   * `Connect ChatGPT to Charles Schwab Guide <https://botspot.trade/guides/connect-chatgpt-to-charles-schwab?utm_source=documentation&utm_medium=schwab&utm_campaign=lumibot&utm_content=schwab_chatgpt_guide>`_
   * `Charles Schwab on BotSpot (Managed Cloud & Broker Connection) <https://botspot.trade/brokers/schwab?utm_source=documentation&utm_medium=schwab&utm_campaign=lumibot&utm_content=schwab_broker_page>`_

.. include:: _snippets/botspot_competition_callout.rst

.. _schwab-prerequisites:

Prerequisites
-------------

1. A Charles Schwab brokerage account **approved for API access**.
2. Register on the `Schwab Developer Portal <https://developer.schwab.com/>`__, open **Dashboard -> Apps -> Create App**, request the **Trader API** product, and wait for manual approval (typically 1 to 3 business days).
3. Copy your **App Key** (Consumer Key), **App Secret** (Consumer Secret), and target **account number**.
4. Enter an exact HTTPS **Callback URL** in your Developer Portal app. For local runs, ``https://127.0.0.1:8182`` is the default.

.. _schwab-environment:

Environment variables
---------------------

.. note::
   **Easy Setup with .env File**

   LumiBot automatically loads your API credentials from a ``.env`` file placed in the same folder as your trading strategy. Add your Schwab credentials and LumiBot detects them automatically.

   .. code-block:: bash

      # .env
      TRADING_BROKER=schwab
      SCHWAB_APP_KEY=your_app_key
      SCHWAB_APP_SECRET=your_app_secret
      SCHWAB_ACCOUNT_NUMBER=your_account_number
      # Must match the exact HTTPS callback URL registered in your Schwab Developer Portal app
      SCHWAB_BACKEND_CALLBACK_URL=https://127.0.0.1:8182
      # Optional: custom token file path (defaults to ./schwab_token.json)
      # SCHWAB_TOKEN_PATH=./schwab_token.json
      # Optional: only for headless first-time bootstrap
      # SCHWAB_TOKEN=your_base64_token_payload

Set these variables in your ``.env`` file, Docker environment, Render secret, or Replit secret:

.. list-table:: Schwab API Credentials
   :widths: 30 50 20
   :header-rows: 1

   * - **Variable**
     - **Description**
     - **Example**
   * - ``SCHWAB_APP_KEY``
     - Your Schwab Developer Portal App Key (Consumer Key). Legacy ``SCHWAB_API_KEY`` still works for backwards compatibility, but new projects should use ``SCHWAB_APP_KEY``.
     - ``abc123xyz``
   * - ``SCHWAB_APP_SECRET``
     - Your Schwab App Secret (Consumer Secret). Required for automatic background token refresh.
     - ``supersecret``
   * - ``SCHWAB_ACCOUNT_NUMBER``
     - The Schwab brokerage account number you want the bot to trade.
     - ``12345678``
   * - ``SCHWAB_BACKEND_CALLBACK_URL``
     - The **exact** OAuth2 callback URL registered in your Schwab Developer Portal app (must be HTTPS and match every character, including any trailing slash). Pair ``https://127.0.0.1:8182`` with a local HTTPS callback listener or manual redirect paste flow, or point to your own HTTPS callback endpoint.
     - ``https://127.0.0.1:8182``
   * - ``TRADING_BROKER`` *(optional)*
     - Set to ``schwab`` to force LumiBot to select Schwab even when other broker credentials exist in your environment.
     - ``schwab``
   * - ``SCHWAB_TOKEN`` *(optional)*
     - Base64url payload string returned by the **first** OAuth login screen. Use only to bootstrap headless environments (Render, Replit, Docker) without a browser.
     - ``<big-string>``

.. important::
   ``SCHWAB_TOKEN`` imports a login payload into the token file when supplied.
   Remove an old bootstrap payload from subsequent starts so it cannot overwrite
   a refreshed file. Automatic access-token refresh still requires an unexpired,
   authorized refresh token and the matching app configuration.

.. _schwab-first-login:

First-time login
----------------

Schwab uses OAuth 2.0 for authentication. By default, LumiBot reads and writes ``schwab_token.json`` in your current working directory (or at ``SCHWAB_TOKEN_PATH`` if set).

* **Desktop / local laptop:** Run ``schwab.auth.client_from_manual_flow(api_key=..., app_secret=..., callback_url=..., token_path="schwab_token.json")`` (using the ``schwab-py`` helper with your app key, app secret, registered ``SCHWAB_BACKEND_CALLBACK_URL``, and target token path), open the printed Schwab authorization URL in your browser, sign in, click **Allow**, and paste the final redirected URL back into the prompt. That writes ``schwab_token.json`` directly so your bot can start and refresh tokens automatically.
* **Headless / cloud (Render, Replit, Docker):** Generate ``schwab_token.json`` locally first via the manual flow above, then upload it into a writable directory on your cloud host (in Docker, mount the parent directory rather than the file itself so atomic token-refresh rewrites succeed) and point ``SCHWAB_TOKEN_PATH`` to that file (or leave it at ``./schwab_token.json``). Alternatively, supply a one-time base64url bootstrap payload in ``SCHWAB_TOKEN`` for the first boot, then remove ``SCHWAB_TOKEN`` once ``schwab_token.json`` is written so an old payload never overwrites refreshed tokens.
* Optional callback route override: ``SCHWAB_REDIRECT_URI=https://YOUR_DOMAIN/schwab-login``.
* Keep ``schwab_token.json`` private (mode ``600``) and never commit it to Git.

.. _schwab-token-lifecycle:

Token life-cycle
----------------

* Access tokens expire after ~30 minutes; refresh tokens expire 7 days after creation (or earlier if authorization is revoked).
* LumiBot configures an ``OAuth2Session`` with ``auto_refresh_url`` so access tokens refresh automatically in the background every ~25 minutes and rewrite ``schwab_token.json`` atomically (mode ``600``).
* If Schwab rejects an access token mid-run (HTTP 401) while LumiBot manages refresh, LumiBot refreshes the token once and retries that request once. If the refresh fails or the retry is rejected again, HTTP 401 is returned and logged with no infinite retry loop.
* In managed environments where a trusted parent process owns broker OAuth refresh, set ``LUMIBOT_OAUTH_REFRESH_MODE=external``. LumiBot then strips refresh-token fields from child state, never calls Schwab's refresh endpoint, and reloads the atomically replaced access-token-only file on HTTP 401.
* Failed input, metadata preparation, SDK startup errors, or HTTP 401 preserve the existing ``schwab_token.json`` file instead of deleting credentials automatically. An unusable account hash cannot mark the broker ready, and failed initialization stops its proactive refresh task.
* Access-token refresh does not create an indefinitely renewable login: once the 7-day refresh token expires or is revoked, complete the normal browser authorization again.

If you prefer the managed path, `BotSpot <https://botspot.trade/sales?showLogin=1&utm_source=documentation&utm_medium=schwab&utm_campaign=lumibot&utm_content=managed_schwab_text&prompt=I%20want%20to%20connect%20Schwab%20and%20run%20a%20Lumibot%20strategy%20on%20BotSpot.%20Please%20help%20me%20set%20up%20broker%20connections%2C%20monitoring%2C%20and%20paper%20or%20live%20deployment.>`_ lets you connect Schwab through the website, test on BotSpot's free simulated paper account or deploy live LumiBot strategies on Schwab, and get managed token refreshes, live order tracking, alerts, audit history, and an instant kill switch.

.. include:: _snippets/botspot_mcp_callout.rst

.. _schwab-example-strategy:

Example Strategy
----------------

Create a ``.env`` file with your Schwab credentials (above), then save and run ``main.py``:

.. code-block:: python

   from lumibot.traders import Trader
   from lumibot.strategies.strategy import Strategy


   class MySchwabStrategy(Strategy):
       def initialize(self):
           self.sleeptime = "1D"
           self.symbol = "SPY"

       def on_trading_iteration(self):
           last = self.get_last_price(self.symbol)
           self.log_message(f"Last price for {self.symbol}: {last}")
           asset = self.create_asset(self.symbol)
           order = self.create_order(asset, 1, "buy")
           self.submit_order(order)


   if __name__ == "__main__":
       trader = Trader()
       strategy = MySchwabStrategy()
       trader.add_strategy(strategy)
       trader.run_all()

Option contract snippet
^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   from lumibot.entities import Asset

   last = self.get_last_price("SPY")
   chains = self.get_chains(Asset("SPY"))

   first_expiry = chains.expirations("CALL")[0]
   atm_strike = min(chains.strikes(first_expiry), key=lambda s: abs(s - last))

   contract = Asset(
       symbol="SPY",
       asset_type=Asset.AssetType.OPTION,
       expiration=first_expiry,
       strike=atm_strike,
       right=Asset.OptionRight.CALL,
   )
   order = self.create_order(contract, 1, side="buy")
   self.submit_order(order)

.. include:: _snippets/botspot_cloud_hosting_callout.rst

Supported functionality
-----------------------

* Equities and ETF trading (market, limit, stop, stop-limit).
* Single-leg options (buy/sell, open/close).
* OTO / one-triggers-other orders for single stock/ETF and option parent/child orders (experimental; live broker validation recommended before production use).
* OCO / one-cancels-other and bracket orders for single stock/ETF and option orders (experimental; live broker validation recommended before production use).
* Streaming quotes for equities/options.
* Historical bars for equities, ETFs, and option contracts (OCC symbol). Futures candle history is not requested. Crypto is not on this API.

Multi-leg option spreads and futures trades are not yet implemented.

Supported Assets & Order Types
------------------------------

.. list-table:: Supported Asset Classes and Order Types
  :widths: 20 15 15 15 15 20
  :header-rows: 1

  * - **Asset**
    - **Market**
    - **Limit**
    - **Stop**
    - **Stop-Limit**
    - **Advanced**
  * - Stocks/ETFs
    - Yes
    - Yes
    - Yes
    - Yes
    - OTO/OCO/bracket (experimental)
  * - Options
    - Yes (buy/sell, open/close)
    - Yes
    - No
    - No
    - OTO/OCO/bracket (experimental)
  * - Futures
    - No (quotes only)
    - No
    - No
    - No
    - No
  * - Crypto
    - No
    - No
    - No
    - No
    - No

- Multi-leg/spread options are not yet implemented in LumiBot.
- Schwab OTO, OCO, and bracket orders use Schwab's trigger and one-cancels-other support and should be live-tested with the target account and order shape before relying on them in production.
- **Futures trading is not supported; only streaming quotes are available.**

Live trading vs. testing before going live
------------------------------------------

LumiBot's Schwab broker connects directly to Schwab's live Trader API and submits real orders when you run a strategy live.

- Test every strategy first with :doc:`LumiBot backtesting <backtesting>` or a separate simulated paper account (such as BotSpot's free simulated paper account or :doc:`Alpaca paper <brokers.alpaca>`).
- Verify your position sizing and order parameters before scaling live capital on Schwab.

Order lifecycle and rejection details
-------------------------------------

Stock orders and replacements preserve fractional quantities rather than
rounding down to whole shares. For example, a request for ``0.0436`` shares
stays ``0.0436``, and ``1.0436`` stays ``1.0436``. Whole-share quantities remain
integers. Nonpositive, nonfinite, or numerically unrepresentable quantities
fail before submission instead of sending a different quantity.

This preserves the requested quantity; it does not guarantee fractional trading
eligibility through the Trader API. Schwab determines account, security, order
type, and session eligibility. Submission rejections remain visible through the
order error callback. Rejected cleanup orders do not close the position.

Broker order observations preserve Schwab's rejection description, including
observations recovered by a direct order lookup and errors deferred during
synchronization. A rejected cancellation is reconciled against the broker's
order state: an already-filled order produces fill evidence, while an
already-canceled order produces cancellation evidence. Other cancellation
errors remain visible. Partial fills reported with a cancellation are processed
before the cancellation callback.

Short sales and time in force: Schwab refuses GTC short sales on
hard-to-borrow stocks. A stock short sale created without ``time_in_force`` is
therefore sent as DAY, the same default as Schwab's own trading screens. Pass
``time_in_force="gtc"`` when a short should rest overnight; an explicit choice
is always kept. ``order.time_in_force_defaulted`` tells whether the strategy
chose. See :doc:`common_mistakes`.

Open orders after a restart
---------------------------

Schwab reports every order on the account, not only the ones your strategy
placed, and its order data carries no strategy tag. LumiBot therefore treats an
order as your strategy's own only if this strategy placed it in this run, or if
it restores it from the strategy's own saved state after a restart.

* **Restart with variable backup enabled** (``db_connection_str`` or scheduled
  state): the strategy restores the open orders it placed, from the checkpoint
  saved with its variables. The checkpoint is restored only for the same broker,
  the same account and the same strategy name. Fills and cancellations of those
  orders reach ``on_filled_order`` and ``on_canceled_order`` as before.
* **Other open orders on the account** (manual orders, other bots, orders the
  strategy cannot restore) are never adopted. LumiBot logs one warning naming
  them. They stay live at Schwab and can still fill there; cancel or manage them
  at the broker.
* **One-time gap when upgrading from 4.6.52 or earlier:** orders opened before
  the upgrade have no checkpoint, so after the first restart they are named in
  that warning instead of being managed. Older versions adopted every open order
  on the account as the strategy's own, including other bots' and manual orders,
  which could fire the wrong strategy's callbacks.
* **Launchers** that run several bots can set ``broker.order_ownership_id`` to a
  stable value per bot. A checkpoint is then restored only by the instance with
  the same id.
* Two running instances with the **same strategy name** sharing one variable
  store are not supported: they share one checkpoint, just as they share their
  variables. Give each instance its own name or variable store.

Repeated immediate account-stream disconnects use increasing retry delays,
capped at 30 seconds. A login alone does not reset the retry delay; a connection
must remain healthy for at least 60 seconds. This reduces reconnect storms but
does not remove provider connection or authentication restrictions.

Several bots on one Schwab login
--------------------------------

Schwab allows **one order stream per login** at a time (streamer error code 12,
``CLOSE_CONNECTION``). When a second bot, app or notebook signs in with the same
login, the two would otherwise keep closing each other's stream every few seconds.
LumiBot stops that fight: when Schwab answers code 12, or after three stream
sessions in a row end within a minute, the bot

* logs one warning that starts with ``[SchwabLifecycle] account_activity_stream_shared_login``,
* keeps trading, and checks the status of its own working orders every
  ``SCHWAB_ORDER_POLL_SECONDS`` (default 2 seconds, never faster than 1 second;
  no requests when it has no working orders),
* tries the stream again every 10 minutes, and logs
  ``account_activity_stream_recovered`` when it gets it back.

What is slower: fills and cancels are seen on the next poll instead of the
moment Schwab sends them (up to the poll interval later). Bots on separate
Schwab logins are not affected.

Cash activity history
---------------------

``broker.get_cash_events(since=aware_datetime, limit=5000)`` reads recent
transactions through the existing authenticated Schwab client. Omitting
``since`` requests the most recent 60 days as a bounded default. Explicit older
starts use contiguous windows of at most 365 days, within the official endpoint's
one-year request maximum. That maximum does not establish historical retention.
Dates require a timezone. The method does not start a strategy or place orders.
The query selects cash, journal and dividend/interest categories. Security
receive/deliver activity is outside this cash API; its zero cash amount does
not establish the value of an in-kind transfer. This method alone cannot
establish complete external-capital coverage for such an account.

ACH, cash and wire movements retain their signed amount and stable provider
activity ID. Dividends and interest remain investment income; trade proceeds
and embedded commissions are not external capital. Exact Schwab bank-sweep and
cash/margin subaccount-transfer labels remain non-external journals. Unambiguous
pure-currency account-to-account cash journals (such as internal/online cash
transfers, journaled funds, MoneyLink transfers, and IRA/Roth contributions,
distributions, rollovers, and conversions) are normalized as external deposits
or withdrawals, and federal or state IRA tax withholding entries
(``FED INC TAX WHLD IRA``, ``STATE INC TAX WHLD IRA``, ``ST INC TAX WHLD IRA``)
are classified as external tax outflows, not investment losses. Unknown journals,
in-kind transfers, currency conversions, explicit correction/unknown activity
actions and non-final transaction statuses
raise an explicit error rather than fabricating a zero cash flow.

Saturated responses and timed-out large windows are divided into overlapping date windows and deduplicated
by activity ID. Provider failures, conflicting observations and limits that
would discard events fail explicitly. Currency must be present in the provider
cash instruments. A returned list, including an empty list, is event evidence;
it does not independently certify historical coverage or server persistence.

Deposits, withdrawals and account transfers
-------------------------------------------

Schwab cash history uses the existing authenticated brokerage client. Signed
cash amounts and stable provider transaction IDs distinguish deposits,
withdrawals, internal journals, income, fees and adjustments. The adapter
audits non-trade transaction categories, uses bounded requests within Schwab's
one-year request maximum and subdivides saturated or timed-out windows.
Trade proceeds are not external funding.

Use ``get_cash_event_sync(since=..., limit=...)`` when completeness matters.
It preserves known cash while reporting unresolved journals, corrections or
in-kind transfers as partial. It does not infer the capital value of securities
from cost basis or a zero cash amount. A failed provider read is unavailable,
not a complete empty history. The default 60-day lookback does not certify
all-time retention.

Audited windows match the SDK's whole-second precision. Requests overlap each
inclusive start by one second within the one-year request bound; normalized
events are filtered to the declared start-inclusive/end-exclusive window.
See :doc:`cash_accounting` for funding receipts, batch retries and one-shot
account snapshots. These methods retrieve/report history and do not initiate
cash or security transfers.

Order and position freshness
----------------------------

In live trading, LumiBot refreshes broker state before returning from:

* ``self.get_order(order_id)``
* ``self.get_orders(...)``
* ``self.get_position(asset)``
* ``self.get_positions()``
* ``self.get_cash()``
* ``self.get_portfolio_value()``

After submitting an order, use direct order lookup when checking that exact
order:

.. code-block:: python

   submitted = self.submit_order(order)
   latest = self.get_order(submitted.identifier)

Schwab can expose a just-submitted order through direct lookup before it appears
in the broad account order list. If your strategy must use ``self.get_orders(...)``
immediately after submitting, add a short LumiBot sleep first:

.. code-block:: python

   submitted = self.submit_order(order)
   self.sleep(1, process_pending_orders=True)
   active_orders = self.get_orders(statuses=Order.ACTIVE_STATUSES)

Use enum status filters for active/open order checks:

.. code-block:: python

   active_orders = self.get_orders(statuses=Order.ACTIVE_STATUSES)

Do not use raw string status filters. For duplicate-order guards, filter by
active status and by the exact asset or option contract.

Simple stock and single-leg option ``self.modify_order(...)`` calls use Schwab's
replace-order endpoint. Schwab returns a new broker order id for the replacement;
LumiBot updates the order object's ``identifier`` and keeps the old id in
``previous_identifiers``. For timeout logic where the intended behavior is to
remove the order, prefer ``self.cancel_order(order)`` instead of modifying the
order into a different price. A successful cancel response is acceptance, not
terminal confirmation: the order remains active with ``CANCELLING`` status
until Schwab later reports ``CANCELED``, ``FILLED``, ``EXPIRED``, or a
rejection/error. Do not put an immediate direct order read in front of the
cancellation deadline.

Schwab account history can include rows that are not ordinary strategy orders,
such as mutual funds, sweep/cash-equivalent records, bonds, option exercise
records, or future Schwab asset/order/status values. LumiBot preserves
representable unknown Schwab records as ``Asset.AssetType.UNKNOWN``,
``Order.OrderType.UNKNOWN``, ``Order.OrderSide.UNKNOWN``, or
``Order.OrderStatus.UNKNOWN`` instead of failing the whole broker refresh.

If Schwab cannot return fresh cash or portfolio value, ``self.get_cash()`` and
``self.get_portfolio_value()`` return ``None`` and leave cached values unchanged.
Do not treat ``None`` as zero.

Fast cancellation and request budgets
-------------------------------------

For rejected or expired orders, the strategy's error callback receives the
original Schwab status and its rejection description when the broker supplies
one. If no description is available, the error reports the status alone;
LumiBot does not infer a rejection reason. Repeated terminal snapshots do not
produce duplicate error callbacks.

Separate three measurements when implementing a cancel-after deadline:

* the local time at which the strategy dispatches ``cancel_order``;
* the HTTP response time for the cancel request;
* the later broker-terminal outcome such as ``CANCELED`` or ``FILLED``.

The strategy controls the first measurement. It cannot guarantee the other two
at an exact deadline.

Use a configurable ``cancel_after_seconds`` policy and an absolute
``time.monotonic()`` deadline. Do not use one fixed timeout for every strategy.
Finish expensive chain, quote, and liquidity work before submission; then
process local pending order events while waiting for the deadline:

.. code-block:: python

   deadline = time.monotonic() + cancel_after_seconds
   while time.monotonic() < deadline and order.is_active():
       remaining = deadline - time.monotonic()
       self.sleep(min(0.05, remaining), process_pending_orders=True)

   if order.is_active():
       self.cancel_order(order)

The short ``self.sleep`` calls above process local queued events. They are not
broker polls. Avoid calling ``self.get_order`` every fraction of a second or
placing a broker read immediately before the deadline. Use a bounded exact-order
read later for a missed callback, restart/reconnect, or ambiguous cancel result.

``on_filled_order`` is the fast path for a fill and already includes the filled
order. ``on_canceled_order`` reports terminal cancellation; it does not initiate
the cancel. ``cancel_order`` may return before the queued
``on_canceled_order`` callback runs. Route callbacks and later reconciliation
through one idempotent reducer keyed by the broker order identifier or a stable
causal group.

These ``on_*`` methods are lifecycle callback methods: LumiBot invokes them
after broker observations. ``on_partially_filled_order(position, order, price,
quantity, multiplier)`` receives the newly observed fill delta in ``quantity``;
it is not cumulative across callbacks. A later ``on_filled_order`` receives the
remaining fill delta and must share the same idempotency state.

Schwab keeps a partly executed order ``WORKING`` and reports its executions
beside it. LumiBot shows such an order as partially filled while it is still
open: ``order.status`` is ``partial_fill``, ``order.filled_quantity`` is the
quantity executed so far, ``order.get_fill_price()`` is the average price so
far, and ``on_partially_filled_order`` runs once for each new executed amount
with that amount's own price. Seeing the same execution again (a stream wake,
then a REST read) runs nothing. ``on_filled_order`` runs exactly once, with the
last remaining amount, when Schwab reports ``FILLED``. A hedge sized from the
fill can therefore follow each partial fill instead of waiting for the end.

LumiBot uses Schwab account-activity WebSocket messages to wake exact reads of
locally tracked active orders. REST snapshots and stream-triggered observations
feed one serialized transition reducer, including after login or reconnect. A
30-second broad history poll remains as a healing fallback. This is deliberately
not one-second broad polling: one-second polling multiplies request pressure and
does not remove fill/cancel races.

The REST and account-activity clients share the same refreshable OAuth token
metadata. A token refresh updates the shared token object in place, so a later
stream login or reconnect uses the current access token instead of maintaining
a second credential owner.

Scope blocking to the strategy's actual risk invariant. A cancel-pending order
must block a conflicting replacement for the same exposure. Independent symbols
may continue when capital and risk policy permit. Unknown broker state is not
terminal, but it does not automatically require a strategy-wide freeze.

Schwab developer applications have an application-level order limit for make,
cancel, and replace requests per minute. Treat throttling as an aggregate
broker-call budget across market data, order lists, exact reads, submits,
cancels, and replaces. Do not infer a universal requests-per-second guarantee.
See the `schwab-py order-limit documentation
<https://schwab-py.readthedocs.io/en/latest/getting-started.html#order-limit>`_
and :doc:`lifecycle_methods.on_canceled_order`.

When Schwab returns HTTP 429, LumiBot honors ``Retry-After`` when present and
otherwise applies bounded exponential backoff with jitter for that endpoint
family. A throttled read returns no new observation and never converts the
tracked order to a terminal status.

The same wait applies to order submits and to every market-data request.
Quotes, option chains (``get_chains`` and ``get_chain_full_info``) and price
history share one market-data wait: a 429 on any of them pauses all of them.
``Retry-After`` may be a number of seconds or an HTTP date; LumiBot waits at
least 0.25 seconds and at most 60 seconds. Until the wait ends:

* ``get_quote`` returns ``None`` and ``get_quotes`` raises ``ConnectionError``
  saying how many seconds remain. No request is sent and no quote is invented.
* A submitted order is not sent. It goes to the error state with the message
  "Schwab rate limit (HTTP 429) still in effect; nothing was sent. Retry after
  N seconds." It is never dropped silently, so the strategy can decide when to
  submit again.

A strategy that loops every second therefore sends at most one request per
wait window instead of one per loop.

``get_chains`` returns ``{}``, ``get_chain_full_info`` raises
``ConnectionError`` and ``get_historical_prices`` returns ``None`` during the
wait, each without a request. ``get_last_prices`` asks for all assets in one
quote request per 50 symbols (a 20-stock and 20-option scan is 1 request, not
40). A rate-limited batch is never split into one request per symbol: every
price in it is ``None`` and the error is logged. The options helper treats a
rate-limited batch of strike quotes the same way.

Fewer requests for scanners
---------------------------

A scanner that reads quotes, orders and option chains on every pass no longer
pays one Schwab request for each of them. Measured on a real Schwab account with
an unchanged 5-symbol scanner: 18 requests and 10.5 seconds per pass before, 1
request and 0.3 seconds after; 20 symbols: 3 requests and 2.2 seconds per pass.

* **Quotes asked for together.** At the start of each live iteration LumiBot asks
  Schwab in one request (up to 250 symbols) for every stock and option the
  strategy quoted in its last two iterations. ``get_quote`` and ``get_quotes``
  then answer from memory while the quote is younger than
  ``LUMIBOT_QUOTE_MAX_AGE`` seconds (default ``1``) and set
  ``quote.cache_age_seconds`` so you can see how old it is. A missing quote is
  never remembered. ``LUMIBOT_QUOTE_MAX_AGE=0`` asks for every quote separately.
* **Option chains kept for 15 minutes.** ``get_chains`` (expirations and strikes,
  no prices) is fetched once per underlying per ``LUMIBOT_CHAINS_CACHE_SECONDS``
  (default ``900``; ``0`` fetches every call). Every call gets its own copy, and
  after 4:00 PM New York time today's expiration is removed from a kept chain.
* **No order list or account read while nothing can change.** LumiBot skips the
  order-list and account reads before an iteration (and the order list on
  ``get_orders()``) only when all of these hold: no order is unknown or still
  working; nothing was submitted, changed, canceled or filled and the account
  stream reported nothing since the last good reads; no order was canceled,
  rejected or expired in the last 2 minutes (a late fill can still come); no
  submit in the last 5 minutes ended without a Schwab order id (a timeout can mean
  the order is live); and the last good read is under
  ``LUMIBOT_IDLE_SYNC_MAX_AGE`` seconds old (default ``30``; ``0`` always reads).
  Before any submit or modify that follows a skipped read, the order list,
  positions and cash are read first. Your own ``get_position``,
  ``get_positions`` and ``get_cash`` calls read Schwab (only the sync before
  each iteration is skipped), so a sale by hand, an assignment or a dividend is
  seen even while the account stream is down. ``max_age=0`` also skips the
  1 second account-read reuse. ``max_age=0`` on
  ``get_order``, ``get_orders``, ``get_position`` and ``get_positions`` always
  reads. An order placed by hand on another screen is seen at the latest after
  that maximum age (sooner when the account stream reports it).
* **A submit that timed out is found again.** If Schwab took an order but its
  answer never arrived (timeout, server error, missing order id), LumiBot keeps
  reading the order list for 5 minutes and re-attaches the Schwab order that
  matches it exactly: same asset, side, quantity, order type, limit and stop
  price and time in force, working or filled, entered between 5 seconds before
  the submit started and 5 seconds after it ended. An order with no entry time,
  a canceled or rejected order, or a person's identical order placed later is
  never re-attached. From then on it
  has its Schwab id: fills, cancels and callbacks work. If two Schwab orders
  match, LumiBot does not guess: it logs an error naming both, keeps reading and
  sends nothing. LumiBot never resends a submit by itself; a strategy that
  retries after an error should first check ``get_orders(max_age=0)``.
* **An error on submit does not always mean no order.** When Schwab accepts a
  submit but returns no order id, or the reply times out, LumiBot reports the
  order as an error (``on_error_order``), but the order may still be live at
  Schwab. LumiBot re-attaches it if exactly one matching Schwab order appears
  within the 5 minute watch window above. Do not resubmit from
  ``on_error_order`` without first checking ``get_orders(max_age=0)``, or you
  can end up with two live orders.

.. code-block:: python

   class Scanner(Strategy):
       def on_trading_iteration(self):
           for symbol in self.parameters["symbols"]:
               quote = self.get_quote(Asset(symbol))  # one request per pass, not per symbol
               # quote.cache_age_seconds says how old it is (0 when just fetched)

For a whole list at once, ``get_quotes`` is still the most direct call. Option
quotes returned by ``get_quote`` and ``get_quotes`` also expose Schwab's
normalized Greeks (``delta``, ``gamma``, ``theta``, ``vega``, ``rho``, and
``implied_volatility``, with ``-999`` sentinels filtered out) under
``quote.raw_data["greeks"]`` without extra follow-up requests.

Several bots on one Schwab app share Schwab's limit of about 120 requests per
minute. A scanner with a 1-second ``sleeptime`` still asks for its quotes once per
second (about 60 requests a minute), so more than one such bot per app needs a
longer ``sleeptime`` or ``LUMIBOT_QUOTE_MAX_AGE``. Streaming quotes, which would
need no quote requests once subscribed, are the next step and not built yet.

Speed summary in the logs
-------------------------

Every minute a live strategy logs one line that starts with ``[SpeedSummary]``:
seconds per trading iteration, Schwab requests per minute (and seconds spent
waiting for the request budget), and how many milliseconds each order step took:
submit to Schwab's answer, submit to the fill being seen, fill to your
``on_filled_order``, and fill to your next order. A ``[QuoteCache]`` line says how
many quotes were served from memory and the oldest age served. Read them to see
where the time goes before changing a strategy. ``LUMIBOT_SPEED_SUMMARY_SECONDS``
sets the interval (``0`` turns it off).

Faster reaction to fills
------------------------

* **Next iteration right after a fill (opt-in).** Set
  ``wake_iteration_on_fill = True`` on the strategy class and, when an order fills
  and no iteration is running, LumiBot runs the next iteration at once instead of
  waiting out ``sleeptime``. It is off by default because a strategy that places an
  order in every iteration (a daily or DCA strategy) would place it again. Partial
  fills wake only with ``wake_iteration_on_partial_fill = True``. A running
  iteration is never interrupted, and a fill that arrives while an iteration is
  running does not wake the next one: that iteration starts after ``sleeptime`` as
  usual. Time-critical orders such as a hedge are best sent from
  ``on_filled_order`` (or ``on_partially_filled_order``) itself.
* **Filled orders are final.** ``get_order(id)`` and ``get_orders(identifiers=[...])``
  return an order that is already completely filled without asking Schwab again.
  Canceled and rejected orders are still refreshed, because a late fill can arrive.
* **How fresh is a status?** Every order has ``status_updated_at`` (UTC time its
  status really changed), ``status_checked_at`` (UTC time a Schwab read last
  confirmed it) and ``status_source`` (``"rest"`` once Schwab reported it). Check
  them before acting on a status that matters, for example before sizing a hedge.

Request budget per process
--------------------------

LumiBot also paces itself so it does not reach Schwab's limit in the first
place. Each Schwab client keeps a per-minute budget shared by the broker and
its data source:

* ``SCHWAB_REQUESTS_PER_MINUTE`` (default ``100``): total requests this process
  may send per minute. ``0`` turns pacing off.
* ``SCHWAB_ORDER_RESERVED_REQUESTS_PER_MINUTE`` (default ``20``): part of the
  budget that only order traffic may use. Order sends, replaces, cancels and
  order reads are never refused by the budget; at worst they wait for the next
  token. Quote polling can never use the reserve, so it cannot starve orders.
* ``SCHWAB_MARKET_DATA_MAX_WAIT_SECONDS`` (default ``2``): how long a
  market-data request waits for budget before it fails with a
  ``RateLimitedError`` (a ``ConnectionError``) saying when to retry. Account and
  position reads wait up to 30 seconds.

The same keys may be passed in the broker config, which wins over the
environment. When one Schwab developer app is shared by several bots or
accounts, give each process a share, for example 120 divided by the number of
processes that run at once.

Is the limit per app or per account?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Schwab's own Trader API pages are behind the developer-portal login and do not
state this publicly. What public sources say (checked 2026-11-22):

* schwab-py's setup guide calls the Order Limit "the number of order-related
  requests your app will be permitted to place each minute" and recommends 120:
  https://schwab-py.readthedocs.io/en/latest/getting-started.html#order-limit
* Some third-party write-ups describe it as a per-account order throttle,
  configurable from 0 to 120 per minute:
  https://mylinedchart.com/resources/articles/schwab-api-rate-limits-and-token-expiry
* Market data is widely reported at about 120 requests per minute, for example
  https://wealth-lab.com/Discussion/11228

The sources disagree and none is Schwab itself, so LumiBot assumes the
stricter case: the limit belongs to the app and every bot or account using that
app shares it. Size ``SCHWAB_REQUESTS_PER_MINUTE`` for that case unless Schwab
confirms per-account limits for your app.

An authorized local sample of 16 successful cancel HTTP responses ranged from
228 ms to 444 ms, with a 302.5 ms median and 444 ms 95th percentile. This small
sample is not a Schwab service-level guarantee and does not measure terminal
callback visibility. Do not choose a strategy deadline by multiplying these
observations.

Market Data
-----------

- Real-time quotes, last price, and option chains work for equities and options. A live read on 2026-09-22 returned SPY quotes around 774 and an SPY 775 call quote around 0.10. Current quotes include bid and ask. Price-history candles do not.
- Daily candles for SPY went back through a 20-year request (2006-09-27 to 2026-09-22, 5027 bars). The every-day helper, which asks for twenty years of daily bars, returned 8469 bars from 1993-01-29 through 2026-09-22. One-minute bars capped at 2026-08-07 even when 90 days were requested. Thirty-minute bars for a one-year request started 2026-01-05. Schwab has no 60-minute frequency and no second bars. LumiBot's hour timestep asks for 30-minute candles and says so. A second timestep returns no bars.
- Price-history candles are last-trade OHLC plus volume and datetime. A live read of SPY stock daily bars and of an SPY option daily series returned only those keys. There is no historical bid or ask on the candle. Days with no trade come back as gaps. Live ``get_quote`` still returns bid and ask. LumiBot does not invent quote bars to fill those gaps.
- Option quotes, last price, chains, and candles work. History is the life of that contract, not a fixed bar cap and not the years requested. The request has to use the OCC symbol. The SPY 775 call expiring 2026-09-22 had 11 daily bars from 2026-09-08. The SPY 775 call expiring 2027-09-17 quoted at 68.31 (bid 67.75, ask 69.63). A 30-day daily request returned 20 bars from 2026-08-25. One-year, two-year, and five-year daily requests all stopped at 95 bars from 2026-03-26. One-minute bars existed and were thin: 227 bars back to 2026-08-06. The Jan 2029 775 call quoted at 126.11 and had 3 daily bars from 2026-09-18.
- A Tesla check on the same day showed less history, not more. The TSLA 380 call expiring 2027-09-17 quoted at bid 76.6, ask 77.3, last 77.14. A 30-day daily request returned 21 bars from 2026-08-24. One-year, two-year, and five-year daily requests all stopped at 72 bars from 2026-05-19. One-minute bars over 48 days returned 194 bars from 2026-08-06. The TSLA 380 call expiring 2029-01-19 quoted at bid 120.0, ask 126.0, last 124.58, and had 5 daily bars from 2026-09-16 plus 34 one-minute bars from the same day. The SPY 95-bar stop is that contract's listing, not an API limit.
- Equity tickers stay equity tickers. ``Asset("BTC")`` and ``Asset("ETH")`` still request ``BTC`` and ``ETH``, and those can be priced and traded as stocks. A live read on 2026-09-22 showed ticker ``BTC`` is the Grayscale Bitcoin Mini Trust ETF (last price 38.265, asset type EQUITY) and ticker ``ETH`` is the Grayscale Ethereum Staking Mini ETF (last price 26.355). ``DOGE`` and ``SOL`` had no instrument. ``LTC`` and ``BCH`` are unrelated stocks. Description search found no spot bitcoin or ethereum pair. The ``$BLX`` and ``$ELX`` indexes stopped on 2023-10-30.
- Only ``asset_type`` crypto is refused. ``get_historical_prices`` and ``get_quote`` for a crypto asset return no bars and do not call Schwab. Spot bitcoin cannot be quoted, charted, or bought through this API. LumiBot's order builder rejects ``asset_type`` crypto before any order HTTP call. A stock order for ticker ``BTC`` is an ETF order. No order was sent.
- Futures quotes can stream. Futures candle history is not requested.
- No extra entitlements required for individual developers.

Bulk option snapshots
---------------------

``Strategy.get_chain_full_info`` uses one Schwab option-chain request for the
selected expiration, returning both calls and puts with bid, ask, last, sizes,
volume, open interest, Greeks, and provider ``quote_time`` / ``trade_time``.
This avoids reconstructing the chain with one price request per contract.
The API is unchanged; the Schwab data source supplies the efficient implementation.

.. code-block:: python

   underlying = self.create_asset("SPY")
   # Select expiration using the strategy's existing expiry policy.
   snapshot = self.get_chain_full_info(underlying, expiration)
   calls = snapshot[snapshot["option_type"] == "CALL"] if not snapshot.empty else snapshot

The response is a snapshot, not a stream or a promise of fresh executable prices.
Check provider timestamps, missing bid/ask, spread and liquidity before acting.
The snapshot also retains ``is_delayed``, ``non_standard``, ``multiplier`` and
``deliverables`` when supplied; a strike alone does not identify a standard
100-share contract.
Missing values remain missing; they are not replaced with zero or the current time.
Apply the strategy's original eligibility and pricing formulas to the returned
rows. A fresh decision may require a fresh snapshot. Do not retain prices across
scans indefinitely. ``strike_min`` and ``strike_max`` filter inclusively.
HTTP failures raise ``ConnectionError`` rather than returning an apparently empty
market. An empty successful chain returns an empty DataFrame.

Rate Limits & Token Expiry
--------------------------

- Schwab developer applications expose a configurable **order limit**: the
  number of make, cancel, and replace requests the app may place per minute.
  The application's configured value is authoritative for that app.
- Schwab may return HTTP 429 when a request budget or burst limit is exceeded.
  Respect ``Retry-After`` when present; otherwise use bounded exponential
  backoff with jitter.
- Do not rely on a universal data-requests-per-minute or trade-requests-per-second
  value. Budget all broker endpoint families and measure the target app's
  actual behavior.
- Access tokens expire after 30 minutes; refresh tokens after 7 days.

Troubleshooting & Known Issues
------------------------------

- **401/400 errors at login** usually mean your callback URL does not match the value in the Developer Portal **exactly** (including any trailing slash).
- Initial OAuth requires browser login every 7 days.
- ``token.json`` must be unique per account/app, secured with ``chmod 600``, and kept out of version control.
- Do not leave ``SCHWAB_TOKEN`` set after initial bootstrap while ``SCHWAB_APP_SECRET`` is active: every start overwrites ``token.json`` with the original payload. A live check on 2026-09-22 forced the access token to look expired, and LumiBot refreshed it without another login.
- OTO, OCO, and bracket advanced orders are experimental.
- Use separate apps for sandbox and production.
- **Attempting to place a futures order returns HTTP 400 "Unsupported instrument".**
- **No official docs for futures endpoints; implementation is subject to change.**

Frequently asked questions
--------------------------

Does Charles Schwab have an API for trading?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Yes. Schwab offers the Trader API through the `Schwab Developer Portal <https://developer.schwab.com/>`__. You need a Schwab brokerage account and an app that Schwab approves for the Trader API.

LumiBot connects to that API directly, so your Python strategy can read prices and place stock, ETF and option orders in your Schwab account.

Can I run an automated or AI trading bot on my Schwab account?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Yes, with LumiBot or through BotSpot. LumiBot is an open-source Python library, not a Schwab product. You write a strategy, and LumiBot sends its orders through Schwab's Trader API.

Strategies can use plain rules or AI agents. See :doc:`agents` for AI agent strategies, or follow the step-by-step `Connect AI to Charles Schwab guide <https://botspot.trade/guides/connect-ai-to-charles-schwab?utm_source=documentation&utm_medium=schwab&utm_campaign=lumibot&utm_content=schwab_faq_ai_guide>`__ and `Connect Claude to Charles Schwab guide <https://botspot.trade/guides/connect-claude-to-charles-schwab?utm_source=documentation&utm_medium=schwab&utm_campaign=lumibot&utm_content=schwab_faq_claude_guide>`__.

How do I get a Schwab API key?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Register on the `Schwab Developer Portal <https://developer.schwab.com/>`__, create an app, request the Trader API product, and enter an HTTPS callback URL. After Schwab approves the app, copy the App Key and App Secret from the app details.

Approval is manual and can take a few days. Wait until the app is fully ready before you try to log in.

What environment variables does LumiBot use for Schwab?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Set ``SCHWAB_APP_KEY``, ``SCHWAB_APP_SECRET``, ``SCHWAB_ACCOUNT_NUMBER`` and ``SCHWAB_BACKEND_CALLBACK_URL``. ``SCHWAB_TOKEN`` is optional and only helps the first start on a server with no browser.

Add ``TRADING_BROKER=schwab`` if keys for other brokers are also set.

What is the Schwab API rate limit?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Each Schwab developer app has an order limit. It is the number of place, cancel and replace requests the app may send per minute, and you set it on your app.

Schwab may answer with HTTP 429 when you send too many requests. Wait for the time in ``Retry-After`` if it is given, or back off and try again. Do not assume one fixed limit for data requests.

Can I paper trade with the Schwab API in LumiBot?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The LumiBot Schwab broker has no paper trading setting. It trades the account in ``SCHWAB_ACCOUNT_NUMBER``.

To try a strategy without risking money, run a backtest first. See :doc:`backtesting`.

How often do I need to log in to Schwab again?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Access tokens last about 30 minutes, and LumiBot refreshes them for you. Refresh tokens expire 7 days after they are created, or sooner if access is revoked.

When the refresh token expires, repeat the browser login once.

What can I trade on Schwab with LumiBot?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Stocks, ETFs and single-leg options. Stock orders can be market, limit, stop or stop-limit. OTO, OCO and bracket orders are experimental.

Multi-leg option spreads, futures orders and crypto are not supported. The ticker ``BTC`` on Schwab is a bitcoin ETF, not spot bitcoin.

Why do I get a 400 or 401 error when I log in to Schwab?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

This usually means your callback URL does not match the one in the Developer Portal exactly. Check every character, including any trailing slash.

For local testing, ``https://127.0.0.1:8182`` is a common callback URL.

Support & Contact
-----------------

- Schwab Developer Portal: https://developer.schwab.com/
- API Documentation: https://schwab-py.readthedocs.io/
- BotSpot Charles Schwab Guide: https://botspot.trade/guides/connect-ai-to-charles-schwab
- Support: Developer Portal -> Support -> Create Ticket, or email api-development@schwab.com

.. note::
   For advanced usage and troubleshooting, see the `schwab-py documentation <https://schwab-py.readthedocs.io/>`_ and the LumiBot source code for ``Schwab`` broker and ``SchwabData`` data source.

.. important::
   The example above shows what *our strategy* did in a sandbox environment; it is **not** investment advice.

.. warning::
   This integration is for educational purposes only. Consult a qualified financial advisor before trading real funds.
