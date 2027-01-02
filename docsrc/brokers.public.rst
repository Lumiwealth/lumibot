Public.com and LumiBot
======================

.. meta::
   :description: Connect LumiBot Python trading strategies to Public.com's official REST Trading API for US equities, ETFs, single-leg and multi-leg options, and crypto.

Use LumiBot with Public.com's official Trading API (``https://api.public.com``).
The integration talks directly to Public.com's REST API using ``requests`` with
no third-party broker SDK dependency required.

.. warning::

   **No Paper Trading Sandbox:** Public.com does not currently offer a paper
   trading sandbox. All API keys authenticate against live brokerage accounts
   and submit live orders. Passing ``PAPER=True`` raises an explicit error so a
   strategy is never silently routed to live capital. Backtest thoroughly first
   or test order logic against another paper-capable broker before running live
   on Public.com.

.. include:: _snippets/botspot_mcp_callout.rst

.. admonition:: Connect AI to Public.com (BotSpot Guides)
   :class: tip

   Want to connect Public.com to Claude, ChatGPT, or hosted LumiBot strategies with managed cloud monitoring and alerts? Follow the matching BotSpot guides:

   * `Connect AI to Public.com Guide <https://botspot.trade/guides/connect-ai-to-public?utm_source=documentation&utm_medium=public&utm_campaign=lumibot&utm_content=public_ai_guide>`_
   * `Public.com on BotSpot (Managed Cloud & Broker Connection) <https://botspot.trade/brokers/public?utm_source=documentation&utm_medium=public&utm_campaign=lumibot&utm_content=public_broker_page>`_

Setup & credentials
-------------------

1. Generate a personal API secret key in your Public.com account API settings.
   Keep the secret out of strategy code and source control.
2. LumiBot exchanges your secret via
   ``POST /userapiauthservice/personal/access-tokens`` for a short-lived Bearer
   JWT (15 minutes by default) and refreshes it automatically before expiry.
3. Set the following environment variables for environment-based initialization:

   - ``TRADING_BROKER=public``
   - ``PUBLIC_API_SECRET=<your-public-api-secret>``
   - ``PUBLIC_ACCOUNT_ID=<your-public-account-id>`` (required when your profile
     has more than one brokerage account)
   - ``DATA_SOURCE=public`` (optional, to use Public.com quotes, option chains,
     and historical bars directly)

Example configuration
---------------------

.. code-block:: python

   from os import environ

   from lumibot.brokers import Public
   from lumibot.entities import Asset

   broker = Public(
       {
           "API_SECRET": environ["PUBLIC_API_SECRET"],
           "ACCOUNT_ID": environ["PUBLIC_ACCOUNT_ID"],
       },
       connect_stream=False,
   )

   try:
       quote = broker.data_source.get_quote(Asset("AAPL"))
       print(quote.price, quote.bid, quote.ask)
   finally:
       broker.cleanup_streams()

Supported assets & order capabilities
-------------------------------------

Inspect the exact machine-readable matrix without making any network calls via
``Public.order_capabilities(execution_mode="single_trade")["byAsset"]`` or
``execution_mode="strategy"``:

.. list-table:: Public.com native order support by asset class
   :header-rows: 1
   :widths: 18 32 28 22

   * - Asset class
     - Native order types
     - Native order classes
     - Notes
   * - Stocks / ETFs
     - ``market``, ``limit``, ``stop``, ``stop_limit``, ``trailing_stop``
     - ``simple``, ``bracket``, ``oto``, ``oco``
     - Trailing stop and stop-limit exit legs supported on ``BRACKET`` / ``OTO``; multi-leg requires an option leg
   * - Options
     - ``market``, ``limit``, ``stop``, ``stop_limit``
     - ``simple``, ``bracket``, ``oto``, ``oco``, ``multileg``
     - 2–6 legs (at most 1 equity leg), ``LIMIT`` only; trailing stops unsupported
   * - Crypto
     - ``market``, ``limit``, ``stop``, ``stop_limit``
     - ``simple``
     - Mapped as ``BASE-USD`` (e.g., ``BTC-USD``); advanced/contingent orders unsupported
   * - Futures
     - Unsupported
     - Unsupported
     - Public.com has no dated futures execution endpoint

Trading sessions, TIF & pricing conventions
-------------------------------------------

- **Trading sessions (equities):** Pass ``custom_params={"equityMarketSession": ...}``
  with ``CORE`` (default), ``EXTENDED`` (4:00 AM–8:00 PM ET for ``DAY``
  whole-share orders), or ``TWENTY_FOUR_HOURS`` (eligible whole-share ``DAY``
  equities). Contingent orders (``BRACKET``, ``OTO``, ``OCO``) require ``CORE``
  and whole-share/contract quantities.
- **Time in force:** ``day``, ``gtc``, or ``gtd`` (with explicit
  ``good_till_date`` up to 90 days in the future). LumiBot never silently
  converts ``gtc`` into an expiring ``gtd`` order.
- **Trailing stops:** Public.com represents percentage trails as decimal
  fractions (for example, ``trail_percent=0.05`` means 5%, and optional
  ``limitOffset`` uses the same unit). Dollar trails use ``trail_price``.
- **Multi-leg option packages:** ``submit_orders(legs, is_multileg=True, ...)``
  supports 2–6 legs (with at least one option leg and at most one equity leg)
  using ``LIMIT`` pricing only. On the Public.com wire format, a positive
  ``limitPrice`` represents a **net debit** and a negative ``limitPrice``
  represents a **net credit**.

Reliability, replacements & recovery
------------------------------------

- **Zero duplicate write retries:** Transient ``429``/``5xx`` exponential
  backoff is strictly limited to ``GET`` requests. ``POST``, ``PUT``, and
  ``DELETE`` order mutations never blindly retry; on timeouts or ``408``/``429``/``5xx``,
  LumiBot checks ``GET /order/{orderId}`` using the client-generated RFC 4122
  UUID and raises ``OrderSubmissionUncertain`` if the outcome cannot be confirmed.
- **Order replacements (``PUT /order``):** Sends the original ``orderId`` plus a
  fresh ``requestId`` UUID and full effective replacement fields. Public.com
  does not allow replacing a bracket or OTO entry order; LumiBot refuses that
  locally without sending a wire request. Closing legs must preserve quantity,
  order type, and expiration.
- **30-day order lookup guard:** Public.com's ``GET /order/{orderId}`` and
  ``POST /order/search`` endpoints cover orders created in the last 30 days.
  LumiBot falls back to ``GET /portfolio/v2`` open orders and never assumes an
  aged ``GTD`` order expired simply because it aged out of the 30-day window.
- **Restart recovery:** Save ``broker.export_order_state(strategy)`` before
  shutdown and call ``broker.restore_order_state(state, strategy)`` on restart
  before the first sync.
- **Trade-bust reconciliation:** ``broker.handle_trade_event(event)`` tracks
  executions by ``tradeId`` (even when ``orderId`` is omitted), distinguishes
  ``CANCELLED`` trade busts from order cancellations, reverses busted fill
  quantity idempotently, and triggers REST position/order reconciliation.

Frequently asked questions
--------------------------

Does Public.com have a paper trading sandbox?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

No. Public.com currently executes all API requests against live brokerage accounts. LumiBot explicitly refuses ``PAPER=True`` on ``Public`` so a paper configuration can never silently route orders to real money.

Which asset classes and order types work on Public.com?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Equities and ETFs support ``MARKET``, ``LIMIT``, ``SMART_LIMIT``, ``STOP``, ``STOP_LIMIT``, ``TRAILING_STOP``, and native ``BRACKET``, ``OTO``, and ``OCO`` orders. Listed options add 2 to 6 leg ``LIMIT`` packages, crypto supports simple orders, and dated futures are refused locally because Public.com has no futures endpoint.

Why does LumiBot call Public.com REST directly instead of the third-party SDK?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Public's third-party Python SDK retries failed ``POST`` submissions multiple times by default, risking duplicate live orders. LumiBot's direct REST client retries transient errors strictly on ``GET`` reads and reconciles uncertain writes by client UUID before raising ``OrderSubmissionUncertain``.

Does Public.com support extended-hours and overnight equity sessions?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. Pass ``custom_params={"equityMarketSession": "EXTENDED"}`` or ``"TWENTY_FOUR_HOURS"`` on whole-share ``DAY`` equity orders. Contingent orders (``BRACKET``, ``OTO``, and ``OCO``) require the ``CORE`` session.

How does LumiBot handle Public.com's 30-day order lookup window?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Public.com's direct order lookup and search endpoints cover the last 30 days. LumiBot falls back to ``GET /portfolio/v2`` open orders so active ``GTD`` orders older than 30 days are never falsely marked expired.
