tastytrade Open API and LumiBot
===============================

.. meta::
   :description: Connect LumiBot to tastytrade with OAuth refresh tokens for stocks, options, spreads, futures, native OCO/OTO/brackets, and DXLink quotes.

Use LumiBot with tastytrade's Open API via OAuth 2.0 refresh tokens. Start in
the **certification sandbox** (``IS_SANDBOX=True``, the default) before moving
to a live account.

.. include:: _snippets/botspot_mcp_callout.rst

.. admonition:: Connect AI to tastytrade (BotSpot Guides)
   :class: tip

   Want to connect tastytrade to Claude, ChatGPT, or hosted AI trading agents? Save your tastytrade OAuth refresh grant credentials in BotSpot Broker Connections, then connect your AI client to BotSpot via OAuth 2.1 MCP by following the matching guides:

   * `Connect AI to tastytrade Guide <https://botspot.trade/guides/connect-ai-to-tastytrade?utm_source=documentation&utm_medium=tastytrade&utm_campaign=lumibot&utm_content=tastytrade_ai_guide>`_
   * `tastytrade on BotSpot (Managed Cloud & Broker Connection) <https://botspot.trade/brokers/tastytrade?utm_source=documentation&utm_medium=tastytrade&utm_campaign=lumibot&utm_content=tastytrade_broker_page>`_

Connect an account
------------------

1. Create an OAuth application and personal refresh grant in the matching
   tastytrade environment (certification sandbox or production). Grants issued
   in certification do not work in production, and vice versa.
2. Store ``TASTYTRADE_CLIENT_SECRET``, ``TASTYTRADE_REFRESH_TOKEN``,
   ``TASTYTRADE_ACCOUNT_NUMBER``, and optional ``TASTYTRADE_CLIENT_ID`` in your
   local secret manager. Never hardcode credentials in strategy files or commit
   them to version control.
3. Install the optional extra if needed:

   .. code-block:: console

      $ python -m pip install "lumibot[tastytrade]"

For environment-based initialization, set ``TRADING_BROKER=tastytrade``,
``TASTYTRADE_ACCOUNT_NUMBER``, ``TASTYTRADE_CLIENT_SECRET``,
``TASTYTRADE_REFRESH_TOKEN``, and ``TASTYTRADE_IS_SANDBOX=true`` (or ``false``
for production). Set ``DATA_SOURCE=tastytrade`` to use DXLink quotes and
candles, or select any other LumiBot data source.

Example configuration
---------------------

.. code-block:: python

   from os import environ

   from lumibot.brokers import Tastytrade
   from lumibot.entities import Asset

   broker = Tastytrade(
       {
           "CLIENT_ID": environ.get("TASTYTRADE_CLIENT_ID"),
           "CLIENT_SECRET": environ["TASTYTRADE_CLIENT_SECRET"],
           "REFRESH_TOKEN": environ["TASTYTRADE_REFRESH_TOKEN"],
           "ACCOUNT_NUMBER": environ["TASTYTRADE_ACCOUNT_NUMBER"],
           "IS_SANDBOX": True,
       },
       connect_stream=False,
   )

   try:
       quote = broker.data_source.get_quote(Asset("AAPL"))
       print(quote.bid, quote.ask, quote.price)
   finally:
       broker.cleanup_streams()

Supported assets and order types
--------------------------------

* **Stocks & ETFs**: ``MARKET``, ``LIMIT``, ``STOP``, ``STOP_LIMIT`` (``DAY``,
  ``GTC``, ``GTD``, ``EXT``), ``SMART_LIMIT`` (strategy mode), plus native
  ``OCO``, ``OTO``, and ``BRACKET`` (``OTOCO``) orders via
  ``/accounts/{account}/complex-orders``.
* **Equity & Index Options**: single-leg orders, native ``OCO``/``OTO``/``BRACKET``,
  and atomic 2 to 4 leg spreads (verticals, calendars, butterflies, condors)
  with explicit ``debit``/``credit``/``even`` pricing.
* **Futures & Futures Options**: dated ``FUTURE`` and front-month resolved
  ``CONT_FUTURE`` contracts (``Buy`` / ``Sell``) with native ``OCO``/``OTO``/``BRACKET``.
* **Unsupported**: native trailing stops are not supported by tastytrade's Open
  API. Cryptocurrency order placement is disabled via API (per tastytrade
  release ``20260629``); existing crypto holdings remain visible in position reads.

Order replacement, recovery, and restarts
-----------------------------------------

* Replacing an order via ``modify_order()`` issues a new broker order ID on
  tastytrade. LumiBot tracks ``replaces-order-id`` / ``replacing-order-id``
  lineage in-place so ``SMART_LIMIT`` repricing and subsequent cancellations
  always target the live successor ID. Quantity edits are rejected without
  canceling the original working order.
* Write requests (``POST``, ``PUT``, ``DELETE``) are never automatically
  retried on ``429`` or transport timeouts. Only safe ``GET`` reads back off
  and retry.
* Save ``broker.export_order_state(strategy)`` privately before stopping and
  call ``broker.restore_order_state(state, strategy)`` on restart using the
  same account and environment.
* In scheduled / one-shot mode (``connect_stream=False``), no background
  account WebSocket is opened; order reconciliation runs over bounded HTTP
  reads and native ``OCO``/``OTO``/``BRACKET`` exits remain active at the broker.

Frequently asked questions
--------------------------

Does tastytrade support paper trading?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. tastytrade provides an isolated certification sandbox (``https://api.cert.tastyworks.com``) enabled by default with ``IS_SANDBOX=True``. Sandbox and production OAuth grants are separate and never fall back across environments.

Which order types and asset classes are supported?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Stocks, ETFs, equity and index options (including 2 to 4 leg spreads), and dated futures support ``MARKET``, ``LIMIT``, ``SMART_LIMIT``, ``STOP``, ``STOP_LIMIT``, and native ``BRACKET`` (OTOCO), ``OTO``, and ``OCO`` complex orders. Cryptocurrency API trading is disabled by tastytrade and refused locally.

How does LumiBot handle tastytrade order replacements and retries?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Because tastytrade does not enforce idempotency on repeated ``POST``/``PUT`` writes, LumiBot never blindly retries order mutations. Replacements track successor order IDs (``replacing-order-id`` and ``replaces-order-id``) across process restarts so cancellations always target the live successor.

Does tastytrade support market data and option chains in LumiBot?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. ``TastytradeData`` connects to dxFeed DXLink for live quotes, minute and daily historical candles, and nested equity, index, and futures option chains with finite-value sanitization for ``SMART_LIMIT`` execution.

Can I run tastytrade strategies on a schedule without keeping a WebSocket open?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. Set ``connect_stream=False`` for scheduled or one-shot strategies. LumiBot reconciles orders over bounded HTTP polling and restores active order lineage through ``export_order_state`` and ``restore_order_state``.
