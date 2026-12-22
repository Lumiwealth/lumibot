:seo_title: Add Your Broker, Data Source, or AI Provider to LumiBot

.. _partner_connectors:

Add Your Broker, Data Source, or AI Provider to LumiBot
=======================================================

.. meta::
   :description: How brokers, market data providers, and AI vendors can integrate with LumiBot via an opt-in pull request and join the LumiBot and BotSpot partner directory.

LumiBot welcomes integrations from **trading brokers, crypto exchanges, market and macro data providers, and AI model vendors**. Every connector added to LumiBot makes it easier for `21,400+` monthly Python installers and BotSpot traders to connect their strategies to your platform.

How to Submit a Connector Pull Request
--------------------------------------

We keep LumiBot fast, safe, and lightweight for core users by making third-party connectors **opt-in**:

1. **Choose the right integration point:**

   * **Broker or exchange:** subclass ``lumibot.brokers.broker.Broker`` (and ``DataSource`` if your venue provides bars/quotes) and register a lazy loader in ``lumibot/brokers/__init__.py``.
   * **Market or macro data provider:** add a data source under ``lumibot/data_sources/`` (or macro/fundamental helper under ``lumibot/macro/`` or ``lumibot/fundamentals/``) with point-in-time / look-ahead guards for backtesting.
   * **AI decision or research provider:** add an opt-in provider route under ``lumibot/components/agents/`` gated on your provider environment variable (for example ``YOUR_API_KEY``).

2. **Keep dependencies strictly opt-in:**

   * Never add a third-party vendor SDK or compiled binary to core ``install_requires`` in ``setup.py``.
   * Declare vendor SDKs under ``extras_require`` (for example ``pip install lumibot[yourvendor]``) and import them lazily inside the adapter class or method with a clear install hint.

3. **Include security-clean, offline unit tests:**

   * Mock all HTTP/SDK calls so tests run offline in CI with zero live credentials or network calls.
   * Use HTTPS endpoints with TLS verification enabled, never leak API keys across HTTP redirects, and enforce backtest timestamp boundaries so strategies never see future data.

4. **Add a concise documentation page:**

   * Add a dedicated ``docsrc/brokers.<vendor>.rst`` or ``docsrc/backtesting.<vendor>.rst`` page showing install steps, environment variables, supported asset classes, and a runnable strategy example.

5. **Open a pull request against ``dev``:**

   * Submit your PR at `github.com/Lumiwealth/lumibot <https://github.com/Lumiwealth/lumibot/pulls>`_ with a short summary of tested endpoints and asset classes.

Join the Partner Directory & Co-Marketing Program
-------------------------------------------------

Want featured placement in the LumiBot README, documentation, and BotSpot ecosystem?

* **Dedicated integration guide & directory listing:** high-intent documentation pages indexed for developers and AI assistants.
* **Reciprocal links & joint tutorials:** cross-link from your docs/integrations directory and collaborate on runnable strategy examples or video walkthroughs.
* **Affiliate, referral, or sponsored integration partnerships:** email `rob@botspot.trade <mailto:rob@botspot.trade>`_ or reach out via `botspot.trade/contact <https://botspot.trade/contact>`_ with your integration PR link, partner/referral terms, and developer contact.

See :doc:`PARTNERSHIPS` for sponsored integrations and strategic collaborations.
