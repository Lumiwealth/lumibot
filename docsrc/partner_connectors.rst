:seo_title: Become a LumiBot & BotSpot Partner (Brokers, Data Feeds & AI APIs)

.. _partner_connectors:

Become a LumiBot & BotSpot Partner
==================================

.. meta::
   :description: List your broker, market data API, or AI provider across LumiBot (21,400+ monthly installs) and BotSpot in 30 seconds. No GitHub pull request required.

LumiBot welcomes **trading brokers, crypto exchanges, market and macro data providers, and AI model vendors**. Joining takes 30 seconds and puts your platform in front of **21,400+ monthly Python installers** and BotSpot traders.

Apply in 30 Seconds (No GitHub PR Required)
-------------------------------------------

.. tip::

   **Fastest way to join:** Submit the 30-second partner form at `botspot.trade/partners/apply <https://botspot.trade/partners/apply>`_ (no CAPTCHA and no GitHub PR required), or email ``rob@botspot.trade`` directly.

1. **Submit the 30-second form:** Share your company name, website, API docs, and preferred referral or affiliate structure at `botspot.trade/partners/apply <https://botspot.trade/partners/apply>`_.
2. **Share your referral link or promo code:** We handle setup asynchronously over email so you can get listed quickly with zero friction.
3. **Get featured across LumiBot & BotSpot:**

   * Dedicated listing on `botspot.trade/integrations <https://botspot.trade/integrations>`_ and `botspot.trade/data-providers <https://botspot.trade/data-providers>`_.
   * Prominent placement in the LumiBot GitHub README, documentation, and Python quickstarts.
   * Reciprocal links from your integrations page, docs, or launch post to `lumibot.lumiwealth.com <https://lumibot.lumiwealth.com/>`_ and `botspot.trade <https://botspot.trade>`_ are warmly encouraged (never required to join).

Optional: Contribute an Open-Source Connector PR
------------------------------------------------

You do **not** need to open a GitHub pull request to become a partner. If your engineering team also wants to contribute a native Python connector directly to ``Lumiwealth/lumibot``, here is the lightweight opt-in pattern we use so core installs stay fast and safe:

1. **Choose the right integration point:**

   * **Broker or exchange:** subclass ``lumibot.brokers.broker.Broker`` (and ``DataSource`` if your venue provides bars/quotes) and register a lazy loader in ``lumibot/brokers/__init__.py``.
   * **Market or macro data provider:** add a data source under ``lumibot/data_sources/`` (or macro/fundamental helper under ``lumibot/macro/`` or ``lumibot/fundamentals/``) with point-in-time / look-ahead guards for backtesting.
   * **AI decision or research provider:** add an opt-in provider route under ``lumibot/components/agents/`` gated on your provider environment variable (for example ``YOUR_API_KEY``).

2. **Keep dependencies opt-in:**

   * Add vendor SDKs under ``extras_require`` in ``setup.py`` (for example ``pip install "lumibot[yourvendor]"``) instead of core ``install_requires``, and import them lazily inside the adapter.

3. **Include offline unit tests and a short guide:**

   * Mock HTTP/SDK calls so CI tests run offline with zero live credentials, use HTTPS with TLS verification enabled, and add a concise ``docsrc/brokers.<vendor>.rst`` or ``docsrc/backtesting.<vendor>.rst`` page.
   * Open a pull request against ``dev`` at `github.com/Lumiwealth/lumibot <https://github.com/Lumiwealth/lumibot/pulls>`_.

See :doc:`PARTNERSHIPS` for sponsored integrations and strategic collaborations.
