Fast Decision News and Catalyst Stock Trader
============================================

.. meta::
   :description: Sub-second Python news trading bot using point-in-time Alpaca headlines clamped to self.get_datetime() and single-pass self.agents.decide() classification.

.. image:: ../docs/assets/ai-agent-workflows/fast-decision-crypto-futures-bot.png
   :alt: Point-in-time price bars and fresh headlines feed a single-pass decision model that classifies catalysts into BUY, SHORT, HOLD, or EXIT
   :width: 100%

Reacting to earnings surprises, upgrades, or product announcements with a slow
multi-turn web-browsing agent can burn seconds per headline. This strategy
fetches completed price bars and point-in-time Alpaca/Benzinga headlines in
Python (strictly clamped to ``self.get_datetime()`` in backtests for zero
look-ahead), skips bars when no fresh headlines arrived, and classifies real
catalysts in one single forward pass via ``self.agents.decide()``.

.. raw:: html

   <div class="botspot-run-in-botspot" data-botspot-listing-url="https://botspot.trade/marketplace" hidden></div>

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Explore live AI news and catalyst bots, cloud backtests, and one-click broker connections on BotSpot Marketplace without local setup.

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_fast_decision_news_catalyst_bot_top">View / Run on BotSpot Marketplace</a>
      </div>

How it works
------------

Every 30 minutes, Python pulls fresh headlines safely inside the current
strategy clock and invokes ``self.agents.decide()`` only when unseen news arrives:

1. **Point-in-time news fetch and deduplication** queries Alpaca's news feed with ``end=self.get_datetime()``, drops any article timestamped after ``end`` to prevent look-ahead in backtests, and filters against ``_seen_news_ids``. Quiet intervals with no new headlines return immediately with zero model calls.
2. **Single-pass catalyst classification** sends recent price bars plus the fresh headlines as a compact JSON snapshot to ``self.agents.decide()`` with three typed questions: ``action`` (``BUY`` / ``SHORT`` / ``HOLD`` / ``EXIT``), ``material_catalyst`` (``predicate``), and ``catalyst_strength`` (``score`` across ``noise`` / ``moderate`` / ``major``).
3. **Sized execution and chart markers** opens or closes positions in deterministic Python only when ``material_catalyst >= 0.70`` and ``catalyst_strength >= 1.0``, tagging the triggering headline directly on the chart via ``self.add_marker()``.

Run it on BotSpot
-----------------

Explore ready-to-run news and event bots and deploy continuously in the cloud on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_news_catalyst_bot>`_. BotSpot hosts LumiBot strategies continuously, runs historical backtests, and connects directly to Alpaca, Schwab, Interactive Brokers, and other supported brokers.

See a live news-driven AI strategy running on BotSpot Marketplace: `AI Finance Media Bot: CNBC <https://botspot.trade/marketplace/strategy/fa147fcf-0ab9-49ce-bcfa-bb7162026fe3?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_news_catalyst_related_cnbc>`_.

Building custom catalyst bots with Claude, Codex, Antigravity, or Cursor? Connect the free :doc:`BotSpot MCP <botspot_mcp>` for LumiBot skills, cloud backtesting, and logs. Want guided training on AI news trading bots? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_news_catalyst_bot_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_news_catalyst_bot_challenge>`_.

The code
--------

The complete news-catalyst bot is under 120 lines of Python and shows strict
point-in-time backtest clamping plus single-pass headline classification.

.. literalinclude:: ../lumibot/example_strategies/ai_fast_decision_news_catalyst_bot.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   python -m lumibot.example_strategies.ai_fast_decision_news_catalyst_bot

Add your decision-model key and Alpaca credentials to your ``.env`` file:

* ``OPENAI_API_KEY`` for ``openai/gpt-6-luna`` (default) or ``GEMINI_API_KEY`` for ``google/gemini-decision-1``
* ``ALPACA_API_KEY`` and ``ALPACA_API_SECRET`` (or ``ALPACA_NEWS_API_KEY`` / ``ALPACA_NEWS_API_SECRET``) for point-in-time Benzinga headlines and trading

Set ``IS_BACKTESTING=true`` with ``BACKTESTING_START`` and ``BACKTESTING_END``
to backtest historical headlines and prices, or ``IS_BACKTESTING=false`` to run live.

Good to know
------------

* Deduplicating article IDs guarantees that one headline triggers at most one ``self.agents.decide()`` call instead of re-evaluating the same news every 30 minutes.
* Remember that large pretrained models may retain historical knowledge of past public news events even when feed timestamps are clamped; validate live mechanics on paper trading before risking real capital.
* Switch ``symbol`` in ``parameters`` to track any liquid US stock or ETF.

See :doc:`agents_examples` for more AI trading bots and :doc:`agents_decisions` for the full Fast Decision API reference.
