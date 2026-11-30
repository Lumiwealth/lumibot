Citadel Sector Pods AI Trading Team
===================================

.. meta::
   :description: An AI hedge fund team inspired by Citadel's sector pods: five sector agents pitch ideas, a risk manager pushes back, and a portfolio manager trades. Free Python code for Regular and Leveraged ETF variants.

.. image:: ../docs/assets/ai-trading-team-workflows/citadel-sector-pods.png
   :alt: Five sector agents feed a risk manager and a portfolio manager, then the trade order
   :width: 100%

This AI team is inspired by the "pod" setup used by big multi-manager hedge funds like Ken Griffin's Citadel. Instead of asking one AI to understand the whole market, five specialist agents each cover one part of it and pitch their best sector ETF. A risk manager pushes back, and only the portfolio manager places trades. It shows how specialist agents can check each other before money moves.

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Inspect live paper holdings, trade history, and cloud deployment settings on BotSpot without installing anything. Choose the unleveraged Regular ETFs version or the higher-volatility Leveraged ETFs version:

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace/strategy/4fb6cf2f-272c-4a73-96e7-edd7383b1a33?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_citadel_sector_pods_top_regular">View Regular on BotSpot Marketplace</a>
        <a class="course-button course-button-secondary" href="https://botspot.trade/marketplace/strategy/da83818b-f994-4163-8ef3-99ea346325b4?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_citadel_sector_pods_top_leveraged">View Leveraged on BotSpot Marketplace</a>
      </div>

How it works
------------

1. **Five sector agents** each study one area: technology and communications, financials, healthcare, energy, and consumer. Each pitches its strongest idea from the ETF universe using market prices, FRED macro data, and Alpaca News.
2. **Risk manager agent** reads all five pitches and challenges them: crowded trades, big drops, macro risk, inverse-ETF decay, and sudden reversals.
3. **Portfolio manager agent** builds a diversified portfolio across at least three sectors and is the only agent allowed to place orders. The team repeats this once a day.

The copyable examples default to GPT-6 Luna with medium reasoning. Earlier BotSpot paper observations used Gemini; changing the model does not change those historical results.

Regular vs. Leveraged variants
------------------------------

This strategy ships in two runnable variants that share the exact same 7-agent pod workflow but trade different ETF universes:

.. list-table::
   :header-rows: 1
   :widths: 18 48 34

   * - Variant
     - ETF Universe & Risk Profile
     - Live BotSpot Marketplace
   * - **Regular (1x)**
     - 11 SPDR S&P 500 sector ETFs (``XLK``, ``XLF``, ``XLV``, ``XLE``, ``XLY``, ``XLI``, ``XLP``, ``XLU``, ``XLB``, ``XLRE``, ``XLC``) plus ``SHV``. Lower volatility, no daily leverage reset, no inverse ETFs; recommended starting point.
     - `Citadel Regular <https://botspot.trade/marketplace/strategy/4fb6cf2f-272c-4a73-96e7-edd7383b1a33?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_citadel_sector_pods_table_regular>`_ (``ai_trading_team_citadel_sector_pods.py``)
   * - **Leveraged (2x/3x)**
     - 2x and 3x leveraged sector and broad ETFs (``TECL``, ``SOXL``, ``FAS``, ``CURE``, ``ERX``, ``WANT``, ``NAIL``, ``UTSL``, ``UPRO``, ``SSO``, and inverse hedges) plus ``SHV``. High volatility, daily-reset decay, and whipsaw risk in choppy markets.
     - `Citadel Leveraged <https://botspot.trade/marketplace/strategy/da83818b-f994-4163-8ef3-99ea346325b4?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_citadel_sector_pods_table_leveraged>`_ (``ai_trading_team_citadel_sector_pods_leveraged.py``)

Run it on BotSpot
-----------------

View or run either variant in the cloud on BotSpot Marketplace without local setup:

* `Citadel Sector Pods Regular on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/4fb6cf2f-272c-4a73-96e7-edd7383b1a33?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_citadel_sector_pods>`_
* `Citadel Sector Pods Leveraged on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/da83818b-f994-4163-8ef3-99ea346325b4?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_citadel_sector_pods_leveraged>`_

Want guided training on building and tuning multi-agent AI trading teams? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_citadel_sector_pods_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_citadel_sector_pods_challenge>`_.

Backtest tear sheet
-------------------

GPT-6 Luna, January 5 to 16, 2026, Yahoo daily prices, $100,000 start. The team rotated across sector ETFs such as XLC, XLE, XLF, XLI, XLV, and XLB and ended at $101,680 (+2%) while SPY rose 1%. Cash stayed near zero, lowest $33 in the daily stats. Earlier BotSpot paper observations used Gemini and are separate from these Luna backtest results and the current Luna example.

.. image:: ../docs/assets/ai-bot-backtests/citadel-sector-pods.png
   :alt: Backtest tear sheet for the Citadel Sector Pods AI Trading Team
   :width: 100%
   :target: tearsheets/citadel-sector-pods.html

`Open the full tear sheet <tearsheets/citadel-sector-pods.html>`__. A short backtest shows the team works as written. It is not a promise of future returns.

The code
--------

Regular sector ETFs (1x):

.. literalinclude:: ../lumibot/example_strategies/ai_trading_team_citadel_sector_pods.py
   :language: python

Leveraged sector ETFs (2x/3x):

.. literalinclude:: ../lumibot/example_strategies/ai_trading_team_citadel_sector_pods_leveraged.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   # Regular (1x SPDR sector ETFs)
   python -m lumibot.example_strategies.ai_trading_team_citadel_sector_pods

   # Leveraged (2x/3x sector ETFs)
   python -m lumibot.example_strategies.ai_trading_team_citadel_sector_pods_leveraged

Add ``OPENAI_API_KEY`` for GPT-6 Luna and your broker keys (for example ``ALPACA_API_KEY``, ``ALPACA_API_SECRET``, and ``ALPACA_IS_PAPER=true``) to your ``.env`` file. This file trades by default. Set ``IS_BACKTESTING=true`` in your environment to backtest it instead. The default is ``openai/gpt-6-luna``. Set ``AI_TRADING_TEAM_MODEL`` only when deliberately choosing a different model, with its matching provider key. For macro data, add a free ``FRED_API_KEY`` (see :doc:`macro_data`).

Good to know
------------

* Inspired by public descriptions of multi-manager hedge funds. Not affiliated with or endorsed by Citadel or its people, and not a copy of any real strategy.
* Leveraged and inverse ETFs reset daily and can lose value rapidly during choppy or reversing markets. Start with the Regular 1x variant or paper trading before risking capital.
* The picture shows the five sector agents side by side because none of them depends on another. The code calls them one after another.

See :doc:`agents_examples` for more AI trading bots and :doc:`strategy_run_modes` for backtest and live runs.
