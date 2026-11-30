Ray Dalio Idea Meritocracy AI Trading Team
==========================================

.. meta::
   :description: An AI macro trading team inspired by Ray Dalio's idea meritocracy: growth, inflation, and debt agents argue before a trader builds an ETF portfolio. Free Python code for Regular and Leveraged variants.

.. image:: ../docs/assets/ai-trading-team-workflows/ray-dalio-idea-meritocracy.png
   :alt: Growth, inflation, and debt agents feed a disagreement agent and a trader, then the trade order
   :width: 100%

This AI team is inspired by Ray Dalio's public writing about "idea meritocracy": smart people with different views argue openly, and the best idea wins. Three agents each look at the economy through a different lens, a fourth agent makes them argue, and a trader builds a diversified ETF portfolio from the winning ideas. It is not a copy of Bridgewater's All Weather portfolio.

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Inspect live performance, holdings, and trade history on BotSpot without installing anything. Both the unleveraged Regular variant and the 2x/3x Leveraged variant run live on BotSpot Marketplace:

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace/strategy/b00c5f9c-beea-46fe-bdba-fc65c1315d5f?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_ray_dalio_top_regular">View Regular on BotSpot Marketplace</a>
        <a class="course-button course-button-secondary" href="https://botspot.trade/marketplace/strategy/6a51fe9f-aabe-4e60-95a1-886f45fdc49e?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_ray_dalio_top_leveraged_live">View Leveraged (Real Money)</a>
        <a class="course-button course-button-secondary" href="https://botspot.trade/marketplace/strategy/362a50a1-d501-4b08-8d42-c7701a363731?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_ray_dalio_top_leveraged_paper">View Leveraged (Paper)</a>
      </div>

How it works
------------

1. **Growth agent** asks what wins if the economy speeds up or slows down, using FRED macro data and Alpaca News.
2. **Inflation agent** asks what wins or loses if inflation and interest rates surprise.
3. **Debt and liquidity agent** argues from debt, money supply, currency, and central bank policy.
4. **Disagreement agent** challenges all three and names the strongest diversified basket after stress testing.
5. **Trading agent** builds a diversified macro ETF portfolio of at least three positions and is the only agent allowed to place orders. The team repeats this once a day.

The copyable examples use GPT-6 Luna with high reasoning, matching the live BotSpot deployments. Earlier BotSpot paper observations used Gemini; changing the model does not change those historical results.

Regular vs. Leveraged variants
------------------------------

This strategy ships in two runnable variants that share the same 5-agent idea-meritocracy debate but differ in asset universe and risk profile:

.. list-table::
   :header-rows: 1
   :widths: 18 48 34

   * - Variant
     - ETF Universe & Risk Profile
     - Live BotSpot Marketplace
   * - **Regular (1x)**
     - 13 unleveraged macro ETFs: equities (``SPY``, ``QQQ``, ``IWM``, ``FXI``, ``EEM``), bonds (``TLT``, ``IEF``, ``TIP``), gold/commodities (``GLD``, ``DBC``), real estate (``VNQ``), dollar (``UUP``), and ``SHV``. Lower volatility, cross-asset diversification.
     - `Ray Dalio Regular (Paper) <https://botspot.trade/marketplace/strategy/b00c5f9c-beea-46fe-bdba-fc65c1315d5f?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_table_regular>`_ (``ai_trading_team_ray_dalio_idea_meritocracy.py``)
   * - **Leveraged (2x/3x)**
     - 54 2x and 3x leveraged equity, sector, Treasury, commodity, and currency ETFs (``UPRO``, ``SSO``, ``UDOW``, ``DDM``, ``TQQQ``, ``TMF``, ``UGL``, and inverse hedges) plus ``SHV``. Amplified swings and daily-reset compounding.
     - `Leveraged (Real Money) <https://botspot.trade/marketplace/strategy/6a51fe9f-aabe-4e60-95a1-886f45fdc49e?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_table_lev_live>`_ & `Leveraged (Paper) <https://botspot.trade/marketplace/strategy/362a50a1-d501-4b08-8d42-c7701a363731?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_table_lev_paper>`_ (``ai_trading_team_ray_dalio_idea_meritocracy_leveraged.py``)

Run it on BotSpot
-----------------

View or run either variant in the cloud on BotSpot Marketplace without installing anything:

* `Ray Dalio Idea Meritocracy Regular on BotSpot Marketplace (Paper) <https://botspot.trade/marketplace/strategy/b00c5f9c-beea-46fe-bdba-fc65c1315d5f?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_idea_meritocracy>`_
* `Ray Dalio Idea Meritocracy Leveraged on BotSpot Marketplace (Real Money) <https://botspot.trade/marketplace/strategy/6a51fe9f-aabe-4e60-95a1-886f45fdc49e?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_leveraged_live>`_
* `Ray Dalio Idea Meritocracy Leveraged on BotSpot Marketplace (Paper) <https://botspot.trade/marketplace/strategy/362a50a1-d501-4b08-8d42-c7701a363731?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_leveraged_paper>`_

Want guided training on building macro AI trading teams? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_ray_dalio_challenge>`_.

Backtest tear sheet
-------------------

GPT-6 Luna, January 5 to 16, 2026, Yahoo daily prices, $100,000 start. The team built a macro mix of SPY, EEM, GLD, IEF, and SHV and ended at $101,483 (+1%), about even with SPY. Cash never went below $262. Earlier BotSpot paper observations used Gemini and are separate from these Luna backtest results and the current Luna example.

.. image:: ../docs/assets/ai-bot-backtests/ray-dalio-idea-meritocracy.png
   :alt: Backtest tear sheet for the Ray Dalio Idea Meritocracy AI Trading Team
   :width: 100%
   :target: tearsheets/ray-dalio-idea-meritocracy.html

`Open the full tear sheet <tearsheets/ray-dalio-idea-meritocracy.html>`__. A short backtest shows the team works as written. It is not a promise of future returns.

The code
--------

Regular ETFs (1x):

.. literalinclude:: ../lumibot/example_strategies/ai_trading_team_ray_dalio_idea_meritocracy.py
   :language: python

Leveraged ETFs (2x/3x):

.. literalinclude:: ../lumibot/example_strategies/ai_trading_team_ray_dalio_idea_meritocracy_leveraged.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   # Regular (1x macro ETFs)
   python -m lumibot.example_strategies.ai_trading_team_ray_dalio_idea_meritocracy

   # Leveraged (2x/3x ETFs)
   python -m lumibot.example_strategies.ai_trading_team_ray_dalio_idea_meritocracy_leveraged

Add ``OPENAI_API_KEY`` for GPT-6 Luna and your broker keys (for example ``ALPACA_API_KEY``, ``ALPACA_API_SECRET``, and ``ALPACA_IS_PAPER=true``) to your ``.env`` file. This file trades by default. Set ``IS_BACKTESTING=true`` in your environment to backtest it instead. For macro data, add a free ``FRED_API_KEY`` (see :doc:`macro_data`).

Good to know
------------

* Inspired by Ray Dalio's public writing. Not affiliated with or endorsed by Ray Dalio or Bridgewater, and not a copy of any real strategy.
* The Leveraged variant trades daily-reset 2x and 3x ETFs, which experience larger drawdowns and volatility drag than the Regular 1x macro ETF basket. Compare both live Marketplace tracks before choosing a risk level.
* The picture shows the three research agents side by side because none of them depends on another. The code calls them one after another.

See :doc:`agents_examples` for more AI trading bots and :doc:`strategy_run_modes` for backtest and live runs.
