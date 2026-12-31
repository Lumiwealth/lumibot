AI Trading Bot Examples
=======================

.. meta::
   :description: Free Python AI trading bot examples: open-ended turnaround discovery, Kalshi prediction markets, fast crypto/futures decisions, vidIQ MCP, model arena, and Pelosi copy bots.

Pick a bot, read how it works, and run it. Each bot is a short Python file driven
by plain-English prompts. LumiBot supports **Regular LLM Agent Bots**
(``self.agents.create()`` / ``.run()`` for deep multi-turn research, web/SEC/FRED
tools, and autonomous execution), **Fast Decision AI Bots**
(``self.agents.decide()`` for sub-second, zero-output-token trading classification
and scoring), and **Hybrid Bots** (a fast decision gate that wakes a full
research-and-trading team only on high-conviction alerts). Every page shows the
full runnable code and setup steps.

Every file ends the same way: with ``IS_BACKTESTING=true`` in your ``.env`` file
it backtests, otherwise it trades with your broker. See :doc:`strategy_run_modes`.

.. image:: ../docs/assets/ai-trading/example-gallery.png
   :alt: AI trading with LumiBot: one agent, agents that debate, or AI combined with Python rules.
   :width: 640px
   :align: center
   :class: lumibot-entry-hero

Copy famous investors and insiders
----------------------------------

* :doc:`agents_example_nancy_pelosi_trading_bot`: owns the same stocks as Nancy Pelosi, rebuilt from her reports on the House website.
* :doc:`agents_example_nancy_pelosi_copy_trading_bot`: copies her full Stocks & Options portfolio, sized to your account.
* :doc:`agents_example_weekly_investor_views_vidiq`: scans weekly investor sentiment across web, financial news, and YouTube/social trends (with optional vidIQ MCP plug-in) to hold 4 to 8 diversified stocks or ETFs.
* :doc:`agents_example_insider_trading_bot`: buys more of the stocks that CEOs and directors are buying with their own money.
* :doc:`agents_example_warren_buffett_ai_stock_picker`: owns great companies at fair prices, the way Warren Buffett describes it.
* :doc:`agents_example_bill_ackman_portfolio_ai_trading_bot`: holds a few high-conviction stocks, the way Bill Ackman invests.

Open-ended discovery and model benchmarks
-----------------------------------------

* :doc:`agents_example_diamonds_in_the_rough`: scans the entire US stock market with zero hardcoded tickers for turnaround catalysts and builds a diversified 5 to 10 stock portfolio capped at 20% each.
* :doc:`agents_example_model_arena`: pits GPT-6.2 Sol, Gemini 4 Neon, Claude Opus 5.5, and Grok 4.7 head-to-head with one identical prompt across stocks, ETFs, options, and crypto.

.. include:: _snippets/botspot_competition_callout.rst

Fast Decision AI Bots (Sub-Second ``self.agents.decide()``)
-----------------------------------------------------------

Need millisecond trading decisions over bars, indicators, option chains, or news
without a multi-turn tool loop? See :doc:`agents_decisions` for the full API
reference and backtest speed guide, or start with any of these seven runnable bots:

* :doc:`agents_example_fast_decision_stock_momentum_bot`: computes EMA 9/21, RSI 14, and breakout/pullback pre-filters on SPY or QQQ, calls ``self.agents.decide()`` only on candidate setups, scales size by ``score``, and applies stop-loss/take-profit rules.
* :doc:`agents_example_fast_decision_options_credit_spread_bot`: builds a delta-targeted SPY put credit spread with ``OptionsHelper`` and uses a millisecond ``self.agents.decide()`` gate (``SELL_SPREAD`` / ``SKIP``) before placing the multi-leg order.
* :doc:`agents_example_fast_decision_news_catalyst_bot`: fetches point-in-time Alpaca/Benzinga headlines clamped to ``self.get_datetime()`` for zero look-ahead and classifies fresh catalysts in one single forward pass.
* :doc:`agents_example_fast_decision_hybrid_agent_gate_bot`: pairs both LumiBot AI engines: ``self.agents.decide()`` screens every candidate bar in milliseconds and wakes full multi-turn ``analyst`` and ``trader`` agents only on high-conviction regime shifts.
* :doc:`agents_example_fast_decision_kalshi_prediction_market_bot`: compares 24/7 Kalshi event-contract implied YES probabilities against calibrated ``self.agents.decide()`` probability and resolution-clarity scores with odds-move cooldowns and probability plotting.
* :doc:`agents_example_fast_decision_crypto_futures_bot`: combines a fast Python pre-filter and bar cooldown with ``self.agents.decide()`` to trade 24/7 Alpaca crypto (BTC/USD) or TopstepX MNQ futures.
* :doc:`agents_example_fast_decision_topstepx_futures_bot`: uses a breakout/breakdown pre-filter plus ``self.agents.decide()`` (``choice``, ``predicate``, and ``score``) with strict single-contract caps on TopstepX CME E-mini ``ES`` or ``NQ`` futures.

24/7 prediction markets
-----------------------

* :doc:`agents_example_kalshi_prediction_bot`: compares live news against Kalshi implied YES/NO probabilities around the clock and places risk-capped orders on mispriced event contracts.

Read the web with a real browser
--------------------------------

* :doc:`agents_example_fear_and_greed_index_trading_bot`: opens CNN's Fear & Greed Index in a browser and buys SPY on fear, sells on greed.

AI agents that debate
---------------------

* :doc:`agents_example_bull_vs_bear_ai_stock_trading_bot`: a bull agent and a bear agent argue about the biggest US stocks before the trade.
* :doc:`agents_example_tqqq_strategy_ai_trading_bot`: the same debate for leveraged ETFs like TQQQ and SQQQ.

Options
-------

* :doc:`agents_example_iron_condor_ai_trading_bot`: sells a one-day SPY iron condor at 3:45 PM and closes early if SPY runs toward a strike.
* :doc:`agents_example_put_credit_spread_ai_trading_bot`: sells a SPY put credit spread about a month out and manages the exit.
* :doc:`agents_example_0dte_options_ai_trading_bot`: sells a same-day SPY call spread and watches it every 15 minutes.

.. include:: _snippets/botspot_mcp_callout.rst

Day trading
-----------

* :doc:`agents_example_vwap_strategy_ai_trading_bot`: buys SPY when it bounces back above VWAP.
* :doc:`agents_example_opening_range_breakout_ai_trading_bot`: buys the stock that breaks out above its first 15 minutes.

Hedge fund style AI teams
-------------------------

* :doc:`agents_example_citadel_sector_pods`: five sector agents pitch ideas to a risk manager and a portfolio manager.
* :doc:`agents_example_ray_dalio_idea_meritocracy`: growth, inflation, and debt agents argue before a trader builds a macro ETF basket.

A backtest shows the code works for that data and those dates. It is not a
promise of future returns. These examples are inspired by public ideas and are
not affiliated with or endorsed by the people or firms they are named after.

.. toctree::
   :hidden:

   agents_example_nancy_pelosi_trading_bot
   agents_example_nancy_pelosi_copy_trading_bot
   agents_example_weekly_investor_views_vidiq
   agents_example_insider_trading_bot
   agents_example_warren_buffett_ai_stock_picker
   agents_example_bill_ackman_portfolio_ai_trading_bot
   agents_example_diamonds_in_the_rough
   agents_example_model_arena
   agents_example_kalshi_prediction_bot
   agents_example_fast_decision_stock_momentum_bot
   agents_example_fast_decision_options_credit_spread_bot
   agents_example_fast_decision_news_catalyst_bot
   agents_example_fast_decision_hybrid_agent_gate_bot
   agents_example_fast_decision_kalshi_prediction_market_bot
   agents_example_fast_decision_crypto_futures_bot
   agents_example_fast_decision_topstepx_futures_bot
   agents_example_fear_and_greed_index_trading_bot
   agents_example_bull_vs_bear_ai_stock_trading_bot
   agents_example_tqqq_strategy_ai_trading_bot
   agents_example_iron_condor_ai_trading_bot
   agents_example_put_credit_spread_ai_trading_bot
   agents_example_0dte_options_ai_trading_bot
   agents_example_vwap_strategy_ai_trading_bot
   agents_example_opening_range_breakout_ai_trading_bot
   agents_example_citadel_sector_pods
   agents_example_ray_dalio_idea_meritocracy

Build your own AI trading bot
-----------------------------

See these example strategies running live on BotSpot Marketplace right now (with live holdings, trade logs, and cloud backtests):

* `AI Pelosi Stocks & Options <https://botspot.trade/marketplace/strategy/d4dd6438-6d86-471b-8a96-7c41b3c42da9?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_pelosi_options>`_ | `AI Pelosi Stock Portfolio <https://botspot.trade/marketplace/strategy/d40a88b7-ea51-4075-b3a0-a08ecc9c682f?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_pelosi_stocks>`_
* `Bill Ackman Portfolio AI Trading Bot <https://botspot.trade/marketplace/strategy/54a497fe-1a96-4604-871e-29d2eb8b8e61?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_ackman>`_ | `Diamonds in the Rough <https://botspot.trade/marketplace/strategy/8963c154-7c6e-40d3-b2d6-eebef0bd05a8?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_diamonds>`_ | `AI Top Investors <https://botspot.trade/marketplace/strategy/f7687252-9672-4a0c-a8cb-650bab095be6?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_top_investors>`_
* `AI Model Arena: OpenAI GPT-6 Luna <https://botspot.trade/marketplace/strategy/e14e0f3c-bfd0-4de4-b227-6cd48078d9e9?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_arena>`_ | `Ray Dalio Idea Meritocracy Leveraged <https://botspot.trade/marketplace/strategy/6a51fe9f-aabe-4e60-95a1-886f45fdc49e?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_dalio>`_
* `Put Credit Spread AI Trading Bot <https://botspot.trade/marketplace/strategy/185f9234-170c-4365-9f08-a695492e78f1?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_pcs>`_ | `VWAP Strategy AI Trading Bot <https://botspot.trade/marketplace/strategy/c3479c78-35cb-4ae5-b173-436b88d13eda?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_vwap>`_
* `AI Kalshi Prediction Bot <https://botspot.trade/marketplace/strategy/69db4565-7b71-460b-bc99-80849cd3df31?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_kalshi>`_ | `AI Fast Decision US Futures Bot (MNQ) <https://botspot.trade/marketplace/strategy/bcd22107-2916-4184-84a6-735bf1738c29?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_mnq>`_ | `AI Fast Decision Crypto & Futures Bot (24/7) <https://botspot.trade/marketplace/strategy/6f6a3bdb-2ad4-4108-a51e-0b67d8219ea7?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_live_crypto>`_

Want to explore ready-to-run cloud strategies on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_hub>`_, take structured training in `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_hub_courses>`_, or compete against Rob Grzesik (creator of LumiBot) in the `Free Weekly AI Trading Challenge (Win $50) <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=agents_examples_hub_challenge>`_?

.. image:: ../docs/assets/ai-trading/rob-examples.png
   :alt: Learn with Rob Grzesik, creator of LumiBot. Join the FREE challenge.
   :width: 640px
   :align: center
   :class: lumibot-learning-image
   :target: https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=examples_challenge_image
