AI Trading Bot Examples
=======================

.. meta::
   :description: Free Python AI trading bot examples: open-ended turnaround discovery, Kalshi prediction markets, fast crypto/futures decisions, vidIQ MCP, model arena, and Pelosi copy bots.

Pick a bot, read how it works, and run it. Each bot is a short Python file driven
by plain-English prompts. The agents fit the strategy: a sub-second decision model
for fast 24/7 markets, a researcher and a trader for most bots, and a debate or
multi-pod team where that is the point. Every page shows the full runnable code
and setup steps.

.. include:: _snippets/botspot_mcp_callout.rst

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

24/7 prediction markets, crypto, and futures
--------------------------------------------

* :doc:`agents_example_kalshi_prediction_bot`: compares live news against Kalshi implied YES/NO probabilities around the clock and places risk-capped orders on mispriced event contracts.
* :doc:`agents_example_fast_decision_crypto_futures_bot`: uses sub-second ``self.agents.decide()`` with OpenAI ``gpt-6-luna`` or Google ``gemini-decision-1`` to trade 24/7 Alpaca crypto (BTC/USD) or TopstepX MNQ futures.
* :doc:`agents_example_fast_decision_topstepx_futures_bot`: uses sub-second ``self.agents.decide()`` (`choice`, `predicate`, and `score`) with strict single-contract caps to trade regular CME E-mini ``ES`` or ``NQ`` futures on TopstepX.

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

Want to explore ready-to-run cloud strategies on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_hub>`_, take structured training in `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_examples_hub_courses>`_, or learn with Rob in the free challenge?

.. image:: ../docs/assets/ai-trading/rob-examples.png
   :alt: Learn with Rob Grzesik, creator of LumiBot. Join the FREE challenge.
   :width: 640px
   :align: center
   :class: lumibot-learning-image
   :target: https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=examples_challenge_image
