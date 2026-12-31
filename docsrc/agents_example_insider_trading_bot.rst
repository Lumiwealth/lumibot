Insider Trading Bot
===================

.. meta::
   :description: Build a Python insider trading bot that follows legal SEC executive stock purchases with LumiBot AI agents, point-in-time backtesting, and paper or live broker execution.

.. image:: ../docs/assets/ai-agent-workflows/insider-trading-bot.png
   :alt: Research agent finds stocks CEOs are buying, trading agent buys more of those stocks, then the trade order
   :width: 100%

This bot follows the people who know a company best: its own CEOs, CFOs, and directors. When they buy their company's stock with their own money, the bot puts more of your account into that stock. When they sell a lot, it puts in less. This is legal insider trading: executives must report every trade to the SEC within two business days, and anyone can read those reports. Why follow them? In a study in the Journal of Finance, copying insiders' unusual, non-routine trades earned about 0.82% a month more than the market (`Cohen, Malloy and Pomorski, 2012 <https://papers.ssrn.com/sol3/papers.cfm?abstract_id=1692517>`__).

.. admonition:: Quick facts
   :class: note

   * **Data source:** Official SEC insider trade filings over the past 30 days, read directly through LumiBot with point-in-time cutoff dates in backtests.
   * **Default watchlist:** 10 liquid US stocks (``AAPL``, ``MSFT``, ``JPM``, ``BAC``, ``XOM``, ``CVX``, ``PFE``, ``INTC``, ``F``, ``KO``), configurable via ``parameters["watchlist"]``.
   * **Trading rules:** Long-only daily rebalance (never shorts) that overweights open-market executive buys and underweights open-market executive sells.
   * **Supported brokers:** Paper or live execution on :doc:`Alpaca <brokers.alpaca>`, :doc:`Charles Schwab <brokers.schwab>`, :doc:`Interactive Brokers <brokers.interactive_brokers>`, :doc:`Tradier <brokers.tradier>`, and any other LumiBot stock broker.

.. raw:: html

   <div class="botspot-run-in-botspot" data-botspot-listing-url="https://botspot.trade/marketplace" hidden></div>

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Explore live AI trading bots, cloud backtests, and one-click broker connections on BotSpot Marketplace without local setup.

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_insider_trading_bot_top">View / Run on BotSpot Marketplace</a>
      </div>

How it works
------------

1. **Research agent** reads the insider trade reports that executives file with the SEC for each stock on your watchlist, going back 30 days.
2. It keeps real open-market buys and sells and skips stock awards, gifts, option exercises, and planned sales. It reports how many dollars insiders bought and sold, and who traded.
3. **Trading agent** starts with the same amount in every watchlist stock. It adds more to stocks insiders are buying and less to stocks they are dumping.
4. The trading agent places the orders and checks that they filled. The bot repeats this once a day.

.. list-table:: What insider transactions the bot keeps vs. skips
   :header-rows: 1
   :widths: 35 20 45

   * - Transaction Type
     - Action
     - Why
   * - Open-market buys by CEOs, CFOs, and directors
     - Kept (bullish signal)
     - Executives spend their own cash at market prices.
   * - Open-market sells outside routine schedules
     - Kept (bearish tilt)
     - Large discretionary sales reduce the target weight.
   * - Stock grants, awards, and gifts
     - Skipped
     - Compensation events do not reflect an active market purchase.
   * - Option exercises and routine planned sales
     - Skipped
     - Pre-scheduled liquidity or tax transactions add noise.

Change ``watchlist`` to follow any US equities you like, including smaller-cap stocks where open-market insider purchases happen more frequently than in mega-caps.

Run it on BotSpot
-----------------

Run and monitor AI strategies in the cloud on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot>`_ without installing anything. BotSpot hosts LumiBot 24/7, tracks cloud backtests, and connects directly to your broker.

See related live public-filing and research AI bots running on BotSpot Marketplace right now:

* `AI Pelosi Stocks & Options on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/d4dd6438-6d86-471b-8a96-7c41b3c42da9?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_related_pelosi_options>`_ (tracks public US House stock and options filings)
* `AI Pelosi Stock Portfolio on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/d40a88b7-ea51-4075-b3a0-a08ecc9c682f?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_related_pelosi_stocks>`_ (rebuilds a stock-only portfolio from official House filings)
* `Diamonds in the Rough on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/8963c154-7c6e-40d3-b2d6-eebef0bd05a8?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_related_diamonds>`_ (scans US equities for turnaround catalysts using SEC filings and news)

New to building AI bots? Read the step-by-step `How to Build an AI Trading Bot guide <https://botspot.trade/guides/how-to-build-an-ai-trading-bot?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_guide>`_. Want guided training to customize or build your own AI trading bots? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_challenge>`_.

Backtest tear sheet
-------------------

GPT-6 Luna, January 5 to 23, 2026, Yahoo daily prices, $100,000 start. The bot bought all ten watchlist stocks and ended at $100,542 (+0.5%) while SPY was about flat. It found no open-market insider buys in that window, so it held the watchlist evenly. Cash never went below $2,168.

.. image:: ../docs/assets/ai-bot-backtests/insider-trading-bot.png
   :alt: Backtest tear sheet for the Insider Trading Bot
   :width: 100%
   :target: tearsheets/insider-trading-bot.html

`Open the full tear sheet <tearsheets/insider-trading-bot.html>`__. A short backtest shows the bot works as written. It is not a promise of future returns.

The code
--------

The whole bot is one short file. The prompts are plain English, and they are the strategy.

.. literalinclude:: ../lumibot/example_strategies/ai_insider_trading_bot.py
   :language: python

Run it yourself
---------------

Install LumiBot and run the module directly:

.. code-block:: bash

   pip install lumibot
   python -m lumibot.example_strategies.ai_insider_trading_bot

Create a ``.env`` file in your working directory with your model key and either backtest dates or paper broker credentials:

.. code-block:: bash

   # AI model key
   OPENAI_API_KEY=your_openai_api_key

   # Backtest mode (start with 1 to 2 weeks first)
   IS_BACKTESTING=true
   BACKTESTING_START=2026-01-05
   BACKTESTING_END=2026-01-23

   # Paper trading mode (set IS_BACKTESTING=false to trade live/paper)
   ALPACA_API_KEY=your_alpaca_paper_key
   ALPACA_API_SECRET=your_alpaca_paper_secret
   ALPACA_IS_PAPER=true

With ``IS_BACKTESTING=false`` the bot trades with your configured broker. With ``IS_BACKTESTING=true`` it backtests instead; start with a week or two because every daily AI call incurs model token usage.

Good to know
------------

* The SEC blocks automated web browsers, so the research agent reads the reports straight from the SEC's data feed through LumiBot. In a backtest it only sees reports filed before each test day.
* Big companies often go weeks with no insider buys on the open market. When there are no recent open-market insider trades, the bot holds the watchlist evenly. Swap ``watchlist`` to mid-cap or small-cap stocks if you want more frequent open-market insider signals.

Frequently asked questions
--------------------------

Is an SEC insider trading bot legal?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. Tracking public SEC insider transaction filings is completely legal because US corporate officers, directors, and 10%+ owners are required to publish their trades publicly within two business days. The bot only reads public SEC records and never uses non-public information.

Does this insider trading backtest avoid look-ahead bias?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. During backtesting, LumiBot clamps SEC filing reads to the simulated strategy date (``self.get_datetime()``), so the research agent only sees reports that were already publicly filed on or before that day.

Why does the bot skip stock awards, gifts, and option exercises?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Executives receive stock grants and exercise expiring options as routine compensation, which does not signal conviction. Filtering down to open-market cash buys and discretionary sells keeps the portfolio tilt focused on real skin-in-the-game trades.

Which brokers can run this insider trading bot live?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Any LumiBot equity broker works without changing the strategy code, including :doc:`Alpaca <brokers.alpaca>`, :doc:`Charles Schwab <brokers.schwab>`, :doc:`Interactive Brokers <brokers.interactive_brokers>`, :doc:`Tradier <brokers.tradier>`, :doc:`tastytrade <brokers.tastytrade>`, :doc:`Webull <brokers.webull>`, and :doc:`Public.com <brokers.public>`.

How do I run this strategy in the cloud without maintaining a Python server?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Deploy your LumiBot code or browse live AI strategies on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_faq>`__, or connect Claude, ChatGPT, or Cursor to your broker through the `BotSpot AI broker guides <https://botspot.trade/guides/how-to-build-an-ai-trading-bot?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_faq_guide>`__.

See :doc:`agents_examples` for more AI trading bots and :doc:`strategy_run_modes` for backtest and live runs.
