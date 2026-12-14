LumiBot AI Trading
==================

.. meta::
   :description: Build AI-powered trading strategies in Python. Run an AI backtest, inspect its decisions and orders, then connect a supported broker with LumiBot.

.. container:: lumibot-hero-lead

   **Build AI trading agents. Backtest them. Trade with the same strategy.**

LumiBot is a **free, open-source Python framework** for building trading bots.
Write your own trading rules, let AI agents make decisions, or combine both.
LumiBot runs your strategy against historical data, records its trades and
results, and connects it to supported brokers for paper or live trading.

Why build with LumiBot?
************************

* **Native AI trading:** agents research, reason and place orders from your prompts.
* **Backtest before trading:** evaluate AI decisions and Python rules on historical data, with charts, trades and logs.
* **Same strategy for backtesting and trading:** keep your strategy class; change the data source and broker runner.
* **Multiple asset classes:** stocks, options, futures, forex, crypto and prediction markets through :doc:`supported brokers <brokers.all>`, including popular crypto exchanges like :doc:`Hyperliquid <brokers.ccxt.hyperliquid>`, :doc:`Binance <brokers.ccxt.binance>`, :doc:`Bybit <brokers.ccxt.bybit>`, :doc:`Coinbase <brokers.ccxt.coinbase>`, :doc:`Kraken <brokers.ccxt.kraken>`, :doc:`OKX <brokers.ccxt.okx>`, :doc:`Bitget <brokers.ccxt.bitget>`, :doc:`Deribit <brokers.ccxt.deribit>`, :doc:`Gate.io <brokers.ccxt.gate>`, :doc:`KuCoin <brokers.ccxt.kucoin>`, :doc:`dYdX <brokers.ccxt.dydx>`, and :doc:`Phemex <brokers.ccxt.phemex>`.
* **Free fundamental data:** SEC income statements, balance sheets, cash flow and ready-made ratios (P/E, margins, growth) as they were known on each date, so backtests never see the future. :doc:`Fundamental data <fundamentals>`.
* **The decision reaches a broker.** Inspect orders, fills and decision records. :doc:`How execution works <execution_gap>`.

Three ways to build a strategy
*******************************

.. container:: lumibot-entry-grid lumibot-start-routes

   .. container:: lumibot-entry-card

      **AI-native strategies**

      :ref:`Write prompts for trading agents <first-ai-strategy>`.

   .. container:: lumibot-entry-card

      **Python strategies**

      :ref:`Write your rules in Python <first-python-backtest>`.

   .. container:: lumibot-entry-card

      **Hybrid strategies**

      :ref:`Combine Python rules and AI decisions <first-hybrid-strategy>`.

.. raw:: html

   <section class="lumibot-banner-card lumibot-banner-competition" aria-label="Free Weekly AI Trading Competition">
     <div class="lumibot-banner-kicker">
       <span class="lumibot-banner-prize-tag">WIN $50</span>
       <span class="lumibot-banner-eyebrow">FREE WEEKLY AI TRADING COMPETITION</span>
     </div>
     <h2 class="lumibot-banner-title">Beat Rob in the Free Weekly AI Trading Competition</h2>
     <p class="lumibot-banner-copy">Compete against Rob Grzesik (creator of LumiBot) with a free practice account or your own broker. Beat Rob's weekly return for $50, with a rollover bounty whenever nobody beats him.</p>
     <ul class="lumibot-banner-meta">
       <li>Free practice or real account</li>
       <li>Beat Rob's weekly return for $50</li>
       <li>Rollover bounty</li>
     </ul>
     <div class="lumibot-banner-actions">
       <a class="lumibot-banner-btn lumibot-banner-btn-gold" href="https://botspot.trade/challenges?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_trading&amp;utm_content=home_top_challenge">Join Free &#8594;</a>
     </div>
   </section>

.. _connect-your-ai-assistant:

Connect your AI assistant
**************************

**Build faster with BotSpot MCP.** Give your coding assistant LumiBot skills,
research data and tools to build, backtest and deploy strategies. The assistant
helps write and test your code; agents **inside** your strategy make its trading
decisions while it runs.

.. include:: _snippets/botspot_mcp_callout.rst

Connecting is free; hosted usage depends on your plan.
For local coding help, :doc:`install the free LumiBot trading skills <claude_code_codex_cursor>`.
Your running strategy's agents can get research tools too:
:ref:`give them BotSpot MCP superpowers <strategy-botspot-research>`.

.. raw:: html

   <section class="lumibot-banner-card lumibot-banner-cloud" aria-label="BotSpot Cloud Managed Hosting">
     <div class="lumibot-banner-kicker">
       <span class="lumibot-banner-eyebrow lumibot-banner-eyebrow-cloud">BOTSPOT CLOUD</span>
     </div>
     <h2 class="lumibot-banner-title">Run LumiBot 24/7 in Managed Cloud Hosting</h2>
     <p class="lumibot-banner-copy">Deploy scheduled or always-on LumiBot strategies without managing servers, cron scripts, or broker token refreshes. Monitor live deployment logs, alerts, and built-in market data in one workspace.</p>
     <ul class="lumibot-banner-meta lumibot-banner-meta-cloud">
       <li>24/7 managed hosting</li>
       <li>Live deployment logs &amp; alerts</li>
       <li>Built-in market &amp; SEC data</li>
     </ul>
     <div class="lumibot-banner-actions">
       <a class="lumibot-banner-btn lumibot-banner-btn-emerald" href="https://botspot.trade/agents?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot&amp;utm_content=home_top_cloud">Explore BotSpot Cloud &#8594;</a>
     </div>
   </section>

.. _first-ai-strategy:

Build an AI-native strategy
****************************

**The trading rules go in the prompt.** This example creates one trading agent
in ``initialize()`` and calls it on every ``on_trading_iteration()``. Edit
``system_prompt`` to change its instructions; ``task_prompt`` starts each review.
You can add research agents later and pass their answers to the trading agent.

Install LumiBot with Python 3.10+ and set your model credentials. This example
uses an OpenAI model and Yahoo daily prices; model calls incur charges.

.. code-block:: bash

   pip install lumibot
   export OPENAI_API_KEY="your-openai-api-key"

Save this as ``my_ai_strategy.py``:

.. literalinclude:: _snippets/ai_strategy.py
   :language: python

.. code-block:: bash

   python my_ai_strategy.py

Review the agent's decisions, orders and backtest charts. This is an example
of the API, not a claim that the trading rule is profitable.
:doc:`The AI quickstart <agents_quickstart>` shows a complete researcher-and-trader
team. To run that existing example directly:

.. code-block:: bash

   python -m lumibot.example_strategies.ai_researcher_trader

.. _strategy-botspot-research:

Give your agents superpowers, for free
--------------------------------------

**Add BotSpot MCP to your LumiBot strategy.** Give its AI agents economic data,
news and SEC documents, Marketplace strategies and Community knowledge through
one free connection.

.. image:: ../docs/assets/readme/botspot_mcp_superpowers.png
   :alt: BotSpot MCP gives LumiBot agents Research, Marketplace and Community tools. Free to connect.
   :width: 640px
   :align: center
   :class: lumibot-entry-hero

Already connected BotSpot to your coding assistant? Tell it: **“Connect this
LumiBot project to BotSpot MCP.”** It can create the key and save the settings
for you. :doc:`Get your agents connected <botspot_mcp>`.

Or connect from the directory containing ``my_ai_strategy.py``:

.. code-block:: bash

   lumibot connect botspot
   python my_ai_strategy.py

Approve the BotSpot sign-in when prompted. The connection saves
``BOTSPOT_RESEARCH_MCP_URL`` and ``BOTSPOT_RESEARCH_MCP_TOKEN`` in your project's
``.env``. LumiBot loads them and attaches the research tools **automatically**
when ``self.agents.create(...)`` creates an agent. Keep that file out of Git.

Tell the agent what to research. For example, add this to its ``system_prompt``:

.. code-block:: text

   Use BotSpot research tools to find evidence relevant to this strategy.
   Cite sources and dates, explain data gaps, and use only information
   available at the strategy time.

See :doc:`the connection guide <botspot_mcp>` for the assistant-led setup,
manual key settings and available research tools.

.. _first-python-backtest:

Build a Python strategy
************************

Here the decisions are Python rules. This complete example buys 10 AAPL shares
on its first iteration and holds them. Save it as ``my_strategy.py``:

.. code-block:: python

   from datetime import datetime
   from lumibot.backtesting import YahooDataBacktesting
   from lumibot.strategies import Strategy

   class MyStrategy(Strategy):
       def on_trading_iteration(self):
           if self.first_iteration:
               order = self.create_order("AAPL", 10, "buy")
               self.submit_order(order)

   MyStrategy.backtest(
       YahooDataBacktesting,
       datetime(2023, 1, 1),
       datetime(2024, 1, 1),
   )

.. code-block:: bash

   python my_strategy.py

See :doc:`getting_started` for setup and :doc:`examples` for indicators,
options and other Python strategies.

.. _first-hybrid-strategy:

Build a hybrid strategy
***********************

Keep the Python rules you need and add an agent for a specific decision.
For example, a Python moving-average signal can trigger a read-only AI risk
review. Python checks the structured answer, sizes the position and submits
the order. Give that reviewer ``allow_trading=False``; your Python code owns
the order submission. See :doc:`agents_flows` for the code and
:doc:`agents_quickstart` for structured answers.

Run the same strategy with a broker
************************************

The strategy class can stay the same. The code that starts it must select a
backtest or a broker run: ``Strategy.backtest(...)`` runs historical data;
``Trader.run_all()`` runs a strategy with a configured broker.
``IS_BACKTESTING=false`` alone cannot change a backtest-only runner.
See :doc:`strategy_run_modes` and the :doc:`broker guides <brokers>` for setup.

Explore the framework
*********************

.. container:: lumibot-entry-grid lumibot-start-routes

   .. container:: lumibot-entry-card

      **Strategy examples**

      :doc:`Python strategies <examples>` · :doc:`AI strategies <agents_examples>` · :doc:`Agent teams and hybrids <agents_flows>`

   .. container:: lumibot-entry-card

      **Backtesting and trading**

      :doc:`Data sources <backtesting>` · :doc:`Broker setup <brokers>` · :doc:`Cash accounting <cash_accounting>`

   .. container:: lumibot-entry-card

      **API and comparisons**

      :doc:`Strategy API <strategy_api_overview>` · :doc:`Reusable components <standalone_components>` · :doc:`Compare frameworks <ai_trading_project_comparison>`

Want help building your first AI trading bot?
---------------------------------------------

**Join the free challenge with Rob Grzesik, creator of LumiBot.**
Follow the training and learn how to build and backtest a trading strategy.

.. image:: ../docs/assets/ai-trading/rob-challenge-home.png
   :alt: Learn with Rob Grzesik, creator of LumiBot. Join the FREE challenge.
   :width: 640px
   :align: center
   :class: lumibot-learning-image
   :target: https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=home_challenge_image

`Join the free challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=free_challenge>`_
or explore the `AI Trading Bootcamp <https://botspot.trade/courses/ai-trading-bootcamp?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=bootcamp>`_.

Table of Contents
*****************

.. toctree::
   :maxdepth: 1
   :caption: Start here

   Home <self>
   Build and Deploy with BotSpot <https://botspot.trade/agents?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot&utm_content=sidebar_build_bots>
   BotSpot MCP Integration <botspot_mcp>
   Free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot_ai_trading&utm_content=sidebar_top_challenge>
   Claude Code, Codex and Cursor <claude_code_codex_cursor>
   Start Here / Python Setup <getting_started>
   The lumibot Command <cli>
   Python Strategy Examples <examples>
   AI Quickstart <agents_quickstart>
   AI Examples <agents_examples>
   Backtest, Paper, or Live <strategy_run_modes>
   For Coding Agents <agent_start_here>

.. toctree::
   :maxdepth: 1
   :caption: AI trading

   AI Agent Guide <agents>
   The Execution Gap <execution_gap>
   Compare AI Frameworks <ai_trading_project_comparison>

.. toctree::
   :maxdepth: 1
   :caption: Build strategies

   Strategy API <strategy_api_overview>
   Imports and Startup <imports_and_startup>
   Reusable Components <standalone_components>
   Drift Rebalancer Valuation <drift_rebalancer>
   Lifecycle Methods <lifecycle_methods>
   Strategy Methods <strategy_methods>
   Strategy Properties <strategy_properties>
   Assets and Orders <entities>
   Fundamental Data (SEC Filings) <fundamentals>
   Macro Data <macro_data>

.. toctree::
   :maxdepth: 1
   :caption: Indicators

   Custom Indicators: What They Can Do <indicators_overview>
   Build Your First Indicator <indicators_first_custom>
   Settings and Outputs <indicators_settings_outputs>
   Outputs and Styles <indicators_styles>
   Price Chart or Own Pane <indicators_chart_placement>
   Supertrend (Built In) <indicators_supertrend>
   Indicators in Backtests <indicators_backtesting>
   Indicators in Live Strategies <indicators_live_strategies>
   Stream Live from a Crypto Exchange <indicators_live_crypto_stream>
   Outside Data in an Indicator <indicators_outside_data>
   Matching TradingView Numbers <indicators_tradingview_numbers>
   Indicator Examples <indicators_examples>
   Compare and FAQ <indicators_comparison>
   Indicator Reference <building_indicators>
   The self.indicators Accessor <indicators>

.. toctree::
   :maxdepth: 1
   :caption: Backtest and trade

   Backtesting <backtesting>
   Brokers <brokers>
   Cash Accounting <cash_accounting>
   Deployment <deployment>
   Reference <reference>
   Common Mistakes <common_mistakes>
   FAQ <faq>

.. toctree::
   :maxdepth: 1
   :caption: Community and learning

   Free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot_ai_trading&utm_content=free_challenge>
   Partnerships and Sponsorship <PARTNERSHIPS>
   Migrate from Backtrader <MIGRATING_FROM_BACKTRADER>
   GitHub <https://github.com/Lumiwealth/lumibot>
   Reddit Community <https://www.reddit.com/r/BotSpotTrade/>
   Discord Community <https://discord.gg/4R9j6T3PN8>
   Get Pre-Built Strategies <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot&utm_content=sidebar_marketplace>

Frequently asked questions
**************************

What is LumiBot?
----------------

LumiBot is a Python framework for building trading strategies. You can write
strategies with your own Python rules, with AI agents, or with both. You can
backtest a strategy on historical data and then connect the same strategy class
to a supported broker for paper or live trading.

Is LumiBot free and open source?
--------------------------------

Yes. LumiBot is free and open source under the GNU General Public License
version 3 (GPL-3.0). The source code is on GitHub at
`github.com/Lumiwealth/lumibot <https://github.com/Lumiwealth/lumibot>`_.

Who created LumiBot?
--------------------

LumiBot was created by Rob Grzesik and is published by Lumiwealth. The project
lives in the ``Lumiwealth/lumibot`` repository on GitHub.

How do I install LumiBot in Python?
-----------------------------------

Run ``pip install lumibot``. To get the newest release later, run
``pip install lumibot --upgrade``. LumiBot needs Python 3.10 or newer.

Do I need AI or an API key to use LumiBot?
------------------------------------------

Python strategies run your rules directly. AI-native and hybrid strategies
that call a model need that provider's authentication. The AI example above
uses ``OPENAI_API_KEY`` and billed model calls. Data-provider credentials
depend on the data you choose. See :doc:`agents_quickstart`.

Do I need a broker account to run a backtest?
---------------------------------------------

No. A backtest uses historical data, not a broker. The quickstart backtest on
this page uses free Yahoo Finance data and no broker account. You only need a
broker account when you want to paper trade or trade live.

Which brokers does LumiBot work with?
-------------------------------------

LumiBot connects to 100+ brokers and crypto exchanges: Alpaca, Interactive
Brokers, Tradier, Schwab, Tradovate, ProjectX, Bitunix, Polymarket, and the
crypto exchanges your installed CCXT version lists. See :doc:`brokers` for
brokers by type, or :doc:`the A to Z list <brokers.all>` for every guide.

Can I use the same code for backtesting and live trading?
---------------------------------------------------------

Yes. The strategy class can stay the same. The code that starts it decides
whether it runs as a backtest or against a broker. Setting
``IS_BACKTESTING=false`` alone does not turn a backtest-only file into paper or
live trading. See :doc:`strategy_run_modes` for how each mode starts.

Where can I get help with LumiBot?
----------------------------------

Start with the :doc:`faq` and :doc:`common_mistakes` pages. You can also ask
questions in the community links in the sidebar, including the LumiBot GitHub
repository, Reddit, and Discord.

Indices and tables
==================

* :ref:`genindex`
* :ref:`modindex`
* :ref:`search`
