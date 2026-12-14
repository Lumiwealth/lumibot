:seo_title: LumiBot Quickstart: Build & Backtest Python or AI Trading Bots in Minutes

Start with LumiBot
******************

.. meta::
   :description: Install LumiBot with pip install lumibot, run your first Python or AI trading backtest in minutes, and connect live brokers with the same strategy code.

Traditional strategies are fully supported: define your own Python rules in a
``Strategy`` subclass, backtest, then configure a broker. AI agents are optional.
See :doc:`Python strategy examples <examples>` for buy-and-hold, momentum, and
bracket-order starting points.

.. include:: _snippets/botspot_mcp_callout.rst

**The strategy class can stay the same. The code that starts it must select a
backtest or a broker run.** See :doc:`strategy_run_modes` before copying an
example's runner. The AI examples are labeled by what direct file execution
actually does.

Choose what you want to build
-----------------------------

* **AI trading:** :doc:`Run your first AI backtest <agents_quickstart>` with an OpenAI API key (``OPENAI_API_KEY``) and the default ``openai/gpt-6-luna`` model, historical SPY prices, and complete Python code.
* **Your own trading rules:** :ref:`Backtest a Python strategy <first-python-backtest>` using daily stock prices. No model account is needed.
* **Research in another project:** :doc:`Use data and research components <standalone_components>` without creating a trading strategy.

Already building with an AI coding assistant? :doc:`Install the free LumiBot trading skills <claude_code_codex_cursor>`
in Claude Code, Codex or Cursor with one command, and give it :doc:`agent_start_here`.

Give strategy agents BotSpot research tools
-------------------------------------------

Recommended for agentic strategies: connect BotSpot once, then let agents discover
research datasets, retrieve SEC documents and read permitted Marketplace and
Community information. LumiBot remains usable independently.

.. code-block:: bash

   lumibot connect botspot

Connecting is free. See :doc:`botspot_mcp` for the available tools, account
permissions and historical-data limitations. Hosted backtests and deployment
from your coding assistant are separate BotSpot workflows with plan-based usage.

Install LumiBot
---------------

Use Python 3.10 or later in your own virtual environment:

.. code-block:: bash

   python -m pip install lumibot

Keep dependency resolution enabled when installing or upgrading. This source candidate requires
``PyJWT[crypto]>=2.15.1``, ``setuptools>=84.1.0`` and
``pandas-ta-classic>=0.6.52``. The newer indicator library works without the
removed ``pkg_resources`` interface, so the former ``setuptools<81`` workaround
is no longer needed. Published packages may use older dependency bounds.
Run ``python -m pip check`` after updating an existing
environment. These minimums do not resolve the remaining upstream constraints
on filelock, msgpack and OpenTelemetry; do not force incompatible versions to
make an audit report appear clean. Python 3.10 also retains a Pillow advisory
blocker because its patched release requires Python 3.11 or later.

The :doc:`AI quickstart <agents_quickstart>` includes the source-version install
command for its newest example. Follow that page's complete commands if you
choose the AI route.

Optional offline installation check
------------------------------------

This is a conventional Python check, **not an AI strategy**. It uses synthetic
prices and makes no model, market-data, or broker requests:

.. code-block:: bash

   python -m pip install "git+https://github.com/Lumiwealth/lumibot.git@version/4.6.19"
   LUMIBOT_DISABLE_DOTENV=true BACKTESTING_DATA_SOURCE=none python -m lumibot.example_strategies.first_backtest

It prints a simulated order and ending value so you can check the installation.
For AI trading, continue to :doc:`agents_quickstart` and configure your model key.

Connect a broker after your backtest
------------------------------------

The guide below uses Alpaca. See :doc:`brokers` for other supported connections.

Getting Started With Lumibot
============================

Welcome to Lumibot! This guide will help you get started with Lumibot. We hope you enjoy it!

Here are the steps to get started using the Alpaca broker. If you want to use a different broker, you can see the list of supported brokers under the brokers section.

.. note::

   **Advanced Configuration:** For live trading, you can optionally configure separate brokers for trading and data by setting the ``TRADING_BROKER`` and ``DATA_SOURCE`` environment variables. See the :doc:`deployment` section for details.

Step 1: Install the Package
---------------------------

.. note::

   **Before proceeding, ensure you have installed the latest version of Lumibot**. You can do this by running the following command:

.. code-block:: bash

    pip install lumibot --upgrade

Install the package on your computer:

.. code-block:: bash

    pip install lumibot

Step 2: Import the Following Modules
------------------------------------

.. code-block:: python

    # importing the trader class
    from lumibot.traders import Trader
    # importing the alpaca broker class
    from lumibot.brokers import Alpaca

Step 3: Create an Alpaca Paper Trading Account
----------------------------------------------

Create an Alpaca paper trading account: `https://alpaca.markets/ <https://alpaca.markets/>`_ (you can also use other brokers, but Alpaca is easiest to get started with).

.. note::

   **Make sure to use a paper trading account** at first to get comfortable with Lumibot without risking real money.

Step 4: Configure Your API Keys
-------------------------------

Copy your API_KEY and API_SECRET from the Alpaca dashboard and create a Config class like this:

.. code-block:: python

    ALPACA_CONFIG = {
        # Put your own Alpaca key here:
        "API_KEY": "YOUR_ALPACA_API_KEY",
        # Put your own Alpaca secret here:
        "API_SECRET": "YOUR_ALPACA_SECRET",
        # Set this to False to use a live account
        "PAPER": True
    }

Step 5: Create a Strategy Class
-------------------------------

Create a strategy class (See strategy section) e.g. class MyStrategy(Strategy) or import an example from our libraries, like this:

.. code-block:: python

    class MyStrategy(Strategy):
        # Custom parameters
        parameters = {
            "symbol": "SPY",
            "quantity": 1,
            "side": "buy"
        }

        def initialize(self, symbol=""):
            # Will make on_trading_iteration() run every 180 minutes
            self.sleeptime = "180M"

        def on_trading_iteration(self):
            symbol = self.parameters["symbol"]
            quantity = self.parameters["quantity"]
            side = self.parameters["side"]

            order = self.create_order(symbol, quantity, side)
            self.submit_order(order)

Step 6: Instantiate the Trader, Alpaca, and Strategy Classes
------------------------------------------------------------

This is broker setup for Step 8. You can skip Steps 3, 4, and 6 while learning
with the historical backtest in Step 7; backtesting does not need an Alpaca
trading account or ``Trader`` instance.

.. code-block:: python

    trader = Trader()
    broker = Alpaca(ALPACA_CONFIG)
    strategy = MyStrategy(name="My Strategy", budget=10000, broker=broker, symbol="SPY")

Step 7: Backtest the Strategy
-----------------------------

.. note::

   **Backtesting is a crucial step** to understand how your strategy would have performed in the past. It helps in refining and improving your strategy before going live.

.. code-block:: python

    from datetime import datetime
    from lumibot.backtesting import YahooDataBacktesting

    backtesting_start = datetime(2020, 1, 1)
    backtesting_end = datetime(2020, 12, 31)
    MyStrategy.run_backtest(
        YahooDataBacktesting,
        backtesting_start,
        backtesting_end,
        parameters={
            "symbol": "SPY"
        },
    )

Here is the historical backtest as a complete file. It ends after the
backtest; it does not start the broker runner from Step 8:

.. code-block:: python

    from datetime import datetime
    from lumibot.backtesting import YahooDataBacktesting
    from lumibot.strategies.strategy import Strategy

    class MyStrategy(Strategy):
        parameters = {
            "symbol": "SPY",
            "quantity": 1,
            "side": "buy"
        }

        def initialize(self, symbol=""):
            self.sleeptime = "180M"

        def on_trading_iteration(self):
            symbol = self.parameters["symbol"]
            quantity = self.parameters["quantity"]
            side = self.parameters["side"]
            order = self.create_order(symbol, quantity, side)
            self.submit_order(order)

    backtesting_start = datetime(2020, 1, 1)
    backtesting_end = datetime(2020, 12, 31)
    MyStrategy.run_backtest(
        YahooDataBacktesting,
        backtesting_start,
        backtesting_end,
        parameters={"symbol": "SPY"}
    )

Step 8: Start the Broker Runner
-------------------------------

.. note::

   **Running a strategy live** carries real financial risks. Start with paper trading to get familiar with the process and ensure your strategy works as expected.

.. code-block:: python

    trader.add_strategy(strategy)
    trader.run_all()

.. important::

   **And that's it!** Now try modifying the strategy to do what you want it to do.

For an alternative file with both runner paths, inspect `simple_start_single_file.py <https://github.com/Lumiwealth/lumibot/blob/version/4.6.3/lumibot/example_strategies/simple_start_single_file.py>`_ and select its backtest or broker branch explicitly.

.. include:: _snippets/botspot_cloud_hosting_callout.rst

Adding Trading Fees
===================

If you want to add trading fees to your backtesting, you can do so by setting up your backtesting like this:

.. code-block:: python

    from lumibot.backtesting import YahooDataBacktesting
    from lumibot.entities import TradingFee

    # Create trading fees: flat (per order), percent (of order value), or per-contract
    trading_fee_1 = TradingFee(flat_fee=5)  # $5 flat fee per order
    trading_fee_2 = TradingFee(percent_fee=0.01)  # 1% trading fee
    # For options/futures, use per_contract_fee instead:
    # trading_fee = TradingFee(per_contract_fee=0.65)  # $0.65 per contract

    backtesting_start = datetime(2020, 1, 1)
    backtesting_end = datetime(2020, 12, 31)
    strategy.run_backtest(
        YahooDataBacktesting,
        backtesting_start,
        backtesting_end,
        parameters={"symbol": "SPY"},
        buy_trading_fees=[trading_fee_1, trading_fee_2],
        sell_trading_fees=[trading_fee_1, trading_fee_2],
    )

Profiling to Improve Performance
================================

Sometimes you may want to profile your code to see where it is spending the most time and improve performance.

We recommend using the `yappi` library to profile your code. You can install it with the following command in your terminal:

.. code-block:: bash

    pip install yappi

Once installed, you can use `yappi` to profile your code like this:

.. code-block:: python

    import yappi

    # Start the profiler
    yappi.start()

    #######
    # Run your code here, eg. a backtest
    #######
    MachineLearningLongShort.run_backtest(
        PandasDataBacktesting,
        backtesting_start,
        backtesting_end,
        pandas_data=pandas_data,
        benchmark_asset="TQQQ",
    )

    # Stop the profiler
    yappi.stop()

    # Save the results to files
    yappi.get_func_stats().print_all()
    yappi.get_thread_stats().print_all()

    # Save the results to a file
    yappi.get_func_stats().save("yappi.prof", type="pstat")

To get the results of the profiling, you can use snakeviz to visualize the results. You can install snakeviz with the following command in your terminal:

.. code-block:: bash

    pip install snakeviz

Once installed, you can use snakeviz to visualize the results like this:

.. code-block:: bash

    snakeviz yappi.prof

This will open a web browser with a visualization of the profiling results.

.. note::

   **Profiling can slow down your code**, so it is recommended to only use it when you need to.

.. note::

   **Profiling can be complex**, so it is recommended to read the `yappi documentation <https://yappi.readthedocs.io/en/latest/>`__.

.. include:: _snippets/botspot_competition_callout.rst

Frequently asked questions
==========================

What is the fastest way to test a strategy?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use Yahoo Finance backtesting. It is free and needs no API keys. Import
``YahooDataBacktesting``, set a date range, and call ``run_backtest()`` as shown
in Step 7 above.

Do I need a broker account to get started?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

No. You can backtest strategies with free data from Yahoo Finance without any
broker account. You only need a broker when you are ready to paper trade or go
live. Alpaca offers free paper trading accounts.

Is LumiBot free?
~~~~~~~~~~~~~~~~

Yes. LumiBot is free and open source under the GPL 3.0 license. You install it
with ``pip install lumibot``. Your broker, data provider or AI model provider
may charge for their own services.

Where is LumiBot on GitHub?
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The source code is at
`github.com/Lumiwealth/lumibot <https://github.com/Lumiwealth/lumibot>`_. The
``lumibot/example_strategies`` folder there has ready-to-run example
strategies.

What Python version does LumiBot need?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Python 3.10 or later. Install LumiBot in your own virtual environment.

Can I build an AI-powered trading strategy?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. LumiBot supports AI trading agents that use LLMs to make decisions on
every bar. Create an agent in ``initialize()``, run it from
``on_trading_iteration()``, and it can call external tools, analyze data with
DuckDB, and submit orders. The same strategy class works for backtesting and
live trading. See :doc:`agents` for the full guide.

Why must I use self.get_datetime() instead of datetime.now()?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

During backtesting, ``datetime.now()`` returns the real current time, not the
simulated historical time. Your strategy would think it is in the present while
it is replaying past data. Always use ``self.get_datetime()``. It works
correctly in both backtesting and live trading.

How do I switch from paper trading to live trading?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

In the Alpaca config from Step 4, set ``"PAPER": False`` to use a live account.
Live trading uses real money, so test with a paper account first. See
:doc:`brokers` for other brokers.

How do I add trading fees to a backtest?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Create ``TradingFee`` objects with a flat fee, a percent fee or a per contract
fee. Pass them to ``run_backtest()`` with ``buy_trading_fees`` and
``sell_trading_fees``. See Adding Trading Fees above.

Where can I find more help?
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Check the :doc:`faq` for 70+ answered questions covering backtesting, brokers,
AI agents, options, crypto, and more.

Want help building your first AI trading bot?
---------------------------------------------

**Join the free challenge with Rob Grzesik, creator of LumiBot.**
Follow the training and learn how to turn an idea into an AI trading strategy.

.. image:: ../docs/assets/ai-trading/rob-get-started.png
   :alt: Learn with Rob Grzesik, creator of LumiBot. Join the FREE challenge.
   :width: 640px
   :align: center
   :class: lumibot-learning-image
   :target: https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=setup_challenge_image


`Join the free challenge → <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=free_challenge>`_

For deeper training, explore the `AI Trading Bootcamp <https://botspot.trade/courses/ai-trading-bootcamp?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=bootcamp>`_.
LumiBot remains free and open source.
