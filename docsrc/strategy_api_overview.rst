:seo_title: LumiBot Strategy API Overview: Python Trading & Backtesting Methods

Strategy API Overview
=====================

.. meta::
   :description: Complete reference overview of the LumiBot Python Strategy API: prices, historical bars, positions, orders, schedules, backtesting, and live trading lifecycle methods.

Most LumiBot strategies need one lifecycle method and a small group of data,
account, and order methods. Start with this complete daily-stock example:

.. include:: _snippets/botspot_mcp_callout.rst

.. code-block:: python

   from datetime import datetime

   from lumibot.backtesting import YahooDataBacktesting
   from lumibot.strategies import Strategy


   class BuyAndHold(Strategy):
       def initialize(self):
           self.sleeptime = "1D"

       def on_trading_iteration(self):
           if self.first_iteration:
               price = self.get_last_price("SPY")
               quantity = int(self.get_cash() // price)
               order = self.create_order("SPY", quantity, "buy")
               self.submit_order(order)


   if __name__ == "__main__":
       BuyAndHold.run_backtest(
           YahooDataBacktesting,
           datetime(2025, 1, 1),
           datetime(2025, 2, 1),
       )

Core methods
------------

.. list-table:: Common Strategy methods
   :header-rows: 1
   :widths: 24 42 34

   * - Task
     - Method
     - Detailed reference
   * - Read the latest price
     - ``self.get_last_price(asset)``
     - :doc:`strategy_methods.data`
   * - Read historical bars
     - ``self.get_historical_prices(asset, length, timestep)``
     - :doc:`strategy_methods.data`
   * - Read cash and positions
     - ``self.get_cash()`` and ``self.get_positions()``
     - :doc:`strategy_methods.account`
   * - Create and submit an order
     - ``self.create_order(...)`` and ``self.submit_order(order)``
     - :doc:`strategy_methods.orders`
   * - Run logic on a schedule
     - ``initialize()`` and ``on_trading_iteration()``
     - :doc:`lifecycle_methods`
   * - Backtest the strategy
     - ``Strategy.run_backtest(...)``
     - :doc:`backtesting.backtesting_function`

Use :doc:`strategy_properties` for fields such as ``first_iteration`` and
``portfolio_value``. Continue to :doc:`strategy_methods` for the complete
categorized method reference or :doc:`agents_quickstart` to add an AI agent to
the same lifecycle.

Choose how to use LumiBot
-------------------------

Use a ``Strategy`` subclass for trading and backtesting, including AI teams.
Use :doc:`standalone_components` for selected data/research helpers in another
program. A configured strategy can run continuously with ``run_live()`` or
execute one scheduled lifecycle with ``run_live(run_once=True)``. The latter is
not an arbitrary step-through-backtest API.

There is no requirement for a function named ``main``. An
``if __name__ == "__main__":`` guard prevents your runner executing on import.
See :doc:`agent_start_here` for exact entry points for coding agents.
