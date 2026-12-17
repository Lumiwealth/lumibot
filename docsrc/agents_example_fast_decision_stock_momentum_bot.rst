Fast Decision Stock and ETF Momentum Bot (SPY / QQQ)
====================================================

.. meta::
   :description: Sub-second Python AI momentum bot using LumiBot self.agents.decide() with EMA 9/21 and RSI 14 pre-filters, score-based sizing, and stop-loss rules on SPY or QQQ.

.. image:: ../docs/assets/ai-agent-workflows/fast-decision-crypto-futures-bot.png
   :alt: Python EMA and RSI pre-filters wake a sub-second decision model only on candidate SPY or QQQ momentum setups before sizing and placing orders
   :width: 100%

Trading stock and ETF momentum on ``SPY`` or ``QQQ`` does not require calling an
AI model on every quiet bar. This strategy computes fast Python EMA 9/21, RSI 14,
and breakout/pullback filters first, wakes LumiBot's sub-second
``self.agents.decide()`` API only when a candidate setup fires, scales share
quantity by the returned rubric ``score``, and enforces deterministic Python
stop-loss and take-profit guardrails.

.. raw:: html

   <div class="botspot-run-in-botspot" data-botspot-listing-url="https://botspot.trade/marketplace" hidden></div>

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Explore live AI trading bots, cloud backtests, and one-click broker connections on BotSpot Marketplace without local setup.

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_fast_decision_stock_momentum_bot_top">View / Run on BotSpot Marketplace</a>
      </div>

How it works
------------

On every daily (or 15-minute intraday) bar, Python does the fast indicator math
and wakes the decision model only when a real setup or exit trigger appears:

1. **Python pre-filter and chart overlays** load 40 completed bars for ``SPY`` (or ``QQQ``), compute ``EMA9``, ``EMA21``, ``RSI(14)``, 5-bar return, and breakout/pullback flags, and plot ``EMA9`` and ``EMA21`` with ``self.add_line()``. Quiet bars and bars inside ``cooldown_bars`` return immediately at zero model cost.
2. **Hard risk exits** check ``stop_loss_pct`` (-3%) and ``take_profit_pct`` (+6%) in deterministic Python before making any model call.
3. **Sub-second decision gate** invokes ``self.agents.decide()`` with three typed questions: ``action`` (``choice``: ``BUY`` / ``HOLD`` / ``EXIT``), ``setup_valid`` (``predicate`` probability), and ``conviction`` (``score`` across ``weak`` / ``moderate`` / ``strong``).
4. **Score-scaled execution** sizes entries at full allocation when ``conviction >= 1.3`` or half size when ``0.8 <= conviction < 1.3``, and marks entries and exits on the chart with ``self.add_marker()``.

Swap ``decision_model`` between ``openai/gpt-6-luna`` (default),
``google/gemini-decision-1`` (~465 ms, zero output tokens), and
``chatgpt/gpt-6-luna`` ($0.00 local backtesting via your ChatGPT subscription).

Run it on BotSpot
-----------------

Explore ready-to-run stock momentum bots and deploy continuously in the cloud on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_stock_momentum_bot>`_. BotSpot hosts LumiBot strategies continuously, runs historical backtests, and connects directly to Alpaca, Schwab, Interactive Brokers, and other supported brokers.

Building custom fast-decision bots with Claude, Codex, Antigravity, or Cursor? Connect the free :doc:`BotSpot MCP <botspot_mcp>` for LumiBot skills, cloud backtesting, and logs. Want guided training on AI momentum bots? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_stock_momentum_bot_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_stock_momentum_bot_challenge>`_.

The code
--------

The complete strategy is under 120 lines of Python and demonstrates Python setup
pre-filtering, ``choice`` + ``predicate`` + ``score`` gating, score-based sizing,
and chart plotting.

.. literalinclude:: ../lumibot/example_strategies/ai_fast_decision_stock_momentum_bot.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   python -m lumibot.example_strategies.ai_fast_decision_stock_momentum_bot

Add the key matching ``decision_model`` to your ``.env`` file:

* ``OPENAI_API_KEY`` for ``openai/gpt-6-luna`` (default)
* ``GEMINI_API_KEY`` or ``GOOGLE_API_KEY`` for ``google/gemini-decision-1``
* Or set ``decision_model="chatgpt/gpt-6-luna"`` with your local ChatGPT OAuth profile for zero-API-cost local backtests

Set ``IS_BACKTESTING=true`` with ``BACKTESTING_START`` and ``BACKTESTING_END``
to backtest directly on Yahoo daily bars with no broker credentials required, or
switch ``timeframe="minute"`` with Alpaca for 15-minute intraday execution.

Good to know
------------

* Filtering quiet bars with ``EMA9 > EMA21`` plus a breakout or pullback check and ``cooldown_bars=2`` dramatically cuts decision calls compared to invoking ``decide()`` on every bar.
* ``AgentReplayCache`` replays identical backtest evidence in under a millisecond at $0.00 during repeated parameter tuning runs.
* Backtests verify strategy mechanics and risk exits, not future profitability.

See :doc:`agents_examples` for more AI trading bots and :doc:`agents_decisions` for the full Fast Decision API reference.
