Fast Decision Options Put Credit Spread Gate (SPY)
==================================================

.. meta::
   :description: Sub-second Python options bot combining LumiBot OptionsHelper with self.agents.decide() to filter and trade delta-targeted SPY put credit spreads.

.. image:: ../docs/assets/ai-agent-workflows/fast-decision-crypto-futures-bot.png
   :alt: OptionsHelper selects a delta-targeted SPY put credit spread and a fast decision model approves or skips the multi-leg trade in milliseconds
   :width: 100%

Selecting option expirations and delta-targeted strikes is fast, exact math in
Python, while judging whether the trend and volatility backdrop is safe for
selling a put credit spread is an ideal single-pass AI decision. This strategy
pairs LumiBot's ``OptionsHelper`` with ``self.agents.decide()`` so candidate
spreads are built deterministically and approved or skipped in milliseconds.

.. raw:: html

   <div class="botspot-run-in-botspot" data-botspot-listing-url="https://botspot.trade/marketplace" hidden></div>

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Explore live options AI bots, cloud backtests, and one-click broker connections on BotSpot Marketplace without local setup.

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_fast_decision_options_credit_spread_bot_top">View / Run on BotSpot Marketplace</a>
      </div>

How it works
------------

Once per trading day, Python checks existing spread risk first and only calls
``self.agents.decide()`` when a valid, liquid put credit spread candidate exists:

1. **Deterministic exit management** uses ``OptionsHelper.check_spread_profit()`` and remaining DTE to close an open spread automatically at +50% profit, -100% stop loss, or 14 DTE with zero model calls.
2. **Candidate construction** computes ``SPY`` 20-day SMA, 5-day return, and 20-day realized volatility, skips sharp selloffs or extreme volatility spikes, then uses ``OptionsHelper.get_expiration_on_or_after_date()``, ``find_strike_for_delta()`` (-0.16 delta), and ``build_put_vertical_spread_orders()`` ($5 width) to price the mid-market credit.
3. **Sub-second spread gate** sends the compact spread and volatility snapshot to ``self.agents.decide()`` with ``action`` (``SELL_SPREAD`` / ``SKIP``), ``trend_safe`` (``predicate``), and ``setup_quality`` (``score`` across ``poor`` / ``acceptable`` / ``strong``).
4. **Atomic multi-leg execution** submits the spread via ``OptionsHelper.execute_orders(..., limit_type="mid")`` only when all thresholds pass.

Run it on BotSpot
-----------------

Explore ready-to-run options strategies and deploy continuously in the cloud on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_options_credit_spread_bot>`_. BotSpot hosts LumiBot strategies continuously, runs historical options backtests, and connects directly to Alpaca, Schwab, Interactive Brokers, and Tradier.

See live SPY put credit spread strategies running on BotSpot Marketplace right now:

* `Put Credit Spread AI Trading Bot on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/185f9234-170c-4365-9f08-a695492e78f1?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_credit_spread_live_ai>`_
* `SPY Monday Put Credit Spread on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/08dfa861-caa2-4bc9-9dfe-20e40a99c36c?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_credit_spread_live_monday>`_

Building custom options AI bots with Claude, Codex, Antigravity, or Cursor? Connect the free :doc:`BotSpot MCP <botspot_mcp>` for LumiBot skills, cloud backtesting, and logs. Want guided training on AI options bots? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_options_credit_spread_bot_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_options_credit_spread_bot_challenge>`_.

The code
--------

The complete options gate strategy is under 120 lines of Python and keeps delta
selection, spread construction, and multi-leg pricing deterministic while
delegating regime approval to ``self.agents.decide()``.

.. literalinclude:: ../lumibot/example_strategies/ai_fast_decision_options_credit_spread_bot.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   python -m lumibot.example_strategies.ai_fast_decision_options_credit_spread_bot

Add your decision-model key and options-capable broker credentials to ``.env``:

* ``OPENAI_API_KEY`` for ``openai/gpt-6-luna`` (default) or ``GEMINI_API_KEY`` for ``google/gemini-decision-1``
* ``ALPACA_API_KEY``, ``ALPACA_API_SECRET``, and ``ALPACA_IS_PAPER=true`` (or another options-enabled broker)

Set ``IS_BACKTESTING=true`` with ``BACKTESTING_START`` and ``BACKTESTING_END``
to backtest historical options chains, or ``IS_BACKTESTING=false`` to run live.

Good to know
------------

* Compare this fast decision gate with the full multi-turn :doc:`agents_example_put_credit_spread_ai_trading_bot` to see the tradeoff between Python-owned strike math with millisecond approval vs. agent-owned option-chain research.
* Short put credit spreads carry defined max loss equal to spread width minus credit received per share (times 100); always test on paper before live trading.
* Historical option backtesting requires an options-capable backtesting data source.

See :doc:`agents_examples` for more AI trading bots and :doc:`agents_decisions` for the full Fast Decision API reference.
