Weekly Investor Views AI Trading Bot (vidIQ MCP)
================================================

.. meta::
   :description: Python AI trading bot that connects to the vidIQ YouTube MCP server weekly to track top investor interviews and mirror 4 to 8 diversified stocks or ETFs.

.. image:: ../docs/assets/ai-agent-workflows/weekly-investor-views-vidiq-bot.png
   :alt: Research agent queries vidIQ YouTube MCP for recent top investor interviews and hands ideas to the trading agent
   :width: 100%

Every week, prominent fund managers and macro investors discuss their highest-conviction ideas in long-form YouTube interviews. This bot connects a LumiBot research agent to the external vidIQ MCP server to search recent interviews, read transcripts, extract concrete investable themes, and hand four to eight diversified stock or ETF picks to a trading agent.

How it works
------------

This strategy runs on a weekly cadence (Mondays, or immediately on first launch) using two specialized agents:

1. **Research agent** connects to the remote vidIQ MCP server via LumiBot's built-in ``MCPServer`` client, runs focused YouTube searches covering investors such as Ray Dalio, Bill Ackman, Stan Druckenmiller, Chris Camillo, Peter Thiel, Paul Tudor Jones, David Einhorn, Howard Marks, Warren Buffett, and David Tepper, and reads transcripts from recent interviews published before today to verify four to eight concrete stock or ETF ideas.
2. **Trading agent** builds a diversified portfolio of four to eight holdings mirroring those verified ideas, investing roughly 95% of available equity with at most 25% in any single ticker. When weekly investor views shift, it sells outdated holdings first, never shorts, and never exceeds available cash.

Want to follow a different list of investors, industry podcasts, or sector experts? Edit the names directly in the researcher's prompt.

Run it on BotSpot
-----------------

Explore AI strategies and run bots in the cloud on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_weekly_investor_views_vidiq>`_. BotSpot hosts LumiBot strategies, tracks backtests, and links your broker account without local server maintenance.

Using Claude, ChatGPT, Codex, or Cursor to customize this bot? Connect the free :doc:`BotSpot MCP <botspot_mcp>` for LumiBot strategy skills and cloud backtesting. Want structured guidance on connecting external MCP servers and live trading bots? Check out `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_weekly_investor_views_vidiq_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_weekly_investor_views_vidiq_challenge>`_.

The code
--------

The full strategy fits in under 90 lines of Python and shows how cleanly any remote MCP server plugs into a LumiBot agent using ``MCPServer``.

.. literalinclude:: ../lumibot/example_strategies/ai_weekly_investor_views_vidiq.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   python -m lumibot.example_strategies.ai_weekly_investor_views_vidiq

Set ``OPENAI_API_KEY``, ``VIDIQ_API_KEY``, and your broker credentials (for example ``ALPACA_API_KEY``, ``ALPACA_API_SECRET``, and ``ALPACA_IS_PAPER=true``) in your ``.env`` file. To run locally with a ChatGPT subscription instead of an OpenAI API key, follow :doc:`agents_chatgpt` and change ``model`` to ``chatgpt/gpt-6-luna``.

With ``IS_BACKTESTING=true``, the script runs a historical backtest on Yahoo Finance daily data over ``BACKTESTING_START`` and ``BACKTESTING_END``. With ``IS_BACKTESTING=false``, the same strategy runs live with your configured broker.

Good to know
------------

* The research agent caps searches and transcript reads per weekly cycle so vidIQ MCP credit usage stays predictable.
* Weekly gating via ``self.vars`` ensures the agents run once per ISO week rather than re-querying YouTube every single trading day.
* In historical backtests, the research agent filters strictly to videos published before the simulated date, but YouTube search availability for older videos depends on what the remote MCP server returns.
* This example is inspired by public interviews and is not affiliated with or endorsed by any named investor or vidIQ. Backtest results do not guarantee future performance.

See :doc:`agents_examples` for more AI trading bots and :doc:`strategy_run_modes` for backtest and live runners.
