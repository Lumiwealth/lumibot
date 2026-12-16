Hybrid Two-Tier AI Bot (Fast Decision Gate + Full Agent Team)
=============================================================

.. meta::
   :description: Hybrid Python AI trading bot pairing a sub-second self.agents.decide() screener with full multi-turn analyst and trader agents (.run()) on regime shifts.

.. image:: ../docs/assets/ai-agent-workflows/fast-decision-crypto-futures-bot.png
   :alt: Three-tier hybrid architecture: Python pre-filter and sub-second decision gate wake a full multi-turn analyst and trader team only on regime shifts
   :width: 100%

This flagship hybrid strategy shows **both kinds of LumiBot AI working together**.
Instead of paying multi-turn LLM latency and token costs on every quiet trading
bar, Python filters out flat noise, ``self.agents.decide()`` evaluates candidate
bars in milliseconds as a low-cost gate, and only high-conviction regime shifts
wake the full multi-turn ``analyst`` and ``trader`` agents (``.run()``).

.. raw:: html

   <div class="botspot-run-in-botspot" data-botspot-listing-url="https://botspot.trade/marketplace" hidden></div>

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Explore live hybrid AI trading teams, cloud backtests, and one-click broker connections on BotSpot Marketplace without local setup.

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_fast_decision_hybrid_agent_gate_bot_top">View / Run on BotSpot Marketplace</a>
      </div>

How it works
------------

Every trading bar flows through three escalating tiers so expensive multi-turn
reasoning runs only when the market actually moves:

1. **Tier 1 (Deterministic Python pre-filter, <1 ms, $0):** Computes ``EMA9``, ``EMA21``, EMA crossover state, and 5-day/20-day returns, plots both EMAs with ``self.add_line()``, and skips quiet bars with ``abs(ret_5d_pct) < min_move_pct`` and no crossover.
2. **Tier 2 (Sub-second Fast Decision Gate via ``self.agents.decide()``):** Screens candidate bars with zero output tokens using ``route`` (``ESCALATE_LONG`` / ``ESCALATE_DEFENSIVE`` / ``STAY_QUIET``), ``regime_shift`` (``predicate``), and ``urgency`` (``score`` across ``low`` / ``elevated`` / ``high``). If the gate stays quiet or falls below threshold, the full agent team stays asleep.
3. **Tier 3 (Full Multi-Turn ``analyst`` + ``trader`` Team via ``.run()``):** Only on high-conviction escalations, Python plots a purple ``Wake Team`` star marker and runs the read-only ``analyst`` agent followed by the risk-capped ``trader`` agent (passing the ``decision_gate`` verdict and ``analyst_brief`` in ``context``).

Run it on BotSpot
-----------------

Explore ready-to-run hybrid AI teams and deploy continuously in the cloud on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_hybrid_agent_gate_bot>`_. BotSpot hosts LumiBot strategies continuously, captures full agent traces and tear sheets, and connects directly to your broker.

Building custom hybrid AI strategies with Claude, Codex, Antigravity, or Cursor? Connect the free :doc:`BotSpot MCP <botspot_mcp>` for LumiBot skills, cloud backtesting, and logs. Want guided training on two-tier AI trading systems? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_hybrid_agent_gate_bot_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_hybrid_agent_gate_bot_challenge>`_.

The code
--------

The complete two-tier hybrid strategy is under 115 lines of Python and lets you
configure ``decision_model`` (e.g. ``google/gemini-decision-1``) independently
from ``agent_model`` (e.g. ``openai/gpt-6-luna``).

.. literalinclude:: ../lumibot/example_strategies/ai_fast_decision_hybrid_agent_gate_bot.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   python -m lumibot.example_strategies.ai_fast_decision_hybrid_agent_gate_bot

Add your model keys to your ``.env`` file:

* ``OPENAI_API_KEY`` for ``openai/gpt-6-luna`` (default for both gate and full team)
* Optional ``GEMINI_API_KEY`` if you set ``decision_model="google/gemini-decision-1"`` for ultra-fast gating while keeping ``agent_model="openai/gpt-6-luna"`` for deep reasoning

Set ``IS_BACKTESTING=true`` with ``BACKTESTING_START`` and ``BACKTESTING_END``
to backtest directly on Yahoo daily bars, or ``IS_BACKTESTING=false`` to run
live on your configured broker.

Good to know
------------

* Only the ``trader`` agent has ``allow_trading=True``; the ``analyst`` agent is strictly read-only, and ``self.agents.decide()`` is always read-only.
* Mixing providers works seamlessly: use ``google/gemini-decision-1`` (~465 ms) for Tier 2 gating and ``openai/gpt-6-luna`` (medium reasoning) for Tier 3 research and execution.
* Both ``self.agents.decide()`` and ``.run()`` integrate with ``AgentReplayCache`` so warm backtest reruns replay instantly.

See :doc:`agents_examples` for more AI trading bots, :doc:`agents_decisions` for the Decisions API guide, and :doc:`agents` for full agent architecture.
