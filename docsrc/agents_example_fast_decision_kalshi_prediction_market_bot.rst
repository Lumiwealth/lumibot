Fast Decision Kalshi Prediction Market Bot (24/7)
=================================================

.. meta::
   :description: Sub-second 24/7 Kalshi prediction market bot using LumiBot self.agents.decide() to compare implied YES/NO odds against calibrated model probability and resolution clarity.

.. image:: ../docs/assets/ai-agent-workflows/kalshi-prediction-market-bot.png
   :alt: Fast decision model compares Kalshi implied YES probabilities against calibrated model estimates and resolution clarity before sizing risk-capped event contract orders
   :width: 100%

Kalshi event contracts trade around the clock on macro announcements, Federal Reserve decisions, weather outcomes, and financial milestones. This 24/7 bot pairs fast Python odds-change and cooldown filters with LumiBot's sub-second ``self.agents.decide()`` API (OpenAI ``openai/gpt-6-luna`` or Google ``google/gemini-decision-1``) to compare implied YES probabilities against calibrated model probabilities without running a slow multi-turn tool loop on every flat tick.

.. raw:: html

   <div class="botspot-run-in-botspot" data-botspot-listing-url="https://botspot.trade/marketplace" hidden></div>

.. admonition:: View or Run on BotSpot Marketplace
   :class: tip

   Explore live AI trading bots, cloud backtests, and one-click broker connections on BotSpot Marketplace without local setup.

   .. raw:: html

      <div class="course-cta-row">
        <a class="course-button course-button-primary" href="https://botspot.trade/marketplace?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_examples&amp;utm_content=agents_example_fast_decision_kalshi_prediction_market_bot_top">View / Run on BotSpot Marketplace</a>
      </div>

How it works
------------

Every 30 minutes around the clock (``self.set_market("24/7")``), Python reads live or point-in-time Kalshi contract quotes and wakes the decision agent only when implied odds shift meaningfully or the cooldown elapses:

1. **Focused market scan and single-quote pre-filter** builds ``Asset(ticker, asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes"|"no")`` contracts from ``tickers`` or a focused list of 2 to 3 liquid ``series_tickers`` (``KXFEDDECISION``, ``KXAAAGASW``, capped at ``<= 4`` contracts to avoid Kalshi HTTP 429 rate limits). It reads the ``yes`` quote once per contract, derives ``no`` odds without double-fetching, plots ``Implied YES Prob`` with ``self.add_line()``, and skips flat bars inside ``cooldown_bars`` unless odds move by at least ``min_odds_move``.
2. **Sub-second decision gate** calls ``self.agents.decide()`` with the market's point-in-time metadata (``get_market_metadata``) and live quotes, asking three typed questions: ``yes_true_prob`` (``predicate`` probability), ``resolution_clarity`` (``score`` across ``unclear`` / ``moderate`` / ``clear``), and ``action`` (``choice``: ``BUY_YES``, ``BUY_NO``, or ``SKIP``).
3. **Edge-and-clarity sizing** plots ``Model YES Prob`` alongside implied odds, trades only when ``abs(model_prob - implied_yes) >= min_edge`` and ``resolution_clarity >= min_clarity``, scales stake inside ``max_bet_usd`` by edge and clarity, submits an IOC contract buy, and plots entries with ``self.add_marker()``.

Swap ``decision_model`` between ``openai/gpt-6-luna`` (default), ``google/gemini-decision-1`` (~465 ms, zero output tokens), and ``chatgpt/gpt-6-luna`` ($0.00 local backtesting via your ChatGPT subscription).

Run it on BotSpot
-----------------

Discover community prediction-market bots and run 24/7 cloud strategies on `BotSpot Marketplace <https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_kalshi_prediction_market_bot>`_. BotSpot hosts LumiBot strategies around the clock and connects directly to supported brokers and exchanges.

See a live Kalshi AI strategy running on BotSpot Marketplace and the Kalshi setup guide:

* `AI Kalshi Prediction Bot on BotSpot Marketplace <https://botspot.trade/marketplace/strategy/69db4565-7b71-460b-bc99-80849cd3df31?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_kalshi_live_bot>`_
* `Connect AI to Kalshi Guide <https://botspot.trade/guides/connect-ai-to-kalshi?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_kalshi_guide>`_

Building custom Kalshi fast-decision bots with Claude, Codex, Antigravity, or Cursor? Connect the free :doc:`BotSpot MCP <botspot_mcp>` for LumiBot skills, cloud backtesting, and logs. Want hands-on training in AI trading bots across stocks, options, crypto, and prediction markets? Explore `BotSpot Courses <https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_kalshi_prediction_market_bot_courses>`_ or join the `free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_fast_decision_kalshi_prediction_market_bot_challenge>`_.

The code
--------

The complete Kalshi fast-decision strategy is under 120 lines of Python and demonstrates ``PREDICTION_CONTRACT`` quoting, odds-move pre-filtering, ``predicate`` + ``score`` + ``choice`` gating, edge-scaled sizing, and probability plotting.

.. literalinclude:: ../lumibot/example_strategies/ai_fast_decision_kalshi_prediction_market_bot.py
   :language: python

Run it yourself
---------------

.. code-block:: bash

   pip install lumibot
   python -m lumibot.example_strategies.ai_fast_decision_kalshi_prediction_market_bot

Add your decision-model key and Kalshi credentials to your ``.env`` file:

* ``OPENAI_API_KEY`` for ``openai/gpt-6-luna`` (default) or ``GEMINI_API_KEY`` / ``GOOGLE_API_KEY`` for ``google/gemini-decision-1``
* ``KALSHI_API_KEY_ID``
* ``KALSHI_PRIVATE_KEY`` (or ``KALSHI_PRIVATE_KEY_PATH``)
* ``KALSHI_IS_DEMO=true`` (start in Kalshi's demo environment before trading live capital)

Set ``IS_BACKTESTING=true`` with ``BACKTESTING_START`` and ``BACKTESTING_END`` to replay completed Kalshi candles point-in-time through ``KalshiBacktesting``, or ``IS_BACKTESTING=false`` to run 24/7 against Kalshi demo or live markets.

Good to know
------------

* Keep ``series_tickers`` focused (2 to 3 liquid series, ``max_markets <= 4``) and read the ``yes`` quote once per contract (fetching the ``no`` quote only when placing a ``BUY_NO`` trade) so live and backtest loops stay well below Kalshi API rate limits.
* Skipping flat odds inside ``cooldown_bars`` avoids burning model latency when implied probabilities have not moved, while ``AgentReplayCache`` replays identical backtest evidence in under a millisecond at $0.00.
* Event contracts settle to $1.00 or $0.00 at resolution, meaning any contract held to expiration can lose 100% of the stake paid. Always keep ``max_bet_usd`` sized to risk you are willing to lose.
* Need a full multi-turn research agent that searches live news and discovers contracts autonomously? Compare with :doc:`agents_example_kalshi_prediction_bot`.

See :doc:`agents_examples` for more AI trading bots and :doc:`agents_decisions` for the full Fast Decision API reference.
