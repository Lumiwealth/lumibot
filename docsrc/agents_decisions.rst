Fast Decision Models (``self.agents.decide``)
=============================================

.. meta::
   :description: Call Google Gemini /v1beta/decisions or OpenAI /v1/decisions with self.agents.decide() for sub-second, zero-output-token trading decisions, backtest speed tips, and examples.

Use ``self.agents.decide(...)`` when your strategy needs a fast, typed decision
over evidence Python already fetched (prices, indicators, headlines, option
spread telemetry, JSON snapshots, or chart images) without waiting through a
multi-turn tool-calling agent loop.

Decision models evaluate shared multimodal evidence against typed ``predicate``,
``choice``, and ``score`` questions in a single forward pass with **zero output
tokens**, and integrate automatically with LumiBot's ``AgentReplayCache`` for
deterministic sub-millisecond warm backtest replay.

.. include:: _snippets/botspot_mcp_callout.rst

Mental Model: Regular LLM Agents vs. Fast Decision AIs vs. Hybrid
-----------------------------------------------------------------

Every AI strategy in LumiBot fits one of three patterns:

* **Regular Multi-Turn LLM Agents (``self.agents.create()`` / ``.run()``):**
  Give an agent goals and tools, and let it search filings, fetch quotes, reason
  across multiple turns, and submit broker orders on its own.
* **Fast Single-Pass Decision AIs (``self.agents.decide()``):**
  Python gathers the exact bars, indicators, headlines, or chart image, asks a
  decision model structured questions in one forward pass, and executes
  deterministic Python position sizing, stops, and orders in milliseconds.
* **Hybrid (Fast Decision Gate + Full Agent Team):**
  Python pre-filters noise bars, ``self.agents.decide()`` screens candidate bars
  in milliseconds, and ONLY high-conviction alerts wake full multi-turn
  ``analyst`` and ``trader`` agents via ``.run()``.

.. list-table:: Choosing between Fast Decision AIs, Regular LLM Agents, and Hybrid bots
   :header-rows: 1
   :widths: 16 28 28 28

   * - Dimension
     - Fast Decision AIs (``self.agents.decide()``)
     - Regular LLM Agents (``self.agents["name"].run()``)
     - Hybrid (``decide()`` Gate + ``run()`` Team)
   * - Execution shape
     - Single forward pass, zero output tokens
     - Multi-turn reasoning loop with built-in, custom, and MCP tools
     - Sub-second gate on candidate bars; multi-turn loop only on alerts
   * - Latency & cost
     - ~465 ms on ``google/gemini-decision-1`` (~$0.10/1M input, $0.00 output); $0 local on ``chatgpt/gpt-6-luna``
     - Seconds per turn; input + reasoning + output tokens
     - Near-decision cost on quiet periods; full reasoning when it matters
   * - Best use cases
     - Intraday momentum, futures/crypto scalping, options credit-spread gating, news catalyst triage, chart scoring
     - Open-ended stock discovery, SEC/FRED/web research, bull/bear debates, discretionary options management
     - Regime-shift detection that triggers deep research and risk-reviewed execution
   * - Order ownership
     - Read-only evaluator; Python owns sizing, stops, and ``self.submit_order()``
     - Trading agent calls order tools and verifies fills directly
     - Trading agent owns orders when woken; Python enforces hard gates
   * - Output type
     - Typed ``DecisionResult`` (``choice()``, ``probability()``, ``score()``)
     - ``AgentRunResult`` (``summary``, ``text``, tool traces, optional ``output_schema``)
     - Both: ``DecisionResult`` passed in ``context`` to downstream ``.run()``

Supported Providers and Authentication
--------------------------------------

LumiBot routes ``self.agents.decide(model=...)`` automatically from the model ID:

- **Google Gemini Decisions API** (``model="google/gemini-decision-1"``,
  ``"gemini-decision-1"``, or ``"models/gemini-decision-1"``): calls
  ``POST /v1beta/decisions`` (default base
  ``https://generativelanguage.googleapis.com``, overridable via ``base_url``).
  Delivers sub-second (~465 ms) single-pass decisions at ~$0.10 per 1M input
  tokens and $0.00 output tokens. Authenticate with ``GOOGLE_API_KEY``,
  ``GEMINI_API_KEY``, or explicit ``api_key=...``.
- **OpenAI Decisions API** (``model="openai/gpt-6-luna"`` or ``"gpt-6-luna"``):
  calls ``POST /v1/decisions`` (default base ``https://api.openai.com``,
  overridable via ``OPENAI_BASE_URL`` or ``base_url``). Authenticate with
  ``OPENAI_API_KEY`` or explicit ``api_key=...``.
- **ChatGPT Subscription Decisions** (``model="chatgpt/gpt-6-luna"``):
  uses your local ChatGPT OAuth profile (``LUMIBOT_CHATGPT_HOME``) with strict
  JSON-schema structured responses (``reasoning.effort="none"``) on
  ``POST /v1/responses`` for **$0.00 API-spend local backtesting**, returning
  the exact same typed ``DecisionResult`` with automatic ``AgentReplayCache``.
- **Nace Drex** (``model="nace/drex-max-finance"``): calls Nace's
  OpenAI-compatible ``POST /v1/decisions`` (default base
  ``https://console.nace.ai``, overridable via ``base_url``). Authenticate
  with ``NACE_API_KEY`` or explicit ``api_key=...``. Never routed through the
  managed gateway. Images must be inline PNG, JPEG, or WebP: pass a
  ``pathlib.Path``, raw ``bytes``, or a ``data:image/...;base64,...`` URI;
  Nace rejects other formats (such as GIF) and HTTPS image URLs with HTTP 422.
- **Managed BotSpot AI Gateway**: when no personal BYOK key or custom
  ``base_url`` is supplied and hosted gateway credentials
  (``LUMIBOT_AI_GATEWAY_URL`` / ``LUMIBOT_AI_GATEWAY_TOKEN`` or legacy
  ``BOTSPOT_AI_GATEWAY_URL`` / ``BOTSPOT_AI_GATEWAY_TOKEN``) are present,
  LumiBot automatically routes both OpenAI and Gemini decision requests through
  the managed ``/v1/decisions`` endpoint and renews short-lived tokens
  automatically.

Method Signature
----------------

.. code-block:: python

   result = self.agents.decide(
       model="openai/gpt-6-luna",          # or "google/gemini-decision-1" or "chatgpt/gpt-6-luna"
       evidence=...,                        # str, JSON dict/list, messages, or multimodal dict
       questions=...,                       # list[dict] or dict[name, spec]
       timeout_seconds=15.0,                # HTTP request timeout
       cache=None,                          # None = auto-enabled in backtests, False in live
       replay_scope=None,                   # optional cache namespace string
       api_key=None,                        # optional explicit API key override
       base_url=None,                       # optional provider base URL override
       prompt_cache_key=None,               # optional OpenAI prompt cache key
   )

Evidence Shapes
---------------

``evidence`` can be passed in any of five normalized formats:

1. **Plain text** (``str``): e.g. a headline, filing excerpt, or market brief.
2. **Structured JSON** (``dict`` or ``list``): serialized deterministically
   (sorted keys) into the provider's structured input format.
3. **Multimodal shorthand dict**: any subset of ``{"text": str, "json": Any, "image": ..., "images": [...]}``.
   Each image can be a ``pathlib.Path``, raw ``bytes``, a ``data:image/...;base64,...``
   URI, an HTTPS URL, or a dict with ``image_url`` / ``bytes`` / ``path``.
   LumiBot automatically formats OpenAI ``input_text`` / ``input_json`` / ``input_image``
   blocks and Gemini ``/v1beta/decisions`` typed ``{"type": "text", ...}`` /
   ``{"type": "image", "data": ..., "mime_type": ...}`` /
   ``{"type": "image", "uri": ...}`` blocks.
4. **Explicit input parts list**: list of ``{"type": "input_text", "text": ...}``,
   ``{"type": "input_json", "data": ...}``, and ``{"type": "input_image", ...}``.
5. **Chat messages list**: list of ``{"role": ..., "content": ...}`` objects.

Question Types
--------------

Pass ``questions`` either as a list of dicts (each with a unique ``name``) or as
a dict mapping ``name -> spec``:

- ``predicate`` (aliases: ``noul``, ``boolean``, ``bool``, ``yes_no``):
  returns a calibrated probability in ``[0.0, 1.0]`` and a boolean ``value``
  (``probability >= 0.5``). Read with ``result.probability("name")``.
- ``choice``: selects one option from ``choices`` (list of strings, list of
  ``{"value", "description"}`` dicts, or ``{value: description}`` mapping;
  minimum 2 options) and returns per-choice probabilities. Read with
  ``result.choice("name")`` and ``result["name"].probabilities``.
- ``score``: scores the evidence against an ordered rubric ``levels`` (at least
  2 ordered levels from lowest to highest, e.g. ``["weak", "moderate", "strong"]``
  or ``[{"label": "weak", "description": "Weak alignment"}, ...]``) and returns
  a numeric ``score`` plus level probabilities. LumiBot translates ``levels`` to
  OpenAI ``levels`` and Gemini ``criteria`` automatically. Read with
  ``result.score("name")``.

Each question spec requires ``type`` and ``instructions`` (or its alias
``prompt``).

Typed Return Objects and Common Pitfalls
----------------------------------------

``self.agents.decide(...)`` returns a ``DecisionResult`` dataclass mapping
``name -> DecisionAnswer`` (both exported from ``lumibot.components.agents``):

- ``DecisionResult`` attributes: ``model``, ``provider``, ``answers``,
  ``has_refusal``, ``usage``, ``cache_hit``, ``cache_key``, ``latency_ms``, ``raw``.
- ``DecisionResult`` helpers: ``result.choice("name", default=...)``,
  ``result.probability("name", default=...)``, ``result.score("name", default=...)``,
  ``result.get("name", default)``, ``result["name"]``, ``result.to_dict()``,
  ``DecisionResult.from_dict(...)``.
- ``DecisionAnswer`` attributes: ``name``, ``type`` (``"predicate"``,
  ``"choice"``, ``"score"``, or ``"refusal"``), ``value``, ``probability``,
  ``choice``, ``score``, ``probabilities``, ``confidence``, ``refused``,
  ``refusal_reason``, ``raw``.

.. warning:: Common Pitfalls to Avoid

   * **Never treat ``decision`` as a Python ``dict``:** ``isinstance(decision, dict)``
     is ``False``. Do not write ``decision.get("action")`` expecting a string;
     ``decision.get("action")`` returns a ``DecisionAnswer`` object (or ``None``).
   * **Never read question names as attributes:** ``decision.action`` and
     ``decision.conviction`` raise ``AttributeError``. Always use the typed
     accessors: ``decision.choice("action")``,
     ``decision.probability("setup_valid")``, ``decision.score("conviction")``,
     or ``decision["action"].confidence``.
   * **Always supply ``levels`` on ``score`` questions:** passing ``type="score"``
     without at least two ordered ``levels`` raises ``ValueError``.
   * **Guard against partial question refusals:** OpenAI's ``/v1/decisions`` can
     occasionally return ``type="refusal"`` (``ans.refused=True``) on one question
     inside a multi-question call. Calling ``decision.probability("name")``,
     ``decision.choice("name")``, or ``decision.score("name")`` without a default
     raises ``ValueError`` on a refusal answer. Check ``if decision.has_refusal: return``
     or pass an explicit ``default=`` (for example,
     ``decision.choice("action", default="HOLD")``,
     ``decision.probability("setup_valid", default=0.0)``,
     ``decision.score("conviction", default=0.0)``).
   * **``replay_scope`` differs between ``decide()`` and ``create()``:**
     ``self.agents.decide(..., replay_scope="my_gate_v1")`` accepts any cache
     namespace string, whereas ``self.agents.create(..., replay_scope=...)``
     only accepts ``"full"`` or ``"research"``.

Making Decision AI Backtests Fast (Best Practices)
--------------------------------------------------

Calling an AI model on every single 1-minute or 5-minute bar in a multi-week
backtest (288 calls per day on 5-minute 24/7 data!) burns wall-clock time on
flat, quiet bars where no strategy should trade anyway. Three practices make
Fast Decision backtests **10x to 50x faster**:

1. **Use Python setup pre-filters and bar cooldowns first.**
   Compute fast deterministic indicators (EMA alignment, RSI band, 20-bar range
   position, fresh unseen headlines, or hard stop-loss/take-profit checks) in
   microseconds of Python. Invoke ``self.agents.decide()`` ONLY when a real
   candidate entry setup or exit trigger fires, and apply a short bar cooldown
   (e.g. ``cooldown_bars=2`` or ``3``). In practice this eliminates 80% to 95%
   of redundant model calls.
2. **Rely on ``AgentReplayCache`` for instant warm reruns.**
   During backtests, ``cache=None`` (the default) caches every
   ``self.agents.decide()`` call keyed by provider, model, normalized evidence,
   normalized questions, and optional ``replay_scope`` (disable only with
   ``LUMIBOT_AGENT_REPLAY_CACHE=0``). Rerunning a backtest with tweaked order
   sizing, fees, or risk thresholds replays every cached decision in **<1 ms**
   (``cache_hit=True``, ``latency_ms=0``) at **$0.00**. In live trading,
   ``cache=None`` disables caching so every live bar calls the provider fresh.
3. **Develop locally at $0.00, deploy on sub-second production endpoints.**
   Set ``decision_model="chatgpt/gpt-6-luna"`` during local backtest iteration
   (zero API spend via your ChatGPT subscription), then swap one parameter line
   to ``"google/gemini-decision-1"`` (~465 ms, ~$0.10/1M input tokens, $0.00
   output tokens) or ``"openai/gpt-6-luna"`` for production speed.

Walkthrough 1: Fast Stock Momentum with Python Pre-Filter
---------------------------------------------------------

This runnable strategy filters quiet bars in Python using EMA 9/21 and a
breakout check, calls ``self.agents.decide()`` only on candidate setups, scales
position size by the rubric ``score``, and runs directly on Yahoo daily data:

.. code-block:: python

   from datetime import datetime
   from lumibot.backtesting import YahooDataBacktesting
   from lumibot.entities import Asset
   from lumibot.strategies import Strategy


   class FastDecisionMomentumStrategy(Strategy):
       parameters = {
           "symbol": "SPY",
           "decision_model": "openai/gpt-6-luna",  # or "google/gemini-decision-1" or "chatgpt/gpt-6-luna"
           "min_bull_prob": 0.65,
           "min_score": 1.0,
       }

       def initialize(self):
           self.sleeptime = "1D"

       def on_trading_iteration(self):
           symbol = self.parameters["symbol"]
           asset = Asset(symbol, Asset.AssetType.STOCK)
           bars = self.get_historical_prices(asset, 30, "day")
           if bars is None or len(bars.df) < 21:
               return

           close = bars.df["close"]
           last = float(close.iloc[-1])
           ema9 = float(close.ewm(span=9, adjust=False).mean().iloc[-1])
           ema21 = float(close.ewm(span=21, adjust=False).mean().iloc[-1])
           pos = self.get_position(asset)

           # Python pre-filter: wake decide() only when trend aligns or an open trade weakens.
           if pos is None and ema9 <= ema21:
               return
           if pos is not None and last >= ema9:
               return

           decision = self.agents.decide(
               model=self.parameters["decision_model"],
               evidence={
                   "as_of": self.get_datetime().isoformat(),
                   "symbol": symbol,
                   "last_close": round(last, 2),
                   "ema9": round(ema9, 2),
                   "ema21": round(ema21, 2),
                   "return_5d_pct": round((last / float(close.iloc[-6]) - 1.0) * 100, 2),
                   "position_open": pos is not None,
               },
               questions={
                   "trend_bullish": {
                       "type": "predicate",
                       "instructions": "Is the trend constructive for holding long exposure?",
                   },
                   "action": {
                       "type": "choice",
                       "instructions": "Select the best portfolio action given this snapshot.",
                       "choices": ["enter_long", "hold_flat"],
                   },
                   "conviction": {
                       "type": "score",
                       "instructions": "Rate setup conviction from weak to strong.",
                       "levels": ["weak", "moderate", "strong"],
                   },
               },
           )

           bull_prob = decision.probability("trend_bullish")
           action = decision.choice("action")
           conviction = decision.score("conviction")

           if (
               action == "enter_long"
               and bull_prob >= self.parameters["min_bull_prob"]
               and conviction >= self.parameters["min_score"]
               and pos is None
           ):
               qty = int((self.cash * 0.90) // last)
               if qty > 0:
                   self.submit_order(self.create_order(asset, qty, "buy"))
           elif action == "hold_flat" and pos is not None:
               self.close_position(asset)


   if __name__ == "__main__":
       FastDecisionMomentumStrategy.backtest(
           YahooDataBacktesting,
           datetime(2026, 1, 2),
           datetime(2026, 3, 31),
       )

Walkthrough 2: Google Gemini Multimodal Chart Image + Telemetry
---------------------------------------------------------------

Pass a chart image alongside structured JSON indicators to Google Gemini's
``/v1beta/decisions`` endpoint. LumiBot automatically sends typed content blocks
(``{"type": "text", ...}`` and ``{"type": "image", "data": ..., "mime_type": ...}``
or ``{"type": "image", "uri": ...}``) and translates ``score`` ``levels`` into
Gemini's ordered ``criteria`` list:

.. code-block:: python

   from pathlib import Path
   from lumibot.strategies import Strategy


   class ChartDecisionStrategy(Strategy):
       def initialize(self):
           self.sleeptime = "1D"

       def on_trading_iteration(self):
           chart_path = Path("latest_chart.png")  # Path, raw bytes, data URI, or HTTPS URL
           result = self.agents.decide(
               model="google/gemini-decision-1",
               evidence={
                   "text": f"Daily review for BTC/USD at {self.get_datetime().isoformat()}",
                   "json": {
                       "rsi_14": self.indicators.rsi("BTC", length=14),
                       "position_open": self.get_position("BTC") is not None,
                   },
                   "image": chart_path,
               },
               questions=[
                   {
                       "name": "breakout_confirmed",
                       "type": "predicate",
                       "instructions": "Does the chart show a clean breakout above resistance with rising momentum?",
                   },
                   {
                       "name": "regime",
                       "type": "choice",
                       "instructions": "Classify the current market regime.",
                       "choices": {
                           "trending_up": "Higher highs and higher lows",
                           "range_bound": "Sideways consolidation",
                           "trending_down": "Lower highs and lower lows",
                       },
                   },
                   {
                       "name": "setup_quality",
                       "type": "score",
                       "instructions": "Score the visual breakout clarity.",
                       "levels": ["weak", "moderate", "strong"],
                   },
               ],
           )
           self.log_message(
               f"breakout_prob={result.probability('breakout_confirmed'):.2f}, "
               f"regime={result.choice('regime')}, score={result.score('setup_quality'):.2f}, "
               f"cache_hit={result.cache_hit}"
           )

Walkthrough 3: Hybrid Fast Decision Gate -> Full Agent Team
-----------------------------------------------------------

Combine sub-second screening with deep multi-turn reasoning: use
``self.agents.decide()`` on candidate bars and wake your full research and
trading agents only when conviction crosses your threshold:

.. code-block:: python

   gate = self.agents.decide(
       model="google/gemini-decision-1",
       evidence={"symbol": "SPY", "ret_5d_pct": ret5, "ema_cross": ema_cross},
       questions=[
           {
               "name": "route",
               "type": "choice",
               "instructions": "Escalate to the full AI team or stay quiet?",
               "choices": ["ESCALATE_LONG", "ESCALATE_DEFENSIVE", "STAY_QUIET"],
           },
           {
               "name": "regime_shift",
               "type": "predicate",
               "instructions": "Has a meaningful trend or volatility shift occurred?",
           },
           {
               "name": "urgency",
               "type": "score",
               "instructions": "Rate escalation urgency.",
               "levels": ["low", "elevated", "high"],
           },
       ],
   )
   if gate.choice("route") != "STAY_QUIET" and gate.probability("regime_shift") >= 0.68 and gate.score("urgency") >= 1.1:
       research = self.agents["analyst"].run(
           task_prompt="Investigate the flagged regime shift.",
           context={"decision_gate": gate.to_dict()},
       )
       self.agents["trader"].run(
           task_prompt="Review the gate verdict and analyst brief, then trade or hold.",
           context={"decision_gate": gate.to_dict(), "analyst_brief": research.summary},
       )

Complete Fast Decision AI Example Bots
--------------------------------------

Explore all seven runnable Fast Decision AI strategies in LumiBot:

* :doc:`agents_example_fast_decision_stock_momentum_bot` (SPY/QQQ momentum with EMA/RSI pre-filter, score-based sizing, and stops)
* :doc:`agents_example_fast_decision_options_credit_spread_bot` (SPY delta-targeted put credit spread gate using ``OptionsHelper``)
* :doc:`agents_example_fast_decision_news_catalyst_bot` (point-in-time Alpaca/Benzinga headline catalyst classifier with zero look-ahead)
* :doc:`agents_example_fast_decision_hybrid_agent_gate_bot` (two-tier hybrid: fast ``decide()`` screener waking full ``analyst`` + ``trader`` agents)
* :doc:`agents_example_fast_decision_kalshi_prediction_market_bot` (24/7 Kalshi event-contract edge & resolution-clarity evaluator with odds-move cooldown and probability plots)
* :doc:`agents_example_fast_decision_crypto_futures_bot` (24/7 Alpaca BTC/USD crypto and TopstepX MNQ futures with pre-filter + cooldown)
* :doc:`agents_example_fast_decision_topstepx_futures_bot` (TopstepX regular CME E-mini ES/NQ futures with single-contract risk caps)

Frequently asked questions
--------------------------

When should I use ``self.agents.decide()`` instead of a full agent?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use ``self.agents.decide()`` whenever your Python code already has the evidence
(bars, indicators, headlines, option spread telemetry, or a chart image) and
only needs fast probabilities, categorical choices, or rubric scores. Use
``self.agents["name"].run()`` when the model needs to search, call tools, read
documents, or execute orders on its own.

Does ``self.agents.decide()`` place broker orders?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

No. Decision models are strictly read-only single-pass evaluators. Your Python
code inspects the typed ``DecisionResult`` and decides whether to submit orders
through ``self.submit_order(...)`` or wake a trading agent.

How does caching work in backtests vs. live trading?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

In backtests, ``self.agents.decide()`` caches results automatically in
``AgentReplayCache`` so repeated runs with identical evidence replay in under a
millisecond with zero API cost. In live trading, caching is off by default so
every bar gets a fresh model decision.

Can I pass images or JSON dicts as evidence?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. Pass ``evidence={"text": ..., "json": ..., "image": Path("chart.png")}``
(or ``"images": [...]`` with ``Path``, raw ``bytes``, data URIs, or URLs).
LumiBot normalizes the payload for OpenAI ``/v1/decisions``, Google Gemini
``/v1beta/decisions``, and ``chatgpt/gpt-6-luna``.
