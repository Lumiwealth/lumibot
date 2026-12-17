AI Trading Project Comparison
=============================

.. meta::
   :description: AI trading projects have proved that people want agentic trading workflows. Lumibot's edge is that those workflows run inside a real Python trading framework.

AI trading projects have proved that people want agentic trading workflows.
Lumibot's edge is that those workflows run inside a real Python trading
framework. You can backtest the agent decisions, inspect artifacts, add
normal Python guardrails, paper trade, and connect to brokers without
rewriting the strategy.

This is the practical difference: a research agent that sounds smart is still
not a trading system. Lumibot lets you test the same agent flow against
historical data, inspect what it would have done, tighten the rules around
cash, positions, risk, and order submission, then move the same strategy toward
paper or live trading when it is ready.

.. include:: _snippets/botspot_competition_callout.rst

Quick Comparison
****************

.. list-table::
   :class: wide-comparison-table
   :header-rows: 1
   :widths: 18 20 12 14 14 14 16

   * - Project
     - Main angle
     - AI agents / teams
     - Backtest agent decisions
     - Paper/live broker path
     - Deterministic Python strategies
     - Hosted data/deploy/monitoring
   * - Lumibot + BotSpot
     - Python strategies, flexible AI trading teams, hybrid guardrails, backtests, brokers, hosted deployment
     - Yes: single agents, teams, debates, specialist desks, deterministic gates
     - Yes: replayable decisions, orders, traces, artifacts, charts, logs
     - Yes: Alpaca, IBKR, Tradier, Schwab, Tradovate, ProjectX, Bitunix, selected CCXT
     - Yes
     - Yes: hosted data, parallel backtests, deployment, monitoring, MCP tools, alerts, kill switches
   * - TradingAgents
     - Multi-agent LLM trading research framework
     - Yes, with a specific research/debate structure
     - Ticker/date analysis; inspect the research setup
     - Not the main focus
     - Limited
     - No
   * - ai-hedge-fund
     - Investor-style agents and saved fund mandates
     - Yes, with investor-style personas
     - Saved-fund backtest command documented
     - Roadmap; README says no actual trades
     - Limited
     - No
   * - OpenAlice
     - One-person Wall Street agent concept
     - Yes, with an end-to-end agent-product concept
     - Emerging/experimental
     - Local/self-run focus
     - Limited
     - No
   * - QuantDinger
     - Self-hosted AI quant operating system
     - Yes
     - Yes
     - Crypto, IBKR, MT5, Alpaca
     - Yes
     - Self-hosted
   * - Vibe-Trading
     - Personal trading agent
     - Yes
     - Backtest tools and evidence tracking documented
     - Broker connectors; support varies by connector
     - Strategy artifacts documented
     - Platform-specific
   * - AI-Trader
     - Agent-native trading platform
     - Yes
     - Inspect platform experiment/simulation workflow
     - Broker-sync and simulated-trading workflows documented
     - Limited
     - Platform-specific
   * - OpenBB
     - Financial data platform for analysts, quants, and AI agents
     - Tooling for agents
     - Not a strategy backtester
     - No broker execution framework
     - No
     - OpenBB workspace/platform
   * - Qlib
     - AI-oriented quant research platform
     - Research/ML agents
     - Quant research backtests
     - Limited live focus
     - Research pipelines
     - No

Detailed Comparisons
********************

.. toctree::
   :maxdepth: 1

   lumibot_vs_tradingagents
   lumibot_vs_ai_hedge_fund
   lumibot_vs_openalice
   lumibot_vs_quantdinger
   lumibot_vs_lean
   lumibot_vs_freqtrade
   lumibot_vs_backtrader
   lumibot_vs_vectorbt
   lumibot_vs_nautilustrader

Why Lumibot Is Different
************************

Projects overlap, and several offer backtesting and execution-related workflows.
Choose by the interface, market-data contract, supported broker operations, and
evidence you need. LumiBot is built around the Strategy lifecycle:

- **Design the agent flow you want:** single agent, research-to-trade,
  bull/bear/neutral team, specialist desk, model debate, or a hybrid flow.
- **Keep Python in control:** use deterministic strategy code for hard gates,
  cash checks, position limits, symbol filters, order sizing, and risk rules.
- **Backtest the actual decisions:** run the agents inside the backtest loop,
  then inspect orders, traces, replay cache, charts, logs, and tearsheets.
- **Move from test to operation:** paper trade or run live with supported
  brokers using the same strategy lifecycle.
- **Use BotSpot when you want the managed layer:** hosted data, parallel
  backtests, broker connections, deployment, monitoring, alerts, audit history,
  MCP tools, and kill switches.

That combination matters because the hard part is not only getting an AI model
to say what it would buy. The hard part is turning the idea into a strategy
that can be replayed, inspected, connected to broker state, and operated over
time.

Backtesting does not prove that a strategy will make money in the future. It
does something more practical: it forces the agent, tools, prompts, Python
guardrails, and broker-facing order logic to run through a repeatable trading
lifecycle before you trust it with real execution.

.. include:: _snippets/botspot_mcp_callout.rst

Frequently asked questions
**************************

Which AI agent backtesting platform should I use?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Pick by what you need: the interface, the market data, the broker actions you
need and the evidence you want to inspect. If you want AI agents inside a Python
strategy that you can backtest and later connect to a broker, start with the
:doc:`LumiBot AI agent quick start <agents_quickstart>`.

Can I backtest AI agent decisions with LumiBot?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. LumiBot runs the agents inside the backtest loop. Afterward you can inspect
the orders, traces, replay cache, charts, logs and tear sheets for each
decision. See :doc:`agents`.

Which brokers does LumiBot support?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The table above lists Alpaca, Interactive Brokers, Tradier, Schwab, Tradovate,
ProjectX, Bitunix and selected CCXT crypto exchanges. See :doc:`brokers` for
setup guides.

How is LumiBot different from TradingAgents?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

TradingAgents is a multi-agent LLM trading research framework with its own
research and debate structure. Paper and live broker trading is not its main
focus. LumiBot adds backtests of the agent decisions and a path to supported
brokers. See :doc:`lumibot_vs_tradingagents`.

How is LumiBot different from ai-hedge-fund?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

ai-hedge-fund uses investor-style agent personas and documents a saved-fund
backtest command. Its README says it does not place actual trades. LumiBot
supports paper and live trading with supported brokers. See
:doc:`lumibot_vs_ai_hedge_fund`.

How is LumiBot different from OpenAlice?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

OpenAlice is built around an end-to-end AI agent product. LumiBot is a Python
trading framework where you control the strategy code, backtests and broker
path. See :doc:`lumibot_vs_openalice`.

Is OpenBB a trading backtester?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

No. OpenBB is a financial data platform for analysts, quants and AI agents. It
is not a strategy backtester and does not include a broker execution framework.

Does a good backtest mean an AI strategy will make money?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

No. A backtest does not prove future results. It makes the agent, tools,
prompts, Python guardrails and order logic run through a repeatable trading
process before you trust them with real orders.

When was this comparison last checked?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The TradingAgents, ai-hedge-fund, Vibe-Trading and AI-Trader rows were checked
against their main repository READMEs on September 12, 2026. The other rows come
from a July 28, 2026 review. Projects change, so check the linked sources below.

Source And Verification Method
******************************

This page compares product roles and documented capabilities, not investment
returns. The TradingAgents, ai-hedge-fund, Vibe-Trading and AI-Trader rows were refreshed
from their primary repository READMEs on September 12, 2026. These are documented
capabilities, not integrations independently executed for this comparison.
Other rows retain the July 28, 2026 review. Capabilities can change; check the
linked source and the exact revision before making a technical decision.

- `Lumibot documentation <https://lumibot.lumiwealth.com/>`_
- `TradingAgents source repository <https://github.com/TauricResearch/TradingAgents>`_
- `ai-hedge-fund source repository <https://github.com/virattt/ai-hedge-fund>`_
- `OpenAlice documentation <https://www.openalice.ai/docs/getting-started/what-is-openalice>`_
- `QuantDinger source repository <https://github.com/brokermr810/QuantDinger>`_
- `Vibe-Trading source repository <https://github.com/HKUDS/Vibe-Trading>`_
- `AI-Trader source repository <https://github.com/HKUDS/AI-Trader>`_
- `OpenBB source repository <https://github.com/OpenBB-finance/OpenBB>`_
- `Qlib source repository <https://github.com/microsoft/qlib>`_
- `QuantConnect LEAN documentation <https://www.quantconnect.com/docs/v2/lean-engine>`_
