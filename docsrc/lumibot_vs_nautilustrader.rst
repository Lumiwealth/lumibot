LumiBot vs NautilusTrader
=========================

.. meta::
   :seo_title: LumiBot vs NautilusTrader: Python Strategy & AI Agents vs Rust/Cython Engine
   :description: Compare LumiBot and NautilusTrader for Python algorithmic trading: Rust/Cython low-latency microstructure vs rapid Python strategies, options, AI agents, brokers, and licenses.

NautilusTrader is a high-performance algorithmic trading platform with a Rust
core and Python bindings designed for tick-level order-book simulation and
low-latency execution. LumiBot is a pure-Python algorithmic trading and
backtesting framework designed for rapid strategy iteration, broad US retail
and multi-asset broker support, and built-in AI trading agents.

At a glance
***********

.. list-table::
   :header-rows: 1
   :widths: 22 39 39

   * -
     - NautilusTrader
     - LumiBot
   * - Core engine
     - Rust core with Python/Cython bindings built for nanosecond event timestamps and order-book microstructure
     - Pure Python strategy lifecycle built for fast iteration, readability, and AI-assisted development
   * - License
     - LGPL-3.0
     - GPL-3.0
   * - Primary sweet spot
     - High-frequency, order-book, and low-latency institutional or quant-engineering workloads
     - Stocks, options, futures, crypto, prediction markets, and LLM-powered AI trading agents
   * - Broker ecosystem
     - Interactive Brokers, Binance, Bybit, OKX, Coinbase International, Databento, Betfair, and additional venue adapters
     - Alpaca, Interactive Brokers, Tradier, Charles Schwab, Tradovate, ProjectX/TopstepX, Bitunix, Kalshi, Polymarket, and CCXT crypto exchanges
   * - Options & retail US brokers
     - Supported through specific adapters (such as Interactive Brokers) with lower-level instrument definitions
     - Native US options helpers (``OptionsHelper``, ``SMART_LIMIT``) plus Alpaca, Tradier, and Charles Schwab integrations
   * - AI trading agents
     - External integration required
     - Built-in LLM agents inside the backtest and live loop with DuckDB tools and replay caching. See :doc:`agents`.
   * - Hosted option
     - Self-hosted infrastructure
     - Self-hosted Python, or BotSpot for hosted backtests, deployment, and remote MCP

When to choose NautilusTrader
*****************************

Choose NautilusTrader when your strategy depends on nanosecond tick replay,
L2/L3 order-book simulation, ultra-low-latency execution, or a Rust-backed
systems architecture managed by quantitative engineers.

When to choose LumiBot
**********************

Choose LumiBot when you want pure-Python simplicity, fast onboarding across
Alpaca, Charles Schwab, Tradier, Tradovate, TopstepX, Interactive Brokers,
Kalshi, Polymarket, and CCXT, built-in options helpers, or native AI trading
agents that can be backtested and deployed with optional managed hosting on
BotSpot.

Frequently asked questions
**************************

Is NautilusTrader faster than LumiBot for tick-level backtesting?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. NautilusTrader compiles its core execution and matching engine in Rust for
nanosecond-resolution order-book and tick replay. LumiBot optimizes for
pure-Python developer velocity, multi-broker retail and derivatives support,
and AI agent workflows.

Which framework is easier for US stocks, options, and prop-firm futures?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

LumiBot provides direct setup guides and integrations for Alpaca, Charles
Schwab, Tradier, Tradovate, and TopstepX (ProjectX) along with built-in options
contract helpers and pure-Python strategies.

Does LumiBot support AI coding assistants and MCP?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. LumiBot ships official trading skills for Claude Code, Codex, and Cursor
and integrates with BotSpot MCP so AI assistants can draft, backtest, and
prepare trades with explicit user approval.

Try LumiBot with your AI assistant
**********************************

The fastest way to try LumiBot is to let your AI coding assistant do the setup.
Install the free
`LumiBot trading skills <https://github.com/Lumiwealth/lumibot-trading-skills>`_
in Claude Code, Codex or Cursor with one command, then connect the free BotSpot
MCP so your assistant can run backtests in the cloud. See
:doc:`claude_code_codex_cursor` for the exact commands.

.. include:: _snippets/botspot_mcp_callout.rst

Sources
*******

Facts on this page were checked on December 3, 2026, against each project's own
repository and documentation. Backtests are simulations and do not promise
future returns.

- `NautilusTrader source repository <https://github.com/nautechsystems/nautilus_trader>`_
- `NautilusTrader documentation <https://nautilustrader.io/docs/latest/>`_
- `LumiBot source repository <https://github.com/Lumiwealth/lumibot>`_
