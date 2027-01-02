Give your LumiBot agents superpowers
====================================

.. meta::
   :description: Connect BotSpot MCP for free: give your LumiBot AI agents research data, SEC documents, Marketplace strategies and Community knowledge.

Your trading agent can do more than reason about prices. **Connect BotSpot MCP
for free** and give it research data, source documents and a community of
strategy builders, all through one connection.

.. include:: _snippets/botspot_mcp_callout.rst

.. _why-botspot-mcp:

More evidence. Better-equipped agents.
--------------------------------------

* **Research without a pile of integrations.** Discover economic data, news
  headlines and SEC filings; query datasets and read the underlying documents.
* **Learn from the Marketplace.** Explore published strategies and inspect the
  code and account information their owners share.
* **Tap into the Community.** Read other builders' discussions and share
  questions and findings when you ask your agent to do so.

LumiBot makes those tools available to agents inside your strategy. BotSpot
handles the data connections; your agents decide how to use the evidence.

.. _lumibot-strategy-agents:

Ask your assistant to connect it
--------------------------------

Already connected BotSpot MCP to Claude, Claude Code, Codex, Antigravity, Cursor, or another coding
assistant? Tell it:

.. code-block:: text

   Connect this LumiBot project to BotSpot MCP. Create a LumiBot agent API key,
   save the connection in this project's environment, and verify a research request.

The assistant can create the key with BotSpot's ``api_keys`` tool. The default
**LumiBot agent** preset includes research, Marketplace and Community access;
you do not need to choose individual permissions. It saves the connection
locally so LumiBot can attach it when your strategy creates an agent.

**Not connected yet?** `Connect your assistant free at botspot.trade/agents
<https://botspot.trade/agents>`_, then use the prompt above. Key creation uses
your signed-in BotSpot session. A connection authenticated only with an API key
must sign in as the account owner to create another key.

Prefer manual setup?
---------------------

Create an API key in BotSpot Account Settings using the **LumiBot agent**
preset. Save these values in your project's ``.env`` file and keep it out of Git:

.. code-block:: text

   BOTSPOT_RESEARCH_MCP_URL=https://api.botspot.trade/research-mcp
   BOTSPOT_RESEARCH_MCP_TOKEN=your-api-key

The optional ``lumibot connect botspot`` command can also set up the connection.
See :doc:`cli` for its options. On BotSpot-hosted strategies, the runtime
supplies the connection automatically.

Connect your assistant to your broker
-------------------------------------

Use the `BotSpot setup guide <https://botspot.trade/agents#agents-setup>`_
to connect Claude, Claude Code, Codex, Grok, Antigravity, Cursor, VS Code, or ChatGPT.
Choose BotSpot sign-in or the API-key method supported by your client.

After setup, ask your assistant to help connect a broker, show the linked
accounts, then review positions. An account with no holdings may return an
empty list. Review any requested trade in BotSpot before approving submission.
See `supported brokers and account modes <https://botspot.trade/brokers>`_.
This is the coding assistant's connection; a LumiBot strategy's research
connection described above uses its own key.

Your coding assistant gets superpowers too
------------------------------------------

The same BotSpot MCP connection gives your coding assistant free LumiBot
strategy-building skills, a 10-second isolated Python quant and holdout sandbox
(``run_data_analysis``), hosted backtests with charts and logs, and deployment
tools. Ask it to test an idea across multiple intervals, backtest the winner,
and explain the results.

Run 10-second quant & holdout studies before backtesting
--------------------------------------------------------

External AI assistants connected to ``https://mcp.botspot.trade/mcp`` can run
network-isolated Python 3.13 statistical studies (``pandas``, ``NumPy``,
``SciPy``, ``statsmodels``, ``scikit-learn``, ``polars``, ``pyarrow``, and
``DuckDB``) directly over verified BotSpot broker bars, the 21-dataset research
catalog, and saved backtest Parquet artifacts via ``run_data_analysis``:

* **Chronological train vs. holdout comparisons:** Compare multiple bar
  intervals (such as ``"30 minutes"``, ``"hour"``, and ``"day"``) or parameter
  variants in one ~10-second call with next-bar execution and out-of-sample
  holdout metrics before running a full cloud backtest.
* **Zero-sign-in discovery guide and prompt:** Read the MCP resource
  ``botspot://guides/quant-holdout-analysis`` for the exact
  ``botspot_analysis`` SDK reference and holdout template, or invoke the
  ``run_quant_holdout_study`` MCP prompt directly.
* **Fail-closed preflight and isolation:** Server-side static preflight checks
  every program before compute starts (or pass ``validateOnly=true`` for a
  zero-compute dry-run). Code runs without direct internet access or raw broker
  credentials. Free accounts include bounded monthly previews; paid plans
  unlock up to 20 daily runs.

The connection also exposes the ``skills`` tool. Your assistant lists the guides
with ``action="list"``, loads the relevant guide with ``action="get"`` and its
name, then loads only the references it needs. Public guides use the same
canonical source text as BotSpot's internal guides; private guides are not
published. Improving that source updates its public distribution through the
normal publication process.

Connecting makes these guides discoverable; it does not automatically load
every guide into a conversation or install native skill files in Codex or
Claude Code. The assistant must retrieve and follow the relevant guide.
Loading skills needs no sign-in and grants no account or trading permission.

**Connecting is free.** Hosted compute and heavier usage depend on your plan.
Data availability depends on the source, and private Marketplace information
requires its owner's permission. In backtests, agents use simulated time and
explain historical-data gaps or approximations. Backtests do not guarantee
future returns.

LumiBot also works on its own. To disconnect, remove the project connection
settings and revoke its API key in BotSpot Account Settings.
