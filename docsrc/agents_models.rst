Choosing an AI model: aliases and retired models
================================================

.. meta::
   :description: Pick an AI model for LumiBot agents with family aliases like gemini-pro, claude-opus or gpt so your trading bot keeps working when a provider retires a model.

AI providers retire model names every few months. A strategy that names a
dated model id, such as ``"gemini-3-pro-preview"`` or
``"anthropic/claude-opus-4-6"``, stops working the day the provider removes
that model. LumiBot gives you two ways to avoid that: family aliases, and a
clear error that names the fix when a provider rejects a retired name.

Use a family alias
------------------

Instead of a dated id, pass a family alias as ``default_model``. LumiBot
resolves it to that family's current model every time the bot starts.

.. code-block:: python

    from lumibot.strategies import Strategy

    class MyAIStrategy(Strategy):
        def initialize(self):
            self.researcher = self.agents.create(
                name="researcher",
                default_model="gemini-pro",   # always the current Gemini Pro model
                system_prompt="Summarize today's market news for SPY.",
            )
            self.trader = self.agents.create(
                name="trader",
                default_model="claude-opus",  # always the current Claude Opus model
                system_prompt="Decide whether to buy, sell or hold SPY.",
            )

Built-in aliases (the provider prefix is optional, so ``"gemini-pro"`` and
``"google/gemini-pro"`` mean the same thing):

.. list-table::
   :header-rows: 1

   * - Alias
     - Resolves to (your own provider key)
   * - ``gemini``, ``gemini-pro``
     - ``gemini-4-argon``
   * - ``gemini-neon``, ``gemini-hydrogen``, ``gemini-carbon``
     - ``gemini-4-neon``, ``gemini-4-hydrogen``, ``gemini-4-carbon``
   * - ``gemini-flash``, ``gemini-flash-lite``
     - ``gemini-3.8-flash``, ``gemini-3.5-flash-lite``
   * - ``claude``, ``claude-sonnet``, ``sonnet``
     - ``anthropic/claude-sonnet-5-5``
   * - ``claude-opus``, ``opus``
     - ``anthropic/claude-opus-5-5``
   * - ``claude-haiku``, ``haiku``
     - ``anthropic/claude-haiku-5-5``
   * - ``claude-fable``, ``fable``
     - ``anthropic/claude-fable-5-1``
   * - ``gpt``, ``luna``
     - ``openai/gpt-6-luna``
   * - ``terra``, ``sol``, ``astra``
     - ``openai/gpt-6.1-terra``, ``openai/gpt-6.2-sol``, ``openai/gpt-6.2-astra``
   * - ``grok``
     - ``xai/grok-4.7``

An exact model id (anything that is not in this table) is always sent
unchanged, so you can still pin a specific model when you need one.

The table lives in ``lumibot/components/agents/model_aliases.py`` and is
updated in LumiBot releases when providers ship a newer model in a family.

Override or add aliases
-----------------------

Point an alias at a different model, or add your own names, without waiting
for a LumiBot release. Use the ``LUMIBOT_MODEL_ALIASES`` environment variable
(a JSON object):

.. code-block:: bash

    LUMIBOT_MODEL_ALIASES='{"claude-opus": "anthropic/claude-opus-6-0", "fast": "gemini-3.8-flash"}'

or set them in code before creating agents:

.. code-block:: python

    from lumibot.components.agents.model_aliases import set_model_aliases

    set_model_aliases({"gemini-pro": "gemini-5-argon"})

Overrides win over the built-in table. A malformed ``LUMIBOT_MODEL_ALIASES``
value raises an error instead of being ignored.

Your own key vs managed AI
--------------------------

* **Your own provider key** (``GEMINI_API_KEY``, ``OPENAI_API_KEY``,
  ``ANTHROPIC_API_KEY``, ``XAI_API_KEY``): LumiBot resolves the alias from the
  table above and sends the exact id to the provider.
* **Managed AI** (for example on `BotSpot <https://botspot.trade>`_, where you
  can run AI strategies without managing provider keys): the alias is sent
  provider-qualified (``"gpt"`` becomes ``"openai/gpt"``) and the gateway
  picks the family's current model. If a strategy still names a retired exact
  id, the gateway serves the family's current model instead and LumiBot logs
  one warning naming both models, so the bot keeps running.

What happens when a provider retires a model
--------------------------------------------

With your own key, the provider rejects the retired name. LumiBot raises
``AgentModelUnavailableError`` instead of the raw "not found" error. The
message names the model and the fix, for example:

.. code-block:: text

    The AI provider no longer serves the model "gemini-3-pro-preview" (it may
    have been retired). Use the family alias "gemini-pro" so the strategy
    always gets the current model, or pick a current model id from the provider.

This error is not retried, because retrying a retired model cannot succeed.
Change ``default_model`` to the suggested alias (or a current id) and restart
the bot.

See also :doc:`agents` (supported providers and keys) and
:doc:`environment_variables` (``LUMIBOT_MODEL_ALIASES``).
