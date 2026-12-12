Choosing an AI model: model families
====================================

.. meta::
   :description: Name an AI model family like openai/astra, anthropic/fable or gemini-neon in a LumiBot trading bot and it always runs the newest model of that family.

AI providers ship a new model id for every version (``gpt-6.2-astra``, then
``gpt-6.3-astra``) and retire old ones. None of them offers a name that moves to
new versions on its own. LumiBot does it for you: name a **model family** and
your bot always runs the newest model of that family.

Name a family
-------------

.. code-block:: python

    from lumibot.strategies import Strategy

    class MyAIStrategy(Strategy):
        def initialize(self):
            self.researcher = self.agents.create(
                name="researcher",
                default_model="gemini-neon",     # newest Gemini Neon
                system_prompt="Summarize today's market news for SPY.",
            )
            self.trader = self.agents.create(
                name="trader",
                default_model="anthropic/fable",  # newest Claude Fable
                system_prompt="Decide whether to buy, sell or hold SPY.",
            )

What happens:

* **You name a family** (``openai/astra``, ``anthropic/fable``,
  ``anthropic/opus``, ``gemini-neon``, ``gemini-flash``, ``grok``). The bot runs
  the newest model of that family.
* **You name a version** (``openai/gpt-6.2-astra``). Same thing: when 6.3 Astra
  exists, the bot runs 6.3 Astra. A version number never pins you.
* **A provider renames a family.** One small rename table keeps old names
  working. Today it has one entry: Google's Gemini 4 Argon routes to Carbon.
* **The name is wrong.** The bot stops with
  ``Model X does not exist. Change the model name.`` LumiBot never guesses
  another family or another provider.

How LumiBot reads a family from a name: it drops the version numbers and the
vendor word (``gemini``, ``gpt``, ``claude``). ``gpt-6.2-astra`` is ``astra``,
``claude-fable-5-1`` is ``fable``, ``gemini-4-neon`` is ``neon``. Versions are
compared as numbers, so 6.10 is newer than 6.9.

Give the provider when the family name does not show it: write
``openai/astra`` or ``anthropic/fable``. Names that start with ``gemini``,
``gpt``, ``claude`` or ``grok`` already show their provider.

Your own key vs managed AI
--------------------------

* **Your own provider key** (``GEMINI_API_KEY``, ``OPENAI_API_KEY``,
  ``ANTHROPIC_API_KEY``, ``XAI_API_KEY``): LumiBot reads the provider's free
  models list with your key, keeps it for a day, and calls the newest model of
  the family. Listing models costs nothing. If the list cannot be read, the name
  is sent to the provider as written.
* **Managed AI** (for example on `BotSpot <https://botspot.trade>`_, where you
  can run AI strategies without managing provider keys): the name is sent as
  written and the gateway picks the newest model of the family with the same
  rules.

There is no built-in model table, so a new model works on the day the provider
lists it, with no LumiBot release.

Add a rename
------------

If a provider renames a family before LumiBot knows about it, add the rename
yourself with ``LUMIBOT_MODEL_FAMILY_RENAMES`` (JSON, per provider):

.. code-block:: bash

    LUMIBOT_MODEL_FAMILY_RENAMES='{"google": {"pro": "carbon"}}'

or in code before creating agents:

.. code-block:: python

    from lumibot.components.agents.model_families import set_model_family_renames

    set_model_family_renames({"google": {"pro": "carbon"}})

A malformed ``LUMIBOT_MODEL_FAMILY_RENAMES`` value raises an error instead of
being ignored.

What happens when a provider retires a model
--------------------------------------------

If the provider still rejects a model name (for example the list could not be
read), LumiBot raises ``AgentModelUnavailableError`` instead of the raw "not
found" error. The message names the model and the family to use:

.. code-block:: text

    The AI provider no longer serves the model "gemini-3-flash-preview" (it may
    have been retired). Use the family name "gemini-flash-preview" so the
    strategy always runs the newest model of that family.

This error is not retried, because retrying a retired model cannot succeed.
Change ``default_model`` to the family name and restart the bot.

See also :doc:`agents` (supported providers and keys) and
:doc:`environment_variables` (``LUMIBOT_MODEL_FAMILY_RENAMES``).
