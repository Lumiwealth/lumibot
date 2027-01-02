Interactive Brokers API Trading with LumiBot
============================================

.. meta::
   :description: Connect LumiBot to Interactive Brokers for algorithmic trading, including Client Portal REST or legacy TWS setup, credentials, and supported markets.

Interactive Brokers is a brokerage firm that operates in most countries around the world. It's a great choice for investing and trading, especially if you don't have access to other supported platforms.

.. admonition:: Connect AI or Claude to Interactive Brokers (BotSpot Guides)
   :class: tip

   BotSpot does not host Interactive Brokers connections on its cloud servers: connecting IBKR requires running a locally maintained Client Portal Gateway or TWS instance alongside LumiBot, while BotSpot's hosted cloud path uses another supported broker. Follow these guides for the exact local IBKR setup and hosted alternatives:

   * `Connect AI to Interactive Brokers Guide <https://botspot.trade/guides/connect-ai-to-interactive-brokers?utm_source=documentation&utm_medium=ibkr&utm_campaign=lumibot&utm_content=ibkr_ai_guide>`_
   * `Connect Claude to Interactive Brokers Guide <https://botspot.trade/guides/connect-claude-to-interactive-brokers?utm_source=documentation&utm_medium=ibkr&utm_campaign=lumibot&utm_content=ibkr_claude_guide>`_

**Note:** If you have access to other supported brokers, compare their fee structures to see which one offers the best deal for you.

.. note::
   **Easy Setup with .env File**
   
   LumiBot automatically loads your API credentials from a `.env` file! Simply create a `.env` file in the same folder as your trading strategy and add your Interactive Brokers credentials. LumiBot will automatically detect and use these credentials - no additional configuration required.
   
   **Example .env file:**
   
   .. code-block:: bash
   
      # Interactive Brokers Configuration  
      IB_USERNAME=your_ib_username
      IB_PASSWORD=your_ib_password
      IB_ACCOUNT_ID=your_account_id
   
   That's it! LumiBot handles the rest automatically.

.. include:: _snippets/botspot_competition_callout.rst

Market Data Subscriptions
-------------------------

To access real-time market data, you need to subscribe to the appropriate market data packages. Interactive Brokers offers various subscriptions depending on the exchanges and types of data you need. Here are some common options:

- **US Securities Snapshot and Futures Value Bundle**
- **US Equity and Options Add-On Streaming Bundle**
- **NASDAQ (Network C/UTP) TotalView**
- **NYSE (Network A/CTA) OpenBook Ultra**
- **OPRA (US Options Exchanges)**

.. note::

  Different strategies may require different market data subscriptions. For top options-related strategies, the **OPRA (US Options Exchanges)** subscription should suffice.

**To subscribe to market data:**

.. important::
  Market data subscriptions are login-specific. Ensure you're logged in with the same credentials you plan to use with Lumibot before proceeding.

1. Log in to the `IBKR Client Portal <https://www.interactivebrokers.com>`_.
2. Navigate to the **Settings** menu.

  .. image:: images/ib-main.png
    :alt: IB Main Menu
    :align: center

3. Under **Account Settings**, find the **Market Data Subscriptions** section.

  .. image:: images/ib-settings.png
    :alt: IB Settings
    :align: center

4. Click **Configure** and select the desired market data packages.

  .. image:: images/ib-market-data-subscriptions.png
    :alt: IB Market Data Subscriptions
    :align: center

5. Find your desired subscription.
6. Follow the prompts to complete the subscription process.

**Note:** Market data subscriptions may incur additional fees. Review the costs associated with each package before subscribing.

Two-Factor Authentication (2FA)
-------------------------------

Interactive Brokers requires two-factor authentication for Client Portal Gateway users. Individual users must authenticate in a browser on the same machine as the gateway and reauthenticate at least daily. LumiBot does not provide a supported way to bypass this requirement.

See `IBKR Client Portal Gateway requirements <https://ibkrcampus.com/campus/ibkr-api-page/cpapi-v1/>`_.

.. warning::

  LumiBot can start IBeam as a local convenience for controlled individual or internal paper testing. IBeam is a third-party wrapper, and IBKR does not support automated Client Portal Gateway authentication or third-party wrappers. Do not use this path to collect customer credentials. Commercial third-party products should complete IBKR onboarding and use approved OAuth.

Using a Secondary Username
--------------------------

IBKR allows one active brokerage session per username. Logging into Client Portal, TWS, IB Gateway, or another trading-enabled session with the same username can displace the API session.

An additional username can isolate API activity from normal Client Portal use. It does not remove IBKR's 2FA or session-authentication requirements. Market-data subscriptions are username-specific and may incur separate fees.

Using a Paper Trading Account
-----------------------------

When using a paper trading account, log in with your paper trading username and password. This allows you to practice trading without risking real money.

**Steps to get your paper trading username and password:**

1. Log in to the **IBKR Client Portal** using your primary (live) account credentials.
2. Navigate to the **Settings** menu in the upper right corner.
3. Under **Account Settings**, find the **Paper Trading Account** section.
4. Click on **Configure** or **Request Paper Trading Account**.
5. Follow the prompts to set up your paper trading account.
6. Once the setup is complete, you'll receive a separate **username** and **password** for your paper trading account.
7. Use these credentials when logging into the paper trading environment and configuring your API connection.

**Note:** The paper trading account is separate from your live account. Ensure you're using the correct credentials for each environment to avoid any login conflicts.

Strategy Setup
--------------

Add these variables to a `.env` file in the same directory as your strategy:

.. list-table:: Interactive Brokers Configuration
  :widths: 25 50 25
  :header-rows: 1

  * - **Secret**
    - **Description**
    - **Example**
  * - `IB_USERNAME`
    - Your Interactive Brokers username.
    - `<your-paper-username>`
  * - `IB_PASSWORD`
    - Your Interactive Brokers password.
    - `<your-paper-password>`
  * - `IB_ACCOUNT_ID`
    - (Optional) An Interactive Brokers subaccount to trade on.
    - `<your-account-id>`
  * - `IB_API_URL`
    - (Optional) URL of an externally managed Client Portal or approved REST transport.
    - `https://localhost:4234`
  * - `IB_USE_PAPER_ACCOUNT`
    - Local IBeam paper-account toggle. Defaults to ``true``.
    - `true`
  * - `IB_GATEWAY_PORT`
    - (Optional) Host port for local IBeam or a localhost sidecar.
    - `4234`
  * - `IB_AUTH_TIMEOUT`
    - (Optional) Maximum authentication wait in seconds.
    - `300`

Example Strategy
----------------

.. code-block:: python

  from lumibot.traders import Trader
  from lumibot.strategies.examples import Strangle

  trader = Trader()
  strategy = Strangle()
  trader.add_strategy(strategy)
  trader.run_all()

.. include:: _snippets/botspot_mcp_callout.rst

Frequently asked questions
--------------------------

Does LumiBot work with Interactive Brokers?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. This page covers the Client Portal REST connection, which LumiBot selects when ``IB_USERNAME`` is set. The older Trader Workstation (TWS) socket method is on :doc:`brokers.interactive_brokers_legacy` and is deprecated.

What environment variables does LumiBot use for Interactive Brokers?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Set ``IB_USERNAME`` and ``IB_PASSWORD``. ``IB_ACCOUNT_ID`` is optional and picks a subaccount. ``IB_USE_PAPER_ACCOUNT`` defaults to ``true``.

If keys for other brokers are also set, add ``TRADING_BROKER=ibrest`` to force this connection.

How do I paper trade with Interactive Brokers in LumiBot?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Request a paper trading account in the IBKR Client Portal under Settings. IBKR gives you a separate paper username and password.

Put those paper credentials in ``IB_USERNAME`` and ``IB_PASSWORD``. Keep ``IB_USE_PAPER_ACCOUNT=true`` when LumiBot starts the local IBeam gateway.

What can I trade on Interactive Brokers with LumiBot?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Stocks, options, futures and forex, plus multi-leg option orders. LumiBot can also read index data.

Order types include market, limit, stop, stop-limit and trailing stop.

Do I need to pay for IBKR market data to use the API?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For real-time data, you need IBKR market data subscriptions, and they may cost extra. Check the price of each package in the Client Portal before you subscribe.

Subscriptions belong to one username. Subscribe while logged in with the same username you give LumiBot.

Which IBKR market data subscription do I need for options?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For most options strategies, the **OPRA (US Options Exchanges)** subscription is enough. Other strategies may need other packages, such as the US Securities Snapshot and Futures Value Bundle.

Why does my IBKR API session keep getting logged out?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

IBKR allows one active brokerage session per username. Logging in to Client Portal, TWS, IB Gateway or another trading session with the same username can push the API session out.

A second username for API use avoids this. It still needs 2FA, and its market data subscriptions are separate.

Do I have to log in to IBKR every day?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. IBKR requires two-factor authentication for Client Portal Gateway users, and individual users must log in again at least daily. LumiBot does not bypass this.

What is IBeam?
~~~~~~~~~~~~~~

IBeam is a third-party tool that runs the IBKR Client Portal Gateway. LumiBot can start it locally for your own testing, for example with a paper account.

IBKR does not support third-party wrappers like IBeam. Do not use it to collect other people's credentials.
