Webull OpenAPI and LumiBot
==========================

.. meta::
   :description: Connect LumiBot to Webull OpenAPI and try PaperTrade. Configure credentials, select product accounts, and use native orders, market data, and streaming.

Use LumiBot with Webull's individual US OpenAPI. Start with **PaperTrade**
to run a strategy with simulated funds. Your Webull application determines
which product accounts and market data you can use.
See the `Webull PaperTrade application guide <https://developer.webull.com/apis/docs/authentication/IndividualApplicationAPI/>`_.

To run a strategy on BotSpot, see :ref:`webull-hosted-setup`. For a local
Python strategy, follow the installation steps below.

.. include:: _snippets/botspot_mcp_callout.rst

.. admonition:: Connect AI to Webull (BotSpot Guides)
   :class: tip

   Want to connect Webull PaperTrade or live accounts to Claude, ChatGPT, or hosted LumiBot strategies without managing local Python environments? Follow the matching BotSpot guides:

   * `Connect AI to Webull Guide <https://botspot.trade/guides/connect-ai-to-webull?utm_source=documentation&utm_medium=webull&utm_campaign=lumibot&utm_content=webull_ai_guide>`_
   * `Webull on BotSpot (Managed Cloud & Broker Connection) <https://botspot.trade/brokers/webull?utm_source=documentation&utm_medium=webull&utm_campaign=lumibot&utm_content=webull_broker_page>`_

Connect an account
------------------

1. In Webull's Developer Console, choose **PaperTrade**, then **API Keys**.
   Apply for PaperTrade and create a dedicated application.
2. Enable the API scopes used by your strategy. Store the generated App Key
   and App Secret in your local secret store. Webull shows the secret once.
3. Discover your account IDs through the signed account-list endpoint. Choose
   the ID of the product account you intend to trade.
4. For local use, create a fresh Python 3.14 environment and install the
   Webull extra. On macOS or Linux, run these commands.

   .. code-block:: console

      $ python3.14 -m venv .venv
      $ source .venv/bin/activate
      $ python -m pip install "lumibot[webull]"
      $ python -m pip check

   LumiBot 4.6.123 and Webull SDK 3.1.0 installed together on Python 3.14.
   On Python 3.11 and 3.13, the SDK and Google ADK required incompatible
   versions of ``cryptography``. If you see that error, use Python 3.14 in a
   fresh environment. Keep dependency checks enabled.

For environment-based initialization supply ``TRADING_BROKER=webull``,
``WEBULL_APP_KEY``, ``WEBULL_APP_SECRET``, ``WEBULL_ACCOUNT_ID`` and
``WEBULL_PAPER=true``. Set ``DATA_SOURCE=webull`` for Webull quotes or specify
your independent data source. The data-source path can use the API key pair
without a trade account ID.

Example configuration
---------------------

.. code-block:: python

   from os import environ

   from lumibot.brokers import Webull
   from lumibot.entities import Asset

   broker = Webull(
       {
           "APP_KEY": environ["WEBULL_APP_KEY"],
           "APP_SECRET": environ["WEBULL_APP_SECRET"],
           "ACCOUNT_ID": environ["WEBULL_ACCOUNT_ID"],
           "PAPER": True,
           "TOKEN_DIR": environ.get("WEBULL_TOKEN_DIR"),
       },
       connect_stream=False,
   )

   try:
       print(broker.data_source.get_quote(Asset("AAPL")).price)
   finally:
       broker.cleanup_streams()

Use the ordinary ``Strategy.create_order``, ``submit_order``, ``modify_order``,
and ``cancel_order`` methods for orders. The adapter tracks the client order ID
through placement and recovery. A placement or cancellation acknowledgment
needs a separate order-detail observation before you rely on the result.
A caller that must recover an order across process restarts can supply
``custom_params={"client_order_id": your_id}``. Keep this ID unique per
intended order. IDs longer than 32 UTF-8 bytes map deterministically to a
Webull ID. A native package uses one client ID, and linked exits get
distinct member IDs. Reconcile the original ID after an uncertain write.
The adapter retries rate-limited reads with bounded backoff. A failed
write requires reconciliation before another placement.
Save ``broker.export_order_state(strategy)`` privately before stopping. On
restart, call ``broker.restore_order_state(state, strategy)`` before the first
sync. Use the same Webull account, environment, strategy and ownership ID.
Account order reads still include manually placed orders.
An order preview can return a cost estimate while placement returns a
closed-session error. Webull documents preview for simple orders and
excludes crypto. Check the native order ID and order detail to establish
acceptance. A fill also requires an executed quantity and price.

Choose the equity session and order duration explicitly when your strategy
depends on them. The broker defaults to ``CORE`` when there is no session
choice. To request extended hours, pass
``custom_params={"support_trading_session": "ALL"}`` and verify current
instrument eligibility. For a regular-hours DAY order, pass
``time_in_force="day"`` explicitly.

``NIGHT`` selects the separate overnight session. Webull PaperTrade rejected
DAY limits for both a stock and an ETF when sent outside that session,
including during postmarket while ``ALL`` limits could trade. The provider
did not create working orders in either case. During the overnight session,
AAPL and SPY DAY limits each rested and canceled. Marketable SPY DAY limits
filled on entry and exit. The AAPL entry was canceled after no fill in the
observation window. Overnight expiry across midnight still needs qualification.

Market-data subscriptions and private order events use separate feeds.
Only individual trades with a finite positive price and size build realtime
bars. Snapshots carry aggregate volume and never count as new trades. In
PaperTrade, the official SDK acknowledged crypto trade-tick subscriptions and
delivered BTC and ETH snapshots and quotes. No crypto trade ticks arrived in
that observation, so the adapter did not produce five-second trade bars for
those pairs. Crypto REST quotes and minute bars remain available. The private
crypto order stream delivered fills on the same account.

Qualification status
--------------------

Locally observed Webull simulator paths include a passive equity limit
through placement, amendment and cancellation, a spot crypto market round
trip, a passive event-contract limit/cancel, and a matching private
cancellation event. In a separate spot crypto test, a new Python process
restored a working order after it filled during a stream outage. Two
order-detail observations produced one fill and one strategy callback. A
reconnected private stream delivered the closing order's final-fill event.
Order checkpoints bind to the selected Webull account and environment.

In a Saturday PaperTrade margin-account session, a stock and ETF GTC limit
were placed, amended and canceled. A GTC buy stop and stop-limit on both
instruments were accepted and canceled before a fill. DAY equity market
orders received a closed-session response. A GTC overnight-only equity limit
was rejected because that session requires DAY. GTC trailing and market
orders also received explicit duration rejections. Supply the intended
duration in the strategy. During a regular session both an equity buy stop
and a buy stop-limit triggered, filled and were closed. The stop-limit
execution stayed within its original limit. Market buys and sells of a quarter
share filled for both a stock and an ETF in the cash account. Those orders used
share quantities. A standalone DAY fractional-stock market buy can instead
ask Webull to size the order in dollars. For example, inside a strategy
using the Webull broker:

.. code-block:: python

   from decimal import Decimal

   order = self.create_order(
       "AAPL", 0, "buy", order_type="market", time_in_force="day",
       custom_params={"total_cash_amount": Decimal("25")},
   )
   self.submit_order(order)

The zero quantity means Webull determines the share size. Use the reported
filled share quantity to close. Share rounding can put the execution value
slightly above or below the requested amount before fees. Webull's fractional
eligibility and minimums apply. This parameter is for Webull order execution.
For historical replay, size purchases explicitly in shares.
A DAY sell trailing stop with a five-cent amount filled against an owned
share. A one-percent trail reached the broker with step 0.01 and canceled
unfilled. Webull rejected a 0.001 percentage step in that case. The
intermediate ratchet prices were not independently observed.

For a one-triggers-other order, the stock entry filled and its single profit
or stop exit became a working broker order. Both exits were verified in
separate runs and then canceled. For a one-cancels-other pair protecting
an existing ETF holding, each exit filled in a separate run. The venue
canceled the sibling and the holding returned to its initial quantity.

GTC buy-to-open limits for a listed call, a put and a native call vertical
were accepted, repriced and canceled during that Saturday session. Webull
assigns an ID to each option leg. LumiBot reads those IDs when amending
the original order. Specify the net limit when submitting a debit or credit
package. Use only stock and listed option legs in native option packages.
Regular-session DAY limits opened and closed a call, a
put, and both debit and credit call and put verticals. The position endpoint
returned the vertical as one signed package. LumiBot recovered the two signed
contract holdings on a fresh position read. Single call and put DAY market buys and
sell-to-close orders also filled in the tested margin account. Session, account and
series eligibility still apply.

Long straddles and strangles also opened and closed through native package
orders. Webull reported each held pair as one position. LumiBot expanded
the signed package quantity into a call and a put with their actual strikes
and expiry. Short-entry executions and partial package fills require separate
qualification.

Native calendar, diagonal, call condor, iron condor and iron butterfly
packages opened and closed in the simulator. A signed position read while
each was open agreed with the reconstructed contracts, dates and quantities.
These checks cover the tested debit calendars, diagonals and call condors
and credit iron structures. Webull rejected a different diagonal structure
submitted as a credit. A covered call and a stock collar on AAPL both filled on entry and on
native package close. While held, each appeared as one provider position.
LumiBot uses the share deliverable reported on the option leg and the signed
package quantity to recover the equity shares, short call and any protective
put. The per-leg portfolio weights are unsuitable for calculating quantities.
Earlier passive mixed orders were canceled before they filled.

A native long call butterfly filled with one contract at each outer strike
and two short contracts at the middle strike. A fresh account read recovered
all three signed holdings. To remove a leg from a grouped holding, pass the
broker position ID and ``custom_params={"leg_in_or_out": "LEG_OUT"}`` on
the closing order. In the simulator the buyback of both middle contracts
left two individual long contracts. Each then sold to close. A native closing
credit limit can rest even after the opening package filled. Two earlier
AAPL closing credits remained unfilled and were canceled by their original
IDs. A subsequent SPY butterfly filled both its opening debit and native
closing credit.

A separate call entry with attached profit and stop exits reached the venue.
All three members had native IDs and were canceled. Sell-to-close stop and
stop-limit orders against an existing call also reached the venue and were
canceled before the holding was closed. These cases establish placement and
cancellation. In another run Webull rejected a sell stop set too close
to the market following a market buy. When the stop was based on the lower
of the observed market reference and the entry fill, the broker accepted it.
Neither that stop nor a separate sell stop-limit triggered in the observation
window. Both were canceled and the position closed.

A one-contract YES round trip and a separate NO round trip both filled in
the event account. Independent filled-order details reconciled with the
account's buying power after exchange fees. Other attempts with a displayed
two-sided quote remained open during the observation window. The test
canceled those orders and confirmed zero fills. Contract settlement still needs separate evidence.

An extended-session equity limit bought and sold one share before the regular
open. Separate AAPL DAY and SPY GTC limits bought and sold after the regular
close. The independent order details placed all four executions within the
postmarket session. In regular hours a stock and an ETF filled both long round trips and
short sales with buybacks. Native equity DAY and GTC brackets were read back
and canceled. In two separate transactions the placing process exited after acknowledgment.
An independent reader then confirmed the entry fill, the winning target or
stop fill, and cancellation of the other exit. A third test kept the entry
position open after the placing process had ended. Two independent reads
five seconds apart found the same two working exits. The observer then
canceled the exits and closed only the test share.

Dated micro-index futures filled in both directions, including a short
sale and buyback. The observed futures cash changes matched the contract
multiplier and the fees on the two executions. A passive futures limit was
repriced and canceled. Separate futures stop, stop-limit and amount-trailing
orders rested at the broker and were canceled without fills. In independent
regular-session runs, a sell stop and a sell stop-limit each triggered and
closed a long dated contract. The stop-limit execution respected the
original sell limit. A separate contract-switch test closed December MES,
opened March MES, then closed March. Each dated symbol and tick price was
read independently. A fresh strategy process also recovered the exact open contract for
Micro E-mini S&P 500, Micro Gold, Micro WTI crude oil, Micro EUR/USD
and Micro Bitcoin futures, both with and without an explicit
expiry on the dated symbol. The adapter resolves the last trading date
and contract multiplier from Webull contract metadata.

A US equity trade subscription delivered five-second bars through
``Strategy.get_realtime_bars``. LumiBot timestamps each bar from the full
UTC timestamp in the Webull message header. Snapshot last-trade time and
quote time can differ by an entire weekend. Check the appropriate timestamp
when pricing an extended-hours order. Feed delays vary by instrument.
The tested futures account returned ``MARKET_DATA_NOT_SUBSCRIBED`` for its
dated futures trade stream. A futures REST quote was available. Reading a
denied symbol surfaces the provider code. Other entitled symbols on the
connection can continue to deliver bars. Cancel the subscription when finished.
Removing the last consumer closes the connection.

For a standalone DAY stock or ETF order, pass Webull algorithm parameters
in the ordinary order's ``custom_params``. The simulator independently
reported TWAP, VWAP and POV on working equity orders. Separate eligible
1,000-share buys filled for each algorithm and their positions were closed.
These immediate simulator fills do not measure scheduling or execution quality. Pass ``algo_start_time`` and ``algo_end_time`` in the venue's
Eastern time format. Webull requires at least 1,000 shares and $5,000
in notional for these algorithms. The algorithm, trading session and time
in force are independent order fields.

A Webull event order uses ``order_type="limit"``. For best-price buying by
amount, pass zero quantity, ``time_in_force="fok"`` and
``custom_params={"total_cash_amount": "1.00", "event_trade_mode": "TRADE_IN_AMOUNT"}``.
Omit the limit price for this mode. The simulator assigned a fractional contract
quantity and reported its execution price and fees. It rejected a separately
tested price-limited cash amount. A receipt can omit the original cash
target, so retain the submitted terms. For a price-limited quantity order,
supply the contract quantity and price and omit ``event_trade_mode``.

Use the product-specific entry in
``Webull.order_capabilities(execution_mode="single_trade")["byAsset"]``
for a one-time order. Use ``execution_mode="strategy"`` for a running strategy.
The top level combines products. For instance, a crypto order can use a
stop-limit but cannot use a native stock bracket. The matrix describes
adapter operations. Account permissions and session restrictions still apply.

A strategy manages SMART_LIMIT while running. In extended sessions
(``support_trading_session`` set to ``ALL`` or ``NIGHT``), a missing book
can seed a limit from a recent last trade. Missing or stale prices do
not authorize a market conversion. Repricing requires a valid two-sided
quote. Reconcile an uncertain amendment by the original client ID.

Option chains default to all returned strikes. To request a narrower
range pass explicit strike bounds or ``strike_window_pct`` to
``WebullData.get_chains``. An explicit window requires a usable reference
price. Set ``LUMIBOT_CHAINS_CACHE_SECONDS=0`` to disable reuse
(default 60 seconds). The expiry check uses the equity options calendar
except for SPY, QQQ, IWM and DIA, which use the later index options close.
Use ``OPTION_CALENDARS`` to override the calendar by symbol. Verify calendar
and last trading day for special settlements.

An equity order can remain pending after a cancel request is rejected. Read
the original client ID again before creating any replacement or close order.
Partial fills, assignment, expiry, crypto trade-tick delivery and production
access still need their own evidence. Use
:doc:`backtesting.webull` for the scope of historical replay.

Webull accounts report cash, exposure and buying power separately. Their
historical security price endpoints do not provide historical account equity.
Starting in 4.6.124, read balances together with ``snapshot = broker.get_balance_snapshot()``.
It returns ``cash``, ``positions_value``, ``portfolio_value``, ``currency`` and
``buying_power`` from one response. Buying power is ``None`` if the matching
currency row is absent or invalid. Zero remains zero. For a separate
currency-specific read use ``broker.get_buying_power("USD")``.

Working orders are the default account order list. For an explicit history
read, ``set_order_read_markets(["SPY"])`` and
``set_closed_order_read_window(7)`` include recent orders in that market.
Reset both to ``None`` after reading. History preserves native group membership
and the venue's placement and execution timestamps where present. Webull
documents a processing delay for history. Check a just-submitted order by
its original ID.
PaperTrade crypto can report zero aggregate cash and equity even when its
simulator reports buying power. Event accounts can omit aggregate cash and
equity.
Webull's app market-data purchases and its OpenAPI non-display entitlements
are separate. Read the `Webull market-data guide <https://developer.webull.com/apis/docs/market-data-api/overview/>`_.

Frequently asked questions
--------------------------

Do I need to fund an account for PaperTrade?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

No. Apply for OpenAPI under PaperTrade in the Webull Developer Console.
Use the separate PaperTrade keys and select a simulated product account.

Which product account should I select?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

List accounts through your signed OpenAPI client and select the account ID
with permission for the intended product. A margin account, a futures
account, a crypto account, and an event account may have different IDs.

Can I use my Webull app subscription with OpenAPI?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Webull sells app subscriptions and OpenAPI entitlements separately. Check
availability, delay and rights in the developer console before selecting a feed.

Can I backtest with Webull data?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. See :doc:`backtesting.webull` for supported daily history, preloaded
minute bars and the limits of reconstructing broker fills from those bars.

.. _webull-hosted-setup:

Can I link my Webull account to hosted BotSpot?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Yes. In BotSpot, open **Broker Connections**, choose **Webull**, and select
**Paper** for Webull PaperTrade. Enter the **App Key** and **App Secret**
from the PaperTrade application in the connection form. Keep them out of
strategy code and chat.

If Webull issued several accounts, enter the **Account ID** for the product
you intend to trade. Save the connection and verify the account and balance
before selecting it for your strategy. After the run, compare the orders
and final position with Webull PaperTrade. A successful simulated order
does not establish live trading permissions.
