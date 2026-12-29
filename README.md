[![CI Status](https://github.com/Lumiwealth/lumibot/actions/workflows/cicd.yaml/badge.svg?branch=dev)](https://github.com/Lumiwealth/lumibot/actions/workflows/cicd.yaml)
[![Coverage](https://raw.githubusercontent.com/Lumiwealth/lumibot/badge/coverage.svg)](https://github.com/Lumiwealth/lumibot/actions/workflows/cicd.yaml)
[![PyPI](https://img.shields.io/pypi/v/lumibot)](https://pypi.org/project/lumibot/)
[![Downloads](https://img.shields.io/pypi/dm/lumibot?label=pypi%20downloads)](https://pypistats.org/packages/lumibot)
[![Python](https://img.shields.io/pypi/pyversions/lumibot)](https://pypi.org/project/lumibot/)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](LICENSE)

# LumiBot AI Trading

**Build AI trading agents. Backtest them. Trade with the same strategy.**

LumiBot is a **free, open-source Python framework** for building trading bots.
Write your own trading rules, let AI agents make decisions, or combine both.
Backtest on historical data, inspect trades and results, and use the same
strategy class with a supported broker for paper or live trading.

**Free Weekly Competition (Win $50):** [Join Free](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_top_competition) · **Full docs:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Deploy on BotSpot Cloud:** [24/7 Managed Hosting](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **BotSpot MCP:** [Claude, Codex & Antigravity](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Become a Partner:** [Add Your Broker or Data Feed](https://botspot.trade/partners/apply?utm_source=github&utm_medium=readme&utm_campaign=partners&utm_content=readme_top_partners)

Read this in [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

## Why LumiBot?

- **Native AI trading:** agents research, reason and place orders from your prompts.
- **Backtest before trading:** evaluate AI decisions and Python rules on historical data, with charts, trades and logs. Supports free Yahoo Finance daily bars, Interactive Brokers, Polygon/Massive, Databento, and native [ThetaData](https://www.thetadata.net/) stocks and options history (use promo code **`BotSpot10`** for 10% off your first order; affiliate code).
- **Same strategy for backtesting and trading:** keep your strategy class; change the data source and broker runner.
- **Multiple asset classes:** stocks, options, futures, forex, crypto and prediction markets through [supported brokers](https://lumibot.lumiwealth.com/brokers.all.html).
- **Free fundamental data:** SEC income statements, balance sheets, cash flow and ready-made ratios (P/E, margins, growth) as they were known on each date, so backtests never see the future. [Fundamental data](https://lumibot.lumiwealth.com/fundamentals.html).
- **The decision reaches a broker.** Inspect the orders, fills and decision records. [How execution works](https://lumibot.lumiwealth.com/execution_gap.html).
- **Deploy 24/7 on BotSpot Cloud or self-host:** run your exact strategy class locally, on your own VPS, or in seconds on managed cloud hosting with built-in data and automatic broker token refreshes. [Host & deploy 24/7](https://lumibot.lumiwealth.com/deployment.html).

## Three ways to build a strategy

<table>
  <tr>
    <td width="33%" valign="top">
      <a href="#run-your-first-ai-backtest">
        <img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/three-ways-ai-native.png" alt="AI-native trading strategies powered by prompts and LLM reasoning" width="100%">
      </a>
      <br><br>
      <strong><a href="#run-your-first-ai-backtest">1. AI-native strategies</a></strong><br>
      Write prompts for trading agents that research markets, reason over live data, and place broker orders.<br><br>
      <a href="#run-your-first-ai-backtest"><strong>Start With AI &#8594;</strong></a>
    </td>
    <td width="33%" valign="top">
      <a href="#backtest-a-strategy">
        <img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/three-ways-python.png" alt="Deterministic Python trading strategies with backtesting and indicators" width="100%">
      </a>
      <br><br>
      <strong><a href="#backtest-a-strategy">2. Python strategies</a></strong><br>
      Write deterministic rules, technical indicators, and SEC fundamental screens directly in Python.<br><br>
      <a href="#backtest-a-strategy"><strong>Start With Python &#8594;</strong></a>
    </td>
    <td width="33%" valign="top">
      <a href="#build-a-hybrid-strategy">
        <img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/three-ways-hybrid.png" alt="Hybrid strategies combining deterministic Python signals with AI review" width="100%">
      </a>
      <br><br>
      <strong><a href="#build-a-hybrid-strategy">3. Hybrid strategies</a></strong><br>
      Pair Python signal logic and risk sizing with read-only AI research or approval gates.<br><br>
      <a href="#build-a-hybrid-strategy"><strong>Build a Hybrid &#8594;</strong></a>
    </td>
  </tr>
</table>

## Run your first AI backtest

**The trading rules go in the prompt.** Edit `system_prompt` below to change
what the agent does. `initialize()` creates it once; `on_trading_iteration()`
calls it on every iteration. This example has one agent that makes the trading
decisions and places orders.

Use Python 3.10+. This example uses Yahoo daily prices and an OpenAI model;
model calls incur charges.

```bash
pip install lumibot
export OPENAI_API_KEY="your-openai-api-key"
```

Save as `my_ai_strategy.py`:

```python
from datetime import datetime
from lumibot.backtesting import YahooDataBacktesting
from lumibot.strategies import Strategy


class MyAIStrategy(Strategy):
    def initialize(self):
        self.sleeptime = "1D"
        self.agents.create(
            name="trader",
            default_model="openai/gpt-6-luna",
            reasoning_effort="medium",
            allow_trading=True,
            system_prompt=(
                "Trade SPY using its last 20 completed daily bars. "
                "Buy when the latest completed close is above their average; "
                "sell an existing position when it is below. Otherwise hold. "
                "Keep the position at or below 10% of portfolio value. "
                "Check cash, positions and open orders before acting. "
                "No shorting or leverage. Do not duplicate pending orders. "
                "Use only information available as of the strategy time."
            ),
        )

    def on_trading_iteration(self):
        self.agents["trader"].run(
            task_prompt="Review SPY, apply your rules and verify any orders.",
            context={"as_of": self.get_datetime().isoformat()},
        )


if __name__ == "__main__":
    MyAIStrategy.backtest(
        YahooDataBacktesting,
        datetime(2026, 4, 6),
        datetime(2026, 4, 11),
        budget=100_000,
        benchmark_asset="SPY",
    )

```

```bash
python my_ai_strategy.py
```

Review the decisions, orders and backtest charts. This demonstrates the API;
it is not a claim that this trading rule is profitable.

For a complete two-agent team, [read the researcher-and-trader example](lumibot/example_strategies/ai_researcher_trader.py) and [follow its walkthrough](https://lumibot.lumiwealth.com/agents_quickstart.html):

```bash
python -m lumibot.example_strategies.ai_researcher_trader
```

**Recorded run (made with Gemini):** the existing two-agent example has [source, decisions and trade records](docs/assets/ai-trading/spy-20260913/README.md). These are historical results, separate from the single-agent example above.

## Free Weekly AI Trading Competition (Win $50)

<table>
  <tr>
    <td width="66%" valign="middle">
      <strong>WIN $50 EVERY WEEK &middot; FREE WEEKLY AI TRADING COMPETITION</strong><br>
      <h3>Can You Beat Me at AI Trading This Week?</h3>
      <p>Trade live against <strong>Rob Grzesik (creator of LumiBot)</strong> with your broker or a free practice account. Beat my weekly return and win $50 cash. Prize grows by $50 if nobody beats Rob.</p>
      <p><strong><a href="https://botspot.trade/challenges?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=weekly_competition&amp;utm_content=readme_competition_card_cta">Join Free Competition &#8594;</a></strong></p>
    </td>
    <td width="34%" align="center" valign="middle">
      <a href="https://botspot.trade/challenges?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=weekly_competition&amp;utm_content=readme_competition_card_art">
        <img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-competition-trophy.png" alt="Gold championship trophy for the Free Weekly AI Trading Competition" width="230">
      </a>
    </td>
  </tr>
</table>

| Format | Eligible Accounts | Prize | Entry Cost |
| :--- | :--- | :--- | :--- |
| Weekly return leaderboard vs. Rob Grzesik | Your broker or a free practice account | **$50** to #1 above Rob (prize grows by $50 if unclaimed) | **$0** (Free, no credit card) |

*No purchase necessary. Open to eligible entrants 18+. Void where prohibited. Sponsored by Lumiwealth, Inc. [Official Rules, Terms of Service, and Risk Disclosures](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_terms).*

Looking for deeper training? [Explore the AI Trading Bootcamp](https://botspot.trade/courses/ai-trading-bootcamp?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=bootcamp). Prefer a hosted workspace? [Deploy on BotSpot Cloud](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=hosted).

## Backtest a strategy

This is a traditional rules-based strategy: buy 10 AAPL shares on the first iteration and hold. It uses Yahoo historical prices, requires internet access, and makes no AI calls. Use Python 3.10 or later.

```bash
pip install lumibot
```

Save this as `my_strategy.py`:

```python
from datetime import datetime
from lumibot.strategies import Strategy
from lumibot.backtesting import YahooDataBacktesting

class MyStrategy(Strategy):
    def on_trading_iteration(self):
        if self.first_iteration:
            aapl = self.create_order("AAPL", 10, "buy")
            self.submit_order(aapl)

MyStrategy.backtest(
    YahooDataBacktesting,
    datetime(2023, 1, 1),
    datetime(2024, 1, 1),
)
```

```bash
python my_strategy.py
```

### Recommended Market Data Providers

Yahoo Finance is great for free daily stock tests. When you need minute-level history, options chains, fundamentals, or global equity data:

- **#1 Historical Options, Stocks & Indexes (Native LumiBot Data Source):** [ThetaData](https://www.thetadata.net/) plugs directly into LumiBot (`BACKTESTING_DATA_SOURCE=thetadata`). Use promo code **`BotSpot10`** at checkout for **10% off your first order**. (Note: ThetaData's [coverage FAQ](https://www.thetadata.net/faq) currently excludes CME futures; use Interactive Brokers or Databento for futures.)
- **Stocks & Options REST API:** [MarketData.app](https://www.marketdata.app/marketdata/aff/go/o0f-tYtAu-BbwA) provides fast stocks, options chains, and candle endpoints with zero desktop gateway required.
- **Fundamentals, Earnings & SEC Filings API:** [Financial Modeling Prep (FMP)](https://site.financialmodelingprep.com/) delivers clean JSON endpoints for financial statements, earnings calendars, analyst estimates, and stock screeners.
- **Global End-of-Day, Intraday & Fundamentals REST API:** [EODHD APIs](https://eodhd.com?via=lumibot&utm_source=github&utm_medium=readme) covers 60+ global equity exchanges, ETFs, splits, dividends, and fundamentals over REST.

### Partner Trading Tools

- **Charting & Pine Script:** [TradingView](https://www.tradingview.com/?aff_id=1178316) for interactive multi-asset charts, screeners, and visual research alongside LumiBot.
- **Live Trade Journaling:** [Tradoshi](https://tradoshi.com/en/?ref=botspot) for automated live trade tracking and execution analytics.
- **AI Market Briefings:** [TradeAI News](https://tradeainews.com/partners/botspot) (partner code **`BOTSPOT`**) for AI-curated market news and catalysts. BotSpot is a TradeAI News partner and receives a commission.

Compare all providers at [botspot.trade/data-providers](https://botspot.trade/data-providers?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_data_providers_link) and [botspot.trade/integrations](https://botspot.trade/integrations?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_integrations_link). **Run a broker, data API, or AI tool?** [Apply to become a partner in 30 seconds](https://botspot.trade/partners/apply?utm_source=github&utm_medium=readme&utm_campaign=partners&utm_content=readme_data_providers_partner) (no pull request required).

*Disclosure: LumiWealth may earn a referral commission when you sign up through partner links or promo codes such as `BotSpot10` or `BOTSPOT`, at no extra cost to you.*

<a id="strategy-botspot-research"></a>

## Connect your AI assistant

<table>
  <tr>
    <td width="64%" valign="middle">
      <strong>FREE BOTSPOT MCP</strong><br>
      <h3>Give your LumiBot agents superpowers</h3>
      <p>Connect the free BotSpot MCP once to give Claude, Codex, Antigravity, or your LumiBot agents live market data, cloud backtests, and broker execution with zero local setup (also works with Cursor, VS Code, and ChatGPT web or mobile).</p>
      <ul>
        <li><strong>Free Market &amp; SEC Data:</strong> institutional news, macro, filings, and Marketplace &amp; Community strategies.</li>
        <li><strong>Cloud Backtests:</strong> tracked runs with shareable Spot Charts and logs.</li>
        <li><strong>Live Order Tracking &amp; Broker Linking:</strong> 1-click broker setup and 24/7 cloud deploy.</li>
      </ul>
      <p><strong><a href="https://botspot.trade/agents?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=lumibot&amp;utm_content=readme_mcp_card_cta">Connect Free MCP &#8594;</a></strong></p>
    </td>
    <td width="36%" align="center" valign="middle">
      <a href="https://botspot.trade/agents?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=lumibot&amp;utm_content=readme_mcp_card_art">
        <img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png" alt="BotSpot MCP connecting AI coding assistants, market charts, and broker execution" width="250">
      </a>
    </td>
  </tr>
</table>

**Attach BotSpot MCP directly inside your Python strategy:** run one command from the directory containing `my_ai_strategy.py` (or tell Claude Code, Codex, Antigravity, or Cursor: *"Connect this LumiBot project to BotSpot MCP"*):

```bash
lumibot connect botspot
python my_ai_strategy.py
```

Approve the BotSpot sign-in when prompted. The connection saves `BOTSPOT_RESEARCH_MCP_URL` and `BOTSPOT_RESEARCH_MCP_TOKEN` in your project's `.env`. LumiBot loads them and attaches research tools **automatically** when `self.agents.create(...)` creates an agent. Keep that file out of Git. Add your research goal inside `system_prompt`, or read the [BotSpot MCP connection guide](https://lumibot.lumiwealth.com/botspot_mcp.html).

Free to connect (hosted usage depends on your plan) · Local-only? Install the free [LumiBot trading skills](https://github.com/Lumiwealth/lumibot-trading-skills).

## Build a hybrid strategy

Use Python for the rules you want to control directly and an agent for the
research or decision you want it to handle. A moving-average entry can trigger
a read-only risk review; Python checks the structured answer, sizes the
position and submits the order. Set that reviewer's `allow_trading=False`.
[See the hybrid flow](https://lumibot.lumiwealth.com/agents_flows.html) and
[structured-answer examples](https://lumibot.lumiwealth.com/agents_quickstart.html).

## Screen stocks on fundamentals

Every strategy gets free point-in-time fundamentals from SEC filings, with no API key. In a
backtest each number is what investors could see on that day: no later filings, no
restatements before they were public, and ratios that stay right across stock splits.

```python
def on_trading_iteration(self):
    table = self.fundamentals.get_metrics_table(
        ["AAPL", "MSFT", "NVDA"], ["pe_ratio", "revenue_growth_yoy", "debt_to_equity"]
    )
    cheap_growers = table[(table["pe_ratio"] < 40) & (table["revenue_growth_yoy"] > 0.10)]
```

A metric that cannot be computed is `None`, and `get_metrics(...)["reasons"]` says why.
Statements, any reported fact and the filings themselves are in the
[fundamental data guide](https://lumibot.lumiwealth.com/fundamentals.html). Your AI agents can also read filings, news and economic data
through the [free BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html), and
[BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_fundamentals_link) can build, backtest and run a fundamentals strategy for you.

## Run the same strategy with a paper broker

After the backtest works, keep the `MyStrategy` class and replace the final `MyStrategy.backtest(...)` call with a broker runner. This example uses Alpaca paper trading:

```bash
export ALPACA_API_KEY='your-alpaca-key'
export ALPACA_API_SECRET='your-alpaca-secret'
export ALPACA_IS_PAPER=true
python my_strategy.py
```

```python
import os
from lumibot.brokers import Alpaca
from lumibot.traders import Trader

ALPACA_CONFIG = {
    "API_KEY": os.environ["ALPACA_API_KEY"],
    "API_SECRET": os.environ["ALPACA_API_SECRET"],
    "PAPER": os.environ.get("ALPACA_IS_PAPER", "true").lower() != "false",
}

broker = Alpaca(ALPACA_CONFIG)
strategy = MyStrategy(broker=broker)

trader = Trader()
trader.add_strategy(strategy)
trader.run_all()
```

Start with paper trading. When you are ready for live trading, use the same strategy class and switch your broker account/configuration intentionally.

## Deploy on BotSpot Cloud or self-host 24/7

Once your strategy works in backtests and paper trading, choose how to keep it running 24/7 without keeping your laptop open:

- **Managed cloud hosting (BotSpot Cloud):** deploy your exact LumiBot code in seconds for less than a dedicated VPS, with built-in market data, automatic broker token refreshes, live order tracking, alerts, and an instant kill switch.
- **Self-hosted VPS (Render or Replit):** own the server, scheduler, environment variables, and uptime. See the [full hosting and deployment guide](https://lumibot.lumiwealth.com/deployment.html).
- **Local terminal:** quick for short tests while you monitor logs on your machine.

<table>
  <tr>
    <td width="64%" valign="middle">
      <strong>BOTSPOT CLOUD HOSTING</strong><br>
      <h3>Deploy Your LumiBot 24/7 in Seconds, Cheaper Than a Dedicated VPS</h3>
      <p>Upload your exact LumiBot strategy and go live fast. Built-in market data, automatic broker token refreshes, live order tracking, and alerts in one place.</p>
      <ul>
        <li><strong>Cheaper than a dedicated VPS:</strong> run scheduled or 24/7 strategies on low-cost trading cloud infrastructure.</li>
        <li><strong>Automatic broker token refreshes:</strong> skip manual VPS setup, cron jobs, and broken OAuth logins.</li>
        <li><strong>Built-in data, alerts &amp; kill switch:</strong> monitor fills, live logs, and controls from anywhere.</li>
      </ul>
      <p><strong><a href="https://botspot.trade/agents?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=lumibot_cloud&amp;utm_content=readme_hosting_card_cta">Deploy My Bot &#8594;</a></strong> &nbsp;&middot;&nbsp; <a href="https://lumibot.lumiwealth.com/deployment.html">Read the Hosting Guide</a></p>
    </td>
    <td width="36%" align="center" valign="middle">
      <a href="https://botspot.trade/agents?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=lumibot_cloud&amp;utm_content=readme_hosting_card_art">
        <img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-cloud.png" alt="BotSpot Cloud 24/7 managed LumiBot hosting" width="250">
      </a>
    </td>
  </tr>
</table>

For full setup guides, broker tutorials, AI-agent docs, examples, and deployment notes, use the **[Lumibot documentation](https://lumibot.lumiwealth.com/)**.

## Explore LumiBot

- [Python strategies](https://lumibot.lumiwealth.com/examples.html) and [AI strategies](https://lumibot.lumiwealth.com/agents_examples.html)
- [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html), [data sources](https://lumibot.lumiwealth.com/backtesting.html) and [brokers](https://lumibot.lumiwealth.com/brokers.all.html)
- [Fundamental data (SEC filings)](https://lumibot.lumiwealth.com/fundamentals.html) and [macro data](https://lumibot.lumiwealth.com/macro_data.html)
- [Compare frameworks](https://lumibot.lumiwealth.com/ai_trading_project_comparison.html) and [migrate from Backtrader](docsrc/MIGRATING_FROM_BACKTRADER.rst)
- [CLI setup](https://lumibot.lumiwealth.com/cli.html), including `lumibot demo` and `lumibot init`
- [Run locally or deploy 24/7](https://lumibot.lumiwealth.com/deployment.html) and [cash accounting](https://lumibot.lumiwealth.com/cash_accounting.html)
- **Become a partner:** [Add your broker, data API, or AI tool in 30 seconds](https://botspot.trade/partners/apply?utm_source=github&utm_medium=readme&utm_campaign=partners&utm_content=readme_footer_partners) (no PR required) or see our [Partner Guide](https://lumibot.lumiwealth.com/partner_connectors.html)

<p align="center">
  <strong>🌐 Community</strong><br><br>
  <a href="https://www.reddit.com/r/BotSpotTrade/"><img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/community/reddit.svg" alt="Reddit" width="20" height="20"> Reddit Community</a>
  &nbsp;&nbsp;&nbsp;
  <a href="https://discord.gg/4R9j6T3PN8"><img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/community/discord.svg" alt="Discord" width="20" height="20"> Discord Community</a>
</p>


## Project Growth

<a href="https://www.star-history.com/?repos=Lumiwealth%2Flumibot&type=date&legend=top-left">
 <picture>
   <source media="(prefers-color-scheme: dark)" srcset="https://lumibot-star-history.lumiwealth.workers.dev/chart.svg?theme=dark&amp;v=20260802" />
   <source media="(prefers-color-scheme: light)" srcset="https://lumibot-star-history.lumiwealth.workers.dev/chart.svg?theme=light&amp;v=20260802" />
   <img alt="Live LumiBot Star History Chart" src="https://lumibot-star-history.lumiwealth.workers.dev/chart.svg?theme=light&amp;v=20260802" />
 </picture>
</a>

## AI Bootcamp

Learn to build, backtest, and deploy trading strategies using AI. Join 2,400+ traders.

<p align="center">
  <a href="https://botspot.trade/courses/ai-trading-bootcamp?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_bootcamp_image">
    <img src="https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/ai-trading/rob-bootcamp-teams.png" alt="Rob Grzesik, creator of LumiBot. Explore the AI Trading Bootcamp" width="640">
  </a>
</p>

## Contributing

We welcome contributions! Here's a video to help you get started: [Watch The Video](https://youtu.be/Huz6VxqafZs)

**Steps:**
1. Clone the repository
2. Create a new branch: `git switch -c my-feature`
3. Install dev dependencies: `pip install -r requirements_dev.txt && pip install -e .`
4. Make your changes
5. Run tests: `pytest`
6. Create a pull request

## Running Tests

```bash
pytest                          # Run all tests
pytest tests/test_asset.py      # Run a specific test file
coverage run; coverage report   # Show code coverage
```

## Remote Cache Configuration

Lumibot can mirror its local parquet caches to AWS S3. See `docs/remote_cache.md` for configuration.

## Architecture Documentation

- [Backtesting Architecture](docs/BACKTESTING_ARCHITECTURE.md) - Data flow diagrams for Yahoo, ThetaData, Polygon
- [Acceptance Backtests](docs/ACCEPTANCE_BACKTESTS.md) - End-to-end acceptance suite
- [Environment Variables](docsrc/environment_variables.rst) - All configurable env vars
- [Changelog](CHANGELOG.md) - Release notes
- [AI Assistant Guide](CLAUDE.md) - Instructions for AI coding assistants
- [Production Safety](AGENTS.md) - ThetaData and production rules

## Disclaimer

LumiBot is open-source software provided for educational and software tooling purposes only. It is not investment advice and does not constitute a recommendation to buy, sell, or hold any security, option, futures contract, currency, cryptocurrency, or other financial instrument. Lumiwealth, Inc. (sponsor of LumiBot and operator of BotSpot) is not a registered investment adviser, broker-dealer, or commodity trading advisor.

Trading involves substantial risk of loss, including the possibility of losses greater than your initial investment, and software bugs or market disruptions can lead to rapid financial losses. Backtested and historical results are hypothetical (`17 CFR 4.41`) and do not guarantee future performance. Use this software at your own risk. You are solely responsible for your trading decisions and for compliance with all applicable laws and regulations. Full [Terms of Service, Official Competition Rules, and Risk Disclosures](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_disclaimer_terms).

Affiliate disclosure: some provider links or promo codes, including ThetaData (`BotSpot10`), MarketData.app, Financial Modeling Prep (FMP), EODHD, TradingView, Tradoshi, and TradeAI News (`BOTSPOT`), may earn a referral commission that supports continued LumiBot development at no extra cost to you.

## License

LumiBot is open-source software licensed under the GNU General Public License v3.0 (GNU GPL v3), provided **"AS IS"** with no warranty of any kind, express or implied. See [LICENSE](LICENSE) for full terms.

## Contribute

See [CONTRIBUTING.md](CONTRIBUTING.md) for reproducible bugs, examples, tests, and focused pull requests. If LumiBot is useful to your work, star the repository and share an example with another developer.
