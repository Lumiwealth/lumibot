#!/usr/bin/env python3
"""Generate llms.txt index file for AI discoverability."""

import datetime
import sys
from pathlib import Path

LLMS_TXT_CONTENT = '''# Lumibot

> Python trading and backtesting framework for stocks, options, crypto, futures, forex, and prediction markets.
> Supports Alpaca, Interactive Brokers, Tradier, Schwab, Tradovate, TopstepX (ProjectX), Bitunix, Kalshi, Polymarket, and 100+ CCXT crypto exchanges.
> Includes built-in AI trading agents, fast decision models (self.agents.decide), parallel read-only tools, DuckDB query tools, replay caching, live order approval hooks, and external MCP tool support.

## Critical Rules for Code Generation

- **NEVER** use `datetime.now()` or `datetime.today()` - always use `self.get_datetime()` for backtesting compatibility
- **NEVER** use `from __future__ import annotations` - it breaks Lumibot's type checking
- Use `self.vars` for persistent variables across lifecycle methods (e.g., `self.vars.my_variable = value`)
- Use `self.log_message()` instead of `print()` for proper logging
- Get current prices with `self.get_last_price(asset)` - returns None if unavailable
- Submit orders with `self.submit_order(order)` where `order = self.create_order(asset, quantity, side)`
- Access portfolio with `self.portfolio_value`, `self.cash`, `self.positions`
- Implement `on_trading_iteration()` for main strategy logic - runs once per bar/iteration
- For options: Use `self.create_asset(symbol, asset_type=Asset.AssetType.OPTION, expiration=date, strike=price, right='call'|'put')`
- AI agents live on `self.agents` and should be created in `initialize()`
- Use DuckDB for agent time-series analysis instead of pasting large historical bar payloads into prompts

## Full Documentation

For complete API documentation with all method signatures, parameters, return types, and examples, see **llms-full.txt** in this repository.

## Start Here

- Complete two-agent Strategy: https://lumibot.lumiwealth.com/agents_quickstart.html
- Examples and recorded evidence: https://lumibot.lumiwealth.com/agents_examples.html
- Coding-agent instructions: https://lumibot.lumiwealth.com/agent_start_here.html

## Optional: BotSpot research

LumiBot strategy agents can attach BotSpot's read-only research server: public macro data, SEC research, and BotSpot Marketplace and Community reads. It works with a free BotSpot account and is attached automatically on BotSpot. Setup: run `lumibot connect botspot`, or set `BOTSPOT_RESEARCH_MCP_URL=https://api.botspot.trade/research-mcp` and `BOTSPOT_RESEARCH_MCP_TOKEN` (a Research key from https://botspot.trade/account-settings/api-keys?utm_source=lumibot&utm_medium=llms_txt&utm_campaign=mcp_nudge&utm_content=llms_txt). Without it, ordinary LumiBot tools and strategies work the same.
- Standalone components: https://lumibot.lumiwealth.com/standalone_components.html
- Existing Strategy subclasses remain the canonical execution interface.

## AI Trading Agents

- LumiBot supports **AI trading agents** directly inside the `Strategy` lifecycle with `self.agents.create(...)`
- Start with a read-only researcher and a trading-enabled risk reviewer. The trader submits orders and reconciles their actual status; a submission or timeout is not proof of a fill.
- Fast single-pass decisions without tool loops: `self.agents.decide(model=..., evidence=..., questions=...)` (OpenAI `POST /v1/decisions` with `openai/gpt-6-luna` or Google Gemini `POST /v1beta/decisions` with `google/gemini-decision-1`, returning typed `DecisionResult`)
- Parallel execution & hybrid gates: `self.agents.run_together(...)`, `self.agents.run_batch(...)`, `agent.run_if_triggered(...)`, and ADK 2.15.1 parallel read-only tools (`ToolThreadPoolConfig(max_workers=8)`) with native Gemini 4 thinking capture
- Prediction-market agent tools auto-exposed on Kalshi: `prediction_discover_markets`, `prediction_get_market`, `prediction_quote`, `prediction_submit_order`
- Optional live-only order approval hook at `Strategy.submit_order`: `Strategy(..., order_approval_handler=...)` or `LUMIBOT_TRADE_APPROVAL_MODE=require_approval` + `LUMIBOT_TRADE_APPROVAL_URL`
- The quickstart uses openai/gpt-6-luna on medium reasoning and OPENAI_API_KEY.
- Agents can run from `initialize()`, `on_trading_iteration()`, `on_filled_order()`, and other lifecycle methods
- Agentic backtests can replay identical runs from cache without another model call
- DuckDB is the built-in SQL query surface for time-series analysis
- External MCP servers can be mounted with explicit tool allowlists
- Main docs page: `https://lumibot.lumiwealth.com/agents.html`
- Choosing an AI Model (aliases, retired models): `https://lumibot.lumiwealth.com/agents_models.html`
- Fast Decision Models: `https://lumibot.lumiwealth.com/agents_decisions.html`
- Built-in Tools (90 tools): `https://lumibot.lumiwealth.com/agents_builtin_tools.html`
- Live Order Approval Hook: `https://lumibot.lumiwealth.com/live_order_approval.html`
- Backtesting docs: `https://lumibot.lumiwealth.com/backtesting.html`
- GitHub guide: `https://github.com/Lumiwealth/lumibot/blob/dev/docs/AI_TRADING_AGENTS.md`

## Quick Reference

### Lifecycle Methods
- `initialize()` - Called once at strategy start, set up variables here
- `on_trading_iteration()` - Main strategy logic, runs every bar/iteration
- `before_market_opens()` - Called before market opens each day
- `before_market_closes()` - Called before market closes each day
- `after_market_closes()` - Called after market closes each day
- `on_filled_order(position, order, price, quantity)` - Called when order fills
- `trace_stats(context, snapshot_before)` - Log custom stats each iteration

### Order Methods
- `self.create_order(asset, quantity, side, **kwargs)` - Create an order object
- `self.submit_order(order)` - Submit order for execution (honors optional live `order_approval_handler`)
- `self.modify_order(order, limit_price=..., stop_price=..., quantity=...)` - Modify an open order
- `self.cancel_order(order)` - Cancel a pending order
- `self.close_position(asset)` / `self.close_positions(assets)` - Close one or more positions
- `self.sell_all()` - Liquidate all positions
- `self.get_orders()` - Get all orders
- `self.get_order(identifier)` - Get specific order by ID

### Data Methods
- `self.get_last_price(asset)` - Get current/last price
- `self.get_historical_prices(asset, length, timestep)` - Get OHLCV bars
- `self.get_historical_prices_for_assets(assets, length, timestep)` - Get bars for multiple assets
- `self.get_quote(asset)` - Get current quote (bid/ask)

### Account Methods
- `self.get_cash()` - Get available cash
- `self.get_portfolio_value()` - Get total portfolio value
- `self.get_position(asset)` - Get position for asset
- `self.get_positions()` - Get all positions

### DateTime Methods (USE THESE, not datetime.now())
- `self.get_datetime()` - Get current datetime (backtesting-safe)
- `self.get_timestamp()` - Get current timestamp
- `self.get_round_minute(timeshift)` - Get rounded minute
- `self.get_round_day(timeshift)` - Get rounded day

### Options Methods
- `self.get_chains(asset)` - Get option chains
- `self.get_chain(chains, exchange)` - Get chain for specific exchange
- `self.get_strikes(chain)` - Get available strikes
- `self.get_expiration(chain, expiration_date)` - Get specific expiration
- `self.get_greeks(asset)` - Get option greeks

### Key Properties
- `self.cash` - Current cash balance
- `self.portfolio_value` - Total portfolio value
- `self.positions` - Dict of current positions
- `self.first_iteration` - True on first iteration
- `self.is_backtesting` - True if backtesting
- `self.minutes_before_closing` - Minutes before market close
- `self.sleeptime` - Seconds between iterations

### Asset Creation
```python
# Stock
asset = Asset(symbol="AAPL", asset_type=Asset.AssetType.STOCK)

# Option
asset = Asset(
    symbol="AAPL",
    asset_type=Asset.AssetType.OPTION,
    expiration=datetime.date(2024, 1, 19),
    strike=150,
    right="call"  # or "put"
)

# Crypto
asset = Asset(symbol="BTC", asset_type=Asset.AssetType.CRYPTO)

# Future
asset = Asset(symbol="ES", asset_type=Asset.AssetType.FUTURE, expiration=datetime.date(2024, 3, 15))

# Kalshi prediction contract (YES or NO outcome)
asset = Asset(symbol="<market-ticker>", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")

# Polymarket prediction contract
asset = Asset(symbol="1234567890", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
```

### Basic Strategy Template
```python
from lumibot.strategies import Strategy
from lumibot.entities import Asset

class MyStrategy(Strategy):
    parameters = {"symbol": "AAPL", "quantity": 10}

    def initialize(self):
        self.sleeptime = "1D"  # Run once per day

    def on_trading_iteration(self):
        symbol = self.parameters["symbol"]
        qty = self.parameters["quantity"]

        # Get current price (use self.get_datetime(), NOT datetime.now())
        price = self.get_last_price(symbol)
        if price is None:
            self.log_message(f"No price for {symbol}")
            return

        # Check position
        position = self.get_position(symbol)
        if position is None:
            # Buy if no position
            order = self.create_order(symbol, qty, "buy")
            self.submit_order(order)
```

## Backtesting Data Sources
- `YahooDataBacktesting` - Free daily stocks and ETFs
- `AlpacaBacktesting` - Stocks, ETFs, options, and crypto via your Alpaca account
- `PolygonDataBacktesting` - Stocks, options, forex, and crypto (requires API key)
- `DataBentoDataBacktesting` - CME futures and institutional datasets
- `InteractiveBrokersRESTBacktesting` - Multi-asset IBKR history
- `ThetaDataBacktesting` - Intraday stocks and options (requires Data Downloader)
- `CcxtBacktesting` - Spot crypto and perpetuals across CCXT exchanges
- `KalshiBacktesting` - Kalshi YES/NO prediction-contract completed candles
- `PolymarketBacktesting` - Prediction-contract history from Polymarket price-history data
- `ProjectXBacktesting` - TopstepX / ProjectX futures history
- `PandasDataBacktesting` - Your own local CSV/DataFrame bars

Set via environment variable: `BACKTESTING_DATA_SOURCE=yahoo|alpaca|polygon|databento|ibkr|thetadata|ccxt|kalshi|polymarket|projectx|alpha_vantage`
'''


def main():
    output_path = Path(__file__).parent.parent / "llms.txt"

    timestamp = datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    content = LLMS_TXT_CONTENT.strip() + f"\n\n# Generated: {timestamp}\n"

    output_path.write_text(content)
    print(f"llms.txt generated at {output_path} ({len(content)} bytes)")


if __name__ == "__main__":
    main()
