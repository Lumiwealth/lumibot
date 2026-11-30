"""Kalshi AI Prediction Market Bot (24/7).

Compares live news and public data against Kalshi implied YES/NO probabilities
using LumiBot's built-in prediction-market capabilities, and places small,
risk-capped bets on mispriced event contracts around the clock.
"""

from lumibot.strategies import Strategy


class KalshiAIPredictionBot(Strategy):
    parameters = {
        "model": "openai/gpt-6-luna",
        "max_bet_usd": 10.0,
        "max_open_markets": 3,
    }

    def initialize(self):
        self.sleeptime = "30M"
        self.market = "24/7"
        model = self.parameters["model"]
        self.agents.create(
            name="researcher",
            model=model,
            allow_trading=False,
            allow_network=True,
            system_prompt=(
                "Discover liquid, open Kalshi prediction markets, focusing on near-term macro, "
                "Federal Reserve, weather, finance, or sports events with tight spreads and clear "
                "resolution rules. Compare each market's implied YES and NO probability against "
                "current news and public data available by today. Return the top 1 to 3 mispriced "
                "markets with exact ticker, side (YES or NO), current price, estimated true "
                "probability, edge percentage, and a two-sentence thesis. Do not trade."
            ),
        )
        self.agents.create(
            name="trader",
            model=model,
            allow_trading=True,
            system_prompt=(
                "Execute disciplined, risk-capped prediction-market trades on Kalshi using live "
                "contract quotes. Spend at most max_bet_usd per market and hold at most "
                "max_open_markets concurrent positions. Only buy contracts where the quoted ask "
                "offers a clear positive edge of at least 8 percentage points over estimated "
                "probability, and never exceed available cash. Take profits or exit if an "
                "existing position's edge disappears."
            ),
        )

    def on_trading_iteration(self):
        research = self.agents["researcher"].run(
            task_prompt="Find the best mispriced open Kalshi prediction markets right now.",
            context={
                "previous_notes": self.vars.get("last_notes", "none yet"),
                "max_open_markets": self.parameters["max_open_markets"],
            },
        )
        self.vars.set("last_notes", research.summary)
        self.agents["trader"].run(
            task_prompt="Review live quotes and place risk-capped Kalshi orders for the best edges.",
            context={
                "research": research.summary,
                "max_bet_usd": self.parameters["max_bet_usd"],
                "max_open_markets": self.parameters["max_open_markets"],
            },
        )


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import KalshiBacktesting

        KalshiAIPredictionBot.backtest(KalshiBacktesting)
    else:
        KalshiAIPredictionBot().run_live()
