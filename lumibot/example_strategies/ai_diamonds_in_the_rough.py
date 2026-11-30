"""Diamonds in the Rough (AI Turnaround Strategy).

Open-ended AI turnaround discovery across the entire US stock market with zero
hardcoded tickers. A research agent scans the public US equity universe for
beaten-down businesses with fresh turnaround catalysts and early rebound
momentum, and a trading agent builds a diversified 5 to 10 stock portfolio
capped at 20% per position.
"""

from lumibot.strategies import Strategy


class DiamondsInTheRoughStrategy(Strategy):
    parameters = {
        "model": "openai/gpt-6-luna",
        "max_positions": 10,
    }

    def initialize(self):
        self.sleeptime = "1D"
        model = self.parameters["model"]
        self.agents.create(
            name="researcher",
            model=model,
            allow_trading=False,
            allow_network=True,
            system_prompt=(
                "Search across the entire US stock market for beaten-down public companies that "
                "have fallen sharply from their 52-week highs and are now showing a real turnaround "
                "catalyst and early upward momentum. Do not limit yourself to a fixed watchlist. "
                "Review recent SEC filings, income statements, balance sheets, earnings news, and "
                "any insider, institutional, or politician buying to separate genuine comebacks "
                "(intact business, improving revenue or margins, solid balance sheet, real catalyst) "
                "from distressed falling knives. Recommend 5 to 10 genuinely diversified US "
                "turnaround stocks spread across multiple sectors, with no single stock above a "
                "20% target weight, plus clear exit triggers for each pick and any current "
                "holdings. Use only information available by today. Do not trade."
            ),
        )
        self.agents.create(
            name="trader",
            model=model,
            allow_trading=True,
            system_prompt=(
                "Build and manage a diversified portfolio of 5 to 10 turnaround stocks from the "
                "research report, capped at max_positions total holdings. Deploy about 95% of "
                "account equity across the approved picks with at most 20% in any single stock, "
                "leaving about a 5% cash buffer. Size orders from current market prices, sell "
                "positions whose catalyst fails or exit trigger hits before buying replacements, "
                "leave holdings alone when within 2 percentage points of target weight, never "
                "short, and never spend more cash than available."
            ),
        )

    def on_trading_iteration(self):
        research = self.agents["researcher"].run(
            task_prompt=(
                "Discover the best US stock turnaround candidates across the market today and "
                "review any current holdings."
            ),
            context={
                "previous_notes": self.vars.get("last_notes", "none yet"),
                "max_positions": self.parameters["max_positions"],
            },
        )
        self.vars.set("last_notes", research.summary)
        self.agents["trader"].run(
            task_prompt="Rebalance the turnaround portfolio based on the research report.",
            context={
                "research": research.summary,
                "max_positions": self.parameters["max_positions"],
            },
        )


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import YahooDataBacktesting

        DiamondsInTheRoughStrategy.backtest(YahooDataBacktesting)
    else:
        DiamondsInTheRoughStrategy().run_live()
