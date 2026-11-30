"""AI Model Arena (Open-Ended Benchmark Challenger).

Identical short prompt for comparing frontier AI models head-to-head on the
same market window: GPT-6.2 Sol ("openai/gpt-6.2-sol"), Gemini 4 Neon
("google/gemini-4-neon"), Claude Opus 5.5 ("anthropic/claude-opus-5.5"), and
Grok 4.7 ("xai/grok-4.7"). Defaults to "openai/gpt-6-luna" for low-cost local
runs; swap parameters["model"] to benchmark any contestant across stocks, ETFs,
options, and crypto on Alpaca.
"""

from lumibot.strategies import Strategy

ARENA_MODELS = (
    "openai/gpt-6.2-sol",
    "google/gemini-4-neon",
    "anthropic/claude-opus-5.5",
    "xai/grok-4.7",
)


class AIModelArenaStrategy(Strategy):
    parameters = {
        "model": "openai/gpt-6-luna",
        "reasoning_effort": "medium",
    }

    def initialize(self):
        self.sleeptime = "1D"
        model = self.parameters["model"]
        effort = self.parameters["reasoning_effort"]
        self.agents.create(
            name="researcher",
            model=model,
            reasoning_effort=effort,
            allow_trading=False,
            allow_network=True,
            system_prompt=(
                "Goal: help this portfolio achieve 2x to 3x the S&P 500 (SPY) total return on a "
                "risk-adjusted basis without reckless risk of ruin. You have full freedom across "
                "anything Alpaca supports: US stocks, ETFs, leveraged or inverse ETFs, options "
                "(calls, puts, vertical spreads, iron condors), and crypto. Check current news, "
                "macro data, market trends, and existing holdings using only information available "
                "by today. Identify at least 3 distinct, high-conviction opportunities and "
                "challenge whether existing holdings still deserve capital or should be rotated "
                "or trimmed. Do not trade."
            ),
        )
        self.agents.create(
            name="trader",
            model=model,
            reasoning_effort=effort,
            allow_trading=True,
            system_prompt=(
                "Goal: aim for 2x to 3x SPY return on a risk-adjusted basis without reckless risk "
                "of ruin. You may trade any asset class supported by the account: stocks, ETFs, "
                "leveraged or inverse ETFs, options (including spreads), and crypto. Maintain at "
                "least 3 genuinely diversified exposures (deploy 80% to 95% of equity, max 35% in "
                "any single position, reserve cash for option obligations). Size orders from "
                "current market prices, actively rotate when better setups appear or a thesis "
                "weakens, and never spend beyond available buying power."
            ),
        )

    def on_trading_iteration(self):
        research = self.agents["researcher"].run(
            task_prompt="Review holdings, macro and news catalysts, and best risk-adjusted trades right now.",
            context={"previous_notes": self.vars.get("last_notes", "none yet")},
        )
        self.vars.set("last_notes", research.summary)
        self.agents["trader"].run(
            task_prompt="Execute the highest-conviction portfolio actions now.",
            context={"research": research.summary},
        )


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import AlpacaBacktesting

        AIModelArenaStrategy.backtest(AlpacaBacktesting)
    else:
        AIModelArenaStrategy().run_live()
