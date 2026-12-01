"""Weekly Investor Sentiment & Top-Investor Views AI Trading Bot.

Once a week, a research agent scans broad investor sentiment across financial
news, web interviews, shareholder letters, and YouTube/social trends covering
prominent investors (Ray Dalio, Bill Ackman, Stan Druckenmiller, Chris Camillo,
Peter Thiel, Paul Tudor Jones, David Einhorn, Howard Marks, Warren Buffett, and
David Tepper). An optional vidIQ MCP plug-in (``use_vidiq_mcp=True``) adds
deeper YouTube search and transcript lookups. A trading agent then mirrors the
highest-conviction ideas across 4 to 8 diversified stocks or ETFs.
"""

from lumibot.components.agents import MCPServer
from lumibot.strategies import Strategy


class WeeklyInvestorViewsVidIQStrategy(Strategy):
    parameters = {
        "model": "openai/gpt-6-luna",
        "use_vidiq_mcp": False,
    }

    def initialize(self):
        self.sleeptime = "1D"
        model = self.parameters["model"]
        mcp_servers = []
        if self.parameters.get("use_vidiq_mcp"):
            mcp_servers.append(
                MCPServer(
                    name="vidiq",
                    transport="streamable_http",
                    url="https://mcp.vidiq.com/mcp",
                    auth_token_env="VIDIQ_API_KEY",
                    exposed_tools=["vidiq_balance", "vidiq_youtube_search", "vidiq_video_transcript"],
                )
            )
        self.agents.create(
            name="researcher",
            model=model,
            allow_trading=False,
            allow_network=True,
            mcp_servers=mcp_servers,
            system_prompt=(
                "Research weekly investor sentiment from the last 30 days (published before today) "
                "across financial news, web articles, investor letters, podcasts, and YouTube or "
                "social trends featuring top investors: Ray Dalio, Bill Ackman, Stan Druckenmiller, "
                "Chris Camillo, Peter Thiel, Paul Tudor Jones, David Einhorn, Howard Marks, Warren "
                "Buffett, and David Tepper. When optional vidIQ YouTube access is connected, use it "
                "for recent interview transcripts too. Return 4 to 8 diversified stock or ETF ideas "
                "with who said it, the publication date, the sentiment direction, and the thesis. "
                "Use only sources published before today. Do not trade."
            ),
        )
        self.agents.create(
            name="trader",
            model=model,
            allow_trading=True,
            system_prompt=(
                "Build a diversified portfolio mirroring the highest-conviction investable ideas "
                "from the weekly investor sentiment research (stocks, ETFs, or leveraged ETFs only "
                "when an investor explicitly favors that exposure). Invest about 95% of available "
                "equity across 4 to 8 holdings with at most 25% per ticker, selling outdated "
                "holdings first when weekly views shift. Size orders from current market prices, "
                "never short, and never exceed available cash."
            ),
        )

    def on_trading_iteration(self):
        now = self.get_datetime()
        week_key = f"{now.isocalendar().year}-W{now.isocalendar().week:02d}"
        if self.vars.get("last_week_key") == week_key:
            return
        # Run on Mondays, or immediately on first launch before any weekly rebalance has run.
        if now.weekday() != 0 and self.vars.get("last_week_key") is not None:
            return
        research = self.agents["researcher"].run(
            task_prompt="Research weekly investor sentiment across web, news, and YouTube or social trends.",
            context={"previous_research": self.vars.get("last_research", "none yet")},
        )
        self.vars.set("last_research", research.summary)
        self.agents["trader"].run(
            task_prompt="Rebalance the portfolio to mirror this week's top investor sentiment ideas.",
            context={"research": research.summary},
        )
        self.vars.set("last_week_key", week_key)


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import YahooDataBacktesting

        WeeklyInvestorViewsVidIQStrategy.backtest(YahooDataBacktesting)
    else:
        WeeklyInvestorViewsVidIQStrategy().run_live()
