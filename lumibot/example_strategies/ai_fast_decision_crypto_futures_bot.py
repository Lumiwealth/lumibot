"""Fast Decision-Model 24/7 Crypto and Futures Bot.

Uses LumiBot's low-latency self.agents.decide(...) interface with OpenAI
"openai/gpt-6-luna" or Google "google/gemini-decision-1" to classify real-time
momentum and volatility into BUY, HOLD, or EXIT in milliseconds without
multi-turn loops. Trades 24/7 on Alpaca Crypto (BTC/USD) or US futures
sessions on TopstepX (MNQ).
"""

from lumibot.entities import Asset
from lumibot.strategies import Strategy


class FastDecisionCryptoFuturesBot(Strategy):
    parameters = {
        "symbol": "BTC",
        "asset_type": "crypto",  # "crypto" (Alpaca 24/7) or "cont_future" (TopstepX MNQ)
        "decision_model": "openai/gpt-6-luna",  # or "google/gemini-decision-1"
        "allocation_pct": 0.25,
    }

    def initialize(self):
        self.sleeptime = "5M"
        self.market = "24/7" if self.parameters["asset_type"] == "crypto" else "us_futures"

    def _target_asset(self):
        if self.parameters["asset_type"] == "cont_future":
            return Asset(self.parameters["symbol"], Asset.AssetType.CONT_FUTURE)
        return Asset(self.parameters["symbol"], Asset.AssetType.CRYPTO)

    def on_trading_iteration(self):
        asset = self._target_asset()
        quote = Asset("USD", Asset.AssetType.FOREX)
        bars = self.get_historical_prices(asset, 30, "minute", quote=quote)
        if bars is None or len(bars.df) < 20:
            return
        close = bars.df["close"]
        last = float(close.iloc[-1])
        sma5 = float(close.tail(5).mean())
        sma20 = float(close.tail(20).mean())
        ret5 = round((last / float(close.iloc[-6]) - 1.0) * 100.0, 3)
        ret20 = round((last / float(close.iloc[-20]) - 1.0) * 100.0, 3)
        pos = self.get_position(asset)
        held_qty = float(pos.quantity) if pos else 0.0

        decision = self.agents.decide(
            model=self.parameters["decision_model"],
            evidence={
                "symbol": asset.symbol,
                "price": round(last, 2),
                "sma5": round(sma5, 2),
                "sma20": round(sma20, 2),
                "ret_5m_pct": ret5,
                "ret_20m_pct": ret20,
                "currently_long": held_qty > 0,
            },
            questions=[
                {
                    "name": "action",
                    "type": "choice",
                    "instructions": "Pick the highest-expectancy action for the next 5 to 15 minutes.",
                    "choices": ["BUY", "HOLD", "EXIT"],
                },
                {
                    "name": "high_conviction",
                    "type": "predicate",
                    "instructions": "Is there a clean, high-conviction short-term edge supporting the chosen action?",
                },
            ],
        )
        action = decision.choice("action")
        conviction = float(decision.probability("high_conviction"))
        self.log_message(
            f"Decision {asset.symbol}: action={action} conviction={conviction:.2f} price={last:.2f}"
        )

        if action == "BUY" and conviction >= 0.65 and held_qty <= 0:
            if asset.asset_type == Asset.AssetType.CONT_FUTURE:
                self.submit_order(self.create_order(asset, 1, "buy"))
            else:
                qty = round((self.cash * float(self.parameters["allocation_pct"])) / last, 5)
                if qty > 0:
                    self.submit_order(self.create_order(asset, qty, "buy", quote=quote))
        elif action == "EXIT" and held_qty > 0:
            self.submit_order(self.create_order(asset, held_qty, "sell", quote=quote))


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING
    from lumibot.entities import TradingFee

    quote_asset = Asset("USD", Asset.AssetType.FOREX)
    if IS_BACKTESTING:
        from lumibot.backtesting import AlpacaBacktesting

        fee = TradingFee(percent_fee=0.001)
        FastDecisionCryptoFuturesBot.backtest(
            AlpacaBacktesting,
            buy_trading_fees=[fee],
            sell_trading_fees=[fee],
            quote_asset=quote_asset,
        )
    else:
        FastDecisionCryptoFuturesBot(quote_asset=quote_asset).run_live()
