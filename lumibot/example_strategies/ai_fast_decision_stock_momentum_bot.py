"""Fast Decision Stock and ETF Momentum Bot (SPY / QQQ).

Uses Python EMA 9/21, RSI 14, and breakout/pullback pre-filters to skip quiet
bars, calls ``self.agents.decide(...)`` only on candidate setups, scales size
by the rubric ``score``, and protects positions with stop-loss and take-profit.
"""

from lumibot.entities import Asset
from lumibot.strategies import Strategy


class FastDecisionStockMomentumBot(Strategy):
    parameters = {
        "symbol": "SPY",  # Works on SPY, QQQ, or any liquid stock/ETF
        # "openai/gpt-6-luna" (default), "google/gemini-decision-1" (sub-second, 0 output tokens),
        # or "chatgpt/gpt-6-luna" ($0 local backtesting).
        "decision_model": "openai/gpt-6-luna",
        "timeframe": "day",  # "day" for Yahoo daily backtests, or "minute" with sleeptime="15M"
        "max_allocation_pct": 0.90,
        "min_conviction": 0.62,
        "stop_loss_pct": 0.03,
        "take_profit_pct": 0.06,
        "cooldown_bars": 2,
    }

    def initialize(self):
        self.sleeptime = "1D" if self.parameters["timeframe"] == "day" else "15M"
        self._bar_index, self._last_decide_bar, self._entry_price = 0, -999, None

    def _compute_rsi(self, close, period=14):
        delta = close.diff()
        gain = delta.clip(lower=0.0).rolling(period).mean().iloc[-1]
        loss = (-delta.clip(upper=0.0)).rolling(period).mean().iloc[-1]
        if loss <= 1e-9:
            return 100.0 if gain > 0 else 50.0
        return round(100.0 - (100.0 / (1.0 + float(gain) / float(loss))), 2)

    def on_trading_iteration(self):
        symbol = str(self.parameters["symbol"]).upper()
        asset = Asset(symbol, Asset.AssetType.STOCK)
        bars = self.get_historical_prices(asset, 40, str(self.parameters.get("timeframe", "day")))
        if bars is None or len(bars.df) < 25:
            return

        bar_idx = int(getattr(self, "_bar_index", 0)) + 1
        self._bar_index = bar_idx
        close = bars.df["close"]
        last = float(close.iloc[-1])
        ema9 = float(close.ewm(span=9, adjust=False).mean().iloc[-1])
        ema21 = float(close.ewm(span=21, adjust=False).mean().iloc[-1])
        rsi14 = self._compute_rsi(close, 14)
        ret5 = round((last / float(close.iloc[-6]) - 1.0) * 100.0, 2)
        breakout = last >= float(close.iloc[-11:-1].max()) * 0.998
        pullback_bounce = ema9 > ema21 and float(close.iloc[-2]) <= ema9 * 1.005 and last > float(close.iloc[-2])

        if hasattr(self, "_chart_lines_list"):
            self.add_line("EMA9", ema9, color="blue", asset=asset)
            self.add_line("EMA21", ema21, color="orange", asset=asset)

        pos = self.get_position(asset)
        held_qty = int(round(float(pos.quantity))) if pos else 0
        entry_price = getattr(self, "_entry_price", None)
        if held_qty > 0 and entry_price:
            pnl_pct = (last / entry_price) - 1.0
            if pnl_pct <= -float(self.parameters["stop_loss_pct"]) or pnl_pct >= float(self.parameters["take_profit_pct"]):
                tag = "STOP" if pnl_pct < 0 else "TARGET"
                self.submit_order(self.create_order(asset, held_qty, "sell"))
                self._entry_price = None
                if hasattr(self, "_chart_markers_list"):
                    self.add_marker(tag, value=last, color="red" if tag == "STOP" else "green", symbol="x", asset=asset)
                return

        # Fast Python pre-filter: invoke decide() only on candidate setups or trend fades.
        entry_setup = held_qty == 0 and ema9 > ema21 and (breakout or pullback_bounce) and 40.0 <= rsi14 <= 75.0
        exit_setup = held_qty > 0 and (last < ema9 or rsi14 >= 74.0)
        if not (entry_setup or exit_setup) or (bar_idx - int(getattr(self, "_last_decide_bar", -999))) < int(self.parameters.get("cooldown_bars", 2)):
            return

        self._last_decide_bar = bar_idx
        decision = self.agents.decide(
            model=self.parameters["decision_model"],
            evidence={"symbol": symbol, "last_close": round(last, 2), "ema9": round(ema9, 2), "ema21": round(ema21, 2), "rsi14": rsi14, "ret_5bar_pct": ret5, "breakout": breakout, "pullback_bounce": pullback_bounce, "currently_long": held_qty > 0},
            questions=[
                {"name": "action", "type": "choice", "instructions": "Pick the best action now.", "choices": ["BUY", "HOLD", "EXIT"]},
                {"name": "setup_valid", "type": "predicate", "instructions": "Is momentum alignment clean enough to act?"},
                {"name": "conviction", "type": "score", "instructions": "Score setup quality.", "levels": ["weak", "moderate", "strong"]},
            ],
        )
        if getattr(decision, "has_refusal", False):
            return
        action, prob, score = decision.choice("action"), float(decision.probability("setup_valid")), float(decision.score("conviction"))
        self.log_message(f"Momentum Decision {symbol}: action={action} prob={prob:.2f} score={score:.2f} price={last:.2f}")

        if action == "BUY" and held_qty == 0 and prob >= float(self.parameters["min_conviction"]) and score >= 0.8:
            size_factor = 1.0 if score >= 1.3 else 0.5
            qty = int((self.cash * float(self.parameters["max_allocation_pct"]) * size_factor) // last)
            if qty > 0:
                self.submit_order(self.create_order(asset, qty, "buy"))
                self._entry_price = last
                if hasattr(self, "_chart_markers_list"):
                    self.add_marker("BUY", value=last, color="green", symbol="triangle-up", detail_text=f"score={score:.2f}", asset=asset)
        elif action == "EXIT" and held_qty > 0:
            self.submit_order(self.create_order(asset, held_qty, "sell"))
            self._entry_price = None
            if hasattr(self, "_chart_markers_list"):
                self.add_marker("EXIT", value=last, color="red", symbol="triangle-down", detail_text=f"prob={prob:.2f}", asset=asset)


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import YahooDataBacktesting

        FastDecisionStockMomentumBot.backtest(YahooDataBacktesting)
    else:
        FastDecisionStockMomentumBot().run_live()
