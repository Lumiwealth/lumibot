"""Fast Decision-Model TopstepX Regular Futures Bot (ES / NQ).

Uses a fast Python setup pre-filter plus LumiBot's sub-second
``self.agents.decide(...)`` interface with OpenAI ``"openai/gpt-6-luna"`` or
Google ``"google/gemini-decision-1"`` (zero output tokens) to classify intraday
E-mini S&P 500 (ES) or E-mini Nasdaq-100 (NQ) futures setups into BUY, SHORT,
HOLD, or EXIT in milliseconds without multi-turn tool loops. Skipping quiet
mid-range bars makes backtests ~10x faster while preserving strict
single-contract risk caps for TopstepX (ProjectX).
"""

from lumibot.entities import Asset
from lumibot.strategies import Strategy


class FastDecisionTopstepXFuturesBot(Strategy):
    parameters = {
        "symbol": "ES",  # Regular CME E-mini futures: "ES" ($50/pt) or "NQ" ($20/pt)
        # Decision model: "openai/gpt-6-luna" (default), "google/gemini-decision-1"
        # (sub-second, zero output tokens), or "chatgpt/gpt-6-luna" ($0 local backtest).
        "decision_model": "openai/gpt-6-luna",
        "max_contracts": 1,
        "min_conviction": 0.68,
        "min_setup_ret_pct": 0.08,  # Minimum 5-bar move (%) before waking decide()
        "cooldown_bars": 3,  # Minimum bars between consecutive decide() calls
    }

    def initialize(self):
        self.sleeptime = "5M"
        self.market = "us_futures"
        self._bar_index = 0
        self._last_decide_bar = -999

    def _plot_indicators(self, contract, sma5, sma20):
        if hasattr(self, "_chart_lines_list"):
            self.add_line("SMA5", sma5, color="blue", asset=contract)
            self.add_line("SMA20", sma20, color="orange", asset=contract)

    def _plot_marker(self, name, value, color, symbol, detail_text, contract):
        if hasattr(self, "_chart_markers_list"):
            self.add_marker(
                name, value=value, color=color, symbol=symbol, detail_text=detail_text, asset=contract
            )

    def on_trading_iteration(self):
        symbol = str(self.parameters["symbol"]).upper()
        contract = Asset(symbol, Asset.AssetType.CONT_FUTURE)
        bars = self.get_historical_prices(contract, 30, "minute")
        if bars is None or len(bars.df) < 20:
            return

        bar_idx = int(getattr(self, "_bar_index", 0)) + 1
        self._bar_index = bar_idx
        last_decide_bar = int(getattr(self, "_last_decide_bar", -999))

        df = bars.df
        close = df["close"]
        last = float(close.iloc[-1])
        sma5 = float(close.tail(5).mean())
        sma20 = float(close.tail(20).mean())
        high20 = float(df["high"].tail(20).max()) if "high" in df.columns else float(close.tail(20).max())
        low20 = float(df["low"].tail(20).min()) if "low" in df.columns else float(close.tail(20).min())
        span = max(high20 - low20, 1e-6)
        range_pos_pct = round(((last - low20) / span) * 100.0, 2)
        ret5 = round((last / float(close.iloc[-6]) - 1.0) * 100.0, 3)
        ret20 = round((last / float(close.iloc[-20]) - 1.0) * 100.0, 3)
        self._plot_indicators(contract, sma5, sma20)

        pos = self.get_position(contract)
        held_qty = int(round(float(pos.quantity))) if pos else 0
        max_contracts = max(1, int(self.parameters["max_contracts"]))

        # Fast Python pre-filter: wake decide() only on breakout/breakdown setups or exit triggers.
        min_ret = float(self.parameters.get("min_setup_ret_pct", 0.08))
        cooldown = int(self.parameters.get("cooldown_bars", 3))
        long_setup = held_qty == 0 and sma5 > sma20 and range_pos_pct >= 70.0 and ret5 >= min_ret
        short_setup = held_qty == 0 and sma5 < sma20 and range_pos_pct <= 30.0 and ret5 <= -min_ret
        exit_trigger = (
            (held_qty > 0 and (last < sma5 or ret5 <= -min_ret))
            or (held_qty < 0 and (last > sma5 or ret5 >= min_ret))
        )
        if not (long_setup or short_setup or exit_trigger) or (bar_idx - last_decide_bar) < cooldown:
            return

        self._last_decide_bar = bar_idx
        decision = self.agents.decide(
            model=self.parameters["decision_model"],
            evidence={
                "symbol": symbol,
                "contract_type": "CME_EMINI_CONT_FUTURE",
                "last_price": round(last, 2),
                "sma5": round(sma5, 2),
                "sma20": round(sma20, 2),
                "ret_5m_pct": ret5,
                "ret_20m_pct": ret20,
                "range_pos_20m_pct": range_pos_pct,
                "current_contracts": held_qty,
            },
            questions=[
                {
                    "name": "action",
                    "type": "choice",
                    "instructions": (
                        "Pick the highest-expectancy intraday futures action for the next 5 to 15 minutes."
                    ),
                    "choices": ["BUY", "SHORT", "HOLD", "EXIT"],
                },
                {
                    "name": "high_conviction",
                    "type": "predicate",
                    "instructions": (
                        "Is intraday trend alignment and range location clean enough to take or exit risk?"
                    ),
                },
                {
                    "name": "trend_strength",
                    "type": "score",
                    "instructions": "Rate intraday trend clarity from choppy to strong directional.",
                    "levels": ["choppy", "moderate", "strong"],
                },
            ],
        )

        if getattr(decision, "has_refusal", False):
            return
        action = decision.choice("action")
        conviction = float(decision.probability("high_conviction"))
        trend_score = float(decision.score("trend_strength"))
        min_conviction = float(self.parameters["min_conviction"])
        self.log_message(
            f"TopstepX Decision {symbol}: action={action} conviction={conviction:.2f} "
            f"trend={trend_score:.2f} price={last:.2f} held={held_qty}"
        )

        if action == "EXIT" and held_qty != 0:
            side = "sell" if held_qty > 0 else "buy"
            self.submit_order(self.create_order(contract, abs(held_qty), side))
            self._plot_marker("EXIT", last, "gray", "x", f"trend={trend_score:.2f}", contract)
        elif action == "BUY" and conviction >= min_conviction and trend_score >= 0.65 and held_qty == 0:
            self.submit_order(self.create_order(contract, max_contracts, "buy"))
            self._plot_marker("BUY", last, "green", "triangle-up", f"conv={conviction:.2f}", contract)
        elif action == "SHORT" and conviction >= min_conviction and trend_score >= 0.65 and held_qty == 0:
            self.submit_order(self.create_order(contract, max_contracts, "sell"))
            self._plot_marker("SHORT", last, "red", "triangle-down", f"conv={conviction:.2f}", contract)


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING
    from lumibot.entities import TradingFee

    if IS_BACKTESTING:
        from lumibot.backtesting import InteractiveBrokersRESTBacktesting

        fee = TradingFee(per_contract_fee=2.50)
        FastDecisionTopstepXFuturesBot.backtest(
            InteractiveBrokersRESTBacktesting,
            buy_trading_fees=[fee],
            sell_trading_fees=[fee],
        )
    else:
        FastDecisionTopstepXFuturesBot().run_live()
