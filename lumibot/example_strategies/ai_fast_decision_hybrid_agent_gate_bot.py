"""Hybrid Two-Tier AI Bot: Fast Decision Gate + Full Research and Trading Team.

Shows both kinds of LumiBot AI working together:
1. Python pre-filters quiet noise bars in microseconds.
2. ``self.agents.decide(...)`` screens candidate bars in milliseconds as a low-cost
   regime-shift gate.
3. Only high-conviction alerts wake the full multi-turn ``analyst`` and ``trader``
   agents (``.run()``) for deep research, risk review, and broker execution.
"""

from lumibot.entities import Asset
from lumibot.strategies import Strategy


class FastDecisionHybridAgentGateBot(Strategy):
    parameters = {
        "symbol": "SPY",
        # Fast gate: "openai/gpt-6-luna" (default), "google/gemini-decision-1" (sub-second),
        # or "chatgpt/gpt-6-luna" ($0 local backtesting).
        "decision_model": "openai/gpt-6-luna",
        "agent_model": "openai/gpt-6-luna",  # Full multi-turn model for analyst + trader
        "max_position_pct": 25,
        "wake_threshold_prob": 0.68,
        "wake_threshold_score": 1.1,
        "min_move_pct": 0.35,
    }

    def initialize(self):
        self.sleeptime = "1D"
        self.agents.create(
            name="analyst",
            default_model=self.parameters["agent_model"],
            reasoning_effort="medium",
            allow_trading=False,
            system_prompt=(
                "You are a senior equity analyst woken only when a fast decision gate flags a "
                "regime shift. Inspect completed bars, indicators, and market context for the "
                "symbol and return a concise thesis with supporting and contradicting evidence. Do not trade."
            ),
        )
        self.agents.create(
            name="trader",
            default_model=self.parameters["agent_model"],
            reasoning_effort="medium",
            allow_trading=True,
            system_prompt=(
                "You are the sole risk reviewer and trading agent. Combine the fast decision_gate "
                "verdict with the analyst research brief, verify positions and quotes, and allocate "
                "up to max_position_pct percent of portfolio value when constructive, or reduce/close "
                "when defensive. Never exceed risk limits."
            ),
        )

    def on_trading_iteration(self):
        symbol = str(self.parameters["symbol"]).upper()
        asset = Asset(symbol, Asset.AssetType.STOCK)
        bars = self.get_historical_prices(asset, 30, "day")
        if bars is None or len(bars.df) < 22:
            return

        close = bars.df["close"]
        last = float(close.iloc[-1])
        ema9_s, ema21_s = close.ewm(span=9, adjust=False).mean(), close.ewm(span=21, adjust=False).mean()
        ema9, ema21 = float(ema9_s.iloc[-1]), float(ema21_s.iloc[-1])
        ema_cross = (float(ema9_s.iloc[-2]) <= float(ema21_s.iloc[-2]) and ema9 > ema21) or (float(ema9_s.iloc[-2]) >= float(ema21_s.iloc[-2]) and ema9 < ema21)
        ret5 = round((last / float(close.iloc[-6]) - 1.0) * 100.0, 2)
        ret20 = round((last / float(close.iloc[-20]) - 1.0) * 100.0, 2)
        if hasattr(self, "_chart_lines_list"):
            self.add_line("EMA9", ema9, color="blue", asset=asset)
            self.add_line("EMA21", ema21, color="orange", asset=asset)

        # Tier 1: Zero-cost Python pre-filter skips quiet noise bars.
        if not ema_cross and abs(ret5) < float(self.parameters["min_move_pct"]):
            return

        pos = self.get_position(asset)
        snapshot = {"as_of": self.get_datetime().isoformat(), "symbol": symbol, "last_close": round(last, 2), "ema9": round(ema9, 2), "ema21": round(ema21, 2), "ema_cross": ema_cross, "ret_5d_pct": ret5, "ret_20d_pct": ret20, "current_shares": int(round(float(pos.quantity))) if pos else 0}

        # Tier 2: Sub-second Fast Decision Gate screens whether deep research is warranted.
        gate = self.agents.decide(
            model=self.parameters["decision_model"],
            evidence=snapshot,
            questions=[
                {"name": "route", "type": "choice", "instructions": "Escalate to the full AI team or stay quiet?", "choices": ["ESCALATE_LONG", "ESCALATE_DEFENSIVE", "STAY_QUIET"]},
                {"name": "regime_shift", "type": "predicate", "instructions": "Has a meaningful trend or volatility shift occurred?"},
                {"name": "urgency", "type": "score", "instructions": "Rate escalation urgency.", "levels": ["low", "elevated", "high"]},
            ],
        )
        if getattr(gate, "has_refusal", False):
            return
        route, shift_prob, urgency = gate.choice("route"), float(gate.probability("regime_shift")), float(gate.score("urgency"))
        self.log_message(f"Hybrid Gate {symbol}: route={route} shift_prob={shift_prob:.2f} urgency={urgency:.2f}")
        if route == "STAY_QUIET" or shift_prob < float(self.parameters["wake_threshold_prob"]) or urgency < float(self.parameters["wake_threshold_score"]):
            return

        # Tier 3: Wake the full multi-turn Analyst + Trader team only on high-conviction alerts.
        if hasattr(self, "_chart_markers_list"):
            self.add_marker("Wake Team", value=last, color="purple", symbol="star", detail_text=f"{route} u={urgency:.2f}", asset=asset)
        gate_context = {**snapshot, "max_position_pct": self.parameters["max_position_pct"], "decision_gate": {"route": route, "regime_shift_prob": shift_prob, "urgency_score": urgency}}
        research = self.agents["analyst"].run(task_prompt="Investigate the flagged regime shift and return an evidence brief.", context=gate_context)
        self.agents["trader"].run(task_prompt="Review the gate alert and analyst brief, then execute or hold.", context={**gate_context, "analyst_brief": research.summary})


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import YahooDataBacktesting

        FastDecisionHybridAgentGateBot.backtest(YahooDataBacktesting)
    else:
        FastDecisionHybridAgentGateBot().run_live()
