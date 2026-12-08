"""Fast Decision Kalshi Prediction Market Bot (24/7).

Compares Kalshi event contract implied YES probabilities against single-pass
``self.agents.decide(...)`` answers (``predicate`` true probability, ``score``
resolution clarity, and ``choice`` action) without multi-turn loops. Reads the
YES quote once per contract (deriving NO odds to stay well under Kalshi rate
limits) and wakes ``decide()`` only when odds move or cooldown elapses.
"""

from lumibot.entities import Asset
from lumibot.strategies import Strategy


class FastDecisionKalshiPredictionMarketBot(Strategy):
    parameters = {
        "tickers": [],  # Explicit Kalshi tickers, or empty to discover from focused series_tickers
        "series_tickers": ["KXFEDDECISION", "KXAAAGASW"],  # Keep focused (2-3 liquid series) to avoid 429s
        "max_markets": 3,
        # "openai/gpt-6-luna" (default), "google/gemini-decision-1" (sub-second, 0 output tokens),
        # or "chatgpt/gpt-6-luna" ($0 local backtesting).
        "decision_model": "openai/gpt-6-luna",
        "max_bet_usd": 25.0,
        "min_edge": 0.08,  # Minimum |model_prob - implied_prob| to trade
        "min_clarity": 1.2,  # Minimum resolution_clarity score (0..2 rubric)
        "min_odds_move": 0.04,  # Implied prob shift that wakes decide() early
        "cooldown_bars": 4,  # Bars before re-evaluating flat odds
    }

    def initialize(self):
        self.sleeptime = "30M"
        self.set_market("24/7")
        self._bar_index, self._last_eval = 0, {}

    def _data_source(self):
        return getattr(self, "data_source", None) or getattr(getattr(self, "broker", None), "data_source", None)

    def _active_tickers(self, ds):
        tickers = [str(t) for t in (self.parameters.get("tickers") or []) if t]
        if tickers or ds is None or not hasattr(ds, "search_markets"):
            return tickers
        cap = min(int(self.parameters["max_markets"]), 4)
        for series in list(self.parameters.get("series_tickers") or [])[:3]:
            if len(tickers) >= cap:
                break
            rows = ds.search_markets(series_ticker=series, limit=cap - len(tickers))
            tickers.extend(str(r["ticker"]) for r in (rows or []) if isinstance(r, dict) and r.get("ticker"))
        return tickers[:cap]

    def on_trading_iteration(self):
        ds = self._data_source()
        bar_idx = int(getattr(self, "_bar_index", 0)) + 1
        self._bar_index = bar_idx
        last_eval = getattr(self, "_last_eval", None) or {}
        self._last_eval = last_eval
        for ticker in self._active_tickers(ds)[: int(self.parameters["max_markets"])]:
            yes_asset = Asset(ticker, asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
            no_asset = Asset(ticker, asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
            if self.get_position(yes_asset) or self.get_position(no_asset):
                continue
            # Read YES quote once per contract and derive NO odds without double-fetching.
            yes_q = self.get_quote(yes_asset)
            yes_ask = getattr(yes_q, "ask", None) or getattr(yes_q, "price", None)
            yes_bid = getattr(yes_q, "bid", None)
            implied_yes = (float(yes_bid) + float(yes_ask)) / 2.0 if (yes_bid and yes_ask) else (float(yes_ask) if yes_ask else None)
            if implied_yes is None or not (0.05 < implied_yes < 0.95):
                continue
            no_ask_est = round(1.0 - float(yes_bid), 4) if yes_bid else round(1.0 - implied_yes, 4)
            if hasattr(self, "_chart_lines_list"):
                self.add_line("Implied YES Prob", implied_yes, color="blue", asset=yes_asset)
            prev = last_eval.get(ticker)
            if prev is not None and abs(implied_yes - prev["implied"]) < float(self.parameters["min_odds_move"]) and (bar_idx - prev["bar"]) < int(self.parameters["cooldown_bars"]):
                continue
            last_eval[ticker] = {"bar": bar_idx, "implied": implied_yes}
            meta = ds.get_market_metadata(yes_asset) if ds and hasattr(ds, "get_market_metadata") else {}
            decision = self.agents.decide(
                model=self.parameters["decision_model"],
                evidence={"as_of": self.get_datetime().isoformat(), "ticker": ticker, "title": str(meta.get("title") or ticker), "rules": str(meta.get("rules_primary") or "")[:280], "close_time": str(meta.get("close_time") or ""), "implied_yes_prob": round(implied_yes, 4), "yes_ask": round(float(yes_ask), 4) if yes_ask else None, "no_ask_est": no_ask_est},
                questions=[
                    {"name": "yes_true_prob", "type": "predicate", "instructions": "Estimate the true probability this Kalshi event resolves YES."},
                    {"name": "resolution_clarity", "type": "score", "instructions": "Rate how clear and unambiguous the resolution rules are.", "levels": ["unclear", "moderate", "clear"]},
                    {"name": "action", "type": "choice", "instructions": "Choose BUY_YES, BUY_NO, or SKIP based on edge over implied odds.", "choices": ["BUY_YES", "BUY_NO", "SKIP"]},
                ],
            )
            if getattr(decision, "has_refusal", False):
                continue
            model_prob, clarity, action = float(decision.probability("yes_true_prob")), float(decision.score("resolution_clarity")), decision.choice("action")
            edge = model_prob - implied_yes
            if hasattr(self, "_chart_lines_list"):
                self.add_line("Model YES Prob", model_prob, color="green", asset=yes_asset)
            self.log_message(f"Kalshi Decision {ticker}: action={action} implied={implied_yes:.2f} model={model_prob:.2f} edge={edge:+.2f} clarity={clarity:.2f}")
            min_edge = float(self.parameters["min_edge"])
            if abs(edge) < min_edge or clarity < float(self.parameters["min_clarity"]) or action == "SKIP":
                continue
            if action == "BUY_YES" and edge >= min_edge and yes_ask and 0.05 < float(yes_ask) < 0.95:
                contract, price, side_edge = yes_asset, float(yes_ask), edge
            elif action == "BUY_NO" and (-edge) >= min_edge and 0.05 < no_ask_est < 0.95:
                no_q = self.get_quote(no_asset)
                no_price = getattr(no_q, "ask", None) or getattr(no_q, "price", None) or no_ask_est
                contract, price, side_edge = no_asset, float(no_price), -edge
            else:
                continue

            scale = min(1.0, (side_edge / min_edge) * (0.5 + 0.25 * clarity))
            qty = int(min(float(self.parameters["max_bet_usd"]) * scale, float(self.cash)) // price)
            if qty >= 1:
                self.submit_order(self.create_order(contract, qty, "buy", time_in_force="ioc"))
                if hasattr(self, "_chart_markers_list"):
                    self.add_marker(action, value=price, color="green" if action == "BUY_YES" else "orange", symbol="triangle-up", detail_text=f"edge={side_edge:+.2f} clarity={clarity:.2f}", asset=contract)


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import KalshiBacktesting

        FastDecisionKalshiPredictionMarketBot.backtest(KalshiBacktesting)
    else:
        FastDecisionKalshiPredictionMarketBot().run_live()
