"""Fast Decision News and Catalyst Stock Trader.

Fetches completed price bars plus point-in-time Alpaca/Benzinga headlines
(strictly clamped to ``self.get_datetime()`` in backtests for zero look-ahead)
and classifies fresh catalysts in one single ``self.agents.decide(...)`` pass.
"""

from datetime import datetime, timedelta, timezone
import os

import httpx

from lumibot.entities import Asset
from lumibot.strategies import Strategy


class FastDecisionNewsCatalystBot(Strategy):
    parameters = {
        "symbol": "NVDA",
        # "openai/gpt-6-luna" (default), "google/gemini-decision-1" (sub-second, 0 output tokens),
        # or "chatgpt/gpt-6-luna" ($0 local backtesting).
        "decision_model": "openai/gpt-6-luna",
        "news_lookback_hours": 24,
        "allocation_pct": 0.25,
        "min_catalyst_prob": 0.70,
        "min_catalyst_score": 1.0,
    }

    def initialize(self):
        self.sleeptime = "30M"
        self._seen_news_ids = set()

    def _fetch_point_in_time_headlines(self, symbol, now_dt):
        api_key = os.environ.get("ALPACA_NEWS_API_KEY") or os.environ.get("ALPACA_API_KEY")
        api_secret = os.environ.get("ALPACA_NEWS_API_SECRET") or os.environ.get("ALPACA_API_SECRET")
        if not api_key or not api_secret:
            return []
        end_utc = now_dt.astimezone(timezone.utc) if now_dt.tzinfo else now_dt.replace(tzinfo=timezone.utc)
        start_utc = end_utc - timedelta(hours=int(self.parameters["news_lookback_hours"]))
        resp = httpx.get(
            "https://data.alpaca.markets/v1beta1/news",
            headers={"APCA-API-KEY-ID": api_key, "APCA-API-SECRET-KEY": api_secret},
            params={"symbols": symbol, "start": start_utc.isoformat(), "end": end_utc.isoformat(), "limit": 6, "sort": "desc"},
            timeout=15.0,
        )
        if resp.status_code >= 400:
            return []
        articles = []
        for item in (resp.json().get("news") or []):
            created = str(item.get("created_at") or "")
            try:
                if datetime.fromisoformat(created.replace("Z", "+00:00")).astimezone(timezone.utc) > end_utc:
                    continue  # Strict point-in-time clamp: never leak future headlines.
            except ValueError:
                continue
            articles.append({"id": str(item.get("id") or created), "created_at": created, "headline": str(item.get("headline") or "").strip(), "summary": str(item.get("summary") or "").strip()[:220]})
        return articles

    def on_trading_iteration(self):
        symbol = str(self.parameters["symbol"]).upper()
        asset = Asset(symbol, Asset.AssetType.STOCK)
        now_dt = self.get_datetime()
        bars = self.get_historical_prices(asset, 25, "day")
        if bars is None or len(bars.df) < 10:
            return

        close = bars.df["close"]
        last, sma20 = float(close.iloc[-1]), float(close.tail(min(20, len(close))).mean())
        ret5 = round((last / float(close.iloc[-6]) - 1.0) * 100.0, 2)
        if hasattr(self, "_chart_lines_list"):
            self.add_line("SMA20", sma20, color="orange", asset=asset)

        seen = getattr(self, "_seen_news_ids", set())
        fresh = [a for a in self._fetch_point_in_time_headlines(symbol, now_dt) if a["id"] not in seen]
        if not fresh:
            return  # Fast Python pre-filter: zero model calls when no new headlines arrived.
        seen.update(a["id"] for a in fresh)
        self._seen_news_ids = seen

        pos = self.get_position(asset)
        held_qty = int(round(float(pos.quantity))) if pos else 0
        decision = self.agents.decide(
            model=self.parameters["decision_model"],
            evidence={"as_of": now_dt.isoformat(), "symbol": symbol, "last_close": round(last, 2), "sma20": round(sma20, 2), "ret_5d_pct": ret5, "current_shares": held_qty, "fresh_headlines": [{"created_at": a["created_at"], "headline": a["headline"], "summary": a["summary"]} for a in fresh]},
            questions=[
                {"name": "action", "type": "choice", "instructions": "Pick the best reaction to these fresh headlines.", "choices": ["BUY", "SHORT", "HOLD", "EXIT"]},
                {"name": "material_catalyst", "type": "predicate", "instructions": "Do these headlines contain a fresh, material fundamental catalyst?"},
                {"name": "catalyst_strength", "type": "score", "instructions": "Rate catalyst magnitude.", "levels": ["noise", "moderate", "major"]},
            ],
        )
        if getattr(decision, "has_refusal", False):
            return
        action, prob, strength = decision.choice("action"), float(decision.probability("material_catalyst")), float(decision.score("catalyst_strength"))
        self.log_message(f"News Decision {symbol}: action={action} prob={prob:.2f} strength={strength:.2f} fresh={len(fresh)}")

        if action == "EXIT" and held_qty != 0:
            self.submit_order(self.create_order(asset, abs(held_qty), "sell" if held_qty > 0 else "buy"))
            if hasattr(self, "_chart_markers_list"):
                self.add_marker("EXIT", value=last, color="gray", symbol="x", detail_text=fresh[0]["headline"][:60], asset=asset)
        elif held_qty == 0 and prob >= float(self.parameters["min_catalyst_prob"]) and strength >= float(self.parameters["min_catalyst_score"]):
            qty = int((self.cash * float(self.parameters["allocation_pct"])) // last)
            if qty > 0 and action in {"BUY", "SHORT"}:
                side = "buy" if action == "BUY" else "sell"
                self.submit_order(self.create_order(asset, qty, side))
                if hasattr(self, "_chart_markers_list"):
                    self.add_marker(action, value=last, color="green" if side == "buy" else "red", symbol="triangle-up" if side == "buy" else "triangle-down", detail_text=fresh[0]["headline"][:60], asset=asset)


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import AlpacaBacktesting

        FastDecisionNewsCatalystBot.backtest(AlpacaBacktesting)
    else:
        FastDecisionNewsCatalystBot().run_live()
