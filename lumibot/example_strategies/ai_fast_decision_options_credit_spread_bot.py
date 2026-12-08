"""Fast Decision Options Put Credit Spread Gate (SPY).

Python builds a delta-targeted SPY put credit spread candidate with LumiBot's
``OptionsHelper`` plus trend and realized-volatility telemetry, then calls
``self.agents.decide(...)`` in milliseconds to approve or skip the spread.
"""

from datetime import timedelta

from lumibot.components.options_helper import OptionsHelper
from lumibot.entities import Asset
from lumibot.strategies import Strategy


class FastDecisionOptionsCreditSpreadBot(Strategy):
    parameters = {
        "symbol": "SPY",
        # "openai/gpt-6-luna" (default), "google/gemini-decision-1" (sub-second, 0 output tokens),
        # or "chatgpt/gpt-6-luna" ($0 local backtesting).
        "decision_model": "openai/gpt-6-luna",
        "target_dte": 30,
        "short_put_delta": -0.16,
        "spread_width": 5.0,
        "contracts": 1,
        "take_profit_pct": 0.50,
        "stop_loss_pct": -1.00,
        "min_safe_prob": 0.68,
        "min_quality_score": 1.0,
    }

    def initialize(self):
        self.sleeptime = "1D"
        self.options_helper = OptionsHelper(self)
        self._open_spread = None

    def _manage_open_spread(self, today):
        spread = getattr(self, "_open_spread", None)
        if not spread:
            return False
        dte = (spread["expiry"] - today).days
        profit_pct = self.options_helper.check_spread_profit(spread["initial_credit"], spread["orders"])
        hit_tp = profit_pct is not None and profit_pct >= float(self.parameters["take_profit_pct"])
        hit_sl = profit_pct is not None and profit_pct <= float(self.parameters["stop_loss_pct"])
        if hit_tp or hit_sl or dte <= 14:
            close_orders = [self.create_order(o.asset, o.quantity, "buy" if o.side == "sell" else "sell") for o in spread["orders"]]
            self.options_helper.execute_orders(close_orders, limit_type="mid")
            self._open_spread = None
            self.log_message(f"Closed put credit spread (dte={dte}, profit_pct={profit_pct}).")
        return True

    def on_trading_iteration(self):
        symbol = str(self.parameters["symbol"]).upper()
        underlying = Asset(symbol, Asset.AssetType.STOCK)
        today = self.get_datetime().date()
        if self._manage_open_spread(today):
            return

        bars = self.get_historical_prices(underlying, 25, "day")
        if bars is None or len(bars.df) < 20:
            return
        close = bars.df["close"]
        price, sma20 = float(close.iloc[-1]), float(close.tail(20).mean())
        ret5 = round((price / float(close.iloc[-6]) - 1.0) * 100.0, 2)
        rv20 = round(float(close.pct_change().dropna().tail(20).std()) * (252 ** 0.5) * 100.0, 2)
        if hasattr(self, "_chart_lines_list"):
            self.add_line("SMA20", sma20, color="orange", asset=underlying)
        if price < sma20 * 0.98 or rv20 > 45.0:
            return  # Fast Python pre-filter: skip sharp selloffs or extreme vol days.

        chains = self.get_chains(underlying)
        if not chains or not (chains.get("Chains") or {}).get("PUT"):
            return
        expiry = self.options_helper.get_expiration_on_or_after_date(
            today + timedelta(days=int(self.parameters["target_dte"])), chains, "put", underlying_asset=underlying
        )
        if expiry is None:
            return
        short_strike = self.options_helper.find_strike_for_delta(
            underlying, price, float(self.parameters["short_put_delta"]), expiry, "put", chains=chains
        )
        if short_strike is None:
            return
        long_strike = round(short_strike - float(self.parameters["spread_width"]), 2)
        orders = self.options_helper.build_put_vertical_spread_orders(
            underlying, expiry, short_strike, long_strike, int(self.parameters["contracts"])
        )
        est_credit = self.options_helper.calculate_multileg_limit_price(orders, "mid")
        if est_credit is None or est_credit <= 0:
            return

        decision = self.agents.decide(
            model=self.parameters["decision_model"],
            evidence={"symbol": symbol, "underlying_price": round(price, 2), "sma20": round(sma20, 2), "ret_5d_pct": ret5, "realized_vol_20d_pct": rv20, "expiry": expiry.isoformat(), "short_put_strike": short_strike, "long_put_strike": long_strike, "estimated_credit": round(float(est_credit), 2)},
            questions=[
                {"name": "action", "type": "choice", "instructions": "Approve or skip this put credit spread.", "choices": ["SELL_SPREAD", "SKIP"]},
                {"name": "trend_safe", "type": "predicate", "instructions": "Is the trend and volatility backdrop safe for a short OTM put spread?"},
                {"name": "setup_quality", "type": "score", "instructions": "Rate credit spread risk-reward quality.", "levels": ["poor", "acceptable", "strong"]},
            ],
        )
        if getattr(decision, "has_refusal", False):
            return
        action, safe_prob, quality = decision.choice("action"), float(decision.probability("trend_safe")), float(decision.score("setup_quality"))
        self.log_message(f"Credit Spread Gate {symbol}: action={action} safe={safe_prob:.2f} quality={quality:.2f}")

        if action == "SELL_SPREAD" and safe_prob >= float(self.parameters["min_safe_prob"]) and quality >= float(self.parameters["min_quality_score"]):
            if self.options_helper.execute_orders(orders, limit_type="mid"):
                self._open_spread = {"expiry": expiry, "orders": orders, "initial_credit": float(est_credit)}
                if hasattr(self, "_chart_markers_list"):
                    self.add_marker("SELL SPREAD", value=price, color="green", symbol="diamond", detail_text=f"{short_strike}/{long_strike}P", asset=underlying)


if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import AlpacaBacktesting

        FastDecisionOptionsCreditSpreadBot.backtest(AlpacaBacktesting)
    else:
        FastDecisionOptionsCreditSpreadBot().run_live()
