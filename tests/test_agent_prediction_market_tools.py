"""Unit tests for generic prediction-market (Kalshi) built-in AI agent tools."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pandas as pd
import pytest

from lumibot.backtesting.kalshi_backtesting import KalshiBacktesting
from lumibot.components.agents import AgentManager, BuiltinTools
from lumibot.data_sources.kalshi_data import KalshiData
from lumibot.entities import Asset, Data, Order


class _FakeKalshiClient:
    """In-memory deterministic Kalshi REST fixture (zero live HTTP calls)."""

    def __init__(self):
        self.series = [
            {
                "ticker": "KXFEDDECISION",
                "title": "Federal Reserve Interest Rate Decision",
                "category": "Economics",
                "tags": ["Fed", "FOMC", "Rates"],
                "volume_fp": "1250000.00",
                "settlement_sources": [{"name": "Federal Reserve", "url": "https://www.federalreserve.gov"}],
                "contract_terms_url": "https://kalshi.com/terms/kxfed",
            }
        ]
        self.events = {
            "KXFEDDECISION-26DEC": {
                "event_ticker": "KXFEDDECISION-26DEC",
                "series_ticker": "KXFEDDECISION",
                "title": "Fed Decision in December 2026",
                "category": "Economics",
                "markets": [
                    self._market_row("KXFEDDECISION-26DEC-H25", "Fed hikes 25 bps", "0.22"),
                    self._market_row("KXFEDDECISION-26DEC-C25", "Fed cuts 25 bps", "0.61"),
                ],
            }
        }
        self.markets = {m["ticker"]: m for ev in self.events.values() for m in ev["markets"]}
        self.orderbooks = {
            "KXFEDDECISION-26DEC-C25": {
                "orderbook_fp": {
                    "yes_dollars": [["0.59", "120.00"], ["0.60", "85.00"]],
                    "no_dollars": [["0.37", "100.00"], ["0.38", "60.00"]],
                }
            },
            "KXFEDDECISION-26DEC-H25": {
                "orderbook_fp": {
                    "yes_dollars": [["0.21", "50.00"]],
                    "no_dollars": [["0.77", "40.00"]],
                }
            },
        }

    @staticmethod
    def _market_row(ticker: str, title: str, last_price: str) -> dict:
        return {
            "ticker": ticker,
            "event_ticker": "KXFEDDECISION-26DEC",
            "series_ticker": "KXFEDDECISION",
            "title": title,
            "subtitle": title,
            "status": "open",
            "last_price_dollars": last_price,
            "yes_bid_dollars": "0.60",
            "yes_ask_dollars": "0.62",
            "volume_fp": "50000.00",
            "close_time": "2026-12-18T19:00:00Z",
            "expiration_time": "2026-12-18T20:00:00Z",
            "expected_expiration_time": "2026-12-18T20:00:00Z",
            "rules_primary": "Resolves YES if the FOMC cuts the target range by 25 bps.",
            "rules_secondary": "Source: official Federal Reserve FOMC statement.",
            "settlement_ts": "2026-12-19T00:00:00Z",
            "result": "yes",
            "settlement_value_dollars": "1.00",
        }

    def request(self, method: str, path: str, *, params=None, authenticated: bool = False):
        if path == "/series":
            return {"series": list(self.series)}
        if path.startswith("/series/"):
            ticker = path.split("/", 2)[2]
            for row in self.series:
                if row["ticker"] == ticker:
                    return {"series": row}
        if path.startswith("/events/"):
            ticker = path.split("/", 2)[2]
            ev = dict(self.events[ticker])
            if params and params.get("exclude_markets"):
                ev.pop("markets", None)
            return {"event": ev}
        if path.endswith("/orderbook"):
            ticker = path.split("/")[2]
            return self.orderbooks[ticker]
        if path.startswith("/markets/"):
            ticker = path.split("/", 2)[2]
            return {"market": dict(self.markets[ticker])}
        raise AssertionError(f"Unexpected Kalshi request: {method} {path} params={params}")

    def pages(self, path: str, key: str, *, params=None, authenticated: bool = False):
        if path == "/markets":
            event_ticker = (params or {}).get("event_ticker")
            series_ticker = (params or {}).get("series_ticker")
            for row in self.markets.values():
                if event_ticker and row.get("event_ticker") != event_ticker:
                    continue
                if series_ticker and row.get("series_ticker") != series_ticker:
                    continue
                yield dict(row)


class _Vars(dict):
    def set(self, key, value):
        self[key] = value


def _make_kalshi_strategy(*, backtesting: bool = False):
    client = _FakeKalshiClient()
    kalshi_data = KalshiData(client=client)
    now = datetime(2026, 12, 10, 15, 0, tzinfo=timezone.utc)

    if backtesting:
        yes_asset = Asset("KXFEDDECISION-26DEC-C25", Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
        no_asset = Asset("KXFEDDECISION-26DEC-C25", Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
        idx = pd.DatetimeIndex([datetime(2026, 12, 10, 14, 0, tzinfo=timezone.utc), now])
        yes_df = pd.DataFrame(
            {"open": [0.58, 0.60], "high": [0.61, 0.62], "low": [0.57, 0.59], "close": [0.60, 0.61], "bid": [0.59, 0.60], "ask": [0.61, 0.62], "volume": [100.0, 150.0]},
            index=idx,
        )
        no_df = pd.DataFrame(
            {"open": [0.42, 0.40], "high": [0.43, 0.41], "low": [0.39, 0.38], "close": [0.40, 0.39], "bid": [0.38, 0.38], "ask": [0.41, 0.40], "volume": [100.0, 150.0]},
            index=idx,
        )
        quote_usd = Asset("USD", Asset.AssetType.FOREX)
        ds = KalshiBacktesting(
            datetime_start=datetime(2026, 12, 10, 13, 0, tzinfo=timezone.utc),
            datetime_end=datetime(2026, 12, 11, 0, 0, tzinfo=timezone.utc),
            pandas_data=[Data(yes_asset, yes_df, timestep="hour", quote=quote_usd), Data(no_asset, no_df, timestep="hour", quote=quote_usd)],
            kalshi_data=kalshi_data,
            timestep="hour",
        )
        ds._datetime = now
        ds.get_datetime = lambda: now
    else:
        ds = kalshi_data

    submitted_orders: list[tuple[Order, dict]] = []

    def create_order(asset, quantity, side, order_type=None, limit_price=None, time_in_force="gtc", quote=None, **kwargs):
        return Order(
            strategy="KalshiTestStrat",
            asset=asset,
            quantity=Decimal(str(quantity)),
            side=side,
            order_type=order_type or Order.OrderType.LIMIT,
            limit_price=Decimal(str(limit_price)) if limit_price is not None else None,
            time_in_force=time_in_force,
            quote=quote,
        )

    def submit_order(order, **kwargs):
        order.identifier = f"kalshi-ord-{len(submitted_orders) + 1}"
        order.status = "submitted"
        submitted_orders.append((order, kwargs))
        return order

    broker = SimpleNamespace(name="kalshi", data_source=ds, market="24/7")
    strategy = SimpleNamespace(
        _name="KalshiTestStrat",
        is_backtesting=backtesting,
        broker=broker,
        data_source=ds,
        _data_source=ds,
        parameters={},
        vars=_Vars(),
        cash=5_000.0,
        portfolio_value=5_000.0,
        get_datetime=lambda: now,
        get_quote=lambda asset, quote=None: ds.get_quote(asset, quote=quote),
        get_last_price=lambda asset, quote=None: ds.get_last_price(asset, quote=quote),
        get_positions=lambda: [],
        get_orders=lambda: [],
        create_order=create_order,
        submit_order=submit_order,
        log_message=lambda msg, color=None: None,
    )
    return strategy, submitted_orders


def test_prediction_tools_are_disabled_on_non_prediction_broker():
    stock_broker = SimpleNamespace(name="alpaca", market="NYSE", data_source=SimpleNamespace(SOURCE="ALPACA"))
    stock_strategy = SimpleNamespace(
        _name="StockStrat",
        is_backtesting=False,
        broker=stock_broker,
        data_source=stock_broker.data_source,
        parameters={},
        vars=_Vars(),
        get_datetime=lambda: datetime(2026, 12, 10, 15, 0, tzinfo=timezone.utc),
        get_positions=lambda: [],
        get_orders=lambda: [],
        log_message=lambda msg, color=None: None,
    )
    mgr = AgentManager(stock_strategy)
    agent = mgr.create(name="stock_agent", allow_trading=True)
    tool_names = {t.name for t in agent._ensure_bound_tools()}
    assert "prediction_discover_markets" not in tool_names
    assert "prediction_get_market" not in tool_names
    assert "prediction_quote" not in tool_names
    assert "prediction_submit_order" not in tool_names


def test_prediction_tools_auto_enabled_for_kalshi_and_respect_allow_trading():
    strategy, _ = _make_kalshi_strategy(backtesting=False)
    mgr = AgentManager(strategy)

    ro_agent = mgr.create(name="kalshi_research", allow_trading=False)
    ro_names = {t.name for t in ro_agent._ensure_bound_tools()}
    assert {"prediction_discover_markets", "prediction_get_market", "prediction_quote"}.issubset(ro_names)
    assert "prediction_submit_order" not in ro_names

    trade_agent = mgr.create(name="kalshi_trader", allow_trading=True)
    trade_names = {t.name for t in trade_agent._ensure_bound_tools()}
    assert {
        "prediction_discover_markets",
        "prediction_get_market",
        "prediction_quote",
        "prediction_submit_order",
    }.issubset(trade_names)


def test_prediction_discover_markets_search_and_event_contracts():
    strategy, _ = _make_kalshi_strategy(backtesting=False)
    mgr = AgentManager(strategy)
    discover = BuiltinTools.prediction.discover_markets().binder(strategy, mgr)

    res = discover.function(query="Fed", limit=10)
    assert res["ok"] is True
    assert res["count"] == 2
    tickers = {m["ticker"] for m in res["markets"]}
    assert tickers == {"KXFEDDECISION-26DEC-H25", "KXFEDDECISION-26DEC-C25"}
    assert all("rules_primary" in m for m in res["markets"])

    ev_res = discover.function(event_ticker="KXFEDDECISION-26DEC", include_rules=True)
    assert ev_res["ok"] is True
    assert ev_res["event"]["event_ticker"] == "KXFEDDECISION-26DEC"
    assert ev_res["count"] == 2
    assert ev_res["markets"][0]["rules"]["resolution_source"]


def test_prediction_get_market_and_quote_live_orderbook():
    strategy, _ = _make_kalshi_strategy(backtesting=False)
    mgr = AgentManager(strategy)

    get_market = BuiltinTools.prediction.get_market().binder(strategy, mgr)
    mkt = get_market.function(ticker="KXFEDDECISION-26DEC-C25")
    assert mkt["ok"] is True
    assert mkt["ticker"] == "KXFEDDECISION-26DEC-C25"
    assert "25 bps" in mkt["rules"]["rules_primary"]
    assert mkt["quotes"]["yes"]["bid"] == pytest.approx(0.60)
    assert mkt["quotes"]["yes"]["ask"] == pytest.approx(0.62)
    assert mkt["quotes"]["no"]["bid"] == pytest.approx(0.38)
    assert mkt["quotes"]["no"]["ask"] == pytest.approx(0.40)
    assert mkt["orderbook"]["yes_dollars"]

    quote_tool = BuiltinTools.prediction.quote().binder(strategy, mgr)
    q_both = quote_tool.function(ticker="KXFEDDECISION-26DEC-C25", outcome="both")
    assert q_both["ok"] is True
    assert q_both["yes"]["bid"] == pytest.approx(0.60)
    assert q_both["yes"]["ask"] == pytest.approx(0.62)
    assert q_both["yes"]["mid"] == pytest.approx(0.61)
    assert q_both["no"]["bid"] == pytest.approx(0.38)
    assert q_both["no"]["ask"] == pytest.approx(0.40)

    q_yes = quote_tool.function(ticker="KXFEDDECISION-26DEC-C25", outcome="yes")
    assert q_yes["ok"] is True
    assert q_yes["outcome"] == "yes"
    assert q_yes["bid"] == pytest.approx(0.60)
    assert q_yes["ask"] == pytest.approx(0.62)


def test_prediction_tools_in_backtest_redact_future_settlement():
    strategy, _ = _make_kalshi_strategy(backtesting=True)
    mgr = AgentManager(strategy)

    discover = BuiltinTools.prediction.discover_markets().binder(strategy, mgr)
    res = discover.function(query="Fed", limit=5)
    assert res["ok"] is True
    assert res["count"] >= 1
    # KalshiBacktesting._visible_market_row strips future result & settlement_value_dollars before settlement_ts
    for row in res["markets"]:
        assert "result" not in row
        assert "settlement_value_dollars" not in row

    quote_tool = BuiltinTools.prediction.quote().binder(strategy, mgr)
    q = quote_tool.function(ticker="KXFEDDECISION-26DEC-C25", outcome="both")
    assert q["ok"] is True
    assert q["yes"]["bid"] == pytest.approx(0.60)
    assert q["yes"]["ask"] == pytest.approx(0.62)


def test_prediction_submit_order_validates_and_submits_yes_and_no_contracts():
    strategy, submitted = _make_kalshi_strategy(backtesting=False)
    mgr = AgentManager(strategy)
    submit = BuiltinTools.prediction.submit_order().binder(strategy, mgr)

    # Valid YES limit buy
    res_yes = submit.function(
        ticker="KXFEDDECISION-26DEC-C25",
        outcome="yes",
        side="buy",
        quantity=10,
        order_type="limit",
        limit_price=0.61,
        reason="Implied probability 61% is below our macro fair value of 72% after weak payrolls.",
    )
    assert res_yes["ok"] is True
    assert len(submitted) == 1
    order, kwargs = submitted[0]
    assert order.asset.symbol == "KXFEDDECISION-26DEC-C25"
    assert order.asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT
    assert order.asset.outcome == "yes"
    assert order.quote == Asset("USD", Asset.AssetType.FOREX)
    assert order.side == "buy"
    assert order.order_type == Order.OrderType.LIMIT
    assert float(order.limit_price) == pytest.approx(0.61)

    # Valid NO market order
    res_no = submit.function(
        ticker="KXFEDDECISION-26DEC-H25",
        outcome="no",
        side="buy",
        quantity=5,
        order_type="market",
        reason="Fade 25bps hike tail risk at market given dovish FOMC minutes.",
    )
    assert res_no["ok"] is True
    assert len(submitted) == 2
    assert submitted[1][0].asset.outcome == "no"
    assert submitted[1][0].order_type == Order.OrderType.MARKET

    # Invalid limit price outside (0, 1) rejected cleanly
    bad_price = submit.function(
        ticker="KXFEDDECISION-26DEC-C25",
        outcome="yes",
        side="buy",
        quantity=5,
        order_type="limit",
        limit_price=1.25,
        reason="Invalid price test.",
    )
    assert bad_price["ok"] is False
    assert bad_price["tool_error"] is True
    assert len(submitted) == 2

    # Invalid outcome rejected cleanly
    bad_outcome = submit.function(
        ticker="KXFEDDECISION-26DEC-C25",
        outcome="maybe",
        side="buy",
        quantity=5,
        order_type="market",
        reason="Invalid outcome test.",
    )
    assert bad_outcome["ok"] is False
    assert bad_outcome["tool_error"] is True
    assert len(submitted) == 2
