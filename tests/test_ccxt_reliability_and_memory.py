"""TDD regressions for CCXT stream leak/cleanup, 104-exchange open/closed orders, demo mode, closed parsing, and info slimming."""

from __future__ import annotations

import gc
import sys
import types
import weakref
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lumibot.brokers.ccxt import Ccxt
from lumibot.data_sources.ccxt_data import CcxtData
from lumibot.entities import Asset, Order
from lumibot.trading_builtins.ccxt_stream import CcxtStream


@pytest.fixture(autouse=True)
def _no_telemetry(monkeypatch):
    monkeypatch.setenv("LUMIBOT_TELEMETRY", "false")


def _swap_market(symbol="BTC/USDT:USDT", base="BTC", quote="USDT", settle="USDT", info=None):
    return {
        "id": f"{base}{quote}",
        "symbol": symbol,
        "base": base,
        "quote": quote,
        "baseId": base,
        "quoteId": quote,
        "settle": settle,
        "settleId": settle,
        "type": "swap",
        "spot": False,
        "swap": True,
        "future": False,
        "option": False,
        "contract": True,
        "linear": True,
        "inverse": False,
        "contractSize": 1,
        "active": True,
        "precision": {"amount": 0.001, "price": 0.1},
        "limits": {
            "amount": {"min": None, "max": None},
            "price": {"min": None, "max": None},
            "cost": {"min": None, "max": None},
            "leverage": {"min": None, "max": None},
        },
        "info": info if info is not None else {},
    }


def _spot_market(symbol="BTC/USDT", base="BTC", quote="USDT", info=None):
    return {
        "id": f"{base}-{quote}",
        "symbol": symbol,
        "base": base,
        "quote": quote,
        "baseId": base,
        "quoteId": quote,
        "settle": None,
        "settleId": None,
        "type": "spot",
        "spot": True,
        "swap": False,
        "future": False,
        "option": False,
        "contract": False,
        "linear": False,
        "inverse": False,
        "contractSize": None,
        "active": True,
        "precision": {"amount": 0.001, "price": 0.1},
        "limits": {
            "amount": {"min": None, "max": None},
            "price": {"min": None, "max": None},
            "cost": {"min": None, "max": None},
        },
        "info": info if info is not None else {},
    }


def test_phemex_stream_client_uses_weakref_and_clears_markets_on_stop(monkeypatch):
    class FakeProPhemex:
        id = "phemex"

        def __init__(self, config):
            self.config = config
            self.options = {}
            self.urls = {}
            self.markets = {}
            self.currencies = {}
            self.markets_by_id = {}
            self.closed = False

        def set_sandbox_mode(self, enabled):
            self.sandbox = enabled

        def set_markets(self, markets, currencies=None):
            self.markets = dict(markets)
            self.currencies = dict(currencies or {})
            self.markets_by_id = {v.get("id", k): [v] for k, v in self.markets.items()}

        def handle_message(self, socket, message):
            pass

        async def close(self):
            self.closed = True

    fake_pro = types.ModuleType("ccxt.pro")
    fake_pro.phemex = FakeProPhemex
    monkeypatch.setitem(sys.modules, "ccxt.pro", fake_pro)
    import ccxt
    monkeypatch.setattr(ccxt, "pro", fake_pro, raising=False)

    api = SimpleNamespace(
        id="phemex",
        markets={"BTC/USDT:USDT": _swap_market(info={"type": "PerpetualV2", "unusedHugeBlob": "x" * 2000})},
        currencies={"USDT": {"code": "USDT"}},
    )
    stream = CcxtStream(api, {"sandbox": True})
    client = stream._get_client()

    # Check weakref: even while client stays alive, stream can be garbage collected with zero cycle.
    stream_weak = weakref.ref(stream)
    # Also verify slimming removed unused huge blob from client's market copy while preserving 'type'
    assert client.markets["BTC/USDT:USDT"]["info"].get("type") == "PerpetualV2"
    assert "unusedHugeBlob" not in client.markets["BTC/USDT:USDT"]["info"]

    # Verify stop() clears client markets/currencies and releases stream._client
    stream.start()
    stream.stop()
    assert client.closed is True
    assert client.markets == {}
    assert client.currencies == {}
    assert stream._client is None

    # Release stream while holding client -> weakref dies after GC (proving no strong closure cycle)
    del stream
    gc.collect()
    assert stream_weak() is None, "PhemexClient closure retained a strong reference cycle to CcxtStream"


def test_fetch_open_orders_scopes_symbols_swap_type_and_trigger_orders_across_exchanges():
    broker = Ccxt(
        {"exchange_id": "okx", "apiKey": "k", "secret": "s", "password": "p", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets([_spot_market("BTC/USDT"), _swap_market("BTC/USDT:USDT"), _swap_market("ETH/USDT:USDT", base="ETH")])
    broker.data_source._markets_loaded = True

    calls = []

    def fake_fetch_open_orders(symbol=None, since=None, limit=None, params=None):
        p = dict(params or {})
        calls.append((symbol, p))
        if symbol == "BTC/USDT:USDT" and p.get("trigger"):
            return [{
                "id": "stop-1",
                "symbol": "BTC/USDT:USDT",
                "type": "market",
                "side": "sell",
                "amount": 1.0,
                "filled": 0.0,
                "remaining": 1.0,
                "price": None,
                "triggerPrice": 58000.0,
                "status": "open",
                "timestamp": 1763600000000,
                "info": {},
            }]
        if symbol == "BTC/USDT:USDT":
            return [{
                "id": "limit-1",
                "symbol": "BTC/USDT:USDT",
                "type": "limit",
                "side": "buy",
                "amount": 1.0,
                "filled": 0.0,
                "remaining": 1.0,
                "price": 60000.0,
                "status": "open",
                "timestamp": 1763600000000,
                "info": {},
            }]
        return []

    broker.api.fetch_open_orders = Mock(side_effect=fake_fetch_open_orders)
    broker.set_order_read_markets(["BTC/USDT:USDT"])

    orders = broker._pull_all_orders("reader", SimpleNamespace(name="reader"))

    assert sorted(o.identifier for o in orders) == ["limit-1", "stop-1"]
    assert all(sym == "BTC/USDT:USDT" for sym, _ in calls)
    assert any(p.get("type") == "swap" for _, p in calls)
    assert any(p.get("trigger") is True for _, p in calls)

    # Unscoped read on multi-type exchange must query BOTH spot and swap (not drop swap orders!)
    calls.clear()
    broker.set_order_read_markets(None)
    broker._pull_broker_all_orders()
    seen_types = {p.get("type") for _, p in calls}
    assert "swap" in seen_types


def test_fetch_closed_orders_falls_back_to_fetch_orders_and_fetch_my_trades():
    # Fallback 1: fetchOrders when fetchClosedOrders is unsupported
    broker = Ccxt(
        {"exchange_id": "okx", "apiKey": "k", "secret": "s", "password": "p", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets([_spot_market("BTC/USDT")])
    broker.data_source._markets_loaded = True
    broker.api.has["fetchClosedOrders"] = False
    broker.api.has["fetchOrders"] = True
    broker.api.fetch_open_orders = Mock(return_value=[])
    broker.api.fetch_orders = Mock(return_value=[
        {"id": "still-open", "symbol": "BTC/USDT", "type": "limit", "side": "buy", "amount": 1.0, "filled": 0.0, "price": 60000.0, "status": "open", "timestamp": 1763600000000, "info": {}},
        {"id": "closed-via-orders", "symbol": "BTC/USDT", "type": "limit", "side": "buy", "amount": 1.0, "filled": 1.0, "average": 60100.0, "price": 60100.0, "status": "closed", "timestamp": 1763600000000, "info": {}},
    ])
    broker.set_order_read_markets(["BTC/USDT"])
    broker.set_closed_order_read_window(7)

    orders = broker._pull_all_orders("reader", SimpleNamespace(name="reader"))
    assert [o.identifier for o in orders] == ["closed-via-orders"]
    assert orders[0].status == "fill"

    # Fallback 2: fetchMyTrades when both fetchClosedOrders and fetchOrders are unsupported
    broker.api.has["fetchOrders"] = False
    broker.api.has["fetchMyTrades"] = True
    broker.api.fetch_my_trades = Mock(return_value=[
        {"id": "t1", "order": "ord-from-trades", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 0.4, "price": 60000.0, "cost": 24000.0, "timestamp": 1763600001000, "fee": {"currency": "USDT", "cost": 1.0}},
        {"id": "t2", "order": "ord-from-trades", "symbol": "BTC/USDT", "side": "buy", "type": "limit", "amount": 0.6, "price": 61000.0, "cost": 36600.0, "timestamp": 1763600002000, "fee": {"currency": "USDT", "cost": 1.5}},
    ])

    orders2 = broker._pull_all_orders("reader", SimpleNamespace(name="reader"))
    assert [o.identifier for o in orders2] == ["ord-from-trades"]
    assert orders2[0].status == "fill"
    assert float(orders2[0].filled_quantity) == pytest.approx(1.0)
    assert float(orders2[0].avg_fill_price) == pytest.approx(60600.0)


def test_closed_order_parsing_infers_fill_when_remaining_zero_and_falls_back_to_price():
    broker = Ccxt(
        {"exchange_id": "okx", "apiKey": "k", "secret": "s", "password": "p", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets([_spot_market("BTC/USDT")])
    broker.data_source._markets_loaded = True

    # filled=None, remaining=0, amount=0.5, average=None, price=65000.0
    row = {
        "id": "closed-inferred-1",
        "symbol": "BTC/USDT",
        "type": "limit",
        "side": "buy",
        "amount": 0.5,
        "filled": None,
        "remaining": 0.0,
        "price": 65000.0,
        "average": None,
        "cost": None,
        "status": "closed",
        "timestamp": 1763600000000,
        "info": {},
    }
    parsed = broker._parse_broker_order(row, "strat")
    assert parsed.status == "fill"
    assert float(parsed.filled_quantity) == pytest.approx(0.5)
    assert float(parsed.avg_fill_price) == pytest.approx(65000.0)

    # Observation path must also fill cleanly without dropping or erroring
    order = Order("strat", Asset("BTC", "crypto"), Decimal("0.5"), "buy", limit_price=65000.0, quote=Asset("USDT", "crypto"))
    order.pair = "BTC/USDT"
    order.set_identifier("closed-inferred-1")
    broker._apply_ccxt_order_observation(order, row)
    assert order.is_filled()
    assert float(order.avg_fill_price) == pytest.approx(65000.0)
    assert len(order.transactions) == 1
    assert float(order.transactions[0].quantity) == pytest.approx(0.5)
    assert float(order.transactions[0].price) == pytest.approx(65000.0)


def test_binance_and_binanceusdm_sandbox_use_enable_demo_trading():
    import inspect

    for ex_id in ("binance", "binanceusdm"):
        ds = CcxtData({"exchange_id": ex_id, "apiKey": "k", "secret": "s", "sandbox": True})
        assert ds.api.options.get("enableDemoTrading") is True
        assert not getattr(ds.api, "isSandboxModeEnabled", False)
        endpoint_type = "fapiPrivateV2" if ex_id == "binanceusdm" else "private"
        api_param = inspect.signature(ds.api.sign).parameters.get("api")
        sign_api = [endpoint_type] if api_param is not None and isinstance(api_param.default, list) else endpoint_type
        signed = ds.api.sign("account", sign_api, "GET")
        assert "demo-" in signed["url"]


def test_ccxt_stream_orders_strips_bloated_unused_raw_info_while_keeping_key_fields():
    broker = Ccxt(
        {"exchange_id": "okx", "apiKey": "k", "secret": "s", "password": "p", "sandbox": False},
        connect_stream=False,
        start_orders_thread=False,
    )
    broker.api.set_markets([_swap_market("BTC/USDT:USDT")])
    broker.data_source._markets_loaded = True

    broker._on_ccxt_orders(
        [{
            "id": "ord-slim-1",
            "symbol": "BTC/USDT:USDT",
            "status": "open",
            "info": {
                "posSide": "long",
                "reduceOnly": True,
                "giantRawBlob": {"nested": ["x" * 1000] * 10},
                "unusedExchangeField": "bloat",
            },
        }],
        {"type": "swap"},
        False,
    )
    cached = broker._stream_orders["ord-slim-1"]
    assert cached["info"]["posSide"] == "long"
    assert cached["info"]["reduceOnly"] is True
    assert "giantRawBlob" not in cached["info"]
    assert "unusedExchangeField" not in cached["info"]
