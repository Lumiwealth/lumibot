"""Targeted offline unit tests for Polymarket orderbook, tick-size, auth, and partial-fill edge cases."""

from __future__ import annotations

from decimal import Decimal
from urllib.parse import urlparse

import pytest

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError
from lumibot.brokers.polymarket import POLYMARKET_SECRET_KEYS, Polymarket, PolymarketCredentialStore
from lumibot.data_sources.polymarket_data import PolymarketData
from lumibot.entities import Asset, Order


class _BookHttpClient:
    def __init__(self, book: dict, tick_size: str = "0.01"):
        self.book = book
        self.tick_size = tick_size
        self.urls: list[str] = []

    def get(self, url, params=None):
        self.urls.append(url)
        path = urlparse(url).path
        if path == "/book":
            return self.book
        if path == "/tick-size":
            return {"minimum_tick_size": self.tick_size}
        if path == "/positions":
            return []
        if path == "/value":
            return [{"value": "0"}]
        raise AssertionError(f"Unexpected URL: {url}")


def test_orderbook_empty_and_one_sided_quotes():
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)

    empty_data = PolymarketData(client=_BookHttpClient({"bids": [], "asks": []}))
    empty_q = empty_data.get_quote(asset)
    assert empty_q.bid is None and empty_q.ask is None and empty_q.mid_price is None

    bid_only = PolymarketData(
        client=_BookHttpClient({"bids": [{"price": "0.35", "size": "10"}, {"price": "0.41", "size": "5"}], "asks": []})
    )
    bid_q = bid_only.get_quote(asset)
    assert bid_q.bid == 0.41 and bid_q.bid_size == 5.0 and bid_q.ask is None and bid_q.mid_price is None


def test_calculate_market_price_walks_multiple_book_levels_and_flags_partial_depth():
    book = {
        "bids": [
            {"price": "0.30", "size": "10"},
            {"price": "0.40", "size": "5"},
        ],
        "asks": [
            {"price": "0.50", "size": "4"},   # $2.00 notional
            {"price": "0.60", "size": "10"},  # $6.00 notional
        ],
    }
    data = PolymarketData(client=_BookHttpClient(book))

    buy_est = data.calculate_market_price("111", "buy", Decimal("5.00"))
    # Consumes 4 shares @ 0.50 ($2.00) + 5 shares @ 0.60 ($3.00) = 9 shares total
    assert buy_est["fully_satisfied"] is True
    assert buy_est["filled_shares_estimate"] == pytest.approx(9.0)
    assert buy_est["worst_price_estimate"] == pytest.approx(0.60)
    assert buy_est["avg_price_estimate"] == pytest.approx(5.0 / 9.0)

    buy_too_large = data.calculate_market_price("111", "buy", Decimal("100.00"))
    assert buy_too_large["fully_satisfied"] is False

    sell_est = data.calculate_market_price("111", "sell", Decimal("8"))
    # Sells 5 @ 0.40 ($2.00) + 3 @ 0.30 ($0.90) = $2.90
    assert sell_est["fully_satisfied"] is True
    assert sell_est["notional_estimate"] == pytest.approx(2.90)
    assert sell_est["worst_price_estimate"] == pytest.approx(0.30)


@pytest.mark.parametrize(
    "tick,good_price,bad_price",
    [
        ("0.1", 0.4, 0.45),
        ("0.01", 0.42, 0.425),
        ("0.001", 0.425, 0.4255),
        ("0.0001", 0.4255, 0.42555),
    ],
)
def test_limit_order_enforces_tick_size_alignment_and_dynamic_ws_updates(monkeypatch, tick, good_price, bad_price):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)

    class _RecordingClient:
        def __init__(self):
            self.submitted = []

        def create_and_post_order(self, payload, **kwargs):
            self.submitted.append(payload)
            return {"orderID": "0xok", "status": "live", "price": str(good_price), "size": "5"}

    client = _RecordingClient()
    data = PolymarketData(client=_BookHttpClient({"bids": [], "asks": [], "tick_size": tick}, tick_size=tick))
    broker = Polymarket(
        {"WALLET_ADDRESS": "0xw"},
        data_source=data,
        secure_client=client,
        connect_stream=False,
        use_websocket=False,
    )
    try:
        asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
        bad_order = Order("u", asset, 5, Order.OrderSide.BUY, limit_price=bad_price, order_type=Order.OrderType.LIMIT)
        with pytest.raises(ValueError, match="not aligned to tick size"):
            broker.submit_order(bad_order)
        assert client.submitted == []

        good_order = Order("u", asset, 5, Order.OrderSide.BUY, limit_price=good_price, order_type=Order.OrderType.LIMIT)
        submitted = broker.submit_order(good_order)
        assert submitted.identifier == "0xok"
        assert len(client.submitted) == 1

        # Dynamic tick_size_change WebSocket event updates cache immediately.
        data.apply_market_event({"event_type": "tick_size_change", "asset_id": "111", "tick_size": "0.1"})
        assert data.get_tick_size("111") == Decimal("0.1")
    finally:
        broker.cleanup_streams()


def test_credential_store_redacts_all_secret_keys_and_rejects_bad_json(monkeypatch):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)

    cfg = {k: f"secret-{k}" for k in POLYMARKET_SECRET_KEYS}
    cfg["POLYMARKET_PRIVATE_KEY"] = "0xdeadbeef"
    cfg["WALLET_ADDRESS"] = "0xpublic"
    redacted = PolymarketCredentialStore(cfg).redacted_config()
    for k in POLYMARKET_SECRET_KEYS:
        assert redacted[k] == "<redacted>"
    assert redacted["POLYMARKET_PRIVATE_KEY"] == "<redacted>"
    assert redacted["WALLET_ADDRESS"] == "0xpublic"

    broker = Polymarket(
        {"API_CREDENTIALS_JSON": "{not-valid-json"},
        data_source=PolymarketData(client=_BookHttpClient({"bids": [], "asks": []})),
        connect_stream=False,
        use_websocket=False,
    )
    try:
        with pytest.raises(LumibotBrokerAPIError, match="not valid JSON"):
            broker._build_api_creds(dict)
    finally:
        broker.cleanup_streams()


def test_allowance_error_classification_and_custom_data_api_url_and_batch_limits(monkeypatch):
    monkeypatch.setattr(Broker, "_launch_stream", lambda self: None)
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)

    with pytest.raises(LumibotBrokerAPIError, match="balance or allowance"):
        Polymarket._raise_order_error(RuntimeError("not enough balance / allowance"))

    custom_http = _BookHttpClient({"bids": [], "asks": []})
    data = PolymarketData(
        client=custom_http,
        data_api_url="https://custom-data.example.invalid",
    )
    broker = Polymarket(
        {"WALLET_ADDRESS": "0xwallet"},
        data_source=data,
        data_api_client=custom_http,
        connect_stream=False,
        use_websocket=False,
    )
    try:
        broker._data_api_get("/positions", params={"user": "0xwallet"})
        assert custom_http.urls[-1] == "https://custom-data.example.invalid/positions"

        asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
        too_many = [
            Order("u", asset, 1, Order.OrderSide.BUY, limit_price=0.40, order_type=Order.OrderType.LIMIT)
            for _ in range(16)
        ]
        broker._secure_client = object()
        broker._clients_initialized = True
        with pytest.raises(ValueError, match="at most 15"):
            broker.submit_orders(too_many, batch=True)
    finally:
        broker.cleanup_streams()
