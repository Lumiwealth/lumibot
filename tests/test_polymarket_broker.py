from lumibot.brokers.broker import Broker
from lumibot.brokers.polymarket import Polymarket, PolymarketCLOBStream, PolymarketCredentialStore
from lumibot.data_sources.polymarket_data import PolymarketData
from lumibot.entities import Asset, Order, Position


class FakeDataClient:
    def get(self, url, params=None):
        if url.endswith("/positions"):
            return [
                {
                    "asset": "111",
                    "size": "3",
                    "avgPrice": "0.35",
                    "currentValue": "1.26",
                    "curPrice": "0.42",
                    "cashPnl": "0.21",
                    "outcome": "Yes",
                    "slug": "test-market",
                }
            ]
        if url.endswith("/value"):
            return [{"value": "1.26"}]
        if url.endswith("/trades"):
            return [{"id": "trade-1", "asset": "111", "price": "0.42", "size": "2"}]
        raise AssertionError(f"Unexpected data API URL: {url}")


class FakeMarketDataClient:
    def get(self, url, params=None):
        if url.endswith("/tick-size"):
            return {"minimum_tick_size": "0.01"}
        if url.endswith("/book"):
            return {
                "bids": [{"price": "0.40", "size": "10"}],
                "asks": [{"price": "0.45", "size": "10"}],
                "tick_size": "0.01",
                "neg_risk": True,
            }
        raise AssertionError(f"Unexpected market-data URL: {url}")


class FakeSecureClient:
    def __init__(self):
        self.market_orders = []
        self.market_order_kwargs = []
        self.limit_orders = []
        self.limit_order_kwargs = []
        self.canceled = []
        self.cancel_many_payloads = []
        self.cancel_all_called = False
        self.cancel_market_payloads = []
        self.balance_allowance_updates = []
        self.created_orders = []
        self.posted_batches = []

    def get_balance_allowance(self, *args, **kwargs):
        return {"balance": "12.34"}

    def update_balance_allowance(self, payload):
        self.balance_allowance_updates.append(payload)
        return {"updated": True}

    def get_portfolio_values(self):
        return {"portfolio_value": "13.60", "positions_value": "1.26"}

    def list_positions(self):
        return [
            {
                "asset": "111",
                "size": "3",
                "avgPrice": "0.35",
                "currentValue": "1.26",
                "curPrice": "0.42",
            }
        ]

    def get_open_orders(self):
        return [{"id": "order-1", "asset_id": "111", "side": "BUY", "price": "0.42", "size": "2", "status": "live"}]

    def get_order(self, identifier):
        return {"id": identifier, "asset_id": "111", "side": "BUY", "price": "0.42", "size": "2", "status": "live"}

    def create_and_post_market_order(self, payload, **kwargs):
        self.market_orders.append(payload)
        self.market_order_kwargs.append(kwargs)
        if isinstance(payload, dict):
            return {
                "id": "market-order",
                "asset_id": payload["token_id"],
                "side": payload["side"],
                "type": "market",
                "size": payload.get("amount") or payload.get("shares"),
                "status": "filled",
                "price": payload.get("price", "0.42"),
            }
        return {
            "id": "market-order",
            "asset_id": payload.token_id,
            "side": payload.side,
            "type": "market",
            "size": payload.amount,
            "status": "filled",
            "price": payload.price,
        }

    def create_and_post_order(self, payload, **kwargs):
        self.limit_orders.append(payload)
        self.limit_order_kwargs.append(kwargs)
        if isinstance(payload, dict):
            return {
                "id": "limit-order",
                "asset_id": payload["token_id"],
                "side": payload["side"],
                "type": "limit",
                "size": payload["size"],
                "status": "live",
                "price": payload["price"],
            }
        return {
            "id": "limit-order",
            "asset_id": payload.token_id,
            "side": payload.side,
            "type": "limit",
            "size": payload.size,
            "status": "live",
            "price": payload.price,
        }

    def cancel_order(self, payload):
        self.canceled.append(payload)
        return {"canceled": True}

    def cancel_orders(self, payload):
        self.cancel_many_payloads.append(payload)
        return {"canceled": payload, "not_canceled": {}}

    def cancel_all(self):
        self.cancel_all_called = True
        return {"canceled": ["all"], "not_canceled": {}}

    def cancel_market_orders(self, payload):
        self.cancel_market_payloads.append(payload)
        return {"canceled": ["market"], "not_canceled": {}}

    def create_order(self, order_args, options=None):
        self.created_orders.append((order_args, options))
        return {"order_args": order_args, "options": options}

    def post_orders(self, post_args, post_only=False):
        self.posted_batches.append((post_args, post_only))
        return [
            {
                "orderID": f"batch-{idx}",
                "status": "live",
            }
            for idx, _ in enumerate(post_args, start=1)
        ]


def _broker(monkeypatch):
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
    data_source = PolymarketData(client=FakeMarketDataClient())
    return Polymarket(
        {
            "WALLET_ADDRESS": "0xwallet",
            "MAX_MARKET_ORDER_NOTIONAL": "5",
        },
        data_source=data_source,
        secure_client=FakeSecureClient(),
        data_api_client=FakeDataClient(),
        connect_stream=False,
    )


def test_polymarket_credential_store_redacts_secrets():
    store = PolymarketCredentialStore({"PRIVATE_KEY": "secret", "WALLET_ADDRESS": "0xwallet"})

    assert store.redacted_config()["PRIVATE_KEY"] == "<redacted>"
    assert store.redacted_config()["WALLET_ADDRESS"] == "0xwallet"


def test_polymarket_signature_type_honors_explicit_deposit_wallet_config(monkeypatch):
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)

    class SignatureTypes:
        POLY_PROXY = 1
        POLY_1271 = 3

    broker = Polymarket(
        {
            "OWNER_ADDRESS": "0xowner",
            "WALLET_ADDRESS": "0xdepositwallet",
            "SIGNATURE_TYPE": "3",
        },
        data_source=PolymarketData(client=FakeMarketDataClient()),
        secure_client=FakeSecureClient(),
        data_api_client=FakeDataClient(),
        connect_stream=False,
    )
    try:
        assert broker._configured_signature_type(SignatureTypes) == 3
    finally:
        broker.cleanup_streams()


def test_polymarket_signature_type_infers_proxy_when_no_explicit_value(monkeypatch):
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
    monkeypatch.delenv("POLYMARKET_SIGNATURE_TYPE", raising=False)

    class SignatureTypes:
        POLY_PROXY = 1
        POLY_1271 = 3

    broker = Polymarket(
        {
            "OWNER_ADDRESS": "0xowner",
            "WALLET_ADDRESS": "0xproxywallet",
        },
        data_source=PolymarketData(client=FakeMarketDataClient()),
        secure_client=FakeSecureClient(),
        data_api_client=FakeDataClient(),
        connect_stream=False,
    )
    try:
        assert broker._configured_signature_type(SignatureTypes) == 1
    finally:
        broker.cleanup_streams()


def test_polymarket_balances_positions_orders(monkeypatch):
    broker = _broker(monkeypatch)
    try:
        cash, positions_value, portfolio_value = broker._get_balances_at_broker(
            Asset("USD", asset_type=Asset.AssetType.FOREX),
            None,
        )
        positions = broker._pull_positions("unit")
        orders = broker._pull_broker_all_orders()

        assert cash == 12.34
        assert positions_value == 1.26
        assert portfolio_value == 13.60
        assert isinstance(positions[0], Position)
        assert positions[0].asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT
        assert positions[0].quantity == 3.0
        assert orders[0]["id"] == "order-1"
    finally:
        broker.cleanup_streams()


def test_polymarket_raw_collateral_balance_scales_from_usdc_units(monkeypatch):
    broker = _broker(monkeypatch)
    try:
        broker._secure_client.get_balance_allowance = lambda *_, **__: {"balance": "29185517"}

        cash = broker._get_collateral_cash()

        assert cash == 29.185517
    finally:
        broker.cleanup_streams()


def test_polymarket_parse_broker_order(monkeypatch):
    broker = _broker(monkeypatch)
    try:
        order = broker._parse_broker_order(
            {"id": "o1", "asset_id": "111", "side": "SELL", "price": "0.44", "size": "2", "status": "confirmed"},
            "unit",
        )

        assert order.identifier == "o1"
        assert order.side == Order.OrderSide.SELL
        assert order.status == Order.OrderStatus.FILLED
        assert order.asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT
    finally:
        broker.cleanup_streams()


def test_polymarket_parse_matched_market_order_response(monkeypatch):
    broker = _broker(monkeypatch)
    try:
        order = broker._parse_broker_order(
            {
                "orderID": "0xabc",
                "status": "matched",
                "makingAmount": "0.999999",
                "takingAmount": "35.714284",
            },
            "unit",
        )

        assert order.identifier == "0xabc"
        assert order.status == Order.OrderStatus.FILLED
        assert order.quantity == 35.714284
        assert round(order.avg_fill_price, 6) == 0.028
    finally:
        broker.cleanup_streams()


def test_polymarket_parse_matched_sell_order_response(monkeypatch):
    broker = _broker(monkeypatch)
    try:
        order = broker._parse_broker_order(
            {
                "orderID": "0xsell",
                "side": "SELL",
                "status": "matched",
                "makingAmount": "5",
                "takingAmount": "0.14",
            },
            "unit",
        )

        assert order.identifier == "0xsell"
        assert order.status == Order.OrderStatus.FILLED
        assert order.quantity == 5.0
        assert round(order.avg_fill_price, 6) == 0.028
    finally:
        broker.cleanup_streams()


def test_polymarket_submit_response_uses_original_sell_side_for_matched_amounts(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    original = Order(
        "unit",
        asset,
        quantity=5,
        side=Order.OrderSide.SELL,
        order_type=Order.OrderType.MARKET,
        custom_params={"order_type": "FOK", "price": "0.01"},
    )
    try:
        parsed = broker._order_from_submit_response(
            {
                "orderID": "0xsell",
                "status": "matched",
                "makingAmount": "5",
                "takingAmount": "0.14",
            },
            original,
        )

        assert parsed.identifier == "0xsell"
        assert parsed.side == Order.OrderSide.SELL
        assert parsed.status == Order.OrderStatus.FILLED
        assert parsed.quantity == 5.0
        assert round(parsed.avg_fill_price, 6) == 0.028
    finally:
        broker.cleanup_streams()


def test_polymarket_parse_live_limit_order_response_with_empty_amounts(monkeypatch):
    broker = _broker(monkeypatch)
    try:
        order = broker._parse_broker_order(
            {
                "orderID": "0xlimit",
                "status": "live",
                "makingAmount": "",
                "takingAmount": "",
            },
            "unit",
        )

        assert order.identifier == "0xlimit"
        assert order.status == Order.OrderStatus.OPEN
        assert order.quantity == 0
        assert order.avg_fill_price is None
    finally:
        broker.cleanup_streams()


def test_polymarket_submit_response_preserves_original_limit_price(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    original = Order(
        "unit",
        asset,
        quantity=5,
        side=Order.OrderSide.BUY,
        limit_price=0.01,
        order_type=Order.OrderType.LIMIT,
    )
    try:
        parsed = broker._order_from_submit_response({"orderID": "0xlimit", "status": "live"}, original)

        assert parsed.limit_price == 0.01
        assert parsed.order_type == Order.OrderType.LIMIT
    finally:
        broker.cleanup_streams()


def test_polymarket_market_buy_requires_amount(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order("unit", asset, quantity=1, side=Order.OrderSide.BUY, order_type=Order.OrderType.MARKET)
    try:
        try:
            broker._submit_order(order)
        except ValueError as exc:
            assert 'custom_params["amount"]' in str(exc)
        else:
            raise AssertionError("Expected missing market amount to fail")
    finally:
        broker.cleanup_streams()


def test_polymarket_market_buy_uses_custom_amount_not_quantity(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=999,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.MARKET,
        custom_params={"amount": "1.00", "price": "0.45", "order_type": "FAK"},
    )
    try:
        submitted = broker._submit_order(order)

        assert submitted.identifier == "market-order"
        assert broker._secure_client.market_orders[0].amount == 1.0
        assert broker._secure_client.market_orders[0].token_id == "111"
        assert broker._secure_client.market_order_kwargs[0]["options"].tick_size == "0.01"
        assert broker._secure_client.market_order_kwargs[0]["options"].neg_risk is True
    finally:
        broker.cleanup_streams()


def test_polymarket_market_fok_buy_and_sell_semantics(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    buy = Order(
        "unit",
        asset,
        quantity=999,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.MARKET,
        custom_params={"amount": "1.00", "price": "0.45", "order_type": "FOK"},
    )
    sell = Order(
        "unit",
        asset,
        quantity=3,
        side=Order.OrderSide.SELL,
        order_type=Order.OrderType.MARKET,
        custom_params={"price": "0.40", "order_type": "FOK"},
    )
    try:
        broker._submit_order(buy)
        broker._submit_order(sell)

        assert broker._secure_client.market_orders[0].amount == 1.0
        assert broker._secure_client.market_orders[0].side == "BUY"
        assert broker._secure_client.market_orders[1].amount == 3.0
        assert broker._secure_client.market_orders[1].side == "SELL"
        assert str(broker._secure_client.market_order_kwargs[0]["order_type"]).upper().endswith("FOK")
        assert broker._secure_client.balance_allowance_updates[-1].asset_type == "CONDITIONAL"
        assert broker._secure_client.balance_allowance_updates[-1].token_id == "111"
    finally:
        broker.cleanup_streams()


def test_polymarket_market_buy_notional_cap(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=1,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.MARKET,
        custom_params={"amount": "6.00", "price": "0.45", "order_type": "FAK"},
    )
    try:
        try:
            broker._submit_order(order)
        except ValueError as exc:
            assert "exceeds configured cap" in str(exc)
        else:
            raise AssertionError("Expected market order cap to fail")
    finally:
        broker.cleanup_streams()


def test_polymarket_limit_order_and_cancel(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=2,
        side=Order.OrderSide.BUY,
        limit_price=0.42,
        order_type=Order.OrderType.LIMIT,
        time_in_force="gtc",
    )
    try:
        submitted = broker._submit_order(order)
        broker.cancel_order(submitted)

        assert submitted.identifier == "limit-order"
        assert broker._secure_client.limit_orders
        assert broker._secure_client.limit_order_kwargs[0]["options"].tick_size == "0.01"
        assert broker._secure_client.limit_order_kwargs[0]["options"].neg_risk is True
        assert broker._secure_client.canceled
        assert submitted.status == Order.OrderStatus.CANCELED
    finally:
        broker.cleanup_streams()


def test_polymarket_gtd_limit_order_passes_expiration(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=2,
        side=Order.OrderSide.BUY,
        limit_price=0.42,
        order_type=Order.OrderType.LIMIT,
        time_in_force="gtd",
        custom_params={"expiration": 1_800_000_000},
    )
    try:
        broker._submit_order(order)

        assert broker._secure_client.limit_orders[0].expiration == 1_800_000_000
        assert str(broker._secure_client.limit_order_kwargs[0]["order_type"]).upper().endswith("GTD")
    finally:
        broker.cleanup_streams()


def test_polymarket_gtd_limit_order_requires_expiration(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=2,
        side=Order.OrderSide.BUY,
        limit_price=0.42,
        order_type=Order.OrderType.LIMIT,
        time_in_force="gtd",
    )
    try:
        try:
            broker._submit_order(order)
        except ValueError as exc:
            assert "GTD" in str(exc)
        else:
            raise AssertionError("Expected GTD without expiration to fail")
    finally:
        broker.cleanup_streams()


def test_polymarket_limit_order_supports_post_only(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=2,
        side=Order.OrderSide.BUY,
        limit_price=0.42,
        order_type=Order.OrderType.LIMIT,
        time_in_force="gtc",
        custom_params={"post_only": True},
    )
    try:
        broker._submit_order(order)

        assert broker._secure_client.limit_order_kwargs[0]["post_only"] is True
    finally:
        broker.cleanup_streams()


def test_polymarket_cancel_helpers_use_native_clob_methods(monkeypatch):
    broker = _broker(monkeypatch)
    order1 = Order("unit", Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT), 1, Order.OrderSide.BUY)
    order1.identifier = "order-1"
    order2 = Order("unit", Asset("222", asset_type=Asset.AssetType.PREDICTION_CONTRACT), 1, Order.OrderSide.SELL)
    order2.identifier = "order-2"
    try:
        broker.cancel_orders([order1, order2])
        broker.cancel_all_orders()
        broker.cancel_market_orders(market="0x" + "1" * 64, asset_id="111")

        assert broker._secure_client.cancel_many_payloads == [["order-1", "order-2"]]
        assert broker._secure_client.cancel_all_called is True
        assert broker._secure_client.cancel_market_payloads
        assert order1.status == Order.OrderStatus.CANCELED
        assert order2.status == Order.OrderStatus.CANCELED
    finally:
        broker.cleanup_streams()


def test_polymarket_recent_trades_from_data_api(monkeypatch):
    broker = _broker(monkeypatch)
    try:
        broker._secure_client.get_trades = lambda: None

        trades = broker.get_recent_trades(limit=5)

        assert trades[0]["id"] == "trade-1"
    finally:
        broker.cleanup_streams()


def test_polymarket_wraps_known_deposit_wallet_order_blocker(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=1,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.MARKET,
        custom_params={"amount": "1.00", "price": "0.45", "order_type": "FAK"},
    )
    broker._secure_client.create_and_post_market_order = lambda *_, **__: (_ for _ in ()).throw(
        RuntimeError("maker address not allowed, please use the deposit wallet flow")
    )
    try:
        try:
            broker._submit_order(order)
        except Exception as exc:
            assert "deposit-wallet flow" in str(exc) or "deposit wallet" in str(exc)
            assert "Raw Polymarket error" in str(exc)
        else:
            raise AssertionError("Expected platform order blocker to be surfaced")
    finally:
        broker.cleanup_streams()


def test_polymarket_wraps_post_only_rejection(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    order = Order(
        "unit",
        asset,
        quantity=5,
        side=Order.OrderSide.BUY,
        limit_price=0.80,
        order_type=Order.OrderType.LIMIT,
        time_in_force="gtc",
        custom_params={"post_only": True},
    )
    broker._secure_client.create_and_post_order = lambda *_, **__: (_ for _ in ()).throw(
        RuntimeError("invalid post-only order: order crosses book")
    )
    try:
        try:
            broker._submit_order(order)
        except Exception as exc:
            assert "post-only" in str(exc)
            assert "cross" in str(exc)
            assert "Raw Polymarket error" in str(exc)
        else:
            raise AssertionError("Expected post-only rejection to be wrapped")
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_user_event_dispatch(monkeypatch):
    broker = _broker(monkeypatch)
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    seen = []
    stream.add_action(broker.FILLED_ORDER)(lambda order, **_: seen.append(order.identifier))

    stream.handle_user_event({"id": "filled-1", "asset_id": "111", "side": "BUY", "status": "confirmed", "size": "1"})

    stream._process_queue_event(broker.FILLED_ORDER, {"order": broker._parse_broker_order({"id": "filled-1"}, "unit")})
    assert seen == ["filled-1"]


def test_polymarket_stream_events_process_through_broker_lifecycle(monkeypatch):
    broker = _broker(monkeypatch)
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    seen = []

    def fake_process_trade_event(order, event, **kwargs):
        seen.append((order.identifier, event, kwargs.get("price"), kwargs.get("filled_quantity")))

    broker._process_trade_event = fake_process_trade_event
    broker._register_stream_events()

    event = {
        "id": "filled-1",
        "asset_id": "111",
        "side": "BUY",
        "status": "matched",
        "price": "0.42",
        "size": "2",
        "updated_at": "2026-07-01T00:00:00Z",
    }
    stream.handle_user_event(event)
    duplicate = dict(event)
    duplicate["updated_at"] = "2026-07-01T00:00:01Z"
    stream.handle_user_event(duplicate)

    while not stream._queue.empty():
        queued_event, payload = stream._queue.get_nowait()
        stream._process_queue_event(queued_event, payload)
        stream._queue.task_done()

    assert seen == [("filled-1", broker.FILLED_ORDER, 0.42, 2.0)]


def test_polymarket_user_stream_waits_until_events_can_route(monkeypatch):
    broker = _broker(monkeypatch)
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    try:
        broker._subscribers = []
        broker._strategy_name = ""
        assert stream._can_route_user_events() is False

        broker.set_strategy_name("unit")
        assert stream._can_route_user_events() is True
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_subscription_payloads():
    market_payload = PolymarketCLOBStream._market_subscription_payload(["111", "222"])
    user_payload = PolymarketCLOBStream._user_subscription_payload(
        {"apiKey": "key", "secret": "secret", "passphrase": "passphrase"}
    )

    assert market_payload == {"assets_ids": ["111", "222"], "type": "market", "custom_feature_enabled": True}
    assert user_payload["type"] == "user"
    assert user_payload["auth"]["apiKey"] == "key"


def test_polymarket_stream_incremental_partial_fills_and_cancellation(monkeypatch):
    broker = _broker(monkeypatch)
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    seen = []

    def fake_process_trade_event(order, event, **kwargs):
        seen.append((order.identifier, event, kwargs.get("price"), kwargs.get("filled_quantity")))

    broker._process_trade_event = fake_process_trade_event
    broker._register_stream_events()
    try:
        events = [
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.4",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.7",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "1.0",
            },
            {
                "event_type": "order",
                "type": "CANCELLATION",
                "id": "ord-2",
                "asset_id": "111",
                "side": "SELL",
                "price": "0.55",
                "original_size": "10",
                "size_matched": "3",
            },
            {
                "event_type": "order",
                "type": "CANCELLATION",
                "id": "ord-3",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.40",
                "original_size": "5",
                "size_matched": "0",
            },
        ]
        for ev in events:
            stream.handle_user_event(ev)

        while not stream._queue.empty():
            queued_event, payload = stream._queue.get_nowait()
            stream._process_queue_event(queued_event, payload)
            stream._queue.task_done()

        assert seen == [
            ("ord-1", broker.NEW_ORDER, None, None),
            ("ord-1", broker.PARTIALLY_FILLED_ORDER, 0.42, 0.4),
            ("ord-1", broker.PARTIALLY_FILLED_ORDER, 0.42, 0.3),
            ("ord-1", broker.FILLED_ORDER, 0.42, 0.3),
            ("ord-2", broker.PARTIALLY_FILLED_ORDER, 0.55, 3.0),
            ("ord-2", broker.CANCELED_ORDER, None, None),
            ("ord-3", broker.CANCELED_ORDER, None, None),
        ]
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_deduplicates_matched_mined_confirmed_lifecycle(monkeypatch):
    broker = _broker(monkeypatch)
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    seen = []

    def fake_process_trade_event(order, event, **kwargs):
        seen.append((order.identifier, event, kwargs.get("price"), kwargs.get("filled_quantity")))

    broker._process_trade_event = fake_process_trade_event
    broker._register_stream_events()
    try:
        for stage in ("MATCHED", "MINED", "CONFIRMED"):
            stream.handle_user_event(
                {
                    "id": "ord-settle-1",
                    "asset_id": "111",
                    "side": "BUY",
                    "status": stage,
                    "price": "0.42",
                    "size": "5",
                }
            )

        while not stream._queue.empty():
            queued_event, payload = stream._queue.get_nowait()
            stream._process_queue_event(queued_event, payload)
            stream._queue.task_done()

        assert seen == [("ord-settle-1", broker.FILLED_ORDER, 0.42, 5.0)]
    finally:
        broker.cleanup_streams()


def test_polymarket_batch_limit_orders_sync_sell_allowance_and_builder_code(monkeypatch):
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
    broker = Polymarket(
        {
            "WALLET_ADDRESS": "0xwallet",
            "BUILDER_CODE": "builder-xyz",
        },
        data_source=PolymarketData(client=FakeMarketDataClient()),
        secure_client=FakeSecureClient(),
        data_api_client=FakeDataClient(),
        connect_stream=False,
    )
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    orders = [
        Order("unit", asset, quantity=2, side=Order.OrderSide.SELL, limit_price=0.45, order_type=Order.OrderType.LIMIT),
        Order("unit", asset, quantity=3, side=Order.OrderSide.SELL, limit_price=0.46, order_type=Order.OrderType.LIMIT),
        Order("unit", asset, quantity=4, side=Order.OrderSide.BUY, limit_price=0.40, order_type=Order.OrderType.LIMIT),
    ]
    try:
        submitted = broker.submit_orders(orders, batch=True)

        assert [o.identifier for o in submitted] == ["batch-1", "batch-2", "batch-3"]
        assert len(broker._secure_client.balance_allowance_updates) == 1
        assert broker._secure_client.balance_allowance_updates[0].asset_type == "CONDITIONAL"
        assert broker._secure_client.balance_allowance_updates[0].token_id == "111"
        assert all(
            getattr(created_args, "builder_code", None) == "builder-xyz"
            for created_args, _ in broker._secure_client.created_orders
        )
        posted_args, post_only = broker._secure_client.posted_batches[0]
        assert post_only is False
        assert len(posted_args) == 3
        assert all(str(arg.orderType).upper().endswith("GTC") for arg in posted_args)
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_accumulates_transactions_on_tracked_order_and_handles_full_queue(monkeypatch):
    import queue as queue_mod

    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    stream._queue = queue_mod.Queue(maxsize=1)
    stream.enqueue_timeout = 0.0
    broker.stream = stream
    broker._register_stream_events()
    try:
        placement = {
            "event_type": "order",
            "type": "PLACEMENT",
            "id": "ord-track-1",
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "1.0",
            "size_matched": "0",
        }
        partial_1 = {
            "event_type": "order",
            "type": "UPDATE",
            "id": "ord-track-1",
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "1.0",
            "size_matched": "0.4",
        }
        partial_2 = {
            "event_type": "order",
            "type": "UPDATE",
            "id": "ord-track-1",
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "1.0",
            "size_matched": "0.7",
        }
        final_fill = {
            "event_type": "order",
            "type": "UPDATE",
            "id": "ord-track-1",
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "1.0",
            "size_matched": "1.0",
        }

        # Enqueue placement (fills maxsize=1), then attempt partial_1 while queue is full:
        # partial_1 must NOT commit matched progress or dedupe key while rejected by full queue.
        stream.handle_user_event(placement)
        stream.handle_user_event(partial_1)
        assert "ord-track-1" not in stream._matched_qty_by_order

        # Drain placement through REAL Broker._process_trade_event, then retry partial_1 -> partial_2 -> final_fill
        ev, payload = stream._queue.get_nowait()
        stream._process_queue_event(ev, payload)
        stream._queue.task_done()

        for frame in (partial_1, partial_2, final_fill):
            stream.handle_user_event(frame)
            ev, payload = stream._queue.get_nowait()
            stream._process_queue_event(ev, payload)
            stream._queue.task_done()

        tracked = broker.get_tracked_order("ord-track-1")
        assert tracked is not None
        assert len(tracked.transactions) == 3
        assert [t.quantity for t in tracked.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.3),
            pytest.approx(0.3),
        ]
        assert sum(t.quantity for t in tracked.transactions) == pytest.approx(1.0)
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_reconciles_trade_and_order_events_under_one_execution_identity(monkeypatch):
    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()
    try:
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "1.0",
            "size_matched": "0.4",
            "status": "live",
        }
        events = [
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-u-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0",
            },
            # Order UPDATE arrives first for the first 0.4 fill
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-u-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.4",
            },
            # Corresponding trade T1 arrives across MATCHED -> RETRYING -> MINED -> CONFIRMED
            {
                "event_type": "trade",
                "id": "T1",
                "taker_order_id": "ord-u-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "MATCHED",
            },
            {
                "event_type": "trade",
                "id": "T1",
                "taker_order_id": "ord-u-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "RETRYING",
            },
            {
                "event_type": "trade",
                "id": "T1",
                "taker_order_id": "ord-u-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "CONFIRMED",
            },
            # Second 0.4 fill: trade T2 arrives BEFORE the order UPDATE (and has identical 0.4 size)
            {
                "event_type": "trade",
                "id": "T2",
                "taker_order_id": "ord-u-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "MATCHED",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-u-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.8",
            },
            # Maker-side trade referencing resting maker order via maker_orders while taker belongs to counterparty
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-maker-1",
                "asset_id": "111",
                "side": "SELL",
                "price": "0.60",
                "original_size": "5.0",
                "size_matched": "0",
            },
            {
                "event_type": "trade",
                "id": "T-maker-1",
                "trader_side": "MAKER",
                "taker_order_id": "counterparty-taker-99",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.60",
                "size": "5.0",
                "status": "MATCHED",
                "maker_orders": [
                    {
                        "order_id": "ord-maker-1",
                        "maker_address": "0xwallet",
                        "asset_id": "111",
                        "side": "SELL",
                        "price": "0.60",
                        "matched_amount": "2.5",
                    }
                ],
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-maker-1",
                "asset_id": "111",
                "side": "SELL",
                "price": "0.60",
                "original_size": "5.0",
                "size_matched": "2.5",
            },
        ]

        for ev in events:
            stream.handle_user_event(ev)
            while not stream._queue.empty():
                q_ev, q_payload = stream._queue.get_nowait()
                stream._process_queue_event(q_ev, q_payload)
                stream._queue.task_done()

        tracked_taker = broker.get_tracked_order("ord-u-1")
        assert tracked_taker is not None
        assert broker.get_tracked_order("T1") is None
        assert broker.get_tracked_order("T2") is None
        assert [t.quantity for t in tracked_taker.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.4),
        ]

        tracked_maker = broker.get_tracked_order("ord-maker-1")
        assert tracked_maker is not None
        assert broker.get_tracked_order("counterparty-taker-99") is None
        assert [t.quantity for t in tracked_maker.transactions] == [pytest.approx(2.5)]
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_cancellation_reconciles_outstanding_matched_delta_with_queue_retry(monkeypatch):
    import queue as queue_mod

    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    stream._queue = queue_mod.Queue(maxsize=1)
    stream.enqueue_timeout = 0.0
    broker.stream = stream
    broker._register_stream_events()
    try:
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-cancel-delta",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-cancel-delta",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.4",
            },
        ):
            stream.handle_user_event(frame)
            q_ev, q_payload = stream._queue.get_nowait()
            stream._process_queue_event(q_ev, q_payload)
            stream._queue.task_done()

        cancel_with_new_fill = {
            "event_type": "order",
            "type": "CANCELLATION",
            "id": "ord-cancel-delta",
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "1.0",
            "size_matched": "0.7",
        }
        blocker_placement = {
            "event_type": "order",
            "type": "PLACEMENT",
            "id": "ord-blocker",
            "asset_id": "111",
            "side": "BUY",
            "price": "0.40",
            "original_size": "2.0",
            "size_matched": "0",
        }
        # Occupy the single queue slot so cancel_with_new_fill sees a full queue and defers all state commits.
        stream.handle_user_event(blocker_placement)
        stream.handle_user_event(cancel_with_new_fill)
        assert stream._matched_qty_by_order["ord-cancel-delta"] == broker._decimal("0.4")

        q_ev, q_payload = stream._queue.get_nowait()
        stream._process_queue_event(q_ev, q_payload)
        stream._queue.task_done()

        # With only 1 queue slot free (maxsize=1), a single handle_user_event call must enqueue both the
        # +0.3 partial fill and CANCELED_ORDER atomically in fill-then-cancellation order.
        stream.handle_user_event(cancel_with_new_fill)
        assert stream._matched_qty_by_order["ord-cancel-delta"] == broker._decimal("0.7")
        q_ev, q_payload = stream._queue.get_nowait()
        stream._process_queue_event(q_ev, q_payload)
        stream._queue.task_done()
        assert stream._queue.empty()

        tracked = broker.get_tracked_order("ord-cancel-delta")
        assert tracked is not None
        assert tracked.is_canceled()
        assert [t.quantity for t in tracked.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.3),
        ]
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_trade_stub_remains_nonterminal_until_authoritative_order_total(monkeypatch):
    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()
    try:
        def _drain():
            while not stream._queue.empty():
                q_ev, q_payload = stream._queue.get_nowait()
                stream._process_queue_event(q_ev, q_payload)
                stream._queue.task_done()

        # Two trade frames arrive before any order frame (original_size unknown).
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-stub-1",
                "taker_order_id": "ord-stub-5",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "MATCHED",
            }
        )
        _drain()
        stub = broker.get_tracked_order("ord-stub-5")
        assert stub is not None
        assert not stub.is_filled()
        assert "ord-stub-5" in stream._trade_stub_orders

        # Second trade without original_size must NOT overwrite stub quantity to 1.0 or emit terminal FILLED_ORDER.
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-stub-2",
                "taker_order_id": "ord-stub-5",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "1.0",
                "status": "MATCHED",
            }
        )
        _drain()
        assert not stub.is_filled()
        assert "ord-stub-5" in stream._trade_stub_orders
        assert [t.quantity for t in stub.transactions] == [pytest.approx(2.0), pytest.approx(1.0)]

        # Authoritative order update supplies original_size=5.0 and clears the stub without double-counting 3.0.
        stream.handle_user_event(
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-stub-5",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "5.0",
                "size_matched": "3.0",
                "associate_trades": ["T-stub-1", "T-stub-2"],
            }
        )
        _drain()
        assert "ord-stub-5" not in stream._trade_stub_orders
        assert stub.quantity == pytest.approx(5.0)
        assert not stub.is_filled()

        # Final 2.0-share trade reaches known 5.0 total and transitions to FILLED_ORDER.
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-stub-3",
                "taker_order_id": "ord-stub-5",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "MATCHED",
            }
        )
        _drain()
        assert stub.is_filled()
        assert [t.quantity for t in stub.transactions] == [
            pytest.approx(2.0),
            pytest.approx(1.0),
            pytest.approx(2.0),
        ]

        # Second case: all fills arrive via trade-only frames first, then terminal order UPDATE confirms original_size.
        for tid, sz in (("T-full-1", "2.0"), ("T-full-2", "3.0")):
            stream.handle_user_event(
                {
                    "event_type": "trade",
                    "id": tid,
                    "taker_order_id": "ord-stub-complete",
                    "asset_id": "111",
                    "side": "BUY",
                    "price": "0.50",
                    "size": sz,
                    "status": "MATCHED",
                }
            )
            _drain()
        stub_complete = broker.get_tracked_order("ord-stub-complete")
        assert stub_complete is not None
        assert not stub_complete.is_filled()

        stream.handle_user_event(
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-stub-complete",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.50",
                "original_size": "5.0",
                "size_matched": "5.0",
            }
        )
        _drain()
        assert stub_complete.is_filled()
        assert [t.quantity for t in stub_complete.transactions] == [pytest.approx(2.0), pytest.approx(3.0)]
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_maker_legs_require_positive_ownership_when_wallet_unconfigured(monkeypatch):
    import pytest

    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
    monkeypatch.delenv("POLYMARKET_WALLET_ADDRESS", raising=False)
    monkeypatch.delenv("POLYMARKET_OWNER_ADDRESS", raising=False)
    broker = Polymarket(
        {},
        data_source=PolymarketData(client=FakeMarketDataClient()),
        secure_client=FakeSecureClient(),
        data_api_client=FakeDataClient(),
        connect_stream=False,
    )
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()
    try:
        assert broker._position_query_addresses() == []

        def _drain():
            while not stream._queue.empty():
                q_ev, q_payload = stream._queue.get_nowait()
                stream._process_queue_event(q_ev, q_payload)
                stream._queue.task_done()

        stream.handle_user_event(
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-local-maker",
                "asset_id": "111",
                "side": "SELL",
                "price": "0.60",
                "original_size": "5.0",
                "size_matched": "0",
            }
        )
        _drain()

        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-multi-maker",
                "trader_side": "MAKER",
                "taker_order_id": "ord-counterparty-taker",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.60",
                "size": "5.0",
                "status": "MATCHED",
                "maker_orders": [
                    {
                        "order_id": "ord-local-maker",
                        "maker_address": "0xlocalfunder",
                        "asset_id": "111",
                        "side": "SELL",
                        "price": "0.60",
                        "matched_amount": "2.0",
                    },
                    {
                        "order_id": "ord-unrelated-maker",
                        "maker_address": "0xstranger",
                        "asset_id": "111",
                        "side": "SELL",
                        "price": "0.60",
                        "matched_amount": "3.0",
                    },
                ],
            }
        )
        _drain()

        local_maker = broker.get_tracked_order("ord-local-maker")
        assert local_maker is not None
        assert [t.quantity for t in local_maker.transactions] == [pytest.approx(2.0)]
        assert broker.get_tracked_order("ord-unrelated-maker") is None
        assert broker.get_tracked_order("ord-counterparty-taker") is None
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_failed_trade_does_not_reject_still_live_order(monkeypatch):
    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()
    try:
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "10.0",
            "size_matched": "0",
            "status": "live",
        }

        def _drain():
            while not stream._queue.empty():
                q_ev, q_payload = stream._queue.get_nowait()
                stream._process_queue_event(q_ev, q_payload)
                stream._queue.task_done()

        stream.handle_user_event(
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-live-10",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "10.0",
                "size_matched": "0",
            }
        )
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-fail-1",
                "taker_order_id": "ord-live-10",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "MATCHED",
            }
        )
        _drain()
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-fail-1",
                "taker_order_id": "ord-live-10",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "FAILED",
            }
        )
        _drain()

        tracked = broker.get_tracked_order("ord-live-10")
        assert tracked is not None
        assert tracked.status != broker.ERROR_ORDER
        assert tracked not in broker._error_orders.get_list()
        assert stream._matched_qty_by_order["ord-live-10"] == broker._decimal("0")
        assert tracked.transactions == []

        # Replacement trade for 2.0 shares is counted rather than suppressed by the rolled-back failed trade.
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-retry-2",
                "taker_order_id": "ord-live-10",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "CONFIRMED",
            }
        )
        _drain()
        assert stream._matched_qty_by_order["ord-live-10"] == broker._decimal("2.0")
        assert [t.quantity for t in tracked.transactions] == [pytest.approx(2.0)]

        # If a failed trade coincides with get_order() reporting 3.0 shares matched from another trade B,
        # the stream must enqueue the 3.0 fill before advancing _matched_qty_by_order so B's UPDATE isn't lost.
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "10.0",
            "size_matched": "3.0",
            "status": "live",
        }
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-fail-remote-b",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "10.0",
                "size_matched": "0",
            },
            {
                "event_type": "trade",
                "id": "T-fail-a",
                "taker_order_id": "ord-fail-remote-b",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "MATCHED",
            },
            {
                "event_type": "trade",
                "id": "T-fail-a",
                "taker_order_id": "ord-fail-remote-b",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "FAILED",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-fail-remote-b",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "10.0",
                "size_matched": "3.0",
            },
        ):
            stream.handle_user_event(frame)
            _drain()
        remote_b = broker.get_tracked_order("ord-fail-remote-b")
        assert remote_b is not None
        assert [t.quantity for t in remote_b.transactions] == [pytest.approx(3.0)]

        # Actual order-level rejection still emits ERROR_ORDER.
        stream.handle_user_event(
            {
                "event_type": "order",
                "id": "ord-rejected-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "4.0",
                "status": "REJECTED",
            }
        )
        _drain()
        rejected = broker.get_tracked_order("ord-rejected-1")
        assert rejected is not None
        assert rejected.status == broker.ERROR_ORDER
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_counts_distinct_trade_after_missed_trade_and_order_update(monkeypatch):
    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()
    try:
        def _drain():
            while not stream._queue.empty():
                q_ev, q_payload = stream._queue.get_nowait()
                stream._process_queue_event(q_ev, q_payload)
                stream._queue.task_done()

        # Order 1 (unattributed order update): Trade A (0.4) missed, Order UPDATE A (0.4) arrives, then Trade B (0.3).
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-gap-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-gap-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.4",
            },
            {
                "event_type": "trade",
                "id": "TB",
                "taker_order_id": "ord-gap-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.3",
                "status": "MATCHED",
            },
        ):
            stream.handle_user_event(frame)
            _drain()

        gap_order = broker.get_tracked_order("ord-gap-1")
        assert gap_order is not None
        assert [t.quantity for t in gap_order.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.3),
        ]

        # Later cumulative order update for 0.7 must not emit a duplicate fill.
        stream.handle_user_event(
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-gap-1",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.7",
            }
        )
        _drain()
        assert [t.quantity for t in gap_order.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.3),
        ]

        # Order 2 (associate_trades attribution): equal-sized Trade B (0.4) after missed Trade A (0.4) still counts.
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-gap-assoc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-gap-assoc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.4",
                "associate_trades": ["TA"],
            },
            {
                "event_type": "trade",
                "id": "TB-equal",
                "taker_order_id": "ord-gap-assoc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "MATCHED",
            },
            {
                "event_type": "trade",
                "id": "TA",
                "taker_order_id": "ord-gap-assoc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "CONFIRMED",
            },
        ):
            stream.handle_user_event(frame)
            _drain()

        assoc_order = broker.get_tracked_order("ord-gap-assoc")
        assert assoc_order is not None
        assert [t.quantity for t in assoc_order.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.4),
        ]

        # Order 3 (no associate_trades on UPDATE, UPDATE's trade never arrives on WS, authenticated get_trades
        # identifies both the missed 0.4 trade and the distinct equal-size 0.4 trade): applied progress reaches 0.8.
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.42",
            "original_size": "1.0",
            "size_matched": "0.8" if oid == "ord-gap-unattrib-eq" else "2.0",
            "status": "live",
        }
        broker._secure_client.get_trades = lambda: [
            {
                "id": "T-missed-04",
                "taker_order_id": "ord-gap-unattrib-eq",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "CONFIRMED",
                "match_time": "1700000001",
            },
            {
                "id": "T-distinct-04",
                "taker_order_id": "ord-gap-unattrib-eq",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "MATCHED",
                "match_time": "1700000002",
            },
        ]
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-gap-unattrib-eq",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-gap-unattrib-eq",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "1.0",
                "size_matched": "0.4",
            },
            {
                "event_type": "trade",
                "id": "T-distinct-04",
                "taker_order_id": "ord-gap-unattrib-eq",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "0.4",
                "status": "MATCHED",
            },
        ):
            stream.handle_user_event(frame)
            _drain()

        eq_unattrib = broker.get_tracked_order("ord-gap-unattrib-eq")
        assert eq_unattrib is not None
        assert stream._matched_qty_by_order["ord-gap-unattrib-eq"] == broker._decimal("0.8")
        assert [t.quantity for t in eq_unattrib.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.4),
        ]

        # Order 4 (empty associate_trades=[] treated identically to missing attribution):
        # same 2.0-share execution confirmed by authoritative size_matched=2.0 must not double-count to 4.0.
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-empty-assoc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "5.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-empty-assoc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "original_size": "5.0",
                "size_matched": "2.0",
                "associate_trades": [],
            },
            {
                "event_type": "trade",
                "id": "T-same-2",
                "taker_order_id": "ord-empty-assoc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.42",
                "size": "2.0",
                "status": "MATCHED",
            },
        ):
            stream.handle_user_event(frame)
            _drain()

        empty_assoc = broker.get_tracked_order("ord-empty-assoc")
        assert empty_assoc is not None
        assert [t.quantity for t in empty_assoc.transactions] == [pytest.approx(2.0)]
    finally:
        broker.cleanup_streams()


def test_polymarket_batch_cache_hit_keeps_trade_partial_and_unconfirmed_subbatch_stays_unclosed(monkeypatch):
    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    orders = [
        Order("unit", asset, quantity=5, side=Order.OrderSide.BUY, limit_price=0.40, order_type=Order.OrderType.LIMIT),
        Order("unit", asset, quantity=4, side=Order.OrderSide.BUY, limit_price=0.41, order_type=Order.OrderType.LIMIT),
        Order(
            "unit",
            asset,
            quantity=3,
            side=Order.OrderSide.BUY,
            limit_price=0.42,
            order_type=Order.OrderType.LIMIT,
            custom_params={"post_only": True},
        ),
    ]

    def fake_post_orders(post_args, post_only=False):
        broker._secure_client.posted_batches.append((post_args, post_only))
        if not post_only:
            # Return only the first accepted row (with verified order fields; omitting the second row).
            return [
                {
                    "success": True,
                    "errorMsg": "",
                    "orderID": "batch-cached-5",
                    "status": "live",
                    "asset_id": "111",
                    "side": "BUY",
                    "price": "0.40",
                    "original_size": "5",
                }
            ]
        raise TimeoutError("Read timed out waiting for Polymarket post_orders")

    broker._secure_client.post_orders = fake_post_orders
    try:
        submitted = broker.submit_orders(orders, batch=True)
        assert len(submitted) == 3
        assert submitted[0].identifier == "batch-cached-5"
        assert submitted[0].status == Order.OrderStatus.OPEN
        # Omitted row and timed-out second sub-batch must NOT be marked as clean refusals or terminal ERROR.
        assert submitted[1].status == Order.OrderStatus.UNKNOWN
        assert getattr(submitted[1], "_submit_cleanly_refused", False) is False
        assert not submitted[1]._closed_event.is_set()
        assert submitted[2].status == Order.OrderStatus.UNKNOWN
        assert getattr(submitted[2], "_submit_cleanly_refused", False) is False
        assert not submitted[2]._closed_event.is_set()
        assert len(broker._unconfirmed_batch_orders) == 2

        # A 2-share trade arriving for batch-cached-5 BEFORE PLACEMENT must stay PARTIALLY_FILLED, not FILLED.
        assert "batch-cached-5" in broker._recent_order_cache
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-pre-place-2",
                "taker_order_id": "batch-cached-5",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.40",
                "size": "2.0",
                "status": "MATCHED",
            }
        )
        while not stream._queue.empty():
            q_ev, q_payload = stream._queue.get_nowait()
            stream._process_queue_event(q_ev, q_payload)
            stream._queue.task_done()

        tracked = broker.get_tracked_order("batch-cached-5")
        assert tracked is not None
        assert not tracked.is_filled()
        assert [t.quantity for t in tracked.transactions] == [pytest.approx(2.0)]

        # PLACEMENT supplies authoritative original_size=5.0, then final 3.0-share trade closes it at 5.0.
        for frame in (
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "batch-cached-5",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.40",
                "original_size": "5.0",
                "size_matched": "2.0",
                "associate_trades": ["T-pre-place-2"],
            },
            {
                "event_type": "trade",
                "id": "T-finish-3",
                "taker_order_id": "batch-cached-5",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.40",
                "size": "3.0",
                "status": "CONFIRMED",
            },
        ):
            stream.handle_user_event(frame)
            while not stream._queue.empty():
                q_ev, q_payload = stream._queue.get_nowait()
                stream._process_queue_event(q_ev, q_payload)
                stream._queue.task_done()

        assert tracked.is_filled()
        assert [t.quantity for t in tracked.transactions] == [
            pytest.approx(2.0),
            pytest.approx(3.0),
        ]
    finally:
        broker.cleanup_streams()


def test_polymarket_batch_orders_preserve_per_order_post_only_and_partial_rejections(monkeypatch):
    broker = _broker(monkeypatch)
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    orders = [
        Order("unit", asset, quantity=2, side=Order.OrderSide.BUY, limit_price=0.40, order_type=Order.OrderType.LIMIT),
        Order(
            "unit",
            asset,
            quantity=3,
            side=Order.OrderSide.BUY,
            limit_price=0.45,
            order_type=Order.OrderType.LIMIT,
            custom_params={"post_only": True},
        ),
        Order("unit", asset, quantity=4, side=Order.OrderSide.SELL, limit_price=0.50, order_type=Order.OrderType.LIMIT),
    ]

    def fake_post_orders(post_args, post_only=False):
        broker._secure_client.posted_batches.append((post_args, post_only))
        if not post_only:
            return [
                {"success": True, "errorMsg": "", "orderID": "batch-open-1", "status": "live"},
                {"success": True, "errorMsg": "", "orderID": "batch-open-3", "status": "live"},
            ]
        return [
            {
                "success": False,
                "errorMsg": "invalid post-only order: order crosses book",
                "orderID": "",
                "status": "",
            }
        ]

    broker._secure_client.post_orders = fake_post_orders
    try:
        submitted = broker.submit_orders(orders, batch=True)

        assert len(broker._secure_client.posted_batches) == 2
        assert [(len(args), flag) for args, flag in broker._secure_client.posted_batches] == [
            (2, False),
            (1, True),
        ]
        assert len(submitted) == 3
        assert submitted[0].identifier == "batch-open-1"
        assert submitted[0].status == Order.OrderStatus.OPEN
        assert submitted[1].status == Order.OrderStatus.ERROR
        assert "order crosses book" in (submitted[1].error_message or "")
        assert submitted[2].identifier == "batch-open-3"
        assert submitted[2].status == Order.OrderStatus.OPEN
    finally:
        broker.cleanup_streams()


def test_polymarket_terminal_fill_reopens_on_failed_settlement_and_reverses_order_update_attributed_trade(monkeypatch):
    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()

    def _drain():
        while not stream._queue.empty():
            q_ev, q_payload = stream._queue.get_nowait()
            stream._process_queue_event(q_ev, q_payload)
            stream._queue.task_done()

    try:
        # 1) Terminal 2-of-2 fill moves order into _filled_orders and closes it; failed settlement with LIVE 0-matched
        #    reopens it to NEW (clearing _filled_orders, _closed_event, and _terminal_filled_orders).
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.60",
            "original_size": "2.0",
            "size_matched": "0",
            "status": "live",
        }
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-reopen-2",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.60",
                "original_size": "2.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-reopen-2",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.60",
                "original_size": "2.0",
                "size_matched": "2.0",
                "associate_trades": ["T-first-order-upd"],
            },
            {
                "event_type": "trade",
                "id": "T-first-order-upd",
                "taker_order_id": "ord-reopen-2",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.60",
                "size": "2.0",
                "status": "MATCHED",
            },
        ):
            stream.handle_user_event(frame)
            _drain()

        reopened = broker.get_tracked_order("ord-reopen-2")
        assert reopened is not None
        assert reopened in broker._filled_orders.get_list()
        assert reopened.is_filled()
        assert reopened._closed_event.is_set()
        assert [t.quantity for t in reopened.transactions] == [pytest.approx(2.0)]

        # Trade A fails after order UPDATE arrived first; reversal removes the 2 shares once and reopens the order.
        stream.handle_user_event(
            {
                "event_type": "trade",
                "id": "T-first-order-upd",
                "taker_order_id": "ord-reopen-2",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.60",
                "size": "2.0",
                "status": "FAILED",
            }
        )
        _drain()
        assert reopened.transactions == []
        assert reopened not in broker._filled_orders.get_list()
        assert reopened in broker._new_orders.get_list()
        assert not reopened.is_filled()
        assert not reopened._closed_event.is_set()
        assert "ord-reopen-2" not in stream._terminal_filled_orders

        # Replacement 2-share trade at execution price 0.45 (below 0.60 limit) leaves exactly 2 shares at 0.45.
        broker._secure_client.get_trades = lambda: [
            {
                "id": "T-rep-045",
                "taker_order_id": "ord-catchup-px",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.45",
                "size": "3.0",
                "status": "CONFIRMED",
                "match_time": "1700000010",
            }
        ]
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.60",
            "original_size": "5.0",
            "size_matched": "3.0",
            "status": "canceled" if oid == "ord-catchup-canceled" else "live",
        }
        for oid in ("ord-catchup-px", "ord-catchup-canceled"):
            broker._secure_client.get_trades = lambda cur_oid=oid: [
                {
                    "id": f"T-rep-{cur_oid}",
                    "taker_order_id": cur_oid,
                    "asset_id": "111",
                    "side": "BUY",
                    "price": "0.45",
                    "size": "3.0",
                    "status": "CONFIRMED",
                    "match_time": "1700000010",
                }
            ]
            for frame in (
                {
                    "event_type": "order",
                    "type": "PLACEMENT",
                    "id": oid,
                    "asset_id": "111",
                    "side": "BUY",
                    "price": "0.60",
                    "original_size": "5.0",
                    "size_matched": "0",
                },
                {
                    "event_type": "trade",
                    "id": f"T-fail-{oid}",
                    "taker_order_id": oid,
                    "asset_id": "111",
                    "side": "BUY",
                    "price": "0.60",
                    "size": "2.0",
                    "status": "MATCHED",
                },
                {
                    "event_type": "trade",
                    "id": f"T-fail-{oid}",
                    "taker_order_id": oid,
                    "asset_id": "111",
                    "side": "BUY",
                    "price": "0.60",
                    "size": "2.0",
                    "status": "FAILED",
                },
            ):
                stream.handle_user_event(frame)
                _drain()
            caught = broker.get_tracked_order(oid)
            assert caught is not None
            assert [(t.quantity, t.price) for t in caught.transactions] == [
                (pytest.approx(3.0), pytest.approx(0.45))
            ]
            if oid == "ord-catchup-canceled":
                assert caught in broker._canceled_orders.get_list()
    finally:
        broker.cleanup_streams()


def test_polymarket_stream_unattributed_excess_and_newer_rest_assoc_and_broker_sync_dedup(monkeypatch):
    import pytest

    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()

    def _drain():
        while not stream._queue.empty():
            q_ev, q_payload = stream._queue.get_nowait()
            stream._process_queue_event(q_ev, q_payload)
            stream._queue.task_done()

    try:
        # 1) Unattributed UPDATE books A (0.4 @ 0.40); before A's delayed 0.4 frame arrives, B (0.3 @ 0.55) executes
        #    and REST get_order omits associate_trades (size_matched=0.7). A's delayed frame must NOT book B's 0.3
        #    at A's 0.40 price; B's own frame must book 0.3 @ 0.55.
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.40",
            "original_size": "1.0",
            "size_matched": "0.7",
            "status": "live",
        }
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-no-excess-hijack",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.40",
                "original_size": "1.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-no-excess-hijack",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.40",
                "original_size": "1.0",
                "size_matched": "0.4",
            },
            {
                "event_type": "trade",
                "id": "TA-delayed",
                "taker_order_id": "ord-no-excess-hijack",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.40",
                "size": "0.4",
                "status": "MATCHED",
            },
            {
                "event_type": "trade",
                "id": "TB-real",
                "taker_order_id": "ord-no-excess-hijack",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.55",
                "size": "0.3",
                "status": "MATCHED",
            },
        ):
            stream.handle_user_event(frame)
            _drain()

        no_hijack = broker.get_tracked_order("ord-no-excess-hijack")
        assert no_hijack is not None
        assert [(t.quantity, t.price) for t in no_hijack.transactions] == [
            (pytest.approx(0.4), pytest.approx(0.40)),
            (pytest.approx(0.3), pytest.approx(0.55)),
        ]

        # 2) Newer REST associate_trades=["TA","TB","TC"] (total 0.9) seen while handling TB (0.3) after unattributed
        #    TA (0.4) must NOT pre-mark TC (0.2) as applied; TC's 0.2 frame still books to 0.9.
        broker._secure_client.get_order = lambda oid: {
            "id": oid,
            "asset_id": "111",
            "side": "BUY",
            "price": "0.50",
            "original_size": "1.0",
            "size_matched": "0.9",
            "associate_trades": ["TA", "TB", "TC"],
            "status": "live",
        }
        for frame in (
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-assoc-abc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.50",
                "original_size": "1.0",
                "size_matched": "0",
            },
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-assoc-abc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.50",
                "original_size": "1.0",
                "size_matched": "0.4",
            },
            {
                "event_type": "trade",
                "id": "TB",
                "taker_order_id": "ord-assoc-abc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.50",
                "size": "0.3",
                "status": "MATCHED",
            },
            {
                "event_type": "trade",
                "id": "TC",
                "taker_order_id": "ord-assoc-abc",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.50",
                "size": "0.2",
                "status": "MATCHED",
            },
        ):
            stream.handle_user_event(frame)
            _drain()

        abc_order = broker.get_tracked_order("ord-assoc-abc")
        assert abc_order is not None
        assert [t.quantity for t in abc_order.transactions] == [
            pytest.approx(0.4),
            pytest.approx(0.3),
            pytest.approx(0.2),
        ]

        # 3) Broker._reconcile_cumulative_execution (including between enqueue and drain) must not double-count.
        stream.handle_user_event(
            {
                "event_type": "order",
                "type": "PLACEMENT",
                "id": "ord-sync-dedup",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.50",
                "original_size": "5.0",
                "size_matched": "0",
            }
        )
        _drain()
        synced_order = broker.get_tracked_order("ord-sync-dedup")
        assert synced_order is not None
        # Enqueue WS terminal UPDATE first, then run Broker._reconcile_cumulative_execution BEFORE draining queue!
        stream.handle_user_event(
            {
                "event_type": "order",
                "type": "UPDATE",
                "id": "ord-sync-dedup",
                "asset_id": "111",
                "side": "BUY",
                "price": "0.50",
                "original_size": "5.0",
                "size_matched": "5.0",
                "status": "MATCHED",
            }
        )
        assert broker._reconcile_cumulative_execution(synced_order, 5.0, 0.50, terminal=True) is True
        _drain()
        assert [t.quantity for t in synced_order.transactions] == [pytest.approx(5.0)]
    finally:
        broker.cleanup_streams()


def test_polymarket_short_batch_response_prevents_misattribution_and_recovers_unconfirmed_exchange_id(monkeypatch):
    broker = _broker(monkeypatch)
    broker.set_strategy_name("unit")
    stream = PolymarketCLOBStream(broker, use_websocket=False)
    broker.stream = stream
    broker._register_stream_events()
    asset = Asset("111", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
    orders = [
        Order("unit", asset, quantity=2, side=Order.OrderSide.BUY, limit_price=0.40, order_type=Order.OrderType.LIMIT),
        Order("unit", asset, quantity=3, side=Order.OrderSide.BUY, limit_price=0.41, order_type=Order.OrderType.LIMIT),
        Order("unit", asset, quantity=4, side=Order.OrderSide.BUY, limit_price=0.42, order_type=Order.OrderType.LIMIT),
    ]

    # Short 2-row response omits order A (idx 0) and returns rows without identity for B and C:
    # must NOT positionally assign B's ID to A; all 3 start unconfirmed and recover their real IDs via polling/cancel.
    broker._secure_client.post_orders = lambda post_args, post_only=False: [
        {"success": True, "errorMsg": "", "orderID": "exch-B", "status": "live"},
        {"success": True, "errorMsg": "", "orderID": "exch-C", "status": "live"},
    ]
    broker._secure_client.get_open_orders = lambda: [
        {"id": "exch-A", "asset_id": "111", "side": "BUY", "price": "0.40", "original_size": "2", "status": "live"},
        {"id": "exch-B", "asset_id": "111", "side": "BUY", "price": "0.41", "original_size": "3", "status": "live"},
        {"id": "exch-C", "asset_id": "111", "side": "BUY", "price": "0.42", "original_size": "4", "status": "live"},
    ]
    try:
        submitted = broker.submit_orders(orders, batch=True)
        assert [o.status for o in submitted] == [
            Order.OrderStatus.UNKNOWN,
            Order.OrderStatus.UNKNOWN,
            Order.OrderStatus.UNKNOWN,
        ]
        assert submitted[0].identifier != "exch-B"

        # Canceling submitted[0] before polling reconciles its exchange ID via open orders and cancels "exch-A".
        broker.cancel_order(submitted[0])
        canceled_arg = broker._secure_client.canceled[-1]
        canceled_id = getattr(canceled_arg, "orderID", canceled_arg)
        assert canceled_id == "exch-A"
        assert submitted[0].identifier == "exch-A"
        assert submitted[1].identifier == "exch-B"
        assert submitted[2].identifier == "exch-C"
    finally:
        broker.cleanup_streams()
