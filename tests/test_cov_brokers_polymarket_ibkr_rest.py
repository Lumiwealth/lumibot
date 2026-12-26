from __future__ import annotations

import asyncio
import datetime as dt
import json
import sys
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lumibot.brokers.broker import Broker, LumibotBrokerAPIError


@pytest.fixture(autouse=True)
def _disable_broker_orders_thread(monkeypatch):
    """Prevent Broker.__init__ from spawning lingering daemon order-polling threads."""
    monkeypatch.setattr(Broker, "_start_orders_thread", lambda self: None)
from lumibot.brokers.interactive_brokers_rest import (
    InteractiveBrokersREST,
    _floor_to_increment,
    colored as ibkr_colored,
)
from lumibot.brokers.polymarket import (
    Polymarket,
    PolymarketCLOBStream,
    PolymarketCredentialStore,
)
from lumibot.data_sources.polymarket_data import PolymarketData
from lumibot.entities import Asset, Order, Position
from lumibot.trading_builtins import PollingStream


# =============================================================================
# 1. lumibot/brokers/polymarket.py
# =============================================================================


class FakeHTTPResponse:
    def __init__(self, data, raise_err=None):
        self._data = data
        self._raise_err = raise_err

    def raise_for_status(self):
        if self._raise_err:
            raise self._raise_err

    def json(self):
        return self._data


class FakePolymarketData(PolymarketData):
    def __init__(self, tick_size=Decimal("0.01"), order_book=None):
        super().__init__(client=MagicMock())
        self._tick = tick_size
        self._book = order_book if order_book is not None else {"tick_size": "0.01", "neg_risk": False}
        self.market_events = []

    def apply_market_event(self, event):
        self.market_events.append(event)

    def get_tick_size(self, token_id):
        return self._tick

    def get_order_book(self, token_id):
        return self._book


def _make_polymarket_broker(config=None, secure_client=None, data_api_client=None, use_websocket=False):
    ds = FakePolymarketData()
    data_client = data_api_client if data_api_client is not None else MagicMock()
    resolved_config = (
        {
            "WALLET_ADDRESS": "0xWallet1",
            "OWNER_ADDRESS": "0xOwner1",
            "CLOB_API_KEY": "key-1",
            "CLOB_API_SECRET": "sec-1",
            "CLOB_API_PASSPHRASE": "pass-1",
            "BUILDER_CODE": "bcode",
        }
        if config is None
        else config
    )
    broker = Polymarket(
        config=resolved_config,
        data_source=ds,
        polling_interval=0.05,
        use_websocket=use_websocket,
        connect_stream=False,
        secure_client=secure_client,
        data_api_client=data_client,
    )
    return broker, ds, data_client


class TestPolymarketBroker:
    def test_credential_store_redaction_and_checkpoint_identity(self, monkeypatch):
        monkeypatch.setenv("POLYMARKET_CLOB_API_PASSPHRASE", "env-pass")
        store = PolymarketCredentialStore({
            "PRIVATE_KEY": "0xsecret",
            "POLYMARKET_CLOB_API_KEY": "ckey",
            "WALLET_ADDRESS": "0xWal",
            "CLOB_API_SECRET": "",
        })
        creds = store.load()
        assert creds.private_key == "0xsecret"
        assert creds.clob_api_key == "ckey"
        assert creds.clob_api_passphrase == "env-pass"

        redacted = store.redacted_config()
        assert redacted["PRIVATE_KEY"] == "<redacted>"
        assert redacted["POLYMARKET_CLOB_API_KEY"] == "<redacted>"
        assert redacted["CLOB_API_SECRET"] == ""
        assert redacted["WALLET_ADDRESS"] == "0xWal"

        # Checkpoint identity: wallet -> clob_api_key -> api_credentials_json -> None
        b1, _, _ = _make_polymarket_broker(config={"WALLET_ADDRESS": "0xAbC", "CHAIN_ID": 137})
        assert b1._order_checkpoint_account_identity()["wallet_address"] == "0xabc"

        b2, _, _ = _make_polymarket_broker(config={"CLOB_API_KEY": "my-api-key"})
        assert "key_fingerprint" in b2._order_checkpoint_account_identity()

        b3, _, _ = _make_polymarket_broker(config={"API_CREDENTIALS_JSON": json.dumps({"key": "jkey"})})
        assert "key_fingerprint" in b3._order_checkpoint_account_identity()

        b4, _, _ = _make_polymarket_broker(config={"API_CREDENTIALS_JSON": "{bad json"})
        assert b4._order_checkpoint_account_identity() is None

        # cleanup_streams closes owned client
        b_own = Polymarket(config={}, data_source=FakePolymarketData(), connect_stream=False)
        b_own._data_api_client = MagicMock()
        b_own.cleanup_streams()
        assert b_own._data_api_client.close.called

    def test_initialize_clients_signature_types_and_approvals(self, monkeypatch):
        # Clear inherited Polymarket env credentials before missing-key assertions
        for env_key in (
            "POLYMARKET_PRIVATE_KEY",
            "POLYMARKET_API_KEY",
            "POLYMARKET_API_SECRET",
            "POLYMARKET_API_PASSPHRASE",
            "POLYMARKET_WALLET_ADDRESS",
        ):
            monkeypatch.delenv(env_key, raising=False)
        # Missing private key raises
        b_no_pk, _, _ = _make_polymarket_broker(config={"WALLET_ADDRESS": "0x1"})
        with pytest.raises(LumibotBrokerAPIError, match="POLYMARKET_PRIVATE_KEY"):
            b_no_pk._initialize_clients()

        # Mock ClobClient inside py_clob_client_v2
        created_clients = []

        class FakeClobClient:
            def __init__(self, url, **kwargs):
                self.url = url
                self.kwargs = kwargs
                self.set_creds_called = None
                self.allowance_calls = []
                created_clients.append(self)

            def create_or_derive_api_key(self):
                return {"api_key": "dk", "api_secret": "ds", "api_passphrase": "dp"}

            def set_api_creds(self, c):
                self.set_creds_called = c

            def update_balance_allowance(self, params):
                self.allowance_calls.append(params)

        monkeypatch.setattr("py_clob_client_v2.client.ClobClient", FakeClobClient)

        # Case 1: derived creds + owner != wallet -> POLY_PROXY + AUTO_APPROVE
        b1, _, _ = _make_polymarket_broker(
            config={
                "PRIVATE_KEY": "0x1111",
                "WALLET_ADDRESS": "0xWallet",
                "OWNER_ADDRESS": "0xOwner",
                "BUILDER_CODE": "B1",
                "AUTO_APPROVE": "true",
            }
        )
        client1 = b1._initialize_clients()
        assert client1 is b1._initialize_clients()  # cached
        assert client1.set_creds_called is not None
        assert b1._websocket_auth_payload() == {"apiKey": "dk", "secret": "ds", "passphrase": "dp"}

        b1._ensure_trading_ready()
        b1._ensure_trading_ready()  # idempotent
        assert len(client1.allowance_calls) == 1
        b1._ensure_sell_token_allowance("tok-1")
        assert len(client1.allowance_calls) == 2

        # Approval error wraps into LumibotBrokerAPIError
        client1.update_balance_allowance = MagicMock(side_effect=RuntimeError("rpc down"))
        b1._trading_ready = False
        with pytest.raises(LumibotBrokerAPIError, match="approval setup failed"):
            b1._ensure_trading_ready()
        with pytest.raises(LumibotBrokerAPIError, match="sell approval failed"):
            b1._ensure_sell_token_allowance("tok-1")

        # Case 2: api_credentials_json + explicit SIGNATURE_TYPE
        b2, _, _ = _make_polymarket_broker(
            config={
                "PRIVATE_KEY": "0x2222",
                "API_CREDENTIALS_JSON": json.dumps({"api_key": "k", "api_secret": "s", "api_passphrase": "p"}),
                "SIGNATURE_TYPE": "1",
            }
        )
        c2 = b2._initialize_clients()
        assert c2.kwargs["signature_type"] == 1
        assert c2.set_creds_called is None

        # Invalid api_credentials_json raises
        b_bad, _, _ = _make_polymarket_broker(
            config={"PRIVATE_KEY": "0x2222", "API_CREDENTIALS_JSON": "{bad"}
        )
        with pytest.raises(LumibotBrokerAPIError, match="not valid JSON"):
            b_bad._initialize_clients()
        assert b_bad._build_api_creds_from_loaded_values() is None

        # Explicit clob keys + default POLY_1271 (owner == wallet)
        b3, _, _ = _make_polymarket_broker(
            config={
                "PRIVATE_KEY": "0x3333",
                "WALLET_ADDRESS": "0xSame",
                "OWNER_ADDRESS": "0xSame",
                "CLOB_API_KEY": "k",
                "CLOB_API_SECRET": "s",
                "CLOB_API_PASSPHRASE": "p",
            }
        )
        c3 = b3._initialize_clients()
        assert c3.kwargs["creds"] is not None
        assert b3._websocket_auth_payload() == {"apiKey": "k", "secret": "s", "passphrase": "p"}

    def test_balances_positions_orders_trades_and_polling(self):
        secure = MagicMock()
        secure.get_balance_allowance.return_value = {"balance": "25000000"}  # 25.0 raw USDC units
        secure.get_portfolio_values.return_value = {"value": "10.0", "total": "35.0"}
        secure.list_positions.return_value = [
            {
                "asset": "12345",
                "size": "20",
                "avgPrice": "0.45",
                "curPrice": "0.50",
                "currentValue": "10.0",
                "cashPnl": "1.0",
                "percentPnl": "11.1",
                "outcome": "Yes",
                "conditionId": "cond-1",
                "slug": "test-mkt",
            },
            {"size": "5"},  # missing token_id skipped
        ]
        secure.get_open_orders.return_value = {
            "orders": [
                {
                    "id": "ord-open-1",
                    "asset_id": "12345",
                    "side": "BUY",
                    "price": "0.45",
                    "original_size": "10",
                    "size_matched": "4",
                    "order_type": "GTC",
                    "status": "partially_filled",
                    "created_at": "2025-01-01T00:00:00Z",
                }
            ]
        }
        secure.get_order.return_value = None
        secure.get_trades.return_value = [{"id": "tr-1", "asset_id": "12345", "side": "SELL", "making_amount": "10", "taking_amount": "6", "status": "matched"}]

        broker, ds, data_api = _make_polymarket_broker(secure_client=secure)
        cash, pos_val, total = broker._get_balances_at_broker(Asset("USD", asset_type="forex"), None)
        assert (cash, pos_val, total) == (25.0, 10.0, 35.0)
        assert broker.get_historical_account_value() == {"value": "10.0", "total": "35.0"}

        positions = broker._pull_positions("S1")
        assert len(positions) == 1
        assert positions[0].asset.symbol == "12345" and positions[0].quantity == 20.0
        assert broker._pull_position("S1", Asset("12345", asset_type=Asset.AssetType.PREDICTION_CONTRACT)) is not None
        assert broker._pull_position("S1", "99999") is None

        # Polling populates caches; _pull_broker_order falls back to recent caches
        broker.do_polling()
        assert broker._pull_broker_order("ord-open-1")["id"] == "ord-open-1"
        assert broker._pull_broker_order("tr-1")["id"] == "tr-1"

        # Data API fallback paths when no secure_client
        data_api2 = MagicMock()
        data_api2.get.side_effect = [
            FakeHTTPResponse([{"asset": "tokA", "size": "5"}]),  # /positions
            FakeHTTPResponse([{"value": "3.5"}]),  # /value
            FakeHTTPResponse({"data": [{"id": "tr-api"}]}),  # /trades
        ]
        b_pub, _, _ = _make_polymarket_broker(
            config={"WALLET_ADDRESS": "0xW", "OWNER_ADDRESS": "0xO", "CASH_BALANCE": "100"},
            secure_client=None,
            data_api_client=data_api2,
        )
        assert len(b_pub._pull_positions("S1")) == 1
        assert b_pub._get_balances_at_broker(Asset("USD", asset_type="forex"), None) == (100.0, 3.5, 103.5)
        assert b_pub.get_recent_trades(market="m1") == [{"id": "tr-api"}]
        assert b_pub.get_historical_account_value() == {}

        # Missing wallet raises on _get_positions_payload
        b_nowal, _, _ = _make_polymarket_broker(config={}, secure_client=None)
        with pytest.raises(LumibotBrokerAPIError, match="POLYMARKET_WALLET_ADDRESS"):
            b_nowal._get_positions_payload()
        assert b_nowal._get_positions_value() == 0.0

        # Collateral fallback to get_balance when get_balance_allowance fails/empty
        sec2 = SimpleNamespace(get_balance=lambda: {"available": "12.5"})
        b_bal, _, _ = _make_polymarket_broker(secure_client=sec2)
        assert b_bal._get_collateral_cash() == 12.5

    def test_submit_market_limit_batch_cancel_and_error_translation(self, monkeypatch):
        secure = MagicMock()
        secure.create_and_post_market_order.return_value = {
            "orderID": "mkt-1",
            "status": "matched",
            "taking_amount": "10",
            "making_amount": "5",
        }
        secure.create_and_post_order.return_value = {"orderID": "lim-1", "status": "live"}
        secure.create_order.return_value = {"signed": True}
        secure.post_orders.return_value = [{"orderID": "b-1", "status": "live"}, {"orderID": "b-2", "status": "canceled"}]
        secure.cancel_order.return_value = {"canceled": ["lim-1"]}
        secure.cancel_orders.return_value = {"canceled": ["b-1", "b-2"]}
        secure.cancel_all.return_value = {"canceled": ["all"]}
        secure.cancel_market_orders.return_value = {"canceled": ["mkt-all"]}

        broker, ds, _ = _make_polymarket_broker(
            config={"MAX_MARKET_ORDER_NOTIONAL": "50", "BUILDER_CODE": "BC1"},
            secure_client=secure,
        )
        asset = Asset("1001", asset_type=Asset.AssetType.PREDICTION_CONTRACT)

        # Validation failures
        with pytest.raises(ValueError, match="prediction_contract"):
            broker._submit_order(Order("S1", Asset("AAPL"), 1, "buy"))
        with pytest.raises(ValueError, match="simple orders"):
            broker._submit_order(
                Order(
                    "S1", asset, 1, "buy", order_class="bracket",
                    secondary_limit_price=0.8, secondary_stop_price=0.2,
                )
            )
        with pytest.raises(ValueError, match="Unsupported Polymarket side"):
            broker._submit_order(Order("S1", asset, 1, "buy_to_open"))
        with pytest.raises(ValueError, match="Unsupported Polymarket order type"):
            broker._submit_order(Order("S1", asset, 1, "buy", order_type="stop"))

        # Market BUY validations & success
        with pytest.raises(ValueError, match="FAK or FOK"):
            broker._submit_order(Order("S1", asset, 1, "buy", order_type="market", custom_params={"time_in_force": "GTC", "amount": "5"}))
        with pytest.raises(ValueError, match="amount"):
            broker._submit_order(Order("S1", asset, 1, "buy", order_type="market"))
        with pytest.raises(ValueError, match="exceeds configured cap"):
            broker._submit_order(Order("S1", asset, 1, "buy", order_type="market", custom_params={"amount": "100"}))

        mkt_buy = Order("S1", asset, 10, "buy", order_type="market", time_in_force="fok", custom_params={"amount": "5", "max_spend": "5", "max_price": "0.6"})
        tracked_buy = broker._submit_order(mkt_buy)
        assert tracked_buy.identifier == "mkt-1"
        assert tracked_buy.status == Order.OrderStatus.FILLED
        assert tracked_buy.avg_fill_price == pytest.approx(0.5)

        # Market SELL (triggers sell allowance + SELL qty/avg correction)
        secure.create_and_post_market_order.return_value = {
            "orderID": "mkt-sell-1",
            "status": "matched",
            "making_amount": "10",
            "taking_amount": "6",
        }
        mkt_sell = Order("S1", asset, 10, "sell", order_type="market", custom_params={"min_price": "0.5"})
        tracked_sell = broker._submit_order(mkt_sell)
        assert tracked_sell.identifier == "mkt-sell-1"
        assert tracked_sell.avg_fill_price == pytest.approx(0.6)
        assert secure.update_balance_allowance.called

        # Limit order validations (missing price, bad tick, invalid TIF, GTD missing expiration)
        with pytest.raises(ValueError, match="limit_price"):
            broker._submit_order(Order("S1", asset, 10, "buy", order_type="limit"))
        with pytest.raises(ValueError, match="not aligned to tick size"):
            broker._submit_order(Order("S1", asset, 10, "buy", order_type="limit", limit_price=0.555))
        with pytest.raises(ValueError, match="GTC or GTD"):
            broker._submit_order(Order("S1", asset, 10, "buy", order_type="limit", limit_price=0.55, time_in_force="ioc"))
        with pytest.raises(ValueError, match="GTD limit orders require"):
            broker._submit_order(Order("S1", asset, 10, "buy", order_type="limit", limit_price=0.55, time_in_force="gtd"))

        # Valid limit GTD with ISO date + post_only + SELL
        lim_ord = Order(
            "S1", asset, 10, "sell", order_type="limit", limit_price=0.55, time_in_force="gtd",
            custom_params={"expiration": "2026-01-01T00:00:00Z", "post_only": True},
        )
        tracked_lim = broker._submit_order(lim_ord)
        assert tracked_lim.identifier == "lim-1"

        # _to_epoch_seconds variations
        assert Polymarket._to_epoch_seconds(1700000000) == 1700000000
        assert Polymarket._to_epoch_seconds("1700000001") == 1700000001
        assert Polymarket._to_epoch_seconds(dt.datetime(2026, 1, 1, 0, 0)) > 0
        with pytest.raises(ValueError):
            Polymarket._to_epoch_seconds(object())

        # Batch submission (empty, sequential, batch valid, >15 error, non-limit error)
        assert broker.submit_orders([]) == []
        o_b1 = Order("S1", asset, 5, "buy", order_type="limit", limit_price=0.40, time_in_force="day", custom_params={"post_only": True})
        o_b2 = Order("S1", asset, 5, "sell", order_type="limit", limit_price=0.60, time_in_force="gtd", custom_params={"expiration": 1800000000})
        import py_clob_client_v2.clob_types as clob_types

        monkeypatch.setattr(clob_types, "PostOrdersArgs", lambda **kw: SimpleNamespace(**kw))
        batch_res = broker.submit_orders([o_b1, o_b2], batch=True)
        assert len(batch_res) == 2
        assert batch_res[1].status == Order.OrderStatus.CANCELED

        with pytest.raises(ValueError, match="at most 15"):
            broker.submit_orders([o_b1] * 16, batch=True)
        with pytest.raises(ValueError, match="limit orders only"):
            broker.submit_orders([Order("S1", asset, 5, "buy", order_type="market")], batch=True)

        # Cancel methods (native + fallback paths)
        no_id_ord = Order("S1", asset, 1, "buy")
        no_id_ord.identifier = ""
        with pytest.raises(ValueError, match="without an identifier"):
            broker.cancel_order(no_id_ord)
        broker.cancel_order(tracked_lim)
        assert tracked_lim.status == Order.OrderStatus.CANCELED
        assert broker.cancel_orders([]) == {"canceled": [], "not_canceled": {}}
        with pytest.raises(ValueError, match="without identifiers"):
            broker.cancel_orders([no_id_ord])
        broker.cancel_orders([batch_res[0]])
        broker.cancel_all_orders()
        broker.cancel_market_orders(market="m1", asset_id=asset)

        # Sequential submit_orders (non-batch)
        seq_ord = Order("S1", asset, 5, "buy", order_type="limit", limit_price=0.45, time_in_force="day")
        broker.submit_order = MagicMock(return_value=seq_ord)
        assert broker.submit_orders([seq_ord]) == [seq_ord]

        # Fallback cancel paths when secure_client lacks bulk methods
        minimal_sec = SimpleNamespace(
            cancel_order=MagicMock(return_value={"ok": True}),
            get_open_orders=MagicMock(return_value=[
                {"id": "f1", "market": "m1", "asset_id": "1001", "side": "buy", "size": "1"},
                {"id": "f2", "market": "m2", "asset_id": "2002", "side": "buy", "size": "1"},
            ]),
        )
        b_min, _, _ = _make_polymarket_broker(secure_client=minimal_sec)
        b_min.cancel_market_orders(market="m1", asset_id="1001")
        assert minimal_sec.cancel_order.call_count == 1
        b_min.cancel_all_orders()
        assert minimal_sec.cancel_order.call_count == 3

        # Modify raises NotImplementedError
        with pytest.raises(NotImplementedError):
            broker._modify_order(tracked_lim, limit_price=0.5)

        # _raise_order_error translations
        with pytest.raises(LumibotBrokerAPIError, match="deposit-wallet flow"):
            Polymarket._raise_order_error(RuntimeError("maker address not allowed"))
        with pytest.raises(LumibotBrokerAPIError, match="insufficient"):
            Polymarket._raise_order_error(RuntimeError("not enough balance / allowance"))
        with pytest.raises(LumibotBrokerAPIError, match="post-only"):
            Polymarket._raise_order_error(RuntimeError("order crosses book"))
        with pytest.raises(RuntimeError, match="other"):
            Polymarket._raise_order_error(RuntimeError("other"))

        # Helper edge cases
        assert Polymarket._map_status("expired") == Order.OrderStatus.EXPIRED
        assert Polymarket._map_status("failed") == Order.OrderStatus.ERROR
        assert Polymarket._map_status("???") == Order.OrderStatus.UNKNOWN
        assert Polymarket._map_order_type("???") == Order.OrderType.UNKNOWN
        assert Polymarket._normalize_tick_size("0.0100") == "0.01"
        assert Polymarket._normalize_tick_size("0.05") == "0.05"
        assert Polymarket._optional_bool(None) is None
        assert Polymarket._optional_bool(True) is True
        assert Polymarket._optional_bool("yes") is True
        assert Polymarket._listify(None) == []
        assert Polymarket._listify((1, 2)) == [1, 2]
        assert Polymarket._listify({"single": 1}) == [{"single": 1}]
        assert Polymarket._listify("scalar") == ["scalar"]
        with pytest.raises(ValueError):
            Polymarket._decimal("not-a-number")
        assert Polymarket._optional_float("   ") is None

    def test_clob_stream_and_websocket_loops(self):
        secure = MagicMock()
        broker, ds, _ = _make_polymarket_broker(
            config={
                "STREAM_TOKEN_IDS": "tok1, tok2;tok3",
                "CLOB_API_KEY": "k",
                "CLOB_API_SECRET": "s",
                "CLOB_API_PASSPHRASE": "p",
            },
            secure_client=secure,
            use_websocket=True,
        )
        broker._strategy_name = "S1"
        assert broker._configured_stream_token_ids() == ["tok1", "tok2", "tok3"]

        # Stream factory: websocket vs polling
        ws_stream = broker._get_stream_object()
        assert isinstance(ws_stream, PolymarketCLOBStream)
        broker.use_websocket = False
        assert isinstance(broker._get_stream_object(), PollingStream)

        # Register stream events on PollingStream & exercise every handler
        broker.stream = PollingStream(0.1)
        broker._register_stream_events()
        broker._process_trade_event = MagicMock()
        broker.do_polling = MagicMock()
        a = Asset("tok1", asset_type=Asset.AssetType.PREDICTION_CONTRACT)
        o = Order("S1", a, 10, "buy", identifier="s-1")
        broker.stream._actions_mapping[broker.stream.POLL_EVENT]()
        assert broker.do_polling.called
        broker.stream._actions_mapping[broker.NEW_ORDER](o)
        broker.stream._actions_mapping[broker.FILLED_ORDER](o, price=0.5, quantity=10)
        broker.stream._actions_mapping[broker.PARTIALLY_FILLED_ORDER](o, price=0.5, quantity=4)
        broker.stream._actions_mapping[broker.CANCELED_ORDER](o)
        broker.stream._actions_mapping[broker.ERROR_ORDER](o, error="err")
        assert broker._process_trade_event.call_count == 5

        # Canonical order reconciliation path on FILLED_ORDER
        broker._unprocessed_orders.append(o)
        broker._reconcile_cumulative_execution = MagicMock()
        broker.stream._actions_mapping[broker.FILLED_ORDER](o, price=0.55, filled_quantity=10)
        assert broker._reconcile_cumulative_execution.called

        # PolymarketCLOBStream user event dispatch & deduplication
        dispatched = []
        stream = PolymarketCLOBStream(broker, polling_interval=0.02, use_websocket=False, market_token_ids=["tok1"])
        stream.dispatch = lambda ev, **kw: dispatched.append((ev, kw))
        stream.handle_market_event({"event_type": "book", "asset_id": "tok1"})
        assert len(ds.market_events) == 1

        for status_val in ("filled", "filled", "partially_filled", "canceled", "rejected", "live"):
            stream.handle_user_event({"id": f"u-{status_val}", "asset_id": "tok1", "side": "BUY", "size": "5", "price": "0.5", "status": status_val})
        assert [ev for ev, _ in dispatched] == [
            broker.FILLED_ORDER,
            broker.PARTIALLY_FILLED_ORDER,
            broker.CANCELED_ORDER,
            broker.ERROR_ORDER,
            broker.NEW_ORDER,
        ]
        assert PolymarketCLOBStream._user_event_key({"status": "live", "timestamp": "123"}) == ("", "live", "123")

        # Refresh market subscriptions from broker state
        broker._recent_order_cache["o1"] = {"asset_id": "tok-cache"}
        broker._pull_positions = MagicMock(return_value=[Position("S1", Asset("tok-pos", asset_type=Asset.AssetType.PREDICTION_CONTRACT), 5)])
        stream._refresh_market_subscriptions_from_broker_state()
        assert {"tok-cache", "TOK-POS"} <= stream.market_token_ids

        # Async websocket loops (market + user) with fake async context manager
        class FakeWS:
            def __init__(self, messages, stop_event):
                self.sent = []
                self._msgs = list(messages)
                self._stop = stop_event

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, data):
                self.sent.append(json.loads(data))

            async def recv(self):
                if self._msgs:
                    item = self._msgs.pop(0)
                    if isinstance(item, Exception):
                        raise item
                    return item
                self._stop.set()
                raise asyncio.TimeoutError()

        ws_stream2 = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=False, market_token_ids=["tok1"])
        ws_stream2.websocket_factory = lambda url, **kw: FakeWS([json.dumps({"asset_id": "tok1", "bid": "0.5"})], ws_stream2._stop_event)
        asyncio.run(ws_stream2._market_websocket_loop())
        assert len(ds.market_events) == 2

        ws_stream3 = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=False)
        ws_stream3.dispatch = lambda ev, **kw: dispatched.append((ev, kw))
        ws_stream3.websocket_factory = lambda url, **kw: FakeWS(
            [json.dumps([{"id": "ws-u1", "asset_id": "tok1", "side": "BUY", "size": "2", "price": "0.4", "status": "live"}])],
            ws_stream3._stop_event,
        )
        asyncio.run(ws_stream3._user_websocket_loop())
        assert any(kw["order"].identifier == "ws-u1" for _, kw in dispatched)

        # _run loop (processes queued item, polls once, stops cleanly)
        run_stream = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=False)
        broker._stream_established = MagicMock()
        broker.do_polling = MagicMock(side_effect=lambda: run_stream._stop_event.set())
        run_stream._queue.put(("noop", {}))
        run_stream._process_queue_event = MagicMock()
        run_stream._run()
        assert broker._stream_established.called
        assert run_stream._process_queue_event.called
        assert broker.do_polling.called

    def test_extra_polymarket_branches_ws_errors_fallbacks_and_sdk_missing(self, monkeypatch):
        asset = Asset("1001", asset_type=Asset.AssetType.PREDICTION_CONTRACT)

        # 1. Default data_source creation + _run_stream + stream action exception handling
        b_def = Polymarket(config={}, connect_stream=False)
        assert isinstance(b_def.data_source, PolymarketData)
        b_def.stream = PollingStream(0.05)
        b_def._register_stream_events()
        b_def._process_trade_event = MagicMock(side_effect=RuntimeError("boom"))
        o = Order("S1", asset, 5, "buy", identifier="e-1")
        for ev, kw in [
            (b_def.NEW_ORDER, {"order": o}),
            (b_def.FILLED_ORDER, {"order": o, "price": 0.5, "quantity": 5}),
            (b_def.PARTIALLY_FILLED_ORDER, {"order": o, "price": 0.5, "quantity": 2}),
            (b_def.CANCELED_ORDER, {"order": o}),
            (b_def.ERROR_ORDER, {"order": o, "error": "x"}),
        ]:
            b_def.stream._actions_mapping[ev](**kw)
        b_def.stream.run = MagicMock()
        b_def._run_stream()
        assert b_def.stream.run.called
        b_def.cleanup_streams()

        # 2. Stream _run with use_websocket=True, queue error, polling error, empty token_ids, reconnect errors
        secure = MagicMock()
        broker, ds, data_api = _make_polymarket_broker(
            config={"WALLET_ADDRESS": "0xW", "OWNER_ADDRESS": "0xO", "CLOB_API_KEY": "k", "CLOB_API_SECRET": "s", "CLOB_API_PASSPHRASE": "p"},
            secure_client=secure,
        )
        # _can_route_user_events branches: no strategy_name, 1 subscriber -> True; broken _subscribers -> False
        broker._strategy_name = None
        broker._subscribers = [SimpleNamespace(name="Only")]
        s_ws = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=True)
        assert s_ws._can_route_user_events() is True
        broker._subscribers = None
        assert s_ws._can_route_user_events() is False
        broker._strategy_name = "S1"

        # _market_websocket_loop: empty token_ids then error then stop
        s_mkt = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=False, market_token_ids=[])
        calls = {"n": 0}

        def failing_ws(url, **kw):
            calls["n"] += 1
            s_mkt._stop_event.set()
            raise RuntimeError("ws dropped")

        s_mkt.websocket_factory = failing_ws
        # Add token on first sleep so loop hits failing_ws
        orig_sleep = asyncio.sleep

        async def fast_sleep(_delay):
            if not s_mkt.market_token_ids:
                s_mkt.subscribe_market_assets(["tok1"])
            await orig_sleep(0)

        monkeypatch.setattr(asyncio, "sleep", fast_sleep)
        asyncio.run(s_mkt._market_websocket_loop())
        assert calls["n"] == 1

        # _user_websocket_loop: auth=None returns immediately; auth present + error reconnects
        s_usr = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=False)
        broker._websocket_auth_payload = MagicMock(return_value=None)
        asyncio.run(s_usr._user_websocket_loop())

        s_usr2 = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=False)
        broker._websocket_auth_payload = MagicMock(return_value={"apiKey": "k", "secret": "s", "passphrase": "p"})
        s_usr2.websocket_factory = lambda url, **kw: (_ for _ in ()).throw(
            (s_usr2._stop_event.set(), RuntimeError("u-err"))[1]
        )
        asyncio.run(s_usr2._user_websocket_loop())

        # _run with websocket threads + queue exception + polling exception + _refresh exception
        s_full = PolymarketCLOBStream(broker, polling_interval=0.01, use_websocket=True)
        s_full._market_websocket_loop = MagicMock(side_effect=RuntimeError("mkt-ws-die"))
        s_full._user_websocket_loop = MagicMock(side_effect=RuntimeError("usr-ws-die"))
        broker._stream_established = MagicMock()
        poll_cnt = {"n": 0}

        def bad_poll():
            poll_cnt["n"] += 1
            s_full._stop_event.set()
            raise RuntimeError("poll boom")

        broker.do_polling = bad_poll
        s_full._queue.put(("bad", {}))
        s_full._process_queue_event = MagicMock(side_effect=RuntimeError("q boom"))
        s_full._run()
        assert poll_cnt["n"] == 1
        # Calling _start_websocket_threads twice is idempotent
        s_full._start_websocket_threads()

        # _refresh_market_subscriptions_from_broker_state catches _pull_positions error
        broker._pull_positions = MagicMock(side_effect=RuntimeError("pos boom"))
        s_full._refresh_market_subscriptions_from_broker_state()

        # _websocket_connect_factory default & ImportError
        s_fac = PolymarketCLOBStream(broker, use_websocket=False)
        assert callable(asyncio.run(s_fac._websocket_connect_factory()))
        with monkeypatch.context() as mp:
            mp.setitem(sys.modules, "websockets", None)
            with pytest.raises(LumibotBrokerAPIError, match="websockets is required"):
                asyncio.run(s_fac._websocket_connect_factory())

        # 3. Broker do_polling errors, get_recent_trades TypeError fallback, multi-address positions/value, _data_api_get dict
        b3, ds3, dapi3 = _make_polymarket_broker(
            config={"WALLET_ADDRESS": "0xW1", "OWNER_ADDRESS": "0xO2"},
            secure_client=None,
        )
        # do_polling catches exceptions in all 3 sub-calls
        b3._pull_positions = MagicMock(side_effect=RuntimeError("p"))
        b3._pull_broker_all_orders = MagicMock(side_effect=RuntimeError("o"))
        b3.get_recent_trades = MagicMock(side_effect=RuntimeError("t"))
        b3.do_polling()

        # Multi-address positions (first empty, second populated) + value (first raises, second succeeds)
        b4, ds4, dapi4 = _make_polymarket_broker(
            config={"WALLET_ADDRESS": "0xW1", "OWNER_ADDRESS": "0xO2"},
            secure_client=None,
        )
        dapi4.get.side_effect = [
            [],  # raw list from _data_api_get (hits isinstance dict/list branch)
            [{"asset": "t1", "size": "2"}],
            RuntimeError("addr1 err"),
            [{"value": "4.25"}],
        ]
        assert len(b4._get_positions_payload()) == 1
        assert b4._get_positions_value() == 4.25
        # Both addresses fail -> 0.0
        dapi4.get.side_effect = RuntimeError("down")
        assert b4._get_positions_value() == 0.0

        # get_recent_trades TypeError fallback when secure_client.get_trades fails with TypeError
        sec_tr = SimpleNamespace(get_trades=MagicMock(side_effect=TypeError("bad sig")), get_order=MagicMock(return_value={"id": "direct-1"}))
        b5, ds5, dapi5 = _make_polymarket_broker(secure_client=sec_tr)
        dapi5.get.return_value = [{"id": "fb-trade"}]
        assert b5.get_recent_trades() == [{"id": "fb-trade"}]
        assert b5._pull_broker_order("direct-1") == {"id": "direct-1"}

        # 4. _track_submitted_order edge cases, market SELL missing shares, limit DAY->GTC, _create_order_options fallbacks
        o_noid = Order("S1", asset, 1, "buy")
        o_noid.identifier = ""
        assert b5._track_submitted_order(o_noid) is o_noid
        o_err = Order("S1", asset, 1, "buy", identifier="err-track", status=Order.OrderStatus.REJECTED)
        assert b5._track_submitted_order(o_err) is o_err
        assert b5._track_submitted_order(o_err) is o_err  # already exists returns existing

        o_sell_noqty = Order("S1", asset, 1, "sell", order_type="market")
        o_sell_noqty._quantity = None
        with pytest.raises(ValueError, match="require shares"):
            b5._submit_market_order(o_sell_noqty)

        # _create_order_options fallback when get_order_book raises & get_tick_size raises
        ds5.get_order_book = MagicMock(side_effect=RuntimeError("no book"))
        ds5.get_tick_size = MagicMock(side_effect=RuntimeError("no tick"))
        opts = b5._create_order_options("1001")
        assert opts.tick_size is None

        # _validate_tick_size when tick_size is None
        ds5.get_tick_size = MagicMock(return_value=None)
        b5._validate_tick_size("1001", 0.5555)

        # _order_from_submit_response fills missing fields from original order
        orig = Order("S1", asset, 7, "buy", order_type="limit", limit_price=0.5, identifier="orig-id")
        filled_o = b5._order_from_submit_response({}, orig)
        assert filled_o.asset == asset and filled_o.quantity == 7 and filled_o.side == Order.OrderSide.BUY and filled_o.limit_price == 0.5

        # Helper edge cases
        assert Polymarket._call_if_exists(None, "foo") is None
        assert Polymarket._map_side("weird") == Order.OrderSide.UNKNOWN
        with pytest.raises(ValueError, match="prediction_contract"):
            Polymarket._token_id(Asset("AAPL"))
        assert Polymarket._average_fill_price({"making_amount": " ", "taking_amount": "1"}, fallback=0.5) == 0.5
        assert Polymarket._average_fill_price({"making_amount": "1", "taking_amount": " "}, fallback=0.5) == 0.5
        assert Polymarket._average_fill_price({"making_amount": "0", "taking_amount": "1"}, fallback=0.5) == 0.5

        # 5. SDK-missing fallback paths (monkeypatching py_clob_client_v2 to None in sys.modules)
        sec_fb = SimpleNamespace(
            create_and_post_market_order=MagicMock(return_value={"id": "fb-m"}),
            create_and_post_order=MagicMock(return_value={"id": "fb-l"}),
            cancel_order=MagicMock(return_value={"ok": True}),
            cancel_market_orders=MagicMock(return_value={"ok": True}),
        )
        b_fb, _, _ = _make_polymarket_broker(secure_client=sec_fb)
        with monkeypatch.context() as mp:
            mp.setitem(sys.modules, "py_clob_client_v2", None)
            mp.setitem(sys.modules, "py_clob_client_v2.client", None)
            mp.setitem(sys.modules, "py_clob_client_v2.clob_types", None)
            assert b_fb._create_and_post_market_order(token_id="1001", side="BUY", amount="5") == {"id": "fb-m"}
            assert b_fb._create_and_post_limit_order(token_id="1001", side="BUY", price="0.5", size="10") == {"id": "fb-l"}
            o_c = Order("S1", asset, 1, "buy", identifier="c-fb")
            assert b_fb.cancel_order(o_c) == {"ok": True}
            assert b_fb.cancel_market_orders(market="m1") == {"ok": True}
            assert b_fb._create_order_options("1001") is None
            with pytest.raises(LumibotBrokerAPIError):
                b_fb._submit_batch_orders([o_c])
            with pytest.raises(LumibotBrokerAPIError):
                b_fb._ensure_sell_token_allowance("1001")

            b_no_sdk, _, _ = _make_polymarket_broker(config={"PRIVATE_KEY": "0x1"}, secure_client=None)
            with pytest.raises(LumibotBrokerAPIError, match="CLOB SDK is required"):
                b_no_sdk._initialize_clients()
            b_empty_sec, _, _ = _make_polymarket_broker(secure_client=SimpleNamespace())
            with pytest.raises(LumibotBrokerAPIError):
                b_empty_sec.cancel_order(o_c)
            with pytest.raises(LumibotBrokerAPIError):
                b_empty_sec._create_and_post_market_order()
            with pytest.raises(LumibotBrokerAPIError):
                b_empty_sec._create_and_post_limit_order()


# =============================================================================
# 2. lumibot/brokers/interactive_brokers_rest.py
# =============================================================================


class FakeIBKRDataSource:
    SOURCE = "InteractiveBrokersREST"

    def __init__(self, account_id="DU12345"):
        self.account_id = account_id
        self.name = "InteractiveBrokersREST"
        self.get_account_balances = MagicMock(return_value={})
        self.get_broker_all_orders = MagicMock(return_value=[])
        self.get_positions = MagicMock(return_value=[])
        self.get_contract_details = MagicMock(return_value={"instrument_type": "STK", "symbol": "AAPL"})
        self.get_conid_from_asset = MagicMock(return_value=265598)
        self.get_contract_rules = MagicMock(return_value={"rules": {"increment": 0.05}})
        self.execute_order = MagicMock(return_value=[{"order_id": "9001"}])
        self.delete_order = MagicMock()
        self.stop = MagicMock()
        self._get_earliest_future_conid = MagicMock(return_value=55555)
        self.fetch_account_id = MagicMock()
        self.get_datetime = MagicMock(return_value=dt.datetime.now(dt.timezone.utc))


def _make_ibkr_broker(config=None, data_source=None):
    ds = data_source or FakeIBKRDataSource()
    broker = InteractiveBrokersREST(
        config=config or {"MARKET": "NYSE"},
        data_source=ds,
        poll_interval=0.1,
        connect_stream=False,
    )
    return broker, ds


class TestInteractiveBrokersREST:
    def test_helpers_init_and_checkpoint_identity(self):
        assert ibkr_colored("ok", "green")
        assert _floor_to_increment(None, 0.01) is None
        assert _floor_to_increment(101.50, 0) == 101.50
        assert _floor_to_increment(101.50, 0.01) == 101.50
        assert _floor_to_increment(101.54, 0.05) == 101.50

        broker, ds = _make_ibkr_broker()
        assert broker._order_checkpoint_account_identity() == {"account_id": "DU12345"}

        # Fetch account_id dynamically when missing
        ds.account_id = None
        ds.fetch_account_id.side_effect = lambda: setattr(ds, "account_id", "DU999")
        assert broker._order_checkpoint_account_identity() == {"account_id": "DU999"}

        # Fetch raises -> None
        ds.account_id = None
        ds.fetch_account_id.side_effect = RuntimeError("gateway offline")
        assert broker._order_checkpoint_account_identity() is None

        assert broker.get_historical_account_value() == {"hourly": None, "daily": None}
        broker._close_connection()
        assert ds.stop.called

    def test_balances_and_positions(self):
        broker, ds = _make_ibkr_broker()
        strat = SimpleNamespace(_name="S1", name="S1")

        # None balances
        ds.get_account_balances.return_value = None
        assert broker._get_balances_at_broker(Asset("USD", asset_type="forex"), strat) == (0.0, 0.0, 0.0)

        # Multi-currency with zero USD cash and positive EUR -> logs warning and sets _quote_asset_checked
        ds.get_account_balances.return_value = {
            "USD": {"cashbalance": 0.0, "netliquidationvalue": 5000.0},
            "EUR": {"cashbalance": 2000.0, "netliquidationvalue": 2000.0},
            "CHF": {"cashbalance": 0.0, "netliquidationvalue": 0.0},
            "BASE": {"cashbalance": 5000.0, "netliquidationvalue": 5000.0},
        }
        cash, pos_val, liq = broker._get_balances_at_broker(Asset("USD", asset_type="forex"), strat)
        assert (cash, pos_val, liq) == (0.0, 5000.0, 5000.0)
        assert getattr(broker, "_quote_asset_checked", False) is True

        # _parse_broker_position across stock, future, option, forex
        for raw, expected_type in [
            ({"asset_type": "stock", "symbol": "AAPL", "position": 10}, "stock"),
            ({"asset_type": "future", "symbol": "ES", "expiration": dt.date(2025, 6, 20), "multiplier": 50, "position": 1}, "future"),
            ({"asset_type": "option", "symbol": "SPY", "expiration": dt.date(2025, 6, 20), "strike": 500, "right": "CALL", "multiplier": 100, "position": 2}, "option"),
            ({"asset_type": "forex", "symbol": "EUR", "position": 1000}, "forex"),
        ]:
            p = broker._parse_broker_position(raw, "S1")
            assert p.asset.asset_type == expected_type

        # _pull_broker_positions & _pull_position (found & not found -> 0 qty)
        ds.get_positions.return_value = [
            {"asset_type": "stock", "symbol": "AAPL", "position": 5},
            {"asset_type": "stock", "symbol": "MSFT", "position": 0},
        ]
        assert len(broker._pull_broker_positions()) == 1
        assert broker._pull_position(strat, Asset("AAPL")).quantity == 5
        assert broker._pull_position(strat, Asset("TSLA")).quantity == 0

        # _pull_positions (None, STK with "C ", OPT valid + bad shapes, FUT, unsupported CASH)
        ds.get_positions.return_value = None
        assert broker._pull_positions("S1") == []

        ds.get_contract_details.side_effect = lambda cid: (
            {"symbol": "ES", "maturity_date": "20250620", "multiplier": "50"}
            if cid == 777
            else {"instrument_type": "OPT"}
        )
        ds.get_positions.return_value = [
            {"contractDesc": "C AAPL", "assetClass": "STK", "position": 10, "avgCost": 150.0, "conid": 1},
            {"contractDesc": "SPY    NOV2024 562 P [SPY   241105P00562000 100]", "assetClass": "OPT", "position": 2, "avgCost": 3.5, "conid": 2},
            {"contractDesc": "SPY    NOV2024 562 C [SPY   241105C00562000 100]", "assetClass": "OPT", "position": 1, "avgCost": 4.0, "conid": 3},
            {"contractDesc": "", "assetClass": "OPT", "position": 1, "avgCost": 1.0, "conid": 4},
            {"contractDesc": "SPY NO BRACKETS", "assetClass": "OPT", "position": 1, "avgCost": 1.0, "conid": 5},
            {"contractDesc": "SPY [NO_PATTERN]", "assetClass": "OPT", "position": 1, "avgCost": 1.0, "conid": 6},
            {"contractDesc": "SPY [SPY 999999P00562000 100]", "assetClass": "OPT", "position": 1, "avgCost": 1.0, "conid": 7},
            {"contractDesc": "BAD! [SPY 241105P00562000 100]", "assetClass": "OPT", "position": 1, "avgCost": 1.0, "conid": 8},
            {"contractDesc": "ES", "assetClass": "FUT", "position": 1, "avgCost": 5500.0, "conid": 777},
            {"contractDesc": "EUR.USD", "assetClass": "CASH", "position": 1000, "avgCost": 1.1, "conid": 9},
        ]
        pulled = broker._pull_positions("S1")
        assert len(pulled) == 4
        assert pulled[0].asset.symbol == "AAPL"
        assert pulled[1].asset.strike == 562.0 and pulled[1].asset.right == Asset.OptionRight.PUT
        assert pulled[2].asset.right == Asset.OptionRight.CALL
        assert pulled[3].asset.asset_type == Asset.AssetType.FUTURE and pulled[3].asset.multiplier == 50

    def test_parse_orders_order_data_and_submissions(self):
        broker, ds = _make_ibkr_broker()

        # decode_conidex
        assert broker.decode_conidex("28812380;;;111/1,222/-2") == {"111": "1", "222": "-2"}

        # _parse_broker_order for STK, OPT (valid + bad date), and BAG multileg
        def contract_details(cid):
            if str(cid) == "111":
                return {"instrument_type": "OPT", "right": "CALL", "strike": "200", "multiplier": 100, "maturity_date": "20250620"}
            if str(cid) == "222":
                return {"instrument_type": "OPT", "right": "PUT", "strike": "190", "multiplier": 100, "maturity_date": "INVALID"}
            return {"instrument_type": "STK"}

        ds.get_contract_details.side_effect = contract_details
        bag_raw = {
            "orderId": "5001",
            "secType": "BAG",
            "ticker": "AAPL",
            "side": "BUY",
            "totalSize": 2,
            "cashCcy": "USD",
            "timeInForce": "DAY",
            "status": "Submitted",
            "conidex": "28812380;;;111/1,222/-1",
            "price": "1.50",
            "stop_price": "",
            "goodTillDate": "20250620",
            "avgPrice": "1.45",
            "filledQuantity": 1,
        }
        bag_order = broker._parse_broker_order(bag_raw, "S1")
        assert bag_order.order_class == Order.OrderClass.MULTILEG
        assert len(bag_order.child_orders) == 2
        assert bag_order.child_orders[0].side == "buy"
        assert bag_order.child_orders[1].side == "sell"
        assert bag_order.child_orders[1].asset.expiration is None  # bad date handled gracefully
        assert bag_order.filled_quantity == Decimal("1")

        # _pull_broker_order (dict, object, not found)
        ds.get_broker_all_orders.return_value = [{"orderId": 5001}, SimpleNamespace(orderId="5002")]
        assert broker._pull_broker_order("5001") == {"orderId": 5001}
        assert broker._pull_broker_order(5002).orderId == "5002"
        assert broker._pull_broker_order("missing") is None

        # get_order_data_from_order: BUY/SELL/unknown, MOC/LOC, trail_percent, trail_price, missing conid, error
        moc = Order("S1", Asset("AAPL"), 10, "buy", order_type="market", time_in_force="cls")
        assert broker.get_order_data_from_order(moc)["orderType"] == "MOC"
        loc = Order("S1", Asset("AAPL"), 10, "sell", order_type="limit", limit_price=150.03, time_in_force="cls")
        loc_data = broker.get_order_data_from_order(loc)
        assert loc_data["orderType"] == "LOC" and loc_data["price"] == 150.0

        tr_pct = Order("S1", Asset("AAPL"), 10, "sell", order_type="trailing_stop", trail_percent=2.0)
        assert broker.get_order_data_from_order(tr_pct)["trailingType"] == "%"
        tr_amt = Order("S1", Asset("AAPL"), 10, "sell", order_type="trailing_stop", trail_price=1.5)
        assert broker.get_order_data_from_order(tr_amt)["trailingType"] == "amt"

        bad_side = Order("S1", Asset("AAPL"), 10, "buy")
        bad_side.is_buy_order = lambda: False
        bad_side.is_sell_order = lambda: False
        assert broker.get_order_data_from_order(bad_side) is None

        ds.get_conid_from_asset.return_value = None
        assert broker.get_order_data_from_order(moc) is None
        assert broker.get_order_data_from_orders([moc]) is None
        ds.get_conid_from_asset.return_value = 265598

        # get_order_data_multileg (valid + failure branches)
        o1 = Order("S1", Asset("AAPL"), 4, "buy", order_type="limit", stop_price=10.0, quote=Asset("USD", asset_type="forex"))
        o2 = Order("S1", Asset("AAPL"), 2, "sell", order_type="limit", quote=Asset("USD", asset_type="forex"))
        ds.get_conid_from_asset.side_effect = [111, 222]
        ml_data = broker.get_order_data_multileg([o1, o2], order_type="limit", duration="day", price=1.23)
        assert ml_data["orders"][0]["conidex"] == "28812380;;;111/2,222/-1"
        assert ml_data["orders"][0]["quantity"] == 2.0
        assert ml_data["orders"][0]["price"] == 1.2

        ds.get_conid_from_asset.side_effect = None
        ds.get_conid_from_asset.return_value = 265598
        # Multileg error cases
        o_no_q = Order("S1", Asset("AAPL"), 1, "buy")
        o_no_q.quote = None
        assert broker.get_order_data_multileg([o_no_q]) is None
        assert broker.get_order_data_multileg([Order("S1", Asset("AAPL"), 1, "buy", quote=Asset("ZZZ", asset_type="forex"))]) is None
        assert broker.get_order_data_multileg([bad_side]) is None
        o_zero = Order("S1", Asset("AAPL"), 0, "buy", quote=Asset("USD", asset_type="forex"))
        assert broker.get_order_data_multileg([o_zero]) is None

        # _submit_order: unsupported bracket refused, future auto-fill expiration, response None, success, exception
        brk_ord = Order(
            "S1", Asset("AAPL"), 1, "buy",
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=200.0, secondary_stop_price=100.0,
        )
        assert broker._submit_order(brk_ord).status == "error"

        fut_no_exp = Order("S1", Asset("ES", asset_type=Asset.AssetType.FUTURE), 1, "buy")
        ds.get_contract_details.side_effect = None
        ds.get_contract_details.return_value = {"maturity_date": "20250919"}
        res_fut = broker._submit_order(fut_no_exp)
        assert res_fut.asset.expiration == dt.date(2025, 9, 19)
        assert res_fut.identifier == "9001"

        ds.execute_order.return_value = None
        broker._submit_order(Order("S1", Asset("AAPL"), 1, "buy"))
        ds.execute_order.side_effect = RuntimeError("fail")
        broker._submit_order(Order("S1", Asset("AAPL"), 1, "buy"))
        ds.execute_order.side_effect = None

        # _submit_orders: multileg (credit/debit/even + None response) and non-multileg (success + None + exception)
        ds.execute_order.return_value = [{"order_id": "8001"}, {"order_id": "8002"}]
        for otype, price in [("credit", 1.5), ("credit", None), ("debit", 1.5), ("debit", None), ("even", None)]:
            res_ml = broker._submit_orders([o1, o2], is_multileg=True, order_type=otype, price=price)
            assert len(res_ml) == 1 and res_ml[0].identifier == "8001"
        ds.execute_order.return_value = None
        assert broker._submit_orders([o1, o2], is_multileg=True) is None
        assert broker._submit_orders([o1, o2], is_multileg=False) is None
        ds.execute_order.return_value = [{"order_id": "8101"}, {"order_id": "8102"}]
        res_plain = broker._submit_orders([o1, o2], is_multileg=False)
        assert [o.identifier for o in res_plain] == ["8101", "8102"]
        ds.execute_order.side_effect = RuntimeError("boom")
        assert broker._submit_orders([o1], is_multileg=False) is None
        ds.execute_order.side_effect = None

        # cancel_order & _modify_order
        broker.cancel_order(o1)
        assert ds.delete_order.called
        with pytest.raises(NotImplementedError):
            broker._modify_order(o1, limit_price=10.0)

        # _log_order_status across all asset types (success=True and False)
        for success in (True, False):
            broker._log_order_status(bag_order, "st", success=success)
            broker._log_order_status(Order("S1", Asset("AAPL"), 1, "buy"), "st", success=success)
            broker._log_order_status(Order("S1", Asset("SPY", asset_type="option", expiration=dt.date(2025, 6, 20), strike=500, right="CALL"), 1, "buy"), "st", success=success)
            broker._log_order_status(Order("S1", Asset("ES", asset_type="future", expiration="2025-06-20", multiplier=50), 1, "buy"), "st", success=success)
            broker._log_order_status(Order("S1", Asset("BTC", asset_type="crypto"), 1, "buy", quote=Asset("USD", asset_type="forex")), "st", success=success)

    def test_polling_and_stream_handlers(self):
        broker, ds = _make_ibkr_broker()
        broker._strategy_name = "S1"
        broker.sync_positions = MagicMock()
        ds.get_contract_details.return_value = {"instrument_type": "STK"}

        tracked_fill = Order("S1", Asset("AAPL"), 10, "buy", identifier="7001", status="submitted")
        tracked_cancel = Order("S1", Asset("AAPL"), 5, "buy", identifier="7002", status="submitted")
        tracked_err = Order("S1", Asset("AAPL"), 5, "buy", identifier="7003", status="submitted")
        tracked_same = Order("S1", Asset("AAPL"), 5, "buy", identifier="7004", status="submitted")
        tracked_gone = Order("S1", Asset("AAPL"), 5, "buy", identifier="7999", status="submitted")
        for o in (tracked_fill, tracked_cancel, tracked_err, tracked_same, tracked_gone):
            broker._new_orders.append(o)

        ds.get_broker_all_orders.return_value = [
            # Untracked new order
            {"orderId": "7000", "secType": "STK", "ticker": "AAPL", "side": "BUY", "totalSize": 1, "cashCcy": "USD", "timeInForce": "DAY", "status": "Submitted", "conid": 1},
            # Tracked filled
            {"orderId": "7001", "secType": "STK", "ticker": "AAPL", "side": "BUY", "totalSize": 10, "cashCcy": "USD", "timeInForce": "DAY", "status": "Filled", "conid": 1, "avgPrice": 150.0, "filledQuantity": 10},
            # Tracked canceled
            {"orderId": "7002", "secType": "STK", "ticker": "AAPL", "side": "BUY", "totalSize": 5, "cashCcy": "USD", "timeInForce": "DAY", "status": "Cancelled", "conid": 1},
            # Tracked error
            {"orderId": "7003", "secType": "STK", "ticker": "AAPL", "side": "BUY", "totalSize": 5, "cashCcy": "USD", "timeInForce": "DAY", "status": "error", "conid": 1},
            # Tracked equivalent status
            {"orderId": "7004", "secType": "STK", "ticker": "AAPL", "side": "BUY", "totalSize": 5, "cashCcy": "USD", "timeInForce": "DAY", "status": "PreSubmitted", "conid": 1},
        ]
        broker.do_polling()
        assert tracked_fill.is_filled()
        assert tracked_cancel.is_canceled()
        assert broker._get_broker_id_from_raw_orders([{"orderId": 1, "leg": [{"orderId": 2}]}]) == ["1", "2"]

        # Stream object, registered actions, and _run_stream
        broker.stream = broker._get_stream_object()
        broker._register_stream_events()
        broker._process_trade_event = MagicMock()
        broker.do_polling = MagicMock()
        actions = broker.stream._actions_mapping
        actions[broker.POLL_EVENT]()
        assert broker.do_polling.called
        assert actions[broker.NEW_ORDER](tracked_same) is True
        assert actions[broker.FILLED_ORDER](tracked_fill, 150.0, 10) is True
        actions[broker.CANCELED_ORDER](tracked_cancel)
        actions[broker.CASH_SETTLED](tracked_fill, 150.0, 10)
        active_err = Order("S1", Asset("AAPL"), 1, "buy", status="open")
        actions[broker.ERROR_ORDER](active_err, "bad")
        assert active_err.status == "error"

        # Exception paths inside handlers
        broker._process_trade_event.side_effect = RuntimeError("boom")
        actions[broker.NEW_ORDER](tracked_same)
        actions[broker.FILLED_ORDER](tracked_fill, 150.0, 10)
        actions[broker.CANCELED_ORDER](tracked_cancel)
        actions[broker.CASH_SETTLED](tracked_fill, 150.0, 10)
        actions[broker.ERROR_ORDER](Order("S1", Asset("AAPL"), 1, "buy", status="open"), "bad")

        broker._stream_established = MagicMock()
        broker.stream._run = MagicMock()
        broker._run_stream()
        assert broker._stream_established.called and broker.stream._run.called

    def test_extra_ibkr_rest_branches(self, monkeypatch):
        # Default data_source creation in __init__
        fake_ds = FakeIBKRDataSource()
        monkeypatch.setattr("lumibot.brokers.interactive_brokers_rest._get_ibkr_rest_data_class", lambda: (lambda cfg: fake_ds))
        b_def = InteractiveBrokersREST(config={"MARKET": "NYSE"}, data_source=None, connect_stream=False)
        assert b_def.data_source is fake_ds

        # Blank account_id returns None
        fake_ds.account_id = "   "
        assert b_def._order_checkpoint_account_identity() is None

        # _pull_broker_positions empty, _parse_broker_position unknown asset_type
        fake_ds.get_positions.return_value = []
        assert b_def._pull_broker_positions() == []
        with pytest.raises(UnboundLocalError):
            b_def._parse_broker_position({"asset_type": "unknown", "symbol": "X", "position": 1}, "S1")

        # _log_order_status option with string expiration & future with date expiration
        b_def._log_order_status(
            Order("S1", Asset("SPY", asset_type="option", expiration="2025-06-20", strike=500, right="CALL"), 1, "buy"),
            "ok",
            success=True,
        )
        b_def._log_order_status(
            Order("S1", Asset("ES", asset_type="future", expiration=dt.date(2025, 6, 20), multiplier=50), 1, "buy"),
            "ok",
            success=True,
        )

        # get_order_data_from_order exception caught & get_order_data_multileg missing conid / default MKT
        fake_ds.get_contract_rules.side_effect = RuntimeError("rules fail")
        assert b_def.get_order_data_from_order(Order("S1", Asset("AAPL"), 1, "buy")) is None
        fake_ds.get_contract_rules.side_effect = None

        fake_ds.get_conid_from_asset.return_value = None
        assert b_def.get_order_data_multileg([Order("S1", Asset("AAPL"), 1, "buy", quote=Asset("USD", asset_type="forex"))]) is None
        fake_ds.get_conid_from_asset.return_value = 265598
        o_none_type = Order("S1", Asset("AAPL"), 1, "buy", quote=Asset("USD", asset_type="forex"))
        o_none_type.order_type = None
        ml_def = b_def.get_order_data_multileg([o_none_type], order_type=None)
        assert ml_def is not None

        # do_polling: filled without filledQuantity uses quantity; already filled ignores late status; other status syncs
        b_def._strategy_name = "S1"
        b_def.sync_positions = MagicMock()
        fake_ds.get_contract_details.return_value = {"instrument_type": "STK"}
        o_already = Order("S1", Asset("AAPL"), 5, "buy", identifier="9101", status="fill")
        o_other = Order("S1", Asset("AAPL"), 5, "buy", identifier="9102", status="submitted")
        b_def._new_orders.append(o_already)
        b_def._new_orders.append(o_other)
        fake_ds.get_broker_all_orders.return_value = [
            {"orderId": "9101", "secType": "STK", "ticker": "AAPL", "side": "BUY", "totalSize": 5, "cashCcy": "USD", "timeInForce": "DAY", "status": "Filled", "conid": 1, "avgPrice": 150.0},
            {"orderId": "9102", "secType": "STK", "ticker": "AAPL", "side": "BUY", "totalSize": 5, "cashCcy": "USD", "timeInForce": "DAY", "status": "Inactive", "conid": 1},
        ]
        b_def.do_polling()
        assert o_already.is_filled()
