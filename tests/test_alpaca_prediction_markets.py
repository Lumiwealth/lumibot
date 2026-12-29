"""Offline unit tests for Alpaca Prediction Markets (Kalshi event contracts) support."""

from __future__ import annotations

import datetime as dt
import threading
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from alpaca.trading.models import Order as AlpacaSDKOrder
from alpaca.trading.models import Position as AlpacaSDKPosition
from pydantic import TypeAdapter, ValidationError

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED
from lumibot.data_sources import AlpacaData
from lumibot.entities import Asset, Order, Position
from lumibot.trading_builtins import SafeList


def _make_broker(*, is_paper: bool = True):
    broker = Alpaca.__new__(Alpaca)
    broker.name = "alpaca"
    broker.api = MagicMock()
    broker.api_key = "test-key"
    broker.api_secret = "test-secret"
    broker.oauth_token = ""
    broker.is_paper = is_paper
    broker.is_oauth_only = False
    broker._use_polling = False
    broker._unprocessed_orders = []
    broker._new_orders = []
    broker._filled_positions = SafeList(threading.RLock())
    broker._tracked_position_cache = {}
    broker._strategies = {}
    broker.quote_assets = set()
    broker._subscribers = []
    return broker


def _make_data(*, api_key="test-key", api_secret="test-secret", oauth_token=None, extra_config=None):
    cfg = {}
    if oauth_token:
        cfg["OAUTH_TOKEN"] = oauth_token
    else:
        cfg["API_KEY"] = api_key
        cfg["API_SECRET"] = api_secret
    if extra_config:
        cfg.update(extra_config)
    return AlpacaData(cfg)


def _mock_http_response(payload, status_code=200):
    resp = MagicMock()
    resp.status_code = status_code
    resp.ok = 200 <= status_code < 300
    resp.json.return_value = payload
    resp.text = str(payload)
    if status_code >= 400:
        import requests

        err = requests.HTTPError(f"{status_code} Error", response=resp)
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status.return_value = None
    return resp


def _sample_event_order_json(
    *,
    order_id="a1c4e8b2-6d3f-4a90-9c17-2b8e5f0d4a61",
    symbol="KXFED-26DEC-T4.00",
    side="buy",
    qty="10",
    limit_price="0.65",
    time_in_force="day",
    event_outcome="yes",
    status="new",
    client_order_id="lb-test-event-1",
    filled_qty="0",
    filled_avg_price=None,
    submitted_at="2026-12-29T15:04:12.402119Z",
):
    return {
        "id": order_id,
        "client_order_id": client_order_id,
        "created_at": submitted_at,
        "updated_at": submitted_at,
        "submitted_at": submitted_at,
        "asset_id": "c3d91a07-5e42-4b88-a1f6-7e0b2c4d8a90",
        "symbol": symbol,
        "asset_class": "event_contract",
        "event_outcome": event_outcome,
        "notional": None,
        "qty": qty,
        "filled_qty": filled_qty,
        "filled_avg_price": filled_avg_price,
        "order_class": "",
        "order_type": "limit",
        "type": "limit",
        "side": side,
        "time_in_force": time_in_force,
        "limit_price": limit_price,
        "stop_price": None,
        "status": status,
        "extended_hours": False,
        "legs": None,
        "trail_percent": None,
        "trail_price": None,
        "hwm": None,
    }


def _sample_event_position_json(
    *,
    symbol="KXFED-26DEC-T4.00",
    event_outcome="yes",
    qty="10",
    avg_entry_price="0.65",
    current_price="0.72",
    market_value="7.20",
    unrealized_pl="0.70",
):
    return {
        "asset_id": "c3d91a07-5e42-4b88-a1f6-7e0b2c4d8a90",
        "symbol": symbol,
        "exchange": "kalshi",
        "asset_class": "event_contract",
        "event_outcome": event_outcome,
        "asset_marginable": False,
        "qty": qty,
        "qty_available": qty,
        "avg_entry_price": avg_entry_price,
        "side": "long",
        "market_value": market_value,
        "cost_basis": "6.50",
        "unrealized_pl": unrealized_pl,
        "unrealized_plpc": "0.1077",
        "unrealized_intraday_pl": unrealized_pl,
        "unrealized_intraday_plpc": "0.1077",
        "current_price": current_price,
        "lastday_price": avg_entry_price,
        "change_today": "0.1077",
    }


# ---------------------------------------------------------------------------
# 1. Asset Mapping & Order Capabilities Matrix
# ---------------------------------------------------------------------------


def test_asset_type_map_and_order_support_for_prediction_contract():
    broker = _make_broker()
    assert "event_contract" in Alpaca.ASSET_TYPE_MAP["prediction_contract"]
    assert broker.map_asset_type("event_contract") == "prediction_contract"
    assert broker.map_asset_type("EVENT_CONTRACT") == "prediction_contract"

    single_caps = Alpaca.order_capabilities(execution_mode="single_trade")
    strat_caps = Alpaca.order_capabilities(execution_mode="strategy")
    assert "prediction_contract" in single_caps["byAsset"]

    pm_single = single_caps["byAsset"]["prediction_contract"]
    pm_strat = strat_caps["byAsset"]["prediction_contract"]
    assert pm_single["orderTypes"] == ["limit"]
    assert pm_single["orderClasses"] == ["simple"]
    assert pm_single["atomicMultileg"] is False
    assert set(pm_strat["orderTypes"]) == {"limit", "smart_limit"}

    assert broker.supports_order(order_type="limit", asset_type="prediction_contract").mode == ORDER_NATIVE
    assert broker.supports_order(order_type="smart_limit", asset_type="prediction_contract").mode == ORDER_SIMULATED
    for unsupported_type in ("market", "stop", "stop_limit", "trailing_stop"):
        res = broker.supports_order(order_type=unsupported_type, asset_type="prediction_contract")
        assert res.mode == ORDER_UNSUPPORTED
        assert "not supported" in res.reason.lower()
    for unsupported_cls in ("bracket", "oto", "oco"):
        res = broker.supports_order(order_type="limit", order_class=unsupported_cls, asset_type="prediction_contract")
        assert res.mode == ORDER_UNSUPPORTED


# ---------------------------------------------------------------------------
# 2. Direct REST Order Submission, Validation, Recovery, Patch & Close
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "outcome,raw_side,expected_side,tif,limit_price,expected_price",
    [
        ("yes", "buy", "buy", "day", 0.65, "0.65"),
        ("no", "buy_to_open", "buy", "gtc", 0.35, "0.35"),
        ("yes", "sell_to_close", "sell", "ioc", 0.01, "0.01"),
        ("no", "sell", "sell", "fok", 0.99, "0.99"),
    ],
)
def test_submit_prediction_contract_order_sends_raw_rest_payload(
    outcome, raw_side, expected_side, tif, limit_price, expected_price
):
    broker = _make_broker()
    returned = _sample_event_order_json(
        symbol="KXFED-26DEC-T4.00",
        side=expected_side,
        qty="10",
        limit_price=expected_price,
        time_in_force=tif,
        event_outcome=outcome,
        status="accepted",
    )
    broker.api.post.return_value = returned

    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome=outcome)
    order = Order(
        "pm-strat",
        asset,
        Decimal("10"),
        side=raw_side,
        order_type=Order.OrderType.LIMIT,
        limit_price=limit_price,
        time_in_force=tif,
    )

    submitted = broker._submit_order(order)

    broker.api.submit_order.assert_not_called()
    broker.api.post.assert_called_once()
    path, payload = broker.api.post.call_args.args
    assert path == "/orders"
    assert payload["symbol"] == "KXFED-26DEC-T4.00"
    assert payload["qty"] == "10"
    assert payload["side"] == expected_side
    assert payload["type"] == "limit"
    assert payload["limit_price"] == expected_price
    assert payload["time_in_force"] == tif
    assert payload["event_outcome"] == outcome
    assert isinstance(payload["client_order_id"], str) and 8 <= len(payload["client_order_id"]) <= 48
    assert submitted.identifier == returned["id"]
    assert submitted.status == Order.OrderStatus.OPEN
    assert submitted in broker._unprocessed_orders


def test_submit_prediction_contract_gtd_uses_good_till_date():
    broker = _make_broker()
    broker.api.post.return_value = _sample_event_order_json(time_in_force="gtd")
    expires = dt.datetime(2026, 12, 31, 23, 59, 0, tzinfo=dt.timezone.utc)
    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    order = Order(
        "pm-strat",
        asset,
        5,
        side="buy",
        order_type=Order.OrderType.LIMIT,
        limit_price=0.50,
        time_in_force="gtd",
        good_till_date=expires,
    )

    broker._submit_order(order)

    _, payload = broker.api.post.call_args.args
    assert payload["time_in_force"] == "gtd"
    assert payload["expires_at"] == "2026-12-31T23:59:00Z"


@pytest.mark.parametrize(
    "asset_kwargs,order_kwargs,match",
    [
        ({"outcome": None}, {"limit_price": 0.50, "order_type": "limit"}, "outcome"),
        ({"outcome": "maybe"}, {"limit_price": 0.50, "order_type": "limit"}, "outcome"),
        ({"outcome": "yes"}, {"order_type": "market"}, "limit"),
        ({"outcome": "yes"}, {"stop_price": 0.50, "order_type": "stop"}, "limit"),
        ({"outcome": "yes"}, {"stop_price": 0.50, "stop_limit_price": 0.51, "order_type": "stop_limit"}, "limit"),
        ({"outcome": "yes"}, {"trail_percent": 2.0, "order_type": "trailing_stop"}, "limit"),
        ({"outcome": "yes"}, {"limit_price": 0.50, "order_type": "limit", "quantity": Decimal("1.5")}, "whole"),
        ({"outcome": "yes"}, {"limit_price": 0.00, "order_type": "limit"}, "0.01"),
        ({"outcome": "yes"}, {"limit_price": 1.00, "order_type": "limit"}, "0.99"),
        ({"outcome": "yes"}, {"limit_price": -0.10, "order_type": "limit"}, "0.01"),
        ({"outcome": "yes"}, {"limit_price": 0.50, "order_type": "limit", "time_in_force": "opg"}, "time_in_force"),
        ({"outcome": "yes"}, {"limit_price": 0.50, "order_type": "limit", "time_in_force": "gtd"}, "expires_at"),
    ],
)
def test_submit_prediction_contract_validation_rejects_before_http(asset_kwargs, order_kwargs, match):
    broker = _make_broker()
    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, **asset_kwargs)
    qty = order_kwargs.pop("quantity", 5)
    order = Order("pm-strat", asset, qty, side="buy", **order_kwargs)

    with pytest.raises(ValueError, match=match):
        broker._submit_order(order)

    broker.api.post.assert_not_called()
    broker.api.submit_order.assert_not_called()


def test_submit_prediction_contract_recovers_via_raw_client_order_id_lookup():
    broker = _make_broker()
    broker.api.post.side_effect = RuntimeError("504 Gateway Time-out")
    seen = {}

    def fake_get(path, data=None, **kwargs):
        seen["path"] = path
        seen["data"] = data
        return _sample_event_order_json(
            order_id="recovered-ev-1",
            symbol="KXFED-26DEC-T4.00",
            side="buy",
            qty="4",
            limit_price="0.42",
            event_outcome="no",
            client_order_id=data["client_order_id"],
            status="new",
        )

    broker.api.get.side_effect = fake_get

    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    order = Order("pm-strat", asset, 4, side="buy", order_type="limit", limit_price=0.42, time_in_force="day")

    result = broker._submit_order(order)

    assert seen["path"] == "/orders:by_client_order_id"
    assert result.identifier == "recovered-ev-1"
    assert result.status == "new"


def test_submit_prediction_contract_recovery_refuses_mismatched_event_outcome():
    broker = _make_broker()
    broker.api.post.side_effect = RuntimeError("504 Gateway Time-out")
    broker.api.get.side_effect = lambda path, data=None, **kw: _sample_event_order_json(
        order_id="wrong-outcome-1",
        symbol="KXFED-26DEC-T4.00",
        side="buy",
        qty="4",
        limit_price="0.42",
        event_outcome="yes",
        client_order_id=data["client_order_id"],
    )

    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    order = Order("pm-strat", asset, 4, side="buy", order_type="limit", limit_price=0.42, time_in_force="day")

    with pytest.raises(RuntimeError, match="504 Gateway Time-out"):
        broker._submit_order(order)


def test_modify_prediction_contract_order_uses_raw_patch_and_validates_price():
    broker = _make_broker()
    old_id = "11111111-1111-4111-8111-111111111111"
    new_id = "22222222-2222-4222-8222-222222222222"
    raw_open = _sample_event_order_json(order_id=old_id, status="new", limit_price="0.60", qty="10")
    raw_replaced = _sample_event_order_json(order_id=new_id, status="new", limit_price="0.70", qty="12")

    # Simulate alpaca-py Pydantic ValidationError on get_order_by_id
    try:
        AlpacaSDKOrder(**raw_open)
    except ValidationError as real_val_err:
        pydantic_err = real_val_err

    broker.api.get_order_by_id.side_effect = pydantic_err
    broker.api.get.return_value = raw_open
    broker.api.patch.return_value = raw_replaced

    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    order = Order("pm-strat", asset, 10, side="buy", order_type="limit", limit_price=0.60)
    order.set_identifier(old_id)

    modified = broker._modify_order(order, limit_price=0.70, quantity=12)

    broker.api.replace_order_by_id.assert_not_called()
    broker.api.patch.assert_called_once_with(f"/orders/{old_id}", {"qty": "12", "limit_price": "0.70"})
    assert modified.identifier == new_id
    assert modified.custom_params["replaced_order_id"] == old_id
    assert modified.limit_price == 0.70
    assert modified.quantity == Decimal("12")

    # Invalid stop_price or out-of-range limit_price is rejected before PATCH
    with pytest.raises(ValueError, match="(?i)stop"):
        broker._modify_order(order, stop_price=0.50)
    with pytest.raises(ValueError, match="0.99"):
        broker._modify_order(order, limit_price=1.05)


def test_close_position_order_for_prediction_contract_is_ioc_limit_at_one_cent():
    broker = _make_broker()
    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    pos = Position("pm-strat", asset, Decimal("10"))

    close_order = broker._create_position_closing_order(pos)

    assert close_order.asset == asset
    assert close_order.side == Order.OrderSide.SELL
    assert close_order.quantity == Decimal("10")
    assert close_order.order_type == Order.OrderType.LIMIT
    assert close_order.limit_price == 0.01
    assert close_order.time_in_force == "ioc"
    assert close_order.reduce_only is True


# ---------------------------------------------------------------------------
# 3. Mixed-Account Pydantic Crash Bypass (Positions, Orders, Polling, Cancel)
# ---------------------------------------------------------------------------


def test_mixed_account_positions_bypass_real_alpaca_py_pydantic_validation_error():
    broker = _make_broker()
    mixed_positions_json = [
        {
            "asset_id": "904837e3-3b76-47ec-b432-046db621571b",
            "symbol": "AAPL",
            "exchange": "NASDAQ",
            "asset_class": "us_equity",
            "qty": "5",
            "avg_entry_price": "200.00",
            "side": "long",
            "market_value": "1050.00",
            "cost_basis": "1000.00",
            "unrealized_pl": "50.00",
            "current_price": "210.00",
        },
        {
            "asset_id": "11111111-2222-4333-8444-555555555555",
            "symbol": "BTCUSD",
            "exchange": "CRYPTO",
            "asset_class": "crypto",
            "qty": "0.5",
            "avg_entry_price": "90000.00",
            "side": "long",
            "market_value": "46000.00",
            "cost_basis": "45000.00",
            "unrealized_pl": "1000.00",
            "current_price": "92000.00",
        },
        {
            "asset_id": "98359ef7-5124-49f3-85ea-5cf02df6defa",
            "symbol": "SPY261218C00600000",
            "exchange": "",
            "asset_class": "us_option",
            "qty": "2",
            "avg_entry_price": "5.00",
            "side": "long",
            "market_value": "1100.00",
            "cost_basis": "1000.00",
            "unrealized_pl": "100.00",
            "current_price": "5.50",
        },
        _sample_event_position_json(symbol="KXFED-26DEC-T4.00", event_outcome="yes", qty="10"),
        _sample_event_position_json(
            symbol="KXBTC-26DEC-T100000",
            event_outcome="no",
            qty="25",
            avg_entry_price="0.40",
            current_price="0.44",
            market_value="11.00",
            unrealized_pl="1.00",
        ),
    ]

    # Confirm real alpaca-py Pydantic model actually crashes on this mixed payload!
    with pytest.raises(ValidationError) as exc_info:
        TypeAdapter(list[AlpacaSDKPosition]).validate_python(mixed_positions_json)

    broker.api.get_all_positions.side_effect = exc_info.value
    broker.api.get.return_value = mixed_positions_json

    positions = broker._pull_positions(SimpleNamespace(name="mixed-strat"))

    broker.api.get.assert_called_once_with("/positions")
    assert len(positions) == 5

    by_key = {(p.asset.symbol, p.asset.asset_type, p.asset.outcome): p for p in positions}
    assert ("AAPL", Asset.AssetType.STOCK, None) in by_key
    assert ("BTC", Asset.AssetType.CRYPTO, None) in by_key
    assert ("SPY", Asset.AssetType.OPTION, None) in by_key

    yes_pos = by_key[("KXFED-26DEC-T4.00", Asset.AssetType.PREDICTION_CONTRACT, "yes")]
    assert yes_pos.quantity == Decimal("10")
    assert yes_pos.asset.precision == "0.01"
    assert yes_pos.avg_fill_price == 0.65
    assert yes_pos.current_price == 0.72
    assert yes_pos.market_value == 7.20
    assert yes_pos.pnl == 0.70
    assert yes_pos.side == Position.PositionSide.LONG

    no_pos = by_key[("KXBTC-26DEC-T100000", Asset.AssetType.PREDICTION_CONTRACT, "no")]
    assert no_pos.quantity == Decimal("25")
    assert no_pos.asset.outcome == "no"


def test_pull_single_prediction_contract_position_uses_raw_rest():
    broker = _make_broker()
    raw_pos = _sample_event_position_json(symbol="KXFED-26DEC-T4.00", event_outcome="no", qty="7")
    broker.api.get.return_value = raw_pos

    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    pos = broker._pull_position("pm-strat", asset)

    broker.api.get_position.assert_not_called()
    broker.api.get.assert_called_once_with("/positions/KXFED-26DEC-T4.00")
    assert pos.asset.symbol == "KXFED-26DEC-T4.00"
    assert pos.asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT
    assert pos.asset.outcome == "no"
    assert pos.quantity == Decimal("7")


def test_mixed_account_orders_bypass_real_alpaca_py_pydantic_validation_error_with_pagination():
    broker = _make_broker()
    stock_order = {
        "id": "10000000-0000-4000-8000-000000000001",
        "client_order_id": "lb-stock-1",
        "created_at": "2026-12-29T14:00:00Z",
        "updated_at": "2026-12-29T14:00:01Z",
        "submitted_at": "2026-12-29T14:00:00Z",
        "asset_id": "904837e3-3b76-47ec-b432-046db621571b",
        "symbol": "AAPL",
        "asset_class": "us_equity",
        "notional": None,
        "qty": "5",
        "filled_qty": "5",
        "filled_avg_price": "205.50",
        "order_class": "simple",
        "order_type": "market",
        "type": "market",
        "side": "buy",
        "time_in_force": "day",
        "limit_price": None,
        "stop_price": None,
        "status": "filled",
        "extended_hours": False,
        "legs": None,
    }
    event_order = _sample_event_order_json(
        order_id="20000000-0000-4000-8000-000000000002",
        symbol="KXFED-26DEC-T4.00",
        event_outcome="yes",
        status="new",
        submitted_at="2026-12-29T15:00:00Z",
    )
    mixed_orders_json = [stock_order, event_order]

    # Confirm real alpaca-py Pydantic model actually crashes on this mixed order list!
    with pytest.raises(ValidationError) as exc_info:
        TypeAdapter(list[AlpacaSDKOrder]).validate_python(mixed_orders_json)

    broker.api.get_orders.side_effect = exc_info.value

    def fake_get(path, params=None, **kw):
        assert path == "/orders"
        if params.get("status") == "all":
            return mixed_orders_json
        if params.get("status") == "open":
            return [event_order]
        return []

    broker.api.get.side_effect = fake_get

    raw_orders = broker._pull_broker_all_orders()
    parsed = [broker._parse_broker_order(o, "mixed-strat") for o in raw_orders]

    assert len(parsed) == 2
    by_id = {str(o.identifier): o for o in parsed}
    ev = by_id["20000000-0000-4000-8000-000000000002"]
    assert ev.asset.symbol == "KXFED-26DEC-T4.00"
    assert ev.asset.asset_type == Asset.AssetType.PREDICTION_CONTRACT
    assert ev.asset.outcome == "yes"
    assert ev.asset.precision == "0.01"
    assert ev.limit_price == 0.65
    assert ev.quantity == Decimal("10")

    st = by_id["10000000-0000-4000-8000-000000000001"]
    assert st.asset.symbol == "AAPL"
    assert st.asset.asset_type == Asset.AssetType.STOCK
    assert float(st.avg_fill_price) == pytest.approx(205.50)


def test_cancel_order_reconciles_filled_raw_event_contract_dict_on_422():
    from alpaca.common.exceptions import APIError

    broker = _make_broker()
    order_id = "33333333-3333-4333-8333-333333333333"
    filled_raw = _sample_event_order_json(
        order_id=order_id,
        status="filled",
        filled_qty="10",
        filled_avg_price="0.64",
    )
    cancel_err = APIError("order already filled")
    cancel_err._http_error = SimpleNamespace(response=SimpleNamespace(status_code=422))
    broker.api.cancel_order_by_id.side_effect = cancel_err
    with pytest.raises(ValidationError) as exc_info:
        AlpacaSDKOrder(**filled_raw)
    broker.api.get_order_by_id.side_effect = exc_info.value
    broker.api.get.return_value = filled_raw
    broker._reconcile_cumulative_execution = MagicMock(return_value=True)

    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    order = Order("pm-strat", asset, 10, side="buy", order_type="limit", limit_price=0.65)
    order.set_identifier(order_id)

    broker.cancel_order(order)

    broker._reconcile_cumulative_execution.assert_called_once()
    call_args = broker._reconcile_cumulative_execution.call_args
    assert call_args.args[1] == "10"
    assert call_args.args[2] == "0.64"
    assert call_args.kwargs["terminal"] is True


def test_do_polling_handles_raw_event_contract_orders_without_crashing():
    broker = _make_broker()
    broker._use_polling = True
    broker.sync_positions = MagicMock()
    broker._apply_direct_order_observation = MagicMock()

    order_id = "44444444-4444-4444-8444-444444444444"
    missing_id = "55555555-5555-4555-8555-555555555555"
    raw_order = _sample_event_order_json(order_id=order_id, status="filled", filled_qty="10", filled_avg_price="0.65")
    raw_missing = _sample_event_order_json(order_id=missing_id, status="canceled", filled_qty="0")

    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    stored_1 = Order("pm-strat", asset, 10, side="buy", order_type="limit", limit_price=0.65)
    stored_1.set_identifier(order_id)
    stored_2 = Order("pm-strat", asset, 5, side="buy", order_type="limit", limit_price=0.55)
    stored_2.set_identifier(missing_id)

    broker._pull_broker_all_orders = MagicMock(return_value=[raw_order])
    broker.get_all_orders = MagicMock(return_value=[stored_1, stored_2])
    broker.get_tracked_orders = MagicMock(return_value=[stored_1, stored_2])
    with pytest.raises(ValidationError) as exc_info:
        AlpacaSDKOrder(**raw_missing)
    broker.api.get_order_by_id.side_effect = exc_info.value
    broker.api.get.return_value = raw_missing

    broker.do_polling()

    assert broker._apply_direct_order_observation.call_count == 2


# ---------------------------------------------------------------------------
# 4. AlpacaData: Market Data, YES/NO Mapping, 24/7 Bars & Discovery
# ---------------------------------------------------------------------------


def test_alpaca_data_allows_prediction_contract_and_enforces_https_and_auth_headers():
    data = _make_data(api_key="my-key", api_secret="my-secret")
    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    data._validate_market_data_asset(asset)

    # Rejects insecure HTTP data URL override
    with pytest.raises(ValueError, match="HTTPS"):
        _make_data(extra_config={"EVENT_CONTRACTS_DATA_BASE_URL": "http://data.alpaca.markets"})

    # API key auth headers + allow_redirects=False
    session = MagicMock()
    session.request.return_value = _mock_http_response({"Crypto": ["btc"]})
    data._event_contract_session = session

    cats = data.get_event_contract_categories()
    assert cats == {"Crypto": ["btc"]}
    call_kwargs = session.request.call_args.kwargs
    assert call_kwargs["allow_redirects"] is False
    assert call_kwargs["timeout"] is not None
    assert call_kwargs["headers"]["APCA-API-KEY-ID"] == "my-key"
    assert call_kwargs["headers"]["APCA-API-SECRET-KEY"] == "my-secret"
    assert session.request.call_args.args[1] == "https://data.alpaca.markets/v1/event_contracts/categories"
    assert call_kwargs["params"] == {"exchanges": "kalshi"}

    # OAuth Bearer auth headers
    oauth_data = _make_data(oauth_token="oauth-tok-123")
    oauth_session = MagicMock()
    oauth_session.request.return_value = _mock_http_response({"Crypto": ["btc"]})
    oauth_data._event_contract_session = oauth_session
    oauth_data.get_event_contract_categories()
    assert oauth_session.request.call_args.kwargs["headers"]["Authorization"] == "Bearer oauth-tok-123"


def test_alpaca_data_yes_and_no_quote_mapping_and_zero_empty_side():
    data = _make_data()
    session = MagicMock()
    quote_payload = {
        "quotes": {
            "KXHIGHNY-26AUG08-T89": {
                "t": "2026-08-07T22:38:53.000000000Z",
                "ybp": "0.47",
                "ybs": "14",
                "yap": "0.49",
                "yas": "82.81",
                "nbp": "0.51",
                "nbs": "82.81",
                "nap": "0.53",
                "nas": "14",
                "x": "kalshi",
            },
            "KXONESIDED": {
                "t": "2026-08-07T22:39:00Z",
                "ybp": "0",
                "ybs": "0",
                "yap": "0.60",
                "yas": "10",
                "nbp": "0.40",
                "nbs": "10",
                "nap": "0",
                "nas": "0",
                "x": "kalshi",
            },
        }
    }
    session.request.return_value = _mock_http_response(quote_payload)
    data._event_contract_session = session

    yes_asset = Asset("KXHIGHNY-26AUG08-T89", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    no_asset = Asset("KXHIGHNY-26AUG08-T89", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    one_sided_yes = Asset("KXONESIDED", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    one_sided_no = Asset("KXONESIDED", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")

    q_yes = data.get_quote(yes_asset)
    assert q_yes.bid == pytest.approx(0.47)
    assert q_yes.ask == pytest.approx(0.49)
    assert q_yes.price == pytest.approx(0.48)
    assert q_yes.bid_size == pytest.approx(14.0)
    assert q_yes.ask_size == pytest.approx(82.81)
    assert q_yes.raw_data["exchange"] == "kalshi"

    q_no = data.get_quote(no_asset)
    assert q_no.bid == pytest.approx(0.51)
    assert q_no.ask == pytest.approx(0.53)
    assert q_no.price == pytest.approx(0.52)
    assert q_no.bid_size == pytest.approx(82.81)
    assert q_no.ask_size == pytest.approx(14.0)

    # Batched get_quotes deduplicates symbols on the wire and handles 0 = empty side
    session.request.reset_mock()
    batched = data.get_quotes([yes_asset, no_asset, one_sided_yes, one_sided_no])
    assert session.request.call_count == 1
    assert session.request.call_args.kwargs["params"]["symbols"] == "KXHIGHNY-26AUG08-T89,KXONESIDED"
    assert session.request.call_args.kwargs["params"]["exchange"] == "kalshi"

    assert batched[yes_asset].bid == pytest.approx(0.47)
    assert batched[no_asset].bid == pytest.approx(0.51)
    assert batched[one_sided_yes].bid is None
    assert batched[one_sided_yes].bid_size is None
    assert batched[one_sided_yes].ask == pytest.approx(0.60)
    assert batched[one_sided_yes].price is None
    assert batched[one_sided_no].bid == pytest.approx(0.40)
    assert batched[one_sided_no].ask is None
    assert batched[one_sided_no].ask_size is None
    assert batched[one_sided_no].price is None

    # Missing outcome raises before HTTP
    session.request.reset_mock()
    with pytest.raises(ValueError, match="outcome"):
        data.get_quote(Asset("KXHIGHNY-26AUG08-T89", asset_type=Asset.AssetType.PREDICTION_CONTRACT))
    session.request.assert_not_called()


def test_alpaca_data_last_price_inverts_yes_trade_price_for_no_and_falls_back_to_quote():
    data = _make_data()
    session = MagicMock()
    trade_resp = _mock_http_response(
        {
            "trades": {
                "KXFED-26DEC-T4.00": {
                    "p": "0.46",
                    "s": "13",
                    "t": "2026-12-29T12:00:00Z",
                    "tks": "no",
                    "x": "kalshi",
                }
            }
        }
    )
    quote_resp = _mock_http_response(
        {
            "quotes": {
                "KXEMPTY": {
                    "t": "2026-12-29T12:00:00Z",
                    "ybp": "0.30",
                    "ybs": "5",
                    "yap": "0.34",
                    "yas": "5",
                    "nbp": "0.66",
                    "nbs": "5",
                    "nap": "0.70",
                    "nas": "5",
                    "x": "kalshi",
                }
            }
        }
    )
    session.request.side_effect = [
        trade_resp,
        trade_resp,
        # No trades -> falls back to latest quote mid
        _mock_http_response({"trades": {}}),
        quote_resp,
    ]
    data._event_contract_session = session

    yes_asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    no_asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    no_trade_asset = Asset("KXEMPTY", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")

    assert data.get_last_price(yes_asset) == pytest.approx(0.46)
    assert data.get_last_price(no_asset) == pytest.approx(0.54)
    assert data.get_last_price(no_trade_asset) == pytest.approx(0.68)


def test_alpaca_data_event_contract_bars_are_24_7_paginated_and_invert_for_no():
    data = _make_data()
    data._delay = dt.timedelta(minutes=16)  # Equity delay must NOT be applied to prediction contracts!
    session = MagicMock()
    # Weekend / after-hours timestamps (Sunday 02:00-02:01 UTC) to verify 24/7 preservation!
    page_1 = {
        "bars": {
            "KXHIGHNY-26AUG08-T89": [
                {
                    "t": "2026-08-09T02:00:00Z",
                    "o": "0.28",
                    "h": "0.35",
                    "l": "0.20",
                    "c": "0.23",
                    "v": "100",
                    "n": 10,
                    "vw": "0.25",
                },
            ]
        },
        "next_page_token": "tok-2",
    }
    page_2 = {
        "bars": {
            "KXHIGHNY-26AUG08-T89": [
                {
                    "t": "2026-08-09T02:01:00Z",
                    "o": "0.23",
                    "h": "0.30",
                    "l": "0.22",
                    "c": "0.27",
                    "v": "50",
                    "n": 5,
                    "vw": "0.26",
                },
            ]
        },
        "next_page_token": None,
    }
    session.request.side_effect = [_mock_http_response(page_1), _mock_http_response(page_2)]
    data._event_contract_session = session

    no_asset = Asset("KXHIGHNY-26AUG08-T89", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    with patch("lumibot.data_sources.alpaca_data._date_n_trading_days_from_date") as nyse_cal:
        bars = data.get_historical_prices(no_asset, length=2, timestep="minute", include_after_hours=False)
        nyse_cal.assert_not_called()

    assert bars is not None
    df = bars.df
    assert len(df) == 2
    # Row 0: YES (o=0.28, h=0.35, l=0.20, c=0.23, vw=0.25) -> NO (o=0.72, h=0.80, l=0.65, c=0.77, vw=0.75)
    assert df.iloc[0]["open"] == pytest.approx(0.72)
    assert df.iloc[0]["high"] == pytest.approx(0.80)
    assert df.iloc[0]["low"] == pytest.approx(0.65)
    assert df.iloc[0]["close"] == pytest.approx(0.77)
    assert df.iloc[0]["volume"] == pytest.approx(100.0)
    assert df.iloc[1]["close"] == pytest.approx(0.73)

    # Confirm second page used next_page_token and timeframe=1Min
    assert session.request.call_count == 2
    assert session.request.call_args_list[0].kwargs["params"]["timeframe"] == "1Min"
    assert session.request.call_args_list[1].kwargs["params"]["page_token"] == "tok-2"


def test_alpaca_data_get_bars_batches_prediction_contracts_yes_and_no_together():
    data = _make_data()
    session = MagicMock()
    session.request.return_value = _mock_http_response(
        {
            "bars": {
                "KXFED-26DEC-T4.00": [
                    {
                        "t": "2026-12-28T05:00:00Z",
                        "o": "0.60",
                        "h": "0.65",
                        "l": "0.55",
                        "c": "0.62",
                        "v": "40",
                        "n": 4,
                        "vw": "0.61",
                    },
                ]
            },
            "next_page_token": None,
        }
    )
    data._event_contract_session = session

    yes_asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    no_asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    with patch("lumibot.data_sources.alpaca_data._date_n_trading_days_from_date") as nyse_cal:
        res = data.get_bars([yes_asset, no_asset], length=1, timestep="hour")
        nyse_cal.assert_not_called()

    assert session.request.call_count == 1
    assert session.request.call_args.kwargs["params"]["symbols"] == "KXFED-26DEC-T4.00"
    assert session.request.call_args.kwargs["params"]["timeframe"] == "1Hour"
    assert res[yes_asset].df.iloc[0]["close"] == pytest.approx(0.62)
    assert res[no_asset].df.iloc[0]["close"] == pytest.approx(0.38)
    assert res[no_asset].df.iloc[0]["high"] == pytest.approx(0.45)
    assert res[no_asset].df.iloc[0]["low"] == pytest.approx(0.35)


def test_alpaca_data_search_markets_and_get_market_metadata_match_kalshi_contract():
    data = _make_data()
    session = MagicMock()

    series_payload = {
        "series": [
            {
                "exchange": "kalshi",
                "symbol": "KXWEATHER",
                "title": "Weather Temp",
                "categories": ["Weather"],
                "tags": ["temp"],
                "volume": "50000",
            },
            {
                "exchange": "kalshi",
                "symbol": "KXFED",
                "title": "Fed Interest Rate",
                "categories": ["Economics"],
                "tags": ["fed", "rates"],
                "volume": "250000",
            },
            {
                "exchange": "kalshi",
                "symbol": "KXFEDOLD",
                "title": "Fed Rate Legacy",
                "categories": ["Economics"],
                "tags": ["fed"],
                "volume": "100",
            },
        ],
        "next_page_token": None,
    }
    fed_contract = {
        "exchange": "kalshi",
        "symbol": "KXFED-26DEC-T4.00",
        "event_symbol": "KXFED-26DEC",
        "contract_type": "binary",
        "status": "active",
        "title": "Will the Fed rate be above 4.00% in Dec 2026?",
        "subtitle": "Above 4.00%",
        "categories": ["Economics"],
        "tags": ["fed", "rates"],
        "rules_primary": "Resolves Yes if target rate exceeds 4.00%.",
        "rules_secondary": "Per official FOMC statement.",
        "open_ts": "2026-10-01T00:00:00Z",
        "close_ts": "2026-12-18T19:00:00Z",
        "expected_resolution_ts": "2026-12-18T20:00:00Z",
        "can_close_early": False,
        "currency": "USD",
        "updated_at": "2026-12-28T10:00:00Z",
    }

    def fake_request(method, url, **kwargs):
        params = kwargs.get("params") or {}
        if url.endswith("/v1/event_contracts/series"):
            return _mock_http_response(series_payload)
        if url.endswith("/v1/event_contracts/contracts"):
            if params.get("series_symbols") == "KXFED" or params.get("symbols") == "KXFED-26DEC-T4.00":
                return _mock_http_response({"contracts": [fed_contract], "next_page_token": None})
            return _mock_http_response({"contracts": [], "next_page_token": None})
        if url.endswith("/v1/event_contracts/events"):
            return _mock_http_response(
                {
                    "events": [
                        {
                            "exchange": "kalshi",
                            "symbol": "KXFED-26DEC",
                            "series_symbol": "KXFED",
                            "title": "Fed Dec 2026",
                            "contracts": [fed_contract],
                            "updated_at": "2026-12-28T10:00:00Z",
                        }
                    ],
                    "next_page_token": None,
                }
            )
        if url.endswith("/v1/event_contracts/snapshots"):
            return _mock_http_response(
                {
                    "snapshots": {
                        "KXFED-26DEC-T4.00": {
                            "latestTrade": {
                                "p": "0.65",
                                "s": "10",
                                "t": "2026-12-29T12:00:00Z",
                                "tks": "yes",
                                "x": "kalshi",
                            }
                        }
                    }
                }
            )
        raise AssertionError(f"Unexpected URL: {url}")

    session.request.side_effect = fake_request
    data._event_contract_session = session

    # Topic search finds high-volume matching series first and builds Kalshi-compatible market records
    markets = data.search_markets("fed rate", limit=5)
    assert len(markets) == 1
    m = markets[0]
    assert m["symbol"] == "KXFED-26DEC-T4.00"
    assert m["ticker"] == "KXFED-26DEC-T4.00"
    assert m["event_ticker"] == "KXFED-26DEC"
    assert m["outcomes"] == ["yes", "no"]
    outcome_assets = [Asset.from_dict(a) for a in m["outcome_assets"]]
    assert [(a.symbol, a.asset_type, a.outcome, a.precision) for a in outcome_assets] == [
        ("KXFED-26DEC-T4.00", Asset.AssetType.PREDICTION_CONTRACT, "yes", "0.01"),
        ("KXFED-26DEC-T4.00", Asset.AssetType.PREDICTION_CONTRACT, "no", "0.01"),
    ]

    # Unmatched topic returns empty without unrelated markets
    assert data.search_markets("nonexistent-topic-xyz", limit=5) == []

    # get_market_metadata accepts symbol or Asset and returns enriched dict
    meta = data.get_market_metadata(Asset("KXFED-26DEC-T4.00", Asset.AssetType.PREDICTION_CONTRACT, outcome="yes"))
    assert meta["ticker"] == "KXFED-26DEC-T4.00"
    assert meta["outcomes"] == ["yes", "no"]
    assert len(meta["outcome_assets"]) == 2

    # get_event returns nested enriched markets
    ev = data.get_event("KXFED-26DEC")
    assert ev["event_ticker"] == "KXFED-26DEC"
    assert ev["series_ticker"] == "KXFED"
    assert ev["markets"][0]["ticker"] == "KXFED-26DEC-T4.00"
    assert ev["markets"][0]["outcomes"] == ["yes", "no"]

    # get_market_rules returns structured rules + outcome_assets
    rules = data.get_market_rules("KXFED-26DEC-T4.00")
    assert rules["question"] == fed_contract["title"]
    assert "exceeds 4.00%" in rules["description"]
    assert rules["end_date"] == fed_contract["close_ts"]
    assert rules["outcomes"] == ["yes", "no"]

    # get_event_contract_snapshots returns snapshots map
    snaps = data.get_event_contract_snapshots(["KXFED-26DEC-T4.00"])
    assert snaps["KXFED-26DEC-T4.00"]["latestTrade"]["p"] == "0.65"


def test_prediction_contract_edge_cases_redirects_custom_params_outcome_mismatch_and_retries():
    # 1. _pull_position returns None when held outcome opposes requested outcome
    broker = _make_broker()
    broker.api.get.return_value = _sample_event_position_json(symbol="KXFED-26DEC-T4.00", event_outcome="no", qty="7")
    yes_asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    assert broker._pull_position("pm-strat", yes_asset) is None

    # 2. custom_params cannot smuggle invalid order type or invalid limit_price
    bad_order = Order("pm-strat", yes_asset, 5, side="buy", order_type="limit", limit_price=0.50)
    bad_order.custom_params = {"type": "market"}
    with pytest.raises(ValueError, match="(?i)limit"):
        broker._submit_order(bad_order)
    broker.api.post.assert_not_called()

    # 3. _raw_trading_request fallback when api lacks RESTClient methods rejects redirects cleanly
    stub_broker = _make_broker(is_paper=True)
    stub_broker.api = SimpleNamespace()
    with patch("requests.request", return_value=_mock_http_response({}, status_code=302)):
        with pytest.raises(ValueError, match="redirect"):
            stub_broker._raw_trading_request("GET", "/positions")

    # 4. AlpacaData rejects HTTP URLs with embedded credentials, handles 302 redirects, retries 429, redacts 401
    with pytest.raises(ValueError, match="HTTPS"):
        _make_data(extra_config={"EVENT_CONTRACTS_DATA_BASE_URL": "https://user:pass@data.alpaca.markets"})

    data = _make_data(api_key="super-secret-key", api_secret="super-secret-val")
    session = MagicMock()
    session.request.side_effect = [
        _mock_http_response({"message": "rate limited"}, status_code=429),
        _mock_http_response(
            {
                "bars": {
                    "KXFED-26DEC-T4.00": {
                        "t": "2026-12-29T12:00:00Z",
                        "o": "0.5",
                        "h": "0.6",
                        "l": "0.4",
                        "c": "0.55",
                        "v": "10",
                        "n": 2,
                        "vw": "0.52",
                    }
                }
            }
        ),
    ]
    data._event_contract_session = session
    with patch("lumibot.data_sources.alpaca_data.time.sleep"):
        latest_bars = data.get_event_contract_latest_bars(["KXFED-26DEC-T4.00"])
    assert latest_bars["KXFED-26DEC-T4.00"]["c"] == "0.55"
    assert session.request.call_count == 2

    # 302 redirect raises ValueError immediately
    session.request.side_effect = [_mock_http_response({}, status_code=302)]
    with pytest.raises(ValueError, match="redirect"):
        data.get_event_contract_latest_quotes(["KXFED-26DEC-T4.00"])

    # 401 sets _auth_failed and never leaks API credentials
    session.request.side_effect = [_mock_http_response({"message": "forbidden"}, status_code=401)]
    with pytest.raises(ValueError) as auth_err:
        data.get_event_contract_categories()
    assert "super-secret-key" not in str(auth_err.value)
    assert "super-secret-val" not in str(auth_err.value)
    assert data._auth_failed is True

    # Empty symbol list rejected before HTTP
    session.request.reset_mock()
    with pytest.raises(ValueError, match="at least one symbol"):
        data.get_event_contract_latest_quotes([])
    session.request.assert_not_called()

    # Scoped search_markets maps Kalshi status="open" -> "active" and skips /series
    data._auth_failed = False
    session.request.side_effect = [
        _mock_http_response(
            {
                "contracts": [
                    {
                        "symbol": "KXFED-26DEC-T4.00",
                        "event_symbol": "KXFED-26DEC",
                        "title": "Fed above 4%",
                        "status": "active",
                    }
                ],
                "next_page_token": None,
            }
        ),
    ]
    scoped = data.search_markets(query="fed", limit=5, event_ticker="KXFED-26DEC", status="open")
    assert len(scoped) == 1
    assert session.request.call_args.args[1].endswith("/v1/event_contracts/contracts")
    assert session.request.call_args.kwargs["params"]["status"] == "active"
    assert session.request.call_args.kwargs["params"]["event_symbols"] == "KXFED-26DEC"

    # shutdown closes adapter-owned event contract session cleanly
    owned_session = MagicMock()
    data._event_contract_session = owned_session
    data._event_contract_session_owned = True
    data.shutdown()
    owned_session.close.assert_called_once()


def test_prediction_contract_broker_fallback_http_pagination_and_validation_branches():
    from alpaca.common.exceptions import APIError

    broker = _make_broker(is_paper=False)
    yes_asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")

    # _validate_prediction_contract_qty & _validate_prediction_contract_limit_price edge cases
    for bad_qty in (None, True, "not-a-num", 0, -3, Decimal("NaN")):
        with pytest.raises(ValueError, match="whole-number"):
            Alpaca._validate_prediction_contract_qty(bad_qty)
    for bad_price in (None, False, "abc", float("nan"), Decimal("0.004"), Decimal("0.999")):
        with pytest.raises(ValueError, match="0.01 and 0.99"):
            Alpaca._validate_prediction_contract_limit_price(bad_price)

    # _format_rfc3339_utc handles string, naive datetime, aware datetime, and invalid inputs
    assert Alpaca._format_rfc3339_utc("2026-12-31T12:00:00Z") == "2026-12-31T12:00:00Z"
    assert Alpaca._format_rfc3339_utc(dt.datetime(2026, 12, 31, 12, 0, 0)) == "2026-12-31T12:00:00Z"
    with pytest.raises(ValueError, match="expires_at"):
        Alpaca._format_rfc3339_utc("   ")
    with pytest.raises(ValueError, match="expires_at"):
        Alpaca._format_rfc3339_utc(12345)

    # _raw_trading_request rejects non-slash path and covers live/oauth/no-creds/400/200 fallback
    with pytest.raises(ValueError, match="start with '/'"):
        broker._raw_trading_request("GET", "positions")

    stub_broker = _make_broker(is_paper=False)
    stub_broker.api = SimpleNamespace()
    with patch("requests.request", return_value=_mock_http_response({"id": "live-1"}, status_code=200)) as req_mock:
        res = stub_broker._raw_trading_request("POST", "/orders", {"symbol": "KXFED-26DEC-T4.00"})
        assert res["id"] == "live-1"
        assert req_mock.call_args.args[1] == "https://api.alpaca.markets/v2/orders"
        assert req_mock.call_args.kwargs["headers"]["APCA-API-KEY-ID"] == "test-key"

    stub_broker.api_key = ""
    stub_broker.api_secret = ""
    stub_broker.oauth_token = "tok-oauth"
    with patch("requests.request", return_value=_mock_http_response({"message": "bad"}, status_code=422)):
        with pytest.raises(APIError):
            stub_broker._raw_trading_request("GET", "/orders", {"status": "open"})

    stub_broker.oauth_token = ""
    with pytest.raises(ValueError, match="authentication"):
        stub_broker._raw_trading_request("GET", "/orders")

    # Non-simple order_class & custom_params validation branches
    br_order = Order(
        "pm-strat",
        yes_asset,
        5,
        side="buy",
        order_type="limit",
        limit_price=0.50,
        order_class="bracket",
        secondary_limit_price=0.70,
        secondary_stop_price=0.30,
    )
    with pytest.raises(ValueError, match="not supported"):
        broker._submit_order(br_order)

    for bad_cp, pat in [
        ({"event_outcome": "invalid"}, "event_outcome"),
        ({"event_outcome": "no"}, "conflicts with order asset outcome"),
        ({"symbol": "OTHER-SYM"}, "conflicts with order asset symbol"),
        ({"side": "sell"}, "conflicts with order side"),
        ({"side": "invalid_side"}, "Unsupported side"),
        ({"time_in_force": "cls"}, "time_in_force"),
        ({"symbol": "   "}, "symbol"),
        ({"limit_price": "1.20"}, "0.99"),
    ]:
        ord_cp = Order("pm-strat", yes_asset, 5, side="buy", order_type="limit", limit_price=0.50)
        ord_cp.custom_params = bad_cp
        with pytest.raises(ValueError, match=pat):
            broker._submit_order(ord_cp)
    broker.api.post.assert_not_called()

    # _create_position_closing_order returns None on zero qty
    assert broker._create_position_closing_order(Position("pm-strat", yes_asset, Decimal("0"))) is None

    # _pull_broker_all_orders_raw paginates 500-order pages and detects non-advancing cursor
    page_full = [
        _sample_event_order_json(
            order_id=f"ord-{i}",
            submitted_at=f"2026-12-29T12:{(i // 60):02d}:{(i % 60):02d}Z",
        )
        for i in range(500)
    ]
    page_next = [_sample_event_order_json(order_id="ord-500", submitted_at="2026-12-29T11:00:00Z")]
    calls = {"n": 0}

    def paginated_get(path, params=None):
        if params.get("status") == "all":
            return []
        calls["n"] += 1
        return page_full if calls["n"] == 1 else page_next

    broker.api.get.side_effect = paginated_get
    pulled = broker._pull_broker_all_orders_raw()
    assert len(pulled) == 501

    # Non-advancing cursor raises ValueError
    broker.api.get.side_effect = lambda path, params=None: [] if params.get("status") == "all" else page_full
    with pytest.raises(ValueError, match="did not advance"):
        broker._pull_broker_all_orders_raw()


def test_alpaca_data_event_contract_additional_branches_and_fallbacks():
    # Auth via injected client _get_auth_headers & missing auth error
    injected = MagicMock()
    injected._get_auth_headers.return_value = {"Authorization": "Bearer injected-tok"}
    data_inj = AlpacaData({}, stock_client=injected)
    assert data_inj._event_contract_auth_headers() == {"Authorization": "Bearer injected-tok"}

    no_auth_client = SimpleNamespace()
    data_no_auth = AlpacaData({}, stock_client=no_auth_client)
    with pytest.raises(ValueError, match="OAuth token or API key"):
        data_no_auth._event_contract_auth_headers()

    # Timeframe formatting across all supported units + rejections
    assert AlpacaData._format_event_contract_timeframe("5min") == "5Min"
    assert AlpacaData._format_event_contract_timeframe("60min") == "1Hour"
    assert AlpacaData._format_event_contract_timeframe("24 hours") == "1Day"
    assert AlpacaData._format_event_contract_timeframe("day") == "1Day"
    assert AlpacaData._format_event_contract_timeframe("week") == "1Week"
    assert AlpacaData._format_event_contract_timeframe("3 months") == "3Month"
    with pytest.raises(ValueError, match="Unsupported"):
        AlpacaData._format_event_contract_timeframe("5 months")

    # Complementary YES/NO quote fallback when explicit yap/nbp/nap omitted
    yes_asset = Asset("KXCOMP", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    no_asset = Asset("KXCOMP", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="no")
    q_yes = AlpacaData._event_contract_quote_from_raw(yes_asset, {"ybp": "0.40", "ybs": "5", "nbp": "0.55", "nbs": "8"})
    assert q_yes.bid == pytest.approx(0.40) and q_yes.ask == pytest.approx(0.45)
    assert q_yes.ask_size == pytest.approx(8.0)
    q_no = AlpacaData._event_contract_quote_from_raw(no_asset, {"ybp": "0.40", "ybs": "5", "yap": "0.45", "yas": "8"})
    assert q_no.bid == pytest.approx(0.55) and q_no.ask == pytest.approx(0.60) and q_no.ask_size == pytest.approx(5.0)
    q_empty = AlpacaData._event_contract_quote_from_raw(yes_asset, None)
    assert q_empty.bid is None and q_empty.ask is None and q_empty.price is None

    # Transient transport error retry + 500 retry + non-dict JSON error + bad path
    data = _make_data()
    with pytest.raises(ValueError, match="start with '/'"):
        data._event_contract_request("categories")

    session = MagicMock()
    session.request.side_effect = [
        ConnectionResetError("peer reset"),
        _mock_http_response({"err": "server"}, status_code=503),
        _mock_http_response({"categories": "ok"}, status_code=200),
    ]
    data._event_contract_session = session
    with patch("lumibot.data_sources.alpaca_data.time.sleep"):
        assert data._event_contract_request("/categories") == {"categories": "ok"}
    assert session.request.call_count == 3

    session.request.side_effect = [_mock_http_response(["not-a-dict"], status_code=200)]
    with pytest.raises(ValueError, match="unexpected JSON"):
        data._event_contract_request("/categories")

    # REST helper params coverage (has_open_contracts, settlement_ts_after, empty symbol errors)
    session.request.side_effect = [
        _mock_http_response({"events": [], "next_page_token": None}),
        _mock_http_response({"contracts": [], "next_page_token": None}),
    ]
    data.get_event_contract_events(has_open_contracts=True, include_contracts=False)
    assert session.request.call_args.kwargs["params"]["has_open_contracts"] == "true"
    assert session.request.call_args.kwargs["params"]["include_contracts"] == "false"

    data.get_event_contract_contracts(settlement_ts_after=dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc))
    assert session.request.call_args.kwargs["params"]["settlement_ts_after"] == "2026-12-01T00:00:00Z"

    for fn in (
        data.get_event_contract_latest_trades,
        data.get_event_contract_latest_bars,
        data.get_event_contract_snapshots,
    ):
        with pytest.raises(ValueError, match="at least one symbol"):
            fn([])
    with pytest.raises(ValueError, match="at least one symbol"):
        data.get_event_contract_bars([], start="2026-12-01T00:00:00Z")

    # Discovery edge cases: dict passthrough, not found, invalid limits/queries, plain browse
    meta_dict = data.get_market_metadata({"symbol": "KXINLINE", "title": "Inline"})
    assert meta_dict["ticker"] == "KXINLINE" and meta_dict["outcomes"] == ["yes", "no"]
    with pytest.raises(ValueError, match="symbol"):
        data.get_market_metadata("")
    with pytest.raises(ValueError, match="nonnegative"):
        data.search_markets(limit=-1)
    with pytest.raises(ValueError, match="string"):
        data.search_markets(query=123)
    assert data.search_markets(limit=0) == []

    session.request.side_effect = [_mock_http_response({"contracts": [], "next_page_token": None})]
    with pytest.raises(ValueError, match="not found"):
        data.get_market_metadata("KXMISSING")

    session.request.side_effect = [_mock_http_response({"events": [], "next_page_token": None})]
    with pytest.raises(ValueError, match="not found"):
        data.get_event("KXMISSINGEV")
    with pytest.raises(ValueError, match="event symbol"):
        data.get_event("")

    # Plain browse without query hits /contracts directly
    session.request.side_effect = [
        _mock_http_response(
            {
                "contracts": [{"symbol": "KXBROWSE-1", "title": "Browse 1", "status": "active"}],
                "next_page_token": None,
            }
        )
    ]
    browsed = data.search_markets(limit=5)
    assert [m["symbol"] for m in browsed] == ["KXBROWSE-1"]


def test_event_contract_bars_pagination_completion_stalled_guard_and_weekly_monthly_incomplete_filter():
    import pandas as pd
    import pytz

    from lumibot.data_sources.alpaca_data import _drop_incomplete_bars

    # 1. Pagination continues past 50 pages without silent truncation
    data = _make_data()
    page_calls = {"n": 0}

    def multi_page_bars(
        symbols, *, start, timeframe, end=None, exchange="kalshi", limit=1000, page_token=None, sort="asc"
    ):
        page_calls["n"] += 1
        idx = page_calls["n"]
        return {
            "bars": {
                "KXMANY": [
                    {
                        "t": f"2026-12-28T00:{(idx - 1) // 60:02d}:{(idx - 1) % 60:02d}Z",
                        "o": "0.50",
                        "h": "0.55",
                        "l": "0.45",
                        "c": "0.52",
                        "v": "10",
                        "n": 1,
                        "vw": "0.51",
                    }
                ]
            },
            "next_page_token": f"tok-{idx + 1}" if idx < 55 else None,
        }

    with patch.object(data, "get_event_contract_bars", side_effect=multi_page_bars):
        collected = data._fetch_all_event_contract_bars(
            ["KXMANY"],
            start="2026-12-28T00:00:00Z",
            end="2026-12-29T00:00:00Z",
            timeframe="1Min",
            exchange="kalshi",
        )
    assert page_calls["n"] == 55
    assert len(collected["KXMANY"]) == 55

    # 2. Stalled next_page_token raises RuntimeError instead of silently truncating
    stalled_resp = {"bars": {"KXMANY": []}, "next_page_token": "stuck-tok"}
    with patch.object(data, "get_event_contract_bars", return_value=stalled_resp):
        with pytest.raises(RuntimeError, match="did not advance"):
            data._fetch_all_event_contract_bars(
                ["KXMANY"],
                start="2026-12-28T00:00:00Z",
                end="2026-12-29T00:00:00Z",
                timeframe="1Min",
                exchange="kalshi",
            )

    # 3. Exceeding max_pages while next_page_token remains raises RuntimeError instead of returning partial history
    counter = {"n": 0}

    def endless_pages(*args, **kwargs):
        counter["n"] += 1
        return {"bars": {"KXMANY": []}, "next_page_token": f"tok-{counter['n']}"}

    with patch.object(data, "get_event_contract_bars", side_effect=endless_pages):
        with pytest.raises(RuntimeError, match="unfinished"):
            data._fetch_all_event_contract_bars(
                ["KXMANY"],
                start="2026-12-28T00:00:00Z",
                end="2026-12-29T00:00:00Z",
                timeframe="1Min",
                exchange="kalshi",
                max_pages=3,
            )

    # 4. _drop_incomplete_bars drops open weekly and monthly bars by closing boundary
    ny = pytz.timezone("America/New_York")
    tuesday = ny.localize(dt.datetime(2026, 12, 29, 12, 0, 0))

    weekly_df = pd.DataFrame(
        {"close": [0.40, 0.55]},
        index=pd.DatetimeIndex(
            [ny.localize(dt.datetime(2026, 12, 21, 0, 0, 0)), ny.localize(dt.datetime(2026, 12, 28, 0, 0, 0))]
        ),
    )
    filtered_weekly = _drop_incomplete_bars(weekly_df, "week", tuesday)
    assert len(filtered_weekly) == 1
    assert filtered_weekly.index[0].date() == dt.date(2026, 12, 21)

    monthly_df = pd.DataFrame(
        {"close": [0.30, 0.60]},
        index=pd.DatetimeIndex(
            [ny.localize(dt.datetime(2026, 11, 1, 0, 0, 0)), ny.localize(dt.datetime(2026, 12, 1, 0, 0, 0))]
        ),
    )
    filtered_monthly = _drop_incomplete_bars(monthly_df, "1 month", tuesday)
    assert len(filtered_monthly) == 1
    assert filtered_monthly.index[0].date() == dt.date(2026, 11, 1)

    # 5. Monthly lookback on March 31 retains completed Feb 1 (length=1) and Jan 1 (length=2) bars
    mar31 = ny.localize(dt.datetime(2026, 3, 31, 12, 0, 0))
    start_1m = AlpacaData._event_contract_history_start(mar31, "month", 1)
    start_2m = AlpacaData._event_contract_history_start(mar31, "month", 2)
    assert start_1m.date() <= dt.date(2026, 2, 1)
    assert start_2m.date() <= dt.date(2026, 1, 1)


def test_api_key_trading_stream_handles_event_contract_trade_update_without_pydantic_crash():
    from alpaca.trading.stream import TradingStream

    broker = _make_broker()
    broker._use_polling = False
    broker._stream_established = MagicMock()
    broker._process_trade_event = MagicMock()

    order_id = "66666666-6666-4666-8666-666666666666"
    asset = Asset("KXFED-26DEC-T4.00", asset_type=Asset.AssetType.PREDICTION_CONTRACT, outcome="yes")
    tracked = Order("pm-strat", asset, 10, side="buy", order_type="limit", limit_price=0.65)
    tracked.set_identifier(order_id)
    broker.get_tracked_order = MagicMock(return_value=tracked)

    stream = TradingStream("test-key", "test-secret", paper=True)
    ws_msg = {
        "stream": "trade_updates",
        "data": {
            "event": "fill",
            "timestamp": "2026-12-29T15:05:00Z",
            "price": "0.64",
            "qty": "10",
            "position_qty": "10",
            "order": _sample_event_order_json(
                order_id=order_id,
                status="filled",
                filled_qty="10",
                filled_avg_price="0.64",
            ),
        },
    }
    # Confirm raw alpaca-py TradingStream._cast crashes on event_contract before _run_stream wraps it
    with pytest.raises(ValidationError):
        stream._cast(ws_msg)

    async def fake_run():
        await stream._dispatch(ws_msg)
        raise KeyboardInterrupt()

    stream.run = fake_run
    broker.stream = stream

    broker._run_stream()

    assert tracked.avg_fill_price == pytest.approx(0.64)
    broker._process_trade_event.assert_called_once_with(
        tracked,
        "fill",
        price=pytest.approx(0.64),
        filled_quantity=pytest.approx(10.0),
    )
    if stream.loop and not stream.loop.is_closed():
        stream.loop.close()




