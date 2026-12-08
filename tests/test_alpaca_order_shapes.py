"""Alpaca advanced-order request shapes; no network.

Alpaca documents bracket/OTO as an ordinary entry order plus nested
``take_profit`` {limit_price} and ``stop_loss`` {stop_price, optional limit_price}
legs, and OCO with ``type`` "limit" (https://docs.alpaca.markets/docs/orders-at-alpaca).
There is no trailing field on a leg. LumiBot must send the entry type the strategy
asked for and must refuse a trailing leg instead of sending it as a fixed stop.
"""

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from alpaca.trading.models import Order as ProviderOrder

from lumibot.brokers.alpaca import Alpaca
from lumibot.entities import Asset, Order


def _broker():
    broker = Alpaca.__new__(Alpaca)
    broker.api = MagicMock()
    broker.api.submit_order.return_value = MagicMock(id="alpaca-1", status="new")
    broker._unprocessed_orders = []
    return broker


def _fields(broker):
    return broker.api.submit_order.call_args.kwargs["order_data"].to_request_fields()


def _order(**kwargs):
    return Order("strategy", Asset("SPY"), 10, side="buy", **kwargs)


def test_bracket_limit_entry_is_sent_as_limit():
    broker = _broker()
    broker._submit_order(
        _order(
            limit_price=500.25,
            order_class=Order.OrderClass.BRACKET,
            secondary_limit_price=520.0,
            secondary_stop_price=490.0,
        )
    )
    fields = _fields(broker)
    assert fields["type"] == Order.OrderType.LIMIT
    assert fields["limit_price"] == "500.25"
    assert fields["take_profit"] == {"limit_price": 520.0}
    assert fields["stop_loss"] == {"stop_price": 490.0}


def test_oto_limit_entry_is_sent_as_limit():
    broker = _broker()
    broker._submit_order(
        _order(limit_price=500.25, order_class=Order.OrderClass.OTO, secondary_stop_price=490.0)
    )
    assert _fields(broker)["type"] == Order.OrderType.LIMIT


def test_bracket_market_entry_still_market():
    broker = _broker()
    broker._submit_order(
        _order(order_class=Order.OrderClass.BRACKET, secondary_limit_price=520.0, secondary_stop_price=490.0)
    )
    fields = _fields(broker)
    assert fields["type"] == Order.OrderType.MARKET
    assert "limit_price" not in fields


def test_bracket_trailing_leg_is_refused_not_sent_as_fixed_stop():
    broker = _broker()
    order = _order(order_class=Order.OrderClass.OTO, secondary_stop_price=490.0, secondary_trail_percent=2.0)
    with pytest.raises(ValueError, match="not supported by Alpaca"):
        broker._submit_order(order)
    broker.api.submit_order.assert_not_called()


def test_bracket_stop_entry_is_refused_not_sent_as_market():
    broker = _broker()
    order = _order(
        stop_price=505.0,
        order_class=Order.OrderClass.BRACKET,
        secondary_limit_price=520.0,
        secondary_stop_price=490.0,
    )
    with pytest.raises(ValueError, match="not supported by Alpaca"):
        broker._submit_order(order)
    broker.api.submit_order.assert_not_called()


def _provider_order(
    order_id: int,
    *,
    symbol: str = "SYN",
    qty: str = "10",
    filled_qty: str = "0",
    filled_avg_price: str | None = None,
    side: str = "buy",
    order_class: str = "simple",
    order_type: str = "market",
    limit_price: str | None = None,
    stop_price: str | None = None,
    status: str = "new",
    legs=None,
):
    at = datetime(2026, 12, 8, 15, 0, tzinfo=timezone.utc)
    return ProviderOrder(
        id=UUID(int=order_id),
        client_order_id=f"neutral-{order_id}",
        asset_id=UUID(int=order_id + 1000),
        created_at=at,
        updated_at=at,
        submitted_at=at,
        symbol=symbol,
        asset_class="us_equity",
        qty=qty,
        filled_qty=filled_qty,
        filled_avg_price=filled_avg_price,
        side=side,
        order_class=order_class,
        type=order_type,
        limit_price=limit_price,
        stop_price=stop_price,
        time_in_force="day",
        status=status,
        extended_hours=False,
        legs=legs,
    )


@pytest.mark.parametrize("legs_value", [None, []])
def test_parse_broker_order_reads_bracket_without_legs_or_exit_prices(legs_value):
    """Alpaca can return bracket orders (filled/canceled parents or standalone legs) with no legs."""
    broker = _broker()
    raw = _provider_order(
        101,
        order_class="bracket",
        order_type="market",
        side="buy",
        qty="5",
        filled_qty="5",
        filled_avg_price="125.50",
        status="filled",
        legs=legs_value,
    )

    parsed = broker._parse_broker_order(raw, "portfolio_snapshot")

    assert parsed is not None
    assert str(parsed.identifier) == str(raw.id)
    assert parsed.asset.symbol == "SYN"
    assert parsed.quantity == Decimal("5")
    assert parsed.filled_quantity == Decimal("5")
    assert Decimal(str(parsed.avg_fill_price)) == Decimal("125.50")
    assert parsed.status == Order.OrderStatus.FILLED
    assert parsed.order_class == Order.OrderClass.SIMPLE
    assert parsed.child_orders == []
    assert parsed._raw is raw


def test_parse_broker_order_reads_nested_bracket_whose_child_legs_also_carry_bracket_class():
    """Alpaca labels both the bracket parent and its nested exit legs with order_class='bracket'."""
    broker = _broker()
    tp_leg = _provider_order(
        202,
        order_class="bracket",
        order_type="limit",
        side="sell",
        qty="10",
        limit_price="520.0",
        status="held",
        legs=None,
    )
    sl_leg = _provider_order(
        203,
        order_class="bracket",
        order_type="stop_limit",
        side="sell",
        qty="10",
        stop_price="490.0",
        limit_price="489.5",
        status="held",
        legs=None,
    )
    parent_raw = _provider_order(
        201,
        order_class="bracket",
        order_type="market",
        side="buy",
        qty="10",
        filled_qty="10",
        filled_avg_price="500.25",
        status="filled",
        legs=[tp_leg, sl_leg],
    )

    parent = broker._parse_broker_order(parent_raw, "strategy")

    assert parent is not None
    assert parent.order_class == Order.OrderClass.BRACKET
    assert parent.is_parent()
    assert len(parent.child_orders) == 2
    assert [str(child.parent_identifier) for child in parent.child_orders] == [str(parent_raw.id)] * 2
    assert all(child.order_class == Order.OrderClass.SIMPLE for child in parent.child_orders)
    assert parent.child_orders[0].limit_price == 520.0
    assert parent.child_orders[1].stop_price == 490.0
    assert parent.child_orders[1].stop_limit_price == 489.5
    assert parent.child_orders[0].dependent_order is parent.child_orders[1]
    assert parent.child_orders[1].dependent_order is parent.child_orders[0]

    flattened = broker._flatten_order(parent)
    assert len(flattened) == 3
    assert flattened[0] is parent
    assert [str(o.identifier) for o in flattened[1:]] == [str(tp_leg.id), str(sl_leg.id)]


@pytest.mark.parametrize("order_class", ["oto", "oco"])
@pytest.mark.parametrize("legs_value", [None, []])
def test_parse_broker_order_reads_oto_and_oco_without_legs_or_exit_prices(order_class, legs_value):
    broker = _broker()
    raw = _provider_order(
        301,
        order_class=order_class,
        order_type="limit",
        side="sell",
        qty="4",
        limit_price="210.0",
        status="new",
        legs=legs_value,
    )

    parsed = broker._parse_broker_order(raw, "portfolio_snapshot")

    assert parsed is not None
    assert parsed.order_class == Order.OrderClass.SIMPLE
    assert parsed.limit_price == 210.0
    assert parsed.child_orders == []


def test_parse_broker_order_reads_nested_oto_and_alpaca_single_sibling_oco():
    broker = _broker()
    oto_child = _provider_order(
        402,
        order_class="oto",
        order_type="stop",
        side="sell",
        qty="3",
        stop_price="95.0",
        status="held",
        legs=None,
    )
    oto_parent_raw = _provider_order(
        401,
        order_class="oto",
        order_type="market",
        side="buy",
        qty="3",
        status="filled",
        filled_qty="3",
        filled_avg_price="100.0",
        legs=[oto_child],
    )
    oto_parent = broker._parse_broker_order(oto_parent_raw, "strategy")
    assert oto_parent.order_class == Order.OrderClass.OTO
    assert len(oto_parent.child_orders) == 1
    assert oto_parent.child_orders[0].order_class == Order.OrderClass.SIMPLE
    assert str(oto_parent.child_orders[0].parent_identifier) == str(oto_parent_raw.id)

    oco_sibling = _provider_order(
        404,
        order_class="oco",
        order_type="stop",
        side="sell",
        qty="3",
        stop_price="92.0",
        status="new",
        legs=None,
    )
    oco_parent_raw = _provider_order(
        403,
        order_class="oco",
        order_type="limit",
        side="sell",
        qty="3",
        limit_price="115.0",
        status="new",
        legs=[oco_sibling],
    )
    oco_parent = broker._parse_broker_order(oco_parent_raw, "strategy")
    assert oco_parent is not None
    assert oco_parent.order_class == Order.OrderClass.SIMPLE
    assert oco_parent.limit_price == 115.0
    assert len(oco_parent.child_orders) == 1
    assert oco_parent.child_orders[0].stop_price == 92.0
    assert str(oco_parent.child_orders[0].parent_identifier) == str(oco_parent_raw.id)


def test_parse_broker_order_downgrades_bracket_when_all_raw_legs_are_skipped_for_none_qty():
    broker = _broker()
    raw = {
        "id": str(UUID(int=501)),
        "symbol": "SYN",
        "asset_class": "us_equity",
        "qty": "5",
        "side": "buy",
        "type": "market",
        "order_class": "bracket",
        "time_in_force": "day",
        "status": "canceled",
        "legs": [
            {
                "id": str(UUID(int=502)),
                "symbol": "SYN",
                "asset_class": "us_equity",
                "qty": None,
                "side": "sell",
                "type": "limit",
                "order_class": "bracket",
                "time_in_force": "day",
                "status": "canceled",
            }
        ],
    }

    parsed = broker._parse_broker_order(raw, "portfolio_snapshot")

    assert parsed is not None
    assert parsed.order_class == Order.OrderClass.SIMPLE
    assert parsed.child_orders == []


def test_parse_broker_order_preserves_bracket_when_raw_dict_has_exit_prices_without_legs():
    broker = _broker()
    raw = {
        "id": str(UUID(int=551)),
        "symbol": "SYN",
        "asset_class": "us_equity",
        "qty": "5",
        "side": "buy",
        "type": "market",
        "order_class": "bracket",
        "time_in_force": "day",
        "status": "new",
        "take_profit": {"limit_price": "110.0"},
        "stop_loss": {"stop_price": "95.0"},
    }

    parsed = broker._parse_broker_order(raw, "strategy")

    assert parsed is not None
    assert parsed.order_class == Order.OrderClass.BRACKET
    assert len(parsed.child_orders) == 2
    assert parsed.child_orders[0].limit_price == 110.0
    assert parsed.child_orders[1].stop_price == 95.0


def test_pull_all_orders_portfolio_refresh_survives_mixed_bracket_oto_oco_orders():
    """End-to-end portfolio refresh read path: broker._pull_all_orders must not fail on legless brackets."""
    broker = _broker()
    broker.logger = MagicMock()
    legless_bracket_parent = _provider_order(
        601,
        order_class="bracket",
        order_type="market",
        side="buy",
        qty="10",
        filled_qty="10",
        filled_avg_price="500.0",
        status="filled",
        legs=None,
    )
    standalone_bracket_exit = _provider_order(
        602,
        order_class="bracket",
        order_type="limit",
        side="sell",
        qty="10",
        limit_price="525.0",
        status="new",
        legs=None,
    )
    nested_bracket = _provider_order(
        603,
        order_class="bracket",
        order_type="limit",
        side="buy",
        qty="2",
        limit_price="495.0",
        status="new",
        legs=[
            _provider_order(
                604, order_class="bracket", order_type="limit", side="sell", qty="2", limit_price="520.0", status="held"
            ),
            _provider_order(
                605, order_class="bracket", order_type="stop", side="sell", qty="2", stop_price="480.0", status="held"
            ),
        ],
    )
    legless_oto = _provider_order(
        606, order_class="oto", order_type="market", side="buy", qty="1", status="canceled", legs=[]
    )
    single_sibling_oco = _provider_order(
        607,
        order_class="oco",
        order_type="limit",
        side="sell",
        qty="1",
        limit_price="530.0",
        status="new",
        legs=[
            _provider_order(
                608, order_class="oco", order_type="stop", side="sell", qty="1", stop_price="485.0", status="new"
            )
        ],
    )
    broker.api.get_orders.side_effect = [
        [legless_bracket_parent, standalone_bracket_exit, nested_bracket, legless_oto, single_sibling_oco],
        [],
    ]

    orders = broker._pull_all_orders("portfolio_snapshot", SimpleNamespace(name="portfolio_snapshot"))

    assert len(orders) == 5
    by_id = {str(order.identifier): order for order in orders}
    assert by_id[str(legless_bracket_parent.id)].order_class == Order.OrderClass.SIMPLE
    assert by_id[str(standalone_bracket_exit.id)].order_class == Order.OrderClass.SIMPLE
    assert by_id[str(nested_bracket.id)].order_class == Order.OrderClass.BRACKET
    assert len(by_id[str(nested_bracket.id)].child_orders) == 2
    assert by_id[str(legless_oto.id)].order_class == Order.OrderClass.SIMPLE
    assert by_id[str(single_sibling_oco.id)].order_class == Order.OrderClass.SIMPLE
    assert len(by_id[str(single_sibling_oco.id)].child_orders) == 1


def test_direct_strategy_bracket_order_still_requires_exit_legs_or_prices():
    """Negative control: strategy-constructed BRACKET orders must still fail fast without exits."""
    with pytest.raises(ValueError, match="Order class is BRACKET"):
        Order("strategy", Asset("SYN"), 10, side="buy", order_class=Order.OrderClass.BRACKET)
