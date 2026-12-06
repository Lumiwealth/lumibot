"""A running strategy owns only the ProjectX orders it placed.

Why this exists: a ProjectX (TopstepX) account is shared by the person and any
bot running on it. The person places their own orders (from the broker's site
or from another app), and a bot that calls ``cancel_open_orders()`` when it is
stopped or restarted must cancel only its own orders. Before this fix, every
order on the account was handed to the running strategy at the first account
read, so the strategy listed the person's resting orders as its own and a
restart cancelled them (a resting take-profit was cancelled when a bot was
updated). Orders the strategy placed carry its tag, so ownership after a
restart comes from the tag, never from "this order is on the account".
"""

from unittest.mock import Mock

import pytest

from lumibot.tools.projectx_helpers import projectx_strategy_identity
from tests.test_projectx_bracket_lifecycle_unit import broker as broker  # noqa: F401 (fixture)
from tests.test_projectx_bracket_lifecycle_unit import mes as mes  # noqa: F401 (fixture)

BOT = "Supertrend Futures Scalper"
CONTRACT = "CON.F.US.MES.Z25"


def _row(order_id, *, tag, side=1, limit=7398.0, status=1):
    # Shape of a ProjectX /api/Order/search row (status 1 = open, type 1 = limit, side 1 = sell).
    return dict(
        id=order_id,
        accountId=1,
        contractId=CONTRACT,
        type=1,
        side=side,
        size=1,
        limitPrice=limit,
        status=status,
        fillVolume=0,
        customTag=tag,
        creationTimestamp="2026-12-02T03:07:31+00:00",
        updateTimestamp="2026-12-02T03:08:49+00:00",
    )


def _own_tag(strategy_name, suffix="AAAAAAAAAAAAAAAAAAAAAA"):
    return projectx_strategy_identity(strategy_name) + suffix


@pytest.fixture
def account(broker, mes):  # noqa: F811
    broker._asset_cache[CONTRACT] = mes
    broker.client.get_positions = Mock(return_value=[])
    broker.client.trade_search = Mock(return_value=[])
    broker.client.order_cancel = Mock(return_value={"success": True})
    broker.client.order_search = Mock(return_value=[
        # The person's own resting sell, placed on the broker's site: no tag.
        _row(3833066084, tag=None),
        # The person's order placed from another BotSpot app (another strategy's tag).
        _row(3833066085, tag=_own_tag("BotSpot Single Trade"), side=0, limit=7382.5),
        # The bot's own resting order from its previous run (its own tag).
        _row(3833066086, tag=_own_tag(BOT), limit=7450.0),
    ])
    return broker


def _strategy(projectx):
    from lumibot.strategies.strategy import Strategy

    return Strategy(broker=projectx, name=BOT, synchronize_broker_on_start=False)


def test_strategy_lists_only_orders_it_placed(account):
    strategy = _strategy(account)

    assert [o.identifier for o in strategy.get_orders()] == ["3833066086"]


def test_cancel_open_orders_on_stop_never_cancels_the_persons_orders(account):
    strategy = _strategy(account)
    strategy.get_orders()  # first account read, as on start

    strategy.cancel_open_orders()  # what the bot does in on_abrupt_closing when stopped or updated

    cancelled = [call.args[1] for call in account.client.order_cancel.call_args_list]
    assert cancelled == [3833066086]


def test_sync_keeps_the_persons_orders_out_of_strategy_state(account):
    account._first_iteration = True
    account.sync_orders(BOT)

    owned = sorted(o.identifier for o in account.get_tracked_orders(BOT))
    assert owned == ["3833066086"]
    # The person's orders are not tracked under any strategy, so no callback or
    # cancel can reach them through a bot.
    assert account.get_tracked_order("3833066084") is None
    assert account.get_tracked_order("3833066085") is None


def test_unmanaged_open_orders_are_named_once_in_the_log(account, caplog):
    import logging

    caplog.set_level(logging.WARNING)
    account._first_iteration = True
    account.sync_orders(BOT)
    account.sync_orders(BOT)

    warnings = [r.getMessage() for r in caplog.records if "did not place" in r.getMessage()]
    assert len(warnings) == 1
    assert "3833066084" in warnings[0] and "3833066085" in warnings[0]


# --- Restart: a new process must still find the bot's own resting exits ------
#
# A launcher binds one stable value per running bot (Broker.order_ownership_id;
# Bot Manager uses the deployment id, which stays the same across restarts and
# code revision updates). The strategy's display name comes from its code (the
# class name) and can change when the code is revised, so ownership after a
# restart must not depend on it.

def _fresh_broker(asset):
    from tests.test_projectx_bracket_lifecycle_unit import broker as broker_fixture

    fresh = broker_fixture.__wrapped__()
    fresh._asset_cache[CONTRACT] = asset
    fresh.client.get_positions = Mock(return_value=[])
    fresh.client.trade_search = Mock(return_value=[])
    fresh.client.order_cancel = Mock(return_value={"success": True})
    return fresh


@pytest.mark.parametrize("new_name", [BOT, "Supertrend Futures Scalper v2"])
def test_restarted_bot_finds_its_own_resting_stop_and_target(monkeypatch, mes, new_name):  # noqa: F811
    from lumibot.brokers.broker import Broker
    from lumibot.entities import Order
    from lumibot.strategies.strategy import Strategy

    monkeypatch.setattr(Broker, "order_ownership_id", "synthetic-deployment-1", raising=False)

    # First process: the bot places its protective stop and its target.
    first = _fresh_broker(mes)
    first.submit_order(Order(strategy=BOT, asset=mes, quantity=1, side="sell",
                             order_type="stop", stop_price=7300.0))
    first.submit_order(Order(strategy=BOT, asset=mes, quantity=1, side="sell",
                             order_type="limit", limit_price=7500.0))
    stop_row, target_row = first.client.placed
    assert stop_row["custom_tag"] and target_row["custom_tag"]

    # Second process (restart or revision update): only the broker remembers.
    second = _fresh_broker(mes)
    second.client.order_place = Mock(return_value={"success": True, "orderId": 9999})
    second.client.order_search = Mock(return_value=[
        dict(_row(stop_row["orderId"], tag=stop_row["custom_tag"]), type=4, limitPrice=None, stopPrice=7300.0),
        _row(target_row["orderId"], tag=target_row["custom_tag"], limit=7500.0),
        _row(3833066084, tag=None),  # the person's own order
    ])
    strategy = Strategy(broker=second, name=new_name, synchronize_broker_on_start=False)

    own = sorted(o.identifier for o in strategy.get_orders() if o.is_active())
    assert own == sorted([str(stop_row["orderId"]), str(target_row["orderId"])])
    second.client.order_place.assert_not_called()  # nothing re-placed

    strategy.cancel_open_orders()
    cancelled = sorted(call.args[1] for call in second.client.order_cancel.call_args_list)
    assert cancelled == sorted([stop_row["orderId"], target_row["orderId"]])


def test_without_a_launcher_binding_a_renamed_strategy_does_not_claim_old_orders(monkeypatch, mes):  # noqa: F811
    from lumibot.brokers.broker import Broker

    monkeypatch.setattr(Broker, "order_ownership_id", None, raising=False)
    account = _fresh_broker(mes)
    account.client.order_search = Mock(return_value=[_row(3833066086, tag=_own_tag(BOT))])
    account._first_iteration = True
    account.sync_orders("Some Other Strategy")
    assert account.get_tracked_orders("Some Other Strategy") == []


def test_an_order_tracked_by_another_local_strategy_stays_with_it(account):
    from lumibot.entities import Order

    other = Order(strategy="Other Local Strategy", asset=account._asset_cache[CONTRACT], quantity=1,
                  side="sell", order_type="limit", limit_price=7398.0, identifier="3833066084")
    account._process_trade_event(other, account.NEW_ORDER)

    observed = account._pull_all_orders(BOT, None)
    kept = account._orders_for_strategy_sync(observed, BOT)

    assert "3833066084" not in [o.identifier for o in kept]
    assert account.get_tracked_order("3833066084").strategy == "Other Local Strategy"
