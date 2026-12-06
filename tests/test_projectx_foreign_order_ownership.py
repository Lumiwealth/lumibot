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
