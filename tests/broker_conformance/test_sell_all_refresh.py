"""sell_all() must close what the broker holds, not only what the last read saved."""
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

# The shared fakes for these brokers do not support this fill-then-close flow.
UNSUPPORTED_FAKES = {"bitunix", "polymarket", "kalshi"}


@pytest.fixture
def filled_after_read(broker_ctx, monkeypatch):
    """The bot reads a flat account, then its market buy of 10 fills."""
    adapter, broker = broker_ctx.adapter, broker_ctx.broker
    if adapter.name in UNSUPPORTED_FAKES:
        pytest.skip(f"{adapter.name} fake does not support this flow")
    monkeypatch.setattr(time, "sleep", lambda *_: None)
    owner = SimpleNamespace(name=broker_ctx.strategy_name, quote_asset=adapter.quote_asset)

    broker.sync_positions(owner)
    for position in list(broker._filled_positions.get_list()):
        if position.asset not in broker.quote_assets:
            broker._filled_positions.remove(position)

    order = adapter.make_order("market", side="buy", quantity=10)
    broker.submit_order(order)
    adapter.seed_balances_and_positions(broker_ctx, cash=100000.0, long_qty=10, short_qty=None)
    adapter.observe_fill_update(broker_ctx, order, status="fill", cumulative_qty=10, avg_fill_price=100.0)
    assert order.is_filled()

    def closing_orders():
        before = adapter.count_submission_calls(broker_ctx)
        broker.sell_all(broker_ctx.strategy_name, strategy=owner)
        return adapter.count_submission_calls(broker_ctx) - before

    return SimpleNamespace(broker=broker, owner=owner, closing_orders=closing_orders)


def test_sell_all_closes_a_fill_newer_than_the_last_read(filled_after_read):
    assert filled_after_read.closing_orders() == 1


def test_sell_all_uses_saved_positions_when_the_read_fails(filled_after_read, monkeypatch):
    broker = filled_after_read.broker
    broker.sync_positions(filled_after_read.owner)
    reads = []

    def failed_read(_strategy):
        reads.append(1)
        raise ConnectionError("account 12345")

    monkeypatch.setattr(broker, "sync_positions", failed_read)
    broker.logger = MagicMock()
    assert filled_after_read.closing_orders() == 1
    assert len(reads) == 3
    assert "12345" not in str(broker.logger.mock_calls)


def test_sell_all_does_not_reuse_a_recent_read(filled_after_read, monkeypatch):
    broker = filled_after_read.broker
    monkeypatch.setenv("LUMIBOT_LIVE_POSITION_CACHE_TTL", "60")
    broker.refresh_positions(filled_after_read.owner)
    monkeypatch.setattr(broker, "_pull_positions", lambda _strategy: [])
    assert filled_after_read.closing_orders() == 0


def test_sell_all_does_not_take_positions_when_strategies_share_a_broker(filled_after_read, monkeypatch):
    broker = filled_after_read.broker
    monkeypatch.setattr(broker, "_subscribers", [SimpleNamespace(name=name) for name in ("one", "two")])
    assert filled_after_read.closing_orders() == 0
