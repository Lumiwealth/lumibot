"""TDD regression & performance tests for O(1) Broker.get_tracked_order() lookup."""
import time
import uuid

from types import SimpleNamespace

from lumibot.backtesting import BacktestingBroker
from lumibot.brokers.broker import Broker
from lumibot.entities import Asset, Order


def _make_broker() -> Broker:
    broker = object.__new__(BacktestingBroker)
    Broker.__init__(broker, name="test_broker", connect_stream=False, data_source=SimpleNamespace())
    return broker


def test_get_tracked_order_finds_across_lifecycle_buckets_and_uuid_str():
    broker = _make_broker()
    asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)

    u1 = uuid.uuid4()
    o_new = Order("strat", asset, 1, "buy", identifier=u1)
    o_filled = Order("strat", asset, 1, "sell", identifier="filled-123")
    o_canceled = Order("strat", asset, 1, "buy", identifier=98765)
    o_placeholder = Order("strat", asset, 1, "buy", identifier="placeholder-1")

    broker._new_orders.append(o_new)
    broker._filled_orders.append(o_filled)
    broker._canceled_orders.append(o_canceled)
    broker._placeholder_orders.append(o_placeholder)

    # Cross-type UUID / string / int matching via identifiers_equal semantics
    assert broker.get_tracked_order(u1) is o_new
    assert broker.get_tracked_order(str(u1)) is o_new
    assert broker.get_tracked_order("filled-123") is o_filled
    assert broker.get_tracked_order(98765) is o_canceled
    assert broker.get_tracked_order("98765") is o_canceled
    assert broker.get_tracked_order("placeholder-1") is o_placeholder
    assert broker.get_tracked_order("placeholder-1", use_placeholders=True) is o_placeholder
    assert broker.get_tracked_order("does-not-exist") is None
    assert broker.get_tracked_order(None) is None

    # Moving/removing an order must invalidate the index cleanly
    broker._new_orders.remove(o_new)
    assert broker.get_tracked_order(u1) is None
    broker._filled_orders.append(o_new)
    assert broker.get_tracked_order(str(u1)) is o_new


def test_get_tracked_order_is_o1_not_quadratic_for_high_trade_counts():
    """High-frequency strategies (e.g. 16k+ fills) must not hit O(N^2) scans."""
    broker = _make_broker()
    asset = Asset("MSTU", asset_type=Asset.AssetType.STOCK)

    count = 4000
    orders = [Order("strat", asset, 1, "buy", identifier=f"ord-{i}") for i in range(count)]
    for o in orders:
        broker._filled_orders.append(o)

    # Warm lookup
    assert broker.get_tracked_order("ord-0") is orders[0]

    # 2,000 lookups at the tail of 4,000 orders would do 8,000,000 comparisons if O(N)
    t0 = time.perf_counter()
    for i in range(count - 2000, count):
        found = broker.get_tracked_order(f"ord-{i}")
        assert found is orders[i]
    elapsed = time.perf_counter() - t0

    assert elapsed < 0.05, f"get_tracked_order took {elapsed:.3f}s for 2,000 tail lookups (O(N^2) regression)"
