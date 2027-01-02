"""Live engine: sell_all() closes a buy that filled after the last account read."""
import itertools
import threading
import time
from datetime import datetime, timezone

import pytest

from lumibot.brokers.broker import Broker
from lumibot.data_sources import DataSource
from lumibot.entities import Position
from lumibot.strategies import Strategy


class OfflineData(DataSource):
    SOURCE = "OFFLINE"

    def get_chains(self, *args, **kwargs):
        return {}

    def get_historical_prices(self, *args, **kwargs):
        return None

    def get_last_price(self, *args, **kwargs):
        return 100.0


class OfflineBroker(Broker):
    """Keeps orders and holdings in memory. Orders fill only when fill() is called."""

    IS_BACKTESTING_BROKER = False

    def __init__(self):
        self.ids = itertools.count(1)
        self.sent = []
        self.working = {}
        self.held = {}
        super().__init__(name="offline", connect_stream=False, data_source=OfflineData(), config={"MARKET": "24/7"})

    def _submit_order(self, order):
        order.identifier = str(next(self.ids))
        self.sent.append(order)
        self.working[order.identifier] = order
        self._process_trade_event(order, self.NEW_ORDER)
        return order

    def fill(self, order):
        self.working.pop(order.identifier)
        quantity = float(order.quantity)
        signed = quantity if order.is_buy_order() else -quantity
        self.held[order.asset] = self.held.get(order.asset, 0) + signed
        self._process_trade_event(order, self.FILLED_ORDER, price=100.0, filled_quantity=quantity)

    def cancel_order(self, order):
        self.working.pop(order.identifier, None)
        self._process_trade_event(order, self.CANCELED_ORDER)

    def _modify_order(self, order, limit_price=None, stop_price=None):
        return None

    def _get_balances_at_broker(self, quote_asset, strategy):
        return 100_000.0, 0.0, 100_000.0

    def _pull_positions(self, strategy):
        name = getattr(strategy, "name", strategy)
        return [Position(name, asset, quantity) for asset, quantity in self.held.items() if quantity]

    def _pull_position(self, strategy, asset):
        return None

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        return response

    def _pull_broker_order(self, identifier):
        return self.working.get(identifier)

    def _pull_broker_all_orders(self):
        return list(self.working.values())

    def get_historical_account_value(self):
        return {}

    def _get_stream_object(self):
        return None

    def _register_stream_events(self):
        return None

    def _run_stream(self):
        return None


class BuyThenCloseAtEnd(Strategy):
    def initialize(self):
        self.sleeptime = "1D"
        self.set_market("24/7")

    def on_trading_iteration(self):
        self.submit_order(self.create_order("SPY", 100, "buy"))

    def before_market_closes(self):
        self.sell_all()


def wait_for(condition, timeout=30):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            pytest.fail("the live engine did not reach the expected state")
        time.sleep(0.02)


def test_before_market_closes_sells_a_fill_newer_than_the_last_read():
    broker = OfflineBroker()
    strategy = BuyThenCloseAtEnd(broker=broker, force_start_immediately=True)
    engine = strategy._executor
    thread = threading.Thread(target=engine.run, daemon=True)
    thread.start()
    try:
        # Run the scheduled iteration now instead of waiting for its next clock time.
        wait_for(lambda: engine.scheduler is not None and engine.scheduler.get_job("OTIM") is not None)
        engine.scheduler.get_job("OTIM").modify(next_run_time=datetime.now(timezone.utc))
        wait_for(lambda: len(broker.sent) == 1 and not engine._in_trading_iteration)
        buy = broker.sent[0]
        broker.fill(buy)
        assert sum(broker.held.values()) == 100

        engine._before_market_closes()

        assert [(order.side, float(order.quantity)) for order in broker.sent[1:]] == [("sell", 100.0)]
        broker.fill(broker.sent[1])
        assert sum(broker.held.values()) == 0
    finally:
        engine.stop_event.set()
        thread.join(timeout=10)
