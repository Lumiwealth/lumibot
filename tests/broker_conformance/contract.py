"""Broker conformance adapter protocol and shared test helpers.

Every LumiBot broker adapter can opt into the shared offline conformance suite
by implementing ``BrokerConformanceAdapter`` and registering an instance in
``tests/broker_conformance/adapters/__init__.py``.

Each adapter uses an in-memory HTTP/SDK transport fake matching the real venue's
wire schema. No test in this package may contact the live network.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from queue import Empty, Queue
from threading import Event
from typing import Any, Protocol, runtime_checkable

from lumibot.brokers.broker import Broker
from lumibot.entities import Asset, Order
from lumibot.strategies.strategy_executor import StrategyExecutor


class CallbackRecorder:
    """Minimal StrategyExecutor-compatible subscriber for verifying broker callbacks."""

    NEW_ORDER = Broker.NEW_ORDER
    PARTIALLY_FILLED_ORDER = Broker.PARTIALLY_FILLED_ORDER
    FILLED_ORDER = Broker.FILLED_ORDER
    CANCELED_ORDER = Broker.CANCELED_ORDER
    ERROR_ORDER = Broker.ERROR_ORDER
    add_event = StrategyExecutor.add_event

    def __init__(self, name: str):
        self.name = name
        self.queue: Queue = Queue()
        self.priority_queue: Queue = Queue()
        self._queue_wakeup = Event()

    def drain_events(self) -> list[tuple[str, dict[str, Any]]]:
        """Return and clear all queued events across both priority and normal queues."""
        events: list[tuple[str, dict[str, Any]]] = []
        for q in (self.priority_queue, self.queue):
            while True:
                try:
                    events.append(q.get_nowait())
                except Empty:
                    break
        return events


def drain_broker_stream(broker: Broker, *, limit: int = 200) -> None:
    """Drain queued stream events synchronously without starting background threads."""
    stream = getattr(broker, "stream", None)
    if stream is None or not hasattr(stream, "_queue"):
        return
    for _ in range(limit):
        try:
            event, payload = stream._queue.get_nowait()
        except Empty:
            return
        try:
            stream._process_queue_event(event, payload)
        finally:
            stream._queue.task_done()
    if not stream._queue.empty():
        raise RuntimeError(f"Stream drain limit ({limit}) exhausted for broker {broker.name}")


@dataclass
class ConformanceContext:
    """Per-test broker instance paired with its fake transport and callback recorder."""

    adapter: BrokerConformanceAdapter
    broker: Broker
    transport: Any
    recorder: CallbackRecorder
    strategy_name: str
    extras: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class BrokerConformanceAdapter(Protocol):
    """Protocol implemented by each broker plugged into the conformance suite."""

    name: str
    broker_cls: type[Broker]
    strategy_name: str
    quote_asset: Asset
    supports_modify: bool
    supports_new_id_replace: bool
    supports_short_positions: bool

    def primary_asset(self) -> Asset:
        """Return a valid, tradeable primary Asset for this broker."""
        ...

    def create_context(self, monkeypatch: Any) -> ConformanceContext:
        """Instantiate the broker wired to a realistic offline fake transport."""
        ...

    def cleanup(self, ctx: ConformanceContext) -> None:
        """Tear down streams/clients cleanly after a test."""
        ...

    def make_order(
        self,
        order_type: str,
        *,
        side: str = "buy",
        quantity: float = 1,
        order_class: str | None = None,
        limit_price: float | None = None,
        stop_price: float | None = None,
        stop_limit_price: float | None = None,
        trail_price: float | None = None,
        secondary_limit_price: float | None = None,
        secondary_stop_price: float | None = None,
        custom_params: dict[str, Any] | None = None,
    ) -> Order:
        """Build a valid LumiBot Order for this broker's primary asset."""
        ...

    def make_multileg_orders(self) -> tuple[list[Order], dict[str, Any]] | None:
        """Return (legs, submit_orders_kwargs) when atomic multi-leg is supported, else None."""
        ...

    def make_unsupported_order(self) -> Order | None:
        """Return an Order that this broker MUST refuse without sending a wire request."""
        ...

    def seed_balances_and_positions(
        self,
        ctx: ConformanceContext,
        *,
        cash: float,
        long_qty: float,
        short_qty: float | None,
    ) -> None:
        """Seed realistic wire payloads for balance & position reads."""
        ...

    def count_submission_calls(self, ctx: ConformanceContext) -> int:
        """Return number of wire order-placement calls issued so far."""
        ...

    def count_cancel_calls(self, ctx: ConformanceContext) -> int:
        """Return number of wire cancel calls issued so far."""
        ...

    def count_modify_calls(self, ctx: ConformanceContext) -> int:
        """Return number of wire modify/replace calls issued so far."""
        ...

    def count_total_transport_calls(self, ctx: ConformanceContext) -> int:
        """Return total wire calls across all endpoints (used for backtest isolation)."""
        ...

    def observe_fill_update(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        status: str,
        cumulative_qty: float,
        avg_fill_price: float,
    ) -> None:
        """Feed a wire partial/full fill snapshot into the broker's real reconciliation path."""
        ...

    def setup_already_terminal_cancel(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        terminal_status: str,
    ) -> None:
        """Configure the fake transport so the order is already terminal when cancel_order runs."""
        ...

    def setup_replace_response(
        self,
        ctx: ConformanceContext,
        order: Order,
        *,
        new_limit_price: float,
        new_identifier: str | None = None,
    ) -> None:
        """Configure the fake transport for a modify/replace call on ``order``."""
        ...

    def inject_ambiguous_submit_timeout(self, ctx: ConformanceContext) -> None:
        """Configure the fake transport so the next submit raises an uncertain network timeout."""
        ...

    def inject_foreign_order_observation(
        self,
        ctx: ConformanceContext,
        *,
        foreign_id: str,
        foreign_strategy: str,
    ) -> Order:
        """Inject a foreign-strategy order into the broker's open-order feed and return it."""
        ...

    def assert_invalid_auth_fails_loudly(self, monkeypatch: Any) -> None:
        """Verify invalid/missing credentials or HTTP 401 fail loudly and never mock balances."""
        ...
