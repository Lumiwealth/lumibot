"""Shared pytest fixtures for the offline LumiBot broker conformance suite."""

from __future__ import annotations

import pytest

from tests.broker_conformance.adapters import REGISTERED_ADAPTERS
from tests.broker_conformance.contract import BrokerConformanceAdapter, ConformanceContext


@pytest.fixture(autouse=True)
def block_live_network(monkeypatch):
    """Guarantee that zero conformance tests can ever issue a live HTTP request."""

    def _deny(*args, **kwargs):
        raise AssertionError("Broker conformance suite must never make live network requests")

    monkeypatch.setattr("requests.sessions.Session.send", _deny)
    monkeypatch.setattr("httpx.Client.send", _deny)
    monkeypatch.setattr("urllib3.HTTPConnectionPool.urlopen", _deny)
    monkeypatch.setattr("socket.socket.connect", _deny)
    monkeypatch.setattr("socket.socket.connect_ex", _deny)
    monkeypatch.setattr("httpx.AsyncClient.send", _deny)


@pytest.fixture(params=REGISTERED_ADAPTERS, ids=lambda adapter: adapter.name)
def broker_adapter(request) -> BrokerConformanceAdapter:
    return request.param


@pytest.fixture
def broker_ctx(broker_adapter: BrokerConformanceAdapter, monkeypatch) -> ConformanceContext:
    ctx = broker_adapter.create_context(monkeypatch)
    try:
        yield ctx
    finally:
        broker_adapter.cleanup(ctx)
