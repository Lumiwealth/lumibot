"""Unit tests for server-side queue cancellation on client stall and timeout.

When a QueueClient abandons a request due to DownloaderQueueStalled or
DownloaderQueueTimeout, it must send a best-effort POST /queue/{request_id}/cancel
so orphaned requests do not remain queued and clog the shared downloader worker.
Cancel errors must never mask the primary exception.
"""

from __future__ import annotations

import time

import pytest
import requests

from lumibot.tools import data_downloader_queue_client as qmod
from lumibot.tools.data_downloader_queue_client import (
    DownloaderQueueStalled,
    DownloaderQueueTimeout,
    QueueClient,
    QueuedRequestInfo,
)


class _DummyResponse:
    def __init__(self, status_code: int = 200, payload: dict | None = None):
        self.status_code = status_code
        self._payload = payload if payload is not None else {"cancelled": True, "status": "dead"}
        self.text = str(self._payload)

    def json(self):
        return self._payload


class _FakeSession:
    def __init__(self, *, cancel_status: int = 200, cancel_exc: Exception | None = None):
        self.post_calls: list[dict] = []
        self.cancel_status = cancel_status
        self.cancel_exc = cancel_exc

    def post(self, url, json=None, headers=None, timeout=None, **kwargs):
        self.post_calls.append(
            {"url": url, "json": json, "headers": headers, "timeout": timeout, **kwargs}
        )
        if self.cancel_exc is not None:
            raise self.cancel_exc
        return _DummyResponse(status_code=self.cancel_status)


def _make_client(monkeypatch, session: _FakeSession) -> tuple[QueueClient, QueuedRequestInfo]:
    client = QueueClient(
        base_url="http://localhost:8080",
        api_key="test-secret-key",
        poll_interval=0.0,
        timeout=10.0,
    )
    monkeypatch.setattr(client, "_get_session", lambda: session)
    info = QueuedRequestInfo(
        request_id="req-123",
        correlation_id="corr-123",
        path="ibkr/iserver/marketdata/history",
        status="pending",
        queue_position=42,
        attempts=0,
    )
    client._pending_requests["corr-123"] = info
    client._request_id_to_correlation["req-123"] = "corr-123"
    return client, info


def test_wait_for_result_cancels_on_queue_stall(monkeypatch):
    """DownloaderQueueStalled must issue POST /queue/{id}/cancel and still raise."""
    session = _FakeSession()
    client, info = _make_client(monkeypatch, session)
    monkeypatch.setattr(qmod, "QUEUE_STALL_SECONDS", 1.0)

    clock = {"t": 1000.0}
    monkeypatch.setattr(qmod.time, "time", lambda: clock["t"])

    def fake_sleep(_delay):
        clock["t"] += 0.6

    monkeypatch.setattr(client, "_sleep_with_budget", fake_sleep)
    monkeypatch.setattr(client, "_refresh_status", lambda rid: info)

    with pytest.raises(DownloaderQueueStalled):
        client.wait_for_result("req-123", timeout=60.0, poll_interval=0.01)

    assert info.status == "dead"
    assert len(session.post_calls) == 1
    call = session.post_calls[0]
    assert call["url"] == "http://localhost:8080/queue/req-123/cancel"
    assert call["headers"] == {"X-Downloader-Key": "test-secret-key"}
    assert call["json"]["reason"] == "client_queue_stalled"


def test_wait_for_result_cancels_on_elapsed_timeout(monkeypatch):
    """DownloaderQueueTimeout after elapsed > timeout must cancel server-side and preserve provider_details."""
    session = _FakeSession()
    client, info = _make_client(monkeypatch, session)
    info.error_details = {"classification": "transient_failure", "code": 503}

    clock = {"t": 2000.0}
    monkeypatch.setattr(qmod.time, "time", lambda: clock["t"])

    def fake_sleep(_delay):
        clock["t"] += 2.0

    monkeypatch.setattr(client, "_sleep_with_budget", fake_sleep)
    monkeypatch.setattr(client, "_refresh_status", lambda rid: info)

    with pytest.raises(DownloaderQueueTimeout) as exc_info:
        client.wait_for_result("req-123", timeout=1.0, poll_interval=0.01)

    assert exc_info.value.provider_details == {"classification": "transient_failure", "code": 503}
    assert info.status == "dead"
    assert len(session.post_calls) == 1
    call = session.post_calls[0]
    assert call["url"] == "http://localhost:8080/queue/req-123/cancel"
    assert call["json"]["reason"] == "client_timeout"


def test_wait_for_result_cancels_on_budget_deadline_timeout(monkeypatch):
    """Exceeding total request budget deadline must also cancel server-side before raising."""
    session = _FakeSession()
    client, info = _make_client(monkeypatch, session)
    info.error_details = {"classification": "budget_exhausted"}

    # Force _remaining_budget to raise immediately.
    client._request_context.deadline = time.monotonic() - 1.0

    with pytest.raises(DownloaderQueueTimeout) as exc_info:
        client.wait_for_result("req-123", timeout=60.0, poll_interval=0.01)

    assert exc_info.value.provider_details == {"classification": "budget_exhausted"}
    assert info.status == "dead"
    assert len(session.post_calls) == 1
    assert session.post_calls[0]["url"] == "http://localhost:8080/queue/req-123/cancel"
    assert session.post_calls[0]["json"]["reason"] == "client_deadline"


@pytest.mark.parametrize(
    "cancel_kwargs",
    [
        {"cancel_status": 500},
        {"cancel_status": 404},
        {"cancel_exc": requests.ConnectionError("downloader unreachable")},
        {"cancel_exc": requests.Timeout("cancel timed out")},
    ],
)
def test_cancel_failure_never_masks_stall_or_timeout(monkeypatch, cancel_kwargs):
    """Cancel HTTP/network failures must be swallowed so DownloaderQueueStalled still raises."""
    session = _FakeSession(**cancel_kwargs)
    client, info = _make_client(monkeypatch, session)
    monkeypatch.setattr(qmod, "QUEUE_STALL_SECONDS", 1.0)

    clock = {"t": 3000.0}
    monkeypatch.setattr(qmod.time, "time", lambda: clock["t"])
    monkeypatch.setattr(client, "_sleep_with_budget", lambda _d: clock.__setitem__("t", clock["t"] + 1.5))
    monkeypatch.setattr(client, "_refresh_status", lambda rid: info)

    with pytest.raises(DownloaderQueueStalled):
        client.wait_for_result("req-123", timeout=60.0, poll_interval=0.01)

    assert len(session.post_calls) == 1
    assert info.status == "dead"


def test_completed_or_progressing_request_never_cancels(monkeypatch):
    """Normal queue progress and completion must never hit /cancel."""
    session = _FakeSession()
    client, info = _make_client(monkeypatch, session)
    monkeypatch.setattr(qmod, "QUEUE_STALL_SECONDS", 5.0)

    states = iter([
        QueuedRequestInfo(request_id="req-123", correlation_id="corr-123",
                          path="ibkr/iserver/marketdata/history", status="pending", queue_position=3, attempts=0),
        QueuedRequestInfo(request_id="req-123", correlation_id="corr-123",
                          path="ibkr/iserver/marketdata/history", status="pending", queue_position=1, attempts=0),
        QueuedRequestInfo(request_id="req-123", correlation_id="corr-123",
                          path="ibkr/iserver/marketdata/history", status="completed", queue_position=None, attempts=1),
    ])
    monkeypatch.setattr(client, "_refresh_status", lambda rid: next(states))
    monkeypatch.setattr(client, "get_result", lambda rid: ({"data": [1, 2]}, 200, "completed"))

    result, status_code = client.wait_for_result("req-123", timeout=60.0, poll_interval=0.0)
    assert result == {"data": [1, 2]}
    assert status_code == 200
    assert session.post_calls == []


def test_rate_limited_pending_request_does_not_trigger_stall_cancel(monkeypatch):
    """A pending request classified as rate_limited must wait rather than falsely stall-cancel."""
    session = _FakeSession()
    client, info = _make_client(monkeypatch, session)
    info.error_details = {"classification": "rate_limited"}
    monkeypatch.setattr(qmod, "QUEUE_STALL_SECONDS", 1.0)

    clock = {"t": 4000.0}
    monkeypatch.setattr(qmod.time, "time", lambda: clock["t"])

    polls = {"n": 0}

    def fake_refresh(rid):
        polls["n"] += 1
        if polls["n"] >= 3:
            info.status = "completed"
            info.queue_position = None
        return info

    monkeypatch.setattr(client, "_refresh_status", fake_refresh)
    monkeypatch.setattr(client, "_sleep_with_budget", lambda _d: clock.__setitem__("t", clock["t"] + 2.0))
    monkeypatch.setattr(client, "get_result", lambda rid: ({"ok": True}, 200, "completed"))

    result, status_code = client.wait_for_result("req-123", timeout=60.0, poll_interval=0.01)
    assert result == {"ok": True}
    assert status_code == 200
    assert session.post_calls == []


def test_concurrent_cancellations_are_thread_safe(monkeypatch):
    """Concurrent _cancel_request_best_effort calls from multiple worker threads must
    safely mark requests dead and send cancel payloads with the API key header."""
    import concurrent.futures

    session = _FakeSession()
    client, _ = _make_client(monkeypatch, session)
    req_ids = [f"req-{i}" for i in range(12)]
    for rid in req_ids:
        corr = f"corr-{rid}"
        client._pending_requests[corr] = QueuedRequestInfo(
            request_id=rid,
            correlation_id=corr,
            path="ibkr/iserver/marketdata/history",
            status="pending",
            queue_position=1,
            attempts=0,
        )
        client._request_id_to_correlation[rid] = corr

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda rid: client._cancel_request_best_effort(rid, reason="client_timeout"), req_ids))

    assert len(session.post_calls) == len(req_ids)
    for rid in req_ids:
        assert client._pending_requests[f"corr-{rid}"].status == "dead"
    for call in session.post_calls:
        assert call["json"] == {"reason": "client_timeout"}
        assert call["headers"] == {"X-Downloader-Key": "test-secret-key"}
