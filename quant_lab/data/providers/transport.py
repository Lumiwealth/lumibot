"""Read-only HTTP boundary shared by all SDK pages and retries."""

import math
import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from threading import Lock

import requests


class ProviderError(RuntimeError):
    """Redacted provider failure; raw SDK messages must not reach CLI/logs."""


class ReadPolicy:
    def __init__(
        self, interval: float = 0.35, attempts: int = 3, sleep=time.sleep, monotonic=time.monotonic
    ):
        if not math.isfinite(interval) or interval < 0 or not 1 <= attempts <= 5:
            raise ValueError("Invalid read policy")
        self.interval, self.attempts = interval, attempts
        self.sleep, self.monotonic = sleep, monotonic
        self._next = 0.0
        self._lock = Lock()

    def pace(self) -> None:
        with self._lock:
            self.sleep(max(0.0, self._next - self.monotonic()))
            self._next = self.monotonic() + self.interval


class ReadOnlySession(requests.Session):
    def __init__(self, policy: ReadPolicy):
        super().__init__()
        self.policy = policy

    def request(self, method, url, **kwargs):
        if method.upper() != "GET":
            raise ProviderError("Only GET requests are permitted")
        kwargs["timeout"] = (5, 30)
        kwargs["allow_redirects"] = False
        for attempt in range(self.policy.attempts):
            self.policy.pace()
            response = None
            try:
                response = super().request(method, url, **kwargs)
                if response.status_code not in {429, 500, 502, 503, 504}:
                    return response
            except (requests.Timeout, requests.ConnectionError):
                pass
            if attempt + 1 == self.policy.attempts:
                if response is not None:
                    return response
                raise ProviderError("Read failed after bounded retries") from None
            delay = 2**attempt
            if response is not None:
                header = response.headers.get("Retry-After", "")
                try:
                    delay = float(header)
                except ValueError:
                    try:
                        delay = (parsedate_to_datetime(header) - datetime.now(UTC)).total_seconds()
                    except (ValueError, TypeError, OverflowError):
                        pass
                response.close()
            # Do not retry earlier than a long server-requested cooldown.
            if not math.isfinite(delay) or delay > 60:
                raise ProviderError("Provider requires a longer cooldown; retry later") from None
            self.policy.sleep(max(0.0, delay))
        raise ProviderError("Read failed")


def protect_sdk(client, policy: ReadPolicy):
    """Pinned alpaca-py 0.45 boundary: guard each HTTP page, not just public calls."""
    client._session.close()
    client._session = ReadOnlySession(policy)
    client._retry = 0  # Prevent SDK retries multiplying our bounded GET policy.
    return client
