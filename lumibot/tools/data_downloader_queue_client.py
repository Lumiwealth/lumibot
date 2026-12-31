"""Queue client for Data Downloader requests.

This module provides a queue-aware client that:
- Tracks all pending requests and their status
- Checks if a request is already in queue before submitting
- Provides visibility into queue position and estimated wait times
- Uses fast polling (200ms default) for responsive updates

Features:
- Submit requests to queue with correlation IDs (idempotency)
- Check queue status before submitting (avoid duplicates)
- Query queue position and estimated wait time
- Local tracking of all pending requests
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
import math
import os
import random
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import requests
from requests import exceptions as requests_exceptions

logger = logging.getLogger(__name__)

# Lightweight, non-secret telemetry for backtest audit/debugging.
#
# These counters are intended to be recorded into `*_settings.json` at the end of a backtest
# (see Strategy.write_backtest_settings) so we can answer questions like:
# - Did this run touch the Data Downloader at all?
# - How many submit/status/result calls were made?
#
# IMPORTANT: This must never include secret values (API keys). Query params are safe to record
# as key names only.
_TELEMETRY_LOCK = threading.Lock()
_TELEMETRY: Dict[str, Any] = {
    "requests_total": 0,
    "submit_requests": 0,
    "status_requests": 0,
    "result_requests": 0,
    "stats_requests": 0,
    "first_request_at_unix": None,
    "first_request_kind": None,
    "first_request_path": None,
    "first_request_param_keys": None,
    # Best-effort, non-secret param values for the FIRST queued request only.
    # This is intentionally limited and redacted so it is safe to include in backtest settings
    # (and therefore in CI logs when debugging the warm-cache tripwire).
    "first_request_params": None,
}

_SENSITIVE_PARAM_SUBSTRINGS = (
    "key",
    "token",
    "secret",
    "password",
    "auth",
)
_MAX_PARAM_VALUE_LEN = 200


def _sanitize_query_params(query_params: Dict[str, Any]) -> Dict[str, Any]:
    """Return a JSON-safe, non-secret snapshot of query param values.

    Notes:
    - This must never include secrets (API keys). We aggressively redact anything that *looks*
      secret based on the param name.
    - Values are truncated to keep settings.json small and avoid CI log spam.
    """
    safe: Dict[str, Any] = {}
    for key, value in (query_params or {}).items():
        key_str = str(key)
        lowered = key_str.lower()
        if any(fragment in lowered for fragment in _SENSITIVE_PARAM_SUBSTRINGS):
            safe[key_str] = "<redacted>"
            continue
        if value is None or isinstance(value, (bool, int, float)):
            safe[key_str] = value
            continue
        try:
            rendered = str(value)
        except Exception:
            safe[key_str] = "<unprintable>"
            continue
        if len(rendered) > _MAX_PARAM_VALUE_LEN:
            rendered = f"{rendered[:_MAX_PARAM_VALUE_LEN]}...(truncated)"
        safe[key_str] = rendered
    return safe


def _record_telemetry(kind: str, path: str, query_params: Optional[Dict[str, Any]] = None) -> None:
    with _TELEMETRY_LOCK:
        _TELEMETRY["requests_total"] = int(_TELEMETRY.get("requests_total") or 0) + 1
        key = f"{kind}_requests"
        if key in _TELEMETRY:
            _TELEMETRY[key] = int(_TELEMETRY.get(key) or 0) + 1
        if _TELEMETRY.get("first_request_at_unix") is None:
            _TELEMETRY["first_request_at_unix"] = float(time.time())
            _TELEMETRY["first_request_kind"] = str(kind)
            _TELEMETRY["first_request_path"] = str(path)
            if query_params:
                _TELEMETRY["first_request_param_keys"] = sorted(str(k) for k in query_params.keys())
                _TELEMETRY["first_request_params"] = _sanitize_query_params(query_params)


def queue_telemetry_snapshot() -> Dict[str, Any]:
    """Return a copy of current queue client telemetry (numbers only; safe for settings/logs)."""
    with _TELEMETRY_LOCK:
        return dict(_TELEMETRY)

# Configuration from environment
# Queue mode is ALWAYS enabled: all provider requests (Theta/IBKR/etc.) go through the Data Downloader.
# NOTE: Extremely fast polling can overwhelm the downloader (and CloudWatch) when many requests
# are in flight. A 200ms default keeps progress responsive without creating a status-poll storm.
QUEUE_POLL_INTERVAL = float(os.environ.get("THETADATA_QUEUE_POLL_INTERVAL", "0.2"))

# NOTE: Never timing out can cause production backtests to appear "stuck forever" when a single
# downloader request is lost or wedged. Default to a bounded wait; callers can override per-call
# or via env var if they truly want infinite waits.
QUEUE_TIMEOUT = float(os.environ.get("THETADATA_QUEUE_TIMEOUT", "600"))
MAX_CONCURRENT_REQUESTS = int(os.environ.get("THETADATA_MAX_CONCURRENT", "8"))  # Max requests in flight
QUEUE_CONNECT_HTTP_TIMEOUT = float(os.environ.get("THETADATA_QUEUE_CONNECT_HTTP_TIMEOUT", "15"))
QUEUE_SUBMIT_HTTP_TIMEOUT = float(os.environ.get("THETADATA_QUEUE_SUBMIT_HTTP_TIMEOUT", "120"))
QUEUE_STATUS_HTTP_TIMEOUT = float(os.environ.get("THETADATA_QUEUE_STATUS_HTTP_TIMEOUT", "10"))
QUEUE_RESULT_HTTP_TIMEOUT = float(os.environ.get("THETADATA_QUEUE_RESULT_HTTP_TIMEOUT", "120"))
QUEUE_SUBMIT_MAX_WAIT = float(os.environ.get("THETADATA_QUEUE_SUBMIT_MAX_WAIT", "0"))  # 0 = wait forever
# A pending request whose queue position has not moved and that has not started for this long
# fails with a plain reason instead of waiting through attempt timeouts and resubmits. 0 disables.
QUEUE_STALL_SECONDS = float(os.environ.get("LUMIBOT_QUEUE_STALL_SECONDS", "480"))
QUEUE_SUBMIT_BACKOFF_BASE = float(os.environ.get("THETADATA_QUEUE_SUBMIT_BACKOFF_BASE", "0.5"))
QUEUE_SUBMIT_BACKOFF_MAX = float(os.environ.get("THETADATA_QUEUE_SUBMIT_BACKOFF_MAX", "30"))
QUEUE_SUBMIT_BACKOFF_JITTER_PCT = float(os.environ.get("THETADATA_QUEUE_SUBMIT_BACKOFF_JITTER_PCT", "0.1"))

def _normalize_downloader_base_url(base_url: str) -> str:
    """Normalize the downloader base URL.

    Notes:
    - This function intentionally does **not** rewrite hosts. The downloader base URL is an
      environment-specific setting and must not be hard-coded to any private endpoint.
    """
    normalized = (base_url or "").strip().rstrip("/")
    if not normalized:
        return normalized

    has_scheme = "://" in normalized
    normalized_with_scheme = normalized if has_scheme else f"http://{normalized}"
    parsed = urlparse(normalized_with_scheme)

    host = parsed.hostname or ""
    if host.lower() in {"localhost", "127.0.0.1", "0.0.0.0"}:
        return normalized_with_scheme

    # Numeric IPs are valid; keep them as-is.
    return normalized_with_scheme


def _redact_downloader_base_url_for_logs(base_url: str) -> str:
    """Redact non-local downloader base URLs for logs.

    We intentionally treat the Data Downloader host as infrastructure-private: it should never be
    written into docs or logs (especially in CI/prod where logs may be exported).

    Local development URLs remain readable (localhost/127.0.0.1/0.0.0.0).
    """
    normalized = _normalize_downloader_base_url(base_url)
    if not normalized:
        return normalized

    parsed = urlparse(normalized)
    host = (parsed.hostname or "").lower()
    if host in {"localhost", "127.0.0.1", "0.0.0.0"}:
        return normalized

    port = f":{parsed.port}" if parsed.port else ""
    scheme = parsed.scheme or "http"
    return f"{scheme}://<redacted>{port}"


@dataclass
class QueuedRequestInfo:
    """Information about a request in the queue."""
    request_id: str
    correlation_id: str
    path: str
    status: str  # pending, processing, completed, failed, dead
    queue_position: Optional[int] = None
    estimated_wait: Optional[float] = None
    attempts: int = 0
    created_at: float = field(default_factory=time.time)
    last_checked: float = field(default_factory=time.time)
    result: Optional[Any] = None
    result_status_code: Optional[int] = None
    error: Optional[str] = None
    error_details: Optional[dict] = None
    next_attempt_at: Optional[float] = None
    last_poll_error: Optional[str] = None
    last_poll_outage: Optional[dict] = None
    last_poll_cache_denied: bool = False
    last_poll_negative_only: bool = False
    last_poll_explicit_no_data: bool = False

    def __post_init__(self) -> None:
        if self.last_poll_error is None and self.error is not None:
            self.last_poll_error = _safe_error_text(self.error)


class DownloaderQueueTimeout(TimeoutError):
    """A queue deadline that retains provider diagnostics without changing retry policy."""

    def __init__(self, message: str, *, provider_details: Optional[dict] = None):
        super().__init__(message)
        self.provider_details = dict(provider_details) if isinstance(provider_details, dict) else None


class DownloaderNotConfigured(DownloaderQueueTimeout):
    """No Data Downloader is configured and nothing answers at the default local address.

    Raised at once instead of retrying for the whole submit budget: with no
    ``DATADOWNLOADER_BASE_URL`` there is no downloader that could come back. Subclasses the
    timeout so callers keep the same handling they had when the budget ran out.
    """


class DownloaderQueueRequestLost(RuntimeError):
    """The downloader explicitly no longer has an accepted queue request."""


class DownloaderQueueStalled(RuntimeError):
    """A queued request never started and its queue position did not move for the stall limit.

    Not a TimeoutError on purpose: retrying or resubmitting a request into a queue that is not
    moving only repeats the wait. The message is written for the person and their agent.
    """


_RESPONSE_ERROR_STATUS_STRINGS = frozenset(
    {
        "failed",
        "dead",
        "error",
        "unavailable",
        "rate_limited",
        "timeout",
        "timed_out",
        "rejected",
        "transient_failure",
        "budget_exhausted",
        "cancelled",
        "canceled",
    }
)
RATE_LIMITED_ERROR_CLASSIFICATIONS = frozenset({"rate_limited"})
AUTH_ERROR_CLASSIFICATIONS = frozenset({"authentication_error", "auth_error"})
MALFORMED_ERROR_CLASSIFICATIONS = frozenset({"malformed_response", "malformed_provider_response"})
_TIER1_TRANSIENT_CLASSIFICATIONS = frozenset(
    {
        "timeout",
        "timed_out",
        "queue_timeout",
        "queue_stalled",
        "request_lost",
        "server_error",
        "gateway_error",
        "service_unavailable",
        "connection_error",
        "network_error",
    }
)
TRANSIENT_ERROR_CLASSIFICATIONS = _TIER1_TRANSIENT_CLASSIFICATIONS | frozenset(
    {
        "transient",
        "transient_failure",
        "transient_history_failure",
        "upstream_error",
        "budget_exhausted",
        "permanent_failure",
        "provider_error",
        "dead_job",
        "http_error",
        "cancelled",
        "canceled",
        "unavailable",
    }
)
RESPONSE_ERROR_CLASSIFICATIONS = (
    RATE_LIMITED_ERROR_CLASSIFICATIONS
    | AUTH_ERROR_CLASSIFICATIONS
    | MALFORMED_ERROR_CLASSIFICATIONS
    | TRANSIENT_ERROR_CLASSIFICATIONS
)
_RESPONSE_ERROR_CLASSIFICATIONS = RESPONSE_ERROR_CLASSIFICATIONS
_HTTP_ERROR_CODE_RE = re.compile(r"\b([45]\d\d)\b")
_HTTP_REASON_PHRASE_PART = (
    r"(?:bad\s+request|unauthorized|forbidden|not\s+found|method\s+not\s+allowed|"
    r"proxy\s+authentication\s+required|request\s+time[\s-]?out|"
    r"(?:payload|content|request\s+entity)\s+too\s+large|"
    r"(?:uri|request[\s-]?uri)\s+too\s+long|unsupported\s+media\s+type|"
    r"(?:requested\s+)?range\s+not\s+satisfiable|"
    r"unprocessable\s+(?:entity|content)|too\s+early|upgrade\s+required|"
    r"precondition\s+required|too\s+many\s+requests|"
    r"request\s+header\s+fields\s+too\s+large|unavailable\s+for\s+legal\s+reasons|"
    r"internal\s+server\s+error|not\s+implemented|bad\s+gateway|"
    r"service\s+(?:temporarily\s+)?unavailable|temporarily\s+unavailable|"
    r"gateway\s+time[\s-]?out|http\s+version\s+not\s+supported|"
    r"insufficient\s+storage|network\s+authentication\s+required|"
    r"rate[\s-]?limit(?:ed|\s+exceeded)|"
    r"upstream\s+(?:error|time[\s-]?out|unavailable)|"
    r"origin\s+(?:is\s+unreachable|time[\s-]?out|error)|server\s+error)"
)
_HTTP_STATUS_FIELD_REASON_PART = (
    r"(?:"
    + _HTTP_REASON_PHRASE_PART
    + r"|payment\s+required|not\s+acceptable|conflict|gone|length\s+required|"
    r"precondition\s+failed|expectation\s+failed|misdirected\s+request|"
    r"locked|failed\s+dependency|variant\s+also\s+negotiates|loop\s+detected|"
    r"not\s+extended|no\s+data)"
)
_HTTP_STATUS_FIELD_VERSIONED_RE = re.compile(
    r"^\s*http(?:/\d(?:\.\d)?)?\s+([45]\d\d)(?:\b|$)(.*)$",
    re.IGNORECASE,
)
_HTTP_STATUS_FIELD_UNVERSIONED_RE = re.compile(
    r"^\s*([45]\d\d)\s*(?:[:\-–—]\s*|\(\s*|\s+)"
    + _HTTP_STATUS_FIELD_REASON_PART
    + r"\b",
    re.IGNORECASE,
)
_EXPLICIT_HTTP_ERROR_CODE_RE = re.compile(
    r"\b(?:http(?:/\d(?:\.\d)?)?\s*[:=]?\s*|status(?:_?code)?\s*[=:]?\s*|error(?:\s+code)?\s*[=:]?\s*|code\s*[=:]?\s*)"
    r"([45]\d\d)(?:(?:\s+|\s*[:\-–—]\s*|\s*\(\s*)" + _HTTP_REASON_PHRASE_PART + r")?\b",
    re.IGNORECASE,
)
_EXPLICIT_HTTP_PHRASE_CODE_RE = re.compile(
    r"\b([45]\d\d)(?:\s+|\s*[:\-–—]\s*|\s*\(\s*)" + _HTTP_REASON_PHRASE_PART + r"\b",
    re.IGNORECASE,
)
_RATE_LIMIT_PHRASE_RE = re.compile(
    r"\brate[\s_-]?limited\b"
    r"|\brate\s+limit\s+(?:exceeded|reached|hit|error|throttl\w*|violat\w*|exhaust\w*)\b"
    r"|\b(?:exceeded|hit|reached)\s+(?:the\s+)?rate\s+limit\b"
    r"|\btoo\s+many\s+requests\b",
    re.IGNORECASE,
)
_TIMEOUT_PHRASE_RE = re.compile(
    r"\btimed[\s_-]?out\b"
    r"|\b(?:gateway|request|read|connect(?:ion)?|queue|upstream|provider|origin|operation)\s+time[\s-]?out\b"
    r"|\btime[\s-]?out\s+(?:exceeded|error|reached|occurred)\b"
    r"|\bdeadline\s+exceeded\b"
    r"|^\s*time[\s_-]?out\s*$",
    re.IGNORECASE,
)
_CLAUSE_BOUNDARY_RE = re.compile(r"[;\n\(]|:(?!\s*\d)|(?<!\d)[.,](?!\d)|[.,](?=\s|$)")
_HARD_CLAUSE_BOUNDARY_RE = re.compile(r"[;\n\(]|:(?!\s*\d)|(?<!\d)\.(?!\d)|\.(?=\s|$)")
_CLAUSE_CONJUNCTION_SPLIT_RE = re.compile(
    r"\b(?:because|since|due\s+to|after|while|when|whereas|but|however)\b",
    re.IGNORECASE,
)
_NEGATION_HEAD_PART = (
    r"(?:not|no|never|without|neither|nor|zero|has\s+not|have\s+not|did\s+not|"
    r"was\s+not|were\s+not|is\s+not|are\s+not|wasn't|weren't|isn't|aren't|haven't|hasn't|didn't)"
)
_ZERO_COUNT_PREFIX_PART = (
    r"(?:(?:^\s*|(?:last|past|this|recent|today|window|summary|stats|metrics|health|status|report|total|overall|interval|period|seconds?|secs?|minutes?|mins?|hours?|hrs?|days?)\s*:\s+)"
    r"(?<![\d.])0(?:\.0+)?(?![.,]\d|\d)(?:\s*%|(?:\s+percent)\b)?(?=\s)|"
    r"(?:^|\b)(?:and|with|had|has|have|got|saw|logged|recorded|reported|returned|found|detected|observed|encountered|experienced)\s+"
    r"(?<![\d.])0(?:\.0+)?(?![.,]\d|\d)(?:\s*%|(?:\s+percent)\b)?(?=\s))"
)
_ZERO_SUBJECT_VERB_PREFIX_RE = re.compile(
    r"(?:(?:^|\b)(?:no|zero|none)\b|(?<![\d.])0(?:\.0+)?(?![.,]\d|\d)(?:\s*%|(?:\s+percent)\b)?)"
    r"(?:\s+(?:of|out\s+of)(?:\s+(?:the|\d[\d,]*))?|\s*/\s*\d[\d,]*)?\s+"
    r"(?:(?:recent|new|active|total|all|client|upstream|provider|api)\s+){0,2}"
    r"(?:requests?|calls?|responses?|queries|attempts?|batches?|jobs?|tasks?)\s+"
    r"(?:returned|received|hit|saw|produced|yielded|triggered|experienced|encountered|reported|logged|recorded|failed(?:\s+with)?|errored(?:\s+with)?|ended\s+with)"
    r"(?:\s+(?:any|an|a|recent|new|active|current|open|pending|prior|previous|past|known|upstream|provider|gateway|"
    r"transient|observed|reported|recorded|detected|logged))*"
    r"(?:\s+(?:http(?:/\d(?:\.\d)?)?\s+)?[45]\d\d\s+(?:or|nor))*"
    r"(?:\s+http(?:/\d(?:\.\d)?)?)?\s*$",
    re.IGNORECASE,
)
_NEGATION_FILLER_PART = (
    r"(?:been|a|an|the|any|further|more|additional|being|actually|currently|yet|really|still|"
    r"recent|new|active|current|open|pending|prior|previous|past|known|upstream|provider|gateway|"
    r"transient|fatal|unhandled|unexpected|observed|reported|recorded|detected|logged|"
    r"experiencing|hitting|seeing|facing|reporting|returning|showing|receiving|got|getting|had|having|"
    r"http(?:/\d(?:\.\d)?)?|[45]\d\d)"
)
_NEGATION_STATUS_PREFIX_PART = (
    r"(?:recent|new|active|current|open|pending|prior|previous|past|known|upstream|provider|gateway|"
    r"transient|observed|reported|recorded|detected|logged|http(?:/\d(?:\.\d)?)?|[45]\d\d)"
)
_COUNT_NOUN_PART = r"(?:errors?|failures?|responses?|events?|hits?|occurrences?|status(?:es)?|codes?)"
_PLURAL_COUNT_NOUN_PART = r"(?:errors|failures|responses|events|hits|occurrences|statuses|codes)"
_NEGATION_COORD_ITEM_PART = (
    r"(?:(?:http(?:/\d(?:\.\d)?)?\s*[:=]?\s*|status(?:_?code)?\s*[:=]?\s*|error(?:\s+code)?\s*[:=]?\s*)?"
    r"[45]\d\ds?(?:\s+" + _HTTP_REASON_PHRASE_PART + r")?"
    r"|(?:\w+\s+){0,2}time[\s-]?outs?"
    r"|rate[\s_-]?limit(?:ed|s)?"
    r"|" + _HTTP_REASON_PHRASE_PART + r")"
    r"(?:\s+" + _COUNT_NOUN_PART + r")?"
)
_WORD_NEGATION_PREFIX_RE = re.compile(
    r"(?:"
    r"(?:^|\b)" + _NEGATION_HEAD_PART + r"(?:\s+" + _NEGATION_FILLER_PART + r")*"
    r"|(?:^|\b)(?:no|neither|without|zero)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+"
    + _NEGATION_COORD_ITEM_PART
    + r"(?:\s+(?:or|nor)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+" + _NEGATION_COORD_ITEM_PART + r")*"
    + r"\s+(?:or|nor)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*"
    + r")\s*$",
    re.IGNORECASE,
)
_WORD_NEGATION_AND_PREFIX_RE = re.compile(
    r"(?:^|\b)(?:no|without|zero)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+"
    + _NEGATION_COORD_ITEM_PART
    + r"(?:\s+(?:and|or|nor)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+" + _NEGATION_COORD_ITEM_PART + r")*"
    + r"\s+and(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s*$",
    re.IGNORECASE,
)
_POSITIVE_COUNT_SUFFIX_RE = re.compile(
    r"^\s*(?:(?:" + _COUNT_NOUN_PART + r"|count)\s*)?[:=]\s*[1-9]\d*\b",
    re.IGNORECASE,
)
_ZERO_NEGATION_PREFIX_RE = re.compile(
    r"(?:"
    + _ZERO_COUNT_PREFIX_PART + r"(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*"
    + r"|" + _ZERO_COUNT_PREFIX_PART + r"(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+"
    + _NEGATION_COORD_ITEM_PART
    + r"(?:\s+(?:or|nor)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+" + _NEGATION_COORD_ITEM_PART + r")*"
    + r"\s+(?:or|nor)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*"
    + r")\s*$",
    re.IGNORECASE,
)
_ZERO_COUNT_SUFFIX_EVIDENCE_RE = re.compile(
    r"^(?:s\b|\s*(?:" + _COUNT_NOUN_PART + r"|timeouts?|rejections?)\b)",
    re.IGNORECASE,
)
_ZERO_COUNT_COORD_TAIL_EVIDENCE_RE = re.compile(
    r"^\s*(?:(?:" + _COUNT_NOUN_PART + r")?)"
    r"(?:\s*,\s*" + _NEGATION_COORD_ITEM_PART + r")*"
    r"(?:\s*,?\s+(?:and|or|nor)\s+" + _NEGATION_COORD_ITEM_PART + r")*"
    r"\s+" + _PLURAL_COUNT_NOUN_PART + r"\b",
    re.IGNORECASE,
)
_ZERO_VALUE_PART = r"(?:(?<![\d.])0(?:\.0+)?(?![.,]\d|\d)(?:\s*%|(?:\s+percent)\b)?|(?:none|zero|false)\b)"
_ZERO_ASSIGN_SEP_PART = r"(?:\s*[:=]\s*|\s+(?:is|was|were|are|at|equals?|remained|stayed)\s+)"
_ZERO_CAPACITY_DEPLETION_TAIL_NEG_LOOKAHEAD = (
    r"(?!\s*(?:(?:of|out\s+of|/)\s*)?(?:\d[\d,]*(?:\.\d+)?\s+)?"
    r"(?:(?!(?:in|on|at|for|from|since|during|over|across|within|after|before|observed|reported|recorded|detected|logged)\b)[a-z]+\s+){0,2}"
    r"(?:(?:remaining|left|available|healthy|ready|online|free|usable|active)\b"
    r"|(?:quota|budget|capacity|allowance|credits?|tokens?|slots?|hosts?|nodes?|servers?|backends?|workers?|instances?|endpoints?|replicas?|peers?)\b"
    r"|(?:requests?|calls?)\s+(?:remaining|left|available)\b))"
)
_ZERO_COUNT_SCOPE_QUALIFIER_PART = (
    r"(?:of|out\s+of|observed|reported|recorded|detected|logged|found|seen|occurred|encountered|"
    r"experienced|returned|received|triggered|raised|"
    r"since|in|over|for|during|across|within|today|yesterday|tonight|"
    r"total|overall|so\s+far|to\s+date|as\s+of|at|this|last|past|per|"
    r"from|on|after|before|currently|recently|yet|all\s+day|for\s+now|"
    r"and(?=\s+(?:0(?![.,]\d)\b|[a-z]|[45]\d\d\s+(?:[a-z]+\s+){0,4}(?:events?|errors?|failures?|responses?|hits?|occurrences?|count)\s*[:=]\s*0\b)))\b"
)
_ZERO_BARE_COLON_SCOPE_QUALIFIER_PART = (
    r"(?:observed|reported|recorded|detected|logged|found|seen|occurred|encountered|"
    r"since|in|over|for|during|across|within|today|yesterday|tonight|"
    r"total|overall|so\s+far|to\s+date|as\s+of|currently|recently|yet|all\s+day|for\s+now)\b"
)
_SHARED_ZERO_COUNT_SUFFIX_RE = re.compile(
    r"^\s*(?:,\s*" + _NEGATION_COORD_ITEM_PART + r")*"
    r"(?:\s*,?\s+(?:and|or|nor)\s+" + _NEGATION_COORD_ITEM_PART + r")+"
    r"\s+(?:(?:error|errors|failure|failures|status)\s+(?:rate" + _ZERO_ASSIGN_SEP_PART + r"|(?:events?|errors?|failures?|responses?|hits?|occurrences?|count)" + _ZERO_ASSIGN_SEP_PART + r")|"
    r"(?:events?|errors?|failures?|responses?|hits?|occurrences?|count)" + _ZERO_ASSIGN_SEP_PART + r")" + _ZERO_VALUE_PART
    + _ZERO_CAPACITY_DEPLETION_TAIL_NEG_LOOKAHEAD
    + r"(?=\s*(?:$|[/,;\)\]\(\n]|,(?!\d)|\.(?!\d)|" + _ZERO_COUNT_SCOPE_QUALIFIER_PART + r"))",
    re.IGNORECASE,
)
_NEGATED_COMMA_LIST_OR_PREFIX_RE = re.compile(
    r"(?:^|\b)(?:no|neither|without|zero)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+"
    + _NEGATION_COORD_ITEM_PART
    + r"(?:\s*,\s*(?:" + _NEGATION_STATUS_PREFIX_PART + r"\s+)*" + _NEGATION_COORD_ITEM_PART + r")*"
    + r"\s*,?\s+(?:or|nor)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s*$",
    re.IGNORECASE,
)
_ZERO_NEGATED_COMMA_LIST_OR_PREFIX_RE = re.compile(
    _ZERO_COUNT_PREFIX_PART + r"(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+"
    + _NEGATION_COORD_ITEM_PART
    + r"(?:\s*,\s*(?:" + _NEGATION_STATUS_PREFIX_PART + r"\s+)*" + _NEGATION_COORD_ITEM_PART + r")*"
    + r"\s*,?\s+(?:or|nor)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s*$",
    re.IGNORECASE,
)
_NEGATED_COMMA_LIST_MID_PREFIX_RE = re.compile(
    r"(?:^|\b)(?:no|neither|without|zero)(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+"
    + _NEGATION_COORD_ITEM_PART
    + r"(?:\s*,\s*(?:" + _NEGATION_STATUS_PREFIX_PART + r"\s+)*" + _NEGATION_COORD_ITEM_PART + r")*"
    + r"\s*,\s*(?:" + _NEGATION_STATUS_PREFIX_PART + r"\s+)*$",
    re.IGNORECASE,
)
_ZERO_NEGATED_COMMA_LIST_MID_PREFIX_RE = re.compile(
    _ZERO_COUNT_PREFIX_PART + r"(?:\s+" + _NEGATION_STATUS_PREFIX_PART + r")*\s+"
    + _NEGATION_COORD_ITEM_PART
    + r"(?:\s*,\s*(?:" + _NEGATION_STATUS_PREFIX_PART + r"\s+)*" + _NEGATION_COORD_ITEM_PART + r")*"
    + r"\s*,\s*(?:" + _NEGATION_STATUS_PREFIX_PART + r"\s+)*$",
    re.IGNORECASE,
)
_NEGATED_COMMA_LIST_TAIL_RE = re.compile(
    r"^\s*(?:" + _COUNT_NOUN_PART + r")?"
    r"(?:\s*,\s*" + _NEGATION_COORD_ITEM_PART + r")*"
    r"\s*,?\s+(?:or|nor)\b",
    re.IGNORECASE,
)
_NEGATED_COMMA_LIST_PLURAL_TAIL_RE = re.compile(
    r"^\s*(?:" + _COUNT_NOUN_PART + r")?"
    r"(?:\s*,\s*" + _NEGATION_COORD_ITEM_PART + r")*"
    r"\s+" + _PLURAL_COUNT_NOUN_PART + r"\b"
    r"(?=\s*(?:$|[;\n\)\]]|\.(?!\d)|\b(?:because|since|due\s+to|after|while|when|whereas|but|however|in|over|for|during|today|yesterday|as\s+of|so\s+far|to\s+date)\b))",
    re.IGNORECASE,
)
_BOOL_FALSE_SUFFIX_RE = re.compile(
    r"^\s*(?:"
    r"[:=?]\s*(?:false|no|off|disabled)(?=\s*(?:$|[,;\)\]\n]|\.(?!\d)))"
    r"|[:=?]\s*none(?=\s*(?:$|[,;\)\]\n]|\.(?!\d)|" + _ZERO_BARE_COLON_SCOPE_QUALIFIER_PART + r"))"
    r"|[:=?]\s*(?<![\d.])0(?:\.0+)?(?![.,]\d|\d)(?:\s*%|(?:\s+percent)\b)?"
    + _ZERO_CAPACITY_DEPLETION_TAIL_NEG_LOOKAHEAD
    + r"(?=\s*(?:$|[/,;\)\]\n]|,(?!\d)|\.(?!\d)|(?:errors?|failures?|events?|hits?|occurrences?)\b|" + _ZERO_BARE_COLON_SCOPE_QUALIFIER_PART + r"))"
    r"|(?:(?:error|errors|failure|failures|status)\s+(?:rate" + _ZERO_ASSIGN_SEP_PART + r"|(?:events?|errors?|failures?|responses?|hits?|occurrences?|count)" + _ZERO_ASSIGN_SEP_PART + r")|"
    r"(?:events?|errors?|failures?|responses?|hits?|occurrences?|count)" + _ZERO_ASSIGN_SEP_PART + r")" + _ZERO_VALUE_PART
    + _ZERO_CAPACITY_DEPLETION_TAIL_NEG_LOOKAHEAD
    + r"(?=\s*(?:$|[/,;\)\]\(\n]|,(?!\d)|\.(?!\d)|" + _ZERO_COUNT_SCOPE_QUALIFIER_PART + r"))"
    r"|(?:(?:error|errors|failure|failures|status)\s+)?(?:requests?|calls?)" + _ZERO_ASSIGN_SEP_PART + _ZERO_VALUE_PART
    + _ZERO_CAPACITY_DEPLETION_TAIL_NEG_LOOKAHEAD
    + r"(?=\s*(?:$|[/,;\)\]\n]|,(?!\d)|\.(?!\d)|" + _ZERO_COUNT_SCOPE_QUALIFIER_PART + r"))"
    r"|(?:has|have|did)\s+not\s+occur(?:red)?\b"
    r"|never\s+occurred\b"
    r"|(?:(?:is|was)\s+)?disabled(?=\s*(?:$|[,;\)\]\n]|\.(?!\d)))"
    r")",
    re.IGNORECASE,
)
_RATE_LIMIT_NON_FAILURE_SUFFIX_RE = re.compile(
    r"^\s*(?:remaining|left|available|reset|resets|window|quota|budget|limit|configured|set\s+to)\b",
    re.IGNORECASE,
)
_TIMEOUT_CONFIG_SUFFIX_RE = re.compile(
    r"^\s*(?:(?:is|was)\s+)?"
    r"(?:configured|set|changed|updated|increased|decreased|extended|adjusted|disabled|value|setting|"
    r"budget|limit|window|policy|parameter|default|threshold|ms\b|sec\b|secs\b|second\b|seconds\b|"
    r"\d+(?:\.\d+)?\s*(?:ms|s|sec|secs|second|seconds|m|min|mins|minute|minutes)\b|"
    r"[:=]\s*(?:false|no|0|none|off|disabled|\d))",
    re.IGNORECASE,
)
_OUTAGE_TEXT_TOKENS = (
    "service unavailable",
    "temporarily unavailable",
    "bad gateway",
    "gateway down",
    "internal server error",
    "queue stalled",
    "queue is stuck",
    "queue did not move",
    "request lost",
)
_PROVIDER_REASON_PRIORITY = (
    "rate_limited",
    "authentication_error",
    "malformed_provider_response",
    "transient_history_failure",
)
_ERROR_CODE_KEYS = (
    "provider_status_code",
    "provider_status",
    "status_code",
    "code",
    "http_status",
    "http_status_code",
    "status",
)
_STRUCTURED_SCAN_MAX_NODES = 2048


def is_nested_metadata_key(key: Any) -> bool:
    """Return True for structured response metadata container keys (``metadata`` or ``*_meta``)."""
    return isinstance(key, str) and (key == "metadata" or key.endswith("_meta"))


def _iter_structured_error_nodes(
    root: Any,
    *,
    initial_inside_error: bool = False,
    max_nodes: int = _STRUCTURED_SCAN_MAX_NODES,
) -> Tuple[list[Tuple[Any, bool]], bool]:
    """Iteratively traverse structured error and metadata containers without depth truncation.

    Returns ``(visited_nodes, truncated)`` where ``visited_nodes`` preserves pre-order traversal
    of ``(node, inside_error_context)`` pairs across arbitrary nesting depth while guarding
    against cycles and oversized graphs. Callers treat ``truncated=True`` as fail-closed.
    """
    if not isinstance(root, (dict, list, tuple)) or not root:
        return [], False
    nodes: list[Tuple[Any, bool]] = []
    visited: set[int] = set()
    stack: list[Tuple[Any, bool]] = [(root, initial_inside_error)]
    truncated = False
    while stack:
        current, inside_err = stack.pop()
        if not isinstance(current, (dict, list, tuple)) or not current:
            continue
        obj_id = id(current)
        if obj_id in visited:
            continue
        if len(nodes) >= max_nodes:
            truncated = True
            break
        visited.add(obj_id)
        nodes.append((current, inside_err))
        if isinstance(current, dict):
            dict_inside_err = inside_err or any(
                _has_nonempty_error_val(current.get(ek))
                for ek in ("error", "errors", "last_error")
            )
            children: list[Tuple[Any, bool]] = []
            for key, val in current.items():
                if not isinstance(val, (dict, list, tuple)) or not val:
                    continue
                if key in {"error", "errors", "error_details", "last_error"}:
                    children.append((val, True))
                elif key in {"detail", "message"}:
                    children.append((val, dict_inside_err))
                elif is_nested_metadata_key(key):
                    children.append((val, dict_inside_err))
            for child in reversed(children):
                stack.append(child)
        else:
            for item in reversed(current):
                if isinstance(item, (dict, list, tuple)) and item:
                    stack.append((item, inside_err))
    return nodes, truncated


def _safe_lower_str(val: Any) -> str:
    """Return stripped lowercase string for str inputs, else '' without calling str() on containers."""
    return val.strip().lower() if isinstance(val, str) else ""


def details_cache_write_policies(details: Any) -> Tuple[set[str], bool, bool]:
    """Return ``(policies, denied, truncated)`` across all structured metadata/error containers."""
    nodes, truncated = _iter_structured_error_nodes(details)
    policies: set[str] = set()
    denied = False
    for node, _inside_err in nodes:
        if not isinstance(node, dict):
            continue
        policy = _safe_lower_str(node.get("cache_write_policy"))
        if policy:
            policies.add(policy)
            if policy == "deny":
                denied = True
        if node.get("cacheable") is False:
            denied = True
    return policies, denied, truncated


def details_has_explicit_no_data(details: Any) -> bool:
    """Return True when any structured metadata/error container carries classification='explicit_no_data'."""
    nodes, _truncated = _iter_structured_error_nodes(details)
    for node, _inside_err in nodes:
        if not isinstance(node, dict):
            continue
        if _safe_lower_str(node.get("classification")) == "explicit_no_data":
            return True
    return False


def details_deny_cache_write(details: Any, *, _depth: int = 0) -> bool:
    """Return True when any structured error/metadata container forbids caching (fail-closed)."""
    _policies, denied, truncated = details_cache_write_policies(details)
    return bool(denied or truncated)


def details_forbid_positive_cache(details: Any) -> bool:
    """Return True when any container forbids caching positive bars or positive contract identities."""
    policies, denied, truncated = details_cache_write_policies(details)
    if denied or truncated or "negative_only" in policies:
        return True
    return details_has_explicit_no_data(details)


def parse_error_http_code(val: Any) -> Optional[int]:
    """Return an integer HTTP error code >= 400 (accepting int, integer-valued float, or numeric string)."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            return None
        parsed = int(val)
        return parsed if parsed >= 400 else None
    if isinstance(val, int):
        return val if val >= 400 else None
    if isinstance(val, str):
        stripped = val.strip()
        if not stripped:
            return None
        try:
            parsed = int(stripped)
            return parsed if parsed >= 400 else None
        except ValueError:
            try:
                fval = float(stripped)
                if math.isfinite(fval) and fval.is_integer():
                    parsed = int(fval)
                    return parsed if parsed >= 400 else None
            except ValueError:
                return None
    return None


def _parse_status_field_http_code(val: Any) -> Optional[int]:
    """Parse and rank all explicit HTTP error codes >= 400 across a complete status-bearing field.

    Applies the same clause extraction, negation/zero-count filtering, and priority ranking to
    all lines and semicolon-separated clauses (including proxy handshakes, same-line compounds,
    and bare numeric error lines).
    """
    exact = parse_error_http_code(val)
    if exact is not None:
        return exact
    if not isinstance(val, str):
        return None
    stripped = val.strip()
    if not stripped:
        return None
    codes: list[int] = []
    # Extract bare numeric error lines (e.g. "503\r\nRetry-After: 30") and status-field-specific
    # unversioned clauses (e.g. "472 No Data", "409 Conflict") across every line and semicolon clause.
    for raw_clause in re.split(r"[;\r\n]+", stripped):
        clause = raw_clause.strip()
        if not clause:
            continue
        clause_exact = parse_error_http_code(clause)
        if clause_exact is not None:
            codes.append(clause_exact)
            continue
        u_match = _HTTP_STATUS_FIELD_UNVERSIONED_RE.match(clause)
        if u_match and not _is_negated_or_zero_count_match(clause, u_match.start(), u_match.end()):
            codes.append(int(u_match.group(1)))
    codes.extend(_extract_http_codes_from_text(stripped))
    return _pick_priority_http_code(codes)


def _http_code_tier_and_reason(code: int) -> Tuple[int, Optional[str]]:
    """Single authoritative priority tier and canonical reason mapping for HTTP error codes.

    Tiers: 429 (0) > 5xx/408 (1) > 401/403 (2) > 404 (3) > other >= 400 (4) > 472 (5, non-outage).
    """
    if code == 429:
        return (0, "rate_limited")
    if code >= 500 or code == 408:
        return (1, "transient_history_failure")
    if code in {401, 403}:
        return (2, "authentication_error")
    if code == 404:
        return (3, "transient_history_failure")
    if code == 472:
        return (5, None)
    if code >= 400:
        return (4, "transient_history_failure")
    return (99, None)


def _http_code_priority(code: int) -> int:
    return _http_code_tier_and_reason(code)[0]


def _pick_priority_http_code(codes: list[int]) -> Optional[int]:
    if not codes:
        return None
    best = codes[0]
    best_prio = _http_code_priority(best)
    for code in codes[1:]:
        prio = _http_code_priority(code)
        if prio < best_prio:
            best = code
            best_prio = prio
            if best_prio == 0:
                break
    return best


def _hard_clause_prefix_before(text: str, pos: int) -> str:
    segment = text[:pos]
    boundary_matches = list(_HARD_CLAUSE_BOUNDARY_RE.finditer(segment))
    if boundary_matches:
        segment = segment[boundary_matches[-1].end():]
    split_matches = list(_CLAUSE_CONJUNCTION_SPLIT_RE.finditer(segment))
    if split_matches:
        segment = segment[split_matches[-1].end():]
    return segment


def _clause_tail_after(text: str, end: int) -> str:
    tail = text[end:]
    hard_after = _HARD_CLAUSE_BOUNDARY_RE.search(tail)
    if hard_after:
        tail = tail[:hard_after.start()]
    conj_after = _CLAUSE_CONJUNCTION_SPLIT_RE.search(tail)
    if conj_after:
        tail = tail[:conj_after.start()]
    return tail


def _has_zero_count_noun_evidence(text: str, start: int, end: int) -> bool:
    """Require explicit error/response/timeout count evidence when numeric `0` negates a match."""
    matched = text[start:end]
    if len(matched) >= 2 and matched[-1] in ("s", "S") and matched[-2].isdigit():
        return True
    suffix = text[end:end + 64]
    if _ZERO_COUNT_SUFFIX_EVIDENCE_RE.match(suffix):
        return True
    tail = _clause_tail_after(text, end)
    if _ZERO_COUNT_COORD_TAIL_EVIDENCE_RE.match(tail):
        return True
    return False


def _is_in_negated_comma_list(text: str, start: int, end: int) -> bool:
    hard_prefix = _hard_clause_prefix_before(text, start)
    if _NEGATED_COMMA_LIST_OR_PREFIX_RE.search(hard_prefix):
        return True
    if _ZERO_NEGATED_COMMA_LIST_OR_PREFIX_RE.search(hard_prefix):
        return _has_zero_count_noun_evidence(text, start, end)
    word_mid = bool(_NEGATED_COMMA_LIST_MID_PREFIX_RE.search(hard_prefix))
    zero_mid = (not word_mid) and bool(_ZERO_NEGATED_COMMA_LIST_MID_PREFIX_RE.search(hard_prefix))
    if word_mid or zero_mid:
        tail = _clause_tail_after(text, end)
        if _NEGATED_COMMA_LIST_TAIL_RE.match(tail) or _NEGATED_COMMA_LIST_PLURAL_TAIL_RE.match(tail):
            return True if word_mid else _has_zero_count_noun_evidence(text, start, end)
    return False


def _has_negated_prefix(text: str, start: int, end: int) -> bool:
    suffix = text[end:end + 64]
    if _POSITIVE_COUNT_SUFFIX_RE.match(suffix):
        return False
    prefix = _clause_prefix_before(text, start)
    if _ZERO_SUBJECT_VERB_PREFIX_RE.search(prefix):
        return True
    if _WORD_NEGATION_PREFIX_RE.search(prefix):
        return True
    if _WORD_NEGATION_AND_PREFIX_RE.search(prefix) and _has_zero_count_noun_evidence(text, start, end):
        return True
    if _ZERO_NEGATION_PREFIX_RE.search(prefix) and _has_zero_count_noun_evidence(text, start, end):
        return True
    return _is_in_negated_comma_list(text, start, end)


def _is_negated_or_zero_count_match(text: str, start: int, end: int) -> bool:
    if _has_negated_prefix(text, start, end):
        return True
    suffix = text[end:end + 64]
    if _BOOL_FALSE_SUFFIX_RE.match(suffix):
        return True
    matched = text[start:end]
    # Only a bare code token (e.g. "HTTP 429" in "HTTP 429 and HTTP 503 errors: 0") shares a
    # trailing plural zero counter; a status with an affirmative HTTP reason phrase (e.g.
    # "HTTP 429 Too Many Requests and HTTP 503 errors: 0") remains an affirmative error.
    if matched and matched[-1].isdigit():
        tail = _clause_tail_after(text, end)
        if _SHARED_ZERO_COUNT_SUFFIX_RE.match(tail):
            return True
    return False


def _extract_http_codes_from_text(text: str) -> list[int]:
    stripped = str(text or "").strip()
    if not stripped:
        return []
    codes: list[int] = []
    exact = parse_error_http_code(stripped)
    if exact is not None:
        codes.append(exact)
    raw_spans: list[Tuple[int, int, int]] = []
    for pattern in (_EXPLICIT_HTTP_ERROR_CODE_RE, _EXPLICIT_HTTP_PHRASE_CODE_RE):
        for match in pattern.finditer(stripped):
            raw_spans.append((match.start(), match.end(), int(match.group(1))))
    # Keep maximal non-overlapping spans so "HTTP 429 Too Many Requests" is evaluated once
    # over its complete status + reason phrase rather than twice with a truncated shorter span.
    raw_spans.sort(key=lambda item: (item[0], -(item[1] - item[0])))
    spans: list[Tuple[int, int, int]] = []
    for start, end, code in raw_spans:
        if spans and start < spans[-1][1]:
            if end > spans[-1][1] and start == spans[-1][0]:
                spans[-1] = (start, end, code)
            continue
        spans.append((start, end, code))
    for start, end, code in spans:
        if _is_negated_or_zero_count_match(stripped, start, end):
            continue
        codes.append(code)
    return codes


def _extract_http_code_from_text(text: str) -> Optional[int]:
    return _pick_priority_http_code(_extract_http_codes_from_text(text))


def _clause_prefix_before(text: str, pos: int) -> str:
    segment = text[:pos]
    boundary_matches = list(_CLAUSE_BOUNDARY_RE.finditer(segment))
    if boundary_matches:
        segment = segment[boundary_matches[-1].end():]
    split_matches = list(_CLAUSE_CONJUNCTION_SPLIT_RE.finditer(segment))
    if split_matches:
        segment = segment[split_matches[-1].end():]
    return segment


def _has_affirmative_rate_limit_text(normalized: str) -> bool:
    for match in _RATE_LIMIT_PHRASE_RE.finditer(normalized):
        suffix = normalized[match.end():match.end() + 64]
        if _has_negated_prefix(normalized, match.start(), match.end()):
            continue
        if _BOOL_FALSE_SUFFIX_RE.match(suffix) or _RATE_LIMIT_NON_FAILURE_SUFFIX_RE.match(suffix):
            continue
        return True
    return False


def _has_affirmative_timeout_text(normalized: str) -> bool:
    for match in _TIMEOUT_PHRASE_RE.finditer(normalized):
        suffix = normalized[match.end():match.end() + 64]
        if _has_negated_prefix(normalized, match.start(), match.end()):
            continue
        if _BOOL_FALSE_SUFFIX_RE.match(suffix) or _TIMEOUT_CONFIG_SUFFIX_RE.match(suffix):
            continue
        return True
    return False


def _has_affirmative_outage_token(normalized: str) -> bool:
    for tok in _OUTAGE_TEXT_TOKENS:
        start = 0
        while True:
            idx = normalized.find(tok, start)
            if idx == -1:
                break
            end_idx = idx + len(tok)
            suffix = normalized[end_idx:end_idx + 64]
            if (
                not _has_negated_prefix(normalized, idx, end_idx)
                and not _BOOL_FALSE_SUFFIX_RE.match(suffix)
            ):
                return True
            start = end_idx
    return False


def _ranked_reason_for_http_code(code: int) -> Optional[Tuple[int, str]]:
    """Map an HTTP error code (>= 400) to its canonical (priority_tier, reason) pair via _http_code_tier_and_reason."""
    tier, reason = _http_code_tier_and_reason(code)
    return (tier, reason) if reason is not None else None


def _ranked_reason_for_classification(classification: str) -> Optional[Tuple[int, str]]:
    cls = str(classification or "").strip().lower()
    if not cls:
        return None
    if cls in RATE_LIMITED_ERROR_CLASSIFICATIONS:
        return (0, "rate_limited")
    if cls in _TIER1_TRANSIENT_CLASSIFICATIONS:
        return (1, "transient_history_failure")
    if cls in AUTH_ERROR_CLASSIFICATIONS:
        return (2, "authentication_error")
    if cls in MALFORMED_ERROR_CLASSIFICATIONS:
        return (3, "malformed_provider_response")
    if cls in TRANSIENT_ERROR_CLASSIFICATIONS:
        return (4, "transient_history_failure")
    return None


def _text_explicit_outage_ranked(text: str) -> Optional[Tuple[int, str]]:
    normalized = str(text or "").strip().lower()
    if not normalized:
        return None
    candidates: list[Tuple[int, str]] = []
    code = _extract_http_code_from_text(normalized)
    if code is not None:
        code_ranked = _ranked_reason_for_http_code(code)
        if code_ranked is not None:
            candidates.append(code_ranked)
    if _has_affirmative_rate_limit_text(normalized):
        candidates.append((0, "rate_limited"))
    if _has_affirmative_timeout_text(normalized) or _has_affirmative_outage_token(normalized):
        candidates.append((1, "transient_history_failure"))
    if not candidates:
        return None
    return min(candidates, key=lambda item: item[0])


def _text_explicit_outage_reason(text: str) -> Optional[str]:
    ranked = _text_explicit_outage_ranked(text)
    return ranked[1] if ranked is not None else None


def _pick_ranked_reason(ranked_reasons: list[Tuple[int, str]]) -> Optional[Tuple[int, str]]:
    if not ranked_reasons:
        return None
    best = ranked_reasons[0]
    for cand in ranked_reasons[1:]:
        if cand[0] < best[0]:
            best = cand
            if best[0] == 0:
                break
    return best


def _safe_error_text(val: Any) -> Optional[str]:
    """Extract a bounded scalar preview without calling recursive str() on deep/cyclic containers."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str):
        stripped = val.strip()
        return stripped[:500] if stripped else None
    if isinstance(val, (int, float)):
        return str(val)
    return None


def _classification_for_winner(
    *,
    final_code: Optional[int],
    best_ranked: Optional[Tuple[int, str]],
    explicit_cls: Optional[str] = None,
    first_status: Optional[str] = None,
) -> Optional[str]:
    """Derive a canonical wire classification strictly consistent with the winning priority tier."""
    if best_ranked is None:
        if final_code is not None and final_code != 472:
            best_ranked = _ranked_reason_for_http_code(final_code)
    if best_ranked is None:
        return None
    tier, reason = best_ranked
    if tier == 0 or reason == "rate_limited" or final_code == 429 or first_status == "rate_limited":
        return "rate_limited"
    if tier == 1:
        if final_code == 408 or first_status in {"timeout", "timed_out"} or explicit_cls in {"timeout", "timed_out"}:
            return "timeout"
        if explicit_cls in _TIER1_TRANSIENT_CLASSIFICATIONS:
            return explicit_cls
        return "upstream_error"
    if tier == 2 or reason == "authentication_error":
        return "authentication_error"
    if tier == 3:
        if reason == "malformed_provider_response":
            return "malformed_response"
        return "upstream_error"
    if explicit_cls in _RESPONSE_ERROR_CLASSIFICATIONS:
        return explicit_cls
    return "upstream_error"


def _scan_structured_error_signals(
    details: Any,
    *,
    initial_inside_error: bool = False,
    ignore_plain_lifecycle_status: bool = False,
) -> Tuple[list[int], list[Tuple[int, str]], bool, Optional[str], Optional[str], Optional[str], bool]:
    """Single unified iterative scan returning error codes, ranked reasons, envelope trigger, text, status, explicit classification, and truncation."""
    nodes, truncated = _iter_structured_error_nodes(details, initial_inside_error=initial_inside_error)
    codes: list[int] = []
    ranked_reasons: list[Tuple[int, str]] = []
    has_envelope_error = False
    first_error_text: Optional[str] = None
    first_error_status: Optional[str] = None
    explicit_cls: Optional[str] = None
    explicit_cls_tier = 99

    def _consume_scalar_error_field(val: Any, *, treat_plain_text_as_envelope: bool) -> None:
        nonlocal has_envelope_error, first_error_text
        if isinstance(val, str):
            stripped = val.strip()
            if not stripped:
                return
            s_codes = _extract_http_codes_from_text(stripped)
            s_ranked = _text_explicit_outage_ranked(stripped)
            for sc in s_codes:
                codes.append(sc)
                if sc != 472:
                    has_envelope_error = True
            if s_ranked is not None:
                ranked_reasons.append(s_ranked)
                has_envelope_error = True
                if first_error_text is None:
                    first_error_text = stripped[:500]
            elif treat_plain_text_as_envelope:
                has_envelope_error = True
                if first_error_text is None:
                    first_error_text = stripped[:500]
            elif any(sc != 472 for sc in s_codes) and first_error_text is None:
                first_error_text = stripped[:500]
            return
        if isinstance(val, (int, float)) and not isinstance(val, bool):
            parsed_num = parse_error_http_code(val)
            if parsed_num is not None:
                codes.append(parsed_num)
                if parsed_num != 472:
                    has_envelope_error = True
                    num_ranked = _ranked_reason_for_http_code(parsed_num)
                    if num_ranked is not None:
                        ranked_reasons.append(num_ranked)
                    if first_error_text is None:
                        first_error_text = str(parsed_num)
            elif treat_plain_text_as_envelope and _has_nonempty_error_val(val):
                has_envelope_error = True
                preview = _safe_error_text(val)
                if first_error_text is None and preview:
                    first_error_text = preview

    for node, inside_err in nodes:
        if isinstance(node, (list, tuple)):
            for item in node:
                if isinstance(item, str) and item.strip():
                    item_codes = _extract_http_codes_from_text(item)
                    item_ranked = _text_explicit_outage_ranked(item)
                    for ic in item_codes:
                        codes.append(ic)
                        if ic != 472:
                            has_envelope_error = True
                    if item_ranked is not None:
                        ranked_reasons.append(item_ranked)
                        has_envelope_error = True
                    if inside_err:
                        has_envelope_error = True
                        if first_error_text is None:
                            first_error_text = item.strip()[:500]
                    elif (item_ranked is not None or any(ic != 472 for ic in item_codes)) and first_error_text is None:
                        first_error_text = item.strip()[:500]
                elif isinstance(item, (int, float)) and not isinstance(item, bool):
                    parsed_item = parse_error_http_code(item)
                    if parsed_item is not None:
                        codes.append(parsed_item)
                        if parsed_item != 472:
                            has_envelope_error = True
                            item_code_ranked = _ranked_reason_for_http_code(parsed_item)
                            if item_code_ranked is not None:
                                ranked_reasons.append(item_code_ranked)
                            if first_error_text is None:
                                first_error_text = str(parsed_item)
            continue

        if not isinstance(node, dict):
            continue

        node_codes: list[int] = []
        for code_key in _ERROR_CODE_KEYS:
            parsed = _parse_status_field_http_code(node.get(code_key))
            if parsed is None:
                continue
            node_codes.append(parsed)
            codes.append(parsed)
            if parsed != 472:
                has_envelope_error = True
                code_ranked = _ranked_reason_for_http_code(parsed)
                if code_ranked is not None:
                    ranked_reasons.append(code_ranked)

        raw_status = node.get("status")
        env_status = raw_status.strip().lower() if isinstance(raw_status, str) else ""
        node_has_472_only = (472 in node_codes) and not any(c != 472 for c in node_codes)
        is_plain_lifecycle_472 = (
            env_status in {"failed", "error"}
            and (ignore_plain_lifecycle_status or node_has_472_only)
        )
        if env_status in _RESPONSE_ERROR_STATUS_STRINGS and not is_plain_lifecycle_472:
            has_envelope_error = True
            if first_error_status is None:
                first_error_status = env_status
            if env_status == "rate_limited":
                ranked_reasons.append((0, "rate_limited"))
            elif env_status in {"timeout", "timed_out"}:
                ranked_reasons.append((1, "transient_history_failure"))
            else:
                ranked_reasons.append((4, "transient_history_failure"))

        classification = _safe_lower_str(node.get("classification"))
        cls_ranked = _ranked_reason_for_classification(classification)
        if cls_ranked is not None:
            has_envelope_error = True
            ranked_reasons.append(cls_ranked)
            if classification in _RESPONSE_ERROR_CLASSIFICATIONS and cls_ranked[0] < explicit_cls_tier:
                explicit_cls = classification
                explicit_cls_tier = cls_ranked[0]

        for err_key in ("error", "errors", "error_details"):
            val = node.get(err_key)
            if isinstance(val, (dict, list, tuple)):
                if err_key in {"error", "errors"} and _has_nonempty_error_val(val):
                    has_envelope_error = True
            elif val is not None and val is not False:
                _consume_scalar_error_field(val, treat_plain_text_as_envelope=(err_key in {"error", "errors", "error_details"}))

        last_error_val = node.get("last_error")
        if last_error_val is not None and not isinstance(last_error_val, (dict, list, tuple)):
            _consume_scalar_error_field(last_error_val, treat_plain_text_as_envelope=False)

        node_in_err_context = bool(
            inside_err
            or any(_has_nonempty_error_val(node.get(ek)) for ek in ("error", "errors", "last_error"))
            or (env_status in _RESPONSE_ERROR_STATUS_STRINGS and not is_plain_lifecycle_472)
            or cls_ranked is not None
        )

        for text_key in ("message", "detail"):
            raw_val = node.get(text_key)
            if isinstance(raw_val, str) and raw_val.strip():
                t_codes = _extract_http_codes_from_text(raw_val)
                t_ranked = _text_explicit_outage_ranked(raw_val)
                for tc in t_codes:
                    codes.append(tc)
                    if tc != 472:
                        has_envelope_error = True
                if t_ranked is not None:
                    ranked_reasons.append(t_ranked)
                    has_envelope_error = True
                if inside_err:
                    has_envelope_error = True
                    if first_error_text is None:
                        first_error_text = raw_val.strip()[:500]
                elif (t_ranked is not None or any(tc != 472 for tc in t_codes)) and first_error_text is None:
                    first_error_text = raw_val.strip()[:500]
            elif node_in_err_context and not isinstance(raw_val, (dict, list, tuple)) and _has_nonempty_error_val(raw_val):
                parsed_inner = parse_error_http_code(raw_val)
                if parsed_inner is not None:
                    codes.append(parsed_inner)
                    if parsed_inner != 472:
                        has_envelope_error = True
                        inner_code_ranked = _ranked_reason_for_http_code(parsed_inner)
                        if inner_code_ranked is not None:
                            ranked_reasons.append(inner_code_ranked)
                        if first_error_text is None:
                            first_error_text = str(parsed_inner)
                elif inside_err:
                    has_envelope_error = True
                    preview = _safe_error_text(raw_val)
                    if first_error_text is None and preview:
                        first_error_text = preview

        if first_error_text is None and env_status in _RESPONSE_ERROR_STATUS_STRINGS and not is_plain_lifecycle_472:
            first_error_text = env_status
        if first_error_text is None and classification in _RESPONSE_ERROR_CLASSIFICATIONS:
            first_error_text = classification

    return codes, ranked_reasons, has_envelope_error, first_error_text, first_error_status, explicit_cls, truncated


def extract_provider_http_code(
    details: Any,
    *,
    _depth: int = 0,
    _inside_error_context: bool = False,
) -> Optional[int]:
    """Extract the highest-priority HTTP error code (>= 400, preferring 429) via unified traversal."""
    codes, _reasons, _has_err, _text, _status, _explicit_cls, _truncated = _scan_structured_error_signals(
        details, initial_inside_error=_inside_error_context
    )
    return _pick_priority_http_code(codes)


def classify_provider_error_details(
    details: Any,
    *,
    _depth: int = 0,
    _inside_error_context: bool = False,
    ignore_plain_lifecycle_status: bool = False,
) -> Optional[str]:
    """Classify structured provider/queue error details into a canonical non-absence reason.

    Shared across queue response parsing, IBKR roll-segment classification, and IBKR history
    health via a single iterative traversal so explicit outages at any nesting depth are
    evaluated consistently BEFORE contract-identity absence or negative caching, WITHOUT
    mistaking benign status/count/config messages or HTTP 472 no-data for transient outages.
    """
    _codes, ranked_reasons, _has_err, _text, _status, _explicit_cls, truncated = _scan_structured_error_signals(
        details,
        initial_inside_error=_inside_error_context,
        ignore_plain_lifecycle_status=ignore_plain_lifecycle_status,
    )
    best = _pick_ranked_reason(ranked_reasons)
    if best is not None:
        return best[1]
    if truncated:
        return "transient_history_failure"
    return None


def _has_nonempty_error_val(val: Any, *, max_nodes: int = _STRUCTURED_SCAN_MAX_NODES) -> bool:
    """Iteratively test whether an error value contains any non-empty leaf without recursion."""
    if val is None or val is False:
        return False
    if isinstance(val, str):
        return bool(val.strip())
    if not isinstance(val, (list, tuple, set, dict)):
        return bool(val)
    visited: set[int] = set()
    stack: list[Any] = [val]
    steps = 0
    while stack:
        cur = stack.pop()
        if cur is None or cur is False:
            continue
        if isinstance(cur, str):
            if cur.strip():
                return True
            continue
        if not isinstance(cur, (list, tuple, set, dict)):
            if bool(cur):
                return True
            continue
        obj_id = id(cur)
        if obj_id in visited:
            continue
        steps += 1
        if steps > max_nodes:
            # Fail closed on oversized error structures.
            return True
        visited.add(obj_id)
        if isinstance(cur, dict):
            stack.extend(cur.values())
        else:
            stack.extend(cur)
    return False


def _merge_error_details(existing: Optional[Dict[str, Any]], incoming: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Merge two normalized error detail dicts while preserving highest-priority code/classification."""
    merged: Dict[str, Any] = dict(existing) if isinstance(existing, dict) else {}
    if not isinstance(incoming, dict) or not incoming:
        return merged

    old_codes, old_ranked, _o_err, _o_txt, old_status, old_explicit_cls, old_trunc = _scan_structured_error_signals(
        merged
    )
    new_codes, new_ranked, _n_err, _n_txt, new_status, new_explicit_cls, new_trunc = _scan_structured_error_signals(
        incoming
    )
    old_denied = details_deny_cache_write(merged)
    new_denied = details_deny_cache_write(incoming)

    for k, v in incoming.items():
        if v is None or v is False:
            if k == "cacheable" and v is False:
                merged["cacheable"] = False
            continue
        if k in {"status_code", "classification"}:
            continue
        if k == "error":
            if not merged.get("error"):
                preview = _safe_error_text(v)
                if preview:
                    merged["error"] = preview
            continue
        merged[k] = v

    all_codes = [*old_codes, *new_codes]
    best_code = _pick_priority_http_code(all_codes)
    if best_code is not None:
        merged["status_code"] = best_code

    all_ranked = [*old_ranked, *new_ranked]
    best_ranked = _pick_ranked_reason(all_ranked)
    if best_ranked is None and (old_trunc or new_trunc):
        best_ranked = (4, "transient_history_failure")

    explicit_candidates = []
    for cand_cls in (old_explicit_cls, new_explicit_cls):
        if cand_cls:
            r = _ranked_reason_for_classification(cand_cls)
            if r is not None:
                explicit_candidates.append((r[0], cand_cls))
    best_explicit_cls = min(explicit_candidates, key=lambda x: x[0])[1] if explicit_candidates else None
    merged_cls = _classification_for_winner(
        final_code=best_code,
        best_ranked=best_ranked,
        explicit_cls=best_explicit_cls,
        first_status=old_status or new_status,
    )
    if merged_cls is not None:
        merged["classification"] = merged_cls
    elif not merged.get("classification"):
        fallback_cls = _safe_lower_str(incoming.get("classification"))
        if fallback_cls:
            merged["classification"] = fallback_cls

    if old_denied or new_denied:
        merged["cache_write_policy"] = "deny"
        merged["cacheable"] = False
    return merged


def extract_response_error_envelope(
    body: Any,
    *,
    _depth: int = 0,
    inside_error_details: bool = False,
    ignore_plain_lifecycle_status: bool = False,
) -> Optional[Dict[str, Any]]:
    """Inspect a queue or provider JSON payload for error indicators and return normalized details.

    Uses the same unified iterative scan as ``extract_provider_http_code`` and
    ``classify_provider_error_details`` so all three agree on error presence, priority status
    code (429 > 5xx/408 > 401/403 > 404 > other >= 400; 472 is non-outage no-data), and
    canonical classification at any nesting depth while preserving benign status/count/config
    messages and empty error_details.
    """
    if not isinstance(body, dict) or not body:
        return None
    codes, ranked_reasons, has_err, first_text, first_status, explicit_cls, truncated = _scan_structured_error_signals(
        body,
        initial_inside_error=inside_error_details,
        ignore_plain_lifecycle_status=ignore_plain_lifecycle_status,
    )
    if not has_err and not truncated:
        return None

    extracted: Dict[str, Any] = {}
    final_code = _pick_priority_http_code(codes)
    if final_code is not None:
        extracted["status_code"] = final_code

    best_ranked = _pick_ranked_reason(ranked_reasons)
    if best_ranked is None and truncated:
        best_ranked = (4, "transient_history_failure")

    final_cls = _classification_for_winner(
        final_code=final_code,
        best_ranked=best_ranked,
        explicit_cls=explicit_cls,
        first_status=first_status,
    )
    if final_cls is not None:
        extracted["classification"] = final_cls
    else:
        extracted["classification"] = "upstream_error"

    if first_text:
        extracted["error"] = first_text[:500]
    elif best_ranked is not None:
        extracted["error"] = best_ranked[1]
    return extracted


_NON_DATA_ENVELOPE_KEYS = frozenset(
    {
        "error",
        "errors",
        "error_details",
        "last_error",
        "message",
        "detail",
        "header",
        "status",
        "status_code",
        "provider_status_code",
        "provider_status",
        "http_status",
        "http_status_code",
        "code",
        "classification",
        "cache_write_policy",
        "cacheable",
        "provider",
        "backend",
        "request_id",
    }
)


def _payload_has_positive_data(payload: Any) -> bool:
    """Return True when an unwrapped queue payload contains positive market or contract data."""
    if isinstance(payload, list):
        return len(payload) > 0
    if not isinstance(payload, dict):
        return False
    for key, val in payload.items():
        if key in _NON_DATA_ENVELOPE_KEYS or is_nested_metadata_key(key):
            continue
        if isinstance(val, list) and len(val) > 0:
            return True
        if key == "response" and isinstance(val, dict):
            if any(isinstance(col_val, list) and len(col_val) > 0 for col_val in val.values()):
                return True
    return False


def _extract_contract_row_error_envelope(
    unwrapped: Any,
    request_path: Optional[str],
) -> Optional[Dict[str, Any]]:
    """Extract and rank structured error signals from IBKR trsrv/tws contract rows only.

    Scoped strictly to IBKR contract discovery endpoints so ordinary price arrays
    (e.g., ThetaData ``response`` or IBKR history ``data``) are never scanned as error rows.
    """
    if not isinstance(unwrapped, dict) or not unwrapped:
        return None
    norm_path = str(request_path or "").strip().lstrip("/").lower()
    is_tws_contracts = norm_path.endswith("ibkr/tws/secdef/contracts")
    is_trsrv_futures = norm_path.endswith("ibkr/trsrv/futures")
    if not (is_tws_contracts or is_trsrv_futures):
        return None

    row_lists: list[list[Any]] = []
    if is_tws_contracts:
        contracts = unwrapped.get("contracts")
        if isinstance(contracts, list):
            row_lists.append(contracts)
    else:
        for key, val in unwrapped.items():
            if key in _NON_DATA_ENVELOPE_KEYS or is_nested_metadata_key(key):
                continue
            if isinstance(val, list):
                row_lists.append(val)

    merged_row_err: Optional[Dict[str, Any]] = None
    for rows in row_lists:
        for row in rows:
            if not isinstance(row, dict):
                continue
            row_code = extract_provider_http_code(row)
            row_reason = classify_provider_error_details(row)
            if (row_code is not None and row_code != 472) or row_reason is not None:
                row_env = extract_response_error_envelope(row)
                if isinstance(row_env, dict) and row_env:
                    merged_row_err = _merge_error_details(merged_row_err, row_env)
            if details_deny_cache_write(row):
                merged_row_err = _merge_error_details(
                    merged_row_err,
                    {
                        "classification": "upstream_error",
                        "cache_write_policy": "deny",
                        "cacheable": False,
                        "error": "non_cacheable_contract_row",
                    },
                )
    return merged_row_err


class QueueClient:
    """Queue-aware client for ThetaData requests.

    This client maintains local state about pending requests and provides
    methods to check queue status before submitting new requests.

    Key features:
    - Limits concurrent requests to MAX_CONCURRENT_REQUESTS (default 8)
    - Tracks all pending requests and their queue position
    - Idempotency via correlation IDs (no duplicate submissions)
    - Fast polling (10ms default) for responsive results
    """

    def __init__(
        self,
        base_url: str,
        api_key: str,
        api_key_header: str = "X-Downloader-Key",
        poll_interval: float = QUEUE_POLL_INTERVAL,
        timeout: float = QUEUE_TIMEOUT,
        max_concurrent: int = MAX_CONCURRENT_REQUESTS,
        client_id: Optional[str] = None,
    ) -> None:
        """Initialize the queue client.

        Args:
            base_url: Data Downloader base URL (e.g., http://localhost:8080 or https://<your-downloader-host>:8080)
            api_key: API key for Data Downloader
            api_key_header: Header name for API key
            poll_interval: Seconds between status polls (default 10ms)
            timeout: Max seconds to wait for result (0 = wait forever)
            max_concurrent: Max requests allowed in flight at once (default 8)
            client_id: Client identifier for round-robin fairness (e.g., strategy name)
        """
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.api_key_header = api_key_header
        self.poll_interval = poll_interval
        self.timeout = timeout
        self.max_concurrent = max_concurrent
        self.client_id = client_id
        # NOTE: requests.Session is not thread-safe. ThetaData backtests can execute multiple
        # concurrent downloader requests (e.g., chunked history fetches), so we must not share a
        # single Session across threads. Use thread-local sessions and a generation counter so we
        # can invalidate all sessions on recovery (network wedges, timeouts).
        self._session_local = threading.local()
        self._request_context = threading.local()
        self._session_generation = 0
        self._session_generation_lock = threading.Lock()
        self._last_session_reset_log = 0.0
        self._last_status_refresh_error: Optional[str] = None
        self._last_status_refresh_error_time = 0.0
        self._status_refresh_error_streak = 0

        # Semaphore to limit concurrent requests
        self._concurrency_semaphore = threading.Semaphore(max_concurrent)
        self._in_flight_count = 0
        self._in_flight_lock = threading.Lock()

        # Local tracking of pending requests
        self._pending_requests: Dict[str, QueuedRequestInfo] = {}  # correlation_id -> info
        self._request_id_to_correlation: Dict[str, str] = {}  # request_id -> correlation_id
        self._lock = threading.RLock()

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=max(10, self.max_concurrent),
            pool_maxsize=max(10, self.max_concurrent),
            max_retries=0,
        )
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        return session

    def _remaining_budget(self) -> Optional[float]:
        deadline = getattr(self._request_context, "deadline", None)
        if deadline is None:
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DownloaderQueueTimeout("Downloader request exceeded its total queue deadline")
        return remaining

    def _http_timeout(self, read_timeout: float) -> tuple[float, float]:
        remaining = self._remaining_budget()
        if remaining is None:
            return QUEUE_CONNECT_HTTP_TIMEOUT, read_timeout
        # Both phases fit inside the remaining transaction budget.
        return min(QUEUE_CONNECT_HTTP_TIMEOUT, remaining / 2), min(read_timeout, remaining / 2)

    def _sleep_with_budget(self, delay: float) -> None:
        remaining = self._remaining_budget()
        time.sleep(delay if remaining is None else min(delay, remaining))

    def _backoff_sleep(self, delay: float) -> None:
        """A retry wait (backoff, queue_full, transient error); counted in the run telemetry."""
        started = time.time()
        try:
            self._sleep_with_budget(delay)
        finally:
            try:
                from lumibot.tools import backtest_telemetry

                backtest_telemetry.record_wait("backoff", max(0.0, time.time() - started))
                backtest_telemetry.record_retry()
            except Exception:
                pass

    def _get_session(self) -> requests.Session:
        session = getattr(self._session_local, "session", None)
        generation = getattr(self._session_local, "generation", None)
        if session is None or generation != self._session_generation:
            self._session_local.session = self._build_session()
            self._session_local.generation = self._session_generation
        return self._session_local.session

    def _invalidate_sessions(self, reason: str) -> None:
        with self._session_generation_lock:
            self._session_generation += 1
        now = time.time()
        if now - self._last_session_reset_log > 30:
            logger.info("[DOWNLOADER][QUEUE] Reset HTTP sessions (reason=%s)", reason)
            self._last_session_reset_log = now

    def _build_correlation_id(
        self,
        method: str,
        path: str,
        query_params: Dict[str, Any],
    ) -> str:
        """Build a deterministic correlation ID for idempotency."""
        sorted_params = sorted(query_params.items())
        key_data = f"{method}:{path}:{json.dumps(sorted_params, sort_keys=True)}"
        return hashlib.sha256(key_data.encode()).hexdigest()[:32]

    def is_request_pending(self, correlation_id: str) -> bool:
        """Check if a request with this correlation ID is already pending.

        Args:
            correlation_id: The correlation ID to check

        Returns:
            True if request is pending/processing, False otherwise
        """
        with self._lock:
            info = self._pending_requests.get(correlation_id)
            if info is None:
                return False
            return info.status in ("pending", "processing")

    def get_request_info(self, correlation_id: str) -> Optional[QueuedRequestInfo]:
        """Get information about a request by correlation ID.

        Args:
            correlation_id: The correlation ID

        Returns:
            QueuedRequestInfo if found, None otherwise
        """
        with self._lock:
            return self._pending_requests.get(correlation_id)

    def get_pending_requests(self) -> List[QueuedRequestInfo]:
        """Get all currently pending requests.

        Returns:
            List of QueuedRequestInfo for pending/processing requests
        """
        with self._lock:
            return [
                info for info in self._pending_requests.values()
                if info.status in ("pending", "processing")
            ]

    def get_in_flight_count(self) -> int:
        """Get the number of requests currently in flight.

        Returns:
            Number of requests currently being processed (max is max_concurrent)
        """
        with self._in_flight_lock:
            return self._in_flight_count

    def get_queue_stats(self) -> Dict[str, Any]:
        """Get statistics about the local request tracking.

        Returns:
            Dictionary with local tracking stats including in-flight count
        """
        with self._lock:
            pending = [i for i in self._pending_requests.values() if i.status == "pending"]
            processing = [i for i in self._pending_requests.values() if i.status == "processing"]
            completed = [i for i in self._pending_requests.values() if i.status == "completed"]
            failed = [i for i in self._pending_requests.values() if i.status in ("failed", "dead")]

            return {
                "total_tracked": len(self._pending_requests),
                "pending": len(pending),
                "processing": len(processing),
                "completed": len(completed),
                "failed": len(failed),
                "in_flight": self.get_in_flight_count(),
                "max_concurrent": self.max_concurrent,
                "oldest_pending": min((i.created_at for i in pending), default=None),
            }

    def fetch_server_queue_stats(self) -> Dict[str, Any]:
        """Fetch queue statistics from the server.

        Returns:
            Server-side queue statistics
        """
        try:
            _record_telemetry("stats", "/queue/stats")
            resp = self._get_session().get(
                f"{self.base_url}/queue/stats",
                headers={self.api_key_header: self.api_key},
                timeout=(QUEUE_CONNECT_HTTP_TIMEOUT, QUEUE_STATUS_HTTP_TIMEOUT),
            )
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            logger.warning("Failed to fetch server queue stats: %s", exc)
            return {"error": str(exc)}

    def check_or_submit(
        self,
        method: str,
        path: str,
        query_params: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        correlation_id_override: Optional[str] = None,
    ) -> Tuple[str, str, bool]:
        """Check if request exists in queue, submit if not.

        This is the primary method to use - it checks if the request is already
        pending before submitting a new one (idempotency).

        Args:
            method: HTTP method
            path: API path
            query_params: Query parameters
            headers: Optional headers
            body: Optional body

        Returns:
            Tuple of (request_id, status, was_already_pending)
        """
        correlation_id = correlation_id_override or self._build_correlation_id(method, path, query_params)

        with self._lock:
            # Check if we already have this request tracked
            existing = self._pending_requests.get(correlation_id)
            if existing and existing.status in ("pending", "processing"):
                # Refresh status from server
                try:
                    self._refresh_status(existing.request_id)
                except DownloaderQueueStalled as exc:
                    # Show the reason in the backtest status, then stop: a queue that is not moving
                    # will not move faster for a resubmit.
                    try:  # pragma: no cover - UI plumbing
                        from lumibot.tools.thetadata_helper import update_download_status_queue_info

                        update_download_status_queue_info(
                            request_id=existing.request_id,
                            correlation_id=correlation_id,
                            last_error=str(exc),
                        )
                    except Exception:
                        pass
                    raise
                except DownloaderQueueRequestLost:
                    if method.upper() not in {"GET", "HEAD"}:
                        raise
                existing = self._pending_requests.get(correlation_id)
                if existing and existing.status in ("pending", "processing"):
                    logger.debug(
                        "Request already in queue: correlation=%s request_id=%s status=%s position=%s",
                        correlation_id,
                        existing.request_id,
                        existing.status,
                        existing.queue_position,
                    )
                    return existing.request_id, existing.status, True

        # Not in queue, submit new request
        request_id, status = self._submit_request(
            method=method,
            path=path,
            query_params=query_params,
            headers=headers,
            body=body,
            correlation_id=correlation_id,
        )

        return request_id, status, False

    @staticmethod
    def _compute_backoff_delay(
        attempt: int,
        base_delay: float,
        max_delay: float,
        jitter_pct: float,
        retry_after: Optional[Any] = None,
    ) -> float:
        """Compute exponential backoff delay with jitter and optional retry-after."""
        delay = min(max_delay, base_delay * (2 ** max(0, attempt - 1)))

        retry_after_s: Optional[float] = None
        if retry_after is not None:
            try:
                retry_after_s = float(retry_after)
            except Exception:
                retry_after_s = None

        if retry_after_s is not None and retry_after_s > delay:
            delay = retry_after_s

        if jitter_pct > 0:
            delay += delay * jitter_pct * random.random()

        return max(0.0, delay)

    def _submit_request(
        self,
        method: str,
        path: str,
        query_params: Dict[str, Any],
        headers: Optional[Dict[str, str]],
        body: Optional[bytes],
        correlation_id: str,
    ) -> Tuple[str, str]:
        """Submit a new request to the queue."""
        body_encoded = None
        if body:
            body_encoded = base64.b64encode(body).decode("ascii")

        submit_url = f"{self.base_url}/queue/submit"
        payload = {
            "method": method,
            "path": path,
            "query_params": query_params,
            "headers": headers or {},
            "body": body_encoded,
            "correlation_id": correlation_id,
            "client_id": self.client_id,
        }
        # Optional label a downloader can use to group or prioritize requests. Read at submit
        # time so a process can set it after import. Nothing is sent when it is unset or blank.
        request_class = (os.environ.get("DATADOWNLOADER_REQUEST_CLASS") or "").strip()
        if request_class:
            payload["request_class"] = request_class

        start_time = time.time()
        submit_budget = QUEUE_SUBMIT_MAX_WAIT if QUEUE_SUBMIT_MAX_WAIT > 0 else (self.timeout or 900.0)
        attempt = 0
        last_error: Optional[BaseException] = None

        while True:
            self._remaining_budget()
            attempt += 1
            elapsed = time.time() - start_time
            if elapsed >= submit_budget:
                raise TimeoutError(
                    f"Timed out submitting request to downloader after {elapsed:.1f}s (attempts={attempt})"
                ) from last_error

            try:
                _record_telemetry("submit", path, query_params=query_params)
                resp = self._get_session().post(
                    submit_url,
                    json=payload,
                    headers={self.api_key_header: self.api_key},
                    timeout=self._http_timeout(QUEUE_SUBMIT_HTTP_TIMEOUT),
                )
            except (
                requests_exceptions.ReadTimeout,
                requests_exceptions.ConnectTimeout,
                requests_exceptions.ConnectionError,
            ) as exc:
                last_error = exc
                if not getattr(self, "configured", True) and isinstance(exc, requests_exceptions.ConnectionError) \
                        and not isinstance(exc, requests_exceptions.ConnectTimeout):
                    raise DownloaderNotConfigured(
                        f"No Data Downloader answers at {self.base_url} and DATADOWNLOADER_BASE_URL is not set; "
                        f"this data route needs one ({path})."
                    ) from exc
                self._invalidate_sessions("submit network error")
                delay = self._compute_backoff_delay(
                    attempt=attempt,
                    base_delay=QUEUE_SUBMIT_BACKOFF_BASE,
                    max_delay=QUEUE_SUBMIT_BACKOFF_MAX,
                    jitter_pct=QUEUE_SUBMIT_BACKOFF_JITTER_PCT,
                )
                logger.info(
                    "[DOWNLOADER][QUEUE] Submit network timeout; retrying in %.2fs (attempt=%d): %s",
                    delay,
                    attempt,
                    exc,
                )
                self._backoff_sleep(delay)
                continue

            data: Optional[Dict[str, Any]] = None
            try:
                parsed = resp.json()
                if isinstance(parsed, dict):
                    data = parsed
            except Exception:
                data = None

            # Respect downloader "queue_full" backoff contract
            if data and data.get("error") == "queue_full":
                delay = self._compute_backoff_delay(
                    attempt=attempt,
                    base_delay=QUEUE_SUBMIT_BACKOFF_BASE,
                    max_delay=QUEUE_SUBMIT_BACKOFF_MAX,
                    jitter_pct=QUEUE_SUBMIT_BACKOFF_JITTER_PCT,
                    retry_after=data.get("retry_after") or resp.headers.get("Retry-After"),
                )
                logger.info(
                    "[DOWNLOADER][QUEUE] Downloader queue full; retrying submit in %.2fs (attempt=%d)",
                    delay,
                    attempt,
                )
                self._backoff_sleep(delay)
                continue

            try:
                resp.raise_for_status()
            except requests_exceptions.HTTPError as exc:
                last_error = exc
                status_code = getattr(resp, "status_code", None)
                should_retry = status_code in (408, 425, 429, 500, 502, 503, 504) or (
                    isinstance(status_code, int) and 500 <= status_code < 600
                )
                if not should_retry:
                    raise

                delay = self._compute_backoff_delay(
                    attempt=attempt,
                    base_delay=QUEUE_SUBMIT_BACKOFF_BASE,
                    max_delay=QUEUE_SUBMIT_BACKOFF_MAX,
                    jitter_pct=QUEUE_SUBMIT_BACKOFF_JITTER_PCT,
                    retry_after=resp.headers.get("Retry-After"),
                )
                logger.info(
                    "[DOWNLOADER][QUEUE] Submit transient HTTP %s; retrying in %.2fs (attempt=%d)",
                    status_code,
                    delay,
                    attempt,
                )
                self._backoff_sleep(delay)
                continue

            if not data:
                raise ValueError(f"Downloader submit response was not JSON: {resp.text[:200]}")

            request_id = data["request_id"]
            status = data["status"]
            queue_position = data.get("queue_position")
            break

        # Track locally
        with self._lock:
            info = QueuedRequestInfo(
                request_id=request_id,
                correlation_id=correlation_id,
                path=path,
                status=status,
                queue_position=queue_position,
            )
            self._pending_requests[correlation_id] = info
            self._request_id_to_correlation[request_id] = correlation_id

        try:
            params_json = json.dumps(query_params, sort_keys=True, default=str)
        except Exception:
            params_json = str(query_params)
        if len(params_json) > 500:
            params_json = params_json[:500] + "…"

        logger.info(
            "Submitted to queue: request_id=%s correlation=%s position=%s path=%s params=%s",
            request_id,
            correlation_id,
            queue_position,
            path,
            params_json,
        )
        # Best-effort: surface request_id into the progress UI so a "stall" is diagnosable.
        try:  # pragma: no cover - UI plumbing
            from lumibot.tools.thetadata_helper import update_download_status_queue_info

            update_download_status_queue_info(
                request_id=request_id,
                correlation_id=correlation_id,
                queue_status=status,
                queue_position=queue_position,
                submitted_at=time.time(),
            )
        except Exception:
            pass
        return request_id, status

    def _forget_lost_request(self, request_id: str) -> None:
        with self._lock:
            correlation_id = self._request_id_to_correlation.pop(request_id, None)
            if correlation_id:
                self._pending_requests.pop(correlation_id, None)

    def _refresh_status(self, request_id: str) -> Optional[QueuedRequestInfo]:
        """Refresh status of a request from the server."""
        try:
            _record_telemetry("status", f"/queue/status/{request_id}")
            resp = self._get_session().get(
                f"{self.base_url}/queue/status/{request_id}",
                headers={self.api_key_header: self.api_key},
                timeout=self._http_timeout(QUEUE_STATUS_HTTP_TIMEOUT),
            )
            if resp.status_code == 404:
                self._forget_lost_request(request_id)
                raise DownloaderQueueRequestLost(f"Downloader no longer has request {request_id}")

            resp.raise_for_status()
            data = resp.json()

            with self._lock:
                correlation_id = self._request_id_to_correlation.get(request_id)
                if correlation_id and correlation_id in self._pending_requests:
                    info = self._pending_requests[correlation_id]
                    info.status = data.get("status", info.status)
                    info.queue_position = data.get("queue_position")
                    info.estimated_wait = data.get("estimated_wait")
                    info.attempts = data.get("attempts", info.attempts)
                    current_poll_error = _safe_error_text(data.get("last_error"))
                    info.last_poll_error = current_poll_error
                    # Retain prior attempt text on info.error for heartbeat diagnostics only;
                    # classification always uses the current attempt's poll, response, and transport.
                    info.error = current_poll_error or info.error
                    raw_status_ed = data.get("error_details") if isinstance(data.get("error_details"), dict) else None
                    # Strip plain queue lifecycle status values before inspecting status payloads so
                    # a normal terminal 472 no-data job with {"status": "failed"} or {"error": "no data"}
                    # does not synthesize an upstream outage while explicit 429/5xx/auth outages and
                    # current-poll cache restrictions are preserved.
                    status_without_lifecycle = (
                        {
                            k: v
                            for k, v in data.items()
                            if not (
                                k == "status"
                                and isinstance(v, str)
                                and v.strip().lower() in {"pending", "processing", "completed", "failed", "error", "dead"}
                            )
                        }
                        if isinstance(data, dict)
                        else {}
                    )
                    status_code_found = (
                        extract_provider_http_code(status_without_lifecycle)
                        if status_without_lifecycle
                        else None
                    )
                    status_reason = (
                        classify_provider_error_details(
                            status_without_lifecycle, ignore_plain_lifecycle_status=True
                        )
                        if status_without_lifecycle
                        else None
                    )
                    st_policies, st_denied, st_trunc = (
                        details_cache_write_policies(status_without_lifecycle)
                        if status_without_lifecycle
                        else (set(), False, False)
                    )
                    st_explicit_no_data = (
                        details_has_explicit_no_data(status_without_lifecycle)
                        if status_without_lifecycle
                        else False
                    )
                    status_denied = bool(st_denied or st_trunc)
                    has_status_outage = bool(
                        (status_code_found is not None and status_code_found != 472)
                        or status_reason is not None
                    )
                    # Replace current-attempt poll state on every status refresh so a later attempt
                    # (clean HTTP 200, clean HTTP 472, or changed terminal error 401/503) never
                    # inherits a previous attempt's 429, auth error, or cache veto.
                    info.last_poll_cache_denied = status_denied
                    info.last_poll_negative_only = "negative_only" in st_policies
                    info.last_poll_explicit_no_data = st_explicit_no_data
                    if has_status_outage:
                        status_env = extract_response_error_envelope(
                            status_without_lifecycle, ignore_plain_lifecycle_status=True
                        )
                        incoming_ed = (
                            _merge_error_details(raw_status_ed, status_env)
                            if (raw_status_ed or status_env)
                            else None
                        )
                        info.last_poll_outage = dict(incoming_ed) if incoming_ed else None
                        info.error_details = dict(incoming_ed) if incoming_ed else None
                    else:
                        info.last_poll_outage = None
                        if status_denied:
                            info.error_details = {
                                "classification": "upstream_error",
                                "cache_write_policy": "deny",
                                "cacheable": False,
                            }
                        elif raw_status_ed:
                            info.error_details = dict(raw_status_ed)
                        else:
                            info.error_details = None
                    info.next_attempt_at = data.get("next_attempt_at")
                    info.last_checked = time.time()
                    # Best-effort: surface queue status into the progress UI.
                    try:  # pragma: no cover - UI plumbing
                        from lumibot.tools.thetadata_helper import update_download_status_queue_info

                        update_download_status_queue_info(
                            request_id=info.request_id,
                            correlation_id=info.correlation_id,
                            queue_status=info.status,
                            queue_position=info.queue_position,
                            estimated_wait=info.estimated_wait,
                            attempts=info.attempts,
                            last_error=info.error,
                            provider_wait=raw_status_ed,
                        )
                    except Exception:
                        pass
                    self._status_refresh_error_streak = 0
                    return info
            return None
        except DownloaderQueueRequestLost:
            raise
        except Exception as exc:
            self._last_status_refresh_error = str(exc)
            self._last_status_refresh_error_time = time.time()
            self._status_refresh_error_streak += 1
            if self._status_refresh_error_streak >= 3:
                self._invalidate_sessions("status refresh failures")
                self._status_refresh_error_streak = 0
            logger.debug("Failed to refresh status for %s: %s", request_id, exc)
            return None

    def get_result(self, request_id: str) -> Tuple[Optional[Any], int, str]:
        """Get the result of a request."""
        try:
            _record_telemetry("result", f"/queue/{request_id}/result")
            resp = self._get_session().get(
                f"{self.base_url}/queue/{request_id}/result",
                headers={self.api_key_header: self.api_key},
                timeout=self._http_timeout(QUEUE_RESULT_HTTP_TIMEOUT),
            )
            if resp.status_code == 404:
                self._forget_lost_request(request_id)
                raise DownloaderQueueRequestLost(f"Downloader no longer has result {request_id}")
            data = resp.json()
            status_code = resp.status_code

            def _record_result_error_details(
                body: Any,
                code: int,
                extracted_override: Optional[Dict[str, Any]] = None,
                *,
                replace_existing: bool = False,
            ) -> None:
                if not isinstance(body, dict):
                    return
                with self._lock:
                    correlation = self._request_id_to_correlation.get(request_id)
                    info = self._pending_requests.get(correlation) if correlation else None
                    if info is None:
                        return
                    merged_details = (
                        {}
                        if replace_existing
                        else (dict(info.error_details) if isinstance(info.error_details, dict) else {})
                    )
                    effective_env = (
                        extracted_override
                        if isinstance(extracted_override, dict) and extracted_override
                        else extract_response_error_envelope(
                            body, ignore_plain_lifecycle_status=(code == 472)
                        )
                    )
                    if isinstance(effective_env, dict) and effective_env:
                        merged_details = _merge_error_details(merged_details, effective_env)
                    else:
                        nested_details = body.get("error_details")
                        if isinstance(nested_details, dict) and nested_details:
                            nested_err = extract_response_error_envelope(
                                nested_details,
                                inside_error_details=True,
                                ignore_plain_lifecycle_status=(code == 472),
                            )
                            if nested_err:
                                merged_details = _merge_error_details(merged_details, nested_err)
                            else:
                                for nk, nv in nested_details.items():
                                    if nv is None or nv is False:
                                        continue
                                    if nk == "status_code":
                                        parsed_nk = _parse_status_field_http_code(nv)
                                        if parsed_nk is None:
                                            continue
                                        nv = parsed_nk
                                    if nk not in merged_details:
                                        merged_details[nk] = nv
                    inner_result = body.get("result")
                    if isinstance(inner_result, dict) and inner_result:
                        inner_env = extract_response_error_envelope(
                            inner_result, ignore_plain_lifecycle_status=(code == 472)
                        )
                        if inner_env:
                            merged_details = _merge_error_details(merged_details, inner_env)
                        row_env = _extract_contract_row_error_envelope(inner_result, info.path)
                        if row_env:
                            merged_details = _merge_error_details(merged_details, row_env)
                    if code >= 400 and code != 472:
                        merged_details = _merge_error_details(merged_details, {"status_code": int(code)})
                    err_val = (
                        (body.get("error") if _has_nonempty_error_val(body.get("error")) else None)
                        or (body.get("errors") if _has_nonempty_error_val(body.get("errors")) else None)
                        or body.get("message")
                        or body.get("detail")
                    )
                    err_preview = _safe_error_text(err_val)
                    if err_preview and not merged_details.get("error"):
                        merged_details["error"] = err_preview
                    if err_preview and not info.error:
                        info.error = err_preview
                    if merged_details:
                        info.error_details = merged_details

            if status_code == 200:
                poll_outage: Optional[Dict[str, Any]] = None
                poll_path: Optional[str] = None
                poll_denied = False
                poll_negative_only = False
                poll_explicit_no_data = False
                with self._lock:
                    corr = self._request_id_to_correlation.get(request_id)
                    pinfo = self._pending_requests.get(corr) if corr else None
                    if pinfo is not None:
                        poll_path = pinfo.path
                        if isinstance(pinfo.last_poll_outage, dict) and pinfo.last_poll_outage:
                            poll_outage = dict(pinfo.last_poll_outage)
                        poll_denied = bool(pinfo.last_poll_cache_denied)
                        poll_negative_only = bool(pinfo.last_poll_negative_only)
                        poll_explicit_no_data = bool(pinfo.last_poll_explicit_no_data)

                if isinstance(data, dict):
                    env_err = extract_response_error_envelope(data)
                    unwrapped = data.get("result")
                    inner_outage_env: Optional[Dict[str, Any]] = None
                    if isinstance(unwrapped, dict) and unwrapped:
                        inner_code = extract_provider_http_code(unwrapped)
                        inner_reason = classify_provider_error_details(unwrapped)
                        if (inner_code is not None and inner_code != 472) or inner_reason is not None:
                            inner_outage_env = extract_response_error_envelope(unwrapped)
                    row_outage_env = _extract_contract_row_error_envelope(unwrapped, poll_path)

                    if (
                        poll_outage is not None
                        or env_err is not None
                        or inner_outage_env is not None
                        or row_outage_env is not None
                    ):
                        combined_outage: Dict[str, Any] = {}
                        for layer in (poll_outage, env_err, inner_outage_env, row_outage_env):
                            if isinstance(layer, dict) and layer:
                                combined_outage = _merge_error_details(combined_outage, layer)
                        _record_result_error_details(
                            data,
                            status_code,
                            extracted_override=combined_outage,
                            replace_existing=True,
                        )
                        env_status = _safe_lower_str(data.get("status"))
                        return None, status_code, "dead" if env_status == "dead" else "failed"

                    wrapper_policies, wrapper_denied, wrapper_truncated = details_cache_write_policies(data)
                    wrapper_explicit_no_data = details_has_explicit_no_data(data)
                    inner_policies, inner_denied, inner_truncated = (
                        details_cache_write_policies(unwrapped)
                        if isinstance(unwrapped, dict)
                        else (set(), False, False)
                    )
                    inner_explicit_no_data = (
                        details_has_explicit_no_data(unwrapped)
                        if isinstance(unwrapped, dict)
                        else False
                    )
                    eff_denied = bool(
                        wrapper_denied or wrapper_truncated or inner_denied or inner_truncated or poll_denied
                    )
                    eff_negative_only = bool(
                        "negative_only" in wrapper_policies
                        or "negative_only" in inner_policies
                        or poll_negative_only
                    )
                    eff_explicit_no_data = bool(
                        wrapper_explicit_no_data or inner_explicit_no_data or poll_explicit_no_data
                    )
                    # NEVER inject cache policy keys into unwrapped price dictionaries (which
                    # would corrupt row/columnar partner decoders such as ThetaData). Reject
                    # denied responses and positive payloads carrying negative_only /
                    # explicit_no_data with a structured provider error instead.
                    if eff_denied or (
                        (eff_negative_only or eff_explicit_no_data)
                        and _payload_has_positive_data(unwrapped)
                    ):
                        _record_result_error_details(
                            data,
                            status_code,
                            extracted_override={
                                "classification": "upstream_error",
                                "cache_write_policy": "deny",
                                "cacheable": False,
                                "error": "non_cacheable_queue_response",
                            },
                            replace_existing=True,
                        )
                        return None, status_code, "failed"
                    return unwrapped, status_code, "completed"
                if poll_outage is not None:
                    _record_result_error_details({}, status_code, extracted_override=poll_outage, replace_existing=True)
                    return None, status_code, "failed"
                if poll_denied or ((poll_negative_only or poll_explicit_no_data) and _payload_has_positive_data(data)):
                    _record_result_error_details(
                        {},
                        status_code,
                        extracted_override={
                            "classification": "upstream_error",
                            "cache_write_policy": "deny",
                            "cacheable": False,
                            "error": "non_cacheable_queue_response",
                        },
                        replace_existing=True,
                    )
                    return None, status_code, "failed"
                return data, status_code, "completed"
            elif status_code == 202:
                return None, status_code, data.get("status", "processing")
            else:
                if status_code == 472:
                    # Preserve genuine plain HTTP 472 no-data (including nested lifecycle status
                    # markers paired with 472 and no stronger outage) while surfacing any
                    # conflicting 429/5xx/auth outage or cache denial from body, result, scoped
                    # IBKR contract rows, or the current terminal poll only (never stale earlier
                    # retry attempts, and never scanning ordinary market price arrays).
                    poll_ed: Optional[Dict[str, Any]] = None
                    poll_472_denied = False
                    poll_472_path: Optional[str] = None
                    with self._lock:
                        corr = self._request_id_to_correlation.get(request_id)
                        pinfo = self._pending_requests.get(corr) if corr else None
                        if pinfo is not None:
                            poll_472_path = pinfo.path
                            if isinstance(pinfo.last_poll_outage, dict) and pinfo.last_poll_outage:
                                poll_ed = dict(pinfo.last_poll_outage)
                            elif isinstance(pinfo.error_details, dict) and pinfo.error_details:
                                poll_ed = dict(pinfo.error_details)
                            poll_472_denied = bool(pinfo.last_poll_cache_denied)
                    body_dict = data if isinstance(data, dict) else {}
                    body_code = extract_provider_http_code(body_dict)
                    body_reason = classify_provider_error_details(
                        body_dict, ignore_plain_lifecycle_status=True
                    )
                    body_denied = details_deny_cache_write(body_dict)
                    inner_472 = body_dict.get("result") if isinstance(body_dict.get("result"), dict) else None
                    inner_code = extract_provider_http_code(inner_472) if inner_472 else None
                    inner_reason = (
                        classify_provider_error_details(inner_472, ignore_plain_lifecycle_status=True)
                        if inner_472
                        else None
                    )
                    inner_denied = details_deny_cache_write(inner_472) if inner_472 else False
                    row_472_env = _extract_contract_row_error_envelope(inner_472, poll_472_path)
                    prior_code = extract_provider_http_code(poll_ed) if poll_ed else None
                    prior_reason = (
                        classify_provider_error_details(poll_ed, ignore_plain_lifecycle_status=True)
                        if poll_ed
                        else None
                    )
                    prior_denied = bool(poll_472_denied or (details_deny_cache_write(poll_ed) if poll_ed else False))
                    has_higher_outage = bool(
                        (body_code is not None and body_code != 472)
                        or body_reason is not None
                        or body_denied
                        or (inner_code is not None and inner_code != 472)
                        or inner_reason is not None
                        or inner_denied
                        or row_472_env is not None
                        or (prior_code is not None and prior_code != 472)
                        or prior_reason is not None
                        or prior_denied
                    )
                    if has_higher_outage:
                        _record_result_error_details(data, status_code)
                        error_body = dict(data) if isinstance(data, dict) else {}
                        return error_body, status_code, data.get("status", "unknown") if isinstance(data, dict) else "unknown"
                    return None, status_code, data.get("status", "unknown") if isinstance(data, dict) else "unknown"
                _record_result_error_details(data, status_code)
                if status_code == 500:
                    return None, status_code, "dead"
                error_body = data if isinstance(data, dict) else None
                return error_body, status_code, data.get("status", "unknown") if isinstance(data, dict) else "unknown"
        except DownloaderQueueRequestLost:
            raise
        except Exception as exc:
            logger.warning("Failed to get result for %s: %s", request_id, exc)
            return None, 0, "error"

    @staticmethod
    def _build_queue_error_details(
        info: Optional[QueuedRequestInfo],
        *,
        status_code: Optional[int] = None,
        default_classification: str = "upstream_error",
    ) -> Dict[str, Any]:
        details: Dict[str, Any] = (
            dict(info.error_details) if info is not None and isinstance(info.error_details, dict) else {}
        )
        if status_code is not None and status_code >= 400 and status_code != 472:
            details = _merge_error_details(details, {"status_code": int(status_code)})
        if info is not None and info.last_poll_error and not details.get("error"):
            preview = _safe_error_text(info.last_poll_error)
            if preview:
                details["error"] = preview
        if not details.get("classification"):
            best_code = extract_provider_http_code(details)
            _codes, ranked, _he, _ft, _fs, explicit_cls, _trunc = _scan_structured_error_signals(details)
            best_cls = _classification_for_winner(
                final_code=best_code,
                best_ranked=_pick_ranked_reason(ranked),
                explicit_cls=explicit_cls,
            )
            details["classification"] = best_cls or default_classification
        return details

    def _cancel_request_best_effort(self, request_id: str, *, reason: str) -> None:
        """Mark the request dead locally and ask the downloader to cancel it server-side.

        Best-effort only: short timeout, never raises, so an unreachable downloader
        cannot mask DownloaderQueueStalled or DownloaderQueueTimeout.
        """
        with self._lock:
            correlation = self._request_id_to_correlation.get(request_id)
            if correlation and correlation in self._pending_requests:
                self._pending_requests[correlation].status = "dead"
        try:
            self._get_session().post(
                f"{self.base_url}/queue/{request_id}/cancel",
                json={"reason": reason},
                headers={self.api_key_header: self.api_key},
                timeout=(min(2.0, QUEUE_CONNECT_HTTP_TIMEOUT), 2.0),
            )
        except Exception as exc:
            logger.debug(
                "[DOWNLOADER][QUEUE] Best-effort cancel failed for request_id=%s (reason=%s): %s",
                request_id,
                reason,
                exc,
            )

    def wait_for_result(
        self,
        request_id: str,
        timeout: Optional[float] = None,
        poll_interval: Optional[float] = None,
    ) -> Tuple[Optional[Any], int]:
        """Wait for a request to complete.

        Polls the queue for status updates and returns when complete.

        Args:
            request_id: The request ID
            timeout: Max seconds to wait (0 = wait forever)
            poll_interval: Seconds between polls

        Returns:
            Tuple of (result_data, status_code)
        """
        timeout = timeout if timeout is not None else self.timeout
        poll_interval = poll_interval if poll_interval is not None else self.poll_interval
        start_time = time.time()
        last_log_time = 0
        last_position = None
        last_status = None
        last_info_time = 0.0
        missing_info_streak = 0
        terminal_result_error_streak = 0
        # Stall watch: the queue position last seen falling, and since when it has not moved.
        stall_position = None
        stall_since = start_time

        while True:
            try:
                self._remaining_budget()
            except DownloaderQueueTimeout as exc:
                with self._lock:
                    correlation = self._request_id_to_correlation.get(request_id)
                    info = self._pending_requests.get(correlation) if correlation else None
                self._cancel_request_best_effort(request_id, reason="client_deadline")
                raise DownloaderQueueTimeout(str(exc), provider_details=info.error_details if info else None) from None
            elapsed = time.time() - start_time

            # Check timeout (0 = wait forever)
            if timeout > 0 and elapsed > timeout:
                info = self._refresh_status(request_id)
                if info:
                    last_status = info.status
                    last_position = info.queue_position
                    last_error = info.error
                    last_attempts = info.attempts
                    last_estimated_wait = info.estimated_wait
                else:
                    last_error = None
                    last_attempts = None
                    last_estimated_wait = None

                self._cancel_request_best_effort(request_id, reason="client_timeout")
                raise DownloaderQueueTimeout(
                    "Timed out waiting for %s after %.1fs (status=%s position=%s attempts=%s est_wait=%s error=%s)"
                    % (
                        request_id,
                        elapsed,
                        last_status,
                        last_position,
                        last_attempts,
                        last_estimated_wait,
                        last_error,
                    ),
                    provider_details=info.error_details if info else None,
                )

            # Refresh status
            info = self._refresh_status(request_id)

            if info:
                missing_info_streak = 0
                status = info.status
                position = info.queue_position
                last_status = status

                provider_details = info.error_details if isinstance(info.error_details, dict) else {}
                waiting_unstarted = (
                    status == "pending"
                    and not int(info.attempts or 0)
                    and position is not None
                    and provider_details.get("classification") != "rate_limited"
                )
                if not waiting_unstarted or stall_position is None or position < stall_position:
                    stall_position = position if waiting_unstarted else None
                    stall_since = time.time()
                elif QUEUE_STALL_SECONDS > 0 and time.time() - stall_since >= QUEUE_STALL_SECONDS:
                    minutes = int(round((time.time() - stall_since) / 60.0))
                    self._cancel_request_best_effort(request_id, reason="client_queue_stalled")
                    raise DownloaderQueueStalled(
                        "The data request waited %d minutes at queue position %s and the queue did not "
                        "move, so it was stopped instead of waiting longer (request %s, %s). The data "
                        "provider's queue is stuck right now: try again later, use a shorter window, or "
                        "use another data source." % (minutes, position, request_id, info.path)
                    )

                # Emit a low-rate heartbeat at INFO so "no logs for an hour" is diagnosable in prod.
                if elapsed >= 10 and time.time() - last_info_time > 30:
                    logger.info(
                        "[DOWNLOADER][QUEUE] Still waiting: request_id=%s status=%s position=%s attempts=%s est_wait=%.1fs elapsed=%.1fs",
                        request_id,
                        status,
                        position,
                        info.attempts,
                        info.estimated_wait or 0,
                        elapsed,
                    )
                    last_info_time = time.time()

                # Log position changes or periodic updates
                if position != last_position or time.time() - last_log_time > 10:
                    logger.debug(
                        "Queue status: request=%s status=%s position=%s wait=%.1fs elapsed=%.1fs",
                        request_id,
                        status,
                        position,
                        info.estimated_wait or 0,
                        elapsed,
                    )
                    last_position = position
                    last_log_time = time.time()

                # Check terminal states
                if status in ("completed", "failed"):
                    # IBKR may leave result endpoint in 202 for failed history jobs while status
                    # already reports a terminal server-side error. Fast-fail these explicit
                    # no-data failures to avoid multi-minute dead loops.
                    if status == "failed":
                        # Only inspect the CURRENT terminal poll's error text (never stale errors
                        # from earlier retry attempts) so a recovered 472 or changed terminal error
                        # is not hijacked by an earlier attempt's 401/403 or chart-unavailable text.
                        err_text = str(info.last_poll_error or "").lower()
                        terminal_auth_error = (
                            ("401" in err_text or "403" in err_text)
                            and any(
                                marker in err_text
                                for marker in (
                                    "auth",
                                    "credential",
                                    "forbidden",
                                    "session invalid",
                                    "unauthorized",
                                )
                            )
                        )
                        if terminal_auth_error:
                            with self._lock:
                                if info.correlation_id in self._pending_requests:
                                    self._pending_requests[info.correlation_id].status = "dead"
                            auth_code = 401 if "401" in err_text else (403 if "403" in err_text else None)
                            err = RuntimeError(
                                f"Request {request_id} terminal authentication failure: {info.last_poll_error}"
                            )
                            err.provider_details = self._build_queue_error_details(
                                info,
                                status_code=auth_code,
                                default_classification="authentication_error",
                            )
                            raise err
                        if (
                            "ibkr/iserver/marketdata/history" in str(info.path or "")
                            and "chart data unavailable" in err_text
                            and int(info.attempts or 0) >= 3
                        ):
                            with self._lock:
                                if info.correlation_id in self._pending_requests:
                                    self._pending_requests[info.correlation_id].status = "dead"
                            err = Exception(f"Request {request_id} permanently failed: {info.last_poll_error}")
                            if isinstance(info.error_details, dict) or info.last_poll_error:
                                err.provider_details = self._build_queue_error_details(
                                    info, default_classification="upstream_error"
                                )
                            raise err

                    # IMPORTANT: The downloader may surface "no data" (ThetaData 472) or other
                    # non-200 terminal outcomes as status=failed. We must treat those as terminal
                    # once the result endpoint is available, otherwise callers can stall until a timeout
                    # and never record a cache placeholder (breaking the warm-cache invariant).
                    result, status_code, result_state = self.get_result(request_id)
                    if status_code == 202:
                        terminal_result_error_streak = 0
                        # Result not ready yet; keep polling.
                        pass
                    elif status_code == 0:
                        terminal_result_error_streak += 1
                        logger.warning(
                            "[DOWNLOADER][QUEUE] Failed to fetch terminal result: request_id=%s status=%s streak=%d error=%s",
                            request_id,
                            status,
                            terminal_result_error_streak,
                            info.error,
                        )
                        if terminal_result_error_streak >= 3:
                            self._invalidate_sessions("terminal result fetch failures")
                            raise TimeoutError(
                                f"Failed to fetch terminal result for {request_id} after {terminal_result_error_streak} attempts"
                            )
                    elif (
                        status_code != 472
                        and (
                            result_state == "dead"
                            or status_code == 500
                            or (status_code == 200 and (status == "failed" or result_state == "failed"))
                        )
                    ):
                        terminal_result_error_streak = 0
                        with self._lock:
                            if info.correlation_id in self._pending_requests:
                                self._pending_requests[info.correlation_id].status = "dead"
                        err_details = self._build_queue_error_details(
                            info,
                            status_code=status_code if status_code and status_code >= 400 else None,
                            default_classification="upstream_error",
                        )
                        err_summary = (
                            _safe_error_text(err_details.get("error"))
                            or info.last_poll_error
                            or _safe_error_text(err_details.get("classification"))
                            or "failed"
                        )
                        err = RuntimeError(f"Request {request_id} permanently failed: {err_summary}")
                        err.provider_details = err_details
                        raise err
                    else:
                        terminal_result_error_streak = 0
                        elapsed = time.time() - start_time
                        result_size = len(result) if isinstance(result, (list, dict)) else 0
                        logger.info(
                            "[DOWNLOADER][QUEUE] Received result: request_id=%s status=%s elapsed=%.1fs status_code=%d size=%d",
                            request_id,
                            status,
                            elapsed,
                            status_code,
                            result_size,
                        )
                        if status_code >= 400 and isinstance(info.error_details, dict) and (
                            status_code != 472 or result is not None
                        ):
                            enriched = dict(result) if isinstance(result, dict) else {}
                            if not isinstance(enriched.get("error_details"), dict):
                                enriched["error_details"] = dict(info.error_details)
                            else:
                                enriched["error_details"] = _merge_error_details(
                                    info.error_details, enriched["error_details"]
                                )
                            if info.last_poll_error and not enriched.get("error"):
                                enriched["error"] = info.last_poll_error
                            result = enriched
                        with self._lock:
                            if info.correlation_id in self._pending_requests:
                                self._pending_requests[info.correlation_id].status = status
                                self._pending_requests[info.correlation_id].result = result
                                self._pending_requests[info.correlation_id].result_status_code = status_code
                        return result, status_code

                elif status == "dead":
                    terminal_result_error_streak = 0
                    with self._lock:
                        if info.correlation_id in self._pending_requests:
                            self._pending_requests[info.correlation_id].status = "dead"
                    err_details = self._build_queue_error_details(
                        info, default_classification="dead_job"
                    )
                    err_summary = (
                        _safe_error_text(err_details.get("error"))
                        or info.last_poll_error
                        or _safe_error_text(err_details.get("classification"))
                        or "dead"
                    )
                    err = RuntimeError(f"Request {request_id} permanently failed: {err_summary}")
                    err.provider_details = err_details
                    raise err
            else:
                terminal_result_error_streak = 0
                # If we lose connectivity to the downloader status endpoint, waiting can look like a
                # "silent stall". Emit a low-rate heartbeat and opportunistically reset sessions so
                # the request can recover without user intervention.
                missing_info_streak += 1
                if elapsed >= 10 and time.time() - last_info_time > 30:
                    logger.info(
                        "[DOWNLOADER][QUEUE] Still waiting: request_id=%s (status refresh failing, streak=%d, last_error=%s) elapsed=%.1fs",
                        request_id,
                        missing_info_streak,
                        self._last_status_refresh_error,
                        elapsed,
                    )
                    last_info_time = time.time()

            # Still pending/processing, wait before next poll
            self._sleep_with_budget(poll_interval)

    def execute_request(
        self,
        method: str,
        path: str,
        query_params: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
        max_timeout_attempts: Optional[int] = None,
    ) -> Tuple[Optional[Any], int]:
        """Execute with one deadline covering slot, submission, polling and retry waits.

        Normal calls allow three configured attempt windows. Best-effort calls
        with a finite attempt cap use exactly that many windows. The deadline
        never resets on resubmission and is isolated between calling threads.
        """
        attempt_timeout = timeout if timeout is not None and timeout > 0 else (self.timeout or 900.0)
        budget = attempt_timeout * (max(1, int(max_timeout_attempts)) if max_timeout_attempts is not None else 3)
        previous = getattr(self._request_context, "deadline", None)
        deadline = time.monotonic() + budget
        self._request_context.deadline = min(previous, deadline) if previous is not None else deadline
        try:
            return self._execute_request(method, path, query_params, headers, body, timeout, max_timeout_attempts)
        finally:
            self._request_context.deadline = previous

    def _execute_request(
        self,
        method: str,
        path: str,
        query_params: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
        max_timeout_attempts: Optional[int] = None,
    ) -> Tuple[Optional[Any], int]:
        """Submit a request and wait for result.

        This is the main method - it handles:
        1. Limiting to max_concurrent requests in flight (default 8)
        2. Idempotency (checking if request already in queue)
        3. Waiting for result with fast polling

        Args:
            method: HTTP method
            path: API path
            query_params: Query parameters
            headers: Optional headers
            body: Optional body
            timeout: Max seconds to wait
            max_timeout_attempts: Optional cap on per-attempt timeouts. The default keeps the
                normal self-healing retry behavior. Best-effort callers may set a finite cap.

        Returns:
            Tuple of (result_data, status_code)
        """
        # Acquire semaphore - this blocks if we already have max_concurrent in flight.
        #
        # Production backtests can appear to "go silent" when the concurrency gate blocks (e.g.,
        # if other in-flight requests are wedged). Use a timed acquire so we can emit a low-rate
        # heartbeat at INFO and avoid silent stalls.
        start_wait = time.monotonic()
        last_wait_log = 0.0
        while True:
            self._remaining_budget()
            if self._concurrency_semaphore.acquire(timeout=1.0):
                break
            waited = time.monotonic() - start_wait
            if max_timeout_attempts is not None and timeout and timeout > 0 and waited >= timeout:
                raise TimeoutError(
                    f"Timed out waiting {waited:.1f}s for a downloader request slot"
                )
            if waited >= 10 and (time.monotonic() - last_wait_log) > 30:
                with self._in_flight_lock:
                    current = self._in_flight_count
                logger.info(
                    "[DOWNLOADER][QUEUE] Waiting for request slot (in_flight=%d/%d) waited=%.1fs path=%s",
                    current,
                    self.max_concurrent,
                    waited,
                    path,
                )
                last_wait_log = time.monotonic()
        with self._in_flight_lock:
            self._in_flight_count += 1
            in_flight = self._in_flight_count

        logger.debug("Acquired request slot (%d/%d in flight)", in_flight, self.max_concurrent)

        try:
            # Self-healing retry loop:
            # - Never "go silent" when downloader status polling fails.
            # - Recover from wedged requests via timeouts/session resets/resubmits.
            # - Do not fail-fast: keep retrying with backoff and session resets. Backtest
            #   wall-clock enforcement belongs to the outer orchestrator (ECS/task timeouts).
            base_correlation_id = self._build_correlation_id(method, path, query_params)

            # Choose a finite per-attempt timeout even if the caller requests "forever" waits.
            if timeout is not None and timeout > 0:
                attempt_timeout = timeout
            elif self.timeout and self.timeout > 0:
                attempt_timeout = self.timeout
            else:
                attempt_timeout = 900.0

            timeout_count = 0
            correlation_override: Optional[str] = None

            while True:
                self._remaining_budget()
                request_id, status, was_pending = self.check_or_submit(
                    method=method,
                    path=path,
                    query_params=query_params,
                    headers=headers,
                    body=body,
                    correlation_id_override=correlation_override,
                )

                if was_pending:
                    logger.debug("Request already in queue, waiting for existing: %s", request_id)

                try:
                    remaining = self._remaining_budget()
                    return self.wait_for_result(request_id=request_id,
                                                timeout=min(attempt_timeout, remaining) if remaining is not None else attempt_timeout)
                except DownloaderQueueRequestLost:
                    if method.upper() not in {"GET", "HEAD"}:
                        raise
                    # A replacement may lose its local queue. Reissue the same
                    # idempotent read without spending an entire attempt timeout.
                    # Transient failures and provider waits do not enter this path.
                    correlation_override = None
                    self._backoff_sleep(1.0)
                except TimeoutError as exc:
                    try:
                        self._remaining_budget()
                    except DownloaderQueueTimeout:
                        raise exc
                    timeout_count += 1
                    provider_details = getattr(exc, "provider_details", None)
                    provider_wait = (isinstance(provider_details, dict)
                                     and provider_details.get("classification") == "rate_limited")
                    if not provider_wait:
                        self._invalidate_sessions("wait timeout")

                    # Best-effort: surface the failure into the backtest status payload so the UI
                    # can show what we're stuck on.
                    try:  # pragma: no cover - UI plumbing
                        from lumibot.tools.thetadata_helper import update_download_status_queue_info

                        update_download_status_queue_info(
                            request_id=request_id,
                            correlation_id=correlation_override or base_correlation_id,
                            last_error=str(exc),
                        )
                    except Exception:
                        pass

                    if (
                        max_timeout_attempts is not None
                        and timeout_count >= max(1, int(max_timeout_attempts))
                    ):
                        raise

                    # First few timeouts: keep waiting on the same logical request (idempotent).
                    # After repeated timeouts, force a resubmit with a new correlation id so we can
                    # recover from a wedged downloader queue entry.
                    if timeout_count >= 3 and not provider_wait:
                        correlation_override = (
                            f"{base_correlation_id}-retry-{timeout_count}-{int(time.time())}"
                        )
                        logger.warning(
                            "[DOWNLOADER][QUEUE] Request %s timed out repeatedly; forcing resubmit (attempt=%d)",
                            request_id,
                            timeout_count,
                        )
                    else:
                        correlation_override = None

                    delay = self._compute_backoff_delay(
                        attempt=timeout_count,
                        base_delay=1.0,
                        max_delay=30.0,
                        jitter_pct=0.2,
                    )
                    self._backoff_sleep(delay)
        finally:
            # Release semaphore when done (success or failure)
            with self._in_flight_lock:
                self._in_flight_count -= 1
            self._concurrency_semaphore.release()

    def cleanup_completed(self, max_age_seconds: float = 3600) -> int:
        """Remove old completed requests from local tracking.

        Args:
            max_age_seconds: Remove completed requests older than this

        Returns:
            Number of requests removed
        """
        cutoff = time.time() - max_age_seconds
        removed = 0

        with self._lock:
            to_remove = [
                cid for cid, info in self._pending_requests.items()
                if info.status in ("completed", "dead") and info.last_checked < cutoff
            ]
            for cid in to_remove:
                info = self._pending_requests.pop(cid, None)
                if info:
                    self._request_id_to_correlation.pop(info.request_id, None)
                    removed += 1

        if removed:
            logger.debug("Cleaned up %d old completed requests", removed)
        return removed


# Global client instance
_queue_client: Optional[QueueClient] = None
_client_lock = threading.Lock()


def _get_default_client_id() -> Optional[str]:
    """Get default client_id from environment or script name.

    Priority:
    1. THETADATA_QUEUE_CLIENT_ID env var
    2. Script filename (without path/extension) from sys.argv[0]
    """
    import sys

    # First try environment variable
    env_client_id = os.environ.get("THETADATA_QUEUE_CLIENT_ID")
    if env_client_id:
        return env_client_id

    # Fall back to script name
    try:
        if sys.argv and sys.argv[0]:
            script_path = sys.argv[0]
            # Extract just the filename without path and extension
            script_name = os.path.basename(script_path)
            if script_name.endswith(".py"):
                script_name = script_name[:-3]
            if script_name:
                return script_name
    except Exception:
        pass

    return None


def get_queue_client(client_id: Optional[str] = None) -> QueueClient:
    """Get or create the global queue client.

    Queue mode is ALWAYS enabled - this is the only way to connect to ThetaData.

    Args:
        client_id: Optional client identifier for round-robin fairness.
                   If provided, updates the client_id on the existing client.
                   Auto-detected from script name if not provided.
    """
    global _queue_client

    with _client_lock:
        if _queue_client is None:
            base_url = os.environ.get("DATADOWNLOADER_BASE_URL", "http://127.0.0.1:8080")
            base_url = _normalize_downloader_base_url(base_url)
            api_key = os.environ.get("DATADOWNLOADER_API_KEY", "")
            api_key_header = os.environ.get("DATADOWNLOADER_API_KEY_HEADER", "X-Downloader-Key")
            effective_client_id = client_id or _get_default_client_id()

            _queue_client = QueueClient(
                base_url=base_url,
                api_key=api_key,
                api_key_header=api_key_header,
                client_id=effective_client_id,
            )
            # Only an explicitly configured downloader is worth retrying through outages.
            _queue_client.configured = bool(os.environ.get("DATADOWNLOADER_BASE_URL", "").strip())
            base_url_log = _redact_downloader_base_url_for_logs(base_url)
            logger.info(
                "Queue client initialized: base_url=%s poll_interval=%.3fs timeout=%.1fs client_id=%s",
                base_url_log,
                _queue_client.poll_interval,
                _queue_client.timeout,
                _queue_client.client_id,
            )
        elif client_id is not None:
            # Update client_id on existing client
            _queue_client.client_id = client_id

    return _queue_client


def set_queue_client_id(client_id: str) -> None:
    """Set the client_id for round-robin fairness.

    Call this before making requests to identify which strategy/backtest
    the requests belong to. This enables fair scheduling across multiple
    concurrent backtests.

    Args:
        client_id: Client identifier (e.g., strategy name)
    """
    client = get_queue_client()
    client.client_id = client_id
    logger.info("Queue client_id set to: %s", client_id)


def is_queue_enabled() -> bool:
    """Check if queue mode is enabled.

    Always returns True - queue mode is the ONLY way to connect to ThetaData.
    This function is kept for backward compatibility but the answer is always True.
    """
    return True


def _telemetry_scope_for_path(path: str) -> tuple[str | None, str | None]:
    """Source and asset class for a downloader path, for the run telemetry only."""
    parts = [part for part in str(path or "").split("/") if part]
    if parts and parts[0] == "ibkr":
        return "ibkr", None  # the IBKR helper sets the asset class in its scope
    if parts and parts[0] in {"v2", "v3"}:
        kind = parts[1] if len(parts) > 1 else None
        return "thetadata", kind if kind in {"option", "stock", "index"} else None
    return "downloader", None


def _result_rows(result: Any) -> int | None:
    if isinstance(result, list):
        return len(result)
    if isinstance(result, dict):
        for name in ("data", "response"):
            value = result.get(name)
            if isinstance(value, list):
                return len(value)
    return None


def queue_request(
    url: str,
    querystring: Optional[Dict[str, Any]],
    headers: Optional[Dict[str, str]] = None,
    timeout: Optional[float] = None,
    max_timeout_attempts: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """Submit a request via queue and wait for result.

    This is the ONLY way to make ThetaData requests. It handles:
    - Idempotency automatically (same request in queue waits for existing one)
    - Exponential backoff and retries for transient errors
    - Permanent error detection (moves to DLQ, raises exception)

    Args:
        url: Full URL (e.g., http://localhost:8080/v3/stock/history/ohlc)
        querystring: Query parameters
        headers: Optional headers
        timeout: Max seconds to wait (0 = wait forever)
        max_timeout_attempts: Optional cap on per-attempt timeouts. Omit for normal
            self-healing retries.

    Returns:
        Response data if request completed successfully
        None if no data (status 472)

    Raises:
        TimeoutError if timeout exceeded
        Exception if request permanently failed (moved to DLQ)
    """
    client = get_queue_client()

    # Extract path from URL
    from urllib.parse import parse_qsl, urlparse
    parsed = urlparse(url)
    path = parsed.path.lstrip("/")
    url_query_params = dict(parse_qsl(parsed.query, keep_blank_values=True))
    merged_query_params: Dict[str, Any] = {}
    merged_query_params.update(url_query_params)
    if querystring:
        merged_query_params.update(querystring)

    from lumibot.tools import backtest_telemetry

    source, asset_class = _telemetry_scope_for_path(path)
    with backtest_telemetry.provider_scope(source, asset_class):
        started = time.time()
        try:
            result, status_code = client.execute_request(
                method="GET",
                path=path,
                query_params=merged_query_params,
                headers=headers,
                timeout=timeout,
                max_timeout_attempts=max_timeout_attempts,
            )
        except Exception:
            backtest_telemetry.record_provider_request(max(0.0, time.time() - started))
            raise
        backtest_telemetry.record_provider_request(max(0.0, time.time() - started), rows=_result_rows(result))

    # Handle status codes
    if status_code == 472 and result is None:
        return None  # Plain HTTP 472 no-data
    elif status_code == 200:
        return result
    elif status_code >= 400:
        safe_res_preview = (
            _safe_error_text(result.get("error"))
            or _safe_error_text(result.get("detail"))
            or _safe_error_text(result.get("classification"))
            or "provider_error"
            if isinstance(result, dict)
            else (_safe_error_text(result) or type(result).__name__)
        )
        logger.warning("Queue request returned status %d: %s", status_code, safe_res_preview)
        base_details: Dict[str, Any] = (
            {"status_code": int(status_code)}
            if status_code != 472
            else {}
        )
        if isinstance(result, dict):
            result_env = extract_response_error_envelope(
                result, ignore_plain_lifecycle_status=(status_code == 472)
            )
            details = _merge_error_details(base_details, result_env)
            nested_details = result.get("error_details") if isinstance(result.get("error_details"), dict) else None
            if nested_details is not None:
                details = _merge_error_details(details, nested_details)
                for k in ("provider", "backend", "request_id", "retry_at"):
                    if k in nested_details and k not in details:
                        details[k] = nested_details[k]
            inner_res = result.get("result")
            if isinstance(inner_res, dict) and inner_res:
                inner_env = extract_response_error_envelope(
                    inner_res, ignore_plain_lifecycle_status=(status_code == 472)
                )
                if inner_env:
                    details = _merge_error_details(details, inner_env)
            if not details.get("classification"):
                best_code = extract_provider_http_code(details)
                _c, ranked, _he, _ft, _fs, explicit_cls, _trunc = _scan_structured_error_signals(details)
                details["classification"] = (
                    _classification_for_winner(
                        final_code=best_code,
                        best_ranked=_pick_ranked_reason(ranked),
                        explicit_cls=explicit_cls,
                    )
                    or "upstream_error"
                )
            if not details.get("error"):
                err_preview = _safe_error_text(result.get("error")) or _safe_error_text(result.get("detail"))
                if err_preview:
                    details["error"] = err_preview
        else:
            details = _merge_error_details(
                {},
                base_details or {"status_code": int(status_code), "classification": "upstream_error"},
            )
            if not details.get("classification"):
                details["classification"] = (
                    _classification_for_winner(
                        final_code=int(status_code) if status_code != 472 else None,
                        best_ranked=_ranked_reason_for_http_code(int(status_code)),
                    )
                    or "upstream_error"
                )
            if result is not None:
                err_preview = _safe_error_text(result) or type(result).__name__
                details["error"] = err_preview
        err = RuntimeError(
            f"Queue request returned HTTP {status_code}: {details.get('error') or details.get('classification') or safe_res_preview}"
        )
        err.provider_details = details
        raise err
    else:
        logger.warning("Queue request returned status %d: %s", status_code, result)
        return result
