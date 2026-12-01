"""Persistent disk Point-in-Time Tool Cache (PITToolCache) for AI backtests.

Caches expensive read-only external/historical tool results (web_search,
read_document, GET http_request, rss_fetch, alpaca_news, SEC fundamentals,
FRED macro, and historical research MCP queries) in a local SQLite WAL database
keyed strictly by ``(tool_name, canonical_args, sim_date_bucket)``.

Point-in-Time / Anti-Lookahead Guarantees:
1. Backtesting-only: live strategies NEVER read from or write to this cache.
2. Date-bucket isolation: results cached for ``sim_date_bucket=2025-01-15`` are
   NEVER visible to ``2025-01-14`` (or any other bucket).
3. Future-timestamp refusal: before writing any entry with an ``as_of`` clock,
   all timestamp-like fields are scanned; any payload containing a timestamp
   after ``as_of`` is refused so future data can never pollute the disk cache.
4. No error, mutation, or credentialed-request caching: errors (``ok=False``,
   ``tool_error=True``, ``isError=True``), non-GET HTTP calls, and requests with
   ``credential_profile`` or custom auth headers are never stored.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from lumibot.constants import LUMIBOT_CACHE_FOLDER

from .replay_cache import _normalize_json

_CACHE_SCHEMA_VERSION = 1
_DEFAULT_MAX_ENTRIES = 10_000
_TIMESTAMP_HINT_RE = re.compile(
    r"(time|date|datetime|published|updated|created|accepted|released|release|as_of|realtime)",
    re.IGNORECASE,
)

# Expensive read-only tools eligible for persistent disk PIT caching during backtests.
PIT_DAY_BUCKET_TOOLS: frozenset[str] = frozenset(
    {
        "web_search",
        "rss_fetch",
        "http_request",
        "get_income_statement",
        "get_balance_sheet",
        "get_cash_flow",
        "get_company_facts",
        "get_filings",
        "search_filing",
        "get_filing_document",
        "list_filing_sections",
        "get_filing_section",
        "list_fred_series",
        "get_fred_series",
        "get_fred_latest",
        "get_fred_snapshot",
        "search_data_catalog",
    }
)

# Timestamp-granular historical tools keyed by full UTC simulated timestamp so
# intraday backtests never reuse a later-same-day snapshot on an earlier bar.
PIT_TIMESTAMP_BUCKET_TOOLS: frozenset[str] = frozenset(
    {
        "alpaca_news",
        "query_data",
        "search_documents",
        "get_document",
    }
)

PIT_DISK_CACHE_TOOLS: frozenset[str] = PIT_DAY_BUCKET_TOOLS | PIT_TIMESTAMP_BUCKET_TOOLS


def is_pit_tool_cache_enabled() -> bool:
    """Return True unless explicitly disabled via LUMIBOT_AGENT_PIT_TOOL_CACHE=0."""
    raw = os.environ.get("LUMIBOT_AGENT_PIT_TOOL_CACHE", "1").strip().lower()
    return raw not in {"0", "false", "no", "off"}


def default_pit_tool_cache_path() -> Path:
    root = Path(os.environ.get("LUMIBOT_CACHE_FOLDER") or LUMIBOT_CACHE_FOLDER)
    return root / "agent_runtime" / "pit_tool_cache.sqlite3"


def _parse_iso_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if not text or len(text) < 10:
            return None
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _contains_future_timestamp(value: Any, *, as_of_utc: datetime, tool_name: str, path: str = "payload", hinted: bool = False) -> bool:
    """Return True if any timestamp-hinted field in ``value`` exceeds ``as_of_utc``."""
    if isinstance(value, dict):
        for key, item in value.items():
            key_text = str(key)
            next_hinted = hinted or bool(_TIMESTAMP_HINT_RE.search(key_text))
            if _contains_future_timestamp(
                item,
                as_of_utc=as_of_utc,
                tool_name=tool_name,
                path=f"{path}.{key_text}",
                hinted=next_hinted,
            ):
                return True
        return False
    if isinstance(value, list):
        for idx, item in enumerate(value):
            if _contains_future_timestamp(
                item,
                as_of_utc=as_of_utc,
                tool_name=tool_name,
                path=f"{path}[{idx}]",
                hinted=hinted,
            ):
                return True
        return False
    if hinted and isinstance(value, str):
        if tool_name == "get_filings" and path.endswith(".report_date"):
            return False
        parsed = _parse_iso_datetime(value)
        if parsed is not None and parsed > as_of_utc:
            return True
    return False


def _is_error_payload(result: Any) -> bool:
    if not isinstance(result, dict):
        return False
    return (
        result.get("tool_error") is True
        or result.get("ok") is False
        or result.get("isError") is True
    )


def can_pit_cache_call(tool_name: str, kwargs: dict[str, Any]) -> bool:
    """Return True iff this tool invocation is safe for persistent PIT disk caching."""
    if tool_name not in PIT_DISK_CACHE_TOOLS:
        return False
    # Never cache private/credentialed requests on shared disk.
    if kwargs.get("credential_profile"):
        return False
    if tool_name == "http_request":
        method = str(kwargs.get("method") or "").strip().upper()
        if method not in {"GET", "HEAD", "OPTIONS"}:
            return False
        # Custom headers may carry authorization tokens; never persist on disk.
        if kwargs.get("headers_json") or kwargs.get("json_body") or kwargs.get("form_json") or kwargs.get("raw_body") or kwargs.get("files_json"):
            return False
    return True


def sim_date_bucket_for_tool(tool_name: str, current_dt: Any) -> str:
    """Compute a strictly point-in-time date/timestamp bucket for ``tool_name``."""
    if isinstance(current_dt, datetime):
        dt_utc = current_dt.astimezone(timezone.utc) if current_dt.tzinfo else current_dt.replace(tzinfo=timezone.utc)
        if tool_name in PIT_TIMESTAMP_BUCKET_TOOLS:
            return dt_utc.isoformat()
        return dt_utc.date().isoformat()
    if hasattr(current_dt, "isoformat"):
        return str(current_dt.isoformat())
    return str(current_dt or "unknown")


class PITToolCache:
    """Thread-safe, gzip-compressed SQLite WAL Point-in-Time tool cache."""

    def __init__(
        self,
        *,
        db_path: Path | str | None = None,
        max_entries: int = _DEFAULT_MAX_ENTRIES,
    ) -> None:
        self.db_path = Path(db_path) if db_path is not None else default_pit_tool_cache_path()
        self.max_entries = max(int(max_entries or _DEFAULT_MAX_ENTRIES), 100)
        self._lock = threading.RLock()
        self._hits = 0
        self._misses = 0
        self._stores = 0
        self._initialized = False

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, check_same_thread=False)
        if not self._initialized:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pit_tool_cache (
                    cache_key TEXT PRIMARY KEY,
                    tool_name TEXT NOT NULL,
                    sim_date_bucket TEXT NOT NULL,
                    created_at_utc REAL NOT NULL,
                    payload_blob BLOB NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_pit_tool_cache_created ON pit_tool_cache(created_at_utc)"
            )
            conn.commit()
            self._initialized = True
        return conn

    @staticmethod
    def compute_key(
        *,
        tool_name: str,
        args: tuple[Any, ...] | list[Any],
        kwargs: dict[str, Any],
        sim_date_bucket: str,
    ) -> str:
        canonical = {
            "v": _CACHE_SCHEMA_VERSION,
            "tool": str(tool_name),
            "sim_date_bucket": str(sim_date_bucket),
            "args": _normalize_json(list(args)),
            "kwargs": _normalize_json(dict(kwargs or {})),
        }
        encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def get(
        self,
        *,
        tool_name: str,
        args: tuple[Any, ...] | list[Any],
        kwargs: dict[str, Any],
        sim_date_bucket: str,
    ) -> Any | None:
        cache_key = self.compute_key(
            tool_name=tool_name,
            args=args,
            kwargs=kwargs,
            sim_date_bucket=sim_date_bucket,
        )
        with self._lock:
            try:
                conn = self._connect()
                try:
                    row = conn.execute(
                        "SELECT payload_blob FROM pit_tool_cache WHERE cache_key = ?",
                        (cache_key,),
                    ).fetchone()
                finally:
                    conn.close()
                if row is None:
                    self._misses += 1
                    return None
                raw = gzip.decompress(row[0]).decode("utf-8")
                self._hits += 1
                return json.loads(raw)
            except Exception:
                self._misses += 1
                return None

    def put(
        self,
        *,
        tool_name: str,
        args: tuple[Any, ...] | list[Any],
        kwargs: dict[str, Any],
        sim_date_bucket: str,
        result: Any,
        as_of: datetime | None = None,
    ) -> bool:
        if _is_error_payload(result):
            return False
        if as_of is not None:
            as_of_utc = as_of.astimezone(timezone.utc) if as_of.tzinfo else as_of.replace(tzinfo=timezone.utc)
            if _contains_future_timestamp(result, as_of_utc=as_of_utc, tool_name=tool_name):
                return False
        cache_key = self.compute_key(
            tool_name=tool_name,
            args=args,
            kwargs=kwargs,
            sim_date_bucket=sim_date_bucket,
        )
        try:
            normalized = _normalize_json(result)
            blob = gzip.compress(
                json.dumps(normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
                compresslevel=4,
            )
        except Exception:
            return False

        with self._lock:
            try:
                conn = self._connect()
                try:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO pit_tool_cache
                            (cache_key, tool_name, sim_date_bucket, created_at_utc, payload_blob)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (cache_key, str(tool_name), str(sim_date_bucket), time.time(), blob),
                    )
                    count_row = conn.execute("SELECT COUNT(*) FROM pit_tool_cache").fetchone()
                    if count_row and int(count_row[0]) > self.max_entries:
                        evict = max(int(self.max_entries * 0.1), 1)
                        conn.execute(
                            """
                            DELETE FROM pit_tool_cache
                            WHERE cache_key IN (
                                SELECT cache_key FROM pit_tool_cache
                                ORDER BY created_at_utc ASC
                                LIMIT ?
                            )
                            """,
                            (evict,),
                        )
                    conn.commit()
                finally:
                    conn.close()
                self._stores += 1
                return True
            except Exception:
                return False

    def get_document_bytes(self, *, url: str, sim_date_bucket: str) -> tuple[dict[str, Any], bytes, str, str] | None:
        """Retrieve cached raw bytes + metadata for ``read_document`` on ``sim_date_bucket``."""
        entry = self.get(
            tool_name="__read_document_bytes__",
            args=(),
            kwargs={"url": str(url)},
            sim_date_bucket=sim_date_bucket,
        )
        if not isinstance(entry, dict):
            return None
        b64 = entry.get("content_b64")
        meta = entry.get("fetched_meta")
        sha = entry.get("content_sha256")
        ctype = entry.get("content_type", "")
        if not isinstance(b64, str) or not isinstance(meta, dict) or not isinstance(sha, str):
            return None
        try:
            return dict(meta), base64.b64decode(b64.encode("ascii")), sha, str(ctype)
        except Exception:
            return None

    def put_document_bytes(
        self,
        *,
        url: str,
        sim_date_bucket: str,
        fetched_meta: dict[str, Any],
        content: bytes,
        content_sha256: str,
        content_type: str = "",
    ) -> bool:
        """Persist fetched raw bytes + metadata for ``read_document`` (strictly per sim_date_bucket)."""
        if not fetched_meta.get("ok"):
            return False
        # Avoid storing giant > 10 MB raw blobs in SQLite.
        if len(content) > 10_000_000:
            return False
        payload = {
            "fetched_meta": dict(fetched_meta),
            "content_b64": base64.b64encode(content).decode("ascii"),
            "content_sha256": str(content_sha256),
            "content_type": str(content_type or ""),
        }
        return self.put(
            tool_name="__read_document_bytes__",
            args=(),
            kwargs={"url": str(url)},
            sim_date_bucket=sim_date_bucket,
            result=payload,
            as_of=None,
        )

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"hits": self._hits, "misses": self._misses, "stores": self._stores}
