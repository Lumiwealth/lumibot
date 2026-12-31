"""Typed IBKR history outcomes, repair planning, and safe backtest telemetry.

This module intentionally contains no broker calls.  It keeps the policy that
decides what may become durable negative-cache state separate from the large
IBKR orchestration helper so the policy can be unit tested without a gateway.
"""

from __future__ import annotations

from dataclasses import dataclass
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from enum import Enum
from functools import lru_cache
import json
import logging
import re
import sys
from threading import Lock
from typing import Any, Iterable, Optional, Sequence

import numpy as np
import pandas as pd

from lumibot.tools.data_downloader_queue_client import (
    RESPONSE_ERROR_CLASSIFICATIONS,
    _pick_priority_http_code,
    _safe_error_text,
    _safe_lower_str,
    classify_provider_error_details,
    details_deny_cache_write,
    extract_provider_http_code,
    parse_error_http_code,
)

IBKR_HISTORY_HEALTH_MISSING_SESSION_LIMIT = 100


class HistoryOutcome(str, Enum):
    COMPLETE = "complete"
    PARTIAL = "partial"
    CONFIRMED_NO_DATA = "confirmed_no_data"
    TRANSIENT_FAILURE = "transient_failure"


@dataclass(frozen=True)
class HistoryFailureClassification:
    outcome: HistoryOutcome
    reason: str
    persist_negative_cache: bool = False
    identity_related: bool = False
    details: Optional[dict[str, Any]] = None


class HistoryPayloadError(RuntimeError):
    """Non-cacheable history with safe structured cause, separate from its message."""

    def __init__(self, metadata: dict[str, Any]):
        self.details = {
            key: value[:500] if isinstance(value, str) else value
            for key, value in metadata.items()
            if key in {
                "provider",
                "backend",
                "classification",
                "cache_write_policy",
                "cacheable",
                "error",
                "last_error",
                "message",
                "detail",
                "request_id",
                "status",
                "status_code",
                "provider_status_code",
                "http_status",
                "http_status_code",
                "code",
                "retry_at",
            }
            and (isinstance(value, (str, int, float, bool)) or value is None)
        }
        if details_deny_cache_write(metadata):
            self.details["cache_write_policy"] = "deny"
            self.details["cacheable"] = False
        extracted_code = extract_provider_http_code(metadata)
        if extracted_code is not None:
            cur_code = parse_error_http_code(self.details.get("status_code"))
            best_code = _pick_priority_http_code([c for c in (cur_code, extracted_code) if c is not None])
            if best_code is not None:
                self.details["status_code"] = best_code
        full_reason = classify_provider_error_details(metadata)
        if full_reason is not None:
            cur_cls = _safe_lower_str(self.details.get("classification"))
            cur_cls_reason = (
                classify_provider_error_details({"classification": cur_cls})
                if cur_cls in RESPONSE_ERROR_CLASSIFICATIONS
                else None
            )
            if cur_cls_reason != full_reason:
                self.details["classification"] = full_reason
        cls_label = (
            _safe_error_text(self.details.get("classification"))
            or _safe_error_text(metadata.get("classification"))
            or "unknown"
        )
        policy_label = (
            _safe_error_text(self.details.get("cache_write_policy"))
            or _safe_error_text(metadata.get("cache_write_policy"))
            or "unknown"
        )
        super().__init__(
            f"partial_history:non_cacheable_downloader_payload classification={cls_label} cache_write_policy={policy_label}"
        )


def classify_history_failure(exc: BaseException) -> HistoryFailureClassification:
    """Classify a provider/downloader failure without treating ambiguity as fact."""

    details = exc.details if isinstance(exc, HistoryPayloadError) else None
    provider_details = getattr(exc, "provider_details", None)
    raw_details = details if details is not None else (provider_details if isinstance(provider_details, dict) else None)
    if details is None and isinstance(provider_details, dict):
        details = HistoryPayloadError(provider_details).details
    provider_reason = classify_provider_error_details(raw_details)
    if provider_reason == "rate_limited":
        return HistoryFailureClassification(
            outcome=HistoryOutcome.TRANSIENT_FAILURE,
            reason="rate_limited",
            details=dict(details or {}),
        )
    message = (_safe_error_text((details or {}).get("error")) or str(exc) or "").strip()
    normalized = message.lower()

    identity_tokens = (
        "chart data unavailable",
        "invalid conid",
        "unknown conid",
        "contract not found",
        # IBKR's answer for a conid it retired (company reorganized, ETF reverse split).
        # Oct 7 2026: XOM 13977 -> 895178251, SOXS 854072548 -> 892340391.
        "contract details are not available",
    )
    if any(token in normalized for token in identity_tokens):
        return HistoryFailureClassification(
            outcome=HistoryOutcome.TRANSIENT_FAILURE,
            reason="identity_related_history_failure",
            identity_related=True,
            details=details,
        )

    exc_name = type(exc).__name__
    if (
        provider_reason is not None
        or isinstance(exc, (TimeoutError, ConnectionError, OSError))
        or exc_name in {"DownloaderQueueTimeout", "DownloaderQueueStalled", "DownloaderQueueRequestLost"}
        or bool(
            re.search(
                r"\b(?:http(?:/\d(?:\.\d)?)?\s*[:=]?\s*|status(?:_?code)?\s*[=:]?\s*|error(?:\s+code)?\s*[=:]?\s*|code\s*[=:]?\s*)5\d{2}\b"
                r"|\b5(?:00\s+internal|02\s+bad\s+gateway|03\s+(?:service|gateway)|04\s+gateway)\b",
                normalized,
            )
        )
        or any(
            token in normalized
            for token in (
                "queue is stuck",
                "queue did not move",
                "no longer has request",
                "request lost",
                "queue stalled",
                "origin timed out",
                "terminal authentication failure",
            )
        )
    ):
        return HistoryFailureClassification(
            outcome=HistoryOutcome.TRANSIENT_FAILURE,
            reason="transient_history_failure",
            details=details,
        )

    cache_denied = (
        isinstance(exc, HistoryPayloadError)
        or details_deny_cache_write(raw_details)
        or details_deny_cache_write(details)
    )
    confirmed_tokens = (
        "asset does not exist",
        "unable to resolve ibkr conid",
        "ibkr conid lookup is negatively cached",
        "secdef/search returned no",
        "contract is not available for trading",
    )
    if not cache_denied and any(token in normalized for token in confirmed_tokens):
        return HistoryFailureClassification(
            outcome=HistoryOutcome.CONFIRMED_NO_DATA,
            reason="confirmed_no_data",
            persist_negative_cache=True,
            details=details,
        )

    partial_tokens = (
        "malformed_history_payload",
        "overlap_bar_mismatch",
        "partial_history",
        "pagination returned empty data before covering",
        "pagination returned an empty frame before covering",
        "remained invalid after rebuild",
    )
    if any(token in normalized for token in partial_tokens):
        return HistoryFailureClassification(
            outcome=HistoryOutcome.PARTIAL,
            reason="partial_history",
            details=details,
        )

    return HistoryFailureClassification(
        outcome=HistoryOutcome.TRANSIENT_FAILURE,
        reason="transient_history_failure",
        details=details,
    )


def group_contiguous_missing_sessions(
    expected_sessions: Sequence[pd.Timestamp],
    missing_sessions: Iterable[pd.Timestamp],
) -> list[list[pd.Timestamp]]:
    """Group missing sessions that are adjacent in the exchange calendar."""

    expected = [pd.Timestamp(value) for value in expected_sessions]
    positions = {value.date(): index for index, value in enumerate(expected)}
    missing = sorted(
        {pd.Timestamp(value) for value in missing_sessions},
        key=lambda value: positions.get(value.date(), len(expected)),
    )
    groups: list[list[pd.Timestamp]] = []
    for session in missing:
        position = positions.get(session.date())
        if position is None:
            continue
        if not groups:
            groups.append([session])
            continue
        previous_position = positions.get(groups[-1][-1].date())
        if previous_position is not None and position == previous_position + 1:
            groups[-1].append(session)
        else:
            groups.append([session])
    return groups


def coalesce_nearby_session_groups(
    groups: Sequence[Sequence[pd.Timestamp]],
    *,
    max_calendar_span_days: int = 10,
) -> list[list[pd.Timestamp]]:
    """Coalesce nearby gaps when one small request is cheaper than two."""

    combined: list[list[pd.Timestamp]] = []
    for raw_group in groups:
        group = [pd.Timestamp(value) for value in raw_group]
        if not group:
            continue
        if not combined:
            combined.append(group)
            continue
        proposed_span = (group[-1].normalize() - combined[-1][0].normalize()).days
        if proposed_span <= max_calendar_span_days:
            combined[-1].extend(group)
        else:
            combined.append(group)
    return combined


def split_session_groups(
    groups: Sequence[Sequence[pd.Timestamp]],
    *,
    max_sessions: int = 10,
) -> list[list[pd.Timestamp]]:
    """Split large gaps so one repair request never spans an unbounded range."""

    if max_sessions <= 0:
        raise ValueError("max_sessions must be positive")
    result: list[list[pd.Timestamp]] = []
    for group in groups:
        values = [pd.Timestamp(value) for value in group]
        for offset in range(0, len(values), max_sessions):
            result.append(values[offset : offset + max_sessions])
    return result


def padded_repair_window(
    sessions: Sequence[pd.Timestamp],
    *,
    padding_days: int = 1,
) -> tuple[datetime, datetime]:
    """Return a small end-exclusive calendar window around missing sessions."""

    if not sessions:
        raise ValueError("sessions must not be empty")
    first = pd.Timestamp(min(sessions)).normalize() - pd.Timedelta(days=padding_days)
    last = pd.Timestamp(max(sessions)).normalize() + pd.Timedelta(days=padding_days + 1)
    return first.to_pydatetime(), last.to_pydatetime()


_HEALTH_LOCK = Lock()
_HEALTH_BY_SERIES: dict[str, dict[str, Any]] = {}
_HEALTH_EVENT_IDS: set[tuple[str, str]] = set()
_REQUIRED_FAILURES: dict[tuple, dict[str, Any]] = {}
# Series whose real history begins after the lookback a strategy asked for (listing, first bar).
_HISTORY_STARTS: dict[tuple, dict[str, Any]] = {}
_OPTIONAL_ISSUES: dict[tuple, dict[str, Any]] = {}
# Assets that had no history on some dates (not listed yet, delisted, unknown to the provider,
# provider returned nothing) in a run where other assets had data. They are skipped on those
# dates instead of failing the whole backtest. See record_skipped_asset.
_SKIPPED_ASSETS: dict[tuple, dict[str, Any]] = {}
# (symbol, asset_type) pairs that received at least one real bar this run.
_SERIES_WITH_DATA: set[tuple[str, str]] = set()
_logger = logging.getLogger(__name__)
_RECOVERABLE_HISTORY_REQUEST: ContextVar[bool] = ContextVar(
    "lumibot_recoverable_history_request", default=False,
)


class IncompleteResearchHistoryError(ValueError):
    """A research tool cannot use these inputs, but can choose another request."""


@contextmanager
def recoverable_history_request():
    """Reject incomplete research inputs without invalidating unrelated decisions.

    This is request-local, including nested calls. Direct strategy reads and
    portfolio valuation keep their existing required-data semantics.
    """
    token = _RECOVERABLE_HISTORY_REQUEST.set(True)
    try:
        yield
    finally:
        _RECOVERABLE_HISTORY_REQUEST.reset(token)


def record_optional_corporate_action_issue(*, symbol, when):
    """Record unavailable enrichment separately from required price-data failures."""
    key = (str(symbol).strip().upper(), "corporate_actions_unavailable")
    with _HEALTH_LOCK:
        if key in _OPTIONAL_ISSUES:
            _OPTIONAL_ISSUES[key]["occurrences"] += 1
        elif len(_OPTIONAL_ISSUES) < 500:
            _OPTIONAL_ISSUES[key] = {
                "symbol": key[0], "reason": key[1], "required": False,
                "price_provider": "ibkr", "corporate_actions_status": "unavailable",
                # Split-adjusted provider prices are used, but the split list
                # behind them is unknown for this run; say so explicitly.
                "cash_dividends_verified": False, "split_actions_verified": False,
                "observed_at": when.isoformat(), "occurrences": 1,
            }


def record_backtest_availability_requirement(*, asset, timestep, when, history_as_of):
    """Keep a frozen delayed-feed cutoff visible when a decision needs newer bars."""
    if history_as_of is None:
        return
    from lumibot.tools import ibkr_helper as helper

    base = asset[0] if isinstance(asset, tuple) else asset
    kind = helper._normalize_asset_type(getattr(base, "asset_type", ""))
    if kind not in {"stock", "index", "future", "cont_future"}:
        return
    _, seconds, component = helper._timestep_to_ibkr_bar(str(timestep))
    if component.endswith("day"):
        return
    cutoff = helper._to_utc(history_as_of) - helper.IBKR_INTRADAY_HISTORY_DELAY
    required = helper._to_utc(when) - timedelta(seconds=seconds)
    if required <= cutoff:
        return
    closed = (helper._us_equity_closed_interval(cutoff, required, include_after_hours=True)
              if kind in {"stock", "index"} else helper._us_futures_closed_interval(cutoff, required))
    if not closed:
        record_required_history(asset=asset, timestep=timestep, requested_bars=1, frame=None,
                                when=when, requirement="availability")



def record_required_data_issue(*, asset, timestep, when, reason, recovery_cause="unknown", retryable=False,
                               requested_bars=None, returned_bars=None, provider=None, occurrences=1):
    """Persist a bounded typed failure without leaking provider payloads."""
    allowed = {"temporary_download_failure", "history_unavailable", "corporate_actions_unverified",
               "data_not_yet_available", "unknown"}
    if recovery_cause not in allowed:
        raise ValueError("unknown recovery cause")
    symbol = str(getattr(asset, "symbol", asset)).upper()
    kind = getattr(asset, "asset_type", "")
    kind = str(getattr(kind, "value", kind))
    key = (symbol, kind, str(getattr(asset, "expiration", "")), str(timestep), reason)
    with _HEALTH_LOCK:
        previous = _REQUIRED_FAILURES.get(key)
        if previous:
            previous["occurrences"] += int(occurrences)
            previous["last_observed_at"] = when.isoformat()
            previous["retryable"] = previous.get("retryable", False) and retryable is True
        elif len(_REQUIRED_FAILURES) < 500:
            entry = {"symbol": symbol, "asset_type": kind, "timestep": str(timestep),
                "reason": str(reason)[:200], "recovery_cause": recovery_cause, "retryable": retryable is True,
                "first_observed_at": when.isoformat(), "last_observed_at": when.isoformat(),
                "occurrences": int(occurrences)}
            if requested_bars is not None:
                entry["requested_bars"] = int(requested_bars)
            if returned_bars is not None:
                entry["returned_bars"] = int(returned_bars)
            if provider:
                entry["provider"] = str(provider)[:64]
            _REQUIRED_FAILURES[key] = entry

def mark_asset_has_data(asset) -> None:
    """Note that an asset returned real data this run (any provider)."""
    base = asset[0] if isinstance(asset, tuple) else asset
    kind = getattr(base, "asset_type", "")
    with _HEALTH_LOCK:
        _SERIES_WITH_DATA.add((str(getattr(base, "symbol", base)).upper(), str(getattr(kind, "value", kind))))


def record_skipped_asset(*, asset, timestep, when, reason, provider=None, occurrences=1,
                         recovery_cause="history_unavailable", requested_bars=None) -> None:
    """Record that an asset had no price on a date, without failing the backtest.

    The strategy got no bars for it and cannot trade it then; nothing is invented. A WARNING
    names the asset once. If no asset has any data at the end of the run, the snapshot reports
    these as required failures instead (the strategy's only asset had nothing).
    """
    base = asset[0] if isinstance(asset, tuple) else asset
    symbol = str(getattr(base, "symbol", base)).upper()
    kind = getattr(base, "asset_type", "")
    kind = str(getattr(kind, "value", kind))
    day = pd.Timestamp(when).date().isoformat()
    key = (symbol, kind, str(timestep))
    first_time = False
    with _HEALTH_LOCK:
        entry = _SKIPPED_ASSETS.get(key)
        if entry is None:
            if len(_SKIPPED_ASSETS) >= 500:
                return
            first_time = True
            entry = _SKIPPED_ASSETS[key] = {
                "symbol": symbol, "asset_type": kind, "timestep": str(timestep),
                "reason": str(reason)[:200], "first_date": day, "last_date": day,
                "occurrences": 0, "recovery_cause": recovery_cause,
            }
            if requested_bars is not None:
                entry["requested_bars"] = int(requested_bars)
            if provider:
                entry["provider"] = str(provider)[:64]
        entry["first_date"] = min(entry["first_date"], day)
        entry["last_date"] = max(entry["last_date"], day)
        entry["occurrences"] += int(occurrences)
    if first_time:
        _logger.warning(
            "No %s price history for %s from %s (%s: not listed yet, delisted, unknown symbol, "
            "or the provider returned nothing). It is skipped on those dates: the strategy gets "
            "no price for it and cannot trade it. No price is invented. The run report lists it "
            "under skipped_assets.", timestep, symbol, day, reason)


# PERF: every indicator call records the history it consumed. When the series has no known
# hole and the frame holds every requested priced row, the full path below copies and filters
# the frame only to record "this series has data". The check reads the same rows without a
# copy and records exactly that. tests/test_required_history_fast_path.py compares both paths.
_RECORD_FAST_PATH = True


@lru_cache(maxsize=256)
def _canonical_timestep_key(value: Any) -> Any:
    raw = str(value or "").strip()
    try:
        from lumibot.tools.helpers import parse_canonical_timestep

        parsed = parse_canonical_timestep(raw)
    except Exception:
        parsed = None
    if parsed is not None:
        qty, unit = parsed
        if unit == "minute" and qty >= 60 and qty % 60 == 0:
            return (int(qty // 60), "hour")
        return (int(qty), str(unit))
    lowered = re.sub(r"\s+", "", raw.lower())
    if lowered == "hourly":
        return (1, "hour")
    hour_match = re.fullmatch(r"(\d*)(?:hrs?|hours?)", lowered)
    if hour_match:
        return (int(hour_match.group(1) or 1), "hour")
    return raw.lower()


def _timestamp_to_utc(value: Any) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _is_preceding_expired_prefix_entry(health: dict[str, Any], first_ts_utc: Optional[pd.Timestamp]) -> bool:
    """True when *health* is a confirmed leading expired roll-contract prefix strictly at/before
    *first_ts_utc* (comparing UTC instants directly with zero slack)."""
    if (
        first_ts_utc is None
        or health.get("outcome") != HistoryOutcome.CONFIRMED_NO_DATA.value
        or health.get("reason") != "expired_prefix_roll_contract"
        or health.get("missing_sessions")
    ):
        return False
    req_start = _timestamp_to_utc(health["requested_start"])
    req_end = _timestamp_to_utc(health["requested_end"])
    return req_start < first_ts_utc and req_end <= first_ts_utc


def _enough_bars_and_no_known_hole(symbol, asset_type, timestep, requested, frame) -> bool:
    """True after recording "has data" when the full path would record nothing else."""
    if not isinstance(frame, pd.DataFrame) or "close" not in frame:
        return False
    if len(frame) < requested:
        return False
    keep = np.ones(len(frame), dtype=bool)
    if "missing" in frame:
        keep &= ~frame["missing"].fillna(False).astype(bool).to_numpy()
    for name in ("open", "high", "low", "close"):
        if name in frame:
            column = frame[name]
            values = column.to_numpy() if isinstance(column, pd.Series) else None
            if values is not None and values.dtype.kind == "f":
                # Same answer as notna() for a float column, without building a Series.
                keep &= ~np.isnan(values)
            else:
                keep &= column.notna().to_numpy()
    if int(keep.sum()) < requested:
        return False
    target_ts_key = _canonical_timestep_key(timestep)
    frame_first_utc: Optional[pd.Timestamp] = None
    frame_first_computed = False
    with _HEALTH_LOCK:
        for health in _HEALTH_BY_SERIES.values():
            if (health["symbol"] == symbol and health["asset_type"] == asset_type
                    and _canonical_timestep_key(health["timestep"]) == target_ts_key
                    and health["outcome"] != "complete"):
                if (
                    health.get("outcome") == HistoryOutcome.CONFIRMED_NO_DATA.value
                    and health.get("reason") == "expired_prefix_roll_contract"
                    and not health.get("missing_sessions")
                ):
                    if not frame_first_computed:
                        frame_first_computed = True
                        if isinstance(frame.index, pd.DatetimeIndex) and len(frame.index):
                            frame_first_utc = _timestamp_to_utc(frame.index.min())
                    if _is_preceding_expired_prefix_entry(health, frame_first_utc):
                        continue
                return False
        _SERIES_WITH_DATA.add((symbol, asset_type))
    return True


def record_required_history(*, asset, timestep, requested_bars, frame, when, requirement="history") -> None:
    """Record history actually consumed by a strategy, separately from prefetch.

    An incomplete decision remains incomplete even if a later decision has enough
    bars. Bound evidence by series rather than storing every iteration.
    """
    base = asset[0] if isinstance(asset, tuple) else asset
    symbol = str(getattr(base, "symbol", base)).upper()
    asset_type = getattr(base, "asset_type", "")
    asset_type = str(getattr(asset_type, "value", asset_type))
    requested = int(requested_bars)
    if requested <= 0:
        return
    if _RECORD_FAST_PATH and _enough_bars_and_no_known_hole(symbol, asset_type, str(timestep), requested, frame):
        return
    usable = frame if isinstance(frame, pd.DataFrame) else pd.DataFrame()
    if "missing" in usable:
        usable = usable.loc[~usable["missing"].fillna(False).astype(bool)]
    usable = usable.dropna(subset=[name for name in ("open", "high", "low", "close") if name in usable])
    returned = len(usable) if "close" in usable else 0
    missing = []
    unresolved_contract = False
    target_ts_key = _canonical_timestep_key(timestep)
    when_ts_utc = _timestamp_to_utc(when)
    with _HEALTH_LOCK:
        if returned:
            _SERIES_WITH_DATA.add((symbol, asset_type))
        if returned and isinstance(usable.index, pd.DatetimeIndex):
            first, last = usable.index.min().date().isoformat(), usable.index.max().date().isoformat()
            first_ts_utc = _timestamp_to_utc(usable.index.min())
            last_ts_utc = _timestamp_to_utc(usable.index.max())
            upper_ts_utc = max(last_ts_utc, when_ts_utc)
            first_utc_day = first_ts_utc.date().isoformat()
            upper_utc_day = upper_ts_utc.date().isoformat()
            from lumibot.tools.helpers import parse_canonical_timestep

            is_daily = parse_canonical_timestep(timestep) == (1, "day")
            # Prefetch telemetry may describe a route that failed before another
            # route/cache repair supplied the missing daily row. Validate the
            # prices this decision actually received, without erasing the failed
            # route's evidence. One intraday row does not prove a whole session.
            daily_dates = ({stamp.date().isoformat() for stamp in usable.index} if is_daily else None)
            for health in _HEALTH_BY_SERIES.values():
                if (health["symbol"] == symbol and health["asset_type"] == asset_type
                        and _canonical_timestep_key(health["timestep"]) == target_ts_key
                        and health["outcome"] != "complete"):
                    missing.extend(day for day in health["missing_sessions"]
                                   if first <= day <= last and (daily_dates is None or day not in daily_dates))
                    if (
                        health["reason"] in {"unresolved_roll_contract", "incomplete_history_coverage"}
                        or (
                            asset_type in {"cont_future", "future"}
                            and health["outcome"] == HistoryOutcome.TRANSIENT_FAILURE.value
                        )
                    ):
                        # This interval is an explicitly absent or failed contract segment,
                        # not the broader optional prefetch window. Older bars can satisfy the
                        # row count while hiding an interior or trailing hole up to `when`.
                        if is_daily:
                            gap_start = _timestamp_to_utc(health["requested_start"]).date().isoformat()
                            gap_end = _timestamp_to_utc(health["requested_end"]).date().isoformat()
                            unresolved_contract |= gap_start <= upper_utc_day and gap_end >= first_utc_day
                        else:
                            gap_start_utc = _timestamp_to_utc(health["requested_start"])
                            gap_end_utc = _timestamp_to_utc(health["requested_end"])
                            unresolved_contract |= gap_start_utc <= upper_ts_utc and gap_end_utc >= first_ts_utc
        if (requirement == "history" and 0 < returned < requested and not missing and not unresolved_contract
                and isinstance(usable.index, pd.DatetimeIndex)
                and _series_history_starts_at(symbol, asset_type, str(timestep), usable.index.min())):
            # The provider was asked for the earlier window and holds nothing before the first bar:
            # that is where the symbol's history begins, not missing data. The strategy gets the bars
            # that exist (it cannot signal on a longer lookback until they do) and the run says so.
            first_day = usable.index.min().date().isoformat()
            _HISTORY_STARTS[(symbol, asset_type, str(timestep))] = {
                "symbol": symbol, "asset_type": asset_type, "timestep": str(timestep),
                "first_available": first_day, "requested_bars": requested, "returned_bars": returned,
                "message": f"History for {symbol} starts on {first_day}; "
                           f"{requested} bars were requested and {returned} exist."}
            return
        reason = "insufficient_required_history" if returned < requested else (
            "missing_required_sessions" if missing else (
                "unresolved_required_contract" if unresolved_contract else None))
        if reason and requirement == "valuation":
            reason = "missing_valuation_price"
        if reason and requirement == "availability":
            reason = "required_history_after_feed_cutoff"
        if reason is None:
            return
        correlated = [h for h in _HEALTH_BY_SERIES.values()
                      if h["symbol"] == symbol and h["asset_type"] == asset_type
                      and _canonical_timestep_key(h["timestep"]) == target_ts_key
                      and h["outcome"] != "complete"
                      and _timestamp_to_utc(h["requested_start"]) <= when_ts_utc
                      and _timestamp_to_utc(h["requested_end"]) >= when_ts_utc]
        transient = bool(correlated) and all(
            h["outcome"] == HistoryOutcome.TRANSIENT_FAILURE.value
            and h["reason"] in {"rate_limited", "transient_history_failure"}
            for h in correlated)
        any_transient = any(
            h["outcome"] == HistoryOutcome.TRANSIENT_FAILURE.value
            or h.get("reason") in {
                "malformed_provider_response",
                "upstream_error",
                "authentication_error",
                "dead_job",
                "http_error",
            }
            for h in correlated
        )
        recovery_cause = ("data_not_yet_available" if requirement == "availability" else
                          "temporary_download_failure" if transient else "unknown")
        # One asset with no bars at all on this date (most often: not listed yet) is skipped
        # there instead of failing the run; the snapshot restores the failure if no asset
        # had any data. A temporary download failure is never skipped: the data exists.
        skip_asset = (requirement == "history" and returned == 0 and not transient and not any_transient
                      and not _RECOVERABLE_HISTORY_REQUEST.get())
        key = (symbol, asset_type, str(getattr(base, "expiration", "")), str(timestep), reason)
        if not skip_asset and _RECOVERABLE_HISTORY_REQUEST.get() and requirement != "valuation":
            # Do not return an indicator computed from known missing inputs.
            # Keep the failed request as evidence, not a sticky claim that the
            # strategy necessarily consumed it after the tool reported failure.
            previous = _OPTIONAL_ISSUES.get(key)
            if previous:
                previous["occurrences"] += 1
                previous["last_observed_at"] = when.isoformat()
            elif len(_OPTIONAL_ISSUES) < 500:
                _OPTIONAL_ISSUES[key] = {
                    "symbol": symbol, "asset_type": asset_type, "timestep": str(timestep),
                    "reason": reason, "required": False, "operation": "research_history",
                    "requested_bars": requested, "returned_bars": returned,
                    "missing_sessions": sorted(set(missing))[:100],
                    "recovery_cause": recovery_cause, "retryable": transient,
                    "first_observed_at": when.isoformat(), "last_observed_at": when.isoformat(),
                    "occurrences": 1,
                }
            raise IncompleteResearchHistoryError(
                f"{symbol} {timestep}: {reason}; requested {requested} bars, returned {returned}. "
                "No result was calculated from this incomplete request. Retry with available "
                "history, another source or another asset; disclose the limitation."
            )
        previous = None if skip_asset else _REQUIRED_FAILURES.get(key)
        if skip_asset:
            pass
        elif previous:
            previous["occurrences"] += 1
            previous["last_observed_at"] = when.isoformat()
            previous["retryable"] = previous.get("retryable", False) and transient
            if previous.get("recovery_cause") != recovery_cause:
                previous["recovery_cause"] = "unknown"
        elif len(_REQUIRED_FAILURES) < 500:
            _REQUIRED_FAILURES[key] = {
                "symbol": symbol, "asset_type": asset_type, "timestep": str(timestep),
                "reason": reason, "recovery_cause": recovery_cause, "retryable": transient,
                "requested_bars": requested, "returned_bars": returned,
                "first_observed_at": when.isoformat(), "last_observed_at": when.isoformat(),
                "missing_sessions": sorted(set(missing))[:100], "occurrences": 1,
            }
    if skip_asset:
        record_skipped_asset(asset=base, timestep=timestep, when=when, reason=reason,
                             recovery_cause=recovery_cause, requested_bars=requested)


def get_non_complete_history_windows(
    *,
    symbol: str,
    asset_type: str,
    timestep: str,
    start: datetime,
    end: datetime,
) -> list[tuple[datetime, datetime, str, str]]:
    """Return `(req_start_utc, req_end_utc, outcome, reason)` for non-complete health entries
    (excluding confirmed leading expired roll prefixes) overlapping `[start, end]`."""
    sym = str(symbol).upper()
    kind = str(asset_type)
    target_ts_key = _canonical_timestep_key(timestep)
    start_utc = _timestamp_to_utc(start)
    end_utc = _timestamp_to_utc(end)
    matches: list[tuple[datetime, datetime, str, str]] = []
    with _HEALTH_LOCK:
        for health in _HEALTH_BY_SERIES.values():
            if (
                health["symbol"] == sym
                and health["asset_type"] == kind
                and _canonical_timestep_key(health["timestep"]) == target_ts_key
                and health["outcome"] in {HistoryOutcome.TRANSIENT_FAILURE.value, HistoryOutcome.PARTIAL.value}
                and health.get("reason") != "expired_prefix_roll_contract"
            ):
                req_start = _timestamp_to_utc(health["requested_start"])
                req_end = _timestamp_to_utc(health["requested_end"])
                if req_start <= end_utc and req_end >= start_utc:
                    matches.append(
                        (
                            req_start.to_pydatetime(),
                            req_end.to_pydatetime(),
                            str(health["outcome"]),
                            str(health.get("reason") or "transient_history_failure"),
                        )
                    )
    return matches


def get_transient_history_failure_reason(
    *,
    symbol: str,
    asset_type: str,
    timestep: str,
    start: datetime,
    end: datetime,
) -> Optional[str]:
    """Return the transient failure reason if any TRANSIENT_FAILURE health entry overlaps `[start, end]`."""
    sym = str(symbol).upper()
    kind = str(asset_type)
    target_ts_key = _canonical_timestep_key(timestep)
    start_utc = _timestamp_to_utc(start)
    end_utc = _timestamp_to_utc(end)
    with _HEALTH_LOCK:
        for health in _HEALTH_BY_SERIES.values():
            if (
                health["symbol"] == sym
                and health["asset_type"] == kind
                and _canonical_timestep_key(health["timestep"]) == target_ts_key
                and health["outcome"] == HistoryOutcome.TRANSIENT_FAILURE.value
            ):
                req_start = _timestamp_to_utc(health["requested_start"])
                req_end = _timestamp_to_utc(health["requested_end"])
                if req_start <= end_utc and req_end >= start_utc:
                    reason = str(health.get("reason") or "")
                    return reason if reason in {"rate_limited", "transient_history_failure"} else "transient_history_failure"
    return None


def has_transient_history_failure(
    *,
    symbol: str,
    asset_type: str,
    timestep: str,
    start: datetime,
    end: datetime,
) -> bool:
    """Return True if any TRANSIENT_FAILURE health entry overlaps `[start, end]` for the series."""
    return (
        get_transient_history_failure_reason(
            symbol=symbol,
            asset_type=asset_type,
            timestep=timestep,
            start=start,
            end=end,
        )
        is not None
    )


def _series_history_starts_at(symbol, asset_type, timestep, first_bar) -> bool:
    """True when a non-failed request reached back before `first_bar` and found nothing earlier.

    Caller holds _HEALTH_LOCK. A transient failure, an unresolved hole at or after the first bar,
    or no request for an earlier window at all is NOT evidence that history starts here.
    """
    first_ts_utc = _timestamp_to_utc(first_bar)
    first_local_date = pd.Timestamp(first_bar).date()
    target_ts_key = _canonical_timestep_key(timestep)
    evidence = False
    for health in _HEALTH_BY_SERIES.values():
        if not (
            health["symbol"] == symbol
            and health["asset_type"] == asset_type
            and _canonical_timestep_key(health["timestep"]) == target_ts_key
        ):
            continue
        req_start_utc = _timestamp_to_utc(health["requested_start"])
        if req_start_utc >= first_ts_utc:
            continue
        outcome = health["outcome"]
        if outcome == HistoryOutcome.TRANSIENT_FAILURE.value:
            return False
        missing = health.get("missing_sessions") or []
        if outcome == HistoryOutcome.PARTIAL.value:
            if not missing or any(day >= first_local_date.isoformat() for day in missing):
                return False
            # The stored list is capped (earliest first). A longer true count is fine only while it
            # still fits in the days before the first bar, so it cannot hide gaps after it.
            if health.get("missing_session_count", len(missing)) > (first_local_date - req_start_utc.date()).days:
                return False
        elif health.get("reason") == "expired_prefix_roll_contract":
            if not _is_preceding_expired_prefix_entry(health, first_ts_utc):
                return False
        evidence = True
    return evidence


def record_history_health(
    *,
    symbol: str,
    asset_type: str,
    timestep: str,
    requested_start: datetime,
    requested_end: datetime,
    outcome: HistoryOutcome,
    expected_sessions: Optional[int] = None,
    returned_sessions: Optional[int] = None,
    missing_sessions: Optional[Iterable[Any]] = None,
    repair_attempts: int = 0,
    transient_failures: int = 0,
    conid_refreshes: int = 0,
    reason: Optional[str] = None,
    series_id: Optional[str] = None,
    details: Optional[dict[str, Any]] = None,
    event_id: Optional[str] = None,
) -> None:
    """Record bounded, credential-free health state for settings.json."""

    start = requested_start.astimezone(timezone.utc).isoformat()
    end = requested_end.astimezone(timezone.utc).isoformat()
    # A successful unrelated interval/source must not erase an unresolved window.
    key = json.dumps((str(asset_type), str(symbol).upper(), str(timestep), series_id, start, end))
    missing = sorted({str(value)[:10] for value in (missing_sessions or [])})
    payload = {
        "symbol": str(symbol).upper(),
        "asset_type": str(asset_type),
        "timestep": str(timestep),
        "requested_start": start,
        "requested_end": end,
        "series_id": series_id,
        "outcome": outcome.value,
        "expected_sessions": expected_sessions,
        "returned_sessions": returned_sessions,
        "missing_sessions": missing[:IBKR_HISTORY_HEALTH_MISSING_SESSION_LIMIT],
        "missing_session_count": len(missing),
        "repair_attempts": int(repair_attempts),
        "transient_failures": int(transient_failures),
        "conid_refreshes": int(conid_refreshes),
        "reason": str(reason)[:500] if reason else None,
        "details": HistoryPayloadError(details).details if details else None,
    }
    with _HEALTH_LOCK:
        if event_id:
            event_key = (key, event_id)
            if event_key in _HEALTH_EVENT_IDS:
                return
            _HEALTH_EVENT_IDS.add(event_key)
        previous = _HEALTH_BY_SERIES.get(key)
        if previous:
            payload["repair_attempts"] += int(previous.get("repair_attempts") or 0)
            payload["transient_failures"] += int(previous.get("transient_failures") or 0)
            payload["conid_refreshes"] += int(previous.get("conid_refreshes") or 0)
        _HEALTH_BY_SERIES[key] = payload


def ibkr_history_health_snapshot() -> dict[str, Any]:
    with _HEALTH_LOCK:
        series = [dict(value) for _, value in sorted(_HEALTH_BY_SERIES.items())]
        required_failures = [dict(value) for value in _REQUIRED_FAILURES.values()]
        warnings = [dict(value) for value in _OPTIONAL_ISSUES.values()]
        history_starts = [dict(value) for value in _HISTORY_STARTS.values()]
        skipped_assets = [dict(value) for value in _SKIPPED_ASSETS.values()]
        any_asset_had_data = bool(_SERIES_WITH_DATA)
    if skipped_assets and not any_asset_had_data:
        # No asset had any data: there is nothing to skip to, the run cannot trade at all.
        for entry in skipped_assets:
            required_failures.append({
                "symbol": entry["symbol"], "asset_type": entry["asset_type"], "timestep": entry["timestep"],
                "reason": entry["reason"], "recovery_cause": entry.get("recovery_cause", "history_unavailable"),
                "retryable": False, "requested_bars": entry.get("requested_bars", entry["occurrences"]),
                "returned_bars": 0,
                "first_observed_at": entry["first_date"], "last_observed_at": entry["last_date"],
                "occurrences": entry["occurrences"],
                **({"provider": entry["provider"]} if "provider" in entry else {}),
            })
        skipped_assets = []
    incomplete = sum(1 for value in series if value.get("outcome") != HistoryOutcome.COMPLETE.value)
    return {
        "provider": "ibkr",
        "series_count": len(series),
        "incomplete_series_count": incomplete,
        "complete": incomplete == 0,
        "series": series,
        "required_complete": not required_failures,
        "required_failures": required_failures,
        "history_starts": history_starts,
        "skipped_assets": skipped_assets,
        "warnings": warnings,
    }


def reset_ibkr_history_health() -> None:
    with _HEALTH_LOCK:
        _HEALTH_BY_SERIES.clear()
        _HEALTH_EVENT_IDS.clear()
        _REQUIRED_FAILURES.clear()
        _HISTORY_STARTS.clear()
        _OPTIONAL_ISSUES.clear()
        _SKIPPED_ASSETS.clear()
        _SERIES_WITH_DATA.clear()
    # A Strategy backtest startup already resets this provider's run telemetry.
    # Reset the price-basis memo at the same boundary, without importing a data
    # adapter into runs that never use IBKR. Within one run it remains frozen.
    helper = sys.modules.get("lumibot.tools.ibkr_helper")
    reset_trsrv = getattr(helper, "_reset_runtime_trsrv_futures_cache", None)
    if callable(reset_trsrv):
        reset_trsrv()
    for attr_name in (
        "_IBKR_EQUITY_BASIS_CACHE",
        "_RUNTIME_UNRESOLVED_ROLL_SEGMENTS",
        "_LOGGED_CONT_FUTURE_PREFIX_WARNINGS",
        "_LOGGED_CONT_FUTURE_EMPTY_WARNINGS",
        "_RUNTIME_HISTORY_NO_DATA_WINDOWS",
        "_RUNTIME_ATTEMPTED_HISTORY_SEGMENTS",
        "_RUNTIME_EMPTY_TAIL_STREAK",
        "_RUNTIME_DAILY_GAP_CHECKED_WINDOWS",
        "_RUNTIME_HOURLY_GAP_CHECKED_SERIES",
        "_RUNTIME_MINUTE_GAP_CHECKED_SERIES",
        "_RUNTIME_MINUTE_GAP_FAILED_SESSIONS",
        "_RUNTIME_MINUTE_GAP_REPAIR_STOPPED",
        "_RUNTIME_FUTURES_GAPS_TRIED",
    ):
        cache = getattr(helper, attr_name, None)
        if cache is not None:
            cache.clear()


def reset_ibkr_history_health_for_testing() -> None:
    reset_ibkr_history_health()


def retry_after_datetime(*, ttl_seconds: int, now: Optional[datetime] = None) -> datetime:
    base = now or datetime.now(timezone.utc)
    if base.tzinfo is None:
        base = base.replace(tzinfo=timezone.utc)
    return base.astimezone(timezone.utc) + timedelta(seconds=int(ttl_seconds))


def audit_ibkr_cache_frame(frame: pd.DataFrame) -> dict[str, Any]:
    """Return structural health for one cached parquet frame."""

    if frame is None:
        frame = pd.DataFrame()
    index = pd.DatetimeIndex(frame.index) if len(frame.index) else pd.DatetimeIndex([])
    missing_mask = (
        frame["missing"].fillna(False).astype(bool)
        if "missing" in frame.columns
        else pd.Series(False, index=frame.index)
    )
    real = frame.loc[~missing_mask]
    ohlc = [column for column in ("open", "high", "low", "close") if column in real.columns]
    real_ohlc_null_rows = int(real[ohlc].isna().any(axis=1).sum()) if ohlc else 0
    return {
        "rows": int(len(frame)),
        "real_rows": int((~missing_mask).sum()),
        "placeholder_rows": int(missing_mask.sum()),
        "all_placeholder": bool(len(frame) > 0 and bool(missing_mask.all())),
        "duplicate_timestamps": int(index.duplicated().sum()),
        "monotonic": bool(index.is_monotonic_increasing),
        "real_ohlc_null_rows": real_ohlc_null_rows,
        "first_timestamp": index.min().isoformat() if len(index) else None,
        "last_timestamp": index.max().isoformat() if len(index) else None,
    }
